#!/usr/bin/env python3
"""Run 8-worker native open-loop ceiling probe against an isolated stack with 1s DB+MQ+App telemetry, jcmd, and conservation check."""
import argparse, json, subprocess, sys, time, threading
from pathlib import Path
from run_step_with_obs import parse_obs, summarize_jcmds

SCRATCH = Path(__file__).resolve().parent


def mysql_exec(proj, sql):
    p = subprocess.run(
        ['docker', 'exec', '-i', f'{proj}-mysql-1', 'sh', '-c', 'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" -N voucher_cap_openloop'],
        input=sql, capture_output=True, text=True, timeout=15
    )
    return p.stdout.strip()


def redis_exec(proj, *args):
    p = subprocess.run(['docker', 'exec', f'{proj}-redis-1', 'redis-cli', '--raw', *args], capture_output=True, text=True, timeout=10)
    return p.stdout.strip()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--project', required=True)
    ap.add_argument('--out-dir', required=True)
    ap.add_argument('--rate', type=int, required=True)
    ap.add_argument('--duration', type=int, default=15)
    ap.add_argument('--procs', type=int, default=8)
    ap.add_argument('--lanes', type=int, default=512)
    ap.add_argument('--user-base', type=int, required=True)
    args = ap.parse_args()

    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    proj = args.project
    net = f'{proj}_isolated'

    db_before = int(mysql_exec(proj, 'SELECT COUNT(*) FROM tb_voucher_order;'))
    red_stock_before = int(redis_exec(proj, 'GET', 'seckill:stock:1'))

    # Start light_observer (without wait-loadgen; start immediately with jcmd at 5,10,14s)
    obs_proc = subprocess.Popen([
        sys.executable, str(SCRATCH / 'light_observer.py'),
        '--project', proj, '--out-dir', str(out),
        '--duration-sec', str(args.duration + 12),
        '--jcmd-offsets', '5,10,14',
    ], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

    # 1s DB order count poller during injection + drain
    db_series = []
    stop_db = threading.Event()
    def poll_db():
        t0 = time.monotonic()
        while not stop_db.is_set():
            try:
                cnt = int(mysql_exec(proj, 'SELECT COUNT(*) FROM tb_voucher_order;'))
                db_series.append((round(time.monotonic() - t0, 3), cnt - db_before))
            except Exception:
                pass
            time.sleep(1.0)
    db_thr = threading.Thread(target=poll_db, daemon=True)
    time.sleep(1.0)
    db_thr.start()

    # Launch 8-worker node open-loop probe on isolated network
    t0 = time.monotonic()
    cp = subprocess.run([
        'docker', 'run', '--rm', '--network', net,
        '-v', f'{SCRATCH / "ceil_probe.js"}:/work/ceil_probe.js:ro',
        'node:20-alpine', 'node', '/work/ceil_probe.js',
        '--rate', str(args.rate), '--duration', str(args.duration),
        '--procs', str(args.procs), '--lanes', str(args.lanes),
        '--user-base', str(args.user_base),
    ], capture_output=True, text=True, timeout=args.duration + 60)
    t_inject_end = time.monotonic() - t0
    if cp.returncode != 0:
        print('PROBE ERROR:', cp.stderr)
        sys.exit(cp.returncode)

    probe_res = json.loads(cp.stdout.strip().splitlines()[-1])
    target_total = db_before + probe_res['ok']

    # Wait for DB drain (up to 30s)
    t_drain0 = time.monotonic()
    db_now = db_before
    while time.monotonic() - t_drain0 < 30.0:
        db_now = int(mysql_exec(proj, 'SELECT COUNT(*) FROM tb_voucher_order;'))
        if db_now >= target_total:
            break
        time.sleep(0.2)
    db_drain_sec = round(time.monotonic() - t_drain0, 3)

    stop_db.set()
    db_thr.join(timeout=3)
    obs_out, obs_err = obs_proc.communicate(timeout=40)

    # Full conservation check: DB orders, 16-bucket sum, Redis stock, Redis SCARD
    b_sum = int(mysql_exec(proj, 'SELECT SUM(stock) FROM tb_voucher_stock_bucket WHERE voucher_id=1;'))
    red_stock = int(redis_exec(proj, 'GET', 'seckill:stock:1'))
    red_users = int(redis_exec(proj, 'SCARD', 'seckill:order:1'))
    conserved = (db_now == target_total) and (b_sum + db_now == 1_000_000) and (red_stock == b_sum) and (red_users == db_now)

    # Compute in-window persistence TPS slope from db_series between t=3s and t=duration-1s
    in_win = [(t, c) for t, c in db_series if 2.0 <= t <= args.duration + 0.5]
    slope_tps = None
    if len(in_win) >= 3:
        n = len(in_win)
        mx = sum(t for t, _ in in_win) / n
        my = sum(c for _, c in in_win) / n
        den = sum((t - mx) ** 2 for t, _ in in_win)
        if den > 0:
            slope_tps = round(sum((t - mx) * (c - my) for t, c in in_win) / den, 1)

    obs_sum = parse_obs(out / 'obs.jsonl')
    jcmds = summarize_jcmds(out)
    report = {
        'rate': args.rate,
        'probe': probe_res,
        'db_persisted_delta': db_now - db_before,
        'db_drain_sec': db_drain_sec,
        'in_window_persist_slope_tps': slope_tps,
        'conserved': conserved,
        'conservation_detail': {'db_orders': db_now, 'target': target_total, 'bucket_sum': b_sum, 'redis_stock': red_stock, 'redis_users': red_users},
        'obs': obs_sum,
        'jcmd_brief': [{'file': j['file'], 'thr': j['total_threads'], 'http_top': j['http_busy_top'][:4], 'cons': j['consumer_top']} for j in jcmds],
    }
    (out / 'ceil_report.json').write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(report, indent=2))


if __name__ == '__main__':
    main()
