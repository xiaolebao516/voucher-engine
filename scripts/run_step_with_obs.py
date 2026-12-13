#!/usr/bin/env python3
"""Run an openloop_capacity_gate.py step together with light_observer.py and print a structured summary."""
import argparse, json, os, re, subprocess, sys, time
from pathlib import Path
from collections import Counter

SCRATCH = Path(__file__).resolve().parent


def parse_obs(obs_path: Path):
    by_src = {'app': [], 'mq': [], 'red': [], 'mys': []}
    if not obs_path.exists():
        return {}
    for line in obs_path.read_text(encoding='utf-8', errors='replace').splitlines():
        try:
            row = json.loads(line)
        except Exception:
            continue
        src = row.get('src')
        raw = row.get('raw', '')
        kv = {'wall_ms': row['wall_ms']}
        for tok in raw.split()[1:]:
            if '=' in tok:
                k, v = tok.split('=', 1)
                try:
                    kv[k] = float(v)
                except ValueError:
                    kv[k] = v
        if src in by_src:
            by_src[src].append(kv)

    summary = {}
    for src, rows in by_src.items():
        if len(rows) < 2:
            summary[src] = {'rows': len(rows)}
            continue
        # compute per-second CPU cores from usage_usec deltas
        cores = []
        for a, b in zip(rows, rows[1:]):
            dt_s = (b['wall_ms'] - a['wall_ms']) / 1000.0
            if dt_s > 0.2 and 'usage_usec' in a and 'usage_usec' in b:
                cores.append((b['usage_usec'] - a['usage_usec']) / 1e6 / dt_s)
        s = {
            'rows': len(rows),
            'cpu_cores_avg': round(sum(cores)/len(cores), 2) if cores else None,
            'cpu_cores_max': round(max(cores), 2) if cores else None,
            'nr_throttled_delta': int((rows[-1].get('nr_throttled', 0) or 0) - (rows[0].get('nr_throttled', 0) or 0)),
            'mem_mib_max': round(max((r.get('mem', 0) for r in rows), default=0) / (1024*1024), 1),
        }
        if src == 'mq':
            s['ch_opened_start'] = int(rows[0].get('rabbitmq_channels_opened_total', 0))
            s['ch_opened_end'] = int(rows[-1].get('rabbitmq_channels_opened_total', 0))
            s['ch_opened_delta'] = s['ch_opened_end'] - s['ch_opened_start']
            s['ch_closed_delta'] = int(rows[-1].get('rabbitmq_channels_closed_total', 0) - rows[0].get('rabbitmq_channels_closed_total', 0))
            s['ch_live_max'] = int(max((r.get('rabbitmq_channels', 0) for r in rows), default=0))
            s['conn_opened_end'] = int(rows[-1].get('rabbitmq_connections_opened_total', 0))
            s['conn_live_max'] = int(max((r.get('rabbitmq_connections', 0) for r in rows), default=0))
            s['q_ready_max'] = int(max((r.get('rabbitmq_queue_messages_ready', 0) for r in rows), default=0))
            s['q_unacked_max'] = int(max((r.get('rabbitmq_queue_messages_unacked', 0) for r in rows), default=0))
            s['redelivered_delta'] = int(rows[-1].get('rabbitmq_channel_messages_redelivered_total', 0) - rows[0].get('rabbitmq_channel_messages_redelivered_total', 0))
            s['unroutable_delta'] = int(rows[-1].get('rabbitmq_channel_messages_unroutable_returned_total', 0) - rows[0].get('rabbitmq_channel_messages_unroutable_returned_total', 0))
        elif src == 'app':
            s['tomcat_busy_max'] = int(max((r.get('tomcat_threads_busy_threads', 0) for r in rows), default=0))
            s['tomcat_curr_max'] = int(max((r.get('tomcat_threads_current_threads', 0) for r in rows), default=0))
            s['hikari_active_max'] = int(max((r.get('hikaricp_connections_active', 0) for r in rows), default=0))
            s['hikari_pending_max'] = int(max((r.get('hikaricp_connections_pending', 0) for r in rows), default=0))
            s['jvm_thr_max'] = int(max((r.get('jvm_threads_live_threads', 0) for r in rows), default=0))
            s['proc_thr_max'] = int(max((r.get('proc_thr', 0) for r in rows), default=0))
            s['gc_minor_cnt_delta'] = int(rows[-1].get('jvm_gc_pause_seconds_count_minor', 0) - rows[0].get('jvm_gc_pause_seconds_count_minor', 0))
            s['gc_minor_ms_delta'] = round((rows[-1].get('jvm_gc_pause_seconds_sum_minor', 0) - rows[0].get('jvm_gc_pause_seconds_sum_minor', 0)) * 1000, 1)
            s['gc_major_cnt_delta'] = int(rows[-1].get('jvm_gc_pause_seconds_count_major', 0) - rows[0].get('jvm_gc_pause_seconds_count_major', 0))
            s['gc_major_ms_delta'] = round((rows[-1].get('jvm_gc_pause_seconds_sum_major', 0) - rows[0].get('jvm_gc_pause_seconds_sum_major', 0)) * 1000, 1)
        elif src == 'red':
            s['vm_mem_avail_min_gib'] = round(min((r.get('MemAvailable', 0) for r in rows if r.get('MemAvailable', 0) > 0), default=0) / (1024*1024), 2)
            s['pswpout_delta'] = int(rows[-1].get('pswpout', 0) - rows[0].get('pswpout', 0))
            s['pswpin_delta'] = int(rows[-1].get('pswpin', 0) - rows[0].get('pswpin', 0))
        summary[src] = s
    return summary


def summarize_jcmds(obs_dir: Path):
    res = []
    for f in sorted(obs_dir.glob('jcmd_*.txt')):
        txt = f.read_text(encoding='utf-8', errors='replace')
        blocks = re.split(r'\r?\n\r?\n(?=")', txt)
        prefixes = Counter()
        rcf_frames = Counter()
        http_busy = Counter()
        consumer_frames = Counter()
        total = 0
        for b in blocks:
            m = re.match(r'^"([^"]+)"', b)
            if not m:
                continue
            total += 1
            name = m.group(1)
            pref = re.sub(r'[-_]?\d+$', '', name)
            prefixes[pref] += 1
            sm = re.search(r'java\.lang\.Thread\.State:\s+([^\r\n]+)', b)
            st = sm.group(1).strip() if sm else 'UNKNOWN'
            frames = re.findall(r'\tat ([^\r\n]+)', b)
            first_app = next((fr for fr in frames if any(p in fr for p in (
                'com.voucher.', 'org.springframework.amqp.', 'com.rabbitmq.',
                'io.lettuce.', 'com.mysql.', 'com.zaxxer.'
            ))), frames[0] if frames else 'NONE')
            if name.startswith('rabbitConnectionFactory'):
                if 'ThreadPoolExecutor.getTask' in ''.join(frames[:4]):
                    rcf_frames['IDLE_getTask'] += 1
                else:
                    rcf_frames[f'{st} | {first_app}'] += 1
            elif name.startswith('http-nio-8081-exec'):
                if 'ThreadPoolExecutor.getTask' not in ''.join(frames[:4]):
                    http_busy[f'{st} | {first_app}'] += 1
            elif 'SimpleAsyncTaskExecutor' in name or 'orderCreate' in name or 'RabbitListener' in name or 'org.springframework.amqp.rabbit.RabbitListenerEndpointContainer' in name:
                consumer_frames[f'{st} | {first_app}'] += 1
        res.append({
            'file': f.name,
            'total_threads': total,
            'top_prefixes': prefixes.most_common(6),
            'rcf_active': [(k, v) for k, v in rcf_frames.most_common(6) if k != 'IDLE_getTask'],
            'rcf_idle': rcf_frames.get('IDLE_getTask', 0),
            'http_busy_cnt': sum(http_busy.values()),
            'http_busy_top': http_busy.most_common(6),
            'consumer_top': consumer_frames.most_common(5),
        })
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--run-dir', required=True)
    ap.add_argument('--project', required=True)
    ap.add_argument('--rate', type=int, required=True)
    ap.add_argument('--duration-sec', type=int, required=True)
    ap.add_argument('--step-name', required=True)
    ap.add_argument('--calib-verdict', required=True)
    ap.add_argument('--user-base-offset', type=int, required=True)
    ap.add_argument('--lanes', type=int, default=512)
    ap.add_argument('--allow-warm-baseline', action='store_true')
    ap.add_argument('--jcmd-offsets', default='4,9,13')
    ap.add_argument('--obs-extra-sec', type=int, default=12)
    args = ap.parse_args()

    run_dir = Path(args.run_dir)
    step_dir = run_dir / 'out' / args.step_name
    obs_dir = run_dir / 'out' / f'obs_{args.step_name}'
    obs_dur = args.duration_sec + args.obs_extra_sec

    obs_cmd = [
        sys.executable, str(SCRATCH / 'light_observer.py'),
        '--project', args.project,
        '--out-dir', str(obs_dir),
        '--duration-sec', str(obs_dur),
        '--jcmd-offsets', args.jcmd_offsets,
        '--wait-loadgen',
    ]
    obs_proc = subprocess.Popen(obs_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    time.sleep(1.5)

    gate_cmd = [
        sys.executable, str(run_dir / 'openloop_capacity_gate.py'),
        'run-step',
        '--windows-qpc',
        '--run-dir', str(run_dir),
        '--step-dir', str(step_dir),
        '--rate', str(args.rate),
        '--duration-sec', str(args.duration_sec),
        '--procs', '4',
        '--lanes', str(args.lanes),
        '--calib', str(args.calib_verdict),
        '--user-base-offset', str(args.user_base_offset),
    ]
    if args.allow_warm_baseline:
        gate_cmd.append('--allow-warm-baseline')

    t0 = time.monotonic()
    gp = subprocess.run(gate_cmd, capture_output=True, text=True, encoding='utf-8', errors='replace')
    elapsed = round(time.monotonic() - t0, 2)

    if gp.returncode != 0 and elapsed < 5.0:
        obs_proc.terminate()
        try:
            obs_out, obs_err = obs_proc.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            obs_proc.kill()
            obs_out, obs_err = obs_proc.communicate()
    else:
        try:
            obs_out, obs_err = obs_proc.communicate(timeout=obs_dur + 30)
        except subprocess.TimeoutExpired:
            obs_proc.kill()
            obs_out, obs_err = obs_proc.communicate()

    print(f'=== STEP {args.step_name} ({args.rate} QPS x {args.duration_sec}s) rc={gp.returncode} wall={elapsed}s ===')
    if gp.returncode != 0:
        print('GATE STDERR:', gp.stderr[-1500:])
    if gp.stdout.strip():
        print('GATE STDOUT:', gp.stdout.strip()[-1500:])
    print('OBS:', obs_out.strip(), obs_err.strip())

    # Load step_verdict.json
    sv_path = step_dir / 'step_verdict.json'
    if sv_path.exists():
        sv = json.loads(sv_path.read_text(encoding='utf-8'))
        key_summary = {
            'verdict': sv.get('verdict'),
            'should_stop_ladder': sv.get('should_stop_ladder'),
            'reasons': sv.get('reasons'),
            'rates': sv.get('rates'),
            'latency_ms': sv.get('latency_ms'),
            'errors': sv.get('errors'),
            'backlog': {k: v for k, v in sv.get('backlog', {}).items() if k != 'inject_persisted_tps_series'},
            'db_efficiency': sv.get('db_efficiency'),
            'client_health': sv.get('client_health'),
            'reconciliation': sv.get('reconciliation'),
        }
        print('VERDICT_SUMMARY:', json.dumps(key_summary, indent=2))
    else:
        print('NO step_verdict.json found at', sv_path)

    obs_sum = parse_obs(obs_dir / 'obs.jsonl')
    print('OBS_SUMMARY:', json.dumps(obs_sum, indent=2))

    jcmds = summarize_jcmds(obs_dir)
    print('JCMD_SUMMARY:', json.dumps(jcmds, indent=2))


if __name__ == '__main__':
    main()
