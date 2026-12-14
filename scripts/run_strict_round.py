#!/usr/bin/env python3
"""Run a strict window-aligned 8-worker open-loop round with:
1) Runtime persistence & Publisher Confirm before/after evidence (MySQL dual-1/binlog, Redis AOF, MQ durable + confirm=true + confirmed_total delta)
2) Aligned 1s DB/MQ sampling during [window_start, window_end) + light_observer (jcmd + cgroup CPU/mem/swap)
3) Full 4/4 per-order bidirectional reconciliation (orderId+userId exact match, 16-bucket conservation, Redis SMEMBERS exact match, 6 queues settled)
"""
import argparse, json, re, subprocess, sys, threading, time
from collections import Counter
from pathlib import Path

SCRATCH = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRATCH))
from run_step_with_obs import parse_obs, summarize_jcmds

SIX_QUEUES = (
    "order.create.queue",
    "order.delay.queue",
    "order.retry.5s.queue",
    "order.retry.30s.queue",
    "order.dlq.queue",
    "order.timeout.dlq",
)


def docker_exec(container, cmd, stdin_text=None, timeout=30):
    p = subprocess.run(
        ["docker", "exec", "-i", container, *cmd],
        input=stdin_text, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout
    )
    if p.returncode != 0:
        raise RuntimeError(f"docker exec {container} failed (rc={p.returncode}): {p.stderr[:400]}")
    return p.stdout


def mysql_query(proj, sql, timeout=30):
    return docker_exec(
        f"{proj}-mysql-1",
        ["sh", "-c", 'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" --batch --raw --skip-column-names voucher_cap_openloop'],
        stdin_text=sql, timeout=timeout
    )


def redis_cmd(proj, *args, timeout=30):
    return docker_exec(f"{proj}-redis-1", ["redis-cli", "--raw", *args], timeout=timeout)


def parse_prom_simple(text):
    out = {}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) >= 2:
            k = parts[0].split("{")[0]
            try:
                out[k] = float(parts[-1])
            except ValueError:
                pass
    return out


def capture_runtime_evidence(proj):
    # 1. MySQL runtime variables + master status + global status
    my_vars_raw = mysql_query(proj, """
SELECT 'innodb_flush_log_at_trx_commit', @@innodb_flush_log_at_trx_commit
UNION ALL SELECT 'sync_binlog', @@sync_binlog
UNION ALL SELECT 'log_bin', @@log_bin
UNION ALL SELECT 'binlog_format', @@binlog_format
UNION ALL SELECT 'transaction_isolation', @@transaction_isolation
UNION ALL SELECT 'innodb_doublewrite', @@innodb_doublewrite;
""")
    my_vars = dict(line.split("\t", 1) for line in my_vars_raw.strip().splitlines() if "\t" in line)

    master_raw = mysql_query(proj, "SHOW MASTER STATUS;").strip().splitlines()
    master_info = {}
    if master_raw:
        cols = master_raw[0].split("\t")
        if len(cols) >= 2:
            master_info = {"file": cols[0], "position": int(cols[1])}

    binlogs_raw = mysql_query(proj, "SHOW BINARY LOGS;").strip().splitlines()
    binlog_files = []
    binlog_total_bytes = 0
    for ln in binlogs_raw:
        cols = ln.split("\t")
        if len(cols) >= 2 and cols[1].isdigit():
            sz = int(cols[1])
            binlog_files.append({"file": cols[0], "size": sz})
            binlog_total_bytes += sz

    st_raw = mysql_query(proj, """
SHOW GLOBAL STATUS WHERE Variable_name IN (
  'Innodb_os_log_fsyncs','Innodb_data_fsyncs','Innodb_row_lock_waits','Innodb_row_lock_time',
  'Com_commit','Com_insert','Com_update','Binlog_cache_use','Binlog_cache_disk_use'
);
""")
    my_status = {}
    for line in st_raw.strip().splitlines():
        if "\t" in line:
            k, v = line.split("\t", 1)
            try:
                my_status[k] = int(v)
            except ValueError:
                my_status[k] = v

    # 2. Redis runtime config + INFO persistence
    red_cfg = {}
    for key in ("appendonly", "appendfsync", "maxmemory", "maxmemory-policy"):
        lines = redis_cmd(proj, "CONFIG", "GET", key).strip().splitlines()
        if len(lines) >= 2:
            red_cfg[key] = lines[1]
    red_info_raw = redis_cmd(proj, "INFO", "persistence")
    red_pers = {}
    for line in red_info_raw.splitlines():
        if ":" in line and not line.startswith("#"):
            k, v = line.split(":", 1)
            if k in ("aof_enabled", "aof_rewrite_in_progress", "aof_current_size", "aof_base_size", "aof_last_write_status", "aof_last_bgrewrite_status"):
                red_pers[k] = int(v) if v.isdigit() else v

    # 3. RabbitMQ runtime queues (durable), exchanges (durable), channels (confirm), connections, 15692/metrics
    q_raw = docker_exec(f"{proj}-rabbitmq-1", [
        "rabbitmqctl", "list_queues", "-q", "--no-table-headers", "-p", "capopen",
        "name", "durable", "messages", "messages_ready", "messages_unacknowledged", "consumers"
    ])
    queues = {}
    for line in q_raw.strip().splitlines():
        cols = line.split("\t")
        if len(cols) >= 6 and cols[2].isdigit():
            queues[cols[0]] = {
                "durable": cols[1] == "true",
                "messages": int(cols[2]),
                "ready": int(cols[3]),
                "unacked": int(cols[4]),
                "consumers": int(cols[5]),
            }

    ex_raw = docker_exec(f"{proj}-rabbitmq-1", ["rabbitmqctl", "list_exchanges", "-q", "--no-table-headers", "-p", "capopen", "name", "type", "durable"])
    exchanges = {}
    for line in ex_raw.strip().splitlines():
        cols = line.split("\t")
        if len(cols) >= 3 and cols[0].startswith("order."):
            exchanges[cols[0]] = {"type": cols[1], "durable": cols[2] == "true"}

    ch_raw = docker_exec(f"{proj}-rabbitmq-1", ["rabbitmqctl", "list_channels", "-q", "--no-table-headers", "number", "confirm", "transactional", "consumer_count", "messages_unconfirmed"])
    ch_confirm_true = 0
    ch_confirm_false = 0
    pub_ch_confirm_true = 0
    pub_ch_confirm_false = 0
    consumer_ch_total = 0
    ch_total = 0
    for line in ch_raw.strip().splitlines():
        cols = line.split("\t")
        if len(cols) >= 5 and cols[0].isdigit():
            ch_total += 1
            is_conf = (cols[1] == "true")
            c_cnt = int(cols[3]) if cols[3].isdigit() else 0
            if is_conf:
                ch_confirm_true += 1
            else:
                ch_confirm_false += 1
            if c_cnt > 0:
                consumer_ch_total += 1
            else:
                if is_conf:
                    pub_ch_confirm_true += 1
                else:
                    pub_ch_confirm_false += 1

    conn_raw = docker_exec(f"{proj}-rabbitmq-1", ["rabbitmqctl", "list_connections", "-q", "--no-table-headers", "name", "user", "channels", "client_properties"])
    pub_conns = len(re.findall(r'voucher-pub-\d+', conn_raw))
    conn_count = len([ln for ln in conn_raw.strip().splitlines() if ln.strip()])

    prom_raw = docker_exec(f"{proj}-rabbitmq-1", ["wget", "-qO-", "http://127.0.0.1:15692/metrics"])
    prom = parse_prom_simple(prom_raw)
    mq_metrics = {
        k: int(prom[k]) for k in (
            "rabbitmq_channels_opened_total", "rabbitmq_channels_closed_total",
            "rabbitmq_connections_opened_total", "rabbitmq_channels", "rabbitmq_connections",
            "rabbitmq_channel_messages_published_total", "rabbitmq_channel_messages_confirmed_total",
            "rabbitmq_channel_messages_delivered_ack_total", "rabbitmq_channel_messages_acked_total",
            "rabbitmq_channel_messages_redelivered_total", "rabbitmq_channel_messages_unroutable_returned_total",
            "rabbitmq_queue_messages_ready", "rabbitmq_queue_messages_unacked",
        ) if k in prom
    }

    return {
        "wall_ms": int(time.time() * 1000),
        "mysql": {
            "variables": my_vars,
            "master_status": master_info,
            "binlog_files_count": len(binlog_files),
            "binlog_total_bytes": binlog_total_bytes,
            "status": my_status,
        },
        "redis": {"config": red_cfg, "persistence": red_pers},
        "rabbitmq": {
            "queues": queues,
            "order_exchanges": exchanges,
            "channels_total": ch_total,
            "channels_confirm_true": ch_confirm_true,
            "channels_confirm_false": ch_confirm_false,
            "publisher_channels_confirm_true": pub_ch_confirm_true,
            "publisher_channels_confirm_false": pub_ch_confirm_false,
            "consumer_channels_total": consumer_ch_total,
            "connections_total": conn_count,
            "voucher_pub_connections": pub_conns,
            "prom_metrics": mq_metrics,
        },
    }


def calibrate_wsl_clock_scale(sample_sec=2.5):
    """Measure exact WSL2 guest hrtime / Windows host QPC ratio using one persistent container."""
    js = (
        f"const t0=process.hrtime.bigint(); process.stdout.write('T0\\n');"
        f"setTimeout(()=>{{const dt=Number(process.hrtime.bigint()-t0)/1e9; process.stdout.write('T1 '+dt+'\\n');}}, {int(sample_sec*1000)});"
    )
    p = subprocess.Popen(
        ["docker", "run", "--rm", "node:20-alpine", "node", "-e", js],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8", bufsize=1
    )
    q0 = None
    q1 = None
    guest_dt = None
    for line in p.stdout:
        s = line.strip()
        if s == "T0":
            q0 = time.perf_counter()
        elif s.startswith("T1 "):
            q1 = time.perf_counter()
            guest_dt = float(s.split()[1])
    p.wait(timeout=15)
    if q0 is None or q1 is None or guest_dt is None or (q1 - q0) <= 0.5:
        return 1.0
    scale = guest_dt / (q1 - q0)
    # Sanity clamp to [0.80, 1.20]
    return round(max(0.80, min(1.20, scale)), 6)


def ols_slope(points):
    if len(points) < 3:
        return None
    n = len(points)
    mx = sum(x for x, _ in points) / n
    my = sum(y for _, y in points) / n
    den = sum((x - mx) ** 2 for x, _ in points)
    if den <= 0:
        return None
    return round(sum((x - mx) * (y - my) for x, y in points) / den, 2)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--project", required=True)
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--rate", type=int, required=True)
    ap.add_argument("--duration", type=int, default=30)
    ap.add_argument("--procs", type=int, default=8)
    ap.add_argument("--lanes", type=int, default=512)
    ap.add_argument("--user-base", type=int, required=True)
    args = ap.parse_args()

    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    proj = args.project
    net = f"{proj}_isolated"

    # Baseline DB orders & buckets BEFORE round
    base_orders_raw = mysql_query(proj, "SELECT id, user_id, stock_bucket_id FROM tb_voucher_order;")
    base_order_ids = {}
    base_users = set()
    for line in base_orders_raw.splitlines():
        if "\t" in line:
            oid, uid, b = line.split("\t")
            base_order_ids[oid] = (int(uid), int(b))
            base_users.add(int(uid))
    base_count = len(base_order_ids)

    before_buckets = {}
    for line in mysql_query(proj, "SELECT bucket_id, stock FROM tb_voucher_stock_bucket WHERE voucher_id=1 ORDER BY bucket_id;").splitlines():
        if "\t" in line:
            b, st = line.split("\t")
            before_buckets[int(b)] = int(st)

    # Calibrate WSL2 guest clock vs Windows QPC so rate & duration match true real-time Windows QPC seconds
    clock_scale = calibrate_wsl_clock_scale(2.5)
    print(f"[QPC-CALIB] wsl_to_qpc_scale={clock_scale}", flush=True)

    # Capture BEFORE runtime persistence & confirm evidence
    rt_before = capture_runtime_evidence(proj)

    # Start light_observer (jcmd at 8, 18, 26s for 30s run)
    obs_dir = out / "obs"
    jcmd_off = "8,18,26" if args.duration >= 28 else "4,9,13"
    obs_proc = subprocess.Popen([
        sys.executable, str(SCRATCH / "light_observer.py"),
        "--project", proj, "--out-dir", str(obs_dir),
        "--duration-sec", str(args.duration + 14),
        "--jcmd-offsets", jcmd_off,
    ], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

    # Persistent 0.25s MySQL COUNT(*) stream via ONE docker exec (zero per-second docker exec churn!)
    samples = []
    stop_samp = threading.Event()
    max_s = (args.duration + 30) * 4
    mysql_loop_cmd = [
        "docker", "exec", "-i", f"{proj}-mysql-1", "sh", "-c",
        f'i=0; while [ $i -lt {max_s} ]; do '
        'C=$(mysql -uroot -p"$MYSQL_ROOT_PASSWORD" --batch --raw --skip-column-names -e "SELECT COUNT(*) FROM tb_voucher_order;" voucher_cap_openloop 2>/dev/null); '
        'if [ -n "$C" ]; then echo "$C"; fi; sleep 0.25; i=$((i+1)); done'
    ]
    mysql_samp_proc = subprocess.Popen(
        mysql_loop_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace", bufsize=1
    )

    def sample_reader():
        try:
            for line in mysql_samp_proc.stdout:
                if stop_samp.is_set():
                    break
                s = line.strip()
                if s.isdigit():
                    samples.append({"qpc": time.perf_counter(), "wall_ms": int(time.time() * 1000), "db_orders": int(s)})
        except Exception:
            pass

    samp_thr = threading.Thread(target=sample_reader, daemon=True)
    samp_thr.start()
    time.sleep(1.0)

    # Launch strict 8-worker QPC-calibrated open-loop loadgen and stamp exact WINDOW_START / WINDOW_END on Windows QPC!
    lg_proc = subprocess.Popen([
        "docker", "run", "--rm", "--network", net,
        "-v", f"{SCRATCH / 'strict_openloop.js'}:/work/strict_openloop.js:ro",
        "-v", f"{out}:/out",
        "node:20-alpine", "node", "/work/strict_openloop.js",
        "--rate", str(args.rate), "--duration", str(args.duration),
        "--procs", str(args.procs), "--lanes", str(args.lanes),
        "--user-base", str(args.user_base), "--clock-scale", str(clock_scale),
        "--out-dir", "/out",
    ], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace", bufsize=1)

    win_start_qpc = None
    win_start_wall_ms = None
    win_end_qpc = None
    win_end_wall_ms = None
    for line in lg_proc.stdout:
        st = line.strip()
        if st.startswith("WINDOW_START "):
            win_start_qpc = time.perf_counter()
            win_start_wall_ms = int(time.time() * 1000)
        elif st.startswith("WINDOW_END "):
            win_end_qpc = time.perf_counter()
            win_end_wall_ms = int(time.time() * 1000)
    lg_stderr = lg_proc.stderr.read()
    lg_rc = lg_proc.wait(timeout=args.duration + 90)
    if lg_rc != 0:
        stop_samp.set()
        try:
            mysql_samp_proc.terminate()
        except Exception:
            pass
        obs_proc.terminate()
        print("LOADGEN FAILED:", lg_stderr)
        sys.exit(lg_rc)

    cli = json.loads((out / "client_summary.json").read_text(encoding="utf-8"))
    target_total = base_count + cli["accepted_total"]
    if win_start_qpc is None:
        win_start_qpc = time.perf_counter() - args.duration
        win_start_wall_ms = int(time.time() * 1000) - args.duration * 1000
    if win_end_qpc is None:
        win_end_qpc = win_start_qpc + args.duration
        win_end_wall_ms = win_start_wall_ms + args.duration * 1000
    real_dur_sec = round(win_end_qpc - win_start_qpc, 4)

    # Check if persistent mysql_samp_proc ALREADY saw db_orders >= target_total right after WINDOW_END
    db_drain_qpc = None
    for s in samples:
        if s["qpc"] >= win_end_qpc - 0.1 and s["db_orders"] >= target_total:
            db_drain_qpc = max(win_end_qpc, s["qpc"])
            break

    # Poll exact DB & 6-queue live drain (using live rabbitmqctl list_queues, NOT 5s management cache!)
    mq_drain_qpc = None
    drain_log = []
    t_wait0 = time.monotonic()
    while time.monotonic() - t_wait0 < 60.0:
        now_qpc = time.perf_counter()
        db_now = int(mysql_query(proj, "SELECT COUNT(*) FROM tb_voucher_order;", timeout=10).strip())
        q_raw = docker_exec(f"{proj}-rabbitmq-1", [
            "rabbitmqctl", "list_queues", "-q", "--no-table-headers", "-p", "capopen",
            "name", "messages", "messages_ready", "messages_unacknowledged"
        ], timeout=10)
        q_tot = 0
        for ln in q_raw.strip().splitlines():
            cols = ln.split("\t")
            if len(cols) >= 4 and cols[0] in SIX_QUEUES and cols[1].isdigit():
                q_tot += int(cols[1]) + int(cols[2]) + int(cols[3])
        drain_log.append({"t_after_end_s": round(now_qpc - win_end_qpc, 3), "db_orders": db_now, "six_q_sum": q_tot})
        if db_drain_qpc is None and db_now >= target_total:
            db_drain_qpc = max(win_end_qpc, now_qpc)
        if db_drain_qpc is not None and q_tot == 0:
            mq_drain_qpc = max(win_end_qpc, now_qpc)
            break
        time.sleep(0.2)

    stop_samp.set()
    try:
        mysql_samp_proc.terminate()
        mysql_samp_proc.wait(timeout=3)
    except Exception:
        try:
            mysql_samp_proc.kill()
        except Exception:
            pass
    samp_thr.join(timeout=5)
    try:
        obs_proc.communicate(timeout=45)
    except subprocess.TimeoutExpired:
        obs_proc.kill()
        obs_proc.communicate()

    db_drain_sec = round(max(0.0, (db_drain_qpc or time.perf_counter()) - win_end_qpc), 3)
    mq_drain_sec = round(max(0.0, (mq_drain_qpc or time.perf_counter()) - win_end_qpc), 3)

    # Capture AFTER runtime persistence & confirm evidence
    rt_after = capture_runtime_evidence(proj)

    # Extract MQ ready/unacked 1s time series directly from light_observer obs.jsonl (both use Windows host wall_ms!)
    mq_series = []
    obs_path = obs_dir / "obs.jsonl"
    if obs_path.exists():
        for ln in obs_path.read_text(encoding="utf-8", errors="replace").splitlines():
            if not ln.strip():
                continue
            try:
                r = json.loads(ln)
            except Exception:
                continue
            if r.get("src") == "mq":
                line_txt = r.get("raw", "")
                kv = {}
                for tok in line_txt.split()[1:]:
                    if "=" in tok:
                        k, v = tok.split("=", 1)
                        try:
                            kv[k] = float(v)
                        except ValueError:
                            pass
                mq_series.append({
                    "wall_ms": r["wall_ms"],
                    "t_sec": round((r["wall_ms"] - win_start_wall_ms) / 1000.0, 3),
                    "mq_ready": int(kv.get("rabbitmq_queue_messages_ready", 0)),
                    "mq_unacked": int(kv.get("rabbitmq_queue_messages_unacked", 0)),
                })

    # Attach nearest MQ sample to each DB sample and save aligned inject_samples.jsonl (using exact Windows QPC t_sec!)
    with (out / "inject_samples.jsonl").open("w", encoding="utf-8") as f:
        for s in samples:
            s["t_sec"] = round(s["qpc"] - win_start_qpc, 3)
            if mq_series:
                nearest = min(mq_series, key=lambda m: abs(m["wall_ms"] - s["wall_ms"]))
                if abs(nearest["wall_ms"] - s["wall_ms"]) <= 1500:
                    s["mq_ready"] = nearest["mq_ready"]
                    s["mq_unacked"] = nearest["mq_unacked"]
            out_row = {k: v for k, v in s.items() if k != "qpc"}
            f.write(json.dumps(out_row) + "\n")

    # Compute strictly QPC-aligned persistence & backlog slopes
    in_win_samples = [s for s in samples if 0.0 <= s["t_sec"] <= real_dur_sec + 0.3]
    mid_samples = [s for s in in_win_samples if 2.0 <= s["t_sec"] <= real_dur_sec - 0.5]
    persist_slope = ols_slope([(s["t_sec"], s["db_orders"] - base_count) for s in mid_samples])

    mq_in_win = [m for m in mq_series if 0.0 <= m["t_sec"] <= real_dur_sec + 0.5]
    mq_mid = [m for m in mq_in_win if 2.0 <= m["t_sec"] <= real_dur_sec - 0.5]
    mq_backlog_slope = ols_slope([(m["t_sec"], m["mq_ready"] + m["mq_unacked"]) for m in mq_mid])

    # Linearly interpolate client accepted_cum mapped onto exact real_dur_sec
    series_map = {0: 0}
    for row in cli["window_series"]:
        series_map[row["sec"]] = row["accepted_cum"]

    def interp_accepted(t_sec):
        if t_sec <= 0:
            return 0.0
        # Map real QPC t_sec in [0, real_dur_sec] linearly onto [0, args.duration]
        scaled_t = (t_sec / real_dur_sec) * args.duration if real_dur_sec > 0 else t_sec
        if scaled_t >= args.duration:
            return float(series_map[args.duration])
        lo = int(scaled_t)
        hi = lo + 1
        frac = scaled_t - lo
        return series_map[lo] + frac * (series_map[hi] - series_map[lo])

    amp_pts = []
    for s in mid_samples:
        acc_c = interp_accepted(s["t_sec"])
        pers_c = s["db_orders"] - base_count
        amp_pts.append((s["t_sec"], acc_c - pers_c))
    amp_slope = ols_slope(amp_pts)
    amp_max = int(round(max((y for _, y in amp_pts), default=0)))

    # Interpolate persisted orders at exact t_sec == real_dur_sec
    before_end = [s for s in samples if s["t_sec"] <= real_dur_sec]
    after_end = [s for s in samples if s["t_sec"] >= real_dur_sec]
    if before_end and after_end and before_end[-1]["t_sec"] < after_end[0]["t_sec"]:
        s0, s1 = before_end[-1], after_end[0]
        frac = (real_dur_sec - s0["t_sec"]) / (s1["t_sec"] - s0["t_sec"])
        orders_at_end = int(round((s0["db_orders"] + frac * (s1["db_orders"] - s0["db_orders"])) - base_count))
    elif before_end:
        orders_at_end = before_end[-1]["db_orders"] - base_count
    else:
        orders_at_end = 0
    real_written_qps = round(cli["written_in_window"] / real_dur_sec, 2)
    real_accepted_qps = round(cli["accepted_in_window"] / real_dur_sec, 2)
    inject_persist_tps = round(orders_at_end / real_dur_sec, 2)
    mq_ready_max = max((m["mq_ready"] for m in mq_in_win), default=0)
    mq_unack_max = max((m["mq_unacked"] for m in mq_in_win), default=0)

    # ==================== STRICT 4/4 PER-ORDER BIDIRECTIONAL RECONCILIATION ====================
    t_rec0 = time.monotonic()
    confirmed = {}
    dup_conf = 0
    malformed_conf = 0
    for cf in sorted(out.glob("confirmed_p*.txt")):
        for line in cf.read_text(encoding="utf-8").splitlines():
            parts = line.split("\t")
            if len(parts) != 2 or not parts[0].isdigit() or not parts[1].isdigit():
                malformed_conf += 1
                continue
            oid, uid = parts[0], int(parts[1])
            if oid in confirmed:
                dup_conf += 1
            confirmed[oid] = uid

    # Dump full DB orders
    after_orders_raw = mysql_query(proj, "SELECT id, user_id, voucher_id, stock_bucket_id, status FROM tb_voucher_order;", timeout=60)
    delta_db = {}
    all_db_users = set()
    dup_db_uv = 0
    seen_uv = set()
    delta_by_bucket = Counter()
    mutated_base = 0
    bad_rows = 0
    for line in after_orders_raw.splitlines():
        if not line:
            continue
        oid, uid_s, vid_s, b_s, st_s = line.split("\t")
        uid, vid, b, st = int(uid_s), int(vid_s), int(b_s), int(st_s)
        if vid != 1 or not (0 <= b < 16):
            bad_rows += 1
        uv = (uid, vid)
        if uv in seen_uv:
            dup_db_uv += 1
        seen_uv.add(uv)
        all_db_users.add(uid)
        if oid in base_order_ids:
            if base_order_ids[oid] != (uid, b):
                mutated_base += 1
        else:
            delta_db[oid] = uid
            delta_by_bucket[b] += 1

    # 1) Confirmed IDs exact bidirectional match
    missing_in_db = len(confirmed.keys() - delta_db.keys())
    extra_in_db = len(delta_db.keys() - confirmed.keys())
    uid_mismatch = sum(1 for oid, uid in confirmed.items() if delta_db.get(oid) != uid)
    confirmed_ids_exact = (
        malformed_conf == 0 and dup_conf == 0 and len(confirmed) == cli["accepted_total"]
        and missing_in_db == 0 and extra_in_db == 0 and uid_mismatch == 0
        and dup_db_uv == 0 and mutated_base == 0 and bad_rows == 0
    )

    # 2) Per-bucket conservation across all 16 buckets
    after_buckets = {}
    for line in mysql_query(proj, "SELECT bucket_id, stock FROM tb_voucher_stock_bucket WHERE voucher_id=1 ORDER BY bucket_id;").splitlines():
        if "\t" in line:
            b, st = line.split("\t")
            after_buckets[int(b)] = int(st)
    bucket_mismatches = {}
    for b in range(16):
        expected = before_buckets[b] - delta_by_bucket[b]
        actual = after_buckets.get(b, -1)
        if actual != expected or actual < 0:
            bucket_mismatches[b] = {"before": before_buckets[b], "delta_orders": delta_by_bucket[b], "expected": expected, "actual": actual}
    per_bucket_conserved = (len(bucket_mismatches) == 0)

    # 3) Redis exact user set bidirectional match + stock exact match + pending ZSET drained
    red_stock_after = int(redis_cmd(proj, "GET", "seckill:stock:1").strip())
    red_refund_scard = int(redis_cmd(proj, "SCARD", "seckill:refund:1").strip())
    red_pending_zcard = int(redis_cmd(proj, "HLEN", "seckill:pending:1").strip() or "0")
    red_users_raw = redis_cmd(proj, "SMEMBERS", "seckill:order:1", timeout=60)
    red_users = {int(x) for x in red_users_raw.splitlines() if x.strip().isdigit()}
    red_missing = len(all_db_users - red_users)
    red_extra = len(red_users - all_db_users)
    redis_users_exact = (
        red_missing == 0 and red_extra == 0
        and red_stock_after == sum(after_buckets.values())
        and red_refund_scard == 0
        and red_pending_zcard == 0
    )

    # 4) All 6 queues settled
    six_q_state = {q: rt_after["rabbitmq"]["queues"].get(q) for q in SIX_QUEUES}
    all_six_settled = all(
        six_q_state[q] is not None and six_q_state[q]["messages"] == 0 and six_q_state[q]["ready"] == 0 and six_q_state[q]["unacked"] == 0
        for q in SIX_QUEUES
    )
    recon_sec = round(time.monotonic() - t_rec0, 2)

    # Runtime deltas
    mb, ma = rt_before["mysql"], rt_after["mysql"]
    rb, ra = rt_before["redis"], rt_after["redis"]
    qb, qa = rt_before["rabbitmq"], rt_after["rabbitmq"]
    rt_deltas = {
        "mysql_dual1_verified": (
            ma["variables"].get("innodb_flush_log_at_trx_commit") == "1"
            and ma["variables"].get("sync_binlog") == "1"
            and ma["variables"].get("log_bin") == "1"
            and ma["variables"].get("transaction_isolation") == "REPEATABLE-READ"
            and ma["variables"].get("innodb_doublewrite") == "ON"
        ),
        "mysql_binlog_before": mb["master_status"],
        "mysql_binlog_after": ma["master_status"],
        "mysql_binlog_bytes_advanced": ma.get("binlog_total_bytes", 0) - mb.get("binlog_total_bytes", 0),
        "mysql_innodb_os_log_fsyncs_delta": ma["status"].get("Innodb_os_log_fsyncs", 0) - mb["status"].get("Innodb_os_log_fsyncs", 0),
        "mysql_innodb_row_lock_waits_delta": ma["status"].get("Innodb_row_lock_waits", 0) - mb["status"].get("Innodb_row_lock_waits", 0),
        "mysql_innodb_row_lock_time_delta_ms": ma["status"].get("Innodb_row_lock_time", 0) - mb["status"].get("Innodb_row_lock_time", 0),
        "mysql_com_commit_delta": ma["status"].get("Com_commit", 0) - mb["status"].get("Com_commit", 0),
        "redis_aof_verified": (
            ra["config"].get("appendonly") == "yes"
            and ra["config"].get("maxmemory-policy") == "noeviction"
            and ra["persistence"].get("aof_enabled") == 1
            and ra["persistence"].get("aof_last_write_status") == "ok"
        ),
        "redis_aof_size_before": rb["persistence"].get("aof_current_size"),
        "redis_aof_size_after": ra["persistence"].get("aof_current_size"),
        "redis_aof_size_delta_bytes": (ra["persistence"].get("aof_current_size", 0) - rb["persistence"].get("aof_current_size", 0)),
        "mq_all_six_queues_durable": all(qa["queues"].get(q, {}).get("durable") is True for q in SIX_QUEUES),
        "mq_all_order_exchanges_durable": all(v.get("durable") is True for v in qa["order_exchanges"].values()) and len(qa["order_exchanges"]) >= 4,
        "mq_voucher_pub_connections": qa["voucher_pub_connections"],
        "mq_channels_confirm_true": qa["channels_confirm_true"],
        "mq_channels_confirm_false": qa["channels_confirm_false"],
        "mq_publisher_channels_confirm_true": qa["publisher_channels_confirm_true"],
        "mq_publisher_channels_confirm_false": qa["publisher_channels_confirm_false"],
        "mq_consumer_channels_total": qa["consumer_channels_total"],
        "mq_published_delta": qa["prom_metrics"].get("rabbitmq_channel_messages_published_total", 0) - qb["prom_metrics"].get("rabbitmq_channel_messages_published_total", 0),
        "mq_confirmed_delta": qa["prom_metrics"].get("rabbitmq_channel_messages_confirmed_total", 0) - qb["prom_metrics"].get("rabbitmq_channel_messages_confirmed_total", 0),
        "mq_acked_delta": qa["prom_metrics"].get("rabbitmq_channel_messages_acked_total", 0) - qb["prom_metrics"].get("rabbitmq_channel_messages_acked_total", 0),
        "mq_redelivered_delta": qa["prom_metrics"].get("rabbitmq_channel_messages_redelivered_total", 0) - qb["prom_metrics"].get("rabbitmq_channel_messages_redelivered_total", 0),
        "mq_unroutable_delta": qa["prom_metrics"].get("rabbitmq_channel_messages_unroutable_returned_total", 0) - qb["prom_metrics"].get("rabbitmq_channel_messages_unroutable_returned_total", 0),
        "mq_channels_opened_delta": qa["prom_metrics"].get("rabbitmq_channels_opened_total", 0) - qb["prom_metrics"].get("rabbitmq_channels_opened_total", 0),
        "mq_channels_closed_delta": qa["prom_metrics"].get("rabbitmq_channels_closed_total", 0) - qb["prom_metrics"].get("rabbitmq_channels_closed_total", 0),
    }

    obs_sum = parse_obs(obs_dir / "obs.jsonl")
    jcmds = summarize_jcmds(obs_dir)

    verdict = {
        "project": proj,
        "clock_basis": "windows_qpc_calibrated",
        "wsl_to_qpc_scale": clock_scale,
        "rate": args.rate,
        "planned_duration_sec": args.duration,
        "real_window_duration_sec": real_dur_sec,
        "rates": {
            "planned_slots": cli["planned"],
            "written_total": cli["written_total"],
            "written_in_window": cli["written_in_window"],
            "written_qps": real_written_qps,
            "send_rate_ratio": cli["send_rate_ratio"],
            "accepted_total": cli["accepted_total"],
            "accepted_in_window": cli["accepted_in_window"],
            "accepted_qps": real_accepted_qps,
            "orders_at_inject_end": orders_at_end,
            "inject_persisted_tps": inject_persist_tps,
            "inject_persisted_slope_tps": persist_slope,
            "inject_persist_to_accept_ratio": round(inject_persist_tps / real_accepted_qps, 4) if real_accepted_qps else 0,
            "persisted_orders": len(delta_db),
            "post_drain_avg_tps": round(len(delta_db) / (real_dur_sec + db_drain_sec), 2),
        },
        "latency_ms": {
            "client_delay_p99_ms": cli["client_delay_p99_ms"],
            "http_resp_p50_ms": cli["http_resp_p50_ms"],
            "http_resp_p95_ms": cli["http_resp_p95_ms"],
            "http_resp_p99_ms": cli["http_resp_p99_ms"],
            "slot_to_http_p50_ms": cli["slot_to_http_p50_ms"],
            "slot_to_http_p95_ms": cli["slot_to_http_p95_ms"],
            "slot_to_http_p99_ms": cli["slot_to_http_p99_ms"],
        },
        "errors": {"err": cli["err"], "uncertain": cli["uncertain"], "dropped": cli["dropped"], "cats": cli["cats"]},
        "backlog": {
            "db_drain_sec": db_drain_sec,
            "mq_six_queues_drain_sec": mq_drain_sec,
            "mq_ready_max": mq_ready_max,
            "mq_unacked_max": mq_unack_max,
            "mq_backlog_slope_per_sec": mq_backlog_slope,
            "accept_minus_persist_max": amp_max,
            "accept_minus_persist_slope_per_sec": amp_slope,
        },
        "client_health": {
            "procs": cli["procs"],
            "lanes_total": cli["lanes_total"],
            "max_in_flight": cli["max_in_flight_sum"],
            "lane_utilization": cli["lane_utilization"],
            "client_cpu_pct_max": cli["client_cpu_pct_max"],
            "client_event_loop_p99_ms_max": cli["client_event_loop_p99_ms_max"],
        },
        "reconciliation": {
            "confirmed_ids_exact_match": confirmed_ids_exact,
            "per_bucket_conservation": per_bucket_conserved,
            "redis_users_exact_match": redis_users_exact,
            "all_six_queues_settled": all_six_settled,
            "all_four_pass": confirmed_ids_exact and per_bucket_conserved and redis_users_exact and all_six_settled,
            "detail": {
                "confirmed_count": len(confirmed), "db_delta_count": len(delta_db),
                "missing_in_db": missing_in_db, "extra_in_db": extra_in_db, "uid_mismatch": uid_mismatch,
                "dup_db_uv": dup_db_uv, "bucket_mismatches": bucket_mismatches,
                "redis_missing": red_missing, "redis_extra": red_extra,
                "redis_stock": red_stock_after, "db_bucket_sum": sum(after_buckets.values()),
                "redis_pending_zcard": red_pending_zcard,
                "recon_wall_sec": recon_sec,
            },
        },
        "runtime_persistence_proof": rt_deltas,
        "obs_summary": obs_sum,
        "jcmd_brief": [{"file": j["file"], "thr": j["total_threads"], "http_top": j["http_busy_top"][:3], "cons": j["consumer_top"]} for j in jcmds],
    }

    (out / "strict_verdict.json").write_text(json.dumps(verdict, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    (out / "runtime_persistence_evidence.json").write_text(
        json.dumps({"before": rt_before, "after": rt_after, "deltas": rt_deltas}, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8"
    )
    (out / "drain_poll.json").write_text(json.dumps(drain_log, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({
        "rates": verdict["rates"],
        "latency_ms": verdict["latency_ms"],
        "errors": verdict["errors"],
        "backlog": verdict["backlog"],
        "client_health": verdict["client_health"],
        "reconciliation": verdict["reconciliation"],
        "runtime_persistence_proof": verdict["runtime_persistence_proof"],
        "obs_summary": verdict["obs_summary"],
    }, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
