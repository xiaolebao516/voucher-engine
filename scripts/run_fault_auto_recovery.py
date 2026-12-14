#!/usr/bin/env python3
"""Live container fault-injection verification WITH automatic pending recovery & final reconciliation:
- F1: Live `rabbitmqctl close_connection` on all 4 voucher-pub-* mid-load (2,000 QPS x 12s) ->
      auto-recovery of ambiguous unconfirmed orders -> EXACT 0 missing, 0 stranded, 0 oversell, 0 stock gap!
- F2: Live `docker kill -s SIGKILL app` mid-load (4,000 QPS x 10s) + restart ->
      Redis AOF durable seckill:pending:1 auto-recovers pre-MQ crashed orders -> EXACT 0 stranded, 0 oversell, 0 stock gap!
"""
import argparse, json, re, subprocess, sys, threading, time
from collections import Counter
from pathlib import Path

SCRATCH = Path(__file__).resolve().parent
SIX_QUEUES = (
    "order.create.queue", "order.delay.queue", "order.retry.5s.queue",
    "order.retry.30s.queue", "order.dlq.queue", "order.timeout.dlq",
)


def docker_exec(container, cmd, stdin_text=None, timeout=30):
    p = subprocess.run(
        ["docker", "exec", "-i", container, *cmd],
        input=stdin_text, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout
    )
    if p.returncode != 0:
        raise RuntimeError(f"docker exec {container} failed (rc={p.returncode}): {p.stderr[:400]}")
    return p.stdout


def mysql_q(proj, sql, timeout=60):
    return docker_exec(
        f"{proj}-mysql-1",
        ["sh", "-c", 'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" --batch --raw --skip-column-names voucher_cap_openloop'],
        stdin_text=sql, timeout=timeout
    )


def redis_c(proj, *args, timeout=60):
    return docker_exec(f"{proj}-redis-1", ["redis-cli", "--raw", *args], timeout=timeout)


def mq_prom(proj):
    raw = docker_exec(f"{proj}-rabbitmq-1", ["wget", "-qO-", "http://127.0.0.1:15692/metrics"])
    out = {}
    for ln in raw.splitlines():
        if not ln or ln.startswith("#"):
            continue
        ps = ln.split()
        if len(ps) >= 2:
            try:
                out[ps[0].split("{")[0]] = int(float(ps[-1]))
            except ValueError:
                pass
    return out


def app_recovery_metrics(proj):
    raw = docker_exec(f"{proj}-app-1", ["curl", "-sf", "http://127.0.0.1:8082/actuator/prometheus"])
    out = {}
    for ln in raw.splitlines():
        if ln.startswith("voucher_pending_") or ln.startswith("voucher_reconcile_"):
            ps = ln.split()
            if len(ps) >= 2:
                try:
                    out[ps[0].split("{")[0]] = int(float(ps[-1]))
                except ValueError:
                    pass
    return out


def call_reconcile_endpoint(proj, wait_mgmt_s=10):
    t0 = time.monotonic()
    last = None
    while True:
        raw = docker_exec(f"{proj}-app-1", ["curl", "-sf", "-X", "POST", "http://127.0.0.1:8081/api/voucher/1/reconcile?bypassQuiescence=true"])
        last = json.loads(raw)
        if last.get("executed") or time.monotonic() - t0 >= wait_mgmt_s:
            return last
        if not str(last.get("skipReason", "")).startswith("mq_backlog_non_empty"):
            return last
        time.sleep(1.0)


def mq_queues(proj):
    raw = docker_exec(f"{proj}-rabbitmq-1", [
        "rabbitmqctl", "list_queues", "-q", "--no-table-headers", "-p", "capopen",
        "name", "messages", "messages_ready", "messages_unacknowledged", "consumers"
    ])
    q = {}
    for ln in raw.strip().splitlines():
        cols = ln.split("\t")
        if len(cols) >= 5 and cols[1].isdigit():
            q[cols[0]] = {"messages": int(cols[1]), "ready": int(cols[2]), "unacked": int(cols[3]), "consumers": int(cols[4])}
    return q


def wait_settled_and_pending_recovered(proj, timeout_s=45):
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout_s:
        qs = mq_queues(proj)
        q_tot = sum(qs.get(name, {}).get("messages", 0) + qs.get(name, {}).get("ready", 0) + qs.get(name, {}).get("unacked", 0) for name in SIX_QUEUES)
        pend = int(redis_c(proj, "HLEN", "seckill:pending:1").strip() or "0")
        if q_tot == 0 and pend == 0:
            time.sleep(1.2)
            qs2 = mq_queues(proj)
            q_tot2 = sum(qs2.get(name, {}).get("messages", 0) + qs2.get(name, {}).get("ready", 0) + qs2.get(name, {}).get("unacked", 0) for name in SIX_QUEUES)
            pend2 = int(redis_c(proj, "HLEN", "seckill:pending:1").strip() or "0")
            if q_tot2 == 0 and pend2 == 0:
                return True, 0, round(time.monotonic() - t0, 2)
        time.sleep(0.4)
    pend_final = int(redis_c(proj, "HLEN", "seckill:pending:1").strip() or "0")
    return False, pend_final, round(time.monotonic() - t0, 2)


def wait_app_healthy(proj, timeout_s=90):
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout_s:
        p = subprocess.run(
            ["docker", "exec", f"{proj}-app-1", "curl", "-sf", "http://127.0.0.1:8082/actuator/health"],
            capture_output=True, text=True
        )
        if p.returncode == 0 and '"UP"' in p.stdout:
            return round(time.monotonic() - t0, 2)
        time.sleep(1.0)
    raise RuntimeError("App did not become healthy after restart")


def reset_voucher_state(proj, stock_per_bucket=62500):
    total = stock_per_bucket * 16
    bucket_vals = ", ".join(f"(1, {b}, {stock_per_bucket})" for b in range(16))
    mysql_q(proj, f"""
DELETE FROM tb_local_message;
DELETE FROM tb_voucher_order;
UPDATE tb_voucher SET stock=0, stock_bucket_count=16, status=1, expire_seconds=900 WHERE id=1;
INSERT INTO tb_voucher_stock_bucket (voucher_id, bucket_id, stock) VALUES {bucket_vals}
  ON DUPLICATE KEY UPDATE stock = VALUES(stock);
""")
    redis_c(proj, "DEL", "seckill:order:1", "seckill:refund:1", "seckill:pending:1", "seckill:pending:retry:1")
    redis_c(proj, "SET", "seckill:stock:1", str(total))
    return total


def read_confirmed(out_dir: Path):
    conf = {}
    for cf in sorted(out_dir.glob("confirmed_p*.txt")):
        for ln in cf.read_text(encoding="utf-8").splitlines():
            ps = ln.split("\t")
            if len(ps) == 2 and ps[0].isdigit() and ps[1].isdigit():
                conf[ps[0]] = int(ps[1])
    return conf


def full_audit(proj, init_per_bucket, conf_map):
    rows = mysql_q(proj, "SELECT id, user_id, stock_bucket_id FROM tb_voucher_order;").splitlines()
    db_oid_to_uid = {}
    db_users = set()
    dup_uv = 0
    by_bucket = Counter()
    for ln in rows:
        if "\t" not in ln:
            continue
        oid, uid_s, b_s = ln.split("\t")
        uid, b = int(uid_s), int(b_s)
        db_oid_to_uid[oid] = uid
        if uid in db_users:
            dup_uv += 1
        db_users.add(uid)
        by_bucket[b] += 1

    buckets = {}
    for ln in mysql_q(proj, "SELECT bucket_id, stock FROM tb_voucher_stock_bucket WHERE voucher_id=1 ORDER BY bucket_id;").splitlines():
        if "\t" in ln:
            b, s = ln.split("\t")
            buckets[int(b)] = int(s)

    bucket_mismatches = {}
    for b in range(16):
        exp = init_per_bucket - by_bucket[b]
        act = buckets.get(b, -1)
        if act != exp or act < 0:
            bucket_mismatches[b] = {"expected": exp, "actual": act, "orders": by_bucket[b]}

    red_stock = int(redis_c(proj, "GET", "seckill:stock:1").strip())
    red_users = {int(x) for x in redis_c(proj, "SMEMBERS", "seckill:order:1").splitlines() if x.strip().isdigit()}
    pending_zcard = int(redis_c(proj, "HLEN", "seckill:pending:1").strip() or "0")
    db_bucket_sum = sum(buckets.values())

    conf_oids = set(conf_map.keys())
    db_oids = set(db_oid_to_uid.keys())
    return {
        "db_orders": len(db_oid_to_uid),
        "db_unique_users": len(db_users),
        "dup_db_uv": dup_uv,
        "db_bucket_sum": db_bucket_sum,
        "per_bucket_conservation": len(bucket_mismatches) == 0,
        "bucket_mismatches": bucket_mismatches,
        "redis_stock": red_stock,
        "redis_users_count": len(red_users),
        "pending_zcard": pending_zcard,
        "redis_exact_match_db_users": (red_users == db_users),
        "redis_only_stranded_users": len(red_users - db_users),
        "db_only_oversell_users": len(db_users - red_users),
        "redis_stock_equals_db_sum": (red_stock == db_bucket_sum),
        "stock_gap_db_minus_redis": db_bucket_sum - red_stock,
        "confirmed_count": len(conf_oids),
        "confirmed_in_db": len(conf_oids & db_oids),
        "confirmed_missing_in_db": len(conf_oids - db_oids),
        "extra_in_db_not_confirmed": len(db_oids - conf_oids),
    }


def list_pub_conns(proj):
    raw = docker_exec(f"{proj}-rabbitmq-1", [
        "rabbitmqctl", "list_connections", "-q", "--no-table-headers", "pid", "client_properties"
    ])
    return [ln.split("\t")[0] for ln in raw.splitlines() if "voucher-pub-" in ln]


def count_confirm_channels(proj):
    raw = docker_exec(f"{proj}-rabbitmq-1", [
        "rabbitmqctl", "list_channels", "-q", "--no-table-headers", "number", "confirm", "consumer_count"
    ])
    pub_true = pub_false = cons = 0
    for ln in raw.splitlines():
        cols = ln.split("\t")
        if len(cols) >= 3 and cols[0].isdigit():
            if int(cols[2]) > 0:
                cons += 1
            elif cols[1] == "true":
                pub_true += 1
            else:
                pub_false += 1
    return {"pub_confirm_true": pub_true, "pub_confirm_false": pub_false, "consumer_channels": cons}


def run_loadgen(proj, out_dir: Path, rate, dur, procs, lanes, user_base, on_started=None):
    out_dir.mkdir(parents=True, exist_ok=True)
    net = f"{proj}_isolated"
    proc = subprocess.Popen([
        "docker", "run", "--rm", "--network", net,
        "-v", f"{SCRATCH / 'strict_openloop.js'}:/work/strict_openloop.js:ro",
        "-v", f"{out_dir}:/out",
        "node:20-alpine", "node", "/work/strict_openloop.js",
        "--rate", str(rate), "--duration", str(dur),
        "--procs", str(procs), "--lanes", str(lanes),
        "--user-base", str(user_base), "--out-dir", "/out",
    ], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace", bufsize=1)

    thr = None
    for ln in proc.stdout:
        if ln.strip().startswith("WINDOW_START ") and on_started is not None:
            thr = threading.Thread(target=on_started, daemon=True)
            thr.start()
    err = proc.stderr.read()
    rc = proc.wait(timeout=dur + 90)
    if thr:
        thr.join(timeout=30)
    if rc != 0:
        raise RuntimeError(f"loadgen failed rc={rc}: {err[:400]}")
    return json.loads((out_dir / "client_summary.json").read_text(encoding="utf-8"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--project", required=True)
    ap.add_argument("--out-dir", required=True)
    args = ap.parse_args()
    proj = args.project
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    results = {}

    # ==================== F1: LIVE rabbitmqctl close_connection + AUTO RECOVERY ====================
    print("=== F1: Live rabbitmqctl close_connection + Auto Pending Recovery ===", flush=True)
    reset_voucher_state(proj, 62500)
    run_loadgen(proj, out / "f1_warmup", 2000, 3, 2, 128, 300000000)
    wait_settled_and_pending_recovered(proj)
    reset_voucher_state(proj, 62500)

    prom_before = mq_prom(proj)
    app_m_before = app_recovery_metrics(proj)
    f1_inject = {}

    def inject_close_conns():
        time.sleep(4.0)
        targets = list_pub_conns(proj)
        closed = []
        for pid in targets:
            docker_exec(f"{proj}-rabbitmq-1", ["rabbitmqctl", "close_connection", pid, "fault_inject_close_pub"])
            closed.append(pid)
        f1_inject["closed_connections_count"] = len(closed)
        f1_inject["t_injected"] = "4.0s"

    f1_cli = run_loadgen(proj, out / "f1_close_conn", 2000, 12, 4, 128, 310000000, on_started=inject_close_conns)
    settled_f1, pend_f1, rec_wait_f1 = wait_settled_and_pending_recovered(proj, 30)
    conns_after = list_pub_conns(proj)
    ch_after = count_confirm_channels(proj)
    prom_after = mq_prom(proj)
    app_m_after = app_recovery_metrics(proj)
    f1_reconcile = call_reconcile_endpoint(proj)
    f1_audit = full_audit(proj, 62500, read_confirmed(out / "f1_close_conn"))
    app_logs_f1 = subprocess.run(["docker", "logs", "--tail", "500", f"{proj}-app-1"], capture_output=True, text=True, encoding="utf-8", errors="replace").stdout

    ws = f1_cli["window_series"]
    post_rec_acc = ws[11]["accepted_cum"] - ws[6]["accepted_cum"] if len(ws) >= 12 else 0
    results["F1_live_close_connection_auto_recovery"] = {
        "injection": f1_inject,
        "conns_after_count": len(conns_after),
        "channels_after": ch_after,
        "mq_connections_opened_delta": prom_after.get("rabbitmq_connections_opened_total", 0) - prom_before.get("rabbitmq_connections_opened_total", 0),
        "mq_channels_opened_delta": prom_after.get("rabbitmq_channels_opened_total", 0) - prom_before.get("rabbitmq_channels_opened_total", 0),
        "recovery_converged_sec": rec_wait_f1,
        "pending_after": pend_f1,
        "app_ambiguous_log_hits": len(re.findall(r"SECKILL_MQ_AMBIGUOUS", app_logs_f1)),
        "app_republish_log_hits": len(re.findall(r"PENDING_RECOVERY_REPUBLISH", app_logs_f1)),
        "app_cleared_log_hits": len(re.findall(r"PENDING_RECOVERY_CLEARED", app_logs_f1)),
        "recovery_metrics_delta": {k: app_m_after.get(k, 0) - app_m_before.get(k, 0) for k in set(app_m_after) | set(app_m_before)},
        "post_recovery_sec7_to_12_accepted": post_rec_acc,
        "reconcile_endpoint_report": f1_reconcile,
        "all_six_queues_settled": settled_f1,
        "audit": f1_audit,
        "pass": (
            f1_inject.get("closed_connections_count", 0) >= 4
            and len(conns_after) == 4 and ch_after["pub_confirm_true"] >= 32
            and settled_f1 and pend_f1 == 0
            and f1_audit["confirmed_missing_in_db"] == 0
            and f1_audit["redis_only_stranded_users"] == 0
            and f1_audit["db_only_oversell_users"] == 0
            and f1_audit["stock_gap_db_minus_redis"] == 0
            and f1_audit["redis_exact_match_db_users"]
            and f1_audit["redis_stock_equals_db_sum"]
            and f1_audit["per_bucket_conservation"]
            and f1_audit["dup_db_uv"] == 0
            and f1_reconcile.get("consistentAfter") is True
            and post_rec_acc >= 9900
        ),
    }
    print("F1 AUTO-RECOVERY RESULT:", json.dumps(results["F1_live_close_connection_auto_recovery"], indent=2, ensure_ascii=False), flush=True)

    # ==================== F2: LIVE docker kill -s SIGKILL app + AUTO RECOVERY ====================
    print("\n=== F2: Live docker kill -s SIGKILL app + Auto Pending Recovery ===", flush=True)
    reset_voucher_state(proj, 62500)
    prom_f2_before = mq_prom(proj)
    f2_inject = {}

    def inject_sigkill():
        time.sleep(4.0)
        subprocess.run(["docker", "kill", "-s", "SIGKILL", f"{proj}-app-1"], check=True, capture_output=True)
        f2_inject["killed_at"] = "4.0s"
        time.sleep(1.5)
        qs_dead = mq_queues(proj)
        f2_inject["queues_while_app_dead"] = qs_dead.get("order.create.queue", {})
        f2_inject["pending_zcard_while_app_dead"] = int(redis_c(proj, "HLEN", "seckill:pending:1").strip() or "0")

    f2_cli = run_loadgen(proj, out / "f2_sigkill", 4000, 10, 4, 128, 410000000, on_started=inject_sigkill)
    subprocess.run(["docker", "start", f"{proj}-app-1"], check=True, capture_output=True)
    restart_sec = wait_app_healthy(proj, 90)
    settled_f2, pend_f2, rec_wait_f2 = wait_settled_and_pending_recovered(proj, 45)
    prom_f2_after = mq_prom(proj)
    app_m_f2 = app_recovery_metrics(proj)
    f2_reconcile = call_reconcile_endpoint(proj)
    f2_audit = full_audit(proj, 62500, read_confirmed(out / "f2_sigkill"))

    # Post-restart smoke check: 500 fresh requests
    post_cli = run_loadgen(proj, out / "f2_post_restart_500", 500, 1, 1, 64, 490000000)
    settled_post, pend_post, _ = wait_settled_and_pending_recovered(proj, 30)
    db_after_post = int(mysql_q(proj, "SELECT COUNT(*) FROM tb_voucher_order;").strip())
    post_delta = db_after_post - f2_audit["db_orders"]

    results["F2_live_sigkill_auto_recovery"] = {
        "injection": f2_inject,
        "restart_healthy_sec": restart_sec,
        "recovery_converged_sec": rec_wait_f2,
        "pending_after": pend_f2,
        "mq_redelivered_delta": prom_f2_after.get("rabbitmq_channel_messages_redelivered_total", 0) - prom_f2_before.get("rabbitmq_channel_messages_redelivered_total", 0),
        "recovery_metrics_after_restart": app_m_f2,
        "client_cats": f2_cli["cats"],
        "reconcile_endpoint_report": f2_reconcile,
        "all_six_queues_settled": settled_f2,
        "audit": f2_audit,
        "post_restart_smoke": {"accepted": post_cli["accepted_total"], "db_delta": post_delta, "settled": settled_post, "pending": pend_post},
        "pass": (
            settled_f2 and pend_f2 == 0
            and f2_audit["confirmed_missing_in_db"] == 0
            and f2_audit["redis_only_stranded_users"] == 0
            and f2_audit["db_only_oversell_users"] == 0
            and f2_audit["stock_gap_db_minus_redis"] == 0
            and f2_audit["redis_exact_match_db_users"]
            and f2_audit["redis_stock_equals_db_sum"]
            and f2_audit["per_bucket_conservation"]
            and f2_audit["dup_db_uv"] == 0
            and f2_reconcile.get("consistentAfter") is True
            and post_cli["accepted_total"] == 500 and post_delta == 500 and settled_post and pend_post == 0
        ),
    }
    print("F2 AUTO-RECOVERY RESULT:", json.dumps(results["F2_live_sigkill_auto_recovery"], indent=2, ensure_ascii=False), flush=True)

    (out / "fault_auto_recovery_verdict.json").write_text(json.dumps(results, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    if not (results["F1_live_close_connection_auto_recovery"]["pass"] and results["F2_live_sigkill_auto_recovery"]["pass"]):
        sys.exit(2)


if __name__ == "__main__":
    main()
