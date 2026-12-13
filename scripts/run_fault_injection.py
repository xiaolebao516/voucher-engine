#!/usr/bin/env python3
"""Live container fault-injection verification for StripedPublisherConnectionFactory & OrderCreateConsumer:
- F1: Live `rabbitmqctl close_connection` on all voucher-pub-* connections mid-load (2,000 QPS x 12s)
- F2: Live `docker kill -s SIGKILL app` mid-load (4,000 QPS x 10s) + container restart + redelivery idempotency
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


def wait_six_queues_settled(proj, timeout_s=60):
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout_s:
        qs = mq_queues(proj)
        tot = sum(qs.get(name, {}).get("messages", 0) + qs.get(name, {}).get("ready", 0) + qs.get(name, {}).get("unacked", 0) for name in SIX_QUEUES)
        if tot == 0:
            time.sleep(1.0)
            qs2 = mq_queues(proj)
            tot2 = sum(qs2.get(name, {}).get("messages", 0) + qs2.get(name, {}).get("ready", 0) + qs2.get(name, {}).get("unacked", 0) for name in SIX_QUEUES)
            if tot2 == 0:
                return True, qs2
        time.sleep(0.3)
    return False, mq_queues(proj)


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
    mysql_q(proj, f"""
DELETE FROM tb_local_message;
DELETE FROM tb_voucher_order;
UPDATE tb_voucher SET stock=0, stock_bucket_count=16, status=1, expire_seconds=900 WHERE id=1;
UPDATE tb_voucher_stock_bucket SET stock={stock_per_bucket} WHERE voucher_id=1;
""")
    redis_c(proj, "DEL", "seckill:order:1", "seckill:refund:1")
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


def read_uncertain_users(out_dir: Path):
    users = set()
    for uf in sorted(out_dir.glob("uncertain_p*.txt")):
        for ln in uf.read_text(encoding="utf-8").splitlines():
            ps = ln.split("\t")
            if len(ps) == 2 and ps[1].isdigit():
                users.add(int(ps[1]))
    return users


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
    pids = []
    for ln in raw.splitlines():
        if "voucher-pub-" in ln:
            pids.append(ln.split("\t")[0])
    return pids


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
    ap.add_argument("--only", choices=["all", "f1", "f2"], default="all")
    args = ap.parse_args()
    proj = args.project
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    results = {}

    if args.only in ("all", "f1"):
        # ==================== F1: LIVE rabbitmqctl close_connection MID-LOAD ====================
        print("=== F1: Live rabbitmqctl close_connection on voucher-pub-* mid-load ===", flush=True)
        reset_voucher_state(proj, 62500)
        run_loadgen(proj, out / "f1_warmup", 2000, 3, 2, 128, 300000000)
        wait_six_queues_settled(proj)
        reset_voucher_state(proj, 62500)

        conns_before = list_pub_conns(proj)
        ch_before = count_confirm_channels(proj)
        prom_before = mq_prom(proj)
        f1_inject_info = {}

        def inject_close_conns():
            time.sleep(4.0)
            targets = list_pub_conns(proj)
            closed = []
            for pid in targets:
                try:
                    docker_exec(f"{proj}-rabbitmq-1", ["rabbitmqctl", "close_connection", pid, "fault_inject_close_pub"])
                    closed.append(pid)
                except Exception as e:
                    f1_inject_info.setdefault("errors", []).append(str(e))
            f1_inject_info["closed_connections_count"] = len(closed)
            f1_inject_info["t_injected"] = "4.0s"

        f1_cli = run_loadgen(proj, out / "f1_close_conn", 2000, 12, 4, 128, 310000000, on_started=inject_close_conns)
        settled_f1, qs_f1 = wait_six_queues_settled(proj)
        time.sleep(1.5)  # allow any async ConfirmCallback Redis rollback to finish
        conns_after = list_pub_conns(proj)
        ch_after = count_confirm_channels(proj)
        prom_after = mq_prom(proj)
        f1_audit = full_audit(proj, 62500, read_confirmed(out / "f1_close_conn"))
        app_logs_f1 = subprocess.run(["docker", "logs", "--tail", "400", f"{proj}-app-1"], capture_output=True, text=True, encoding="utf-8", errors="replace").stdout
        ambiguous_log_hits = len(re.findall(r"SECKILL_MQ_AMBIGUOUS", app_logs_f1))
        sync_fail_log_hits = len(re.findall(r"SECKILL_MQ_FAIL|抢券消息投递mq失败", app_logs_f1))

        ws = f1_cli["window_series"]
        post_rec_acc = ws[11]["accepted_cum"] - ws[6]["accepted_cum"] if len(ws) >= 12 else 0
        results["F1_live_close_connection"] = {
            "conns_before_count": len(conns_before),
            "channels_before": ch_before,
            "injection": f1_inject_info,
            "conns_after_count": len(conns_after),
            "channels_after": ch_after,
            "mq_connections_opened_delta": prom_after.get("rabbitmq_connections_opened_total", 0) - prom_before.get("rabbitmq_connections_opened_total", 0),
            "mq_channels_opened_delta": prom_after.get("rabbitmq_channels_opened_total", 0) - prom_before.get("rabbitmq_channels_opened_total", 0),
            "client_planned": f1_cli["planned"],
            "client_cats": f1_cli["cats"],
            "post_recovery_sec7_to_12_accepted": post_rec_acc,
            "post_recovery_sec7_to_12_expected": 10000,
            "app_ambiguous_nack_log_hits": ambiguous_log_hits,
            "app_sync_fail_rollback_log_hits": sync_fail_log_hits,
            "all_six_queues_settled": settled_f1,
            "audit": f1_audit,
            "pass": (
                f1_inject_info.get("closed_connections_count", 0) >= 4
                and len(conns_after) == 4
                and ch_after["pub_confirm_true"] == 32
                and settled_f1
                and f1_audit["per_bucket_conservation"]
                and f1_audit["db_only_oversell_users"] == 0
                and f1_audit["stock_gap_db_minus_redis"] >= 0
                and f1_audit["stock_gap_db_minus_redis"] == f1_audit["redis_only_stranded_users"]
                and f1_audit["dup_db_uv"] == 0
                and post_rec_acc >= 9900
            ),
        }
        print("F1 RESULT:", json.dumps(results["F1_live_close_connection"], indent=2, ensure_ascii=False), flush=True)

    if args.only in ("all", "f2"):
        # ==================== F2: LIVE docker kill -s SIGKILL app MID-LOAD + RESTART ====================
        print("\n=== F2: Live docker kill -s SIGKILL app mid-load + restart ===", flush=True)
        reset_voucher_state(proj, 62500)
        prom_f2_before = mq_prom(proj)
        f2_inject_info = {}

        def inject_sigkill():
            time.sleep(4.0)
            subprocess.run(["docker", "kill", "-s", "SIGKILL", f"{proj}-app-1"], check=True, capture_output=True)
            f2_inject_info["killed_at"] = "4.0s"
            time.sleep(1.5)
            qs_dead = mq_queues(proj)
            f2_inject_info["queues_while_app_dead"] = qs_dead.get("order.create.queue", {})

        f2_cli = run_loadgen(proj, out / "f2_sigkill", 4000, 10, 4, 128, 410000000, on_started=inject_sigkill)
        subprocess.run(["docker", "start", f"{proj}-app-1"], check=True, capture_output=True)
        restart_sec = wait_app_healthy(proj, 90)
        settled_f2, qs_f2 = wait_six_queues_settled(proj, 60)
        prom_f2_after = mq_prom(proj)
        f2_conf = read_confirmed(out / "f2_sigkill")
        f2_unc_users = read_uncertain_users(out / "f2_sigkill")
        f2_audit = full_audit(proj, 62500, f2_conf)

        post_cli = run_loadgen(proj, out / "f2_post_restart_500", 500, 1, 1, 64, 490000000)
        settled_post, _ = wait_six_queues_settled(proj, 30)
        db_after_post = int(mysql_q(proj, "SELECT COUNT(*) FROM tb_voucher_order;").strip())
        post_delta = db_after_post - f2_audit["db_orders"]

        results["F2_live_sigkill_crash_recovery"] = {
            "injection": f2_inject_info,
            "restart_healthy_sec": restart_sec,
            "mq_redelivered_delta": prom_f2_after.get("rabbitmq_channel_messages_redelivered_total", 0) - prom_f2_before.get("rabbitmq_channel_messages_redelivered_total", 0),
            "client_planned": f2_cli["planned"],
            "client_cats": f2_cli["cats"],
            "uncertain_requests_count": len(f2_unc_users),
            "all_six_queues_settled": settled_f2,
            "audit": f2_audit,
            "post_restart_smoke": {
                "accepted": post_cli["accepted_total"],
                "db_delta": post_delta,
                "all_six_settled": settled_post,
            },
            "pass": (
                settled_f2
                and f2_audit["dup_db_uv"] == 0
                and f2_audit["per_bucket_conservation"]
                and f2_audit["db_only_oversell_users"] == 0
                and f2_audit["stock_gap_db_minus_redis"] >= 0
                and f2_audit["stock_gap_db_minus_redis"] == f2_audit["redis_only_stranded_users"]
                and post_cli["accepted_total"] == 500
                and post_delta == 500
                and settled_post
            ),
        }
        print("F2 RESULT:", json.dumps(results["F2_live_sigkill_crash_recovery"], indent=2, ensure_ascii=False), flush=True)

    (out / f"fault_injection_{args.only}_verdict.json").write_text(json.dumps(results, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
