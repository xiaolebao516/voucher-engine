#!/usr/bin/env python3
"""Run 5-scenario regression suite (S1-S5) on isolated Voucher stack (4/250/500):
- S1: Hot / single skewed bucket (bucket 0 = 50,000; buckets 1..15 = 0)
- S2: Empty preferred buckets (buckets 0..3 = 0; buckets 4..15 = 2,500) + exact sellout to 0
- S3: Duplicate-order storm (500 users x 40 concurrent hits = 20,000 reqs)
- S4: Timeout scan + pipelined Redis refund under disjoint buckets (expire_seconds=5, 20,000 orders)
- S5: Mixed workload (20,000 new + 5,000 dup + concurrent verify + active timeout/refund)
"""
import argparse, json, re, subprocess, sys, time
from collections import Counter
from pathlib import Path

SCRATCH = Path(__file__).resolve().parent
SIX_QUEUES = (
    "order.create.queue", "order.delay.queue", "order.retry.5s.queue",
    "order.retry.30s.queue", "order.dlq.queue", "order.timeout.dlq",
)


def docker_exec(container, cmd, stdin_text=None, timeout=60):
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


def mq_queues(proj):
    raw = docker_exec(f"{proj}-rabbitmq-1", [
        "rabbitmqctl", "list_queues", "-q", "--no-table-headers", "-p", "capopen",
        "name", "messages", "messages_ready", "messages_unacknowledged"
    ])
    q = {}
    for ln in raw.strip().splitlines():
        cols = ln.split("\t")
        if len(cols) >= 4 and cols[1].isdigit():
            q[cols[0]] = {"messages": int(cols[1]), "ready": int(cols[2]), "unacked": int(cols[3])}
    return q


def wait_six_queues_settled(proj, timeout_s=60):
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout_s:
        qs = mq_queues(proj)
        tot = sum(qs.get(name, {}).get("messages", 0) + qs.get(name, {}).get("ready", 0) + qs.get(name, {}).get("unacked", 0) for name in SIX_QUEUES)
        if tot == 0:
            time.sleep(0.8)
            qs2 = mq_queues(proj)
            tot2 = sum(qs2.get(name, {}).get("messages", 0) + qs2.get(name, {}).get("ready", 0) + qs2.get(name, {}).get("unacked", 0) for name in SIX_QUEUES)
            if tot2 == 0:
                return True, round(time.monotonic() - t0, 2)
        time.sleep(0.25)
    return False, round(time.monotonic() - t0, 2)


def setup_scenario_db(proj, bucket_stocks, expire_seconds=900):
    total = sum(bucket_stocks.values())
    stmts = [
        "DELETE FROM tb_local_message;",
        "DELETE FROM tb_voucher_order;",
        f"UPDATE tb_voucher SET stock=0, stock_bucket_count=16, status=1, expire_seconds={expire_seconds} WHERE id=1;",
    ]
    for b, st in bucket_stocks.items():
        stmts.append(f"UPDATE tb_voucher_stock_bucket SET stock={st} WHERE voucher_id=1 AND bucket_id={b};")
    mysql_q(proj, "\n".join(stmts) + "\n")
    redis_c(proj, "DEL", "seckill:order:1", "seckill:refund:1", "seckill:pending:1", "seckill:pending:retry:1")
    redis_c(proj, "SET", "seckill:stock:1", str(total))
    return total


def run_node_scenario(proj, out_dir: Path, extra_args):
    out_dir.mkdir(parents=True, exist_ok=True)
    net = f"{proj}_isolated"
    cmd = [
        "docker", "run", "--rm", "--network", net,
        "-v", f"{SCRATCH / 'scenario_load.js'}:/work/scenario_load.js:ro",
        "-v", f"{out_dir}:/out",
        "node:20-alpine", "node", "/work/scenario_load.js",
        "--out-dir", "/out", *extra_args,
    ]
    cp = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=120)
    if cp.returncode != 0:
        raise RuntimeError(f"scenario_load failed rc={cp.returncode}: {cp.stderr[:400]}")
    return json.loads((out_dir / "scenario_client.json").read_text(encoding="utf-8"))


def count_app_log_matches(proj, since_iso, pattern):
    p = subprocess.run(["docker", "logs", "--since", since_iso, f"{proj}-app-1"],
                       capture_output=True, text=True, encoding="utf-8", errors="replace")
    return len(re.findall(pattern, p.stdout + p.stderr))


def check_4_of_4(proj, init_buckets, confirmed_path: Path):
    conf = {}
    for ln in confirmed_path.read_text(encoding="utf-8").splitlines():
        ps = ln.split("\t")
        if len(ps) == 2 and ps[0].isdigit() and ps[1].isdigit():
            conf[ps[0]] = int(ps[1])
    db_rows = mysql_q(proj, "SELECT id, user_id, stock_bucket_id, status FROM tb_voucher_order;").splitlines()
    db_map = {}
    db_users = set()
    dup_uv = 0
    by_bucket = Counter()
    for ln in db_rows:
        if "\t" not in ln:
            continue
        oid, uid_s, b_s, st_s = ln.split("\t")
        uid, b = int(uid_s), int(b_s)
        db_map[oid] = uid
        if uid in db_users:
            dup_uv += 1
        db_users.add(uid)
        by_bucket[b] += 1
    after_b = {}
    for ln in mysql_q(proj, "SELECT bucket_id, stock FROM tb_voucher_stock_bucket WHERE voucher_id=1 ORDER BY bucket_id;").splitlines():
        if "\t" in ln:
            b, s = ln.split("\t")
            after_b[int(b)] = int(s)
    b_mis = {b: {"init": init_buckets[b], "orders": by_bucket[b], "actual": after_b.get(b, -1)}
             for b in range(16) if after_b.get(b, -1) != init_buckets[b] - by_bucket[b] or after_b.get(b, -1) < 0}
    red_stock = int(redis_c(proj, "GET", "seckill:stock:1").strip())
    red_users = {int(x) for x in redis_c(proj, "SMEMBERS", "seckill:order:1").splitlines() if x.strip().isdigit()}
    red_pending = int(redis_c(proj, "HLEN", "seckill:pending:1").strip() or "0")
    settled, _ = wait_six_queues_settled(proj, 30)
    id_exact = (conf.keys() == db_map.keys() and all(db_map[k] == v for k, v in conf.items()) and dup_uv == 0)
    b_cons = (len(b_mis) == 0)
    red_exact = (red_users == db_users and red_stock == sum(after_b.values()) and red_pending == 0)
    return {
        "confirmed_count": len(conf), "db_count": len(db_map), "dup_uv": dup_uv,
        "confirmed_ids_exact_match": id_exact,
        "per_bucket_conservation": b_cons, "bucket_mismatches": b_mis,
        "redis_users_exact_match": red_exact, "redis_stock": red_stock, "db_bucket_sum": sum(after_b.values()),
        "redis_pending_hlen": red_pending,
        "all_six_queues_settled": settled,
        "all_four_pass": id_exact and b_cons and red_exact and settled,
        "orders_by_bucket": dict(sorted(by_bucket.items())),
        "after_buckets": after_b,
    }


def utc_iso():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--project", required=True)
    ap.add_argument("--out-dir", required=True)
    args = ap.parse_args()
    proj = args.project
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    res = {}

    # Warmup 2k x 2s
    setup_scenario_db(proj, {b: 10000 for b in range(16)}, 900)
    run_node_scenario(proj, out / "warmup", ["--mode", "unique", "--rate", "2000", "--total", "4000", "--user-base", "500000000"])
    wait_six_queues_settled(proj)

    # ==================== S1: HOT / SINGLE SKEWED BUCKET ====================
    print("=== S1: Hot / Single Skewed Bucket (bucket 0 = 50,000, others = 0) ===", flush=True)
    s1_init = {b: (50000 if b == 0 else 0) for b in range(16)}
    setup_scenario_db(proj, s1_init, 900)
    t_mark = utc_iso()
    s1_cli = run_node_scenario(proj, out / "s1_hot_bucket", ["--mode", "unique", "--rate", "4000", "--total", "20000", "--user-base", "510000000"])
    settled, drain_s = wait_six_queues_settled(proj, 60)
    s1_audit = check_4_of_4(proj, s1_init, out / "s1_hot_bucket" / "confirmed.txt")
    s1_deadlocks = count_app_log_matches(proj, t_mark, r"Deadlock|DeadlockLoserDataAccessException")
    s1_fallbacks = count_app_log_matches(proj, t_mark, r"批量落库回退至逐单处理")
    res["S1_hot_single_bucket"] = {
        "client": s1_cli, "drain_sec": drain_s, "deadlock_logs": s1_deadlocks, "single_fallback_logs": s1_fallbacks,
        "audit": s1_audit,
        "pass": (
            s1_audit["all_four_pass"] and s1_audit["db_count"] == 20000
            and s1_audit["orders_by_bucket"] == {0: 20000} and s1_audit["after_buckets"][0] == 30000
            and s1_deadlocks == 0 and s1_cli["cats"] == {"success": 20000}
        ),
    }
    print("S1 PASS:", res["S1_hot_single_bucket"]["pass"], "p99=", s1_cli["http_resp_p99_ms"], "drain=", drain_s, flush=True)

    # ==================== S2: EMPTY PREFERRED BUCKETS + EXACT SELLOUT TO 0 ====================
    print("=== S2: Empty Preferred Buckets (0..3=0, 4..15=2500, total=30000) + Sellout to 0 (45000 reqs) ===", flush=True)
    s2_init = {b: (0 if b < 4 else 2500) for b in range(16)}
    setup_scenario_db(proj, s2_init, 900)
    t_mark = utc_iso()
    s2_cli = run_node_scenario(proj, out / "s2_empty_sellout", ["--mode", "unique", "--rate", "5000", "--total", "45000", "--user-base", "520000000"])
    settled, drain_s = wait_six_queues_settled(proj, 60)
    s2_audit = check_4_of_4(proj, s2_init, out / "s2_empty_sellout" / "confirmed.txt")
    s2_deadlocks = count_app_log_matches(proj, t_mark, r"Deadlock|DeadlockLoserDataAccessException")
    s2_fallbacks = count_app_log_matches(proj, t_mark, r"批量落库回退至逐单处理")
    res["S2_empty_preferred_and_exact_sellout"] = {
        "client": s2_cli, "drain_sec": drain_s, "deadlock_logs": s2_deadlocks, "single_fallback_logs": s2_fallbacks,
        "audit": s2_audit,
        "pass": (
            s2_audit["all_four_pass"] and s2_audit["db_count"] == 30000
            and s2_audit["db_bucket_sum"] == 0 and s2_audit["redis_stock"] == 0
            and all(s2_audit["after_buckets"][b] == 0 for b in range(16))
            and s2_cli["cats"].get("success") == 30000 and s2_cli["cats"].get("sold_out") == 15000
            and s2_deadlocks == 0
        ),
    }
    print("S2 PASS:", res["S2_empty_preferred_and_exact_sellout"]["pass"], "fallbacks=", s2_fallbacks, "deadlocks=", s2_deadlocks, flush=True)

    # ==================== S3: DUPLICATE-ORDER STORM ====================
    print("=== S3: Duplicate-Order Storm (500 users x 40 concurrent hits = 20,000 reqs) ===", flush=True)
    s3_init = {b: 1000 for b in range(16)}
    setup_scenario_db(proj, s3_init, 900)
    t_mark = utc_iso()
    s3_cli = run_node_scenario(proj, out / "s3_dup_storm", [
        "--mode", "dup-storm", "--rate", "4000", "--unique-users", "500", "--hits-per-user", "40", "--user-base", "530000000"
    ])
    settled, drain_s = wait_six_queues_settled(proj, 60)
    s3_audit = check_4_of_4(proj, s3_init, out / "s3_dup_storm" / "confirmed.txt")
    s3_deadlocks = count_app_log_matches(proj, t_mark, r"Deadlock|DeadlockLoserDataAccessException")
    res["S3_duplicate_order_storm"] = {
        "client": s3_cli, "drain_sec": drain_s, "deadlock_logs": s3_deadlocks, "audit": s3_audit,
        "pass": (
            s3_audit["all_four_pass"] and s3_audit["db_count"] == 500
            and s3_audit["db_bucket_sum"] == 15500 and s3_audit["redis_stock"] == 15500
            and s3_cli["cats"].get("success") == 500 and s3_cli["cats"].get("duplicate_user") == 19500
            and s3_deadlocks == 0
        ),
    }
    print("S3 PASS:", res["S3_duplicate_order_storm"]["pass"], "cats=", s3_cli["cats"], flush=True)

    # ==================== S4: TIMEOUT SCAN + PIPELINED REDIS REFUND UNDER DISJOINT BUCKETS ====================
    print("=== S4: Timeout Scan + Pipelined Redis Refund Under Disjoint Buckets (expire=5s, 20k orders) ===", flush=True)
    s4_init = {b: 10000 for b in range(16)}
    setup_scenario_db(proj, s4_init, expire_seconds=5)
    t_mark = utc_iso()
    s4_cli = run_node_scenario(proj, out / "s4_timeout_refund", ["--mode", "unique", "--rate", "4000", "--total", "20000", "--user-base", "540000000"])
    wait_six_queues_settled(proj, 60)
    # Count how many orders were placed in a bucket != user_id % 16 (proving disjoint slicing worked!)
    disjoint_non_hash = int(mysql_q(proj, "SELECT COUNT(*) FROM tb_voucher_order WHERE stock_bucket_id != MOD(user_id, 16);").strip())
    # Wait for OrderTimeoutScanTask + RedisRefundRelayTask to fully expire & refund all 20,000 orders
    t_ref0 = time.monotonic()
    while time.monotonic() - t_ref0 < 35.0:
        st0 = int(mysql_q(proj, "SELECT COUNT(*) FROM tb_voucher_order WHERE status=0;").strip())
        pend_lm = int(mysql_q(proj, "SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status != 1;").strip())
        red_st = int(redis_c(proj, "GET", "seckill:stock:1").strip())
        if st0 == 0 and pend_lm == 0 and red_st == 160000:
            break
        time.sleep(0.5)
    refund_wait_sec = round(time.monotonic() - t_ref0, 2)
    st_counts = {}
    for ln in mysql_q(proj, "SELECT status, COUNT(*) FROM tb_voucher_order GROUP BY status;").splitlines():
        if "\t" in ln:
            k, v = ln.split("\t")
            st_counts[int(k)] = int(v)
    after_b4 = {}
    for ln in mysql_q(proj, "SELECT bucket_id, stock FROM tb_voucher_stock_bucket WHERE voucher_id=1 ORDER BY bucket_id;").splitlines():
        if "\t" in ln:
            b, s = ln.split("\t")
            after_b4[int(b)] = int(s)
    lm_sent = int(mysql_q(proj, "SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=1;").strip())
    lm_pend = int(mysql_q(proj, "SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status!=1;").strip())
    red_st4 = int(redis_c(proj, "GET", "seckill:stock:1").strip())
    red_ord4 = int(redis_c(proj, "SCARD", "seckill:order:1").strip())
    red_ref4 = int(redis_c(proj, "SCARD", "seckill:refund:1").strip())
    s4_deadlocks = count_app_log_matches(proj, t_mark, r"Deadlock|DeadlockLoserDataAccessException")
    res["S4_timeout_scan_and_pipelined_refund"] = {
        "client": s4_cli,
        "disjoint_non_hash_bucket_orders": disjoint_non_hash,
        "refund_wait_after_drain_sec": refund_wait_sec,
        "status_counts": st_counts,
        "all_16_buckets_exact_10000": all(after_b4.get(b) == 10000 for b in range(16)),
        "after_buckets": after_b4,
        "local_message_sent": lm_sent,
        "local_message_pending": lm_pend,
        "redis_stock": red_st4,
        "redis_order_scard": red_ord4,
        "redis_refund_scard": red_ref4,
        "deadlock_logs": s4_deadlocks,
        "pass": (
            st_counts == {3: 20000} and disjoint_non_hash > 15000
            and all(after_b4.get(b) == 10000 for b in range(16))
            and lm_sent == 20000 and lm_pend == 0
            and red_st4 == 160000 and red_ord4 == 0 and red_ref4 == 20000
            and s4_deadlocks == 0
        ),
    }
    print("S4 PASS:", res["S4_timeout_scan_and_pipelined_refund"]["pass"], "non_hash=", disjoint_non_hash, "refund_wait=", refund_wait_sec, flush=True)

    # ==================== S5: MIXED WORKLOAD (NEW + DUP + CONCURRENT VERIFY + TIMEOUT/REFUND) ====================
    print("=== S5: Mixed Workload (20k new + 5k dup + concurrent 5k verify + active 12s timeout/refund) ===", flush=True)
    s5_init = {b: 10000 for b in range(16)}
    setup_scenario_db(proj, s5_init, expire_seconds=12)
    t_mark = utc_iso()
    s5_cli = run_node_scenario(proj, out / "s5_mixed", [
        "--mode", "mixed", "--rate", "5000", "--unique-users", "20000", "--dup-extra", "5000",
        "--verify-count", "5000", "--verify-delay-ms", "6000", "--user-base", "550000000"
    ])
    settled5, _ = wait_six_queues_settled(proj, 60)
    # Wait for all remaining unverified orders to timeout & refund cleanly
    t_m0 = time.monotonic()
    while time.monotonic() - t_m0 < 35.0:
        st0 = int(mysql_q(proj, "SELECT COUNT(*) FROM tb_voucher_order WHERE status=0;").strip())
        pend_lm = int(mysql_q(proj, "SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status!=1;").strip())
        if st0 == 0 and pend_lm == 0:
            break
        time.sleep(0.5)
    time.sleep(1.0)
    st5 = {}
    for ln in mysql_q(proj, "SELECT status, COUNT(*) FROM tb_voucher_order GROUP BY status;").splitlines():
        if "\t" in ln:
            k, v = ln.split("\t")
            st5[int(k)] = int(v)
    ver_by_b = Counter()
    ver_users = set()
    for ln in mysql_q(proj, "SELECT user_id, stock_bucket_id FROM tb_voucher_order WHERE status=2;").splitlines():
        if "\t" in ln:
            u, b = ln.split("\t")
            ver_users.add(int(u))
            ver_by_b[int(b)] += 1
    after_b5 = {}
    for ln in mysql_q(proj, "SELECT bucket_id, stock FROM tb_voucher_stock_bucket WHERE voucher_id=1 ORDER BY bucket_id;").splitlines():
        if "\t" in ln:
            b, s = ln.split("\t")
            after_b5[int(b)] = int(s)
    b5_mis = {b: {"stock": after_b5.get(b, -1), "verified": ver_by_b[b]}
              for b in range(16) if after_b5.get(b, -1) + ver_by_b[b] != 10000}
    red_st5 = int(redis_c(proj, "GET", "seckill:stock:1").strip())
    red_users5 = {int(x) for x in redis_c(proj, "SMEMBERS", "seckill:order:1").splitlines() if x.strip().isdigit()}
    red_ref5 = int(redis_c(proj, "SCARD", "seckill:refund:1").strip())
    lm_sent5 = int(mysql_q(proj, "SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=1;").strip())
    lm_pend5 = int(mysql_q(proj, "SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status!=1;").strip())
    s5_deadlocks = count_app_log_matches(proj, t_mark, r"Deadlock|DeadlockLoserDataAccessException")
    verified_cnt = st5.get(2, 0)
    refunded_cnt = st5.get(3, 0)
    res["S5_mixed_new_dup_verify_timeout"] = {
        "client": s5_cli,
        "status_counts": st5,
        "verified_count": verified_cnt,
        "refunded_count": refunded_cnt,
        "per_bucket_conservation": len(b5_mis) == 0,
        "bucket_mismatches": b5_mis,
        "db_bucket_sum": sum(after_b5.values()),
        "redis_stock": red_st5,
        "redis_stock_equals_db_sum": red_st5 == sum(after_b5.values()),
        "redis_users_exact_match_verified": red_users5 == ver_users,
        "redis_refund_scard": red_ref5,
        "local_message_sent": lm_sent5,
        "local_message_pending": lm_pend5,
        "all_six_queues_settled": settled5,
        "deadlock_logs": s5_deadlocks,
        "pass": (
            st5.get(0, 0) == 0 and verified_cnt + refunded_cnt == 20000
            and verified_cnt > 1000 and refunded_cnt > 1000
            and len(b5_mis) == 0
            and red_st5 == sum(after_b5.values()) == 160000 - verified_cnt
            and red_users5 == ver_users
            and red_ref5 == refunded_cnt and lm_sent5 == refunded_cnt and lm_pend5 == 0
            and settled5 and s5_deadlocks == 0
            and s5_cli["cats"].get("success") == 20000 and s5_cli["cats"].get("duplicate_user") == 5000
        ),
    }
    print("S5 PASS:", res["S5_mixed_new_dup_verify_timeout"]["pass"], "verified=", verified_cnt, "refunded=", refunded_cnt, "deadlocks=", s5_deadlocks, flush=True)

    all_pass = all(v["pass"] for v in res.values())
    final = {"all_five_pass": all_pass, "scenarios": res}
    (out / "multi_scenario_verdict.json").write_text(json.dumps(final, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print("\n=== ALL 5 SCENARIOS PASS:", all_pass, "===", flush=True)


if __name__ == "__main__":
    main()
