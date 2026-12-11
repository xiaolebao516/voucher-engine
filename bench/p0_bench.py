#!/usr/bin/env python3
"""
P0 批量消费 + 覆盖索引超时扫表压测脚本（对比 main 基线 180.42 / 141.09 / 52.97 TPS）。

特点：
- 默认关闭限流（--seckill.rate-limit.enabled=false），直接测出 P0 在 MySQL 双 1
  配置下的真实落库吞吐极限；也支持通过 --global-rate 指定稳态限流档位。
- 覆盖 unique / hot-bucket / fallback 三个核心场景，核对：
  1. 真实落库 TPS（orders / (inject_sec + drain_sec)）与纯排空 TPS；
  2. 单单事务数（tx_count / orders）、单单磁盘写 IOPS、单单写入 MB、行锁等待时长；
  3. 三方守恒一致性（无超卖、无重复单、无丢单、DB==Redis==初始-落库、零死锁）。

用法：
  mvn -DskipTests package
  python bench/p0_bench.py --stock 50000 --seconds 30 --concurrency 600
"""
import argparse
import json
import os
import platform
import subprocess
import sys
import threading
import time
from datetime import datetime

sys.path.insert(0, "bench")
import gradient_bench as gb
import consumer_matrix as cm
import final_acceptance as fa

JAR = "target/voucher-engine-1.0.0.jar"
BUCKETS = 16

BASELINE = {
    "unique": {"persisted_tps": 180.42, "tx_per_order": 3.00, "io_ops_per_order": 5.67},
    "hot-bucket": {"persisted_tps": 141.09, "row_lock_ms": 511869.0},
    "fallback": {"persisted_tps": 52.97, "tx_per_order": 8.33, "io_write_mb": 1002.8},
}


def ensure_p0_index():
    """确保已有本地压测库已建立 P0 超时扫描覆盖索引（幂等）。"""
    exists = cm.mysql_scalar(
        "SELECT COUNT(*) FROM information_schema.STATISTICS "
        "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='tb_voucher_order' "
        "AND INDEX_NAME='idx_status_create_time'"
    )
    if exists == 0:
        print("[init] 补建 P0 覆盖索引 idx_status_create_time ...", flush=True)
        gb.mysql(
            "ALTER TABLE tb_voucher_order "
            "ADD KEY idx_status_create_time (status, create_time, id, voucher_id, user_id, stock_bucket_id);"
        )


def start_app_p0(log_path, extra_args):
    cm.kill_app()
    time.sleep(2)
    log = open(log_path, "w", encoding="utf-8")
    cmd = ["java", "-jar", JAR] + extra_args
    kwargs = {"stdout": log, "stderr": subprocess.STDOUT}
    if platform.system() == "Windows":
        kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
    else:
        kwargs["start_new_session"] = True
    subprocess.Popen(cmd, **kwargs)
    for _ in range(120):
        if cm._port_alive():
            time.sleep(3)
            return True
        time.sleep(1)
    raise RuntimeError(f"P0 应用启动超时，见 {log_path}")


def run_p0_scenario(name, users_mode, seconds, concurrency, stock, bucket_stocks):
    fa.full_reset(stock, bucket_stocks)
    gb.redis("DEL", f"seckill:refund:{gb.VOUCHER_ID}")

    cm.reset_tx_summary()
    base = cm.snapshot()
    mysql_cpu0 = cm.mysql_container_cpu_usec()
    io0 = cm.mysql_container_io()
    deadlocks0 = fa.deadlock_count()

    queue_series = []
    stop = threading.Event()
    sampler = threading.Thread(target=fa.sample_queue, args=(stop, queue_series), daemon=True)
    sampler.start()

    print(f"\n[P0:{name}] 注入 {seconds}s，并发 {concurrency}，模式 {users_mode}，库存 {stock}", flush=True)
    t0 = time.time()
    out = subprocess.run(
        ["node", "bench/load.js", str(concurrency), str(seconds), "seckill",
         "--duration", f"--users={users_mode}"],
        capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=seconds + 600
    )
    res = json.loads(out.stdout.strip().splitlines()[-1])
    inject_sec = time.time() - t0
    orders_at_inject_end = cm.mysql_scalar("SELECT COUNT(*) FROM tb_voucher_order")

    drain_sec = fa.drain_orders(timeout=600)
    drained_orders = cm.mysql_scalar("SELECT COUNT(*) FROM tb_voucher_order") - orders_at_inject_end
    stop.set()
    sampler.join(timeout=5)

    mysql_cpu1 = cm.mysql_container_cpu_usec()
    io1 = cm.mysql_container_io()
    after = cm.snapshot()

    orders = cm.mysql_scalar("SELECT COUNT(*) FROM tb_voucher_order")
    db_stock = cm.mysql_scalar(
        f"SELECT COALESCE(SUM(stock),0) FROM tb_voucher_stock_bucket WHERE voucher_id={gb.VOUCHER_ID}"
    )
    redis_stock = int(gb.redis("GET", f"seckill:stock:{gb.VOUCHER_ID}"))
    dup_pairs = cm.mysql_scalar(
        "SELECT COUNT(*) FROM (SELECT user_id, voucher_id, COUNT(*) c FROM tb_voucher_order "
        "GROUP BY user_id, voucher_id HAVING c>1) t"
    )
    distinct_users = cm.mysql_scalar("SELECT COUNT(DISTINCT user_id) FROM tb_voucher_order")
    negative_buckets = cm.mysql_scalar(
        f"SELECT COUNT(*) FROM tb_voucher_stock_bucket WHERE voucher_id={gb.VOUCHER_ID} AND stock<0"
    )
    consume_log_rows = cm.mysql_scalar("SELECT COUNT(*) FROM tb_mq_consume_log")
    local_msg_rows = cm.mysql_scalar("SELECT COUNT(*) FROM tb_local_message")
    deadlocks = fa.deadlock_count() - deadlocks0

    tx_cnt = after["tx"]["count"] - base["tx"]["count"]
    io_write_mb = round((io1[1] - io0[1]) / 1048576, 2)
    io_write_ops = io1[3] - io0[3]
    row_lock_ms = round(after["row_lock_time_ms"] - base["row_lock_time_ms"], 1)

    cats = res["cats"]
    success = cats.get("success", 0)
    errors = cats.get("error", 0) + cats.get("unavailable", 0)
    total_time = inject_sec + drain_sec
    persisted_tps = round(orders / total_time, 2) if total_time > 0 else 0.0
    drain_only_tps = round(drained_orders / drain_sec, 2) if drain_sec > 0 else 0.0

    check = {
        "db_stock": db_stock,
        "redis_stock": redis_stock,
        "expected_stock": stock - orders,
        "orders": orders,
        "http_success": success,
        "duplicate_pairs": dup_pairs,
        "consume_log_rows": consume_log_rows,
        "local_msg_rows": local_msg_rows,
        "no_oversell": db_stock >= 0 and redis_stock >= 0 and db_stock == stock - orders,
        "redis_db_consistent": redis_stock == db_stock,
        "no_duplicate_orders": dup_pairs == 0 and distinct_users == orders,
        "no_lost_orders": success == orders,
        "no_negative_buckets": negative_buckets == 0,
        "no_http_error": errors == 0,
        "no_deadlock": deadlocks == 0,
        "zero_consume_log_and_timeout_outbox": consume_log_rows == 0 and local_msg_rows == 0,
    }

    return {
        "scenario": name,
        "inject_sec": round(inject_sec, 2),
        "drain_sec": round(drain_sec, 2),
        "http_success_qps": round(success / inject_sec, 2),
        "orders_persisted": orders,
        "persisted_tps": persisted_tps,
        "drain_only_tps": drain_only_tps,
        "speedup_vs_baseline": round(persisted_tps / BASELINE[name]["persisted_tps"], 2),
        "tx_count": tx_cnt,
        "tx_per_order": round(tx_cnt / orders, 4) if orders else None,
        "io_write_mb": io_write_mb,
        "io_write_ops": io_write_ops,
        "io_ops_per_order": round(io_write_ops / orders, 4) if orders else None,
        "row_lock_time_ms": row_lock_ms,
        "mysql_cpu_ms": round((mysql_cpu1 - mysql_cpu0) / 1000, 1)
        if mysql_cpu0 is not None and mysql_cpu1 is not None else None,
        "mq_ready_max": max((p["ready"] for p in queue_series), default=0),
        "deadlocks_delta": deadlocks,
        "check": check,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-dir", default="bench/results/p0")
    ap.add_argument("--stock", type=int, default=50000)
    ap.add_argument("--concurrency", type=int, default=600)
    ap.add_argument("--seconds", type=int, default=30)
    ap.add_argument("--batch-size", type=int, default=250)
    ap.add_argument("--consumers", type=int, default=4)
    ap.add_argument("--global-rate", type=int, default=0,
                    help="0 表示关闭限流测真实上限；>0 表示开启限流并设置 global-rate")
    ap.add_argument("--scenarios", default="unique,hot-bucket,fallback")
    args = ap.parse_args()

    os.makedirs(args.out_dir, exist_ok=True)
    os.makedirs("bench/logs", exist_ok=True)

    ensure_p0_index()
    fa.full_reset(args.stock, fa.even_buckets(args.stock))

    extra = [
        f"--seckill.order-consumer.concurrency={args.consumers}",
        f"--seckill.order-consumer.batch-size={args.batch_size}",
        "--seckill.timeout-scan.enabled=true",
    ]
    if args.global_rate <= 0:
        extra.append("--seckill.rate-limit.enabled=false")
    else:
        extra.extend([
            "--seckill.rate-limit.enabled=true",
            f"--seckill.rate-limit.global-rate={args.global_rate}",
            f"--seckill.rate-limit.global-capacity={args.global_rate * 2}",
        ])

    start_app_p0("bench/logs/p0-bench-app.log", extra)

    print("[warmup] JIT 预热 1000 请求 ...", flush=True)
    subprocess.run(["node", "bench/load.js", "200", "1000", "seckill"], capture_output=True, timeout=300)
    fa.drain_orders(timeout=120)

    reports = []
    for name in [s.strip() for s in args.scenarios.split(",") if s.strip()]:
        if name == "unique":
            stocks, mode = fa.even_buckets(args.stock), "unique"
        elif name == "hot-bucket":
            stocks, mode = fa.skew_buckets(args.stock, 0.8), "same-bucket"
        elif name == "fallback":
            stocks, mode = fa.skew_buckets(args.stock, 0.0), "same-bucket"
        else:
            raise ValueError(f"未知场景: {name}")
        rep = run_p0_scenario(name, mode, args.seconds, args.concurrency, args.stock, stocks)
        reports.append(rep)
        print(json.dumps(rep, ensure_ascii=False, indent=2), flush=True)

    ts = datetime.now().strftime("%Y%m%dT%H%M%S")
    out_file = os.path.join(args.out_dir, f"p0_bench_{ts}.json")
    with open(out_file, "w", encoding="utf-8") as f:
        json.dump({"args": vars(args), "baseline": BASELINE, "reports": reports}, f, ensure_ascii=False, indent=2)
    print(f"\n[written] {out_file}")

    print(f"\n{'场景':<12}{'基线TPS':>10}{'P0落库TPS':>11}{'倍率':>8}{'tx/单':>9}{'写IOPS/单':>11}{'行锁ms':>10}{'一致性':>8}")
    all_ok = True
    for r in reports:
        c = r["check"]
        ok = all(c[k] for k in (
            "no_oversell", "redis_db_consistent", "no_duplicate_orders",
            "no_lost_orders", "no_negative_buckets", "no_http_error",
            "no_deadlock", "zero_consume_log_and_timeout_outbox"
        ))
        all_ok = all_ok and ok
        print(f"{r['scenario']:<12}{BASELINE[r['scenario']]['persisted_tps']:>10.2f}"
              f"{r['persisted_tps']:>11.2f}{r['speedup_vs_baseline']:>7.1f}x"
              f"{(r['tx_per_order'] or 0):>9.4f}{(r['io_ops_per_order'] or 0):>11.4f}"
              f"{r['row_lock_time_ms']:>10.1f}{'PASS' if ok else 'FAIL':>8}")

    sys.exit(0 if all_ok else 1)


if __name__ == "__main__":
    main()
