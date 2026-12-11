#!/usr/bin/env python3
"""
P2 独立候选分支同口径 A/B 压测脚本（仅测 P2 可独立验证的接入层与 MySQL 双 1 组提交）。

设计原则（严格遵守口径与边界）：
  1. 复用 bench/load.js 开环多进程舰队（8 进程 × 100 lane），剔除客户端事件循环排队；
  2. 同一个 jar 内通过 --seckill.edge.async-enabled=false|true 做单变量对照，
     也可通过 --profile=p2-edge 叠加 Tomcat NIO 连接参数调优；
  3. 明确区分「HTTP 入口吞吐 / 429 过载 P99」与「MySQL 实际落库 TPS」；
     未合入 P0 批量落库前，落库上限仍受 main 单行消费者约束，绝不把入口 QPS 当落库 TPS；
  4. 自动核对 MySQL 双 1 持久化参数（innodb_flush_log_at_trx_commit=1, sync_binlog=1）
     及每轮落库对账（无超卖、无重复、无丢单、Redis/DB 库存一致）。

用法（仅在本地隔离测试环境执行）：
  mvn -DskipTests package
  python bench/p2_bench.py --jar target/voucher-engine-1.0.0.jar --mode sync  --tag p2-sync
  python bench/p2_bench.py --jar target/voucher-engine-1.0.0.jar --mode async --tag p2-async
"""
import argparse
import json
import os
import subprocess
import sys
import time
from datetime import datetime

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(BASE, "bench"))
import consumer_matrix as cm          # noqa: E402
import final_acceptance as fa         # noqa: E402
import gradient_bench as gb           # noqa: E402

PROCS = 8
LANES = 100
OUT_DIR = os.path.join("bench", "results", "p2-ab")


def mysql_durability_snapshot():
    """读取 MySQL 持久化与组提交运行时参数，确认未放松双 1。"""
    vars_to_check = (
        "innodb_flush_log_at_trx_commit",
        "sync_binlog",
        "innodb_redo_log_capacity",
        "binlog_group_commit_sync_delay",
        "binlog_group_commit_sync_no_delay_count",
    )
    out = {}
    for v in vars_to_check:
        try:
            res = gb.mysql(f"SHOW VARIABLES LIKE '{v}';")
            parts = res.split("\t")
            out[v] = parts[1] if len(parts) >= 2 else res
        except Exception as e:
            out[v] = f"error:{e}"
    return out


def start_jar(jar, mode, profile, extra_args, log_path):
    os.makedirs("bench/logs", exist_ok=True)
    cmd = ["java", "-jar", jar, f"--seckill.edge.async-enabled={'true' if mode == 'async' else 'false'}"]
    if profile:
        cmd.append(f"--spring.profiles.active={profile}")
    if extra_args:
        cmd.extend(extra_args)

    kwargs = {}
    if os.name == "nt":
        kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP

    proc = subprocess.Popen(
        cmd,
        stdout=open(log_path, "w", encoding="utf-8"),
        stderr=subprocess.STDOUT,
        **kwargs,
    )
    for _ in range(120):
        code = subprocess.run(
            ["curl", "-s", "-o", os.devnull, "-w", "%{http_code}",
             "http://127.0.0.1:8081/api/voucher/1"],
            capture_output=True, text=True).stdout.strip()
        if code == "200":
            return proc
        time.sleep(1)
    raise RuntimeError(f"应用启动超时，请检查日志: {log_path}")


def med(vals):
    v = sorted(x for x in vals if x is not None)
    return v[len(v) // 2] if v else None


def reconcile_after_run(initial_stock, http_success):
    orders = cm.mysql_scalar("SELECT COUNT(*) FROM tb_voucher_order")
    db_stock = cm.mysql_scalar(
        f"SELECT COALESCE(SUM(stock),0) FROM tb_voucher_stock_bucket WHERE voucher_id={gb.VOUCHER_ID}")
    redis_stock = int(gb.redis("GET", f"seckill:stock:{gb.VOUCHER_ID}") or -1)
    dup_pairs = cm.mysql_scalar(
        "SELECT COUNT(*) FROM (SELECT user_id, voucher_id, COUNT(*) c FROM tb_voucher_order "
        "GROUP BY user_id, voucher_id HAVING c>1) t")
    neg_buckets = cm.mysql_scalar(
        f"SELECT COUNT(*) FROM tb_voucher_stock_bucket WHERE voucher_id={gb.VOUCHER_ID} AND stock<0")
    return {
        "orders_persisted": orders,
        "http_success": http_success,
        "db_stock": db_stock,
        "redis_stock": redis_stock,
        "expected_stock": initial_stock - orders,
        "dup_pairs": dup_pairs,
        "negative_buckets": neg_buckets,
        "consistent": (
            orders == http_success
            and db_stock == initial_stock - orders
            and redis_stock == db_stock
            and dup_pairs == 0
            and neg_buckets == 0
        ),
    }


def run_fleet(rate, seconds, tag, stock=200000):
    fa.full_reset(stock, fa.even_buckets(stock))
    per = rate // PROCS
    paths, procs = [], []
    t0 = time.time()
    for i in range(PROCS):
        p = os.path.join("bench", "tmp", f"p2_{tag}_{rate}_{i}.json")
        paths.append(p)
        procs.append(subprocess.Popen(
            ["node", "bench/load.js", str(LANES), str(seconds), "seckill",
             "--duration", "--users=unique", f"--rate={per}"],
            stdout=open(p, "w", encoding="utf-8"), stderr=subprocess.DEVNULL))
    for p in procs:
        p.wait(timeout=seconds + 300)
    inject_sec = time.time() - t0
    drain_sec = fa.drain_orders(timeout=300)
    parts = [json.load(open(p, encoding="utf-8")) for p in paths]
    http_success = sum(t["cats"].get("success", 0) for t in parts)
    check = reconcile_after_run(stock, http_success)
    persisted_tps = round(check["orders_persisted"] / max(0.001, inject_sec + drain_sec), 2)
    return {
        "parts": parts,
        "inject_sec": round(inject_sec, 2),
        "drain_sec": round(drain_sec, 2),
        "persisted_tps": persisted_tps,
        "reconcile": check,
    }


def agg_rate(runs):
    tot_qps = sum(sum(t["qps"] for t in r["parts"]) for r in runs)
    out = {
        "offered_qps": round(tot_qps / len(runs), 1),
        "persisted_tps_median": med([r["persisted_tps"] for r in runs]),
        "all_consistent": all(r["reconcile"]["consistent"] for r in runs),
        "reconcile_runs": [r["reconcile"] for r in runs],
    }
    for cat in ("success", "rate_limited", "unavailable", "error"):
        per_rep = []
        counts = []
        for r in runs:
            cs = [t["by_cat"][cat] for t in r["parts"] if t["by_cat"].get(cat)]
            counts.append(sum(c["n"] for c in cs))
            if cs:
                per_rep.append({m: med([c["srv"][m] for c in cs]) for m in ("p50", "p95", "p99")})
        if per_rep:
            out[cat] = {m: med([x[m] for x in per_rep]) for m in ("p50", "p95", "p99")}
            out[cat]["n"] = int(med(counts))
        else:
            out[cat] = {"n": 0}
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--jar", required=True)
    ap.add_argument("--mode", choices=["sync", "async"], required=True)
    ap.add_argument("--tag", required=True)
    ap.add_argument("--profile", default="p2-edge", help="async 模式下默认启用 p2-edge；sync 可传空串")
    ap.add_argument("--rates", default="180,1000,2000,4000,6000")
    ap.add_argument("--seconds", type=int, default=20)
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--extra-arg", action="append", default=[])
    args = ap.parse_args()

    os.makedirs(OUT_DIR, exist_ok=True)
    os.makedirs("bench/tmp", exist_ok=True)

    mysql_vars = mysql_durability_snapshot()
    print(f"[mysql] {json.dumps(mysql_vars, ensure_ascii=False)}", flush=True)
    if mysql_vars.get("innodb_flush_log_at_trx_commit") != "1" or mysql_vars.get("sync_binlog") != "1":
        raise RuntimeError("MySQL 未处于双 1 持久化配置，中止压测以避免口径失真")

    profile = args.profile if args.mode == "async" else ""
    print(f"[init] 停止旧进程，启动 {args.jar} (mode={args.mode}, profile={profile or 'default'})", flush=True)
    cm.kill_app()
    start_jar(args.jar, args.mode, profile, args.extra_arg,
              os.path.join("bench", "logs", f"p2-{args.tag}.log"))

    print("[warmup] 3 轮 × 300 请求", flush=True)
    for i in range(3):
        subprocess.run(["node", "bench/load.js", "100", "300", "seckill"],
                       capture_output=True, timeout=600)
        fa.drain_orders(timeout=300)
        print(f"[warmup] {i + 1}/3", flush=True)

    report = {
        "jar": args.jar,
        "mode": args.mode,
        "profile": profile or "default",
        "tag": args.tag,
        "procs": PROCS,
        "lanes": LANES,
        "seconds": args.seconds,
        "reps": args.reps,
        "mysql_vars": mysql_vars,
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "open": {},
    }

    for rate in [int(x) for x in args.rates.split(",") if x.strip()]:
        print(f"\n=== 开环 {rate}/s × {args.reps} 轮 (mode={args.mode}) ===", flush=True)
        runs = []
        for rep in range(args.reps):
            r = run_fleet(rate, args.seconds, args.tag)
            runs.append(r)
            print(f"  rep {rep + 1}/{args.reps}: persisted_tps={r['persisted_tps']} "
                  f"consistent={r['reconcile']['consistent']}", flush=True)
        report["open"][str(rate)] = agg_rate(runs)

    out_path = os.path.join(OUT_DIR, f"p2_{args.tag}_{datetime.now():%Y%m%dT%H%M%S}.json")
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    print(f"\n[written] {out_path}", flush=True)
    cm.kill_app()


if __name__ == "__main__":
    main()
