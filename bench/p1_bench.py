#!/usr/bin/env python3
"""
P1 同 jar A/B 压测脚本（开环 8 进程舰队，严格区分 HTTP 受理与 MySQL 落库口径）。

对照组合（同一份 jar，单一变量切换）：
  1. baseline-2rtt : --seckill.p1.unified-lua-enabled=false
  2. p1-1rtt       : --seckill.p1.unified-lua-enabled=true
  3. p1-1rtt-mq    : --seckill.p1.unified-lua-enabled=true --spring.profiles.active=p1-mq

注意：
  - 仅在独立、可丢弃的隔离测试环境运行（会清空测试队列与表）。
  - 严禁把 HTTP 429 或 HTTP 受理 QPS 混算为 MySQL 落库 TPS。
  - 若要测服务端入口上限（绕开 180/s 全局限流阈值），可加 --global-rate=20000 --global-capacity=20000。

用法示例：
  python bench/p1_bench.py --jar target/voucher-engine-1.0.0.jar --rates 180,1000,2000,4000 --seconds 20 --reps 3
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
import consumer_matrix as cm   # noqa: E402
import final_acceptance as fa  # noqa: E402
import gradient_bench as gb    # noqa: E402

PROCS = 8
LANES = 100
OUT_DIR = os.path.join(BASE, "bench", "results", "p1-ab")


def start_app(jar, extra_args, log_path):
    os.makedirs(os.path.dirname(log_path), exist_ok=True)
    cmd = ["java", "-jar", jar] + extra_args
    proc = subprocess.Popen(
        cmd,
        stdout=open(log_path, "w", encoding="utf-8"),
        stderr=subprocess.STDOUT,
    )
    for _ in range(120):
        code = subprocess.run(
            ["curl", "-s", "-o", os.devnull, "-w", "%{http_code}",
             "http://127.0.0.1:8081/api/voucher/1"],
            capture_output=True, text=True).stdout.strip()
        if code == "200":
            return proc
        time.sleep(1)
    raise RuntimeError(f"应用启动超时，详见日志: {log_path}")


def stop_app(proc):
    if proc is not None and proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
    cm.kill_app()


def med(vals):
    v = sorted(x for x in vals if x is not None)
    return v[len(v) // 2] if v else None


def run_open_round(rate, seconds, tag, stock):
    fa.full_reset(stock, fa.even_buckets(stock))
    per = max(1, rate // PROCS)
    os.makedirs(os.path.join(BASE, "bench", "tmp"), exist_ok=True)

    paths, procs = [], []
    t0 = time.time()
    for i in range(PROCS):
        p = os.path.join(BASE, "bench", "tmp", f"p1_{tag}_{rate}_{i}.json")
        paths.append(p)
        procs.append(subprocess.Popen(
            ["node", "bench/load.js", str(LANES), str(seconds), "seckill",
             "--duration", "--users=unique", f"--rate={per}"],
            stdout=open(p, "w", encoding="utf-8"),
            stderr=subprocess.DEVNULL,
        ))
    for p in procs:
        p.wait(timeout=seconds + 300)
    inject_sec = time.time() - t0

    drain_sec = fa.drain_orders(timeout=600)
    parts = [json.load(open(p, encoding="utf-8")) for p in paths]

    orders = cm.mysql_scalar("SELECT COUNT(*) FROM tb_voucher_order")
    db_stock = cm.mysql_scalar(
        f"SELECT COALESCE(SUM(stock),0) FROM tb_voucher_stock_bucket WHERE voucher_id={gb.VOUCHER_ID}")
    redis_stock = int(gb.redis("GET", f"seckill:stock:{gb.VOUCHER_ID}"))
    dup_pairs = cm.mysql_scalar(
        "SELECT COUNT(*) FROM (SELECT user_id, voucher_id, COUNT(*) c FROM tb_voucher_order "
        "GROUP BY user_id, voucher_id HAVING c>1) t")

    total = sum(x["total"] for x in parts)
    success = sum(x["cats"].get("success", 0) for x in parts)
    biz_rej = sum(x["cats"].get("biz_rejected", 0) for x in parts)
    limited = sum(x["cats"].get("rate_limited", 0) for x in parts)
    err_503 = sum(x["cats"].get("unavailable", 0) + x["cats"].get("error", 0) for x in parts)

    def cat_srv(cat):
        cs = [x["by_cat"][cat]["srv"] for x in parts if x.get("by_cat", {}).get(cat)]
        if not cs:
            return None
        return {m: med([c[m] for c in cs]) for m in ("p50", "p95", "p99")}

    total_span = inject_sec + drain_sec
    return {
        "target_rate": rate,
        "inject_sec": round(inject_sec, 2),
        "drain_sec": round(drain_sec, 2),
        "http": {
            "total": total,
            "success_200": success,
            "biz_rejected_200": biz_rej,
            "rate_limited_429": limited,
            "error_or_503": err_503,
            "offered_qps": round(total / inject_sec, 1),
            "accepted_qps": round((success + biz_rej) / inject_sec, 1),
            "success_qps": round(success / inject_sec, 1),
            "rate_limited_pct": round(100.0 * limited / max(1, total), 2),
        },
        "srv_latency_ms": {
            "success": cat_srv("success"),
            "rate_limited": cat_srv("rate_limited"),
        },
        "orders_persisted": orders,
        "persisted_tps": round(orders / total_span, 2) if total_span else 0,
        "consistency": {
            "db_stock": db_stock,
            "redis_stock": redis_stock,
            "expected_stock": stock - orders,
            "duplicate_pairs": dup_pairs,
            "no_oversell": db_stock >= 0 and redis_stock >= 0 and db_stock == stock - orders,
            "redis_db_consistent": redis_stock == db_stock,
            "no_duplicate_orders": dup_pairs == 0,
            "no_lost_orders": success == orders,
            "no_http_error": err_503 == 0,
        },
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--jar", default="target/voucher-engine-1.0.0.jar")
    ap.add_argument("--rates", default="180,1000,2000,4000")
    ap.add_argument("--seconds", type=int, default=20)
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--stock", type=int, default=200000)
    ap.add_argument("--global-rate", type=int, default=None, help="可选：覆盖全局限流速率")
    ap.add_argument("--global-capacity", type=int, default=None, help="可选：覆盖全局限流容量")
    ap.add_argument("--modes", default="baseline-2rtt,p1-1rtt,p1-1rtt-mq")
    args = ap.parse_args()

    os.makedirs(OUT_DIR, exist_ok=True)
    rates = [int(x) for x in args.rates.split(",") if x.strip()]
    modes = [m.strip() for m in args.modes.split(",") if m.strip()]

    common_args = []
    if args.global_rate is not None:
        common_args.append(f"--seckill.rate-limit.global-rate={args.global_rate}")
    if args.global_capacity is not None:
        common_args.append(f"--seckill.rate-limit.global-capacity={args.global_capacity}")

    mode_flags = {
        "baseline-2rtt": ["--seckill.p1.unified-lua-enabled=false"],
        "p1-1rtt": ["--seckill.p1.unified-lua-enabled=true"],
        "p1-1rtt-mq": ["--seckill.p1.unified-lua-enabled=true", "--spring.profiles.active=p1-mq"],
    }

    all_results = {
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "jar": args.jar,
        "procs": PROCS,
        "lanes": LANES,
        "seconds": args.seconds,
        "reps": args.reps,
        "stock": args.stock,
        "common_args": common_args,
        "modes": {},
    }

    for mode in modes:
        if mode not in mode_flags:
            raise ValueError(f"未知 mode: {mode}")
        print(f"\n==================== 模式: {mode} ====================", flush=True)
        cm.kill_app()
        log_path = os.path.join(BASE, "bench", "logs", f"p1-{mode}.log")
        proc = start_app(args.jar, mode_flags[mode] + common_args, log_path)
        try:
            # JIT 暖机
            for i in range(3):
                subprocess.run(["node", "bench/load.js", "100", "300", "seckill"],
                               capture_output=True, timeout=300)
                fa.drain_orders(timeout=300)
                print(f"[warmup:{mode}] {i + 1}/3", flush=True)

            mode_out = {}
            for rate in rates:
                reps = []
                for r in range(args.reps):
                    res = run_open_round(rate, args.seconds, mode, args.stock)
                    reps.append(res)
                    ok = all(res["consistency"][k] for k in (
                        "no_oversell", "redis_db_consistent",
                        "no_duplicate_orders", "no_lost_orders", "no_http_error"))
                    print(f"  [{mode}] rate={rate}/s rep {r + 1}/{args.reps} "
                          f"offered={res['http']['offered_qps']} ok_qps={res['http']['success_qps']} "
                          f"persisted_tps={res['persisted_tps']} "
                          f"srv_p99={res['srv_latency_ms']['success']} consistency={'PASS' if ok else 'FAIL'}",
                          flush=True)
                mode_out[str(rate)] = reps
            all_results["modes"][mode] = mode_out
        finally:
            stop_app(proc)

    out_path = os.path.join(OUT_DIR, f"p1_ab_{datetime.now():%Y%m%dT%H%M%S}.json")
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(all_results, f, ensure_ascii=False, indent=2)
    print(f"\n[written] {out_path}", flush=True)


if __name__ == "__main__":
    main()
