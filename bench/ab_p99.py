#!/usr/bin/env python3
"""P99 专项 A/B：同一驱动、同一条件，对比 baseline jar 与修复 jar。

设计要点（为什么不能直接用 latency_probe）：
  - 闭环 600 的读数被客户端事件循环污染（实测 196/200 Tomcat 线程空闲），
    因此服务端延迟必须用「开环 + 多进程」测：每个 Node 进程 100 lane，
    8 个进程合计 800 lane 但只按 --rate 发车，客户端不会成为瓶颈。
  - 闭环 600 仍然保留，但只用它的 wait 拆分说明「那是客户端排队」，
    不作为服务端 P99 的结论依据。

用法：
  python bench/ab_p99.py --jar bench/backup/voucher-engine-dfa693e-baseline.jar --tag before
  python bench/ab_p99.py --jar target/voucher-engine-1.0.0.jar --tag after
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

PROCS = 8
LANES = 100
OUT_DIR = os.path.join("bench", "results", "p99-ab")


def kill_app():
    cm.kill_app()


def start_jar(jar, log):
    """用指定 jar 启动，不做任何配置覆盖（与最终验收同口径）。"""
    os.makedirs("bench/logs", exist_ok=True)
    proc = subprocess.Popen(
        ["java", "-jar", jar],
        stdout=open(log, "w", encoding="utf-8"),
        stderr=subprocess.STDOUT,
        creationflags=subprocess.CREATE_NEW_PROCESS_GROUP,
    )
    for _ in range(120):
        code = subprocess.run(
            ["curl", "-s", "-o", os.devnull, "-w", "%{http_code}",
             "http://127.0.0.1:8081/api/voucher/1"],
            capture_output=True, text=True).stdout.strip()
        if code == "200":
            return proc
        time.sleep(1)
    raise RuntimeError("app 启动超时")


def run_fleet(rate, seconds, tag, stock=200000):
    """开环多进程舰队：全局 rate 均摊到 PROCS 个进程。"""
    fa.full_reset(stock, fa.even_buckets(stock))
    per = rate // PROCS
    paths = []
    procs = []
    for i in range(PROCS):
        p = os.path.join("bench", "tmp", f"ab_{tag}_{rate}_{i}.json")
        paths.append(p)
        procs.append(subprocess.Popen(
            ["node", "bench/load.js", str(LANES), str(seconds), "seckill",
             "--duration", "--users=unique", f"--rate={per}"],
            stdout=open(p, "w", encoding="utf-8"), stderr=subprocess.DEVNULL))
    for p in procs:
        p.wait(timeout=seconds + 300)
    return [json.load(open(p, encoding="utf-8")) for p in paths]


def run_closed(conc, seconds, tag, stock=200000):
    fa.full_reset(stock, fa.even_buckets(stock))
    p = os.path.join("bench", "tmp", f"ab_{tag}_closed{conc}.json")
    with open(p, "w", encoding="utf-8") as f:
        subprocess.run(["node", "bench/load.js", str(conc), str(seconds), "seckill",
                        "--duration", "--users=unique"],
                       stdout=f, stderr=subprocess.DEVNULL, timeout=seconds + 300)
    return json.load(open(p, encoding="utf-8"))


def med(vals):
    v = sorted(x for x in vals if x is not None)
    return v[len(v) // 2] if v else None


def agg_fleet(runs):
    """多进程结果合并：吞吐求和，分位数取各进程同分位的中位。"""
    tot_qps = sum(sum(t["qps"] for t in r) for r in runs)
    out = {"qps": round(tot_qps / len(runs), 1)}
    for cat in ("success", "rate_limited"):
        per_rep = []
        for rep in runs:
            cs = [t["by_cat"][cat] for t in rep if t["by_cat"].get(cat)]
            if not cs:
                continue
            per_rep.append({m: med([c["srv"][m] for c in cs]) for m in ("p50", "p95", "p99")})
        if per_rep:
            out[cat] = {m: med([r[m] for r in per_rep]) for m in ("p50", "p95", "p99")}
            out[cat]["n"] = int(med([sum(c["n"] for c in
                                       (t["by_cat"][cat] for t in rep if t["by_cat"].get(cat)))
                                     for rep in runs]))
    tot = [sum(t["total"] for t in rep) for rep in runs]
    lim = [sum(t["cats"].get("rate_limited", 0) for t in rep) for rep in runs]
    out["reject_pct"] = round(100.0 * med(lim) / max(1, med(tot)), 1)
    return out


def agg_closed(runs):
    out = {"qps": round(med([r["qps"] for r in runs]), 1)}
    for cat in ("success", "rate_limited"):
        out[cat] = {}
        for m in ("p50", "p95", "p99"):
            out[cat][m] = med([r["by_cat"].get(cat, {}).get("total", {}).get(m) for r in runs])
            out[cat]["srv_" + m] = med([r["by_cat"].get(cat, {}).get("srv", {}).get(m) for r in runs])
            out[cat]["wait_" + m] = med([r["by_cat"].get(cat, {}).get("wait", {}).get(m) for r in runs])
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--jar", required=True)
    ap.add_argument("--tag", required=True)
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--seconds", type=int, default=20)
    ap.add_argument("--rates", default="180,1000,2000,4000")
    ap.add_argument("--closed", default="600")
    args = ap.parse_args()

    os.makedirs(OUT_DIR, exist_ok=True)
    os.makedirs("bench/tmp", exist_ok=True)

    print(f"[init] 停止旧进程，启动 {args.jar}", flush=True)
    kill_app()
    proc = start_jar(args.jar, os.path.join("bench", "logs", f"ab-{args.tag}.log"))
    pid = cm.app_pid()
    print(f"[init] PID={pid} ready", flush=True)

    # 暖机：让 JIT 进入稳态，否则第一档会被编译开销污染
    print("[warmup] 3 轮 × 300 请求", flush=True)
    for i in range(3):
        subprocess.run(["node", "bench/load.js", "100", "300", "seckill"],
                       capture_output=True, timeout=600)
        fa.drain_orders(timeout=300)
        print(f"[warmup] {i + 1}/3", flush=True)

    report = {"jar": args.jar, "tag": args.tag, "procs": PROCS, "lanes": LANES,
              "seconds": args.seconds, "reps": args.reps,
              "timestamp": datetime.now().isoformat(timespec="seconds"),
              "open": {}, "closed": {}}

    for rate in [int(x) for x in args.rates.split(",") if x.strip()]:
        print(f"\n=== 开环 {rate}/s × {args.reps} 轮 ===", flush=True)
        runs = []
        for rep in range(args.reps):
            runs.append(run_fleet(rate, args.seconds, args.tag))
            fa.drain_orders(timeout=300)
            print(f"  rep {rep + 1}/{args.reps} done", flush=True)
        report["open"][str(rate)] = agg_fleet(runs)

    for conc in [int(x) for x in args.closed.split(",") if x.strip()]:
        print(f"\n=== 闭环 {conc} × {args.reps} 轮 ===", flush=True)
        runs = []
        for rep in range(args.reps):
            runs.append(run_closed(conc, args.seconds, args.tag))
            fa.drain_orders(timeout=300)
            print(f"  rep {rep + 1}/{args.reps} done", flush=True)
        report["closed"][str(conc)] = agg_closed(runs)

    out = os.path.join(OUT_DIR, f"ab_{args.tag}_{datetime.now():%Y%m%dT%H%M%S}.json")
    with open(out, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    print(f"\n[written] {out}", flush=True)

    kill_app()
    print("[done]", flush=True)


if __name__ == "__main__":
    main()
