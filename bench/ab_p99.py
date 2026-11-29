#!/usr/bin/env python3
"""P99 专项 A/B：同一驱动、同一条件，对比 baseline jar 与修复 jar。

## 为什么不用「各进程 P99 取中位」

分位数不是可平均量。8 个进程各取 P99 再取中位，得到的是「中位进程的 P99」，
不是「全部请求的 P99」——分布右偏时会系统性低估，且完全不随样本量收敛。
这里改为：每个进程输出微秒直方图（0.1ms 分箱），合并 = 逐键求和，
再对合并后的分布算分位。这是精确的全局分位数。

## 为什么开环 + 多进程

闭环 600 的读数由客户端事件循环决定（实测 200 个 Tomcat 线程里 196 个空闲）。
开环把「到达率」与「并发数」解耦；多进程是为了让单个 Node 事件循环不成为瓶颈。
每进程独立用户 ID 区间（--proc-id），否则多进程会为同一 userId 发请求，
被用户级令牌桶判 429、被 Lua SISMEMBER 判重复单。

## 延迟口径

  client_delay  JS 事件循环调度延迟（客户端，开环才非零）
  conn_wait     取连接（连接池/建连）
  send          写请求
  ttfb          网络往返 + 服务端处理到首字节 + 客户端回调调度
  body          响应体传输 + 客户端读回调
  total         want → end 全程

  ttfb **不等于纯服务端耗时**。要界定客户端与网络贡献，必须同速率跑
  bench/probes/null_server.js 对照（零服务端），剩下的就是地板。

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
import gradient_bench as gb           # noqa: E402

PROCS = 8
LANES = 100
OUT_DIR = os.path.join("bench", "results", "p99-ab")
# 每进程原始直方图与结果文件放一起提交：聚合文件只存算好的分位，
# 没有原始直方图就无法复核全局分位，也无法换分位口径重算。
TMP = os.path.join(OUT_DIR, "raw")
# 每轮初始库存。4000/s × 30s ≈ 12 万请求，200k 保证不会因售罄提前结束。
STOCK = 200_000


def split_rate(total, procs):
    """把目标速率拆到各进程，余数分给前几个进程，保证合计恰好等于 total。

    不能用 total // procs 统一发：150/8=18 → 合计 144，比目标少 4%，
    会让「150/s 档」实际只有 144/s，和 180/s 档的对比失去意义。
    """
    base, rem = divmod(int(total), procs)
    return [base + (1 if i < rem else 0) for i in range(procs)]


def start_jar(jar, log):
    """用指定 jar 启动，不做任何配置覆盖（与最终验收同口径）。"""
    os.makedirs("bench/logs", exist_ok=True)
    with open(log, "w", encoding="utf-8") as f:
        subprocess.Popen(["java", "-jar", jar], stdout=f, stderr=subprocess.STDOUT,
                         creationflags=subprocess.CREATE_NEW_PROCESS_GROUP)
    for _ in range(120):
        code = subprocess.run(
            ["curl", "-s", "-o", os.devnull, "-w", "%{http_code}",
             "http://127.0.0.1:8081/api/voucher/1"],
            capture_output=True, text=True).stdout.strip()
        if code == "200":
            return
        time.sleep(1)
    raise RuntimeError("app 启动超时")


def merge_hists(hists):
    """逐键求和。输入是 [[bin, count], ...] 的列表（每个进程一份）。"""
    out = {}
    for pairs in hists:
        for v, c in pairs:
            out[v] = out.get(v, 0) + c
    return sorted(out.items())


def pct(pairs, p):
    n = sum(c for _, c in pairs)
    if not n:
        return None
    idx = int(n * p / 100)
    cum = 0
    for v, c in pairs:
        cum += c
        if cum > idx:
            return round(v / 1000.0, 1)
    return round(pairs[-1][0] / 1000.0, 1)


def agg_fleet(runs):
    """一次 fleet 运行（8 进程）→ 合并后的统计。"""
    merged = {k: [] for k in ("success", "rate_limited", "biz_rejected", "error", "unavailable")}
    cats = {}
    qps = 0.0
    sent = 0
    user_spans = []
    target = 0
    for t in runs:
        qps += t["qps"]
        sent += t.get("sent_total_check", 0)
        target += t.get("target_rate") or 0
        for k, v in t["cats"].items():
            cats[k] = cats.get(k, 0) + v
        user_spans.append((t["proc_id"], t["user_min"], t["user_max"]))
        for cat, a in t["by_cat"].items():
            if cat in merged:
                merged[cat].append(a)

    out = {"qps": round(qps, 1), "target_rate": target, "cats": cats,
           "sent_total": sent, "user_spans": user_spans,
           "elapsed": round(max(t["elapsed"] for t in runs), 2)}
    for cat in ("success", "rate_limited", "biz_rejected", "error"):
        if not merged[cat]:
            continue
        m = merged[cat]
        tot = merge_hists([x["hist"]["total"] for x in m])
        ttf = merge_hists([x["hist"]["ttfb"] for x in m])
        cdl = merge_hists([x["hist"]["client_delay"] for x in m])
        out[cat] = {
            "n": sum(x["n"] for x in m),
            "total": {f"p{p}": pct(tot, p) for p in (50, 95, 99)},
            "ttfb": {f"p{p}": pct(ttf, p) for p in (50, 95, 99)},
            "client_delay": {f"p{p}": pct(cdl, p) for p in (50, 95, 99)},
        }
    return out


def user_overlap(user_spans):
    """校验各进程用户区间不重叠。返回重叠的进程对。"""
    spans = sorted((lo, hi, pid) for pid, lo, hi in user_spans)
    bad = []
    for i in range(len(spans) - 1):
        if spans[i][1] >= spans[i + 1][0]:
            bad.append((spans[i][2], spans[i + 1][2]))
    return bad


def run_fleet(rate, seconds, tag, rep, stock=STOCK):
    fa.full_reset(stock, fa.even_buckets(stock))
    per = split_rate(rate, PROCS)
    procs, paths = [], []
    for i in range(PROCS):
        # 文件名带轮次：同名会互相覆盖，前两轮的原始直方图就没了。
        p = os.path.join(TMP, f"ab_{tag}_{rate}_r{rep}_{i}.json")
        paths.append(p)
        env = dict(os.environ, LOAD_PROC_ID=str(i))
        procs.append(subprocess.Popen(
            ["node", "bench/load.js", str(LANES), str(seconds), "seckill",
             "--duration", "--users=unique", f"--rate={per[i]}"],
            stdout=open(p, "w", encoding="utf-8"), stderr=subprocess.DEVNULL, env=env))
    for p in procs:
        p.wait(timeout=seconds + 300)
    return [json.load(open(p, encoding="utf-8")) for p in paths]


def run_null_control(rate, seconds, tag):
    """同速率打零成本服务端（null_server），得到客户端+网络的延迟地板。

    ttfb 含网络往返与客户端回调调度。若 null_server 的 ttfb99 与真实服务的
    ttfb99 同量级，说明读数被客户端/网络主导，不能当服务端结论。
    """
    port = "8099"
    srv = subprocess.Popen(["node", "bench/probes/null_server.js", port],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(1.5)
    per = split_rate(rate, PROCS)
    procs, paths = [], []
    try:
        for i in range(PROCS):
            p = os.path.join(TMP, f"null_{tag}_{rate}_{i}.json")
            paths.append(p)
            env = dict(os.environ, LOAD_PROC_ID=str(i), PORT=port)
            procs.append(subprocess.Popen(
                ["node", "bench/load.js", str(LANES), str(seconds), "detail",
                 "--duration", "--users=unique", f"--rate={per[i]}"],
                stdout=open(p, "w", encoding="utf-8"), stderr=subprocess.DEVNULL, env=env))
        for p in procs:
            p.wait(timeout=seconds + 120)
    finally:
        srv.terminate()
    return agg_fleet([json.load(open(p, encoding="utf-8")) for p in paths])


def run_closed(conc, seconds, tag, stock=STOCK):
    """闭环只用于说明「客户端排队」，不作为服务端结论。"""
    fa.full_reset(stock, fa.even_buckets(stock))
    p = os.path.join(TMP, f"ab_{tag}_closed{conc}.json")
    env = dict(os.environ, LOAD_PROC_ID="0")
    with open(p, "w", encoding="utf-8") as f:
        subprocess.run(["node", "bench/load.js", str(conc), str(seconds), "seckill",
                        "--duration", "--users=unique"],
                       stdout=f, stderr=subprocess.DEVNULL, timeout=seconds + 300, env=env)
    return json.load(open(p, encoding="utf-8"))


def validate_consistency(stock=None):
    """压测后的数据一致性校验。返回字典，供结果文件留档。

    stock 给出本轮初始库存时，同时校验「剩余库存 = 初始 − 落库单数」。
    """
    v = gb.VOUCHER_ID
    orders = cm.mysql_scalar("SELECT COUNT(*) FROM tb_voucher_order")
    out = {
        "orders": orders,
        "distinct_users": cm.mysql_scalar("SELECT COUNT(DISTINCT user_id) FROM tb_voucher_order"),
        "dup_pairs": cm.mysql_scalar(
            "SELECT COUNT(*) FROM (SELECT user_id,voucher_id,COUNT(*) c FROM tb_voucher_order "
            "GROUP BY user_id,voucher_id HAVING c>1) t"),
        "redis_stock": int(gb.redis("GET", f"seckill:stock:{v}")),
        "db_stock": cm.mysql_scalar(
            f"SELECT COALESCE(SUM(stock),0) FROM tb_voucher_stock_bucket WHERE voucher_id={v}"),
        "neg_buckets": cm.mysql_scalar(
            f"SELECT COUNT(*) FROM tb_voucher_stock_bucket WHERE voucher_id={v} AND stock<0"),
        "bad_bucket_orders": cm.mysql_scalar(
            "SELECT COUNT(*) FROM tb_voucher_order o LEFT JOIN tb_voucher_stock_bucket b "
            "ON b.voucher_id=o.voucher_id AND b.bucket_id=o.stock_bucket_id "
            "WHERE o.stock_bucket_id IS NULL OR b.bucket_id IS NULL"),
        "local_msg_not_sent": cm.mysql_scalar(
            "SELECT COUNT(*) FROM tb_local_message WHERE status<>1"),
        "local_msg_total": cm.mysql_scalar("SELECT COUNT(*) FROM tb_local_message"),
        "msg_by_status": cm.mysql_scalar(
            "SELECT GROUP_CONCAT(CONCAT(status,':',c) ORDER BY status) FROM "
            "(SELECT status,COUNT(*) c FROM tb_local_message GROUP BY status) t"),
        "mq_ready": fa.queue_sample()[0],
    }
    if stock is not None:
        out["expected_stock"] = int(stock) - int(orders)
        out["stock_ok"] = (out["expected_stock"] == int(out["redis_stock"])
                           == int(out["db_stock"]))
    return out


def save_report(report, path):
    """原子写入：先写临时文件再替换，避免中途被杀留下半截 JSON。"""
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--jar", required=True)
    ap.add_argument("--tag", required=True)
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--seconds", type=int, default=30)
    ap.add_argument("--rates", default="150,180,1000,2000,4000")
    ap.add_argument("--closed", default="600")
    ap.add_argument("--null-control", default="150,4000",
                    help="在这些速率上同条件跑 null_server，测客户端/网络地板；空串跳过")
    ap.add_argument("--resume", action="store_true",
                    help="复用已存在的 ab_<tag>.json 中已完成的轮次，只补跑缺的")
    ap.add_argument("--no-start", action="store_true",
                    help="假定应用已按 --jar 启动，不重启；配合 --resume 分档补跑")
    ap.add_argument("--no-warmup", action="store_true",
                    help="跳过暖机（同一 JVM 续跑时用，避免重复预热改变条件）")
    ap.add_argument("--no-stop", action="store_true", help="结束时不停应用")
    args = ap.parse_args()

    os.makedirs(OUT_DIR, exist_ok=True)
    os.makedirs(TMP, exist_ok=True)

    print(f"[init] 停止旧进程，启动 {args.jar}", flush=True)
    if args.no_start:
        pid = cm.app_pid()
        if not pid:
            raise RuntimeError("--no-start 但应用未运行")
        print(f"[init] 复用已在运行的 PID={pid}", flush=True)
    else:
        cm.kill_app()
        start_jar(args.jar, os.path.join("bench", "logs", f"ab-{args.tag}.log"))
        pid = cm.app_pid()
        print(f"[init] PID={pid} ready", flush=True)

    # 暖机：让 JIT 进入稳态，否则第一档会被编译开销污染。
    # 两臂都用同样的方式预热，前后保持一致。
    if args.no_warmup:
        print("[warmup] 跳过（同一 JVM 续跑）", flush=True)
    else:
        print("[warmup] 3 轮 × 300 请求", flush=True)
        for i in range(3):
            subprocess.run(["node", "bench/load.js", "100", "300", "seckill"],
                           capture_output=True, timeout=600)
            fa.drain_orders(timeout=300)
            print(f"[warmup] {i + 1}/3", flush=True)

    report = {"jar": args.jar, "tag": args.tag, "procs": PROCS, "lanes": LANES,
              "seconds": args.seconds, "reps": args.reps,
              "timestamp": datetime.now().isoformat(timespec="seconds"),
              "rates_split": {}, "open": {}, "closed": {}, "null_control": {}}

    # 结果文件名固定（不带时间戳）：被打断后可以用 --resume 续跑同一份文件。
    out_path = os.path.join(OUT_DIR, f"ab_{args.tag}.json")
    if args.resume and os.path.exists(out_path):
        prev = json.load(open(out_path, encoding="utf-8"))
        if prev.get("jar") != args.jar:
            raise RuntimeError(f"{out_path} 属于 {prev.get('jar')}，不能续跑到 {args.jar}")
        report = prev
        report["null_control"] = report.get("null_control") or {}
        done = {k: len(v) for k, v in report["open"].items()}
        print(f"[resume] 已有：{done}", flush=True)
    save_report(report, out_path)

    for rate in [int(x) for x in args.rates.split(",") if x.strip()]:
        per = split_rate(rate, PROCS)
        report["rates_split"][str(rate)] = per
        print(f"\n=== 开环 {rate}/s（各进程 {per}）× {args.reps} 轮 ===", flush=True)
        # 续跑：已有轮次直接复用，不再重跑（重跑会重复消耗库存与时间）。
        reps = report["open"].get(str(rate), [])
        if reps:
            print(f"  [resume] 已有 {len(reps)} 轮，跳过", flush=True)
        for rep in range(len(reps), args.reps):
            runs = run_fleet(rate, args.seconds, args.tag, rep)
            a = agg_fleet(runs)
            ov = user_overlap(a["user_spans"])
            if ov:
                print(f"  [ERROR] 用户 ID 区间重叠: {ov}", flush=True)
            a["user_overlap"] = ov
            fa.drain_orders(timeout=300)
            # 每轮都校验：清库是按轮做的，只留整档末尾的校验会看不到前几轮。
            a["consistency"] = validate_consistency(STOCK)
            a["raw_procs"] = [os.path.basename(p) for p in
                              (os.path.join(TMP, f"ab_{args.tag}_{rate}_r{rep}_{i}.json")
                               for i in range(PROCS))]
            reps.append(a)
            # 逐轮落盘：整轮跑完才写的话，中途被打断就全丢（已发生过一次）。
            report["open"][str(rate)] = reps
            save_report(report, out_path)
            c = a["consistency"]
            print(f"  rep {rep + 1}/{args.reps}: 完成 {a['qps']:.1f}/s "
                  f"成功 {a['cats'].get('success', 0)} "
                  f"429 {a['cats'].get('rate_limited', 0)} "
                  f"| 订单 {c['orders']} 用户 {c['distinct_users']} "
                  f"库存 redis/db {c['redis_stock']}/{c['db_stock']} "
                  f"重复单 {c['dup_pairs']} 负库存桶 {c['neg_buckets']} "
                  f"无效桶订单 {c['bad_bucket_orders']} "
                  f"未发送消息 {c['local_msg_not_sent']}/{c['local_msg_total']}", flush=True)

    for conc in [int(x) for x in args.closed.split(",") if x.strip()]:
        print(f"\n=== 闭环 {conc} × {args.reps} 轮 ===", flush=True)
        reps = report["closed"].get(str(conc), [])
        for rep in range(len(reps), args.reps):
            r = run_closed(conc, args.seconds, args.tag)
            reps.append(r)
            report["closed"][str(conc)] = reps
            save_report(report, out_path)
            fa.drain_orders(timeout=300)
            print(f"  rep {rep + 1}/{args.reps}: qps={r['qps']:.1f}", flush=True)

    # 客户端地板：同速率打零成本服务端。应用保持运行（空闲），
    # 让客户端面对的 CPU 竞争条件与正式测量一致。
    for rate in [int(x) for x in args.null_control.split(",") if x.strip()]:
        if str(rate) in report["null_control"]:
            print(f"[null_server] {rate}/s 已有，跳过", flush=True)
            continue
        print(f"\n=== null_server 对照 {rate}/s ===", flush=True)
        nc = run_null_control(rate, args.seconds, args.tag)
        report["null_control"][str(rate)] = nc
        save_report(report, out_path)
        s = nc.get("success")
        print(f"  完成 {nc['qps']:.1f}/s  ttfb99={s['ttfb']['p99'] if s else '—'}ms "
              f"cdly99={s['client_delay']['p99'] if s else '—'}ms", flush=True)

    print(f"\n[written] {out_path}", flush=True)

    if not args.no_stop:
        cm.kill_app()
    print("[done]", flush=True)


if __name__ == "__main__":
    main()
