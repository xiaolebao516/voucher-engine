#!/usr/bin/env python3
"""把 ab_p99.py 的前后两份结果并排打印。只读，不跑压测。

口径说明：
  ttfb  网络往返 + 服务端处理到首字节 + 客户端回调调度。
        **不是纯服务端耗时**。客户端/网络地板见 null_server 对照段。
  cdly  client_delay，JS 事件循环调度延迟，属于客户端。
  每轮的分位数都是「该轮 8 个进程直方图合并后」的全局值；
  表中「范围」是 3 轮的 [最小, 最大]，不是把 3 轮再合并（合并会把轮间
  抖动抹掉，反而看不出稳定性）。
"""
import json
import sys

CATS = (("success", "成功"), ("rate_limited", "429"),
        ("biz_rejected", "业务拒绝"), ("error", "错误"))


def q(d, key="ttfb"):
    return f"{d['p50']:.1f}/{d['p95']:.1f}/{d['p99']:.1f}"


def rng(reps, cat, key="ttfb", p="p99"):
    vals = [r[cat][key][p] for r in reps if cat in r and r[cat][key][p] is not None]
    if not vals:
        return "—"
    return f"{vals[0]:.1f}" if len(vals) == 1 else f"{min(vals):.1f}~{max(vals):.1f}"


def load(path):
    return json.load(open(path, encoding="utf-8"))


def main():
    if len(sys.argv) != 3:
        print(__doc__)
        sys.exit(2)
    b, a = load(sys.argv[1]), load(sys.argv[2])

    print("=== 开环定速：全局合并分位（ttfb，ms）P50/P95/P99，每行一轮 ===")
    print(f"基线 {b['jar']}  {b.get('timestamp', '')}")
    print(f"修复 {a['jar']}  {a.get('timestamp', '')}")
    print(f"{b.get('procs')} 进程 × {b.get('lanes')} lane，每轮 {b.get('seconds')}s\n")

    for rate in b["open"]:
        br, ar = b["open"][rate], a["open"].get(rate, [])
        print(f"--- {rate}/s（实发 {br[0]['qps']:.1f}/s）")
        for cat, label in CATS:
            bn = sum(r["cats"].get(cat, 0) for r in br)
            an = sum(r["cats"].get(cat, 0) for r in ar)
            if not bn and not an:
                continue
            print(f"  {label}")
            for name, reps in (("基线", br), ("修复", ar)):
                for i, r in enumerate(reps, 1):
                    if cat in r:
                        print(f"    {name} 轮{i} n={r[cat]['n']:>6} "
                              f"ttfb {q(r[cat]['ttfb'])}  cdly {q(r[cat]['client_delay'])}")
                if reps:
                    print(f"    {name} 范围 ttfb99 {rng(reps, cat)}  "
                          f"cdly99 {rng(reps, cat, 'client_delay')}")

    print("\n=== 分类占比与完成率（每档第 1 轮）===")
    for rate in b["open"]:
        for name, reps in (("基线", b["open"][rate]), ("修复", a["open"].get(rate, []))):
            if not reps:
                continue
            r = reps[0]
            n = sum(r["cats"].values())
            parts = "  ".join(f"{k}={100.0 * v / n:.1f}%" for k, v in sorted(r["cats"].items()))
            print(f"{rate:>5} {name} 完成 {r['qps']:>7.1f}/s（目标 {r['target_rate']}）  {parts}")

    print("\n=== 客户端/网络地板（null_server 同速率，零服务端）===")
    for rate in b.get("null_control", {}):
        nb = b["null_control"][rate]
        na = a.get("null_control", {}).get(rate)
        sb = nb.get("success")
        line = (f"{rate:>5}/s 基线 完成 {nb['qps']:.1f}  "
                + (f"ttfb {q(sb['ttfb'])}  cdly {q(sb['client_delay'])}" if sb else "—"))
        if na and na.get("success"):
            s = na["success"]
            line += f" | 修复 完成 {na['qps']:.1f}  ttfb {q(s['ttfb'])}  cdly {q(s['client_delay'])}"
        print(line)

    print("\n=== 一致性校验（每轮压测后）===")
    for name, rep in (("基线", b), ("修复", a)):
        for rate, reps in rep["open"].items():
            for i, r in enumerate(reps, 1):
                c = r.get("consistency")
                if not c:
                    continue
                bad = {k: c[k] for k in ("dup_pairs", "neg_buckets", "bad_bucket_orders",
                                         "local_msg_not_sent") if c.get(k)}
                if not c.get("stock_ok", True):
                    bad["stock"] = f"{c['redis_stock']}/{c['db_stock']}!={c['expected_stock']}"
                print(f"{name} {rate:>5}/s 轮{i}: 订单 {c['orders']:>6} 用户 {c['distinct_users']:>6} "
                      f"库存 {c['redis_stock']}/{c['db_stock']} "
                      f"消息 {c['msg_by_status']} MQready {c['mq_ready']} 异常={bad or '无'}")


if __name__ == "__main__":
    main()
