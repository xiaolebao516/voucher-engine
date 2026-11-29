#!/usr/bin/env python3
"""把 ab_p99.py 的前后两份结果并排打印。只读，不跑压测。"""
import json
import sys


def fmt(d):
    if not d:
        return "—"
    return f"{d.get('p50', 0):.1f}/{d.get('p95', 0):.1f}/{d.get('p99', 0):.1f}"


def main():
    if len(sys.argv) != 3:
        print(__doc__)
        sys.exit(2)
    b = json.load(open(sys.argv[1], encoding="utf-8"))
    a = json.load(open(sys.argv[2], encoding="utf-8"))

    print("=== 开环定速：服务端耗时（srv，客户端排队已剔除）P50/P95/P99 ms ===")
    print(f"{'目标/s':>8}{'实际':>9} | {'基线 成功':>22}{'基线 429':>20}"
          f" | {'修复 成功':>22}{'修复 429':>20}")
    for rate in b["open"]:
        bo, ao = b["open"][rate], a["open"].get(rate, {})
        print(f"{rate:>8}{bo['qps']:>9.0f} | {fmt(bo.get('success')):>22}"
              f"{fmt(bo.get('rate_limited')):>20} | {fmt(ao.get('success')):>22}"
              f"{fmt(ao.get('rate_limited')):>20}")

    print("\n=== 闭环 600（含客户端事件循环排队，仅用于说明 wait/srv 拆分）===")
    for conc in b["closed"]:
        bc, ac = b["closed"][conc], a["closed"].get(conc, {})
        print(f"并发 {conc}: 基线 qps={bc['qps']:.0f} ok total={bc['success']['p50']:.1f}/"
              f"{bc['success']['p95']:.1f}/{bc['success']['p99']:.1f} "
              f"wait99={bc['success']['wait_p99']:.1f} srv99={bc['success']['srv_p99']:.1f}")
        if ac:
            print(f"          修复 qps={ac['qps']:.0f} ok total={ac['success']['p50']:.1f}/"
                  f"{ac['success']['p95']:.1f}/{ac['success']['p99']:.1f} "
                  f"wait99={ac['success']['wait_p99']:.1f} srv99={ac['success']['srv_p99']:.1f}")


if __name__ == "__main__":
    main()
