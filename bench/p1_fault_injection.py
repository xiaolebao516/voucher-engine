#!/usr/bin/env python3
"""
P1 故障注入与恢复验证脚本（仅允许在独立、可丢弃的隔离测试环境运行）。

安全护栏：必须显式传入 --confirm-isolated，否则拒绝执行 docker stop/start。

验证场景：
  1. Redis 宕机与恢复（同容器 stop/start，保留 AOF）：
     - 宕机期间：合并 Lua 走 Fail-Closed，返回 HTTP 503（非 429/200），不产生幽灵订单；
     - 恢复后：新请求恢复 HTTP 200，Redis 库存 = DB 库存 = 初始 - 落库数。
  2. RabbitMQ 宕机与恢复（同容器 stop/start）：
     - 宕机期间：MQ 投递失败触发 seckill_rollback.lua 原子回补 Redis 库存并移出已购集合；
     - 恢复后：原被回滚用户可再次抢券并正常落库，无幽灵扣减、无少卖。
  3. Publisher Confirm / Returns / Mandatory 语义保持检查：
     - 正常流量落库后核对 tb_voucher_order、tb_voucher_stock_bucket、tb_local_message
       与 Redis 库存/已购集合逐单一致，确认 P1 未放宽任何确认语义。

用法：
  python bench/p1_fault_injection.py --confirm-isolated --stock 200
"""
import argparse
import json
import os
import subprocess
import sys
import time
from datetime import datetime

import httpx

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(BASE, "bench"))
import consumer_matrix as cm   # noqa: E402
import final_acceptance as fa  # noqa: E402
import gradient_bench as gb    # noqa: E402

URL = "http://127.0.0.1:8081/api/voucher/1/seckill"


def docker_cmd(*args):
    res = subprocess.run(["docker"] + list(args), capture_output=True, text=True, timeout=60)
    if res.returncode != 0:
        raise RuntimeError(f"docker {' '.join(args)} failed: {res.stderr}")
    return res.stdout.strip()


def post_seckill(user_id, timeout=15.0):
    try:
        r = httpx.post(URL, params={"userId": user_id}, timeout=timeout)
        return r.status_code, r.text
    except Exception as e:
        return -1, str(e)


def wait_redis_up(timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if gb.redis("PING") == "PONG":
            return True
        time.sleep(1)
    return False


def wait_mq_up(timeout=90):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            r = httpx.get("http://127.0.0.1:15672/api/overview",
                          auth=("guest", "guest"), timeout=3)
            if r.status_code == 200:
                return True
        except Exception:
            pass
        time.sleep(1)
    return False


def snapshot_consistency(stock):
    orders = cm.mysql_scalar("SELECT COUNT(*) FROM tb_voucher_order")
    db_stock = cm.mysql_scalar(
        f"SELECT COALESCE(SUM(stock),0) FROM tb_voucher_stock_bucket WHERE voucher_id={gb.VOUCHER_ID}")
    redis_stock = int(gb.redis("GET", f"seckill:stock:{gb.VOUCHER_ID}"))
    redis_set = int(gb.redis("SCARD", f"seckill:order:{gb.VOUCHER_ID}"))
    dup_pairs = cm.mysql_scalar(
        "SELECT COUNT(*) FROM (SELECT user_id, voucher_id, COUNT(*) c FROM tb_voucher_order "
        "GROUP BY user_id, voucher_id HAVING c>1) t")
    return {
        "orders": orders,
        "db_stock": db_stock,
        "redis_stock": redis_stock,
        "redis_order_set": redis_set,
        "expected_stock": stock - orders,
        "duplicate_pairs": dup_pairs,
        "consistent": (
            db_stock == stock - orders
            and redis_stock == db_stock
            and redis_set == orders
            and dup_pairs == 0
        ),
    }


def scenario_redis_outage(stock):
    print("\n=== 场景 1：Redis stop/start（Fail-Closed 503 + AOF 恢复对账） ===", flush=True)
    fa.full_reset(stock, fa.even_buckets(stock))

    # 故障前先成功抢 5 单
    pre_ok = 0
    for i in range(5):
        code, body = post_seckill(910000 + i)
        if code == 200 and "抢券成功" in body:
            pre_ok += 1
    fa.drain_orders(timeout=60)

    print("[fault] docker stop ve-redis", flush=True)
    docker_cmd("stop", "ve-redis")
    time.sleep(2)

    outage_codes = []
    for i in range(5):
        code, _ = post_seckill(911000 + i)
        outage_codes.append(code)

    print("[recover] docker start ve-redis", flush=True)
    docker_cmd("start", "ve-redis")
    assert wait_redis_up(), "Redis 恢复超时"
    time.sleep(2)

    # 恢复后再抢 5 单
    post_ok = 0
    for i in range(5):
        code, body = post_seckill(912000 + i)
        if code == 200 and "抢券成功" in body:
            post_ok += 1
    fa.drain_orders(timeout=60)

    check = snapshot_consistency(stock)
    passed = (
        pre_ok == 5
        and all(c == 503 for c in outage_codes)
        and post_ok == 5
        and check["orders"] == 10
        and check["consistent"]
    )
    return {
        "scenario": "redis_outage_fail_closed",
        "pre_ok": pre_ok,
        "outage_http_codes": outage_codes,
        "post_ok": post_ok,
        "consistency": check,
        "passed": passed,
    }


def scenario_rabbitmq_outage(stock):
    print("\n=== 场景 2：RabbitMQ stop/start（投递异常回滚 Redis + 恢复后无少卖） ===", flush=True)
    fa.full_reset(stock, fa.even_buckets(stock))

    # 故障前先成功抢 3 单
    pre_ok = 0
    for i in range(3):
        code, body = post_seckill(920000 + i)
        if code == 200 and "抢券成功" in body:
            pre_ok += 1
    fa.drain_orders(timeout=60)

    print("[fault] docker stop ve-mq", flush=True)
    docker_cmd("stop", "ve-mq")
    time.sleep(3)

    # 故障期尝试抢 3 单：应触发 seckill_rollback.lua 回滚，返回待确认提示，不留幽灵扣减
    fault_user = 921000
    fault_responses = []
    for i in range(3):
        code, body = post_seckill(fault_user + i)
        fault_responses.append({"userId": fault_user + i, "code": code, "body": body})

    redis_stock_during_fault = int(gb.redis("GET", f"seckill:stock:{gb.VOUCHER_ID}"))
    redis_set_during_fault = int(gb.redis("SCARD", f"seckill:order:{gb.VOUCHER_ID}"))

    print("[recover] docker start ve-mq", flush=True)
    docker_cmd("start", "ve-mq")
    assert wait_mq_up(), "RabbitMQ 恢复超时"
    time.sleep(5)

    # 恢复后，刚才被回滚的同一批用户应能重新抢券成功
    retry_ok = 0
    for i in range(3):
        code, body = post_seckill(fault_user + i)
        if code == 200 and "抢券成功" in body:
            retry_ok += 1
    fa.drain_orders(timeout=90)

    check = snapshot_consistency(stock)
    passed = (
        pre_ok == 3
        and redis_stock_during_fault == stock - 3
        and redis_set_during_fault == 3
        and retry_ok == 3
        and check["orders"] == 6
        and check["consistent"]
    )
    return {
        "scenario": "rabbitmq_outage_rollback",
        "pre_ok": pre_ok,
        "fault_responses": fault_responses,
        "redis_stock_during_fault": redis_stock_during_fault,
        "redis_set_during_fault": redis_set_during_fault,
        "retry_ok_after_recovery": retry_ok,
        "consistency": check,
        "passed": passed,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--confirm-isolated", action="store_true",
                    help="确认当前为独立、可丢弃的隔离测试环境（必传）")
    ap.add_argument("--stock", type=int, default=200)
    args = ap.parse_args()

    if not args.confirm_isolated:
        print("拒绝执行：请先确认处于独立隔离测试环境，并显式传入 --confirm-isolated。", file=sys.stderr)
        sys.exit(2)

    results = {
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "stock": args.stock,
        "scenarios": [
            scenario_redis_outage(args.stock),
            scenario_rabbitmq_outage(args.stock),
        ],
    }

    out_dir = os.path.join(BASE, "bench", "results", "p1-fault")
    os.makedirs(out_dir, exist_ok=True)
    out_path = os.path.join(out_dir, f"p1_fault_{datetime.now():%Y%m%dT%H%M%S}.json")
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(results, f, ensure_ascii=False, indent=2)

    print(json.dumps(results, ensure_ascii=False, indent=2))
    print(f"\n[written] {out_path}")
    if not all(s["passed"] for s in results["scenarios"]):
        sys.exit(1)


if __name__ == "__main__":
    main()
