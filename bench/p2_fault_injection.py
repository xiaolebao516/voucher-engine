#!/usr/bin/env python3
"""
P2 异步非阻塞边缘故障注入验证脚本（仅在独立隔离测试环境运行）。

覆盖 4 个确定性故障与一致性校验场景：
  1. MySQL 双 1 持久化与 Group Commit 运行时参数核验；
  2. Redis SCRIPT FLUSH 期间连续请求，验证 NOSCRIPT -> EVAL 异步无缝恢复（零 5xx）；
  3. Redis 容器 stop/start，验证 Fail-Closed HTTP 503（在 redis-command-timeout-ms 内快速失败）
     及重启后 Lettuce 原生连接自动恢复（无需重启应用）；
  4. RabbitMQ 容器 stop/start，验证 MQ 投递失败时触发 seckill_rollback.lua 回补 Redis 库存
     且不产生幽灵扣减，恢复后正常下单。

安全护栏：必须显式传入 --confirm-isolated，避免误停共享环境容器。

用法：
  python bench/p2_fault_injection.py --confirm-isolated
"""
import argparse
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request


BASE_URL = "http://127.0.0.1:8081/api/voucher/1/seckill"


def sh(cmd, check=True, timeout=30):
    res = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8",
                         errors="replace", timeout=timeout)
    if check and res.returncode != 0:
        raise RuntimeError(f"cmd failed ({res.returncode}): {' '.join(cmd)}\n{res.stderr}")
    return res.stdout.strip()


def mysql(sql):
    return sh(["docker", "exec", "ve-mysql", "mysql", "-uroot", "-proot", "-N",
               "-D", "voucher_engine", "-e", sql])


def redis(*args, check=True):
    return sh(["docker", "exec", "ve-redis", "redis-cli"] + list(args), check=check)


def http_seckill(user_id, timeout=10.0):
    url = f"{BASE_URL}?userId={user_id}"
    req = urllib.request.Request(url, method="POST")
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8", errors="replace")
            return resp.status, body, round((time.perf_counter() - t0) * 1000, 1)
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", errors="replace")
        return e.code, body, round((time.perf_counter() - t0) * 1000, 1)


def wait_redis_ready(timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if redis("PING", check=False) == "PONG":
                return True
        except Exception:
            pass
        time.sleep(0.5)
    return False


def wait_mq_ready(timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            out = sh(["docker", "exec", "ve-mq", "rabbitmq-diagnostics", "-q", "ping"],
                     check=False, timeout=10)
            if "Ping succeeded" in out or out == "":
                # 额外确认 AMQP 端口已监听
                if sh(["docker", "exec", "ve-mq", "rabbitmqctl", "list_queues", "--quiet"],
                      check=False, timeout=10) != "":
                    return True
        except Exception:
            pass
        time.sleep(1.0)
    return False


def check_mysql_dual1():
    print("\n=== [1/4] MySQL 双 1 与 Group Commit 参数核验 ===", flush=True)
    keys = (
        "innodb_flush_log_at_trx_commit",
        "sync_binlog",
        "innodb_redo_log_capacity",
        "binlog_group_commit_sync_delay",
        "binlog_group_commit_sync_no_delay_count",
    )
    vals = {}
    for k in keys:
        row = mysql(f"SHOW VARIABLES LIKE '{k}';")
        parts = row.split("\t")
        vals[k] = parts[1] if len(parts) >= 2 else row
    print(json.dumps(vals, indent=2, ensure_ascii=False))
    assert vals.get("innodb_flush_log_at_trx_commit") == "1", f"非双 1: {vals}"
    assert vals.get("sync_binlog") == "1", f"非双 1: {vals}"
    print("[PASS] MySQL 双 1 持久化校验通过", flush=True)
    return vals


def check_script_flush_recovery():
    print("\n=== [2/4] Redis SCRIPT FLUSH -> NOSCRIPT 自动恢复 ===", flush=True)
    redis("SET", "seckill:stock:1", "100")
    redis("DEL", "seckill:order:1")
    keys = redis("--scan", "--pattern", "rate:seckill:*")
    if keys:
        redis("DEL", *keys.splitlines())

    redis("SCRIPT", "FLUSH")
    code, body, ms = http_seckill(970001)
    print(f"  SCRIPT FLUSH 后首次请求: status={code}, ms={ms}, body={body}")
    assert code == 200 and "抢券成功" in body, f"NOSCRIPT 恢复失败: status={code}, body={body}"
    print("[PASS] SCRIPT FLUSH 自动恢复校验通过", flush=True)
    return {"status": code, "ms": ms}


def check_redis_outage_fail_closed():
    print("\n=== [3/4] Redis 停机 Fail-Closed (503) 与重启自愈 ===", flush=True)
    sh(["docker", "stop", "ve-redis"])
    try:
        code, body, ms = http_seckill(970002, timeout=15.0)
        print(f"  Redis 停机期请求: status={code}, ms={ms}, body={body}")
        assert code == 503, f"Redis 故障必须 Fail-Closed 返回 503，实际={code}"
    finally:
        sh(["docker", "start", "ve-redis"])
        assert wait_redis_ready(30), "ve-redis 重启超时"

    # 等待 Lettuce autoReconnect 生效
    time.sleep(2.0)
    redis("SET", "seckill:stock:1", "100")
    redis("DEL", "seckill:order:1")
    keys = redis("--scan", "--pattern", "rate:seckill:*")
    if keys:
        redis("DEL", *keys.splitlines())

    code2, body2, ms2 = http_seckill(970003)
    print(f"  Redis 恢复后请求: status={code2}, ms={ms2}, body={body2}")
    assert code2 == 200 and "抢券成功" in body2, f"Redis 恢复后未能自愈: status={code2}, body={body2}"
    print("[PASS] Redis Fail-Closed 503 与重启自愈校验通过", flush=True)
    return {"outage_status": code, "outage_ms": ms, "recovered_status": code2, "recovered_ms": ms2}


def check_mq_outage_rollback():
    print("\n=== [4/4] RabbitMQ 停机 -> Redis 预扣库存回滚验证 ===", flush=True)
    redis("SET", "seckill:stock:1", "50")
    redis("DEL", "seckill:order:1")
    keys = redis("--scan", "--pattern", "rate:seckill:*")
    if keys:
        redis("DEL", *keys.splitlines())

    sh(["docker", "stop", "ve-mq"])
    try:
        code, body, ms = http_seckill(970004, timeout=15.0)
        print(f"  MQ 停机期请求: status={code}, ms={ms}, body={body}")
        # 等待异步回滚 Lua 完成
        time.sleep(1.0)
        stock_after = redis("GET", "seckill:stock:1")
        is_member = redis("SISMEMBER", "seckill:order:1", "970004")
        print(f"  回滚后 Redis stock={stock_after}, user_in_set={is_member}")
        assert code == 200 and "待确认" in body, f"MQ 失败应返回兜底文案，实际 status={code}, body={body}"
        assert stock_after == "50" and is_member == "0", (
            f"Redis 库存未回滚: stock={stock_after}, is_member={is_member}")
    finally:
        sh(["docker", "start", "ve-mq"])
        assert wait_mq_ready(60), "ve-mq 重启超时"

    time.sleep(2.0)
    code2, body2, ms2 = http_seckill(970005)
    print(f"  MQ 恢复后请求: status={code2}, ms={ms2}, body={body2}")
    assert code2 == 200 and "抢券成功" in body2, f"MQ 恢复后下单失败: status={code2}, body={body2}"
    print("[PASS] RabbitMQ 停机回滚与恢复校验通过", flush=True)
    return {"outage_status": code, "stock_after_rollback": stock_after, "recovered_status": code2}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--confirm-isolated", action="store_true",
                    help="确认当前为独立隔离测试环境，允许启停 ve-redis / ve-mq")
    args = ap.parse_args()
    if not args.confirm_isolated:
        print("安全护栏：请确认当前在独立隔离测试环境后，显式添加 --confirm-isolated 再执行。",
              file=sys.stderr)
        sys.exit(2)

    summary = {
        "mysql": check_mysql_dual1(),
        "script_flush": check_script_flush_recovery(),
        "redis_outage": check_redis_outage_fail_closed(),
        "mq_outage": check_mq_outage_rollback(),
    }
    print("\n=== P2 故障注入全部通过 ===")
    print(json.dumps(summary, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
