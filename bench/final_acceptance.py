#!/usr/bin/env python3
"""
最终配置验收压测：16 桶 / 8 消费者 / Hikari 10 / 全局限流 200 容量 180 速率。

与应用内 application.yml 的最终定稿保持一致：脚本**不覆盖任何参数**，
启动命令只有 `java -jar`，因此测到的就是提交到仓库的默认配置。

## 为什么用固定时长（--duration）而不是固定请求数

限流阈值是「每秒」语义。固定请求数在高并发下窗口只有几百毫秒，
测到的既不是稳态 429 比例，也看不出 MQ 积压是否随时间增长。
本脚本每档至少 60 秒，逐秒采样队列深度，用后半段斜率判断积压趋势。

## 场景

  unique       每请求新用户，桶分布均匀（对照基线）
  random       随机 userId，模拟真实流量
  hot-bucket   所有用户首选同一个桶，且该桶库存占大头 —— 纯桶行热点，零换桶
  fallback     所有用户首选同一个桶，但该桶库存极少 —— 售罄后逐桶回退，量换桶开销

## 统计口径

  HTTP 成功受理 QPS = (success_200 + biz_rejected_200) / 注入时长
  业务成功 QPS     = success_200 / 注入时长
  429 比例         = rate_limited_429 / 总请求
  成功请求 P99     = 只对 success_200 样本取分位（load.js 的 by_cat）
  实际落库 TPS     = 落库订单 / (注入时长 + 排空时长)

用法：
  python bench/final_acceptance.py --out-dir bench/results/final-acceptance
"""
import argparse
import json
import os
import statistics
import subprocess
import sys
import threading
import time
from datetime import datetime

sys.path.insert(0, "bench")
import gradient_bench as gb
import consumer_matrix as cm

JAR = "target/voucher-engine-1.0.0.jar"
BUCKETS = 16
PORT = 8081


def start_app_final(log_path):
    """按最终配置启动：不传任何 --key=value 覆盖，验证 application.yml 定稿。"""
    cm.kill_app()
    time.sleep(2)
    log = open(log_path, "w", encoding="utf-8")
    subprocess.Popen(
        ["java", "-jar", JAR],
        stdout=log, stderr=subprocess.STDOUT,
        creationflags=subprocess.CREATE_NEW_PROCESS_GROUP)
    for _ in range(120):
        if cm._port_alive():
            time.sleep(3)
            return True
        time.sleep(1)
    raise RuntimeError(f"应用启动超时，见 {log_path}")


def full_reset(stock, bucket_stocks):
    """清队列 → 等排空 → truncate → 重铺库存桶。

    bucket_stocks 给出每个桶的初始库存，长度必须等于 BUCKETS。
    分桶「模式」只在应用停止时设定一次（见 main），这里只重置数值，
    不改变 stock_bucket_count，不构成在线切换库存模式。
    """
    gb.reset_state(stock)
    for q in ("order.delay.queue", "order.retry.5s.queue", "order.retry.30s.queue"):
        subprocess.run(["docker", "exec", "ve-mq", "rabbitmqctl", "purge_queue", q],
                       capture_output=True, timeout=30)
    gb.wait_mq_drained(timeout=120)
    gb.mysql("TRUNCATE TABLE tb_voucher_order; TRUNCATE TABLE tb_mq_consume_log;"
             "TRUNCATE TABLE tb_local_message;")
    rows = ",".join(f"({gb.VOUCHER_ID},{i},{bucket_stocks[i]})" for i in range(BUCKETS))
    gb.mysql(
        f"START TRANSACTION;"
        f"DELETE FROM tb_voucher_stock_bucket WHERE voucher_id={gb.VOUCHER_ID};"
        f"UPDATE tb_voucher SET stock_bucket_count={BUCKETS}, stock=0, status=1,"
        f" begin_time='2020-01-01 00:00:00', end_time='2099-12-31 23:59:59'"
        f" WHERE id={gb.VOUCHER_ID};"
        f"INSERT INTO tb_voucher_stock_bucket(voucher_id,bucket_id,stock) VALUES {rows};"
        f"COMMIT;")
    gb.redis("DEL", f"seckill:stock:{gb.VOUCHER_ID}", f"seckill:order:{gb.VOUCHER_ID}")
    gb.redis("SET", f"seckill:stock:{gb.VOUCHER_ID}", str(stock))
    keys = gb.redis("--scan", "--pattern", "rate:seckill:*")
    if keys:
        gb.redis("DEL", *keys.splitlines())


def even_buckets(stock):
    return [stock // BUCKETS + (1 if i < stock % BUCKETS else 0) for i in range(BUCKETS)]


def skew_buckets(stock, hot_share):
    """桶 0 拿 hot_share 比例，其余均分。"""
    hot = int(stock * hot_share)
    rest = stock - hot
    out = [hot] + [rest // (BUCKETS - 1) + (1 if i < rest % (BUCKETS - 1) else 0)
                   for i in range(BUCKETS - 1)]
    return out


def drain_orders(timeout=600):
    start = time.time()
    last, stable, last_change = -1, 0, start
    deadline = time.time() + timeout
    while time.time() < deadline:
        cnt = cm.mysql_scalar("SELECT COUNT(*) FROM tb_voucher_order")
        if cnt == last:
            stable += 1
            if stable >= 5:
                break
        else:
            stable, last, last_change = 0, cnt, time.time()
        time.sleep(2)
    return max(last_change - start, 0)


def queue_sample():
    """返回 (ready, unacked)。

    注意 RabbitMQ management API 的 `messages` 是 ready + unacked 的总和，
    判断「积压是否增长」必须看 messages_ready：unacked 是消费者手里在处理的，
    高并发下它本来就接近 prefetch × 消费者数，会掩盖真实的 ready 积压。
    """
    import httpx
    d = httpx.get("http://127.0.0.1:15672/api/queues/%2F/order.create.queue",
                  auth=("guest", "guest"), timeout=5).json()
    return d.get("messages_ready", 0), d.get("messages_unacknowledged", 0)


def sample_queue(stop, series):
    while not stop.is_set():
        try:
            r, u = queue_sample()
            series.append({"t": round(time.time(), 3), "ready": r, "unacked": u})
        except Exception:
            pass
        time.sleep(1)


def stmt_key_of(text):
    """把一条 digest 模板归到唯一的关键 SQL：取最长匹配前缀。

    必要性：`insert_order` 的前缀 "INSERT INTO `tb_voucher_order`" 也是分桶订单模板的
    前缀，cm.match_stmt 各自取「COUNT 最大的变体」，两次快照可能选到不同变体，
    相减就会出现负的行锁时间（实测 hot-bucket 的 insert_order.lock_ms=-10807）。
    按最长前缀归属后逐模板求和，变体再多也不会串号。
    """
    best = None
    for key, prefix in cm.KEY_STATEMENTS.items():
        if text.startswith(prefix) and (best is None
                                        or len(prefix) > len(cm.KEY_STATEMENTS[best])):
            best = key
    return best


def stmt_totals(snapshot):
    """按关键 SQL 汇总全部变体：{key: {count, sum_ns, lock_ns}}。"""
    out = {}
    for row in snapshot.values():
        key = stmt_key_of(row["text"])
        if key is None:
            continue
        t = out.setdefault(key, {"count": 0, "sum_ns": 0, "lock_ns": 0})
        t["count"] += row["count"]
        t["sum_ns"] += row["sum_ns"]
        t["lock_ns"] += row["lock_ns"]
    return out


def deadlock_count():
    """Innodb 累计死锁数（实例级），调用方需自行做差。"""
    return cm.mysql_scalar(
        "SELECT COUNT FROM information_schema.INNODB_METRICS WHERE NAME='lock_deadlocks'")


def slope_per_sec(series, skip_first_half=True):
    """最小二乘斜率（条/秒）。

    默认只取后一半样本，避开注入初期的 ramp-up。判定「积压是否持续增长」
    必须只喂注入窗口内的样本：把排空期也算进去，斜率会因为队列在下降而恒为负，
    看起来「没有积压」，实际是排空掩盖了注入期的真实趋势。
    """
    if len(series) < 6:
        return None
    tail = series[len(series) // 2:] if skip_first_half else series
    if len(tail) < 2:
        return None
    xs = [p["t"] - tail[0]["t"] for p in tail]
    ys = [p["ready"] for p in tail]
    n = len(xs)
    mx, my = sum(xs) / n, sum(ys) / n
    den = sum((x - mx) ** 2 for x in xs)
    if den == 0:
        return None
    return round(sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / den, 3)


def run_scenario(name, users_mode, seconds, concurrency, stock, bucket_stocks):
    full_reset(stock, bucket_stocks)
    pid = cm.app_pid()

    q0 = queue_sample()
    if q0[0] != 0 or q0[1] != 0:
        print(f"[warn] {name} 起始队列非空 ready={q0[0]} unacked={q0[1]}", flush=True)

    cm.reset_tx_summary()
    base = cm.snapshot()
    mysql_cpu0 = cm.mysql_container_cpu_usec()
    io0 = cm.mysql_container_io()
    # lock_deadlocks 是实例级累计计数，必须记差值，否则报的是「历史上死锁过多少次」，
    # 无法判断本场景有没有新增死锁。
    deadlocks0 = deadlock_count()
    jfr_name, jfr_path = cm.jfr_start(pid, f"final-{name}-{int(time.time()) % 100000}")

    queue_series = []
    stop = threading.Event()
    sampler = threading.Thread(target=sample_queue, args=(stop, queue_series), daemon=True)
    sampler.start()

    print(f"[{name}] 注入 {seconds}s，并发 {concurrency}，用户模式 {users_mode}，库存 {stock}",
          flush=True)
    t0 = time.time()
    out = subprocess.run(
        ["node", "bench/load.js", str(concurrency), str(seconds), "seckill",
         "--duration", f"--users={users_mode}"],
        capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=seconds + 600)
    res = json.loads(out.stdout.strip().splitlines()[-1])
    inject_sec = time.time() - t0
    t_inject_end = time.time()
    orders_at_inject_end = cm.mysql_scalar("SELECT COUNT(*) FROM tb_voucher_order")

    drain_sec = drain_orders()
    drained_orders = cm.mysql_scalar("SELECT COUNT(*) FROM tb_voucher_order") - orders_at_inject_end
    stop.set()
    sampler.join(timeout=5)
    inject_series = [p for p in queue_series if p["t"] <= t_inject_end]
    cm.jfr_stop(pid, jfr_name, jfr_path)
    pool_wait = cm.pool_wait_from_jfr(jfr_path)
    mysql_cpu1 = cm.mysql_container_cpu_usec()
    io1 = cm.mysql_container_io()
    after = cm.snapshot()

    orders = cm.mysql_scalar("SELECT COUNT(*) FROM tb_voucher_order")
    db_stock = cm.mysql_scalar(
        f"SELECT COALESCE(SUM(stock),0) FROM tb_voucher_stock_bucket WHERE voucher_id={gb.VOUCHER_ID}")
    redis_stock = int(gb.redis("GET", f"seckill:stock:{gb.VOUCHER_ID}"))
    dup_pairs = cm.mysql_scalar(
        "SELECT COUNT(*) FROM (SELECT user_id, voucher_id, COUNT(*) c FROM tb_voucher_order "
        "GROUP BY user_id, voucher_id HAVING c>1) t")
    distinct_users = cm.mysql_scalar("SELECT COUNT(DISTINCT user_id) FROM tb_voucher_order")
    bucket_rows = cm.mysql_scalar(
        f"SELECT COUNT(*) FROM tb_voucher_stock_bucket WHERE voucher_id={gb.VOUCHER_ID}")
    negative_buckets = cm.mysql_scalar(
        f"SELECT COUNT(*) FROM tb_voucher_stock_bucket WHERE voucher_id={gb.VOUCHER_ID} AND stock<0")
    invalid_bucket_orders = cm.mysql_scalar(
        "SELECT COUNT(*) FROM tb_voucher_order o LEFT JOIN tb_voucher_stock_bucket b "
        "ON b.voucher_id=o.voucher_id AND b.bucket_id=o.stock_bucket_id "
        "WHERE o.stock_bucket_id IS NULL OR b.bucket_id IS NULL")
    fallback_orders = cm.mysql_scalar(
        f"SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id={gb.VOUCHER_ID} "
        f"AND stock_bucket_id <> MOD(user_id, {BUCKETS})")
    bucket_dist = [
        {"bucket": int(r.split("\t")[0]), "remaining": int(r.split("\t")[1]),
         "orders": int(r.split("\t")[2])}
        for r in gb.mysql(
            f"SELECT b.bucket_id, b.stock, COALESCE(o.cnt,0) FROM "
            f"(SELECT bucket_id, stock FROM tb_voucher_stock_bucket WHERE voucher_id={gb.VOUCHER_ID}) b "
            f"LEFT JOIN (SELECT stock_bucket_id, COUNT(*) cnt FROM tb_voucher_order "
            f"WHERE voucher_id={gb.VOUCHER_ID} GROUP BY stock_bucket_id) o "
            f"ON o.stock_bucket_id=b.bucket_id ORDER BY b.bucket_id").splitlines() if r.strip()]
    deadlocks = deadlock_count() - deadlocks0
    # 只喂注入窗口的样本，排空期队列必然下降，混进去会把「是否持续积压」测成「排空快不快」。
    slope_inject = slope_per_sec(inject_series)

    tx_cnt = after["tx"]["count"] - base["tx"]["count"]
    tx_sum = after["tx"]["sum_ns"] - base["tx"]["sum_ns"]
    tx_avg_ms = round(tx_sum / tx_cnt / 1e9, 3) if tx_cnt else None
    stmt_stats = {}
    sb, sa = stmt_totals(base["stmt"]), stmt_totals(after["stmt"])
    for key in cm.KEY_STATEMENTS:
        b, a = sb.get(key), sa.get(key)
        if b is None and a is None:
            stmt_stats[key] = None
            continue
        cnt = (a["count"] if a else 0) - (b["count"] if b else 0)
        stmt_stats[key] = {
            "count": cnt,
            "avg_ms": round(((a["sum_ns"] if a else 0) - (b["sum_ns"] if b else 0))
                            / cnt / 1e9, 3) if cnt else None,
            "lock_ms": round(((a["lock_ns"] if a else 0) - (b["lock_ns"] if b else 0))
                             / 1e9, 1),
        }

    cats = res["cats"]
    total = res["total"]
    success = cats.get("success", 0)
    biz_rejected = cats.get("biz_rejected", 0)
    limited = cats.get("rate_limited", 0)
    errors = cats.get("error", 0) + cats.get("unavailable", 0)
    accepted = success + biz_rejected
    total_time = inject_sec + drain_sec

    report = {
        "scenario": name,
        "users_mode": users_mode,
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "seconds_requested": seconds,
        "inject_sec": round(inject_sec, 2),
        "drain_sec": round(drain_sec, 2),
        "concurrency": concurrency,
        "buckets": BUCKETS,
        "stock_initial": stock,
        "http": {
            "total": total,
            "success_200": success,
            "biz_rejected_200": biz_rejected,
            "rate_limited_429": limited,
            "error_or_503": errors,
            "success_qps": round(success / inject_sec, 2),
            "accepted_qps": round(accepted / inject_sec, 2),
            "offered_qps": round(total / inject_sec, 2),
            "rate_limited_pct": round(limited / total * 100, 2) if total else None,
        },
        "latency_by_cat": res.get("by_cat"),
        "orders_persisted": orders,
        "persisted_tps": round(orders / total_time, 2) if total_time else None,
        # 纯排空 TPS：只算注入结束后新增的落库量，剔除注入期已落库部分。
        # 用「总落库/排空秒数」会把注入期的订单也算进分子，明显高估（实测 488 vs 真实值）。
        "drained_orders": drained_orders,
        "drain_only_tps": round(drained_orders / drain_sec, 2) if drain_sec else None,
        "mq": {
            "samples": len(queue_series),
            "samples_inject": len(inject_series),
            "ready_max": max((p["ready"] for p in queue_series), default=0),
            "ready_max_inject": max((p["ready"] for p in inject_series), default=0),
            "unacked_max": max((p["unacked"] for p in queue_series), default=0),
            # 均值与斜率只取注入窗口：排空期队列必然下降，混进来会把「积压是否增长」
            # 测成「排空快不快」。
            "ready_mean_first_half_inject": round(statistics.mean(
                [p["ready"] for p in inject_series[:len(inject_series) // 2]]) or 0, 2)
            if inject_series else None,
            "ready_mean_second_half_inject": round(statistics.mean(
                [p["ready"] for p in inject_series[len(inject_series) // 2:]]) or 0, 2)
            if inject_series else None,
            # 注入期后半段斜率：>0 表示积压在持续增长，<=0 表示被消费追上或持平。
            "ready_slope_inject_per_sec": slope_inject,
            "series": queue_series,
        },
        "row_lock": {
            "waits_delta": after["row_lock_waits"] - base["row_lock_waits"],
            "time_ms_delta": round(after["row_lock_time_ms"] - base["row_lock_time_ms"], 1),
        },
        "pool": {
            "size": "application.yml(10)",
            "borrow_n": pool_wait.get("borrow_n"),
            "borrow_ms": pool_wait.get("borrow_ms"),
            "borrow_max_ms": pool_wait.get("borrow_max_ms"),
            "borrow_p50_ms": pool_wait.get("borrow_p50_ms"),
            "error": pool_wait.get("error"),
        },
        "tx": {"count": tx_cnt, "avg_ms": tx_avg_ms,
               "max_ms": round(after["tx"]["max_ns"] / 1e9, 1)},
        "stmt_stats": stmt_stats,
        "mysql_cpu_ms": round((mysql_cpu1 - mysql_cpu0) / 1000, 1)
        if mysql_cpu0 is not None and mysql_cpu1 is not None else None,
        "mysql_io_write_mb": round((io1[1] - io0[1]) / 1048576, 2),
        "mysql_io_write_ops": io1[3] - io0[3],
        # 场景内新增死锁数（累计计数器差值），不是实例历史总量。
        "deadlocks_delta": deadlocks,
        "fallback_orders": fallback_orders,
        "bucket_dist": bucket_dist,
        "check": {
            "db_stock": db_stock,
            "redis_stock": redis_stock,
            "expected_stock": stock - orders,
            "bucket_rows": bucket_rows,
            "negative_buckets": negative_buckets,
            "invalid_bucket_orders": invalid_bucket_orders,
            "duplicate_pairs": dup_pairs,
            "distinct_users": distinct_users,
            "http_success": success,
            "no_oversell": db_stock >= 0 and redis_stock >= 0
                           and db_stock == stock - orders,
            "redis_db_consistent": redis_stock == db_stock,
            "no_duplicate_orders": dup_pairs == 0 and distinct_users == orders,
            "no_lost_orders": success == orders,
            "bucket_integrity": bucket_rows == BUCKETS and negative_buckets == 0
                                and invalid_bucket_orders == 0,
            "no_http_error": errors == 0,
            "no_deadlock": deadlocks == 0,
            # 注入期后半段 ready 不再上升即视为「未持续增长」。限流速率与排空能力
            # 匹配时该值应接近 0 或为负；持续为正说明放行速率超过消费能力。
            "backlog_not_growing": (slope_inject is None) or slope_inject <= 0,
        },
        "backlog_slope_inject_per_sec": slope_inject,
    }
    return report


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-dir", default="bench/results/final-acceptance")
    ap.add_argument("--stock", type=int, default=20000)
    ap.add_argument("--concurrency", type=int, default=600)
    ap.add_argument("--main-seconds", type=int, default=70)
    ap.add_argument("--scenarios", default="unique,random,hot-bucket,fallback")
    args = ap.parse_args()
    os.makedirs(args.out_dir, exist_ok=True)
    os.makedirs("bench/logs", exist_ok=True)

    scenarios = [s.strip() for s in args.scenarios.split(",") if s.strip()]

    # ---- 1. 离线初始化分桶模式（应用停止状态下设定，禁止在线切换） ----
    print("[init] 停止应用并离线初始化 16 桶", flush=True)
    cm.kill_app()
    full_reset(args.stock, even_buckets(args.stock))
    # 应用日志单轮就有 10MB+，写到 bench/logs（已被 bench/.gitignore 忽略），
    # 不放进结果目录，避免原始数据里混入无关的大文件。
    started = start_app_final(os.path.join("bench/logs", "final-acceptance-app.log"))
    print(f"[init] 应用已按 application.yml 最终配置启动: {started}", flush=True)

    # ---- 2. JIT 预热（结果丢弃，随后重置数据，桶模式不变） ----
    print("[warmup] JIT 预热 300 请求 × 3 轮", flush=True)
    for i in range(3):
        subprocess.run(["node", "bench/load.js", "200", "300", "seckill"],
                       capture_output=True, timeout=600)
        drain_orders(timeout=300)
        print(f"[warmup] 第 {i + 1}/3 轮完成", flush=True)

    reports = []
    for name in scenarios:
        if name == "unique":
            stocks, users, secs = even_buckets(args.stock), "unique", args.main_seconds
        elif name == "random":
            stocks, users, secs = even_buckets(args.stock), "random", args.main_seconds
        elif name == "hot-bucket":
            # 80% 库存集中在桶 0，所有用户首选桶 0：纯热点行，零换桶。
            # 与主场景同样跑满 60s 以上，否则测的是 ramp-up 而非稳态热点。
            stocks, users, secs = skew_buckets(args.stock, 0.8), "same-bucket", args.main_seconds
        elif name == "fallback":
            # 桶 0 库存 0，所有用户首选桶 0：每个请求都必须整笔回滚后换桶，
            # 这是换桶开销的最坏情形（每单多一次事务），且不会提前耗尽库存。
            stocks, users, secs = skew_buckets(args.stock, 0.0), "same-bucket", args.main_seconds
        else:
            raise ValueError(f"未知场景 {name}")

        print(f"\n=== 场景 {name} ===", flush=True)
        rep = run_scenario(name, users, secs, args.concurrency, args.stock, stocks)
        reports.append(rep)
        # 队列时间线很长（逐秒采样），控制台只打汇总，完整序列单独落文件。
        console = dict(rep)
        console["mq"] = {k: v for k, v in rep["mq"].items() if k != "series"}
        print(json.dumps(console, ensure_ascii=False, indent=2), flush=True)
        with open(os.path.join(args.out_dir, f"mq-series-{name}.json"), "w",
                  encoding="utf-8") as f:
            json.dump(rep["mq"]["series"], f)

    ts = datetime.now().strftime("%Y%m%dT%H%M%S")
    out = os.path.join(args.out_dir, f"final_acceptance_{ts}.json")
    # 报告文件里去掉逐秒队列序列（已单独存 mq-series-*.json），否则单文件几十 MB。
    slim = []
    for r in reports:
        r2 = dict(r)
        r2["mq"] = {k: v for k, v in r["mq"].items() if k != "series"}
        slim.append(r2)
    with open(out, "w", encoding="utf-8") as f:
        json.dump({"config": {"buckets": BUCKETS, "consumers": 8, "pool": 10,
                              "global_capacity": 200, "global_rate": 180},
                   "stock": args.stock, "concurrency": args.concurrency,
                   "reports": slim}, f, ensure_ascii=False, indent=2)
    print(f"\n[written] {out}")

    print(f"\n{'场景':<12}{'注入s':>7}{'排空s':>7}{'成功QPS':>9}{'受理QPS':>9}"
          f"{'429%':>7}{'成功P99':>9}{'落库TPS':>9}{'MQ峰值':>8}{'积压斜率':>10}"
          f"{'行锁等待':>9}{'池等待ms':>9}{'一致性':>8}")
    for r in reports:
        ok = all(r["check"][k] for k in
                 ("no_oversell", "redis_db_consistent", "no_duplicate_orders",
                  "no_lost_orders", "bucket_integrity", "no_http_error", "no_deadlock"))
        p99 = (r["latency_by_cat"] or {}).get("success", {}).get("p99")
        print(f"{r['scenario']:<12}{r['inject_sec']:>7.1f}{r['drain_sec']:>7.1f}"
              f"{r['http']['success_qps']:>9.1f}{r['http']['accepted_qps']:>9.1f}"
              f"{r['http']['rate_limited_pct'] or 0:>7.1f}{str(p99):>9}"
              f"{r['persisted_tps'] or 0:>9.1f}{r['mq']['ready_max']:>8}"
              f"{str(r['mq']['ready_slope_inject_per_sec']):>10}"
              f"{r['row_lock']['waits_delta']:>9}{r['pool']['borrow_ms'] or 0:>9.0f}"
              f"{'通过' if ok else '失败':>8}")
    bad = [r for r in reports if not all(
        r["check"][k] for k in ("no_oversell", "redis_db_consistent", "no_duplicate_orders",
                                "no_lost_orders", "bucket_integrity", "no_http_error",
                                "no_deadlock"))]
    print(f"\n一致性：{'全部通过' if not bad else f'{len(bad)} 个场景未通过'}")
    for r in bad:
        print("  FAIL", r["scenario"], r["check"])


if __name__ == "__main__":
    main()
