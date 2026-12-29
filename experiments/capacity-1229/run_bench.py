#!/usr/bin/env python3
"""
Isolated Double-1 Three-Metric Capacity & Reconciliation Harness for Voucher Engine (VOUCHER-CAPACITY-1229).

Measures three strictly separated metrics under full durability (MySQL double-1/RR, Redis AOF everysec/noeviction,
RabbitMQ durable queues + correlated confirms + mandatory returns + manual ACK after DB commit):
  1. http-burst : 15s open-loop HTTP admission ceiling (with real Redis/MQ/DB running + post-run full reconciliation)
  2. sustained  : 30s open-loop sustained end-to-end DB persistence ceiling (no runaway backlog + catchup <= 2.0s)
  3. pure-drain : 0 HTTP ingress pure MQ backlog drain TPS on a JIT-warmed JVM (full drain & steady 10%-90% slope)
"""

import argparse
import hashlib
import json
import math
import os
import pathlib
import subprocess
import sys
import threading
import time
import urllib.request
import base64

AUX_QUEUES = [
    "order.retry.5s.queue",
    "order.retry.30s.queue",
    "order.dlq.queue",
    "order.delay.queue",
    "order.timeout.dlq",
]


def order_queue_names(shards):
    count = max(1, int(shards))
    return ["order.create.queue"] + [f"order.create.queue.{i}" for i in range(1, count)]


def all_tracked_queues(shards):
    return order_queue_names(shards) + AUX_QUEUES


def _is_nonneg_int(v):
    return isinstance(v, int) and not isinstance(v, bool) and v >= 0


def parse_mq_queues_payload(raw_body, tracked_queues):
    """Fail-closed RabbitMQ Management /api/queues/%2f parser:
    missing/non-int/negative ready or unacked fields or non-bool durable mark valid=False (never default to 0).
    """
    if not raw_body:
        return {}
    try:
        data = json.loads(raw_body)
    except Exception:
        return {}
    if not isinstance(data, list):
        return {}
    tracked_set = set(tracked_queues)
    res = {}
    for q in data:
        if not isinstance(q, dict):
            continue
        name = q.get("name")
        if name not in tracked_set:
            continue
        raw_ready = q.get("messages_ready")
        raw_unacked = q.get("messages_unacknowledged")
        raw_durable = q.get("durable")
        valid = _is_nonneg_int(raw_ready) and _is_nonneg_int(raw_unacked) and isinstance(raw_durable, bool)
        res[name] = {
            "ready": raw_ready if _is_nonneg_int(raw_ready) else -1,
            "unacked": raw_unacked if _is_nonneg_int(raw_unacked) else -1,
            "durable": raw_durable if isinstance(raw_durable, bool) else False,
            "valid": valid,
        }
    return res


def all_tracked_queues_clean(qs, tracked_queues):
    if len(qs) != len(tracked_queues):
        return False
    for q in tracked_queues:
        info = qs.get(q)
        if not info or info.get("valid") is not True or info.get("durable") is not True:
            return False
        if info.get("ready") != 0 or info.get("unacked") != 0:
            return False
    return True


def sum_order_queues(qs, oqs):
    if not oqs:
        return -1, -1
    total_r = 0
    total_u = 0
    for q in oqs:
        info = qs.get(q)
        if info is None or info.get("valid") is not True:
            return -1, -1
        total_r += info["ready"]
        total_u += info["unacked"]
    return total_r, total_u

ANCHOR = "ve1229-bench-anchor"
C_MYSQL = "ve1229-bench-mysql"
C_REDIS = "ve1229-bench-redis"
C_MQ = "ve1229-bench-mq"
C_APP = "ve1229-bench-app"
V_MYSQL = "ve1229-bench-mysql-vol"
V_REDIS = "ve1229-bench-redis-vol"
V_MQ = "ve1229-bench-mq-vol"


def sh(cmd, check=True, capture=True):
    r = subprocess.run(cmd, shell=isinstance(cmd, str), text=True,
                       stdout=subprocess.PIPE if capture else None,
                       stderr=subprocess.PIPE if capture else None)
    if check and r.returncode != 0:
        raise RuntimeError(f"cmd failed ({r.returncode}): {cmd}\nstdout={r.stdout}\nstderr={r.stderr}")
    return r


def docker_exec(container, cmd, check=True):
    return sh(["docker", "exec", container] + cmd, check=check)


def mysql_query(sql, check=True):
    r = docker_exec(C_MYSQL, ["mysql", "-h127.0.0.1", "-P3307", "-uroot", "-proot",
                              "-N", "-B", "-e", sql, "voucher_engine"], check=check)
    return r.stdout.strip()


def mysql_status_map():
    out = mysql_query(
        "SHOW GLOBAL STATUS WHERE Variable_name IN ("
        "'Handler_commit','Innodb_os_log_fsyncs','Innodb_row_lock_waits',"
        "'Innodb_row_lock_time','Threads_running','Com_insert','Com_update','Com_select')"
    )
    res = {}
    for line in out.splitlines():
        parts = line.split("\t")
        if len(parts) == 2:
            res[parts[0]] = int(parts[1])
    return res


def redis_cli(*args):
    return docker_exec(C_REDIS, ["redis-cli", "-h", "127.0.0.1", "-p", "6379", *args]).stdout.strip()


def mq_queues_snapshot(tracked_queues, return_raw=False):
    out = docker_exec(
        C_MQ,
        ["sh", "-c", "wget -q -O- http://guest:guest@127.0.0.1:15672/api/queues/%2f"],
        check=False,
    ).stdout
    parsed = parse_mq_queues_payload(out, tracked_queues)
    if return_raw:
        return parsed, out
    return parsed


def container_stats():
    out = sh(["docker", "stats", "--no-stream", "--format",
              "{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}"], check=False).stdout
    res = {}
    for line in out.splitlines():
        parts = line.split("\t")
        if len(parts) == 3 and parts[0].startswith("ve1229-bench-"):
            res[parts[0]] = {"cpu": parts[1], "mem": parts[2]}
    return res


def resolve_git_sha(wt):
    r = sh(["git", "-C", wt, "rev-parse", "HEAD"], check=False)
    if r.returncode == 0 and r.stdout.strip():
        return r.stdout.strip()
    # Handle Windows worktree .git pointer when running inside WSL
    dotgit = pathlib.Path(wt) / ".git"
    if dotgit.is_file():
        txt = dotgit.read_text(encoding="utf-8").strip()
        if txt.startswith("gitdir:"):
            gd = txt.split("gitdir:", 1)[1].strip()
            if len(gd) >= 2 and gd[1] == ":":
                gd = "/mnt/" + gd[0].lower() + gd[2:].replace("\\", "/")
            head = (pathlib.Path(gd) / "HEAD").read_text(encoding="utf-8").strip()
            if head.startswith("ref:"):
                ref = head.split("ref:", 1)[1].strip()
                common = pathlib.Path(gd).parent.parent
                ref_file = common / ref
                if ref_file.is_file():
                    return ref_file.read_text(encoding="utf-8").strip()
            return head
    return "unknown"


def cleanup_stack():
    for c in (C_APP, C_MYSQL, C_REDIS, C_MQ, ANCHOR):
        sh(["docker", "rm", "-f", c], check=False)
    for v in (V_MYSQL, V_REDIS, V_MQ):
        sh(["docker", "volume", "rm", "-f", v], check=False)


def start_stack(args, use_drain_launcher=False):
    cleanup_stack()
    wt = args.worktree
    sh(["docker", "run", "-d", "--name", ANCHOR, "alpine:3.20", "sleep", "infinity"])

    mysql_cmd = [
        "docker", "run", "-d", "--name", C_MYSQL,
        "--network", f"container:{ANCHOR}",
        "--cpuset-cpus", args.mysql_cpus, "--memory", args.mysql_mem,
        "-e", "TZ=Asia/Shanghai",
        "-e", "MYSQL_ROOT_PASSWORD=root",
        "-e", "MYSQL_DATABASE=voucher_engine",
        "-v", f"{V_MYSQL}:/var/lib/mysql",
        "-v", f"{wt}/src/main/resources/init.sql:/docker-entrypoint-initdb.d/01-init.sql:ro",
        "mysql:8.0",
        "--default-time-zone=+08:00",
        "--port=3307", "--bind-address=127.0.0.1", "--server-id=1229",
        "--log-bin=/var/lib/mysql/binlog",
        "--sync-binlog=1",
        "--innodb-flush-log-at-trx-commit=1",
        "--transaction-isolation=REPEATABLE-READ",
        f"--innodb-buffer-pool-size={args.mysql_buffer_pool}",
        f"--max-connections={args.mysql_max_connections}",
        "--character-set-server=utf8mb4",
        "--collation-server=utf8mb4_unicode_ci",
    ]
    if args.mysql_extra:
        mysql_cmd.extend(args.mysql_extra.split())
    sh(mysql_cmd)

    redis_cmd = [
        "docker", "run", "-d", "--name", C_REDIS,
        "--network", f"container:{ANCHOR}",
        "--cpuset-cpus", args.redis_cpus, "--memory", args.redis_mem,
        "-v", f"{V_REDIS}:/data",
        "redis:7-alpine", "redis-server",
        "--bind", "127.0.0.1", "--port", "6379",
        "--appendonly", "yes", "--appendfsync", "everysec",
        "--maxmemory", args.redis_maxmemory,
        "--maxmemory-policy", "noeviction",
        "--dir", "/data",
    ]
    if args.redis_extra:
        redis_cmd.extend(args.redis_extra.split())
    sh(redis_cmd)

    mq_env = [
        "-e", "RABBITMQ_DEFAULT_USER=guest",
        "-e", "RABBITMQ_DEFAULT_PASS=guest",
        "-e", f"RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS={args.mq_erl_args}",
    ]
    sh([
        "docker", "run", "-d", "--name", C_MQ,
        "--network", f"container:{ANCHOR}",
        "--cpuset-cpus", args.mq_cpus, "--memory", args.mq_mem,
        *mq_env,
        "-v", f"{V_MQ}:/var/lib/rabbitmq",
        "rabbitmq:3.13-management-alpine",
    ])

    # Wait for MySQL, Redis, RabbitMQ
    for _ in range(90):
        r = docker_exec(C_MYSQL, ["mysql", "-h127.0.0.1", "-P3307", "-uroot", "-proot", "-e", "SELECT 1", "voucher_engine"], check=False)
        if r.returncode == 0:
            break
        time.sleep(1)
    else:
        raise RuntimeError("MySQL failed to start")

    for _ in range(60):
        r = docker_exec(C_REDIS, ["redis-cli", "-h", "127.0.0.1", "-p", "6379", "ping"], check=False)
        if r.returncode == 0 and "PONG" in r.stdout:
            break
        time.sleep(1)
    else:
        raise RuntimeError("Redis failed to start")

    for _ in range(90):
        r = docker_exec(C_MQ, ["sh", "-c", "rabbitmq-diagnostics -q check_running && wget -q -O- http://guest:guest@127.0.0.1:15672/api/overview >/dev/null"], check=False)
        if r.returncode == 0:
            break
        time.sleep(1)
    else:
        raise RuntimeError("RabbitMQ failed to start")

    # Verify durability gates FAIL-CLOSED
    db_vars = mysql_query(
        "SELECT @@sync_binlog, @@innodb_flush_log_at_trx_commit, @@log_bin, "
        "@@transaction_isolation, @@innodb_buffer_pool_size, @@max_connections"
    ).split("\t")
    assert db_vars[0] == "1" and db_vars[1] == "1" and db_vars[2] == "1" and db_vars[3] == "REPEATABLE-READ", f"DB durability gate failed: {db_vars}"

    aof = redis_cli("CONFIG", "GET", "appendonly").splitlines()[-1]
    afs = redis_cli("CONFIG", "GET", "appendfsync").splitlines()[-1]
    pol = redis_cli("CONFIG", "GET", "maxmemory-policy").splitlines()[-1]
    assert aof == "yes" and afs == "everysec" and pol == "noeviction", f"Redis durability gate failed: {aof}/{afs}/{pol}"

    # Start App (default: ALL online reliability & protection tasks ENABLED; rate-limit capacity parameterized!)
    app_opts = [
        "--server.port=8081",
        f"--seckill.rate-limit.enabled={'true' if args.rate_limit_enabled else 'false'}",
        f"--seckill.rate-limit.user-capacity={args.rate_limit_user_capacity}",
        f"--seckill.rate-limit.user-rate={args.rate_limit_user_rate}",
        f"--seckill.rate-limit.global-capacity={args.rate_limit_global_capacity}",
        f"--seckill.rate-limit.global-rate={args.rate_limit_global_rate}",
        f"--seckill.timeout-scan.enabled={'true' if args.timeout_scan_enabled else 'false'}",
        f"--seckill.reconcile.enabled={'true' if args.reconcile_enabled else 'false'}",
        "--seckill.pending-recovery.enabled=true",
        "--seckill.refund-relay.enabled=true",
        "--seckill.cache-refresh.enabled=true",
        "--logging.level.root=WARN",
        f"--spring.datasource.hikari.maximum-pool-size={args.hikari_max_pool}",
        f"--seckill.order-consumer.concurrency={args.consumer_concurrency}",
        f"--seckill.order-consumer.batch-size={args.consumer_batch_size}",
        f"--seckill.order-consumer.prefetch={args.consumer_prefetch}",
        f"--seckill.order-consumer.receive-timeout-ms={args.consumer_receive_timeout}",
        f"--seckill.mq.order-queue-shards={args.order_queue_shards}",
        f"--seckill.mq-publisher.connections={args.pub_connections}",
        f"--seckill.mq-publisher.channels-per-connection={args.pub_channels}",
        f"--seckill.mq-publisher.callback-threads={args.pub_callbacks}",
    ]
    if args.app_extra:
        app_opts.extend(args.app_extra.split())

    gc_flag = "-XX:+UseZGC" if args.app_gc.upper() == "ZGC" else "-XX:+UseG1GC"
    jvm_opts = [
        f"-Xms{args.app_heap}", f"-Xmx{args.app_heap}",
        gc_flag, "-XX:+AlwaysPreTouch",
        "-Duser.timezone=Asia/Shanghai",
    ]

    if use_drain_launcher:
        java_cmd = [
            "java", *jvm_opts,
            "-cp", "/work/target/classes:/tools:/work/target/test-libs/*",
            "DrainBenchLauncher", *app_opts,
        ]
    else:
        java_cmd = ["java", *jvm_opts, "-jar", "/work/target/voucher-engine-1.0.0.jar", *app_opts]

    sh([
        "docker", "run", "-d", "--name", C_APP,
        "--network", f"container:{ANCHOR}",
        "--cpuset-cpus", args.app_cpus, "--memory", args.app_mem,
        "-e", "TZ=Asia/Shanghai",
        "-v", f"{wt}:/work:ro",
        "-v", "/tmp/ve1229-tools:/tools:ro",
        "eclipse-temurin:17-jre",
        *java_cmd,
    ])

    for _ in range(90):
        r = docker_exec(C_REDIS, ["sh", "-c", "wget -q -O- http://127.0.0.1:8081/api/voucher/1 >/dev/null"], check=False)
        if r.returncode == 0:
            break
        chk = sh(["docker", "inspect", "-f", "{{.State.Running}}", C_APP], check=False).stdout.strip()
        if chk != "true":
            logs = sh(["docker", "logs", "--tail", "60", C_APP], check=False).stdout
            raise RuntimeError(f"App exited prematurely:\n{logs}")
        time.sleep(0.5)
    else:
        logs = sh(["docker", "logs", "--tail", "60", C_APP], check=False).stdout
        raise RuntimeError(f"App failed to become ready:\n{logs}")

    if use_drain_launcher:
        for _ in range(30):
            r = docker_exec(C_REDIS, ["sh", "-c", "wget -q -O- http://127.0.0.1:18082/status"], check=False)
            if r.returncode == 0 and "RUNNING" in r.stdout:
                break
            time.sleep(0.2)

    oqs = order_queue_names(args.order_queue_shards)
    tqs = all_tracked_queues(args.order_queue_shards)
    qs = {}
    for _ in range(30):
        qs = mq_queues_snapshot(tqs)
        if len(qs) == len(tqs) and all(qs[q].get("durable") is True for q in tqs):
            break
        time.sleep(0.5)
    for qname in tqs:
        assert qs.get(qname, {}).get("durable") is True, f"tracked queue missing or not durable: {qname} -> {qs}"

    jar_path = pathlib.Path(wt) / "target" / "voucher-engine-1.0.0.jar"
    jar_sha = hashlib.sha256(jar_path.read_bytes()).hexdigest() if jar_path.is_file() else ""
    git_sha = args.git_sha or resolve_git_sha(wt)

    return {
        "git_sha": git_sha,
        "jar_sha256": jar_sha,
        "mysql": {
            "sync_binlog": int(db_vars[0]),
            "innodb_flush_log_at_trx_commit": int(db_vars[1]),
            "log_bin": int(db_vars[2]),
            "transaction_isolation": db_vars[3],
            "innodb_buffer_pool_size": int(db_vars[4]),
            "max_connections": int(db_vars[5]),
        },
        "redis": {"appendonly": aof, "appendfsync": afs, "maxmemory_policy": pol, "maxmemory": args.redis_maxmemory, "extra": args.redis_extra},
        "rabbitmq": {"order_create_durable": True, "all_tracked_queues_durable": True, "order_queue_shards": args.order_queue_shards, "order_queues": oqs, "tracked_queues": tqs, "erl_args": args.mq_erl_args},
        "resources": {
            "app_cpus": args.app_cpus, "app_mem": args.app_mem, "app_heap": args.app_heap, "app_gc": args.app_gc.upper(),
            "mysql_cpus": args.mysql_cpus, "mysql_mem": args.mysql_mem,
            "mq_cpus": args.mq_cpus, "mq_mem": args.mq_mem,
            "redis_cpus": args.redis_cpus, "redis_mem": args.redis_mem,
            "loadgen_cpus": args.loadgen_cpus,
        },
        "app_config": {
            "features": {
                "rate_limit_enabled": args.rate_limit_enabled,
                "rate_limit_user_capacity": args.rate_limit_user_capacity,
                "rate_limit_user_rate": args.rate_limit_user_rate,
                "rate_limit_global_capacity": args.rate_limit_global_capacity,
                "rate_limit_global_rate": args.rate_limit_global_rate,
                "timeout_scan_enabled": args.timeout_scan_enabled,
                "reconcile_enabled": args.reconcile_enabled,
                "pending_recovery_enabled": True,
                "refund_relay_enabled": True,
                "cache_refresh_enabled": True,
            },
            "hikari_max_pool": args.hikari_max_pool,
            "order_queue_shards": args.order_queue_shards,
            "consumer_concurrency": args.consumer_concurrency,
            "consumer_batch_size": args.consumer_batch_size,
            "consumer_prefetch": args.consumer_prefetch,
            "consumer_receive_timeout": args.consumer_receive_timeout,
            "pub_connections": args.pub_connections,
            "pub_channels": args.pub_channels,
            "pub_callbacks": args.pub_callbacks,
            "buckets": args.buckets,
            "app_extra": args.app_extra,
            "mysql_extra": args.mysql_extra,
        },
    }


def seed_voucher(voucher_id, total_stock, buckets):
    per_bucket = math.ceil(total_stock / buckets)
    actual_total = per_bucket * buckets
    sql_parts = [
        f"DELETE FROM tb_voucher_order WHERE voucher_id={voucher_id};",
        f"DELETE FROM tb_voucher_stock_bucket WHERE voucher_id={voucher_id};",
        f"DELETE FROM tb_voucher WHERE id={voucher_id};",
        f"INSERT INTO tb_voucher(id,title,stock,stock_bucket_count,status,begin_time,end_time,expire_seconds) "
        f"VALUES ({voucher_id},'bench-{voucher_id}',0,{buckets},1,'2020-01-01 00:00:00','2099-12-31 23:59:59',3600);",
    ]
    for b in range(buckets):
        sql_parts.append(
            f"INSERT INTO tb_voucher_stock_bucket(voucher_id,bucket_id,stock) VALUES ({voucher_id},{b},{per_bucket});"
        )
    mysql_query(" ".join(sql_parts))
    redis_cli("DEL", f"seckill:order:{voucher_id}", f"seckill:pending:{voucher_id}",
              f"seckill:pending:retry:{voucher_id}", f"seckill:reconcile:fence:{voucher_id}", f"seckill:refund:{voucher_id}")
    redis_cli("SET", f"seckill:stock:{voucher_id}", str(actual_total))
    return per_bucket, actual_total


def run_loadgen(args, voucher_id, rate, duration, user_base, out_dir_host, tag):
    ids_cont = f"/out/{tag}_ids.tsv"
    json_cont = f"/out/{tag}_loadgen.json"
    cmd = [
        "docker", "run", "--rm", "--name", "ve1229-bench-loadgen",
        "--network", f"container:{ANCHOR}",
        "--cpuset-cpus", args.loadgen_cpus, "--memory", "2g",
        "-v", "/tmp/ve1229-tools:/tools:ro",
        "-v", f"{out_dir_host}:/out",
        "eclipse-temurin:17-jre",
        "java", "-Xms1536m", "-Xmx1536m", "-XX:+UseG1GC", "-XX:+AlwaysPreTouch",
        "-cp", "/tools", "OpenLoopLoadGen",
        "--host", "127.0.0.1", "--port", "8081",
        "--voucher", str(voucher_id),
        "--rate", str(rate),
        "--duration", str(duration),
        "--groups", str(args.loadgen_groups),
        "--sockets-per-group", str(args.loadgen_sockets_per_group),
        "--user-base", str(user_base),
        "--ids-out", ids_cont,
        "--out-json", json_cont,
    ]
    return subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as fb:
        for chunk in iter(lambda: fb.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def wait_drain_and_reconcile(voucher_id, buckets, per_bucket, ids_tsv_path, expected_count, shards=4, timeout_sec=120):
    tqs = all_tracked_queues(shards)
    t_wait_start = time.monotonic()
    db_catchup_sec = None
    all_quiet_sec = None

    while time.monotonic() - t_wait_start < timeout_sec:
        db_cnt = int(mysql_query(f"SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id={voucher_id} AND status=0") or "0")
        if db_catchup_sec is None and db_cnt == expected_count:
            db_catchup_sec = time.monotonic() - t_wait_start
        pending_len = int(redis_cli("HLEN", f"seckill:pending:{voucher_id}") or "0")
        qs = mq_queues_snapshot(tqs)
        all_q_zero = all_tracked_queues_clean(qs, tqs)
        if db_cnt == expected_count and pending_len == 0 and all_q_zero:
            all_quiet_sec = time.monotonic() - t_wait_start
            break
        time.sleep(0.15)

    # Full bidirectional reconciliation + persisted sorted raw pairs for independent recomputation
    http_pairs = set()
    http_orders = set()
    http_users = set()
    http_lines = 0
    ids_sha256 = ""
    base_prefix = ids_tsv_path[:-len("_ids.tsv")] if ids_tsv_path.endswith("_ids.tsv") else ids_tsv_path
    if os.path.isfile(ids_tsv_path):
        ids_sha256 = sha256_file(ids_tsv_path)
        with open(ids_tsv_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                http_lines += 1
                oid_s, uid_s = line.split("\t")
                oid, uid = int(oid_s), int(uid_s)
                http_pairs.add((oid, uid))
                http_orders.add(oid)
                http_users.add(uid)

    http_sorted_path = f"{base_prefix}_http_pairs_sorted.tsv"
    with open(http_sorted_path, "w", encoding="utf-8", newline="\n") as f:
        for oid, uid in sorted(http_pairs):
            f.write(f"{oid}\t{uid}\n")
    http_sorted_sha256 = sha256_file(http_sorted_path)

    # Export all DB orders sorted deterministically by id ASC and persist raw DB export to disk
    db_out = mysql_query(f"SELECT id, user_id, stock_bucket_id FROM tb_voucher_order WHERE voucher_id={voucher_id} AND status=0 ORDER BY id ASC")
    db_raw_path = f"{base_prefix}_db_rows_raw.tsv"
    db_sorted_path = f"{base_prefix}_db_pairs_sorted.tsv"
    db_pairs = set()
    db_users = set()
    db_bucket_counts = {}
    with open(db_raw_path, "w", encoding="utf-8", newline="\n") as f_raw, \
         open(db_sorted_path, "w", encoding="utf-8", newline="\n") as f_pairs:
        for line in db_out.splitlines():
            if not line:
                continue
            f_raw.write(line + "\n")
            oid_s, uid_s, b_s = line.split("\t")
            f_pairs.write(f"{oid_s}\t{uid_s}\n")
            oid, uid, b = int(oid_s), int(uid_s), int(b_s)
            db_pairs.add((oid, uid))
            db_users.add(uid)
            db_bucket_counts[b] = db_bucket_counts.get(b, 0) + 1
    db_raw_sha256 = sha256_file(db_raw_path)
    db_sorted_sha256 = sha256_file(db_sorted_path)

    bucket_out = mysql_query(f"SELECT bucket_id, stock FROM tb_voucher_stock_bucket WHERE voucher_id={voucher_id} ORDER BY bucket_id ASC")
    buckets_raw_path = f"{base_prefix}_db_buckets_raw.tsv"
    with open(buckets_raw_path, "w", encoding="utf-8", newline="\n") as fb:
        for line in bucket_out.splitlines():
            if line:
                fb.write(line + "\n")
    buckets_raw_sha256 = sha256_file(buckets_raw_path)
    buckets_ok = True
    db_stock_sum = 0
    bucket_count_seen = 0
    for line in bucket_out.splitlines():
        if not line:
            continue
        b_s, st_s = line.split("\t")
        b, st = int(b_s), int(st_s)
        bucket_count_seen += 1
        db_stock_sum += st
        if st < 0 or (st + db_bucket_counts.get(b, 0)) != per_bucket:
            buckets_ok = False
    if bucket_count_seen != buckets:
        buckets_ok = False

    redis_stock = int(redis_cli("GET", f"seckill:stock:{voucher_id}") or "-1")
    redis_pending = int(redis_cli("HLEN", f"seckill:pending:{voucher_id}") or "-1")
    redis_users_raw = docker_exec(C_REDIS, ["redis-cli", "-h", "127.0.0.1", "-p", "6379",
                                            "SMEMBERS", f"seckill:order:{voucher_id}"]).stdout
    redis_users = {int(x) for x in redis_users_raw.splitlines() if x.strip()}
    redis_users_sorted_path = f"{base_prefix}_redis_users_sorted.tsv"
    with open(redis_users_sorted_path, "w", encoding="utf-8", newline="\n") as fr:
        for uid in sorted(redis_users):
            fr.write(f"{uid}\n")
    redis_users_sorted_sha256 = sha256_file(redis_users_sorted_path)

    db_users_sorted_path = f"{base_prefix}_db_users_sorted.tsv"
    with open(db_users_sorted_path, "w", encoding="utf-8", newline="\n") as fd:
        for uid in sorted(db_users):
            fd.write(f"{uid}\n")
    db_users_sorted_sha256 = sha256_file(db_users_sorted_path)

    mq_deadline = time.monotonic() + 12.0
    qs, mq_raw_body = mq_queues_snapshot(tqs, return_raw=True)
    all_tracked_zero = all_tracked_queues_clean(qs, tqs)
    while not all_tracked_zero and time.monotonic() < mq_deadline:
        time.sleep(0.25)
        qs, mq_raw_body = mq_queues_snapshot(tqs, return_raw=True)
        all_tracked_zero = all_tracked_queues_clean(qs, tqs)
        if all_tracked_zero:
            all_quiet_sec = time.monotonic() - t_wait_start
    mq_raw_path = f"{base_prefix}_mq_queues_final_raw.json"
    pathlib.Path(mq_raw_path).write_text(mq_raw_body or "", encoding="utf-8")
    mq_raw_sha256 = sha256_file(mq_raw_path)

    missing_in_db = len(http_pairs - db_pairs)
    extra_in_db = len(db_pairs - http_pairs)
    expected_remaining = per_bucket * buckets - len(db_pairs)
    redis_users_equal = (redis_users == db_users) and (redis_users_sorted_sha256 == db_users_sorted_sha256)
    stock_conserved = (buckets_ok and db_stock_sum == expected_remaining and redis_stock == db_stock_sum)
    no_dups = (http_lines == len(http_pairs) == len(http_orders) == len(http_users) == len(db_pairs))

    verified = (
        missing_in_db == 0
        and extra_in_db == 0
        and http_sorted_sha256 == db_sorted_sha256
        and no_dups
        and stock_conserved
        and redis_users_equal
        and redis_pending == 0
        and all_tracked_zero
    )
    return {
        "verified": verified,
        "ids_tsv_sha256": ids_sha256,
        "http_pairs_sorted_sha256": http_sorted_sha256,
        "db_pairs_sorted_sha256": db_sorted_sha256,
        "pairs_sha256_equal": (http_sorted_sha256 == db_sorted_sha256),
        "db_rows_raw_sha256": db_raw_sha256,
        "db_buckets_raw_sha256": buckets_raw_sha256,
        "redis_users_sorted_sha256": redis_users_sorted_sha256,
        "db_users_sorted_sha256": db_users_sorted_sha256,
        "users_sha256_equal": (redis_users_sorted_sha256 == db_users_sorted_sha256),
        "mq_queues_final_raw_sha256": mq_raw_sha256,
        "http_accepted_lines": http_lines,
        "db_orders": len(db_pairs),
        "missing_in_db": missing_in_db,
        "extra_in_db": extra_in_db,
        "no_duplicates": no_dups,
        "buckets_conserved": buckets_ok,
        "db_stock_remaining": db_stock_sum,
        "redis_stock_remaining": redis_stock,
        "expected_stock_remaining": expected_remaining,
        "redis_users_count": len(redis_users),
        "redis_users_equal_db": redis_users_equal,
        "redis_pending": redis_pending,
        "all_tracked_queues_zero": all_tracked_zero,
        "all_six_queues_zero": all_tracked_zero,
        "queues_final": qs,
        "db_catchup_from_poll_start_sec": round(db_catchup_sec, 3) if db_catchup_sec is not None else None,
        "all_quiet_from_poll_start_sec": round(all_quiet_sec, 3) if all_quiet_sec is not None else None,
    }


def interpolate_count(samples, target_val, key="mono_ns"):
    # samples: list of {key: ..., "db_orders": ...} (strictly monotonic when key == "mono_ns")
    if not samples:
        return 0.0
    if target_val <= samples[0][key]:
        return float(samples[0]["db_orders"])
    if target_val >= samples[-1][key]:
        return float(samples[-1]["db_orders"])
    for i in range(1, len(samples)):
        t0, c0 = samples[i - 1][key], samples[i - 1]["db_orders"]
        t1, c1 = samples[i][key], samples[i]["db_orders"]
        if t0 <= target_val <= t1:
            if t1 == t0:
                return float(c1)
            frac = (target_val - t0) / (t1 - t0)
            return c0 + frac * (c1 - c0)
    return float(samples[-1]["db_orders"])


def run_openloop_tier(args, voucher_id, rate, duration, user_base, out_dir, tag, mode):
    oqs = order_queue_names(args.order_queue_shards)
    tqs = all_tracked_queues(args.order_queue_shards)
    total_stock = rate * duration + 50000
    per_bucket, actual_total = seed_voucher(voucher_id, total_stock, args.buckets)
    st_before = mysql_status_map()

    proc = run_loadgen(args, voucher_id, rate, duration, user_base, out_dir, tag)
    samples = []
    peak_stats = []
    sample_idx = 0
    while proc.poll() is None:
        now_mono = time.monotonic_ns()
        now_ms = int(time.time() * 1000)
        db_cnt = int(mysql_query(f"SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id={voucher_id} AND status=0") or "0")
        pend = int(redis_cli("HLEN", f"seckill:pending:{voucher_id}") or "0")
        qs = mq_queues_snapshot(tqs)
        mq_r, mq_u = sum_order_queues(qs, oqs)
        samples.append({
            "mono_ns": now_mono,
            "epoch_ms": now_ms,
            "db_orders": db_cnt,
            "pending": pend,
            "mq_ready": mq_r,
            "mq_unacked": mq_u,
        })
        if sample_idx % 8 == 4:
            peak_stats.append(container_stats())
        sample_idx += 1
        time.sleep(0.25)

    stdout, stderr = proc.communicate()
    if proc.returncode != 0:
        raise RuntimeError(f"Loadgen failed (rc={proc.returncode}): {stderr}\n{stdout}")

    loadgen = json.loads(pathlib.Path(out_dir, f"{tag}_loadgen.json").read_text(encoding="utf-8"))
    w_start_ns = loadgen["window_start_mono_ns"]
    w_end_ns = loadgen["window_end_mono_ns"]

    # Keep sampling DB after loadgen completes until DB catches up AND full tail (pending + all 9 MQ queues) converges!
    accepted_total = loadgen["accepted_total"]
    catchup_mono_ns = None
    all_quiet_mono_ns = None
    post_deadline = time.monotonic() + 120
    while time.monotonic() < post_deadline:
        now_mono = time.monotonic_ns()
        now_ms = int(time.time() * 1000)
        db_cnt = int(mysql_query(f"SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id={voucher_id} AND status=0") or "0")
        pend = int(redis_cli("HLEN", f"seckill:pending:{voucher_id}") or "0")
        qs = mq_queues_snapshot(tqs)
        mq_r, mq_u = sum_order_queues(qs, oqs)
        all_tqs_zero = all_tracked_queues_clean(qs, tqs)
        samples.append({
            "mono_ns": now_mono,
            "epoch_ms": now_ms,
            "db_orders": db_cnt,
            "pending": pend,
            "mq_ready": mq_r,
            "mq_unacked": mq_u,
            "all_tracked_zero": all_tqs_zero,
        })
        if catchup_mono_ns is None and db_cnt >= accepted_total:
            catchup_mono_ns = now_mono
        if db_cnt >= accepted_total and pend == 0 and all_tqs_zero:
            all_quiet_mono_ns = now_mono
            break
        time.sleep(0.15)

    st_after = mysql_status_map()
    mysql_delta = {k: st_after.get(k, 0) - st_before.get(k, 0) for k in st_after}

    db_at_start = interpolate_count(samples, w_start_ns, key="mono_ns")
    db_at_end = interpolate_count(samples, w_end_ns, key="mono_ns")
    window_db_persisted = max(0.0, db_at_end - db_at_start)
    window_db_tps = round(window_db_persisted / duration, 2)

    # Steady middle slice [t0+5s, t0+duration-5s] for duration >= 15 (strictly CLOCK_MONOTONIC)
    steady_tps = None
    mq_ready_slope = None
    if duration >= 15:
        s_a = w_start_ns + 5_000_000_000
        s_b = w_end_ns - 5_000_000_000
        c_a = interpolate_count(samples, s_a, key="mono_ns")
        c_b = interpolate_count(samples, s_b, key="mono_ns")
        steady_tps = round((c_b - c_a) / ((s_b - s_a) / 1e9), 2)
        mid_mq = [s for s in samples if s_a <= s["mono_ns"] <= s_b and s["mq_ready"] >= 0]
        if len(mid_mq) >= 2:
            dt = (mid_mq[-1]["mono_ns"] - mid_mq[0]["mono_ns"]) / 1e9
            if dt > 0:
                mq_ready_slope = round((mid_mq[-1]["mq_ready"] - mid_mq[0]["mq_ready"]) / dt, 2)

    post_window_catchup_sec = round(max(0.0, (catchup_mono_ns - w_end_ns) / 1e9), 3) if catchup_mono_ns else None
    post_window_all_quiet_sec = round(max(0.0, (all_quiet_mono_ns - w_end_ns) / 1e9), 3) if all_quiet_mono_ns else None
    mq_ready_peak = max((s["mq_ready"] for s in samples if s["mq_ready"] >= 0), default=0)
    pending_peak = max((s["pending"] for s in samples if s["pending"] >= 0), default=0)

    recon = wait_drain_and_reconcile(
        voucher_id, args.buckets, per_bucket,
        str(pathlib.Path(out_dir, f"{tag}_ids.tsv")),
        accepted_total, shards=args.order_queue_shards, timeout_sec=120
    )

    # Gates
    planned = loadgen["planned_slots"]
    loadgen_valid = (
        loadgen["written_total"] == planned
        and (loadgen["written_in_window"] / planned) >= 0.999
        and loadgen["dispatch_delay_ms"]["p99"] <= 20.0
        and loadgen["uncertain_count"] == 0
        and loadgen["failed_count"] == 0
    )
    http_pass = (
        loadgen_valid
        and loadgen["accepted_total"] == planned
        and (loadgen["accepted_in_window"] / planned) >= 0.995
        and loadgen["http_resp_ms"]["p99"] <= 50.0
        and recon["verified"]
    )
    sustained_pass = (
        http_pass
        and window_db_tps >= 0.98 * loadgen["accepted_in_window_qps"]
        and post_window_catchup_sec is not None
        and post_window_catchup_sec <= 2.0
        and (mq_ready_slope is None or mq_ready_slope <= 500.0)
    )

    result = {
        "tag": tag,
        "mode": mode,
        "voucher_id": voucher_id,
        "rate": rate,
        "duration_sec": duration,
        "loadgen_valid": loadgen_valid,
        "http_pass": http_pass,
        "sustained_pass": sustained_pass,
        "loadgen": loadgen,
        "db_persistence": {
            "window_db_persisted_interp": round(window_db_persisted, 1),
            "window_db_tps": window_db_tps,
            "steady_mid_db_tps": steady_tps,
            "post_window_db_catchup_sec": post_window_catchup_sec,
            "post_window_all_quiet_sec": post_window_all_quiet_sec,
            "mq_ready_peak": mq_ready_peak,
            "mq_ready_mid_slope_per_sec": mq_ready_slope,
            "pending_peak": pending_peak,
        },
        "mysql_status_delta": mysql_delta,
        "container_stats_samples": peak_stats[:5],
        "reconciliation": recon,
        "samples_count": len(samples),
    }
    pathlib.Path(out_dir, f"{tag}_samples.json").write_text(json.dumps(samples, indent=2), encoding="utf-8")
    pathlib.Path(out_dir, f"{tag}_result.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    return result


def run_pure_drain(args, voucher_id, backlog_n, preload_rate, user_base, out_dir, tag):
    oqs = order_queue_names(args.order_queue_shards)
    tqs = all_tracked_queues(args.order_queue_shards)
    total_stock = backlog_n + 10000
    per_bucket, _ = seed_voucher(voucher_id, total_stock, args.buckets)

    # Pause consumer on warmed JVM
    r = docker_exec(C_REDIS, ["sh", "-c", "wget -q -O- http://127.0.0.1:18082/stop"])
    assert "STOPPED" in r.stdout, f"Failed to stop consumer: {r.stdout}"

    # Preload backlog via real HTTP
    dur = max(1, backlog_n // preload_rate)
    actual_n = preload_rate * dur
    proc = run_loadgen(args, voucher_id, preload_rate, dur, user_base, out_dir, f"{tag}_preload")
    stdout, stderr = proc.communicate()
    if proc.returncode != 0:
        raise RuntimeError(f"Preload failed: {stderr}\n{stdout}")
    loadgen = json.loads(pathlib.Path(out_dir, f"{tag}_preload_loadgen.json").read_text(encoding="utf-8"))
    assert loadgen["accepted_total"] == actual_n and loadgen["uncertain_count"] == 0, f"Preload incomplete: {loadgen}"

    # Wait until pending==0 and exact backlog summed across all order shards with db==0
    preload_per_shard = {}
    for _ in range(150):
        qs = mq_queues_snapshot(tqs)
        pend = int(redis_cli("HLEN", f"seckill:pending:{voucher_id}") or "-1")
        db_cnt = int(mysql_query(f"SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id={voucher_id} AND status=0") or "0")
        mq_r, mq_u = sum_order_queues(qs, oqs)
        if mq_r == actual_n and mq_u == 0 and pend == 0 and db_cnt == 0:
            preload_per_shard = {q: qs[q]["ready"] for q in oqs}
            break
        time.sleep(0.2)
    else:
        raise RuntimeError(f"Preload backlog did not settle: qs={qs}, pend={pend}, db={db_cnt}")

    st_before = mysql_status_map()
    # Resume consumer with 0 HTTP traffic!
    t_resume = time.monotonic()
    r = docker_exec(C_REDIS, ["sh", "-c", "wget -q -O- http://127.0.0.1:18082/start"])
    assert "STARTED" in r.stdout, f"Failed to start consumer: {r.stdout}"

    samples = []
    peak_stats = []
    idx = 0
    while time.monotonic() - t_resume < 180:
        t_el = time.monotonic() - t_resume
        db_cnt = int(mysql_query(f"SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id={voucher_id} AND status=0") or "0")
        samples.append({"t_sec": round(t_el, 4), "db_orders": db_cnt})
        if idx % 10 == 5:
            peak_stats.append(container_stats())
        if db_cnt >= actual_n:
            break
        idx += 1
        time.sleep(0.08)
    else:
        raise RuntimeError(f"Drain timed out at {samples[-1]}")

    drain_sec = samples[-1]["t_sec"]
    st_after = mysql_status_map()
    mysql_delta = {k: st_after.get(k, 0) - st_before.get(k, 0) for k in st_after}

    # Compute steady 10% -> 90% slope
    lo_target = actual_n * 0.10
    hi_target = actual_n * 0.90
    t10 = next((s["t_sec"] for s in samples if s["db_orders"] >= lo_target), None)
    c10 = next((s["db_orders"] for s in samples if s["db_orders"] >= lo_target), None)
    t90 = next((s["t_sec"] for s in samples if s["db_orders"] >= hi_target), None)
    c90 = next((s["db_orders"] for s in samples if s["db_orders"] >= hi_target), None)
    steady_10_90_tps = round((c90 - c10) / (t90 - t10), 2) if (t10 is not None and t90 is not None and t90 > t10) else None

    recon = wait_drain_and_reconcile(
        voucher_id, args.buckets, per_bucket,
        str(pathlib.Path(out_dir, f"{tag}_preload_ids.tsv")),
        actual_n, shards=args.order_queue_shards, timeout_sec=60
    )

    result = {
        "tag": tag,
        "mode": "pure-drain",
        "voucher_id": voucher_id,
        "backlog_n": actual_n,
        "preload_per_shard": preload_per_shard,
        "total_drain_sec": round(drain_sec, 4),
        "total_drain_tps": round(actual_n / drain_sec, 2),
        "steady_10_90_tps": steady_10_90_tps,
        "t10_sec": t10, "c10": c10, "t90_sec": t90, "c90": c90,
        "mysql_status_delta": mysql_delta,
        "container_stats_samples": peak_stats[:5],
        "reconciliation": recon,
    }
    pathlib.Path(out_dir, f"{tag}_samples.json").write_text(json.dumps(samples, indent=2), encoding="utf-8")
    pathlib.Path(out_dir, f"{tag}_result.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    return result


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--worktree", default="/mnt/d/wyl/voucher-engine-wt-1229")
    p.add_argument("--git-sha", default="")
    p.add_argument("--mode", choices=["http-burst", "sustained", "pure-drain"], required=True)
    p.add_argument("--out-dir", required=True)
    p.add_argument("--rates", default="18000,24000")
    p.add_argument("--duration", type=int, default=15)
    p.add_argument("--drain-backlog", type=int, default=300000)
    p.add_argument("--drain-preload-rate", type=int, default=20000)
    p.add_argument("--drain-repeats", type=int, default=2)
    p.add_argument("--warmup-rate", type=int, default=6000)
    p.add_argument("--warmup-sec", type=int, default=4)
    p.add_argument("--buckets", type=int, default=16)
    p.add_argument("--order-queue-shards", type=int, default=4)
    p.add_argument("--hikari-max-pool", type=int, default=10)
    p.add_argument("--consumer-concurrency", type=int, default=4)
    p.add_argument("--consumer-batch-size", type=int, default=250)
    p.add_argument("--consumer-prefetch", type=int, default=500)
    p.add_argument("--consumer-receive-timeout", type=int, default=10)
    p.add_argument("--pub-connections", type=int, default=4)
    p.add_argument("--pub-channels", type=int, default=8)
    p.add_argument("--pub-callbacks", type=int, default=4)
    p.add_argument("--app-cpus", default="0-11")
    p.add_argument("--app-mem", default="3g")
    p.add_argument("--app-heap", default="2g")
    p.add_argument("--app-gc", default="G1GC")
    p.add_argument("--mysql-cpus", default="12-17")
    p.add_argument("--mysql-mem", default="2g")
    p.add_argument("--mysql-buffer-pool", default="256M")
    p.add_argument("--mysql-max-connections", type=int, default=200)
    p.add_argument("--mq-cpus", default="18-21")
    p.add_argument("--mq-mem", default="1536m")
    p.add_argument("--mq-erl-args", default="+S 4:4 +A 8")
    p.add_argument("--redis-cpus", default="22-23")
    p.add_argument("--redis-mem", default="1g")
    p.add_argument("--redis-maxmemory", default="768mb")
    p.add_argument("--loadgen-cpus", default="24-31")
    p.add_argument("--loadgen-groups", type=int, default=16)
    p.add_argument("--loadgen-sockets-per-group", type=int, default=64)
    p.add_argument("--app-extra", default="")
    p.add_argument("--mysql-extra", default="")
    p.add_argument("--redis-extra", default="")
    p.add_argument("--rate-limit-enabled", type=lambda s: s.lower() == "true", default=True)
    p.add_argument("--rate-limit-user-capacity", type=int, default=5)
    p.add_argument("--rate-limit-user-rate", type=int, default=2)
    p.add_argument("--rate-limit-global-capacity", type=int, default=100000)
    p.add_argument("--rate-limit-global-rate", type=int, default=100000)
    p.add_argument("--timeout-scan-enabled", type=lambda s: s.lower() == "true", default=True)
    p.add_argument("--reconcile-enabled", type=lambda s: s.lower() == "true", default=True)
    args = p.parse_args()

    out_dir = pathlib.Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    try:
        env_meta = start_stack(args, use_drain_launcher=(args.mode == "pure-drain"))
        pathlib.Path(out_dir, "env_manifest.json").write_text(json.dumps(env_meta, indent=2), encoding="utf-8")
        print("ENV_READY " + json.dumps(env_meta), flush=True)

        # Warmup on separate voucher 9200000
        warm = run_openloop_tier(args, 9200000, args.warmup_rate, args.warmup_sec, 10_000_000, str(out_dir), "warmup", "warmup")
        print(f"WARMUP verified={warm['reconciliation']['verified']} qps={warm['loadgen']['accepted_in_window_qps']} db_tps={warm['db_persistence']['window_db_tps']}", flush=True)
        assert warm["reconciliation"]["verified"], f"Warmup reconciliation failed: {warm['reconciliation']}"

        summary = {"env": env_meta, "mode": args.mode, "runs": []}

        if args.mode in ("http-burst", "sustained"):
            rates = [int(x) for x in args.rates.split(",") if x.strip()]
            for idx, rate in enumerate(rates, 1):
                vid = 9200100 + idx
                ubase = 100_000_000 + idx * 500_000_000
                tag = f"{args.mode}_{idx}_r{rate}"
                res = run_openloop_tier(args, vid, rate, args.duration, ubase, str(out_dir), tag, args.mode)
                summary["runs"].append(res)
                lg = res["loadgen"]
                dp = res["db_persistence"]
                rc = res["reconciliation"]
                print(
                    f"TIER {tag} rate={rate} dur={args.duration}s | "
                    f"lg_valid={res['loadgen_valid']} http_pass={res['http_pass']} sust_pass={res['sustained_pass']} | "
                    f"acc_qps={lg['accepted_in_window_qps']} disp_p99={lg['dispatch_delay_ms']['p99']}ms "
                    f"http_p99={lg['http_resp_ms']['p99']}ms e2e_p99={lg['e2e_ms']['p99']}ms | "
                    f"db_win_tps={dp['window_db_tps']} db_mid_tps={dp['steady_mid_db_tps']} "
                    f"db_catchup={dp['post_window_db_catchup_sec']}s all_quiet={dp['post_window_all_quiet_sec']}s mq_peak={dp['mq_ready_peak']} mq_slope={dp['mq_ready_mid_slope_per_sec']} | "
                    f"recon={rc['verified']} (miss={rc['missing_in_db']},extra={rc['extra_in_db']},sha_eq={rc['pairs_sha256_equal']},buckets={rc['buckets_conserved']},rset={rc['redis_users_equal_db']})",
                    flush=True
                )
                # Clean voucher data from Redis to keep memory bounded across multiple tiers
                redis_cli("DEL", f"seckill:order:{vid}", f"seckill:stock:{vid}", f"seckill:pending:{vid}")
        else:
            for r_idx in range(1, args.drain_repeats + 1):
                vid = 9200500 + r_idx
                ubase = 2_000_000_000 + r_idx * 500_000_000
                tag = f"pure_drain_r{r_idx}_n{args.drain_backlog}"
                res = run_pure_drain(args, vid, args.drain_backlog, args.drain_preload_rate, ubase, str(out_dir), tag)
                summary["runs"].append(res)
                rc = res["reconciliation"]
                print(
                    f"DRAIN {tag} N={res['backlog_n']} | "
                    f"total_s={res['total_drain_sec']}s total_tps={res['total_drain_tps']} "
                    f"steady_10_90_tps={res['steady_10_90_tps']} | "
                    f"recon={rc['verified']} (miss={rc['missing_in_db']},extra={rc['extra_in_db']},buckets={rc['buckets_conserved']})",
                    flush=True
                )
                redis_cli("DEL", f"seckill:order:{vid}", f"seckill:stock:{vid}", f"seckill:pending:{vid}")

        pathlib.Path(out_dir, "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    finally:
        cleanup_stack()


if __name__ == "__main__":
    main()
