#!/usr/bin/env python3
"""
VOUCHER-REAL-FAULTS-1231: Isolated Real Middleware Failure & Recovery Harness.

Runs ONLY the two Owner-authorized real middleware outage experiments against frozen main (3220c94):
  - Experiment A (`redis-sigkill`):
      Steady 2,000 QPS open-loop traffic -> hard `docker kill -s SIGKILL` on Redis -> 8s outage
      -> `docker start` SAME original Redis container with SAME AOF everysec volume (never `down -v`)
      -> continue 2,000 QPS traffic -> full drain -> two-stage reconciliation (pre- & post-auto-reconcile)
      -> 1-to-1 per-request accounting across all 90,000 dispatched userIds.
  - Experiment B (`rabbitmq-stop`):
      Steady 2,000 QPS open-loop traffic -> abrupt `docker kill -s SIGKILL` on RabbitMQ -> 8s outage
      -> `docker start` SAME original RabbitMQ container with SAME persistent volume (never `down -v`)
      -> continue 2,000 QPS traffic -> full Pending recovery + MQ drain + auto-reconcile
      -> 1-to-1 per-request accounting across all 90,000 dispatched userIds.

Zero business code changes, zero reliability weakening, zero impact on unrelated containers/volumes.
"""

import argparse
import datetime
import hashlib
import json
import math
import os
import pathlib
import subprocess
import sys
import threading
import time

AUX_QUEUES = [
    "order.retry.5s.queue",
    "order.retry.30s.queue",
    "order.dlq.queue",
    "order.delay.queue",
    "order.timeout.dlq",
]
ORDER_QUEUES = [
    "order.create.queue",
    "order.create.queue.1",
    "order.create.queue.2",
    "order.create.queue.3",
]
TRACKED_QUEUES = ORDER_QUEUES + AUX_QUEUES


def utc_iso():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def run_cmd(cmd, check=True):
    p = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if check and p.returncode != 0:
        raise RuntimeError(f"cmd failed (rc={p.returncode}): {cmd}\nstdout={p.stdout}\nstderr={p.stderr}")
    return p


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def is_nonneg_int(v):
    return isinstance(v, int) and not isinstance(v, bool) and v >= 0


def parse_mq_queues(raw_body):
    if not raw_body:
        return {}, {}
    try:
        arr = json.loads(raw_body)
    except Exception:
        return {}, {}
    if not isinstance(arr, list):
        return {}, {}
    parsed = {}
    stats = {}
    tracked = set(TRACKED_QUEUES)
    for q in arr:
        if not isinstance(q, dict):
            continue
        name = q.get("name")
        if name not in tracked:
            continue
        r = q.get("messages_ready")
        u = q.get("messages_unacknowledged")
        d = q.get("durable")
        c = q.get("consumers")
        valid = is_nonneg_int(r) and is_nonneg_int(u) and isinstance(d, bool)
        parsed[name] = {
            "ready": r if is_nonneg_int(r) else -1,
            "unacked": u if is_nonneg_int(u) else -1,
            "durable": d if isinstance(d, bool) else False,
            "consumers": c if is_nonneg_int(c) else -1,
            "valid": valid,
        }
        ms = q.get("message_stats") or {}
        stats[name] = {
            "publish": ms.get("publish", 0),
            "deliver_get": ms.get("deliver_get", 0),
            "ack": ms.get("ack", 0),
            "redeliver": ms.get("redeliver", 0),
        }
    return parsed, stats


def all_9_queues_clean(qmap):
    if len(qmap) != len(TRACKED_QUEUES):
        return False
    for q in TRACKED_QUEUES:
        info = qmap.get(q)
        if not info or info.get("valid") is not True or info.get("durable") is not True:
            return False
        if info.get("ready") != 0 or info.get("unacked") != 0:
            return False
    return True


class FaultStack:
    def __init__(self, prefix, repo_dir, jar_path, tools_bin_dir, run_id):
        self.prefix = prefix
        self.repo_dir = repo_dir
        self.jar_path = jar_path
        self.tools_bin_dir = tools_bin_dir
        self.anchor = f"{prefix}-anchor"
        self.mysql = f"{prefix}-mysql"
        self.redis = f"{prefix}-redis"
        self.mq = f"{prefix}-mq"
        self.app = f"{prefix}-app"
        self.loadgen = f"{prefix}-loadgen"
        # Unique per-run volume names so we NEVER run `down -v` or overwrite prior volumes
        self.vol_mysql = f"{prefix}-{run_id}-mysql-vol"
        self.vol_redis = f"{prefix}-{run_id}-redis-vol"
        self.vol_mq = f"{prefix}-{run_id}-mq-vol"

    def remove_containers_only(self):
        """Remove ONLY our disposable containers; NEVER delete data volumes (`no down -v`)."""
        for c in (self.loadgen, self.app, self.mysql, self.redis, self.mq, self.anchor):
            run_cmd(["docker", "rm", "-f", c], check=False)

    def dexec(self, container, cmd, check=True):
        return run_cmd(["docker", "exec", container] + cmd, check=check)

    def mysql_q(self, sql, check=True):
        r = self.dexec(
            self.mysql,
            ["mysql", "-h127.0.0.1", "-P3307", "-uroot", "-proot", "-N", "-B", "-e", sql, "voucher_engine"],
            check=check,
        )
        return r.stdout.strip()

    def redis_q(self, *args, check=True):
        r = self.dexec(self.redis, ["redis-cli", "-h", "127.0.0.1", "-p", "6379", *args], check=check)
        return r.stdout.strip()

    def mq_snapshot(self):
        r = self.dexec(
            self.mq,
            ["sh", "-c", "wget -q -T 2 -O- http://guest:guest@127.0.0.1:15672/api/queues/%2f"],
            check=False,
        )
        qmap, stats = parse_mq_queues(r.stdout)
        return qmap, stats, r.stdout

    def inspect_container(self, name):
        r = run_cmd(["docker", "inspect", name], check=False)
        if r.returncode != 0 or not r.stdout.strip():
            return {"error": r.stderr.strip()}
        info = json.loads(r.stdout)[0]
        return {
            "id": info.get("Id"),
            "name": info.get("Name"),
            "image": info.get("Image"),
            "config_image": (info.get("Config") or {}).get("Image"),
            "state": info.get("State"),
            "restart_count": info.get("RestartCount"),
            "mounts": info.get("Mounts"),
        }

    def start_stack(self):
        self.remove_containers_only()
        print(f"[{self.prefix}] Starting isolated stack (volumes: {self.vol_mysql}, {self.vol_redis}, {self.vol_mq})...", flush=True)
        run_cmd(["docker", "run", "-d", "--name", self.anchor, "alpine:3.20", "sleep", "infinity"])

        run_cmd([
            "docker", "run", "-d", "--name", self.mysql,
            "--network", f"container:{self.anchor}",
            "--cpuset-cpus", "12-17", "--memory", "2g",
            "-e", "TZ=Asia/Shanghai",
            "-e", "MYSQL_ROOT_PASSWORD=root",
            "-e", "MYSQL_DATABASE=voucher_engine",
            "-v", f"{self.vol_mysql}:/var/lib/mysql",
            "-v", f"{self.repo_dir}/src/main/resources/init.sql:/docker-entrypoint-initdb.d/01-init.sql:ro",
            "mysql:8.0",
            "--default-time-zone=+08:00",
            "--port=3307", "--bind-address=127.0.0.1", "--server-id=12310",
            "--log-bin=/var/lib/mysql/binlog",
            "--sync-binlog=1",
            "--innodb-flush-log-at-trx-commit=1",
            "--transaction-isolation=REPEATABLE-READ",
            "--innodb-buffer-pool-size=1G",
            "--innodb-redo-log-capacity=1073741824",
            "--max-connections=200",
            "--character-set-server=utf8mb4",
            "--collation-server=utf8mb4_unicode_ci",
        ])

        run_cmd([
            "docker", "run", "-d", "--name", self.redis,
            "--network", f"container:{self.anchor}",
            "--cpuset-cpus", "22-23", "--memory", "1g",
            "-v", f"{self.vol_redis}:/data",
            "redis:7-alpine", "redis-server",
            "--bind", "127.0.0.1", "--port", "6379",
            "--appendonly", "yes", "--appendfsync", "everysec",
            "--maxmemory", "768mb", "--maxmemory-policy", "noeviction",
            "--dir", "/data",
            "--io-threads", "2", "--io-threads-do-reads", "yes",
        ])

        run_cmd([
            "docker", "run", "-d", "--name", self.mq,
            "--network", f"container:{self.anchor}",
            "--cpuset-cpus", "18-21", "--memory", "1536m",
            "-e", "RABBITMQ_DEFAULT_USER=guest",
            "-e", "RABBITMQ_DEFAULT_PASS=guest",
            "-e", "RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS=+S 4:4 +A 8",
            "-v", f"{self.vol_mq}:/var/lib/rabbitmq",
            "rabbitmq:3.13-management-alpine",
        ])

        for _ in range(90):
            if self.dexec(self.mysql, ["mysql", "-h127.0.0.1", "-P3307", "-uroot", "-proot", "-e", "SELECT 1", "voucher_engine"], check=False).returncode == 0:
                break
            time.sleep(1)
        else:
            raise RuntimeError("MySQL startup timeout")

        for _ in range(60):
            r = self.dexec(self.redis, ["redis-cli", "-h", "127.0.0.1", "-p", "6379", "ping"], check=False)
            if r.returncode == 0 and "PONG" in r.stdout:
                break
            time.sleep(1)
        else:
            raise RuntimeError("Redis startup timeout")

        for _ in range(90):
            r = self.dexec(self.mq, ["sh", "-c", "rabbitmq-diagnostics -q check_running && wget -q -O- http://guest:guest@127.0.0.1:15672/api/overview >/dev/null"], check=False)
            if r.returncode == 0:
                break
            time.sleep(1)
        else:
            raise RuntimeError("RabbitMQ startup timeout")

        # Verify strict persistence gates
        db_vars = self.mysql_q(
            "SELECT @@sync_binlog, @@innodb_flush_log_at_trx_commit, @@log_bin, @@transaction_isolation, @@innodb_buffer_pool_size"
        ).split("\t")
        if not (db_vars[0] == "1" and db_vars[1] == "1" and db_vars[2] == "1" and db_vars[3] == "REPEATABLE-READ"):
            raise RuntimeError(f"MySQL double-1 gate failed: {db_vars}")

        aof = self.redis_q("CONFIG", "GET", "appendonly").splitlines()[-1]
        afs = self.redis_q("CONFIG", "GET", "appendfsync").splitlines()[-1]
        pol = self.redis_q("CONFIG", "GET", "maxmemory-policy").splitlines()[-1]
        if not (aof == "yes" and afs == "everysec" and pol == "noeviction"):
            raise RuntimeError(f"Redis AOF gate failed: {aof}/{afs}/{pol}")

        # Start frozen 3220c94 app with ALL reliability features enabled + Fail-Closed RateLimiter enabled (10k capacity/rate for 2k QPS normal traffic)
        app_opts = [
            "--server.port=8081",
            "--seckill.rate-limit.enabled=true",
            "--seckill.rate-limit.user-capacity=5",
            "--seckill.rate-limit.user-rate=2",
            "--seckill.rate-limit.global-capacity=10000",
            "--seckill.rate-limit.global-rate=10000",
            "--seckill.timeout-scan.enabled=true",
            "--seckill.reconcile.enabled=true",
            "--seckill.reconcile.auto-repair=true",
            "--seckill.pending-recovery.enabled=true",
            "--seckill.refund-relay.enabled=true",
            "--seckill.cache-refresh.enabled=true",
            "--logging.level.root=WARN",
            "--logging.level.com.engine.voucher=INFO",
        ]
        run_cmd([
            "docker", "run", "-d", "--name", self.app,
            "--network", f"container:{self.anchor}",
            "--cpuset-cpus", "0-11", "--memory", "3g",
            "-e", "TZ=Asia/Shanghai",
            "-v", f"{self.repo_dir}:/work:ro",
            "eclipse-temurin:17-jre",
            "java", "-Xms2g", "-Xmx2g", "-XX:+UseG1GC", "-XX:+AlwaysPreTouch",
            "-Duser.timezone=Asia/Shanghai",
            "-jar", "/work/target/voucher-engine-1.0.0.jar",
            *app_opts,
        ])

        for _ in range(90):
            r = self.dexec(self.anchor, ["sh", "-c", "wget -q -O- http://127.0.0.1:8081/api/voucher/1 >/dev/null"], check=False)
            if r.returncode == 0:
                break
            st = run_cmd(["docker", "inspect", "-f", "{{.State.Running}}", self.app], check=False).stdout.strip()
            if st != "true":
                raise RuntimeError(f"App exited prematurely:\n{run_cmd(['docker', 'logs', '--tail', '60', self.app], check=False).stdout}")
            time.sleep(0.5)
        else:
            raise RuntimeError("App readiness timeout")

        qmap = {}
        for _ in range(30):
            qmap, _, _ = self.mq_snapshot()
            if all_9_queues_clean(qmap):
                break
            time.sleep(0.5)
        if not all_9_queues_clean(qmap):
            raise RuntimeError(f"9 durable queues not clean at startup: {qmap}")

        return {
            "mysql": {
                "sync_binlog": int(db_vars[0]),
                "innodb_flush_log_at_trx_commit": int(db_vars[1]),
                "log_bin": int(db_vars[2]),
                "transaction_isolation": db_vars[3],
                "innodb_buffer_pool_size": int(db_vars[4]),
            },
            "redis": {"appendonly": aof, "appendfsync": afs, "maxmemory_policy": pol},
            "rabbitmq": {"tracked_queues": TRACKED_QUEUES, "all_9_durable_clean": True},
            "app_config": {
                "jar_sha256": sha256_file(self.jar_path),
                "rate_limit_enabled": True,
                "rate_limit_global_capacity": 10000,
                "rate_limit_global_rate": 10000,
                "rate_limit_user_capacity": 5,
                "rate_limit_user_rate": 2,
                "timeout_scan_enabled": True,
                "reconcile_enabled": True,
                "reconcile_auto_repair": True,
                "pending_recovery_enabled": True,
                "refund_relay_enabled": True,
                "cache_refresh_enabled": True,
                "defaults_preserved_from_application_yml": True,
            },
            "volumes": {"mysql": self.vol_mysql, "redis": self.vol_redis, "mq": self.vol_mq},
        }

    def seed_voucher(self, voucher_id, total_stock, buckets=16):
        per_bucket = math.ceil(total_stock / buckets)
        actual_total = per_bucket * buckets
        sql = [
            f"DELETE FROM tb_voucher_order WHERE voucher_id={voucher_id};",
            f"DELETE FROM tb_voucher_stock_bucket WHERE voucher_id={voucher_id};",
            f"DELETE FROM tb_voucher WHERE id={voucher_id};",
            f"INSERT INTO tb_voucher(id,title,stock,stock_bucket_count,status,begin_time,end_time,expire_seconds) "
            f"VALUES ({voucher_id},'fault-{voucher_id}',0,{buckets},1,'2020-01-01 00:00:00','2099-12-31 23:59:59',3600);",
        ]
        for b in range(buckets):
            sql.append(f"INSERT INTO tb_voucher_stock_bucket(voucher_id,bucket_id,stock) VALUES ({voucher_id},{b},{per_bucket});")
        self.mysql_q(" ".join(sql))
        self.redis_q(
            "DEL",
            f"seckill:order:{voucher_id}",
            f"seckill:pending:{voucher_id}",
            f"seckill:pending:retry:{voucher_id}",
            f"seckill:reconcile:fence:{voucher_id}",
            f"seckill:refund:{voucher_id}",
        )
        self.redis_q("SET", f"seckill:stock:{voucher_id}", str(actual_total))
        return per_bucket, actual_total

    def launch_loadgen(self, voucher_id, rate, duration, user_base, out_dir, tag, groups=8, spg=64):
        cmd = [
            "docker", "run", "--rm", "--name", self.loadgen,
            "--network", f"container:{self.anchor}",
            "--cpuset-cpus", "24-31", "--memory", "2g",
            "-v", f"{self.tools_bin_dir}:/tools:ro",
            "-v", f"{out_dir}:/out",
            "eclipse-temurin:17-jre",
            "java", "-Xms1g", "-Xmx1g", "-XX:+UseG1GC", "-XX:+AlwaysPreTouch",
            "-cp", "/tools", "FaultOpenLoopLoadGen",
            "--host", "127.0.0.1", "--port", "8081",
            "--voucher", str(voucher_id),
            "--rate", str(rate),
            "--duration", str(duration),
            "--groups", str(groups),
            "--sockets-per-group", str(spg),
            "--user-base", str(user_base),
            "--read-timeout-ms", "10000",
            "--ready-file", f"/out/{tag}_ready.txt",
            "--ids-out", f"/out/{tag}_ids.tsv",
            "--events-out", f"/out/{tag}_events.tsv",
            "--out-json", f"/out/{tag}_loadgen.json",
        ]
        return subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)


def capture_state_snapshot(stack, voucher_id, buckets, per_bucket, label, out_dir):
    """Capture full MySQL, Redis, and RabbitMQ state snapshot (with raw exports)."""
    db_rows_raw = stack.mysql_q(
        f"SELECT id, user_id, stock_bucket_id, status FROM tb_voucher_order WHERE voucher_id={voucher_id} ORDER BY id ASC"
    )
    (out_dir / f"{label}_db_orders_raw.tsv").write_text((db_rows_raw + "\n") if db_rows_raw else "", encoding="utf-8")

    db_active_by_uid = {}
    db_active_by_oid = {}
    db_tomb_by_uid = {}
    db_tomb_by_oid = {}
    db_other_status = []
    dup_active_users = 0
    bucket_sold = {}
    for ln in db_rows_raw.splitlines():
        if not ln.strip():
            continue
        oid_s, uid_s, b_s, st_s = ln.split("\t")
        oid, uid, b, st = int(oid_s), int(uid_s), int(b_s), int(st_s)
        if st == 0:
            if uid in db_active_by_uid:
                dup_active_users += 1
            db_active_by_uid[uid] = oid
            db_active_by_oid[oid] = uid
            bucket_sold[b] = bucket_sold.get(b, 0) + 1
        elif st == 4:
            db_tomb_by_uid.setdefault(uid, []).append(oid)
            db_tomb_by_oid[oid] = uid
        else:
            db_other_status.append((oid, uid, b, st))

    buckets_raw = stack.mysql_q(
        f"SELECT bucket_id, stock FROM tb_voucher_stock_bucket WHERE voucher_id={voucher_id} ORDER BY bucket_id ASC"
    )
    (out_dir / f"{label}_db_buckets_raw.tsv").write_text((buckets_raw + "\n") if buckets_raw else "", encoding="utf-8")
    db_stock_sum = 0
    neg_buckets = 0
    bucket_mismatches = {}
    buckets_seen = 0
    for ln in buckets_raw.splitlines():
        if not ln.strip():
            continue
        b_s, st_s = ln.split("\t")
        b, st = int(b_s), int(st_s)
        buckets_seen += 1
        db_stock_sum += st
        if st < 0:
            neg_buckets += 1
        sold = bucket_sold.get(b, 0)
        if st + sold != per_bucket:
            bucket_mismatches[str(b)] = {"stock": st, "sold": sold, "expected": per_bucket}

    local_msg_raw = stack.mysql_q(
        "SELECT id, biz_type, biz_id, status, retry_count FROM tb_local_message ORDER BY id ASC"
    )
    (out_dir / f"{label}_db_local_message_raw.tsv").write_text((local_msg_raw + "\n") if local_msg_raw else "", encoding="utf-8")
    pending_local_msgs = sum(
        1 for ln in local_msg_raw.splitlines() if ln.strip() and int(ln.split("\t")[3]) != 1
    )

    redis_stock_str = stack.redis_q("GET", f"seckill:stock:{voucher_id}", check=False)
    redis_stock = int(redis_stock_str) if redis_stock_str.lstrip("-").isdigit() else -999999
    redis_pending = int(stack.redis_q("HLEN", f"seckill:pending:{voucher_id}", check=False) or "-1")
    redis_retry = int(stack.redis_q("HLEN", f"seckill:pending:retry:{voucher_id}", check=False) or "-1")
    redis_users_raw = stack.dexec(
        stack.redis, ["redis-cli", "-h", "127.0.0.1", "-p", "6379", "SMEMBERS", f"seckill:order:{voucher_id}"], check=False
    ).stdout
    redis_users = {int(x) for x in redis_users_raw.splitlines() if x.strip().isdigit()}

    db_users_sorted_path = out_dir / f"{label}_db_users_sorted.tsv"
    redis_users_sorted_path = out_dir / f"{label}_redis_users_sorted.tsv"
    db_users_sorted_path.write_text("\n".join(str(u) for u in sorted(db_active_by_uid)) + ("\n" if db_active_by_uid else ""), encoding="utf-8")
    redis_users_sorted_path.write_text("\n".join(str(u) for u in sorted(redis_users)) + ("\n" if redis_users else ""), encoding="utf-8")

    db_users_set = set(db_active_by_uid.keys())
    db_only_users = sorted(db_users_set - redis_users)
    redis_only_users = sorted(redis_users - db_users_set)

    qmap, qstats, mq_raw = stack.mq_snapshot()
    (out_dir / f"{label}_mq_queues_raw.json").write_text(mq_raw or "", encoding="utf-8")

    snap = {
        "label": label,
        "utc": utc_iso(),
        "db_active_orders": len(db_active_by_uid),
        "db_tombstone_status4_orders": len(db_tomb_by_oid),
        "db_other_status_orders": len(db_other_status),
        "dup_db_active_user_voucher": dup_active_users,
        "db_stock_sum": db_stock_sum,
        "expected_stock_remaining": per_bucket * buckets - len(db_active_by_uid),
        "neg_buckets": neg_buckets,
        "buckets_seen": buckets_seen,
        "buckets_conserved": (buckets_seen == buckets and neg_buckets == 0 and len(bucket_mismatches) == 0 and db_stock_sum == per_bucket * buckets - len(db_active_by_uid)),
        "bucket_mismatches": bucket_mismatches,
        "pending_local_messages": pending_local_msgs,
        "redis_stock": redis_stock,
        "redis_stock_minus_db_stock": redis_stock - db_stock_sum,
        "redis_stock_equal_db_stock": (redis_stock == db_stock_sum),
        "redis_users_count": len(redis_users),
        "db_only_users_count": len(db_only_users),
        "redis_only_users_count": len(redis_only_users),
        "db_only_users_sample": db_only_users[:20],
        "redis_only_users_sample": redis_only_users[:20],
        "redis_users_equal_db_users": (redis_users == db_users_set),
        "db_users_sorted_sha256": sha256_file(db_users_sorted_path),
        "redis_users_sorted_sha256": sha256_file(redis_users_sorted_path),
        "redis_pending": redis_pending,
        "redis_pending_retry": redis_retry,
        "all_9_queues_clean": all_9_queues_clean(qmap),
        "mq_queues": qmap,
        "mq_stats": qstats,
    }
    return snap, db_active_by_uid, db_active_by_oid, db_tomb_by_uid, db_tomb_by_oid, redis_users


def reconcile_per_request(events_tsv_path, db_active_by_uid, db_active_by_oid, db_tomb_by_uid, db_tomb_by_oid, redis_users):
    """Strict 1-to-1 per-request forensic cross-check across EVERY dispatched userId."""
    counts = {
        "total_events": 0,
        "accepted_success": 0,
        "accepted_success_in_db_status0_exact_oid": 0,
        "accepted_success_in_db_status0_diff_oid": 0,
        "accepted_success_in_db_status4": 0,
        "accepted_success_missing_in_db": 0,
        "accepted_pending": 0,
        "accepted_pending_in_db_status0": 0,
        "accepted_pending_in_db_status4": 0,
        "accepted_pending_missing_in_db": 0,
        "explicit_rejected": 0,
        "explicit_rejected_by_cat": {},
        "explicit_rejected_clean_absent": 0,
        "explicit_rejected_unexpectedly_in_db_active": 0,
        "explicit_rejected_unexpectedly_in_redis": 0,
        "uncertain": 0,
        "uncertain_by_cat": {},
        "uncertain_in_db_status0": 0,
        "uncertain_in_db_status4": 0,
        "uncertain_absent_in_db": 0,
        "uncertain_absent_in_db_but_in_redis": 0,
    }
    samples = {
        "accepted_missing_in_db": [],
        "pending_missing_in_db": [],
        "explicit_rejected_in_db": [],
        "uncertain_in_db_status0": [],
    }
    seen_uids = set()
    first_fault_err_ms = None
    last_fault_err_ms = None
    first_post_restart_ok_ms = None

    with open(events_tsv_path, "r", encoding="utf-8") as f:
        header = f.readline()
        for ln in f:
            ln = ln.strip()
            if not ln:
                continue
            uid_s, send_s, resp_s, st_s, cat, oid_s, wrote_s = ln.split("\t")
            uid, oid = int(uid_s), int(oid_s)
            resp_ms = float(resp_s)
            seen_uids.add(uid)
            counts["total_events"] += 1

            if cat == "success":
                counts["accepted_success"] += 1
                if oid in db_active_by_oid and db_active_by_oid[oid] == uid:
                    counts["accepted_success_in_db_status0_exact_oid"] += 1
                elif uid in db_active_by_uid:
                    counts["accepted_success_in_db_status0_diff_oid"] += 1
                elif oid in db_tomb_by_oid or uid in db_tomb_by_uid:
                    counts["accepted_success_in_db_status4"] += 1
                else:
                    counts["accepted_success_missing_in_db"] += 1
                    if len(samples["accepted_missing_in_db"]) < 20:
                        samples["accepted_missing_in_db"].append({"uid": uid, "oid": oid, "send_ms": float(send_s), "resp_ms": resp_ms})
            elif cat == "pending":
                counts["accepted_pending"] += 1
                if first_fault_err_ms is None and resp_ms >= 9500.0:
                    first_fault_err_ms = resp_ms
                if resp_ms >= 9500.0:
                    last_fault_err_ms = resp_ms
                if uid in db_active_by_uid:
                    counts["accepted_pending_in_db_status0"] += 1
                elif uid in db_tomb_by_uid:
                    counts["accepted_pending_in_db_status4"] += 1
                else:
                    counts["accepted_pending_missing_in_db"] += 1
                    if len(samples["pending_missing_in_db"]) < 20:
                        samples["pending_missing_in_db"].append({"uid": uid, "send_ms": float(send_s), "resp_ms": resp_ms})
            elif cat in ("unavailable", "rate_limited", "sold_out", "duplicate"):
                counts["explicit_rejected"] += 1
                counts["explicit_rejected_by_cat"][cat] = counts["explicit_rejected_by_cat"].get(cat, 0) + 1
                if first_fault_err_ms is None and resp_ms >= 9500.0:
                    first_fault_err_ms = resp_ms
                if resp_ms >= 9500.0:
                    last_fault_err_ms = resp_ms
                in_db = uid in db_active_by_uid
                in_r = uid in redis_users
                if in_db:
                    counts["explicit_rejected_unexpectedly_in_db_active"] += 1
                    if len(samples["explicit_rejected_in_db"]) < 20:
                        samples["explicit_rejected_in_db"].append({"uid": uid, "cat": cat, "send_ms": float(send_s), "resp_ms": resp_ms})
                if in_r:
                    counts["explicit_rejected_unexpectedly_in_redis"] += 1
                if not in_db and not in_r:
                    counts["explicit_rejected_clean_absent"] += 1
            else:
                # uncertain: http_other (e.g. 500), io_error, timeout, biz_other
                counts["uncertain"] += 1
                counts["uncertain_by_cat"][cat] = counts["uncertain_by_cat"].get(cat, 0) + 1
                if first_fault_err_ms is None and resp_ms >= 9500.0:
                    first_fault_err_ms = resp_ms
                if resp_ms >= 9500.0:
                    last_fault_err_ms = resp_ms
                if uid in db_active_by_uid:
                    counts["uncertain_in_db_status0"] += 1
                    if len(samples["uncertain_in_db_status0"]) < 20:
                        samples["uncertain_in_db_status0"].append({"uid": uid, "cat": cat, "oid_in_db": db_active_by_uid[uid], "send_ms": float(send_s), "resp_ms": resp_ms})
                elif uid in db_tomb_by_uid:
                    counts["uncertain_in_db_status4"] += 1
                else:
                    counts["uncertain_absent_in_db"] += 1
                    if uid in redis_users:
                        counts["uncertain_absent_in_db_but_in_redis"] += 1

    # Check unexplained extra DB orders whose userId was never dispatched
    extra_db_users = sorted(set(db_active_by_uid.keys()) - seen_uids)
    counts["unexplained_extra_db_users"] = len(extra_db_users)
    return counts, samples, first_fault_err_ms, last_fault_err_ms


def count_app_log_signatures(log_text):
    sigs = [
        "[ALERT][RATE_LIMIT_UNAVAILABLE]",
        "[SECKILL_MQ_PUBLISH_INCOMPLETE]",
        "[SECKILL_MQ_NOT_CONFIRMED]",
        "[PENDING_RECOVERY_REPUBLISH]",
        "[PENDING_RECOVERY_CLEARED]",
        "[PENDING_RECOVERY_USER_COMMITTED]",
        "[PENDING_RECOVERY_DEFER_COMPENSATION]",
        "[ALERT][SECKILL_PENDING_COMPENSATED]",
        "[ALERT][SECKILL_RECONCILE_DRIFT_DETECTED]",
        "[SECKILL_RECONCILE_REPAIRED]",
        "[ALERT][MQ_DLQ]",
        "[ALERT][SECKILL_PENDING_REPUBLISH_ERR]",
        "[ALERT][SECKILL_PENDING_RECOVERY_ERROR]",
    ]
    return {s: log_text.count(s) for s in sigs}


def run_experiment(args):
    exp = args.experiment
    repo_dir = args.repo_dir
    jar_path = pathlib.Path(repo_dir) / "target" / "voucher-engine-1.0.0.jar"
    out_dir = pathlib.Path(args.out_dir)
    if out_dir.exists() and any(out_dir.iterdir()):
        raise RuntimeError(f"Output dir non-empty (refuse to overwrite): {out_dir}")
    out_dir.mkdir(parents=True, exist_ok=True)

    run_id = datetime.datetime.now().strftime("%H%M%S")
    prefix = "ve-fault1231-a" if exp == "redis-sigkill" else "ve-fault1231-b"
    stack = FaultStack(prefix, repo_dir, jar_path, args.tools_bin_dir, run_id)

    events_proc = None
    try:
        env_meta = stack.start_stack()
        env_meta["experiment"] = exp
        env_meta["git_sha"] = run_cmd(["git", "-C", repo_dir, "rev-parse", "HEAD"]).stdout.strip()
        env_meta["started_utc"] = utc_iso()
        (out_dir / "env_manifest.json").write_text(json.dumps(env_meta, indent=2), encoding="utf-8")

        # Warmup on separate voucher 9300000 (2000 QPS x 5s = 10,000)
        print(f"[{exp}] Warmup 2000 QPS x 5s on voucher 9300000 ...", flush=True)
        w_per_b, _ = stack.seed_voucher(9300000, 30000, 16)
        w_proc = stack.launch_loadgen(9300000, 2000, 5, 10_000_000, str(out_dir), "warmup")
        w_out, w_err = w_proc.communicate()
        if w_proc.returncode != 0:
            raise RuntimeError(f"Warmup failed: {w_err}\n{w_out}")
        for _ in range(60):
            cnt = int(stack.mysql_q("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=9300000 AND status=0") or "0")
            pend = int(stack.redis_q("HLEN", "seckill:pending:9300000") or "-1")
            qmap, _, _ = stack.mq_snapshot()
            if cnt == 10000 and pend == 0 and all_9_queues_clean(qmap):
                break
            time.sleep(0.25)
        w_snap, *_ = capture_state_snapshot(stack, 9300000, 16, w_per_b, "warmup", out_dir)
        if not (w_snap["db_active_orders"] == 10000 and w_snap["redis_users_equal_db_users"] and w_snap["buckets_conserved"] and w_snap["all_9_queues_clean"]):
            raise RuntimeError(f"Warmup reconciliation failed: {w_snap}")
        print(f"[{exp}] Warmup PASS: 10,000 orders, 100% parity, 9/9 queues clean.", flush=True)
        # Clean warmup voucher keys from Redis so main voucher is isolated
        stack.redis_q("DEL", "seckill:order:9300000", "seckill:stock:9300000", "seckill:pending:9300000", "seckill:pending:retry:9300000")

        # Prepare main experiment voucher
        vid = 9300101 if exp == "redis-sigkill" else 9300201
        per_bucket, total_stock = stack.seed_voucher(vid, 200000, 16)
        target_container = stack.redis if exp == "redis-sigkill" else stack.mq

        # Capture before-fault container identity & start live docker events stream
        inspect_before = stack.inspect_container(target_container)
        (out_dir / "target_inspect_before.json").write_text(json.dumps(inspect_before, indent=2), encoding="utf-8")
        events_log_f = open(out_dir / "docker_events.log", "w", encoding="utf-8")
        events_proc = subprocess.Popen(
            ["docker", "events", "--filter", f"container={target_container}", "--format", "{{json .}}"],
            stdout=events_log_f, stderr=subprocess.STDOUT, text=True,
        )

        # Launch 2,000 QPS x 45s open-loop traffic
        rate = args.rate
        duration = args.duration
        inject_at = args.inject_at
        outage_sec = args.outage_sec
        print(f"[{exp}] Launching {rate} QPS x {duration}s open-loop traffic on voucher {vid} (inject at t={inject_at}s, outage={outage_sec}s)...", flush=True)
        ready_path = out_dir / f"{exp}_ready.txt"
        lg_proc = stack.launch_loadgen(vid, rate, duration, 500_000_000, str(out_dir), exp, groups=8, spg=64)

        # Synchronize Python monotonic clock to loadgen t0 via ready_file
        for _ in range(300):
            if ready_path.is_file() and ready_path.stat().st_size > 0:
                break
            time.sleep(0.05)
        else:
            raise RuntimeError("Loadgen ready_file timed out")
        # Account for 200ms leadNs built into FaultOpenLoopLoadGen
        t0_mono = time.monotonic() + 0.200
        milestones = {
            "t0_utc": utc_iso(),
            "inject_planned_t_s": inject_at,
            "outage_planned_s": outage_sec,
        }

        timeline = []
        stop_sampler = threading.Event()

        def sampler_loop():
            while not stop_sampler.is_set():
                t_rel = round(time.monotonic() - t0_mono, 3)
                db_a = stack.mysql_q(f"SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id={vid} AND status=0", check=False)
                db_4 = stack.mysql_q(f"SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id={vid} AND status=4", check=False)
                r_st = stack.redis_q("GET", f"seckill:stock:{vid}", check=False)
                r_p = stack.redis_q("HLEN", f"seckill:pending:{vid}", check=False)
                r_pr = stack.redis_q("HLEN", f"seckill:pending:retry:{vid}", check=False)
                qmap, _, _ = stack.mq_snapshot()
                mq_r = sum(qmap[q]["ready"] for q in ORDER_QUEUES) if all(q in qmap and qmap[q]["valid"] for q in ORDER_QUEUES) else -1
                mq_u = sum(qmap[q]["unacked"] for q in ORDER_QUEUES) if all(q in qmap and qmap[q]["valid"] for q in ORDER_QUEUES) else -1
                mq_c = sum(qmap[q]["consumers"] for q in ORDER_QUEUES) if all(q in qmap and qmap[q]["valid"] for q in ORDER_QUEUES) else -1
                timeline.append({
                    "t_rel_s": t_rel,
                    "utc": utc_iso(),
                    "db_status0": int(db_a) if db_a.isdigit() else -1,
                    "db_status4": int(db_4) if db_4.isdigit() else -1,
                    "redis_stock": int(r_st) if r_st.lstrip("-").isdigit() else -1,
                    "redis_pending": int(r_p) if r_p.isdigit() else -1,
                    "redis_pending_retry": int(r_pr) if r_pr.isdigit() else -1,
                    "mq_order_ready": mq_r,
                    "mq_order_unacked": mq_u,
                    "mq_order_consumers": mq_c,
                })
                stop_sampler.wait(0.5)

        sampler_th = threading.Thread(target=sampler_loop, daemon=True)
        sampler_th.start()

        # Wait until t = inject_at
        while time.monotonic() - t0_mono < inject_at:
            time.sleep(0.05)

        # INJECT REAL FAULT: SIGKILL target container (never down -v!)
        milestones["fault_inject_start_t_s"] = round(time.monotonic() - t0_mono, 3)
        milestones["fault_inject_start_utc"] = utc_iso()
        print(f"[{exp}] >>> INJECTING REAL FAULT at t={milestones['fault_inject_start_t_s']}s: docker kill -s SIGKILL {target_container}", flush=True)
        run_cmd(["docker", "kill", "-s", "SIGKILL", target_container])
        for _ in range(100):
            running = run_cmd(["docker", "inspect", "-f", "{{.State.Running}}", target_container], check=False).stdout.strip()
            if running == "false":
                break
            time.sleep(0.05)
        milestones["fault_dead_confirmed_t_s"] = round(time.monotonic() - t0_mono, 3)
        milestones["fault_dead_confirmed_utc"] = utc_iso()
        inspect_dead = stack.inspect_container(target_container)
        (out_dir / "target_inspect_dead.json").write_text(json.dumps(inspect_dead, indent=2), encoding="utf-8")
        print(f"[{exp}] >>> Target dead confirmed at t={milestones['fault_dead_confirmed_t_s']}s (ExitCode={inspect_dead.get('state', {}).get('ExitCode')})", flush=True)

        # Keep middleware down for outage_sec
        dead_mono = time.monotonic()
        while time.monotonic() - dead_mono < outage_sec:
            time.sleep(0.1)

        # RESTART SAME ORIGINAL CONTAINER + ORIGINAL VOLUME
        milestones["restart_cmd_start_t_s"] = round(time.monotonic() - t0_mono, 3)
        milestones["restart_cmd_start_utc"] = utc_iso()
        print(f"[{exp}] >>> RESTARTING ORIGINAL CONTAINER at t={milestones['restart_cmd_start_t_s']}s: docker start {target_container}", flush=True)
        run_cmd(["docker", "start", target_container])

        # Wait until middleware itself responds healthy
        if exp == "redis-sigkill":
            for _ in range(120):
                r = stack.dexec(stack.redis, ["redis-cli", "-h", "127.0.0.1", "-p", "6379", "ping"], check=False)
                if r.returncode == 0 and "PONG" in r.stdout:
                    break
                time.sleep(0.1)
            else:
                raise RuntimeError("Redis failed to come back healthy after docker start")
        else:
            for _ in range(180):
                r = stack.dexec(stack.mq, ["sh", "-c", "rabbitmq-diagnostics -q check_running && wget -q -T 2 -O- http://guest:guest@127.0.0.1:15672/api/overview >/dev/null"], check=False)
                if r.returncode == 0:
                    break
                time.sleep(0.25)
            else:
                raise RuntimeError("RabbitMQ failed to come back healthy after docker start")

        milestones["middleware_healthy_t_s"] = round(time.monotonic() - t0_mono, 3)
        milestones["middleware_healthy_utc"] = utc_iso()
        inspect_after = stack.inspect_container(target_container)
        (out_dir / "target_inspect_after.json").write_text(json.dumps(inspect_after, indent=2), encoding="utf-8")
        same_container_id = (inspect_before.get("id") == inspect_dead.get("id") == inspect_after.get("id"))
        same_mounts = (inspect_before.get("mounts") == inspect_after.get("mounts"))
        print(f"[{exp}] >>> Middleware healthy at t={milestones['middleware_healthy_t_s']}s (same_id={same_container_id}, same_mounts={same_mounts})", flush=True)

        # Wait for remaining open-loop traffic to complete
        lg_out, lg_err = lg_proc.communicate()
        milestones["loadgen_finished_t_s"] = round(time.monotonic() - t0_mono, 3)
        milestones["loadgen_finished_utc"] = utc_iso()
        if lg_proc.returncode != 0:
            raise RuntimeError(f"Loadgen failed (rc={lg_proc.returncode}): {lg_err}\n{lg_out}")
        print(f"[{exp}] Open-loop traffic finished at t={milestones['loadgen_finished_t_s']}s; waiting for Pending + MQ drain ...", flush=True)

        # Phase 1 post-traffic wait: wait for Pending == 0, Retry == 0, and all 9 MQ queues clean (up to 240s)
        drain_deadline = time.monotonic() + 240.0
        drain_converged_t_s = None
        while time.monotonic() < drain_deadline:
            pend = int(stack.redis_q("HLEN", f"seckill:pending:{vid}", check=False) or "-1")
            retry = int(stack.redis_q("HLEN", f"seckill:pending:retry:{vid}", check=False) or "-1")
            qmap, _, _ = stack.mq_snapshot()
            if pend == 0 and retry == 0 and all_9_queues_clean(qmap):
                drain_converged_t_s = round(time.monotonic() - t0_mono, 3)
                break
            time.sleep(0.5)
        milestones["drain_converged_t_s"] = drain_converged_t_s
        milestones["drain_converged_utc"] = utc_iso()
        print(f"[{exp}] Phase 1 drain snapshot at t={round(time.monotonic() - t0_mono, 3)}s (drain_converged_t_s={drain_converged_t_s})", flush=True)

        # Snapshot 1: immediately after drain (captures raw Redis AOF everysec drift BEFORE quiescent 30s reconcile if any!)
        snap_before_recon, *_ = capture_state_snapshot(stack, vid, 16, per_bucket, "post_drain_before_reconcile", out_dir)
        print(
            f"[{exp}] Snapshot 1 (pre-reconcile): db_status0={snap_before_recon['db_active_orders']}, "
            f"db_status4={snap_before_recon['db_tombstone_status4_orders']}, "
            f"redis_stock={snap_before_recon['redis_stock']}, db_stock={snap_before_recon['db_stock_sum']} "
            f"(gap={snap_before_recon['redis_stock_minus_db_stock']}), "
            f"db_only_users={snap_before_recon['db_only_users_count']}, redis_only_users={snap_before_recon['redis_only_users_count']}, "
            f"pending={snap_before_recon['redis_pending']}, queues_clean={snap_before_recon['all_9_queues_clean']}",
            flush=True,
        )

        # Phase 2 post-traffic wait: allow automatic SeckillReconciliationTask (fixed-delay 30s + quiescence 6s) to run naturally!
        need_reconcile_wait = (
            not snap_before_recon["redis_users_equal_db_users"]
            or not snap_before_recon["redis_stock_equal_db_stock"]
            or not snap_before_recon["all_9_queues_clean"]
            or snap_before_recon["redis_pending"] != 0
        )
        if need_reconcile_wait:
            print(f"[{exp}] Drift/pending present at Snapshot 1; waiting up to 75s for automatic SeckillReconciliationTask cycle ...", flush=True)
            recon_deadline = time.monotonic() + 75.0
            while time.monotonic() < recon_deadline:
                r_st = int(stack.redis_q("GET", f"seckill:stock:{vid}", check=False) or "-999999")
                db_st = int(stack.mysql_q(f"SELECT COALESCE(SUM(stock),0) FROM tb_voucher_stock_bucket WHERE voucher_id={vid}", check=False) or "-1")
                r_u = int(stack.redis_q("SCARD", f"seckill:order:{vid}", check=False) or "-1")
                db_u = int(stack.mysql_q(f"SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id={vid} AND status=0", check=False) or "-1")
                pend = int(stack.redis_q("HLEN", f"seckill:pending:{vid}", check=False) or "-1")
                qmap, _, _ = stack.mq_snapshot()
                if r_st == db_st and r_u == db_u and pend == 0 and all_9_queues_clean(qmap):
                    milestones["auto_reconcile_converged_t_s"] = round(time.monotonic() - t0_mono, 3)
                    milestones["auto_reconcile_converged_utc"] = utc_iso()
                    break
                time.sleep(1.0)
        else:
            milestones["auto_reconcile_converged_t_s"] = drain_converged_t_s
            milestones["auto_reconcile_converged_utc"] = utc_iso()

        stop_sampler.set()
        sampler_th.join(timeout=5.0)

        # Snapshot 2: Final state after drain + automatic quiescent reconciliation
        snap_final, db_a_uid, db_a_oid, db_t_uid, db_t_oid, r_users = capture_state_snapshot(
            stack, vid, 16, per_bucket, "final", out_dir
        )

        # Save full container logs & Redis AOF stat
        app_log = run_cmd(["docker", "logs", stack.app], check=False)
        app_log_txt = app_log.stdout + "\n" + app_log.stderr
        (out_dir / "app.log").write_text(app_log_txt, encoding="utf-8")
        redis_log = run_cmd(["docker", "logs", stack.redis], check=False)
        (out_dir / "redis.log").write_text(redis_log.stdout + "\n" + redis_log.stderr, encoding="utf-8")
        mq_log = run_cmd(["docker", "logs", stack.mq], check=False)
        (out_dir / "mq.log").write_text(mq_log.stdout + "\n" + mq_log.stderr, encoding="utf-8")
        aof_ls = stack.dexec(stack.redis, ["sh", "-c", "ls -la /data /data/appendonlydir 2>/dev/null || true"], check=False).stdout
        (out_dir / "redis_data_dir.txt").write_text(aof_ls, encoding="utf-8")

        # Save timeline JSONL
        (out_dir / "timeline.jsonl").write_text(
            "\n".join(json.dumps(row, ensure_ascii=False) for row in timeline) + "\n", encoding="utf-8"
        )

        # Per-request 1-to-1 reconciliation
        loadgen = json.loads((out_dir / f"{exp}_loadgen.json").read_text(encoding="utf-8"))
        per_req, per_req_samples, first_err_ms, last_err_ms = reconcile_per_request(
            out_dir / f"{exp}_events.tsv", db_a_uid, db_a_oid, db_t_uid, db_t_oid, r_users
        )
        log_sigs = count_app_log_signatures(app_log_txt)

        # Derive exact recovery latency from per-second arrays
        per_sec_acc = loadgen["per_sec_accepted"]
        pre_fault_ok_secs = sum(1 for x in per_sec_acc[:max(1, int(inject_at) - 1)] if x >= int(rate * 0.8))
        post_restart_sec_idx = int(math.ceil(milestones["restart_cmd_start_t_s"]))
        first_post_restart_full_sec = next(
            (i for i in range(post_restart_sec_idx, len(per_sec_acc)) if per_sec_acc[i] >= int(rate * 0.8)), None
        )
        # First individual HTTP 200 accepted after restart_cmd_start_t_s
        restart_ms = milestones["restart_cmd_start_t_s"] * 1000.0
        first_post_restart_ok_ms = None
        with open(out_dir / f"{exp}_events.tsv", "r", encoding="utf-8") as ef:
            ef.readline()
            for ln in ef:
                parts = ln.strip().split("\t")
                if len(parts) >= 5 and parts[4] == "success":
                    tms = float(parts[2])
                    if tms >= restart_ms:
                        if first_post_restart_ok_ms is None or tms < first_post_restart_ok_ms:
                            first_post_restart_ok_ms = tms

        dlq_published = (snap_final["mq_stats"].get("order.dlq.queue") or {}).get("publish", 0)
        dlq_alerts = log_sigs.get("[ALERT][MQ_DLQ]", 0)

        # Honest Verdict evaluation
        fault_hit_ok = (
            same_container_id
            and same_mounts
            and inspect_dead.get("state", {}).get("Running") is False
            and pre_fault_ok_secs >= 5
            and first_post_restart_full_sec is not None
        )
        if exp == "redis-sigkill":
            fault_hit_ok = fault_hit_ok and (per_req["explicit_rejected"] > 0 or per_req["uncertain"] > 0)
        else:
            fault_hit_ok = fault_hit_ok and (per_req["accepted_pending"] > 0 or log_sigs.get("[SECKILL_MQ_PUBLISH_INCOMPLETE]", 0) > 0)

        integrity_failures = []
        if per_req["accepted_success_missing_in_db"] > 0:
            integrity_failures.append(f"accepted_success_missing_in_db={per_req['accepted_success_missing_in_db']}")
        if per_req["accepted_pending_missing_in_db"] > 0:
            integrity_failures.append(f"accepted_pending_missing_in_db={per_req['accepted_pending_missing_in_db']}")
        if per_req["explicit_rejected_unexpectedly_in_db_active"] > 0:
            integrity_failures.append(f"explicit_rejected_unexpectedly_in_db_active={per_req['explicit_rejected_unexpectedly_in_db_active']}")
        if per_req["explicit_rejected_unexpectedly_in_redis"] > 0:
            integrity_failures.append(f"explicit_rejected_unexpectedly_in_redis={per_req['explicit_rejected_unexpectedly_in_redis']}")
        if per_req["uncertain_absent_in_db_but_in_redis"] > 0:
            integrity_failures.append(f"uncertain_absent_in_db_but_in_redis={per_req['uncertain_absent_in_db_but_in_redis']}")
        if per_req["unexplained_extra_db_users"] > 0:
            integrity_failures.append(f"unexplained_extra_db_users={per_req['unexplained_extra_db_users']}")
        if snap_final["dup_db_active_user_voucher"] > 0:
            integrity_failures.append(f"dup_db_active_user_voucher={snap_final['dup_db_active_user_voucher']}")
        if not snap_final["buckets_conserved"]:
            integrity_failures.append("buckets_not_conserved")
        if not snap_final["redis_users_equal_db_users"]:
            integrity_failures.append(f"redis_users_mismatch(db_only={snap_final['db_only_users_count']},redis_only={snap_final['redis_only_users_count']})")
        if not snap_final["redis_stock_equal_db_stock"]:
            integrity_failures.append(f"redis_stock_mismatch(gap={snap_final['redis_stock_minus_db_stock']})")
        if snap_final["redis_pending"] != 0 or snap_final["redis_pending_retry"] != 0:
            integrity_failures.append(f"pending_not_empty(pending={snap_final['redis_pending']},retry={snap_final['redis_pending_retry']})")
        if not snap_final["all_9_queues_clean"]:
            integrity_failures.append("mq_9_queues_not_clean")
        if dlq_published > 0 or dlq_alerts > 0:
            integrity_failures.append(f"dlq_non_zero(published={dlq_published},alerts={dlq_alerts})")
        if snap_final["pending_local_messages"] > 0:
            integrity_failures.append(f"pending_local_messages={snap_final['pending_local_messages']}")

        if not fault_hit_ok:
            verdict = "INCONCLUSIVE"
        elif integrity_failures:
            verdict = "FAIL"
        else:
            verdict = "PASS"

        summary = {
            "task_id": "VOUCHER-REAL-FAULTS-1231",
            "experiment": exp,
            "verdict": verdict,
            "fault_hit_ok": fault_hit_ok,
            "integrity_failures": integrity_failures,
            "git_sha": env_meta["git_sha"],
            "jar_sha256": env_meta["app_config"]["jar_sha256"],
            "target_container": target_container,
            "same_container_id_restarted": same_container_id,
            "same_volume_mounts_preserved": same_mounts,
            "dead_exit_code": inspect_dead.get("state", {}).get("ExitCode"),
            "milestones": milestones,
            "recovery_timing": {
                "first_fault_err_t_s": round(first_err_ms / 1000.0, 3) if first_err_ms is not None else None,
                "last_fault_err_t_s": round(last_err_ms / 1000.0, 3) if last_err_ms is not None else None,
                "first_post_restart_http200_t_s": round(first_post_restart_ok_ms / 1000.0, 3) if first_post_restart_ok_ms is not None else None,
                "http200_recovery_after_start_s": round((first_post_restart_ok_ms / 1000.0) - milestones["restart_cmd_start_t_s"], 3) if first_post_restart_ok_ms is not None else None,
                "first_post_restart_80pct_qps_sec_idx": first_post_restart_full_sec,
                "pre_fault_steady_80pct_secs": pre_fault_ok_secs,
                "drain_after_loadgen_end_s": round(drain_converged_t_s - milestones["loadgen_finished_t_s"], 3) if drain_converged_t_s is not None else None,
                "full_convergence_after_loadgen_end_s": round(milestones["auto_reconcile_converged_t_s"] - milestones["loadgen_finished_t_s"], 3) if milestones.get("auto_reconcile_converged_t_s") is not None else None,
            },
            "loadgen_summary": {
                "target_qps": loadgen["target_qps"],
                "duration_sec": loadgen["duration_sec"],
                "planned_slots": loadgen["planned_slots"],
                "dispatched_total": loadgen["dispatched_total"],
                "unissued_slots": loadgen["unissued_slots"],
                "written_total": loadgen["written_total"],
                "cats": loadgen["cats"],
                "dispatch_delay_ms": loadgen["dispatch_delay_ms"],
                "http_resp_ms": loadgen["http_resp_ms"],
                "per_sec_written": loadgen["per_sec_written"],
                "per_sec_accepted": loadgen["per_sec_accepted"],
                "per_sec_pending": loadgen["per_sec_pending"],
                "per_sec_unavailable": loadgen["per_sec_unavailable"],
                "per_sec_other_err": loadgen["per_sec_other_err"],
            },
            "per_request_reconciliation": per_req,
            "per_request_anomalies_sample": per_req_samples,
            "snapshot_post_drain_before_reconcile": snap_before_recon,
            "snapshot_final": snap_final,
            "app_log_signatures": log_sigs,
            "dlq_check": {"mq_dlq_published": dlq_published, "app_dlq_alert_logs": dlq_alerts},
            "volumes_preserved_not_deleted": env_meta["volumes"],
        }
        (out_dir / "verdict.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

        # Stop docker events watcher cleanly before hashing
        if events_proc is not None:
            events_proc.terminate()
            try:
                events_proc.wait(timeout=3)
            except Exception:
                events_proc.kill()
            events_log_f.close()
            events_proc = None

        # Write SHA256SUMS.txt
        lines = []
        for p in sorted(out_dir.rglob("*")):
            if p.is_file() and p.name != "SHA256SUMS.txt":
                lines.append(f"{sha256_file(p)}  {p.relative_to(out_dir).as_posix()}")
        (out_dir / "SHA256SUMS.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")

        print(f"=== [{exp}] FINAL VERDICT: {verdict} (failures={integrity_failures}, files={len(lines)}) ===", flush=True)
        return 0 if verdict == "PASS" else 1
    finally:
        if events_proc is not None:
            try:
                events_proc.terminate()
                events_proc.wait(timeout=3)
            except Exception:
                pass
        # Always remove only our containers; NEVER delete data volumes (`no down -v`)
        stack.remove_containers_only()


def main():
    p = argparse.ArgumentParser(description="VOUCHER-REAL-FAULTS-1231: Real Redis SIGKILL & RabbitMQ Stop Recovery Harness")
    p.add_argument("--experiment", choices=["redis-sigkill", "rabbitmq-stop"], required=True)
    p.add_argument("--out-dir", required=True)
    p.add_argument("--repo-dir", default=".")  # sanitized default for public report branch
    p.add_argument("--tools-bin-dir", default="/tmp/ve-fault1231-tools")
    p.add_argument("--rate", type=int, default=2000)
    p.add_argument("--duration", type=int, default=45)
    p.add_argument("--inject-at", type=float, default=10.0)
    p.add_argument("--outage-sec", type=float, default=8.0)
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()

    jar = pathlib.Path(args.repo_dir) / "target" / "voucher-engine-1.0.0.jar"
    if not jar.is_file():
        print(f"ERROR: missing JAR {jar}", file=sys.stderr)
        return 2
    if args.dry_run:
        print(json.dumps({
            "dry_run": True,
            "experiment": args.experiment,
            "repo_dir": args.repo_dir,
            "jar_sha256": sha256_file(jar),
            "rate": args.rate,
            "duration": args.duration,
            "inject_at": args.inject_at,
            "outage_sec": args.outage_sec,
            "out_dir": args.out_dir,
        }, indent=2))
        return 0
    return run_experiment(args)


if __name__ == "__main__":
    sys.exit(main())
