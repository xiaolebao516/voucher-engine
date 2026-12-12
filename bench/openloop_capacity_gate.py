#!/usr/bin/env python3
"""Offline open-loop (fixed-arrival-rate) capacity experiment packager & raw-evidence gate.

Strictly offline: no Docker API, no subprocess launch, no network I/O, no host
mutation, no fault injection, no vulnerability reproduction, no arbitrary target.

Subcommands:
  prepare      Generate a runnable isolated EE317 directory (compose.json,
               aligned schema.sql, mq_audit.py, pinned client & null_server,
               manifest.json, COMMANDS.txt) supporting E0 and Issue #4
               overall-gain / minimal batch-size comparisons.
  before-gate  Verify environment.json + raw before-{db,redis,mq,metrics} -> before.ok.
  calib-gate   Verify raw null_server multi-process client outputs -> calib_verdict.json + calib.ok.
  verify-step  Verify one step strictly from raw files (requires calib.ok + before.ok +
               raw client_p*.json + confirmed/uncertain/failed + before/after DB/Redis/MQ/metrics +
               1s inject_samples.jsonl + timing.json) -> step_verdict.json.
  summarize    Aggregate evaluated step_verdict.json files into a ladder summary.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import secrets
import shutil
import sys
from pathlib import Path
from typing import Any

PINNED_BUSINESS_SHA = "a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf"
PINNED_JAR_SHA256 = "347c2082a35796c3d3ad7fecc10eea768c523b31fccd0b3052d37edf185d0fb9"
PINNED_TARGET_HOST = "cap-openloop-app"
PINNED_TARGET_PORT = 8081
PINNED_NULL_HOST = "cap-openloop-null"
PINNED_NULL_PORT = 8099

PINNED_IMAGES = {
    "mysql": "7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b",
    "redis": "7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe",
    "rabbitmq": "606d8c0d6b3c18d1da9afc53bc7cdb2a8d5486df91b5a9830e9e07626c9ae281",
    "app": "d5ba8a33c5ed157816c148ec3010926438430d197cd435324c9ef17fd86df75f",
    "python": "2f17fc044b579bab302c2e8054d3a686e2cb9a83de48e70534b94cd8ebbe06a9",
}

REQUIRED_QUEUES = (
    "order.create.queue",
    "order.delay.queue",
    "order.retry.5s.queue",
    "order.retry.30s.queue",
    "order.dlq.queue",
    "order.timeout.dlq",
)

INITIAL_STOCK = 1_000_000
BUCKET_COUNT = 16
STOCK_PER_BUCKET = INITIAL_STOCK // BUCKET_COUNT

DEFAULT_LADDER_QPS = (2000, 4000, 5000, 6000, 7000, 8000, 10000, 12000)
MAX_LADDER_QPS = 12000
STEP_DURATION_SEC = 30

# Candidate experimental thresholds (NOT owner-approved SLA)
MIN_SEND_RATE_RATIO = 0.98
MAX_CLIENT_DELAY_P99_MS = 20.0
MAX_LANE_UTILIZATION = 0.85
MAX_CLIENT_CPU_PCT = 75.0
MAX_CLIENT_EVENT_LOOP_P99_MS = 15.0

NULL_MIN_SEND_RATE_RATIO = 0.99
NULL_MAX_CLIENT_DELAY_P99_MS = 10.0

SAFE_MIN_ACCEPT_RATIO = 0.99
SAFE_MAX_ERROR_RATE = 0.001
SAFE_MIN_PERSIST_TO_ACCEPT_RATIO = 0.98
SAFE_MAX_DRAIN_SEC = 2.0
SAFE_MAX_E2E_P95_MS = 25.0
SAFE_MAX_E2E_P99_MS = 50.0

CLIFF_MIN_ACCEPT_RATIO = 0.95
CLIFF_MAX_ERROR_RATE = 0.01
CLIFF_MAX_E2E_P99_MS = 200.0
CLIFF_MAX_DRAIN_SEC = 30.0
CLIFF_MAX_BACKLOG_SLOPE = 500.0

MQ_AUDIT_SCRIPT = '''#!/usr/bin/env python3
import base64, json, os, urllib.parse, urllib.request

QUEUES = [
    "order.create.queue",
    "order.delay.queue",
    "order.retry.5s.queue",
    "order.retry.30s.queue",
    "order.dlq.queue",
    "order.timeout.dlq",
]

vhost = urllib.parse.quote("capopen", safe="")
pw = os.environ["CAP_MQ_PASSWORD"]
auth = base64.b64encode(f"capopen:{pw}".encode("utf-8")).decode("ascii")
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
out = {}
for q in QUEUES:
    url = f"http://rabbitmq:15672/api/queues/{vhost}/{urllib.parse.quote(q, safe='')}"
    req = urllib.request.Request(url, headers={"Authorization": f"Basic {auth}"})
    with opener.open(req, timeout=10) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    out[q] = {
        "messages": int(data.get("messages", 0)),
        "messages_ready": int(data.get("messages_ready", 0)),
        "messages_unacknowledged": int(data.get("messages_unacknowledged", 0)),
        "consumers": int(data.get("consumers", 0)),
    }
print(json.dumps(out, indent=2, sort_keys=True))
'''


def _is_nonneg_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool) and val >= 0


def _is_finite_nonneg(val: Any) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(val) and val >= 0


def _is_finite_pos(val: Any) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(val) and val > 0


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def validate_target_guard(host: str, port: int, mode: str = "seckill") -> None:
    """Fail-closed guard preventing arbitrary target URLs or hosts."""
    if mode == "null-calib":
        if host != PINNED_NULL_HOST or port != PINNED_NULL_PORT:
            raise ValueError(
                f"refusing unapproved null-calib target {host!r}:{port!r}; "
                f"only {PINNED_NULL_HOST}:{PINNED_NULL_PORT} is allowed"
            )
        return
    if host != PINNED_TARGET_HOST or port != PINNED_TARGET_PORT:
        raise ValueError(
            f"refusing unapproved target {host!r}:{port!r}; "
            f"only {PINNED_TARGET_HOST}:{PINNED_TARGET_PORT} is allowed"
        )


def align_synthetic_schema(init_sql_text: str, project: str, audit_password: str) -> str:
    """Rewrite original init.sql header to the one-time synthetic database voucher_cap_openloop."""
    cleaned_lines: list[str] = []
    for line in init_sql_text.splitlines():
        stripped = line.strip()
        if re.match(r"^(CREATE\s+DATABASE|DROP\s+DATABASE|USE)\b", stripped, flags=re.IGNORECASE):
            continue
        cleaned_lines.append(line)

    bucket_values = ",".join(f"(1,{i},{STOCK_PER_BUCKET})" for i in range(BUCKET_COUNT))
    ps_tables = (
        "setup_instruments",
        "setup_consumers",
        "status_by_account",
        "events_transactions_summary_by_account_by_event_name",
        "threads",
        "variables_by_thread",
        "events_transactions_current",
    )
    ps_grants = "\n".join(
        f"GRANT SELECT ON performance_schema.{t} TO 'capaudit'@'%';" for t in ps_tables
    )
    header = (
        "-- LOCAL SYNTHETIC ONLY - NEVER COMMIT\n"
        "CREATE DATABASE IF NOT EXISTS voucher_cap_openloop CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;\n"
        "USE voucher_cap_openloop;\n\n"
    )
    footer = (
        "\n\n-- Synthetic marker, uniform 16-bucket 1,000,000 stock, and read-only audit grants\n"
        "CREATE TABLE IF NOT EXISTS cap_openloop_marker (run_id VARCHAR(100) PRIMARY KEY);\n"
        f"DELETE FROM cap_openloop_marker;\n"
        f"INSERT INTO cap_openloop_marker VALUES ('{project}');\n"
        "UPDATE tb_voucher SET stock=0, stock_bucket_count=16, status=1, "
        "begin_time='2020-01-01 00:00:00', end_time='2099-12-31 23:59:59', expire_seconds=86400 WHERE id=1;\n"
        "DELETE FROM tb_voucher_stock_bucket WHERE voucher_id=1;\n"
        f"INSERT INTO tb_voucher_stock_bucket(voucher_id,bucket_id,stock) VALUES {bucket_values};\n"
        "DELETE FROM tb_voucher_order;\n"
        "DELETE FROM tb_local_message;\n"
        "DELETE FROM tb_mq_consume_log;\n"
        f"CREATE USER IF NOT EXISTS 'capaudit'@'%' IDENTIFIED BY '{audit_password}';\n"
        "GRANT SELECT ON voucher_cap_openloop.* TO 'capaudit'@'%';\n"
        f"{ps_grants}\n"
        "FLUSH PRIVILEGES;\n"
    )
    return header + "\n".join(cleaned_lines) + footer


def build_isolated_compose_spec(
    project: str,
    loadgen_image: str = "node:20-alpine",
    batch_size: int = 250,
    consumers: int = 4,
    prefetch: int = 500,
) -> dict[str, Any]:
    """Generate a sanitized, runnable isolated Compose specification (no secrets, no host ports)."""
    if not isinstance(project, str) or not project.startswith("ve-cap-openloop-"):
        raise ValueError("project name must start with 've-cap-openloop-'")
    if batch_size < 1 or consumers < 1 or prefetch < 1:
        raise ValueError("batch_size, consumers, and prefetch must be >= 1")

    net = ["isolated"]
    audit_profile = ["audit"]

    def svc(image: str, **extra: Any) -> dict[str, Any]:
        env = {"TZ": "Asia/Shanghai", **extra.pop("environment", {})}
        return {
            "image": image,
            "pull_policy": "never",
            "restart": "no",
            "networks": net,
            "environment": env,
            **extra,
        }

    recon_sql = ";".join([
        "SET TRANSACTION READ ONLY",
        "START TRANSACTION WITH CONSISTENT SNAPSHOT",
        "SELECT 'marker',run_id FROM cap_openloop_marker",
        "SELECT 'bucket',bucket_id,stock FROM tb_voucher_stock_bucket WHERE voucher_id=1 ORDER BY bucket_id",
        "SELECT 'order',id,user_id,voucher_id,stock_bucket_id,status FROM tb_voucher_order ORDER BY id",
        "SELECT 'pending',COUNT(*) FROM tb_local_message",
        "SELECT 'consume',COUNT(*) FROM tb_mq_consume_log",
        "COMMIT",
    ])

    metric_sql = ";".join([
        "SELECT 'server',VERSION(),@@global.performance_schema,@@global.time_zone,@@session.time_zone,@@global.transaction_isolation,@@session.transaction_isolation",
        "SELECT 'instrument',NAME,ENABLED,TIMED FROM performance_schema.setup_instruments WHERE NAME='transaction'",
        "SELECT 'consumer',NAME,ENABLED FROM performance_schema.setup_consumers WHERE NAME IN ('global_instrumentation','thread_instrumentation','events_transactions_current') ORDER BY NAME",
        "SELECT 'questions',COUNT(*),COALESCE(SUM(CAST(VARIABLE_VALUE AS UNSIGNED)),0) FROM performance_schema.status_by_account WHERE USER='capapp' AND VARIABLE_NAME='Questions'",
        "SELECT 'transactions',COUNT(*),COALESCE(SUM(COUNT_STAR),0) FROM performance_schema.events_transactions_summary_by_account_by_event_name WHERE USER='capapp' AND EVENT_NAME='transaction'",
        "SELECT 'app_session',t.PROCESSLIST_ID,v.VARIABLE_NAME,v.VARIABLE_VALUE FROM performance_schema.threads t JOIN performance_schema.variables_by_thread v ON v.THREAD_ID=t.THREAD_ID WHERE t.PROCESSLIST_USER='capapp' AND v.VARIABLE_NAME IN ('transaction_isolation','time_zone') ORDER BY t.PROCESSLIST_ID,v.VARIABLE_NAME",
        "SELECT 'app_transaction',t.PROCESSLIST_ID,e.EVENT_ID,e.STATE,e.ISOLATION_LEVEL,e.AUTOCOMMIT FROM performance_schema.threads t JOIN performance_schema.events_transactions_current e ON e.THREAD_ID=t.THREAD_ID WHERE t.PROCESSLIST_USER='capapp' ORDER BY t.PROCESSLIST_ID",
    ])

    audit_env = {"MYSQL_PWD": "${CAP_AUDIT_PASSWORD:?synthetic only}"}

    return {
        "name": project,
        "services": {
            "mysql": svc(
                "mysql:8.0",
                environment={
                    "MYSQL_DATABASE": "voucher_cap_openloop",
                    "MYSQL_USER": "capapp",
                    "MYSQL_PASSWORD": "${CAP_DB_PASSWORD:?synthetic only}",
                    "MYSQL_ROOT_PASSWORD": "${CAP_MYSQL_ROOT_PASSWORD:?synthetic only}",
                },
                command=[
                    "--transaction-isolation=REPEATABLE-READ",
                    "--innodb-flush-log-at-trx-commit=1",
                    "--sync-binlog=1",
                    "--innodb-buffer-pool-size=268435456",
                    "--default-time-zone=+08:00",
                    "--performance-schema=ON",
                    "--performance-schema-instrument=transaction=ON",
                    "--performance-schema-consumer-events-transactions-current=ON",
                ],
                volumes=["dbdata:/var/lib/mysql", "./schema.sql:/docker-entrypoint-initdb.d/01-cap.sql:ro"],
                healthcheck={
                    "test": ["CMD", "mysqladmin", "ping", "-h", "127.0.0.1"],
                    "interval": "2s",
                    "timeout": "3s",
                    "retries": 90,
                },
            ),
            "redis": svc(
                "redis:7-alpine",
                command=[
                    "redis-server",
                    "--appendonly",
                    "yes",
                    "--maxmemory",
                    "256mb",
                    "--maxmemory-policy",
                    "noeviction",
                ],
                volumes=["redisdata:/data"],
                healthcheck={
                    "test": ["CMD", "redis-cli", "ping"],
                    "interval": "2s",
                    "timeout": "3s",
                    "retries": 60,
                },
            ),
            "rabbitmq": svc(
                "rabbitmq:3.13-management-alpine",
                environment={
                    "RABBITMQ_DEFAULT_USER": "capopen",
                    "RABBITMQ_DEFAULT_PASS": "${CAP_MQ_PASSWORD:?synthetic only}",
                    "RABBITMQ_DEFAULT_VHOST": "capopen",
                },
                volumes=["mqdata:/var/lib/rabbitmq"],
                healthcheck={
                    "test": ["CMD", "rabbitmq-diagnostics", "-q", "ping"],
                    "interval": "3s",
                    "timeout": "5s",
                    "retries": 60,
                },
            ),
            "app": svc(
                "eclipse-temurin:17-jre",
                networks={"isolated": {"aliases": [PINNED_TARGET_HOST]}},
                depends_on={
                    "mysql": {"condition": "service_healthy"},
                    "redis": {"condition": "service_healthy"},
                    "rabbitmq": {"condition": "service_healthy"},
                },
                entrypoint=["java", "-jar", "/app/app.jar"],
                volumes=["./app.jar:/app/app.jar:ro"],
                environment={
                    "JAVA_TOOL_OPTIONS": "-Duser.timezone=Asia/Shanghai",
                    "SPRING_DATASOURCE_URL": (
                        "jdbc:mysql://mysql:3306/voucher_cap_openloop"
                        "?useSSL=false&allowPublicKeyRetrieval=true"
                        "&rewriteBatchedStatements=true&serverTimezone=Asia/Shanghai"
                    ),
                    "SPRING_DATASOURCE_USERNAME": "capapp",
                    "SPRING_DATASOURCE_PASSWORD": "${CAP_DB_PASSWORD:?synthetic only}",
                    "SPRING_DATASOURCE_HIKARI_MAXIMUM_POOL_SIZE": "10",
                    "SPRING_DATASOURCE_HIKARI_TRANSACTION_ISOLATION": "TRANSACTION_REPEATABLE_READ",
                    "SPRING_DATA_REDIS_HOST": "redis",
                    "SPRING_DATA_REDIS_PORT": "6379",
                    "SPRING_RABBITMQ_HOST": "rabbitmq",
                    "SPRING_RABBITMQ_PORT": "5672",
                    "SPRING_RABBITMQ_USERNAME": "capopen",
                    "SPRING_RABBITMQ_PASSWORD": "${CAP_MQ_PASSWORD:?synthetic only}",
                    "SPRING_RABBITMQ_VIRTUAL_HOST": "capopen",
                    "SECKILL_RATE_LIMIT_ENABLED": "false",
                    "SECKILL_ORDER_CONSUMER_CONCURRENCY": str(consumers),
                    "SECKILL_ORDER_CONSUMER_BATCH_SIZE": str(batch_size),
                    "SECKILL_ORDER_CONSUMER_PREFETCH": str(prefetch),
                    "SECKILL_ORDER_CONSUMER_RECEIVE_TIMEOUT_MS": "10",
                    "SERVER_PORT": str(PINNED_TARGET_PORT),
                },
            ),
            "null-server": svc(
                loadgen_image,
                profiles=["calib"],
                networks={"isolated": {"aliases": [PINNED_NULL_HOST]}},
                entrypoint=["node", "/work/openloop_null_server.js"],
                environment={"NULL_SERVER_PORT": str(PINNED_NULL_PORT)},
                volumes=["./openloop_null_server.js:/work/openloop_null_server.js:ro"],
            ),
            "warmup": svc(
                "python:3.12-slim",
                profiles=["setup"],
                entrypoint=[
                    "python",
                    "-c",
                    (
                        "import pathlib, urllib.request; "
                        "opener=urllib.request.build_opener(urllib.request.ProxyHandler({})); "
                        "req=urllib.request.Request('http://cap-openloop-app:8081/api/voucher/1/warmup',method='POST'); "
                        "resp=opener.open(req,timeout=10); assert resp.status==200; resp.close()"
                    ),
                ],
                volumes=["./out:/out:ro"],
            ),
            "calib-loadgen": svc(
                loadgen_image,
                profiles=["calib"],
                entrypoint=["node", "/work/openloop_client.js"],
                environment={
                    "TARGET_HOST": PINNED_NULL_HOST,
                    "TARGET_PORT": str(PINNED_NULL_PORT),
                },
                volumes=[
                    "./openloop_client.js:/work/openloop_client.js:ro",
                    "./out:/out",
                ],
            ),
            "loadgen": svc(
                loadgen_image,
                profiles=["load"],
                entrypoint=["node", "/work/openloop_client.js"],
                environment={
                    "TARGET_HOST": PINNED_TARGET_HOST,
                    "TARGET_PORT": str(PINNED_TARGET_PORT),
                },
                volumes=[
                    "./openloop_client.js:/work/openloop_client.js:ro",
                    "./out:/out",
                ],
            ),
            "db-audit": svc(
                "mysql:8.0",
                profiles=audit_profile,
                entrypoint=[
                    "mysql",
                    "--host=mysql",
                    "--user=capaudit",
                    "--database=voucher_cap_openloop",
                    "--batch",
                    "--raw",
                    "--skip-column-names",
                    "--execute",
                    recon_sql,
                ],
                environment=audit_env,
            ),
            "db-count": svc(
                "mysql:8.0",
                profiles=audit_profile,
                entrypoint=[
                    "mysql",
                    "--host=mysql",
                    "--user=capaudit",
                    "--database=voucher_cap_openloop",
                    "--batch",
                    "--raw",
                    "--skip-column-names",
                    "--execute",
                    "SELECT COUNT(*) FROM tb_voucher_order",
                ],
                environment=audit_env,
            ),
            "metrics-audit": svc(
                "mysql:8.0",
                profiles=audit_profile,
                entrypoint=[
                    "mysql",
                    "--host=mysql",
                    "--user=capaudit",
                    "--database=voucher_cap_openloop",
                    "--batch",
                    "--raw",
                    "--skip-column-names",
                    "--execute",
                    metric_sql,
                ],
                environment=audit_env,
            ),
            "redis-audit": svc(
                "redis:7-alpine",
                profiles=audit_profile,
                entrypoint=[
                    "sh",
                    "-ec",
                    (
                        "printf 'stock\\t'; redis-cli -h redis --raw GET seckill:stock:1; "
                        "printf 'aof\\t'; redis-cli -h redis --raw CONFIG GET appendonly | tail -n 1; "
                        "printf 'maxmemory\\t'; redis-cli -h redis --raw CONFIG GET maxmemory | tail -n 1; "
                        "printf 'policy\\t'; redis-cli -h redis --raw CONFIG GET maxmemory-policy | tail -n 1; "
                        "printf 'refund\\t'; redis-cli -h redis --raw SCARD seckill:refund:1; "
                        "printf 'users\\n'; redis-cli -h redis --raw SMEMBERS seckill:order:1"
                    ),
                ],
            ),
            "mq-audit": svc(
                "python:3.12-slim",
                profiles=audit_profile,
                entrypoint=["python", "/work/mq_audit.py"],
                environment={"CAP_MQ_PASSWORD": "${CAP_MQ_PASSWORD:?synthetic only}"},
                volumes=["./mq_audit.py:/work/mq_audit.py:ro"],
            ),
        },
        "networks": {"isolated": {"internal": True}},
        "volumes": {"dbdata": {}, "redisdata": {}, "mqdata": {}},
    }


def _build_operator_commands(project: str, run_dir_label: str) -> list[str]:
    dc = f"docker compose -f compose.json -p {project}"
    return [
        f"# 0. Inspect generated compose.json / manifest.json (never commit .env or schema.sql) inside {run_dir_label}",
        f"# 1. Start isolated stack & warmup (separately authorized on idle EE317):",
        f"{dc} up -d mysql redis rabbitmq app",
        f"{dc} --profile setup run --rm --no-deps warmup",
        f"# 2. Calibrate loadgen against isolated null-server BEFORE any live step (required gate):",
        f"{dc} --profile calib up -d null-server",
        f"{dc} --profile calib run --rm --no-deps calib-loadgen --mode=null-calib --rate=12000 --duration-sec=15 --procs=4 --lanes=128 --out-dir=/out/calib_12000",
        f"{dc} --profile calib stop null-server",
        f"python3 bench/openloop_capacity_gate.py calib-gate out/calib_12000",
        f"# 3. Per-step baseline capture (e.g. step_2000; fresh isolated stack per step):",
        f"mkdir -p out/step_2000",
        f"{dc} --profile audit run --rm --no-deps db-audit > out/step_2000/before-db.tsv",
        f"{dc} --profile audit run --rm --no-deps redis-audit > out/step_2000/before-redis.tsv",
        f"{dc} --profile audit run --rm --no-deps mq-audit > out/step_2000/before-mq.json",
        f"{dc} --profile audit run --rm --no-deps metrics-audit > out/step_2000/before-metrics.tsv",
        f"# Fill out/step_2000/environment.json from actual local preflight observations, then:",
        f"python3 bench/openloop_capacity_gate.py before-gate out/step_2000 --manifest manifest.json",
        f"# 4. Run one fixed-arrival-rate step while recording 1s out/step_2000/inject_samples.jsonl (db-count + mq-audit + docker stats):",
        f"{dc} --profile load run --rm --no-deps loadgen --mode=seckill --rate=2000 --duration-sec=30 --procs=4 --lanes=128 --out-dir=/out/step_2000",
        f"# 5. Poll db-count + mq-audit at 0.5s until settled, write out/step_2000/timing.json, then capture after snapshots:",
        f"{dc} --profile audit run --rm --no-deps metrics-audit > out/step_2000/after-metrics.tsv",
        f"{dc} --profile audit run --rm --no-deps db-audit > out/step_2000/after-db.tsv",
        f"{dc} --profile audit run --rm --no-deps redis-audit > out/step_2000/after-redis.tsv",
        f"{dc} --profile audit run --rm --no-deps mq-audit > out/step_2000/after-mq.json",
        f"# 6. Run offline raw-evidence gate & summarize ladder:",
        f"python3 bench/openloop_capacity_gate.py verify-step out/step_2000 --manifest manifest.json --calib out/calib_12000/calib_verdict.json",
        f"python3 bench/openloop_capacity_gate.py summarize --manifest manifest.json out/step_*/step_verdict.json",
    ]


def prepare_run_dir(
    run_dir: Path,
    project: str,
    arm: str,
    business_sha: str,
    jar_path: Path,
    init_sql_path: Path,
    expected_jar_sha256: str | None = None,
    batch_size: int = 250,
    consumers: int = 4,
    prefetch: int = 500,
    loadgen_image: str = "node:20-alpine",
) -> dict[str, Any]:
    """Package a complete, runnable isolated run directory offline (no Docker calls)."""
    if not re.fullmatch(r"[0-9a-f]{40}", business_sha):
        raise ValueError(f"business_sha must be 40-char lowercase hex, got {business_sha!r}")
    if not re.fullmatch(r"[A-Za-z0-9._-]+", arm):
        raise ValueError(f"invalid arm name {arm!r}")
    if not jar_path.is_file():
        raise FileNotFoundError(f"jar not found: {jar_path}")
    if not init_sql_path.is_file():
        raise FileNotFoundError(f"init.sql not found: {init_sql_path}")

    jar_sha = sha256_file(jar_path)
    if expected_jar_sha256 and jar_sha != expected_jar_sha256:
        raise ValueError(f"jar sha256 mismatch: got {jar_sha}, expected {expected_jar_sha256}")

    bench_dir = Path(__file__).resolve().parent
    client_src = bench_dir / "openloop_client.js"
    null_src = bench_dir / "openloop_null_server.js"
    if not client_src.is_file() or not null_src.is_file():
        raise FileNotFoundError("openloop_client.js and openloop_null_server.js must sit next to openloop_capacity_gate.py")

    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "out").mkdir(exist_ok=True)

    shutil.copy2(jar_path, run_dir / "app.jar")
    shutil.copy2(client_src, run_dir / "openloop_client.js")
    shutil.copy2(null_src, run_dir / "openloop_null_server.js")

    client_sha = sha256_file(run_dir / "openloop_client.js")
    null_sha = sha256_file(run_dir / "openloop_null_server.js")

    db_pw = secrets.token_hex(16)
    root_pw = secrets.token_hex(16)
    audit_pw = secrets.token_hex(16)
    mq_pw = secrets.token_hex(16)

    env_path = run_dir / ".env"
    env_path.write_text(
        "# LOCAL SYNTHETIC ONLY - NEVER COMMIT\n"
        f"CAP_DB_PASSWORD={db_pw}\n"
        f"CAP_MYSQL_ROOT_PASSWORD={root_pw}\n"
        f"CAP_AUDIT_PASSWORD={audit_pw}\n"
        f"CAP_MQ_PASSWORD={mq_pw}\n",
        encoding="utf-8",
    )
    os.chmod(env_path, 0o600)

    schema_text = align_synthetic_schema(init_sql_path.read_text(encoding="utf-8"), project, audit_pw)
    schema_path = run_dir / "schema.sql"
    schema_path.write_text(schema_text, encoding="utf-8")
    os.chmod(schema_path, 0o600)

    mq_audit_path = run_dir / "mq_audit.py"
    mq_audit_path.write_text(MQ_AUDIT_SCRIPT, encoding="utf-8")

    compose_spec = build_isolated_compose_spec(
        project=project,
        loadgen_image=loadgen_image,
        batch_size=batch_size,
        consumers=consumers,
        prefetch=prefetch,
    )
    compose_text = json.dumps(compose_spec, indent=2) + "\n"
    (run_dir / "compose.json").write_text(compose_text, encoding="utf-8")

    cfg_fingerprint = hashlib.sha256(
        json.dumps(
            {
                "batch_size": batch_size,
                "consumers": consumers,
                "prefetch": prefetch,
                "rate_limit_enabled": False,
                "initial_stock": INITIAL_STOCK,
                "bucket_count": BUCKET_COUNT,
                "loadgen_image": loadgen_image,
                "client_sha256": client_sha,
                "null_server_sha256": null_sha,
            },
            sort_keys=True,
        ).encode("utf-8")
    ).hexdigest()

    commands = _build_operator_commands(project, run_dir.name)
    (run_dir / "COMMANDS.txt").write_text("\n".join(commands) + "\n", encoding="utf-8")

    manifest = {
        "schema_version": "openloop-manifest-v1",
        "project": project,
        "arm": arm,
        "business_sha": business_sha,
        "jar_sha256": jar_sha,
        "client_sha256": client_sha,
        "null_server_sha256": null_sha,
        "target_host": PINNED_TARGET_HOST,
        "target_port": PINNED_TARGET_PORT,
        "null_host": PINNED_NULL_HOST,
        "null_port": PINNED_NULL_PORT,
        "rate_limit_enabled": False,
        "batch_size": batch_size,
        "consumers": consumers,
        "prefetch": prefetch,
        "initial_stock": INITIAL_STOCK,
        "bucket_count": BUCKET_COUNT,
        "stock_per_bucket": STOCK_PER_BUCKET,
        "pinned_images": PINNED_IMAGES,
        "loadgen_image": loadgen_image,
        "config_fingerprint": cfg_fingerprint,
        "operator_commands": commands,
    }
    (run_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return manifest


def parse_db_tsv(text: str) -> dict[str, Any]:
    markers: list[str] = []
    buckets: dict[int, int] = {}
    orders: list[dict[str, Any]] = []
    pending: int | None = None
    consume: int | None = None

    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        parts = line.split("\t")
        tag = parts[0]
        if tag == "marker" and len(parts) == 2:
            markers.append(parts[1])
        elif tag == "bucket" and len(parts) == 3:
            buckets[int(parts[1])] = int(parts[2])
        elif tag == "order" and len(parts) == 6:
            orders.append({
                "id": parts[1],
                "user_id": int(parts[2]),
                "voucher_id": int(parts[3]),
                "stock_bucket_id": None if parts[4] in ("NULL", "") else int(parts[4]),
                "status": int(parts[5]),
            })
        elif tag == "pending" and len(parts) == 2:
            pending = int(parts[1])
        elif tag == "consume" and len(parts) == 2:
            consume = int(parts[1])
        else:
            raise ValueError(f"unexpected db-audit TSV line: {line!r}")

    return {
        "markers": markers,
        "buckets": buckets,
        "orders": orders,
        "pending": pending,
        "consume": consume,
    }


def parse_redis_tsv(text: str) -> dict[str, Any]:
    meta: dict[str, str] = {}
    users: set[int] = set()
    in_users = False
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        if in_users:
            users.add(int(line))
            continue
        if line == "users":
            in_users = True
            continue
        if "\t" not in line:
            raise ValueError(f"unexpected redis-audit line: {line!r}")
        k, v = line.split("\t", 1)
        meta[k.strip()] = v.strip()

    if not in_users:
        raise ValueError("redis-audit output missing 'users' section")
    return {
        "stock": int(meta["stock"]) if "stock" in meta and meta["stock"] != "" else None,
        "aof": meta.get("aof"),
        "maxmemory": int(meta["maxmemory"]) if "maxmemory" in meta and meta["maxmemory"].isdigit() else None,
        "policy": meta.get("policy"),
        "refund": int(meta["refund"]) if "refund" in meta and meta["refund"].isdigit() else None,
        "users": users,
    }


def parse_mq_json(data: dict[str, Any]) -> dict[str, Any]:
    missing = [q for q in REQUIRED_QUEUES if q not in data]
    if missing:
        raise ValueError(f"mq-audit missing queues: {missing}")
    settled = True
    ready_sum = 0
    unacked_sum = 0
    for q in REQUIRED_QUEUES:
        info = data[q]
        r = int(info["messages_ready"])
        u = int(info["messages_unacknowledged"])
        m = int(info["messages"])
        ready_sum += r
        unacked_sum += u
        if r != 0 or u != 0 or m != 0:
            settled = False
    return {
        "settled": settled,
        "ready_sum": ready_sum,
        "unacked_sum": unacked_sum,
        "queues": data,
    }


def parse_metrics_tsv(text: str) -> dict[str, Any]:
    server: dict[str, str] = {}
    instruments: dict[str, str] = {}
    consumers: dict[str, str] = {}
    questions_rows = 0
    questions_sum: int | None = None
    tx_rows = 0
    tx_sum: int | None = None
    app_sessions: list[tuple[str, str, str]] = []
    app_transactions: list[tuple[str, str, str, str, str]] = []

    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        parts = line.split("\t")
        tag = parts[0]
        if tag == "server" and len(parts) >= 7:
            server = {
                "version": parts[1],
                "performance_schema": parts[2],
                "global_time_zone": parts[3],
                "session_time_zone": parts[4],
                "global_isolation": parts[5],
                "session_isolation": parts[6],
            }
        elif tag == "instrument" and len(parts) >= 4:
            instruments[parts[1]] = parts[2]
        elif tag == "consumer" and len(parts) >= 3:
            consumers[parts[1]] = parts[2]
        elif tag == "questions" and len(parts) >= 3:
            questions_rows = int(parts[1])
            questions_sum = int(parts[2])
        elif tag == "transactions" and len(parts) >= 3:
            tx_rows = int(parts[1])
            tx_sum = int(parts[2])
        elif tag == "app_session" and len(parts) >= 4:
            app_sessions.append((parts[1], parts[2], parts[3]))
        elif tag == "app_transaction" and len(parts) >= 6:
            app_transactions.append((parts[1], parts[2], parts[3], parts[4], parts[5]))

    return {
        "server": server,
        "instruments": instruments,
        "consumers": consumers,
        "questions_rows": questions_rows,
        "questions_sum": questions_sum,
        "transactions_rows": tx_rows,
        "transactions_sum": tx_sum,
        "app_sessions": app_sessions,
        "app_transactions": app_transactions,
    }


def _merge_hist_pairs(hists: list[list[list[int]]]) -> list[tuple[int, int]]:
    acc: dict[int, int] = {}
    for pairs in hists:
        for pair in pairs:
            v, c = int(pair[0]), int(pair[1])
            acc[v] = acc.get(v, 0) + c
    return sorted(acc.items())


def _hist_pct_ms(pairs: list[tuple[int, int]], p: float) -> float | None:
    total = sum(c for _, c in pairs)
    if total == 0:
        return None
    idx = min(int(total * p / 100.0), total - 1)
    cum = 0
    for v, c in pairs:
        cum += c
        if cum > idx:
            return round(v / 1000.0, 2)
    return round(pairs[-1][0] / 1000.0, 2)


def _linear_slope(xs: list[float], ys: list[float]) -> float:
    n = len(xs)
    if n < 2:
        return 0.0
    mx = sum(xs) / n
    my = sum(ys) / n
    denom = sum((x - mx) ** 2 for x in xs)
    if denom <= 0:
        return 0.0
    num = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    return num / denom


def merge_raw_client_reports(reports: list[dict[str, Any]], expected_mode: str) -> dict[str, Any]:
    """Merge multi-process openloop_client.js outputs with fail-closed completeness checks."""
    if not reports:
        raise ValueError("no client_p*.json files found")

    missing_fields: list[str] = []
    spans: list[tuple[int, int, int]] = []
    cats: dict[str, int] = {}
    total_lanes = 0
    total_max_in_flight = 0
    target_qps = 0.0
    planned_slots = 0
    dispatched_total = 0
    unissued_slots = 0
    written_total = 0
    completed_total = 0
    accepted_total = 0
    confirmed_ids_count = 0
    uncertain_count = 0
    failed_count = 0
    elapsed_vals: list[float] = []
    duration_vals: list[float] = []
    cpu_vals: list[float] = []
    el_vals: list[float] = []

    all_cd_hists: list[list[list[int]]] = []
    succ_e2e_hists: list[list[list[int]]] = []
    succ_resp_hists: list[list[list[int]]] = []
    all_e2e_hists: list[list[list[int]]] = []
    all_resp_hists: list[list[list[int]]] = []

    for idx, r in enumerate(reports):
        if r.get("mode") != expected_mode:
            raise ValueError(f"client report {idx} mode={r.get('mode')!r} != {expected_mode!r}")
        validate_target_guard(r.get("target_host", ""), int(r.get("target_port", 0)), mode=expected_mode)

        for req_num in ("client_cpu_pct", "client_event_loop_p99_ms"):
            if not _is_finite_nonneg(r.get(req_num)):
                missing_fields.append(f"proc_{r.get('proc_id', idx)}.{req_num}")
        for req_int in ("lanes", "max_in_flight", "planned_slots", "written_total", "completed_total"):
            if not _is_nonneg_int(r.get(req_int)):
                missing_fields.append(f"proc_{r.get('proc_id', idx)}.{req_int}")
        if not _is_finite_pos(r.get("elapsed_sec")) or not _is_finite_pos(r.get("target_qps")):
            missing_fields.append(f"proc_{r.get('proc_id', idx)}.elapsed_or_target_qps")

        if missing_fields:
            continue

        total_lanes += int(r["lanes"])
        total_max_in_flight += int(r["max_in_flight"])
        target_qps += float(r["target_qps"])
        planned_slots += int(r["planned_slots"])
        dispatched_total += int(r.get("dispatched_total", 0))
        unissued_slots += int(r.get("unissued_slots", 0))
        written_total += int(r["written_total"])
        completed_total += int(r["completed_total"])
        accepted_total += int(r.get("accepted_total", 0))
        confirmed_ids_count += int(r.get("confirmed_ids_count", 0))
        uncertain_count += int(r.get("uncertain_count", 0))
        failed_count += int(r.get("failed_count", 0))
        elapsed_vals.append(float(r["elapsed_sec"]))
        duration_vals.append(float(r.get("duration_sec", r["elapsed_sec"])))
        cpu_vals.append(float(r["client_cpu_pct"]))
        el_vals.append(float(r["client_event_loop_p99_ms"]))

        if r.get("user_min") is not None and r.get("user_max") is not None:
            spans.append((int(r["user_min"]), int(r["user_max"]), int(r.get("proc_id", idx))))

        for k, v in (r.get("cats") or {}).items():
            cats[k] = cats.get(k, 0) + int(v)

        ah = r.get("all_hist") or {}
        if ah.get("client_delay"):
            all_cd_hists.append(ah["client_delay"])
        if ah.get("e2e"):
            all_e2e_hists.append(ah["e2e"])
        if ah.get("resp"):
            all_resp_hists.append(ah["resp"])

        succ = (r.get("by_cat") or {}).get("success") or {}
        sh = succ.get("hist") or {}
        if sh.get("e2e"):
            succ_e2e_hists.append(sh["e2e"])
        if sh.get("resp"):
            succ_resp_hists.append(sh["resp"])

    if missing_fields:
        return {"missing_fields": missing_fields}

    spans.sort()
    overlaps: list[tuple[int, int]] = []
    for i in range(len(spans) - 1):
        if spans[i][1] >= spans[i + 1][0]:
            overlaps.append((spans[i][2], spans[i + 1][2]))

    cd_merged = _merge_hist_pairs(all_cd_hists)
    e2e_merged = _merge_hist_pairs(succ_e2e_hists or all_e2e_hists)
    resp_merged = _merge_hist_pairs(succ_resp_hists or all_resp_hists)

    elapsed_sec = max(elapsed_vals)
    duration_sec = max(duration_vals)

    return {
        "missing_fields": [],
        "procs": len(reports),
        "target_qps": round(target_qps, 2),
        "duration_sec": round(duration_sec, 4),
        "elapsed_sec": round(elapsed_sec, 4),
        "planned_slots": planned_slots,
        "dispatched_total": dispatched_total,
        "unissued_slots": unissued_slots,
        "written_total": written_total,
        "completed_total": completed_total,
        "accepted_total": accepted_total,
        "confirmed_ids_count": confirmed_ids_count,
        "uncertain_count": uncertain_count,
        "failed_count": failed_count,
        "total_lanes": total_lanes,
        "max_in_flight": total_max_in_flight,
        "client_cpu_pct_max": max(cpu_vals),
        "client_event_loop_p99_ms_max": max(el_vals),
        "user_overlaps": overlaps,
        "cats": cats,
        "client_delay_p99_ms": _hist_pct_ms(cd_merged, 99),
        "slot_to_http_resp_p95_ms": _hist_pct_ms(e2e_merged, 95),
        "slot_to_http_resp_p99_ms": _hist_pct_ms(e2e_merged, 99),
        "http_resp_p95_ms": _hist_pct_ms(resp_merged, 95),
        "http_resp_p99_ms": _hist_pct_ms(resp_merged, 99),
    }


def _read_lines(paths: list[Path]) -> list[str]:
    out: list[str] = []
    for p in paths:
        for ln in p.read_text(encoding="utf-8").splitlines():
            s = ln.strip()
            if s:
                out.append(s)
    return out


def run_before_gate(step_dir: Path, manifest_path: Path) -> dict[str, Any]:
    """Verify environment.json and raw before-{db,redis,mq,metrics} snapshots."""
    reasons: list[str] = []
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    req_files = [
        "environment.json",
        "before-db.tsv",
        "before-redis.tsv",
        "before-mq.json",
        "before-metrics.tsv",
    ]
    for name in req_files:
        if not (step_dir / name).is_file():
            reasons.append(f"missing {name}")
    if reasons:
        return {"verdict": "INCONCLUSIVE_MISSING_EVIDENCE", "reasons": reasons}

    env = json.loads((step_dir / "environment.json").read_text(encoding="utf-8"))
    if env.get("project") != manifest["project"]:
        reasons.append("environment.project mismatch")
    if env.get("business_sha") != manifest["business_sha"]:
        reasons.append("environment.business_sha mismatch")
    if env.get("jar_sha256") != manifest["jar_sha256"]:
        reasons.append("environment.jar_sha256 mismatch")
    for flag in ("fresh_isolated", "single_app", "no_published_ports", "schema_compatibility_verified"):
        if env.get(flag) is not True:
            reasons.append(f"environment.{flag} is not True")
    if env.get("timezone") != "Asia/Shanghai":
        reasons.append("environment.timezone != Asia/Shanghai")
    if env.get("effective_isolation") != "REPEATABLE-READ":
        reasons.append("environment.effective_isolation != REPEATABLE-READ")
    for ev_key in ("isolation_evidence", "identity_evidence", "schema_evidence", "hardware_fingerprint"):
        if not isinstance(env.get(ev_key), str) or not env[ev_key].strip():
            reasons.append(f"environment.{ev_key} missing")
    img_ids = env.get("image_ids") or {}
    for k, expected in manifest.get("pinned_images", PINNED_IMAGES).items():
        actual = str(img_ids.get(k, "")).replace("sha256:", "")
        if actual != expected:
            reasons.append(f"image_ids.{k} mismatch")

    db = parse_db_tsv((step_dir / "before-db.tsv").read_text(encoding="utf-8"))
    if db["markers"] != [manifest["project"]]:
        reasons.append(f"before-db marker mismatch: {db['markers']}")
    if len(db["buckets"]) != BUCKET_COUNT or any(db["buckets"].get(i) != STOCK_PER_BUCKET for i in range(BUCKET_COUNT)):
        reasons.append("before-db buckets do not equal 16x62500")
    if db["orders"]:
        reasons.append(f"before-db already has {len(db['orders'])} orders")
    if db["pending"] != 0 or db["consume"] != 0:
        reasons.append(f"before-db residue: pending={db['pending']}, consume={db['consume']}")

    rd = parse_redis_tsv((step_dir / "before-redis.tsv").read_text(encoding="utf-8"))
    if rd["stock"] != INITIAL_STOCK:
        reasons.append(f"before-redis stock={rd['stock']} != {INITIAL_STOCK}")
    if rd["aof"] != "yes" or rd["maxmemory"] != 268435456 or rd["policy"] != "noeviction":
        reasons.append(f"before-redis config mismatch: aof={rd['aof']}, maxmemory={rd['maxmemory']}, policy={rd['policy']}")
    if rd["refund"] != 0 or rd["users"]:
        reasons.append(f"before-redis residue: refund={rd['refund']}, users={len(rd['users'])}")

    mq = parse_mq_json(json.loads((step_dir / "before-mq.json").read_text(encoding="utf-8")))
    if not mq["settled"]:
        reasons.append(f"before-mq not empty: ready={mq['ready_sum']}, unacked={mq['unacked_sum']}")

    met = parse_metrics_tsv((step_dir / "before-metrics.tsv").read_text(encoding="utf-8"))
    if met["instruments"].get("transaction") != "YES":
        reasons.append("performance_schema transaction instrument is not YES")
    for cname in ("global_instrumentation", "thread_instrumentation", "events_transactions_current"):
        if met["consumers"].get(cname) != "YES":
            reasons.append(f"performance_schema consumer {cname} is not YES")
    if met["questions_rows"] <= 0 or met["transactions_rows"] <= 0:
        reasons.append("before-metrics missing capapp account rows")
    iso_vals = {v for _, var, v in met["app_sessions"] if var == "transaction_isolation"}
    if not iso_vals or iso_vals != {"REPEATABLE-READ"}:
        reasons.append(f"before-metrics app_session transaction_isolation={sorted(iso_vals)}")

    verdict = "PASS" if not reasons else "FAIL_BEFORE_GATE"
    if verdict == "PASS":
        (step_dir / "before.ok").write_text(manifest["project"] + "\n", encoding="utf-8")
    return {"verdict": verdict, "project": manifest["project"], "reasons": reasons}


def run_calib_gate(calib_dir: Path) -> dict[str, Any]:
    """Evaluate raw null_server calibration client_p*.json files; fail-closed on missing fields."""
    client_files = sorted(calib_dir.glob("client_p*.json"))
    if not client_files:
        return {
            "verdict": "INCONCLUSIVE_MISSING_EVIDENCE",
            "reasons": ["no client_p*.json files in calibration directory"],
        }

    reports = [json.loads(p.read_text(encoding="utf-8")) for p in client_files]
    merged = merge_raw_client_reports(reports, expected_mode="null-calib")
    if merged["missing_fields"]:
        return {
            "verdict": "INCONCLUSIVE_MISSING_EVIDENCE",
            "reasons": [f"missing required client fields: {merged['missing_fields']}"],
        }

    reasons: list[str] = []
    written_qps = merged["written_total"] / merged["elapsed_sec"]
    send_rate_ratio = written_qps / merged["target_qps"]
    lane_util = merged["max_in_flight"] / merged["total_lanes"] if merged["total_lanes"] > 0 else 1.0
    cd_p99 = merged["client_delay_p99_ms"]
    if cd_p99 is None:
        return {
            "verdict": "INCONCLUSIVE_MISSING_EVIDENCE",
            "reasons": ["missing client_delay histogram in calibration output"],
        }

    if merged["user_overlaps"]:
        reasons.append(f"worker userId span overlap: {merged['user_overlaps']}")
    if merged["uncertain_count"] != 0 or merged["failed_count"] != 0:
        reasons.append(f"calib errors: uncertain={merged['uncertain_count']}, failed={merged['failed_count']}")
    if send_rate_ratio < NULL_MIN_SEND_RATE_RATIO:
        reasons.append(f"send_rate_ratio={send_rate_ratio:.4f} < {NULL_MIN_SEND_RATE_RATIO}")
    if cd_p99 > NULL_MAX_CLIENT_DELAY_P99_MS:
        reasons.append(f"client_delay_p99_ms={cd_p99:.2f} > {NULL_MAX_CLIENT_DELAY_P99_MS}")
    if lane_util >= MAX_LANE_UTILIZATION:
        reasons.append(f"lane_utilization={lane_util:.3f} >= {MAX_LANE_UTILIZATION}")
    if merged["client_cpu_pct_max"] > MAX_CLIENT_CPU_PCT:
        reasons.append(f"client_cpu_pct_max={merged['client_cpu_pct_max']:.1f} > {MAX_CLIENT_CPU_PCT}")
    if merged["client_event_loop_p99_ms_max"] > MAX_CLIENT_EVENT_LOOP_P99_MS:
        reasons.append(
            f"client_event_loop_p99_ms_max={merged['client_event_loop_p99_ms_max']:.2f} > {MAX_CLIENT_EVENT_LOOP_P99_MS}"
        )

    verdict = "PASS" if not reasons else "FAIL_CALIBRATION"
    out = {
        "verdict": verdict,
        "target_qps": merged["target_qps"],
        "written_qps": round(written_qps, 2),
        "send_rate_ratio": round(send_rate_ratio, 4),
        "client_delay_p99_ms": cd_p99,
        "slot_to_http_resp_p99_ms": merged["slot_to_http_resp_p99_ms"],
        "lane_utilization": round(lane_util, 4),
        "client_cpu_pct_max": merged["client_cpu_pct_max"],
        "client_event_loop_p99_ms_max": merged["client_event_loop_p99_ms_max"],
        "procs": merged["procs"],
        "reasons": reasons,
    }
    (calib_dir / "calib_verdict.json").write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
    if verdict == "PASS":
        (calib_dir / "calib.ok").write_text(f"PASS:{merged['target_qps']}\n", encoding="utf-8")
    return out


def _attribute_bottleneck_clue(telemetry: dict[str, Any], verdict: str) -> str:
    """Return a diagnostic clue label (NOT causal proof)."""
    if verdict == "INCONCLUSIVE_MISSING_EVIDENCE":
        return "MISSING_EVIDENCE"
    if verdict == "INVALID_CLIENT_SATURATED":
        return "CLIENT_BOUND_CLUE"
    if verdict == "SAFE":
        return "UNSATURATED"

    db_cpu = telemetry.get("db_cpu_pct_max")
    hikari_pending = telemetry.get("hikari_pending_max")
    db_lock_waits = telemetry.get("db_row_lock_waits_delta")
    backlog_max = telemetry.get("mq_backlog_max")
    redis_cpu = telemetry.get("redis_cpu_pct_max")
    app_cpu = telemetry.get("app_cpu_pct_max")
    tomcat_busy = telemetry.get("tomcat_busy_ratio_max")

    if _is_finite_nonneg(db_cpu) and db_cpu >= 80.0:
        return "DB_CPU_OR_IO_CLUE"
    if _is_finite_nonneg(hikari_pending) and hikari_pending > 0 and _is_finite_nonneg(db_lock_waits) and db_lock_waits > 0:
        return "DB_COMMIT_OR_LOCK_CLUE"
    if _is_finite_nonneg(backlog_max) and backlog_max >= 5000:
        return "MQ_CONSUMER_OR_DB_DRAIN_CLUE"
    if _is_finite_nonneg(redis_cpu) and redis_cpu >= 80.0:
        return "REDIS_CPU_CLUE"
    if (_is_finite_nonneg(app_cpu) and app_cpu >= 80.0) or (_is_finite_nonneg(tomcat_busy) and tomcat_busy >= 0.85):
        return "APP_CPU_OR_TOMCAT_CLUE"
    return "UNATTRIBUTED_INSUFFICIENT_TELEMETRY"


def _parse_inject_samples(path: Path) -> tuple[dict[str, Any], list[str]]:
    missing: list[str] = []
    samples: list[dict[str, Any]] = []
    for ln in path.read_text(encoding="utf-8").splitlines():
        s = ln.strip()
        if s:
            samples.append(json.loads(s))
    if len(samples) < 2:
        return {}, ["inject_samples.jsonl requires at least 2 samples during injection"]

    xs: list[float] = []
    backlogs: list[float] = []
    db_orders: list[int] = []
    mq_readies: list[int] = []
    mq_unackeds: list[int] = []
    accept_minus_persist: list[int] = []

    for i, row in enumerate(samples):
        if not (_is_finite_nonneg(row.get("t_sec")) and _is_nonneg_int(row.get("db_orders"))
                and _is_nonneg_int(row.get("mq_ready")) and _is_nonneg_int(row.get("mq_unacked"))):
            missing.append(f"inject_samples[{i}] missing t_sec/db_orders/mq_ready/mq_unacked")
            continue
        xs.append(float(row["t_sec"]))
        db_orders.append(int(row["db_orders"]))
        mq_readies.append(int(row["mq_ready"]))
        mq_unackeds.append(int(row["mq_unacked"]))
        backlogs.append(float(int(row["mq_ready"]) + int(row["mq_unacked"])))
        if _is_nonneg_int(row.get("accepted_cum")):
            accept_minus_persist.append(int(row["accepted_cum"]) - int(row["db_orders"]))

    if missing:
        return {}, missing

    def _max_opt(key: str) -> float | None:
        vals = [float(r[key]) for r in samples if _is_finite_nonneg(r.get(key))]
        return max(vals) if vals else None

    lock_vals = [int(r["db_row_lock_waits"]) for r in samples if _is_nonneg_int(r.get("db_row_lock_waits"))]
    lock_delta = (lock_vals[-1] - lock_vals[0]) if len(lock_vals) >= 2 and lock_vals[-1] >= lock_vals[0] else None

    persisted_per_sec: list[float] = []
    for i in range(1, len(xs)):
        dt = xs[i] - xs[i - 1]
        if dt > 0:
            persisted_per_sec.append(round((db_orders[i] - db_orders[i - 1]) / dt, 2))

    return {
        "sample_count": len(samples),
        "mq_ready_max": max(mq_readies),
        "mq_unacked_max": max(mq_unackeds),
        "mq_backlog_max": int(max(backlogs)),
        "mq_backlog_slope_per_sec": round(_linear_slope(xs, backlogs), 2),
        "inject_persisted_tps_series": persisted_per_sec,
        "accept_minus_persist_max": max(accept_minus_persist) if accept_minus_persist else None,
        "app_cpu_pct_max": _max_opt("app_cpu_pct"),
        "db_cpu_pct_max": _max_opt("db_cpu_pct"),
        "redis_cpu_pct_max": _max_opt("redis_cpu_pct"),
        "tomcat_busy_ratio_max": _max_opt("tomcat_busy_ratio"),
        "hikari_pending_max": _max_opt("hikari_pending"),
        "db_row_lock_waits_delta": lock_delta,
    }, []


def verify_step_from_raw(step_dir: Path, manifest_path: Path, calib_verdict_path: Path) -> dict[str, Any]:
    """Verify one open-loop step strictly from raw evidence files (fail-closed)."""
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    missing_reasons: list[str] = []

    if not calib_verdict_path.is_file():
        missing_reasons.append("missing calib_verdict.json (null_server calibration is a required prerequisite)")
        calib = None
    else:
        calib = json.loads(calib_verdict_path.read_text(encoding="utf-8"))
        if calib.get("verdict") != "PASS":
            missing_reasons.append(f"calibration verdict is {calib.get('verdict')!r}, not PASS")

    before_ok = step_dir / "before.ok"
    if not before_ok.is_file() or before_ok.read_text(encoding="utf-8").strip() != manifest["project"]:
        missing_reasons.append("missing or mismatched before.ok gate")

    required_files = [
        "before-db.tsv",
        "after-db.tsv",
        "before-redis.tsv",
        "after-redis.tsv",
        "before-mq.json",
        "after-mq.json",
        "before-metrics.tsv",
        "after-metrics.tsv",
        "inject_samples.jsonl",
        "timing.json",
    ]
    for name in required_files:
        if not (step_dir / name).is_file():
            missing_reasons.append(f"missing raw file {name}")

    client_files = sorted(step_dir.glob("client_p*.json"))
    confirmed_files = sorted(step_dir.glob("confirmed_p*.txt"))
    uncertain_files = sorted(step_dir.glob("uncertain_p*.txt"))
    failed_files = sorted(step_dir.glob("failed_p*.txt"))
    if not client_files:
        missing_reasons.append("missing client_p*.json")
    if len(confirmed_files) != len(client_files):
        missing_reasons.append("confirmed_p*.txt count does not match client_p*.json")
    if len(uncertain_files) != len(client_files):
        missing_reasons.append("uncertain_p*.txt count does not match client_p*.json")
    if len(failed_files) != len(client_files):
        missing_reasons.append("failed_p*.txt count does not match client_p*.json")

    if missing_reasons:
        out = {
            "verdict": "INCONCLUSIVE_MISSING_EVIDENCE",
            "should_stop_ladder": True,
            "bottleneck_clue": "MISSING_EVIDENCE",
            "bottleneck_note": "diagnostic_clue_only_not_causal_proof",
            "threshold_policy": "candidate_experimental_criteria_not_owner_approved_sla",
            "reasons": missing_reasons,
        }
        (step_dir / "step_verdict.json").write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
        return out

    reports = [json.loads(p.read_text(encoding="utf-8")) for p in client_files]
    client = merge_raw_client_reports(reports, expected_mode="seckill")
    if client["missing_fields"]:
        missing_reasons.append(f"missing required client fields: {client['missing_fields']}")

    if calib is not None and not client["missing_fields"]:
        if float(calib.get("target_qps", 0)) < float(client["target_qps"]):
            missing_reasons.append(
                f"calibration target_qps={calib.get('target_qps')} < step target_qps={client['target_qps']}"
            )

    timing = json.loads((step_dir / "timing.json").read_text(encoding="utf-8"))
    for tk in ("inject_sec", "drain_sec", "verify_wait_sec", "orders_at_inject_end"):
        if tk not in timing:
            missing_reasons.append(f"timing.json missing {tk}")
    if not missing_reasons:
        if not (
            _is_finite_pos(timing["inject_sec"])
            and _is_finite_nonneg(timing["drain_sec"])
            and _is_finite_nonneg(timing["verify_wait_sec"])
            and _is_nonneg_int(timing["orders_at_inject_end"])
        ):
            missing_reasons.append("timing.json contains invalid numeric fields")

    telemetry, sample_missing = _parse_inject_samples(step_dir / "inject_samples.jsonl")
    missing_reasons.extend(sample_missing)

    before_met = parse_metrics_tsv((step_dir / "before-metrics.tsv").read_text(encoding="utf-8"))
    after_met = parse_metrics_tsv((step_dir / "after-metrics.tsv").read_text(encoding="utf-8"))
    if (
        before_met["questions_sum"] is None
        or after_met["questions_sum"] is None
        or before_met["transactions_sum"] is None
        or after_met["transactions_sum"] is None
    ):
        missing_reasons.append("before/after-metrics.tsv missing questions or transactions counters")
    elif (
        after_met["questions_sum"] < before_met["questions_sum"]
        or after_met["transactions_sum"] < before_met["transactions_sum"]
    ):
        missing_reasons.append("performance_schema counter decreased (possible reset)")

    if missing_reasons:
        out = {
            "verdict": "INCONCLUSIVE_MISSING_EVIDENCE",
            "should_stop_ladder": True,
            "bottleneck_clue": "MISSING_EVIDENCE",
            "bottleneck_note": "diagnostic_clue_only_not_causal_proof",
            "threshold_policy": "candidate_experimental_criteria_not_owner_approved_sla",
            "reasons": missing_reasons,
        }
        (step_dir / "step_verdict.json").write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
        return out

    before_db = parse_db_tsv((step_dir / "before-db.tsv").read_text(encoding="utf-8"))
    after_db = parse_db_tsv((step_dir / "after-db.tsv").read_text(encoding="utf-8"))
    after_redis = parse_redis_tsv((step_dir / "after-redis.tsv").read_text(encoding="utf-8"))
    after_mq = parse_mq_json(json.loads((step_dir / "after-mq.json").read_text(encoding="utf-8")))

    confirmed_lines = _read_lines(confirmed_files)
    uncertain_lines = _read_lines(uncertain_files)
    failed_lines = _read_lines(failed_files)

    consistency_reasons: list[str] = []
    if client["user_overlaps"]:
        consistency_reasons.append(f"worker userId span overlap: {client['user_overlaps']}")
    if uncertain_lines or client["uncertain_count"] != 0:
        consistency_reasons.append(f"uncertain_requests={len(uncertain_lines)} != 0")

    confirmed_pairs: dict[str, int] = {}
    dup_confirmed_ids = 0
    for ln in confirmed_lines:
        parts = ln.split("\t")
        if len(parts) != 2 or not parts[0].isdigit() or not parts[1].isdigit():
            consistency_reasons.append(f"malformed confirmed line: {ln!r}")
            continue
        oid, uid = parts[0], int(parts[1])
        if oid in confirmed_pairs:
            dup_confirmed_ids += 1
        confirmed_pairs[oid] = uid
    if dup_confirmed_ids:
        consistency_reasons.append(f"duplicate confirmed order IDs: {dup_confirmed_ids}")
    if len(confirmed_pairs) != client["accepted_total"]:
        consistency_reasons.append(
            f"confirmed_ids={len(confirmed_pairs)} != accepted_total={client['accepted_total']}"
        )

    if after_db["markers"] != [manifest["project"]]:
        consistency_reasons.append(f"after-db marker mismatch: {after_db['markers']}")

    db_orders = after_db["orders"]
    persisted_orders = len(db_orders)
    db_order_map: dict[str, int] = {}
    seen_user_voucher: set[tuple[int, int]] = set()
    dup_user_voucher = 0
    bad_bucket_orders = 0
    orders_per_bucket = {b: 0 for b in range(BUCKET_COUNT)}

    for o in db_orders:
        db_order_map[o["id"]] = o["user_id"]
        uv = (o["user_id"], o["voucher_id"])
        if uv in seen_user_voucher:
            dup_user_voucher += 1
        seen_user_voucher.add(uv)
        b = o["stock_bucket_id"]
        if o["voucher_id"] != 1 or b is None or b not in orders_per_bucket:
            bad_bucket_orders += 1
        else:
            orders_per_bucket[b] += 1

    if dup_user_voucher:
        consistency_reasons.append(f"duplicate (user_id, voucher_id) in DB: {dup_user_voucher}")
    if bad_bucket_orders:
        consistency_reasons.append(f"orders with invalid voucher_id or stock_bucket_id: {bad_bucket_orders}")
    if set(confirmed_pairs.keys()) != set(db_order_map.keys()):
        missing_in_db = len(set(confirmed_pairs.keys()) - set(db_order_map.keys()))
        extra_in_db = len(set(db_order_map.keys()) - set(confirmed_pairs.keys()))
        consistency_reasons.append(
            f"confirmed_order_ids != db_order_ids (missing_in_db={missing_in_db}, extra_in_db={extra_in_db})"
        )
    else:
        user_mismatches = sum(1 for oid, uid in confirmed_pairs.items() if db_order_map.get(oid) != uid)
        if user_mismatches:
            consistency_reasons.append(f"order_id->user_id mismatches between client and DB: {user_mismatches}")

    bucket_mismatches: list[str] = []
    neg_buckets = 0
    for b in range(BUCKET_COUNT):
        before_s = before_db["buckets"].get(b)
        after_s = after_db["buckets"].get(b)
        if before_s is None or after_s is None:
            bucket_mismatches.append(f"bucket {b} missing")
            continue
        if after_s < 0:
            neg_buckets += 1
        if before_s != after_s + orders_per_bucket[b]:
            bucket_mismatches.append(
                f"bucket {b}: before={before_s} != after={after_s}+orders={orders_per_bucket[b]}"
            )
    if neg_buckets:
        consistency_reasons.append(f"negative_buckets={neg_buckets}")
    if bucket_mismatches:
        consistency_reasons.append("per_bucket_conservation_failed: " + "; ".join(bucket_mismatches[:5]))

    expected_stock = INITIAL_STOCK - persisted_orders
    after_bucket_sum = sum(after_db["buckets"].values())
    if after_bucket_sum != expected_stock:
        consistency_reasons.append(f"db_bucket_stock_sum={after_bucket_sum} != expected={expected_stock}")
    if after_redis["stock"] != expected_stock:
        consistency_reasons.append(f"redis_stock={after_redis['stock']} != expected={expected_stock}")
    if after_redis["users"] != set(db_order_map.values()):
        consistency_reasons.append(
            f"redis_users ({len(after_redis['users'])}) != db_order_users ({len(set(db_order_map.values()))})"
        )
    if after_db["pending"] != 0 or after_db["consume"] != 0 or after_redis["refund"] != 0:
        consistency_reasons.append(
            f"residue detected: pending={after_db['pending']}, consume={after_db['consume']}, refund={after_redis['refund']}"
        )
    if not after_mq["settled"]:
        consistency_reasons.append(
            f"six queues not settled: ready={after_mq['ready_sum']}, unacked={after_mq['unacked_sum']}"
        )

    target_qps = float(client["target_qps"])
    elapsed_sec = float(client["elapsed_sec"])
    inject_sec = float(timing["inject_sec"])
    drain_sec = float(timing["drain_sec"])
    verify_wait_sec = float(timing["verify_wait_sec"])
    orders_at_inject_end = int(timing["orders_at_inject_end"])

    written_qps = client["written_total"] / elapsed_sec
    accepted_qps = client["accepted_total"] / elapsed_sec
    inject_persisted_tps = orders_at_inject_end / inject_sec
    post_drain_avg_tps = persisted_orders / (inject_sec + drain_sec)

    send_rate_ratio = written_qps / target_qps
    accept_to_target_ratio = accepted_qps / target_qps
    persist_to_accept_ratio = (post_drain_avg_tps / accepted_qps) if accepted_qps > 0 else 0.0
    non_200 = client["completed_total"] - client["accepted_total"]
    error_rate = (non_200 / client["completed_total"]) if client["completed_total"] > 0 else 1.0
    lane_util = client["max_in_flight"] / client["total_lanes"] if client["total_lanes"] > 0 else 1.0

    questions_delta = after_met["questions_sum"] - before_met["questions_sum"]
    tx_delta = after_met["transactions_sum"] - before_met["transactions_sum"]
    sql_per_order = round(questions_delta / persisted_orders, 3) if persisted_orders > 0 else None
    tx_per_order = round(tx_delta / persisted_orders, 4) if persisted_orders > 0 else None

    client_reasons: list[str] = []
    cd_p99 = client["client_delay_p99_ms"]
    if cd_p99 is None:
        client_reasons.append("missing client_delay_p99_ms")
    elif cd_p99 > MAX_CLIENT_DELAY_P99_MS:
        client_reasons.append(f"client_delay_p99_ms={cd_p99:.2f} > {MAX_CLIENT_DELAY_P99_MS}")
    if send_rate_ratio < MIN_SEND_RATE_RATIO:
        client_reasons.append(f"send_rate_ratio={send_rate_ratio:.4f} < {MIN_SEND_RATE_RATIO}")
    if lane_util >= MAX_LANE_UTILIZATION:
        client_reasons.append(f"lane_utilization={lane_util:.3f} >= {MAX_LANE_UTILIZATION}")
    if client["client_cpu_pct_max"] > MAX_CLIENT_CPU_PCT:
        client_reasons.append(f"client_cpu_pct_max={client['client_cpu_pct_max']:.1f} > {MAX_CLIENT_CPU_PCT}")
    if client["client_event_loop_p99_ms_max"] > MAX_CLIENT_EVENT_LOOP_P99_MS:
        client_reasons.append(
            f"client_event_loop_p99_ms_max={client['client_event_loop_p99_ms_max']:.2f} > {MAX_CLIENT_EVENT_LOOP_P99_MS}"
        )

    e2e_p95 = client["slot_to_http_resp_p95_ms"]
    e2e_p99 = client["slot_to_http_resp_p99_ms"]
    backlog_slope = telemetry["mq_backlog_slope_per_sec"]

    cliff_reasons: list[str] = []
    if accept_to_target_ratio < CLIFF_MIN_ACCEPT_RATIO:
        cliff_reasons.append(f"accepted_qps/target_qps={accept_to_target_ratio:.4f} < {CLIFF_MIN_ACCEPT_RATIO}")
    if error_rate > CLIFF_MAX_ERROR_RATE:
        cliff_reasons.append(f"error_rate={error_rate:.4f} > {CLIFF_MAX_ERROR_RATE}")
    if e2e_p99 is not None and e2e_p99 > CLIFF_MAX_E2E_P99_MS:
        cliff_reasons.append(f"slot_to_http_resp_p99_ms={e2e_p99:.2f} > {CLIFF_MAX_E2E_P99_MS}")
    if drain_sec > CLIFF_MAX_DRAIN_SEC:
        cliff_reasons.append(f"drain_sec={drain_sec:.2f} > {CLIFF_MAX_DRAIN_SEC}")
    if backlog_slope > CLIFF_MAX_BACKLOG_SLOPE:
        cliff_reasons.append(f"mq_backlog_slope_per_sec={backlog_slope:.1f} > {CLIFF_MAX_BACKLOG_SLOPE}")

    sla_breaches: list[str] = []
    if accept_to_target_ratio < SAFE_MIN_ACCEPT_RATIO:
        sla_breaches.append(f"accepted_qps/target_qps={accept_to_target_ratio:.4f} < {SAFE_MIN_ACCEPT_RATIO}")
    if error_rate > SAFE_MAX_ERROR_RATE:
        sla_breaches.append(f"error_rate={error_rate:.4f} > {SAFE_MAX_ERROR_RATE}")
    if persist_to_accept_ratio < SAFE_MIN_PERSIST_TO_ACCEPT_RATIO:
        sla_breaches.append(
            f"post_drain_avg_tps/accepted_qps={persist_to_accept_ratio:.4f} < {SAFE_MIN_PERSIST_TO_ACCEPT_RATIO}"
        )
    if drain_sec > SAFE_MAX_DRAIN_SEC:
        sla_breaches.append(f"drain_sec={drain_sec:.2f} > {SAFE_MAX_DRAIN_SEC}")
    if e2e_p95 is not None and e2e_p95 > SAFE_MAX_E2E_P95_MS:
        sla_breaches.append(f"slot_to_http_resp_p95_ms={e2e_p95:.2f} > {SAFE_MAX_E2E_P95_MS}")
    if e2e_p99 is not None and e2e_p99 > SAFE_MAX_E2E_P99_MS:
        sla_breaches.append(f"slot_to_http_resp_p99_ms={e2e_p99:.2f} > {SAFE_MAX_E2E_P99_MS}")

    if consistency_reasons:
        verdict = "FAIL_CONSISTENCY"
        should_stop = True
        reasons = consistency_reasons
    elif client_reasons:
        verdict = "INVALID_CLIENT_SATURATED"
        should_stop = True
        reasons = client_reasons
    elif cliff_reasons:
        verdict = "SATURATED"
        should_stop = True
        reasons = cliff_reasons
    elif sla_breaches:
        verdict = "VALID_ABOVE_CANDIDATE_SLA"
        should_stop = target_qps >= MAX_LADDER_QPS
        reasons = sla_breaches
    else:
        verdict = "SAFE"
        should_stop = target_qps >= MAX_LADDER_QPS
        reasons = []

    accept_minus_persist_end = max(0, client["accepted_total"] - orders_at_inject_end)
    out = {
        "verdict": verdict,
        "should_stop_ladder": should_stop,
        "threshold_policy": "candidate_experimental_criteria_not_owner_approved_sla",
        "bottleneck_clue": _attribute_bottleneck_clue(telemetry, verdict),
        "bottleneck_note": "diagnostic_clue_only_not_causal_proof",
        "reasons": reasons,
        "arm": manifest["arm"],
        "business_sha": manifest["business_sha"],
        "jar_sha256": manifest["jar_sha256"],
        "batch_size": manifest["batch_size"],
        "consumers": manifest["consumers"],
        "calibration_ref": {
            "target_qps": calib["target_qps"],
            "send_rate_ratio": calib["send_rate_ratio"],
            "client_delay_p99_ms": calib["client_delay_p99_ms"],
        },
        "rates": {
            "planned_qps": target_qps,
            "planned_slots": client["planned_slots"],
            "unissued_slots": client["unissued_slots"],
            "written_qps": round(written_qps, 2),
            "written_total": client["written_total"],
            "written_semantics": "client_side_socket_write_finish_event_not_server_receipt",
            "send_rate_ratio": round(send_rate_ratio, 4),
            "accepted_qps": round(accepted_qps, 2),
            "accepted_total": client["accepted_total"],
            "inject_persisted_tps": round(inject_persisted_tps, 2),
            "orders_at_inject_end": orders_at_inject_end,
            "post_drain_avg_tps": round(post_drain_avg_tps, 2),
            "post_drain_tps_formula": "persisted_orders / (inject_sec + drain_sec)",
            "persisted_orders": persisted_orders,
        },
        "latency_ms": {
            "latency_semantics": "slot_to_http_response_only_not_order_persistence",
            "client_delay_p99_ms": cd_p99,
            "http_resp_p95_ms": client["http_resp_p95_ms"],
            "http_resp_p99_ms": client["http_resp_p99_ms"],
            "slot_to_http_resp_p95_ms": e2e_p95,
            "slot_to_http_resp_p99_ms": e2e_p99,
        },
        "errors": {
            "error_rate": round(error_rate, 6),
            "uncertain_count": len(uncertain_lines),
            "failed_count": len(failed_lines),
            "cats": client["cats"],
        },
        "backlog": {
            "drain_sec": drain_sec,
            "verify_wait_sec": verify_wait_sec,
            "mq_ready_max": telemetry["mq_ready_max"],
            "mq_unacked_max": telemetry["mq_unacked_max"],
            "mq_backlog_max": telemetry["mq_backlog_max"],
            "mq_backlog_slope_per_sec": backlog_slope,
            "accept_minus_persist_at_inject_end": accept_minus_persist_end,
            "accept_minus_persist_max": telemetry["accept_minus_persist_max"],
            "inject_persisted_tps_series": telemetry["inject_persisted_tps_series"],
        },
        "db_efficiency": {
            "questions_delta": questions_delta,
            "transactions_delta": tx_delta,
            "sql_per_order": sql_per_order,
            "transactions_per_order": tx_per_order,
            "note": "app_account_performance_schema_deltas_per_persisted_order",
        },
        "client_health": {
            "procs": client["procs"],
            "max_in_flight": client["max_in_flight"],
            "total_lanes": client["total_lanes"],
            "lane_utilization": round(lane_util, 4),
            "client_cpu_pct_max": client["client_cpu_pct_max"],
            "client_event_loop_p99_ms_max": client["client_event_loop_p99_ms_max"],
        },
        "reconciliation": {
            "confirmed_ids_exact_match": True if not consistency_reasons else False,
            "per_bucket_conservation": True if not bucket_mismatches and not neg_buckets else False,
            "redis_users_exact_match": after_redis["users"] == set(db_order_map.values()),
            "all_six_queues_settled": after_mq["settled"],
        },
    }
    (step_dir / "step_verdict.json").write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
    return out


def summarize_ladder(step_results: list[dict[str, Any]], manifest: dict[str, Any] | None = None) -> dict[str, Any]:
    """Summarize ladder results honestly without conflating post-drain avg with sustained capacity."""
    safe_steps = [r for r in step_results if r.get("verdict") == "SAFE"]
    valid_steps = [
        r for r in step_results if r.get("verdict") in ("SAFE", "VALID_ABOVE_CANDIDATE_SLA", "SATURATED")
    ]
    stop_step = next((r for r in step_results if r.get("should_stop_ladder")), None)

    candidate_stable_tier = max(safe_steps, key=lambda r: r["rates"]["planned_qps"], default=None)
    candidate_stable_qps = candidate_stable_tier["rates"]["planned_qps"] if candidate_stable_tier else 0
    max_accepted_qps = max((r["rates"]["accepted_qps"] for r in valid_steps), default=0.0)
    max_inject_persisted_tps = max((r["rates"]["inject_persisted_tps"] for r in valid_steps), default=0.0)
    max_post_drain_avg_tps = max((r["rates"]["post_drain_avg_tps"] for r in valid_steps), default=0.0)

    stop_verdict = stop_step["verdict"] if stop_step else "INCOMPLETE"
    hit_client_or_cap = stop_verdict == "INVALID_CLIENT_SATURATED" or (
        stop_verdict in ("SAFE", "VALID_ABOVE_CANDIDATE_SLA")
        and stop_step is not None
        and stop_step["rates"]["planned_qps"] >= MAX_LADDER_QPS
    )

    first = step_results[0] if step_results else {}
    return {
        "arm": (manifest or first).get("arm"),
        "business_sha": (manifest or first).get("business_sha", PINNED_BUSINESS_SHA),
        "jar_sha256": (manifest or first).get("jar_sha256", PINNED_JAR_SHA256),
        "batch_size": (manifest or first).get("batch_size"),
        "consumers": (manifest or first).get("consumers"),
        "threshold_policy": "candidate_experimental_criteria_not_owner_approved_sla",
        "steps_evaluated": len(step_results),
        "candidate_stable_tier_qps": candidate_stable_qps,
        "verified_lower_bound_only": hit_client_or_cap,
        "verified_lower_bound_qps": candidate_stable_qps if hit_client_or_cap else None,
        "max_accepted_qps": round(max_accepted_qps, 2),
        "max_inject_persisted_tps": round(max_inject_persisted_tps, 2),
        "max_post_drain_avg_tps": round(max_post_drain_avg_tps, 2),
        "sql_per_order_at_stable_tier": (
            candidate_stable_tier["db_efficiency"]["sql_per_order"] if candidate_stable_tier else None
        ),
        "transactions_per_order_at_stable_tier": (
            candidate_stable_tier["db_efficiency"]["transactions_per_order"] if candidate_stable_tier else None
        ),
        "stop_verdict": stop_verdict,
        "stop_bottleneck_clue": stop_step["bottleneck_clue"] if stop_step else "NONE",
        "steady_state_note": (
            "30s ladder identifies the candidate tier only; confirm sustained capacity on the key "
            "stable tier with repeated longer steady-state runs."
        ),
    }


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(prog="openloop_capacity_gate.py")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_cs = sub.add_parser("compose-spec", help="Print sanitized isolated compose.json to stdout")
    p_cs.add_argument("project")
    p_cs.add_argument("--batch-size", type=int, default=250)
    p_cs.add_argument("--consumers", type=int, default=4)
    p_cs.add_argument("--prefetch", type=int, default=500)

    p_prep = sub.add_parser("prepare", help="Package a runnable isolated run directory offline")
    p_prep.add_argument("run_dir")
    p_prep.add_argument("--project", required=True)
    p_prep.add_argument("--arm", default="p0_b250")
    p_prep.add_argument("--business-sha", default=PINNED_BUSINESS_SHA)
    p_prep.add_argument("--jar-path", required=True)
    p_prep.add_argument("--init-sql", required=True)
    p_prep.add_argument("--expected-jar-sha256", default=None)
    p_prep.add_argument("--batch-size", type=int, default=250)
    p_prep.add_argument("--consumers", type=int, default=4)
    p_prep.add_argument("--prefetch", type=int, default=500)
    p_prep.add_argument("--loadgen-image", default="node:20-alpine")

    p_bg = sub.add_parser("before-gate", help="Verify environment.json and raw before-* snapshots")
    p_bg.add_argument("step_dir")
    p_bg.add_argument("--manifest", required=True)

    p_cg = sub.add_parser("calib-gate", help="Verify raw null_server calibration outputs")
    p_cg.add_argument("calib_dir")

    p_vs = sub.add_parser("verify-step", help="Verify one step from raw evidence files")
    p_vs.add_argument("step_dir")
    p_vs.add_argument("--manifest", required=True)
    p_vs.add_argument("--calib", required=True)

    p_sum = sub.add_parser("summarize", help="Summarize evaluated step_verdict.json files")
    p_sum.add_argument("--manifest", default=None)
    p_sum.add_argument("verdicts", nargs="+")

    args = ap.parse_args(argv[1:])

    if args.cmd == "compose-spec":
        print(
            json.dumps(
                build_isolated_compose_spec(
                    args.project,
                    batch_size=args.batch_size,
                    consumers=args.consumers,
                    prefetch=args.prefetch,
                ),
                indent=2,
            )
        )
        return 0

    if args.cmd == "prepare":
        m = prepare_run_dir(
            run_dir=Path(args.run_dir),
            project=args.project,
            arm=args.arm,
            business_sha=args.business_sha,
            jar_path=Path(args.jar_path),
            init_sql_path=Path(args.init_sql),
            expected_jar_sha256=args.expected_jar_sha256,
            batch_size=args.batch_size,
            consumers=args.consumers,
            prefetch=args.prefetch,
            loadgen_image=args.loadgen_image,
        )
        print(json.dumps(m, indent=2))
        return 0

    if args.cmd == "before-gate":
        res = run_before_gate(Path(args.step_dir), Path(args.manifest))
        print(json.dumps(res, indent=2))
        return 0 if res["verdict"] == "PASS" else 1

    if args.cmd == "calib-gate":
        res = run_calib_gate(Path(args.calib_dir))
        print(json.dumps(res, indent=2))
        return 0 if res["verdict"] == "PASS" else 1

    if args.cmd == "verify-step":
        res = verify_step_from_raw(Path(args.step_dir), Path(args.manifest), Path(args.calib))
        print(json.dumps(res, indent=2))
        return 0 if res["verdict"] in ("SAFE", "VALID_ABOVE_CANDIDATE_SLA") else 1

    if args.cmd == "summarize":
        manifest = json.loads(Path(args.manifest).read_text(encoding="utf-8")) if args.manifest else None
        steps = [json.loads(Path(p).read_text(encoding="utf-8")) for p in args.verdicts]
        print(json.dumps(summarize_ladder(steps, manifest=manifest), indent=2))
        return 0

    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
