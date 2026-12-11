#!/usr/bin/env python3
"""Isolated P0 verification harness for run ve-p0v-20261211.

Review copy. Local credentials and the baseline checkout path come from the
environment. AUDIT.md and P0_REMAINING_ACCEPTANCE_PLAN.md list every difference
from the script that ran. Refuses shared container names, shared ports, and
kill-by-process-name. Original bench scripts are not invoked.
"""
from __future__ import annotations

import base64
import json
import os
import shutil
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

RUN = Path(__file__).resolve().parent
REPO = RUN.parents[1]
RUN_ID = "ve-p0v-20261211"
P0_SHA = "50c1161a1de792558b82577b7520551d72c91d63"
BASE_SHA = "86dbf35e314dcd4e128261acd76de47263ad03f4"
HTTP = "http://127.0.0.1:18081"
MQ_API = "http://127.0.0.1:25673/api"
VHOST = "p0v"
DB = "voucher_p0v"
ALLOWED = {
    "ve-p0v-mysql": "mysql:8.0",
    "ve-p0v-redis": "redis:7-alpine",
    "ve-p0v-mq": "rabbitmq:3.13-management-alpine",
    "ve-p0v-app": "eclipse-temurin:17-jre",
    "ve-p0v-probe": "python:3.12-slim",
}
PROTECTED_SHARED = ("ve-mysql", "ve-redis", "ve-mq")
BOUND: dict[str, str] = {}
PROTECTED_IDS: dict[str, str] = {}
PROBE = {"n": 0, "on": False}
HOLD = RUN / "SCENE_HOLD"
RESULTS = RUN / "results"
LOGS = RUN / "logs"
JARS = RUN / "jars"
LADDER = [16, 32, 64, 128, 256, 512, 600, 1024]
OFFICIAL_SECONDS = 20
OFFICIAL_REPS = 3
STOCK = 1_000_000
DRAIN_CAP = 600
SLOW_DRAIN_SEC = 180
BUCKETS = 16
QUEUES = [
    "order.create.queue",
    "order.dlq.queue",
    "order.timeout.dlq",
    "order.delay.queue",
    "order.retry.5s.queue",
    "order.retry.30s.queue",
]
ALWAYS_UNAVAILABLE_METRICS = [
    "host_nvme_iostat_queue_depth_and_await_ms (requires host-level privileges outside container)",
    "host_cpu_freq_thermal_and_perf_cache_misses (requires host-level perf outside container)",
    "jvm_jstat_jcmd_gc_pause_histograms (eclipse-temurin:17-jre image has no JDK jstat/jcmd; relies on /actuator/prometheus if exposed)",
    "mysql_performance_schema_per_sql_digest (not enabled in isolated compose defaults)",
]


def refuse(msg: str) -> None:
    print("REFUSED: " + msg, flush=True)
    raise SystemExit(3)


def env_required(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        refuse(f"missing {name}; see env.example and AUDIT.md")
    return value


def diag_tomcat_max_keep_alive() -> int | None:
    """Optional diagnostic-only override for verifying keep-alive close behavior.

    Unset by default (runtime defaults remain untouched). Not a fix; unset
    immediately after any isolated diagnostic check.
    """
    raw = os.environ.get("P0V_DIAG_TOMCAT_MAX_KEEP_ALIVE", "").strip()
    if not raw:
        return None
    try:
        val = int(raw)
    except ValueError:
        refuse(f"invalid P0V_DIAG_TOMCAT_MAX_KEEP_ALIVE={raw!r}; expected integer -1 or >=1")
    if val != -1 and val < 1:
        refuse(f"invalid P0V_DIAG_TOMCAT_MAX_KEEP_ALIVE={val}; expected -1 or >=1")
    return val


def base_repo() -> Path:
    return Path(env_required("P0V_BASE_REPO"))


def mq_auth_header() -> str:
    raw = f"{env_required('P0V_RABBIT_USER')}:{env_required('P0V_RABBIT_PASSWORD')}".encode()
    return "Authorization: Basic " + base64.b64encode(raw).decode("ascii")


def run(cmd, cwd=None, timeout=120, check=True, env=None):
    proc = subprocess.run(
        cmd, cwd=cwd, timeout=timeout, text=True, encoding="utf-8", errors="replace",
        capture_output=True, env=env,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(f"command failed {cmd}\n{proc.stdout}\n{proc.stderr}")
    return proc


def git(repo: Path, *args: str) -> str:
    return run(["git", "-C", str(repo), *args], timeout=60).stdout.strip()


def docker_inspect(name: str) -> dict | None:
    proc = run(["docker", "inspect", name], check=False, timeout=30)
    if proc.returncode != 0:
        return None
    data = json.loads(proc.stdout)
    return data[0] if data else None


def assert_world(require_app: bool = False) -> None:
    for name, image in PROTECTED_IDS.items():
        info = docker_inspect(name)
        if info is None or info["Id"] != image:
            refuse(f"protected container drifted: {name}")
        if info["State"]["Status"] != "running":
            refuse(f"protected container not running: {name}")
    for name, cid in BOUND.items():
        if name == "ve-p0v-app" and not require_app:
            continue
        info = docker_inspect(name)
        if info is None or info["Id"] != cid:
            refuse(f"bound container drifted: {name}")
        labels = (info["Config"].get("Labels") or {})
        if labels.get("p0v.run") != RUN_ID:
            refuse(f"label mismatch on {name}")
        if name in ALLOWED and not str(info["Config"].get("Image", "")).startswith(ALLOWED[name].split(":")[0]):
            # docker inspect Image is a sha; check RepoTags via image id separately below
            pass
    for banned in ("ve-mysql", "ve-redis", "ve-mq"):
        if docker_inspect(banned) is not None:
            refuse(f"shared container is present: {banned}")


def dexec(name: str, args: list[str], timeout=60, check=True):
    if name not in ALLOWED:
        refuse(f"container not on allowlist: {name}")
    assert_world(require_app=(name == "ve-p0v-app"))
    proc = run(["docker", "exec", name, *args], timeout=timeout, check=False)
    if check and proc.returncode != 0:
        raise RuntimeError(f"docker exec {name} {args} failed\n{proc.stderr}")
    return proc


def sql(statement: str, mutate: bool = False) -> str:
    if PROBE["on"]:
        PROBE["n"] += 1
    if mutate:
        sentinel = sql("SELECT run_id FROM p0v_sentinel WHERE id=1")
        db = sql("SELECT DATABASE()")
        if sentinel != RUN_ID or db != DB:
            refuse(f"refusing SQL on sentinel={sentinel!r} db={db!r}")
    proc = dexec(
        "ve-p0v-mysql",
        [
            "mysql",
            "-u" + env_required("P0V_MYSQL_USER"),
            "-p" + env_required("P0V_MYSQL_PASSWORD"),
            "-N", "-D", DB, "-e", statement,
        ],
        timeout=180,
    )
    return proc.stdout.strip()


def sql_int(statement: str) -> int:
    text = sql(statement)
    if text == "" or text.lower() == "null":
        return 0
    return int(text.splitlines()[0].split("\t")[0])


def bucket_stocks_map() -> dict[int, int]:
    text = sql("SELECT bucket_id, stock FROM tb_voucher_stock_bucket WHERE voucher_id=1 ORDER BY bucket_id")
    out: dict[int, int] = {}
    for line in text.splitlines():
        parts = line.split("\t")
        if len(parts) >= 2 and parts[0].isdigit():
            out[int(parts[0])] = int(parts[1])
    return out


def redis(*args: str) -> str:
    return dexec("ve-p0v-redis", ["redis-cli", *args]).stdout.strip()


def redis_info_snapshot() -> dict:
    """Collect lightweight Redis stats/memory metrics without impacting traffic."""
    out: dict = {}
    try:
        text = redis("INFO", "stats") + "\n" + redis("INFO", "memory")
    except Exception as exc:
        return {"error": str(exc)}
    wanted = {
        "total_commands_processed",
        "instantaneous_ops_per_sec",
        "used_memory",
        "used_memory_peak",
        "evicted_keys",
        "rejected_connections",
    }
    for line in text.splitlines():
        if ":" not in line or line.startswith("#"):
            continue
        k, v = line.split(":", 1)
        if k in wanted:
            v = v.strip()
            out[k] = int(v) if v.isdigit() else v
    return out


def mq_json(path: str, method: str = "GET", payload: dict | None = None):
    # Management is called from inside ve-p0v-mq. The broker user is loopback-only
    # unless this stack's rabbitmq.conf sets loopback_users = none.
    cmd = [
        "wget", "-q", "-O-", "-T", "10",
        "--header", mq_auth_header(),
    ]
    if payload is not None:
        cmd.extend(["--header", "Content-Type: application/json", "--post-data", json.dumps(payload)])
    elif method != "GET":
        refuse(f"unsupported mq method {method}")
    cmd.append("http://127.0.0.1:15672/api" + path)
    proc = dexec("ve-p0v-mq", cmd, timeout=20)
    text = proc.stdout.strip()
    return json.loads(text) if text else {}


def queue_state(queue_name: str = "order.create.queue") -> dict:
    try:
        q = mq_json(f"/queues/{VHOST}/{queue_name}")
    except Exception as exc:
        return {"error": str(exc)}
    stats = q.get("message_stats") or {}
    return {
        "ready": q.get("messages_ready", 0),
        "unacked": q.get("messages_unacknowledged", 0),
        "consumers": q.get("consumers", 0),
        "messages": q.get("messages", 0),
        "publish": stats.get("publish"),
        "deliver_get": stats.get("deliver_get"),
        "ack": stats.get("ack"),
        "redeliver": stats.get("redeliver"),
    }


def dlq_count() -> int:
    q = queue_state("order.dlq.queue")
    if q.get("error"):
        return -1
    return int(q.get("messages", 0))


def jvm_metrics_snapshot() -> tuple[dict, list[str]]:
    """Collect read-only container process + optional /actuator/prometheus JVM metrics.

    Returns (metrics_dict, unavailable_notes). Never modifies app runtime flags.
    """
    metrics: dict = {}
    unavailable: list[str] = []
    # 1. Process RSS and thread count from /proc/1/status inside ve-p0v-app
    try:
        proc = dexec(
            "ve-p0v-app",
            ["sh", "-c", "grep -E '^(VmRSS|VmSize|Threads):' /proc/1/status"],
            timeout=10,
            check=False,
        )
        if proc.returncode == 0:
            for line in proc.stdout.splitlines():
                if ":" in line:
                    k, v = line.split(":", 1)
                    metrics[f"proc_{k.strip().lower()}"] = v.strip()
    except Exception as exc:
        unavailable.append(f"app_proc_status ({exc})")

    # 2. Optional read-only /actuator/prometheus scrape via ve-p0v-probe
    probe_script = (
        "import urllib.request, sys\n"
        "try:\n"
        "    data = urllib.request.urlopen('http://ve-p0v-app:8081/actuator/prometheus', timeout=2).read().decode('utf-8','replace')\n"
        "    print(data)\n"
        "except Exception as e:\n"
        "    sys.stderr.write(str(e))\n"
        "    raise SystemExit(1)\n"
    )
    proc = dexec("ve-p0v-probe", ["python", "-c", probe_script], timeout=10, check=False)
    if proc.returncode != 0 or not proc.stdout.strip():
        unavailable.append("actuator_prometheus (not exposed or unreachable on ve-p0v-app:8081)")
        return metrics, unavailable

    # Parse key Micrometer/JVM/Hikari/Tomcat gauges & counters
    wanted_prefixes = (
        "jvm_memory_used_bytes{area=\"heap\"",
        "jvm_gc_pause_seconds_count",
        "jvm_gc_pause_seconds_sum",
        "jvm_gc_pause_seconds_max",
        "jvm_threads_live_threads",
        "hikaricp_connections_active",
        "hikaricp_connections_pending",
        "tomcat_threads_busy_threads",
        "tomcat_threads_current_threads",
    )
    prom: dict[str, float] = {}
    for line in proc.stdout.splitlines():
        if not line or line.startswith("#"):
            continue
        if any(line.startswith(p) for p in wanted_prefixes):
            parts = line.rsplit(" ", 1)
            if len(parts) == 2:
                try:
                    prom[parts[0]] = float(parts[1])
                except ValueError:
                    pass
    metrics["actuator_prometheus"] = prom
    return metrics, unavailable


def write_json(path: Path, obj) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")


def hold_scene(reason: str, evidence: dict) -> None:
    write_json(HOLD, {"reason": reason, "evidence": evidence, "at": time.time()})
    print("SCENE_HOLD: " + reason, flush=True)
    raise SystemExit(2)


def start_probe() -> None:
    info = docker_inspect("ve-p0v-probe")
    if info is not None:
        labels = info["Config"].get("Labels") or {}
        if labels.get("p0v.run") != RUN_ID:
            refuse("ve-p0v-probe exists without this run label")
        if info["State"]["Status"] != "running":
            run(["docker", "start", "ve-p0v-probe"], timeout=30)
            info = docker_inspect("ve-p0v-probe")
        BOUND["ve-p0v-probe"] = info["Id"]
        return
    run([
        "docker", "run", "-d", "--name", "ve-p0v-probe",
        "--network", "ve-p0v-net",
        "--label", f"p0v.run={RUN_ID}",
        "-v", f"{RUN}:/work",
        "python:3.12-slim", "sleep", "infinity",
    ], timeout=60)
    info = docker_inspect("ve-p0v-probe")
    if info is None or (info["Config"].get("Labels") or {}).get("p0v.run") != RUN_ID:
        refuse("probe identity check failed")
    BOUND["ve-p0v-probe"] = info["Id"]


def app_ready() -> bool:
    proc = dexec(
        "ve-p0v-probe",
        ["python", "-c",
         "import urllib.request; urllib.request.urlopen('http://ve-p0v-app:8081/api/voucher/1', timeout=2).read()"],
        timeout=15,
        check=False,
    )
    return proc.returncode == 0


def bind_stack() -> None:
    PROTECTED_IDS.clear()
    external = env_required("P0V_PROTECTED_MYSQL")
    external_port = env_required("P0V_PROTECTED_MYSQL_PORT")
    info = docker_inspect(external)
    if info is None or info["State"]["Status"] != "running":
        refuse(f"{external} is not running; refusing to continue")
    ports = json.dumps(info["NetworkSettings"]["Ports"])
    if external_port not in ports:
        refuse(f"{external} is not bound to {external_port}")
    PROTECTED_IDS[external] = info["Id"]
    for name in PROTECTED_SHARED:
        info = docker_inspect(name)
        if info is not None:
            refuse(f"shared container exists and must stay untouched: {name}")
    BOUND.clear()
    for name in ("ve-p0v-mysql", "ve-p0v-redis", "ve-p0v-mq"):
        info = docker_inspect(name)
        if info is None:
            refuse(f"missing isolated container {name}")
        labels = info["Config"].get("Labels") or {}
        if labels.get("p0v.run") != RUN_ID:
            refuse(f"{name} missing run label")
        if info["State"]["Status"] != "running":
            refuse(f"{name} is not running")
        BOUND[name] = info["Id"]
    start_probe()
    assert_world()


def compose_up() -> None:
    LOGS.mkdir(parents=True, exist_ok=True)
    RESULTS.mkdir(parents=True, exist_ok=True)
    JARS.mkdir(parents=True, exist_ok=True)
    print("[compose] starting isolated stack", flush=True)
    run(["docker", "compose", "-f", str(RUN / "compose.yml"), "up", "-d"], cwd=RUN, timeout=180)
    for _ in range(60):
        info = docker_inspect("ve-p0v-mysql")
        if info and info["State"].get("Health", {}).get("Status") == "healthy":
            break
        time.sleep(2)
    else:
        refuse("mysql did not become healthy")
    bind_stack()
    deadline = time.time() + 90
    ready = False
    while time.time() < deadline:
        proc = dexec(
            "ve-p0v-mq",
            ["wget", "-q", "-O-", "-T", "5", "--header", mq_auth_header(),
             "http://127.0.0.1:15672/api/overview"],
            timeout=15, check=False,
        )
        if proc.returncode == 0 and "rabbitmq_version" in proc.stdout:
            ready = True
            break
        time.sleep(2)
    if not ready:
        refuse("rabbit management did not answer inside ve-p0v-mq")
    start_probe()


def enable_deadlock_metric() -> dict:
    sql("SET GLOBAL innodb_monitor_enable = 'lock_deadlocks'", mutate=False)
    text = sql(
        "SELECT NAME, STATUS, COUNT FROM information_schema.INNODB_METRICS "
        "WHERE NAME='lock_deadlocks'"
    )
    vars_ = {}
    for line in sql(
        "SHOW GLOBAL VARIABLES WHERE Variable_name IN "
        "('innodb_flush_log_at_trx_commit','sync_binlog','innodb_buffer_pool_size')"
    ).splitlines():
        parts = line.split("\t")
        if len(parts) >= 2:
            vars_[parts[0]] = parts[1]
    redis_info = redis("CONFIG", "GET", "maxmemory")
    policy = redis("CONFIG", "GET", "maxmemory-policy")
    return {"deadlock_metric": text, "mysql": vars_, "redis_maxmemory": redis_info, "redis_policy": policy}


def preflight() -> None:
    if git(REPO, "rev-parse", "HEAD") != P0_SHA:
        refuse("P0 HEAD mismatch")
    if git(base_repo(), "rev-parse", "HEAD") != BASE_SHA:
        refuse("baseline HEAD mismatch")
    if git(base_repo(), "status", "--porcelain", "--untracked-files=no"):
        refuse("baseline worktree is dirty")
    if git(REPO, "status", "--porcelain", "--untracked-files=no"):
        refuse("P0 tracked worktree is dirty")
    compose_up()
    sentinel = sql("SELECT run_id FROM p0v_sentinel WHERE id=1")
    db = sql("SELECT DATABASE()")
    if sentinel != RUN_ID or db != DB:
        refuse(f"database identity failed sentinel={sentinel} db={db}")
    durability = enable_deadlock_metric()
    if durability["mysql"].get("innodb_flush_log_at_trx_commit") != "1":
        refuse("innodb_flush_log_at_trx_commit is not 1")
    if durability["mysql"].get("sync_binlog") != "1":
        refuse("sync_binlog is not 1")
    if durability["mysql"].get("innodb_buffer_pool_size") != "268435456":
        refuse("buffer pool is not 256MiB")
    report = {
        "run_id": RUN_ID,
        "p0_sha": P0_SHA,
        "baseline_sha": BASE_SHA,
        "bound": BOUND,
        "protected": {k: v[:12] for k, v in PROTECTED_IDS.items()},
        "durability": durability,
        "http": HTTP,
        "mysql_port": 13317,
        "redis_port": 16379,
        "amqp_port": 15673,
        "mgmt_port": 25673,
        "vhost": VHOST,
        "database": DB,
        "note": "original bench scripts were not executed",
        "host_port_proxy": "not used; published host ports on this machine do not accept connections from this shell, so load and management stay on ve-p0v-net",
    }
    write_json(RESULTS / "preflight.json", report)
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


def ensure_index(present: bool) -> None:
    found = sql_int(
        "SELECT COUNT(*) FROM information_schema.STATISTICS "
        "WHERE TABLE_SCHEMA='voucher_p0v' AND TABLE_NAME='tb_voucher_order' "
        "AND INDEX_NAME='idx_status_create_time'"
    )
    if present and found == 0:
        sql(
            "ALTER TABLE tb_voucher_order ADD KEY idx_status_create_time "
            "(status, create_time, id, voucher_id, user_id, stock_bucket_id)",
            mutate=True,
        )
    if not present and found:
        sql("ALTER TABLE tb_voucher_order DROP INDEX idx_status_create_time", mutate=True)


def maven(src: Path, goals: list[str], extra_env: dict | None = None, timeout=2400) -> None:
    env = os.environ.copy()
    if extra_env:
        env.update(extra_env)
    log = LOGS / ("mvn-" + "-".join(g for g in goals if not g.startswith("-")) + ".log")
    cmd = [
        "docker", "run", "--rm",
        "--network", "ve-p0v-net",
        "-v", f"{src}:/src",
        "-v", f"{RUN / 'm2'}:/root/.m2",
        "-w", "/src",
        "-e", "TZ=Asia/Shanghai",
        "-e", "JAVA_TOOL_OPTIONS=-Duser.timezone=Asia/Shanghai -Dfile.encoding=UTF-8",
        "-e", "MAVEN_OPTS=-Dfile.encoding=UTF-8",
    ]
    for key, value in (extra_env or {}).items():
        cmd.extend(["-e", f"{key}={value}"])
    cmd.append("maven:3.9.9-eclipse-temurin-17")
    cmd.extend(["mvn", "-B", *goals])
    print("[mvn] " + " ".join(goals) + f" in {src}", flush=True)
    proc = subprocess.run(cmd, text=True, encoding="utf-8", errors="replace", stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=timeout)
    log.write_text(proc.stdout or "", encoding="utf-8")
    if proc.returncode != 0:
        tail = "\n".join((proc.stdout or "").splitlines()[-80:])
        hold_scene("maven failed", {"goals": goals, "src": str(src), "tail": tail})


def test_env() -> dict:
    url = (
        "jdbc:mysql://mysql:3306/voucher_p0v?useSSL=false&serverTimezone=Asia/Shanghai"
        "&allowPublicKeyRetrieval=true&rewriteBatchedStatements=true"
    )
    return {
        "SPRING_DATASOURCE_URL": url,
        "SPRING_DATASOURCE_USERNAME": env_required("P0V_MYSQL_USER"),
        "SPRING_DATASOURCE_PASSWORD": env_required("P0V_MYSQL_PASSWORD"),
        "SPRING_DATA_REDIS_HOST": "redis",
        "SPRING_DATA_REDIS_PORT": "6379",
        "SPRING_RABBITMQ_HOST": "rabbitmq",
        "SPRING_RABBITMQ_PORT": "5672",
        "SPRING_RABBITMQ_USERNAME": env_required("P0V_RABBIT_USER"),
        "SPRING_RABBITMQ_PASSWORD": env_required("P0V_RABBIT_PASSWORD"),
        "SPRING_RABBITMQ_VIRTUAL_HOST": VHOST,
        "SERVER_PORT": "18081",
    }


def archive_baseline() -> Path:
    dest = RUN / "baseline-src"
    if not (dest / "pom.xml").exists():
        if dest.exists():
            shutil.rmtree(dest)
        dest.mkdir(parents=True)
        tar = RUN / "baseline-86dbf35.tar"
        run(["git", "-C", str(base_repo()), "archive", "--format=tar", "-o", str(tar), BASE_SHA], timeout=120)
        run(["tar", "-xf", str(tar), "-C", str(dest)], timeout=120)
        if git(base_repo(), "status", "--porcelain", "--untracked-files=no"):
            refuse("baseline worktree changed while archiving")
        if git(base_repo(), "rev-parse", "HEAD") != BASE_SHA:
            refuse("baseline HEAD changed while archiving")
    return dest


def build_all() -> None:
    ensure_index(True)
    maven(REPO, ["test"], test_env())
    maven(REPO, ["-DskipTests", "package"])
    jar = REPO / "target" / "voucher-engine-1.0.0.jar"
    if not jar.exists():
        refuse("P0 jar missing")
    shutil.copy2(jar, JARS / "p0-50c1161.jar")
    src = archive_baseline()
    maven(src, ["-DskipTests", "package"])
    bjar = src / "target" / "voucher-engine-1.0.0.jar"
    if not bjar.exists():
        refuse("baseline jar missing")
    shutil.copy2(bjar, JARS / "baseline-86dbf35.jar")


def app_cmd(version: str) -> list[str]:
    if version == "baseline":
        jdbc = (
            "jdbc:mysql://mysql:3306/voucher_p0v?useSSL=false&serverTimezone=Asia/Shanghai"
            "&allowPublicKeyRetrieval=true"
        )
        extra = ["--seckill.order-consumer.concurrency=8"]
    elif version == "p0":
        jdbc = (
            "jdbc:mysql://mysql:3306/voucher_p0v?useSSL=false&serverTimezone=Asia/Shanghai"
            "&allowPublicKeyRetrieval=true&rewriteBatchedStatements=true"
        )
        extra = [
            "--seckill.order-consumer.concurrency=4",
            "--seckill.order-consumer.batch-size=250",
            "--seckill.order-consumer.prefetch=500",
            "--seckill.order-consumer.receive-timeout-ms=10",
        ]
    else:
        refuse("unknown version")
    diag_keepalive = diag_tomcat_max_keep_alive()
    if diag_keepalive is not None:
        extra.append(f"--server.tomcat.max-keep-alive-requests={diag_keepalive}")
    return [
        "java", "-jar", "/app/app.jar",
        "--server.port=8081",
        f"--spring.datasource.url={jdbc}",
        "--spring.datasource.username=" + env_required("P0V_MYSQL_USER"),
        "--spring.datasource.password=" + env_required("P0V_MYSQL_PASSWORD"),
        "--spring.datasource.hikari.maximum-pool-size=10",
        "--spring.data.redis.host=redis",
        "--spring.data.redis.port=6379",
        "--spring.rabbitmq.host=rabbitmq",
        "--spring.rabbitmq.port=5672",
        "--spring.rabbitmq.username=" + env_required("P0V_RABBIT_USER"),
        "--spring.rabbitmq.password=" + env_required("P0V_RABBIT_PASSWORD"),
        f"--spring.rabbitmq.virtual-host={VHOST}",
        "--seckill.rate-limit.enabled=false",
        *extra,
    ]


def stop_app() -> None:
    info = docker_inspect("ve-p0v-app")
    if info is None:
        BOUND.pop("ve-p0v-app", None)
        return
    labels = (info["Config"].get("Labels") or {})
    if labels.get("p0v.run") != RUN_ID:
        refuse("refusing to stop an app container without this run label")
    run(["docker", "rm", "-f", "ve-p0v-app"], check=False, timeout=60)
    BOUND.pop("ve-p0v-app", None)


def start_app(version: str) -> dict:
    stop_app()
    if version == "baseline":
        ensure_index(False)
        jar = JARS / "baseline-86dbf35.jar"
        expect = 8
    else:
        ensure_index(True)
        jar = JARS / "p0-50c1161.jar"
        expect = 4
    diag_keepalive = diag_tomcat_max_keep_alive()
    cmd = [
        "docker", "run", "-d",
        "--name", "ve-p0v-app",
        "--network", "ve-p0v-net",
        "--label", f"p0v.run={RUN_ID}",
        "-e", "TZ=Asia/Shanghai",
        "-e", "JAVA_TOOL_OPTIONS=-Duser.timezone=Asia/Shanghai",
        "-p", "127.0.0.1:18081:8081",
        "-v", f"{jar}:/app/app.jar:ro",
        "eclipse-temurin:17-jre",
        *app_cmd(version),
    ]
    run(cmd, timeout=60)
    info = docker_inspect("ve-p0v-app")
    if info is None or (info["Config"].get("Labels") or {}).get("p0v.run") != RUN_ID:
        refuse("app container failed identity check")
    BOUND["ve-p0v-app"] = info["Id"]
    cmdline = info["Config"].get("Cmd") or []
    joined = " ".join(cmdline)
    if "rate-limit.enabled=false" not in joined:
        refuse("rate limit override missing")
    if version == "p0" and "batch-size=250" not in joined:
        refuse("P0 batch size not pinned")
    if version == "baseline" and "batch-size" in joined:
        refuse("baseline command unexpectedly sets batch-size")
    deadline = time.time() + 120
    ready = False
    while time.time() < deadline:
        if app_ready():
            ready = True
            break
        time.sleep(1)
    if not ready:
        logs = run(["docker", "logs", "ve-p0v-app"], check=False).stdout
        (LOGS / f"app-{version}-fail.log").write_text(
            (run(["docker", "logs", "ve-p0v-app"], check=False).stderr or "") + "\n" + (logs or ""),
            encoding="utf-8",
        )
        hold_scene("app failed to listen on 18081", {"version": version})
    q = {}
    for _ in range(30):
        q = queue_state()
        if q.get("consumers") == expect:
            break
        time.sleep(1)
    pid = docker_inspect("ve-p0v-app")["State"]["Pid"]
    top = run(["docker", "top", "ve-p0v-app"], check=False).stdout
    meta = {
        "version": version,
        "container_id": BOUND["ve-p0v-app"],
        "host_pid": pid,
        "consumers": q.get("consumers"),
        "expected_consumers": expect,
        "diag_tomcat_max_keep_alive": diag_keepalive,
        "cmd": cmdline,
        "top": top,
    }
    (LOGS / f"app-{version}-start.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    if q.get("consumers") != expect:
        hold_scene("consumer count mismatch", meta)
    if diag_keepalive is not None:
        print(
            f"[app][DIAG-ONLY] server.tomcat.max-keep-alive-requests={diag_keepalive} "
            "(temporary isolated diagnostic only; unset P0V_DIAG_TOMCAT_MAX_KEEP_ALIVE afterwards)",
            flush=True,
        )
    print(f"[app] {version} pid={pid} consumers={q.get('consumers')}", flush=True)
    return meta


def bucket_plan(scenario: str, stock: int) -> list[int]:
    if scenario == "unique":
        base, rem = divmod(stock, BUCKETS)
        return [base + (1 if i < rem else 0) for i in range(BUCKETS)]
    hot_share = 0.8 if scenario == "hot-bucket" else 0.0
    hot = int(stock * hot_share)
    rest = stock - hot
    others = [rest // (BUCKETS - 1)] * (BUCKETS - 1)
    for i in range(rest % (BUCKETS - 1)):
        others[i] += 1
    return [hot, *others]


def purge_queues() -> None:
    for q in QUEUES:
        dexec("ve-p0v-mq", ["rabbitmqctl", "purge_queue", "-p", VHOST, q], check=False, timeout=30)


def wait_queue_idle(timeout=120) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        q = queue_state()
        if not q.get("error") and q.get("ready", 1) == 0 and q.get("unacked", 1) == 0:
            return True
        time.sleep(0.5)
    return False


def reset_state(stock: int, buckets: list[int], expire_seconds: int = 86400,
               check_sum: bool = True, redis_stock: int | None = None) -> None:
    if check_sum and sum(buckets) != stock:
        refuse("bucket plan does not sum to stock")
    purge_queues()
    if not wait_queue_idle(90):
        hold_scene("queue not idle before reset", queue_state())
    sql("TRUNCATE TABLE tb_voucher_order", mutate=True)
    sql("TRUNCATE TABLE tb_mq_consume_log", mutate=True)
    sql("TRUNCATE TABLE tb_local_message", mutate=True)
    sql("TRUNCATE TABLE p0v_http_ok", mutate=True)
    sql("TRUNCATE TABLE p0v_uncertain_user", mutate=True)
    values = ",".join(f"(1,{i},{buckets[i]})" for i in range(BUCKETS))
    sql(
        "START TRANSACTION;"
        "DELETE FROM tb_voucher_stock_bucket WHERE voucher_id=1;"
        f"UPDATE tb_voucher SET stock_bucket_count={BUCKETS}, stock=0, status=1, "
        "begin_time='2020-01-01 00:00:00', end_time='2099-12-31 23:59:59', "
        f"expire_seconds={expire_seconds} WHERE id=1;"
        f"INSERT INTO tb_voucher_stock_bucket(voucher_id,bucket_id,stock) VALUES {values};"
        "COMMIT;",
        mutate=True,
    )
    redis("DEL", "seckill:stock:1", "seckill:order:1", "seckill:refund:1")
    redis("SET", "seckill:stock:1", str(stock if redis_stock is None else redis_stock))
    keys = redis("--scan", "--pattern", "rate:seckill:*")
    if keys:
        redis("DEL", *keys.split())


def hist_pct(pairs, p):
    total = sum(c for _, c in pairs)
    if not total:
        return None
    idx = (total * p) // 100
    cum = 0
    for v, c in pairs:
        cum += c
        if cum > idx:
            return round(v / 1000, 2)
    return round(pairs[-1][0] / 1000, 2)


def merge_hist(parts):
    acc = {}
    for pairs in parts:
        for v, c in pairs:
            acc[v] = acc.get(v, 0) + c
    return sorted(acc.items())


def is_error_cat(cat: str) -> bool:
    return cat == "error" or cat.startswith("err_") or cat.startswith("http_")


def run_load(
    concurrency: int,
    amount: int,
    users: str,
    by_duration: bool,
    tag: str,
    ignore_conn_close: bool = False,
) -> dict:
    if concurrency <= 64:
        parts = [concurrency]
    else:
        n = 4
        base, rem = divmod(concurrency, n)
        parts = [base + (1 if i < rem else 0) for i in range(n)]
    out_dir = LOGS / "load" / tag
    out_dir.mkdir(parents=True, exist_ok=True)
    procs = []
    for i, conc in enumerate(parts):
        if conc <= 0:
            continue
        assert_world()
        if docker_inspect("ve-p0v-probe")["Id"] != BOUND["ve-p0v-probe"]:
            refuse("probe identity drifted before load")
        cmd = [
            "docker", "exec",
            "-e", "TARGET_HOST=ve-p0v-app",
            "-e", "TARGET_PORT=8081",
            "-e", f"LOAD_PROC_ID={i}",
            "ve-p0v-probe",
            "python", "/work/load_ids.py", str(conc), str(amount),
            "--users=" + users,
            "--proc-id=" + str(i),
            "--ids-out", f"/work/logs/load/{tag}/ids-{i}.txt",
            "--uncertain-out", f"/work/logs/load/{tag}/unc-{i}.txt",
        ]
        if by_duration:
            cmd.append("--duration")
        if ignore_conn_close:
            cmd.append("--ignore-conn-close")
        procs.append(subprocess.Popen(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            encoding="utf-8", errors="replace",
        ))
    reports = []
    for proc in procs:
        out, err = proc.communicate(timeout=amount + 600 if by_duration else 600)
        if proc.returncode != 0:
            hold_scene("load client failed", {"code": proc.returncode, "err": err[-2000:], "out": out[-2000:]})
        line = [ln for ln in out.splitlines() if ln.startswith("{")][-1]
        reports.append(json.loads(line))
    ids = []
    uncertain = []
    for i in range(len(procs)):
        idf = out_dir / f"ids-{i}.txt"
        unf = out_dir / f"unc-{i}.txt"
        if idf.exists():
            ids.extend([ln.strip() for ln in idf.read_text(encoding="utf-8").splitlines() if ln.strip()])
        if unf.exists():
            uncertain.extend([ln.strip() for ln in unf.read_text(encoding="utf-8").splitlines() if ln.strip()])
    cats = {}
    for rep in reports:
        for k, v in rep["cats"].items():
            cats[k] = cats.get(k, 0) + v
    error_breakdown = {k: v for k, v in sorted(cats.items()) if is_error_cat(k)}
    error_total = sum(error_breakdown.values())
    keepalive_reconnects = sum(int(r.get("keepalive_reconnects", 0)) for r in reports)
    respect_conn_close = all(bool(r.get("respect_conn_close", True)) for r in reports)
    elapsed = max(r["elapsed"] for r in reports)
    resp = merge_hist(
        (
            r["by_cat"].get("success", {}).get("hist", {}).get("resp")
            or r["by_cat"].get("success", {}).get("hist", {}).get("ttfb", [])
        )
        for r in reports
    )
    return {
        "cats": cats,
        "error_breakdown": error_breakdown,
        "error_total": error_total,
        "keepalive_reconnects": keepalive_reconnects,
        "respect_conn_close": respect_conn_close,
        "elapsed": elapsed,
        "ids": ids,
        "uncertain": uncertain,
        "resp_p50": hist_pct(resp, 50),
        "resp_p99": hist_pct(resp, 99),
        "procs": len(procs),
    }


def load_ids(ids: list[str], uncertain: list[str]) -> None:
    sql("TRUNCATE TABLE p0v_http_ok", mutate=True)
    sql("TRUNCATE TABLE p0v_uncertain_user", mutate=True)
    chunk = 1000
    for i in range(0, len(ids), chunk):
        values = ",".join(f"({int(x)})" for x in ids[i:i + chunk])
        sql(f"INSERT IGNORE INTO p0v_http_ok(id) VALUES {values}", mutate=True)
    users = sorted({int(line.split('\t', 1)[0]) for line in uncertain if line.split('\t', 1)[0].isdigit()})
    for i in range(0, len(users), chunk):
        values = ",".join(f"({u})" for u in users[i:i + chunk])
        sql(f"INSERT IGNORE INTO p0v_uncertain_user(user_id) VALUES {values}", mutate=True)


def reconcile(stock: int, ids: list[str], uncertain: list[str]) -> dict:
    dup_ids = len(ids) - len(set(ids))
    load_ids(ids, uncertain)
    missing = sql_int(
        "SELECT COUNT(*) FROM p0v_http_ok h LEFT JOIN tb_voucher_order o ON o.id=h.id WHERE o.id IS NULL"
    )
    orders = sql_int("SELECT COUNT(*) FROM tb_voucher_order")
    dup_pairs = sql_int(
        "SELECT COUNT(*) FROM (SELECT user_id, voucher_id FROM tb_voucher_order "
        "GROUP BY user_id, voucher_id HAVING COUNT(*)>1) t"
    )
    negative = sql_int("SELECT COUNT(*) FROM tb_voucher_stock_bucket WHERE voucher_id=1 AND stock<0")
    db_stock = sql_int("SELECT COALESCE(SUM(stock),0) FROM tb_voucher_stock_bucket WHERE voucher_id=1")
    redis_stock = int(redis("GET", "seckill:stock:1") or 0)
    redis_users = int(redis("SCARD", "seckill:order:1") or 0)
    extra = sql_int(
        "SELECT COUNT(*) FROM tb_voucher_order o LEFT JOIN p0v_http_ok h ON h.id=o.id WHERE h.id IS NULL"
    )
    extra_unknown = sql_int(
        "SELECT COUNT(*) FROM tb_voucher_order o "
        "LEFT JOIN p0v_http_ok h ON h.id=o.id "
        "LEFT JOIN p0v_uncertain_user u ON u.user_id=o.user_id "
        "WHERE h.id IS NULL AND u.user_id IS NULL"
    )
    return {
        "confirmed_ids": len(ids),
        "unique_confirmed_ids": len(set(ids)),
        "duplicate_confirmed_ids": dup_ids,
        "uncertain_responses": len(uncertain),
        "missing_confirmed": missing,
        "orders": orders,
        "extra_orders": extra,
        "extra_orders_not_uncertain": extra_unknown,
        "duplicate_pairs": dup_pairs,
        "negative_buckets": negative,
        "db_stock": db_stock,
        "redis_stock": redis_stock,
        "redis_users": redis_users,
        "db_stock_conserved": db_stock == stock - orders and negative == 0 and orders <= stock,
        "redis_stock_conserved": redis_stock == stock - redis_users and redis_stock >= 0,
        "stock_conserved": db_stock == stock - orders and redis_stock == db_stock and negative == 0 and orders <= stock,
        "confirmed_persisted": missing == 0 and dup_ids == 0 and dup_pairs == 0,
    }


def status_map() -> dict:
    text = sql(
        "SHOW GLOBAL STATUS WHERE Variable_name IN ("
        "'Com_commit','Com_rollback','Innodb_row_lock_waits','Innodb_row_lock_time',"
        "'Innodb_row_lock_time_max','Innodb_log_writes','Innodb_os_log_fsyncs',"
        "'Innodb_buffer_pool_reads','Innodb_buffer_pool_read_requests',"
        "'Threads_running','Threads_connected'"
        ")"
    )
    out = {}
    for line in text.splitlines():
        k, v = line.split("\t")[:2]
        out[k] = int(float(v))
    dead = sql("SELECT COUNT FROM information_schema.INNODB_METRICS WHERE NAME='lock_deadlocks'")
    out["lock_deadlocks"] = int(dead or 0)
    return out


def cgroup_io() -> tuple[int, int, int, int]:
    text = dexec("ve-p0v-mysql", ["sh", "-c", "cat /sys/fs/cgroup/io.stat"]).stdout
    wbytes = wios = rbytes = rios = 0
    for line in text.splitlines():
        for kv in line.split()[1:]:
            k, _, v = kv.partition("=")
            if k == "wbytes":
                wbytes += int(v)
            elif k == "wios":
                wios += int(v)
            elif k == "rbytes":
                rbytes += int(v)
            elif k == "rios":
                rios += int(v)
    return wbytes, wios, rbytes, rios


def cgroup_cpu() -> int | None:
    text = dexec("ve-p0v-mysql", ["sh", "-c", "cat /sys/fs/cgroup/cpu.stat"]).stdout
    for line in text.splitlines():
        if line.startswith("usage_usec"):
            return int(line.split()[1])
    return None


def sample_stats() -> list[str]:
    proc = run(
        [
            "docker", "stats", "--no-stream", "--format",
            "{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}\t{{.NetIO}}\t{{.BlockIO}}\t{{.PIDs}}",
            "ve-p0v-mysql", "ve-p0v-redis", "ve-p0v-mq", "ve-p0v-app",
        ],
        check=False, timeout=30,
    )
    return [ln for ln in proc.stdout.splitlines() if ln.startswith("ve-p0v-")]


def drain(initial_orders: int | None = None, cap=DRAIN_CAP) -> tuple[float, float, bool]:
    """Wait until MQ is idle and persisted order count is stable for 3 polls.

    Returns (drain_sec, verify_sec, capped):
    - drain_sec: time from stop-load until the last new order persisted
      (0.0 when no new orders arrive after stop-load and the queue is already idle).
    - verify_sec: total wall time spent polling until 3 consecutive idle checks.
    """
    start = time.time()
    last = initial_orders if initial_orders is not None else -1
    stable = 0
    last_change = start
    had_new_orders = False
    while time.time() - start < cap:
        q = queue_state()
        cnt = sql_int("SELECT COUNT(*) FROM tb_voucher_order")
        idle = not q.get("error") and q.get("ready", 1) == 0 and q.get("unacked", 1) == 0
        if cnt == last and idle:
            stable += 1
            if stable >= 3:
                verify_sec = max(time.time() - start, 0.0)
                drain_sec = max(last_change - start, 0.0) if had_new_orders else 0.0
                return drain_sec, verify_sec, False
        else:
            if cnt != last:
                if last != -1:
                    had_new_orders = True
                last_change = time.time()
            stable, last = 0, cnt
        time.sleep(1)
    elapsed = time.time() - start
    return elapsed, elapsed, True


def measure(
    version: str,
    scenario: str,
    conc: int,
    seconds: int,
    stock: int,
    tag: str,
    ignore_conn_close: bool = False,
) -> dict:
    users = "unique" if scenario == "unique" else "same-bucket"
    init_buckets = bucket_plan(scenario, stock)
    reset_state(stock, init_buckets)
    series = []
    stats = []
    stop = threading.Event()

    def sampler():
        while not stop.is_set():
            q = queue_state()
            q["t"] = round(time.time(), 3)
            series.append(q)
            if len(series) % 3 == 1:
                stats.extend(sample_stats())
            stop.wait(1)

    threading.Thread(target=sampler, daemon=True).start()
    before = status_map()
    redis_before = redis_info_snapshot()
    mq_before = queue_state()
    io0 = cgroup_io()
    cpu0 = cgroup_cpu()
    PROBE["n"] = 0
    PROBE["on"] = True
    t0 = time.time()
    load = run_load(conc, seconds, users, True, tag, ignore_conn_close=ignore_conn_close)
    inject = time.time() - t0
    orders_mid = sql_int("SELECT COUNT(*) FROM tb_voucher_order")
    drain_sec, drain_verify_sec, capped = drain(initial_orders=orders_mid)
    PROBE["on"] = False
    stop.set()
    after = status_map()
    redis_after = redis_info_snapshot()
    mq_after = queue_state()
    dlq_after = dlq_count()
    jvm_snap, jvm_unavail = jvm_metrics_snapshot()
    io1 = cgroup_io()
    cpu1 = cgroup_cpu()
    recon = reconcile(stock, load["ids"], load["uncertain"])
    buckets_after = bucket_stocks_map()
    consume_log_rows = sql_int("SELECT COUNT(*) FROM tb_mq_consume_log")
    local_msg_rows = sql_int("SELECT COUNT(*) FROM tb_local_message")
    orders = recon["orders"]
    drain_orders = max(orders - orders_mid, 0)
    end_to_end_sec = inject + drain_sec
    end_to_end_with_verify_sec = inject + drain_verify_sec
    total_requests = sum(load["cats"].values())
    error_total = load["error_total"]
    commits = after["Com_commit"] - before["Com_commit"]
    rollbacks = after["Com_rollback"] - before["Com_rollback"]
    probe = PROBE["n"]
    redis_cmd_delta = None
    if isinstance(redis_before.get("total_commands_processed"), int) and isinstance(redis_after.get("total_commands_processed"), int):
        redis_cmd_delta = redis_after["total_commands_processed"] - redis_before["total_commands_processed"]

    report = {
        "version": version,
        "scenario": scenario,
        "concurrency": conc,
        "seconds": seconds,
        "stock": stock,
        "respect_conn_close": load["respect_conn_close"],
        "keepalive_reconnects": load["keepalive_reconnects"],
        "diag_tomcat_max_keep_alive": diag_tomcat_max_keep_alive(),
        "inject_sec": round(inject, 2),
        "drain_sec": round(drain_sec, 2),
        "drain_verify_sec": round(drain_verify_sec, 2),
        "end_to_end_sec": round(end_to_end_sec, 2),
        "end_to_end_with_verify_sec": round(end_to_end_with_verify_sec, 2),
        "drain_capped": capped or drain_sec > SLOW_DRAIN_SEC,
        "total_requests": total_requests,
        "http_cats": load["cats"],
        "error_total": error_total,
        "error_rate": round(error_total / total_requests, 6) if total_requests else 0.0,
        "error_breakdown": load["error_breakdown"],
        "entry_success_qps": round(load["cats"].get("success", 0) / inject, 2) if inject else 0,
        "orders_at_inject_end": orders_mid,
        "orders_persisted": orders,
        "drain_orders": drain_orders,
        "persisted_tps": round(orders / end_to_end_sec, 2) if end_to_end_sec else 0,
        "persisted_tps_including_verify": round(orders / end_to_end_with_verify_sec, 2) if end_to_end_with_verify_sec else 0,
        "drain_only_tps": round(drain_orders / drain_sec, 2) if (drain_orders > 0 and drain_sec > 0) else None,
        "latency_metric": "full_response_ms",
        "resp_p50_ms": load["resp_p50"],
        "resp_p99_ms": load["resp_p99"],
        "denominators": {
            "entry_success_qps": "http_cats.success / inject_sec",
            "persisted_tps": "orders_persisted / (inject_sec + drain_sec)",
            "persisted_tps_including_verify": "orders_persisted / (inject_sec + drain_verify_sec)",
            "drain_only_tps": "drain_orders / drain_sec (null when drain_orders == 0)",
            "error_rate": "error_total / total_requests",
        },
        "client_procs": load["procs"],
        "mq_ready_max": max((p.get("ready", 0) for p in series), default=0),
        "mq_unacked_max": max((p.get("unacked", 0) for p in series), default=0),
        "mq_dlq_messages": dlq_after,
        "mq_stats_delta": {
            k: (mq_after[k] - mq_before[k])
            if isinstance(mq_before.get(k), int) and isinstance(mq_after.get(k), int)
            else None
            for k in ("publish", "deliver_get", "ack", "redeliver")
        },
        "tx_commit_delta": commits,
        "tx_rollback_delta": rollbacks,
        "probe_statements": probe,
        "tx_per_order": round(max(commits - probe, 0) / orders, 4) if orders else None,
        "row_lock_waits": after["Innodb_row_lock_waits"] - before["Innodb_row_lock_waits"],
        "row_lock_time_ms": after["Innodb_row_lock_time"] - before["Innodb_row_lock_time"],
        "row_lock_time_max_ms": after.get("Innodb_row_lock_time_max"),
        "innodb_log_writes_delta": after.get("Innodb_log_writes", 0) - before.get("Innodb_log_writes", 0),
        "innodb_os_log_fsyncs_delta": after.get("Innodb_os_log_fsyncs", 0) - before.get("Innodb_os_log_fsyncs", 0),
        "innodb_bp_reads_delta": after.get("Innodb_buffer_pool_reads", 0) - before.get("Innodb_buffer_pool_reads", 0),
        "innodb_bp_read_requests_delta": after.get("Innodb_buffer_pool_read_requests", 0) - before.get("Innodb_buffer_pool_read_requests", 0),
        "mysql_threads_running_end": after.get("Threads_running"),
        "mysql_threads_connected_end": after.get("Threads_connected"),
        "deadlocks_delta": after["lock_deadlocks"] - before["lock_deadlocks"],
        "io_write_mb": round((io1[0] - io0[0]) / 1048576, 2),
        "io_write_ops": io1[1] - io0[1],
        "io_read_mb": round((io1[2] - io0[2]) / 1048576, 2),
        "io_read_ops": io1[3] - io0[3],
        "mysql_cpu_ms": round((cpu1 - cpu0) / 1000, 1) if cpu0 is not None and cpu1 is not None else None,
        "redis_metrics": {
            "commands_delta": redis_cmd_delta,
            "used_memory_end": redis_after.get("used_memory"),
            "used_memory_peak": redis_after.get("used_memory_peak"),
            "evicted_keys_end": redis_after.get("evicted_keys"),
            "rejected_connections_end": redis_after.get("rejected_connections"),
        },
        "jvm_metrics": jvm_snap,
        "unavailable_metrics": [*ALWAYS_UNAVAILABLE_METRICS, *jvm_unavail],
        "bucket_stocks_init": {i: init_buckets[i] for i in range(BUCKETS)},
        "bucket_stocks_after": buckets_after,
        "bucket0_deducted": init_buckets[0] - buckets_after.get(0, 0),
        "consume_log_rows": consume_log_rows,
        "local_msg_rows": local_msg_rows,
        "docker_stats": stats[-16:],
        "reconcile": {k: v for k, v in recon.items()},
        "queue_samples_tail": series[-5:],
    }
    bad = (
        not recon["confirmed_persisted"]
        or not recon["stock_conserved"]
        or recon["extra_orders_not_uncertain"]
        or recon["negative_buckets"]
        or recon["duplicate_pairs"]
        or dlq_after != 0
    )
    report["consistency"] = "mismatch" if bad else "match"
    if bad:
        write_json(RESULTS / "mismatch" / f"{tag}.json", report)
        hold_scene("consistency mismatch", {"tag": tag, "reconcile": recon, "dlq": dlq_after})
    return report


def smoke(version: str) -> None:
    start_app(version)
    report = measure(version, "unique", 16, 8, 200000, f"smoke-{version}")
    report["rate_limited"] = report["http_cats"].get("rate_limited", 0)
    if report["rate_limited"]:
        hold_scene("rate limit still active", report)
    if report["orders_persisted"] <= 0 or report["reconcile"]["confirmed_ids"] <= 0:
        hold_scene("smoke did not capture confirmed orders", report)
    if report["http_cats"].get("sold_out", 0):
        hold_scene("smoke stock did not cover the window", report)
    write_json(RESULTS / f"smoke-{version}.json", report)
    print(json.dumps({k: report[k] for k in (
        "version", "entry_success_qps", "persisted_tps", "orders_persisted",
        "consistency", "resp_p99_ms", "error_total", "keepalive_reconnects",
    )}, ensure_ascii=False), flush=True)


def run_single_scenario(
    version: str,
    scenario: str,
    conc: int,
    reps: int = OFFICIAL_REPS,
    seconds: int = OFFICIAL_SECONDS,
    ignore_conn_close: bool = False,
) -> None:
    """Run one isolated scenario (unique, hot-bucket, or fallback) at one concurrency.

    Never auto-chains into any other scenario or fault test.
    """
    if version not in ("baseline", "p0"):
        refuse(f"unknown version {version!r}; expected 'baseline' or 'p0'")
    if scenario not in ("unique", "hot-bucket", "fallback"):
        refuse(f"unknown scenario {scenario!r}")
    start_app(version)
    mode = "ignore-close" if ignore_conn_close else "respect-close"
    diag_ka = diag_tomcat_max_keep_alive()
    if diag_ka is not None:
        mode = f"{mode}-ka{diag_ka}"
    out_group = "single" if scenario == "unique" else scenario
    for rep in range(1, reps + 1):
        tag = f"{version}-{scenario}-{mode}-c{conc}-r{rep}"
        print(f"[{scenario}] {tag}", flush=True)
        report = measure(
            version, scenario, conc, seconds, STOCK, tag,
            ignore_conn_close=ignore_conn_close,
        )
        write_json(RESULTS / out_group / version / f"{mode}-c{conc:04d}-r{rep}.json", report)
        print(json.dumps({k: report[k] for k in (
            "version", "scenario", "concurrency", "respect_conn_close", "diag_tomcat_max_keep_alive",
            "entry_success_qps", "resp_p99_ms", "persisted_tps", "persisted_tps_including_verify",
            "drain_only_tps", "drain_sec", "drain_verify_sec", "error_total", "error_rate",
            "error_breakdown", "keepalive_reconnects", "bucket0_deducted", "row_lock_time_ms",
            "deadlocks_delta", "consistency",
        )}, ensure_ascii=False), flush=True)
        if report["drain_capped"]:
            print(f"[{scenario}] stop condition hit: drain_capped on rep {rep}; stopping without chaining", flush=True)
            return
        if report["total_requests"] and report["error_rate"] > 0.02:
            print(f"[{scenario}] stop condition hit: error_rate={report['error_rate']:.4f} > 0.02; stopping without chaining", flush=True)
            return
        if report["http_cats"].get("sold_out", 0):
            print(f"[{scenario}] stop condition hit: stock_bound (sold_out > 0); stopping without chaining", flush=True)
            return


def single(
    version: str,
    conc: int,
    reps: int = OFFICIAL_REPS,
    seconds: int = OFFICIAL_SECONDS,
    ignore_conn_close: bool = False,
) -> None:
    run_single_scenario(version, "unique", conc, reps=reps, seconds=seconds, ignore_conn_close=ignore_conn_close)


def ladder(version: str, allow_secondary: bool = False) -> None:
    start_app(version)
    previous = None
    completed = []
    best = None
    capped_tier = False
    for conc in LADDER:
        reps = []
        sold = 0
        errors = 0
        for rep in range(1, OFFICIAL_REPS + 1):
            tag = f"{version}-unique-c{conc}-r{rep}"
            print(f"[ladder] {tag}", flush=True)
            report = measure(version, "unique", conc, OFFICIAL_SECONDS, STOCK, tag)
            write_json(RESULTS / "ladder" / version / f"c{conc:04d}-r{rep}.json", report)
            reps.append(report)
            sold += report["http_cats"].get("sold_out", 0)
            errors += report["error_total"] + report["http_cats"].get("unavailable", 0)
            if report["drain_capped"]:
                print("[ladder] drain cap reached; this tier will be the last", flush=True)
                capped_tier = True
        med_tps = sorted(r["persisted_tps"] for r in reps)[len(reps) // 2]
        med_qps = sorted(r["entry_success_qps"] for r in reps)[len(reps) // 2]
        point = {"concurrency": conc, "median_persisted_tps": med_tps, "median_entry_qps": med_qps}
        completed.append(point)
        if best is None or med_tps > best["median_persisted_tps"]:
            best = point
        if capped_tier:
            summarize_partial(version, completed, "drain_cap", conc)
            if allow_secondary:
                run_secondary(version, best["concurrency"])
            return
        total_req = sum(r["total_requests"] for r in reps)
        if sold:
            summarize_partial(version, completed, "stock_bound", conc)
            return
        if total_req and errors / total_req > 0.02:
            summarize_partial(version, completed, "error_rate", conc)
            return
        if previous is not None:
            gain_tps = med_tps / previous["median_persisted_tps"] - 1 if previous["median_persisted_tps"] else 0
            gain_qps = med_qps / previous["median_entry_qps"] - 1 if previous["median_entry_qps"] else 0
            if gain_tps < 0.05 and gain_qps < 0.05:
                summarize_partial(version, completed, "saturated", conc)
                if allow_secondary:
                    run_secondary(version, best["concurrency"])
                return
        previous = point
    summarize_partial(version, completed, "ladder_complete", LADDER[-1])
    if allow_secondary and best:
        run_secondary(version, best["concurrency"])


def run_secondary(version: str, conc: int) -> None:
    refuse("auto-chained secondary is disabled; run 'hot-bucket' and 'fallback' separately")


def summarize_partial(version, completed, reason, conc) -> None:
    slim = [{
        "concurrency": p["concurrency"],
        "median_persisted_tps": p["median_persisted_tps"],
        "median_entry_qps": p["median_entry_qps"],
    } for p in completed]
    write_json(RESULTS / f"ladder-{version}-stop.json", {
        "version": version, "stop_reason": reason, "stop_concurrency": conc, "points": slim,
    })
    print(json.dumps({"version": version, "stop": reason, "at": conc, "points": slim}, ensure_ascii=False), flush=True)


def publish(order_id: int, user_id: int) -> None:
    body = json.dumps({"orderId": order_id, "userId": user_id, "voucherId": 1})
    mq_json(
        f"/exchanges/{VHOST}/order.direct.exchange/publish",
        "POST",
        {
            "properties": {"delivery_mode": 2, "content_type": "application/json"},
            "routing_key": "order.create",
            "payload": body,
            "payload_encoding": "string",
        },
    )


def fault_mixed() -> dict:
    """Fault 1 (P0 only): Pre-queued intra-batch mixed conflict recovery.

    Stops ve-p0v-app before publishing 200 interleaved messages (100 new,
    50 duplicate orderId redeliveries, 50 duplicate userId with new orderId)
    so all 200 are queued simultaneously (ready == 200, consumers == 0) before
    P0 starts and pulls them in batch mode.
    """
    stock = 1000
    stop_app()
    reset_state(stock, bucket_plan("unique", stock))
    # Simulate Redis pre-deducted 150 times (100 valid + 50 duplicate-user bypasses)
    redis("SET", "seckill:stock:1", str(stock - 150))
    base_order, base_user = 910_000_000_000, 91_000_000
    # Interleave so a single batch of <=250 sees new + dup_orderId + dup_userId together
    for i in range(100):
        publish(base_order + i, base_user + i)
        if i < 50:
            publish(base_order + i, base_user + i)
            publish(base_order + 500 + i, base_user + i)
    pre_q = queue_state()
    if pre_q.get("ready") != 200 or pre_q.get("consumers") != 0:
        return {
            "verdict": "invalid",
            "reason": f"expected ready=200 consumers=0 before app start, got {pre_q}",
            "pre_queue": pre_q,
        }
    start_app("p0")
    idle = wait_queue_idle(60)
    # Wait for RedisRefundRelayTask to flush all 50 REDIS_REFUND outbox rows
    refund_done = False
    deadline = time.time() + 30
    while time.time() < deadline:
        pending = sql_int("SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=0")
        sent = sql_int("SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=1")
        if pending == 0 and sent >= 50:
            refund_done = True
            break
        time.sleep(0.2)
    orders = sql_int("SELECT COUNT(*) FROM tb_voucher_order")
    expected_id_matches = sql_int(
        f"SELECT COUNT(*) FROM tb_voucher_order WHERE id BETWEEN {base_order} AND {base_order + 99}"
    )
    bogus_id_matches = sql_int(
        f"SELECT COUNT(*) FROM tb_voucher_order WHERE id BETWEEN {base_order + 500} AND {base_order + 549}"
    )
    db_stock = sql_int("SELECT COALESCE(SUM(stock),0) FROM tb_voucher_stock_bucket WHERE voucher_id=1")
    negative = sql_int("SELECT COUNT(*) FROM tb_voucher_stock_bucket WHERE voucher_id=1 AND stock<0")
    redis_stock = int(redis("GET", "seckill:stock:1") or -1)
    refund_set = int(redis("SCARD", "seckill:refund:1") or 0)
    refund_sent = sql_int("SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=1")
    refund_pending = sql_int("SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=0")
    dup = sql_int(
        "SELECT COUNT(*) FROM (SELECT user_id FROM tb_voucher_order GROUP BY user_id, voucher_id HAVING COUNT(*)>1) t"
    )
    dlq = dlq_count()
    evidence = {
        "pre_queue": pre_q,
        "queue_idle": idle,
        "refund_flushed": refund_done,
        "orders": orders,
        "expected_id_matches": expected_id_matches,
        "bogus_id_matches": bogus_id_matches,
        "db_stock": db_stock,
        "negative_buckets": negative,
        "redis_stock": redis_stock,
        "redis_refund_sent": refund_sent,
        "redis_refund_pending": refund_pending,
        "redis_refund_set": refund_set,
        "duplicate_pairs": dup,
        "dlq_messages": dlq,
    }
    evidence["verdict"] = "match" if (
        idle
        and refund_done
        and orders == 100
        and expected_id_matches == 100
        and bogus_id_matches == 0
        and db_stock == 900
        and negative == 0
        and redis_stock == 900
        and refund_sent == 50
        and refund_pending == 0
        and refund_set == 50
        and dup == 0
        and dlq == 0
    ) else "mismatch"
    write_json(RESULTS / "faults" / "mixed.json", evidence)
    if evidence["verdict"] != "match":
        hold_scene("mixed conflict mismatch", evidence)
    return evidence


def fault_kill(conc: int = 32, seconds: int = 15) -> dict:
    """Fault 2 (P0 only): Mid-flight SIGKILL of ve-p0v-app + restart recovery.

    Uses verified load_ids.py (--duration, respecting Connection: close, no retry).
    Only sends SIGKILL when load is live, orders_now > 0, and ready + unacked > 0.
    If the in-flight window is not observed, returns invalid without killing.
    """
    stock = 100000
    start_app("p0")
    reset_state(stock, bucket_plan("unique", stock))
    info = docker_inspect("ve-p0v-app")
    pid = info["State"]["Pid"]
    top = run(["docker", "top", "ve-p0v-app"], check=False).stdout
    if "app.jar" not in top or str(pid) == "0":
        return {"verdict": "untested", "reason": "app pid not visible before injection"}
    t_load_start = time.time()
    proc = subprocess.Popen(
        [
            "docker", "exec",
            "-e", "TARGET_HOST=ve-p0v-app", "-e", "TARGET_PORT=8081",
            "ve-p0v-probe", "python", "/work/load_ids.py", str(conc), str(seconds),
            "--duration", "--users=unique",
            "--ids-out", "/work/logs/kill-ids.txt",
            "--uncertain-out", "/work/logs/kill-unc.txt",
        ],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace",
    )
    hit = None
    for _ in range(300):
        if proc.poll() is not None:
            break
        q = queue_state()
        orders_now = sql_int("SELECT COUNT(*) FROM tb_voucher_order")
        inflight = q.get("ready", 0) + q.get("unacked", 0)
        if orders_now > 0 and inflight > 0 and proc.poll() is None:
            hit = {
                "queue": q,
                "orders_now": orders_now,
                "host_pid": pid,
                "elapsed_since_load_start_sec": round(time.time() - t_load_start, 3),
                "at": time.time(),
            }
            break
        time.sleep(0.05)
    if hit is None:
        proc.wait(timeout=180)
        res = {
            "verdict": "invalid",
            "reason": "in-flight window was not observed; app was not killed",
            "queue_after": queue_state(),
        }
        write_json(RESULTS / "faults" / "kill.json", res)
        return res
    run(["docker", "kill", "--signal=KILL", "ve-p0v-app"], timeout=30)
    time.sleep(1)
    after = docker_inspect("ve-p0v-app")
    exit_code = after["State"]["ExitCode"] if after else None
    killed = after is not None and after["State"]["Status"] != "running" and exit_code != 0
    out, _ = proc.communicate(timeout=180)
    if not killed:
        res = {"verdict": "invalid", "reason": "kill did not stop the labeled app", "hit": hit, "exit_code": exit_code}
        write_json(RESULTS / "faults" / "kill.json", res)
        return res
    run(["docker", "start", "ve-p0v-app"], timeout=30)
    # Rebind app container id after restart (same container, label verified)
    restarted = docker_inspect("ve-p0v-app")
    if restarted is None or (restarted["Config"].get("Labels") or {}).get("p0v.run") != RUN_ID:
        refuse("app container identity lost after restart")
    BOUND["ve-p0v-app"] = restarted["Id"]
    deadline = time.time() + 120
    ready = False
    while time.time() < deadline:
        if app_ready():
            ready = True
            break
        time.sleep(1)
    consumers_after = 0
    if ready:
        for _ in range(30):
            q_after = queue_state()
            consumers_after = int(q_after.get("consumers", 0))
            if consumers_after == 4:
                break
            time.sleep(1)
    idle = wait_queue_idle(120) if ready else False
    dlq = dlq_count()
    ids = []
    unc = []
    idf, unf = LOGS / "kill-ids.txt", LOGS / "kill-unc.txt"
    if idf.exists():
        ids = [ln.strip() for ln in idf.read_text(encoding="utf-8").splitlines() if ln.strip()]
    if unf.exists():
        unc = [ln.strip() for ln in unf.read_text(encoding="utf-8").splitlines() if ln.strip()]
    recon = reconcile(stock, ids, unc) if ready else {}
    redis_users = recon.get("redis_users", 0)
    orders = recon.get("orders", 0)
    redis_db_gap = redis_users - orders if recon else None
    stock_gap = (recon.get("db_stock", 0) - recon.get("redis_stock", 0)) if recon else None
    # Hard crash-recovery pass criteria:
    # 1. Zero confirmed orders lost, zero duplicates, zero negative buckets, DB stock conserved
    # 2. Every extra DB order is accounted for in uncertain HTTP requests
    # 3. Any Redis-DB gap is strictly >= 0 (no oversell), equals db_stock - redis_stock,
    #    and is bounded by uncertain responses caught between Redis Lua and MQ publish.
    passed = bool(
        ready
        and consumers_after == 4
        and idle
        and dlq == 0
        and recon
        and recon["confirmed_persisted"]
        and recon["db_stock_conserved"]
        and recon["redis_stock_conserved"]
        and recon["extra_orders_not_uncertain"] == 0
        and recon["negative_buckets"] == 0
        and recon["duplicate_pairs"] == 0
        and redis_db_gap is not None
        and redis_db_gap >= 0
        and redis_db_gap == stock_gap
        and redis_db_gap <= recon["uncertain_responses"]
    )
    client_summary = None
    for ln in reversed(out.splitlines()):
        if ln.startswith("{"):
            try:
                client_summary = json.loads(ln)
            except Exception:
                pass
            break
    result = {
        "verdict": "match" if passed else "mismatch",
        "window": hit,
        "killed": True,
        "kill_exit_code": exit_code,
        "restart_ready": ready,
        "consumers_after_restart": consumers_after,
        "queue_idle": idle,
        "dlq_messages": dlq,
        "reconcile": recon,
        "redis_db_gap": redis_db_gap,
        "db_minus_redis_stock_gap": stock_gap,
        "client_summary": {
            k: client_summary.get(k)
            for k in ("total", "confirmed_ids", "uncertain", "error_total", "error_breakdown", "keepalive_reconnects")
        } if client_summary else None,
    }
    write_json(RESULTS / "faults" / "kill.json", result)
    if result["verdict"] == "mismatch":
        hold_scene("kill reconcile mismatch", result)
    return result


def seed_expired(count: int) -> None:
    reset_state(count, [0] * BUCKETS, expire_seconds=60, check_sum=False, redis_stock=0)
    redis("DEL", "seckill:refund:1")
    redis("SET", "seckill:stock:1", "0")
    base_oid, base_uid = 930_000_000_000, 93_000_000
    for start in range(0, count, 500):
        rows = []
        uids = []
        for i in range(start, min(start + 500, count)):
            rows.append(
                f"({base_oid + i},{base_uid + i},1,{i % 16},0,DATE_SUB(NOW(), INTERVAL 1200 SECOND))"
            )
            uids.append(str(base_uid + i))
        sql(
            "INSERT INTO tb_voucher_order(id,user_id,voucher_id,stock_bucket_id,status,create_time) VALUES "
            + ",".join(rows),
            mutate=True,
        )
        redis("SADD", "seckill:order:1", *uids)


def fault_refund_and_redis(count: int = 10000, redis_down_sec: int = 5) -> dict:
    """Fault 3 (P0 only): 10k expired-order burst refund + idempotent replay + real Redis outage.

    Stops ve-p0v-app before seeding so OrderTimeoutScanTask never races with seeding.
    """
    # --- Part A: 10,000 expired orders burst + 100-row idempotent replay ---
    stop_app()
    seed_expired(count)
    pre_orders = sql_int("SELECT COUNT(*) FROM tb_voucher_order WHERE status=0")
    pre_order_set = int(redis("SCARD", "seckill:order:1") or 0)
    if pre_orders != count or pre_order_set != count:
        refuse(f"seed_expired pre-condition failed: orders={pre_orders} order_set={pre_order_set}")

    start_app("p0")
    t0 = time.time()
    first_progress = db_done = redis_done = None
    deadline = t0 + 180
    while time.time() < deadline:
        refunded = sql_int("SELECT COUNT(*) FROM tb_voucher_order WHERE status=3")
        sent = sql_int("SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=1")
        if first_progress is None and (refunded > 0 or sent > 0):
            first_progress = time.time()
        if db_done is None and refunded == count:
            db_done = time.time()
        if refunded == count and sent == count:
            redis_done = time.time()
            break
        time.sleep(0.2)
    db_stock = sql_int("SELECT COALESCE(SUM(stock),0) FROM tb_voucher_stock_bucket WHERE voucher_id=1")
    buckets_after = bucket_stocks_map()
    redis_stock = int(redis("GET", "seckill:stock:1") or -1)
    order_set_after = int(redis("SCARD", "seckill:order:1") or -1)
    refund_set_after = int(redis("SCARD", "seckill:refund:1") or -1)
    replay_before = redis_stock

    # Idempotent replay of 100 already-sent REDIS_REFUND rows
    sql(
        "UPDATE tb_local_message SET status=0, next_retry_time=NOW() "
        "WHERE biz_type='REDIS_REFUND' AND status=1 LIMIT 100",
        mutate=True,
    )
    replay_deadline = time.time() + 15
    while time.time() < replay_deadline:
        if sql_int("SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=0") == 0:
            break
        time.sleep(0.2)
    replay_after = int(redis("GET", "seckill:stock:1") or -1)
    pending = sql_int("SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=0")
    db_sec = round(db_done - t0, 3) if db_done else None
    redis_sec = round(redis_done - t0, 3) if redis_done else None
    replay_ok = (
        db_done is not None
        and redis_done is not None
        and db_stock == count
        and replay_before == count
        and replay_after == count
        and pending == 0
        and order_set_after == 0
        and refund_set_after == count
    )
    replay = {
        "verdict": "match" if replay_ok else "mismatch",
        "count": count,
        "stock_before_replay": replay_before,
        "stock_after_replay": replay_after,
        "pending_after_replay": pending,
        "stock_unchanged": replay_before == replay_after == count,
        "db_stock": db_stock,
        "bucket_stocks_after": buckets_after,
        "order_set_after": order_set_after,
        "refund_set_after": refund_set_after,
        "db_sec": db_sec,
        "db_refund_tps": round(count / db_sec, 2) if db_sec and db_sec > 0 else None,
        "redis_sec": redis_sec,
        "redis_relay_tps": round(count / redis_sec, 2) if redis_sec and redis_sec > 0 else None,
        "first_progress_offset_sec": round(first_progress - t0, 3) if first_progress else None,
    }

    # --- Part B: Real Redis disconnect mid-relay on a fresh pending batch ---
    stop_app()
    seed_expired(count)
    start_app("p0")
    hit = None
    deadline = time.time() + 45
    while time.time() < deadline:
        pending_now = sql_int("SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=0")
        sent_now = sql_int("SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=1")
        if sent_now > 0 and pending_now > 1000:
            hit = {"pending": pending_now, "sent": sent_now, "at": time.time()}
            break
        time.sleep(0.05)
    disconnect = {"verdict": "invalid", "reason": "in-flight relay window not observed; redis was not stopped"}
    if hit:
        run(["docker", "stop", "ve-p0v-redis"], timeout=30)
        redis_stopped_info = docker_inspect("ve-p0v-redis")
        redis_was_stopped = redis_stopped_info is not None and redis_stopped_info["State"]["Status"] != "running"
        time.sleep(max(int(redis_down_sec), 1))
        logs = run(["docker", "logs", "--since", "30s", "ve-p0v-app"], check=False)
        text = (logs.stdout or "") + "\n" + (logs.stderr or "")
        marker = "REDIS_REFUND" in text or "Redis" in text or "Connection" in text
        pending_during = sql_int("SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=0")
        run(["docker", "start", "ve-p0v-redis"], timeout=30)
        time.sleep(2)
        info = docker_inspect("ve-p0v-redis")
        if info is None or (info["Config"].get("Labels") or {}).get("p0v.run") != RUN_ID:
            refuse("redis container identity lost after restart")
        BOUND["ve-p0v-redis"] = info["Id"]
        deadline = time.time() + 180
        recovered = False
        while time.time() < deadline:
            if (
                sql_int("SELECT COUNT(*) FROM tb_voucher_order WHERE status=3") == count
                and sql_int("SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=0") == 0
                and sql_int("SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=1") == count
            ):
                recovered = True
                break
            time.sleep(0.5)
        final_stock = int(redis("GET", "seckill:stock:1") or -1)
        order_set_final = int(redis("SCARD", "seckill:order:1") or -1)
        refund_set_final = int(redis("SCARD", "seckill:refund:1") or 0)
        db_stock_after = sql_int("SELECT COALESCE(SUM(stock),0) FROM tb_voucher_stock_bucket WHERE voucher_id=1")
        over_refund = final_stock > count or db_stock_after > count
        if not (redis_was_stopped and marker and pending_during > 0):
            disc_verdict = "invalid"
            disc_reason = "outage window or app redis failure log not observed"
        elif recovered and final_stock == count and db_stock_after == count and order_set_final == 0 and refund_set_final == count and not over_refund:
            disc_verdict = "match"
            disc_reason = None
        else:
            disc_verdict = "mismatch"
            disc_reason = "post-recovery stock/set/outbox mismatch"
        disconnect = {
            "verdict": disc_verdict,
            "reason": disc_reason,
            "window": hit,
            "redis_down_sec": redis_down_sec,
            "redis_was_stopped": redis_was_stopped,
            "log_marker": marker,
            "pending_during": pending_during,
            "recovered": recovered,
            "final_redis_stock": final_stock,
            "order_set_final": order_set_final,
            "refund_set_final": refund_set_final,
            "db_stock": db_stock_after,
            "over_refund": over_refund,
        }
    out = {"replay": replay, "disconnect": disconnect}
    write_json(RESULTS / "faults" / "refund.json", out)
    if replay["verdict"] == "mismatch" or disconnect["verdict"] == "mismatch":
        hold_scene("refund/redis fault mismatch", out)
    return out


def summary() -> None:
    protected_ok = {}
    for name, cid in PROTECTED_IDS.items():
        info = docker_inspect(name)
        protected_ok[name] = bool(info and info["Id"] == cid and info["State"]["Status"] == "running")
    report = {
        "p0_sha": git(REPO, "rev-parse", "HEAD"),
        "baseline_sha": git(base_repo(), "rev-parse", "HEAD"),
        "baseline_dirty": git(base_repo(), "status", "--porcelain", "--untracked-files=no"),
        "p0_tracked_dirty": git(REPO, "status", "--porcelain", "--untracked-files=no"),
        "protected_unchanged": protected_ok,
        "scene_hold": HOLD.exists(),
    }
    write_json(RESULTS / "summary-meta.json", report)
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


def main() -> None:
    flags = {arg for arg in sys.argv[1:] if arg.startswith("--")}
    pos = [arg for arg in sys.argv[1:] if not arg.startswith("--")]
    step = pos[0] if pos else ""
    ignore_conn_close = "--ignore-conn-close" in flags
    if not step:
        refuse(
            "explicit subcommand required (no auto-chaining): "
            "preflight | build | smoke | single | hot-bucket | fallback | fault-mixed | fault-kill | fault-refund"
        )
    if step == "preflight":
        preflight()
        return
    if step == "build":
        bind_stack()
        build_all()
        return
    if step == "smoke":
        bind_stack()
        which = pos[1] if len(pos) > 1 else "p0"
        smoke(which)
        summary()
        return
    if step in ("single", "hot-bucket", "fallback"):
        if len(pos) < 3:
            refuse(f"usage: p0v_harness.py {step} <baseline|p0> <concurrency> [reps] [seconds] [--ignore-conn-close]")
        bind_stack()
        scenario = "unique" if step == "single" else step
        version = pos[1]
        conc = int(pos[2])
        reps = int(pos[3]) if len(pos) > 3 else OFFICIAL_REPS
        seconds = int(pos[4]) if len(pos) > 4 else OFFICIAL_SECONDS
        run_single_scenario(version, scenario, conc, reps=reps, seconds=seconds, ignore_conn_close=ignore_conn_close)
        summary()
        return
    if step == "fault-mixed":
        bind_stack()
        res = fault_mixed()
        print(json.dumps(res, ensure_ascii=False, indent=2), flush=True)
        summary()
        return
    if step == "fault-kill":
        bind_stack()
        conc = int(pos[1]) if len(pos) > 1 else 32
        seconds = int(pos[2]) if len(pos) > 2 else 15
        res = fault_kill(conc=conc, seconds=seconds)
        print(json.dumps(res, ensure_ascii=False, indent=2), flush=True)
        summary()
        return
    if step == "fault-refund":
        bind_stack()
        count = int(pos[1]) if len(pos) > 1 else 10000
        down_sec = int(pos[2]) if len(pos) > 2 else 5
        res = fault_refund_and_redis(count=count, redis_down_sec=down_sec)
        print(json.dumps(res, ensure_ascii=False, indent=2), flush=True)
        summary()
        return
    if step == "ladder":
        bind_stack()
        which = pos[1] if len(pos) > 1 else "p0"
        ladder(which, allow_secondary=False)
        summary()
        return
    refuse(f"unknown or disabled auto-chain subcommand: {step!r}")


if __name__ == "__main__":
    main()
