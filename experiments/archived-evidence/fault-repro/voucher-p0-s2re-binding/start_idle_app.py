"""Start the pinned app so Spring can declare empty queues. Does not send orders."""
import hashlib
import json
import re
import subprocess
import time
import urllib.request
from pathlib import Path

RUN = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-s2re-20261212")
JAR = RUN / "jars" / "p0-a3f5c490.jar"
JAR_SHA = "6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8"
compose = (RUN / "compose.yml").read_text(encoding="utf-8")


def pick(key: str) -> str:
    match = re.search(rf"^\s*{key}: ([0-9a-f]+)$", compose, re.M)
    if not match:
        raise SystemExit(f"missing {key}")
    return match.group(1)


mysql_pw = pick("MYSQL_ROOT_PASSWORD")
rabbit_pw = pick("RABBITMQ_DEFAULT_PASS")
if "RABBITMQ_DEFAULT_USER: p0vs2re" not in compose:
    raise SystemExit("rabbit user is not the dedicated account")
if hashlib.sha256(JAR.read_bytes()).hexdigest() != JAR_SHA:
    raise SystemExit("jar hash drifted before start")

proc = subprocess.run(["docker", "inspect", "ve-p0vs2re-app"], capture_output=True)
if proc.returncode == 0:
    raise SystemExit("app already exists; not replacing it")

cmd = [
    "docker", "run", "-d",
    "--name", "ve-p0vs2re-app",
    "--network", "ve-p0vs2re-net",
    "--label", "p0v.run=ve-p0v-s2re-20261212",
    "-e", "TZ=Asia/Shanghai",
    "-e", "JAVA_TOOL_OPTIONS=-Duser.timezone=Asia/Shanghai",
    "-p", "127.0.0.1:18111:8081",
    "-v", f"{JAR}:/app/app.jar:ro",
    "eclipse-temurin:17-jre",
    "java", "-jar", "/app/app.jar",
    "--server.port=8081",
    "--spring.datasource.url=jdbc:mysql://mysql:3306/voucher_p0vs2re?useSSL=false&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true&rewriteBatchedStatements=true",
    "--spring.datasource.username=root",
    "--spring.datasource.password=" + mysql_pw,
    "--spring.datasource.hikari.maximum-pool-size=10",
    "--spring.data.redis.host=redis",
    "--spring.data.redis.port=6379",
    "--spring.rabbitmq.host=rabbitmq",
    "--spring.rabbitmq.port=5672",
    "--spring.rabbitmq.username=p0vs2re",
    "--spring.rabbitmq.password=" + rabbit_pw,
    "--spring.rabbitmq.virtual-host=p0vs2re",
    "--seckill.rate-limit.enabled=false",
    "--seckill.order-consumer.concurrency=4",
    "--seckill.order-consumer.batch-size=250",
    "--seckill.order-consumer.prefetch=500",
    "--seckill.order-consumer.receive-timeout-ms=10",
]
started = subprocess.run(cmd, capture_output=True)
if started.returncode != 0:
    err = started.stderr.decode("utf-8", "replace")
    raise SystemExit("docker run failed " + " ".join(ln for ln in err.splitlines() if "password" not in ln.lower())[:500])
print("container_started", started.stdout.decode().strip()[:12])

sha = subprocess.run(["docker", "exec", "ve-p0vs2re-app", "sha256sum", "/app/app.jar"], capture_output=True, text=True)
print("in_container_jar_match", sha.stdout.split()[0] == JAR_SHA)

deadline = time.time() + 120
ready = False
while time.time() < deadline:
    probe = subprocess.run(
        ["docker", "exec", "ve-p0vs2re-probe", "python", "-c",
         "import urllib.request; urllib.request.urlopen('http://ve-p0vs2re-app:8081/api/voucher/1', timeout=2).read()"],
        capture_output=True,
    )
    if probe.returncode == 0:
        ready = True
        break
    time.sleep(2)
print("app_ready", ready)
if not ready:
    logs = subprocess.run(["docker", "logs", "--tail", "40", "ve-p0vs2re-app"], capture_output=True)
    text = (logs.stdout + logs.stderr).decode("utf-8", "replace")
    print("\n".join(ln for ln in text.splitlines() if "password" not in ln.lower())[-20:])
    raise SystemExit(2)

q = subprocess.run(
    ["docker", "exec", "ve-p0vs2re-mq", "rabbitmqctl", "list_queues", "-p", "p0vs2re", "name", "messages", "consumers", "durable"],
    capture_output=True,
)
print("\n".join(ln for ln in q.stdout.decode("utf-8", "replace").splitlines() if not ln.startswith("Timeout")))
info = json.loads(subprocess.check_output(["docker", "inspect", "ve-p0vs2re-app"]))[0]
nets = sorted(info["NetworkSettings"]["Networks"])
print("app_net", nets, "label", info["Config"]["Labels"].get("p0v.run"), "status", info["State"]["Status"])
log = subprocess.run(["docker", "logs", "ve-p0vs2re-app"], capture_output=True)
text = (log.stdout + log.stderr).decode("utf-8", "replace")
for banned in ("127.0.0.1:3307", "voucher_engine", "33306", "finservice", "ve-p0v2-", "localhost"):
    print("log_has", banned, banned in text)
print("orders_sent", 0)
