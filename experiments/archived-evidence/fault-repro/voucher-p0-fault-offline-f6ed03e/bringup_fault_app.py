"""Wait for the fault infra, pin identity, start the idle app, and check ACK/confirm."""
import base64
import hashlib
import json
import re
import subprocess
import time
from pathlib import Path

RUN = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault-20261212")
JAR = RUN / "jars" / "p0-a3f5c490.jar"
JAR_SHA = "6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8"
FIN = "4802a63d4c8f1d86e21f43ed70afcbd0633eea0e2b0b7866ffa1e6e18d415be2"
INFRA = ("ve-p0vfault-mysql", "ve-p0vfault-redis", "ve-p0vfault-mq", "ve-p0vfault-probe")
VOLUMES = {
    "ve-p0vfault-mysql": ["ve-p0v-fault-20261212-mysql"],
    "ve-p0vfault-redis": ["ve-p0v-fault-20261212-redis"],
    "ve-p0vfault-mq": ["ve-p0v-fault-20261212-mq"],
    "ve-p0vfault-probe": [],
}


def run(cmd):
    proc = subprocess.run(cmd, capture_output=True)
    if proc.returncode != 0:
        err = proc.stderr.decode("utf-8", "replace")
        raise SystemExit(f"failed {cmd[:3]} {err[:240]}")
    return proc.stdout


deadline = time.time() + 90
health = "starting"
while time.time() < deadline:
    info = json.loads(run(["docker", "inspect", "ve-p0vfault-mysql"]))[0]
    health = info["State"].get("Health", {}).get("Status", "none")
    if health == "healthy":
        break
    time.sleep(3)
print("mysql_health", health)
if health != "healthy":
    raise SystemExit(2)

sql = run([
    "docker", "exec", "ve-p0vfault-mysql", "sh", "-c",
    'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" -N voucher_p0vfault -e '
    '"SELECT @@innodb_flush_log_at_trx_commit, @@sync_binlog, @@innodb_buffer_pool_size, run_id FROM p0v_sentinel"',
]).decode("utf-8", "replace")
print("durability", " ".join(ln for ln in sql.splitlines() if "password" not in ln.lower()))

vhosts = run(["docker", "exec", "ve-p0vfault-mq", "rabbitmqctl", "list_vhosts", "name"]).decode()
names = [ln.strip() for ln in vhosts.splitlines() if ln.strip() and ln.strip() not in {"name", "Listing queues for vhost p0vfault ..."} and not ln.startswith("Timeout") and not ln.startswith("Listing")]
print("vhosts", names)

net = json.loads(run(["docker", "network", "inspect", "ve-p0vfault-net"]))[0]
print("members", sorted(item["Name"] for item in net["Containers"].values()))
identity = {"protected_mysql_id": "", "network_id": net["Id"], "containers": {}}
for name in INFRA:
    info = json.loads(run(["docker", "inspect", name]))[0]
    volumes = sorted(m["Name"] for m in info.get("Mounts") or [] if m.get("Type") == "volume")
    nets = sorted(info["NetworkSettings"]["Networks"])
    label = (info["Config"].get("Labels") or {}).get("p0v.run")
    print(name, info["State"]["Status"], info["Id"], info["Image"], volumes, nets, label)
    if info["State"]["Status"] != "running" or nets != ["ve-p0vfault-net"] or label != "ve-p0v-fault-20261212" or volumes != VOLUMES[name]:
        raise SystemExit(f"identity mismatch {name}")
    identity["containers"][name] = {"id": info["Id"], "image_id": info["Image"], "volumes": volumes}

fin = json.loads(run(["docker", "inspect", "finservice-mysql84"]))[0]
identity["protected_mysql_id"] = fin["Id"]
fin_nets = sorted(fin["NetworkSettings"]["Networks"])
ports = json.dumps(fin["NetworkSettings"].get("Ports") or {})
print("fin", fin["State"]["Status"], fin["Id"] == FIN, fin_nets, "33306" in ports, "ve-p0vfault-net" in fin_nets)
if fin["Id"] != FIN or "ve-p0vfault-net" in fin_nets or fin["State"]["Status"] != "running":
    raise SystemExit("fin boundary failed")
for other in ("ve-p0v2-mysql", "ve-p0vs2re-mysql", "ve-p0vdiag-mysql", "ve-s2fix-mysql"):
    info = json.loads(run(["docker", "inspect", other]))[0]
    nets = sorted(info["NetworkSettings"]["Networks"])
    print("other", other, info["State"]["Status"], "on_fault", "ve-p0vfault-net" in nets)
    if "ve-p0vfault-net" in nets:
        raise SystemExit("foreign container on fault network")

out = Path(r"D:\wyl\voucher-p0-fault-offline-f6ed03e\expected-stack-identity.json")
out.write_text(json.dumps(identity, indent=2) + "\n", encoding="utf-8")

compose = (RUN / "compose.yml").read_text(encoding="utf-8")
mysql_pw = re.search(r"^\s*MYSQL_ROOT_PASSWORD: ([0-9a-f]+)$", compose, re.M).group(1)
rabbit_pw = re.search(r"^\s*RABBITMQ_DEFAULT_PASS: ([0-9a-f]+)$", compose, re.M).group(1)
if hashlib.sha256(JAR.read_bytes()).hexdigest() != JAR_SHA:
    raise SystemExit("jar drifted")
if subprocess.run(["docker", "inspect", "ve-p0vfault-app"], capture_output=True).returncode == 0:
    raise SystemExit("app already exists")
started = subprocess.run([
    "docker", "run", "-d",
    "--name", "ve-p0vfault-app",
    "--network", "ve-p0vfault-net",
    "--label", "p0v.run=ve-p0v-fault-20261212",
    "-e", "TZ=Asia/Shanghai",
    "-e", "JAVA_TOOL_OPTIONS=-Duser.timezone=Asia/Shanghai",
    "-p", "127.0.0.1:18121:8081",
    "-v", f"{JAR}:/app/app.jar:ro",
    "eclipse-temurin:17-jre",
    "java", "-jar", "/app/app.jar",
    "--server.port=8081",
    "--spring.datasource.url=jdbc:mysql://mysql:3306/voucher_p0vfault?useSSL=false&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true&rewriteBatchedStatements=true",
    "--spring.datasource.username=root",
    "--spring.datasource.password=" + mysql_pw,
    "--spring.datasource.hikari.maximum-pool-size=10",
    "--spring.data.redis.host=redis",
    "--spring.data.redis.port=6379",
    "--spring.rabbitmq.host=rabbitmq",
    "--spring.rabbitmq.port=5672",
    "--spring.rabbitmq.username=p0vfault",
    "--spring.rabbitmq.password=" + rabbit_pw,
    "--spring.rabbitmq.virtual-host=p0vfault",
    "--seckill.rate-limit.enabled=false",
    "--seckill.order-consumer.concurrency=4",
    "--seckill.order-consumer.batch-size=250",
    "--seckill.order-consumer.prefetch=500",
    "--seckill.order-consumer.receive-timeout-ms=10",
], capture_output=True)
if started.returncode != 0:
    raise SystemExit("app start failed")
print("app_started", started.stdout.decode().strip()[:12])
sha = subprocess.run(["docker", "exec", "ve-p0vfault-app", "sha256sum", "/app/app.jar"], capture_output=True, text=True)
print("jar_in_container", sha.stdout.split()[0] == JAR_SHA)
ready = False
end = time.time() + 120
while time.time() < end:
    probe = subprocess.run([
        "docker", "exec", "ve-p0vfault-probe", "python", "-c",
        "import urllib.request; urllib.request.urlopen('http://ve-p0vfault-app:8081/api/voucher/1', timeout=2).read()",
    ], capture_output=True)
    if probe.returncode == 0:
        ready = True
        break
    time.sleep(2)
print("app_ready", ready)
if not ready:
    raise SystemExit(2)

token = base64.b64encode(f"p0vfault:{rabbit_pw}".encode()).decode()
raw = run([
    "docker", "exec", "ve-p0vfault-mq", "wget", "-q", "-O-", "-T", "10",
    "--header", "Authorization: Basic " + token,
    "http://127.0.0.1:15672/api/consumers/p0vfault",
])
consumers = json.loads(raw)
acks = sorted({(c.get("queue", {}) or {}).get("name"): c.get("ack_required") for c in consumers}.items())
print("consumer_ack", acks)
channels = json.loads(run([
    "docker", "exec", "ve-p0vfault-mq", "wget", "-q", "-O-", "-T", "10",
    "--header", "Authorization: Basic " + token,
    "http://127.0.0.1:15672/api/channels",
]))
confirms = sorted({bool(ch.get("confirm")) for ch in channels})
print("channel_confirm_values", confirms, "channel_count", len(channels))
qs = subprocess.run([
    "docker", "exec", "ve-p0vfault-mq", "rabbitmqctl", "list_queues", "-p", "p0vfault",
    "name", "messages", "consumers", "durable",
], capture_output=True, text=True)
print("\n".join(ln for ln in qs.stdout.splitlines() if not ln.startswith("Timeout")))
print("orders_sent", 0)
