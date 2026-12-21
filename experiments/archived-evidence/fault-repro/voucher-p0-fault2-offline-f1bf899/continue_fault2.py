"""Finish fault2 gates and start the app. Exposed image ports are not host mappings."""
import json
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899")
RUN = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault2-20261212")


def run(args, check=True):
    proc = subprocess.run(args, text=True, capture_output=True)
    if check and proc.returncode != 0:
        err = "\n".join(ln for ln in (proc.stderr + proc.stdout).splitlines() if "password" not in ln.lower())
        raise SystemExit(f"failed {args[:3]} {err[:400]}")
    return proc


def host_unpublished(name: str) -> None:
    info = json.loads(run(["docker", "inspect", name]).stdout)[0]
    bindings = info["HostConfig"].get("PortBindings") or {}
    ports = info["NetworkSettings"].get("Ports") or {}
    published = {key: value for key, value in ports.items() if value}
    print(name, "bindings", bindings or {}, "published", published or {})
    if bindings or published:
        raise SystemExit(f"{name} publishes a host port")


host_unpublished("ve-p0vfault2-mysql")
host_unpublished("ve-p0vfault2-redis")

sql = (
    "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='voucher_p0vfault2'; "
    "SHOW TABLES FROM voucher_p0vfault2; "
    "SELECT run_id FROM p0v_sentinel WHERE id=1; "
    "SELECT DATABASE(); "
    "SELECT @@innodb_flush_log_at_trx_commit, @@sync_binlog, @@innodb_buffer_pool_size; "
    "SELECT NAME, STATUS, COUNT FROM information_schema.INNODB_METRICS WHERE NAME='lock_deadlocks'; "
    "SELECT COUNT(*) FROM information_schema.PROCESSLIST;"
)
out = run([
    "docker", "exec", "ve-p0vfault2-mysql", "sh", "-c",
    "mysql -uroot -p\"$MYSQL_ROOT_PASSWORD\" -N voucher_p0vfault2 -e \"" + sql + "\"",
])
print("SQL")
print("\n".join(ln for ln in out.stdout.splitlines() if "password" not in ln.lower()))
if out.returncode != 0:
    raise SystemExit("sql failed")

users = run([
    "docker", "exec", "ve-p0vfault2-mysql", "sh", "-c",
    "mysql -uroot -p\"$MYSQL_ROOT_PASSWORD\" -N -e \"SELECT user, host FROM mysql.user ORDER BY user, host\"",
])
print("USERS")
print("\n".join(ln for ln in users.stdout.splitlines() if "password" not in ln.lower()))
rows = [ln.strip() for ln in users.stdout.splitlines() if ln.strip()]
allowed = {"mysql.infoschema\tlocalhost", "mysql.session\tlocalhost", "mysql.sys\tlocalhost", "root\t%", "root\tlocalhost"}
if set(rows) != allowed:
    raise SystemExit("account set is not the existing root-only shape")

grants = run([
    "docker", "exec", "ve-p0vfault2-mysql", "sh", "-c",
    "mysql -uroot -p\"$MYSQL_ROOT_PASSWORD\" -N -e \"SHOW GRANTS FOR 'root'@'%'; SHOW GRANTS FOR 'root'@'localhost'\"",
])
blob = "\n".join(raw.split(" IDENTIFIED ", 1)[0] for raw in grants.stdout.splitlines())
for token in ("PROCESS", "SYSTEM_VARIABLES_ADMIN", "ON *.*", "GRANT OPTION"):
    print("grant_has", token, token in blob)
    if token not in blob:
        raise SystemExit(f"missing approved admin capability {token}")

deadline = time.time() + 60
ready = False
while time.time() < deadline:
    ping = run(["docker", "exec", "ve-p0vfault2-mq", "rabbitmq-diagnostics", "-q", "ping"], check=False)
    if ping.returncode == 0:
        ready = True
        break
    time.sleep(2)
print("rabbit", "up" if ready else "down")
if not ready:
    raise SystemExit("rabbit did not become ready")

net = json.loads(run(["docker", "network", "inspect", "ve-p0vfault2-net"]).stdout)[0]
members = sorted(item["Name"] for item in net["Containers"].values())
print("members", members)
fin = json.loads(run(["docker", "inspect", "finservice-mysql84"]).stdout)[0]
if fin["State"]["Status"] != "running" or "ve-p0vfault2-net" in fin["NetworkSettings"]["Networks"]:
    raise SystemExit("fin boundary failed")
identity = {"protected_mysql_id": fin["Id"], "network_id": net["Id"], "containers": {}}
for name in ("ve-p0vfault2-mysql", "ve-p0vfault2-redis", "ve-p0vfault2-mq", "ve-p0vfault2-probe"):
    item = json.loads(run(["docker", "inspect", name]).stdout)[0]
    vols = sorted(m["Name"] for m in item.get("Mounts") or [] if m.get("Type") == "volume")
    identity["containers"][name] = {"id": item["Id"], "image_id": item["Image"], "volumes": vols}
    if item["State"]["Status"] != "running" or list(item["NetworkSettings"]["Networks"]) != ["ve-p0vfault2-net"]:
        raise SystemExit(f"identity mismatch {name}")
(ROOT / "fault2-identity.json").write_text(json.dumps(identity, indent=2) + "\n", encoding="utf-8")
print("IDENTITY_OK")

secrets = {}
for line in (ROOT / "fault2.secrets.env").read_text(encoding="utf-8").splitlines():
    key, value = line.split("=", 1)
    secrets[key] = value
os.environ.update(secrets)
os.environ["P0V_MYSQL_USER"] = "root"
os.environ["P0V_PROTECTED_MYSQL"] = "finservice-mysql84"
os.environ["P0V_PROTECTED_MYSQL_PORT"] = "33306"
os.environ["P0V_EXPECTED_STACK_IDENTITY_FILE"] = str(ROOT / "fault2-identity.json")
os.environ.pop("P0V_DIAG_TOMCAT_MAX_KEEP_ALIVE", None)
os.environ.pop("P0V_BASE_REPO", None)
sys.path.insert(0, str(RUN))
os.chdir(RUN)
import p0v_harness as h
h.init_batch("app-start")
try:
    meta = h.start_app("p0")
except SystemExit as exc:
    print("APP_EXIT", exc.code)
    raise
except Exception as exc:
    text = str(exc)
    for secret in secrets.values():
        text = text.replace(secret, "<redacted>")
    print("APP_ERROR", type(exc).__name__, text[:500])
    raise SystemExit(1) from None
print("APP_CONSUMERS", meta.get("consumers"), "expected", meta.get("expected_consumers"))
print("APP_JAR", meta.get("jar_container_sha256"))
queues = run(["docker", "exec", "ve-p0vfault2-mq", "rabbitmqctl", "list_queues", "-p", "p0vfault2", "name", "messages", "consumers", "durable"])
print("QUEUES")
print("\n".join(ln for ln in queues.stdout.splitlines() if not ln.startswith("Timeout")))
