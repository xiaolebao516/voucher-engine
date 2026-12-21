"""Create ve-p0v-fault2-20261212 from the reviewed template. No GRANT. Stop on any gate miss."""
import hashlib
import json
import secrets
import shutil
import subprocess
import time
from pathlib import Path

ROOT = Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899")
RUN = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault2-20261212")
JAR_SRC = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-s2re-20261212\jars\p0-a3f5c490.jar")
INIT_SHA = "6e903e0dfd09de9bb9992531415ae8a3087a4691908d9825adfd555a626dcb24"
JAR_SHA = "6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8"
SECRET_PATH = ROOT / "fault2.secrets.env"


def run(args, env=None, check=True):
    proc = subprocess.run(args, text=True, capture_output=True, env=env)
    if check and proc.returncode != 0:
        err = "\n".join(
            ln for ln in (proc.stderr + proc.stdout).splitlines()
            if "password" not in ln.lower() and "authorization" not in ln.lower()
        )
        raise SystemExit(f"failed {args[:4]} {err[:400]}")
    return proc


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


print("PRECHECK")
if RUN.exists():
    raise SystemExit("run directory already exists")
for kind, args in (
    ("container", ["docker", "ps", "-a", "--filter", "name=ve-p0vfault2", "--format", "{{.Names}}"]),
    ("volume", ["docker", "volume", "ls", "--filter", "name=ve-p0v-fault2-20261212", "--format", "{{.Name}}"]),
    ("network", ["docker", "network", "ls", "--filter", "name=ve-p0vfault2-net", "--format", "{{.Name}}"]),
):
    found = [ln.strip() for ln in run(args).stdout.splitlines() if ln.strip()]
    print(kind, found or "free")
    if found:
        raise SystemExit(f"{kind} already present")
listeners = run(["netstat", "-ano"], check=False).stdout
for port in ("18131", "25743"):
    hits = [ln.strip() for ln in listeners.splitlines() if f":{port} " in ln or f":{port}\t" in ln]
    print("port", port, "listening" if hits else "free")
    if hits:
        raise SystemExit(f"port {port} is in use")
stats = run(["docker", "stats", "--no-stream", "--format", "{{.Name}}\t{{.CPUPerc}}"]).stdout
hot = []
for line in stats.splitlines():
    name, _, cpu = line.partition("\t")
    try:
        value = float(cpu.replace("%", ""))
    except ValueError:
        continue
    if value >= 15:
        hot.append((name, cpu))
print("hot", hot or "none")
if hot:
    raise SystemExit("host has a hot container")

print("FILES")
RUN.mkdir(parents=False)
(RUN / "jars").mkdir()
for name in ("p0v_harness.py", "p0v_fault_harness.py", "load_ids.py"):
    shutil.copyfile(ROOT / "patched" / name, RUN / name)
shutil.copyfile(ROOT / "review" / "init.fault2.sql", RUN / "init.sql")
shutil.copyfile(ROOT / "review" / "compose.fault2.template.yml", RUN / "compose.yml")
shutil.copyfile(JAR_SRC, RUN / "jars" / "p0-a3f5c490.jar")
compose_text = (RUN / "compose.yml").read_text(encoding="utf-8")
if "MYSQL_USER:" in compose_text or ":3306" in compose_text or "127.0.0.1:134" in compose_text:
    raise SystemExit("compose is not the no-host-mysql template")
if sha256(RUN / "init.sql") != INIT_SHA or sha256(RUN / "jars" / "p0-a3f5c490.jar") != JAR_SHA:
    raise SystemExit("init or jar hash mismatch")
print("init", INIT_SHA)
print("jar", JAR_SHA)
print("compose", sha256(RUN / "compose.yml"))
print("harness", sha256(RUN / "p0v_harness.py"))
print("fault", sha256(RUN / "p0v_fault_harness.py"))
print("load", sha256(RUN / "load_ids.py"))

mysql_pw = secrets.token_hex(24)
rabbit_pw = secrets.token_hex(24)
SECRET_PATH.write_text(
    f"P0V_MYSQL_PASSWORD={mysql_pw}\nP0V_RABBIT_USER=p0vfault2\nP0V_RABBIT_PASSWORD={rabbit_pw}\n",
    encoding="utf-8",
)
env = dict(**{k: v for k, v in __import__("os").environ.items()})
env.update({
    "P0V_MYSQL_PASSWORD": mysql_pw,
    "P0V_RABBIT_USER": "p0vfault2",
    "P0V_RABBIT_PASSWORD": rabbit_pw,
})
print("COMPOSE_UP")
run(["docker", "compose", "-f", str(RUN / "compose.yml"), "up", "-d"], env=env)
deadline = time.time() + 120
health = "starting"
while time.time() < deadline:
    probe = run(
        ["docker", "exec", "ve-p0vfault2-mysql", "sh", "-c",
         "mysqladmin ping -h 127.0.0.1 -uroot -p\"$MYSQL_ROOT_PASSWORD\" --silent"],
        check=False,
    )
    if probe.returncode == 0:
        health = "up"
        break
    time.sleep(3)
print("mysql", health)
if health != "up":
    raise SystemExit("mysql did not become ready")

info = json.loads(run(["docker", "inspect", "ve-p0vfault2-mysql"]).stdout)[0]
ports = info["NetworkSettings"].get("Ports") or {}
bindings = (info["HostConfig"].get("PortBindings") or {})
print("mysql_ports", list(ports), list(bindings))
if ports or bindings:
    raise SystemExit("mysql has a host port mapping")
redis_info = json.loads(run(["docker", "inspect", "ve-p0vfault2-redis"]).stdout)[0]
redis_ports = redis_info["NetworkSettings"].get("Ports") or {}
print("redis_ports", list(redis_ports))
if redis_ports:
    raise SystemExit("redis has a host port mapping")

sql = (
    "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='voucher_p0vfault2'; "
    "SHOW TABLES FROM voucher_p0vfault2; "
    "SELECT run_id, DATABASE(); "
    "SELECT @@innodb_flush_log_at_trx_commit, @@sync_binlog, @@innodb_buffer_pool_size; "
    "SELECT NAME, STATUS FROM information_schema.INNODB_METRICS WHERE NAME='lock_deadlocks'; "
    "SELECT COUNT(*) FROM information_schema.PROCESSLIST; "
    "SELECT user, host FROM mysql.user ORDER BY user, host;"
)
out = run([
    "docker", "exec", "ve-p0vfault2-mysql", "sh", "-c",
    "mysql -uroot -p\"$MYSQL_ROOT_PASSWORD\" -N -e \"" + sql + "\"",
])
text = "\n".join(ln for ln in out.stdout.splitlines() if "password" not in ln.lower())
print("SQL")
print(text)
if "ve-p0v-fault2-20261212" not in text or "voucher_p0vfault2" not in text:
    raise SystemExit("sentinel or database mismatch")
if "MYSQL_USER" in text:
    raise SystemExit("unexpected account marker")

grants = run([
    "docker", "exec", "ve-p0vfault2-mysql", "sh", "-c",
    "mysql -uroot -p\"$MYSQL_ROOT_PASSWORD\" -N -e \"SHOW GRANTS FOR 'root'@'%'; SHOW GRANTS FOR 'root'@'localhost'\"",
])
lines = []
for raw in grants.stdout.splitlines():
    line = raw.split(" IDENTIFIED ", 1)[0]
    if "password" in line.lower() and "ADMIN" not in line:
        continue
    lines.append(line)
needed = ("PROCESS", "SYSTEM_VARIABLES_ADMIN", "ON *.*")
missing = [item for item in needed if not any(item in line for line in lines)]
print("grant_lines", len(lines), "missing", missing or "none")
if missing or len(lines) < 4:
    raise SystemExit("root grants are not the existing admin shape")
users = [ln for ln in text.splitlines() if "\t" in ln and "localhost" in ln or ln.endswith("%")]
nonsystem = [ln for ln in text.splitlines() if ln and not ln.startswith("mysql.") and "\t" in ln and any(x in ln for x in ("root", "%", "localhost"))]
print("account_rows", [ln for ln in text.splitlines() if ln.startswith("root") or ln.startswith("mysql.")])

net = json.loads(run(["docker", "network", "inspect", "ve-p0vfault2-net"]).stdout)[0]
members = sorted(item["Name"] for item in net["Containers"].values())
print("members", members)
if "finservice-mysql84" in members or any(name.startswith(("ve-p0v2-", "ve-p0vs2re-", "ve-p0vfault-", "ve-p0vdiag-", "ve-s2fix-")) for name in members):
    raise SystemExit("foreign container on fault2 network")
identity = {"protected_mysql_id": "", "network_id": net["Id"], "containers": {}}
fin = json.loads(run(["docker", "inspect", "finservice-mysql84"]).stdout)[0]
identity["protected_mysql_id"] = fin["Id"]
print("fin_running", fin["State"]["Status"], "fin_on_fault2", "ve-p0vfault2-net" in fin["NetworkSettings"]["Networks"])
if fin["State"]["Status"] != "running" or "ve-p0vfault2-net" in fin["NetworkSettings"]["Networks"]:
    raise SystemExit("fin boundary failed")
for name in ("ve-p0vfault2-mysql", "ve-p0vfault2-redis", "ve-p0vfault2-mq", "ve-p0vfault2-probe"):
    item = json.loads(run(["docker", "inspect", name]).stdout)[0]
    vols = sorted(m["Name"] for m in item.get("Mounts") or [] if m.get("Type") == "volume")
    identity["containers"][name] = {"id": item["Id"], "image_id": item["Image"], "volumes": vols}
    print(name, item["State"]["Status"], vols, sorted(item["NetworkSettings"]["Networks"]))
(ROOT / "fault2-identity.json").write_text(json.dumps(identity, indent=2) + "\n", encoding="utf-8")
print("IDENTITY_OK")
