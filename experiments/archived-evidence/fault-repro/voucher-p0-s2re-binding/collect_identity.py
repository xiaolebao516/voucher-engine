"""Read live container identity and pin it. Prints no credentials."""
import hashlib
import json
import shutil
import subprocess
from pathlib import Path

RUN = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-s2re-20261212")
SRC = Path(r"D:\wyl\voucher-p0-s2re-binding")
JAR_SHA = "6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8"
FIN_ID = "4802a63d4c8f1d86e21f43ed70afcbd0633eea0e2b0b7866ffa1e6e18d415be2"
OLD = {
    "ve-p0v2-mysql": "76bde748551c5f6d6a5ba3ee5f20dd6ad273fab246311c60a7c8ec6bc006dccb",
    "ve-p0v2-redis": "4f65b67b54ff71de9133b8409eb5c4901b006245f2e9f95f67048f2a2b33c965",
    "ve-p0v2-mq": "4b4398890eafe867608c1d31436c6f7b11032680117639bd8688f5f55eafa743",
    "ve-p0v2-probe": "e041a36e7590d3919e209ef287610a73e4422b93fbf838db83deeb46060b3467",
}
INFRA = ("ve-p0vs2re-mysql", "ve-p0vs2re-redis", "ve-p0vs2re-mq", "ve-p0vs2re-probe")
VOLUMES = {
    "ve-p0vs2re-mysql": ["ve-p0v-s2re-20261212-mysql"],
    "ve-p0vs2re-redis": ["ve-p0v-s2re-20261212-redis"],
    "ve-p0vs2re-mq": ["ve-p0v-s2re-20261212-mq"],
    "ve-p0vs2re-probe": [],
}


def run(cmd):
    proc = subprocess.run(cmd, capture_output=True)
    if proc.returncode != 0:
        err = proc.stderr.decode("utf-8", "replace")
        raise SystemExit(f"command failed {cmd[0:3]} rc={proc.returncode} err={err[:300]}")
    return proc.stdout


def inspect(name):
    return json.loads(run(["docker", "inspect", name]).decode("utf-8"))[0]


shutil.copyfile(SRC / "p0v_harness.py", RUN / "p0v_harness.py")
shutil.copyfile(SRC / "load_ids.py", RUN / "load_ids.py")
jar = RUN / "jars" / "p0-a3f5c490.jar"
jar_sha = hashlib.sha256(jar.read_bytes()).hexdigest()
print("jar_match", jar_sha == JAR_SHA, jar.stat().st_size)
print("harness", hashlib.sha256((RUN / "p0v_harness.py").read_bytes()).hexdigest())
print("load", hashlib.sha256((RUN / "load_ids.py").read_bytes()).hexdigest())
print("compose", hashlib.sha256((RUN / "compose.yml").read_bytes()).hexdigest())
print("scene_hold_new", (RUN / "SCENE_HOLD").exists())
print("scene_hold_old", Path(r"D:\wyl\voucher-engine-p0-verify\runs\p0-verify-20261212\SCENE_HOLD").exists())
print("batches", [p.name for p in (RUN / "batches").glob("*")] if (RUN / "batches").exists() else [])

net = json.loads(run(["docker", "network", "inspect", "ve-p0vs2re-net"]).decode("utf-8"))[0]
members = sorted(item["Name"] for item in net["Containers"].values())
print("network", net["Id"])
print("members", members)

identity = {
    "protected_mysql_id": "",
    "network_id": net["Id"],
    "containers": {},
}
mismatches = []
for name in INFRA:
    info = inspect(name)
    volumes = sorted(m["Name"] for m in info.get("Mounts") or [] if m.get("Type") == "volume")
    nets = sorted((info.get("NetworkSettings") or {}).get("Networks") or {})
    label = (info.get("Config") or {}).get("Labels", {}).get("p0v.run")
    image = info.get("Image")
    status = info["State"]["Status"]
    print(name, status, info["Id"], image, volumes, nets, label)
    identity["containers"][name] = {"id": info["Id"], "image_id": image, "volumes": volumes}
    if status != "running":
        mismatches.append(name + " not running")
    if nets != ["ve-p0vs2re-net"]:
        mismatches.append(name + " network " + str(nets))
    if label != "ve-p0v-s2re-20261212":
        mismatches.append(name + " label " + str(label))
    if volumes != VOLUMES[name]:
        mismatches.append(name + " volumes " + str(volumes))

fin = inspect("finservice-mysql84")
identity["protected_mysql_id"] = fin["Id"]
fin_nets = sorted((fin.get("NetworkSettings") or {}).get("Networks") or {})
ports = json.dumps((fin.get("NetworkSettings") or {}).get("Ports") or {})
print("fin", fin["State"]["Status"], fin["Id"], fin_nets, "port33306", "33306" in ports)
if fin["Id"] != FIN_ID:
    mismatches.append("fin id changed")
if "ve-p0vs2re-net" in fin_nets:
    mismatches.append("fin on new network")
if fin["State"]["Status"] != "running" or "33306" not in ports:
    mismatches.append("fin not on 33306")

for name, old_id in OLD.items():
    info = inspect(name)
    nets = sorted((info.get("NetworkSettings") or {}).get("Networks") or {})
    print("old", name, info["State"]["Status"], info["Id"] == old_id, nets)
    if info["Id"] != old_id or "ve-p0vs2re-net" in nets:
        mismatches.append("old stack drifted " + name)

app = subprocess.run(["docker", "inspect", "ve-p0vs2re-app"], capture_output=True)
print("app_exists", app.returncode == 0)

q = subprocess.run(
    ["docker", "exec", "ve-p0vs2re-mq", "rabbitmqctl", "list_queues", "-p", "p0vs2re", "name", "messages", "consumers", "durable"],
    capture_output=True,
)
qtext = q.stdout.decode("utf-8", "replace")
print("queues_rc", q.returncode)
print("\n".join(ln for ln in qtext.splitlines() if "password" not in ln.lower()))

sentinel = subprocess.run(
    ["docker", "exec", "ve-p0vs2re-mysql", "sh", "-c",
     'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" -N voucher_p0vs2re -e "SELECT run_id, DATABASE()"'],
    capture_output=True,
)
slines = [
    ln for ln in (sentinel.stdout + sentinel.stderr).decode("utf-8", "replace").splitlines()
    if "password" not in ln.lower() and not ln.startswith("mysql:")
]
print("sentinel", " ".join(slines), "rc", sentinel.returncode)

out = Path(r"D:\wyl\voucher-p0-s2re-binding\expected-stack-identity.json")
out.write_text(json.dumps(identity, indent=2) + "\n", encoding="utf-8")
print("mismatches", mismatches or ["none"])
if mismatches:
    raise SystemExit(2)
