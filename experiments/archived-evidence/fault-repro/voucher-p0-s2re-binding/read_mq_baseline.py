"""Read-only stack and MQ baseline check. Does not send orders or mutate."""
import hashlib
import json
import subprocess
from pathlib import Path

RUN = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-s2re-20261212")
JAR_SHA = "6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8"
HARNESS_SHA = "b7b18f91196d29324d4da6f92b3fbd56fbd8ec59cf31edd1fb6ffc07bf0d3cb3"
EXPECTED = {
    "ve-p0vs2re-mysql": "12f33117e722ea3ca145a8729594fef5746ffbf10f1159d3f356e1560c8d3173",
    "ve-p0vs2re-redis": "22b4243aa46c2494af860d9da572f53e3ed5d383cd3d60ee81f904593ae3ddcc",
    "ve-p0vs2re-mq": "9e8e2226c6067b8e825b581ee3ad3709f91bf689fb109e9c99c4322052e73ce5",
    "ve-p0vs2re-probe": "3b80c64f755d3e223f7b4f13f69f7935c1c24f152b33465406c784816cfce439",
}
FIN = "4802a63d4c8f1d86e21f43ed70afcbd0633eea0e2b0b7866ffa1e6e18d415be2"
QUEUES = [
    "order.create.queue",
    "order.dlq.queue",
    "order.timeout.dlq",
    "order.delay.queue",
    "order.retry.5s.queue",
    "order.retry.30s.queue",
]


def run(cmd):
    proc = subprocess.run(cmd, capture_output=True)
    return proc.returncode, proc.stdout, proc.stderr


print("jar", hashlib.sha256((RUN / "jars" / "p0-a3f5c490.jar").read_bytes()).hexdigest() == JAR_SHA)
print("harness", hashlib.sha256((RUN / "p0v_harness.py").read_bytes()).hexdigest() == HARNESS_SHA)
text = (RUN / "p0v_harness.py").read_text(encoding="utf-8")
for pin in ("DRAIN_CAP = 600", "batch-size=250", "prefetch=500", "rate-limit.enabled=false", "concurrency=4"):
    print("pin", pin, pin in text)
print("hold", (RUN / "SCENE_HOLD").exists())
old = Path(r"D:\wyl\voucher-engine-p0-verify\runs\p0-verify-20261212\SCENE_HOLD")
print("old_hold", old.exists(), old.stat().st_mtime)

code, out, _ = run(["docker", "network", "inspect", "ve-p0vs2re-net"])
net = json.loads(out)[0]
print("members", sorted(v["Name"] for v in net["Containers"].values()))
print("net", net["Id"] == "8c41ee71d0876d1c6bb0c5aa0f32ef471e869a6c568d8e2334a2eec10949f6f3")

for name, expect in EXPECTED.items():
    code, out, _ = run(["docker", "inspect", name])
    info = json.loads(out)[0]
    nets = sorted(info["NetworkSettings"]["Networks"])
    started = info["State"]["StartedAt"]
    print(name, info["State"]["Status"], info["Id"] == expect, nets, started)

code, out, _ = run(["docker", "inspect", "finservice-mysql84"])
fin = json.loads(out)[0]
print("fin", fin["Id"] == FIN, fin["State"]["Status"], sorted(fin["NetworkSettings"]["Networks"]))

code, out, err = run(["docker", "stats", "--no-stream", "--format", "{{.Name}} {{.CPUPerc}}"])
lines = out.decode("utf-8", "replace").splitlines()
hot = []
for ln in lines:
    parts = ln.split()
    if len(parts) < 2:
        continue
    cpu = float(parts[-1].rstrip("%"))
    if cpu >= 20:
        hot.append(ln)
print("hot", hot or ["none"])

import base64
import re

compose = (RUN / "compose.yml").read_text(encoding="utf-8")
match = re.search(r"^\s*RABBITMQ_DEFAULT_PASS: ([0-9a-f]+)$", compose, re.M)
if not match or "RABBITMQ_DEFAULT_USER: p0vs2re" not in compose:
    raise SystemExit("rabbit identity missing")
token = base64.b64encode(f"p0vs2re:{match.group(1)}".encode()).decode()
for name in QUEUES:
    code, out, err = run([
        "docker", "exec", "ve-p0vs2re-mq", "wget", "-q", "-O-", "-T", "10",
        "--header", "Authorization: Basic " + token,
        f"http://127.0.0.1:15672/api/queues/p0vs2re/{name}",
    ])
    if code != 0:
        print(name, "fetch_failed", code)
        continue
    q = json.loads(out)
    stats = q.get("message_stats")
    keep = None
    if isinstance(stats, dict):
        keep = {k: stats.get(k) for k in ("publish", "ack", "deliver", "deliver_get", "redeliver")}
    print(json.dumps({
        "name": name,
        "messages": q.get("messages"),
        "ready": q.get("messages_ready"),
        "unacked": q.get("messages_unacknowledged"),
        "consumers": q.get("consumers"),
        "durable": q.get("durable"),
        "stats_present": isinstance(stats, dict),
        "stats": keep,
        "redeliver_field": isinstance(stats, dict) and ("redeliver" in stats),
    }, ensure_ascii=False))
