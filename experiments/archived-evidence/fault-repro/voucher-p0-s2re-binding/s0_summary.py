import json
from pathlib import Path

path = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-s2re-20261212\batches\20261212T041304Z-preflight-119168\results\preflight.json")
data = json.loads(path.read_text(encoding="utf-8"))
hashes = data["runtime_hashes"]
print("verdict", data["verdict"])
print("run_approval", data["run_approval"])
print("p0_sha", data["p0_sha"])
print("sentinel", data["sentinel"])
print("database", data["database"])
print("scene_hold", data["scene_hold"])
print("rabbit", data["rabbitmq_version"])
print("jar", hashes["p0_jar_sha256"])
print("pinned", hashes["verified_pinned"])
print("mysql", data["durability"]["mysql"])
print("redis", data["durability"]["redis_ping"], data["durability"]["redis_maxmemory"], data["durability"]["redis_policy"])
print("db", data["db_state_preflight"])
q = data["queues_preflight"]["order.create.queue"]
print("create_queue", {k: q[k] for k in ("ready", "unacked", "consumers", "messages", "durable", "error")})
print("members", sorted(data["stack"]["network"]["containers"]))
