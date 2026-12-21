import json
from pathlib import Path
p = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault2-20261212\batches\20261212T072336Z-preflight-172244\results\preflight.json")
data = json.loads(p.read_text(encoding="utf-8"))
q = data["queues_preflight"]["order.create.queue"]
print(data["verdict"], data["run_approval"], data["sentinel"], data["database"])
print(data["durability"]["mysql"])
print("redis", data["durability"]["redis_maxmemory"].replace("\n", " "), data["durability"]["redis_policy"].replace("\n", " "))
print("deadlock", data["durability"]["deadlock_metric"].replace("\n", " "))
print("orders", data["db_state_preflight"]["order_rows"], "hold", data["scene_hold"])
print("create", q["ready"], q["consumers"], q["durable"])
print("jar", data["runtime_hashes"]["p0_jar_sha256"])
print("members", sorted(data["stack"]["network"]["containers"]))
print("rabbit", data["rabbitmq_version"])
