import json
from pathlib import Path
p = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault-20261212\batches\20261212T061930Z-preflight-172244\results\preflight.json")
data = json.loads(p.read_text(encoding="utf-8"))
q = data["queues_preflight"]["order.create.queue"]
print(data["verdict"], data["run_approval"], data["p0_sha"], data["sentinel"], data["database"])
print(data["runtime_hashes"]["p0_jar_sha256"])
print(data["durability"]["mysql"])
print(data["rabbitmq_version"], q["ready"], q["consumers"], q["durable"])
print("hold", data["scene_hold"], "orders", data["db_state_preflight"]["order_rows"])
print("members", sorted(data["stack"]["network"]["containers"]))
