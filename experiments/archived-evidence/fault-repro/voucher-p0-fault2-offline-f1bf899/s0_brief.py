import json
from pathlib import Path
p = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault2-20261212\batches\20261212T082013Z-preflight-165148\results\preflight.json")
data = json.loads(p.read_text(encoding="utf-8"))
keep = ("verdict", "run_approval", "readonly_preflight", "sentinel", "database", "scene_hold", "rabbitmq_version", "vhost")
for key in keep:
    print(f"{key}: {data.get(key)}")
durability = data.get("durability") or {}
print("durability", json.dumps(durability, ensure_ascii=False)[:800])
queues = data.get("queues_preflight") or {}
for name, item in queues.items():
    if not isinstance(item, dict):
        continue
    print(name, item.get("ready"), item.get("unacked"), item.get("messages"), item.get("consumers"), item.get("durable"))
print("orders", (data.get("db_state_preflight") or {}).get("order_rows"))
hashes = data.get("runtime_hashes") or {}
if isinstance(hashes, dict):
    for key, value in hashes.items():
        text = str(value)
        if "password" in key.lower() or "password" in text.lower() or len(text) > 120:
            continue
        print("hash", key, text)
