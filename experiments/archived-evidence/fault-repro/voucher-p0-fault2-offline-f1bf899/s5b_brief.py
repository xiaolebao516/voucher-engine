import json
from pathlib import Path
p = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault2-20261212\batches\20261212T082103Z-s5b-restart-backlog-116216\results\s5b-restart-backlog.json")
data = json.loads(p.read_text(encoding="utf-8"))
SKIP = ("password", "cmd", "top", "id_list", "order_ids", "container_id", "network_id", "ip_address", "traceback")

def emit(obj, prefix=""):
    if isinstance(obj, dict):
        for key, value in obj.items():
            if any(part in key.lower() for part in SKIP):
                continue
            emit(value, prefix + key + ".")
    elif isinstance(obj, list):
        print(f"{prefix[:-1]} count {len(obj)}")
    else:
        text = str(obj)
        if "password" in text.lower() or len(text) > 160:
            return
        print(f"{prefix[:-1]}: {text}")

emit(data)
