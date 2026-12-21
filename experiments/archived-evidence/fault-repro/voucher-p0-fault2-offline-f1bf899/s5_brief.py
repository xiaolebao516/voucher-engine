import json
from pathlib import Path

paths = [
    Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault2-20261212\batches\20261212T073847Z-s5-restart-163504\results\s5-restart.json"),
    Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault2-20261212\batches\20261212T073847Z-s5-restart-163504\SCENE_HOLD.json"),
    Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault2-20261212\SCENE_HOLD"),
]
SKIP = ("password", "cmd", "top", "id_list", "order_ids", "container_id", "network_id", "ip_address", "host_pid", "image_id", "traceback", "authorization")

def emit(obj, prefix=""):
    if isinstance(obj, dict):
        for key, value in obj.items():
            lk = key.lower()
            if any(s in lk for s in SKIP):
                print(f"{prefix}{key}: <skipped>")
                continue
            emit(value, prefix + key + ".")
    elif isinstance(obj, list):
        print(f"{prefix[:-1]} count {len(obj)}")
        if obj and not isinstance(obj[0], (dict, list)) and len(obj) <= 12:
            for item in obj:
                text = str(item)
                if "password" in text.lower() or len(text) > 160:
                    print("  <skipped item>")
                else:
                    print(f"  {text}")
    else:
        text = str(obj)
        if "password" in text.lower() or len(text) > 200:
            print(f"{prefix[:-1]}: <skipped long>")
            return
        print(f"{prefix[:-1]}: {text}")

for p in paths:
    print(f"\n==== {p.name} exists={p.exists()} bytes={p.stat().st_size if p.exists() else 0}")
    if not p.exists():
        continue
    raw = p.read_text(encoding="utf-8")
    if "password" in raw.lower():
        print("FILE_CONTAINS_PASSWORD_TOKEN")
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        print("NOT_JSON")
        continue
    emit(data)
