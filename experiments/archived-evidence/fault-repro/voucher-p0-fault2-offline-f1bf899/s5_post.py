import json
from pathlib import Path

p = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault2-20261212\batches\20261212T073847Z-s5-restart-163504\results\s5-restart.json")
data = json.loads(p.read_text(encoding="utf-8"))

def emit(obj, prefix=""):
    if isinstance(obj, dict):
        for key, value in obj.items():
            emit(value, prefix + key + ".")
    elif isinstance(obj, list):
        print(f"{prefix[:-1]} count {len(obj)}")
    else:
        text = str(obj)
        if "password" in text.lower() or len(text) > 120:
            print(f"{prefix[:-1]}: <omitted>")
            return
        print(f"{prefix[:-1]}: {text}")

for key in ("post_stop_queue_snap", "post_stop_pending", "window_hit"):
    print(f"\n-- {key}")
    emit(data.get(key), key + ".")
