import json
from pathlib import Path
p = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault2-20261212\batches\20261212T072416Z-s4a-intrabatch-172928\results\s4a-intrabatch.json")
data = json.loads(p.read_text(encoding="utf-8"))

def emit(obj, prefix=""):
    if isinstance(obj, dict):
        for key, value in obj.items():
            lk = key.lower()
            if any(s in lk for s in ("password", "cmd", "top", "id_list", "order_ids", "ids")):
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
