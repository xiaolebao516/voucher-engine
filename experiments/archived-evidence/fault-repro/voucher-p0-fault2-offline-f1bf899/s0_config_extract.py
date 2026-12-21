"""Print only non-secret fields from the last formal S0 PASS."""
import json
from pathlib import Path

p = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault-20261212\batches\20261212T061930Z-preflight-172244\results\preflight.json")
data = json.loads(p.read_text(encoding="utf-8"))

def walk(obj, prefix=""):
    if isinstance(obj, dict):
        for k, v in obj.items():
            lk = k.lower()
            if any(s in lk for s in ("password", "secret", "token", "authorization", "cmd", "top", "env")):
                print(f"{prefix}{k}: <withheld>")
                continue
            walk(v, prefix + k + ".")
    elif isinstance(obj, list):
        print(f"{prefix[:-1]}: list[{len(obj)}]")
        if obj and not isinstance(obj[0], (dict, list)):
            shown = [x for x in obj[:8] if "password" not in str(x).lower()]
            print(f"{prefix}sample: {shown}")
    else:
        text = str(obj)
        if any(s in text.lower() for s in ("password", "jdbc:", "amqp://", "d:\\", "authorization")):
            print(f"{prefix[:-1]}: <withheld>")
        elif len(text) > 180:
            print(f"{prefix[:-1]}: <len {len(text)}>")
        else:
            print(f"{prefix[:-1]}: {text}")

print("TOP", sorted(data))
walk(data)
