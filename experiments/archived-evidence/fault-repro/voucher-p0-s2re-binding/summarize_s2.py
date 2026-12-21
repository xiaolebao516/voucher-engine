import json
from pathlib import Path

root = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-s2re-20261212\batches\20261212T041400Z-fallback-p0-c16-133216")
fail = json.loads((root / "results" / "p0-fallback-respect-close-c16-r1-fail.json").read_text(encoding="utf-8"))
hold = json.loads((root / "SCENE_HOLD.json").read_text(encoding="utf-8"))
print("TOP", sorted(fail))
print("HOLD_KEYS", sorted(hold))
skip_sub = ("ids", "order", "user", "ledger", "sample", "rows")

def brief(obj, prefix=""):
    if isinstance(obj, dict):
        for k, v in obj.items():
            lk = k.lower()
            if any(s in lk for s in skip_sub) and isinstance(v, (list, dict)):
                print(prefix + k, type(v).__name__, len(v) if hasattr(v, "__len__") else "")
                continue
            if isinstance(v, (dict, list)):
                brief(v, prefix + k + ".")
            else:
                text = str(v)
                if any(w in text.lower() for w in ("password", "token")):
                    print(prefix + k, "<redacted>")
                else:
                    print(prefix + k, text[:300])
    elif isinstance(obj, list):
        print(prefix + "list", len(obj))

brief(fail)
print("---HOLD---")
brief(hold)
