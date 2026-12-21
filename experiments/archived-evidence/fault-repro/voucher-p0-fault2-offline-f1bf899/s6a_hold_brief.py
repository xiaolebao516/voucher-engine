import json
from pathlib import Path
p = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault2-20261212\SCENE_HOLD")
data = json.loads(p.read_text(encoding="utf-8"))
print("reason:", data.get("reason"))
print("batch:", data.get("batch_id"))
evidence = data.get("evidence") or {}
print("scenario:", evidence.get("scenario"))
mutations = evidence.get("mutations")
if isinstance(mutations, list):
    print("mutations:")
    for item in mutations:
        text = str(item)
        if "password" in text.lower():
            print("  <redacted>")
        else:
            print(" ", text[:180])
tb = str(evidence.get("traceback") or "")
print("traceback_lines:")
for line in tb.splitlines():
    if "password" in line.lower() or "authorization" in line.lower():
        print("  <redacted>")
        continue
    print(line[:220])
