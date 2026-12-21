import json
from pathlib import Path
fail = json.loads(Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-s2re-20261212\batches\20261212T041400Z-fallback-p0-c16-133216\results\p0-fallback-respect-close-c16-r1-fail.json").read_text(encoding="utf-8"))
stats = fail["docker_stats"]
print(type(stats).__name__, len(stats))
item = stats[0]
print(type(item).__name__)
if isinstance(item, dict):
    print(sorted(item))
elif isinstance(item, str):
    print(item[:120].replace("password", "<redacted>"))
else:
    print(repr(item)[:200])
