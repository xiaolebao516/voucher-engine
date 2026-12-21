import os
from pathlib import Path
root = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault2-20261212")
for p in sorted(root.iterdir()):
    if p.is_file():
        print(f"FILE {p.name} {p.stat().st_size}")
    else:
        print(f"DIR {p.name}")
