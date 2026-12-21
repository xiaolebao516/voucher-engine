import subprocess
from pathlib import Path

repo = r"D:\wyl\voucher-engine-p0-verify"
dest = Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899\review")
dest.mkdir(parents=True, exist_ok=True)
names = subprocess.check_output(
    ["git", "-C", repo, "ls-tree", "-r", "--name-only", "f1bf8997f7418f17bd27278b2645b7d4dbd3966a"],
    text=True,
).splitlines()
for name in names:
    target = dest / name
    target.parent.mkdir(parents=True, exist_ok=True)
    data = subprocess.check_output(
        ["git", "-C", repo, "show", f"f1bf8997f7418f17bd27278b2645b7d4dbd3966a:{name}"]
    )
    target.write_bytes(data)
    print(name, len(data))
