import shutil
import subprocess
from pathlib import Path

src = Path(r"D:\wyl\voucher-p0-fault-offline-f6ed03e\base")
root = Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899")
base = root / "base"
patched = root / "patched"
review = root / "review"
if base.exists() or patched.exists():
    raise SystemExit("offline dirs already exist")
base.mkdir()
patched.mkdir()
for name in ("p0v_harness.py", "p0v_fault_harness.py", "load_ids.py"):
    shutil.copyfile(src / name, base / name)
    shutil.copyfile(src / name, patched / name)
for patch in ("p0-fault2-binding.patch", "p0-fault-s4a-seed-wait.patch"):
    proc = subprocess.run(
        ["git", "apply", "--check", "-p1", "--", str(review / patch)],
        cwd=patched,
        text=True,
        capture_output=True,
    )
    print("CHECK", patch, proc.returncode)
    if proc.returncode != 0:
        print(proc.stderr)
        raise SystemExit(proc.returncode)
for patch in ("p0-fault2-binding.patch", "p0-fault-s4a-seed-wait.patch"):
    proc = subprocess.run(
        ["git", "apply", "-p1", "--", str(review / patch)],
        cwd=patched,
        text=True,
        capture_output=True,
    )
    print("APPLY", patch, proc.returncode)
    if proc.returncode != 0:
        print(proc.stderr)
        raise SystemExit(proc.returncode)
print("prepared")
