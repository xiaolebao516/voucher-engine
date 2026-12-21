import hashlib
from pathlib import Path

root = Path(r"D:\wyl\voucher-p0-fault-offline-f6ed03e")
files = [
    root / "base" / "p0v_harness.py",
    root / "base" / "p0v_fault_harness.py",
    root / "base" / "load_ids.py",
    root / "patched" / "p0v_harness.py",
    root / "patched" / "p0v_fault_harness.py",
    root / "patched" / "load_ids.py",
    root / "review" / "p0-fault-binding.patch",
    root / "review" / "p0v_harness_docker_desktop_bind_fix.patch",
    root / "review" / "test_fault_binding.py",
    root / "review" / "test_bind_mount_isolation.py",
    Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-s2re-20261212\jars\p0-a3f5c490.jar"),
]
for path in files:
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    print(f"{path.parent.name}/{path.name} {digest} {path.stat().st_size}")
