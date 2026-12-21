import os
import subprocess
import sys
from pathlib import Path

root = Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899")
review = root / "review"
logs = root / "logs"
logs.mkdir(exist_ok=True)
env = os.environ.copy()
env.update({
    "FAULT2_REVIEW_BASE_DIR": str(root / "base"),
    "FAULT2_REVIEW_PATCHED_DIR": str(root / "patched"),
    "FAULT2_REVIEW_SEED_PATCH": str(review / "p0-fault-s4a-seed-wait.patch"),
    "S4A_SEED_WAIT_PATCHED_DIR": str(root / "patched"),
    "PYTHONUNBUFFERED": "1",
})
commands = [
    ("test_fault2_binding", [sys.executable, "-m", "unittest", "-v", "test_fault2_binding.py"]),
    ("test_s4a_seed_wait", [sys.executable, "-m", "unittest", "-v", "test_s4a_seed_wait.py"]),
    ("test_bind_mount_isolation", [sys.executable, str(review / "test_bind_mount_isolation.py"), str(root / "patched" / "p0v_harness.py")]),
]
rc = 0
for name, cmd in commands:
    proc = subprocess.run(cmd, cwd=review, env=env, text=True, capture_output=True)
    text = proc.stdout + ("\n" + proc.stderr if proc.stderr else "")
    (logs / f"{name}.log").write_text(text, encoding="utf-8")
    print(name, "exit", proc.returncode)
    tail = [ln for ln in text.splitlines() if ln.startswith(("test_", "ok", "FAIL", "ERROR", "Ran ", "FAILED", "OK"))]
    print("\n".join(tail[-12:]))
    rc = rc or proc.returncode
raise SystemExit(rc)
