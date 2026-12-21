import hashlib
import os
import subprocess
import sys
from pathlib import Path

root = Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899")
init_sha = hashlib.sha256((root / "review" / "init.fault2.sql").read_bytes()).hexdigest()
print("init_sha", init_sha)
env = os.environ.copy()
env.update({
    "FAULT2_REVIEW_BASE_DIR": str(root / "base"),
    "FAULT2_REVIEW_PATCHED_DIR": str(root / "patched"),
    "FAULT2_REVIEW_SEED_PATCH": str(root / "review" / "p0-fault-s4a-seed-wait.patch"),
    "PYTHONUNBUFFERED": "1",
})
proc = subprocess.run(
    [sys.executable, "-m", "unittest", "-v", "test_fault2_binding.py"],
    cwd=root / "review",
    env=env,
    text=True,
    capture_output=True,
)
text = proc.stdout + ("\n" + proc.stderr if proc.stderr else "")
log = root / "logs" / "test_fault2_binding_f9e30eb.log"
log.write_text(text, encoding="utf-8")
keep = [ln for ln in text.splitlines() if ln.startswith(("test_", "ok", "FAIL", "ERROR", "Ran ", "FAILED", "OK"))]
print("\n".join(keep[-12:]))
print("exit", proc.returncode)
raise SystemExit(proc.returncode)
