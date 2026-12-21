"""Archive the current run-level HOLD lock, then remove only that lock."""
import hashlib
import shutil
from pathlib import Path

run = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-s2re-20261212")
hold = run / "SCENE_HOLD"
batch = run / "batches" / "20261212T041400Z-fallback-p0-c16-133216"
batch_hold = batch / "SCENE_HOLD.json"
fail = batch / "results" / "p0-fallback-respect-close-c16-r1-fail.json"
old = Path(r"D:\wyl\voucher-engine-p0-verify\runs\p0-verify-20261212\SCENE_HOLD")
if not hold.exists() or not batch_hold.exists() or not fail.exists() or not old.exists():
    raise SystemExit("required hold evidence missing")
hold_bytes = hold.read_bytes()
batch_bytes = batch_hold.read_bytes()
if hold_bytes != batch_bytes:
    raise SystemExit("run lock and batch hold copy differ; not clearing")
archive = run / "archive" / "20261212T041400Z-hold"
archive.mkdir(parents=True, exist_ok=False)
shutil.copyfile(hold, archive / "SCENE_HOLD")
shutil.copyfile(fail, archive / "p0-fallback-respect-close-c16-r1-fail.json")
if (archive / "SCENE_HOLD").read_bytes() != hold_bytes:
    raise SystemExit("archive copy mismatch")
old_mtime = old.stat().st_mtime
hold.unlink()
if hold.exists():
    raise SystemExit("lock still present")
if old.stat().st_mtime != old_mtime or not batch_hold.exists() or not fail.exists():
    raise SystemExit("archived evidence drifted")
print("archived", hashlib.sha256(hold_bytes).hexdigest())
print("lock_cleared", True)
print("batch_kept", batch_hold.exists(), fail.exists())
print("old_hold_kept", old.exists())
