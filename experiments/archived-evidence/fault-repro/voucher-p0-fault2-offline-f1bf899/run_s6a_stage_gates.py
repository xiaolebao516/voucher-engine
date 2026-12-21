"""Run existing offline gates against the stdin-guarded harness. No Docker."""
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

LAYER3 = Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899\layer3-binding-seed-s5b")
PATCH = Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899\s6a-stdin-candidate\p0-fault2-s6a-stdin.patch")
STDIN_TEST = Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899\s6a-stdin-candidate\test_s6a_stdin_sql.py")
REVIEW = Path(r"D:\wyl\voucher-p0-fault2-s6a-stdin")
FAULT_SHA = "a4306e367589068f9147698d659a26595e0f0bb507322144ca334b3e94c57d8c"


def run(cmd, env=None) -> int:
    print("RUN", " ".join(cmd[:3]), flush=True)
    proc = subprocess.run(cmd, env=env)
    print("EXIT", proc.returncode, flush=True)
    return proc.returncode


def main() -> None:
    dest = Path(tempfile.mkdtemp(prefix="s6a-stage-"))
    shutil.copyfile(LAYER3 / "p0v_harness.py", dest / "p0v_harness.py")
    shutil.copyfile(LAYER3 / "p0v_fault_harness.py", dest / "p0v_fault_harness.py")
    subprocess.run(["git", "apply", "--check", str(PATCH)], cwd=dest, check=True)
    subprocess.run(["git", "apply", str(PATCH)], cwd=dest, check=True)
    env = os.environ.copy()
    env["S6A_STDIN_BASE_DIR"] = str(LAYER3)
    env["S5B_REVIEW_PATCHED_DIR"] = str(dest)
    env["S5B_EXPECTED_FAULT_HARNESS_SHA256"] = FAULT_SHA
    env["S4A_SEED_WAIT_PATCHED_DIR"] = str(dest)
    codes = [
        run([sys.executable, str(STDIN_TEST)], env),
        run([sys.executable, str(REVIEW / "test_s5b_restart_backlog.py")], env),
        run([sys.executable, str(REVIEW / "test_s4a_seed_wait.py")], env),
        run([sys.executable, str(REVIEW / "test_bind_mount_isolation.py"), str(dest / "p0v_harness.py")]),
    ]
    unset = os.environ.copy()
    unset.pop("S6A_STDIN_BASE_DIR", None)
    refused = run([sys.executable, str(STDIN_TEST)], unset)
    if codes != [0, 0, 0, 0] or refused == 0:
        raise SystemExit(f"unexpected results {codes} unset={refused}")
    print("STAGE_GATES_OK", dest)


if __name__ == "__main__":
    main()
