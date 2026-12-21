"""Run the reviewed offline gates against the two-patch and three-patch copies."""
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899")
PY = sys.executable
LAYER2 = ROOT / "layer2-binding-seed"
LAYER3 = ROOT / "layer3-binding-seed-s5b"
REVIEW = ROOT / "review-e68f208"
FAULT_SHA = "a4306e367589068f9147698d659a26595e0f0bb507322144ca334b3e94c57d8c"


def run(name: str, args: list[str], env: dict, expect: int) -> int:
    proc = subprocess.run(args, cwd=str(ROOT), env=env, capture_output=True, text=True)
    tail = "\n".join((proc.stdout + proc.stderr).splitlines()[-8:])
    print(f"CASE {name} exit={proc.returncode} expected={expect}")
    print(tail)
    if proc.returncode != expect:
        raise SystemExit(f"unexpected exit for {name}")
    return proc.returncode


def main() -> None:
    base_env = os.environ.copy()
    for key in ("S5B_REVIEW_PATCHED_DIR", "S5B_EXPECTED_FAULT_HARNESS_SHA256", "FAULT2_REVIEW_BASE_DIR", "FAULT2_REVIEW_PATCHED_DIR", "FAULT2_REVIEW_SEED_PATCH", "S4A_SEED_WAIT_PATCHED_DIR"):
        base_env.pop(key, None)

    binding_env = base_env.copy()
    binding_env.update({
        "FAULT2_REVIEW_BASE_DIR": str(ROOT / "base"),
        "FAULT2_REVIEW_PATCHED_DIR": str(LAYER2),
        "FAULT2_REVIEW_SEED_PATCH": str(REVIEW / "p0-fault-s4a-seed-wait.patch"),
    })
    run(
        "test_fault2_binding_layer2",
        [PY, str(REVIEW / "test_fault2_binding.py"), "-v"],
        binding_env,
        0,
    )

    seed_env = base_env.copy()
    seed_env["S4A_SEED_WAIT_PATCHED_DIR"] = str(LAYER3)
    run(
        "test_s4a_seed_wait_layer3",
        [PY, str(REVIEW / "test_s4a_seed_wait.py"), "-v"],
        seed_env,
        0,
    )

    run(
        "test_bind_mount_layer3",
        [PY, str(ROOT / "review" / "test_bind_mount_isolation.py"), str(LAYER3 / "p0v_harness.py")],
        base_env,
        0,
    )

    run(
        "test_s5b_unset_fails_closed",
        [PY, str(REVIEW / "test_s5b_restart_backlog.py"), "-v"],
        base_env,
        1,
    )

    s5b_env = base_env.copy()
    s5b_env.update({
        "S5B_REVIEW_PATCHED_DIR": str(LAYER3),
        "S5B_EXPECTED_FAULT_HARNESS_SHA256": FAULT_SHA,
    })
    run(
        "test_s5b_layer3",
        [PY, str(REVIEW / "test_s5b_restart_backlog.py"), "-v"],
        s5b_env,
        0,
    )
    print("OFFLINE_OK")
    print("HARNESS", "d4601d2b6f2a28cbc73afbe45abd54d5e0efa5c0c4210984b910197a493071ac")
    print("FAULT3", FAULT_SHA)


if __name__ == "__main__":
    main()
