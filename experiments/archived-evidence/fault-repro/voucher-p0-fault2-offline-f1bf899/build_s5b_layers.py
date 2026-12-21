"""Build the reviewed two-patch and three-patch copies and print their hashes."""
import hashlib
import shutil
import subprocess
from pathlib import Path

REPO = Path(r"D:\wyl\voucher-p0-s2re-result-feed")
ROOT = Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899")
BASE = ROOT / "base"
LAYER2 = ROOT / "layer2-binding-seed"
LAYER3 = ROOT / "layer3-binding-seed-s5b"
OUT = ROOT / "review-e68f208"


def git_bytes(rev: str, path: str) -> bytes:
    proc = subprocess.run(
        ["git", "-C", str(REPO), "show", f"{rev}:{path}"],
        capture_output=True,
        check=True,
    )
    return proc.stdout


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def write(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)


def apply_patch(dest: Path, patch: Path) -> None:
    proc = subprocess.run(
        ["git", "apply", "--whitespace=nowarn", "--directory", str(dest), str(patch)],
        capture_output=True,
    )
    if proc.returncode != 0:
        # git apply --directory expects paths inside the patch to be relative.
        # These patches use a/p0v_fault_harness.py, so apply from dest with -p1.
        proc = subprocess.run(
            ["git", "apply", "--whitespace=nowarn", "-p1", str(patch)],
            cwd=str(dest),
            capture_output=True,
        )
    if proc.returncode != 0:
        raise SystemExit(proc.stderr.decode("utf-8", "replace")[:800])


def main() -> None:
    files = {
        "compose.fault2.template.yml": git_bytes("a6ff5c69f2d4e0f98818ee2cb12d2dcac20fa468", "compose.fault2.template.yml"),
        "test_fault2_binding.py": git_bytes("a6ff5c69f2d4e0f98818ee2cb12d2dcac20fa468", "test_fault2_binding.py"),
        "p0-fault2-binding.patch": git_bytes("a6ff5c69f2d4e0f98818ee2cb12d2dcac20fa468", "p0-fault2-binding.patch"),
        "p0-fault-s4a-seed-wait.patch": git_bytes("04fa36bce334cf393dec4d3c879d533273105815", "p0-fault-s4a-seed-wait.patch"),
        "p0-fault2-s5-backlog.patch": git_bytes("e68f208e32f6847ff39f19d3a20215f37d86e2e5", "p0-fault2-s5-backlog.patch"),
        "test_s5b_restart_backlog.py": git_bytes("e68f208e32f6847ff39f19d3a20215f37d86e2e5", "test_s5b_restart_backlog.py"),
        "test_s4a_seed_wait.py": git_bytes("04fa36bce334cf393dec4d3c879d533273105815", "test_s4a_seed_wait.py"),
    }
    if OUT.exists():
        shutil.rmtree(OUT)
    for name, data in files.items():
        write(OUT / name, data)
        print(f"BLOB {name} {sha256(data)} {len(data)}")

    for dest in (LAYER2, LAYER3):
        if dest.exists():
            shutil.rmtree(dest)
        shutil.copytree(BASE, dest)
    apply_patch(LAYER2, OUT / "p0-fault2-binding.patch")
    apply_patch(LAYER2, OUT / "p0-fault-s4a-seed-wait.patch")
    shutil.rmtree(LAYER3)
    shutil.copytree(LAYER2, LAYER3)
    apply_patch(LAYER3, OUT / "p0-fault2-s5-backlog.patch")

    for label, dest in (("base", BASE), ("layer2", LAYER2), ("layer3", LAYER3)):
        for name in ("p0v_harness.py", "p0v_fault_harness.py", "load_ids.py"):
            data = (dest / name).read_bytes()
            print(f"FILE {label} {name} {sha256(data)} {len(data)}")


if __name__ == "__main__":
    main()
