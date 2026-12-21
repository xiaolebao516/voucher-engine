"""Build an offline stdin patch for p0v_harness.sql without touching the live run."""
import hashlib
import shutil
import subprocess
from pathlib import Path

LAYER3 = Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899\layer3-binding-seed-s5b")
OUT = Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899\s6a-stdin-candidate")
EXPECTED_HARNESS = "d4601d2b6f2a28cbc73afbe45abd54d5e0efa5c0c4210984b910197a493071ac"
EXPECTED_FAULT = "a4306e367589068f9147698d659a26595e0f0bb507322144ca334b3e94c57d8c"

OLD_RUN = """def run(cmd, cwd=None, timeout=120, check=True, env=None):
    proc = subprocess.run(
        cmd, cwd=cwd, timeout=timeout, text=True, encoding="utf-8", errors="replace",
        capture_output=True, env=env,
    )
""".replace("\n", "\r\n")

NEW_RUN = """def run(cmd, cwd=None, timeout=120, check=True, env=None, input_text=None):
    proc = subprocess.run(
        cmd, cwd=cwd, timeout=timeout, text=True, encoding="utf-8", errors="replace",
        capture_output=True, env=env, input=input_text,
    )
""".replace("\n", "\r\n")

OLD_DEXEC = """def dexec(name: str, args: list[str], timeout=60, check=True):
    if name not in ALLOWED:
        refuse(f"container not on allowlist: {name}")
    assert_world(require_app=(name == "ve-p0vfault2-app"))
    proc = run(["docker", "exec", name, *args], timeout=timeout, check=False)
""".replace("\n", "\r\n")

NEW_DEXEC = """def dexec(name: str, args: list[str], timeout=60, check=True, input_text=None):
    if name not in ALLOWED:
        refuse(f"container not on allowlist: {name}")
    assert_world(require_app=(name == "ve-p0vfault2-app"))
    cmd = ["docker", "exec", name, *args]
    if input_text is not None:
        cmd = ["docker", "exec", "-i", name, *args]
    proc = run(cmd, timeout=timeout, check=False, input_text=input_text)
""".replace("\n", "\r\n")

OLD_SQL = """    proc = dexec(
        "ve-p0vfault2-mysql",
        [
            "mysql",
            "-u" + env_required("P0V_MYSQL_USER"),
            "-p" + env_required("P0V_MYSQL_PASSWORD"),
            "-N", "-D", DB, "-e", statement,
        ],
        timeout=180,
    )
""".replace("\n", "\r\n")

NEW_SQL = """    # The statement is delivered unchanged to mysql -e. Stdin keeps it off the
    # Windows CreateProcess command line. The trailing x protects every byte,
    # including trailing newlines, from POSIX command-substitution stripping.
    # A failed read must exit before mysql; a later successful printf must not hide it.
    proc = dexec(
        "ve-p0vfault2-mysql",
        [
            "sh", "-c",
            'sql=$(cat && printf x) || exit $?; sql=${sql%x}; exec mysql -u"$1" -p"$2" -N -D "$3" -e "$sql"',
            "sh",
            env_required("P0V_MYSQL_USER"),
            env_required("P0V_MYSQL_PASSWORD"),
            DB,
        ],
        timeout=180,
        input_text=statement,
    )
""".replace("\n", "\r\n")


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    digest.update(path.read_bytes())
    return digest.hexdigest()


def replace_once(data: bytes, old: bytes, new: bytes, label: str) -> bytes:
    count = data.count(old)
    if count != 1:
        raise SystemExit(f"{label} count {count}")
    return data.replace(old, new, 1)


def main() -> None:
    harness = LAYER3 / "p0v_harness.py"
    fault = LAYER3 / "p0v_fault_harness.py"
    if sha256(harness) != EXPECTED_HARNESS or sha256(fault) != EXPECTED_FAULT:
        raise SystemExit("layer3 hashes are not the live pins")
    if OUT.exists():
        shutil.rmtree(OUT)
    OUT.mkdir()
    original = harness.read_bytes()
    updated = replace_once(original, OLD_RUN.encode(), NEW_RUN.encode(), "run")
    updated = replace_once(updated, OLD_DEXEC.encode(), NEW_DEXEC.encode(), "dexec")
    updated = replace_once(updated, OLD_SQL.encode(), NEW_SQL.encode(), "sql")
    (OUT / "p0v_harness.py").write_bytes(updated)
    shutil.copyfile(fault, OUT / "p0v_fault_harness.py")
    (OUT / "p0v_harness.before.py").write_bytes(original)
    proc = subprocess.run(
        ["git", "diff", "--no-index", "--", "p0v_harness.before.py", "p0v_harness.py"],
        cwd=str(OUT),
        capture_output=True,
    )
    diff = proc.stdout.replace(b"a/p0v_harness.before.py", b"a/p0v_harness.py")
    diff = diff.replace(b"b/p0v_harness.py", b"b/p0v_harness.py")
    if not diff.startswith(b"diff --git a/p0v_harness.py b/p0v_harness.py"):
        raise SystemExit(diff[:200])
    (OUT / "p0-fault2-s6a-stdin.patch").write_bytes(diff)
    print("patched_harness", sha256(OUT / "p0v_harness.py"), len(updated))
    print("fault_unchanged", sha256(OUT / "p0v_fault_harness.py"))
    print("patch_bytes", len(diff))


if __name__ == "__main__":
    main()
