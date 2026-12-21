"""Real fault2 MySQL transport check through the patched harness. Read-only."""
import hashlib
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899")
RUN = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault2-20261212")
HARNESS_SHA = "9e006b692ca31d7078ac39052f93403f0d0877cff1b221763240450473e9e46a"
LIMIT = 32767


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    data = path.read_bytes()
    digest.update(data)
    return digest.hexdigest()


def main() -> None:
    if sha256_file(RUN / "p0v_harness.py") != HARNESS_SHA:
        raise SystemExit("harness is not the reviewed patch")
    if (RUN / "SCENE_HOLD").exists():
        raise SystemExit("SCENE_HOLD is present")
    for line in (ROOT / "fault2.secrets.env").read_text(encoding="utf-8").splitlines():
        if not line or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ[key] = value
    os.environ["P0V_MYSQL_USER"] = "root"
    sys.path.insert(0, str(RUN))
    import p0v_harness as harness

    short = harness.sql("SELECT 1")
    database = harness.sql("SELECT DATABASE()")
    trailed = harness.sql("SELECT 'ends-with-x'\n")
    payload = "a" * 50000
    statement = f"SELECT SHA2('{payload}', 256)"
    old = subprocess.list2cmdline([
        "docker", "exec", "ve-p0vfault2-mysql", "mysql",
        "-uuser", "-ppw", "-N", "-D", harness.DB, "-e", statement,
    ])
    if len(old) <= LIMIT:
        raise SystemExit("transport sample is not long enough")
    delivered = harness.sql(statement).strip()
    expected = hashlib.sha256(payload.encode()).hexdigest()
    if short != "1" or database != harness.DB or trailed != "ends-with-x" or delivered != expected:
        raise SystemExit("transport mismatch")
    print("TRANSPORT_OK")
    print("database", database)
    print("short", short)
    print("trailing", trailed)
    print("long_sha256", delivered)
    print("old_command_chars", len(old))
    print("hold", (RUN / "SCENE_HOLD").exists())


if __name__ == "__main__":
    try:
        main()
    except SystemExit:
        raise
    except Exception as exc:
        print("TRANSPORT_FAILED", type(exc).__name__)
        raise SystemExit(1) from None
