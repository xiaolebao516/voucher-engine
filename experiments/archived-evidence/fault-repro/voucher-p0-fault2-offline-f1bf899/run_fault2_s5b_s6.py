"""Serial s5b, then S6a, S6b, S6c. Stop on the first non-zero exit or SCENE_HOLD."""
import datetime
import hashlib
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899")
RUN = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault2-20261212")
ORDER = (
    "s5b-restart-backlog",
    "s6a-timeout-batch",
    "s6b-refund-replay",
    "s6c-redis-outage",
)
FAULT_SHA = "a4306e367589068f9147698d659a26595e0f0bb507322144ca334b3e94c57d8c"
HARNESS_SHA = "d4601d2b6f2a28cbc73afbe45abd54d5e0efa5c0c4210984b910197a493071ac"


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    digest.update(path.read_bytes())
    return digest.hexdigest()


def redis_value(key: str) -> str:
    proc = subprocess.run(
        ["docker", "exec", "ve-p0vfault2-redis", "redis-cli", "CONFIG", "GET", key],
        capture_output=True, text=True, check=True,
    )
    lines = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
    return lines[-1] if lines else ""


def main() -> int:
    if sha256_file(RUN / "p0v_harness.py") != HARNESS_SHA:
        print("REDIS_GATE harness hash mismatch", flush=True)
        return 3
    if sha256_file(RUN / "p0v_fault_harness.py") != FAULT_SHA:
        print("REDIS_GATE fault harness hash mismatch", flush=True)
        return 3
    actual = {
        "appendonly": redis_value("appendonly"),
        "maxmemory": redis_value("maxmemory"),
        "maxmemory-policy": redis_value("maxmemory-policy"),
    }
    print("REDIS_GATE", actual, flush=True)
    if actual != {"appendonly": "yes", "maxmemory": "268435456", "maxmemory-policy": "noeviction"}:
        print("REDIS_GATE mismatch", flush=True)
        return 3
    if (RUN / "SCENE_HOLD").exists():
        print("SCENE_HOLD already present", flush=True)
        return 2
    secrets = {}
    for line in (ROOT / "fault2.secrets.env").read_text(encoding="utf-8").splitlines():
        key, value = line.split("=", 1)
        secrets[key] = value
    env = os.environ.copy()
    env.pop("P0V_DIAG_TOMCAT_MAX_KEEP_ALIVE", None)
    env.pop("P0V_BASE_REPO", None)
    env["PYTHONUNBUFFERED"] = "1"
    env.update(secrets)
    env.update({
        "P0V_MYSQL_USER": "root",
        "P0V_PROTECTED_MYSQL": "finservice-mysql84",
        "P0V_PROTECTED_MYSQL_PORT": "33306",
        "P0V_EXPECTED_STACK_IDENTITY_FILE": str(ROOT / "fault2-identity.json"),
        "P0V_EXPECTED_HARNESS_SHA256": HARNESS_SHA,
        "P0V_EXPECTED_LOAD_IDS_SHA256": hashlib.sha256((RUN / "load_ids.py").read_bytes()).hexdigest(),
        "P0V_EXPECTED_COMPOSE_SHA256": hashlib.sha256((RUN / "compose.yml").read_bytes()).hexdigest(),
        "P0V_EXPECTED_P0_JAR_SHA256": "6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8",
        "P0V_EXPECTED_FAULT_HARNESS_SHA256": FAULT_SHA,
    })
    for name in ORDER:
        started = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        print(f"SCENARIO_START {name} {started}", flush=True)
        proc = subprocess.run(
            [sys.executable, str(RUN / "p0v_fault_harness.py"), name],
            cwd=str(RUN),
            env=env,
            capture_output=True,
        )
        ended = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        text = (proc.stdout + b"\n" + proc.stderr).decode("utf-8", "replace")
        (RUN / f"{name}-console.txt").write_text(text, encoding="utf-8")
        safe = [
            ln for ln in text.splitlines()
            if "password" not in ln.lower() and "authorization" not in ln.lower() and len(ln) < 400
        ]
        print(f"SCENARIO_EXIT {name} {proc.returncode} {ended}", flush=True)
        print("\n".join(safe[-6:]), flush=True)
        if proc.returncode != 0 or (RUN / "SCENE_HOLD").exists():
            print("SCENARIO_STOP", name, flush=True)
            return proc.returncode if proc.returncode else 2
    print("SCENARIOS_DONE", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
