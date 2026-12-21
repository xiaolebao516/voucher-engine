"""Serial S4a, S4b, S5, S6a, S6b, S6c. Stop on the first non-zero exit. No retry."""
import datetime
import os
import re
import subprocess
import sys
from pathlib import Path

RUN = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault-20261212")
ORDER = (
    "s4a-intrabatch",
    "s4b-crossbatch",
    "s5-restart",
    "s6a-timeout-batch",
    "s6b-refund-replay",
    "s6c-redis-outage",
)
compose = (RUN / "compose.yml").read_text(encoding="utf-8")


def pick(key: str) -> str:
    match = re.search(rf"^\s*{key}: ([0-9a-f]+)$", compose, re.M)
    if not match:
        raise SystemExit(f"missing {key}")
    return match.group(1)


env = os.environ.copy()
env.pop("P0V_DIAG_TOMCAT_MAX_KEEP_ALIVE", None)
env.pop("P0V_BASE_REPO", None)
env["PYTHONUNBUFFERED"] = "1"
env.update({
    "P0V_PROTECTED_MYSQL": "finservice-mysql84",
    "P0V_PROTECTED_MYSQL_PORT": "33306",
    "P0V_EXPECTED_STACK_IDENTITY_FILE": r"D:\wyl\voucher-p0-fault-offline-f6ed03e\expected-stack-identity.json",
    "P0V_EXPECTED_HARNESS_SHA256": "b73841664de27a6fed23eb57180e02a4d87db8b0f50b83d8d1d7e4fec63cba02",
    "P0V_EXPECTED_LOAD_IDS_SHA256": "a615f5b2060ec2d91407dbefa3462722b47d01e2866042bf3eb5671acb2fef16",
    "P0V_EXPECTED_COMPOSE_SHA256": "9127d81d60f0904e86e6ed7897302f634499d91967f8c71a757ad484422d83aa",
    "P0V_EXPECTED_P0_JAR_SHA256": "6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8",
    "P0V_EXPECTED_FAULT_HARNESS_SHA256": "a596164ee1223e44a0392d03fd9ac3ed312b6c6cddff2b2c8306e0c5864ed16f",
    "P0V_MYSQL_USER": "root",
    "P0V_MYSQL_PASSWORD": pick("MYSQL_ROOT_PASSWORD"),
    "P0V_RABBIT_USER": "p0vfault",
    "P0V_RABBIT_PASSWORD": pick("RABBITMQ_DEFAULT_PASS"),
})
if (RUN / "SCENE_HOLD").exists():
    raise SystemExit("SCENE_HOLD already present")
log = RUN / "fault-scenarios.log"
for name in ORDER:
    started = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"SCENARIO_START {name} {started}", flush=True)
    with log.open("a", encoding="utf-8") as handle:
        handle.write(f"SCENARIO_START {name} {started}\n")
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
        if "password" not in ln.lower() and "authorization" not in ln.lower() and len(ln) < 500
    ]
    print(f"SCENARIO_EXIT {name} {proc.returncode} {ended}", flush=True)
    print("\n".join(safe[-8:]), flush=True)
    if proc.returncode != 0 or (RUN / "SCENE_HOLD").exists():
        print("SCENARIO_STOP", name, flush=True)
        raise SystemExit(proc.returncode if proc.returncode else 2)
print("SCENARIOS_DONE", flush=True)
