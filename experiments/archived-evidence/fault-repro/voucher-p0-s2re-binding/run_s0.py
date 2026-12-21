"""Run read-only S0 preflight. Does not send orders."""
import os
import re
import subprocess
import sys
from pathlib import Path

RUN = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-s2re-20261212")
compose = (RUN / "compose.yml").read_text(encoding="utf-8")


def pick(key: str) -> str:
    match = re.search(rf"^\s*{key}: ([0-9a-f]+)$", compose, re.M)
    if not match:
        raise SystemExit(f"missing {key}")
    return match.group(1)


env = os.environ.copy()
env.pop("P0V_DIAG_TOMCAT_MAX_KEEP_ALIVE", None)
env.pop("P0V_BASE_REPO", None)
env.update({
    "P0V_PROTECTED_MYSQL": "finservice-mysql84",
    "P0V_PROTECTED_MYSQL_PORT": "33306",
    "P0V_EXPECTED_STACK_IDENTITY_FILE": r"D:\wyl\voucher-p0-s2re-binding\expected-stack-identity.json",
    "P0V_EXPECTED_HARNESS_SHA256": "b7b18f91196d29324d4da6f92b3fbd56fbd8ec59cf31edd1fb6ffc07bf0d3cb3",
    "P0V_EXPECTED_LOAD_IDS_SHA256": "edd634dbee933a7db14d780d6fc272ef4f66a2c1ef6b46da2a0d0977770b918f",
    "P0V_EXPECTED_COMPOSE_SHA256": "f321acda37a00bda33e3843620e300ec20860fd44b834b23d1bbdf5f03c3ad66",
    "P0V_EXPECTED_P0_JAR_SHA256": "6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8",
    "P0V_MYSQL_USER": "root",
    "P0V_MYSQL_PASSWORD": pick("MYSQL_ROOT_PASSWORD"),
    "P0V_RABBIT_USER": "p0vs2re",
    "P0V_RABBIT_PASSWORD": pick("RABBITMQ_DEFAULT_PASS"),
})
proc = subprocess.run(
    [sys.executable, str(RUN / "p0v_harness.py"), "preflight"],
    cwd=str(RUN),
    env=env,
    capture_output=True,
)
out = (proc.stdout + b"\n" + proc.stderr).decode("utf-8", "replace")
log = RUN / "s0-console.txt"
log.write_text(out, encoding="utf-8")
safe = []
for ln in out.splitlines():
    if any(word in ln.lower() for word in ("password", "token", "authorization")):
        continue
    safe.append(ln)
print("s0_exit", proc.returncode)
print("\n".join(safe[-40:]))
