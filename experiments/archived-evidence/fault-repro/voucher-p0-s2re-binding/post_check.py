import json
import subprocess
from pathlib import Path

fail_path = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-s2re-20261212\batches\20261212T041400Z-fallback-p0-c16-133216\results\p0-fallback-respect-close-c16-r1-fail.json")
text = fail_path.read_text(encoding="utf-8").lower()
print("fail_has_password", "password" in text)
print("fail_has_token", "token" in text)
pre = json.loads(Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-s2re-20261212\batches\20261212T041400Z-fallback-p0-c16-133216\results\preflight.json").read_text(encoding="utf-8"))
print("inrun_preflight", pre["verdict"], pre["p0_sha"], pre["runtime_hashes"]["p0_jar_sha256"] == "6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8")
old = Path(r"D:\wyl\voucher-engine-p0-verify\runs\p0-verify-20261212\SCENE_HOLD")
new = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-s2re-20261212\SCENE_HOLD")
print("old_hold", old.exists(), old.stat().st_size)
print("new_hold", new.exists(), new.stat().st_size)
print("diag_hold", Path(r"D:\wyl\voucher-p0-diag-s2-20261212\SCENE_HOLD").exists())

def inspect(name):
    proc = subprocess.run(["docker", "inspect", name], capture_output=True)
    if proc.returncode != 0:
        print(name, "missing")
        return
    info = json.loads(proc.stdout)[0]
    nets = sorted(info["NetworkSettings"]["Networks"])
    print(name, info["State"]["Status"], info["Id"][:12], nets)

for name in ("finservice-mysql84", "ve-p0v2-mysql", "ve-p0v2-app", "ve-p0vdiag-mysql", "ve-s2fix-mysql", "ve-p0vs2re-app", "ve-p0vs2re-mysql"):
    inspect(name)
net = json.loads(subprocess.check_output(["docker", "network", "inspect", "ve-p0vs2re-net"]))[0]
print("members", sorted(v["Name"] for v in net["Containers"].values()))
print("python", subprocess.check_output(["python", "--version"], text=True).strip())
print("docker", subprocess.check_output(["docker", "version", "--format", "{{.Server.Version}}"], text=True).strip())
