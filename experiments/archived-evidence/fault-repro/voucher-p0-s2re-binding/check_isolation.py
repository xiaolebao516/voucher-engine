import json
import subprocess
import time
from pathlib import Path

OLD_HOLD = Path(r"D:\wyl\voucher-engine-p0-verify\runs\p0-verify-20261212\SCENE_HOLD")
DIAG_HOLD_DIR = Path(r"D:\wyl\voucher-p0-diag-s2-20261212")


def run(cmd):
    proc = subprocess.run(cmd, capture_output=True)
    return proc.returncode, proc.stdout.decode("utf-8", "replace"), proc.stderr.decode("utf-8", "replace")


deadline = time.time() + 90
health = "starting"
while time.time() < deadline:
    code, out, _ = run(["docker", "inspect", "ve-p0vs2re-mysql"])
    info = json.loads(out)[0]
    health = info["State"].get("Health", {}).get("Status", "none")
    if health == "healthy":
        break
    time.sleep(3)
print("mysql_health", health)

code, out, err = run([
    "docker", "exec", "ve-p0vs2re-mysql", "sh", "-c",
    'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" -N voucher_p0vs2re -e "SELECT @@innodb_flush_log_at_trx_commit, @@sync_binlog, @@innodb_buffer_pool_size, run_id FROM p0v_sentinel"',
])
lines = [ln for ln in (out + err).splitlines() if "password" not in ln.lower() and not ln.startswith("mysql:")]
print("durability_sentinel", " ".join(lines), "rc", code)

code, out, err = run(["docker", "exec", "ve-p0vs2re-mq", "rabbitmqctl", "list_vhosts", "name"])
names = [ln.strip() for ln in out.splitlines() if ln.strip() and ln.strip() not in {"name"} and not ln.startswith("Timeout") and not ln.startswith("Listing")]
print("vhosts", names, "rc", code)

code, out, _ = run(["docker", "network", "inspect", "ve-p0vs2re-net"])
net = json.loads(out)[0]
members = sorted(item["Name"] for item in net["Containers"].values())
print("new_net_members", members)

for name in ("finservice-mysql84", "ve-p0v2-mysql", "ve-p0v2-app", "ve-p0vdiag-mysql", "ve-s2fix-mysql"):
    code, out, _ = run(["docker", "inspect", name])
    if code != 0:
        print(name, "missing")
        continue
    info = json.loads(out)[0]
    nets = sorted(info["NetworkSettings"]["Networks"])
    print(name, info["State"]["Status"], "nets", nets, "on_new", "ve-p0vs2re-net" in nets)

print("old_scene_hold", OLD_HOLD.exists())
print("diag_dir", DIAG_HOLD_DIR.exists())
print("orders_sent", 0)
