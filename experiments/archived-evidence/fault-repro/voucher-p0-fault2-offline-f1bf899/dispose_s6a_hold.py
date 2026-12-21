"""Retire only the S6a run-root HOLD after the fixed archive still matches.

Keeps the failed batch, the archive, and earlier S5/S5b files. Resets only
this stack's discardable synthetic rows. Does not apply the stdin patch.
"""
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

RUN = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault2-20261212")
ROOT = Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899")
ARCHIVE = Path(r"D:\wyl\voucher-p0-fault2-s6a-full-archive-20261212")
FEED = Path(r"D:\wyl\voucher-p0-s2re-result-feed")
BATCH = RUN / "batches" / "20261212T082654Z-s6a-timeout-batch-168820"
HOLD_SHA = "9b668560bad2efc894a73407301a6463cfaf7e5dd41ff83743ef7d6b37b3981e"
MANIFEST_SHA = "05e377b8dd4c8ca4383ce04196f95300ce2d9ec7b1b2db01babf11064e5af968"
FEED_SHA = "36dc72a33782211f06f4e240981d432b028a8aa4"
HARNESS_SHA = "d4601d2b6f2a28cbc73afbe45abd54d5e0efa5c0c4210984b910197a493071ac"
FAULT_SHA = "a4306e367589068f9147698d659a26595e0f0bb507322144ca334b3e94c57d8c"
S5_HOLD = "d948b1333408f13e3147dccf5802aa3a8ae38c2af1c737b240cb20224126a41b"
S5B_RESULT = "fd0d072d4cda4b5b25a6eac5c0804de3c3d8334c969db9ad97ed71b2bb660602"
S5_PATH = RUN / "batches" / "20261212T073847Z-s5-restart-163504" / "SCENE_HOLD.json"
S5B_PATH = RUN / "batches" / "20261212T082103Z-s5b-restart-backlog-116216" / "results" / "s5b-restart-backlog.json"


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def run(args: list[str]) -> subprocess.CompletedProcess:
    return subprocess.run(args, capture_output=True)


def require(condition: bool, message: str) -> None:
    if not condition:
        raise SystemExit(message)


def redis_config(key: str) -> str:
    proc = run(["docker", "exec", "ve-p0vfault2-redis", "redis-cli", "CONFIG", "GET", key])
    require(proc.returncode == 0, "redis read failed")
    lines = [line.strip() for line in proc.stdout.decode().splitlines() if line.strip()]
    return lines[-1]


def main() -> None:
    require(sha256_file(ARCHIVE / "manifest.json") == MANIFEST_SHA, "manifest hash drifted")
    require((ARCHIVE / "REREAD_OK").read_text(encoding="utf-8").strip() == "ok", "archive reread is not ok")
    feed_head = subprocess.run(
        ["git", "-C", str(FEED), "rev-parse", "HEAD"], capture_output=True, text=True, check=True
    ).stdout.strip()
    require(feed_head == FEED_SHA, "feed head is not the fixed archive commit")
    require(sha256_file(RUN / "SCENE_HOLD") == HOLD_SHA, "run HOLD drifted")
    require(sha256_file(BATCH / "SCENE_HOLD.json") == HOLD_SHA, "batch HOLD drifted")
    require(sha256_file(ARCHIVE / "files" / "SCENE_HOLD") == HOLD_SHA, "archive HOLD drifted")
    require(sha256_file(ARCHIVE / "files" / "batch" / "SCENE_HOLD.json") == HOLD_SHA, "archive batch HOLD drifted")
    require(sha256_file(S5_PATH) == S5_HOLD, "S5 HOLD drifted")
    require(sha256_file(S5B_PATH) == S5B_RESULT, "S5b result drifted")
    require(sha256_file(RUN / "p0v_harness.py") == HARNESS_SHA, "harness is not the pre-patch pin")
    require(sha256_file(RUN / "p0v_fault_harness.py") == FAULT_SHA, "fault harness drifted")
    redis = {
        "appendonly": redis_config("appendonly"),
        "maxmemory": redis_config("maxmemory"),
        "maxmemory-policy": redis_config("maxmemory-policy"),
    }
    require(redis == {"appendonly": "yes", "maxmemory": "268435456", "maxmemory-policy": "noeviction"}, "redis gate failed")

    identity = json.loads((ROOT / "fault2-identity.json").read_text(encoding="utf-8"))
    for name, pinned in identity["containers"].items():
        proc = run(["docker", "inspect", name])
        require(proc.returncode == 0, f"{name} is not present")
        body = json.loads(proc.stdout)[0]
        require(body["Id"] == pinned["id"], f"{name} id drifted")
        require(body["State"].get("Status") == "running", f"{name} is not running")
    app = run(["docker", "inspect", "ve-p0vfault2-app"])
    require(app.returncode != 0, "app container is present")
    net = json.loads(run(["docker", "network", "inspect", "ve-p0vfault2-net"]).stdout)[0]
    require(net["Id"] == identity["network_id"], "network drifted")
    fin = json.loads(run(["docker", "inspect", "finservice-mysql84"]).stdout)[0]
    require(fin["Id"] == identity["protected_mysql_id"], "protected mysql identity drifted")
    require(fin["State"].get("Status") == "running", "protected mysql is not running")
    require("ve-p0vfault2-net" not in (fin["NetworkSettings"].get("Networks") or {}), "protected mysql is on fault2")

    queue_proc = run([
        "docker", "exec", "ve-p0vfault2-mq", "sh", "-c",
        'auth=$(printf %s "$RABBITMQ_DEFAULT_USER:$RABBITMQ_DEFAULT_PASS" | base64 | tr -d "\\n"); '
        'wget -qO- --header="Authorization: Basic $auth" http://127.0.0.1:15672/api/queues/p0vfault2',
    ])
    require(queue_proc.returncode == 0 and queue_proc.stdout.startswith(b"["), "queue read failed")
    queues = json.loads(queue_proc.stdout)
    require(len(queues) == 6, "queue count is not 6")
    for item in queues:
        require(item.get("messages") == 0 and item.get("messages_ready") == 0 and item.get("messages_unacknowledged") == 0, "queue is not empty")

    for line in (ROOT / "fault2.secrets.env").read_text(encoding="utf-8").splitlines():
        if not line or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ[key] = value
    os.environ["P0V_MYSQL_USER"] = "root"
    (RUN / "SCENE_HOLD").unlink()
    require(not (RUN / "SCENE_HOLD").exists(), "run HOLD still present")
    sys.path.insert(0, str(RUN))
    import p0v_harness as harness
    harness.reset_state(1_000_000, [62500] * 16)

    def scalar(statement: str) -> str:
        proc = run([
            "docker", "exec", "ve-p0vfault2-mysql", "sh", "-c",
            'mysql --user=root --password="$MYSQL_ROOT_PASSWORD" --batch --skip-column-names --execute='
            + json.dumps(statement),
        ])
        text = proc.stdout.decode()
        require(proc.returncode == 0 and "password" not in text.lower(), "post-reset sql failed")
        return text.strip().splitlines()[-1]

    orders = scalar("SELECT COUNT(*) FROM voucher_p0vfault2.tb_voucher_order")
    stock = scalar("SELECT SUM(stock) FROM voucher_p0vfault2.tb_voucher_stock_bucket WHERE voucher_id=1")
    outbox = scalar("SELECT COUNT(*) FROM voucher_p0vfault2.tb_local_message")
    redis_stock = run(["docker", "exec", "ve-p0vfault2-redis", "redis-cli", "GET", "seckill:stock:1"]).stdout.decode().strip()
    redis_users = run(["docker", "exec", "ve-p0vfault2-redis", "redis-cli", "SCARD", "seckill:order:1"]).stdout.decode().strip()
    require(orders == "0" and stock == "1000000" and outbox == "0", "synthetic reset counts mismatch")
    require(redis_stock == "1000000" and redis_users == "0", "redis reset mismatch")
    require(not (RUN / "SCENE_HOLD").exists(), "reset created a HOLD")
    require(sha256_file(BATCH / "SCENE_HOLD.json") == HOLD_SHA, "batch HOLD changed")
    require(sha256_file(ARCHIVE / "manifest.json") == MANIFEST_SHA, "manifest changed")
    require(sha256_file(S5_PATH) == S5_HOLD and sha256_file(S5B_PATH) == S5B_RESULT, "neighbor changed")
    require(sha256_file(RUN / "p0v_harness.py") == HARNESS_SHA, "reset edited the harness")
    print("DISPOSE_OK")
    print("orders", orders)
    print("stock", stock)
    print("outbox", outbox)
    print("redis_stock", redis_stock)
    print("redis_users", redis_users)
    print("run_hold", (RUN / "SCENE_HOLD").exists())
    print("batch_hold", sha256_file(BATCH / "SCENE_HOLD.json"))


if __name__ == "__main__":
    try:
        main()
    except SystemExit:
        raise
    except Exception as exc:
        print("DISPOSE_FAILED", type(exc).__name__)
        raise SystemExit(1) from None
