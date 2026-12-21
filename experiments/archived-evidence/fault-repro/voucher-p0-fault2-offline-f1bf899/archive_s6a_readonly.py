"""Read-only archive of the failed S6a scene. Does not clear HOLD or start anything."""
import hashlib
import json
import os
import stat
import subprocess
from pathlib import Path

RUN = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault2-20261212")
ARCHIVE = Path(r"D:\wyl\voucher-p0-fault2-s6a-archive-20261212")
BATCH = RUN / "batches" / "20261212T082654Z-s6a-timeout-batch-168820"
S5_HOLD = RUN / "batches" / "20261212T073847Z-s5-restart-163504" / "SCENE_HOLD.json"
IDENTITY = Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899\fault2-identity.json")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def redact(raw: bytes) -> bytes:
    lines = []
    for line in raw.decode("utf-8", "replace").splitlines():
        lower = line.lower()
        if "password" in lower or "authorization" in lower or "secret" in lower:
            lines.append("[redacted]")
        else:
            lines.append(line)
    return ("\n".join(lines) + "\n").encode("utf-8")


def copy_checked(src: Path, dest: Path) -> dict:
    dest.parent.mkdir(parents=True, exist_ok=True)
    data = src.read_bytes()
    stored = redact(data) if dest.name.endswith("-redacted.txt") else data
    dest.write_bytes(stored)
    return {
        "source_bytes": src.stat().st_size,
        "source_sha256": sha256_file(src),
        "archive_sha256": sha256_file(dest),
        "bytes_match": stored == data,
        "reread_match": sha256_file(src) == hashlib.sha256(data).hexdigest(),
    }


def main() -> None:
    if ARCHIVE.exists():
        raise SystemExit("archive already exists")
    ARCHIVE.mkdir()
    files = ARCHIVE / "files"
    copied = {
        "SCENE_HOLD": copy_checked(RUN / "SCENE_HOLD", files / "SCENE_HOLD"),
        "batch/SCENE_HOLD.json": copy_checked(BATCH / "SCENE_HOLD.json", files / "batch" / "SCENE_HOLD.json"),
        "batch/preflight.json": copy_checked(
            BATCH / "results" / "preflight.json", files / "batch" / "preflight.json"
        ),
        "console_redacted": copy_checked(
            RUN / "s6a-timeout-batch-console.txt", files / "s6a-timeout-batch-console-redacted.txt"
        ),
    }
    hashes = {}
    for name in ("p0v_harness.py", "p0v_fault_harness.py", "load_ids.py", "compose.yml", "init.sql", "SCENE_HOLD"):
        path = RUN / name
        hashes[name] = {"bytes": path.stat().st_size, "sha256": sha256_file(path), "reread": sha256_file(path)}
    jar = RUN / "jars" / "p0-a3f5c490.jar"
    hashes["jars/p0-a3f5c490.jar"] = {"bytes": jar.stat().st_size, "sha256": sha256_file(jar)}
    hashes["s5_batch_hold_present"] = S5_HOLD.is_file()
    hashes["s5_batch_hold_sha256"] = sha256_file(S5_HOLD)
    hashes["s6a_batch_hold_sha256"] = sha256_file(BATCH / "SCENE_HOLD.json")
    for name, path in (
        ("SCENE_HOLD", RUN / "SCENE_HOLD"),
        ("batch_hold", BATCH / "SCENE_HOLD.json"),
        ("harness", RUN / "p0v_harness.py"),
        ("fault", RUN / "p0v_fault_harness.py"),
    ):
        if hashes.get(name, {}).get("sha256") not in (None, sha256_file(path)) and name in hashes:
            raise SystemExit(f"reread mismatch {name}")
    if hashes["SCENE_HOLD"]["sha256"] != hashes["s6a_batch_hold_sha256"]:
        raise SystemExit("run HOLD and batch HOLD differ")
    if hashes["SCENE_HOLD"]["sha256"] != hashes["SCENE_HOLD"]["reread"]:
        raise SystemExit("HOLD changed while archiving")
    if not hashes["s5_batch_hold_present"]:
        raise SystemExit("original S5 batch HOLD is missing")

    readonly = read_only_scene(IDENTITY)
    manifest = {
        "scene": "ve-p0v-fault2-20261212",
        "batch": "20261212T082654Z-s6a-timeout-batch-168820",
        "copied": copied,
        "hashes": {
            key: value["sha256"] if isinstance(value, dict) and "sha256" in value else value
            for key, value in hashes.items()
        },
        "hold_cleared": False,
        "scenario_rerun": False,
        "readonly": readonly,
    }
    (ARCHIVE / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    for path in ARCHIVE.rglob("*"):
        if path.is_file():
            os.chmod(path, stat.S_IREAD)
    print("ARCHIVE_OK")
    print("hold", hashes["SCENE_HOLD"]["sha256"])
    print("harness", hashes["p0v_harness.py"]["sha256"])
    print("fault", hashes["p0v_fault_harness.py"]["sha256"])
    print("compose", hashes["compose.yml"]["sha256"])
    print("s5_hold_present", hashes["s5_batch_hold_present"])
    print("console_bytes_match", copied["console_redacted"]["bytes_match"])
    print("orders", readonly["db"].get("orders"))
    print("stock", readonly["db"].get("stock"))
    print("outbox", readonly["db"].get("outbox"))
    print("redis", readonly["redis"])
    print("app", readonly["app_status"])
    print("identity_ok", readonly["identity_ok"])


def run(args: list[str]) -> subprocess.CompletedProcess:
    return subprocess.run(args, capture_output=True)


def read_only_scene(identity_path: Path) -> dict:
    identity = json.loads(identity_path.read_text(encoding="utf-8"))
    inspects = {}
    for name in (
        "ve-p0vfault2-mysql",
        "ve-p0vfault2-redis",
        "ve-p0vfault2-mq",
        "ve-p0vfault2-probe",
        "ve-p0vfault2-app",
    ):
        item = run(["docker", "inspect", name])
        if item.returncode != 0:
            inspects[name] = {"present": False}
            continue
        body = json.loads(item.stdout)[0]
        ports = body["NetworkSettings"].get("Ports") or {}
        inspects[name] = {
            "present": True,
            "status": body["State"].get("Status"),
            "published": any(ports.values()),
            "id_match": body["Id"] == (identity["containers"].get(name) or {}).get("id"),
        }
    net = json.loads(run(["docker", "network", "inspect", "ve-p0vfault2-net"]).stdout)[0]
    members = sorted(item["Name"] for item in net["Containers"].values())
    fin = json.loads(run(["docker", "inspect", "finservice-mysql84"]).stdout)[0]
    protected = {
        "running": fin["State"]["Status"] == "running",
        "on_fault2_net": "ve-p0vfault2-net" in (fin["NetworkSettings"].get("Networks") or {}),
        "id_match": fin["Id"] == identity["protected_mysql_id"],
    }
    db_proc = run([
        "docker", "exec", "ve-p0vfault2-mysql", "sh", "-c",
        "mysql --user=root --password=\"$MYSQL_ROOT_PASSWORD\" --batch --skip-column-names --execute="
        "\"SELECT 'orders', COUNT(*) FROM voucher_p0vfault2.tb_voucher_order "
        "UNION ALL SELECT 'stock', COALESCE(SUM(stock),-1) FROM voucher_p0vfault2.tb_voucher_stock_bucket WHERE voucher_id=1 "
        "UNION ALL SELECT 'outbox', COUNT(*) FROM voucher_p0vfault2.tb_local_message "
        "UNION ALL SELECT 'consume_log', COUNT(*) FROM voucher_p0vfault2.tb_mq_consume_log\"",
    ])
    if b"password" in db_proc.stdout.lower():
        raise SystemExit("db stdout contained a secret marker")
    db = {}
    for line in db_proc.stdout.decode("utf-8", "replace").splitlines():
        if line.startswith("mysql:"):
            continue
        key, value = line.split("\t")
        db[key] = int(value)
    if db_proc.returncode != 0:
        db["returncode"] = db_proc.returncode
    redis = {}
    for args in (
        ["CONFIG", "GET", "appendonly"],
        ["CONFIG", "GET", "maxmemory"],
        ["CONFIG", "GET", "maxmemory-policy"],
        ["GET", "seckill:stock:1"],
        ["SCARD", "seckill:order:1"],
    ):
        item = run(["docker", "exec", "ve-p0vfault2-redis", "redis-cli", *args])
        redis[" ".join(args)] = item.stdout.decode().strip()
    queues = run([
        "docker", "exec", "ve-p0vfault2-mq", "sh", "-c",
        'auth=$(printf %s "$RABBITMQ_DEFAULT_USER:$RABBITMQ_DEFAULT_PASS" | base64 | tr -d "\\n"); '
        'wget -qO- --header="Authorization: Basic $auth" http://127.0.0.1:15672/api/queues/p0vfault2',
    ])
    queue_rows = []
    if queues.returncode == 0 and queues.stdout.startswith(b"["):
        for item in json.loads(queues.stdout):
            queue_rows.append({
                "name": item.get("name"),
                "messages": item.get("messages"),
                "ready": item.get("messages_ready"),
                "unacked": item.get("messages_unacknowledged"),
                "consumers": item.get("consumers"),
            })
    else:
        queue_rows = [{"returncode": queues.returncode}]
    pinned = ("ve-p0vfault2-mysql", "ve-p0vfault2-mq", "ve-p0vfault2-probe")
    return {
        "db": db,
        "redis": redis,
        "queues": queue_rows,
        "app_status": inspects["ve-p0vfault2-app"].get("status", "absent"),
        "mysql_redis_published": any(
            inspects[name].get("published") for name in ("ve-p0vfault2-mysql", "ve-p0vfault2-redis")
        ),
        "network_match": net["Id"] == identity["network_id"],
        "protected": protected,
        "members": members,
        "identity_ok": (
            net["Id"] == identity["network_id"]
            and protected["running"]
            and not protected["on_fault2_net"]
            and protected["id_match"]
            and all(inspects[name].get("id_match") for name in pinned)
        ),
    }


if __name__ == "__main__":
    main()
