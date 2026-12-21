"""Read-only archive of the fault2 S5 INVALID scene. No container or HOLD changes."""
import hashlib
import json
import os
import shutil
import subprocess
from pathlib import Path

RUN = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault2-20261212")
ROOT = Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899")
ARCHIVE = Path(r"D:\wyl\voucher-p0-fault2-s5-archive-20261212")
BATCH = RUN / "batches" / "20261212T073847Z-s5-restart-163504"
S0_PREFLIGHT = RUN / "batches" / "20261212T072336Z-preflight-172244" / "results" / "preflight.json"
SINCE = "2026-12-12T07:38:00Z"
UNTIL = "2026-12-12T07:42:30Z"
SKIP_KEY = ("password", "cmd", "top", "authorization", "env", "secret")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def run(args: list[str]) -> subprocess.CompletedProcess:
    return subprocess.run(args, capture_output=True)


def copy_file(src: Path, dest: Path) -> dict:
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src, dest)
    return {
        "source_bytes": src.stat().st_size,
        "archive_bytes": dest.stat().st_size,
        "source_sha256": sha256_file(src),
        "archive_sha256": sha256_file(dest),
        "match": sha256_file(src) == sha256_file(dest),
    }


def redact_text(raw: bytes) -> str:
    lines = []
    for line in raw.decode("utf-8", "replace").splitlines():
        if "password" in line.lower() or "authorization" in line.lower():
            lines.append("[redacted]")
        else:
            lines.append(line)
    return "\n".join(lines) + ("\n" if lines else "")


def safe_walk(obj, prefix=""):
    if isinstance(obj, dict):
        out = {}
        for key, value in obj.items():
            if any(part in key.lower() for part in SKIP_KEY):
                out[key] = "<omitted>"
                continue
            out[key] = safe_walk(value, prefix + key + ".")
        return out
    if isinstance(obj, list):
        if obj and isinstance(obj[0], (dict, list)):
            return {"count": len(obj)}
        if len(obj) > 16:
            return {"count": len(obj)}
        return [safe_walk(item) for item in obj]
    text = str(obj)
    if "password" in text.lower() or len(text) > 180:
        return "<omitted>"
    return obj


def main() -> None:
    if ARCHIVE.exists():
        raise SystemExit("archive directory already exists")
    ARCHIVE.mkdir()
    copied = {}
    sources = {
        "SCENE_HOLD": RUN / "SCENE_HOLD",
        "s5-restart-console.txt": RUN / "s5-restart-console.txt",
        "batch/SCENE_HOLD.json": BATCH / "SCENE_HOLD.json",
        "batch/results/s5-restart.json": BATCH / "results" / "s5-restart.json",
        "batch/results/summary-meta.json": BATCH / "results" / "summary-meta.json",
        "batch/results/preflight.json": BATCH / "results" / "preflight.json",
        "batch/ledgers/s5_http_ok.csv": BATCH / "ledgers" / "s5_http_ok.csv",
        "batch/ledgers/s5_uncertain.csv": BATCH / "ledgers" / "s5_uncertain.csv",
        "batch/logs/app-p0-start.json": BATCH / "logs" / "app-p0-start.json",
        "s0/preflight.json": S0_PREFLIGHT,
        "compose.yml": RUN / "compose.yml",
        "init.sql": RUN / "init.sql",
    }
    for name, src in sources.items():
        if not src.is_file():
            copied[name] = {"missing": True}
            continue
        copied[name] = copy_file(src, ARCHIVE / "files" / name.replace("/", os.sep))

    live_hashes = {}
    for name in ("p0v_harness.py", "p0v_fault_harness.py", "load_ids.py", "compose.yml", "init.sql"):
        path = RUN / name
        live_hashes[name] = {"bytes": path.stat().st_size, "sha256": sha256_file(path)}
    jar = RUN / "jars" / "p0-a3f5c490.jar"
    live_hashes["jars/p0-a3f5c490.jar"] = {"bytes": jar.stat().st_size, "sha256": sha256_file(jar)}

    identity_path = ROOT / "fault2-identity.json"
    identity = json.loads(identity_path.read_text(encoding="utf-8"))
    identity_copy = ARCHIVE / "files" / "fault2-identity.json"
    identity_copy.write_bytes(identity_path.read_bytes())
    copied["fault2-identity.json"] = {
        "source_sha256": sha256_file(identity_path),
        "archive_sha256": sha256_file(identity_copy),
        "match": sha256_file(identity_path) == sha256_file(identity_copy),
    }

    inspects = {}
    for name in (
        "ve-p0vfault2-mysql",
        "ve-p0vfault2-redis",
        "ve-p0vfault2-mq",
        "ve-p0vfault2-probe",
        "ve-p0vfault2-app",
    ):
        item = json.loads(run(["docker", "inspect", name]).stdout)[0]
        state = item["State"]
        ports = item["HostConfig"].get("PortBindings") or {}
        published = {
            key: value
            for key, value in (item["NetworkSettings"].get("Ports") or {}).items()
            if value
        }
        inspects[name] = {
            "id": item["Id"],
            "image": item["Image"],
            "status": state.get("Status"),
            "started_at": state.get("StartedAt"),
            "finished_at": state.get("FinishedAt"),
            "exit_code": state.get("ExitCode"),
            "oom": state.get("OOMKilled"),
            "networks": sorted((item["NetworkSettings"].get("Networks") or {}).keys()),
            "port_bindings": ports,
            "published_ports": published,
            "volumes": sorted(
                mount["Name"] for mount in item.get("Mounts") or [] if mount.get("Type") == "volume"
            ),
        }
    net = json.loads(run(["docker", "network", "inspect", "ve-p0vfault2-net"]).stdout)[0]
    members = sorted(item["Name"] for item in net["Containers"].values())
    fin = json.loads(run(["docker", "inspect", "finservice-mysql84"]).stdout)[0]
    identity_check = {
        "network_match": net["Id"] == identity["network_id"],
        "protected_mysql_running": fin["State"]["Status"] == "running",
        "protected_mysql_on_fault2_net": "ve-p0vfault2-net" in (fin["NetworkSettings"].get("Networks") or {}),
        "protected_mysql_id_match": fin["Id"] == identity["protected_mysql_id"],
        "containers": {},
        "members": members,
    }
    for name, pinned in identity["containers"].items():
        identity_check["containers"][name] = {
            "id_match": inspects[name]["id"] == pinned["id"],
            "image_match": inspects[name]["image"] == pinned["image_id"],
            "status": inspects[name]["status"],
        }

    sql = (
        "SELECT 'orders', COUNT(*) FROM voucher_p0vfault2.tb_voucher_order "
        "UNION ALL SELECT 'orders_v1', COUNT(*) FROM voucher_p0vfault2.tb_voucher_order WHERE voucher_id=1 "
        "UNION ALL SELECT 'stock', COALESCE(SUM(stock),-1) FROM voucher_p0vfault2.tb_voucher_stock_bucket WHERE voucher_id=1 "
        "UNION ALL SELECT 'neg', COUNT(*) FROM voucher_p0vfault2.tb_voucher_stock_bucket WHERE voucher_id=1 AND stock<0 "
        "UNION ALL SELECT 'outbox', COUNT(*) FROM voucher_p0vfault2.tb_local_message "
        "UNION ALL SELECT 'consume_log', COUNT(*) FROM voucher_p0vfault2.tb_mq_consume_log "
        "UNION ALL SELECT 'flush', @@innodb_flush_log_at_trx_commit "
        "UNION ALL SELECT 'sync_binlog', @@sync_binlog "
        "UNION ALL SELECT 'buffer_pool', @@innodb_buffer_pool_size;"
    )
    db = run([
        "docker", "exec", "ve-p0vfault2-mysql", "sh", "-c",
        'mysql --user=root --password="$MYSQL_ROOT_PASSWORD" --batch --skip-column-names --execute="' + sql + '"',
    ])
    db_text = db.stdout.decode("utf-8", "replace")
    if "password" in db_text.lower():
        raise SystemExit("db stdout unexpectedly contained a secret marker")
    db_rows = {}
    for line in db_text.splitlines():
        if line.startswith("mysql:"):
            continue
        key, value = line.split("\t")
        db_rows[key] = int(value)
    dup = run([
        "docker", "exec", "ve-p0vfault2-mysql", "sh", "-c",
        'mysql --user=root --password="$MYSQL_ROOT_PASSWORD" --batch --skip-column-names --execute='
        '"SELECT COUNT(*) FROM (SELECT user_id FROM voucher_p0vfault2.tb_voucher_order '
        'WHERE voucher_id=1 GROUP BY user_id, voucher_id HAVING COUNT(*)>1) t"',
    ])
    dup_text = dup.stdout.decode().strip().splitlines()[-1]
    db_rows["dup_pairs"] = int(dup_text)
    buckets = run([
        "docker", "exec", "ve-p0vfault2-mysql", "sh", "-c",
        'mysql --user=root --password="$MYSQL_ROOT_PASSWORD" --batch --skip-column-names --execute='
        '"SELECT stock_bucket_id, stock FROM voucher_p0vfault2.tb_voucher_stock_bucket '
        'WHERE voucher_id=1 ORDER BY stock_bucket_id"',
    ])
    bucket_text = buckets.stdout.decode("utf-8", "replace")
    if buckets.returncode != 0:
        bucket_text = ""
        columns = run([
            "docker", "exec", "ve-p0vfault2-mysql", "sh", "-c",
            'mysql --user=root --password="$MYSQL_ROOT_PASSWORD" --batch --skip-column-names --execute='
            '"SELECT COLUMN_NAME FROM information_schema.COLUMNS '
            'WHERE TABLE_SCHEMA=\'voucher_p0vfault2\' AND TABLE_NAME=\'tb_voucher_stock_bucket\'"',
        ])
        db_rows["bucket_columns"] = columns.stdout.decode().split()
    else:
        db_rows["buckets"] = [
            [int(part) for part in line.split("\t")]
            for line in bucket_text.splitlines() if "\t" in line
        ]

    redis = {}
    for args in (
        ["GET", "seckill:stock:1"],
        ["SCARD", "seckill:order:1"],
        ["SCARD", "seckill:refund:1"],
        ["DBSIZE"],
        ["CONFIG", "GET", "appendonly"],
        ["CONFIG", "GET", "maxmemory"],
        ["CONFIG", "GET", "maxmemory-policy"],
    ):
        item = run(["docker", "exec", "ve-p0vfault2-redis", "redis-cli", *args])
        redis[" ".join(args)] = item.stdout.decode().strip()

    queue_raw = run([
        "docker", "exec", "ve-p0vfault2-mq", "sh", "-c",
        'wget -qO- --user "$RABBITMQ_DEFAULT_USER" --password "$RABBITMQ_DEFAULT_PASS" '
        "http://127.0.0.1:15672/api/queues/p0vfault2",
    ])
    queues = []
    if queue_raw.returncode == 0 and queue_raw.stdout.startswith(b"["):
        for item in json.loads(queue_raw.stdout):
            stats = item.get("message_stats") or {}
            queues.append({
                "name": item.get("name"),
                "durable": item.get("durable"),
                "messages": item.get("messages"),
                "ready": item.get("messages_ready"),
                "unacked": item.get("messages_unacknowledged"),
                "consumers": item.get("consumers"),
                "publish": stats.get("publish"),
                "deliver_get": stats.get("deliver_get"),
                "ack": stats.get("ack"),
                "redeliver": stats.get("redeliver"),
            })
    else:
        queues = [{"error": "queue api unavailable", "returncode": queue_raw.returncode}]

    log_dir = ARCHIVE / "logs"
    log_dir.mkdir()
    log_meta = {}
    needles = ("SIGTERM", "shutdown", "Shutdown", "AMQP", "Tomcat", "stopped", "Stopped", "closing", "closed")
    for name in ("ve-p0vfault2-app", "ve-p0vfault2-mq"):
        raw = run(["docker", "logs", "--since", SINCE, "--until", UNTIL, name])
        blob = raw.stdout + raw.stderr
        target = log_dir / f"{name}.log"
        target.write_bytes(blob)
        excerpt_lines = []
        for line in blob.decode("utf-8", "replace").splitlines():
            if "password" in line.lower() or "authorization" in line.lower():
                continue
            if any(needle in line for needle in needles):
                excerpt_lines.append(line[:300])
        excerpt = log_dir / f"{name}.excerpt.txt"
        excerpt.write_text("\n".join(excerpt_lines) + "\n", encoding="utf-8")
        log_meta[name] = {
            "bytes": len(blob),
            "sha256": sha256_bytes(blob),
            "excerpt_lines": len(excerpt_lines),
            "excerpt_sha256": sha256_file(excerpt),
        }

    report = json.loads((BATCH / "results" / "s5-restart.json").read_text(encoding="utf-8"))
    public_report = safe_walk(report)
    (ARCHIVE / "s5-public-summary.json").write_text(
        json.dumps(public_report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    ledger_counts = {}
    for name in ("s5_http_ok.csv", "s5_uncertain.csv"):
        path = BATCH / "ledgers" / name
        lines = [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
        ledger_counts[name] = {"lines": len(lines), "sha256": sha256_file(path)}

    manifest = {
        "kind": "fault2-s5-invalid-readonly-archive",
        "scene": "ve-p0v-fault2-20261212",
        "batch": BATCH.name,
        "copied": copied,
        "live_hashes": live_hashes,
        "identity_check": identity_check,
        "inspect": inspects,
        "db": db_rows,
        "redis": redis,
        "queues": queues,
        "logs": log_meta,
        "ledger_counts": ledger_counts,
        "db_returncode": db.returncode,
        "dup_returncode": dup.returncode,
    }
    manifest_path = ARCHIVE / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    reread_ok = True
    for name, item in copied.items():
        if item.get("missing") or not item.get("match"):
            reread_ok = False
            continue
        dest = ARCHIVE / "files" / name.replace("/", os.sep)
        if sha256_file(dest) != item["archive_sha256"]:
            reread_ok = False
    for name, item in log_meta.items():
        if sha256_file(log_dir / f"{name}.log") != item["sha256"]:
            reread_ok = False
        if sha256_file(log_dir / f"{name}.excerpt.txt") != item["excerpt_sha256"]:
            reread_ok = False
    (ARCHIVE / "REREAD_OK").write_text("ok\n" if reread_ok else "mismatch\n", encoding="utf-8")
    for path in ARCHIVE.rglob("*"):
        if path.is_file():
            os.chmod(path, 0o444)
    print("ARCHIVE_DIR", ARCHIVE)
    print("REREAD", "ok" if reread_ok else "mismatch")
    print("DB", json.dumps(db_rows, ensure_ascii=False))
    print("REDIS", json.dumps(redis, ensure_ascii=False))
    print("QUEUES", json.dumps(queues, ensure_ascii=False))
    print("IDENTITY", json.dumps({
        "network_match": identity_check["network_match"],
        "protected_running": identity_check["protected_mysql_running"],
        "protected_on_fault2": identity_check["protected_mysql_on_fault2_net"],
        "protected_id_match": identity_check["protected_mysql_id_match"],
        "containers": identity_check["containers"],
        "members": identity_check["members"],
    }, ensure_ascii=False))
    print("LOGS", json.dumps(log_meta, ensure_ascii=False))
    print("LEDGERS", json.dumps(ledger_counts, ensure_ascii=False))
    print("APP_STATE", json.dumps({
        name: {
            "status": item["status"],
            "started_at": item["started_at"],
            "finished_at": item["finished_at"],
            "published_ports": item["published_ports"],
            "port_bindings": item["port_bindings"],
        }
        for name, item in inspects.items()
    }, ensure_ascii=False))


if __name__ == "__main__":
    main()
