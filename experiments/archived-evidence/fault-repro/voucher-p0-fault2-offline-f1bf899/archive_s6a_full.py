"""Read-only complete archive of the failed S6a scene.

Does not clear HOLD, start containers, apply the stdin patch, or write any
earlier S5 or S5b file. Missing historical fields stay unavailable.
"""
import hashlib
import json
import os
import stat
import subprocess
from pathlib import Path

RUN = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault2-20261212")
ARCHIVE = Path(r"D:\wyl\voucher-p0-fault2-s6a-full-archive-20261212")
PARTIAL = Path(r"D:\wyl\voucher-p0-fault2-s6a-archive-20261212")
IDENTITY_PATH = Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899\fault2-identity.json")
BATCH_ID = "20261212T082654Z-s6a-timeout-batch-168820"
BATCH = RUN / "batches" / BATCH_ID
TERMINAL = Path(
    r"C:\Users\Administrator\.grok\agent-host-daemon\projects"
    r"\D-wyl-voucher-engine-p0-verify\terminals\178369.txt"
)
UNAVAILABLE = "unavailable"
NEIGHBORS = {
    "s5_batch_hold": RUN / "batches" / "20261212T073847Z-s5-restart-163504" / "SCENE_HOLD.json",
    "s5b_result": RUN / "batches" / "20261212T082103Z-s5b-restart-backlog-116216" / "results" / "s5b-restart-backlog.json",
}


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def secret_line(line: str) -> bool:
    lower = line.lower()
    return "password" in lower or "authorization" in lower or "secret" in lower


def run(args: list[str]) -> subprocess.CompletedProcess:
    return subprocess.run(args, capture_output=True)


def mysql(statement: str) -> list[str]:
    proc = run([
        "docker", "exec", "ve-p0vfault2-mysql", "sh", "-c",
        'mysql --user=root --password="$MYSQL_ROOT_PASSWORD" --batch --skip-column-names --execute='
        + json.dumps(statement),
    ])
    text = proc.stdout.decode("utf-8", "replace")
    if "password" in text.lower():
        raise SystemExit("mysql stdout contained a secret marker")
    if proc.returncode != 0:
        raise SystemExit(f"mysql read failed rc={proc.returncode}")
    return [line for line in text.splitlines() if line and not line.startswith("mysql:")]


def copy_exact(src: Path, dest: Path) -> dict:
    data = src.read_bytes()
    text = data.decode("utf-8", "replace")
    if any(secret_line(line) for line in text.splitlines()):
        raise SystemExit(f"refusing to copy a secret-bearing file: {src.name}")
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(data)
    source_sha = sha256_file(src)
    archive_sha = sha256_file(dest)
    reread = sha256_file(src)
    if not (source_sha == archive_sha == reread):
        raise SystemExit(f"hash mismatch while copying {src}")
    return {
        "source_bytes": len(data),
        "archive_bytes": dest.stat().st_size,
        "source_sha256": source_sha,
        "archive_sha256": archive_sha,
        "reread_sha256": reread,
        "match": True,
    }


def neighbor_hashes() -> dict:
    return {name: {"bytes": path.stat().st_size, "sha256": sha256_file(path)} for name, path in NEIGHBORS.items()}


def main() -> None:
    if ARCHIVE.exists():
        raise SystemExit("full archive already exists")
    before = neighbor_hashes()
    hold = json.loads((RUN / "SCENE_HOLD").read_text(encoding="utf-8"))
    evidence = hold.get("evidence") or {}
    mutations = evidence.get("mutations")
    if not isinstance(mutations, list):
        mutations = UNAVAILABLE
    terminal_text = TERMINAL.read_text(encoding="utf-8")
    exit_lines = [
        line for line in terminal_text.splitlines()
        if line.startswith("SCENARIO_START s6a-timeout-batch")
        or line.startswith("SCENARIO_EXIT s6a-timeout-batch")
        or line.startswith("SCENARIO_STOP s6a-timeout-batch")
        or line.startswith("exit_code:")
    ]
    if any(secret_line(line) for line in exit_lines):
        raise SystemExit("runner exit lines contained a secret marker")

    ARCHIVE.mkdir()
    files = ARCHIVE / "files"
    copied = {
        "SCENE_HOLD": copy_exact(RUN / "SCENE_HOLD", files / "SCENE_HOLD"),
        "batch/SCENE_HOLD.json": copy_exact(BATCH / "SCENE_HOLD.json", files / "batch" / "SCENE_HOLD.json"),
        "batch/results/preflight.json": copy_exact(
            BATCH / "results" / "preflight.json", files / "batch" / "results" / "preflight.json"
        ),
        "s6a-timeout-batch-console.txt": copy_exact(
            RUN / "s6a-timeout-batch-console.txt", files / "s6a-timeout-batch-console.txt"
        ),
    }
    exit_path = files / "runner-s6a-exit.txt"
    exit_bytes = ("\n".join(exit_lines) + "\n").encode("utf-8")
    exit_path.write_bytes(exit_bytes)
    copied["runner-s6a-exit.txt"] = {
        "source": "terminal 178369 extracted s6a lines only; raw terminal was not copied",
        "archive_bytes": len(exit_bytes),
        "archive_sha256": sha256_bytes(exit_bytes),
        "match": True,
    }

    pins = {}
    for name in ("p0v_harness.py", "p0v_fault_harness.py", "load_ids.py", "compose.yml", "init.sql", "SCENE_HOLD"):
        path = RUN / name
        first = sha256_file(path)
        second = sha256_file(path)
        if first != second:
            raise SystemExit(f"pin changed during read: {name}")
        pins[name] = {"bytes": path.stat().st_size, "sha256": first}
    jar = RUN / "jars" / "p0-a3f5c490.jar"
    pins["jars/p0-a3f5c490.jar"] = {"bytes": jar.stat().st_size, "sha256": sha256_file(jar)}

    partial_hold = sha256_file(PARTIAL / "files" / "SCENE_HOLD")
    if partial_hold != pins["SCENE_HOLD"]["sha256"]:
        raise SystemExit("earlier partial archive HOLD no longer matches the source")

    identity = json.loads(IDENTITY_PATH.read_text(encoding="utf-8"))
    containers = {}
    for name in ("ve-p0vfault2-mysql", "ve-p0vfault2-redis", "ve-p0vfault2-mq", "ve-p0vfault2-probe", "ve-p0vfault2-app"):
        proc = run(["docker", "inspect", name])
        if proc.returncode != 0:
            containers[name] = {"present": False, "id": UNAVAILABLE, "image_id": UNAVAILABLE, "volumes": UNAVAILABLE}
            continue
        body = json.loads(proc.stdout)[0]
        ports = body["NetworkSettings"].get("Ports") or {}
        published = {key: value for key, value in ports.items() if value}
        volumes = sorted(
            mount.get("Name") for mount in body.get("Mounts") or [] if mount.get("Type") == "volume" and mount.get("Name")
        )
        pinned = identity["containers"].get(name)
        containers[name] = {
            "present": True,
            "id": body["Id"],
            "image_id": body.get("Image"),
            "image_name": (body.get("Config") or {}).get("Image"),
            "status": body["State"].get("Status"),
            "started_at": body["State"].get("StartedAt"),
            "networks": sorted((body["NetworkSettings"].get("Networks") or {}).keys()),
            "volumes": volumes,
            "published_ports": published,
            "id_match": None if pinned is None else body["Id"] == pinned["id"],
            "image_match": None if pinned is None else body.get("Image") == pinned["image_id"],
            "volume_match": None if pinned is None else volumes == pinned["volumes"],
        }
    net_proc = run(["docker", "network", "inspect", "ve-p0vfault2-net"])
    if net_proc.returncode != 0:
        raise SystemExit("fault2 network inspect failed")
    net = json.loads(net_proc.stdout)[0]
    members = sorted(item["Name"] for item in (net.get("Containers") or {}).values())

    count_rows = mysql(
        "SELECT 'orders', COUNT(*) FROM voucher_p0vfault2.tb_voucher_order "
        "UNION ALL SELECT 'orders_v1', COUNT(*) FROM voucher_p0vfault2.tb_voucher_order WHERE voucher_id=1 "
        "UNION ALL SELECT 'stock_rows', COUNT(*) FROM voucher_p0vfault2.tb_voucher_stock_bucket WHERE voucher_id=1 "
        "UNION ALL SELECT 'stock_sum', SUM(stock) FROM voucher_p0vfault2.tb_voucher_stock_bucket WHERE voucher_id=1 "
        "UNION ALL SELECT 'neg_buckets', COUNT(*) FROM voucher_p0vfault2.tb_voucher_stock_bucket WHERE voucher_id=1 AND stock<0 "
        "UNION ALL SELECT 'outbox', COUNT(*) FROM voucher_p0vfault2.tb_local_message "
        "UNION ALL SELECT 'consume_log', COUNT(*) FROM voucher_p0vfault2.tb_mq_consume_log"
    )
    counts = {}
    for line in count_rows:
        key, value = line.split("\t")
        counts[key] = UNAVAILABLE if value == r"\N" else int(value)
    bucket_rows = mysql(
        "SELECT bucket_id, stock FROM voucher_p0vfault2.tb_voucher_stock_bucket "
        "WHERE voucher_id=1 ORDER BY bucket_id"
    )
    buckets = []
    for line in bucket_rows:
        bucket_id, stock = line.split("\t")
        buckets.append({"bucket_id": int(bucket_id), "stock": int(stock)})
    fingerprint_row = mysql(
        "SELECT COUNT(*), BIT_XOR(id), SUM(id), BIT_XOR(user_id), SUM(user_id) "
        "FROM voucher_p0vfault2.tb_voucher_order WHERE voucher_id=1"
    )[0].split("\t")
    order_count = int(fingerprint_row[0])
    if order_count == 0:
        fingerprint = UNAVAILABLE
    else:
        fingerprint = {
            "bitxor_id": fingerprint_row[1],
            "sum_id": fingerprint_row[2],
            "bitxor_user": fingerprint_row[3],
            "sum_user": fingerprint_row[4],
        }

    redis = {}
    for args in (
        ["CONFIG", "GET", "appendonly"],
        ["CONFIG", "GET", "maxmemory"],
        ["CONFIG", "GET", "maxmemory-policy"],
        ["GET", "seckill:stock:1"],
        ["SCARD", "seckill:order:1"],
        ["SCARD", "seckill:refund:1"],
        ["DBSIZE"],
    ):
        item = run(["docker", "exec", "ve-p0vfault2-redis", "redis-cli", *args])
        if item.returncode != 0:
            redis[" ".join(args)] = UNAVAILABLE
        else:
            redis[" ".join(args)] = item.stdout.decode().strip()

    queue_proc = run([
        "docker", "exec", "ve-p0vfault2-mq", "sh", "-c",
        'auth=$(printf %s "$RABBITMQ_DEFAULT_USER:$RABBITMQ_DEFAULT_PASS" | base64 | tr -d "\\n"); '
        'wget -qO- --header="Authorization: Basic $auth" http://127.0.0.1:15672/api/queues/p0vfault2',
    ])
    if queue_proc.returncode != 0 or not queue_proc.stdout.startswith(b"["):
        queues = UNAVAILABLE
    else:
        queues = []
        for item in json.loads(queue_proc.stdout):
            stats = item.get("message_stats") if isinstance(item.get("message_stats"), dict) else {}
            queues.append({
                "name": item.get("name"),
                "durable": item.get("durable"),
                "messages": item.get("messages"),
                "ready": item.get("messages_ready"),
                "unacked": item.get("messages_unacknowledged"),
                "consumers": item.get("consumers"),
                "publish": stats.get("publish", UNAVAILABLE),
                "deliver_get": stats.get("deliver_get", UNAVAILABLE),
                "ack": stats.get("ack", UNAVAILABLE),
                "redeliver": stats.get("redeliver", UNAVAILABLE),
            })

    missing = {
        "batch/results/s6a-timeout-batch.json": UNAVAILABLE,
        "batch/results/summary-meta.json": UNAVAILABLE,
        "batch/ledgers": UNAVAILABLE,
        "batch/logs/app-p0-start.json": UNAVAILABLE,
        "hold_recorded_exit_code": UNAVAILABLE,
        "failure_time_bucket_snapshot": UNAVAILABLE,
        "failure_time_order_fingerprint": UNAVAILABLE,
        "failure_time_queue_snapshot": UNAVAILABLE,
        "failure_time_redis_snapshot": UNAVAILABLE,
        "raw_runner_terminal": "not archived",
        "raw_container_logs": "not archived",
    }
    for relative, marker in (
        ("results/s6a-timeout-batch.json", "batch/results/s6a-timeout-batch.json"),
        ("results/summary-meta.json", "batch/results/summary-meta.json"),
        ("logs/app-p0-start.json", "batch/logs/app-p0-start.json"),
    ):
        if (BATCH / relative).exists():
            raise SystemExit(f"expected missing file is present: {relative}")
    ledger_files = [path for path in (BATCH / "ledgers").rglob("*") if path.is_file()] if (BATCH / "ledgers").exists() else []
    if ledger_files:
        raise SystemExit("unexpected ledger files are present")
    missing["batch/ledgers"] = "unavailable: directory exists and contains no files"

    after = neighbor_hashes()
    if after != before:
        raise SystemExit("S5 or S5b file changed during the archive")
    if sha256_file(RUN / "SCENE_HOLD") != pins["SCENE_HOLD"]["sha256"]:
        raise SystemExit("source HOLD changed during the archive")

    record = {
        "kind": "fault2-s6a-hold-readonly-full-archive",
        "scene": "ve-p0v-fault2-20261212",
        "batch": BATCH_ID,
        "patch_applied": False,
        "scenario_rerun": False,
        "hold_cleared": False,
        "error": hold.get("reason"),
        "batch_id": hold.get("batch_id"),
        "mutations": mutations,
        "hold_at_unix": hold.get("at"),
        "runner_observed_exit": exit_lines,
        "copied": copied,
        "pins": pins,
        "partial_archive_hold_sha256": partial_hold,
        "identity": {
            "network_id": net["Id"],
            "network_match": net["Id"] == identity["network_id"],
            "members": members,
            "containers": containers,
        },
        "archive_time_snapshot": {
            "db_counts": counts,
            "buckets": buckets,
            "order_fingerprint": fingerprint,
            "redis": redis,
            "queues": queues,
        },
        "not_recorded": missing,
        "neighbors_untouched": after,
    }
    manifest_path = ARCHIVE / "manifest.json"
    manifest_path.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    problems = []
    for name, item in copied.items():
        if name == "runner-s6a-exit.txt":
            if sha256_file(exit_path) != item["archive_sha256"]:
                problems.append(name)
            continue
        src = {
            "SCENE_HOLD": RUN / "SCENE_HOLD",
            "batch/SCENE_HOLD.json": BATCH / "SCENE_HOLD.json",
            "batch/results/preflight.json": BATCH / "results" / "preflight.json",
            "s6a-timeout-batch-console.txt": RUN / "s6a-timeout-batch-console.txt",
        }[name]
        if sha256_file(src) != item["source_sha256"] or sha256_file(ARCHIVE / "files" / name.replace("/", os.sep)) != item["archive_sha256"]:
            problems.append(name)
    if problems or neighbor_hashes() != before:
        raise SystemExit(f"reread failed {problems}")
    (ARCHIVE / "REREAD_OK").write_text("ok\n", encoding="utf-8")
    for path in ARCHIVE.rglob("*"):
        if path.is_file():
            os.chmod(path, stat.S_IREAD)
    print("FULL_ARCHIVE_OK")
    print("hold", pins["SCENE_HOLD"]["sha256"])
    print("batch_hold", copied["batch/SCENE_HOLD.json"]["source_sha256"])
    print("preflight", copied["batch/results/preflight.json"]["source_sha256"])
    print("console", copied["s6a-timeout-batch-console.txt"]["source_sha256"])
    print("harness", pins["p0v_harness.py"]["sha256"])
    print("buckets", len(buckets), counts.get("stock_sum"), counts.get("orders"))
    print("fingerprint", fingerprint)
    print("app", containers["ve-p0vfault2-app"]["present"])
    print("network_match", net["Id"] == identity["network_id"])
    print("neighbors", after["s5_batch_hold"]["sha256"], after["s5b_result"]["sha256"])


if __name__ == "__main__":
    main()
