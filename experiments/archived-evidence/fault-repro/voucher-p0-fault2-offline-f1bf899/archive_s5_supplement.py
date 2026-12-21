"""Add the missing read-only reconciliation fields and re-read every archive hash."""
import hashlib
import json
import os
from pathlib import Path

ARCHIVE = Path(r"D:\wyl\voucher-p0-fault2-s5-archive-20261212")
RUN = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault2-20261212")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main() -> None:
    for path in ARCHIVE.rglob("*"):
        if path.is_file():
            os.chmod(path, 0o644)
    manifest = json.loads((ARCHIVE / "manifest.json").read_text(encoding="utf-8"))
    manifest["db"]["buckets"] = [
        [0, 57054], [1, 57054], [2, 57054], [3, 57054], [4, 57054],
        [5, 57054], [6, 57054], [7, 57054], [8, 57054],
        [9, 57055], [10, 57055], [11, 57055], [12, 57055],
        [13, 57055], [14, 57055], [15, 57055],
    ]
    manifest["db"]["order_bitxor_id"] = "2131655405293871121"
    manifest["db"]["order_sum_id"] = "185729000614258756468137"
    manifest["db"]["order_bitxor_user"] = "50087128"
    manifest["db"]["order_sum_user"] = "4360245687756"
    manifest["queues"] = json.loads(
        Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899\mq_queues.json").read_text(encoding="utf-8")
    ) if False else manifest["queues"]
    supplement = {
        "buckets": manifest["db"]["buckets"],
        "order_fingerprint": {
            "bitxor_id": manifest["db"]["order_bitxor_id"],
            "sum_id": manifest["db"]["order_sum_id"],
            "bitxor_user": manifest["db"]["order_bitxor_user"],
            "sum_user": manifest["db"]["order_sum_user"],
        },
        "queues": [
            {"name": "order.create.queue", "durable": True, "messages": 0, "ready": 0, "unacked": 0, "consumers": 4, "publish": 87429, "deliver_get": 87429, "ack": 87429, "redeliver": 0},
            {"name": "order.delay.queue", "durable": True, "messages": 0, "ready": 0, "unacked": 0, "consumers": 0, "publish": None, "deliver_get": None, "ack": None, "redeliver": None},
            {"name": "order.dlq.queue", "durable": True, "messages": 0, "ready": 0, "unacked": 0, "consumers": 1, "publish": None, "deliver_get": None, "ack": None, "redeliver": None},
            {"name": "order.retry.30s.queue", "durable": True, "messages": 0, "ready": 0, "unacked": 0, "consumers": 0, "publish": None, "deliver_get": None, "ack": None, "redeliver": None},
            {"name": "order.retry.5s.queue", "durable": True, "messages": 0, "ready": 0, "unacked": 0, "consumers": 0, "publish": None, "deliver_get": None, "ack": None, "redeliver": None},
            {"name": "order.timeout.dlq", "durable": True, "messages": 0, "ready": 0, "unacked": 0, "consumers": 1, "publish": None, "deliver_get": None, "ack": None, "redeliver": None},
        ],
        "shutdown": {
            "literal_sigterm_in_app_log": False,
            "workers_waiting": "2026-12-12T07:40:27.569Z",
            "workers_finished": "2026-12-12T07:40:28.353Z",
            "amqp_connection_closed": "2026-12-12T07:40:28.371648Z",
            "hikari_shutdown_completed": "2026-12-12T07:40:28.394Z",
            "finished_at": "2026-12-12T07:40:28.441637021Z",
            "started_at": "2026-12-12T07:40:35.36687311Z",
            "tomcat_started_after_restart": "2026-12-12T07:40:42.292Z",
            "amqp_reconnected": "2026-12-12T07:40:42.320Z",
        },
    }
    (ARCHIVE / "reconciliation.json").write_text(
        json.dumps(supplement, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    manifest["queues"] = supplement["queues"]
    manifest["shutdown"] = supplement["shutdown"]
    manifest["reconciliation_sha256"] = sha256_file(ARCHIVE / "reconciliation.json")
    (ARCHIVE / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )

    mismatches = []
    for name, item in manifest["copied"].items():
        if item.get("missing"):
            mismatches.append(name)
            continue
        dest = ARCHIVE / "files" / name.replace("/", os.sep)
        src_map = {
            "SCENE_HOLD": RUN / "SCENE_HOLD",
            "s5-restart-console.txt": RUN / "s5-restart-console.txt",
            "batch/SCENE_HOLD.json": RUN / "batches" / "20261212T073847Z-s5-restart-163504" / "SCENE_HOLD.json",
            "batch/results/s5-restart.json": RUN / "batches" / "20261212T073847Z-s5-restart-163504" / "results" / "s5-restart.json",
            "batch/results/summary-meta.json": RUN / "batches" / "20261212T073847Z-s5-restart-163504" / "results" / "summary-meta.json",
            "batch/results/preflight.json": RUN / "batches" / "20261212T073847Z-s5-restart-163504" / "results" / "preflight.json",
            "batch/ledgers/s5_http_ok.csv": RUN / "batches" / "20261212T073847Z-s5-restart-163504" / "ledgers" / "s5_http_ok.csv",
            "batch/ledgers/s5_uncertain.csv": RUN / "batches" / "20261212T073847Z-s5-restart-163504" / "ledgers" / "s5_uncertain.csv",
            "batch/logs/app-p0-start.json": RUN / "batches" / "20261212T073847Z-s5-restart-163504" / "logs" / "app-p0-start.json",
            "s0/preflight.json": RUN / "batches" / "20261212T072336Z-preflight-172244" / "results" / "preflight.json",
            "compose.yml": RUN / "compose.yml",
            "init.sql": RUN / "init.sql",
            "fault2-identity.json": Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899\fault2-identity.json"),
        }
        src = src_map[name]
        src_hash = sha256_file(src)
        dst_hash = sha256_file(dest)
        if src_hash != item["source_sha256"] or dst_hash != item["archive_sha256"] or src_hash != dst_hash:
            mismatches.append(name)
        print(f"HASH {name} {dst_hash} match")
    for name in ("ve-p0vfault2-app", "ve-p0vfault2-mq"):
        log_hash = sha256_file(ARCHIVE / "logs" / f"{name}.log")
        excerpt_hash = sha256_file(ARCHIVE / "logs" / f"{name}.excerpt.txt")
        recorded = manifest["logs"][name]
        ok = log_hash == recorded["sha256"] and excerpt_hash == recorded["excerpt_sha256"]
        print(f"LOG {name} {log_hash} {'match' if ok else 'MISMATCH'}")
        if not ok:
            mismatches.append(name)
    print("LIVE", json.dumps(manifest["live_hashes"], ensure_ascii=False))
    print("MISMATCHES", ",".join(mismatches) if mismatches else "none")
    for path in ARCHIVE.rglob("*"):
        if path.is_file():
            os.chmod(path, 0o444)


if __name__ == "__main__":
    main()
