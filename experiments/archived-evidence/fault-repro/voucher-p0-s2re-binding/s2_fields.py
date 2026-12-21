import json
from pathlib import Path

root = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-s2re-20261212\batches\20261212T041400Z-fallback-p0-c16-133216")
fail = json.loads((root / "results" / "p0-fallback-respect-close-c16-r1-fail.json").read_text(encoding="utf-8"))
hold = json.loads((root / "SCENE_HOLD.json").read_text(encoding="utf-8"))
print("reasons", fail["failure_reasons"])
print("hold_reasons", hold["evidence"]["failure_reasons"])
ev = fail["fallback_path_evidence"]
print("path", ev["execution_path"], ev["mq_redeliver_status"], ev["mq_redeliver_delta"])
print("http", fail["http_cats"])
print("errors", fail["error_breakdown"])
print("user_set", {k: v for k, v in fail["reconcile"]["redis_db_user_set"].items()})
q = fail["mq_queues_after"]["order.create.queue"]
print("create_after", {k: q[k] for k in ("ready", "unacked", "consumers", "messages", "durable", "stats_present", "error")})
print("unavail", fail["unavailable_metrics"])
names = []
for row in fail["docker_stats"]:
    if isinstance(row, dict):
        names.append(sorted(row)[:8])
        break
print("stat_keys_sample", names)
print("rounds", [p.name for p in (root / "results").iterdir()])
