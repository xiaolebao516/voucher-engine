import json
from pathlib import Path

root = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-s2re-20261212\batches\20261212T044737Z-fallback-p0-c16-155756\results")
keys = [
    "verdict", "consistency", "failure_reasons", "total_requests", "error_total", "error_rate",
    "entry_success_qps", "resp_p50_ms", "resp_p99_ms", "inject_sec", "drain_sec", "drain_orders",
    "drain_only_tps", "persisted_tps", "persisted_tps_including_verify", "drain_verify_sec",
    "orders_persisted", "mq_ready_max", "mq_unacked_max", "mq_all_queues_empty",
    "deadlocks_delta", "row_lock_waits", "row_lock_time_ms", "tx_commit_delta", "tx_rollback_delta",
    "probe_statements", "tx_per_order_approx", "mysql_cpu_ms", "io_write_mb",
    "innodb_os_log_fsyncs_delta", "mysql_threads_connected_end", "mysql_threads_running_end",
    "keepalive_reconnects",
]
for name in ("respect-close-c0016-r1.json", "respect-close-c0016-r2.json", "respect-close-c0016-r3.json"):
    data = json.loads((root / "fallback" / "p0" / name).read_text(encoding="utf-8"))
    print("ROUND", name)
    for key in keys:
        if key in data:
            print(key, data[key])
    ev = data["fallback_path_evidence"]
    print("path", ev["execution_path"], ev["mq_redeliver_status"], ev["mq_redeliver_delta"], ev["indirect_batch_path_consistent"])
    print("log", ev["app_log_single_fallback_hits"], ev["app_log_error_count"], ev["app_log_warn_count"])
    print("delta", data["mq_stats_delta"])
    recon = data["reconcile"]
    print("recon", {k: recon[k] for k in (
        "confirmed_ids", "unique_confirmed_ids", "missing_confirmed", "extra_orders",
        "duplicate_pairs", "negative_buckets", "uncertain_responses", "db_stock", "redis_stock",
        "stock_conserved", "confirmed_persisted",
    )})
    users = recon["redis_db_user_set"]
    print("users", {k: users[k] for k in (
        "db_distinct_users", "redis_order_set_members", "redis_only_users_count",
        "db_only_users_count", "exact_set_match",
    )})
    audit = data["bucket_audit"]
    print("audit", audit["fallback_orders"], audit["preferred_hit_orders"], audit["preferred_bucket0_violations"], audit["all_buckets_conserved"], audit["scenario_bucket_ok"])
    redis_m = data["redis_metrics"]
    print("redis", redis_m["commands_delta"], redis_m["evicted_keys_end"])
    jvm = data["jvm_metrics"]
    print("jvm", jvm.get("proc_vmsize"), jvm.get("proc_vmrss"), jvm.get("proc_threads"))
    print("unavail_n", len(data["unavailable_metrics"]))
    print("---")

pre = json.loads((root / "preflight.json").read_text(encoding="utf-8"))
print("preflight", pre["verdict"], pre["p0_sha"], pre["runtime_hashes"]["p0_jar_sha256"])
meta = json.loads((root / "summary-meta.json").read_text(encoding="utf-8"))
print("summary", meta["batch_id"], meta["protected_all_ok"], meta["scene_hold"], meta["stop_reason"])
print("hold_now", Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-s2re-20261212\SCENE_HOLD").exists())
