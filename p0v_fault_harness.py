#!/usr/bin/env python3
"""Standalone P0 fault & reliability acceptance harness for ve-p0v-20261212 (S4-S6).

Strictly scoped to local synthetic-data isolated stack (ve-p0v2-*) reliability verification:
- S4a (s4a-intrabatch):    Intra-batch duplicate orderId & duplicate userId transaction/Lua compensation.
- S4b (s4b-crossbatch):    Cross-batch redelivered orderId & duplicate userId transaction/Lua compensation.
- S5  (s5-restart):        Mid-consumption service restart, unacked redelivery & per-order set-diff audit.
- S6a (s6a-timeout-batch): 10,000-order batch timeout refund with pre-start vs app-ready timing.
- S6b (s6b-refund-replay): 100-row designated REDIS_REFUND outbox idempotent replay.
- S6c (s6c-redis-outage):  Temporary dedicated Redis container stop/start & RedisRefundRelayTask recovery.

Decoupled from S0-S2 (p0v_harness.py) so S4-S6 review never blocks hot-bucket/fallback execution.
Reuses p0v_harness strict guardrails: read-only identity binding, SHA-256 verification, exclusive lock,
no queue purging, SCENE_HOLD on failure/interrupt after mutation, and protected service post-check.
"""
from __future__ import annotations

import datetime as dt
import json
import re
import signal
import subprocess
import sys
import time
import traceback
from pathlib import Path
from typing import Any

import p0v_harness as h

FAULT_SCRIPT = Path(__file__).resolve()
EXIT_DEGRADED_HOLD = h.EXIT_HOLD_OR_FAIL

S4_INITIAL_STOCK = 1000
S4_BUCKETS = 16
S6_BATCH_ORDERS = 10_000
S6_PER_BUCKET = S6_BATCH_ORDERS // h.BUCKETS  # 625
S6_REPLAY_ROWS = 100
S6C_OUTAGE_ROWS = 200
S6C_STOP_HOLD_SECONDS = 8.0


def verify_fault_harness_hash() -> dict[str, str]:
    """Require an independently verified SHA-256 for this fault harness file."""
    expected = h.env_required("P0V_EXPECTED_FAULT_HARNESS_SHA256").strip().lower()
    if len(expected) != 64 or any(c not in "0123456789abcdef" for c in expected):
        h.refuse("P0V_EXPECTED_FAULT_HARNESS_SHA256 must be a 64-hex SHA-256 digest")
    actual = h.sha256_file(FAULT_SCRIPT)
    if actual != expected:
        h.refuse(f"p0v_fault_harness.py SHA-256 mismatch: actual={actual} expected={expected}")
    return {"fault_harness_sha256": actual, "expected_fault_harness_sha256": expected}


def publish_mq_messages(messages: list[dict[str, Any]]) -> None:
    """Publish synthetic JSON messages to order.direct.exchange / routing_key=order.create."""
    h.assert_world(require_app=False)
    h.mark_scene_mutated(f"publish_mq:{len(messages)}")
    payload_json = json.dumps(messages, separators=(",", ":"))
    pub_script = (
        "import base64, json, os, sys, urllib.request\n"
        "msgs = json.loads(sys.stdin.read())\n"
        "vhost = sys.argv[1]\n"
        "user = os.environ['P0V_RABBIT_USER']\n"
        "pwd = os.environ['P0V_RABBIT_PASSWORD']\n"
        "auth = base64.b64encode(f'{user}:{pwd}'.encode()).decode()\n"
        "url = f'http://rabbitmq:15672/api/exchanges/{vhost}/order.direct.exchange/publish'\n"
        "for m in msgs:\n"
        "    body = json.dumps({\n"
        "        'properties': {'delivery_mode': 2, 'content_type': 'application/json'},\n"
        "        'routing_key': 'order.create',\n"
        "        'payload': json.dumps(m, separators=(',', ':')),\n"
        "        'payload_encoding': 'string',\n"
        "    }).encode()\n"
        "    req = urllib.request.Request(url, data=body, headers={'Authorization': f'Basic {auth}', 'Content-Type': 'application/json'})\n"
        "    with urllib.request.urlopen(req, timeout=10) as resp:\n"
        "        res = json.loads(resp.read().decode())\n"
        "        if not res.get('routed'):\n"
        "            raise RuntimeError(f'unrouted message: {res}')\n"
    )
    proc = subprocess.run(
        [
            "docker", "exec", "-i",
            "-e", f"P0V_RABBIT_USER={h.env_required('P0V_RABBIT_USER')}",
            "-e", f"P0V_RABBIT_PASSWORD={h.env_required('P0V_RABBIT_PASSWORD')}",
            "ve-p0v2-probe",
            "python", "-c", pub_script, h.VHOST,
        ],
        input=payload_json,
        text=True,
        capture_output=True,
        timeout=120,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"publish_mq_messages failed: {proc.stderr.strip()}")


def reset_synthetic_voucher(
    stock: int,
    buckets: int = h.BUCKETS,
    *,
    expire_seconds: int = 86400,
    redis_stock: int | None = None,
) -> None:
    """Reuse the reviewed P0 reset, including all-queue/outbox guards; no FLUSHDB."""
    if buckets != h.BUCKETS:
        h.refuse("fault scenarios require the fixed P0 bucket count")
    h.reset_state(stock, h.bucket_plan("unique", stock), expire_seconds=expire_seconds, redis_stock=redis_stock)


def queue_snapshot() -> dict[str, dict[str, Any]]:
    snap = h.all_queues_state()
    for name, state in snap.items():
        if state.get("error") or state.get("fields_complete") is not True or state.get("durable") is not True:
            h.hold_scene("fault queue observation incomplete", {"queue": name, "state": state})
    return snap


def wait_queues_drained(timeout_sec: int = 120) -> dict[str, dict[str, Any]]:
    _, _, capped = h.drain(cap=timeout_sec)
    if capped:
        h.hold_scene("fault queues did not reach stable drain", {"queues": queue_snapshot()})
    snap = queue_snapshot()
    ok, issues = h.queues_empty_check(snap)
    if not ok:
        h.hold_scene("fault queue state changed after drain", {"issues": issues, "queues": snap})
    return snap


def fetch_order_ids() -> set[int]:
    out = h.sql("SELECT id FROM tb_voucher_order WHERE voucher_id = 1")
    return {int(x.strip()) for x in out.splitlines() if x.strip()}


def fetch_order_user_ids() -> set[int]:
    out = h.sql("SELECT user_id FROM tb_voucher_order WHERE voucher_id = 1")
    return {int(x.strip()) for x in out.splitlines() if x.strip()}


def fetch_redis_set_ints(key: str) -> set[int]:
    out = h.redis("SMEMBERS", key)
    return {int(x.strip()) for x in out.splitlines() if x.strip()}


def read_app_logs_since(since_iso: str, until_iso: str | None = None) -> tuple[bool, str]:
    cmd = ["docker", "logs", "--since", since_iso]
    if until_iso:
        cmd.extend(["--until", until_iso])
    cmd.append("ve-p0v2-app")
    proc = h.run(cmd, check=False, timeout=30)
    return proc.returncode == 0, (proc.stdout or "") + "\n" + (proc.stderr or "")


def check_comp_keys(expected_present: list[int], expected_absent: list[int]) -> dict[str, Any]:
    missing_comp: list[int] = []
    bad_ttl: list[int] = []
    unexpected_comp: list[int] = []
    for oid in expected_present:
        val = h.redis("GET", f"seckill:comp:{oid}")
        ttl = int(h.redis("TTL", f"seckill:comp:{oid}") or "-2")
        if val != "1":
            missing_comp.append(oid)
        elif ttl <= 0:
            bad_ttl.append(oid)
    for oid in expected_absent:
        val = h.redis("GET", f"seckill:comp:{oid}")
        if val:
            unexpected_comp.append(oid)
    return {
        "expected_present_count": len(expected_present),
        "missing_comp_ids": missing_comp,
        "bad_ttl_ids": bad_ttl,
        "expected_absent_count": len(expected_absent),
        "unexpected_comp_ids": unexpected_comp,
        "ok": not missing_comp and not bad_ttl and not unexpected_comp,
    }


def audit_s4_state() -> dict[str, Any]:
    expected_pairs = {(400_001 + i, 500_001 + i, (500_001 + i) % h.BUCKETS) for i in range(100)}
    rows = h.sql("SELECT id,user_id,stock_bucket_id FROM tb_voucher_order WHERE voucher_id=1")
    actual_pairs = {tuple(map(int, ln.split("\t"))) for ln in rows.splitlines() if ln.strip()}
    expected_buckets = h.bucket_plan("unique", S4_INITIAL_STOCK)
    for _, _, bucket in expected_pairs:
        expected_buckets[bucket] -= 1
    actual_buckets = h.bucket_stocks_map()
    return {
        "order_user_bucket_exact": actual_pairs == expected_pairs,
        "bucket_stock_exact": actual_buckets == dict(enumerate(expected_buckets)),
        "bucket_stocks": actual_buckets,
        "refund_set_empty": h.redis("SCARD", "seckill:refund:1") == "0",
    }


def run_s4a_intrabatch() -> tuple[int, dict[str, Any], dict | None]:
    """S4a: Intra-batch mixed conflict (100 new + 50 dup orderId + 50 dup userId new orderId)."""
    # Reusing old compensation markers would invalidate a new synthetic run.
    if not check_comp_keys([], list(range(400_001, 400_101)) + list(range(400_501, 400_551)))["ok"]:
        h.refuse("S4a synthetic compensation IDs already exist; require a fresh fault scene")
    h.stop_app()
    reset_synthetic_voucher(S4_INITIAL_STOCK, S4_BUCKETS, redis_stock=S4_INITIAL_STOCK - 150)

    new_ids = list(range(400_001, 400_101))
    dup_order_ids = new_ids[:50]
    dup_user_new_ids = list(range(400_501, 400_551))
    expected_users = set(range(500_001, 500_101))

    msgs: list[dict[str, Any]] = []
    for i in range(100):
        uid = 500_001 + i
        msgs.append({"orderId": new_ids[i], "userId": uid, "voucherId": 1, "bucketNo": i % S4_BUCKETS})
        if i < 50:
            msgs.append({"orderId": dup_order_ids[i], "userId": uid, "voucherId": 1, "bucketNo": i % S4_BUCKETS})
            msgs.append({"orderId": dup_user_new_ids[i], "userId": uid, "voucherId": 1, "bucketNo": i % S4_BUCKETS})

    h.redis("SADD", "seckill:order:1", *[str(u) for u in sorted(expected_users)])
    publish_mq_messages(msgs)
    pre_snap = queue_snapshot()
    oc = pre_snap["order.create.queue"]
    if oc["ready"] != 200 or oc["consumers"] != 0:
        return h.EXIT_INVALID, {"scenario": "s4a-intrabatch", "verdict": "INVALID", "pre_snap": pre_snap}, None

    t_start_iso = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    app_meta = h.start_app("p0")
    post_snap = wait_queues_drained(120)

    log_ok, app_logs = read_app_logs_since(t_start_iso)
    intra_dup_ids = {int(x) for x in re.findall(r"批内检测到重复消息 orderId=(\d+)", app_logs)}
    comp_log_ids = [int(x) for x in re.findall(r"用户重复下单，已回滚DB并原子补偿Redis库存，orderId=(\d+)", app_logs)]
    intra_dup_id_hits = len(intra_dup_ids & set(dup_order_ids))
    comp_log_hits = len(comp_log_ids)
    state_audit = audit_s4_state()

    db_ids = fetch_order_ids()
    buckets_after = h.bucket_stocks_map()
    neg_buckets = sum(1 for v in buckets_after.values() if v < 0)
    db_stock = sum(buckets_after.values())
    redis_stock = int(h.redis("GET", "seckill:stock:1") or "-1")
    redis_users = fetch_redis_set_ints("seckill:order:1")
    outbox_cnt = h.sql_int("SELECT COUNT(*) FROM tb_local_message WHERE biz_type = 'REDIS_REFUND'")
    consume_log_cnt = h.sql_int("SELECT COUNT(*) FROM tb_mq_consume_log")
    dlq_cnt = post_snap["order.dlq.queue"]["ready"] + post_snap["order.timeout.dlq"]["ready"]
    comp_audit = check_comp_keys(expected_present=dup_user_new_ids, expected_absent=dup_order_ids)

    ok = (
        log_ok
        and intra_dup_id_hits > 0
        and comp_log_hits == len(dup_user_new_ids)
        and set(comp_log_ids) == set(dup_user_new_ids)
        and intra_dup_ids <= set(dup_order_ids)
        and state_audit["order_user_bucket_exact"]
        and state_audit["bucket_stock_exact"]
        and state_audit["refund_set_empty"]
        and db_ids == set(new_ids)
        and len(db_ids.intersection(set(dup_user_new_ids))) == 0
        and neg_buckets == 0
        and db_stock == S4_INITIAL_STOCK - 100
        and redis_stock == S4_INITIAL_STOCK - 100
        and redis_users == expected_users
        and comp_audit["ok"]
        and outbox_cnt == 0
        and consume_log_cnt == 0
        and dlq_cnt == 0
    )
    report = {
        "scenario": "s4a-intrabatch",
        "verdict": "PASS" if ok else "FAIL",
        "app": app_meta,
        "pre_snap": pre_snap,
        "post_snap": post_snap,
        "app_log_read_ok": log_ok,
        "intra_batch_dup_id_log_hits": intra_dup_id_hits,
        "intra_batch_observed_order_ids": sorted(intra_dup_ids),
        "evidence_scope": "mixed workload; observed intra-batch orderId dedup, not proof that all userId conflicts occurred in a single batch",
        "state_audit": state_audit,
        "comp_log_hits": comp_log_hits,
        "db_order_count": len(db_ids),
        "db_exact_match": db_ids == set(new_ids),
        "neg_buckets": neg_buckets,
        "db_stock": db_stock,
        "redis_stock": redis_stock,
        "redis_users_exact_match": redis_users == expected_users,
        "comp_audit": comp_audit,
        "outbox_redis_refund_count": outbox_cnt,
        "mq_consume_log_count": consume_log_cnt,
        "dlq_count": dlq_cnt,
    }
    return (h.EXIT_PASS if ok else h.EXIT_HOLD_OR_FAIL), report, app_meta


def run_s4b_crossbatch() -> tuple[int, dict[str, Any], dict | None]:
    """S4b: Cross-batch mixed conflict (50 redelivered orderId + 50 dup userId new orderId)."""
    new_ids = list(range(400_001, 400_101))
    expected_users = set(range(500_001, 500_101))
    db_ids_before = fetch_order_ids()
    buckets_before = h.bucket_stocks_map()
    db_stock_before = sum(buckets_before.values())
    redis_stock_before = int(h.redis("GET", "seckill:stock:1") or "-1")
    redis_users_before = fetch_redis_set_ints("seckill:order:1")
    state_before = audit_s4_state()
    prior_comp = check_comp_keys(list(range(400_501, 400_551)), list(range(400_001, 400_101)) + list(range(400_601, 400_651)))
    if (
        db_ids_before != set(new_ids)
        or db_stock_before != S4_INITIAL_STOCK - 100
        or redis_stock_before != S4_INITIAL_STOCK - 100
        or redis_users_before != expected_users
        or not state_before["order_user_bucket_exact"]
        or not state_before["bucket_stock_exact"]
        or not state_before["refund_set_empty"]
        or not prior_comp["ok"]
    ):
        h.refuse(
            f"S4b requires clean S4a post-state (100 orders, stock=900, 100 redis users); "
            f"got orders={len(db_ids_before)} db_stock={db_stock_before} redis_stock={redis_stock_before}"
        )

    redeliver_ids = new_ids[50:100]
    cross_dup_user_ids = list(range(400_601, 400_651))
    msgs: list[dict[str, Any]] = []
    for i in range(50):
        uid = 500_051 + i
        msgs.append({"orderId": redeliver_ids[i], "userId": uid, "voucherId": 1, "bucketNo": (50 + i) % S4_BUCKETS})
        msgs.append({"orderId": cross_dup_user_ids[i], "userId": uid, "voucherId": 1, "bucketNo": (50 + i) % S4_BUCKETS})

    t_start_iso = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    h.mark_scene_mutated("s4b_redis_predecr:50")
    h.redis("DECRBY", "seckill:stock:1", "50")
    publish_mq_messages(msgs)
    post_snap = wait_queues_drained(120)

    log_ok, app_logs = read_app_logs_since(t_start_iso)
    cross_dup_ids = {int(x) for x in re.findall(r"检测到重复消费消息，直接幂等跳过，orderId=(\d+)", app_logs)}
    comp_log_ids = [int(x) for x in re.findall(r"用户重复下单，已回滚DB并原子补偿Redis库存，orderId=(\d+)", app_logs)]
    cross_dup_id_hits = len(cross_dup_ids & set(redeliver_ids))
    comp_log_hits = len(comp_log_ids)
    state_after = audit_s4_state()

    db_ids_after = fetch_order_ids()
    buckets_after = h.bucket_stocks_map()
    db_stock = sum(buckets_after.values())
    redis_stock = int(h.redis("GET", "seckill:stock:1") or "-1")
    redis_users_after = fetch_redis_set_ints("seckill:order:1")
    outbox_cnt = h.sql_int("SELECT COUNT(*) FROM tb_local_message WHERE biz_type = 'REDIS_REFUND'")
    consume_log_cnt = h.sql_int("SELECT COUNT(*) FROM tb_mq_consume_log")
    dlq_cnt = post_snap["order.dlq.queue"]["ready"] + post_snap["order.timeout.dlq"]["ready"]
    comp_audit = check_comp_keys(expected_present=cross_dup_user_ids, expected_absent=redeliver_ids)

    ok = (
        log_ok
        and cross_dup_id_hits > 0
        and set(redeliver_ids) <= cross_dup_ids
        and comp_log_hits == len(cross_dup_user_ids)
        and set(comp_log_ids) == set(cross_dup_user_ids)
        and state_after["order_user_bucket_exact"]
        and state_after["bucket_stock_exact"]
        and state_after["refund_set_empty"]
        and db_ids_after == set(new_ids)
        and len(db_ids_after.intersection(set(cross_dup_user_ids))) == 0
        and buckets_after == buckets_before
        and db_stock == S4_INITIAL_STOCK - 100
        and redis_stock == S4_INITIAL_STOCK - 100
        and redis_users_after == expected_users
        and comp_audit["ok"]
        and outbox_cnt == 0
        and consume_log_cnt == 0
        and dlq_cnt == 0
    )
    report = {
        "scenario": "s4b-crossbatch",
        "verdict": "PASS" if ok else "FAIL",
        "post_snap": post_snap,
        "app_log_read_ok": log_ok,
        "cross_batch_dup_id_log_hits": cross_dup_id_hits,
        "state_before": state_before,
        "state_after": state_after,
        "comp_log_hits": comp_log_hits,
        "db_order_count": len(db_ids_after),
        "db_exact_match": db_ids_after == set(new_ids),
        "buckets_unchanged": buckets_after == buckets_before,
        "db_stock": db_stock,
        "redis_stock": redis_stock,
        "redis_users_exact_match": redis_users_after == expected_users,
        "comp_audit": comp_audit,
        "outbox_redis_refund_count": outbox_cnt,
        "mq_consume_log_count": consume_log_cnt,
        "dlq_count": dlq_cnt,
    }
    return (h.EXIT_PASS if ok else h.EXIT_HOLD_OR_FAIL), report, None


def run_s5_restart() -> tuple[int, dict[str, Any], dict | None]:
    """S5: Mid-consumption ve-p0v2-app restart, unacked redelivery & per-order set-diff audit."""
    h.stop_app()
    reset_synthetic_voucher(h.STOCK, h.BUCKETS)
    h.sql("TRUNCATE TABLE p0v_http_ok; TRUNCATE TABLE p0v_uncertain_user;", mutate=True)
    app_meta = h.start_app("p0")
    pre_snap = queue_snapshot()

    batch_ledgers = Path(h.BATCH["ledgers"])
    ok_ledger = batch_ledgers / "s5_http_ok.csv"
    unc_ledger = batch_ledgers / "s5_uncertain.csv"

    if h.docker_inspect("ve-p0v2-probe")["Id"] != h.BOUND["ve-p0v2-probe"]:
        h.refuse("ve-p0v2-probe container ID drifted before S5 load start")
    h.mark_scene_mutated("s5_load_start")
    load_proc = subprocess.Popen(
        [
            "docker", "exec",
            "-e", "TARGET_HOST=ve-p0v2-app",
            "-e", "TARGET_PORT=8081",
            "ve-p0v2-probe",
            "python", "/work/load_ids.py",
            "16", "15", "--duration", "--users=unique", "--proc-id=0",
            "--ids-out", f"/work/{ok_ledger.relative_to(h.RUN).as_posix()}",
            "--uncertain-out", f"/work/{unc_ledger.relative_to(h.RUN).as_posix()}",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    window_hit = None
    deadline = time.monotonic() + 12.0
    while time.monotonic() < deadline:
        if load_proc.poll() is not None:
            break
        orders_now = h.sql_int("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id = 1")
        snap_now = queue_snapshot()
        oc = snap_now["order.create.queue"]
        if orders_now > 0 and (oc["ready"] + oc["unacked"]) > 0:
            window_hit = {"orders_now": orders_now, "queue_snap": oc, "ts": dt.datetime.now(dt.timezone.utc).isoformat()}
            break
        time.sleep(0.15)

    if window_hit is None:
        load_proc.wait(timeout=30)
        return h.EXIT_INVALID, {"scenario": "s5-restart", "verdict": "INVALID", "reason": "no_inflight_window"}, app_meta

    h.assert_world(require_app=True)
    app_cid = h.BOUND["ve-p0v2-app"]
    app_before_info = h.docker_inspect("ve-p0v2-app")
    h.mark_scene_mutated(f"s5_normal_stop:{app_cid[:12]}")
    h.run(["docker", "stop", app_cid], timeout=60)
    app_stopped = h.docker_inspect("ve-p0v2-app")
    if not app_stopped or app_stopped["Id"] != app_cid or app_stopped["State"]["Status"] != "exited":
        h.hold_scene("S5 normal stop not established", {"app_id": app_cid})
    load_stdout, load_stderr = load_proc.communicate(timeout=30)
    if load_proc.returncode != 0 or not ok_ledger.is_file() or not unc_ledger.is_file():
        h.hold_scene("S5 client or ledger incomplete", {"load_rc": load_proc.returncode, "stderr": load_stderr[-2000:]})
    load_report = json.loads([line for line in load_stdout.splitlines() if line.startswith("{")][-1])

    post_stop_snap = queue_snapshot()
    post_stop_pending = (
        post_stop_snap["order.create.queue"]["ready"] + post_stop_snap["order.create.queue"]["unacked"]
    )
    orders_before_restart = h.sql_int("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=1")
    if h.docker_inspect("ve-p0v2-app")["Id"] != app_cid:
        h.refuse("S5 app ID drifted before restart")
    h.mark_scene_mutated(f"s5_normal_start:{app_cid[:12]}")
    h.run(["docker", "start", app_cid], timeout=60)
    ready_deadline = time.monotonic() + 120
    while not h.app_ready():
        if time.monotonic() >= ready_deadline:
            h.hold_scene("S5 application failed to become ready after restart", {"app_id": app_cid})
        time.sleep(1)
    h.assert_world(require_app=True)
    restarted = h.docker_inspect("ve-p0v2-app")
    same_app_restarted = (
        restarted["Id"] == app_cid
        and restarted["State"]["Status"] == "running"
        and restarted["State"]["StartedAt"] != app_before_info["State"]["StartedAt"]
    )
    app_after = {"container_id": app_cid, "same_app_restarted": same_app_restarted}
    post_snap = wait_queues_drained(180)

    ok_lines = [line.strip() for line in ok_ledger.read_text(encoding="utf-8").splitlines() if line.strip()]
    unc_lines = [line.strip() for line in unc_ledger.read_text(encoding="utf-8").splitlines() if line.strip()]
    if (not ok_lines or any(not line.isdigit() for line in ok_lines)
            or any(not line.split("\t", 1)[0].isdigit() for line in unc_lines)):
        h.hold_scene("S5 invalid or empty ledger", {"confirmed_rows": len(ok_lines), "uncertain_rows": len(unc_lines)})
    ok_ids = {int(line) for line in ok_lines}
    uncertain_users = {int(line.split("\t", 1)[0]) for line in unc_lines}
    if (len(ok_ids) != len(ok_lines) or len(uncertain_users) != len(unc_lines)
            or load_report.get("confirmed_ids") != len(ok_lines)
            or load_report.get("cats", {}).get("success") != len(ok_lines)
            or load_report.get("uncertain") != len(unc_lines)):
        h.hold_scene("S5 client summary and ledger disagree", {"confirmed_rows": len(ok_lines), "uncertain_rows": len(unc_lines)})

    db_ids = fetch_order_ids()
    db_users = fetch_order_user_ids()
    redis_users = fetch_redis_set_ints("seckill:order:1")
    db_stock = h.sql_int("SELECT SUM(stock) FROM tb_voucher_stock_bucket WHERE voucher_id = 1")
    neg_buckets = h.sql_int("SELECT COUNT(*) FROM tb_voucher_stock_bucket WHERE voucher_id = 1 AND stock < 0")
    dup_pairs = h.sql_int(
        "SELECT COUNT(*) FROM (SELECT user_id, voucher_id FROM tb_voucher_order "
        "WHERE voucher_id = 1 GROUP BY user_id, voucher_id HAVING COUNT(*) > 1) t"
    )
    redis_stock = int(h.redis("GET", "seckill:stock:1") or "-1")

    missing_confirmed = sorted(ok_ids - db_ids)
    extra_orders = db_ids - ok_ids
    db_pairs = {tuple(map(int, line.split("\t"))) for line in h.sql(
        "SELECT id,user_id FROM tb_voucher_order WHERE voucher_id=1"
    ).splitlines() if line.strip()}
    unexplained_extra_orders = sorted(oid for oid, uid in db_pairs if oid in extra_orders and uid not in uncertain_users)
    redis_only_users = sorted(redis_users - db_users)
    unexplained_redis_only = sorted(set(redis_only_users) - uncertain_users)
    db_only_users = sorted(db_users - redis_users)
    redis_db_gap = (h.STOCK - redis_stock) - len(db_ids)

    pre_redel = pre_snap["order.create.queue"]["redeliver"]
    post_redel = post_snap["order.create.queue"]["redeliver"]
    redeliver_delta = (post_redel - pre_redel) if (pre_redel is not None and post_redel is not None) else None
    dlq_cnt = post_snap["order.dlq.queue"]["ready"] + post_snap["order.timeout.dlq"]["ready"]

    recovery_evidence_ok = (
        same_app_restarted
        and post_stop_snap["order.create.queue"]["consumers"] == 0
        and post_stop_pending > 0
        and len(db_ids) > orders_before_restart
    )
    # A normal graceful stop may drain all unacked messages. Do not infer redelivery
    # from recovery alone, or treat an absent starting counter as zero.
    redelivery_proven = isinstance(redeliver_delta, int) and redeliver_delta > 0

    confirmed_order_integrity = (
        len(missing_confirmed) == 0
        and not unexplained_extra_orders
        and dup_pairs == 0
        and neg_buckets == 0
        and db_stock == h.STOCK - len(db_ids)
        and len(unexplained_redis_only) == 0
        and len(db_only_users) == 0
        and post_snap["order.create.queue"]["consumers"] == 4
        and dlq_cnt == 0
    )
    stock_full_parity = (
        confirmed_order_integrity
        and redis_db_gap == 0
        and len(redis_only_users) == 0
        and redis_stock == h.STOCK - len(redis_users)
    )

    if not recovery_evidence_ok:
        verdict = "INVALID"
        rc = h.EXIT_INVALID
    elif stock_full_parity:
        verdict = "PASS"
        rc = h.EXIT_PASS
    elif confirmed_order_integrity and redis_db_gap > 0:
        verdict = "DEGRADED_UNDERSELL"
        rc = EXIT_DEGRADED_HOLD
    else:
        verdict = "FAIL"
        rc = h.EXIT_HOLD_OR_FAIL

    report = {
        "scenario": "s5-restart",
        "verdict": verdict,
        "recovery_evidence_ok": recovery_evidence_ok,
        "evidence_scope": "normal_restart_backlog_recovery",
        "redelivery_proven": redelivery_proven,
        "orders_before_restart": orders_before_restart,
        "confirmed_order_integrity": confirmed_order_integrity,
        "stock_full_parity": stock_full_parity,
        "window_hit": window_hit,
        "post_stop_queue_snap": post_stop_snap["order.create.queue"],
        "post_stop_pending": post_stop_pending,
        "app_before": app_meta,
        "app_after": app_after,
        "redeliver_delta": redeliver_delta,
        "db_orders": len(db_ids),
        "ok_ledger_count": len(ok_ids),
        "uncertain_user_count": len(uncertain_users),
        "missing_confirmed_count": len(missing_confirmed),
        "unexplained_extra_order_count": len(unexplained_extra_orders),
        "unexplained_extra_order_ids": unexplained_extra_orders,
        "dup_pairs": dup_pairs,
        "neg_buckets": neg_buckets,
        "db_stock": db_stock,
        "redis_stock": redis_stock,
        "redis_db_gap": redis_db_gap,
        "redis_only_user_count": len(redis_only_users),
        "unexplained_redis_only_count": len(unexplained_redis_only),
        "db_only_user_count": len(db_only_users),
        "dlq_count": dlq_cnt,
        "load_rc": load_proc.returncode,
    }
    return rc, report, app_after


def run_s6a_timeout_batch() -> tuple[int, dict[str, Any], dict | None]:
    """S6a: 10,000-order batch timeout refund (records t_before_start and t_app_ready separately)."""
    h.stop_app()
    reset_synthetic_voucher(0, h.BUCKETS, expire_seconds=60)

    seed_ids = list(range(600_001, 600_001 + S6_BATCH_ORDERS))
    chunk = 1000
    for start in range(0, S6_BATCH_ORDERS, chunk):
        vals = []
        for idx in range(start, start + chunk):
            oid = seed_ids[idx]
            uid = 700_001 + idx
            bno = idx % h.BUCKETS
            vals.append(
                f"({oid}, {uid}, 1, 0, {bno}, DATE_SUB(NOW(), INTERVAL 1200 SECOND))"
            )
        h.sql(
            "INSERT INTO tb_voucher_order (id, user_id, voucher_id, status, stock_bucket_id, create_time) VALUES "
            + ", ".join(vals),
            mutate=True,
        )
        users_chunk = [str(700_001 + idx) for idx in range(start, start + chunk)]
        h.redis("SADD", "seckill:order:1", *users_chunk)

    t_before_start = time.monotonic()
    app_meta = h.start_app("p0")
    t_app_ready = time.monotonic()

    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        sent_cnt = h.sql_int("SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=1")
        pend_cnt = h.sql_int("SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=0")
        timed_out = h.sql_int("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=1 AND status=3")
        if timed_out == S6_BATCH_ORDERS and sent_cnt == S6_BATCH_ORDERS and pend_cnt == 0:
            break
        time.sleep(0.5)
    t_done = time.monotonic()
    final_queues = wait_queues_drained(30)

    timed_out_ids = {
        int(x.strip())
        for x in h.sql("SELECT id FROM tb_voucher_order WHERE voucher_id=1 AND status=3").splitlines()
        if x.strip()
    }
    bucket_after = h.bucket_stocks_map()
    bad_buckets = sum(bucket_after.get(i) != S6_PER_BUCKET for i in range(h.BUCKETS))
    exact_buckets = set(bucket_after) == set(range(h.BUCKETS))
    refund_ids = fetch_redis_set_ints("seckill:refund:1")
    sent_biz_ids = {
        int(x) for x in h.sql("SELECT biz_id FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=1").splitlines()
        if x.strip()
    }
    redis_stock = int(h.redis("GET", "seckill:stock:1") or "-1")
    order_scard = int(h.redis("SCARD", "seckill:order:1") or "-1")
    refund_scard = int(h.redis("SCARD", "seckill:refund:1") or "-1")
    sent_cnt = h.sql_int("SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=1")
    pend_cnt = h.sql_int("SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=0")

    ok = (
        timed_out_ids == set(seed_ids)
        and bad_buckets == 0
        and exact_buckets
        and refund_ids == set(seed_ids)
        and sent_biz_ids == set(seed_ids)
        and redis_stock == S6_BATCH_ORDERS
        and order_scard == 0
        and refund_scard == S6_BATCH_ORDERS
        and sent_cnt == S6_BATCH_ORDERS
        and pend_cnt == 0
    )
    report = {
        "scenario": "s6a-timeout-batch",
        "verdict": "PASS" if ok else "FAIL",
        "app": app_meta,
        "final_queues": final_queues,
        "elapsed_from_before_start_sec": round(t_done - t_before_start, 3),
        "elapsed_from_app_ready_sec": round(t_done - t_app_ready, 3),
        "timed_out_exact_match": timed_out_ids == set(seed_ids),
        "bad_buckets": bad_buckets,
        "exact_buckets": exact_buckets,
        "refund_ids_exact": refund_ids == set(seed_ids),
        "outbox_biz_ids_exact": sent_biz_ids == set(seed_ids),
        "redis_stock": redis_stock,
        "order_scard": order_scard,
        "refund_scard": refund_scard,
        "outbox_sent": sent_cnt,
        "outbox_pending": pend_cnt,
    }
    return (h.EXIT_PASS if ok else h.EXIT_HOLD_OR_FAIL), report, app_meta


def run_s6b_refund_replay() -> tuple[int, dict[str, Any], dict | None]:
    """S6b: Flip 100 designated S6a status=1 REDIS_REFUND rows back to status=0 and verify idempotent replay."""
    expected_s6a_ids = set(range(600_001, 600_001 + S6_BATCH_ORDERS))
    designated_biz_ids = list(range(600_001, 600_001 + S6_REPLAY_ROWS))
    expected_buckets = dict.fromkeys(range(h.BUCKETS), S6_PER_BUCKET)
    before_sent_ids = {int(x) for x in h.sql("SELECT biz_id FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=1").splitlines() if x.strip()}
    before_expired_ids = {int(x) for x in h.sql("SELECT id FROM tb_voucher_order WHERE voucher_id=1 AND status=3").splitlines() if x.strip()}
    if (before_sent_ids != expected_s6a_ids or before_expired_ids != expected_s6a_ids
            or fetch_order_ids() != expected_s6a_ids
            or h.bucket_stocks_map() != expected_buckets
            or fetch_redis_set_ints("seckill:refund:1") != expected_s6a_ids
            or h.redis("GET", "seckill:stock:1") != str(S6_BATCH_ORDERS)
            or h.redis("SCARD", "seckill:order:1") != "0"):
        h.refuse("S6b requires intact S6a post-state")
    biz_in_clause = ", ".join(f"'{bid}'" for bid in designated_biz_ids)
    rows_raw = h.sql(
        f"SELECT id, biz_id FROM tb_local_message "
        f"WHERE biz_type='REDIS_REFUND' AND status=1 AND biz_id IN ({biz_in_clause}) "
        f"ORDER BY id ASC"
    )
    replay_pairs = [
        (int(parts[0]), int(parts[1]))
        for ln in rows_raw.splitlines()
        if ln.strip() and len(parts := ln.strip().split("\t")) >= 2
    ]
    replay_ids = [p[0] for p in replay_pairs]
    replay_biz_ids = [p[1] for p in replay_pairs]
    if set(replay_biz_ids) != set(designated_biz_ids) or len(replay_ids) != S6_REPLAY_ROWS:
        h.refuse(
            f"S6b requires exact designated S6a biz_ids 600001..{600000 + S6_REPLAY_ROWS} in status=1; "
            f"found {len(replay_ids)} matching rows"
        )

    id_list = ", ".join(str(i) for i in replay_ids)
    h.mark_scene_mutated(f"s6b_replay_flip:{len(replay_ids)}")
    h.sql(
        f"UPDATE tb_local_message SET status=0, next_retry_time=NOW() WHERE id IN ({id_list})",
        mutate=True,
    )

    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        rem = h.sql_int(f"SELECT COUNT(*) FROM tb_local_message WHERE id IN ({id_list}) AND status != 1")
        if rem == 0:
            break
        time.sleep(0.5)

    final_queues = wait_queues_drained(30)
    rem_after = S6_REPLAY_ROWS - h.sql_int(f"SELECT COUNT(*) FROM tb_local_message WHERE id IN ({id_list}) AND status=1")
    after_sent_ids = {int(x) for x in h.sql("SELECT biz_id FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=1").splitlines() if x.strip()}
    after_expired_ids = {int(x) for x in h.sql("SELECT id FROM tb_voucher_order WHERE voucher_id=1 AND status=3").splitlines() if x.strip()}
    redis_stock = int(h.redis("GET", "seckill:stock:1") or "-1")
    order_scard = int(h.redis("SCARD", "seckill:order:1") or "-1")
    refund_ids_after = fetch_redis_set_ints("seckill:refund:1")
    bucket_after = h.bucket_stocks_map()
    bad_buckets = sum(bucket_after.get(i) != S6_PER_BUCKET for i in range(h.BUCKETS))

    ok = (
        rem_after == 0
        and redis_stock == S6_BATCH_ORDERS
        and order_scard == 0
        and refund_ids_after == expected_s6a_ids
        and after_sent_ids == expected_s6a_ids
        and after_expired_ids == expected_s6a_ids
        and fetch_order_ids() == expected_s6a_ids
        and bucket_after == expected_buckets
        and bad_buckets == 0
    )
    report = {
        "scenario": "s6b-refund-replay",
        "verdict": "PASS" if ok else "FAIL",
        "designated_biz_id_range": [designated_biz_ids[0], designated_biz_ids[-1]],
        "replayed_pairs": replay_pairs,
        "final_queues": final_queues,
        "outbox_ids_exact": after_sent_ids == expected_s6a_ids,
        "expired_ids_exact": after_expired_ids == expected_s6a_ids,
        "replayed_row_count": len(replay_ids),
        "remaining_non_sent": rem_after,
        "redis_stock": redis_stock,
        "order_scard": order_scard,
        "refund_ids_exact_match": refund_ids_after == expected_s6a_ids,
        "bad_buckets": bad_buckets,
    }
    return (h.EXIT_PASS if ok else h.EXIT_HOLD_OR_FAIL), report, None


def verify_dedicated_redis_identity(require_running: bool = True) -> dict[str, Any]:
    """Re-verify ve-p0v2-redis container ID, label, image, network, volumes & running state."""
    info = h.docker_inspect("ve-p0v2-redis")
    if info is None:
        h.refuse("ve-p0v2-redis not found")
    if info["Id"] != h.BOUND["ve-p0v2-redis"]:
        h.refuse(f"ve-p0v2-redis ID drifted: {info['Id']} != {h.BOUND['ve-p0v2-redis']}")
    if (info["Config"].get("Labels") or {}).get("p0v.run") != h.RUN_ID:
        h.refuse("ve-p0v2-redis label mismatch")
    h.verify_container_image("ve-p0v2-redis", info)
    h.verify_container_network_and_mounts("ve-p0v2-redis", info)
    state = info.get("State") or {}
    status = str(state.get("Status", ""))
    if require_running and status != "running":
        h.refuse(f"ve-p0v2-redis expected running, got status={status!r}")
    return {
        "id": info["Id"],
        "status": status,
        "started_at": str(state.get("StartedAt", "")),
        "finished_at": str(state.get("FinishedAt", "")),
    }


def run_s6c_redis_outage() -> tuple[int, dict[str, Any], dict | None]:
    """S6c: Temporary dedicated Redis container stop/start & RedisRefundRelayTask recovery."""
    h.stop_app()
    reset_synthetic_voucher(S6_BATCH_ORDERS, h.BUCKETS, redis_stock=S6_BATCH_ORDERS - S6C_OUTAGE_ROWS)
    expected_outage_ids = set(range(800_001, 800_001 + S6C_OUTAGE_ROWS))
    users = [str(900_001 + i) for i in range(S6C_OUTAGE_ROWS)]
    h.redis("SADD", "seckill:order:1", *users)

    # Start P0 while Redis is healthy so S6c tests live runtime outage recovery rather than cold-start failure
    app_meta = h.start_app("p0")

    redis_before = verify_dedicated_redis_identity(require_running=True)
    redis_cid = redis_before["id"]
    h.mark_scene_mutated(f"s6c_stop_redis:{redis_cid[:12]}")
    try:
        h.run(["docker", "stop", redis_cid], check=True, timeout=60)
        redis_stopped = verify_dedicated_redis_identity(require_running=False)
        if redis_stopped["status"] == "running":
            h.refuse("ve-p0v2-redis remained running after docker stop")

        t_stop_iso = dt.datetime.now(dt.timezone.utc).isoformat()
        vals = []
        for i in range(S6C_OUTAGE_ROWS):
            oid = 800_001 + i
            uid = 900_001 + i
            payload = json.dumps({"voucherId": 1, "userId": uid, "orderId": oid}, separators=(",", ":"))
            payload_sql = payload.replace("'", "''")
            vals.append(f"({oid}, 'REDIS_REFUND', '{oid}', '', '', '{payload_sql}', 0, 0, NOW(), NOW(), NOW())")
        h.sql(
            "INSERT INTO tb_local_message (id, biz_type, biz_id, exchange, routing_key, payload, status, retry_count, next_retry_time, create_time, update_time) VALUES "
            + ", ".join(vals),
            mutate=True,
        )

        time.sleep(S6C_STOP_HOLD_SECONDS)
        pending_during_outage = h.sql_int(
            "SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=0"
        )
        t_start_iso = dt.datetime.now(dt.timezone.utc).isoformat()
        log_ok, outage_logs = read_app_logs_since(t_stop_iso, until_iso=t_start_iso)
        error_marker = "[ALERT][REDIS_REFUND_RELAY_ERROR]"
        matched_markers = [error_marker] if error_marker in outage_logs else []

    finally:
        # Recover only the originally verified dedicated Redis, even on failure.
        # Never clear HOLD or continue another scenario from here.
        current = verify_dedicated_redis_identity(require_running=False)
        if current["id"] != redis_cid:
            h.refuse("S6c recovery target identity drift")
        if current["status"] != "running":
            h.mark_scene_mutated(f"s6c_start_redis:{redis_cid[:12]}")
            h.run(["docker", "start", redis_cid], check=True, timeout=60)
    redis_after = verify_dedicated_redis_identity(require_running=True)
    same_redis_restarted = (
        redis_after["id"] == redis_cid
        and redis_after["status"] == "running"
        and redis_after["started_at"] != redis_before["started_at"]
    )
    ping_deadline = time.monotonic() + 30
    redis_ping_after = h.redis("PING")
    while redis_ping_after != "PONG" and time.monotonic() < ping_deadline:
        time.sleep(0.5)
        redis_ping_after = h.redis("PING")

    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        sent_cnt = h.sql_int("SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=1")
        pend_cnt = h.sql_int("SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=0")
        if sent_cnt == S6C_OUTAGE_ROWS and pend_cnt == 0:
            break
        time.sleep(0.5)

    sent_biz_ids = {
        int(x) for x in h.sql("SELECT biz_id FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=1").splitlines()
        if x.strip()
    }
    pend_after = h.sql_int("SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND status=0")
    redis_stock = int(h.redis("GET", "seckill:stock:1") or "-1")
    order_scard = int(h.redis("SCARD", "seckill:order:1") or "-1")
    refund_ids_after = fetch_redis_set_ints("seckill:refund:1")
    final_queues = wait_queues_drained(30)
    buckets_unchanged = h.bucket_stocks_map() == dict(enumerate(h.bucket_plan("unique", S6_BATCH_ORDERS)))
    h.assert_world(require_app=True)

    ok = (
        log_ok
        and buckets_unchanged
        and same_redis_restarted
        and redis_ping_after == "PONG"
        and pending_during_outage == S6C_OUTAGE_ROWS
        and len(matched_markers) > 0
        and sent_biz_ids == expected_outage_ids
        and pend_after == 0
        and redis_stock == S6_BATCH_ORDERS
        and order_scard == 0
        and refund_ids_after == expected_outage_ids
    )
    report = {
        "scenario": "s6c-redis-outage",
        "verdict": "PASS" if ok else "FAIL",
        "app": app_meta,
        "redis_before": redis_before,
        "final_queues": final_queues,
        "buckets_unchanged": buckets_unchanged,
        "redis_stopped_status": redis_stopped["status"],
        "redis_after": redis_after,
        "same_redis_restarted": same_redis_restarted,
        "redis_ping_after": redis_ping_after,
        "t_stop_iso": t_stop_iso,
        "t_start_iso": t_start_iso,
        "app_log_read_ok": log_ok,
        "pending_during_outage": pending_during_outage,
        "matched_outage_log_markers": matched_markers,
        "outbox_sent_biz_ids_exact": sent_biz_ids == expected_outage_ids,
        "outbox_pending_after": pend_after,
        "redis_stock": redis_stock,
        "order_scard": order_scard,
        "refund_ids_exact": refund_ids_after == expected_outage_ids,
    }
    return (h.EXIT_PASS if ok else h.EXIT_HOLD_OR_FAIL), report, app_meta


SCENARIOS = {
    "s4a-intrabatch": run_s4a_intrabatch,
    "s4b-crossbatch": run_s4b_crossbatch,
    "s5-restart": run_s5_restart,
    "s6a-timeout-batch": run_s6a_timeout_batch,
    "s6b-refund-replay": run_s6b_refund_replay,
    "s6c-redis-outage": run_s6c_redis_outage,
}


def main(argv: list[str]) -> int:
    if len(argv) != 2 or argv[1] not in SCENARIOS:
        sys.stderr.write(f"Usage: {argv[0]} <{'|'.join(SCENARIOS.keys())}>\n")
        return h.EXIT_INVALID

    scenario = argv[1]
    h.acquire_exclusive_run_lock(scenario)
    if h.HOLD.exists():
        h.refuse(f"SCENE_HOLD is active at {h.HOLD}; inspect and clear manually before running {scenario}")

    batch_info = h.init_batch(scenario)
    if hasattr(signal, "SIGTERM"):
        def on_sigterm(signum, _frame):
            raise h.SignalInterrupt(signum)
        signal.signal(signal.SIGTERM, on_sigterm)
    try:
        fault_hash_meta = verify_fault_harness_hash()
        preflight_meta = h.verify_preflight(require_version="p0", write_report=True)
        h.assert_all_queues_empty(context=scenario)
        rc, report, app_meta = SCENARIOS[scenario]()
        report["fault_hash"] = fault_hash_meta
        out_path = Path(batch_info["results"]) / f"{scenario}.json"
        h.write_json(out_path, report)
        print(json.dumps({"scenario": scenario, "verdict": report["verdict"], "result_file": str(out_path)}, ensure_ascii=False))
        h.summary(preflight_meta, app_meta, stop_reason=None if rc == h.EXIT_PASS else report["verdict"])
        if rc != h.EXIT_PASS:
            h.hold_scene(f"{scenario} ended with {report['verdict']}", report, exit_code=rc)
        return rc
    except BaseException as exc:
        if h.SCENE_MUTATED and not h.HOLD.exists():
            h.hold_scene(
                f"Interrupted/failed after scene mutation in {scenario}: {type(exc).__name__}: {exc}",
                {"scenario": scenario, "mutations": list(h.SCENE_MUTATIONS), "traceback": traceback.format_exc()},
                exit_code=exc.code if isinstance(exc, SystemExit) and isinstance(exc.code, int) else h.EXIT_HOLD_OR_FAIL,
            )
        if isinstance(exc, SystemExit):
            return exc.code if isinstance(exc.code, int) else h.EXIT_REFUSED
        raise


if __name__ == "__main__":
    sys.exit(main(sys.argv))
