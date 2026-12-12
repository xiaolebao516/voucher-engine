#!/usr/bin/env python3
"""Offline verification for p0-fault2-s5-backlog.patch (zero Docker, zero credentials).

MANDATORY ACTUAL-MODULE REGRESSION (no stub fallback):
- Requires S5B_REVIEW_PATCHED_DIR pointing to a directory containing the actual patched
  fault2 p0v_fault_harness.py (after p0-fault2-binding.patch + p0-fault-s4a-seed-wait.patch
  + p0-fault2-s5-backlog.patch) and p0v_harness.py.
- Optionally checks S5B_EXPECTED_FAULT_HARNESS_SHA256 (64-hex) when supplied so the tested
  patched copy is pinned to an independently computed digest.

Verifies:
1. Patch hygiene: touches only p0v_fault_harness.py, strictly additive (0 deleted lines),
   preserves existing run_s5_restart / S4 / S6 / main() HOLD guards untouched, uses normal
   container lifecycle (docker stop / docker start on ve-p0vfault2-app only; no SIGKILL /
   docker kill / FLUSHDB / queue purge), and contains no legacy-stack or secret literals.
2. Applied-module integration: imports the actual patched p0v_fault_harness.py (never a
   fallback stub), confirms SCENARIOS registers "s5b-restart-backlog" alongside existing
   scenarios, and verifies main() refuses an active SCENE_HOLD without any mutation.
3. wait_consumers_zero() bounded polling and fail-closed behavior (delayed drop to 0,
   immediate 0, negative/inconsistent/nonzero ready or unacked rejection, late-read
   rejection, no new poll after deadline).
4. run_s5b_restart_backlog() mocked end-to-end paths on the actual patched module (PASS,
   INVALID when consumers!=0, INVALID when backlog not seeded or orders_before_restart!=0,
   FAIL on post-restart order/stock mismatch).
"""
from __future__ import annotations

import contextlib
import hashlib
import importlib.util
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
PATCH_FILE = HERE / "p0-fault2-s5-backlog.patch"


def _snap(
    ready: int,
    *,
    unacked: int = 0,
    consumers: int = 0,
    messages: int | None = None,
    dlq_ready: int = 0,
) -> dict[str, dict[str, int]]:
    return {
        "order.create.queue": {
            "ready": ready,
            "unacked": unacked,
            "consumers": consumers,
            "messages": (ready + unacked) if messages is None else messages,
        },
        "order.dlq.queue": {"ready": dlq_ready, "unacked": 0, "consumers": 1, "messages": dlq_ready},
        "order.timeout.dlq": {"ready": 0, "unacked": 0, "consumers": 1, "messages": 0},
    }


def _require_patched_dir() -> Path:
    raw = os.environ.get("S5B_REVIEW_PATCHED_DIR", "").strip()
    if not raw:
        raise AssertionError(
            "S5B_REVIEW_PATCHED_DIR must be set to a directory containing the actual "
            "patched p0v_fault_harness.py and p0v_harness.py (stub fallback is disabled)"
        )
    patched_dir = Path(raw).resolve()
    for required in ("p0v_fault_harness.py", "p0v_harness.py"):
        if not (patched_dir / required).is_file():
            raise AssertionError(f"Missing {required} in S5B_REVIEW_PATCHED_DIR={patched_dir}")
    expected_sha = os.environ.get("S5B_EXPECTED_FAULT_HARNESS_SHA256", "").strip().lower()
    if expected_sha:
        actual_sha = hashlib.sha256((patched_dir / "p0v_fault_harness.py").read_bytes()).hexdigest()
        if actual_sha != expected_sha:
            raise AssertionError(
                f"p0v_fault_harness.py SHA-256 mismatch: actual={actual_sha} expected={expected_sha}"
            )
    return patched_dir


def _load_actual_s5b_module():
    patched_dir = _require_patched_dir()
    target = patched_dir / "p0v_fault_harness.py"
    sys.path.insert(0, str(patched_dir))
    saved_h = sys.modules.pop("p0v_harness", None)
    try:
        spec = importlib.util.spec_from_file_location("p0v_fault_harness_s5b_actual", target)
        mod = importlib.util.module_from_spec(spec)
        assert spec and spec.loader
        spec.loader.exec_module(mod)
        return mod
    finally:
        if sys.path and sys.path[0] == str(patched_dir):
            sys.path.pop(0)
        if saved_h is not None:
            sys.modules["p0v_harness"] = saved_h


class TestS5bRestartBacklog(unittest.TestCase):
    def test_patch_hygiene_and_strict_scope(self):
        patch_text = PATCH_FILE.read_text(encoding="utf-8")
        headers = [ln for ln in patch_text.splitlines() if ln.startswith("--- ") or ln.startswith("+++ ")]
        self.assertEqual(headers, ["--- a/p0v_fault_harness.py", "+++ b/p0v_fault_harness.py"])

        # Strictly additive: zero deleted lines inside hunks
        deleted = [
            ln for ln in patch_text.splitlines()
            if ln.startswith("-") and not ln.startswith("--- ")
        ]
        self.assertEqual(deleted, [])

        # Must bind only to ve-p0vfault2-app and preserve normal lifecycle only
        self.assertIn('"ve-p0vfault2-app"', patch_text)
        self.assertIn('["docker", "stop", app_cid]', patch_text)
        self.assertIn('["docker", "start", app_cid]', patch_text)
        self.assertIn('"s5b-restart-backlog": run_s5b_restart_backlog,', patch_text)
        self.assertIn('"evidence_scope": "normal_restart_backlog_processing"', patch_text)
        self.assertIn('"unacked_redelivery_proven": False', patch_text)

        for forbidden in (
            "docker kill",
            "SIGKILL",
            "FLUSHDB",
            "purge",
            "ve-p0v2-",
            "ve-p0vs2re-",
            "ve-p0vfault-",
            "voucher_p0v2",
            "voucher_p0vs2re",
            'voucher_p0vfault"',
            "def run_s5_restart(",
            "GRANT ",
        ):
            self.assertNotIn(forbidden, patch_text)

    def test_actual_module_registration_and_main_refuses_active_hold_without_mutation(self):
        fh = _load_actual_s5b_module()
        self.assertIn("s5b-restart-backlog", fh.SCENARIOS)
        self.assertIs(fh.SCENARIOS["s5b-restart-backlog"], fh.run_s5b_restart_backlog)
        self.assertIn("s5-restart", fh.SCENARIOS)
        self.assertIs(fh.SCENARIOS["s5-restart"], fh.run_s5_restart)

        with tempfile.TemporaryDirectory() as td:
            hold_path = Path(td) / "SCENE_HOLD"
            hold_content = '{"scenario":"s5-restart","verdict":"INVALID"}\n'
            hold_path.write_text(hold_content, encoding="utf-8")

            with contextlib.ExitStack() as stack:
                stack.enter_context(patch.object(fh.h, "HOLD", hold_path))
                stack.enter_context(patch.object(fh.h, "acquire_exclusive_run_lock"))
                run_s5b_mock = stack.enter_context(patch.object(fh, "run_s5b_restart_backlog"))
                stack.enter_context(patch.dict(fh.SCENARIOS, {"s5b-restart-backlog": run_s5b_mock}))
                reset_mock = stack.enter_context(patch.object(fh, "reset_synthetic_voucher"))
                pub_mock = stack.enter_context(patch.object(fh, "publish_mq_messages"))
                h_run_mock = stack.enter_context(patch.object(fh.h, "run"))
                h_sql_mock = stack.enter_context(patch.object(fh.h, "sql"))
                h_redis_mock = stack.enter_context(patch.object(fh.h, "redis"))
                mutate_mock = stack.enter_context(patch.object(fh.h, "mark_scene_mutated"))

                with self.assertRaises(SystemExit) as cm:
                    fh.main(["p0v_fault_harness.py", "s5b-restart-backlog"])

            self.assertEqual(cm.exception.code, fh.h.EXIT_REFUSED)
            self.assertEqual(hold_path.read_text(encoding="utf-8"), hold_content)
            reset_mock.assert_not_called()
            pub_mock.assert_not_called()
            h_run_mock.assert_not_called()
            h_sql_mock.assert_not_called()
            h_redis_mock.assert_not_called()
            mutate_mock.assert_not_called()
            run_s5b_mock.assert_not_called()

    def test_wait_consumers_zero_bounds_and_fail_closed(self):
        fh = _load_actual_s5b_module()
        self.assertEqual(fh.S5B_CONSUMERS_ZERO_WAIT_SEC, 15.0)
        self.assertEqual(fh.S5B_CONSUMERS_ZERO_POLL_INTERVAL_SEC, 0.5)

        # Delayed management stats: consumers 4 -> 4 -> 0 before deadline
        snaps = [_snap(0, consumers=4), _snap(0, consumers=4), _snap(0, consumers=0)]
        with patch.object(fh, "queue_snapshot", side_effect=snaps) as read, \
                patch.object(fh.time, "monotonic", side_effect=[0.0, 0.1, 0.6, 0.7, 1.2, 1.3]), \
                patch.object(fh.time, "sleep") as sleep_mock:
            snap, ok = fh.wait_consumers_zero("order.create.queue")
        self.assertTrue(ok)
        self.assertEqual(snap["order.create.queue"]["consumers"], 0)
        self.assertEqual(read.call_count, 3)
        self.assertEqual(sleep_mock.call_count, 2)

        # Immediate consumers==0 returns without sleeping
        with patch.object(fh, "queue_snapshot", return_value=_snap(0, consumers=0)), \
                patch.object(fh.time, "monotonic", return_value=0.0), \
                patch.object(fh.time, "sleep") as sleep_mock:
            _, ok = fh.wait_consumers_zero("order.create.queue")
        self.assertTrue(ok)
        sleep_mock.assert_not_called()

        # Fail-closed immediately on negative, inconsistent, or non-empty queue counts
        bad_cases = [
            _snap(1, consumers=0),
            _snap(0, unacked=1, consumers=0),
            _snap(0, consumers=-1),
            _snap(-1, consumers=0),
            _snap(0, consumers=0, messages=1),
        ]
        for bad in bad_cases:
            with self.subTest(bad=bad), \
                    patch.object(fh, "queue_snapshot", return_value=bad), \
                    patch.object(fh.time, "monotonic", return_value=0.0), \
                    patch.object(fh.time, "sleep") as sleep_mock:
                snap, ok = fh.wait_consumers_zero("order.create.queue")
            self.assertFalse(ok)
            self.assertEqual(snap, bad)
            sleep_mock.assert_not_called()

        # Late read completing after deadline cannot establish success
        with patch.object(fh, "queue_snapshot", return_value=_snap(0, consumers=0)) as read, \
                patch.object(fh.time, "monotonic", side_effect=[0.0, 15.1]):
            _, ok = fh.wait_consumers_zero("order.create.queue")
        self.assertFalse(ok)
        read.assert_called_once()

        # No new poll starts after deadline
        with patch.object(fh, "queue_snapshot", return_value=_snap(0, consumers=4)) as read, \
                patch.object(fh.time, "monotonic", side_effect=[0.0, 14.8, 15.0]), \
                patch.object(fh.time, "sleep") as sleep_mock:
            _, ok = fh.wait_consumers_zero("order.create.queue")
        self.assertFalse(ok)
        read.assert_called_once()
        self.assertAlmostEqual(sleep_mock.call_args.args[0], 0.2)

    def test_run_s5b_restart_backlog_pass_path(self):
        fh = _load_actual_s5b_module()
        cid = "b" * 64
        seed_oids = list(range(550_001, 550_201))
        seed_uids = list(range(650_000, 650_200))
        triples_rows = "\n".join(
            f"{seed_oids[i]}\t{seed_uids[i]}\t{seed_uids[i] % 16}" for i in range(200)
        )
        expected_buckets = fh.h.bucket_plan("unique", 1000)
        for u in seed_uids:
            expected_buckets[u % 16] -= 1
        bucket_map = dict(enumerate(expected_buckets))

        inspect_seq = [
            {"Id": cid, "State": {"Status": "running", "StartedAt": "2026-12-12T08:00:00Z"}},
            {"Id": cid, "State": {"Status": "exited", "StartedAt": "2026-12-12T08:00:00Z"}},
            {"Id": cid, "State": {"Status": "exited", "StartedAt": "2026-12-12T08:00:00Z"}},
            {"Id": cid, "State": {"Status": "running", "StartedAt": "2026-12-12T08:00:10Z"}},
        ]

        def fake_redis(*args):
            if args == ("GET", "seckill:stock:1"):
                return "800"
            if args == ("SCARD", "seckill:refund:1"):
                return "0"
            return "OK"

        with contextlib.ExitStack() as stack:
            stack.enter_context(patch.dict(fh.h.BOUND, {"ve-p0vfault2-app": cid}, clear=False))
            stack.enter_context(patch.object(fh, "check_comp_keys", return_value={"ok": True}))
            stack.enter_context(patch.object(fh.h, "stop_app"))
            stack.enter_context(patch.object(fh, "reset_synthetic_voucher"))
            stack.enter_context(patch.object(fh.h, "redis", side_effect=fake_redis))
            stack.enter_context(patch.object(fh.h, "start_app", return_value={"container_id": cid}))
            stack.enter_context(patch.object(fh.h, "assert_world"))
            stack.enter_context(patch.object(fh, "queue_snapshot", return_value=_snap(0, consumers=4)))
            stack.enter_context(patch.object(fh.h, "docker_inspect", side_effect=inspect_seq))
            stack.enter_context(patch.object(fh.h, "mark_scene_mutated"))
            run_mock = stack.enter_context(patch.object(fh.h, "run"))
            stack.enter_context(patch.object(fh, "wait_consumers_zero", return_value=(_snap(0, consumers=0), True)))
            pub_mock = stack.enter_context(patch.object(fh, "publish_mq_messages"))
            stack.enter_context(patch.object(fh, "wait_queue_seeded", return_value=(_snap(200, consumers=0), True)))
            stack.enter_context(patch.object(fh.h, "sql_int", side_effect=[0, 0, 0, 0]))
            stack.enter_context(patch.object(fh.h, "app_ready", return_value=True))
            stack.enter_context(patch.object(fh, "wait_queues_drained", return_value=_snap(0, consumers=4)))
            stack.enter_context(patch.object(fh.h, "sql", return_value=triples_rows))
            stack.enter_context(patch.object(fh, "fetch_order_ids", return_value=set(seed_oids)))
            stack.enter_context(patch.object(fh, "fetch_order_user_ids", return_value=set(seed_uids)))
            stack.enter_context(patch.object(fh.h, "bucket_stocks_map", return_value=bucket_map))
            stack.enter_context(patch.object(fh, "fetch_redis_set_ints", return_value=set(seed_uids)))
            rc, report, meta = fh.run_s5b_restart_backlog()

        self.assertEqual(rc, fh.h.EXIT_PASS)
        self.assertEqual(report["verdict"], "PASS")
        self.assertEqual(report["evidence_scope"], "normal_restart_backlog_processing")
        self.assertFalse(report["unacked_redelivery_proven"])
        self.assertTrue(report["backlog_recovery_ok"])
        self.assertTrue(report["order_integrity_ok"])
        self.assertEqual(report["orders_before_restart"], 0)
        self.assertEqual(report["db_order_count"], 200)
        self.assertTrue(meta["same_app_restarted"])
        self.assertEqual(len(pub_mock.call_args.args[0]), 200)
        self.assertEqual(
            [c.args[0] for c in run_mock.call_args_list],
            [["docker", "stop", cid], ["docker", "start", cid]],
        )

    def test_run_s5b_invalid_when_stop_consumers_not_zero(self):
        fh = _load_actual_s5b_module()
        cid = "c" * 64
        inspect_seq = [
            {"Id": cid, "State": {"Status": "running", "StartedAt": "2026-12-12T08:00:00Z"}},
            {"Id": cid, "State": {"Status": "exited", "StartedAt": "2026-12-12T08:00:00Z"}},
        ]
        with contextlib.ExitStack() as stack:
            stack.enter_context(patch.dict(fh.h.BOUND, {"ve-p0vfault2-app": cid}, clear=False))
            stack.enter_context(patch.object(fh, "check_comp_keys", return_value={"ok": True}))
            stack.enter_context(patch.object(fh.h, "stop_app"))
            stack.enter_context(patch.object(fh, "reset_synthetic_voucher"))
            stack.enter_context(patch.object(fh.h, "redis"))
            stack.enter_context(patch.object(fh.h, "start_app", return_value={"container_id": cid}))
            stack.enter_context(patch.object(fh.h, "assert_world"))
            stack.enter_context(patch.object(fh, "queue_snapshot", return_value=_snap(0, consumers=4)))
            stack.enter_context(patch.object(fh.h, "docker_inspect", side_effect=inspect_seq))
            stack.enter_context(patch.object(fh.h, "mark_scene_mutated"))
            run_mock = stack.enter_context(patch.object(fh.h, "run"))
            stack.enter_context(patch.object(fh, "wait_consumers_zero", return_value=(_snap(0, consumers=4), False)))
            pub_mock = stack.enter_context(patch.object(fh, "publish_mq_messages"))
            rc, report, _ = fh.run_s5b_restart_backlog()

        self.assertEqual(rc, fh.h.EXIT_INVALID)
        self.assertEqual(report["verdict"], "INVALID")
        self.assertEqual(report["reason"], "stop_consumers_not_zero")
        pub_mock.assert_not_called()
        self.assertEqual([c.args[0] for c in run_mock.call_args_list], [["docker", "stop", cid]])

    def test_run_s5b_invalid_when_backlog_not_seeded(self):
        fh = _load_actual_s5b_module()
        cid = "d" * 64
        inspect_seq = [
            {"Id": cid, "State": {"Status": "running", "StartedAt": "2026-12-12T08:00:00Z"}},
            {"Id": cid, "State": {"Status": "exited", "StartedAt": "2026-12-12T08:00:00Z"}},
        ]
        with contextlib.ExitStack() as stack:
            stack.enter_context(patch.dict(fh.h.BOUND, {"ve-p0vfault2-app": cid}, clear=False))
            stack.enter_context(patch.object(fh, "check_comp_keys", return_value={"ok": True}))
            stack.enter_context(patch.object(fh.h, "stop_app"))
            stack.enter_context(patch.object(fh, "reset_synthetic_voucher"))
            stack.enter_context(patch.object(fh.h, "redis"))
            stack.enter_context(patch.object(fh.h, "start_app", return_value={"container_id": cid}))
            stack.enter_context(patch.object(fh.h, "assert_world"))
            stack.enter_context(patch.object(fh, "queue_snapshot", return_value=_snap(0, consumers=4)))
            stack.enter_context(patch.object(fh.h, "docker_inspect", side_effect=inspect_seq))
            stack.enter_context(patch.object(fh.h, "mark_scene_mutated"))
            run_mock = stack.enter_context(patch.object(fh.h, "run"))
            stack.enter_context(patch.object(fh, "wait_consumers_zero", return_value=(_snap(0, consumers=0), True)))
            stack.enter_context(patch.object(fh, "publish_mq_messages"))
            stack.enter_context(patch.object(fh, "wait_queue_seeded", return_value=(_snap(200, consumers=0), False)))
            stack.enter_context(patch.object(fh.h, "sql_int", return_value=0))
            rc, report, _ = fh.run_s5b_restart_backlog()

        self.assertEqual(rc, fh.h.EXIT_INVALID)
        self.assertEqual(report["verdict"], "INVALID")
        self.assertEqual(report["reason"], "post_stop_backlog_not_established")
        self.assertEqual([c.args[0] for c in run_mock.call_args_list], [["docker", "stop", cid]])

    def test_run_s5b_fail_on_stock_or_order_mismatch(self):
        fh = _load_actual_s5b_module()
        cid = "e" * 64
        seed_oids = list(range(550_001, 550_201))
        seed_uids = list(range(650_000, 650_200))
        triples_rows = "\n".join(
            f"{seed_oids[i]}\t{seed_uids[i]}\t{seed_uids[i] % 16}" for i in range(200)
        )
        expected_buckets = fh.h.bucket_plan("unique", 1000)
        for u in seed_uids:
            expected_buckets[u % 16] -= 1
        bucket_map = dict(enumerate(expected_buckets))

        inspect_seq = [
            {"Id": cid, "State": {"Status": "running", "StartedAt": "2026-12-12T08:00:00Z"}},
            {"Id": cid, "State": {"Status": "exited", "StartedAt": "2026-12-12T08:00:00Z"}},
            {"Id": cid, "State": {"Status": "exited", "StartedAt": "2026-12-12T08:00:00Z"}},
            {"Id": cid, "State": {"Status": "running", "StartedAt": "2026-12-12T08:00:10Z"}},
        ]

        def fake_redis_bad_stock(*args):
            if args == ("GET", "seckill:stock:1"):
                return "799"  # deliberate 1-unit mismatch
            if args == ("SCARD", "seckill:refund:1"):
                return "0"
            return "OK"

        with contextlib.ExitStack() as stack:
            stack.enter_context(patch.dict(fh.h.BOUND, {"ve-p0vfault2-app": cid}, clear=False))
            stack.enter_context(patch.object(fh, "check_comp_keys", return_value={"ok": True}))
            stack.enter_context(patch.object(fh.h, "stop_app"))
            stack.enter_context(patch.object(fh, "reset_synthetic_voucher"))
            stack.enter_context(patch.object(fh.h, "redis", side_effect=fake_redis_bad_stock))
            stack.enter_context(patch.object(fh.h, "start_app", return_value={"container_id": cid}))
            stack.enter_context(patch.object(fh.h, "assert_world"))
            stack.enter_context(patch.object(fh, "queue_snapshot", return_value=_snap(0, consumers=4)))
            stack.enter_context(patch.object(fh.h, "docker_inspect", side_effect=inspect_seq))
            stack.enter_context(patch.object(fh.h, "mark_scene_mutated"))
            stack.enter_context(patch.object(fh.h, "run"))
            stack.enter_context(patch.object(fh, "wait_consumers_zero", return_value=(_snap(0, consumers=0), True)))
            stack.enter_context(patch.object(fh, "publish_mq_messages"))
            stack.enter_context(patch.object(fh, "wait_queue_seeded", return_value=(_snap(200, consumers=0), True)))
            stack.enter_context(patch.object(fh.h, "sql_int", side_effect=[0, 0, 0, 0]))
            stack.enter_context(patch.object(fh.h, "app_ready", return_value=True))
            stack.enter_context(patch.object(fh, "wait_queues_drained", return_value=_snap(0, consumers=4)))
            stack.enter_context(patch.object(fh.h, "sql", return_value=triples_rows))
            stack.enter_context(patch.object(fh, "fetch_order_ids", return_value=set(seed_oids)))
            stack.enter_context(patch.object(fh, "fetch_order_user_ids", return_value=set(seed_uids)))
            stack.enter_context(patch.object(fh.h, "bucket_stocks_map", return_value=bucket_map))
            stack.enter_context(patch.object(fh, "fetch_redis_set_ints", return_value=set(seed_uids)))
            rc, report, _ = fh.run_s5b_restart_backlog()

        self.assertEqual(rc, fh.h.EXIT_HOLD_OR_FAIL)
        self.assertEqual(report["verdict"], "FAIL")
        self.assertTrue(report["backlog_recovery_ok"])
        self.assertFalse(report["order_integrity_ok"])


if __name__ == "__main__":
    unittest.main()
