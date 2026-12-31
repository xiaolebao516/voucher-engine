#!/usr/bin/env python3
"""
run_capacity_bench.py 严格 fail-closed 单元测试套件（20 项正/负向覆盖）：
- 1–10：原有 6/9 追踪队列 Management API 解析与终态清零 fail-closed 校验；
- 11–16：发压器指标文件缺失、JSON 畸形、字段缺失、unissued_slots>0、调度延迟超门禁、对账不完整即使高 TPS 也拒绝 PASS；
- 17–20：非本地生产目标拦截、--help 与无副作用 --dry-run 安全验证。
"""

import json
import pathlib
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import run_capacity_bench as rb


class RunCapacityBenchFailClosedTest(unittest.TestCase):
    def _make_valid_queues(self, shards):
        return [
            {"name": q, "durable": True, "messages_ready": 0, "messages_unacknowledged": 0}
            for q in rb.all_tracked_queues(shards)
        ]

    def _make_valid_loadgen(self, rate=30000, duration=15):
        planned = rate * duration
        return {
            "planned_slots": planned,
            "unissued_slots": 0,
            "written_total": planned,
            "written_in_window": planned,
            "accepted_total": planned,
            "accepted_in_window": planned,
            "accepted_in_window_qps": float(rate),
            "uncertain_count": 0,
            "failed_count": 0,
            "window_start_mono_ns": 1_000_000_000,
            "window_end_mono_ns": 1_000_000_000 + duration * 1_000_000_000,
            "dispatch_delay_ms": {"p99": 0.25},
            "http_resp_ms": {"p99": 28.5},
            "e2e_ms": {"p99": 28.8},
        }

    def _make_valid_db_and_recon(self, rate=30000):
        db = {
            "window_db_tps": float(rate) * 0.995,
            "post_window_db_catchup_sec": 0.55,
            "mq_ready_mid_slope_per_sec": 0.0,
        }
        recon = {
            "verified": True,
            "missing_in_db": 0,
            "extra_in_db": 0,
            "pairs_sha256_equal": True,
            "buckets_conserved": True,
            "redis_users_equal_db": True,
            "redis_pending": 0,
            "all_tracked_queues_zero": True,
        }
        return db, recon

    # --- 原有 10 项 MQ 队列解析 fail-closed 回归 ---

    def test_01_valid_6_and_9_durable_zero_queues(self):
        for sh in (1, 4):
            tqs = rb.all_tracked_queues(sh)
            self.assertEqual(len(tqs), 6 if sh == 1 else 9)
            qs = rb.parse_mq_queues_payload(json.dumps(self._make_valid_queues(sh)), tqs)
            self.assertTrue(rb.all_tracked_queues_clean(qs, tqs))
            self.assertEqual(rb.sum_order_queues(qs, rb.order_queue_names(sh)), (0, 0))

    def test_02_missing_tracked_queue_fails_closed(self):
        tqs = rb.all_tracked_queues(4)
        payload = [x for x in self._make_valid_queues(4) if x["name"] != "order.create.queue.3"]
        qs = rb.parse_mq_queues_payload(json.dumps(payload), tqs)
        self.assertFalse(rb.all_tracked_queues_clean(qs, tqs))
        self.assertEqual(rb.sum_order_queues(qs, rb.order_queue_names(4)), (-1, -1))

    def test_03_missing_messages_ready_fails_closed(self):
        tqs = rb.all_tracked_queues(1)
        payload = self._make_valid_queues(1)
        del payload[0]["messages_ready"]
        qs = rb.parse_mq_queues_payload(json.dumps(payload), tqs)
        self.assertFalse(qs["order.create.queue"]["valid"])
        self.assertFalse(rb.all_tracked_queues_clean(qs, tqs))

    def test_04_missing_messages_unacked_fails_closed(self):
        tqs = rb.all_tracked_queues(4)
        payload = self._make_valid_queues(4)
        del payload[2]["messages_unacknowledged"]
        qs = rb.parse_mq_queues_payload(json.dumps(payload), tqs)
        self.assertFalse(qs["order.create.queue.2"]["valid"])
        self.assertFalse(rb.all_tracked_queues_clean(qs, tqs))

    def test_05_bool_as_int_fails_closed(self):
        tqs = rb.all_tracked_queues(1)
        payload = self._make_valid_queues(1)
        payload[0]["messages_ready"] = False
        qs = rb.parse_mq_queues_payload(json.dumps(payload), tqs)
        self.assertFalse(rb.all_tracked_queues_clean(qs, tqs))

    def test_06_string_or_float_non_int_fails_closed(self):
        tqs = rb.all_tracked_queues(1)
        for bad in ("0", 0.0, None):
            payload = self._make_valid_queues(1)
            payload[0]["messages_ready"] = bad
            qs = rb.parse_mq_queues_payload(json.dumps(payload), tqs)
            self.assertFalse(rb.all_tracked_queues_clean(qs, tqs))

    def test_07_negative_count_fails_closed(self):
        tqs = rb.all_tracked_queues(1)
        payload = self._make_valid_queues(1)
        payload[0]["messages_unacknowledged"] = -1
        qs = rb.parse_mq_queues_payload(json.dumps(payload), tqs)
        self.assertFalse(rb.all_tracked_queues_clean(qs, tqs))

    def test_08_non_durable_or_non_bool_durable_fails_closed(self):
        tqs = rb.all_tracked_queues(4)
        for bad in (False, "true", 1, None):
            payload = self._make_valid_queues(4)
            payload[1]["durable"] = bad
            qs = rb.parse_mq_queues_payload(json.dumps(payload), tqs)
            self.assertFalse(rb.all_tracked_queues_clean(qs, tqs))

    def test_09_nonzero_ready_or_unacked_fails_clean_gate(self):
        tqs = rb.all_tracked_queues(4)
        payload = self._make_valid_queues(4)
        payload[3]["messages_ready"] = 1
        qs = rb.parse_mq_queues_payload(json.dumps(payload), tqs)
        self.assertFalse(rb.all_tracked_queues_clean(qs, tqs))
        self.assertEqual(rb.sum_order_queues(qs, rb.order_queue_names(4)), (1, 0))

    def test_10_empty_or_malformed_json_fails_closed(self):
        tqs = rb.all_tracked_queues(1)
        for bad in ("", "not-json", "{}", "null"):
            qs = rb.parse_mq_queues_payload(bad, tqs)
            self.assertFalse(rb.all_tracked_queues_clean(qs, tqs))

    # --- 新增 10 项发压器/门禁/对账/安全防线 fail-closed 负向与正向测试 ---

    def test_11_missing_or_malformed_loadgen_file_fails_closed(self):
        with tempfile.TemporaryDirectory() as td:
            data, errs = rb.load_and_validate_loadgen_json(pathlib.Path(td) / "missing.json", 30000, 15)
            self.assertIsNone(data)
            self.assertTrue(any("缺失" in e for e in errs))

            bad_json = pathlib.Path(td) / "bad.json"
            bad_json.write_text("{broken", encoding="utf-8")
            data2, errs2 = rb.load_and_validate_loadgen_json(bad_json, 30000, 15)
            self.assertIsNone(data2)
            self.assertTrue(any("解析失败" in e for e in errs2))

    def test_12_missing_required_loadgen_field_or_wrong_planned_fails_closed(self):
        with tempfile.TemporaryDirectory() as td:
            lg = self._make_valid_loadgen(30000, 15)
            del lg["unissued_slots"]
            p = pathlib.Path(td) / "lg.json"
            p.write_text(json.dumps(lg), encoding="utf-8")
            data, errs = rb.load_and_validate_loadgen_json(p, 30000, 15)
            self.assertIsNone(data)
            self.assertTrue(any("unissued_slots" in e for e in errs))

            lg2 = self._make_valid_loadgen(20000, 15)
            p.write_text(json.dumps(lg2), encoding="utf-8")
            data2, errs2 = rb.load_and_validate_loadgen_json(p, 30000, 15)
            self.assertIsNone(data2)
            self.assertTrue(any("planned_slots" in e for e in errs2))

    def test_13_unissued_slots_or_high_dispatch_delay_marks_loadgen_invalid(self):
        db, recon = self._make_valid_db_and_recon(30000)

        lg_unissued = self._make_valid_loadgen(30000, 15)
        lg_unissued["unissued_slots"] = 5
        lg_valid, http_pass, sust_pass, reasons = rb.evaluate_openloop_gates(lg_unissued, db, recon, "http-burst")
        self.assertFalse(lg_valid)
        self.assertFalse(http_pass)
        self.assertFalse(sust_pass)
        self.assertTrue(any("unissued_slots" in r for r in reasons))

        lg_slow = self._make_valid_loadgen(30000, 15)
        lg_slow["dispatch_delay_ms"]["p99"] = 25.4
        lg_valid2, http_pass2, _, reasons2 = rb.evaluate_openloop_gates(lg_slow, db, recon, "http-burst")
        self.assertFalse(lg_valid2)
        self.assertFalse(http_pass2)
        self.assertTrue(any("调度延迟" in r for r in reasons2))

    def test_14_high_tps_with_failed_reconciliation_still_rejected(self):
        lg = self._make_valid_loadgen(30000, 30)
        db, recon = self._make_valid_db_and_recon(30000)
        recon["verified"] = False
        recon["missing_in_db"] = 1
        lg_valid, http_pass, sust_pass, reasons = rb.evaluate_openloop_gates(lg, db, recon, "sustained")
        self.assertTrue(lg_valid)
        self.assertFalse(http_pass, "对账失败绝不可输出 http_pass=True")
        self.assertFalse(sust_pass, "对账失败绝不可输出 sustained_pass=True")
        self.assertTrue(any("对账未通过" in r for r in reasons))

    def test_15_sustained_mode_rejects_db_catchup_over_2s_or_below_98pct(self):
        lg = self._make_valid_loadgen(26000, 30)
        db, recon = self._make_valid_db_and_recon(26000)
        db["post_window_db_catchup_sec"] = 2.45
        lg_valid, http_pass, sust_pass, reasons = rb.evaluate_openloop_gates(lg, db, recon, "sustained")
        self.assertTrue(lg_valid)
        self.assertTrue(http_pass)
        self.assertFalse(sust_pass)
        self.assertTrue(any("追平耗时" in r for r in reasons))

        db2, recon2 = self._make_valid_db_and_recon(26000)
        db2["window_db_tps"] = 26000 * 0.95
        _, _, sust_pass2, reasons2 = rb.evaluate_openloop_gates(lg, db2, recon2, "sustained")
        self.assertFalse(sust_pass2)
        self.assertTrue(any("98%" in r for r in reasons2))

    def test_16_valid_openloop_passes_cleanly(self):
        lg = self._make_valid_loadgen(26000, 30)
        db, recon = self._make_valid_db_and_recon(26000)
        lg_valid, http_pass, sust_pass, reasons = rb.evaluate_openloop_gates(lg, db, recon, "sustained")
        self.assertTrue(lg_valid)
        self.assertTrue(http_pass)
        self.assertTrue(sust_pass)
        self.assertEqual(reasons, [])

    def test_17_non_local_target_host_rejected_fail_closed(self):
        for bad_host in ("10.0.0.5", "192.168.1.10", "prod.example.com", "0.0.0.0", ""):
            with self.assertRaises(ValueError):
                rb.assert_local_target_only(bad_host)
        rb.assert_local_target_only("127.0.0.1")
        rb.assert_local_target_only("localhost")

    def test_18_cli_help_exits_zero(self):
        script = pathlib.Path(__file__).resolve().parent / "run_capacity_bench.py"
        r = subprocess.run([sys.executable, str(script), "--help"], capture_output=True, text=True)
        self.assertEqual(r.returncode, 0)
        self.assertIn("--dry-run", r.stdout)
        self.assertIn("http", r.stdout)
        self.assertIn("sustained", r.stdout)
        self.assertIn("drain", r.stdout)

    def test_19_cli_dry_run_rejects_remote_host_with_zero_side_effects(self):
        script = pathlib.Path(__file__).resolve().parent / "run_capacity_bench.py"
        with tempfile.TemporaryDirectory() as td:
            out_dir = pathlib.Path(td) / "should_not_exist"
            r = subprocess.run(
                [sys.executable, str(script), "--mode", "http", "--rates", "30000",
                 "--target-host", "10.0.0.9", "--out-dir", str(out_dir), "--dry-run"],
                capture_output=True, text=True,
            )
            self.assertNotEqual(r.returncode, 0)
            self.assertIn("安全拦截", r.stderr)
            self.assertFalse(out_dir.exists(), "dry-run 绝不得创建任何输出目录")

    def test_20_mode_aliases_normalize_cleanly(self):
        self.assertEqual(rb.normalize_mode("http"), "http-burst")
        self.assertEqual(rb.normalize_mode("http-burst"), "http-burst")
        self.assertEqual(rb.normalize_mode("sustained"), "sustained")
        self.assertEqual(rb.normalize_mode("drain"), "pure-drain")
        self.assertEqual(rb.normalize_mode("pure-drain"), "pure-drain")
        with self.assertRaises(ValueError):
            rb.normalize_mode("unknown")


if __name__ == "__main__":
    unittest.main(verbosity=2)
