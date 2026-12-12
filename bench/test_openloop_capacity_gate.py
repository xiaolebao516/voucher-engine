#!/usr/bin/env python3
"""Offline unit tests for openloop_capacity_gate.py (zero Docker/network/host calls)."""

import json
import unittest

import openloop_capacity_gate as gate


def _base_step_spec(target_qps: int = 4000, duration_sec: int = 30) -> dict:
    return {
        "business_sha": gate.PINNED_BUSINESS_SHA,
        "jar_sha256": gate.PINNED_JAR_SHA256,
        "target_host": gate.PINNED_TARGET_HOST,
        "target_port": gate.PINNED_TARGET_PORT,
        "rate_limit_enabled": False,
        "target_qps": target_qps,
        "duration_sec": duration_sec,
    }


def _base_reconciliation(orders: int) -> dict:
    return {
        "persisted_orders": orders,
        "confirmed_ids_exact_match": True,
        "duplicate_orders": 0,
        "negative_buckets": 0,
        "db_bucket_stock_sum": gate.INITIAL_STOCK - orders,
        "redis_stock": gate.INITIAL_STOCK - orders,
        "redis_users_exact_match": True,
        "outbox_pending": 0,
        "consume_log_count": 0,
        "refund_members": 0,
        "all_six_queues_settled": True,
    }


def _base_telemetry(**overrides) -> dict:
    base = {
        "client_cpu_pct": 28.0,
        "client_event_loop_p99_ms": 2.1,
        "app_cpu_pct": 42.0,
        "tomcat_busy_ratio": 0.15,
        "hikari_pending_max": 0,
        "db_cpu_pct": 35.0,
        "db_row_lock_waits_delta": 120,
        "mq_ready_max": 0,
        "mq_unacked_max": 800,
        "mq_ready_slope_per_sec": 0.0,
        "redis_cpu_pct": 18.0,
    }
    base.update(overrides)
    return base


class OpenLoopCapacityGateTest(unittest.TestCase):
    def test_isolated_compose_spec_has_no_ports_or_secrets_and_pins_baseline(self):
        spec = gate.build_isolated_compose_spec("ve-cap-openloop-test01")
        raw = json.dumps(spec)
        self.assertTrue(spec["networks"]["isolated"]["internal"])
        for svc_name, svc in spec["services"].items():
            self.assertNotIn("ports", svc, f"{svc_name} must not publish host ports")
            self.assertEqual(svc["pull_policy"], "never")
            self.assertEqual(svc["restart"], "no")
        self.assertEqual(spec["services"]["app"]["environment"]["SECKILL_RATE_LIMIT_ENABLED"], "false")
        self.assertIn("--appendonly", spec["services"]["redis"]["command"])
        self.assertIn("noeviction", spec["services"]["redis"]["command"])
        self.assertIn("--innodb-flush-log-at-trx-commit=1", spec["services"]["mysql"]["command"])
        self.assertIn("--sync-binlog=1", spec["services"]["mysql"]["command"])
        self.assertNotIn(":3306\"", raw)
        self.assertNotIn(":6379\"", raw)

        with self.assertRaises(ValueError):
            gate.build_isolated_compose_spec("ve-p0v-fault2-20261212")

    def test_target_guard_rejects_arbitrary_targets(self):
        gate.validate_target_guard(gate.PINNED_TARGET_HOST, gate.PINNED_TARGET_PORT)
        for bad_host, bad_port in [
            ("127.0.0.1", 8081),
            ("example.com", 8081),
            ("ve-p0v-app", 8081),
            (gate.PINNED_TARGET_HOST, 8080),
        ]:
            with self.assertRaises(ValueError):
                gate.validate_target_guard(bad_host, bad_port)

    def test_null_control_passes_and_fails_closed(self):
        ok = gate.evaluate_null_control(
            {
                "target_qps": 12000,
                "duration_sec": 30,
                "sent_total": 359800,
                "client_delay_p99_ms": 3.2,
                "max_in_flight": 120,
                "total_lanes": 1600,
                "client_cpu_pct": 35.0,
            }
        )
        self.assertEqual(ok["verdict"], "PASS")

        bad = gate.evaluate_null_control(
            {
                "target_qps": 12000,
                "duration_sec": 30,
                "sent_total": 320000,
                "client_delay_p99_ms": 18.5,
                "max_in_flight": 1500,
                "total_lanes": 1600,
                "client_cpu_pct": 88.0,
            }
        )
        self.assertEqual(bad["verdict"], "FAIL_CALIBRATION")
        self.assertGreaterEqual(len(bad["reasons"]), 3)

    def test_four_rates_and_safe_vs_peak_classification(self):
        # Step 1: 4000 QPS SAFE
        step_safe = gate.evaluate_step(
            _base_step_spec(4000, 30),
            {
                "elapsed_sec": 30.0,
                "sent_total": 119950,
                "cats": {"200": 119950, "uncertain": 0},
                "client_delay_p99_ms": 2.4,
                "resp_p95_ms": 8.0,
                "resp_p99_ms": 14.0,
                "e2e_p95_ms": 10.0,
                "e2e_p99_ms": 17.5,
                "max_in_flight": 120,
                "total_lanes": 1600,
            },
            _base_reconciliation(119950),
            {"inject_sec": 30.0, "drain_sec": 0.2, "verify_wait_sec": 1.0},
            _base_telemetry(),
        )
        self.assertEqual(step_safe["verdict"], "SAFE")
        self.assertFalse(step_safe["should_stop_ladder"])
        self.assertEqual(step_safe["rates"]["planned_qps"], 4000)
        self.assertLess(step_safe["rates"]["persisted_tps"], step_safe["rates"]["accepted_qps"])

        # Step 2: 7000 QPS VALID_ABOVE_SLA (higher throughput, P99 > 50ms)
        step_above = gate.evaluate_step(
            _base_step_spec(7000, 30),
            {
                "elapsed_sec": 30.0,
                "sent_total": 209500,
                "cats": {"200": 209000, "5xx": 500, "uncertain": 0},
                "client_delay_p99_ms": 4.0,
                "resp_p95_ms": 38.0,
                "resp_p99_ms": 88.0,
                "e2e_p95_ms": 42.0,
                "e2e_p99_ms": 95.0,
                "max_in_flight": 450,
                "total_lanes": 1600,
            },
            _base_reconciliation(209000),
            {"inject_sec": 30.0, "drain_sec": 3.5, "verify_wait_sec": 1.0},
            _base_telemetry(db_cpu_pct=84.0),
        )
        self.assertEqual(step_above["verdict"], "VALID_ABOVE_SLA")
        self.assertEqual(step_above["bottleneck"], "DB_CPU_OR_IO_BOUND")
        self.assertFalse(step_above["should_stop_ladder"])

        # Step 3: 8000 QPS SATURATED (e2e P99 > 200ms -> stops ladder)
        step_cliff = gate.evaluate_step(
            _base_step_spec(8000, 30),
            {
                "elapsed_sec": 30.0,
                "sent_total": 239000,
                "cats": {"200": 220000, "timeout": 19000, "uncertain": 0},
                "client_delay_p99_ms": 6.0,
                "resp_p95_ms": 140.0,
                "resp_p99_ms": 260.0,
                "e2e_p95_ms": 148.0,
                "e2e_p99_ms": 270.0,
                "max_in_flight": 900,
                "total_lanes": 1600,
            },
            _base_reconciliation(220000),
            {"inject_sec": 30.0, "drain_sec": 12.0, "verify_wait_sec": 1.0},
            _base_telemetry(db_cpu_pct=92.0, mq_ready_max=18000),
        )
        self.assertEqual(step_cliff["verdict"], "SATURATED")
        self.assertTrue(step_cliff["should_stop_ladder"])

        summary = gate.summarize_ladder([step_safe, step_above, step_cliff])
        self.assertEqual(summary["safe_capacity_qps"], 4000)
        self.assertGreater(summary["peak_accepted_qps"], summary["peak_sustained_persisted_tps"])
        self.assertEqual(summary["stop_verdict"], "SATURATED")

    def test_client_saturation_is_detected_and_excluded_from_server_peak(self):
        step_client_sat = gate.evaluate_step(
            _base_step_spec(8000, 30),
            {
                "elapsed_sec": 30.0,
                "sent_total": 205000,  # send_rate_ratio = 0.854 < 0.98
                "cats": {"200": 205000, "uncertain": 0},
                "client_delay_p99_ms": 45.0,
                "resp_p95_ms": 10.0,
                "resp_p99_ms": 18.0,
                "e2e_p95_ms": 50.0,
                "e2e_p99_ms": 63.0,
                "max_in_flight": 1450,  # 90.6% lane utilization -> closed-loop degradation
                "total_lanes": 1600,
            },
            _base_reconciliation(205000),
            {"inject_sec": 30.0, "drain_sec": 0.1, "verify_wait_sec": 1.0},
            _base_telemetry(client_cpu_pct=88.0),
        )
        self.assertEqual(step_client_sat["verdict"], "INVALID_CLIENT_SATURATED")
        self.assertEqual(step_client_sat["bottleneck"], "CLIENT_BOUND")
        self.assertTrue(step_client_sat["should_stop_ladder"])
        summary = gate.summarize_ladder([step_client_sat])
        self.assertEqual(summary["safe_capacity_qps"], 0)
        self.assertEqual(summary["peak_sustained_persisted_tps"], 0.0)

    def test_consistency_failure_overrides_all_and_stops_immediately(self):
        bad_recon = _base_reconciliation(119950)
        bad_recon["db_bucket_stock_sum"] -= 1  # off-by-one stock leak
        step = gate.evaluate_step(
            _base_step_spec(4000, 30),
            {
                "elapsed_sec": 30.0,
                "sent_total": 119950,
                "cats": {"200": 119950, "uncertain": 0},
                "client_delay_p99_ms": 2.0,
                "resp_p95_ms": 8.0,
                "resp_p99_ms": 14.0,
                "e2e_p95_ms": 10.0,
                "e2e_p99_ms": 16.0,
                "max_in_flight": 100,
                "total_lanes": 1600,
            },
            bad_recon,
            {"inject_sec": 30.0, "drain_sec": 0.2, "verify_wait_sec": 1.0},
            _base_telemetry(),
        )
        self.assertEqual(step["verdict"], "FAIL_CONSISTENCY")
        self.assertTrue(step["should_stop_ladder"])

    def test_rate_limit_enabled_is_rejected_for_capacity_ladder(self):
        spec = _base_step_spec(4000, 30)
        spec["rate_limit_enabled"] = True
        with self.assertRaises(ValueError):
            gate.evaluate_step(
                spec,
                {
                    "elapsed_sec": 30.0,
                    "sent_total": 120000,
                    "cats": {"200": 120000, "uncertain": 0},
                    "client_delay_p99_ms": 1.0,
                    "e2e_p95_ms": 5.0,
                    "e2e_p99_ms": 10.0,
                    "max_in_flight": 50,
                    "total_lanes": 1600,
                },
                _base_reconciliation(120000),
                {"inject_sec": 30.0, "drain_sec": 0.0, "verify_wait_sec": 1.0},
                _base_telemetry(),
            )


if __name__ == "__main__":
    unittest.main()
