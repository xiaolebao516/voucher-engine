#!/usr/bin/env python3
"""Offline unit & end-to-end raw-artifact tests for openloop_capacity_gate.py."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import openloop_capacity_gate as gate  # noqa: E402


def _make_buckets_tsv(buckets: dict[int, int]) -> list[str]:
    return [f"bucket\t{b}\t{buckets[b]}" for b in range(gate.BUCKET_COUNT)]


def _make_mq_json(ready: int = 0, unacked: int = 0) -> dict[str, dict[str, int]]:
    out = {}
    for q in gate.REQUIRED_QUEUES:
        is_main = q == "order.create.queue"
        r = ready if is_main else 0
        u = unacked if is_main else 0
        out[q] = {"messages": r + u, "messages_ready": r, "messages_unacknowledged": u, "consumers": 4 if is_main else 0}
    return out


def _make_metrics_tsv(questions: int, tx: int, iso: str = "REPEATABLE-READ") -> str:
    return "\n".join([
        f"server\t8.0.46\t1\t+08:00\t+08:00\t{iso}\t{iso}",
        "instrument\ttransaction\tYES\tYES",
        "consumer\tevents_transactions_current\tYES",
        "consumer\tglobal_instrumentation\tYES",
        "consumer\tthread_instrumentation\tYES",
        f"questions\t1\t{questions}",
        f"transactions\t1\t{tx}",
        f"app_session\t42\ttime_zone\t+08:00",
        f"app_session\t42\ttransaction_isolation\t{iso}",
        f"app_transaction\t42\t10\tCOMMITTED\t{iso}\tNO",
    ]) + "\n"


def _make_env_json(manifest: dict) -> dict:
    return {
        "project": manifest["project"],
        "business_sha": manifest["business_sha"],
        "jar_sha256": manifest["jar_sha256"],
        "fresh_isolated": True,
        "single_app": True,
        "no_published_ports": True,
        "timezone": "Asia/Shanghai",
        "effective_isolation": "REPEATABLE-READ",
        "schema_compatibility_verified": True,
        "isolation_evidence": "local-metrics-audit",
        "identity_evidence": "local-docker-inspect",
        "schema_evidence": "local-schema-check",
        "hardware_fingerprint": "ee317-synth-v1",
        "image_ids": {k: f"sha256:{v}" for k, v in gate.PINNED_IMAGES.items()},
    }


def _make_client_report(
    mode: str,
    proc_id: int,
    target_qps: float,
    duration_sec: float,
    n_orders: int,
    user_base: int,
    *,
    lanes: int = 128,
    max_in_flight: int = 16,
    cpu_pct: float | None = 22.0,
    el_p99_ms: float | None = 2.1,
    cd_us: int = 1500,
    e2e_us: int = 8000,
    resp_us: int = 6000,
) -> dict:
    host = gate.PINNED_NULL_HOST if mode == "null-calib" else gate.PINNED_TARGET_HOST
    port = gate.PINNED_NULL_PORT if mode == "null-calib" else gate.PINNED_TARGET_PORT
    rep = {
        "schema_version": "openloop-client-v1",
        "mode": mode,
        "target_host": host,
        "target_port": port,
        "proc_id": proc_id,
        "lanes": lanes,
        "target_qps": target_qps,
        "duration_sec": duration_sec,
        "elapsed_sec": duration_sec,
        "planned_slots": int(round(target_qps * duration_sec)),
        "dispatched_total": n_orders,
        "unissued_slots": max(0, int(round(target_qps * duration_sec)) - n_orders),
        "written_total": n_orders,
        "completed_total": n_orders,
        "accepted_total": n_orders,
        "confirmed_ids_count": n_orders,
        "uncertain_count": 0,
        "failed_count": 0,
        "max_in_flight": max_in_flight,
        "user_min": user_base,
        "user_max": user_base + max(0, n_orders - 1),
        "cats": {"success": n_orders},
        "by_cat": {
            "success": {
                "n": n_orders,
                "hist": {
                    "e2e": [[e2e_us, n_orders]],
                    "resp": [[resp_us, n_orders]],
                    "client_delay": [[cd_us, n_orders]],
                },
            }
        },
        "all_hist": {
            "client_delay": [[cd_us, n_orders]],
            "e2e": [[e2e_us, n_orders]],
            "resp": [[resp_us, n_orders]],
        },
    }
    if cpu_pct is not None:
        rep["client_cpu_pct"] = cpu_pct
    if el_p99_ms is not None:
        rep["client_event_loop_p99_ms"] = el_p99_ms
    return rep


class OpenLoopCapacityGateTests(unittest.TestCase):
    def _setup_prepared_run(self, tmp: Path, batch_size: int = 250, arm: str = "p0_b250") -> tuple[Path, dict]:
        jar = tmp / "fake.jar"
        jar.write_bytes(b"PK\x03\x04fake-jar-bytes")
        init_sql = tmp / "init.sql"
        init_sql.write_text(
            "CREATE DATABASE IF NOT EXISTS voucher_old;\nUSE voucher_old;\n"
            "CREATE TABLE tb_voucher (id BIGINT PRIMARY KEY);\n",
            encoding="utf-8",
        )
        run_dir = tmp / "run"
        manifest = gate.prepare_run_dir(
            run_dir=run_dir,
            project="ve-cap-openloop-test01",
            arm=arm,
            business_sha=gate.PINNED_BUSINESS_SHA,
            jar_path=jar,
            init_sql_path=init_sql,
            batch_size=batch_size,
        )
        return run_dir, manifest

    def _populate_clean_step(
        self,
        run_dir: Path,
        manifest: dict,
        step_name: str = "step_2000",
        n_per_proc: int = 16,
        target_qps: float = 32.0,
        duration_sec: float = 1.0,
        bucket_override: dict[int, int] | None = None,
        client_overrides: dict | None = None,
        samples_override: list[dict] | None = None,
        drain_sec: float = 0.0,
    ) -> tuple[Path, Path]:
        calib_dir = run_dir / "out" / "calib"
        calib_dir.mkdir(parents=True, exist_ok=True)
        for p in range(2):
            c_rep = _make_client_report(
                "null-calib", p, max(target_qps, 12000.0) / 2.0, 1.0, int(max(target_qps, 12000.0) / 2.0), 50_000_000 + p * 1_000_000_000
            )
            (calib_dir / f"client_p{p}.json").write_text(json.dumps(c_rep), encoding="utf-8")
        calib_res = gate.run_calib_gate(calib_dir)
        self.assertEqual(calib_res["verdict"], "PASS")

        step_dir = run_dir / "out" / step_name
        step_dir.mkdir(parents=True, exist_ok=True)
        (step_dir / "environment.json").write_text(json.dumps(_make_env_json(manifest)), encoding="utf-8")

        before_buckets = {b: gate.STOCK_PER_BUCKET for b in range(gate.BUCKET_COUNT)}
        before_db = "\n".join(
            [f"marker\t{manifest['project']}"] + _make_buckets_tsv(before_buckets) + ["pending\t0", "consume\t0"]
        ) + "\n"
        (step_dir / "before-db.tsv").write_text(before_db, encoding="utf-8")
        (step_dir / "before-redis.tsv").write_text(
            f"stock\t{gate.INITIAL_STOCK}\naof\tyes\nmaxmemory\t268435456\npolicy\tnoeviction\nrefund\t0\nusers\n",
            encoding="utf-8",
        )
        (step_dir / "before-mq.json").write_text(json.dumps(_make_mq_json()), encoding="utf-8")
        (step_dir / "before-metrics.tsv").write_text(_make_metrics_tsv(100, 20), encoding="utf-8")

        bg = gate.run_before_gate(step_dir, run_dir / "manifest.json")
        self.assertEqual(bg["verdict"], "PASS", bg)

        orders_rows = []
        after_buckets = dict(before_buckets)
        all_users = []
        oid_seq = 100001
        for p in range(2):
            ubase = 50_000_000 + p * 1_000_000_000
            kwargs = dict(client_overrides or {})
            rep = _make_client_report("seckill", p, target_qps / 2.0, duration_sec, n_per_proc, ubase, **kwargs)
            (step_dir / f"client_p{p}.json").write_text(json.dumps(rep), encoding="utf-8")
            conf_lines = []
            for i in range(n_per_proc):
                uid = ubase + i
                oid = str(oid_seq)
                oid_seq += 1
                b = uid % gate.BUCKET_COUNT
                after_buckets[b] -= 1
                all_users.append(uid)
                conf_lines.append(f"{oid}\t{uid}")
                orders_rows.append(f"order\t{oid}\t{uid}\t1\t{b}\t0")
            (step_dir / f"confirmed_p{p}.txt").write_text("\n".join(conf_lines) + "\n", encoding="utf-8")
            (step_dir / f"uncertain_p{p}.txt").write_text("", encoding="utf-8")
            (step_dir / f"failed_p{p}.txt").write_text("", encoding="utf-8")

        if bucket_override is not None:
            after_buckets = bucket_override

        total_orders = 2 * n_per_proc
        after_db = "\n".join(
            [f"marker\t{manifest['project']}"] + _make_buckets_tsv(after_buckets) + orders_rows + ["pending\t0", "consume\t0"]
        ) + "\n"
        (step_dir / "after-db.tsv").write_text(after_db, encoding="utf-8")
        (step_dir / "after-redis.tsv").write_text(
            f"stock\t{gate.INITIAL_STOCK - total_orders}\naof\tyes\nmaxmemory\t268435456\npolicy\tnoeviction\nrefund\t0\nusers\n"
            + "\n".join(str(u) for u in all_users) + "\n",
            encoding="utf-8",
        )
        (step_dir / "after-mq.json").write_text(json.dumps(_make_mq_json()), encoding="utf-8")
        (step_dir / "after-metrics.tsv").write_text(_make_metrics_tsv(100 + total_orders * 2, 20 + 4), encoding="utf-8")

        samples = samples_override or [
            {"t_sec": 0.0, "db_orders": 0, "mq_ready": 0, "mq_unacked": 0, "app_cpu_pct": 25.0, "db_cpu_pct": 18.0},
            {"t_sec": 0.5, "db_orders": total_orders // 2, "mq_ready": 4, "mq_unacked": 2, "app_cpu_pct": 30.0, "db_cpu_pct": 22.0},
            {"t_sec": 1.0, "db_orders": total_orders, "mq_ready": 0, "mq_unacked": 0, "app_cpu_pct": 28.0, "db_cpu_pct": 20.0},
        ]
        (step_dir / "inject_samples.jsonl").write_text(
            "\n".join(json.dumps(s) for s in samples) + "\n", encoding="utf-8"
        )
        (step_dir / "timing.json").write_text(
            json.dumps({
                "inject_sec": duration_sec,
                "drain_sec": drain_sec,
                "verify_wait_sec": 1.2,
                "orders_at_inject_end": total_orders,
            }),
            encoding="utf-8",
        )
        return step_dir, calib_dir / "calib_verdict.json"

    def test_prepare_generates_runnable_isolated_bundle_and_batch_size_arm(self):
        with tempfile.TemporaryDirectory() as td:
            run_dir, manifest = self._setup_prepared_run(Path(td), batch_size=1, arm="p0_b1")
            self.assertEqual(manifest["batch_size"], 1)
            self.assertEqual(manifest["arm"], "p0_b1")
            compose = json.loads((run_dir / "compose.json").read_text(encoding="utf-8"))
            self.assertTrue(compose["networks"]["isolated"]["internal"])
            for svc_name, svc in compose["services"].items():
                self.assertNotIn("ports", svc, f"{svc_name} must not publish host ports")
                self.assertEqual(svc["pull_policy"], "never")
            self.assertEqual(compose["services"]["app"]["environment"]["SECKILL_ORDER_CONSUMER_BATCH_SIZE"], "1")
            self.assertIn("null-server", compose["services"])
            self.assertIn("calib-loadgen", compose["services"])
            self.assertIn("loadgen", compose["services"])
            self.assertIn("db-audit", compose["services"])
            self.assertIn("metrics-audit", compose["services"])

            schema = (run_dir / "schema.sql").read_text(encoding="utf-8")
            self.assertNotIn("voucher_old", schema)
            self.assertIn("USE voucher_cap_openloop;", schema)
            self.assertIn("cap_openloop_marker", schema)
            self.assertIn("GRANT SELECT ON performance_schema.events_transactions_current TO 'capaudit'@'%'", schema)
            self.assertTrue((run_dir / "COMMANDS.txt").is_file())
            self.assertTrue((run_dir / "mq_audit.py").is_file())

    def test_verify_step_end_to_end_raw_pass_and_db_efficiency(self):
        with tempfile.TemporaryDirectory() as td:
            run_dir, manifest = self._setup_prepared_run(Path(td))
            step_dir, calib_path = self._populate_clean_step(run_dir, manifest)
            res = gate.verify_step_from_raw(step_dir, run_dir / "manifest.json", calib_path)
            self.assertEqual(res["verdict"], "SAFE", res)
            self.assertFalse(res["should_stop_ladder"])
            self.assertEqual(res["threshold_policy"], "candidate_experimental_criteria_not_owner_approved_sla")
            self.assertEqual(res["bottleneck_note"], "diagnostic_clue_only_not_causal_proof")
            self.assertEqual(res["db_efficiency"]["sql_per_order"], 2.0)
            self.assertEqual(res["db_efficiency"]["transactions_per_order"], 0.125)
            self.assertTrue(res["reconciliation"]["per_bucket_conservation"])
            self.assertTrue(res["reconciliation"]["confirmed_ids_exact_match"])

    def test_missing_calibration_fails_closed(self):
        with tempfile.TemporaryDirectory() as td:
            run_dir, manifest = self._setup_prepared_run(Path(td))
            step_dir, _ = self._populate_clean_step(run_dir, manifest)
            res = gate.verify_step_from_raw(step_dir, run_dir / "manifest.json", Path(td) / "nonexistent.json")
            self.assertEqual(res["verdict"], "INCONCLUSIVE_MISSING_EVIDENCE")
            self.assertTrue(res["should_stop_ladder"])

    def test_missing_client_cpu_or_event_loop_fails_closed(self):
        with tempfile.TemporaryDirectory() as td:
            run_dir, manifest = self._setup_prepared_run(Path(td))
            step_dir, calib_path = self._populate_clean_step(
                run_dir, manifest, client_overrides={"cpu_pct": None}
            )
            res = gate.verify_step_from_raw(step_dir, run_dir / "manifest.json", calib_path)
            self.assertEqual(res["verdict"], "INCONCLUSIVE_MISSING_EVIDENCE")

    def test_per_bucket_drift_caught_even_when_total_sum_matches(self):
        with tempfile.TemporaryDirectory() as td:
            run_dir, manifest = self._setup_prepared_run(Path(td))
            drifted = {b: gate.STOCK_PER_BUCKET - 2 for b in range(gate.BUCKET_COUNT)}
            drifted[0] -= 1
            drifted[1] += 1
            step_dir, calib_path = self._populate_clean_step(
                run_dir, manifest, bucket_override=drifted
            )
            res = gate.verify_step_from_raw(step_dir, run_dir / "manifest.json", calib_path)
            self.assertEqual(res["verdict"], "FAIL_CONSISTENCY")
            self.assertTrue(any("per_bucket_conservation_failed" in r for r in res["reasons"]))

    def test_client_saturation_and_summarize_lower_bound_only(self):
        with tempfile.TemporaryDirectory() as td:
            run_dir, manifest = self._setup_prepared_run(Path(td))
            s1_dir, calib_path = self._populate_clean_step(run_dir, manifest, step_name="step_1", target_qps=32.0)
            r1 = gate.verify_step_from_raw(s1_dir, run_dir / "manifest.json", calib_path)
            self.assertEqual(r1["verdict"], "SAFE")

            s2_dir, _ = self._populate_clean_step(
                run_dir, manifest, step_name="step_2", target_qps=32.0, client_overrides={"cpu_pct": 88.0}
            )
            r2 = gate.verify_step_from_raw(s2_dir, run_dir / "manifest.json", calib_path)
            self.assertEqual(r2["verdict"], "INVALID_CLIENT_SATURATED")
            self.assertTrue(r2["should_stop_ladder"])

            summary = gate.summarize_ladder([r1, r2], manifest=manifest)
            self.assertTrue(summary["verified_lower_bound_only"])
            self.assertEqual(summary["verified_lower_bound_qps"], 32.0)
            self.assertEqual(summary["stop_verdict"], "INVALID_CLIENT_SATURATED")

    def test_injection_backlog_slope_triggers_server_saturation(self):
        with tempfile.TemporaryDirectory() as td:
            run_dir, manifest = self._setup_prepared_run(Path(td))
            rising = [
                {"t_sec": 0.0, "db_orders": 0, "mq_ready": 0, "mq_unacked": 0, "db_cpu_pct": 92.0},
                {"t_sec": 1.0, "db_orders": 10, "mq_ready": 800, "mq_unacked": 100, "db_cpu_pct": 95.0},
                {"t_sec": 2.0, "db_orders": 20, "mq_ready": 1700, "mq_unacked": 150, "db_cpu_pct": 96.0},
            ]
            step_dir, calib_path = self._populate_clean_step(
                run_dir, manifest, samples_override=rising, drain_sec=5.0
            )
            res = gate.verify_step_from_raw(step_dir, run_dir / "manifest.json", calib_path)
            self.assertEqual(res["verdict"], "SATURATED")
            self.assertEqual(res["bottleneck_clue"], "DB_CPU_OR_IO_CLUE")
            self.assertTrue(res["should_stop_ladder"])


if __name__ == "__main__":
    unittest.main()
