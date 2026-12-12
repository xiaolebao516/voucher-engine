"""Offline unit tests for E0 legacy-main-86dbf35e version-aware reconciliation."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

BENCH_DIR = Path(__file__).resolve().parent
if str(BENCH_DIR) not in sys.path:
    sys.path.insert(0, str(BENCH_DIR))

import openloop_capacity_gate as gate
import test_openloop_capacity_gate as base_tests


LEGACY_SHA = "86dbf35e314dcd4e128261acd76de47263ad03f4"


def _legacy_db_tsv(
    project: str,
    orders: list[tuple[str, int, int, int, int]],
    *,
    consume: int,
    lm_total: int,
    lm_pending: int = 0,
    lm_sent: int | None = None,
    lm_failed: int = 0,
    lm_other: int = 0,
    include_lm_breakdown: bool = True,
) -> str:
    if lm_sent is None:
        lm_sent = lm_total - lm_pending - lm_failed - lm_other
    buckets = {b: gate.STOCK_PER_BUCKET for b in range(gate.BUCKET_COUNT)}
    for _, _, _, b, _ in orders:
        buckets[b] -= 1
    lines = [f"marker\t{project}"]
    for b in range(gate.BUCKET_COUNT):
        lines.append(f"bucket\t{b}\t{buckets[b]}")
    for oid, uid, vid, b, st in orders:
        lines.append(f"order\t{oid}\t{uid}\t{vid}\t{b}\t{st}")
    lines.append(f"pending\t{lm_total}")
    lines.append(f"consume\t{consume}")
    if include_lm_breakdown:
        lines.append(f"local_msg_total\t{lm_total}")
        lines.append(f"local_msg_pending\t{lm_pending}")
        lines.append(f"local_msg_sent\t{lm_sent}")
        lines.append(f"local_msg_failed\t{lm_failed}")
        lines.append(f"local_msg_other\t{lm_other}")
    return "\n".join(lines) + "\n"


def _legacy_mq_json(delay_messages: int, *, delay_unacked: int = 0, create_unacked: int = 0) -> dict:
    out = {
        q: {"messages_ready": 0, "messages_unacknowledged": 0, "messages": 0, "consumers": 0}
        for q in gate.REQUIRED_QUEUES
    }
    out["order.create.queue"]["consumers"] = 4
    out["order.create.queue"]["messages_unacknowledged"] = create_unacked
    out["order.create.queue"]["messages"] = create_unacked
    out[gate.DELAY_QUEUE] = {
        "messages_ready": max(0, delay_messages - delay_unacked),
        "messages_unacknowledged": delay_unacked,
        "messages": delay_messages,
        "consumers": 0,
    }
    return out


class LegacyMain86dbf35eReconcileTests(unittest.TestCase):
    def _prep_legacy_dir(self, td: str, name: str = "e0_run") -> tuple[Path, dict]:
        tmp = Path(td)
        jar = tmp / "legacy.jar"
        jar.write_bytes(b"legacy-86dbf35e-jar")
        init_sql = tmp / "init.sql"
        init_sql.write_text("CREATE DATABASE voucher_engine;\nUSE voucher_engine;\n", encoding="utf-8")
        run_dir = tmp / name
        manifest = gate.prepare_run_dir(
            run_dir=run_dir,
            project="ve-cap-openloop-e0-legacy-01",
            arm="e0_main_86dbf35e",
            business_sha=LEGACY_SHA,
            jar_path=jar,
            init_sql_path=init_sql,
            batch_size=1,
            consumers=4,
            prefetch=500,
            reconcile_profile=gate.RECONCILE_PROFILE_LEGACY_86DBF35E,
        )
        return run_dir, manifest

    def test_legacy_prepare_uses_spring_simple_prefetch_and_rejects_batch_gt_1(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            run_dir, manifest = self._prep_legacy_dir(td)
            self.assertEqual(manifest["reconcile_profile"], gate.RECONCILE_PROFILE_LEGACY_86DBF35E)
            compose = json.loads((run_dir / "compose.json").read_text(encoding="utf-8"))
            app_env = compose["services"]["app"]["environment"]
            self.assertEqual(app_env["SECKILL_RATE_LIMIT_ENABLED"], "false")
            self.assertEqual(app_env["SECKILL_ORDER_CONSUMER_CONCURRENCY"], "4")
            self.assertEqual(app_env["SPRING_RABBITMQ_LISTENER_SIMPLE_PREFETCH"], "500")
            self.assertNotIn("SECKILL_ORDER_CONSUMER_BATCH_SIZE", app_env)
            self.assertNotIn("SECKILL_ORDER_CONSUMER_PREFETCH", app_env)
            self.assertNotIn("SECKILL_ORDER_CONSUMER_RECEIVE_TIMEOUT_MS", app_env)

            db_audit_cmd = " ".join(compose["services"]["db-audit"]["entrypoint"])
            self.assertIn("local_msg_total", db_audit_cmd)
            self.assertIn("WHERE status=0", db_audit_cmd)
            self.assertIn("WHERE status=1", db_audit_cmd)
            self.assertIn("WHERE status=2", db_audit_cmd)

            # Distinct fingerprint from P0 even with same batch=1/consumers=4/prefetch=500
            p0_manifest = gate.prepare_run_dir(
                run_dir=Path(td) / "p0_run",
                project="ve-cap-openloop-p0-01",
                arm="e0_main_86dbf35e",
                business_sha=LEGACY_SHA,
                jar_path=Path(td) / "legacy.jar",
                init_sql_path=Path(td) / "init.sql",
                batch_size=1,
                consumers=4,
                prefetch=500,
                reconcile_profile=gate.RECONCILE_PROFILE_P0,
            )
            self.assertNotEqual(manifest["config_fingerprint"], p0_manifest["config_fingerprint"])

            # Fail-closed when batch_size != 1 for single-message legacy consumer
            with self.assertRaises(ValueError):
                gate.build_isolated_compose_spec(
                    project="ve-cap-openloop-e0-bad-01",
                    batch_size=250,
                    consumers=4,
                    prefetch=500,
                    reconcile_profile=gate.RECONCILE_PROFILE_LEGACY_86DBF35E,
                )

    def _build_legacy_step(
        self,
        run_dir: Path,
        manifest: dict,
        *,
        after_consume: int | None = None,
        after_lm_pending: int = 0,
        after_lm_sent: int | None = None,
        after_delay_msgs: int | None = None,
        after_create_unacked: int = 0,
        include_after_lm_breakdown: bool = True,
    ) -> dict:
        calib_dir = run_dir / "out" / "calib"
        calib_dir.mkdir(parents=True, exist_ok=True)
        for p in range(4):
            (calib_dir / f"client_p{p}.json").write_text(
                json.dumps(
                    base_tests._make_client_report(
                        "null-calib",
                        p,
                        target_qps=125.0,
                        duration_sec=10.0,
                        n_orders=1250,
                        user_base=50_000_000 + p * gate.WORKER_UID_STRIDE,
                    )
                ),
                encoding="utf-8",
            )
        calib_res = gate.run_calib_gate(calib_dir, run_dir / "manifest.json")
        self.assertEqual(calib_res["verdict"], "PASS", calib_res)

        step_dir = run_dir / "out" / "step_500"
        step_dir.mkdir(parents=True, exist_ok=True)
        (step_dir / "environment.json").write_text(
            json.dumps(base_tests._make_env_json(manifest)), encoding="utf-8"
        )

        # Warmup baseline: 16 orders (50M offset)
        warm_orders = [
            (str(9000 + i), 50_000_000 + (i % 4) * gate.WORKER_UID_STRIDE + i // 4, 1, i % 16, 0)
            for i in range(16)
        ]
        # Formal step: 40 orders (60M offset, 10 per worker over 2s -> 20 QPS synthetic fast test)
        formal_orders = []
        for p in range(4):
            lines = []
            for j in range(10):
                idx = p * 10 + j
                oid = str(10_000 + idx)
                uid = 60_000_000 + p * gate.WORKER_UID_STRIDE + j
                formal_orders.append((oid, uid, 1, idx % 16, 0))
                lines.append(f"{oid}\t{uid}\n")
            (step_dir / f"confirmed_p{p}.txt").write_text("".join(lines), encoding="utf-8")
            (step_dir / f"uncertain_p{p}.txt").write_text("", encoding="utf-8")
            (step_dir / f"failed_p{p}.txt").write_text("", encoding="utf-8")
            rep = base_tests._make_client_report(
                "seckill",
                p,
                target_qps=5.0,
                duration_sec=2.0,
                n_orders=10,
                user_base=60_000_000 + p * gate.WORKER_UID_STRIDE,
            )
            rep["user_base_offset"] = 60_000_000
            (step_dir / f"client_p{p}.json").write_text(json.dumps(rep), encoding="utf-8")

        all_orders = warm_orders + formal_orders
        total = len(all_orders)  # 56

        (step_dir / "before-db.tsv").write_text(
            _legacy_db_tsv(manifest["project"], warm_orders, consume=16, lm_total=16),
            encoding="utf-8",
        )
        (step_dir / "before-redis.tsv").write_text(
            "stock\t999984\naof\tyes\nmaxmemory\t268435456\npolicy\tnoeviction\nrefund\t0\nusers\n"
            + "\n".join(str(u) for _, u, _, _, _ in warm_orders)
            + "\n",
            encoding="utf-8",
        )
        (step_dir / "before-mq.json").write_text(
            json.dumps(_legacy_mq_json(16)), encoding="utf-8"
        )
        (step_dir / "before-metrics.tsv").write_text(
            base_tests._make_metrics_tsv(questions=100, tx=10), encoding="utf-8"
        )

        bg = gate.run_before_gate(
            step_dir,
            run_dir / "manifest.json",
            allow_warm_baseline=True,
            user_base_offset=60_000_000,
        )
        self.assertEqual(bg["verdict"], "PASS", bg)

        (step_dir / "after-db.tsv").write_text(
            _legacy_db_tsv(
                manifest["project"],
                all_orders,
                consume=total if after_consume is None else after_consume,
                lm_total=total,
                lm_pending=after_lm_pending,
                lm_sent=after_lm_sent,
                include_lm_breakdown=include_after_lm_breakdown,
            ),
            encoding="utf-8",
        )
        (step_dir / "after-redis.tsv").write_text(
            "stock\t999944\naof\tyes\nmaxmemory\t268435456\npolicy\tnoeviction\nrefund\t0\nusers\n"
            + "\n".join(str(u) for _, u, _, _, _ in all_orders)
            + "\n",
            encoding="utf-8",
        )
        (step_dir / "after-mq.json").write_text(
            json.dumps(
                _legacy_mq_json(
                    total if after_delay_msgs is None else after_delay_msgs,
                    create_unacked=after_create_unacked,
                )
            ),
            encoding="utf-8",
        )
        (step_dir / "after-metrics.tsv").write_text(
            base_tests._make_metrics_tsv(questions=420, tx=90), encoding="utf-8"
        )

        t0 = base_tests.BASE_WINDOW_MS
        host0 = t0
        origin = "10000000000"

        def mk_stamp(us: int) -> dict:
            return {
                "origin_ns": origin,
                "t_us": us,
                "host_us": us,
                "wall_ms": t0 + us // 1000,
                "host_wall_ms": host0 + us // 1000,
                "rtt_us": 500,
            }

        def mk_row(t_us: int, db_cnt: int, mq_r: int, mq_u: int, delay_m: int) -> dict:
            db_s, db_e = t_us, t_us + 2000
            mq_s, mq_e = t_us + 5000, t_us + 7000
            return {
                "db_read_start_us": db_s,
                "db_read_end_us": db_e,
                "db_read_start_epoch_ms": host0 + db_s // 1000,
                "db_read_end_epoch_ms": host0 + db_e // 1000,
                "db_read_latency_ms": 2.0,
                "db_stamp": mk_stamp(db_e + 1000),
                "db_orders": db_cnt,
                "mq_read_start_us": mq_s,
                "mq_read_end_us": mq_e,
                "mq_read_start_epoch_ms": host0 + mq_s // 1000,
                "mq_read_end_epoch_ms": host0 + mq_e // 1000,
                "mq_read_latency_ms": 2.0,
                "mq_stamp": mk_stamp(mq_e + 1000),
                "mq_ready": mq_r,
                "mq_unacked": mq_u,
                "mq_messages": mq_r + mq_u,
                "delay_queue_ready": delay_m,
                "delay_queue_unacked": 0,
                "delay_queue_messages": delay_m,
                "ts_epoch_ms": host0 + db_e // 1000,
                "t_sec": (db_e + 1000) / 1e6,
            }

        inject_rows = [
            mk_row(200_000, 20, 0, 0, 20),
            mk_row(1_000_000, 36, 0, 0, 36),
            mk_row(1_850_000, 56, 0, 0, 56),
        ]
        drain_rows = [mk_row(2_300_000, 56, 0, 0, 56)]
        (step_dir / "inject_samples.jsonl").write_text(
            "\n".join(json.dumps(r) for r in inject_rows) + "\n", encoding="utf-8"
        )
        (step_dir / "drain_samples.jsonl").write_text(
            "\n".join(json.dumps(r) for r in drain_rows) + "\n", encoding="utf-8"
        )
        timing = {
            "window_start_epoch_ms": t0,
            "window_end_epoch_ms": t0 + 2000,
            "inject_sec": 2.0,
            "orders_at_inject_end": 40,
            "host_zero_epoch_ms": host0,
            "anchor": mk_stamp(0),
            "joined": mk_stamp(2_100_000),
            "settled": True,
            "persisted_at_drain_end": 40,
            "drain_end_epoch_ms": drain_rows[-1]["mq_stamp"]["wall_ms"],
            "drain_sec": (drain_rows[-1]["mq_stamp"]["t_us"] - 2_000_000) / 1e6,
            "verified": mk_stamp(2_500_000),
            "verify_wait_sec": 0.5,
        }
        (step_dir / "timing.json").write_text(json.dumps(timing), encoding="utf-8")

        return gate.verify_step_from_raw(
            step_dir, run_dir / "manifest.json", calib_dir / "calib_verdict.json"
        )

    def test_legacy_warm_baseline_and_formal_step_end_to_end_pass(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            run_dir, manifest = self._prep_legacy_dir(td)
            res = self._build_legacy_step(run_dir, manifest)
            self.assertEqual(res["verdict"], "SAFE", res)
            self.assertEqual(res["reconcile_profile"], gate.RECONCILE_PROFILE_LEGACY_86DBF35E)
            self.assertFalse(res["reconciliation"]["all_six_queues_settled"])
            self.assertTrue(res["reconciliation"]["non_delay_five_queues_settled"])
            self.assertTrue(res["reconciliation"]["delay_queue_1to1_match"])
            self.assertTrue(res["reconciliation"]["consume_log_1to1_match"])
            self.assertTrue(res["reconciliation"]["local_message_sent_1to1_match"])
            self.assertEqual(res["backlog"]["delay_queue_scheduled_messages"], 56)
            self.assertIn("five_non_delay_queues", res["backlog"]["drain_basis"])

    def test_legacy_fails_closed_on_pending_outbox_delay_purge_or_consume_gap(self) -> None:
        cases = [
            ("pending_outbox", {"after_lm_pending": 1, "after_lm_sent": 55}),
            ("delay_queue_purged", {"after_delay_msgs": 0}),
            ("consume_log_short", {"after_consume": 55}),
            ("non_delay_unacked", {"after_create_unacked": 1}),
            ("missing_lm_breakdown", {"include_after_lm_breakdown": False}),
        ]
        for label, kwargs in cases:
            with self.subTest(case=label), tempfile.TemporaryDirectory() as td:
                run_dir, manifest = self._prep_legacy_dir(td, name=f"run_{label}")
                res = self._build_legacy_step(run_dir, manifest, **kwargs)
                self.assertEqual(res["verdict"], "FAIL_CONSISTENCY", (label, res))

    def test_summarize_refuses_mixing_p0_and_legacy_profiles(self) -> None:
        with self.assertRaises(ValueError):
            gate.summarize_ladder([
                {"verdict": "SAFE", "reconcile_profile": "p0", "rates": {"planned_qps": 500, "accepted_qps": 500, "inject_persisted_tps": 500}},
                {"verdict": "SAFE", "reconcile_profile": "legacy-main-86dbf35e", "rates": {"planned_qps": 500, "accepted_qps": 500, "inject_persisted_tps": 500}},
            ])


if __name__ == "__main__":
    unittest.main()
