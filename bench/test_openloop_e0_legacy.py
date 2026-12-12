"""Offline unit tests for E0 legacy-main-86dbf35e version-aware reconciliation.

Note: These are offline synthetic unit tests (using guest-clock test fixtures)
to verify fail-closed profile binding, per-order consume_log/local_message
reconciliation, and strict RabbitMQ count validation. They do not replace real
Windows QPC integration or live single-order smoke verification.
"""

from __future__ import annotations

import hashlib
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


LEGACY_SHA = gate.LEGACY_MAIN_86DBF35E_SHA
P0_SHA = "a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf"


def _sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def _legacy_db_tsv(
    project: str,
    orders: list[tuple[str, int, int, int, int]],
    *,
    consume_rows: list[tuple[str, str]] | None = None,
    local_msg_rows: list[tuple[str, str, int, str, str, str]] | None = None,
    lm_pending: int | None = None,
    lm_sent: int | None = None,
    lm_failed: int = 0,
    lm_other: int = 0,
    include_lm_breakdown: bool = True,
) -> str:
    if consume_rows is None:
        consume_rows = [(oid, gate.LEGACY_CONSUME_BIZ_TYPE) for oid, _, _, _, _ in orders]
    if local_msg_rows is None:
        local_msg_rows = [
            (oid, gate.LEGACY_LOCAL_MSG_BIZ_TYPE, 1, gate.LEGACY_DELAY_EXCHANGE, gate.LEGACY_DELAY_ROUTING_KEY, oid)
            for oid, _, _, _, _ in orders
        ]
    lm_total = len(local_msg_rows)
    if lm_pending is None:
        lm_pending = sum(1 for r in local_msg_rows if r[2] == 0)
    if lm_sent is None:
        lm_sent = sum(1 for r in local_msg_rows if r[2] == 1)

    buckets = {b: gate.STOCK_PER_BUCKET for b in range(gate.BUCKET_COUNT)}
    for _, _, _, b, _ in orders:
        buckets[b] -= 1
    lines = [f"marker\t{project}"]
    for b in range(gate.BUCKET_COUNT):
        lines.append(f"bucket\t{b}\t{buckets[b]}")
    for oid, uid, vid, b, st in orders:
        lines.append(f"order\t{oid}\t{uid}\t{vid}\t{b}\t{st}")
    lines.append(f"pending\t{lm_total}")
    lines.append(f"consume\t{len(consume_rows)}")
    if include_lm_breakdown:
        lines.append(f"local_msg_total\t{lm_total}")
        lines.append(f"local_msg_pending\t{lm_pending}")
        lines.append(f"local_msg_sent\t{lm_sent}")
        lines.append(f"local_msg_failed\t{lm_failed}")
        lines.append(f"local_msg_other\t{lm_other}")
    for mid, bt in consume_rows:
        lines.append(f"consume_row\t{mid}\t{bt}")
    for bid, bt, st, exch, rkey, pl in local_msg_rows:
        lines.append(f"local_msg_row\t{bid}\t{bt}\t{st}\t{exch}\t{rkey}\t{pl}")
    return "\n".join(lines) + "\n"


def _legacy_mq_json(
    delay_messages: int,
    *,
    delay_ready: int | None = None,
    delay_unacked: int = 0,
    create_unacked: int = 0,
    drop_field: tuple[str, str] | None = None,
) -> dict:
    out = {
        q: {"messages_ready": 0, "messages_unacknowledged": 0, "messages": 0, "consumers": 0}
        for q in gate.REQUIRED_QUEUES
    }
    out["order.create.queue"]["consumers"] = 4
    out["order.create.queue"]["messages_unacknowledged"] = create_unacked
    out["order.create.queue"]["messages"] = create_unacked
    out[gate.DELAY_QUEUE] = {
        "messages_ready": (max(0, delay_messages - delay_unacked) if delay_ready is None else delay_ready),
        "messages_unacknowledged": delay_unacked,
        "messages": delay_messages,
        "consumers": 0,
    }
    if drop_field is not None:
        qname, fname = drop_field
        out[qname].pop(fname, None)
    return out


def _legacy_env_json(manifest: dict, **overrides) -> dict:
    env = base_tests._make_env_json(manifest)
    env.update({
        "reconcile_profile": gate.RECONCILE_PROFILE_LEGACY_86DBF35E,
        "init_sql_sha256": manifest["init_sql_sha256"],
        "schema_sql_sha256": manifest["schema_sql_sha256"],
        "jar_build_source": manifest["jar_build_source"],
        "mounted_jar_sha256": manifest["jar_sha256"],
        "mounted_schema_sql_sha256": manifest["schema_sql_sha256"],
    })
    env.update(overrides)
    return env


class LegacyMain86dbf35eReconcileTests(unittest.TestCase):
    def _prep_legacy_dir(self, td: str, name: str = "e0_run") -> tuple[Path, dict]:
        tmp = Path(td)
        jar = tmp / "legacy.jar"
        jar_bytes = b"legacy-86dbf35e-clean-build-jar"
        jar.write_bytes(jar_bytes)
        init_sql = tmp / "init.sql"
        sql_bytes = b"CREATE DATABASE voucher_engine;\nUSE voucher_engine;\n"
        init_sql.write_bytes(sql_bytes)
        run_dir = tmp / name
        manifest = gate.prepare_run_dir(
            run_dir=run_dir,
            project="ve-cap-openloop-e0-legacy-01",
            arm="e0_main_86dbf35e",
            business_sha=LEGACY_SHA,
            jar_path=jar,
            init_sql_path=init_sql,
            expected_jar_sha256=_sha256_bytes(jar_bytes),
            expected_init_sql_sha256=_sha256_bytes(sql_bytes),
            jar_build_source="git-clean-build:86dbf35e314dcd4e128261acd76de47263ad03f4",
            batch_size=1,
            consumers=4,
            prefetch=500,
            reconcile_profile=gate.RECONCILE_PROFILE_LEGACY_86DBF35E,
        )
        return run_dir, manifest

    def test_legacy_prepare_bidirectional_binding_and_mandatory_digests(self) -> None:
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
            self.assertIn("consume_row", db_audit_cmd)
            self.assertIn("local_msg_row", db_audit_cmd)
            self.assertIn("WHERE status=1", db_audit_cmd)

            jar = Path(td) / "legacy.jar"
            init_sql = Path(td) / "init.sql"
            jar_sha = gate.sha256_file(jar)
            sql_sha = gate.sha256_file(init_sql)

            # 1. Bidirectional: legacy SHA cannot select p0 profile
            with self.assertRaises(ValueError):
                gate.prepare_run_dir(
                    run_dir=Path(td) / "bad_p0_with_legacy_sha",
                    project="ve-cap-openloop-bad-01",
                    arm="bad",
                    business_sha=LEGACY_SHA,
                    jar_path=jar,
                    init_sql_path=init_sql,
                    batch_size=1,
                    consumers=4,
                    prefetch=500,
                    reconcile_profile=gate.RECONCILE_PROFILE_P0,
                )

            # 2. Bidirectional: non-legacy SHA cannot select legacy-main-86dbf35e profile
            with self.assertRaises(ValueError):
                gate.prepare_run_dir(
                    run_dir=Path(td) / "bad_legacy_with_p0_sha",
                    project="ve-cap-openloop-bad-02",
                    arm="bad",
                    business_sha=P0_SHA,
                    jar_path=jar,
                    init_sql_path=init_sql,
                    expected_jar_sha256=jar_sha,
                    expected_init_sql_sha256=sql_sha,
                    jar_build_source="git-clean-build:a3f5c490",
                    batch_size=1,
                    consumers=4,
                    prefetch=500,
                    reconcile_profile=gate.RECONCILE_PROFILE_LEGACY_86DBF35E,
                )

            # 3. Missing mandatory pre-verified digests / build provenance rejected
            for missing_kw in (
                {"expected_jar_sha256": None, "expected_init_sql_sha256": sql_sha, "jar_build_source": "clean"},
                {"expected_jar_sha256": jar_sha, "expected_init_sql_sha256": None, "jar_build_source": "clean"},
                {"expected_jar_sha256": jar_sha, "expected_init_sql_sha256": sql_sha, "jar_build_source": None},
            ):
                with self.assertRaises(ValueError):
                    gate.prepare_run_dir(
                        run_dir=Path(td) / f"bad_missing_{len(str(missing_kw))}",
                        project="ve-cap-openloop-bad-03",
                        arm="bad",
                        business_sha=LEGACY_SHA,
                        jar_path=jar,
                        init_sql_path=init_sql,
                        batch_size=1,
                        consumers=4,
                        prefetch=500,
                        reconcile_profile=gate.RECONCILE_PROFILE_LEGACY_86DBF35E,
                        **missing_kw,
                    )

            # 4. batch_size != 1 rejected
            with self.assertRaises(ValueError):
                gate.build_isolated_compose_spec(
                    project="ve-cap-openloop-e0-bad-04",
                    batch_size=250,
                    consumers=4,
                    prefetch=500,
                    reconcile_profile=gate.RECONCILE_PROFILE_LEGACY_86DBF35E,
                )

            # 5. Tampered manifest rejected at calib-gate
            bad_manifest = dict(manifest, business_sha=P0_SHA)
            bad_m_path = Path(td) / "tampered_manifest.json"
            bad_m_path.write_text(json.dumps(bad_manifest), encoding="utf-8")
            cg = gate.run_calib_gate(run_dir / "out", bad_m_path, write=False)
            self.assertEqual(cg["verdict"], "INCONCLUSIVE_MISSING_EVIDENCE", cg)

    def _build_legacy_step(
        self,
        run_dir: Path,
        manifest: dict,
        *,
        after_consume_rows: list[tuple[str, str]] | None = None,
        after_local_msg_rows: list[tuple[str, str, int, str, str, str]] | None = None,
        after_delay_msgs: int | None = None,
        after_delay_ready: int | None = None,
        after_create_unacked: int = 0,
        after_mq_drop_field: tuple[str, str] | None = None,
        drain_delay_ready: int | None = None,
        include_after_lm_breakdown: bool = True,
        env_overrides: dict | None = None,
        expect_before_pass: bool = True,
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
            json.dumps(_legacy_env_json(manifest, **(env_overrides or {}))), encoding="utf-8"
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
            _legacy_db_tsv(manifest["project"], warm_orders),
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
        if not expect_before_pass:
            return bg
        self.assertEqual(bg["verdict"], "PASS", bg)

        (step_dir / "after-db.tsv").write_text(
            _legacy_db_tsv(
                manifest["project"],
                all_orders,
                consume_rows=after_consume_rows,
                local_msg_rows=after_local_msg_rows,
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
                    delay_ready=after_delay_ready,
                    create_unacked=after_create_unacked,
                    drop_field=after_mq_drop_field,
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

        def mk_row(t_us: int, db_cnt: int, mq_r: int, mq_u: int, delay_m: int, delay_r: int | None = None) -> dict:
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
                "delay_queue_ready": delay_m if delay_r is None else delay_r,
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
        drain_rows = [mk_row(2_300_000, 56, 0, 0, 56, delay_r=drain_delay_ready)]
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
            self.assertTrue(res["reconciliation"]["delay_queue_count_match"])
            self.assertNotIn("delay_queue_1to1_match", res["reconciliation"])
            self.assertIn("does_not_prove_message_body_identity", res["reconciliation"]["delay_queue_count_only_note"])
            self.assertTrue(res["reconciliation"]["consume_log_1to1_match"])
            self.assertTrue(res["reconciliation"]["local_message_sent_1to1_match"])
            self.assertEqual(res["backlog"]["delay_queue_scheduled_ready"], 56)
            self.assertEqual(res["backlog"]["delay_queue_scheduled_messages"], 56)
            self.assertIn("sampling_upper_bound_only", res["backlog"]["order_chain_drain_note"])

    def test_legacy_fails_closed_on_mounted_artifact_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            run_dir, manifest = self._prep_legacy_dir(td)
            bg = self._build_legacy_step(
                run_dir,
                manifest,
                env_overrides={"mounted_jar_sha256": "0" * 64},
                expect_before_pass=False,
            )
            self.assertEqual(bg["verdict"], "FAIL_BEFORE_GATE", bg)
            self.assertTrue(any("mounted_jar_sha256" in r for r in bg["reasons"]), bg["reasons"])

    def test_legacy_fails_closed_on_same_count_wrong_identity_or_fields(self) -> None:
        all_ids = [str(9000 + i) for i in range(16)] + [str(10_000 + i) for i in range(40)]
        good_c = [(oid, gate.LEGACY_CONSUME_BIZ_TYPE) for oid in all_ids]
        good_lm = [
            (oid, gate.LEGACY_LOCAL_MSG_BIZ_TYPE, 1, gate.LEGACY_DELAY_EXCHANGE, gate.LEGACY_DELAY_ROUTING_KEY, oid)
            for oid in all_ids
        ]

        bad_c_id = list(good_c)
        bad_c_id[-1] = ("999999", gate.LEGACY_CONSUME_BIZ_TYPE)

        bad_c_type = list(good_c)
        bad_c_type[-1] = (all_ids[-1], "WRONG_BIZ_TYPE")

        bad_lm_id = list(good_lm)
        bad_lm_id[-1] = ("999999", gate.LEGACY_LOCAL_MSG_BIZ_TYPE, 1, gate.LEGACY_DELAY_EXCHANGE, gate.LEGACY_DELAY_ROUTING_KEY, "999999")

        bad_lm_route = list(good_lm)
        bad_lm_route[-1] = (all_ids[-1], gate.LEGACY_LOCAL_MSG_BIZ_TYPE, 1, gate.LEGACY_DELAY_EXCHANGE, "wrong.routing.key", all_ids[-1])

        bad_lm_payload = list(good_lm)
        bad_lm_payload[-1] = (all_ids[-1], gate.LEGACY_LOCAL_MSG_BIZ_TYPE, 1, gate.LEGACY_DELAY_EXCHANGE, gate.LEGACY_DELAY_ROUTING_KEY, "wrong-payload")

        bad_lm_pending = list(good_lm)
        bad_lm_pending[-1] = (all_ids[-1], gate.LEGACY_LOCAL_MSG_BIZ_TYPE, 0, gate.LEGACY_DELAY_EXCHANGE, gate.LEGACY_DELAY_ROUTING_KEY, all_ids[-1])

        cases = [
            ("same_count_wrong_consume_msg_id", {"after_consume_rows": bad_c_id}),
            ("same_count_wrong_consume_biz_type", {"after_consume_rows": bad_c_type}),
            ("same_count_wrong_local_msg_biz_id", {"after_local_msg_rows": bad_lm_id}),
            ("same_count_wrong_local_msg_routing_key", {"after_local_msg_rows": bad_lm_route}),
            ("same_count_wrong_local_msg_payload", {"after_local_msg_rows": bad_lm_payload}),
            ("same_count_pending_outbox_status0", {"after_local_msg_rows": bad_lm_pending}),
            ("missing_lm_breakdown", {"include_after_lm_breakdown": False}),
        ]
        for label, kwargs in cases:
            with self.subTest(case=label), tempfile.TemporaryDirectory() as td:
                run_dir, manifest = self._prep_legacy_dir(td, name=f"run_{label}")
                res = self._build_legacy_step(run_dir, manifest, **kwargs)
                self.assertEqual(res["verdict"], "FAIL_CONSISTENCY", (label, res))

    def test_legacy_fails_closed_on_missing_mq_fields_or_delay_ready_mismatch(self) -> None:
        cases = [
            ("missing_delay_ready_field", {"after_mq_drop_field": (gate.DELAY_QUEUE, "messages_ready")}, "INCONCLUSIVE_MISSING_EVIDENCE"),
            ("missing_create_unacked_field", {"after_mq_drop_field": ("order.create.queue", "messages_unacknowledged")}, "INCONCLUSIVE_MISSING_EVIDENCE"),
            ("delay_ready_mismatch_messages", {"after_delay_msgs": 56, "after_delay_ready": 55}, "FAIL_CONSISTENCY"),
            ("delay_queue_purged", {"after_delay_msgs": 0, "after_delay_ready": 0}, "FAIL_CONSISTENCY"),
            ("non_delay_unacked", {"after_create_unacked": 1}, "FAIL_CONSISTENCY"),
            ("drain_sample_delay_ready_short", {"drain_delay_ready": 55}, "INCONCLUSIVE_MISSING_EVIDENCE"),
        ]
        for label, kwargs, expected_verdict in cases:
            with self.subTest(case=label), tempfile.TemporaryDirectory() as td:
                run_dir, manifest = self._prep_legacy_dir(td, name=f"run_{label}")
                res = self._build_legacy_step(run_dir, manifest, **kwargs)
                self.assertEqual(res["verdict"], expected_verdict, (label, res))

    def test_summarize_refuses_mixing_p0_and_legacy_profiles(self) -> None:
        with self.assertRaises(ValueError):
            gate.summarize_ladder([
                {"verdict": "SAFE", "reconcile_profile": "p0", "rates": {"planned_qps": 500, "accepted_qps": 500, "inject_persisted_tps": 500}},
                {"verdict": "SAFE", "reconcile_profile": "legacy-main-86dbf35e", "rates": {"planned_qps": 500, "accepted_qps": 500, "inject_persisted_tps": 500}},
            ])


    def test_collect_live_environment_probes_actual_mount_paths(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            run_dir, manifest = self._prep_legacy_dir(td, name="run_live_env_probe")
            recorded_cmds: list[list[str]] = []
            jar_sha = manifest["jar_sha256"]
            schema_sha = manifest["schema_sql_sha256"]
            cid_map = {
                "mysql": "cid-mysql",
                "redis": "cid-redis",
                "rabbitmq": "cid-rabbit",
                "app": "cid-app",
                "null-server": "cid-null",
            }
            img_map = {
                "cid-mysql": "sha256:" + gate.PINNED_IMAGES["mysql"],
                "cid-redis": "sha256:" + gate.PINNED_IMAGES["redis"],
                "cid-rabbit": "sha256:" + gate.PINNED_IMAGES["rabbitmq"],
                "cid-app": "sha256:" + gate.PINNED_IMAGES["app"],
                "cid-null": "sha256:" + "d" * 64,
            }

            import subprocess

            def fake_runner(cmd: list[str], cwd: Path):
                recorded_cmds.append(list(cmd))
                def _ok(out: str) -> subprocess.CompletedProcess:
                    return subprocess.CompletedProcess(cmd, 0, out, "")
                if cmd[:2] == ["docker", "compose"] and "ps" in cmd and "-q" in cmd:
                    svc = cmd[-1]
                    return _ok(cid_map[svc] + "\n")
                if cmd[:3] == ["docker", "image", "inspect"]:
                    return _ok("sha256:" + gate.PINNED_IMAGES["python"] + "\n")
                if cmd[:2] == ["docker", "inspect"]:
                    target = cmd[-1]
                    if target in img_map:
                        obj = [{
                            "Image": img_map[target],
                            "Config": {
                                "Labels": {"com.docker.compose.project": manifest["project"]},
                                "Env": ["TZ=Asia/Shanghai"],
                            },
                            "NetworkSettings": {"Ports": {}},
                        }]
                        return _ok(json.dumps(obj))
                    return _ok("sha256:" + gate.PINNED_IMAGES["python"] + "\n")
                if cmd[:3] == ["docker", "exec", "cid-app"] and cmd[3:] == ["sha256sum", "/app/app.jar"]:
                    return _ok(f"{jar_sha}  /app/app.jar\n")
                if cmd[:3] == ["docker", "exec", "cid-mysql"] and cmd[3:] == ["sha256sum", "/docker-entrypoint-initdb.d/01-cap.sql"]:
                    return _ok(f"{schema_sha}  /docker-entrypoint-initdb.d/01-cap.sql\n")
                raise AssertionError(f"unexpected command: {cmd}")

            before_metrics = (
                "server\t8.0.46\t1\t1\tREPEATABLE-READ\t+08:00\n"
                "instrument\ttransaction\tYES\tYES\n"
                "consumer\tglobal_instrumentation\tYES\n"
                "consumer\tthread_instrumentation\tYES\n"
                "consumer\tevents_transactions_current\tYES\n"
                "app_session\t1\ttransaction_isolation\tREPEATABLE-READ\n"
                "questions\t100\t1\n"
                "transactions\t20\t1\n"
            )
            env_out = gate._collect_live_environment(run_dir, manifest, before_metrics, cmd_runner=fake_runner)
            self.assertEqual(env_out["mounted_jar_sha256"], jar_sha)
            self.assertEqual(env_out["mounted_schema_sql_sha256"], schema_sha)
            self.assertIn(["docker", "exec", "cid-app", "sha256sum", "/app/app.jar"], recorded_cmds)
            self.assertIn(["docker", "exec", "cid-mysql", "sha256sum", "/docker-entrypoint-initdb.d/01-cap.sql"], recorded_cmds)
            self.assertNotIn(["docker", "exec", "cid-mysql", "sha256sum", "/docker-entrypoint-initdb.d/init.sql"], recorded_cmds)

    def test_mq_audit_collector_preserves_missing_or_invalid_fields_for_legacy_and_p0(self) -> None:
        import http.client
        import io
        import os
        from unittest import mock

        with tempfile.TemporaryDirectory() as td:
            run_dir, manifest = self._prep_legacy_dir(td, name="run_mq_collector")
            mq_script = (run_dir / "mq_audit.py").read_text(encoding="utf-8")

            def run_collector(queue_payloads: dict[str, dict]) -> dict:
                class FakeResp:
                    def __init__(self, body: bytes):
                        self.status = 200
                        self._body = body

                    def read(self) -> bytes:
                        return self._body

                class FakeConn:
                    def __init__(self, host, port, timeout=10):
                        self._last_q = None

                    def request(self, method, path, headers=None):
                        qname = path.rsplit("/", 1)[-1]
                        self._last_q = qname

                    def getresponse(self):
                        return FakeResp(json.dumps(queue_payloads[self._last_q]).encode("utf-8"))

                    def close(self):
                        pass

                    def connect(self):
                        pass

                buf = io.StringIO()
                with mock.patch.object(http.client, "HTTPConnection", FakeConn), \
                     mock.patch.dict(os.environ, {"CAP_MQ_PASSWORD": "testpw"}), \
                     mock.patch.object(sys, "argv", ["mq_audit.py"]), \
                     mock.patch.object(sys, "stdout", buf):
                    ns = {"__name__": "__main__"}
                    exec(compile(mq_script, str(run_dir / "mq_audit.py"), "exec"), ns)
                return json.loads(buf.getvalue())

            # 1. Valid integers pass through unchanged
            valid_payloads = {
                q: {"messages": 0, "messages_ready": 0, "messages_unacknowledged": 0, "consumers": 4}
                for q in gate.REQUIRED_QUEUES
            }
            collected_ok = run_collector(valid_payloads)
            parsed_ok = gate.parse_mq_json(collected_ok)
            self.assertTrue(parsed_ok["settled"], parsed_ok)
            self.assertEqual(parsed_ok["invalid_queue_fields"], [])

            # 2. Missing / null / string fields are NOT coerced to 0 by mq_audit.py
            bad_payloads = {
                q: {"messages": 0, "messages_ready": 0, "messages_unacknowledged": 0, "consumers": 0}
                for q in gate.REQUIRED_QUEUES
            }
            bad_payloads[gate.DELAY_QUEUE] = {"messages": 56, "messages_unacknowledged": 0}  # missing messages_ready
            bad_payloads["order.create.queue"] = {"messages": "0", "messages_ready": None, "messages_unacknowledged": 0}
            collected_bad = run_collector(bad_payloads)
            self.assertNotIn("messages_ready", collected_bad[gate.DELAY_QUEUE])
            self.assertIsNone(collected_bad["order.create.queue"]["messages_ready"])
            self.assertEqual(collected_bad["order.create.queue"]["messages"], "0")

            parsed_bad = gate.parse_mq_json(collected_bad)
            self.assertFalse(parsed_bad["settled"])
            self.assertIn(f"{gate.DELAY_QUEUE}.messages_ready", parsed_bad["invalid_queue_fields"])
            self.assertIn("order.create.queue.messages_ready", parsed_bad["invalid_queue_fields"])
            self.assertIn("order.create.queue.messages", parsed_bad["invalid_queue_fields"])

            # 3. Verify P0 path also fails closed as INCONCLUSIVE_MISSING_EVIDENCE on collector-emitted missing field
            p0_dir = Path(td) / "run_p0_bad_mq"
            jar = Path(td) / "p0.jar"
            jar.write_bytes(b"p0-jar")
            init_sql = Path(td) / "p0_init.sql"
            init_sql.write_text("CREATE DATABASE voucher_engine;\nUSE voucher_engine;\n", encoding="utf-8")
            p0_manifest = gate.prepare_run_dir(
                p0_dir,
                project="ve-cap-openloop-p0-badmq",
                arm="p0_b250",
                business_sha="a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf",
                jar_path=jar,
                init_sql_path=init_sql,
            )
            step_dir = p0_dir / "out" / "step_p0_bad_mq"
            step_dir.mkdir(parents=True, exist_ok=True)
            calib_dir = p0_dir / "out" / "calib_500"
            calib_dir.mkdir(parents=True, exist_ok=True)
            (calib_dir / "calib_verdict.json").write_text(json.dumps({
                "verdict": "PASS",
                "config_fingerprint": p0_manifest["config_fingerprint"],
                "target_qps": 500,
                "procs": 2,
                "lanes": 16,
                "clock_basis": "guest-clock-v1",
            }), encoding="utf-8")
            (step_dir / "before.ok").write_text(json.dumps({
                "verdict": "PASS",
                "project": p0_manifest["project"],
                "config_fingerprint": p0_manifest["config_fingerprint"],
                "arm": p0_manifest["arm"],
                "reconcile_profile": "p0",
                "allow_warm_baseline": False,
                "baseline_orders": 0,
                "user_base_offset": 10000000,
            }), encoding="utf-8")
            (step_dir / "environment.json").write_text(json.dumps({
                "project": p0_manifest["project"],
                "business_sha": p0_manifest["business_sha"],
                "jar_sha256": p0_manifest["jar_sha256"],
                "config_fingerprint": p0_manifest["config_fingerprint"],
                "fresh_isolated": True,
                "single_app": True,
                "no_published_ports": True,
                "schema_compatibility_verified": True,
                "timezone": "Asia/Shanghai",
                "effective_isolation": "REPEATABLE-READ",
                "image_ids": dict(gate.PINNED_IMAGES),
            }), encoding="utf-8")
            (step_dir / "before-db.tsv").write_text(
                "marker\t" + p0_manifest["project"] + "\n"
                + "".join(f"bucket\t{i}\t62500\n" for i in range(16))
                + "pending\t0\nconsume\t0\n",
                encoding="utf-8",
            )
            (step_dir / "after-db.tsv").write_text(
                "marker\t" + p0_manifest["project"] + "\n"
                + "".join(f"bucket\t{i}\t62500\n" for i in range(16))
                + "pending\t0\nconsume\t0\n",
                encoding="utf-8",
            )
            (step_dir / "before-redis.tsv").write_text("aof\tyes\nmaxmemory\t268435456\npolicy\tnoeviction\nstock\t1000000\nrefund\t0\n", encoding="utf-8")
            (step_dir / "after-redis.tsv").write_text("aof\tyes\nmaxmemory\t268435456\npolicy\tnoeviction\nstock\t1000000\nrefund\t0\n", encoding="utf-8")
            (step_dir / "before-mq.json").write_text(json.dumps(collected_ok), encoding="utf-8")
            (step_dir / "after-mq.json").write_text(json.dumps(collected_bad), encoding="utf-8")
            met = "server\t8.0.46\t1\t1\tREPEATABLE-READ\t+08:00\nquestions\t100\t1\ntransactions\t20\t1\n"
            (step_dir / "before-metrics.tsv").write_text(met, encoding="utf-8")
            (step_dir / "after-metrics.tsv").write_text(met, encoding="utf-8")
            (step_dir / "timing.json").write_text(json.dumps({
                "window_start_epoch_ms": 1700000000000,
                "window_end_epoch_ms": 1700000004000,
                "inject_sec": 4.0,
                "drain_sec": 0.1,
                "verify_wait_sec": 0.2,
                "orders_at_inject_end": 0,
            }), encoding="utf-8")
            (step_dir / "client_p0.json").write_text(json.dumps({
                "client_version": "openloop-client-v2",
                "mode": "seckill",
                "worker_id": 0,
                "procs": 1,
                "lanes": 16,
                "target_qps": 500,
                "duration_sec": 4,
                "user_base_offset": 10000000,
                "window_start_epoch_ms": 1700000000000,
                "window_end_epoch_ms": 1700000004000,
                "actual_start_epoch_ms": 1700000000000,
                "actual_finish_epoch_ms": 1700000004000,
                "elapsed_sec": 4.0,
                "mono_elapsed_ms": 4000.0,
                "wall_elapsed_ms": 4000.0,
                "clock_drift_ms": 0.0,
                "planned_slots": 0,
                "unissued_slots": 0,
                "dispatched_total": 0,
                "written_total": 0,
                "written_in_window": 0,
                "accepted_total": 0,
                "accepted_in_window": 0,
                "completed_total": 0,
                "completed_in_window": 0,
                "uncertain_count": 0,
                "failed_count": 0,
                "max_in_flight": 0,
                "client_cpu_pct": 1.0,
                "client_event_loop_p99_ms": 1.0,
                "client_delay_ms_hist": {},
                "http_resp_ms_hist": {},
                "slot_to_http_resp_ms_hist": {},
                "window_series": [{"t_sec": 1, "mono_t_sec": 1.0, "ts_epoch_ms": 1700000001000, "written_cum": 0, "accepted_cum": 0}],
            }), encoding="utf-8")
            (step_dir / "confirmed_p0.txt").write_text("", encoding="utf-8")
            (step_dir / "uncertain_p0.txt").write_text("", encoding="utf-8")
            (step_dir / "failed_p0.txt").write_text("", encoding="utf-8")
            (step_dir / "inject_samples.jsonl").write_text("", encoding="utf-8")
            (step_dir / "drain_samples.jsonl").write_text("", encoding="utf-8")
            p0_res = gate.verify_step_from_raw(step_dir, p0_dir / "manifest.json", calib_dir / "calib_verdict.json")
            self.assertEqual(p0_res["verdict"], "INCONCLUSIVE_MISSING_EVIDENCE", p0_res)
            self.assertTrue(any("after-mq.json missing/invalid queue fields" in r for r in p0_res["reasons"]), p0_res["reasons"])

    def test_legacy_manifest_requires_strict_integer_batch_size_one(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            _, manifest = self._prep_legacy_dir(td, name="run_bsize_check")
            _, ok_errs = gate._validate_manifest_profile_binding(manifest)
            self.assertEqual(ok_errs, [])
            for bad_val in (None, "1", True, 250, 0):
                bad_m = dict(manifest)
                if bad_val is None:
                    bad_m.pop("batch_size", None)
                else:
                    bad_m["batch_size"] = bad_val
                _, errs = gate._validate_manifest_profile_binding(bad_m)
                self.assertTrue(any("batch_size" in e for e in errs), (bad_val, errs))

if __name__ == "__main__":
    unittest.main()
