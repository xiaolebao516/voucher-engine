#!/usr/bin/env python3
"""Offline unit & end-to-end raw-artifact tests for openloop_capacity_gate.py."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import openloop_capacity_gate as gate  # noqa: E402

BASE_WINDOW_MS = 1_770_000_000_000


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
        "app_session\t42\ttime_zone\t+08:00",
        f"app_session\t42\ttransaction_isolation\t{iso}",
        f"app_transaction\t42\t10\tCOMMITTED\t{iso}\tNO",
    ]) + "\n"


def _make_env_json(manifest: dict) -> dict:
    return {
        "project": manifest["project"],
        "business_sha": manifest["business_sha"],
        "jar_sha256": manifest["jar_sha256"],
        "config_fingerprint": manifest["config_fingerprint"],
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
    window_start_ms: int = BASE_WINDOW_MS,
    start_skew_ms: int = 0,
) -> dict:
    host = gate.PINNED_NULL_HOST if mode == "null-calib" else gate.PINNED_TARGET_HOST
    port = gate.PINNED_NULL_PORT if mode == "null-calib" else gate.PINNED_TARGET_PORT
    win_end_ms = window_start_ms + int(round(duration_sec * 1000))
    n_steps = max(1, int(round(duration_sec)))
    window_series = []
    for sec in range(1, n_steps + 1):
        frac = min(1.0, sec / duration_sec)
        cum = int(round(n_orders * frac))
        window_series.append({
            "t_sec": float(sec),
            "mono_t_sec": float(sec),
            "ts_epoch_ms": window_start_ms + sec * 1000,
            "written_cum": cum,
            "accepted_cum": cum,
            "completed_cum": cum,
        })
    rep = {
        "schema_version": "openloop-client-v3",
        "window_start_mono_ns": "10000000000",
        "actual_start_offset_us": start_skew_ms * 1000,
        "actual_finish_offset_us": int(duration_sec * 1e6) + 25000,
        "mode": mode,
        "target_host": host,
        "target_port": port,
        "proc_id": proc_id,
        "lanes": lanes,
        "target_qps": target_qps,
        "duration_sec": duration_sec,
        "window_start_epoch_ms": window_start_ms,
        "window_end_epoch_ms": win_end_ms,
        "actual_start_epoch_ms": window_start_ms + start_skew_ms,
        "actual_finish_epoch_ms": win_end_ms + 25,
        "elapsed_sec": duration_sec + 0.025,
        "tail_drain_sec": 0.025,
        "planned_slots": int(round(target_qps * duration_sec)),
        "dispatched_total": n_orders,
        "unissued_slots": max(0, int(round(target_qps * duration_sec)) - n_orders),
        "written_total": n_orders,
        "written_in_window": n_orders,
        "completed_total": n_orders,
        "completed_in_window": n_orders,
        "accepted_total": n_orders,
        "accepted_in_window": n_orders,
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
        "window_series": window_series,
    }
    if cpu_pct is not None:
        rep["client_cpu_pct"] = cpu_pct
    if el_p99_ms is not None:
        rep["client_event_loop_p99_ms"] = el_p99_ms
    return rep


def _stamp(ms, window=BASE_WINDOW_MS):
    return {"origin_ns": "10000000000", "wall_ms": ms, "host_wall_ms": ms, "rtt_us": 0,
            "host_us": (ms - window) * 1000, "t_us": (ms - window) * 1000}


def _timed_row(row):
    db = row["ts_epoch_ms"]
    row.setdefault("t_sec", (db - BASE_WINDOW_MS) / 1000)
    row.setdefault("db_read_start_epoch_ms", db - 5)
    row.setdefault("db_read_end_epoch_ms", db)
    row.setdefault("mq_read_start_epoch_ms", db)
    row.setdefault("mq_read_end_epoch_ms", db + 5)
    row["mq_messages"] = row["mq_ready"] + row["mq_unacked"]
    for service in ("db", "mq"):
        for suffix in ("start", "end"):
            key = service + "_read_" + suffix
            row[key + "_us"] = (row[key + "_epoch_ms"] - BASE_WINDOW_MS) * 1000
        row[service + "_stamp"] = _stamp(row[service + "_read_end_epoch_ms"])
    return row


def _make_full_window_samples(
    duration_sec: float,
    total_orders: int,
    *,
    window_start_ms: int = BASE_WINDOW_MS,
    persist_ratio_end: float = 1.0,
    mq_ready_end: int = 0,
    mq_unacked_end: int = 0,
    db_cpu_pct: float = 20.0,
) -> list[dict]:
    n_ticks = max(2, int(round(duration_sec)))
    out = []
    for i in range(n_ticks + 1):
        t_sec = min(duration_sec - 0.1, max(0.01, round(duration_sec * (i / n_ticks), 3)))
        ts_ms = window_start_ms + int(round(t_sec * 1000))
        frac = i / n_ticks
        db_cnt = int(round(total_orders * persist_ratio_end * frac))
        ready = int(round(mq_ready_end * frac))
        unacked = int(round(mq_unacked_end * frac))
        out.append({
            "ts_epoch_ms": ts_ms,
            "t_sec": t_sec,
            "db_orders": db_cnt,
            "mq_ready": ready,
            "mq_unacked": unacked,
            "app_cpu_pct": 28.0,
            "db_cpu_pct": db_cpu_pct,
        })
    return out


class OpenLoopCapacityGateTests(unittest.TestCase):
    def test_transient_wall_steps_and_mismatched_worker_origins_rejected(self):
        for mode in ("null-calib", "seckill"):
            for jump in (1909, -1980):
                with self.subTest(mode=mode, jump=jump):
                    r = _make_client_report(mode, 0, 10, 10, 100, 5000)
                    r["window_series"][3]["ts_epoch_ms"] += jump
                    r["clock_drift_ms"] = 0  # endpoints agree after the opposite step
                    result = gate.merge_raw_client_reports([r], mode)
                    self.assertTrue(result["missing_fields"])
        workers = [_make_client_report("null-calib", i, 10, 10, 100, 5000 + i*100) for i in range(2)]
        workers[1]["window_start_mono_ns"] = "19999999999"
        self.assertTrue(gate.merge_raw_client_reports(workers, "null-calib")["missing_fields"])

    def test_clock_steps_in_host_parent_and_drain_are_inconclusive(self):
        with tempfile.TemporaryDirectory() as td:
            run, manifest = self._setup_prepared_run(Path(td))
            step, calib = self._populate_clean_step(run, manifest)
            for name in ("inject_samples.jsonl", "drain_samples.jsonl"):
                path = step / name
                raw = path.read_text()
                for jump in (1909, -1980):
                    for key in ("wall_ms", "host_wall_ms"):
                        with self.subTest(file=name, jump=jump, key=key):
                            rows = [json.loads(s) for s in raw.splitlines()]
                            rows[-1]["mq_stamp"][key] += jump
                            path.write_text("".join(json.dumps(r) + "\n" for r in rows))
                            result = gate.verify_step_from_raw(step, run / "manifest.json", calib)
                            self.assertEqual(result["verdict"], "INCONCLUSIVE_MISSING_EVIDENCE")
                            self.assertNotIn("rates", result)
                path.write_text(raw)

    def test_late_mq_and_db_are_excluded_independently_from_trajectories(self):
        end = BASE_WINDOW_MS + 10000
        samples = [_timed_row(s) for s in _make_full_window_samples(10, 300)]
        # DB confirmed at -100ms, MQ confirmed at +1ms.
        samples[-1].update(mq_ready=9999, mq_messages=9999, mq_stamp=_stamp(end + 1))
        late = _timed_row(dict(ts_epoch_ms=end + 10, db_orders=320, mq_ready=777, mq_unacked=0))
        series = _make_client_report("seckill", 0, 32, 10, 320, 1)["window_series"]
        clean, errors = gate._parse_inject_samples(samples, 10, series)
        self.assertFalse(errors)
        mixed, errors = gate._parse_inject_samples(samples + [late], 10, series)
        self.assertFalse(errors)
        self.assertEqual(mixed, clean)
        self.assertEqual(mixed["mq_ready_max"], 0)
        self.assertEqual(mixed["orders_at_inject_end"], 300)
        self.assertEqual(mixed["boundary_db_read_offset_ms"], -100)
        # A DB read confirmed exactly at the deadline is already outside.
        samples[-1]["db_stamp"] = _stamp(end)
        earlier, errors = gate._parse_inject_samples(samples, 10, series)
        self.assertFalse(errors)
        self.assertEqual(earlier["orders_at_inject_end"], 270)

    def test_clock_alignment_limits_and_missing_raw_evidence(self):
        with tempfile.TemporaryDirectory() as td:
            run, manifest = self._setup_prepared_run(Path(td))
            step, calib = self._populate_clean_step(run, manifest)
            path = step / "inject_samples.jsonl"
            raw = path.read_text()
            for key in ("db_read_end_epoch_ms", "mq_read_start_us", "db_stamp", "mq_stamp"):
                rows = [json.loads(s) for s in raw.splitlines()]
                del rows[2][key]
                path.write_text("".join(json.dumps(r) + "\n" for r in rows))
                result = gate.verify_step_from_raw(step, run / "manifest.json", calib)
                self.assertEqual(result["verdict"], "INCONCLUSIVE_MISSING_EVIDENCE")
            path.write_text(raw)
            path = step / "timing.json"
            raw = path.read_text()
            for field, delta, expected in (("t_us", 50001, False), ("rtt_us", 50001, False),
                                            ("wall_ms", 500, True), ("wall_ms", 501, False)):
                timing = json.loads(raw)
                timing["anchor" if field == "rtt_us" else "joined"][field] += delta
                path.write_text(json.dumps(timing))
                result = gate.verify_step_from_raw(step, run / "manifest.json", calib)
                self.assertEqual(result["verdict"], "SAFE" if expected else "INCONCLUSIVE_MISSING_EVIDENCE")

    def test_raw_drain_requires_fresh_post_tail_db_and_mq(self):
        with tempfile.TemporaryDirectory() as td:
            run, manifest = self._setup_prepared_run(Path(td))
            step, calib = self._populate_clean_step(run, manifest, drain_sec=0.5)
            timing = step / "timing.json"
            data = json.loads(timing.read_text())
            result = gate.verify_step_from_raw(step, run / "manifest.json", calib)
            self.assertEqual(result["backlog"]["drain_sec"], 0.5)
            self.assertEqual(result["backlog"]["verify_wait_sec"], 1.5)
            for key, value in (("joined", _stamp(BASE_WINDOW_MS + 10020)), ("settled", False),
                               ("drain_sec", 0.495), ("verify_wait_sec", 0.5)):
                timing.write_text(json.dumps({**data, key: value}))
                result = gate.verify_step_from_raw(step, run / "manifest.json", calib)
                self.assertEqual(result["verdict"], "INCONCLUSIVE_MISSING_EVIDENCE")
            data["drain_sec"] = 0.0
            timing.write_text(json.dumps(data))
            result = gate.verify_step_from_raw(step, run / "manifest.json", calib)
            self.assertEqual(result["verdict"], "INCONCLUSIVE_MISSING_EVIDENCE")


    def _setup_prepared_run(
        self, tmp: Path, batch_size: int = 250, arm: str = "p0_b250", run_name: str = "run"
    ) -> tuple[Path, dict]:
        jar = tmp / "fake.jar"
        jar.write_bytes(b"PK\x03\x04fake-jar-bytes")
        init_sql = tmp / "init.sql"
        init_sql.write_text(
            "CREATE DATABASE IF NOT EXISTS voucher_old;\nUSE voucher_old;\n"
            "CREATE TABLE tb_voucher (id BIGINT PRIMARY KEY);\n",
            encoding="utf-8",
        )
        run_dir = tmp / run_name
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
        n_per_proc: int = 160,
        target_qps: float = 32.0,
        duration_sec: float = 10.0,
        bucket_override: dict[int, int] | None = None,
        client_overrides: dict | None = None,
        proc1_overrides: dict | None = None,
        samples_override: list[dict] | None = None,
        drain_sec: float = 0.1,
        orders_at_inject_end_override: int | None = None,
    ) -> tuple[Path, Path]:
        calib_dir = run_dir / "out" / "calib"
        calib_dir.mkdir(parents=True, exist_ok=True)
        for p in range(2):
            c_rep = _make_client_report(
                "null-calib", p, max(target_qps, 12000.0) / 2.0, 2.0, int(max(target_qps, 12000.0)), 50_000_000 + p * 1_000_000_000
            )
            (calib_dir / f"client_p{p}.json").write_text(json.dumps(c_rep), encoding="utf-8")
        calib_res = gate.run_calib_gate(calib_dir, run_dir / "manifest.json")
        self.assertEqual(calib_res["verdict"], "PASS", calib_res)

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
            if p == 1 and proc1_overrides:
                kwargs.update(proc1_overrides)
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
        (step_dir / "after-metrics.tsv").write_text(_make_metrics_tsv(100 + total_orders * 2, 20 + 40), encoding="utf-8")

        samples = samples_override if samples_override is not None else _make_full_window_samples(duration_sec, total_orders)
        samples = [_timed_row(s) for s in samples]
        (step_dir / "inject_samples.jsonl").write_text(
            "\n".join(json.dumps(s) for s in samples) + "\n", encoding="utf-8"
        )
        end_orders = orders_at_inject_end_override if orders_at_inject_end_override is not None else samples[-1]["db_orders"]
        win_end_ms = BASE_WINDOW_MS + int(round(duration_sec * 1000))
        drain_ms = win_end_ms + round(drain_sec * 1000)
        drain = _timed_row(dict(ts_epoch_ms=drain_ms - 5, db_orders=total_orders, mq_ready=0, mq_unacked=0))
        (step_dir / "drain_samples.jsonl").write_text(json.dumps(drain) + "\n")
        (step_dir / "timing.json").write_text(
            json.dumps({
                "window_start_epoch_ms": BASE_WINDOW_MS,
                "window_end_epoch_ms": win_end_ms,
                "inject_sec": duration_sec,
                "drain_sec": drain_sec,
                "anchor": _stamp(BASE_WINDOW_MS - 2000),
                "joined": _stamp(win_end_ms + 30),
                "verified": _stamp(drain_ms + 1000),
                "drain_end_epoch_ms": drain_ms,
                "settled": True,
                "persisted_at_drain_end": total_orders,
                "verify_wait_sec": drain_sec + 1,
                "orders_at_inject_end": end_orders,
            }),
            encoding="utf-8",
        )
        return step_dir, calib_dir / "calib_verdict.json"

    def test_prepare_refuses_reuse_and_bundles_gate_script(self):
        with tempfile.TemporaryDirectory() as td:
            run_dir, manifest = self._setup_prepared_run(Path(td), batch_size=1, arm="p0_b1")
            self.assertEqual(manifest["batch_size"], 1)
            self.assertEqual(manifest["arm"], "p0_b1")
            self.assertTrue((run_dir / "openloop_capacity_gate.py").is_file())
            self.assertIn("gate_sha256", manifest)

            cmds = (run_dir / "COMMANDS.txt").read_text(encoding="utf-8")
            self.assertIn("python3 ./openloop_capacity_gate.py run-calib", cmds)
            self.assertIn("python3 ./openloop_capacity_gate.py run-step", cmds)
            self.assertNotIn("bench/openloop_capacity_gate.py", cmds)

            compose = json.loads((run_dir / "compose.json").read_text(encoding="utf-8"))
            self.assertTrue(compose["networks"]["isolated"]["internal"])
            self.assertIn("./manifest.json:/work/manifest.json:ro", compose["services"]["loadgen"]["volumes"])
            for svc_name, svc in compose["services"].items():
                self.assertNotIn("ports", svc, f"{svc_name} must not publish host ports")
                self.assertEqual(svc["pull_policy"], "never")

            # Re-running prepare on the same run_dir MUST fail closed
            with self.assertRaises(FileExistsError):
                gate.prepare_run_dir(
                    run_dir=run_dir,
                    project="ve-cap-openloop-test01",
                    arm="p0_b1",
                    business_sha=gate.PINNED_BUSINESS_SHA,
                    jar_path=Path(td) / "fake.jar",
                    init_sql_path=Path(td) / "init.sql",
                )

    def test_verify_step_end_to_end_raw_pass_and_db_efficiency(self):
        with tempfile.TemporaryDirectory() as td:
            run_dir, manifest = self._setup_prepared_run(Path(td))
            step_dir, calib_path = self._populate_clean_step(run_dir, manifest)
            res = gate.verify_step_from_raw(step_dir, run_dir / "manifest.json", calib_path)
            self.assertEqual(res["verdict"], "SAFE", res)
            self.assertFalse(res["should_stop_ladder"])
            self.assertEqual(res["sustained_capacity_basis"], "in_window_persistence_and_backlog_stability_only_not_post_drain_avg")
            self.assertEqual(res["db_efficiency"]["sql_per_order"], 2.0)
            self.assertEqual(res["db_efficiency"]["transactions_per_order"], 0.125)
            self.assertTrue(res["reconciliation"]["per_bucket_conservation"])
            self.assertTrue(res["reconciliation"]["confirmed_ids_exact_match"])

    def test_sparse_inject_samples_and_worker_skew_fail_closed(self):
        with tempfile.TemporaryDirectory() as td:
            run_dir, manifest = self._setup_prepared_run(Path(td))
            # Only 2 samples over a 10s window must fail closed (requires >= 6)
            sparse = [
                {"ts_epoch_ms": BASE_WINDOW_MS, "t_sec": 0.0, "db_orders": 0, "mq_ready": 0, "mq_unacked": 0},
                {"ts_epoch_ms": BASE_WINDOW_MS + 10_000, "t_sec": 10.0, "db_orders": 320, "mq_ready": 0, "mq_unacked": 0},
            ]
            step_dir, calib_path = self._populate_clean_step(run_dir, manifest, step_name="s_sparse", samples_override=sparse)
            res = gate.verify_step_from_raw(step_dir, run_dir / "manifest.json", calib_path)
            self.assertEqual(res["verdict"], "INCONCLUSIVE_MISSING_EVIDENCE")

            # Worker start skew > 500ms must fail closed
            step_dir2, calib_path2 = self._populate_clean_step(
                run_dir, manifest, step_name="s_skew", proc1_overrides={"start_skew_ms": 900}
            )
            res2 = gate.verify_step_from_raw(step_dir2, run_dir / "manifest.json", calib_path2)
            self.assertEqual(res2["verdict"], "INCONCLUSIVE_MISSING_EVIDENCE")

    def test_post_drain_avg_cannot_mask_lagging_in_window_persistence(self):
        with tempfile.TemporaryDirectory() as td:
            run_dir, manifest = self._setup_prepared_run(Path(td))
            # Only 60% persisted during injection window, rest drained in 0.5s after stopping.
            # post_drain_avg_tps looks high (~30.5/32), but in-window persistence ratio is 0.60 -> MUST NOT be SAFE!
            lagging = _make_full_window_samples(10.0, 320, persist_ratio_end=0.60, mq_ready_end=128, mq_unacked_end=0)
            step_dir, calib_path = self._populate_clean_step(
                run_dir, manifest, step_name="s_lag", samples_override=lagging, drain_sec=0.5
            )
            res = gate.verify_step_from_raw(step_dir, run_dir / "manifest.json", calib_path)
            self.assertNotEqual(res["verdict"], "SAFE")
            self.assertEqual(res["verdict"], "VALID_ABOVE_CANDIDATE_SLA")
            self.assertTrue(any("inject_persisted_tps/accepted_qps" in r for r in res["reasons"]))

    def test_per_bucket_drift_caught_even_when_total_sum_matches(self):
        with tempfile.TemporaryDirectory() as td:
            run_dir, manifest = self._setup_prepared_run(Path(td))
            drifted = {b: gate.STOCK_PER_BUCKET - 20 for b in range(gate.BUCKET_COUNT)}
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
            # 10s window with rising mq_ready reaching 6000 (slope = 600/s > 500/s)
            rising = _make_full_window_samples(10.0, 320, persist_ratio_end=0.5, mq_ready_end=6000, mq_unacked_end=200, db_cpu_pct=94.0)
            step_dir, calib_path = self._populate_clean_step(
                run_dir, manifest, samples_override=rising, drain_sec=5.0
            )
            res = gate.verify_step_from_raw(step_dir, run_dir / "manifest.json", calib_path)
            self.assertEqual(res["verdict"], "SATURATED")
            self.assertEqual(res["bottleneck_clue"], "DB_CPU_OR_IO_CLUE")
            self.assertTrue(res["should_stop_ladder"])

    def test_run_step_local_end_to_end_with_mock_compose(self):
        """Verify run-step chains preflight -> before-gate -> loadgen -> 1s sampling -> drain -> after-* -> verify-step."""
        with tempfile.TemporaryDirectory() as td:
            run_dir, manifest = self._setup_prepared_run(Path(td))
            calib_dir = run_dir / "out" / "calib_2000"
            calib_dir.mkdir(parents=True)
            for p in range(2):
                c_rep = _make_client_report("null-calib", p, 2000.0, 2.0, 4000, 50_000_000 + p * 1_000_000_000)
                (calib_dir / f"client_p{p}.json").write_text(json.dumps(c_rep), encoding="utf-8")
            self.assertEqual(gate.run_calib_gate(calib_dir, run_dir / "manifest.json")["verdict"], "PASS")

            # Simulated clock starting at BASE_WINDOW_MS / 1000.0
            now = [BASE_WINDOW_MS / 1000.0]
            step_dir = run_dir / "out" / "step_32"
            before_buckets = {b: gate.STOCK_PER_BUCKET for b in range(gate.BUCKET_COUNT)}
            after_buckets = dict(before_buckets)
            orders_rows = []
            all_users = []
            n_per_proc = 32
            total_orders = 64
            oid_seq = 500001
            per_proc_conf: dict[int, list[str]] = {0: [], 1: []}
            for p in range(2):
                ubase = 50_000_000 + p * 1_000_000_000
                for i in range(n_per_proc):
                    uid = ubase + i
                    oid = str(oid_seq)
                    oid_seq += 1
                    b = uid % gate.BUCKET_COUNT
                    after_buckets[b] -= 1
                    all_users.append(uid)
                    per_proc_conf[p].append(f"{oid}\t{uid}")
                    orders_rows.append(f"order\t{oid}\t{uid}\t1\t{b}\t0")

            seen_loadgen_cmds: list[list[str]] = []
            load_started = [False]
            win_start_ms_holder = [0]

            def fake_clock() -> float:
                return now[0]

            def fake_sleep(sec: float) -> None:
                now[0] += sec

            def fake_runner(cmd: list[str], cwd: Path) -> subprocess.CompletedProcess[str]:
                if cmd[:2] == ["docker", "image"]:
                    return subprocess.CompletedProcess(cmd, 0, f"sha256:{gate.PINNED_IMAGES['python']}\n", "")
                if cmd[:2] == ["docker", "inspect"]:
                    svc_key = cmd[2].replace("cid-", "")
                    insp = [{
                        "Image": f"sha256:{gate.PINNED_IMAGES[svc_key]}",
                        "Config": {
                            "Labels": {"com.docker.compose.project": manifest["project"]},
                            "Env": ["TZ=Asia/Shanghai"],
                        },
                        "NetworkSettings": {"Ports": {}},
                    }]
                    return subprocess.CompletedProcess(cmd, 0, json.dumps(insp), "")
                if "ps" in cmd and "-q" in cmd:
                    svc_key = cmd[-1]
                    return subprocess.CompletedProcess(cmd, 0, f"cid-{svc_key}\n", "")
                svc_name = cmd[-1]
                if svc_name == "db-audit":
                    if not load_started[0]:
                        txt = "\n".join([f"marker\t{manifest['project']}"] + _make_buckets_tsv(before_buckets) + ["pending\t0", "consume\t0"]) + "\n"
                    else:
                        txt = "\n".join([f"marker\t{manifest['project']}"] + _make_buckets_tsv(after_buckets) + orders_rows + ["pending\t0", "consume\t0"]) + "\n"
                    return subprocess.CompletedProcess(cmd, 0, txt, "")
                if svc_name == "redis-audit":
                    if not load_started[0]:
                        txt = f"stock\t{gate.INITIAL_STOCK}\naof\tyes\nmaxmemory\t268435456\npolicy\tnoeviction\nrefund\t0\nusers\n"
                    else:
                        txt = f"stock\t{gate.INITIAL_STOCK - total_orders}\naof\tyes\nmaxmemory\t268435456\npolicy\tnoeviction\nrefund\t0\nusers\n" + "\n".join(str(u) for u in all_users) + "\n"
                    return subprocess.CompletedProcess(cmd, 0, txt, "")
                if svc_name == "mq-audit":
                    return subprocess.CompletedProcess(cmd, 0, json.dumps(_make_mq_json(0, 0)), "")
                if svc_name == "metrics-audit":
                    txt = _make_metrics_tsv(100, 20) if not load_started[0] else _make_metrics_tsv(100 + total_orders * 2, 20 + 8)
                    return subprocess.CompletedProcess(cmd, 0, txt, "")
                if svc_name == "db-count":
                    frac = min(1.0, max(0.0, (now[0] * 1000.0 - win_start_ms_holder[0]) / 2000.0))
                    return subprocess.CompletedProcess(cmd, 0, f"{int(round(total_orders * frac))}\n", "")
                raise AssertionError(f"unexpected command: {cmd}")

            class FakeProc:
                def __init__(self):
                    self.stdin = FakeStreamStdin(self.command)
                    self.stdout = FakeStreamStdout(lambda: self.reply)
                    self.reply = "ready"

                def command(self, line):
                    if line.strip() == "join":
                        self.finish_workers()
                        now[0] = (win_start_ms_holder[0] + 2025) / 1000
                        self.reply = "done"
                    else:
                        ms = round(now[0] * 1000)
                        if line.strip() == "start":
                            win_start_ms_holder[0] = ms + 1000
                        self.reply = json.dumps(_stamp(ms, win_start_ms_holder[0]))

                def wait(self, timeout=None):
                    return 0

                def finish_workers(self):
                    for p in range(2):
                        ubase = 50_000_000 + p * 1_000_000_000
                        rep = _make_client_report(
                            "seckill", p, 16.0, 2.0, n_per_proc, ubase, window_start_ms=win_start_ms_holder[0]
                        )
                        (step_dir / f"client_p{p}.json").write_text(json.dumps(rep), encoding="utf-8")
                        (step_dir / f"confirmed_p{p}.txt").write_text("\n".join(per_proc_conf[p]) + "\n", encoding="utf-8")
                        (step_dir / f"uncertain_p{p}.txt").write_text("", encoding="utf-8")
                        (step_dir / f"failed_p{p}.txt").write_text("", encoding="utf-8")
                    return 0

            stream_starts: list[str] = []

            class FakeStreamStdin:
                def __init__(self, on_write):
                    self._on_write = on_write
                def write(self, data: str) -> int:
                    self._on_write(data)
                    return len(data)
                def flush(self) -> None:
                    pass
                def close(self) -> None:
                    pass

            class FakeStreamStdout:
                def __init__(self, reader):
                    self._reader = reader
                def readline(self) -> str:
                    return self._reader()

            class FakeStreamProc:
                def __init__(self, kind: str):
                    self.kind = kind
                    self._last = ""
                    self.stdin = FakeStreamStdin(self._on_write)
                    self.stdout = FakeStreamStdout(self._readline)
                def _on_write(self, data: str) -> None:
                    self._last = data
                def _readline(self) -> str:
                    now[0] += 0.005  # 5ms persistent read latency
                    if self.kind == "db-stream":
                        if not load_started[0]:
                            return "0\n"
                        frac = min(1.0, max(0.0, (now[0] * 1000.0 - win_start_ms_holder[0]) / 2000.0))
                        return f"{int(round(total_orders * frac))}\n"
                    return json.dumps(_make_mq_json(0, 0)) + "\n"
                def wait(self, timeout=None) -> int:
                    return 0
                def terminate(self) -> None:
                    pass

            def fake_popen(cmd: list[str], cwd: str):
                if cmd[-1] in ("db-stream", "mq-stream"):
                    stream_starts.append(cmd[-1])
                    return FakeStreamProc(cmd[-1])
                seen_loadgen_cmds.append(cmd)
                load_started[0] = True
                self.assertIn("--clock-stream", cmd)
                return FakeProc()

            res = gate.run_step_local(
                run_dir=run_dir,
                step_dir=step_dir,
                rate=32,
                duration_sec=2,
                procs=2,
                lanes=32,
                calib_verdict_path=calib_dir / "calib_verdict.json",
                start_lead_ms=1000,
                cmd_runner=fake_runner,
                popen_factory=fake_popen,
                clock=fake_clock,
                mono_clock=fake_clock,
                sleeper=fake_sleep,
            )
            self.assertEqual(res["verdict"], "SAFE", res)
            self.assertEqual(res["rates"]["orders_at_inject_end"], 63)
            self.assertEqual(res["rates"]["persisted_orders"], 64)
            self.assertEqual(res["backlog"]["drain_sec"], 0.035)
            self.assertEqual(len(seen_loadgen_cmds), 1)
            self.assertIn("--manifest=/work/manifest.json", seen_loadgen_cmds[0])
            self.assertIn("--before-ok=/out/step_32/before.ok", seen_loadgen_cmds[0])
            self.assertIn("--calib-verdict=/out/calib_2000/calib_verdict.json", seen_loadgen_cmds[0])
            self.assertTrue((step_dir / "before.ok").is_file())
            self.assertTrue((step_dir / "inject_samples.jsonl").is_file())
            self.assertTrue((step_dir / "timing.json").is_file())
            self.assertTrue((step_dir / "step_verdict.json").is_file())
            self.assertEqual(stream_starts, ["db-stream", "mq-stream"])
            self.assertLessEqual(res["backlog"]["boundary_db_read_offset_ms"], 0)
            self.assertLessEqual(res["backlog"]["max_db_read_latency_ms"], 1000)
            self.assertLessEqual(res["backlog"]["max_mq_read_latency_ms"], 1000)


    def test_clock_drift_fails_closed_in_calib_and_step(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            run_dir = Path(td) / "run"
            jar = Path(td) / "app.jar"
            jar.write_bytes(b"fake-jar-bytes")
            init_sql = Path(td) / "init.sql"
            init_sql.write_text("CREATE DATABASE IF NOT EXISTS voucher_seckill;\nUSE voucher_seckill;\nCREATE TABLE tb_voucher (id BIGINT);\n", encoding="utf-8")
            gate.prepare_run_dir(
                run_dir=run_dir,
                project="ve-cap-openloop-clockdrift",
                arm="p0_b250",
                business_sha="a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf",
                jar_path=jar,
                init_sql_path=init_sql,
            )
            calib_dir = run_dir / "out" / "calib_12000"
            calib_dir.mkdir(parents=True, exist_ok=True)
            # Replicate EE317 signature: 15.0s monotonic elapsed, +1758ms wall-clock drift
            for p in range(4):
                rep = _make_client_report("null-calib", p, 3000.0, 15.0, 44999, 50_000_000 + p * 1_000_000_000)
                rep["actual_finish_epoch_ms"] = rep["window_end_epoch_ms"] + 1758
                rep["clock_drift_ms"] = 1758
                (calib_dir / f"client_p{p}.json").write_text(json.dumps(rep), encoding="utf-8")

            res = gate.run_calib_gate(calib_dir, run_dir / "manifest.json")
            self.assertEqual(res["verdict"], "INCONCLUSIVE_MISSING_EVIDENCE")
            self.assertTrue(any("clock_drift_ms=1758ms" in r for r in res["reasons"]), res["reasons"])

            # Also verify backward-compatible derivation when clock_drift_ms is absent
            for p in range(4):
                pfile = calib_dir / f"client_p{p}.json"
                rep = json.loads(pfile.read_text(encoding="utf-8"))
                del rep["clock_drift_ms"]
                pfile.write_text(json.dumps(rep), encoding="utf-8")
            res2 = gate.run_calib_gate(calib_dir, run_dir / "manifest.json")
            self.assertEqual(res2["verdict"], "INCONCLUSIVE_MISSING_EVIDENCE")
            self.assertTrue(any("clock_drift_ms=1733ms" in r for r in res2["reasons"]), res2["reasons"])


    def test_post_window_db_read_never_contaminates_inject_end(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            run_dir, manifest = self._setup_prepared_run(Path(td))
            win_end = BASE_WINDOW_MS + 10_000

            # Case A: Replicate EE317 7f9946b8 boundary overshoot:
            # Last in-window read was at t=7.5s (-2500ms > 1500ms allowed), next sample's DB read ended at +2230ms.
            # Gate MUST fail closed (never count the +2230ms post-window sample).
            overshoot_samples = [
                {
                    "ts_epoch_ms": BASE_WINDOW_MS + int(i * 2500),
                    "t_sec": round(i * 2.5, 3),
                    "db_read_start_epoch_ms": BASE_WINDOW_MS + int(i * 2500) - 20,
                    "db_read_end_epoch_ms": BASE_WINDOW_MS + int(i * 2500),
                    "db_orders": int(i * 80),
                    "mq_ready": 0,
                    "mq_unacked": 10,
                }
                for i in range(4)  # 0.0s, 2.5s, 5.0s, 7.5s
            ] + [
                {
                    "ts_epoch_ms": win_end + 1000,
                    "t_sec": 11.0,
                    "db_read_start_epoch_ms": win_end + 1000,
                    "db_read_end_epoch_ms": win_end + 2230,
                    "db_orders": 320,
                    "mq_ready": 0,
                    "mq_unacked": 0,
                }
            ]
            # Pad to >=6 samples without adding anything in [7.5s, 10.0s]
            overshoot_samples.insert(1, {
                "ts_epoch_ms": BASE_WINDOW_MS + 1000,
                "t_sec": 1.0,
                "db_read_start_epoch_ms": BASE_WINDOW_MS + 990,
                "db_read_end_epoch_ms": BASE_WINDOW_MS + 1000,
                "db_orders": 32,
                "mq_ready": 0,
                "mq_unacked": 10,
            })
            step_a, calib_a = self._populate_clean_step(
                run_dir, manifest, step_name="s_overshoot", samples_override=overshoot_samples
            )
            res_a = gate.verify_step_from_raw(step_a, run_dir / "manifest.json", calib_a)
            self.assertEqual(res_a["verdict"], "INCONCLUSIVE_MISSING_EVIDENCE", res_a)

            # Case B: In-window sample at -200ms (db_orders=300) + stray post-window sample at +500ms (db_orders=320).
            # Gate MUST strictly pick db_orders=300 (never 320) and record boundary_db_read_offset_ms=-200.
            mixed_samples = _make_full_window_samples(10.0, 320, persist_ratio_end=300 / 320.0)
            for s in mixed_samples:
                s["db_read_start_epoch_ms"] = s["ts_epoch_ms"] - 10
                s["db_read_end_epoch_ms"] = s["ts_epoch_ms"]
            # Move final in-window sample to -200ms
            mixed_samples[-1]["ts_epoch_ms"] = win_end - 200
            mixed_samples[-1]["t_sec"] = 9.8
            mixed_samples[-1]["db_read_start_epoch_ms"] = win_end - 210
            mixed_samples[-1]["db_read_end_epoch_ms"] = win_end - 200
            mixed_samples[-1]["db_orders"] = 300
            # Append a post-window sample with 320
            mixed_samples.append({
                "ts_epoch_ms": win_end + 500,
                "t_sec": 10.5,
                "db_read_start_epoch_ms": win_end + 490,
                "db_read_end_epoch_ms": win_end + 500,
                "db_orders": 320,
                "mq_ready": 0,
                "mq_unacked": 0,
            })
            step_b, calib_b = self._populate_clean_step(
                run_dir, manifest, step_name="s_strict_in_win", samples_override=mixed_samples, drain_sec=0.8
            )
            # The late injection read precedes the post-worker confirmation.
            # Align timing.json orders_at_inject_end to 300 (strictly in-window)
            timing_p = step_b / "timing.json"
            t_obj = json.loads(timing_p.read_text(encoding="utf-8"))
            t_obj["orders_at_inject_end"] = 300
            t_obj["joined"] = _stamp(win_end + 510)
            timing_p.write_text(json.dumps(t_obj, indent=2) + "\n", encoding="utf-8")
            res_b = gate.verify_step_from_raw(step_b, run_dir / "manifest.json", calib_b)
            self.assertEqual(res_b["verdict"], "VALID_ABOVE_CANDIDATE_SLA", res_b)
            self.assertEqual(res_b["rates"]["orders_at_inject_end"], 300)
            self.assertEqual(res_b["backlog"]["boundary_db_read_offset_ms"], -200)

            # Case C: Sample read latency > 1000ms must fail closed
            slow_samples = _make_full_window_samples(10.0, 320)
            for s in slow_samples:
                s["db_read_start_epoch_ms"] = s["ts_epoch_ms"] - 10
                s["db_read_end_epoch_ms"] = s["ts_epoch_ms"]
            slow_samples[-1]["db_read_start_epoch_ms"] = slow_samples[-1]["ts_epoch_ms"] - 1500
            step_c, calib_c = self._populate_clean_step(
                run_dir, manifest, step_name="s_slow_read", samples_override=slow_samples
            )
            res_c = gate.verify_step_from_raw(step_c, run_dir / "manifest.json", calib_c)
            self.assertEqual(res_c["verdict"], "INCONCLUSIVE_MISSING_EVIDENCE", res_c)
            self.assertTrue(any("db_read_latency_ms=1500ms" in r for r in res_c["reasons"]), res_c["reasons"])

if __name__ == "__main__":
    unittest.main()
