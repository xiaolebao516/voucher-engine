"""Offline replay of the QPC control. No sockets, Docker or services."""
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import openloop_capacity_gate as gate
import openloop_qpc as qpc


def fixture(directory):
    zero = 1_770_000_000_000
    anchor = dict(origin_ns="9000000000", t_us=-250000, wall_ms=zero-250, qpc_ns=8750000000)
    trace = dict(anchor=anchor, issued=[], events=[], controller_cpu_pct=2, mode="null-calib", fingerprint="test")
    for p in range(4):
        report = dict(schema_version=qpc.BASIS, proc_id=p, mode="null-calib", lanes=128,
                      target_host=gate.PINNED_NULL_HOST, target_port=gate.PINNED_NULL_PORT,
                      accepted_total=7500, max_in_flight=1, client_cpu_pct=4, client_event_loop_p99_ms=1,
                      guest_pairs=[[i, i*1000, zero+i*1000+(1909 if i == 4 else 0)] for i in range(15)])
        (directory / f"client_p{p}.json").write_text(json.dumps(report))
        (directory / f"confirmed_p{p}.txt").write_text("".join(
            f"{p*7500+i+1}\t{50_000_000+p*1_000_000_000+i}\n" for i in range(7500)))
    for i in range(7500):
        t = i*2_000_000
        trace["issued"].append([t, zero+i*2])
        for p in range(4):
            trace["events"].append([t+500000, zero+i*2, p, i, "w", 50_000_000+p*1_000_000_000+i])
            trace["events"].append([t+1000000, zero+i*2+1, p, i, "success", [200, str(p*7500+i+1)]])
    trace["events"].sort()
    return trace


class QpcTests(unittest.TestCase):
    def test_exclusive_actual_receipts_and_guest_steps(self):
        with tempfile.TemporaryDirectory() as td:
            d = Path(td)
            trace = fixture(d)
            trace["events"][-1][:2] = [15_000_000_000, 1_770_000_015_000]
            (d / "qpc.json").write_text(json.dumps(trace))
            manifest = d / "manifest.json"
            manifest.write_text(json.dumps(dict(config_fingerprint="test", project="test")))
            report = gate.run_calib_gate(d, manifest)
            self.assertEqual(report["verdict"], "PASS", report)
            self.assertEqual(report["clock_basis"], qpc.BASIS)
            self.assertFalse(report["guest_clock_eligible"])
            m = qpc.replay(d, "null-calib", "test")
            self.assertEqual((m["written_in_window"], m["accepted_in_window"], m["accepted_total"]),
                             (30000, 29999, 30000))
            self.assertEqual(m["fleet_window_series"][-1]["accepted_cum"], 29999)
            trace["events"][-5][0:2] = [15_000_000_000, 1_770_000_015_000]
            trace["events"].sort(key=lambda e: e[0])
            (d / "qpc.json").write_text(json.dumps(trace))
            self.assertEqual(qpc.replay(d, "null-calib", "test")["written_in_window"], 29999)

    def test_bad_qpc_and_missing_or_mismatched_events_fail_closed(self):
        with tempfile.TemporaryDirectory() as td:
            d = Path(td)
            trace = fixture(d)
            for idx, value in [(1, 1_770_000_000_050), (5, 7), (4, "success")]:
                original = trace["events"][0][idx]
                trace["events"][0][idx] = value
                (d / "qpc.json").write_text(json.dumps(trace))
                with self.assertRaises(ValueError):
                    qpc.replay(d, "null-calib", "test")
                trace["events"][0][idx] = original
            trace["events"][4][5] = [503, "1"]
            (d / "qpc.json").write_text(json.dumps(trace))
            with self.assertRaises(ValueError):
                qpc.replay(d, "null-calib", "test")
            trace["events"][4][5] = [200, "1"]
            trace["events"].pop()
            (d / "qpc.json").write_text(json.dumps(trace))
            with self.assertRaises(ValueError):
                qpc.replay(d, "null-calib", "test")

    def test_calibration_requires_matching_raw_host_evidence(self):
        with tempfile.TemporaryDirectory() as td:
            d = Path(td)
            trace = fixture(d)
            (d / "qpc.json").write_text(json.dumps(trace))
            manifest = d / "manifest.json"
            manifest.write_text(json.dumps(dict(config_fingerprint="test", project="test")))
            report = gate.run_calib_gate(d, manifest)
            path = d / "calib_verdict.json"
            self.assertTrue(gate._matching_qpc_calibration(report, path, manifest))
            self.assertFalse(gate._matching_qpc_calibration({**report, "clock_basis": "shared_loadgen_hrtime"},
                                                             path, manifest))
            trace["controller_cpu_pct"] = 76
            (d / "qpc.json").write_text(json.dumps(trace))
            self.assertFalse(gate._matching_qpc_calibration(report, path, manifest))
            self.assertEqual(gate.run_calib_gate(d, manifest)["verdict"], "FAIL_CALIBRATION")
            with self.assertRaises(ValueError):
                gate.summarize_ladder([{"clock_basis": qpc.BASIS, "verdict": "SAFE"}])

    def test_db_completion_uses_receipts_at_that_instant(self):
        rows = []
        for us, n in [(10000, 0), (900000, 1), (1900000, 2), (2000001, 4)]:
            rows.append(dict(db_stamp={"t_us": us}, mq_stamp={"t_us": us+10}, db_orders=n,
                             mq_ready=0, mq_unacked=0, db_read_end_us=us, db_read_start_us=us-5,
                             mq_read_end_us=us+10, mq_read_start_us=us))
        info, errors = gate._parse_inject_samples(rows, 2, [], [100000000, 1100000000, 1950000000])
        self.assertFalse(errors)
        self.assertEqual(info["accept_minus_persist_max"], 0)
        self.assertEqual(info["orders_at_inject_end"], 2)

    def test_host_read_stamps_and_post_tail_confirmation(self):
        epoch = 1_770_000_000_000

        def stamp(ms):
            return dict(wall_ms=epoch+ms, t_us=ms*1000, qpc_ns=9000000000+ms*1000000, origin_ns="9000000000")

        def sample(ms, orders):
            row = dict(db_orders=orders, mq_ready=0, mq_unacked=0, mq_messages=0,
                       db_stamp=stamp(ms), mq_stamp=stamp(ms+10), ts_epoch_ms=epoch+ms, t_sec=ms/1000)
            for service, when in (("db", ms), ("mq", ms+10)):
                for key, offset in (("start", when-5), ("end", when)):
                    row[f"{service}_read_{key}_us"] = offset * 1000
                    row[f"{service}_read_{key}_epoch_ms"] = epoch + offset
            return row

        client = dict(clock_basis=qpc.BASIS, window_start_epoch_ms=epoch, window_end_epoch_ms=epoch+2000,
                      window_start_mono_ns="9000000000", actual_finish_offset_us=2030000, accepted_total=4)
        timing = dict(clock_basis=qpc.BASIS, anchor=stamp(-250), joined=stamp(2040), inject_sec=2,
                      settled=True, persisted_at_drain_end=4, drain_end_epoch_ms=epoch+2110,
                      drain_sec=.11, verified=stamp(2300), verify_wait_sec=.3)
        samples, drains = [sample(10, 0), sample(1900, 3)], [sample(2100, 4)]
        self.assertIsNone(gate._check_timeline(timing, client, samples, drains, 4))
        for key, value in (("joined", stamp(2020)), ("drain_sec", .1), ("verified", stamp(2050))):
            self.assertTrue(gate._check_timeline({**timing, key: value}, client, samples, drains, 4))
        drains[0]["mq_stamp"]["qpc_ns"] += 1_000_000
        self.assertTrue(gate._check_timeline(timing, client, samples, drains, 4))
