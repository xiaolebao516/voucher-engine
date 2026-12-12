"""Deterministic replay of the clock-only transport. No Docker or HTTP."""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import openloop_host_clock_probe as probe


def trace():
    rows = []
    for i, dt in enumerate(probe.OFFSETS):
        sent = dt + 1_000_000_000
        rows.append(dict(seq=i, due_ns=sent, sent_ns=sent, recv_ns=sent + 1_000_000,
                         sent_utc_ns=sent, recv_utc_ns=sent + 1_000_000, mask=15,
                         guest_ns=sent, guest_wall_ms=sent // 1_000_000))
    return rows


class HostClockTests(unittest.TestCase):
    def test_guest_steps_never_retime_host_or_clear_guest_gate(self):
        rows = trace()
        for jump in (+1909, -1980):
            rows[15]["guest_wall_ms"] = rows[15]["guest_ns"] // 1_000_000 + jump
            report = probe.summarize(rows)
            self.assertTrue(report["transport_ok"])
            self.assertFalse(report["guest_clock_ok"])
            self.assertEqual(report["confirmed_before_stop"], 7500)
            self.assertEqual(report["due_to_ack_p99_ms"], 1)
            self.assertNotIn("verdict", report)

    def test_host_step_and_guest_rate_error_are_separate(self):
        rows = trace()
        for r in rows:
            r["guest_ns"] = r["guest_ns"] * 94 // 100
            r["guest_wall_ms"] = r["guest_ns"] // 1_000_000
        report = probe.summarize(rows)
        self.assertTrue(report["transport_ok"])
        self.assertFalse(report["guest_clock_ok"])
        rows[4]["sent_utc_ns"] += 50_000_000
        self.assertFalse(probe.summarize(rows)["transport_ok"])

    def test_stop_is_exclusive_and_delay_is_bounded(self):
        rows = trace()
        rows[-1]["recv_ns"] += 1_000_000
        rows[-1]["recv_utc_ns"] += 1_000_000
        self.assertEqual(probe.summarize(rows)["confirmed_before_stop"], 7499)
        rows[-1]["recv_ns"] += 49_000_000
        rows[-1]["recv_utc_ns"] += 49_000_000
        self.assertFalse(probe.summarize(rows)["transport_ok"])

    def test_missing_duplicated_early_or_incomplete_marker_rejected(self):
        rows = trace()
        for patch in ({"seq": 8}, {"mask": 7}, {"sent_ns": 1}, {"recv_ns": 0}, {"due_ns": 5}):
            with self.assertRaises(ValueError):
                probe.summarize(rows[:9] + [{**rows[9], **patch}] + rows[10:])
        with self.assertRaises(ValueError):
            probe.summarize(rows[:-1])

    def test_busy_pipe_fails_despite_complete_replies(self):
        rows = trace()
        for r in rows[probe.IDLE:]:
            r["recv_ns"] += 10_000_000
            r["recv_utc_ns"] += 10_000_000
        result = probe.summarize(rows)
        self.assertEqual(result["due_to_ack_p99_ms"], 11)
        self.assertFalse(result["transport_ok"])
