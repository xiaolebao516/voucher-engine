"""Sanitized offline tests for p0-fault-s4a-seed-wait.patch.

No live Docker, RabbitMQ, credentials, or scenario execution.
Requires S4A_SEED_WAIT_PATCHED_DIR pointing to a copy containing the patched
p0v_fault_harness.py and its companion p0v_harness.py.
"""
import importlib.util
import os
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

PATCH = Path(__file__).with_name("p0-fault-s4a-seed-wait.patch")
PATCHED_DIR = os.environ.get("S4A_SEED_WAIT_PATCHED_DIR")


def _snap(ready: int, *, unacked: int = 0, consumers: int = 0) -> dict:
    return {
        "order.create.queue": {
            "ready": ready,
            "unacked": unacked,
            "consumers": consumers,
        }
    }


def _load_patched_fault_module(patched_dir: Path):
    harness_path = patched_dir / "p0v_harness.py"
    fault_path = patched_dir / "p0v_fault_harness.py"
    h_spec = importlib.util.spec_from_file_location("p0v_harness", harness_path)
    assert h_spec and h_spec.loader
    h_mod = importlib.util.module_from_spec(h_spec)
    sys.modules["p0v_harness"] = h_mod
    h_spec.loader.exec_module(h_mod)

    f_spec = importlib.util.spec_from_file_location("s4a_seed_wait_fault_under_test", fault_path)
    assert f_spec and f_spec.loader
    f_mod = importlib.util.module_from_spec(f_spec)
    sys.modules[f_spec.name] = f_mod
    f_spec.loader.exec_module(f_mod)
    return f_mod


class S4aSeedWaitPatchTest(unittest.TestCase):
    def test_patch_scope_is_minimal_and_preserves_guards(self):
        text = PATCH.read_text(encoding="utf-8")
        files = [ln[6:] for ln in text.splitlines() if ln.startswith("--- a/")]
        self.assertEqual(files, ["p0v_fault_harness.py"])
        added = "\n".join(
            ln[1:] for ln in text.splitlines()
            if ln.startswith("+") and not ln.startswith("+++")
        )
        for forbidden in ("purge", "FLUSHDB", "ve-p0v2", "ve-p0vs2re", "finservice", "docker kill"):
            self.assertNotIn(forbidden, added)
        self.assertIn("wait_queue_seeded", added)
        self.assertIn('oc["unacked"] != 0', added)
        self.assertIn('oc["consumers"] != 0', added)

    def test_wait_queue_seeded_behavior(self):
        self.assertTrue(
            PATCHED_DIR,
            "Set S4A_SEED_WAIT_PATCHED_DIR to a directory with patched p0v_fault_harness.py and p0v_harness.py",
        )
        fh = _load_patched_fault_module(Path(PATCHED_DIR))
        self.assertEqual(fh.S4A_SEED_WAIT_SEC, 15.0)
        self.assertEqual(fh.S4A_SEED_POLL_INTERVAL_SEC, 0.5)

        # 1. Delayed RabbitMQ management stats: ready 0 -> 0 -> 200 within bound
        snaps = iter([_snap(0), _snap(0), _snap(200)])
        clock = iter([0.0, 0.5, 1.0])
        with patch.object(fh, "queue_snapshot", side_effect=lambda: next(snaps)), \
                patch.object(fh.time, "monotonic", side_effect=lambda: next(clock)), \
                patch.object(fh.time, "sleep") as sleep_mock:
            res = fh.wait_queue_seeded("order.create.queue", 200, timeout_sec=15.0, poll_interval=0.5)
        self.assertEqual(res["order.create.queue"]["ready"], 200)
        self.assertEqual(res["order.create.queue"]["consumers"], 0)
        self.assertEqual(sleep_mock.call_count, 2)

        # 2. Immediate ready==200 returns without sleeping
        with patch.object(fh, "queue_snapshot", return_value=_snap(200)), \
                patch.object(fh.time, "monotonic", return_value=0.0), \
                patch.object(fh.time, "sleep") as sleep_mock:
            res = fh.wait_queue_seeded("order.create.queue", 200)
        self.assertEqual(res["order.create.queue"]["ready"], 200)
        self.assertEqual(sleep_mock.call_count, 0)

        # 3. Fail-closed immediately if consumers!=0, unacked!=0, or ready>expected
        for bad in (_snap(0, consumers=1), _snap(100, unacked=1), _snap(201)):
            with self.subTest(bad=bad), \
                    patch.object(fh, "queue_snapshot", return_value=bad), \
                    patch.object(fh.time, "monotonic", return_value=0.0), \
                    patch.object(fh.time, "sleep") as sleep_mock:
                res = fh.wait_queue_seeded("order.create.queue", 200)
            self.assertEqual(res, bad)
            self.assertEqual(sleep_mock.call_count, 0)

        # 4. Bounded timeout returns stale ready < 200 so S4a still fails closed as INVALID
        clock_timeout = iter([0.0, 5.0, 10.0, 15.0])
        with patch.object(fh, "queue_snapshot", return_value=_snap(0)), \
                patch.object(fh.time, "monotonic", side_effect=lambda: next(clock_timeout)), \
                patch.object(fh.time, "sleep") as sleep_mock:
            res = fh.wait_queue_seeded("order.create.queue", 200, timeout_sec=15.0, poll_interval=0.5)
        self.assertEqual(res["order.create.queue"]["ready"], 0)
        self.assertEqual(sleep_mock.call_count, 2)


if __name__ == "__main__":
    unittest.main()
