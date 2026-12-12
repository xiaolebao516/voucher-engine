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
            "messages": ready + unacked,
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

        # Delayed management counts reach the exact expected value before deadline.
        snaps = [_snap(0), _snap(0), _snap(200)]
        with patch.object(fh, "queue_snapshot", side_effect=snaps) as read, \
                patch.object(fh.time, "monotonic", side_effect=[0.0, 0.1, 0.6, 0.7, 1.2, 1.3]), \
                patch.object(fh.time, "sleep") as sleep_mock:
            snap, seeded = fh.wait_queue_seeded("order.create.queue", 200)
        self.assertTrue(seeded)
        self.assertEqual(snap, _snap(200))
        self.assertEqual(read.call_count, 3)
        self.assertEqual(sleep_mock.call_count, 2)

        with patch.object(fh, "queue_snapshot", return_value=_snap(200)), \
                patch.object(fh.time, "monotonic", return_value=0.0), \
                patch.object(fh.time, "sleep") as sleep_mock:
            self.assertEqual(fh.wait_queue_seeded("order.create.queue", 200), (_snap(200), True))
        sleep_mock.assert_not_called()

        inconsistent = _snap(200)
        inconsistent["order.create.queue"]["messages"] = 199
        for bad in (_snap(0, consumers=1), _snap(100, unacked=1), _snap(201), _snap(-1), inconsistent):
            with self.subTest(bad=bad), \
                    patch.object(fh, "queue_snapshot", return_value=bad), \
                    patch.object(fh.time, "monotonic", return_value=0.0), \
                    patch.object(fh.time, "sleep") as sleep_mock:
                self.assertEqual(fh.wait_queue_seeded("order.create.queue", 200), (bad, False))
            sleep_mock.assert_not_called()

        # A snapshot completing after the deadline cannot establish success,
        # even if its count is correct.
        with patch.object(fh, "queue_snapshot", return_value=_snap(200)) as read, \
                patch.object(fh.time, "monotonic", side_effect=[0.0, 15.1]):
            self.assertEqual(fh.wait_queue_seeded("order.create.queue", 200), (_snap(200), False))
        read.assert_called_once()

        # No new snapshot may start after the polling deadline.
        with patch.object(fh, "queue_snapshot", return_value=_snap(0)) as read, \
                patch.object(fh.time, "monotonic", side_effect=[0.0, 14.8, 15.0]), \
                patch.object(fh.time, "sleep") as sleep_mock:
            self.assertEqual(fh.wait_queue_seeded("order.create.queue", 200), (_snap(0), False))
        read.assert_called_once()
        self.assertAlmostEqual(sleep_mock.call_args.args[0], 0.2)

        # The actual S4a caller must return INVALID and never start the app
        # when the read completed too late, even with exact counts.
        with patch.object(fh, "check_comp_keys", return_value={"ok": True}), \
                patch.object(fh.h, "stop_app"), \
                patch.object(fh, "reset_synthetic_voucher"), \
                patch.object(fh.h, "redis"), \
                patch.object(fh, "publish_mq_messages") as publish, \
                patch.object(fh, "wait_queue_seeded", return_value=(_snap(200), False)) as wait, \
                patch.object(fh.h, "start_app") as start:
            rc, report, meta = fh.run_s4a_intrabatch()
        self.assertEqual(rc, fh.h.EXIT_INVALID)
        self.assertEqual(report["verdict"], "INVALID")
        self.assertEqual(report["pre_snap"], _snap(200))
        self.assertIsNone(meta)
        self.assertEqual(len(publish.call_args.args[0]), 200)
        wait.assert_called_once_with("order.create.queue", 200)
        start.assert_not_called()


if __name__ == "__main__":
    unittest.main()
