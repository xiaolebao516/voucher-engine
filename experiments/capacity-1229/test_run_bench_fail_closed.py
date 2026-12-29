#!/usr/bin/env python3
"""Unit tests for fail-closed RabbitMQ Management /api/queues/%2f parsing in run_bench.py."""

import json
import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import run_bench as rb


class RunBenchFailClosedParserTest(unittest.TestCase):
    def setUp(self):
        self.tqs = rb.all_tracked_queues(4)
        self.oqs = rb.order_queue_names(4)
        self.assertEqual(len(self.tqs), 9)
        self.assertEqual(len(self.oqs), 4)

    def _valid_payload(self):
        return [
            {
                "name": q,
                "durable": True,
                "messages_ready": 0,
                "messages_unacknowledged": 0,
            }
            for q in self.tqs
        ]

    def test_01_valid_nine_durable_zero_queues(self):
        qs = rb.parse_mq_queues_payload(json.dumps(self._valid_payload()), self.tqs)
        self.assertTrue(rb.all_tracked_queues_clean(qs, self.tqs))
        self.assertEqual(rb.sum_order_queues(qs, self.oqs), (0, 0))

    def test_02_missing_tracked_queue_fails_closed(self):
        payload = self._valid_payload()[:-1]
        qs = rb.parse_mq_queues_payload(json.dumps(payload), self.tqs)
        self.assertFalse(rb.all_tracked_queues_clean(qs, self.tqs))

    def test_03_missing_messages_ready_fails_closed(self):
        payload = self._valid_payload()
        del payload[0]["messages_ready"]
        qs = rb.parse_mq_queues_payload(json.dumps(payload), self.tqs)
        self.assertFalse(qs[self.tqs[0]]["valid"])
        self.assertFalse(rb.all_tracked_queues_clean(qs, self.tqs))
        self.assertEqual(rb.sum_order_queues(qs, self.oqs), (-1, -1))

    def test_04_missing_messages_unacknowledged_fails_closed(self):
        payload = self._valid_payload()
        del payload[0]["messages_unacknowledged"]
        qs = rb.parse_mq_queues_payload(json.dumps(payload), self.tqs)
        self.assertFalse(qs[self.tqs[0]]["valid"])
        self.assertFalse(rb.all_tracked_queues_clean(qs, self.tqs))
        self.assertEqual(rb.sum_order_queues(qs, self.oqs), (-1, -1))

    def test_05_bool_as_int_fails_closed(self):
        payload = self._valid_payload()
        payload[0]["messages_ready"] = False
        qs = rb.parse_mq_queues_payload(json.dumps(payload), self.tqs)
        self.assertFalse(qs[self.tqs[0]]["valid"])
        self.assertFalse(rb.all_tracked_queues_clean(qs, self.tqs))

    def test_06_string_or_float_non_int_fails_closed(self):
        for bad_val in ("0", 0.0, None):
            payload = self._valid_payload()
            payload[1]["messages_unacknowledged"] = bad_val
            qs = rb.parse_mq_queues_payload(json.dumps(payload), self.tqs)
            self.assertFalse(qs[self.tqs[1]]["valid"], f"Expected invalid for {bad_val!r}")
            self.assertFalse(rb.all_tracked_queues_clean(qs, self.tqs))

    def test_07_negative_count_fails_closed(self):
        payload = self._valid_payload()
        payload[0]["messages_ready"] = -1
        qs = rb.parse_mq_queues_payload(json.dumps(payload), self.tqs)
        self.assertFalse(qs[self.tqs[0]]["valid"])
        self.assertFalse(rb.all_tracked_queues_clean(qs, self.tqs))

    def test_08_non_durable_or_non_bool_durable_fails_closed(self):
        for bad_durable in (False, "true", None, 1):
            payload = self._valid_payload()
            payload[0]["durable"] = bad_durable
            qs = rb.parse_mq_queues_payload(json.dumps(payload), self.tqs)
            self.assertFalse(rb.all_tracked_queues_clean(qs, self.tqs), f"Expected fail for durable={bad_durable!r}")

    def test_09_nonzero_ready_or_unacked_fails_clean_gate(self):
        payload = self._valid_payload()
        payload[2]["messages_unacknowledged"] = 1
        qs = rb.parse_mq_queues_payload(json.dumps(payload), self.tqs)
        self.assertTrue(qs[self.tqs[2]]["valid"])
        self.assertFalse(rb.all_tracked_queues_clean(qs, self.tqs))
        self.assertEqual(rb.sum_order_queues(qs, self.oqs), (0, 1))

    def test_10_empty_or_malformed_json_fails_closed(self):
        for raw in ("", "{", json.dumps({"not": "a list"})):
            qs = rb.parse_mq_queues_payload(raw, self.tqs)
            self.assertFalse(rb.all_tracked_queues_clean(qs, self.tqs))


if __name__ == "__main__":
    unittest.main(verbosity=2)
