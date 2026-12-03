"""Verify the measured difference between the baseline and recovery candidate."""
import argparse
import json
from pathlib import Path
import re


def read_run(path):
    data = json.loads((path / "raw.json").read_text(encoding="utf-8"))
    logs = (path / "app.log").read_text(encoding="utf-8")
    assert data["events"][-1]["label"] == "complete", path
    return data, logs


def event(data, label, voucher=None):
    return next(entry for entry in data["events"]
                if entry["label"] == label and (voucher is None or entry["voucher"] == voucher))


def verify(baseline, candidate):
    for data, logs in (baseline, candidate):
        assert "injection-precondition-failed" not in logs
        assert "broker-routed-then-exception user=91003" in logs
        assert "before-publish-failed user=91002" in logs
        assert "after-reserve-halt user=91001" in logs
        assert event(data, "restart_requested")["process_exit"] == 86
        for voucher in (8101, 8102, 8103, 8104):
            row = event(data, "final", voucher)
            assert row["duplicate_db_users"] == 0 and row["oversell"] == 0, row
            assert len(row["orders"]) + row["db_stock"] == row["initial_stock"], row
        assert len(event(data, "final", 8104)["orders"]) == 5

    a, a_logs = baseline
    b, b_logs = candidate
    assert "rollback-unavailable user=91002" in a_logs
    assert not event(a, "halt_before_restart")["pending"]
    assert [item["payload"]["userId"] for item in event(b, "halt_before_restart")["pending"]] == ["91001"]
    assert event(a, "halt_after_restart")["redis_only_users"] == [91001]
    assert event(a, "send_failure_recovery_window")["redis_only_users"] == [91002]
    assert event(a, "ambiguous_routed")["db_only_users"] == [91003]
    assert event(a, "ambiguous_routed")["redis_stock"] == 2
    assert event(b, "ambiguous_routed")["redis_stock"] == 1
    assert "订单号" in event(a, "ambiguous_spare_capacity_probe")["body"]
    assert "订单号" not in event(b, "ambiguous_spare_capacity_probe")["body"]
    assert event(a, "final", 8103)["redis_only_users"] == [91113]
    assert event(b, "halt_order_lookup")["status"] == 200
    lookup = json.loads(event(b, "halt_order_lookup")["body"])
    assert lookup["orderId"] == str(event(b, "halt_after_restart")["orders"][0]["order"])
    for voucher in (8101, 8102, 8103, 8104):
        row = event(b, "final", voucher)
        assert row["redis_stock"] == row["db_stock"], row
        assert not any(row[key] for key in ("redis_only_users", "db_only_users", "pending")), row
    assert [order["user"] for order in event(b, "final", 8101)["orders"]] == [91001, 91101]
    assert [order["user"] for order in event(b, "final", 8102)["orders"]] == [91002, 91102]
    assert [order["user"] for order in event(b, "final", 8103)["orders"]] == [91003, 91103]
    for data, logs, expected_minimum in ((a, a_logs, 1), (b, b_logs, 2)):
        orders = re.findall(r"FAULT_EXPERIMENT delivery user=91004 order=(\d+)", logs)
        assert len(orders) >= expected_minimum and len(set(orders)) == 1, orders
        assert str(event(data, "final", 8104)["orders"][0]["order"]) == orders[0]
        assert data["events"].index(event(data, "backlog_released")) > data["events"].index(
            event(data, "backlog_replay_window"))
    assert event(b, "backlog_replay_window")["pending"]


def verify_bursts(baseline, candidate):
    for data, expected_old in ((baseline[0], 0), (candidate[0], 160)):
        old_requests = event(data, "burst_old_requests")["requests"]
        fresh_requests = event(data, "burst_fresh_requests")["requests"]
        old_users = list(range(92000, 92160))
        fresh_users = list(range(93000, 93040))
        assert [item["user"] for item in old_requests] == old_users
        assert [item["user"] for item in fresh_requests] == fresh_users
        assert event(data, "unroutable_confirmed")["returned_users"] == old_users
        pre = event(data, "unroutable_before_restore")
        assert len(pre["pending"]) == expected_old and not pre["orders"]
        assert pre["redis_stock"] == 220 - expected_old and pre["db_stock"] == 220
        expected_requests = old_requests + fresh_requests if expected_old else fresh_requests
        expected_orders = {item["user"]: int(item["body"].rsplit("：", 1)[-1])
                           for item in expected_requests}
        end = event(data, "burst_final")
        assert end["redis_stock"] == end["db_stock"] == 220 - len(expected_orders)
        assert end["redis_users"] == sorted(expected_orders)
        assert {row["user"]: row["order"] for row in end["orders"]} == expected_orders
        assert not any(end[key] for key in ("pending", "duplicate_db_users", "oversell"))
    b = candidate[0]
    before_fresh = event(b, "recovery_in_progress_before_fresh")
    assert 0 < before_fresh["pending"] < 160
    assert before_fresh["elapsed_seconds"] < event(b, "burst_fresh_requests")["elapsed_seconds"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--bursts", nargs=2, type=Path, metavar=("BASELINE", "CANDIDATE"))
    args = parser.parse_args()
    verify(read_run(args.baseline), read_run(args.candidate))
    if args.bursts:
        verify_bursts(*map(read_run, args.bursts))
    print("Verified fault markers, exact user identities, inventory, and replay idempotency.")
