"""Summarize raw A/B rounds without pooling request latency across runs."""

import collections
import gzip
import json
import re
import statistics
import sys
from pathlib import Path


def peak_queue(samples, queue, index):
    values = [sample["queues"][queue][index] for sample in samples]
    return max((value for value in values if value is not None), default=None)


def verify(summary):
    stock = summary["stock"]
    return (stock["initial"] - summary["committed"] == stock["mysql"] == stock["redis"]
            and stock["minimum_bucket"] >= 0 and summary["pending_at_end"] == 0
            and not any(summary[key] for key in ("qualification_only", "committed_without_qualification",
                                                 "accepted_order_mismatches", "duplicate_acceptances",
                                                 "unexpected_committed_users")))


def resources(path, raw):
    start = raw["start_unix_ms"]
    end = start + raw["settings"]["seconds"] * 1000
    measurements = {}
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        sample = json.loads(line)
        if not start <= sample["unix_ms"] <= end:
            continue
        for container in sample["containers"]:
            service = container["Name"].removeprefix(raw["settings"]["project"] + "-").removesuffix("-1")
            usage = container["MemUsage"].split(" / ")[0]
            quantity, unit = re.fullmatch(r"([\d.]+)\s*(B|KiB|MiB|GiB)", usage).groups()
            mib = float(quantity) * {"B": 1 / 1048576, "KiB": 1 / 1024, "MiB": 1, "GiB": 1024}[unit]
            cpu = float(container["CPUPerc"].removesuffix("%"))
            measurements.setdefault(service, []).append((cpu, mib))
    return {name: {"samples": len(points), "cpu_percent_mean": round(statistics.mean(p[0] for p in points), 2),
                   "cpu_percent_max": max(p[0] for p in points), "memory_mib_max": round(max(p[1] for p in points), 2)}
            for name, points in measurements.items()}


def admission_by_second(requests):
    offsets = collections.defaultdict(list)
    for row in requests:
        if row["order"]:
            # Hutool Snowflake uses its top bits for wall-clock milliseconds.
            offsets[int(row["send_ms"] // 1000)].append((row["order"] >> 22) - row["send_ms"])
    if not offsets:
        return {}
    initial = statistics.median(offsets[min(offsets)])
    return {second: {"accepted": len(samples), "order_clock_offset_ms": round(statistics.median(samples) - initial, 1)}
            for second, samples in sorted(offsets.items())}


def round_summary(raw, resource_path):
    summary = raw["summary"]
    window = [sample for sample in raw["broker"] if 0 <= sample["time_ms"] <= raw["settings"]["seconds"] * 1000]
    observed_after_http = sorted(max(0, raw["committed"][str(row["user"])][2] - row["received_ms"])
                                 for row in raw["requests"] if row["order"] and str(row["user"]) in raw["committed"])
    p99_index = (len(observed_after_http) * 99 + 99) // 100 - 1
    return {
        "revision": raw["settings"]["revision"],
        "offered": summary["offered"], "accepted": summary["accepted"], "committed": summary["committed"],
        "commit_tps_window": summary["committed_per_second_during_window"],
        "commit_tps_through_drain": summary["committed_per_second_through_drain"],
        "http_p99_ms": summary["accepted_latency"]["p99_ms"],
        "arrival_lag_p99_ms": summary["arrival_lag"]["p99_ms"],
        "commit_observed_p99_ms": summary["submit_to_commit_observed"]["p99_ms"],
        "after_http_commit_observed_p99_ms": round(observed_after_http[p99_index], 3) if observed_after_http else None,
        "create_ready_max": peak_queue(window, "order.create.queue", 0),
        "create_unacked_max": peak_queue(window, "order.create.queue", 1),
        "dlq_ready_max": peak_queue(window, "order.dlq.queue", 0),
        "pending_max": max((sample["pending"] for sample in window), default=None),
        "invariants_ok": verify(summary) and all(data[1] == 0 for data in raw["committed"].values()),
        "http_outcomes": summary["counts"],
        "admission_by_dispatch_second": admission_by_second(raw["requests"]),
        "resources": resources(resource_path, raw),
    }


def main(path):
    report = {}
    for workload in ("normal", "peak"):
        rounds = {}
        for name in ("A1", "B1", "B2", "A2"):
            file = path / f"{name}-{workload}.json.gz"
            if file.exists():
                with gzip.open(file, "rt", encoding="utf-8") as stream:
                    rounds[name] = round_summary(json.load(stream), path / f"{name}-{workload}-resources.jsonl")
        report[workload] = {"rounds": rounds}
        sensitivity = path / f"B3-{workload}.json.gz"
        if sensitivity.exists():
            with gzip.open(sensitivity, "rt", encoding="utf-8") as stream:
                report[workload]["candidate_sensitivity"] = round_summary(
                    json.load(stream), path / f"B3-{workload}-resources.jsonl")
        if len(rounds) == 4:
            baseline = statistics.mean(rounds[key]["commit_tps_window"] for key in ("A1", "A2"))
            candidate = statistics.mean(rounds[key]["commit_tps_window"] for key in ("B1", "B2"))
            delta = (candidate / baseline - 1) * 100 if baseline else None
            report[workload]["mean_window_tps_delta_percent"] = round(delta, 2) if delta is not None else None
            report[workload]["within_ten_percent"] = delta is not None and abs(delta) <= 10
            baseline = statistics.mean(rounds[key]["commit_tps_through_drain"] for key in ("A1", "A2"))
            candidate = statistics.mean(rounds[key]["commit_tps_through_drain"] for key in ("B1", "B2"))
            report[workload]["mean_through_drain_tps_delta_percent"] = (
                round((candidate / baseline - 1) * 100, 2) if baseline else None)
            if workload == "normal":
                report[workload]["candidate_accepted_p99_below_100ms"] = all(
                    rounds[key]["http_p99_ms"] is not None and rounds[key]["http_p99_ms"] < 100 for key in ("B1", "B2"))
    print(json.dumps(report, indent=2))
    return (all(workload.get("within_ten_percent", False) for workload in report.values())
            and report["normal"].get("candidate_accepted_p99_below_100ms", False)
            and all(round_data["invariants_ok"] for workload in report.values()
                    for round_data in workload["rounds"].values()))


if __name__ == "__main__":
    raise SystemExit(not main(Path(sys.argv[1])))
