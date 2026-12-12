"""Independent Windows measurement for the fixed 2k control.

Use run-calib and run-step with --windows-qpc on a fresh prepared stack.
QPC determines the schedule, socket-finish and successful-response receipt
bounds, audit read confirmations and post-tail settlement. The pipe adds
delay. Counts are lower bounds and latencies are upper bounds. Guest clock
samples remain diagnostic and cannot qualify the original clock gate.
"""
import json
import math
import queue
import subprocess
import sys
import threading
import time
from collections import Counter

BASIS = "windows-qpc-v1"
STEP_NS = 2_000_000  # 500 markers/s, one request per worker and marker
SECOND = 1_000_000_000


def require_config(mode, rate, duration, procs, lanes):
    if sys.platform != "win32" or "QueryPerformanceCounter" not in time.get_clock_info("perf_counter").implementation:
        raise RuntimeError("Windows QPC required")
    if (rate, duration, procs, lanes) != (2000, 15 if mode == "null-calib" else 30, 4, 128):
        raise ValueError("QPC control requires 2k, 4x128, 15s calibration or 30s step")


class Session:
    """Absolute open-loop schedule. Neither acknowledgements nor audit I/O pace the sender."""

    def __init__(self, command, root, output, mode, fingerprint):
        self.output = output
        self.mode = mode
        self.fingerprint = fingerprint
        self.count = 7500 if mode == "null-calib" else 15000
        self.cancelled = threading.Event()
        self.issued, self.events = [], []
        self.ready = queue.Queue()
        self.proc = subprocess.Popen(command + ["--windows-qpc"], cwd=root, stdin=subprocess.PIPE,
                                     stdout=subprocess.PIPE)
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.writer = threading.Thread(target=self._send, daemon=True)
        self.reader.start()
        try:
            if self.ready.get(timeout=45) != b"ready":
                raise RuntimeError("missing four-worker QPC barrier")
        except BaseException:
            self.proc.stdin.close()
            self.proc.wait(timeout=10)
            raise
        now = time.perf_counter_ns()
        self.origin = now + 250_000_000
        self.anchor = dict(origin_ns=str(self.origin), t_us=-250000, qpc_ns=now,
                           wall_ms=time.time_ns() // 1_000_000)
        self.cpu_start = time.process_time_ns()
        self.writer.start()

    def _read(self):
        self.ready.put(self.proc.stdout.readline().strip())
        for line in self.proc.stdout:
            self.events.append((time.perf_counter_ns(), time.time_ns() // 1_000_000, line))

    def _send(self):
        with self.proc.stdin as pipe:
            for i in range(self.count):
                packet = f"{i}\n".encode()
                due = self.origin + i * STEP_NS
                while (left := due - time.perf_counter_ns()) > 0:
                    time.sleep(left / SECOND)
                now = time.perf_counter_ns()
                if self.cancelled.is_set() or now >= self.origin + self.count * STEP_NS:
                    break
                self.issued.append([now - self.origin, time.time_ns() // 1_000_000])
                pipe.write(packet)
                pipe.flush()

    def stamp(self):
        now = time.perf_counter_ns()
        return dict(origin_ns=str(self.origin), qpc_ns=now, t_us=(now - self.origin) // 1000,
                    wall_ms=time.time_ns() // 1_000_000)

    def cancel(self):
        self.cancelled.set()
        self.writer.join(timeout=3)
        self.proc.wait(timeout=30)

    def join(self):
        self.writer.join(timeout=self.count / 500 + 5)
        rc = self.proc.wait(timeout=40)
        self.reader.join(timeout=5)
        if rc or len(self.issued) != self.count or self.reader.is_alive() or self.writer.is_alive():
            raise RuntimeError("incomplete QPC stream")
        self.cpu_pct = (time.process_time_ns() - self.cpu_start) * 100 / (self.count * STEP_NS)
        self.proc.stdout.close()
        while (left := self.origin + self.count * STEP_NS - time.perf_counter_ns()) > 0:
            time.sleep(left / SECOND)
        return self.stamp()

    def save(self):
        trace = dict(mode=self.mode, fingerprint=self.fingerprint, anchor=self.anchor,
                     controller_cpu_pct=self.cpu_pct,
                     issued=self.issued, events=[[ns - self.origin, wall, *json.loads(line)]
                                                 for ns, wall, line in self.events])
        with (self.output / "qpc.json").open("x", encoding="utf-8") as f:
            json.dump(trace, f, separators=(",", ":"))


def replay(folder, mode, fingerprint):
    """Derive every window count from QPC receipt time. Reject missing or duplicated evidence."""
    data = json.loads((folder / "qpc.json").read_text(encoding="utf-8"))
    duration = 15 if mode == "null-calib" else 30
    count = duration * 500
    end = duration * SECOND
    anchor = data["anchor"]
    issued = data["issued"]
    origin = int(anchor["origin_ns"])
    if (data["fingerprint"] != fingerprint or data["mode"] != mode or len(issued) != count
            or origin <= 0 or anchor["t_us"] != -250000 or anchor["qpc_ns"] != origin - 250_000_000):
        raise ValueError("QPC origin/configuration mismatch")
    epoch = anchor["wall_ms"] + 250
    drift = 0

    def check_host(ns, wall, previous):
        nonlocal drift
        delta = wall - epoch - ns / 1e6
        if (type(ns) is not int or type(wall) is not int or ns < 0
                or ns < previous[0] or max(abs(delta), abs(delta - previous[1])) >= 50):
            raise ValueError("invalid QPC/UTC pair or drift >=50ms")
        drift = max(drift, abs(delta), abs(delta - previous[1]))
        return ns, delta

    prev = (0, 0)
    for i, (ns, wall) in enumerate(issued):
        prev = check_host(ns, wall, prev)
        if not i * STEP_NS <= ns < end or ns - i * STEP_NS > 50_000_000:
            raise ValueError("early, late or misaligned QPC release")

    writes, completed, confirmed = {}, set(), [set() for _ in range(4)]
    delays, e2e, resp, accepted_ns = [], [], [], []
    cats = Counter()
    uncertain = 0
    series = [Counter() for _ in range(duration)]
    prev = (0, 0)
    for ns, wall, p, i, kind, value in data["events"]:
        prev = check_host(ns, wall, prev)
        if (type(p) is not int or not 0 <= p < 4 or type(i) is not int or not 0 <= i < count
                or ns < issued[i][0] or (p, i) in completed):
            raise ValueError("bad worker, slot, chronology or duplicate completion")
        uid = 50_000_000 + p * 1_000_000_000 + i
        if kind == "w":
            if value != uid or (p, i) in writes:
                raise ValueError("invalid request finish acknowledgement")
            writes[p, i] = ns
            delays.append(ns - i * STEP_NS)
            if ns < end:
                series[ns // SECOND]["written_cum"] += 1
            continue
        if (p, i) not in writes or kind == "drop":
            raise ValueError("no actual write for completion or lane saturation")
        completed.add((p, i))
        cats[kind] += 1
        if ns < end:
            series[ns // SECOND]["completed_cum"] += 1
        if kind == "success":
            if not isinstance(value, list) or len(value) != 2 or value[0] != 200:
                raise ValueError("missing HTTP 200 receipt")
            value = value[1]
            if not isinstance(value, str) or not value.isascii() or not value.isdecimal():
                raise ValueError("missing accepted order ID")
            confirmed[p].add(f"{value}\t{uid}")
            e2e.append(ns - i * STEP_NS)
            resp.append(ns - issued[i][0])  # upper bound, not guest HTTP duration
            if ns < end:
                series[ns // SECOND]["accepted_cum"] += 1
                accepted_ns.append(ns)
        elif kind == "success_no_id" or kind.startswith(("http_", "err_")):
            uncertain += 1
        elif kind not in ("sold_out", "duplicate_user", "rate_limited", "unavailable", "biz_rejected"):
            raise ValueError("unknown response category")
    if len(completed) != 4 * count or len(writes) != 4 * count:
        raise ValueError("incomplete QPC writes or responses")
    starts = [writes[p, 0] for p in range(4)]
    # Recheck the transport bound on each worker every second. Actual
    # writes include IPC and socket delay, so this is a conservative check.
    if any(writes[p, i] - i * STEP_NS > 50_000_000
           for p in range(4) for i in range(0, count, 500)):
        raise ValueError("per-second write acknowledgement exceeds 50ms")
    controller = data["controller_cpu_pct"]
    if type(controller) not in (float, int) or not math.isfinite(controller) or controller < 0:
        raise ValueError("invalid controller CPU")
    cpu, loop, peak = [controller], [], []
    guest_drift = 0
    target = ("cap-openloop-null", 8099) if mode == "null-calib" else ("cap-openloop-app", 8081)
    if len(list(folder.glob("client_p*.json"))) != 4:
        raise ValueError("QPC requires four workers")
    for p in range(4):
        report = json.loads((folder / f"client_p{p}.json").read_text(encoding="utf-8"))
        lines = (folder / f"confirmed_p{p}.txt").read_text(encoding="utf-8").splitlines()
        if (report["schema_version"] != BASIS or report["mode"] != mode or report["proc_id"] != p
                or (report["target_host"], report["target_port"]) != target or report["lanes"] != 128
                or report["accepted_total"] != len(lines) or len(lines) != len(confirmed[p])
                or set(lines) != confirmed[p]):
            raise ValueError("QPC worker or order receipt mismatch")
        cpu.append(report["client_cpu_pct"])
        loop.append(report["client_event_loop_p99_ms"])
        peak.append(report["max_in_flight"])
        if (not all(type(x) in (int, float) and math.isfinite(x) and x >= 0 for x in (cpu[-1], loop[-1]))
                or type(peak[-1]) is not int or not 1 <= peak[-1] <= 128):
            raise ValueError("invalid QPC worker telemetry")
        pairs = report["guest_pairs"]
        if len(pairs) != duration:
            raise ValueError("missing guest diagnostic clock pairs")
        for index, (sec, mono, wall) in enumerate(pairs):
            if sec != index or not math.isfinite(mono) or type(wall) is not int:
                raise ValueError("invalid guest diagnostics")
            guest_drift = max(guest_drift, abs(wall - pairs[0][2] - mono), abs(mono - sec * 1000))

    def pct(arr, percent):
        return sorted(arr)[math.ceil(len(arr) * percent / 100) - 1] / 1e6 if arr else None

    totals = Counter(written_cum=0, accepted_cum=0, completed_cum=0)
    buckets = []
    for sec, row in enumerate(series, 1):
        totals.update(row)
        buckets.append(dict(t_sec=sec, **totals))
    return dict(missing_fields=[], clock_basis=BASIS, guest_clock_eligible=False,
                guest_clock_deviation_ms=guest_drift, clock_drift_ms_max_abs=drift,
                accepted_ns=accepted_ns, controller_cpu_pct=controller,
                window_start_epoch_ms=epoch, window_end_epoch_ms=epoch + duration * 1000,
                window_start_mono_ns=str(origin), actual_finish_offset_us=prev[0] // 1000,
                elapsed_with_tail_sec=prev[0] / SECOND, inject_window_sec=duration,
                worker_start_skew_ms=(max(starts)-min(starts))/1e6, fleet_window_series=buckets,
                procs=4, total_lanes=512, max_in_flight=sum(peak), user_overlaps=[], target_qps=2000,
                planned_slots=count*4, unissued_slots=0, written_total=len(writes),
                written_in_window=totals["written_cum"], accepted_in_window=totals["accepted_cum"],
                completed_total=len(completed), accepted_total=cats["success"], cats=dict(cats),
                uncertain_count=uncertain, failed_count=len(completed)-cats["success"]-uncertain,
                client_cpu_pct_max=max(cpu), client_event_loop_p99_ms_max=max(loop),
                client_delay_p99_ms=pct(delays, 99), slot_to_http_resp_p95_ms=pct(e2e, 95),
                slot_to_http_resp_p99_ms=pct(e2e, 99), http_resp_p95_ms=pct(resp, 95), http_resp_p99_ms=pct(resp, 99))
