"""Windows QPC -> four isolated Node processes -> QPC. No target, HTTP or capacity verdict.

Run with --out NEW.jsonl, replay with --replay EXISTING.jsonl. The first 62
markers sample idle clocks at 1 Hz. Then one marker every 2 ms for 15 s tests
the 4 x 500/s scheduling path. A reply bounds all four receipt times from
above. A missing or late reply never counts as evidence of on-time receipt.
"""
import argparse
import json
import math
import queue
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path

SECOND = 1_000_000_000
IDLE = 62
STOP = (IDLE + 15) * SECOND
OFFSETS = [*range(0, IDLE * SECOND, SECOND), *range(IDLE * SECOND, STOP, 2_000_000)]

# Same process boundary as the fleet. Children do nothing except echo sequence
# numbers. No network, mounts, target parameters or load generator imports.
ECHO = r"""
const {spawn} = require('child_process');
const input = require('readline').createInterface({input:process.stdin});
const child = "process.on('message', n => process.send(n)); process.send(-1)";
const workers = [];
const seen = new Map();
for (let i = 0; i < 4; ++i) {
  const w = spawn(process.execPath, ['-e', child], {stdio:['ignore','ignore','inherit','ipc']});
  workers.push(w);
  w.on('message', n => {
    const mask = (seen.get(n) || 0) | (1 << i);
    if (mask !== 15) return seen.set(n, mask);
    seen.delete(n);
    console.log(JSON.stringify([n, mask, String(process.hrtime.bigint()), Date.now()]));
  });
}
input.on('line', line => workers.forEach(w => w.send(Number(line))));
input.on('close', () => workers.forEach(w => w.disconnect()));
"""


def summarize(rows):
    if len(rows) != len(OFFSETS):
        raise ValueError("missing or extra clock markers")
    base = rows[0]["due_ns"]
    wall_offset = rows[0]["sent_utc_ns"] - rows[0]["sent_ns"]
    host_errors, guest_errors, skew, rtts, delays = [], [], [], [], []
    confirmed = 0
    for i, (r, offset) in enumerate(zip(rows, OFFSETS)):
        sent, recv = r["sent_ns"], r["recv_ns"]
        if (r["seq"] != i or r["mask"] != 15 or r["due_ns"] != base + offset
                or not r["due_ns"] <= sent <= recv
                or i and (sent < rows[i-1]["sent_ns"] or recv < rows[i-1]["recv_ns"])):
            raise ValueError(f"invalid clock marker {i}")
        host_errors.extend((r["sent_utc_ns"] - sent - wall_offset, r["recv_utc_ns"] - recv - wall_offset))
        guest_elapsed = r["guest_ns"] - rows[0]["guest_ns"]
        guest_errors.append((r["guest_wall_ms"] - rows[0]["guest_wall_ms"]) * 1_000_000 - guest_elapsed)
        skew.append(guest_elapsed - (recv - rows[0]["recv_ns"]))
        rtts.append(recv - sent)
        if i >= IDLE:
            delays.append(recv - r["due_ns"])
            confirmed += recv < base + STOP

    def worst(errors):
        return max(max(map(abs, errors)), max(abs(x - y) for x, y in zip(errors, errors[1:])))

    p99 = sorted(delays)[math.ceil(0.99 * len(delays)) - 1]
    idle_ns = rows[IDLE - 1]["recv_ns"] - rows[0]["recv_ns"]
    transport_ok = (idle_ns >= 60 * SECOND and worst(host_errors) < 50_000_000
                    and max(rtts) <= 50_000_000 and p99 <= 10_000_000 and confirmed >= .99 * len(delays))
    return dict(transport_ok=transport_ok,
                guest_clock_ok=worst(guest_errors) < 50_000_000 and worst(skew) <= 50_000_000,
                markers=len(delays), confirmed_before_stop=confirmed, idle_s=idle_ns / SECOND,
                host_delta_max_ms=worst(host_errors) / 1e6, guest_delta_max_ms=worst(guest_errors) / 1e6,
                guest_vs_host_max_ms=worst(skew) / 1e6, pipe_rtt_max_ms=max(rtts) / 1e6,
                due_to_ack_p99_ms=p99 / 1e6, due_to_ack_max_ms=max(delays) / 1e6)


def collect(folder):
    config = folder / "probe.json"
    config.write_text(json.dumps({"services": {"echo": {
        "image": "node:20-alpine", "pull_policy": "never", "network_mode": "none",
        "read_only": True, "cap_drop": ["ALL"], "security_opt": ["no-new-privileges:true"],
        "entrypoint": ["node", "-e", ECHO],
    }}}), encoding="utf-8")
    cmd = ["docker", "compose", "-f", str(config), "-p", "ve-clock-" + uuid.uuid4().hex[:12],
           "run", "--rm", "--no-deps", "-T", "-i", "echo"]
    replies = queue.Queue()
    sent = []

    def reader():
        for line in proc.stdout:
            replies.put((time.perf_counter_ns(), time.time_ns(), line))
        replies.put(None)

    with subprocess.Popen(cmd, cwd=folder, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        thread = threading.Thread(target=reader, daemon=True)
        thread.start()
        try:
            ready = replies.get(timeout=20)
            if not ready or json.loads(ready[2])[:2] != [-1, 15]:
                raise RuntimeError("clock echo workers unavailable")
            base = time.perf_counter_ns() + 100_000_000
            for seq, offset in enumerate(OFFSETS):
                due = base + offset
                packet = f"{seq}\n".encode()
                while (left := due - time.perf_counter_ns()) > 0:
                    time.sleep(left / SECOND)
                sent.append((due, time.perf_counter_ns(), time.time_ns()))
                proc.stdin.write(packet)
                proc.stdin.flush()  # independent of replies
            rows = []
            for due, send, utc in sent:
                reply = replies.get(timeout=5)
                if reply is None:
                    raise RuntimeError("early EOF")
                recv, recv_utc, line = reply
                seq, mask, mono, wall = json.loads(line)
                rows.append(dict(seq=seq, mask=mask, due_ns=due, sent_ns=send, sent_utc_ns=utc,
                                 recv_ns=recv, recv_utc_ns=recv_utc, guest_ns=int(mono), guest_wall_ms=wall))
        finally:
            proc.stdin.close()
        if proc.wait(timeout=10) or replies.get(timeout=5) is not None:
            raise RuntimeError("clock echo failed or extra output")
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--out", type=Path)
    mode.add_argument("--replay", type=Path)
    args = parser.parse_args()
    if args.replay:
        rows = [json.loads(line) for line in args.replay.read_text(encoding="utf-8").splitlines()]
    else:
        if sys.platform != "win32" or "QueryPerformanceCounter" not in time.get_clock_info("perf_counter").implementation:
            raise RuntimeError("Windows QPC required")
        with args.out.open("x", encoding="utf-8") as out, tempfile.TemporaryDirectory() as folder:
            rows = collect(Path(folder))
            for row in rows:
                print(json.dumps(row), file=out)
    result = summarize(rows)
    print(json.dumps(result, indent=2))
    return 0 if result["transport_ok"] and result["guest_clock_ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
