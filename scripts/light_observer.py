#!/usr/bin/env python3
"""Ultra-lightweight read-only diagnostic observer for isolated Voucher JDK17 stacks.

Uses ONE persistent shell per target container for 1s telemetry (zero per-second exec churn),
captures exact RabbitMQ 15692/metrics channel/message counters, App :8082/actuator/prometheus
(Tomcat busy/current, Hikari, JVM threads/GC), cgroup CPU/mem, Docker VM MemAvailable/pswpout,
and scheduled `jcmd 1 Thread.print` snapshots. Cleans up cleanly in finally:.
"""
import argparse, json, os, re, signal, subprocess, sys, threading, time
from pathlib import Path


def parse_prom(text, keys):
    out = {}
    for line in text.splitlines():
        if not line or line.startswith('#'):
            continue
        # Match metric name (ignoring labels or summing/capturing simple metrics)
        parts = line.split()
        if len(parts) < 2:
            continue
        mname = parts[0].split('{')[0]
        if mname in keys:
            try:
                val = float(parts[-1])
                out[parts[0]] = val
            except ValueError:
                pass
    return out


class StreamReader(threading.Thread):
    def __init__(self, name, cmd):
        super().__init__(daemon=True)
        self.name = name
        self.cmd = cmd
        self.proc = None
        self.rows = []
        self.lock = threading.Lock()
        self.stop_evt = threading.Event()

    def run(self):
        self.proc = subprocess.Popen(
            self.cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding='utf-8',
            errors='replace',
            bufsize=1,
        )
        try:
            for line in self.proc.stdout:
                if self.stop_evt.is_set():
                    break
                line = line.rstrip('\r\n')
                if line:
                    with self.lock:
                        self.rows.append((int(time.time() * 1000), line))
        finally:
            self.close()

    def close(self):
        self.stop_evt.set()
        if self.proc:
            try:
                if self.proc.stdin:
                    self.proc.stdin.close()
            except Exception:
                pass
            try:
                self.proc.terminate()
                self.proc.wait(timeout=3)
            except Exception:
                try:
                    self.proc.kill()
                except Exception:
                    pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--project', required=True)
    ap.add_argument('--out-dir', required=True)
    ap.add_argument('--duration-sec', type=float, default=45.0)
    ap.add_argument('--jcmd-offsets', default='', help='Comma-separated seconds from observer start (or loadgen start)')
    ap.add_argument('--wait-loadgen', action='store_true', help='Wait for loadgen container start before jcmd offsets')
    args = ap.parse_args()

    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    proj = args.project
    app = f'{proj}-app-1'
    mq = f'{proj}-rabbitmq-1'
    mys = f'{proj}-mysql-1'
    red = f'{proj}-redis-1'
    tok = f'OBS_{int(time.time())}'

    max_iters = int(args.duration_sec) + 95

    # 1. Persistent 1s RabbitMQ Prometheus + cgroup stream
    mq_script = (
        f'TOK={tok}; i=0; while [ $i -lt {max_iters} ]; do '
        "CG=$(awk '/^(usage_usec|nr_throttled)/{printf \"%s=%s \",$1,$2}' /sys/fs/cgroup/cpu.stat 2>/dev/null); "
        'MEM=$(cat /sys/fs/cgroup/memory.current 2>/dev/null); '
        'PR=$(wget -qO- --timeout=2 http://127.0.0.1:15692/metrics 2>/dev/null | '
        "awk '/^(rabbitmq_channels_opened_total|rabbitmq_channels_closed_total|rabbitmq_connections_opened_total|rabbitmq_channels($|[ {])|rabbitmq_connections($|[ {])|rabbitmq_channel_messages_published_total|rabbitmq_channel_messages_confirmed_total|rabbitmq_channel_messages_delivered_ack_total|rabbitmq_channel_messages_acked_total|rabbitmq_channel_messages_redelivered_total|rabbitmq_channel_messages_unroutable_returned_total|rabbitmq_queue_messages_ready|rabbitmq_queue_messages_unacked)/{printf \"%s=%s \",$1,$2}'); "
        'echo "MQ ${CG}mem=$MEM $PR"; sleep 1; i=$((i+1)); '
        'done'
    )
    # 2. Persistent 1s App Actuator Prometheus + cgroup stream
    app_script = (
        f'TOK={tok}; i=0; while [ $i -lt {max_iters} ]; do '
        "CG=$(awk '/^(usage_usec|nr_throttled)/{printf \"%s=%s \",$1,$2}' /sys/fs/cgroup/cpu.stat 2>/dev/null); "
        'MEM=$(cat /sys/fs/cgroup/memory.current 2>/dev/null); '
        "TH=$(awk '/^Threads:/{print $2}' /proc/1/status 2>/dev/null); "
        'PR=$(curl -sf --max-time 2 http://127.0.0.1:8082/actuator/prometheus 2>/dev/null | '
        "awk '/^(tomcat_threads_busy_threads|tomcat_threads_current_threads|tomcat_threads_config_max_threads|hikaricp_connections_active|hikaricp_connections_pending|jvm_threads_live_threads|jvm_gc_pause_seconds_count|jvm_gc_pause_seconds_sum|process_cpu_usage|system_cpu_usage)/{k=$1; sub(/\\{.*/,\"\",k); if ($0 ~ /major/) k=k\"_major\"; else if ($0 ~ /minor/) k=k\"_minor\"; printf \"%s=%s \",k,$NF}'); "
        'echo "APP ${CG}mem=$MEM proc_thr=$TH $PR"; sleep 1; i=$((i+1)); '
        'done'
    )
    # 3. Persistent 1s Redis + Docker VM meminfo/vmstat + cgroup stream
    red_script = (
        f'TOK={tok}; i=0; while [ $i -lt {max_iters} ]; do '
        "CG=$(awk '/^(usage_usec|nr_throttled)/{printf \"%s=%s \",$1,$2}' /sys/fs/cgroup/cpu.stat 2>/dev/null); "
        'MEM=$(cat /sys/fs/cgroup/memory.current 2>/dev/null); '
        "VM=$(awk '/^(MemAvailable|SwapFree):/{printf \"%s=%s \",$1,$2}' /proc/meminfo 2>/dev/null | tr -d ':'); "
        "SW=$(awk '/^pswp(in|out) /{printf \"%s=%s \",$1,$2}' /proc/vmstat 2>/dev/null); "
        'echo "RED ${CG}mem=$MEM ${VM}${SW}"; sleep 1; i=$((i+1)); '
        'done'
    )
    # 4. Persistent 1s MySQL cgroup stream
    mys_script = (
        f'TOK={tok}; i=0; while [ $i -lt {max_iters} ]; do '
        "CG=$(awk '/^(usage_usec|nr_throttled)/{printf \"%s=%s \",$1,$2}' /sys/fs/cgroup/cpu.stat 2>/dev/null); "
        'MEM=$(cat /sys/fs/cgroup/memory.current 2>/dev/null); '
        'echo "MYS ${CG}mem=$MEM"; sleep 1; i=$((i+1)); '
        'done'
    )

    readers = [
        StreamReader('mq',  ['docker', 'exec', '-i', mq,  'sh', '-c', mq_script]),
        StreamReader('app', ['docker', 'exec', '-i', app, 'sh', '-c', app_script]),
        StreamReader('red', ['docker', 'exec', '-i', red, 'sh', '-c', red_script]),
        StreamReader('mys', ['docker', 'exec', '-i', mys, 'sh', '-c', mys_script]),
    ]
    for r in readers:
        r.start()

    jcmd_offsets = [float(x) for x in args.jcmd_offsets.split(',') if x.strip()]
    jcmd_meta = []
    t_anchor = time.monotonic()

    try:
        if args.wait_loadgen:
            # Wait up to 90s for loadgen container to appear
            deadline = time.monotonic() + 90.0
            found = False
            while time.monotonic() < deadline:
                p = subprocess.run(
                    ['docker', 'ps', '--filter', f'name={proj}-loadgen-run', '--format', '{{.Names}}'],
                    capture_output=True, text=True, timeout=5
                )
                if p.stdout.strip():
                    t_anchor = time.monotonic()
                    found = True
                    (out / 'loadgen_detected.json').write_text(
                        json.dumps({'detected_wall_ms': int(time.time()*1000), 'container': p.stdout.strip()}) + '\n',
                        encoding='utf-8'
                    )
                    break
                time.sleep(0.25)
            if not found:
                print('WARN: loadgen not detected within 90s', file=sys.stderr)

        # Schedule jcmd dumps
        for idx, off in enumerate(sorted(jcmd_offsets)):
            wait = (t_anchor + off) - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            t0_ms = int(time.time() * 1000)
            p = subprocess.run(
                ['docker', 'exec', '-e', 'JAVA_TOOL_OPTIONS=', app, 'jcmd', '1', 'Thread.print'],
                capture_output=True, text=True, encoding='utf-8', errors='replace', timeout=10
            )
            t1_ms = int(time.time() * 1000)
            df = out / f'jcmd_{idx}_t{off:.1f}s.txt'
            df.write_text(p.stdout, encoding='utf-8')
            jcmd_meta.append({
                'idx': idx, 'target_offset_s': off, 'actual_offset_s': round(time.monotonic() - t_anchor, 3),
                't0_ms': t0_ms, 't1_ms': t1_ms, 'dur_ms': t1_ms - t0_ms, 'rc': p.returncode, 'bytes': len(p.stdout)
            })

        # Wait remaining duration
        rem = (t_anchor + args.duration_sec) - time.monotonic()
        if rem > 0:
            time.sleep(rem)
    finally:
        for r in readers:
            r.close()
        # Explicitly clean up any lingering shell loops tagged with TOK inside containers
        kill_cmd = f'for f in /proc/[0-9]*/cmdline; do grep -q "TOK={tok}" "$f" 2>/dev/null && pid=$(echo "$f" | cut -d/ -f3) && [ "$pid" != "$$" ] && kill -9 "$pid" 2>/dev/null; done; true'
        for cname in (app, mq, red, mys):
            try:
                subprocess.run(['docker', 'exec', cname, 'sh', '-c', kill_cmd],
                               capture_output=True, timeout=5)
            except Exception:
                pass

    # Save streams & GC log snapshot
    all_rows = []
    for r in readers:
        for ts_ms, line in r.rows:
            all_rows.append({'wall_ms': ts_ms, 'src': r.name, 'raw': line})
    all_rows.sort(key=lambda x: x['wall_ms'])
    with (out / 'obs.jsonl').open('w', encoding='utf-8') as f:
        for row in all_rows:
            f.write(json.dumps(row) + '\n')
    (out / 'jcmd_meta.json').write_text(json.dumps(jcmd_meta, indent=2) + '\n', encoding='utf-8')

    # Grab GC log
    p_gc = subprocess.run(['docker', 'exec', app, 'sh', '-c', 'cat /tmp/gc.log 2>/dev/null || true'],
                          capture_output=True, text=True, encoding='utf-8', errors='replace', timeout=10)
    (out / 'gc.log').write_text(p_gc.stdout, encoding='utf-8')
    print(f'Observer finished: rows={len(all_rows)}, jcmd={len(jcmd_meta)}, gc_lines={len(p_gc.stdout.splitlines())}')


if __name__ == '__main__':
    main()
