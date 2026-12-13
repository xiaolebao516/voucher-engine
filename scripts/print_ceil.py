#!/usr/bin/env python3
import json, sys
from pathlib import Path

base = Path(sys.argv[1]) / 'out'
for p in sorted(base.glob('probe_*')):
    rf = p / 'ceil_report.json'
    if not rf.is_file():
        continue
    d = json.loads(rf.read_text(encoding='utf-8'))
    pr = d['probe']; o = d['obs']
    print(f"{p.name:15s} | ok={pr['ok']:6d}/{pr['planned']:6d} ok_qps={pr['ok_qps']:8.1f} err={pr['err']} drop={pr['dropped']} "
          f"p50={pr['e2e_p50_ms']:5.2f} p95={pr['e2e_p95_ms']:5.2f} p99={pr['e2e_p99_ms']:6.2f}ms "
          f"cli_cpu={pr['client_cpu_pct_max']:4.1f}% el={pr['client_event_loop_p99_ms_max']:4.2f}ms | "
          f"persist={str(d['in_window_persist_slope_tps']):>7s} drain={d['db_drain_sec']:5.2f}s "
          f"q_r={o['mq']['q_ready_max']:5d} q_u={o['mq']['q_unacked_max']:4d} | "
          f"cpu app={o['app']['cpu_cores_max']:4.2f} mq={o['mq']['cpu_cores_max']:4.2f} mys={o['mys']['cpu_cores_max']:4.2f} red={o['red']['cpu_cores_max']:4.2f} "
          f"tb={o['app']['tomcat_busy_max']:2d} ch_d={o['mq']['ch_opened_delta']} thr={o['app']['jvm_thr_max']} cons={d['conserved']}")
