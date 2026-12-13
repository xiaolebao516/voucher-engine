#!/usr/bin/env python3
import json, sys
from pathlib import Path
from run_step_with_obs import parse_obs

run_dir = Path(sys.argv[1])
out_dir = run_dir / 'out'
for step_dir in sorted(out_dir.iterdir()):
    sv_path = step_dir / 'step_verdict.json'
    if not sv_path.is_file():
        continue
    sv = json.loads(sv_path.read_text(encoding='utf-8'))
    name = step_dir.name
    v = sv.get('verdict')
    reasons = sv.get('reasons', [])
    r = sv.get('rates') or {}
    l = sv.get('latency_ms') or {}
    b = sv.get('backlog') or {}
    ch = sv.get('client_health') or {}
    db = sv.get('db_efficiency') or {}
    rc = sv.get('reconciliation') or {}
    obs = parse_obs(out_dir / f'obs_{name}' / 'obs.jsonl')
    app = obs.get('app', {}); mq = obs.get('mq', {}); red = obs.get('red', {}); mys = obs.get('mys', {})
    print(f"=== {name} | {v} | reasons={reasons} ===")
    if r:
        print(f"  QPS: planned={r.get('planned_qps')} written={r.get('written_qps')} acc={r.get('accepted_total')}/{r.get('planned_slots')} "
              f"persist_slope={r.get('inject_persisted_slope_tps')} persist_tps={r.get('inject_persisted_tps')} ratio={r.get('inject_persist_to_accept_ratio')}")
        print(f"  LAT: client_delay_p99={l.get('client_delay_p99_ms')}ms http_p95={l.get('http_resp_p95_ms')}ms http_p99={l.get('http_resp_p99_ms')}ms "
              f"slot_p99={l.get('slot_to_http_resp_p99_ms')}ms | max_if={ch.get('max_in_flight')}/{ch.get('total_lanes')} cli_cpu={ch.get('client_cpu_pct_max',0):.1f}% el_p99={ch.get('client_event_loop_p99_ms_max',0):.2f}ms")
        print(f"  BLG: drain={b.get('drain_sec',0):.2f}s mq_ready_max={b.get('mq_ready_max')} mq_unack_max={b.get('mq_unacked_max')} "
              f"a_m_p_slope={b.get('accept_minus_persist_slope_per_sec')} sql/ord={db.get('sql_per_order')} tx/ord={db.get('transactions_per_order')} recon_all={all(rc.values()) if rc else None}")
    if app:
        print(f"  OBS: app_cpu_max={app.get('cpu_cores_max')} tomcat_busy={app.get('tomcat_busy_max')} jvm_thr={app.get('jvm_thr_max')} gc_minor={app.get('gc_minor_ms_delta')}ms "
              f"| mq_cpu_max={mq.get('cpu_cores_max')} ch_open={mq.get('ch_opened_start')}->{mq.get('ch_opened_end')} (d={mq.get('ch_opened_delta')}) ch_live={mq.get('ch_live_max')} conn={mq.get('conn_live_max')} "
              f"| mys_cpu_max={mys.get('cpu_cores_max')} red_cpu_max={red.get('cpu_cores_max')} pswpout={red.get('pswpout_delta')} mem_min={red.get('vm_mem_avail_min_gib')}G")
