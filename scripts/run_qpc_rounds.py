#!/usr/bin/env python3
"""Run N independent fresh-stack Windows-QPC-calibrated open-loop rounds at a given rate & duration."""
import argparse, json, subprocess, sys
from pathlib import Path

SCRATCH = Path(__file__).resolve().parent
JAR = "target/voucher-engine-1.0.0.jar"
SHA = "a5755ed4516a3fbcff68d32bd0c813d33261aac2"
RUNS_ROOT = Path("runs")


def run_cmd(cmd, check=True):
    print(f">>> {' '.join(cmd)}", flush=True)
    return subprocess.run(cmd, check=check)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--prefix", required=True, help="e.g. ve-cap-openloop-v2-qpc20k")
    ap.add_argument("--rate", type=int, default=20000)
    ap.add_argument("--duration", type=int, default=30)
    ap.add_argument("--rounds", default="1,2,3")
    ap.add_argument("--procs", type=int, default=8)
    ap.add_argument("--lanes", type=int, default=512)
    args = ap.parse_args()

    round_ids = [int(x.strip()) for x in args.rounds.split(",") if x.strip()]
    summaries = []
    for rid in round_ids:
        proj = f"{args.prefix}-r{rid}"
        run_dir = RUNS_ROOT / proj
        compose = run_dir / "compose.json"
        try:
            run_cmd([
                sys.executable, str(SCRATCH / "prepare_stack.py"),
                "--project", proj, "--arm", f"p0_fix_qpc_{args.rate}_{args.duration}s_r{rid}",
                "--run-dir", str(run_dir),
                "--batch-size", "250", "--consumers", "4", "--prefetch", "500",
                "--jar", JAR, "--business-sha", SHA, "--start",
            ])
            # 1. Warmup 4k x 5s
            run_cmd([
                sys.executable, str(SCRATCH / "run_strict_round.py"),
                "--project", proj, "--out-dir", str(run_dir / "out" / "warmup_4k_5s"),
                "--rate", "4000", "--duration", "5", "--procs", "4", "--lanes", "128",
                "--user-base", str(10000000 + rid * 1000000),
            ])
            # 2. Formal round
            formal_out = run_dir / "out" / f"formal_{args.rate}_{args.duration}s"
            run_cmd([
                sys.executable, str(SCRATCH / "run_strict_round.py"),
                "--project", proj, "--out-dir", str(formal_out),
                "--rate", str(args.rate), "--duration", str(args.duration),
                "--procs", str(args.procs), "--lanes", str(args.lanes),
                "--user-base", str(100000000 + rid * 100000000),
            ])
            v = json.loads((formal_out / "strict_verdict.json").read_text(encoding="utf-8"))
            summaries.append({
                "round": rid,
                "project": proj,
                "real_dur_s": v["real_window_duration_sec"],
                "wsl_scale": v["wsl_to_qpc_scale"],
                "written_qps": v["rates"]["written_qps"],
                "accepted_qps": v["rates"]["accepted_qps"],
                "inject_tps": v["rates"]["inject_persisted_tps"],
                "persist_slope": v["rates"]["inject_persisted_slope_tps"],
                "post_drain_tps": v["rates"]["post_drain_avg_tps"],
                "http_p99": v["latency_ms"]["http_resp_p99_ms"],
                "e2e_p99": v["latency_ms"]["slot_to_http_p99_ms"],
                "db_drain_s": v["backlog"]["db_drain_sec"],
                "mq_ready_max": v["backlog"]["mq_ready_max"],
                "mq_unacked_max": v["backlog"]["mq_unacked_max"],
                "mq_slope": v["backlog"]["mq_backlog_slope_per_sec"],
                "amp_max": v["backlog"]["accept_minus_persist_max"],
                "amp_slope": v["backlog"]["accept_minus_persist_slope_per_sec"],
                "all_four_pass": v["reconciliation"]["all_four_pass"],
                "dual1": v["runtime_persistence_proof"]["mysql_dual1_verified"],
                "aof": v["runtime_persistence_proof"]["redis_aof_verified"],
                "mq_confirmed": v["runtime_persistence_proof"]["mq_confirmed_delta"],
                "row_lock_waits": v["runtime_persistence_proof"]["mysql_innodb_row_lock_waits_delta"],
            })
        finally:
            if compose.exists():
                run_cmd([
                    "docker", "compose", "-f", str(compose), "-p", proj,
                    "--profile", "setup", "--profile", "calib", "--profile", "load", "--profile", "audit",
                    "down", "-v"
                ], check=False)

    print("\n=== QPC ROUNDS SUMMARY ===", flush=True)
    print(json.dumps(summaries, indent=2, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
