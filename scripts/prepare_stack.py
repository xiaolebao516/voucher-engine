#!/usr/bin/env python3
"""Prepare an isolated Voucher open-loop stack using frozen openloop_capacity_gate.py,
then apply controlled diagnostic overrides (JDK17 + GC log + observability :8082 +
60s RabbitMQ healthcheck + optional extra app env vars).
"""
import argparse, json, subprocess, sys, time
from pathlib import Path

FROZEN_REF_DIR = Path(".")  # Pass --ref-dir or run from frozen harness dir
FROZEN_INIT_SQL = Path("src/main/resources/init.sql")
FROZEN_SHA = "a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf"
JDK17_IMAGE = "eclipse-temurin:17-jdk"
JDK17_SHA = "1d0ac6d98a063ae0e3971141faa815077dbf7a76aff7759fd1123d7256307ca9"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--project", required=True)
    ap.add_argument("--arm", required=True)
    ap.add_argument("--run-dir", required=True)
    ap.add_argument("--batch-size", type=int, default=100)
    ap.add_argument("--consumers", type=int, default=4)
    ap.add_argument("--prefetch", type=int, default=200)
    ap.add_argument("--jar", default=str(FROZEN_REF_DIR / "app.jar"))
    ap.add_argument("--business-sha", default=FROZEN_SHA)
    ap.add_argument("--app-env", action="append", default=[], help="KEY=VALUE extra env for app container")
    ap.add_argument("--start", action="store_true", help="Also docker compose up -d and wait for app :8082 health")
    args = ap.parse_args()

    run_dir = Path(args.run_dir)
    cmd = [
        sys.executable, str(FROZEN_REF_DIR / "openloop_capacity_gate.py"),
        "prepare",
        str(run_dir),
        "--project", args.project,
        "--arm", args.arm,
        "--business-sha", args.business_sha,
        "--jar-path", args.jar,
        "--init-sql", str(FROZEN_INIT_SQL),
        "--batch-size", str(args.batch_size),
        "--consumers", str(args.consumers),
        "--prefetch", str(args.prefetch),
    ]
    subprocess.run(cmd, check=True)

    # Patch compose.json
    cp = run_dir / "compose.json"
    c = json.loads(cp.read_text(encoding="utf-8"))
    app = c["services"]["app"]
    app["image"] = JDK17_IMAGE
    env = app["environment"]
    env["JAVA_TOOL_OPTIONS"] = "-Duser.timezone=Asia/Shanghai -Xlog:gc*:file=/tmp/gc.log:time,uptime,level,tags"
    env["SPRING_PROFILES_ACTIVE"] = "observability"
    for kv in args.app_env:
        k, v = kv.split("=", 1)
        env[k] = v

    mq_hc = c["services"]["rabbitmq"]["healthcheck"]
    mq_hc["interval"] = "60s"
    mq_hc["start_period"] = "25s"
    mq_hc["start_interval"] = "3s"
    cp.write_text(json.dumps(c, indent=2) + "\n", encoding="utf-8")

    # Patch manifest.json pinned_images.app for JDK17
    mp = run_dir / "manifest.json"
    m = json.loads(mp.read_text(encoding="utf-8"))
    m["pinned_images"]["app"] = JDK17_SHA
    mp.write_text(json.dumps(m, indent=2) + "\n", encoding="utf-8")
    print(f"Prepared {args.project} at {run_dir}, jar_sha256={m['jar_sha256'][:12]}, extra_env={args.app_env}")

    if args.start:
        dc = ["docker", "compose", "-f", str(cp), "-p", args.project]
        subprocess.run(dc + ["up", "-d", "mysql", "redis", "rabbitmq", "app"], check=True)
        # Wait for app :8082/actuator/health
        app_cname = f"{args.project}-app-1"
        t0 = time.monotonic()
        while time.monotonic() - t0 < 90:
            p = subprocess.run(
                ["docker", "exec", app_cname, "curl", "-sf", "http://127.0.0.1:8082/actuator/health"],
                capture_output=True, text=True
            )
            if p.returncode == 0 and '"UP"' in p.stdout:
                print(f"App healthy in {round(time.monotonic()-t0, 1)}s: {p.stdout.strip()}")
                break
            time.sleep(2)
        else:
            raise RuntimeError("App failed to become healthy within 90s")
        # Run warmup (Redis stock seed)
        subprocess.run(dc + ["--profile", "setup", "run", "--rm", "--no-deps", "warmup"], check=True)
        print("Setup warmup done.")


if __name__ == "__main__":
    main()
