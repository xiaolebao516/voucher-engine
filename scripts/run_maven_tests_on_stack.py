#!/usr/bin/env python3
"""Run Maven unit + @SpringBootTest integration suite offline against an isolated stack's MySQL/Redis/RabbitMQ.
Stops app container during tests to avoid competing RabbitMQ consumers, then restarts app after tests finish.
"""
import argparse, subprocess, sys, time
from pathlib import Path

REPO = "."
M2_VOL = "ve-f1normal-ee317-m2"


def load_env(env_path: Path):
    env = {}
    for ln in env_path.read_text(encoding="utf-8").splitlines():
        ln = ln.strip()
        if not ln or ln.startswith("#") or "=" not in ln:
            continue
        k, v = ln.split("=", 1)
        env[k.strip()] = v.strip()
    return env


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--project", required=True)
    ap.add_argument("--run-dir", required=True)
    ap.add_argument("--test-filter", default="", help="Optional -Dtest=... filter; omit for full suite")
    ap.add_argument("--log-out", required=True)
    args = ap.parse_args()

    proj = args.project
    run_dir = Path(args.run_dir)
    env = load_env(run_dir / ".env")
    mysql_pw = env["CAP_MYSQL_ROOT_PASSWORD"]
    mq_user = "capopen"
    mq_pw = env["CAP_MQ_PASSWORD"]
    mq_vhost = "capopen"
    net = f"{proj}_isolated"

    # Stop app container so @SpringBootTest consumers have exclusive queue ownership
    subprocess.run(["docker", "stop", f"{proj}-app-1"], check=False, capture_output=True)
    try:
        mvn_cmd = ["mvn", "-B", "-o", "test"]
        if args.test_filter:
            mvn_cmd.append(f"-Dtest={args.test_filter}")
        cmd = [
            "docker", "run", "--rm", "--network", net,
            "-v", f"{REPO}:/work",
            "-v", f"{M2_VOL}:/root/.m2",
            "-w", "/work",
            "-e", "TZ=Asia/Shanghai",
            "-e", "JAVA_TOOL_OPTIONS=-Duser.timezone=Asia/Shanghai",
            "-e", "SPRING_DATASOURCE_URL=jdbc:mysql://mysql:3306/voucher_cap_openloop?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai&rewriteBatchedStatements=true",
            "-e", "SPRING_DATASOURCE_USERNAME=root",
            "-e", f"SPRING_DATASOURCE_PASSWORD={mysql_pw}",
            "-e", "SPRING_DATA_REDIS_HOST=redis",
            "-e", "SPRING_DATA_REDIS_PORT=6379",
            "-e", "SPRING_RABBITMQ_HOST=rabbitmq",
            "-e", "SPRING_RABBITMQ_PORT=5672",
            "-e", f"SPRING_RABBITMQ_USERNAME={mq_user}",
            "-e", f"SPRING_RABBITMQ_PASSWORD={mq_pw}",
            "-e", f"SPRING_RABBITMQ_VIRTUAL_HOST={mq_vhost}",
            "maven:3.9.9-eclipse-temurin-17",
            *mvn_cmd,
        ]
        cp = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=300)
        # Sanitize any accidental credential echoes before writing log
        out_txt = (cp.stdout or "") + "\n" + (cp.stderr or "")
        for secret in (mysql_pw, mq_pw):
            if secret:
                out_txt = out_txt.replace(secret, "***REDACTED***")
        log_path = Path(args.log_out)
        log_path.parent.mkdir(parents=True, exist_ok=True)
        log_path.write_text(out_txt, encoding="utf-8")
        # Print only summary lines (Tests run:, BUILD SUCCESS/FAILURE, Running ...)
        for ln in out_txt.splitlines():
            if any(k in ln for k in ("Running ", "Tests run:", "BUILD SUCCESS", "BUILD FAILURE", "[ERROR]")):
                print(ln, flush=True)
        if cp.returncode != 0:
            sys.exit(cp.returncode)
    finally:
        # Restart app container & wait for healthy
        subprocess.run(["docker", "start", f"{proj}-app-1"], check=True, capture_output=True)
        t0 = time.monotonic()
        while time.monotonic() - t0 < 90:
            p = subprocess.run(
                ["docker", "exec", f"{proj}-app-1", "curl", "-sf", "http://127.0.0.1:8082/actuator/health"],
                capture_output=True, text=True
            )
            if p.returncode == 0 and '"UP"' in p.stdout:
                print(f"App restarted & healthy in {round(time.monotonic()-t0, 1)}s", flush=True)
                break
            time.sleep(1.5)


if __name__ == "__main__":
    main()
