"""Run Redis/Lua initial order fault experiments against a pinned revision."""
import argparse
import base64
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import zipfile

HERE = Path(__file__).resolve().parent
STOCK = {8101: 2, 8102: 2, 8103: 2, 8104: 8}
PROBE = """
import json, sys, urllib.error, urllib.request
url, method, auth, payload = sys.argv[1:]
headers = {"Authorization": "Basic " + auth} if auth else {}
if payload:
    headers["Content-Type"] = "application/json"
request = urllib.request.Request(url, data=payload.encode() if payload else None, method=method, headers=headers)
try:
    with urllib.request.urlopen(request, timeout=15) as response:
        result = {"status": response.status, "body": response.read().decode()}
except urllib.error.HTTPError as exc:
    result = {"status": exc.code, "body": exc.read().decode()}
except OSError as exc:
    result = {"status": None, "body": str(exc)}
print(json.dumps(result))
"""


def run(command, **kwargs):
    return subprocess.run(command, check=True, encoding="utf-8", errors="replace", **kwargs)


def capture(command, **kwargs):
    return run(command, stdout=subprocess.PIPE, **kwargs).stdout.strip()


def eventually(callback, timeout=45):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = callback()
        if value:
            return value
        time.sleep(0.25)
    raise RuntimeError(f"Condition did not hold within {timeout}s")


class Run:
    def __init__(self, args):
        self.args = args
        self.output = args.output.resolve()
        self.output.mkdir(parents=True, exist_ok=False)
        self.source = self.output / "source"
        self.flags = self.output / "control"
        self.flags.mkdir()
        self.data = {
            "variant": args.variant,
            "revision": capture(["git", "-C", str(args.repo), "rev-parse", args.revision]),
            "events": [],
        }
        self.start = time.monotonic()
        self.jar = self.source / "target" / "voucher-engine-1.0.0.jar"
        self.env = os.environ | {
            "LAB_JAR": self.jar.as_posix(),
            "FAULT_CONTROL": self.flags.as_posix(),
        }

    def d(self, *command):
        return ["docker", "compose", "-p", self.args.project, "-f", str(self.args.compose.resolve()),
                "-f", str(HERE / "overlay.yml"), *command]

    def event(self, label, **values):
        self.data["events"].append({"elapsed_seconds": round(time.monotonic() - self.start, 3),
                                    "label": label, **values})
        (self.output / "raw.json").write_text(json.dumps(self.data, indent=2, ensure_ascii=False) + "\n",
                                               encoding="utf-8")
        print(label, flush=True)

    def prepare(self):
        archive = self.output / "source.zip"
        run(["git", "-C", str(self.args.repo), "archive", "--format=zip",
             f"--output={archive}", self.data["revision"]])
        with zipfile.ZipFile(archive) as files:
            files.extractall(self.source)
        run([sys.executable, str(HERE / "instrument.py"), self.args.variant, str(self.source)])
        with (self.output / "build.log").open("w", encoding="utf-8") as log:
            run(["docker", "run", "--rm", "-v", f"{self.source.as_posix()}:/work",
                 "-v", f"{self.args.cache}:/root/.m2", "-w", "/work",
                 "maven:3.9.9-eclipse-temurin-17", "mvn", "-B", "-DskipTests", "package"],
                stdout=log, stderr=subprocess.STDOUT)
        self.event("built_instrumented_archive")

    def reuse(self, artifact):
        metadata = json.loads((artifact / "raw.json").read_text(encoding="utf-8"))
        expected = (self.data["variant"], self.data["revision"])
        if (metadata["variant"], metadata["revision"]) != expected:
            raise ValueError(f"Artifact {artifact} variant/revision does not match {expected}")
        if metadata["events"][0]["label"] != "built_instrumented_archive":
            raise ValueError(f"Artifact {artifact} does not identify an instrumented build")
        jar = artifact / "source" / "target" / "voucher-engine-1.0.0.jar"
        if not jar.is_file():
            raise FileNotFoundError(jar)
        self.env["LAB_JAR"] = jar.resolve().as_posix()
        self.event("reused_instrumented_archive", artifact=artifact.name)

    def http(self, route, method="GET"):
        return self.probe("http://app:8081" + route, method)

    def probe(self, url, method, credentials="", payload=""):
        return json.loads(capture(self.d("exec", "-T", "probe", "python", "-c", PROBE, url, method,
                                         credentials, payload), env=self.env))

    def sql(self, statement):
        return capture(self.d("exec", "-T", "mysql", "mysql", "-uroot", "-pvoucher-lab",
                              "-NB", "voucher_engine", "-e", statement), env=self.env,
                       stderr=subprocess.PIPE)

    def redis(self, *command):
        return capture(self.d("exec", "-T", "redis", "redis-cli", "--raw", *command), env=self.env)

    def queue(self, name):
        credentials = base64.b64encode(b"lab:voucher-lab").decode()
        response = self.probe(f"http://rabbitmq:15672/api/queues/%2F/{name}", "GET", credentials)
        if response["status"] not in (200, 404):
            raise RuntimeError(f"Unable to inspect RabbitMQ queue {name}: {response}")
        result = json.loads(response["body"]) if response["status"] == 200 else {}
        return {key: result.get(key) for key in ("messages", "messages_ready", "messages_unacknowledged",
                                                  "consumers", "message_stats")}

    def ready(self):
        eventually(lambda: self.http("/actuator/health")["status"] == 200, timeout=90)
        eventually(lambda: self.queue("order.create.queue")["consumers"] == 1)

    def snapshot(self, label, voucher, initial_stock=None):
        initial_stock = STOCK[voucher] if initial_stock is None else initial_stock
        raw = self.sql(f"SELECT stock FROM tb_voucher WHERE id={voucher};"
                       f"SELECT user_id,id,status FROM tb_voucher_order WHERE voucher_id={voucher} ORDER BY user_id;")
        lines = raw.splitlines()
        db_stock = int(lines[0])
        orders = [dict(zip(("user", "order", "status"), map(int, line.split("\t")))) for line in lines[1:]]
        keys = self.redis("EVAL", """
local result = {redis.call('GET', KEYS[1]) or '', redis.call('SMEMBERS', KEYS[2]),
                redis.call('ZRANGE', KEYS[3], 0, -1, 'WITHSCORES')}
return cjson.encode(result)
""", "3", f"seckill:stock:{voucher}", f"seckill:order:{voucher}", "seckill:initial-order:pending")
        stock, users, members = json.loads(keys)
        members = members or []
        pending = []
        for body, due in zip(members[::2], members[1::2]):
            payload = json.loads(body)
            if int(payload["voucherId"]) == voucher:
                pending.append({"payload": payload, "due_epoch_ms": int(due)})
        redis_users = sorted(map(int, users))
        db_users = [order["user"] for order in orders]
        self.event(label, voucher=voucher, initial_stock=initial_stock, db_stock=db_stock,
                   orders=orders, redis_stock=int(stock), redis_users=redis_users, pending=pending,
                   redis_only_users=sorted(set(redis_users) - set(db_users)),
                   db_only_users=sorted(set(db_users) - set(redis_users)),
                   duplicate_db_users=len(db_users) - len(set(db_users)),
                   oversell=max(0, len(orders) - initial_stock),
                   create_queue=self.queue("order.create.queue"))
        return self.data["events"][-1]

    def order(self, voucher, user, label):
        result = self.http(f"/api/voucher/{voucher}/seckill?userId={user}", "POST")
        self.event(label, voucher=voucher, user=user, **result)
        return result

    def arm(self, name):
        (self.flags / name).touch()

    def disarm(self, name):
        (self.flags / name).unlink()

    def logs(self):
        return capture(self.d("logs", "--no-color", "--timestamps", "app"), env=self.env)

    def observed(self, marker, timeout=40):
        return eventually(lambda: marker in self.logs(), timeout=timeout)

    def execute(self):
        run(self.d("up", "-d", "--wait"), env=self.env)
        self.ready()
        for voucher, stock in STOCK.items():
            self.sql("INSERT INTO tb_voucher (id,title,stock,status,begin_time,end_time,expire_seconds)"
                     f" VALUES ({voucher},'fault experiment',{stock},1,'2025-01-01','2030-01-01',900);")
            assert self.http(f"/api/voucher/{voucher}/warmup", "POST")["status"] == 200
            initial = self.snapshot("seeded", voucher)
            assert initial["redis_stock"] == initial["db_stock"] == stock and not initial["orders"]

        candidate = self.args.variant == "candidate"
        self.arm("halt")
        crashed = self.order(8101, 91001, "halt_request")
        assert crashed["status"] is None
        self.observed("after-reserve-halt user=91001")
        app = capture(self.d("ps", "-aq", "app"), env=self.env)
        exit_code = eventually(lambda: capture(["docker", "inspect", "-f", "{{.State.ExitCode}}", app])
                               == "86")
        assert exit_code
        halt = self.snapshot("halt_before_restart", 8101)
        assert halt["redis_users"] == [91001] and halt["redis_stock"] == 1 and not halt["orders"]
        self.disarm("halt")
        self.event("restart_requested", process_exit=86)
        run(self.d("start", "app"), env=self.env)
        self.ready()
        self.event("restart_ready")
        if candidate:
            self.observed("delivery user=91001")
            eventually(lambda: "91001\t" in self.sql("SELECT user_id,id FROM tb_voucher_order WHERE voucher_id=8101"))
        else:
            time.sleep(7)
        self.snapshot("halt_after_restart", 8101)
        if candidate:
            self.event("halt_order_lookup", voucher=8101, user=91001, **self.http(
                "/api/voucher/8101/seckill-order?userId=91001"))
        self.order(8101, 91001, "halt_repeat_same_user")
        self.order(8101, 91101, "halt_fresh_traffic")

        self.arm("send-failure")
        self.order(8102, 91002, "send_failure_request")
        self.observed("before-publish-failed user=91002")
        if not candidate:
            self.observed("rollback-unavailable user=91002")
        self.snapshot("send_failure_immediate", 8102)
        self.disarm("send-failure")
        self.order(8102, 91102, "send_failure_fresh_traffic")
        if candidate:
            eventually(lambda: "91002\t" in self.sql("SELECT user_id,id FROM tb_voucher_order WHERE voucher_id=8102"))
        else:
            time.sleep(7)
        self.snapshot("send_failure_recovery_window", 8102)
        self.order(8102, 91002, "send_failure_repeat_same_user")

        self.arm("ambiguous")
        self.order(8103, 91003, "ambiguous_request")
        self.observed("broker-routed-then-exception user=91003")
        eventually(lambda: "91003\t" in self.sql("SELECT user_id,id FROM tb_voucher_order WHERE voucher_id=8103"))
        self.snapshot("ambiguous_routed", 8103)
        self.disarm("ambiguous")
        self.order(8103, 91103, "ambiguous_fresh_traffic")
        self.order(8103, 91113, "ambiguous_spare_capacity_probe")

        self.arm("confirm-gate")
        self.arm("consume-gate")
        self.order(8104, 91004, "confirm_held_request")
        self.observed("observer-confirm-suppressed user=91004")
        self.observed("delivery user=91004")
        for user in range(91140, 91143):
            self.order(8104, user, "backlog_fresh_traffic")
        self.snapshot("backlog_with_confirm_suppressed", 8104)
        if candidate:
            eventually(lambda: self.logs().count("observer-confirm-suppressed user=91004") >= 2)
        else:
            time.sleep(8)
        self.snapshot("backlog_replay_window", 8104)
        self.disarm("confirm-gate")
        self.disarm("consume-gate")
        self.event("backlog_released")
        self.order(8104, 91143, "backlog_after_release_fresh_traffic")
        eventually(lambda: self.sql("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=8104") == "5")
        if candidate:
            eventually(lambda: not self.redis("ZRANGE", "seckill:initial-order:pending", "0", "-1"))
        time.sleep(6)
        for voucher in STOCK:
            self.snapshot("final", voucher)
        self.event("retry_and_dead_letter_queues", queues={
            name: self.queue(name) for name in ("order.retry.5s.queue", "order.retry.30s.queue", "order.dlq.queue")
        })
        self.event("complete")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("variant", choices=("baseline", "candidate"))
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--repo", required=True, type=Path)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--compose", required=True, type=Path)
    parser.add_argument("--project", required=True)
    parser.add_argument("--cache", default="voucher-faults-maven")
    parser.add_argument("--artifact-run", type=Path, help="Reuse the JAR from an earlier pinned build")
    parser.add_argument("--runtime-gate", type=Path,
                        help="If this file exists, wait for its removal before launching the stack")
    args = parser.parse_args()
    if not args.project.startswith("voucher-faults-"):
        parser.error("Use a unique Compose project with the voucher-faults- prefix")
    experiment = Run(args)
    if args.artifact_run:
        experiment.reuse(args.artifact_run)
    else:
        experiment.prepare()
    if args.runtime_gate:
        eventually(lambda: not args.runtime_gate.exists(), timeout=900)
    try:
        experiment.execute()
    finally:
        for control in experiment.flags.iterdir():
            control.unlink()
        try:
            (experiment.output / "app.log").write_text(experiment.logs() + "\n", encoding="utf-8")
        finally:
            run(experiment.d("stop"), env=experiment.env)


if __name__ == "__main__":
    main()
