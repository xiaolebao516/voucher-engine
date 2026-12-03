"""Observe burst recovery after removing and restoring an actual RabbitMQ binding."""
import argparse
import base64
from collections import Counter
import json
from pathlib import Path
import re
import time
from urllib.parse import quote

from run import Run, capture, eventually, run

VOUCHER = 8105
STOCK = 220
OLD_START, OLD_COUNT = 92000, 160
FRESH_START, FRESH_COUNT = 93000, 40
BINDING = "http://rabbitmq:15672/api/bindings/%2F/e/order.direct.exchange/q/order.create.queue"
COHORT = """
from concurrent.futures import ThreadPoolExecutor
import json, sys, time, urllib.error, urllib.request
start, count, voucher = map(int, sys.argv[1:])
origin = time.monotonic()
def submit(user):
    sent = time.monotonic()
    url = f"http://app:8081/api/voucher/{voucher}/seckill?userId={user}"
    request = urllib.request.Request(url, method="POST")
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            status, body = response.status, response.read().decode()
    except urllib.error.HTTPError as exc:
        status, body = exc.code, exc.read().decode()
    except OSError as exc:
        status, body = None, str(exc)
    finished = time.monotonic()
    return {"user": user, "status": status, "body": body,
            "sent_ms": round((sent - origin) * 1000, 2),
            "finished_ms": round((finished - origin) * 1000, 2)}
with ThreadPoolExecutor(max_workers=16) as workers:
    print(json.dumps(list(workers.map(submit, range(start, start + count)))))
"""


def cohort(experiment, label, start, count):
    requests = capture(experiment.d("exec", "-T", "probe", "python", "-c", COHORT,
                                    str(start), str(count), str(VOUCHER)), env=experiment.env)
    requests = json.loads(requests)
    experiment.event(label, requests=requests)
    assert all(request["status"] == 200 for request in requests), requests
    assert all("订单号" in request["body"] for request in requests), requests
    return {request["user"]: int(request["body"].rsplit("：", 1)[-1]) for request in requests}


def execute(experiment):
    run(experiment.d("up", "-d", "--wait"), env=experiment.env)
    experiment.ready()
    experiment.sql("INSERT INTO tb_voucher (id,title,stock,status,begin_time,end_time,expire_seconds)"
                   f" VALUES ({VOUCHER},'binding recovery experiment',{STOCK},1,'2025-01-01','2030-01-01',900);")
    assert experiment.http(f"/api/voucher/{VOUCHER}/warmup", "POST")["status"] == 200
    experiment.snapshot("burst_initial", VOUCHER, STOCK)
    auth = base64.b64encode(b"lab:voucher-lab").decode()

    def bindings():
        result = experiment.probe(BINDING, "GET", auth)
        assert result["status"] == 200, result
        return json.loads(result["body"])

    original = next(item for item in bindings() if item["routing_key"] == "order.create")
    path = BINDING + "/" + quote(original["properties_key"], safe="")
    restore = json.dumps({key: original[key] for key in ("routing_key", "arguments")})
    try:
        assert experiment.probe(path, "DELETE", auth)["status"] == 204
        assert not any(item["routing_key"] == "order.create" for item in bindings())
        experiment.event("broker_binding_removed")
        old_receipts = cohort(experiment, "burst_old_requests", OLD_START, OLD_COUNT)
        matcher = re.compile(r"\[ALERT\]\[MQ_RETURN\][^\n]* body=(\{[^\n]+\})")
        old_users = set(range(OLD_START, OLD_START + OLD_COUNT))

        def returned_old_users():
            messages = (json.loads(body) for body in matcher.findall(experiment.logs()))
            counts = Counter(int(s["userId"]) for s in messages if int(s["voucherId"]) == VOUCHER)
            return counts if set(counts) == old_users else None

        returned = eventually(returned_old_users)
        if experiment.args.variant == "baseline":
            eventually(lambda: experiment.redis("SCARD", f"seckill:order:{VOUCHER}") == "0")
        pre = experiment.snapshot("unroutable_before_restore", VOUCHER, STOCK)
        assert not pre["orders"]
        expected_pending = OLD_COUNT if experiment.args.variant == "candidate" else 0
        assert len(pre["pending"]) == expected_pending, pre
        experiment.event("unroutable_confirmed", broker_returns=sum(returned.values()),
                         returned_users=sorted(returned))
    finally:
        result = experiment.probe(BINDING, "POST", auth, restore)
        assert result["status"] in (201, 204), result
        assert any(item["routing_key"] == "order.create" for item in bindings())
        experiment.event("broker_binding_restored")

    if experiment.args.variant == "candidate":
        def recovery_started():
            pending = int(experiment.redis("ZCARD", "seckill:initial-order:pending"))
            return pending if 0 < pending < OLD_COUNT else None
        pending = eventually(recovery_started)
        experiment.event("recovery_in_progress_before_fresh", pending=pending,
                         queue=experiment.queue("order.create.queue"))
    fresh_receipts = cohort(experiment, "burst_fresh_requests", FRESH_START, FRESH_COUNT)

    def progress():
        raw = experiment.sql(f"SELECT COALESCE(SUM(user_id BETWEEN {OLD_START} AND {OLD_START+OLD_COUNT-1}),0),"
                             f"COALESCE(SUM(user_id BETWEEN {FRESH_START} AND {FRESH_START+FRESH_COUNT-1}),0) "
                             f"FROM tb_voucher_order WHERE voucher_id={VOUCHER};")
        old, fresh = map(int, raw.split("\t"))
        pending = int(experiment.redis("ZCARD", "seckill:initial-order:pending"))
        experiment.event("burst_progress", old_orders=old, fresh_orders=fresh, pending=pending,
                         queue=experiment.queue("order.create.queue"))
        return old == expected_pending and fresh == FRESH_COUNT and pending == 0

    eventually(progress, timeout=70)
    time.sleep(6)
    final = experiment.snapshot("burst_final", VOUCHER, STOCK)
    expected_orders = old_receipts | fresh_receipts if experiment.args.variant == "candidate" else fresh_receipts
    assert {order["user"]: order["order"] for order in final["orders"]} == expected_orders
    assert final["redis_stock"] == final["db_stock"] == STOCK - len(expected_orders)
    assert not any(final[key] for key in ("redis_only_users", "db_only_users", "pending",
                                          "duplicate_db_users", "oversell"))
    experiment.event("complete")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact-run", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--repo", required=True, type=Path)
    parser.add_argument("--compose", required=True, type=Path)
    parser.add_argument("--project", required=True)
    args = parser.parse_args()
    if not args.project.startswith("voucher-faults-"):
        parser.error("Use a unique Compose project with the voucher-faults- prefix")
    metadata = json.loads((args.artifact_run / "raw.json").read_text(encoding="utf-8"))
    args.variant, args.revision = metadata["variant"], metadata["revision"]
    experiment = Run(args)
    experiment.reuse(args.artifact_run)
    try:
        execute(experiment)
    finally:
        try:
            (experiment.output / "app.log").write_text(experiment.logs() + "\n", encoding="utf-8")
        finally:
            run(experiment.d("stop"), env=experiment.env)
