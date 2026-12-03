"""Fixed-arrival HTTP load against the isolated compose stack."""

import argparse
import asyncio
import collections
import gzip
import json
import math
import re
import time
from pathlib import Path

import aiohttp
import pymysql
import redis
from yarl import URL


def percentile(values, p):
    ordered = sorted(values)
    return round(ordered[math.ceil(len(ordered) * p / 100) - 1], 3) if ordered else None


def latency(values):
    return {f"p{p}_ms": percentile(values, p) for p in (50, 95, 99, 100)}


async def run(args):
    mysql = pymysql.connect(host="mysql", user="root",
                            password="voucher-lab", database="voucher_engine", autocommit=True)
    cache = redis.Redis(host="redis", decode_responses=True)
    voucher = args.voucher
    stock = 16000
    with mysql.cursor() as cur:
        cur.execute("INSERT INTO tb_voucher (id,title,stock,stock_bucket_count,begin_time,end_time,expire_seconds) "
                    "VALUES (%s,'initial-order lab',%s,16,NOW()-INTERVAL 1 DAY,NOW()+INTERVAL 1 DAY,900)",
                    (voucher, stock))
        cur.executemany("INSERT INTO tb_voucher_stock_bucket VALUES (%s,%s,%s)",
                        [(voucher, bucket, stock // 16) for bucket in range(16)])
    if not cache.set(f"seckill:stock:{voucher}", stock, nx=True):
        raise RuntimeError("voucher stock key already exists")

    rows = []
    committed = {}
    samples = []
    finish = asyncio.Event()

    def query_orders():
        with mysql.cursor() as cur:
            cur.execute("SELECT user_id,id,status FROM tb_voucher_order WHERE voucher_id=%s", (voucher,))
            return cur.fetchall()

    auth = aiohttp.BasicAuth("lab", "voucher-lab")
    async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=256),
                                     timeout=aiohttp.ClientTimeout(total=15)) as client:
        deadline = time.perf_counter() + 60
        while time.perf_counter() < deadline:
            try:
                async with client.get("http://app:8081/actuator/health") as health:
                    if health.ok and (await health.json())["status"] == "UP":
                        break
            except (aiohttp.ClientError, TimeoutError):
                pass
            await asyncio.sleep(1)
        else:
            raise RuntimeError("experiment app failed health probe")
        start = time.perf_counter() + 1
        start_unix_ms = round(time.time() * 1000) + 1000

        async def request(sequence):
            user = voucher * 100000 + sequence
            # An immediate retry for each hundredth user verifies qualification and idempotence.
            if sequence > 0 and sequence % 100 == 1:
                user -= 1
            due = start + sequence / args.rate
            sent = time.perf_counter()
            try:
                url = f"http://app:8081/api/voucher/{voucher}/seckill?userId={user}"
                async with client.post(url) as response:
                    body = await response.text()
                    status = response.status
            except (aiohttp.ClientError, TimeoutError) as exc:
                body = type(exc).__name__
                status = 0
            received = time.perf_counter()
            match = re.search(r"订单号：(\d+)$", body) if status == 200 else None
            rows.append({"sequence": sequence, "user": user, "status": status,
                         "body": body, "order": int(match[1]) if match else None,
                         "send_ms": round((sent - start) * 1000, 3),
                         "lag_ms": round((sent - due) * 1000, 3),
                         "http_ms": round((received - sent) * 1000, 3),
                         "received_ms": round((received - start) * 1000, 3)})

        async def observe_orders():
            interval = 0.25
            while not finish.is_set():
                records = await asyncio.to_thread(query_orders)
                detected = round((time.perf_counter() - start) * 1000, 3)
                for user, order, status in records:
                    committed.setdefault(user, [order, status, detected])
                await asyncio.sleep(interval)

        async def observe_queue():
            url = "http://rabbitmq:15672/api/queues/%2F/"
            while not finish.is_set():
                sample = {"time_ms": round((time.perf_counter() - start) * 1000, 3),
                          "committed": len(committed), "queues": {}}
                for name in ("order.create.queue", "order.retry.5s.queue", "order.retry.30s.queue", "order.dlq.queue"):
                    async with client.get(URL(url + name, encoded=True), auth=auth) as reply:
                        reply.raise_for_status()
                        data = await reply.json()
                        sample["queues"][name] = [data.get(k) for k in ("messages_ready", "messages_unacknowledged")]
                sample["pending"] = await asyncio.to_thread(cache.zcard, "seckill:initial-order:pending")
                samples.append(sample)
                await asyncio.sleep(1)

        observers = [asyncio.create_task(task()) for task in (observe_orders, observe_queue)]
        senders = []
        try:
            for sequence in range(args.rate * args.seconds):
                await asyncio.sleep(max(0, start + sequence / args.rate - time.perf_counter()))
                senders.append(asyncio.create_task(request(sequence)))
            await asyncio.gather(*senders)
            deadline = time.perf_counter() + args.drain_seconds
            accepted = {row["user"] for row in rows if row["order"]}
            while not accepted.issubset(committed) and time.perf_counter() < deadline:
                await asyncio.sleep(0.25)
            await asyncio.sleep(1.5)
        finally:
            finish.set()
            await asyncio.gather(*observers)

    accepted_rows = [row for row in rows if row["order"]]
    accepted_by_user = {row["user"]: row["order"] for row in accepted_rows}
    qualified = {int(user) for user in cache.smembers(f"seckill:order:{voucher}")}
    with mysql.cursor() as cur:
        cur.execute("SELECT SUM(stock),MIN(stock) FROM tb_voucher_stock_bucket WHERE voucher_id=%s", (voucher,))
        db_stock, min_stock = map(int, cur.fetchone())
    redis_stock = int(cache.get(f"seckill:stock:{voucher}"))
    duration = args.seconds
    end_of_window = sum(data[2] <= duration * 1000 for data in committed.values())
    summary = {
        "offered": len(rows), "accepted": len(accepted_rows), "committed": len(committed),
        "committed_per_second_during_window": end_of_window / duration,
        "committed_per_second_through_drain": round(len(committed) / max(
            duration, max((data[2] for data in committed.values()), default=0) / 1000), 3),
        "qualified": len(qualified), "accepted_latency": latency([r["http_ms"] for r in accepted_rows]),
        "arrival_lag": latency([r["lag_ms"] for r in rows]),
        "submit_to_commit_observed": latency([committed[r["user"]][2] - r["send_ms"]
                                               for r in accepted_rows if r["user"] in committed]),
        "counts": dict(collections.Counter(str(r["status"]) if r["status"] != 200 else
                                           "accepted" if r["order"] else r["body"] for r in rows)),
        "stock": {"initial": stock, "mysql": db_stock, "redis": redis_stock, "minimum_bucket": min_stock},
        "qualification_only": sorted(qualified - committed.keys()),
        "committed_without_qualification": sorted(committed.keys() - qualified),
        "accepted_order_mismatches": sorted(user for user, order in accepted_by_user.items()
                                            if committed.get(user, [None])[0] != order),
        "duplicate_acceptances": len(accepted_rows) - len(accepted_by_user),
        "unexpected_committed_users": sorted(committed.keys() - accepted_by_user.keys()),
        "pending_at_end": cache.zcard("seckill:initial-order:pending"),
    }
    print(json.dumps(summary), flush=True)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(args.output, "wt", encoding="utf-8") as raw:
        json.dump({"settings": vars(args) | {"output": args.output.name}, "summary": summary,
                   "start_unix_ms": start_unix_ms, "requests": sorted(rows, key=lambda r: r["sequence"]),
                   "committed": committed, "broker": samples}, raw, ensure_ascii=False, separators=(",", ":"))
    mysql.close()
    cache.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--rate", required=True, type=int)
    parser.add_argument("--seconds", default=20, type=int)
    parser.add_argument("--voucher", required=True, type=int)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--drain-seconds", default=30, type=int)
    parser.add_argument("--output", required=True, type=Path)
    asyncio.run(run(parser.parse_args()))
