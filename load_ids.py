#!/usr/bin/env python3
"""Load client that runs only inside ve-p0v-net against ve-p0v-app:8081."""
import asyncio
import json
import os
import sys
import time

HOST = os.environ.get("TARGET_HOST", "")
PORT = int(os.environ.get("TARGET_PORT", "0"))
if HOST != "ve-p0v-app" or PORT != 8081:
    print("refusing target %s:%s" % (HOST, PORT), file=sys.stderr)
    raise SystemExit(2)


def argval(name, default):
    prefix = name + "="
    argv = sys.argv
    for index, item in enumerate(argv):
        if item.startswith(prefix):
            return item[len(prefix):]
        if item == name and index + 1 < len(argv):
            return argv[index + 1]
    return default


CONC = int(sys.argv[1])
AMOUNT = int(sys.argv[2])
BY_DURATION = "--duration" in sys.argv
RESPECT_CONN_CLOSE = "--ignore-conn-close" not in sys.argv
USERS = argval("--users", "unique")
BUCKET = int(argval("--bucket", "0"))
PROC_ID = int(os.environ.get("LOAD_PROC_ID", argval("--proc-id", "0")))
IDS_OUT = argval("--ids-out", "")
UNCERTAIN_OUT = argval("--uncertain-out", "")
USER_BASE = 50_000_000 + PROC_ID * 1_000_000_000
READ_TIMEOUT = 15


def user_id_for(i):
    if USERS == "same-bucket":
        return (70_000_000_000 + PROC_ID * 1_000_000_000 + i) * 16 + BUCKET
    return USER_BASE + i


def classify(status, body):
    if status == 429:
        return "rate_limited"
    if status == 503:
        return "unavailable"
    if status == 200 and "订单号：" in body:
        return "success"
    if status == 200 and "抢券成功" in body:
        return "success_no_id"
    if status == 200 and "待确认" in body:
        return "uncertain_body"
    if status == 200 and "已抢光" in body:
        return "sold_out"
    if status == 200 and "限领" in body:
        return "duplicate_user"
    if status == 200:
        return "biz_rejected"
    return f"http_{status}"


def classify_exception(exc):
    if isinstance(exc, (asyncio.TimeoutError, TimeoutError)):
        return "err_timeout"
    if isinstance(exc, asyncio.IncompleteReadError):
        return "err_eof"
    if isinstance(exc, (ConnectionResetError, BrokenPipeError, ConnectionAbortedError)):
        return "err_reset"
    if isinstance(exc, (ConnectionRefusedError, OSError)):
        return "err_io"
    if isinstance(exc, ValueError):
        return "err_parse"
    return "err_other"


def is_error_cat(cat):
    return cat == "error" or cat.startswith("err_") or cat.startswith("http_")


def hist_add(hist, nanos):
    us = min(int(nanos / 1000), 6_000_000)
    if us < 0:
        return
    bin_us = (us // 100) * 100
    hist[bin_us] = hist.get(bin_us, 0) + 1


async def connect():
    return await asyncio.wait_for(asyncio.open_connection(HOST, PORT), 10)


async def close_writer(writer):
    if writer is None:
        return
    try:
        writer.close()
        await writer.wait_closed()
    except Exception:
        pass


async def read_response(reader):
    status_line = await asyncio.wait_for(reader.readuntil(b"\r\n"), READ_TIMEOUT)
    parts = status_line.split()
    if len(parts) < 2:
        raise ValueError(f"malformed status line: {status_line!r}")
    version = parts[0].decode("iso-8859-1", "replace").upper()
    status = int(parts[1])
    headers = {}
    while True:
        line = await asyncio.wait_for(reader.readuntil(b"\r\n"), READ_TIMEOUT)
        if line == b"\r\n":
            break
        key, value = line.decode("iso-8859-1").split(":", 1)
        k = key.strip().lower()
        v = value.strip()
        if k in headers:
            headers[k] = headers[k] + ", " + v
        else:
            headers[k] = v
    if "chunked" in headers.get("transfer-encoding", "").lower():
        chunks = []
        while True:
            size_line = await asyncio.wait_for(reader.readuntil(b"\r\n"), READ_TIMEOUT)
            size_hex = size_line.split(b";", 1)[0].strip() or b"0"
            size = int(size_hex, 16)
            if size == 0:
                await asyncio.wait_for(reader.readuntil(b"\r\n"), READ_TIMEOUT)
                break
            chunks.append(await asyncio.wait_for(reader.readexactly(size), READ_TIMEOUT))
            await asyncio.wait_for(reader.readexactly(2), READ_TIMEOUT)
        body = b"".join(chunks)
    else:
        length = int(headers.get("content-length", "0"))
        body = await asyncio.wait_for(reader.readexactly(length), READ_TIMEOUT) if length else b""
    conn_tokens = {
        tok.strip()
        for tok in headers.get("connection", "").lower().split(",")
        if tok.strip()
    }
    should_close = ("close" in conn_tokens) or (
        version == "HTTP/1.0" and "keep-alive" not in conn_tokens
    )
    return status, body.decode("utf-8", "replace"), should_close


async def request(reader, writer, method, path):
    payload = (
        f"{method} {path} HTTP/1.1\r\nHost: {HOST}\r\nContent-Length: 0\r\n"
        "Connection: keep-alive\r\n\r\n"
    ).encode()
    start = time.perf_counter_ns()
    writer.write(payload)
    await writer.drain()
    status, body, should_close = await read_response(reader)
    return status, body, time.perf_counter_ns() - start, should_close


async def lane(state, acc, ids, uncertain, deadline, meta):
    reader, writer = None, None
    try:
        while True:
            if BY_DURATION:
                if time.monotonic() >= deadline:
                    return
            elif state["n"] >= AMOUNT:
                return
            i = state["n"]
            state["n"] += 1
            uid = user_id_for(i)
            path = f"/api/voucher/1/seckill?userId={uid}"
            # Never auto-retry a request that fails after send: the server may
            # have already accepted the order before the transport error.
            try:
                if reader is None or writer is None:
                    reader, writer = await connect()
                status, body, nanos, should_close = await request(reader, writer, "POST", path)
            except Exception as exc:
                err_cat = classify_exception(exc)
                slot = acc.setdefault(err_cat, {"n": 0, "resp": {}})
                slot["n"] += 1
                uncertain.append(f"{uid}\t{err_cat}\t{type(exc).__name__}")
                await close_writer(writer)
                reader, writer = None, None
                continue
            if RESPECT_CONN_CLOSE and should_close:
                meta["keepalive_reconnects"] += 1
                await close_writer(writer)
                reader, writer = None, None
            cat = classify(status, body)
            slot = acc.setdefault(cat, {"n": 0, "resp": {}})
            slot["n"] += 1
            hist_add(slot["resp"], nanos)
            if cat == "success":
                marker = "订单号："
                pos = body.find(marker)
                if pos >= 0 and body[pos + len(marker):].split()[0].isdigit():
                    ids.append(body[pos + len(marker):].split()[0])
                else:
                    uncertain.append(f"{uid}\tsuccess_no_id\tmissing_order_id")
            elif cat in ("success_no_id", "uncertain_body") or cat.startswith("http_"):
                uncertain.append(f"{uid}\t{cat}\tstatus={status}")
    finally:
        await close_writer(writer)


async def main():
    # Warm the app route without creating orders.
    reader, writer = await connect()
    try:
        await request(reader, writer, "GET", "/api/voucher/1")
    finally:
        await close_writer(writer)
    acc, ids, uncertain = {}, [], []
    state = {"n": 0}
    meta = {"keepalive_reconnects": 0}
    started = time.monotonic()
    deadline = started + AMOUNT
    await asyncio.gather(*[
        lane(state, acc, ids, uncertain, deadline, meta) for _ in range(CONC)
    ])
    elapsed = time.monotonic() - started
    cats = {k: v["n"] for k, v in acc.items()}
    error_breakdown = {k: v for k, v in cats.items() if is_error_cat(k)}
    error_total = sum(error_breakdown.values())
    by_cat = {}
    for key, value in acc.items():
        pairs = sorted(value["resp"].items())
        by_cat[key] = {"n": value["n"], "hist": {"resp": pairs}}
    if IDS_OUT:
        with open(IDS_OUT, "w", encoding="utf-8") as handle:
            handle.write("\n".join(ids) + ("\n" if ids else ""))
    if UNCERTAIN_OUT:
        with open(UNCERTAIN_OUT, "w", encoding="utf-8") as handle:
            handle.write("\n".join(uncertain) + ("\n" if uncertain else ""))
    total = sum(cats.values())
    print(json.dumps({
        "proc_id": PROC_ID,
        "concurrency": CONC,
        "total": total,
        "elapsed": round(elapsed, 3),
        "respect_conn_close": RESPECT_CONN_CLOSE,
        "keepalive_reconnects": meta["keepalive_reconnects"],
        "latency_metric": "full_response_ms",
        "cats": cats,
        "error_breakdown": error_breakdown,
        "error_total": error_total,
        "by_cat": by_cat,
        "confirmed_ids": len(ids),
        "uncertain": len(uncertain),
    }, ensure_ascii=False))


if __name__ == "__main__":
    asyncio.run(main())
