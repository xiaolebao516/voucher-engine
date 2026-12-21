#!/usr/bin/env python3
"""Load client that runs only inside ve-p0vs2re-net against ve-p0vs2re-app:8081."""
import asyncio
import json
import os
import sys
import time

READ_TIMEOUT = 15

ERROR_CATS = {
    "error",
    "unavailable",
    "http_503",
    "success_no_id",
    "uncertain_body",
    "unclassified_200",
    "biz_rejected",
}


def argval(argv, name, default):
    prefix = name + "="
    for index, item in enumerate(argv):
        if item.startswith(prefix):
            return item[len(prefix):]
        if item == name and index + 1 < len(argv):
            return argv[index + 1]
    return default


def user_id_for(i, users, proc_id, bucket):
    if users == "same-bucket":
        return (70_000_000_000 + proc_id * 1_000_000_000 + i) * 16 + bucket
    user_base = 50_000_000 + proc_id * 1_000_000_000
    return user_base + i


def classify_and_extract(status, body):
    """Classify HTTP status + body and extract numeric order ID on success.

    Returns (category, order_id_or_None).
    Guarantees that category == "success" ONLY when a valid numeric order ID
    is actually extracted, so cats["success"] == len(confirmed_ids).
    """
    if status == 429:
        return "rate_limited", None
    if status == 503:
        return "http_503", None
    if status == 200:
        marker = "订单号："
        pos = body.find(marker)
        if pos >= 0:
            tail = body[pos + len(marker):].strip()
            tok = tail.split()[0] if tail else ""
            if tok.isdigit():
                return "success", tok
            return "success_no_id", None
        if "抢券成功" in body:
            return "success_no_id", None
        if "待确认" in body:
            return "uncertain_body", None
        if "已抢光" in body:
            return "sold_out", None
        if "限领" in body:
            return "duplicate_user", None
        return "unclassified_200", None
    return f"http_{status}", None


def classify(status, body):
    return classify_and_extract(status, body)[0]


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
    return cat in ERROR_CATS or cat.startswith("err_") or cat.startswith("http_")


def hist_add(hist, nanos):
    us = min(int(nanos / 1000), 6_000_000)
    if us < 0:
        return
    bin_us = (us // 100) * 100
    hist[bin_us] = hist.get(bin_us, 0) + 1


async def connect(host, port):
    return await asyncio.wait_for(asyncio.open_connection(host, port), 10)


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


async def request(reader, writer, host, method, path):
    payload = (
        f"{method} {path} HTTP/1.1\r\nHost: {host}\r\nContent-Length: 0\r\n"
        "Connection: keep-alive\r\n\r\n"
    ).encode()
    start = time.perf_counter_ns()
    writer.write(payload)
    await writer.drain()
    status, body, should_close = await read_response(reader)
    return status, body, time.perf_counter_ns() - start, should_close


async def lane(cfg, state, acc, ids, uncertain, deadline, meta):
    reader, writer = None, None
    try:
        while True:
            if cfg["by_duration"]:
                if time.monotonic() >= deadline:
                    return
            elif state["n"] >= cfg["amount"]:
                return
            i = state["n"]
            state["n"] += 1
            uid = user_id_for(i, cfg["users"], cfg["proc_id"], cfg["bucket"])
            path = f"/api/voucher/1/seckill?userId={uid}"
            # Never auto-retry a request that fails after send: the server may
            # have already accepted the order before the transport error.
            try:
                if reader is None or writer is None:
                    reader, writer = await connect(cfg["host"], cfg["port"])
                status, body, nanos, should_close = await request(
                    reader, writer, cfg["host"], "POST", path
                )
            except Exception as exc:
                err_cat = classify_exception(exc)
                slot = acc.setdefault(err_cat, {"n": 0, "resp": {}})
                slot["n"] += 1
                uncertain.append(f"{uid}\t{err_cat}\t{type(exc).__name__}")
                await close_writer(writer)
                reader, writer = None, None
                continue
            if cfg["respect_conn_close"] and should_close:
                meta["keepalive_reconnects"] += 1
                await close_writer(writer)
                reader, writer = None, None
            cat, order_id = classify_and_extract(status, body)
            slot = acc.setdefault(cat, {"n": 0, "resp": {}})
            slot["n"] += 1
            hist_add(slot["resp"], nanos)
            if cat == "success":
                ids.append(order_id)
            elif is_error_cat(cat):
                snippet = body.replace("\r", " ").replace("\n", " ")[:120]
                uncertain.append(f"{uid}\t{cat}\tstatus={status}\tbody={snippet}")
    finally:
        await close_writer(writer)


async def run_client(cfg):
    # Warm the app route without creating orders.
    reader, writer = await connect(cfg["host"], cfg["port"])
    try:
        await request(reader, writer, cfg["host"], "GET", "/api/voucher/1")
    finally:
        await close_writer(writer)
    acc, ids, uncertain = {}, [], []
    state = {"n": 0}
    meta = {"keepalive_reconnects": 0}
    started = time.monotonic()
    deadline = started + cfg["amount"]
    await asyncio.gather(*[
        lane(cfg, state, acc, ids, uncertain, deadline, meta) for _ in range(cfg["conc"])
    ])
    elapsed = time.monotonic() - started
    cats = {k: v["n"] for k, v in acc.items()}
    error_breakdown = {k: v for k, v in sorted(cats.items()) if is_error_cat(k)}
    error_total = sum(error_breakdown.values())
    rate_limited_total = cats.get("rate_limited", 0)
    by_cat = {}
    for key, value in acc.items():
        pairs = sorted(value["resp"].items())
        by_cat[key] = {"n": value["n"], "hist": {"resp": pairs}}
    if cfg["ids_out"]:
        with open(cfg["ids_out"], "w", encoding="utf-8") as handle:
            handle.write("\n".join(ids) + ("\n" if ids else ""))
    if cfg["uncertain_out"]:
        with open(cfg["uncertain_out"], "w", encoding="utf-8") as handle:
            handle.write("\n".join(uncertain) + ("\n" if uncertain else ""))
    total = sum(cats.values())
    print(json.dumps({
        "proc_id": cfg["proc_id"],
        "concurrency": cfg["conc"],
        "total": total,
        "elapsed": round(elapsed, 3),
        "respect_conn_close": cfg["respect_conn_close"],
        "keepalive_reconnects": meta["keepalive_reconnects"],
        "latency_metric": "full_response_ms",
        "cats": cats,
        "error_breakdown": error_breakdown,
        "error_total": error_total,
        "rate_limited_total": rate_limited_total,
        "by_cat": by_cat,
        "confirmed_ids": len(ids),
        "uncertain": len(uncertain),
    }, ensure_ascii=False))


def parse_config(argv, environ):
    host = environ.get("TARGET_HOST", "")
    port = int(environ.get("TARGET_PORT", "0"))
    if host != "ve-p0vs2re-app" or port != 8081:
        print("refusing target %s:%s" % (host, port), file=sys.stderr)
        raise SystemExit(2)
    return {
        "host": host,
        "port": port,
        "conc": int(argv[1]),
        "amount": int(argv[2]),
        "by_duration": "--duration" in argv,
        "respect_conn_close": "--ignore-conn-close" not in argv,
        "users": argval(argv, "--users", "unique"),
        "bucket": int(argval(argv, "--bucket", "0")),
        "proc_id": int(environ.get("LOAD_PROC_ID", argval(argv, "--proc-id", "0"))),
        "ids_out": argval(argv, "--ids-out", ""),
        "uncertain_out": argval(argv, "--uncertain-out", ""),
    }


def main():
    cfg = parse_config(sys.argv, os.environ)
    asyncio.run(run_client(cfg))


if __name__ == "__main__":
    main()
