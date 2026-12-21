#!/usr/bin/env python3
"""Short fallback injection for the dedicated diag stack.

Request shape matches the reviewed load client: POST /api/voucher/1/seckill,
same-bucket user formula, Connection: close is honored, and a failed send is
not retried. This file refuses every target except ve-p0vdiag-app:8081.
"""
import asyncio
import json
import os
import sys
import time

READ_TIMEOUT = 15
REQUEST_CAP = 500
HOST = "ve-p0vdiag-app"
PORT = 8081


def argval(argv, name, default):
    prefix = name + "="
    for index, item in enumerate(argv):
        if item.startswith(prefix):
            return item[len(prefix):]
        if item == name and index + 1 < len(argv):
            return argv[index + 1]
    return default


def user_id_for(i, proc_id, bucket):
    return (70_000_000_000 + proc_id * 1_000_000_000 + i) * 16 + bucket


def classify_and_extract(status, body):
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
    return cat in {
        "error", "unavailable", "http_503", "success_no_id",
        "uncertain_body", "unclassified_200", "biz_rejected",
    } or cat.startswith("err_") or cat.startswith("http_")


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
        raise ValueError("malformed status line")
    version = parts[0].decode("iso-8859-1", "replace").upper()
    status = int(parts[1])
    headers = {}
    while True:
        line = await asyncio.wait_for(reader.readuntil(b"\r\n"), READ_TIMEOUT)
        if line in (b"\r\n", b"\n"):
            break
        key, _, value = line.decode("iso-8859-1", "replace").partition(":")
        headers[key.strip().lower()] = value.strip()
    length = int(headers.get("content-length", "0"))
    body = await asyncio.wait_for(reader.readexactly(length), READ_TIMEOUT) if length else b""
    tokens = {tok.strip() for tok in headers.get("connection", "").lower().split(",") if tok.strip()}
    should_close = ("close" in tokens) or (version == "HTTP/1.0" and "keep-alive" not in tokens)
    return status, body.decode("utf-8", "replace"), should_close


async def request(reader, writer, host, method, path):
    payload = (
        f"{method} {path} HTTP/1.1\r\nHost: {host}\r\nContent-Length: 0\r\n"
        "Connection: keep-alive\r\n\r\n"
    ).encode()
    writer.write(payload)
    await writer.drain()
    status, body, should_close = await read_response(reader)
    return status, body, should_close


def stop_requested(path):
    return os.path.exists(path)


async def lane(cfg, state, acc, ids, uncertain, meta):
    reader, writer = None, None
    try:
        while True:
            if stop_requested(cfg["stop_file"]) or state["n"] >= cfg["amount"]:
                return
            i = state["n"]
            state["n"] += 1
            uid = user_id_for(i, cfg["proc_id"], 0)
            path = f"/api/voucher/1/seckill?userId={uid}"
            try:
                if reader is None or writer is None:
                    reader, writer = await connect(cfg["host"], cfg["port"])
                status, body, should_close = await request(reader, writer, cfg["host"], "POST", path)
            except Exception as exc:
                acc[classify_exception(exc)] = acc.get(classify_exception(exc), 0) + 1
                uncertain.append(classify_exception(exc))
                await close_writer(writer)
                reader, writer = None, None
                continue
            if should_close:
                meta["keepalive_reconnects"] += 1
                await close_writer(writer)
                reader, writer = None, None
            cat, order_id = classify_and_extract(status, body)
            acc[cat] = acc.get(cat, 0) + 1
            if cat == "success" and order_id:
                ids.append(order_id)
            elif is_error_cat(cat):
                uncertain.append(cat)
    finally:
        await close_writer(writer)


async def run_client(cfg):
    reader, writer = await connect(cfg["host"], cfg["port"])
    try:
        await request(reader, writer, cfg["host"], "GET", "/api/voucher/1")
    finally:
        await close_writer(writer)
    acc, ids, uncertain = {}, [], []
    state = {"n": 0}
    meta = {"keepalive_reconnects": 0}
    started = time.monotonic()
    await asyncio.gather(*[lane(cfg, state, acc, ids, uncertain, meta) for _ in range(cfg["conc"])])
    elapsed = time.monotonic() - started
    if cfg["ids_out"]:
        with open(cfg["ids_out"], "w", encoding="utf-8") as handle:
            handle.write("\n".join(ids) + ("\n" if ids else ""))
    error_total = sum(v for k, v in acc.items() if is_error_cat(k))
    print(json.dumps({
        "concurrency": cfg["conc"],
        "request_cap": cfg["amount"],
        "attempted": state["n"],
        "stopped_by_capture": stop_requested(cfg["stop_file"]),
        "elapsed_sec": round(elapsed, 3),
        "cats": acc,
        "error_total": error_total,
        "success": acc.get("success", 0),
        "confirmed_ids": len(ids),
        "uncertain": len(uncertain),
        "keepalive_reconnects": meta["keepalive_reconnects"],
    }, ensure_ascii=False), flush=True)


def main():
    host = os.environ.get("TARGET_HOST", "")
    port = int(os.environ.get("TARGET_PORT", "0"))
    if host != HOST or port != PORT:
        print("refusing target", file=sys.stderr)
        raise SystemExit(2)
    if "--duration" in sys.argv or "--ignore-conn-close" in sys.argv:
        print("refusing duration or ignore-conn-close", file=sys.stderr)
        raise SystemExit(2)
    amount = int(sys.argv[1])
    conc = int(sys.argv[2])
    if amount != REQUEST_CAP or conc != 16:
        print("refusing parameters", file=sys.stderr)
        raise SystemExit(2)
    if argval(sys.argv, "--users", "same-bucket") != "same-bucket":
        print("refusing users", file=sys.stderr)
        raise SystemExit(2)
    cfg = {
        "host": host,
        "port": port,
        "amount": amount,
        "conc": conc,
        "proc_id": int(os.environ.get("LOAD_PROC_ID", "0")),
        "stop_file": os.environ.get("STOP_FILE", "/work/STOP"),
        "ids_out": argval(sys.argv, "--ids-out", "/work/ledgers/ids.txt"),
    }
    asyncio.run(run_client(cfg))


if __name__ == "__main__":
    main()
