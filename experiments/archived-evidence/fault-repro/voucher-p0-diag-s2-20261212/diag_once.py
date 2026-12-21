#!/usr/bin/env python3
"""One normal fallback diagnosis on the dedicated ve-p0v-diag-20261212 stack.

Does not purge queues, does not retry, and does not write the old HOLD directory.
"""
import hashlib
import json
import queue
import re
import subprocess
import threading
import time
from pathlib import Path

RUN = Path(r"D:\wyl\voucher-p0-diag-s2-20261212")
OLD_HOLD = Path(r"D:\wyl\voucher-engine-p0-verify\runs\p0-verify-20261212\SCENE_HOLD")
EVIDENCE = RUN / "evidence"
LEDGER = RUN / "ledgers"
JAR = RUN / "jars" / "diag-39a2056.jar"
COMMIT = "39a205658d069f0729d2163cce04e70022dd78b5"
BASELINE = "50c1161a1de792558b82577b7520551d72c91d63"
FIN_ID = "4802a63d4c8f1d86e21f43ed70afcbd0633eea0e2b0b7866ffa1e6e18d415be2"
OLD_NAMES = ("ve-p0v2-mysql", "ve-p0v2-redis", "ve-p0v2-mq", "ve-p0v2-app", "ve-p0v2-probe")
NEW_NAMES = ("ve-p0vdiag-mysql", "ve-p0vdiag-redis", "ve-p0vdiag-mq", "ve-p0vdiag-app", "ve-p0vdiag-probe")
NEW_VOLUMES = (
    "ve-p0v-diag-20261212-mysql",
    "ve-p0v-diag-20261212-redis",
    "ve-p0v-diag-20261212-mq",
)
REQUEST_CAP = 500
DRAIN_LIMIT_SEC = 180
RECONCILE_LIMIT_SEC = 120
STOCK = 1_000_000
BUCKETS = 16
FULL_RE = re.compile(
    r"size=(?P<size>\d+), bucketCount=(?P<bucket_count>-?\d+), phase=(?P<phase>[^,]+), "
    r"exClass=(?P<ex_class>[^,]+), causeChain=(?P<cause_chain>[^,]+), "
    r"frames=(?P<frames>\[[^\]]*\]), rootFrames=(?P<root_frames>\[[^\]]*\]|same)"
)


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def run(cmd, timeout=60):
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, encoding="utf-8", errors="replace")
    text = (proc.stdout or "") + (proc.stderr or "")
    if any(token in text.lower() for token in ("password=", "mysql_root", "rabbitmq_default")):
        text = "<redacted>\n"
    return proc.returncode, text


def mysql(sql, timeout=30):
    code, text = run([
        "docker", "exec", "ve-p0vdiag-mysql", "sh", "-c",
        'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" -N voucher_p0vdiag -e ' + json.dumps(sql),
    ], timeout=timeout)
    lines = [ln for ln in text.splitlines() if "password" not in ln.lower() and not ln.startswith("mysql:")]
    if code != 0:
        raise RuntimeError("mysql command failed: " + " ".join(lines)[:300])
    return "\n".join(lines).strip()


def redis_cli(*args):
    code, text = run(["docker", "exec", "ve-p0vdiag-redis", "redis-cli", *args], timeout=20)
    if code != 0:
        raise RuntimeError("redis command failed")
    return text.strip()


def rabbit(*args, timeout=30):
    code, text = run(["docker", "exec", "ve-p0vdiag-mq", "rabbitmqctl", *args], timeout=timeout)
    if code != 0:
        raise RuntimeError("rabbitmqctl failed: " + text[-300:])
    return text


def inspect(name):
    proc = subprocess.run(["docker", "inspect", name], capture_output=True, timeout=20)
    if proc.returncode != 0:
        return None
    info = json.loads(proc.stdout.decode("utf-8"))[0]
    info.pop("Config", None)
    info.pop("HostConfig", None)
    info.pop("Args", None)
    return info


def hold(reason, evidence):
    payload = {"reason": reason, "evidence": evidence, "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    path = RUN / "SCENE_HOLD"
    if not path.exists():
        path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    write_result(evidence | {"verdict": "HOLD", "reason": reason, "scene_hold": True})
    raise SystemExit(2)


def write_result(payload):
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    path = EVIDENCE / "diag-result.json"
    if path.exists():
        return
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def fallback_buckets():
    rest = STOCK
    others = [rest // (BUCKETS - 1)] * (BUCKETS - 1)
    for i in range(rest % (BUCKETS - 1)):
        others[i] += 1
    buckets = [0, *others]
    if sum(buckets) != STOCK or buckets[0] != 0:
        raise RuntimeError("fallback bucket plan mismatch")
    return buckets


def parse_frames(text):
    if text == "same":
        return "same"
    body = text[1:-1].strip()
    if not body:
        return []
    frames = []
    for part in body.split(" | "):
        class_name, sep, method_line = part.rpartition("#")
        method, _, line = method_line.rpartition(":")
        if not class_name or not sep or not method:
            continue
        frames.append({"class": class_name, "method": method, "line": int(line) if line.lstrip("-").isdigit() else line})
    return frames


def parse_capture(line):
    match = FULL_RE.search(line)
    if not match:
        return None
    cause = [item.strip() for item in match.group("cause_chain").split("->")]
    return {
        "phase": match.group("phase"),
        "exception_class": match.group("ex_class"),
        "cause_chain_classes": cause,
        "frames": parse_frames(match.group("frames")),
        "root_frames": parse_frames(match.group("root_frames")),
        "batch_size": int(match.group("size")),
        "bucket_count": int(match.group("bucket_count")),
    }


def preflight(old_hold_mtime, expected_jar):
    problems = []
    if not OLD_HOLD.exists():
        problems.append("old SCENE_HOLD missing")
    elif OLD_HOLD.stat().st_mtime != old_hold_mtime:
        problems.append("old SCENE_HOLD changed")
    fin = inspect("finservice-mysql84")
    if not fin or fin["Id"] != FIN_ID or fin["State"]["Status"] != "running":
        problems.append("Fin identity drifted")
    else:
        nets = fin["NetworkSettings"]["Networks"]
        if "ve-p0vdiag-net" in nets or "ve-p0v2-net" in nets:
            problems.append("Fin attached to a voucher network")
    old_ids = {}
    for name in OLD_NAMES:
        info = inspect(name)
        if not info or info["State"]["Status"] != "running":
            problems.append(f"old container not running: {name}")
            continue
        old_ids[name] = info["Id"]
        nets = info["NetworkSettings"]["Networks"]
        if "ve-p0vdiag-net" in nets:
            problems.append(f"old container attached to diag network: {name}")
    code, queue_text = run([
        "docker", "exec", "ve-p0v2-mq", "rabbitmqctl", "list_queues", "-p", "p0v2",
        "name", "messages",
    ], timeout=30)
    if code != 0 or "order.create.queue\t0" not in queue_text:
        problems.append("old stack queue is not idle")
    code, stats = run(["docker", "stats", "--no-stream", "--format", "{{.Name}} {{.CPUPerc}}"], timeout=30)
    heavy = []
    if code == 0:
        for line in stats.splitlines():
            parts = line.split()
            if len(parts) != 2 or parts[0] in NEW_NAMES:
                continue
            cpu = float(parts[1].rstrip("%") or 0)
            if cpu >= 25:
                heavy.append(line)
    if heavy:
        problems.append("heavy load: " + ",".join(heavy))
    code, procs = run(["powershell", "-NoProfile", "-Command",
                       "Get-CimInstance Win32_Process | Where-Object { $_.CommandLine -match 'p0v_harness.py' -and $_.ProcessId -ne $PID } | Select-Object -ExpandProperty ProcessId"], timeout=30)
    if code == 0 and procs.strip():
        problems.append("p0v harness process present")
    for name in NEW_NAMES:
        info = inspect(name)
        if not info or info["State"]["Status"] != "running":
            problems.append(f"diag container not running: {name}")
            continue
        nets = list(info["NetworkSettings"]["Networks"])
        if nets != ["ve-p0vdiag-net"]:
            problems.append(f"diag network mismatch: {name} {nets}")
        for mount in info["Mounts"]:
            source = mount.get("Source") or ""
            name_or_source = mount.get("Name") or source
            if "p0-verify-20261212" in source or "p0-verify-20261211" in source:
                problems.append(f"diag mount borrows old run dir: {name}")
            if name_or_source.startswith("ve-p0v2-") or "finservice" in name_or_source:
                problems.append(f"diag mount borrows old volume: {name}")
    if mysql("SELECT run_id FROM p0v_sentinel") != "ve-p0v-diag-20261212":
        problems.append("sentinel mismatch")
    durability = mysql("SELECT @@innodb_flush_log_at_trx_commit, @@sync_binlog, @@innodb_buffer_pool_size")
    if durability != "1\t1\t268435456":
        problems.append("durability mismatch: " + durability)
    if redis_cli("PING") != "PONG":
        problems.append("redis ping failed")
    mem = redis_cli("CONFIG", "GET", "maxmemory").split()
    policy = redis_cli("CONFIG", "GET", "maxmemory-policy").split()
    if "268435456" not in mem or "noeviction" not in policy:
        problems.append("redis memory policy mismatch")
    vhosts = rabbit("list_vhosts", "name")
    names = [ln.strip() for ln in vhosts.splitlines() if ln.strip() and ln.strip() not in {"name"} and not ln.startswith("Listing") and not ln.startswith("Timeout")]
    if "p0vdiag" not in names or "p0v2" in names or "/" in names and "p0v2" in names:
        problems.append("diag broker vhost is not isolated")
    if "p0vdiag" not in names:
        problems.append("p0vdiag vhost missing")
    consumers = rabbit("list_consumers", "-p", "p0vdiag", "queue_name", "ack_required", "prefetch_count")
    create = [ln for ln in consumers.splitlines() if ln.startswith("order.create.queue\t")]
    if len(create) != 4 or any("\ttrue\t500" not in ln for ln in create):
        problems.append("create consumers are not 4 manual-ack prefetch 500")
    channels = rabbit("list_channels", "confirm", "messages_unacknowledged")
    confirm_lines = [ln for ln in channels.splitlines() if ln.startswith("true\t")]
    if len(confirm_lines) < 4:
        problems.append("publisher confirm channels missing")
    code, jar_text = run(["docker", "exec", "ve-p0vdiag-app", "sha256sum", "/app/app.jar"], timeout=30)
    jar_sha = jar_text.split()[0] if code == 0 and jar_text else ""
    if jar_sha != expected_jar:
        problems.append("running jar hash mismatch")
    queues = rabbit("list_queues", "-p", "p0vdiag", "name", "messages", "messages_unacknowledged")
    busy = [ln for ln in queues.splitlines() if "\t0\t0" not in ln and ln.startswith("order.")]
    if busy:
        problems.append("diag queues not empty before injection")
    return problems, old_ids


def seed():
    buckets = fallback_buckets()
    values = ",".join(f"(1,{i},{buckets[i]})" for i in range(BUCKETS))
    mysql(
        "START TRANSACTION;"
        "DELETE FROM tb_voucher_stock_bucket WHERE voucher_id=1;"
        "UPDATE tb_voucher SET stock_bucket_count=16, stock=0, status=1, "
        "begin_time='2020-01-01 00:00:00', end_time='2099-12-31 23:59:59', expire_seconds=86400 WHERE id=1;"
        f"INSERT INTO tb_voucher_stock_bucket(voucher_id,bucket_id,stock) VALUES {values};"
        "COMMIT;"
    )
    redis_cli("DEL", "seckill:stock:1", "seckill:order:1", "seckill:refund:1")
    redis_cli("SET", "seckill:stock:1", str(STOCK))
    stock = mysql("SELECT COALESCE(SUM(stock),0) FROM tb_voucher_stock_bucket")
    bucket0 = mysql("SELECT stock FROM tb_voucher_stock_bucket WHERE voucher_id=1 AND bucket_id=0")
    if stock != str(STOCK) or bucket0 != "0" or redis_cli("GET", "seckill:stock:1") != str(STOCK):
        hold("seed verification failed", {"stock": stock, "bucket0": bucket0})
    return buckets


def watch_and_inject():
    stop = RUN / "STOP"
    if stop.exists():
        stop.unlink()
    LEDGER.mkdir(parents=True, exist_ok=True)
    since = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(time.time() - 2))
    logs = subprocess.Popen(
        ["docker", "logs", "-f", "--since", since, "ve-p0vdiag-app"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace",
    )
    lines = queue.Queue()

    def pump():
        for line in logs.stdout:
            lines.put(line)

    threading.Thread(target=pump, daemon=True).start()
    client = subprocess.Popen(
        ["docker", "exec", "-e", "TARGET_HOST=ve-p0vdiag-app", "-e", "TARGET_PORT=8081",
         "-e", "LOAD_PROC_ID=0", "-e", "STOP_FILE=/work/STOP",
         "ve-p0vdiag-probe", "python", "/work/diag_client.py", "500", "16",
         "--users=same-bucket", "--ids-out", "/work/ledgers/ids.txt"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace",
    )
    capture = None
    started = time.time()
    try:
        while client.poll() is None and time.time() - started < 90:
            try:
                line = lines.get(timeout=0.2)
            except queue.Empty:
                continue
            parsed = parse_capture(line)
            if parsed and capture is None:
                capture = parsed
                stop.write_text("captured\n", encoding="utf-8")
        if capture is None:
            deadline = time.time() + 5
            while time.time() < deadline:
                try:
                    parsed = parse_capture(lines.get(timeout=0.2))
                except queue.Empty:
                    continue
                if parsed:
                    capture = parsed
                    break
        if client.poll() is None:
            client.kill()
        out, err = client.communicate(timeout=20)
    finally:
        logs.kill()
        logs.wait(timeout=10)
    summary = {}
    for line in (out or "").splitlines():
        if line.startswith("{"):
            summary = json.loads(line)
    if err and "refusing" in err:
        hold("diagnostic client refused its target or parameters", {"client_error": "refused"})
    if not summary:
        hold("diagnostic client produced no count summary", {"client_exit": client.returncode})
    return capture, summary


def drain():
    deadline = time.time() + DRAIN_LIMIT_SEC
    last = ""
    while time.time() < deadline:
        last = rabbit("list_queues", "-p", "p0vdiag", "name", "messages", "messages_unacknowledged")
        rows = [ln for ln in last.splitlines() if ln.startswith("order.")]
        if rows and all(ln.endswith("\t0\t0") or "\t0\t0" in ln for ln in rows):
            return {"drained": True, "elapsed_sec": round(DRAIN_LIMIT_SEC - (deadline - time.time()), 3)}
        time.sleep(2)
    counts = {}
    for ln in last.splitlines():
        parts = ln.split("\t")
        if len(parts) == 3 and parts[0].startswith("order."):
            counts[parts[0]] = {"messages": int(parts[1]), "unacked": int(parts[2])}
    return {"drained": False, "queues": counts}


def reconcile():
    deadline = time.time() + RECONCILE_LIMIT_SEC
    sql = (
        "SELECT (SELECT COUNT(*) FROM tb_voucher_order),"
        "(SELECT COUNT(*) FROM tb_voucher_order WHERE stock_bucket_id <> MOD(user_id, 16)),"
        "(SELECT COUNT(*) FROM tb_voucher_order WHERE stock_bucket_id = MOD(user_id, 16)),"
        "(SELECT COALESCE(SUM(stock),0) FROM tb_voucher_stock_bucket),"
        "(SELECT COUNT(*) FROM tb_voucher_stock_bucket WHERE stock < 0),"
        "(SELECT COUNT(*) FROM (SELECT user_id FROM tb_voucher_order GROUP BY user_id, voucher_id HAVING COUNT(*) > 1) d),"
        "(SELECT COUNT(*) FROM tb_local_message WHERE status=0),"
        "(SELECT COUNT(*) FROM tb_mq_consume_log)"
    )
    text = mysql(sql, timeout=max(5, int(deadline - time.time())))
    parts = text.split("\t")
    if len(parts) != 8:
        raise RuntimeError("reconcile column mismatch")
    keys = ["orders", "fallback_orders", "preferred_orders", "db_stock", "negative_buckets",
            "duplicate_pairs", "pending_outbox", "consume_log_rows"]
    rec = {key: int(value) for key, value in zip(keys, parts)}
    rec["redis_stock"] = int(redis_cli("GET", "seckill:stock:1") or 0)
    rec["redis_users"] = int(redis_cli("SCARD", "seckill:order:1") or 0)
    ids_path = LEDGER / "ids.txt"
    confirmed = 0
    if ids_path.exists():
        confirmed = sum(1 for ln in ids_path.read_text(encoding="utf-8").splitlines() if ln.strip())
    rec["confirmed_ids"] = confirmed
    rec["missing_confirmed"] = None
    if confirmed and confirmed <= 5000:
        mysql("TRUNCATE TABLE p0v_http_ok")
        values = []
        for ln in ids_path.read_text(encoding="utf-8").splitlines():
            if ln.strip().isdigit():
                values.append("(" + ln.strip() + ")")
        for i in range(0, len(values), 500):
            mysql("INSERT IGNORE INTO p0v_http_ok(id) VALUES " + ",".join(values[i:i + 500]))
        missing = mysql(
            "SELECT COUNT(*) FROM p0v_http_ok h LEFT JOIN tb_voucher_order o ON o.id=h.id WHERE o.id IS NULL"
        )
        extra = mysql(
            "SELECT COUNT(*) FROM tb_voucher_order o LEFT JOIN p0v_http_ok h ON h.id=o.id WHERE h.id IS NULL"
        )
        rec["missing_confirmed"] = int(missing)
        rec["extra_orders"] = int(extra)
    rec["db_stock_conserved"] = rec["db_stock"] + rec["orders"] == STOCK
    rec["redis_stock_conserved"] = rec["redis_stock"] + rec["redis_users"] == STOCK
    return rec


def main():
    if (EVIDENCE / "diag-result.json").exists() or (RUN / "SCENE_HOLD").exists():
        print(json.dumps({"verdict": "REFUSED", "reason": "diagnosis already recorded"}, ensure_ascii=False))
        raise SystemExit(3)
    old_mtime = OLD_HOLD.stat().st_mtime
    expected_jar = sha256_file(JAR)
    hashes = {
        "commit": COMMIT,
        "baseline": BASELINE,
        "jar_sha256": expected_jar,
        "diag_once_sha256": sha256_file(RUN / "diag_once.py"),
        "diag_client_sha256": sha256_file(RUN / "diag_client.py"),
        "init_sha256": sha256_file(RUN / "init.sql"),
        "rabbitmq_conf_sha256": sha256_file(RUN / "rabbitmq.conf"),
        "compose_sha256": sha256_file(RUN / "compose.yml"),
    }
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    (EVIDENCE / "hashes.json").write_text(json.dumps(hashes, indent=2), encoding="utf-8")
    problems, old_ids = preflight(old_mtime, expected_jar)
    if problems:
        write_result({"verdict": "REFUSED", "problems": problems, "hashes": hashes, "orders_sent": 0})
        print(json.dumps({"verdict": "REFUSED", "problems": problems}, ensure_ascii=False))
        raise SystemExit(3)
    started = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    seed()
    capture, summary = watch_and_inject()
    drain_info = drain()
    rec = reconcile()
    ended = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    fin_after = inspect("finservice-mysql84")
    old_same = all(inspect(name) and inspect(name)["Id"] == cid for name, cid in old_ids.items())
    hold_same = OLD_HOLD.stat().st_mtime == old_mtime
    result = {
        "verdict": "CAPTURED" if capture else "NO_CAPTURE",
        "started_at": started,
        "ended_at": ended,
        "hashes": hashes,
        "request_cap": REQUEST_CAP,
        "concurrency": 16,
        "stock": STOCK,
        "bucket0_initial": 0,
        "rate_limit_enabled": False,
        "client": summary,
        "capture": capture,
        "drain": drain_info,
        "reconcile": rec,
        "fin_unchanged": bool(fin_after and fin_after["Id"] == FIN_ID and fin_after["State"]["Status"] == "running"),
        "old_containers_unchanged": old_same,
        "old_scene_hold_unchanged": hold_same,
    }
    mismatch = (
        rec["missing_confirmed"] not in (0, None)
        or rec.get("extra_orders", 0) not in (0, None)
        or rec["negative_buckets"] != 0
        or rec["duplicate_pairs"] != 0
        or not rec["db_stock_conserved"]
        or not rec["redis_stock_conserved"]
        or rec["redis_users"] != rec["orders"]
    )
    if not drain_info["drained"] or mismatch or not hold_same or not result["fin_unchanged"]:
        result["verdict"] = "HOLD"
        hold("drain timeout or reconcile difference" if drain_info["drained"] or mismatch else "protected boundary changed", result)
    write_result(result)
    print(json.dumps({k: v for k, v in result.items() if k != "hashes"}, ensure_ascii=False))
    if result["verdict"] == "NO_CAPTURE":
        raise SystemExit(4)


if __name__ == "__main__":
    main()
