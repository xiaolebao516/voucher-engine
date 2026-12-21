"""Read-only aftermath of the stopped S4a. Prints counts and names only."""
import json
import subprocess

names = [
    "ve-p0vfault-mysql", "ve-p0vfault-redis", "ve-p0vfault-mq", "ve-p0vfault-probe", "ve-p0vfault-app",
    "ve-p0vs2re-mysql", "ve-p0v2-mysql", "ve-p0vdiag-mysql", "ve-s2fix-mysql", "finservice-mysql84",
]
ids = subprocess.check_output(
    ["docker", "ps", "-a", "--filter", "name=ve-p0vfault-", "--format", "{{.Names}}\t{{.Status}}\t{{.ID}}"],
    text=True,
)
ids += subprocess.check_output(
    ["docker", "ps", "-a", "--filter", "name=finservice-mysql84", "--format", "{{.Names}}\t{{.Status}}\t{{.ID}}"],
    text=True,
)
print("FAULT_PS")
for line in ids.splitlines():
    if "password" in line.lower():
        continue
    print(line)

# Read the queue through the broker's own env. The header is built inside the container.
proc = subprocess.run(
    ["docker", "exec", "ve-p0vfault-mq", "sh", "-c",
     "wget -q -O- --header \"Authorization: Basic $(printf '%s' \"$RABBITMQ_DEFAULT_USER:$RABBITMQ_DEFAULT_PASS\" | base64 -w 0)\" "
     "http://127.0.0.1:15672/api/queues/p0vfault/order.create.queue"],
    text=True, capture_output=True,
)
print("QUEUE", proc.returncode)
raw = proc.stdout.strip()
if "password" in raw.lower() or "authorization" in raw.lower():
    print("QUEUE_OUTPUT_WITHHELD")
elif proc.returncode == 0 and raw:
    q = json.loads(raw)
    stats = q.get("message_stats") or {}
    print(json.dumps({
        "ready": q.get("messages_ready"),
        "unacked": q.get("messages_unacknowledged"),
        "messages": q.get("messages"),
        "consumers": q.get("consumers"),
        "durable": q.get("durable"),
        "arguments": q.get("arguments"),
        "stat_keys": sorted(stats),
        "publish": stats.get("publish"),
        "deliver_get": stats.get("deliver_get"),
        "ack": stats.get("ack"),
    }, sort_keys=True))
err = proc.stderr.strip()
if err and "password" not in err.lower():
    print("QUEUE_ERR", err[:300])

sql = subprocess.run(
    ["docker", "exec", "ve-p0vfault-mysql", "sh", "-c",
     "mysql -uroot -p\"$MYSQL_ROOT_PASSWORD\" -N voucher_p0vfault -e "
     "\"SELECT COUNT(*) FROM tb_voucher_order; SELECT COUNT(*) FROM tb_local_message; "
     "SELECT run_id FROM p0v_sentinel; SELECT @@innodb_flush_log_at_trx_commit, @@sync_binlog;\""],
    text=True, capture_output=True,
)
print("SQL", sql.returncode)
text = sql.stdout
if "password" in text.lower():
    print("SQL_OUTPUT_WITHHELD")
else:
    print(text.strip())
err_sql = sql.stderr.strip()
if err_sql and "password" not in err_sql.lower():
    print("SQL_ERR", err_sql[:200])
