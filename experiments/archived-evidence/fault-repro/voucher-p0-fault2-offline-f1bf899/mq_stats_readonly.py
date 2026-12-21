import json
import subprocess

script = r'''
auth=$(printf "%s:%s" "$RABBITMQ_DEFAULT_USER" "$RABBITMQ_DEFAULT_PASS" | base64 | tr -d "\n")
wget -qO- --header "Authorization: Basic ${auth}" http://127.0.0.1:15672/api/queues/p0vfault2
'''
proc = subprocess.run(["docker", "exec", "ve-p0vfault2-mq", "sh", "-c", script], capture_output=True)
print("return", proc.returncode, "bytes", len(proc.stdout))
if b"password" in proc.stdout.lower():
    raise SystemExit("stdout contained a secret marker")
if proc.returncode != 0:
    err = proc.stderr.decode("utf-8", "replace")
    print("stderr_lines", len(err.splitlines()))
    raise SystemExit(1)
rows = []
for item in json.loads(proc.stdout):
    stats = item.get("message_stats") or {}
    rows.append({
        "name": item.get("name"),
        "durable": item.get("durable"),
        "messages": item.get("messages"),
        "ready": item.get("messages_ready"),
        "unacked": item.get("messages_unacknowledged"),
        "consumers": item.get("consumers"),
        "publish": stats.get("publish"),
        "deliver_get": stats.get("deliver_get"),
        "ack": stats.get("ack"),
        "redeliver": stats.get("redeliver"),
    })
print(json.dumps(rows, ensure_ascii=False))
