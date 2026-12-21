"""Read-only: ports, load, existing MySQL accounts, fault1 queue, name collisions."""
import json
import socket
import subprocess

def run(args):
    return subprocess.run(args, text=True, capture_output=True)

print("PORTS")
for port in (18131, 25743, 13437, 16439, 15733, 25733, 18121, 33306):
    sock = socket.socket()
    sock.settimeout(0.4)
    try:
        rc = sock.connect_ex(("127.0.0.1", port))
    except OSError as exc:
        rc = str(exc)
    finally:
        sock.close()
    print(port, rc)

print("NAMES")
ps = run(["docker", "ps", "-a", "--format", "{{.Names}}\t{{.Status}}"])
for line in ps.stdout.splitlines():
    if any(token in line for token in ("fault2", "ve-p0vfault2", "finservice-mysql84", "ve-p0vfault-", "ve-p0vs2re-", "ve-p0v2-", "ve-p0vdiag-", "ve-s2fix-")):
        print(line)

print("STATS")
stats = run(["docker", "stats", "--no-stream", "--format", "{{.Name}}\t{{.CPUPerc}}\t{{.MemPerc}}"])
hot = []
for line in stats.stdout.splitlines():
    parts = line.split("\t")
    if len(parts) < 2:
        continue
    name, cpu = parts[0], parts[1].replace("%", "")
    try:
        value = float(cpu)
    except ValueError:
        continue
    if value >= 15 or any(token in name for token in ("fin", "fault", "p0v", "comfy")):
        hot.append((value, name, parts[1]))
for value, name, raw in sorted(hot, reverse=True):
    print(f"{raw}\t{name}")

print("FAULT1_QUEUE")
q = run(["docker", "exec", "ve-p0vfault-mq", "sh", "-c",
         "wget -q -O- --header \"Authorization: Basic $(printf '%s' \"$RABBITMQ_DEFAULT_USER:$RABBITMQ_DEFAULT_PASS\" | base64 -w 0)\" "
         "http://127.0.0.1:15672/api/queues/p0vfault/order.create.queue"])
if q.returncode == 0 and "password" not in q.stdout.lower():
    obj = json.loads(q.stdout)
    stats_obj = obj.get("message_stats") or {}
    print(json.dumps({
        "ready": obj.get("messages_ready"),
        "messages": obj.get("messages"),
        "consumers": obj.get("consumers"),
        "publish": stats_obj.get("publish"),
    }))
else:
    print("FAULT1_QUEUE_UNREAD", q.returncode)

print("MYSQL_USERS")
for container in ("ve-p0vfault-mysql", "ve-p0vs2re-mysql", "ve-s2fix-mysql", "ve-p0v2-mysql", "ve-p0vdiag-mysql"):
    proc = run(["docker", "exec", container, "sh", "-c",
                "mysql -uroot -p\"$MYSQL_ROOT_PASSWORD\" -N -e \"SELECT user, host FROM mysql.user ORDER BY user, host\""])
    print("CONTAINER", container, proc.returncode)
    lines = []
    for line in proc.stdout.splitlines():
        if "password" in line.lower():
            continue
        lines.append(line)
    print("\n".join(lines))
