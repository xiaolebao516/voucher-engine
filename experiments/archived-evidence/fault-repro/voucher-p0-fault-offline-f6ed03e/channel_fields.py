import base64
import json
import re
import subprocess
from pathlib import Path

compose = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault-20261212\compose.yml").read_text(encoding="utf-8")
rabbit_pw = re.search(r"^\s*RABBITMQ_DEFAULT_PASS: ([0-9a-f]+)$", compose, re.M).group(1)
token = base64.b64encode(f"p0vfault:{rabbit_pw}".encode()).decode()
raw = subprocess.check_output([
    "docker", "exec", "ve-p0vfault-mq", "wget", "-q", "-O-", "-T", "10",
    "--header", "Authorization: Basic " + token,
    "http://127.0.0.1:15672/api/channels",
])
channels = json.loads(raw)
print("keys", sorted(channels[0]))
for ch in channels:
    print({
        "confirm": ch.get("confirm"),
        "transactional": ch.get("transactional"),
        "prefetch": ch.get("prefetch_count"),
        "consumers": ch.get("consumer_count"),
        "unacked": ch.get("messages_unacknowledged"),
        "state": ch.get("state"),
    })
