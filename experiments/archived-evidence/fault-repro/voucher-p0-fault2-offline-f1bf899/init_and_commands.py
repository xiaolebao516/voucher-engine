import hashlib
import re
from pathlib import Path

init = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault-20261212\init.sql")
raw = init.read_bytes()
print("init_sha", hashlib.sha256(raw).hexdigest(), "cr", raw.count(b"\r"))
text = raw.decode("utf-8")
for line in text.splitlines():
    if line.startswith(("CREATE TABLE", "INSERT INTO", "--")):
        print(line[:160])

compose = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault-20261212\compose.yml").read_text(encoding="utf-8")
for line in compose.splitlines():
    if any(s in line for s in ("command", "innodb", "sync-binlog", "character-set", "collation", "redis-server", "image:", "MYSQL_DATABASE", "RABBITMQ_DEFAULT_VHOST")):
        if "PASS" in line or "PASSWORD" in line:
            continue
        print("CFG", line.strip())
