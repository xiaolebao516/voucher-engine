"""Create the new fault stack files and start only its infra. No orders."""
import hashlib
import secrets
import shutil
from pathlib import Path

src_scripts = Path(r"D:\wyl\voucher-p0-fault-offline-f6ed03e\patched")
src_init = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-s2re-20261212\init.sql")
src_jar = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-s2re-20261212\jars\p0-a3f5c490.jar")
root = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault-20261212")
root.mkdir(parents=True, exist_ok=False)
for name in ("p0v_harness.py", "p0v_fault_harness.py", "load_ids.py"):
    shutil.copyfile(src_scripts / name, root / name)
jar_dir = root / "jars"
jar_dir.mkdir()
shutil.copyfile(src_jar, jar_dir / "p0-a3f5c490.jar")
text = src_init.read_text(encoding="utf-8")
text = (
    text.replace("ve-p0v-s2re-20261212", "ve-p0v-fault-20261212")
    .replace("voucher_p0vs2re", "voucher_p0vfault")
    .replace("p0vs2re-isolated-fake", "p0vfault-isolated-fake")
)
if "voucher_engine" in text or "ve-p0v2" in text or "ve-p0vs2re" in text:
    raise SystemExit("init.sql still names another stack")
(root / "init.sql").write_text(text, encoding="utf-8", newline="\n")
(root / "rabbitmq.conf").write_text("loopback_users = none\n", encoding="utf-8", newline="\n")
mysql_pw = secrets.token_hex(16)
rabbit_pw = secrets.token_hex(16)
lines = [
    "name: ve-p0v-fault-20261212",
    "services:",
    "  mysql:",
    "    image: mysql:8.0",
    "    container_name: ve-p0vfault-mysql",
    "    labels:",
    "      p0v.run: ve-p0v-fault-20261212",
    "    ports:",
    '      - "127.0.0.1:13437:3306"',
    "    environment:",
    f"      MYSQL_ROOT_PASSWORD: {mysql_pw}",
    "      MYSQL_DATABASE: voucher_p0vfault",
    "    command:",
    "      - --character-set-server=utf8mb4",
    "      - --collation-server=utf8mb4_unicode_ci",
    "      - --innodb-buffer-pool-size=256M",
    "      - --innodb-flush-log-at-trx-commit=1",
    "      - --sync-binlog=1",
    "    volumes:",
    "      - ve-p0vfault-mysql-data:/var/lib/mysql",
    "      - ./init.sql:/docker-entrypoint-initdb.d/01-init.sql:ro",
    "    networks:",
    "      fault:",
    "        aliases: [mysql]",
    "    healthcheck:",
    '      test: ["CMD-SHELL", "mysqladmin ping -h 127.0.0.1 -uroot -p$$MYSQL_ROOT_PASSWORD --silent"]',
    "      interval: 5s",
    "      timeout: 5s",
    "      retries: 30",
    "  redis:",
    "    image: redis:7-alpine",
    "    container_name: ve-p0vfault-redis",
    "    labels:",
    "      p0v.run: ve-p0v-fault-20261212",
    "    ports:",
    '      - "127.0.0.1:16439:6379"',
    "    command: redis-server --appendonly yes --maxmemory 256mb --maxmemory-policy noeviction",
    "    volumes:",
    "      - ve-p0vfault-redis-data:/data",
    "    networks:",
    "      fault:",
    "        aliases: [redis]",
    "  rabbitmq:",
    "    image: rabbitmq:3.13-management-alpine",
    "    container_name: ve-p0vfault-mq",
    "    labels:",
    "      p0v.run: ve-p0v-fault-20261212",
    "    ports:",
    '      - "127.0.0.1:15733:5672"',
    '      - "127.0.0.1:25733:15672"',
    "    environment:",
    "      RABBITMQ_DEFAULT_USER: p0vfault",
    f"      RABBITMQ_DEFAULT_PASS: {rabbit_pw}",
    "      RABBITMQ_DEFAULT_VHOST: p0vfault",
    "    volumes:",
    "      - ve-p0vfault-mq-data:/var/lib/rabbitmq",
    "      - ./rabbitmq.conf:/etc/rabbitmq/rabbitmq.conf:ro",
    "    networks:",
    "      fault:",
    "        aliases: [rabbitmq]",
    "  probe:",
    "    image: python:3.12-slim",
    "    container_name: ve-p0vfault-probe",
    "    labels:",
    "      p0v.run: ve-p0v-fault-20261212",
    "    volumes:",
    "      - .:/work",
    "    networks: [fault]",
    '    command: ["sleep", "infinity"]',
    "networks:",
    "  fault:",
    "    name: ve-p0vfault-net",
    "volumes:",
    "  ve-p0vfault-mysql-data:",
    "    name: ve-p0v-fault-20261212-mysql",
    "  ve-p0vfault-redis-data:",
    "    name: ve-p0v-fault-20261212-redis",
    "  ve-p0vfault-mq-data:",
    "    name: ve-p0v-fault-20261212-mq",
    "",
]
(root / "compose.yml").write_text("\n".join(lines), encoding="utf-8", newline="\n")
jar_sha = hashlib.sha256((jar_dir / "p0-a3f5c490.jar").read_bytes()).hexdigest()
print("ready", jar_sha == "6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8")
print("compose_sha", hashlib.sha256((root / "compose.yml").read_bytes()).hexdigest())
print("harness_sha", hashlib.sha256((root / "p0v_harness.py").read_bytes()).hexdigest())
print("fault_sha", hashlib.sha256((root / "p0v_fault_harness.py").read_bytes()).hexdigest())
print("load_sha", hashlib.sha256((root / "load_ids.py").read_bytes()).hexdigest())
