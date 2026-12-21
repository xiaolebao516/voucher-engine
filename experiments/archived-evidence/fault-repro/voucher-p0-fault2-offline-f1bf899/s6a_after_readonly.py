import subprocess
proc = subprocess.run(
    [
        "docker", "exec", "ve-p0vfault2-mysql", "sh", "-c",
        'mysql --user=root --password="$MYSQL_ROOT_PASSWORD" --batch --skip-column-names --execute='
        '"SELECT \'orders\', COUNT(*) FROM voucher_p0vfault2.tb_voucher_order '
        'UNION ALL SELECT \'stock\', COALESCE(SUM(stock),-1) FROM voucher_p0vfault2.tb_voucher_stock_bucket WHERE voucher_id=1 '
        'UNION ALL SELECT \'outbox\', COUNT(*) FROM voucher_p0vfault2.tb_local_message"',
    ],
    capture_output=True,
)
text = proc.stdout.decode()
if "password" in text.lower():
    raise SystemExit("secret marker")
print(text)
print("sql", proc.returncode)
ps = subprocess.run(["docker", "ps", "-a", "--filter", "name=ve-p0vfault2-app", "--format", "{{.Names}} {{.Status}}"], capture_output=True, text=True)
print("app", ps.stdout.strip() or "absent")
redis = subprocess.run(
    ["docker", "exec", "ve-p0vfault2-redis", "redis-cli", "CONFIG", "GET", "appendonly"],
    capture_output=True, text=True,
)
print(redis.stdout.strip())
