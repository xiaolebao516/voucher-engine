import subprocess
proc = subprocess.run(
    [
        "docker", "exec", "ve-p0vfault2-mysql", "sh", "-c",
        'mysql --user=root --password="$MYSQL_ROOT_PASSWORD" --batch --skip-column-names --execute='
        '"SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA=\'voucher_p0vfault2\' ORDER BY TABLE_NAME"',
    ],
    capture_output=True,
)
text = proc.stdout.decode()
if "password" in text.lower():
    raise SystemExit("secret marker")
print(text)
print("return", proc.returncode)
