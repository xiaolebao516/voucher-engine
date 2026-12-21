import re
import subprocess

proc = subprocess.run(
    ["docker", "exec", "ve-p0vfault-mysql", "sh", "-c",
     "mysql -uroot -p\"$MYSQL_ROOT_PASSWORD\" -N -e \"SHOW GRANTS FOR 'root'@'%'; SHOW GRANTS FOR 'root'@'localhost'\""],
    text=True, capture_output=True,
)
print("exit", proc.returncode)
for raw in proc.stdout.splitlines():
    line = raw.split(" IDENTIFIED ", 1)[0]
    line = re.sub(r"'[^']{8,}'", "'<redacted>'", line)
    print(line)
