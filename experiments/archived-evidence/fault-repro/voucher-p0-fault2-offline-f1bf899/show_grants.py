"""Sanitized SHOW GRANTS for the only non-system account on the preserved fault stack."""
import subprocess

proc = subprocess.run(
    ["docker", "exec", "ve-p0vfault-mysql", "sh", "-c",
     "mysql -uroot -p\"$MYSQL_ROOT_PASSWORD\" -N -e \"SHOW GRANTS FOR 'root'@'%'; SHOW GRANTS FOR 'root'@'localhost'\""],
    text=True, capture_output=True,
)
print("exit", proc.returncode)
for line in proc.stdout.splitlines():
    if "password" in line.lower() or "identified" in line.lower():
        print("GRANT_LINE_WITHHELD")
        continue
    print(line)
err = proc.stderr
if err and "password" not in err.lower():
    print("ERR", err[:200])
