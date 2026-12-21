import subprocess

cmd = [
    "docker", "exec", "ve-p0vs2re-mysql", "sh", "-c",
    "mysql -uroot -p\"$MYSQL_ROOT_PASSWORD\" -N voucher_p0vs2re -e "
    "\"SELECT run_id FROM p0v_sentinel WHERE id=1; "
    "SELECT COUNT(*) FROM tb_local_message WHERE status=0; "
    "SELECT COUNT(*) FROM tb_local_message; "
    "SELECT COUNT(*) FROM tb_voucher_order; "
    "SELECT COUNT(*) FROM tb_mq_consume_log;\"",
]
proc = subprocess.run(cmd, capture_output=True)
text = (proc.stdout + proc.stderr).decode("utf-8", "replace")
print("rc", proc.returncode)
print("\n".join(ln for ln in text.splitlines() if "password" not in ln.lower() and not ln.startswith("mysql:")))
