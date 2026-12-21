import subprocess

sql = (
    "SELECT stock_bucket_id, stock FROM voucher_p0vfault2.tb_voucher_stock_bucket "
    "WHERE voucher_id=1 ORDER BY bucket_id; "
    "SELECT BIT_XOR(id), SUM(id), BIT_XOR(user_id), SUM(user_id) "
    "FROM voucher_p0vfault2.tb_voucher_order WHERE voucher_id=1;"
)
# column name is bucket_id, not stock_bucket_id
sql = (
    "SELECT bucket_id, stock FROM voucher_p0vfault2.tb_voucher_stock_bucket "
    "WHERE voucher_id=1 ORDER BY bucket_id; "
    "SELECT BIT_XOR(id), SUM(id), BIT_XOR(user_id), SUM(user_id) "
    "FROM voucher_p0vfault2.tb_voucher_order WHERE voucher_id=1;"
)
proc = subprocess.run(
    [
        "docker", "exec", "ve-p0vfault2-mysql", "sh", "-c",
        'mysql --user=root --password="$MYSQL_ROOT_PASSWORD" --batch --skip-column-names --execute="' + sql + '"',
    ],
    capture_output=True,
)
text = proc.stdout.decode()
if "password" in text.lower():
    raise SystemExit("secret marker")
print("return", proc.returncode)
print(text)
