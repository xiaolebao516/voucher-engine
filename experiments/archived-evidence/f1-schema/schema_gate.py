"""One-time disposable MySQL 8.0 schema compatibility gate. No existing stack is attached."""
import json
import secrets
import subprocess
import time
from pathlib import Path

ROOT = Path(r"D:\wyl\voucher-p0-f1-normal-f704a90")
OLD_INIT = Path(r"D:\wyl\voucher-f1-old-a3f5c490\src\main\resources\init.sql")
NEW_INIT = Path(r"D:\wyl\voucher-f1-candidate-72ad48c\src\main\resources\init.sql")
MIGRATION = Path(r"D:\wyl\voucher-f1-candidate-72ad48c\spec\migrations\003_f1_order_claim_token.sql")
ENV_FILE = ROOT / "schema.secrets.env"
NAME = "ve-f1normal-schema-mysql"
NET = "ve-f1normal-schema-net"
IMAGE = "mysql:8.0"
EXPECTED_IMAGE = "sha256:7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b"


def run(args, input_bytes=None, check=True):
    proc = subprocess.run(args, input=input_bytes, capture_output=True)
    if check and proc.returncode != 0:
        raise SystemExit(f"command failed rc={proc.returncode}")
    return proc


def mysql(statement: str, database: str | None = None) -> str:
    cmd = [
        "docker", "exec", "-i", NAME, "sh", "-c",
        'mysql --user=root --password="$MYSQL_ROOT_PASSWORD" --batch --raw --skip-column-names'
        + (f" --database={database}" if database else "")
        + " --execute=\"$(cat)\"",
    ]
    proc = run(cmd, input_bytes=statement.encode())
    text = proc.stdout.decode("utf-8", "replace")
    if "password" in text.lower():
        raise SystemExit("mysql stdout contained a secret marker")
    return text


def load_init(database: str, source: Path) -> None:
    mysql(f"CREATE DATABASE {database}")
    text = source.read_text(encoding="utf-8")
    if not text.startswith("USE voucher_engine;"):
        raise SystemExit("unexpected init header")
    sql = "USE " + database + ";" + text[len("USE voucher_engine;"):]
    run([
        "docker", "exec", "-i", NAME, "sh", "-c",
        'mysql --user=root --password="$MYSQL_ROOT_PASSWORD"',
    ], input_bytes=sql.encode())


def indexes(database: str) -> list:
    text = mysql(
        "SELECT INDEX_NAME, NON_UNIQUE, SEQ_IN_INDEX, COLUMN_NAME "
        "FROM information_schema.STATISTICS "
        f"WHERE TABLE_SCHEMA='{database}' AND TABLE_NAME='tb_voucher_order' "
        "ORDER BY INDEX_NAME, SEQ_IN_INDEX"
    )
    rows = []
    for line in text.splitlines():
        if not line.strip():
            continue
        name, non_unique, seq, column = line.split("\t")
        rows.append([name, int(non_unique), int(seq), column])
    return rows


def rows(database: str) -> list:
    text = mysql(
        "SELECT id, user_id, voucher_id, stock_bucket_id, status, "
        "IFNULL(claim_token, 'NULL') FROM tb_voucher_order ORDER BY id",
        database,
    )
    return [line.split("\t") for line in text.splitlines() if line.strip()]


def main() -> None:
    if run(["docker", "inspect", NAME], check=False).returncode == 0:
        raise SystemExit("schema container already exists")
    password = secrets.token_hex(24)
    ENV_FILE.write_text(f"MYSQL_ROOT_PASSWORD={password}\nMYSQL_DATABASE=voucher_f1_unused\nTZ=Asia/Shanghai\n", encoding="utf-8")
    run(["docker", "network", "create", "--internal", NET], check=False)
    run([
        "docker", "run", "-d", "--name", NAME, "--network", NET, "--network-alias", "mysql",
        "--env-file", str(ENV_FILE), IMAGE,
        "--transaction-isolation=REPEATABLE-READ",
        "--innodb-flush-log-at-trx-commit=1",
        "--sync-binlog=1",
        "--innodb-buffer-pool-size=268435456",
        "--default-time-zone=+08:00",
        "--performance-schema=ON",
        "--performance-schema-instrument=transaction=ON",
        "--performance-schema-consumer-events-transactions-current=ON",
    ])
    ready = False
    for _ in range(90):
        probe = run(["docker", "exec", NAME, "sh", "-c", 'mysqladmin ping -h 127.0.0.1 -uroot -p"$MYSQL_ROOT_PASSWORD"'], check=False)
        if probe.returncode == 0:
            ready = True
            break
        time.sleep(2)
    if not ready:
        raise SystemExit("schema mysql did not become ready")
    inspect = json.loads(run(["docker", "inspect", NAME]).stdout)[0]
    ports = inspect["HostConfig"].get("PortBindings") or {}
    published = {key: value for key, value in (inspect["NetworkSettings"].get("Ports") or {}).items() if value}
    net = json.loads(run(["docker", "network", "inspect", NET]).stdout)[0]
    version = mysql("SELECT VERSION()").strip()
    load_init("voucher_f1_old", OLD_INIT)
    load_init("voucher_f1_new", NEW_INIT)
    load_init("voucher_f1_upgrade", OLD_INIT)
    mysql(
        "INSERT INTO tb_voucher_order (id, user_id, voucher_id, stock_bucket_id, status, create_time) VALUES "
        "(910001,810001,1,0,0,'2026-01-01 08:00:00'),"
        "(910002,810002,1,3,0,'2026-01-01 08:00:01'),"
        "(910003,810003,1,15,0,'2026-01-01 08:00:02')",
        "voucher_f1_upgrade",
    )
    before_rows = mysql(
        "SELECT id, user_id, voucher_id, stock_bucket_id, status FROM tb_voucher_order ORDER BY id",
        "voucher_f1_upgrade",
    ).splitlines()
    before_indexes = indexes("voucher_f1_upgrade")
    alter = run([
        "docker", "exec", "-i", NAME, "sh", "-c",
        'mysql --user=root --password="$MYSQL_ROOT_PASSWORD" --database=voucher_f1_upgrade',
    ], input_bytes=MIGRATION.read_bytes(), check=False)
    if alter.returncode != 0:
        raise SystemExit(f"migration failed rc={alter.returncode}")
    after_rows = rows("voucher_f1_upgrade")
    after_indexes = indexes("voucher_f1_upgrade")
    column = mysql(
        "SELECT COLUMN_TYPE, IS_NULLABLE, IFNULL(COLUMN_DEFAULT,'NULL'), EXTRA "
        "FROM information_schema.COLUMNS "
        "WHERE TABLE_SCHEMA='voucher_f1_upgrade' AND TABLE_NAME='tb_voucher_order' AND COLUMN_NAME='claim_token'"
    ).strip()
    old_has = mysql(
        "SELECT COUNT(*) FROM information_schema.COLUMNS "
        "WHERE TABLE_SCHEMA='voucher_f1_old' AND TABLE_NAME='tb_voucher_order' AND COLUMN_NAME='claim_token'"
    ).strip()
    new_column = mysql(
        "SELECT COLUMN_TYPE, IS_NULLABLE, IFNULL(COLUMN_DEFAULT,'NULL') "
        "FROM information_schema.COLUMNS "
        "WHERE TABLE_SCHEMA='voucher_f1_new' AND TABLE_NAME='tb_voucher_order' AND COLUMN_NAME='claim_token'"
    ).strip()
    mysql(
        "INSERT IGNORE INTO tb_voucher_order (id, user_id, voucher_id, stock_bucket_id, status, create_time) "
        "VALUES (910004,810004,1,1,0,'2026-01-01 09:00:00')",
        "voucher_f1_upgrade",
    )
    fast_claim = mysql(
        "SELECT IFNULL(claim_token,'NULL') FROM tb_voucher_order WHERE id=910004",
        "voucher_f1_upgrade",
    ).strip()
    evidence = {
        "mysql_version": version,
        "image_id": inspect.get("Image"),
        "image_match": inspect.get("Image") == EXPECTED_IMAGE,
        "published_ports": published,
        "port_bindings": ports,
        "network_internal": net.get("Internal"),
        "network_name": NET,
        "old_claim_column_count": int(old_has),
        "new_init_claim_column": new_column,
        "upgrade_claim_column": column,
        "historical_rows_before": before_rows,
        "historical_rows_after": [row[:5] for row in after_rows if row[0] in {"910001", "910002", "910003"}],
        "historical_claim_tokens": [row[5] for row in after_rows if row[0] in {"910001", "910002", "910003"}],
        "indexes_unchanged": before_indexes == after_indexes,
        "fast_path_insert_claim_token": fast_claim,
        "migration_returncode": alter.returncode,
    }
    (ROOT / "schema-evidence.json").write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
    ok = (
        version.startswith("8.0.46")
        and evidence["image_match"]
        and published == {}
        and ports == {}
        and net.get("Internal") is True
        and old_has == "0"
        and column.startswith("bigint\tYES\tNULL")
        and new_column.startswith("bigint\tYES\tNULL")
        and before_rows == ["\t".join(row[:5]) for row in after_rows if row[0] in {"910001", "910002", "910003"}]
        and evidence["historical_claim_tokens"] == ["NULL", "NULL", "NULL"]
        and before_indexes == after_indexes
        and fast_claim == "NULL"
    )
    print("SCHEMA_GATE", "OK" if ok else "NOT_OK")
    print("version", version)
    print("image_match", evidence["image_match"])
    print("internal", net.get("Internal"))
    print("published", published == {})
    print("old_claim", old_has)
    print("upgrade_column", column)
    print("new_column", new_column)
    print("indexes_unchanged", before_indexes == after_indexes)
    print("fast_claim", fast_claim)


if __name__ == "__main__":
    main()
