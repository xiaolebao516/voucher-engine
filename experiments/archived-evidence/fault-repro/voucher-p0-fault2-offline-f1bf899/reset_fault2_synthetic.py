"""Reset only the fault2 synthetic rows after the archived S5 HOLD hash still matches."""
import hashlib
import os
import subprocess
import sys
from pathlib import Path

RUN = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault2-20261212")
ROOT = Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899")
ARCHIVE_HOLD = Path(r"D:\wyl\voucher-p0-fault2-s5-archive-20261212\files\SCENE_HOLD")
EXPECTED_HOLD = "d948b1333408f13e3147dccf5802aa3a8ae38c2af1c737b240cb20224126a41b"


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def sql_scalar(statement: str) -> str:
    proc = subprocess.run(
        [
            "docker", "exec", "ve-p0vfault2-mysql", "sh", "-c",
            'mysql --user=root --password="$MYSQL_ROOT_PASSWORD" --batch --skip-column-names --execute="'
            + statement + '"',
        ],
        capture_output=True,
    )
    text = proc.stdout.decode()
    if proc.returncode != 0 or "password" in text.lower():
        raise SystemExit("sql read failed")
    return text.strip().splitlines()[-1]


def main() -> None:
    live = RUN / "SCENE_HOLD"
    live_hash = sha256_file(live)
    archive_hash = sha256_file(ARCHIVE_HOLD)
    if live_hash != EXPECTED_HOLD or archive_hash != EXPECTED_HOLD:
        raise SystemExit("HOLD hash drifted; reset refused")
    reread = Path(r"D:\wyl\voucher-p0-fault2-s5-archive-20261212\REREAD_OK").read_text(encoding="utf-8").strip()
    if reread != "ok":
        raise SystemExit("archive reread is not ok")
    for line in (ROOT / "fault2.secrets.env").read_text(encoding="utf-8").splitlines():
        if not line or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ[key] = value
    os.environ["P0V_MYSQL_USER"] = "root"
    live.unlink()
    if live.exists():
        raise SystemExit("HOLD still present")
    sys.path.insert(0, str(RUN))
    import p0v_harness as harness
    harness.reset_state(1_000_000, [62500] * 16)
    orders = sql_scalar("SELECT COUNT(*) FROM voucher_p0vfault2.tb_voucher_order")
    stock = sql_scalar("SELECT COALESCE(SUM(stock),-1) FROM voucher_p0vfault2.tb_voucher_stock_bucket WHERE voucher_id=1")
    outbox = sql_scalar("SELECT COUNT(*) FROM voucher_p0vfault2.tb_local_message")
    redis_stock = subprocess.run(
        ["docker", "exec", "ve-p0vfault2-redis", "redis-cli", "GET", "seckill:stock:1"],
        capture_output=True, text=True, check=True,
    ).stdout.strip()
    redis_users = subprocess.run(
        ["docker", "exec", "ve-p0vfault2-redis", "redis-cli", "SCARD", "seckill:order:1"],
        capture_output=True, text=True, check=True,
    ).stdout.strip()
    print("RESET_OK")
    print("orders", orders)
    print("stock", stock)
    print("outbox", outbox)
    print("redis_stock", redis_stock)
    print("redis_users", redis_users)
    print("hold", (RUN / "SCENE_HOLD").exists())
    print("batch_hold", (RUN / "batches" / "20261212T073847Z-s5-restart-163504" / "SCENE_HOLD.json").exists())


if __name__ == "__main__":
    try:
        main()
    except SystemExit:
        raise
    except Exception as exc:
        print("RESET_FAILED", type(exc).__name__)
        raise SystemExit(1) from None
