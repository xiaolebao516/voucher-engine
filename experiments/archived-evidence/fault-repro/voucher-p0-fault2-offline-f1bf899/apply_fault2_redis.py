"""Install the reviewed three-patch fault harness and the a6ff5c6 Redis command on fault2 only."""
import hashlib
import json
import shutil
import subprocess
import time
from pathlib import Path

RUN = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-fault2-20261212")
ROOT = Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899")
LAYER3 = ROOT / "layer3-binding-seed-s5b" / "p0v_fault_harness.py"
IDENTITY = ROOT / "fault2-identity.json"
ARCHIVE = Path(r"D:\wyl\voucher-p0-fault2-s5-archive-20261212")
COMMAND = "    command: redis-server --appendonly yes --maxmemory 256mb --maxmemory-policy noeviction\n"
FAULT_SHA = "a4306e367589068f9147698d659a26595e0f0bb507322144ca334b3e94c57d8c"
HARNESS_SHA = "d4601d2b6f2a28cbc73afbe45abd54d5e0efa5c0c4210984b910197a493071ac"


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def inspect(name: str) -> dict:
    proc = subprocess.run(["docker", "inspect", name], capture_output=True, check=True)
    return json.loads(proc.stdout)[0]


def redis_config() -> dict:
    out = {}
    for key in ("appendonly", "maxmemory", "maxmemory-policy"):
        proc = subprocess.run(
            ["docker", "exec", "ve-p0vfault2-redis", "redis-cli", "CONFIG", "GET", key],
            capture_output=True, text=True, check=True,
        )
        lines = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
        out[key] = lines[-1] if lines else ""
    return out


def main() -> None:
    if sha256_file(LAYER3) != FAULT_SHA:
        raise SystemExit("three-patch fault harness hash mismatch")
    if sha256_file(RUN / "p0v_harness.py") != HARNESS_SHA:
        raise SystemExit("companion harness hash mismatch")
    before = {name: inspect(name)["Id"] for name in (
        "ve-p0vfault2-mysql", "ve-p0vfault2-redis", "ve-p0vfault2-mq", "ve-p0vfault2-probe", "ve-p0vfault2-app"
    )}
    console = RUN / "s0-console.txt"
    if console.exists():
        dest = ARCHIVE / "files" / "s0-console.txt"
        if not dest.exists():
            dest.write_bytes(console.read_bytes())
            dest.chmod(0o444)
    shutil.copyfile(LAYER3, RUN / "p0v_fault_harness.py")
    if sha256_file(RUN / "p0v_fault_harness.py") != FAULT_SHA:
        raise SystemExit("installed fault harness hash mismatch")
    compose = RUN / "compose.yml"
    text = compose.read_text(encoding="utf-8")
    needle = "      TZ: Asia/Shanghai\n    volumes:\n      - ve-p0v-fault2-20261212-redis:/data\n"
    replacement = "      TZ: Asia/Shanghai\n" + COMMAND + "    volumes:\n      - ve-p0v-fault2-20261212-redis:/data\n"
    if needle not in text:
        raise SystemExit("redis service block was not the reviewed template shape")
    if text.count(needle) != 1:
        raise SystemExit("redis block was not unique")
    compose.write_text(text.replace(needle, replacement, 1), encoding="utf-8")
    if "password=" in compose.read_text(encoding="utf-8").lower():
        raise SystemExit("compose gained a literal password")
    proc = subprocess.run(
        [
            "docker", "compose", "--env-file", str(ROOT / "fault2.secrets.env"),
            "up", "-d", "--no-deps", "--force-recreate", "redis",
        ],
        cwd=str(RUN),
        capture_output=True,
        text=True,
    )
    safe = [
        line for line in (proc.stdout + proc.stderr).splitlines()
        if "password" not in line.lower() and len(line) < 240
    ]
    print("COMPOSE_EXIT", proc.returncode)
    print("\n".join(safe[-12:]))
    if proc.returncode != 0:
        raise SystemExit("redis recreate failed")
    config = {}
    for _ in range(20):
        try:
            ping = subprocess.run(
                ["docker", "exec", "ve-p0vfault2-redis", "redis-cli", "PING"],
                capture_output=True, text=True, check=True,
            )
            if ping.stdout.strip() == "PONG":
                config = redis_config()
                break
        except subprocess.CalledProcessError:
            time.sleep(0.5)
    if config != {"appendonly": "yes", "maxmemory": "268435456", "maxmemory-policy": "noeviction"}:
        print("REDIS_CONFIG", json.dumps(config))
        raise SystemExit("redis effective config mismatch")
    after = {}
    for name in before:
        item = inspect(name)
        ports = item["HostConfig"].get("PortBindings") or {}
        published = {key: value for key, value in (item["NetworkSettings"].get("Ports") or {}).items() if value}
        volumes = sorted(mount["Name"] for mount in item.get("Mounts") or [] if mount.get("Type") == "volume")
        after[name] = {
            "id": item["Id"],
            "status": item["State"]["Status"],
            "image": item["Image"],
            "networks": sorted((item["NetworkSettings"].get("Networks") or {}).keys()),
            "port_bindings": ports,
            "published_ports": published,
            "volumes": volumes,
        }
    for name in ("ve-p0vfault2-mysql", "ve-p0vfault2-mq", "ve-p0vfault2-probe", "ve-p0vfault2-app"):
        if after[name]["id"] != before[name]:
            raise SystemExit(f"{name} id changed")
    if after["ve-p0vfault2-redis"]["id"] == before["ve-p0vfault2-redis"]:
        raise SystemExit("redis container was not recreated")
    if after["ve-p0vfault2-redis"]["published_ports"] or after["ve-p0vfault2-redis"]["port_bindings"]:
        raise SystemExit("redis gained a host port")
    if after["ve-p0vfault2-redis"]["volumes"] != ["ve-p0v-fault2-20261212-redis"]:
        raise SystemExit("redis volume changed")
    if after["ve-p0vfault2-redis"]["networks"] != ["ve-p0vfault2-net"]:
        raise SystemExit("redis network changed")
    identity = json.loads(IDENTITY.read_text(encoding="utf-8"))
    identity["containers"]["ve-p0vfault2-redis"]["id"] = after["ve-p0vfault2-redis"]["id"]
    identity["containers"]["ve-p0vfault2-redis"]["image_id"] = after["ve-p0vfault2-redis"]["image"]
    IDENTITY.write_text(json.dumps(identity, indent=2) + "\n", encoding="utf-8")
    print("REDIS_CONFIG", json.dumps(config))
    print("OLD_REDIS", before["ve-p0vfault2-redis"])
    print("NEW_REDIS", after["ve-p0vfault2-redis"]["id"])
    print("COMPOSE_SHA", sha256_file(compose))
    print("FAULT_SHA", sha256_file(RUN / "p0v_fault_harness.py"))
    print("HARNESS_SHA", sha256_file(RUN / "p0v_harness.py"))
    print("REDIS_IMAGE", after["ve-p0vfault2-redis"]["image"])
    print("APPLY_OK")


if __name__ == "__main__":
    main()
