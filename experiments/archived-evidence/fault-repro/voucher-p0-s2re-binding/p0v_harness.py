#!/usr/bin/env python3
"""Isolated P0 verification harness for run ve-p0v-s2re-20261212 (S0-S2 review revision).

Review copy. Local credentials and the baseline checkout path come from the
environment. AUDIT.md and P0_REMAINING_ACCEPTANCE_PLAN.md list every difference
from the script that ran.

Key guardrails enforced in this revision:
- Strictly read-only preflight: binds existing isolated container IDs, images,
  ve-p0vs2re-net network, volumes/mounts, protected service, and local script/driver/JAR
  SHA-256 hashes BEFORE any action. Never calls `docker compose up` or `docker run`
  inside preflight.
- Never purges RabbitMQ queues to pass: pre-checks all 6 queues are empty; if
  non-empty, preserves the scene and halts with SCENE_HOLD.
- Every entrypoint enforces SCENE_HOLD check, full preflight, and durability checks.
  PASS exits 0; HOLD/FAIL/MISMATCH exits 2; REFUSED exits 3; INVALID exits 4.
- Every invocation writes to a fresh, non-overwriting batch directory under
  `batches/<batch_id>/{results,logs,ledgers}` and refuses to overwrite files.
- S4-S6 (fault-mixed, fault-kill, fault-refund) are explicitly disabled in this
  S0-S2 revision pending their separate revision and independent Chat re-review.
"""
from __future__ import annotations

import atexit
import base64
import datetime as dt
import hashlib
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
import traceback
from pathlib import Path

RUN = Path(__file__).resolve().parent
REPO = RUN.parents[1]
RUN_ID = "ve-p0v-s2re-20261212"
P0_SHA = "a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf"
BASE_SHA = "86dbf35e314dcd4e128261acd76de47263ad03f4"
HTTP = "http://127.0.0.1:18111"
MQ_API = "http://127.0.0.1:25723/api"
VHOST = "p0vs2re"
DB = "voucher_p0vs2re"
ISOLATED_NETWORK = "ve-p0vs2re-net"
ALLOWED = {
    "ve-p0vs2re-mysql": "mysql:8.0",
    "ve-p0vs2re-redis": "redis:7-alpine",
    "ve-p0vs2re-mq": "rabbitmq:3.13-management-alpine",
    "ve-p0vs2re-app": "eclipse-temurin:17-jre",
    "ve-p0vs2re-probe": "python:3.12-slim",
}
REQUIRED_INFRA = ("ve-p0vs2re-mysql", "ve-p0vs2re-redis", "ve-p0vs2re-mq", "ve-p0vs2re-probe")
PROTECTED_SHARED = ("ve-mysql", "ve-redis", "ve-mq")

EXIT_PASS = 0
EXIT_HOLD_OR_FAIL = 2
EXIT_REFUSED = 3
EXIT_INVALID = 4
EXIT_INFO_ONLY = 10

BOUND: dict[str, str] = {}
BOUND_META: dict[str, dict] = {}
PROTECTED_IDS: dict[str, str] = {}
PROTECTED_META: dict[str, dict] = {}
EXPECTED_STACK_IDENTITY: dict | None = None
PROBE = {"n": 0, "on": False}
BATCH: dict[str, Path | str] = {}

HOLD = RUN / "SCENE_HOLD"
RUN_LOCK = RUN / ".p0v_harness.lock"
BATCHES = RUN / "batches"
JARS = RUN / "jars"
_LOCK_HANDLE = None
_LOCK_ACQUIRED = False
SCENE_MUTATED = False
SCENE_MUTATIONS: list[str] = []

OFFICIAL_SECONDS = 20
OFFICIAL_REPS = 3
STOCK = 1_000_000
DRAIN_CAP = 600
SLOW_DRAIN_SEC = 180
BUCKETS = 16
QUEUES = [
    "order.create.queue",
    "order.dlq.queue",
    "order.timeout.dlq",
    "order.delay.queue",
    "order.retry.5s.queue",
    "order.retry.30s.queue",
]
ERROR_CATS = {
    "error",
    "unavailable",
    "http_503",
    "success_no_id",
    "uncertain_body",
    "unclassified_200",
    "biz_rejected",
}
ALWAYS_UNAVAILABLE_METRICS = [
    "host_nvme_iostat_queue_depth_and_await_ms (requires host-level privileges outside container)",
    "host_cpu_freq_thermal_and_perf_cache_misses (requires host-level perf outside container)",
    "jvm_jstat_jcmd_gc_pause_histograms (eclipse-temurin:17-jre image has no JDK jstat/jcmd; relies on /actuator/prometheus if exposed)",
    "mysql_performance_schema_per_sql_digest (not enabled in isolated compose defaults)",
]


class SignalInterrupt(BaseException):
    """Catchable signal interruption (e.g. SIGTERM) so post-mutation runs leave SCENE_HOLD."""

    def __init__(self, signum: int):
        super().__init__(f"received signal {signum}")
        self.signum = signum


def mark_scene_mutated(action: str) -> None:
    global SCENE_MUTATED
    SCENE_MUTATED = True
    SCENE_MUTATIONS.append(action)


def refuse(msg: str) -> None:
    if SCENE_MUTATED:
        hold_scene(
            f"refused after scene mutation: {msg}",
            {
                "refuse_message": msg,
                "scene_mutations": list(SCENE_MUTATIONS),
            },
            exit_code=EXIT_REFUSED,
        )
    print("REFUSED: " + msg, flush=True)
    raise SystemExit(EXIT_REFUSED)


def env_required(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        refuse(f"missing {name}; see env.example and AUDIT.md")
    return value


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def diag_tomcat_max_keep_alive() -> int | None:
    raw = os.environ.get("P0V_DIAG_TOMCAT_MAX_KEEP_ALIVE", "").strip()
    if not raw:
        return None
    try:
        val = int(raw)
    except ValueError:
        refuse(f"invalid P0V_DIAG_TOMCAT_MAX_KEEP_ALIVE={raw!r}; expected integer -1 or >=1")
    if val != -1 and val < 1:
        refuse(f"invalid P0V_DIAG_TOMCAT_MAX_KEEP_ALIVE={val}; expected -1 or >=1")
    return val


def base_repo(required: bool = True) -> Path | None:
    val = os.environ.get("P0V_BASE_REPO", "").strip()
    if not val:
        if required:
            refuse("missing P0V_BASE_REPO; see env.example and AUDIT.md")
        return None
    return Path(val)


def mq_auth_header() -> str:
    raw = f"{env_required('P0V_RABBIT_USER')}:{env_required('P0V_RABBIT_PASSWORD')}".encode()
    return "Authorization: Basic " + base64.b64encode(raw).decode("ascii")


def run(cmd, cwd=None, timeout=120, check=True, env=None):
    proc = subprocess.run(
        cmd, cwd=cwd, timeout=timeout, text=True, encoding="utf-8", errors="replace",
        capture_output=True, env=env,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(f"command failed {cmd}\n{proc.stdout}\n{proc.stderr}")
    return proc


def git(repo: Path, *args: str) -> str:
    return run(["git", "-C", str(repo), *args], timeout=60).stdout.strip()


def init_batch(step: str, custom_batch_id: str | None = None) -> dict:
    """Create a fresh, non-overwriting batch directory for results/logs/ledgers."""
    if custom_batch_id:
        if not re.fullmatch(r"[A-Za-z0-9._-]+", custom_batch_id):
            refuse(f"invalid --batch-id={custom_batch_id!r}")
        batch_id = custom_batch_id
    else:
        ts = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        safe_step = re.sub(r"[^A-Za-z0-9_-]+", "_", step)
        batch_id = f"{ts}-{safe_step}-{os.getpid()}"
    batch_dir = BATCHES / batch_id
    if batch_dir.exists():
        refuse(f"batch directory already exists: {batch_dir}; refusing to overwrite")
    results_dir = batch_dir / "results"
    logs_dir = batch_dir / "logs"
    ledgers_dir = batch_dir / "ledgers"
    results_dir.mkdir(parents=True, exist_ok=False)
    logs_dir.mkdir(parents=True, exist_ok=False)
    ledgers_dir.mkdir(parents=True, exist_ok=False)
    BATCH.clear()
    BATCH.update({
        "id": batch_id,
        "dir": batch_dir,
        "results": results_dir,
        "logs": logs_dir,
        "ledgers": ledgers_dir,
    })
    return dict(BATCH)


def write_json(path: Path, obj, allow_overwrite: bool = False) -> None:
    if path.exists() and not allow_overwrite:
        refuse(f"refusing to overwrite existing output file: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")


def hold_scene(reason: str, evidence: dict, exit_code: int = EXIT_HOLD_OR_FAIL) -> None:
    payload = {
        "reason": reason,
        "batch_id": str(BATCH.get("id", "")),
        "evidence": evidence,
        "at": time.time(),
    }
    serialized = json.dumps(payload, ensure_ascii=False, indent=2)
    # Global SCENE_HOLD lock (atomic create-only; NEVER overwrite an existing SCENE_HOLD)
    hold_preserved_existing = False
    try:
        fd = os.open(str(HOLD), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(serialized)
        except Exception:
            try:
                os.close(fd)
            except OSError:
                pass
            raise
    except FileExistsError:
        hold_preserved_existing = True
    if "dir" in BATCH:
        hold_copy = Path(BATCH["dir"]) / "SCENE_HOLD.json"
        if not hold_copy.exists():
            write_json(hold_copy, payload)
    if hold_preserved_existing:
        print(f"SCENE_HOLD (preserved existing {HOLD}): " + reason, flush=True)
    else:
        print("SCENE_HOLD: " + reason, flush=True)
    raise SystemExit(exit_code)


def release_exclusive_run_lock() -> None:
    global _LOCK_HANDLE, _LOCK_ACQUIRED
    handle = _LOCK_HANDLE
    _LOCK_HANDLE = None
    _LOCK_ACQUIRED = False
    if handle is None:
        return
    try:
        try:
            import fcntl
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        except ImportError:
            import msvcrt
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
    except Exception:
        pass
    try:
        handle.close()
    except Exception:
        pass


def acquire_exclusive_run_lock(step: str) -> None:
    """Acquire non-blocking exclusive process lock to prevent concurrent harness runs."""
    global _LOCK_HANDLE, _LOCK_ACQUIRED
    if _LOCK_ACQUIRED:
        return
    RUN_LOCK.parent.mkdir(parents=True, exist_ok=True)
    handle = RUN_LOCK.open("a+", encoding="utf-8")
    try:
        try:
            import fcntl
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except ImportError:
            import msvcrt
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
    except OSError:
        try:
            handle.seek(0)
            holder = handle.read().strip()
        except Exception:
            holder = "<unreadable>"
        try:
            handle.close()
        except Exception:
            pass
        refuse(
            f"another p0v_harness process holds exclusive lock {RUN_LOCK} "
            f"(holder={holder!r}); refusing concurrent execution"
        )
    handle.seek(0)
    handle.truncate()
    handle.write(json.dumps({
        "pid": os.getpid(),
        "step": step,
        "batch_id": str(BATCH.get("id", "")),
        "acquired_at": dt.datetime.now(dt.timezone.utc).isoformat(),
    }, ensure_ascii=False) + "\n")
    handle.flush()
    _LOCK_HANDLE = handle
    _LOCK_ACQUIRED = True
    atexit.register(release_exclusive_run_lock)


def docker_inspect(name: str) -> dict | None:
    proc = run(["docker", "inspect", name], check=False, timeout=30)
    if proc.returncode != 0:
        return None
    data = json.loads(proc.stdout)
    return data[0] if data else None


def docker_image_inspect(image_id: str) -> dict | None:
    proc = run(["docker", "image", "inspect", image_id], check=False, timeout=30)
    if proc.returncode != 0:
        return None
    data = json.loads(proc.stdout)
    return data[0] if data else None


def load_expected_stack_identity(required: bool = True) -> dict | None:
    """Load independently verified EE317 isolated stack identity (JSON file or env).

    Expected schema:
    {
      "protected_mysql_id": "<full 64-hex container id>",
      "network_id": "<full 64-hex network id>",
      "containers": {
        "ve-p0vs2re-mysql": {"id": "<64-hex>", "image_id": "sha256:...", "volumes": ["<exact volume name>", ...]},
        "ve-p0vs2re-redis": {"id": "<64-hex>", "image_id": "sha256:...", "volumes": [...]},
        "ve-p0vs2re-mq":    {"id": "<64-hex>", "image_id": "sha256:...", "volumes": [...]},
        "ve-p0vs2re-probe": {"id": "<64-hex>", "image_id": "sha256:...", "volumes": [...]}
      },
      "app_image_id": "sha256:..."  (optional; verified whenever present)
    }
    """
    raw_json = os.environ.get("P0V_EXPECTED_STACK_IDENTITY_JSON", "").strip()
    file_path = os.environ.get("P0V_EXPECTED_STACK_IDENTITY_FILE", "").strip()
    if raw_json and file_path:
        refuse("set only one of P0V_EXPECTED_STACK_IDENTITY_FILE or P0V_EXPECTED_STACK_IDENTITY_JSON")
    if not raw_json and not file_path:
        if required:
            refuse(
                "missing P0V_EXPECTED_STACK_IDENTITY_FILE (or P0V_EXPECTED_STACK_IDENTITY_JSON); "
                "official preflight/run requires independently verified EE317 stack identity "
                "(use read-only `inspect` first to collect values for independent review)"
            )
        return None
    try:
        if file_path:
            p = Path(file_path)
            if not p.exists():
                refuse(f"P0V_EXPECTED_STACK_IDENTITY_FILE not found: {p}")
            data = json.loads(p.read_text(encoding="utf-8"))
        else:
            data = json.loads(raw_json)
    except Exception as exc:
        refuse(f"invalid expected stack identity JSON: {exc}")
    if not isinstance(data, dict):
        refuse("expected stack identity must be a JSON object")
    if not str(data.get("protected_mysql_id", "")).strip():
        refuse("expected stack identity missing 'protected_mysql_id'")
    if not str(data.get("network_id", "")).strip():
        refuse("expected stack identity missing 'network_id'")
    containers = data.get("containers")
    if not isinstance(containers, dict):
        refuse("expected stack identity missing 'containers' mapping")
    for cname in REQUIRED_INFRA:
        entry = containers.get(cname)
        if not isinstance(entry, dict):
            refuse(f"expected stack identity missing container entry for {cname!r}")
        if not str(entry.get("id", "")).strip() or not str(entry.get("image_id", "")).strip():
            refuse(f"expected stack identity for {cname!r} must include non-empty 'id' and 'image_id'")
        if not isinstance(entry.get("volumes"), list):
            refuse(f"expected stack identity for {cname!r} must include 'volumes' list (may be empty)")
    return data


def image_matches_expected(
    expected: str,
    config_image: str,
    repo_tags: list[str],
    image_id: str = "",
    img_info_present: bool = True,
    expected_image_id: str | None = None,
) -> bool:
    """Require Config.Image AND RepoTags to match expected tag (no OR bypass).

    If expected_image_id is provided, image_id must also match it exactly.
    """
    if not img_info_present or not image_id:
        return False
    accepted = {expected, f"library/{expected}", f"docker.io/library/{expected}"}
    config_ok = (config_image in accepted) or (config_image == image_id)
    tags_ok = any(tag in accepted for tag in (repo_tags or []))
    if not (config_ok and tags_ok):
        return False
    if expected_image_id and image_id != expected_image_id:
        return False
    return True


def verify_container_image(name: str, info: dict, expected_identity: dict | None = None) -> dict:
    expected = ALLOWED[name]
    cfg_img = str(info.get("Config", {}).get("Image", ""))
    img_id = str(info.get("Image", ""))
    img_info = docker_image_inspect(img_id) if img_id else None
    repo_tags = list((img_info or {}).get("RepoTags") or [])
    repo_digests = list((img_info or {}).get("RepoDigests") or [])
    ident = expected_identity if expected_identity is not None else EXPECTED_STACK_IDENTITY
    expected_img_id = None
    if ident:
        if name == "ve-p0vs2re-app":
            expected_img_id = str(ident.get("app_image_id", "")).strip() or None
        else:
            expected_img_id = str((ident.get("containers") or {}).get(name, {}).get("image_id", "")).strip() or None
    if not image_matches_expected(
        expected,
        cfg_img,
        repo_tags,
        image_id=img_id,
        img_info_present=(img_info is not None),
        expected_image_id=expected_img_id,
    ):
        refuse(
            f"image mismatch on {name}: expected={expected!r}, expected_image_id={expected_img_id!r}, "
            f"config_image={cfg_img!r}, image_id={img_id!r}, repo_tags={repo_tags!r}"
        )
    return {
        "expected": expected,
        "expected_image_id": expected_img_id,
        "config_image": cfg_img,
        "image_id": img_id,
        "repo_tags": repo_tags,
        "repo_digests": repo_digests,
    }


ALLOWED_VOLUMES = frozenset({
    "ve-p0v-s2re-20261212-mysql",
    "ve-p0v-s2re-20261212-redis",
    "ve-p0v-s2re-20261212-mq",
})


def volume_name_looks_isolated(mname: str) -> bool:
    """Exact allowlist check for ve-p0v-s2re-20261212 isolated volumes."""
    return mname in ALLOWED_VOLUMES


_WIN_DRIVE_RE = re.compile(r"^([A-Za-z]):[\\/](.*)$")
_DOCKER_DESKTOP_HOST_RE = re.compile(r"^/run/desktop/mnt/host/([A-Za-z])(?:/(.*))?$")


def _host_bind_path(raw_path: str, *, windows: bool) -> str | None:
    """Map only known absolute host path spellings; never infer an inaccessible drive."""
    if not raw_path or "\x00" in raw_path or raw_path.startswith(("\\\\", "//")):
        return None
    if windows:
        m = _WIN_DRIVE_RE.fullmatch(raw_path)
        if m:
            rest = m.group(2).replace("\\", "/")
        else:
            m = _DOCKER_DESKTOP_HOST_RE.fullmatch(raw_path)
            if not m:
                return None
            rest = m.group(2) or ""
            if "\\" in rest:
                return None
        parts = [p for p in rest.split("/") if p]
        if any(p in (".", "..") or p.endswith((".", " "))
               or any(c in p for c in ':*?"<>|') for p in parts):
            return None
        return m.group(1).upper() + ":\\" + "\\".join(parts)
    # Native POSIX paths retain their case. Docker Desktop drive aliases are
    # not assumed to refer to /mnt/<drive> on an unverified Linux/WSL host.
    if not raw_path.startswith("/") or "\\" in raw_path:
        return None
    if raw_path.startswith("/run/desktop/mnt/host/"):
        return None
    if any(p in (".", "..") for p in raw_path.split("/")):
        return None
    return raw_path


def is_bind_source_allowed(msrc: str, run_path: str, *, exact: bool = False) -> bool:
    src_native = _host_bind_path(msrc, windows=os.name == "nt")
    run_native = _host_bind_path(run_path, windows=os.name == "nt")
    if src_native is None or run_native is None:
        return False
    try:
        root = Path(run_native).resolve(strict=True)
        source = Path(src_native).resolve(strict=True)
        if not root.is_dir() or root.parent == root:
            return False
        # samefile compares filesystem identity, not case-folded strings.
        # Resolving both paths first also covers junctions and symlink parents.
        if source.samefile(root):
            return True
        return not exact and any(parent.samefile(root) for parent in source.parents)
    except (OSError, RuntimeError, ValueError):
        return False


def verify_container_network_and_mounts(
    name: str,
    info: dict,
    expected_identity: dict | None = None,
) -> dict:
    networks = info.get("NetworkSettings", {}).get("Networks") or {}
    net_names = sorted(networks.keys())
    if net_names != [ISOLATED_NETWORK]:
        refuse(
            f"network isolation violation on {name}: attached={net_names!r}, "
            f"expected only [{ISOLATED_NETWORK!r}]"
        )
    ident = expected_identity if expected_identity is not None else EXPECTED_STACK_IDENTITY
    actual_net_id = networks[ISOLATED_NETWORK].get("NetworkID")
    if ident and ident.get("network_id") and actual_net_id != ident["network_id"]:
        refuse(
            f"isolated network ID mismatch on {name}: actual={actual_net_id!r} "
            f"expected={ident['network_id']!r}"
        )
    mounts_summary = []
    volume_names = []
    run_resolved = str(RUN.resolve())
    probe_work_ok = False
    for m in info.get("Mounts") or []:
        mtype = str(m.get("Type", ""))
        mname = str(m.get("Name", ""))
        msrc = str(m.get("Source", ""))
        mdst = str(m.get("Destination", ""))
        mrw = bool(m.get("RW", False))
        mounts_summary.append({
            "type": mtype,
            "name": mname,
            "source": msrc,
            "destination": mdst,
            "rw": mrw,
        })
        if mtype == "volume":
            volume_names.append(mname)
            if not volume_name_looks_isolated(mname):
                refuse(f"non-isolated volume mounted on {name}: {mname!r} -> {mdst!r}")
        elif mtype == "bind":
            if name == "ve-p0vs2re-probe" and mdst == "/work":
                if not is_bind_source_allowed(msrc, run_resolved, exact=True):
                    refuse(f"ve-p0vs2re-probe /work mount mismatch: {msrc!r} != {run_resolved!r}")
                probe_work_ok = True
            elif not is_bind_source_allowed(msrc, run_resolved, exact=False):
                refuse(f"unexpected bind mount outside isolated run dir on {name}: {msrc!r} -> {mdst!r}")
        elif mtype == "tmpfs":
            continue
        else:
            refuse(f"unexpected mount type {mtype!r} on {name}: {msrc!r} -> {mdst!r}")
    if name == "ve-p0vs2re-probe" and not probe_work_ok:
        refuse("ve-p0vs2re-probe missing /work bind mount to isolated run directory")
    if ident and name in REQUIRED_INFRA:
        expected_vols = sorted(str(v) for v in (ident.get("containers") or {}).get(name, {}).get("volumes", []))
        actual_vols = sorted(volume_names)
        if actual_vols != expected_vols:
            refuse(
                f"volume set mismatch on {name}: actual={actual_vols!r} expected={expected_vols!r}"
            )
    return {
        "networks": net_names,
        "network_id": actual_net_id,
        "ip_address": networks[ISOLATED_NETWORK].get("IPAddress"),
        "volumes": sorted(volume_names),
        "mounts": mounts_summary,
    }


def verify_isolated_network_members(expected_identity: dict | None = None) -> dict:
    proc = run(["docker", "network", "inspect", ISOLATED_NETWORK], check=False, timeout=30)
    if proc.returncode != 0:
        refuse(f"isolated network {ISOLATED_NETWORK} not found")
    data = json.loads(proc.stdout)
    net = data[0] if data else {}
    net_id = net.get("Id")
    ident = expected_identity if expected_identity is not None else EXPECTED_STACK_IDENTITY
    if ident and ident.get("network_id") and net_id != ident["network_id"]:
        refuse(f"isolated network ID mismatch: actual={net_id!r} expected={ident['network_id']!r}")
    containers = net.get("Containers") or {}
    attached = {}
    for cid, cmeta in containers.items():
        cname = str(cmeta.get("Name", ""))
        attached[cname] = cid[:12]
        if cname not in ALLOWED:
            refuse(f"non-allowlisted container {cname!r} attached to {ISOLATED_NETWORK}")
    return {"network_id": net_id, "containers": attached}


def assert_world(require_app: bool = False) -> None:
    for name, cid in PROTECTED_IDS.items():
        info = docker_inspect(name)
        if info is None or info["Id"] != cid:
            refuse(f"protected container drifted: {name}")
        if info["State"]["Status"] != "running":
            refuse(f"protected container not running: {name}")
    for name, cid in BOUND.items():
        if name == "ve-p0vs2re-app" and not require_app:
            continue
        info = docker_inspect(name)
        if info is None or info["Id"] != cid:
            refuse(f"bound container drifted: {name}")
        labels = info["Config"].get("Labels") or {}
        if labels.get("p0v.run") != RUN_ID:
            refuse(f"label mismatch on {name}")
        verify_container_image(name, info)
        verify_container_network_and_mounts(name, info)
    for banned in PROTECTED_SHARED:
        if docker_inspect(banned) is not None:
            refuse(f"shared container is present: {banned}")


def dexec(name: str, args: list[str], timeout=60, check=True):
    if name not in ALLOWED:
        refuse(f"container not on allowlist: {name}")
    assert_world(require_app=(name == "ve-p0vs2re-app"))
    proc = run(["docker", "exec", name, *args], timeout=timeout, check=False)
    if check and proc.returncode != 0:
        raise RuntimeError(f"docker exec {name} {args} failed\n{proc.stderr}")
    return proc


def sql(statement: str, mutate: bool = False) -> str:
    if PROBE["on"]:
        PROBE["n"] += 1
    if mutate:
        sentinel = sql("SELECT run_id FROM p0v_sentinel WHERE id=1")
        db = sql("SELECT DATABASE()")
        if sentinel != RUN_ID or db != DB:
            refuse(f"refusing SQL on sentinel={sentinel!r} db={db!r}")
    proc = dexec(
        "ve-p0vs2re-mysql",
        [
            "mysql",
            "-u" + env_required("P0V_MYSQL_USER"),
            "-p" + env_required("P0V_MYSQL_PASSWORD"),
            "-N", "-D", DB, "-e", statement,
        ],
        timeout=180,
    )
    return proc.stdout.strip()


def sql_int(statement: str) -> int:
    text = sql(statement)
    if text == "" or text.lower() == "null":
        return 0
    return int(text.splitlines()[0].split("\t")[0])


def bucket_stocks_map() -> dict[int, int]:
    text = sql("SELECT bucket_id, stock FROM tb_voucher_stock_bucket WHERE voucher_id=1 ORDER BY bucket_id")
    out: dict[int, int] = {}
    for line in text.splitlines():
        parts = line.split("\t")
        if len(parts) >= 2 and parts[0].isdigit():
            out[int(parts[0])] = int(parts[1])
    return out


def redis(*args: str) -> str:
    return dexec("ve-p0vs2re-redis", ["redis-cli", *args]).stdout.strip()


def redis_info_snapshot() -> dict:
    out: dict = {}
    try:
        text = redis("INFO", "stats") + "\n" + redis("INFO", "memory")
    except Exception as exc:
        return {"error": str(exc)}
    wanted = {
        "total_commands_processed",
        "instantaneous_ops_per_sec",
        "used_memory",
        "used_memory_peak",
        "evicted_keys",
        "rejected_connections",
    }
    for line in text.splitlines():
        if ":" not in line or line.startswith("#"):
            continue
        k, v = line.split(":", 1)
        if k in wanted:
            v = v.strip()
            out[k] = int(v) if v.isdigit() else v
    return out


def mq_json(path: str, method: str = "GET", payload: dict | None = None):
    cmd = [
        "wget", "-q", "-O-", "-T", "10",
        "--header", mq_auth_header(),
    ]
    if payload is not None:
        cmd.extend(["--header", "Content-Type: application/json", "--post-data", json.dumps(payload)])
    elif method != "GET":
        refuse(f"unsupported mq method {method}")
    cmd.append("http://127.0.0.1:15672/api" + path)
    proc = dexec("ve-p0vs2re-mq", cmd, timeout=20)
    text = proc.stdout.strip()
    return json.loads(text) if text else {}


def queue_state(queue_name: str = "order.create.queue") -> dict:
    try:
        q = mq_json(f"/queues/{VHOST}/{queue_name}")
    except Exception as exc:
        return {"error": str(exc)}
    if not isinstance(q, dict) or not q:
        return {"error": "empty or non-object RabbitMQ queue response"}
    missing = []
    for field in ("messages_ready", "messages_unacknowledged", "consumers", "messages"):
        val = q.get(field)
        if not isinstance(val, int) or isinstance(val, bool):
            missing.append(field)
    if not isinstance(q.get("durable"), bool):
        missing.append("durable")
    stats = q.get("message_stats")
    stats_dict = stats if isinstance(stats, dict) else {}
    return {
        "error": f"missing_or_invalid_fields={missing}" if missing else None,
        "fields_complete": len(missing) == 0,
        "ready": q.get("messages_ready"),
        "unacked": q.get("messages_unacknowledged"),
        "consumers": q.get("consumers"),
        "messages": q.get("messages"),
        "durable": q.get("durable"),
        "stats_present": isinstance(stats, dict),
        "publish": stats_dict.get("publish"),
        "deliver_get": stats_dict.get("deliver_get"),
        "ack": stats_dict.get("ack"),
        "redeliver": stats_dict.get("redeliver"),
        "redeliver_field_present": ("redeliver" in stats_dict),
    }


def all_queues_state() -> dict[str, dict]:
    return {qname: queue_state(qname) for qname in QUEUES}


def queues_empty_check(states: dict[str, dict], require_durable: bool = True) -> tuple[bool, list[str]]:
    issues = []
    for qname, st in states.items():
        if not isinstance(st, dict) or st.get("error"):
            issues.append(f"{qname}: error={st.get('error') if isinstance(st, dict) else 'invalid_state'}")
            continue
        ready = st.get("ready")
        unacked = st.get("unacked")
        messages = st.get("messages")
        if not all(isinstance(v, int) and not isinstance(v, bool) for v in (ready, unacked, messages)):
            issues.append(f"{qname}: missing_numeric_counts ready={ready!r} unacked={unacked!r} messages={messages!r}")
            continue
        if require_durable and st.get("durable") is not True:
            issues.append(f"{qname}: durable={st.get('durable')!r} (expected True)")
        if ready != 0 or unacked != 0 or messages != 0:
            issues.append(f"{qname}: ready={ready} unacked={unacked} messages={messages}")
    return len(issues) == 0, issues


def assert_all_queues_empty(context: str) -> dict[str, dict]:
    """Pre-check all business, retry, and DLQ queues are empty, complete, and durable. Never purges."""
    states = all_queues_state()
    ok, issues = queues_empty_check(states, require_durable=True)
    if not ok:
        hold_scene(
            f"queues non-empty, non-durable, or incomplete at {context} (preserving scene; purge disabled)",
            {"context": context, "issues": issues, "queues": states},
            exit_code=EXIT_HOLD_OR_FAIL,
        )
    return states


def check_db_clean_and_idle(context: str, require_zero_pending_outbox: bool = True) -> dict:
    """Check unfinished Outbox rows and active concurrent write queries without mutating state."""
    pending_outbox = sql_int("SELECT COUNT(*) FROM tb_local_message WHERE status = 0")
    total_outbox = sql_int("SELECT COUNT(*) FROM tb_local_message")
    order_rows = sql_int("SELECT COUNT(*) FROM tb_voucher_order")
    consume_log_rows = sql_int("SELECT COUNT(*) FROM tb_mq_consume_log")
    active_writers_raw = sql(
        "SELECT ID, USER, HOST, DB, COMMAND, TIME, STATE, LEFT(COALESCE(INFO,''), 120) "
        "FROM information_schema.PROCESSLIST "
        "WHERE ID <> CONNECTION_ID() "
        "AND COMMAND <> 'Sleep' "
        "AND USER NOT IN ('system user', 'event_scheduler') "
        "AND (INFO IS NOT NULL AND INFO REGEXP '^(INSERT|UPDATE|DELETE|REPLACE|TRUNCATE|ALTER|CREATE|DROP)')"
    )
    active_writers = [ln for ln in active_writers_raw.splitlines() if ln.strip()]
    snapshot = {
        "context": context,
        "pending_outbox_status0": pending_outbox,
        "total_outbox_rows": total_outbox,
        "order_rows": order_rows,
        "consume_log_rows": consume_log_rows,
        "active_concurrent_writers": active_writers,
    }
    if require_zero_pending_outbox and pending_outbox > 0:
        hold_scene(
            f"unfinished outbox rows (tb_local_message status=0 count={pending_outbox}) at {context}; preserving scene",
            snapshot,
            exit_code=EXIT_HOLD_OR_FAIL,
        )
    if active_writers:
        hold_scene(
            f"active concurrent MySQL writers detected at {context}; preserving scene",
            snapshot,
            exit_code=EXIT_HOLD_OR_FAIL,
        )
    return snapshot


def bind_stack_readonly(require_pinned_identity: bool = True) -> dict:
    """Strictly read-only identity binding for the existing isolated stack.

    Never invokes docker compose up, docker run, or docker start.
    Verifies protected service, absence of shared containers, isolated
    container IDs, labels, images, ve-p0vs2re-net network, and volumes/mounts.
    When require_pinned_identity=True (all official preflight/run commands),
    requires exact match against independently verified EE317 stack identity.
    """
    global EXPECTED_STACK_IDENTITY
    EXPECTED_STACK_IDENTITY = load_expected_stack_identity(required=require_pinned_identity)

    PROTECTED_IDS.clear()
    PROTECTED_META.clear()
    external = env_required("P0V_PROTECTED_MYSQL")
    external_port = env_required("P0V_PROTECTED_MYSQL_PORT")
    ext_info = docker_inspect(external)
    if ext_info is None or ext_info["State"]["Status"] != "running":
        refuse(f"{external} is not running; refusing to continue")
    ports_str = json.dumps(ext_info["NetworkSettings"]["Ports"])
    if external_port not in ports_str:
        refuse(f"{external} is not bound to {external_port}")
    if EXPECTED_STACK_IDENTITY and ext_info["Id"] != EXPECTED_STACK_IDENTITY["protected_mysql_id"]:
        refuse(
            f"protected container ID mismatch on {external}: actual={ext_info['Id']!r} "
            f"expected={EXPECTED_STACK_IDENTITY['protected_mysql_id']!r}"
        )
    PROTECTED_IDS[external] = ext_info["Id"]
    PROTECTED_META[external] = {
        "id": ext_info["Id"],
        "status": ext_info["State"]["Status"],
        "image": ext_info["Config"].get("Image"),
        "image_id": ext_info.get("Image"),
        "port_verified": external_port,
    }

    for name in PROTECTED_SHARED:
        if docker_inspect(name) is not None:
            refuse(f"shared container exists and must stay untouched: {name}")

    net_members = verify_isolated_network_members(EXPECTED_STACK_IDENTITY)

    BOUND.clear()
    BOUND_META.clear()
    for name in REQUIRED_INFRA:
        info = docker_inspect(name)
        if info is None:
            refuse(f"missing isolated container {name} (preflight is read-only; start stack explicitly first)")
        labels = info["Config"].get("Labels") or {}
        if labels.get("p0v.run") != RUN_ID:
            refuse(f"{name} missing or mismatched p0v.run label")
        if info["State"]["Status"] != "running":
            refuse(f"{name} is not running (status={info['State']['Status']!r})")
        if EXPECTED_STACK_IDENTITY:
            exp_cid = EXPECTED_STACK_IDENTITY["containers"][name]["id"]
            if info["Id"] != exp_cid:
                refuse(f"container ID mismatch on {name}: actual={info['Id']!r} expected={exp_cid!r}")
        img_meta = verify_container_image(name, info, EXPECTED_STACK_IDENTITY)
        net_mount_meta = verify_container_network_and_mounts(name, info, EXPECTED_STACK_IDENTITY)
        BOUND[name] = info["Id"]
        BOUND_META[name] = {
            "id": info["Id"],
            "status": info["State"]["Status"],
            "label_p0v_run": labels.get("p0v.run"),
            "image": img_meta,
            **net_mount_meta,
        }

    app_info = docker_inspect("ve-p0vs2re-app")
    if app_info is not None:
        labels = app_info["Config"].get("Labels") or {}
        if labels.get("p0v.run") != RUN_ID:
            refuse("ve-p0vs2re-app exists without this run label")
        img_meta = verify_container_image("ve-p0vs2re-app", app_info, EXPECTED_STACK_IDENTITY)
        net_mount_meta = verify_container_network_and_mounts("ve-p0vs2re-app", app_info, EXPECTED_STACK_IDENTITY)
        BOUND["ve-p0vs2re-app"] = app_info["Id"]
        BOUND_META["ve-p0vs2re-app"] = {
            "id": app_info["Id"],
            "status": app_info["State"]["Status"],
            "label_p0v_run": labels.get("p0v.run"),
            "image": img_meta,
            **net_mount_meta,
        }

    assert_world(require_app=False)
    return {
        "pinned_identity_verified": EXPECTED_STACK_IDENTITY is not None,
        "protected": PROTECTED_META,
        "network": net_members,
        "bound": BOUND_META,
    }


def verify_runtime_hashes(
    require_version: str | None = None,
    require_pinned_hashes: bool = True,
) -> dict:
    """Verify SHA-256 hashes of local runtime script, driver, JAR, and compose.yml.

    When require_pinned_hashes=True (official preflight and all benchmark entrypoints),
    required files MUST exist and MUST match independently verified P0V_EXPECTED_*_SHA256
    environment variables (never self-attesting with ad-hoc measured values).
    """
    harness_path = Path(__file__).resolve()
    load_host_path = RUN / "load_ids.py"
    if not load_host_path.exists():
        refuse(f"missing load_ids.py at {load_host_path}")

    harness_sha = sha256_file(harness_path)
    load_host_sha = sha256_file(load_host_path)

    # Verify /work/load_ids.py inside ve-p0vs2re-probe matches host byte-for-byte
    probe_hash_proc = dexec(
        "ve-p0vs2re-probe",
        ["python", "-c", "import hashlib; print(hashlib.sha256(open('/work/load_ids.py','rb').read()).hexdigest())"],
        timeout=15,
    )
    load_probe_sha = probe_hash_proc.stdout.strip()
    if load_probe_sha != load_host_sha:
        refuse(f"load_ids.py hash mismatch host={load_host_sha} vs probe={load_probe_sha}")

    compose_path = RUN / "compose.yml"
    compose_sha = sha256_file(compose_path) if compose_path.exists() else None
    if require_pinned_hashes and not compose_sha:
        refuse(f"missing compose.yml at {compose_path}")

    p0_jar = JARS / "p0-a3f5c490.jar"
    base_jar = JARS / "baseline-86dbf35.jar"
    p0_jar_sha = sha256_file(p0_jar) if p0_jar.exists() else None
    base_jar_sha = sha256_file(base_jar) if base_jar.exists() else None

    need_p0_jar = (require_version in (None, "p0"))
    need_base_jar = (require_version == "baseline")
    if require_pinned_hashes and need_p0_jar and not p0_jar_sha:
        refuse(f"missing P0 jar at {p0_jar}")
    if need_base_jar and not base_jar_sha:
        refuse(f"missing baseline jar at {base_jar}")

    expected_checks = [
        ("P0V_EXPECTED_HARNESS_SHA256", harness_sha, "p0v_harness.py", require_pinned_hashes),
        ("P0V_EXPECTED_LOAD_IDS_SHA256", load_host_sha, "load_ids.py", require_pinned_hashes),
        ("P0V_EXPECTED_COMPOSE_SHA256", compose_sha, "compose.yml", require_pinned_hashes),
        ("P0V_EXPECTED_P0_JAR_SHA256", p0_jar_sha, "p0-a3f5c490.jar", require_pinned_hashes and need_p0_jar),
        ("P0V_EXPECTED_BASE_JAR_SHA256", base_jar_sha, "baseline-86dbf35.jar", require_pinned_hashes and need_base_jar),
    ]
    verified_pinned: dict[str, bool] = {}
    for env_name, actual, label, must_pin in expected_checks:
        expected = os.environ.get(env_name, "").strip().lower()
        if must_pin and not expected:
            refuse(
                f"missing required pinned hash {env_name} for {label}; "
                "refusing to self-attest with unverified local file"
            )
        if expected:
            if not re.fullmatch(r"[0-9a-f]{64}", expected):
                refuse(f"invalid SHA-256 format in {env_name}: {expected!r}")
            if not actual or actual.lower() != expected:
                refuse(f"{label} SHA-256 mismatch: expected={expected} actual={actual}")
            verified_pinned[label] = True
        else:
            verified_pinned[label] = False

    return {
        "pinned_hashes_enforced": require_pinned_hashes,
        "verified_pinned": verified_pinned,
        "harness_path": str(harness_path),
        "harness_sha256": harness_sha,
        "load_ids_host_sha256": load_host_sha,
        "load_ids_probe_sha256": load_probe_sha,
        "load_ids_host_probe_match": load_host_sha == load_probe_sha,
        "compose_yml_present": compose_path.exists(),
        "compose_yml_sha256": compose_sha,
        "p0_jar_sha256": p0_jar_sha,
        "baseline_jar_sha256": base_jar_sha,
    }


def read_durability_readonly() -> dict:
    """Read MySQL durability, InnoDB deadlock monitor status, and Redis config (read-only)."""
    deadlock_text = sql(
        "SELECT NAME, STATUS, COUNT FROM information_schema.INNODB_METRICS "
        "WHERE NAME='lock_deadlocks'"
    )
    vars_ = {}
    for line in sql(
        "SHOW GLOBAL VARIABLES WHERE Variable_name IN "
        "('innodb_flush_log_at_trx_commit','sync_binlog','innodb_buffer_pool_size')"
    ).splitlines():
        parts = line.split("\t")
        if len(parts) >= 2:
            vars_[parts[0]] = parts[1]
    redis_ping = redis("PING")
    redis_maxmem = redis("CONFIG", "GET", "maxmemory")
    redis_policy = redis("CONFIG", "GET", "maxmemory-policy")
    return {
        "deadlock_metric": deadlock_text,
        "mysql": vars_,
        "redis_ping": redis_ping,
        "redis_maxmemory": redis_maxmem,
        "redis_policy": redis_policy,
    }


def ensure_deadlock_metric_enabled() -> str:
    """Enable InnoDB lock_deadlocks monitor before a measurement round (not in preflight)."""
    mark_scene_mutated("enable_deadlock_metric")
    sql("SET GLOBAL innodb_monitor_enable = 'lock_deadlocks'", mutate=False)
    text = sql(
        "SELECT NAME, STATUS, COUNT FROM information_schema.INNODB_METRICS "
        "WHERE NAME='lock_deadlocks'"
    )
    if "enabled" not in text.lower():
        refuse(f"failed to enable innodb lock_deadlocks metric: {text!r}")
    return text


def verify_preflight(
    require_version: str | None = None,
    write_report: bool = False,
    info_only_inspect: bool = False,
) -> dict:
    """Full strictly read-only preflight verification required before every run.

    When info_only_inspect=True (`inspect` subcommand), collects read-only EE317
    stack identity and runtime hashes without requiring pre-pinned env vars, and
    ALWAYS marks verdict as INFO_ONLY_NOT_RUN_APPROVAL (exits non-zero).
    """
    if not info_only_inspect and HOLD.exists():
        refuse(f"SCENE_HOLD exists at {HOLD}; inspect evidence and clear manually before running")

    if diag_tomcat_max_keep_alive() is not None:
        refuse("P0V_DIAG_TOMCAT_MAX_KEEP_ALIVE must be unset for official S0-S2 runs")

    p0_head = git(REPO, "rev-parse", "HEAD")
    if p0_head != P0_SHA:
        refuse(f"P0 HEAD mismatch: got {p0_head}, expected {P0_SHA}")
    if git(REPO, "status", "--porcelain", "--untracked-files=no"):
        refuse("P0 tracked worktree is dirty")

    b_repo = base_repo(required=(require_version == "baseline"))
    base_head = None
    if b_repo is not None:
        base_head = git(b_repo, "rev-parse", "HEAD")
        if base_head != BASE_SHA:
            refuse(f"baseline HEAD mismatch: got {base_head}, expected {BASE_SHA}")
        if git(b_repo, "status", "--porcelain", "--untracked-files=no"):
            refuse("baseline worktree is dirty")

    enforce_pins = not info_only_inspect
    stack_info = bind_stack_readonly(require_pinned_identity=enforce_pins)
    runtime_hashes = verify_runtime_hashes(
        require_version=require_version,
        require_pinned_hashes=enforce_pins,
    )

    # Read-only DB sentinel & durability
    sentinel = sql("SELECT run_id FROM p0v_sentinel WHERE id=1")
    db = sql("SELECT DATABASE()")
    if sentinel != RUN_ID or db != DB:
        refuse(f"database identity failed sentinel={sentinel!r} db={db!r}")

    durability = read_durability_readonly()
    if durability["mysql"].get("innodb_flush_log_at_trx_commit") != "1":
        refuse("innodb_flush_log_at_trx_commit is not 1")
    if durability["mysql"].get("sync_binlog") != "1":
        refuse("sync_binlog is not 1")
    if durability["mysql"].get("innodb_buffer_pool_size") != "268435456":
        refuse("innodb_buffer_pool_size is not 256MiB (268435456)")
    if durability.get("redis_ping") != "PONG":
        refuse(f"redis ping failed: {durability.get('redis_ping')!r}")

    # Read-only RabbitMQ overview & all 6 queues emptiness + durability + field completeness
    overview = mq_json("/overview")
    if "rabbitmq_version" not in overview:
        refuse("rabbit management overview did not return rabbitmq_version")
    if info_only_inspect:
        queues = all_queues_state()
        db_idle = {
            "pending_outbox_status0": sql_int("SELECT COUNT(*) FROM tb_local_message WHERE status = 0"),
            "total_outbox_rows": sql_int("SELECT COUNT(*) FROM tb_local_message"),
            "order_rows": sql_int("SELECT COUNT(*) FROM tb_voucher_order"),
            "consume_log_rows": sql_int("SELECT COUNT(*) FROM tb_mq_consume_log"),
        }
    else:
        queues = assert_all_queues_empty("preflight")
        db_idle = check_db_clean_and_idle("preflight", require_zero_pending_outbox=True)

    verdict = "INFO_ONLY_NOT_RUN_APPROVAL" if info_only_inspect else "PASS"
    report = {
        "verdict": verdict,
        "run_approval": False if info_only_inspect else True,
        "readonly_preflight": True,
        "batch_id": str(BATCH.get("id", "")),
        "run_id": RUN_ID,
        "p0_sha": p0_head,
        "baseline_sha": base_head,
        "runtime_hashes": runtime_hashes,
        "stack": stack_info,
        "durability": durability,
        "rabbitmq_version": overview.get("rabbitmq_version"),
        "vhost": VHOST,
        "queues_preflight": queues,
        "db_state_preflight": db_idle,
        "database": DB,
        "sentinel": sentinel,
        "scene_hold": HOLD.exists(),
        "note": (
            "INFO-ONLY read-only identity & hash inventory; NOT a run approval (exits non-zero)."
            if info_only_inspect
            else "strictly read-only preflight with pinned stack identity & artifact hashes; no containers started, no queues purged"
        ),
    }
    if write_report and "results" in BATCH:
        fname = "inspect-readonly.json" if info_only_inspect else "preflight.json"
        write_json(Path(BATCH["results"]) / fname, report)
    return report


def app_ready() -> bool:
    proc = dexec(
        "ve-p0vs2re-probe",
        ["python", "-c",
         "import urllib.request; urllib.request.urlopen('http://ve-p0vs2re-app:8081/api/voucher/1', timeout=2).read()"],
        timeout=15,
        check=False,
    )
    return proc.returncode == 0


def ensure_index(present: bool) -> None:
    found = sql_int(
        "SELECT COUNT(*) FROM information_schema.STATISTICS "
        "WHERE TABLE_SCHEMA='voucher_p0vs2re' AND TABLE_NAME='tb_voucher_order' "
        "AND INDEX_NAME='idx_status_create_time'"
    )
    if present and found == 0:
        mark_scene_mutated("ensure_index:add")
        sql(
            "ALTER TABLE tb_voucher_order ADD KEY idx_status_create_time "
            "(status, create_time, id, voucher_id, user_id, stock_bucket_id)",
            mutate=True,
        )
    if not present and found:
        mark_scene_mutated("ensure_index:drop")
        sql("ALTER TABLE tb_voucher_order DROP INDEX idx_status_create_time", mutate=True)


def app_cmd(version: str) -> list[str]:
    if version == "baseline":
        jdbc = (
            "jdbc:mysql://mysql:3306/voucher_p0vs2re?useSSL=false&serverTimezone=Asia/Shanghai"
            "&allowPublicKeyRetrieval=true"
        )
        extra = ["--seckill.order-consumer.concurrency=8"]
    elif version == "p0":
        jdbc = (
            "jdbc:mysql://mysql:3306/voucher_p0vs2re?useSSL=false&serverTimezone=Asia/Shanghai"
            "&allowPublicKeyRetrieval=true&rewriteBatchedStatements=true"
        )
        extra = [
            "--seckill.order-consumer.concurrency=4",
            "--seckill.order-consumer.batch-size=250",
            "--seckill.order-consumer.prefetch=500",
            "--seckill.order-consumer.receive-timeout-ms=10",
        ]
    else:
        refuse(f"unknown version {version!r}")
    return [
        "java", "-jar", "/app/app.jar",
        "--server.port=8081",
        f"--spring.datasource.url={jdbc}",
        "--spring.datasource.username=" + env_required("P0V_MYSQL_USER"),
        "--spring.datasource.password=" + env_required("P0V_MYSQL_PASSWORD"),
        "--spring.datasource.hikari.maximum-pool-size=10",
        "--spring.data.redis.host=redis",
        "--spring.data.redis.port=6379",
        "--spring.rabbitmq.host=rabbitmq",
        "--spring.rabbitmq.port=5672",
        "--spring.rabbitmq.username=" + env_required("P0V_RABBIT_USER"),
        "--spring.rabbitmq.password=" + env_required("P0V_RABBIT_PASSWORD"),
        f"--spring.rabbitmq.virtual-host={VHOST}",
        "--seckill.rate-limit.enabled=false",
        *extra,
    ]


def stop_app() -> None:
    assert_world(require_app=False)
    info = docker_inspect("ve-p0vs2re-app")
    if info is None:
        BOUND.pop("ve-p0vs2re-app", None)
        return
    if "ve-p0vs2re-app" in BOUND and info["Id"] != BOUND["ve-p0vs2re-app"]:
        refuse(f"refusing to stop ve-p0vs2re-app: container ID drifted ({info['Id']!r} != {BOUND['ve-p0vs2re-app']!r})")
    labels = info["Config"].get("Labels") or {}
    if labels.get("p0v.run") != RUN_ID:
        refuse("refusing to stop an app container without this run label")
    verify_container_image("ve-p0vs2re-app", info)
    verify_container_network_and_mounts("ve-p0vs2re-app", info)
    mark_scene_mutated(f"stop_app:{info['Id'][:12]}")
    run(["docker", "rm", "-f", info["Id"]], check=True, timeout=60)
    BOUND.pop("ve-p0vs2re-app", None)


def start_app(version: str) -> dict:
    stop_app()
    if version == "baseline":
        ensure_index(False)
        jar = JARS / "baseline-86dbf35.jar"
        expect = 8
    else:
        ensure_index(True)
        jar = JARS / "p0-a3f5c490.jar"
        expect = 4
    if not jar.exists():
        refuse(f"missing JAR file: {jar}")
    host_jar_sha = sha256_file(jar)
    cmd = [
        "docker", "run", "-d",
        "--name", "ve-p0vs2re-app",
        "--network", ISOLATED_NETWORK,
        "--label", f"p0v.run={RUN_ID}",
        "-e", "TZ=Asia/Shanghai",
        "-e", "JAVA_TOOL_OPTIONS=-Duser.timezone=Asia/Shanghai",
        "-p", "127.0.0.1:18111:8081",
        "-v", f"{jar}:/app/app.jar:ro",
        ALLOWED["ve-p0vs2re-app"],
        *app_cmd(version),
    ]
    mark_scene_mutated(f"start_app:{version}")
    run(cmd, timeout=60)
    info = docker_inspect("ve-p0vs2re-app")
    if info is None or (info["Config"].get("Labels") or {}).get("p0v.run") != RUN_ID:
        refuse("app container failed identity check")
    img_meta = verify_container_image("ve-p0vs2re-app", info)
    net_mount_meta = verify_container_network_and_mounts("ve-p0vs2re-app", info)
    BOUND["ve-p0vs2re-app"] = info["Id"]

    # Verify in-container /app/app.jar hash matches host JAR byte-for-byte
    in_jar_sha = dexec("ve-p0vs2re-app", ["sha256sum", "/app/app.jar"], timeout=30).stdout.split()[0]
    if in_jar_sha != host_jar_sha:
        refuse(f"app jar hash mismatch host={host_jar_sha} vs container={in_jar_sha}")

    cmdline = info["Config"].get("Cmd") or []
    joined = " ".join(cmdline)
    if "rate-limit.enabled=false" not in joined:
        refuse("rate limit override missing")
    if version == "p0" and "batch-size=250" not in joined:
        refuse("P0 batch size not pinned")
    if version == "baseline" and "batch-size" in joined:
        refuse("baseline command unexpectedly sets batch-size")

    deadline = time.time() + 120
    ready = False
    while time.time() < deadline:
        if app_ready():
            ready = True
            break
        time.sleep(1)
    if not ready:
        logs = run(["docker", "logs", "ve-p0vs2re-app"], check=False)
        (Path(BATCH["logs"]) / f"app-{version}-fail.log").write_text(
            (logs.stderr or "") + "\n" + (logs.stdout or ""),
            encoding="utf-8",
        )
        hold_scene("app failed to listen on 18111", {"version": version})

    q = {}
    for _ in range(30):
        q = queue_state()
        if q.get("consumers") == expect:
            break
        time.sleep(1)
    pid = docker_inspect("ve-p0vs2re-app")["State"]["Pid"]
    top = run(["docker", "top", "ve-p0vs2re-app"], check=False).stdout
    # Redact password args before saving cmdline metadata
    redacted_cmd = [
        re.sub(r"(password=)[^\s]+", r"\1<REDACTED>", arg, flags=re.IGNORECASE)
        for arg in cmdline
    ]
    meta = {
        "version": version,
        "container_id": BOUND["ve-p0vs2re-app"],
        "image": img_meta,
        "network_and_mounts": net_mount_meta,
        "jar_host_sha256": host_jar_sha,
        "jar_container_sha256": in_jar_sha,
        "host_pid": pid,
        "consumers": q.get("consumers"),
        "expected_consumers": expect,
        "cmd_redacted": redacted_cmd,
        "top": top,
    }
    write_json(Path(BATCH["logs"]) / f"app-{version}-start.json", meta)
    if q.get("consumers") != expect:
        hold_scene("consumer count mismatch", meta)
    print(f"[app] {version} pid={pid} consumers={q.get('consumers')} jar_sha256={host_jar_sha[:12]}", flush=True)
    return meta


def bucket_plan(scenario: str, stock: int) -> list[int]:
    if scenario == "unique":
        base, rem = divmod(stock, BUCKETS)
        return [base + (1 if i < rem else 0) for i in range(BUCKETS)]
    hot_share = 0.8 if scenario == "hot-bucket" else 0.0
    hot = int(stock * hot_share)
    rest = stock - hot
    others = [rest // (BUCKETS - 1)] * (BUCKETS - 1)
    for i in range(rest % (BUCKETS - 1)):
        others[i] += 1
    return [hot, *others]


def reset_state(
    stock: int,
    buckets: list[int],
    expire_seconds: int = 86400,
    check_sum: bool = True,
    redis_stock: int | None = None,
) -> None:
    """Reset synthetic DB/Redis state after verifying all 6 queues are already empty.

    Never purges queues. If any business, retry, or DLQ queue is non-empty,
    preserves the scene and halts with SCENE_HOLD.
    """
    if check_sum and sum(buckets) != stock:
        refuse("bucket plan does not sum to stock")
    assert_all_queues_empty("before_reset")
    check_db_clean_and_idle("before_reset", require_zero_pending_outbox=True)
    mark_scene_mutated("reset_state")
    sql("TRUNCATE TABLE tb_voucher_order", mutate=True)
    sql("TRUNCATE TABLE tb_mq_consume_log", mutate=True)
    sql("TRUNCATE TABLE tb_local_message", mutate=True)
    sql("TRUNCATE TABLE p0v_http_ok", mutate=True)
    sql("TRUNCATE TABLE p0v_uncertain_user", mutate=True)
    values = ",".join(f"(1,{i},{buckets[i]})" for i in range(BUCKETS))
    sql(
        "START TRANSACTION;"
        "DELETE FROM tb_voucher_stock_bucket WHERE voucher_id=1;"
        f"UPDATE tb_voucher SET stock_bucket_count={BUCKETS}, stock=0, status=1, "
        "begin_time='2020-01-01 00:00:00', end_time='2099-12-31 23:59:59', "
        f"expire_seconds={expire_seconds} WHERE id=1;"
        f"INSERT INTO tb_voucher_stock_bucket(voucher_id,bucket_id,stock) VALUES {values};"
        "COMMIT;",
        mutate=True,
    )
    redis("DEL", "seckill:stock:1", "seckill:order:1", "seckill:refund:1")
    redis("SET", "seckill:stock:1", str(stock if redis_stock is None else redis_stock))
    keys = redis("--scan", "--pattern", "rate:seckill:*")
    if keys:
        redis("DEL", *keys.split())


def hist_pct(pairs, p):
    total = sum(c for _, c in pairs)
    if not total:
        return None
    idx = (total * p) // 100
    cum = 0
    for v, c in pairs:
        cum += c
        if cum > idx:
            return round(v / 1000, 2)
    return round(pairs[-1][0] / 1000, 2)


def merge_hist(parts):
    acc = {}
    for pairs in parts:
        for v, c in pairs:
            acc[v] = acc.get(v, 0) + c
    return sorted(acc.items())


def is_error_cat(cat: str) -> bool:
    return cat in ERROR_CATS or cat.startswith("err_") or cat.startswith("http_")


def run_load(
    concurrency: int,
    amount: int,
    users: str,
    by_duration: bool,
    tag: str,
    ignore_conn_close: bool = False,
) -> dict:
    if concurrency <= 64:
        parts = [concurrency]
    else:
        n = 4
        base, rem = divmod(concurrency, n)
        parts = [base + (1 if i < rem else 0) for i in range(n)]
    out_dir = Path(BATCH["ledgers"]) / tag
    if out_dir.exists():
        refuse(f"ledger directory already exists: {out_dir}")
    out_dir.mkdir(parents=True, exist_ok=False)
    rel_out_dir = out_dir.relative_to(RUN).as_posix()
    procs = []
    for i, conc in enumerate(parts):
        if conc <= 0:
            continue
        assert_world(require_app=True)
        if docker_inspect("ve-p0vs2re-probe")["Id"] != BOUND["ve-p0vs2re-probe"]:
            refuse("probe identity drifted before load")
        cmd = [
            "docker", "exec",
            "-e", "TARGET_HOST=ve-p0vs2re-app",
            "-e", "TARGET_PORT=8081",
            "-e", f"LOAD_PROC_ID={i}",
            "ve-p0vs2re-probe",
            "python", "/work/load_ids.py", str(conc), str(amount),
            "--users=" + users,
            "--proc-id=" + str(i),
            "--ids-out", f"/work/{rel_out_dir}/ids-{i}.txt",
            "--uncertain-out", f"/work/{rel_out_dir}/unc-{i}.txt",
        ]
        if by_duration:
            cmd.append("--duration")
        if ignore_conn_close:
            cmd.append("--ignore-conn-close")
        mark_scene_mutated(f"run_load:{tag}")
        procs.append(subprocess.Popen(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            encoding="utf-8", errors="replace",
        ))
    reports = []
    timeout_sec = amount + 600 if by_duration else 600
    for idx, proc in enumerate(procs):
        try:
            out, err = proc.communicate(timeout=timeout_sec)
        except (KeyboardInterrupt, SignalInterrupt):
            for p_rem in procs:
                if p_rem.poll() is None:
                    try:
                        p_rem.kill()
                    except Exception:
                        pass
            for p_rem in procs:
                try:
                    p_rem.wait(timeout=10)
                except Exception:
                    pass
            raise
        except subprocess.TimeoutExpired as exc:
            for p_rem in procs:
                if p_rem.poll() is None:
                    try:
                        p_rem.kill()
                    except Exception:
                        pass
            for p_rem in procs:
                try:
                    p_rem.wait(timeout=10)
                except Exception:
                    pass
            partial_out = (exc.stdout or "")[-2000:] if isinstance(exc.stdout, str) else ""
            partial_err = (exc.stderr or "")[-2000:] if isinstance(exc.stderr, str) else ""
            hold_scene(
                f"load client timed out after {timeout_sec}s (proc={idx})",
                {"tag": tag, "proc_index": idx, "timeout_sec": timeout_sec, "out": partial_out, "err": partial_err},
                exit_code=EXIT_HOLD_OR_FAIL,
            )
        if proc.returncode != 0:
            for p_rem in procs:
                if p_rem.poll() is None:
                    try:
                        p_rem.kill()
                        p_rem.wait(timeout=10)
                    except Exception:
                        pass
            hold_scene("load client failed", {"tag": tag, "proc_index": idx, "code": proc.returncode, "err": err[-2000:], "out": out[-2000:]})
        json_lines = [ln for ln in out.splitlines() if ln.startswith("{")]
        if not json_lines:
            hold_scene("load client produced no JSON summary", {"tag": tag, "proc_index": idx, "out": out[-2000:], "err": err[-2000:]})
        reports.append(json.loads(json_lines[-1]))
    ids = []
    uncertain = []
    for i in range(len(procs)):
        idf = out_dir / f"ids-{i}.txt"
        unf = out_dir / f"unc-{i}.txt"
        if idf.exists():
            ids.extend([ln.strip() for ln in idf.read_text(encoding="utf-8").splitlines() if ln.strip()])
        if unf.exists():
            uncertain.extend([ln.strip() for ln in unf.read_text(encoding="utf-8").splitlines() if ln.strip()])
    cats = {}
    for rep in reports:
        for k, v in rep["cats"].items():
            cats[k] = cats.get(k, 0) + v
    error_breakdown = {k: v for k, v in sorted(cats.items()) if is_error_cat(k)}
    error_total = sum(error_breakdown.values())
    rate_limited_anomaly = cats.get("rate_limited", 0)
    duplicate_user_anomaly = cats.get("duplicate_user", 0)
    keepalive_reconnects = sum(int(r.get("keepalive_reconnects", 0)) for r in reports)
    respect_conn_close = all(bool(r.get("respect_conn_close", True)) for r in reports)
    elapsed = max(r["elapsed"] for r in reports)
    resp = merge_hist(
        (
            r["by_cat"].get("success", {}).get("hist", {}).get("resp")
            or r["by_cat"].get("success", {}).get("hist", {}).get("ttfb", [])
        )
        for r in reports
    )
    return {
        "cats": cats,
        "error_breakdown": error_breakdown,
        "error_total": error_total,
        "rate_limited_anomaly": rate_limited_anomaly,
        "duplicate_user_anomaly": duplicate_user_anomaly,
        "anomaly_total": error_total + rate_limited_anomaly + duplicate_user_anomaly,
        "keepalive_reconnects": keepalive_reconnects,
        "respect_conn_close": respect_conn_close,
        "elapsed": elapsed,
        "ids": ids,
        "uncertain": uncertain,
        "resp_p50": hist_pct(resp, 50),
        "resp_p99": hist_pct(resp, 99),
        "procs": len(procs),
        "ledger_dir": str(out_dir),
    }


def load_ids(ids: list[str], uncertain: list[str]) -> None:
    mark_scene_mutated("load_ids")
    sql("TRUNCATE TABLE p0v_http_ok", mutate=True)
    sql("TRUNCATE TABLE p0v_uncertain_user", mutate=True)
    chunk = 1000
    for i in range(0, len(ids), chunk):
        values = ",".join(f"({int(x)})" for x in ids[i:i + chunk])
        sql(f"INSERT IGNORE INTO p0v_http_ok(id) VALUES {values}", mutate=True)
    users = sorted({int(line.split("\t", 1)[0]) for line in uncertain if line.split("\t", 1)[0].isdigit()})
    for i in range(0, len(users), chunk):
        values = ",".join(f"({u})" for u in users[i:i + chunk])
        sql(f"INSERT IGNORE INTO p0v_uncertain_user(user_id) VALUES {values}", mutate=True)


def verify_redis_db_user_set(tag: str) -> dict:
    """Prove exact 1-to-1 user_id set equality between MySQL and Redis seckill:order:1."""
    db_text = sql("SELECT user_id FROM tb_voucher_order")
    db_users = {ln.strip() for ln in db_text.splitlines() if ln.strip()}
    redis_text = redis("SMEMBERS", "seckill:order:1")
    redis_users = {ln.strip() for ln in redis_text.splitlines() if ln.strip()}
    redis_only = sorted(redis_users - db_users)
    db_only = sorted(db_users - redis_users)
    ledger_dir = Path(BATCH["ledgers"]) / tag
    ledger_dir.mkdir(parents=True, exist_ok=True)
    if redis_only:
        (ledger_dir / "redis_only_users.txt").write_text("\n".join(redis_only) + "\n", encoding="utf-8")
    if db_only:
        (ledger_dir / "db_only_users.txt").write_text("\n".join(db_only) + "\n", encoding="utf-8")
    return {
        "db_distinct_users": len(db_users),
        "redis_order_set_members": len(redis_users),
        "redis_only_users_count": len(redis_only),
        "db_only_users_count": len(db_only),
        "redis_only_sample": redis_only[:10],
        "db_only_sample": db_only[:10],
        "exact_set_match": len(redis_only) == 0 and len(db_only) == 0,
    }


def verify_buckets_per_order(
    scenario: str,
    init_buckets: list[int],
    buckets_after: dict[int, int],
    orders: int,
) -> dict:
    """Per-order proof of preferred bucket, actual persisted bucket, and per-bucket stock delta."""
    dist_text = sql(
        "SELECT stock_bucket_id, COUNT(*) FROM tb_voucher_order "
        "GROUP BY stock_bucket_id ORDER BY stock_bucket_id"
    )
    orders_per_bucket = {i: 0 for i in range(BUCKETS)}
    invalid_bucket_rows = 0
    for line in dist_text.splitlines():
        parts = line.split("\t")
        if len(parts) >= 2 and parts[0].lstrip("-").isdigit() and parts[1].isdigit():
            b = int(parts[0])
            c = int(parts[1])
            if 0 <= b < BUCKETS:
                orders_per_bucket[b] = c
            else:
                invalid_bucket_rows += c

    preferred_hit_orders = sql_int(
        f"SELECT COUNT(*) FROM tb_voucher_order WHERE stock_bucket_id = MOD(user_id, {BUCKETS})"
    )
    fallback_orders = sql_int(
        f"SELECT COUNT(*) FROM tb_voucher_order WHERE stock_bucket_id != MOD(user_id, {BUCKETS})"
    )
    preferred_bucket0_violations = 0
    if scenario in ("hot-bucket", "fallback"):
        preferred_bucket0_violations = sql_int(
            f"SELECT COUNT(*) FROM tb_voucher_order WHERE MOD(user_id, {BUCKETS}) != 0"
        )

    per_bucket = {}
    all_buckets_conserved = (invalid_bucket_rows == 0)
    for b in range(BUCKETS):
        init_v = init_buckets[b]
        after_v = buckets_after.get(b, -1)
        delta_v = init_v - after_v
        ord_v = orders_per_bucket[b]
        ok = (after_v >= 0) and (delta_v == ord_v)
        if not ok:
            all_buckets_conserved = False
        per_bucket[str(b)] = {
            "init": init_v,
            "after": after_v,
            "stock_delta": delta_v,
            "orders_in_bucket": ord_v,
            "conserved": ok,
        }

    scenario_bucket_ok = all_buckets_conserved and (sum(orders_per_bucket.values()) == orders)
    if scenario == "hot-bucket":
        scenario_bucket_ok = (
            scenario_bucket_ok
            and preferred_bucket0_violations == 0
            and orders_per_bucket[0] == orders
            and preferred_hit_orders == orders
            and fallback_orders == 0
        )
    elif scenario == "fallback":
        scenario_bucket_ok = (
            scenario_bucket_ok
            and preferred_bucket0_violations == 0
            and orders_per_bucket[0] == 0
            and buckets_after.get(0, -1) == 0
            and fallback_orders == orders
            and preferred_hit_orders == 0
        )

    return {
        "evidence_level": "direct_per_order_sql_proof",
        "scenario": scenario,
        "preferred_bucket_formula": f"MOD(user_id, {BUCKETS})",
        "preferred_bucket0_violations": preferred_bucket0_violations,
        "preferred_hit_orders": preferred_hit_orders,
        "fallback_orders": fallback_orders,
        "invalid_bucket_rows": invalid_bucket_rows,
        "all_buckets_conserved": all_buckets_conserved,
        "scenario_bucket_ok": scenario_bucket_ok,
        "per_bucket": per_bucket,
    }


def inspect_fallback_path(
    version: str,
    scenario: str,
    round_start_iso: str,
    tag: str,
    commits: int,
    rollbacks: int,
    probe: int,
    orders: int,
    mq_before: dict,
    mq_after: dict,
    mq_redeliver_delta: int | None,
) -> dict:
    """Indirect evidence distinguishing batch SQL fallback from exception-driven per-order fallback.

    Note: Per-order bucket shift is directly proven by bucket_audit (SQL).
    This function provides indirect execution-path evidence (tx/rollback ratio, app logs,
    and RabbitMQ redeliver stats) without modifying business code or adding instrumentation.
    Missing logs (docker logs returncode != 0) or unavailable MQ stats NEVER pass as evidence.
    """
    proc = run(["docker", "logs", "--since", round_start_iso, "ve-p0vs2re-app"], check=False, timeout=30)
    app_log_read_ok = (proc.returncode == 0)
    combined = (proc.stdout or "") + "\n" + (proc.stderr or "")
    log_path = Path(BATCH["logs"]) / f"{tag}-app.log"
    log_path.write_text(combined, encoding="utf-8")

    lines = [ln for ln in combined.splitlines() if ln.strip()]
    warn_lines = [ln for ln in lines if " WARN " in ln]
    error_lines = [ln for ln in lines if " ERROR " in ln]
    # Grounded in pinned P0 OrderCreateConsumer.java L144-153 & L353-364:
    # - Healthy P0 bucket fallback tries executeFastBatchTx (1 expected rollback per batch on
    #   StockExhaustedException) then succeeds in executeBucketFallbackBatchTx (1 batch commit).
    # - Exception-driven single-order fallback logs literal "批量落库回退至逐单处理" or retry/DLQ warnings.
    single_fallback_re = re.compile(
        r"(批量落库回退至逐单处理|异步下单异常|异步下单再次异常|异步下单达到最大重试次数|Deadlock)",
        re.IGNORECASE,
    )
    single_fallback_hits = [ln for ln in lines if single_fallback_re.search(ln)]
    tx_per_order_approx = round(max(commits - probe, 0) / orders, 4) if orders else None
    rollback_per_order_approx = round(max(rollbacks, 0) / orders, 4) if orders else None

    # Evaluate MQ stats availability & monotonic continuity strictly:
    # - Both before & after MUST have error=None, stats_present=True, and integer publish & ack.
    # - Counter reset (publish/ack/redeliver decreased) or redeliver field disappearing
    #   (present before, absent after) is NEVER treated as zero; marked INCONCLUSIVE.
    # - Only two cases support indirect zero-redeliver evidence:
    #   (a) Both before & after have integer redeliver and delta == 0 (with non-decreasing publish/ack);
    #   (b) Both before & after have complete message_stats (non-decreasing publish, ack_delta > 0 when orders > 0)
    #       AND both before & after omit the `redeliver` key consistently on the same zero-redeliver broker.
    mq_before_stats_ok = (
        isinstance(mq_before, dict)
        and not mq_before.get("error")
        and bool(mq_before.get("stats_present"))
        and isinstance(mq_before.get("publish"), int)
        and isinstance(mq_before.get("ack"), int)
    )
    mq_after_stats_ok = (
        isinstance(mq_after, dict)
        and not mq_after.get("error")
        and bool(mq_after.get("stats_present"))
        and isinstance(mq_after.get("publish"), int)
        and isinstance(mq_after.get("ack"), int)
    )
    mq_redeliver_before_present = bool(mq_before.get("redeliver_field_present")) if isinstance(mq_before, dict) else False
    mq_redeliver_after_present = bool(mq_after.get("redeliver_field_present")) if isinstance(mq_after, dict) else False
    mq_redeliver_before_val = mq_before.get("redeliver") if isinstance(mq_before, dict) else None
    mq_redeliver_after_val = mq_after.get("redeliver") if isinstance(mq_after, dict) else None

    if not (mq_before_stats_ok and mq_after_stats_ok):
        mq_redeliver_status = "unavailable_insufficient_stats"
        mq_redeliver_zero_ok = False
    else:
        pub_delta = mq_after["publish"] - mq_before["publish"]
        ack_delta = mq_after["ack"] - mq_before["ack"]
        if pub_delta < 0 or ack_delta < 0 or (orders > 0 and ack_delta == 0):
            mq_redeliver_status = "counter_reset_or_inconsistent_stats"
            mq_redeliver_zero_ok = False
        elif mq_redeliver_before_present and mq_redeliver_after_present:
            if isinstance(mq_redeliver_before_val, int) and isinstance(mq_redeliver_after_val, int):
                delta = mq_redeliver_after_val - mq_redeliver_before_val
                if delta < 0:
                    mq_redeliver_status = "redeliver_counter_reset"
                    mq_redeliver_zero_ok = False
                elif delta == 0:
                    mq_redeliver_status = "observed_zero_delta"
                    mq_redeliver_zero_ok = True
                else:
                    mq_redeliver_status = "observed_positive_redeliver"
                    mq_redeliver_zero_ok = False
            else:
                mq_redeliver_status = "invalid_redeliver_type"
                mq_redeliver_zero_ok = False
        elif (not mq_redeliver_before_present) and (not mq_redeliver_after_present):
            if mq_redeliver_before_val is None and mq_redeliver_after_val is None:
                mq_redeliver_status = "consistent_absent_both_before_and_after"
                mq_redeliver_zero_ok = True
            else:
                mq_redeliver_status = "inconsistent_absent_flag"
                mq_redeliver_zero_ok = False
        elif mq_redeliver_before_present and not mq_redeliver_after_present:
            mq_redeliver_status = "redeliver_field_disappeared_or_reset"
            mq_redeliver_zero_ok = False
        else:
            # Absent before, present after: cannot assume zero unless explicitly checked;
            # positive after value is caught as redeliver, zero after value is still ambiguous transition.
            mq_redeliver_status = "redeliver_field_appeared_after"
            mq_redeliver_zero_ok = False

    if version != "p0":
        path_class = "baseline_single_row"
    elif orders == 0:
        path_class = "no_orders"
    elif not app_log_read_ok:
        path_class = "inconclusive_log_read_failed"
    elif (
        len(single_fallback_hits) > 0
        or len(error_lines) > 0
        or (tx_per_order_approx is not None and tx_per_order_approx >= 0.5)
        or (rollback_per_order_approx is not None and rollback_per_order_approx >= 0.5)
        or (isinstance(mq_redeliver_delta, int) and mq_redeliver_delta > 0)
        or (isinstance(mq_redeliver_after_val, int) and mq_redeliver_after_val > 0 and mq_redeliver_delta is None)
    ):
        path_class = "exception_single_fallback_detected"
    elif not mq_redeliver_zero_ok:
        path_class = "inconclusive_mq_stats_unavailable"
    elif (
        scenario == "fallback"
        and len(single_fallback_hits) == 0
        and len(error_lines) == 0
        and mq_redeliver_zero_ok
        and (tx_per_order_approx is not None and tx_per_order_approx < 0.25)
        and (rollback_per_order_approx is not None and rollback_per_order_approx < 0.25)
    ):
        path_class = "batch_fallback_path"
    elif (
        rollbacks == 0
        and len(error_lines) == 0
        and len(single_fallback_hits) == 0
        and mq_redeliver_zero_ok
        and (tx_per_order_approx is not None and tx_per_order_approx < 0.25)
    ):
        path_class = "batch_fast_path"
    else:
        path_class = "inconclusive_review_required"

    return {
        "evidence_level": "indirect_tx_log_mq_inference",
        "execution_path": path_class,
        "indirect_batch_path_consistent": (
            (path_class == "batch_fallback_path")
            if (version == "p0" and scenario == "fallback")
            else None
        ),
        "tx_commit_delta": commits,
        "tx_rollback_delta": rollbacks,
        "tx_per_order_approx": tx_per_order_approx,
        "rollback_per_order_approx": rollback_per_order_approx,
        "tx_per_order_note": "approximate indirect metric: (Com_commit delta - harness probe_statements) / orders_persisted; includes background/pool commits",
        "mq_redeliver_delta": mq_redeliver_delta,
        "mq_redeliver_status": mq_redeliver_status,
        "app_log_read_ok": app_log_read_ok,
        "app_log_returncode": proc.returncode,
        "app_log_file": str(log_path.relative_to(RUN)),
        "app_log_warn_count": len(warn_lines),
        "app_log_error_count": len(error_lines),
        "app_log_single_fallback_hits": len(single_fallback_hits),
        "app_log_single_fallback_samples": single_fallback_hits[:10],
    }


def reconcile(stock: int, ids: list[str], uncertain: list[str], tag: str, http_success: int) -> dict:
    dup_ids = len(ids) - len(set(ids))
    load_ids(ids, uncertain)
    missing = sql_int(
        "SELECT COUNT(*) FROM p0v_http_ok h LEFT JOIN tb_voucher_order o ON o.id=h.id WHERE o.id IS NULL"
    )
    orders = sql_int("SELECT COUNT(*) FROM tb_voucher_order")
    dup_pairs = sql_int(
        "SELECT COUNT(*) FROM (SELECT user_id, voucher_id FROM tb_voucher_order "
        "GROUP BY user_id, voucher_id HAVING COUNT(*)>1) t"
    )
    negative = sql_int("SELECT COUNT(*) FROM tb_voucher_stock_bucket WHERE voucher_id=1 AND stock<0")
    db_stock = sql_int("SELECT COALESCE(SUM(stock),0) FROM tb_voucher_stock_bucket WHERE voucher_id=1")
    redis_stock = int(redis("GET", "seckill:stock:1") or 0)
    redis_users = int(redis("SCARD", "seckill:order:1") or 0)
    redis_refund_set = int(redis("SCARD", "seckill:refund:1") or 0)
    extra = sql_int(
        "SELECT COUNT(*) FROM tb_voucher_order o LEFT JOIN p0v_http_ok h ON h.id=o.id WHERE h.id IS NULL"
    )
    extra_unknown = sql_int(
        "SELECT COUNT(*) FROM tb_voucher_order o "
        "LEFT JOIN p0v_http_ok h ON h.id=o.id "
        "LEFT JOIN p0v_uncertain_user u ON u.user_id=o.user_id "
        "WHERE h.id IS NULL AND u.user_id IS NULL"
    )
    user_set_audit = verify_redis_db_user_set(tag)
    success_matches_ids = (http_success == len(ids) == len(set(ids)))
    return {
        "http_success_count": http_success,
        "confirmed_ids": len(ids),
        "unique_confirmed_ids": len(set(ids)),
        "success_matches_confirmed_ids": success_matches_ids,
        "duplicate_confirmed_ids": dup_ids,
        "uncertain_responses": len(uncertain),
        "missing_confirmed": missing,
        "orders": orders,
        "extra_orders": extra,
        "extra_orders_not_uncertain": extra_unknown,
        "duplicate_pairs": dup_pairs,
        "negative_buckets": negative,
        "db_stock": db_stock,
        "redis_stock": redis_stock,
        "redis_users": redis_users,
        "redis_refund_set": redis_refund_set,
        "redis_db_user_set": user_set_audit,
        "db_stock_conserved": db_stock == stock - orders and negative == 0 and orders <= stock,
        "redis_stock_conserved": redis_stock == stock - redis_users and redis_stock >= 0,
        "stock_conserved": (
            db_stock == stock - orders
            and redis_stock == db_stock
            and negative == 0
            and orders <= stock
            and user_set_audit["exact_set_match"]
            and redis_refund_set == 0
        ),
        "confirmed_persisted": missing == 0 and dup_ids == 0 and dup_pairs == 0 and success_matches_ids,
    }


def status_map() -> dict:
    text = sql(
        "SHOW GLOBAL STATUS WHERE Variable_name IN ("
        "'Com_commit','Com_rollback','Innodb_row_lock_waits','Innodb_row_lock_time',"
        "'Innodb_row_lock_time_max','Innodb_log_writes','Innodb_os_log_fsyncs',"
        "'Innodb_buffer_pool_reads','Innodb_buffer_pool_read_requests',"
        "'Threads_running','Threads_connected'"
        ")"
    )
    out = {}
    for line in text.splitlines():
        k, v = line.split("\t")[:2]
        out[k] = int(float(v))
    dead = sql("SELECT COUNT FROM information_schema.INNODB_METRICS WHERE NAME='lock_deadlocks'")
    out["lock_deadlocks"] = int(dead or 0)
    return out


def cgroup_io() -> tuple[int, int, int, int]:
    text = dexec("ve-p0vs2re-mysql", ["sh", "-c", "cat /sys/fs/cgroup/io.stat"]).stdout
    wbytes = wios = rbytes = rios = 0
    for line in text.splitlines():
        for kv in line.split()[1:]:
            k, _, v = kv.partition("=")
            if k == "wbytes":
                wbytes += int(v)
            elif k == "wios":
                wios += int(v)
            elif k == "rbytes":
                rbytes += int(v)
            elif k == "rios":
                rios += int(v)
    return wbytes, wios, rbytes, rios


def cgroup_cpu() -> int | None:
    text = dexec("ve-p0vs2re-mysql", ["sh", "-c", "cat /sys/fs/cgroup/cpu.stat"]).stdout
    for line in text.splitlines():
        if line.startswith("usage_usec"):
            return int(line.split()[1])
    return None


def sample_stats() -> list[str]:
    proc = run(
        [
            "docker", "stats", "--no-stream", "--format",
            "{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}\t{{.NetIO}}\t{{.BlockIO}}\t{{.PIDs}}",
            "ve-p0vs2re-mysql", "ve-p0vs2re-redis", "ve-p0vs2re-mq", "ve-p0vs2re-app",
        ],
        check=False, timeout=30,
    )
    return [ln for ln in proc.stdout.splitlines() if ln.startswith("ve-p0vs2re-")]


def jvm_metrics_snapshot() -> tuple[dict, list[str]]:
    metrics: dict = {}
    unavailable: list[str] = []
    try:
        proc = dexec(
            "ve-p0vs2re-app",
            ["sh", "-c", "grep -E '^(VmRSS|VmSize|Threads):' /proc/1/status"],
            timeout=10,
            check=False,
        )
        if proc.returncode == 0:
            for line in proc.stdout.splitlines():
                if ":" in line:
                    k, v = line.split(":", 1)
                    metrics[f"proc_{k.strip().lower()}"] = v.strip()
    except Exception as exc:
        unavailable.append(f"app_proc_status ({exc})")

    probe_script = (
        "import urllib.request, sys\n"
        "try:\n"
        "    data = urllib.request.urlopen('http://ve-p0vs2re-app:8081/actuator/prometheus', timeout=2).read().decode('utf-8','replace')\n"
        "    print(data)\n"
        "except Exception as e:\n"
        "    sys.stderr.write(str(e))\n"
        "    raise SystemExit(1)\n"
    )
    proc = dexec("ve-p0vs2re-probe", ["python", "-c", probe_script], timeout=10, check=False)
    if proc.returncode != 0 or not proc.stdout.strip():
        unavailable.append("actuator_prometheus (not exposed or unreachable on ve-p0vs2re-app:8081)")
        return metrics, unavailable

    wanted_prefixes = (
        "jvm_memory_used_bytes{area=\"heap\"",
        "jvm_gc_pause_seconds_count",
        "jvm_gc_pause_seconds_sum",
        "jvm_gc_pause_seconds_max",
        "jvm_threads_live_threads",
        "hikaricp_connections_active",
        "hikaricp_connections_pending",
        "tomcat_threads_busy_threads",
        "tomcat_threads_current_threads",
    )
    prom: dict[str, float] = {}
    for line in proc.stdout.splitlines():
        if not line or line.startswith("#"):
            continue
        if any(line.startswith(p) for p in wanted_prefixes):
            parts = line.rsplit(" ", 1)
            if len(parts) == 2:
                try:
                    prom[parts[0]] = float(parts[1])
                except ValueError:
                    pass
    metrics["actuator_prometheus"] = prom
    return metrics, unavailable


def drain(initial_orders: int | None = None, cap=DRAIN_CAP) -> tuple[float, float, bool]:
    """Poll all 6 queues and MySQL order count until idle & stable for 3 checks (~1s resolution)."""
    start = time.time()
    last = initial_orders if initial_orders is not None else -1
    stable = 0
    last_change = start
    had_new_orders = False
    while time.time() - start < cap:
        states = all_queues_state()
        all_idle, _ = queues_empty_check(states)
        cnt = sql_int("SELECT COUNT(*) FROM tb_voucher_order")
        if cnt == last and all_idle:
            stable += 1
            if stable >= 3:
                verify_sec = max(time.time() - start, 0.0)
                drain_sec = max(last_change - start, 0.0) if had_new_orders else 0.0
                return drain_sec, verify_sec, False
        else:
            if cnt != last:
                if last != -1:
                    had_new_orders = True
                last_change = time.time()
            stable, last = 0, cnt
        time.sleep(1)
    elapsed = time.time() - start
    return elapsed, elapsed, True


def measure(
    version: str,
    scenario: str,
    conc: int,
    seconds: int,
    stock: int,
    tag: str,
    ignore_conn_close: bool = False,
) -> dict:
    users = "unique" if scenario == "unique" else "same-bucket"
    init_buckets = bucket_plan(scenario, stock)
    reset_state(stock, init_buckets)
    ensure_deadlock_metric_enabled()

    series = []
    stats = []
    stop = threading.Event()

    def sampler():
        while not stop.is_set():
            q = queue_state()
            q["t"] = round(time.time(), 3)
            series.append(q)
            if len(series) % 3 == 1:
                stats.extend(sample_stats())
            stop.wait(1)

    threading.Thread(target=sampler, daemon=True).start()
    round_start_iso = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    before = status_map()
    redis_before = redis_info_snapshot()
    mq_before = queue_state()
    io0 = cgroup_io()
    cpu0 = cgroup_cpu()
    PROBE["n"] = 0
    PROBE["on"] = True
    t0 = time.time()
    load = run_load(conc, seconds, users, True, tag, ignore_conn_close=ignore_conn_close)
    inject = time.time() - t0
    orders_mid = sql_int("SELECT COUNT(*) FROM tb_voucher_order")
    drain_sec, drain_verify_sec, capped = drain(initial_orders=orders_mid)
    PROBE["on"] = False
    stop.set()

    after = status_map()
    redis_after = redis_info_snapshot()
    queues_after = all_queues_state()
    all_queues_empty, queue_issues = queues_empty_check(queues_after)
    mq_after = queues_after.get("order.create.queue", {})
    dlq_raw = queues_after.get("order.dlq.queue", {}).get("messages")
    dlq_after = dlq_raw if isinstance(dlq_raw, int) and not isinstance(dlq_raw, bool) else -1
    jvm_snap, jvm_unavail = jvm_metrics_snapshot()
    io1 = cgroup_io()
    cpu1 = cgroup_cpu()

    http_success = load["cats"].get("success", 0)
    recon = reconcile(stock, load["ids"], load["uncertain"], tag, http_success)
    buckets_after = bucket_stocks_map()
    orders = recon["orders"]
    bucket_audit = verify_buckets_per_order(scenario, init_buckets, buckets_after, orders)
    consume_log_rows = sql_int("SELECT COUNT(*) FROM tb_mq_consume_log")
    local_msg_rows = sql_int("SELECT COUNT(*) FROM tb_local_message")

    drain_orders = max(orders - orders_mid, 0)
    end_to_end_sec = inject + drain_sec
    end_to_end_with_verify_sec = inject + drain_verify_sec
    total_requests = sum(load["cats"].values())
    error_total = load["error_total"]
    rate_limited_anomaly = load["rate_limited_anomaly"]
    duplicate_user_anomaly = load["duplicate_user_anomaly"]
    anomaly_total = load["anomaly_total"]
    anomaly_rate = round(anomaly_total / total_requests, 6) if total_requests else 0.0
    sold_out_count = load["cats"].get("sold_out", 0)
    commits = after["Com_commit"] - before["Com_commit"]
    rollbacks = after["Com_rollback"] - before["Com_rollback"]
    deadlocks_delta = after["lock_deadlocks"] - before["lock_deadlocks"]
    probe = PROBE["n"]
    mq_stats_delta = {
        k: (mq_after[k] - mq_before[k])
        if isinstance(mq_before.get(k), int) and isinstance(mq_after.get(k), int)
        else None
        for k in ("publish", "deliver_get", "ack", "redeliver")
    }
    fallback_path_evidence = inspect_fallback_path(
        version, scenario, round_start_iso, tag,
        commits, rollbacks, probe, orders, mq_before, mq_after, mq_stats_delta.get("redeliver"),
    )
    redis_cmd_delta = None
    if isinstance(redis_before.get("total_commands_processed"), int) and isinstance(redis_after.get("total_commands_processed"), int):
        redis_cmd_delta = redis_after["total_commands_processed"] - redis_before["total_commands_processed"]

    drain_capped = capped or drain_sec > SLOW_DRAIN_SEC
    positive_sample_ok = (orders > 0 and http_success > 0 and recon["confirmed_ids"] > 0)

    failure_reasons = []
    if not positive_sample_ok:
        failure_reasons.append("zero_orders_or_no_confirmed_ids")
    if not recon["confirmed_persisted"]:
        failure_reasons.append("confirmed_persisted_failed")
    if not recon["stock_conserved"]:
        failure_reasons.append("stock_or_redis_db_set_not_conserved")
    if recon["extra_orders_not_uncertain"]:
        failure_reasons.append(f"extra_orders_not_uncertain={recon['extra_orders_not_uncertain']}")
    if recon["negative_buckets"]:
        failure_reasons.append(f"negative_buckets={recon['negative_buckets']}")
    if recon["duplicate_pairs"]:
        failure_reasons.append(f"duplicate_pairs={recon['duplicate_pairs']}")
    if not bucket_audit["scenario_bucket_ok"]:
        failure_reasons.append("per_order_bucket_audit_failed")
    if not all_queues_empty:
        failure_reasons.append(f"queues_non_empty={queue_issues}")
    if deadlocks_delta != 0:
        failure_reasons.append(f"deadlocks_delta={deadlocks_delta}")
    if rate_limited_anomaly > 0:
        failure_reasons.append(f"rate_limited_anomaly_under_disabled_limiter={rate_limited_anomaly}")
    if duplicate_user_anomaly > 0:
        failure_reasons.append(f"duplicate_user_anomaly_under_unique_users={duplicate_user_anomaly}")
    if drain_capped:
        failure_reasons.append(f"drain_capped (drain_sec={drain_sec:.2f}s, capped={capped})")
    if total_requests and anomaly_rate > 0.02:
        failure_reasons.append(f"anomaly_rate_exceeded={anomaly_rate:.6f} > 0.02")
    if sold_out_count > 0:
        failure_reasons.append(f"stock_bound_sold_out={sold_out_count}")
    if version == "p0" and scenario == "fallback" and fallback_path_evidence["indirect_batch_path_consistent"] is not True:
        failure_reasons.append(f"fallback_indirect_path_not_batch={fallback_path_evidence['execution_path']}")

    if not positive_sample_ok:
        verdict = "INVALID"
    elif failure_reasons:
        verdict = "FAIL"
    else:
        verdict = "PASS"

    report = {
        "batch_id": str(BATCH.get("id", "")),
        "verdict": verdict,
        "failure_reasons": failure_reasons,
        "version": version,
        "scenario": scenario,
        "concurrency": conc,
        "seconds": seconds,
        "stock": stock,
        "respect_conn_close": load["respect_conn_close"],
        "keepalive_reconnects": load["keepalive_reconnects"],
        "inject_sec": round(inject, 2),
        "drain_sec": round(drain_sec, 2),
        "drain_sec_is_estimate": True,
        "drain_timing_note": "Estimated via 1s polling of all 6 RabbitMQ queues and MySQL order count (~1s resolution, not sub-second exact).",
        "drain_verify_sec": round(drain_verify_sec, 2),
        "end_to_end_sec": round(end_to_end_sec, 2),
        "end_to_end_with_verify_sec": round(end_to_end_with_verify_sec, 2),
        "drain_capped": drain_capped,
        "multiplier_comparable": not drain_capped,
        "comparison_note": (
            "drain_capped; throughput/multiplier cannot be compared against uncapped runs"
            if drain_capped else None
        ),
        "total_requests": total_requests,
        "http_cats": load["cats"],
        "error_total": error_total,
        "error_rate": round(error_total / total_requests, 6) if total_requests else 0.0,
        "error_breakdown": load["error_breakdown"],
        "rate_limited_anomaly": rate_limited_anomaly,
        "duplicate_user_anomaly": duplicate_user_anomaly,
        "anomaly_total": anomaly_total,
        "anomaly_rate": anomaly_rate,
        "entry_success_qps": round(http_success / inject, 2) if inject else 0,
        "orders_at_inject_end": orders_mid,
        "orders_persisted": orders,
        "drain_orders": drain_orders,
        "persisted_tps": round(orders / end_to_end_sec, 2) if end_to_end_sec else 0,
        "persisted_tps_including_verify": round(orders / end_to_end_with_verify_sec, 2) if end_to_end_with_verify_sec else 0,
        "drain_only_tps": round(drain_orders / drain_sec, 2) if (drain_orders > 0 and drain_sec > 0) else None,
        "latency_metric": "full_response_ms",
        "resp_p50_ms": load["resp_p50"],
        "resp_p99_ms": load["resp_p99"],
        "denominators": {
            "entry_success_qps": "http_cats.success / inject_sec",
            "persisted_tps": "orders_persisted / (inject_sec + drain_sec) [drain_sec is 1s-polling estimate]",
            "persisted_tps_including_verify": "orders_persisted / (inject_sec + drain_verify_sec)",
            "drain_only_tps": "drain_orders / drain_sec (null when drain_orders == 0)",
            "error_rate": "error_total / total_requests (includes err_*, http_*, http_503, success_no_id, uncertain_body, unclassified_200)",
            "anomaly_rate": "(error_total + rate_limited_anomaly + duplicate_user_anomaly) / total_requests",
        },
        "client_procs": load["procs"],
        "mq_ready_max": max((p["ready"] for p in series if isinstance(p.get("ready"), int)), default=0),
        "mq_unacked_max": max((p["unacked"] for p in series if isinstance(p.get("unacked"), int)), default=0),
        "mq_dlq_messages": dlq_after,
        "mq_all_queues_empty": all_queues_empty,
        "mq_queues_after": queues_after,
        "mq_stats_delta": mq_stats_delta,
        "tx_commit_delta": commits,
        "tx_rollback_delta": rollbacks,
        "probe_statements": probe,
        "tx_per_order_approx": fallback_path_evidence["tx_per_order_approx"],
        "tx_per_order_note": fallback_path_evidence["tx_per_order_note"],
        "fallback_path_evidence": fallback_path_evidence,
        "row_lock_waits": after["Innodb_row_lock_waits"] - before["Innodb_row_lock_waits"],
        "row_lock_time_ms": after["Innodb_row_lock_time"] - before["Innodb_row_lock_time"],
        "row_lock_time_max_ms": after.get("Innodb_row_lock_time_max"),
        "innodb_log_writes_delta": after.get("Innodb_log_writes", 0) - before.get("Innodb_log_writes", 0),
        "innodb_os_log_fsyncs_delta": after.get("Innodb_os_log_fsyncs", 0) - before.get("Innodb_os_log_fsyncs", 0),
        "innodb_bp_reads_delta": after.get("Innodb_buffer_pool_reads", 0) - before.get("Innodb_buffer_pool_reads", 0),
        "innodb_bp_read_requests_delta": after.get("Innodb_buffer_pool_read_requests", 0) - before.get("Innodb_buffer_pool_read_requests", 0),
        "mysql_threads_running_end": after.get("Threads_running"),
        "mysql_threads_connected_end": after.get("Threads_connected"),
        "deadlocks_delta": deadlocks_delta,
        "io_write_mb": round((io1[0] - io0[0]) / 1048576, 2),
        "io_write_ops": io1[1] - io0[1],
        "io_read_mb": round((io1[2] - io0[2]) / 1048576, 2),
        "io_read_ops": io1[3] - io0[3],
        "mysql_cpu_ms": round((cpu1 - cpu0) / 1000, 1) if cpu0 is not None and cpu1 is not None else None,
        "redis_metrics": {
            "commands_delta": redis_cmd_delta,
            "used_memory_end": redis_after.get("used_memory"),
            "used_memory_peak": redis_after.get("used_memory_peak"),
            "evicted_keys_end": redis_after.get("evicted_keys"),
            "rejected_connections_end": redis_after.get("rejected_connections"),
        },
        "jvm_metrics": jvm_snap,
        "unavailable_metrics": [*ALWAYS_UNAVAILABLE_METRICS, *jvm_unavail],
        "bucket_audit": bucket_audit,
        "bucket0_deducted": init_buckets[0] - buckets_after.get(0, 0),
        "consume_log_rows": consume_log_rows,
        "local_msg_rows": local_msg_rows,
        "docker_stats": stats[-16:],
        "reconcile": recon,
        "queue_samples_tail": series[-5:],
        "consistency": "match" if verdict == "PASS" else ("invalid" if verdict == "INVALID" else "mismatch"),
    }
    if verdict == "INVALID":
        write_json(Path(BATCH["results"]) / f"{tag}-invalid.json", report)
        hold_scene("invalid round (zero orders or no confirmed IDs)", {"tag": tag, "failure_reasons": failure_reasons}, exit_code=EXIT_INVALID)
    if verdict != "PASS":
        write_json(Path(BATCH["results"]) / f"{tag}-fail.json", report)
        hold_scene("round failed consistency/gate check", {"tag": tag, "failure_reasons": failure_reasons}, exit_code=EXIT_HOLD_OR_FAIL)
    return report


def run_single_scenario(
    version: str,
    scenario: str,
    conc: int,
    reps: int = OFFICIAL_REPS,
    seconds: int = OFFICIAL_SECONDS,
    ignore_conn_close: bool = False,
) -> int:
    if version not in ("baseline", "p0"):
        refuse(f"unknown version {version!r}; expected 'baseline' or 'p0'")
    if scenario not in ("unique", "hot-bucket", "fallback"):
        refuse(f"unknown scenario {scenario!r}")
    if conc < 1 or reps < 1 or seconds < 1:
        refuse(f"invalid positive parameters required: conc={conc}, reps={reps}, seconds={seconds}")

    preflight_report = verify_preflight(require_version=version, write_report=True)
    app_meta = start_app(version)
    mode = "ignore-close" if ignore_conn_close else "respect-close"
    out_group = "single" if scenario == "unique" else scenario

    for rep in range(1, reps + 1):
        tag = f"{version}-{scenario}-{mode}-c{conc}-r{rep}"
        print(f"[{scenario}] {tag} (batch={BATCH['id']})", flush=True)
        # measure() enforces all gate & stop conditions (drain_capped, anomaly_rate > 0.02,
        # sold_out > 0, duplicate_user > 0, consistency, per-order bucket audit) BEFORE returning.
        # Any non-PASS round writes *-fail.json / *-invalid.json and halts via SCENE_HOLD.
        report = measure(
            version, scenario, conc, seconds, STOCK, tag,
            ignore_conn_close=ignore_conn_close,
        )
        write_json(Path(BATCH["results"]) / out_group / version / f"{mode}-c{conc:04d}-r{rep}.json", report)
        print(json.dumps({k: report[k] for k in (
            "batch_id", "verdict", "version", "scenario", "concurrency", "respect_conn_close",
            "entry_success_qps", "resp_p99_ms", "persisted_tps", "persisted_tps_including_verify",
            "drain_only_tps", "drain_sec", "drain_verify_sec", "error_total", "error_rate",
            "rate_limited_anomaly", "duplicate_user_anomaly", "error_breakdown", "keepalive_reconnects",
            "bucket0_deducted", "row_lock_time_ms", "deadlocks_delta", "tx_per_order_approx",
            "consistency",
        )}, ensure_ascii=False), flush=True)

    summary(preflight_report, app_meta, stop_reason=None)
    return EXIT_PASS


def summary(preflight_report: dict, app_meta: dict | None = None, stop_reason: str | None = None) -> None:
    protected_ok = {}
    for name, cid in PROTECTED_IDS.items():
        info = docker_inspect(name)
        protected_ok[name] = bool(info and info["Id"] == cid and info["State"]["Status"] == "running")
    failed_protected = [name for name, ok in protected_ok.items() if not ok]
    protected_all_ok = bool(protected_ok) and (len(failed_protected) == 0)
    report = {
        "batch_id": str(BATCH.get("id", "")),
        "p0_sha": preflight_report.get("p0_sha"),
        "baseline_sha": preflight_report.get("baseline_sha"),
        "runtime_hashes": preflight_report.get("runtime_hashes"),
        "app_meta": app_meta,
        "protected_unchanged": protected_ok,
        "protected_all_ok": protected_all_ok,
        "stop_reason": stop_reason if protected_all_ok else (stop_reason or f"protected_service_drifted={failed_protected}"),
        "scene_hold": HOLD.exists() or (not protected_all_ok),
    }
    write_json(Path(BATCH["results"]) / "summary-meta.json", report)
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
    if not protected_all_ok:
        hold_scene(
            f"protected service final check failed: {failed_protected or 'no_protected_ids_bound'}",
            {"protected_unchanged": protected_ok, "failed_protected": failed_protected},
            exit_code=EXIT_HOLD_OR_FAIL,
        )


def parse_batch_id_flag(argv: list[str]) -> str | None:
    for idx, arg in enumerate(argv):
        if arg.startswith("--batch-id="):
            return arg.split("=", 1)[1]
        if arg == "--batch-id" and idx + 1 < len(argv):
            return argv[idx + 1]
    return None


def main() -> None:
    argv = sys.argv[1:]
    custom_batch_id = parse_batch_id_flag(argv)
    flags = set()
    pos = []
    skip_next = False
    for arg in argv:
        if skip_next:
            skip_next = False
            continue
        if arg == "--batch-id":
            skip_next = True
            continue
        if arg.startswith("--batch-id="):
            continue
        if arg.startswith("--"):
            flags.add(arg)
        else:
            pos.append(arg)

    step = pos[0] if pos else ""
    ignore_conn_close = "--ignore-conn-close" in flags

    if not step:
        refuse(
            "explicit subcommand required (S0-S2 review scope; no auto-chaining): "
            "inspect | preflight | hot-bucket | fallback | single"
        )
    if step in ("fault-mixed", "fault-kill", "fault-refund"):
        refuse(
            f"{step!r} is disabled in this S0-S2 review revision; "
            "pending separate S4-S6 revision and independent Chat re-review"
        )
    if step in ("all", "secondary", "faults", "ladder"):
        refuse(f"auto-chained or out-of-scope subcommand disabled: {step!r}")

    if step == "inspect":
        init_batch("inspect", custom_batch_id)
        report = verify_preflight(require_version=None, write_report=True, info_only_inspect=True)
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
        raise SystemExit(EXIT_INFO_ONLY)

    if HOLD.exists():
        refuse(f"SCENE_HOLD exists at {HOLD}; inspect evidence and clear manually before running")

    if step == "preflight":
        acquire_exclusive_run_lock(step)
        init_batch("preflight", custom_batch_id)
        report = verify_preflight(require_version=None, write_report=True, info_only_inspect=False)
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
        raise SystemExit(EXIT_PASS)

    if step in ("single", "hot-bucket", "fallback"):
        if len(pos) < 3:
            refuse(f"usage: p0v_harness.py {step} <baseline|p0> <concurrency> [reps] [seconds] [--ignore-conn-close] [--batch-id=<id>]")
        scenario = "unique" if step == "single" else step
        version = pos[1]
        conc = int(pos[2])
        reps = int(pos[3]) if len(pos) > 3 else OFFICIAL_REPS
        seconds = int(pos[4]) if len(pos) > 4 else OFFICIAL_SECONDS
        acquire_exclusive_run_lock(step)
        init_batch(f"{step}-{version}-c{conc}", custom_batch_id)
        if hasattr(signal, "SIGTERM"):
            def _handle_sigterm(signum, _frame):
                raise SignalInterrupt(signum)
            signal.signal(signal.SIGTERM, _handle_sigterm)
        try:
            code = run_single_scenario(
                version, scenario, conc, reps=reps, seconds=seconds, ignore_conn_close=ignore_conn_close
            )
        except (KeyboardInterrupt, SignalInterrupt) as exc:
            if SCENE_MUTATED:
                hold_scene(
                    f"interrupted ({type(exc).__name__}) after scene mutation during {step}",
                    {
                        "step": step,
                        "version": version,
                        "scenario": scenario,
                        "interrupt": str(exc) or type(exc).__name__,
                        "scene_mutations": list(SCENE_MUTATIONS),
                    },
                    exit_code=EXIT_HOLD_OR_FAIL,
                )
            print(f"INTERRUPTED before scene mutation ({type(exc).__name__})", flush=True)
            raise SystemExit(EXIT_HOLD_OR_FAIL)
        except SystemExit as exc:
            exit_val = exc.code if isinstance(exc.code, int) else EXIT_HOLD_OR_FAIL
            if SCENE_MUTATED and exit_val != EXIT_PASS and not HOLD.exists():
                hold_scene(
                    f"non-zero SystemExit({exc.code!r}) after scene mutation during {step}",
                    {
                        "step": step,
                        "version": version,
                        "scenario": scenario,
                        "exit_code": exc.code,
                        "scene_mutations": list(SCENE_MUTATIONS),
                    },
                    exit_code=exit_val if exit_val != 0 else EXIT_HOLD_OR_FAIL,
                )
            raise
        except Exception as exc:
            hold_scene(
                f"unexpected exception during {step}: {type(exc).__name__}: {exc}",
                {
                    "step": step,
                    "version": version,
                    "scenario": scenario,
                    "exception_type": type(exc).__name__,
                    "exception": str(exc),
                    "scene_mutations": list(SCENE_MUTATIONS),
                    "traceback": traceback.format_exc()[-4000:],
                },
                exit_code=EXIT_HOLD_OR_FAIL,
            )
        raise SystemExit(code)

    refuse(f"unknown or disabled subcommand: {step!r}")


if __name__ == "__main__":
    try:
        main()
    except (KeyboardInterrupt, SignalInterrupt) as exc:
        step_arg = next((a for a in sys.argv[1:] if not a.startswith("--")), "")
        if step_arg != "inspect" and SCENE_MUTATED:
            hold_scene(
                f"unhandled top-level interrupt ({type(exc).__name__}) after scene mutation",
                {
                    "argv": sys.argv[1:],
                    "interrupt": str(exc) or type(exc).__name__,
                    "scene_mutations": list(SCENE_MUTATIONS),
                },
                exit_code=EXIT_HOLD_OR_FAIL,
            )
        print(f"INTERRUPTED: {type(exc).__name__}", file=sys.stderr, flush=True)
        raise SystemExit(EXIT_HOLD_OR_FAIL)
    except SystemExit as exc:
        step_arg = next((a for a in sys.argv[1:] if not a.startswith("--")), "")
        exit_val = exc.code if isinstance(exc.code, int) else EXIT_HOLD_OR_FAIL
        if step_arg != "inspect" and SCENE_MUTATED and exit_val != EXIT_PASS and not HOLD.exists():
            hold_scene(
                f"unhandled non-zero SystemExit({exc.code!r}) after scene mutation",
                {
                    "argv": sys.argv[1:],
                    "exit_code": exc.code,
                    "scene_mutations": list(SCENE_MUTATIONS),
                },
                exit_code=exit_val if exit_val != 0 else EXIT_HOLD_OR_FAIL,
            )
        raise
    except Exception as exc:
        # Top-level safety net: if a non-inspect invocation fails unexpectedly,
        # preserve the scene with SCENE_HOLD instead of exiting silently without a hold.
        step_arg = next((a for a in sys.argv[1:] if not a.startswith("--")), "")
        if step_arg != "inspect":
            hold_scene(
                f"unhandled top-level exception: {type(exc).__name__}: {exc}",
                {
                    "argv": sys.argv[1:],
                    "exception_type": type(exc).__name__,
                    "exception": str(exc),
                    "scene_mutations": list(SCENE_MUTATIONS),
                    "traceback": traceback.format_exc()[-4000:],
                },
                exit_code=EXIT_HOLD_OR_FAIL,
            )
        print(f"ERROR (inspect): {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
        raise SystemExit(EXIT_HOLD_OR_FAIL)
