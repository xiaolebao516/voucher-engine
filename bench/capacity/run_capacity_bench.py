#!/usr/bin/env python3
"""
Voucher Engine 隔离双 1 三指标容量压测与全链路对账工具（教学可读版）

基于已独立验真的 `_harness/run_bench_lean.py` 整理，100% 保留原有开环发压语义、
指标计算口径、持久化门禁与 fail-closed 对账逻辑，仅优化代码可读性、顺序结构与操作体验。

支持三种独立压测模式（均在本地隔离 Docker 栈内运行，严禁误打生产环境）：
  - http       (别名 http-burst) : 指标 A — HTTP 成功受理极限（默认 15s）
  - sustained                    : 指标 B — 正常开环持续落库极限（默认 30s）
  - drain      (别名 pure-drain) : 指标 C — 纯 MQ 积压排空极限（0 新 HTTP，默认 50 万积压）

最简运行示例（先用 --dry-run 无副作用预检）：
  python3 bench/capacity/run_capacity_bench.py --mode http --rates 30000 --out-dir /tmp/bench_http --dry-run
  python3 bench/capacity/run_capacity_bench.py --mode http --rates 30000,30000,30000 --duration 15 --out-dir /tmp/bench_http
  python3 bench/capacity/run_capacity_bench.py --mode sustained --rates 26000,26000,26000 --duration 30 --out-dir /tmp/bench_sust
  python3 bench/capacity/run_capacity_bench.py --mode drain --drain-backlog 500000 --drain-repeats 3 --out-dir /tmp/bench_drain
"""

import argparse
import hashlib
import json
import math
import os
import pathlib
import subprocess
import sys
import threading
import time
import zipfile

# ========================= 1. 常量与队列拓扑定义 =========================

# 除下单分片队列外的 5 条固定辅助队列（与 4 条下单分片合并共 9 条追踪队列）
AUX_QUEUES = [
    "order.retry.5s.queue",
    "order.retry.30s.queue",
    "order.dlq.queue",
    "order.delay.queue",
    "order.timeout.dlq",
]

# 仅允许压测本地回环地址，防止任何参数误打生产/外部环境
ALLOWED_LOCAL_HOSTS = {"127.0.0.1", "localhost"}

# 隔离 Docker 容器与临时卷固定前缀（每次启动全新隔离栈，不触碰其他项目容器）
ANCHOR_CONTAINER = "ve-cap-bench-anchor"
MYSQL_CONTAINER = "ve-cap-bench-mysql"
REDIS_CONTAINER = "ve-cap-bench-redis"
MQ_CONTAINER = "ve-cap-bench-mq"
APP_CONTAINER = "ve-cap-bench-app"
LOADGEN_CONTAINER = "ve-cap-bench-loadgen"
MYSQL_VOLUME = "ve-cap-bench-mysql-vol"
REDIS_VOLUME = "ve-cap-bench-redis-vol"
MQ_VOLUME = "ve-cap-bench-mq-vol"


def normalize_mode(raw_mode):
    """将友好别名统一归一化为内部标准模式名。"""
    mapping = {
        "http": "http-burst",
        "http-burst": "http-burst",
        "sustained": "sustained",
        "drain": "pure-drain",
        "pure-drain": "pure-drain",
    }
    if raw_mode not in mapping:
        raise ValueError(f"不支持的压测模式: {raw_mode}")
    return mapping[raw_mode]


def order_queue_names(shards):
    """返回下单分片队列名列表（shard 0 保持兼容原名 order.create.queue）。"""
    count = max(1, int(shards))
    return ["order.create.queue"] + [f"order.create.queue.{i}" for i in range(1, count)]


def all_tracked_queues(shards):
    """返回全部追踪队列名（1 分片共 6 条，4 分片共 9 条）。"""
    return order_queue_names(shards) + AUX_QUEUES


# ========================= 2. 严格 Fail-Closed 校验纯函数 =========================
# 说明：本节全部为无外部依赖纯函数，直接由单元测试覆盖全部正/负向边界。


def _is_nonneg_int(value):
    """严格判断是否为非负整数（拒绝 bool、float、str、None、负数）。"""
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _is_nonneg_number(value):
    """严格判断是否为非负数值（int/float，拒绝 bool、str、None、NaN、Inf、负数）。"""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    return math.isfinite(value) and value >= 0.0


def assert_local_target_only(target_host):
    """安全防线：拒绝任何非本地回环地址，防止误打外部或生产环境。"""
    host = (target_host or "").strip().lower()
    if host not in ALLOWED_LOCAL_HOSTS:
        raise ValueError(
            f"安全拦截：仅允许压测本地隔离回环地址 {sorted(ALLOWED_LOCAL_HOSTS)}，拒绝目标 host={target_host!r}"
        )


def parse_mq_queues_payload(raw_body, tracked_queues):
    """
    Fail-closed 解析 RabbitMQ Management `/api/queues/%2f` 响应：
    缺失字段、非非负整数、或非 bool 的 durable 一律标记 valid=False，绝不默认按 0 处理。
    """
    if not raw_body:
        return {}
    try:
        data = json.loads(raw_body)
    except Exception:
        return {}
    if not isinstance(data, list):
        return {}

    tracked_set = set(tracked_queues)
    parsed = {}
    for q in data:
        if not isinstance(q, dict):
            continue
        name = q.get("name")
        if name not in tracked_set:
            continue
        raw_ready = q.get("messages_ready")
        raw_unacked = q.get("messages_unacknowledged")
        raw_durable = q.get("durable")
        valid = (
            _is_nonneg_int(raw_ready)
            and _is_nonneg_int(raw_unacked)
            and isinstance(raw_durable, bool)
        )
        parsed[name] = {
            "ready": raw_ready if _is_nonneg_int(raw_ready) else -1,
            "unacked": raw_unacked if _is_nonneg_int(raw_unacked) else -1,
            "durable": raw_durable if isinstance(raw_durable, bool) else False,
            "valid": valid,
        }
    return parsed


def all_tracked_queues_clean(queues_map, tracked_queues):
    """检查全部追踪队列是否齐备、均为 durable=True 且 ready==0、unacked==0。"""
    if len(queues_map) != len(tracked_queues):
        return False
    for qname in tracked_queues:
        info = queues_map.get(qname)
        if not info or info.get("valid") is not True or info.get("durable") is not True:
            return False
        if info.get("ready") != 0 or info.get("unacked") != 0:
            return False
    return True


def sum_order_queues(queues_map, order_queues):
    """汇总全部下单分片队列的 ready 与 unacked；任一分片缺失或非法时返回 (-1, -1)。"""
    if not order_queues:
        return -1, -1
    total_ready = 0
    total_unacked = 0
    for qname in order_queues:
        info = queues_map.get(qname)
        if info is None or info.get("valid") is not True:
            return -1, -1
        total_ready += info["ready"]
        total_unacked += info["unacked"]
    return total_ready, total_unacked


def load_and_validate_loadgen_json(json_path, expected_rate, expected_duration):
    """
    Fail-closed 读取并校验 Java 开环发压器（OpenLoopLoadGen）输出的 JSON 指标文件。
    任一文件缺失、JSON 畸形、必需字段缺失或类型非法时，均返回 (None, [失败原因])，绝不默认放行。
    """
    path = pathlib.Path(json_path)
    if not path.is_file():
        return None, [f"发压器指标文件缺失: {path}"]
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        return None, [f"发压器指标 JSON 解析失败: {exc}"]
    if not isinstance(data, dict):
        return None, ["发压器指标 JSON 根节点不是对象"]

    required_ints = [
        "planned_slots",
        "unissued_slots",
        "written_total",
        "written_in_window",
        "accepted_total",
        "accepted_in_window",
        "uncertain_count",
        "failed_count",
        "window_start_mono_ns",
        "window_end_mono_ns",
    ]
    missing_or_bad = []
    for field in required_ints:
        if not _is_nonneg_int(data.get(field)):
            missing_or_bad.append(f"字段 {field} 缺失或非非负整数: {data.get(field)!r}")

    if not _is_nonneg_number(data.get("accepted_in_window_qps")):
        missing_or_bad.append(f"字段 accepted_in_window_qps 非法: {data.get('accepted_in_window_qps')!r}")

    for hist_name in ("dispatch_delay_ms", "http_resp_ms", "e2e_ms"):
        hist = data.get(hist_name)
        if not isinstance(hist, dict) or not _is_nonneg_number(hist.get("p99")):
            missing_or_bad.append(f"分位统计 {hist_name}.p99 缺失或非法")

    if missing_or_bad:
        return None, missing_or_bad

    expected_planned = int(expected_rate) * int(expected_duration)
    if data["planned_slots"] != expected_planned:
        return None, [f"planned_slots({data['planned_slots']}) != rate*duration({expected_planned})"]
    if data["window_end_mono_ns"] <= data["window_start_mono_ns"]:
        return None, ["window_end_mono_ns <= window_start_mono_ns，时间窗口非法"]

    return data, []


def evaluate_openloop_gates(loadgen, db_persistence, reconciliation, mode):
    """
    统一判定一次开环压测（http-burst 或 sustained）是否有效、是否达标，并返回可读中文失败原因。
    严格 fail-closed：即使 TPS 很高，只要发压失真或对账不完整，一律判定 FAIL。
    """
    reasons = []
    if not isinstance(loadgen, dict):
        return False, False, False, ["发压器指标缺失"]
    if not isinstance(reconciliation, dict) or reconciliation.get("verified") is not True:
        recon_detail = (
            f"missing_in_db={reconciliation.get('missing_in_db')}, "
            f"extra_in_db={reconciliation.get('extra_in_db')}, "
            f"sha_eq={reconciliation.get('pairs_sha256_equal')}, "
            f"buckets={reconciliation.get('buckets_conserved')}, "
            f"rset={reconciliation.get('redis_users_equal_db')}, "
            f"pending={reconciliation.get('redis_pending')}, "
            f"queues_zero={reconciliation.get('all_tracked_queues_zero')}"
            if isinstance(reconciliation, dict)
            else "对账对象缺失"
        )
        reasons.append(f"全链路对账未通过({recon_detail})")

    planned = loadgen.get("planned_slots", 0)
    unissued = loadgen.get("unissued_slots", -1)
    written_total = loadgen.get("written_total", -1)
    written_in_window = loadgen.get("written_in_window", -1)
    accepted_total = loadgen.get("accepted_total", -1)
    accepted_in_window = loadgen.get("accepted_in_window", -1)
    accepted_qps = loadgen.get("accepted_in_window_qps", 0.0)
    disp_p99 = (loadgen.get("dispatch_delay_ms") or {}).get("p99", 999999.0)
    http_p99 = (loadgen.get("http_resp_ms") or {}).get("p99", 999999.0)
    uncertain = loadgen.get("uncertain_count", -1)
    failed = loadgen.get("failed_count", -1)

    # 1. 发压器自身有效性校验（排除发压器掉速、未发车、dropped 与客户端错误）
    lg_reasons = []
    if planned <= 0:
        lg_reasons.append("planned_slots <= 0")
    if unissued != 0:
        lg_reasons.append(f"存在未发车槽位 unissued_slots={unissued}")
    if written_total != planned:
        lg_reasons.append(f"实际写出数 written_total({written_total}) != 计划数({planned})")
    if planned > 0 and (written_in_window / planned) < 0.999:
        lg_reasons.append(f"窗口内写出占比 {written_in_window / planned:.4%} < 99.9%")
    if disp_p99 > 20.0:
        lg_reasons.append(f"发压器调度延迟 P99={disp_p99:.2f}ms > 20.0ms")
    if uncertain != 0:
        lg_reasons.append(f"存在不确定请求 uncertain_count={uncertain}")
    if failed != 0:
        lg_reasons.append(f"存在失败请求 failed_count={failed}")
    loadgen_valid = len(lg_reasons) == 0
    reasons.extend(lg_reasons)

    # 2. HTTP 受理门禁（指标 A 与指标 B 共用前提）
    http_reasons = []
    if accepted_total != planned:
        http_reasons.append(f"总受理数 accepted_total({accepted_total}) != 计划数({planned})")
    if planned > 0 and (accepted_in_window / planned) < 0.995:
        http_reasons.append(f"窗口内成功受理率 {accepted_in_window / planned:.4%} < 99.5%")
    if http_p99 > 50.0:
        http_reasons.append(f"HTTP 响应 P99={http_p99:.2f}ms > 50.0ms")
    recon_ok = isinstance(reconciliation, dict) and reconciliation.get("verified") is True
    http_pass = loadgen_valid and recon_ok and len(http_reasons) == 0
    reasons.extend(http_reasons)

    # 3. 持续落库门禁（仅指标 B sustained 必检）
    sust_reasons = []
    window_db_tps = (db_persistence or {}).get("window_db_tps", 0.0)
    catchup_sec = (db_persistence or {}).get("post_window_db_catchup_sec")
    mq_slope = (db_persistence or {}).get("mq_ready_mid_slope_per_sec")
    if not _is_nonneg_number(window_db_tps) or window_db_tps < 0.98 * accepted_qps:
        sust_reasons.append(
            f"窗口内 DB 落库 TPS({window_db_tps}) < 98% 受理 QPS({0.98 * accepted_qps:.2f})"
        )
    if catchup_sec is None or catchup_sec > 2.0:
        sust_reasons.append(f"窗后 DB 追平耗时({catchup_sec}s) > 2.0s")
    if mq_slope is not None and mq_slope > 500.0:
        sust_reasons.append(f"中段 MQ 积压斜率({mq_slope}/s) > 500/s")
    sustained_pass = http_pass and len(sust_reasons) == 0

    if mode == "sustained":
        reasons.extend(sust_reasons)
    return loadgen_valid, http_pass, sustained_pass, reasons


# ========================= 3. 基础设施与容器控制函数 =========================


def run_shell(cmd, check=True, capture=True):
    """执行本地命令，失败时输出完整 stdout/stderr 便于排障。"""
    proc = subprocess.run(
        cmd,
        shell=isinstance(cmd, str),
        text=True,
        stdout=subprocess.PIPE if capture else None,
        stderr=subprocess.PIPE if capture else None,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"命令执行失败 (rc={proc.returncode}): {cmd}\nstdout={proc.stdout}\nstderr={proc.stderr}"
        )
    return proc


def docker_exec(container, cmd, check=True):
    return run_shell(["docker", "exec", container] + cmd, check=check)


def mysql_query(sql, check=True):
    result = docker_exec(
        MYSQL_CONTAINER,
        ["mysql", "-h127.0.0.1", "-P3307", "-uroot", "-proot", "-N", "-B", "-e", sql, "voucher_engine"],
        check=check,
    )
    return result.stdout.strip()


def read_mysql_status_counters():
    """读取 MySQL 事务提交、日志刷盘与行锁等待累计计数，用于计算压测区间增量。"""
    out = mysql_query(
        "SHOW GLOBAL STATUS WHERE Variable_name IN ("
        "'Handler_commit','Innodb_os_log_fsyncs','Innodb_row_lock_waits',"
        "'Innodb_row_lock_time','Threads_running','Com_insert','Com_update','Com_select')"
    )
    counters = {}
    for line in out.splitlines():
        parts = line.split("\t")
        if len(parts) == 2:
            counters[parts[0]] = int(parts[1])
    return counters


def redis_cli(*args):
    return docker_exec(REDIS_CONTAINER, ["redis-cli", "-h", "127.0.0.1", "-p", "6379", *args]).stdout.strip()


def fetch_mq_queues_snapshot(tracked_queues, return_raw=False):
    out = docker_exec(
        MQ_CONTAINER,
        ["sh", "-c", "wget -q -O- http://guest:guest@127.0.0.1:15672/api/queues/%2f"],
        check=False,
    ).stdout
    parsed = parse_mq_queues_payload(out, tracked_queues)
    if return_raw:
        return parsed, out
    return parsed


def sample_container_cpu_mem():
    """采集本压测隔离栈内各容器的 CPU% 与内存使用量。"""
    out = run_shell(
        ["docker", "stats", "--no-stream", "--format", "{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}"],
        check=False,
    ).stdout
    stats = {}
    for line in out.splitlines():
        parts = line.split("\t")
        if len(parts) == 3 and parts[0].startswith("ve-cap-bench-"):
            stats[parts[0]] = {"cpu": parts[1], "mem": parts[2]}
    return stats


def start_async_stats_sampler(interval_sec=2.0):
    """后台异步采集容器 CPU/内存，避免同步调用 `docker stats` 阻塞 DB 轮询。"""
    stop_evt = threading.Event()
    rows = []

    def _loop():
        while not stop_evt.is_set():
            mono_ns = time.monotonic_ns()
            st = sample_container_cpu_mem()
            if st:
                rows.append({"mono_ns": mono_ns, "epoch_ms": int(time.time() * 1000), "containers": st})
            stop_evt.wait(interval_sec)

    thread = threading.Thread(target=_loop, daemon=True)
    thread.start()
    return stop_evt, thread, rows


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as fb:
        for chunk in iter(lambda: fb.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def resolve_git_sha(worktree):
    """解析项目目录的当前 Git HEAD 提交哈希（兼容 WSL 读取 Windows worktree）。"""
    r = run_shell(["git", "-C", worktree, "rev-parse", "HEAD"], check=False)
    if r.returncode == 0 and r.stdout.strip():
        return r.stdout.strip()
    dotgit = pathlib.Path(worktree) / ".git"
    if dotgit.is_file():
        txt = dotgit.read_text(encoding="utf-8").strip()
        if txt.startswith("gitdir:"):
            gd = txt.split("gitdir:", 1)[1].strip()
            if len(gd) >= 2 and gd[1] == ":":
                gd = "/mnt/" + gd[0].lower() + gd[2:].replace("\\", "/")
            head = (pathlib.Path(gd) / "HEAD").read_text(encoding="utf-8").strip()
            if head.startswith("ref:"):
                ref = head.split("ref:", 1)[1].strip()
                ref_file = pathlib.Path(gd).parent.parent / ref
                if ref_file.is_file():
                    return ref_file.read_text(encoding="utf-8").strip()
            return head
    return "unknown"


def cleanup_isolated_stack():
    """仅清理本压测脚本创建的隔离容器与临时卷，绝不触碰宿主机其他容器。"""
    for c in (LOADGEN_CONTAINER, APP_CONTAINER, MYSQL_CONTAINER, REDIS_CONTAINER, MQ_CONTAINER, ANCHOR_CONTAINER):
        run_shell(["docker", "rm", "-f", c], check=False)
    for v in (MYSQL_VOLUME, REDIS_VOLUME, MQ_VOLUME):
        run_shell(["docker", "volume", "rm", "-f", v], check=False)


def unpack_boot_libs_from_jar(worktree):
    """从 Spring Boot fat JAR 的 BOOT-INF/lib/ 解包运行依赖供 DrainBenchLauncher 编译与启动（完全离线）。"""
    wt = pathlib.Path(worktree)
    jar = wt / "target" / "voucher-engine-1.0.0.jar"
    dst = wt / "target" / "test-libs"
    if dst.is_dir() and any(dst.glob("*.jar")):
        return
    dst.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(jar) as zf:
        for info in zf.infolist():
            if info.filename.startswith("BOOT-INF/lib/") and info.filename.endswith(".jar"):
                out = dst / pathlib.Path(info.filename).name
                with zf.open(info) as src, out.open("wb") as fout:
                    fout.write(src.read())


def ensure_tools_compiled(worktree, tools_src_dir, tools_bin_dir, need_drain_launcher):
    """检查并按需编译 Java 发压器与 DrainBenchLauncher（源自仓库内不可变源码）。"""
    if need_drain_launcher:
        unpack_boot_libs_from_jar(worktree)
    bin_path = pathlib.Path(tools_bin_dir)
    bin_path.mkdir(parents=True, exist_ok=True)
    needed_classes = ["OpenLoopLoadGen.class", "NullHttpServer.class"]
    if need_drain_launcher:
        needed_classes.append("DrainBenchLauncher.class")
    if all((bin_path / c).is_file() for c in needed_classes):
        return

    print(f"[预检] 正在编译 Java 发压工具至 {tools_bin_dir} ...", flush=True)
    run_shell([
        "docker", "run", "--rm",
        "-v", f"{tools_src_dir}:/src_tools:ro",
        "-v", f"{tools_bin_dir}:/out_tools",
        "-v", f"{worktree}:/work:ro",
        "eclipse-temurin:17-jdk",
        "sh", "-c",
        "javac -encoding UTF-8 -d /out_tools /src_tools/OpenLoopLoadGen.java /src_tools/NullHttpServer.java"
        + (
            " && javac -encoding UTF-8 -cp '/work/target/classes:/work/target/test-libs/*' "
            "-d /out_tools /src_tools/DrainBenchLauncher.java"
            if need_drain_launcher
            else ""
        ),
    ])


def preflight_check(args, mode, dry_run=False):
    """
    运行前关键环境预检（fail-closed）：
    任何关键条件不满足立即中止，绝不带病发压。
    """
    assert_local_target_only(args.target_host)

    wt = pathlib.Path(args.worktree)
    if not wt.is_dir():
        raise RuntimeError(f"项目目录不存在: {wt}")
    init_sql = wt / "src" / "main" / "resources" / "init.sql"
    if not init_sql.is_file():
        raise RuntimeError(f"缺少建表脚本: {init_sql}")

    jar_path = wt / "target" / "voucher-engine-1.0.0.jar"
    if not jar_path.is_file():
        raise RuntimeError(f"缺少已打包应用 JAR: {jar_path}（请先执行 mvn -DskipTests package）")
    if mode == "pure-drain" and not (wt / "target" / "classes").is_dir():
        raise RuntimeError(f"pure-drain 模式需要 {wt / 'target' / 'classes'}（请先执行 mvn -DskipTests package）")

    tools_src = pathlib.Path(args.tools_src_dir)
    for java_name in ("OpenLoopLoadGen.java", "NullHttpServer.java", "DrainBenchLauncher.java"):
        if not (tools_src / java_name).is_file():
            raise RuntimeError(f"缺少 Java 压测工具源码: {tools_src / java_name}")

    # 保护历史证据：禁止覆盖已有非空结果目录（除非显式 --allow-existing-out-dir）
    out_dir = pathlib.Path(args.out_dir)
    if not dry_run and out_dir.exists() and any(out_dir.iterdir()) and not args.allow_existing_out_dir:
        raise RuntimeError(
            f"输出目录非空，拒绝覆盖历史证据: {out_dir}（请换新目录，或显式传 --allow-existing-out-dir）"
        )

    # 校验 Docker 守护进程可达
    docker_info = run_shell(["docker", "info", "--format", "{{.ServerVersion}}"], check=False)
    if docker_info.returncode != 0:
        raise RuntimeError(f"Docker 不可用: {docker_info.stderr.strip()}")

    return {
        "docker_version": docker_info.stdout.strip(),
        "git_sha": args.git_sha or resolve_git_sha(str(wt)),
        "jar_sha256": sha256_file(jar_path) if jar_path.is_file() else "",
        "tools_sha256": {
            fn: sha256_file(tools_src / fn)
            for fn in ("OpenLoopLoadGen.java", "NullHttpServer.java", "DrainBenchLauncher.java")
        },
    }


def start_isolated_stack(args, mode, preflight_meta):
    """
    步骤 1：启动全新隔离栈（MySQL 8.0 双 1 + Redis 7 AOF + RabbitMQ 3.13 + 应用）
    并逐项 fail-closed 核验持久化配置与全部追踪队列声明。
    """
    cleanup_isolated_stack()
    wt = args.worktree
    use_drain_launcher = (mode == "pure-drain")

    print("[1/7] 启动隔离网络与 MySQL 8.0（双 1）/ Redis 7（AOF）/ RabbitMQ 3.13 ...", flush=True)
    run_shell(["docker", "run", "-d", "--name", ANCHOR_CONTAINER, "alpine:3.20", "sleep", "infinity"])

    mysql_cmd = [
        "docker", "run", "-d", "--name", MYSQL_CONTAINER,
        "--network", f"container:{ANCHOR_CONTAINER}",
        "--cpuset-cpus", args.mysql_cpus, "--memory", args.mysql_mem,
        "-e", "TZ=Asia/Shanghai",
        "-e", "MYSQL_ROOT_PASSWORD=root",
        "-e", "MYSQL_DATABASE=voucher_engine",
        "-v", f"{MYSQL_VOLUME}:/var/lib/mysql",
        "-v", f"{wt}/src/main/resources/init.sql:/docker-entrypoint-initdb.d/01-init.sql:ro",
        "mysql:8.0",
        "--default-time-zone=+08:00",
        "--port=3307", "--bind-address=127.0.0.1", "--server-id=1231",
        "--log-bin=/var/lib/mysql/binlog",
        "--sync-binlog=1",
        "--innodb-flush-log-at-trx-commit=1",
        "--transaction-isolation=REPEATABLE-READ",
        f"--innodb-buffer-pool-size={args.mysql_buffer_pool}",
        f"--max-connections={args.mysql_max_connections}",
        "--character-set-server=utf8mb4",
        "--collation-server=utf8mb4_unicode_ci",
    ]
    if args.mysql_extra:
        mysql_cmd.extend(args.mysql_extra.split())
    run_shell(mysql_cmd)

    redis_cmd = [
        "docker", "run", "-d", "--name", REDIS_CONTAINER,
        "--network", f"container:{ANCHOR_CONTAINER}",
        "--cpuset-cpus", args.redis_cpus, "--memory", args.redis_mem,
        "-v", f"{REDIS_VOLUME}:/data",
        "redis:7-alpine", "redis-server",
        "--bind", "127.0.0.1", "--port", "6379",
        "--appendonly", "yes", "--appendfsync", "everysec",
        "--maxmemory", args.redis_maxmemory,
        "--maxmemory-policy", "noeviction",
        "--dir", "/data",
    ]
    if args.redis_extra:
        redis_cmd.extend(args.redis_extra.split())
    run_shell(redis_cmd)

    run_shell([
        "docker", "run", "-d", "--name", MQ_CONTAINER,
        "--network", f"container:{ANCHOR_CONTAINER}",
        "--cpuset-cpus", args.mq_cpus, "--memory", args.mq_mem,
        "-e", "RABBITMQ_DEFAULT_USER=guest",
        "-e", "RABBITMQ_DEFAULT_PASS=guest",
        "-e", f"RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS={args.mq_erl_args}",
        "-v", f"{MQ_VOLUME}:/var/lib/rabbitmq",
        "rabbitmq:3.13-management-alpine",
    ])

    # 等待三件套就绪
    for _ in range(90):
        if docker_exec(MYSQL_CONTAINER, ["mysql", "-h127.0.0.1", "-P3307", "-uroot", "-proot", "-e", "SELECT 1", "voucher_engine"], check=False).returncode == 0:
            break
        time.sleep(1)
    else:
        raise RuntimeError("MySQL 启动超时")

    for _ in range(60):
        r = docker_exec(REDIS_CONTAINER, ["redis-cli", "-h", "127.0.0.1", "-p", "6379", "ping"], check=False)
        if r.returncode == 0 and "PONG" in r.stdout:
            break
        time.sleep(1)
    else:
        raise RuntimeError("Redis 启动超时")

    for _ in range(90):
        r = docker_exec(MQ_CONTAINER, ["sh", "-c", "rabbitmq-diagnostics -q check_running && wget -q -O- http://guest:guest@127.0.0.1:15672/api/overview >/dev/null"], check=False)
        if r.returncode == 0:
            break
        time.sleep(1)
    else:
        raise RuntimeError("RabbitMQ 启动超时")

    # 强制核验持久化门禁（不达标立即中止）
    db_vars = mysql_query(
        "SELECT @@sync_binlog, @@innodb_flush_log_at_trx_commit, @@log_bin, "
        "@@transaction_isolation, @@innodb_buffer_pool_size, @@max_connections"
    ).split("\t")
    if not (db_vars[0] == "1" and db_vars[1] == "1" and db_vars[2] == "1" and db_vars[3] == "REPEATABLE-READ"):
        raise RuntimeError(f"MySQL 双 1 / 隔离级别门禁失败: {db_vars}")

    aof = redis_cli("CONFIG", "GET", "appendonly").splitlines()[-1]
    afs = redis_cli("CONFIG", "GET", "appendfsync").splitlines()[-1]
    pol = redis_cli("CONFIG", "GET", "maxmemory-policy").splitlines()[-1]
    if not (aof == "yes" and afs == "everysec" and pol == "noeviction"):
        raise RuntimeError(f"Redis AOF 持久化门禁失败: {aof}/{afs}/{pol}")

    # 启动被测应用（全部可靠性任务默认全开；主链路口径仅允许显式传入 --rate-limit-enabled false）
    print("[2/7] 启动 Voucher Engine 被测应用并核验全部 9 条持久化队列 ...", flush=True)
    app_opts = [
        "--server.port=8081",
        f"--seckill.rate-limit.enabled={'true' if args.rate_limit_enabled else 'false'}",
        f"--seckill.rate-limit.user-capacity={args.rate_limit_user_capacity}",
        f"--seckill.rate-limit.user-rate={args.rate_limit_user_rate}",
        f"--seckill.rate-limit.global-capacity={args.rate_limit_global_capacity}",
        f"--seckill.rate-limit.global-rate={args.rate_limit_global_rate}",
        f"--seckill.timeout-scan.enabled={'true' if args.timeout_scan_enabled else 'false'}",
        f"--seckill.reconcile.enabled={'true' if args.reconcile_enabled else 'false'}",
        "--seckill.pending-recovery.enabled=true",
        "--seckill.refund-relay.enabled=true",
        "--seckill.cache-refresh.enabled=true",
        "--logging.level.root=WARN",
        f"--spring.datasource.hikari.maximum-pool-size={args.hikari_max_pool}",
        f"--seckill.order-consumer.concurrency={args.consumer_concurrency}",
        f"--seckill.order-consumer.batch-size={args.consumer_batch_size}",
        f"--seckill.order-consumer.prefetch={args.consumer_prefetch}",
        f"--seckill.order-consumer.receive-timeout-ms={args.consumer_receive_timeout}",
        f"--seckill.mq.order-queue-shards={args.order_queue_shards}",
        f"--seckill.mq-publisher.connections={args.pub_connections}",
        f"--seckill.mq-publisher.channels-per-connection={args.pub_channels}",
        f"--seckill.mq-publisher.callback-threads={args.pub_callbacks}",
    ]
    if args.app_extra:
        app_opts.extend(args.app_extra.split())

    gc_flag = "-XX:+UseZGC" if args.app_gc.upper() == "ZGC" else "-XX:+UseG1GC"
    jvm_opts = [
        f"-Xms{args.app_heap}", f"-Xmx{args.app_heap}",
        gc_flag, "-XX:+AlwaysPreTouch",
        "-Duser.timezone=Asia/Shanghai",
    ]
    if use_drain_launcher:
        java_cmd = ["java", *jvm_opts, "-cp", "/work/target/classes:/tools:/work/target/test-libs/*", "DrainBenchLauncher", *app_opts]
    else:
        java_cmd = ["java", *jvm_opts, "-jar", "/work/target/voucher-engine-1.0.0.jar", *app_opts]

    run_shell([
        "docker", "run", "-d", "--name", APP_CONTAINER,
        "--network", f"container:{ANCHOR_CONTAINER}",
        "--cpuset-cpus", args.app_cpus, "--memory", args.app_mem,
        "-e", "TZ=Asia/Shanghai",
        "-v", f"{wt}:/work:ro",
        "-v", f"{args.tools_bin_dir}:/tools:ro",
        "eclipse-temurin:17-jre",
        *java_cmd,
    ])

    for _ in range(90):
        r = docker_exec(REDIS_CONTAINER, ["sh", "-c", "wget -q -O- http://127.0.0.1:8081/api/voucher/1 >/dev/null"], check=False)
        if r.returncode == 0:
            break
        running = run_shell(["docker", "inspect", "-f", "{{.State.Running}}", APP_CONTAINER], check=False).stdout.strip()
        if running != "true":
            logs = run_shell(["docker", "logs", "--tail", "60", APP_CONTAINER], check=False).stdout
            raise RuntimeError(f"应用提前退出:\n{logs}")
        time.sleep(0.5)
    else:
        logs = run_shell(["docker", "logs", "--tail", "60", APP_CONTAINER], check=False).stdout
        raise RuntimeError(f"应用就绪超时:\n{logs}")

    if use_drain_launcher:
        for _ in range(30):
            r = docker_exec(REDIS_CONTAINER, ["sh", "-c", "wget -q -O- http://127.0.0.1:18082/status"], check=False)
            if r.returncode == 0 and "RUNNING" in r.stdout:
                break
            time.sleep(0.2)
        else:
            raise RuntimeError("DrainBenchLauncher 控制端口 18082 未就绪")

    oqs = order_queue_names(args.order_queue_shards)
    tqs = all_tracked_queues(args.order_queue_shards)
    qs = {}
    for _ in range(30):
        qs = fetch_mq_queues_snapshot(tqs)
        if len(qs) == len(tqs) and all(qs[q].get("durable") is True for q in tqs):
            break
        time.sleep(0.5)
    for qname in tqs:
        if qs.get(qname, {}).get("durable") is not True:
            raise RuntimeError(f"追踪队列缺失或非持久化: {qname} -> {qs}")

    return {
        "git_sha": preflight_meta["git_sha"],
        "jar_sha256": preflight_meta["jar_sha256"],
        "docker_version": preflight_meta["docker_version"],
        "tools_sha256": preflight_meta["tools_sha256"],
        "mysql": {
            "sync_binlog": int(db_vars[0]),
            "innodb_flush_log_at_trx_commit": int(db_vars[1]),
            "log_bin": int(db_vars[2]),
            "transaction_isolation": db_vars[3],
            "innodb_buffer_pool_size": int(db_vars[4]),
            "max_connections": int(db_vars[5]),
            "extra": args.mysql_extra,
        },
        "redis": {
            "appendonly": aof,
            "appendfsync": afs,
            "maxmemory_policy": pol,
            "maxmemory": args.redis_maxmemory,
            "extra": args.redis_extra,
        },
        "rabbitmq": {
            "all_tracked_queues_durable": True,
            "order_queue_shards": args.order_queue_shards,
            "order_queues": oqs,
            "tracked_queues": tqs,
            "erl_args": args.mq_erl_args,
        },
        "resources": {
            "app_cpus": args.app_cpus, "app_mem": args.app_mem, "app_heap": args.app_heap, "app_gc": args.app_gc.upper(),
            "mysql_cpus": args.mysql_cpus, "mysql_mem": args.mysql_mem,
            "mq_cpus": args.mq_cpus, "mq_mem": args.mq_mem,
            "redis_cpus": args.redis_cpus, "redis_mem": args.redis_mem,
            "loadgen_cpus": args.loadgen_cpus,
        },
        "app_config": {
            "features": {
                "rate_limit_enabled": args.rate_limit_enabled,
                "rate_limit_user_capacity": args.rate_limit_user_capacity,
                "rate_limit_user_rate": args.rate_limit_user_rate,
                "rate_limit_global_capacity": args.rate_limit_global_capacity,
                "rate_limit_global_rate": args.rate_limit_global_rate,
                "timeout_scan_enabled": args.timeout_scan_enabled,
                "reconcile_enabled": args.reconcile_enabled,
                "pending_recovery_enabled": True,
                "refund_relay_enabled": True,
                "cache_refresh_enabled": True,
            },
            "hikari_max_pool": args.hikari_max_pool,
            "order_queue_shards": args.order_queue_shards,
            "consumer_concurrency": args.consumer_concurrency,
            "consumer_batch_size": args.consumer_batch_size,
            "consumer_prefetch": args.consumer_prefetch,
            "consumer_receive_timeout": args.consumer_receive_timeout,
            "pub_connections": args.pub_connections,
            "pub_channels": args.pub_channels,
            "pub_callbacks": args.pub_callbacks,
            "buckets": args.buckets,
            "app_extra": args.app_extra,
        },
    }


# ========================= 4. 发压、采样与全链路对账 =========================


def seed_voucher(voucher_id, total_stock, buckets):
    """初始化单轮压测专用优惠券（16 桶 MySQL 库存 + Redis 库存对齐）。"""
    per_bucket = math.ceil(total_stock / buckets)
    actual_total = per_bucket * buckets
    sql_parts = [
        f"DELETE FROM tb_voucher_order WHERE voucher_id={voucher_id};",
        f"DELETE FROM tb_voucher_stock_bucket WHERE voucher_id={voucher_id};",
        f"DELETE FROM tb_voucher WHERE id={voucher_id};",
        f"INSERT INTO tb_voucher(id,title,stock,stock_bucket_count,status,begin_time,end_time,expire_seconds) "
        f"VALUES ({voucher_id},'bench-{voucher_id}',0,{buckets},1,'2020-01-01 00:00:00','2099-12-31 23:59:59',3600);",
    ]
    for b in range(buckets):
        sql_parts.append(
            f"INSERT INTO tb_voucher_stock_bucket(voucher_id,bucket_id,stock) VALUES ({voucher_id},{b},{per_bucket});"
        )
    mysql_query(" ".join(sql_parts))
    redis_cli(
        "DEL",
        f"seckill:order:{voucher_id}",
        f"seckill:pending:{voucher_id}",
        f"seckill:pending:retry:{voucher_id}",
        f"seckill:reconcile:fence:{voucher_id}",
        f"seckill:refund:{voucher_id}",
    )
    redis_cli("SET", f"seckill:stock:{voucher_id}", str(actual_total))
    return per_bucket, actual_total


def launch_openloop_loadgen(args, voucher_id, rate, duration, user_base, out_dir_host, tag):
    """启动容器化 Java 开环发压器（OpenLoopLoadGen），仅连接隔离锚点 127.0.0.1:8081。"""
    assert_local_target_only(args.target_host)
    cmd = [
        "docker", "run", "--rm", "--name", LOADGEN_CONTAINER,
        "--network", f"container:{ANCHOR_CONTAINER}",
        "--cpuset-cpus", args.loadgen_cpus, "--memory", "2g",
        "-v", f"{args.tools_bin_dir}:/tools:ro",
        "-v", f"{out_dir_host}:/out",
        "eclipse-temurin:17-jre",
        "java", "-Xms1536m", "-Xmx1536m", "-XX:+UseG1GC", "-XX:+AlwaysPreTouch",
        "-cp", "/tools", "OpenLoopLoadGen",
        "--host", args.target_host, "--port", "8081",
        "--voucher", str(voucher_id),
        "--rate", str(rate),
        "--duration", str(duration),
        "--groups", str(args.loadgen_groups),
        "--sockets-per-group", str(args.loadgen_sockets_per_group),
        "--user-base", str(user_base),
        "--ids-out", f"/out/{tag}_ids.tsv",
        "--out-json", f"/out/{tag}_loadgen.json",
    ]
    return subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)


def interpolate_db_count(samples, target_mono_ns):
    """在严格单调时钟（CLOCK_MONOTONIC）样本序列上线性插值求指定时刻的 DB 落库单数。"""
    if not samples:
        return 0.0
    if target_mono_ns <= samples[0]["mono_ns"]:
        return float(samples[0]["db_orders"])
    if target_mono_ns >= samples[-1]["mono_ns"]:
        return float(samples[-1]["db_orders"])
    for i in range(1, len(samples)):
        t0, c0 = samples[i - 1]["mono_ns"], samples[i - 1]["db_orders"]
        t1, c1 = samples[i]["mono_ns"], samples[i]["db_orders"]
        if t0 <= target_mono_ns <= t1:
            if t1 == t0:
                return float(c1)
            return c0 + ((target_mono_ns - t0) / (t1 - t0)) * (c1 - c0)
    return float(samples[-1]["db_orders"])


def wait_drain_and_reconcile(voucher_id, buckets, per_bucket, ids_tsv_path, expected_count, shards=4, timeout_sec=120):
    """
    步骤 6：等待排空收敛并执行全链路逐单双向对账：
      1) HTTP 受理回执 (orderId, userId) 与 MySQL status=0 行双向逐单集合 + 排序 SHA-256 一致；
      2) DB 非 0 状态行数为 0；
      3) 16 个库存桶逐桶守恒（无负库存、每桶已售+剩余 == per_bucket）且 Redis 库存 == DB 剩余总库存；
      4) Redis 已购用户集合排序 SHA-256 == DB 用户集合排序 SHA-256；
      5) Redis Pending 归 0，且全部追踪队列（9 条）durable=True、ready==0、unacked==0。
    所有原始导出均落盘，便于第三方离线重算复核。
    """
    tqs = all_tracked_queues(shards)
    t_wait_start = time.monotonic()
    db_catchup_sec = None
    all_quiet_sec = None

    while time.monotonic() - t_wait_start < timeout_sec:
        db_cnt = int(mysql_query(f"SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id={voucher_id} AND status=0") or "0")
        if db_catchup_sec is None and db_cnt == expected_count:
            db_catchup_sec = time.monotonic() - t_wait_start
        pending_len = int(redis_cli("HLEN", f"seckill:pending:{voucher_id}") or "0")
        qs = fetch_mq_queues_snapshot(tqs)
        if db_cnt == expected_count and pending_len == 0 and all_tracked_queues_clean(qs, tqs):
            all_quiet_sec = time.monotonic() - t_wait_start
            break
        time.sleep(0.15)

    base_prefix = ids_tsv_path[:-len("_ids.tsv")] if ids_tsv_path.endswith("_ids.tsv") else ids_tsv_path
    http_pairs, http_orders, http_users = set(), set(), set()
    http_lines = 0
    ids_sha256 = ""
    if os.path.isfile(ids_tsv_path):
        ids_sha256 = sha256_file(ids_tsv_path)
        with open(ids_tsv_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                http_lines += 1
                oid_s, uid_s = line.split("\t")
                oid, uid = int(oid_s), int(uid_s)
                http_pairs.add((oid, uid))
                http_orders.add(oid)
                http_users.add(uid)

    http_sorted_path = f"{base_prefix}_http_pairs_sorted.tsv"
    with open(http_sorted_path, "w", encoding="utf-8", newline="\n") as f:
        for oid, uid in sorted(http_pairs):
            f.write(f"{oid}\t{uid}\n")
    http_sorted_sha256 = sha256_file(http_sorted_path)

    db_non_zero = int(mysql_query(f"SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id={voucher_id} AND status<>0") or "-1")
    db_out = mysql_query(f"SELECT id, user_id, stock_bucket_id FROM tb_voucher_order WHERE voucher_id={voucher_id} AND status=0 ORDER BY id ASC")
    db_raw_path = f"{base_prefix}_db_rows_raw.tsv"
    db_sorted_path = f"{base_prefix}_db_pairs_sorted.tsv"
    db_pairs, db_users, db_bucket_counts = set(), set(), {}
    with open(db_raw_path, "w", encoding="utf-8", newline="\n") as f_raw, \
         open(db_sorted_path, "w", encoding="utf-8", newline="\n") as f_pairs:
        for line in db_out.splitlines():
            if not line:
                continue
            f_raw.write(line + "\n")
            oid_s, uid_s, b_s = line.split("\t")
            f_pairs.write(f"{oid_s}\t{uid_s}\n")
            oid, uid, b = int(oid_s), int(uid_s), int(b_s)
            db_pairs.add((oid, uid))
            db_users.add(uid)
            db_bucket_counts[b] = db_bucket_counts.get(b, 0) + 1
    db_raw_sha256 = sha256_file(db_raw_path)
    db_sorted_sha256 = sha256_file(db_sorted_path)

    bucket_out = mysql_query(f"SELECT bucket_id, stock FROM tb_voucher_stock_bucket WHERE voucher_id={voucher_id} ORDER BY bucket_id ASC")
    buckets_raw_path = f"{base_prefix}_db_buckets_raw.tsv"
    with open(buckets_raw_path, "w", encoding="utf-8", newline="\n") as fb:
        for line in bucket_out.splitlines():
            if line:
                fb.write(line + "\n")
    buckets_raw_sha256 = sha256_file(buckets_raw_path)

    buckets_ok = True
    db_stock_sum = 0
    bucket_count_seen = 0
    for line in bucket_out.splitlines():
        if not line:
            continue
        b_s, st_s = line.split("\t")
        b, st = int(b_s), int(st_s)
        bucket_count_seen += 1
        db_stock_sum += st
        if st < 0 or (st + db_bucket_counts.get(b, 0)) != per_bucket:
            buckets_ok = False
    if bucket_count_seen != buckets:
        buckets_ok = False

    redis_stock = int(redis_cli("GET", f"seckill:stock:{voucher_id}") or "-1")
    redis_pending = int(redis_cli("HLEN", f"seckill:pending:{voucher_id}") or "-1")
    redis_users_raw = docker_exec(
        REDIS_CONTAINER, ["redis-cli", "-h", "127.0.0.1", "-p", "6379", "SMEMBERS", f"seckill:order:{voucher_id}"]
    ).stdout
    redis_users = {int(x) for x in redis_users_raw.splitlines() if x.strip()}
    redis_users_sorted_path = f"{base_prefix}_redis_users_sorted.tsv"
    with open(redis_users_sorted_path, "w", encoding="utf-8", newline="\n") as fr:
        for uid in sorted(redis_users):
            fr.write(f"{uid}\n")
    redis_users_sorted_sha256 = sha256_file(redis_users_sorted_path)

    db_users_sorted_path = f"{base_prefix}_db_users_sorted.tsv"
    with open(db_users_sorted_path, "w", encoding="utf-8", newline="\n") as fd:
        for uid in sorted(db_users):
            fd.write(f"{uid}\n")
    db_users_sorted_sha256 = sha256_file(db_users_sorted_path)

    # 等待 Management API 刷新终态（最多 12s），并落盘原始 JSON 响应
    mq_deadline = time.monotonic() + 12.0
    qs, mq_raw_body = fetch_mq_queues_snapshot(tqs, return_raw=True)
    all_tracked_zero = all_tracked_queues_clean(qs, tqs)
    while not all_tracked_zero and time.monotonic() < mq_deadline:
        time.sleep(0.25)
        qs, mq_raw_body = fetch_mq_queues_snapshot(tqs, return_raw=True)
        all_tracked_zero = all_tracked_queues_clean(qs, tqs)
        if all_tracked_zero:
            all_quiet_sec = time.monotonic() - t_wait_start
    mq_raw_path = f"{base_prefix}_mq_queues_final_raw.json"
    pathlib.Path(mq_raw_path).write_text(mq_raw_body or "", encoding="utf-8")
    mq_raw_sha256 = sha256_file(mq_raw_path)

    missing_in_db = len(http_pairs - db_pairs)
    extra_in_db = len(db_pairs - http_pairs)
    expected_remaining = per_bucket * buckets - len(db_pairs)
    redis_users_equal = (redis_users == db_users) and (redis_users_sorted_sha256 == db_users_sorted_sha256)
    stock_conserved = (buckets_ok and db_stock_sum == expected_remaining and redis_stock == db_stock_sum)
    no_dups = (http_lines == len(http_pairs) == len(http_orders) == len(http_users) == len(db_pairs))

    verified = (
        expected_count > 0
        and http_lines == expected_count
        and missing_in_db == 0
        and extra_in_db == 0
        and http_sorted_sha256 == db_sorted_sha256
        and no_dups
        and stock_conserved
        and redis_users_equal
        and redis_pending == 0
        and all_tracked_zero
        and db_non_zero == 0
    )
    return {
        "verified": verified,
        "ids_tsv_sha256": ids_sha256,
        "http_pairs_sorted_sha256": http_sorted_sha256,
        "db_pairs_sorted_sha256": db_sorted_sha256,
        "pairs_sha256_equal": (http_sorted_sha256 == db_sorted_sha256),
        "db_rows_raw_sha256": db_raw_sha256,
        "db_buckets_raw_sha256": buckets_raw_sha256,
        "redis_users_sorted_sha256": redis_users_sorted_sha256,
        "db_users_sorted_sha256": db_users_sorted_sha256,
        "users_sha256_equal": (redis_users_sorted_sha256 == db_users_sorted_sha256),
        "mq_queues_final_raw_sha256": mq_raw_sha256,
        "http_accepted_lines": http_lines,
        "db_orders": len(db_pairs),
        "db_non_zero_status_orders": db_non_zero,
        "missing_in_db": missing_in_db,
        "extra_in_db": extra_in_db,
        "no_duplicates": no_dups,
        "buckets_conserved": buckets_ok,
        "db_stock_remaining": db_stock_sum,
        "redis_stock_remaining": redis_stock,
        "expected_stock_remaining": expected_remaining,
        "redis_users_count": len(redis_users),
        "redis_users_equal_db": redis_users_equal,
        "redis_pending": redis_pending,
        "all_tracked_queues_zero": all_tracked_zero,
        "queues_final": qs,
        "db_catchup_from_poll_start_sec": round(db_catchup_sec, 3) if db_catchup_sec is not None else None,
        "all_quiet_from_poll_start_sec": round(all_quiet_sec, 3) if all_quiet_sec is not None else None,
    }


def run_openloop_round(args, voucher_id, rate, duration, user_base, out_dir, tag, mode):
    """执行单轮开环压测（用于预热、指标 A http-burst 与指标 B sustained）。"""
    oqs = order_queue_names(args.order_queue_shards)
    tqs = all_tracked_queues(args.order_queue_shards)
    per_bucket, _ = seed_voucher(voucher_id, rate * duration + 50000, args.buckets)
    st_before = read_mysql_status_counters()

    print(f"  -> 发压 {tag}: 计划速率={rate} req/s, 时长={duration}s, 通道={args.loadgen_groups}x{args.loadgen_sockets_per_group}", flush=True)
    proc = launch_openloop_loadgen(args, voucher_id, rate, duration, user_base, out_dir, tag)
    samples = []
    stats_stop, stats_th, cpu_samples = start_async_stats_sampler(2.0)
    last_progress = time.monotonic()
    try:
        while proc.poll() is None:
            now_mono = time.monotonic_ns()
            db_cnt = int(mysql_query(f"SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id={voucher_id} AND status=0") or "0")
            pend = int(redis_cli("HLEN", f"seckill:pending:{voucher_id}") or "0")
            qs = fetch_mq_queues_snapshot(tqs)
            mq_r, mq_u = sum_order_queues(qs, oqs)
            samples.append({
                "mono_ns": now_mono,
                "epoch_ms": int(time.time() * 1000),
                "db_orders": db_cnt,
                "pending": pend,
                "mq_ready": mq_r,
                "mq_unacked": mq_u,
            })
            if time.monotonic() - last_progress >= 5.0:
                print(f"     [实时进度 {tag}] db_orders={db_cnt}, pending={pend}, mq_ready={mq_r}, mq_unacked={mq_u}", flush=True)
                last_progress = time.monotonic()
            time.sleep(0.25)
    finally:
        stats_stop.set()
        stats_th.join(timeout=5.0)

    stdout, stderr = proc.communicate()
    if proc.returncode != 0:
        raise RuntimeError(f"Java 发压器异常退出 (rc={proc.returncode}):\nstderr={stderr}\nstdout={stdout}")

    loadgen_path = pathlib.Path(out_dir, f"{tag}_loadgen.json")
    loadgen, parse_errs = load_and_validate_loadgen_json(loadgen_path, rate, duration)
    if parse_errs:
        raise RuntimeError(f"发压器指标文件校验失败（fail-closed）: {'; '.join(parse_errs)}")

    w_start_ns = loadgen["window_start_mono_ns"]
    w_end_ns = loadgen["window_end_mono_ns"]
    accepted_total = loadgen["accepted_total"]

    # 停发压后继续采样，分别精确测定 db_catchup 与全尾收敛（all_quiet）
    catchup_mono_ns = None
    all_quiet_mono_ns = None
    post_deadline = time.monotonic() + 120
    while time.monotonic() < post_deadline:
        now_mono = time.monotonic_ns()
        db_cnt = int(mysql_query(f"SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id={voucher_id} AND status=0") or "0")
        pend = int(redis_cli("HLEN", f"seckill:pending:{voucher_id}") or "0")
        qs = fetch_mq_queues_snapshot(tqs)
        mq_r, mq_u = sum_order_queues(qs, oqs)
        all_tqs_zero = all_tracked_queues_clean(qs, tqs)
        samples.append({
            "mono_ns": now_mono,
            "epoch_ms": int(time.time() * 1000),
            "db_orders": db_cnt,
            "pending": pend,
            "mq_ready": mq_r,
            "mq_unacked": mq_u,
            "all_tracked_zero": all_tqs_zero,
        })
        if catchup_mono_ns is None and db_cnt >= accepted_total:
            catchup_mono_ns = now_mono
        if db_cnt >= accepted_total and pend == 0 and all_tqs_zero:
            all_quiet_mono_ns = now_mono
            break
        time.sleep(0.15)

    st_after = read_mysql_status_counters()
    mysql_delta = {k: st_after.get(k, 0) - st_before.get(k, 0) for k in st_after}

    db_at_start = interpolate_db_count(samples, w_start_ns)
    db_at_end = interpolate_db_count(samples, w_end_ns)
    window_db_persisted = max(0.0, db_at_end - db_at_start)
    window_db_tps = round(window_db_persisted / duration, 2)

    steady_tps = None
    mq_ready_slope = None
    if duration >= 15:
        s_a = w_start_ns + 5_000_000_000
        s_b = w_end_ns - 5_000_000_000
        steady_tps = round((interpolate_db_count(samples, s_b) - interpolate_db_count(samples, s_a)) / ((s_b - s_a) / 1e9), 2)
        mid_mq = [s for s in samples if s_a <= s["mono_ns"] <= s_b and s["mq_ready"] >= 0]
        if len(mid_mq) >= 2:
            dt = (mid_mq[-1]["mono_ns"] - mid_mq[0]["mono_ns"]) / 1e9
            if dt > 0:
                mq_ready_slope = round((mid_mq[-1]["mq_ready"] - mid_mq[0]["mq_ready"]) / dt, 2)

    db_persistence = {
        "window_db_persisted_interp": round(window_db_persisted, 1),
        "window_db_tps": window_db_tps,
        "steady_mid_db_tps": steady_tps,
        "post_window_db_catchup_sec": round(max(0.0, (catchup_mono_ns - w_end_ns) / 1e9), 3) if catchup_mono_ns else None,
        "post_window_all_quiet_sec": round(max(0.0, (all_quiet_mono_ns - w_end_ns) / 1e9), 3) if all_quiet_mono_ns else None,
        "mq_ready_peak": max((s["mq_ready"] for s in samples if s["mq_ready"] >= 0), default=0),
        "mq_ready_mid_slope_per_sec": mq_ready_slope,
        "pending_peak": max((s["pending"] for s in samples if s["pending"] >= 0), default=0),
    }

    recon = wait_drain_and_reconcile(
        voucher_id, args.buckets, per_bucket,
        str(pathlib.Path(out_dir, f"{tag}_ids.tsv")),
        accepted_total, shards=args.order_queue_shards, timeout_sec=120,
    )
    loadgen_valid, http_pass, sustained_pass, fail_reasons = evaluate_openloop_gates(loadgen, db_persistence, recon, mode)
    round_passed = sustained_pass if mode == "sustained" else http_pass

    result = {
        "tag": tag,
        "mode": mode,
        "voucher_id": voucher_id,
        "rate": rate,
        "duration_sec": duration,
        "passed": round_passed,
        "loadgen_valid": loadgen_valid,
        "http_pass": http_pass,
        "sustained_pass": sustained_pass,
        "fail_reasons": fail_reasons,
        "loadgen": loadgen,
        "db_persistence": db_persistence,
        "mysql_status_delta": mysql_delta,
        "container_stats_samples": cpu_samples[:30],
        "reconciliation": recon,
        "samples_count": len(samples),
    }
    pathlib.Path(out_dir, f"{tag}_samples.json").write_text(json.dumps(samples, indent=2), encoding="utf-8")
    pathlib.Path(out_dir, f"{tag}_result.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    return result


def run_pure_drain_round(args, voucher_id, backlog_n, preload_rate, user_base, out_dir, tag):
    """执行单轮纯 MQ 积压排空测试（指标 C：先暂停消费真实 HTTP 预装持久化消息，再 0 HTTP 启消费排空）。"""
    oqs = order_queue_names(args.order_queue_shards)
    tqs = all_tracked_queues(args.order_queue_shards)
    per_bucket, _ = seed_voucher(voucher_id, backlog_n + 10000, args.buckets)

    r = docker_exec(REDIS_CONTAINER, ["sh", "-c", "wget -q -O- http://127.0.0.1:18082/stop"])
    if "STOPPED" not in r.stdout:
        raise RuntimeError(f"暂停消费失败: {r.stdout}")

    dur = max(1, backlog_n // preload_rate)
    actual_n = preload_rate * dur
    print(f"  -> 预装 {tag}: 通过真实 HTTP 预装 {actual_n} 条持久化消息（{preload_rate}/s × {dur}s）...", flush=True)
    proc = launch_openloop_loadgen(args, voucher_id, preload_rate, dur, user_base, out_dir, f"{tag}_preload")
    stdout, stderr = proc.communicate()
    if proc.returncode != 0:
        raise RuntimeError(f"预装发压失败:\nstderr={stderr}\nstdout={stdout}")

    loadgen, parse_errs = load_and_validate_loadgen_json(
        pathlib.Path(out_dir, f"{tag}_preload_loadgen.json"), preload_rate, dur
    )
    if parse_errs or loadgen["accepted_total"] != actual_n or loadgen["uncertain_count"] != 0:
        raise RuntimeError(f"预装不完整（fail-closed）: errs={parse_errs}, loadgen={loadgen}")

    preload_per_shard = {}
    qs, pend, db_cnt = {}, -1, -1
    for _ in range(150):
        qs = fetch_mq_queues_snapshot(tqs)
        pend = int(redis_cli("HLEN", f"seckill:pending:{voucher_id}") or "-1")
        db_cnt = int(mysql_query(f"SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id={voucher_id} AND status=0") or "0")
        mq_r, mq_u = sum_order_queues(qs, oqs)
        if mq_r == actual_n and mq_u == 0 and pend == 0 and db_cnt == 0:
            preload_per_shard = {q: qs[q]["ready"] for q in oqs}
            break
        time.sleep(0.2)
    else:
        raise RuntimeError(f"预装积压未稳定对齐: qs={qs}, pend={pend}, db={db_cnt}")

    print(f"     [预装完成] 各分片积压={preload_per_shard}，开始 0 HTTP 纯排空 ...", flush=True)
    st_before = read_mysql_status_counters()
    t_resume = time.monotonic()
    r = docker_exec(REDIS_CONTAINER, ["sh", "-c", "wget -q -O- http://127.0.0.1:18082/start"])
    if "STARTED" not in r.stdout:
        raise RuntimeError(f"恢复消费失败: {r.stdout}")

    samples = []
    stats_stop, stats_th, cpu_samples = start_async_stats_sampler(1.5)
    try:
        while time.monotonic() - t_resume < 180:
            t_el = time.monotonic() - t_resume
            db_cnt = int(mysql_query(f"SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id={voucher_id} AND status=0") or "0")
            samples.append({"t_sec": round(t_el, 4), "db_orders": db_cnt})
            if db_cnt >= actual_n:
                break
            time.sleep(0.08)
        else:
            raise RuntimeError(f"纯排空超时，最后样本: {samples[-1] if samples else None}")
    finally:
        stats_stop.set()
        stats_th.join(timeout=5.0)

    drain_sec = samples[-1]["t_sec"]
    st_after = read_mysql_status_counters()
    mysql_delta = {k: st_after.get(k, 0) - st_before.get(k, 0) for k in st_after}

    lo_target, hi_target = actual_n * 0.10, actual_n * 0.90
    s10 = next((s for s in samples if s["db_orders"] >= lo_target), None)
    s90 = next((s for s in samples if s["db_orders"] >= hi_target), None)
    steady_10_90_tps = (
        round((s90["db_orders"] - s10["db_orders"]) / (s90["t_sec"] - s10["t_sec"]), 2)
        if (s10 and s90 and s90["t_sec"] > s10["t_sec"])
        else None
    )

    recon = wait_drain_and_reconcile(
        voucher_id, args.buckets, per_bucket,
        str(pathlib.Path(out_dir, f"{tag}_preload_ids.tsv")),
        actual_n, shards=args.order_queue_shards, timeout_sec=60,
    )
    passed = recon["verified"] is True and drain_sec > 0
    fail_reasons = [] if passed else ["纯排空全链路对账未通过"]

    result = {
        "tag": tag,
        "mode": "pure-drain",
        "voucher_id": voucher_id,
        "passed": passed,
        "fail_reasons": fail_reasons,
        "backlog_n": actual_n,
        "preload_per_shard": preload_per_shard,
        "total_drain_sec": round(drain_sec, 4),
        "total_drain_tps": round(actual_n / drain_sec, 2),
        "steady_10_90_tps": steady_10_90_tps,
        "t10_sec": s10["t_sec"] if s10 else None,
        "c10": s10["db_orders"] if s10 else None,
        "t90_sec": s90["t_sec"] if s90 else None,
        "c90": s90["db_orders"] if s90 else None,
        "mysql_status_delta": mysql_delta,
        "container_stats_samples": cpu_samples[:30],
        "reconciliation": recon,
    }
    pathlib.Path(out_dir, f"{tag}_samples.json").write_text(json.dumps(samples, indent=2), encoding="utf-8")
    pathlib.Path(out_dir, f"{tag}_result.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    return result


def write_checksum_manifest(out_dir):
    """为输出目录内全部产物生成 SHA256SUMS.txt 校验清单，确保结果防篡改可审计。"""
    out_path = pathlib.Path(out_dir)
    lines = []
    for p in sorted(out_path.rglob("*")):
        if p.is_file() and p.name != "SHA256SUMS.txt":
            rel = p.relative_to(out_path).as_posix()
            lines.append(f"{sha256_file(p)}  {rel}")
    manifest = out_path / "SHA256SUMS.txt"
    manifest.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return manifest, len(lines)


# ========================= 5. 命令行参数解析与主入口 =========================


def build_arg_parser():
    default_repo = str(pathlib.Path(__file__).resolve().parents[2])
    default_tools_src = str(pathlib.Path(__file__).resolve().parent / "tools")

    parser = argparse.ArgumentParser(
        prog="run_capacity_bench.py",
        description="Voucher Engine 隔离双 1 三指标容量压测与全链路对账工具（本地隔离安全版）",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "三种模式最简命令示例:\n"
            "  [预检] python3 bench/capacity/run_capacity_bench.py --mode http --rates 30000 --out-dir /tmp/ve_http --dry-run\n"
            "  [A]    python3 bench/capacity/run_capacity_bench.py --mode http --rates 30000,30000,30000 --duration 15 --out-dir /tmp/ve_http\n"
            "  [B]    python3 bench/capacity/run_capacity_bench.py --mode sustained --rates 26000,26000,26000 --duration 30 --out-dir /tmp/ve_sust\n"
            "  [C]    python3 bench/capacity/run_capacity_bench.py --mode drain --drain-backlog 500000 --drain-repeats 3 --out-dir /tmp/ve_drain\n"
        ),
    )
    parser.add_argument("--mode", choices=["http", "http-burst", "sustained", "drain", "pure-drain"], required=True,
                        help="压测模式：http(A:15s受理) / sustained(B:30s持续落库) / drain(C:纯MQ排空)")
    parser.add_argument("--out-dir", required=True, help="原始结果与 SHA256 清单输出目录（默认拒绝覆盖非空目录）")
    parser.add_argument("--dry-run", action="store_true", help="真正无副作用预检：校验环境与参数并打印执行计划，不启容器不落盘")
    parser.add_argument("--allow-existing-out-dir", action="store_true", help="允许写入已有非空输出目录（默认禁止，保护历史证据）")
    parser.add_argument("--target-host", default="127.0.0.1", help="目标地址（安全限制：仅允许 127.0.0.1 / localhost）")
    parser.add_argument("--worktree", default=default_repo, help="项目根目录（默认自动定位当前仓库）")
    parser.add_argument("--tools-src-dir", default=default_tools_src, help="Java 发压器源码目录")
    parser.add_argument("--tools-bin-dir", default="/tmp/ve-cap-bench-tools", help="Java 发压器临时编译目录")
    parser.add_argument("--git-sha", default="", help="可选：显式指定记录的 Git SHA（留空则自动解析）")

    # 压测负载参数
    parser.add_argument("--rates", default="30000", help="计划发压速率列表（逗号分隔，用于 http/sustained，例如 30000,30000,30000）")
    parser.add_argument("--duration", type=int, default=0, help="单轮发压时长秒数（0 表示按模式默认：http=15s, sustained=30s）")
    parser.add_argument("--drain-backlog", type=int, default=500000, help="pure-drain 模式预装积压消息条数（默认 500000）")
    parser.add_argument("--drain-preload-rate", type=int, default=20000, help="pure-drain 模式预装发压速率（默认 20000 req/s）")
    parser.add_argument("--drain-repeats", type=int, default=3, help="pure-drain 重复轮次（默认 3）")
    parser.add_argument("--warmup-rate", type=int, default=10000, help="JIT 预热速率（默认 10000 req/s，与 ccba330 严测对齐）")
    parser.add_argument("--warmup-sec", type=int, default=6, help="JIT 预热时长（默认 6s，充分完成 C2/Tomcat 预热）")

    # 应用与可靠性参数（Lean-MQ-MyBatis 标准默认：4 分片 + c8×b500 + hikari=16 + 1G BP）
    parser.add_argument("--buckets", type=int, default=16, help="MySQL 库存分桶数（默认 16）")
    parser.add_argument("--order-queue-shards", type=int, default=4, help="RabbitMQ 持久化下单队列分片数（默认 4）")
    parser.add_argument("--hikari-max-pool", type=int, default=16, help="HikariCP 最大连接数（默认 16）")
    parser.add_argument("--consumer-concurrency", type=int, default=8, help="消费并发数（默认 8）")
    parser.add_argument("--consumer-batch-size", type=int, default=500, help="消费微批大小（默认 500）")
    parser.add_argument("--consumer-prefetch", type=int, default=150, help="消费者 Prefetch（默认 150，与 application.yml 一致）")
    parser.add_argument("--consumer-receive-timeout", type=int, default=15, help="批聚合等待毫秒（默认 15，与 application.yml 一致）")
    parser.add_argument("--pub-connections", type=int, default=8, help="发布连接池连接数（默认 8）")
    parser.add_argument("--pub-channels", type=int, default=8, help="发布单连接通道数（默认 8）")
    parser.add_argument("--pub-callbacks", type=int, default=8, help="发布确认回调线程数（默认 8）")
    parser.add_argument("--rate-limit-enabled", type=lambda s: s.lower() == "true", default=False,
                        help="压测主链路默认关闭限流以测真实主链路容量（不改生产默认 true）")
    parser.add_argument("--rate-limit-user-capacity", type=int, default=5)
    parser.add_argument("--rate-limit-user-rate", type=int, default=2)
    parser.add_argument("--rate-limit-global-capacity", type=int, default=100000)
    parser.add_argument("--rate-limit-global-rate", type=int, default=100000)
    parser.add_argument("--timeout-scan-enabled", type=lambda s: s.lower() == "true", default=True)
    parser.add_argument("--reconcile-enabled", type=lambda s: s.lower() == "true", default=True)

    # 固定硬件配额（32 vCPU 总隔离配额）
    parser.add_argument("--app-cpus", default="0-11")
    parser.add_argument("--app-mem", default="3g")
    parser.add_argument("--app-heap", default="2g")
    parser.add_argument("--app-gc", default="G1GC")
    parser.add_argument("--mysql-cpus", default="12-17")
    parser.add_argument("--mysql-mem", default="2g")
    parser.add_argument("--mysql-buffer-pool", default="1G")
    parser.add_argument("--mysql-max-connections", type=int, default=200)
    parser.add_argument("--mq-cpus", default="18-21")
    parser.add_argument("--mq-mem", default="1536m")
    parser.add_argument("--mq-erl-args", default="+S 4:4 +A 8")
    parser.add_argument("--redis-cpus", default="22-23")
    parser.add_argument("--redis-mem", default="1g")
    parser.add_argument("--redis-maxmemory", default="768mb")
    parser.add_argument("--loadgen-cpus", default="24-31")
    parser.add_argument("--loadgen-groups", type=int, default=16)
    parser.add_argument("--loadgen-sockets-per-group", type=int, default=128)
    parser.add_argument("--app-extra", default="", help="可选：附加 JVM/Spring 启动参数（Lean 默认 Tomcat 参数已内置于 application.yml）")
    parser.add_argument("--mysql-extra", default="--innodb-redo-log-capacity=1073741824")
    parser.add_argument("--redis-extra", default="--io-threads 2 --io-threads-do-reads yes")
    return parser


def main(argv=None):
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    mode = normalize_mode(args.mode)
    if args.duration <= 0:
        args.duration = 30 if mode == "sustained" else 15

    rates = [int(x) for x in args.rates.split(",") if x.strip()]
    if mode in ("http-burst", "sustained") and (not rates or any(r <= 0 for r in rates)):
        print("[失败] --rates 必须包含正整数计划速率", file=sys.stderr)
        return 2

    try:
        preflight_meta = preflight_check(args, mode, dry_run=args.dry_run)
    except Exception as exc:
        print(f"[预检失败，已中止] {exc}", file=sys.stderr)
        return 2

    plan_summary = {
        "mode": mode,
        "dry_run": args.dry_run,
        "target_host": args.target_host,
        "worktree": args.worktree,
        "git_sha": preflight_meta["git_sha"],
        "jar_sha256": preflight_meta["jar_sha256"],
        "out_dir": args.out_dir,
        "rates": rates if mode != "pure-drain" else None,
        "duration_sec": args.duration if mode != "pure-drain" else None,
        "drain_backlog": args.drain_backlog if mode == "pure-drain" else None,
        "drain_repeats": args.drain_repeats if mode == "pure-drain" else None,
        "loadgen_lanes": args.loadgen_groups * args.loadgen_sockets_per_group,
        "durability_gates": "MySQL sync_binlog=1 & trx_commit=1 & RR; Redis AOF everysec/noeviction; RabbitMQ 9 durable queues + confirm + manual ACK",
        "reliability_features": {
            "rate_limit_enabled": args.rate_limit_enabled,
            "timeout_scan_enabled": args.timeout_scan_enabled,
            "reconcile_enabled": args.reconcile_enabled,
            "pending_recovery_enabled": True,
            "refund_relay_enabled": True,
            "cache_refresh_enabled": True,
        },
        "steps": [
            "1. 环境与本地安全预检（仅允许 127.0.0.1/localhost）",
            "2. 启动全新隔离 Docker 栈（MySQL/Redis/RabbitMQ/App）并 fail-closed 核验持久化",
            "3. 在独立预热券执行 JIT 预热并验证预热对账通过",
            "4. 按计划速率开环发压（或暂停消费预装持久化积压）并同步采集 HTTP/MySQL/MQ/CPU 指标",
            "5. 停止发压（或恢复消费）等待 DB 追平与 9 队列 + Pending 全尾收敛",
            "6. 执行逐单双向、用户集合、16 桶库存与 9 队列终态严格对账",
            "7. 落盘原始指标、env_manifest.json、summary.json 与 SHA256SUMS.txt，并清理隔离容器",
        ],
    }

    if args.dry_run:
        print("=== DRY-RUN 预检通过（零副作用：未启容器、未写任何文件）===")
        print(json.dumps(plan_summary, ensure_ascii=False, indent=2))
        return 0

    out_dir = pathlib.Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    ensure_tools_compiled(args.worktree, args.tools_src_dir, args.tools_bin_dir, need_drain_launcher=(mode == "pure-drain"))

    all_passed = True
    try:
        env_meta = start_isolated_stack(args, mode, preflight_meta)
        (out_dir / "env_manifest.json").write_text(json.dumps(env_meta, indent=2), encoding="utf-8")

        print(f"[3/7] 执行 JIT 预热（{args.warmup_rate} req/s × {args.warmup_sec}s）...", flush=True)
        warm = run_openloop_round(args, 9200000, args.warmup_rate, args.warmup_sec, 10_000_000, str(out_dir), "warmup", "warmup")
        if not warm["reconciliation"]["verified"]:
            raise RuntimeError(f"预热对账失败，中止正式压测: {warm['reconciliation']}")
        print(f"      预热通过: acc_qps={warm['loadgen']['accepted_in_window_qps']}, db_tps={warm['db_persistence']['window_db_tps']}", flush=True)

        summary = {"env": env_meta, "mode": mode, "all_passed": False, "runs": []}
        print(f"[4/7] 开始正式压测（模式={mode}）...", flush=True)

        if mode in ("http-burst", "sustained"):
            for idx, rate in enumerate(rates, 1):
                vid = 9200100 + idx
                ubase = 100_000_000 + idx * 500_000_000
                tag = f"{mode}_{idx}_r{rate}"
                res = run_openloop_round(args, vid, rate, args.duration, ubase, str(out_dir), tag, mode)
                summary["runs"].append(res)
                if not res["passed"]:
                    all_passed = False
                lg, dp, rc = res["loadgen"], res["db_persistence"], res["reconciliation"]
                verdict = "PASS" if res["passed"] else f"FAIL ({'; '.join(res['fail_reasons'])})"
                print(
                    f"[轮次结果] {tag} -> {verdict} | "
                    f"acc_qps={lg['accepted_in_window_qps']} disp_p99={lg['dispatch_delay_ms']['p99']}ms "
                    f"http_p99={lg['http_resp_ms']['p99']}ms | db_win={dp['window_db_tps']} "
                    f"catchup={dp['post_window_db_catchup_sec']}s all_quiet={dp['post_window_all_quiet_sec']}s | "
                    f"recon={rc['verified']}",
                    flush=True,
                )
                redis_cli("DEL", f"seckill:order:{vid}", f"seckill:stock:{vid}", f"seckill:pending:{vid}")
        else:
            for r_idx in range(1, args.drain_repeats + 1):
                vid = 9200500 + r_idx
                ubase = 2_000_000_000 + r_idx * 500_000_000
                tag = f"pure_drain_r{r_idx}_n{args.drain_backlog}"
                res = run_pure_drain_round(args, vid, args.drain_backlog, args.drain_preload_rate, ubase, str(out_dir), tag)
                summary["runs"].append(res)
                if not res["passed"]:
                    all_passed = False
                verdict = "PASS" if res["passed"] else f"FAIL ({'; '.join(res['fail_reasons'])})"
                print(
                    f"[轮次结果] {tag} -> {verdict} | N={res['backlog_n']} "
                    f"total={res['total_drain_sec']}s total_tps={res['total_drain_tps']} "
                    f"steady_10_90_tps={res['steady_10_90_tps']} | recon={res['reconciliation']['verified']}",
                    flush=True,
                )
                redis_cli("DEL", f"seckill:order:{vid}", f"seckill:stock:{vid}", f"seckill:pending:{vid}")

        summary["all_passed"] = all_passed
        (out_dir / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
        manifest_path, file_count = write_checksum_manifest(out_dir)
        print(f"[7/7] 原始证据已落盘: {out_dir}（共 {file_count} 文件，校验清单 {manifest_path.name}），总体结论={'PASS' if all_passed else 'FAIL'}", flush=True)
        return 0 if all_passed else 1
    finally:
        cleanup_isolated_stack()


if __name__ == "__main__":
    sys.exit(main())
