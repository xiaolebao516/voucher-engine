# P0 压测与验收评审分支审计说明

这是独立评审分支，只放压测/验收工具与审计说明。业务代码、默认分支、历史结果、实跑凭据和本地运行产物都不在这里。本分支文件未被用于直接运行任何实验。

---

## 1. 实跑身份与历史基线

- 运行目录：`runs/p0-verify-20261211`
- 运行标记：`ve-p0v-20261211`
- P0 固定源码：`perf/p0-batch-consumer`，`50c1161a1de792558b82577b7520551d72c91d63`
- 历史基线：`main`，`86dbf35e314dcd4e128261acd76de47263ad03f4`
- 实际压测客户端：`load_ids.py`（仅接受容器网络目标 `ve-p0v-app:8081`；同目录历史 `load_ids.js` 不参与、不上传）
- 本分支故意不包含现场 `compose.yml`（含本机口令）；`compose.example.yml` 与 `env.example` 仅为脱敏示例，不代表现场实跑配置。

---

## 2. 隔离护栏与退出码契约（S0–S2 复审修订版）

1. **严格只读预检（`preflight`）**：
   - 不调用 `docker compose up`、不创建或启动容器、不执行 `SET GLOBAL`；
   - 只读绑定并核验：受保护外部服务（`P0V_PROTECTED_MYSQL` / `P0V_PROTECTED_MYSQL_PORT`）、禁止共享容器（`ve-mysql` / `ve-redis` / `ve-mq`）、隔离容器（`ve-p0v-mysql` / `ve-p0v-redis` / `ve-p0v-mq` / `ve-p0v-probe` 及存在时的 `ve-p0v-app`）的 **容器 ID**、**`p0v.run` 标签**、**镜像（`Config.Image` + `RepoTags` 严格匹配，不符即拒绝）**、**网络（仅 `ve-p0v-net` 且无白名单外容器）**、**卷与挂载（命名卷含 `p0v`、绑定挂载限运行目录内）**；
   - 实证本地运行脚本 `p0v_harness.py`、宿主机与容器内 `load_ids.py`（字节一致）、JAR 及 `compose.yml` 的 SHA-256 哈希（支持环境变量强制锁定预期哈希）。
2. **禁止靠清空队列通过**：
   - 已删除 `purge_queues()`；预检与每次重置前均核验全部 6 个队列（`order.create.queue`、`order.dlq.queue`、`order.timeout.dlq`、`order.delay.queue`、`order.retry.5s.queue`、`order.retry.30s.queue`）为空且 `durable=true`，非空则保留现场写 `SCENE_HOLD` 并退出 `2`。
3. **全入口门禁与退出码**：
   - `0`：仅 `PASS`；
   - `2`：`HOLD` / `FAIL` / `MISMATCH` / 触发停止条件；
   - `3`：`REFUSED`（护栏、预检、身份、镜像、哈希、参数或禁用子命令拒绝）；
   - `4`：`INVALID`（如零订单或无确认单号）。
   - 任何入口先验 `SCENE_HOLD`；所有执行入口先跑完整只读 `verify_preflight()`。
4. **独立不覆盖批次目录**：
   - 每次执行写入全新 `batches/<batch_id>/{results,logs,ledgers}`，`write_json()` 默认拒绝覆盖已有文件。

---

## 3. 相对 `6198be96c4d13d7394d3df19ba350b5d08414ba7` 的逐文件变化（响应独立 Chat 首轮复核）

1. **`load_ids.py`**：
   - 合并分类与单号提取为 `classify_and_extract()`，确保只有实际提取到纯数字订单号的 HTTP 200 才计为 `success`（强保证 `http_cats.success == confirmed_ids`）；
   - 修复错误分类漏项：`503` 映射为 `http_503`，缺订单号 200 记 `success_no_id`，`"待确认"` 记 `uncertain_body`，其他未识别 200 记 `unclassified_200`，以上连同 `err_*`、`http_*` 全部计入 `error_breakdown`/`error_total` 并写入 `uncertain` 账本；
   - `429` 独立记为 `rate_limited` 并汇总 `rate_limited_total`（供 harness 在关限流场景下单列为异常）；
   - CLI 参数解析收拢至 `parse_config()`/`main()`，支持离线单元测试导入，运行时 CLI 与 `ve-p0v-app:8081` 硬锁不变。
2. **`p0v_harness.py`**：
   - 去除 `preflight` 中的 `compose_up()` 与 `SET GLOBAL`，改为严格只读 `bind_stack_readonly()` + `verify_runtime_hashes()` + `verify_preflight()`；
   - 修复 L147 镜像核验 `pass` 漏洞：新增 `verify_container_image()` 严格比对 `Config.Image` 与 `RepoTags`，新增 `verify_container_network_and_mounts()` 与 `verify_isolated_network_members()`；
   - 删除 `purge_queues()`，新增 `all_queues_state()` / `assert_all_queues_empty()` 覆盖全部 6 个队列，非空即保留现场写 `SCENE_HOLD`；
   - 新增独立不可覆盖批次目录 `init_batch()` 与防覆盖 `write_json()`；
   - 全部入口统一检查 `SCENE_HOLD`、完整预检、持久化与严格非零退出码（`0`/`2`/`3`/`4`）；
   - S1/S2 新增：正样本与 `success == confirmed_ids` 门禁、`verify_buckets_per_order()` 逐单证明首选桶与实际落库桶及 16 桶逐桶库存差、`inspect_fallback_path()` 区分批量路径与异常逐单回退、`verify_redis_db_user_set()` 精确集合差核验、全 6 队列空检、零死锁门禁、`429` 异常门禁、`drain_sec_is_estimate` 与 `multiplier_comparable` 及 `tx_per_order_approx` 显式标注；
   - `fault-mixed` / `fault-kill` / `fault-refund` 在本 S0–S2 复审版中显式禁用（退出码 `3`），待 S4–S6 单独修订复审后再启用。
3. **`P0_REMAINING_ACCEPTANCE_PLAN.md`**：
   - 收敛为 S0–S2 独立复审版（移除可选 `c32`、不重测旧版长窗口、不启 P1/P2），并在第 7 节单列 S4–S6 完整修订设计。

---

## 4. 相对 `f1494652312107751b7552f99e0995fdc95da778` 的第二轮最小修订（响应独立 Chat 第二轮复审）

1. **强制独立锁定运行件哈希与只读采集分流（`p0v_harness.py`）**：
   - 新增只读信息采集子命令 `inspect`（`verdict: "INFO_ONLY_NOT_RUN_APPROVAL"`，`run_approval: false`，退出码 `10`，绝不退出 `0`）；
   - 正式 `preflight` / `hot-bucket` / `fallback` / `single` 强制要求 `compose.yml` 与目标 JAR 存在，且强制要求独立锁定的 `P0V_EXPECTED_HARNESS_SHA256`、`P0V_EXPECTED_LOAD_IDS_SHA256`、`P0V_EXPECTED_COMPOSE_SHA256`、`P0V_EXPECTED_P0_JAR_SHA256`（基线需 `P0V_EXPECTED_BASE_JAR_SHA256`），缺失即 `REFUSED`（退出码 `3`）。
2. **专用栈身份精确绑定、镜像严格 AND 与 `stop_app()` 重验（`p0v_harness.py`）**：
   - `image_matches_expected()` 改为 `Config.Image` **AND** `RepoTags`（且核验 `docker image inspect` 成功与锁定 `image_id`）；
   - 正式模式强制要求 `P0V_EXPECTED_STACK_IDENTITY_FILE`（或 `P0V_EXPECTED_STACK_IDENTITY_JSON`）精确绑定受保护 MySQL 容器 ID、隔离网络 `ve-p0v-net` ID 及 4 个基础设施容器的容器 ID、镜像 ID 与精确卷名集合；
   - `stop_app()` 在 `docker rm -f` 前强制重新执行 `assert_world()` 并重验 `ve-p0v-app` 容器 ID、标签、镜像、网络与挂载。
3. **MQ 队列字段完整性、持久性、未完成 Outbox 与并发写入检查（`p0v_harness.py`）**：
   - `queue_state()` 移除缺省 `0` 回退，缺字段或类型不符立即报 `error` 并触发 `SCENE_HOLD`；
   - `queues_empty_check()` 默认强制核验 `durable is True`；
   - 新增 `check_db_clean_and_idle()` 在 `preflight` 与 `before_reset` 检查未完成 Outbox（`tb_local_message WHERE status=0`）与活跃并发 MySQL 写入会话，异常立即保留现场停机。
4. **单轮 verdict / 退出码 / 超时 / 参数一致性修复（`p0v_harness.py`）**：
   - 将 `drain_capped`、`anomaly_rate > 0.02`、`sold_out > 0` 与唯一用户场景 `duplicate_user > 0` 全部前移至 `measure()` 的 `failure_reasons`，杜绝“JSON 写 `PASS` 但进程退出非 0”；
   - `run_load()` 捕获 `subprocess.TimeoutExpired` 并清理子进程后统一 `SCENE_HOLD`（退出码 `2`）；
   - `run_single_scenario()` 拒绝 `conc < 1`、`reps < 1`、`seconds < 1`（退出码 `3`）。
5. **换桶间接证据防误判与证据分层标注（`p0v_harness.py`）**：
   - `inspect_fallback_path()` 校验 `docker logs` 退出码 `returncode == 0`（失败判 `inconclusive_log_read_failed`）及 RabbitMQ `message_stats` 可用性（缺失判 `inconclusive_mq_stats_unavailable`）；
   - 显式区分 `bucket_audit`（`direct_per_order_sql_proof`）与 `fallback_path_evidence`（`indirect_tx_log_mq_inference` + `indirect_batch_path_consistent`），不改业务代码、不加插桩。
6. **`load_ids.py` 未改动**：保留已通过 EE317 6 轮 A/B 实跑验证的字节与 SHA-256；唯一用户场景下 `duplicate_user > 0` 的异常判定在 `p0v_harness.py` 中统一纳入 `anomaly_total` 与 `failure_reasons`。

---

## 5. 相对 `d0ba457eaed794a546a1376aae0fa04cca31e185` 的第三轮最小修订（响应独立 Chat 第三轮复审）

1. **排他运行锁（`p0v_harness.py` `acquire_exclusive_run_lock` / `release_exclusive_run_lock`）**：
   - 仅靠 `check_db_clean_and_idle()` 的 `PROCESSLIST` 快照无法防止两个 `p0v_harness.py` 并发启动；现为 `preflight` / `hot-bucket` / `fallback` / `single` 增加非阻塞文件排他锁 `RUN / ".p0v_harness.lock"`（Linux `fcntl.flock(LOCK_EX | LOCK_NB)` / Windows `msvcrt.locking(LK_NBLCK)`），锁已被占用时直接 `REFUSED`（退出码 `3`）；只读 `inspect` 不加锁、不修改现场。
2. **意外异常统一保现场写 `SCENE_HOLD`（`p0v_harness.py` `main()` 及顶层入口）**：
   - `run_single_scenario()` 外层及 `__main__` 顶层捕获所有未处理 `Exception`（`SystemExit` 透传），在非 `inspect` 执行路径下统一记录异常类型与 traceback、写入 `SCENE_HOLD` 并退出码 `2`，防止异常退栈后无 `HOLD` 被误重试。
3. **保护服务末检失败强制判 FAIL + `SCENE_HOLD`（`p0v_harness.py` `summary()`）**：
   - `summary()` 落盘 `summary-meta.json` 后强制检查 `protected_all_ok = bool(protected_ok) and all(protected_ok.values())`；任一受保护服务为 `false`（或未绑定）立即 `hold_scene(..., exit_code=2)`，绝不返回 `0`。
4. **S2 `inspect_fallback_path()` 严格 MQ 重投连续性校验（不改业务代码、不加插桩）**：
   - 要求 `mq_before` 与 `mq_after` 均满足 `error is None`、`stats_present is True` 且 `publish`/`ack` 为整数；
   - 出现计数重置（`publish`/`ack`/`redeliver` 下降，或 `orders > 0` 但 `ack_delta == 0`）、`redeliver` 字段从有变无（`before_present and not after_present`）或观测不足时，**绝不推定零**，统一标 `INCONCLUSIVE`（`inconclusive_mq_stats_unavailable`）并使 `indirect_batch_path_consistent = False`；
   - 仅当（a）前后均为整数且有效增量为 `0`（`observed_zero_delta`），或（b）前后均完整输出 `message_stats` 且前后同样省略零值 `redeliver` 键（`consistent_absent_both_before_and_after`）时，才支持间接证据。
---

## 6. 相对 `9efbc2976129c5e46b4749c2759de4f428acd5ed` 的第四轮最小修订（响应独立 Chat 第四轮复审）

1. **现场修改追踪（`SCENE_MUTATED` / `SCENE_MUTATIONS` / `mark_scene_mutated()`）**：
   - 在全部会修改现场状态的操作前显式登记（`stop_app()` 删除容器、`ensure_index()` 增删索引、`start_app()` 重建 `ve-p0v-app`、`reset_state()` 清表重置库存与 Redis、`ensure_deadlock_metric_enabled()`、`run_load()` 启动压测、`load_ids()` 写入核对表）；只读 `inspect` / `preflight` 不触发该标记。
2. **修改现场后主动 `refuse()`、非零 `SystemExit` 及可捕获中断（`KeyboardInterrupt` / `SIGTERM`）均强制保留现场**：
   - 当 `SCENE_MUTATED` 为真时，`refuse()` 不再仅抛出 `SystemExit(3)` 透传退出，而是通过 `hold_scene(..., exit_code=EXIT_REFUSED)` 记录 `scene_mutations` 与拒绝原因并写 `SCENE_HOLD`；
   - `main()` 与 `__main__` 兜底捕获 `KeyboardInterrupt`、`SignalInterrupt`（`SIGTERM`，并在 `run_load()` 中先清理压测子进程）以及任意非零 `SystemExit`，凡已修改现场且尚无 `SCENE_HOLD` 者一律写入 `SCENE_HOLD` 后非零退出；修改现场前的拒绝或中断不写伪 `SCENE_HOLD`。
3. **原子创建且绝不覆盖已有 `SCENE_HOLD`（`hold_scene()`）**：
   - `hold_scene()` 改用 `os.open(..., O_CREAT | O_EXCL | O_WRONLY)` 原子创建全局 `SCENE_HOLD`；若 `SCENE_HOLD` 已存在（`FileExistsError`），严格保留既有 `SCENE_HOLD` 原文不覆盖。
