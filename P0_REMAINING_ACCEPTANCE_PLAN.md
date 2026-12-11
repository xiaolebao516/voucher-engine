# P0 剩余验收方案与脱敏运行说明（S0–S2 独立复审修订版 + S4–S6 修订清单）

> **状态**：本修订版响应独立 Chat 第四轮复审（针对 `9efbc2976129c5e46b4749c2759de4f428acd5ed`；互斥锁、保护服务末检及 S2 重投统计已通过，本轮补齐“修改现场后主动拒绝/非零退出/可捕获中断强制保留现场且绝不覆盖已有 `SCENE_HOLD`”），**尚未在云端或本地执行任何实验**，**当前不放行 Grok**（仅允许只读信息采集，旧退出码 0 不可作开跑许可）。
> **分批复审策略**：本轮代码与脚本修订优先收敛为可独立复审的 **S0–S2（只读预检、c16 热点桶、c16 换桶）**；**S4–S6 故障项在本版本脚本中显式禁用（`REFUSED` 退出码 3）**，并在第 7 节单列完整修订设计，待 S4 核对 `OrderCreateConsumer.java` L59–63 / L401–423 精确 key 定义后单独提交复审，不拖住 S0–S2。
> **归档说明**：此前未经授权自动启动的 P0 热点桶两轮仅作留档，不计入正式验收。本方案**不新增可选 `c32`**、**不安排旧版长时间重测**、**不启动 P1/P2**、**不动任何业务代码与生产配置**。

---

## 1. 基线、隔离边界与共用阻塞修复

### 1.1 被测对象与运行件实证（不再只验源码 HEAD）
- **被测 P0 固定源码/JAR**：`perf/p0-batch-consumer` @ `50c1161a1de792558b82577b7520551d72c91d63`（4 消费者、`batch-size=250`、`prefetch=500`、`receive-timeout-ms=10`、`rewriteBatchedStatements=true`、覆盖索引 `idx_status_create_time`）。
- **本地运行件与实际运行栈实证**：
  - 每次预检与执行均实测并记录本地 `p0v_harness.py`、宿主机 `load_ids.py` 与 `ve-p0v-probe:/work/load_ids.py`（强制字节一致）、宿主机 `jars/p0-50c1161.jar` 与容器内 `ve-p0v-app:/app/app.jar`（启动后强制字节一致）、以及本地 `compose.yml` 的 SHA-256（仅录哈希，绝不打印或上传文件正文与凭据）；
  - **只读采集 vs 正式门禁分离**：新增只读信息采集子命令 `inspect`（`verdict: "INFO_ONLY_NOT_RUN_APPROVAL"`，`run_approval: false`，退出码 `10`，绝不返回 `0`），供豆豆在 EE317 上一次采集真实容器 ID、镜像 ID、网络 ID、卷名与文件 SHA-256；正式 `preflight` / `hot-bucket` / `fallback` / `single` **强制要求**提供独立核对后的 `P0V_EXPECTED_HARNESS_SHA256`、`P0V_EXPECTED_LOAD_IDS_SHA256`、`P0V_EXPECTED_COMPOSE_SHA256`、`P0V_EXPECTED_P0_JAR_SHA256`（基线模式需 `P0V_EXPECTED_BASE_JAR_SHA256`）及 `P0V_EXPECTED_STACK_IDENTITY_FILE`（或 `_JSON`），缺失文件或缺失预期值一律 `REFUSED`（退出码 `3`），绝不用现场临时算出的值自证。

### 1.2 隔离护栏与退出码契约（全部共用阻塞已落实）
1. **先只读绑定已知隔离身份，绝不先 `compose up`**：
   - `preflight` 为**严格只读**，不调用 `docker compose up`、不启动或新建任何容器、不执行 `SET GLOBAL`；
   - 只读核验：受保护外部服务（`P0V_PROTECTED_MYSQL` 精确容器 ID + `P0V_PROTECTED_MYSQL_PORT` 持续运行且端口未漂移）、禁止共享容器（`ve-mysql` / `ve-redis` / `ve-mq` 不得存在）、隔离容器（`ve-p0v-mysql` / `ve-p0v-redis` / `ve-p0v-mq` / `ve-p0v-probe`，及存在时的 `ve-p0v-app`）的 **精确容器 ID**、**`p0v.run=ve-p0v-20261211` 标签**、**镜像严格 AND 核验**（`Config.Image` **且** `RepoTags` 均匹配白名单，且存在锁定值时精确匹配 `image_id`）、**网络隔离**（仅挂载 `ve-p0v-net`、精确匹配 `network_id` 且无白名单外容器）、**精确卷集合与绑定挂载**（`inspect` 模式要求严格前缀 `ve[-_]?p0v[-_]*`/`p0v[-_]*`，正式模式强制精确匹配已核对的每容器卷列表）；`stop_app()` 在 `docker rm -f` 前强制重新执行 `assert_world()` 并重验 `ve-p0v-app` 容器 ID、标签、镜像、网络与挂载。
2. **禁止靠清空队列通过**：
   - 已彻底移除 `purge_queues()`；
   - `preflight` 与每次 `reset_state()` 前均检查全部 6 个队列字段完整（`messages_ready`、`messages_unacknowledged`、`messages`、`consumers`、`durable` 缺失或类型异常绝不默认 0）、均为 `ready=0, unacked=0, messages=0` 且 `durable=true`，并检查 MySQL 未完成 Outbox（`tb_local_message WHERE status=0` 为 `0`）及无活跃并发写入会话；任一项异常或非空即**保留现场**、写 `SCENE_HOLD` 并以退出码 `2` 终止，绝不清空。
3. **全入口强制 `SCENE_HOLD` + 完整预检 + 持久化核验 + 严格非零退出码**：
   - **退出码契约**：`0` = 仅 `PASS`；`2` = `HOLD` / `FAIL` / `MISMATCH` / 触发停止条件 / 压测子进程超时；`3` = `REFUSED`（护栏、预检、身份、镜像、哈希、非正参数 `reps/conc/seconds < 1` 或禁用子命令拒绝）；`4` = `INVALID`（如零订单或无确认单号）；`10` = `INFO_ONLY_NOT_RUN_APPROVAL`（仅 `inspect` 只读采集，不可作开跑许可）。所有停止条件（`drain_capped`、`anomaly_rate > 2%`、`sold_out > 0`、`duplicate_user > 0`）均在 `measure()` 落盘 JSON 前统一纳入 `failure_reasons` 判 `FAIL`，消除“JSON 写 PASS 但进程退非 0”的矛盾。
   - `main()` 任一入口均先检查 `SCENE_HOLD`；所有执行入口（`hot-bucket` / `fallback` / `single`）先跑完整只读 `verify_preflight()`（含 MySQL 双 1、Buffer Pool 256MiB、`p0v_sentinel`、Redis `PING`、RabbitMQ 6 队列空且持久化、运行件哈希、禁止设置 `P0V_DIAG_TOMCAT_MAX_KEEP_ALIVE`）。
4. **独立不覆盖批次目录**：
   - 每次调用自动生成唯一批次目录 `batches/<UTC时间戳>-<step>-<pid>/{results,logs,ledgers}`（或经 `--batch-id=<id>` 指定，若已存在则 `REFUSED`）；
   - `write_json()` 默认拒绝覆盖已有文件；压测账本（`ids-*.txt`、`unc-*.txt`、集合差样本）与本轮应用日志均写入当次批次目录，绝不覆盖历史结果。

---

## 2. S0–S2 独立复审范围：执行顺序、固定参数与停止条件

仅经独立 Chat 复核并一致通过后，方可按以下严格顺序逐项触发；任一步退出非 0 即停止并保留现场，**绝不自动续跑下一场景**。

| 顺序 | 场景 | 执行命令（无自动续跑） | 固定参数 | 门禁与停止条件 |
|---|---|---|---|---|
| **S0** | 严格只读隔离栈预检 | `python p0v_harness.py preflight` | 核验 `SCENE_HOLD` 不存在、Git HEAD、本地脚本/驱动/JAR/compose 哈希、容器 ID/镜像/网络/卷挂载/受保护服务、`p0v_sentinel`、MySQL 双 1、Buffer Pool 256MiB、6 队列空且 `durable=true` | 任一项不符立即非零退出（`2` 或 `3`），不启动容器、不清队列 |
| **S1** | P0 热点桶（c16 对照档） | `python p0v_harness.py hot-bucket p0 16 3 20` | `stock=1,000,000`；16 桶（桶 0 占 80%=800,000，其余 15 桶均分 20%）；`--users=same-bucket`（`bucket=0`，100% 首选桶 0）；`c=16`、`20s × 3`；关限流；默认 Tomcat；遵循 `Connection: close` | 零订单（退出 `4`）、任一对账/分桶/全队列/死锁/429 异常失败（退出 `2` + `SCENE_HOLD`）、`drain_capped`（`>180s` 或触达 `600s`）、`anomaly_rate > 2%` 或 `sold_out > 0` 立即停止并非零退出 |
| **S2** | P0 换桶（c16 对照档） | `python p0v_harness.py fallback p0 16 3 20` | `stock=1,000,000`；16 桶（桶 0 为 `0`，其余 15 桶均分 100%，100% 首选桶 0 强制换桶）；`--users=same-bucket`（`bucket=0`）；`c=16`、`20s × 3`；关限流；默认 Tomcat；遵循 `Connection: close` | 同 S1，且额外要求证实走**批量换桶路径**（非异常逐单回退），否则判 `FAIL`（退出 `2` + `SCENE_HOLD`） |

> **说明**：`c32` 不纳入本方案；`main` 长时间 `hot-bucket`/`fallback` 不重测；P1/P2 保持暂停。

---

## 3. 旧/新对照适用范围与不可比边界

1. **S1 / S2（P0 `c16`）首先与 P0 自身 `unique c16`（A/B B 组中位 `5,725.02 TPS`，4 消费者、同 JAR、同工具）做同并发横向对照**，验证热点锁竞争与跨桶回退是否保持批量吞吐且无死锁/退化。
2. **与历史 `main`（`86dbf35e`）对比边界**：历史 `main` `hot-bucket`（141.09 TPS）/ `fallback`（52.97 TPS）受限流/环境/消费者数差异影响，且 `main` 在 `c16 × 20s` 下 `fallback` 排空需 >34 分钟必然撞穿 `DRAIN_CAP=600s`；仅可作量级背景说明，**不可**当作同窗口严格倍率。
3. **截断不可比倍率**：任何触发 `drain_capped == true` 的轮次，JSON 强制标注 `multiplier_comparable: false` 与 `comparison_note`，严禁拿截断数据与其他轮次算倍率。

---

## 4. S1 / S2 逐单证明、一致性门禁与错误分类

### 4.1 逐单与全量一致性门禁（缺一不可，任一不符均 `FAIL`/`INVALID` 并退出非 0）
1. **正样本与成功数匹配确认 ID**：`orders_persisted > 0`、`http_cats.success > 0`、`confirmed_ids > 0`（否则判 `INVALID` 退出 `4`）；且强制 `http_cats.success == len(confirmed_ids) == len(unique_confirmed_ids)`。
2. **逐单证明首选桶与实际落库桶、逐桶库存差（`bucket_audit`）**：
   - 核对所有落库订单 `MOD(user_id, 16) == 0`（`preferred_bucket0_violations == 0`）；
   - 按 `stock_bucket_id` 分组统计全部 16 个桶的落库订单数 `orders_in_bucket[b]`，逐桶核对 `init[b] - after[b] == orders_in_bucket[b]` 且 `after[b] >= 0`；
   - **S1（`hot-bucket`）**：要求 `orders_in_bucket[0] == orders_persisted`、`preferred_hit_orders == orders_persisted`、`fallback_orders == 0`；
   - **S2（`fallback`）**：要求 `orders_in_bucket[0] == 0`、`buckets_after[0] == 0`、`fallback_orders == orders_persisted`、`preferred_hit_orders == 0`（100% 逐单证实由首选桶 0 换入桶 1..15）。
3. **证据分层：逐单分桶直接证据 vs 批处理路径间接证据（不改业务代码、不加插桩）**：
   - **直接证据（`bucket_audit`，`evidence_level: "direct_per_order_sql_proof"`）**：逐单 SQL 证明 `MOD(user_id, 16) == 0` 且实际落库 `stock_bucket_id` 与 16 桶库存差逐桶守恒。
   - **间接证据（`fallback_path_evidence`，`evidence_level: "indirect_tx_log_mq_inference"`）**：抓取 `docker logs --since <round_start_iso> ve-p0v-app` 并严格检查 `returncode == 0`（读取失败直接判 `inconclusive_log_read_failed`，绝不放行）；检查 RabbitMQ `message_stats` 可用性（`publish`/`ack` 缺失或查询出错直接判 `inconclusive_mq_stats_unavailable`，仅当 `message_stats` 可用且 `redeliver` 差为 `0` 或 broker 零重投省略该键时标为可用并显式记录 `mq_redeliver_status`）；结合固定 P0 `OrderCreateConsumer.java`（L144–153、L169–316）契约输出 `indirect_batch_path_consistent`（仅 `batch_fallback_path` 为 `true`，否则判 `FAIL`）。
4. **Redis / DB 精确集合对应 + 全 6 队列排空 + 零死锁**：
   - 导出 `tb_voucher_order.user_id` 与 Redis `SMEMBERS seckill:order:1` 做精确集合差，`redis_only_users_count == 0` 且 `db_only_users_count == 0`、`SCARD seckill:refund:1 == 0`、`db_stock == redis_stock == stock - orders`；
   - 全部 6 个队列（业务 + 重试 + 延时 + 死信）结束时均须 `ready == 0, unacked == 0, messages == 0`；
   - `deadlocks_delta == 0`（压测前启用并校验 `lock_deadlocks` 监控为 `enabled`）。

### 4.2 错误与异常分类（`load_ids.py` & `p0v_harness.py`）
- **`load_ids.py`**：
  - `200` 仅当正文含 `"订单号："` 且紧随有效纯数字单号时记为 `success` 并写入 `ids`（保证 `http_cats.success == confirmed_ids`）；
  - 缺失/非法单号的 200 记为 `success_no_id`；含 `"待确认"` 记为 `uncertain_body`；其他未识别 200 记为 `unclassified_200`；`503` 记为 `http_503`；其他非 200/429 记为 `http_<status>`；传输/解析异常拆为 `err_timeout` / `err_eof` / `err_reset` / `err_io` / `err_parse` / `err_other`；
  - 上述全部计入 `error_breakdown`、`error_total` 并写入 `uncertain` 账本，绝不漏计。
- **关限流 `429` 与唯一合成用户 `duplicate_user` 单列异常**：`429` 记为 `rate_limited_anomaly`；在 `unique`/`hot-bucket`/`fallback` 等严格唯一合成用户场景下，`"限领"` 归类的 `duplicate_user` 单列为 `duplicate_user_anomaly`，共同计入 `anomaly_total = error_total + rate_limited_anomaly + duplicate_user_anomaly`，任一项 `> 0` 即判 `FAIL` 并写 `SCENE_HOLD`。

---

## 5. 统一指标口径、分母与估计项标注

| 指标 | JSON 字段 | 精确定义、分母与估计说明 |
|---|---|---|
| 接口成功 QPS | `entry_success_qps` | `http_cats.success / inject_sec` |
| 完整响应 P50 / P99 | `resp_p50_ms` / `resp_p99_ms` | `latency_metric = "full_response_ms"`，仅统计 `success` 请求，自写请求至读完完整响应体 |
| 排空时长（估计） | `drain_sec`、`drain_sec_is_estimate: true` | **1 秒轮询估计值**（`drain_timing_note` 显式标明 ~1s 分辨率，非亚秒级精确值）；`drain_verify_sec` 单列 3 次稳态确认墙时 |
| 端到端落库 TPS | `persisted_tps` | `orders_persisted / (inject_sec + drain_sec)`；另附 `persisted_tps_including_verify` |
| 纯排空 TPS | `drain_only_tps` | `drain_orders / drain_sec`；`drain_orders == 0` 或 `drain_sec <= 0` 时为 `null` |
| 事务/单（近似值） | `tx_per_order_approx` | **近似值**：`(Com_commit delta - harness probe_statements) / orders_persisted`（含连接池/后台提交，`tx_per_order_note` 显式标明） |
| 异常率 | `error_rate` / `anomaly_rate` | `error_total / total_requests`；`anomaly_rate = (error_total + rate_limited_anomaly + duplicate_user_anomaly) / total_requests` |

---

## 6. 近瓶颈硬件与资源 / JVM / MQ / MySQL 指标（含不可采集单列）

- **可采集项**：`docker_stats`（4 容器 CPU/Mem/NetIO/BlockIO/PIDs）、MySQL cgroup `cpu.stat`/`io.stat` 与 InnoDB 行锁/日志/fsync/Buffer Pool/线程/死锁、RabbitMQ 6 队列状态与 `publish/deliver_get/ack/redeliver` 增量、Redis 命令/内存/驱逐/拒绝连接、JVM `/proc/1/status` 及只读探测 `/actuator/prometheus`（未暴露则诚实写入 `unavailable_metrics`）。
- **不可采集项（单列于 `unavailable_metrics`）**：宿主机物理 NVMe 队列深度与 `await`、宿主机 CPU 实时主频/温度/硬件 `perf`、JDK `jstat`/`jcmd` GC 停顿直方图（`17-jre` 镜像无 JDK 工具）、MySQL `performance_schema` 逐条 SQL Digest。

---

## 7. S4–S6 故障项修订清单（单列，待单独实现与复审，不阻塞 S0–S2）

> 本版 `p0v_harness.py` 已禁用 `fault-mixed` / `fault-kill` / `fault-refund`（调用直接 `REFUSED` 退出码 `3`），避免任何未修订故障脚本被误跑。S4–S6 将在核对 `OrderCreateConsumer.java` L59–63 / L401–423 精确 Redis key 后单独提交复审：

1. **S4（`fault-mixed`：批内与跨批混合冲突）**：
   - **修正原错用 Outbox 问题**：原 L1408–1465 误断言超时退款的 `tb_local_message(biz_type='REDIS_REFUND')`；固定 P0 `OrderCreateConsumer.java` L59–63、L401–423 对重复 `userId` 补偿实际走**直接 Redis Lua 退回 + 逐单 `comp` 幂等标记**。
   - **拆分为两个独立验证子项**：
     - **S4a（批内混合冲突）**：停应用入队 200 条交错消息（100 新单 + 50 重投 `orderId` + 50 重复 `userId` 新 `orderId`），确认 `ready == 200 && consumers == 0` 后启 P0；
     - **S4b（跨批冲突/重投）**：先落库 100 新单并确认全队列排空，再入队 100 条跨批消息（50 重投 `orderId` + 50 重复 `userId` 新 `orderId`）。
   - **核验项**：逐单核对预期 100 主键存在、50 重复用户新单号为 0、直接 Lua 恢复 `seckill:stock:1 == 900`、50 条逐单 `comp` 标记精确存在（key 前缀按源码实读锁定）、`tb_local_message(REDIS_REFUND) == 0`、全 6 队列排空、无死信。
2. **S5（`fault-kill`：消费中途强杀重启）**：
   - **实证在途与恢复全链**：验证强杀瞬间真实在途窗口（压测存活、`orders_now > 0`、`ready + unacked > 0`）、客户端干净退出与完整账本落盘（校验 `load_ids.py` 退出码与 JSON 汇总）、重启后 MQ 重投（观测 `redeliver` 增量或未 ACK 重入队）、全部 6 队列排空与 `consumers == 4`。
   - **逐单核对与拆分判定（不批准残余少卖为 `PASS`）**：
     - 不再仅凭 `redis_db_gap <= uncertain_responses` 放行；改为导出 `seckill:order:1 \ tb_voucher_order.user_id` 逐一核对是否全部落在 `p0v_uncertain_user`；
     - 将结论拆为两个独立字段：**`confirmed_order_integrity`**（确认单零丢失、零重复、零超卖、DB 库存守恒、不明多单为 0）与 **`stock_full_parity`**（`redis_db_gap == 0` 且 Redis/DB 集合 100% 相等）；若存在 `redis_db_gap > 0`（残余少卖），**不得判为 `PASS`**，须标为 `DEGRADED_UNDERSELL` / `HOLD` 交人工裁决。
3. **S6（`fault-refund`：超时退款 / 重放 / Redis 断连）**：
   - **计时起点前移**：在 `start_app("p0")` **之前**记录 `t_before_start`（同时记录 `t_app_ready`），避免 `OrderTimeoutScanTask` 在应用就绪轮询期间已提前扫表导致耗时低估。
   - **拆分为 3 个独立门禁子命令**：`S6a`（10,000 单正常超时退库）、`S6b`（100 条已发记录幂等重放）、`S6c`（中继中途受控断连专用 `ve-p0v-redis` 并恢复）；**任一阶段失败立即非零退出并保留现场，绝不重置进入下一阶段**。
   - **真实异常窗与逐单证据**：断连窗口 `[t_stop, t_start]` 须精确匹配应用日志中带时间戳的真实 Redis 异常（不再宽泛扫描近 30s 关键字），逐单核对 10,000 条精确种子订单号全部转为 `status=3`、16 桶各精确恢复至 `625`、`SCARD seckill:order:1 == 0`、`SCARD seckill:refund:1 == 10000`，且停/启前后端严格核验 `ve-p0v-redis` 容器 ID 与 `p0v.run` 标签。
