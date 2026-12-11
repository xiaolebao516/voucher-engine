# P0 剩余验收方案与脱敏运行说明（供独立 Chat 只读复核）

> **状态**：方案与脱敏脚本就绪，**尚未在云端或本地执行任何实验**。须经独立 Chat 复核且与作者达成一致后，方可由原 Grok 按固定 SHA 在 EE317 专用隔离栈执行。
> **归档说明**：此前未经授权自动启动的 P0 热点桶两轮仅作留档，不计入正式验收。

---

## 1. 基线与隔离边界

- **被测 P0 固定源码/JAR**：`perf/p0-batch-consumer` @ `50c1161a1de792558b82577b7520551d72c91d63`（4 消费者、`batch-size=250`、`prefetch=500`、`receive-timeout-ms=10`、`rewriteBatchedStatements=true`、覆盖索引 `idx_status_create_time`）
- **历史基线固定源码/JAR**：`main` @ `86dbf35e314dcd4e128261acd76de47263ad03f4`（8 消费者、单行落库、无 P0 覆盖索引）
- **压测客户端**：直接沿用已通过 A/B 实测验证的 `load_ids.py`（与 `5c453ec2a5100709be545085bc152ac75a436b4a` 字节完全相同）：
  - 默认遵循 HTTP `Connection: close` 并干净重连（计入 `keepalive_reconnects`，不记错误）；
  - 细粒度拆分 `err_timeout` / `err_eof` / `err_reset` / `err_io` / `err_parse` / `err_other` 与 `http_<status>`；
  - 严禁自动重试任何发包后异常的下单请求；
  - 强制锁定目标 `ve-p0v-app:8081`。
- **EE317 隔离护栏（硬拒绝，不可绕过）**：
  - 仅操作带 `p0v.run=ve-p0v-20261211` 标签的 5 个隔离容器：`ve-p0v-mysql`、`ve-p0v-redis`、`ve-p0v-mq`、`ve-p0v-app`、`ve-p0v-probe`；
  - 发现共享容器 `ve-mysql`、`ve-redis`、`ve-mq` 存在即拒绝运行；
  - 外部受保护 MySQL（`P0V_PROTECTED_MYSQL` / `P0V_PROTECTED_MYSQL_PORT`，保护 FinService 等其他项目）必须持续运行且端口不变，否则拒绝；
  - 所有变更类 SQL 先核对 `p0v_sentinel.run_id == 've-p0v-20261211'` 且 `DATABASE() == 'voucher_p0v'`；
  - 全程使用合成用户号与假券（`voucher_id=1`），不触及真实账号、凭据与业务数据；
  - 严禁关闭 MySQL 双 1（`innodb_flush_log_at_trx_commit=1`、`sync_binlog=1`）或 RabbitMQ `correlated` Confirm / `returns` / `mandatory` / 手动 ACK；
  - `P0V_DIAG_TOMCAT_MAX_KEEP_ALIVE` 必须保持**未设置**（使用默认 Tomcat 配置）；
  - **禁止自动续跑**：`p0v_harness.py` 已禁用 `all` / `secondary` / `faults` 串联自动接续，每个场景必须单独显式触发并在阶段边界检查通过后再进入下一项。

---

## 2. 执行顺序、固定参数与停止条件

所有步骤按以下**严格顺序**逐项人工/分步触发；任一步出现 `consistency == "mismatch"`、`SCENE_HOLD` 或触发停止条件时立即停止并保留现场，**绝不自动续跑下一场景**。

| 顺序 | 场景 | 执行命令（均无自动续跑） | 固定参数 | 停止条件 |
|---|---|---|---|---|
| **S0** | 隔离栈预检 | `python p0v_harness.py preflight` | 验证 Git SHA、容器标签、`p0v_sentinel`、MySQL 双 1、Buffer Pool 256MiB、受保护外部 MySQL | 任一预检失败立即 `REFUSED`（退出码 3） |
| **S1** | P0 热点桶（同并发对照档） | `python p0v_harness.py hot-bucket p0 16 3 20` | `stock=1,000,000`；16 桶（桶 0 占 80%=800,000，其余 15 桶均分 20%）；`--users=same-bucket`（`bucket=0`，100% 命中桶 0）；`c=16`、`20s × 3`；关限流 | 任一轮出现 `consistency == "mismatch"`、`drain_capped`（`>180s` 或触达 `600s`）、`error_rate > 2%`、`sold_out > 0` 或 `mq_dlq_messages != 0` 立即停止 |
| **S2** | P0 换桶（同并发对照档） | `python p0v_harness.py fallback p0 16 3 20` | `stock=1,000,000`；16 桶（桶 0 为 `0`，其余 15 桶均分 100%，强制 100% 触发回退扣桶）；`--users=same-bucket`（`bucket=0`）；`c=16`、`20s × 3`；关限流 | 同 S1 |
| **S3** | （可选，待裁决）P0 峰值并发复核 | `hot-bucket p0 32 3 20` / `fallback p0 32 3 20` | 与 S1/S2 相同，仅并发取普通下单梯度峰值 `c=32`（详见第 7 节待裁决项 #1） | 同 S1 |
| **S4** | 故障 1：批内混合冲突 | `python p0v_harness.py fault-mixed` | P0 专属；`stock=1,000`，Redis 预扣至 `850`；先停应用入队 200 条交错消息（100 新单 + 50 重投 `orderId` + 50 重复 `userId` 新 `orderId`），确认 `ready=200, consumers=0` 后启动 P0 | `pre_queue` 不满足记 `invalid`；任一对账项不符记 `mismatch` 并写 `SCENE_HOLD` |
| **S5** | 故障 2：消费中途强杀重启 | `python p0v_harness.py fault-kill 32 15` | P0 专属；`stock=100,000`；`load_ids.py` `c=32` 持续 `15s`（`unique`）；仅当打中在途窗口时发 `docker kill --signal=KILL ve-p0v-app` | 未打中在途窗口记 `invalid`（绝不补杀）；重启后对账不符记 `mismatch` 并写 `SCENE_HOLD` |
| **S6** | 故障 3：万单超时退库 + 重放 + Redis 断连 | `python p0v_harness.py fault-refund 10000 5` | P0 专属；Part A：停应用灌入 10,000 条过期 20 分钟未核销单，起应用测批量扫表与 Pipeline 退库，再重放 100 条已发送 `REDIS_REFUND`；Part B：重灌 10,000 条，打中 `sent > 0 && pending > 1000` 窗口后 `docker stop ve-p0v-redis` 持续 `5s` 再拉起 | Part B 未打中窗口或日志无 Redis 报错记 `invalid`；任一超退或恢复后对账不符记 `mismatch` 并写 `SCENE_HOLD` |

---

## 3. 旧/新对照适用范围与不可比边界

1. **普通下单（已完成）**：`main`（`86dbf35e`，8 消费者）与 P0（`50c1161a`，4 消费者）均已在 `c16 × 20s × 3` 隔离实测；二者同并发但消费者数不同（8 vs 4），不能掩盖该差异。
2. **`hot-bucket` 与 `fallback` 的旧/新对照边界**：
   - **不可直接用 `main` 跑 `c16 × 20s`（~10.9 万单）做现场对照**：此前 `main` 热点桶在 600s 排空上限时尚未排完（后经排空补对账确认 109,177 单）；`main` 历史 `fallback` 仅约 `53 单/秒`，若灌入 ~10.9 万单将需要 **>34 分钟**排空，必然触发 `DRAIN_CAP=600s` 截断，无法形成有效同窗口对照。
   - **适用范围**：
     - S1 / S2（P0 `c16`）首先与 P0 自身 `unique c16`（~5,725 TPS）做**同并发、同消费者数（4）、同工具**横向退化检查（验证 `hot-bucket` / `fallback` 是否消除了单桶行锁阻塞与逐单回滚风暴）；
     - 与 `main` 历史 `hot-bucket`（141.09 TPS）/ `fallback`（52.97 TPS）对比时，必须显式标注“历史环境/限流口径与消费者数不同，仅作量级参考，非同窗口严格 A/B”；
     - 如需在 EE317 隔离栈补一组严格同窗口 `main` vs P0 对照，必须另定受控短窗口或固定请求数（例如 5,000 单，保证 `main` 在 180s 内排空），详见第 7 节待裁决项 #2，**本方案不擅自扩大范围**。
3. **故障恢复（S4 / S5 / S6）**：**仅适用于 P0（`50c1161a`）**，验证 P0 新增机制（批内混合冲突补偿、微批未 ACK 强杀重投、覆盖索引扫表 + Pipeline 退库与 Redis 断连恢复）的正确性，不做 `main` 故障对照。

---

## 4. 各故障窗口的可核验判据与逐单对账方式

### 4.1 故障 1：`fault-mixed`（批内混合冲突）
- **前置窗口判据**：入队完成且 `ve-p0v-app` 未启动时，RabbitMQ 管理接口读回 `ready == 200` 且 `consumers == 0`（确保 200 条交错消息同时在队列中，真正命中 P0 批消费混合冲突路径，而非跨批串行消费）。
- **恢复与逐单对账判据（全部满足为 `match`）**：
  1. `order.create.queue` 排空（`ready == 0, unacked == 0`）且 `order.dlq.queue == 0`；
  2. `tb_voucher_order` 总行数 `== 100`，且精确核对主键集合：`id BETWEEN base_order AND base_order+99` 命中 `100` 行，`id BETWEEN base_order+500 AND base_order+549` 命中 `0` 行（绝不写入重复用户的新单号）；
  3. `(user_id, voucher_id)` 重复对数 `== 0`；
  4. `tb_voucher_stock_bucket` 总剩余库存 `== 900` 且无负桶；
  5. `tb_local_message(biz_type='REDIS_REFUND')`：`status=1` 精确等于 `50`、`status=0` 等于 `0`（仅补偿 50 条重复 `userId` 新单，绝不误补 50 条重投 `orderId`）；
  6. Redis：`GET seckill:stock:1 == 900` 且 `SCARD seckill:refund:1 == 50`。

### 4.2 故障 2：`fault-kill`（消费中途 `SIGKILL` 强杀重启）
- **在途故障窗口判据（缺一不可，否则返回 `invalid` 且不杀容器）**：
  1. `load_ids.py` 仍在运行（`proc.poll() is None`）；
  2. `SELECT COUNT(*) FROM tb_voucher_order > 0`（已开始落库）；
  3. `order.create.queue` 的 `ready + unacked > 0`（队列仍有在途/未 ACK 批次）；
  4. 记录命中时刻 `host_pid`、`orders_now`、`ready`、`unacked`、`elapsed_since_load_start_sec`；
  5. 执行 `docker kill --signal=KILL ve-p0v-app` 后验证容器非运行态且 `ExitCode != 0`（预期 `137`）。
- **重启恢复与逐单对账判据（全部满足为 `match`）**：
  1. `docker start ve-p0v-app` 后 `/api/voucher/1` 就绪、`order.create.queue` 消费者恢复为 `4`、队列完全排空（`ready == 0, unacked == 0`）、`order.dlq.queue == 0`；
  2. **确认单零丢失**：将 `kill-ids.txt`（HTTP 200 返回的 `orderId`）灌入 `p0v_http_ok`，`LEFT JOIN tb_voucher_order` 缺失数 `missing_confirmed == 0`；
  3. **零重复、零超卖、DB 库存守恒**：`duplicate_confirmed_ids == 0`、`duplicate_pairs == 0`、`negative_buckets == 0`、`db_stock == stock - orders`；
  4. **额外落库全可归因**：将 `kill-unc.txt`（客户端发包后因强杀断连导致的 `err_eof`/`err_reset` 等未确认请求 `userId`）灌入 `p0v_uncertain_user`，`tb_voucher_order` 中不在 `p0v_http_ok` 也不在 `p0v_uncertain_user` 的不明订单 `extra_orders_not_uncertain == 0`；
  5. **强杀瞬间 Redis-DB 架构边界显式核算**：
     - `redis_stock == stock - SCARD(seckill:order:1)`（Redis 自身守恒）；
     - `redis_db_gap = redis_users - orders` 必须满足 `redis_db_gap >= 0`（绝不超卖）、`redis_db_gap == db_stock - redis_stock` 且 `redis_db_gap <= uncertain_responses`（仅允许来自“已过 Redis Lua 预扣、尚未完成 MQ 发布即遇 `SIGKILL`”的在途未确认请求，该窗口属已知少卖/待对账边界，必须在报告中如实单列）。

### 4.3 故障 3：`fault-refund`（10,000 单集中超时退库 + 重放 + Redis 断连）
- **Part A（10,000 单集中退库 + 100 条幂等重放）**：
  - **前置**：停 `ve-p0v-app` 后灌入 10,000 条 20 分钟前创建的 `status=0` 订单（均匀分布 16 桶，各 625 条），`db_stock=0`、`redis_stock=0`、`SCARD seckill:order:1 == 10000`、`seckill:refund:1` 为空；验证前置成立后再启 `ve-p0v-app`（消除灌数与扫表竞态）。
  - **判据**：全部订单转为 `status=3`，`tb_local_message(REDIS_REFUND, status=1) == 10000`；`db_stock == 10000`、`redis_stock == 10000`、`SCARD seckill:order:1 == 0`、`SCARD seckill:refund:1 == 10000`；将 100 条已发送记录改回 `status=0` 重放后，待发归 0 且 `redis_stock` 仍精确为 `10000`（无多退）。
- **Part B（真实中途 Redis 断连恢复）**：
  - **窗口判据**：停应用重灌 10,000 条后启动 P0，必须观测到 `sent_now > 0` 且 `pending_now > 1000` 才执行 `docker stop ve-p0v-redis` 持续 `5s`；必须确认 `ve-p0v-redis` 处于非运行态、`ve-p0v-app` 近 30s 日志出现 Redis/连接异常标记、且断连期间 `pending_during > 0`（否则判 `invalid`）。
  - **恢复判据**：`docker start ve-p0v-redis` 并复验容器标签后，全部 `REDIS_REFUND` 排空（`status=0` 归 0、`status=1 == 10000`），最终 `db_stock == 10000`、`final_redis_stock == 10000`、`SCARD seckill:order:1 == 0`、`SCARD seckill:refund:1 == 10000`、`over_refund == false`。

---

## 5. 统一指标口径、分母与一致性字段

每次 `hot-bucket` / `fallback` 运行的 JSON 均强制输出以下字段及精确分母：

| 指标 | JSON 字段 | 精确定义与分母 |
|---|---|---|
| 接口成功 QPS | `entry_success_qps` | `http_cats.success / inject_sec`（`inject_sec` 为 `run_load` 实际执行墙时） |
| 完整响应 P50 / P99 | `resp_p50_ms` / `resp_p99_ms` | `latency_metric = "full_response_ms"`，仅统计 `success` 请求，自 `writer.write` 至读完完整 HTTP 响应体（不再使用误导性的 `ttfb` 命名） |
| 端到端落库 TPS | `persisted_tps` | `orders_persisted / (inject_sec + drain_sec)`；其中 `drain_sec` 为停压后至最后一笔新单落库的真实时长（零积压时为 `0.0`）；另附 `persisted_tps_including_verify`（分母含 `drain_verify_sec` 3 次稳态确认墙时）用于与 21:50 旧记录同口径比对 |
| 纯排空 TPS | `drain_only_tps` | `drain_orders / drain_sec`（`drain_orders = max(orders_persisted - orders_at_inject_end, 0)`）；当 `drain_orders == 0` 或 `drain_sec <= 0` 时输出 `null` |
| 异常与超时分类 | `error_total`、`error_rate`、`error_breakdown` | `error_rate = error_total / total_requests`；拆分为 `err_timeout`、`err_eof`、`err_reset`、`err_io`、`err_parse`、`err_other` 与 `http_<status>`；`429`/`503` 单列于 `http_cats`；正常关连接重连单列于 `keepalive_reconnects` |
| 一致性与分桶证据 | `consistency`、`reconcile`、`bucket_stocks_after`、`bucket0_deducted`、`consume_log_rows`、`local_msg_rows`、`mq_dlq_messages` | 确认单 100% 落库、无重复、无负桶、DB/Redis 库存守恒、`dlq == 0`；并验证 `hot-bucket` 实际扣减桶 0、`fallback` 桶 0 保持 0 且全部从桶 1..15 扣减、P0 下 `consume_log_rows == 0` |

---

## 6. 接近瓶颈时的硬件与资源 / JVM / MQ / MySQL 指标

### 6.1 可采集项（已接入 `p0v_harness.py`）
- **容器资源（`docker_stats`）**：`ve-p0v-app`、`ve-p0v-mysql`、`ve-p0v-redis`、`ve-p0v-mq` 的 `CPUPerc`、`MemUsage`、`MemPerc`、`NetIO`、`BlockIO`、`PIDs`（压测期每 3s 采样，保留尾部 16 条）。
- **MySQL 指标**：
  - cgroup：`mysql_cpu_ms`（`cpu.stat`）、`io_write_mb` / `io_write_ops` / `io_read_mb` / `io_read_ops`（`io.stat`）；
  - 事务与锁：`tx_commit_delta`、`tx_rollback_delta`、`tx_per_order`（已扣除 `probe_statements`）、`row_lock_waits`、`row_lock_time_ms`、`row_lock_time_max_ms`、`deadlocks_delta`；
  - 日志与缓冲池：`innodb_log_writes_delta`、`innodb_os_log_fsyncs_delta`、`innodb_bp_reads_delta`、`innodb_bp_read_requests_delta`、`mysql_threads_running_end`、`mysql_threads_connected_end`。
- **RabbitMQ 指标**：`mq_ready_max`、`mq_unacked_max`、`mq_dlq_messages`、`mq_stats_delta`（`publish` / `deliver_get` / `ack` / `redeliver`）。
- **Redis 指标（`redis_metrics`）**：`commands_delta`、`used_memory_end`、`used_memory_peak`、`evicted_keys_end`（应为 `0`）、`rejected_connections_end`（应为 `0`）。
- **JVM 指标（`jvm_metrics`）**：
  - 容器 `/proc/1/status`：`proc_vmrss`、`proc_vmsize`、`proc_threads`；
  - 若 JAR 暴露 `/actuator/prometheus`，自动只读抓取 `jvm_memory_used_bytes{area="heap"}`、`jvm_gc_pause_seconds_*`、`jvm_threads_live_threads`、`hikaricp_connections_*`、`tomcat_threads_*`；未暴露则诚实写入 `unavailable_metrics`，绝不伪造。

### 6.2 不可采集项（单列，写入每轮 JSON 的 `unavailable_metrics`）
1. **宿主机物理 NVMe/SSD 磁盘队列深度与真实 `await` 延迟**：容器内无宿主机块设备特权权限，无法采集（由 MySQL cgroup `io.stat` 的 `wbytes`/`wios` 替代观测写放大）。
2. **宿主机 CPU 实时主频、温度降频与硬件 PMU 缓存命中率（`perf`）**：容器内无权限采集。
3. **JDK 原生 `jstat` / `jcmd` GC 停顿直方图与 Safepoint 日志**：固定运行镜像为 `eclipse-temurin:17-jre`（无 JDK 诊断命令），且未改启动参数加 `-Xlog:gc*`；若 `/actuator/prometheus` 未开启，则细粒度 GC 停顿与 Hikari/Tomcat 池占用记为不可采集。
4. **MySQL `performance_schema` 逐条 SQL Digest 耗时分布**：隔离默认配置未开启该额外开销项。

---

## 7. 原方案风险、不可比点与待裁决事项（不自行扩大范围）

以下 3 项发现均基于对 `4909a4a0` / `5c453ec2` 源码与 21:50 实测的核对，**本轮不自行拍板扩大范围，请独立 Chat 复核并由乐宝裁决**：

1. **待裁决 #1：`hot-bucket` 与 `fallback` 是否在 `c16` 之外补跑 `c32`？**
   - **依据**：普通下单梯度中 P0 峰值在 `c32`（~5,708 TPS，含核验墙时），而 A/B 与旧版对照档在 `c16`。本方案默认仅安排 `c16`（S1/S2）以保持与普通下单 A/B 同并发；若需验证热点锁竞争/换桶在 P0 峰值并发下的表现，可批准追加 S3（`c32 × 20s × 3`）。
2. **待裁决 #2：是否需要在 EE317 隔离栈补跑受控短窗口的 `main`（`86dbf35e`）`hot-bucket` / `fallback` 对照？**
   - **依据**：`main` 在 `c16 × 20s` 下 `fallback`（~53 TPS）排空需 >34 分钟，必然撞穿 `DRAIN_CAP=600s`，直接跑不可比。建议 **选项 A（推荐）**：S1/S2 只跑 P0，并与 P0 `unique c16` 同口径横向对比、与 `main` 历史值仅作量级参考；若坚持同机隔离新旧直比，则选 **选项 B**：另行审批固定小规模（如 `5s` 或固定 5,000 单）单独对照。
3. **待裁决 #3：`fault-kill` 中 `redis_db_gap > 0` 的验收口径确认**
   - **依据**：P0（与 `main` 相同）先执行 Redis Lua 预扣再投递 RabbitMQ，因此 `SIGKILL` 命中“Lua 已扣、MQ 未发”瞬间时，天然存在极少量 `redis_db_gap > 0`（少卖而非超卖，所有已返回 HTTP 200 的确认单仍 100% 落库）。原 `p0v_harness.py` 的 `reconcile()` 将 `redis_stock == db_stock` 写进 `stock_conserved`，会在真实强杀窗口下把合法的少卖间隙误判为失败。本版本已在 `fault_kill()` 中将其细化为：`missing_confirmed == 0`、`db_stock == stock - orders`、`extra_orders_not_uncertain == 0`、`0 <= redis_db_gap == db_stock - redis_stock <= uncertain_responses`。请独立 Chat 核认该判据是否符合验收预期。
