# Voucher Frozen Baseline Capacity Audit & Readiness Feed (`VOUCHER-FROZEN-CAPACITY-1230`)

- **Task ID**: `VOUCHER-FROZEN-CAPACITY-1230`
- **Leader**: EE317 Antigravity Desktop Gemini Neon (XHigh) (`dalebao516` Google AI Pro，仅本会话既有额度，无额外模型/账号/回退)
- **Protocol**: `v1.3.0`（已读 v1.3.0 / 资源卡；本轮由我在上述范围与资源执行，交回 PR #6 及原会话）
- **Main Repository State (`D:/wyl/voucher-engine-p0-fix-20261213`)**: `main` 固定于 **`ff5aedd2d31f81d969f21cdd1ad0b8ea1dbdb3ce`**，工作树干净，**未改动 `main` 与 `README.md`**。
- **Isolated Frozen Worktree**: `D:/wyl/voucher-engine-wt-frozen-1230`（detached HEAD，零业务代码修改）
- **Candidate Frozen Business SHA**: **`565e3c0c7b087f0e36ae6740d1854ec061c37390`**
- **Built Frozen Artifact JAR SHA-256**: `194e789d7c778fef0a2e555d4f9236ac0f72f3ecd1188f0be2b36b76bc784ebb`（`target/voucher-engine-1.0.0.jar`，97 个 `BOOT-INF/lib` 依赖已离线解压供 `DrainBenchLauncher` 复用）
- **Status**: **Milestone 0 离线审计与准备已完成（SHA 差异核对、已有 B0 证据核验、Node.js vs Java 对比、隔离工作树与 6 队列 fail-closed 采集器 10/10 单测通过）；因：①需先向 Owner/Dot 明确报告 `df87f19` 与 `565e3c0` 间含前置 `c56cdd8` 差异，②EE317 当前 Windows 仅约 2.1 GB 可用物理内存（Commit 63–67.7 GB），本轮严格遵红线暂未启动 5 容器重型压测，待确认 SHA 并待主机内存恢复安全余量后立即执行最小必要三指标实测。**

---

## 一、原学习封板 `df87f19` vs `565e3c0` 精确差异核对（请确认目标 SHA）

按交接要求优先核对历史提交链 `df87f19 -> c56cdd8 -> 565e3c0 -> 409c846 -> d409a62 -> 11aa749 -> c4aa42f`：

1. **原学习封板 `df87f19d0e70cd08b14719b851a8f60ac075ce05`**：业务代码等同 `a5755ed`（原单队列 + 16 桶 + `status=4` 墓碑占位但 `uk_user_voucher(user_id, voucher_id)` 未排除 `status=4`）。
2. **父提交 `c56cdd8b6321dea2a7ab01edff1c6f00dea2d03a`**（`565e3c0` 之直接父提交，**非性能优化**）：
   - 仅修改 `RabbitConfirmConfig.java`（发布失败回调不再直接调用 `seckill_rollback.lua`，改为保留 Pending 交由恢复任务裁决）与 `VoucherOrderServiceImpl.java`（`catch (Exception publishFailure)` 异常分支不再直接回滚 Redis，改为保留 Pending）。
   - **对正常主链路零性能代码改动**（仅作用于失败回调与异常 `catch` 分支）。
3. **目标冻结候选 `565e3c0c7b087f0e36ae6740d1854ec061c37390`**（墓碑修复提交，**零性能优化**）：
   - 相比 `c56cdd8` 仅新增：`init.sql` & `spec/migrations/003_tombstone_active_unique_key.sql`（`STORED` 生成列 `active_user_id` + `uk_user_voucher(active_user_id, voucher_id)`）、`VoucherOrderMapper.java`（`status=5 -> 4` 原子抢占与 `countActiveByUserAndVoucher`）、`SeckillPendingRecoveryTask.java`（单事务原子墓碑抢占与 fail-closed）、`VoucherOrderServiceImpl.java`（同步 DB 路径过滤 `status != 4`）、以及 `RedisRefundRelayTask`/`VoucherCacheTask` 的 `@Value` 开关（默认均 `true`）。
   - **完全未纳入任何性能优化提交**：`409c846`（热路径优化 + 7 天 orderId 守卫/HSCAN 去重）、`d409a62`（4 分片队列 + 多连接消费池 + 单次 `SADD==0` Lua）、`11aa749`（`next_retry_time` 秒截断 + Tomcat/Pending 批量调优）、`c4aa42f`（`RabbitQueueInspector` 缺队列/缺字段 fail-closed）均**严格排除**。
4. **明确差异与已知历史可靠性缺口（本轮严禁擅自修改业务代码）**：
   - **差异上报**：Owner 原话为“仅加入 `active_user_id` 修复了墓碑 bug”，而历史提交 `565e3c0` 在 `df87f19` 之上**额外包含父提交 `c56cdd8`（迟到 NACK/RETURN/同步异常改走 Pending）**。因 `c56cdd8` 仅修改异常/失败路径、正常抢券主链路代码与 `df87f19` 完全一致且 `565e3c0` 为真实可追溯历史提交，建议锁定 **`565e3c0c7b087f0e36ae6740d1854ec061c37390`**；如 Owner 明确要求在 `df87f19` 上剥离 `c56cdd8` 另做合成提交，请指示。
   - **严格区分「普通负载对账通过」与「全部故障可靠性」**：冻结版 `565e3c0` 仍保留以下 3 项历史已知故障可靠性缺口（本轮不修复业务，报告中单独标注）：
     1. `seckill_rollback.lua` 无 7 天原子 `orderId` 退库守卫且 `SeckillPendingRecoveryTask` 无 HSCAN 批内去重（`409c846` 才补齐）；
     2. `RabbitQueueInspector` 在 AMQP `getQueueInfo==null` 或 Management HTTP 200 缺追踪队列/缺计数字段时仍默认记 `0`、非 fail-closed（`c4aa42f` 才补齐）；
     3. `OrderTimeoutScanTask` / `LocalMessageService` 的 `next_retry_time` 未做秒级截断（`11aa749` 才补齐）。

---

## 二、已有 B0 原始档案核查结论（回答 Owner 18:57 追问：是否已测过？能否直接复用？）

实查 `experiments/capacity-1229/results/b0_*` 及 `ve1229-runs.tar.gz` 对应清单与结果 JSON 后，**已有 B0 数据仅能作为历史摸底参考，无法直接满足本轮严格口径复用**，存在 5 项硬性缺口：

| 已有 B0 归档目录 | 实测 SHA | 已有结果 | 不能作为本轮完整严格结论的实质缺口 |
|---|---|---|---|
| `b0_http_c56cdd8` | `c56cdd8`（非 `565e3c0`） | `18k` 1/1 PASS（`http_p99=7.27ms`）；`24k` 实受理 `23,997.87/s`、`http_p99=16.74ms`，但 `disp_p99=420.0ms` (`lg_valid=False`) | ① SHA 缺 `active_user_id`；② 查 `409c846:run_bench.py` 当时**关闭了 `timeout-scan` 与 `reconcile`**；③ 仅用 512 lanes 触发发压器瓶颈，未测出服务端真实 HTTP 极限且无 3/3 复测；④ 未落盘原始 `/api/queues/%2f` JSON 与排序 Redis/DB 用户集 TSV |
| `b0_sustained_565e3c0` | `565e3c0`（JAR `659a2462...`） | `18k` 1/1 PASS（`17,925 TPS`, `http_p99=4.58ms`）；`21k` 1/1 FAIL（`lg_valid=True, disp_p99=0.11ms, http_p99=3.66ms, sust_pass=False`） | ① 当时**关闭了 `timeout-scan` 与 `reconcile`**；② 仅单轮无 3/3 稳定档复测，未精测 `18k/19k/20k` 临界档；③ 未落盘原始 `/api/queues/%2f` JSON 与排序 Redis/DB 用户集 TSV，旧采集器 `mq_queues_snapshot` 缺字段默认 0 |
| `b0_pure_drain_565e3c0` | `565e3c0`（JAR `659a2462...`） | `N=300k × 2`：`29,120.8 / 27,598.6 total TPS`（均 `28,359.7`），`28,514.8 / 32,860.8 steady`（均 `30,687.8`） | ① 当时**关闭了 `timeout-scan` 与 `reconcile`**；② 未落盘原始 `/api/queues/%2f` JSON 与排序 Redis/DB 用户集 TSV，未采用 fail-closed 6 队列校验采集器 |

- **结论**：已有 B0 数据帮助我们直接锁定搜索区间（HTTP 预期在 `20k–26k` 附近、持续落库在 `18k–21k` 区间、纯排空在 `28k–31k` 区间），可大幅减少盲爬轮次，但三项指标均须在**严格冻结配置 + `timeout-scan`/`reconcile` 全开 + fail-closed 采集器**下执行最小必要实测。

---

## 三、历史 Node.js 脚本 vs Java 新发压器对比与选型说明（供 Owner 学习）

| 对比维度 | 历史 Node.js 脚本（`experiments/archived-evidence/openloop-final/openloop_client.js`，911 行，演进自 `bench/load.js`） | Java 新发压器（`experiments/capacity-1229/tools/OpenLoopLoadGen.java`，772 行，经 1229 独立审查） |
|---|---|---|
| **发压架构与时钟** | 单线程 V8 事件循环，靠 `child_process.spawn` 多进程分摊（每进程 10 亿宽 userId 区间），`process.hrtime` + `wakeQueue` 开环调度，内置 `monitorEventLoopDelay` 监控 | 单 JVM 16 组多线程原生阻塞 Socket（1,024 / 2,048 lanes），`System.nanoTime()`（Linux `CLOCK_MONOTONIC`）严格开环发车 + 预热就绪屏障（Barrier） |
| **高 QPS 发压能力与 GC 开销** | 依赖 Node `http.Agent` 与 JS 字符串/对象分配，>20k QPS 时事件循环延迟与 V8 GC 压力显著上升；且硬编码目标 `cap-openloop-app:8081` 及历史 `f1` 文件契约 | 热路径全用原生 `byte[]` 与紧凑 `int[]` 直方图（10µs 精细分箱 + 1ms 粗分箱），零自动重试；`NullHttpServer` 2,048 lanes 实测 **`50k` 与 `65k` 发车 `disp_p99` 均仅 `0.14ms`、0 丢槽** |
| **对旧版默认 Tomcat `max-keep-alive-requests=100` 兼容** | 早期 `P0` 报告曾出现客户端忽略 `Connection: close` 导致 `0.98%` `err_eof`，后续修正为遵循关闭重连 | 已源码核实 `OpenLoopLoadGen.java:452-485`：**显式解析响应头 `Connection: close`，立即关闭旧 Socket 并在下一槽位透明重连，且将重连耗时真实计入 `http_resp_ms`**，既不制造假 EOF 也不掩盖默认 `max-keep-alive-requests=100` 的真实延迟代价 |
| **本轮选型** | 保留作历史对照与学习参考 | **选用经独审的 Java `OpenLoopLoadGen.java` + 6 队列 fail-closed 采集器 `run_bench_frozen.py`**（仅测试 harness 兼容旧实现，严禁对业务/Tomcat/MySQL/Redis/MQ 注入任何 V2 性能参数） |

---

## 四、冻结版运行配置边界与离线准备状态

- **严格冻结运行配置（零 V2 性能参数混入）**：
  - 硬件与容器隔离配额同 1229：App 12c (`0-11`, `3g`, `-Xms2g -Xmx2g G1GC`) / MySQL 6c (`12-17`, `2g`, **默认 `256M` Buffer Pool、无额外 Redo 参数**、双 1 + `REPEATABLE-READ`) / RabbitMQ 4c (`18-21`, `1536m`, `+S 4:4 +A 8`, **单队列 `order.create.queue` + 5 辅助 = 6 条持久化队列**) / Redis 2c (`22-23`, `1g`/`768mb`, AOF `everysec`/`noeviction`, **无 `--io-threads 2`**) / LoadGen 8c (`24-31`, `2g`/`1536m`, 1,024 或 2,048 lanes 校准)。
  - 业务启动参数（完全匹配 `565e3c0:application.yml`，**仅关闭限流**，不改生产默认）：
    `--seckill.rate-limit.enabled=false`、`--seckill.timeout-scan.enabled=true`、`--seckill.reconcile.enabled=true`、`--seckill.pending-recovery.enabled=true`、`--seckill.refund-relay.enabled=true`、`--seckill.cache-refresh.enabled=true`、`hikari=10`、`concurrency=4`、`batch-size=250`、`prefetch=500`、`receive-timeout-ms=10`、`pub=4×8/4cb`、`buckets=16`、**Tomcat 100% 默认（无 `app-extra`，默认 200 线程、`max-keep-alive-requests=100`）**。
- **已完成离线准备**：
  - 隔离工作树：`D:/wyl/voucher-engine-wt-frozen-1230`（`565e3c0`，clean）；
  - 离线构建产物 JAR：`194e789d7c778fef0a2e555d4f9236ac0f72f3ecd1188f0be2b36b76bc784ebb`（97 个 runtime JAR 已解包）；
  - 工具编译：`/tmp/ve1230-tools/{OpenLoopLoadGen,NullHttpServer,DrainBenchLauncher}.class` 针对 `565e3c0` 编译通过；
  - 隔离 fail-closed 采集脚本：`/tmp/ve1230-harness/run_bench_frozen.py`（基于 `ff5aedd:run_bench.py`，容器/卷名全隔离为 `ve1230-frozen-*`，移除 V2 专属 `--seckill.mq.order-queue-shards` 传参，额外校验 `db_non_zero_status_orders == 0`），6 队列 fail-closed 单测 **10/10 PASS**（日志落盘至 `D:/wyl/_archive/voucher-frozen-capacity-1230-raw-evidence/run_bench_frozen_fail_closed_parser.log`）。

---

## 五、主机实时资源状态与最小必要补测方案（待资源余量与 SHA 确认后启动）

- **实时主机资源检查**：
  - Windows 可用内存：**`~2.06–2.12 GB`**（`Committed = 63.1–67.7 GB / 114–122 GB`，主要占用：`WindowsTerminal` 3.46 GB、`vmmemWSL` 2.79 GB、`msedge` ~1.4 GB、`Antigravity`/`codex`/`ChatGPT`）；无 Studio 渲染进程；
  - WSL2 内部：`15 GiB available / 23 GiB`，`comfy-wan22-i2v-comfyui-1` 占 `6.69 GiB` 且空闲（`0.13%` CPU，严禁触动）。
  - **资源判断**：Windows 宿主机物理内存余量仅 ~2.1 GB，启动 5 容器（~5–6 GB 常驻内存）将触发宿主机频繁换页导致延迟失真，当前**先停在离线准备断点，不强跑重型压测**。
- **就绪的最小必要实测方案（一旦确认 `565e3c0` 且宿主机物理内存余量充足即执行）**：
  1. **Metric A（HTTP 15s 开环，2,048 lanes 避免客户端满槽）**：基于 B0 `18k`/`24k` 参考，先单轮梯度探测 `18k, 21k, 24k, 27k` 锁定临界档，再对最高通过档补做 **3/3 稳定复测**并确认首个 **`lg_valid=True` 的有效服务端失败档**；
  2. **Metric B（正常开环持续落库 30s，98% 窗口门槛，2,048 lanes）**：基于 B0 `18k` PASS / `21k` FAIL 参考，梯度探测 `16k, 18k, 19k, 20k, 21k` 定位临界，再对最高通过档补做 **3/3 稳定复测**与有效服务端首失败档确认；
  3. **Metric C（纯 MQ 积压排空，0 HTTP，单队列 `c4×b250`，`N=300,000 × 3`）**：真实 HTTP 预装持久化消息至 `order.create.queue` 确认 DB=0 & pending=0 后恢复消费，采集 3 轮总均与 10–90% 稳态 TPS（如实报告已测最高，不硬造失败档）。
  - 全部实测落盘原始 `samples`/`ids`/双方有序 pair TSV/Raw MySQL 导出/排序 Redis-DB 用户集 TSV/终态原始 `/api/queues/%2f` JSON 并打包至 `D:/wyl/_archive/voucher-frozen-capacity-1230-raw-evidence/`（带逐文件 `SHA256SUMS`，不推公开 Git）。

## 待确认与未验证项
- [ ] **待 Owner/Dot 确认冻结 SHA 差异**：是否确认锁定真实历史提交 `565e3c0c7b087f0e36ae6740d1854ec061c37390`（含父提交 `c56cdd8` 失败路径修复 + `active_user_id` 墓碑修复，零性能优化）？
- [ ] **待 EE317 宿主机可用物理内存恢复安全余量**（当前仅 ~2.1 GB）后启动三指标最小必要实测（未运行任何新压测，不冒充已验证）。
- [ ] 所有实测完成并经 Dot 独立验收后，按规则保留本地证据并安全清理本轮临时工作树 `D:/wyl/voucher-engine-wt-frozen-1230` 及临时目录（不改动 `main` `ff5aedd`，不合并 PR #6）。
