# P2 独立候选分支 Handoff：`perf/p2-reactive-edge`

> **状态声明**：本分支基于 `main`（`86dbf35e314dcd4e128261acd76de47263ad03f4`）独立拉出，**尚未在本地隔离环境执行编译、单测、同口径压测与故障注入**，当前无实测数据，未通过验收。不覆盖、不合并 `main` 或 `perf/p0-batch-consumer`。

## 1. 本分支范围（严格剥离对 P0/P1 的依赖）

本分支仅实施 P2 中**不依赖 P0 实测数据、不依赖尚未裁决/交付的 P1 代码**的部分：

1. **Servlet 3.1+ 非阻塞接入 + Lettuce 原生异步 Lua 执行 + 阻塞 MQ 投递隔离**
   - `AsyncEdgeConfig`：配置有界 `mqPublishExecutor`（默认 `8/16/1024`，`AbortPolicy`，透传 MDC `traceId`）与 Spring MVC 异步超时（默认 15s）。
   - `AsyncRedisLuaExecutor`：复用 `LettuceConnectionFactory` 的单机配置建立原生 `StatefulRedisConnection<String, String>`，通过 `RedisAsyncCommands.evalsha` 在 Netty EventLoop 非阻塞执行 `token_bucket.lua` / `seckill.lua` / `seckill_rollback.lua`（全部继续经 `LuaScripts.loadLong` 加载为 `StaticScriptSource`），遇 `NOSCRIPT` 自动异步回退 `eval`；命令超时默认 2s，故障快速失败。
   - `AsyncSeckillEdgeService`：
     - 429 限流拒绝路径与 503 Fail-Closed 路径全程不阻塞 Tomcat 工作线程、不占用 `mqPublishExecutor`；
     - 预扣成功后将阻塞型 `RabbitTemplate.convertAndSend` 隔离至 `mqPublishExecutor`，热路径直接拼装紧凑 JSON（避免每单 `HashMap` + Hutool 反射序列化）；
     - `mqPublishExecutor` 队列满（`RejectedExecutionException`）或 MQ 投递异常时，异步执行 `seckill_rollback.lua` 回补 Redis 库存并返回与 `main` 一致的兜底文案。
   - `VoucherOrderController`：`POST /api/voucher/{id}/seckill` 返回 `CompletableFuture<String>`，支持 `--seckill.edge.async-enabled=false` 退回同步路径，便于同一 jar 内单变量 A/B 对照。原有 `VoucherOrderServiceImpl.seckillByRedis` 与 `RateLimiter.tryAcquire` 保持不动，兼容全部既有测试与 `monitoring/` 监控面板。
   - `application-p2-edge.yml`：可选 profile，补充 Tomcat NIO 连接复用与 P2 线程池参数，**不改动** `global-rate=180` / `concurrency=8` / `hikari=10`。

2. **MySQL 8.0 双 1 组提交与 Redo Log 独立覆盖配置**
   - `docker-compose.p2-mysql.yml`：严格保持 `innodb_flush_log_at_trx_commit=1` 与 `sync_binlog=1`，仅增加 `innodb_redo_log_capacity=512M`、`binlog_group_commit_sync_delay=200`（μs）、`binlog_group_commit_sync_no_delay_count=32`、`innodb_flush_neighbors=0`、`innodb_io_capacity=2000/4000`。

3. **自动化测试、压测与故障注入脚本**
   - `src/test/java/com/engine/voucher/P2AsyncEdgeTest.java`
   - `bench/p2_bench.py`
   - `bench/p2_fault_injection.py`

## 2. 依赖边界（明确未做项）

- **依赖 P0 正式验收的部分**：本分支仍运行在 `main` 的单行 MQ 消费者（180/s 限流、8 消费者、10 Hikari 连接池）之上。因此，**端到端落库 TPS 上限无法单靠 P2 突破**，需等 P0 批量落库完成独立验收并合流后，再复测 P0 + P2 叠加下的 MySQL Group Commit 收益。
- **依赖 P1 用户裁决与交付的部分**：Redis 限流/预扣合并脚本、热路径削减 MQ/Confirm 往返、以及此前待裁决的 P1 分支基线与 Publisher Confirm 方案**均未视为已批准，本分支零引入**。

## 3. 预计 vs 实测（严格分离）

| 指标 | 预期变化（仅理论预估，非结论） | 实测状态 |
|---|---|---|
| 4000/s+ 过载场景 HTTP 429 服务端 P99 | Tomcat 工作线程不再因 Redis RTT 阻塞，过载拒绝延迟与线程占用预期下降 | **待本地实测** |
| 正常负载（≤180/s）成功请求 P99 | 与 `main` 持平或略降（需警惕 `CompletableFuture` 线程切换引入微秒级开销） | **待本地实测** |
| 端到端实际落库 TPS | 受 `main` 单行消费者限制，单独测 P2 预期与 `main` 接近；叠加 P0 后 Group Commit 才有显著放大空间 | **待本地实测** |
| 零超卖 / 一人一单 / 429 vs 503 语义 | 100% 保持不变 | **待本地实测** |

## 4. 一致性取舍、生产风险与兜底

| 改动点 | 一致性取舍 | 生产风险 | 预防与兜底 |
|---|---|---|---|
| `binlog_group_commit_sync_delay=200`（μs） | **未放松双 1**（`trx_commit=1` + `sync_binlog=1` 均保留），不增加掉电丢数据窗口；仅在低并发单事务时增加最多 0.2ms 提交等待 | 低并发时单事务 RT 略增（≤0.2ms） | 配合 `binlog_group_commit_sync_no_delay_count=32` 封顶高并发等待；压测若无收益可直接置 0 |
| `AsyncRedisLuaExecutor` 单连接异步复用 | 不改变 Lua 原子性 | 1）Redis 重启或 `SCRIPT FLUSH` 触发 `NOSCRIPT`；2）单连接遇到大慢命令会产生队头阻塞 | 1）内置 `NOSCRIPT -> EVAL` 异步自动回退；2）秒杀 Lua 均为 O(1) 短脚本且配置 `redis-command-timeout-ms=2000` 快速失败（503 Fail-Closed） |
| `mqPublishExecutor` 有界队列（`AbortPolicy`） | 队列满时拒绝投递并触发 `seckill_rollback.lua` 回补 Redis，不超卖 | 1）回滚若恰逢 Redis 瞬断可能导致短时少卖；2）MQ 投递超时存在「broker 已收但客户端异常」不确定窗口 | 1）保留 `CorrelationData` + `RabbitConfirmConfig` 回调兜底；2）消费端 `tb_mq_consume_log` + `uk_user_voucher` 保证幂等；3）定时对账兜底极端少卖 |
| Servlet Async（`CompletableFuture`） | 不改变业务状态机与落库一致性 | 若 `mvc-async-timeout-ms` 过短可能提前返回 503 而后台任务仍在跑 | 默认 15s 远大于 Redis 2s 超时；并保留 `--seckill.edge.async-enabled=false` 一键回退开关 |

## 5. 本地隔离环境复现与验收步骤

> 严禁在共享环境执行容器启停或清空数据；建议新建独立 worktree 切到本分支执行。

```bash
# 1. 编译与全量单测（含新增 P2AsyncEdgeTest + 既有 36 个测试）
mvn test
mvn -DskipTests package

# 2. （可选）在隔离环境启用 MySQL 双 1 Group Commit 覆盖配置
docker compose -f docker-compose.yml -f docker-compose.p2-mysql.yml up -d

# 3. 确定性故障注入（SCRIPT FLUSH / Redis 停机 503 / MQ 停机回滚 / MySQL 双 1 核验）
# 先启动应用：java -jar target/voucher-engine-1.0.0.jar --spring.profiles.active=p2-edge
python bench/p2_fault_injection.py --confirm-isolated

# 4. 同口径 A/B 压测（同一 jar 对比 sync vs async+p2-edge）
python bench/p2_bench.py --jar target/voucher-engine-1.0.0.jar --mode sync  --tag p2-sync
python bench/p2_bench.py --jar target/voucher-engine-1.0.0.jar --mode async --tag p2-async
```
