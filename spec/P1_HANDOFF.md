# P1 Handoff：合并 Lua（Redis 2 RTT → 1 RTT）+ 零反射序列化 + MQ 通道缓存

> **状态声明**：云端仅完成代码、单测、压测与故障注入脚本交付，**尚无本地实测数据**。下文所有吞吐/延迟提升区间均为**预计值**，不得当作验收结论；P0 实测尚未完成，本分支**不引用 P0 预计 TPS**。

## 1. 交付范围与分支状态

- **独立候选分支**：`perf/p1-unified-lua-mq`（基于 `main` @ `86dbf35e314dcd4e128261acd76de47263ad03f4`，未合并/覆盖 `main` 或 `perf/p0-batch-consumer`）
- **核心改动（全部为可独立交付、不放宽一致性和确认语义的部分）**：
  1. `src/main/resources/lua/seckill_unified.lua`：单次 Redis `EVALSHA` 原子执行「参数校验 → 用户令牌桶 → 全局令牌桶 → 库存校验 → 一人一单去重 → 扣库存 + 写集合」，将抢券入口 Redis 往返从 **2 RTT 降至 1 RTT**；保持既有 Redis Key 命名 100% 兼容（`warmup` / `rollback` / `refund_outbox` / 原单测均不受影响）。
  2. `src/main/java/com/engine/voucher/service/UnifiedSeckillService.java`：
     - 通过 `LuaScripts.loadLong("lua/seckill_unified.lua")` 静态加载（`StaticScriptSource`，杜绝嵌套 jar stat 全局锁）；
     - 零反射紧凑 JSON 字符串构造替代热路径 `HashMap + JSONUtil.toJsonStr`；
     - 完整保留 `MDC traceId` 透传、`CorrelationData("SECKILL:" + orderId + ":" + voucherId + ":" + userId)`、`publisher-confirm-type=correlated`、`publisher-returns=true`、`template.mandatory=true` 及异常时 `seckill_rollback.lua` 回滚。
  3. `src/main/java/com/engine/voucher/controller/VoucherOrderController.java`：新增 `seckill.p1.unified-lua-enabled` 开关（本分支默认 `true`，设 `false` 可同 jar 切回 `main` 原 2-RTT 路径做单变量 A/B）。
  4. `src/main/resources/application-p1-mq.yml`：可选 MQ 通道缓存优化 Profile（`cache.channel.size: 64`、`checkout-timeout: 5000`），**严格保留** `correlated` Confirm 与 `mandatory` Return 语义。
  5. 自动化测试与验证脚本：
     - `src/test/java/com/engine/voucher/P1UnifiedLuaTest.java`
     - `bench/p1_bench.py`（8 进程开环同 jar A/B 压测）
     - `bench/p1_fault_injection.py`（隔离环境 Redis / RabbitMQ stop/start 故障注入）

## 2. 预计 vs 实测（严格分开）

| 维度 | `main` 已有实测基线（参考） | P1 预计收益（非实测） | P1 实测结果 |
|---|---|---|---|
| 入口 Redis RTT（每笔放行请求） | 2 RTT（`token_bucket.lua` + `seckill.lua`） | **1 RTT**（减少 50% Redis 往返与网络/编解码开销） | **待本地实测** |
| HTTP 入口 P99（高负载过载/放行） | 4000/s 下 `srv` P99：成功 24.1ms / 429 13.8ms（`a09814c2`） | 预计成功路径 `srv` P99 降低 ~15%–35%；入口放行上限预计提升 ~1.4x–1.8x（调高限流阈值测上限时） | **待本地实测** |
| MySQL 实际落库 TPS | ~180 TPS（8 消费者 + 16 桶，受限流 180/s 与下游写盘约束） | **基本不变**（P1 优化入口热路径，不改变下游消费落库瓶颈；完整端到端提速需与 P0 批量消费叠加） | **待本地实测** |
| 正确性与一致性 | 零超卖、一人一单、429/503 分离、Confirm+回滚 | **100% 保持不变** | **待本地实测** |

## 3. 一致性取舍、拓扑边界与生产兜底

- **本轮 P1 独立候选分支舍弃了一致性吗？**
  - **零舍弃**：合并 Lua 反而将原本跨 2 次 RTT 的「限流扣令牌 → 扣库存」进一步收敛到单次原子执行；RabbitMQ Publisher Confirm（`correlated` + `returns` + `mandatory`）与 `seckill_rollback.lua` 保持原样。
- **已知拓扑边界（Redis Cluster）**：
  - 为兼容仓库既有 Key（`rate:seckill:{limit}:*` 与 `seckill:stock:<vid>` / `seckill:order:<vid>`），本脚本在单机 Redis（仓库默认 `docker-compose.yml`）直接可用；
  - 若生产迁移至 Redis Cluster，4 个 Key 不在同一 Hash Slot，会触发 `CROSSSLOT` 错误。生产迁移方案：将活动级限流与库存/已购集合统一到同一 Hash Tag（如 `{v:<vid>}`），或将全局限流拆回独立调用（仅合并单券相关 Key）。
- **关于“放宽 RabbitMQ Publisher Confirm”的一致性权衡（未实施，待用户裁决）**：
  - 若未来选择关闭 Confirm 或改异步批量确认，入口发布吞吐可进一步提升，但会引入「Broker 宕机/路由失败导致消息丢失 → Redis 已扣减但 MySQL 永远不落库（少卖 + 用户假成功）」的窗口；
  - 生产兜底依赖：定时对账任务比对 `seckill:order:<vid>` 与 `tb_voucher_order`（补偿或补单），以及客户端查询订单状态的最终一致提示。

## 4. 待用户裁决的两项关键选择

在推进后续合流或 MQ 确认策略调整前，以下两项均**未视为已批准**：

1. **P1 最终分支基线选择**
   - **选项 A（当前做法 / 推荐）**：先基于 `main` 独立开发并完成单变量隔离压测；待本地 P0 正式验收通过后再 rebase / 合流到 P0，避免 P0 未定稿导致的变量污染与返工。
   - **选项 B**：等待 P0 正式验收合入后再基于 P0 重做 P1 联调。
   - **依据**：单变量 A/B 才能准确归因 P1 入口收益，不与 P0 消费端变更混杂。

2. **RabbitMQ Publisher Confirm 策略选择**
   - **选项 A（当前默认 / 推荐）**：保持 `correlated` + `returns` + `mandatory` + `seckill_rollback.lua`，仅优化通道缓存（`p1-mq` Profile）。零一致性回退，生产级故障注入无丢单/少卖窗口。
   - **选项 B**：在明确接受少卖窗口与定时对账兜底的前提下，压测对比关闭 Confirm（`none`）作为极限吞吐对照档（仅作实验，不作默认生产配置）。
   - **依据**：秒杀入口实测主瓶颈此前在下游 MySQL 单条落库与客户端事件循环，而非 `correlated` 异步回调本身；优先用 `p1-mq` 测出实测拐点后再决定是否值得牺牲确认语义。

## 5. 本地复现与验收命令（仅限独立隔离环境）

```bash
# 1. 检出分支并编译
git fetch origin
git checkout perf/p1-unified-lua-mq
mvn -DskipTests package

# 2. 运行 P1 专项测试与全量回归
mvn test -Dtest=P1UnifiedLuaTest,LuaScriptsTest,RateLimiterTest

# 3. 同 jar 单变量开环 A/B 压测（默认限流 180/s 对照 + 可选高阈值入口上限对照）
python bench/p1_bench.py --jar target/voucher-engine-1.0.0.jar --rates 180,1000,2000,4000 --seconds 20 --reps 3
python bench/p1_bench.py --jar target/voucher-engine-1.0.0.jar --rates 1000,2000,4000 --seconds 20 --reps 3 --global-rate 20000 --global-capacity 20000

# 4. 隔离环境故障注入（必须显式传 --confirm-isolated）
python bench/p1_fault_injection.py --confirm-isolated --stock 200
```
