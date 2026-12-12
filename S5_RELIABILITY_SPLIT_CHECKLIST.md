# Fault2 S5 正常可靠性拆分测试方案与独立复核清单

本候选分支（`review/p0v-fault2-s5-backlog-20261212`，基于已静态通过的 `a6ff5c69f2d4e0f98818ee2cb12d2dcac20fa468`）仅包含测试清单与最小纯增量测试侧补丁，用于把 **已观测的正常关停期间账目完整性** 与 **尚未验证的应用正常重启后待办消息处理** 明确分开。

- **严格不变项**：冻结业务提交 `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`（JAR SHA-256 `6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8`）、MySQL/RabbitMQ/Redis 权限与网络/端口配置、`compose.fault2.template.yml`、`init.fault2.sql`、`p0v_harness.py`、`load_ids.py`、既有 `s5-restart` 及 S4/S6 场景代码与逐单对账指标均零改动。
- **环境与生命周期边界**：仅针对本地隔离合成环境 `ve-p0v-fault2-20261212`（`ve-p0vfault2-*`），仅使用正常容器生命周期 `docker stop` / `docker start`（严禁 `SIGKILL` / `docker kill`）；不触碰保留的 `SCENE_HOLD` 现场、旧现场或 Fin；本候选仅用于云端静态复核，不授权直接执行或清理现场。

---

## 1. 拆分口径：A（已观测，保留 INVALID）与 B（待验证，确定性场景）

### A. 正常关停期间账目完整性（已观测，保持 `INVALID`，不改判 PASS）

- **既有证据**：[`85d8971`](https://github.com/xiaolebao516/voucher-engine/commit/85d8971d2a12d7bbd72bd638a0af0a375b0148d9)（Fault2 `s5-restart`，`2026-12-12T07:38:47Z–07:41:27Z`，退出码 `4`，`verdict=INVALID`）。
  - 压测窗口命中 `07:40:26Z`（`orders=50,948`、`unacked=967`、`consumers=4`），随后对同一 `ve-p0vfault2-app` 正常 `docker stop` / `docker start`。
  - 停前与重启后最终订单数均为 `87,129`（增量 `+0`），确认缺失 `0`、多余订单 `0`、重复对 `0`、负库存桶 `0`、死信 `0`，DB 与 Redis 库存均为 `912,871`。
- **判定原则**：
  1. 维持本轮 `s5-restart` 为 **`INVALID`**，不改判 PASS、不弱化原 `recovery_evidence_ok` 或逐单对账指标、不靠碰运气重跑 `s5-restart`。
  2. 在保留现场被显式授权解除前，仅做 3 项只读核验即可闭合“正常 `SIGTERM` 排空 + RabbitMQ 管理统计迟滞”解释：
     - `ve-p0vfault2-app` 关停日志（`SIGTERM` 到达时间、Tomcat/Spring AMQP 排空完成时间 vs `docker inspect` 的 `FinishedAt`）；
     - `ve-p0vfault2-mq` 断开日志（connection/channel close 时间戳）及 `order.create.queue` 的 `message_stats` 总计（`publish` / `deliver` / `ack` / `redeliver`）；
     - `s5-restart.json` 内部时间戳（`window_hit.ts`、`FinishedAt`/`StartedAt`、`load_report` 结束时间）。

### B. 应用正常重启后待办消息处理（待验证，新增确定性场景 `s5b-restart-backlog`）

- **设计目标**：消除“正常 `docker stop` 期间在途消息恰好排空导致重启后无待办消息可处理”的时序运气，确定性地验证 **同一应用容器正常停启后，对停机期间积压在 `order.create.queue` 的持久化待办消息完成全量消费与逐单对账**。
- **口径边界（禁止混同）**：
  - 报告显式标注 `"evidence_scope": "normal_restart_backlog_processing"` 与 `"unacked_redelivery_proven": false`。
  - 本场景验证的是 **正常停启后的待办队列恢复处理与账目一致性**，**不声称** 证明了异常崩溃（`SIGKILL`）下的 unacked 强制重投。
- **合成数据隔离**：
  - `S5B_INITIAL_STOCK = 1000`，`S5B_SEED_ORDERS = 200`；
  - 合成 ID 段：`orderId = 550_001..550_200`、`userId = 650_000..650_199`、`bucketNo = userId % 16`（且 `650_000 % 16 == 0`，与 S4a/S4b `400xxx`/`500xxx` 及 S6a–S6c `600xxx`–`900xxx` 完全不重叠）。
- **确定性执行序列（仅正常生命周期）**：
  1. 校验 `seckill:comp:550001..550200` 全空 -> 复位合成券（DB 库存 1000、Redis 预扣库存 800、`seckill:order:1` 写入 200 个合成用户）-> 启动 `ve-p0vfault2-app` 并核验 `order.create.queue` `consumers == 4`、`ready == unacked == messages == 0`。
  2. 记录 `ve-p0vfault2-app` 64-hex 容器 ID 与 `StartedAt`，执行正常 `docker stop <app_cid>` 并核验 `Status == "exited"`。
  3. 调用有界 fail-closed `wait_consumers_zero("order.create.queue")`（上限 15s、步长 0.5s，超时/负值/非空/迟到读取立即判 `INVALID` 且不发消息、不重启），确认 `consumers == 0` 且队列全空。
  4. 在应用保持停机（`consumers == 0`）状态下向 `order.direct.exchange` / `order.create` 写入 200 条持久化合成消息，调用已审 `wait_queue_seeded("order.create.queue", 200)` 确认 `ready == 200`、`unacked == 0`、`consumers == 0`、`messages == 200`，且 `orders_before_restart == 0`；任一不符立即判 `INVALID` 且不重启。
  5. 再次核验 `ve-p0vfault2-app` 容器 ID 未漂移，执行正常 `docker start <app_cid>`，等待 `app_ready()` 与 `assert_world(require_app=True)`，确认 `same_app_restarted == True`（同一容器 ID、`Status == "running"`、`StartedAt` 已变更）。
  6. 等待全队列排空（`wait_queues_drained(180)`），执行逐单与全链路对账。

---

## 2. `s5b-restart-backlog` 可核验验收标准（全量同时满足方为 PASS）

| 维度 | 验收条件（Fail-Closed） | 不满足时判定 |
| --- | --- | --- |
| 同一容器正常停启 | `same_app_restarted == True`（`Id == BOUND["ve-p0vfault2-app"]`、`Status == "running"`、`StartedAt` 变更），全程仅 `docker stop` / `docker start` | `INVALID` / `HOLD` |
| 停机后消费归零 | `wait_consumers_zero` 在 15s 截止前确认 `consumers == 0`、`ready == 0`、`unacked == 0`、`messages == 0` | `INVALID`（不发消息、不重启） |
| 停机期间待办入队成立 | `wait_queue_seeded` 在 15s 截止前确认 `ready == 200`、`unacked == 0`、`consumers == 0`、`messages == 200`，且 `orders_before_restart == 0` | `INVALID`（不重启） |
| 重启后待办全量消费 | `len(db_ids) == 200`（相对停前 `0` 净增 `+200`），`post_snap` 全 6 队列空且 `order.create.queue` `consumers == 4` | `INVALID` / `FAIL` |
| 逐单与分桶精确对账 | `(id, user_id, stock_bucket_id)` 集合与预期 200 条完全相等；`dup_pairs == 0`；16 个桶库存与预期逐桶相等且 `neg_buckets == 0`；`db_stock == 800` | `FAIL`（触发 `SCENE_HOLD`） |
| Redis / 发件箱 / 死信一致 | `seckill:stock:1 == 800`、`seckill:order:1` 集合等于预期 200 用户、`seckill:refund:1` 基数 `0`、`tb_local_message(REDIS_REFUND) == 0`、`tb_mq_consume_log == 0`、`dlq_count == 0` | `FAIL`（触发 `SCENE_HOLD`） |

---

## 3. 补丁叠加顺序与离线回归（零 Docker / 零凭证）

1. 基于 `3e63eb5979228aa5377824430e27c36e785298f8` 的 `p0v_fault_harness.py`，按以下严格顺序叠加：
   1. `p0-fault2-binding.patch`（来自 `a6ff5c69f2d4e0f98818ee2cb12d2dcac20fa468`）
   2. `p0-fault-s4a-seed-wait.patch`（来自 `04fa36bce334cf393dec4d3c879d533273105815`）
   3. `p0-fault2-s5-backlog.patch`（本分支固定提交）
2. 强制离线回归（含实际打补丁模块路径）：
   ```bash
   S5B_REVIEW_PATCHED_DIR=/path/to/patched_fault2_copy python3 /path/to/test_s5b_restart_backlog.py -v
   ```
3. 未来获得独立执行与清场授权前：
   - **不得** 在 EE317 执行、**不得** 清理当前 `SCENE_HOLD` 现场、**不得** 修改 `P0_REUSABLE_CONFIG.md` 已验证状态。
   - 未来获授权执行时，须重新计算并钉死打完 3 份补丁后的 `p0v_fault_harness.py` SHA-256（`P0V_EXPECTED_FAULT_HARNESS_SHA256`），先保留/归档 A 项 3 份只读日志证据，再在全新清空且 S0 PASS 的 `ve-p0v-fault2-20261212` 上运行 `s5b-restart-backlog`（与后续 S6a–S6c 顺序衔接，其中 S6c 仍严格受 `a6ff5c6` 的 Redis AOF/256MiB/noeviction 生效值前置门禁约束）。
