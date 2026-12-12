# Fault2 S5 正常可靠性拆分测试方案与独立复核清单

本候选分支（`review/p0v-fault2-s5-backlog-20261212`，基于已静态通过的 `a6ff5c69f2d4e0f98818ee2cb12d2dcac20fa468`）仅包含测试清单与最小纯增量测试侧补丁，用于把 **已观测的正常关停期间账目完整性** 与 **尚未验证的应用正常重启后待办消息处理** 明确分开。

- **严格不变项**：冻结业务提交 `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`（JAR SHA-256 `6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8`）、MySQL/RabbitMQ/Redis 权限与网络/端口配置、`compose.fault2.template.yml`、`init.fault2.sql`、`p0v_harness.py`、`load_ids.py`、既有 `s5-restart` 及 S4/S6 场景代码与逐单对账指标均零改动。
- **环境与生命周期边界**：仅针对本地隔离合成环境 `ve-p0v-fault2-20261212`（`ve-p0vfault2-*`），仅使用正常容器生命周期 `docker stop` / `docker start`（严禁 `SIGKILL` / `docker kill`）；不触碰保留的 `SCENE_HOLD` 现场、旧现场或 Fin；本候选仅用于云端静态复核，不授权直接执行、清场或重建栈。

---

## 1. 拆分口径：A（已观测，保留 INVALID）与 B（待验证，确定性场景）

### A. 正常关停期间账目完整性（已观测，保持 `INVALID`，不改判 PASS）

- **既有证据**：[`85d8971/RESULT-FEED.md`](https://github.com/xiaolebao516/voucher-engine/blob/85d8971d2a12d7bbd72bd638a0af0a375b0148d9/RESULT-FEED.md)（Fault2 `s5-restart`，`2026-12-12T07:38:47Z–07:41:27Z`，退出码 `4`，`verdict=INVALID`）。
  - 压测窗口命中 `07:40:26Z`（`orders=50,948`、`unacked=967`、`consumers=4`），随后对同一 `ve-p0vfault2-app` 正常 `docker stop` / `docker start`。
  - 停前与重启后最终订单数均为 `87,129`（增量 `+0`），确认缺失 `0`、多余订单 `0`、重复对 `0`、负库存桶 `0`、死信 `0`，DB 与 Redis 库存均为 `912,871`。
- **判定原则**：
  1. 维持本轮 `s5-restart` 为 **`INVALID`**，不改判 PASS、不弱化原 `recovery_evidence_ok` 或逐单对账指标、不靠碰运气重跑 `s5-restart`。
  2. “正常 `SIGTERM` 排空 + RabbitMQ 管理统计迟滞”目前仍属合理推断而非已证根因；在任何清场/处置之前，须先在保留现场上只读采集并归档以下 3 项证据以独立核实：
     - `ve-p0vfault2-app` 关停日志（`SIGTERM` 到达时间、Tomcat/Spring AMQP 排空完成时间 vs `docker inspect` 的 `FinishedAt`）；
     - `ve-p0vfault2-mq` 断开日志（connection/channel close 时间戳）及 `order.create.queue` 的 `message_stats` 总计（`publish` / `deliver` / `ack` / `redeliver`）；
     - `s5-restart.json` 内部时间戳（`window_hit.ts`、`FinishedAt`/`StartedAt`、`load_report` 结束时间）与 `s5_http_ok.csv` / `s5_uncertain.csv` / `SCENE_HOLD` 原始文件。

### B. 应用正常重启后待办消息处理（待验证，新增确定性场景 `s5b-restart-backlog`）

- **设计目标**：消除“正常 `docker stop` 期间在途消息恰好排空导致重启后无待办消息可处理”的时序运气，确定性地验证 **同一应用容器正常停启后，对停机期间积压在 `order.create.queue` 的持久化待办消息完成全量消费与逐单对账**。
- **口径边界（禁止混同）**：
  - 报告显式标注 `"evidence_scope": "normal_restart_backlog_processing"` 与 `"unacked_redelivery_proven": false`。
  - 本场景若通过，仅证明 **正常停启后的待办队列恢复处理与账目一致性**，**不声称** 证明了异常崩溃（`SIGKILL`）下的 unacked 强制重投。
  - `wait_consumers_zero` 与 `wait_queue_seeded` 的 15s 窗口约束轮询准入与结果采信截止时间，不约束单次已启动快照的底层 I/O 墙钟时长（沿用既有 I/O 超时）。
- **合成数据隔离**：
  - `S5B_INITIAL_STOCK = 1000`，`S5B_SEED_ORDERS = 200`；
  - 合成 ID 段：`orderId = 550_001..550_200`、`userId = 650_000..650_199`、`bucketNo = userId % 16`（且 `650_000 % 16 == 0`，与 S4a/S4b `400xxx`/`500xxx` 及 S6a–S6c `600xxx`–`900xxx` 不重叠）。
  - **重要声明**：不重叠 ID 段仅用于结果归属辨识，**不能** 替代 `SCENE_HOLD` 现场隔离——`reset_synthetic_voucher` 会调用 `h.reset_state` 清空订单/账本/发件箱表，因此严禁在未完成证据归档与显式清场授权的 `SCENE_HOLD` 现场上执行 `s5b-restart-backlog`。

---

## 2. 不覆盖 `SCENE_HOLD` 证据的隔离安排与 Redis AOF 全局前置门禁

### 2.1 当前保留现场的不可覆盖规则
- 当前 `ve-p0v-fault2-20261212` RUN 目录处于有效 `SCENE_HOLD` 状态；既有 `main()` 会在进入任何场景前加锁并直接拒跑（退出码 `EXIT_REFUSED=2`），绝不发生状态变更。
- 在本复核阶段：**不得** 删除/重命名 `SCENE_HOLD`，**不得** 重建 Redis，**不得** 复位或启动任何场景。

### 2.2 后续不覆盖证据的两条互斥推进路径（须由乐宝显式授权二选一）
1. **路径 1（推荐，不另建第三套栈）：先只读归档保留证据 -> 再获显式清场授权后复位复用 `ve-p0v-fault2-20261212`**
   - 第一步（只读归档）：在不修改容器与 `SCENE_HOLD` 的前提下，完整备份原 S5 `INVALID` 的日志、报告、账本（`s5-restart.json`、`s5_http_ok.csv`、`s5_uncertain.csv`、`SCENE_HOLD`、`preflight.json`、应用与 MQ 关停/断开日志、容器身份与文件哈希快照）至只读归档目录，并在 PR #2 `RESULT-FEED.md` 登记脱敏摘要与哈希。
   - 第二步（显式清场授权后）：仅在乐宝确认上述证据已保全并明确批准解除 `SCENE_HOLD` 后，按 `a6ff5c6` 更新 `compose.yml` 中的 `redis` 启动参数，重新钉死新 `compose.yml` SHA-256、重建后的 `ve-p0vfault2-redis` 64-hex 容器 ID 及打完 3 份补丁后的 `p0v_fault_harness.py` SHA-256，执行下方 2.3 节的 Redis 生效值核验与正式 S0 `PASS`，再按序执行 `s5b-restart-backlog` 与 `s6a`–`s6c`。
2. **路径 2（若需无限期冻结原 `fault2` 活体容器/卷）**：
   - 必须另行提交并独立静态复核一套新的隔离目标绑定/Compose/初始化候选（不修改既有 `fault2` RUN 目录与 `SCENE_HOLD`）；未获明确指示前不新建第三套栈。

### 2.3 强制前置门禁：任何后续故障复测前均须先实测生效的 Redis AOF 开启
- 按乐宝最新要求，**不仅限于 S6c**，在执行 **任何** 后续故障复测（包括 `s5b-restart-backlog`、`s6a-timeout-batch`、`s6b-refund-replay`、`s6c-redis-outage`）之前，都必须先实测确认 `ve-p0vfault2-redis` 实际生效运行时值：
  - `redis-cli CONFIG GET appendonly` == `yes`
  - `redis-cli CONFIG GET maxmemory` == `268435456`（256 MiB）
  - `redis-cli CONFIG GET maxmemory-policy` == `noeviction`
- 任一项不符立即拒跑；同时必须重新钉死实际容器/网络身份、全部文件 SHA-256 并通过正式只读 S0（`p0v_harness.py preflight`，6 队列全空，不弱化任何门禁）。

---

## 3. `s5b-restart-backlog` 可核验验收标准（全量同时满足方为 PASS）

| 维度 | 验收条件（Fail-Closed） | 不满足时判定 |
| --- | --- | --- |
| 同一容器正常停启 | `same_app_restarted == True`（`Id == BOUND["ve-p0vfault2-app"]`、`Status == "running"`、`StartedAt` 变更），全程仅 `docker stop` / `docker start` | `INVALID` / `HOLD` |
| 停机后消费归零 | `wait_consumers_zero` 在 15s 截止前确认 `consumers == 0`、`ready == 0`、`unacked == 0`、`messages == 0` | `INVALID`（不发消息、不重启） |
| 停机期间待办入队成立 | `wait_queue_seeded` 在 15s 截止前确认 `ready == 200`、`unacked == 0`、`consumers == 0`、`messages == 200`，且 `orders_before_restart == 0` | `INVALID`（不重启） |
| 重启后待办全量消费 | `len(db_ids) == 200`（相对停前 `0` 净增 `+200`），`post_snap` 全 6 队列空且 `order.create.queue` `consumers == 4` | `INVALID` / `FAIL` |
| 逐单与分桶精确对账 | `(id, user_id, stock_bucket_id)` 集合与预期 200 条完全相等；`dup_pairs == 0`；16 个桶库存与预期逐桶相等且 `neg_buckets == 0`；`db_stock == 800` | `FAIL`（触发 `SCENE_HOLD`） |
| Redis / 发件箱 / 死信一致 | `seckill:stock:1 == 800`、`seckill:order:1` 集合等于预期 200 用户、`seckill:refund:1` 基数 `0`、`tb_local_message(REDIS_REFUND) == 0`、`tb_mq_consume_log == 0`、`dlq_count == 0` | `FAIL`（触发 `SCENE_HOLD`） |

---

## 4. 补丁叠加顺序与强制真实模块离线回归（禁止 stub 回退）

1. 基于 `3e63eb5979228aa5377824430e27c36e785298f8` 的 `p0v_fault_harness.py`（及对应已审 `p0v_harness.py`），在独立临时副本目录中按以下严格顺序叠加：
   1. `p0-fault2-binding.patch`（来自 `a6ff5c69f2d4e0f98818ee2cb12d2dcac20fa468`）
   2. `p0-fault-s4a-seed-wait.patch`（来自 `04fa36bce334cf393dec4d3c879d533273105815`）
   3. `p0-fault2-s5-backlog.patch`（本分支固定提交）
2. 计算打完 3 份补丁后的 `p0v_fault_harness.py` SHA-256，并对 **真实打补丁模块目录** 执行强制离线回归（`test_s5b_restart_backlog.py` 已禁用任何 stub 回退，未提供 `S5B_REVIEW_PATCHED_DIR` 将直接失败；同时核验 `main()` 面对有效 `SCENE_HOLD` 直接拒跑且零变更）：
   ```bash
   S5B_REVIEW_PATCHED_DIR=/path/to/patched_fault2_copy \
   S5B_EXPECTED_FAULT_HARNESS_SHA256=<64-hex-sha256> \
   python3 /path/to/test_s5b_restart_backlog.py -v
   ```
3. 同时保留既有 `test_fault2_binding.py`（`a6ff5c6`）、`test_s4a_seed_wait.py`（`04fa36bc`）与 `test_bind_mount_isolation.py` 离线回归，确保全部通过后再进入任何获授权的实测门禁。
