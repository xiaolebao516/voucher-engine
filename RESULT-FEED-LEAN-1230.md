# VOUCHER-LEAN-CAPACITY-1230 — 精简高性价比容量优化最终归档与勘误收尾报告（DO NOT MERGE）

- **Task ID**：`VOUCHER-LEAN-CAPACITY-1230`（基于冻结基线 `565e3c0` 的收益/复杂度性价比实验 — **最终归档收尾版**：仅做文档勘误、可恢复 Git bundle 归档与临时工作树/分支清理，不新增压测/测试、不改业务代码、不动 `main` / `README.md` / 学习基线、不封板、不合并）
- **Leader**：EE317 Antigravity Desktop Gemini Neon (XHigh)（`dalebao516` Google AI Pro 既有额度，无额外模型/账号/付费/回退）
- **Protocol**：`v1.3.0`
- **独立签收与范围界定（严格区分已签收项与未通过/待验证项）**：
  - **已获 Dot 原生 GPT-6.2 Astra Ultra 小代理两轮独立核对签收**：
    1. **正常容量与性价比推荐**：原归档 `792/792` SHA 吻合、全部 46 轮 `25,033,459` 笔原始 `(orderId, userId)` 逐单双向、用户集合、16 桶守恒、9/6 持久化队列清零及 20 轮时序复算均通过；`ccba330` 业务变更 6 文件 `+152/-33` 与 JAR/patch 对应；`main` 干净；通过正常容量实证与保留 MyBatis 的性价比推荐。
    2. **定点补验（6 项专项）**：独立补验归档新 `6/6` SHA 吻合、原归档 `5/5` SHA 不可变、`cbc1c74` 严格 `test-only`（`src/main/` 与 `pom.xml` 相对 `ccba330` 零改动）、既有 JAR `d0d5401af...` 不变、6 项分离式专项在 3 轮运行中均 6/6 通过。
  - **明确不宣称通过项**：两次全量 18 类 Maven 回归实际为 **`75/76`** 与 **`74/76`**，旧两类定向复核为 **`11/12`**，**因此本报告明确不宣称全量 18 类可靠性回归通过**。
  - **重要勘误（撤回前版不实表述）**：前版报告关于“`565e3c0` 原生 `processSingleFallback` 在售罄后先扣库存再查 `uk_user_voucher` 构成第四缺口”的陈述与固定源码矛盾（已核实 `OrderCreateConsumer.java:422–441` 实际顺序为先 `selectById` → `INSERT` → 捕获 `DuplicateKeyException`（`uk_user_voucher`）返回 `DUPLICATE_ORDER`，仅 `INSERT` 成功后再调用 `stockBucketService.deduct`；`StockBucketService.java:40–57` 亦无预查/预扣；归档中无该失败轮证据）。**现正式撤回该“已实证第四缺口”表述**，不发起新测试、不改业务代码。
- **固定提交与可恢复归档追踪**：
  - **锁定基线 B0 SHA**：`565e3c0c7b087f0e36ae6740d1854ec061c37390`（仅含 Pending NACK/RETURN + 同步异常修复 + `active_user_id`；绝未悄加后续 3 项可靠性修补）
  - **筛选对照提交（S3/S3a/S4/S4a）**：`2701ddc6ebcf23f9fede256d9e7d0b4a9fb80358`（JAR `57910fb19948e1a8c3883b716575d76274b4d0796da81a1ec5f63f7e98c5d32d`）
  - **主推荐业务候选 `Lean-MQ-MyBatis` 提交（零改动）**：**`ccba33026d0c631cf6fa30529ca0b1f7003af9af`**（JAR SHA-256 **`d0d5401af62eca5674540452497358a73b2af2776d21894ac683074582929089`**；`src/main/` 相对 `565e3c0` 仅 **6 文件 `+152/-33` 行**，`OrderCreateConsumer` 仅改 **1 行**）
  - **定点补验仅测提交（`src/test/` ONLY）**：**`cbc1c74af0e3b1f17e1f5e5a519597ff014ea6cd`**（相对 `ccba330` 仅改 `LeanShardingAndBoundaryTest.java`，`src/main/` 与 `pom.xml` 零改动）
  - **完整可恢复 Git Bundle（清理前已实测全量克隆恢复验证）**：`D:/wyl/_archive/voucher-lean-capacity-1230-closeout-bundle/voucher-lean-capacity-1230-commits.bundle`（SHA-256 **`ffa624e36573b85f0b932d8eb39d3c24a2b8e770e5c7377a9b09b97dcd5b85cd`**，完整保存上述 4 个固定提交及 `exp/lean-capacity-1230` 完整历史）
  - **主仓保护校验**：`D:/wyl/voucher-engine-p0-fix-20261213` 保持 `main = ff5aedd2d31f81d969f21cdd1ad0b8ea1dbdb3ce` 干净零改动，`README.md` 零改动

---

## 一、仪器口径与可比性校准声明（必读前提）

在阅读下表跨轮次数据对比前，须明确以下两项**已实证的跨轮次仪器与采样差异**：

1. **发压器通道数差异（`1024` vs `2048` lanes）**：
   - `1229` 完整版 `c4aa42f` 的 6 份核心确认原始文件（`experiments/capacity-1229/results/v2_2_main_pipeline_fc/main_http_crit` `r34000` ×2、`v2_2_fc_confirm/tasks_on_norl_http_34k` ×1、`main_sust_crit` `r28000` ×2、`tasks_on_norl_sust_28k` ×1）实际使用 **`loadgen.total_lanes = 1024`（`groups = 16`）**。
   - 本轮 `1230`（B0 与 Lean 全系列 46 轮）使用 **`loadgen.total_lanes = 2048`（`groups = 16`）**。
2. **`docker stats` 同步 vs 异步轮询与 B0 排空采样偏差**：
   - `1230` B0（`run_bench_frozen.py`）在纯排空采样主循环内**同步**调用 `docker stats`（每次约 2s 阻塞），不仅导致 B0 纯排空 R1/R2 中段实际起点偏高至 **`33.1% / 33.0%`** 且 R1 终点落于 **`100.0%`**（仅 R3 落于 `10.3% → 90.6%`），**其总排空结束判定（`db_orders == 300,000`）与总排空 TPS（`27,726.9`）亦可能受到同步采样迟滞影响**。
   - 本轮 Lean（`run_bench_lean.py`）将 `docker stats` 移至独立后台异步线程，不改业务代码或验收门禁。
3. **结论口径约束**：
   - 凡涉及本轮 `Lean-MQ-MyBatis` 与历史完整版 `c4aa42f` 的比值（如 **88.2% HTTP / 93.8% 持续 / 81.5% 纯排空**）以及与 B0 纯排空的倍率，**均仅作为跨轮次历史参考，不作为同仪器严格证明**。

---

## 二、最终收益 / 复杂度 / 维护成本综合对照表（供 Owner 最终选型）

本轮统一实验配额：固定 **32 vCPU** 容器配额、**2,048-lane** 已校准 Java 发压器（`OpenLoopLoadGen.java` `d58dffdd...`）、主链路口径（仅 `rate-limit=false`，不改生产 `application.yml` 默认 `rate-limit.enabled: true`；其余 `timeout-scan` / `reconcile` / `pending-recovery` / `refund-relay` / `cache-refresh` + MySQL 双 1/`REPEATABLE-READ` + Redis AOF `everysec/noeviction` + RabbitMQ 持久化队列/Confirm/mandatory/手动 ACK 全开）。以下全部已签收正常容量数字保持不变：

| 方案 | 改动规模与组成（相对 `565e3c0`） | 指标 A：HTTP 15s（括号为对 `c4aa42f` 历史参考比） | 指标 B：持续落库 30s（括号为对 `c4aa42f` 历史参考比） | 指标 C：纯 MQ 排空（总均 / 10–90% 稳态） | 实证观测边界与成本定位 | 推荐评级 |
| --- | --- | --- | --- | --- | --- | --- |
| **B0（已签收基线）** | `0 LOC`（`c4×b250`, `hikari=10`, `256M BP`, 单队列, Keep-Alive=100, 单线程 Redis） | **已测最高 3/3：`24k`**（`7.86ms`）<br>`30k` 坍塌至 `26.1k/760ms`（参考 `70.6%`） | **已测最高 3/3：`18k`**（**`17,918.7 TPS`**）<br>`19k` `0/2` 纯服务端首失败（参考 `65.0%`） | `300k × 3`：**`27,726.9 / 31,426.3`**<br>*(注：R1/R2 同步采样起点 ~33%，R1 终点 100%，总排空亦可能受同步采样迟滞；未跑 500k)* | 排空 MQ `86–105%`；高档 `pend_pk=125k`、`locks=48–120`；单核 Redis 逼近 `89%` | 参考基线 |
| **S1: 纯配置组 A** | `0 LOC`（成组调参：Keep-Alive=-1 + Tomcat 400 + Pub 8×8 + Redis IO2；维持 `c4×b250/256M/1Q`） | `26k` FAIL(`117ms`); `30k` `lg_valid=True` `29,993/s` 但 `61.4ms` FAIL | `19k` PASS(`18,964`); `22k` FAIL(`18,874`) | *(未跑)* | 成组调参后 `30k` 受理不再坍塌，但单队列 `22k` 仍卡 `db_win=18,874`、`pend_pk=195k`、`locks=307`（成组调参不冒称单项因果） | 排障对照 |
| **S2: 纯配置全量组** | `0 LOC`（成组调参：S1 + `c8×b500` + `hikari=16` + `1G BP/Redo`，仍单队列 + MyBatis，`565e3c0`） | `30k` FAIL(`81.3ms`, `lg=False`); `34k` FAIL(`121ms`, `lg=False`) | `22k` FAIL(`19,035.40`, `lg=True`); `26k` FAIL(`18,233.77`, `lg=False`) | `300k × 1`：**`48,970.8 / 51,824.2`** | 成组放大后纯排空达 `48.97k`，但持续落库 `22k` 仍未过、`locks=55–949`，排空 MQ 达 `139.1%`（成组调参不冒称单项因果） | 零代码上限 |
| **S4a: 单队列 + JDBC（消融）** | `+~48 LOC`（S2 配置 + 直接 JDBC，无分片、无消费池，`2701ddc`） | *(消融)* | **`22k` 1/1 PASS**（**`21,890.68 TPS`**, `http_p99=16.11ms`, `locks=6`） | `300k × 1`：**`53,561.86 / 56,615.63`**（较 S2 `+9.4%`） | **单队列 JDBC 并非无效**：`22k` 持续实测通过且纯排空略增 `+9.4%`；但排空 MQ 仍卡 `131.1%`，且引入绕过 ORM 的维护成本，性价比不如分片 | **不推荐**（低 ROI） |
| **S3a: 仅 4 分片（消融）** | `~90 LOC`（S2 配置 + 4 持久化分片，**关消费池、保留 MyBatis**，`2701ddc`） | *(消融)* | `28k` 1/1 PASS（`27,862.0`, `25.87ms`, `locks=0`, App 均 `920.5%`/峰 `1201.8%`） | `300k × 1`：**`86,229.2 / 96,999.2`** | 与 S2 对照（注：不同 SHA 且排空为单轮）**提示 4 分片是主要收益来源**（MQ 升至 `340.5–370.0%`、行锁归零），非严格单变量充分因果 | 极简备选（可再省 ~40 行） |
| **★ 主推荐候选：`Lean-MQ-MyBatis` (`ccba330`)** | **6 文件 `+152/-33` LOC**（4 持久化分片 + `ConsumerConnectionPool` + 精简配置；**100% 保留标准 MyBatis `<foreach>`、原 Hutool JSON、原发布池**，`OrderCreateConsumer` 仅改 **1 行**） | **已测最高 3/3：`30,000 req/s`**（均 `29,966.7/s`, `33.34ms`, `locks=0`, 历史参考 **`88.2%`**）<br>**`32k` `2/3` 边缘**（全 `lg_valid=True`, R2 `59.29ms` 失败）<br>`34k` 0/1 **`lg_valid=False`**（`disp=50.49ms`，发压无效，非服务端首失败） | **已测最高 3/3：`26,000 req/s`**（窗口均 **`25,862.5 TPS`**, 中段 `25,999.0`, `31.98ms`, `catchup=0.627s`, 历史参考 **`93.8%`**）<br>**`28k` `2/3` 边缘**（3 轮 DB 均 `27,785 TPS`, R2 `http_p99=50.63ms` 超 0.63ms）<br>**`30k` `lg_valid=True` HTTP 受理 P99=`66.40ms` 失败（不等同 DB 极限：`db_win=29,830.61 TPS`, `catchup=0.717s`, `mq_peak=0`, `locks=0`）** | **`300k × 3`**：**`87,816.2 / 94,665.6`**<br>**`500k × 3`**：**`89,380.6 / 94,829.6`**（历史参考 **`81.5% / 80.5%`**）<br>*(无首失败档，仅称已测最高)* | 标准 Spring AMQP + 标准 MyBatis + 标准 JSON，学习与维护成本低；MQ 释放至 `300–366%`，MySQL 零行锁等待且 30k 持续无积压；持续期 App CPU 均 `852–951%`/峰 `908–1080%`（争抢/饱和属推断，待 profile 证实） | **★★★★★ 首选推荐**（最低心智负担换取高性价比容量） |
| **可选加码：S4 `Lean-MQ + JDBC`（筛选）** | `+48 LOC`（`Lean-MQ-MyBatis` + `insertIgnoreBatchFast` 绕过 MyBatis，`2701ddc`，零手写 JSON/发布池重构） | 筛选：`30k` 1/1 PASS(`49.12ms`), `34k` 1/1 PASS(`46.89ms`, `catch=0.28s`) *(未做 3/3 复测)* | 筛选：`24k` 1/1 PASS(`23.86k`), `28k` 1/1 PASS(`27,874`, `44.15ms`, `catch=0.47s`) *(未做 3/3 复测)* | 筛选 `300k × 2`：R1 **`148,162.78 / 163,066.50`**，R2 **`94,601.41 / 110,299.16`**（两轮大幅波动，**不可承诺 `110k+` 稳定排空**） | 排空 App CPU 降至 `176.4–200.6%`；但绕过 ORM 增加 SQL 拼接、`DataSourceUtils` 事务绑定与双路径维护成本，且排空波动未收敛 | **★★★☆ 按需选配**（需接受绕过 ORM 维护成本并另做稳定复测） |
| **历史参考：完整版 `c4aa42f` (`main`, `1024 lanes`)** | 17 文件 `+952/-159` LOC（4 分片 + 消费池 + JDBC + 手写 JSON + `StripedPublisher` 重构 + TraceId/Lua + 3 项可靠性补丁） | `34k` 3/3（累计 6/6, `31.76ms`, **`1024 lanes`**）；`40k` 纯服务端首失败（`50.86ms`） | `28k` 3/3（`27,574.2 TPS`, 历史 5/6, **`1024 lanes`**）；`30k` 纯服务端首失败（`97.68%`） | `500k × 2`：**`109,651.0 / 117,759.1`**（4 核 MQ 满载，无首失败档） | 全栈极限优化但代码复杂度最高（手写 JSON、发布池重写、ORM 绕过） | 历史上限参考（非同仪器严格对照） |

---

## 三、演进证据链：`观测现象 → 定位瓶颈 → 优化方向`（严格区分【已实证事实】/【合理推断】/【待验证项】）

按 Owner 21:03 要求，以下将本轮基于 `565e3c0` 基线的诊断与取舍拆解为四步，严格恪守因果边界：

### 阶段 1：B0（`565e3c0`）→ S1（前端/发布/Redis 成组调参，`0 LOC`）
- **观测现象【已实证事实】**：B0 在 `24k` HTTP 3/3 稳定（`7.86ms`），`30k` 坍塌至 `26.1k/s`、`http_p99=760ms`；持续落库 `18k` 3/3 通过（`17,918.7 TPS`），`19k` 0/2 失败；纯排空 `300k` 总均 `27,726.9 TPS`（同步采样可能带迟滞）；遥测显示单核 Redis 逼近 `89%`，MQ `86–105%`，`pend_pk=125k`，`locks=48–120`。成组调整 S1（`keep-alive=-1` + Tomcat `400` + Pub `8×8` + Redis `io-threads=2`）后，`30k` HTTP 实受理回升至 `29,993/s`（`lg_valid=True`, `p99=61.43ms`），但 `22k` 持续落库仍仅 `18,874.14 TPS`、`pend_pk=195k`、`locks=307`。
- **瓶颈定位与边界**：S1 为**成组调参**，仅证明该组配置解除了 `30k` 受理侧吞吐坍塌、但未打开单队列后端持续落库上限；**不将收益归因于其中某单项参数**。
- **优化方向**：转向排查消费并发、MySQL 缓冲与 MQ 队列通道。

### 阶段 2：S1 → S2（后端成组调参，`0 LOC`）与 S4a（单队列 + 直接 JDBC 消融）
- **观测现象【已实证事实】**：
  - S2 在 S1 基础上成组放大 `c8×b500`、`hikari=16`、`1G BP / 1G Redo`，`300k` 纯排空升至 `48,970.8 TPS`（排空 MQ `139.1%`、MySQL `104.5%`、App `155.2%`），但 `22k` 持续落库仍失败（`19,035.40 TPS`, `locks=55`）、`26k` 跌至 `18,233.77 TPS`（`locks=949`）。
  - S4a 在单队列与 S2 配置下引入直接 JDBC（`2701ddc`）：**`22k` 持续落库 1/1 实测通过（`21,890.68 TPS`, `http_p99=16.11ms`, `locks=6`）**，`300k` 纯排空增至 `53,561.86 / 56,615.63 TPS`（较 S2 `+9.4%`），排空 MQ 仍为 `131.1%`。
- **瓶颈定位与边界**：
  - 【已实证事实】S2 成组调参未能突破 `22k` 持续落库；S4a 证明单队列下加 JDBC **有一定收益（`22k` 持续实过、排空 `+9.4%`），并非无效**，但排空 MQ 仍停留在 ~1.3 核，未能实现跨核扩展。
  - 【合理推断】高并发发布确认与 8 路批量消费共同压在单条持久化队列 `order.create.queue` 上，是持续落库与排空扩展受限的主瓶颈。
- **优化方向**：先拆分 RabbitMQ 持久化下单队列为 4 分片，再评估连接池与持久层取舍。

### 阶段 3：S2 → S3a（仅 4 分片，关消费池）→ `Lean-MQ-MyBatis` (`ccba330`, 4 分片 + 消费连接池，保留标准 MyBatis)
- **观测现象【已实证事实】**：
  - S3a（`2701ddc`, 关消费池、保留 MyBatis）`28k` 持续 1/1 通过（`27,862.0 TPS`, `25.87ms`, `locks=0`, App 均 `920.5%`/峰 `1201.8%`），`300k` 纯排空达 `86,229.2 / 96,999.2 TPS`，MQ CPU 升至 `340.5–370.0%`。
  - `Lean-MQ-MyBatis` (`ccba330`) 20 轮严格实测：HTTP `30k` 3/3、`32k` 2/3、`34k` `lg_valid=False`；持续 `26k` 3/3（`25,862.5 TPS`）、`28k` 2/3、`30k` (`lg_valid=True`) 因 HTTP `p99=66.40ms` 失败（同期 `db_win=29,830.61 TPS`、`catchup=0.717s`、`mq_peak=0`、`locks=0`）；纯排空 `300k` 均 `87,816.2 / 94,665.6`、`500k` 均 `89,380.6 / 94,829.6`。
  - 持续落库期 App CPU 观测值（严格区分均值与峰值）：`26k` 3 轮均值 `852.5% / 885.0% / 865.2%`、峰值 `1016.8% / 966.5% / 908.2%`；`28k` 3 轮 + `30k` 1 轮均值 `950.5% / 927.6% / 919.5% / 947.4%`、峰值 `1079.6% / 976.0% / 956.0% / 1004.1%`。
- **瓶颈定位与边界**：
  - 【已实证事实】由于 S2（`565e3c0`）与 S3a（`2701ddc`）跨不同 SHA 且排空为单轮，S3a vs S2 **有力提示 4 分片是主要收益来源，但表述上不冒充严格单变量充分因果**；候选在 `30k` 持续下 DB 仍可零锁零积压写 `29.83k TPS`，失败点发生在 HTTP 受理 P99 门禁，而非 DB 持久化极限。
  - 【合理推断（未 profile 实证）】持续高档下 App 容器 CPU 均值已达 `920–951%`、峰值 `956–1080%`（12 vCPU 限额），结合 S4 替换 MyBatis 后排空 App CPU 下降（`233–285% → 176–201%`），**合理推断** App 受理与消费争抢 CPU 及 MyBatis `<foreach>` OGNL / Hutool JSON 开销推高了 `30k` 受理 P99；**但因未做 JFR / 火焰图采样，App CPU 争抢/饱和与 OGNL/Hutool 归因均属推断而非 profile 证实**。
  - 【待验证项】① `ConsumerConnectionPool`（S3 vs S3a 单轮 CPU 峰 `923.9%` vs `1201.8%`，但开启消费池的 `cand_http_32k_2x` R2 也达 `1194.0%`、S3 `24k` 也达 `1095.5%`）是否具备稳定因果收益待多轮重复 A/B 验证（若追求极简，可直接去掉该 ~40 行 Bean）；② App 内部热点占比待 JFR/火焰图确认。
- **路由拓扑说明【已实证事实与边界】**：
  - 首次下单发布（`VoucherOrderServiceImpl`）与 `SeckillPendingRecoveryTask` 重投按 `Math.floorMod(orderId, 4)` 路由至 `order.create.queue[.1..3]`；
  - `order.retry.5s.queue` 与 `order.retry.30s.queue` 死信固定回流至 **shard 0 (`order.create`)**；
  - 低速（每毫秒 ≤ 1 单）时 `MonotonicSnowflake` `sequence=0` 固定命中 shard 0（已实证）；高并发下本轮实测预装与并发突发测试均分至 4 分片，**但不保证所有 `>1k/s` 到达模式下都均匀分布**。

### 阶段 4：S4（`Lean-MQ + JDBC` 筛选）与放弃自定义 JSON / 发布池重构
- **观测现象【已实证事实】**：S4（`2701ddc`，零手写 JSON、零发布池重构）筛选中 `30k`/`34k` HTTP 1/1 通过（`49.12ms`/`46.89ms`），`28k` 持续 1/1 通过（`27,874`, `44.15ms`），`300k` 纯排空两轮分别为 **`148,162.78 / 163,066.50 TPS`**（R1）与 **`94,601.41 / 110,299.16 TPS`**（R2），排空 App CPU `176.4–200.6%`。
- **取舍边界【待验证项】**：S4 两轮排空存在大幅波动（`148.16k` vs `94.60k`）且 HTTP/持续仅单轮筛选，**不能承诺 `110k+` 稳定排空**；结合绕过 MyBatis 带来的手写 SQL 拼接、事务连接绑定与双路径维护成本，综合收益/复杂度性价比仍首推保留 100% 标准 MyBatis 的 **`Lean-MQ-MyBatis`**。

---

## 四、最终候选 `Lean-MQ-MyBatis`（`ccba330`）20 轮严格验证明细（已获独审全量复核）

### 1. 指标 A：15s HTTP 受理（`30k` 3/3 稳档，`32k` 2/3 边缘，`34k` 发压无效）
| Tag | Rate | `lg_valid` | `http_pass` | 实受理 QPS | `disp_p99` | `http_p99` | `db_win` TPS | `db_catchup` | `all_quiet` | App / MQ / Redis CPU 峰值 | 对账 |
| --- | ---: | :---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| `cand_http_crit/r30000 (#1)` | **30,000** | True | **PASS (1/3)** | 29,987.47 | 1.27 ms | 42.19 ms | 29,656.67 | 2.471 s | 6.663 s | App `1130%` / MQ `340%` / Redis `170%` | PASS |
| `cand_http_crit/r30000 (#2)` | **30,000** | True | **PASS (2/3)** | 29,931.40 | 0.15 ms | 29.72 ms | 29,384.87 | 2.436 s | 5.291 s | App `865%` / MQ `305%` / Redis `154%` | PASS |
| `cand_http_crit/r30000 (#3)` | **30,000** | True | **PASS (3/3)** | 29,981.13 | 0.16 ms | 28.10 ms | 29,998.69 | 2.440 s | 5.288 s | App `925%` / MQ `304%` / Redis `151%` | PASS |
| `cand_http_crit/r32000 (#1)` | 32,000 | True | PASS (1/3) | 31,973.60 | 0.14 ms | 32.68 ms | 31,646.71 | 2.309 s | 4.867 s | App `1025%` / MQ `358%` / Redis `182%` | PASS |
| `cand_http_32k_2x/r32000 (#2)` | 32,000 | **True** | **FAIL (1/2)** | 31,961.73 | 0.79 ms | **59.29 ms** | 31,856.90 | 0.438 s | 2.941 s | App `1194%` / MQ `364%` / Redis `178%` | PASS |
| `cand_http_32k_2x/r32000 (#3)` | 32,000 | True | PASS (2/3) | 31,976.33 | 0.14 ms | 36.48 ms | 31,885.43 | 2.487 s | 5.627 s | App `982%` / MQ `347%` / Redis `184%` | PASS |
| `cand_http_crit/r34000 (#1)` | **34,000** | **False** | **FAIL（发压无效）** | 33,989.67 | **50.49 ms** | **72.81 ms** | 33,432.08 | 2.517 s | 5.462 s | App `942%` / MQ `334%` / Redis `164%` | PASS |

### 2. 指标 B：30s 正常开环持续落库（`26k` 3/3 稳档，`28k` 2/3 边缘，`30k` HTTP 受理 P99 失败、非 DB 极限）
| Tag | Rate | `lg_valid` | `sust_pass` | 实受理 QPS | `disp_p99` | `http_p99` | 窗口 DB TPS | 中段稳态 TPS | `db_catchup` | `all_quiet` | App CPU（**均值 / 峰值**） | `mq_peak` / `locks` | 对账 |
| --- | ---: | :---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: | :---: | --- |
| `cand_sust_26k_3x/r26000 (#1)` | **26,000** | True | **PASS (1/3)** | 25,999.43 | 0.14 ms | 30.89 ms | **25,879.33** | 25,978.35 | 0.456 s | 7.501 s | `852.5%` / `1016.8%` | `0` / `0` | PASS |
| `cand_sust_26k_3x/r26000 (#2)` | **26,000** | True | **PASS (2/3)** | 25,999.33 | 0.13 ms | 25.64 ms | **25,955.10** | 25,985.82 | 0.585 s | 4.474 s | `885.0%` / `966.5%` | `0` / `0` | PASS |
| `cand_sust_26k_3x/r26000 (#3)` | **26,000** | True | **PASS (3/3)** | 25,999.43 | 0.26 ms | 39.40 ms | **25,752.98** | 26,032.86 | 0.841 s | 2.794 s | `865.2%` / `908.2%` | `0` / `0` | PASS |
| `cand_sust_crit/r28000 (#1)` | 28,000 | True | PASS (1/3) | 27,993.70 | 0.23 ms | 49.70 ms | 27,818.33 | 27,985.25 | 0.810 s | 6.819 s | `950.5%` / `1079.6%` | `0` / `0` | PASS |
| `cand_sust_crit/r28000 (#2)` | 28,000 | **True** | **FAIL (1/2)** | 27,996.83 | 0.25 ms | **50.63 ms** | 27,798.78 | 27,954.82 | 0.887 s | 6.727 s | `927.6%` / `976.0%` | `0` / `0` | PASS |
| `cand_sust_crit/r28000 (#3)` | 28,000 | True | PASS (2/3) | 27,995.57 | 0.13 ms | 28.23 ms | 27,738.10 | 28,012.76 | 0.842 s | 5.743 s | `919.5%` / `956.0%` | `0` / `0` | PASS |
| `cand_sust_crit/r30000 (#1)` | **30,000** | **True** | **FAIL（HTTP P99 失败，非 DB 极限）** | 29,992.87 | **1.72 ms** | **66.40 ms** | **29,830.61** | 30,020.75 | 0.717 s | 7.013 s | `947.4%` / `1004.1%` | `0` / `0` | PASS |

### 3. 指标 C：纯 MQ 积压排空（0 HTTP，无首失败档，仅称已测最高）
| 积压量 `N` | 轮次 | 总耗时 | 总均排空 TPS | 10–90% 稳态 TPS | App / MQ / MySQL CPU 峰值 | 对账 |
| --- | --- | ---: | ---: | ---: | --- | --- |
| **`N = 300,000`** | R1 / R2 / R3 | `3.228s / 3.458s / 3.581s` | `92,925 / 86,748 / 83,775` (**均 `87,816.2`**) | `100,513 / 93,926 / 89,558` (**均 `94,665.6`**) | App `234–285%`, MQ `341–345%`, MySQL `193–210%` | 3/3 PASS |
| **`N = 500,000`** | R1 / R2 / R3 | `5.438s / 5.802s / 5.554s` | `91,942 / 86,173 / 90,027` (**均 `89,380.6`**) | `98,672 / 92,590 / 93,226` (**均 `94,829.6`**) | App `233–237%`, MQ `300–320%`, MySQL `166–225%` | 3/3 PASS |

---

## 五、定点补验专项结果、断言边界与历史可靠性缺口声明

### 1. 分离式 6 项专项测试（`cbc1c74`，零业务代码变更，已获独审签收；3/3 轮 6/6 PASS）
统一端到端守恒断言（`assertFullEndToEndConservation`）：DB 赢家 `(orderId -> userId)` 精确一致、`status != 0` 为 `0`、16 桶 DB 剩余库存与 Redis 库存一致且 `MIN(stock) >= 0`、Redis/DB 用户集一致、`pending == 0`、`inFlightOrderBatches == 0`、经现有 `RabbitQueueInspector` 检视全部 9 条队列 `ready == 0 && unacked == 0`（**边界说明**：队列断言经未改动老 `RabbitQueueInspector`，**不证明**缺队列/缺字段 fail-closed）。

| 序号 | 测试方法 | 实证覆盖内容与严格边界说明 | 结果 |
| :---: | --- | --- | :---: |
| **1** | `deterministicShardRoutingAndRetryBackToShardZeroContract` | `orderId % 4` 路由契约 + 显式验证 `order.retry.5s.queue` / `order.retry.30s.queue` 死信回流至 **shard 0 (`order.create`)** | **PASS** |
| **2** | `nonZeroShardBacklogBlocksRecoveryAndReconcileUntilConsumed` | 非 0 分片 `order.create.queue.2`（`mod 4 == 2`）积压拦截恢复补偿与静默对账，恢复消费后全链路守恒 | **PASS** |
| **3** | `realSameOrderIdRedeliveryAcrossShardsIsIdempotentWithoutSpuriousCompensation` | 并发突发真实覆盖全部 4 分片（`mod 4 = 0/1/2/3`），批内跳过 4 次 + 提交后跳过 4 次，零逐单降级、零 Redis 误补、全链路守恒 | **PASS** |
| **4** | `legitimateCrossOrderIdConflictAfterRedisMarkerLossCompensatesOnceAndConservesAllState` | 显式合法前置（DB 已有赢家 + Redis 用户标记缺失 → 走真实 `seckillByRedis` 预扣），精确补偿 1 次、保留原赢家 `orderId`、零逐单降级、全链路守恒 | **PASS** |
| **5** | `realBatchBucketExhaustionFallbackCommitsInBatchWithoutSingleFallback` | 32 笔合法单耗尽全部 16 桶（每桶精确 2 单）且 `"批量落库回退至逐单处理" == 0`、零补偿、全链路守恒（**边界说明**：验证无逐单降级且 16 桶耗尽，**未独立埋点正向证明指定函数 `executeBucketFallbackBatchTx` 被调用**） | **PASS** |
| **6** | `realSingleOrderFallbackPathUnderLegitimatePartialStockConflictConservesAllState` | 合法预扣补偿冲突重放叠加尾单触发 `批量落库回退至逐单处理，voucherId=9130005, size=11, reason=null`，6 次命中消费侧 `seckill_compensate_stock.lua` 7 天幂等键（`seckill:comp:{orderId}`）跳过、零二次误补、全链路守恒（**边界说明**：此为消费侧重复下单补偿幂等键，**不同于**未修复的 Pending 恢复 `seckill_rollback.lua` 缺口） | **PASS** |

### 2. 全量回归未通过记录、客观现象与因果边界（不冒称通过、不作未经证实的归因）
- **实测结果**：`cbc1c74` 两次全量 18 类跑出 **`75/76`**（`lean_addendum_mvn_test_76_attempt1_mgmt_race.log`）与 **`74/76`**（`lean_addendum_mvn_test_76_attempt2_clock_jump.log`），旧两类定向复核 **`11/12`**（`lean_addendum_preexisting_2classes_recheck.log`，`SeckillRecoveryAndReconciliationTest` 10/10 PASS，`BatchOrderAndTimeoutTest:207` `relayed=0`）。**不宣称全量可靠性通过。**
- **已实证现象 vs 待验证因果**：
  - 【已实证事实】宿主机 WSL2 `dmesg` 记录高频 `systemd-journald: Time jumped backwards, rotating.`（`wsl2_clock_jump_diag.txt`），测试日志中直接出现负启动耗时 `Started SeckillRecoveryAndReconciliationTest in -4.652 seconds` 与时间倒跳 `22:17:42.319 → 22:17:29.505`；同时 `BatchOrderAndTimeoutTest:207` 实测出现 `relayed=0`，且 `565e3c0` 原生存在 `next_retry_time` 纳秒进位风险（`11aa749` 未回移）。
  - 【待验证项】① **未证实** `SeckillRecoveryAndReconciliationTest:482`（`unacked=1`）失败瞬间发生了 `+16.5s` 正向跳变；② **未证实** `BatchOrderAndTimeoutTest:207` 本次具体是时钟跳变还是纳秒舍入所致。
- **撤回前版第四缺口误判**：已逐行复核 `OrderCreateConsumer.java:422–441`（先 `selectById` → `INSERT` → 捕获 `uk_user_voucher` 返回 `DUPLICATE_ORDER`，仅 `INSERT` 成功才调用 `deduct`）与 `StockBucketService.java:40–57`（无预查/预扣），撤回前版“售罄后逐单回退先扣库存”的错误表述。

### 3. 保留待 Owner 裁决的 3 项历史 B0 可靠性补丁（严守红线，未悄加修补）
1. `seckill_rollback.lua` 7 天原子 `orderId` 退库守卫 + `SeckillPendingRecoveryTask` `HSCAN` 批内去重（`409c846` 修复；与消费侧 `seckill_compensate_stock.lua` 7 天幂等键属不同路径）；
2. `RabbitQueueInspector` 对 AMQP `getQueueInfo==null` 与 Management HTTP 200 缺追踪队列/缺计数字段 fail-closed（`c4aa42f` 修复）；
3. `OrderTimeoutScanTask` / `LocalMessageService` 的 `next_retry_time` 秒级截断（`11aa749` 修复）。

---

## 六、完整本地归档索引、Git Bundle 恢复命令与清理收尾证明

### 1. 三套独立本地归档目录（全部经 `sha256sum` 复核无损）
1. **原始容量归档（100% 不可变，5/5 SHA 与已签收版本完全一致）**：`D:/wyl/_archive/voucher-lean-capacity-1230-raw-evidence/`
   - `ve1230-lean-1230-runs.tar.gz`（`698,954,954` B，SHA-256 `fc2e437239b5dd9ca6f3d7b5d5bb41d0a92b8d6d3de4fdf13ac366fbf546d3ed`）：含全部 46 轮原始数据及 `_harness/` 全部发压/采集/测试脚本与补丁（`run_bench_lean.py`、`test_run_bench_lean_fail_closed.py`、`build_lean_jar_only.sh`、`run_lean_s1_s2.sh`、`run_lean_s3.sh`、`run_lean_s4.sh`、`run_lean_candidate_strict.sh`、`run_lean_candidate_confirm.sh`、`run_lean_mvn_tests.sh`、`diff_565e3c0_to_2701ddc_screening.patch`、`diff_565e3c0_to_ccba330_candidate.patch`）
   - `ve1230-lean-1230-runs.SHA256SUMS`（`113,396` B，SHA-256 `52aa3c4a45c35e1a711b457c774d3c1c7d8869f4a411f3b09e3e3d2cb5dde082`）
   - `LEAN-CAPACITY-ROLLUP-1230.json`（`102,580` B，SHA-256 `eae026164b526501943e8b9965b6d6820c7158904741e9e29914dde88e968411`）
   - `lean_candidate_mvn_test_full.log`（`442,384` B，SHA-256 `6c72c366e82d666dc920328b8986748698d2f04441f70101e2264cf6e3af5df8`）
   - `run_bench_lean_fail_closed_parser.log`（`1,712` B，SHA-256 `72522919a53835a0a774e4885836a73d70ab3298ebad809b2d0f7304649a0b57`）
2. **定点补验归档（100% 不可变，6/6 `ADDENDUM-SHA256SUMS.txt` 复核 OK）**：`D:/wyl/_archive/voucher-lean-capacity-1230-addendum-evidence/`
   - `diff_ccba330_to_cbc1c74_test_only.patch`（`c8781b15dd9c722d3b5aaaa3cd95cfbb6917c6fbab48c2c6d449bd3e31b61b53`）
   - `lean_sharding_boundary_6_targeted.log`（`629f1b65fe4d5dbd0a7e4bf2c84a5c60b4e7d53e59298743b1d96978b67e2943`）
   - `lean_addendum_mvn_test_76_attempt1_mgmt_race.log`（`eddc4c87887057fbc5fb8896123fb7180fab21e77f0f12c2ae5e29815cd53c16`）
   - `lean_addendum_mvn_test_76_attempt2_clock_jump.log`（`29c4201aef7cb2f25687ee5a8b7634cf1a40e401b9d32191da89477c48dab075`）
   - `lean_addendum_preexisting_2classes_recheck.log`（`a13c12942c502c96fc19e732a1345792c327f1bf23ee67963eaf0ea1a7d55a6b`）
   - `wsl2_clock_jump_diag.txt`（`be5903d87e43289c2c12b8fe2bd810b1b58f6e0dc0559c7b13abdb27ca7c7bed`）
3. **本轮收尾可恢复 Git Bundle 与脚本归档（3/3 `CLOSEOUT-BUNDLE-SHA256SUMS.txt` OK）**：`D:/wyl/_archive/voucher-lean-capacity-1230-closeout-bundle/`
   - `voucher-lean-capacity-1230-commits.bundle`（`1,572,102` B，SHA-256 **`ffa624e36573b85f0b932d8eb39d3c24a2b8e770e5c7377a9b09b97dcd5b85cd`**）：完整历史 Git bundle，内含 5 条显式 ref（`refs/heads/exp/lean-capacity-1230` @ `cbc1c74` 及 4 个固定提交标签 `lean-1230-base-565e3c0`、`lean-1230-screen-2701ddc`、`lean-1230-candidate-ccba330`、`lean-1230-addendum-cbc1c74`）
   - `build_lean_base.sh`（`1,499` B，SHA-256 `5d57fecded2331906d82e70d2fdbdd76186132e58d25f930cabd975093f86a1f`）：Java 发压器（源自 `main ff5aedd` `experiments/capacity-1229/tools/`）与基础镜像构建脚本
   - `run_lean_mvn_tests.sh`（`2,452` B，SHA-256 `09ebc04831da1fd6582a1f0fe466c7aad1625fc9a82b946071ec131c790b17e7`）：隔离三件套 Maven 回归与定向补测执行脚本

### 2. 固定提交恢复命令（已在清理工作树前通过独立临时 `git clone` 实测验证通过）
```bash
# 1. 校验 bundle 完整性（应输出 "is okay" 与 5 条 refs）
git bundle verify D:/wyl/_archive/voucher-lean-capacity-1230-closeout-bundle/voucher-lean-capacity-1230-commits.bundle

# 2. 任意独立目录一键恢复全部 4 个固定提交
git clone D:/wyl/_archive/voucher-lean-capacity-1230-closeout-bundle/voucher-lean-capacity-1230-commits.bundle /path/to/restore-lean-1230
cd /path/to/restore-lean-1230
git checkout lean-1230-candidate-ccba330   # 恢复主推荐业务候选 ccba33026d0c631cf6fa30529ca0b1f7003af9af
git checkout lean-1230-addendum-cbc1c74    # 恢复含 6 项补验测试提交 cbc1c74af0e3b1f17e1f5e5a519597ff014ea6cd
git checkout lean-1230-screen-2701ddc      # 恢复 S3/S3a/S4/S4a 筛选提交 2701ddc6ebcf23f9fede256d9e7d0b4a9fb80358
git checkout lean-1230-base-565e3c0        # 恢复锁定 B0 基线 565e3c0c7b087f0e36ae6740d1854ec061c37390
```

### 3. 安全清理与主仓/宿主机最终状态
- **已安全清理（仅限本轮专用资源）**：
  - 移除临时工作树 `D:/wyl/voucher-engine-wt-lean-1230`（清理前 `git status` clean）；
  - 删除临时本地分支 `exp/lean-capacity-1230`（清理前已写入并实测恢复上述完整 Git bundle）；
  - 清理可再建 WSL 临时目录 `/tmp/ve1230-lean-harness`、`/tmp/ve1230-lean-runs`、`/tmp/ve1230-lean-tools`（`ls -ld /tmp/ve1230*` 确认零残留）。
- **已严格保护（零改动/零误删）**：
  - 主仓 `D:/wyl/voucher-engine-p0-fix-20261213`：`main = ff5aedd2d31f81d969f21cdd1ad0b8ea1dbdb3ce` clean，`README.md` 零改动，工作树列表仅余主仓，本地分支仅余 `main`；
  - 上述三套本地归档目录及远端报告分支 `report/voucher-lean-capacity-1230` 完整保留；
  - Docker 仅保留健康运行中的 `comfy-wan22-i2v-comfyui-1`，未重启宿主机或 WSL，未触碰其他任务或历史数据。
- **收尾待办**：本提交推送至 Draft PR #7 后停止；待 Dot 确认关闭 PR #7（不合并），并交由 Owner 最终拍板选型方案及是否叠加上述 3 项历史可靠性补丁。
