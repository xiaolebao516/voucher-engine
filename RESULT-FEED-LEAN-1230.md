# VOUCHER-LEAN-CAPACITY-1230 — 精简高性价比容量优化终版对照报告（DO NOT MERGE）

- **Task ID**: `VOUCHER-LEAN-CAPACITY-1230`（基于冻结基线 `565e3c0` 的收益/复杂度性价比实验 — 严守边界，不动 `main` / `README.md` / 学习基线，待 Dot 独立复核与 Owner 最终选型）
- **Leader**: EE317 Antigravity Desktop Gemini Neon (XHigh)（`dalebao516` Google AI Pro 既有额度，无额外模型/账号/付费/回退）
- **Protocol**: `v1.3.0`（本报告为 Leader 自测与本地全量归档证据，**尚未经 Dot 原生小代理独立复核**，自测不冒充独立验收）
- **固定提交与产物追踪**：
  - **锁定基线 B0 SHA**：`565e3c0c7b087f0e36ae6740d1854ec061c37390`（仅含 Pending NACK/RETURN + 同步异常修复 + `active_user_id`；绝未悄加后续可靠性修补）
  - **筛选对照分支提交（S3/S3a/S4/S4a）**：`2701ddc6ebcf23f9fede256d9e7d0b4a9fb80358`（JAR `57910fb19948e1a8c3883b716575d76274b4d0796da81a1ec5f63f7e98c5d32d`）
  - **主推荐最终候选 `Lean-MQ-MyBatis` 提交**：**`ccba33026d0c631cf6fa30529ca0b1f7003af9af`**（分支 `exp/lean-capacity-1230`，隔离工作树 `D:/wyl/voucher-engine-wt-lean-1230` clean；JAR SHA-256 **`d0d5401af62eca5674540452497358a73b2af2776d21894ac683074582929089`**；`src/main/` 相对 `565e3c0` 仅 **6 文件 `+152/-33` 行**，`OrderCreateConsumer` 仅改 **1 行**！）
  - **主仓保护校验**：`D:/wyl/voucher-engine-p0-fix-20261213` 保持 `main = ff5aedd2d31f81d969f21cdd1ad0b8ea1dbdb3ce` 干净零改动，`README.md` 零改动
- **当前状态**：**全部 46 轮受控筛选与最终候选严格验证（累计 25,033,459 笔真实订单，46/46 严格 fail-closed 对账通过）及全量 18 类 73/73 `mvn test -DreuseForks=false`（含分片与事务边界专项回归 3/3）已完成，本地 792 文件原始归档 `sha256sum -c` 100% 通过；已推送 PR #7 等待 Dot 独立复核与 Owner 最终拍板。**

---

## 一、最终收益/复杂度/维护成本综合对照表（供 Owner 最终选型）

统一实验口径：相同 **32 vCPU** 容器配额、相同 **2,048-lane 已校准 Java 发压器**（`OpenLoopLoadGen.java` `d58dffdd...`）、相同主链路口径（仅 `rate-limit=false`，不改生产 `application.yml` 中 `rate-limit.enabled: true` 默认；其余 `timeout-scan`/`reconcile`/`pending-recovery`/`refund-relay`/`cache-refresh` + MySQL 双 1/`REPEATABLE-READ` + Redis AOF `everysec/noeviction` + RabbitMQ 持久化队列/Confirm/mandatory/手动 ACK 全开）、严格 fail-closed 逐单双向/用户集/16 桶库存/全队列零残留核验。

| 方案 | 改动规模与组成（相对 `565e3c0`） | 指标 A：HTTP 15s（对比完整版 `34k`） | 指标 B：持续落库 30s（对比完整版 `27.57k`） | 指标 C：纯 MQ 排空（`N=300k` 对 B0 / `N=500k` 对 `c4aa42f`） | 实证瓶颈定位（真实 CPU/锁/Pending 遥测） | 学习与维护成本 | 推荐评级 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| **B0（已签收基线）** | `0 LOC`（冻结默认：`c4×b250`, `hikari=10`, `256M BP`, 单队列, Keep-Alive=100, 单线程 Redis） | **24k 3/3**（`7.86ms`）<br>`30k` 坍塌至 `26.1k/760ms`（`70.6%`） | **18k 3/3**（**`17,918.7 TPS`**）<br>`19k` 0/2 纯服务端首失败（`65.0%`） | `300k × 3`: **`27,726.9 / 31,426.3`**<br>*(未跑 `500k`)* | 纯排空 MQ 锁死 `86–105%`；单核 Redis 逼近 `89%`；高档 `pend_pk=125k`、`locks=48–120` | 基线 | 参考基线 |
| **S1: 纯配置 A** | `0 LOC`（仅 Keep-Alive=-1 + Tomcat 400 + Pub 8×8 + Redis IO2；维持 `c4×b250/256M/1Q`） | `26k` FAIL(`117ms`); `30k` `lg_valid=True` `29,993/s` 但 `61.4ms` FAIL | `19k` PASS(`18,964`); `22k` FAIL(`18,874`) | *(未跑)* | Keep-Alive+Redis IO2 救回 `30k` 坍塌，但单队列仍卡 `db_win ~18–19k`、`pend_pk=195k`、`locks=307` | 极低 | 仅排障对照 |
| **S2: 纯配置全量** | `0 LOC`（S1 + `c8×b500` + `hikari=16` + `1G BP/Redo`，仍单队列 + MyBatis） | `30k` FAIL(`81.3ms`); `34k` FAIL(`121ms`) | `22k` FAIL(`19,035`); `26k` FAIL(`18,234`) | `300k × 1`: **`48,970.8 / 51,824.2`**（**+76.6%** vs B0） | 证伪“仅靠调大 BP/批大小即可突破持续落库”：单队列在并发发布+消费时锁死 `~19k`，排空 MQ 锁死 `139%`，`locks=55–949` | 极低（纯配置） | 零代码上限（排空 +77%，持续无解） |
| **S4a: 单队列 + JDBC（消融）** | `+~48 LOC`（S2 + 直接 JDBC，**无分片、无消费池**，`2701ddc`） | *(消融)* | `22k` PASS（`21,891`, `16.1ms`, `locks=6`） | `300k × 1`: **`53,561.9 / 56,615.6`**（仅 **+9.4%** vs S2） | **交互实证 1**：不拆单队列时 MQ 仍锁死 `131%`，绕过 MyBatis 的纯排空收益被单队列吃掉 | 中–高（绕过 ORM） | **不推荐**（低 ROI） |
| **S3a: 仅 4 分片（消融）** | `~90 LOC`（S2 + 4 持久化分片，**关消费池、保留 MyBatis**，`2701ddc`） | *(消融)* | `28k` PASS（`27,862`, `25.9ms`, `locks=0`） | `300k × 1`: **`86,229.2 / 96,999.2`**（**3.11×** B0） | **交互实证 2**：`565e3c0` 发布端已有独立 `StripedPublisher`，主连接仅服务消费端，关消费池吞吐几乎无差，但 App 峰值顶满 `1202%`/MQ `370%` | 极低 | 极简备选（省 40 行，CPU 峰值略高） |
| **★ 主推荐最终候选：`Lean-MQ-MyBatis` (`ccba330`)** | **6 文件 `+152/-33` LOC**（4 持久化分片 + `ConsumerConnectionPool` + 精简配置；**100% 保留标准 MyBatis `<foreach>`、原 Hutool JSON、原发布池**，`OrderCreateConsumer` 仅改 **1 行**！） | **已测最高 3/3 档：`30,000 req/s`**（均 `29,966.7/s`, **`33.34ms`**, `locks=0`, **`88.2%`** 完整版）<br>`32k` 2/3 边缘（全 `lg_valid=True`, R1 `32.7ms`/R2 `59.3ms`/R3 `36.5ms`）；`34k` 0/1（含 S3 0/2） | **已测最高 3/3 档：`26,000 req/s`**（窗口均 **`25,862.5 TPS`**, 中段 `25,999.0`, `31.98ms`, `catchup=0.627s`, **`93.8%`** 完整版）<br>`28k` **2/3 边缘**（全 `lg_valid=True`, 3 轮 DB 均 `27,785 TPS` 达标, 仅 R2 `http_p99=50.63ms` 超 0.63ms）；**`30k` 纯服务端 `http_p99=66.4ms` 首失败**（`lg_valid=True`, DB 仍达 `29,831 TPS` 无积压！） | **`300k × 3`**：**`87,816.2 / 94,665.6`**（**3.17× / 3.01× B0**）<br>**`500k × 3`**：**`89,380.6 / 94,829.6`**（**`81.5% / 80.5%`** 完整版） | **瓶颈成功前移且清晰可控**：MQ 释放至 `300–366%`，MySQL 零锁等待且 `30k` 持续仍可写 `29.8k TPS`；新上限转移至 App CPU（`28k–30k` 均 `920–950%`，由 MyBatis OGNL + Hutool JSON 与 HTTP 共享 12 核所致），无任何隐式积压 | **低**（标准 Spring AMQP + 标准 MyBatis + 标准 JSON，零手写 SQL 拼接与事务绑定心智负担，面试/学习结构极其清晰） | **★★★★★ 首选推荐**（~16% 代码量换回 **88% HTTP / 94% 持续 / 82% 排空**，三项全过 80% 参考线！） |
| **可选加码：S4 `Lean-MQ + JDBC`（筛选实证）** | `+48 LOC`（在 `Lean-MQ-MyBatis` 基础上加 `insertIgnoreBatchFast` 绕过 MyBatis，`2701ddc`，仍零手写 JSON/发布池重构） | 筛选：`30k` PASS(`49.1ms`), **`34k` PASS(`46.9ms`, `catch=0.28s`)**（未做 3/3 严格复测） | 筛选：`24k` PASS(`23.9k`), `28k` PASS(`27,874`, `44.2ms`, `catch=0.47s`)（与 `Lean-MQ-MyBatis` 同 28k 档） | 筛选 `300k × 2`：**`121,382.1 / 136,682.8`**（R1 `148.2k/163.1k`, R2 `94.6k/110.3k`, **4.38× B0**） | **强正向交互**：4 分片解放 MQ 后，JDBC 消除每批 500 行 MyBatis OGNL 反射将排空 App CPU 从 `235–285%` 降至 `176–201%`，纯排空再涨 ~35–40%、`34k` HTTP P99 降 ~10ms；但持续落库 28k 档未进一步抬高 | **中–高**（绕过 MyBatis ORM，需手写 SQL 拼接 + `DataSourceUtils` 事务连接绑定 + 冲突回退双路径维护 + 表结构变更同步维护） | **★★★☆ 按需选配**（仅在明确需要 110k+ 纯排空或 34k HTTP 且愿承担绕过 ORM 维护成本时选用） |
| **对照参考：完整版 `c4aa42f` (`main`)** | 17 文件 `+952/-159` LOC（含 4 分片 + 消费池 + JDBC + 手写 JSON + `StripedPublisher` 重构 + TraceId/Lua + 3 项可靠性补丁） | **34k 3/3**（累计 6/6, `31.76ms`）；`40k` 纯服务端首失败（`50.86ms`） | **28k 3/3**（**`27,574.2 TPS`**, 历史 5/6）；`30k` 纯服务端首失败（`97.68%`） | `500k × 2`: **`109,651.0 / 117,759.1`**（4 核 MQ 满载） | 全栈高优化但引入手写 JSON 解析、发布池重写与 ORM 绕过，维护复杂度最高 | 高 | 极限性能天花板对照 |

---

## 二、因果与交互关键发现（全部来自真实受控实测，零臆断）

1. **最大单一架构杠杆 = RabbitMQ 持久化 4 分片队列（而非调大 MySQL Buffer Pool 或绕过 MyBatis）**：
   - S1 → S2（0-LOC，从 `256M BP / c4×b250` 扩至 `1G BP / 1G Redo / c8×b500 / hikari=16`）仅将纯排空提升 `+76.6%`（`27.7k → 49.0k`），**持续落库却丝毫未动（卡死 `19.0k TPS`）**，因单队列在同时承受发布确认与消费拉取时锁死 `pending` 积压至 `88k–235k` 并诱发 `SeckillPendingRecoveryTask` 重投放大与 `Innodb_row_lock_waits` 暴增（`0 → 949`）。
   - 加入 4 条持久化队列分片后，MQ CPU 立即从 `139%` 释放至 `300–366%`，持续落库瞬间突破至 `26k 3/3` / `28k 2/3`（DB 自身至 `30k` 仍可零积压写入 `29,831 TPS`！），纯排空跃升至 **`87.8k–89.4k total / 94.7k–94.8k steady TPS`**（3.17× B0）。
2. **明确证实两组交互效应**：
   - **`MQ 分片 × 直接 JDBC` 强正向交互**：单队列下加 JDBC（S2 → S4a）纯排空仅增 `+9.4%`（`49.0k → 53.6k`，仍受单队列 Erlang Actor 封顶）；在 4 分片释放 MQ 后加 JDBC（S3 → S4），纯排空增幅放大至 **`+35%–40%`**（`87k → 121k`），且释放的 App CPU 将 `34k` HTTP P99 从 `57.5ms` 压至 `46.9ms`。
   - **`MQ 分片 × 消费独立连接池` 交互（低吞吐差、稳 CPU 峰值）**：因 `565e3c0` 发布端已独立使用 `StripedPublisherConnectionFactory`，主 `CachingConnectionFactory` 已无发布流量争抢；4 分片下关闭 `ConsumerConnectionPool`（S3a）吞吐与 S3 几乎一致（`86.2k` vs `86.8k`，`27.86k` vs `27.84k`），但开启 `ConsumerConnectionPool`（仅 ~40 行标准 Spring AMQP）可降低并发帧复用竞争，将 `28k` App 峰值从 `1,202%` 压平至 `924–1,080%`，且具备清晰的读写/收发连接隔离工程语义。
3. **不研究自定义 JSON 与发布池重构的合理性已获间接实证**：
   - 仅 `Lean-MQ-MyBatis` + 48 行 JDBC（S4，零自定义 JSON、零发布池重构）便已在筛选中跑出 `34k` HTTP PASS、`28k` 持续 PASS、`121k` 纯排空，证明手写 JSON 解析与 228 行 `StripedPublisherConnectionFactory` 重构在当前配额下并非性价比优先项，完全符合 Owner 审慎克制的方向。

---

## 三、最终候选 `Lean-MQ-MyBatis`（`ccba330`）严格验证明细（20 轮全 `verified=True`）

### 1. 指标 A：15s HTTP 受理（`30k` 3/3 稳档，`32k` 2/3 边缘，`34k` 饱和失败）
| Tag | Rate | `lg_valid` | `http_pass` | 实受理 QPS | `disp_p99` | `http_p99` | `db_win` TPS | `db_catchup` | `all_quiet` | App/MQ/Redis CPU 峰值 | 对账 |
| --- | ---: | :---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| `cand_http_crit/r30000 (#1)` | **30,000** | True | **PASS (1/3)** | 29,987.47 | 1.27 ms | 42.19 ms | 29,656.67 | 2.471 s | 6.663 s | App `1130%` / MQ `340%` / Redis `170%` | PASS |
| `cand_http_crit/r30000 (#2)` | **30,000** | True | **PASS (2/3)** | 29,931.40 | 0.15 ms | 29.72 ms | 29,384.87 | 2.436 s | 5.291 s | App `865%` / MQ `305%` / Redis `154%` | PASS |
| `cand_http_crit/r30000 (#3)` | **30,000** | True | **PASS (3/3)** | 29,981.13 | 0.16 ms | 28.10 ms | 29,998.69 | 2.440 s | 5.288 s | App `925%` / MQ `304%` / Redis `151%` | PASS |
| `cand_http_crit/r32000 (#1)` | 32,000 | True | PASS (1/3) | 31,973.60 | 0.14 ms | 32.68 ms | 31,646.71 | 2.309 s | 4.867 s | App `1025%` / MQ `358%` / Redis `182%` | PASS |
| `cand_http_32k_2x/r32000 (#2)` | 32,000 | **True** | **FAIL (1/2)** | 31,961.73 | 0.79 ms | **59.29 ms** | 31,856.90 | 0.438 s | 2.941 s | App / MQ / Redis 见 rollup | PASS |
| `cand_http_32k_2x/r32000 (#3)` | 32,000 | True | PASS (2/3) | 31,976.33 | 0.14 ms | 36.48 ms | 31,885.43 | 2.487 s | 5.627 s | 见 rollup | PASS |
| `cand_http_crit/r34000 (#1)` | **34,000** | False | **FAIL (0/1)** | 33,989.67 | 50.49 ms | **72.81 ms** | 33,432.08 | 2.517 s | 5.462 s | App `942%` / MQ `334%` / Redis `164%` | PASS |

### 2. 指标 B：30s 正常开环持续落库（`26k` 3/3 稳档，`28k` 2/3 边缘，`30k` 纯服务端首失败）
| Tag | Rate | `lg_valid` | `sust_pass` | 实受理 QPS | `disp_p99` | `http_p99` | 窗口 DB TPS | 中段稳态 TPS | `db_catchup` | `all_quiet` | `mq_peak` / `locks` | 对账 |
| --- | ---: | :---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| `cand_sust_26k_3x/r26000 (#1)` | **26,000** | True | **PASS (1/3)** | 25,999.43 | 0.14 ms | 30.89 ms | **25,879.33** | 25,978.35 | 0.456 s | 7.501 s | `0` / `0` | PASS |
| `cand_sust_26k_3x/r26000 (#2)` | **26,000** | True | **PASS (2/3)** | 25,999.33 | 0.13 ms | 25.64 ms | **25,955.10** | 25,985.82 | 0.585 s | 4.474 s | `0` / `0` | PASS |
| `cand_sust_26k_3x/r26000 (#3)` | **26,000** | True | **PASS (3/3)** | 25,999.43 | 0.26 ms | 39.40 ms | **25,752.98** | 26,032.86 | 0.841 s | 2.794 s | `0` / `0` | PASS |
| `cand_sust_crit/r28000 (#1)` | 28,000 | True | PASS (1/3) | 27,993.70 | 0.23 ms | 49.70 ms | 27,818.33 | 27,985.25 | 0.810 s | 6.819 s | `0` / `0` | PASS |
| `cand_sust_crit/r28000 (#2)` | 28,000 | **True** | **FAIL (1/2)** | 27,996.83 | 0.25 ms | **50.63 ms** | 27,798.78 | 27,954.82 | 0.887 s | 6.727 s | `0` / `0` | PASS |
| `cand_sust_crit/r28000 (#3)` | 28,000 | True | PASS (2/3) | 27,995.57 | 0.13 ms | 28.23 ms | 27,738.10 | 28,012.76 | 0.842 s | 5.743 s | `0` / `0` | PASS |
| `cand_sust_crit/r30000 (#1)` | **30,000** | **True** | **FAIL (0/1)** | 29,992.87 | **1.72 ms** | **66.40 ms** | **29,830.61** | 30,020.75 | 0.717 s | 7.013 s | `0` / `0` | PASS |

### 3. 指标 C：纯 MQ 积压排空（0 HTTP，双积压同口径实测，不硬造失败档）
| 积压量 `N` | 轮次 | 总耗时 | 总均排空 TPS | 10–90% 稳态 TPS | App / MQ / MySQL CPU 峰值 | 对账 |
| --- | --- | ---: | ---: | ---: | --- | --- |
| **`N = 300,000`**（对 B0） | R1 / R2 / R3 | `3.228s / 3.458s / 3.581s` | `92,925 / 86,748 / 83,775` (**均 `87,816.2`**) | `100,513 / 93,926 / 89,558` (**均 `94,665.6`**) | App `234–285%`, MQ `341–345%`, MySQL `193–210%` | 3/3 PASS |
| **`N = 500,000`**（对 `c4aa42f`） | R1 / R2 / R3 | `5.438s / 5.802s / 5.554s` | `91,942 / 86,173 / 90,027` (**均 `89,380.6`**) | `98,672 / 92,590 / 93,226` (**均 `94,829.6`**) | App `233–237%`, MQ `300–320%`, MySQL `166–225%` | 3/3 PASS |

---

## 四、可靠性验证与历史 B0 故障缺口透明声明

1. **已实证通过的可靠性验证（Leader 自核）**：
   - **全量回归与分片/事务边界专项回归**：`mvn -o test -DreuseForks=false`（真实双 1 MySQL 8.0 + Redis 7 AOF + RabbitMQ 3.13）**18 类 73/73 全通过（0 失败、0 错误、0 跳过）**，原始完整日志归档 `lean_candidate_mvn_test_full.log`。其中新增 `LeanShardingAndBoundaryTest` **3/3 全通过**：① 确定性 4 分片路由与 shard 0 兼容契约；② 非 0 分片 `order.create.queue.2` 在途消息准确触发 `RabbitQueueInspector` 检出并拦截 `SeckillPendingRecoveryTask` 误补偿与 `SeckillReconciliationTask` 静默对账，恢复消费后完整收敛；③ 暂停消费令 32 笔合法单（触发 16 桶耗尽换桶）与 4 笔同用户重复 orderId 冲突消息进入同一消费批次，实证标准 MyBatis `BatchConflictException` 事务回滚重跑与换桶重分配严格原子、零超卖、零残留。
   - **压测逐单对账**：全部 **46 轮**（含筛选 26 轮 + 候选严格验证 20 轮，累计 **`25,033,459`** 笔订单）均通过逐单 `(orderId, userId)` 双向排序 SHA-256 一致、Redis/DB 用户集合排序 SHA-256 一致、16 桶库存守恒、`db_non_zero_status_orders == 0`、`redis_pending == 0` 及 6/6（单队列）或 9/9（4 分片）持久化队列终态严格整数 `0` 校验；采集器 `run_bench_lean.py` 经 **10/10** 双模式 fail-closed 单测通过。
   - **说明**：`run_bench_lean.py` 仅将 `docker stats` 采样移至独立后台线程以消除对 `pure-drain` `db_orders` 轮询的 2 秒阻塞抖动，不改变任何业务代码或门禁口径。
2. **必须向 Owner 明确告知的历史 B0 故障可靠性缺口（按本轮红线绝未悄加修复，不可冒称已修）**：
   - 因本轮严格以 `565e3c0` 为基线且禁止悄加无关可靠性补丁，以下 3 项已在 `main`（`c4aa42f`）修复的历史缺口在 `ccba330` 中**原样保留**：
     1. `seckill_rollback.lua` 无 7 天原子 `orderId` 退库守卫且 `SeckillPendingRecoveryTask` 无 `HSCAN` 批内去重（`409c846` 修复）；
     2. `RabbitQueueInspector` 对 AMQP `getQueueInfo==null` 与 Management HTTP 200 缺追踪队列/缺计数字段仍默认记 `0`、非 fail-closed（`c4aa42f` 修复）；
     3. `OrderTimeoutScanTask` / `LocalMessageService` 的 `next_retry_time` 未做秒级截断（`11aa749` 修复）。
   - **架构建议（供 Owner 选型封板时一并裁决）**：若 Owner 选定 `Lean-MQ-MyBatis` 作为精简主线/学习封板，建议明确决定是否**仅叠加上述 3 项纯可靠性补丁**（与性能优化解耦、保留 100% 标准 MyBatis 与低复杂度），再由 Owner 授权后执行正式集成。

---

## 五、本地全量原始归档索引与待核验/待清理项

本地归档目录：`D:/wyl/_archive/voucher-lean-capacity-1230-raw-evidence/`（792 个原始文件全量 `sha256sum -c` OK，大包仅存本地、不推公开 Git）：

| 文件名 | 大小 (Bytes) | SHA-256 | 说明 |
| --- | ---: | --- | --- |
| `ve1230-lean-1230-runs.tar.gz` | 698,954,954 | `fc2e437239b5dd9ca6f3d7b5d5bb41d0a92b8d6d3de4fdf13ac366fbf546d3ed` | 全量 46 轮原始 pair/DB/Redis/MQ/samples/logs + `_harness/`（含全部脚本、两份 `.patch`、单测与 Maven 日志，共 792 文件，**仅存本地**） |
| `ve1230-lean-1230-runs.SHA256SUMS` | 113,396 | `52aa3c4a45c35e1a711b457c774d3c1c7d8869f4a411f3b09e3e3d2cb5dde082` | 792 文件逐文件 SHA-256（`sha256sum -c` 792/792 OK） |
| `LEAN-CAPACITY-ROLLUP-1230.json` | 102,580 | `eae026164b526501943e8b9965b6d6820c7158904741e9e29914dde88e968411` | 全部 46 轮结构化汇总与逐轮双边 SHA-256/CPU/MySQL 遥测（**随本提交上传 PR #7**） |
| `lean_candidate_mvn_test_full.log` | 442,384 | `6c72c366e82d666dc920328b8986748698d2f04441f70101e2264cf6e3af5df8` | 18 类 73/73 全量 Maven 回归原始日志（内置于本地归档与目录） |
| `run_bench_lean_fail_closed_parser.log` | 1,712 | `72522919a53835a0a774e4885836a73d70ab3298ebad809b2d0f7304649a0b57` | `run_bench_lean.py` 6/9 队列 fail-closed 10/10 单测原始日志（**随本提交上传 PR #7**） |
| `diff_565e3c0_to_ccba330_candidate.patch` | 16 KB | 见包内 `_harness/` | 完整 `565e3c0..ccba330` 源码补丁（**随本提交上传 PR #7** 供独立审阅） |

- **宿主机与工作树现状**：
  - 主仓 `D:/wyl/voucher-engine-p0-fix-20261213`：`main = ff5aedd2d31f81d969f21cdd1ad0b8ea1dbdb3ce`（`git status` clean，零改动）；
  - 隔离工作树 `D:/wyl/voucher-engine-wt-lean-1230`：分支 `exp/lean-capacity-1230` @ `ccba33026d0c631cf6fa30529ca0b1f7003af9af`（`git status` clean），暂保留供 Dot 原生小代理独立复核，**复核签收并经指示后再行安全清理**；
  - Docker 仅保留健康运行中的 `comfy-wan22-i2v-comfyui-1`，所有压测/测试临时容器零残留。
- **未验证/待决项**：
  1. **待 Dot 原生小代理独立复核**（792 文件 SHA、46 轮原始数据与 TPS 重算、`ccba330` 代码零悄加修补、73/73 日志、`main` 零改动）；
  2. **待 Owner 最终拍板选型**（推荐首选 `Lean-MQ-MyBatis`，可选加码 `Lean-MQ + JDBC`，并裁决是否叠加 3 项历史可靠性补丁），获批前绝不触碰 `main`、`README.md` 或合并 PR #7。
