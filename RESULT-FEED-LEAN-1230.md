# VOUCHER-LEAN-CAPACITY-1230 — 精简高性价比容量优化对照与定点补验报告（DO NOT MERGE）

- **Task ID**：`VOUCHER-LEAN-CAPACITY-1230`（基于冻结基线 `565e3c0` 的收益/复杂度性价比实验 — 严守边界，不动 `main` / `README.md` / 学习基线，未获 Owner 选型前不封板、不合并）
- **Leader**：EE317 Antigravity Desktop Gemini Neon (XHigh)（`dalebao516` Google AI Pro 既有额度，无额外模型/账号/付费/回退）
- **Protocol**：`v1.3.0`（明确区分**已获独立签收**与**本轮新增 Leader 自测补验，待 Dot 复核**，自测不冒充独立验收）
- **独立签收与本轮补验状态**：
  - **已获 Dot 原生 GPT-6.2 Astra Ultra 小代理独立签收**：原始归档 `792/792` SHA 吻合、全部 46 轮 `25,033,459` 笔原始 `(orderId, userId)` 逐单双向、用户集合、16 桶守恒、9/6 持久化队列清零及 20 轮时序复算均通过；`ccba330` 业务变更 6 文件 `+152/-33` 与 JAR/patch 对应；`main` 干净；通过正常容量实证与保留 MyBatis 的性价比推荐（不重跑 46 轮）。
  - **本轮新增定点补验（Leader 自测，待 Dot 复核）**：① 针对独审指出的原专项③不足，在 **`src/test/` 仅测提交 `cbc1c74`**（**`src/main/` 与 `pom.xml` 相对 `ccba330` 严格零改动**）补齐 6 项分离式全链路故障守恒集成测试并通过；② 按独审与 Owner 21:03 要求完成全报告口径校准、边界修正与 `观测现象 → 定位瓶颈 → 优化方向` 证据链梳理；③ 原始归档保持 100% 不可变，补验日志与补丁独立落盘 `D:/wyl/_archive/voucher-lean-capacity-1230-addendum-evidence/`。
- **固定提交与产物追踪**：
  - **锁定基线 B0 SHA**：`565e3c0c7b087f0e36ae6740d1854ec061c37390`（仅含 Pending NACK/RETURN + 同步异常修复 + `active_user_id`；绝未悄加后续 3 项可靠性修补）
  - **筛选对照分支提交（S3/S3a/S4/S4a）**：`2701ddc6ebcf23f9fede256d9e7d0b4a9fb80358`（JAR `57910fb19948e1a8c3883b716575d76274b4d0796da81a1ec5f63f7e98c5d32d`）
  - **主推荐业务候选 `Lean-MQ-MyBatis` 提交（零改动）**：**`ccba33026d0c631cf6fa30529ca0b1f7003af9af`**（JAR SHA-256 **`d0d5401af62eca5674540452497358a73b2af2776d21894ac683074582929089`**，未重编译、字节级一致；`src/main/` 相对 `565e3c0` 仅 **6 文件 `+152/-33` 行**，`OrderCreateConsumer` 仅改 **1 行**）
  - **本轮定点补验仅测提交（`src/test/` ONLY）**：**`cbc1c74af0e3b1f17e1f5e5a519597ff014ea6cd`**（分支 `exp/lean-capacity-1230`，隔离工作树 `D:/wyl/voucher-engine-wt-lean-1230` clean；实核 `git diff ccba330..cbc1c74 -- src/main/ pom.xml` 为空，仅改 1 个测试文件 `LeanShardingAndBoundaryTest.java`）
  - **主仓保护校验**：`D:/wyl/voucher-engine-p0-fix-20261213` 保持 `main = ff5aedd2d31f81d969f21cdd1ad0b8ea1dbdb3ce` 干净零改动，`README.md` 零改动

---

## 一、仪器口径与可比性校准声明（必读前提）

在阅读下表所有跨版本比例之前，必须明确以下两项**已实证的跨轮次仪器/采样差异**：

1. **发压器通道数差异（`1024` vs `2048` lanes）**：
   - 已逐一核实 `1229` 完整版 `c4aa42f` 的 6 份核心确认原始文件（`experiments/capacity-1229/results/v2_2_main_pipeline_fc/main_http_crit` `r34000` ×2、`v2_2_fc_confirm/tasks_on_norl_http_34k` ×1、`main_sust_crit` `r28000` ×2、`tasks_on_norl_sust_28k` ×1），其实际参数为 **`loadgen.total_lanes = 1024`（`groups = 16`）**。
   - 本轮 `1230`（B0 与 Lean 全系列 46 轮）使用 **`loadgen.total_lanes = 2048`（`groups = 16`）**。
2. **`docker stats` 同步 vs 异步轮询与 B0 中段采样偏差**：
   - `1230` B0（`run_bench_frozen.py`）在纯排空采样主循环内**同步**调用 `docker stats`（每次约 2s 阻塞），导致 B0 纯排空原始采样点中：R1 进度直接从 `8.7% (0.84s)` 跳至 **`33.1% (3.03s)`** 且末段从 `83.7% (8.10s)` 跳至 **`100.0% (10.32s)`**（实际 `c10=33.1%`, `c90=100.0%`）；R2 从 `9.9% (0.93s)` 跳至 **`33.0% (3.14s)`**（实际 `c10=33.0%`, `c90=91.2%`）；仅 R3 落在 `10.3% → 90.6%`。
   - 本轮 Lean（`run_bench_lean.py`）将 `docker stats` 移至独立后台异步线程，消除了采样主循环 2s 阻塞，不改任何业务代码或验收门禁。
3. **结论口径约束**：
   - 凡涉及本轮 `Lean-MQ-MyBatis` 与历史完整版 `c4aa42f` 的比值（如 **88.2% HTTP / 93.8% 持续 / 81.5% 纯排空**）以及与 B0 纯排空中段稳态 TPS 的倍率，**均仅作为跨轮次历史参考，不作为同仪器严格因果证明**；本轮内部 B0（总均排空 `N=300k` / HTTP / 持续）及 S1/S2/S3/S3a/S4/S4a/`Lean-MQ-MyBatis` 之间的对照则均在同一 `2048-lane` 与固定 32 vCPU 配额下实测。

---

## 二、最终收益 / 复杂度 / 维护成本综合对照表（供 Owner 最终选型）

本轮统一实验配置：固定 **32 vCPU** 容器配额、**2,048-lane** 已校准 Java 发压器（`OpenLoopLoadGen.java` `d58dffdd...`）、主链路口径（仅 `rate-limit=false`，不改生产 `application.yml` 默认 `rate-limit.enabled: true`；其余 `timeout-scan` / `reconcile` / `pending-recovery` / `refund-relay` / `cache-refresh` + MySQL 双 1/`REPEATABLE-READ` + Redis AOF `everysec/noeviction` + RabbitMQ 持久化队列/Confirm/mandatory/手动 ACK 全开）。

| 方案 | 改动规模与组成（相对 `565e3c0`） | 指标 A：HTTP 15s（括号为对 `c4aa42f` 历史参考比） | 指标 B：持续落库 30s（括号为对 `c4aa42f` 历史参考比） | 指标 C：纯 MQ 排空（总均 / 10–90% 稳态） | 实证观测边界与成本定位 | 推荐评级 |
| --- | --- | --- | --- | --- | --- | --- |
| **B0（已签收基线）** | `0 LOC`（`c4×b250`, `hikari=10`, `256M BP`, 单队列, Keep-Alive=100, 单线程 Redis） | **已测最高 3/3：`24k`**（`7.86ms`）<br>`30k` 坍塌至 `26.1k/760ms`（参考 `70.6%`） | **已测最高 3/3：`18k`**（**`17,918.7 TPS`**）<br>`19k` `0/2` 纯服务端首失败（参考 `65.0%`） | `300k × 3`：**`27,726.9 / 31,426.3`**<br>*(注：R1/R2 同步采样起点约 33%，R1 终点 100%；未跑 500k)* | 排空 MQ 锁死 `86–105%`；高档 `pend_pk=125k`、`locks=48–120`；单核 Redis 逼近 `89%` | 参考基线 |
| **S1: 纯配置 A** | `0 LOC`（Keep-Alive=-1 + Tomcat 400 + Pub 8×8 + Redis IO2；维持 `c4×b250/256M/1Q`） | `26k` FAIL(`117ms`); `30k` `lg_valid=True` `29,993/s` 但 `61.4ms` FAIL | `19k` PASS(`18,964`); `22k` FAIL(`18,874`) | *(未跑)* | 救回 `30k` 受理坍塌，但单队列仍卡 `db_win ~18–19k`、`pend_pk=195k`、`locks=307` | 排障对照 |
| **S2: 纯配置全量** | `0 LOC`（S1 + `c8×b500` + `hikari=16` + `1G BP/Redo`，仍单队列 + MyBatis） | `30k` FAIL(`81.3ms`, `lg=False`); `34k` FAIL(`121ms`, `lg=False`) | `22k` FAIL(`19,035`, `lg=True`); `26k` FAIL(`18,234`, `lg=False`) | `300k × 1`：**`48,970.8 / 51,824.2`**（`+76.6%` vs B0 总均） | 证伪“仅调大 BP/批大小可破持续落库”：单队列并发发收仍锁死 `~19k`，排空 MQ 锁死 `139%`，`locks=55–949` | 零代码上限 |
| **S4a: 单队列 + JDBC（消融）** | `+~48 LOC`（S2 + 直接 JDBC，无分片、无消费池，`2701ddc`） | *(消融)* | `22k` PASS（`21,891`, `16.1ms`, `locks=6`） | `300k × 1`：**`53,561.9 / 56,615.6`**（仅 `+9.4%` vs S2） | 不拆单队列时 MQ 仍锁死 `131%`，绕过 MyBatis 的排空收益被单队列瓶颈吞噬 | **不推荐**（低 ROI） |
| **S3a: 仅 4 分片（消融）** | `~90 LOC`（S2 + 4 持久化分片，**关消费池、保留 MyBatis**，`2701ddc`） | *(消融)* | `28k` 1/1 PASS（`27,862`, `25.9ms`, `locks=0`, App 峰 `1202%`/均 `921%`） | `300k × 1`：**`86,229.2 / 96,999.2`**（`3.11×` B0 总均） | **S3a 相对 S2 有清晰实证收益**：单改 4 分片即破持续落库与排空瓶颈、行锁归零 | 极简备选（可再省 ~40 行） |
| **★ 主推荐候选：`Lean-MQ-MyBatis` (`ccba330`)** | **6 文件 `+152/-33` LOC**（4 持久化分片 + `ConsumerConnectionPool` + 精简配置；**100% 保留标准 MyBatis `<foreach>`、原 Hutool JSON、原发布池**，`OrderCreateConsumer` 仅改 **1 行**） | **已测最高 3/3：`30,000 req/s`**（均 `29,966.7/s`, `33.34ms`, `locks=0`, 历史参考 **`88.2%`**）<br>**`32k` `2/3` 边缘**（全 `lg_valid=True`, R2 `59.29ms` 失败）<br>`34k` 0/1 **`lg_valid=False`**（`disp=50.49ms`，发压无效，非服务端首失败） | **已测最高 3/3：`26,000 req/s`**（窗口均 **`25,862.5 TPS`**, 中段 `25,999.0`, `31.98ms`, `catchup=0.627s`, 历史参考 **`93.8%`**）<br>**`28k` `2/3` 边缘**（3 轮 DB 均 `27,785 TPS`, 仅 R2 `http_p99=50.63ms` 超 0.63ms）<br>**`30k` `lg_valid=True` HTTP 受理 P99=`66.40ms` 失败（不等同 DB 极限：该轮 `db_win=29,831 TPS`, `catchup=0.717s`, `mq_peak=0`, `locks=0`）** | **`300k × 3`**：**`87,816.2 / 94,665.6`**（`3.17×` B0 总均）<br>**`500k × 3`**：**`89,380.6 / 94,829.6`**（历史参考 **`81.5% / 80.5%`**）<br>*(无首失败档，仅称已测最高)* | 标准 Spring AMQP + 标准 MyBatis + 标准 JSON，维护与学习成本低；MQ 释放至 `300–366%`，MySQL 零锁等待且 30k 持续无积压；新边界前移至 App 受理侧（28k–30k App 均 `920–950%`） | **★★★★★ 首选推荐**（最低心智负担换取高性价比容量） |
| **可选加码：S4 `Lean-MQ + JDBC`（筛选）** | `+48 LOC`（`Lean-MQ-MyBatis` + `insertIgnoreBatchFast` 绕过 MyBatis，`2701ddc`，零手写 JSON/发布池重构） | 筛选：`30k` 1/1 PASS(`49.1ms`), `34k` 1/1 PASS(`46.9ms`, `catch=0.28s`) *(未做 3/3 严格复测)* | 筛选：`24k` 1/1 PASS(`23.9k`), `28k` 1/1 PASS(`27,874`, `44.2ms`, `catch=0.47s`) *(未做 3/3 严格复测)* | 筛选 `300k × 2`：R1 **`148,187 / 163,114`**，R2 **`94,578 / 110,252`**（两轮波动大，**不可承诺 `110k+` 稳定排空**） | 4 分片后再加 JDBC 使排空 App CPU 从 `233–285%` 降至 `176–201%`；但绕过 ORM 增加 SQL 拼接、`DataSourceUtils` 事务绑定与双路径维护成本，且排空波动未收敛 | **★★★☆ 按需选配**（需接受绕过 ORM 维护成本并另做稳定复测） |
| **历史参考：完整版 `c4aa42f` (`main`, `1024 lanes`)** | 17 文件 `+952/-159` LOC（4 分片 + 消费池 + JDBC + 手写 JSON + `StripedPublisher` 重构 + TraceId/Lua + 3 项可靠性补丁） | `34k` 3/3（累计 6/6, `31.76ms`, **`1024 lanes`**）；`40k` 纯服务端首失败（`50.86ms`） | `28k` 3/3（`27,574.2 TPS`, 历史 5/6, **`1024 lanes`**）；`30k` 纯服务端首失败（`97.68%`） | `500k × 2`：**`109,651.0 / 117,759.1`**（4 核 MQ 满载，无首失败档） | 全栈极限优化但代码复杂度最高（手写 JSON、发布池重写、ORM 绕过） | 历史上限参考（非同仪器严格对照） |

---

## 三、演进证据链：`观测现象 → 定位瓶颈 → 优化方向`（严格区分事实 / 推断 / 待验证）

按 Owner 21:03 要求，以下将本轮从 `565e3c0` 基线出发的每一阶段诊断与取舍，拆解为可学习复盘的四步链路，并显式标注 **【已实证事实】**、**【合理推断】** 与 **【待验证项】**：

### 阶段 1：B0（`565e3c0`）→ S1（仅 HTTP/Keep-Alive/发布池/Redis IO 调参，`0 LOC`）
- **观测现象**【已实证事实】：
  - B0 在 `24k` HTTP 3/3 稳定（`7.86ms`），但 `30k` 时吞吐坍塌至 `26.1k/s`、`http_p99 = 760ms`；持续落库 `18k` 3/3 通过（`17,918.7 TPS`），`19k` 0/2 失败；纯排空 `300k` 仅 `27,726.9 TPS`；遥测显示单核 Redis 逼近 `89%`，MQ 锁死 `86–105%`，`pend_pk` 高达 `125k`，`Innodb_row_lock_waits = 48–120`。
- **定位瓶颈**：
  - 【已实证事实】B0 默认 Tomcat `max-keep-alive-requests=100`、Tomcat 线程 `200`、单线程 Redis IO、`StripedPublisher 4×8`；在 `30k` HTTP 下连接重建与受理侧拥塞触发延迟雪崩。
  - 【已实证事实】单改 S1 配置（`keep-alive=-1` + Tomcat `400` + Pub `8×8` + Redis `io-threads=2`）后，`30k` HTTP 实受理回升至 `29,993/s`（`lg_valid=True`, `p99=61.43ms`），但持续落库 `22k` 仍卡死在 `db_win = 18,874 TPS`、`pend_pk=195k`、`locks=307`。
- **优化方向**：前端受理参数只能解除 TCP/连接层拥塞，**并未触及后端落库吞吐上限**，下一跳必须排查后端消费/DB/MQ 通道。

### 阶段 2：S1 → S2（拉满消费并发/批次/Hikari/MySQL 1G BP & Redo，`0 LOC`）与 S4a（单队列 + 直接 JDBC 消融）
- **观测现象**【已实证事实】：
  - S2 将消费者扩至 `c8×b500`、`hikari=16`、MySQL `1G BP / 1G Redo`，纯排空从 `27.7k` 涨至 `48,970.8 TPS`（`+76.6%`），**但 30s 持续落库几乎原地踏步**（`22k` 仅 `19,035 TPS`、`26k` 跌至 `18,234 TPS`），且 `Innodb_row_lock_waits` 飙升至 `55–949`，排空期 MQ CPU 卡死在 `139.1%`（MySQL 仅 `104.5%`、App 仅 `155.2%`）。
  - S4a 在单队列下额外加入直接 JDBC 绕过 MyBatis：纯排空仅从 `48,970.8` 涨到 `53,561.9 TPS`（仅 **`+9.4%`**），MQ CPU 仍锁死 `131.1%`。
- **定位瓶颈**：
  - 【已实证事实】上述受控对照直接**证伪**“仅靠调大 Buffer Pool / 批量大小或单改 JDBC 就能突破持续落库”的假设。当 8 路并发消费与高 QPS 发布 Confirm 同时压在同一条持久化单队列 `order.create.queue` 时，单队列成为明确吞吐瓶颈（MQ CPU 无法扩展超过 ~1.4 核，且持续流下积压放大触发 Pending 重投与 MySQL 行锁飙升）。
- **优化方向**：**必须先拆分 RabbitMQ 持久化下单队列分片**，打破单队列串行上限，再评估是否需要改动消费连接或持久层。

### 阶段 3：S2 → S3a（仅 4 持久化分片）→ `Lean-MQ-MyBatis` (`ccba330`, 4 分片 + 消费独立连接池，保留标准 MyBatis)
- **观测现象**【已实证事实】：
  - **S3a（仅 4 持久化分片，关消费池、保留 MyBatis）vs S2**：`28k` 持续落库首测即过（`27,862 TPS`, `http_p99=25.87ms`, `locks=0`），`300k` 纯排空跃升至 **`86,229.2 / 96,999.2 TPS`**（`3.11×` B0 总均），MQ CPU 从 `139%` 解放至 `340.5–370.0%`（跨 4 核充分并行）。**S3a 相对 S2 的收益清晰且直接可归因于 4 分片。**
  - **`Lean-MQ-MyBatis` (`ccba330`) 20 轮严格验证**：HTTP `30k` 3/3、`32k` 2/3、`34k` `lg_valid=False`；持续 `26k` 3/3（`25,862.5 TPS`）、`28k` 2/3、`30k` (`lg_valid=True`) 仅因 HTTP `p99=66.40ms` 失败（同期 `db_win=29,830.61 TPS`、`catchup=0.717s`、`mq_peak=0`、`locks=0`）；纯排空 `300k` 均 `87.8k / 94.7k`、`500k` 均 `89.4k / 94.8k`。
  - **关于 `ConsumerConnectionPool`（S3 vs S3a）**：单轮对照观测到 `28k` 持续 App CPU 峰值为 `923.9%`（S3）vs `1201.8%`（S3a），但后续开启消费池的 `cand_http_32k_2x` R2 也出现 `1194.0%`、S3 `24k` 也出现 `1095.5%`。
- **定位瓶颈与事实/推断划分**：
  - 【已实证事实】4 分片彻底清除了 MQ 单队列与持续落库 MySQL 行锁瓶颈（`30k` 持续下 DB 仍可零锁零积压写 `29.8k TPS`）；新上限前移至 **App 容器 12 vCPU 饱和**（`28k–30k` 持续期 App 均值 `920–950%`，HTTP 受理与后台批消费争抢同容器 CPU，导致 `30k` HTTP P99 升至 `66.4ms`）。
  - 【合理推断（未 profile）】结合 S4（移除 MyBatis `<foreach>` 后排空 App CPU 由 `233–285%` 降至 `176–201%`）与代码路径差异，推断消费侧 MyBatis 批量 `<foreach>` 反射/OGNL 解析与 Hutool JSON 解析占用了可观的 App CPU，但**本轮未采集 JFR / Async-Profiler 火焰图，绝不将 OGNL/Hutool 具体占比当作已实证事实**。
  - 【待验证项】① `ConsumerConnectionPool` 在本基线（发布端已独立 `StripedPublisher`）下对 CPU 峰值或尾延迟是否具稳定因果收益，需多轮重复 A/B 验证（若追求极简，可直接省略该 ~40 行 Bean，回退至 S3a 形态）；② App 内部 CPU 热点精确占比需 JFR/火焰图确认。
- **路由拓扑与工程边界透明说明**【已实证事实】：
  - 首次下单发布（`VoucherOrderServiceImpl`）与 `SeckillPendingRecoveryTask` 重投均按 `Math.floorMod(orderId, 4)` 路由至 `order.create.queue[.1..3]`；
  - `order.retry.5s.queue` 与 `order.retry.30s.queue` 死信路由键固定为 **`order.create`（回流至 shard 0）**，而非按 `orderId % 4` 回原分片（已在本轮测试 1 中显式断言记录）；
  - 低 QPS（每毫秒 ≤ 1 单）时 `MonotonicSnowflake` `sequence` 归 0 使 `orderId % 4 == 0` 集中落 shard 0；高并发（>1k/s，单毫秒多单）自然均匀覆盖 4 分片（已在纯排空预装与本轮测试 3 并发突发中实证）。

### 阶段 4：S4（`Lean-MQ + JDBC` 筛选）与放弃自定义 JSON / 发布池重构的取舍
- **观测现象**【已实证事实】：
  - 4 分片 + 48 行直接 JDBC（S4，`2701ddc`，零手写 JSON、零发布池重构）在筛选中：`30k`/`34k` HTTP 1/1 PASS（`49.1ms`/`46.9ms`），`28k` 持续 1/1 PASS（`27,874 TPS`, `44.2ms`），`300k` 纯排空两轮分别为 **`148,187 / 163,114 TPS`**（R1）与 **`94,578 / 110,252 TPS`**（R2），排空 App CPU 降至 `176.4–200.6%`。
- **定位与取舍**：
  - 【已实证事实】`MQ 分片 × 直接 JDBC` 存在明确正向交互（单队列加 JDBC 仅 `+9.4%`，4 分片后加 JDBC 排空 App CPU 降 ~25% 且筛选 `34k` HTTP P99 降 ~10ms）；同时说明在不重写发布池、不手写 JSON 的前提下也能逼近高位容量。
  - 【待验证项】S4 两轮排空波动幅度极大（`148.2k` vs `94.6k`），且 HTTP/持续仅单轮筛选，**不能承诺 `110k+` 稳定排空或 `34k` 3/3 稳定档**；鉴于其引入了手写 SQL 拼接、`DataSourceUtils` 事务连接绑定及 ORM 双路径维护成本，综合性价比仍首推保留 100% 标准 MyBatis 的 **`Lean-MQ-MyBatis`**。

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
| Tag | Rate | `lg_valid` | `sust_pass` | 实受理 QPS | `disp_p99` | `http_p99` | 窗口 DB TPS | 中段稳态 TPS | `db_catchup` | `all_quiet` | App 均值 / `mq_peak` / `locks` | 对账 |
| --- | ---: | :---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| `cand_sust_26k_3x/r26000 (#1)` | **26,000** | True | **PASS (1/3)** | 25,999.43 | 0.14 ms | 30.89 ms | **25,879.33** | 25,978.35 | 0.456 s | 7.501 s | `852.5%` / `0` / `0` | PASS |
| `cand_sust_26k_3x/r26000 (#2)` | **26,000** | True | **PASS (2/3)** | 25,999.33 | 0.13 ms | 25.64 ms | **25,955.10** | 25,985.82 | 0.585 s | 4.474 s | `885.0%` / `0` / `0` | PASS |
| `cand_sust_26k_3x/r26000 (#3)` | **26,000** | True | **PASS (3/3)** | 25,999.43 | 0.26 ms | 39.40 ms | **25,752.98** | 26,032.86 | 0.841 s | 2.794 s | `865.2%` / `0` / `0` | PASS |
| `cand_sust_crit/r28000 (#1)` | 28,000 | True | PASS (1/3) | 27,993.70 | 0.23 ms | 49.70 ms | 27,818.33 | 27,985.25 | 0.810 s | 6.819 s | `950.5%` / `0` / `0` | PASS |
| `cand_sust_crit/r28000 (#2)` | 28,000 | **True** | **FAIL (1/2)** | 27,996.83 | 0.25 ms | **50.63 ms** | 27,798.78 | 27,954.82 | 0.887 s | 6.727 s | `927.6%` / `0` / `0` | PASS |
| `cand_sust_crit/r28000 (#3)` | 28,000 | True | PASS (2/3) | 27,995.57 | 0.13 ms | 28.23 ms | 27,738.10 | 28,012.76 | 0.842 s | 5.743 s | `919.5%` / `0` / `0` | PASS |
| `cand_sust_crit/r30000 (#1)` | **30,000** | **True** | **FAIL（HTTP P99 失败，非 DB 极限）** | 29,992.87 | **1.72 ms** | **66.40 ms** | **29,830.61** | 30,020.75 | 0.717 s | 7.013 s | `947.4%` / `0` / `0` | PASS |

### 3. 指标 C：纯 MQ 积压排空（0 HTTP，无首失败档，仅称已测最高）
| 积压量 `N` | 轮次 | 总耗时 | 总均排空 TPS | 10–90% 稳态 TPS | App / MQ / MySQL CPU 峰值 | 对账 |
| --- | --- | ---: | ---: | ---: | --- | --- |
| **`N = 300,000`** | R1 / R2 / R3 | `3.228s / 3.458s / 3.581s` | `92,925 / 86,748 / 83,775` (**均 `87,816.2`**) | `100,513 / 93,926 / 89,558` (**均 `94,665.6`**) | App `234–285%`, MQ `341–345%`, MySQL `193–210%` | 3/3 PASS |
| **`N = 500,000`** | R1 / R2 / R3 | `5.438s / 5.802s / 5.554s` | `91,942 / 86,173 / 90,027` (**均 `89,380.6`**) | `98,672 / 92,590 / 93,226` (**均 `94,829.6`**) | App `233–237%`, MQ `300–320%`, MySQL `166–225%` | 3/3 PASS |

---

## 五、定点补验：全链路故障守恒专项回归（`cbc1c74`，零业务代码变更，待 Dot 复核）

### 1. 原专项③问题复核与补测设计
- **如实确认独审发现**：复核原归档 `lean_candidate_mvn_test_full.log`（444–448 行），原 `ccba330` 的第 3 项测试向仅剩 32 库存的券投入 36 条消息（含 4 条人工拼装、未经 Redis 预扣的异 `orderId` 同用户消息），导致 `executeBucketFallbackBatchTx` 触发 `totalAvailable(32) < candidates(36)` → 全批 36 单回退至 `processSingleFallback` 且实际触发 4 次 Redis `INCR`，而原测试仅断言了 DB 未断言 Redis 库存/用户集/Pending/队列，确实不足以证明全链路守恒。
- **补测红线**：仅修改测试类 `src/test/java/com/engine/voucher/LeanShardingAndBoundaryTest.java` 并固定提交为 **`cbc1c74af0e3b1f17e1f5e5a519597ff014ea6cd`**；实核 `git diff ccba330..cbc1c74 -- src/main/ pom.xml` 为空，未修改任何业务代码、未引入历史 3 项补丁。
- **全链路守恒统一断言（`assertFullEndToEndConservation`）**：每项端到端测试均严格断言 ① DB 赢家 `(orderId -> userId)` 精确映射相等；② `status != 0` 行数为 `0`；③ `SUM(tb_voucher_stock_bucket.stock) == expectedRemaining` 且 `MIN(stock) >= 0`；④ `Redis seckill:stock:{v} == DB 剩余库存`；⑤ `Redis seckill:order:{v} == DB 赢家用户集合`；⑥ `Redis pending == 0`；⑦ `RabbitQueueInspector` 全部 9 条追踪队列 `ready == 0 && unacked == 0` 且 `voucherMetrics.getInFlightOrderBatches() == 0`。

### 2. 分离式 6 项专项测试实测结果（`lean_sharding_boundary_6_targeted.log`：6/6 PASS，连续 3/3 轮 0 失败）
| 序号 | 测试方法与覆盖路径 | 实际日志/运行时证据（原始日志 `lean_sharding_boundary_6_targeted.log`） | 关键路径与全链路守恒断言结果 |
| :---: | --- | --- | --- |
| **1** | `deterministicShardRoutingAndRetryBackToShardZeroContract`（分片路由 + 5s/30s 重试回流契约） | 校验 `orderId % 4` 分片名/路由键 + 直接检查 Spring Bean `orderRetry5sQueue` / `orderRetry30sQueue` 的 `x-dead-letter-routing-key` | **PASS**：明确验证 5s/30s 重试队列死信回流至 **shard 0 (`order.create`)** |
| **2** | `nonZeroShardBacklogBlocksRecoveryAndReconcileUntilConsumed`（非 0 分片在途积压拦截与收敛） | `[PENDING_RECOVERY_DEFER_COMPENSATION] ... orderId=800000123000000002 (mod 4 == 2), orderReady=1, orderUnacked=0, mgmtVerified=true` → 恢复消费后 `[PENDING_RECOVERY_CLEARED] count=1` | **PASS**：非 0 分片 `order.create.queue.2` 积压拦截恢复补偿与静默对账，恢复后全链路守恒 |
| **3** | `realSameOrderIdRedeliveryAcrossShardsIsIdempotentWithoutSpuriousCompensation`（真实原 `orderId` 跨全部 4 分片批内 + 提交后重投） | 并发真实 `seckillByRedis` 覆盖全部 4 分片（日志实见 `...4752%4=0`, `...0449%4=1`, `...0450%4=2`, `...4755%4=3`）；批内跳过 4 次（`批内检测到重复消息`）+ 提交后跳过 4 次（`检测到重复消费消息，直接幂等跳过`） | **PASS**：`批量落库回退至逐单处理 == 0`、`用户重复下单...补偿Redis库存 == 0`、零误补、全链路守恒 |
| **4** | `legitimateCrossOrderIdConflictAfterRedisMarkerLossCompensatesOnceAndConservesAllState`（合法跨 `orderId` 冲突前置） | 显式合法故障前置：DB 已有赢家 → 移除 Redis 用户标记（库存保持与 DB 一致为 127）→ 走真实 `seckillByRedis` 预扣（127→126，生成新 `orderId=2138275002028527616`）→ 日志精确补偿 1 次（126→127） | **PASS**：`批量落库回退至逐单处理 == 0`（走 `executeConflictAwareBatchTx`）、精确补偿 1 次、DB 保留原赢家 `orderId`、全链路守恒 |
| **5** | `realBatchBucketExhaustionFallbackCommitsInBatchWithoutSingleFallback`（纯批量换桶路径 `executeBucketFallbackBatchTx`） | 32 笔合法真实受理耗尽 16 桶（每桶 2 件）+ 第 33 笔返回 `"手慢了，优惠券已抢光"`；SQL 分组核验 `COUNT(DISTINCT stock_bucket_id) == 16` 且每桶精确 2 单 | **PASS**：`批量落库回退至逐单处理 == 0`、Redis 补偿 `== 0`、16 桶批量换桶成功且全链路守恒 |
| **6** | `realSingleOrderFallbackPathUnderLegitimatePartialStockConflictConservesAllState`（显式逐单回退路径 `processSingleFallback`） | 10 赢家（剩 6 件）→ 6 笔合法预扣冲突单完成首轮单次补偿 → 暂停消费后新受理 5 笔 shard 0 合法单（留 1 件未售）+ 重放该 6 笔已补偿 shard 0 冲突单 → 日志实见 `批量落库回退至逐单处理，voucherId=9130005, size=11, reason=null` + 6 次 `用户重复下单，该订单已补偿过Redis库存，幂等跳过` | **PASS**：确定性触发 `processSingleFallback`、7 天幂等键零二次误补（总补偿次数不变）、全链路守恒 |

### 3. 全量回归与实测暴露的历史边界 / 宿主机现象（全部如实披露，零隐瞒、未改业务代码）
1. **实证发现的 `565e3c0` 原生 `processSingleFallback` 售罄边界（业务代码未改动，交 Owner 裁决）**：
   - 在构造测试 6 时实证确认：`565e3c0` 原生 `OrderCreateConsumer.processSingleFallback` 先调用 `stockBucketService.execute(...)` 扣减 DB 库存，再检查 `uk_user_voucher` 唯一键冲突。若某笔跨 `orderId` 重复用户消息在 **DB 库存已归 `0`（售罄）后**才进入 `processSingleFallback`，会先抛出 `StockExhaustedException` 并进入 `5s → 30s → DLQ` 重试链，而非直接触发重复单补偿（库存未售罄、即 `dbStock >= 1` 时可正常进入重复单分类与补偿）。按红线未擅自修改 `src/main/`，透明记录供 Owner 决策。
2. **既有 17 类未改动测试的复核结果与根因记录（全部原始日志均保留于独立补验归档）**：
   - 在 `cbc1c74` 上，新补 `LeanShardingAndBoundaryTest` **6/6 在全部 3 次运行中（单独 1 次 + 全量 2 次）均 100% 稳定通过**；
   - 两次全量 18 类 `mvn -o test -DreuseForks=false` 运行中：
     - 第 1 次全量（`lean_addendum_mvn_test_76_attempt1_mgmt_race.log`）：**75/76 通过**（17/18 类全过，含 `BatchOrderAndTimeoutTest` 2/2 PASS 与 `LeanShardingAndBoundaryTest` 6/6 PASS）；仅未改动的原 `565e3c0` 用例 `SeckillRecoveryAndReconciliationTest:482` 失败（`skipReason=mq_backlog_non_empty:ready=0,unacked=1`）；
     - 第 2 次全量（`lean_addendum_mvn_test_76_attempt2_clock_jump.log`）：**74/76 通过**（`LeanShardingAndBoundaryTest` 6/6 PASS），未改动的 `BatchOrderAndTimeoutTest:207` 与 `SeckillRecoveryAndReconciliationTest:482` 失败；且日志中直接出现 **`Started SeckillRecoveryAndReconciliationTest in -4.652 seconds`** 负启动耗时！
     - 定向复核这两类未改动测试（`lean_addendum_preexisting_2classes_recheck.log`）：**`SeckillRecoveryAndReconciliationTest` 10/10 PASS**；`BatchOrderAndTimeoutTest` 日志直接记录 `22:17:42.319 → 22:17:29.505`（-12.8s 时钟倒跳）。
   - **已查明的两项客观根因**（留档 `wsl2_clock_jump_diag.txt`，未改动宿主机服务或业务代码）：
     1. **宿主机 WSL2 内核时钟跳变**：`dmesg` 实证 WSL2（运行 7 天、与 Windows 墙钟偏差约 `+16.5s`）每 30–60s 发生一次 `systemd-journald: Time jumped backwards, rotating.`，导致未改动旧测试 `SeckillRecoveryAndReconciliationTest.waitAllSixQueuesClean(10)`（使用墙钟 `System.currentTimeMillis()` 而非 `System.nanoTime()`）遇正向 +16.5s 跳变时 0ms 提前退出（未及 RabbitMQ Management 5s 统计刷新）；
     2. **已披露的历史 B0 缺口 #3（`11aa749` 未回移）**：`565e3c0` 中 `OrderTimeoutScanTask` 写入 `next_retry_time = LocalDateTime.now()`（含纳秒，MySQL `DATETIME(0)` 对 `.500–.999s` 向上进位 +1s），叠加上述 WSL2 时钟回跳，导致未改动的 `BatchOrderAndTimeoutTest:207` 偶发 `relayed=0`。
3. **继续完整保留的 3 项历史 B0 可靠性缺口声明（严守红线，绝未悄加修补）**：
   - ① `seckill_rollback.lua` 无 7 天原子 `orderId` 退库守卫且 `SeckillPendingRecoveryTask` 无 `HSCAN` 批内去重（`409c846` 修复）；
   - ② `RabbitQueueInspector` 对 AMQP `getQueueInfo==null` 与 Management HTTP 200 缺追踪队列/缺计数字段仍默认记 `0`、非 fail-closed（`c4aa42f` 修复）；
   - ③ `OrderTimeoutScanTask` / `LocalMessageService` 的 `next_retry_time` 未做秒级截断（`11aa749` 修复）。
   - **供 Owner 选型封板时一并裁决**：若选定 `Lean-MQ-MyBatis` 作为最终精简主线/学习封板，建议明确决定是否**仅叠加上述 3 项纯可靠性补丁（及上述 `processSingleFallback` 售罄冲突顺序评估）**，保留 100% 标准 MyBatis 与低复杂度，待 Owner 授权后再正式集成。

---

## 六、不可变原始归档与独立补验归档索引

### 1. 原始容量归档（`D:/wyl/_archive/voucher-lean-capacity-1230-raw-evidence/`，100% 不可变，全部 5 文件 SHA-256 复核未变）
| 文件名 | 大小 (Bytes) | SHA-256（复核一致） | 说明 |
| --- | ---: | --- | --- |
| `ve1230-lean-1230-runs.tar.gz` | 698,954,954 | `fc2e437239b5dd9ca6f3d7b5d5bb41d0a92b8d6d3de4fdf13ac366fbf546d3ed` | 46 轮全量原始证据（792 文件，已获独审签收，仅存本地） |
| `ve1230-lean-1230-runs.SHA256SUMS` | 113,396 | `52aa3c4a45c35e1a711b457c774d3c1c7d8869f4a411f3b09e3e3d2cb5dde082` | 792/792 SHA 校验清单 |
| `LEAN-CAPACITY-ROLLUP-1230.json` | 102,580 | `eae026164b526501943e8b9965b6d6820c7158904741e9e29914dde88e968411` | 46 轮结构化汇总（PR #7 原文件未改） |
| `lean_candidate_mvn_test_full.log` | 442,384 | `6c72c366e82d666dc920328b8986748698d2f04441f70101e2264cf6e3af5df8` | 原 `ccba330` 73/73 Maven 原始日志（保持不可变） |
| `run_bench_lean_fail_closed_parser.log` | 1,712 | `72522919a53835a0a774e4885836a73d70ab3298ebad809b2d0f7304649a0b57` | 采集器 10/10 fail-closed 单测日志（PR #7 原文件未改） |

### 2. 本轮独立补验归档（`D:/wyl/_archive/voucher-lean-capacity-1230-addendum-evidence/`，`ADDENDUM-SHA256SUMS.txt` 6/6 OK）
| 文件名 | 大小 (Bytes) | SHA-256 | 说明（PR #7 同步状态） |
| --- | ---: | --- | --- |
| `diff_ccba330_to_cbc1c74_test_only.patch` | 35,285 | `c8781b15dd9c722d3b5aaaa3cd95cfbb6917c6fbab48c2c6d449bd3e31b61b53` | 仅测补丁 `ccba330..cbc1c74`（`src/main/` & `pom.xml` 零改，**随本提交上传 PR #7**） |
| `lean_sharding_boundary_6_targeted.log` | 18,803 | `629f1b65fe4d5dbd0a7e4bf2c84a5c60b4e7d53e59298743b1d96978b67e2943` | 6 项分离式全链路故障守恒测试 6/6 PASS 原始日志（**随本提交上传 PR #7**） |
| `lean_addendum_mvn_test_76_attempt1_mgmt_race.log` | 460,226 | `eddc4c87887057fbc5fb8896123fb7180fab21e77f0f12c2ae5e29815cd53c16` | 全量 18 类首轮日志（75/76，`LeanSharding` 6/6 + `BatchOrder` 2/2 PASS，本地留档） |
| `lean_addendum_mvn_test_76_attempt2_clock_jump.log` | 452,958 | `29c4201aef7cb2f25687ee5a8b7634cf1a40e401b9d32191da89477c48dab075` | 全量 18 类次轮日志（74/76，`LeanSharding` 6/6 PASS，含 `-4.652s` 负启动耗时，本地留档） |
| `lean_addendum_preexisting_2classes_recheck.log` | 24,089 | `a13c12942c502c96fc19e732a1345792c327f1bf23ee67963eaf0ea1a7d55a6b` | 原既有 2 类定向复核（`SeckillRecovery` 10/10 PASS，`BatchOrder` 记录时钟回跳，**随本提交上传 PR #7**） |
| `wsl2_clock_jump_diag.txt` | 1,543 | `be5903d87e43289c2c12b8fe2bd810b1b58f6e0dc0559c7b13abdb27ca7c7bed` | WSL2 `dmesg` 每分钟时钟回跳诊断只读取证（**随本提交上传 PR #7**） |
| `ADDENDUM-SHA256SUMS.txt` | 645 | *(随本提交上传 PR #7)* | 上述 6 份补验产物 `sha256sum -c` 全通过校验清单 |

- **宿主机与工作树现状**：
  - 主仓 `D:/wyl/voucher-engine-p0-fix-20261213`：`main = ff5aedd2d31f81d969f21cdd1ad0b8ea1dbdb3ce`（`git status` clean，零改动）；
  - 隔离工作树 `D:/wyl/voucher-engine-wt-lean-1230`：分支 `exp/lean-capacity-1230` @ `cbc1c74af0e3b1f17e1f5e5a519597ff014ea6cd`（`git status` clean，业务源码零漂移，JAR 仍为 `d0d5401af...`），**暂保留等待 Dot 补验签收后再行安全清理**；
  - Docker 仅保留健康运行中的 `comfy-wan22-i2v-comfyui-1`，临时测试容器零残留；Windows 可用内存 ~8.4 GB。
- **待核验 / 待决项**：
  1. **待 Dot 原生小代理独立复核本轮补验**：`cbc1c74` 仅测补丁与 `src/main/` 零漂移、6 项全链路守恒日志与独立补验归档 `ADDENDUM-SHA256SUMS.txt`、原始归档不可变性及校准后报告口径；
  2. **待补验签收后再行清理** `D:/wyl/voucher-engine-wt-lean-1230` 临时工作树（保留固定提交与归档可复现）；
  3. **待 Owner 最终拍板选型**（主推 `Lean-MQ-MyBatis` vs 可选 `S3a` 省消费池 / `S4` 加 JDBC，以及是否叠加历史 3 项可靠性补丁），获批前绝不触碰 `main`、`README.md` 或合并 PR #7。
