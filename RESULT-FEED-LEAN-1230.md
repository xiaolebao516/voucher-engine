# VOUCHER-LEAN-CAPACITY-1230 — 精简高性价比容量优化实验报告流（DO NOT MERGE）

- **Task ID**: `VOUCHER-LEAN-CAPACITY-1230`
- **Leader**: EE317 Antigravity Desktop Gemini Neon (XHigh)（`dalebao516` Google AI Pro 既有额度，当前 5h 约 73%，无额外模型/账号/付费/回退）
- **Protocol & Receipt**: 已读协议 `v1.3.0` 及资源卡；本轮由我在上述范围与资源内执行，B0 收尾已推送 PR #6（`1819e3d73525e6f47bae450f1b5312d9cad40b0c`），第二阶段统一通过本 PR #7 及原会话回传（提交不等于 Dot 确认，自测不等于独立验收，不强推、不合并）。
- **锁定基线 SHA**: **`565e3c0c7b087f0e36ae6740d1854ec061c37390`**（仅含 Pending NACK/RETURN + 同步发送异常修复 + `active_user_id` 墓碑修复；**绝不悄加** `409c846`/`11aa749`/`c4aa42f` 的其他历史可靠性修补，若后续候选确有必修复缺口须先报 Owner 裁决）。
- **主仓保护**: `D:/wyl/voucher-engine-p0-fix-20261213` 保持 `main = ff5aedd2d31f81d969f21cdd1ad0b8ea1dbdb3ce` 干净不动；不改 `main`、`README.md` 与学习基线，待 Owner 选定方案后再决定是否封板。
- **当前实际状态**: **已完成 B0 安全清理、历史遥测/差异溯源与受控筛选方案设计，宿主机安全预检通过（Windows `Available = 8,691 MB`，WSL `21 GiB` 可用，ComfyUI 8188 队列空，Studio 空闲）；正在建立隔离工作树 `D:/wyl/voucher-engine-wt-lean-1230` 准备启动筛选实验（尚无新实验成绩，不将接单/方案当已测结果）。**

---

## 一、历史真实遥测与 `565e3c0 -> c4aa42f` 差异溯源（为何上次做这些优化）

通过直接解析 B0（`ve1230-frozen-565e3c0-runs.tar.gz`）与 1229 原始遥测（`v1_explore` `409c846`、`v2_explore` `d409a62`、`v2_2_main_pipeline_fc` `c4aa42f`），逐层还原真实瓶颈证据（非猜测）：

| 实证阶段 / 版本 | 关键配置差异 | 实测容器 CPU 峰值（配额：App 1200% / MySQL 600% / MQ 400% / Redis 200%） | 实测吞吐与硬瓶颈定位 |
| --- | --- | --- | --- |
| **B0 (`565e3c0`)** | 单队列 `c4×b250`、`hikari=10`、`256M` BP、Tomcat 默认 Keep-Alive=100、Redis 单线程 | 纯排空(`300k`): App `88–98%`, **MQ `86–105%`**, MySQL `52–60%`<br>HTTP `24k→30k`: App `739→839%`, MQ `263→174%`, MySQL `70→108%`, **Redis `75.5→85.5%`**（逼近单核 100%）<br>Sust `18k→24k`: App `580→787%`, MQ `227→277%`, **Redis `57→88.9%`** | ① 纯排空时 **单个经典队列 Erlang Actor 锁死约 1 核**（MQ 仅 105%），MySQL 仅 52% 远未打满；<br>② 26k–30k HTTP 与 24k Sust 时 `pending_peak` 飙升至 `99k–125k` 且 `Innodb_row_lock_waits` 从 `0` 突增至 `48–120`；<br>③ Redis 单线程逼近 89%，无 `--io-threads 2` 无法支撑 30k+。 |
| **V1 (`409c846`, 1229 探索)** | **仍为单队列**，但已全加 JDBC 批写 + 手写 JSON + `StripedPublisher` 重构 + `c16×b500/b1000` + `hikari=24` + `1G BP/Redo` + Redis `--io-threads 2` | 纯排空(`500k`): App `99–132%`, **MQ 卡死 `161–176%`**, MySQL `92–104%`<br>HTTP `36k`: App `887%`, **MQ `194%`**, Redis `178%` | **关键反证**：即便引入了整套 `409c846`（含 JDBC/手写 JSON/发布池重构 + 1G BP + c16×b1000），**单队列仍把纯排空压死在 `45k–59k total`，HTTP 期 `db_win` 仍卡死在 `18.8k–19.4k TPS`**（`pending_peak=212k`）！ |
| **V2 / V2.2 (`d409a62` / `c4aa42f`)** | 新增 **4 持久化队列分片 + `ConsumerConnectionPool`**（+ 单次 `SADD`） | 纯排空(`500k`, `c8×b500`): App `151–173%`, **MQ 跃升至 `335–382%`**, MySQL `174–192%`<br>HTTP `34k`: App `963%`, **MQ `349%`**, Redis `173%`<br>Sust `28k`: App `881%`, **MQ `349%`**, Redis `150%` | 加上 4 分片 + 消费独立连接池后，MQ 从 `176% → 382%`，HTTP 期 `db_win` 从 `18.8k → 35.1k`（`pending_peak` 从 `212k → 3.9k` 降 54 倍），纯排空从 `57k → 109.7k`（翻倍），证实 **MQ 单队列瓶颈是最大杠杆**。 |

---

## 二、第二阶段控制变量筛选方案（低成本、重交互、暂不碰自定义 JSON / 发布池重构）

严格遵守 Owner 导向：**聚焦改动少、收益高、易学习维护的杠杆；绝不未经实证和批准引入自定义 JSON 解析或复杂发布池重构；不每个方案跑 30 轮，仅对最终候选做严格 3/3 寻顶与可靠性回归。**

- **统一硬件/口径**：与 B0 / 1229 完全一致的 32 vCPU 容器配额、同一 2,048-lane 已校准 Java 发压器（`OpenLoopLoadGen.java` `d58dffdd...`）、仅关限流 `rate-limit=false` + 全部其余可靠性任务与 MySQL 双 1 / Redis AOF / MQ 持久化确认手动 ACK 全开 + 严格 fail-closed 逐单对账。
- **积压量可比**：筛选期纯排空统一采用 **`N=300,000`** 与 B0 直接同积压对比（绝不重跑 B0）；最终候选严格验证时同时跑 **`N=300,000`**（对 B0）与 **`N=500,000`**（对 `c4aa42f`）。

| 方案 ID | 代码改动（相对 `565e3c0`） | 控制变量与交互验证目标 | 低成本筛选探针（单轮 fail-closed，含 CPU/MySQL/samples 时序） |
| --- | --- | --- | --- |
| **B0（已有）** | `0 LOC`（冻结默认） | 基准参考：`24k` HTTP / `17.92k` Sust / `27.73k` (`31.43k` 中段) Drain `300k` | 复用已签收 B0，**不重跑** |
| **S1: 纯配置 A（HTTP/Keep-Alive/Redis）** | **`0 LOC`**（原版 `565e3c0` JAR） | 仅改 Tomcat `max-keep-alive-requests=-1` / `threads 400/64/1000` + `pub 8×8/8cb` + Redis `--io-threads 2`（保持 `c4×b250`、`hikari=10`、`256M BP`、单队列）— 直接检验 Keep-Alive + Redis IO 线程假设 | HTTP `26k, 30k, 34k` + Sust `19k` |
| **S2: 纯配置全量（0 LOC 上限）** | **`0 LOC`**（原版 `565e3c0` JAR） | S1 + `c8×b500×pf150×rt15` + `hikari=16` + MySQL `1G BP / 1G Redo`（保持双 1、单队列、MyBatis）— 实测**零代码改动**三指标极限 | HTTP `30k, 34k` + Sust `22k, 26k` + Drain `300k` (×1) |
| **S3: `L-MQ`（4 分片 + 消费独立连接池，保留 MyBatis）** | **~145 LOC**（仅 `RabbitMqConfig` + 路由/消费/Inspector 列表；**保留 MyBatis `<foreach>`、保留原 JSON、保留原发布池、不悄加其他可靠性修复**） | S2 + 4 持久化分片 + `ConsumerConnectionPool` — 核心问题：**不绕过 MyBatis，单靠 MQ 分片+池+配置能否达到高性价比甜点？** | HTTP `30k, 34k` + Sust `24k, 28k` + Drain `300k` (×2) |
| **S3a: 消融（4 分片、关消费独立连接池）** | 同 `L-MQ` 开关 `consumer-pool-enabled=false` | 检验 **MQ 分片 × 消费独立连接池** 交互：确认独立连接池本身是否带来实质收益 | Sust `28k` + Drain `300k` (×1) |
| **S4: `L-MQ + JDBC`（加直接多行 JDBC `INSERT IGNORE`）** | S3 + **~45 LOC**（`OrderCreateConsumer.insertIgnoreBatchFast`，事务内 `DataSourceUtils` + 冲突回退 MyBatis） | 直接 A/B 量化**绕过 MyBatis 的真实净收益**，为 Owner 权衡学习/维护成本提供硬数据 | HTTP `30k, 34k` + Sust `26k, 28k` + Drain `300k` (×2) |
| **S4a: 消融（单队列 + 直接 JDBC，不开分片）** | 同构建 `shards=1, consumer-pool=false, jdbc=true` | 检验 **MQ 分片 × 直接 JDBC** 交互：验证单队列下 JDBC 收益是否受制于 Erlang Actor | Sust `24k` + Drain `300k` (×1) |

- 筛选结束后根据真实三指标、CPU/MySQL 瓶颈时序与维护成本选出最具性价比候选（如筛选发现 S3/S4 后仅因 `seckill.lua` 单次 `SADD` 等极微小改动（~4 LOC）卡 Redis，则再做 1 组定点验证并如实对照；绝不擅自引入自定义 JSON 或复杂发布池重构）。
- **仅对最终候选**执行：3/3 稳定档 + 有效发压首失败档 + `N=300k` & `N=500k` 纯排空 + `mvn test` 全量 + **分片与事务边界专项回归**，本地全量归档并回传 PR #7 供 Dot 独立复核与 Owner 最终选型。
