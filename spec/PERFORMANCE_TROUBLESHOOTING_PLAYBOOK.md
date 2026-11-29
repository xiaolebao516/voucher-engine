# Voucher Engine 性能排障实战手册（面试复盘与逐步训练）

## 0. 使用规则与证据边界

- 冻结证据基线：161f86d341d630714f645ebd8b6623b746cc4dcc，分支 ai/voucher-stock-buckets。初始定版 main 为 52bcaeb8db82154f8aceacd3e7f202e9816e229b。本文是学习手册，不替代业务设计文档、源码或原始数据。
- 目标不是背报告，而是掌握：现象 → 指标 → 假设 → 采集命令 → 读数据 → 最小修改 → 对照实验 → 正确性与边界。按章节顺序，每次只学一个点。教学者先提问、让学习者自己操作或解释，再展示历史证据；不能直接跳到答案。未掌握的命令、指标或八股当场补学。每个故事结束后，学习者脱稿复述并接受追问。训练进度另以用户指定的 SSOT 为准。
- 证据标签：「历史」= 当前仓库代码、提交、实验数据或报告确实记录过；「复盘」= 根据证据重建合理的排查思路，不保证当初严格按这个顺序执行；「练习」= 建议实际执行的命令/观察方法，不冒充历史上已经执行。AI 负责大量实现、采集及初步分析；人的价值在任务拆解、约束实验、判断矛盾、提出假设和独立复核。只有确实亲自做过的事情才说“我做了”，否则说“我让 Agent 做了/和 AI 一起复盘了”。
- 禁止把旧错误 P99、不同口径的 TPS 拼成总提升；禁止把 HTTP 受理当落库；禁止声称任何故障下绝不丢单；禁止宣称极端过载成功长尾已定位。报告中的 JFR 原始录制未确认入库，锁栈具体数字属于 Agent 记录；当前 HEAD 无 CI 记录，32 个业务测试通过是此前本地 Agent 报告，不是本次审查运行的结果。
- 安全：所有破坏性脚本只允许在独立、可丢弃的本地测试库/队列使用。脚本会清表、改库存、清 Redis key、purge 队列、重启 Java；绝不要指向生产或共享库。先确认环境、备份、停外部流量。只读练习无需执行清理。文中不记录密码；命令提示输入本地配置密码。

### 0.1 环境与工具入口（练习）

仓库真实脚本面向 Windows 宿主机 + Docker 容器：Java 17 应用 8081，ve-mysql（库 voucher_engine，宿主端口 3307）、ve-redis（6379）、ve-mq（AMQP 5672、管理台 15672）。以本机实际配置为准。PowerShell 终端从仓库根目录操作：

    docker compose ps
    docker stats --no-stream
    java -version
    node --version
    python --version
    jcmd -l
    curl.exe -s http://127.0.0.1:8081/api/voucher/1

进入 MySQL（交互输入本地密码），后续 SQL 示例在 mysql> 中执行：

    docker exec -it ve-mysql mysql -uroot -p -D voucher_engine

进入 Redis：

    docker exec -it ve-redis redis-cli

RabbitMQ 管理台：http://127.0.0.1:15672/ ，登录本地配置账号，Queues and Streams → order.create.queue；看 Ready、Unacked、Total、Publish/Deliver/Ack rates。命令行：

    docker exec ve-mq rabbitmqctl list_queues name messages_ready messages_unacknowledged messages consumers
    docker exec ve-mq rabbitmqctl list_consumers

Java PID：使用 jcmd -l 找 voucher-engine JAR，不要随便杀其他 Java 进程。下文 PID 用真实数字替换。需要两三个终端分别跑压测、看 MySQL、看 MQ。先手工理解指标，再阅读脚本自动采集方式；不要在正式 A/B 里高频抓栈或不停执行重查询。

## 1. 从 MQ 积压发现真实吞吐瓶颈

### 1.1 初始架构、现象与证据（历史）

HTTP /api/voucher/1/seckill?userId=... → Redis 用户/全局限流 Lua → 库存预扣与一人一单 Lua → RabbitTemplate.convertAndSend → HTTP 返回“抢券成功，订单号” → order.create.queue → OrderCreateConsumer → MySQL 事务 → ACK。初始限流全局容量 1000、补充 400/s，消费者默认 1。HTTP 成功只表示已走受理路径，不等于数据库已经提交或 broker confirm 已返回。初期 8 秒闭环梯度压测（500/1000/3000/5000 并发，开关限流对照，12,000 库存）发现入口远快于落库。

真实证据：bench/results/off-unique_steady_20261127T221259.json 中 3000 并发一轮，实测 HTTP 窗口 9.36s，成功 10,072，受理 1075.7/s；记录排空 111.85s，全程落库 83.09 单/s，DB 与 Redis 余 1928，队列峰值字段 ready=4694、unacked=250（旧采样口径可能把 total 标成 ready，不当作准确 ready）。500 并发轮全程 40.17/s，旧峰值字段 5066；不同档波动大，不能称单线程精确上限。on-unique_steady_20261127T220124.json 多轮 ready=0 不能证明无积压（采样滞后，仍有数十秒排空）。早期 P99 不采用，后续专项纠正。

历史脚本：bench/steady_matrix.py 的 run_round，bench/gradient_bench.py 的 mysql/mq_stats/reset_state，bench/measure_consumer.py 的 orders/queue_state，bench/mq_sampler.py。早期 Python 客户端与短固定请求窗口曾失真，后来使用 Node 持续窗口；证据仍有客户端瓶颈与采样缺陷，第一轮只用于发现量级问题。

### 1.2 我究竟怎么看到每秒落库多少？

练习：在隔离环境有订单流量时，从 MySQL 连续读取两个时间点的已提交订单数：

    SELECT NOW(6) AS sampled_at, COUNT(*) AS orders
    FROM tb_voucher_order WHERE voucher_id=1;
    -- 间隔约 2~5 秒再次执行同样的 SQL，使用实际时间差。

如果 t1=12:00:00.000，N1=1000；t2=12:00:05.000，N2=1400，则落库速率 (1400-1000)/5=80 单/s（教学示例，不是历史日志）。使用 autocommit 或每次新查询，不要用长 RR 事务固定快照。COUNT(*) 在大表会有成本，真实生产应使用业务计数器、监控或低频采样，而非高频全表扫描。历史脚本的订单表是清空后的专用测试表，因此直接 COUNT(*)。

历史自动采集：measure_consumer.py 每约 2s 记录 (time, order count, queue depth, ack rate)，consumer_matrix.py 的 run_once 在注入前、注入结束、排空后查 COUNT(*)。读原始字段 orders_persisted、inject_sec、drain_sec、order_throughput_qps、drained_orders、drain_only_tps。注意旧 measure_consumer.py 把稳定尾段也算进去；其结果是估计值，练习时取持续有积压的区间斜率。

三个指标必须区分：
- HTTP 总 QPS = 所有响应/HTTP 时间（包括 429 等拒绝）。
- 成功受理 QPS = 业务成功响应/HTTP 时间（不能只数 HTTP 200）。
- 全程订单 TPS = 已提交订单增量/(注入 + 排空耗时)；纯排空 TPS = 注入结束后的新增订单/排空时间。旧 drain_tps 误用全部订单作分子，不能称纯排空；新脚本新增 drain_only_tps。数据库事务数也不等于订单数（例如 markSent 自带事务）。

### 1.3 我究竟在哪里看到 MQ 积压？

用上面的 RabbitMQ CLI 每隔数秒观察同一条队列，或管理台看图。Ready=尚未投递；Unacked=已送到消费者但尚未确认（可能只是预取，并不意味着正在执行 SQL）；Total=两者之和。持续增长的 Ready 或 Total、发布速率长期超过 ACK/落库速率、停流后仍需要很长时间排空，三者共同支持积压结论。ACK 速率只能交叉验证，重投/失败/幂等 ACK 不一定形成订单。延迟关单队列不是下单积压，不能混算。

管理 API 可用本地账号读取（curl.exe 的 -u 仅传账号时会提示密码）：

    curl.exe -u guest http://127.0.0.1:15672/api/queues/%2F/order.create.queue

重点字段 messages_ready、messages_unacknowledged、messages、message_stats.publish_details.rate、message_stats.ack_details.rate。管理插件可能数秒才刷新，短测读到 0 不可信。CLI 可作交叉检查。旧 mq_sampler.py 查询的是 messages（总数），却命名 ready；measure_consumer.py 同样误用 d["messages"]。不要照抄。最终 final_acceptance.py 的 queue_sample 才明确分开 Ready/Unacked。单点快照不等于趋势；手工记录时间序列再算斜率。

### 1.4 下一步的决策与 AI 协作（复盘）

MQ 削峰只是暂存，入口比消费快则队列增长。先不改架构，问 Agent：“消费者是否只有 1？把并发数配置化，固定同一个 JAR、库存、请求、预热和环境，试 1/2/4，分别给订单、队列、CPU、连接数、SQL 和一致性数据，不能只报 HTTP QPS。”这就是后续真实提交 9941f88 的实验方向。不要声称一开始就知道行锁根因。

通关：说清 1000 QPS 与 80 TPS 为什么不矛盾；现场运行两次 COUNT 查询计算增量；指出 MQ 管理台三个字段；解释积压消失为什么不证明无丢单；为什么不能把 400/s 放行直接当成消费能力。

## 2. 消费者扩容无效：如何定位慢 SQL 与 MySQL 热行锁

### 2.1 控制变量压测（历史）

465c3db：库存 3000，3000 不同用户，限流关闭；同一个 JAR 只改变 seckill.order-consumer.concurrency=1/2/4；每档三轮，每轮重启并预热 500 单。bench/consumer_matrix.py 的 run_once、snapshot、stmt_digest、tx_summary、match_stmt 负责采样。原始 v2 数据：bench/results/consumer-matrix/v2/consumer_matrix_20261128T173647.json。现有脚本可以复现实验设计，但最新 JAR 已优化，不能把最新结果当旧版本数据。要复现历史基线，使用对应提交的 JAR、schema、兼容脚本，绝不覆盖原始数据。

| 消费者 | 全程落库 TPS（三轮） | 旧 drain_tps（三轮，仅历史口径） | 行锁等待次数 | 累计行锁时间 | 事务均值 |
|---|---|---|---|---|---|
| 1 | 74.28/73.46/74.78 | 80.62/80.74/80.97 | 0~4 | 约0 | 6.51ms |
| 2 | 101.26/109.70/97.83 | 113.55/124.05/112.44 | 2965~2980 | 约10.6s | 9.72ms |
| 4 | 106.13/107.55/75.57 | 123.96/124.34/85.67 | 2995~3009 | 约74.9s | 21.51ms |

9 轮均无超卖/重复/丢单（测试覆盖场景内）。4 消费者的第 3 轮明显退化，不能删除离群样本；原因未独立证实。应用 CPU 未表现整体饱和，连接数未见耗尽迹象；但 CPU 整体低并不排除单核瓶颈，MySQL PROCESSLIST 不是 Hikari 内部池指标。

### 2.2 指标定位命令（历史脚本 + 现场练习）

第一步看资源，不要看到慢就先加线程。

    docker stats --no-stream
    Get-Process java | Select-Object Id,CPU,WorkingSet,Threads

Get-Process 的 CPU 是累计秒数，不是百分比。可两次采样 TotalProcessorTime，以增量 CPU 秒/实际经过秒/逻辑核数乘 100 得整体 CPU 占比；脚本 app_cpu_pct 用 Stopwatch 计实际时长。容器 CPU 口径可能是每核百分比；区分应用和数据库。MySQL 容器累计资源（历史脚本用 cgroup v2，其他环境可能无此文件）：

    docker exec ve-mysql cat /sys/fs/cgroup/cpu.stat
    docker exec ve-mysql cat /sys/fs/cgroup/io.stat

看 usage_usec、rbytes/wbytes、rios/wios 前后差，不把 I/O 字节数直接当延迟。

第二步查连接、锁和事务：

    SHOW GLOBAL STATUS WHERE Variable_name IN
      ('Threads_connected','Threads_running','Max_used_connections',
       'Innodb_row_lock_waits','Innodb_row_lock_time','Innodb_row_lock_current_waits');
    SHOW FULL PROCESSLIST;
    SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE DB='voucher_engine';
    SELECT COUNT(*) FROM information_schema.PROCESSLIST
      WHERE DB='voucher_engine' AND COMMAND<>'Sleep';

Threads_connected 是当前连接总数，Threads_running 是非睡眠执行线程数，Max_used_connections 是实例高水位。PROCESSLIST 只作为代理指标：连接已被 Java 借出但可能在 DB 上 Sleep，因此不能证明池未饱和。Innodb_row_lock_waits/time 是累计次数和累计毫秒，记录本轮开始/结束做差；累计等待可超过墙钟时间，因为多个线程并行等。current_waits 是当下快照。

第三步看哪个 SQL 变慢（历史 stmt_digest）：

    SELECT DIGEST_TEXT, COUNT_STAR,
           ROUND(SUM_TIMER_WAIT/1e9,2) AS total_ms,
           ROUND(SUM_TIMER_WAIT/NULLIF(COUNT_STAR,0)/1e9,3) AS avg_ms,
           ROUND(SUM_LOCK_TIME/1e9,2) AS reported_lock_ms
    FROM performance_schema.events_statements_summary_by_digest
    WHERE SCHEMA_NAME='voucher_engine'
    ORDER BY SUM_TIMER_WAIT DESC LIMIT 20;

这里 TIMER_WAIT 是皮秒，转毫秒除以 1e9。DIGEST 把具体参数归一成模板；记录前后快照，用 (后 SUM_TIMER_WAIT-前 SUM_TIMER_WAIT)/(后 COUNT_STAR-前 COUNT_STAR)/1e9 得本轮 SQL 均值。脚本后来按 DIGEST 聚合并修复截断 SQL 文本导致 INSERT 模板撞号；统计有少计风险，不能拿 digest 次数替代业务真值。SUM_LOCK_TIME 的具体涵义依版本/事件而异，不直接当成精确行锁等待；结合 InnoDB 全局锁计数、等待关系、代码和对照实验。

    SELECT COUNT_READ_WRITE, SUM_TIMER_READ_WRITE, MAX_TIMER_READ_WRITE
    FROM performance_schema.events_transactions_summary_global_by_event_name;

读写事务均值同样用前后差。MAX 是全局高水位，只有隔离实验重置后才是轮内最大；不要在生产随意 TRUNCATE performance_schema。读写事务包含独立 markSent 等事务，不能说这个平均值就是每笔订单精确耗时。

第四步（练习，不冒充历史命令）：用 MySQL 8 的实时锁等待确认谁等谁：

    SELECT * FROM sys.innodb_lock_waits\G
    SELECT * FROM performance_schema.data_lock_waits\G
    SELECT ENGINE_TRANSACTION_ID, OBJECT_NAME, INDEX_NAME, LOCK_TYPE,
           LOCK_MODE, LOCK_STATUS, LOCK_DATA
    FROM performance_schema.data_locks
    WHERE OBJECT_SCHEMA='voucher_engine'\G
    SHOW ENGINE INNODB STATUS\G

重点看 waiting_query、blocking_query、表、索引、锁状态和事务 ID。实时锁等待可能转瞬即逝；需要在积压期间抓。版本或权限不足时先确认 SELECT VERSION()、监控是否启用。SHOW ENGINE INNODB STATUS 的 LATEST DETECTED DEADLOCK 只保留最近一次，不代表整个历史。

### 2.3 证据与结论（历史）

v2 的 deduct_stock：1 消费者约 0.31~0.33ms；2 消费者 3.58~4.61ms；4 消费者 21.56/21.60/32.99ms。三条 INSERT（订单、消费日志、本地消息）基本 0.25~0.44ms。行锁累计等待同时急剧增长。代码 VoucherMapper 条件更新：

    UPDATE tb_voucher SET stock=stock-1, version=version+1
    WHERE id=? AND stock>0;

所有请求都抢 voucher_id=1，对同一主键记录执行 UPDATE，需要排他锁。即使主键索引很好，多个事务仍不能同时修改同一行。version 只自增，不参与 WHERE 条件，不是 version 型乐观锁。stock>0 条件和受影响行数判断防止扣成负数；不能用 SELECT 后无条件扣减替代。

这就是慢 SQL 的真实案例：首先区分扫描慢、锁等待、磁盘/提交慢。练习补充：

    EXPLAIN UPDATE tb_voucher SET stock=stock-1,version=version+1
    WHERE id=1 AND stock>0;
    SHOW VARIABLES WHERE Variable_name IN ('slow_query_log','long_query_time','log_output','slow_query_log_file');
    SHOW VARIABLES WHERE Variable_name IN ('innodb_flush_log_at_trx_commit','sync_binlog');

EXPLAIN 看 key/type/rows，不说明锁等待耗时；普通 EXPLAIN 不执行 UPDATE。不要对写 SQL 随意用会实际执行的 EXPLAIN ANALYZE。慢日志启用、阈值调整会改变运行环境，历史主要用 performance_schema，不伪称当时用了慢日志。双 1 持久化设置要保持，不靠关闭 fsync 刷成绩。早期纯 DB 串行四语句约 4.81ms/事务、约 208/s 是当时报告的实验参考，不能当通用 MySQL 极限。

### 2.4 面试叙事与通关

“我看到加消费者之后事务变慢、CPU 却没有明显饱和，就怀疑存在共享资源竞争。我让 AI 按 SQL 模板取统计，并同时采集 InnoDB 行锁和连接信息。发现几条 INSERT 没怎么变化，库存 UPDATE 却从亚毫秒涨到二三十毫秒。再对照源码，所有消费者都改同一个主键，所以优先优化库存锁，而不是继续盲目加线程。”这是复盘表达，不宣称自己当初独立观察了每一条栈。

通关：现场读 digest 结果，手算某 SQL 均值；解释累计等待为何可超过实际时间；说出为何主键索引不能消除行锁；EXPLAIN 能查什么、不能查什么；下一步你会怎样缩短锁占用？

## 3. UPDATE 后移：从持锁时间优化到 ABBA 死锁

### 3.1 优化思路（历史）

原 OrderCreateConsumer 事务：插入 tb_mq_consume_log → UPDATE 库存 → INSERT tb_voucher_order → INSERT tb_local_message → COMMIT。库存行 X 锁从 UPDATE 成功后持有到事务结束；其他 INSERT 和提交期间都在占着热点锁。先做成本最低的优化：把 UPDATE 放在事务末尾（3ec2b4c），其他内容仍在同一 TransactionTemplate。库存不足抛异常/回滚，订单、消费日志、本地消息不能部分提交；afterCommit 回调不在失败事务执行。

最新源码：src/main/java/com/engine/voucher/mq/OrderCreateConsumer.java、service/StockBucketService.java、service/LocalMessageService.java。要区分数据库 COMMIT 释放行锁与 Spring 事务资源清理归还连接，后者在 afterCommit 之后可能仍未发生。

### 3.2 死锁发现、复现与修复（历史）

Agent 审计发现同步 seckillByDb 仍是库存→订单，异步变为订单→库存。同一个用户同时请求两条路径，A 持库存行锁等订单唯一键，B 持订单唯一键锁等库存行，可能形成循环等待。不要描述为一定死锁。历史实验脚本 bench/probes/ab_deadlock.sh、mixed_lockorder_probe.py，结果 bench/results/deadlock-ab/deadlock_ab_20261128T195700.json。200 轮，每轮同一用户并发打 /seckill 和 /seckill-db，共 400 请求，消费者 4、库存 1000、限流关闭。旧版 18 个同步 HTTP500，死锁增量 7；修复后 7 个 HTTP500（报告归因为业务重复），死锁增量 0。

现场观察（练习）：压测前后记录：

    SELECT COUNT FROM information_schema.INNODB_METRICS WHERE NAME='lock_deadlocks';
    SHOW ENGINE INNODB STATUS\G

查应用日志（PowerShell）：

    Select-String -Path bench/logs/ab-*.log -Pattern 'Deadlock|Lock wait timeout|Duplicate'

看锁等待事务/锁对象，区分死锁与锁等待超时、重复键。旧探针直接清旧库存表和队列，仅可用于对应历史未分桶版本的专用环境，不要对当前分桶环境直接运行。若要现场重现原理，可在独立临时表用两 mysql 会话分别 BEGIN、UPDATE 不同行，再交叉 UPDATE，观察 InnoDB 选择牺牲事务回滚；不必为了教学破坏订单库。明确死锁四要素、锁顺序破坏循环等待、为什么重试前必须回滚。

ed4a0c5 同步路径改为先插订单，再扣库存；历史使用 setRollbackOnly 处理正常业务返回，最新分桶路径使用 StockExhaustedException 保证失败事务回滚。dfa693e 同步 DuplicateKeyException 仅将 uk_user_voucher 判定为业务重复、标记回滚返回 HTTP200 业务文案，主键等异常原样抛出。注意异步消费者的 DuplicateKeyException 分类并非同步分类器，不能宣称所有异常路径都已精确区分。

### 3.3 A/B 结果与正确性

v3 原始数据 bench/results/consumer-matrix/v3/consumer_matrix_20261128T195248.json。4 消费者全程 TPS 142.82/143.17/143.87（旧 106.13/107.55/75.57；条件相同但旧版波动较大）。累计行锁等待均值 74.9→33.6s，事务均值 21.51→13.60ms，旧 drain_tps 平均 111.32→170.75（旧口径 +53.4%，不当纯排空成绩）。2 消费者行锁时间约 10.6→1.29s。无超卖/重复/丢单的回归记录。

为何不直接把扣库存移出事务？会出现订单已提交、库存未扣减或相反，破坏原子性。为何不把全部业务放 Redis？持久化、订单查询、退款和可靠性要求仍在。为什么优化后还会竞争？提交仍要持锁，大家仍抢同一行。

AI 复盘：“先让 AI 做最小改动，再要求它从同步、异步、退款等调用链检查事务顺序。它发现了反向加锁风险，我没有继续盲目压性能，先要求复现并修复，再用相同实验和回归测试验证。”证据：3ec2b4c、ed4a0c5、dfa693e。

通关：画两条路径 ABBA 图；说明 UPDATE 后移为什么能减锁但不解除原子性；库存不足时已插订单怎么办；如何用死锁计数和日志区分错误。

## 4. 库存分桶：拆热点而不是堆线程

### 4.1 设计与关键源码（历史）

2f80b3e 引入 tb_voucher_stock_bucket(voucher_id,bucket_id,stock)，复合主键(voucher_id,bucket_id)。tb_voucher.stock_bucket_count=0 用旧库存行，大于 0 时桶库存 SUM 是权威值，原总库存行不逐单更新。tb_voucher_order.stock_bucket_id 记实际扣减桶。Redis 仍单总库存，订单唯一键(user_id,voucher_id) 全局有效。

StockBucketService.execute 从事务外进入，查询桶数，Math.floorMod(userId,count) 选首桶；TransactionTemplate 每次只访问一个库存行，StockExhaustedException 触发整笔回滚后尝试下一个桶。其他异常不当成售罄。最多 count 次；退款按订单实际桶返还，不能重新按用户算。详情/预热通过 StockBucketMapper.total 聚合，并校验桶数；离线迁移见 spec/migrations/001_stock_buckets.sql，旧券不自动转换。分桶不是分库分表，更不是把 Redis 也分片。

### 4.2 对照实验（历史）

b830d90：固定4消费者、3000请求/库存、限流关闭，同一 JAR，旧库存行(0)/1/4/8/16桶每档三轮。数据目录 bench/results/bucket-matrix/。1桶是重要阴性对照（只换表、不分散锁）；16桶才有明显变化。平均全程 TPS：134.8/136.1/163.4/166.5/190.5，16桶相对旧行 +41.3%；累计行锁时间 31.455→0.707s（-97.8%）；旧行到16桶的纯排空数据约160.5→234.7 TPS。不同阶段4消费者的实验波动，不混成统一基准。

练习读取分布：

    SELECT stock_bucket_count FROM tb_voucher WHERE id=1;
    SELECT bucket_id,stock FROM tb_voucher_stock_bucket WHERE voucher_id=1 ORDER BY bucket_id;
    SELECT stock_bucket_id,COUNT(*) AS orders FROM tb_voucher_order
      WHERE voucher_id=1 GROUP BY stock_bucket_id;
    SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=1
      AND stock_bucket_id IS NOT NULL AND stock_bucket_id<>MOD(user_id,16);
    SELECT SUM(stock),COUNT(*) FROM tb_voucher_stock_bucket WHERE voucher_id=1;

正数用户下 MOD 与 floorMod 对应，桶数必须与实际券配置一致。比较实际桶和首桶只统计最终成功换桶订单，不代表尝试总次数。均匀顺序用户与 3000 库存恰好分布均匀，零换桶并非生产保证。

### 4.3 分桶边界（历史，最终验收）

最终验收：16桶、8消费者、Hikari10、全局200容量/180补充，20,000库存，600闭环并发持续注入70s，四类场景。HTTP P99 属旧口径，不采用。原始 bench/results/final-acceptance/final_acceptance_20261129T143545.json 与 mq-series-*。

| 场景 | 实际落库数 | 全程落库 TPS | 注入期 Ready 趋势 | 停流排空 |
|---|---:|---:|---|---:|
| unique | 12792 | 180.42 | 0（Unacked 峰值1008，不等于零在途） | 0.12s |
| random | 12793 | 180.38 | 0 | 0.13s |
| hot-bucket | 12794 | 141.09 | +46.9/s | 19.61s |
| fallback | 12795 | 52.97 | +141.9/s | 170.64s |

hot-bucket：80%库存集中桶0，用户首选同桶，扣减 SQL 约40.4ms（均匀约1.47ms）；fallback：首桶空，每笔成功需回滚重试，报告读写事务总数约2.8倍、桶扣减次数约每单6.2次。注意这些事务统计含其他写入，不是精确单笔重试数。仍通过最终一致性，性能却退化，说明分桶需要均匀分布和避免大量回退。旧文档曾把剩余库存7208等误写成订单数，161f86d 已更正。

复盘话术：“没有直接把分桶写完就说提升了。我要求单桶对照确认收益来自锁竞争分散，而不是换表本身，并验证首桶售罄、退款、重复消费和混合并发。再用极端数据找设计边界。”可讨论随机映射、减少回退、动态限流，但未实现的方案不能冒充实现。

通关：画一个用户首桶为空后的事务回滚与换桶；解释为何不更新总库存行；为什么退款需要桶 ID；说出 1 桶对照的意义；为什么热点桶和空桶会变慢。

## 5. 第二次扩容：Hikari 连接池与 JFR 线程阻塞

### 5.1 观察与实验（历史）

c54a76a，固定16桶、3000请求/库存、关闭限流，比较4/8/16消费者；池10为基线，16消费者单独改池20。另对16/10复测。原始目录 bench/results/consumer-scale、consumer-scale-pool20、consumer-scale-recheck；分析脚本 bench/analyze_scale.py。

| 消费者/池 | 纯排空 TPS均值±波动 | Hikari borrow累计等待约 | 行锁时间约 |
|---|---|---|---|
| 4/10 | 201.5±0.7 | 31ms | 1.16s |
| 8/10 | 231.1±4.3 | 39s | 3.22s |
| 16/10（含复测） | 183.7±31.9 | 335s | 5.59s |
| 16/20 | 256.9±55.1 | 70s | 17.53s |

这次瓶颈可能转移，不能继续套用旧的单行锁结论。8消费者有等待但仍更快，16消费者反降。池20恢复部分吞吐，却增加桶行锁等待和波动，选8/10作为更稳的配置。纯排空 TPS 是停注入后的估计值，不等于持续全程180 TPS。报告的 15 轮一致性均通过。

### 5.2 JFR 怎么看（历史命令 + 练习）

Java Flight Recorder 是 JVM 运行时事件记录，ThreadPark 表示线程 park 等待，JavaMonitorEnter 表示 monitor 竞争（不是所有锁都用这一事件），还有 GC/CPU 等。jcmd Thread.print 是某一瞬间的线程栈，适合短时诊断；高频采样与 JFR 本身都可能干扰测试，不保证“<1%”。本项目正式 P99 A/B 关闭 JFR，单独采样。JDK 自带 jcmd/jfr，确保使用与被测 JVM 兼容的版本、同权限运行。

    jcmd -l
    jcmd <PID> Thread.print -l > thread-dump.txt
    jcmd <PID> JFR.start name=pooldiag settings=bench/jfr/pool.jfc filename=pooldiag.jfr
    jcmd <PID> JFR.check
    -- 在另一终端施加短时受控负载
    jcmd <PID> JFR.stop name=pooldiag
    jfr summary pooldiag.jfr
    jfr print --events jdk.ThreadPark --stack-depth 64 pooldiag.jfr > parks.txt
    python bench/jfr_parse.py pooldiag.jfr
    Select-String -Path parks.txt -Pattern 'ConcurrentBag.borrow|HikariPool.getConnection|markSent|ConcurrentBag.requite' -Context 12,20

实际脚本 consumer_matrix.py 的 jfr_start/jfr_stop 传 name，jfr_parse.py 按 ThreadPark 块读取 duration 和调用栈，区分 ConcurrentBag.borrow/HikariPool.getConnection 与 requite；后者是归还连接时的交接，不代表容量不足。找到借连接阻塞栈，再沿栈向业务调用者追。事件阈值、截断栈、采样与等待并发都会影响统计，不把累计 park 时间当单笔延迟。原始 JFR 未确认保留，只能将报告作为历史证据、现场复现学习。

### 5.3 为什么 8 消费者、10 连接还会争抢？

读 LocalMessageService.saveAndSendAfterCommit：订单事务写本地消息表，注册 TransactionSynchronization.afterCommit，提交后发送超时关单消息。RabbitConfirmConfig.initCallbacks 的 broker confirm 回调（LOCAL_MSG: 前缀）调用 localMessageMapper.markSent(msgId)，在另一个回调线程更新本地消息，也要借连接。Spring 的事务 afterCommit 发生在资源清理前，消费线程可能仍绑定连接。还存在调度任务与其他访问。不能简单认为 N 个消费者恰好 N 条连接就足够；也不能只因线程在等待就判定死锁。

报告记录 JFR 的借连接阻塞分布在消费者和确认回调；通过实际代码可解释竞争。独立将 pool 从10变20的对照证明池容量有影响，但随之而来的库存桶锁竞争与波动使继续加池不划算。没有把确认回调挪线程池或另建连接池，也未声称已消灭竞争。

通关：亲自抓一次 thread dump，指出线程名、状态和栈；解释 WAITING/TIMED_WAITING 不等于错误，闲线程等任务很正常；解释 borrow/requite；为何 DB PROCESSLIST 不能直接等于 Hikari active；为什么池加大反而可能让数据库更慢？

## 6. 限流与背压：用下游能力决定入口，而不是拍脑袋

### 6.1 代码与逻辑

RateLimiter.java、src/main/resources/lua/token_bucket.lua、application.yml。用户桶容量5、2/s，全局200、180/s。Lua Hash 记录 tokens 和 lastTime，Redis TIME 统一时间，按 elapsed*rate 补充，上限 capacity；容量/速率正数校验，用户先扣，再全局；全局拒绝不退用户令牌。脚本一次执行、Redis 原子性、两个限流 key 用 {limit} 同槽。429 正常拒绝、503 Redis 限流组件异常（fail-closed，因为主链路仍依赖 Redis）。容量允许短时突发，速率控制持续放行；限流不等于库存预扣。

练习只读：

    docker exec ve-redis redis-cli GET seckill:stock:1
    docker exec ve-redis redis-cli SCARD seckill:order:1
    docker exec ve-redis redis-cli HGETALL "rate:seckill:{limit}:global"
    docker exec ve-redis redis-cli --scan --pattern "rate:seckill:*"

不要生产 KEYS *；Hash 字段以实际 Lua 为准。查看 application.yml 与 RateLimiter 构造默认值区别，实际配置优先。全局180不是系统最大能力，而是保守放行。

### 6.2 AI 纠偏（真实决策记录）

历史 c54a76a 曾写400/s 与约200~260 TPS基本匹配，逻辑有问题。持续流量下积压增长近似 arrival-consume；400>231，长期不可持续。短实验的 ready=0、采样缓存、预取和突发耗尽不能证明。选择 180/s（比231留余量）和容量200，dfa693e 定稿，再做70s四场景验收。实际正常均匀/随机约180 TPS，Ready 无持续积压；极端热点/换桶仍积压。不要宣称固定限流保证任意流量分布都不积压。

通关：如果放行400/s、消费231/s，理想稳态每秒新增约169条；容量200的令牌桶初始有200令牌，为什么30秒成功量可能高于5400？如果单桶只能141/s，180/s为什么仍会积压？动态限流可用什么反馈（Ready+Unacked、积压斜率、落库速度、延迟）？哪些只是未来设计？

## 7. P99：压测失真、Lua 资源加载锁、再审计

### 7.1 不相信漂亮数字，也不直接否定 AI（历史）

最终验收旧单 Node 600 lane，unique 成功 P99 2244ms；random 985ms。HTTP 是异步受理，正常只有两段 Redis Lua、生成 ID/JSON、RabbitMQ 发送。两秒值得怀疑。Agent 的线程栈采样记录 200 Tomcat 中196闲置、应用CPU约19%（16逻辑核），单 Node 吞吐约3000~3500 QPS。多进程开环后延迟显著下降；但这些证据不能证明任何瞬时服务端排队都不存在。JFR 录制可能加重负载，旧闭环结果作废。600/3000≈200ms 是闭环平均响应周期量级，非 P50/P99 的计算公式，更不能证明具体服务端耗时。

复盘时可以真实表达：“看到两秒时我觉得不对劲，因为接口不等数据库落库。我让 Agent 同时排查客户端和服务端，区分网络、调度、发送和处理，并用线程栈/多进程对照验证。第一版报告太漂亮，我又要求独立审计脚本，才发现统计问题。”不说自己一眼看出了 JFR 的底层锁。

### 7.2 学会开环、闭环及时间边界

闭环每个 lane 收到响应再发下一次，请求慢时到达率自动降；开环按预定槽位速率发，能看到过载时真正的调度与排队。当前实现用有限 lane，追不上时仍可能漏槽，所以还需检查实发数、目标数、client_delay、每秒时间线；不能只看总 QPS。

bench/load.js 最终有6个时间点 want、start、sock、sent、hdr、end，得到5个不重叠子段和总耗时：
- client_delay=start-want：计划发车到 JS 开始请求。
- conn_wait=sock-start：分配 socket 等待（不一定含完整 TCP 建连）。
- send=sent-sock：客户端请求写入完成（不是服务器已收到）。
- ttfb=hdr-sent：网络、服务端到响应头、客户端 response 回调调度。
- body=end-hdr：响应体接收和回调。
- total=end-want：上述合计。

P99 是排序后99%附近的分位；不是平均，也不是各阶段 P99 相加。不能将 TTFB 直接称纯服务端耗时，更不能用真实服务 P99 减 null_server P99 得纯服务端 P99。直方图按100微秒分箱，尾部截断6秒；分位值近似、误差为分箱精度（未落入截断桶时）。旧各进程 P99 取中位不等于全体 P99，且不保证总是低估。

练习：在隔离库运行一档开环（会下单）：

    node bench/load.js 100 10 seckill --duration --rate=10 --proc-id=0

读 cats、total、sent_total_check、by_cat.success.ttfb.p99、total.p99、client_delay.p99。单独的空服务对照（无业务数据变更）：终端 A：

    node bench/probes/null_server.js 8099

终端 B（PowerShell）：

    $env:PORT='8099'
    node bench/load.js 100 10 detail --duration --rate=10 --proc-id=0
    Remove-Item Env:PORT

对照不是零开销，且真实业务消耗 CPU/内存时的竞争和空服务不同。不要把空服务地板当可精确扣除的常量。

### 7.3 Lua 加载锁的真实优化（历史 a09814c）

JFR ThreadPark 栈的报告指向 DefaultRedisScript.getSha1 → ResourceScriptSource.isModified → 资源 lastModified；fat jar 的 jar:nested 资源检查可能在 ReentrantLock 临界区内进行 I/O。报告给过 4240次、累计105s、最长212ms 的记录；LuaScripts.java 注释还有另一组不同窗口数字，不能混用为同一实验。当前源码将5处 setLocation 改用 LuaScripts.loadLong，类初始化时通过 ClassPathResource.getContentAsString 读取并 setScriptText（StaticScriptSource），避免每次执行检查嵌套 jar 资源。即使 getSha1 实现内部仍有锁，关键是移除锁内资源 I/O，不说“完全无锁”。

现场练习：用第5节 JFR 方法抓短录制并搜索：

    Select-String -Path parks.txt -Pattern 'DefaultRedisScript.getSha1|ResourceScriptSource|RateLimiter.tryAcquire|seckillByRedis' -Context 12,20

观察 ThreadPark 的调用栈（采样并非必定捕获，优化后资源检查路径已不存在）。了解 Redis EVAL/EVALSHA 脚本缓存与 Java 本地脚本文本/哈希缓存的区别：不是 Redis Lua 执行本身变慢，也不是关闭 Redis 原子性。LuaScriptsTest 反射检查 StaticScriptSource 是防止性能回归，普通功能测试可能无法发现重新引入资源检查。业务测试32个通过为历史本地报告。

### 7.4 独立审计 AI 的第一次 A/B（历史 161f86d）

旧版称180/s 成功 P99 6.6ms、4000/s 成功24.1ms。独立读 ab_p99.py/load.js 发现：
1. 分位数合并错误，各进程 P99 中位不是真正全量。
2. 多进程 userId 区间重叠，互相触发用户限流及一人一单；旧180目标实发176、37.5%被429，不是正常全成功测试。
3. rate 整除丢余数，槽位/墙钟截止导致窗口超长。
4. 每秒采样求和漏末尾，发送总数不准确。

修正：独立10亿宽 ID 区间，速率分配余数，单调时钟槽位截止（仍有墙钟兜底判断，检查实际发包数），累积计数，合并100µs直方图，每轮存盘，增加 null_server 对照，按类别统计。脚本只改压测与文档，业务代码不变。历史原始结果 272 份，ab_before.json、ab_after.json；30轮汇总一致性全部通过，独立审查抽查了两个修复版8进程轮次，重算结果一致，非遍历全部。不要因为 AI 会生成文件就默认所有数据都对。

正式复现实验（只对隔离环境，有对应 JAR 与分桶 schema 才跑，旧二进制不一定在仓库）：
    
    python bench/ab_p99.py --jar <基线JAR> --tag before-study --rates 150,180,1000,2000,4000 --seconds 30 --reps 3 --closed ""
    python bench/ab_p99.py --jar <修复JAR> --tag after-study --rates 150,180,1000,2000,4000 --seconds 30 --reps 3 --closed ""
    python bench/ab_report.py bench/results/p99-ab/ab_before-study.json bench/results/p99-ab/ab_after-study.json

固定8进程×100 lane、16桶/8消费者/池10/全局200和180；30s×3轮、JFR关闭。--tag 使用新名称，别覆盖原实验。使用 --resume 时确认 jar、配置、环境与时长一致；脚本仅核对 jar 路径，不能保证同名 JAR 未变化。练习先读历史 JSON，不要求全部重跑。

| 档位 | 类别 | 基线全局 TTFB P99 三轮中位（范围） | 修复 |
|---|---|---|---|
| 150/s | 成功100% | 6.1（5.7~11.4）ms | 6.1（5.8~7.9）ms |
| 180/s | 成功100% | 6.2（6.0~7.1）ms | 5.9（5.1~6.2）ms |
| 1000/s | 成功约18.7% | 11.9（8.8~40.6）ms | 6.9（6.9~12.6）ms |
| 1000/s | 429约81.3% | 5.8（5.7~6.7）ms | 4.6（4.4~5.3）ms |
| 2000/s | 成功约9.4% | 89.7（37.9~192.9）ms | 98.4（79.0~116.1）ms |
| 2000/s | 429约90.6% | 8.7（8.7~10.0）ms | 6.7（6.0~7.9）ms |
| 4000/s | 成功约4.7% | 199.1（147.0~276.2）ms | 204.0（133.6~241.5）ms |
| 4000/s | 429约95.3% | 47.0（42.0~241.6）ms | 23.6（12.8~89.2）ms |

180/s 修复版每轮5400请求全成功、最终5400落库；成功 total P99=19.5ms（三轮19.4/19.5/19.6），不是5.9ms。4000/s 成功 total P99 三轮269.1/140.7/211.3ms，中位211.3ms。429 TTFB 中位约降低50%，轮间波动大，只能说本次对照各档拒绝路径改善，不能宣称普遍精确提升或成功路径显著改善。1000/s成功改善证据有限，2000/4000成功无明确改善。旧24.1ms成功过载成绩必须废弃。

### 7.5 尚未定位的长尾与停止条件

4000/s 压力并不代表4000成功下单，约95%拒绝。成功路径比429多 Redis库存预扣、雪花ID、JSON、RabbitTemplate.convertAndSend。当前 seckillByRedis 不等待 MySQL落库、也不等待异步 confirm；数据库池/写库可能经资源共享间接影响，但未有实时分段证据。真实根因未知，优先假设 MQ 发送/Channel 竞争、第二次 Redis Lua、GC/主机调度、ID锁、客户端回调抖动；未来可用请求阶段计时 + 单独 JFR 和 MQ/Redis 指标验证，不在本次范围继续优化。null_server 不能排除共机资源竞争。报告没有实时 Actuator/Micrometer 指标，本轮只保存了排空后一致性快照；不声称全过程绝无积压。

通关：用小样本解释合并分位数为何不能平均；自己查 JSON 的180/s三轮和4000/s分类指标；解释5.9、19.5、204三者差别；说出旧数据为什么废弃；为何 Redis 资源加载优化不能说2244→5.9ms；面对未知根因如何提出验证方案而不瞎猜。

## 8. 每个实验都做的正确性验收与 AI 工作方法

练习：在停止注入、下单队列 ready/unacked 都归零、确认无重试/死信后查：

    SELECT COUNT(*) AS orders,COUNT(DISTINCT user_id) AS users
    FROM tb_voucher_order WHERE voucher_id=1;
    SELECT user_id,voucher_id,COUNT(*) AS c FROM tb_voucher_order
    GROUP BY user_id,voucher_id HAVING c>1;
    SELECT COUNT(*) FROM tb_mq_consume_log WHERE biz_type='ORDER_CREATE';
    SELECT COUNT(*) FROM tb_voucher_stock_bucket WHERE stock<0;
    SELECT SUM(stock) FROM tb_voucher_stock_bucket WHERE voucher_id=1;
    SELECT COUNT(*) FROM tb_voucher_order o
    LEFT JOIN tb_voucher_stock_bucket b
    ON b.voucher_id=o.voucher_id AND b.bucket_id=o.stock_bucket_id
    WHERE o.voucher_id=1 AND b.bucket_id IS NULL;
    SELECT status,COUNT(*) FROM tb_local_message GROUP BY status;

配合 Redis GET seckill:stock:1、HTTP success、MQ 全部相关队列、应用 ERROR/重试日志。最后要核对 HTTP success=订单数、唯一用户数、幂等日志/超时本地消息与期望业务数量、初始库存-订单数=DB与Redis余量。按单券无退款短测假设；有退款/取消/多券时需按订单状态和业务事件重新定义。MQ ready=0 不等于 unacked=0；订单数稳定不等于无在途消息。本地消息 status=1 是已发送状态，不等于所有延迟消息已经执行。最新 P99 A/B 脚本记录 30轮一致性快照，人工交叉比对成功数与订单数；没有故障注入证明 exactly-once。已知边界：同步/异步混跑库存一致性、Redis key 消失恢复、初次投递与 Redis 预扣间崩溃窗口、重试转发可靠性等未在本轮解决。

AI 工作方法（实际过程 + 复盘）：
1. 给可验证目标，不说“帮我优化到最好”。先收集基线，明确成功与拒绝分类。
2. 指定实验变量、样本、预热、库存/用户分布、持久化配置；要求保存原始数据和版本。
3. 发现异常时先查指标，再提出几条假设，指引 AI 定位，不直接接受“CPU不高所以肯定不是服务端”。
4. AI 的代码改动审计其他路径，先做反例复现与回归测试，再看吞吐。
5. 独立检查脚本的分子分母、计数边界、数据污染、分位聚合。真实纠偏：早期 drain_tps、MQ字段、400限流建议、P99跨进程统计和用户撞号。
6. 报告中保留失败轮次、局限和未证明的假设，不为简历漂亮数字继续刷。不同硬件测试注明 CPU/内存/磁盘、容器资源、同机/独立压测端、JVM/MQ/DB持久化策略。当前实验非行业通用性能等级。

## 9. 面试复述框架与训练顺序

开场只需一两分钟：“最初我做的是 Redis+Lua 预扣库存、MQ异步下单。我使用 AI 辅助实现、压测和诊断，第一轮发现入口和落库速度不匹配。通过控制变量实验和 SQL/锁指标，逐步处理库存热行锁，先缩短持锁时间、修复跨路径死锁，再分桶。然后发现并发扩容引起连接池竞争，按实际消费能力设置限流。最后审计延迟数据发现压测工具有误，用更严格的实验纠正，同时修复 Lua 资源加载锁。均匀流量下180/s稳定受理落库；180/s成功 TTFB P99 约5.9ms、计划发车至响应体结束约19.5ms，4000/s过载主要拒绝，成功长尾仍待定位。关键是每次优化都要有证据和正确性验证。”

每个故事展开固定六问：当时观察到什么？如何观测（具体命令、字段、窗口）？为什么怀疑该处，有哪些替代假设？怎样改、正确性风险是什么？怎样验证有效？AI 做了什么、自己怎样判断与纠偏？不会命令就现场查帮助/文档并实操，不背术语。建议严格顺序：
- 第1课：实际落库计数、RabbitMQ management/CLI、QPS/TPS。
- 第2课：资源、MySQL performance_schema、实时锁等待、EXPLAIN。
- 第3课：事务持锁、死锁复现、日志和回归。
- 第4课：分桶源码、分布、换桶与退款。
- 第5课：连接池、jcmd、JFR、线程栈。
- 第6课：令牌桶、积压斜率、容量规划。
- 第7课：P99、开闭环、客户端事件循环、直方图合并、Lua 加载锁、AI 审计。
- 第8课：一致性、故障边界、完整模拟面试。

下一次对话先读取本文件，按用户指定的章节和进度继续；未完成第1课前不要跳第2课。读源码/原始数据须以最新实际分支为准；本文锚定历史证据，不凭记忆改数字。禁止为了使故事更顺滑而编造个人操作历史。当前训练起点：第1课尚未开始现场操作。

## 10. 证据索引（均在仓库中，历史提交可回读）

| 阶段 | 提交 | 对应文件 |
|---|---|---|
| 初始限流与梯度 | 52bcaeb | bench/steady_matrix.py、bench/results/*steady* |
| 安全边界修复 | e8afea2 | 正数参数、预热 SET NX、Redis 回滚 EXISTS、投递不确定返回 |
| 消费者配置/基线 | 9941f88、465c3db | bench/consumer_matrix.py、bench/results/consumer-matrix/v2 |
| 事务后移/死锁 | 3ec2b4c、ed4a0c5 | OrderCreateConsumer、VoucherOrderServiceImpl、bench/results/deadlock-ab、consumer-matrix/v3 |
| 库存分桶/验证 | 2f80b3e、b830d90 | StockBucketService、StockBucketMapper、spec/migrations、bench/results/bucket-matrix |
| 连接池实验 | c54a76a | bench/jfr_parse.py、bench/jfr/pool.jfc、bench/results/consumer-scale* |
| 参数与最终验收 | dfa693e | application.yml、bench/final_acceptance.py、bench/results/final-acceptance |
| Lua 加载 | a09814c | config/LuaScripts.java、LuaScriptsTest |
| 最终 P99 纠偏 | 161f86d | bench/load.js、bench/ab_p99.py、bench/ab_report.py、bench/results/p99-ab、spec/STOCK_BUCKET_EXPERIMENT.md |

本文仅新增学习文档，不改变业务实现；命令为复盘练习与源码提炼，尚未由学习者逐条执行。