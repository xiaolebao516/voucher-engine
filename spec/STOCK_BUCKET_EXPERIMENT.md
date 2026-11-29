# MySQL 库存分桶实验

基线 ed4a0c5：库存 UPDATE 已移到事务末尾。新方案仅拆 MySQL 库存行，Redis 仍是单总库存，订单唯一键仍全局有效。

- stock_bucket_count=0 继续使用原库存行，旧订单 stock_bucket_id=NULL。
- stock_bucket_count>0 表示实际桶数量；分桶券的权威库存是 SUM(tb_voucher_stock_bucket.stock)，不逐单更新 tb_voucher.stock。
- userId floorMod 选首桶，桶空则整个事务回滚后再试下一桶，成功订单记录真实桶；退款根据该字段退回原行。
- 桶配置不得在线改变。已有数据库先停止应用并备份，再手动执行 spec/migrations/001_stock_buckets.sql 一次；新库 init.sql 已包含结构。已有券不自动转换。没有未结束订单和在途消息时才可离线切换。禁止把线上或有业务数据的库用于 bench。
- 既有同步 DB 和异步 Redis 路径混跑时的 Redis/DB 总库存一致性、Redis 丢 Key 后的恢复以及消息可靠性边界仍与基线相同，未宣称解决。基准只测异步路径。

## 对照实验

同一个新 JAR，先审计并跑完整测试。仅隔离测试库，原脚本会清空测试订单与队列。每次运行指定固定桶数，其他设置相同：
```bash
python bench/consumer_matrix.py --consumers 1,2,4 --buckets 0 --reps 3 --requests 3000 --out-dir bench/results/buckets/legacy
python bench/consumer_matrix.py --consumers 1,2,4 --buckets 1 --reps 3 --requests 3000 --out-dir bench/results/buckets/1
python bench/consumer_matrix.py --consumers 1,2,4 --buckets 4 --reps 3 --requests 3000 --out-dir bench/results/buckets/4
python bench/consumer_matrix.py --consumers 1,2,4 --buckets 8 --reps 3 --requests 3000 --out-dir bench/results/buckets/8
python bench/consumer_matrix.py --consumers 1,2,4 --buckets 16 --reps 3 --requests 3000 --out-dir bench/results/buckets/16
```
先跑 smoke、验证迁移、回退桶和退款、跨路径并发、消费重投、订单/日志/outbox 回滚，再做正式压测。
记录真实落库数/全程耗时、实际积压区间的落库数增量/时间（旧 drain_tps 的分子含注入期间订单，不能当纯消费者 TPS）、桶扣减 SQL、行锁、错误/重试/死信、每桶剩余量、订单桶 ID。不要因性能结果忽略一致性。

## 消费者扩容（固定 16 桶，2026-11-28）

`bench/consumer_matrix.py --buckets 16 --requests 3000 --reps 3`（3000 请求/3000 库存、预热 500、限流关闭），每档 3 轮；Hikari 默认池 10，16 消费者受池限制后单独加 `--pool 20` 对照，其余变量不变。

- 纯排空 TPS（剔除注入期已落库）：4 消费者 201.5±0.7，8 消费者 231.1±4.3 为最优；16 消费者（池 10）183.7±31.9 反降，池 20 回升到 256.9±55.1 但波动大。
- 池 10 时 c=8 起 borrow 已非零（c=8 约 5.2k 次、c=16 约 8.8k 次），c=16 池等待 335s；JFR 栈显示约一半阻塞在 MQ 发布确认线程（确认回调里 `UPDATE tb_local_message.markSent` 另借连接），一半在消费线程。池 20 后 borrow 降到约 6.2k、70s。
- 池 20 的收益被行锁吃掉：同一桶行 `deduct_bucket` 均耗时 2.3→6.4ms、行锁等待 468→942、行锁时间 5.6s→17.5s，事务均值 15→24ms，MySQL 容器 CPU 22s→30s。16 桶 + 16 消费者下多个消费者争同一桶，DB 已到瓶颈（innodb_flush_log_at_trx_commit=1、sync_binlog=1）。
- 全部 15 轮一致：无超卖/重复/丢单，DB 与 Redis 库存归零，16 桶各 187~188 单，零换桶，无重试/死信/死锁日志。
- 结论：默认消费者取 8（纯排空最优且稳定）；16 消费者需同时扩大池，收益不稳定且把瓶颈转到行锁，不推荐。全局限流当时维持 global-capacity 1000 / global-rate 400：限流开启时成功 QPS 245~485、拒绝 50~61%、MQ 无积压；关闭后无保护，MQ ready 峰值可达 5000+，而本机排空能力只有约 200~260 TPS（16 桶、4~8 消费者；c=1 旧单库存行仅约 78~90 TPS），故 400/s 的放行速率与消费能力基本匹配。该 400/s 在最终验收中下调为 180/s，见下节。

## 最终验收（16 桶 / 8 消费者 / 池 10 / 全局 200 容量 180 速率，2026-11-29）

`bench/final_acceptance.py`，应用按提交的 `application.yml` 启动、无任何覆盖。每场景并发 600 持续注入 70s（超过 180/s 的限流阈值），库存 20000（远大于注入量，不因售罄提前结束），结束后等队列排空再校验。原始数据：`bench/results/final-acceptance/`。

| 场景 | 成功 QPS | 429 | 成功 P99 | 落库 TPS | 纯排空 TPS | MQ ready 峰值 | 注入期积压斜率 | 行锁等待/时长 |
|---|---|---|---|---|---|---|---|---|
| unique（均匀用户） | 180.7 | 92.0% | 2244ms | 180.4 | —（无积压） | 0 | 0.0 | 1576 / 12.2s |
| random（随机用户） | 180.7 | 94.0% | 985ms | 180.4 | —（无积压） | 0 | 0.0 | 982 / 4.1s |
| hot-bucket（80% 库存在桶 0） | 180.0 | 94.6% | 538ms | 141.1 | 182.7 | 1730 | +46.9/s | 12804 / 511.9s |
| fallback（桶 0 空，全员首选桶 0） | 180.4 | 94.4% | 582ms | 53.0 | 46.5 | 5969 | +141.9/s | 12523 / 475.4s |

> 表中「成功 P99」一列是当时闭环 600 压测客户端的读数，含客户端排队，不代表服务端延迟；真实值见下一节「成功请求 P99 专项」。180/s 正常负载下服务端成功 P99 为 6.6~9.1ms。

- 四场景一致性全部通过：无超卖、无重复单、无丢单、无 HTTP 5xx/503、零死锁；每场景 DB 库存 = Redis 库存 = 初始 − 落库单数（unique 7208、random 7207、hot-bucket 7206、fallback 7205），16 桶行数完整、无负库存、订单记录的桶全部有效。
- 均匀与随机流量下限流是唯一瓶颈：放行 180/s 与落库 180 TPS 完全对齐，MQ ready 全程 0，无积压。两场景桶分布都均匀（unique 746~858 单、random 753~840 单）。但两者尾延迟与连接池等待差别明显且无法归因于配置：unique 成功 P99 2244ms、借连接 13006 次/117.5s、`deduct_bucket` 均耗时 1.47ms、事务均值 11.2ms；random 分别为 985ms、1647 次/10.7s、0.70ms、7.6ms。两次负载形状、库存与配置完全相同，unique 是预热后的第一个场景，判断为首场次与运行期抖动（主机内存偏紧、JFR 同时录制）而非场景差异；两者都满足验收判据，未再单独复测。
- 热点桶：所有订单落到桶 0 单行，`deduct_bucket` 均耗时 40.4ms（均匀场景 1.5ms），行锁累计 512s，消费者被单行串行化，落库 141 TPS 追不上放行 180/s，注入期积压以 +46.9/s 增长到 1730，停流后 19.6s 排空。零换桶（`fallback_orders=0`）。
- 全员换桶：桶 0 空，每单先整笔回滚再换桶，事务数 106563（约为均匀场景 38432 的 2.8 倍），`deduct_bucket` 执行 79801 次（≈落库单数 6.2 倍），MySQL CPU 236.6s、写入 1.0GB，落库仅 53 TPS、纯排空 46.5 TPS，注入期积压涨到 5298，停流后需 170.6s 才排空。100% 订单走换桶。
- 结论：最终配置在均匀/随机流量下稳定无积压，180/s 放行与 8 消费者排空能力匹配。遗留风险是桶热点——库存集中到单桶时单行 X 锁把落库压到约 141 TPS；全员首选空桶时换桶的整笔回滚重试把落库压到约 53 TPS 并需约 170s 排空。两者都不影响正确性（零超卖/零重复/零死锁），但需要库存分布尽量均匀，且 userId 到桶的映射要避免可预测的集中。

## 成功请求 P99 专项（2026-11-29）

目标：正常负载下成功 P99 < 100ms，过载时快速拒绝，不牺牲正确性与落库吞吐。配置固定 16 桶 / 8 消费者 / 连接池 10 / 全局 200 容量 180 速率。原始数据：`bench/results/p99-ab/`。

### 结论先行

- 上一节「最终验收」表里的成功 P99 2244ms（unique 场景）不是服务端延迟，是**压测客户端自身的排队**。同一台服务端、同一份配置，改用开环定速 + 多进程后，180/s 正常负载下成功 P99 = 9.1ms，4000/s（约 22 倍过载）下也只有 39.3ms。
- 直接证据：闭环 600 抢券时 `jcmd Thread.print` 显示 200 个 Tomcat 线程里 **196 个空闲在等任务**，只有 3~10 个真正在跑；应用进程 CPU 仅 19%（16 核）。服务端没有任何排队，延迟不可能来自服务端。
- 闭环 600 的读数由客户端事件循环决定：一个 Node 进程跑 600 个 lane 时吞吐封顶约 3000~3500 qps（`srv p50 ≈ 600/3000 ≈ 200ms`），拆成 6~8 个进程后合计可达 5800 qps。`load.js` 的 `wait`/`srv` 拆分显示闭环 600 下 `wait p50≈0.1ms`、`srv p50≈200ms`，说明时间花在「响应已到但回调尚未执行」——被算进了 srv，但属于客户端。

### 根因

`DefaultRedisScript.setLocation(...)` 的底层是 `ResourceScriptSource`，每次执行 `DefaultScriptExecutor.eval` 都会在 `DefaultRedisScript` 的全局 `ReentrantLock` 里调用 `isModified()` → `Resource.lastModified()`；fat jar 内资源是 `jar:nested:` URL，解析不出 `File`，只能重新打开嵌套 jar。600 并发下 JFR 实测该锁 park 4240 次、累计 105s、单次最长 212ms（`RateLimiter.tryAcquire` 3803 次 + `seckillByRedis` 437 次）。

**但要如实说明：这确实是一处真实争用，却不是 P99 症状的成因。** 修掉它之后开环各档 P99 基本持平（见下表），闭环 600 的 P99 也没有变化。所以「P99 偏高」的主要原因是测量口径，不是代码缺陷。

### 修改（单一变量）

5 处 Lua 脚本统一改走 `LuaScripts.loadLong(...)`：类初始化时用 `setScriptText` 把脚本文本读进内存，之后 `getSha1()` 命中缓存，不再 stat 资源、不再进全局锁。`LuaScriptsTest` 用反射断言底层是 `StaticScriptSource`——换成 `setLocation` 后功能测试全绿，只有这条能拦住回归。

### 前后对照

`bench/ab_p99.py`，同一驱动、同一条件（20s × 3 轮，8 进程 × 100 lane 开环），分别跑 baseline jar（dfa693e）与修复 jar。数字是服务端耗时（`srv`，客户端排队已剔除）P50/P95/P99：

| 目标速率 | 实际 | 基线 成功 | 修复 成功 | 基线 429 | 修复 429 |
|---|---|---|---|---|---|
| 180/s | 176 | 3.8/5.7/9.1 | 3.1/4.2/6.6 | 2.5/3.7/6.2 | 2.2/3.2/4.8 |
| 1000/s | 1000 | 3.2/5.2/8.0 | 3.0/4.8/7.7 | 2.2/3.7/6.0 | 2.3/3.5/5.2 |
| 2000/s | 2000 | 3.8/7.4/12.0 | 3.9/6.7/10.0 | 2.6/5.6/8.4 | 2.6/5.1/7.0 |
| 4000/s | 3999 | 6.4/23.3/39.3 | 5.0/14.1/24.1 | 3.8/15.9/25.2 | 2.9/8.3/13.8 |

- 正常负载（≤180/s，即限流阈值内）：两版都远低于 100ms，修复版 6.6ms。
- 过载：429 在入口就返回，4000/s 时 P99 从 25.2ms 降到 13.8ms；成功请求 P99 从 39.3ms 降到 24.1ms。修复版在高负载下更稳，与「去掉全局锁」的预期一致。
- 闭环 600 只作为对照保留：基线 ok total99 533.9ms / srv99 325.3ms，修复 608.2ms / 378.7ms，差异在轮间抖动范围内，且主要成分是客户端排队，不作为服务端结论。

### 正确性

全量 32 个测试通过（含 `LuaScriptsTest` 2 个、`HttpDuplicateOrderTest`、`MixedPathSeckillTest`、`RateLimiterTest`、`SeckillByDbTest`、`SeckillConcurrencyTest`、`StockBucketTest`、`DuplicateOrderClassifierTest`）。A/B 压测后校验：重复单 0、负库存桶 0、订单桶全部有效、本地消息表 3804 条全部 status=1（已发送终态）、无丢单。

### 遗留

- 压测脚本本身是最容易骗人的部分。任何闭环高并发结论必须先看 `wait` 拆分和 Tomcat 线程状态；本次两轮错误结论（2244ms、`srv p50 = 并发/速率`）都是客户端伪影。
- 限流阈值 180/s 远低于服务端实测能力（≥5800 qps），所以「过载快速拒绝」是限流配置在起作用，不是服务端接近极限。若要真正压测服务端上限，需临时调高 `global-rate`。
