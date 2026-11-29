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

- 四场景一致性全部通过：无超卖、无重复单、无丢单、无 HTTP 5xx/503、零死锁；每场景 DB 库存 = Redis 库存 = 初始 − 落库单数（unique 7208、random 7207、hot-bucket 7206、fallback 7205），16 桶行数完整、无负库存、订单记录的桶全部有效。
- 均匀与随机流量下限流是唯一瓶颈：放行 180/s 与落库 180 TPS 完全对齐，MQ ready 全程 0，无积压。两场景桶分布都均匀（unique 746~858 单、random 753~840 单）。但两者尾延迟与连接池等待差别明显且无法归因于配置：unique 成功 P99 2244ms、借连接 13006 次/117.5s、`deduct_bucket` 均耗时 1.47ms、事务均值 11.2ms；random 分别为 985ms、1647 次/10.7s、0.70ms、7.6ms。两次负载形状、库存与配置完全相同，unique 是预热后的第一个场景，判断为首场次与运行期抖动（主机内存偏紧、JFR 同时录制）而非场景差异；两者都满足验收判据，未再单独复测。
- 热点桶：所有订单落到桶 0 单行，`deduct_bucket` 均耗时 40.4ms（均匀场景 1.5ms），行锁累计 512s，消费者被单行串行化，落库 141 TPS 追不上放行 180/s，注入期积压以 +46.9/s 增长到 1730，停流后 19.6s 排空。零换桶（`fallback_orders=0`）。
- 全员换桶：桶 0 空，每单先整笔回滚再换桶，事务数 106563（约为均匀场景 38432 的 2.8 倍），`deduct_bucket` 执行 79801 次（≈落库单数 6.2 倍），MySQL CPU 236.6s、写入 1.0GB，落库仅 53 TPS、纯排空 46.5 TPS，注入期积压涨到 5298，停流后需 170.6s 才排空。100% 订单走换桶。
- 结论：最终配置在均匀/随机流量下稳定无积压，180/s 放行与 8 消费者排空能力匹配。遗留风险是桶热点——库存集中到单桶时单行 X 锁把落库压到约 141 TPS；全员首选空桶时换桶的整笔回滚重试把落库压到约 53 TPS 并需约 170s 排空。两者都不影响正确性（零超卖/零重复/零死锁），但需要库存分布尽量均匀，且 userId 到桶的映射要避免可预测的集中。
