# Voucher P0 热点桶与换桶脱敏报告

记录范围是 2026-年 12 月 12 日在 EE317 合成栈 `ve-p0v-20261212` 上的正式 S0 预检、S1 热点桶和 S2 换桶。普通下单梯度与连接 A/B 已在 `report/p0-normal-order-20261212` 的 `8df384a43edee8b27b010a3bd51130ce089e37bc` 单独成文，本报告不重算那一组，也不把它的 TPS 当作本轮倍率。故障注入、P1、P2 没有跑。

S0 与 S1 三轮通过。S2 第一轮失败，脚本写下 `SCENE_HOLD` 后退出码 2。第二轮和第三轮没有开始，也没有重跑。

## 路径补丁

独立核对与原始 Neon 确认的提交是 `f3acf48d04fbbfe0e2816a9dd73bc12a4b478ee7`，父提交 `99d7c1212bcb73c2e23a9e3a30f438cd708c98e9`。该提交只含两个文件：`p0v_harness_docker_desktop_bind_fix.patch`（blob `5f1c2c2857d2b8055e3cc78fbb0c12f8a37081be`，3509 字节）和 `test_bind_mount_isolation.py`（blob `81312c3e4a51c4542674c316adc27bcce29fc626`，4824 字节）。本地 `git hash-object` 与这两个 blob 一致。页面是 https://github.com/xiaolebao516/voucher-engine/commit/f3acf48d04fbbfe0e2816a9dd73bc12a4b478ee7 。

补丁只加在已核对的 `p0v_harness.py@3fb571017ba0d43bfe6e54501c6cfd3d5ca4d2d3` 上。应用发生在独立临时目录，使用 `git apply`。基线副本保留。

| 文件 | git blob | SHA-256 |
| --- | --- | --- |
| 基线 `p0v_harness.py` | `9ece135b14be8aa33b2e41eb0280e1c8b4ebb067` | `604b6d728928232e6df9e09b8f28ccef2fc7cdbc8b659edaa5b7f5fbe3cfc00a` |
| 打补丁后 | `49fb23c3c5cec72ae33fe4bc36e423d9a3781dd3` | `f6a031fb8dc3c2731046b22ff9b930aaf5559482dc6f0a5f2a990a9be833e02b` |

补丁比较 Docker Desktop 记录的 `/run/desktop/mnt/host/<盘符>/...` 与 Windows 宿主路径是否为同一文件。空路径、UNC、相对路径、`/mnt/<盘符>`、`.` / `..` 以及别名剩余段里的反斜杠仍然拒绝。非 Windows 上见到 `/run/desktop/mnt/host/` 直接拒绝。业务代码、其他守卫、卷和挂载都没有改。

Windows 宿主 Python 3.11.5（Anaconda）用合成临时文件跑了 `test_bind_mount_isolation.py`。5 项通过，耗时 0.006 秒：`test_actual_containment`、`test_invalid_or_unverified_paths`、`test_symlink_containment`、`test_windows_alias_resolves_actual_file`、`test_windows_mapping`。没有做漏洞复现。

## 环境

EE317。处理器 Intel Core i9-14900KF，24 核、32 线程。Docker 29.8.1 报告 32 个逻辑 CPU，内存 31536971776 字节（约 29.37 GiB）。客户端与服务在同一台机器。压测走隔离网络里的应用地址，不走宿主机端口代理。

Python 3.11.5。MySQL 8.0.46，镜像 `mysql:8.0`，镜像 ID `sha256:7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b`。Redis 7.4.12，镜像 `redis:7-alpine`，镜像 ID `sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe`。RabbitMQ 3.13.7，镜像 ID `sha256:606d8c0d6b3c18d1da9afc53bc7cdb2a8d5486df91b5a9830e9e07626c9ae281`。应用镜像 `eclipse-temurin`，镜像 ID `sha256:d5ba8a33c5ed157816c148ec3010926438430d197cd435324c9ef17fd86df75f`。P0 代码 `50c1161a1de792558b82577b7520551d72c91d63`。JAR `p0-50c1161.jar` 的 SHA-256 是 `71da9fc50c833e1eea4848c5ab48593aaa9c2a1e4972a94f5e8a59536746fd1c`。`load_ids.py` 的 SHA-256 是 `eedc6ce4069429afed9ce95059f1ef8b53785c98625ebc9c841de6e6806467a8`。`compose.yml` 的 SHA-256 是 `d55a8c2af27ec290c6ab0b3756d5b1a05f161debc7d82c885835d4773716f214`。

隔离标签 `p0v.run=ve-p0v-20261212`，compose 项目同名，网络 `ve-p0v2-net`，ID `b3078f76b84563dd360b94262b3ea5be3d8926942d223857d9fff15c0562df06`。库 `voucher_p0v2`，哨兵 `ve-p0v-20261212`，vhost `p0v2`。命名卷是 `ve-p0v2-20261212-mysql`、`ve-p0v2-20261212-redis`、`ve-p0v2-20261212-mq`。回环发布口是 MySQL `127.0.0.1:13327`、Redis `16389`、AMQP `15683`、管理口 `25683`、HTTP `18091`。容器内应用端口是 8081。

S0 时网络成员是 mysql `76bde748551c`、redis `4f65b67b54ff`、mq `4b4398890eafe`、probe `e041a36e7590`、app `e2a8ca16fe8a`。S1 的 `start_app` 把应用换成 `a597bf6f6e62`。S2 的 `start_app` 再换成 `1c8496f9b9889932ab78defbf8fc07fa75dce92c24070f92b914c3ec79e2e5cb`，镜像 ID 未变。身份清单钉的是 mysql、redis、mq、probe 和数据卷，不钉应用容器 ID。Fin 的 `finservice-mysql84` 在 S2 结束后仍是 `4802a63d4c8f1d86e21f43ed70afcbd0633eea0e2b0b7866ffa1e6e18d415be2`，状态 running，端口字符串含 `33306`，网络是它自己的 `finservice-agent_default`。

预检读到的持久化参数：`innodb_flush_log_at_trx_commit=1`，`sync_binlog=1`，InnoDB buffer pool `268435456`，Redis `maxmemory 268435456`，策略 `noeviction`，`PING` 得到 `PONG`。这是运行时变量，不是故障注入验收。六条队列都 durable，预检时消息数为 0。`order.create.queue` 有 4 个消费者。开跑前的通道检查是创建消费者 `ack_required=true`、预取 500，6 条通道 `confirm=true`、未确认 0。启动参数是限流关闭、Hikari 最大连接 10、消费者并发 4、批大小 250、预取 500、`receive-timeout-ms=10`。配置和通道状态都不是故障恢复验收。

正式参数是并发 16、每轮 20 秒、3 轮、库存 1,000,000、16 个桶。热点桶把 80% 库存放在 0 号桶。遵循 `Connection: close`，没有传 `--ignore-conn-close`。容器没有另加 CPU 或内存上限，也没有另设 JVM 堆上限。

## S0 预检

批次 `20261212T010914Z-preflight-169892`。只读预检，退出码 0，`verdict=PASS`。订单、发件箱、消费日志都是 0。哨兵是 `ve-p0v-20261212`。没有启动容器，没有清空队列。当时没有 `SCENE_HOLD`。钉住的 harness、`load_ids.py`、compose 和 P0 JAR 哈希都对上。基线 JAR 本轮不需要，对应钉为 false。

更早一次未打补丁的预检（`20261211T234617Z-preflight-164656`）因 Docker Desktop 把 `init.sql` 记成 `/run/desktop/mnt/host/...` 而拒绝，退出码 3。那次没有 `SCENE_HOLD`。本轮没有为了通过而卸挂载，也没有再改路径写法。

## S1 热点桶

批次 `20261212T010949Z-hot-bucket-p0-c16-72264`。三轮 `verdict=PASS`，进程退出码 0。汇总里 `scene_hold=false`，`protected_all_ok=true`。

成功 QPS 是 `http_cats.success / inject_sec`。端到端落库 TPS 是 `orders_persisted / (inject_sec + drain_sec)`。含核验等待 TPS 把 `drain_verify_sec` 放进分母。`drain_sec` 为 0 且 `drain_orders` 为 0 时，`drain_only_tps` 为空，纯排空不适用。本三轮端到端落库 TPS 因此等于成功 QPS。完整响应 P99 的字段是 `resp_p99_ms`，从写出请求到读完响应体。异常率分母是 `total_requests`，分子 `error_total` 已包含超时、HTTP 错误、无单号成功和未分类 200。三轮分子都是 0。

| 轮 | 请求 | 成功 / 落库 | 成功 QPS | 完整响应 P99 (ms) | 端到端落库 TPS | 含核验等待 TPS | 纯排空 TPS | 核验等待 (s) | error / 请求 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | --- |
| 1 | 119852 | 119852 | 5427.11 | 8.2 | 5427.11 | 2750.68 | 不适用 | 21.49 | 0 / 119852 |
| 2 | 124937 | 124937 | 5679.85 | 7.4 | 5679.85 | 2441.13 | 不适用 | 29.18 | 0 / 124937 |
| 3 | 124395 | 124395 | 5655.44 | 7.3 | 5655.44 | 2437.95 | 不适用 | 29.03 | 0 / 124395 |

三轮缺失确认单、重复确认单、重复用户对、负库存桶、额外订单和不确定响应都是 0。MySQL 库存等于 Redis 库存：第 1 轮 880148，第 2 轮 875063，第 3 轮 875605。Redis 下单集合与库内用户集合逐一相同。0 号桶扣减等于全部订单，其余 15 个桶订单数为 0，16 个桶都守恒。死锁增量是 0。

| 轮 | 注入 (s) | P50 (ms) | 重连 | ready 峰值 | unacked 峰值 | 行锁等待 | 行锁时间 (ms) | 每单事务近似 | MySQL CPU (ms) | 写 IO (MB) | 日志 fsync 增量 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 22.08 | 1.7 | 1191 | 0 | 895 | 485 | 15059 | 0.0054 | 4759.0 | 179.38 | 1649 |
| 2 | 22.00 | 1.6 | 1242 | 0 | 899 | 481 | 14640 | 0.0051 | 4811.7 | 187.87 | 1613 |
| 3 | 22.00 | 1.6 | 1235 | 0 | 849 | 488 | 15825 | 0.0053 | 4728.6 | 184.81 | 1625 |

ready 峰值为 0 时，unacked 峰值仍有在途消息。每单事务近似是 `(Com_commit 增量 − 探针语句) / 落库订单`，含连接池和后台提交。第 1 轮的间接路径证据是 `inconclusive_mq_stats_unavailable`，热点桶门禁不要求它为批处理快路径；第 2、3 轮记为 `batch_fast_path`。三轮结束时 MySQL 连接数是 11，运行线程是 2、3、2。JVM 只采到进程虚拟内存、驻留内存和线程数，没有 GC 直方图。

## S2 换桶

批次 `20261212T013429Z-fallback-p0-c16-165916`。只跑了第 1 轮，标签 `p0-fallback-respect-close-c16-r1`。`verdict=FAIL`，一致性 `mismatch`。脚本创建 `SCENE_HOLD`，原因是 `round failed consistency/gate check`，然后退出码 2。现场文件保留，没有重试。

失败原因同时成立：

- `confirmed_persisted_failed`
- `stock_or_redis_db_set_not_conserved`
- `per_order_bucket_audit_failed`
- `queues_non_empty`：`order.create.queue` ready 61480、unacked 2000、messages 63480
- `drain_capped`：`drain_sec=607.57`，触到 600 秒上限
- `fallback_indirect_path_not_batch=exception_single_fallback_detected`

| 项 | 第 1 轮 |
| --- | ---: |
| 请求 / 成功 | 113480 / 113480 |
| error / 请求 | 0 / 113480 |
| 成功 QPS | 5168.89 |
| 完整响应 P50 / P99 (ms) | 2.1 / 8.2 |
| 端到端落库 TPS | 125.32 |
| 含核验等待 TPS | 125.32 |
| 纯排空 TPS | 127.72（77601 / 607.57 秒，已截断，本轮失败） |
| 注入 / 排空 (s) | 21.95 / 607.57 |
| 注入结束时订单 | 1290 |
| 最终落库订单 | 78891 |
| 排空阶段新增订单 | 77601 |
| 缺失确认单 | 34667 |
| 重复对 / 负桶 / 额外订单 / 不确定响应 | 0 / 0 / 0 / 0 |
| MySQL 库存 / Redis 库存 | 920889 / 886520 |
| 库内用户 / Redis 集合成员 | 79566 / 113480 |
| 只在 Redis 的用户数 / 只在库内的用户数 | 33914 / 0 |
| 0 号桶扣减 | 0 |
| 换桶订单记录 | 79949 |
| 桶审计 | 未通过；非法桶行 0；16 桶整体不守恒 |
| 死锁增量 | 0 |
| 行锁等待 / 时间 (ms) | 51645 / 1372692 |
| 重连 | 1127 |
| ready 峰值 / unacked 峰值 | 110480 / 2000 |
| 提交增量 / 回滚增量 | 51049 / 51468 |
| 每单事务近似 / 每单回滚近似 | 0.6461 / 0.6524 |
| 应用日志逐单回退命中 | 324 |
| MySQL CPU (ms) / 写 IO (MB) / 日志 fsync 增量 | 125769.1 / 1193.08 / 106564 |

Redis 库存等于 1,000,000 减 HTTP 成功数，Redis 侧守恒标志为真。MySQL 库存与落库订单对不上，库侧守恒标志为假，所以总守恒为假。逐单回退日志的原文是批量落库退回逐单处理，`voucherId=1`，`size=250`，`reason=null`。重投递增量观察到 0。结束时 MySQL 连接数 11，运行线程 6。

`hold_scene` 只创建标记，不清队列、不停应用。失败瞬间的队列数写在 `SCENE_HOLD` 和失败 JSON 里。之后创建队列的消费者仍在处理积压；稍后读到的消息数已降到 24480，未确认仍是 2000。没有清空队列，没有重启场景。`SCENE_HOLD` 仍在运行目录。

这轮的 127.72 是截断排空上的观测值，不能写成换桶通过，也不能与 S1 的端到端 TPS 相减后当作倍率。

## 未采集

以下五项在三轮热点桶和这一轮换桶的 `unavailable_metrics` 里相同，表内没有用 0 填充：

- 宿主机 NVMe 的 iostat 队列深度和 await
- 宿主机 CPU 频率、温度和 perf 缓存未命中
- JVM `jstat` / `jcmd` 的 GC 暂停直方图（镜像是 JRE，没有这些工具；`/actuator/prometheus` 也不可达）
- MySQL performance schema 的 SQL digest（隔离 compose 默认未开）
- 应用 actuator Prometheus

网络带宽和 CPU 用户态/内核态拆分也没有专项采样。cgroup 读写字节、MySQL 连接数和运行线程、进程内存与线程数有采样，已列在上表。

## 证据

本分支只放脱敏汇总。订单号和用户号样本已去掉，启动命令里的 `docker top` 和控制台日志没有纳入，因为其中有数据源和消息代理口令。宿主机上的原始批次、失败 JSON 和 `SCENE_HOLD` 保留在 `runs/p0-verify-20261212`，没有整目录推送。

| 推送文件 | 内容 |
| --- | --- |
| `evidence/patch.json` | 补丁提交、前后哈希、5 项回归 |
| `evidence/hardware.json` | 处理器、Docker、Python |
| `evidence/s0-preflight.json` | S0 预检原文，无口令 |
| `evidence/s1-hot-bucket-rounds.json` | S1 三轮计数字段 |
| `evidence/s2-fallback-r1-fail.json` | S2 第 1 轮失败计数字段 |
| `evidence/scene-hold.json` | 失败瞬间的保留标记 |
