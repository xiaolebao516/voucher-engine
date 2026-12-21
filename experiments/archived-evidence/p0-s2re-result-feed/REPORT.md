# Voucher P0 新栈换桶脱敏报告

记录范围是 2026-12-12 在独立合成栈 `ve-p0v-s2re-20261212` 上的 S0 预检和原口径 S2 换桶。业务回归没有重跑。热点桶、故障注入、普通下单和连接 A/B 没有重跑。旧栈 `SCENE_HOLD` 保持原文件，mtime `2026-12-12T01:52:19Z`。

S0 通过。S2 第 1 轮按未放宽门禁失败，脚本写下新目录的 `SCENE_HOLD` 后退出码 2。第 2 轮和第 3 轮没有开始，也没有重跑。

## 审查与制品

业务提交 `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`，父提交 `a0fb0b6c2e8997cef38b185990a48c0732672ad1`。Maven 父工程 `spring-boot-starter-parent` `3.2.5`，本工程版本 `1.0.0`。

绑定审查提交 `408ec9942767c07d1b67984743984701fd2aafc2` 已静态放行。后续 `307c472c1cb8ef18b7741fb1c8c557c3ffe5f04b` 的父提交就是它，diff 只有 `test_s2re_binding.py`。运行 JAR 仍是已构建的 `p0-a3f5c490.jar`，SHA-256 `6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8`，58496653 字节。容器内 `sha256sum` 与该值一致。

重绑定 harness SHA-256 `b7b18f91196d29324d4da6f92b3fbd56fbd8ec59cf31edd1fb6ffc07bf0d3cb3`。`load_ids.py` SHA-256 `edd634dbee933a7db14d780d6fc272ef4f66a2c1ef6b46da2a0d0977770b918f`。`compose.yml` SHA-256 `f321acda37a00bda33e3843620e300ec20860fd44b834b23d1bbdf5f03c3ad66`。

## 身份

EE317。Intel Core i9-14900KF，24 核、32 线程。Docker 29.8.1，32 个逻辑 CPU，内存 31536971776 字节。Python 3.11.5。MySQL 8.0.46，镜像 `mysql:8.0`，镜像 ID `sha256:7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b`。Redis 7.4.12，镜像 ID `sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe`。RabbitMQ 3.13.7，镜像 ID `sha256:606d8c0d6b3c18d1da9afc53bc7cdb2a8d5486df91b5a9830e9e07626c9ae281`。应用镜像 `eclipse-temurin:17-jre`，镜像 ID `sha256:d5ba8a33c5ed157816c148ec3010926438430d197cd435324c9ef17fd86df75f`。探针镜像 ID `sha256:2f17fc044b579bab302c2e8054d3a686e2cb9a83de48e70534b94cd8ebbe06a9`。

| 对象 | 实际值 |
| --- | --- |
| 运行标签 | `p0v.run=ve-p0v-s2re-20261212` |
| 网络 | `ve-p0vs2re-net` `8c41ee71d0876d1c6bb0c5aa0f32ef471e869a6c568d8e2334a2eec10949f6f3` |
| MySQL | `12f33117e722ea3ca145a8729594fef5746ffbf10f1159d3f356e1560c8d3173`，卷 `ve-p0v-s2re-20261212-mysql` |
| Redis | `22b4243aa46c2494af860d9da572f53e3ed5d383cd3d60ee81f904593ae3ddcc`，卷 `ve-p0v-s2re-20261212-redis` |
| RabbitMQ | `9e8e2226c6067b8e825b581ee3ad3709f91bf689fb109e9c99c4322052e73ce5`，卷 `ve-p0v-s2re-20261212-mq`，vhost `p0vs2re` |
| 探针 | `3b80c64f755d3e223f7b4f13f69f7935c1c24f152b33465406c784816cfce439` |
| 库 / 哨兵 | `voucher_p0vs2re` / `ve-p0v-s2re-20261212` |
| 回环口 | MySQL `13427`，Redis `16429`，AMQP `15723`，管理口 `25723`，HTTP `18111` |
| S2 应用 | `3d574453274d`，只在 `ve-p0vs2re-net` |

S0 前应用是 `656a85aa4748`，只为声明空队列。S2 的 `start_app` 换成 `3d574453274d`。启动日志里的 Redis 地址是 `redis/172.29.0.2:6379`，RabbitMQ 是 `rabbitmq:5672` 与 `amqp://p0vs2re@172.29.0.3:5672/p0vs2re`。日志里没有 `127.0.0.1:3307`、`voucher_engine`、`33306`、`finservice` 或 `ve-p0v2-`。

Fin `finservice-mysql84` 仍是 `4802a63d4c8f1d86e21f43ed70afcbd0633eea0e2b0b7866ffa1e6e18d415be2`，running，端口含 `33306`，网络 `finservice-agent_default`。旧栈 mysql `76bde748551c` 与 app `1c8496f9b988` 仍在 `ve-p0v2-net`。诊断栈和回归依赖栈各自留在原网络。新网络成员只有 `ve-p0vs2re-mysql`、`redis`、`mq`、`probe`、`app`。

预检读到双 1、InnoDB buffer pool `268435456`、Redis `268435456` / `noeviction`。启动参数是限流关闭、Hikari 10、消费者 4、批大小 250、预取 500、`receive-timeout-ms=10`。正式命令是 `fallback p0 16 3 20`，没有 `--ignore-conn-close`。库存 1,000,000，16 桶，0 号桶库存 0。每轮排空上限 600 秒。

## S0

批次 `20261212T041304Z-preflight-119168`。退出码 0，`verdict=PASS`。订单、发件箱、消费日志都是 0。`order.create.queue` durable，消息 0，4 个消费者。钉住的 harness、`load_ids.py`、compose 和 P0 JAR 都匹配。基线 JAR 本轮不需要。S2 批次内再次预检也是 `PASS`，同一 JAR 哈希。

## S2 第 1 轮

实际开始 `2026-12-12T04:14:00Z`，进程结束 `2026-12-12T04:22:13Z`。批次 `20261212T041400Z-fallback-p0-c16-133216`，标签 `p0-fallback-respect-close-c16-r1`。`verdict=FAIL`，一致性 `mismatch`，退出码 2。

唯一失败原因：`fallback_indirect_path_not_batch=inconclusive_mq_stats_unavailable`。RabbitMQ `message_stats` 不足以证明重投递增量为 0，状态是 `unavailable_insufficient_stats`。门禁规定统计不足不能当成通过。应用日志单笔回退命中 0，ERROR 0，WARN 0。每单提交近似 0.0047，每单回滚近似 0.0047。

| 项 | 第 1 轮 |
| --- | ---: |
| 请求 / 成功 | 114351 / 114351 |
| error / 请求 | 0 / 114351 |
| 成功 QPS | 5146.37 |
| 完整响应 P50 / P99 (ms) | 1.9 / 8.5 |
| 注入 (s) | 22.22 |
| 排空 (s) / 排空订单 | 0 / 0 |
| 纯排空 TPS | 不适用 |
| 端到端落库 TPS | 5146.37 |
| 含核验等待 TPS | 2215.28 |
| 核验等待 (s) | 29.4 |
| ready 峰值 / unacked 峰值 | 0 / 987 |
| 落库订单 | 114351 |
| 换桶订单 | 114351 |
| 0 号桶命中 | 0 |
| MySQL 库存 / Redis 库存 | 885649 / 885649 |

114351 笔在注入结束时已经落库，所以 `drain_sec` 为 0、`drain_only_tps` 为空，纯排空不适用，端到端落库 TPS 等于成功 QPS。结束后六条队列消息数为 0，创建队列仍有 4 个消费者。没有触到 600 秒上限。

对账：确认单 114351，唯一确认单 114351，缺失 0，额外 0，重复用户对 0，负库存 0，不确定响应 0。Redis 下单集合与库内用户集合逐一相同。16 个桶都守恒。0 号桶始终为 0。扣减发生在 1 号桶 66667 和 2 号桶 47684，其余桶订单数为 0。死锁增量 0。行锁等待 750，行锁时间 24848 ms。MySQL CPU 7811.3 ms，结束时连接 11、运行线程 2，写 IO 237.42 MB，日志 fsync 增量 2110。Redis 命令增量 574297，驱逐 0。JVM 只采到虚拟内存 26813320 kB、驻留 944580 kB、线程 386。

未采集：宿主机 NVMe 队列深度和 await、CPU 频率与缓存未命中、JVM GC 直方图、MySQL performance_schema SQL digest、actuator prometheus。

新目录 `SCENE_HOLD` 保留。旧 HOLD、Fin、热点场景和故障注入都没有改。
