# Voucher P0 故障栈 S0 脱敏预检

固定树 `f6ed03e0116ea4ce0baf5d4c2e671ab1158a0606`。业务提交 `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`。JAR SHA-256 `6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8`。离线 11/11 未重跑。

EE317。Intel Core i9-14900KF，24 核、32 线程。Docker 29.8.1，32 个逻辑 CPU，内存 31536971776 字节。开跑前 Fin CPU 2.72%，comfy 0.11%，没有容器达到 15%。

全新栈 `ve-p0v-fault-20261212`，网络 `ve-p0vfault-net`。MySQL `6fd9ce5c6eba812a227c865ee09707e4ceb7c115045314509fdc96ac5262e91b`，Redis `76bdb0a5e62af9f6444b732739ad1dfe6e61abcd78690361d3ecb2c2632e3614`，RabbitMQ `883a2f88e4e380e565e95d4b680c1da1850057dca40cd4a843b3af30824bea87`，探针 `862f8edf418d73b82ce8b54ede5aa71493a5805b2a5f6e288e43fcdd2976b866`。卷是 `ve-p0v-fault-20261212-mysql/redis/mq`。库 `voucher_p0vfault`，哨兵 `ve-p0v-fault-20261212`，vhost 只有 `p0vfault`。回环口 MySQL `13437`、Redis `16439`、AMQP `15733`、管理口 `25733`、HTTP `18121`。

双 1，buffer pool `268435456`。创建队列 4 个消费者、消息 0、手动 ACK。6 条通道 `confirm=true`，其中 4 条预取 500、2 条预取 250。应用日志连的是本栈 Redis `172.30.0.5:6379` 和 `amqp://p0vfault@172.30.0.3:5672/p0vfault`。Fin 仍是 `4802a63d4c8f1d86e21f43ed70afcbd0633eea0e2b0b7866ffa1e6e18d415be2`，不在该网络。旧栈、S2 栈、诊断栈和回归依赖栈也不在该网络。

## S0

批次 `20261212T061930Z-preflight-172244`。退出码 0，`verdict=PASS`。订单、发件箱、消费日志都是 0。六条队列 durable 且消息为 0。钉住的 harness `b73841664de27a6fed23eb57180e02a4d87db8b0f50b83d8d1d7e4fec63cba02`、故障脚本 `a596164ee1223e44a0392d03fd9ac3ed312b6c6cddff2b2c8306e0c5864ed16f`、`load_ids.py` `a615f5b2060ec2d91407dbefa3462722b47d01e2866042bf3eb5671acb2fef16`、compose `9127d81d60f0904e86e6ed7897302f634499d91967f8c71a757ad484422d83aa` 和 JAR 都匹配。当时没有 `SCENE_HOLD`。

S4a 于 `2026-12-12T06:20:13Z` 按清单开始。后续场景结果另记。
