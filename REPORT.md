# Voucher P0 fault2 复测停在权限门

固定清单 `f1bf8997f7418f17bd27278b2645b7d4dbd3966a`。业务提交 `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`。JAR 仍是 `6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8`。首轮 INVALID 报告 `a39732d` 未改。`ve-p0v-fault-20261212` 的 `order.create.queue` 仍是 ready 200、messages 200、publish 200、consumers 0。

## 离线三套

在 `f3acf48d` 加 `3e63eb59` 的基准副本上，按序 `git apply` 了 `p0-fault2-binding.patch` 和 `p0-fault-s4a-seed-wait.patch`。

- `test_fault2_binding` 7/7，退出码 0
- `test_s4a_seed_wait` 2/2，退出码 0
- `test_bind_mount_isolation` 5/5，退出码 0，包含真实 Windows 路径用例

日志里的 `REFUSED` 是用例要求的拒绝路径。固定 `init.fault2.sql` SHA-256 为 `6e903e0dfd09de9bb9992531415ae8a3087a4691908d9825adfd555a626dcb24`，与清单一致。

## 端口与负载

`127.0.0.1:18131` 和 `127.0.0.1:25743` 没有监听。EE317 上相关容器 CPU 最高约 2.68%，Fin 约 0.53%，没有容器达到 15%。`ve-p0vfault2-*` 容器、网络和卷都不存在。旧栈、S2、诊断栈、回归依赖栈和 Fin 都还在原网络上。

## 权限不等价，未建栈

五台合成 MySQL 上，除系统账号外只有 `root`@`%` 和 `root`@`localhost`。授权范围是全局 `*.*`，含 `PROCESS`、`SUPER`、`SYSTEM_VARIABLES_ADMIN`，并带 `GRANT OPTION`。没有已存在的非 root 专用账号可以对照。

固定模板要求由 `MYSQL_USER` 初始化新库。官方镜像会为这个新账号执行一条仅覆盖 `voucher_p0vfault2` 的新 `GRANT`。该范围没有 `PROCESS` 和 `SYSTEM_VARIABLES_ADMIN`，而正式预检要读 `information_schema.INNODB_METRICS`，后续测量还要 `SET GLOBAL innodb_monitor_enable`。这和现有 root 授权不是同一主体，也不是同一范围。

没有执行 `GRANT`，没有创建 `ve-p0v-fault2-20261212`，没有启动应用，没有跑 S0 或 S4a–S6c。
