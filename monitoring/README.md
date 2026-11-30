# Voucher Engine observability（本地隔离环境）

目标：用现成监控组件代替手动循环快照。监控配置与 Grafana dashboard JSON 入 Git，统一审查、部署、复现。不连接付费 AI 服务，也不把本地数据发到外部 AI。

## 结构与边界

Windows / IntelliJ 启动 Java：Spring Boot Actuator + Micrometer，observability profile 在 8082 暴露 health、metrics、prometheus。
RabbitMQ 3.13 自带 prometheus plugin，仅采集指定 queue 指标；MySQL exporter 使用独立只读账号。
Prometheus 5 秒抓取，Grafana 自动加载 dashboard，默认显示最近 15 分钟。监控使用独立 Compose project ve-observability，加入已有业务容器网络，不重建 MySQL/Redis/MQ。

本版本新增两个低基数进程计数器：
- voucher_seckill_accepted_total：异步抢券业务返回成功的服务端路径，非 HTTP 客户端收到响应或 broker confirm。
- voucher_orders_committed_total：新异步订单在事务 afterCompletion(STATUS_COMMITTED) 中计数，排除幂等跳过、换桶回滚；即使 afterCommit 发送超时消息抛异常仍应执行 afterCompletion。注意 JVM 崩溃、重启和抓取间隔会影响计数，不能替代 DB 对账。同步 /seckill-db 不在统计范围内。
- HTTP P99 是 Spring MVC 服务端计时直方图近似值，非压测客户端 TTFB/总延迟。2xx 不是业务成功。429 是拒绝、5xx 是服务异常。
- MySQL 监控是实例级的。具体 SQL、行锁对象仍需 performance_schema / sys.innodb_lock_waits；MySQL CPU、Redis 细粒度时延、日志/链路/线程栈本次未接入。
- 采集有开销，不要在旧 A/B 正在执行时安装、启动或修改配置。正式基准应固定监控开关、间隔及环境，不能直接与未开启监控的历史压测混比。

## 本地安装（A/B 完成后）

1. 使用该监控分支独立 worktree，保留现有工作树及应用配置。原 Docker Compose 的 ve-mysql、ve-mq、ve-redis 已启动即可。不要从不同目录再次启动原 compose（可能发生容器名冲突）。
2. IntelliJ 重新加载 Maven，启动 VoucherEngineApplication，Active profiles 填 observability；或增加 VM 参数 -Dspring.profiles.active=observability。先停止已有 8081 业务 JVM；不要同时跑两实例。访问 http://localhost:8082/actuator/prometheus 验证。若端口冲突，先停止占用者或同步修改 profile 与 Prometheus target。
3. 在自己的本地隔离 MySQL 创建专用监控账号（勿使用 root 作为 exporter 凭据）。官方 exporter 示例权限如下；这里仅用于本地实验，SELECT ON *.* 可读取实例所有库，生产环境应收窄权限与来源并使用凭据管理。

    CREATE USER 've_monitor'@'%' IDENTIFIED BY '<自己设置的本地密码>' WITH MAX_USER_CONNECTIONS 3;
    GRANT PROCESS, REPLICATION CLIENT, SELECT ON *.* TO 've_monitor'@'%';

   如果账号已存在，先核对，不直接覆盖。复制 monitoring/mysql-exporter.cnf.example 为 monitoring/mysql-exporter.cnf，填入对应密码；该真实文件已被 Git 忽略，禁止提交。Windows 文件权限应限制给本机用户及 Docker 所需权限。
4. 在仓库根目录运行 .\monitoring\start.ps1 （PowerShell）。它检查已有容器共享网络、启用 rabbitmq_prometheus 插件、启动独立监控项目。若网络不唯一，按提示设置 VE_DOCKER_NETWORK。若脚本策略限制执行，使用当前 PowerShell 进程的临时 Bypass（不修改系统策略）或按脚本内命令手动执行。RabbitMQ 插件启用后无需重建容器，但会增加采集开销。
5. 浏览 http://127.0.0.1:9090/targets：voucher-app、rabbitmq-queues、mysql 应为 UP，并在 Prometheus 查询 mysql_up 确认为 1。Grafana http://127.0.0.1:3001/：首次 admin/admin 登录后修改密码（仅本机）。打开 Dashboards -> Voucher Engine -> 秒杀排障总览。端口可通过 VE_GRAFANA_PORT / VE_PROMETHEUS_PORT 调整。
6. 默认端口绑定仅限本机（Grafana、Prometheus）。Java management 8082 必须能被 Docker Desktop 的 host.docker.internal 访问，可能需要本机防火墙放行 Docker 私网；不得向公网或其他不可信主机开放。不要把该 local profile 用于生产部署。

停止监控（保留历史数据，不停止业务容器）：
在已有的启动终端中执行 docker compose -p ve-observability -f monitoring/compose.yml down，确保 VE_DOCKER_NETWORK 已设置为相同网络（start.ps1 会在当前 PowerShell 进程设置）。
不要加 -v；不要停止/清空业务库、业务队列。RabbitMQ metrics 插件可在确认没有其他使用者后按需禁用。

## 如何看（按同一时间窗对齐）

| 现象 | 第一眼 | 第二眼 | 定位工具 |
|---|---|---|---|
| 入口受理 > 异步落库 | 下单 Ready/Total 持续增长吗 | Hikari Pending、MySQL 行锁、消费者数 | JFR / SQL digest |
| P99 上涨 | HTTP 状态分类（2xx/429/5xx） | CPU、GC、Tomcat、连接池；成功路径还要看 Redis/MQ | 阶段计时、JFR |
| 连接池满 | Active 贴 Max、Pending 上涨、Acquire P99 | MySQL 行锁或外部调用是否延长持有；确认回调也会借连接 | JFR borrow 栈 |
| MySQL 热点 | 行锁等待增长、落库速率下降 | CPU 与活跃连接对照 | performance_schema digest、sys.innodb_lock_waits |
| 429 上升 | 是否超过限流配置 | 受理/落库/积压是否健康 | 请求分类；429 不自动等于故障 |
| 5xx / 超时 | 采集状态、HTTP 分类 | 重试队列、日志、池超时 | 业务日志，traceId |

## 本地验收（尚未运行）

- mvn test（记录完整输出），Compose config --quiet，promtool check config /etc/prometheus/prometheus.yml。
- Prometheus targets 三个 UP 且 mysql_up=1；校对实际 metric 名/标签，确认每个 panel PromQL 可查询，不把 No data 当 0。
- 独立测试库、唯一用户 ID、库存充足，用受控新订单检查 committed counter 增量与 DB 已提交订单增量一致；受理与成功落库区分；再用重复订单、库存不足等测试不误计 committed。
- 观测正常负载和受控过载曲线，核对 RabbitMQ Ready/Unacked 与管理台、Hikari active/pending 与 Actuator、行锁计数与 SHOW GLOBAL STATUS。
- 截图保存为测试证据，说明时间窗、采集间隔、版本。不要把监控示意图当作实测。
- 不自动添加告警阈值、Loki/Tempo、Redis exporter、Grafana MCP。阈值应基于业务目标和实测，后续按需加入。

官方参考：
- https://docs.spring.io/spring-boot/docs/3.2.x/reference/html/actuator.html
- https://grafana.com/docs/grafana/latest/as-code/
- https://grafana.com/docs/grafana/latest/administration/provisioning/
- https://www.rabbitmq.com/docs/3.13/prometheus
- https://github.com/prometheus/mysqld_exporter
- https://sre.google/sre-book/monitoring-distributed-systems/
