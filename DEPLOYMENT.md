# RippleMQ 生产部署与运维调优指南

本指南基于 RippleMQ 0.2.0 的架构约束与第 15–16 阶段实测基线编写，适用于准备在生产或试点环境中部署 RippleMQ 的研发与运维团队。

---

## 压测前先隔离数据

推荐执行 `bash bench.sh --mode=soak --soak-seconds=60`。脚本重新构建压测包，在临时 PostgreSQL 库启用清理，结束后移除临时库。脚本固定使用本地临时库连接参数。

直接运行压测 JAR 时请使用独占的空白测试库。已有主题会导致启动失败。SQLite 每次新建文件，指定的路径已存在时拒绝运行。所有模式默认关闭全库清理，环境变量 `RIPPLE_BENCH_PURGE` 不再生效。

仅在可丢弃的专用测试库显式使用 `--purge=true`。JDBC 还要求预先在该库创建空标记表 `CREATE TABLE ripple_benchmark_disposable (id INT)`。标记表用于防止误操作，不能隔离同时写入的业务数据。关闭清理时会保留历史数据，浸泡测试仍检查待处理和死信数量，跳过全库清空断言。

普通压测的每个并发阶段最多等待 30 分钟，消费连续 60 秒没有 ACK 会报错。中断不能保证立即终止阻塞中的 JDBC 调用，应同时配置驱动超时。浸泡测试在处理成功时按序号核对普通消息和顺序消息，按键检查顺序。重复成功、缺号及未补齐的序号跨度达到 65,536 时均判为失败。注入故障产生的失败尝试不计为成功。

## 1. 存储选型与适用边界

| 存储引擎 | 定位与推荐场景 | 实测参考（单机本机压测） | 注意事项 |
|---|---|---|---|
| **PostgreSQL 17（默认）** | 生产主力；支持共享业务库本地事务、`FOR UPDATE SKIP LOCKED` 无锁认领、`LISTEN/NOTIFY` 唤醒与部分索引跳过死信 | 批量写 10万～11.7万 msg/s；批量消费 ~2万～3万 msg/s；20万积压 10.2s 清空；开启 `LISTEN` 后 Request-Reply ~210 req/s（p99 < 6ms） | 高频更新表建议调优 `autovacuum`；开启 `ripple.notifications=true` 需为每个应用实例额外预留 1 条长连接 |
| **MySQL 8.4 + 可选 Redis** | 已有 MySQL 8.4 生态；无序发送使用 `FOR SHARE` 并发写入，可选 Redis 提供跨实例唤醒与清理互斥 | 仅在 CI/独立 MySQL 8.4 环境验证，上线前须用 `ripple-benchmark` 按真实实例测算 | 顺序消息写入仍按主题加排他锁保证序位可见性，高并发顺序主题请拆分主题或改用 PostgreSQL |
| **SQLite（文件模式）** | 本地开发、演示、单机边缘/低并发工具 | 批量写 ~2.2万 msg/s；消费 ~2,300 msg/s | 写操作串行化，不加入外层业务事务，不支持多机共享集群消费 |

> [!WARNING]
> **顺序消息边界**：顺序消息在认领阶段通过 `NOT EXISTS (... seq < m.seq)` 校验队头。当“活跃顺序键数量多、单键队列浅”时表现良好；但**单个顺序键积压上千条以上时，消费吞吐会明显下降**（2,000 条 / 16 键本机实测约 1,160 msg/s）。业务侧应合理分散 `orderKey` 粒度，避免热点单键长积压。

---

## 2. 连接池与并发配比公式

RippleMQ 与业务共用数据源时，**必须保护业务连接不被消息轮询或积压打满**。建议按以下公式规划单个应用实例的 HikariCP 与流控参数：

```text
所需最小连接数 = 业务峰值并发连接
              + ripple.flow.max-storage-in-flight（或全局 max-in-flight）
              + (ripple.notifications ? 1 : 0)          // PG LISTEN 专用长连接
              + (存在 TransactionChecker ? 1 : 0)       // 半事务回查连接
              + 1                                        // 心跳/积压采样/purge 维护余量
```

推荐在共享业务库场景中同时开启连接池预留保护与写熔断：

```yaml
spring:
  datasource:
    hikari:
      maximum-pool-size: 24
      connection-timeout: 3000

ripple:
  notifications: true
  max-in-flight: 8                # 所有自动监听器共享处理槽位
  idle-poll-millis: 200           # 开启 LISTEN 时可适当放宽至 500~1000ms 降低空轮询
  retention-seconds: 604800       # 7 天保留期，建议仅在一个管理/定时实例上开启
  purge-interval-seconds: 60
  flow:
    max-storage-in-flight: 8      # 限制新写入与新认领并发数（不影响 ACK/续租/回滚）
    reserve-connections: 6        # 始终为业务查询和消息 ACK 预留至少 6 条连接
    max-backlog: 100000           # 单主题最大积压保护（250ms 采样缓存 + 本地增量预估）
    failure-threshold: 5          # 连续存储故障 5 次后熔断
    cooldown-millis: 5000         # 5 秒后单次探测恢复
  metrics:
    backlog-enabled: true
    interval-millis: 15000
```

---

## 3. 数据保留、清理与表体积治理

1. **分批清理策略**：PostgreSQL 与 MySQL 的 `purge()` 均按每批 `5,000` 行分事务删除（PG 使用 `FOR UPDATE SKIP LOCKED` 避免多实例并发清理冲突）。仍建议仅在单一运维节点或低峰窗口开启 `ripple.retention-seconds > 0`。
2. **PostgreSQL `autovacuum` 调优**：`ripple.delivery` 与 `ripple.replies` 属于高频插入/更新/删除的瞬态表，建议单独降低其清理阈值以防止死元组膨胀：
   ```sql
   ALTER TABLE ripple.delivery SET (autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
   ALTER TABLE ripple.replies  SET (autovacuum_vacuum_scale_factor = 0.05, autovacuum_analyze_scale_factor = 0.05);
   ```
3. **半事务表 `message_tx` 终态记录**：`COMMITTED` 与 `ROLLED_BACK` 终态会自动清空正文、消息头和顺序键，仅保留极小元数据行以遵守“历史清理后重复提交仍返回原 ID”的幂等契约。若业务每年产生千万级半事务，可在确认无重复提交窗口后由 DBA 按 `prepared_at` 定期归档清理终态行。
4. **消费幂等键清理**：`consumer_dedup` 仅在原消息历史已被 `purge` 且 `recorded_at` 早于清理截止时间时删除。务必保持合理保留期，避免无限累积。

---

## 4. 监控告警与运维排障 SOP

引入 `spring-boot-starter-actuator` 与 `micrometer-registry-prometheus`，并加载 [monitoring/ripple.rules.yml](monitoring/ripple.rules.yml)。

| 故障现象 / 告警 | 排查与处置步骤 |
|---|---|
| **消费积压持续上涨** (`ripple_backlog{state="pending"}`) | 1. 在 `ripple-console` 检查目标组活跃实例与心跳；<br>2. 排查消费耗时 `ripple_delivery_seconds` 是否升高或出现下游慢依赖；<br>3. 检查是否触发 `ripple_flow_deferred` 或 `ripple_flow_circuit{operation="claim"}=1`；<br>4. 若数据库仍有余量，通过 `broker.resize(topic, group, n)` 临时扩容消费并发度。 |
| **死信增长** (`ripple_backlog{state="dead"}`) | 1. 通过控制台或 `storage.deadLetters()` + `storage.failure(id, group)` 定位异常原因；<br>2. 修复下游缺陷并确认消费逻辑幂等；<br>3. 若为顺序组且启用了 `SKIP`，确认同键无在途租约后，在控制台（需开启 `RIPPLE_CONSOLE_WRITABLE=true`）或调用 `storage.redrive(id, group)` 重投。 |
| **半事务回查耗尽** (`ripple_transaction_exhausted > 0`) | 1. 核对应用是否注册了对应主题的 `TransactionChecker` Bean；<br>2. 检查外部业务系统终态查询接口是否异常或超时；<br>3. 在控制台（需独立开启 `RIPPLE_CONSOLE_DECISIONS=true`）核实业务真实结果后，人工执行提交、回滚或恢复回查额度。 |
| **数据库重启 / 闪断 / 主从切换** | 1. 断连期间 `ripple_flow_circuit` 熔断保护应用线程不雪崩；<br>2. 数据库恢复后，经过 `cooldown-millis` 探测成功即自动解除熔断；<br>3. PG `LISTEN ripple_ready` 线程会在约 5 秒退避后自动重连（期间由轮询兜底）；<br>4. 核查 HikariCP 连接数归位及积压是否自动消化完毕。 |

---

## 5. 上线前验证清单

- [ ] 使用目标生产同规格数据库执行完整建表脚本（或增量升级脚本），验证账号权限。
- [ ] 使用 `ripple-benchmark` 按真实消息大小、顺序键基数与消费组数跑完稳态压测与 `--mode=soak` 浸泡测试，确认连接池无等待、表行数在 `purge` 后收敛。
- [ ] 核对 Prometheus 指标抓取正常，且多实例聚合 `ripple_backlog` 时使用 `max` 而非 `sum`。
- [ ] 在独立测试环境演练一次数据库重启与死信重投流程。

---

## 6. 启动期 Schema 预检与制品引入

- **Schema 启动预检**：`ripple.storage.verify-schema` 默认为 `true`。PostgreSQL 与 MySQL 启动时会自动核对所需的表、列、视图、函数与核心索引；若存在缺失会立即启动失败并打印具体缺失项及对应 SQL 脚本路径。若现场数据库账号受限或需临时跳过，可显式设置 `ripple.storage.verify-schema=false`。
- **GitHub Packages 发布与引入**：推送 `v*`（非 `-jre8`）Tag 会触发 [.github/workflows/release.yml](.github/workflows/release.yml) 完成全量验证并发布至 GitHub Packages（`https://maven.pkg.github.com/MokongZ/ripple`），内部项目配置 Maven `settings.xml` 鉴权后即可直接通过 `ripple-bom` 引入对应版本。
