# RippleMQ 架构设计与核心取舍

[返回中文首页](../README.zh-CN.md) · [English Architecture](../ARCHITECTURE.md) · [完整使用手册](USER_GUIDE.zh-CN.md) · [生产部署与运维指南](../DEPLOYMENT.md)

---

## 1. 设计初衷：为什么做“无独立 Broker、基于关系型数据库的嵌入式消息队列”？

在很多 Spring Boot 业务系统中——**特别是小型私有化交付项目，客户往往只提供极少数服务器、CPU 与内存资源都很有限**——事件驱动与异步解耦经常面临一个很现实的尴尬区间：

- **单纯使用 `Spring Events` 不够用**：虽然轻量，但在多实例协作、进程重启不丢数据、顺序消费、延时调度以及关键业务需要**可记录、可追溯、可重试**的场景下力不从心；
- **直接引入成熟的独立 MQ（`Kafka` / `RocketMQ` / `RabbitMQ`）又太重**：不仅带来额外的集群部署、监控与运维负担，为了保证业务写库与发消息一致，往往还要再手写一套本地消息表（Transactional Outbox）。

因此最务实的折中方案，就是**直接基于业务现有的关系型数据库来实现消息队列能力**：
1. **覆盖绝大多数常规场景**：统一承载**同步事件、异步事件、普通消息、顺序消息、延时消息**，以一个嵌入式 Jar 包接入，无需独立 Broker 或额外中间件（主力 **PostgreSQL 17**，可选 **MySQL 8.4 + 可选 Redis 唤醒**，单机/本地可选 **SQLite**）；
2. **关键场景可记录、可追溯、可重试**：消息正文与投递轨迹持久化落库（支持按业务 Key / TraceId 检索与历史回放）、失败自动退避重试、超限进入死信并支持人工重投；
3. **原生共享业务事务**：在 `@Transactional` 中直接发消息，复用同一个 JDBC 连接同提交同回滚，消除双写不一致；
4. **克制的不做清单**：不引入独立 NameServer、网络代理层或自研文件存储引擎，不与 Kafka 争夺超大规模日志流市场。

---

## 2. 模块分层与架构约束

全仓 18 个 Maven 子模块由 `ArchitectureTest` 在构建期强制校验依赖边界（核心层与存储公共层零 Spring 依赖、各存储插件严禁互引），并由 `release/check_api.py` 基于 `javap` 守护公开 SDK 的二进制向后兼容性：

```mermaid
flowchart TD
    subgraph App["宿主 Spring Boot / Java 业务进程"]
        Spring["ripple-spring & starters<br/>(@RippleListener, Outbox, 自动装配, Micrometer 指标)"]
        Client["ripple-client<br/>(SimpleProducer / SimpleConsumer 兼容接口)"]
        Core["ripple-core<br/>(DefaultBroker, FlowControl 流控熔断, RippleTemplate, RippleWorker)"]
        SPI["ripple-spi & ripple-api<br/>(StorageEngine, StorageProvider, Message, RippleFailure 错误码)"]
    end

    subgraph Plugins["可插拔存储引擎 (ServiceLoader + TCK 契约验证)"]
        JDBC["ripple-storage-jdbc<br/>(公共 SQL 投影、去重、顺序游标、半事务管理)"]
        PG["ripple-storage-postgresql<br/>(SKIP LOCKED 无锁认领, LISTEN/NOTIFY, 咨询锁)"]
        MY["ripple-storage-mysql + ripple-redis<br/>(InnoDB 存储 + 可选 Redis Pub/Sub 跨实例唤醒)"]
        SQ["ripple-storage-file<br/>(SQLite v9 自动版本迁移单机引擎)"]
    end

    Ops["ripple-console (127.0.0.1 独立管理控制台)"]

    Spring --> Client --> Core --> SPI
    PG --> JDBC --> SPI
    MY --> JDBC
    SQ --> JDBC
    Ops --> PG
    Ops --> MY
    Ops --> SQ
```

---

## 3. 核心工程决策与踩坑复盘

### 3.1 正交消息属性模型（而非互斥队列类型）

许多早期消息框架把“普通消息、顺序消息、延时消息、事务消息”设计成互斥枚举甚至多套独立表。RippleMQ 将它们建模为不可变 `Message` 记录上的**正交属性**：
- `orderKey`：同主题同键串行屏障；
- `deliverAt`：最早可见时间（与失败重试退避共享 `delivery.available` 调度列，无需 Quartz 或 Redis ZSet）；
- `businessKey`：发送端幂等去重键；
- `prepare / commit / rollback`：外层半事务生命周期包装。

因此业务可以自然组合出**「半事务 + 延时 + 按订单号顺序投递」**的消息，而核心认领路径仍保持单一 SQL 契约。

### 3.2 `SKIP LOCKED` 无锁并发认领与租约 Fencing（防脑裂确认）

分布式消费最经典的陷阱是：消费者 A 拿到消息后发生长 GC 或网络卡顿导致租约过期，消费者 B 接管消息后，恢复过来的消费者 A 误把消费者 B 的在途租约提前 `ACK` 掉。

```mermaid
sequenceDiagram
    participant C1 as 消费者 A
    participant DB as PostgreSQL / MySQL
    participant C2 as 消费者 B

    C1->>DB: claimBatch (FOR UPDATE SKIP LOCKED)<br/>分配 lease = UUID_1, available = now + 30s
    DB-->>C1: Delivery (id, lease = UUID_1, attempt = 1)
    Note over C1: 发生超过 30s 的长 GC / 线程卡顿
    C2->>DB: claimBatch (available <= now)<br/>分配新 lease = UUID_2, available = now + 30s
    DB-->>C2: Delivery (id, lease = UUID_2, attempt = 2)
    C1->>DB: ack(id, lease = UUID_1)
    DB-->>C1: 更新行数 = 0（租约不匹配被 Fencing 拒绝）
    Note over C1: 自动回滚本地幂等业务事务！
    C2->>DB: 业务写入 + consumer_dedup + ack(id, lease = UUID_2)
    DB-->>C2: 同事务原子提交（业务结果精确一次）
```

- **每次认领生成全新 `lease` UUID**，所有状态变更（`ack`、`renew`、`retry`、`deadLetter`）均携带 `WHERE id=? AND grp=? AND lease=? AND available > clock_timestamp()`。
- 当消费端开启 `idempotent = true` 时，**幂等键登记、业务表写入与 `ack` 处于同一个 Spring JDBC 事务内**：一旦 `ack` 因租约过期返回 `false`，整个业务写入自动回滚。

### 3.3 双事务路径与 `autoCommit=false` 连接池陷阱

1. **同库本地事务直连**：通过 `ServiceLoader` 加载 `SpringTransactionContext`，自动感知宿主线程当前绑定的 Spring JDBC 连接。
   - **关键踩坑修复**：早期如果仅用 `Connection.getAutoCommit() == false` 判断是否存在外层事务，当宿主将 HikariCP 配为 `auto-commit: false` 时，非事务调用也会被误判为“存在外层事务而不提交”，造成消息静默丢失或租约悬挂。重构后明确区分了“Spring 事务同步激活”与“连接池默认手动提交”。
2. **跨系统半事务回查**：`message_tx` 表独立维护 `PREPARED / COMMITTED / ROLLED_BACK`；`claimCheck` 采用 `FOR UPDATE SKIP LOCKED` 并递增 `checks` 版本号，旧实例迟到的回查结果无法覆盖新实例决议；控制台支持对超过 `max-checks` 的疑难事务执行乐观锁人工决议。

### 3.4 关系型数据库做 MQ 的五大热路径优化

在第 15–16 阶段中，针对关系型数据库承载高频队列的核心瓶颈做了实测驱动的改造：

| 数据库/流控瓶颈 | 解决方案 | 本机 PostgreSQL 17 实测效果 |
|---|---|---|
| **死信堆积拖慢正常消息认领** | 建立部分索引 `ripple_ready_live(grp, available, id) WHERE NOT dead` | 10,000 条死信 + 100 条活消息下，`EXPLAIN ANALYZE` 仅 1 次缓冲页命中、**0.005ms 跳过全部死信** |
| **MySQL 同主题并发发送串行化** | 无序发送将 `ripple_catalog` 上的 `FOR UPDATE` 降级为 `FOR SHARE`（仅顺序消息与删主题保留排他锁） | 彻底解除同 Topic 多生产者单行锁排队 |
| **`max-backlog` 每次发送同步跑全表 `COUNT`** | `FlowControl` 改为 **250ms 保序快照缓存 + 本地提交增量预估**（接近阈值自动回源查库） | 50,000 积压下批量发送吞吐从 **23,110 提升至 102,035 msg/s（4.4×）**，P50 从 21.0ms 降至 4.2ms |
| **大积压过期 `purge` 单事务锁库涨 WAL** | 改为 `5,000` 行分批事务删除 + `FOR UPDATE SKIP LOCKED` + `created_at` 索引 | **946ms 清理 200,000 条历史消息**（约 21.1 万行/秒，拆分为 40 个小事务） |
| **MQ 流量打满业务数据库连接池** | `max-storage-in-flight` 并发闸门 + `reserve-connections` 连接池水位预留 + 读写独立熔断器 | 压测与断库故障下始终为业务 SQL 和消息 ACK 保留安全连接余量 |

---

## 4. 诚实的架构边界（什么时候不该用 RippleMQ？）

清晰的工程边界比堆砌特性更重要：

1. **超高吞吐流式场景（持续 > 5万～10万 TPS 的日志/埋点流）**：每条消息的投递、轨迹与清理都伴随关系型数据库 WAL / Undo 开销，此类场景应直接选用 Kafka / Pulsar。
2. **单一热点 `orderKey` 下的超深积压**：顺序认领依赖 `NOT EXISTS (seq < m.seq)` 队头检查；当“Key 数量多、每 Key 队列浅”时性能良好，但若**同一个 `orderKey` 积压数千条消息**，认领吞吐会明显下降（本机 2,000 条 / 16 键实测约 1,161 msg/s）。业务应尽量细化顺序键粒度（例如按 `orderId` 而非 `merchantId`）。
3. **与宿主数据库共享 IOPS 与连接资源**：生产环境务必按照 [DEPLOYMENT.md](../DEPLOYMENT.md) 配置连接池预留（`reserve-connections`）并针对 `ripple.delivery` 调优 PostgreSQL `autovacuum`。
