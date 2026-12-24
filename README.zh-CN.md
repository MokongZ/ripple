# RippleMQ

> **One event. Endless ripples.**
> 面向 Java 17 与 Spring Boot 3.5 的**基于关系型数据库的轻量级无 Broker 消息队列与事务事件总线**——直接复用业务现有数据库，**无需独立部署 Broker、NameServer、Redis 或 Quartz**。

[![CI](https://github.com/MokongZ/ripple/actions/workflows/ci.yml/badge.svg)](https://github.com/MokongZ/ripple/actions/workflows/ci.yml)
[![Java](https://img.shields.io/badge/Java-17%2B-ED8B00?logo=openjdk&logoColor=white)](pom.xml)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.5-6DB33F?logo=springboot&logoColor=white)](pom.xml)
[![Storage](https://img.shields.io/badge/Storage-PostgreSQL%20%7C%20MySQL%20%7C%20SQLite-336791)](docs/ARCHITECTURE.zh-CN.md)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)

**[English](README.md)** | **简体中文** · [完整使用手册](docs/USER_GUIDE.zh-CN.md) · [架构设计与取舍](docs/ARCHITECTURE.zh-CN.md) · [生产部署与运维指南](DEPLOYMENT.md) · [更新日志](CHANGELOG.md) · [参与贡献](CONTRIBUTING.md)

---

## 为什么选择 RippleMQ？

许多 Spring Boot 项目——**尤其是小型私有化部署项目（客户现场往往没有多余服务器，提供的 CPU/内存资源非常有限）**——都会遇到同一个现实问题：**单纯用 Spring Events 很多场景不够用，但专门在客户环境多部署一套 Kafka / RocketMQ 又太重、运维和资源开销都吃不消**。

最务实的做法，就是**直接基于现有的关系型数据库来实现 MQ 能力**：引入一个轻量级 Jar 包即可覆盖**同步事件、异步事件、普通消息、顺序消息、延时消息**等绝大多数常规需求；零新增中间件进程，同时在关键业务场景下做到**可记录、可追溯、可重试**，并与业务 SQL 天然共享 `@Transactional` 事务：

| 对比维度 | Spring `@EventListener` | 手写本地消息表 + 定时任务 | **RippleMQ** | Kafka / RocketMQ |
|---|---|---|---|---|
| **额外基础设施运维成本** | 无 | 无 | **无（直接复用业务数据库）** | 独立 Broker + 协调集群 |
| **进程崩溃 / 重启持久恢复** | 不支持 | 支持 | **支持（租约续租 + Fencing 接管）** | 支持 |
| **与业务 SQL 同事务强一致** | 不支持 | 需手写维护 | **原生共享 `@Transactional`** | 需额外实现 Outbox / 回查 |
| **按 Key 顺序、延时与 16 级重试** | 不支持 | 自研易出并发漏洞 | **内置，且属性可正交组合** | 内置 |
| **死信重投、半事务回查与控制台** | 无 | 无 | **内置 + 独立本机 Web 控制台** | 内置 |
| **QPS 限流、连接池预留与读写熔断** | 无 | 无 | **内置（`FlowControl`）** | Broker 侧治理 |
| **推荐稳态吞吐区间** | 内存级 | 数百 msg/s | **1,000 ～ 30,000+ msg/s** | **10万 ～ 100万+ msg/s** |

---

## 30 秒零依赖快速体验

本机只需 **JDK 17**（首次从源码构建需 Maven），默认使用本地 SQLite 文件，不连接任何外部数据库：

```bash
bash demo.sh
```

```text
Received Order[id=42, state=created]
Received Order[id=42, state=paid]
```

想直接在浏览器体验独立管理控制台（查看主题、积压进度、消息元数据与投递轨迹）？

```bash
bash console-demo.sh
# 自动初始化示例数据并启动 http://127.0.0.1:8787，终端输出一次性访问令牌
```

---

## Spring Boot + PostgreSQL 三步接入

### 1. 初始化表结构并引入 Starter

在目标 PostgreSQL 库执行一次 [ripple.sql](ripple-storage-postgresql/src/main/resources/ripple.sql)（创建隔离的 `ripple` schema；MySQL 8.4 用户可引入 `ripple-spring-boot-starter-mysql` 并执行 [ripple-mysql.sql](ripple-storage-mysql/src/main/resources/ripple-mysql.sql)）：

```xml
<dependencyManagement>
    <dependencies>
        <dependency>
            <groupId>com.ripple</groupId>
            <artifactId>ripple-bom</artifactId>
            <version>0.2.0</version>
            <type>pom</type>
            <scope>import</scope>
        </dependency>
    </dependencies>
</dependencyManagement>

<dependencies>
    <dependency>
        <groupId>com.ripple</groupId>
        <artifactId>ripple-spring-boot-starter</artifactId>
    </dependency>
</dependencies>
```

### 2. 使用 `@RippleListener` 声明消费者

```java
@Component
public class OrderListeners {

    @RippleListener(
            topic = "orders",
            group = "billing",
            concurrency = 4,
            maxRetries = 3,
            idempotent = true,
            idempotentKey = "#order.orderId",
            tags = {"created", "paid"},
            selector = "amount >= 100 AND region = 'CN'")
    public void onOrder(OrderEvent order) {
        // 业务表写入、消费幂等记录与消息 ACK 在同一个 Spring JDBC 事务中原子提交！
        billingService.issueInvoice(order);
    }
}
```

### 3. 在 `@Transactional` 中原子发送消息

普通、顺序、延时、去重键可在不可变 `Message` 上自由组合：

```java
@Service
public class OrderService {
    private final RippleTemplate ripple;
    private final RippleJson json;

    @Transactional
    public void createOrder(Order order) {
        orderRepository.save(order);

        // 与上面的业务写库共享同一个数据库事务：同提交、同回滚
        Message event = json.message("orders", new OrderEvent(order.id(), "created"))
                .businessKey("created:" + order.id())
                .ordered(order.id().toString())
                .header("tag", "created")
                .header("amount", "250")
                .header("region", "CN");
        ripple.send(event);

        // 同时发送一条 15 分钟后触发的超时关单延时消息
        ripple.send(json.message("order-timeouts", order.id())
                .at(Instant.now().plus(Duration.ofMinutes(15))));
    }
}
```

跨外部系统确认场景可使用**半事务消息**（`prepare` → `commit` / `rollback` + `TransactionChecker` 自动回查），同步 RPC 场景支持**请求-响应**（`request` / `reply`）。完整用法见 **[完整使用与配置手册](docs/USER_GUIDE.zh-CN.md)**。

---

## 整体架构概览

```mermaid
flowchart LR
    subgraph JVM["宿主 Spring Boot 业务进程"]
        P["@Transactional 业务服务<br/>RippleTemplate / Outbox"]
        B["DefaultBroker<br/>FlowControl 流控与熔断"]
        W["@RippleListener / RippleConsumer<br/>自动续租与链路追踪"]
        P --> B
        W --> B
    end

    subgraph DB["可插拔存储引擎 SPI"]
        PG[("PostgreSQL 17 (默认)<br/>SKIP LOCKED + LISTEN/NOTIFY")]
        MY[("MySQL 8.4 + 可选 Redis<br/>InnoDB + Pub/Sub 唤醒")]
        SQ[("SQLite v9<br/>单机零依赖文件")]
    end

    C["ripple-console<br/>127.0.0.1:8787 独立控制台"]
    M["Prometheus / Micrometer<br/>指标导出与告警规则"]

    B <--> PG
    B <--> MY
    B <--> SQ
    C -. "元数据 / 死信重投 / 事务人工决议" .-> PG
    JVM --> M
```

关于租约 Fencing 防脑裂、`autoCommit=false` 连接池陷阱、五大数据库热路径优化以及**不适用边界**，详见 **[架构设计与核心取舍](docs/ARCHITECTURE.zh-CN.md)**。

---

## 核心能力一览

- **正交消息语义**：集群消费与实例级广播、同键严格顺序（`BLOCK` / `SKIP`）、任意时刻延时投递（支持 `cancel` / `reschedule`）、RocketMQ 风格 16 级重试退避、批量发送与批量认领、可选 GZIP 正文压缩、同步/异步请求-响应。
- **端到端一致性保障**：共享数据源本地 `@Transactional` 事务、Spring Event `Outbox` 桥接、两阶段半事务消息与定时回查、发送端 `businessKey` 去重、消费端同事务 JDBC 幂等、`strictSequence` 严格连续位点校验。
- **流控与过载保护**：全局/主题/消费组 QPS 限流、异步发送背压、250ms 采样缓存 `max-backlog` 积压准入保护、HikariCP `reserve-connections` 与 `max-storage-in-flight` 连接池保护、读写独立熔断器、运行时动态调整消费并发（`broker.resize`）。
- **可观测与运维治理**：Micrometer / Prometheus 指标与配套告警规则（[monitoring/ripple.rules.yml](monitoring/ripple.rules.yml)）、`RippleTrace` 下游链路自动透传、按位点或时间点历史回放（`reset` / `resetAt`）、默认只读且分级授权的独立本机控制台（`ripple-console`）。

---

## 实测性能基线快照

单台开发机本机实测（JDK 17.0.12，隔离临时 PostgreSQL 17.4 / SQLite，HikariCP 连接池 = 16，消息体 256 Bytes，可执行 `bash bench.sh` 复现）：

| 测试场景（未注明均为 PostgreSQL 17） | 稳态吞吐 | P50 延迟 | P99 延迟 |
|---|---:|---:|---:|
| 无序批量写入 `sendBatch(128)`（200,000 条大积压构建） | **117,702 msg/s** | 4.11 ms | 9.16 ms |
| 开启 `max-backlog=100000` 保护下批量写入 `sendBatch(128)` | **102,035 msg/s** | 4.19 ms | 25.22 ms |
| 无序单条写入 `send()`（4 生产线程） | **21,213 msg/s** | 0.18 ms | 0.39 ms |
| 200,000 条大积压追赶消费 `claimBatch(128)` + `ack` | **19,532 msg/s** | 16.20 ms | 445.95 ms |
| 200,000 条过期历史分批清理 `purge()`（每批 5,000 行） | **211,438 rows/s** | — | 总耗时 945.9 ms |
| 请求-响应（开启 `LISTEN/NOTIFY` + 指数退避轮询） | **207 ～ 223 req/s** | 4.44 ms | 5.99 ms |
| 顺序消息 `sendBatch(64)` / `claimBatch(16)`（2,000 条，16 键） | **33,204 / 1,161 msg/s** | 6.34 / 13.12 ms | 16.47 / 19.54 ms |
| SQLite 批量写入 `sendBatch(128)` / 消费 `claimBatch(64)` | **22,841 / 2,357 msg/s** | 3.97 / 21.69 ms | — |

> 以上为本机回环且不含下游业务 I/O 的基准数据。生产上线前请按真实数据库硬件与消息体积运行 `ripple-benchmark` 评估容量与连接池参数。

---

## 版本兼容矩阵

| 版本 / 分支 | JDK | Spring Boot | 维护策略 |
|---|---|---|---|
| **`0.2.0`**（`master`，tag `v0.2.0`） | 17+ | 3.5.x | 正式稳定版 |
| **`0.2.1-jre8`**（`release-0.2-jdk8`，tag `v0.2.1-jre8`） | 8+ | 2.7.x | 兼容维护分支（仅回移严重 Bug 与安全修复） |
| **`0.3.x`**（`dev`，`0.3.0-SNAPSHOT`） | 核心计划统一 Java 8，Console/Bench 保持 17+ | 计划拆分 Boot 2.7 / 3.x Starter | 主开发线 |

---

## 工程模块结构

| 分层 | 子模块 |
|---|---|
| **契约与核心引擎** | `ripple-api`、`ripple-spi`、`ripple-core`、`ripple-client`、`ripple-bom` |
| **存储引擎插件** | `ripple-storage-jdbc`、`ripple-storage-postgresql`、`ripple-storage-mysql`、`ripple-storage-file`、`ripple-redis`、`ripple-storage-tck` |
| **Spring Boot 集成** | `ripple-spring`、`ripple-spring-boot-starter`、`ripple-spring-boot-starter-mysql` |
| **运维工具与示例** | `ripple-console`、`ripple-benchmark`、`ripple-example`、`smoke/` |

---

## 文档导航

- **[完整使用与配置手册 (docs/USER_GUIDE.zh-CN.md)](docs/USER_GUIDE.zh-CN.md)**（涵盖全部配置项、错误码、过滤语法与升级说明）
- **[架构设计与核心取舍 (docs/ARCHITECTURE.zh-CN.md)](docs/ARCHITECTURE.zh-CN.md)**（[English Version](ARCHITECTURE.md)）
- **[生产部署与运维调优指南 (DEPLOYMENT.md)](DEPLOYMENT.md)**
- **[本地发版演练与 SDK 兼容门禁 (release/README.md)](release/README.md)**
- **[阶段演进与验收记录 (PLAN.md)](PLAN.md)** · **[参与贡献](CONTRIBUTING.md)** · **[更新日志](CHANGELOG.md)**

---

## 开源协议

本项目采用 **[Apache License 2.0](LICENSE)** 开源协议发布，详见 **[NOTICE](NOTICE)**。
