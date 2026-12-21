# RippleMQ 完整使用与配置手册

[返回中文首页](../README.zh-CN.md) · [架构设计与取舍](ARCHITECTURE.zh-CN.md) · [生产部署与运维指南](../DEPLOYMENT.md) · [本地发版演练](../release/README.md) · [阶段验收记录](../PLAN.md)

---

## 目录

1. [PostgreSQL 接入（默认推荐）](#1-postgresql-接入默认推荐)
2. [MySQL 与可选 Redis 接入](#2-mysql-与可选-redis-接入)
3. [发送去重与消费幂等](#3-发送去重与消费幂等)
4. [半事务消息与业务回查](#4-半事务消息与业务回查)
5. [事务和同步语义](#5-事务和同步语义)
6. [批量收发与消费并发](#6-批量收发与消费并发)
7. [流控与动态并发](#7-流控与动态并发)
8. [广播、多标签与属性过滤](#8-广播多标签与属性过滤)
9. [发送策略、超时与压缩](#9-发送策略超时与压缩)
10. [手动消费与请求-响应（Request-Reply）](#10-手动消费与请求-响应request-reply)
11. [可观测性、消息链路与告警](#11-可观测性消息链路与告警)
12. [管理 API、精确查询与历史回放](#12-管理-api精确查询与历史回放)
13. [独立 Web 控制台（`ripple-console`）](#13-独立-web-控制台ripple-console)
14. [存储插件 SPI、错误处理与版本升级](#14-存储插件-spi错误处理与版本升级)

---

## 1. PostgreSQL 接入（默认推荐）

在宿主应用的目标库执行 [ripple.sql](../ripple-storage-postgresql/src/main/resources/ripple.sql)：

```bash
psql -X -v ON_ERROR_STOP=1 -d mydb -f ripple-storage-postgresql/src/main/resources/ripple.sql
```

配置 Spring 的 `spring.datasource.url`、`username`、`password`。框架使用固定 `ripple` schema，不自动建表；数据库账号需具备该 schema 下表、序列、视图和函数的读写/执行权限。

```xml
<dependency>
    <groupId>com.ripple</groupId>
    <artifactId>ripple-spring-boot-starter</artifactId>
    <version>0.2.0-SNAPSHOT</version>
</dependency>
```

参考 [独立 PostgreSQL 应用](../smoke/src/main/java/demo/PostgresDemo.java)。在 Spring 单例 Bean 上声明 `public void` 方法并接收一个参数，消费组会在应用启动时自动注册：

```java
@RippleListener(topic = "orders", group = "points", concurrency = 4,
                maxRetries = 3, retryMillis = 1000, leaseMillis = 30000)
public void process(Order event) {
    pointsService.applyOnce(event);
}
```

注入 `RippleTemplate` 和 `RippleJson` 发送消息。`String` 参数接收原文，其他业务类型通过 Jackson 反序列化；声明接收 `StorageEngine.Delivery` 可同时获取消息 ID、尝试次数、消息头与原文：

```java
Message message = json.message("orders", order);
template.send(message);
template.send(message.ordered("42"));
template.send(message.at(Instant.now().plusSeconds(30)));
template.sendAsync(message, producerExecutor);
```

- 纯文本也可直接调用 `send(topic, body)`、`sendOrderly(topic, key, body)`、`sendDelayed(topic, body, duration)`。
- **纯生产应用**必须先通过 `storage.provision(topic, group)` 预建目标消费组，或先启动消费者。无订阅主题默认拒绝写入，新注册消费组不回补历史消息。
- 同一应用内每对 `(topic, group)` 只声明一个监听方法，通过 `concurrency` 控制并行度。支持懒加载单例监听器；持久化监听器方法或类标注 `@Async` 时拒绝启动，防止异步线程处理完之前提前 ACK。

---

## 2. MySQL 与可选 Redis 接入

使用 MySQL 8.4 时切换为 MySQL Starter，并在目标库执行一次 [ripple-mysql.sql](../ripple-storage-mysql/src/main/resources/ripple-mysql.sql) 创建独立的 `ripple_*` 表和视图（主题最长 191 字符，组名、顺序键和序列键最长 255 字符，区分大小写）：

```xml
<dependency>
    <groupId>com.ripple</groupId>
    <artifactId>ripple-spring-boot-starter-mysql</artifactId>
    <version>0.2.0-SNAPSHOT</version>
</dependency>
```

```properties
spring.datasource.url=jdbc:mysql://localhost:3306/ripple
spring.datasource.username=${MYSQL_USER}
spring.datasource.password=${MYSQL_PASSWORD}
ripple.storage.type=mysql
```

- **纯 MySQL 即可完整收发消息**。
- 如需跨实例低延迟唤醒和清理任务互斥，可额外配置 Redis（同一集群共用命名空间，不同环境分开）：

```properties
ripple.storage.mysql.redis-url=redis://localhost:6379
ripple.storage.mysql.redis-password=${REDIS_PASSWORD}
ripple.storage.mysql.redis-namespace=ripple-prod
ripple.notifications=true
```

Redis Pub/Sub 在事务提交后唤醒消费者，通知丢失时由轮询兜底；消息、租约、消费进度和严格顺序位点全部保存在 InnoDB 中。`ripple-redis` 同时提供可注入的 `com.ripple.redis.RedisClient`（缓存与原子计数器）和 `StreamLock`（分布式锁）。若希望彻底移除 Redisson 依赖，可直接组合 `ripple-spring`、`ripple-storage-mysql` 与 `spring-boot-starter-jdbc`。

---

## 3. 发送去重与消费幂等

两个选项独立生效，默认关闭。

### 发送端业务键去重

```java
Message event = json.message("orders", order).businessKey("created:" + order.orderId());
UUID first = template.send(event);
UUID retry = template.send(event); // 返回与 first 相同的 UUID
```

PostgreSQL、MySQL 和 SQLite 均按 `(topic, businessKey)` 去重。并发发送、异步发送及批量发送会复用首次成功写入的消息 ID，不覆盖原始正文、顺序键或投递时间。业务键最长 255 字符，区分大小写。取消投递、ACK 和历史回放均不会释放发送去重键（随原消息历史过期 `purge` 一并清理）。

### 消费端同事务幂等

```java
@RippleListener(topic = "orders", group = "billing",
        idempotent = true, idempotentKey = "#order.orderId")
public void consume(Order order) {
    billingService.createInvoice(order);
}
```

- 仅配置 `idempotent = true` 时按消息 UUID 去重；指定 `idempotentKey` 时按 JSON 正文字段路径（`#别名.字段.子字段`，不执行动态 SpEL，值须为整数或非空白字符串且不超过 255 字符）去重，缺失或非法字段直接进入失败终态。
- 消费键按 `(topic, 实际消费组)` 隔离，重复投递直接执行 ACK，历史回放时依然生效。
- 开启后自动纳入 Spring JDBC 事务（要求 PostgreSQL 或 MySQL 与业务写入共享同一数据源和事务管理器），**幂等记录、业务表写入与 ACK 同提交同回滚**。不可与 `strictSequence` 同时开启；外部 HTTP 调用等非数据库副作用仍需业务侧自行保证幂等。

---

## 4. 半事务消息与业务回查

当业务表与消息表共享同一数据库时，优先在 `@Transactional` 方法中直接 `template.send` 或同步发布 `RippleEventBridge.Outbox`。当业务终态依赖外部系统或跨库调用确认时，使用半事务消息：

```java
Message event = json.message("orders", order).businessKey("created:" + order.orderId());
UUID txId = template.prepare(event, Duration.ofMinutes(2));
// 先持久化 txId 与业务单据关联，再执行外部调用
if (confirmed) {
    UUID messageId = template.commit(txId);
} else if (definitivelyCancelled) {
    template.rollback(txId);
}
```

注册 `TransactionChecker` Bean 为对应主题开启定时回查（每应用内同一主题最多一个回查器）：

```java
@Bean
TransactionChecker orderChecker(OrderService orders) {
    return new TransactionChecker() {
        public String topic() {
            return "orders";
        }

        public Decision check(MessageTransactions.Check check) {
            return switch (orders.outcome(check.message().businessKey())) {
                case CONFIRMED -> Decision.COMMIT;
                case CANCELLED -> Decision.ROLLBACK;
                default -> Decision.UNKNOWN;
            };
        }
    };
}
```

- `PREPARED` 状态对消息历史和消费者不可见；`commit` 在同一数据库事务内完成消息发布与状态流转；重复 `commit` 返回同一消息 ID，与已决议终态相反的操作抛出 `TRANSACTION_CONFLICT`。
- `rollback` 与 `commit` 终态会清空预备正文、头和顺序键，保留事务 ID、主题、结果、消息 ID 与回查次数，历史清理后重复 `commit` 仍返回原消息 ID。
- 通过 `ripple.transaction.poll-millis`（默认 1000）、`ripple.transaction.retry-millis`（默认 30000）和 `ripple.transaction.max-checks`（默认 0 不限）控制回查频率与上限；达到上限后保留 `PREPARED` 并触发 `ripple_transaction_exhausted` 指标，可由控制台人工决议。

---

## 5. 事务和同步语义

- `send` 返回 UUID 代表存储写入完成；若存在外层 Spring JDBC 事务，以最终事务提交为准。`sendAsync` 使用调用方线程池，不传播 Spring 事务。
- 进程内同步/异步事件请使用 Spring 原生 `@EventListener`；仅显式发布 `publisher.publishEvent(new RippleEventBridge.Outbox(message))` 会桥接至持久化队列（即使配置了异步事件广播器，Outbox 仍在发布线程同步执行以绑定外层事务）。
- 同主题同顺序键（`orderKey`）按存储分配序号严格串行投递；延时、重试或默认死信策略（`BLOCK`）会阻塞同键后续消息。

---

## 6. 批量收发与消费并发

- `template.sendBatch(messages)` 在单事务内写入整批消息（PostgreSQL 对无业务键消息按 128 条 JDBC Batch 提交）。
- 手动消费者可通过 `storage.claimBatch(topic, group, lease, limit)` 一次认领 `1..256` 条（同一顺序键单批最多返回一条，每条拥有独立租约）。
- 设置 `ripple.max-in-flight=8` 可限制单个 Broker 实例上所有自动订阅共享的最大在途处理槽位数（先拿槽位再认领，避免认领后在本地排队导致租约过期）。

---

## 7. 流控与动态并发

默认关闭所有配额限制，多实例部署按单实例分配额度：

```yaml
ripple:
  max-in-flight: 8
  flow:
    producer-qps: 1000
    consumer-qps: 800
    topic-producer-qps:
      orders: 400
    topic-consumer-qps:
      orders: 300
    group-consumer-qps:
      billing: 100
    max-async: 256
    max-storage-in-flight: 6
    reserve-connections: 2
    max-backlog: 100000
    failure-threshold: 5
    cooldown-millis: 5000
```

- **QPS 限流**：全局、主题、消费组一秒固定窗口同时生效；发送超额整批拒绝（`RATE_LIMITED`），消费认领支持自动缩批与空轮询退还配额。
- **异步背压与连接池保护**：`max-async` 按消息条数限制在途异步发送/请求；`max-storage-in-flight` 与 `reserve-connections` 保护 HikariCP 连接池始终留有余量供业务查询及 ACK/回滚结算使用。
- **积压保护**：`max-backlog` 采用 250ms 周期采样缓存 + 本地已提交增量预估，接近上限时实时回源查库，兼顾高吞吐与准确限流。
- **读写独立熔断**：写入与认领分别统计连续存储异常，达到 `failure-threshold` 后开启熔断，冷却 `cooldown-millis` 后单次探测恢复。
- **运行时动态调并发**：支持 `subscription.resize(n)` 或 `broker.resize(topic, group, n)`；设为 `0` 暂停新认领并自然排空在途任务，设为正数恢复。

---

## 8. 广播、多标签与属性过滤

```java
@RippleListener(topic = "prices", group = "cache", broadcast = true, tag = "update")
public void onPrice(String payload) {
    // 刷新本实例本地缓存，需配置固定唯一的 ripple.instance-id
}

@RippleListener(topic = "orders", group = "billing", tags = {"created", "paid"},
        selector = "amount >= 100 AND (region = 'CN' OR region = 'EU')")
public void bill(String payload) {
    // 多标签并集 + 消息头属性表达式交集过滤
}
```

- 广播模式下每个 `ripple.instance-id` 拥有独立持久订阅（`@broadcast:<group>:<instanceId>`），实例退役后应排空并删除对应订阅。
- `selector` 仅读取消息头，支持十进制数值、单引号字符串、`= != <> > >= < <=`、括号、`AND` / `OR`（最多 2048 字符、128 词元）。
- 同一 `(topic, 实际消费组)` 首次注册会锁定过滤规则、严格顺序、幂等及跳过死信配置，跨实例配置不一致时拒绝启动以防消费语义分裂。

---

## 9. 发送策略、超时与压缩

```properties
ripple.producer.max-retries=2
ripple.producer.retry-backoff-millis=100
ripple.producer.send-timeout-millis=3000
ripple.storage.compression-threshold-bytes=4096
```

- 自动发送重试仅在整批消息均携带 `businessKey` 且遇到瞬时数据库错误、且不在外层 Spring JDBC 事务中时触发。
- 正文达到 `compression-threshold-bytes`（且不超过 64 MiB）时尝试 GZIP + Base64 编码，仅在压缩后体积确实缩小时落库压缩格式，读取、回放与回查自动透明解压。

---

## 10. 手动消费与请求-响应（Request-Reply）

```java
// 手动拉取消费
RippleConsumer consumer = template.consumer("orders", "manual");
for (StorageEngine.Delivery delivery : consumer.receive(32, Duration.ofSeconds(30))) {
    if (!consumer.ack(delivery)) {
        // 租约已过期被接管，依赖幂等保护
    }
}

// 请求-响应服务端
@RippleListener(topic = "quote", group = "pricing")
public void quote(StorageEngine.Delivery request) {
    template.reply(request, "42");
}

// 请求-响应客户端（支持 request / requestAsync）
String price = template.request(new Message("quote", "product-1"), Duration.ofSeconds(3));
```

请求端采用 `1ms -> 25ms` 指数退避轮询回复表，配合 PostgreSQL `LISTEN/NOTIFY`（或 MySQL + Redis 唤醒）可将单次往返 P50 延迟控制在 `~4.5ms` 左右。请求不能携带 `businessKey`，也不可在外层数据库事务内同步阻塞等待。

---

## 11. 可观测性、消息链路与告警

引入 `spring-boot-starter-actuator` 和 `micrometer-registry-prometheus` 后自动导出指标，配套 Prometheus 告警规则见 [monitoring/ripple.rules.yml](../monitoring/ripple.rules.yml)：

| 指标名称 | 含义 |
|---|---|
| `ripple_events_total` | 按 `action`、`topic`、`group`、`mode`（`cluster`/`broadcast`/`none`）统计发送、投递与回查事件 |
| `ripple_delivery_seconds_*` | 单次投递业务执行次数与总耗时 |
| `ripple_transaction_check_seconds_*` | 半事务回查次数与耗时 |
| `ripple_backlog` | 按 `topic`、`group`、`mode`、`state`（`pending`/`dead`）统计积压（多实例监控聚合请取 `max` 而非 `sum`） |
| `ripple_transaction_prepared` / `exhausted` / `oldest_seconds` | 待确认半事务总量、回查耗尽数、最老等待秒数 |
| `ripple.flow.rejected` / `deferred` / `async` / `storage` / `circuit` | 流控拒绝、暂缓认领、在途槽位与读写熔断状态 |

**链路追踪**：发送时可通过 `message.header("traceId", id)` 指定，未指定时自动以首条消息 UUID 为起点；消费处理器内通过 `RippleTrace.currentId()` 读取，在处理器内继续调用 `RippleTemplate` 发送下游消息或准备半事务消息时自动透传 `traceId`。

---

## 12. 管理 API、精确查询与历史回放

```java
RippleAdmin admin = template.storage().admin();
List<RippleAdmin.Topic> topics = admin.topics();
List<RippleAdmin.Group> groups = admin.groups("orders");
List<RippleAdmin.Metadata> byKey = admin.byBusinessKey("orders", "created:42", 0, 50);
List<RippleAdmin.Metadata> byTrace = admin.byTraceId("orders", traceId, 0, 50);
List<RippleAdmin.Trace> trace = admin.trace(messageId);
```

- **权限控制**：`admin.rule(topic, Rule.FULL | READ | WRITE | DENY)` 动态限制主题读写。
- **按位点或时间回放**：`admin.reset(topic, group, fromSeq)`、`admin.resetTopic(topic, fromSeq)`、`admin.resetAt(topic, group, instant)`。存在活跃未过期租约时拒绝重置；回放不会清除消费幂等键，执行前请暂停消费者并确认下游幂等。
- **过期历史清理**：配置 `ripple.retention-seconds`（默认 0 关闭）定期调用分批 `purge` 清除所有订阅组均已 ACK 的过期消息（待消费、延时与死信消息均受保护不会被清理）。

---

## 13. 独立 Web 控制台（`ripple-console`）

`ripple-console` 为独立可执行 JAR，仅绑定本机回环地址 `127.0.0.1`（默认端口 `8787`），业务应用无需依赖此模块。也可直接执行根目录 `bash console-demo.sh` 一键体验：

```bash
mvn -pl ripple-console -am package
export RIPPLE_CONSOLE_STORAGE=file
export RIPPLE_CONSOLE_FILE="$PWD/ripple-demo.db"
export RIPPLE_CONSOLE_TOKEN="$(openssl rand -hex 32)"
java -jar ripple-console/target/ripple-console-0.2.0-SNAPSHOT.jar
```

| 环境变量 | 说明 |
|---|---|
| `RIPPLE_CONSOLE_STORAGE` | `postgresql`（默认）、`mysql` 或 `file` |
| `RIPPLE_CONSOLE_URL` / `USER` / `PASSWORD` | JDBC 连接信息（日常巡检建议使用只读账号） |
| `RIPPLE_CONSOLE_FILE` | 已由同版本应用初始化/迁移后的 SQLite 文件路径 |
| `RIPPLE_CONSOLE_TOKEN` | 必填，24～256 位非空格可打印 ASCII 访问令牌（仅保存在浏览器内存中） |
| `RIPPLE_CONSOLE_WRITABLE` | 默认 `false`；设为 `true` 后允许页面二次确认重投死信 |
| `RIPPLE_CONSOLE_DECISIONS` | 默认 `false`；独立授权人工提交、回滚待确认半事务或恢复回查额度 |

为保护数据隐私，控制台列表与详情接口仅在数据库侧投影序号、消息 UUID、主题、时间与 `traceId`，**不传输消息正文和私有消息头**。

---

## 14. 存储插件 SPI、错误处理与版本升级

- **自定义存储插件**：实现 `com.ripple.StorageProvider`，标注 `@StorageName("custom")` 并注册到 `META-INF/services/com.ripple.StorageProvider`，通过 `ripple-storage-tck` 契约测试验证。
- **统一异常分类**：`RippleArgumentException`（参数/配置错误）与 `RippleException`（运行状态错误）均实现 `RippleFailure`，可通过 `classified.code()` 获取标准错误码（`CONFIGURATION`、`INVALID_ARGUMENT`、`PLUGIN`、`STORAGE`、`BROKER_CLOSED`、`ACCESS_DENIED`、`DELIVERY`、`SEQUENCE_GAP`、`TRANSACTION_REQUIRED`、`TRANSACTION_CONFLICT`、`SUBSCRIPTION_CONFLICT`、`TIMEOUT`、`RATE_LIMITED`、`BACKPRESSURE`、`BACKLOG_FULL`、`CIRCUIT_OPEN`）。
- **数据库升级**：
  - **PostgreSQL**：幂等重入执行最新 [ripple.sql](../ripple-storage-postgresql/src/main/resources/ripple.sql) 补齐新增表、函数与部分索引。
  - **MySQL**：旧库按阶段执行 [upgrade-transaction-checks.sql](../ripple-storage-mysql/src/main/resources/upgrade-transaction-checks.sql)、[upgrade-phase13.sql](../ripple-storage-mysql/src/main/resources/upgrade-phase13.sql)、[upgrade-phase15.sql](../ripple-storage-mysql/src/main/resources/upgrade-phase15.sql)。
  - **SQLite**：应用启动时自动迁移至 schema 版本 `9`。
