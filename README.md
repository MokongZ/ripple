# RippleMQ 0.2.0-SNAPSHOT

Java 17 嵌入式消息队列，适配 Spring Boot 3.5。默认 Starter 使用 PostgreSQL，也可选择 MySQL 或单机 SQLite 文件。无需独立
Broker、Redis 或 Quartz。

[独立控制台](#独立控制台) · [统一版本管理](#统一版本管理) · [部署与运维指南](DEPLOYMENT.md) · [本地发版演练](release/README.md) · [验收记录](PLAN.md)

## 立即体验

在项目根目录执行 `bash demo.sh`。示例使用本地 ripple-demo.db，不连接业务库。已打包时只需 Java 17，首次从源码构建需
Maven。可传入其他数据库文件路径。示例收到两条消息后自动退出。

```text
Received Order[id=42, state=created]
Received Order[id=42, state=paid]
```

[示例源码](ripple-example/src/main/java/demo/Example.java) 包含 Spring Event 桥接、JSON、按订单号排序和延时发送。

## PostgreSQL 接入

执行 `bash verify.sh clean install` 可安装到本机 Maven 仓库并验证独立应用。需要 Java 17、Maven 和 PostgreSQL 17
命令行工具，使用普通用户执行。脚本优先使用 PATH，也会查找 macOS 的 IDEA 自带 Maven 和
/Library/PostgreSQL/17/bin。测试集群仅监听本机，端口默认 56483，可用 PG_TEST_PORT 修改。退出时停止临时集群，临时数据目录与随机测试凭据保留在
/tmp。单独运行 mvn test 会跳过 PostgreSQL 用例。

在宿主应用的目标库执行 [ripple.sql](ripple-storage-postgresql/src/main/resources/ripple.sql)，例如
`psql -X -v ON_ERROR_STOP=1 -d mydb -f ripple-storage-postgresql/src/main/resources/ripple.sql`。配置 Spring 的
spring.datasource.url、username、password。使用固定 ripple schema，不自动建表。应用需要具备该 schema、表、序列和函数的相应操作权限。

```xml
<dependency>
    <groupId>com.ripple</groupId>
    <artifactId>ripple-spring-boot-starter</artifactId>
    <version>0.2.0-SNAPSHOT</version>
</dependency>
```

参考 [独立 PostgreSQL 应用](smoke/src/main/java/demo/PostgresDemo.java)。导入 com.ripple 包中的类。在 Spring 单例 Bean 上声明
public void 方法，接收一个参数。消费组会在应用启动时注册。

```java
@RippleListener(topic="orders", group="points", concurrency=4,
                maxRetries=3, retryMillis=1000, leaseMillis=30000)
public void process(Order event) {
    pointsService.applyOnce(event);
}
```

注入 RippleTemplate 和 RippleJson，在监听器启动后发送消息。每个主题保持一致的载荷格式。String 参数收到原文，其他业务类型通过
Jackson 反序列化。接收 StorageEngine.Delivery 可获取消息 ID、尝试次数和原文。

```java
Message message = json.message("orders", order);
template.send(message);
template.send(message.ordered("42"));
template.send(message.at(Instant.now().plusSeconds(30)));
template.sendAsync(message, producerExecutor);
```

纯文本也可直接用 send(topic, body)、sendOrderly(topic, key, body)、sendDelayed(topic, body, duration)。纯生产应用必须先用
storage.provision(topic, group) 预建所有目标组，或先启动消费者。无订阅会拒绝写入，新组不补历史消息。同一应用内每个主题和组只声明一个方法，用
concurrency 控制并行度。支持可识别的懒加载单例监听器。持久化监听器的方法或类带有 @Async 时启动失败，避免处理完成前就 ACK。

## MySQL 与可选 Redis

使用 MySQL 8.4 时，将默认 Starter
换成以下依赖。在目标库执行一次 [ripple-mysql.sql](ripple-storage-mysql/src/main/resources/ripple-mysql.sql)，创建独立的
`ripple_*` 表和视图。不会读取或导入 EMS 旧表。主题最长 191 个字符，组名、顺序键和序列键最长 255 个字符，区分大小写。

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

只用 MySQL 即可收发消息。需要跨实例唤醒和清理任务互斥时，再添加以下配置。同一集群使用相同命名空间，不同环境请分开。启用后启动时需要能连接
Redis。

```properties
ripple.storage.mysql.redis-url=redis://localhost:6379
ripple.storage.mysql.redis-password=${REDIS_PASSWORD}
ripple.storage.mysql.redis-namespace=ripple-dev
ripple.notifications=true
```

Redis Pub/Sub 在提交后唤醒消费者，丢失通知时由轮询补偿。消息、租约、消费进度和严格顺序位点均由 InnoDB 保存。Redis 插件还提供可注入的
`com.ripple.redis.RedisClient`（缓存与原子计数器）和 `StreamLock`（分布式锁）。如需完全移除 Redisson 依赖，直接组合
`ripple-spring`、`ripple-storage-mysql` 和 `spring-boot-starter-jdbc`。

集成测试只使用隔离空库。执行上述建表脚本，为测试用户 `ripple` 配置 `RIPPLE_MYSQL_TEST_URL` 和 `RIPPLE_MYSQL_TEST_PASS`
。要验证跨实例唤醒，再配置独立 Redis 的 `RIPPLE_REDIS_TEST_URL` 和 `RIPPLE_REDIS_TEST_PASS`。运行
`mvn -pl ripple-spring-boot-starter-mysql -am test`。未提供对应 URL 时跳过相关用例。

## 发送去重与消费幂等

两个选项独立生效，默认关闭。升级 PostgreSQL 或 MySQL 时先执行对应建表脚本中新增的 dedup 表及索引语句。SQLite 首次打开自动升级到最新版本（版本 9）。

```java
Message event = json.message("orders", order).businessKey("created:" + order.orderId());
UUID first = template.send(event);
UUID retry = template.send(event);
```

PostgreSQL、MySQL 和 SQLite 按主题与业务键去重。并发发送、异步发送及批量发送复用首次成功写入的 ID，不覆盖原始内容、顺序键或投递时间。业务键最长 255 个字符，区分大小写。请为不同业务事件使用不同的键。取消投递、ACK 和回放都不会释放发送键。

```java
@RippleListener(topic = "orders", group = "billing",
        idempotent = true, idempotentKey = "#order.orderId")
public void consume(Order order) {
    billingService.createInvoice(order);
}
```

- 仅配置 `idempotent = true` 时按消息 ID 去重。指定 `idempotentKey` 时按 JSON 正文中的字段去重，支持 `#别名.字段.子字段` 形式的英文标识符路径，别名代表根对象，不执行 SpEL。字段必须是整数或非空白字符串，最长 255 个字符。缺失或非法字段进入失败终态。
- 消费键按主题和实际消费组隔离。重复投递只做 ACK，回放时仍然生效。开启后自动使用 Spring JDBC 事务，要求 PostgreSQL 或 MySQL 与业务写入共用数据源和事务管理器。幂等记录、业务写入与 ACK 共同回滚。不可同时开启 strictSequence。外部 HTTP 等副作用仍需自行保证幂等。
- 发送去重键随原消息历史清理。PostgreSQL 和 MySQL 的消费幂等键单独存储，只有原消息历史已清理且首次成功消费事务登记键的时间早于清理截止时间，才会过期。关闭清理时记录持续保留。删除主题会清除该主题的消费键和顺序游标，有待确认事务时拒绝删除。
- **升级前**暂停旧版本消费者及清理任务，执行对应建表脚本末尾的 `consumer_dedup` 建表、索引和数据复制语句，再启动新版本。旧消费键从迁移时重新计算保留期。不要混跑新旧消费者。

## 半事务消息与业务回查

业务表和消息表共用 Spring JDBC 事务时，优先在 `@Transactional` 方法里调用 `template.send` 或同步发布 `RippleEventBridge.Outbox`。当业务结果需从另一个系统确认时，可以先保存半事务消息，待结果明确后再提交或回滚。

新库请使用完整的 [PostgreSQL 脚本](ripple-storage-postgresql/src/main/resources/ripple.sql) 或 [MySQL 脚本](ripple-storage-mysql/src/main/resources/ripple-mysql.sql)。升级已有事务表时，先暂停写入和回查。PostgreSQL 执行脚本末尾的 `prepared_at`、`check_base` 增列及回填语句。MySQL 仅对缺少这两列的旧表执行一次 [事务表升级脚本](ripple-storage-mysql/src/main/resources/upgrade-transaction-checks.sql)。SQLite 应用自动升级到最新版本（版本 9）。历史待确认事务从迁移时间开始计算等待时长。

```java
Message event = json.message("orders", order).businessKey("created:" + order.orderId());
UUID txId = template.prepare(event, Duration.ofMinutes(2));
// 持久化 txId 与业务单据的关联。以下分支根据可信业务结果选择执行。
if (confirmed) {
    UUID messageId = template.commit(txId);
} else if (definitivelyCancelled) {
    template.rollback(txId);
}
MessageTransactions.Status status = template.transactionStatus(txId);
```

- `prepare` 返回事务 ID。PREPARED 不出现在消息历史和消费队列中。外层 JDBC 事务未提交时，其他连接看不到预备记录。若需独立恢复，先持久化预备记录再发起外部业务操作。
- `commit` 将消息发布与状态更新放在同一事务。订阅、主题写权限和顺序以提交时为准，延时使用消息原定的绝对时间。无订阅时提交失败，恢复订阅后可重试。重复提交同一个事务返回相同消息 ID，反向操作会抛异常。多个 `prepare` 会产生不同事务 ID，跨事务重发需要业务键去重。
- `rollback` 终止待确认消息，不能撤回已提交投递。终态会清空预备正文、头和顺序键，保留事务 ID、主题、结果、消息 ID 和回查次数，暂不自动删除。历史清理后重复提交仍返回原 ID。
- 应用注册一个 `TransactionChecker` Bean 即可为对应主题启动回查。每个应用内同一主题只能有一个回查器。未注册时不自动处理，纯 Java 可调用 `template.checkTransaction(checker, retryAfter)` 单次检查。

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

回查器只查询业务结果，可能被多次调用。首次等待时间由 `prepare` 指定。默认每 1 秒扫描一次，每主题每轮最多 32 条。认领后默认 30 秒可重新检查。分别通过 `ripple.transaction.poll-millis` 和 `ripple.transaction.retry-millis` 调整。请给业务查询设置超时，重查间隔应长于正常查询时间。旧回查结果在新实例接管后失效。UNKNOWN、异常和进程退出均保留待确认状态。

`ripple.transaction.max-checks` 限制每条消息的自动认领次数，默认 0 表示不限。各实例需使用相同上限。达到上限后保留 PREPARED，需人工核实后提交或回滚。

## 事务和同步语义

- send 返回 UUID，表示写入成功。若有外层事务，以最终提交为准。sendAsync 使用调用者提供的线程池，不传播 Spring
  事务。两者都不等待业务消费结果。
- 本地同步和异步事件使用 Spring 原生 @EventListener 与 @EnableAsync、@Async。仅显式发布
  `publisher.publishEvent(new RippleEventBridge.Outbox(message))` 会触发持久化桥接。
- PostgreSQL 或 MySQL 下，可在 @Transactional 方法中直接 send 或同步发布 Outbox，与业务 JDBC
  写入共享同一数据源和事务管理器。Spring 标准事件广播器配置线程池后仍在发布线程执行 Outbox 桥接。请确保分发异常向外传播。文件插件不加入外层业务事务。
- 同主题同键按存储写入顺序串行投递。并发发送不存在调用顺序保证。延时、重试或默认死信策略会阻塞同键。跳过死信后，如果同组同键仍有有效租约，重投返回 false，请在投递结束后重试。延时时间为最早可投递时间，需保证应用和数据库时钟同步。

## 批量收发与消费并发

`template.sendBatch(messages)` 在一个事务内写入整个批次，返回值与输入顺序对应。PostgreSQL 对无业务键消息每 128 条执行一次 JDBC 批处理，碰到业务键先执行前面的写入。SQLite 版本 5 新增按主题、消费组、死信状态和可用时间查找的索引。

手动消费者可通过 `StorageEngine` 批量认领，例如按当前空闲处理槽位最多拉取 8 条。

```java
List<StorageEngine.Delivery> deliveries =
        storage.claimBatch("orders", "billing", Duration.ofSeconds(30), 8);
```

- 每批上限为 1 到 256 条。内置插件在一次数据库操作事务内认领，同一个顺序键最多返回一条。不同键之间不保证返回顺序。未覆盖该接口的第三方插件默认最多返回一条。
- 每条消息有独立租约，认领时开始计时。调用方逐条处理并检查 `ack`、`retry` 或 `deadLetter` 返回值。长任务及时续租，批次大小应匹配可立即执行的任务数，避免在本地排队导致租约过期。
- 自动监听器仍然逐条认领。设置 `ripple.max-in-flight=8` 可让同一 Broker 的所有自动订阅共用 8 个处理槽位，先获取槽位再认领，处理结束或异常时归还。默认值 0 仅按各自的 `concurrency` 限制。此项不限制手动认领或其他进程。
- 全局上限较低时，避免在处理器内同步等待同一 Broker 上的另一个消费者，以免相互等待。

## 流控与动态并发

每个 `DefaultBroker` 独立计数。默认关闭所有限制，多实例部署要按实例分配额度。下面是 Spring Boot 配置示例，数值需按数据库容量和业务负载调整。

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
    max-backlog: 10000
    failure-threshold: 5
    cooldown-millis: 5000
```

- 全局、主题和消费组配额同时生效，按一秒固定窗口计数，窗口边界允许短时突发。组配额跨主题共享，广播组使用 `broker.groupKey(group, GroupType.BROADCASTING)` 返回的实际组名。映射项必须为正数。
- 发送按尝试提交的消息条数计费，内部重试不重复计费。超额整批拒绝。自动消费和手动接收共享认领配额，批量接收可缩小批次，空轮询归还配额。限流、容量不足或认领熔断时，手动接收返回空列表，自动监听器稍后再试。
- `max-async` 按条数限制排队和执行中的异步发送、批量发送和请求。容量耗尽返回异常完成的 Future。取消排队任务后，在执行器取出任务时释放额度。请使用能明确报告拒绝的执行器，避免静默丢弃任务。
- `max-storage-in-flight` 限制新写入和认领的并发数。`reserve-connections` 仅用于 Spring 自动装配的 JDBC 存储，要求连接池提供最大连接数和活跃数，预留值须小于池容量。开启后，存储并发上限还受池容量减去预留值约束，复用已绑定事务连接时跳过活跃数检查。池指标是瞬时采样，其他业务仍可能同时借用连接。文件存储请移除预留配置。
- `max-backlog` 按主题中积压最多的消费组判断，包括租约中、延时和死信消息。启用后每次写入前会查询各主题的组统计，并计入本实例尚未完成的写入。多实例、外层事务和半事务提交可能使实际积压超过阈值。半事务在 prepare 时检查，提交、回滚、续租与 ACK 仍可执行。
- 写入和认领分别统计存储故障，达到阈值后熔断。冷却期默认 5 秒，到期后下一个请求执行单次探测，成功恢复，存储错误则重新冷却。业务处理失败走原有消费重试策略。直接调用存储 SPI 或独立创建的 `RippleWorker` 不经过 Broker 流控。

运行中可按订阅句柄调用 `subscription.resize(4)`，也可用 `broker.resize("orders", "billing", 4)` 调整本实例所有匹配订阅，返回匹配数量。设为 0 暂停新认领，已开始的认领和处理自然完成。设为正数恢复。`subscription.concurrency()` 返回目标并发数。变更仅在本次运行有效。

通过 `broker.flow()` 或 Micrometer 查看拒绝次数 `ripple.flow.rejected`、暂缓认领次数 `ripple.flow.deferred`、已占用的限额 `ripple.flow.async` 和 `ripple.flow.storage` 以及熔断状态 `ripple.flow.circuit`。熔断指标按 `operation=write|claim` 区分，值 1 表示熔断或探测中。

## 可观测性与告警

宿主应用提供 Micrometer `MeterRegistry` 时自动记录事件与耗时。使用 Spring Boot Actuator 导出 Prometheus 指标时，在宿主应用引入 `org.springframework.boot:spring-boot-starter-actuator` 和 `io.micrometer:micrometer-registry-prometheus`，将 `prometheus` 加入已有的管理端点暴露列表。仅向授权监控系统开放管理端点。以下示例启用可选的积压采集。

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,prometheus
ripple:
  metrics:
    backlog-enabled: true
    interval-millis: 15000
```

默认抓取路径为 `/actuator/prometheus`。可在 Prometheus 的 `rule_files` 中加载 [告警规则示例](monitoring/ripple.rules.yml)，并按业务调整阈值和 Alertmanager 路由。

| Prometheus 指标 | 语义 |
|---|---|
| `ripple_events_total` | 按 action、topic、group 统计发送、投递和回查事件。发送成功计数包含重复业务键的请求，外层事务仍可能回滚 |
| `ripple_delivery_seconds_count`、`ripple_delivery_seconds_sum` | 单次投递处理次数和总耗时，不含排队时间 |
| `ripple_transaction_check_seconds_count`、`ripple_transaction_check_seconds_sum` | 回查次数和耗时。action 可为 CHECK_COMMIT、CHECK_ROLLBACK、CHECK_UNKNOWN、CHECK_STALE、CHECK_ERROR |
| `ripple_backlog` | 按 topic、group、state 统计。pending 包括延时、等待重试和处理中消息，dead 单独统计 |
| `ripple_backlog_last_success_seconds`、`ripple_backlog_errors_total` | 最近成功采样的 Unix 秒数和累计采样失败次数。失败时保留上次结果 |

积压采集默认关闭。开启后在独立线程上每轮对本实例自动订阅的每个主题查询一次所有消费组，抓取指标时只读内存。没有本地自动订阅的主题不会采集。多个实例共享数据库时，按同一数据源、主题、组、模式和状态取最大值，直接求和会重复计算。延时消息较多时应提高 pending 告警阈值。

带有 `group` 的指标新增 `mode` 标签。普通消费组使用 `cluster`，广播组按逻辑组名汇总各实例，使用 `mode="broadcast"`，无消费组的事件使用 `none`。升级时请把原广播组筛选条件改为 `mode="broadcast"`，并在聚合时保留逻辑组名和模式。

开启积压采集后，每轮还会统计整个存储的待确认事务。多个实例共享存储时按数据源取最大值。所有实例需配置一致的回查上限。

| 指标 | 含义 |
|---|---|
| `ripple_transaction_prepared` | 所有待确认事务数，含未注册回查器的主题 |
| `ripple_transaction_exhausted` | 本轮已达上限且最后一次认领的等待期已过，设置 0 次上限时不告警 |
| `ripple_transaction_oldest_seconds` | 等待最久的待确认事务年龄，包含首次回查前的等待时间 |

### 消息链路

发送时可用 `message.header("traceId", traceId)` 指定链路。未指定时，消费处理器以当前消息 ID 作为链路起点。在处理器中通过 `RippleTrace.currentId()` 取得当前标识。使用 RippleTemplate 同步、异步、批量发送或准备半事务消息时，下游消息自动继承当前标识，显式指定的标识优先。处理器结束或抛错后恢复原上下文。

可通过 `RippleObserver.Event.traceId()` 将消息 ID、投递次数与业务日志关联。消息 ID、链路 ID 和正文不进入指标标签。自行创建的线程或异步任务需主动传递上下文。此功能不创建 OpenTelemetry Span。

## 运行维护

- 至少一次投递，按消息 ID 或业务键幂等。监听器运行时每隔约三分之一租期续租。进程宕机、网络中断或长暂停可能导致重复执行。自动监听器默认重试
  3 次，超限进入死信。进程崩溃后由租约恢复。
- 使用 StorageEngine 的 pending(topic, group, false) 查询未完成数量，true 查询死信。deadLetters(topic, group, limit) 取得
  ID，排障后 redrive(id, group) 重置尝试次数并重新入队。
- PostgreSQL 和 MySQL 确认后保留消息主体，按需定时调用 purge(截止Instant) 清除创建早于截止时间且所有组已完成的消息。文件模式确认后删除该组投递记录，保留独立历史。
- 消费者默认每 200 ms 空闲轮询。配置 ripple.notifications=true 启用 PostgreSQL LISTEN
  唤醒，需要为长连接额外预留一个连接池槽位，断线时仍有轮询。ripple.enabled=false 关闭自动配置。
- 手工运行 RippleWorker 时需自行管理执行线程。六参数构造器不启用自动续租，需要续租时传入 maxRetries 和
  ScheduledExecutorService。
- 时间参数可通过 ripple.idle-poll-millis（默认 200）、ripple.heartbeat-seconds（10）、
  ripple.purge-interval-seconds（60）和 ripple.shutdown-timeout-seconds（5）调整。非 Spring 场景使用
  BrokerTiming 构造 DefaultBroker。

## 存储插件

文件模式引入同版本 ripple-spring 和 ripple-storage-file，示例见 [pom.xml](ripple-example/pom.xml)。ripple.storage.path 默认
ripple.db。使用本机可写路径，SQLite 适合单机低并发。仅一个插件时自动加载，多个时必须配置 ripple.storage.type 为
postgresql、mysql 或 file。可提供自定义 StorageEngine Bean，或实现 StorageProvider 并通过
META-INF/services/com.ripple.StorageProvider 注册。脱离 Spring 可直接构造 RippleTemplate 和 RippleWorker。

插件类可以标注 `@StorageName("file")`，名称需与 `name()` 一致。发现阶段读取注解，只构造被选中的带注解插件。旧插件仍会实例化以取得名称。重复、空白、未知名称和服务加载错误会中止选择。显式指定 `StorageProvider.select(type, loader)` 可限定发现范围，Spring 使用应用上下文的类加载器。JDBC 事务适配器随存储实例加载，不在进程中共享静态实例。类加载器隔离不提供不可信代码的安全沙箱。

## 配置与错误处理

Spring 在打开内置存储前读取并验证公共配置。消息大小、采样及轮询间隔必须为正数，保留时间、重试次数、并发上限与回查上限不可为负数。即使积压采集关闭，显式设置的采样间隔也需要有效。插件专属参数按需读取，优先使用 `ripple.storage.<插件名>.<选项>`，再读取 `ripple.storage.<选项>`。

参数错误 `RippleArgumentException` 继承 `IllegalArgumentException`，运行状态错误 `RippleException` 继承 `IllegalStateException`。两者都实现 `RippleFailure`。捕获异常后可用 `failure instanceof RippleFailure classified` 判断，再读取 `classified.code()`。业务监听器抛出的运行时异常仍原样传播。

| 错误码 | 含义 |
|---|---|
| `CONFIGURATION`、`INVALID_ARGUMENT` | 配置不合法或调用参数错误 |
| `PLUGIN`、`STORAGE` | 插件发现失败或存储操作异常，可查阅原始异常 |
| `BROKER_CLOSED`、`ACCESS_DENIED` | Broker 已关闭或读写策略禁止操作 |
| `DELIVERY`、`SEQUENCE_GAP` | 投递失败或顺序游标不连续 |
| `TRANSACTION_REQUIRED`、`TRANSACTION_CONFLICT` | 缺少匹配的事务或终态决议冲突 |
| `SUBSCRIPTION_CONFLICT`、`TIMEOUT` | 消费组配置冲突或等待发送、回复超时 |
| `RATE_LIMITED`、`BACKPRESSURE` | 超出发送速率或异步、存储、连接池容量不足 |
| `BACKLOG_FULL`、`CIRCUIT_OPEN` | 预计积压超过上限或写入熔断 |

已有 PostgreSQL 库需更新 [ripple.publish 函数](ripple-storage-postgresql/src/main/resources/ripple.sql)，才能区分主题不可写（SQLSTATE `RP001`）与缺少订阅（`RP002`）。旧函数返回的通用 SQL 异常仍归为 `STORAGE`。错误码不代表可以直接重试，提交结果未知时请先核对业务键或事务状态。

## 验证范围

[计划与验收](PLAN.md) 列出实际测试。当前支持集群、广播、历史回放、请求响应和可选自动清理。生产前请按真实数据规模验证
SQL 执行计划、积压恢复和连接池容量。

## 广播与标签

```java
@RippleListener(topic="prices", group="cache", broadcast=true, tag="update")
public void onPrice(String payload) { /* 刷新本机缓存 */ }
```

每个实例设置唯一且重启后不变的 ripple.instance-id。每个广播实例有独立的持久订阅，首次注册后开始收取，离线时会积压。相同 ID
的多个进程会竞争消费。用 RippleAdmin.broadcast("cache","node-a") 获取对应的实际组名。保留 @broadcast:
前缀供框架使用。退役实例应先停机、处理积压再删除订阅。

发送示例为 `template.send(new Message("prices","42").header("tag","update").header("traceId","abc"))`
。标签为精确匹配，不匹配时跳过业务方法并确认投递。同组应配置一致。消息头随重试、重放保留。

### 多标签与属性过滤

```java
@RippleListener(topic = "orders", group = "billing", tags = {"created", "paid"},
        selector = "amount >= 100 AND (region = 'CN' OR region = 'EU')")
public void bill(String payload) {
    // 处理订单
}
```

`tag` 与 `tags` 取并集，再与 `selector` 取交集。表达式只读取消息头，字段名区分大小写。支持十进制数、单引号字符串、比较符 `= != <> > >= < <=`、括号、AND 和 OR。AND 优先于 OR，缺失属性或数字转换失败时该比较不匹配。最多 2048 字符、128 个词元。过滤发生在认领后、反序列化之前，不会减少存储投递行数。

同一主题和实际消费组的首次注册会固定标签、表达式、严格顺序、幂等及跳过死信策略。不同实例配置冲突时拒绝启动。预建组使用 `provision`，两参数 `subscribe` 和手动消费会注册无过滤配置。更改过滤规则时应停用旧消费者并使用新组，或排空后删除旧组再注册。直接调用底层 claim 不执行监听器过滤。

### 第十三 / 第十五阶段升级

先停止旧版本消费者。PostgreSQL 已有库执行 [ripple.sql](ripple-storage-postgresql/src/main/resources/ripple.sql) 末尾的订阅表增列、回复表及索引语句。MySQL 已有库按需执行 [upgrade-phase13.sql](ripple-storage-mysql/src/main/resources/upgrade-phase13.sql) 与 [upgrade-phase15.sql](ripple-storage-mysql/src/main/resources/upgrade-phase15.sql)。新库直接执行完整建表脚本。SQLite 由应用自动迁移到版本 9，控制台只打开已升级的文件。旧订阅首次注册时绑定配置，全部读端升级后再开启压缩。

### 基准压测

项目提供独立模块 `ripple-benchmark`（不进入 `ripple-bom`）。在已安装 PostgreSQL 17 工具的本机可直接运行 `bash bench.sh --mode=all --messages=5000 --notifications=true`（自动拉起隔离临时 PG 实例并在退出时清理），或通过 `java -jar ripple-benchmark/target/ripple-benchmark-0.2.0-SNAPSHOT.jar --storage=postgresql|mysql|file --url=... --user=... --password=...` 连接目标测试库。

### 发送策略与压缩

```properties
ripple.producer.max-retries=2
ripple.producer.retry-backoff-millis=100
ripple.producer.send-timeout-millis=3000
ripple.storage.compression-threshold-bytes=4096
```

默认重试次数、发送超时和压缩阈值均为 0，即关闭。重试间隔默认 100 毫秒。发送和批量发送仅在每条消息都带业务键且遇到可识别的瞬时数据库故障时重试。外层 Spring JDBC 事务中的同步发送保持原线程，不使用额外超时线程和自动重试。异步发送不继承调用方事务。

启用发送超时后每个 Broker 最多并行 16 个有时限的发送任务，满载时立即拒绝。超时覆盖存储操作和退避等待，不含调用方异步执行器排队。超时只表示调用方停止等待，数据库可能已经提交，请用同一业务键核对或重试。

内置存储在 UTF-8 正文达到阈值且不超过 64 MiB 时尝试 GZIP，仅在 Base64 编码及标记后仍有收益时压缩。读取、回放与事务回查自动解压。消息大小限制仍按原文计算。

### 手动消费与请求响应

```java
RippleConsumer consumer = template.consumer("orders", "manual");
for (StorageEngine.Delivery delivery : consumer.receive(32, Duration.ofSeconds(30))) {
    if (!consumer.ack(delivery)) {
        // 租约失效，业务处理应支持幂等
    }
}
```

receive 非阻塞，第二个参数是租约时长。每次认领 1～256 条，逐条调用 ack、renew、retry 或 deadLetter。手动消费需主动续租和决定重试次数。旧租约不能更新已重新认领的投递。

```java
// 先在服务端注册监听器
@RippleListener(topic = "quote", group = "pricing")
public void quote(StorageEngine.Delivery request) {
    template.reply(request, "42");
}

// 在客户端方法中调用
String price = template.request(new Message("quote", "product-1"), Duration.ofSeconds(3));
```

客户端与服务端共享同一存储。请求使用独立 UUID，不能带业务键，也不能在外层 JDBC 事务内同步等待。可调用 `requestAsync(message, timeout, executor)`。首个未超时的回复生效，重复或迟到回复返回 false。请求端每 25 毫秒轮询一次，退出时释放记录，崩溃遗留的过期记录在下一次请求时清理。回复时限不会取消已发出的请求，也不能打断阻塞中的数据库调用。

## 管理、查询和回放

使用 `admin.byBusinessKey(topic, key, from, limit)` 或 `admin.byTraceId(topic, traceId, from, limit)` 精确查找历史元数据，控制台消息历史也支持这两种查询。没有显式 Trace ID 时使用消息 UUID。查询从指定序号开始，最多返回 1000 条。当前实现扫描主题内编码后的消息头，大主题应控制查询频率。

`admin.resetAt(topic, group, instant)` 在管理锁内定位首条创建时间不早于指定毫秒的保留消息，从该序号重建投递。没有匹配记录时会清空该组待投递记录。存在有效租约时拒绝重置。请先暂停消费并核实时间，回放不会清除幂等键。

```java
RippleAdmin admin = template.storage().admin();
List<RippleAdmin.Topic> ranking = admin.topics();
List<RippleAdmin.Group> progress = admin.groups("prices");
List<RippleAdmin.Entry> page = admin.messages("prices", 0, 50);
List<RippleAdmin.Client> clients = admin.clients(Instant.now().minusSeconds(30));
if (!page.isEmpty()) {
    UUID id = page.get(0).id();
    Optional<RippleAdmin.Entry> original = admin.find(id);
    List<RippleAdmin.Trace> attempts = admin.trace(id);
}
```

- topics 按留存消息量降序排列，包含最小和最大序号。groups 返回每组未完成数（含死信）、最早未完成位点（无积压为
  0）、死信数。位点为全库递增序号，允许空洞。分页下一次从末条 offset + 1 开始。
- 用 createTopic 创建主题，storage.provision 预建组与订阅。rule 设置 FULL、READ、WRITE、DENY，限制发送与新认领，已有租约仍可确认。deleteGroup
  拒绝删除积压组，deleteTopic 要求已无订阅和历史。
- **重置会替换目标内的待处理和死信状态**。先停消费者，核对留存范围并确保下游幂等。admin.reset(topic, group, from) 按组重建从
  from 开始（含）的全部留存消息，admin.resetTopic(topic, from) 在一个事务内重置该主题全部组。0 表示全部留存历史，超过最大位点会跳过全部历史。保留原消息
  ID 及投递时间。有效租约存在时整次拒绝。操作会短暂阻塞写入，适合维护窗口。
- Spring 监听器每 10 秒上报心跳，用 clients 的截止时间过滤离线实例。发送线程见 Entry.sender，消费线程和
  START、ACK、RETRY、DEAD、TIMEOUT 见 trace。超过 leaseMillis 触发 WARN 和 TIMEOUT，不会中断消费者。轨迹采用尽力写入，手工
  claim/ack 不自动记录，告警通过应用日志接入现有监控。
- ripple.retention-seconds 默认 0，关闭自动删除。正数开启后首次约 1 秒执行，此后每轮结束约 60
  秒再执行。按消息创建时间清除所有组都已确认的过期历史；待消费、延时和死信会保留。清理作用于整个存储，建议只在一个实例配置。清理后无法回放。


## 独立控制台

`ripple-console` 是独立的 Java 17 应用。只绑定本机 127.0.0.1，默认端口 8787。无需启动独立 Broker，业务应用不需要依赖控制台模块。通过环境变量选择一个存储。以下示例使用 demo.sh 已创建的 SQLite 文件。

```bash
mvn -pl ripple-console -am package
export RIPPLE_CONSOLE_STORAGE=file
export RIPPLE_CONSOLE_FILE="$PWD/ripple-demo.db"
export RIPPLE_CONSOLE_TOKEN="$(openssl rand -hex 32)"
java -jar ripple-console/target/ripple-console-0.2.0-SNAPSHOT.jar
```

浏览器访问 [本机控制台](http://127.0.0.1:8787)，登录时使用同一令牌，可从启动终端的环境变量安全复制。令牌必须为 24 到 256 位非空格可打印 ASCII 字符，页面只在内存中使用，刷新或退出后需要重新输入。请勿把令牌放在 URL、日志或版本库中。

| 环境变量 | 用途 |
|---|---|
| RIPPLE_CONSOLE_STORAGE | postgresql（默认）、mysql 或 file |
| RIPPLE_CONSOLE_URL | JDBC 地址，按选定插件使用 PostgreSQL 或 MySQL 地址 |
| RIPPLE_CONSOLE_USER / RIPPLE_CONSOLE_PASSWORD | JDBC 用户及密码，查看时建议使用只读账号 |
| RIPPLE_CONSOLE_FILE | SQLite 现有文件路径。控制台不建表、不执行迁移，需先用同版本应用升级。文件插件使用读写连接及事务锁 |
| RIPPLE_CONSOLE_PORT | 默认 8787 |
| RIPPLE_CONSOLE_WRITABLE | 默认 false。显式开启后可单条重投死信，需要对应数据库权限和页面确认 |
| RIPPLE_CONSOLE_DECISIONS | 默认 false。独立授权人工提交、回滚和恢复回查，开启后持有控制台令牌的人都可执行 |

“待确认事务”按下次回查时间列出所有主题的前 100 条，不显示正文及消息头。决议前先核实外部业务结果。提交会发布消息，回滚会清空预备正文。恢复回查会立即重新开放本轮次数额度，需有对应的回查器才能自动继续。操作校验事务 ID 和页面读取的版本，过期时请刷新。版本号在认领及恢复时递增，页面单列本轮认领次数。

页面支持切换主题、查看积压与死信、分页浏览消息元数据、按 UUID 查询投递轨迹、查看最近 60 秒活跃实例。死信面板每次最多查看前 100 条。接口不返回消息正文和完整消息头，仍需保护主题、实例和链路信息。重投可能再次执行下游业务，请先确认业务幂等。

## 统一版本管理

使用 `ripple-bom` 管理 SDK 模块版本。先在本地安装对应版本，再在宿主 Maven 工程中导入 BOM。示例见 [smoke/pom.xml](smoke/pom.xml)。

```xml
<dependencyManagement>
    <dependencies>
        <dependency>
            <groupId>com.ripple</groupId>
            <artifactId>ripple-bom</artifactId>
            <version>0.2.0-SNAPSHOT</version>
            <type>pom</type>
            <scope>import</scope>
        </dependency>
    </dependencies>
</dependencyManagement>
```

随后在 dependencies 中引入需要的 RippleMQ 模块，可省略各自版本号。当前开发版本未公开发布。候选版本构建和兼容性检查见 [本地发版演练](release/README.md)。
