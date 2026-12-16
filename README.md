# RippleMQ 0.2.0-SNAPSHOT

Java 17 嵌入式消息队列，适配 Spring Boot 3.5。默认 Starter 使用 PostgreSQL，也可选择 MySQL 或单机 SQLite 文件。无需独立
Broker、Redis 或 Quartz。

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
storage.subscribe(topic, group) 注册所有目标组，或先启动消费者。无订阅会拒绝写入，新组不补历史消息。同一应用内每个主题和组只声明一个方法，用
concurrency 控制并行度。不要给持久化监听器标 @Async，方法返回即视为成功。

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

## 事务和同步语义

- send 返回 UUID，表示写入成功。若有外层事务，以最终提交为准。sendAsync 使用调用者提供的线程池，不传播 Spring
  事务。两者都不等待业务消费结果。
- 本地同步和异步事件使用 Spring 原生 @EventListener 与 @EnableAsync、@Async。仅显式发布
  `publisher.publishEvent(new RippleEventBridge.Outbox(message))` 会触发持久化桥接。
- PostgreSQL 或 MySQL 下，可在 @Transactional 方法中直接 send 或同步发布 Outbox，与业务 JDBC
  写入共享同一数据源和事务管理器。请保持默认同步事件分发并传播异常。文件插件不加入外层业务事务。
- 同主题同键按存储写入顺序串行投递。并发发送不存在调用顺序保证。延时、重试或死信队头会阻塞同键。延时时间为最早可投递时间，需保证应用和数据库时钟同步。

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

## 存储插件

文件模式引入同版本 ripple-spring 和 ripple-storage-file，示例见 [pom.xml](ripple-example/pom.xml)。ripple.storage.path 默认
ripple.db。使用本机可写路径，SQLite 适合单机低并发。仅一个插件时自动加载，多个时必须配置 ripple.storage.type 为
postgresql、mysql 或 file。可提供自定义 StorageEngine Bean，或实现 StorageProvider 并通过
META-INF/services/com.ripple.StorageProvider 注册。脱离 Spring 可直接构造 RippleTemplate 和 RippleWorker。

## 验证范围

[计划与验收](PLAN.md) 列出实际测试。当前支持集群、广播、历史回放和可选自动清理。分布式事务回查、请求响应和图形管理控制台未实现。生产前请按真实数据规模验证
SQL 执行计划、积压恢复和连接池容量。

## 从上一版升级

PostgreSQL 请先停止旧实例、备份库并在同一数据库重新执行 ripple.sql，再升级所有实例。旧数据没有发送线程或自定义头。SQLite
首次打开时自动建历史表并导入尚未确认的记录，旧版已删除的记录无法恢复。请勿让不同版本并行写同一个文件。已安装同版本 SNAPSHOT
的应用需重新构建可执行包。

### 广播与标签

```java
@RippleListener(topic="prices", group="cache", broadcast=true, tag="update")
public void onPrice(String payload) { /* 刷新本机缓存 */ }
```

每个实例设置唯一且重启后不变的 ripple.instance-id。每个广播实例有独立的持久订阅，首次注册后开始收取，离线时会积压。相同 ID
的多个进程会竞争消费。用 RippleAdmin.broadcast("cache","node-a") 获取对应的实际组名。保留 @broadcast:
前缀供框架使用。退役实例应先停机、处理积压再删除订阅。

发送示例为 `template.send(new Message("prices","42").header("tag","update").header("traceId","abc"))`
。标签为精确匹配，不匹配时跳过业务方法并确认投递。同组应配置一致。消息头随重试、重放保留。

### 管理、查询和回放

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
- 用 createTopic 创建主题，storage.subscribe 创建组与订阅。rule 设置 FULL、READ、WRITE、DENY，限制发送与新认领，已有租约仍可确认。deleteGroup
  拒绝删除积压组，deleteTopic 要求已无订阅和历史。
- **重置会替换目标内的待处理和死信状态**。先停消费者，核对留存范围并确保下游幂等。admin.reset(topic, group, from) 按组重建从
  from 开始（含）的全部留存消息，admin.resetTopic(topic, from) 在一个事务内重置该主题全部组。0 表示全部留存历史，超过最大位点会跳过全部历史。保留原消息
  ID 及投递时间。有效租约存在时整次拒绝。操作会短暂阻塞写入，适合维护窗口。
- Spring 监听器每 10 秒上报心跳，用 clients 的截止时间过滤离线实例。发送线程见 Entry.sender，消费线程和
  START、ACK、RETRY、DEAD、TIMEOUT 见 trace。超过 leaseMillis 触发 WARN 和 TIMEOUT，不会中断消费者。轨迹采用尽力写入，手工
  claim/ack 不自动记录，告警通过应用日志接入现有监控。
- ripple.retention-seconds 默认 0，关闭自动删除。正数开启后首次约 1 秒执行，此后每轮结束约 60
  秒再执行。按消息创建时间清除所有组都已确认的过期历史；待消费、延时和死信会保留。清理作用于整个存储，建议只在一个实例配置。清理后无法回放。

### 第二阶段存储插件升级

实现 StorageProvider 的插件需重新编译，将工厂入口改为 open(StorageContext context)。既有调用方仍可使用 open
(Supplier<DataSource>, Path)。Spring 配置优先读取 ripple.storage.<插件名>.<键>，再回退到 ripple.storage.<键>。例如文件插件使用
ripple.storage.file.path，也兼容 ripple.storage.path。

- context.option("path","ripple.db") 按需取配置。context.require(DataSource.class) 仅在插件请求时获取事务感知的数据源，其他类型从
  Spring 容器获取。
- claim 返回的 Delivery.offset() 是原始消息位点，重试和回放后保持一致。新插件使用六参数构造器。
- 公共 JdbcAdmin 在一个事务内完成组和主题重置。数据库插件实现锁、ID 绑定和重建投递任务的逻辑。非 JDBC 插件直接实现
  StorageEngine 和 RippleAdmin。
- 新增 com.ripple:ripple-storage-tck:0.2.0-SNAPSHOT，仅用于 test 依赖。在隔离空库运行 com.ripple.tck.StoreContract.verify
  (storage) 和 com.ripple.tck.AdminContract.check(storage)。这些测试会创建订阅、重置位点和清理消息，禁止指向业务库。

## 第三阶段消息操作

以下 API 使用 RippleTemplate。一个批次内所有消息共同提交或回滚。返回的 ID 与输入顺序一致，消费顺序只对同主题同排序键保证。

```java
List<UUID> ids = template.sendBatch(List.of(
    new Message("orders", "created").ordered("42"),
    new Message("orders", "timeout").ordered("42").at(Instant.now().plusSeconds(1800))
));
boolean moved = template.reschedule(ids.get(1), "points", Instant.now().plusSeconds(600));
boolean cancelled = template.cancel(ids.get(1), "points");
```

- PostgreSQL 和 MySQL 同步 sendBatch 加入相同数据源上的 Spring JDBC 事务。SQLite 使用单个文件事务。sendBatchAsync(batch,
  executor) 复制输入列表并在指定执行器内发送，不继承调用线程事务。批次必须非空，各主题必须已订阅。第三方插件未实现扩展时会抛
  UnsupportedOperationException。
- sendAt(topic, body, instant) 指定绝对时间。cancel 和 reschedule 只作用于一个组当前轮次尚未认领的投递，返回 false
  表示未更改。已处理、正在执行、等待失败重试或死信状态均不可改。取消队头会释放后续同键消息。改期仅修改该组的下次可见时间。历史记录和
  Message.deliverAt 保留原计划，人工重置位点会按原计划重建，包括此前取消的消息。
- 监听器可使用 @RippleListener(topic="orders", group="points", maxRetries=5, retryMillis=1000, retryMultiplier=2,
  maxRetryMillis=8000)。依次等待 1、2、4、8、8 秒，仍失败则进入死信。默认倍率 1 保持固定间隔。失败重试和死信仍会阻塞同键队头，其他键可继续消费。

### RocketMQ 风格重试

```java
@RippleListener(topic="orders", group="points",
    retryMode=RetryPolicy.Mode.ROCKETMQ, maxRetries=16, retryMillis=1000)
public void process(String body) { /* 业务逻辑 */ }
```

参照 [Apache RocketMQ PushConsumer](https://rocketmq.apache.org/docs/featureBehavior/10consumerretrypolicy/)。无 orderKey
时依次等待 10 秒、30 秒、1 至 10 分钟（逐分钟递增）、20 分钟、30 分钟、1 小时、2 小时，之后保持 2 小时。带 orderKey 时使用
retryMillis 固定间隔，默认 1 秒。maxRetryMillis 可限制最高间隔，retryMultiplier 必须为 1。最大重试次数独立配置，默认
3，首次消费不计入。未设置 retryMode 时沿用原固定或指数退避。Java 调用可用 RetryPolicy.rocketMq(Duration.ofSeconds(1))。

## 第四阶段 · 可靠投递与观测

升级 PostgreSQL 前备份、停旧实例并重新执行本版本 ripple.sql，增加 delivery.skipped、failure_type 和 sequence_cursor。SQLite
在打开时升级队列表。默认仍为非事务消费、失败阻塞同键，保留原有重试策略。

### 消费端 JDBC 事务和连续序号

```java
@RippleListener(topic="balances", group="ledger",
    transactional=true, strictSequence=true,
    retryIntervalsMillis={2000,10000,60000,300000,1800000,7200000})
public void apply(String payload) {
    // 在同一数据源的 Spring JDBC 事务中更新业务表
}
```

发送端用 template.send(new Message("balances", body).sequenced("account-42", 1))。业务端为每个流提供从 1 开始连续且不复用的序号。启用
strictSequence 时，主题、消费组、流共同定位游标。游标变更、业务 JDBC 写入和租约 ACK 共同提交。重复序号直接确认，缺号时回滚等待重试，次数耗尽进入死信。补齐前序后再
redrive 缺口消息。重放和删除订阅不会清空游标，全量重建请使用新组。不得混用 ordered、标签过滤或 SKIP。

transactional 可单独启用。支持 PostgreSQL 和 MySQL 插件，需共用同一个
DataSourceTransactionManager。请勿使用异步监听、另开事务或切换数据源。HTTP 等事务外副作用仍需幂等。SQLite
不支持该事务选项。连接池需为续租、维护及通知留出额外连接。

### 失败处置

retryIntervalsMillis 非空时覆盖 maxRetries 及原重试模式，数组长度就是重试次数。抛出 UnprocessableMessageException
会直接进入终态。默认 BLOCK 保留死信并阻塞同键。显式配置 failurePolicy=RippleListener.FailurePolicy.SKIP
会保留死信同时放行后续消息，补跑可能发生在后续业务之后。storage.failure(id,group) 查询终态异常类名，不保存异常正文，重新投递时清除。管理重置会覆盖死信状态。

### 指标与验证

Spring 容器提供 MeterRegistry 时自动记录 ripple.events 计数和 ripple.delivery 耗时。标签为 action、topic、group，广播组归并为
broadcast。APPEND 表示写入调用成功，外层事务仍可能回滚。事件关联可注册 RippleObserver Bean 或 broker.observe，使用消息头
traceId。观察器需快速返回，不要在回调内阻塞。关闭 Broker 先停止各订阅认领，再共享 5 秒等待在途任务，超时请求中断。

运行 bash verify.sh clean install -Dripple.load.messages=2400。每个存储先逐条写入，再用 6 个线程按 12
个键认领和确认，检查每键顺序、总量和积压。LOAD 输出为本地单次耗时，不代表生产吞吐。故障用例覆盖 ACK
异常、失效租约、进程退出、异常观察器和停机排空。未验证跨机故障切换、长期稳态负载或外部服务副作用。
