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
- 时间参数可通过 ripple.idle-poll-millis（默认 200）、ripple.heartbeat-seconds（10）、
  ripple.purge-interval-seconds（60）和 ripple.shutdown-timeout-seconds（5）调整。非 Spring 场景使用
  BrokerTiming 构造 DefaultBroker。

## 存储插件

文件模式引入同版本 ripple-spring 和 ripple-storage-file，示例见 [pom.xml](ripple-example/pom.xml)。ripple.storage.path 默认
ripple.db。使用本机可写路径，SQLite 适合单机低并发。仅一个插件时自动加载，多个时必须配置 ripple.storage.type 为
postgresql、mysql 或 file。可提供自定义 StorageEngine Bean，或实现 StorageProvider 并通过
META-INF/services/com.ripple.StorageProvider 注册。脱离 Spring 可直接构造 RippleTemplate 和 RippleWorker。

## 验证范围

[计划与验收](PLAN.md) 列出实际测试。当前支持集群、广播、历史回放和可选自动清理。分布式事务回查、请求响应和图形管理控制台未实现。生产前请按真实数据规模验证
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

## 管理、查询和回放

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
