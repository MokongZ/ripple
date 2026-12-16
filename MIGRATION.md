# EMS 到 RippleMQ

基线为 stateIs0/ems 的 617ba5d90fb502239371e39cd5636603e06d0fbc 和本地 RippleMQ 0.1.0-SNAPSHOT。源码在新目录维护，Maven 发布坐标使用 com.ripple 和 0.2.0-SNAPSHOT。不要同时引入两个版本。原 EMS 包名已改变，调用方必须更新 import 并重新编译。未找到单独的 LICENSE 文件，公开分发前请确认授权。

## 快速接入

使用 [README](README.md) 中的 Starter 和建表脚本。注入 SimpleConsumerFactory、SimpleProducerFactory、StreamAdmin 或它们的实现。下面的两个 factory 都由 Spring 的 RippleClient 提供。Java SDK 也可直接用 try-with-resources 管理 DefaultBroker，再构造 RippleClient。

```java
import com.ripple.api.*;

SimpleConsumer consumer = consumerFactory.create("points", "orders", 2, GroupType.CLUSTER);
consumer.register(batch -> {
    Msg msg = batch.get(0);
    System.out.println(msg.getMsgId() + " " + msg.getBody());
    return ConsumerResult.success();
});
consumer.start();

SimpleProducer producer = producerFactory.create();
SendResult receipt = producer.send(Msg.builder()
        .topic("orders").tags("created").body("42").build());
```

在应用退出时调用 consumer.stop()，Spring 上下文关闭也会回收 Broker 管理的全部订阅。先注册订阅再发送。失败返回 ConsumerResult.fail() 或抛异常，空返回也触发重投。方法每次收到一条消息。同步发送等待写入，事务提交后才对消费者可见。发送失败抛异常，未复刻 EMS 的随机权限检查。生产端属性使用字符串 Properties，tags 对应 tag 头。

## 模块与行为边界

| 模块 | 迁移内容 |
|---|---|
| ripple-api | EMS 工厂、生命周期、消息、监听器、消费结果、管理及监控 DTO，保留原作者注释。另有不可变 Message |
| ripple-spi | StorageEngine、StorageProvider、RippleAdmin，隔离物理存储 |
| ripple-client | EMS 的 SimpleConsumerImpl、SimpleProducerImpl 和客户端契约。重写 ConsumerClientImpl、ProducerClientImpl，显式注入 Broker |
| ripple-core | 按 EMS 生命周期和客户端注册职责重构 DefaultBroker，托管每个订阅的线程池、心跳、续租、通知、停机和清理。StreamAdminImpl 适配两种引擎 |
| ripple-storage-jdbc | 公共 SQL 管理和回放实现 |
| ripple-storage-postgresql、ripple-storage-file | 复用已验证的 PostgreSQL 与 SQLite 引擎，两种模式都使用租约确认 |
| ripple-spring、ripple-spring-boot-starter | 监听器和工厂共享同一个 Broker。注解扫描保留在 Spring 模块 |

## 兼容范围

- EMS 风格接口和新 API 共享数据，使用 UUID 消息 ID。offset 为存储序号，允许空洞。dbId 不再暴露。consumerTimes 从 1 开始。程序化 EMS 消费直接读取 Delivery.offset()，无需另查历史。插件应在认领时返回原始消息位点，兼容旧五参数构造器时位点默认为 0。
- ripple.max-message-bytes 默认 4194304，按 UTF-8 正文字节数校验。ripple.rule 是当前 Broker 的固定权限，取 FULL、WRITE、READ 或 DENY。主题权限另由存储执行。直接调用存储 SPI 不经过 Broker 配置。
- ripple.client.auto-create 默认 true，控制程序化 EMS 消费者注册。设为 false 时须预先创建订阅。ripple.client.max-retries 默认 3。广播需稳定 ripple.instance-id。Spring 注解使用自己的重试参数。
- StreamAdmin 的 getEmsRule 读取本实例配置。分组可跨主题同名，deleteGroup 遇到多义名称拒绝执行。请用 RippleAdmin.deleteGroup(topic, group) 指定目标。监控中的 minOffset 表示最早未完成位置，maxOffset 为主题留存上界。
- resetTopicOffset 按包含起始位点的语义重建全部订阅，存在有效租约时拒绝。重试和死信是投递状态，不支持以特殊类型创建主题。消费数据、旧 MySQL 表和 Redis 位点没有自动迁移。
- 顺序、延时、异步发送和本地事务沿用 RippleTemplate。旧的 Redis 锁、Quartz、MyBatis 和本地广播位点文件不再使用。暂停消费者后心跳按时间窗口过期。

## 验收

bash verify.sh clean install 使用隔离 PostgreSQL、临时 SQLite 文件和独立 Starter 示例。19 项测试通过，包括 EmsClientTest、PostgresTest.migratedClient、两套 API 双向投递、订阅重复启停、超额消息拒绝、管理权限、消费失败重投、广播、进程崩溃恢复和事务回滚。测试没有启动旧 EMS 进行双系统差分，也没有执行生产数据库迁移或长时间负载测试。

## EMS 主源码逐类去向

| EMS 类 | 去向 |
|---|---|
| ConsumerResult | 迁移至 [ConsumerResult](ripple-api/src/main/java/com/ripple/api/ConsumerResult.java) |
| EmsSystemConfig | RippleAutoConfiguration 实例配置 |
| GroupType | 迁移至 [GroupType](ripple-api/src/main/java/com/ripple/api/GroupType.java) |
| LifeCycle | 迁移至 [LifeCycle](ripple-api/src/main/java/com/ripple/api/LifeCycle.java) |
| Msg | 迁移至 [Msg](ripple-api/src/main/java/com/ripple/api/Msg.java) |
| SendResult | 迁移至 [SendResult](ripple-api/src/main/java/com/ripple/api/SendResult.java) |
| SimpleConsumer | 迁移至 [SimpleConsumer](ripple-api/src/main/java/com/ripple/api/SimpleConsumer.java) |
| SimpleConsumerFactory | 迁移至 [SimpleConsumerFactory](ripple-api/src/main/java/com/ripple/api/SimpleConsumerFactory.java) |
| SimpleListener | 迁移至 [SimpleListener](ripple-api/src/main/java/com/ripple/api/SimpleListener.java) |
| SimpleProducer | 迁移至 [SimpleProducer](ripple-api/src/main/java/com/ripple/api/SimpleProducer.java) |
| SimpleProducerFactory | 迁移至 [SimpleProducerFactory](ripple-api/src/main/java/com/ripple/api/SimpleProducerFactory.java) |
| StreamAdmin | 迁移至 [StreamAdmin](ripple-api/src/main/java/com/ripple/api/StreamAdmin.java) |
| MonitorClient | 迁移至 [MonitorClient](ripple-api/src/main/java/com/ripple/api/monitor/MonitorClient.java) |
| MonitorGroup | 迁移至 [MonitorGroup](ripple-api/src/main/java/com/ripple/api/monitor/MonitorGroup.java) |
| MonitorTopic | 迁移至 [MonitorTopic](ripple-api/src/main/java/com/ripple/api/monitor/MonitorTopic.java) |
| EmsEmptyList | 未引入旧实现或其专用工具 |
| IPv4AddressUtil | 未引入旧实现或其专用工具 |
| PIDUtil | 未引入旧实现或其专用工具 |
| TopicConstant | 迁移至 [TopicConstant](ripple-api/src/main/java/com/ripple/api/simple/util/TopicConstant.java) |
| Broker | DefaultBroker 与 RippleAutoConfiguration |
| LockFailException | 未引入旧实现或其专用工具 |
| RedisClient | 未引入旧实现或其专用工具 |
| StreamLock | 未引入旧实现或其专用工具 |
| JsonUtil | RippleJson |
| NamedThreadFactory | 改写至 [NamedThreadFactory](ripple-api/src/main/java/com/ripple/api/util/NamedThreadFactory.java) |
| SpiFactory | StorageProvider 与 Spring Bean |
| VirtualBrokerFactory | DefaultBroker 与 RippleAutoConfiguration |
| SimpleConsumerImpl | 改写至 [SimpleConsumerImpl](ripple-client/src/main/java/com/ripple/client/api/impl/SimpleConsumerImpl.java) |
| SimpleProducerImpl | 改写至 [SimpleProducerImpl](ripple-client/src/main/java/com/ripple/client/api/impl/SimpleProducerImpl.java) |
| BroadcastConsumerRunner | RippleWorker 与 StorageEngine 的认领、确认及重试 |
| ClusterConsumerRunner | RippleWorker 与 StorageEngine 的认领、确认及重试 |
| ConsumerClientImpl | 改写至 [ConsumerClientImpl](ripple-client/src/main/java/com/ripple/client/impl/ConsumerClientImpl.java) |
| ProducerClientImpl | 改写至 [ProducerClientImpl](ripple-client/src/main/java/com/ripple/client/impl/ProducerClientImpl.java) |
| CollectionUtils | 未引入旧实现或其专用工具 |
| ConsumerClient | 迁移至 [ConsumerClient](ripple-client/src/main/java/com/ripple/client/support/ConsumerClient.java) |
| ProducerClient | 迁移至 [ProducerClient](ripple-client/src/main/java/com/ripple/client/support/ProducerClient.java) |
| Cache | 未引入旧实现或其专用工具 |
| DistributeLock | 未引入旧实现或其专用工具 |
| DistributeLockFactory | 未引入旧实现或其专用工具 |
| NormalRedisClientSpiImpl | 未引入旧实现或其专用工具 |
| NormalRedissonStreamLock | 未引入旧实现或其专用工具 |
| SpringBootRedisConfig | 未引入旧实现或其专用工具 |
| EmsBrokerBoot | DefaultBroker 与 RippleAutoConfiguration |
| AssemblyEmsSystemConfig | RippleAutoConfiguration 实例配置 |
| BrokerPullProcessor | RippleWorker 与 StorageEngine 的认领、确认及重试 |
| BrokerSpiFactoryImpl | StorageProvider 与 Spring Bean |
| DefaultBroker | 改写至 [DefaultBroker](ripple-core/src/main/java/com/ripple/DefaultBroker.java) |
| MySQLEmsSystemConfig | RippleAutoConfiguration 实例配置 |
| QuartzStdScheduler | DefaultBroker 与 RippleAutoConfiguration |
| SendMsgProcessor | DefaultBroker 与 RippleAutoConfiguration |
| StreamAdminImpl | 改写至 [StreamAdminImpl](ripple-core/src/main/java/com/ripple/StreamAdminImpl.java) |
| AutowiringSpringBeanJobFactory | 未引入旧实现或其专用工具 |
| BaseMsgClean | DefaultBroker 定时调用 StorageEngine.purge |
| Cost | 未引入旧实现或其专用工具 |
| DeadMsgCleanImpl | DefaultBroker 定时调用 StorageEngine.purge |
| DruidConnectionProvider | 未引入旧实现或其专用工具 |
| LogCleanImpl | DefaultBroker 定时调用 StorageEngine.purge |
| MsgCleanImpl | DefaultBroker 定时调用 StorageEngine.purge |
| RetryLogCleanImpl | DefaultBroker 定时调用 StorageEngine.purge |
| DeadMsgService | RippleWorker 与 StorageEngine 的认领、确认及重试 |
| DuplicateKeyExceptionClosure | 未引入旧实现或其专用工具 |
| GroupClientTableProcessor | DefaultBroker 与 RippleAutoConfiguration |
| GroupClientTableService | DefaultBroker 与 RippleAutoConfiguration |
| LogService | 存储插件 SQL 与 JdbcAdmin |
| MsgService | 存储插件 SQL 与 JdbcAdmin |
| RetryMsgService | RippleWorker 与 StorageEngine 的认领、确认及重试 |
| LockFactory | 未引入旧实现或其专用工具 |
| LockKeyFixString | 未引入旧实现或其专用工具 |
| DeadMsg | 存储插件 SQL 与 JdbcAdmin |
| GroupClientTable | 存储插件 SQL 与 JdbcAdmin |
| RetryMsg | RippleWorker 与 StorageEngine 的认领、确认及重试 |
| SimpleGroup | 存储插件 SQL 与 JdbcAdmin |
| SimpleMsg | 存储插件 SQL 与 JdbcAdmin |
| SimpleStreamSystemConfig | RippleAutoConfiguration 实例配置 |
| SimpleTopic | 存储插件 SQL 与 JdbcAdmin |
| TopicGroupLog | 存储插件 SQL 与 JdbcAdmin |
| BaseDO | 存储插件 SQL 与 JdbcAdmin |
| DeadMsgMapper | 存储插件 SQL 与 JdbcAdmin |
| GroupClientTableMapper | 存储插件 SQL 与 JdbcAdmin |
| RetryMsgMapper | RippleWorker 与 StorageEngine 的认领、确认及重试 |
| SimpleGroupMapper | 存储插件 SQL 与 JdbcAdmin |
| SimpleMsgMapper | 存储插件 SQL 与 JdbcAdmin |
| SimpleStreamSystemConfigMapper | RippleAutoConfiguration 实例配置 |
| SimpleTopicMapper | 存储插件 SQL 与 JdbcAdmin |
| TopicGroupLogMapper | 存储插件 SQL 与 JdbcAdmin |
| GroupLastOffsetStoreTask | 存储插件 SQL 与 JdbcAdmin |
| TopicLastOffsetStoreTask | 存储插件 SQL 与 JdbcAdmin |
| ClientTimeoutChecker | RippleWorker 与 StorageEngine 的认领、确认及重试 |
| SimpleMsgWrapper | 未引入旧实现或其专用工具 |
| ClientTimeoutCheckerImpl | RippleWorker 与 StorageEngine 的认领、确认及重试 |
| RetryMsgHandlerTask | RippleWorker 与 StorageEngine 的认领、确认及重试 |
| RetryMsgQueue | RippleWorker 与 StorageEngine 的认领、确认及重试 |
| RetryMsgWriteProcess | RippleWorker 与 StorageEngine 的认领、确认及重试 |
| RetryTaskLockSupport | RippleWorker 与 StorageEngine 的认领、确认及重试 |
| IOUtils | 未引入旧实现或其专用工具 |
| RedisKeyFixString | 未引入旧实现或其专用工具 |
| StringUtil | 未引入旧实现或其专用工具 |
