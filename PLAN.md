# RippleMQ 实施计划

新建 Java 17 Maven 工程，保留原 EMS。首版采用显式消费组，PostgreSQL 为默认存储。语义为至少一次，业务按消息 ID 做幂等。

1. 核心接口和存储契约。发送确认只代表写入，外层事务仍可能回滚。异步发送使用调用方指定的线程池，不继承事务。
2. PostgreSQL 插件。消息和各组投递记录一起写入，同一主题及顺序键串行分配序号。按组认领，延时和重试共享可见时间。严格 FIFO
   在队头失败时阻塞。过期租约不得确认。
3. Spring Boot 集成。同步本地事件、异步发布、显式事件桥接和共享数据源的事务消息。验证回滚后消息不可见。
4. 后续增加注解消费者、自动续租、死信及人工恢复、保留策略与监控。抽出跨引擎契约测试，再接入文件引擎和独立基础
   Starter。分布式事务回查和请求响应暂缓。

首版验收使用隔离 PostgreSQL，覆盖跨组独立消费、并发认领、同键阻塞、不同键并行、延时、重试、旧租约和事务回滚。生产前仍需进程崩溃恢复和负载测试。

## 0.1.0 验收记录

执行 bash verify.sh clean install，13 项测试通过，无跳过。另有独立应用验证。

| 需求                                       | 证据                                                                                  |
|--------------------------------------------|---------------------------------------------------------------------------------------|
| 插件选择、文件重开、死信和重放             | FileContractTest、StoreContract                                                       |
| 同键顺序、延时、旧租约、分组隔离、异步发送 | PostgresTest、StoreContract                                                           |
| 两种引擎并发验证                           | StoreContract 对各引擎分别运行 6 线程、12 个键、240 条消息，核对顺序和总数            |
| 跨进程恢复                                 | PostgresTest.crashedConsumerRedelivery 在子 JVM 认领后强制退出，父进程重新认领相同 ID |
| 事件与事务                                 | LocalEventsTest、PostgresTest.atomicBusinessWrite、springOutbox                       |
| 自动监听、续租、唤醒、清理                 | automaticListenerAndRenewal、wakeAfterCommit、contract                                |
| 无服务文件模式与默认 PostgreSQL Starter    | ExampleTest、demo.sh、smoke 独立工程                                                  |

本版保留策略和监控通过 purge、pending、deadLetters API 提供，调度由宿主应用管理。并发测试用于验证正确性，未进行持续吞吐基准、数据库故障切换或断电测试。

## EMS 功能补齐验收

最新 bash verify.sh clean install 共 16 项，无跳过，独立 PostgreSQL 示例通过。两种引擎均运行
AdminContract，覆盖权限、订阅、积压和排序计数、元数据、发送消费线程、活跃租约保护、组与主题回放和清理。PostgresTest.twoApplications
启动两个 Spring 上下文验证广播、标签和心跳，automaticListenerAndRenewal 检查超时事件，scheduledRetention
检查定时清理并保护延时消息。独立示例每次 clean package 防止沿用旧版 SNAPSHOT。管理能力通过 Java API 提供，未提供图形界面。
