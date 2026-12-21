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
| 三种引擎并发验证                           | StoreContract 对各引擎分别运行 6 线程、12 个键、240 条消息，核对顺序和总数            |
| 跨进程恢复                                 | PostgresTest.crashedConsumerRedelivery 在子 JVM 执行 ACK 后、提交前强制退出，父进程接管并检查业务写入 |
| 事件与事务                                 | LocalEventsTest、PostgresTest.atomicBusinessWrite、springOutbox                       |
| 自动监听、续租、唤醒、清理                 | automaticListenerAndRenewal、wakeAfterCommit、contract                                |
| 无服务文件模式与默认 PostgreSQL Starter    | ExampleTest、demo.sh、smoke 独立工程                                                  |

本版保留策略和监控通过 purge、pending、deadLetters API 提供，调度由宿主应用管理。并发测试用于验证正确性，未进行持续吞吐基准、数据库故障切换或断电测试。

## EMS 功能补齐验收

使用隔离 PostgreSQL 并按 README 配置 MySQL、Redis 测试环境后，执行 `bash verify.sh clean install`。三种引擎均运行
AdminContract，覆盖权限、订阅、积压和排序计数、元数据、发送消费线程、活跃租约保护、组与主题回放和清理。PostgresTest.twoApplications
启动两个 Spring 上下文验证广播、标签和心跳，automaticListenerAndRenewal 检查超时事件，scheduledRetention
检查定时清理并保护延时消息。独立示例每次 clean package 防止沿用旧版 SNAPSHOT。管理 API 由独立控制台复用。

## 第五阶段 · 故障恢复验收

- `StoreContract.verifyLeaseTakeover` 在 PostgreSQL、MySQL 和 SQLite 上检查租约到期后的接管。旧消费者不能续租、重试、确认或写入死信。同键下一条消息必须等待新持有者确认。
- `PostgresTest.crashedConsumerRedelivery` 在独立 JVM 中写入消费幂等键、业务记录并执行 ACK，随后在提交前终止进程。接管者必须收到相同 ID，第二次投递成功后只有一条业务记录。
- `PostgresTest.rejectedAckRollsBackDedupAndBusinessWriteBeforeRetry` 在第一次消费时使 ACK 失效，校验自动重试后仅第二次写入生效。
- `ReliabilityTest.pollingRecoversAfterTransientStorageErrors` 连续两次在认领前注入异常，校验轮询恢复且未消耗业务重试次数。
- `MysqlTest.lostNotificationsDoNotFailCommittedSends` 在协调接口注入监听及通知异常，校验数据库写入仍返回消息 ID，轮询可以认领和确认。监听注册失败后使用轮询，重启实例可重新注册。

后两项为接口故障注入，不覆盖数据库主从切换、网络分区或 Redis 启动时不可达。

## 第五阶段 · 批量收发与并发上限

按 README 配置隔离测试库后执行 `bash verify.sh clean install -Dripple.load.messages=1200`。StoreContract 逐条路径和批量路径各发送 1,200 条顺序消息，使用 12 个顺序键、6 个消费线程，逐条 ACK。逐条路径使用一个存储实例。批量路径在同一 JVM 内使用两个存储实例，JDBC 插件共用数据源，文件插件共用文件。写入批次为 128，认领上限为 8。检查每键次序、消息 ID 唯一性、总数和最终积压。

| 存储 | 逐条写入 ms | 批量写入 ms | 逐条认领及确认 ms | 批量认领及确认 ms |
|---|---:|---:|---:|---:|
| PostgreSQL | 267 | 72 | 5034 | 1618 |
| SQLite | 1321 | 78 | 2642 | 1760 |
| MySQL | 1619 | 403 | 1532 | 1320 |

以上为本机一次完整回归的耗时，先逐条再批量，未控制缓存预热，包含线程调度和校验开销，不含业务处理。不能据此推断跨机稳态吞吐或延迟分位数。

ReliabilityTest.brokerCapacityAppliesBeforeClaimAcrossSubscriptions 在两个订阅共用一个槽位时阻塞首个处理器，验证另一订阅中的消息仍可取消，释放槽位后恢复消费。

## 第六阶段 · 半事务消息

- TransactionContract 在三种存储上验证预备消息不可见、两个实例并发提交、幂等回滚、相反决议冲突、旧回查结果失效、业务键复用以及无订阅时提交失败后的恢复。
- PostgresTest.commitJoinsBusinessTransaction 验证外层 JDBC 事务回滚同时撤回发布和终态。recoverPreparedAfterRestart 在新 Spring 上下文中依次模拟异常、UNKNOWN 和 COMMIT。
- MysqlTest.notifyOnlyOnFirstTransactionCommit 验证准备和回滚不发送通知，重复提交仅触发一次通知调用。
- 回查依赖应用能查询可信的业务终态。未实现跨库原子提交、未知结果自动裁决和终态记录清理。

## 第七阶段 · 可观测性

- ObservabilityTest.scrapeBacklogWithoutExposingIdentifiers 使用 PrometheusMeterRegistry 导出真实文本，核对待处理和死信计数、采样时间、投递事件及耗时，验证关闭订阅会注销积压指标。
- ObservabilityTest.transactionCheckerOutcome 检查默认关闭积压采集及 UNKNOWN 回查指标。
- ObservabilityTest.traceFollowsDownstreamMessagesAndClearsOnFailure 覆盖同步、异步、批量和半事务发送，校验显式链路覆盖与消费异常退出后的上下文清理。
- monitoring/ripple.rules.yml 提供四条 Prometheus 告警规则。部署前在目标环境执行 `promtool check rules monitoring/ripple.rules.yml`，验证抓取、阈值和告警路由。


## 第八阶段 · 监控接入验收

原路线的性能与观测工作已分别提前在第五和第七阶段实施。第八阶段验收复用 ObservabilityTest、监控配置元数据和 monitoring/ripple.rules.yml。PrometheusMeterRegistry 真实导出、指标标签隐私和采样注销已测试。告警规则通过 YAML 解析，未接入线上 Prometheus 和 Alertmanager。

## 第九阶段 · 独立管理控制台

ripple-console 通过 SPI 连接三种存储，默认仅本机只读，死信重投单独授权。ConsoleTest 使用 SQLite 临时文件和真实 HTTP 请求验证登录、元数据、轨迹、只读拒绝、二次确认、重投及重复操作冲突。独立可执行 JAR 使用本机 Chrome 在 1350 和 390 像素宽度检查登录、消息列表、轨迹、刷新、退出及页面宽度。浏览器验收使用 SQLite 示例数据。

## 第十阶段 · SDK 和本地发版门禁

- ripple-bom 管理 12 个 SDK 模块，独立 smoke 工程使用 BOM 并运行 PostgreSQL 示例。
- 以 3f3f761 为基线，652 条原始声明保留，当前检查 714 条声明。移除签名反例被拦截。
- 0.2.0-rc.1 在临时工作区完成全工程构建，45 项测试通过，无失败或跳过。生成 52 个制品，另附 LOCAL-ONLY.txt，53 个 SHA-256 校验值全部核对通过。正式版本号和缺失隔离测试服务的反例被拦截。
- 交付范围为本地演练，未执行对外发布、签名、Git 提交、推送或标签操作。复现步骤见 [本地发版说明](release/README.md)。

## 第十一阶段 · 可靠性修复与控制台查询优化

- JDBC 区分连接池默认关闭自动提交和 Spring 管理的业务事务。用 poolWithoutAutoCommit 验证写入、独占认领、确认以及消费键保留期。
- StoreContract 验证跳过死信后，同键后续投递仍有租约时拒绝重投。PostgreSQL 使用订阅行共享锁和排他锁协调认领与重投，按主题和组隔离。PostgresTest 覆盖跨组并发以及预备事务提交前后的主题删除。
- 持久化监听器支持懒加载单例，拒绝 @Async。标准 Spring 广播器使用异步执行器时，Outbox 仍在发布线程执行。
- TransactionContract 验证待确认消息阻止主题删除、回查达到配置上限后保留人工决议能力。消费幂等表升级步骤见 README。
- 控制台列表和详情使用 RippleAdmin.metadata。内置 JDBC 在数据库侧提取 traceId，只传输序号、ID、主题、创建时间和链路字段。第三方 SPI 默认沿用原查询，可覆盖这两个方法优化读取。
- AdminContract 验证分页、缺失记录、查询上限和默认链路 ID。ConsoleTest 验证自定义链路 ID 和正文、私有头的隔离。
- 事件、耗时和积压指标增加 mode 标签。ObservabilityTest 在同一主题建立名为 broadcast 的普通消费组和两个广播实例，验证两类积压独立统计，广播实例 ID 不进入指标。
- 广播指标按逻辑组名聚合。待确认事务提供总量、回查耗尽、最长等待时长指标及两条告警。控制台将人工决议和死信重投分开授权。
- JDBC 通过 ServiceLoader 查找 JdbcTransactionContext。Spring 事务适配器由 ripple-spring 提供，打包时需保留 META-INF/services。拆出重投、消息头投影、监听器校验、观察者分发及事务指标采集。

## 第十二阶段 · 核心架构重构

- 12.1 保留 DefaultBroker 的公开接口。BrokerRuntime 管理订阅、续租调度、心跳及清理，SubscriptionPool 管理消费线程、唤醒和停机。restartIsolatesSubscriptionHandles 验证停机重启后旧句柄不会影响新订阅。
- 12.2 RippleListeners 负责 Spring 生命周期。ListenerScanner 发现并校验监听器，ListenerRegistration 生成重试和订阅配置，ListenerInvoker 处理代理调用与泛型参数转换，ListenerHandler 负责过滤、幂等、顺序校验和事务内 ACK。全部监听器通过扫描后才开始订阅。
- listenerFiltersBeforeGenericConversion 验证不匹配的标签跳过 JSON 解析，后续同键消息按泛型列表转换并正常确认。
- 12.3 JdbcDeliveryQueries 统一三种存储的积压计数、死信列表和失败原因查询。JdbcSequence 统一 PostgreSQL 与 MySQL 的事务内顺序游标推进。JdbcQueueUpdates 统一 MySQL 与 SQLite 的 ACK、重试、续租和死信更新，毫秒截止时间使用精确加法检测溢出。PostgreSQL 保留数据库时钟与原生 UUID，认领、加锁和事务边界仍由各插件处理。
- StoreContract 验证死信按消费组隔离、拒绝无效查询上限，以及新投递产生后旧租约无法续租、重试或写入死信。
- 12.4 ripple-api 提供 RippleFailure 及分类错误码。保留参数异常、状态异常的原有继承关系和底层异常。AdminContract 检查主题写入策略拒绝的统一分类。
- 12.5 RippleSettings 在 Spring 应用启动时统一读取和校验公共配置。InfrastructureTest 验证非法配置不创建 SQLite 文件，覆盖数值范围、时间溢出和枚举转换。
- 12.6 StorageProvider 支持指定类加载器，StorageName 允许推迟插件实例化。InfrastructureTest 验证类加载器隔离、旧式插件、同名冲突和未选中插件的构造隔离。
- 12.7 ArchitectureTest 随 Maven 测试检查根 POM 的模块清单及模块 POM 中直接声明的非测试依赖，包含 profile 中的声明。反例覆盖核心层依赖 Spring、JDBC 公共层反向依赖核心层和存储插件相互引用。该检查不解析传递依赖。

## 第十三阶段 · 消息能力

| 项目 | 实现与验收 |
|---|---|
| 13.1 订阅一致性 | JdbcSubscription 绑定组配置，StoreContract 并发注册互斥配置，确认只有一方成功。预建组可由首个消费者绑定。 |
| 13.2 多标签 | 单 tag 和 tags 取并集，重复标签去重，同组注册不依赖列举顺序。 |
| 13.3 属性过滤 | MessageFilter 解析有限语法，认领后按标签和属性判断。MessageFeaturesTest 覆盖数值、字符串、组合条件、缺失字段和非法表达式。 |
| 13.4 生产重试 | ProducerDispatch 只重试带业务键且可判定为瞬时存储错误的写入，测试验证无键时只调用一次。 |
| 13.5 发送超时 | 超时默认关闭。测试覆盖慢调用及开启超时后仍参与 PostgreSQL 外层事务回滚。 |
| 13.6 手动消费 | RippleConsumer 提供批量认领、确认、续租、重试和死信操作。StoreContract 检查旧租约失效。 |
| 13.7 时间回放 | resetAt 在现有重置锁内定位起始位点，覆盖完整回放和未来时间。 |
| 13.8 消息查询 | 管理 API 和控制台支持按业务键、Trace ID 精确查找，测试覆盖特殊字符、隐式链路 ID 和敏感字段隔离。 |
| 13.9 压缩 | JdbcPayload 支持可选 GZIP，测试覆盖存储大小、重启读取、事务提交和无压缩配置的读端。 |
| 13.10 请求响应 | 共享数据库回复表，测试覆盖跨实例回复、重复回复、超时和迟到回复。 |

本机离线 Maven verify 通过 61 项，MySQL 相关 5 项因缺少实例跳过。PostgreSQL 和 SQLite 已运行共享契约，MySQL 升级脚本尚未在真实库执行。控制台查询通过 HTTP 测试，前端通过 JavaScript 语法检查。

## 第十四阶段 · 流控与过载保护

| 项目 | 实现与验收 |
|---|---|
| 14.1 生产与消费限流 | RateLimits 按秒计数。FlowControlTest 验证批量发送整体拒绝、认领缩批、空轮询退还配额和窗口恢复。 |
| 14.2 主题与组配额 | 按主题分别限制发送与认领，按消费组跨主题限制认领。手动拉取和自动订阅共用 Broker 配额。 |
| 14.3 异步背压 | 按消息条数限制异步任务，覆盖排队取消、执行器拒绝和容量恢复。 |
| 14.4 积压保护 | 发送前检查最慢消费组积压和本地写入预留，覆盖租约中消息、续租与确认后恢复。 |
| 14.5 连接池保护 | 新写入与认领共享并发上限。Spring JDBC 可额外预留连接。PostgresTest 验证高占用下的拒绝、ACK、事务回滚和恢复。 |
| 14.6 动态消费并发 | 通过订阅句柄或主题与组名调整实例内并发，验证扩容、缩到零、处理完在途消息、恢复和关闭。 |
| 14.7 熔断恢复 | 写入与认领独立熔断，覆盖读写隔离、冷却、单次探测和成功恢复。ObservabilityTest 检查 Prometheus 导出。 |

各项保护默认关闭，适用范围、配置示例与限制见 [流控与动态并发](docs/USER_GUIDE.zh-CN.md#7-流控与动态并发)。

本机执行 `bash verify.sh -o verify`，71 项通过，5 项 MySQL 相关测试因缺少实例跳过。Checkstyle 无违规，SDK 兼容性检查保留 652 条基线声明，当前共 868 条。

## 第十五阶段 · 生产级可靠性与性能验证

| 项目 | 实现与验收 |
|---|---|
| 15.1 独立压测模块 | 新增独立可执行 `ripple-benchmark` 模块（不进入 `ripple-bom`，排除在 SDK API 基线外，通过 `ArchitectureTest` 与 `BenchmarkTest`）及一键临时 PG 压测脚本 `bench.sh`，支持 PostgreSQL / MySQL / SQLite，统计预热后稳态 TPS、P50/P95/P99 及 HikariCP 连接占用。 |
| 15.2 SQL 执行计划、锁与清理优化 | PostgreSQL 新增部分/复合索引 `ripple_ready_live(grp,available,id) WHERE NOT dead`、`ripple_message_topic_seq`、`ripple_message_created`、`ripple_events_stamp`（10,000 死信 + 100 活消息场景下 `EXPLAIN (ANALYZE, BUFFERS)` 实证 `ripple_ready_live` 仅 1 个共享缓冲页命中、0.005ms 跳过死信，整条 `CLAIM` 耗时 0.762ms）；`purge` 改为 5,000 行分批 + `FOR UPDATE SKIP LOCKED` 无锁冲突清理；MySQL 降级无序发送 `lockTopic` 为 `FOR SHARE`（仅顺序消息保留 `FOR UPDATE`），提供 `upgrade-phase15.sql` 与 5,000 行分批 `cleanup`；SQLite 自动迁移至版本 9 补齐历史与事件索引。 |
| 15.3 积压统计与请求响应优化 | `FlowControl` 的 `max-backlog` 改为 250ms 采样缓存 + 本地已提交增量预估（通过采样起点时间戳与查询期间提交增量对齐防止并发覆盖丢增量，接近上限时实时回源查库）；`JdbcReplies` 按存储实例隔离过期清理节流（每 5 秒最多清理一次，避免跨实例互斥）；`RippleTemplate.request` 改为 1ms→25ms 指数退避轮询。 |
| 15.4 稳态吞吐、P99 与大积压追赶 | 本机 PostgreSQL 17 实测：开启 `max-backlog=100000` 写入 50,000 条从 **23,110 msg/s（p50 21.02ms）提升至 102,035 msg/s（p50 4.19ms，约 4.4×）**；Request-Reply 在未开 `LISTEN` 轮询模式下为 4.9 req/s（受 200ms 空闲轮询限制），开启 `LISTEN/NOTIFY` 并配合 1ms→25ms 退避轮询达到 **207～223 req/s（p50 4.4～4.7ms，p99 5.0～6.0ms）**；200,000 条大积压批量写入 **117,702 msg/s（p99 9.16ms）**、追赶消费 **19,532 msg/s（10.2s 清空）**、分批 `purge` **945.9ms（211,438 rows/s）**；顺序消息（2,000 条 / 16 键）批量写入 33,204 msg/s、消费 1,161 msg/s（受单键队列深度 `NOT EXISTS` 校验制约）；SQLite 5,000 条批量写入 22,841 msg/s、消费 2,357 msg/s。 |
| 15.5 多进程竞争与真实 DB 断连自愈 | `MultiProcessRecoveryTest` 启动 3 个独立子 JVM 进程并发竞争消费 8 键 × 30 条（240 条）顺序消息，严格校验每次插入 `executeUpdate()==1` 与 `ack()==true`、零丢失、零重复、每键严格递增且多进程真实分担；同时启停独立 PostgreSQL 17 集群（`pg_ctl stop/start`），在 3s 慢轮询下验证断库期间写熔断开启、重启后连接池与熔断器恢复、`LISTEN ripple_ready` 重新建立并在 `<1.5s` 内唤醒投递。 |

本机执行 `bash verify.sh -o verify`，74 项通过，0 失败，5 项 MySQL 相关测试因缺少实例跳过。Checkstyle 0 违规，SDK 兼容性检查通过（652 条基线声明全部保留，当前共 868 条）。MySQL 索引与锁降级已通过编译和代码检查，待第 16 阶段多库 CI 矩阵在真实 MySQL 8.4 上执行实测。

## 第十六阶段 · 长稳验证、自动化 CI 与生产交付

| 项目 | 实现与验收 |
|---|---|
| 16.1 长稳与资源泄漏浸泡 | `ripple-benchmark` 新增 `--mode=soak`（[SoakRunner.java](ripple-benchmark/src/main/java/com/ripple/benchmark/SoakRunner.java)，使用定容 `SampleRing` 保证工具自身 O(1) 内存），持续混合运行普通批量收发、8 键顺序消费、瞬时故障重试、真实死信进入与 `redrive` 重投、Request-Reply 及周期性 `purge()`。本机 PostgreSQL 17 实跑：消费 7,402 条普通/顺序消息 + 453 次 RPC（`p50 4.76ms`、`p99 10.29ms`），真实重投死信 21 条，累计清理 7,855 条；排空并 `broker.close()` 后严格断言 `pending=0`、`dead=0`、HikariCP `active=0 / awaiting=0`、PG 5 张核心表（`message`/`delivery`/`events`/`consumer_dedup`/`replies`）全部归零且无线程泄漏。`BenchmarkTest` 增加 SQLite 短周期浸泡单测（校验 `redriven > 0`）随构建回归。 |
| 16.2 多库自动化 CI 矩阵 | 新增 [.github/workflows/ci.yml](.github/workflows/ci.yml)，包含 `verify-matrix`（PostgreSQL 17 + MySQL 8.4 + Redis 7 服务容器，运行 `release/rehearse.py 0.2.0-rc.1` 执行零跳过全量测试、Checkstyle、Javadoc/Sources、`smoke` BOM 验证与 SDK API 兼容检查）及 `schema-upgrade`（验证 PG `ripple.sql` 幂等重入与 MySQL `upgrade-transaction-checks.sql` / `upgrade-phase13.sql` / `upgrade-phase15.sql` 增量升级）。 |
| 16.3 性能报告与生产部署指南 | 新增 [DEPLOYMENT.md](DEPLOYMENT.md) 并链接至 [README.md](README.md)，汇总三存储实测容量边界、顺序消息单 Key 积压约束、HikariCP 与流控/长连接配比公式、PostgreSQL `autovacuum` 与 `message_tx` 终态治理建议、运维排障 SOP 及上线前核查清单。 |

本机执行 `bash verify.sh -o clean install -Plocal-release` 与 `python3 release/check_api.py`：18 个模块构建、Javadoc/Sources 打包、`smoke` 独立 PostgreSQL BOM 应用运行、Checkstyle（0 违规）及 SDK 兼容性检查（652 条基线全部保留，当前 868 条）全部通过（75 项通过、0 失败，5 项 MySQL 用例因本机无 MySQL 实例跳过，由 GitHub Actions CI 矩阵承载零跳过执行）。
