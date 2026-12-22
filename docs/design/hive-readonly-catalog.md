# MatrixOne 只读 Hive Catalog 设计

修订 r2，待独立设计审批。相对 [r1](https://github.com/matrixorigin/matrixone/blob/86f95d383b6614646372337b0ba02a3b9cdbe4d8/docs/design/hive-readonly-catalog.md)，主线已加入查询发布和目录修复的升级项，因此 Hive 租户迁移顺延至 v4.0.10。部署和回退边界沿用 r1。

关联 [matrixorigin/matrixone#34069](https://github.com/matrixorigin/matrixone/issues/34069)。M1 实现基线为主线 e49600ee22。M2 从 M1 提交 9225240398 开发。M3 基于 M2 提交 efaf6c85d7，三个里程碑均在只读 Hive Parquet 范围内。

## 用户目标与首发范围

数仓用户配置一次 Hive Metastore（HMS）和存储访问身份，就能在 MO 枚举数据库、描述表、用 SQL 查询同一批已登记分区，并与 MO 表 JOIN。首发目标为 HMS Thrift、S3 兼容对象存储、普通非事务 Hive Parquet 表，包含未分区表。路径外表继续服务无 Metastore 的目录数据。HDFS、ORC、TextFile、Glue、Kerberos、写入、Hive ACID 和视图各自需要兼容性验收。绑定时显式报告不支持的表、InputFormat、SerDe 或认证模式。对分区级 descriptor 也做同样检查。

## M1 SQL 和目录身份

租户管理员用专用 DDL 注册和删除 Catalog，并通过 SHOW HIVE CATALOGS、SHOW HIVE DATABASES IN CATALOG 和 SHOW HIVE TABLES IN DATABASE 枚举远端对象。管理员将远端表绑定为本地只读别名后，DESCRIBE、SELECT、JOIN 和授权复用已有的表接口。别名保存 Catalog 的持久化 ID、名称和远端库表名，以及绑定时有序的物理列和分区列定义。跨 Catalog 的名称通过本地数据库和别名区分。

```sql
CREATE HIVE CATALOG wh WITH (metastore_uri = 'thrift://hms.example:9083',
                             storage_stage = 'warehouse_read');
CREATE EXTERNAL TABLE sales_orders FROM HIVE CATALOG wh DATABASE sales TABLE orders;
SELECT dt, sum(amount) FROM sales_orders GROUP BY dt;
```

租户级 `mo_catalog.mo_hive_catalogs` 记录唯一名称、自增身份、HMS URI 和存储 Stage 引用。已有租户通过 v4.0.10 租户升级项获得同一表结构，升级后重启复用已完成的升级记录。Hive 迁移保留主线 v4.0.7 的 SQL/PGQ 信息模式视图、v4.0.8 的查询发布和指标升级，以及 v4.0.9 的目录修复。执行时重读当前租户的配置，校验 Catalog 身份。删除并用同名重建 Catalog 后，旧别名必须重新创建。普通读者需要本地别名的 SELECT 权限。凭据以引用保存，执行时解析。M1 使用一个启用的 S3 Stage。表和分区 LOCATION 必须属于它的 bucket 和路径前缀。普通 SELECT 不能修改它。执行 CN 通过现有内部外表任务传输取得本次扫描的存储参数。DDL 展示、执行计划和日志只公开脱敏后的引用。首版拒绝 DML、TRUNCATE 和通过别名修改远端 schema。删除别名只删除本地绑定。MO 的表级 RESTORE 会按现有外表规则拒绝恢复该别名，可保存 SHOW CREATE TABLE 输出，由管理员重建。本地快照无法冻结 HMS 或 S3 内容。

## 从表名到一批数据

1. **绑定。** 协调 CN 读取表类型、事务标志、列及分区键、表 StorageDescriptor。校验别名保存的 schema，发现变化时报错并要求重新创建绑定。数据列支持 BOOLEAN、TINYINT、SMALLINT、INT、BIGINT、FLOAT、DOUBLE、STRING、DATE；分区键支持四种有符号整数、STRING 和 DATE。首版用无歧义的列名映射物理字段，按 Hive 分区键顺序绑定分区值。列大小写碰撞、不兼容的类型变化、分区键与数据列冲突应报错。旧文件缺失新增的可空列可填 NULL；缺失必需列或有损转换应报错。复杂类型在验证过对应 Reader 行为后逐项开放。
2. **选分区。** 未分区表使用表 LOCATION；分区表以 HMS 登记项为准，包括零个分区的空表。M1 采用 Hive 2.3.10 的未加密、无 SASL、非 framed binary Thrift 接口，面向可信隔离网络。get_partition_names 的数量参数是 i16；请求 16,001 个条目，超过 16,000 则报错。再按最多 256 个名称分批调用 get_partitions_by_names，按键值身份核对每条返回。M1 保留完整 SQL 谓词，使用 Hive 的默认 NULL 分区标记 __HIVE_DEFAULT_PARTITION__。自定义标记无法通过这些 HMS 字符串字段和普通字面值区分。读取两个阶段之间分区被删除或发生不兼容变更时，中止本次规划并允许重试。
3. **选文件。** 对每个选中分区使用其实际 LOCATION 和存储描述。对受支持的普通布局列举可见文件，排除以点或下划线开头的隐藏项，允许无扩展名的 Parquet。文件打开时验证格式；可见的损坏或不兼容文件报错。首版拒绝需要递归读取的特殊布局和重叠、重复的已选位置，避免悄悄丢行或重复计数。原路径外表保留已有的后缀及发现规则。
4. **分发和读取。** 每个扫描任务有文件身份、大小、分区描述引用。描述含有序的已绑定分区常量及独立 NULL 标记。多个文件可共享查询内不可变的描述；分片时重映射本分片索引。执行 CN 持有本分片的任务。文件读取并行分发到多个 CN，再在协调 CN 汇合成一个关系输入，供下游 JOIN 等算子消费。这样每个 JOIN build 端只需协调一套接收端。代价是部分中间结果需要回传协调 CN；M1 的验收覆盖分布式读取和 JOIN 正确性，进一步下推需另行量化网络开销。Reader 在打开每个文件时用描述填充虚拟列，并保留原始 SQL 过滤。显式标记路径发现和 Catalog 来源；Catalog 描述缺失、错位或传输版本不支持时失败。禁止在工作节点从文件名猜注册分区值。
5. **一致性。** 首版查询重读 HMS 元数据；同一查询的分片共享绑定结果。普通 HMS 加对象存储不提供跨两者的事务快照。对象消失、权限变化或读失败必须返回错误，不能返回部分成功。M1 根据列举出的文件名与大小读取，不能检测所有同名等长替换；需要对象级快照的调用者应使用不可变数据路径。后续启用跨查询缓存时，缓存键包含租户、授权上下文、Catalog 配置代际、数据库和表；刷新和配置更改使相关代际失效，预编译语句执行时重验绑定。

关键反例是登记值 region=west 指向根外的 archive/region=wrong/000000_0，同时根下存在未登记的 region=orphan。正确的查询看到 west 的记录，完全排除 orphan。现有 getHivePartitionFileList 从根递归发现数据，refreshPartitionValues 从路径抽取列值，这两个边界都要改变。可参考 Iceberg 的分片传输，但它的字段 ID、快照和删除文件契约属于 Iceberg。

## 扫描成本与演进

| 里程碑 | 用户可见结果 | 验证信号 |
| --- | --- | --- |
| M1 只读互通 | Catalog 注册和绑定、HMS 到对象存储的完整查询、权限和元数据可见性 | 与 Hive/Spark 比较完整行集，验证拒绝不支持的表与越权 LOCATION |
| M2 常用静态过滤 | Stage 路径外表、STRING/DATE 分区过滤、普通列过滤跳过 Parquet 行组 | 分别记录实际 LIST、打开文件、已选和跳过行组、读取字节 |
| M3 大表与 JOIN | 有界枚举及发送、Runtime Filter 跳过未打开文件、按收益引入页索引和 Bloom | 首批返回延迟、协调 CN 峰值内存、早到/晚到过滤器分别节省的 I/O |

M1 在每次扫描中顺序列举已登记位置。扫描文件最多 100,000 个，任务索引使用 64 MiB 估算预算，HMS 单次 RPC 期限 10 秒，HMS 和文件枚举合用最长 60 秒的规划上下文。达到预算须明确失败，取消要向 HMS、LIST、Reader 和有界队列传播。分页请求出错前不可提交残缺的成员集合。不要缓存权限失败或半页结果。

部署遵循停机升级契约。替换全部服务进程后再运行 Hive 查询，协调 CN 与执行 CN 使用同一代二进制。持久化别名带 `hive_catalog_version=1`，协调端拒绝未知版本，执行端校验随扫描传输的 Hive 格式标识和分区描述。回退时使用升级前备份，升级后写入的目录及别名需要在重新升级后按需重建。

### M2 静态裁剪与 Stage 路径外表

分区裁剪发生在协调 CN。路径外表在每一级 key=value 目录得到该级分区值，能排除的子目录不会再发起 LIST。Catalog 查询先检查 HMS 登记的位置、重叠和授权，再用登记值筛选需要列举的位置。HMS 的表及分区元数据在每次执行时仍要读取。两种入口都保留 SQL 行过滤。裸列与常量的等值、IN、范围以及可以安全拆分的 AND/OR 使用绑定后的类型；DATE 用 Reader 相同的日期解析器，文本比较沿用 SQL 的排序规则及 CHAR 补空格语义。无法确定比较域的表达式保留原扫描范围。

路径外表支持指向 S3 的 Stage 和嵌套 Stage。可显式声明分区键，也可在建表时推断。持久化元数据记录租户及逻辑路径，执行时重新检查 Stage 的启用状态、根目录和凭据。该入口依目录发现数据，适合没有 HMS 的文件集合。示例中的 year 和 month 列由目录提供。

```sql
CREATE EXTERNAL TABLE orders_by_path (amount BIGINT, year INT, month VARCHAR(2))
INFILE{'filepath'='stage://warehouse_read/orders/',
       'format'='parquet', 'hive_partitioning'='true',
       'hive_partition_columns'='year,month'};
```

Parquet 行组裁剪发生在读文件的 CN。Reader 打开文件、读取一次 footer，并在分配给自己的行组内检查数据列的有类型 min/max。支持类型匹配的有符号整数、DATE、BOOLEAN 和符合条件的 FLOAT/DOUBLE 的等值、大小比较及其合取。统计缺失、类型注解或排序方式不匹配、NaN 边界、复杂表达式都回退到读取。Catalog 的 schema 校验和 SQL 行过滤继续生效。带候选谓词的 S3 文件使用范围读取，以便跳过的行组能够实际减少传输。出现裁剪时，`EXPLAIN PHYPLAN ANALYZE` 的 `ParquetRowGroupsSelectedTotal` 与 `ParquetRowGroupsPrunedTotal` 汇总本地和远端算子。

| 验收场景 | 两个 SQL 入口的实测结果 |
| --- | --- |
| 六个文件，字符串分区 code='01' | 路径表的 S3 LIST 由 13 次降到 3 次，Catalog 由 6 次降到 1 次；两者均由打开 6 个文件降到 1 个。 |
| 日期、IN、NULL、混合 OR、预编译重执行 | 与 MO 原生对照表逐行一致，S3 观察器逐条核对实际列举和打开的文件。已登记但越权的位置在分区谓词全不匹配时仍使查询报错，S3 请求为零。 |
| 单文件 20 个行组，2,502,815 字节 | 选择性范围查询读 2 组、实际 GET 140,460 字节；无匹配时只读 footer 等元数据 7,037 字节。无法安全裁剪的混合 OR 对照读取完整文件。 |
| 两个 CN 读取 20 文件、400 个行组 | 无匹配时执行计划合计选中 0 组、跳过 400 组，S3 逐对象记录每个文件读取 7,037 字节。 |

Hive 目录表的 Stage 首版限定 S3 后端。物理字符串列的 Parquet 统计裁剪仍需单独验证排序语义。

### M3 大表扫描和 JOIN

**分区枚举与任务分发。** 协调 CN 在首次 LIST 前验证所有 HMS 位置、分区值数量、Stage 根和位置重叠。随后按静态条件筛选分区，按会话变量 `hive_partition_list_concurrency` 并发列目录，最多 32 个工作协程。任何一次 LIST 出错或查询取消时会等在途工作退出，查询不能使用部分清单。协调 CN 仍完整收集受预算约束的查询清单，再开始派发。

文件按大小分配到读取通道。每个 Catalog 读取任务最多 256 个文件，文件路径、文件大小、偏移和带分区映射的执行描述按实际 protobuf 编码合计最多 2 MiB。每次查询的任务描述合计最多 128 MiB、1,024 个任务。限额单列于通用执行计划的开销之外。每一批最多向每个读取通道提交一个任务，当前批次结束后再调度下一批。JOIN 的哈希表构建由外层独立调度，首批探测可以等待构建完成。现有 100,000 文件上限和 64 MiB 估算的枚举元数据预算仍适用。

**动态 JOIN 过滤。** INNER JOIN 和适用方向的 SEMI JOIN 在分区键直接等值连接、协调 CN 能证明本地广播构建完整且唯一时启用。可选过滤器最多收集 1,024 个键，变长键按实际编码最多 1,024 字节，超限时执行普通 JOIN。读取端也限制单条消息为 2 MiB。每次打开新文件之前非阻塞检查过滤器。空构建或确定不匹配的分区可跳过；已打开的文件继续读。HMS 使用登记的值，路径表使用解析出的目录值。其他 CN、迟到或缺失的消息、无法证明完整的执行形状、过大的键集合和保留侧都走普通扫描。编译时的 HMS/LIST 和原 SQL JOIN 仍然执行。

**Parquet 索引。** 先检查行组统计，大行组再按最多四个可判定条件检查索引。整数物理表示的等值谓词可用标准 split-block、XXH64、未压缩 Bloom 排除行组。有序 ColumnIndex 可证明整组均不匹配。对于单行组且按标量列读取的文件，还能结合 OffsetIndex 算出最后一个可能命中的行，所有投影列按同一行号读到此前缀。不同列的页宽可以不同。当前支持连续尾部跳读；多段页区间、无序索引和复杂投影保留原读取路径。不支持的格式、尺寸或结构校验失败的可选索引回退到正常扫描。小 S3 文件在索引无法减少所选行时可整对象预取。

| 实测场景 | 对照与结果 |
| --- | --- |
| 48 个登记分区、LIST 固定增加 25 ms 延迟 | 两个 CN 的串行对照1.304–1.309 秒，并发设为 8 时为 0.202–0.213 秒。在途峰值分别为 1 和 8，均返回 48 行、发出 48 个 LIST 并打开 48 个对象。 |
| 530 个等大小的文件，两条读取通道 | 强制跨批次。两个入口均验证全量聚合、LIMIT、INNER / LEFT JOIN 处理重复键、空构建侧、无匹配键，以及 PREPARE 换参数重执行。第二批损坏文件导致查询报错；第二批阻塞时取消查询后，同一连接能重新读完 530 个文件。 |
| 独立进程双 CN，530 文件，两个入口轮流作为协调 CN | 预热后全量聚合返回 COUNT=530、SUM=530。每 10 ms 采样，协调进程 RSS 在两个入口分别从 268,184 升至 279,192 KiB、从 282,428 升至 291,824 KiB，查询末进程历史高水位与采样峰值一致。LIMIT 1 的客户端首行延迟分别为 30.24 和 28.66 ms。RSS 含整个协调进程的内存。 |
| 64 个文件的选择性 JOIN | 对照均打开 64 个对象。一次双 CN 验收中，路径表打开 34、38 个，Catalog 打开 44、41 个；重复键、NULL、HMS 值与路径错位、外连接及准备语句结果与预期一致。节省量随消息到达时间和读取任务位置改变。 |
| 一组 32,768 行，比较 Spark 结果及 S3 实际 GET | 有序页间的缺键从 2,524,995 B 减至 1,612 B。只留 768 行前缀时读 62,718 B。Bloom 缺键从 2,590,856 B 减至 906 B。前缀查询需 15 个 GET，整对象对照为 1 个；在回环网络中前缀查询用时 22–31 ms，对照为 18–24 ms。 |

## 实现顺序与发布验收

先固定可重放的 Hive/Spark 参考数据，再打通带显式分区常量的文件描述、序列化和 Reader，接 HMS 并验证 SQL 绑定和执行。开发期间可以本地文件做对照；发布门槛包括真实 Thrift HMS 和 S3 兼容服务。最低风险矩阵如下。

| 风险 | 验收 |
| --- | --- |
| 目录覆盖登记事实 | 根外分区、误导性目录名、未登记目录、无扩展名、空表、非分区表；与参考引擎逐行一致 |
| 分区值错位 | NULL、空串、默认分区标记、类型错误、多文件多 CN、算子重用、准备语句重执行 |
| schema 或文件变化 | 测增加可空列、旧文件、名称冲突、位置变更和读时删除，检查结果或预期错误 |
| 租户隔离 | 同表名不同租户、自定义位置越权、凭据轮换与权限撤销，检查缓存和 EXPLAIN |
| 资源与重试 | 请求限额、超时、半页失败、慢 LIST、读失败及取消，检查无重复任务、无泄漏和无部分成功 |
| 性能 | 静态裁剪开关前后逐行一致；用数据布局已知的文件核对各层计数，分别测冷暖缓存 |

## 集成验收

在独立的 Hive 2.3.10 Thrift Metastore、VersityGW 1.12.0 S3 兼容服务以及 Spark 4.1.4 上创建真实 Parquet 和 HMS 分区。Spark 和 MO 对照覆盖九种物理列类型，以及整数、DATE、保留前导零的字符串组成的联合分区。两个 SQL 入口各自连接独立的 MO CN 服务；验收部署使用同机 launch。查询 64 个无扩展名文件，两个入口都得到 64 行、总和 704。两份执行计划都记录了两个 CN 的远程读分片。内连接、左外连接和同一个预编译语句换参数重执行均有 SQL 用例。

- 使用已绑定的别名观察 HMS 增删分区。相同数据文件在未登记、登记为 north、取消登记三个阶段的可见性分别为零、一行、零。
- 使用 Spark 对照旧分区 descriptor 和追加可空列。合法空 Parquet、空目录、物理类型不兼容、损坏或列举后被删除的文件分别验证。S3 观察器确认越权 LOCATION 在首次 LIST 之前被拒绝。
- 在不同租户复用相同名称，用真实普通读者验证授权、Stage 禁用、凭据轮换、Catalog 删除并重建后的旧别名失效。升级测试从旧版本记录和已有租户数据启动，重启后检查升级记录及租户目录表。
- 合入上游 PyArrow 布尔统计回归后，路径外表等八个 Hive/Parquet SQL 文件共 508 项，包括 SHOW CREATE、装载、快照和 PITR。新 Catalog 的流程和复跑入口见 [Hive 专项用例](../../test/hive/README.md)。

## 截图的适用范围

| 截图中的能力 | 核对结果及设计影响 |
| --- | --- |
| MO 接入 HMS，Stage 查询 | 截图描述主线基线的路径外表。M1 增加显式 Catalog 绑定，存储身份来自 Stage。M2 同时支持 INFILE 中的 stage:// 与 Hive 分区选项。 |
| 整数、STRING、DATE 分区裁剪 | 原路径外表的整数等值、集合与范围可用于排除目录；STRING 和 DATE 的 SQL 过滤结果正确并不保证少列目录。M1 Catalog 会按登记项枚举。M2 在列举数据文件之前使用可判定的 STRING 和 DATE 谓词排除分区。 |
| Parquet 行组、Page Index、Bloom 与 JOIN 动态跳过 | 截图中 MO 普通 Hive 路径的限制不能外推到 Iceberg。M2 已验证普通列行组裁剪。M3 的运行时 JOIN、页索引与 Bloom 适用条件及双 CN 测量见上表。 |
| StarRocks | Hive Catalog 通过 HMS 或 Glue 暴露已登记对象；直接按文件查询另有 FILES 接口。比较时应选定入口。[Hive Catalog](https://docs.starrocks.io/docs/data_source/catalog/hive_catalog/) · [FILES](https://docs.starrocks.io/docs/sql-reference/sql-functions/table-functions/files/) |
| ClickHouse | s3() 支持 Hive 风格目录与对应分区列。通配符枚举、文件过滤和 Parquet Reader 的行组/页级设置各有不同条件。截图里的勾不能推出每个谓词都减少 LIST。[s3 函数](https://clickhouse.com/docs/sql-reference/table-functions/s3) · [格式设置](https://clickhouse.com/docs/operations/settings/formats) |
| Snowflake | 外表基于外部 Stage 和已登记文件，可定义类型化分区表达式。官方也说明了 Parquet 行组统计可用于普通列或分区列过滤。Hive connector 同步外表元数据有独立的事件和位置限制。[外表](https://docs.snowflake.com/en/user-guide/tables-external-intro) · [HMS 集成](https://docs.snowflake.com/en/user-guide/tables-external-hive) |

竞品部分依据产品文档。跨产品 Page Index、Bloom 和 JOIN 跳读的等价性，需要固定版本、Reader 配置、数据文件和谓词实测。
