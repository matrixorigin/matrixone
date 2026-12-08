# MatrixOne 只读 Hive Catalog 设计

关联 [matrixorigin/matrixone#34069](https://github.com/matrixorigin/matrixone/issues/34069)。状态为设计提案。实现基线为主线 e49600ee22。

## 用户目标与首发范围

数仓用户配置一次 Hive Metastore（HMS）和存储访问身份，就能在 MO 枚举数据库、描述表、用 SQL 查询同一批已登记分区，并与 MO 表 JOIN。首发目标为 HMS Thrift、S3 兼容对象存储、普通非事务 Hive Parquet 表，包含未分区表。路径外表继续服务无 Metastore 的目录数据。HDFS、ORC、TextFile、Glue、Kerberos、写入、Hive ACID 和视图各自需要兼容性验收。绑定时显式报告不支持的表、InputFormat、SerDe 或认证模式。对分区级 descriptor 也做同样检查。

## 用户接口提案

沿用仓库已有 CREATE ICEBERG CATALOG 的专用语法风格，提议 CREATE HIVE CATALOG、SHOW HIVE CATALOGS、SHOW HIVE DATABASES/TABLES 和 DESCRIBE。首版可把 catalog、Hive database、table 绑定为 MO 只读外表别名，再通过普通 SELECT/JOIN 使用；三段名需要另行核实 MySQL 方言和现有绑定器的兼容性。别名只保存远端身份和授权引用；避免复制整份分区清单。下面是提议语法，当前 MO 无法运行。

```sql
CREATE HIVE CATALOG wh WITH (metastore_uri = 'thrift://hms.example:9083',
                             storage_stage = 'warehouse_read');
CREATE EXTERNAL TABLE sales_orders FROM HIVE CATALOG wh DATABASE sales TABLE orders;
SELECT dt, sum(amount) FROM sales_orders GROUP BY dt;
```

Catalog 属于租户，管理配置、使用 Catalog、读别名和使用底层存储分别做权限检查。凭据以引用保存；执行时解析。为远端自定义 LOCATION 配置允许的 bucket/prefix 及其凭据；超出授权范围报错。DDL 展示、执行计划和日志只公开脱敏后的引用。首版拒绝 DML、TRUNCATE 和通过别名修改远端 schema。删除别名只删除本地绑定。

## 从表名到一批数据

1. **绑定。** 协调 CN 读取表类型、事务标志、列及分区键、表 StorageDescriptor。提出并验证名称映射和支持的类型。首版用无歧义的列名映射物理字段，按 Hive 分区键顺序绑定分区值。列大小写碰撞、不兼容的类型变化、分区键与数据列冲突应报错。旧文件缺失新增的可空列可填 NULL；缺失必需列或有损转换应报错。复杂类型在验证过对应 Reader 行为后逐项开放。
2. **选分区。** 未分区表使用表 LOCATION；分区表以 HMS 登记项为准，包括零个分区的空表。使用部署版本实际支持的有界分区名/值和 descriptor 获取接口；将能证明等价的条件下推，其他条件在 MO 端判断。如果接口只能一次返回全部分区名，应按预算限制或明确报错，禁止静默截断。读取两个阶段之间分区被删除或发生不兼容变更时，中止本次规划并允许重试。
3. **选文件。** 对每个选中分区使用其实际 LOCATION 和存储描述。对受支持的普通布局列举可见文件，排除以点或下划线开头的隐藏项，允许无扩展名的 Parquet。文件打开时验证格式；可见的损坏或不兼容文件报错。首版拒绝需要递归读取的特殊布局和重叠、重复的已选位置，避免悄悄丢行或重复计数。原路径外表保留已有的后缀及发现规则。
4. **分发和读取。** 每个扫描任务有文件身份、大小、分区描述引用。描述含有序的已绑定分区常量及独立 NULL 标记。多个文件可共享查询内不可变的描述；分片时重映射本分片索引。协调 CN 持有查询代际，执行 CN 只持有自己的任务。Reader 在打开每个文件时用描述填充虚拟列，并保留原始 SQL 过滤。显式标记路径发现和 Catalog 来源；Catalog 描述缺失、错位或传输版本不支持时失败。禁止在工作节点从文件名猜注册分区值。
5. **一致性。** 首版查询重读 HMS 元数据；同一查询的分片共享绑定结果。普通 HMS 加对象存储不提供跨两者的事务快照。对象消失、权限变化或读失败必须返回错误，不能返回部分成功。以对象版本或 ETag 校验可用的读取身份。后续启用跨查询缓存时，缓存键包含租户、授权上下文、Catalog 配置代际、数据库和表；刷新和配置更改使相关代际失效，预编译语句执行时重验绑定。

关键反例是登记值 region=west 指向根外的 archive/region=wrong/000000_0，同时根下存在未登记的 region=orphan。正确的查询看到 west 的记录，完全排除 orphan。现有 getHivePartitionFileList 从根递归发现数据，refreshPartitionValues 从路径抽取列值，这两个边界都要改变。可参考 Iceberg 的分片传输，但它的字段 ID、快照和删除文件契约属于 Iceberg。

## 扫描成本与演进

| 里程碑 | 用户可见结果 | 验证信号 |
| --- | --- | --- |
| M1 只读互通 | Catalog 注册和绑定、HMS 到对象存储的完整查询、权限和元数据可见性 | 与 Hive/Spark 比较完整行集，验证拒绝不支持的表与越权 LOCATION |
| M2 常用静态过滤 | Stage 路径外表、STRING/DATE 分区过滤、普通列过滤跳过 Parquet 行组 | 分别记录实际 LIST、打开文件、已选和跳过行组、读取字节 |
| M3 大表与 JOIN | 有界枚举及发送、Runtime Filter 跳过未打开文件、按收益引入页索引和 Bloom | 首批返回延迟、协调 CN 峰值内存、早到/晚到过滤器分别节省的 I/O |

M1 应限制请求并发、元数据字节、任务数和 RPC 时间。达到预算须明确失败；取消要向 HMS、LIST、Reader 和有界队列传播。分页请求出错前不可提交残缺的成员集合。不要缓存权限失败或半页结果。协议升级期间将新扫描限制在具备相应能力的 CN；旧节点忽略新字段会产生错误行时必须禁止混部下发。

M2 复用 MO 的 SQL 类型和比较语义。只有证明不匹配才能裁剪，保留原谓词。覆盖 DATE、前导零、尾空格、排序规则、NULL、溢出、AND/OR。行组先用 footer 中可信的 min/max 与 null count；优先提取 Iceberg 行组实现中与表格式无关的逻辑，在执行 CN 复用一次 footer 读取。统计缺失或与 SQL 排序不兼容就保留。Stage 的授权根、相对路径和读凭据由推断、LIST 和打开文件共用。

M3 先在读取前消费完整的 JOIN build 侧过滤器，仅在连接语义允许的 probe 侧跳过。迟到或缺失时继续扫描，不等待全局过滤器，也不裁外连接保留侧。Page Index 需要跨列对齐行范围；Bloom 适合排除等值候选。分别记录冷暖缓存下的读取字节和远端请求，不以 SQL 返回行数推断 I/O。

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

仓库中的 test/hive/metastore_reference.py 生成独立的嵌入式 metastore 和本地 Parquet，运行参考查询，输出 expected.json。此用例覆盖登记成员、根外分区、误导性路径及无后缀数据文件。MO SQL 对照、远程 Thrift、S3、多 CN 和剩余矩阵仍属于后续实现验收。
