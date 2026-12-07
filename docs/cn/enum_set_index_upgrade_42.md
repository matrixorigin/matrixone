# 4.2 ENUM/SET 索引重建

旧版回填 ENUM/SET 二级索引时可能保存显示字符串，而普通写入保存 ENUM ordinal 或
SET bitmap。修复版使用存储值维护索引，但不会自动改写旧索引。升级时必须在恢复业务
前从基础表重建所有受影响的二级索引，包括复合索引。
旧版 UPDATE 还可能已错误改写基础表中的 SET bitmap；索引重建不能恢复这些值，
需要结合备份或业务记录核对基础数据。

本流程针对 4.2.9 实际存量中的旧索引键和前缀定义。完整盘点无命中时无需迁移。

| 存量情况 | 放流前处理 |
| --- | --- |
| 旧版生成的 ENUM/SET 索引键，且索引定义可重建 | 从基础行重建并核对所有受影响索引，包括 UNIQUE |
| 当前定义或历史恢复点含 ENUM/SET 正前缀 | 明确替代定义，逐个演练仍需恢复的历史点，核对约束及数据 |
| 独立索引只存在于分区叶 | 按分区影子表流程逐叶迁移和核验 |
| 盘点不完整、类型不明或核验失败 | 保持停流，补齐证据并完成核验 |

## ENUM/SET CHECK 和生成列

4.2.9 已保存的 CHECK 和生成列表达式可能按 ENUM 序号或 SET 位图而不是显示标签计算。例如，成员
`'b'` 的 ENUM 序号为 2 时，旧生成列 `CAST(e AS CHAR)` 可能已经存了 `'2'`；SET 的
`'b,c'` 位图为 6 时，`CAST(s AS CHAR)` 可能存了 `'6'`。新版不会自动改写
已有定义、数据或索引。受影响表必须在恢复业务前离线重建并验证；CHECK 在新语义下可能拒绝
旧版已接受的行，需要表负责人决定如何处理，不能自动丢行或改变约束。

4.2.9 还可能保存被错误收窄的 ENUM 默认表达式，例如 `DEFAULT '65537'`。升级不会
改写已有行或默认表达式；再次使用这种越界默认值时，严格模式会报错，非严格模式会
告警并写入零序号，不再静默回绕到其他成员。请检查受影响表的 `SHOW CREATE TABLE`，
并按业务需要手动改成有效默认值。

对于 4.2.9 中按序号解析的合法字符串默认值，`SHOW CREATE TABLE` 会输出等价的数字
默认值，例如旧版将 `'010'` 解析为序号 8 时输出 `DEFAULT 8`。动态默认表达式会在
重建语句中使用 MatrixOne 的 `cast_value_to_index` 函数保留旧含义；导出到其他数据库时
需要改写为目标数据库支持的等价表达式。新版新建的默认值仍遵循当前的 ENUM 规则。

逐租户盘点含 ENUM/SET 的表，并核对实际生效的 CHECK、生成列及其依赖链，包括引用生成列的
其他生成列和索引。以下查询可列出当前身份可见的候选列；还要对照实际 `SHOW CREATE TABLE`、
历史变更、分区叶和可见范围，不能把目录不可见或定义有歧义当作没有受影响的表：

```sql
SELECT table_schema, table_name, column_name, column_type
FROM information_schema.columns
WHERE upper(data_type) IN ('ENUM', 'SET')
ORDER BY table_schema, table_name, ordinal_position;
```

对受影响表，在下文的停流窗口中按实际定义显式创建影子表，只复制基础列，由新版重新计算
生成列和索引；不要把旧物化值直接复制到新定义。不要用 `ALTER ... ALGORITHM=COPY`、
`CREATE TABLE LIKE` 后物理 LOAD 或克隆代替这一步：旧数据和重新绑定的表达式可能采用不同
语义。复制失败或任何约束冲突都停止切换，保留原表和备份；分批复制时还需核对影子表中
已经提交的批次。完成后按主键双向核对全部基础值、ENUM 序号、SET 位图和 NULL，检查每个 CHECK、
重新计算的生成值及依赖索引，再按下文的表依赖、切换和各 CN 验收要求执行。空标签与非法
值的零序号可能显示相同；复制失败或序号不一致时保持停流，不能仅凭显示值判定复制成功。

例如，对于无其他依赖的普通表，且已确认 `id`、`e` 是全部基础列，可手工建立包含实际
约束和索引的影子表，然后执行：

```sql
INSERT INTO db_name.t_rebuild (id, e)
SELECT id, e FROM db_name.t USE INDEX();
```

存量快照、PITR 和之后收到的旧版物理归档也必须在每次恢复后按同一流程处理。旧版表归档
中的 SQL 定义指纹不能证明持久化表达式的绑定语义相同；来源或定义不明时，先用匹配的旧版
在隔离环境恢复并检查，再只迁移基础列。已完成重建的表可以重新备份，并在隔离环境验证
恢复和索引。上述安全边界由离线操作和验收保证，系统不会自动识别或拦截所有遗漏重建的情况。

正常 DELETE 使用统一的索引键编码。旧索引漏做重建时，DELETE 可能跳过应该删除的行，
或删除基表行后留下旧索引项。以物理索引验收结果作为放流条件。升级和恢复都适用。

**先检查整个集群的受影响表，再安排升级。** 如果任一表不能按下面的条件安全重建，
先不要升级集群。维护期间停止应用和后台读写、连接池重试及相关 DDL，等待所有 CN 上的
在途事务结束，并按发布流程停止全部服务（包括 CN、TN 和 LogService）后整体替换版本。
所有表完成重建和验证前保持停流，不要让新旧版本混跑。保留升级前备份。

升级前还要检查每张表实际索引的 `algo_params` 中 `prefix_lengths` 或 `prefix_lengths_v2`：
若前缀直接作用于 ENUM 或 SET 列，该索引在旧版不同写入路径中可能使用不同的键。本版本
拒绝新建可识别的此类索引，不能安全地直接重建它们；有此类存量索引时先不要升级，也不要
自动去掉前缀。普通字符串列的前缀不受此限制。某些历史 SET 定义可能没有保留可区分的类型
信息，若无法确认列的有效类型或定义，应停止升级，不能仅依赖自动类型判断。

分区表还要核对保存的 `rel_createsql`：即使对应索引已删除，历史建表语句中的前缀仍可能
使 `ADD PARTITION` 失败；需要先按下述条件验证并处理旧定义。基于旧定义的 `CREATE TABLE
LIKE`、克隆、部分恢复或复制式 ALTER 也可能被拒绝。

## 升级前检查保留的快照和 PITR

删除当前表的索引不会修改旧快照里的表和索引定义。含旧 ENUM/SET 前缀索引的快照
仍可能支持读取基础行。新版的 `RESTORE TABLE` 和 `CLONE` 遇到可识别的此类前缀时
会拒绝重建原表定义。
在升级前，按租户盘点仍在恢复承诺内的备份、快照和 PITR。核对系统及各租户的权限和
可见范围；`SHOW SNAPSHOTS` 只用于盘点当前身份可见的命名快照，不能代替 PITR 或其他
保留点的盘点。每个仍需可恢复的受影响保留点都要有经过演练的数据恢复路径。

对命名快照，查询**同一快照**里的表、列和索引目录。以下例子查询单个表；同一份查询
去掉三个快照提示后可用于当前表。数据库或账户范围需要覆盖其中的所有表，包括实际
保存索引的每个分区叶。目录不可访问、范围不完整或索引与列无法匹配时，需要离线
恢复演练来确认，不能把这种结果当成没有受影响的索引。

```sql
SHOW SNAPSHOTS;

SELECT t.rel_id, i.name, i.type AS index_type, i.column_name, i.algo_params,
       CASE WHEN LENGTH(c.attr_enum) > 0 THEN mo_show_visible_bin_enum(c.atttyp, c.attr_enum)
            ELSE mo_show_visible_bin(c.atttyp, 3) END AS column_type,
       t.rel_createsql
FROM mo_catalog.mo_tables {snapshot='snapshot_name'} AS t
JOIN mo_catalog.mo_indexes {snapshot='snapshot_name'} AS i ON i.table_id = t.rel_id
LEFT JOIN mo_catalog.mo_columns {snapshot='snapshot_name'} AS c
       ON c.att_relname_id = t.rel_id AND c.attname = i.column_name
WHERE t.reldatabase = 'db_name' AND t.relname = 't'
ORDER BY i.name, i.ordinal_position;
```

先记录所有包含 ENUM/SET 键列的索引，包括没有前缀的复合索引，并用 `index_type`
确认快照里的有效唯一性。即使 `RESTORE TABLE` 或 `CLONE` 成功，旧隐藏索引对象
仍可能包含混用的键编码。对来自受影响版本的这些索引，恢复后要保持停流，
按下文适用的普通表或分区流程从基础行重建，并核验实际索引键和主键归属，
完成后再提供服务。

在 `prefix_lengths` 或 `prefix_lengths_v2` 中再找出具有正前缀长度的实际键列，与
`column_type` 对照。这些定义不能按上述方式原样创建，需先确认离线替代方案。自动附加的 `__mo_alias_` 主键列不属于用户声明的前缀。
普通字符串前缀不属于此问题。旧 `SET('')` 可能在目录里显示为 `BIGINT UNSIGNED`；
对有前缀而有效列类型不明的条目，核对建表和变更记录或在源版本演练。原始
`rel_createsql` 可帮助定位，经过 ALTER 后它可能过时。

对仍需恢复的受影响保留点，在维护窗口前逐个完成离线演练，并保留原始备份和与之
匹配的源版本二进制，直到对应恢复义务到期或已获批准的替代义务生效：

1. 在隔离环境读取该保留点的表、列、索引和分区元数据，并导出基础行。若修复版支持
   直接查询该命名快照，可用 USE INDEX() 读取基础表；若新版本拒绝原样 RESTORE/CLONE，
   使用匹配的源版本和该备份在隔离环境恢复后导出。保留点是 PITR 时，按承诺的时间点和
   多表一致性范围逐个演练；单个快照的成功不能替代 PITR 或集群级恢复证明。
2. 在修复版创建不含被拒绝前缀定义的新表，显式重建列、主键、分区和依赖。由表负责人
   批准每个前缀索引的替代定义。唯一索引必须确认替代约束符合业务规则并检查基础行冲突。
   将唯一前缀换成全列唯一索引会改变约束，例如旧规则下冲突的 'abc' 和 'abd' 在新规则下
   可以并存。由约束负责人批准未来写入规则，并按旧前缀和候选定义分别核对非 NULL 键元组，
   包含其他键列及实际排序规则。遇到冲突先处理数据和约束，不能自动改索引或丢行。
3. 将基础行写入新表；逐行对照主键、ENUM 序号、SET 位图、NULL 和其他列，再核对新索引的
   物理键及完整 owner。执行提交后的读写检查、重启检查，并从新表创建新快照后实际恢复一次。
   记录旧保留点到新表/新快照的映射，以及原始备份的保留位置。
4. 证明所有承诺的快照、PITR 时间点、表间一致性和分区叶都有恢复路径。未演练、不可见、
   不可读取或定义有歧义的恢复点保持为未解决项，停止升级验收。

已验证的例子是单个普通表，显式整数主键和 `ENUM('abc','abd')` 列。在隔离的新版
实例可以用如下方式从仍可读的命名快照提取基础行，再为修复后的表创建新快照：

```sql
CREATE TABLE db_name.t_recovered (
    id INT PRIMARY KEY, e ENUM('abc','abd'), KEY ix(e)
);

INSERT INTO db_name.t_recovered (id, e)
SELECT id, e FROM db_name.t {snapshot='snapshot_name'} USE INDEX();
```

这个示例选择全列非唯一索引作为替代。实际表要显式补齐可写列及其类型，
按下文的规则无损复制 SET 并逐行对照。表有依赖或有原先的唯一前缀约束时，
需要核对应有的权限和约束后再确定替换方式。这里的新快照保存修复后表的数据和表
定义，旧快照仍保留原定义。多表快照的一致性及 PITR 能力需要按原恢复范围验证。

## 非分区表

保存 `SHOW CREATE TABLE` 和索引目录，记录每个索引的列顺序、前缀、唯一性、选项及
实际可见性。对可以按原定义重新创建的普通和 UNIQUE 索引，使用修复版逐个重建，例如：

```sql
ALTER TABLE db_name.t DROP INDEX ix_status;
CREATE INDEX ix_status ON db_name.t(status);
```

DROP 和 CREATE 分别执行，不能在索引缺失时恢复业务。UNIQUE 重建若报重复键，检查并
处理基础表数据后再试，不会自动删除行；报错中的重复值可能显示为序列化键的十六进制。
遇到无法保留原定义的索引或依赖时，不要继续升级。

恢复流量前，用基表扫描与同定义的全新验证索引逐项核对每个索引的物理键和完整主键归属。
应按多重集合双向比较 (key, owner)，包括缺失、多余和重复项；分区索引逐叶核对。
验证索引应从基表行完整写入，并保留列顺序、类型、支持的前缀和唯一性。
不要用公开 SQL 的 serial(e, ...) 计算预期物理键，因为公开函数仍可按显示值绑定。
验收还需核对基表的主键、ENUM 序号、SET 位图和 NULL。用隔离副本验证重启后 DELETE
删除正确的基表行及其索引项，且重复非 NULL 唯一键仍被拒绝。核对失败、重建中断或结果
不明确时保持停流，先检查目录和实际索引状态再决定是否重建。


## 分区表：离线影子表迁移

旧版本的独立 `CREATE INDEX` 可能只在叶分区创建索引，父表 `SHOW CREATE TABLE` 会漏掉它。
不要对分区父表照搬上面的 DROP/CREATE：已有叶可能遗留旧键，后续新分区也可能缺索引或
写错索引表。本流程为已验证的有限场景提供迁移：同库普通表，显式稳定整数主键，RANGE
分区，以及能在初始 CREATE 中无损表达的可见普通二级索引。已使用 `v4.2.8-hotfix-20261119`
和 `v4.2.9` 的持久化数据验证 ENUM/SET 复合索引、普通兄弟索引、NULL、空成员和新增分区。
对 `v4.2.9` 的两叶 HASH 表，还验证了父表无索引、两个叶表均有同一个普通 ENUM 索引的迁移：
迁移前有一行缺少叶索引键；迁移后逐叶比较键和主键归属，并在切换、删除和重启后复核。
其他 HASH 定义、源版本、索引类型、分区类型或复杂表结构需要另行验证。后续 ALTER 索引可能使保存的
建表定义与当前定义不一致；
本流程不保证这种变更后再 ADD PARTITION 的行为，需在执行前另行评估。

影子表是**新表 ID**。迁移前必须确认表 ownership、对象级授权、入向和出向外键、表级
PITR、发布订阅、CDC、视图及其他依赖不会因 ID 改变而丢失，或已有经过验证的处理方案。
还要核对 AUTO_INCREMENT、生成列、插件索引、列和索引选项，以及所有 ENUM/SET 的有效成员
及顺序。旧目录中的 ENUM 定义可能有歧义；无法确认有效域或依赖时，不要执行切换。

### 1. 盘点父表和所有叶

下面以 `db_name.t` 为例。保存父表原始 CREATE、`SHOW CREATE TABLE db_name.t`、父表 ID、
每个叶及其索引；将 SQL 中的库名和表名改为实际名称：

```sql
SELECT rel_id, relname, rel_createsql
FROM mo_catalog.mo_tables
WHERE reldatabase = 'db_name' AND relname = 't';

SELECT t.relname, t.rel_id, i.name, i.type, i.algo, i.algo_table_type,
       i.algo_params, i.is_visible, i.hidden, i.comment, i.column_name,
       i.ordinal_position, i.options, i.index_table_name
FROM mo_catalog.mo_tables AS t
LEFT JOIN mo_catalog.mo_indexes AS i ON i.table_id = t.rel_id
WHERE t.reldatabase = 'db_name'
  AND (t.relname = 't' OR t.rel_id IN (
      SELECT p.partition_id FROM mo_catalog.mo_partition_tables AS p
      WHERE p.primary_table_id = (
          SELECT rel_id FROM mo_catalog.mo_tables
          WHERE reldatabase = 'db_name' AND relname = 't')))
ORDER BY t.relname, i.name, i.ordinal_position;
```

对照各叶确认完整索引集合和定义；父表没有、只有叶表有的索引也必须计入。将 `algo_params`
中的前缀列与实际列类型逐一对照，并检查原始 `rel_createsql`。若前缀只存在于历史 CREATE，
确认当前父表和每个叶都已无该索引后，可在满足影子表全部条件时按实际有效定义重建影子表；
若实际索引仍含 ENUM/SET 列前缀则不要升级。`ordinal_position` 是索引内的列顺序，不能用来
推断不同索引的物理顺序。索引定义或叶之间有无法解释的差异时停止。
检查影子表名、备份表名以及派生的叶表名均未占用，并预留复制数据和索引所需空间。

### 2. 创建、复制并核对

在修复版中，手工创建同库影子表，把盘点确认的**所有**索引写在初始 `CREATE TABLE` 内，
保留列、主键、分区边界和索引的实际定义。不要仅依赖可能缺索引的父表 `SHOW CREATE`。
下面只是已经验证的 `id/e/s/n` 示例，不能代替其他表的完整定义：

```sql
CREATE TABLE db_name.t_rebuild (
    id INT PRIMARY KEY,
    e ENUM('', 'red', 'green'),
    s SET('', 'a', 'b'),
    n INT,
    KEY sn(n),
    KEY ie(e, s)
) PARTITION BY RANGE(id) (
    PARTITION p0 VALUES LESS THAN (10),
    PARTITION p1 VALUES LESS THAN (20)
);

INSERT INTO db_name.t_rebuild (id, e, s, n)
SELECT id, e, s + 0, n FROM db_name.t USE INDEX();
```

例如，上述 HASH 已验证场景的源表是 `id INT PRIMARY KEY, e ENUM('z','a')`，
父表没有索引，两个叶表各有 `KEY idx(e)`。影子表的定义和复制语句为：

```sql
CREATE TABLE db_name.t_rebuild (
    id INT PRIMARY KEY, e ENUM('z','a'), KEY idx(e)
) PARTITION BY HASH(id) PARTITIONS 2;
INSERT INTO db_name.t_rebuild (id, e) SELECT id, e FROM db_name.t USE INDEX();
```

为每个 SET 列使用数值投影。直接复制 SET 的显示字符串可能将 bitmap 1 变成 0，而两者都
显示为空。ENUM 保持直接列投影；将 ENUM 改成数值投影时，ordinal 0 可能导致复制失败。
实际表有其他列时必须补齐可写列，并确认所有值都被无损复制。

按主键双向核对**全部行**，比较 NULL、每个 ENUM 的 ordinal、每个 SET 的 bitmap 和其他列
的完整值；仅比较行数或显示字符串不够。对于上例，以下两个结果都必须为 0：

```sql
SELECT COUNT(*)
FROM db_name.t AS o USE INDEX()
LEFT JOIN db_name.t_rebuild AS n USE INDEX() ON o.id = n.id
WHERE n.id IS NULL OR NOT (o.e + 0 <=> n.e + 0)
   OR NOT (o.s + 0 <=> n.s + 0) OR NOT (o.n <=> n.n);

SELECT COUNT(*)
FROM db_name.t_rebuild AS n USE INDEX()
LEFT JOIN db_name.t AS o USE INDEX() ON o.id = n.id
WHERE o.id IS NULL;
```

对于其他列，按实际类型扩展核对，不能依赖可能忽略字节差异的字符串比较。
逐叶核验重建表各索引的 `(key, owner)`，并对照等价普通表的插入结果；例如通过上面的目录
查询找到隐藏索引表后，查询 `SELECT __mo_index_pri_col, HEX(__mo_index_idx_col) FROM
\`索引表名\` ORDER BY __mo_index_pri_col`。NULL、重复值及各叶都要覆盖。任一核对失败都保持
停流，不执行切换。

### 3. 切换并验收

记录原表和影子表的 `rel_id`。在无活动事务的维护连接执行一条语句：

```sql
RENAME TABLE db_name.t TO db_name.t_backup, db_name.t_rebuild TO db_name.t;
```

使用 `RENAME TABLE`；不要改成两条 `ALTER TABLE ... RENAME`。提交成功不代表其他 CN 已
看到新表。保持停流和 CN 拓扑稳定，在执行切换的 CN 上运行以下命令，并确认返回的同步
CN 数量与全部拟接流量的 CN 一致、水位非零；该数量不能证明节点身份。命令失败、节点
不可达或无法核对路由时不要恢复业务，未覆盖或新加入的 CN 不得接流：

```sql
SELECT mo_ctl('cn', 'syncCommit', '');
```

随后逐个直连每个业务 CN，使用新的 autocommit 连接执行下列查询。结果必须恰好两行：`t`
指向记录的影子表 ID，`t_backup` 指向原表 ID，`t_rebuild` 不存在。任一节点仍看到旧值、
缺失或重复结果时保持停流；同步不会结束已有事务。

```sql
SELECT relname, rel_id FROM mo_catalog.mo_tables
WHERE reldatabase = 'db_name' AND relname IN ('t', 't_backup', 't_rebuild');
```

在每个 CN 重新检查分区、索引、数据、应用角色及其他依赖，保留备份表和升级前备份。若连接
在提交时中断，继续保持停流，先确认事务结束并同步，再由新连接按表名和已记录的 ID 判断是否
已切换，不要盲目重试。恢复业务时使用新连接；恢复写入后备份表不含新写入，不能直接切回而
不对账。

完成所有受影响表并验证后，再恢复应用及后台流量。
