# 4.2.9 升级到 4.2.10 前的 SQL 兼容性检查

面向迁移和应用负责人。以下行为在 v4.2.9 和 4.2-dev 的 `d6694fdd5f` 上对照过。定版前请在候选版本复核。放流前优先检查窄整数自增列、依赖大小写的唯一键和事务内的存储过程。升级后应等目录升级完成，再执行修复 DDL。

## 窄整数自增列

v4.2.9 可能给自增列一次预留 10,000 个号码。即便只写过 3 行，持久化计数也可能已经到 10,000。旧进程可以继续消费已经预留的号码，重启后新进程从 10,001 开始，超过 `TINYINT` 的取值范围。此时自动发号和部分 COPY ALTER 都可能报 1690。仅重启旧版本也能触发。

### 升级前排查

使用有权读取目录的账号，在每个租户内按业务库运行以下只读查询，把 `tiup` 换成目标库名。脚本针对 4.2 的自增目录，按列位置关联。结果只列出已达或超过类型上限的计数。对照表结构核实自增列，尤其是有过历史改名或列重排的表。

```sql
WITH counters AS (
    SELECT c.att_database AS db_name, c.att_relname AS tbl_name,
           c.attname AS col_name, mo_show_visible_bin(c.atttyp, 2) AS col_type,
           i.offset AS allocated_through, i.step AS increment_step
    FROM mo_catalog.mo_columns AS c
    JOIN mo_catalog.mo_increment_columns AS i
      ON c.att_relname_id = i.table_id AND c.attnum = i.col_index + 1
    WHERE c.account_id = current_account_id()
      AND c.att_is_auto_increment = 1
      AND c.att_database = 'tiup'
), limits AS (
    SELECT counters.*,
           CASE col_type
               WHEN 'TINYINT' THEN 127
               WHEN 'TINYINT UNSIGNED' THEN 255
               WHEN 'SMALLINT' THEN 32767
               WHEN 'SMALLINT UNSIGNED' THEN 65535
           END AS max_id
    FROM counters
)
SELECT db_name, tbl_name, col_name, col_type,
       allocated_through, increment_step, max_id
FROM limits
WHERE allocated_through >= max_id
ORDER BY db_name, tbl_name, col_name;
```

`allocated_through` 表示已预留到的号码，不能证明业务实际发过哪些号码。命中后先安排相关表的停写窗口并保留可恢复备份，记录表定义、行数、当前最大值和已发出的历史最大值。排查后若发生新写入或重启，切换前重新检查。

### 升级后按表选择一种修复方式

**有可靠历史记录且仍有可用号码**。在所有 CN 和 TN 完成升级后，使用独立连接执行显式重设。目标值必须在列类型范围内，并超过业务确认的历史最大发号值。以下示例假设表中仍有 ID 1、2、3，历史上还发出过已删除的 4，业务确认可以从 5 继续。

```sql
SHOW CREATE TABLE tiup.employee;
SELECT COUNT(*), MAX(id) FROM tiup.employee;
ALTER TABLE tiup.employee AUTO_INCREMENT = 5;
```

[4.2-dev 的原地重设](https://github.com/matrixorigin/matrixone/pull/35779) 会核对当前表内最大值。它无法识别已经删除、仍被外部系统引用的号码。勿把 `MAX(id)+1` 或 `AUTO_INCREMENT=1` 直接用于批量修复。重设可能需要读取业务表，在维护窗口逐表执行。

**历史最大发号值未知或已经用尽**。优先在副本上评估扩列，保留计数向前推进的行为。先确认外键、关联列、驱动与下游都能接受更宽的类型。以下示例仅适用于原列为有符号自增主键且没有其他列属性的简单表。

```sql
ALTER TABLE tiup.employee MODIFY COLUMN id BIGINT AUTO_INCREMENT;
```

保留原列的符号和其他定义。原列为无符号时使用 `BIGINT UNSIGNED`。扩列可能复制整表，预留空间和维护时间。大类型会预留号段，新增 ID 可以跳号。若不能安全重设或扩列，先保持停写。不要直接改系统目录。

**验证**。用升级副本重跑排查 SQL，核对旧主键和行数。在副本上通过不同 CN 交替写入并回读，验证新 ID 超过业务历史上限、没有重复、重启后仍可发号。若业务依赖 COPY ALTER，再验证相应 DDL。见 [#35875](https://github.com/matrixorigin/matrixone/issues/35875)。

## 范围表达式生成列

4.2.9 的 `prefix_between` 和 `prefix_in_range` 可能把批次首行的上下界或开闭标志用于整批。例如两行的值均为 `a1`，上界均为 `b`，下界依次为 `z` 和 `a`。旧版可能将两个结果都存为假，4.2.10 按行求值，第二行为真。升级不会改写已经存储的生成值和索引键。

停写并备份后，逐租户排查候选表，再用 `SHOW CREATE TABLE` 核实表达式及其依赖。下列查询也列出使用 `in_range` 的列，便于核对空区间、NULL 和无效标志。上下界固定且标志恒为 0 至 3 的前缀比较无需因逐行求值而重建。

```sql
SELECT table_schema, table_name, column_name, extra, generation_expression
FROM information_schema.columns
WHERE LOWER(generation_expression) LIKE '%prefix_between%'
   OR LOWER(generation_expression) LIKE '%in_range%'
ORDER BY table_schema, table_name, column_name;
```

在隔离副本上等目录升级完成后，用新版本按原始 DDL 建影子表，只复制普通列，让生成列和依赖索引从源值重新计算。按主键核对行数、生成值和索引查询结果，覆盖 NULL 和同批次内不同的边界。仅重建旧存储值上的索引无法纠正生成值。对受影响的表，在维护窗口内完成重建和依赖切换后再放流。遇到唯一键冲突或约束失败时保留原表，核对冲突行并处理后重新构建。切换前可丢弃未完成的影子表重试，回退到升级前备份会丢失备份后的写入。

## 唯一键和排序规则

### PAD SPACE

[旧表原始字节键](https://github.com/matrixorigin/matrixone/issues/35976)和[新建表的比较语义](https://github.com/matrixorigin/matrixone/issues/31170)不能只靠列的 COLLATE 声明区分。仅改查询比较会让唯一键允许写入查询认为相同的值；按声明重解释旧索引又会改变历史行的可寻址性。因此升级不批量重建、不改写旧索引，使用索引自身的 `algo_params.key_encoding` 选择表示：

- 4.2.9 未标记的完整单列 VARCHAR 唯一键保持原始字节语义。COPY ALTER 保留同一个索引时继续使用原表示。原有 `utf8mb4_unicode_ci_v1` 保持不变。
- 升级后新建的完整单列 VARCHAR 唯一键，按列的有效选择器写入 `utf8mb4_bin_pad_v1` 或 `utf8mb4_general_ci_v1`。回填、判重、更新和删除使用同一权重，原列保留原始字节。两者都忽略尾部空格，前者区分大小写。主键、复合键和前缀键不在此次转换范围。删除后重建属于新建，不能用它来模拟保留旧键。
- 新建表用已有 `FeatureFlag` 的第 7、8 位（从 0 起）分别记录从数据库继承的 `utf8mb4_bin` 和 `utf8mb4_general_ci`，与 ENUM/SET 的服务器回退值分开保存。ADD/MODIFY、LIKE 和 COPY 沿用建表时的来源。旧表没有这两位，不能从服务器回退值、现有列或当前数据库反推声明。表或列显式指定的规则优先。
- 新生成列和 CHECK 按查询时的规则绑定比较函数，原始字节主键仍按字节比较，再将列引用归一到存储类型。旧表达式沿用已保存的函数和比较方式。不能仅因后来重建了列元数据就把旧的字节比较改为 PAD SPACE。

停写后保留升级前的完整可恢复备份，停掉所有服务再整体替换二进制。物理恢复须保留目录、索引和数据的一致性；仅导出 SQL 再建表是新绑定，不会复制原始索引标记。先在隔离副本上验证大小写和尾空格变体的插入、等值查询、更新、删除及生成列重算，重启后再次核对。用 `HEX(k)` 确认存储字节；仅检查 `SHOW CREATE TABLE` 不足以判断键编码。若回填因已有等价行失败，确认原表可读、失败索引未生效，按业务规则解决冲突后再执行 DDL。不要手工改标记。回退须将升级前备份恢复到独立的旧版本环境，会丢失备份后的写入；不支持混版运行或对新目录直接降级。

例如，4.2.9 表中已有 `(1, 'AbC')`、`(2, 'abc')`，其中 `id` 是主键，`k` 是未标记的 `utf8mb4_general_ci` 唯一键。在升级副本上加列前后分别运行下列只读查询。如果结果从 `2` 变成 `1, 2`，使用同一条件的 UPDATE 或 DELETE 也可能影响两行。

```sql
SELECT id FROM t WHERE k = 'abc' ORDER BY id;
```

### 浮点键和二进制前缀索引

从 4.2.9 升级时，先停写并保留可恢复的原始备份。在隔离副本上等待目录升级完成，再以各租户管理员身份逐库执行下列盘点。对物理克隆、快照和 PITR 恢复出来的表也执行同一检查。升级不会自动决定冲突行的归属。

```sql
SELECT t.relname, t.rel_id, i.name, i.type, i.ordinal_position, i.column_name,
       CASE WHEN LENGTH(c.attr_enum) > 0 THEN mo_show_visible_bin_enum(c.atttyp, c.attr_enum)
            ELSE mo_show_visible_bin(c.atttyp, 3) END AS column_type,
       mo_index_sub_part(i.algo_params, i.column_name) AS prefix_len,
       i.algo_params
FROM mo_catalog.mo_tables t
JOIN mo_catalog.mo_indexes i ON i.table_id = t.rel_id
LEFT JOIN mo_catalog.mo_columns c ON c.att_relname_id = t.rel_id AND c.attname = i.column_name
WHERE t.account_id = current_account_id() AND t.reldatabase = DATABASE()
ORDER BY t.relname, i.name, i.ordinal_position;
```

保留完整索引的所有列，包含不可见索引。对照 `SHOW CREATE TABLE` 核对列和前缀。参数无法解析时 `prefix_len` 也可能为空。遇到缺列、未知编码或父表和分区叶定义不一致时，先查清差异再切换。分区表须逐叶核对，并按实际约束范围检查跨分区冲突，参见[分区表的盘点和影子表切换](enum_set_index_upgrade_42.md)。

- 对含 `FLOAT` 或 `DOUBLE` 的主键和唯一键，检查是否有不同物理键在数值比较时相等。旧数据可能同时保存负零和正零。即使查询已能返回所有匹配，仍要解决重复键。
- 对 `BINARY`、`VARBINARY`、`BLOB` 的正长度前缀，检查 `algo_params` 中的 `binary_prefix_encoding`。未标记的唯一和普通前缀索引均须重建。需要计算旧索引键的写入会报 `offline rebuild`。仅更新非索引列可能成功，不能据此放流。

以下示例分别检查浮点主键和两字节唯一前缀。按基础行全表扫描，核对执行计划。二进制值 `0xC3A941` 和 `0xC3A942` 的前两个字节均为 `C3A9`。用十六进制的前四位检查可避免按字符截断。

```sql
SELECT k+0 AS numeric_key, COUNT(*) FROM floats_src
GROUP BY k+0 HAVING COUNT(*) > 1;

SELECT LEFT(HEX(k), 4) AS prefix_hex, COUNT(*) FROM bytes_src IGNORE INDEX(uk)
WHERE k IS NOT NULL GROUP BY LEFT(HEX(k), 4) HAVING COUNT(*) > 1;
```

复合键需将所有键列按定义顺序加入分组，用实际前缀长度及对应的比较规则。唯一键任一分量为 NULL 的行不参与冲突判定。示例用于定位冲突，最终以目标表重建及唯一性校验为准。

发现冲突后保留原表，由数据负责人明确每一行的目标键。用核准的映射从基础行写入新建的空表，或在无冲突时按原定义重建受影响的索引。禁止直接补写目录标记。切换前核对所有主键、关联外键、行值及依赖索引，确认二进制前缀已标记为 `bytes_v1`。比较全表和索引路径的查询结果，检查 JOIN 的实际行对，验证非冲突写入、重复键拒绝、回滚及重启后的结果。任一项未通过时保留备份并继续停流。

可用[跨版本回归脚本](../../test/upgrade/index_keys.sh)在一次性测试集群上演练。依次在 4.2.9 运行 `seed`、停机升级且目录就绪后运行 `upgrade`、重启后运行 `verify`。脚本创建专用测试库，示例中给两行分配的新值仅适用于测试数据。

## 客户端与事务

| 场景 | 升级后行为 | 迁移检查 |
| --- | --- | --- |
| 一次文本请求包含多条 SQL | 连接没有启用 `CLIENT_MULTI_STATEMENTS` 时返回 1064，首条也不执行 | 优先拆成单条请求，需要原子性时使用同一事务。确有需要的批处理连接显式启用并消费所有结果集 |
| 普通读写事务中的顶层 `CALL` | `BEGIN` 或 `autocommit=0` 下返回 20105，实测只读过程也被拒绝 | 排查连接池初始化和框架外层事务。旧版过程写入可能在外层回滚后仍然存在 |
| 显式只读事务 | 本次只读过程可执行，写过程返回 1792 | 验证实际过程及其嵌套调用。需要同一事务提交或回滚的业务应让步骤直接使用调用方事务 |
| 显式设置 `REPEATABLE READ` | 在本次双连接实测中，事务内重复普通读取保留首次快照。并发提交在新事务可见 | 检查轮询代码。需要逐语句观察已提交变更时验证 `READ COMMITTED` |

多语句的连接选项包括 Connector/J 的 `allowMultiQueries=true`、Go MySQL 驱动的 `multiStatements=true` 和 PyMySQL 的 `client_flag=CLIENT.MULTI_STATEMENTS`。这些选项不改变存储过程的事务边界。可独立提交的过程可使用单独的自动提交连接。避免在已有写入的事务中临时启用自动提交。

## 应用结果、数据导入和错误处理

| 项目 | 本次对照和建议 |
| --- | --- |
| 空更新 | 未启用 `CLIENT_FOUND_ROWS` 时，匹配一行但值未改变的 UPDATE 受影响行数由 1 变为 0。启用时仍为 1。检查基于行数判断记录存在的逻辑 |
| 多行自增插入 | 一次自动生成 1、2、3 后，`LAST_INSERT_ID()` 由 3 变为 1。不要据此推算整批主键 |
| FLOAT 比较 | `FLOAT` 列存入 0.1 后，`WHERE f=0.1` 可能不再命中。复查范围端点和精确相等判断。精确小数业务评估 DECIMAL |
| 无符号减法 | `CAST(3 AS UNSIGNED)-5` 默认报 1690。显式启用 `NO_UNSIGNED_SUBTRACTION` 的测试返回 -2。修改 sql_mode 时保留所需的其他模式 |
| BINARY 宽度 | 原版能向 `BINARY(1)` 写入两个字节，新版拒绝并返回 1406。检查实际字节长度 |
| DATETIME 小数位 | 文本协议中 `DATETIME(3)` 的整秒值会显示 `.000`。复查字符串比较、序列化和快照测试 |
| INVISIBLE 列 | 直接声明和转储文件中的 `/*!80023 INVISIBLE */` 都可能报 20105。导入前检查建表语句，明确列可见性及 INSERT 列清单，避免盲删标记 |
| 错误码 | 本次缺表、缺列、向非空主键写入 NULL 分别由 1064、20301、3819 变为 1146、1054、1048。检查驱动异常映射和重试条件 |

## 表权限直接授予用户

本节适用于包含 [#36277](https://github.com/matrixorigin/matrixone/pull/36277) 的版本。
升级时先停止集群全部服务，替换全部二进制文件后再启动。等目录升级完成，再核对授权。
不支持滚动升级、混用新旧服务或降级。

### 目录含义和读取范围

直接授予用户的表权限沿用租户内的 `mo_catalog.mo_role_privs` 表。
`role_id` 是有符号整数，非负值仍表示角色。直接授权使用 `-1 - user_id`，
用户 0 对应 -1。`role_name` 中的 `@user:<id>` 用于标识记录，关联依据是同一租户内的用户 ID。
这项变更无需改表、回填历史角色记录或向 `mo_user_grant` 写入角色成员关系。
不带主机名的目标优先匹配角色。直接授权不支持列级权限和 `WITH GRANT OPTION`。

- 表权限检查同时读取用户直接授权和生效角色的权限。撤销直接授权不会删除角色授权。
- 管理员用 `SHOW GRANTS FOR '用户名'@'%'` 查看直接授权和已授予角色提供的记录。
  输出沿用授权范围标记，例如 `d.t` 表示指定表、`d.*` 表示库内所有表。
  `SHOW GRANTS FOR ROLE` 只列出角色记录。
- 删除用户时一并清理直接授权。按同名重建的用户使用新的用户 ID。
  自行读取目录的报表须保留有符号 ID，单独关联 `mo_user` 才能列出直接授权。

### 恢复后核对

账号级快照或 PITR 恢复要同时保留该账号的用户目录和用户 ID。
恢复过程保留有符号的授权主体 ID，按库表身份重新绑定目标对象 ID，跳过未恢复的对象。
单库或单表恢复使用目标账号现有授权，按恢复后的对象重新绑定，未保留的对象会清理对应记录。
不要跨租户单独复制授权行，也不要按用户名推断用户 ID。

放流前，用管理员账号核对同一用户在恢复前后的 `SHOW GRANTS`。
在验收库分别检查角色授权、直接表授权和库范围授权，再逐项撤销测试用的直接授权，
确认角色记录仍保留。旧版本无法正确解释或清理负数主体记录。
在旧版本上看不到记录不能作为已撤销的依据。

相关跟踪见 [4.2.10 升级清单](https://github.com/matrixorigin/matrixone/issues/35429) 和 [PHP/MySQL 兼容性总单](https://github.com/matrixorigin/matrixone/issues/34155)。
