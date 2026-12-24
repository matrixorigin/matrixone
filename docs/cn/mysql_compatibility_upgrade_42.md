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

## 唯一键和排序规则

[显式列级 `COLLATE utf8mb4_general_ci` 的主键和唯一键](https://github.com/matrixorigin/matrixone/issues/35976) 需要单独验收。在 `d6694fdd5f` 上，给旧表增加无关列就可能让原本只命中一行的条件命中两行。包含此修复的版本沿用 4.2.9 的原始字节键语义。新建表和 COPY ALTER 后的表都允许 `AbC` 和 `abc` 作为不同的键共存，`WHERE k='abc'` 只匹配后者。已采用 `utf8mb4_unicode_ci` 权重编码的唯一索引保持原有行为。

在隔离副本上，按业务键测试大小写变体的插入、等值查询、更新和删除，并在计划执行的 DDL 前后比较实际命中的主键。增加或删除唯一约束时也要复核比较行为。对于要求忽略大小写判重的应用，仅声明 `utf8mb4_general_ci` 仍无法满足要求。若匹配结果或唯一约束不符合业务预期，停止相关表的迁移和写入切换，按业务规则处理冲突。临时写入应使用经核对的独立主键。仅检查表定义或 `information_schema.COLUMNS` 不足以确认匹配行为。

例如，表中已有 `(1, 'AbC')`、`(2, 'abc')`，其中 `id` 是主键，`k` 是上述唯一键。在升级副本上加列前后分别运行下列只读查询。如果结果从 `2` 变成 `1, 2`，使用同一条件的 UPDATE 或 DELETE 也可能影响两行。

```sql
SELECT id FROM t WHERE k = 'abc' ORDER BY id;
```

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

相关跟踪见 [4.2.10 升级清单](https://github.com/matrixorigin/matrixone/issues/35429) 和 [PHP/MySQL 兼容性总单](https://github.com/matrixorigin/matrixone/issues/34155)。
