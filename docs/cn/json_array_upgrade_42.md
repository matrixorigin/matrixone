# 4.2 升级时重算依赖 JSON 数组比较的生成列

v4.2.9 将空数组与任意非空数组判为相等。修复版按首个不同元素排序，共同前缀相同时短数组在前。
例如 `[] = [2]` 从真变为假，`[] = []` 仍为真。升级后旧行保留原生成值，新写入按新规则求值。
**受影响的表须在恢复流量前重算生成列并重建依赖索引。** 普通 JSON 原始值无需改写。

## 停机前盘点

按租户列出候选列，结合 `SHOW CREATE TABLE` 检查 STORED 和 VIRTUAL（4.2 均物化）、
间接引用、CHECK 和依赖索引。检查所有调用 JSON 比较的表达式，包括排序关系、空值安全等于、
对象或数组内嵌的数组。仅按表达式文本搜索 `[]` 会漏掉两列比较。

```sql
SELECT table_schema, table_name, column_name, generation_expression
FROM information_schema.columns
WHERE generation_expression IS NOT NULL AND generation_expression <> '';
```

停止业务读写、后台任务和下游同步，记录行数、主键、完整 DDL 和版本。完整停机，保留可恢复的
旧版备份和对应二进制。先在副本演练。用目标版本启动并确认目录升级完成，保持停流。

## 重算和验收

以 `pairs(id, a JSON, b JSON, same BOOL GENERATED ALWAYS AS (a=b) STORED, KEY ix_same(same))`
为例。按实际定义替换表名、表达式和索引。从基础列展开全部依赖，绕过旧索引核对生成值。

```sql
SELECT id, same, (a=b) AS expected FROM pairs IGNORE INDEX (ix_same)
WHERE NOT (same <=> (a=b));
```

先用新表达式复核 CHECK、非空约束和唯一性。按完整新唯一键分组，考虑 NULL 语义。
如发现冲突，保持停流，由表负责人确定处理方式。确认原地更新无自动时间戳等副作用且
不会出现临时唯一键冲突后，写入表达式引用的基础列触发重算，再按原定义重建所有依赖索引，
保留唯一性和复合键顺序。单独重建索引仍会读到旧生成值。

```sql
UPDATE pairs SET a=a;
ALTER TABLE pairs DROP INDEX ix_same;
CREATE INDEX ix_same ON pairs(same);
```

大表按主键分批提交并记录进度。中断后保持停流，核对当前 DDL，重跑未确认的批次，
对已删除的索引直接补建。原地更新有副作用或键值互换时，在隔离副本按目标 DDL 建新表，
仅复制可写基础列，核对依赖和约束后再切换。

重启后复查行数、主键和 DDL，重跑差异查询应返回零行。用 `EXPLAIN` 确认
`FORCE INDEX` 和 `IGNORE INDEX` 分别走索引和全表扫描，对比完整主键集合，
与目标版新表和新写入结果一致后再恢复流量。回退时用旧版二进制恢复升级前备份，
不能直接降级数据目录。恢复将丢失备份后的写入。

## 隔离实例复现

在空的 v4.2.9 实例执行 `bash test/upgrade/json_array.sh seed`，各阶段在末尾追加 mysql
客户端连接参数。停机后用修复版打开同一数据目录，依次执行同一脚本的
`upgrade`、`rebuild`、`verify` 阶段。每个阶段最多等待 120 秒，确认 4.2.10 的目录升级
已完成（version=4.0.6，version_offset=6，state=2）。重启修复版后再次执行 `verify`。

两种生成列的旧行 1（`[]` 和 `[2]`）与对照行 2（两个 `[]`）原先都为真。
升级后仅旧行 1 与实时比较不符，新插入的相同输入行 3 为假。重算后索引与全表扫描
都应返回假值行 1、3 和真值行 2。

可在隔离实例演练索引重建中断。在 `json_array_upgrade` 库执行
`ALTER TABLE pairs_stored DROP INDEX ix_same;` 后停机。重启并用 `SHOW CREATE TABLE pairs_stored`
确认索引缺失后，执行 `CREATE INDEX ix_same ON pairs_stored(same);`，再次运行 `verify`。
