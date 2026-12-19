# 4.2.9 升级前后核对 UNCOMPRESS 派生数据

函数编号和重载序号不变。升级后，已有表达式和新 SQL 的 `COMPRESS` 都写入
MySQL 格式（四字节小端长度和 zlib 流）。`UNCOMPRESS` 返回 BLOB，先读 zlib，
失败时再读旧版原始 DEFLATE。已有压缩数据无需重新编码。旧版无法读取新写入的 zlib 数据。
两个函数对空字符串都返回空字符串。`UNCOMPRESSED_LENGTH` 对不超过四字节的非 NULL
输入返回 0，否则读取长度前缀的低 30 位。

旧版可能把合法输入算成 NULL，例如解压 40000 个 A。修复版读取完整的压缩流，
忽略流结束后的附加字节。zlib 的长度前缀是输出容量，原始 DEFLATE 的长度必须与实际
输出一致。截断、声明容量超过 64 MiB 或输出超过声明容量时返回 NULL。

**恢复业务前必须核对持久化结果。** 旧行的 STORED 生成列和索引仍可同时保存旧值，
所以仅比较索引和全表扫描会漏报。只在查询时解压且未保存计算结果的表无需迁移。

## 停机前盘点

按租户执行以下查询，并用 `SHOW CREATE TABLE` 保存完整定义和索引。查询只提供候选，
还要检查间接引用、虚拟列上的索引、CHECK、默认表达式和应用自行物化的结果。
仅使用 `COMPRESS_V2` 和 `UNCOMPRESS_V2` 的表达式不受此次修复影响。

```sql
SELECT table_schema, table_name, column_name, generation_expression
FROM information_schema.columns
WHERE LOWER(generation_expression) LIKE '%compress%';
```

停止业务读写、后台写入及下游同步，记录行数和主键，完整停机并保留可恢复的旧版备份。
用修复版启动，保持维护窗口。先在备份副本上演练，预留改写数据、日志和重建索引的空间。

## 重算后再重建

以下示例针对普通表 `frames(id, payload, n)`，其中 `n` 是
`OCTET_LENGTH(UNCOMPRESS(payload))` 的 STORED 生成列，`ix_n` 是其普通索引。
按实际表达式从基础列重算，使用 NULL 安全比较。对于 UNIQUE，先按完整新键检查冲突，
例如单列唯一键可执行第二条查询。检查新值是否违反 CHECK 或非空约束。

```sql
SELECT id, n, OCTET_LENGTH(UNCOMPRESS(payload)) AS actual
FROM frames IGNORE INDEX (ix_n)
WHERE NOT (n <=> OCTET_LENGTH(UNCOMPRESS(payload)));

SELECT OCTET_LENGTH(UNCOMPRESS(payload)) AS new_n, COUNT(*)
FROM frames IGNORE INDEX (ix_n)
GROUP BY OCTET_LENGTH(UNCOMPRESS(payload))
HAVING new_n IS NOT NULL AND COUNT(*) > 1;
```

发现约束冲突时停在维护窗口，由表负责人处理。不要用 IGNORE 跳行或删除唯一约束。
例如两个旧 NULL 都变为 40000 时，唯一键会拒绝更新。以下操作只适用于可安全更新
基础列的表。先排除自动更新时间、触发器等副作用。大表按主键范围分批提交并记录进度。

```sql
UPDATE frames SET payload = payload;
ALTER TABLE frames DROP INDEX ix_n;
CREATE INDEX ix_n ON frames(n);
```

第一个语句让写入路径重新计算生成列。仅重建索引会再次写入旧的生成值。
按原定义重建所有依赖索引，保留复合键顺序和唯一性。若不能安全原地更新，
应在隔离副本按修复后的 DDL 重建，从原始输入复制可写列，核验约束和依赖后再切换。
默认值或应用物化结果需结合原始输入和业务记录核对，不能把所有 NULL 当作错误。

## 验收与恢复

- 重新执行差异查询，结果必须为空。核对基础数据、主键和行数，检查约束与索引定义。
  在隔离副本写入同一输入的新行，分别用 FORCE INDEX 和 IGNORE INDEX 查询新旧行，
  用 EXPLAIN 确认实际访问路径。重启后复查。
- 中断后保持停流。核对已提交批次，从基础列复查剩余差异。DDL 分步生效，
  用 SHOW CREATE TABLE 确认缺少哪些索引，再按保存的定义补建并重新验收。
- 无法完成时停止修复版，用升级前的完整备份恢复旧版。不要直接用旧二进制打开
  已升级的数据目录。恢复会丢失备份之后的写入。恢复旧快照或 PITR 后也需重新核对。

## 跨版本回归

在独占测试集群运行 [uncompress.sh](../../test/upgrade/uncompress.sh)，使用同一数据目录。
脚本创建专用库 `uncompress_upgrade`，已有同名库时建库失败。将连接参数传给 mysql 客户端。

```bash
# v4.2.9
test/upgrade/uncompress.sh seed -h127.0.0.1 -P6001 -uroot -p
# 完整停机，换修复版启动
test/upgrade/uncompress.sh upgrade -h127.0.0.1 -P6001 -uroot -p
# 修复版再次重启后
test/upgrade/uncompress.sh verify -h127.0.0.1 -P6001 -uroot -p
```

升级阶段先验证旧行 1 仍为 NULL、同输入的新行 5 为 40000，再执行维护。
完成后两种访问路径都必须返回 1 和 5，短输入、NULL 和损坏帧对照值也必须符合预期。
