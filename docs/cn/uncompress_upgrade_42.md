# 4.2.9 升级前后核对 UNCOMPRESS 派生数据

修复版读取完整的压缩流。旧版可能把合法输入算成 NULL，例如解压 40000 个 A。
新绑定的 SQL `COMPRESS`（387/4–7）生成 MySQL zlib 格式。已持久化的
`COMPRESS`（387/0–3）继续生成 4.2.9 的带长度前缀的原始 DEFLATE。已有压缩数据
无需重新编码。已持久化的 `UNCOMPRESS`（388/0–3）和新绑定的 `UNCOMPRESS`
（388/4–7）均可读取这两种格式，升级后的生成列和索引因此可以处理旧数据及
使用新 `COMPRESS` 写入的数据。空字符串在旧绑定中仍返回 NULL，在新绑定中返回空字符串。

| 函数 | 已持久化的 4.2.9 绑定 | 升级后新解析的绑定 |
| --- | --- | --- |
| COMPRESS | 387/0–3，带长度前缀的原始 DEFLATE | 387/4–7，MySQL zlib |
| UNCOMPRESS | 388/0–3，读取两种格式，空输入返回 NULL | 388/4–7，读取两种格式，空输入返回空 BLOB |
| UNCOMPRESSED_LENGTH | 389/0–3，少于四字节返回 NULL，否则读取完整 32 位长度 | 389/4–7，不超过四字节返回 0，否则读取低 30 位长度 |
| COMPRESS_V2 | — | 639/0–3，带长度前缀的原始 DEFLATE |
| UNCOMPRESS_V2 | — | 640/0–3，原始 DEFLATE |
| PERIOD_ADD | 375/0–6，沿用旧周期解析和日期运算 | 375/7–13，MySQL 数值周期运算 |
| PERIOD_DIFF | 376/0–6，沿用旧周期解析 | 376/7–13，MySQL 数值周期运算 |

用空 BLOB 计算 `UNCOMPRESSED_LENGTH` 时，升级前定义的生成列在升级后写入的
新行仍得到 NULL，直接查询同一输入得到 0。旧绑定的 `PERIOD_ADD(1,0)` 仍为
NULL，新绑定返回 200001。CREATE LIKE 继承原表的绑定。

升级后应确认 `mo_catalog.mo_upgrade` 的最终版本为 `4.0.6/10` 且处于 READY，
并逐租户检查 CHECK 约束及其 ENFORCED 状态。4.2.9 的 `4.0.6/5` 和开发版
的 `4.0.6/8` 或 `4.0.6/9` 均可在完整停机后升到 /10。

两种格式均要求实际解压长度与声明一致、完整读到流结束且解压长度不超过 64 MiB。
zlib 格式还校验 Adler-32。两种格式均拒绝多余的尾随字节。MySQL 在 zlib 流
末字节为空格时追加的单个句点属于格式的一部分。

**恢复业务前必须核对持久化结果。** 旧行的 STORED 生成列和索引仍可同时保存旧值，
所以仅比较索引和全表扫描会漏报。只在查询时解压且未保存计算结果的表无需迁移。

## 停机前盘点

按租户执行以下查询，并用 `SHOW CREATE TABLE` 保存完整定义和索引。查询只提供候选，
还要检查间接引用、虚拟列上的索引、CHECK、默认表达式和应用自行物化的结果。
仅使用 `UNCOMPRESS_V2` 的表达式不受此次修复影响。

```sql
SELECT table_schema, table_name, column_name, generation_expression
FROM information_schema.columns
WHERE LOWER(generation_expression) LIKE '%uncompress%';
```

停止业务读写、后台写入及下游同步，记录行数和主键，完整停机并保留可恢复的旧版备份。
用修复版启动，保持维护窗口。先在备份副本上演练，预留改写数据、日志和重建索引的空间。

## 重算后再重建

以下示例针对普通表 `frames(id, payload, n)`，其中 `n` 是
`OCTET_LENGTH(UNCOMPRESS(payload))` 的 STORED 生成列，`ix_n` 是其普通索引。
按实际表达式从基础列重算，使用 NULL 安全比较；由于升级前已持久化的 `UNCOMPRESS`
（388/0–3）对空输入 `''` 仍返回 `NULL`（新绑定 388/4–7 返回 `''`，字节长度 0），
核对和唯一键冲突预检需用 `CASE WHEN OCTET_LENGTH(payload) = 0 THEN NULL ELSE OCTET_LENGTH(UNCOMPRESS(payload)) END`
对齐旧绑定语义，避免将空输入误报为差异或唯一键冲突。对于 UNIQUE，先按完整新键检查冲突，
例如单列唯一键可执行第二条查询。检查新值是否违反 CHECK 或非空约束。

```sql
SELECT id, n,
       CASE WHEN OCTET_LENGTH(payload) = 0 THEN NULL
            ELSE OCTET_LENGTH(UNCOMPRESS(payload)) END AS actual
FROM frames IGNORE INDEX (ix_n)
WHERE NOT (n <=> CASE WHEN OCTET_LENGTH(payload) = 0 THEN NULL
                      ELSE OCTET_LENGTH(UNCOMPRESS(payload)) END);

SELECT CASE WHEN OCTET_LENGTH(payload) = 0 THEN NULL
            ELSE OCTET_LENGTH(UNCOMPRESS(payload)) END AS new_n,
       COUNT(*)
FROM frames IGNORE INDEX (ix_n)
GROUP BY new_n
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

升级阶段先验证旧行 1 的生成值仍为 NULL。新写入的 zlib 行 5 和 6 分别为 40000
和 40，重放原始 DEFLATE 的行 7 为 40000，新写入空载荷 `COMPRESS('')` 的行 8 在旧
持久化绑定（388/0–3）中仍保留 NULL（新绑定 `UNCOMPRESS(payload)` 长度为 0）。
重算和重建后，两种访问路径对 40000 都必须返回行 1、5、7，对 40 都必须返回行 6，
差异查询按旧绑定空输入规则（`OCTET_LENGTH(payload) = 0` 对应 `NULL`）结果必须为 0。
短输入、NULL 和损坏帧的对照值也必须符合预期。
