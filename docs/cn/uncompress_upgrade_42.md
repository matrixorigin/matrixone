# 4.2 停机升级时重算 COMPRESS 和 UNCOMPRESS 派生数据

**从 v4.2.9 升级到修复版时，受影响的表必须在恢复流量前完成重算、约束检查、索引重建和重启验收。** 这次迁移有两个独立原因。

- 已有表达式和新 SQL 的 `COMPRESS` 都从原始 DEFLATE 改为 MySQL 格式（四字节小端长度和 zlib 流）。三个函数的编号和重载序号 0–3 不变。
- `UNCOMPRESS` 的解码范围和结果类型改变。即使生成表达式不比较压缩字节，也需要检查其绑定和派生值。

修复版 4.2 复用仓库内固定的 DEFLATE 编码器，按 RFC 1950 写入 zlib 头和 Adler-32 校验和。
同一修复版使用 Go 1.26.4 或 Go 1.27.1 重编时，`COMPRESS('Hello')` 均为
`05000000789CF248CDC9C907040000FFFF058C01F5`（21 字节）。仅更换这两个工具链无需重算，
应直接执行下文的 stable 验收。这个样例不能证明任意两个构建的编码算法相同。

**切换至其他编码器时仍须重新评估。** 例如使用 Go 1.27.1 标准库 zlib 的 main 构建对同一输入可能产生
22 字节。跨分支、恢复备份或更换编码器时，如不能确认编码和绑定一致，仍须在恢复流量前执行全流程。
不能直接降级数据目录。

**已使用 #35143 合并版（`c9b654bf29`）写入的集群也要检查。** 这个中间版本仍使用标准库 zlib。
若曾用 Go 1.27.1 构建写入，切换到固定编码版时会从 22 字节变回 21 字节，
恢复流量前须按下文重算受影响的生成列、检查约束并重建索引。
若写入来源混杂或不明，不能只凭当前二进制的单条样例跳过维护。
仅当确认所有历史写入均使用相同编码和绑定（例如仅使用该合并版的 Go 1.26.4 构建且已完成旧版迁移）时，才可直接验收。

例如 `UNIQUE (OCTET_LENGTH(COMPRESS(s)))` 通过生成列实现时，旧行仍占用键 21，
按新键 22 查询会漏行，插入相同输入也可能成功。两份数据都能解压，解压测试无法发现该问题。
同一集群使用同一构建。普通压缩载荷无需重新编码，仅读取且未保存派生结果、没有相关约束
的表无需迁移。只使用 4.2 的 `COMPRESS_V2` 和 `UNCOMPRESS_V2` 的表达式不受此次修复影响。

修复版 `UNCOMPRESS` 返回 BLOB，先读 zlib，失败时再读旧版原始 DEFLATE。旧版无法读取
新写入的 zlib 数据。两个函数对空字符串都返回空字符串。`UNCOMPRESSED_LENGTH` 对不超过
四字节的非 NULL 输入返回 0，否则读取长度前缀的低 30 位。旧版可能把解压 40000 个 A
等合法输入算成 NULL。修复版读取完整的流，忽略流结束后的附加字节。zlib 的长度前缀是
输出容量，原始 DEFLATE 的长度必须与实际输出一致。原文超过 64 MiB 时，`COMPRESS` 返回 NULL。解压时截断、声明容量超过 64 MiB 或输出超过
声明容量时返回 NULL。

## 停机前盘点

按租户保存源端和目标端的版本、构建和 Go 工具链，记录行数、主键和完整的
`SHOW CREATE TABLE`。下面的查询只列出候选列。逐表检查直接或间接依赖的 STORED
和 VIRTUAL 生成列（4.2 也物化 VIRTUAL）、CHECK、非空约束、UNIQUE 和普通二级索引，
包括复合键。还要检查默认表达式和应用物化结果。

```sql
SELECT table_schema, table_name, column_name, generation_expression
FROM information_schema.columns
WHERE LOWER(generation_expression) LIKE '%compress%';
```

停止业务读写、后台写入及下游同步，完整停机并保留可恢复的旧版备份及匹配的二进制。
先在备份副本上演练，预留改写数据、日志和重建索引的空间。用目标构建启动，保持停流。

## 在目标端从基础列重算并检查冲突

以 `encoded_stored(id,s,n,h)` 为例，`n` 为编码长度，`h` 为编码的十六进制表示，
分别有唯一索引 `uk_n` 和普通索引 `ix_h`。对 VIRTUAL 表执行同样检查。将示例中的
表达式、转换、排序规则和约束换成真实定义。绕过旧索引，展开间接引用，从原始输入计算，
不要用可能同样过期的生成值或索引作为基准。

```sql
SELECT id, n, OCTET_LENGTH(COMPRESS(s)) AS new_n, h, HEX(COMPRESS(s)) AS new_h
FROM encoded_stored IGNORE INDEX (uk_n, ix_h)
WHERE NOT (n <=> OCTET_LENGTH(COMPRESS(s))) OR NOT (h <=> HEX(COMPRESS(s)));

SELECT OCTET_LENGTH(COMPRESS(s)) AS new_n, COUNT(*)
FROM encoded_stored IGNORE INDEX (uk_n, ix_h)
GROUP BY OCTET_LENGTH(COMPRESS(s))
HAVING new_n IS NOT NULL AND COUNT(*) > 1;

-- 若有 CHECK (n <= 21)，检查新表达式为 FALSE 的行。另行核对 NOT NULL。
SELECT id FROM encoded_stored IGNORE INDEX (uk_n, ix_h)
WHERE NOT (OCTET_LENGTH(COMPRESS(s)) <= 21);

-- frames.n 为 OCTET_LENGTH(UNCOMPRESS(payload))，ix_n 为普通索引。
SELECT id, n, OCTET_LENGTH(UNCOMPRESS(payload)) AS actual
FROM frames IGNORE INDEX (ix_n)
WHERE NOT (n <=> OCTET_LENGTH(UNCOMPRESS(payload)));

SELECT OCTET_LENGTH(UNCOMPRESS(payload)) AS new_n, COUNT(*)
FROM frames IGNORE INDEX (ix_n)
GROUP BY OCTET_LENGTH(UNCOMPRESS(payload))
HAVING new_n IS NOT NULL AND COUNT(*) > 1;
```

对每个 UNIQUE 按完整新键分组，按其 NULL 语义排除不参与冲突的行。
对所有 CHECK（包括直接调用函数的约束）按目标语义复核全部旧行，不能只依赖后续写入检查。
例如两个旧 NULL 都变为 40000 时可能冲突。出现重复、CHECK 失败或非法 NULL 时保持停流，
由表负责人确认修正基础数据或变更约束的方案后重新检查。禁止用 INSERT IGNORE、跳行、
删除约束或随意删数据来通过验收。默认值和应用物化结果需结合原始输入和业务记录核对。

## 重算后再重建

确认没有触发器、自动更新时间等副作用且新旧唯一键不会在更新中临时冲突时，可通过写入
基础列重算生成列。大表按主键范围分批提交并记录进度。仅重建索引会再次写入旧的生成值。

```sql
UPDATE encoded_stored SET s = s;
ALTER TABLE encoded_stored DROP INDEX uk_n;
ALTER TABLE encoded_stored DROP INDEX ix_h;
CREATE UNIQUE INDEX uk_n ON encoded_stored(n);
CREATE INDEX ix_h ON encoded_stored(h);

UPDATE frames SET payload = payload;
ALTER TABLE frames DROP INDEX ix_n;
CREATE INDEX ix_n ON frames(n);
```

对所有受影响的 STORED 和 VIRTUAL 列重算后，按原定义重建每个依赖索引，保留复合键顺序
和唯一性。若不能安全原地更新（包括键值互换），在隔离副本按目标 DDL 建新表，
保留 CHECK 和唯一约束，从原始输入只复制可写列，核对依赖和约束后再切换。

### 类型敏感派生表达式（如 `CHAR_LENGTH(UNCOMPRESS(payload))`）

`UNCOMPRESS` 在 v4.2.9 返回 `VARCHAR`，升级到修复版后改为返回 `BLOB`。仅执行
`UPDATE` 与重建索引时，`INSERT` 和 `UPDATE` 都会复用表定义中已持久化的外层函数 ID，
**不会**重绑外层表达式：

- 以 `n BIGINT GENERATED ALWAYS AS (CHAR_LENGTH(UNCOMPRESS(payload))) STORED` 为例，
  v4.2.9 持久化的是 `CHAR_LENGTH(VARCHAR)`（按字符计数），多字节输入 `'é'`（UTF-8 为 2 字节）
  得到 `1`；修复版新建的同定义表会绑定 `CHAR_LENGTH(BLOB)`（按字节计数），`'é'` 得到 `2`。
- **保持旧版语义（默认原地 `UPDATE` + 重建索引）**：旧行与升级后新写入的行都会继续执行已持久化
  的 `VARCHAR` 重载（`'é'` 仍为 `1`），与仅包含 ASCII 数据的检查一致，但与修复版新建表的行为（`2`）
  不同。如业务明确需要保持原有字符计数语义，须记录该差异并保留原列定义。
- **切换为目标 `BLOB` 语义（与修复版新建表一致）**：须先显式重绑/重建列定义再重建依赖索引，例如
  执行 `ALTER TABLE t MODIFY COLUMN n BIGINT GENERATED ALWAYS AS (CHAR_LENGTH(UNCOMPRESS(payload))) STORED`
  （或按目标 DDL 新建表并从基础列导回数据），随后按目标语义重新核对 CHECK 与 UNIQUE 冲突并重建
  索引，确认历史行与升级后新写入行均产出目标值（`'é'` 为 `2`）。

```sql
-- 如需将旧表生成列切换为修复版 BLOB 重载语义（先确保新语义下无 CHECK/UNIQUE 冲突）：
ALTER TABLE mb_rebound MODIFY COLUMN n BIGINT GENERATED ALWAYS AS (CHAR_LENGTH(UNCOMPRESS(payload))) STORED;
ALTER TABLE mb_rebound DROP INDEX ix_n;
CREATE INDEX ix_n ON mb_rebound(n);
```

## 验收、中断和恢复

重新执行差异、冲突和约束查询，结果必须为空。核对基础数据、主键、行数、约束和索引定义。
在隔离副本中对已知存在的样本（如 id=1、s='Hello'）执行下列查询，用 EXPLAIN 确认
实际索引和全表扫描路径。两条路径必须返回相同的预期主键。用未占用的主键插入重复输入，
必须因该 UNIQUE 键报 1062，且行数不变。对普通索引也检查新旧行。完整重启目标端后再验收，
全部通过才可恢复流量。

```sql
SELECT id FROM encoded_stored FORCE INDEX (uk_n) WHERE n=OCTET_LENGTH(COMPRESS('Hello'));
SELECT id FROM encoded_stored IGNORE INDEX (uk_n) WHERE n=OCTET_LENGTH(COMPRESS('Hello'));
SELECT id FROM encoded_stored FORCE INDEX (ix_h) WHERE h=HEX(COMPRESS('Hello'));
SELECT id FROM encoded_stored IGNORE INDEX (ix_h) WHERE h=HEX(COMPRESS('Hello'));
INSERT INTO encoded_stored (id,s) VALUES (2,'Hello');
```

- 中断后保持停流，确认目标构建、已提交批次和剩余差异。DDL 分步生效，先用
  SHOW CREATE TABLE 核对现存索引和约束，从基础列重新检查冲突、完成重算，
  按保存的定义补建或重建索引，再从头验收。
- 无法完成时停止目标端，用停机前的完整备份和原二进制恢复。恢复会丢失备份之后的写入，
  不要用旧二进制直接打开已升级的数据目录。恢复备份、旧快照或 PITR 后，在开放读写前
  重新核对来源和目标构建，编码或绑定变化、来源不明时重做全流程。

## 跨版本回归

在独占测试集群运行 [uncompress.sh](../../test/upgrade/uncompress.sh)，沿用同一数据目录。
脚本创建专用库 `uncompress_upgrade`，已有同名库时建库失败。每次切换构建都要完整停机。
使用有权读取 `mo_catalog.mo_version` 的系统账号，将连接参数传给 mysql 客户端。
SQL 可连接时，集群目录可能仍在升级。除 `seed` 外，每个阶段在首次写入前最多等待 120 秒，
确认 4.2.10 的目录升级已完成（version=4.0.6，version_offset=6，state=2）。等待超时后先排查目录升级，再重试。

```bash
# v4.2.9
test/upgrade/uncompress.sh seed -h127.0.0.1 -P6001 -uroot -p
# 停机，换 Go 1.26.4 修复版启动
test/upgrade/uncompress.sh upgrade -h127.0.0.1 -P6001 -uroot -p
# 同一构建重启
test/upgrade/uncompress.sh verify -h127.0.0.1 -P6001 -uroot -p
# 停机，换同一修复版的 Go 1.27.1 构建启动，不执行重算
test/upgrade/uncompress.sh stable -h127.0.0.1 -P6001 -uroot -p
# 同一构建重启
test/upgrade/uncompress.sh verify -h127.0.0.1 -P6001 -uroot -p
```

升级阶段先验证旧行 1 仍为 NULL、同输入的新行 5 为 40000，再执行维护。完成后两种访问
路径都必须返回 1 和 5，短输入、NULL 和损坏帧对照值也必须符合预期。同时通过多字节字符 `'é'`
的 `CHAR_LENGTH(UNCOMPRESS(payload))` 对照组，分别验证：原地 `UPDATE` 保留旧表 `VARCHAR` 绑定
（历史行与升级后新写入行均为 `1`）、显式 `ALTER TABLE ... MODIFY COLUMN` 重绑为目标 `BLOB` 语义
（历史行与升级后新写入行均为 `2`），以及修复版新建表（`2`），并在重启后复验。

`stable` 在任何写入前比对固定编码和历史生成值，随后复用索引和冲突检查。
`reencode` 仅用于测试切换到已知输出不同的编码器，例如另一个分支的标准库 zlib 构建，
要求样例的编码长度或字节确实改变。该阶段只测试编码切换，不能替代目标版本的完整升级流程。
测试后销毁隔离实例。
