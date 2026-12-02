# 4.2 使用 COMPRESS_V2 生成列时的回退边界

如果升级后还需要保留回退到 v4.2.9 的能力，请等回退窗口结束，再创建依赖 `COMPRESS_V2()` 的 STORED 生成列。升级前已经使用 `COMPRESS()` 的生成列可以继续使用原函数。

## 降级前检查

在仍支持 V2 的版本上，对每个业务库执行以下查询，查看生成列表达式。用可以看到对应业务表的账号执行。对包含 `COMPRESS_V2()` 的表，用 `SHOW CREATE TABLE` 确认是否为 STORED 生成列。

```sql
SELECT table_name, column_name, generation_expression
FROM information_schema.columns
WHERE table_schema = DATABASE()
  AND generation_expression <> ''
ORDER BY table_name, ordinal_position;
```

例如，下面的表要求写入节点能够执行 V2 表达式。

```sql
CREATE TABLE compressed_key (
  id INT PRIMARY KEY,
  p VARCHAR(64),
  g VARBINARY(160) GENERATED ALWAYS AS (COMPRESS_V2(p)) STORED,
  UNIQUE KEY ux (g)
);
INSERT INTO compressed_key (id, p) VALUES (1, REPEAT('A', 40));
```

## 回退后的表现和恢复

实测中，干净停机后用 v4.2.9 打开同一数据目录，`SELECT id, HEX(g) FROM compressed_key` 仍能读到第 1 行。写入新主键的语句 `INSERT INTO compressed_key (id, p) VALUES (2, REPEAT('B', 40))` 返回错误 20301，消息为 `invalid input: function overload id not found`。v4.2.9 缺少表定义里引用的函数。相同结构使用 `COMPRESS(p)` 的对照表仍能写入。

遇到该错误时，可干净停机，重新启动原来支持 V2 的版本。确认受影响表恢复写入后，再重试先前失败的事务。实测中，V2 表原有行保持可读，新事务也能提交。若业务必须回到 v4.2.9，应在支持 V2 的版本上先规划并验证表结构和数据迁移。`COMPRESS()` 与 `COMPRESS_V2()` 对同一输入可能生成不同字节，迁移时要检查依赖这些字节的查询和唯一索引。
