# 物化视图：当前实现契约（D2）

本文对应本 PR 实现的聚合与 UNION ALL 维护方案。目录定义格式为 1；本文不把尚未实现的算子图格式列为当前契约。

## 设计追踪与批准记录

- 所属 issue：[matrixorigin/matrixone#24553](https://github.com/matrixorigin/matrixone/issues/24553)
- 实现 PR：[matrixorigin/matrixone#27615](https://github.com/matrixorigin/matrixone/pull/27615)
- 已批准 revision：efa026ea9f500572a60e6904ba18ea8075500013。
- 独立批准人：misuxi，已在 [PR #27615](https://github.com/matrixorigin/matrixone/pull/27615) 手动批准该设计 revision。升级章节现遵循仓库的停机升级契约，其他已批准的设计决策未变。
- 批准决定：已批准。

所有刷新模式在绑定前拒绝子查询、CTE、会话变量/参数和非确定性或时间相关函数，
因为当前直接来源调度与快照契约尚未表示这些额外输入。

## SQL 与刷新策略

`CREATE MATERIALIZED VIEW ... REFRESH FAST|FORCE|COMPLETE ON CHANGE AS SELECT ...`
创建由 ISCP 维护的物理结果。INCREMENTAL 等价于 FAST，FULL 等价于 COMPLETE，
默认 FORCE ON CHANGE。COMPLETE ON DEMAND 使用 `REFRESH MATERIALIZED VIEW` 在
调用者事务中刷新；FAST、FORCE ON DEMAND 不支持。

FAST 接受规划器能够完整维护的确定性单源分组聚合，以及状态布局兼容的 UNION ALL
分支，包括 COUNT、SUM、AVG、MIN/MAX、DISTINCT 聚合及 HAVING。NULL 分组和聚合
输入遵循 SQL 语义。FAST 对不支持的表达式、集合操作和不兼容的分支状态明确报错。
FORCE 对超出增量子集的定义选择 COMPLETE；COMPLETE 支持最多 16 个直接基表来源，
包括连接。临时表、外部表和视图不能作为来源。

`SHOW CREATE TABLE` 和 `SHOW CREATE VIEW` 都返回可重新执行的物化视图定义。
源表带有创建时确定的数据库名，结果中不包含内部刷新列和目录属性。

创建时检查绑定后的列类型，覆盖通配符展开和隐式连接表达式。读取 TIMESTAMP 列的
查询需要先在源表中转为统一的 DATETIME。浮点列作为 DISTINCT 聚合参数时不能使用
FAST。SELECT DISTINCT 中的裸整数在生成的 GROUP BY 中会被解释为列序号，
因此 FAST 在创建时拒绝这种写法，FORCE 使用 COMPLETE。

FAST 要求所有被增量表达式引用的字符串源列都采用原始字节相等语义，包括 DISTINCT
输入、过滤条件和计算分组中的比较；只检查可见分组列不足以保证状态键正确。历史字节序
和不透明二进制变长类型可以使用；CHAR 与 `utf8mb4_bin` 具有 PAD SPACE 语义，
不能按原始字节处理。
其他 collation 在 FORCE 下改用 COMPLETE，在 FAST 下于创建时拒绝。

同一基表在 UNION ALL 中出现多次时，每个分支保留独立身份。调度来源去重，但一条
来源变更必须应用于所有对应分支。增量准入前统一检查输出别名和隐藏状态布局。

## 唯一权威定义与对象身份

`pkg/catalog/mvdefinition` 统一编解码和身份检查。目标表的目录属性
`mv_definition` 保存格式、租户、目标库表 ID 和名称、generation、规范 CREATE
及刷新 SQL、刷新策略、可见列、去重后的来源库表 ID/名称/显式 schema version，以及
可选增量描述与辅助表身份。

generation 1 不可修改；DROP/CREATE 产生新的目标 ID。不按名称猜测迁移或重新绑定。
单源增量描述使用版本 2，UNION ALL 使用版本 3。未知、缺字段或超限定义在执行前拒绝。
ISCP 任务只保存目标 ID、generation、SHA256 摘要及派生调度来源，不再复制 SQL 和状态
布局。消费者在刷新事务中读取目录定义并验证目标、租户、来源和辅助表所有者。

查询规划及每次缓存计划执行都验证来源 ID 和 schema version。来源 DROP/重建、
TRUNCATE、改名或改变 schema version 的 ALTER 会使旧 generation 失效；查询与刷新
报错要求重建，DROP MV 仍可清理该对象。

来源存在 MV 依赖时，无 WHERE 的 DELETE 保留逐行删除语义，包括 ON DEMAND 视图。
取得来源目录锁后，编译阶段按物化视图属性筛选当前租户的目录行，只打开候选关系，
再根据定义中的来源 ID 决定能否使用 TRUNCATE 优化。目录扫描成本仍与视图数量相关。

禁止公共 DML 和 ALTER/改名/TRUNCATE 修改目标或辅助状态。普通 COMMENT 不代表
内部对象身份。公共 CREATE TABLE 拒绝 `mv_*` 属性及 `__mo_mv_state_` 名称。
内部刷新通过私有 context capability 精确授权租户、目标 ID、generation 和辅助表 ID；
通用 internal-executor 标志没有写权限。

## 创建、事务与清理

CREATE 在同一事务中解析并锁住来源，创建目标及可选辅助表，保存实际 ID，最后发布
ON CHANGE 任务。辅助表记录租户、所属目标 ID/generation 和自身 ID。消费者不再用
`CREATE TABLE IF NOT EXISTS` 按名称重建状态。
最终定义替换所有属性块中的临时定义，只保留一个权威副本。CREATE 等锁期间若来源
发生变化，整个创建回滚，调用方可基于当前定义重试。

初始快照的目标和辅助数据原子替换。初始 watermark 可随后确认；这段间隙崩溃会重新
执行替换。增量刷新把结果、状态和 watermark CAS 放在同一事务。每条增量 DML 推进
statement boundary，使后续语句能看到此前 workspace 写入。

每个 ISCP 同步周期发现任务并调度一次变更检查。插入批次与删除前的旧行按源类型
分别聚合，再对精确数值做加减，避免对无符号输入取负。AVG 维护总和及非空计数，
DISTINCT 仅在值的引用计数跨越零时更新可见结果。VALUES 保留批次中的 NULL。

浮点 SUM 和 AVG 受求和顺序影响，即使只插入也可能丢失小值。这类视图和含 HAVING 的
视图记录变化的分组键，在本轮截止快照上重算对应分组，无需额外维护总和及 DISTINCT
引用计数。MIN/MAX 在插入时合并新值，删除时重算受影响分组。UNION ALL 的各分支
共享一次重算查询。查询实际扫描的源表行数可能超过受影响分组的行数。

刷新按稳定顺序持有与 DDL 相同目录键上的共享锁，CAS 阻止过期 worker 发布。只有
增量事务成功回滚后的可恢复错误才允许 FORCE 全量替换。取消、超时、身份/格式错误、
资源超限、CAS 失效、回滚失败和提交结果不确定均禁止 fallback。

每条删除记录都按其提交前的快照回查，以处理同一区间内的插入和多次更新。每轮刷新
事务中，同一源表的 UNION ALL 分支共享一个读取器。首次回查固定分区快照，首次
需要从磁盘回读且存在持久化删除对象时，按块范围为这些对象建立一次索引。索引中的
序号只在该分区快照内有效。回读每个目标块时，按本次删除前的时间点判断候选对象的
可见性，保留已退役对象和缺少有效 zone map 的候选。历史数据缺失时刷新失败。

DROP 按目标 ID 注销所有活跃任务 generation，在同一事务删除目标表、辅助表、二级索引
子表和索引元数据。来源改名不能改写任务目标名称。内存任务 GC 使用相同时间单位比较。损坏任务逐个隔离，不阻断其他
任务的日志回放。

## 资源与取消边界

最多 16 个来源/分支；目录解码最多 1 MiB。增量数据在复制之前分块，每块最多
32,768 行和 8 MiB 计量暂存内存。多个删除快照组共享一次回查预算；单行超限在复制
前拒绝。块范围索引另占内存，与源表的持久化删除对象数成正比，刷新事务结束后释放。
生成 SQL 不超过 8 MiB。处理完一块后再推进借用批次，扫描检查取消，迭代器、
批次、SQL 结果和事务沿各自所有权路径清理。

异步刷新继承有限的迭代 deadline；手动刷新最长一小时。worker 和共享流沿用 ISCP 的
有界准入、引用释放、取消与 drain。持久 DISTINCT 多重度及受影响分组状态使用数据库
存储配额，删除零计数和已处理标记；不在每个增量上增加全表 COUNT 扫描或任意行数限制。

## 升级与回退

受支持的升级流程先停止所有服务，再替换二进制；运行中的集群使用同一版本，MV 创建
不依赖 RPC 协议门槛。持久化任务使用 MV 消费者类型及目录定义引用；读取时校验
定义格式、来源及目标身份和任务引用。受支持旧版本的备份不含 MV 定义，继续使用已有
恢复流程。旧二进制不能在新版本写入的数据上
运行。本未发布 PR 早期的无 envelope 目录定义需要重建。

## 验证与性能准入

定向测试覆盖格式/租户/generation、精确权限、回放隔离、历史数据所有权、删除快照、
分块容量/取消、事务路由和清理时间。BVT 通过独立来源聚合比对快照、追加、删除、更新、
刷盘、UNION ALL 和完整替换。身份回归覆盖普通 COMMENT、保留属性、prepared 查询、
来源 DDL、手动事务回滚和改名后的 DROP 清理。重启验证持久化目标和任务引用；共享
生命周期修改需要对应的 race 验证。

参考环境须先证明无 MV 对照能持续写入 6,000 行/秒；一个代数聚合 MV 在该负载下
p99 新鲜度不超过 5 秒，最大不超过 10 秒，来源吞吐下降不超过 20%，突发排空时间不
超过突发持续时间的两倍。活跃分组/值不增长时，逻辑辅助状态不得持续增长。PR 必须记录
实际测量、环境和配置，不能用单元测试通过替代这些准入条件。

本地 Ryzen 9 7900X、GOMAXPROCS=4 环境下，三轮各 60,000 行的配对测试中，无 MV
吞吐中位数为 55,339 行/秒，一个 COUNT/SUM MV 为 58,100 行/秒，本轮未测得吞吐下降。
每秒输入 6,500 行时，170 个提交观测的 p99 延迟为 1.166 秒，最大 1.267 秒；
2 秒突发在 0.205 秒内排空。包含 NULL 和普通分组的六轮插入/删除均将逻辑辅助行数
归零。这些数据仅描述该测试环境，不构成通用容量保证。
