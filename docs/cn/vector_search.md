# 向量检索模式与 IVF 参数

本文说明当前主干的检索行为。排查已发布版本时，请同时记录镜像标签、
镜像摘要和 `SELECT VERSION()`；仅凭 `latest` 标签无法判断包含哪些修复。

## IVFFLAT：返回行数与召回率

```sql
SELECT id FROM t WHERE category = 1
ORDER BY l2_distance(v, '[0,0]') LIMIT 5
BY RANK WITH OPTION 'mode=auto';
```

这里的向量维度应与 `v` 一致。IVFFLAT 的模式含义如下：

| 模式 | 行为 | 使用边界 |
| --- | --- | --- |
| `post` | 在有限的索引候选中搜索，再应用剩余过滤条件 | 即使表中有足够的匹配行，也可能返回不足 `LIMIT` 的结果；INCLUDE 条件下的空页回退见下文 |
| `pre` | 将可提前执行的过滤条件用于索引搜索或主键成员过滤 | 通常改善过滤检索，但有限探测仍可能遗漏近邻 |
| `include` | 将索引覆盖的过滤条件下推到索引读取；无剩余过滤条件时可逐轮扩大探测范围 | 有未覆盖的过滤条件时转为 PRE 成员过滤；仍不保证精确召回 |
| `auto` | 根据统计信息选择精确扫描，或在结果不足时依次尝试 POST、PRE、FORCE | 补足结果行数；满页的近似结果不保证精确召回 |
| `force` | 对符合条件且向量非 NULL 的原表数据计算距离并排序 | 用于需要精确结果的查询，也可作为召回率比较基准 |

`include` 的过滤覆盖列包括索引的 INCLUDE 列和单列主键，复合主键不自动覆盖。
只有查询所需列均被覆盖、没有剩余过滤条件且规划边界可确定等条件满足时，才可能
只读索引而不回原表。读取实现背景见 [INCLUDE Top-K RFC](../rfcs/20260904_ivfflat_filtered_include_topk.md)，
多轮探测与未覆盖条件示例见 [`vector_ivfflat_include_rounds.sql`](../../test/distributed/cases/vector/vector_ivfflat_include_rounds.sql)。

显式 `mode=post` 只做一次索引搜索，不扩大搜索，也不回退到精确扫描：结果为空或不足 `LIMIT`
的页按原样返回。需要补足 `LIMIT` 时使用 `mode=auto`，需要精确结果时使用 `mode=force`。

IVFFLAT 的 `mode=auto` 只执行一种搜索：无过滤条件时 `post`；过滤条件只涉及 INCLUDE 列和主键时
用 `iterative`，运行时先选出通过过滤的索引条目；精确搜索读取的数据块不多于第一轮所选列表的数据块（或不多于 `vector_auto_exact_blocks`，默认 0）时，
一次扫描全部列表做精确搜索，否则按索引轮次搜索，每轮列表扩展到通过过滤的条目达到
`ivf_candidate_factor`（默认 4）倍本轮行数上限；其他过滤条件用 `iterative`，表行数或估算通过过滤的行数少于 `LIMIT × 2`
时精确扫描（`force`）；此时成员集合的主键数超过表行数的
`vector_membership_ratio` 比例（默认 0.01，即 1%）时不预先选出条目，而在扫描列表时检查成员集合。有过滤条件时 `auto` 不使用 `post`。
过滤条件只涉及 INCLUDE 列和主键时，`pre` 和 `iterative` 也先一次性选出通过过滤的索引条目再搜索；
`pre` 只搜索 `nprobe` 个列表一次，`iterative` 每轮扩展列表直到其中通过过滤的条目达到本轮行数上限。
`enable_vector_auto_mode_by_default` 默认开启，未指定 `BY RANK` 的 IVFFLAT 查询即按 `auto` 执行。

AUTO 的回退在对应的 Top-K 子查询内进行，也处理非空但不足 `LIMIT` 的页。
不适合安全重放的查询形状会直接使用精确路径。主键为整数类型时，没有 `OFFSET` 时若只有
`m` 行符合条件，最终返回 `min(LIMIT, m)` 行；不足一页本身并不表示错误。
使用 `OFFSET` 时，还需扣除被跳过的行。
主键不是整数类型时不保证补满一页：成员集合是布隆过滤器，搜索多取 2 + ⌈`LIMIT`/250⌉ 个候选以容纳其误判；
误判的主键由连接剔除，若更多误判排在符合条件的行之前，结果会少于 `min(LIMIT, m)` 行
（`LIMIT` 为 10、100、1000 时分别约为每次查询 4e-10、4e-6、8e-5 的概率）。需要完整的页时使用 `mode=force`。
内存不足而无法建立布隆过滤器时，查询报错，不返回不完整的结果。

AUTO 可以接受已满页的近似候选，因此“返回 5 行”和“找到了真正最近的 5 行”
是不同的保证。需要精确召回时使用 `mode=force`。回退到精确扫描可能增加耗时；
AUTO 不是固定成本的检索策略，也不会把执行错误当作结果不足而继续回退。

向量为 NULL 的行不是近邻候选：
- 带 `BY RANK` 的查询，无论模式、排序方向、是否有索引，也无论是否含连接、
  `UNION`、`GROUP BY` 或窗口函数，都不返回第一个排序键所用距离函数的向量参数为 NULL 的行；
  窗口函数只在向量非 NULL 的行上计算。
- 不带 `BY RANK` 时，若第一个排序键是升序的距离函数、查询带 `LIMIT`，且该列上有
  度量与距离函数匹配的向量索引，同样不返回 NULL 向量行，无论最终执行的是索引还是
  精确扫描。
- 不带 `BY RANK` 且没有可用的向量索引（如 `DESC`、度量不匹配、列上无索引、无 `LIMIT`）
  时，按普通 SQL 排序处理，NULL 向量行照常参与排序。

AUTO 返回 `min(LIMIT, m)` 行时，`m` 只计算向量非 NULL 的符合条件行；`OFFSET` 跳过的
也只是这些行，因此各模式下分页结果一致，相邻两页拼接等于一个更大的页。

以上 AUTO 说明针对 IVFFLAT，不能据此推断其他索引算法支持相同模式。
省略 `mode` 时还会受到 `enable_vector_auto_mode_by_default` 和
`enable_vector_prefilter_by_default` 的影响；比较模式时应显式指定。

## `probe_limit` 与查询级 `nprobe`

IVF 的 `lists` 是建索引时的聚类数，探测数决定一次搜索访问多少个聚类。
更多探测通常增加搜索工作量并改善召回；固定探测数下增大 `lists` 会降低
访问的聚类比例。没有适用于所有数据分布和维度的精确召回参数组合。

`probe_limit` 是动态系统变量，默认值为 5，合法范围为 1–80000。
普通 `SET` 或 `SET SESSION` 修改当前连接的值。请在**同一个连接**中执行并读回：

```sql
SELECT @@session.probe_limit;
SET SESSION probe_limit = 4;
SELECT @@session.probe_limit;  -- 4
```

连接池中的另一条连接不会继承这次会话修改。`SET GLOBAL` 设置全局默认值，
已有会话仍保留自己的值；不要把全局修改当作当前会话的调参方式。

查询级 `nprobe` 优先于会话值，范围同样为 1–80000，且不会修改会话状态：

```sql
SELECT id FROM t ORDER BY l2_distance(v, '[0,0]') LIMIT 5
BY RANK WITH OPTION 'mode=post', 'nprobe=10';
SELECT @@session.probe_limit;  -- 仍为 4
```

`nprobe` 也可单独使用，不要求同时指定 `mode`。AUTO 可以在这个基础探测数上
自适应扩大搜索范围，因此它不是 AUTO 的硬上限；实际访问的聚类数不超过 `lists`。
FORCE 不使用索引探测数。
可通过 `EXPLAIN VERBOSE` 的 `NProbe` 字段检查索引计划使用的探测参数。
比较召回率时，应使用相同过滤条件下的 FORCE 结果作为独立基准。

## 异步维护的向量索引：近似检索与可见性

HNSW、IVFPQ、CAGRA 始终由 ISCP 在后台异步维护；IVFFLAT 在建索引时指定 `ASYNC`
才是异步维护。未指定 `ASYNC` 的 IVFFLAT 由写入事务同步维护，写入（包括当前事务
未提交的写入）立即反映在索引搜索中，不适用本节。

未指定 `mode=force` 时，这些索引的查询计划是 `Vector Index Scan`：在索引中搜索
固定数量的候选（由 `LIMIT`、`OFFSET` 和过滤模式决定），再按主键与原表关联。距离与
排序由索引根据其中保存的向量计算。查询不会因索引滞后而改用全表扫描。

这些都是近似最近邻（ANN）索引。即使索引包含原表的全部当前数据，返回的 Top-K 也
可能遗漏真正的最近邻；召回率取决于构建与搜索参数。

异步索引只依赖 ISCP 追上原表。原表的写入在 ISCP 应用到索引、且 CN 的索引缓存
加载新版本之前，不会反映在索引搜索中。在此之前：

- 尚未写入索引的行（新插入的行）不会被返回；
- 已从原表删除、但仍在索引中的行，会在与原表关联时被去掉，因此结果可能少于
  `LIMIT` 行；
- 向量已更新、但索引中仍是旧向量的行，按索引中的旧向量计算距离并排序返回，返回的
  距离可能与该行当前向量的距离不同。

以上对当前事务自己的未提交写入，以及其他事务已提交、尚未应用到索引的写入同样成立；
当前事务的写入在提交之前不会进入异步索引。这是异步索引的预期行为，查询端不做补偿。

需要按原表当前数据计算的精确结果时使用：

```sql
SELECT id FROM t ORDER BY l2_distance(v, '[0,0]') LIMIT 5
BY RANK WITH OPTION 'mode=force';
```

`mode=force` 不使用索引，对原表每一个向量非 NULL 的行按当前向量计算距离并排序，耗时与表的行数和
维度成正比，大表上代价很高。

## IVFPQ 的构建能力要求

普通 CPU 构建提供 IVFFLAT 和 HNSW。IVFPQ 与 CAGRA 需要启用 GPU 支持的
MatrixOne 构建及相应 CUDA/cuVS 运行环境。IVFPQ 已有实现，并非只有语法支持。

```sql
SET experimental_ivfpq_index = 1;
CREATE INDEX ip USING ivfpq ON t(v) OP_TYPE 'vector_l2_ops' lists=10;
```

实验开关控制功能启用，不能为 CPU 二进制添加 GPU 能力。CPU 构建接受这段语法，
但在规划 DDL 时返回 `unsupported index type: ivfpq`；错误发生在创建索引隐藏表之前。
语法能被解析不代表当前二进制支持执行该索引。遇到此错误时应先确认构建是否启用
GPU 支持，而不是反复设置实验开关。

GPU 环境的功能验证可参考
[`vector_ivfpq.sql`](../../test/distributed/gpu_cases/vector/vector_ivfpq.sql)。
CPU 环境的 IVF 探测参数示例见
[`vector_rank_options.sql`](../../test/distributed/cases/vector/vector_rank_options.sql)。
