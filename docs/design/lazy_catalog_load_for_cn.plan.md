---
name: Lazy Catalog Load for CN
overview: "Keep shared catalog PartitionState semantics unchanged, add account-scoped cache readiness, and make runtime activation follow the same PS-first then exact-replay model as startup."
isProject: false
---

# Lazy Catalog Load for CN（主设计文档）

> 设计约束、协议语义、实现要点。执行时序见 `lazy_catalog_load_for_cn.flow.md`。

Owning issue: [#23777](https://github.com/matrixorigin/matrixone/issues/23777).

## 1. 目标与边界

**按需模式**：startup 后 `CatalogCache` 只加载 sys account；运行中新增 account 走 activation；reconnect 按批量恢复处理。

CN 的 `[cn.Engine].catalog-subscription-mode` 默认为 `"full"`，显式设置 `"lazy"` 才启用按需订阅。非法值拒绝启动。模式只作用于目录三表，重启后才可更改。
全局 `mo_table_stats`、`StorageUsage`、分支历史清理（`DataBranchLineageGC`）和索引维护（`IndexUpdateTaskExecutor`）只调度到通过心跳报告 full 模式的 CN。没有符合条件的 CN 时任务等待，不回退到 lazy。
full CN 向同一 TN 发普通订阅，启动和重连均不按账户过滤回放；回放及积压增量应用完毕后才对外就绪。
后续新建和删除的账户自动纳入全量增量，不需要逐个激活。代价是该 CN 的全量目录内存和恢复时间。
模式不自动设置 CN 调度标签，也不转发普通 SQL。任务标签是附加条件，可在多台 full CN 中指定专用节点。

**非目标**：不按账户拆分 checkpoint 或 `PartitionState`；不改普通表的订阅/推送/反订阅；不提供每租户硬内存配额。[空闲 TTL](lazy_catalog_cache_idle_eviction.md) 只卸载本机 `CatalogCache`，不取消当前流的订阅。

> **共享 `PartitionState` 保留全局基线；account 是否可见，由 per-account replay 和 per-account `readyTS` 决定。**

---

## 2. 核心不变量

1. **保留共享 checkpoint 基线**：三表的 `CkpLocation` 和 object metadata 仍是全局的；只对 row-level delta 和 cache replay 做 account 过滤。activation 也保留 object metadata，以清理 flush 与 activation 重叠时重复到达的内存行。
2. **account 在 full replay 后才能 serve**：activation response 只补 `PartitionState`，`readyTS` 在 replay 后发布。
3. **`targetTS` 在 TN sender 路径上确定**：保证和 steady-state push 无 gap。
4. **response 入 FIFO 后才标记 active**：不能让 post-activation update 先于 response 到达 CN。
5. **object/metadata 全局推进，只有 row-level delta 按 account 过滤**：insert/update 按 `account_id`，delete 按 `cpkey`。
6. **reconnect 视为批量恢复**：`wantedAccounts ∪ {0}` 一次性 subscribe + 统一 replay。
7. **只落在三张 catalog 系统表**：`mo_database`/`mo_tables`/`mo_columns`，不污染普通表。
8. **失败不发布 ready**：tail apply、barrier、replay、drain 任一失败都不能成功完成 activation。重连前的 seq 不能将新连接的 account 标记 ready。
9. **共享 sender 不等慢客户端**：activation response 采用与 subscription/update 相同的非等待队列准入；队列满时释放 response 并触发该 session 重连。
10. **冷激活失败按账户处理**：TN 收集失败只返回带账户 ID、seq 和 failure 的响应，不带水位和数据。CN 不发布 ready，按原有重试策略处理。若替换的是已订阅账户，可能已截留正常推送，或失败响应无法入队，则仍重连。过滤缩小的历史在入队前独立编码，立即释放全租户原始批次。
11. **无登录任务**：定时 SQL 任务在每轮执行前持有定义者租户的目录，覆盖条件判断和全部语句，结束或失败时归还。发布覆盖查询按持久化的物理源库身份列举表，不以发布者的同名库代替。

---

## 3. 关键术语

| 术语 | 含义 |
|------|------|
| `targetTS` | TN activation response barrier：row-level delta 已补到此点 |
| `replayTS` | CN 调 `WaitLogTailAppliedAt(targetTS)` 后拿到的确定 snapshot ts（通常 > targetTS） |
| `readyTS` | account 开始可 serve 的时间点 = replayTS |
| `seq` | activation 相关键（不复用 stream id） |
| `accountDCA` | per-account 延迟 cache apply 暂存区 |

CN account 状态：`inactive → catching_up → ready_draining → ready`。seq 在 ready 发布前保持有效；reset 清除 seq，旧 completion 必须被拒绝。

---

## 4. 协议

```protobuf
message SubscribeRequest {
  api.TableID table = 1;
  bool lazy_catalog = 2;
  repeated uint32 initial_active_accounts = 3;   // startup=[0], reconnect=wanted∪{0}
}
message ActivateAccountForCatalogRequest  { uint32 account_id = 1; uint64 seq = 2; }
message ActivateAccountForCatalogResponse {
  uint32 account_id = 1; uint64 seq = 2;
  timestamp.Timestamp target_ts = 3;
  repeated TableLogtail tails = 4;                // 三表 row-level delta，不要求固定顺序
  Status failure = 5;                           // 拒绝时不含 target_ts 和 tails
}
```

---

## 5. TN 侧

### Session 状态

`lazyCatalogMode` / `activeAccounts` / `activatingSeqByAccount`。`activeAccountsSnapshot`（copy-on-write `atomic.Pointer`）供 publish 热路径无锁读。

### 过滤

- **subscribe/activation（pulled batch）**：可能混合 account → 用 `batch.Union(sels)` 按 `account_id`/`cpkey` 行级复制。Phase1 在 pull 后**立即**过滤，不进串行 send 路径。Filtered batch 用 cleanup callback 保活，不做 proto-batch deep clone。subscribe 和 activation 都保留共享 object metadata。
- **steady-state push**：有效 entry summary 走整条 keep/drop；无 summary 时按行分组，只输出 allowed account 的单租户 entry。CN 的 per-account DCA 因此不依赖混合 batch 的首行来决定归属。
- **entry-level summary**（`txn_handle.go`）：`api.Entry` 携带 `lazy_catalog_account_id` + validity bit，仅当 batch 内所有行属于同一 account 时设置。混合 batch（如 restore）不设置。

### Activation worker

Phase1 与普通订阅共享 `N = PullWorkerPoolSize` 个拉取名额。每个冷激活占一个名额，并行拉三表，拉完即归还。冷激活最多同时执行 `max(1, floor(N/2))` 个：默认 50 个名额中至少 25 个留给普通订阅；没有激活时普通订阅可用全部 50 个。若只配 1 个名额，两者仍共享，不额外增加并发。I/O 有单轮超时，已拉完的历史等入队只受 session/server 取消约束。Phase2 不占上述名额，新历史和重试共享另一个上限 `N`，分两个 FIFO；两边都有任务时交替取，sender 不阻塞。

### 冷激活：异步补拉与正常推送的交接

**目标**：租户 A 的三张目录表即使补拉很慢，也不让其他租户的正常推送、其他 CN 的读屏障排在这次 I/O 后面。只改 TN 内部的激活路径，不新增 RPC，不改普通表订阅和 CN 发布 ready 的条件。激活限并发可减少共享 I/O 竞争，但不能代替移出 sender。

**状态与所有权**：sender 沿用现有的 `(session, accountID, seq)` 校验请求，只维护本次补拉的 `activationWindow.buffer`。本轮切点 `cut` 作为固定参数交给 worker，完成后体现在三张表各自的历史结束水位中，不重复存一份。非 nil 的空 buffer 表示“没有相关变更”，可以完成激活；nil 表示“暂存不完整”，不能完成激活。每次激活最多有一个补拉任务在途，不需要轮次号。worker 不访问 buffer 或 active 状态。

| 时机 | sender 与 worker 如何交接 |
| --- | --- |
| Phase1 已拉到 S | sender 在同一轮事件处理中取**已发布**水位 T、设 `cut=T` 并登记空 buffer。worker 拉取 `(S,T]`，与已有历史合并。A 尚未加入正常行推送。 |
| 补拉期间 | sender 继续正常发布。buffer 非 nil 时，只按发布顺序复制三表中 A 的增量行及必要的共享对象元数据（含 tombstone），不引用原推送 batch。复制前申请 **TN 总暂存字节预算**，不设每租户配额；申请失败就释放本轮全部副本、置 `buffer=nil`，本轮不再复制。不取消 worker，不断开 session。 |
| worker 返回，buffer 非 nil | sender 校验 session、seq，取当前已发布水位 U。先发 progress，再把「截至 T 的历史 + 暂存的 `(T,U]`」以 `targetTS=U` 放入同一 FIFO，即使暂存为空也用 U。只有成功入队后才让 A 接收 `>U` 的正常行推送；TN 入队不等于 CN 已 ready。 |
| worker 返回，buffer 为 nil | 归还执行名额，进入重试队尾。再次获调度才取新水位 U，补 `(T,U]`（从 `T.Next()` 起）。每个 session/account 只留一个排队记录；队长已达 worker 数，或连续第 8 次溢出时，立即释放本次历史，下轮从零拉到新切点。 |

#### 冷激活流程图

```mermaid
flowchart TD
    A["Phase1 完成：已有一段完整历史"] --> B["sender 取已发布水位作为切点，开启空暂存"]
    B --> C["worker 把历史补到切点<br/>同时 sender 正常推送，暂存切点后 A 的增量"]
    C --> D{"worker 返回时，暂存仍完整吗？"}
    D -->|"完整（空也算）"| E["将历史和暂存增量一起入队"]
    E --> F["入队成功：A 转为正常推送"]
    D -->|"不完整"| G["让出 worker，到队尾等待"]
    G -->|"轮到 A，再取切点"| B
```

#### 冷激活时序图

以第一轮超限、第二轮完成为例。超限时只丢暂存；下一轮由 worker 返回触发。

```mermaid
sequenceDiagram
    participant W as TN worker
    participant S as TN sender
    participant Q as CN 的发送 FIFO
    W-->>S: Phase1 完成，历史截至 80
    S->>S: 取切点 100，开启空暂存
    S-->>W: 补 (80,100]
    S->>Q: 其他已激活租户的增量照常入队
    S->>S: 预算不足，释放暂存并置 nil
    W-->>S: 返回截至 100 的历史
    S->>S: 暂存不完整，A 排到队尾
    S->>S: 再次轮到 A，取切点 150，换空暂存
    S-->>W: 保留历史，只补 (100,150]
    S->>S: 复制 150 之后 A 的增量
    W-->>S: 返回截至 150 的历史
    S->>S: 当前水位 160，暂存完整
    S->>Q: 先入队 progress(160)
    S->>Q: 再入队激活响应：历史至 150 和暂存 (150,160]
    S->>S: 入队成功，A 转 active
```

**暂存增量如何过滤**：在每个 lazy session 现有的三表发布过滤处，从原始 entry 分出“正常发送”和“暂存”两个去向，不能从已过滤的发送结果取数，那里已经没有未激活租户的行。行 entry 有有效账户摘要时直接按账户路由；无摘要时沿用现有分组规则：insert/update 读 `account_id`，delete 从复合主键解出账户。同一 session 的混合 entry 只按行分组一次，不为每个激活请求重扫。三表的 data/tombstone 对象元数据是表级共享的，不按账户行过滤。只有暂存分支需要独立副本，整条命中也不能浅拷贝；无在途暂存或事件不含三表时保持原发布路径。

**Checkpoint 边界**：同表的新历史带 checkpoint 时，沿用新位置并丢掉旧前缀行。flush 事务可能晚于 checkpoint 的覆盖时间，所以首次看到 checkpoint 的 worker 先过 TN 已有的读屏障，再通过与增量相同的 FIFO 交付完成事件。这样对应的对象元数据先发布，CN 对 target 的 apply 等待仍然有效。实时推送的 flush 对象不是 checkpoint，不能据此丢掉暂存行。

**资源与失败**：64 MiB 是 TN 共享暂存软水位，不是堆上限。单条过大直接回源；水位以下允许最后一条跨线。混合批次先按选中行比例估算，再按实际编码计费；窗口被拒即释放其拆分副本，成功则在独立复制后释放。仅 A 复制失败时丢弃 A 本轮暂存，B 照常发送。若正常增量本身无法发送，则立即取消该 session，不能再确认进度；传输清理仍异步。

**CN 回放**：只对响应中相邻、同一分区且不含 checkpoint 的片段合用一次分区状态更新；保持原条目顺序和时间戳，不跨表或 checkpoint 重排，也不改变 ready 条件。

**验收**：卡住 A 的 Phase2，验证放行前同 CN 的 B 仍收到增量、另一 CN 的读屏障仍能完成。分别覆盖空 buffer 直接完成、连续两轮超限后完成、重连后旧结果不发布且预算归还。超限用例断言 Phase1 只执行一次、各轮补拉区间首尾相接；期间执行建表、删表和 flush，使补拉跨过 checkpoint，A ready 后在同一快照与 full CN 对账。并发冷激活下对比正常推送和读屏障 P99、激活耗时及暂存峰值。

---

## 6. CN 侧

### 状态

`lazyCatalogCNState`：per-account `{state, readyTS}`、`pendingSeq`、`accountDCA`、`wantedAccounts`、`inflightActivations`（sync.Map）、`activationHistory`（circular buffer）、`catchingUpCount`（atomic fast path）。

同一 CN 对同一账户只执行一次并发激活，由 CN 而非首个调用者负责。调用方超时或取消只结束自己的等待；即使已无等待者，激活仍会继续，成功后保留订阅。[空闲 TTL](lazy_catalog_cache_idle_eviction.md) 默认关闭；启用后可卸载缓存，但不会取消当前流的订阅。CN 关闭时取消并等待激活退出。

### Activation 流程

1. 已 ready → 直接返回。
2. Inflight dedup（sync.Map leader/waiter）。
3. `catching_up` + 初始化 `accountDCA` + 分配 `seq` + 发送 request。
4. Response → apply tails 到 `PartitionState` → `WaitLogTailAppliedAt(targetTS)` → `replayCatalogCacheInto` → drain `accountDCA` → `readyTS` → `ready`。

TN 在确认前先把目标水位送入该流的普通 apply 队列。CN 若在三表回放中途失败，保持该账户写入隔离，分批清除本次已写的缓存，再丢弃 DCA。启用 evict 时，若已收到成功 ACK，同一流上只需本地重建，不再重复拉取历史。
response apply 失败进入现有接收错误/重连路径；已失效 seq 的 replay completion 进入同一有限重试路径，而不是重新创建 ready 状态。

### Reconnect 重试

重连时 `resetAllStates()` 中断旧请求，但保留同一账户的共享激活任务。冷激活由该任务退避重试（500ms/1s/2s/4s，最多 4 次），调用方各自等待或取消。已接纳的 TTL 重建按独立的恢复策略重试。

### DCA 两级架构

- **Global DCA**：startup/reconnect 的回放结束时一次取走已排队的增量，后来者在正常写锁之后执行，不需要等待 DDL 流量出现空档。
- **Per-account DCA**：首次激活和 TTL 重建共用每账户 32 MiB、每 CN 48 MiB 的延迟增量预算。满额只取消当前账户的尝试，其他账户继续消费。

两级互不阻塞。`consumeEntry` 路由：`PartitionState` 无条件更新 → global DCA 判断 → per-account DCA 判断 → 直接 apply。

### Serve gate 与存储回退

```go
CanServeAccount(X, ts) = globalCanServe(ts) && accountReadyTS[X] exists && ts >= readyTS[X]
```

登录、restore、订阅等已知目标的业务入口负责激活对应账户。普通 SQL 不根据扫描谓词激活租户，也不枚举账户。
`loadTableFromStorage` → `execReadSql` → catalog reader 只负责已有 snapshot 下的元数据解析。
reader 沿用订阅、pending logtail 和 snapshot coverage 检查；历史 snapshot 由原有 checkpoint
选择和 snapshot manager 处理。物理 `PartitionState` 的覆盖范围与 `CatalogCache.readyTS` 分开判断。
对象维护和 tombstone transfer 直接使用共享 PS 的全局 object metadata，不触发账户目录补齐。
同事务写入由 workspace 合并。workspace 维护优先按 account、database ID 和表名复用事务已打开
的 Relation，保留事务内删除及 RC schema/database 身份失效检查，避免 Commit 关闭 SQL 入口后再回读元数据。
事务新建数据库中的表由 workspace tableOps/cache 管理；账户、库名及数据库 ID 精确匹配时，
缺表直接返回不存在，不因账户尚未 ready 而重复回源。创建回滚后仍走普通目录查询，不增加持久化负缓存。
`CREATE ACCOUNT` 初始化时，`mo_catalog` 本身是共享库，不能依赖新建库判断。仅当新分配的非 sys
账户 ID 和创建事务 ID 都匹配时，库表查找在检查 workspace 和缓存后可直接判缺，不回源、不激活。
该信息只随初始化上下文传递，不标记账户 ready，也不影响其他事务、共享系统表或历史快照。

---

### 使用限制：sys 直接读取跨租户目录

启用 lazy catalog 时，当前 CN 不保证收到未激活租户的全部目录行增量。sys 直接查询
`mo_catalog.mo_database`、`mo_catalog.mo_tables` 或 `mo_catalog.mo_columns` 时，即使指定了
`WHERE account_id = ...`，也可能漏行或读到旧值，不一定报错。未限定账户的 `COUNT(*)`
也不保证是集群总数，不同 CN 的结果可能不同。普通查询和预处理查询遵守同一限制。

如果结果依赖其他租户，sys 用户应先从 `mo_catalog.mo_account` 获取其 ID，在执行查询的同一
CN 上为每个目标租户显式激活一次，再开始需要这些元数据的查询。例如在同一连接上执行：

```sql
SET @id = (SELECT account_id FROM mo_catalog.mo_account WHERE account_name = 'tenant_a');
SELECT mo_ctl('cn', 'ActivateTenantCatalog', CAST(@id AS CHAR));
SELECT relname FROM mo_catalog.mo_tables WHERE account_id = @id;
```

激活只对当前 CN 生效，不广播；换到另一 CN 要重新确认。已 ready 的租户不会重复加载。

**旧发布记录：** 只有尚未记录源账户的发布才可能需要手动激活。例如 sys 发布其他租户的库给
`ACCOUNT ALL`，旧记录只有库 ID，无法从接收名单定位源租户。这时可在订阅使用的 lazy CN 上
显式激活源租户，或使用 full CN。新发布和已回填的发布均不需要手动激活。

## 7. Frontend

`activateAccountCatalogIfNeeded` 对 `accountID==0` 直接返回。`EntireEngine` 必须转发 `TenantCatalogActivator` 接口。

| 调用位置 | 场景 |
|---------|------|
| `AuthenticateUser` | 登录账户 |
| `doAlterAccount` | 修改管理员密码时的目标账户 |
| `doDropAccount` | lazy 上独立删户先定位并激活目标，再进入生命周期锁；每次尝试均在锁内复核 ID，不能删除同名新账户。恢复操作沿用外层事务 |
| `doRestoreSnapshot` / `restoreAccountUsingClusterSnapshotToNew` | RESTORE 涉及的源、目标账户 |
| `CLONE` / `DATA BRANCH CREATE` | sys 管理员跨账户克隆时，在生命周期锁前持有目标目录，锁内复核账户 ID；整库克隆的子表复用外层持有 |
| `GetSubscriptionMeta` / `ResolveSnapshotWithSnapshotName` | 订阅的发布账户、命名快照的所属账户 |
| `CREATE/DROP SNAPSHOT ... FROM ... PUBLICATION` | 在获取生命周期锁前激活目标账户，持有到事务结束；锁内重新校验归属和授权，不再尝试其他账户 |
| sys 为其他账户创建快照 | 锁前按 ID 复用已就绪目录；冷账户只在有限配额需要计数时加载。锁内复查，账户被替换或配额变为有限且尚未持有时重试 |
| CCPR 上游命令 | 先校验发布权限，只在需要读取目录时持有发布账户；返回指定的当前库名、读取对象分片不激活 |
| `publication.ExecuteIteration` | 后台同步在首次使用本地目标目录前取得该账户，持有到事务结束；正常迭代等上游刷盘后才取得 |
| `featureLimitCheckerForAccount` | 需要检查配额的账户 |
| `CDCTaskExecutor.Start` | CDC worker 启动或接管任务时，在本 CN 注册表扫描前激活源账户 |
| `ExecuteIterationWithRuntime` | ISCP worker 在本 CN 选取迭代事务快照前，激活该作业的源账户 |
| `activateRemoteTenantCatalog` | 远端 CN 执行 pipeline 时的账户 |

sys 的 `SHOW ACCOUNTS`（含 `LIKE`）只允许在 full CN 上执行。lazy CN 直接报错，
不隐式激活或转发，即使目标租户已经激活也一样。执行该语句的 StorageUsage 任务由调度器限制在 full CN。
普通租户的 `SHOW ACCOUNTS` 只返回自己，在两种 CN 上均可执行。

lazy 上的 ALTER、DROP 和 PITR 清理只检查 sys 和本会话的快照目录。若还需其他账户的快照或历史目录，保留相连分支的历史依赖，交由 full CN 的定时 GC 复核。独立分支仍可同步清理。

具体数据库的发布在 `mo_pubs.extra`（可空 JSON 对象）中保存 `source_account_id`。
它是物理源库所属租户，不是发布租户，也不是订阅名单；`0` 表示 sys，不等于缺失。
订阅从该 ID 定向激活，再按数据库 ID 和名称核对归属并执行授权检查。
变更 `ACCOUNT ALL` 等接收范围不改变源库身份。旧记录无此键时沿用旧解析路径；
`DATABASE *` 不绑定单个源库。

---

## 8. Debug 诊断

| 端点 | 用途 |
|------|------|
| `/debug/status/catalog?account=X` | 全局状态 + per-account readiness |
| `/debug/status/catalog-cache?account=X` | 直接查看 catalog cache 内容 |
| `/debug/status/catalog-activation?account=X` | 最近 activation 事件（进程级，重启后重置） |
| `/debug/status/partitions` | 分区状态摘要 |

---

## 9. Alternatives, Cost And Operations

- Status quo: eager replay and full catalog push minimize protocol state, but every CN pays for all tenants. This is the comparison baseline.
- Cache-only lazy replay keeps the wire unchanged, but still sends and applies every inactive tenant's live catalog delta. It does not meet the bandwidth and steady-state replay goal.
- Per-account PartitionState/checkpoints could isolate more memory, but require a separate persisted-object ownership and historical-read design. They are deliberately not implemented here.
- The selected design retains shared checkpoints and adds account-scoped live rows, cache replay and readiness. The shutdown upgrade adds the physical source hint in `mo_pubs.extra`; no mixed-version protocol is required.

Resource owners and bounds:

- TN owns at most `PullWorkerPoolSize` phase-1 pull tokens; the activation request queue holds `PullWorkerPoolSize` entries and the completed phase-1 queue holds 64. Each admitted activation has three catalog pulls, not a goroutine per waiting request. Source/filter batches transfer through phase-1, merger and session response cleanup exactly once, including rejection and shutdown.
- CN deduplicates one in-flight activation per account. Its seq, catching-up state and pending-response waiter publish under one lock, so reset cannot miss a late-registered waiter. Its pending response and DCA belong to that attempt and are released on success, failure or reset; waits observe cancellation and TN collection has a finite timeout. Reconnect retries are capped at four with 500ms/1s/2s/4s backoff. Recent diagnostic history is capped at 128 events.
- By default the CN retains activated accounts until restart. Optional TTL eviction drops local cache rows and removes the account from `wantedAccounts`. TN still tracks it on the current stream, and CN keeps its partition history. Neither mode guarantees a fixed RSS.
- Replay cost is proportional to selected tenants' metadata plus shared checkpoint I/O. A cold activation can still scan large `mo_columns` history; filtering after pull does not remove TN collection cost. Preserve bounded column-batch replay and validate high-DDL pressure separately from functional UT/BVT.
- Authentication/privilege checks remain authoritative. An internal activation populates metadata but grants no SQL privilege. Remote pipelines, publication/snapshot reads, restore/clone and quota admission must activate before tenant name lookup. Debug status endpoints inherit the existing administrative deployment boundary and must not be exposed as tenant APIs.

Acceptance: verify sys-only startup; independent cold-account activation; mixed-account insert/update/delete filtering; flush and checkpoint completeness; rejected/canceled activation without ready publication; reconnect with stale completion; nonblocking sender rejection and exactly-once cleanup; cross-CN SQL/restore/privilege outcomes. Use deterministic component tests and the shared authenticated two-CN fixture. TKE results from a different source SHA or shared-process vector-cache behavior are not evidence for this catalog protocol's final revision.

## 10. 实现落点

**协议**：`proto/logtail.proto`、`pkg/pb/logtail/`
**TN**：`tae/logtail/service/{server,session,lazy_catalog_session,catalog_filter}.go`、`tae/logtail/txn_handle.go`
**CN**：`disttae/{lazy_catalog_cn,logtail_consumer,logtail,engine,txn_database,debug_state}.go`
**Frontend**：`frontend/{session,snapshot,authenticate,show_account,clone}.go`
**其他**：`engine/{engine,entire_engine}.go`、`catalog/types.go`、`util/status/server.go`

---

## 11. 核对项

1. startup 后 cache 只有 sys account
2. activation response 只补 PS，不直接宣告 ready
3. `replayTS` 来自 `WaitLogTailAppliedAt(targetTS)`
4. activation 期间 cache 暂存，replay 后 drain
5. `CanServeAccount` 依赖 per-account `readyTS`
6. reconnect 批量恢复，不逐个 activation
7. auth 路径在 tenant SQL 前完成 activation
8. delete 和 insert/update 同样按 account 过滤
9. 目录读取前激活目标账户，历史 snapshot 沿用已有 checkpoint 路径
10. TN push 对三表做 per-session account 过滤
11. phase1 在 pull 后立即过滤，不进串行路径
12. `EntireEngine` 必须转发 `TenantCatalogActivator`
