# 4.2 CN CatalogCache：按需加载租户，冷表定义保留内存二进制

在 [#34882](https://github.com/matrixorigin/matrixone/pull/34882) 的二进制缓存上，回迁 [#36612](https://github.com/matrixorigin/matrixone/pull/36612)、[#36624](https://github.com/matrixorigin/matrixone/pull/36624) 和 [#36634](https://github.com/matrixorigin/matrixone/pull/36634) 的 CN 部分。不改 TN、订阅协议、磁盘格式或升级流程。

## 加载和淘汰

- CN 仍订阅完整目录，PartitionState 不随租户卸载。启动和重连不再把所有租户构建到 CatalogCache。内置目录表常驻，避免读取目录时递归加载。
- 首次访问按已应用的 Logtail 快照读取租户的库、表和列。同一租户合并并发请求，加载期间排队的较新变更在发布前应用。重连后旧代加载结果不能写入新代。缓存无法覆盖历史快照时，缺失项按事务快照回源。
- 超过 1024 张表的租户只预装库和 mo_catalog 表，业务表按名称或 ID 加载。后台表统计批量查缺失的表头及主键序号，不为此加载整个普通租户。
- 租户目录超预算时，按最近使用顺序整户卸载，跳过仍被访问的租户。没有 TTL。跨租户反复全量扫描时，工作集超过预算可能引起重复加载。

## 预算

```toml
[cn.Engine.catalog-schema-cache]
memory-budget = "640MB"
```

每台 CN 默认 640 MiB，租户目录（含表头和索引）和已解码定义各 320 MiB。非零最小 1 MiB；0 关闭整户淘汰和二进制降温，不关闭按需加载。预算为估算软目标，不是总内存上限，不含 PartitionState、二进制列载荷、异常大或不可逆的定义及读者仍持有的对象。

原始约束编码按表版本在租户目录中计费一次，发布、降温和重新解码不改变这笔费用。已解码定义单独估算主外键、索引、子表 ID 和流配置等展开后的对象；降温只扣除已解码定义的费用。

回放及延迟目录更新完成后，已解码定义达到自身预算的 80%（默认 256 MiB）触发单个 CLOCK 任务，目标 60%（192 MiB）。单个定义估算超过解码预算的 1/32 或 16 MiB 则跳过。GC 日志记录租户数、目录估算、常驻量、二进制大小、编解码、跳过、拒绝和错误计数。

## 判断预算是否过小

Prometheus 指标按进程汇总，不带租户或表名。单进程多 CN 时字节数相加。先排除启动、重连预热和一次性全租户扫描；稳定负载下，若目录接近预算、加载与淘汰持续同时发生且延迟不可接受，再增大预算做对照。仅占满不能说明预算不足，也不能从总次数推断同一租户被反复加载。

- `mo_catalog_cache_bytes{kind=~"account|decoded|encoded"}`：租户目录估算、已解码定义估算、二进制载荷。前两项各用一半预算，第三项不计入预算。不是进程 RSS。
- `mo_catalog_cache_account_load_total{result=~"success|error"}`、`mo_catalog_cache_account_evict_total`：完成的整户或部分加载、因预算卸载的租户。只统计实际执行者，不含命中和合并等待者。
- `mo_catalog_cache_account_load_duration_seconds`：成功加载从获得执行资格至发布的耗时，包含回放排队的 DDL，不含等候加载名额的时间。
- `mo_catalog_cache_table_load_total{result=~"success|missing|error"}`：大租户单表读取，不含按 ID 查表名。`mo_catalog_cache_schema_decode_total`：冷读二进制解码尝试次数。

```promql
# 每秒成功加载数与淘汰数，按实例分别观察
rate(mo_catalog_cache_account_load_total{result="success"}[5m])
rate(mo_catalog_cache_account_evict_total[5m])

# 各实例成功加载的 P99（秒）
histogram_quantile(0.99, rate(mo_catalog_cache_account_load_duration_seconds_bucket[5m]))
```

## 4.2 的版本边界

- 沿用 [#32948 的 4.2 适配](20261120-catalog-schema-ownership.md)。列批次在锁外构建单份只读 `plan.TableDef`，附带原始约束字节和无法推导的少量物理字段，仅当原表头仍在树中才替换。每次完整发布独占引用，同时间戳重发也不复用。表头保留主键序号、约束、特征位和其它目录元数据，列举与统计筛选不触发解码。
- 首次淘汰时，使用 `plan.ColDef` 保存列序号、枚举值和生成列表达式，保留稀疏的物理类型差异和约束。通过与回放共用的 `assembleTableDef` 还原并比对完整的单份定义，失败则保留原对象。再次淘汰不重复编码。引导表和未完成的定义不参与淘汰。
- 开表与统计刷新先选中版本，再在目录锁外解码。每代目录最多四个并发解码，同一版本共享结果。取消等待不影响其他读者，解码错误不作缺表处理。已打开的关系继续持有旧对象。
- GC 或替换使旧引用退出预算，已选中旧版本的读者仍可完成读取，但不能重新入队。重连换代和 CN 关闭时停止旧代淘汰。无跨连接或跨重启的二进制复用。
