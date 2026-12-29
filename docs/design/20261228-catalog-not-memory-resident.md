# Catalog metadata should not be memory resident

Issue: [#36589](https://github.com/matrixorigin/matrixone/issues/36589). Related: #32426, #32948, #34882.

## Status

| Phase | Work item | PR | Status |
| --- | --- | --- | --- |
| 0 | Design (this document) | #36604 | merged |
| **1** | **TN: do not allocate empty or duplicate structures** | | |
| 1.1 | Object lists start from shared empty trees; maps on first insert | #36605 | merged |
| 1.2 | Tables share equal tombstone schemas | #36605 | merged |
| **2** | **CN: look up tables by ID** | | |
| 2.1 | In-memory ID index instead of a scan of the account | #36606 | merged |
| 2.2 | `GetRelationById` opens the table without resolving its name again | #36611 | merged |
| 2.3 | Resolve a name once, when binding; use the ID afterwards | | planned |
| **3** | **CN: nothing resident per table** | | |
| 3.1 | Load an account when it is first used, and evict it; compare with a cache of the whole catalog in tests | #36612 | merged |
| 3.2 | Load definitions separately, so that an account with very many tables loads fast and fits the budget | | planned |
| 3.3 | Startup without replaying `mo_tables` or `mo_columns` | #36612 | merged |
| 3.4 | One 640 MiB budget with metrics | | planned |
| 3.5 | The table statistics job does not load accounts that nobody uses | #36624 | in review |
| 3.6 | A login subscribes the tables that it reads in parallel | #36613 | in review |
| **4** | **TN: tables on demand** | | |
| 4.1 | Detailed design | | planned |
| 4.2 | Checkpoint, GC, merge and storage usage stop walking all tables | | planned |
| 4.3 | Load a table when it is opened; compare with the resident one in tests | | planned |
| 4.4 | Unload by cache replacement, with pins and a budget | | planned |
| 4.5 | Restart without loading tables | | planned |
| **5** | **Acceptance** | | |
| 5.1 | Test tool, and a baseline of `main` at reduced scale | #36614 | in review |
| 5.2 | Reduced-scale run after each phase | | planned |
| 5.3 | Full run: 10,000 accounts, 10M tables, 30M relations | | planned |
| **6** | **SQL ready within 1 s of a restart** (must fix, lower priority: after 1 to 4, before 5.3) | | |
| 6.1 | Services that wait at startup retry 50 ms after a failed check, instead of 1 s | #36610 | merged |
| 6.2 | Whatever remains above 1 s after 4.5: log replay, storage usage, CN bootstrap | | planned |

Update this table in every PR that belongs to the plan. A phase may be split further when it starts.

## Goal

Catalog metadata must **not be memory resident**. Memory follows the tables **in use**, and does not grow with the tables that exist.

The working target is **1,000,000 tables** of 10 columns each (int, float, string, json). 80% have a primary key: int, string, or composite such as (int, string) and (string, string). The [acceptance test](#acceptance-test) goes further: 10,000,000 tables with two secondary indexes each, so 30,000,000 relations, on one 64 GB machine.

`mo_database`, `mo_tables` and `mo_columns` are tables. They are already stored as objects, subscribed through logtail, and read through the file-service cache. The rest of the system should read them that way instead of keeping a second, complete, decoded copy on each node.

Requirements:

- **No change to the on-disk format.** Indexes exist only in memory.
- **A table that nobody opens uses no memory**, on the CN or the TN. Every per-table structure is loaded on demand and unloaded by cache replacement.
- **CN:** at most 640 MiB for all catalog metadata, at 1M tables and at 30M relations.
- **Lookup by table ID is the normal path** and must be fast. A name is resolved to an ID once.
- **Cold:** the first connection to a CN and its first query finish within 0.5 s. A slower first open of a table is acceptable.
- **Warm:** a query spends almost no time on catalog access, because most metadata in use is cached.

## Why the reported instance uses so much memory

The issue's instance is larger than it first looks: 53,241 relations (16,879 tables, 35,241 index tables, 1,025 views, 96 other) and **373,568 column rows**, not a few hundred. That is 1.6 KB per column on the CN and 1.2 KB on the TN. This is far from 16 KB, but still several times more than the data needs, and it is held twice in an all-in-one process.

RSS of about 5 GiB breaks down as follows. The first table is from the post-GC heap profile attached to the issue (1,899 MiB live).

| Live heap | MiB | Scales with tables? |
| --- | ---: | --- |
| CN `CatalogCache` (`applyToCatalogCache`) | 573 | yes, 11.3 KB per relation |
| TN catalog (`HandleCreateRelation`) | 431 | yes, 8.5 KB per relation |
| TN GC `SnapshotMeta` and merge scheduler | 44 | yes, about 0.9 KB per relation |
| Log-service client record buffers (`NewLogRecord`) | 187 | no, preallocated |
| Transaction trace service (`trace.NewService`) | 92 | no, preallocated |
| Everything else | 572 | mostly workload |

The remaining 3 GiB of RSS is not catalog data. With `GOGC=100` the heap may double between collections (the issue saw `HeapAlloc` at 3.56 GiB before a GC and 1.95 GiB after). About 1.1 GiB is free space inside partly used spans, and tracked off-heap memory is about 0.6 GiB. Long-lived small catalog objects make both the doubling and the fragmentation worse, so removing them saves more RSS than their own size.

The reported build is the 4.2.9 hotfix. It has neither #32948 nor #34882, which reduce the CN part on `main`.

## Where `main` stands at the target scale

A component benchmark builds the target shape (10 user columns, the key mix above, a realistic `CREATE TABLE` text, no rows and no index tables) through the CN projection and TN replay functions, then measures live heap after GC. Commit `fc43c0ce65`, linux/amd64, Go 1.27.4, one run of 1,000,000 tables each.

| 1M empty tables | Live heap | Per table | Heap objects per table |
| --- | ---: | ---: | ---: |
| CN, all definitions decoded (`memory-budget = 0`) | 6,824 MiB | 7,156 B | 32 |
| CN, default 640 MiB budget (#34882) | 1,780 MiB | 1,866 B | 12 |
| TN | 8,825 MiB | 9,254 B | 108 |

So the TN is now the larger problem, and no earlier work covers it. An all-in-one process needs about 10.4 GiB of live heap before it stores a single row, and roughly twice that at the default `GOGC`.

Per empty table, the TN allocates:

- **Object lists, about 2.6 KB.** Two `ObjectList`s (data and tombstone), each with 8 B-trees and 4 maps, all empty.
- **A tombstone schema, about 1.8 KB.** A complete second `Schema` with its own column definitions, maps and sort key. It depends only on the primary-key type and two size settings, so nearly all copies are identical.
- **The table schema, about 4 KB.** 12 separately allocated `ColDef`s, two maps, the `CREATE TABLE` text, and the constraint bytes. The TN needs only a few of these fields to append and deduplicate.
- **Entry, MVCC chain, name index and locks**, the rest.

On the CN with #34882, the definition is an encoded image, but a full `TableItem` header, the `CREATE TABLE` text, key, constraint and image remain for every table.

`docs/design/20261215-catalog-cache-residency.md` chose to keep the full directory resident because writing the encoded images to local files saved only another 166 MiB. That comparison covered only the images. It left headers and text resident, and did not consider the TN. This design keeps neither, and reads the catalog tables on demand. No new files are needed.

## Design

### CN: a cache over the catalog tables

The catalog tables are the authority. The CN keeps two kinds of cached data, and both can be evicted.

| | Account index | Definition |
| --- | --- | --- |
| Holds | for each table of **one account**: database, name, ID, version, kind, commit timestamp | columns, defaults, keys, constraints, text of **one table version** |
| Lookup | by ID, and by (database, name) | by table ID and version |
| Built from | that account's rows in `mo_tables` | the table's rows in `mo_tables` and `mo_columns` |
| Size | about 80 to 120 bytes per table | about 270 bytes encoded, 5 KB decoded |

A design that keeps even a compact entry for every table does not meet the goal: 30M relations need about 3.4 GB.

**Why the account is the unit.** `mo_tables` is sorted by (account, database, name), so one account is a contiguous key range. An account with 3,000 relations occupies one or two blocks. Every existing lookup by ID already passes the account, so no global ID index is needed. In a prototype, an index over 1M tables builds in 0.06 to 0.16 s from data already in memory, and answers a lookup in under 0.4 µs.

**A lookup that misses** should not wait for a large account to be indexed. By name, it is a primary-key read of `mo_tables`. By ID, it reads the ID column over the account's key range. The account index is then built in the background if the account stays in use. Item 3.1 does wait: it loads the whole account, with its definitions, on first use. Item 3.2 changes this.

#### Visibility and invalidation

- **Coverage.** An account index is complete for its account from the snapshot it was built at to the applied logtail timestamp. Within that range, presence and absence are authoritative. Outside it, or without an index, a lookup reads the catalog tables at the requested snapshot. Absence is never inferred from a cache miss.
- **Building** registers the account first, then reads at an applied snapshot. Logtail changes that arrive in between are queued for the account and applied before the index is published.
- **Logtail** updates the indexes of cached accounts and drops nothing silently: a change to any account, cached or not, also advances the change filter.
- **The change filter** is a fixed array of commit timestamps. Item 3.1 has 4,096 entries, indexed by account; item 3.2 may refine it to a hash of (account, database, table). `HasNewerVersion` runs for every cached plan and relation, so it must not do I/O. It uses the account index if there is one, and the filter otherwise. A hash collision can only report a change that did not happen, which costs one reload.
- **Definitions cannot become stale.** A definition belongs to one version, identified by table ID and commit timestamp, and never changes. DDL creates a new version. A load that races with DDL still produces the definition of the version it was asked for.
- **Loading** checks the ID and version of the row it reads. A mismatch or a missing row is an error, never "table does not exist". Concurrent loads of one version are shared, and no catalog lock is held during I/O.
- **Publication.** Logtail applies changes under the existing catalog write guard and readiness rules. Statistics are published only if the table version is still current, as `WithTableVersion` ensures today.
- **Reconnect** drops all account indexes and resets the filter to the new start timestamp, so everything older is checked again.
- **Definitions of the catalog tables** are built in and always resident, so a load never needs itself.

#### Startup

Startup reads no catalog rows. It subscribes to the catalog tables, which brings their object lists and recent changes, and then serves lookups from storage. A first connection does not wait for anything that grows with the number of tables.

#### Names and IDs

Lookup by ID currently walks every table of the account while holding the catalog tree's read lock. With 1M tables this takes 34 ms (p50). Phase 2 fixes this first, on the current structure. Then binding resolves a name to an ID and version once, and later steps (compile, locks, operators, statistics, foreign keys, index tables) open by ID. DDL that must address a name, such as `CREATE` and `RENAME`, keeps doing so.

### TN: a cache of open tables

The TN catalog holds, for every table, its entry, schemas, object lists, table data handle and merge statistics. Phase 1 makes these smaller. Phase 4 removes them for tables that are not in use.

**Phase 1: do not allocate what is empty or shared.** Empty object lists share one immutable set of empty trees and create maps on first insert. Tombstone schemas are shared by (key type, block rows, object blocks). This remains useful after phase 4, because it makes each open table cheaper.

**Phase 4: tables on demand.** The unit is the whole table. It is loaded with everything it needs when something opens it, and unloaded as a whole. Databases follow the same rule. There is no separate cache of schemas, and no stub is left behind for an unloaded table.

- **What a load reads.** Name, version and schema come from the catalog tables. The object lists come from the checkpoints, which can already be read for one table ID (`ConsumeCheckpointWithTableID`). The on-disk format does not change.
- **What can be unloaded.** Only a table whose complete state is in a finished checkpoint, and that no one has pinned. Uncommitted DDL, unflushed rows, and object changes since the last checkpoint keep a table in memory. So a load needs only checkpoints, never the log.
- **Pins.** Transactions, flushes, merges, and logtail collection pin a table while they use it. Among unpinned, checkpointed tables, cache replacement unloads the coldest ones when the budget is exceeded.
- **A missing table** means "not loaded", never "does not exist". Existence and name conflicts are decided from the catalog tables.
- **Loads and failures.** A table is loaded and pinned while the request is handled, before the transaction enters the ordered commit queue. Code after that point does no catalog I/O. Concurrent loads of one table are shared. A failed load is an error for that request, and background work retries.
- **State that is only in memory**, such as `latestKnownDMLPrepare`, must not be lost. On unload it is merged into a fixed-size, conservative watermark, as on the CN.
- **Code that walks every table** must stop doing so. Incremental checkpoints need only the tables changed since the last one, and those are in memory. The global checkpoint has to be produced by merging earlier checkpoints as a stream. GC, `SnapshotMeta`, merge scheduling and storage usage have to read checkpoints or work on the changed tables.
- **Restart** replays the log for the tables that it mentions, and loads no others.

Sub-item 4.1 is a detailed design. It must define which checkpoints a load may use while they are being merged or garbage collected, and how the global checkpoint is streamed.

### Memory contract

- **CN: 640 MiB in total**, for account indexes, definitions and the change filter. Only the filter and the built-in definitions are permanent. The budget holds, for example, the indexes of 1,000 accounts with 3,000 relations each (about 340 MiB) and the encoded definitions of 1M tables (about 260 MiB).
- **What counts.** Account indexes, decoded and encoded definitions, pinned ones, and loads in progress. Shared objects count once. This is wider than the current setting, which counts only eligible decoded definitions. The option keeps its name, and phase 3.4 documents the change. As today, it is an accounting target, not an RSS limit.
- **Accounts (item 3.1)** have half of the budget, and decoded definitions the other half. The cache unloads idle accounts whenever it is over its half: after a load, when an account grows, and when one is released. Accounts being loaded are not counted yet, so at most 64 load at the same time. The last account stays loaded even if it is larger than the budget, because unloading it would only make each use load it again. Item 3.2 removes this exception.
- **When the budget is full of pinned definitions,** a load still succeeds for its caller but is not cached. The number of concurrent loads stays bounded. A definition above the size limit (1/32 of the budget, at most 16 MiB) is handled the same way.
- **TN: a fixed budget for open tables**, proposed as 1 GiB, or about 150,000 tables with one data object each. Tables that cannot be unloaded yet may exceed it. In that case the TN starts a checkpoint, which makes them unloadable. Until phase 4 the TN still grows with the number of tables, at about 5 KB each.

### Restart time

SQL must be ready within 1 s of a restart, whatever the number of tables. This happens once per restart, so it has lower priority than the latency of connections and of queries on cold tables. Reading what a restart needs is not the limit: with 169,000 relations, the TN reads its checkpoint in 50 ms. The rest is work per table, and waiting. Measured with phase 3 applied, with TN and CNs started together:

| Step | Time | Removed by |
| --- | ---: | --- |
| TN: create all tables from the checkpoint (`Replay-Catalog`) | 2.48 s | 4.5 |
| TN: apply the object lists of all tables | 0.57 s | 4.5 |
| TN: replay the log | 0.83 s | 4.5 in part, 6.2 |
| TN: from the end of log replay to open | 0.51 s | 4.2, 4.5, 6.2 |
| CN: notice that the TN is ready | up to 1 s, here 0.86 s | 6.1 |
| CN: start, bootstrap check, first login | about 0.6 s | 6.2 |

Item 6.1 was measured alone against `main`, with 6 restarts each. The time from the end of `open-tae` on the TN until a CN noticed it went from 432 ms (21 to 951) to 19 ms (3 to 37), median and range. 50 ms is the pause between two checks, not a limit: a check that itself is slow adds its own time.

### Not part of this work

The two preallocated buffers (187 MiB and 92 MiB) do not scale with tables and deserve a separate small fix. Go heap settings are unchanged.

## Exit criteria

Component numbers are at 1M tables of the target shape. Every PR reports before/after numbers from the same benchmark.

| Phase | Criterion |
| --- | --- |
| 1 | TN about 5 KB per empty table. Measured: 5,150 B, from 9,254 B. |
| 2 | Lookup by ID within 10 µs p99 when cached, independent of table count. Statement execution opens tables by ID. |
| 3 | CN catalog memory within 640 MiB, and unchanged when idle tables are added. First connection and first query within 0.5 s. Cold open at most 10 ms p50 and 50 ms p99 from local disk cache; object storage reported separately. Hot open no more than 5% slower than `main`. |
| 4 | TN memory unchanged when unused tables are added. No catalog I/O in the ordered part of commit. TPC-C and sysbench within 3% of `main`. |
| 5 | The acceptance test passes at full scale. |
| 6 | SQL ready within 1 s of a restart, independent of the number of tables. |

## Acceptance test

**Data.** 10,000 accounts, each with 10 databases of 100 tables: 10M tables. Every table has 10 columns, a primary key (int, string, (int, string) or (string, string)), two secondary indexes, and 10 rows. Each index is a table, so the catalog holds 30M relations, plus the system tables of each account.

**Load.** 1,000 concurrent sessions, half on each CN. Each session repeats:

1. Pick a random account, open a new connection, and log in.
2. Pick 5 random tables. On each, run one point select, then 10 rounds of insert, select by key, update, select by secondary index, and delete. Every result is checked.
3. Disconnect.

Servers are restarted before the run, so that every table starts cold.

**Measured**

- Connect time, and connect plus first query on an account not used before.
- Cold open: the first select on a table, compared with the same select when warm **under the same load**. The first insert is reported separately, because it also opens the index tables.
- Warm latency of each statement type, throughput, and errors.
- Live heap and peak RSS of the TN and each CN, before and after. After a restart and before the load, they must not depend on the number of tables.
- Creation rate.
- Restart time: from the start of the TN and CN processes, with the log service running, until both CNs answer a query.

**Pass**

- No errors and no wrong results.
- SQL ready within 1 s of a restart.
- Connect plus first query within 0.5 s p99, and the cold-open limits of phase 3.
- CN catalog memory within 640 MiB, and the whole cluster runs on one 64 GB machine.
- Warm latency and memory at full scale match a run with 1% of the accounts and the same sessions.

The tool takes every size as a flag. Until phase 4 the full scale does not fit, so each phase is measured at a reduced scale and compared with `main`. TPC-C and sysbench are also compared with `main`, to catch regressions with few tables.

**Baseline at reduced scale**

`main` at a534b4945c, with 1,000 accounts of 2 databases with 10 tables each: 20,000 tables, and about 169,000 relations with indexes and system tables. 10 sessions for 60 s, one TN and two CNs on one 24-core machine, through the proxy. Median of three runs.

| | `main` |
| --- | ---: |
| Connect, p50 / p99 | 23 / 55 ms |
| Connect + first query on a new account, p50 / p99 | 37 / 85 ms |
| First select on a cold table, p50 / p99 | 3.2 / 8.7 ms |
| First insert on a cold table, p50 / p99 | 13 / 31 ms |
| Warm select by key, p50 / p99 | 1.05 / 3.0 ms |
| Statements/s (see below) | 2,246 |
| Live heap after a restart, TN / CN1 / CN2 | 2,503 / 1,346 / 1,337 MiB |
| Peak RSS, TN / CN1 / CN2 | 6,353 / 4,232 / 4,128 MiB |
| SQL ready after a restart | 11.8 s |

The tool then counted only the statements with a latency sample. This left out at most one of the 51 statements per table, so the real throughput is up to 2% higher. The PRs measured before this was fixed (up to phase 3.6) use the same count.

## Risks

- **A working set larger than the budget** reloads repeatedly. Hit, miss, load-latency and uncached-load metrics are part of phase 3.
- **Two copies must agree.** Phase 3.1 compares loaded definitions with resident ones in tests before 3.2 removes the resident copy.
- **Recursion.** Loading a definition runs a query that opens catalog tables. A test must cover a cold start with no cached definitions.
- **Dropping a large database** loads each of its tables on the TN. Phase 4 must measure this.
- **Commit latency on cold tables.** The first write to a table waits for its load. This is reported as "cold insert" in the acceptance test.
- **Tables with data.** Object entries add to TN memory until phase 4. With one data object per table, the TN needs 6,785 B per table after phase 1, from 10,369 B.
- **Structures outside the catalog** may also grow with the number of tables, such as statistics, merge scheduling and account caches. The acceptance test is meant to find them.

## Decisions

1. Catalog metadata is not memory resident. A table that nobody opens uses no memory on the CN or the TN; structures are loaded on demand and unloaded by cache replacement.
2. The CN budget is 640 MiB.
3. Lookup by ID is the normal path. Its index is in memory only, per account and evictable; there is no new index table and no catalog upgrade.
4. A slower first open is acceptable within the limits above. No accounts are preloaded.
