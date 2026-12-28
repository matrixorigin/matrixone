# Catalog metadata should not be memory resident

Issue: [#36589](https://github.com/matrixorigin/matrixone/issues/36589). Related: #32426, #32948, #34882.

## Status

| Phase | Work item | PR | Status |
| --- | --- | --- | --- |
| 0 | Design (this document) | #36604 | in review |
| **1** | **TN: do not allocate empty or duplicate structures** | | |
| 1.1 | Object lists start from shared empty trees; maps on first insert | #36605 | in review |
| 1.2 | Tables share equal tombstone schemas | #36605 | in review |
| **2** | **CN: look up tables by ID** | | |
| 2.1 | In-memory ID index instead of a scan of the account | #36606 | in review |
| 2.2 | `GetRelationById` opens the table without resolving its name again | | planned |
| 2.3 | Resolve a name once, when binding; use the ID afterwards | | planned |
| **3** | **CN: nothing resident per table** | | |
| 3.1 | Load a definition by version from the catalog tables; compare with the resident copy in tests | | planned |
| 3.2 | Account indexes, built on first use and evictable; change filter | | planned |
| 3.3 | Startup without replaying `mo_tables` or `mo_columns` | | planned |
| 3.4 | One 640 MiB budget with metrics | | planned |
| **4** | **TN: schemas on demand** | | |
| 4.1 | Load a committed schema by version, with pins | | planned |
| 4.2 | Load before the ordered part of commit | | planned |
| **5** | **TN: nothing resident per table** (own design first) | | planned |
| **6** | **Acceptance** | | |
| 6.1 | Test tool, and a baseline of `main` at reduced scale | | in progress |
| 6.2 | Reduced-scale run after each phase | | planned |
| 6.3 | Full run: 10,000 accounts, 10M tables, 30M relations | | planned |

Update this table in every PR that belongs to the plan. A phase may be split further when it starts.

## Goal

Catalog metadata must **not be memory resident**. Memory follows the tables **in use**, and does not grow with the tables that exist.

The working target is **1,000,000 tables** of 10 columns each (int, float, string, json). 80% have a primary key: int, string, or composite such as (int, string) and (string, string). The [acceptance test](#acceptance-test) goes further: 10,000,000 tables with two secondary indexes each, so 30,000,000 relations, on one 64 GB machine.

`mo_database`, `mo_tables` and `mo_columns` are tables. They are already stored as objects, subscribed through logtail, and read through the file-service cache. The rest of the system should read them that way instead of keeping a second, complete, decoded copy on each node.

Requirements:

- **No change to the on-disk format.** Indexes exist only in memory.
- **No per-table state is permanent**, on the CN or the TN. Everything kept per table can be evicted and read again.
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

**A lookup that misses** does not wait for a large account to be indexed. By name, it is a primary-key read of `mo_tables`. By ID, it reads the ID column over the account's key range. The account index is then built in the background if the account stays in use.

#### Visibility and invalidation

- **Coverage.** An account index is complete for its account from the snapshot it was built at to the applied logtail timestamp. Within that range, presence and absence are authoritative. Outside it, or without an index, a lookup reads the catalog tables at the requested snapshot. Absence is never inferred from a cache miss.
- **Building** registers the account first, then reads at an applied snapshot. Logtail changes that arrive in between are queued for the account and applied before the index is published.
- **Logtail** updates the indexes of cached accounts and drops nothing silently: a change to any account, cached or not, also advances the change filter.
- **The change filter** is a fixed 4 MiB array of commit timestamps, indexed by a hash of (account, database, table). `HasNewerVersion` runs for every cached plan and relation, so it must not do I/O. It uses the account index if there is one, and the filter otherwise. A hash collision can only report a change that did not happen, which costs one reload.
- **Definitions cannot become stale.** A definition belongs to one version, identified by table ID and commit timestamp, and never changes. DDL creates a new version. A load that races with DDL still produces the definition of the version it was asked for.
- **Loading** checks the ID and version of the row it reads. A mismatch or a missing row is an error, never "table does not exist". Concurrent loads of one version are shared, and no catalog lock is held during I/O.
- **Publication.** Logtail applies changes under the existing catalog write guard and readiness rules. Statistics are published only if the table version is still current, as `WithTableVersion` ensures today.
- **Reconnect** drops all account indexes and resets the filter to the new start timestamp, so everything older is checked again.
- **Definitions of the catalog tables** are built in and always resident, so a load never needs itself.

#### Startup

Startup reads no catalog rows. It subscribes to the catalog tables, which brings their object lists and recent changes, and then serves lookups from storage. A first connection does not wait for anything that grows with the number of tables.

#### Names and IDs

Lookup by ID currently walks every table of the account while holding the catalog tree's read lock. With 1M tables this takes 34 ms (p50). Phase 2 fixes this first, on the current structure. Then binding resolves a name to an ID and version once, and later steps (compile, locks, operators, statistics, foreign keys, index tables) open by ID. DDL that must address a name, such as `CREATE` and `RENAME`, keeps doing so.

### TN: from smaller entries to none

The TN catalog holds more than the catalog tables do: uncommitted DDL, conflict state, and each table's object list. It is reduced in three phases. Phases 1 and 4 shrink an entry; only phase 5 removes it.

**Phase 1: do not allocate what is empty or shared.** Empty object lists share one immutable set of empty trees and create maps on first insert. Tombstone schemas are shared by (key type, block rows, object blocks).

**Phase 4: load schemas on demand.** `TableEntry` keeps the ID, name, version, timestamps and flags. Schemas move to a bounded cache.

- **Only the latest committed version can be evicted**, and only if its catalog rows are readable. Older versions stay in memory until catalog GC removes them, so no schema has to be rebuilt from history that compaction may have removed.
- **DDL loads first.** `ALTER` and `DROP` load and pin the version they replace, so a version is always in memory before it stops being the latest.
- **Versions restored from a checkpoint** carry a placeholder timestamp today. The entry records the snapshot that replay read, and loads use that snapshot or a later one.
- **Pins.** Transactions, flushes, merges and open readers hold a pin for as long as they use a schema. An uncommitted schema is always pinned. Eviction skips pinned schemas.
- **Failed loads** return an error to a transaction before it prepares, and make background work retry. They never look like a missing table.
- **Commit.** Schemas are loaded while the request is handled, before the transaction enters the ordered commit queue. Code after that point uses only pinned schemas and does no schema I/O.

**Phase 5: nothing resident for idle tables.** Even 1 KB per entry is 30 GB at 30M relations, so this phase is required. A table with no active transaction, no unflushed rows and no pending merge is dropped entirely, and rebuilt from checkpoint data when it is used. Restart does not replay idle tables.

This changes the code that walks all tables: checkpoint, GC, merge scheduling, storage usage and `SnapshotMeta` (about 0.9 KB per relation today). Each has to work from checkpoint data or from a set of active tables. The phase needs its own design, which must define which checkpoint a rebuild may use, how it interacts with checkpoint GC, and the TN memory budget.

### Memory contract

- **CN: 640 MiB in total**, for account indexes, definitions and the change filter. Nothing except the filter and the built-in definitions is permanent. The budget holds, for example, the indexes of 1,000 accounts with 3,000 relations each (about 340 MiB) and the encoded definitions of 1M tables (about 260 MiB).
- **What counts.** Account indexes, decoded and encoded definitions, pinned ones, and loads in progress. Shared objects count once. This is wider than the current setting, which counts only eligible decoded definitions. The option keeps its name, and phase 3.4 documents the change. As today, it is an accounting target, not an RSS limit.
- **When the budget is full of pinned definitions,** a load still succeeds for its caller but is not cached. The number of concurrent loads stays bounded. A definition above the size limit (1/32 of the budget, at most 16 MiB) is handled the same way.
- **TN** still grows with the number of tables until phase 5: about 5 KB per table after phase 1, and at most 1 KB after phase 4. After phase 5 it has a fixed budget.

### Not part of this work

The two preallocated buffers (187 MiB and 92 MiB) do not scale with tables and deserve a separate small fix. Go heap settings are unchanged.

## Exit criteria

Component numbers are at 1M tables of the target shape. Every PR reports before/after numbers from the same benchmark.

| Phase | Criterion |
| --- | --- |
| 1 | TN about 5 KB per empty table. Measured: 5,150 B, from 9,254 B. |
| 2 | Lookup by ID within 10 µs p99 when cached, independent of table count. Statement execution opens tables by ID. |
| 3 | CN catalog memory within 640 MiB, and unchanged when idle tables are added. First connection and first query within 0.5 s. Cold open at most 10 ms p50 and 50 ms p99 from local disk cache; object storage reported separately. Hot open no more than 5% slower than `main`. |
| 4 | TN at most 1 KB per empty table. No schema I/O in the ordered part of commit. |
| 5 | TN memory unchanged when idle tables are added. |
| 6 | The acceptance test passes at full scale. |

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
- Live heap and peak RSS of the TN and each CN, before and after.
- Creation rate and restart time.

**Pass**

- No errors and no wrong results.
- Connect plus first query within 0.5 s p99, and the cold-open limits of phase 3.
- CN catalog memory within 640 MiB, and the whole cluster runs on one 64 GB machine.
- Warm latency and memory at full scale match a run with 1% of the accounts and the same sessions.

The tool takes every size as a flag. Until phase 5 the full scale does not fit, so each phase is measured at a reduced scale and compared with `main`. TPC-C and sysbench are also compared with `main`, to catch regressions with few tables.

## Risks

- **A working set larger than the budget** reloads repeatedly. Hit, miss, load-latency and uncached-load metrics are part of phase 3.
- **Two copies must agree.** Phase 3.1 compares loaded definitions with resident ones in tests before 3.2 removes the resident copy.
- **Recursion.** Loading a definition runs a query that opens catalog tables. A test must cover a cold start with no cached definitions.
- **Dropping a large database** loads the schema of each table on the TN. Phase 4 must measure this.
- **Tables with data.** Object entries add to TN memory and are only addressed by phase 5. With one data object per table, the TN needs 6,785 B per table after phase 1, from 10,369 B.
- **Structures outside the catalog** may also grow with the number of tables, such as statistics, merge scheduling and account caches. The acceptance test is meant to find them.

## Decisions

1. Catalog metadata is not memory resident. No index or directory of all tables is kept in memory.
2. The CN budget is 640 MiB.
3. Lookup by ID is the normal path. Its index is in memory only, per account and evictable; there is no new index table and no catalog upgrade.
4. A slower first open is acceptable within the limits above. No accounts are preloaded.
