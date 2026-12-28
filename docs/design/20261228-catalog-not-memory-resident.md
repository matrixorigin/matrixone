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
| **3** | **CN: definitions on demand** | | |
| 3.1 | Load a definition by version from the catalog tables; compare with the resident copy in tests | | planned |
| 3.2 | Compact directory replaces resident headers and text | | planned |
| 3.3 | Startup builds only the directory; no `mo_columns` replay | | planned |
| 3.4 | One 640 MiB budget with metrics | | planned |
| **4** | **TN: schemas on demand** | | |
| 4.1 | Load a committed schema by version, with pins | | planned |
| 4.2 | Load before the ordered part of commit | | planned |
| 4.3 | Restart without replaying all of `mo_columns` | | planned |
| **5** | **TN: evict idle tables** (own design first) | | planned |
| **6** | **1M tables end to end** | | planned |

Update this table in every PR that belongs to the plan. A phase may be split further when it starts.

## Goal

Run **1,000,000 tables** of 10 columns each (int, float, string, json). 80% have a primary key: int, string, or composite such as (int, string) and (string, string). Memory for table definitions must follow the tables **in use**, not the tables that exist.

`mo_database`, `mo_tables` and `mo_columns` are tables. They are already stored as objects, subscribed through logtail, and read through the file-service cache. The rest of the system should read them that way instead of keeping a second, complete, decoded copy on each node.

Requirements:

- **No change to the on-disk format.** Indexes exist only in memory.
- **CN:** at most 640 MiB for all catalog metadata at 1M tables.
- **Lookup by table ID is the normal path** and must be fast. A name is resolved to an ID once.
- **Cold:** with 1M tables, the first connection to a CN and its first query finish within 0.5 s. A slower first open of a table is acceptable.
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

`docs/design/20261215-catalog-cache-residency.md` chose to keep the full directory resident because writing the encoded images to local files saved only another 166 MiB. That comparison covered only the images. It left headers and text resident, and did not consider the TN. This design keeps a full directory, but a much smaller one, and reads everything else from the catalog tables. No new files are needed.

## Design

### CN: a complete directory and a cache of definitions

The CN separates two things that `CatalogCache` stores together today.

| | Directory | Definitions |
| --- | --- | --- |
| Holds | account, database, name, ID, version, owner, kind, flags, commit timestamp | columns, defaults, keys, constraints, text |
| Coverage | every table | tables in use |
| Lookup | by ID, and by (account, database, name) | by table version |
| Evictable | no | yes |

**The directory** is the in-memory index. It is complete, so "not in the directory" means "does not exist". A prototype that holds IDs, databases and names for 1M tables with 23-byte names takes 77 MiB, builds in 0.06 to 0.16 s from data already in memory, and answers a lookup in under 0.4 µs. With the remaining fields we expect at most 120 MiB.

**Definitions** have three states: decoded (hot), encoded (warm, about 270 bytes for the target shape, as in #34882), and not in memory (cold). A cold definition is read from `mo_tables` and `mo_columns` through the block cache. Both are keyed by (account, database, table), so this is a primary-key read plus a key-prefix read. `CREATE TABLE` text is not kept warm; only statements such as `SHOW CREATE TABLE` need it.

#### Visibility and invalidation

- **Coverage.** The directory serves snapshots from its start timestamp to the applied logtail timestamp, exactly as `CanServe` defines today. Within that range both presence and absence are authoritative. Outside it, lookups read the catalog tables at the requested snapshot, as they do now.
- **Versions.** The directory keeps live and deleted versions until catalog GC, with today's visibility rules. Lookup at a snapshot, `HasNewerVersion` and `WithTableVersion` need only directory fields. Their results do not depend on which definitions are in memory, and none of them does I/O.
- **Definitions cannot become stale.** A definition belongs to one version, identified by table ID and commit timestamp, and never changes. DDL adds a version to the directory; it does not modify a cached definition. A load that races with DDL still produces the correct definition for the version it was asked for.
- **Loading.** A load reads at a snapshot where its version is visible: the transaction's snapshot, or the applied timestamp for background work. It checks the ID and version of the row it reads. A mismatch or a missing row is an error, never "table does not exist". Concurrent loads of one version are shared, and no catalog lock is held during I/O.
- **Publication.** Logtail applies table and column rows under the existing catalog write guard and readiness rules. Statistics are published under `WithTableVersion`, as today.
- **Reconnect** builds a new directory. A load started for the old one may finish for its caller but is not cached in the new one.
- **Definitions of the catalog tables** are built in and always resident, so a load never needs itself.

#### Startup

Startup reads only the directory columns of `mo_database` and `mo_tables`, never `mo_columns`. The build runs in the background. Until it covers a snapshot, a lookup by name is a primary-key read of `mo_tables`, and a lookup by ID filters its 8 MB ID column. A connection therefore does not wait for the build.

#### Names and IDs

Lookup by ID currently walks every table of the account while holding the catalog tree's read lock. With 1M tables this takes 34 ms (p50). Phase 2 fixes this first, on the current structure. Then binding resolves a name to an ID and version once, and later steps (compile, locks, operators, statistics, foreign keys, index tables) open by ID. DDL that must address a name, such as `CREATE` and `RENAME`, keeps doing so.

### TN: small entries, schemas on demand

The TN catalog holds more than the catalog tables do: uncommitted DDL, conflict state, and each table's object list. It is reduced in three phases.

**Phase 1: do not allocate what is empty or shared.** Empty object lists share one immutable set of empty trees and create maps on first insert. Tombstone schemas are shared by (key type, block rows, object blocks).

**Phase 4: load schemas on demand.** `TableEntry` keeps the ID, name, version, timestamps and flags. Schemas move to a bounded cache.

- **Only the latest committed version can be evicted**, and only if its catalog rows are readable. Older versions stay in memory until catalog GC removes them, so no schema has to be rebuilt from history that compaction may have removed.
- **DDL loads first.** `ALTER` and `DROP` load and pin the version they replace, so a version is always in memory before it stops being the latest.
- **Versions restored from a checkpoint** carry a placeholder timestamp today. The entry records the snapshot that replay read, and loads use that snapshot or a later one.
- **Pins.** Transactions, flushes, merges and open readers hold a pin for as long as they use a schema. An uncommitted schema is always pinned. Eviction skips pinned schemas.
- **Failed loads** return an error to a transaction before it prepares, and make background work retry. They never look like a missing table.
- **Commit.** Schemas are loaded while the request is handled, before the transaction enters the ordered commit queue. Code after that point uses only pinned schemas and does no schema I/O.

**Phase 5: evict idle tables.** A table with no active transaction, no unflushed rows and no pending merge could drop its object list and derived state, and rebuild them from checkpoint data. This changes the code that walks all tables (checkpoint, GC, merge, storage usage), and needs its own design. That design must define which checkpoint a rebuild may use and how it interacts with checkpoint GC.

### Memory contract

- **CN: 640 MiB in total.** The directory is counted first and is not evictable. Definitions get the rest: at least 520 MiB at 1M tables, or about 540 bytes per table. That is enough to keep the encoded definitions of the target shape for all tables, or fewer when many are decoded. The directory grows linearly, and we accept that; it is reported separately from definitions.
- **What counts.** Decoded and encoded definitions, pinned ones, and loads in progress. Shared objects count once. This is wider than the current setting, which counts only eligible decoded definitions. The option keeps its name, and phase 3.4 documents the change. As today, it is an accounting target, not an RSS limit.
- **When the budget is full of pinned definitions,** a load still succeeds for its caller but is not cached. The number of concurrent loads stays bounded. A definition above the size limit (1/32 of the budget, at most 16 MiB) is handled the same way.
- **TN** has a linear floor for its entries until phase 5: about 5 KB per table after phase 1, and at most 1 KB after phase 4.

### Not part of this work

The two preallocated buffers (187 MiB and 92 MiB) do not scale with tables and deserve a separate small fix. Go heap settings are unchanged.

## Exit criteria

All at 1M tables of the target shape. Every PR reports before/after numbers from the same benchmark.

| Phase | Criterion |
| --- | --- |
| 1 | TN about 5 KB per empty table. Measured: 5,150 B, from 9,254 B. |
| 2 | Lookup by ID within 10 µs p99, independent of table count. Statement execution opens tables by ID. |
| 3 | CN catalog heap within 640 MiB. First connection and first query within 0.5 s. Cold open at most 10 ms p50 and 50 ms p99 from local disk cache; object storage reported separately. Hot open no more than 5% slower than `main`. |
| 4 | TN at most 1 KB per empty table. No schema I/O in the ordered part of commit. |
| 5 | Set by its own design. |
| 6 | See below. |

Phase 6 creates 1M tables with rows through SQL and reports, for CN and TN: RSS, live heap, restart time, DDL rate, first-open and warm-open latency, and TPC-C and sysbench against `main`. While some sessions open cold tables, it also measures the latency of sessions that use only hot ones.

## Risks

- **A working set larger than the budget** reloads repeatedly. Hit, miss, load-latency and uncached-load metrics are part of phase 3.
- **Two copies must agree.** Phase 3.1 compares loaded definitions with resident ones in tests before 3.2 removes the resident copy.
- **Recursion.** Loading a definition runs a query that opens catalog tables. A test must cover a cold start with no cached definitions.
- **Dropping a large database** loads the schema of each table on the TN. Phase 4 must measure this.
- **Tables with data.** Object entries add to TN memory and are only addressed by phase 5. With one data object per table, the TN needs 6,785 B per table after phase 1, from 10,369 B.

## Decisions

1. The CN budget is 640 MiB for 1M tables, including the directory.
2. Lookup by ID is the normal path. Its index is in memory only; there is no new index table and no catalog upgrade.
3. A slower first open is acceptable within the limits above. No accounts are preloaded.
