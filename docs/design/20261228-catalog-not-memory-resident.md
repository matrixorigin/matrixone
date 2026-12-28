# Catalog metadata should not be memory resident

Issue: [#36589](https://github.com/matrixorigin/matrixone/issues/36589). Related: #32426, #32948, #34882.

## Goal

Run **1,000,000 tables** of 10 columns each (int, float, string, json). 80% have a primary key: int, string, or composite such as (int, string) and (string, string). Memory for catalog metadata must follow the number of tables **in use**, not the number of tables that exist.

`mo_database`, `mo_tables` and `mo_columns` are tables. They are already stored as objects, subscribed through logtail, and read through the file-service cache. The rest of the system should read them that way instead of keeping a second, complete, decoded copy on each node.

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

`docs/design/20261215-catalog-cache-residency.md` chose to keep the full directory resident because writing the encoded images to local files saved only another 166 MiB. That comparison covered only the images. It left headers and text resident, and did not consider the TN. This design replaces that decision: no new files are needed, because the catalog tables already hold the data.

## Design

### CN: a bounded cache over the catalog tables

`CatalogCache` becomes a real cache. An absent entry means *unknown*, not *does not exist*.

- **Miss path.** Read `mo_database`, `mo_tables` and `mo_columns` at the transaction snapshot. `loadTableFromStorage`, `loadDatabaseFromStorage` and `loadNameByIdFromStorage` do this today for snapshots older than the cache. They become the normal path. Both catalog tables are keyed by (account, database, table), so a name lookup is a primary-key point read plus a key-prefix read through the ordinary block cache.
- **Entries.** An entry holds one table version with the interval in which it is known to be valid. Confirmed absence is cached the same way, so repeated `IF EXISTS` checks stay cheap. One budget covers headers, text and definitions. #34882's CLOCK eviction is reused; its encoded images are then unnecessary.
- **Concurrent misses** for one table share a load. A load does not hold the cache lock.
- **Logtail** no longer inserts every table. It closes the validity interval of entries that are cached and advances a change watermark.
- **Change detection.** `HasNewerVersion` runs on hot paths (cached relations and plans) and must not do I/O. It uses a fixed-size array of timestamps indexed by a hash of (account, database, table), about 4 MiB. This is the existing per-account watermark at finer granularity. A collision causes an extra lookup, never a missed change.
- **Startup** no longer runs three full catalog scans. The CN is ready once the catalog tables' logtail is subscribed.
- **Always resident:** the definitions of the catalog tables themselves. Otherwise a miss would need itself.

A load that races with DDL must not publish a stale entry. The loader records the watermark before reading and publishes an open-ended interval only if it has not moved. Otherwise the result serves only the requesting snapshot.

Lookup by table ID has no index in `mo_tables`. At 1M tables the filter reads an 8 MB column. We cache ID-to-name entries, measure the miss, and add a hidden index table only if the measurement requires it. That would be a catalog upgrade, so it is not assumed here.

### TN: small entries, schemas on demand

The TN catalog holds more than the catalog tables do: uncommitted DDL, conflict state, and each table's object list. It is reduced in three steps.

1. **Do not allocate what is empty or shared.** Empty object lists share one immutable set of empty trees and create their maps on first insert. Tombstone schemas are shared by (key type, block rows, object blocks). There is no format or protocol change.
2. **Load schemas on demand.** `TableEntry` keeps the ID, name, version, timestamps and flags. The committed schema moves to a bounded cache that reads `mo_tables` and `mo_columns` at the version's commit timestamp, using the row decoder that restart replay already has. A schema stays pinned while it is uncommitted, used by a transaction, flush or merge, or not yet in a readable catalog block. The catalog tables' own schemas are always resident.
3. **Evict idle tables.** A table with no active transaction, no unflushed rows and no pending merge can drop its object list and derived state, and rebuild them from checkpoint data. `RecurLoop` users (checkpoint, GC, merge, storage usage) must change from walking all tables to walking changed or relevant ones. This step needs its own design after step 2 is measured.

### Not part of this work

The two preallocated buffers (187 MiB and 92 MiB) do not scale with tables and deserve a separate small fix. Go heap settings are unchanged.

## Delivery

Each item is a separate PR with before/after numbers from the same benchmark.

| Phase | Change | Exit criterion at 1M empty tables |
| --- | --- | --- |
| 1 | TN: lazy object lists, shared tombstone schemas | TN about 5 KB per table (measured: 5,150 B, from 9,254 B) |
| 2 | CN: change watermark; miss path used for current snapshots, tested with a tiny budget | no change in results across BVT |
| 3 | CN: remove full replay and resident headers | CN catalog heap within its budget, independent of table count |
| 4 | TN: schemas on demand | TN at most 1 KB per table |
| 5 | TN: idle table eviction (own design) | TN catalog heap within a budget |
| 6 | End-to-end run with 1M tables | see below |

The final run creates 1M tables with rows through SQL and reports, for CN and TN: RSS, live heap, restart time, DDL rate, first-open and warm-open latency, and TPC-C and sysbench against `main`. Phases 1 to 4 also run the repository's existing tests under `-race` where they touch concurrency.

## Risks

- **First open of a cold table costs reads** instead of a memory lookup. Tenant-wide scans over `information_schema` already read the catalog tables and are not affected. Workloads that touch more tables than the budget holds will reload repeatedly; hit, miss and load-latency metrics are required in phase 2.
- **Stale or missing entries.** Treating *unknown* as *absent* would report an existing table as missing. Phase 2 therefore runs both paths and compares them in tests before phase 3 removes the resident copy.
- **Recursion.** Loading a definition runs a query that opens catalog tables. Pinning those definitions prevents a cycle, and a test must cover a cold start with an empty cache.
- **TN reads during commit.** A schema miss on the commit path could stall the commit queue. Schemas must be loaded before a transaction enters the ordered part of commit.
- **Tables with data.** The figures above are for empty tables. Object entries add to TN memory and are only addressed by phase 5. With one data object per table, the TN needs 6,785 B per table after phase 1, from 10,369 B.

## Questions for reviewers

1. Is a CN budget of 640 MiB, now covering everything in the catalog cache, still the right default?
2. Should lookup by table ID get a hidden index from the start?
3. Is slower first open acceptable for all tenants, or should some accounts be preloaded?
