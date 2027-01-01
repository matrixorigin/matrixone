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
| 2.3 | Resolve a name once, when binding; use the ID afterwards. Not needed: both lookups take the same time | #36946 | closed |
| **3** | **CN: nothing resident per table** | | |
| 3.1 | Load an account when it is first used, and evict it; compare with a cache of the whole catalog in tests | #36612 | merged |
| 3.2 | Accounts with many tables load each table when it is first used | #36632 | merged |
| 3.3 | Startup without replaying `mo_tables` or `mo_columns` | #36612 | merged |
| 3.4 | One 640 MiB budget with metrics | #36933 | merged |
| 3.5 | The table statistics job does not load accounts that nobody uses | #36624 | merged |
| 3.6 | A login subscribes the tables that it reads in parallel | #36624 | merged |
| 3.7 | Count the tables of an account before reading them | #37000 | merged |
| 3.8 | `SHOW TABLES`, `SHOW COLUMNS` and similar queries read only the rows of their account | #37003 | merged |
| **4** | **TN: tables on demand** | | |
| 4.1 | Detailed design | #36633 | merged |
| 4.2 | Work that walks all tables stops doing so | | |
| 4.2.1 | Incremental checkpoints visit the changed tables; the global checkpoint merges earlier ones | #36634 | merged |
| 4.2.2 | Disk GC looks up only the tables whose files it checks; smaller index of checkpoints | #36639 | merged |
| 4.3 | Load a table when it is opened | | |
| 4.3.1 | Load one table from the system tables and the checkpoints; compare with the resident one in tests | #36640 | merged |
| 4.3.2 | `OpenTable` and pins: requests and logtail subscriptions open their tables, transactions pin them | #36643 | merged |
| 4.3.3 | Find a table by ID alone through the logical ID index, also in `mo_catalog` | #36645 | merged |
| 4.4 | Unload by cache replacement | | |
| 4.4.1 | Checkpoints, disk GC and backup handle tables that are not open | #36647 | merged |
| 4.4.2 | Unload tables with a budget; the merge scheduler follows | #36660 | merged |
| 4.4.3 | Unload databases | #36929 | merged |
| 4.5 | Restart without loading tables | #36929 | merged |
| 4.6 | Disk GC keeps no entry for each live table, and does not write them | #36929 | merged |
| 4.7 | The storage usage cache keeps no entry for each live table | #36929 | merged |
| 4.8 | Close tables that no CN subscribes to; a subscription does not open a table without new changes | #37000 | merged |
| 4.9 | Found with 1M tables | | |
| 4.9.1 | The merge scheduler does not wait for itself, and does not pause with low memory | #37000 | merged |
| 4.9.2 | Merge large objects that a flush wrote, also those of the catalog tables | #36990 | merged |
| 4.9.3 | A full subscription queue does not stop a CN for a second | #36992 | merged |
| 4.9.4 | A CN spreads the unsubscriptions of a sweep over time | #37000 | merged |
| 4.9.5 | A CN asks once for a table that was dropped | #37000 | merged |
| 4.9.6 | Create tables faster: the duplicate check copies no key columns, and background tasks look only at tasks of their table | #37039 | merged |
| **5** | **Acceptance** | | |
| 5.1 | Test tool, and a baseline of `main` at reduced scale | #36614 | merged |
| 5.2 | Short stress run after each phase, and the reduced-scale load at two numbers of accounts | | in progress |
| 5.3 | Full run: 10,000 accounts, 10M tables, 31M relations | #37078, #37103 | done; not met: SQL ready within 1 s of a restart (7.7). Cold opens met their limit in the last four of five runs |
| 5.4 | GC stress test: several CNs, DDL, clones, snapshots, PITRs, restores and restarts, for many rounds | | done |
| **6** | **SQL ready within 1 s of a restart, and memory that grew with use** (before 5.3) | | |
| 6.1 | Services that wait at startup retry 50 ms after a failed check, instead of 1 s | #36610 | merged |
| 6.2 | Replay of a log with many changed tables; a CN notices at once that logtail is ready | #36936 | merged |
| 6.3 | A proxy accepts connections at once after a clean restart, instead of up to 30 s later | #36935 | merged |
| 6.5 | The lock service forgets tables that nobody locks | #36937 | merged |
| 6.6 | The tables that a CN uses have a memory budget; the statistics job keeps no table | #36946 | merged |
| 6.7 | A restart reads only what it needs: 2.5 s with 1M tables | #37003 | merged |
| 6.8 | The lock service keeps nothing for an account without locks | #37052 | merged |
| 6.9 | A CN forgets the counters of idle tables without a primary key | #37052 | merged |
| 6.10 | TN: opening a table finds its rows in memory with the primary key index, not with a scan of all catalog blocks in memory | #37052 | merged |
| 6.11 | A restart does not search the last checkpoint for tables that the log creates | #37052 | merged |
| 6.12 | The table statistics job opens tables in the order of the catalog, so the TN reads each catalog block once | #37052 | merged |
| 6.13 | TN: a database frees the maps of its tables when the tables are unloaded | #37052 | merged |
| **7** | **Open questions on memory** (after the acceptance test) | | |
| 7.1 | TN (was 6.4): the resident memory is about four times the live heap. Done: opening a table leaves out objects that were dropped before the last catalog GC, and objects on disk use less memory. Peak of the full run: 4.9 to 5.2 GiB instead of 5.9 to 6.7. The pools of idle vectors keep up to 144 MB instead of 1.1 GB. The free memory in libc stays: all ways to return it can make queries slower | #37078, #37103 | in review |
| 7.2 | CN: the resident memory is about three times the live heap. Done: the parts are known. The live heap did not grow in the first hour of the full load | #37103 | in review |
| 7.3 | Small objects: fragmentation of the heap, and 23% of the CPU of a busy CN for garbage collection. Done: planning a statement makes 28% fewer allocations | #37103 | in progress |
| 7.4 | TN: a load that fills many small tables is faster than the flush of their rows. Done: small flushes have their own workers, and the flush after such a load takes 6 instead of 15.5 minutes. Open: the peak memory during the load is the same | #37103 | in review |
| 7.5 | CN: the counter of a visible `AUTO_INCREMENT` column stayed, 895 bytes per table that the CN created or inserted into. Now only its reserved values stay after 10 minutes without a use, 151 bytes. The next insert goes on with them, so there is no gap | #37103 | in review |
| 7.6 | A scan of the tables of all accounts uses all cores if the catalog is large. `SHOW ACCOUNTS` with 31M relations: 9 s instead of 38 s, so the storage usage job stays within its minute | #37078 | merged |
| 7.7 | SQL ready within 1 s of a restart, with 31M relations. Done: opening a table reads only the catalog columns that the TN uses, a restart applies the log without the queues of the commit pipeline and with far fewer copies, tables that are opened one after the other share the blocks they read, and a CN waits two minutes for the TN instead of 30 s. Open: the limit is not met if the log is long | #37103 | in progress |
| 7.8 | A cold open stays within its limit while the table statistics job opens changed tables. Done: the job works in small batches with pauses, the TN allocates nothing for catalog blocks that it skips (#37078), and a query does not wait until the job has read the checkpoints of another table | #37078, #37103 | in review |
| 7.9 | `SHOW ACCOUNTS`, which a job runs every minute, looked for old temporary tables in the names and `CREATE` statements of all tables. If there are none, it does not: 5.1 s instead of 8.2 s, and 47 instead of 115 s of CPU time | #37103 | in review |
| 7.10 | Files on disk: GC keeps up with the writes, and finishes its deletes after a restart (issue #37097). A global checkpoint is made at least every 30 minutes, a GC run scans all checkpoints, and a delete of many files syncs the directory once | #37098, #37103 | merged, rest in review |
| 7.11 | TN: the duplicate check of new catalog rows took half of the CPU time near the end of the load of 10M tables. It compared the keys with the range of an object, not of its blocks, so each new table was probed in the bloom filters of all blocks, and the false positives loaded blocks. Now it skips blocks by their zone maps | #37103 | in review |
| 7.12 | Bug in `main` and `4.2-dev`, found by the full run (issue #37138): a CN that subscribed to a table during a flush got neither the flushed rows nor the new objects, and read the table without them until the next logtail | #37139, #37141 | merged in `main`, 4.2-dev in review |
| 7.13 | Stalls of up to 3 s for hundreds of statements. The jobs that read the whole catalog used all cores since 7.6; now they use 2. The statistics job read the definitions of all changed tables while it held the lock that `SHOW ACCOUNTS` needs, 264 s after the full load; now it reads them in parts, without the lock. After a global checkpoint, all opens of tables waited until the TN had read its index of tables; now the TN has it in the cache before | #37103 | in review |

Update this table in every PR that belongs to the plan. After each phase, run a short stress test. Bugs that it finds are fixed in `main` and in `4.2-dev`. A phase may be split further when it starts.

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

The catalog tables are the authority. The CN caches accounts, and all of them can be evicted. How an account is loaded depends on its size:

| | Up to 1,024 tables | More tables: a *partial* account |
| --- | --- | --- |
| Loaded on first use | the databases, and all tables with their definitions | the databases, and the tables in `mo_catalog` |
| Any other table | is already there | is loaded when it is first used, by name or by ID |
| A name that is not in the cache | does not exist | is not known, and is read from storage |
| Index tables count | yes | yes |

The limit of 1,024 tables is measured. Connecting to an account for the first time and running one query takes 32 to 38 ms in a partial account, whatever its size. If all tables are loaded, it takes 34 ms with 60 relations, 39 ms with 1,000, 57 to 69 ms with 3,000 and 128 to 134 ms with 9,000. In return, the first use of each table in a partial account takes about 1 ms longer.

An earlier version of this document had a compact index of all tables of an account, and separate definitions. That needs two kinds of cache entries with their own rules, and an account with 1M tables would still have to be read before its first query. Loading single tables needs one more rule, and its cost does not depend on the size of the account.

A design that keeps even a compact entry for every table does not meet the goal: 30M relations need about 3.4 GB.

**Why the account is the unit.** `mo_tables` is sorted by (account, database, name), so one account is a contiguous key range. An account with 3,000 relations occupies one or two blocks. Every existing lookup by ID already passes the account, so no global ID index is needed. In a prototype, an index over 1M tables builds in 0.06 to 0.16 s from data already in memory, and answers a lookup in under 0.4 µs.

**A lookup that misses** in a partial account reads that table only. By name, this is a primary-key read of `mo_tables` and a read of its columns, in parallel. By ID, it first finds the name. Names that do not exist are not cached.

#### Visibility and invalidation

- **Coverage.** An account is complete from the snapshot it was read at to the applied logtail timestamp. Within that range, presence and absence are authoritative. Outside it, a lookup reads the catalog tables at the requested snapshot. The same holds for each table of a partial account, from the snapshot at which that table was read.
- **Loading** an account registers it first, then reads at an applied snapshot. Logtail changes that arrive in between are queued and applied before the account is published. A single table is read again if it changed in between. Concurrent loads are shared, and no catalog lock is held during I/O.
- **Logtail** updates the cached accounts. A partial account also gets every new version of its tables, used or not. A change to any account, cached or not, advances the change filter.
- **The change filter** is a fixed array of 4,096 commit timestamps, indexed by account. `HasNewerVersion` runs for every cached plan and relation, so it must not do I/O. It uses the cached table if there is one, and the filter otherwise. A collision, or a change to another table of a partial account, can only report a change that did not happen, which costs one reload.
- **Publication.** Logtail applies changes under the existing catalog write guard and readiness rules. Statistics are published only if the table version is still current, as `WithTableVersion` ensures today.
- **Reconnect** drops all accounts and resets the filter to the new start timestamp, so everything older is checked again.
- **Definitions of the catalog tables** are built in and always resident, so a load never needs itself.

#### Startup

Startup reads no catalog rows. It subscribes to the catalog tables, which brings their object lists and recent changes, and then serves lookups from storage. A first connection does not wait for anything that grows with the number of tables.

#### Names and IDs

Lookup by ID currently walks every table of the account while holding the catalog tree's read lock. With 1M tables this takes 34 ms (p50). Phase 2 fixes this first, on the current structure. Then binding resolves a name to an ID and version once, and later steps (compile, locks, operators, statistics, foreign keys, index tables) open by ID. DDL that must address a name, such as `CREATE` and `RENAME`, keeps doing so.

The last step, 2.3, turned out not to be needed. Within a transaction, a table that was opened once is found in the cache of the transaction, so a statement searches the catalog by name at most once per table. That search takes as long as one by ID: 0.21 and 0.22 µs with 1,000 tables, 0.62 and 0.66 µs with 100,000 (`BenchmarkGetTableByID`). An ID kept for longer could also be stale after a DDL.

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

#### Detailed design (item 4.1)

**Terms.** A table is *open* when its `TableEntry` is in the TN catalog. It is *clean* when everything in the entry is also in finished checkpoints, and *dirty* otherwise. Only clean tables without pins can be unloaded.

**1. Opening a table.** `Catalog.OpenTable(ctx, db, account, name, id, snapshot)` returns the entry with a pin. If the table is not open, it loads it:

1. Take a *checkpoint view*: the latest global checkpoint and all incremental ones after it. If checkpoint GC deletes one of their files during the load, the load starts again with a new view.
2. Read the schema. If the name is known, this is a primary-key read of `mo_tables` and a range read of `mo_columns`. If only the ID is known, or the table was renamed, `mo_tables_logical_id_index` gives the primary key. The index does not have a table whose ID was changed by an `ALTER TABLE` that copies it, or that is older than the index. For such a table the load reads the rows of the database in `mo_tables`, which are next to each other. `mo_catalog` has tables of all accounts, so there the load reads the ID column of `mo_tables`.
3. Read the object lists. Rows in a checkpoint are sorted by (table ID, type, object ID), and its metadata has the range of each table, so this reads a few blocks per checkpoint.
4. Build the entry, and publish it if no other load did so first.

Steps 2 and 3 use one snapshot, the *load snapshot*. No state can be missed in between: a table that changed after the checkpoint view was taken had to be opened for the change, and concurrent opens of one table share one load.

A load belongs to the catalog, not to the caller that started it, because others can wait for the same load. A canceled caller stops waiting and gets the cause of its cancellation; the load goes on. When the TN closes, `StopLoading` cancels all loads and waits for them before it stops anything that they use. Callers then get `ErrCatalogClosed`.

The catalog tables themselves are always open, so a load never needs itself.

**Schema versions of a loaded table.** Today an entry has a chain with every schema version since the last restart, and three kinds of readers use it. A loaded entry has one version, the one visible at the load snapshot. The load snapshot is the entry's *floor*. The entry has all versions from the floor on: a later DDL has to open the table, and adds to the chain. An entry never answers for a time before its floor.

| Reader | What it asks for | How a loaded table answers |
| --- | --- | --- |
| Transaction (`GetVisibleSchema`, name and drop checks) | the version at its snapshot, plus its own DDL | From the chain if the snapshot is not before the floor. Otherwise `OpenTable` reads the version number from `mo_tables` at that snapshot, before the transaction enters the ordered commit queue. Every change of a schema increments the number. If it is the same, there was no change in between, and the floor moves down to the snapshot. If not, the transaction fails with the same retryable error as for a changed definition |
| Prepare (`GetAppendSchemaAtPrepare`) | the newest version at the prepare timestamp, waiting for earlier prepares | From the chain. The pin is taken before the prepare timestamp is assigned, so the load snapshot is before it, and every version after the load snapshot is in the chain |
| Log replay (the same call) | the version at a prepare timestamp in the past | Replay loads the table as of the checkpoint from which it starts, and applies the DDL in the log in order |
| Flush and logtail of rows in memory (`GetVersionSchema`) | the version with a given number, for rows written under it | From the chain. A table with unflushed rows is dirty and is not unloaded, so the versions of its rows stay. The same is true while a logtail reader has a pin |
| Flush of tombstones, merge, inspection (`GetLastestSchema`) | the newest version | From the chain |
| Snapshot reads, PITR, `table_changes`, CDC | the version at an old snapshot | Not the TN: a CN reads the catalog tables at the snapshot. Nothing changes |

`GetVersionSchema` for a number that is not in the chain keeps returning nothing, which callers report as an error. It must not fall back to the newest version. The tests of 4.3 compare all these calls on a loaded and on a resident entry, for snapshots before, at and after the floor.

**Subscriptions of tables that are not open** (4.8). A subscription needs three things from the TN: the checkpoints, the changes since the last checkpoint, and the name, account and primary key column of the table. A table with changes that are not in a finished checkpoint is always open. So a table that is not open needs only the checkpoints. The CN knows the rest from its catalog cache. It sends it with the request and sets `described` in `TableID`, and the TN answers without loading the table. A CN of an older version does not set it, and the TN opens the table as before. So does the TN for a CN whose cache does not have the table.

**2. Where tables are opened.** `Handle.handleRequests` runs before the transaction enters the ordered commit queue. Each request opens its table there. The transaction takes its own pin when it first uses a table, and keeps it until the transaction manager forgets it. Read-only transactions do the same. Later code (`txnDB`, conflict checks, `PrepareCommit`, `ApplyCommit`) finds the entry in memory. A lookup that misses there is a bug and returns an error. A logtail subscription opens the table and keeps the pin until its response is sent.

Flush and checkpoint work on dirty tables, which are always open. A merge starts from an open table, and its transaction has the pin. `CREATE TABLE` and renames with the name of a table that is not open fail when they write to `mo_tables`, because its primary key has the name.

Code that asks if a table still exists uses a `TableLookup` (4.4.1): the open entry, or else the IDs in `mo_tables`. It reads them once for each global checkpoint or GC run, and only if a table is not open. They are in a compressed bitmap, about 4 MB for 30M IDs without large gaps. If they cannot be read, the work fails and no file is deleted. A backup writes a file from the open tables, so nothing is unloaded meanwhile.

**3. Clean and dirty.** The logtail already has the tables that each transaction changed. To unload tables, the TN

1. clears the *used* mark of the candidates. `Unpin` sets it,
2. collects the tables that changed after the end of the last finished checkpoint, and
3. unloads the candidates that are not among them, have no pin, and are still not marked.

A transaction that commits a change has a pin until after its commit is in the logtail. So the change is seen in step 2, or the pin or the mark in step 3. No timestamp for each table is needed.

The flush for a checkpoint commits after the end of that checkpoint, and it changes the object list too. So a table is clean after the next checkpoint.

A dropped table stays open until a global checkpoint no longer contains it. The number of such tables depends on the number of recent drops, not on the number of tables.

**4. Code that walks all tables.**

| Code | Today | After 4.2 |
| --- | --- | --- |
| Incremental checkpoint | visits every object of every table | visits the tables in the dirty tree of its time range |
| Global checkpoint | visits every object of every table | merges the previous global checkpoint and the incremental ones as sorted streams |
| Catalog GC (`GCByTS`) | walks everything | visits open tables only |
| Disk GC: does the table still exist? Which snapshots protect it? | maps of all tables, built for each run | looked up for the tables whose files are checked |
| Merge scheduler | registers every table at startup | has state for open tables only, see below (4.4) |
| Storage usage | walks databases and tables, and has an entry for each table with snapshot data | has one number for each account, see below (4.7) |
| Replay: `PreReplayWal`, `postReplayWal`, `ReplayTableRows` | walk every object | done per table when it is opened (4.5) |
| Inspection and debug commands | walk everything | keep walking, over open tables; a full walk reads the checkpoints |

**Streaming the global checkpoint.** The unit is a *run*: one data file of one checkpoint. A run is sorted by the encoded key (table ID, object type, object ID, deleted). A checkpoint with several files is several runs and is not sorted as a whole, so nothing may assume that. A run is read block by block, and the reader checks that keys do not go backwards.

A run is opened only when the merge reaches its first key, which is in the statistics of the file (the zone map of the sort key), and closed after its last row. The zone map may have only a prefix of the key; a prefix is not larger than the key, so a run is never opened too late.

The merge has a heap with the current key of each open run. It takes all rows of one object together; equal keys are ordered from the oldest checkpoint to the newest. It writes the object with its newest statistics, first the creation and then the deletion if there is one. It keeps the same rows as `GlobalCollector_V2`: it leaves out objects deleted before the version threshold or before the last catalog GC, and all objects of tables and databases dropped before it. A table that is neither open nor in `mo_tables` was dropped. The rows go through the same writer as today, so the file format, the order within files and the index of table ranges do not change.

The input must cover all time up to the new checkpoint: one global checkpoint, or the beginning of time, and all incremental ones after it without a gap. If there is a gap, an old checkpoint format, or keys out of order, the TN visits every table as before. That visit needs all tables open. So no table is unloaded while there is such a gap. After tables were unloaded, a failed merge is an error, and the old checkpoints and the log are kept.

Memory of one global checkpoint:

| Part | Bound |
| --- | --- |
| Input, open runs | one block (at most 8,192 rows, about 2 MB) for each run that is open at the same time, see below |
| Input, list of runs | the statistics of each file, about 200 bytes. A file has about 16 MB of rows, so 10 GB of rows are 640 files, or 128 kB |
| Output rows | the writer's buffer, which has a fixed size |
| IDs in `mo_tables` | a compressed bitmap, only if a table is not open. About 4 MB for 30M IDs without large gaps |
| Index of table ranges | **not constant**: one row of about 210 bytes for each combination of table, object type and output file |

Runs are open at the same time only if their key ranges overlap:

- The files of a global checkpoint that was written by a merge do not overlap, because the merge writes in key order. However many files it has, one is open at a time. This is the only input that grows with the catalog.
- The files of an incremental checkpoint, and of a global one written by visiting all tables, can overlap, because the writer sorts each file separately. All of them can be open at once. For incremental checkpoints, their number depends on the changes since the last global checkpoint, not on the catalog. The other case happens once after an upgrade or a fallback, and its cost does grow with the catalog: at worst 1 GB of rows, about 1M tables with a few objects each, are 64 open files, or 130 MB.

This cost is accepted, not bounded by a constant: a limit on open runs would need merges in several passes with temporary files, to save memory in a rare case, and only once. The log of each global checkpoint has the largest number of runs that were open, so that an unexpected value is seen.

The index is the only part that grows with the number of tables. The format has the whole index in one block, sorted by table ID, and readers find a table by searching that block. So the writer must have it complete in memory, and splitting it would change the format. It is needed only while the checkpoint is written: about 200 MB for 1M tables with data, more with indexes and tombstones. Most of a row is the statistics of the output file, which are the same for all tables in that file. Item 4.2.2 stores those bytes once for each file, which reduces a row to about 80 bytes. The block stays readable for existing code: the encoding of string columns has always allowed rows to share bytes. This is also needed for correctness at the size of the stress test: the offsets in such a column have 32 bits, and with one copy for each row, 30 million rows would exceed 4 GiB. The memory is allocated from the checkpoint allocator, and counted there, not in the budget for open tables.

Acceptance of the merge:

- For random histories (creates, deletes, drops of tables and databases, several global checkpoints, runs with several files), the merge and the visit of all tables produce the same rows in the same order.
- For each table, reading the merged checkpoint through its index gives the same objects as reading the other one.
- Restart from a merged checkpoint gives the same catalog.
- A gap, an old format and unsorted input are detected.
- One checkpoint with several files that do not overlap has one run open at a time.
- With checkpoints of several overlapping files, the number of open runs is not larger than the number of files that overlap, and the result is still the same.
- Memory for input is at most one block for each open run. For a fixed amount of changes between global checkpoints, it does not depend on the number of tables.
- A failed merge deletes the files that it wrote, and returns the original error.

**Merge scheduler.** Today it keeps a `todoSupporter` and a reference to the `TableEntry` for every table, until the table is dropped. The catalog becomes the only authority on which tables are open, and the scheduler follows it:

- *Registration.* When the catalog publishes an entry, it registers it with `OnCreateTableCommit`, as before. For each check, the scheduler pins the entry. If that fails, the table was unloaded, and the scheduler drops its state.
- *Release.* Unloading sends a message through the existing non-blocking notification path. The main loop then removes the queue item and the supporter, exactly as for a dropped table. The message has the entry, so a late one cannot remove the state of a table that was opened again.
- *Pending and outstanding work.* The scheduler marks an entry as *idle* when a check found nothing to merge and it has no running merge, no vacuum scan, no trigger and no pause for the table. A new object clears the mark. Only idle tables are unloaded. If the unloader finds a clean table that is not idle, it moves its check to the front of the queue. So no merge is lost because its table was unloaded.
- *What may be lost.* The time of the last merge and the current interval. A loaded table starts with the values that a table has after a restart.
- *Settings.* `mo_merge_settings` is the authority. Settings are applied when a table registers, from a map that has only tables with their own settings. A table that was paused by a user stays open, as pausing is not persistent today.
- *Budget.* The weight of an open table includes its scheduler state. There is no second cache and no second eviction policy.

- *Low memory.* The scheduler never stops its checks, because the unloader waits for them. It used to pause when little memory was left. Then nothing was unloaded, the memory stayed low, and a load of 1M tables ended with the TN killed. Now each merge acquires its memory, and only a merge that does not get it has to wait. A table whose merge waits for memory can be unloaded. Its next use registers it again.

A table that nobody opens is not checked for merges. That is right: its objects do not change, and it was checked before it was unloaded. A table that is not open after a restart may have a merge pending from before it. Its first use opens it on the TN, also a read, because the CN subscribes to its logtail. Then it is registered and checked. Until then, no one waits for the merge.

**State of disk GC (item 4.6), decided.** Disk GC does not keep, copy or write live tables. That list is too big for a big system.

- *In memory and in the table file*: only dropped tables that a snapshot or PITR may still need, and the few tables that hold snapshots, PITRs and ISCP state. The file format does not change.
- *Finding a dropped table*: a delete in `mo_tables` has the row ID of the old row. GC reads the table from there. The object still exists, because GC deletes no object that was dropped after its scan position. A delete with a later or simultaneous insert of the same ID is an ALTER.
- *Order of the rows*: a checkpoint has an appendable object only if it was created or dropped in its interval. So all rows of an object are read with the checkpoint in which it was created, also the later ones (#36765). A drop after the scan position is kept until GC reaches it. A new row can be read before the delete of the old one, so a live table can look dropped. The list of live tables corrects this before GC forgets anything.
- *Rows that are not flushed*: a file of deletes can have rows from after the end of the checkpoint. They can delete rows of an object that is newer than the checkpoint and has no file yet. This is only possible in the newest checkpoint, because the next one waits for the flush. So GC leaves the newest checkpoint to its next run.
- *Live tables*: a GC run reads `mo_tables` once, as of its scan position, and keeps a bitmap of the IDs and a map from database to account. A few tables need more: some in `mo_catalog`, and, in a database with a table-level PITR, those with a parent or with a logical ID that is not their own ID. The view is built from the checkpoints up to exactly the scan position, because the last global checkpoint can be newer. If it cannot be built, the run fails and deletes nothing.
- *Downgrade*: an older version takes a table that is not in the file as unprotected, and can delete files that a snapshot or PITR of a live table needs. So a downgrade past this phase is not safe for them.

*If one run is still too big*: GC can handle a part of the tables in each run, split by table ID, and the next part in the next run. This bounds memory and time of a run. It frees space later, and each part needs its own scan position. It becomes a phase of its own if the full-scale run (5.3) shows the need.

**State of the storage usage (item 4.7).** `SHOW ACCOUNTS` asks the TN for the size of the files that only snapshots and PITRs need. The size of live data comes from `mo_table_stats`.

- The TN has one number for each account with such files. GC adds them up again each time it merges checkpoints, and at the start.
- The merge of checkpoints in GC reads one block at a time. It had all rows in memory.
- An object can have several rows, in different files. The visitor of the global checkpoint merge (4.2.1) brings them together, so no list of object names is needed.
- If `mo_table_stats` has no size, the TN adds up the open tables of the account, as since 4.4. This is too small if tables are not open.

**5. Unloading.** Every 5 s, a background job adds up the estimated memory of all open tables: 5 KB for each, and 1 KB for each object. It selects clean tables that were not used since its last run, and

1. unloads all of them that no CN subscribes to, also below the budget. The logtail server has the list of subscriptions. A CN that needs the table again subscribes to it, which opens it.
2. if the rest exceeds the budget, unloads tables with a subscription as well, down to 90% of the budget.

A removed entry cannot be pinned again; who still has it opens the table again. Regular checkpoints make changed tables clean, so the job does not request one.

`latestKnownDMLPrepare` is the only value that is in no checkpoint. On unload it is merged into a fixed array of timestamps, indexed by a hash of the table ID. A load starts from that value. A collision can only make an `AUTO_INCREMENT` reset retry with a newer snapshot.

**6. Databases** (4.4.3) need about 1 KB each, and 100,000 databases would need about 100 MB. (That is without the maps of their tables. A Go map keeps its memory when entries are deleted, so each database kept about 20 KB for the 300 relations that it once had open. With 20M relations this was 650 MB, and the estimate of the TN did not count it. Now a database makes new maps when three quarters of its tables are unloaded, and the estimate counts them, 6.13.) A database follows the rules of tables: it has pins and a used mark, and the same job unloads it, after its last table. It is opened by its ID with a scan of the ID column of `mo_database` (13 blocks for 100,000 databases), or by its name with the primary key.

- A transaction pins the databases that it uses. An open table keeps its database in the catalog. A load of a table has its own pin, because it can go on after its callers gave up.
- A database is never altered, and its row has all that the entry has. So it does not need a finished checkpoint before it is unloaded.
- `CREATE DATABASE` with the name of a closed database fails on the primary key of `mo_database`.
- Work on many databases (global checkpoint, disk GC, list of changed tables) does not open them. It reads the IDs and accounts of all databases once.
- A restart replays all databases, and the job unloads them afterwards.

**7. Restart** (4.5). The start replays the object lists of the catalog tables, and all databases. Then it applies the log. The first change of a table opens it, as of the end of the last checkpoint. Loads start as soon as a transaction is read from the log, 32 at a time, while earlier transactions are applied. Only the goroutine that applies the log adds tables to the catalog, so the order stays that of the log. A table that the log creates is looked up too: the log is applied again after each restart, and the table can be in the checkpoint.

All tables are replayed as before if the checkpoints do not have the whole history (see "clean and dirty"), and on a TN in replay mode. That TN applies the log of another one for an unlimited time, while the other one deletes the checkpoint that the loads need. A TN that changes from write to replay mode does not apply a log yet. When it does, it must first open all tables.

**Order of work.** 4.2 is useful alone and changes no ownership: checkpoints and GC stop depending on resident tables. 4.3 adds `OpenTable` and pins with every table still resident, and compares a loaded table with the resident one in tests. 4.4 starts to unload. 4.5 removes the full load at startup.

### Memory contract

- **CN: 640 MiB in total**, for accounts, definitions and the change filter. Only the filter and the built-in definitions are permanent.
- **What counts.** Accounts with their databases and tables, and the definitions of the tables: decoded, encoded, and the few that stay decoded because they are too large or cannot be encoded. Definitions that an eviction dropped, but a query still uses, do not count. The option `memory-budget` in `[cn.Engine.catalog-schema-cache]` keeps its name. Before 3.4 it counted only accounts and decoded definitions, each with a fixed half. It is an accounting target, not an RSS limit.
- **Who gets it.** Decoded definitions have a target of 2/5 of the budget. Above it, the coldest ones are encoded and dropped. Accounts can use everything that is left. The cache unloads idle accounts whenever the sum is above the budget: after a load, when an account or its definitions grow, and when an account is released. An account that is being loaded counts from the moment its rows were read. At most 64 load at the same time.
- **The last account** stays loaded even if it is larger than the budget, because unloading it would only make each use load it again. This matters only for a budget that is too small for 1,024 tables: a partial account is unloaded like any other, and forgets the tables that were loaded.
- **Metrics** (`mo_catalog_cache_*`, row "Catalog Cache" of the memory dashboard): memory by type and the budget, number of accounts, account hits, load times of accounts and tables and decode times (their counts are the misses), evictions, and lookups that had to read storage because the cache cannot serve their snapshot.
- **When the budget is full of pinned definitions,** a load still succeeds for its caller but is not cached. The number of concurrent loads stays bounded. A definition above the size limit (1/32 of the budget, at most 16 MiB) is handled the same way.
- **TN: a fixed budget for open tables**, `open-tables-budget` with a default of 1 GiB, or about 150,000 tables with one data object each. Tables that cannot be unloaded yet may exceed it, until the next checkpoint. Until phase 4 the TN still grows with the number of tables, at about 5 KB each.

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

With 4.5, the first two steps are gone. The TN of the mini acceptance test is open after 2.7 s instead of 4.1 s, and a CN accepts SQL 2.3 s after the containers are up instead of 4.8 s. 2.1 s of this is the log: it has changes of 13,557 of the 169,000 relations, and each of them is opened.

Item 6.2 looked at the rest:

- *Order of the loads.* Tables were loaded in the order of the log, at most 100 transactions ahead. Most of the 32 workers waited for a block that another one was reading, and blocks were decoded again after they left the cache. Now the log is read ahead by up to 16,384 transactions or 64 MiB. A worker takes a range of tables that are next to each other in the system tables. A table that the log needs now is loaded at once.
- *Copies.* Reading the objects of one table from a checkpoint copied the whole block. It now uses the block in the cache. The CN does the same when it subscribes to a table.
- *CN.* It looked once per second if the logtail service is ready. Now every 20 ms.

| Restart of the mini acceptance test | Before | After |
| --- | ---: | ---: |
| TN open, log with changes of 13,557 tables (median of 3) | 2.6 s | 1.5 s |
| SQL ready after the containers are up, same log (median of 3) | 2.3 s | 1.1 s |
| TN open, log with changes of 11 tables (one run) | not measured | 0.41 s |
| SQL ready, same log (one run) | not measured | 0.52 s |

So a restart is within the target, unless very many tables changed since the last checkpoint. The time then depends on the changed tables, not on the tables that exist. With a cache of 2 GiB instead of 512 MiB, the TN opens in 1.3 s, so a larger cache is not the solution.

The worst case is a restart in the middle of a load that creates tables, because the log then has the changes of up to five minutes. With 9.5M relations, the log had 175,000 transactions and the TN needed 365 s. It looked for each new table in the last checkpoint, and a table that is not there costs the most to look for. The TN knows the largest table ID in the checkpoint, and now skips the search for larger ones (6.11). With 11.7M relations and 270,000 transactions in the log it took 86 s. A CN waits 30 s for the TN and then exits, as on `main`, so after such a restart something must start the CNs again.

These times are for connections to a CN. Clients use the proxy, and it took 5 to 30 s longer (6.3). It waited until HAKeeper gave up on its own previous process, because a proxy did not say when it closed. Then it did not know the CNs until its next refresh, up to 5 s later. Now a proxy withdraws when it closes, and looks for CNs when a connection has none: the first query through the proxy succeeds within 0.3 s after the containers are up, in 6 restarts. After a crash a new proxy still waits up to 30 s, because the old one could still be routing.

With 1M tables the same clean restart took 1.8 s, and more in some runs. Four steps grew with the number of tables or files, and none of them has to (6.7):

| Step, 1M tables, log with changes of 11 tables | Before | After |
| --- | ---: | ---: |
| Open the shared storage: it listed all 638,000 files, to check the format of one | 0.44 s | 0.01 s |
| Read the object lists of the system tables: it read those of all tables | 0.75 s | 0.14 s |
| Add 14,000 databases to a list that is sorted by ID, in another order | 0.24 s | 0.02 s |
| TN container started until TAE is open | 2.1 s | 0.95 s |
| Containers up until SQL is ready | 1.7, 1.8 s | 0.7, 1.0, 1.0, 1.1 s |

The first step is also needed on each CN. The time of the third grew with the square of the number of databases. Also, both CNs take the lock of the upgrade check when they start, and the one that came second waited a full second before it tried again. Now it tries again at once.

What remains is 0.4 s to read the log since the last checkpoint, 0.3 s to start the process, and 0.4 s for a CN to become ready.

After a crash under load it takes longer. All servers were killed at the end of the 1M run, when the log had 30,000 transactions with changes of 16,000 tables. The TN was open after 7 s. The CNs were ready 21 s later: a CN waits until the lease of its killed predecessor ends. `main` has the same wait, and it does not depend on the number of tables.

Item 6.1 was measured alone against `main`, with 6 restarts each. The time from the end of `open-tae` on the TN until a CN noticed it went from 432 ms (21 to 951) to 19 ms (3 to 37), median and range. 50 ms is the pause between two checks, not a limit: a check that itself is slow adds its own time.

**Applying the log** (7.7). The rows of a transaction were added to an object by a copy of the whole column whenever its bitmap of NULLs had no room for them, which is every 64 rows. Now the bitmap, the values and the strings grow in place, with room for more. A server was killed after it had created 64 accounts and then filled tables for about 100 s, with 45,259 transactions in the log. The same data was used for each restart, on a machine that ran another load:

| Time to apply the log | Runs |
| --- | ---: |
| Before | 18.9, 35.7 s |
| Fewer copies of the rows | 16.3, 26.1, 26.7, 27.4 s |
| No copies of columns | 6.7, 10.1, 11.1 s |

SQL was ready after 34 to 42 s in all runs, because a CN waits until the lease of its killed predecessor ends.

### TN memory overall (6.4, 6.5)

After phase 4, the mini acceptance test (1,000 accounts, 20,000 tables, 10 sessions) ends with a peak RSS of 2.7 GiB on the TN, for a live heap of 637 MiB:

| Part | Size | |
| --- | ---: | --- |
| Live Go heap | 637 MiB | open tables, log queues, network buffers, locks |
| Rest of the Go heap | about 640 MiB | partly filled spans, and garbage until the next collection |
| File cache | 520 MiB | its configured size |
| mpool | 163 MiB | mostly rows that are not flushed |
| Free memory in glibc malloc | about 600 MiB | see below |
| Binary | 110 MiB | |

- **glibc malloc.** 148,000 small objects that live long are spread over 27 arenas, and each keeps a page of 4 KiB. `malloc_trim` runs, but returns only pages that are completely free. With two arenas the peak was 2.0 GiB, with the jemalloc build 2.1 GiB (one run each). The CNs gain 300 to 700 MiB too. The effect on speed must be measured before a default changes.
- **Go heap.** The settings (`GOGC`) are unchanged so far.
- **Lock service.** The allocator on the TN keeps an entry for each table that was ever locked. This grows with the tables that were used, not with those in use (6.5).
- **Global checkpoint.** Its index needs about 80 bytes for each table while it is written: 2.4 GB for 30M tables.

The estimate for the full run is 4 to 6 GiB, and the index in addition while a global checkpoint is written. Phase 5.2 runs the same load with two numbers of accounts, to show that the memory does not follow the number of tables.

### Tables in use on a CN (6.6)

The catalog cache of a CN has a budget, but a table in use needs more than its definition: the partition state, which follows the logtail of the table, and its statistics. Together they are about 8 KB for a small table. A CN kept them until the table was unused for one hour. In one hour, the full run can use every account.

Most of these tables were not even used by a query. One CN runs the job that fills `mo_table_stats`. The job subscribes to each new or changed table of the whole cluster to read its size, and all of them stayed subscribed.

- **Budget.** `open-tables-budget` in `[cn.Engine]`, by default 512 MB, for partition states and statistics together. The sizes are estimates: 8 KiB for a table, and 1 KiB for each row in memory and each object. 0 is no limit.
- **Replacement.** Every 20 s the CN adds up the sizes. Above the budget, it unsubscribes the least recently used tables until 7/8 of the budget are left. A table that was used in the last 30 s stays, so the memory can exceed the budget if so many tables are in use at the same time. 
- **Idle time.** Below the budget, a table is unsubscribed after `unsubscribe-idle-time` in `[cn.Engine]` without a use, by default 1 hour, and at least 30 s. A closed connection does not unsubscribe its tables, so that the next one finds them. When the last CN has unsubscribed, the TN closes the table (4.4.2).
- **Rate.** A sweep unsubscribes up to 2,000 tables per second (4.9.4). The TN handles the requests of a CN in their order, so 14,000 at once stopped all commits and subscriptions of the CN for 1.4 s.
- **Dropped tables.** A query of an old snapshot may need a table that was dropped since. It asked the TN for the table about 7 times, 6 of them while planning, and used the state of the snapshot when the TN did not find it. Now the CN remembers the answer until it reconnects, and uses it as long as its catalog cache does not have the table either (4.9.5).
- **The statistics job** does not count as a use. If only the job needed a table, the next sweep unsubscribes it. The job reads new tables in batches of 100,000, and does not hold the states of all tables of a round.
- **The next use** of an unsubscribed table subscribes to it again. The state then starts at a checkpoint. A transaction with an older snapshot reads the state of its snapshot, as it already did after an hour.

A load of 5 minutes used 7,400 tables of 870 accounts. The heap of the CN with the job went from 1,578 to 1,421 MiB, and that of the other CN did not change (1,412 and 1,405 MiB). So the job was the smaller part. The rest is the catalog cache, within its own budget, and tables that queries did use. With a budget of 32 MB, a load of one minute had no errors, and 25 s later the first CN had 2,503 instead of 6,371 tables.

### Open questions on memory (7)

At the end of a load of 90 s with 530 accounts, a CN had 2.9 GB of resident memory: 1.84 GB Go heap, 0.52 GB file cache (its configured size), 0.29 GB in the arenas of libc of which 16 MB were in use, 0.15 GB program files, and 0.13 GB of other native memory.

- About 1.0 GB of the heap is live. Garbage collection keeps up: one per second, with pauses of 0.3 ms. The rest is what Go allows by default, twice the live heap, and fragmentation. Directly after a collection, 987 MiB of objects use 1,467 MiB.
- There are 6 million live objects with 175 bytes on average, mostly definitions of tables and rows of the tables in use.
- A busy CN allocates 354 MiB in 3.6 million objects per second, mostly to plan and run statements. Garbage collection takes 23% of its CPU. A lower limit for the heap would cost more CPU, so fewer allocations may be better.

In the first hour of the full load (64 sessions create databases with 100 filled tables each), a CN had 4.5 to 5.3 GB:

| Part of a CN (7.2) | Size | Limit |
| --- | ---: | --- |
| Catalog cache | 540 to 590 MB | budget of 640 MB |
| Rows of the system tables that are not in a checkpoint | 290 to 330 MB | the changes between two checkpoints |
| Sessions and their statements | 210 MB | sessions |
| Rest of the live heap | about 450 MB | tables in use |
| Heap that Go allows above the live heap | about 1.4 GB | the live heap (`GOGC=100`) |
| File cache | 545 MB | its configured size |
| Arenas of libc, of which 56 MB were in use | 1.0 to 1.4 GB | see below |
| Buckets of the memory profiler | 110 MB | code |

The live heap stayed about the same while the load added tables.

**Arenas of libc** (7.1, 7.2). The TN had 1.15 GB in its arenas at the end of a full run, and each CN 0.6 to 0.9 GB. `MALLOC_ARENA_MAX` in the environment limits their number:

| Arenas | Memory in arenas, TN / CNs | Allocations in parallel |
| --- | ---: | ---: |
| default (up to 192) | 1.15 / 0.6 to 0.9 GB | |
| 24, one per core | 0.84 to 1.1 / 0.1 to 0.4 GB | same speed |
| 8 | 0.44 / 0.1 to 0.3 GB | 4 KB: 4 times slower, 64 KB: 2 times slower |

The default stays. One arena per core does not lower the peak reliably, and fewer are slower. An administrator who needs the memory more than the speed can set `MALLOC_ARENA_MAX=8`.

Two other ways were tested and are not used. `malloc_trim` does not shrink the arena of a thread: it keeps free memory at its end up to the *trim threshold* of glibc.

- *A low threshold for 100 ms every 10 s.* It saved 20% of the arenas while tables are created. But glibc then no longer adjusts its limits, and the high values that replaced this made TPC-H with 20 GB keep 2.6 to 2.8 GB after the queries instead of 1.8 to 1.9 GB.
- *A constant threshold of 4 MB.* Arenas of 560 to 600 MB instead of 825 to 880 MB during a load with 8 to 9 GB of resident memory, and TPC-H with the same speed (+0.5%, 9 passes each) and 9% less memory after it. But a thread that allocates and frees a buffer above the threshold again and again gets its pages from the OS each time: 3.8 instead of 0.23 ms for 10 MB. A threshold of 16 MB has the same problem with 20 MB.

The second needs no code: `GLIBC_TUNABLES=glibc.malloc.mmap_threshold=33554432:glibc.malloc.trim_threshold=4194304`.

A table with unflushed rows stays in the memory of the TN, with about 25 KiB per relation. 16 workers flush such tables, and each flush waits about 20 ms for the disk, so 750 relations are flushed per second. A load that creates and fills 450 tables with two indexes per second writes to 1,350, so the TN grew to 10 GB after 120,000 tables. `main` does the same.

Now flushes of less than 1 MB have their own workers, four times as many as before, because they mostly wait for the disk. The larger flushes keep their workers, so their memory has the same limit. A load of 100,000 tables with two indexes and rows in every table, two runs each:

| | Before | After |
| --- | ---: | ---: |
| Time from the end of the load to a complete checkpoint | 923, 938 s | 355, 351 s |
| Peak RSS of the TN | 10.4, 10.5 GiB | 11.0, 11.0 GiB |

The peak is reached during the load, so it is not lower. Flushing many small tables together, or a limit that slows down the writers, would help.

**Closed tables that stayed in memory** (7.1, 7.2). In the load of 10M tables, the TN had about 80,000 open tables, but 290,000 in memory. An unloaded table is only freed when nothing refers to it, and three places did:

- A transfer page has the IDs of the objects that a flush or merge made. They were pointers into the object entries, so each page kept its table for the 5 minutes that a page lives. Now a page has copies.
- The flusher reuses its list of dirty tables, and did not clear it. The end of the longest list so far stayed.
- An object kept the first version of its entry, which has the transaction that created it. Now it has the ID, or the latest version.

On a CN, the state of a table is freed when the table is unsubscribed. But a table that is used in the transaction that creates it got a state without a subscription, about 100 bytes, which nothing removed. Now it gets none.

A load of filled tables for 8 minutes on a small server, TN and CN in one process, one run each while the machine was busy:

| | Before | After |
| --- | ---: | ---: |
| Tables open at the end | 217,000 | 196,000 |
| Tables in memory (sampled) | 273,000 | 175,000 |
| Finished transactions in memory (sampled) | 116,000 | 31,000 |
| RSS after 640 databases | 11.7 GB | 11.0 GB |

Most tables were open in this run, because they had changes that no checkpoint had yet. A table can only be closed after that, so a longer `incremental-interval` (5 minutes by default, 60 seconds in the full runs) keeps more tables open during a load.

**Buffers for the metadata of a checkpoint** (7.1). The metadata has a row for each table and object range, so its columns grow with the catalog, to tens of megabytes with 28M relations. Each read decompressed them into a buffer from a pool, and the pool kept one per thread: 1.1 GB on the TN. Now the pool keeps buffers of up to 1 MB, and larger ones are freed after the read.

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

### Lock service (6.5)

A table that was ever locked used 960 bytes on the CN that owns its lock table, and 180 bytes in the allocator on the TN, until the process ended. Now a lock service looks every 20 s for tables that nobody uses:

- It forgets the route to a table of another CN after 20 to 40 s.
- It gives back its own table after 80 to 100 s, if no transaction has a reference to it. The TN then forgets it too. The next lock asks the TN for the table again, which is one request.

What must stay true:

- *A bind has a new version each time.* The TN does not know the last version of a forgotten table, so it keeps one number for all of them: the next version is higher than that of any forgotten bind. A delayed commit with an old bind is rejected.
- *Order.* A transaction fails if it uses a route to a bind that its owner has replaced. So routes go long before the owner's table. Each use of a route is also a use at the owner.
- *Changed definitions.* A lock table knows when the definition of its table was last changed, and statements that were compiled before are compiled again. The TN keeps the latest such time of all forgotten tables, and a new lock table starts with it.
- *Rolling upgrade.* The TN says that it can forget tables. A CN keeps its own tables if the TN does not.

## Acceptance test

**Data.** 10,000 accounts, each with 10 databases of 100 tables: 10M tables. Every table has 10 columns, a primary key (int, string, (int, string) or (string, string)), two secondary indexes, and 10 rows. Each index is a table, so the catalog holds 30M relations, plus the system tables of each account.

Rows are only in the first 10 tables of each database (`-filled-tables 10`). Each table with rows has 3 small files, one per relation, so with rows in all tables the local disk would hold 30M files of 4 KiB in one directory, more than ext4 can index. Every second table that a session uses is one of them.

**Files.** The number of files in the data directory is recorded every 30 s, from the start of the load. Files that no table, snapshot or checkpoint needs must not pile up: GC deletes them while the load runs, and after the load the number goes down to what the data needs. With a retention of one hour, a file that is not needed can stay for about two hours.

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
- The GC stress test below passes.
- SQL ready within 1 s of a restart.
- Connect plus first query within 0.5 s p99, and the cold-open limits of phase 3.
- CN catalog memory within 640 MiB, and the whole cluster runs on one 64 GB machine.
- Warm latency and memory at full scale match a run with 1% of the accounts and the same sessions.

The tool takes every size as a flag. Until phase 4 the full scale does not fit, so each phase is measured at a reduced scale and compared with `main`. TPC-C and sysbench are also compared with `main`, to catch regressions with few tables.

**GC stress test** (5.4)

Phase 4.6 is the riskiest change of this work: a mistake in disk GC deletes data. So the acceptance also needs this test. It runs for many rounds on one TN and at least two CNs, with short checkpoint and GC intervals, so that GC deletes files in every round.

Many sessions on all CNs run a random mix, over many accounts:

- Create, drop, truncate, rename and alter tables, also partitioned ones and ones with indexes. Create and drop databases and accounts. Create a table again with the name of a dropped one.
- Insert, update and delete, so that objects are flushed, merged and dropped.
- Clone tables and databases, also from a snapshot, and drop the source. Create and delete data branches.
- Create and drop snapshots and PITRs at the level of cluster, account, database and table.
- Read from snapshots and PITR times, and restore from them, also objects that were dropped since.
- Restart the TN and the CNs, also by kill, at random times, and also during a GC run.

The test records what each snapshot and PITR time must contain: the tables, and row count and checksum of each. After every round, and after every restart, it checks all of them that still exist, all live tables and all clones, on every CN.

It passes only if:

- No check finds a missing file, a wrong row or a missing table, in any round.
- GC did delete files in the rounds. A run in which GC deletes nothing does not count.
- Space is freed: after all snapshots and PITRs are dropped, the files of dropped tables are gone after the next GC runs.
- The memory of GC, and the size of its table file, do not grow with the number of live tables.

The same test runs on `main` first, to separate its bugs from new ones. A short version runs for the PR of 4.6, before the full one.

Result: 25 rounds with the same seed on `main` and on the branch of 3.8. In each of 20 rounds one server, the TN or a CN, was killed and started again. The TN and each CN of the branch had a budget of 4 MB for open tables, so that they closed and unsubscribed tables all the time.

| | `main` | Branch |
| --- | ---: | ---: |
| Wrong or failed checks | 0 of 334,856 | 0 of 294,004 |
| Panics | 0 | 0 |
| Tables unsubscribed | 0 | 155,985 |
| Data files in the last round | 41,462 | 39,204 |
| Data files 2 minutes after everything was dropped | 529 | 604 |

Both log a few reads of missing files. They are deleted checkpoints that GC visits again, and no query sees them.

**Full scale: 10M tables**

10,000 accounts of 10 databases with 100 tables, each with two secondary indexes: 31.1M relations, 100 GB in 6.3M files. 1,000 sessions on two CNs, with a pause of 1 s between the rounds. TN, CNs, log service, proxy and clients share one machine with 24 cores and 64 GB. The run with 100 accounts has the same image, sessions and flags. One run each, after a cold restart.

| | 10,000 accounts, 60 s | 100 accounts, 60 s | 10,000 accounts, 5 min | 100 accounts, 5 min | Limit |
| --- | ---: | ---: | ---: | ---: | ---: |
| Errors and wrong results | 0 | 0 | 0 | 0 | 0 |
| Connect, p50 / p99 | 24 / 48 ms | 8 / 35 ms | 29 / 137 ms | 10 / 33 ms | |
| Connect + first query on a new account, p50 / p99 | 41 / 70 ms | 33 / 61 ms | 45 / 216 ms | 30 / 48 ms | p99 500 ms |
| A cold first select adds, p50 / p99 | 7.7 / 23.5 ms | 3.3 / 17.8 ms | 6.6 / 40.7 ms | 3.2 / 11.7 ms | 10 / 50 ms |
| Warm select by key, p50 / p99 | 1.3 / 5.3 ms | 1.1 / 4.4 ms | 1.3 / 8.7 ms | 1.1 / 5.4 ms | |
| Warm insert, p50 / p99 | 3.4 / 14 ms | 6.7 / 18 ms | 8.4 / 31 ms | 7.7 / 23 ms | |
| Statements per second (limited by the pause) | 576 | 576 | 912 | 914 | |
| Live heap before, TN / CN1 / CN2 | 298 / 170 / 223 MiB | 337 / 82 / 160 MiB | 496 / 178 / 225 MiB | 302 / 87 / 121 MiB | |
| Live heap after, TN / CN1 / CN2 | 443 / 557 / 728 MiB | 177 / 221 / 226 MiB | 1,142 / 943 / 1,419 MiB | 554 / 432 / 522 MiB | |
| Peak RSS, TN / CN1 / CN2 | 1.8 / 3.9 / 3.6 GiB | 1.5 / 1.6 / 1.6 GiB | 3.8 / 5.3 / 6.2 GiB | 2.4 / 3.5 / 3.6 GiB | |

What passes, and what does not:

- *Errors, connect and warm queries*: pass.
- *Cold open*: not reliably met. The table above shows 40.7 ms, but the table statistics job opened tables only in the last minute of that run. See below (7.8).
- *Memory*: nothing grows with the number of tables that exist, and the servers together fit on the machine. But the CNs do need more than with 100 accounts, so "memory matches the run with 1% of the accounts" is not met. In CN2, 320 MB of the difference is the catalog cache, which stays within its budget of 640 MB; with 100 accounts there is less to cache. 340 MB is the list of the statistics job, which still had the tables that the load had changed (7.2).
- *Restart*: not met (7.7). With a finished checkpoint, the TN opens in 1.3 s after the start of its container, and SQL is ready 0.9 to 2.0 s after all containers are up. With 13,000 changed tables in the log it took 5 to 6 s, and in one of three restarts one CN took 18 s. After the later runs with the statistics job, with 13,900 changed tables and 70,000 transactions in the log, it took 11 to 12 s, of which the TN needed about 10 s for the log. Almost all of it is to open the tables. The rows of each table are in other blocks of `mo_tables` and `mo_columns`, and to read one row, whole columns of 8,192 rows are decompressed. That is half of the CPU time of the TN, which used 18 cores. A longer read-ahead of the log did not help, and neither did reading the checkpoints in parallel.

The load created up to 600 tables per second with their indexes, and 422 on average over the last 6.4M tables. The TN then has all tables open that changed since the last checkpoint, about 100,000, and its RSS was 12 to 16 GB (7.1).

**The table statistics job** (7.8). After a restart the job makes a list of the tables that changed, 1M after this load, and then opens them on the TN. It opened about 1,000 per second, without regard for the queries. The list takes minutes, so the first runs measured mostly the time before. Later runs start the load when the job starts to open tables. All runs have 10,000 accounts and 1,000 sessions for 5 minutes, and no errors.

| | Job as before | Job with pauses | And no allocation for skipped blocks | And less memory for objects (7.1) |
| --- | ---: | ---: | ---: | ---: |
| Runs | 2 | 2 | 2 | 2 |
| Job active | 3.4 to 4.5 min | whole run | whole run | whole run |
| A cold first select adds, p50 | 9.0, 8.5 ms | 7.3, 7.7 ms | 7.5, 7.7 ms | 7.7, 7.5 ms |
| A cold first select adds, p99 (limit 50 ms) | 70, 66 ms | 51.5, 56.8 ms | 46.3, 64.4 ms | 47.9, 51.6 ms |
| Cold first select, p95 | 48, 52 ms | 34, 33 ms | 30, 26 ms | 28, 30 ms |
| Peak RSS of the TN | not compared | 5.3 to 5.7 GiB | 5.9 to 6.7 GiB | 4.9 to 5.2 GiB |

The job now handles about 270 tables per second under this load, so 1M tables take about an hour. A query that waits for the statistics is not slowed down. The run with 64.4 ms had one select of 852 ms. The TN wrote a global checkpoint for 16.5 s in that run, which is the likely cause, but this is not proven.

**Files on disk** (7.10). The first load of 10M tables left 7.8M files, and GC then found that 3.2M of them were not needed. The directory index of ext4 was full, so flushes failed with "no space left on device", checkpoints could not finish, and the log grew. GC had not kept up, for the reasons in #37097.

The test after the fix has 400 accounts, which is 400,000 tables and 1.2M relations, with a retention of one minute instead of one hour. 40,000 tables have rows, with 3 files each, so the data needs 120,000 files plus those of the system tables:

| | Files |
| --- | ---: |
| End of the load | 253,024 |
| GC 3 minutes later | 170,002 |
| After a forced global checkpoint and GC | 126,805 |

GC deleted the last 43,278 files in about 2 s. Before, it deleted about 400 per second.

**The second load of 10M tables** (7.10, 7.1). The same load on empty disks, with the fixes for GC:

| | First load | Second load |
| --- | ---: | ---: |
| Errors, restarts of a server | "no space left on device" | 0 |
| Tables per second, average | not measured in one piece | 385, for 7 h 13 min |
| Files, highest number | 7.8M | 3.88M |
| Files at the end | 7.8M | 3.81M |
| Flush and checkpoint after the load | | 18 s |
| Data on disk | 100 GB | 42 GB |
| Peak RSS, TN / CN1 / CN2 | 12 to 16 GB (TN) | 17.0 / 8.9 / 6.6 GB |

The rows need about 3.0M files, because each of the 1M tables with rows has two indexes. The rest are files of the last hour, which GC keeps for one hour. After six more test loads, which added rows, there were 3.26M.

The peak of the TN is from before the later fixes of 7.1 and 7.11. At the end of this load, half of the CPU time of the TN was the duplicate check, and 1.1 GB were buffers for the metadata of checkpoints. The load was not repeated as a whole with these fixes. A shorter one created 400,000 more tables, each with two indexes, on top of the 10M:

| | Load of 10M tables, last 6.4M | 400,000 more, with 7.1 and 7.11 |
| --- | ---: | ---: |
| Tables per second | 422 | 565 |
| Peak RSS of the TN | 12 to 16 GB | 7.5 GiB |
| Duplicate check, part of the CPU time of the TN | half | 11% |

It ran for 12 minutes, so the TN may need more in a load of hours: its RSS still grew slowly at the end. It used 4.6 cores, and each CN 7.7.

**Cold opens on the second load.** 10M tables, 1,000 sessions, with the table statistics job active during the whole run. Each run is one row, in the order they were made.

| Run | Cold first select adds, p50 / p99 | Connect + first query on a new account, p99 | Warm select by key, p99 | Warm insert, p99 |
| --- | ---: | ---: | ---: | ---: |
| Limit | 10 / 50 ms | 500 ms | | |
| 1: 5 min, after a restart | 6.8 / **1,415** ms | 149 ms | 134 ms | 1,004 ms |
| 2: 80 s, on the running servers | 6.7 / 40.3 ms | 152 ms | 9 ms | 50 ms |
| 3: 5 min, after a restart | 6.2 / 28.9 ms | **524** ms | 12 ms | 42 ms |
| 4: 12 min, on the running servers | 6.6 / 38 ms | 185 ms | 8 ms | 37 ms |
| 5: 5 min, after a restart, with 7.12 fixed | 7.3 / 39.5 ms | 153 ms | 9 ms | 32 ms |
| 6: 5 min, on the running servers, with 7.13 | 7.3 / 41.4 ms | 181 ms | 9 ms | 43 ms |

- *Run 1* had a global checkpoint and a delete of several hundred thousand files, after hours without GC. These are the likely cause, but this is not proven.
- *Run 3*: the slow connects were all in the first 20 seconds, when a compiler ran on the same machine.
- *Run 4* had one wrong result, a delete of 0 rows instead of 1. This was the bug of 7.12. There were no errors in the other runs.
- *Stalls* of up to 3.4 s, for up to 250 statements in one second, had two causes, see below. In run 6 the slowest of 270,000 statements took 352 ms.
- *Peak RSS*, TN / CN1 / CN2: 3.8 / 7.7 / 6.1 GB in run 1, 4.8 / 6.7 / 5.7 GB in run 5.

**Stalls** (7.13). The large ones were queries of the statistics job on all 31M rows of `mo_tables`, on both CNs. Since 7.6 such a scan uses all cores. The same query during a load of 1,000 sessions:

| Cores for the query | Time of the query | Statements that took 250 ms or more |
| --- | ---: | ---: |
| All 24, two runs | 10.4, 10.7 s | up to 251 in one second, the slowest 2.7 s |
| 2, two runs | 8.9, 8.5 s | none |

Now the statistics job and the storage usage job use 2 cores. `SHOW ACCOUNTS` of a user uses all cores, or `max_dop` of the session.

After a restart, the statistics job read the definitions of 2.9M changed tables, for almost 5 minutes, while it held a lock. A `SHOW ACCOUNTS` in this time took 264 s, and the storage usage job failed. Now the job keeps only the IDs, and reads the definitions of 20,000 tables at a time, without the lock. It updates the first statistics 1 instead of 5 minutes after a restart, and the live heap of its CN at that time is 206 instead of 720 MiB.

The small ones, 0.6 to 0.8 s for about 25 statements, follow a global checkpoint. It has an index of all tables, one block with about 3M rows, and the first table that is opened reads it, on the TN and on each CN. The TN read it several times, because a full cache does not keep a value that was used only once. Now it is in the cache of the TN before the checkpoint is visible. Opening a table also walked a mask with a bit for each row of this index, now it does not. With two forced global checkpoints in a load of 2 minutes, a cold first select adds 59.5 instead of 278 ms at p99. What is left is the read on each CN, about 0.45 s, every 30 minutes, for the tables that are opened in this moment.

**Restarts on the second load** (7.7). SQL is ready 6 to 9 s after the start of the TN, of which 5.5 to 8 s are the replay of the log. The first start with a new version of the catalog took 13 minutes, because it upgrades all 10,001 accounts before it accepts SQL (issue #37136).

**Scans of the whole catalog** (7.6). The planner assumed 1,000 rows for each catalog table, so a scan of all 31M rows of `mo_tables` ran on one core. The storage usage job runs `SHOW ACCOUNTS`, which has two such scans, with a limit of one minute, and failed when the CN was busy. Now the planner uses the statistics of `mo_tables` and `mo_columns` if no filter limits the scan to at most 100 accounts or tables, and the table has at least 1M rows. All other queries on the catalog have the same plans as before.

| 31.1M relations, idle cluster | Before | After |
| --- | ---: | ---: |
| `SHOW ACCOUNTS` | 38 to 40 s | 9 to 12 s |
| Count of the tables of each account | 12 s | 1.6 s |

The rest of `SHOW ACCOUNTS` was mostly the filter for temporary tables (7.9). Tables of older versions are only known by their name or their `CREATE` statement, so both queries of `SHOW ACCOUNTS` read and compared them for all tables, every minute, on both CNs. Now it first counts the tables whose name can be one of these, which takes 0.5 s. If there is none, which is normal, the queries run without the filter. The query for the sizes does this only for 100 accounts or more. Three runs each on an idle cluster with 31M relations:

| | Before | After |
| --- | ---: | ---: |
| `SHOW ACCOUNTS` | 8.2 to 8.4 s | 5.0 to 5.3 s |
| CPU time, CN1 + CN2 | 115 to 119 s | 47 to 48 s |
| Peak RSS above the start, CN1 / CN2 | 2.1 / 1.9 to 2.1 GiB | 1.6 / 1.2 to 1.5 GiB |

This did not make cold opens faster under load. In runs one after the other, a cold first select added 8.9 / 60.8 and 9.5 / 60.2 ms (p50 / p99) with the change, and 9.4 / 58.2 ms without it. All three are above the runs in the table above, on the same data, which each run changes a little.

GC does not run after a CN was killed or crashed, until an operator confirms that its old process is gone (#36125, issue #37109). In a load this shows as files that stay. It happened after run 5: a restart gave the CNs 10 s to stop, and one was killed before it had reported its end. In the next 2 hours GC deleted nothing, and the number of files grew to 4.01M. After the old process was confirmed as gone, one GC run of 79 s deleted 750,000 files. #37125 makes the shutdown report its end earlier.

**1M tables**

1,000 accounts of 10 databases with 100 tables, each with two secondary indexes. 1,000 sessions for 60 s on two CNs, with a pause of 1 s between the rounds, because without it the sessions alone use all 24 cores of the machine. TN, CNs, log service, proxy and clients share it. One run before, two after.

| | Before 3.7, 4.8 | After, two runs | Limit |
| --- | ---: | ---: | ---: |
| Connect, p50 / p99 | 115 / 962 ms | 26 / 110, 27 / 123 ms | |
| Connect + first query on a new account, p50 / p99 | 230 / 2,140 ms | 46 / 149, 47 / 230 ms | p99 500 ms |
| A cold first select adds, p50 / p99 | 11.7 / 196 ms | 5.9 / 30.5, 5.9 / 35 ms | 10 / 50 ms |
| Warm select by key, p50 / p99 | 1.5 / 39 ms | 1.4 / 10, 1.4 / 12 ms | |
| Live heap after a restart, TN / CN1 / CN2 | 160 / 75 / 76 MiB | 160 / 72 / 78, 164 / 78 / 73 MiB | |
| Peak RSS, TN / CN1 / CN2 | 2,831 / 3,765 / 3,916 MiB | 1,990 / 3,594 / 3,665, 1,913 / 3,519 / 3,538 MiB | |
| SQL ready after a restart | 2.5 s | 2.7, 2.4 s | 1 s (6.7) |

**`SHOW` with 1M tables** (3.8). The filter for the rows that an account can see was `account_id = X or (account_id = 0 and ...)`. A scan cannot use an `or` to skip blocks, so these queries read the rows of all accounts, each time. Now the filter starts with `account_id in (0, X)`. Second run of each query, less the time of a new connection:

| | Before | After |
| --- | ---: | ---: |
| `SHOW COLUMNS` | 249 ms, 2,671 blocks | 8 ms |
| `SHOW INDEX` | 245 ms, 2,289 blocks | 7 ms |
| `SELECT ... FROM mo_catalog.mo_columns` for one table | 230 ms, 2,289 blocks | under 1 ms |
| `SHOW TABLES` | 36 ms, 382 blocks | 32 ms |

Before, the logins of the first 10 s used all cores. A login subscribes to about 9 tables, and the TN opened each of them. To find a table, it decodes whole blocks of `mo_tables` and `mo_columns`. A CN read all rows of an account, and dropped them if it had more than 1,024 tables.

With 100 accounts, 100,000 tables, one run: connect + first query 40 / 87 ms, a cold first select adds 2.9 / 10.7 ms, warm select by key 1.05 / 5.7 ms, SQL ready after 1.4 s. Two of three runs before 4.9.4 had 299 ms or more at p99, because of the stall of a sweep.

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
