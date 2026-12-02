# Bounded LOCAL CSV parsing pipeline

Status: implementation under review. Issue: #31727. Base: 38c68d02ca.

## Contract and scope

A LOCAL upload has one MySQL ingress stream and one statement transaction.
Parallelism belongs after ingress: frame complete records, parse and materialize
independent chunks, then publish batches in input order. Existing frontend upload
ownership and transaction rollback remain authoritative.

`SET SESSION local_csv_workers = N` selects an upper bound (0–16, default 0;
0/1 retain serial). Open snapshots the setting and caps it by GOMAXPROCS and the session max_dop.
Admission initially supports uncompressed LOCAL CSV, identity projections of at
most 64 ordinary scalar columns and the existing single-byte comma/quote/LF
boundary grammar. IGNORE, comments, synthesized columns, tolerant/error-line
reads, inline, compressed input and staged parallel conversion remain serial.
No new SQL record size limit or dialect semantics are introduced.

The initial release starts lazily at the first ReadBatch. It does not implement
adaptive promotion for small files or network rate detection. Measurements must
cover small and slow uploads as well as warm large inputs. Default-off deployment
makes the supported opt-in explicit.

## Source and buffer ownership

The frontend creates and closes the accepted upload pipe. `crt` rejects a missing
typed pipe instead of hiding it inside a non-nil NopCloser. Current frontend
rejects executable EXPLAIN wrappers of LOCAL (#32453); plain EXPLAIN plans only.
The parallel reader captures that execution's pipe pointer at Open. Cancellation
or an early downstream close closes that exact reader to wake blocked reads.
Normal EOF does not abort the frontend-owned pipe. Workers and producer join
before owned buffers or reservations are released. No callback resolves a newer
statement's pipe from the shared process.

The coordinator owns a fixed 1 MiB capture buffer including all read-ahead. It
only scans record boundaries; workers perform the sole semantic parse. Each of
2N fixed slots owns up to 1 MiB raw bytes and one typed batch. Slot ownership is
producer → worker → ordered consumer → producer. Consumer exchanges vector
slices with its output batch; batch structs and their internal ownership state
are never copied. All output vectors use the external operator's exact pool.
Worker parameters own independent columnLoader caches and Fileparam state.
Shared schema/configuration is immutable.

All producer/worker channel waits observe cancellation; done sends have one
buffered credit per outstanding slot generation. The source read has an explicit
pipe-close edge. Closing jobs terminates workers at producer EOF or handoff.

## Ordered serial handoff

Capture exhaustion and uncertain boundary syntax/EOF stop parallel dispatch.
The terminal slot retains the ENTIRE unpublished capture span, not only the
coordinator's consumed position. Earlier slots are published first. After workers
join, a fresh ordinary parser reads captured bytes followed by the remaining
source. It preserves a noninitial BOM and the fresh serial parser's permissive
EOF and record-weight settings. The reader remains serial thereafter. Previously
published bytes are never replayed; unread read-ahead is never discarded.

Real source errors are propagated. Conversion errors in earlier chunks win over
a later boundary error. The ordinary parser enforces MaxRecordSize using raw
field content plus field surcharge; the complete ordinary-LF worker shortcut
has equivalent weight `len(line)+1`. Quoted/escaped/CR records keep the full parser.

## Resource budget

Reserve non-MPool scratch through the existing statement execution generation,
which shares the CN ceiling. Reservation refusal before reading input reduces
workers, then falls back to the untouched serial reader. Typed vectors retain
existing MPool accounting; there is no second charge for their storage.

Let C=1 MiB. Initial conservative charge is `(8 + 194*N)*C`: 8C for coordinator,
replay retention and fixed overhead; 2NC for raw slots; 192NC for worker parser
scratch and allocation overlap. This is admission capacity, not expected RSS.
Each worker receives a bytes.Reader of at most C bytes. Reset clears old field
references. Worker record/index/quote slices use explicit bounded growth, so
capacities cannot exceed C+1 and growth overlap is at most twice that bound.
Plain-row field slices allocate their exact count before parsing. The two parser
read-ahead buffers have capacity C each before use and cannot grow on C input.

| Per worker | Conservative live/growth bound |
| --- | --- |
| Field slice, sizeof(Field) <= 32 | 64(C+1) |
| Field indexes, sizeof(int) <= 8 | 16(C+1) |
| Quoted flags + record storage | 4(C+1) |
| Fixed read-ahead buffers + block + bufio | < 3C |
| Decoded strings, allocator rounding, prior-row references | < 32C |
| Parser/regexp/runtime metadata and alignment margin | remainder of 192C |

Tests pin structure sizes, bounded growth and worst separator-dense rows.
A larger input record goes to serial replay rather than escaping these bounds.
Transient reservations are released after joining and dropping their owners.
On serial handoff the worker/coordinator token is released immediately; a
separate C-byte token owns retained capture storage until reader close.
The fallback parser's ordinary serial scratch follows existing serial policy.

## Review and validation map

- Parser: differential plain/quoted/escape/CR/NULL/BOM, read-block boundaries,
  authoritative record-weight and permissive-EOF parity, borrowed string copying.
- Pipeline: input order under out-of-order completion; ring reuse; cap−1/cap/cap+1,
  large record and malformed handoff with exact row/value comparisons; earlier
  conversion versus later boundary error.
- Lifecycle: actual NopCloser-wrapped pipe cancellation, full-ring early sink
  stop, EOF without abort, source failure, close/reopen, budget refusal/cleanup,
  independent concurrent readers and owning-package race validation.
- Public SQL: session setting validation/isolation; EXPLAIN controls; LOCAL success,
  conversion/rollback, disconnect/KILL and connection reuse using existing fixtures.
- Performance: same current binary, same fixed warm data, default serial versus
  opted-in workers; historical prototype results are motivation only.

The generic pSpool bulk-copy experiment is outside this change. Current main has
new batch/vector/copy ownership; it requires an independent change and evidence.
