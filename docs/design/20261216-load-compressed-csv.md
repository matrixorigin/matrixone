# Single-stream gzip and ZSTD CSV loads

Issue #31727, revision 1, based on 439197c068. This extends the
[bounded LOCAL reader](20261201-load-local-csv-pipeline.md).
The design review covers a hot path and the scope of a session setting.

## Admission and costs

Keep the default serial. Reuse the session's local_csv_workers upper bound
(2 through 16) for gzip and ZSTD CSV from LOCAL or one whole server disk file.
Keep plain server files, other codecs, remote storage, shards, globs and
unsupported grammar, types and error modes on their existing paths. Check the
original glob as well as the expanded list and range. A whole-file fanout
scope can itself have a list of length one. Admit only unqualified INFILE
paths for server input, where a LocalETLFS file supports concurrent close.
Plain LOCAL eligibility is unchanged. Preserve both PARALLEL settings and
the compiler's existing conversion semantics. No wire or storage changes.

Keep one existing streaming decoder (ZSTD concurrency one). The producer
pulls decoded bytes, finds complete record boundaries, and hands off to
the existing ordered ring of parsing and conversion workers. Never split
compressed offsets or add a decoder queue. Worker count remains bounded
by GOMAXPROCS, max_dop, and query/CN scratch reservations. The ring retains
at most 2N MiB of raw chunks plus 1 MiB capture. Parser scratch and output
vectors retain their existing charges. Decoding and framing may limit
throughput. Small and network-bound inputs can keep workers off.

For ZSTD LOAD, every live file decoder reserves 2 MiB of fixed scratch
plus the low-memory history capacity for its effective frame window,
rounded up to 8 KiB. The capacity follows klauspost/compress v1.19.0
and must be reviewed when that dependency changes. The reservations share
the statement and CN memory ceilings with parser scratch and accounted
vectors. The first data header is checked after parser and lock validation
and before optional CSV worker admission. If the workers cannot fit, fewer
workers or the same decoder with the serial parser can continue. A frame
that grows history must fit the full new allocation alongside the old one.
That old charge is released at the next frame boundary or on close.
If the decoder cannot fit, LOAD returns a resource error and rolls back.
The fixed reservation also applies to a small ZSTD stream with a data frame.

## Ownership and failure

Capture the accepted LOCAL pipe or a once-closed raw disk reader before
constructing the decoder. Cancellation interrupts that input even during
gzip and ZSTD header reads, including serial ZSTD LOAD. A server reader never
touches a process upload pipe.
Join cancellation callbacks and producer/workers before decoder cleanup.
Normal EOF leaves the upload pipe to the frontend. No new transaction,
retry or publication boundary. The existing ordered consumer propagates
conversion, checksum and truncation errors to statement rollback. When
scratch admission fails the decoder is still usable by the serial parser.
For a record that exceeds capture, replay unpublished decoded bytes and
continue from that same decoder. Preserve interior BOMs and late errors.

## Validation

Compare the same binary with workers disabled and enabled on both paths
and codecs. Measure decoded throughput, process CPU and sampled RSS, and
inspect profiles for parsing and decoding. Check exact typed values, counts,
quoted multiline records, replay, end-of-stream errors and connection reuse.
Exercise cancellation under the race detector and verify transient memory
returns to baseline. Check unsupported and multi-file controls stay excluded.
