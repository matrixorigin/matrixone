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

For ZSTD LOAD, the first non-skippable frame sets the decoder window limit
for the entire file. A single-segment frame uses its content size with the
ZSTD minimum window of 1 KiB. The decoder enforces this limit for both
ordinary and single-segment frames. A later frame requiring a larger window
fails the statement even if more memory is available.

After parser and lock validation, reserve decoder capacity once before
admitting optional CSV workers. Allow 2 MiB for scratch and tables plus
two history buffers, each twice the window rounded up to 8 KiB. A smaller
window can still replace a live buffer. This conservative allowance covers
decoder buffers, not process RSS. Empty and skippable-only streams need no
decoder. The reservation shares the statement and CN ceilings with vectors
and parser scratch and is released on close. If the decoder cannot fit,
LOAD returns 3015 and rolls back. Optional workers can fall back to fewer
workers or serial parsing with the same decoder.

## Ownership and failure

Capture the accepted LOCAL pipe or a once-closed raw disk reader before
constructing the decoder. The frontend owns LOCAL upload cancellation and
draining. The existing parallel reader interrupts blocked input during
worker execution. The ZSTD decoder installs no cancellation callback.
A server reader never touches a process upload pipe.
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
