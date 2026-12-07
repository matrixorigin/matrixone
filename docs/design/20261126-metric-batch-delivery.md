# Metric batch delivery after an unknown commit outcome

The metrics exporter can receive a MySQL error or lose its connection after
sending a write. The TN may still commit that write. The exporter then saves
the same CSV payload, and the ETL job can insert the batch again. Both metric
tables accept duplicate rows. The problem affects the initial SQL write and
every subsequent attempt to replay a retained file.
[Issue #33256](https://github.com/matrixorigin/matrixone/issues/33256)

## Batch identity and transaction

The writer factory assigns one random UUID to a batch for either
system_metrics.metric or system_metrics.sql_statement_cu. The SQL writer and
the CSV filename carry this UUID. SQL-disabled writers also name their CSV
with a batch UUID. The table directory and CSV body layout stay the same.
New files use `@<uuid>.csv`, with the full 16-byte UUID encoded as 22
unpadded URL-safe Base64 characters. The 27-byte name avoids growing the
object key and leaves room for the disk-cache suffix. Each new file starts
with a 16-byte publisher UUID and an 8-byte big-endian sequence, followed
by the original CSV. The publisher assigns a positive sequence when it
takes ownership of the upload, including in file-only mode. It admits up to three
first writes or confirmations and one retry per account and table.
After the publisher admits a collector CSV, it owns a copy of the payload
and the collector worker can take another batch. Other write callers and
receipt confirmations wait for the result. Concurrent callers for the same
key join the existing upload. The storage call keeps ownership of the key,
capacity, and payload until it returns, even when the backend ignores
cancellation. A retry reuses the original key, sequence, and bytes. An
existing object at that key also acknowledges the upload.

The pending queue holds up to 16 files and 4 MiB of payload per account and
table, with an exception for one oversized batch. A queued upload continues
to count toward this limit while in flight. In normal operation the publisher
schedules retries in its reserved slot, including when no new batches arrive.
The ten-second retry deadline applies during normal operation. At shutdown,
the drain watchdog takes over for queued and already-running collector uploads.
If a new upload fails while the queue is full, it retains its
key, sequence, and buffer while retrying or until cancellation. Other keys
can use the remaining in-flight capacity.

The collector gives each table at least two workers, an independent queue
for 256 metric families, and two constructed batches. Each batch holds
up to 64 families, with the existing row-based flush thresholds still applied.
A full family queue rejects new families for that table and counts the drops.
The other table continues accepting families.

On graceful shutdown, each table stops accepting metrics and hands the
remaining batches to the pending queue, including fallbacks from in-flight
SQL. The drain uses all free upload slots. Each table has a ten-second
inactivity window while there are uploads to finish. A successful upload
renews it, so slow storage can drain across multiple windows. If the window
expires, the collector logs the stalled drain and cancels that table's
workers and uploads. A storage call
that ignores cancellation retains ownership until it returns.
Each writer factory uses a separate publisher identity per account and
table. A restart uses a new identity, and a missing upload can leave
a gap in the retired publisher's delivered ranges.

Both write paths insert the UUID into the primary key of
system_metrics.metric_batch_receipt and load the rows in the same transaction.
Replay splits LOAD statements at CSV record boundaries using the connection's
packet limit. A record too wide for a single inline LOAD uses a prepared
INSERT in that same transaction. Large field values are split at UTF-8
boundaries and concatenated in SQL when a single parameter would exceed
the connection limit. Inline LOAD encodes backslashes according to the
writer connection's SQL mode. Replay reads that mode with the packet
limit and uses it to size each statement. Partial loads are rolled back
with the receipt.
Replay observes task cancellation throughout the transaction. CN discovery,
connection acquisition, each SQL statement and COMMIT each get a fresh
10-second deadline, so a large file can finish while its statements make
progress. Each exporter process admits one file replay at a time and allows
two connections in its shared pool, leaving capacity for foreground writes.
The synchronous first write retains its 10-second total budget.
An interrupted COMMIT leaves the file available for receipt-based
adjudication. A connection error, operation timeout or rolling-restart
refusal marks the pool for CN reselection even if the next replay runs
minutes later.
A rollback removes both effects. When the insert or commit reports a
duplicate key, the writer checks the receipt from a new SQL statement after
releasing the failed transaction. A visible receipt proves that a previous
attempt committed. Timeouts, conflicts without a visible receipt, and failed
receipt reads leave the file available for retry. For a sequenced file,
its delivery must also be recorded in the progress table before deletion.
If deletion fails, the next importer can safely retry deletion.

This fits the existing 4.2-dev file transaction. On that branch several
bounded LOADs can share one receipt and commit after a clean end of file.
[PR #32991](https://github.com/matrixorigin/matrixone/pull/32991)

## Retention and upgrade

A successful first-write acknowledgment means the sole producer of that
batch will never publish its fallback file. The producer can delete the
receipt at that point. On a failed or uncertain deletion, it publishes a
24-byte confirmation object under the batch key, with sequence zero and
no CSV data. The importer retries the UUID deletion from this object
without inserting metrics or advancing progress. Repeated removal attempts
are safe even if the original deletion committed. If both deletion and
confirmation publication fail, the publisher retries that one deletion
before starting another first-write transaction. New batches use the file
path while the retry is blocked. A crash in the window before a cleanup
object is durable may leave one confirmed receipt for that publisher.
The normal SQL path adds a transaction, a receipt insert and delete, and
a write to the origin fence per batch.

The replay transaction records a delivered sequence in
`system_metrics.metric_file_progress` along with the LOAD and UUID receipt.
When the first write already committed, replay records the sequence after
a fresh read of that receipt under the replay fence. The permanent prefix
row serializes replays in pessimistic mode and makes concurrent progress
updates conflict in optimistic mode. A paused importer must check progress
inside this transaction, even if it read the payload before another
importer finished.

After progress commits, a second short transaction retires the UUID
receipt before the source file is deleted. That transaction and the
original SQL attempt write a separate fence row. An older optimistic
first write therefore cannot commit after retirement removes the UUID it
would otherwise have conflicted with. The original write never locks the
replay prefix row, and holds its own fence only at commit. A failed
retirement leaves the CSV available for retry. Progress also deduplicates
the original bytes if an upload retry recreates the deleted object.

One prefix row and one first-write fence row cover consecutive
deliveries for a publisher. Out-of-order deliveries use one row per
disjoint delivered interval beyond the prefix, and intervals coalesce
when gaps are filled. Gaps may correspond to delayed or failed uploads.
Retirement never infers completion from time or from an absent object.
An original SQL receipt that is still awaiting fallback keeps its UUID
until that file is replayed. Unsequenced `!<uuid>.csv` and manually
reconciled `-batch-<uuid>.csv` use their UUID receipts, since they have no
publisher sequence to retire by.

Fresh bootstrap and the idempotent 4.0.7 cluster upgrade create both
tables in the system account. The two metric tables keep their existing columns
and CSV column order. ETL retains incompatible versioned CSV before opening
a SQL transaction. Legacy TAE files keep their existing import path. The
SQL writer has only ever used CSV for fallback.

## Legacy CSV during a shutdown upgrade

A legacy CSV filename is the same whether the producer wrote directly to
files or fell back after a SQL error. Even a file-only batch may already
have been imported by the old ETL job if file deletion failed. A new
batch UUID cannot establish the outcome of an old transaction.

Stop the old importer before the final inventory, stop the old producers,
and record the object keys and digests of the remaining legacy CSVs.
For each file with evidence of non-delivery, publish a replay approval in
its existing table directory. A file-only deployment whose old importer
never ran can approve its entire inventoried backlog. For mixed backlogs,
record approval only after the operator establishes non-delivery for the
individual file. Keep ambiguous objects and their evidence for
reconciliation, and archive already delivered files outside the scanned
directory once their disposition is known.

A replay approval is a sibling named `!<hash>.ok`. The name uses the first
16 bytes of SHA-256 of the original basename, encoded with unpadded
URL-safe Base64. Its contents are the hex SHA-256 of the original CSV
bytes, optionally ending with a newline. To prepare one upload locally for
an approved object, pass the original basename and the path to a copy of
the original bytes:

```sh
marker=$(python3 -c 'import base64, hashlib, sys; print("!" + base64.urlsafe_b64encode(hashlib.sha256(sys.argv[1].encode()).digest()[:16]).decode().rstrip("=") + ".ok")' "$source_basename")
shasum -a 256 "$source_copy" | awk '{print $1}' > "$marker"
```

Upload the approval beside the source in the ETL filesystem. Use the
original CSV key and bytes for retries. The upgraded importer reads the
original filename in place and preserves it if approval is missing or
the digest differs. The receipt derives from the relative object key
and digest, so retrying the same approved object keeps one identity.
The importer deletes the original only after confirming delivery.
Keep approvals with the upgrade inventory until reconciliation closes.
Existing manually versioned `!<uuid>.csv` and `-batch-<uuid>.csv` objects
remain supported. Use one method per object so retries keep the
same identity.
A batch can still be lost if its producer crashes before publishing a
fallback for a failed write. Persisting the payload before the initial SQL
attempt would add file I/O to every delivery and is outside this change.
Recovery of already published versioned files uses the database receipt
after a process restart.
