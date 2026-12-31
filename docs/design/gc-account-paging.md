# GC account metadata and recovery

The TN writes all retained table IDs, including dropped generations, to block
zero of each GC `.acct` file by default. Blocks 1 through 4 always hold the
snapshot, appendable deletion, PITR and ISCP indexes, including empty slots.
This is the layout understood by the 4.2.9 reader.

To limit the table batch to 16,384 rows, explicitly enable paging in the TN
configuration and restart the TN.

```toml
[tn.GCCfg]
gc-account-paging = true
```

With paging enabled, table row 16,385 begins block 5. The reader accepts
either layout regardless of the setting. Paging bounds the table batch,
while catalog indexes and the object writer still use additional memory.
Turning paging off affects subsequent writes only. Existing files and backups
with continuation blocks still need a paging-aware reader.

## Recovery state

Treat `mo_tables_pk` in `.acct` as an opaque key. For names containing a
comma, GC stores the packed `mo_tables` tuple so that database and table
boundaries survive recovery. Other names retain the existing text encoding.

Paging does not control PITR protection. The snapshot writer keeps the
released schema version and the original data and optional delta blocks.
It stores the pending `mo_tables` data and tombstone indexes together in
the first ObjectIO auxiliary schema of the same `.snap` object. Two empty
auxiliary blocks record that replay drained both indexes. An incomplete
pair fails recovery. A released snapshot without catalog evidence requires
reconstruction before GC can rely on it.

GC reads the catalog columns and MVCC timestamps from each sealed
appendable file. It keeps the file reference while any committed row is
newer than the scan. Up to 8 MiB of projected column payload per catalog
can be reused across scan windows. Restart and eviction reload the same
files. Each window checks row visibility and transferred deletes again.

The GC window commits the catalog start alongside the scan range. Readers
of the original GCS1 proof still see the same range in column zero. The
additional start column identifies the matching snapshot and account files.
A range alone cannot certify catalog coverage. Keep the GC window, snapshot,
account index and referenced objects together when backing up or restoring.

Older binaries can read the original snapshot blocks but do not resume the
new pending state. This feature does not provide in-place downgrade support.

## Restart and backup decision for 4.2.10

A GC scan must answer two different questions. The incremental range proves
which changes were examined. The catalog identifies the account and table
generation that owns each object. A compacted checkpoint can rebuild the
catalog but filters history, so it cannot prove the absence of an object.
Do not promote a compacted-only scan to an incremental proof.

### Restoring ownership

Every retained physical table must resolve to the same logical table and
parent before and after restart. In particular, a hidden index retired by
TRUNCATE must inherit the old parent's table PITR until the policy expires.
A global checkpoint can already omit the only catalog object that links
them. Using the latest global plus its suffix loses that link when there is
no compacted checkpoint. Reopening all older incrementals would add I/O
proportional to history and depend on files outside the saved scan.

Save the sparse ownership map in the same `.snap` as the pending catalog.
The second ObjectIO auxiliary schema contains one block of three non-null
uint64 columns (physical ID, parent ID, logical ID). Zero denotes an absent
link. Only replacements and children have rows. Write the block even when
empty. A staged scan overlays changed links on the preceding catalog and
omits pruned IDs. The GC window commits the snapshot and account index
together. This leaves the released account layout and paging setting alone.

Use the newest committed pair that can be continued without a gap. Load
the links with the catalog before publishing it. Reject incomplete auxiliary
data, malformed rows, duplicate physical IDs or IDs absent from the matched
account index. A failed read or cancellation must not enable GC. The next
replay can retry from disk. Neither the presence of a global checkpoint
nor the absence of a compacted checkpoint changes these rules.

Backup copies the snapshot intact with the account index, pending objects
and required replay suffix. It still needs historical data files for PITR
itself. Retain the compacted prefix when present, the last global at or
before the policy floor and later globals above the compacted prefix,
and the retained incremental history needed through the backup cut.
The owner block replaces only the restart walk of historical catalog
objects. It does not grant access to data or extend a policy.

For N retained links the additional uncompressed payload is 24N bytes
plus block metadata. Save and load traverse the links once. Ordinary tables
add no rows and no SQL operation writes this state. Verify the same index
survives a filtered global and restart while protected, then becomes
collectible after expiry. Check backup restore and malformed snapshots
separately, and compare snapshot cost for empty and dense ownership maps.

### Restoring a 4.2.9 physical backup

A backup taken after a global checkpoint but before the first compacted
checkpoint may list earlier incrementals without copying their files.
The GC window name may also have been advanced to the global end.
The database can open from the global checkpoint while disk GC still
needs those files. Skipping them can lose the owner of a retired index
and allow deletion of data protected by table PITR.

Before cutover, restore to an isolated copy. To request a GC cycle there,
run `SELECT mo_ctl('dn', 'DiskCleaner', 'force_gc');`. The request is
asynchronous. Check `end-scan-watermark` in the TN's `GC-TRACE-PROCESS`
logs for progress through the backup boundary and verify that a compacted
checkpoint is produced. This can take several cycles.

`GC-SCAN-WINDOW-ERROR` reports the missing file and the checkpoint being
read. The failed scan publishes nothing. Disk usage can keep growing until
the history is restored. A new global checkpoint cannot fill the gap.

If the archive is incomplete, take a new full backup with 4.2.10 or later
from the intact source and verify the new restore. To preserve the original
recovery point, recover the exact missing files and their dependencies from
that same backup cut. A new backup represents a later point and cannot
recover missing history from the incomplete copy. Keep the source and any
post-restore writes until the replacement has been verified.

### Publishing after fallback

On shutdown upgrade from 4.2.9 a scan-only window may coexist with a new
snapshot and an old account index after an interrupted rewrite. Never infer
a committed pair from file names alone. If no pair can be resumed, rebuild
from the compacted prefix and contiguous incrementals. A global checkpoint
alone can omit retained history. Stop at gaps and resume on a later scan.

The required end is the maximum of the recovered scan ends and compacted
end. Use the window file end conservatively when a scan proof is absent.
Until the catalog covers that end, defer GC and leave snapshot usage alone.
A warm memo retains its last value and a cold memo has no recovered total.
Once the catalog covers the end, compute usage from the compacted checkpoint
with the recovered owners and current protection points. A proven catalog
can do this during replay. Fallback does it on the completing scan, before
allowing GC, even if no merge follows. On a read failure keep the previous
total and retry on the next scan, including an idle one. After success,
ordinary scans do not reread the compacted checkpoint for recovery.

This reuses the replay bound and the existing merge accounting calculation.
There is no additional persisted readiness flag or background refresh task.
