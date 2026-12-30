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

Use the newest committed window with a matching, readable snapshot and
account index that can be continued without a gap. The account index omits
parent and logical table links. Rebuild them from the retained `mo_tables`
objects before using that catalog. Restart and backup use the same roots:

- the compacted checkpoint, when available
- the latest finished global checkpoint, when available
- finished incrementals after the compacted end, or after the global end
  when there is no compacted checkpoint, or from the beginning otherwise

Select history at the saved catalog cut as well as for table snapshots and
PITR. The cut is a point, not the start of another PITR interval. A snapshot
created after that cut can still need a physical generation dropped in the
suffix. Backup must include the objects needed to recover these links.
A failed required read is an error. Guessing the owner can cause the GC of
a protected child or a generation replaced by TRUNCATE.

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
