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
