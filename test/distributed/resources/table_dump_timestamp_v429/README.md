The ts_nullable, ts_nested and ts_explicit physical v1 archives were written by the official Linux amd64
MatrixOne v4.2.9 binary at `6c05e42`. Each original archive retains its
manifest, READY marker, and flushed data object.

The tables use a nullable TIMESTAMP(6) with a no-argument CURRENT_TIMESTAMP
default, the same clock call inside an explicit DATETIME(6) cast, and an
explicit three-digit CURRENT_TIMESTAMP default. BVT checks the archived row
and the default evaluated by a new insert after release-qualified LOAD.

The official Linux arm64 v4.2.9 binary at the same commit wrote ts_combined
in UTC. Its first row has a 412482-microsecond clock. The pre-epoch string
returns NULL, so IFNULL uses those microseconds. UNIX_TIMESTAMP applied to
the same clock returns integer seconds even when stored in DECIMAL(38,6).
The original manifest, READY and data object are unchanged.
