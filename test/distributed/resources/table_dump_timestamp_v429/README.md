These physical v1 archives were written by the official Linux amd64
MatrixOne v4.2.9 binary at `6c05e42`. Each original archive retains its
manifest, READY marker, and flushed data object.

The tables use a nullable TIMESTAMP(6) with a no-argument CURRENT_TIMESTAMP
default, the same clock call inside an explicit DATETIME(6) cast, and an
explicit three-digit CURRENT_TIMESTAMP default. BVT checks the archived row
and the default evaluated by a new insert after release-qualified LOAD.
