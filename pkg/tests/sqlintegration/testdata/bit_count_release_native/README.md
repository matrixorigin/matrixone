The official Linux x86-64 v4.2.0, v4.2.7, v4.2.8, and v4.2.9
servers wrote these physical v1 archives with DUMP TABLE after flushing
their data and index relations. The manifests, objects, and READY markers
are original. Each manifest contains the original CREATE TABLE.

The oldest release emitted a DATE/TIME(6)/DATETIME(6)/TIMESTAMP(6) layout
and a DOUBLE DEFAULT that folded to 1. The v4.2.7 archive preserves
the result 62 for BIT_COUNT(CAST(-d AS DOUBLE)) with d = 3.9.
The v4.2.8 archive includes a DATETIME component in the primary key
and a TIME/DATETIME secondary index. The v4.2.9 archive includes
YEAR, BOOL, UUID, BINARY and VARBINARY alongside the generated column.
