The official Linux x86-64 v4.2.8 (`10d204b`) and v4.2.9 (`6c05e42`)
servers wrote these v1 archives with DUMP TABLE. The manifests, objects, and
READY markers are unmodified. The manifest records each original CREATE.

The v4.2.8 DATE fixture uses a composite primary key and a secondary index
over the DATE column. The source table and its index relation were flushed
before DUMP. The v4.2.9 DATE fixture has a nullable, unindexed DATE column.

The numeric DEFAULTs folded to 1 for the v4.2.8 DOUBLE destination and 63
for the v4.2.9 BIGINT destination with a scientific-notation input. Each
source inserted an omitted value, an explicit override of 7, and NULL.
The v4.2.8 string-cast DEFAULT is a control for unproven coercion.
