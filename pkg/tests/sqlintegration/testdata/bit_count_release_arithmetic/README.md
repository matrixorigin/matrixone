The official Linux amd64 v4.2.8 (`10d204b`) and v4.2.9 (`6c05e42`)
releases wrote these physical v1 archives. Each release ran the CREATE TABLE
from its manifest, inserted `(id,d)` rows `(1,3.9),(2,NULL),(3,-0.6)`, flushed
`bit_count_release.t` with `mo_ctl('dn','flush','bit_count_release.t')`, and
ran DUMP TABLE. The archives retain the original manifests and objects.

On both writers, the direct, nested stored, and virtual columns read
`(1,4,2)` for id 1, all NULL for id 2, and `(64,130,65)` for id 3.
The manifests have the same numeric schema fingerprint.

The `subtraction_v428` and `between_v429` directories contain matching physical
v1 archives from the official v4.2.8 and v4.2.9 Linux x86-64 releases.
The manifest records the original CREATE. The subtraction fixture uses
`(1,3.9),(2,-0.6),(3,NULL),(4,0.0)` for `id,d`. The BETWEEN fixture uses
`(1,3.9),(2,1.0),(3,NULL),(4,0.0)`. Both tables were flushed before DUMP.
