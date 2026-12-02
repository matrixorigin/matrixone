# Released RANDOM_BYTES CHECK dump

The official MatrixOne v4.2.8 Linux amd64 release at
`10d204b8763f19b2b37ba2147d1d4c1a7828d6d4` wrote this v1 archive.
The manifest, READY marker, and flushed object are unchanged.

The CHECK compares LENGTH(RANDOM_BYTES(bytes)) with a TINYINT. The release
narrowed the length before comparing, so a length of 256 failed with error
1690. The DUMP/LOAD BVT restores into a missing table and verifies that the
existing row, accepted writes, and the released range error are preserved.
