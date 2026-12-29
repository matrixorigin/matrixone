# GC window fixtures from v4.2.9

These files were written by the unmodified [v4.2.9 GC window writer](https://github.com/matrixorigin/matrixone/blob/6c05e42f9f660a207077b050b8ec285ccf3f8103/pkg/vm/engine/tae/db/gc/v3/window.go#L359-L407)
at commit `6c05e42f9f660a207077b050b8ec285ccf3f8103`, using Go 1.26.4
on darwin/arm64. The release checkout built its own native libraries with
`make cgo`. A test-only Go overlay added the driver below to the release
GC package. No production files or object writers were substituted.

Both windows contain a single synthetic ObjectStats with row count 321.
The first has only the stats block. The second has a GCS1 scan range.
Neither certifies catalog coverage. Keep these bytes fixed when changing
the reader. Regeneration may produce different object identifiers.

| File | SHA-256 |
| --- | --- |
| gc_1-0_10-0.ckp | e224ed06877c3b10f3f24044f69abdef2cd247dcd781176fc3c3f18f7028564d |
| gc_11-0_20-0.ckp | 8d37d6306e876f1df7721a6a260481721b76cdcad7e7685f6fbd83b8065b03e1 |

To reproduce, use the pinned release, set `COMPAT_DIR` to an empty
directory and run `TestWriteReleasedGCWindows` in
`pkg/vm/engine/tae/db/gc/v3` with the following test file.

```go
package gc

import (
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/stretchr/testify/require"
	"os"
	"testing"
)

func TestWriteReleasedGCWindows(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewFileService(ctx, fileservice.Config{Name: "compat", Backend: "DISK", DataDir: os.Getenv("COMPAT_DIR"), Cache: fileservice.DisabledCacheConfig}, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	var stat objectio.ObjectStats
	require.NoError(t, objectio.SetObjectStatsRowCnt(&stat, 321))
	for _, from := range []int64{1, 11} {
		w := NewGCWindow(mp, fs)
		defer w.Close()
		w.tsRange.start, w.tsRange.end = types.BuildTS(from, 0), types.BuildTS(from+9, 0)
		if from == 11 {
			w.scanRange = gcScanRange{w.tsRange.start, w.tsRange.end}
		}
		_, err = w.writeMetaForRemainings(ctx, []objectio.ObjectStats{stat})
		require.NoError(t, err)
	}
}
```
