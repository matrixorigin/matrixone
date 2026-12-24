// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ioutil

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

// undecodableFS cuts the header of the last column of every read.
type undecodableFS struct {
	*releaseTrackingFS
}

func (f *undecodableFS) Read(ctx context.Context, v *fileservice.IOVector) error {
	if err := f.releaseTrackingFS.Read(ctx, v); err != nil {
		return err
	}
	last := &v.Entries[len(v.Entries)-1]
	last.CachedData = undecodableData{last.CachedData}
	return nil
}

type undecodableData struct {
	fscache.Data
}

func (d undecodableData) Bytes() []byte {
	return d.Data.Bytes()[:objectio.IOEntryHeaderSize-1]
}

// The release functions of a block reader release once. A second call must also
// leave the next read alone, which may be using the same entry slice by then.
func TestBlockReaderReleasesColumnsOnce(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(2)
	for i := range bat.Vecs {
		bat.Vecs[i] = vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(bat.Vecs[i], int64(40+i), false, mp))
	}
	bat.SetRowCount(1)
	defer bat.Clean(mp)
	writer := ConstructWriter(0, []uint16{0, 1}, -1, false, false, fs)
	_, err := writer.WriteBatch(bat)
	require.NoError(t, err)
	_, _, err = writer.WriteSubBatch(bat, objectio.CkpMetaStart)
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats()

	cols, typs := []uint16{0, 1}, []types.Type{types.T_int64.ToType(), types.T_int64.ToType()}
	open := func(t *testing.T, fs fileservice.FileService) *BlockReader {
		r, err := NewObjectReader(fs, stats.ObjectLocation())
		require.NoError(t, err)
		_, err = r.LoadObjectMeta(ctx, mp)
		require.NoError(t, err)
		return r
	}
	type load func(*BlockReader) ([]*batch.Batch, func(), error)
	loads := map[string]load{
		"LoadColumns": func(r *BlockReader) ([]*batch.Batch, func(), error) {
			b, release, err := r.LoadColumns(ctx, cols, typs, 0, mp)
			return []*batch.Batch{b}, release, err
		},
		"LoadSubColumns": func(r *BlockReader) ([]*batch.Batch, func(), error) {
			return r.LoadSubColumns(ctx, cols, typs, 0, mp)
		},
	}
	for name, load := range loads {
		t.Run(name, func(t *testing.T) {
			tracking := &releaseTrackingFS{FileService: fs}
			r := open(t, tracking)
			before := tracking.outstanding.Load()
			_, release, err := load(r)
			require.NoError(t, err)
			require.Equal(t, before+2, tracking.outstanding.Load())
			release()
			require.Equal(t, before, tracking.outstanding.Load())

			bats, releaseNext, err := load(r)
			require.NoError(t, err)
			release()
			require.Equal(t, before+2, tracking.outstanding.Load())
			require.Len(t, bats, 1)
			require.Equal(t, int64(40), vector.GetFixedAtNoTypeCheck[int64](bats[0].Vecs[0], 0))
			require.Equal(t, int64(41), vector.GetFixedAtNoTypeCheck[int64](bats[0].Vecs[1], 0))
			releaseNext()
			require.Equal(t, before, tracking.outstanding.Load())
		})
	}

	// LoadColumns releases on its own error and still returns the function.
	t.Run("LoadColumns after an error", func(t *testing.T) {
		tracking := &releaseTrackingFS{FileService: fs}
		r := open(t, tracking)
		r.reader = open(t, &undecodableFS{tracking}).reader
		before := tracking.outstanding.Load()
		_, release, err := r.LoadColumns(ctx, cols, typs, 0, mp)
		require.Error(t, err)
		require.Equal(t, before, tracking.outstanding.Load())
		release()
		require.Equal(t, before, tracking.outstanding.Load())
	})
}
