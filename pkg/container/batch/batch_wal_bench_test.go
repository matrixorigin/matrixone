// Copyright 2026 Matrix Origin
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

package batch

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// The append command's batches are in the WAL: their bytes must not change.
// The hash was computed with containers.Batch.WriteTo, which this replaced.
func TestWriteWALGolden(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	bat := NewBatchWithDeletes(0)
	defer bat.Close()
	ints := vector.NewVec(types.T_int64.ToType(), mp)
	strs := vector.NewVec(types.T_varchar.ToType(), mp)
	for i := range 100 {
		ints.MustAppendValue(int64(i*7), i%9 == 0)
		strs.MustAppendValue([]byte(fmt.Sprintf("value-%d-longer-than-an-inline-varlena", i)), i%11 == 0)
	}
	bat.AddVector(ints)
	bat.AddVector(strs)
	for _, i := range []int{3, 64, 99} {
		bat.Delete(i, mp)
	}
	var w bytes.Buffer
	attrs := []string{"id", "name"}
	_, err := bat.WriteWAL(&w, attrs, mp)
	require.NoError(t, err)
	sum := sha256.Sum256(w.Bytes())
	require.Equal(t, "7ff486e21786b420dbacc3eae3dd10694c36c0bfde304dfa9a111e36958d5af5", hex.EncodeToString(sum[:]))

	got, names, n, err := ReadWAL(bytes.NewReader(w.Bytes()), mp)
	require.NoError(t, err)
	defer got.Close()
	require.Equal(t, int64(w.Len()), n)
	require.Equal(t, attrs, names)
	require.True(t, bat.Equals(got))
}

func benchBatch(b *testing.B, cols int, mp *mpool.MPool) ([]string, []*vector.Vector) {
	attrs := make([]string, cols)
	vecs := make([]*vector.Vector, cols)
	for i := range cols {
		attrs[i] = fmt.Sprintf("column_name_%04d", i)
		vecs[i] = vector.NewVec(types.T_int64.ToType(), mp)
		for r := range 64 {
			vecs[i].MustAppendValue(int64(r), false)
		}
	}
	b.Cleanup(func() {
		for _, v := range vecs {
			vector.ReleaseVector(v)
		}
	})
	return attrs, vecs
}

func BenchmarkAttrBatch(b *testing.B) {
	for _, cols := range []int{4, 16, 100, 1000} {
		mp := mpool.MustNewZero()
		attrs, vecs := benchBatch(b, cols, mp)
		build := func() (bat *BatchWithDeletes) {
			bat = NewBatchWithDeletes(0)
			for i := range attrs {
				bat.AddVector(vecs[i])
			}
			return
		}
		bat := build()
		b.Run(fmt.Sprintf("build/cols_%d", cols), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				build()
			}
		})
		b.Run(fmt.Sprintf("write/cols_%d", cols), func(b *testing.B) {
			b.ReportAllocs()
			var w bytes.Buffer
			for b.Loop() {
				w.Reset()
				if _, err := bat.WriteWAL(&w, attrs, mp); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("clone/cols_%d", cols), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				bat.CloneWindow(0, 64, mp).Close()
			}
		})
	}
}

// A record cut short anywhere is an error, with the part that could be read.
func TestReadWALTruncated(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	bat := deletesTestBatch(t, mp, 2, 70)
	bat.Delete(3, mp)
	var w bytes.Buffer
	_, err := bat.WriteWAL(&w, []string{"a"}, mp)
	require.Error(t, err, "a name for each column")
	require.Zero(t, w.Len())
	_, err = bat.WriteWAL(&w, []string{"a", "b"}, mp)
	require.NoError(t, err)
	bat.Close()
	for size := range w.Len() {
		got, _, _, err := ReadWAL(bytes.NewReader(w.Bytes()[:size]), mp)
		require.Error(t, err, "%d bytes", size)
		require.LessOrEqual(t, len(got.Vecs), 2)
		for _, vec := range got.Vecs {
			require.Equal(t, 70, vec.Length())
		}
		got.Close()
		require.Zero(t, mp.CurrNB())
	}
}
