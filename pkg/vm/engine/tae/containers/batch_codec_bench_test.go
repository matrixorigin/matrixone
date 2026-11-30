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

package containers

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

// The append command's batches are in the WAL: their bytes must not change.
// The hash was computed with containers.Batch.WriteTo, which this replaced.
func TestWriteBatchGolden(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	bat := batch.NewBatchWithAttr(0)
	defer bat.Close()
	ints := MakeVector(types.T_int64.ToType(), mp)
	strs := MakeVector(types.T_varchar.ToType(), mp)
	for i := range 100 {
		ints.MustAppendValue(int64(i*7), i%9 == 0)
		strs.MustAppendValue([]byte(fmt.Sprintf("value-%d-longer-than-an-inline-varlena", i)), i%11 == 0)
	}
	bat.AddVector("id", ints)
	bat.AddVector("name", strs)
	for _, i := range []int{3, 64, 99} {
		bat.Delete(i, mp)
	}
	var w bytes.Buffer
	_, err := WriteBatch(bat, &w)
	require.NoError(t, err)
	sum := sha256.Sum256(w.Bytes())
	require.Equal(t, "7ff486e21786b420dbacc3eae3dd10694c36c0bfde304dfa9a111e36958d5af5", hex.EncodeToString(sum[:]))

	got := batch.NewBatchWithAttr(0)
	defer got.Close()
	_, err = ReadBatch(got, bytes.NewReader(w.Bytes()))
	require.NoError(t, err)
	require.True(t, bat.Equals(got))
}

func benchBatch(b *testing.B, cols int, mp *mpool.MPool) ([]string, []Vector) {
	attrs := make([]string, cols)
	vecs := make([]Vector, cols)
	for i := range cols {
		attrs[i] = fmt.Sprintf("column_name_%04d", i)
		vecs[i] = MakeVector(types.T_int64.ToType(), mp)
		for r := range 64 {
			vecs[i].MustAppendValue(int64(r), false)
		}
	}
	b.Cleanup(func() {
		for _, v := range vecs {
			ReleaseVector(v)
		}
	})
	return attrs, vecs
}

func BenchmarkAttrBatch(b *testing.B) {
	for _, cols := range []int{4, 16, 100, 1000} {
		mp := mpool.MustNewZero()
		attrs, vecs := benchBatch(b, cols, mp)
		build := func() (bat *batch.BatchWithAttr) {
			bat = batch.NewBatchWithAttr(0)
			for i := range attrs {
				bat.AddVector(attrs[i], vecs[i])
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
		b.Run(fmt.Sprintf("lookup_all/cols_%d", cols), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				for _, attr := range attrs {
					if bat.GetVectorByName(attr) == nil {
						b.Fatal()
					}
				}
			}
		})
		b.Run(fmt.Sprintf("write/cols_%d", cols), func(b *testing.B) {
			b.ReportAllocs()
			var w bytes.Buffer
			for b.Loop() {
				w.Reset()
				if _, err := WriteBatch(bat, &w); err != nil {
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
