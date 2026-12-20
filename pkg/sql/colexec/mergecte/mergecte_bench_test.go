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

package mergecte

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// BenchmarkMergeCTEWholeRowDistinct filters 32 rounds of 8192 rows of
// (start, end, hops). Half of the rows of a round repeat the round before.
func BenchmarkMergeCTEWholeRowDistinct(b *testing.B) {
	benchmarkMergeCTEDistinct(b, NewArgument().WithNodeCnt(1).WithDistinct(true))
}

// BenchmarkMergeCTEDedupKeys filters the same rows by (start, end).
func BenchmarkMergeCTEDedupKeys(b *testing.B) {
	benchmarkMergeCTEDistinct(b, NewArgument().WithNodeCnt(1).WithDistinct(true).WithDedupKeys([]int32{0, 1}))
}

func benchmarkMergeCTEDistinct(b *testing.B, arg *MergeCTE) {
	const rounds, rows = 32, 8192
	proc := testutil.NewProcessWithOwnedMPool(b, "", mpool.MustNewZero())
	defer proc.Free()
	defer arg.Release()
	batches := make([]*batch.Batch, rounds)
	for r := range batches {
		bat := batch.NewWithSize(3)
		for i := range bat.Vecs {
			bat.Vecs[i] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
		}
		for i := 0; i < rows; i++ {
			end := int64(r*rows/2 + i)
			for col, value := range []int64{end % 64, end, end % 7} {
				require.NoError(b, vector.AppendFixed(bat.Vecs[col], value, false, proc.Mp()))
			}
		}
		bat.SetRowCount(rows)
		batches[r] = bat
		defer bat.Clean(proc.Mp())
	}
	b.SetBytes(rounds * rows * 24)
	b.ReportAllocs()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		if err := arg.Prepare(proc); err != nil {
			b.Fatal(err)
		}
		for _, bat := range batches {
			if _, err := arg.ctr.cacheBatch(proc, arg.OpAnalyzer, bat); err != nil {
				b.Fatal(err)
			}
		}
		arg.Reset(proc, false, nil)
	}
	b.StopTimer()
	arg.Free(proc, false, nil)
}
