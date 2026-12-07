// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package colexec_test

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/intersect"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/intersectall"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/minus"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

func TestSetOperatorsUsePhysicalEqualityAndRetainPayload(t *testing.T) {
	for _, tc := range []struct {
		name string
		new  func() vm.Operator
		want []int64
	}{
		{"intersect", func() vm.Operator { op := intersect.NewArgument(); op.HashKey = []int32{1}; return op }, []int64{10}},
		{"intersect all", func() vm.Operator { op := intersectall.NewArgument(); op.HashKey = []int32{1}; return op }, []int64{10, 11}},
		{"minus", func() vm.Operator { op := minus.NewArgument(); op.HashKey = []int32{1}; return op }, []int64{20}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			op := tc.new()
			for attempt := 0; attempt < 2; attempt++ {
				makeBatch := func(payload, key []int64) *batch.Batch {
					return testutil.NewBatchWithVectors([]*vector.Vector{
						testutil.NewVector(len(payload), types.T_int64.ToType(), proc.Mp(), false, payload),
						testutil.NewVector(len(key), types.T_int64.ToType(), proc.Mp(), false, key),
					}, nil)
				}
				left := colexec.NewMockOperator().WithBatchs([]*batch.Batch{makeBatch([]int64{10, 11, 20}, []int64{1, 1, 2})})
				right := colexec.NewMockOperator().WithBatchs([]*batch.Batch{makeBatch([]int64{99, 98}, []int64{1, 1})})
				op.AppendChild(left)
				op.AppendChild(right)
				require.NoError(t, op.Prepare(proc))
				var got []int64
				for {
					result, err := vm.Exec(op, proc)
					require.NoError(t, err)
					if result.Batch == nil || result.Batch.IsEmpty() {
						break
					}
					got = append(got, vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0])...)
				}
				require.Equal(t, tc.want, got)
				op.Reset(proc, false, nil)
				left.Free(proc, false, nil)
				right.Free(proc, false, nil)
				op.GetOperatorBase().Children = nil
			}
			op.Free(proc, false, nil)
			op.Release()
			proc.Free()
			require.Zero(t, proc.Mp().CurrNB())
		})
	}
}
