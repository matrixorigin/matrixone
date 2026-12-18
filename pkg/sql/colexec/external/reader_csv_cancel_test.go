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

package external

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

func TestExternalTextScanContextError(t *testing.T) {
	for _, input := range []struct {
		format string
		shape  string
		data   string
	}{
		{tree.CSV, "", "1\n2\n"},
		{tree.JSONLINE, tree.OBJECT, "{\"id\":1}\n{\"id\":2}\n"},
	} {
		for _, tc := range []struct {
			name    string
			wantErr error
		}{
			{"canceled", context.Canceled},
			{"deadline", context.DeadlineExceeded},
			{"eof", nil},
		} {
			t.Run(input.format+"/"+tc.name, func(t *testing.T) {
				proc := testutil.NewProcess(t)
				op := &External{Es: &ExternalParam{
					ExParamConst: ExParamConst{
						Attrs:         []plan.ExternAttr{{ColName: "id"}},
						Cols:          []*plan.ColDef{{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}}},
						ColumnListLen: 1,
						Extern: &tree.ExternParam{
							ExParamConst: tree.ExParamConst{
								ScanType: tree.INLINE,
								Format:   input.format,
								Data:     input.data,
								Tail:     &tree.TailParameter{},
							},
							ExParam: tree.ExParam{JsonData: input.shape},
						},
					},
					ExParam: ExParam{Fileparam: &ExFileparam{}},
				}}
				t.Cleanup(func() { op.Free(proc, tc.wantErr != nil, tc.wantErr) })
				require.NoError(t, op.Prepare(proc))

				// Opening an inline source does not consume the query context.
				// The row reader observes cancellation on the first Call.
				switch tc.wantErr {
				case context.Canceled:
					ctx, cancel := context.WithCancel(proc.Ctx)
					proc.Ctx = ctx
					cancel()
				case context.DeadlineExceeded:
					ctx, cancel := context.WithDeadline(proc.Ctx, time.Time{})
					defer cancel()
					proc.Ctx = ctx
				}

				result, err := op.Call(proc)
				if tc.wantErr != nil {
					require.ErrorIs(t, err, tc.wantErr)
					require.Nil(t, result.Batch)
					return
				}
				require.NoError(t, err)
				require.Equal(t, vm.ExecNext, result.Status)
				require.NotNil(t, result.Batch)
				require.Equal(t, 2, result.Batch.RowCount())
				require.Equal(t, []int64{1, 2}, vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0]))
				result, err = op.Call(proc)
				require.NoError(t, err)
				require.Equal(t, vm.ExecStop, result.Status)
			})
		}
	}
}
