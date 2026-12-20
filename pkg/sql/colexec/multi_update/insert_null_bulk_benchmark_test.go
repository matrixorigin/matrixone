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

package multi_update

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func BenchmarkCheckNullAndInsertUniqueVarchar200(b *testing.B) {
	for _, rows := range []int{4096, 16384} {
		b.Run(strconv.Itoa(rows), func(b *testing.B) {
			proc := testutil.NewProcess(b)
			ctrl := gomock.NewController(b)
			mp := proc.Mp()
			updateCtx := &MultiUpdateCtx{
				TableDef:   &plan.TableDef{Name: "t_unit"},
				InsertCols: []int{1, 3},
			}
			writes := 0
			writtenRows := 0
			rel := mock_frontend.NewMockRelation(ctrl)
			rel.EXPECT().Write(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, bat *batch.Batch, _ []string) error {
					if bat.RowCount() != rows-1 {
						return fmt.Errorf("got %d survivor rows, want %d", bat.RowCount(), rows-1)
					}
					writes++
					writtenRows += bat.RowCount()
					return nil
				}).AnyTimes()
			info := &updateCtxInfo{Source: rel, tableType: UpdateUniqueIndexTable}
			op := &MultiUpdate{
				MultiUpdateCtx: []*MultiUpdateCtx{updateCtx},
				ctr: container{
					updateCtxInfos: map[string]*updateCtxInfo{"t_unit": info},
					action:         actionInsert,
				},
			}
			op.addAffectedRowsFunc = op.doAddAffectedRows

			input := batch.NewWithSize(4)
			input.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
			input.Vecs[1] = vector.NewVec(types.New(types.T_varchar, 200, 0), mp)
			input.Vecs[2] = vector.NewVec(types.T_int32.ToType(), mp)
			input.Vecs[3] = vector.NewVec(types.T_int64.ToType(), mp)
			for row := 0; row < rows; row++ {
				value := strconv.Itoa(1000000 + row + 1)
				value = strings.Repeat("x", 200-len(value)) + value
				if err := vector.AppendBytes(input.Vecs[1], []byte(value), row == 0, mp); err != nil {
					b.Fatal(err)
				}
				if err := vector.AppendFixed(input.Vecs[3], int64(row+1), false, mp); err != nil {
					b.Fatal(err)
				}
			}
			input.SetRowCount(rows)

			insertBuf := batch.NewWithSize(2)
			insertBuf.Vecs[0] = vector.NewVec(*input.Vecs[1].GetType(), mp)
			insertBuf.Vecs[1] = vector.NewVec(*input.Vecs[3].GetType(), mp)
			op.ctr.insertBuf = []*batch.Batch{insertBuf}
			b.Cleanup(func() {
				input.Clean(mp)
				op.Free(proc, false, nil)
				proc.Free()
			})

			analyzer := process.NewTempAnalyzer()
			if err := op.check_null_and_insert_table(proc, analyzer, updateCtx, input, insertBuf); err != nil {
				b.Fatal(err)
			}
			if writes != 1 || writtenRows != rows-1 {
				b.Fatalf("warmup wrote %d batches/%d rows", writes, writtenRows)
			}
			if got := analyzer.GetOpStats().WrittenRows; got != int64(rows-1) {
				b.Fatalf("warmup analyzer rows = %d", got)
			}
			writes = 0
			writtenRows = 0
			analyzer.Reset()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := op.check_null_and_insert_table(proc, analyzer, updateCtx, input, insertBuf); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			if writes != b.N || writtenRows != b.N*(rows-1) {
				b.Fatalf("measured writes = %d batches/%d rows, b.N = %d", writes, writtenRows, b.N)
			}
			if got, want := analyzer.GetOpStats().WrittenRows, int64(b.N*(rows-1)); got != want {
				b.Fatalf("analyzer rows = %d, want %d", got, want)
			}
		})
	}
}
