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

package table_scan

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

type lateMaterializationTestReader struct {
	reads     int
	eagerRead bool
	closed    bool
}

func (r *lateMaterializationTestReader) Read(
	context.Context,
	[]string,
	*pbplan.Expr,
	*mpool.MPool,
	*batch.Batch,
) (bool, error) {
	r.eagerRead = true
	return true, nil
}

func (r *lateMaterializationTestReader) ReadWithFilter(
	_ context.Context,
	_ []string,
	earlyColumns []int,
	filter *engine.ReaderFilterRequest,
	mp *mpool.MPool,
	bat *batch.Batch,
) (bool, error) {
	r.reads++
	if r.reads > 1 {
		return true, nil
	}
	for i := int32(0); i < 4; i++ {
		if err := vector.AppendFixed(bat.Vecs[0], i, false, mp); err != nil {
			return false, err
		}
	}
	bat.SetRowCount(4)
	_, err := filter.Apply(bat, earlyColumns)
	return false, err
}

func (r *lateMaterializationTestReader) Close() error {
	r.closed = true
	return nil
}

func (*lateMaterializationTestReader) SetFilterZM(objectio.ZoneMap)           {}
func (*lateMaterializationTestReader) SetOrderBy([]*pbplan.OrderBySpec)       {}
func (*lateMaterializationTestReader) SetIndexParam(*pbplan.IndexReaderParam) {}
func (*lateMaterializationTestReader) GetOrderBy() []*pbplan.OrderBySpec      { return nil }

func lateTestCol(pos int32, typ types.Type) *pbplan.Expr {
	return &pbplan.Expr{
		Typ: plan.MakePlan2Type(&typ),
		Expr: &pbplan.Expr_Col{Col: &pbplan.ColRef{
			RelPos: 0,
			ColPos: pos,
		}},
	}
}

func lateTestCompare(t *testing.T, name string, pos int32, value int32) *pbplan.Expr {
	t.Helper()
	intType := types.T_int32.ToType()
	boolType := types.T_bool.ToType()
	fn, err := function.GetFunctionByName(context.Background(), name, []types.Type{intType, intType})
	require.NoError(t, err)
	return &pbplan.Expr{
		Typ: plan.MakePlan2Type(&boolType),
		Expr: &pbplan.Expr_F{F: &pbplan.Function{
			Func: &pbplan.ObjectRef{ObjName: name, Obj: fn.GetEncodedOverloadID()},
			Args: []*pbplan.Expr{
				lateTestCol(pos, intType),
				{
					Typ:  plan.MakePlan2Type(&intType),
					Expr: &pbplan.Expr_Lit{Lit: &pbplan.Literal{Value: &pbplan.Literal_I32Val{I32Val: value}}},
				},
			},
		}},
	}
}

func TestConfigureLateMaterialization(t *testing.T) {
	intType := types.T_int32.ToType()
	shortVarchar := types.New(types.T_varchar, 36, 0)
	blockSizedChar := types.New(types.T_char, 120, 0)
	wideVarchar := types.New(types.T_varchar, 1024, 0)
	textType := types.T_text.ToType()

	newScan := func(filterPos int32) *TableScan {
		return &TableScan{
			Attrs: []string{"filter_col", "short_value", "text_value", "wide_value"},
			Types: []pbplan.Type{
				plan.MakePlan2Type(&intType),
				plan.MakePlan2Type(&shortVarchar),
				plan.MakePlan2Type(&textType),
				plan.MakePlan2Type(&wideVarchar),
			},
			FilterExprs: []*pbplan.Expr{lateTestCol(filterPos, func() types.Type {
				switch filterPos {
				case 2:
					return textType
				default:
					return intType
				}
			}())},
			ctr: container{allFilterExecutors: []colexec.ExpressionExecutor{nil}},
		}
	}

	t.Run("filtered top N defers narrow payload alongside statement text", func(t *testing.T) {
		scan := newScan(0)
		scan.TopValueMsgTag = 1
		scan.Attrs = []string{"user", "statement_id", "statement", "account", "rows_read"}
		scan.Types = append(scan.Types, plan.MakePlan2Type(&intType))
		scan.RuntimeFilterExprs = []*pbplan.Expr{lateTestCol(3, wideVarchar)}
		scan.configureLateMaterialization()
		require.Equal(t, []int{0, 3}, scan.ctr.earlyColumns)
		require.Equal(t, []int{1, 2, 4}, scan.ctr.lateColumns)

		// Without a wide output, don't introduce a second read phase.
		scan.Types[2] = plan.MakePlan2Type(&shortVarchar)
		scan.configureLateMaterialization()
		require.Empty(t, scan.ctr.earlyColumns)
		require.Empty(t, scan.ctr.lateColumns)
	})

	t.Run("defers only wide output columns", func(t *testing.T) {
		scan := newScan(0)
		scan.configureLateMaterialization()
		require.Equal(t, []int{0, 1}, scan.ctr.earlyColumns)
		require.Equal(t, []int{2, 3}, scan.ctr.lateColumns)
	})

	t.Run("wide predicate column stays early", func(t *testing.T) {
		scan := newScan(2)
		scan.configureLateMaterialization()
		require.Equal(t, []int{0, 1, 2}, scan.ctr.earlyColumns)
		require.Equal(t, []int{3}, scan.ctr.lateColumns)
	})

	t.Run("defers bounded output whose full block payload is large", func(t *testing.T) {
		scan := &TableScan{
			Attrs: []string{"filter_col", "small_value", "block_sized_value"},
			Types: []pbplan.Type{
				plan.MakePlan2Type(&intType),
				plan.MakePlan2Type(&shortVarchar),
				plan.MakePlan2Type(&blockSizedChar),
			},
			FilterExprs: []*pbplan.Expr{lateTestCol(0, intType)},
			ctr:         container{allFilterExecutors: []colexec.ExpressionExecutor{nil}},
		}
		scan.configureLateMaterialization()
		require.Equal(t, []int{0, 1}, scan.ctr.earlyColumns)
		require.Equal(t, []int{2}, scan.ctr.lateColumns)
	})

	t.Run("unsupported reference stays eager", func(t *testing.T) {
		scan := newScan(0)
		scan.FilterExprs = []*pbplan.Expr{{Expr: &pbplan.Expr_Raw{Raw: &pbplan.RawColRef{}}}}
		scan.configureLateMaterialization()
		require.Empty(t, scan.ctr.earlyColumns)
		require.Empty(t, scan.ctr.lateColumns)
	})
}

func TestLateMaterializationCandidateUsesBlockPayload(t *testing.T) {
	belowThreshold := types.New(types.T_varchar, 95, 0)
	atThreshold := types.New(types.T_varchar, 96, 0)

	require.False(t, IsLateMaterializationCandidate(plan.MakePlan2Type(&belowThreshold)))
	require.True(t, IsLateMaterializationCandidate(plan.MakePlan2Type(&atThreshold)))
}

func TestLateMaterializationFilterPreservesOriginalSelections(t *testing.T) {
	proc := testutil.NewProc(t)
	intType := types.T_int32.ToType()
	textType := types.T_text.ToType()
	scan := &TableScan{
		Attrs: []string{"filter_col", "payload"},
		Types: []pbplan.Type{plan.MakePlan2Type(&intType), plan.MakePlan2Type(&textType)},
		FilterExprs: []*pbplan.Expr{
			lateTestCompare(t, ">", 0, 1),
			lateTestCompare(t, "<", 0, 4),
		},
	}
	require.NoError(t, scan.Prepare(proc))
	require.Equal(t, []int{0}, scan.ctr.earlyColumns)
	require.Equal(t, []int{1}, scan.ctr.lateColumns)

	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(intType, scan.mp(proc))
	bat.Vecs[1] = vector.NewVec(textType, scan.mp(proc))
	for i := int32(0); i < 5; i++ {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], i, false, scan.mp(proc)))
	}
	bat.SetRowCount(5)

	result, err := scan.applyReaderFilter(proc, bat, []int{0})
	require.NoError(t, err)
	require.False(t, result.All)
	require.Equal(t, []int64{2, 3}, result.RowList(nil))
	require.Equal(t, 2, bat.RowCount())
	require.Equal(t, []int32{2, 3}, vector.MustFixedColWithTypeCheck[int32](bat.Vecs[0]))
	require.Zero(t, bat.Vecs[1].Length())

	bat.Clean(scan.mp(proc))
	scan.Free(proc, false, nil)
	proc.Free()
	require.Zero(t, proc.GetMPool().CurrNB())
}

func TestLateMaterializationFilterSkipsUnloadedCharColumns(t *testing.T) {
	proc := testutil.NewProc(t)
	intType := types.T_int32.ToType()
	charType := types.New(types.T_char, 120, 0)
	scan := &TableScan{
		Attrs: []string{"filter_col", "late_char"},
		Types: []pbplan.Type{
			plan.MakePlan2Type(&intType),
			plan.MakePlan2Type(&charType),
		},
		FilterExprs: []*pbplan.Expr{lateTestCompare(t, ">", 0, 1)},
	}
	proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) {
		return "PAD_CHAR_TO_FULL_LENGTH", nil
	})
	require.NoError(t, scan.Prepare(proc))
	require.Equal(t, []int{0}, scan.ctr.earlyColumns)
	require.Equal(t, []int{1}, scan.ctr.lateColumns)

	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(intType, scan.mp(proc))
	bat.Vecs[1] = vector.NewVec(charType, scan.mp(proc))
	for i := int32(0); i < 4; i++ {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], i, false, scan.mp(proc)))
	}
	bat.SetRowCount(4)

	result, err := scan.applyReaderFilter(proc, bat, []int{0})
	require.NoError(t, err)
	require.Equal(t, []int64{2, 3}, result.RowList(nil))
	require.Equal(t, 2, bat.RowCount())
	require.Zero(t, bat.Vecs[1].Length(), "late CHAR vector must remain unloaded during filtering")

	bat.Clean(scan.mp(proc))
	scan.Free(proc, false, nil)
	proc.Free()
	require.Zero(t, proc.GetMPool().CurrNB())
}

func TestTableScanUsesLateMaterializationReader(t *testing.T) {
	intType := types.T_int32.ToType()
	textType := types.T_text.ToType()
	for _, tc := range []struct {
		name        string
		latePayload bool
		op          string
		bound       int32
		want        []int32
	}{
		{name: "dead late payload", latePayload: true, op: ">", bound: 10},
		{name: "fully loaded partial result", op: ">", bound: 1, want: []int32{2, 3}},
		{name: "fully loaded all rows", op: ">=", bound: 0, want: []int32{0, 1, 2, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProc(t)
			reader := &lateMaterializationTestReader{}
			scan := &TableScan{
				Reader:      reader,
				Attrs:       []string{"filter_col"},
				Types:       []pbplan.Type{plan.MakePlan2Type(&intType)},
				FilterExprs: []*pbplan.Expr{lateTestCompare(t, tc.op, 0, tc.bound)},
			}
			t.Cleanup(func() {
				scan.Free(proc, false, nil)
				proc.Free()
				require.Zero(t, proc.GetMPool().CurrNB())
			})
			if tc.latePayload {
				scan.Attrs = append(scan.Attrs, "payload")
				scan.Types = append(scan.Types, plan.MakePlan2Type(&textType))
			}
			require.NoError(t, scan.Prepare(proc))

			result, err := vm.Exec(scan, proc)
			require.NoError(t, err)
			if tc.want == nil {
				require.Nil(t, result.Batch)
				require.Zero(t, scan.ctr.buf.Vecs[0].Length())
				require.Zero(t, scan.ctr.buf.Vecs[1].Length())
			} else {
				require.NotNil(t, result.Batch)
				require.Equal(t, tc.want, vector.MustFixedColWithTypeCheck[int32](result.Batch.Vecs[0]))
				require.Equal(t, len(tc.want), result.Batch.RowCount())
				result, err = vm.Exec(scan, proc)
				require.NoError(t, err)
				require.Nil(t, result.Batch)
			}
			require.Equal(t, 2, reader.reads)
			require.False(t, reader.eagerRead)
			stats := scan.OpAnalyzer.GetOpStats()
			require.Equal(t, int64(1), stats.InputBlocks)
			require.Equal(t, int64(4), stats.InputRows)
			require.Equal(t, int64(16), stats.InputSize)
			require.Equal(t, int64(16), stats.ScanBytes)

			scan.Reset(proc, false, nil)
			require.True(t, reader.closed)
		})
	}
}

func TestProjectionColumnUses(t *testing.T) {
	for _, shape := range []string{"mixed", "single-batch-tag", "forward-priority", "domain", "membership", "domain-pass", "unknown"} {
		t.Run(shape, func(t *testing.T) {
			proc := testutil.NewProc(t)
			registry, err := mpool.NewAllocationAccountRegistry(1, 32)
			require.NoError(t, err)
			account, err := registry.Open(1 << 20)
			require.NoError(t, err)
			t.Cleanup(func() {
				require.Zero(t, account.Snapshot().Used)
				_, _, err := registry.CompleteTerminal(account)
				require.NoError(t, err)
			})
			allocation, err := proc.Mp().WithAccount(account, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
			require.NoError(t, err)
			typ := types.T_int32.ToType()
			scan := &TableScan{Types: []pbplan.Type{typ.PlanType(), typ.PlanType(), typ.PlanType()}, OutputAllocation: allocation, FilterExprs: []*pbplan.Expr{lateTestCompare(t, ">", 1, 0)}}
			scan.ProjectList = []*pbplan.Expr{lateTestCol(0, typ), lateTestCompare(t, ">", 1, 3)}
			if shape == "single-batch-tag" {
				scan.ProjectList[0].GetCol().RelPos = 7
				scan.ProjectList[1].GetF().Args[0].GetCol().RelPos = 9
			}
			if shape == "forward-priority" {
				scan.ProjectList = append(scan.ProjectList, lateTestCol(1, typ))
			}
			require.NoError(t, scan.PrepareProjection(proc))
			t.Cleanup(func() { scan.FreeProjection(proc) })
			if shape == "domain" || shape == "membership" || shape == "domain-pass" {
				scan.ctr.domainProbes = []localDomainProbeState{{column: 2, pass: shape == "domain-pass"}}
				if shape == "membership" {
					scan.ctr.readerFilter = &engine.ReaderFilterRequest{Membership: &engine.ReaderMembershipFilter{}}
				}
			}
			if shape == "unknown" {
				// An expression form whose column use is not understood keeps
				// every column owned.
				scan.ProjectList[0] = &pbplan.Expr{Typ: typ.PlanType(), Expr: &pbplan.Expr_Sub{Sub: &pbplan.SubqueryRef{}}}
			}
			scan.prepareColumnUses()
			if shape == "unknown" {
				require.Equal(t, []engine.ReaderColumnUse{engine.ReaderColumnOwned, engine.ReaderColumnOwned, engine.ReaderColumnOwned}, scan.ctr.columnUses)
				return
			}
			want := []engine.ReaderColumnUse{engine.ReaderColumnOwned, engine.ReaderColumnOwned, engine.ReaderColumnUnused}
			if shape == "domain" || shape == "membership" {
				want[2] = engine.ReaderColumnOwned
			}
			if shape == "membership" {
				require.Equal(t, []engine.ReaderColumnUse{engine.ReaderColumnOwned, engine.ReaderColumnOwned, engine.ReaderColumnUnused}, scan.ctr.readerFilter.Membership.ColumnUses)
			}
			require.Equal(t, want, scan.ctr.columnUses)
		})
	}
}
