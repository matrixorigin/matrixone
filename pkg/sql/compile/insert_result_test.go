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

package compile

import (
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/updateunique"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestInsertActionCounts(t *testing.T) {
	// A negative count means the plan has no such filter or writer.
	counter := func(n int64) *atomic.Uint64 {
		if n < 0 {
			return nil
		}
		v := &atomic.Uint64{}
		v.Store(uint64(n))
		return v
	}
	for _, tc := range []struct {
		name                                    string
		source, checked, fk, replacements       int64
		physical, affected, records, duplicates uint64
		warnings                                uint64
		codes                                   []uint16
	}{
		{"CHECK only", 1, 0, -1, -1, 0, 0, 0, 0, 1, []uint16{3819}},
		{"FK only", 1, -1, 0, -1, 0, 0, 1, 1, 1, []uint16{1452}},
		{"duplicate only", 2, -1, -1, -1, 1, 1, 2, 1, 1, []uint16{1062}},
		{"one of each", 4, 3, 2, -1, 1, 1, 3, 2, 3, []uint16{3819, 1452, 1062}},
		{"retention limit", 1000000, 999999, 999998, -1, 0, 0, 999999, 999999, 1000000, []uint16{3819, 1452, 1062}},
		{"REPLACE within batch", 2, -1, -1, 1, 1, 3, 2, 1, 0, nil},
		{"REPLACE existing row", 2, -1, -1, 2, 3, 3, 2, 1, 0, nil},
		{"REPLACE both", 2, -1, -1, 1, 2, 4, 2, 2, 0, nil},
		{"REPLACE two conflicting old keys", 1, -1, -1, 1, 3, 3, 1, 2, 0, nil},
		{"REPLACE intersecting keys", 3, -1, -1, 1, 1, 5, 3, 2, 0, nil},
		{"REPLACE intersecting keys with stored rows", 3, -1, -1, 1, 4, 8, 3, 5, 0, nil},
		{"REPLACE empty SELECT", 0, -1, -1, 0, 0, 0, 0, 0, 0, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := newRunLifecycleCompile(t)
			defer c.Release()
			parent := process.NewWarningDiagnosticBatch(3, true, process.NewWarningDiagnosticBudget(4096))
			defer parent.Discard()
			c.proc.SetWarningDiagnosticBatch(parent)
			c.insertCounts = insertRowCounts{
				source: counter(tc.source), afterChecks: counter(tc.checked),
				afterFK: counter(tc.fk), replaceInserts: counter(tc.replacements),
			}
			owner := &allocationLifecycleOwnerOperator{MockOperator: colexec.NewMockOperator()}
			owner.WithEndOfDataCallback(func() { c.addAffectedRows(tc.physical) })
			scope := newScope(Normal)
			scope.Proc, scope.RootOp = c.proc.NewNoContextChildProc(0), owner
			c.scopes = []*Scope{scope}
			c.anal.qry = c.pn.GetQuery()
			result, err := c.Run(0)
			require.NoError(t, err)
			require.Equal(t, tc.affected, result.AffectRows)
			require.Equal(t, &util.InsertRows{Records: tc.records, Duplicates: tc.duplicates}, result.Insert)
			total, records, budget, charge, _ := parent.Take()
			budget.Release(charge)
			require.Equal(t, tc.warnings, total)
			var codes []uint16
			for _, record := range records {
				require.Equal(t, "Warning", record.Level)
				codes = append(codes, record.Code)
			}
			require.Equal(t, tc.codes, codes)
			before := c.insertCounts
			require.NoError(t, c.Reset(c.proc, time.Now(), nil, "execute prepared_dml"))
			require.Equal(t, before, c.insertCounts)
			for _, v := range []*atomic.Uint64{before.source, before.afterChecks, before.afterFK, before.replaceInserts} {
				if v != nil {
					require.Zero(t, v.Load())
				}
			}
		})
	}
}

func TestInsertIgnoreSingletonCheckBeforeForeignKey(t *testing.T) {
	for _, tc := range []struct {
		checked uint64
		code    uint16
	}{
		{0, 3819},
		{1, 1452},
	} {
		c, _ := newRunLifecycleCompile(t)
		defer c.Release()
		parent := process.NewWarningDiagnosticBatch(3, true, process.NewWarningDiagnosticBudget(4096))
		defer parent.Discard()
		c.proc.SetWarningDiagnosticBatch(parent)
		c.insertCounts = insertRowCounts{
			source: &atomic.Uint64{}, afterChecks: &atomic.Uint64{},
			afterFK: &atomic.Uint64{}, afterUnique: &atomic.Uint64{},
			fkGaps: &ordinalGaps{}, allGaps: &ordinalGaps{},
		}
		c.insertCounts.source.Store(1)
		c.insertCounts.afterChecks.Store(tc.checked)
		result := &util.RunResult{}
		require.NoError(t, c.finishInsertRows(result))
		c.finishWarnings(true)
		require.Zero(t, result.AffectRows)
		total, records, budget, charge, _ := parent.Take()
		budget.Release(charge)
		require.EqualValues(t, 1, total)
		require.Len(t, records, 1)
		require.Equal(t, tc.code, records[0].Code)
	}
}

func TestReplaceDistinctOldRows(t *testing.T) {
	c := &Compile{insertCounts: insertRowCounts{
		source: &atomic.Uint64{}, replaceInserts: &atomic.Uint64{}, replaceDeletes: &atomic.Uint64{},
	}}
	c.insertCounts.source.Store(2)
	c.insertCounts.replaceInserts.Store(1)
	c.insertCounts.replaceDeletes.Store(1)
	// Both inputs conflict with the same stored UNIQUE value. KeepLast
	// retains a second delete marker, but the old row only existed once.
	result := &util.RunResult{AffectRows: 3}
	require.NoError(t, c.finishInsertRows(result))
	require.EqualValues(t, 4, result.AffectRows)
	require.Equal(t, &util.InsertRows{Records: 2, Duplicates: 2}, result.Insert)
	c.insertCounts.reset()
	require.Zero(t, c.insertCounts.replaceDeletes.Load())
}

func TestInvalidInsertActionCounts(t *testing.T) {
	r := insertRowCounts{source: &atomic.Uint64{}, afterFK: &atomic.Uint64{}}
	r.afterFK.Store(1)
	c := &Compile{insertCounts: r}
	require.Error(t, c.finishInsertRows(&util.RunResult{}))
	c.insertCounts = insertRowCounts{source: r.source, replaceInserts: &atomic.Uint64{}}
	r.source.Store(math.MaxUint64)
	require.Error(t, c.finishInsertRows(&util.RunResult{}))
	require.Nil(t, c.warningBatch.Load())
}

// A hidden index writer publishes no affected rows. Its REPLACE writer must
// not get the insert/delete counters whose reconciliation requires them.
func TestCompileReplaceCountsOnlyUserTargets(t *testing.T) {
	for _, tc := range []struct {
		table   string
		counted bool
	}{
		{"t", true},
		{catalog.SecondaryIndexTableNamePrefix + "01a2724e-5ed2-7994-932d-bc09e29213d4", false},
		{catalog.UniqueIndexTableNamePrefix + "01a2724e-5ed2-7968-9bb8-7ca59aac8f4a", false},
	} {
		t.Run(tc.table, func(t *testing.T) {
			c := newCompileForShuffleGroupTest(t)
			// TP keeps the writer directly above its input scope.
			c.execType = plan2.ExecTypeTP
			c.anal.qry = &plan.Query{}
			input := newShuffleGroupInputScope(t, 1)
			c.addr = input.NodeInfo.Addr
			node := &plan.Node{
				NodeType:       plan.Node_MULTI_UPDATE,
				UpdateCountCtx: &plan.UpdateCountCtx{Column: plan2.CountDistinctReplaceDeletes},
				UpdateCtxList: []*plan.UpdateCtx{{
					TableDef:           &plan.TableDef{Name: tc.table},
					InsertCols:         []plan.ColRef{{ColPos: 0}},
					DeleteCols:         []plan.ColRef{{ColPos: 1}, {ColPos: 2}},
					SkipInsertOnNullPk: true,
				}},
			}
			ss, err := c.compileMultiUpdate(node, []*Scope{input})
			require.NoError(t, err)
			require.Len(t, ss, 1)
			require.Equal(t, tc.counted, c.insertCounts.replaceInserts != nil)
			require.Equal(t, tc.counted, c.insertCounts.replaceDeletes != nil)
			_, counted := ss[0].RootOp.GetOperatorBase().GetChildren(0).(*updateunique.Count)
			require.Equal(t, tc.counted, counted)
		})
	}
}

func TestInsertIgnoreWarningsInSourceOrder(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		limit                     int
		records                   uint64
		checked, referenced, kept []int64
		codes                     []uint16
	}{
		{"first duplicate before CHECK", 1, 2, []int64{1}, nil, nil, []uint16{1062}},
		{"zero retained", 0, 6, []int64{1, 3, 4, 6}, []int64{1, 4, 6}, []int64{4}, nil},
		{"truncated", 2, 6, []int64{1, 3, 4, 6}, []int64{1, 4, 6}, []int64{4}, []uint16{1062, 3819}},
		{"all phases", 8, 6, []int64{1, 3, 4, 6}, []int64{1, 4, 6}, []int64{4}, []uint16{1062, 3819, 1452, 3819, 1062}},
		{"all rejected", 4, 4, []int64{1, 2, 4}, []int64{2}, nil, []uint16{1452, 1062, 3819, 1452}},
		{"bounded gap", 1, 1000000, []int64{1000000}, nil, nil, []uint16{3819}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := newRunLifecycleCompile(t)
			defer c.Release()
			parent := process.NewWarningDiagnosticBatch(tc.limit, true, process.NewWarningDiagnosticBudget(4096))
			defer parent.Discard()
			c.proc.SetWarningDiagnosticBatch(parent)
			r := &c.insertCounts
			r.source = &atomic.Uint64{}
			r.source.Store(tc.records)
			observe := func(rows []int64) (*atomic.Uint64, *ordinalGaps) {
				n := &atomic.Uint64{}
				n.Store(uint64(len(rows)))
				g := &ordinalGaps{}
				// Split each stream at every row to cover gaps across batches.
				for _, row := range rows {
					v, err := vector.NewConstFixed(types.T_int64.ToType(), row, 1, c.proc.Mp())
					require.NoError(t, err)
					require.NoError(t, g.observe(v, tc.limit))
					v.Free(c.proc.Mp())
				}
				return n, g
			}
			r.afterChecks, r.checkGaps = observe(tc.checked)
			if tc.referenced != nil {
				r.afterFK, r.fkGaps = observe(tc.referenced)
			}
			r.afterUnique, r.allGaps = observe(tc.kept)
			result := &util.RunResult{AffectRows: uint64(len(tc.kept))}
			require.NoError(t, c.finishInsertRows(result))
			c.finishWarnings(true)
			total, retained, budget, charge, _ := parent.Take()
			budget.Release(charge)
			require.Equal(t, tc.records-result.AffectRows, total)
			var codes []uint16
			for _, record := range retained {
				codes = append(codes, record.Code)
			}
			require.Equal(t, tc.codes, codes)
			require.Equal(t, &util.InsertRows{Records: uint64(len(tc.checked)), Duplicates: uint64(len(tc.checked) - len(tc.kept))}, result.Insert)
			require.LessOrEqual(t, len(r.allGaps.missing), tc.limit)
			r.reset()
			require.Equal(t, ordinalGaps{}, *r.allGaps)
			require.Zero(t, r.afterUnique.Load())
		})
	}
}

func TestInsertIgnoreInvalidOrdinal(t *testing.T) {
	c, _ := newRunLifecycleCompile(t)
	defer c.Release()
	g := &ordinalGaps{}
	v, err := vector.NewConstFixed(types.T_int64.ToType(), int64(1), 2, c.proc.Mp())
	require.NoError(t, err)
	defer v.Free(c.proc.Mp())
	require.Error(t, g.observe(v, 2))
	require.Error(t, g.observe(vector.NewConstNull(types.T_int64.ToType(), 1, c.proc.Mp()), 2))
}
