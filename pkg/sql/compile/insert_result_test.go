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

	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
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
		name                              string
		source, checked, fk, replacements int64
		physical, affected, duplicates    uint64
		warnings                          uint64
		codes                             []uint16
	}{
		{"CHECK only", 1, 0, -1, -1, 0, 0, 0, 1, []uint16{3819}},
		{"FK only", 1, -1, 0, -1, 0, 0, 0, 1, []uint16{1452}},
		{"duplicate only", 2, -1, -1, -1, 1, 1, 1, 1, []uint16{1062}},
		{"one of each", 4, 3, 2, -1, 1, 1, 1, 3, []uint16{3819, 1452, 1062}},
		{"retention limit", 1000000, 999999, 999998, -1, 0, 0, 999998, 1000000, []uint16{3819, 1452, 1062}},
		{"REPLACE within batch", 2, -1, -1, 1, 1, 3, 1, 0, nil},
		{"REPLACE existing row", 2, -1, -1, 2, 3, 3, 1, 0, nil},
		{"REPLACE both", 2, -1, -1, 1, 2, 4, 2, 0, nil},
		{"REPLACE two conflicting old keys", 1, -1, -1, 1, 3, 3, 2, 0, nil},
		{"REPLACE intersecting keys", 3, -1, -1, 1, 1, 5, 2, 0, nil},
		{"REPLACE intersecting keys with stored rows", 3, -1, -1, 1, 4, 8, 5, 0, nil},
		{"REPLACE empty SELECT", 0, -1, -1, 0, 0, 0, 0, 0, nil},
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
			require.Equal(t, &util.InsertRows{Records: uint64(tc.source), Duplicates: tc.duplicates}, result.Insert)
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
