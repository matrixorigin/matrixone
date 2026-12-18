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
	"slices"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/updateunique"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// Optional counters distinguish an absent filter from one that rejected
// every row. Prepared executions retain their callbacks across Reset.
type insertRowCounts struct {
	orderWarnings                  bool
	source, afterChecks, afterFK   *atomic.Uint64
	replaceInserts, replaceDeletes *atomic.Uint64
	afterUnique                    *atomic.Uint64
	checkGaps, fkGaps, allGaps     *ordinalGaps
	duplicateMessages              map[uint64]string
	duplicateBytes                 int
}

// The first K missing ordinals at each filter suffice to classify the
// first K missing ordinals at the writer: later filters only remove rows.
// Each prefix belongs to one local producer until successful EOF.
type ordinalGaps struct {
	last    uint64
	missing []uint64
}

func (g *ordinalGaps) advance(next uint64, limit int) {
	for n := g.last + 1; n < next && len(g.missing) < limit; n++ {
		g.missing = append(g.missing, n)
	}
	g.last = next
}

func (g *ordinalGaps) observe(v *vector.Vector, limit int) error {
	if v.GetType().Oid != types.T_int64 || v.HasNull() {
		return moerr.NewInternalErrorNoCtx("invalid INSERT IGNORE ordinal")
	}
	for row := 0; row < v.Length() && len(g.missing) < limit; row++ {
		if err := g.observeOne(vector.GetFixedAtNoTypeCheck[int64](v, row), limit); err != nil {
			return err
		}
	}
	return nil
}

func (g *ordinalGaps) observeOne(n int64, limit int) error {
	if n <= 0 || uint64(n) <= g.last {
		return moerr.NewInternalErrorNoCtx("unordered INSERT IGNORE ordinals")
	}
	g.advance(uint64(n), limit)
	return nil
}

// Uniqueness and foreign-key checks share one ordered admission stage.
func (c *Compile) compileOrderedIgnore(ss []*Scope, node *plan.Node) ([]*Scope, error) {
	s := &updateunique.IgnoreSelfReferences{}
	for _, fk := range node.GetTableDef().GetFkeys() {
		if fk.ForeignTbl == 0 {
			s.ForeignKeys++
		} else if len(fk.Cols) == 0 && len(fk.ForeignCols) == 0 {
			s.ExternalForeignKeys++
		}
	}
	keys := node.UpdateCountCtx.GetIgnoreUniqueKeys()
	hasFK := s.ForeignKeys > 0 || s.ExternalForeignKeys > 0
	if !hasFK && len(keys) < 2 {
		return nil, moerr.NewInternalErrorNoCtx("missing INSERT IGNORE admission constraints")
	}
	r := &c.insertCounts
	r.afterUnique, r.allGaps = &atomic.Uint64{}, &ordinalGaps{}
	if hasFK {
		r.afterFK, r.fkGaps = &atomic.Uint64{}, &ordinalGaps{}
	}
	s.Observe = func(n int64, duplicate bool) error {
		limit := ignoreRetentionLimit(c.ensureWarningBatch())
		if hasFK && len(r.fkGaps.missing) < limit {
			if err := r.fkGaps.observeOne(n, limit); err != nil {
				return err
			}
		}
		if duplicate || len(r.allGaps.missing) >= limit {
			return nil
		}
		return r.allGaps.observeOne(n, limit)
	}
	if len(keys) > 0 {
		s.ReportDuplicate = func(ordinal int64, key int, value *vector.Vector, row int) {
			limit := ignoreRetentionLimit(c.ensureWarningBatch())
			if key >= len(keys) || len(r.duplicateMessages) >= limit ||
				r.duplicateBytes >= process.WarningDiagnosticMaxBytes {
				return
			}
			entry, err := colexec.FormatDedupKey(value, row, keys[key].Types)
			if err != nil {
				return
			}
			if r.duplicateMessages == nil {
				r.duplicateMessages = make(map[uint64]string)
			}
			message := process.BoundWarningMessage(moerr.NewDuplicateEntryNoCtx(entry, keys[key].Name).Error())
			cost := len(message) + process.WarningDiagnosticRecordOverhead
			if cost <= process.WarningDiagnosticMaxBytes-r.duplicateBytes {
				r.duplicateMessages[uint64(ordinal)] = message
				r.duplicateBytes += cost
			}
		}
	}
	op := &updateunique.Count{Mode: updateunique.CountRows, Column: int(node.UpdateCountCtx.Column), Self: s, Publish: func(n uint64) {
		if hasFK {
			r.afterFK.Store(n + s.Duplicates)
		}
		r.afterUnique.Store(n)
	}}
	return c.compileDMLCount(ss, op), nil
}

func (g *ordinalGaps) contains(ordinal uint64) bool {
	if g == nil {
		return false
	}
	_, found := slices.BinarySearch(g.missing, ordinal)
	return found
}

func (c *Compile) compileInsertCount(ss []*Scope, stage int32, ordinal int) ([]*Scope, error) {
	r := &c.insertCounts
	counter := &atomic.Uint64{}
	var gaps *ordinalGaps
	if ordinal >= 0 {
		gaps = &ordinalGaps{}
	}
	switch stage {
	case plan2.CountSourceRows, plan2.CountIgnoreSourceRows:
		r.source = counter
		r.orderWarnings = stage == plan2.CountIgnoreSourceRows
	case plan2.CountAfterChecks, plan2.CountOrderedChecks:
		r.afterChecks, r.checkGaps = counter, gaps
	case plan2.CountAfterForeignKeys:
		r.afterFK, r.fkGaps = counter, gaps
	case plan2.CountAfterUniqueKeys:
		r.afterUnique, r.allGaps = counter, gaps
	default:
		return ss, moerr.NewInternalErrorNoCtx("invalid DML row count stage")
	}

	op := &updateunique.Count{Mode: updateunique.CountRows, Publish: counter.Store}
	if gaps != nil {
		op.Column = ordinal
		op.Observe = func(v *vector.Vector) error {
			return gaps.observe(v, ignoreRetentionLimit(c.ensureWarningBatch()))
		}
	}
	return c.compileDMLCount(ss, op), nil
}

// A condition needs at least the record overhead. Include the first
// unretainable record so the diagnostic budget is sealed normally.
func ignoreRetentionLimit(b *process.WarningDiagnosticBatch) int {
	if b == nil {
		return 0
	}
	return min(b.RetentionLimit(), process.WarningDiagnosticMaxBytes/process.WarningDiagnosticRecordOverhead+1)
}

func (r *insertRowCounts) reset() {
	clear(r.duplicateMessages)
	r.duplicateBytes = 0
	for _, g := range []*ordinalGaps{r.checkGaps, r.fkGaps, r.allGaps} {
		if g != nil {
			*g = ordinalGaps{}
		}
	}
	for _, count := range []*atomic.Uint64{r.source, r.afterChecks, r.afterFK, r.afterUnique, r.replaceInserts, r.replaceDeletes} {
		if count != nil {
			count.Store(0)
		}
	}
}

// finishInsertRows consumes only the successful attempt's counters.
func (c *Compile) finishInsertRows(result *util.RunResult) error {
	r := &c.insertCounts
	records := r.source.Load()
	if r.replaceInserts != nil {
		// Every input inserts once. Each non-surviving input is also
		// deleted once, in addition to the distinct stored rows it displaced.
		inserts := r.replaceInserts.Load()
		if inserts > records || inserts > result.AffectRows {
			return moerr.NewInternalErrorNoCtx("invalid REPLACE row counts")
		}
		deletes := result.AffectRows - inserts
		if r.replaceDeletes != nil {
			deletes = r.replaceDeletes.Load()
		}
		discarded := records - inserts
		if discarded > math.MaxUint64-records || deletes > math.MaxUint64-records-discarded {
			return moerr.NewInternalErrorNoCtx("REPLACE row count overflow")
		}
		result.Insert = &util.InsertRows{Records: records, Duplicates: discarded + deletes}
		result.AffectRows = records + result.Insert.Duplicates
		return nil
	}

	checked := records
	if r.afterChecks != nil {
		checked = r.afterChecks.Load()
	}
	referenced := checked
	if r.afterFK != nil {
		referenced = r.afterFK.Load()
	}
	if checked > records || referenced > checked || result.AffectRows > referenced ||
		(r.afterUnique != nil && r.afterUnique.Load() != result.AffectRows) {
		return moerr.NewInternalErrorNoCtx("invalid INSERT IGNORE row counts")
	}
	// CHECK failures are skipped before MySQL attempts a write. FK and
	// uniqueness failures are attempted writes that did not copy a row.
	result.Insert = &util.InsertRows{Records: checked, Duplicates: checked - result.AffectRows}
	total := records - result.AffectRows
	if total == 0 {
		return nil
	}
	b := c.ensureWarningBatch()
	if b == nil {
		return nil
	}
	limit := int(min(total, uint64(ignoreRetentionLimit(b))))
	if r.allGaps != nil {
		// Close trailing gaps, including a completely rejected input.
		for _, g := range []*ordinalGaps{r.checkGaps, r.fkGaps, r.allGaps} {
			if g != nil {
				g.advance(records+1, limit)
			}
		}
		if len(r.allGaps.missing) != limit {
			return moerr.NewInternalErrorNoCtx("inconsistent INSERT IGNORE rejection prefix")
		}
	}
	for i := range limit {
		ordinal := uint64(i) + 1
		check, fk := uint64(i) < records-checked, uint64(i) < records-referenced
		if r.allGaps != nil {
			ordinal = r.allGaps.missing[i]
			// A singleton may count CHECK rejections without tracking its
			// ordinal. It still reaches this ordered FK/unique admission path.
			if r.checkGaps != nil {
				check = r.checkGaps.contains(ordinal)
			}
			fk = r.fkGaps.contains(ordinal)
		}
		switch {
		case check:
			b.AddInsertWarning(ordinal, true, moerr.ER_CHECK_CONSTRAINT_VIOLATED, func() string { return "Check constraint is violated" })
		case fk:
			b.AddInsertWarning(ordinal, true, moerr.ER_NO_REFERENCED_ROW_2, func() string { return "Cannot add or update a child row: a foreign key constraint fails" })
		default:
			b.AddInsertWarning(ordinal, true, moerr.ER_DUP_ENTRY, func() string {
				if message := r.duplicateMessages[ordinal]; message != "" {
					return message
				}
				return "Duplicate entry ignored"
			})
		}
	}
	b.AppendBatch(total-uint64(limit), nil)
	return nil
}
