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

package aggexec

import (
	"strconv"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// GroupConcatWarning identifies one retained truncation diagnostic. The
// aggregate keeps only a bounded sample of rows; truncationCount still
// preserves the exact warning count for the session response.
type GroupConcatWarning struct {
	Row uint64
}

func (g *groupConcat) releaseWarningCharge(charge uint64) {
	if g == nil || g.warningBudget == nil || charge == 0 {
		return
	}
	g.warningBudget.Release(charge)
	if charge > g.warningChargeBytes {
		g.warningChargeBytes = 0
	} else {
		g.warningChargeBytes -= charge
	}
}

// Direct aggregate callers retain the historical local fallback. Execution
// operators bind the session snapshot explicitly through
// ConfigureGroupConcatWarningRetention.
const groupConcatWarningRetentionLimit = process.WarningDiagnosticLegacyRetentionLimit

const (
	groupConcatWarningPrefix = "Row "
	groupConcatWarningSuffix = " was cut by GROUP_CONCAT()"
)

func groupConcatWarningMessageLength(row uint64) int {
	digits := 1
	for value := row; value >= 10; value /= 10 {
		digits++
	}
	return len(groupConcatWarningPrefix) + digits + len(groupConcatWarningSuffix)
}

func groupConcatWarningRecordBytes(row uint64) uint64 {
	return uint64(groupConcatWarningMessageLength(row)) + process.WarningDiagnosticRecordOverhead
}

func formatGroupConcatWarning(row uint64) string {
	return groupConcatWarningPrefix + strconv.FormatUint(row, 10) + groupConcatWarningSuffix
}

type groupConcatWarningDiagnosticAppender interface {
	AppendWarningDiagnostic(code uint16, msg string)
}

type groupConcatWarningBatchAppender interface {
	AppendWarningBatch(total uint64, codes []uint16, messages []string)
}

type groupConcatWarningCountAppender interface {
	AppendWarningCount(total uint64)
}

// ConfigureGroupConcatWarningRetention binds one aggregate executor to the
// statement's diagnostic capacity. Other aggregate kinds are intentionally
// ignored so callers can configure every aggregate in a list centrally.
func ConfigureGroupConcatWarningRetention(agg AggFuncExec, limit int) {
	if exec := groupConcatOf(agg); exec != nil {
		if limit < 0 {
			limit = 0
		}
		if limit > int(^uint16(0)) {
			limit = int(^uint16(0))
		}
		exec.warningRetentionLimit = limit
		if len(exec.truncationRows) > limit {
			for _, warning := range exec.truncationRows[limit:] {
				exec.releaseWarningCharge(groupConcatWarningRecordBytes(warning.Row))
			}
			exec.truncationRows = exec.truncationRows[:limit]
		}
		if limit == 0 {
			exec.truncationRows = nil
		} else if cap(exec.truncationRows) > limit*2 {
			rows := make([]GroupConcatWarning, len(exec.truncationRows))
			copy(rows, exec.truncationRows)
			exec.truncationRows = rows
		}
	}
}

// ConfigureGroupConcatWarningBudget binds one aggregate executor to the
// statement-wide diagnostic account. The aggregate charges only the bounded
// representation that ReportGroupConcatWarnings will eventually format; it
// never builds a diagnostic string before admission.
func ConfigureGroupConcatWarningBudget(agg AggFuncExec, budget *process.WarningDiagnosticBudget) {
	exec := groupConcatOf(agg)
	if exec == nil || exec.warningBudget == budget {
		return
	}
	if exec.warningBudget != nil {
		exec.warningBudget.Release(exec.warningChargeBytes)
	}
	if budget == nil {
		budget = process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
	}
	exec.warningBudget = budget
	exec.warningChargeBytes = 0
	exec.warningRetentionSealed = false
	keep := 0
	for keep < len(exec.truncationRows) {
		charge := groupConcatWarningRecordBytes(exec.truncationRows[keep].Row)
		if !budget.Reserve(charge) {
			exec.warningRetentionSealed = true
			break
		}
		exec.warningChargeBytes += charge
		keep++
	}
	clear(exec.truncationRows[keep:])
	exec.truncationRows = exec.truncationRows[:keep]
}

// GroupConcatWarningRetentionLimit returns the configured retention capacity
// for a GROUP_CONCAT executor. Unconfigured direct aggregate users retain the
// historical local limit; Group, Window, and TimeWin bind the statement value.
func GroupConcatWarningRetentionLimit(agg AggFuncExec) int {
	if exec := groupConcatOf(agg); exec != nil {
		if exec.warningRetentionLimit < 0 {
			return 0
		}
		if exec.warningRetentionLimit > int(^uint16(0)) {
			return int(^uint16(0))
		}
		return exec.warningRetentionLimit
	}
	return groupConcatWarningRetentionLimit
}

// GroupConcatWarningAccumulator combines diagnostics across aggregate
// finalization units, including generic Group spill buckets. It keeps the
// exact warning count and the production-order prefix that can be published.
// Keeping the accumulator here lets Group defer session publication until all
// buckets have completed without exposing frontend/session types to aggexec.
type GroupConcatWarningAccumulator struct {
	total                  uint64
	rows                   []GroupConcatWarning
	retentionLimit         int
	retentionSet           bool
	warningBudget          *process.WarningDiagnosticBudget
	warningChargeBytes     uint64
	warningRetentionSealed bool
}

func (a *GroupConcatWarningAccumulator) releaseWarningCharge(charge uint64) {
	if a == nil || a.warningBudget == nil || charge == 0 {
		return
	}
	a.warningBudget.Release(charge)
	if charge > a.warningChargeBytes {
		a.warningChargeBytes = 0
	} else {
		a.warningChargeBytes -= charge
	}
}

func (a *GroupConcatWarningAccumulator) SetWarningRetentionLimit(limit int) {
	if a == nil {
		return
	}
	if limit < 0 {
		limit = 0
	}
	if limit > int(^uint16(0)) {
		limit = int(^uint16(0))
	}
	a.retentionLimit = limit
	a.retentionSet = true
	if len(a.rows) > limit {
		for _, warning := range a.rows[limit:] {
			a.releaseWarningCharge(groupConcatWarningRecordBytes(warning.Row))
		}
		a.rows = a.rows[:limit]
	}
	if limit == 0 {
		a.rows = nil
	} else if cap(a.rows) > limit*2 {
		rows := make([]GroupConcatWarning, len(a.rows))
		copy(rows, a.rows)
		a.rows = rows
	}
}

func (a *GroupConcatWarningAccumulator) SetWarningBudget(budget *process.WarningDiagnosticBudget) {
	if a == nil || a.warningBudget == budget {
		return
	}
	if a.warningBudget != nil {
		a.warningBudget.Release(a.warningChargeBytes)
	}
	if budget == nil {
		budget = process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
	}
	a.warningBudget = budget
	a.warningChargeBytes = 0
	a.warningRetentionSealed = false
	keep := 0
	for keep < len(a.rows) {
		charge := groupConcatWarningRecordBytes(a.rows[keep].Row)
		if !budget.Reserve(charge) {
			a.warningRetentionSealed = true
			break
		}
		a.warningChargeBytes += charge
		keep++
	}
	clear(a.rows[keep:])
	a.rows = a.rows[:keep]
}

func (a *GroupConcatWarningAccumulator) WarningBudget() *process.WarningDiagnosticBudget {
	if a == nil {
		return nil
	}
	return a.warningBudget
}

func (a *GroupConcatWarningAccumulator) warningLimit() int {
	if a == nil || !a.retentionSet {
		return groupConcatWarningRetentionLimit
	}
	return a.retentionLimit
}

func (a *GroupConcatWarningAccumulator) Add(agg AggFuncExec) {
	if a == nil {
		return
	}
	if !a.retentionSet {
		a.SetWarningRetentionLimit(GroupConcatWarningRetentionLimit(agg))
	}
	total, warnings, budget, charged := consumeGroupConcatWarningsOwned(agg)
	a.addBatchOwned(total, warnings, budget, charged)
}

func (a *GroupConcatWarningAccumulator) addBatch(
	total uint64,
	warnings []GroupConcatWarning,
) {
	a.addBatchOwned(total, warnings, nil, 0)
}

func (a *GroupConcatWarningAccumulator) addBatchOwned(
	total uint64,
	warnings []GroupConcatWarning,
	source *process.WarningDiagnosticBudget,
	chargedBytes uint64,
) {
	if a == nil {
		return
	}
	if ^uint64(0)-a.total < total {
		a.total = ^uint64(0)
	} else {
		a.total += total
	}
	limit := a.warningLimit()
	if limit == 0 {
		if source != nil {
			source.Reconcile(chargedBytes, 0)
		}
		return
	}
	if a.warningBudget == nil && source != nil {
		a.warningBudget = source
	}
	sameBudget := source != nil && source == a.warningBudget
	accounted := uint64(0)
	for _, warning := range warnings {
		accounted += groupConcatWarningRecordBytes(warning.Row)
	}
	undercharged := sameBudget && chargedBytes < accounted
	if undercharged {
		// Reconcile the source charge atomically with the first retained
		// row so another producer cannot consume the freed capacity.
		sameBudget = false
	}
	replacement := uint64(0)
	if undercharged {
		replacement = chargedBytes
	}
	for _, warning := range warnings {
		charge := groupConcatWarningRecordBytes(warning.Row)
		if len(a.rows) >= limit || a.warningRetentionSealed {
			if sameBudget {
				source.Release(charge)
			}
			continue
		}
		if source == nil && a.warningBudget != nil {
			available := a.warningBudget.Limit() - a.warningBudget.Used()
			if charge > available || !a.warningBudget.Reserve(charge) {
				a.warningRetentionSealed = true
				continue
			}
			a.warningChargeBytes += charge
		} else if source != nil && !sameBudget {
			reserved := false
			if a.warningBudget != nil && replacement != 0 {
				var consumed bool
				reserved, consumed = a.warningBudget.Reconcile(replacement, charge)
				if consumed {
					replacement = 0
				}
			} else if a.warningBudget != nil {
				reserved = a.warningBudget.Reserve(charge)
			}
			if !reserved {
				a.warningRetentionSealed = true
				continue
			}
			a.warningChargeBytes += charge
		} else if sameBudget {
			a.warningChargeBytes += charge
		}
		a.rows = append(a.rows, warning)
	}
	if source != nil {
		if undercharged {
			if replacement != 0 {
				a.warningBudget.Reconcile(replacement, 0)
			}
		} else if sameBudget {
			if chargedBytes > accounted {
				source.Release(chargedBytes - accounted)
			}
		} else {
			source.Release(chargedBytes)
		}
	}
}

func (a *GroupConcatWarningAccumulator) Reset() {
	if a == nil {
		return
	}
	if a.warningBudget != nil {
		a.warningBudget.Release(a.warningChargeBytes)
	}
	a.total = 0
	a.rows = a.rows[:0]
	a.warningChargeBytes = 0
	a.warningRetentionSealed = false
}

func hasGroupConcatWarningSink(session any) bool {
	if session == nil {
		return false
	}
	_, hasBatchSink := session.(groupConcatWarningBatchAppender)
	_, hasDiagnosticSink := session.(groupConcatWarningDiagnosticAppender)
	_, hasCountSink := session.(groupConcatWarningCountAppender)
	return hasBatchSink || hasDiagnosticSink || hasCountSink
}

// Report publishes and clears accumulated diagnostics. A session without a
// warning sink leaves the accumulator untouched so a caller can retry after
// the session is attached.
func (a *GroupConcatWarningAccumulator) Report(session any) {
	if a == nil || a.total == 0 || !hasGroupConcatWarningSink(session) {
		return
	}
	codes := make([]uint16, 0, len(a.rows))
	messages := make([]string, 0, len(a.rows))
	// The retained diagnostics are a production-order prefix. Preserve that
	// order when the aggregate boundaries are finally published.
	for i := 0; i < len(a.rows); i++ {
		warning := a.rows[i]
		codes = append(codes, moerr.ER_CUT_VALUE_GROUP_CONCAT)
		messages = append(messages, formatGroupConcatWarning(warning.Row))
	}
	charged := a.warningChargeBytes
	process.AppendWarningBatchToSinkOwned(
		session, a.total, codes, messages, a.warningBudget, charged)
	a.warningChargeBytes = 0
	a.Reset()
}

// ConsumeGroupConcatWarnings returns and clears the diagnostics generated by
// the most recent successful finalization. Clearing makes reporting retry-safe
// and prevents duplicate SHOW WARNINGS entries when a caller revisits a
// materialized result.
func ConsumeGroupConcatWarnings(agg AggFuncExec) (uint64, []GroupConcatWarning) {
	total, rows, budget, charged := consumeGroupConcatWarningsOwned(agg)
	if budget != nil {
		budget.Release(charged)
	}
	return total, rows
}

func consumeGroupConcatWarningsOwned(agg AggFuncExec) (
	uint64,
	[]GroupConcatWarning,
	*process.WarningDiagnosticBudget,
	uint64,
) {
	exec := groupConcatOf(agg)
	if exec == nil || exec.truncationCount == 0 {
		return 0, nil, nil, 0
	}
	total := exec.truncationCount
	rows := exec.truncationRows
	budget := exec.warningBudget
	charged := exec.warningChargeBytes
	exec.truncationCount = 0
	exec.truncationRows = nil
	exec.warningChargeBytes = 0
	exec.warningRetentionSealed = false
	return total, rows, budget, charged
}

func (g *groupConcat) clearTruncationWarnings() {
	if g.warningBudget != nil {
		g.warningBudget.Release(g.warningChargeBytes)
	}
	g.truncationCount = 0
	g.truncationRows = g.truncationRows[:0]
	g.warningChargeBytes = 0
	g.warningRetentionSealed = false
}

// ReportGroupConcatWarnings publishes the bounded diagnostics and exact total
// through the optional process-session warning surface. Aggregation operators
// can use this without importing frontend/session types; remote warning
// collectors receive the same batch and forward it to the initiator.
func ReportGroupConcatWarnings(agg AggFuncExec, session any) {
	if !hasGroupConcatWarningSink(session) {
		return
	}
	var accumulator GroupConcatWarningAccumulator
	accumulator.Add(agg)
	accumulator.Report(session)
}

func (g *groupConcat) nextWarningRow() uint64 {
	g.warningRowCount++
	return g.warningRowCount
}

func (g *groupConcat) warningRowForSource(sourceRow uint64) uint64 {
	if sourceRow != 0 &&
		g.multiGroup() {
		return sourceRow
	}
	return g.nextWarningRow()
}

func (g *groupConcat) recordTruncation(row uint64) {
	if row == 0 {
		row = 1
	}
	g.truncationCount++
	limit := g.warningRetentionLimit
	if limit <= 0 || g.warningRetentionSealed {
		return
	}
	if len(g.truncationRows) >= limit {
		return
	}
	if g.warningBudget == nil {
		g.warningBudget = process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
	}
	charge := groupConcatWarningRecordBytes(row)
	available := g.warningBudget.Limit() - g.warningBudget.Used()
	if charge > available || !g.warningBudget.Reserve(charge) {
		g.warningRetentionSealed = true
		return
	}
	g.truncationRows = append(g.truncationRows, GroupConcatWarning{Row: row})
	g.warningChargeBytes += charge
}

func (g *groupConcat) recordPayloadTruncation(
	row, lastRow uint64,
	before, after int,
) {
	// A grouped finalization uses the last input row that contributed payload
	// bytes when the current value cannot contribute any bytes. This preserves
	// the multi-group diagnostic contract while the single-group path retains
	// MySQL's current-row warning for a truncating value.
	if g.multiGroup() &&
		lastRow != 0 && before == after {
		row = lastRow
	}
	g.recordTruncation(row)
}

func (g *groupConcat) recordSeparatorTruncation(
	row, lastRow uint64,
	before, after int,
) {
	if g.multiGroup() &&
		lastRow != 0 && before == after {
		row = lastRow
	}
	g.recordTruncation(row)
}

func rememberGroupConcatPayloadRow(
	lastRow *uint64,
	row uint64,
	before, after int,
) {
	if lastRow != nil && after > before {
		*lastRow = row
	}
}

// multiGroup: the executor has more than one group, as the Flush running
// found them (Flush empties each chunk after its Final).
func (g *groupConcat) multiGroup() bool {
	return g.multiGroupWarningContext || g.flushGroups > 1
}
