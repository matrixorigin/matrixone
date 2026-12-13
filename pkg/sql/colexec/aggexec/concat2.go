// Copyright 2024 Matrix Origin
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
	"bufio"
	"bytes"
	"container/heap"
	"context"
	"encoding/binary"
	"io"
	"math"
	"os"
	"slices"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	mosort "github.com/matrixorigin/matrixone/pkg/sort"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// group_concat is a special string aggregation function.
type groupConcatExec struct {
	aggExec
	distinct               bool
	distinctHash           distinctHash
	separator              []byte
	concatArgCnt           int
	orderArgCnt            int
	orderArgIndexes        []uint32
	orderDesc              []bool
	orderNullsLast         []bool
	orderedDistinct        []map[string][]byte
	h0SpillLimit           int64
	h0SpillContext         context.Context
	h0SpillFile            func() (*os.File, error)
	h0SpillReport          func(int64, int64, int64)
	h0SpillData            *os.File
	orderedSpillRuns       [][]groupConcatSpillRun
	maxLen                 uint64
	truncationCount        uint64
	truncationRows         []GroupConcatWarning
	warningRowCount        uint64
	warningRetentionLimit  int
	warningBudget          *process.WarningDiagnosticBudget
	warningChargeBytes     uint64
	warningRetentionSealed bool
	timeZone               *time.Location
	inputRowCount          uint64
	inputRowBase           uint64
	inputRowBaseSet        bool
	// multiGroupWarningContext is owned by the Group hash mode rather than by
	// the current aggregate instance. It remains true while spill recovery
	// rebuilds an executor for a bucket containing only one logical group.
	multiGroupWarningContext bool
}

// GroupConcatWarning identifies one retained truncation diagnostic. The
// aggregate keeps only a bounded sample of rows; truncationCount still
// preserves the exact warning count for the session response.
type GroupConcatWarning struct {
	Row uint64
}

func (exec *groupConcatExec) releaseWarningCharge(charge uint64) {
	if exec == nil || exec.warningBudget == nil || charge == 0 {
		return
	}
	exec.warningBudget.Release(charge)
	if charge > exec.warningChargeBytes {
		exec.warningChargeBytes = 0
	} else {
		exec.warningChargeBytes -= charge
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
	if exec, ok := agg.(*groupConcatExec); ok && exec != nil {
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
	exec, ok := agg.(*groupConcatExec)
	if !ok || exec == nil || exec.warningBudget == budget {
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
	if exec, ok := agg.(*groupConcatExec); ok && exec != nil {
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
	exec, ok := agg.(*groupConcatExec)
	if !ok || exec == nil || exec.truncationCount == 0 {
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

func (exec *groupConcatExec) clearTruncationWarnings() {
	if exec.warningBudget != nil {
		exec.warningBudget.Release(exec.warningChargeBytes)
	}
	exec.truncationCount = 0
	exec.truncationRows = exec.truncationRows[:0]
	exec.warningChargeBytes = 0
	exec.warningRetentionSealed = false
}

// ConfigureGroupConcatTimeZone installs the initiating session's location for
// TIMESTAMP rendering. Process session information already carries this value
// across CN boundaries, so finalization never depends on a worker's local zone.
func ConfigureGroupConcatTimeZone(agg AggFuncExec, location *time.Location) {
	if location == nil {
		location = time.UTC
	}
	if exec, ok := agg.(*groupConcatExec); ok {
		exec.timeZone = location
		return
	}
	switch exec := agg.(type) {
	case *jsonArrayAggExec:
		exec.timeZone = location
	case *jsonObjectAggExec:
		exec.timeZone = location
	}
}

// SetGroupConcatInputRowBase supplies the source-row ordinal for the first row
// of the vectors passed to the next BatchFill. Group owns the cursor because
// it is the layer that sees child batches and can preserve the ordinal across
// aggregate rebuilds and resident spills.
func SetGroupConcatInputRowBase(agg AggFuncExec, base uint64) {
	exec, ok := agg.(*groupConcatExec)
	if !ok || exec == nil {
		return
	}
	exec.inputRowBase = base
	exec.inputRowBaseSet = true
}

// SetGroupConcatSourceRowWire selects the partial-state encoding used by
// GROUP_CONCAT. Local spill remains extended; this switch only protects a
// partial sent to a peer that may still understand the legacy format.
func SetGroupConcatSourceRowWire(agg AggFuncExec, enabled bool) {
	exec, ok := agg.(*groupConcatExec)
	if !ok || exec == nil {
		return
	}
	exec.aggInfo.groupConcatSourceRowWire = enabled
}

// SetGroupConcatSourceRowProvenanceWire enables the v66 state-level marker.
// Unlike the payload switch, this marker is also emitted for empty and
// NULL-only partials so the receiver can make one decision for the complete
// logical aggregate rather than inferring provenance from values.
func SetGroupConcatSourceRowProvenanceWire(agg AggFuncExec, enabled bool) {
	exec, ok := agg.(*groupConcatExec)
	if !ok || exec == nil {
		return
	}
	exec.aggInfo.groupConcatSourceRowProvenanceWire = enabled
}

// SetGroupConcatSourceRowsTrusted applies the statement-wide provenance mode
// to a newly created or rebuilt executor. Once a merge observes an untrusted
// partial, the mode is monotonic and cannot be restored for that generation.
func SetGroupConcatSourceRowsTrusted(agg AggFuncExec, trusted bool) {
	exec, ok := agg.(*groupConcatExec)
	if !ok || exec == nil {
		return
	}
	exec.aggInfo.groupConcatSourceRowTrusted = trusted
}

// GroupConcatSourceRowsTrusted reports the aggregate's current provenance
// mode. Non-GROUP_CONCAT aggregates are treated as trusted so callers can
// update a list of heterogeneous aggregates without type checks.
func GroupConcatSourceRowsTrusted(agg AggFuncExec) bool {
	exec, ok := agg.(*groupConcatExec)
	if !ok || exec == nil {
		return true
	}
	return exec.aggInfo.groupConcatSourceRowTrusted
}

// SetGroupConcatMultiGroupContext preserves the logical grouped-query
// contract across aggregate rebuilds. A spill bucket can contain one group
// even though the Group operator is processing multiple groups overall.
func SetGroupConcatMultiGroupContext(agg AggFuncExec, enabled bool) {
	exec, ok := agg.(*groupConcatExec)
	if !ok || exec == nil {
		return
	}
	exec.multiGroupWarningContext = enabled
}

func (exec *groupConcatExec) sourceRow(offset, index int) uint64 {
	if exec.inputRowBaseSet {
		return exec.inputRowBase + uint64(offset+index) + 1
	}
	// Direct aggregate callers use offset to select a vector row, but the
	// aggregate-local cursor advances by the number of rows accepted by each
	// BatchFill call. Keep the fallback call-relative so a non-zero vector
	// offset cannot double-count the cursor.
	return exec.inputRowCount + uint64(index) + 1
}

func (exec *groupConcatExec) finishInputBatch(rows int) {
	if exec.inputRowBaseSet {
		exec.inputRowBaseSet = false
		return
	}
	exec.inputRowCount += uint64(rows)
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

func (exec *groupConcatExec) SetAllocationAccount(
	allocation *AllocationAccount,
) error {
	if err := exec.aggExec.SetAllocationAccount(allocation); err != nil {
		return err
	}
	exec.setAccountedDistinctMode()
	exec.distinctHash.free()
	return nil
}

// setAccountedDistinctMode selects the accounted DISTINCT representation from the ORDER BY
// configuration. SetAllocationAccount and Configure both call it, in either order.
func (exec *groupConcatExec) setAccountedDistinctMode() {
	// The saved-argument arena provides the exact DISTINCT set in accounted
	// Group mode. It replaces the auxiliary Go hash and uses the same bounded
	// spill representation as ordinary saved arguments.
	preserveDistinctInputOrder := exec.distinct && exec.orderArgCnt == 0
	exec.aggInfo.isDistinct = preserveDistinctInputOrder
	exec.aggInfo.preserveDistinctInputOrder = preserveDistinctInputOrder
	exec.aggInfo.distinctInputOrderSourceRow = preserveDistinctInputOrder
}

func (exec *groupConcatExec) ClearAllocationAccount(
	allocation *AllocationAccount,
) error {
	if err := exec.aggExec.ClearAllocationAccount(allocation); err != nil {
		return err
	}
	exec.aggInfo.isDistinct = false
	exec.aggInfo.preserveDistinctInputOrder = false
	exec.aggInfo.distinctInputOrderSourceRow = false
	return nil
}

var (
	groupConcatConfigMagic        = []byte{0xff, 'G', 'C', 1}
	groupConcatOrderedConfigMagic = []byte{0xff, 'G', 'C', 'O', 1}
	// The source-row prefix is internal aggregate state, not part of the SQL
	// value. The first byte cannot be a valid payload null flag, so this marker
	// is unambiguous for both ordered and unordered payloads.
	groupConcatSourcePayloadMagic = []byte{0xff, 'G', 'C', 'R'}
)

const (
	groupConcatConfigHeaderSize        = 12
	groupConcatOrderedConfigHeaderSize = 13
	groupConcatOrderConfigVersion      = byte(2)
	groupConcatSourcePayloadVersion    = byte(1)
	groupConcatSourcePayloadHeaderSize = 13
	groupConcatMaxH0RunSize            = int64(8 << 20)
	groupConcatMinRunSize              = int64(64 << 10)
	groupConcatMergeFanIn              = 32

	groupConcatOrderAsc        = byte(1)
	groupConcatOrderDesc       = byte(2)
	groupConcatOrderNullsFirst = byte(4)
	groupConcatOrderNullsLast  = byte(8)
	groupConcatOrderFlagMask   = groupConcatOrderAsc |
		groupConcatOrderDesc |
		groupConcatOrderNullsFirst |
		groupConcatOrderNullsLast
)

func EncodeGroupConcatConfig(separator string, maxLen uint64) []byte {
	config := make([]byte, groupConcatConfigHeaderSize+len(separator))
	copy(config, groupConcatConfigMagic)
	binary.LittleEndian.PutUint64(config[len(groupConcatConfigMagic):], maxLen)
	copy(config[groupConcatConfigHeaderSize:], separator)
	return config
}

func EncodeGroupConcatOrderedConfig(config []byte, maxLen uint64) []byte {
	runtimeConfig := make([]byte, groupConcatOrderedConfigHeaderSize+len(config))
	copy(runtimeConfig, groupConcatOrderedConfigMagic)
	binary.LittleEndian.PutUint64(runtimeConfig[len(groupConcatOrderedConfigMagic):], maxLen)
	copy(runtimeConfig[groupConcatOrderedConfigHeaderSize:], config)
	return runtimeConfig
}

// HasGroupConcatOrder reports whether a GROUP_CONCAT_ORDER configuration
// contains at least one real ORDER BY argument. The aggregate config is
// carried in two forms: the plan payload starts with the version byte, while
// the execution payload may be prefixed by the runtime max-length header.
// Invalid payloads are treated as unordered so callers fail closed when
// deciding whether generic DISTINCT spill is safe.
func HasGroupConcatOrder(config []byte) bool {
	if len(config) >= groupConcatOrderedConfigHeaderSize &&
		bytes.Equal(config[:len(groupConcatOrderedConfigMagic)], groupConcatOrderedConfigMagic) {
		config = config[groupConcatOrderedConfigHeaderSize:]
	}
	_, orderArgIndexes, _, _, _, err := decodeGroupConcatOrderConfig(config)
	return err == nil && len(orderArgIndexes) > 0
}

func RefreshGroupConcatConfigMaxLen(config []byte, maxLen uint64) []byte {
	if len(config) >= groupConcatOrderedConfigHeaderSize &&
		bytes.Equal(config[:len(groupConcatOrderedConfigMagic)], groupConcatOrderedConfigMagic) {
		return EncodeGroupConcatOrderedConfig(config[groupConcatOrderedConfigHeaderSize:], maxLen)
	}
	separator := config
	if len(config) >= groupConcatConfigHeaderSize &&
		bytes.Equal(config[:len(groupConcatConfigMagic)], groupConcatConfigMagic) {
		separator = config[groupConcatConfigHeaderSize:]
	}
	return EncodeGroupConcatConfig(string(separator), maxLen)
}

func GroupConcatReturnType(args []types.Type) types.Type {
	for _, p := range args {
		if p.Oid == types.T_binary || p.Oid == types.T_varbinary || p.Oid == types.T_blob ||
			p.Oid == types.T_geometry || p.Oid == types.T_geometry32 {
			return types.T_blob.ToType()
		}
	}
	result := types.T_text.ToType()
	return types.MergeStringCollationMetadata(result, args)
}

func groupConcatResultIsBinary(result types.Type) bool {
	return result.Charset == types.CharsetBinary
}

func newGroupConcatExec(mg *mpool.MPool, info multiAggInfo, separator string) AggFuncExec {
	exec := &groupConcatExec{
		distinct:              info.distinct,
		distinctHash:          newDistinctHash(mg),
		separator:             []byte(separator),
		concatArgCnt:          len(info.argTypes),
		maxLen:                math.MaxUint64,
		warningRetentionLimit: groupConcatWarningRetentionLimit,
	}
	exec.mp = mg
	exec.aggInfo = aggInfo{
		aggId:                              info.aggID,
		isDistinct:                         false,
		argTypes:                           info.argTypes,
		retType:                            info.retType,
		emptyNull:                          info.emptyNull,
		saveArg:                            true,
		opaqueArg:                          true,
		groupConcatSourceRowState:          true,
		groupConcatSourceRowWire:           true,
		groupConcatSourceRowTrusted:        true,
		groupConcatSourceRowProvenanceWire: true,
	}
	return exec
}

func (exec *groupConcatExec) IsDistinct() bool {
	return exec.distinct
}

func (exec *groupConcatExec) GroupGrow(more int) error {
	if exec.allocation == nil && exec.distinct && exec.orderArgCnt == 0 {
		if err := exec.distinctHash.grows(more); err != nil {
			return err
		}
	}
	if err := exec.aggExec.GroupGrow(more); err != nil {
		return err
	}
	if exec.allocation == nil && exec.distinct && exec.orderArgCnt > 0 {
		for len(exec.orderedDistinct) < exec.GetNumGroups() {
			exec.orderedDistinct = append(exec.orderedDistinct, nil)
		}
	}
	if exec.orderArgCnt > 0 {
		for len(exec.orderedSpillRuns) < exec.GetNumGroups() {
			exec.orderedSpillRuns = append(exec.orderedSpillRuns, nil)
		}
	}
	return nil
}

func (exec *groupConcatExec) PreAllocateGroups(more int) error {
	if exec.allocation == nil && exec.distinct && exec.orderArgCnt == 0 {
		if err := exec.distinctHash.grows(more); err != nil {
			return err
		}
	}
	return exec.aggExec.PreAllocateGroups(more)
}

func (exec *groupConcatExec) Fill(groupIndex int, row int, vectors []*vector.Vector) error {
	return exec.BatchFill(row, []uint64{uint64(groupIndex + 1)}, vectors)
}

func (exec *groupConcatExec) BulkFill(groupIndex int, vectors []*vector.Vector) error {
	if len(vectors) == 0 {
		return moerr.NewInternalErrorNoCtx("group_concat requires at least one argument")
	}
	if exec.allocation != nil {
		if len(vectors) != len(exec.argTypes) {
			return moerr.NewInternalErrorNoCtxf(
				"invalid group_concat argument count: got %d, expected %d",
				len(vectors), len(exec.argTypes))
		}
		for row := 0; row < vectors[0].Length(); row++ {
			if err := exec.fillInputOrderRowAccounted(
				uint64(groupIndex+1), vectors, row, exec.sourceRow(0, row)); err != nil {
				return err
			}
			if err := exec.maybeSpillOrdered(); err != nil {
				return err
			}
		}
		exec.finishInputBatch(vectors[0].Length())
		return nil
	}
	return exec.BatchFill(0, slices.Repeat([]uint64{uint64(groupIndex + 1)}, vectors[0].Length()), vectors)
}

func (exec *groupConcatExec) BatchFill(offset int, groups []uint64, vectors []*vector.Vector) error {
	if len(vectors) != len(exec.argTypes) {
		return moerr.NewInternalErrorNoCtxf(
			"invalid group_concat argument count: got %d, expected %d",
			len(vectors),
			len(exec.argTypes),
		)
	}
	if err := exec.batchFill(offset, groups, vectors); err != nil {
		return err
	}
	exec.finishInputBatch(len(groups))
	return nil
}

func (exec *groupConcatExec) batchFill(offset int, groups []uint64, vectors []*vector.Vector) error {
	if exec.allocation != nil {
		for i, group := range groups {
			if group == GroupNotMatched {
				continue
			}
			if err := exec.fillInputOrderRowAccounted(
				group, vectors, offset+i, exec.sourceRow(offset, i)); err != nil {
				return err
			}
			if err := exec.maybeSpillOrdered(); err != nil {
				return err
			}
		}
		return nil
	}

	if exec.distinct && exec.orderArgCnt == 0 {
		for i, grp := range groups {
			if grp == GroupNotMatched {
				continue
			}
			row := offset + i
			payload, err := exec.encodePayload(vectors, row, exec.sourceRow(offset, i))
			if err != nil {
				return err
			}
			if payload == nil {
				continue
			}
			need, err := exec.distinctHash.fill(int(grp-1), vectors, row)
			if err != nil {
				return err
			}
			if !need {
				continue
			}
			x, y := exec.getXY(grp - 1)
			if err := exec.state[x].fillArg(exec.mp, y, payload, false); err != nil {
				return err
			}
		}
		return nil
	}
	if exec.distinct && exec.orderArgCnt > 0 {
		return exec.fillOrderedDistinct(offset, groups, vectors)
	}
	if exec.orderArgCnt > 0 && exec.h0SpillLimit > 0 {
		for i, grp := range groups {
			if grp == GroupNotMatched {
				continue
			}
			payload, err := exec.encodePayload(vectors, offset+i, exec.sourceRow(offset, i))
			if err != nil {
				return err
			}
			if payload == nil {
				continue
			}
			x, y := exec.getXY(grp - 1)
			if err = exec.state[x].fillArg(exec.mp, y, payload, false); err != nil {
				return err
			}
			if err = exec.maybeSpillOrdered(); err != nil {
				return err
			}
		}
		return nil
	}
	payloads := make([][]byte, len(groups))
	for i, grp := range groups {
		if grp == GroupNotMatched {
			continue
		}
		payload, err := exec.encodePayload(vectors, offset+i, exec.sourceRow(offset, i))
		if err != nil {
			return err
		}
		payloads[i] = payload
	}
	return exec.batchFillOpaqueArgs(offset, groups, payloads, false)
}

func (exec *groupConcatExec) fillInputOrderRowAccounted(
	group uint64,
	vectors []*vector.Vector,
	row int,
	sourceRow uint64,
) error {
	concatPayloadSize := 0
	for i, vec := range vectors[:exec.concatArgCnt] {
		physicalRow := row
		if vec.IsConst() {
			physicalRow = 0
		}
		if vec.IsNull(uint64(physicalRow)) {
			return nil
		}
		fieldSize := len(groupConcatFieldBytes(
			vec, physicalRow, exec.argTypes[i]))
		if uint64(fieldSize) > math.MaxUint32 ||
			fieldSize > math.MaxInt-concatPayloadSize-5 {
			return mpool.ErrAllocationAllocatorLimit
		}
		concatPayloadSize += 5 + fieldSize
	}
	payloadSize := concatPayloadSize
	if exec.orderArgCnt != 0 {
		if payloadSize > math.MaxInt-4 {
			return mpool.ErrAllocationAllocatorLimit
		}
		payloadSize += 4
		for _, index := range exec.orderArgIndexes {
			vec := vectors[index]
			physicalRow := row
			if vec.IsConst() {
				physicalRow = 0
			}
			if vec.IsNull(uint64(physicalRow)) {
				if payloadSize == math.MaxInt {
					return mpool.ErrAllocationAllocatorLimit
				}
				payloadSize++
				continue
			}
			fieldSize := len(groupConcatFieldBytes(
				vec, physicalRow, exec.argTypes[index]))
			if uint64(fieldSize) > math.MaxUint32 {
				return mpool.ErrAllocationAllocatorLimit
			}
			if fieldSize > math.MaxInt-payloadSize-5 {
				return mpool.ErrAllocationAllocatorLimit
			}
			payloadSize += 5 + fieldSize
		}
	}
	withSourceRow := !exec.distinct || exec.orderArgCnt > 0
	if withSourceRow {
		if payloadSize > math.MaxInt-groupConcatSourcePayloadHeaderSize {
			return mpool.ErrAllocationAllocatorLimit
		}
		payloadSize += groupConcatSourcePayloadHeaderSize
	}

	x, y := exec.getXY(group - 1)
	state := &exec.state[x]
	headerSize := kAggArgPrefixSz
	if !exec.aggInfo.isDistinct {
		headerSize += kAggArgOrdinalSz
	}
	if payloadSize > math.MaxInt-headerSize {
		return mpool.ErrAllocationAllocatorLimit
	}
	key, err := state.resizeArgScratch(exec.mp, headerSize+payloadSize)
	if err != nil {
		return err
	}
	binary.BigEndian.PutUint16(key[:kAggArgPrefixSz], y)
	if !exec.aggInfo.isDistinct {
		binary.BigEndian.PutUint32(
			key[kAggArgPrefixSz:headerSize], state.argCnt[y])
	}
	offset := headerSize
	if withSourceRow {
		copy(key[offset:], groupConcatSourcePayloadMagic)
		offset += len(groupConcatSourcePayloadMagic)
		key[offset] = groupConcatSourcePayloadVersion
		offset++
		binary.BigEndian.PutUint64(key[offset:], sourceRow)
		offset += 8
	}
	if exec.orderArgCnt != 0 {
		binary.BigEndian.PutUint32(key[offset:], uint32(concatPayloadSize))
		offset += 4
	}
	for i, vec := range vectors[:exec.concatArgCnt] {
		physicalRow := row
		if vec.IsConst() {
			physicalRow = 0
		}
		field := groupConcatFieldBytes(vec, physicalRow, exec.argTypes[i])
		key[offset] = 1
		offset++
		binary.NativeEndian.PutUint32(key[offset:], uint32(len(field)))
		offset += 4
		copy(key[offset:], field)
		offset += len(field)
	}
	if exec.orderArgCnt != 0 {
		for _, index := range exec.orderArgIndexes {
			vec := vectors[index]
			physicalRow := row
			if vec.IsConst() {
				physicalRow = 0
			}
			if vec.IsNull(uint64(physicalRow)) {
				key[offset] = 0
				offset++
				continue
			}
			field := groupConcatFieldBytes(
				vec, physicalRow, exec.argTypes[index])
			key[offset] = 1
			offset++
			binary.NativeEndian.PutUint32(key[offset:], uint32(len(field)))
			offset += 4
			copy(key[offset:], field)
			offset += len(field)
		}
	}
	if exec.aggInfo.preserveDistinctInputOrder {
		return state.fillDistinctArgInInputOrder(exec.mp, y, key, sourceRow)
	}
	return state.insertPreparedArg(exec.mp, y, key, exec.aggInfo.isDistinct)
}

func (exec *groupConcatExec) maybeSpillOrdered() error {
	if exec.h0SpillLimit > 0 && exec.activeOrderedMemorySize() >= exec.h0SpillLimit {
		return exec.spillOrderedState(exec.h0SpillContext)
	}
	return nil
}

type groupConcatDistinctCandidate struct {
	group   int
	key     string
	payload []byte
}

func (exec *groupConcatExec) fillOrderedDistinct(
	offset int,
	groups []uint64,
	vectors []*vector.Vector,
) error {
	const candidateChunkSize = 256
	candidates := make([]groupConcatDistinctCandidate, 0, candidateChunkSize*2)
	touched := make(map[string]struct{}, candidateChunkSize)
	candidateBytes := 0
	flushCandidates := func() error {
		if err := exec.selectOrderedDistinctCandidates(candidates); err != nil {
			return err
		}
		if err := exec.maybeSpillOrdered(); err != nil {
			return err
		}
		candidates = candidates[:0]
		clear(touched)
		candidateBytes = 0
		return nil
	}
	for i, grp := range groups {
		if grp == GroupNotMatched {
			continue
		}
		payload, err := exec.encodePayload(vectors, offset+i, exec.sourceRow(offset, i))
		if err != nil {
			return err
		}
		if payload == nil {
			continue
		}
		encodedPayload, _, err := decodeGroupConcatSourcePayload(payload)
		if err != nil {
			return err
		}
		concatPayload, _, err := splitGroupConcatOrderedPayload(encodedPayload)
		if err != nil {
			return err
		}
		group := int(grp - 1)
		key := string(concatPayload)
		touchKey := string(binary.BigEndian.AppendUint64(nil, uint64(group))) + key
		if _, ok := touched[touchKey]; !ok {
			touched[touchKey] = struct{}{}
			if existing := exec.orderedDistinct[group][key]; existing != nil {
				candidates = append(candidates, groupConcatDistinctCandidate{
					group: group, key: key, payload: existing,
				})
			}
		}
		candidates = append(candidates, groupConcatDistinctCandidate{
			group: group, key: key, payload: payload,
		})
		candidateBytes += len(key) + len(payload)
		if len(candidates) >= candidateChunkSize || candidateBytes >= 1<<20 {
			if err = flushCandidates(); err != nil {
				return err
			}
		}
	}
	return flushCandidates()
}

func (exec *groupConcatExec) selectOrderedDistinctCandidates(
	candidates []groupConcatDistinctCandidate,
) error {
	if len(candidates) == 0 {
		return nil
	}
	entries := make([]groupConcatOrderedEntry, len(candidates))
	for i := range candidates {
		encodedPayload, sourceRow, err := decodeGroupConcatSourcePayload(candidates[i].payload)
		if err != nil {
			return err
		}
		concatPayload, orderPayload, err := splitGroupConcatOrderedPayload(encodedPayload)
		if err != nil {
			return err
		}
		entries[i] = groupConcatOrderedEntry{
			concatPayload: concatPayload,
			orderPayload:  orderPayload,
			sourceRow:     sourceRow,
		}
	}
	orderVectors, err := exec.restoreOrderVectors(context.Background(), entries)
	if err != nil {
		return err
	}
	defer func() {
		for _, vec := range orderVectors {
			vec.Free(exec.mp)
		}
	}()
	selectors := make([]int64, len(candidates))
	for i := range selectors {
		selectors[i] = int64(i)
	}
	mosort.SortByVectors(selectors, orderVectors, exec.orderDesc, exec.orderNullsLast)
	selected := make(map[string]struct{}, len(candidates))
	for _, selector := range selectors {
		candidate := candidates[selector]
		selectionKey := string(binary.BigEndian.AppendUint64(nil, uint64(candidate.group))) + candidate.key
		if _, ok := selected[selectionKey]; ok {
			continue
		}
		selected[selectionKey] = struct{}{}
		if exec.orderedDistinct[candidate.group] == nil {
			exec.orderedDistinct[candidate.group] = make(map[string][]byte)
		}
		exec.orderedDistinct[candidate.group][candidate.key] = candidate.payload
	}
	return nil
}

func (exec *groupConcatExec) BatchMerge(next AggFuncExec, offset int, groups []uint64) error {
	other := next.(*groupConcatExec)
	if !other.aggInfo.groupConcatSourceRowTrusted {
		exec.aggInfo.groupConcatSourceRowTrusted = false
	}
	if exec.allocation != nil {
		return exec.batchMergeArgs(&other.aggExec, offset, groups, false)
	}
	if exec.distinct && exec.orderArgCnt == 0 {
		if err := exec.distinctHash.merge(&other.distinctHash); err != nil {
			return err
		}
	}
	if exec.distinct && exec.orderArgCnt > 0 {
		candidates := make([]groupConcatDistinctCandidate, 0)
		for i, grp := range groups {
			if grp == GroupNotMatched {
				continue
			}
			sourceGroup := offset + i
			targetGroup := int(grp - 1)
			for key, payload := range other.orderedDistinct[sourceGroup] {
				if existing := exec.orderedDistinct[targetGroup][key]; existing != nil {
					candidates = append(candidates, groupConcatDistinctCandidate{
						group: targetGroup, key: key, payload: existing,
					})
				}
				candidates = append(candidates, groupConcatDistinctCandidate{
					group: targetGroup, key: key, payload: payload,
				})
			}
		}
		if err := exec.selectOrderedDistinctCandidates(candidates); err != nil {
			return err
		}
		return exec.maybeSpillOrdered()
	}
	if err := exec.batchMergeArgs(&other.aggExec, offset, groups, false); err != nil {
		return err
	}
	return exec.maybeSpillOrdered()
}

// Configure takes the separator and max length, or, with an ORDER BY, the
// ordered configuration; their headers tell them apart.
func (exec *groupConcatExec) Configure(config []byte) error {
	if !(len(config) >= groupConcatOrderedConfigHeaderSize &&
		bytes.Equal(config[:len(groupConcatOrderedConfigMagic)], groupConcatOrderedConfigMagic)) {
		exec.concatArgCnt = len(exec.argTypes)
		exec.orderArgCnt = 0
		exec.orderArgIndexes = nil
		exec.orderDesc = nil
		exec.orderNullsLast = nil
		if len(config) >= groupConcatConfigHeaderSize &&
			bytes.Equal(config[:len(groupConcatConfigMagic)], groupConcatConfigMagic) {
			exec.maxLen = binary.LittleEndian.Uint64(config[len(groupConcatConfigMagic):groupConcatConfigHeaderSize])
			exec.separator = config[groupConcatConfigHeaderSize:]
		} else {
			exec.separator = config
		}
		exec.retType = GroupConcatReturnType(exec.argTypes)
		if exec.allocation != nil {
			exec.setAccountedDistinctMode()
		}
		return nil
	}
	exec.maxLen = binary.LittleEndian.Uint64(
		config[len(groupConcatOrderedConfigMagic):groupConcatOrderedConfigHeaderSize],
	)
	config = config[groupConcatOrderedConfigHeaderSize:]
	concatArgCnt, orderArgIndexes, orderDesc, orderNullsLast, separator, err :=
		decodeGroupConcatOrderConfig(config)
	if err != nil {
		return err
	}
	if concatArgCnt < 1 || len(orderDesc) < 1 || len(orderArgIndexes) != len(orderDesc) {
		return moerr.NewInternalErrorNoCtx("invalid group_concat order config")
	}
	for _, index := range orderArgIndexes {
		if int(index) >= len(exec.argTypes) {
			return moerr.NewInternalErrorNoCtx("invalid group_concat order argument index")
		}
	}
	exec.concatArgCnt = concatArgCnt
	exec.orderArgCnt = len(orderDesc)
	exec.orderArgIndexes = orderArgIndexes
	exec.orderDesc = orderDesc
	exec.orderNullsLast = orderNullsLast
	exec.separator = separator
	exec.retType = GroupConcatReturnType(exec.concatTypes())
	if exec.allocation != nil {
		exec.setAccountedDistinctMode()
	}
	if exec.distinct && exec.allocation == nil {
		for len(exec.orderedDistinct) < exec.GetNumGroups() {
			exec.orderedDistinct = append(exec.orderedDistinct, nil)
		}
	}
	if exec.orderArgCnt > 0 {
		for len(exec.orderedSpillRuns) < exec.GetNumGroups() {
			exec.orderedSpillRuns = append(exec.orderedSpillRuns, nil)
		}
	}
	return nil
}

func (exec *groupConcatExec) Flush() (_ []*vector.Vector, retErr error) {
	return exec.FlushWithContext(context.Background())
}

func (exec *groupConcatExec) FlushWithContext(ctx context.Context) (_ []*vector.Vector, retErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	// A GROUP_CONCAT executor is finalized once per result generation. Reset
	// diagnostics before doing any fallible work so a failed generation cannot
	// leak warnings into a later reuse.
	exec.clearTruncationWarnings()
	exec.warningRowCount = 0
	defer func() {
		// A failed finalization must not leave diagnostics consumable by a later
		// execution boundary. This also covers a later group failing after an
		// earlier group already recorded a truncation.
		if retErr != nil {
			exec.clearTruncationWarnings()
		}
	}()
	if exec.hasOrderedSpillRuns() {
		if err := exec.spillOrderedState(ctx); err != nil {
			return nil, err
		}
	}
	var outputBuffer *mpool.AccountedBuffer
	if exec.allocation != nil {
		var err error
		outputBuffer, err = exec.allocation.newArgumentBuffer(exec.mp)
		if err != nil {
			return nil, err
		}
		defer outputBuffer.Free()
	}
	vecs := make([]*vector.Vector, len(exec.state))
	defer func() {
		if retErr != nil {
			for _, v := range vecs {
				if v != nil {
					v.Free(exec.mp)
				}
			}
		}
	}()
	for i, st := range exec.state {
		var err error
		vecs[i], err = exec.allocation.newVector(exec.retType, exec.mp)
		if err != nil {
			return nil, err
		}
		if err := vecs[i].PreExtend(int(st.length), exec.mp); err != nil {
			return nil, err
		}
		for j := 0; j < int(st.length); j++ {
			globalGroup := i*AggBatchSize + j
			empty := st.argCnt[j] == 0
			if exec.allocation == nil && exec.distinct && exec.orderArgCnt > 0 {
				empty = len(exec.orderedDistinct[globalGroup]) == 0
			}
			if len(exec.orderedSpillRuns) > globalGroup &&
				len(exec.orderedSpillRuns[globalGroup]) > 0 {
				empty = false
			}
			if empty {
				if err := vector.AppendNull(vecs[i], exec.mp); err != nil {
					return nil, err
				}
				continue
			}
			var buf []byte
			if len(exec.orderedSpillRuns) > globalGroup &&
				len(exec.orderedSpillRuns[globalGroup]) > 0 {
				buf, err = exec.flushSpilledGroup(ctx, globalGroup)
			} else if exec.allocation == nil && exec.distinct && exec.orderArgCnt > 0 {
				buf, err = exec.flushOrderedDistinctGroup(ctx, exec.orderedDistinct[globalGroup])
			} else if outputBuffer != nil && exec.orderArgCnt > 0 {
				outputBuffer.Reset()
				err = exec.flushOrderedGroupAccounted(
					ctx, st, uint16(j), outputBuffer)
				buf = outputBuffer.Bytes()
			} else if outputBuffer != nil {
				outputBuffer.Reset()
				err = exec.flushGroupInInputOrderAccounted(
					st, uint16(j), outputBuffer)
				buf = outputBuffer.Bytes()
			} else {
				buf, err = exec.flushGroup(ctx, st, uint16(j))
			}
			if err != nil {
				return nil, err
			}
			if err := vector.AppendBytes(vecs[i], buf, false, exec.mp); err != nil {
				return nil, err
			}
		}
	}
	return vecs, nil
}

func (exec *groupConcatExec) nextWarningRow() uint64 {
	exec.warningRowCount++
	return exec.warningRowCount
}

func (exec *groupConcatExec) warningRowForSource(sourceRow uint64) uint64 {
	if exec.aggInfo.groupConcatSourceRowTrusted && sourceRow != 0 &&
		(exec.multiGroupWarningContext || exec.GetNumGroups() > 1) {
		return sourceRow
	}
	return exec.nextWarningRow()
}

func (exec *groupConcatExec) recordTruncation(row uint64) {
	if row == 0 {
		row = 1
	}
	exec.truncationCount++
	limit := exec.warningRetentionLimit
	if limit <= 0 || exec.warningRetentionSealed {
		return
	}
	if len(exec.truncationRows) >= limit {
		return
	}
	if exec.warningBudget == nil {
		exec.warningBudget = process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
	}
	charge := groupConcatWarningRecordBytes(row)
	available := exec.warningBudget.Limit() - exec.warningBudget.Used()
	if charge > available || !exec.warningBudget.Reserve(charge) {
		exec.warningRetentionSealed = true
		return
	}
	exec.truncationRows = append(exec.truncationRows, GroupConcatWarning{Row: row})
	exec.warningChargeBytes += charge
}

func (exec *groupConcatExec) recordPayloadTruncation(
	row, lastRow uint64,
	before, after int,
) {
	// A grouped finalization uses the last input row that contributed payload
	// bytes when the current value cannot contribute any bytes. This preserves
	// the multi-group diagnostic contract while the single-group path retains
	// MySQL's current-row warning for a truncating value.
	if (exec.multiGroupWarningContext || exec.GetNumGroups() > 1) &&
		lastRow != 0 && before == after {
		row = lastRow
	}
	exec.recordTruncation(row)
}

func (exec *groupConcatExec) recordSeparatorTruncation(
	row, lastRow uint64,
	before, after int,
) {
	if (exec.multiGroupWarningContext || exec.GetNumGroups() > 1) &&
		lastRow != 0 && before == after {
		row = lastRow
	}
	exec.recordTruncation(row)
}

func (exec *groupConcatExec) hasOrderedSpillRuns() bool {
	for _, runs := range exec.orderedSpillRuns {
		if len(runs) > 0 {
			return true
		}
	}
	return false
}

// ConfigureGroupConcatH0Spill enables bounded ordered-state runs for a final
// ordered aggregation. The historical name is retained for compatibility.
func ConfigureGroupConcatH0Spill(
	agg AggFuncExec,
	limit int64,
	ctx context.Context,
	createFile func() (*os.File, error),
	report func(int64, int64, int64),
) {
	if exec, ok := agg.(*groupConcatExec); ok && exec.orderArgCnt > 0 {
		if ctx == nil {
			ctx = context.Background()
		}
		if limit > groupConcatMaxH0RunSize {
			limit = groupConcatMaxH0RunSize
		}
		if limit < groupConcatMinRunSize {
			limit = groupConcatMinRunSize
		}
		exec.h0SpillLimit = limit
		exec.h0SpillContext = ctx
		exec.h0SpillFile = createFile
		exec.h0SpillReport = report
	}
}

// FlushWithContext lets context-aware aggregates stop expensive finalization.
func FlushWithContext(ctx context.Context, agg AggFuncExec) ([]*vector.Vector, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if contextual, ok := agg.(interface {
		FlushWithContext(context.Context) ([]*vector.Vector, error)
	}); ok {
		return contextual.FlushWithContext(ctx)
	}
	return agg.Flush()
}

func (exec *groupConcatExec) flushOrderedDistinctGroup(
	ctx context.Context,
	values map[string][]byte,
) ([]byte, error) {
	entries := make([]groupConcatOrderedEntry, 0, len(values))
	for _, payload := range values {
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
		encodedPayload, sourceRow, err := decodeGroupConcatSourcePayload(payload)
		if err != nil {
			return nil, err
		}
		concatPayload, orderPayload, err := splitGroupConcatOrderedPayload(encodedPayload)
		if err != nil {
			return nil, err
		}
		entries = append(entries, groupConcatOrderedEntry{
			concatPayload: concatPayload,
			orderPayload:  orderPayload,
			sourceRow:     sourceRow,
		})
	}
	return exec.flushOrderedEntries(ctx, entries, false)
}

func (exec *groupConcatExec) flushSpilledGroup(
	ctx context.Context,
	group int,
) ([]byte, error) {
	if err := exec.compactSpillRuns(ctx, group); err != nil {
		return nil, err
	}
	runs := exec.orderedSpillRuns[group]
	for i := range runs {
		runs[i].pos = runs[i].start
	}
	if len(runs) == 1 {
		buf := make([]byte, 0, 64)
		first := true
		lastRow := uint64(0)
		var seen map[string]struct{}
		if exec.distinct {
			seen = make(map[string]struct{})
		}
		for {
			if err := context.Cause(ctx); err != nil {
				return nil, err
			}
			entry, err := readGroupConcatRunEntry(exec.h0SpillData, &runs[0])
			if err != nil {
				return nil, err
			}
			if entry == nil {
				break
			}
			if exec.distinct {
				key := string(entry.concatPayload)
				if _, ok := seen[key]; ok {
					continue
				}
				seen[key] = struct{}{}
			}
			entryRow := exec.warningRowForSource(entry.sourceRow)
			if !first {
				var truncated bool
				before := len(buf)
				buf, truncated = appendGroupConcatBytes(
					buf, exec.separator, exec.maxLen, groupConcatResultIsBinary(exec.retType),
				)
				if truncated {
					exec.recordSeparatorTruncation(
						entryRow, lastRow, before, len(buf))
					break
				}
			}
			first = false
			var truncated bool
			before := len(buf)
			if buf, truncated, err = exec.appendConcatPayload(buf, entry.concatPayload); err != nil {
				return nil, err
			}
			if truncated {
				exec.recordPayloadTruncation(entryRow, lastRow, before, len(buf))
				break
			}
			rememberGroupConcatPayloadRow(&lastRow, entryRow, before, len(buf))
		}
		return buf, nil
	}
	heads := make([]*groupConcatOrderedEntry, len(runs))
	active := make([]groupConcatOrderedEntry, len(runs))
	for i := range runs {
		entry, err := readGroupConcatRunEntry(exec.h0SpillData, &runs[i])
		if err != nil {
			return nil, err
		}
		heads[i] = entry
		active[i] = *entry
	}
	headVectors, err := exec.restoreOrderVectors(ctx, active)
	if err != nil {
		return nil, err
	}
	defer func() { freeVectors(headVectors, exec.mp) }()
	runHeap := &groupConcatRunHeap{
		runs:      make([]int, len(heads)),
		vectors:   headVectors,
		desc:      exec.orderDesc,
		nullsLast: exec.orderNullsLast,
	}
	for i := range runHeap.runs {
		runHeap.runs[i] = i
	}
	heap.Init(runHeap)

	buf := make([]byte, 0, 64)
	first := true
	lastRow := uint64(0)
	var seen map[string]struct{}
	if exec.distinct {
		seen = make(map[string]struct{})
	}
	var replacedOrderBytes int
	for runHeap.Len() > 0 {
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
		run := heap.Pop(runHeap).(int)
		entry := heads[run]
		if exec.distinct {
			key := string(entry.concatPayload)
			if _, ok := seen[key]; ok {
				heads[run], err = readGroupConcatRunEntry(exec.h0SpillData, &runs[run])
				if err != nil {
					return nil, err
				}
				if heads[run] != nil {
					active[run] = *heads[run]
					if err = exec.setOrderVectorRow(headVectors, run, heads[run].orderPayload); err != nil {
						return nil, err
					}
					replacedOrderBytes += len(heads[run].orderPayload)
					heap.Push(runHeap, run)
				}
				if replacedOrderBytes >= int(groupConcatMaxH0RunSize) {
					refreshed, refreshErr := exec.restoreOrderVectors(ctx, active)
					if refreshErr != nil {
						return nil, refreshErr
					}
					freeVectors(headVectors, exec.mp)
					headVectors = refreshed
					runHeap.vectors = headVectors
					heap.Init(runHeap)
					replacedOrderBytes = 0
				}
				continue
			}
			seen[key] = struct{}{}
		}
		entryRow := exec.warningRowForSource(entry.sourceRow)
		if !first {
			var truncated bool
			before := len(buf)
			buf, truncated = appendGroupConcatBytes(
				buf, exec.separator, exec.maxLen, groupConcatResultIsBinary(exec.retType),
			)
			if truncated {
				exec.recordSeparatorTruncation(
					entryRow, lastRow, before, len(buf))
				break
			}
		}
		first = false
		var truncated bool
		before := len(buf)
		if buf, truncated, err = exec.appendConcatPayload(buf, entry.concatPayload); err != nil {
			return nil, err
		}
		if truncated {
			exec.recordPayloadTruncation(entryRow, lastRow, before, len(buf))
			break
		}
		rememberGroupConcatPayloadRow(&lastRow, entryRow, before, len(buf))
		heads[run], err = readGroupConcatRunEntry(exec.h0SpillData, &runs[run])
		if err != nil {
			return nil, err
		}
		if heads[run] != nil {
			active[run] = *heads[run]
			if err = exec.setOrderVectorRow(headVectors, run, heads[run].orderPayload); err != nil {
				return nil, err
			}
			replacedOrderBytes += len(heads[run].orderPayload)
			heap.Push(runHeap, run)
		}
		if replacedOrderBytes >= int(groupConcatMaxH0RunSize) {
			refreshed, refreshErr := exec.restoreOrderVectors(ctx, active)
			if refreshErr != nil {
				return nil, refreshErr
			}
			freeVectors(headVectors, exec.mp)
			headVectors = refreshed
			runHeap.vectors = headVectors
			heap.Init(runHeap)
			replacedOrderBytes = 0
		}
	}

	return buf, nil
}

func (exec *groupConcatExec) compactSpillRuns(ctx context.Context, group int) error {
	runs := exec.orderedSpillRuns[group]
	for len(runs) > groupConcatMergeFanIn {
		compacted := make([]groupConcatSpillRun, 0,
			(len(runs)+groupConcatMergeFanIn-1)/groupConcatMergeFanIn)
		for start := 0; start < len(runs); start += groupConcatMergeFanIn {
			end := min(start+groupConcatMergeFanIn, len(runs))
			if end-start == 1 {
				compacted = append(compacted, runs[start])
				continue
			}
			merged, err := exec.mergeSpillRuns(ctx, runs[start:end])
			if err != nil {
				return err
			}
			compacted = append(compacted, merged)
		}
		runs = compacted
	}
	exec.orderedSpillRuns[group] = runs
	return nil
}

func (exec *groupConcatExec) compactSpillRunsIncrementally(
	ctx context.Context,
	group int,
) error {
	runs := exec.orderedSpillRuns[group]
	for len(runs) >= groupConcatMergeFanIn {
		start := len(runs) - groupConcatMergeFanIn
		level := runs[start].level
		sameLevel := true
		for i := start + 1; i < len(runs); i++ {
			if runs[i].level != level {
				sameLevel = false
				break
			}
		}
		if !sameLevel {
			break
		}
		merged, err := exec.mergeSpillRuns(ctx, runs[start:])
		if err != nil {
			return err
		}
		merged.level = level + 1
		runs = append(runs[:start], merged)
	}
	exec.orderedSpillRuns[group] = runs
	return nil
}

func (exec *groupConcatExec) mergeSpillRuns(
	ctx context.Context,
	source []groupConcatSpillRun,
) (groupConcatSpillRun, error) {
	runs := slices.Clone(source)
	heads := make([]*groupConcatOrderedEntry, len(runs))
	active := make([]groupConcatOrderedEntry, len(runs))
	for i := range runs {
		runs[i].pos = runs[i].start
		entry, err := readGroupConcatRunEntry(exec.h0SpillData, &runs[i])
		if err != nil {
			return groupConcatSpillRun{}, err
		}
		heads[i] = entry
		active[i] = *entry
	}
	headVectors, err := exec.restoreOrderVectors(ctx, active)
	if err != nil {
		return groupConcatSpillRun{}, err
	}
	defer func() { freeVectors(headVectors, exec.mp) }()
	runHeap := &groupConcatRunHeap{
		runs:      make([]int, len(runs)),
		vectors:   headVectors,
		desc:      exec.orderDesc,
		nullsLast: exec.orderNullsLast,
	}
	for i := range runHeap.runs {
		runHeap.runs[i] = i
	}
	heap.Init(runHeap)

	start, err := exec.h0SpillData.Seek(0, io.SeekEnd)
	if err != nil {
		return groupConcatSpillRun{}, err
	}
	writer := bufio.NewWriterSize(exec.h0SpillData, 64*1024)
	var size [4]byte
	var rows int64
	var replacedOrderBytes int
	for runHeap.Len() > 0 {
		if err = context.Cause(ctx); err != nil {
			return groupConcatSpillRun{}, err
		}
		run := heap.Pop(runHeap).(int)
		entry := heads[run]
		payload := encodeGroupConcatSourcePayload(
			encodeGroupConcatOrderedPayload(entry.concatPayload, entry.orderPayload),
			entry.sourceRow,
		)
		binary.BigEndian.PutUint32(size[:], uint32(len(payload)))
		if _, err = writer.Write(size[:]); err != nil {
			return groupConcatSpillRun{}, err
		}
		if _, err = writer.Write(payload); err != nil {
			return groupConcatSpillRun{}, err
		}
		rows++
		heads[run], err = readGroupConcatRunEntry(exec.h0SpillData, &runs[run])
		if err != nil {
			return groupConcatSpillRun{}, err
		}
		if heads[run] != nil {
			active[run] = *heads[run]
			if err = exec.setOrderVectorRow(headVectors, run, heads[run].orderPayload); err != nil {
				return groupConcatSpillRun{}, err
			}
			replacedOrderBytes += len(heads[run].orderPayload)
			heap.Push(runHeap, run)
		}
		if replacedOrderBytes >= int(groupConcatMaxH0RunSize) {
			refreshed, refreshErr := exec.restoreOrderVectors(ctx, active)
			if refreshErr != nil {
				return groupConcatSpillRun{}, refreshErr
			}
			freeVectors(headVectors, exec.mp)
			headVectors = refreshed
			runHeap.vectors = headVectors
			heap.Init(runHeap)
			replacedOrderBytes = 0
		}
	}
	if err = writer.Flush(); err != nil {
		return groupConcatSpillRun{}, err
	}
	end, err := exec.h0SpillData.Seek(0, io.SeekCurrent)
	if err != nil {
		return groupConcatSpillRun{}, err
	}
	if exec.h0SpillReport != nil {
		exec.h0SpillReport(end-start, rows, exec.Size())
	}
	return groupConcatSpillRun{start: start, end: end, pos: start}, nil
}

func readGroupConcatRunEntry(
	file *os.File,
	run *groupConcatSpillRun,
) (*groupConcatOrderedEntry, error) {
	if run.pos >= run.end {
		return nil, nil
	}
	var size [4]byte
	if n, err := file.ReadAt(size[:], run.pos); err != nil {
		if n != 0 {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	run.pos += int64(len(size))
	payloadSize := int(binary.BigEndian.Uint32(size[:]))
	if payloadSize < 0 || int64(payloadSize) > run.end-run.pos {
		return nil, moerr.NewInternalErrorNoCtx("invalid group_concat spill run")
	}
	payload := make([]byte, payloadSize)
	if _, err := file.ReadAt(payload, run.pos); err != nil {
		return nil, err
	}
	run.pos += int64(payloadSize)
	encodedPayload, sourceRow, err := decodeGroupConcatSourcePayload(payload)
	if err != nil {
		return nil, err
	}
	concatPayload, orderPayload, err := splitGroupConcatOrderedPayload(encodedPayload)
	if err != nil {
		return nil, err
	}
	return &groupConcatOrderedEntry{
		concatPayload: concatPayload,
		orderPayload:  orderPayload,
		sourceRow:     sourceRow,
	}, nil
}

func (exec *groupConcatExec) concatTypes() []types.Type {
	return exec.argTypes[:exec.concatArgCnt]
}

func (exec *groupConcatExec) orderTypes() []types.Type {
	result := make([]types.Type, len(exec.orderArgIndexes))
	for i, index := range exec.orderArgIndexes {
		result[i] = exec.argTypes[index]
	}
	return result
}

func (exec *groupConcatExec) encodePayload(
	vectors []*vector.Vector,
	row int,
	sourceRow uint64,
) ([]byte, error) {
	concatPayload, err := encodeGroupConcatPayload(
		vectors[:exec.concatArgCnt],
		row,
		exec.concatTypes(),
	)
	if err != nil || concatPayload == nil {
		return nil, err
	}
	if exec.orderArgCnt == 0 {
		return encodeGroupConcatSourcePayload(concatPayload, sourceRow), nil
	}

	orderVectors := make([]*vector.Vector, len(exec.orderArgIndexes))
	for i, index := range exec.orderArgIndexes {
		orderVectors[i] = vectors[index]
	}
	orderPayload, err := encodeGroupConcatPayloadWithNulls(orderVectors, row, exec.orderTypes())
	if err != nil {
		return nil, err
	}
	return encodeGroupConcatSourcePayload(
		encodeGroupConcatOrderedPayload(concatPayload, orderPayload), sourceRow), nil
}

func encodeGroupConcatSourcePayload(payload []byte, sourceRow uint64) []byte {
	encoded := make([]byte, groupConcatSourcePayloadHeaderSize+len(payload))
	copy(encoded, groupConcatSourcePayloadMagic)
	encoded[len(groupConcatSourcePayloadMagic)] = groupConcatSourcePayloadVersion
	binary.BigEndian.PutUint64(
		encoded[len(groupConcatSourcePayloadMagic)+1:], sourceRow)
	copy(encoded[groupConcatSourcePayloadHeaderSize:], payload)
	return encoded
}

func decodeGroupConcatSourcePayload(payload []byte) ([]byte, uint64, error) {
	if len(payload) < len(groupConcatSourcePayloadMagic) ||
		!bytes.Equal(payload[:len(groupConcatSourcePayloadMagic)], groupConcatSourcePayloadMagic) {
		return payload, 0, nil
	}
	if len(payload) < groupConcatSourcePayloadHeaderSize ||
		payload[len(groupConcatSourcePayloadMagic)] != groupConcatSourcePayloadVersion {
		return nil, 0, moerr.NewInternalErrorNoCtx(
			"invalid group_concat source row payload")
	}
	return payload[groupConcatSourcePayloadHeaderSize:], binary.BigEndian.Uint64(
		payload[len(groupConcatSourcePayloadMagic)+1 : groupConcatSourcePayloadHeaderSize],
	), nil
}

// groupConcatStatePayloadForWire converts the private source-row extension to
// the format selected for this state boundary. New readers accept both forms,
// while old readers must never receive the extension before the protocol gate
// is raised.
func groupConcatStatePayloadForWire(
	info *aggInfo,
	payload []byte,
	value []byte,
	includeSourceRow bool,
) ([]byte, error) {
	if info == nil || !info.groupConcatSourceRowState {
		return payload, nil
	}
	decoded, sourceRow, err := decodeGroupConcatSourcePayload(payload)
	if err != nil {
		return nil, err
	}
	// A mixed merge (trusted local partial plus an independent/legacy remote
	// partial) must not re-export partially meaningful source rows. Strip the
	// extension for the whole state and let downstream finalization use the
	// legacy counter consistently.
	includeSourceRow = includeSourceRow && info.groupConcatSourceRowTrusted
	if !includeSourceRow {
		return decoded, nil
	}
	if len(decoded) != len(payload) {
		return payload, nil
	}
	if info.distinctInputOrderSourceRow {
		sourceRow = distinctInputOrderSourceRow(value)
	}
	return encodeGroupConcatSourcePayload(decoded, sourceRow), nil
}

func groupConcatStateArgumentForWire(
	info *aggInfo,
	argument []byte,
	value []byte,
	includeSourceRow bool,
) ([]byte, error) {
	if info != nil && info.groupConcatSourceRowState && !info.isDistinct {
		if len(argument) < kAggArgOrdinalSz {
			return nil, moerr.NewInternalErrorNoCtx(
				"invalid group_concat aggregate argument")
		}
		payload, err := groupConcatStatePayloadForWire(
			info, argument[kAggArgOrdinalSz:], value, includeSourceRow)
		if err != nil {
			return nil, err
		}
		encoded := make([]byte, kAggArgOrdinalSz+len(payload))
		copy(encoded, argument[:kAggArgOrdinalSz])
		copy(encoded[kAggArgOrdinalSz:], payload)
		return encoded, nil
	}
	return groupConcatStatePayloadForWire(info, argument, value, includeSourceRow)
}

func encodeGroupConcatOrderedPayload(concatPayload, orderPayload []byte) []byte {
	payload := make([]byte, 4, 4+len(concatPayload)+len(orderPayload))
	binary.BigEndian.PutUint32(payload, uint32(len(concatPayload)))
	payload = append(payload, concatPayload...)
	payload = append(payload, orderPayload...)
	return payload
}

func splitGroupConcatOrderedPayload(payload []byte) ([]byte, []byte, error) {
	var err error
	if payload, _, err = decodeGroupConcatSourcePayload(payload); err != nil {
		return nil, nil, err
	}
	if len(payload) < 4 {
		return nil, nil, moerr.NewInternalErrorNoCtx("invalid group_concat ordered payload")
	}
	concatLen := int(binary.BigEndian.Uint32(payload[:4]))
	if concatLen > len(payload)-4 {
		return nil, nil, moerr.NewInternalErrorNoCtx("invalid group_concat ordered payload")
	}
	return payload[4 : 4+concatLen], payload[4+concatLen:], nil
}

type groupConcatOrderedEntry struct {
	concatPayload []byte
	orderPayload  []byte
	sourceRow     uint64
}

type groupConcatDistinctOrder struct {
	entry int64
	rank  int64
}

type groupConcatSpillRun struct {
	start int64
	end   int64
	pos   int64
	level int64
}

type groupConcatRunHeap struct {
	runs      []int
	vectors   []*vector.Vector
	desc      []bool
	nullsLast []bool
}

func (h groupConcatRunHeap) Len() int { return len(h.runs) }
func (h groupConcatRunHeap) Less(i, j int) bool {
	left, right := int64(h.runs[i]), int64(h.runs[j])
	pair := [2]int64{left, right}
	mosort.SortByVectors(pair[:], h.vectors, h.desc, h.nullsLast)
	if pair[0] != left {
		return false
	}
	reversed := [2]int64{right, left}
	mosort.SortByVectors(reversed[:], h.vectors, h.desc, h.nullsLast)
	if reversed[0] == right {
		return left < right
	}
	return true
}
func (h groupConcatRunHeap) Swap(i, j int) { h.runs[i], h.runs[j] = h.runs[j], h.runs[i] }
func (h *groupConcatRunHeap) Push(value any) {
	h.runs = append(h.runs, value.(int))
}
func (h *groupConcatRunHeap) Pop() any {
	last := len(h.runs) - 1
	value := h.runs[last]
	h.runs = h.runs[:last]
	return value
}

func (exec *groupConcatExec) spillOrderedState(ctx context.Context) error {
	if exec.h0SpillFile == nil {
		return nil
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	groupCount := exec.GetNumGroups()
	for group := 0; group < groupCount; group++ {
		var entries []groupConcatOrderedEntry
		if exec.distinct && exec.allocation == nil {
			values := exec.orderedDistinct[group]
			entries = make([]groupConcatOrderedEntry, 0, len(values))
			for _, payload := range values {
				encodedPayload, sourceRow, err := decodeGroupConcatSourcePayload(payload)
				if err != nil {
					return err
				}
				concatPayload, orderPayload, err := splitGroupConcatOrderedPayload(encodedPayload)
				if err != nil {
					return err
				}
				entries = append(entries, groupConcatOrderedEntry{
					concatPayload: concatPayload,
					orderPayload:  orderPayload,
					sourceRow:     sourceRow,
				})
			}
		} else {
			x, y := exec.getXY(uint64(group))
			var err error
			entries, err = exec.orderedEntries(ctx, exec.state[x], y)
			if err != nil {
				return err
			}
		}
		if len(entries) > 0 {
			if err := exec.writeOrderedRun(ctx, group, entries); err != nil {
				if exec.allocation != nil || !exec.distinct {
					mpool.FreeSlice(exec.mp, entries)
				}
				return err
			}
			if err := exec.compactSpillRunsIncrementally(ctx, group); err != nil {
				if exec.allocation != nil || !exec.distinct {
					mpool.FreeSlice(exec.mp, entries)
				}
				return err
			}
		}
		if exec.allocation != nil || !exec.distinct {
			mpool.FreeSlice(exec.mp, entries)
		}
	}
	for i := range exec.state {
		exec.state[i].free(exec.mp)
	}
	exec.state = nil
	if exec.distinct && exec.allocation == nil {
		exec.orderedDistinct = make([]map[string][]byte, groupCount)
	}
	return exec.aggExec.GroupGrow(groupCount)
}

func (exec *groupConcatExec) writeOrderedRun(
	ctx context.Context,
	group int,
	entries []groupConcatOrderedEntry,
) error {
	selectors, vectors, err := exec.sortOrderedEntries(ctx, entries)
	if err != nil {
		return err
	}
	defer mpool.FreeSlice(exec.mp, selectors)
	defer freeVectors(vectors, exec.mp)

	if exec.h0SpillData == nil {
		exec.h0SpillData, err = exec.h0SpillFile()
		if err != nil {
			return err
		}
	}
	file := exec.h0SpillData
	start, err := file.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	writer := bufio.NewWriterSize(file, 64*1024)
	var size [4]byte
	for _, selector := range selectors {
		if err = context.Cause(ctx); err != nil {
			return err
		}
		entry := entries[selector]
		payload := encodeGroupConcatSourcePayload(
			encodeGroupConcatOrderedPayload(entry.concatPayload, entry.orderPayload),
			entry.sourceRow,
		)
		binary.BigEndian.PutUint32(size[:], uint32(len(payload)))
		if _, err = writer.Write(size[:]); err != nil {
			return err
		}
		if _, err = writer.Write(payload); err != nil {
			return err
		}
	}
	if err = writer.Flush(); err != nil {
		return err
	}
	end, err := file.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	exec.orderedSpillRuns[group] = append(exec.orderedSpillRuns[group], groupConcatSpillRun{
		start: start,
		end:   end,
		pos:   start,
	})
	if exec.h0SpillReport != nil {
		exec.h0SpillReport(end-start, int64(len(entries)), exec.Size())
	}
	return nil
}

func (exec *groupConcatExec) orderedEntries(
	ctx context.Context,
	st aggState,
	group uint16,
) ([]groupConcatOrderedEntry, error) {
	if st.argCnt[group] == 0 {
		return nil, nil
	}
	entries, err := makeAccountedScratch[groupConcatOrderedEntry](
		exec.allocation, exec.mp, int(st.argCnt[group]))
	if err != nil {
		return nil, err
	}
	index := 0
	err = st.iter(group, func(key []byte) error {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		payload := aggPayloadFromKey(&exec.aggInfo, key)
		encodedPayload, sourceRow, err := decodeGroupConcatSourcePayload(payload)
		if err != nil {
			return err
		}
		concatPayload, orderPayload, err := splitGroupConcatOrderedPayload(encodedPayload)
		if err != nil {
			return err
		}
		if index >= len(entries) {
			return mpool.ErrAllocationAccountInvariant
		}
		entries[index] = groupConcatOrderedEntry{
			concatPayload: concatPayload,
			orderPayload:  orderPayload,
			sourceRow:     sourceRow,
		}
		index++
		return nil
	})
	if err != nil || index != len(entries) {
		mpool.FreeSlice(exec.mp, entries)
	}
	if err == nil && index != len(entries) {
		return nil, mpool.ErrAllocationAccountInvariant
	}
	return entries, err
}

func (exec *groupConcatExec) flushGroup(
	ctx context.Context,
	st aggState,
	group uint16,
) ([]byte, error) {
	if exec.orderArgCnt == 0 {
		return exec.flushGroupInInputOrder(st, group)
	}

	entries, err := exec.orderedEntries(ctx, st, group)
	if err != nil {
		return nil, err
	}
	defer mpool.FreeSlice(exec.mp, entries)

	return exec.flushOrderedEntries(ctx, entries, exec.distinct)
}

func (exec *groupConcatExec) flushOrderedEntries(
	ctx context.Context,
	entries []groupConcatOrderedEntry,
	deduplicate bool,
) ([]byte, error) {
	selectors, orderVectors, err := exec.sortOrderedEntries(ctx, entries)
	if err != nil {
		return nil, err
	}
	defer mpool.FreeSlice(exec.mp, selectors)
	defer freeVectors(orderVectors, exec.mp)

	buf := make([]byte, 0, 64)
	first := true
	var seen map[string]struct{}
	if deduplicate {
		seen = make(map[string]struct{}, len(entries))
	}
	lastRow := uint64(0)
	for _, selector := range selectors {
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
		entry := entries[selector]
		if deduplicate {
			key := string(entry.concatPayload)
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
		}
		entryRow := exec.warningRowForSource(entry.sourceRow)
		if !first {
			var truncated bool
			before := len(buf)
			buf, truncated = appendGroupConcatBytes(
				buf, exec.separator, exec.maxLen, groupConcatResultIsBinary(exec.retType),
			)
			if truncated {
				exec.recordSeparatorTruncation(
					entryRow, lastRow, before, len(buf))
				break
			}
		}
		first = false
		var truncated bool
		before := len(buf)
		buf, truncated, err = exec.appendConcatPayload(buf, entry.concatPayload)
		if err != nil {
			return nil, err
		}
		if truncated {
			exec.recordPayloadTruncation(entryRow, lastRow, before, len(buf))
			break
		}
		rememberGroupConcatPayloadRow(&lastRow, entryRow, before, len(buf))
	}
	return buf, nil
}

func (exec *groupConcatExec) sortOrderedEntries(
	ctx context.Context,
	entries []groupConcatOrderedEntry,
) ([]int64, []*vector.Vector, error) {
	if err := context.Cause(ctx); err != nil {
		return nil, nil, err
	}
	orderVectors, err := exec.restoreOrderVectors(ctx, entries)
	if err != nil {
		return nil, nil, err
	}
	selectors, err := makeAccountedScratch[int64](
		exec.allocation, exec.mp, len(entries))
	if err != nil {
		freeVectors(orderVectors, exec.mp)
		return nil, nil, err
	}
	for i := range selectors {
		if i&1023 == 0 {
			if err := context.Cause(ctx); err != nil {
				mpool.FreeSlice(exec.mp, selectors)
				freeVectors(orderVectors, exec.mp)
				return nil, nil, err
			}
		}
		selectors[i] = int64(i)
	}
	mosort.SortByVectors(selectors, orderVectors, exec.orderDesc, exec.orderNullsLast)
	return selectors, orderVectors, nil
}

func freeVectors(vectors []*vector.Vector, mp *mpool.MPool) {
	for _, vec := range vectors {
		vec.Free(mp)
	}
}

func (exec *groupConcatExec) restoreOrderVectors(
	ctx context.Context,
	entries []groupConcatOrderedEntry,
) ([]*vector.Vector, error) {
	orderTypes := exec.orderTypes()
	orderVectors := make([]*vector.Vector, len(orderTypes))
	freeOnError := func() {
		for _, vec := range orderVectors {
			if vec != nil {
				vec.Free(exec.mp)
			}
		}
	}

	for i, typ := range orderTypes {
		var err error
		orderVectors[i], err = exec.allocation.newVector(typ, exec.mp)
		if err != nil {
			freeOnError()
			return nil, err
		}
		if err := orderVectors[i].PreExtend(len(entries), exec.mp); err != nil {
			freeOnError()
			return nil, err
		}
		orderVectors[i].SetLength(len(entries))
	}

	for row := range entries {
		if row&1023 == 0 {
			if err := context.Cause(ctx); err != nil {
				freeOnError()
				return nil, err
			}
		}
		if err := exec.setOrderVectorRow(orderVectors, row, entries[row].orderPayload); err != nil {
			freeOnError()
			return nil, err
		}
	}
	return orderVectors, nil
}

func (exec *groupConcatExec) setOrderVectorRow(
	orderVectors []*vector.Vector,
	row int,
	payload []byte,
) error {
	orderTypes := exec.orderTypes()
	return payloadFieldIterator(
		payload,
		len(orderTypes),
		func(column int, isNull bool, data []byte) error {
			vec := orderVectors[column]
			vec.GetNulls().Del(uint64(row))
			if isNull {
				if err := vec.PreExtendNulls(vec.Length(), exec.mp); err != nil {
					return err
				}
				vec.GetNulls().Add(uint64(row))
				return nil
			}
			typ := orderTypes[column]
			if !typ.IsVarlen() && len(data) != typ.TypeSize() {
				return moerr.NewInternalErrorNoCtx("invalid group_concat order payload field size")
			}
			return vec.SetRawBytesAt(row, data, exec.mp)
		},
	)
}

func (exec *groupConcatExec) flushGroupInInputOrder(st aggState, group uint16) ([]byte, error) {
	buf := make([]byte, 0, 64)
	first := true
	truncated := false
	lastRow := uint64(0)
	if err := st.iter(group, func(key []byte) error {
		if truncated {
			return nil
		}
		payload := aggPayloadFromKey(&exec.aggInfo, key)
		encodedPayload, sourceRow, err := decodeGroupConcatSourcePayload(payload)
		if err != nil {
			return err
		}
		row := exec.warningRowForSource(sourceRow)
		if !first {
			before := len(buf)
			buf, truncated = appendGroupConcatBytes(
				buf, exec.separator, exec.maxLen, groupConcatResultIsBinary(exec.retType),
			)
			if truncated {
				exec.recordSeparatorTruncation(
					row, lastRow, before, len(buf))
				return nil
			}
		}
		first = false
		var payloadTruncated bool
		before := len(buf)
		buf, payloadTruncated, err = exec.appendConcatPayload(buf, encodedPayload)
		if err != nil {
			return err
		}
		if payloadTruncated {
			truncated = true
			exec.recordPayloadTruncation(row, lastRow, before, len(buf))
			return nil
		}
		rememberGroupConcatPayloadRow(&lastRow, row, before, len(buf))
		return nil
	}); err != nil {
		return nil, err
	}
	return buf, nil
}

// accountedGroupConcatWriter caps the physical scratch at the published
// result length while growing it through the aggregate allocation account.
// It reports discarded suffix bytes as consumed so fmt does not turn SQL
// truncation into an io.ErrShortWrite.
type accountedGroupConcatWriter struct {
	buffer       *mpool.AccountedBuffer
	maxLen       uint64
	binaryResult bool
	truncated    bool
}

func (w *accountedGroupConcatWriter) Write(value []byte) (int, error) {
	written := len(value)
	if written == 0 || w.truncated {
		return written, nil
	}
	length := uint64(w.buffer.Len())
	if length >= w.maxLen {
		w.truncated = true
		return written, nil
	}
	remaining := w.maxLen - length
	if uint64(len(value)) > remaining {
		value = value[:int(remaining)]
		w.truncated = true
	}
	if _, err := w.buffer.Write(value); err != nil {
		return 0, err
	}
	if w.truncated && !w.binaryResult {
		validLength := w.buffer.Len()
		for validLength > 0 && !utf8.Valid(w.buffer.Bytes()[:validLength]) {
			validLength--
		}
		if err := w.buffer.Resize(validLength); err != nil {
			return 0, err
		}
	}
	return written, nil
}

func (exec *groupConcatExec) flushGroupInInputOrderAccounted(
	st aggState,
	group uint16,
	buffer *mpool.AccountedBuffer,
) error {
	writer := &accountedGroupConcatWriter{
		buffer:       buffer,
		maxLen:       exec.maxLen,
		binaryResult: groupConcatResultIsBinary(exec.retType),
	}
	first := true
	lastRow := uint64(0)
	flush := func(key, value []byte) error {
		if writer.truncated {
			return nil
		}
		payload := aggPayloadFromKey(&exec.aggInfo, key)
		encodedPayload, sourceRow, err := decodeGroupConcatSourcePayload(payload)
		if err != nil {
			return err
		}
		if sourceRow == 0 && exec.aggInfo.preserveDistinctInputOrder {
			sourceRow = distinctInputOrderSourceRow(value)
		}
		row := exec.warningRowForSource(sourceRow)
		if !first {
			before := writer.buffer.Len()
			if _, err := writer.Write(exec.separator); err != nil {
				return err
			}
			if writer.truncated {
				exec.recordSeparatorTruncation(
					row, lastRow, before, writer.buffer.Len())
				return nil
			}
		}
		first = false
		before := writer.buffer.Len()
		err = payloadFieldIterator(
			encodedPayload,
			exec.concatArgCnt,
			func(i int, isNull bool, data []byte) error {
				if isNull || writer.truncated {
					return nil
				}
				return writeGroupConcatData(writer, exec.argTypes[i], data, exec.timeZone)
			},
		)
		if err != nil {
			return err
		}
		if writer.truncated {
			exec.recordPayloadTruncation(row, lastRow, before, writer.buffer.Len())
			return nil
		}
		rememberGroupConcatPayloadRow(
			&lastRow, row, before, writer.buffer.Len())
		return nil
	}
	if exec.aggInfo.preserveDistinctInputOrder {
		return st.iterInputOrderWithValue(exec.mp, group, flush)
	}
	return st.iter(group, func(key []byte) error {
		return flush(key, nil)
	})
}

func (exec *groupConcatExec) flushOrderedGroupAccounted(
	ctx context.Context,
	st aggState,
	group uint16,
	buffer *mpool.AccountedBuffer,
) error {
	count := int(st.argCnt[group])
	entries, err := makeAccountedScratch[groupConcatOrderedEntry](
		exec.allocation, exec.mp, count)
	if err != nil {
		return err
	}
	defer mpool.FreeSlice(exec.mp, entries)

	index := 0
	err = st.iter(group, func(key []byte) error {
		if index&1023 == 0 {
			if err := context.Cause(ctx); err != nil {
				return err
			}
		}
		encodedPayload, sourceRow, err := decodeGroupConcatSourcePayload(
			aggPayloadFromKey(&exec.aggInfo, key))
		if err != nil {
			return err
		}
		concatPayload, orderPayload, err := splitGroupConcatOrderedPayload(encodedPayload)
		if err != nil {
			return err
		}
		entries[index] = groupConcatOrderedEntry{
			concatPayload: concatPayload,
			orderPayload:  orderPayload,
			sourceRow:     sourceRow,
		}
		index++
		return nil
	})
	if err != nil {
		return err
	}
	if index != count {
		return mpool.ErrAllocationAccountInvariant
	}

	selectors, err := makeAccountedScratch[int64](
		exec.allocation, exec.mp, count)
	if err != nil {
		return err
	}
	defer mpool.FreeSlice(exec.mp, selectors)
	for i := range selectors {
		selectors[i] = int64(i)
	}
	orderVectors, err := exec.restoreOrderVectors(ctx, entries)
	if err != nil {
		return err
	}
	defer freeVectors(orderVectors, exec.mp)
	mosort.SortByVectors(
		selectors, orderVectors, exec.orderDesc, exec.orderNullsLast)

	if exec.distinct {
		dedup, err := makeAccountedScratch[groupConcatDistinctOrder](
			exec.allocation, exec.mp, count)
		if err != nil {
			return err
		}
		defer mpool.FreeSlice(exec.mp, dedup)
		for rank, entry := range selectors {
			dedup[rank] = groupConcatDistinctOrder{
				entry: entry,
				rank:  int64(rank),
			}
		}
		slices.SortFunc(dedup, func(left, right groupConcatDistinctOrder) int {
			if cmp := bytes.Compare(
				entries[left.entry].concatPayload,
				entries[right.entry].concatPayload); cmp != 0 {
				return cmp
			}
			return int(left.rank - right.rank)
		})
		kept := 0
		for _, candidate := range dedup {
			if kept > 0 && bytes.Equal(
				entries[dedup[kept-1].entry].concatPayload,
				entries[candidate.entry].concatPayload) {
				continue
			}
			dedup[kept] = candidate
			kept++
		}
		slices.SortFunc(dedup[:kept], func(left, right groupConcatDistinctOrder) int {
			return int(left.rank - right.rank)
		})
		selectors = selectors[:kept]
		for i := 0; i < kept; i++ {
			selectors[i] = dedup[i].entry
		}
	}

	writer := &accountedGroupConcatWriter{
		buffer:       buffer,
		maxLen:       exec.maxLen,
		binaryResult: groupConcatResultIsBinary(exec.retType),
	}
	first := true
	lastRow := uint64(0)
	for i, selector := range selectors {
		if i&1023 == 0 {
			if err := context.Cause(ctx); err != nil {
				return err
			}
		}
		entry := entries[selector]
		row := exec.warningRowForSource(entry.sourceRow)
		if !first {
			before := writer.buffer.Len()
			if _, err := writer.Write(exec.separator); err != nil {
				return err
			}
			if writer.truncated {
				exec.recordSeparatorTruncation(
					row, lastRow, before, writer.buffer.Len())
				break
			}
		}
		first = false
		before := writer.buffer.Len()
		if err := payloadFieldIterator(
			entry.concatPayload,
			exec.concatArgCnt,
			func(column int, isNull bool, data []byte) error {
				if isNull || writer.truncated {
					return nil
				}
				return writeGroupConcatData(
					writer, exec.argTypes[column], data, exec.timeZone)
			}); err != nil {
			return err
		}
		if writer.truncated {
			exec.recordPayloadTruncation(row, lastRow, before, writer.buffer.Len())
			break
		}
		rememberGroupConcatPayloadRow(
			&lastRow, row, before, writer.buffer.Len())
	}
	return nil
}

func (exec *groupConcatExec) appendConcatPayload(
	buf, payload []byte,
) ([]byte, bool, error) {
	encodedPayload, _, err := decodeGroupConcatSourcePayload(payload)
	if err != nil {
		return buf, false, err
	}
	writer := &boundedGroupConcatSliceWriter{
		buffer:       buf,
		maxLen:       exec.maxLen,
		binaryResult: groupConcatResultIsBinary(exec.retType),
	}
	err = payloadFieldIterator(
		encodedPayload,
		exec.concatArgCnt,
		func(i int, isNull bool, data []byte) error {
			if isNull || writer.truncated {
				return nil
			}
			return writeGroupConcatData(writer, exec.argTypes[i], data, exec.timeZone)
		},
	)
	return writer.buffer, writer.truncated, err
}

// boundedGroupConcatSliceWriter keeps legacy and spill finalization from
// materializing a complete value when only a maxLen prefix can be published.
// Report the complete input as consumed so fmt-based encoders preserve SQL
// truncation semantics instead of returning io.ErrShortWrite.
type boundedGroupConcatSliceWriter struct {
	buffer       []byte
	maxLen       uint64
	binaryResult bool
	truncated    bool
}

func (w *boundedGroupConcatSliceWriter) Write(value []byte) (int, error) {
	written := len(value)
	if written == 0 || w.truncated {
		return written, nil
	}
	w.buffer, w.truncated = appendGroupConcatBytes(
		w.buffer, value, w.maxLen, w.binaryResult)
	return written, nil
}

func appendGroupConcatBytes(dst, src []byte, maxLen uint64, binaryResult bool) ([]byte, bool) {
	if uint64(len(dst)) >= maxLen {
		return dst, len(src) > 0
	}
	remaining := maxLen - uint64(len(dst))
	truncated := uint64(len(src)) > remaining
	if truncated {
		src = src[:int(remaining)]
	}
	dst = append(dst, src...)
	if truncated {
		dst = truncateGroupConcatBytes(dst, maxLen, binaryResult)
	}
	return dst, truncated
}

func truncateGroupConcatBytes(value []byte, maxLen uint64, binaryResult bool) []byte {
	if uint64(len(value)) > maxLen {
		value = value[:int(maxLen)]
	}
	if !binaryResult {
		for len(value) > 0 && !utf8.Valid(value) {
			value = value[:len(value)-1]
		}
	}
	return value
}

// EncodeGroupConcatOrderPayload encodes an ordered GROUP_CONCAT's
// configuration: concatArgCount concatenated arguments, then one order key
// per flag, at its argument index, and the separator.
// EncodeGroupConcatOrderedConfig adds the runtime header.
func EncodeGroupConcatOrderPayload(
	concatArgCount int,
	orderFlags []byte,
	orderArgIndexes []uint32,
	separator string,
) []byte {
	config := make([]byte, 0, 13+len(orderFlags)+4*len(orderArgIndexes)+len(separator))
	config = append(config, groupConcatOrderConfigVersion)
	config = binary.BigEndian.AppendUint32(config, uint32(concatArgCount))
	config = binary.BigEndian.AppendUint32(config, uint32(len(orderFlags)))
	config = append(config, orderFlags...)
	for _, index := range orderArgIndexes {
		config = binary.BigEndian.AppendUint32(config, index)
	}
	config = binary.BigEndian.AppendUint32(config, uint32(len(separator)))
	return append(config, separator...)
}

func decodeGroupConcatOrderConfig(
	config []byte,
) (
	concatArgCnt int,
	orderArgIndexes []uint32,
	orderDesc, orderNullsLast []bool,
	separator []byte,
	err error,
) {
	const uint32Size = 4
	const minimumSize = 1 + 3*uint32Size
	if len(config) < minimumSize || (config[0] != 1 && config[0] != groupConcatOrderConfigVersion) {
		err = moerr.NewInternalErrorNoCtx("invalid group_concat order config")
		return
	}

	pos := 1
	concatArgCnt = int(binary.BigEndian.Uint32(config[pos : pos+uint32Size]))
	pos += uint32Size
	orderArgCnt := int(binary.BigEndian.Uint32(config[pos : pos+uint32Size]))
	pos += uint32Size
	if orderArgCnt > len(config)-pos-uint32Size {
		err = moerr.NewInternalErrorNoCtx("invalid group_concat order config")
		return
	}

	orderDesc = make([]bool, orderArgCnt)
	orderNullsLast = make([]bool, orderArgCnt)
	for i, flag := range config[pos : pos+orderArgCnt] {
		if flag&^groupConcatOrderFlagMask != 0 ||
			flag&groupConcatOrderAsc != 0 && flag&groupConcatOrderDesc != 0 ||
			flag&groupConcatOrderNullsFirst != 0 && flag&groupConcatOrderNullsLast != 0 {
			err = moerr.NewInternalErrorNoCtx("invalid group_concat order flag")
			return
		}
		orderDesc[i] = flag&groupConcatOrderDesc != 0
		switch {
		case flag&groupConcatOrderNullsFirst != 0:
			orderNullsLast[i] = false
		case flag&groupConcatOrderNullsLast != 0:
			orderNullsLast[i] = true
		default:
			orderNullsLast[i] = orderDesc[i]
		}
	}
	pos += orderArgCnt
	orderArgIndexes = make([]uint32, orderArgCnt)
	if config[0] == 1 {
		for i := range orderArgIndexes {
			orderArgIndexes[i] = uint32(concatArgCnt + i)
		}
	} else {
		if orderArgCnt > (len(config)-pos-uint32Size)/uint32Size {
			err = moerr.NewInternalErrorNoCtx("invalid group_concat order config")
			return
		}
		for i := range orderArgIndexes {
			orderArgIndexes[i] = binary.BigEndian.Uint32(config[pos : pos+uint32Size])
			pos += uint32Size
		}
	}

	separatorSize := int(binary.BigEndian.Uint32(config[pos : pos+uint32Size]))
	pos += uint32Size
	if separatorSize != len(config)-pos {
		err = moerr.NewInternalErrorNoCtx("invalid group_concat order config")
		return
	}
	separator = config[pos:]
	return
}

func (exec *groupConcatExec) Size() int64 {
	size := exec.activeOrderedMemorySize() + exec.fixedAndSpilledMemorySize() + exec.distinctHash.Size()
	for _, st := range exec.state {
		size += int64(cap(st.argCnt)) * 4
	}
	return size
}

// activeOrderedMemorySize reports state which has not been written to an
// ordered spill run yet. Only this state participates in the spill watermark:
// retained run descriptors remain part of Size(), but must not force every
// subsequent input row into its own run.
func (exec *groupConcatExec) activeOrderedMemorySize() int64 {
	var size int64
	for _, st := range exec.state {
		size += int64(len(st.argbuf))
	}
	for _, group := range exec.orderedDistinct {
		// Account for the Go map bucket and string/slice headers in addition to
		// the payload bytes. These allocations live outside the operator mpool.
		size += int64(len(group)) * 64
		for key, payload := range group {
			size += int64(len(key) + len(payload))
		}
	}
	return size
}

// AdditionalMemorySize reports retained Go-heap state which is invisible to
// the operator mpool and therefore must be added to EXPLAIN memory accounting.
func (exec *groupConcatExec) AdditionalMemorySize() int64 {
	return exec.activeOrderedDistinctMemorySize() + exec.fixedAndSpilledMemorySize()
}

func (exec *groupConcatExec) activeOrderedDistinctMemorySize() int64 {
	var size int64
	for _, group := range exec.orderedDistinct {
		// Account for the Go map bucket and string/slice headers in addition to
		// the payload bytes. These allocations live outside the operator mpool.
		size += int64(len(group)) * 64
		for key, payload := range group {
			size += int64(len(key) + len(payload))
		}
	}
	return size
}

func (exec *groupConcatExec) fixedAndSpilledMemorySize() int64 {
	var size int64
	size += int64(cap(exec.separator))
	size += int64(cap(exec.orderDesc))
	size += int64(cap(exec.orderNullsLast))
	size += int64(cap(exec.orderArgIndexes)) * 4
	for _, runs := range exec.orderedSpillRuns {
		size += int64(cap(runs)) * int64(4*8)
	}
	return size
}

func (exec *groupConcatExec) Free() {
	if exec.h0SpillData != nil {
		_ = exec.h0SpillData.Close()
	}
	exec.h0SpillData = nil
	exec.orderedSpillRuns = nil
	exec.h0SpillLimit = 0
	exec.h0SpillContext = nil
	exec.h0SpillFile = nil
	exec.h0SpillReport = nil
	exec.orderedDistinct = nil
	exec.clearTruncationWarnings()
	exec.truncationRows = nil
	exec.truncationCount = 0
	exec.warningBudget = nil
	exec.warningChargeBytes = 0
	exec.warningRetentionSealed = false
	exec.warningRowCount = 0
	exec.warningRetentionLimit = groupConcatWarningRetentionLimit
	exec.timeZone = nil
	exec.inputRowCount = 0
	exec.inputRowBase = 0
	exec.inputRowBaseSet = false
	exec.multiGroupWarningContext = false
	exec.aggInfo.groupConcatSourceRowTrusted = true
	exec.aggInfo.groupConcatSourceRowProvenanceWire = true
	exec.distinctHash.free()
	exec.aggExec.Free()
}

func (exec *groupConcatExec) orderedDistinctState() (*aggExec, error) {
	state := &aggExec{
		mp:        exec.mp,
		aggInfo:   exec.aggInfo,
		chunkSize: exec.chunkSize,
	}
	if err := state.GroupGrow(exec.GetNumGroups()); err != nil {
		state.Free()
		return nil, err
	}
	for group, values := range exec.orderedDistinct {
		x, y := state.getXY(uint64(group))
		for _, payload := range values {
			if err := state.state[x].fillArg(state.mp, y, payload, false); err != nil {
				state.Free()
				return nil, err
			}
		}
	}
	return state, nil
}

func (exec *groupConcatExec) SaveIntermediateResult(
	cnt int64,
	flags [][]uint8,
	writer io.Writer,
) error {
	if exec.hasOrderedSpillRuns() {
		return moerr.NewInternalErrorNoCtx("spilled final group_concat cannot be serialized as a partial result")
	}
	if exec.allocation != nil || !exec.distinct || exec.orderArgCnt == 0 {
		return exec.aggExec.SaveIntermediateResult(cnt, flags, writer)
	}
	state, err := exec.orderedDistinctState()
	if err != nil {
		return err
	}
	defer state.Free()
	return state.SaveIntermediateResult(cnt, flags, writer)
}

func (exec *groupConcatExec) SaveIntermediateResultOfChunk(
	chunk int,
	writer io.Writer,
) error {
	if exec.hasOrderedSpillRuns() {
		return moerr.NewInternalErrorNoCtx("spilled final group_concat cannot be serialized as a partial result")
	}
	if exec.allocation != nil || !exec.distinct || exec.orderArgCnt == 0 {
		return exec.aggExec.SaveIntermediateResultOfChunk(chunk, writer)
	}
	state, err := exec.orderedDistinctState()
	if err != nil {
		return err
	}
	defer state.Free()
	return state.SaveIntermediateResultOfChunk(chunk, writer)
}

func (exec *groupConcatExec) UnmarshalFromReader(reader io.Reader, mp *mpool.MPool) error {
	if err := exec.aggExec.UnmarshalFromReader(reader, mp); err != nil {
		return err
	}
	if exec.allocation != nil || !exec.distinct || exec.orderArgCnt == 0 {
		return nil
	}
	groupCount := exec.GetNumGroups()
	candidates := make([]groupConcatDistinctCandidate, 0)
	for chunk, st := range exec.state {
		for group := 0; group < int(st.length); group++ {
			globalGroup := chunk*AggBatchSize + group
			err := st.iter(uint16(group), func(key []byte) error {
				payload := bytes.Clone(aggPayloadFromKey(&exec.aggInfo, key))
				encodedPayload, _, err := decodeGroupConcatSourcePayload(payload)
				if err != nil {
					return err
				}
				concatPayload, _, err := splitGroupConcatOrderedPayload(encodedPayload)
				if err != nil {
					return err
				}
				candidates = append(candidates, groupConcatDistinctCandidate{
					group:   globalGroup,
					key:     string(concatPayload),
					payload: payload,
				})
				return nil
			})
			if err != nil {
				return err
			}
		}
	}
	exec.aggExec.Free()
	exec.state = nil
	exec.orderedDistinct = make([]map[string][]byte, groupCount)
	if err := exec.aggExec.GroupGrow(groupCount); err != nil {
		return err
	}
	return exec.selectOrderedDistinctCandidates(candidates)
}

func IsGroupConcatSupported(t types.Type) bool {
	// Keep planner admission fail-closed. New or internal types must not reach
	// writeGroupConcatData until their SQL serialization contract is defined.
	switch t.Oid {
	case types.T_bit, types.T_bool,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_date, types.T_datetime, types.T_timestamp, types.T_time,
		types.T_interval, types.T_year,
		types.T_char, types.T_varchar, types.T_json, types.T_uuid,
		types.T_binary, types.T_varbinary, types.T_enum,
		types.T_geometry, types.T_geometry32,
		types.T_blob, types.T_text, types.T_datalink,
		types.T_TS, types.T_Rowid, types.T_Blockid,
		types.T_array_float32, types.T_array_float64,
		types.T_array_bf16, types.T_array_float16,
		types.T_array_int8, types.T_array_uint8,
		types.T_array_float8, types.T_array_float4:
		return true
	default:
		return false
	}
}
