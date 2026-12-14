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
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"os"
	"slices"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// GROUP_CONCAT is a SavedArgs definition whose entries are encoded rows.
//
// An entry is the row's source row (a big-endian uint64, zero when unknown),
// then, with an ORDER BY, the big-endian uint32 length of the concatenated
// fields, the concatenated fields, and the order-by fields. A field is
// appendPayloadField's: a not-NULL byte, a native-endian uint32 length and the
// bytes. A row with a NULL concatenated argument saves nothing.
//
// Under DISTINCT the executor keeps each distinct entry once
// (EncodeDistinct): the entry has no source row, which is its tag instead,
// the first row of the entry. With an ORDER BY a value can come with several
// order keys, so Final keeps the first of each value in the order, and so,
// earlier, does compact (group_concat_compact.go).
//
// The source row numbers the truncation warnings of a grouped query. The
// group operator gives each batch its first row (SetGroupConcatInputRowBase);
// other callers count rows themselves.

var (
	groupConcatConfigMagic        = []byte{0xff, 'G', 'C', 1}
	groupConcatOrderedConfigMagic = []byte{0xff, 'G', 'C', 'O', 1}
)

const (
	groupConcatConfigHeaderSize        = 12
	groupConcatOrderedConfigHeaderSize = 13
	groupConcatOrderConfigVersion      = byte(2)
	groupConcatSourceRowSize           = 8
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

// groupConcat is the definition's runtime: its configuration, the source-row
// cursor, the truncation warnings of the last Flush, and the sorted runs of
// an ordered GROUP_CONCAT that spilled.
type groupConcat struct {
	s   *States
	def *AggregateDef

	separator       []byte
	maxLen          uint64
	concatArgCnt    int
	orderArgIndexes []uint32
	orderDesc       []bool
	orderNullsLast  []bool
	timeZone        *time.Location

	// The source row of logical row r of a batch is inputRowBase+r+1 when
	// the operator set a base, else inputRowCount+(r-batchOffset)+1.
	inputRowCount   uint64
	inputRowBase    uint64
	inputRowBaseSet bool
	batchOffset     int
	// untrusted: this process's source rows are not the statement's (a
	// remote CN): entries carry none.
	untrusted bool
	// multiGroupWarningContext is owned by the Group hash mode rather than by
	// the current aggregate instance. It remains true while spill recovery
	// rebuilds an executor for a bucket containing only one logical group.
	multiGroupWarningContext bool

	truncationCount        uint64
	truncationRows         []GroupConcatWarning
	warningRowCount        uint64
	warningRetentionLimit  int
	warningBudget          *process.WarningDiagnosticBudget
	warningChargeBytes     uint64
	warningRetentionSealed bool

	h0SpillLimit int64
	// compactMin is the saved size below which compact does not run
	// (groupConcatCompactMin); compactedBytes is the size after the last.
	compactMin       int64
	compactedBytes   int64
	h0SpillContext   context.Context
	h0SpillFile      func() (*os.File, error)
	h0SpillReport    func(int64, int64, int64)
	h0SpillData      *os.File
	orderedSpillRuns [][]groupConcatSpillRun
	// flushGroups is the number of groups of the Flush running.
	flushGroups int
}

func groupConcatDef(args []types.Type, separator string) (*AggregateDef, error) {
	if len(args) == 0 {
		return nil, moerr.NewInternalErrorNoCtx("group_concat requires at least one argument")
	}
	g := &groupConcat{
		separator:             []byte(separator),
		maxLen:                math.MaxUint64,
		concatArgCnt:          len(args),
		warningRetentionLimit: groupConcatWarningRetentionLimit,
		compactMin:            groupConcatCompactMin,
	}
	g.def = &AggregateDef{
		Name:   "group_concat",
		Args:   slices.Clone(args),
		Result: GroupConcatReturnType(args),
		State: []StateColumn{{
			Kind: StateSavedArgs, Init: InitNull,
			Encode: g.encode, EncodeDistinct: func() bool { return true },
		}},
		Step:      g.step,
		Configure: g.configure,
		Final:     g.final,
		Runtime:   g,
	}
	return g.def, nil
}

// groupConcatOf returns the runtime of a GROUP_CONCAT executor, or nil.
func groupConcatOf(agg AggFuncExec) *groupConcat {
	if exec, ok := agg.(*groupAggExec); ok && exec != nil {
		g, _ := exec.def.Runtime.(*groupConcat)
		return g
	}
	return nil
}

func (g *groupConcat) bindStates(s *States) { g.s = s }

func (g *groupConcat) unordered() bool { return len(g.orderArgIndexes) == 0 }

func (g *groupConcat) concatTypes() []types.Type {
	return g.def.Args[:g.concatArgCnt]
}

func (g *groupConcat) orderTypes() []types.Type {
	result := make([]types.Type, len(g.orderArgIndexes))
	for i, index := range g.orderArgIndexes {
		result[i] = g.def.Args[index]
	}
	return result
}

// configure takes the separator and max length, or, with an ORDER BY, the
// ordered configuration; their headers tell them apart.
func (g *groupConcat) configure(config []byte) error {
	args := g.def.Args
	if !(len(config) >= groupConcatOrderedConfigHeaderSize &&
		bytes.Equal(config[:len(groupConcatOrderedConfigMagic)], groupConcatOrderedConfigMagic)) {
		g.concatArgCnt = len(args)
		g.orderArgIndexes, g.orderDesc, g.orderNullsLast = nil, nil, nil
		if len(config) >= groupConcatConfigHeaderSize &&
			bytes.Equal(config[:len(groupConcatConfigMagic)], groupConcatConfigMagic) {
			g.maxLen = binary.LittleEndian.Uint64(config[len(groupConcatConfigMagic):groupConcatConfigHeaderSize])
			g.separator = slices.Clone(config[groupConcatConfigHeaderSize:])
		} else {
			g.separator = slices.Clone(config)
		}
		g.def.Result = GroupConcatReturnType(args)
		return nil
	}
	maxLen := binary.LittleEndian.Uint64(
		config[len(groupConcatOrderedConfigMagic):groupConcatOrderedConfigHeaderSize])
	concatArgCnt, orderArgIndexes, orderDesc, orderNullsLast, separator, err :=
		decodeGroupConcatOrderConfig(config[groupConcatOrderedConfigHeaderSize:])
	if err != nil {
		return err
	}
	if concatArgCnt < 1 || concatArgCnt > len(args) || len(orderDesc) < 1 ||
		len(orderArgIndexes) != len(orderDesc) {
		return moerr.NewInternalErrorNoCtx("invalid group_concat order config")
	}
	for _, index := range orderArgIndexes {
		if int(index) >= len(args) {
			return moerr.NewInternalErrorNoCtx("invalid group_concat order argument index")
		}
	}
	g.maxLen = maxLen
	g.concatArgCnt = concatArgCnt
	g.orderArgIndexes = orderArgIndexes
	g.orderDesc = orderDesc
	g.orderNullsLast = orderNullsLast
	g.separator = slices.Clone(separator)
	g.def.Result = GroupConcatReturnType(g.concatTypes())
	return nil
}

// distinctEntries: the executor keeps one entry per distinct value, without
// the source row.
func (g *groupConcat) distinctEntries() bool {
	return g.s.distinctEntries()
}

func (g *groupConcat) step(s *States, offset int, groups []uint64, args []*vector.Vector) error {
	if len(args) != len(g.def.Args) {
		return moerr.NewInternalErrorNoCtxf(
			"invalid group_concat argument count: got %d, expected %d", len(args), len(g.def.Args))
	}
	g.batchOffset = offset
	// Spilling, check the limit after each row: a batch's rows may be large.
	var after func() error
	if g.h0SpillLimit > 0 && !g.unordered() {
		after = func() error { return g.spillIfOver(s) }
	}
	if err := saveEncoded(s, offset, groups, args, after); err != nil {
		return err
	}
	g.finishInputBatch(len(groups))
	return nil
}

func (g *groupConcat) sourceRow(row int) uint64 {
	if g.untrusted {
		return 0
	}
	if g.inputRowBaseSet {
		return g.inputRowBase + uint64(row) + 1
	}
	return g.inputRowCount + uint64(row-g.batchOffset) + 1
}

func (g *groupConcat) finishInputBatch(rows int) {
	if g.inputRowBaseSet {
		g.inputRowBaseSet = false
		return
	}
	g.inputRowCount += uint64(rows)
}

type groupConcatColumn struct {
	vec    *vector.Vector
	stride int
}

func (c *groupConcatColumn) at(row int) (data []byte, null bool) {
	row *= c.stride
	if c.vec.IsNull(uint64(row)) {
		return nil, true
	}
	return c.vec.GetRawBytesAt(row), false
}

func (g *groupConcat) encode(args []*vector.Vector) (RowEncoder, error) {
	if len(args) != len(g.def.Args) {
		return RowEncoder{}, moerr.NewInternalErrorNoCtxf(
			"invalid group_concat argument count: got %d, expected %d", len(args), len(g.def.Args))
	}
	column := func(index int) groupConcatColumn {
		c := groupConcatColumn{vec: args[index], stride: 1}
		if args[index].IsConst() {
			c.stride = 0
		}
		return c
	}
	concat := make([]groupConcatColumn, g.concatArgCnt)
	for i := range concat {
		concat[i] = column(i)
	}
	order := make([]groupConcatColumn, len(g.orderArgIndexes))
	for i, index := range g.orderArgIndexes {
		order[i] = column(int(index))
	}
	withSourceRow := !g.distinctEntries()
	header := 0
	if withSourceRow {
		header += groupConcatSourceRowSize
	}
	if len(order) != 0 {
		header += 4
	}
	concatSize := func(row int) (int, bool, error) {
		n := 0
		for i := range concat {
			data, null := concat[i].at(row)
			if null {
				return 0, false, nil
			}
			if uint64(len(data)) > math.MaxUint32 || len(data) > math.MaxInt-n-5 {
				return 0, false, mpool.ErrAllocationAllocatorLimit
			}
			n += 5 + len(data)
		}
		return n, true, nil
	}
	size := func(row int) (int, error) {
		n, ok, err := concatSize(row)
		if err != nil || !ok {
			return -1, err
		}
		n += header
		for i := range order {
			data, null := order[i].at(row)
			if null {
				n++
				continue
			}
			if uint64(len(data)) > math.MaxUint32 || len(data) > math.MaxInt-n-5 {
				return 0, mpool.ErrAllocationAllocatorLimit
			}
			n += 5 + len(data)
		}
		return n, nil
	}
	appendFields := func(dst []byte, cols []groupConcatColumn, row int) []byte {
		for i := range cols {
			data, null := cols[i].at(row)
			dst = appendPayloadField(dst, data, null)
		}
		return dst
	}
	return RowEncoder{
		Size: size,
		Append: func(dst []byte, row int) ([]byte, error) {
			if withSourceRow {
				dst = binary.BigEndian.AppendUint64(dst, g.sourceRow(row))
			}
			if len(order) != 0 {
				n, _, err := concatSize(row)
				if err != nil {
					return nil, err
				}
				dst = binary.BigEndian.AppendUint32(dst, uint32(n))
			}
			dst = appendFields(dst, concat, row)
			return appendFields(dst, order, row), nil
		},
		Tag: g.sourceRow,
	}, nil
}

// groupConcatEntry is a decoded entry.
type groupConcatEntry struct {
	concatPayload []byte
	orderPayload  []byte
	sourceRow     uint64
}

// savedEntry decodes an entry the executor saved, with its tag: under
// DISTINCT the source row is the tag, otherwise the entry's header.
func (g *groupConcat) savedEntry(entry []byte, tag uint64) (groupConcatEntry, error) {
	if !g.distinctEntries() {
		return g.decodeEntry(entry)
	}
	return g.decodeBody(entry, tag)
}

// decodeEntry splits an entry with its source row header: one the executor
// saved without DISTINCT, or one of a spill run.
func (g *groupConcat) decodeEntry(entry []byte) (groupConcatEntry, error) {
	if len(entry) < groupConcatSourceRowSize {
		return groupConcatEntry{}, moerr.NewInternalErrorNoCtx("invalid group_concat entry")
	}
	return g.decodeBody(entry[groupConcatSourceRowSize:], binary.BigEndian.Uint64(entry))
}

// decodeBody splits the part of an entry after its source row.
func (g *groupConcat) decodeBody(entry []byte, sourceRow uint64) (groupConcatEntry, error) {
	e := groupConcatEntry{sourceRow: sourceRow}
	if g.unordered() {
		e.concatPayload = entry
		return e, nil
	}
	if len(entry) < 4 {
		return groupConcatEntry{}, moerr.NewInternalErrorNoCtx("invalid group_concat entry")
	}
	n := binary.BigEndian.Uint32(entry)
	if uint64(n) > uint64(len(entry)-4) {
		return groupConcatEntry{}, moerr.NewInternalErrorNoCtx("invalid group_concat entry")
	}
	e.concatPayload, e.orderPayload = entry[4:4+n], entry[4+n:]
	return e, nil
}

// appendEntry appends the encoding of an ordered entry (for a spill run).
func appendGroupConcatEntry(dst []byte, e groupConcatEntry) []byte {
	return appendGroupConcatBody(binary.BigEndian.AppendUint64(dst, e.sourceRow), e)
}

// The runtime charges nothing to the executor's account: its warnings have
// their own budget, and its spill runs are on disk.
func (g *groupConcat) SetAllocationAccount(*AllocationAccount) error { return nil }
func (g *groupConcat) ClearAllocationAccount()                       {}

// Sync, before a Flush, moves what is left in memory to the runs too once a
// group spilled, so each group is in runs or in memory.
func (g *groupConcat) Sync(s *States) error {
	if !g.Spilled() {
		return nil
	}
	return g.spillOrderedState(s.Context())
}

// Grown spills a state over the limit, and compacts an ordered DISTINCT
// state that has doubled.
func (g *groupConcat) Grown(s *States) error {
	if err := g.spillIfOver(s); err != nil {
		return err
	}
	return g.maybeCompact(s)
}

func (g *groupConcat) spillIfOver(s *States) error {
	if g.h0SpillLimit > 0 && s.savedBytes() >= g.h0SpillLimit {
		return g.spillOrderedState(g.h0SpillContext)
	}
	return nil
}

func (g *groupConcat) Spilled() bool {
	for _, runs := range g.orderedSpillRuns {
		if len(runs) > 0 {
			return true
		}
	}
	return false
}

func (g *groupConcat) Size() int64 {
	size := int64(cap(g.separator)) + int64(cap(g.orderDesc)) + int64(cap(g.orderNullsLast)) +
		int64(cap(g.orderArgIndexes))*4
	for _, runs := range g.orderedSpillRuns {
		size += int64(cap(runs)) * int64(4*8)
	}
	return size
}

func (g *groupConcat) Free() {
	if g.h0SpillData != nil {
		_ = g.h0SpillData.Close()
	}
	g.h0SpillData = nil
	g.orderedSpillRuns = nil
	g.h0SpillLimit = 0
	g.compactedBytes = 0
	g.h0SpillContext = nil
	g.h0SpillFile = nil
	g.h0SpillReport = nil
	g.clearTruncationWarnings()
	g.truncationRows = nil
	g.warningBudget = nil
	g.warningRowCount = 0
	g.inputRowCount = 0
	g.inputRowBase = 0
	g.inputRowBaseSet = false
}

// ConfigureGroupConcatTimeZone installs the initiating session's location for
// TIMESTAMP rendering, of a GROUP_CONCAT or a JSON aggregate. Process session
// information already carries this value across CN boundaries, so
// finalization never depends on a worker's local zone.
func ConfigureGroupConcatTimeZone(agg AggFuncExec, location *time.Location) {
	if location == nil {
		location = time.UTC
	}
	exec, ok := agg.(*groupAggExec)
	if !ok || exec == nil {
		return
	}
	switch r := exec.def.Runtime.(type) {
	case *groupConcat:
		r.timeZone = location
	case *jsonAgg:
		r.setTimeZone(location)
	}
}

// SetGroupConcatInputRowBase supplies the source-row ordinal for the first row
// of the vectors passed to the next BatchFill. Group owns the cursor because
// it is the layer that sees child batches and can preserve the ordinal across
// aggregate rebuilds and resident spills.
func SetGroupConcatInputRowBase(agg AggFuncExec, base uint64) {
	if g := groupConcatOf(agg); g != nil {
		g.inputRowBase = base
		g.inputRowBaseSet = true
	}
}

// SetGroupConcatSourceRowsTrusted says whether this process's source rows are
// the statement's. A remote CN counts its own input from one, so its entries
// carry no source row, and the coordinator numbers their warnings itself.
func SetGroupConcatSourceRowsTrusted(agg AggFuncExec, trusted bool) {
	if g := groupConcatOf(agg); g != nil {
		g.untrusted = !trusted
	}
}

// SetGroupConcatMultiGroupContext preserves the logical grouped-query
// contract across aggregate rebuilds. A spill bucket can contain one group
// even though the Group operator is processing multiple groups overall.
func SetGroupConcatMultiGroupContext(agg AggFuncExec, enabled bool) {
	if g := groupConcatOf(agg); g != nil {
		g.multiGroupWarningContext = enabled
	}
}

// ConfigureGroupConcatH0Spill lets an ordered GROUP_CONCAT whose result no
// partial state carries on keep its groups in sorted runs on disk once its
// saved entries reach limit.
func ConfigureGroupConcatH0Spill(
	agg AggFuncExec,
	limit int64,
	ctx context.Context,
	createFile func() (*os.File, error),
	report func(int64, int64, int64),
) {
	g := groupConcatOf(agg)
	if g == nil || g.unordered() {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	g.h0SpillLimit = min(max(limit, groupConcatMinRunSize), groupConcatMaxH0RunSize)
	g.h0SpillContext = ctx
	g.h0SpillFile = createFile
	g.h0SpillReport = report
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

func IsGroupConcatSupported(t types.Type) bool {
	// Keep planner admission fail-closed. New or internal types must not reach
	// writeGroupConcatData until their SQL serialization contract is defined.
	// typeswitch:partial low-precision floats have no GROUP_CONCAT serialization yet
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
