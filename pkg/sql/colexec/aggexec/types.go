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
	"fmt"
	io "io"

	proto "github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

const (
	// GroupNotMatched is a constant for the BatchFill method.
	// if the group is GroupNotMatched, the BatchFill method will ignore the row.
	GroupNotMatched = 0
)

// AggFuncExecExpression is the exporting structure for the aggregation information.
// it is used to indicate the information of the aggregation function for the operators like 'group' or 'merge group'.
type AggFuncExecExpression struct {
	aggID          int64
	isDistinct     bool
	argExpressions []*plan.Expr
	extraConfig    []byte
}

func MakeAggFunctionExpression(
	id int64,
	isDistinct bool,
	args []*plan.Expr,
	config []byte,
) AggFuncExecExpression {
	return AggFuncExecExpression{
		aggID:          id,
		isDistinct:     isDistinct,
		argExpressions: args,
		extraConfig:    config,
	}
}

func (ag *AggFuncExecExpression) GetAggID() int64 {
	return ag.aggID
}

func (ag *AggFuncExecExpression) IsDistinct() bool {
	return ag.isDistinct
}

func (ag *AggFuncExecExpression) GetArgExpressions() []*plan.Expr {
	return ag.argExpressions
}

func (ag *AggFuncExecExpression) RewriteArgExpressions(rewrite func(*plan.Expr) (*plan.Expr, bool, error)) (bool, error) {
	folded := false
	args := make([]*plan.Expr, len(ag.argExpressions))
	copy(args, ag.argExpressions)
	for i := range args {
		expr, exprFolded, err := rewrite(args[i])
		if err != nil {
			return false, err
		}
		if exprFolded {
			args[i] = expr
			folded = true
		}
	}
	if folded {
		ag.argExpressions = args
	}
	return folded, nil
}

func (ag *AggFuncExecExpression) GetExtraConfig() []byte {
	return ag.extraConfig
}

func (ag *AggFuncExecExpression) SetExtraConfig(config []byte) {
	ag.extraConfig = config
}

// SplitResult is how the caller sizes an executor's result chunks.
type SplitResult interface {
	getChunkSize() int
	modifyChunkSize(int2 int)
}

// AggFuncExec is an interface to do execution for aggregation.
type AggFuncExec interface {
	GetOptResult() SplitResult

	AggID() int64
	IsDistinct() bool

	// TypesInfo return the argument types and return type of the function.
	TypesInfo() ([]types.Type, types.Type)

	// GroupGrow increases the number of groups in the aggregation.
	GroupGrow(more int) error

	// PreAllocateGroups pre-allocates more additional groups to reduce garbage collection overhead.
	PreAllocateGroups(more int) error

	// Fill adds a logical input row to an existing zero-based group. It owns
	// any required admission; callers do not run batch preflight for Fill.
	Fill(groupIndex int, row int, vectors []*vector.Vector) error
	BulkFill(groupIndex int, vectors []*vector.Vector) error

	// BatchFill maps input offset+i to groups[i]-1 (zero skips the row).
	// Accounted Group callers reserve capacity for the same work unit through
	// BatchCapacityPreflight before publishing the batch.
	BatchFill(offset int, groups []uint64, vectors []*vector.Vector) error

	// BatchMerge folds group offset+i of next into group groups[i]-1 (zero
	// skips). It leaves next unchanged, and next may be the executor itself:
	// the window operator merges a running prefix into its output groups.
	BatchMerge(next AggFuncExec, offset int, groups []uint64) error

	// Configure takes the aggregate's configuration, which compile evaluated
	// from the plan's AggregateConfig (a separator, a percentile, options).
	// An aggregate without configuration rejects one.
	Configure(config []byte) error

	// SeedStatistics takes a statistics partial result: a MIN, MAX or COUNT
	// the optimizer read from metadata. The last one given is the one each
	// Flush applies; an aggregate without a statistics seed ignores it.
	SeedStatistics(value any) error

	// Flush return the aggregation result.
	Flush() ([]*vector.Vector, error)

	// Spill: serialize groups to bytes, and read them back.
	SaveIntermediateResult(cnt int64, flags [][]uint8, writer io.Writer) error
	UnmarshalFromReader(reader io.Reader, mp *mpool.MPool) error

	// A partial result travels as batch columns, one row per group, after
	// the group keys. PartialTypes are their types; PartialColumns appends a
	// chunk's groups to them, and LoadPartial makes such columns the state.
	PartialTypes() []types.Type
	PartialColumns(chunk int, vecs []*vector.Vector, mp *mpool.MPool) error
	LoadPartial(vecs []*vector.Vector, mp *mpool.MPool) error

	// Size reports the bytes the executor's state currently retains.
	Size() int64

	// Free clean the resource and reuse the aggregation if possible.
	Free()
}

// BindWindowFill prepares the row fill before evaluating window frames.
// Use the returned function only while the executor and its input vectors are unchanged.
func BindWindowFill(exec AggFuncExec, vectors []*vector.Vector) (func(group, row int) error, error) {
	if binder, ok := exec.(interface {
		bindRowFill([]*vector.Vector) (func(group, row int) error, error)
	}); ok {
		return binder.bindRowFill(vectors)
	}
	return func(group, row int) error {
		return exec.Fill(group, row, vectors)
	}, nil
}

// sourcePreservingMerger is implemented only by aggregate executors whose
// Merge method leaves the source group unchanged. Merge normally permits
// ownership transfer because distributed aggregation consumes partial states;
// window execution needs the stronger contract when it snapshots a running
// aggregate into multiple result groups.
type sourcePreservingMerger interface {
	sourcePreservingMerge()
}

// MergePreservesSource reports whether repeated merges can safely snapshot
// exec without consuming or otherwise mutating its source group: an
// aggregate whose partial states do not merge (MergeError) cannot.
func MergePreservesSource(exec AggFuncExec) bool {
	_, ok := exec.(sourcePreservingMerger)
	return ok && MergeError(exec) == nil
}

// windowSlidingAggregator is implemented by aggregates that can remove the
// oldest row from a one-group running state. It is intentionally narrower
// than AggFuncExec: only aggregates with an exact inverse for the supported
// argument type may opt in.
type windowSlidingAggregator interface {
	windowSlidingSupported() bool
	addWindowRow(row int, vectors []*vector.Vector) error
	removeWindowRow(row int, vectors []*vector.Vector) error
}

// SupportsWindowSliding reports whether exec can maintain a bounded window by
// adding the entering row and removing the leaving row. Callers must use a
// one-group executor and advance the frame monotonically.
func SupportsWindowSliding(exec AggFuncExec) bool {
	sliding, ok := exec.(windowSlidingAggregator)
	return ok && sliding.windowSlidingSupported()
}

// ErrWindowRecompute is what a SlidingRemove returns when it cannot take
// the row out of the state: the window recomputes the frame from its rows.
var ErrWindowRecompute error = moerr.NewInternalErrorNoCtx("window frame needs recomputing")

// AddWindowRow adds one row to a one-group sliding aggregate.
func AddWindowRow(exec AggFuncExec, row int, vectors []*vector.Vector) error {
	sliding, ok := exec.(windowSlidingAggregator)
	if !ok || !sliding.windowSlidingSupported() {
		return moerr.NewInternalErrorNoCtx("aggregate does not support sliding windows")
	}
	return sliding.addWindowRow(row, vectors)
}

// RemoveWindowRow removes one row from a one-group sliding aggregate.
func RemoveWindowRow(exec AggFuncExec, row int, vectors []*vector.Vector) error {
	sliding, ok := exec.(windowSlidingAggregator)
	if !ok || !sliding.windowSlidingSupported() {
		return moerr.NewInternalErrorNoCtx("aggregate does not support sliding windows")
	}
	return sliding.removeWindowRow(row, vectors)
}

// GroupAggFuncExec is the complete contract required by Group. Keeping this
// separate from AggFuncExec lets window executors retain the common aggregate
// API without making Group rediscover its stronger allocation, preflight,
// spill, and prepared-parameter contracts at every call site.
//
// Once SetAllocationAccount succeeds, all fallible physical growth must be
// covered by PreflightBatchFill/PreflightBatchMerge and the spill codec must be
// usable without an unaccounted data-sized staging allocation.
type GroupAggFuncExec interface {
	AggFuncExec
	AllocationAccountOwner
	BatchCapacityPreflight
	SpillStateCodec

	AdditionalMemorySize() int64
	GetNumGroups() int
	// ResultVectorForChunk returns the result vector of one state chunk, or
	// nil when the aggregate keeps no vector there. Protocol gates inspect its
	// string metadata before a partial result is sent to an older peer.
	ResultVectorForChunk(chunk int) *vector.Vector
}

// AllocationAccountOwner is implemented by aggregate executors whose complete
// retained state can participate in an operator's physical allocation
// account.  It is deliberately separate from AggFuncExec: callers that do not
// install a statement account keep the existing aggregate API, while an
// accountable operator must reject an executor that does not implement this
// closed lifecycle contract.
type AllocationAccountOwner interface {
	SetAllocationAccount(*AllocationAccount) error
	ClearAllocationAccount(*AllocationAccount) error
}

// BatchCapacityPreflight reserves every fallible physical allocation a bounded
// Group hash work unit can require after its non-mutating group preview is
// known, without changing aggregate values. Group can therefore spill its
// resident prefix and retry the same unpublished input unit on capacity
// pressure.
type BatchCapacityPreflight interface {
	PreflightBatchFill(offset int, groups []uint64, vectors []*vector.Vector) error
	PreflightBatchMerge(next AggFuncExec, offset int, groups []uint64) error
}

// SpillStateCodec is the bounded-memory, execution-local aggregate codec.
// It is separate from the stable intermediate-result codec because spill must
// stream selected physical rows without first allocating a selection Vector.
// MakeGroupAgg admits only executors that implement this closed spill contract.
type SpillStateCodec interface {
	SaveSpillIntermediateRows(chunk int, rows []int64, writer io.Writer) error
	UnmarshalSpillFromReader(reader io.Reader, mp *mpool.MPool) error
}

// ExactCountDistinctSpillState exposes the narrow ownership transfer required
// by Group's bounded exact COUNT(DISTINCT ...) spill path. BeginArgumentDrain
// validates and freezes the drain view without allocating a replacement for
// every aggregate chunk. Commit installs bounded empty replacements one chunk
// at a time after the caller has written the private spill wave; Abort keeps
// the resident state authoritative.
//
// Argument payloads use the aggregate's existing canonical key grammar without
// the chunk-local group prefix. InsertDistinctArgument accepts only payloads
// produced by a compatible drain or spill decoder.
type ExactCountDistinctSpillState interface {
	GroupAggFuncExec
	SupportsExactCountDistinctSpill() bool
	HasDistinctArguments() (bool, error)
	DistinctArgumentStats() (keys uint64, retainedBytes uint64, err error)
	BeginArgumentDrain(replacement *AllocationAccount) (DistinctArgumentDrain, error)
	RehomeDistinctArgumentState(allocation *AllocationAccount) error
	InsertDistinctArgument(group int, payload []byte) error
	InsertDistinctArgumentWithRepresentative(
		group int,
		payload []byte,
		representative []byte,
	) error
	AddDistinctCountContribution(
		group int,
		count uint64,
		allocation *AllocationAccount,
	) error
}

// DistinctArgumentDrain is a single-use prepared ownership transfer. Payload
// slices passed to ForEach point into the resident arena and are valid only for
// the duration of the callback.
type DistinctArgumentDrain interface {
	ForEach(func(group int, payload []byte) error) error
	ForEachWithRepresentative(
		func(group int, payload, representative []byte) error,
	) error
	KeyCount() uint64
	RetainedBytes() uint64
	Commit() error
	Abort()
}

// MakeAgg is the only exporting method to create an aggregation function executor.
func MakeAgg(
	mg *mpool.MPool,
	aggID int64, isDistinct bool,
	param ...types.Type,
) (AggFuncExec, error) {
	return makeAgg(mg, aggID, isDistinct, param...)
}

// MakeGroupAgg constructs an aggregate that satisfies Group's complete static
// execution contract. Window-function executors are deliberately rejected.
func MakeGroupAgg(
	mg *mpool.MPool,
	aggID int64, isDistinct bool,
	allocation *AllocationAccount,
	config []byte,
	param ...types.Type,
) (GroupAggFuncExec, error) {
	return makeGroupAgg(
		mg, nil, aggID, isDistinct, false, allocation, config, param...)
}

// MakeSingleGroupAgg constructs an aggregate for an execution path whose
// cardinality is statically bounded to one group. Aggregates may use this
// stronger contract to select representations that would not be safe for an
// unbounded GROUP BY.
func MakeSingleGroupAgg(
	mg *mpool.MPool,
	aggID int64, isDistinct bool,
	allocation *AllocationAccount,
	config []byte,
	param ...types.Type,
) (GroupAggFuncExec, error) {
	return makeGroupAgg(
		mg, nil, aggID, isDistinct, true, allocation, config, param...)
}

// MakeDefinedGroupAgg is MakeGroupAgg, or MakeSingleGroupAgg when
// singleGroup, for an aggregate whose definition factory the operator made:
// a user-defined aggregate's, which evaluates expressions in the operator's
// process (package udaexec).
func MakeDefinedGroupAgg(
	mg *mpool.MPool,
	factory AggregateFactory,
	aggID int64, isDistinct bool,
	singleGroup bool,
	allocation *AllocationAccount,
	config []byte,
	param ...types.Type,
) (GroupAggFuncExec, error) {
	return makeGroupAgg(
		mg, factory, aggID, isDistinct, singleGroup, allocation, config, param...)
}

type singleGroupAggregate interface {
	setSingleGroupExecution() error
}

func makeGroupAgg(
	mg *mpool.MPool,
	factory AggregateFactory,
	aggID int64, isDistinct bool,
	singleGroup bool,
	allocation *AllocationAccount,
	config []byte,
	param ...types.Type,
) (GroupAggFuncExec, error) {
	var exec AggFuncExec
	var err error
	// A group operator's SUM keeps no count.
	switch {
	case factory != nil:
		var def *AggregateDef
		if def, err = factory(param); err == nil {
			exec, err = newGroupAggExec(mg, aggID, def, isDistinct)
		}
	case groupSum128(aggID, isDistinct, param):
		exec, err = newGroupAggExec(mg, aggID, groupSum128Def(param[0]), false)
	case groupSum64(aggID, isDistinct, param):
		exec, err = newGroupAggExec(mg, aggID, groupSum64Def(param[0]), false)
	default:
		exec, err = makeAgg(mg, aggID, isDistinct, param...)
	}
	if err != nil {
		return nil, err
	}
	groupExec, ok := exec.(GroupAggFuncExec)
	if !ok {
		exec.Free()
		return nil, moerr.NewNotSupportedNoCtxf(
			"aggregate %d does not support group execution", aggID)
	}
	if singleGroup {
		if configurable, ok := groupExec.(singleGroupAggregate); ok {
			if err := configurable.setSingleGroupExecution(); err != nil {
				groupExec.Free()
				return nil, err
			}
		}
	}
	// the account first, as the window and time-window operators bind it, so an aggregate
	// can admit its configuration's memory before parsing it
	if allocation != nil {
		if err := groupExec.SetAllocationAccount(allocation); err != nil {
			groupExec.Free()
			return nil, err
		}
	}
	if config != nil {
		if err := groupExec.Configure(config); err != nil {
			groupExec.Free()
			return nil, err
		}
	}
	return groupExec, nil
}

func makeAgg(
	mg *mpool.MPool,
	aggID int64, isDistinct bool,
	param ...types.Type,
) (AggFuncExec, error) {
	// Compact spill vectors inherit their type from this execution contract;
	// ordinary partial-state vectors also validate their own wire metadata.
	for _, typ := range param {
		if err := requireLegacyAggregateType(typ); err != nil {
			return nil, err
		}
	}
	exec, ok, err := makeSpecialAggExec(mg, aggID, isDistinct, param...)
	if err != nil {
		return nil, err
	}
	if ok {
		return exec, nil
	}
	errmsg := fmt.Sprintf("unexpected aggID %d and param types %v.", aggID, param)
	return nil, moerr.NewInternalErrorNoCtx(errmsg)
}

func makeSpecialAggExec(
	mp *mpool.MPool,
	id int64, isDistinct bool, params ...types.Type,
) (AggFuncExec, bool, error) {
	if isDistinct &&
		(id == AggIdOfBitAnd || id == AggIdOfBitOr || id == AggIdOfBitXor) {
		return nil, true, moerr.NewNotSupportedNoCtx(
			"distinct bit operations are not supported")
	}
	if len(params) == 1 &&
		(id == AggIdOfBitAnd || id == AggIdOfBitOr || id == AggIdOfBitXor) &&
		IsBitwiseAggregateOperandTooWide(params[0]) {
		return nil, true, moerr.NewInvalidBitwiseAggregateOperandsSizeNoCtx()
	}
	if exec, ok, err := makeRegisteredAggExec(mp, id, isDistinct, params); ok {
		return exec, true, err
	}
	switch id {
	case AggIdOfMedian:
		exec, err := makeMedian(mp, id, isDistinct, params[0])
		return exec, true, err
	case AggIdOfGroupConcat:
		exec, err := makeGroupConcat(mp, id, isDistinct, params, ",")
		return exec, true, err
	case AggIdOfPercentileCont:
		if len(params) != 1 {
			return nil, true, moerr.NewInternalErrorNoCtx("percentile_cont requires one value argument")
		}
		exec, err := makePercentile(mp, id, isDistinct, params[0], orderedPercentileContinuous)
		return exec, true, err
	case AggIdOfPercentileDisc:
		if len(params) != 1 {
			return nil, true, moerr.NewInternalErrorNoCtx("percentile_disc requires one value argument")
		}
		exec, err := makePercentile(mp, id, isDistinct, params[0], orderedPercentileDiscrete)
		return exec, true, err
	case AggIdOfQuantileExactWeighted:
		exec, err := makeQuantileExactWeighted(mp, id, isDistinct, params)
		return exec, true, err
	case AggIdOfJsonArrayAgg:
		def, err := jsonArrayAggDef(params)
		exec, err := makeDefAgg(mp, id, isDistinct, def, err)
		return exec, true, err
	case AggIdOfJsonObjectAgg:
		def, err := jsonObjectAggDef(params)
		exec, err := makeDefAgg(mp, id, isDistinct, def, err)
		return exec, true, err
	}
	return nil, false, nil
}

// makeGroupConcat is one special case of makeMultiAgg.
// it supports creating an aggregation function executor for special aggregation `group_concat()`.
func makeGroupConcat(
	mp *mpool.MPool, aggID int64, isDistinct bool, params []types.Type, separator string) (AggFuncExec, error) {
	def, err := groupConcatDef(params, separator)
	return makeDefAgg(mp, aggID, isDistinct, def, err)
}

// makeDefAgg builds the executor of a definition.
func makeDefAgg(
	mp *mpool.MPool, aggID int64, isDistinct bool,
	def *AggregateDef, err error) (AggFuncExec, error) {
	if err != nil {
		return nil, err
	}
	return newGroupAggExec(mp, aggID, def, isDistinct)
}

func makePercentile(
	mp *mpool.MPool, aggID int64, isDistinct bool, param types.Type, mode orderedPercentileMode) (AggFuncExec, error) {
	def, err := percentileDef([]types.Type{param}, mode)
	if err != nil {
		return nil, err
	}
	return newGroupAggExec(mp, aggID, def, isDistinct)
}

func makeQuantileExactWeighted(
	mp *mpool.MPool, aggID int64, isDistinct bool, params []types.Type) (AggFuncExec, error) {
	def, err := quantileExactWeightedDef(params)
	if err != nil {
		return nil, err
	}
	return newGroupAggExec(mp, aggID, def, isDistinct)
}

func makeMedian(
	mp *mpool.MPool, aggID int64, isDistinct bool, param types.Type) (AggFuncExec, error) {
	def, err := medianDef([]types.Type{param})
	if err != nil {
		return nil, err
	}
	return newGroupAggExec(mp, aggID, def, isDistinct)
}

func (ag *AggFuncExecExpression) UnmarshalFromReader(r io.Reader) error {
	var err error
	if ag.aggID, err = types.ReadInt64(r); err != nil {
		return err
	}
	if ag.isDistinct, err = types.ReadBool(r); err != nil {
		return err
	}
	argLen, err := types.ReadInt32(r)
	if err != nil {
		return err
	}
	for i := int32(0); i < argLen; i++ {
		_, bs, err := types.ReadSizeBytes(r)
		if err != nil {
			return err
		}
		expr := &plan.Expr{}
		if err := proto.Unmarshal(bs, expr); err != nil {
			return err
		}
		if err := expr.ValidateStringLiteralForms(); err != nil {
			return err
		}
		ag.argExpressions = append(ag.argExpressions, expr)
	}
	exLen, err := types.ReadInt32(r)
	if err != nil {
		return err
	}

	// if exLen is 0, the extra config is nil, we SHOULD NOT create a
	// zero length slice, which will cause failure later when people
	// check extraConfig != nil
	if exLen > 0 {
		ag.extraConfig = make([]byte, exLen)
		if _, err := io.ReadFull(r, ag.extraConfig); err != nil {
			return err
		}
	}
	return nil
}
