// Copyright 2023 Matrix Origin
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

package plan

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

const (
	InFilterCardLimitNonPK     = 10000
	InFilterCardLimitPK        = 1000000
	BloomFilterCardLimit       = 100 * InFilterCardLimitNonPK
	InFilterSelectivityLimit   = 0.3
	runtimeFilterMaxBuildRatio = 0.1
)

func GetInFilterCardLimit(sid string) int32 {
	v, ok := runtime.ServiceRuntime(sid).GetGlobalVariables("runtime_filter_limit_in")
	if ok {
		return int32(v.(int64))
	}
	return InFilterCardLimitNonPK
}

func GetInFilterCardLimitOnPK(
	sid string,
	tableCnt float64,
) int32 {
	upper := tableCnt * InFilterSelectivityLimit
	if upper > InFilterCardLimitPK {
		upper = InFilterCardLimitPK
	}
	lower := float64(GetInFilterCardLimit(sid))
	if upper < lower {
		upper = lower
	}
	return int32(upper)
}

func mustRuntimeFilter(node *plan.Node) bool {
	switch node.JoinType {
	case plan.Node_INDEX:
		return true

	case plan.Node_DEDUP:
		return !node.IsRightJoin
	}
	return false
}

// runtimeFilterJoinPolicy is the semantic and delivery contract for a
// broadcast-join runtime filter.  RuntimeFilterSpec describes the filter
// payload, but it does not describe which side may be discarded or where the
// payload can be delivered.  Keep those decisions together so candidate
// generation and physical placement cannot drift apart.
type runtimeFilterJoinPolicy struct {
	eligible              bool
	requiresLocalDelivery bool
}

func analyzeRuntimeFilterJoinPolicy(node *plan.Node) runtimeFilterJoinPolicy {
	if node == nil || node.NodeType != plan.Node_JOIN {
		return runtimeFilterJoinPolicy{}
	}

	switch node.JoinType {
	case plan.Node_LEFT, plan.Node_OUTER, plan.Node_MARK:
		return runtimeFilterJoinPolicy{}

	case plan.Node_SINGLE:
		// A left SINGLE preserves its physical probe side.  Filtering that side
		// would remove the rows which must produce the scalar-subquery NULL for
		// a missing match.  After right conversion and the physical child swap,
		// child 0 is discardable and child 1 remains the preserved side.
		return runtimeFilterJoinPolicy{
			eligible:              node.IsRightJoin,
			requiresLocalDelivery: node.IsRightJoin,
		}

	case plan.Node_ANTI:
		return runtimeFilterJoinPolicy{
			eligible:              node.IsRightJoin,
			requiresLocalDelivery: node.IsRightJoin,
		}

	case plan.Node_DEDUP:
		return runtimeFilterJoinPolicy{eligible: !node.IsRightJoin}

	case plan.Node_RIGHT:
		return runtimeFilterJoinPolicy{eligible: true, requiresLocalDelivery: true}

	case plan.Node_SEMI:
		return runtimeFilterJoinPolicy{eligible: true, requiresLocalDelivery: node.IsRightJoin}

	case plan.Node_INDEX:
		return runtimeFilterJoinPolicy{eligible: true, requiresLocalDelivery: true}

	default:
		return runtimeFilterJoinPolicy{eligible: true}
	}
}

func (builder *QueryBuilder) canSatisfyRuntimeFilterDelivery(node *plan.Node, policy runtimeFilterJoinPolicy) bool {
	if node.JoinType != plan.Node_SINGLE || !policy.requiresLocalDelivery {
		return true
	}
	// forceOneCN is an optimizer diagnostic override which suppresses the
	// automatic placement pass.  A current-CN-only runtime filter must not be
	// generated when that placement guarantee has been disabled.
	return builder.optimizerHints == nil || builder.optimizerHints.forceOneCN == 0
}

func rightSingleLocalDeliveryIsSafe(node, build *plan.Node, upperLimit int32) bool {
	if node.JoinType != plan.Node_SINGLE {
		return true
	}
	if upperLimit <= 0 || build == nil || build.NodeType != plan.Node_TABLE_SCAN || build.Stats == nil {
		return false
	}
	// DefaultStats is an unavailable-statistics sentinel, not evidence that the
	// complete build contains 1,000 rows.  Treating it as an exact upper bound
	// can serialize an arbitrarily large scan only for hashbuild to send PASS.
	if IsDefaultStats(build.Stats) {
		return false
	}
	// LOCAL_COLOCATED applies to the whole preserved/build subtree. Phase 1
	// accepts only a direct scan whose full table cardinality and filtered
	// output both fit exact IN. Looking only at Outcnt would incorrectly force a
	// scan/aggregate of a large input onto one CN merely because its final output
	// was estimated to be small.
	limit := float64(upperLimit)
	return build.Stats.Outcnt <= limit && build.Stats.TableCnt <= limit
}

func localProtocolEnablesVersionedExactKeyContract(sid string) bool {
	// MOProtocolVersion is a service-local compatibility gate written by the
	// deployment control plane. This helper does not discover peers or infer
	// their capabilities. Deployment orchestration is responsible for raising
	// participating services consistently after rollout, and for draining v8
	// work before lowering the gate and reintroducing older participants.
	rt := runtime.ServiceRuntime(sid)
	if rt == nil {
		return false
	}
	value, ok := rt.GetGlobalVariables(runtime.MOProtocolVersion)
	if !ok {
		return false
	}
	version, ok := value.(int64)
	return ok && version >= defines.MORPCVersion8
}

func localProtocolEnablesSortedMembershipFilter(sid string) bool {
	return localProtocolAtLeast(sid, defines.MORPCVersion10)
}

func localProtocolAtLeast(sid string, minimum int64) bool {
	rt := runtime.ServiceRuntime(sid)
	if rt == nil {
		return false
	}
	value, ok := rt.GetGlobalVariables(runtime.MOProtocolVersion)
	if !ok {
		return false
	}
	version, ok := value.(int64)
	return ok && version >= minimum
}

// exactFilterEnv resolves planner dependencies only where the existing codec
// contract needs them. A scan-local caller supplies its values directly.
type exactFilterEnv struct {
	builder     *QueryBuilder
	ctx         context.Context
	service     string
	fromBuilder bool
}

func (env exactFilterEnv) context() context.Context {
	if env.fromBuilder {
		return env.builder.GetContext()
	}
	return env.ctx
}

func (env exactFilterEnv) serviceID() string {
	if env.fromBuilder {
		return env.builder.compCtx.GetProcess().GetService()
	}
	return env.service
}

func (builder *QueryBuilder) exactRuntimeFilterPlanEncoding(
	probeType, buildType types.Type, matchPrefix bool,
) (keycodec.ExactRuntimeFilterEncoding, bool) {
	return exactRuntimeFilterPlanEncoding(exactFilterEnv{builder: builder, fromBuilder: true}, probeType, buildType, matchPrefix)
}

func exactRuntimeFilterPlanEncoding(
	env exactFilterEnv, probeType, buildType types.Type, matchPrefix bool,
) (keycodec.ExactRuntimeFilterEncoding, bool) {
	encoding := keycodec.ExactRuntimeFilterEncodingForPair(probeType, buildType)
	if encoding == keycodec.ExactRuntimeFilterUnsupported {
		return encoding, false
	}
	if (encoding != keycodec.ExactRuntimeFilterRaw ||
		!keycodec.LegacyExactRawProducerSafe(buildType.Oid)) &&
		!localProtocolEnablesVersionedExactKeyContract(
			env.serviceID(),
		) {
		// Only metadata-independent raw types can keep their exact filters below
		// v8. Metadata-dependent contracts, new closures, and types without a
		// legacy consumer executor remain disabled until rollout completes.
		// Guarded BuildExpr still makes an unexpected older producer fail open.
		return keycodec.ExactRuntimeFilterUnsupported, false
	}
	filterFunction := function.InFunctionName
	if matchPrefix {
		filterFunction = function.PrefixInFunctionName
	}
	if _, err := function.GetFunctionByName(
		env.context(), filterFunction, []types.Type{probeType, probeType}); err != nil {
		return keycodec.ExactRuntimeFilterUnsupported, false
	}
	return encoding, true
}

// makeExactRuntimeFilterPair is the single construction boundary for vector-
// backed exact runtime filters. Both specs must be published together, and
// unsupported contracts must leave no consumer dependency, placement
// constraint, or optimistic selectivity behind.
func (builder *QueryBuilder) makeExactRuntimeFilterPair(
	tag int32, matchPrefix bool, upperLimit int32,
	probeExpr, buildExpr *plan.Expr, notOnPk bool,
) (*plan.RuntimeFilterSpec, *plan.RuntimeFilterSpec, bool) {
	return makeExactRuntimeFilterPair(exactFilterEnv{builder: builder, fromBuilder: true}, tag, matchPrefix, upperLimit, probeExpr, buildExpr, notOnPk)
}

// MakeExactRuntimeFilterPair constructs the existing bounded exact-key contract
// for a caller that owns a local producer and its consumer.
func MakeExactRuntimeFilterPair(
	ctx context.Context, service string, tag int32, matchPrefix bool, upperLimit int32,
	probeExpr, buildExpr *plan.Expr, notOnPk bool,
) (probeSpec, buildSpec *plan.RuntimeFilterSpec, ok bool) {
	return makeExactRuntimeFilterPair(exactFilterEnv{ctx: ctx, service: service}, tag, matchPrefix, upperLimit, probeExpr, buildExpr, notOnPk)
}

func makeExactRuntimeFilterPair(
	env exactFilterEnv, tag int32, matchPrefix bool, upperLimit int32,
	probeExpr, buildExpr *plan.Expr, notOnPk bool,
) (probeSpec, buildSpec *plan.RuntimeFilterSpec, ok bool) {
	if probeExpr == nil || probeExpr.GetCol() == nil ||
		buildExpr == nil || buildExpr.GetCol() == nil ||
		buildExpr.GetCol().ColPos < 0 {
		// Scan consumers require a column probe. Function/composite build
		// payloads require a separate codec-and-component contract; validating
		// only their final VARCHAR type would admit false negatives for decimal
		// scale, floating signed zero, and other non-raw equality domains.
		return nil, nil, false
	}
	encoding, ok := exactRuntimeFilterPlanEncoding(env,
		makeTypeByPlan2Expr(probeExpr),
		makeTypeByPlan2Expr(buildExpr),
		matchPrefix,
	)
	if !ok {
		return nil, nil, false
	}

	probeSpec = MakeRuntimeFilter(
		tag, matchPrefix, 0, DeepCopyExpr(probeExpr), notOnPk)
	buildSpec = MakeRuntimeFilter(
		tag, matchPrefix, upperLimit, DeepCopyExpr(buildExpr), notOnPk)
	buildSpec.BuildExpr = DeepCopyExpr(buildSpec.Expr)
	buildSpec.ProbeType = DeepCopyType(&probeExpr.Typ)
	switch encoding {
	case keycodec.ExactRuntimeFilterRaw:
		// Metadata-independent RAW_V1 needs no producer-side transformation.
		// Below v8, retain an identical legacy expression only for types whose
		// old producer and consumer contracts are both safe. Once rollout
		// completes, publish only BuildExpr so compatibility metadata does not
		// permanently inflate every exact-filter plan.
		if !keycodec.LegacyExactRawProducerSafe(
			types.T(buildExpr.Typ.Id),
		) || localProtocolEnablesVersionedExactKeyContract(
			env.serviceID(),
		) {
			buildSpec.Expr = nil
		}
		buildSpec.KeyEncoding = plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1
	case keycodec.ExactRuntimeFilterFloatZeroClosed:
		// An older producer cannot close signed zero. Hide the expression it
		// understands so it publishes PASS rather than unsafe raw bytes.
		buildSpec.Expr = nil
		buildSpec.KeyEncoding = plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_FLOAT_ZERO_CLOSED_V1
	default:
		return nil, nil, false
	}
	return probeSpec, buildSpec, true
}

func (builder *QueryBuilder) exactRuntimeFilterPairContractValid(
	probeSpec, buildSpec *plan.RuntimeFilterSpec,
) bool {
	if probeSpec == nil || buildSpec == nil ||
		probeSpec.Expr == nil || probeSpec.BuildExpr != nil ||
		buildSpec.BuildExpr == nil ||
		buildSpec.ProbeType == nil ||
		probeSpec.Tag != buildSpec.Tag ||
		probeSpec.MatchPrefix != buildSpec.MatchPrefix ||
		probeSpec.NotOnPk != buildSpec.NotOnPk ||
		buildSpec.BuildExpr.GetCol() == nil ||
		buildSpec.BuildExpr.GetCol().ColPos != 0 ||
		len(buildSpec.KeyComponentProbeTypes) != 0 {
		return false
	}
	probeExprType := makeTypeByPlan2Expr(probeSpec.Expr)
	advertisedProbeType := makeTypeByPlan2Type(
		*buildSpec.ProbeType)
	if probeExprType != advertisedProbeType {
		return false
	}
	encoding, ok := builder.exactRuntimeFilterPlanEncoding(
		advertisedProbeType,
		makeTypeByPlan2Expr(buildSpec.BuildExpr),
		buildSpec.MatchPrefix,
	)
	if !ok {
		return false
	}
	switch encoding {
	case keycodec.ExactRuntimeFilterRaw:
		if buildSpec.KeyEncoding !=
			plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1 {
			return false
		}
		if keycodec.LegacyExactRawProducerSafe(
			types.T(buildSpec.BuildExpr.Typ.Id),
		) {
			if localProtocolEnablesVersionedExactKeyContract(
				builder.compCtx.GetProcess().GetService(),
			) {
				return buildSpec.Expr == nil
			}
			return buildSpec.Expr != nil &&
				exprStructuralEqual(buildSpec.Expr, buildSpec.BuildExpr)
		}
		return buildSpec.Expr == nil
	case keycodec.ExactRuntimeFilterFloatZeroClosed:
		return buildSpec.KeyEncoding ==
			plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_FLOAT_ZERO_CLOSED_V1 &&
			buildSpec.Expr == nil
	default:
		return false
	}
}

// makeSerializedExactRuntimeFilterPair constructs the component contract for
// an index tuple key. finalProbeExpr is the encoded index-table column;
// componentProbeExprs are the original indexed columns in encoder order; and
// buildExpr must be serial/serial_full over the corresponding build slots.
//
// A tuple encoder is safe only when every component is raw-compatible. Float
// signed-zero closure cannot be expressed by adding one final tuple value
// without a combinatorial expansion, so float components remain unsupported.
func integerTypeWidth(oid types.T) (int, bool, bool) {
	switch oid {
	case types.T_int8:
		return 8, true, true
	case types.T_int16:
		return 16, true, true
	case types.T_int32:
		return 32, true, true
	case types.T_int64:
		return 64, true, true
	case types.T_uint8:
		return 8, false, true
	case types.T_uint16:
		return 16, false, true
	case types.T_uint32:
		return 32, false, true
	case types.T_uint64:
		return 64, false, true
	default:
		return 0, false, false
	}
}

func safeRuntimeFilterIntegerCast(source, target types.T, narrowing bool) bool {
	sourceWidth, sourceSigned, sourceOK := integerTypeWidth(source)
	targetWidth, targetSigned, targetOK := integerTypeWidth(target)
	if !sourceOK || !targetOK || sourceSigned != targetSigned {
		return false
	}
	if narrowing {
		return targetWidth <= sourceWidth
	}
	return sourceWidth <= targetWidth
}

func serializedRuntimeFilterComponentCol(expr *plan.Expr) *plan.ColRef {
	if expr == nil {
		return nil
	}
	if col := expr.GetCol(); col != nil {
		return col
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || fn.Func.ObjName != "cast" || len(fn.Args) != 2 || fn.Args[0] == nil {
		return nil
	}
	return fn.Args[0].GetCol()
}

func (builder *QueryBuilder) makeSerializedExactRuntimeFilterPair(
	tag int32,
	matchPrefix bool,
	upperLimit int32,
	finalProbeExpr, buildExpr *plan.Expr,
	componentProbeExprs []*plan.Expr,
	notOnPk bool,
) (probeSpec, buildSpec *plan.RuntimeFilterSpec, ok bool) {
	if !localProtocolEnablesVersionedExactKeyContract(
		builder.compCtx.GetProcess().GetService(),
	) || finalProbeExpr == nil || finalProbeExpr.GetCol() == nil ||
		buildExpr == nil || len(componentProbeExprs) == 0 ||
		types.T(finalProbeExpr.Typ.Id) != types.T_varchar ||
		types.T(buildExpr.Typ.Id) != types.T_varchar {
		return nil, nil, false
	}
	fn := buildExpr.GetF()
	if fn == nil || fn.Func == nil ||
		len(fn.Args) != len(componentProbeExprs) {
		return nil, nil, false
	}
	var encodingMarker plan.RuntimeFilterKeyEncoding
	switch fn.Func.ObjName {
	case function.SerialFunctionName:
		if matchPrefix ||
			fn.Func.Obj != function.SerialFunctionEncodeID {
			return nil, nil, false
		}
		encodingMarker =
			plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_SERIAL_V1
	case function.SerialFullFunctionName:
		if !matchPrefix ||
			fn.Func.Obj != function.SerialFullFunctionEncodeID {
			return nil, nil, false
		}
		encodingMarker =
			plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_SERIAL_FULL_V1
	default:
		return nil, nil, false
	}

	finalEncoding, ok := builder.exactRuntimeFilterPlanEncoding(
		makeTypeByPlan2Expr(finalProbeExpr),
		makeTypeByPlan2Expr(buildExpr),
		matchPrefix,
	)
	if !ok || finalEncoding != keycodec.ExactRuntimeFilterRaw {
		return nil, nil, false
	}

	componentProbeTypes := make([]plan.Type, len(componentProbeExprs))
	for i := range componentProbeExprs {
		probeComponent := componentProbeExprs[i]
		buildComponent := fn.Args[i]
		probeCol := serializedRuntimeFilterComponentCol(probeComponent)
		buildCol := serializedRuntimeFilterComponentCol(buildComponent)
		if probeCol == nil || buildCol == nil || buildCol.ColPos < 0 ||
			(buildComponent.GetF() != nil && !safeRuntimeFilterIntegerCast(
				types.T(buildComponent.GetF().Args[0].Typ.Id), types.T(buildComponent.Typ.Id), true)) ||
			!function.SerialTypeSupported(
				types.T(probeComponent.Typ.Id),
			) ||
			!function.SerialTypeSupported(
				types.T(buildComponent.Typ.Id),
			) ||
			keycodec.ExactRuntimeFilterEncodingForPair(
				makeTypeByPlan2Expr(probeComponent),
				makeTypeByPlan2Expr(buildComponent),
			) != keycodec.ExactRuntimeFilterRaw {
			return nil, nil, false
		}
		componentProbeTypes[i] = *DeepCopyType(&probeComponent.Typ)
	}

	probeSpec = MakeRuntimeFilter(
		tag, matchPrefix, 0, DeepCopyExpr(finalProbeExpr), notOnPk)
	buildSpec = MakeRuntimeFilter(
		tag, matchPrefix, upperLimit, DeepCopyExpr(buildExpr), notOnPk)
	buildSpec.BuildExpr = buildSpec.Expr
	buildSpec.Expr = nil
	buildSpec.ProbeType = DeepCopyType(&finalProbeExpr.Typ)
	buildSpec.KeyComponentProbeTypes = componentProbeTypes
	buildSpec.KeyEncoding = encodingMarker
	return probeSpec, buildSpec, true
}

// indexOwnerProbeKeySlot identifies the physical-key equality of a DML
// join that also checks the owner. Both equalities remain in the hash join.
func (builder *QueryBuilder) indexOwnerProbeKeySlot(node, scan *plan.Node) (int, bool) {
	if node.JoinType != plan.Node_INNER || node.IsRightJoin || len(node.OnList) != 2 ||
		len(scan.BindingTags) != 1 || scan.TableDef == nil || scan.TableDef.Pkey == nil ||
		scan.TableDef.Pkey.PkeyColName != catalog.IndexTableIndexColName {
		return 0, false
	}
	tag := scan.BindingTags[0]
	probe, ok := builder.indexOwnerProbes[tag]
	keyCol, hasKey := scan.TableDef.Name2ColIndex[catalog.IndexTableIndexColName]
	ownerCol, hasOwner := scan.TableDef.Name2ColIndex[catalog.IndexTablePrimaryColName]
	if !ok || !hasKey || !hasOwner || probe.keyCol == probe.ownerCol ||
		keyCol != probe.keyCol || ownerCol != probe.ownerCol {
		return 0, false
	}
	keySlot, ownerSlot := -1, -1
	for i, expr := range node.OnList {
		fn := expr.GetF()
		if fn == nil || fn.Func == nil || fn.Func.ObjName != "=" || len(fn.Args) != 2 {
			return 0, false
		}
		col := fn.Args[0].GetCol()
		if col == nil || col.RelPos != tag {
			return 0, false
		}
		switch col.ColPos {
		case probe.keyCol:
			keySlot = i
		case probe.ownerCol:
			ownerSlot = i
		}
	}
	return keySlot, keySlot >= 0 && ownerSlot >= 0 && keySlot != ownerSlot
}

// A single key can probe the original storage column without changing join
// equality. HashBuild closes the exact filter over both signs of zero.
// Float PK readers skip sorted point searches because of NaNs. Request a
// row filter as well as block pruning before serializing the probe rows.
func storageFilterInputs(probe, build *plan.Expr) (*plan.Expr, *plan.Expr, bool) {
	if raw := function.ConstraintKeyInput(probe); raw != nil && function.ConstraintKeyInput(build) != nil {
		return raw, build, types.T(raw.Typ.Id).IsFloat()
	}
	if col, src := function.SerializedFloatColumn(probe), function.SerializedFloatColumn(build); col != nil && src != nil {
		return col, src, true
	}
	return probe, build, false
}

func (builder *QueryBuilder) generateRuntimeFilters(nodeID int32) {
	if builder.qry.Nodes[nodeID].QueryPublicationBarrier || builder.hasPartialQueryPublication(nodeID) {
		return
	}
	node := builder.qry.Nodes[nodeID]
	sid := builder.compCtx.GetProcess().GetService()

	for _, childID := range node.Children {
		builder.generateRuntimeFilters(childID)
	}

	if node.NodeType == plan.Node_FUZZY_FILTER {
		builder.finalizeFuzzyRuntimeFilter(node)
		return
	}

	if builder.isMasterIndexInnerJoin(node) {
		return
	}

	// Build runtime filters only for broadcast join
	if node.NodeType != plan.Node_JOIN {
		return
	}

	// if this node has already pushed runtime filter, just return
	if len(node.RuntimeFilterBuildList) > 0 {
		return
	}

	if node.Stats.HashmapStats.Shuffle {
		rfTag := builder.genNewMsgTag()
		node.RuntimeFilterProbeList = append(node.RuntimeFilterProbeList, MakeRuntimeFilter(rfTag, false, 0, nil, false))
		node.RuntimeFilterBuildList = append(node.RuntimeFilterBuildList, MakeRuntimeFilter(rfTag, false, 0, nil, false))
		return
	}

	policy := analyzeRuntimeFilterJoinPolicy(node)
	if !policy.eligible || !builder.canSatisfyRuntimeFilterDelivery(node, policy) {
		return
	}
	if builder.optimizerHints != nil && builder.optimizerHints.runtimeFilter != 0 && !mustRuntimeFilter(node) {
		return
	}
	if node.JoinType == plan.Node_SINGLE && builder.optimizerHints != nil && builder.optimizerHints.disableRightSingleRF != 0 {
		return
	}

	leftChild := builder.qry.Nodes[node.Children[0]]
	var group *plan.Node
	if leftChild.NodeType == plan.Node_AGG {
		group = leftChild
		leftChild = builder.setGroupProbe(node, group)
		if leftChild == nil {
			return
		}
	}
	if leftChild.NodeType != plan.Node_TABLE_SCAN || leftChild.Limit != nil || leftChild.Offset != nil {
		return
	}

	rightChild := builder.qry.Nodes[node.Children[1]]
	// A proven singleton is independent of stale or unavailable cardinality
	// estimates. Only use it for an otherwise rejected, safe probe; never alter
	// the default-statistics sentinel or the selected join topology.
	singletonChecked, singletonOK, singletonAdmission := false, false, false
	allowSingleton := func() bool {
		if !singletonChecked {
			singletonChecked = true
			singletonOK = builder.singletonRuntimeFilterCandidate(node, leftChild, node.Children[1])
		}
		return singletonOK
	}
	if (!mustRuntimeFilter(node) && rightChild.Stats.Outcnt > 5000000) ||
		(node.Stats.HashmapStats.HashOnPK && rightChild.Stats.Outcnt > 320000) {
		if !allowSingleton() {
			return
		}
		singletonAdmission = true
	}

	leftTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(node.Children[0]) {
		leftTags[tag] = true
	}

	rightTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(node.Children[1]) {
		rightTags[tag] = true
	}

	var probeExprs, buildExprs []*plan.Expr
	var filterRows bool
	publicationScope := builder.queryPublicationBoundaryBelow(nodeID)
	for _, expr := range node.OnList {
		if publicationScope && !builder.queryPublicationExprIsTotal(expr) {
			return
		}
		if isEquiCond(expr, leftTags, rightTags) {
			args := expr.GetF().Args
			probe, build := args[0], args[1]
			if len(node.OnList) == 1 && (node.JoinType == plan.Node_DEDUP || node.JoinType == plan.Node_RIGHT || node.JoinType == plan.Node_ANTI && node.IsRightJoin) {
				probe, build, filterRows = storageFilterInputs(probe, build)
			}
			if !ExprIsZonemappable(builder.GetContext(), probe) &&
				serializedRuntimeFilterComponentCol(probe) == nil {
				return
			}
			probeExprs = append(probeExprs, probe)
			buildExprs = append(buildExprs, build)

		}
	}

	// No equi condition found
	if probeExprs == nil {
		return
	}

	if group != nil {
		// The join still compares the group output. The scan filter must
		// reference the corresponding input slot, never the aggregate tag.
		col := probeExprs[0].GetCol()
		if col == nil || col.RelPos != group.BindingTags[0] || col.ColPos != 0 {
			return
		}
		probeExprs[0] = group.GroupBy[0]
	}

	// The owner equality must stay in the join, but need not be part of the
	// scan filter. The physical key remains a necessary condition on its own.
	ownerKeySlot := -1
	if len(probeExprs) == 2 {
		if slot, ok := builder.indexOwnerProbeKeySlot(node, leftChild); ok {
			ownerKeySlot = slot
			probeExprs = probeExprs[slot : slot+1]
			buildExprs = buildExprs[slot : slot+1]
		}
	}

	for i := range probeExprs {
		probeType := makeTypeByPlan2Expr(probeExprs[i])
		buildType := makeTypeByPlan2Expr(buildExprs[i])
		// Exact runtime-filter payloads eventually reach consumers which compare
		// physical bytes (notably persistent Bloom filters). Generate one only
		// when the producer can close every SQL-equal physical representation
		// for both operands.
		if _, ok := builder.exactRuntimeFilterPlanEncoding(probeType, buildType, false); !ok {
			return
		}
	}

	if len(probeExprs) > 1 {
		tableDef := leftChild.TableDef
		if tableDef == nil || tableDef.Pkey == nil || len(leftChild.BindingTags) == 0 ||
			tableDef.Pkey.PkeyColName != catalog.CPrimaryKeyColName ||
			len(tableDef.Pkey.Names) != len(probeExprs) {
			return
		}
		cpkeyPos, ok := tableDef.Name2ColIndex[catalog.CPrimaryKeyColName]
		if !ok || cpkeyPos < 0 || int(cpkeyPos) >= len(tableDef.Cols) {
			return
		}

		// HashBuild materializes equality keys in probeExprs/buildExprs order.
		// Reorder those slots into the table's primary-key order before serializing
		// so the payload uses the same tuple layout as the hidden composite key.
		keySlots := make(map[int32]int, len(probeExprs))
		probeComponents := make([]*plan.Expr, len(probeExprs))
		for i, probeExpr := range probeExprs {
			col := serializedRuntimeFilterComponentCol(probeExpr)
			if col == nil || (probeExpr.GetF() != nil && !safeRuntimeFilterIntegerCast(
				types.T(probeExpr.GetF().Args[0].Typ.Id), types.T(probeExpr.Typ.Id), false)) {
				return
			}
			if col.ColPos < 0 || int(col.ColPos) >= len(tableDef.Cols) {
				return
			}
			probeComponents[i] = GetColExpr(tableDef.Cols[col.ColPos].Typ, col.RelPos, col.ColPos)
			probeComponents[i].GetCol().Name = col.Name
			if col.RelPos != leftChild.BindingTags[0] {
				return
			}
			if _, exists := keySlots[col.ColPos]; exists {
				return
			}
			keySlots[col.ColPos] = i
		}
		serialArgs := make([]*plan.Expr, len(tableDef.Pkey.Names))
		componentProbeExprs := make([]*plan.Expr, len(tableDef.Pkey.Names))
		for i, name := range tableDef.Pkey.Names {
			pkPos, exists := tableDef.Name2ColIndex[name]
			if !exists {
				return
			}
			slot, exists := keySlots[pkPos]
			if !exists {
				return
			}
			componentProbeExprs[i] = probeComponents[slot]
			serialArg := &plan.Expr{
				Typ:  buildExprs[slot].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: -1, ColPos: int32(slot)}},
			}
			if makeTypeByPlan2Expr(serialArg) != makeTypeByPlan2Expr(componentProbeExprs[i]) {
				var err error
				serialArg, err = appendCastBeforeExpr(builder.GetContext(), serialArg, componentProbeExprs[i].Typ)
				if err != nil {
					return
				}
			}
			serialArgs[i] = serialArg
		}
		buildExpr, err := BindFuncExprImplByPlanExpr(
			builder.GetContext(), function.SerialFunctionName, serialArgs)
		if err != nil {
			return
		}
		probeExpr := GetColExpr(tableDef.Cols[cpkeyPos].Typ, leftChild.BindingTags[0], cpkeyPos)
		probeExpr.GetCol().Name = catalog.CPrimaryKeyColName
		inLimit := GetInFilterCardLimitOnPK(sid, leftChild.Stats.TableCnt)
		if !rightSingleLocalDeliveryIsSafe(node, rightChild, inLimit) {
			return
		}
		rfTag := builder.genNewMsgTag()
		probeSpec, buildSpec, ok := builder.makeSerializedExactRuntimeFilterPair(
			rfTag, false, inLimit, probeExpr, buildExpr, componentProbeExprs, false)
		if !ok {
			return
		}
		leftChild.RuntimeFilterProbeList = append(leftChild.RuntimeFilterProbeList, probeSpec)
		node.RuntimeFilterBuildList = append(node.RuntimeFilterBuildList, buildSpec)
		if node.JoinType != plan.Node_SINGLE {
			recalcStatsByRuntimeFilter(leftChild, node, builder)
		}
		return
	}

	if len(probeExprs) == 1 {
		convertToCPKey := false
		tableDef := leftChild.TableDef
		if tableDef == nil || tableDef.Pkey == nil {
			return
		}
		probeCol := probeExprs[0].GetCol()
		if probeCol == nil {
			return
		}
		sortOrder := GetSortOrder(tableDef, probeCol.ColPos)
		// LOCAL_COLOCATED gives up multi-CN scan bandwidth.  In phase 1 only
		// enable right-SINGLE on the leading PK/cluster key, where exact IN can
		// prune ranges predictably.  A scattered non-key filter may still scan
		// nearly every block and would be a performance regression on one CN.
		if node.JoinType == plan.Node_SINGLE && policy.requiresLocalDelivery && sortOrder != 0 {
			return
		}
		if node.JoinType != plan.Node_INDEX {
			probeNdv := getExprNdv(probeExprs[0], builder)
			if probeNdv <= 1 {
				//maybe not flushed yet, set at least 100 to continue calculation
				probeNdv = 100
			}
			buildSize := node.Stats.HashmapStats.HashmapSize
			// DEDUP probes complete stored keys, including REPLACE's serialized
			// composite PK. Stale small-table NDV must not turn a bounded key
			// lookup into a full scan as flushed objects accumulate. Keep the
			// exact-IN budget; underestimated builds still publish PASS at runtime.
			boundedDedupPK := node.JoinType == plan.Node_DEDUP && sortOrder == 0 &&
				probeCol.Name == tableDef.Pkey.PkeyColName &&
				buildSize <= float64(GetInFilterCardLimitOnPK(sid, leftChild.Stats.TableCnt))

			// A single-row conflict lookup also probes a complete stored key.
			// Keep the exact IN filter even when its NDV is still tiny.
			pointODKU := node.JoinType == plan.Node_RIGHT && builder.singleRowODKUProbes[nodeID] &&
				sortOrder == 0 && probeCol.Name == tableDef.Pkey.PkeyColName
			if buildSize/probeNdv >= runtimeFilterMaxBuildRatio && !boundedDedupPK && !pointODKU {
				if !allowSingleton() {
					return
				}
				singletonAdmission = true
			}
			if sortOrder != 0 {
				// Even on scattered keys, a selective filter before grouping
				// saves the cost of building the discarded groups.
				if group == nil && buildSize/probeNdv >= runtimeFilterMaxBuildRatio*probeNdv/leftChild.Stats.TableCnt {
					if !allowSingleton() {
						return
					}
					singletonAdmission = true
				}
			} else {
				if len(tableDef.Pkey.Names) > 1 && probeCol.Name != catalog.CPrimaryKeyColName {
					convertToCPKey = true
				}
			}
			//todo: need to fix this in the future
			//if probeCol.Name != tableDef.Pkey.PkeyColName && builder.getColOverlap(probeCol) > overlapThreshold {
			//	return
			//}
		}

		notOnPk := filterRows || probeCol.Name != tableDef.Pkey.PkeyColName
		inLimit := GetInFilterCardLimit(sid)
		if sortOrder == 0 {
			inLimit = GetInFilterCardLimitOnPK(sid, leftChild.Stats.TableCnt)
		}
		if group != nil && (inLimit <= 0 || rightChild.Stats.Outcnt > float64(inLimit)) {
			return
		}
		if singletonAdmission && inLimit <= 0 {
			return
		}
		// Placement is decided before hashbuild knows the actual number of
		// unique keys.  If the planner already knows the build cannot fit in an
		// exact IN, hashbuild would send PASS after both scans were forced onto
		// one CN.  Reject that no-benefit topology up front for right-SINGLE.
		if !rightSingleLocalDeliveryIsSafe(node, rightChild, inLimit) {
			return
		}
		if convertToCPKey {
			return
		}

		buildExpr := &plan.Expr{
			Typ: buildExprs[0].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: -1,
					ColPos: 0,
				},
			},
		}
		rfTag := builder.genNewMsgTag()
		probeSpec, buildSpec, ok := builder.makeExactRuntimeFilterPair(
			rfTag, false, inLimit, probeExprs[0], buildExpr, notOnPk)
		if !ok {
			return
		}
		if ownerKeySlot == 1 {
			// HashBuild's RF reads slot 0. Keep its actual key order aligned.
			node.OnList[0], node.OnList[1] = node.OnList[1], node.OnList[0]
		}
		leftChild.RuntimeFilterProbeList = append(leftChild.RuntimeFilterProbeList, probeSpec)
		node.RuntimeFilterBuildList = append(node.RuntimeFilterBuildList, buildSpec)
		// Only a single grouping key bounds the surviving groups by the
		// build keys. Keep parallel grouping for additional DISTINCT columns.
		if group != nil && len(group.GroupBy) == 1 && group.Stats.HashmapStats.Shuffle &&
			builder.smallSetCountDomain(buildExprs[0], min(inLimit, threshHoldForShuffleGroup)) {
			group.Stats.HashmapStats.Shuffle = false
			group.Stats.HashmapStats.ShuffleColIdx = -1
		}
		// SINGLE output cardinality belongs to its semantic preserved side.  Do
		// not feed the existing probe-side RF heuristic into SINGLE stats here;
		// preserved-side cardinality and cost selection are a separate phase.
		if node.JoinType != plan.Node_SINGLE && !singletonAdmission {
			recalcStatsByRuntimeFilter(leftChild, node, builder)
		}
		return
	}
}

// finalizeFuzzyRuntimeFilter makes build-side selection, delivery, and
// selectivity one planner decision. The candidate is constructed with the
// fuzzy node, but no stats or placement are changed until final costs are
// available here. Compile treats a surviving versioned pair as the explicit
// build-on-sink decision.
func (builder *QueryBuilder) finalizeFuzzyRuntimeFilter(node *plan.Node) {
	if node == nil ||
		node.FuzzyBuildSide !=
			plan.Node_FUZZY_BUILD_SIDE_UNSPECIFIED {
		// The explicit decision is the idempotency boundary. DML planning can
		// traverse the same step more than once, after the first traversal has
		// already rewritten scan statistics.
		return
	}
	if len(node.RuntimeFilterBuildList) == 0 {
		return
	}
	clearPair := func(scan *plan.Node) {
		node.RuntimeFilterBuildList = nil
		if scan != nil {
			scan.RuntimeFilterProbeList = nil
		}
	}
	if len(node.Children) != 2 {
		clearPair(nil)
		return
	}
	tableScan := builder.qry.Nodes[node.Children[0]]
	sinkScan := builder.qry.Nodes[node.Children[1]]
	if tableScan == nil || sinkScan == nil ||
		tableScan.NodeType != plan.Node_TABLE_SCAN ||
		tableScan.Stats == nil || sinkScan.Stats == nil ||
		len(tableScan.RuntimeFilterProbeList) != 1 ||
		len(node.RuntimeFilterBuildList) != 1 ||
		!builder.exactRuntimeFilterPairContractValid(
			tableScan.RuntimeFilterProbeList[0],
			node.RuntimeFilterBuildList[0],
		) {
		clearPair(tableScan)
		return
	}
	if !localProtocolEnablesVersionedExactKeyContract(
		builder.compCtx.GetProcess().GetService(),
	) {
		// RuntimeFilterSpec is a new FuzzyFilter pipeline field. An older CN
		// drops it entirely and therefore cannot publish terminal PASS. Remove
		// both ends before any placement/stats side effect while such a peer may
		// participate.
		clearPair(tableScan)
		return
	}

	if safeRatio(tableScan.Stats.Cost, sinkScan.Stats.Cost, 1) < 0.3 {
		// Build-on-table has no supported delivery direction. Leave the
		// original scan statistics and multi-CN placement untouched.
		node.FuzzyBuildSide = plan.Node_FUZZY_BUILD_SIDE_TABLE
		clearPair(tableScan)
		return
	}

	node.FuzzyBuildSide = plan.Node_FUZZY_BUILD_SIDE_SINK
	tableScan.Stats.ForceOneCN = true
	recalcStatsByRuntimeFilter(tableScan, node, builder)
}

func (builder *QueryBuilder) isMasterIndexInnerJoin(node *plan.Node) bool {
	// In Master Index, INNER Joins in the query plan should not have runtime filters, as it sets
	// input rows to 0 for right child, which is not expected.
	// https://github.com/matrixorigin/matrixone/issues/14876#issuecomment-2148824892
	if !(node.JoinType == plan.Node_INNER && len(node.Children) == 2) {
		return false
	}

	leftChild := builder.qry.Nodes[node.Children[0]]
	rightChild := builder.qry.Nodes[node.Children[1]]

	if leftChild.TableDef == nil || leftChild.TableDef.Cols == nil || len(leftChild.TableDef.Cols) != 3 {
		return false
	}

	if rightChild.TableDef == nil || rightChild.TableDef.Cols == nil || len(rightChild.TableDef.Cols) != 3 {
		return false
	}

	// In Master Index, both the children are from the same master index table.
	if leftChild.TableDef.Name != rightChild.TableDef.Name {
		return false
	}

	// Check if left child is a master/secondary index table
	//TODO: verify if Cols will contain  __mo_cpkey
	for _, column := range leftChild.TableDef.Cols {
		if column.Name == catalog.MasterIndexTablePrimaryColName {
			continue
		}
		if column.Name == catalog.MasterIndexTableIndexColName {
			continue
		}
		if column.Name == catalog.Row_ID {
			continue
		}
		return false
	}

	// Check if right child is a master/secondary index table
	for _, column := range rightChild.TableDef.Cols {
		if column.Name == catalog.MasterIndexTablePrimaryColName {
			continue
		}
		if column.Name == catalog.MasterIndexTableIndexColName {
			continue
		}
		if column.Name == catalog.Row_ID {
			continue
		}
		return false
	}

	return true

}
