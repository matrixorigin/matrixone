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
	"cmp"
	"context"
	"encoding/json"
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	sqlutil "github.com/matrixorigin/matrixone/pkg/sql/util"
)

const (
	InFilterCardLimitNonPK   = 10000
	InFilterCardLimitPK      = 1000000
	BloomFilterCardLimit     = 100 * InFilterCardLimitNonPK
	InFilterSelectivityLimit = 0.3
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
	case plan.Node_LEFT, plan.Node_OUTER, plan.Node_MARK, plan.Node_ASOF, plan.Node_ASOF_LEFT:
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
		// A RIGHT ANTI join's filter drops list rows whose key the outer side
		// lacks, NULL keys included. A null-aware join must see a NULL list
		// key (x NOT IN (list) is then never TRUE), so a list key that is not
		// proven NOT NULL gets no filter; the local domains follow this policy.
		eligible := node.IsRightJoin && !node.NullAwareList
		return runtimeFilterJoinPolicy{
			eligible:              eligible,
			requiresLocalDelivery: eligible,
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

func (builder *QueryBuilder) rightSingleLocalDeliveryIsSafe(node, build *plan.Node, upperLimit int32) bool {
	if node.JoinType != plan.Node_SINGLE {
		return true
	}
	if upperLimit <= 0 || build == nil || build.NodeType != plan.Node_TABLE_SCAN || build.Stats == nil {
		return false
	}
	// DefaultStats is an unavailable-statistics sentinel, not evidence that the
	// complete build contains 1,000 rows.  It is still safe to let HashBuild
	// decide IN versus PASS at runtime when the query would already execute on a
	// single CN: local delivery then adds no placement downgrade, while the
	// runtime upper limit bounds the optional exact-key collection.  Keep forced
	// multi-CN diagnostics and naturally distributed plans on the old fallback.
	if IsDefaultStats(build.Stats) {
		if builder == nil || builder.qry == nil ||
			(builder.optimizerHints != nil && builder.optimizerHints.execType == 3) {
			return false
		}
		return GetExecType(builder.qry, false, false) != ExecTypeAP_MULTICN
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
	rt := runtime.ServiceRuntime(sid)
	if rt == nil {
		return false
	}
	value, ok := rt.GetGlobalVariables(runtime.MOProtocolVersion)
	if !ok {
		return false
	}
	version, ok := value.(int64)
	return ok && version >= defines.MORPCVersion10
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

func safeRuntimeFilterIntegerCast(source, target types.T, narrowing bool) bool {
	sourceWidth, sourceSigned, sourceOK := keycodec.RuntimeFilterIntegerWidth(source)
	targetWidth, targetSigned, targetOK := keycodec.RuntimeFilterIntegerWidth(target)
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

// makeSerializedExactRuntimeFilterPair constructs the component contract for
// an index tuple key. finalProbeExpr is the encoded index-table column;
// componentProbeExprs are the original indexed columns in encoder order; and
// buildExpr must be serial/serial_full over the corresponding build slots.
//
// A tuple encoder is safe only when every component is raw-compatible. Float
// signed-zero closure cannot be expressed by adding one final tuple value
// without a combinatorial expansion, so float components remain unsupported.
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

// runtimeFilterOnCompositeKey reports whether a join's keys are the columns of
// the probe scan's composite primary key, so they can filter it as that key.
func runtimeFilterOnCompositeKey(scan *plan.Node, probeExprs []*plan.Expr) bool {
	tableDef := scan.TableDef
	if tableDef == nil || tableDef.Pkey == nil || len(scan.BindingTags) == 0 ||
		tableDef.Pkey.PkeyColName != catalog.CPrimaryKeyColName ||
		len(tableDef.Pkey.Names) != len(probeExprs) {
		return false
	}
	for _, expr := range probeExprs {
		col := serializedRuntimeFilterComponentCol(expr)
		if col == nil || col.RelPos != scan.BindingTags[0] || col.ColPos < 0 || int(col.ColPos) >= len(tableDef.Cols) ||
			!slices.Contains(tableDef.Pkey.Names, tableDef.Cols[col.ColPos].Name) {
			return false
		}
	}
	return true
}

// runtimeFilterKeySlot picks the one join key that filters a scan when the keys
// together are not its primary key: the column the scan is sorted on first. A
// filter on it skips whole blocks; on any other column it tests every row of
// the scan, which costs more than it saves when the join's other keys already
// leave few rows. It returns -1 if no key is that column.
func runtimeFilterKeySlot(scan *plan.Node, probeExprs []*plan.Expr) int {
	if scan.TableDef == nil || len(scan.BindingTags) == 0 {
		return -1
	}
	for i, expr := range probeExprs {
		col := expr.GetCol()
		if col != nil && col.RelPos == scan.BindingTags[0] && sqlutil.GetSortOrder(scan.TableDef, col.ColPos) == 0 {
			return i
		}
	}
	return -1
}

func (builder *QueryBuilder) generateRuntimeFilters(nodeID int32) {
	point := &pointRuntimeFilterContext{root: nodeID}
	builder.generateRuntimeFiltersInTree(nodeID, newDeepRuntimeFilterTree(builder.qry, nodeID), point)
	builder.orderRuntimeFilterProbes()
}

// orderRuntimeFilterProbes puts the runtime filters of each scan in the order
// of their expected selectivity, the most selective first. A scan evaluates
// its row filters in order, each on the rows the ones before it kept, so a
// weak filter first tests every row that a strong one would have removed.
// The expected selectivity is the build side's rows over the probe key's
// distinct values; a filter whose either count is unknown goes last.
func (builder *QueryBuilder) orderRuntimeFilterProbes() {
	buildRows := make(map[int32]float64)
	for _, node := range builder.qry.Nodes {
		if node == nil || node.Stats == nil || node.Stats.HashmapStats == nil {
			continue
		}
		for _, spec := range node.RuntimeFilterBuildList {
			buildRows[spec.Tag] = node.Stats.HashmapStats.HashmapSize
		}
	}
	for _, node := range builder.qry.Nodes {
		if node == nil || node.NodeType != plan.Node_TABLE_SCAN || len(node.RuntimeFilterProbeList) < 2 {
			continue
		}
		selectivity := make(map[*plan.RuntimeFilterSpec]float64, len(node.RuntimeFilterProbeList))
		for _, spec := range node.RuntimeFilterProbeList {
			selectivity[spec] = 1
			rows, ok := buildRows[spec.Tag]
			if !ok || spec.Expr == nil || rows <= 0 {
				continue
			}
			if ndv := getExprNdv(spec.Expr, builder); ndv > 0 {
				selectivity[spec] = min(rows/ndv, 1)
			}
		}
		slices.SortStableFunc(node.RuntimeFilterProbeList, func(a, b *plan.RuntimeFilterSpec) int {
			return cmp.Compare(selectivity[a], selectivity[b])
		})
	}
}

func (builder *QueryBuilder) generateRuntimeFiltersInTree(nodeID int32, deepTree *deepRuntimeFilterTree, point *pointRuntimeFilterContext) {
	for _, childID := range builder.qry.Nodes[nodeID].Children {
		builder.generateRuntimeFiltersInTree(childID, deepTree, point)
	}
	builder.generateNodeRuntimeFilterInTree(nodeID, 0, deepTree, point)
}

// keyBound is used only by the late, already-local DELETE maintenance pass.
// It bounds distinct keys, never build rows or the mandatory join map.
func (builder *QueryBuilder) generateNodeRuntimeFilter(nodeID int32, keyBound float64) {
	builder.generateNodeRuntimeFilterInTree(nodeID, keyBound, nil, nil)
}

func (builder *QueryBuilder) generateNodeRuntimeFilterInTree(nodeID int32, keyBound float64, deepTree *deepRuntimeFilterTree, point *pointRuntimeFilterContext) {
	node := builder.qry.Nodes[nodeID]
	sid := builder.compCtx.GetProcess().GetService()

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

	// Shuffle specs above are dependencies, not optional scan filters. Apply
	// the disable hint to both single-key and composite broadcast candidates.
	if builder.optimizerHints != nil && builder.optimizerHints.runtimeFilter != 0 && !mustRuntimeFilter(node) {
		return
	}

	policy := analyzeRuntimeFilterJoinPolicy(node)
	if !policy.eligible || !builder.canSatisfyRuntimeFilterDelivery(node, policy) {
		return
	}
	if node.JoinType == plan.Node_SINGLE && builder.optimizerHints != nil && builder.optimizerHints.disableRightSingleRF != 0 {
		return
	}

	leftChild := builder.qry.Nodes[node.Children[0]]

	if leftChild.NodeType == plan.Node_EXTERNAL_SCAN {
		builder.addHivePartitionRuntimeFilter(node, leftChild, sid)
		return
	}

	deep := leftChild.NodeType != plan.Node_TABLE_SCAN
	if leftChild.Limit != nil || leftChild.Offset != nil ||
		(deep && (deepTree == nil || !deepRuntimeFilterJoin(node))) {
		return
	}

	rightChild := builder.qry.Nodes[node.Children[1]]
	if !mustRuntimeFilter(node) && rightChild.Stats.Outcnt > 5000000 {
		return
	}
	if node.Stats.HashmapStats.HashOnPK && rightChild.Stats.Outcnt > 320000 {
		return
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

	for _, expr := range node.OnList {
		if deep {
			// isEquiCond normalizes equality arguments in place. Deep admission
			// may still fail below; neither success nor fallback should rewrite
			// an existing join condition while merely extracting filter keys.
			expr = DeepCopyExpr(expr)
		}
		if isEquiCond(expr, leftTags, rightTags) {
			args := expr.GetF().Args
			// IVF joins back through serialized row identities, but storage
			// prunes the original float PK. Only peel the lossless pair for
			// this optional filter, never for the authoritative ON predicate.
			if !deep && node.JoinType == plan.Node_INNER && len(node.OnList) == 1 {
				left, right := function.SerialFloatColumn(args[0]), function.SerialFloatColumn(args[1])
				if left != nil && right != nil && makeTypeByPlan2Expr(left) == makeTypeByPlan2Expr(right) {
					col := right.GetCol()
					id, ok := builder.tag2NodeID[col.RelPos]
					if ok && col.ColPos == 0 && builder.qry.Nodes[id].IndexSearchScan != nil {
						probeExprs, buildExprs = append(probeExprs, left), append(buildExprs, right)
						continue
					}
				}
			}
			if !ExprIsZonemappable(builder.GetContext(), args[0]) &&
				serializedRuntimeFilterComponentCol(args[0]) == nil {
				return
			}
			probeExprs = append(probeExprs, args[0])
			buildExprs = append(buildExprs, args[1])

		}
	}

	// No equi condition found
	if probeExprs == nil {
		return
	}

	// The build side's key slot that a single-key filter reads.
	buildSlot := 0
	if !deep && len(probeExprs) > 1 && !runtimeFilterOnCompositeKey(leftChild, probeExprs) {
		// A probe row whose value of one key is missing from the build side
		// cannot match all keys, so one key still filters soundly. DML keeps
		// its own index-maintenance filters.
		if builder.qry.StmtType != plan.Query_SELECT {
			return
		}
		buildSlot = runtimeFilterKeySlot(leftChild, probeExprs)
		if buildSlot < 0 {
			return
		}
		probeExprs = probeExprs[buildSlot : buildSlot+1]
		buildExprs = buildExprs[buildSlot : buildSlot+1]
	}
	if deep {
		if len(probeExprs) != 1 || probeExprs[0].GetCol() == nil || buildExprs[0].GetCol() == nil {
			return
		}
		leftChild, probeExprs[0] = builder.deepRuntimeFilterScan(deepTree, node.Children[0], probeExprs[0])
		if leftChild == nil {
			return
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
			serialArg := GetColExpr(buildExprs[slot].Typ, -1, int32(slot))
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
		if !builder.rightSingleLocalDeliveryIsSafe(node, rightChild, inLimit) {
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
		if node.JoinType != plan.Node_SINGLE && !deep {
			recalcStatsByRuntimeFilter(leftChild, node, builder)
		}
		return
	}

	if len(probeExprs) == 1 {
		tableDef := leftChild.TableDef
		if tableDef == nil || tableDef.Pkey == nil {
			return
		}
		probeCol := probeExprs[0].GetCol()
		if probeCol == nil {
			return
		}
		sortOrder := sqlutil.GetSortOrder(tableDef, probeCol.ColPos)
		componentFilter := false
		var pointLimit int32
		var pointDomain float64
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
			if keyBound > 0 {
				buildSize = keyBound
				// The bounded DELETE proof uses the complete hidden index PK.
				// Each exact key can match at most one visible index row, even
				// when the sampled distinct count is stale.
				if sortOrder == 0 && probeCol.Name == tableDef.Pkey.PkeyColName &&
					hasKnownScanCardinality(leftChild.Stats) {
					probeNdv = max(probeNdv, leftChild.Stats.TableCnt)
				}
			}
			// DEDUP probes complete stored keys, including REPLACE's serialized
			// composite PK. Stale small-table NDV must not turn a bounded key
			// lookup into a full scan as flushed objects accumulate. Keep the
			// exact-IN budget; underestimated builds still publish PASS at runtime.
			boundedDedupPK := node.JoinType == plan.Node_DEDUP && sortOrder == 0 &&
				probeCol.Name == tableDef.Pkey.PkeyColName &&
				buildSize <= float64(GetInFilterCardLimitOnPK(sid, leftChild.Stats.TableCnt))
			// The candidate keys of a vector search bound its row fetch, which reads the
			// candidate rows' vectors: the filter is kept whatever the candidate count.
			vectorRowFetch := builder.isVectorRowFetchScan(leftChild.NodeId)
			// Like DEDUP, a one-row conflict lookup probes a complete stored
			// key. Small stale NDV must not suppress its exact IN filter.
			pointOnDup := node.JoinType == plan.Node_RIGHT && builder.singleRowOnDupProbes[nodeID] &&
				sortOrder == 0 && probeCol.Name == tableDef.Pkey.PkeyColName
			if buildSize/probeNdv >= 0.1 && !boundedDedupPK && !vectorRowFetch && !pointOnDup {
				if keyBound == 0 && sortOrder == 0 {
					pointLimit = builder.pointRuntimeFilterCandidate(point, nodeID, node, leftChild, probeExprs[0])
					if pointLimit > 0 {
						// The probe is its complete physical primary key. A stale
						// NDV must not hide the known scan cardinality.
						pointDomain = probeNdv
						if hasKnownScanCardinality(leftChild.Stats) {
							pointDomain = max(pointDomain, leftChild.Stats.TableCnt)
						}
						if 1/pointDomain >= 0.1 {
							pointLimit = 0
						}
					}
				}
				if pointLimit == 0 {
					if keyBound == 0 {
						builder.recordDeleteIndexCostRejection(node, leftChild)
					}
					return
				}
			}
			if sortOrder != 0 {
				if keyBound == 0 {
					buildSize = builder.runtimeFilterBuildRows(node)
				}
				if buildSize/probeNdv >= 0.1*probeNdv/leftChild.Stats.TableCnt {
					if keyBound == 0 {
						builder.recordDeleteIndexCostRejection(node, leftChild)
					}
					return
				}
			} else {
				componentFilter = len(tableDef.Pkey.Names) > 1 && probeCol.Name != catalog.CPrimaryKeyColName
				// Newly admit component filtering only without a placement
				// downgrade or suppressing fallible/volatile scan predicates.
				if componentFilter && (policy.requiresLocalDelivery && !deep || !areTruncationSafePredicates(leftChild.FilterList)) {
					return
				}
			}
			//todo: need to fix this in the future
			//if probeCol.Name != tableDef.Pkey.PkeyColName && builder.getColOverlap(probeCol) > overlapThreshold {
			//	return
			//}
		}

		// A leading composite-key component can use its own zonemap and an
		// ordinary column IN predicate. It is not the serialized full key:
		// keep NotOnPk so the scan also applies exact row filtering, without
		// routing this partial key through primary-key lookup or prefix IN.
		notOnPk := probeCol.Name != tableDef.Pkey.PkeyColName
		inLimit := GetInFilterCardLimit(sid)
		if sortOrder == 0 && !componentFilter {
			inLimit = GetInFilterCardLimitOnPK(sid, leftChild.Stats.TableCnt)
			// Multi-key REPLACE already looked up the stored victims.
			// Bound repeated validation probes by both the per-partition
			// allowance and the scan's selectivity budget. Even a default
			// estimate is useful for costing, never for excluding rows.
			// HashBuild publishes PASS if the actual key count overflows.
			if parts := builder.replaceProbePartitions[leftChild]; parts > 0 && inLimit > 0 {
				budget := leftChild.Stats.TableCnt * InFilterSelectivityLimit
				inLimit = max(1, inLimit/parts)
				if budget > 0 && budget < float64(inLimit) {
					inLimit = max(1, int32(budget))
				}
			}
		}
		if pointLimit > 0 {
			if inLimit < 1 {
				return
			}
			inLimit = min(inLimit, pointLimit)
			// Even at the cap, the filter should cover less than ten percent
			// of the estimated probe domain. Avoid converting huge NDVs to int.
			if pointDomain < 10*float64(inLimit+1) {
				inLimit = min(inLimit, int32(math.Ceil(pointDomain/10))-1)
			}
		}
		if keyBound > 0 && keyBound > float64(inLimit) {
			return
		}
		// Components need ordinary-column row filtering, not full-PK lookup.
		// Keep its configured budget; a wrong low estimate still falls back to
		// PASS when HashBuild observes more actual keys than this limit.
		if componentFilter && node.Stats.HashmapStats.HashmapSize > float64(inLimit) {
			return
		}
		// Placement is decided before hashbuild knows the actual number of
		// unique keys.  If the planner already knows the build cannot fit in an
		// exact IN, hashbuild would send PASS after both scans were forced onto
		// one CN.  Reject that no-benefit topology up front for right-SINGLE.
		if !builder.rightSingleLocalDeliveryIsSafe(node, rightChild, inLimit) {
			return
		}
		buildExpr := GetColExpr(buildExprs[0].Typ, -1, int32(buildSlot))
		rfTag := builder.genNewMsgTag()
		probeSpec, buildSpec, ok := builder.makeExactRuntimeFilterPair(
			rfTag, false, inLimit, probeExprs[0], buildExpr, notOnPk)
		if !ok {
			return
		}
		leftChild.RuntimeFilterProbeList = append(leftChild.RuntimeFilterProbeList, probeSpec)
		node.RuntimeFilterBuildList = append(node.RuntimeFilterBuildList, buildSpec)
		// SINGLE output cardinality belongs to its semantic preserved side.  Do
		// not feed the existing probe-side RF heuristic into SINGLE stats here;
		// preserved-side cardinality and cost selection are a separate phase.
		// A filter expected to PASS reduces nothing.
		if node.JoinType != plan.Node_SINGLE && !deep && keyBound == 0 && pointLimit == 0 &&
			!exactRuntimeFilterExpectedToPass(node, buildSpec) {
			recalcStatsByRuntimeFilter(leftChild, node, builder)
		}
		return
	}
}

// runtimeFilterBuildRows is the build size that decides whether an exact
// filter on a column the probe is not sorted by pays: the larger of the join's
// hashmap size and the build rows join ordering estimated
// (QueryBuilder.capacityRows). Such a filter prunes no blocks, so it pays only
// by rejecting rows, and it takes its scan from the join's build domain, which
// rejects the same rows for less. Admitted on too small an estimate, it costs
// more than it saves: JOB 7c's cast_info.movie_id filter, admitted for 6,666
// build rows (ordering: 53,297; actual 14,194), took the scan from 134 ms to
// 550 ms. A filter on a sort key prunes blocks, and keeps the final estimate.
func (builder *QueryBuilder) runtimeFilterBuildRows(join *plan.Node) float64 {
	rows := join.Stats.HashmapStats.HashmapSize
	if len(join.Children) == 2 {
		rows = max(rows, builder.capacityRows[builder.qry.Nodes[join.Children[1]]])
	}
	return rows
}

// exactRuntimeFilterExpectedToPass reports whether the planner expects a join's
// exact IN filter on an ordinary probe column to publish PASS, which HashBuild
// does once the build holds more distinct keys than the filter's limit.
// HashmapSize counts build rows; they are keys only in a build keyed by its
// complete primary key (HashOnPK). A build with duplicate keys may fit the
// limit in keys, and a point filter (limit 1) is its own admission.
//
// The filter stays planned: HashBuild still publishes IN when the actual keys
// fit, and only then. It does not keep its scan from the join's build domain,
// which filters once the IN would PASS (TPC-H Q17 builds 20,031 part keys
// against 10,000 for lineitem.l_partkey).
func exactRuntimeFilterExpectedToPass(join *plan.Node, build *plan.RuntimeFilterSpec) bool {
	return build != nil && build.NotOnPk && build.UpperLimit > 1 && join.Stats != nil &&
		join.Stats.HashmapStats != nil && join.Stats.HashmapStats.HashOnPK &&
		join.Stats.HashmapStats.HashmapSize > float64(build.UpperLimit)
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

// addHivePartitionRuntimeFilter binds a direct ordinary equality only. More
// complex joins and non-partition expressions keep the original external scan.
func (builder *QueryBuilder) addHivePartitionRuntimeFilter(join, scan *plan.Node, sid string) {
	if (join.JoinType != plan.Node_INNER && join.JoinType != plan.Node_SEMI) || join.IsRightJoin ||
		len(join.OnList) != 1 || len(scan.BindingTags) != 1 || len(scan.RuntimeFilterProbeList) != 0 ||
		scan.TableDef == nil || scan.Limit != nil || scan.Offset != nil {
		return
	}
	eq := join.OnList[0].GetF()
	if eq == nil || eq.Func.ObjName != "=" || len(eq.Args) != 2 {
		return
	}
	probe, build := eq.Args[0], eq.Args[1]
	if probe.GetCol() == nil || build.GetCol() == nil {
		return
	}
	if probe.GetCol().RelPos != scan.BindingTags[0] {
		probe, build = build, probe
	}
	col := probe.GetCol()
	if col.RelPos != scan.BindingTags[0] || col.ColPos < 0 || int(col.ColPos) >= len(scan.TableDef.Cols) ||
		!slices.Contains(builder.enumerateTags(join.Children[1]), build.GetCol().RelPos) {
		return
	}
	oid := types.T(probe.Typ.Id)
	if !oid.IsInteger() && oid != types.T_date && oid != types.T_varchar && oid != types.T_text {
		return
	}
	name := scan.TableDef.Cols[col.ColPos].Name
	if !isHiveRuntimePartition(scan.TableDef, name) {
		return
	}
	limit := min(GetInFilterCardLimit(sid), runtimefilter.HiveMaxKeys)
	if limit <= 0 {
		return
	}
	slot := &plan.Expr{Typ: build.Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: -1, ColPos: 0}}}
	probeSpec, buildSpec, ok := builder.makeExactRuntimeFilterPair(builder.genNewMsgTag(), false, limit, probe, slot, true)
	if !ok {
		return
	}
	scan.RuntimeFilterProbeList = append(scan.RuntimeFilterProbeList, probeSpec)
	join.RuntimeFilterBuildList = append(join.RuntimeFilterBuildList, buildSpec)
}

func isHiveRuntimePartition(def *plan.TableDef, name string) bool {
	var opts struct {
		HivePartitioning  bool
		HivePartitionCols []string
	}
	return def != nil && json.Unmarshal([]byte(def.Createsql), &opts) == nil &&
		opts.HivePartitioning && slices.Contains(opts.HivePartitionCols, name)
}

// HivePartitionRuntimeFilterTags recognizes the exact optional pairs emitted
// by addHivePartitionRuntimeFilter after column remapping. A scan's tag alone
// does not authorize dropping its producer or changing its collection budget.
func HivePartitionRuntimeFilterTags(q *plan.Query) []int32 {
	var tags []int32
	for _, j := range q.Nodes {
		if j.GetNodeType() != plan.Node_JOIN || (j.JoinType != plan.Node_INNER && j.JoinType != plan.Node_SEMI) || j.IsRightJoin ||
			j.GetStats().GetHashmapStats().GetShuffle() || len(j.Children) != 2 || len(j.RuntimeFilterBuildList) != 1 || len(j.OnList) != 1 {
			continue
		}
		id := j.Children[0]
		if id < 0 || int(id) >= len(q.Nodes) {
			continue
		}
		scan := q.Nodes[id]
		if scan.GetNodeType() != plan.Node_EXTERNAL_SCAN || len(scan.RuntimeFilterProbeList) != 1 || scan.TableDef == nil {
			continue
		}
		build, probe := j.RuntimeFilterBuildList[0], scan.RuntimeFilterProbeList[0]
		if !ordinaryRuntimeFilterSpec(probe) || !ordinaryRuntimeFilterSpec(build) || probe.Tag != build.Tag ||
			!probe.NotOnPk || !build.NotOnPk || probe.MatchPrefix || build.MatchPrefix ||
			build.KeyEncoding != plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1 || build.BuildExpr.GetCol() == nil ||
			build.UpperLimit <= 0 || build.UpperLimit > runtimefilter.HiveMaxKeys {
			continue
		}
		col := probe.Expr.GetCol()
		if col == nil || col.ColPos < 0 || int(col.ColPos) >= len(scan.TableDef.Cols) {
			continue
		}
		if isHiveRuntimePartition(scan.TableDef, scan.TableDef.Cols[col.ColPos].GetName()) {
			tags = append(tags, build.Tag)
		}
	}
	return tags
}
