// Copyright 2021 - 2022 Matrix Origin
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

package function

import (
	"context"
	"fmt"
	"slices"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var allSupportedFunctions [1000]FuncNew

// SerialFloatColumn recognizes the lossless single-column SERIAL used for
// fetching a stored IVF row. No cast, SQL float equality, or tuple coercion.
func SerialFloatColumn(expr *plan.Expr) *plan.Expr {
	f := expr.GetF()
	if f == nil || f.Func.GetObj() != SerialFunctionEncodeID || f.Func.GetObjName() != SerialFunctionName ||
		len(f.Args) != 1 || f.Args[0].GetCol() == nil {
		return nil
	}
	arg := f.Args[0]
	// typeswitch:partial only FLOAT and DOUBLE physical PKs use this rewrite.
	if oid := types.T(arg.Typ.Id); oid == types.T_float32 || oid == types.T_float64 {
		return arg
	}
	return nil
}

// resultMPool returns the pool a function result allocates through. A result
// wrapper built on an accounted MPool view charges its account; growing the
// result vector directly must use that same pool, not proc's, or the charge
// is lost. The wrapper exposes its pool through MPool() when available.
func resultMPool(result vector.FunctionResultWrapper, proc *process.Process) *mpool.MPool {
	if r, ok := result.(interface{ MPool() *mpool.MPool }); ok {
		if mp := r.MPool(); mp != nil {
			return mp
		}
	}
	return proc.Mp()
}

func registerFunction(fn FuncNew) {
	if allSupportedFunctions[fn.functionId].Overloads != nil {
		panic(fmt.Sprintf("duplicate SQL function ID %d", fn.functionId))
	}
	allSupportedFunctions[fn.functionId] = fn
}

// register all supported functions.
func initAllSupportedFunctions() {
	for _, fn := range supportedOperators {
		registerFunction(fn)
	}
	for _, fn := range supportedStringBuiltIns {
		registerFunction(fn)
	}
	for _, fn := range supportedDateAndTimeBuiltIns {
		registerFunction(fn)
	}
	for _, fn := range supportedMathBuiltIns {
		registerFunction(fn)
	}
	for _, fn := range supportedArrayOperations {
		registerFunction(fn)
	}
	for _, fn := range supportedControlBuiltIns {
		registerFunction(fn)
	}
	for _, fn := range supportedOthersBuiltIns {
		registerFunction(fn)
	}

	for _, fn := range supportedWindowInNewFramework {
		registerFunction(fn)
	}
	for _, fn := range supportedAggInNewFramework {
		registerFunction(fn)
	}
}

// AggregateIDByName returns the aggregate id (overload id) of the builtin
// aggregate named name. ok is false when name is no builtin aggregate.
func AggregateIDByName(name string) (id int64, ok bool) {
	fid, exists := getFunctionIdByNameWithoutErr(name)
	if !exists || !allSupportedFunctions[fid].isAggregate() {
		return 0, false
	}
	return EncodeOverloadID(fid, 0), true
}

func GetFunctionIsAggregateByName(name string) bool {
	fid, exists := getFunctionIdByNameWithoutErr(name)
	if !exists {
		return false
	}
	f := allSupportedFunctions[fid]
	return f.isAggregate()
}

// GetAggregateFunctionIdByName returns the id of the builtin aggregate a
// function name resolves to; ok is false when the name is not a builtin
// aggregate. Rules that look at an unbound call use it to switch on the id
// rather than on the spelling, so aliases share one answer.
func GetAggregateFunctionIdByName(name string) (fid int32, ok bool) {
	fid, exists := getFunctionIdByNameWithoutErr(name)
	if !exists || !allSupportedFunctions[fid].isAggregate() {
		return 0, false
	}
	return fid, true
}

func GetFunctionIsWinFunByName(name string) bool {
	fid, exists := getFunctionIdByNameWithoutErr(name)
	if !exists {
		return false
	}
	f := allSupportedFunctions[fid]
	return f.isWindow()
}

func GetFunctionIsWinOrderFunByName(name string) bool {
	fid, exists := getFunctionIdByNameWithoutErr(name)
	if !exists {
		return false
	}
	f := allSupportedFunctions[fid]
	return f.isWindowOrder()
}

func GetFunctionIsWinValueFunByName(name string) bool {
	fid, exists := getFunctionIdByNameWithoutErr(name)
	if !exists {
		return false
	}
	f := allSupportedFunctions[fid]
	return f.isWindowValue()
}

// GetFunctionIsWinIndicatorFunByName reports whether name is one of the
// technical-indicator window kernels (issue #29949): WIN_VALUE-class
// registrations that the window operator evaluates through the indicator
// state machine instead of the value/aggregate paths. They are never
// aggregates and never carry aggexec kernels.
func GetFunctionIsWinIndicatorFunByName(name string) bool {
	fid, exists := getFunctionIdByNameWithoutErr(name)
	return exists && GetFunctionIsWinIndicatorFunById(fid)
}

// GetFunctionIsWinIndicatorFunById is the ID-set membership of the indicator
// kernel family, shared by the executor dispatch, the frame-ignoring window
// binding and the binder's section-4 surface validation.
func GetFunctionIsWinIndicatorFunById(fid int32) bool {
	switch fid {
	case SMA, WMA, TRIMA, EMA, WILDER, KAMA, DEMA, TEMA, T3, MMAXDRAWDOWN, CUMPOSITIVESTREAK:
		return true
	}
	return false
}

// GetFunctionIsWinEwmFunByName reports whether the name is one of the
// ewmMean/ewmVar/ewmStd/ewmCov/ewmCorr window statistics: the window
// operator's EWM dispatch, the binder validations, the cache-exclusion
// detection and explain printing all key on this single registry fact.
func GetFunctionIsWinEwmFunByName(name string) bool {
	fid, exists := getFunctionIdByNameWithoutErr(name)
	if !exists {
		return false
	}
	return fid == EWM_MEAN || fid == EWM_VAR || fid == EWM_STD ||
		fid == EWM_COV || fid == EWM_CORR
}

// EwmFunctionIdByName resolves an ewm name to its function id.
func EwmFunctionIdByName(name string) (int32, bool) {
	fid, exists := getFunctionIdByNameWithoutErr(name)
	if !exists {
		return 0, false
	}
	if fid == EWM_MEAN || fid == EWM_VAR || fid == EWM_STD ||
		fid == EWM_COV || fid == EWM_CORR {
		return fid, true
	}
	return 0, false
}

// GetFunctionIgnoresWindowFrameByName reports whether a window function
// operates on partition-relative row positions instead of the current frame.
func GetFunctionIgnoresWindowFrameByName(name string) bool {
	fid, exists := getFunctionIdByNameWithoutErr(name)
	if !exists {
		return false
	}
	if fid == LAG || fid == LEAD {
		return true
	}
	// The indicator kernels define extent through the period parameter;
	// a frame-less OVER clause binds with the default synthetic frame and
	// explicit frames are rejected by the window binder.
	return GetFunctionIsWinIndicatorFunById(fid)
}

func GetFunctionIsVolatileOrRealTimeRelatedByName(name string) bool {
	fid, exists := getFunctionIdByNameWithoutErr(name)
	if !exists {
		return false
	}
	for _, ov := range allSupportedFunctions[fid].Overloads {
		if ov.IsVolatile() || ov.IsRealTimeRelated() {
			return true
		}
	}
	return false
}

// GetFunctionValueUnstableByID reports the resolved function's own instability
// within one execution. Callers must inspect its arguments separately.
// Execution stability does not relax folding or diagnostic-count restrictions.
func GetFunctionValueUnstableByID(overloadID int64) (unstable, known bool) {
	ov, known := GetFunctionByIdWithoutError(overloadID)
	if !known {
		return false, false
	}
	return ov.IsVolatile() && !ov.executionStable, true
}

// provenPureValueFunctions lists every SQL builtin registration that is
// positively proven to evaluate as a pure value transformation: an
// in-process computation over its own argument vectors with no effects
// outside the expression tree - no external service, no process-global or
// session state, no catalog access, no randomness. The guarded fold of a
// metadata-only publication-binding probe admits a nested function call
// only through this list, never through the absence of other flags:
// llm_chat is registered STRICT without the internal-machinery class bit
// and without a volatile or real-time-related overload, and a review
// counterexample showed those negative predicates alone admitting it and
// its executor issuing the HTTP request during publication and
// subscription validation. Add a name only after auditing every overload
// the registration carries; proven_pure_foldable_test.go pins each listed
// name to a non-internal class and the registry-scan admission rule, and every
// registration outside this set keeps its rejection whatever its flags
// declare. The round-14 follow-up review completed the classification for
// ordinary SQL constant expressions: every writable builtin whose clean
// overloads are a deterministic in-process value transformation of their own
// argument vectors is listed, so a valid stored definition folds in the
// guarded probe exactly as ordinary binding folds it. The audit keeps OUT,
// deliberately and with its names pinned by the same test: the
// environment, session and build readers (charset, collation, version,
// current_* identity and validate_password_strength), the clock- and
// zone-dependent transforms whose result varies with the session time
// zone rather than the operands (from_unixtime, convert_tz), the
// randomness sources (random_bytes), the program interpreters and service
// callers (llm_chat, llm_embedding, starlark, try_starlark, jq, try_jq),
// the fulltext match machinery that reads query and index context,
// aggregates and window functions, and plan-internal helpers a persisted
// definition never names (serial*, physical_*, to_interval*,
// __mo_json_* and the range-prefix predicates).
var provenPureValueFunctions = map[string]struct{}{
	// Pure boolean comparison, logic, truth-value and membership predicates
	// of operand values.
	"=": {}, "<=>": {}, ">": {}, ">=": {}, "<": {}, "<=": {}, "<>": {}, "!=": {},
	"and": {}, "or": {}, "xor": {}, "not": {},
	"is": {}, "isnot": {}, "isnotnull": {}, "istrue": {}, "isnottrue": {},
	"isfalse": {}, "isnotfalse": {},
	"between": {}, "in": {}, "not_in": {}, "like": {}, "ilike": {},
	// Pure bitwise value operators.
	"&": {}, "|": {}, "^": {}, "<<": {}, ">>": {},
	// Pure numeric and arithmetic value transforms.
	"abs": {}, "acos": {}, "asin": {}, "atan": {}, "atan2": {}, "bit_count": {},
	"ceil": {}, "ceiling": {}, "cos": {}, "cot": {}, "degrees": {}, "exp": {},
	"floor": {}, "ln": {}, "log": {}, "log2": {}, "log10": {}, "mod": {},
	"pi": {}, "pow": {}, "power": {}, "radians": {}, "round": {}, "sign": {},
	"sin": {}, "sqrt": {}, "tan": {}, "truncate": {},
	"sinh": {}, "cosh": {}, "tanh": {}, "asinh": {}, "acosh": {}, "atanh": {},
	"format_bytes": {}, "format_pico_time": {},
	// Pure textual value transforms of constant operands.
	"ascii": {}, "bin": {}, "bit_length": {}, "char_length": {}, "character_length": {},
	"concat": {}, "concat_ws": {}, "conv": {}, "crc32": {}, "elt": {}, "export_set": {},
	"field": {}, "find_in_set": {}, "hex": {}, "left": {}, "length": {}, "locate": {},
	"lower": {}, "lpad": {}, "ltrim": {}, "make_set": {}, "md5": {}, "mid": {},
	"oct": {}, "octet_length": {}, "ord": {}, "position": {}, "quote": {},
	"repeat": {}, "replace": {}, "reverse": {}, "right": {}, "rpad": {}, "rtrim": {},
	"sha1": {}, "sha2": {}, "soundex": {}, "space": {}, "strcmp": {}, "substr": {},
	"substring": {}, "substring_index": {}, "trim": {}, "unhex": {}, "upper": {},
	"binary": {}, "char": {}, "empty": {}, "endswith": {}, "startswith": {},
	"insert": {}, "instr": {}, "reg_match": {}, "not_reg_match": {},
	"regexp_instr": {}, "regexp_like": {}, "regexp_replace": {}, "regexp_substr": {},
	"split_part": {}, "compress": {}, "encode": {}, "decode": {},
	"to_base64": {}, "from_base64": {},
	// Pure date and time value transforms of constant operands: coercions of
	// date parts, calendar parts, pure arithmetic and formatting keyed only
	// by their own arguments.
	"addtime": {}, "subtime": {},
	"date": {}, "time": {}, "timestamp": {},
	"year": {}, "month": {}, "day": {}, "hour": {}, "minute": {}, "second": {},
	"microsecond": {}, "quarter": {}, "weekofyear": {}, "weekday": {}, "yearweek": {},
	"dayname": {}, "monthname": {}, "last_day": {}, "extract": {},
	"date_format": {}, "time_format": {}, "date_trunc": {}, "get_format": {},
	"dayofmonth": {}, "dayofweek": {}, "dayofyear": {},
	"to_days": {}, "to_seconds": {}, "from_days": {},
	"sec_to_time": {}, "time_to_sec": {}, "makedate": {}, "maketime": {},
	"period_add": {}, "period_diff": {}, "timediff": {}, "timestampdiff": {},
	"timestampadd": {}, "date_add": {}, "date_sub": {}, "interval": {},
	// Pure JSON value-tree transforms of constant operands: readers,
	// extractors, validators and tree editors that never leave the process
	// and key only on their own argument values.
	"json_extract": {}, "json_extract_string": {}, "json_extract_float64": {},
	"json_quote": {}, "json_unquote": {}, "json_row": {}, "json_value": {},
	"json_length": {}, "json_depth": {}, "json_type": {}, "json_valid": {},
	"json_keys": {}, "json_pretty": {}, "json_contains": {}, "json_contains_path": {},
	"json_overlaps": {}, "json_storage_size": {}, "json_storage_free": {},
	"json_schema_valid": {}, "json_schema_validation_report": {},
	"json_array": {}, "json_object": {}, "json_set": {}, "json_insert": {},
	"json_replace": {}, "json_remove": {}, "json_merge": {}, "json_merge_preserve": {},
	"json_merge_patch": {}, "json_array_append": {}, "json_array_insert": {},
	"member of": {},
	// Pure UUID and network-address value transforms.
	"is_uuid": {}, "uuid_to_bin": {}, "bin_to_uuid": {},
	"uuid_extract_version": {}, "uuid_extract_timestamp": {},
	"inet_aton": {}, "inet_ntoa": {}, "inet6_aton": {}, "inet6_ntoa": {},
	"is_ipv4": {}, "is_ipv6": {}, "is_ipv4_compat": {}, "is_ipv4_mapped": {},
	// Pure geometry value functions of their own arguments: constructors,
	// readers, measurements and predicates over constant geometry values.
	"st_astext": {}, "st_geomfromtext": {}, "st_asbinary": {},
	"st_geometrytype": {}, "st_x": {}, "st_y": {},
	"st_numgeometries": {}, "st_geometryn": {}, "st_isempty": {},
	"st_distance": {}, "st_srid": {}, "st_length": {}, "st_area": {},
	"st_contains": {}, "st_within": {}, "st_startpoint": {}, "st_endpoint": {},
	"st_pointn": {}, "st_exteriorring": {}, "st_numinteriorring": {},
	"st_interiorringn": {}, "st_numpoints": {}, "st_isclosed": {},
	"st_iscollection": {}, "st_dimension": {}, "st_issimple": {}, "st_isring": {},
	"st_envelope": {}, "st_centroid": {}, "st_boundary": {}, "st_isvalid": {},
	"st_pointonsurface": {}, "st_intersects": {}, "st_disjoint": {},
	"st_touches": {}, "st_crosses": {}, "st_overlaps": {}, "st_equals": {},
	"st_covers": {}, "st_coveredby": {}, "st_geomfromwkb": {},
	"st_pointfromtext": {}, "st_linefromtext": {}, "st_polyfromtext": {},
	"st_mpointfromtext": {}, "st_mlinefromtext": {}, "st_mpolyfromtext": {},
	"st_geomcollfromtext": {}, "st_pointfromwkb": {}, "st_linefromwkb": {},
	"st_polyfromwkb": {}, "st_mpointfromwkb": {}, "st_mlinefromwkb": {},
	"st_mpolyfromwkb": {}, "st_geomcollfromwkb": {},
	"st_longitude": {}, "st_latitude": {}, "st_swapxy": {}, "st_validate": {},
	"st_makeenvelope": {}, "st_distance_sphere": {}, "st_geohash": {},
	"st_latfromgeohash": {}, "st_longfromgeohash": {}, "st_pointfromgeohash": {},
	"mbrcontains": {}, "mbrcoveredby": {}, "mbrcovers": {}, "mbrdisjoint": {},
	"mbrequals": {}, "mbrintersects": {}, "mbroverlaps": {}, "mbrtouches": {},
	"mbrwithin": {}, "st_asgeojson": {}, "st_geomfromgeojson": {},
	"st_convexhull": {}, "st_simplify": {}, "st_collect": {},
	"st_lineinterpolatepoint": {}, "st_lineinterpolatepoints": {},
	"st_pointatdistance": {}, "st_frechetdistance": {}, "st_hausdorffdistance": {},
	"st_union": {}, "st_intersection": {}, "st_difference": {},
	"st_symdifference": {}, "st_buffer": {}, "point": {}, "st_point32": {},
	// Pure bitmap, hyperloglog, vector and geo-cell scalar value transforms.
	"hll_cardinality": {}, "bitmap_bit_position": {}, "bitmap_bucket_number": {},
	"bitmap_count": {},
	"summation":    {}, "l1_norm": {}, "l2_norm": {}, "inner_product": {},
	"cosine_similarity": {}, "vector_dims": {}, "normalize_l2": {},
	"l2_distance": {}, "l2_distance_sq": {}, "cosine_distance": {}, "l1_distance": {},
	"l2_distance_xc": {}, "l2_distance_sq_xc": {},
	"vecf32_from_base64": {}, "vecf64_from_base64": {}, "vecbf16_from_base64": {},
	"vecf16_from_base64": {}, "vecint8_from_base64": {}, "vecuint8_from_base64": {},
	"s2_cellid": {}, "s2_cellid_level": {}, "s2_cellid_center": {},
	"s2_cellid_area": {}, "s2_cellid_parent": {},
	"s2_cellid_edgeneighbors": {}, "s2_cellid_edgeneighbours": {},
	"s2_cellid_allneighbors": {}, "s2_cellid_allneighbours": {},
	"s2_cellid_areneighbors": {}, "s2_cellid_areneighbours": {},
	"h3_h3index": {}, "h3_h3index_resolution": {}, "h3_h3index_center": {},
	"h3_h3index_boundary": {}, "h3_h3index_parent": {},
	"h3_h3index_neighbors": {}, "h3_h3index_neighbours": {},
	"h3_h3index_areneighbors": {}, "h3_h3index_areneighbours": {},
	// Pure constant branch selection and reduction.
	"case": {}, "coalesce": {}, "greatest": {}, "iff": {}, "ifnull": {}, "least": {},
	"name_const": {},
}

// provenPureValueFunctionIds is the resolved id view of
// provenPureValueFunctions. Every listed name must resolve at package
// init: a silent drop would silently weaken the guarded fold's gate.
var provenPureValueFunctionIds map[int32]struct{}

func init() {
	provenPureValueFunctionIds = make(map[int32]struct{}, len(provenPureValueFunctions))
	for name := range provenPureValueFunctions {
		fid, ok := functionIdRegister[name]
		if !ok {
			panic(fmt.Sprintf("proven pure builtin %q is not a registered function", name))
		}
		provenPureValueFunctionIds[fid] = struct{}{}
	}
}

// GetFunctionIsProvenPureFoldableById reports, for the resolved overload
// overloadID, whether the guarded fold of a metadata-only binding probe
// may evaluate it for a constant tree: the overload's function belongs to
// the curated provenPureValueFunctions set, the internal-machinery class
// bit never qualifies (plain or combined with other class flags, such as
// mo_is_legacy_temporary_table's INTERNAL|STRICT). The rejection must test
// the bit through testFlag, never compare the whole word. The resolved
// overload must also carry neither the volatile
// (CannotFold) nor the real-time-related flag. Membership is the purity
// proof: absence of the excluded flags establishes nothing - llm_chat
// carries none of them and its executor still performs an HTTP request -
// so a registration outside the curated set is rejected and the probe
// keeps that node un-evaluated.
func GetFunctionIsProvenPureFoldableById(overloadID int64) bool {
	fid, oIndex := DecodeOverloadID(overloadID)
	if !validFunctionOverloadID(fid, oIndex) {
		return false
	}
	if _, proven := provenPureValueFunctionIds[fid]; !proven {
		return false
	}
	if allSupportedFunctions[fid].testFlag(plan.Function_INTERNAL) {
		return false
	}
	ov := allSupportedFunctions[fid].Overloads[oIndex]
	return !ov.CannotFold() && !ov.IsRealTimeRelated()
}

// IsEffectFreeCall reports whether evaluating the call has no effect besides
// its result, so that it may be evaluated again over the same or fewer rows. It
// admits the proven pure functions and, besides them, native operators and
// conversions that only compute from their arguments. The conversions of ENUM
// and SET values are among them although they are declared volatile.
func IsEffectFreeCall(fn *plan.Function) bool {
	if fn == nil || fn.Func == nil || fn.RoutineCall != nil || fn.ValueIndex > 0 {
		return false
	}
	fid, _ := DecodeOverloadID(fn.Func.Obj)
	switch fid {
	case UNARY_PLUS, UNARY_MINUS, UNARY_TILDE, PLUS, MINUS, MULTI, DIV, INTEGER_DIV, MOD,
		ISNULL, IN_RANGE, PREFIX_EQ, PREFIX_IN, PREFIX_IN_ROW, PREFIX_BETWEEN, PREFIX_IN_RANGE,
		CAST, STR_TO_DATE, SERIAL, SERIAL_FULL,
		CAST_INDEX_TO_VALUE, CAST_VALUE_TO_INDEX, CAST_INDEX_VALUE_TO_INDEX,
		CAST_INDEX_TO_SET_VALUE, CAST_SET_VALUE_TO_INDEX, CAST_SET_INDEX_VALUE_TO_INDEX,
		ENUM_DISPLAY_TO_INDEX, ENUM_GENERAL_CI_KEY, ENUM_GENERAL_CI_COMPARE:
		return true
	}
	return GetFunctionIsProvenPureFoldableById(fn.Func.Obj)
}

func GetFunctionIsWinOrderFunById(overloadID int64) bool {
	fid, oIndex := DecodeOverloadID(overloadID)
	if !validFunctionOverloadID(fid, oIndex) {
		return false
	}
	return allSupportedFunctions[fid].isWindowOrder()
}

func validFunctionOverloadID(fid, oIndex int32) bool {
	return fid >= 0 && int(fid) < len(allSupportedFunctions) &&
		int(fid) == allSupportedFunctions[fid].functionId &&
		oIndex >= 0 && int(oIndex) < len(allSupportedFunctions[fid].Overloads)
}

// IsConstant applies the existing folding policy, including prepare-time
// parameter and statement-time handling, at the function semantic owner.
func IsConstant(expr *plan.Expr, varAndParamIsConst bool) bool {
	return isConstant(expr, varAndParamIsConst, varAndParamIsConst, constantForFolding)
}

// IsFoldCandidate admits deterministic expressions for speculative evaluation.
// Unlike IsConstant, this is not permission to relocate or eliminate effects:
// the folder must isolate diagnostics and publish only a warning-free result.
func IsFoldCandidate(expr *plan.Expr, varAndParamIsConst bool) bool {
	return isConstant(expr, varAndParamIsConst, varAndParamIsConst, constantForFoldCandidate)
}

// IsConstantArgument decides whether an explicitly constant SQL argument can
// be evaluated without row, parameter, or statement-clock inputs. The normal
// expression executor preserves lazy branches when such an argument is a CASE.
func IsConstantArgument(expr *plan.Expr) bool {
	return isConstant(expr, false, false, constantForArgument)
}

// IsStatementConstant conservatively admits speculative evaluation and endpoint
// CONST provenance. Parameters and variables must already be materialized.
func IsStatementConstant(expr *plan.Expr) bool {
	return isConstant(expr, false, true, constantForFolding)
}

// IsRuntimeConstant admits one row-independent value for a scan. Parameters
// retain their runtime binding promise; lazy selectors stay unevaluated.
func IsRuntimeConstant(expr *plan.Expr) bool {
	return isConstant(expr, true, true, constantForRuntime)
}

// RequiresRuntimeEvaluation identifies a function-owned evaluation boundary.
// Neither the call nor its arguments may be folded into a reusable plan.
// This family property also protects malformed overloads until their normal
// binding/execution owner can validate them.
func RequiresRuntimeEvaluation(expr *plan.Expr) bool {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	if plan.IsGuardedLiteralCase(fn) {
		return true
	}
	fid, _ := DecodeOverloadID(fn.Func.GetObj())
	return fid >= 0 && int(fid) < len(allSupportedFunctions) && allSupportedFunctions[fid].runtimeOnly
}

// ContainsRuntimeBound observes registered execution boundaries in a tree.
func ContainsRuntimeBound(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	if fn := expr.GetF(); fn != nil && fn.Func != nil {
		if RequiresRuntimeEvaluation(expr) {
			return true
		}
		for _, arg := range fn.Args {
			if ContainsRuntimeBound(arg) {
				return true
			}
		}
	}
	if list := expr.GetList(); list != nil {
		for _, item := range list.List {
			if ContainsRuntimeBound(item) {
				return true
			}
		}
	}
	return false
}

type constantPurpose uint8

const (
	constantForFolding constantPurpose = iota
	constantForRuntime
	constantForFoldCandidate
	constantForArgument
)

func isConstant(expr *plan.Expr, allowParameters, currentExecution bool, purpose constantPurpose) bool {
	if expr == nil {
		return false
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Lit, *plan.Expr_T, *plan.Expr_Vec:
		return true
	case *plan.Expr_Fold:
		return e.Fold != nil && e.Fold.IsConst
	case *plan.Expr_P, *plan.Expr_V:
		return allowParameters
	case *plan.Expr_List:
		if e.List == nil {
			return false
		}
		for _, arg := range e.List.List {
			if !isConstant(arg, allowParameters, currentExecution, purpose) {
				return false
			}
		}
		return true
	case *plan.Expr_F:
		if e.F == nil || e.F.Func == nil || e.F.RoutineCall != nil {
			return false
		}
		fid, _ := DecodeOverloadID(e.F.Func.GetObj())
		if purpose != constantForRuntime && RequiresRuntimeEvaluation(expr) {
			return false
		}
		if fid == CASE && (purpose == constantForFolding || purpose == constantForFoldCandidate) {
			return false
		}
		f, ok := GetFunctionByIdWithoutError(e.F.Func.GetObj())
		if !ok || f.IsVolatile() ||
			(f.HasRowScopedDiagnostics() && purpose != constantForFoldCandidate && purpose != constantForArgument) ||
			(f.IsRealTimeRelated() && !currentExecution) {
			return false
		}
		if (purpose == constantForRuntime || purpose == constantForArgument) && (allSupportedFunctions[fid].isAggregate() || allSupportedFunctions[fid].isWindow()) {
			return false
		}
		for _, arg := range e.F.Args {
			if !isConstant(arg, allowParameters, currentExecution, purpose) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// CanUseZoneMapComparison checks whether physical byte ordering represents the
// bound SQL comparison domain. CHAR comparisons ignore trailing spaces, which
// the persisted raw-byte min/max and bloom metadata do not represent.
func CanUseZoneMapComparison(overloadID int64, args []*plan.Expr) bool {
	fid, _ := DecodeOverloadID(overloadID)
	// Persisted zone maps and bloom filters still store the original bytes.
	// Native Unicode collations compare UCA keys instead, so admitting these
	// predicates would allow a bytewise metadata probe to prune a matching row.
	// Keep the admission owner conservative until the persisted summary domain
	// carries the same collation identity and probe encoding.
	for _, arg := range args {
		if arg != nil && types.IsUnicodeCollation(uint8(arg.Typ.Charset)) {
			return false
		}
	}
	switch fid {
	case IN, NOT_IN:
		if len(args) != 2 || args[1] == nil {
			return false
		}
		// List execution uses its first item type; a folded tuple can retain
		// the outer T_tuple declaration, so encoded vectors own their type.
		switch tuple := args[1].Expr.(type) {
		case *plan.Expr_List:
			if tuple.List == nil || len(tuple.List.List) == 0 {
				return false
			}
			for _, item := range tuple.List.List {
				if item == nil || types.T(item.Typ.Id) == types.T_char || types.IsUnicodeCollation(uint8(item.Typ.Charset)) {
					return false
				}
			}
			return true
		case *plan.Expr_Vec:
			// The actual consumer validates and decodes the carrier once. Its
			// outer tuple declaration cannot prove physical membership order.
			return tuple.Vec != nil
		case *plan.Expr_Fold:
			return tuple.Fold != nil && !tuple.Fold.IsConst
		default:
			return false
		}
	case EQUAL, NULL_SAFE_EQUAL, NOT_EQUAL, GREAT_THAN, GREAT_EQUAL, LESS_THAN, LESS_EQUAL, BETWEEN:
		if len(args) == 2 && args[0] != nil && args[1] != nil && IsJSONNumericComparison(types.T(args[0].Typ.Id), types.T(args[1].Typ.Id)) {
			return false
		}
		if len(args) == 0 {
			return false
		}
		for _, arg := range args {
			if arg == nil {
				return false
			}
		}
		// The registered comparison kernels dispatch on operand zero. A raw
		// Sval literal uses the executor's canonical VARCHAR container even
		// when the plan declares CHAR (notably the empty string).
		if types.T(args[0].Typ.Id) == types.T_char {
			lit := args[0].GetLit()
			if lit == nil || lit.Isnull {
				return false
			}
			_, varcharLiteral := lit.Value.(*plan.Literal_Sval)
			return varcharLiteral
		}
	}
	return true
}

func GetFunctionIsZonemappableById(ctx context.Context, overloadID int64) (bool, error) {
	fid, oIndex := DecodeOverloadID(overloadID)
	if !validFunctionOverloadID(fid, oIndex) {
		return false, moerr.NewInvalidInput(ctx, "function overload id not found")
	}
	f := allSupportedFunctions[fid]
	if f.Overloads[oIndex].CannotFold() {
		return false, nil
	}
	return f.testFlag(plan.Function_ZONEMAPPABLE), nil
}

func GetFunctionById(ctx context.Context, overloadID int64) (f overload, err error) {
	fid, oIndex := DecodeOverloadID(overloadID)
	if !validFunctionOverloadID(fid, oIndex) {
		return overload{}, moerr.NewInvalidInput(ctx, "function overload id not found")
	}
	return allSupportedFunctions[fid].Overloads[oIndex], nil
}

func GetLayoutById(ctx context.Context, overloadID int64) (FuncExplainLayout, error) {
	fid, oIndex := DecodeOverloadID(overloadID)
	if !validFunctionOverloadID(fid, oIndex) {
		return 0, moerr.NewInvalidInput(ctx, "function overload id not found")
	}
	return allSupportedFunctions[fid].layout, nil
}

func GetFunctionByIdWithoutError(overloadID int64) (f overload, exists bool) {
	fid, oIndex := DecodeOverloadID(overloadID)
	if !validFunctionOverloadID(fid, oIndex) {
		return overload{}, false
	}
	return allSupportedFunctions[fid].Overloads[oIndex], true
}

func GetFunctionByName(ctx context.Context, name string, args []types.Type) (r FuncGetResult, err error) {
	return getFunctionByName(ctx, name, args, nil)
}

// StringDomainCheckMode separates an operand's current string domain from the
// provenance rules that decide whether it participates in regexp charset
// compatibility. A single boolean cannot represent both PREPARE-time
// uncertainty and MySQL's execute-time parameter-marker exception.
type StringDomainCheckMode uint8

const (
	// StringDomainCheckKnown applies the operand's current text/binary domain.
	StringDomainCheckKnown StringDomainCheckMode = iota
	// StringDomainCheckDeferred omits a PREPARE-time runtime-owned domain. The
	// concrete execution must bind the operand again with a non-deferred mode.
	StringDomainCheckDeferred
	// StringDomainCheckParamMarker keeps the marker's current domain for
	// compatibility with a fixed binary operand, but a binary marker does not
	// itself trigger MySQL's static-binary restriction.
	StringDomainCheckParamMarker
	// StringDomainCheckDomainless omits a bare, untyped NULL literal.
	StringDomainCheckDomainless
	// StringDomainCheckBinaryCast makes CAST AS BINARY a static binary VARCHAR
	// trigger, unlike a physical BINARY column. Its execution type is unchanged.
	StringDomainCheckBinaryCast
	// StringDomainCheckBinaryBlob keeps an expression's logical BLOB domain
	// compatible without turning its execution type into a VARCHAR trigger.
	StringDomainCheckBinaryBlob
)

// GetFunctionByNameWithStringDomainCheckModes resolves a function while
// preserving the provenance needed by regexp charset checks. Ordinary argument
// types remain authoritative for overload selection, casts, result metadata,
// and the executor's effective text/binary domain.
func GetFunctionByNameWithStringDomainCheckModes(
	ctx context.Context, name string, args []types.Type, modes []StringDomainCheckMode,
) (r FuncGetResult, err error) {
	if len(modes) != len(args) {
		return r, moerr.NewInternalErrorf(
			ctx, "string domain check mode count %d does not match argument count %d",
			len(modes), len(args))
	}
	return getFunctionByName(ctx, name, args, modes)
}

func getFunctionByName(
	ctx context.Context, name string, args []types.Type, stringDomainModes []StringDomainCheckMode,
) (r FuncGetResult, err error) {
	r.fid, err = getFunctionIdByName(ctx, name)
	if err != nil {
		return r, err
	}
	f := allSupportedFunctions[r.fid]
	if len(f.Overloads) == 0 || f.checkFn == nil {
		return r, moerr.NewNYIf(ctx, "should implement the function %s", name)
	}

	checkInputs := mixedBitIntegerOperands(ctx, r.fid, args)
	check := f.checkArgumentTypesWidening(checkInputs, stringDomainModes)
	releasedRandomBytes := r.fid == RANDOM_BYTES && V42TableDumpBinding(ctx)
	if releasedRandomBytes {
		// v4.2 bound the signed and unsigned overloads with ordinary casts.
		check = fixedTypeMatch(f.Overloads[:2], args)
	}
	if r.fid == JSON_TYPE && V42TableDumpBinding(ctx) &&
		(check.status == succeedMatched || check.status == succeedWithCast) {
		// The released physical overload remains executable for stored expressions.
		// Only DUMP/LOAD origin replay selects it; fresh SQL keeps the current bind.
		check.idx = 0
	}
	if r.fid == BINARY && LegacyBinaryForTableDump(ctx) {
		check = fixedTypeMatch(f.Overloads[:1], args)
	}
	if r.fid == PERIOD_ADD || r.fid == PERIOD_DIFF {
		if ctx != nil {
			if resolved, ok := ctx.Value(periodBindingProbeKey{}).(*bool); ok {
				*resolved = true
			}
		}
		binding := PeriodBindingFromContext(ctx)
		if binding.UsesReleasedArguments() {
			// Released definitions used ordinary casts and all seven physical
			// signatures. #35113 moved new 4.2-dev calls to the second set.
			check = fixedTypeMatch(f.Overloads[:PeriodCurrentOverload], args)
			if binding == PeriodBindingV42Dev &&
				(check.status == succeedMatched || check.status == succeedWithCast) {
				check.idx += int(PeriodCurrentOverload)
			}
		} else if binding == PeriodBindingPreMain &&
			(check.status == succeedMatched || check.status == succeedWithCast) {
			// Pre-PR main already used INT64 arguments with the old kernel.
			check.idx = 0
		}
	}
	if legacyIntegerDecimalCoercions(ctx) {
		check = legacyIntegerDecimalCheck(r.fid, args, check)
	} else if LegacyDecimalIntermediatePrecision(ctx) {
		check = legacyDecimalPrecisionCheck(r.fid, args, check)
	}
	var unixBinding UnixTimestampBinding
	if r.fid == UNIX_TIMESTAMP {
		unixBinding = UnixTimestampBindingFromContext(ctx)
		switch unixBinding {
		case UnixTimestampV42, UnixTimestampBeforeDatetime:
			check = fixedTypeMatch(f.Overloads[:4], args)
		case UnixTimestampBeforeBounds:
			check = legacyUnixTimestampTypeMatch(f.Overloads, args)
		}
	}
	if r.fid == POW {
		if LegacyPowerForTableDump(ctx) {
			check = fixedTypeMatch(f.Overloads[:1], args)
		} else if legacyPersistedPowerBinding(ctx) && (check.status == succeedMatched || check.status == succeedWithCast) {
			check.idx = 0
		}
	}
	if legacy, ok := legacyIncompleteTemporalCheck(ctx, r.fid, f.Overloads, args); ok {
		check = legacy
	}
	if r.fid == INTEGER_DIV && LegacyDecimalIntegerDiv(ctx) {
		check = legacyIntegerDivCheck(args)
	}
	if (r.fid == FORMAT || r.fid == MAKEDATE || r.fid == MAKETIME) && LegacySpecialConsumers(ctx) {
		if legacy, ok := legacySpecialConsumerCheck(r.fid, f.Overloads, args); ok {
			check = legacy
		}
	}
	if (r.fid == UNARY_MINUS || r.fid == UNARY_PLUS) && len(args) == 1 && storedUnaryOperandBinding(ctx) &&
		(args[0].Oid == types.T_enum || args[0].Oid.IsMySQLString()) {
		check = fixedTypeMatch(f.Overloads, args)
	}
	if r.fid == TRIM && (check.status == succeedMatched || check.status == succeedWithCast) {
		check.idx = trimBindingOverload(ctx)
	}
	if r.fid == MINUS && signedUnsignedSubtraction(ctx, args) {
		check = newCheckResultWithCast(3, integerDomainOperands(args))
	}
	if (r.fid == IFF || r.fid == CASE) && !MySQLConditionalBooleanContracts(ctx) {
		// D11 gate: a native-mode statement keeps the pre-contract IF/CASE
		// condition admission - JSON conditions reject, and ENUM/SET display
		// operands keep their ordinary string-typed handling without the
		// storage-truth admission.
		if legacy, ok := legacyConditionalBooleanCheck(r.fid, f.Overloads, checkInputs); ok {
			check = legacy
		}
	}
	if !MySQLConditionalBooleanContracts(ctx) && len(args) == 2 &&
		args[0].Oid == types.T_enum && args[1].Oid == types.T_bool &&
		isEnumToBoolCastFunctionId(r.fid) {
		// D11 gate for the shared cast boundary: the ENUM -> BOOL cast pair
		// exists only for the conditional storage-truth contracts (CASE
		// conditions, explicit BOOL targets), and the cast resolution table is
		// context-free, so the compatibility decision is enforced here where
		// the statement scalar is in scope. A native-mode statement keeps the
		// pre-contract bind result byte-identically: base had no such cast
		// pair, and the failure below produces the same bind error base gave.
		check = newCheckResultWithFailure(failedFunctionParametersWrong)
	}
	// Historical dump replay must reproduce both the stored identity
	// and the nullability of the pre-compact TIME binding.
	if r.fid == CAST && check.idx == int(TextTimeCastOverload) && LegacyTimeDuration(ctx) {
		check.idx = 0
	}
	if r.fid == TIME && check.idx >= 11 && check.idx <= 14 && (LegacyTimeDuration(ctx) || LegacyTemporalNullability(ctx) || LegacyTimeNullability(ctx)) {
		check.idx -= 6
	}
	check = legacyFloatStringCheck(ctx, check, args)
	switch check.status {
	case succeedMatched:
		r.overloadId = int32(check.idx)
		r.retType = f.Overloads[r.overloadId].retType(args)
		r.cannotRunInParallel = f.Overloads[r.overloadId].cannotParallel

	case succeedWithCast:
		r.overloadId = int32(check.idx)
		r.needCast = true
		r.targetTypes = check.finalType
		r.retType = f.Overloads[r.overloadId].retType(r.targetTypes)
		r.cannotRunInParallel = f.Overloads[r.overloadId].cannotParallel

	case failedFunctionParametersWrong:
		if check.characterSetMismatch[0] != "" {
			err = moerr.NewCharacterSetMismatch(
				ctx, check.characterSetMismatch[0], check.characterSetMismatch[1], name)
		} else if r.fid == JSON_DEPTH && check.invalidJSONArgumentIndex != 0 {
			err = moerr.NewInvalidTypeForJSONParam(ctx, check.invalidJSONArgumentIndex, name)
		} else if check.invalidJSONArgumentIndex != 0 {
			err = moerr.NewInvalidTypeForJSON(ctx, check.invalidJSONArgumentIndex, name)
		} else if f.isFunction() {
			err = moerr.NewInvalidArg(ctx, fmt.Sprintf("function %s", name), args)
		} else {
			err = moerr.NewInvalidArg(ctx, fmt.Sprintf("operator %s", name), args)
		}

	case failedAggParametersWrong:
		err = moerr.NewInvalidArg(ctx, fmt.Sprintf("aggregate function %s", name), args)

	case failedBitwiseAggregateOperandsSize:
		err = moerr.NewInvalidBitwiseAggregateOperandsSize(ctx)

	case failedTooManyFunctionMatched:
		err = moerr.NewInvalidArg(ctx, fmt.Sprintf("too many overloads matched %s", name), args)
	}
	if err == nil {
		if r.fid == BINARY && LegacyBinaryForTableDump(ctx) && V42TableDumpBinding(ctx) {
			// v4.2 persisted BINARY before binary results carried an explicit
			// charset. Pre-PR main overload 0 retains the modern metadata.
			r.retType.Charset = types.CharsetLegacy
		}
		if releasedRandomBytes {
			r.retType.Charset = types.CharsetLegacy
		}
		// v4.2 returned whole seconds even for TIMESTAMP(6). A later
		// registry reused overload 1 with a scale-dependent result.
		if unixBinding == UnixTimestampV42 && r.overloadId == 1 {
			r.retType = types.T_int64.ToType()
		}
		if LegacyDecimalIntermediatePrecision(ctx) {
			r.applyLegacyDecimalArithmeticReturnType(args)
		}
		r.applyDivPrecisionIncrement(ctx, args)
		r.applyDecimalModMetadata(args)
		if !LegacyDecimalIntegerDiv(ctx) {
			r.applyDecimalIntegerDivMetadata(args)
		}
	}

	return r, err
}

// GetFunctionByNameWithoutError tries to resolve a function overload without
// constructing an error for an expected mismatch. It is intended for
// speculative planner checks where unsupported candidate types are normal and
// the caller only needs the successful resolution metadata.
func GetFunctionByNameWithoutError(name string, args []types.Type) (r FuncGetResult, ok bool) {
	r.fid, ok = getFunctionIdByNameWithoutErr(name)
	if !ok || r.fid < 0 || int(r.fid) >= len(allSupportedFunctions) {
		return FuncGetResult{}, false
	}

	f := allSupportedFunctions[r.fid]
	if len(f.Overloads) == 0 || f.checkFn == nil {
		return FuncGetResult{}, false
	}

	check := f.checkArgumentTypesWidening(mixedBitIntegerOperands(context.Background(), r.fid, args), nil)
	switch check.status {
	case succeedMatched:
		r.overloadId = int32(check.idx)
		r.retType = f.Overloads[r.overloadId].retType(args)
		r.cannotRunInParallel = f.Overloads[r.overloadId].cannotParallel
		r.applyDivPrecisionIncrement(context.Background(), args)
		r.applyDecimalModMetadata(args)
		r.applyDecimalIntegerDivMetadata(args)
		return r, true

	case succeedWithCast:
		r.overloadId = int32(check.idx)
		r.needCast = true
		r.targetTypes = check.finalType
		r.retType = f.Overloads[r.overloadId].retType(r.targetTypes)
		r.cannotRunInParallel = f.Overloads[r.overloadId].cannotParallel
		r.applyDivPrecisionIncrement(context.Background(), args)
		r.applyDecimalModMetadata(args)
		r.applyDecimalIntegerDivMetadata(args)
		return r, true

	default:
		return FuncGetResult{}, false
	}
}

// GetFunctionByNameWithOverload validates the arguments using the function's
// normal type checker, then selects a specific overload. It is intended for
// planner-only variants that must keep the same SQL function name and layout.
func GetFunctionByNameWithOverload(
	ctx context.Context, name string, args []types.Type, overloadID int32,
) (r FuncGetResult, err error) {
	originalArgs := args
	if name == "cast" && IsIntegerArgumentCastOverload(overloadID) {
		if !integerArgumentCastSignature(overloadID, args) {
			return FuncGetResult{}, moerr.NewInvalidInputf(ctx, "invalid integer argument cast signature %v", args)
		}
		return FuncGetResult{fid: CAST, overloadId: overloadID, retType: args[1]}, nil
	}
	r, err = GetFunctionByName(ctx, name, args)
	if err != nil {
		return r, err
	}
	// The binder requests zero for ordinary implicit casts. Keep the
	// type-selected text-to-TIME ID even on this explicit dispatch path.
	if r.fid == CAST && overloadID == 0 && r.overloadId == TextTimeCastOverload {
		return r, nil
	}
	f := allSupportedFunctions[r.fid]
	if overloadID < 0 || int(overloadID) >= len(f.Overloads) {
		return FuncGetResult{}, moerr.NewInvalidInputf(ctx, "function overload %s.%d not found", name, overloadID)
	}
	if !f.bindsOverload(int(overloadID)) {
		return FuncGetResult{}, moerr.NewInvalidInputf(ctx, "function overload %s.%d is legacy execution only", name, overloadID)
	}
	if r.fid == INTEGER_DIV && overloadID == DecimalIntegerDivUnsignedOverload {
		if _, scoped := DecimalIntegerDivReturnType(originalArgs); !scoped {
			return FuncGetResult{}, moerr.NewInvalidInputf(ctx, "invalid decimal integer division signature %v", originalArgs)
		}
		r.targetTypes = decimalIntegerDivOperandTypes(originalArgs)
		r.needCast = !originalArgs[0].Eq(r.targetTypes[0]) || !originalArgs[1].Eq(r.targetTypes[1])
	}
	r.overloadId = overloadID
	if r.needCast {
		args = r.targetTypes
	}
	r.retType = f.Overloads[overloadID].retType(args)
	r.cannotRunInParallel = f.Overloads[overloadID].cannotParallel
	r.applyDivPrecisionIncrement(ctx, originalArgs)
	r.applyDecimalModMetadata(originalArgs)
	r.applyDecimalIntegerDivMetadata(originalArgs)
	return r, nil
}

// RunFunctionDirectly runs a function directly without any protections.
// It is dangerous and should be used only when you are sure that the overloadID is correct and the inputs are valid.
func RunFunctionDirectly(proc *process.Process, overloadID int64, inputs []*vector.Vector, length int) (*vector.Vector, error) {
	f, err := GetFunctionById(proc.Ctx, overloadID)
	if err != nil {
		return nil, err
	}

	mp := proc.Mp()
	inputTypes := make([]types.Type, len(inputs))
	for i := range inputTypes {
		inputTypes[i] = *inputs[i].GetType()
	}

	result := vector.NewFunctionResultWrapper(f.retType(inputTypes), mp)

	fold := !f.IsVolatile() && !f.IsRealTimeRelated() && (!f.HasRowScopedDiagnostics() || length > 0)
	evaluateLength := length
	if fold {
		for _, param := range inputs {
			if !param.IsConst() {
				fold = false
			}
		}
		if fold {
			evaluateLength = 1
		}
	}
	// Value constancy survives diagnostics; only effect-free folding may reduce
	// the evaluation length. Keep this proof if the probe rejects folding.
	scalarValue := fold

	if err = result.PreExtendAndReset(evaluateLength); err != nil {
		result.Free()
		return nil, err
	}
	exec, _, execFree, _ := f.GetExecuteMethod()
	if execFree != nil {
		defer func() { _ = execFree() }()
	}
	evalProc := proc
	var probe *process.WarningProbe
	if fold && f.HasRowScopedDiagnostics() {
		probe = &process.WarningProbe{}
		evalProc = proc.NewNoContextChildProc(0)
		evalProc.Ctx = proc.Ctx
		evalProc.WarningSink = probe
	}
	err = exec(inputs, result, evalProc, evaluateLength)
	if probe != nil && (err != nil || probe.Warned()) {
		// The probe has no statement-visible effects. Re-evaluate at the
		// requested cardinality so the caller owns diagnostics and errors.
		if err = result.PreExtendAndReset(length); err == nil {
			err = exec(inputs, result, proc, length)
		}
	}
	if err != nil {
		result.Free()
		return nil, err
	}

	vec := result.GetResultVector()
	if scalarValue {
		vec.ToConst()
		vec.SetLength(length)
	}
	return vec, nil
}

func GetAggFunctionNameByID(overloadID int64) string {
	f, exist := GetFunctionByIdWithoutError(overloadID)
	if !exist {
		return "unknown function"
	}
	return f.aggName
}

// DeduceNotNullable reports whether a function result is guaranteed to be
// non-NULL. STRICT functions normally preserve an all-non-NULL argument
// guarantee, except for functions that can synthesize NULL from valid values.
func DeduceNotNullable(overloadID int64, args []*plan.Expr) bool {
	return deduceNotNullable(context.Background(), overloadID, args)
}

// DeduceNotNullableForBinding shares the current inference owner while allowing
// complete historical catalog origins to reproduce their published metadata.
func DeduceNotNullableForBinding(ctx context.Context, overloadID int64, args []*plan.Expr) bool {
	return deduceNotNullable(ctx, overloadID, args)
}

func deduceNotNullable(ctx context.Context, overloadID int64, args []*plan.Expr) bool {
	fid, oid := DecodeOverloadID(overloadID)
	switch fid {
	case DATABASE:
		// DATABASE and its SCHEMA alias can observe an unset default database.
		return false
	case SMA, WMA, TRIMA, EMA, WILDER, KAMA, DEMA, TEMA, T3, MMAXDRAWDOWN:
		// Indicator kernels emit leading warmup NULLs (issue #29949,
		// design section 4); never proven not-nullable regardless of
		// argument nullability.
		return false
	case CUMPOSITIVESTREAK:
		// Dense output: NULL observations emit 0, never NULL.
		return true
	case EXTRACT:
		// Numeric EXTRACT synthesizes NULL for invalid text/fields and zero
		// calendar weeks. Released overloads 0..4 retain their physical ABI.
		if oid >= 5 && oid <= 9 {
			return false
		}
	case YEAR, MONTH, QUARTER, DAY, DAYOFMONTH, HOUR, MINUTE, SECOND, MICROSECOND:
		// Tolerant string extractors may reject a non-NULL value. Typed field
		// extraction remains non-NULL, including its zero-calendar fields.
		if len(args) == 1 && types.T(args[0].Typ.Id).IsMySQLString() {
			return false
		}
	case PERIOD_ADD, PERIOD_DIFF:
		// Only historical DUMP witnesses used the generic STRICT inference.
		// Both kernels can reject a period even with non-NULL arguments.
		if binding := PeriodBindingFromContext(ctx); binding != PeriodBindingV42 && binding != PeriodBindingPreMain {
			return false
		}
	case LAST_DAY, WEEK, WEEKOFYEAR, WEEKDAY, YEARWEEK, DAYOFWEEK, DAYOFYEAR, DAYNAME, MONTHNAME, FROM_DAYS:
		// Calendar calculations reject zero dates; FROM_DAYS rejects values
		// above the representable calendar even when the input is NOT NULL.
		return false
	case TO_DAYS, TO_SECONDS:
		// String calendar totals reject incomplete dates even when the input
		// column is NOT NULL. Preserve the legacy typed overload's contract.
		if oid == 1 {
			return false
		}
	case ST_INTERSECTS, ST_DISJOINT:
		// Either operand being a valid empty geometry yields SQL NULL even
		// when both arguments are NOT NULL (issue #33196), so the result is
		// never proven non-nullable (the NULL group must survive GROUP BY).
		return false
	case DATEDIFF:
		// Either string operand can be rejected and synthesize NULL.
		if oid >= 1 && oid <= 3 {
			return false
		}
	case DATE:
		// Typed zero dates can become NULL under NO_ZERO_DATE, and string
		// conversions synthesize NULL for malformed input.
		if oid == 0 || oid == 2 || ((oid == 3 || oid == 4) && !LegacyTemporalNullability(ctx)) {
			return false
		}
	case TIME:
		// String conversions synthesize NULL with a truncation warning for
		// invalid input even when the argument is NOT NULL. The typed and
		// numeric overloads fail the statement instead of producing NULL
		// and keep their NOT NULL inference. Historical dump bindings keep
		// their pre-8dd published NOT NULL metadata, and the intermediate
		// post-8dd era that predates the NULL synthesis change kept TIME
		// NOT NULL while DATE conversions were already nullable.
		if oid >= 11 && oid <= 14 || (oid >= 5 && oid <= 8 && !LegacyTemporalNullability(ctx) && !LegacyTimeNullability(ctx)) {
			return false
		}
	case CAST:
		// JSON null becomes SQL NULL in every temporal cast mode, even
		// for a NOT NULL JSON column. GROUP BY must retain that NULL key.
		if len(args) == 2 && types.T(args[0].Typ.Id) == types.T_json && isTemporalContextSource(types.T(args[1].Typ.Id)) {
			return false
		}
		if (oid == 0 || oid == 1) && len(args) == 2 &&
			types.T(args[0].Typ.Id).IsMySQLString() && types.T(args[1].Typ.Id) == types.T_datetime && !LegacyTemporalNullability(ctx) {
			return false
		}
		// Explicit typed DATE casts share the DATE conversion policy. Legacy
		// implicit and assignment casts keep their existing nullability.
		if oid == 1 && len(args) == 2 &&
			types.T(args[1].Typ.Id) == types.T_date &&
			(types.T(args[0].Typ.Id) == types.T_date || types.T(args[0].Typ.Id) == types.T_datetime) {
			return false
		}
		// Explicit binary->text casts (overload 1, castModeExplicit) synthesize
		// NULL with Warning 1300 when the source bytes are not valid UTF-8
		// (func_cast.go binarySourceToText guard). A NOT NULL binary-domain
		// source can therefore still produce NULL. Implicit, assignment,
		// comparison and set-operation casts, binary-charset text targets and
		// non-text targets keep their existing inference.
		if oid == 1 && len(args) == 2 && !LegacyExplicitCastNullability(ctx) && explicitBinaryToTextCastMaySynthesizeNull(args) {
			return false
		}
	case OCT:
		// New string executors produce NULL for empty non-NULL input.
		// Preserve the persisted legacy and numeric overload contracts.
		if oid >= OctStringOverloadStart && len(args) == 1 {
			switch types.T(args[0].Typ.Id) {
			case types.T_char, types.T_varchar, types.T_text,
				types.T_binary, types.T_varbinary, types.T_blob:
				return false
			}
		}
	case JSON_SEARCH:
		// A valid non-NULL call can return SQL NULL for no match or a NULL path.
		return false
	case CASE:
		if caseHasTemporalPromotion(args) {
			return false
		}
		for _, arg := range args {
			if !arg.Typ.NotNullable {
				return false
			}
		}
		return true
	case TIMESTAMP:
		// Calendar parsing and zero-date handling can produce NULL even for
		// non-NULL operands, in both unary and pair forms.
		return false
	case ADDTIME:
		// These overloads can return NULL for an out-of-range TIME result
		// even when every operand is NOT NULL. The intervening legacy
		// DATETIME overloads retain their released contract.
		if oid <= 5 || (oid >= 9 && oid <= 11) {
			return false
		}
	case SUBTIME:
		if oid <= 5 || (oid >= 11 && oid <= 15) {
			return false
		}
	case TIMEDIFF:
		if oid <= 8 {
			return false
		}
	case DATE_ADD, DATE_SUB:
		if oid <= 15 {
			return false
		}
	case MAKETIME:
		if oid <= 38 {
			return false
		}
	case TIMESTAMPADD:
		if oid <= 7 {
			return false
		}
	case COALESCE:
		for _, arg := range args {
			if arg.Typ.NotNullable {
				return true
			}
		}
		return false
	case GREATEST, LEAST:
		return false
	case GREAT_THAN, GREAT_EQUAL, LESS_THAN, LESS_EQUAL:
		if len(args) == 2 && IsJSONNumericComparison(types.T(args[0].Typ.Id), types.T(args[1].Typ.Id)) {
			return false
		}
	case EQUAL, NOT_EQUAL:
		if len(args) == 2 && IsJSONNumericComparison(types.T(args[0].Typ.Id), types.T(args[1].Typ.Id)) {
			return false
		}
		// Direct JSON/BOOL equality preserves the JSON scalar category. A
		// physically non-NULL JSON value can still contain JSON null, which the
		// comparison maps to SQL UNKNOWN. Do not infer a non-NULL result merely
		// from the two vector-level argument declarations.
		if len(args) == 2 && isJSONBooleanComparison(
			types.T(args[0].Typ.Id).ToType(), types.T(args[1].Typ.Id).ToType()) {
			return false
		}
	// Value window functions can synthesize NULLs even when every input is
	// NOT NULL. LAG/LEAD do so outside the partition unless an explicit,
	// non-NULL default is present. FIRST_VALUE/LAST_VALUE can observe an empty
	// frame, and NTH_VALUE can also miss the requested row. The frame is not
	// available here, so keep those contracts conservative.
	case FIRST_VALUE, LAST_VALUE, NTH_VALUE:
		return false
	case LAG, LEAD:
		if len(args) != 3 {
			return false
		}
		for _, arg := range args {
			if !arg.Typ.NotNullable {
				return false
			}
		}
		return true
	// The exponentially weighted statistics synthesize NULL from non-NULL
	// arguments: the §5 C-gate (minPeriods publication gate), the
	// zero-variance correlation rule and the unseen-account rule publish
	// NULL regardless of the argument nullabilities, so their window
	// outputs declare nullability independently of their inputs.
	case EWM_MEAN, EWM_VAR, EWM_STD, EWM_COV, EWM_CORR:
		return false
	// These STRICT functions can synthesize NULL from non-NULL arguments.
	// The UUID extractors do so for non-RFC-4122 variants, and
	// uuid_extract_timestamp also for versions without a time source (e.g. v4).
	case POW:
		if oid == powerNullOnNonFiniteOverload {
			return false
		}
	case DIV, INTEGER_DIV, MOD,
		EXP, COT, DEGREES, ACOSH, ATANH,
		JSON_EXTRACT, JSON_EXTRACT_STRING, JSON_EXTRACT_FLOAT64,
		REGEXP_SUBSTR,
		INET6_ATON, INET_ATON, INET6_NTOA, ELT, UNHEX, CONV, MAKEDATE,
		SHA2, AES_ENCRYPT, AES_DECRYPT, COMPRESS, UNCOMPRESS, EXTRACTVALUE, UPDATEXML,
		DATE_FORMAT, TIME_FORMAT,
		UUID_EXTRACT_VERSION, UUID_EXTRACT_TIMESTAMP,
		TO_INTERVAL, TO_INTERVAL_MICROSECOND, TO_CALENDAR_INTERVAL, TIMESTAMPADD_SECOND_INTERVAL:
		return false
	}
	if ProducesNoNull(overloadID) {
		return true
	}
	for _, arg := range args {
		if !arg.Typ.NotNullable {
			return false
		}
	}
	return true
}

func caseHasTemporalPromotion(args []*plan.Expr) bool {
	for i := 1; i < len(args); i += 2 {
		if isTemporalPromotion(args[i]) {
			return true
		}
	}
	// CASE arguments are condition/value pairs followed by ELSE. The ELSE
	// expression is at the final even index and needs the same check.
	if len(args)%2 == 1 && isTemporalPromotion(args[len(args)-1]) {
		return true
	}
	return false
}

func isTemporalPromotion(arg *plan.Expr) bool {
	fn := arg.GetF()
	if fn == nil || fn.Func == nil || fn.Func.GetObjName() != "cast" || len(fn.Args) == 0 {
		return false
	}
	source := types.T(fn.Args[0].Typ.Id)
	target := types.T(arg.Typ.Id)
	return source.IsDateRelate() && target.IsDateRelate() && source != target
}

// explicitBinaryToTextCastMaySynthesizeNull mirrors the executor's
// binarySourceToText guard (func_cast.go, castModeExplicit) at the inference
// level: an explicit CAST into a non-binary-charset char/varchar/text target
// synthesizes NULL with Warning 1300 on invalid UTF-8 whenever the source
// carries binary domain evidence. That evidence is NOT only static:
// stringDomainMode/binaryStringAt read legitimate runtime binary state
// (types.StringSemanticState) that producers can set on text-shaped results
// (binary_string_semantics.go setContributingStringResultDomain), and the
// planner has no authoritative provenance to exclude it. Any MySQL string
// source is therefore treated conservatively; non-string sources cannot
// carry string domain state and keep their existing inference.
func explicitBinaryToTextCastMaySynthesizeNull(args []*plan.Expr) bool {
	dst := types.T(args[1].Typ.Id)
	if dst != types.T_char && dst != types.T_varchar && dst != types.T_text {
		return false
	}
	if args[1].Typ.Charset == uint32(types.CharsetBinary) {
		return false
	}
	if !types.T(args[0].Typ.Id).IsMySQLString() {
		return false
	}
	// A non-NULL literal with exactly known, valid UTF-8 bytes can never reach
	// the executor's NULL synthesis: the func_cast.go binarySourceToText guard
	// converts a row to NULL only when that row's bytes carry binary-domain
	// evidence AND fail utf8.Valid. Immutable literal bytes are known at plan
	// time, so utf8.Valid decides deterministically; a binary-domain marker on
	// the literal (binary literal, folded hex/bit bytes kept raw under an
	// explicit text cast) does not change that. Bound literals and
	// constant-folded values share the same exact bytes, so both are covered.
	// NULL literals, invalid-UTF8 literals, arbitrary text columns and any
	// runtime string semantic state source remain conservative.
	if lit := args[0].GetLit(); lit != nil && !lit.Isnull {
		if sval, ok := lit.Value.(*plan.Literal_Sval); ok && utf8.ValidString(sval.Sval) {
			return false
		}
	}
	return true
}

// ProducesNoNull reports whether a function's contract guarantees a non-NULL
// result independently of its argument values. This is stronger than
// DeduceNotNullable: STRICT functions such as json_extract can still return
// SQL NULL for non-NULL inputs when a requested value is absent.
func ProducesNoNull(overloadID int64) bool {
	fid, _ := DecodeOverloadID(overloadID)
	return fid >= 0 &&
		int(fid) < len(allSupportedFunctions) &&
		int(fid) == allSupportedFunctions[fid].functionId &&
		allSupportedFunctions[fid].testFlag(plan.Function_PRODUCE_NO_NULL)
}

// HasExecutableCTASTypeDefault reports whether the SQL type default is a valid
// value for a materialized function result when an INSERT omits that column.
// This contract is deliberately independent of ProducesNoNull: domain types
// such as HLL sketches never return NULL, but their zero-value byte string is
// not a valid encoded sketch.
func HasExecutableCTASTypeDefault(overloadID int64) bool {
	fid, _ := DecodeOverloadID(overloadID)
	return fid >= 0 &&
		int(fid) < len(allSupportedFunctions) &&
		int(fid) == allSupportedFunctions[fid].functionId &&
		allSupportedFunctions[fid].hasExecutableCTASTypeDefault
}

type FuncGetResult struct {
	fid        int32
	overloadId int32
	retType    types.Type

	cannotRunInParallel bool

	needCast    bool
	targetTypes []types.Type
}

func (fr *FuncGetResult) GetEncodedOverloadID() (overloadID int64) {
	return encodeOverloadID(fr.fid, fr.overloadId)
}

func (fr *FuncGetResult) ShouldDoImplicitTypeCast() (typs []types.Type, should bool) {
	return fr.targetTypes, fr.needCast
}

func (fr *FuncGetResult) GetReturnType() types.Type {
	return fr.retType
}

func (fr *FuncGetResult) CannotRunInParallel() bool {
	return fr.cannotRunInParallel
}

func encodeOverloadID(fid, overloadId int32) (overloadID int64) {
	overloadID = int64(fid)
	overloadID = overloadID << 32
	overloadID |= int64(overloadId)
	return
}

func DecodeOverloadID(overloadID int64) (fid int32, oIndex int32) {
	base := overloadID
	oIndex = int32(overloadID)
	fid = int32(base >> 32)
	return fid, oIndex
}

func IsUserLevelLockFunctionID(fid int32) bool {
	switch fid {
	case GET_LOCK, RELEASE_LOCK, IS_FREE_LOCK, IS_USED_LOCK, RELEASE_ALL_LOCKS:
		return true
	default:
		return false
	}
}

func getFunctionIdByName(ctx context.Context, name string) (int32, error) {
	if fid, ok := functionIdRegister[name]; ok {
		return fid, nil
	}
	return -1, moerr.NewNotSupportedf(ctx, "function or operator '%s'", name)
}

func getFunctionIdByNameWithoutErr(name string) (int32, bool) {
	fid, exist := functionIdRegister[name]
	return fid, exist
}

// FuncNew stores all information about a function.
// including the unique id that marks the function, the class which the function belongs to,
// and all overloads of the function.
type FuncNew struct {
	// unique id of function.
	functionId int

	// function type.
	class plan.Function_FuncFlag

	// Whether the SQL type default is a valid executable default after CTAS
	// materializes this function's result as a table column.
	hasExecutableCTASTypeDefault bool

	// This family and its arguments must remain executable until the current
	// execution context exists. Stability and prepared-time flags do not grant
	// permission to fold across this boundary.
	runtimeOnly bool

	// All execution overloads, including identities retained for old plans.
	Overloads []overload

	// Integer contexts and canonical binding identities are independent of the
	// source numeric type. An empty bindingOverloads list keeps legacy binding.
	integerParameters []integerParameter
	bindingOverloads  []int

	// checkFn was used to check whether the input type can match the requirement of the function.
	// if matched, return the corresponding id of overload. If type conversion was required,
	// the required type should be returned at the same time.
	checkFn func(overloads []overload, inputs []types.Type) checkResult

	// stringDomainCheckFn is the optional second-stage checker for functions
	// whose string compatibility depends on operand provenance as well as the
	// current text/binary type.
	stringDomainCheckFn func(overloads []overload, inputs []types.Type, modes []StringDomainCheckMode) checkResult

	// layout was used for `explain SQL`.
	layout FuncExplainLayout
}

type executeLogicOfOverload func(parameters []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process, length int) error

// executeMultiLogicOfOverload fills results[i] with value i of each row, for
// a function that returns len(results) values per row.
type executeMultiLogicOfOverload func(parameters []*vector.Vector,
	results []vector.FunctionResultWrapper,
	proc *process.Process, length int) error

// executeFreeOfOverload is used to free the resources allocated by the execution logic.
// It is mainly used in SERIAL and SERIAL_FULL.
// NOTE: right now, we are not throwing an error when the free logic failed. However, it is still included
// in case we need it in the future.
type executeFreeOfOverload func() error

// executeResetOfOverload is used to reset the resources allocated by the execution logic.
// It is mainly used in SERIAL and SERIAL_FULL.
// NOTE: right now, we are not throwing an error when the reset logic failed. However, it is still included
// in case we need it in the future.
type executeResetOfOverload func() error

// executeRetainedBytesOfOverload reports non-vector backing allocations kept
// alive by a stateful function operator. It is optional: ordinary functions
// whose complete retained state is represented by executor vectors omit it.
type executeRetainedBytesOfOverload func() uint64

// CallableOp is the execution of a builtin that calls an xcall.Callable: the
// XCall SDK's kernels (the _xc functions). Eval writes the result into the
// executor's result wrapper, as any builtin's logic does; the executor uses
// it to fold constants and for partial selection. Output evaluates every row
// and returns the vector the callable owns, which the executor returns as its
// result without a copy: it is read-only and valid until the next call,
// Reset or Free.
type CallableOp interface {
	Eval(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error
	Output(parameters []*vector.Vector, proc *process.Process, length int) (*vector.Vector, error)
	Reset() error
	Free() error
	RetainedBytes() uint64
	// Strict reports that a NULL argument makes the row's result NULL, so a
	// batch with a constant NULL argument is NULL without a call.
	Strict() bool
}

// scalarOverload declares a stateless slot. Keep its persisted ordinal and
// argument types explicit, even when adjacent slots share an evaluator.
func scalarOverload(id int, args []types.T, result func([]types.Type) types.Type, eval executeLogicOfOverload) overload {
	return overload{overloadId: id, args: args, retType: result, eval: eval}
}

// These resolvers return the default type without capturing per-slot state.
// Parameter-dependent metadata belongs in a dedicated resolver.
func returnsBlob([]types.Type) types.Type      { return types.T_blob.ToType() }
func returnsBool([]types.Type) types.Type      { return types.T_bool.ToType() }
func returnsDate([]types.Type) types.Type      { return types.T_date.ToType() }
func returnsEnum([]types.Type) types.Type      { return types.T_enum.ToType() }
func returnsFloat32([]types.Type) types.Type   { return types.T_float32.ToType() }
func returnsFloat64([]types.Type) types.Type   { return types.T_float64.ToType() }
func returnsGeometry([]types.Type) types.Type  { return types.T_geometry.ToType() }
func returnsInt32([]types.Type) types.Type     { return types.T_int32.ToType() }
func returnsInt64([]types.Type) types.Type     { return types.T_int64.ToType() }
func returnsJSON([]types.Type) types.Type      { return types.T_json.ToType() }
func returnsText([]types.Type) types.Type      { return types.T_text.ToType() }
func returnsTime([]types.Type) types.Type      { return types.T_time.ToType() }
func returnsTimestamp([]types.Type) types.Type { return types.T_timestamp.ToType() }
func returnsUUID([]types.Type) types.Type      { return types.T_uuid.ToType() }
func returnsUint32([]types.Type) types.Type    { return types.T_uint32.ToType() }
func returnsUint64([]types.Type) types.Type    { return types.T_uint64.ToType() }
func returnsUint8([]types.Type) types.Type     { return types.T_uint8.ToType() }
func returnsVarbinary([]types.Type) types.Type { return types.T_varbinary.ToType() }
func returnsVarchar([]types.Type) types.Type   { return types.T_varchar.ToType() }

// scalarOp binds only the callbacks returned by GetExecuteMethod.
// Output borrowing and row admission belong to the plan-level Execution.
type scalarOp struct {
	Eval     executeLogicOfOverload
	Reset    executeResetOfOverload
	Free     executeFreeOfOverload
	Retained executeRetainedBytesOfOverload
}

// an overload of a function.
// stores all information about execution logic.
type overload struct {
	overloadId int

	// args records some type information about this overload.
	// in most case, it records, in order, which parameter types the overload required.
	// For example,
	//		args can be `{int64, int64}` of one overload for the `pow` function.
	//		this means the overload can accept {int64, int64} as its input.
	// but it was not necessarily the type directly required by the overload.
	// what it is depends on the logic of function's checkFn.
	args []types.T

	// return type of the overload.
	// parameters are the params actually received when the overload is executed.
	retType func(parameters []types.Type) types.Type

	// Use eval for a stateless function or newOp for expression-local state.
	// The factory binds the evaluator and its lifecycle hooks to one instance.
	eval  executeLogicOfOverload
	newOp func() scalarOp

	// A callable also offers borrowed output for whole-batch evaluation.
	newCallableOp func() CallableOp

	// newMultiOp is the execution logic of a function that returns several
	// values per row (RETURNS (t1, ..., tN)): it fills one result per value.
	newMultiOp func() executeMultiLogicOfOverload

	// in fact, the function framework does not directly run aggregate functions and window functions.
	// we use two flags to mark whether function is one of them.
	isAgg bool
	isWin bool

	// aggName is used in aggregate-related error messages.
	aggName string

	// if true, overload was unable to run in parallel.
	// For example,
	//		rand(1) cannot run in parallel because it should use the same rand seed.
	//
	// TODO: there is not a good place to use that in plan now. the attribute is not effective.
	cannotParallel bool

	// Legacy volatile policy also protects execution-time diagnostics and session
	// settings from folding. It need not imply different values on replay.
	volatile bool
	// A positive proof of repeatable values for fixed arguments and execution
	// context. Folding and diagnostic-count restrictions remain in force.
	// Unannotated volatile overloads retain conservative identity requirements.
	executionStable bool
	// Deterministic values may still emit diagnostics once per evaluated row.
	// Folding or changing their evaluation count would lose those effects.
	rowScopedDiagnostics bool
	// if realTimeRelated, overload cannot be folded when `Prepare`.
	realTimeRelated bool
}

// IsVolatile retains the legacy conservative evaluation policy. For value
// repeatability within one execution, use GetFunctionValueUnstableByID.
func (ov *overload) IsVolatile() bool {
	return ov.volatile
}

// CannotFold conservatively protects effects when no warning-free evaluation
// proof is available. Speculative folders use IsFoldCandidate and a warning probe.
func (ov *overload) CannotFold() bool {
	return ov.volatile || ov.rowScopedDiagnostics
}

func (ov *overload) HasRowScopedDiagnostics() bool {
	return ov.rowScopedDiagnostics
}

func (ov *overload) IsRealTimeRelated() bool {
	return ov.realTimeRelated
}

func (ov *overload) IsAgg() bool {
	return ov.isAgg
}

func (ov *overload) CannotExecuteInParallel() bool {
	return ov.cannotParallel
}

func (ov *overload) GetExecuteMethod() (
	executeLogicOfOverload,
	executeResetOfOverload,
	executeFreeOfOverload,
	executeRetainedBytesOfOverload,
) {
	if ov.eval != nil {
		return ov.eval, nil, nil, nil
	}
	if ov.newCallableOp != nil {
		op := ov.newCallableOp()
		return op.Eval, op.Reset, op.Free, op.RetainedBytes
	}
	e := ov.newOp()
	return e.Eval, e.Reset, e.Free, e.Retained
}

// Execution is how an executor runs one bound call. Output is set only for
// a call that runs an xcall.Callable (see CallableOp.Output).
type Execution struct {
	Eval     executeLogicOfOverload
	Reset    executeResetOfOverload
	Free     executeFreeOfOverload
	Retained executeRetainedBytesOfOverload
	Output   func(parameters []*vector.Vector, proc *process.Process, length int) (*vector.Vector, error)
	// Strict: a NULL argument makes the row's result NULL. The executor
	// answers a batch with a constant NULL argument without the call; the
	// call handles the NULL rows of its other arguments, unless SkipNullRows.
	Strict bool
	// SkipNullRows: a row with a NULL argument is not passed to the call and
	// its result is NULL (a STRICT routine whose runtime does not see NULLs).
	// It implies Strict.
	SkipNullRows bool
	// AllocatesResult: Eval sizes its result itself, after any admission
	// it waits for, so a waiting call holds no result memory. The executor
	// does not size the result before the call.
	AllocatesResult bool
	// Detach, when set, hands the vector Output last returned to the caller,
	// which then owns it; the callable makes a new one for its next call. It
	// lets the executor give the output away without a copy.
	Detach func() *vector.Vector
}

// GetPlanExecution is GetPlanExecuteMethod, with the callable output of an
// overload that has one. A script routine call runs on its language's
// runtime.
func (ov *overload) GetPlanExecution(f *plan.Function) (Execution, error) {
	if isScriptRoutineCall(f) {
		return scriptExecution(f)
	}
	if f.GetValueIndex() == 0 && ov.newCallableOp != nil {
		op := ov.newCallableOp()
		return Execution{Eval: op.Eval, Reset: op.Reset, Free: op.Free, Retained: op.RetainedBytes, Output: op.Output, Strict: op.Strict()}, nil
	}
	if labels := newLabelReader(f); labels != nil {
		return Execution{Eval: labels}, nil
	}
	var e Execution
	var err error
	e.Eval, e.Reset, e.Free, e.Retained, err = ov.GetPlanExecuteMethod(f)
	return e, err
}

// GetArgumentType returns one element of the registered signature, whose meaning
// is defined by the function's type checker, without exposing its mutable slice.
func (ov *overload) GetArgumentType(index int) (types.T, bool) {
	if index < 0 || index >= len(ov.args) {
		return types.T_any, false
	}
	return ov.args[index], true
}

func (ov *overload) GetReturnTypeMethod() func(parameters []types.Type) types.Type {
	return ov.retType
}

func (ov *overload) IsWin() bool {
	return ov.isWin
}

func (fn *FuncNew) isFunction() bool {
	return fn.layout == STANDARD_FUNCTION || fn.layout >= NOPARAMETER_FUNCTION
}

func (fn *FuncNew) isAggregate() bool {
	return fn.testFlag(plan.Function_AGG)
}

func (fn *FuncNew) isWindow() bool {
	return fn.testFlag(plan.Function_WIN_ORDER) || fn.testFlag(plan.Function_WIN_VALUE) || fn.testFlag(plan.Function_AGG)
}

func (fn *FuncNew) isWindowOrder() bool {
	return fn.testFlag(plan.Function_WIN_ORDER)
}

func (fn *FuncNew) isWindowValue() bool {
	return fn.testFlag(plan.Function_WIN_VALUE)
}

func (fn *FuncNew) testFlag(funcFlag plan.Function_FuncFlag) bool {
	return fn.class&funcFlag != 0
}

type overloadCheckSituation int

const (
	succeedMatched                     overloadCheckSituation = 0
	succeedWithCast                    overloadCheckSituation = -1
	failedFunctionParametersWrong      overloadCheckSituation = -2
	failedAggParametersWrong           overloadCheckSituation = -3
	failedTooManyFunctionMatched       overloadCheckSituation = -4
	failedBitwiseAggregateOperandsSize overloadCheckSituation = -5
)

// blockScaledWideningFunctions are the functions that take vecf8/vecf4 arguments
// dequantized to vecf32: NULL handling and conditionals, element-wise math, subvector and
// JSON. subvector returns vecf32, as a slice of a block-scaled cell has no scales of its
// own. Comparisons have kernels of their own; hex and to_base64 are vecf32-only, as for
// the other narrow vector types.
var blockScaledWideningFunctions = map[int]bool{
	COALESCE: true, CASE: true, GREATEST: true, LEAST: true,
	ABS: true, SQRT: true, SUMMATION: true, L1_NORM: true, L2_NORM: true, SUB_VECTOR: true,
	JSON_ARRAY: true, JSON_OBJECT: true,
}

// runeNativeFunctions are the functions that take a RuneX argument as
// itself: the comparisons, IN, BETWEEN, MIN / MAX / ANY_VALUE, COUNT, the
// NULL tests, the serial key builders and GROUPING (whose arguments must stay
// the group key columns). Every other function takes it as
// the CHAR / VARCHAR it stands for (see TakesRuneAs).
var runeNativeFunctions = map[int32]RuneUse{
	EQUAL: RuneCompared, NOT_EQUAL: RuneCompared, GREAT_THAN: RuneCompared, GREAT_EQUAL: RuneCompared,
	LESS_THAN: RuneCompared, LESS_EQUAL: RuneCompared, NULL_SAFE_EQUAL: RuneCompared,
	IN: RuneCompared, NOT_IN: RuneCompared, BETWEEN: RuneCompared, IN_RANGE: RuneCompared,
	MIN: RuneNative, MAX: RuneNative, ANY_VALUE: RuneNative, COUNT: RuneNative, STARCOUNT: RuneNative,
	ISNULL: RuneNative, ISNOTNULL: RuneNative, GROUPING: RuneNative,
	SERIAL: RuneNative, SERIAL_FULL: RuneNative, SERIAL_EXTRACT: RuneNative,
}

// RuneUse says how a function takes a RuneX argument.
type RuneUse uint8

const (
	// RuneAsString: as the CHAR / VARCHAR it stands for.
	RuneAsString RuneUse = iota
	// RuneNative: as itself.
	RuneNative
	// RuneCompared: as itself when compared with RuneX or string operands
	// only, else as its string (a number, temporal or JSON operand compares
	// with a CHAR as with a string).
	RuneCompared
)

// TakesRuneAs returns how the function name takes a RuneX argument. The
// binder casts a RuneX argument to its RuneStringType unless the function
// takes it natively, before it looks at the argument types, so no special
// case of a function's binding has to know about RuneX.
func TakesRuneAs(name string) RuneUse {
	if fid, ok := functionIdRegister[name]; ok {
		return runeNativeFunctions[fid]
	}
	return RuneAsString
}

// checkRuneArgumentsAsStrings retries a resolution with every RuneX argument
// retyped as the CHAR(N) / VARCHAR(N) it stands for.
func (fn FuncNew) checkRuneArgumentsAsStrings(inputs []types.Type, modes []StringDomainCheckMode) (checkResult, bool) {
	var asStrings []types.Type
	for i, t := range inputs {
		if t.Oid.IsRune() {
			if asStrings == nil {
				asStrings = slices.Clone(inputs)
			}
			asStrings[i] = t.RuneStringType()
		}
	}
	if asStrings == nil {
		return checkResult{}, false
	}
	switch retry := fn.checkArgumentTypes(asStrings, modes); retry.status {
	case succeedMatched:
		return newCheckResultWithCast(retry.idx, asStrings), true
	case succeedWithCast:
		return retry, true
	}
	return checkResult{}, false
}

// checkArgumentTypesWidening retries a failed resolution with bf16, float16, float8 and
// float4 arguments widened to float32, which holds them exactly, so a function without
// an overload for them runs on float32 as their arithmetic does; for the functions in
// blockScaledWideningFunctions, vecf8/vecf4 arguments are dequantized to vecf32.
func (fn FuncNew) checkArgumentTypesWidening(inputs []types.Type, modes []StringDomainCheckMode) checkResult {
	check := fn.checkArgumentTypes(inputs, modes)
	if check.status == succeedMatched ||
		(check.status == succeedWithCast && slices.ContainsFunc(check.finalType, func(t types.Type) bool { return t.Oid.IsRune() })) {
		// matched, or a RuneX operand widened to another RuneX
		return check
	}
	// A RuneX argument without an overload of its own binds as the CHAR(N) /
	// VARCHAR(N) it stands for, so it picks the overload, casts and result
	// width that string would.
	if retry, ok := fn.checkRuneArgumentsAsStrings(inputs, modes); ok {
		return retry
	}
	if check.status == succeedWithCast {
		return check
	}
	var widened []types.Type
	for i, t := range inputs {
		var to types.Type
		switch {
		case t.Oid.IsLowPrecisionFloat():
			to = types.T_float32.ToType()
		case t.Oid.IsBlockScaledArray() && blockScaledWideningFunctions[fn.functionId]:
			to = types.New(types.T_array_float32, t.Width, 0)
		default:
			continue
		}
		if widened == nil {
			widened = append([]types.Type(nil), inputs...)
		}
		widened[i] = to
	}
	if widened == nil {
		return check
	}
	switch retry := fn.checkArgumentTypes(widened, modes); retry.status {
	case succeedMatched:
		return newCheckResultWithCast(retry.idx, widened)
	case succeedWithCast:
		return retry
	}
	return check
}

type checkResult struct {
	status overloadCheckSituation

	// if matched
	idx                      int
	finalType                []types.Type
	invalidJSONArgumentIndex int
	characterSetMismatch     [2]string
}

func newCheckResultWithSuccess(overloadId int) checkResult {
	return checkResult{status: succeedMatched, idx: overloadId}
}

func newCheckResultWithFailure(status overloadCheckSituation) checkResult {
	return checkResult{status: status}
}

func newCheckResultWithInvalidJSONArgument(argumentIndex int) checkResult {
	return checkResult{
		status:                   failedFunctionParametersWrong,
		invalidJSONArgumentIndex: argumentIndex,
	}
}

func newCheckResultWithCharacterSetMismatch(left, right string) checkResult {
	return checkResult{
		status:               failedFunctionParametersWrong,
		characterSetMismatch: [2]string{left, right},
	}
}

func newCheckResultWithCast(overloadId int, castType []types.Type) checkResult {
	return checkResult{
		status:    succeedWithCast,
		idx:       overloadId,
		finalType: castType,
	}
}

var EncodeOverloadID = encodeOverloadID
var GetFunctionIdByName = getFunctionIdByName
