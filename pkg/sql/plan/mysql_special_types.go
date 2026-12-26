// Copyright 2021 Matrix Origin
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

package plan

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/geo"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// validateGeometrySRID rejects SRIDs that cannot be stored in the type Width
// (see geo.MaxSRID).
func validateGeometrySRID(srid int64) error {
	if srid < 0 || srid > int64(geo.MaxSRID) {
		return moerr.NewInvalidInputNoCtxf("SRID should be between 0 and %d", geo.MaxSRID)
	}
	return nil
}

// geometrySRIDLiteralValue extracts the integer literal forms emitted by the
// parser and constant folder. Keep the conversion signed until validation so
// an oversized uint64 cannot wrap into an apparently valid SRID.
func geometrySRIDLiteralValue(lit *plan.Literal) (int64, bool, bool) {
	if lit == nil {
		return 0, false, false
	}
	if lit.Isnull {
		return 0, true, true
	}
	switch value := lit.Value.(type) {
	case *plan.Literal_I8Val:
		return int64(value.I8Val), false, true
	case *plan.Literal_I16Val:
		return int64(value.I16Val), false, true
	case *plan.Literal_I32Val:
		return int64(value.I32Val), false, true
	case *plan.Literal_I64Val:
		return value.I64Val, false, true
	case *plan.Literal_U8Val:
		return int64(value.U8Val), false, true
	case *plan.Literal_U16Val:
		return int64(value.U16Val), false, true
	case *plan.Literal_U32Val:
		return int64(value.U32Val), false, true
	case *plan.Literal_U64Val:
		return int64(value.U64Val), false, true
	default:
		return 0, false, false
	}
}

// geometrySRIDRuntimeValue validates a prepared SRID before it is narrowed to
// the type Width. Runtime protocol values are commonly represented by native
// integers, while SQL EXECUTE values may arrive as strings or byte slices.
// Fractional, boolean, and arbitrary textual values are rejected rather than
// silently accepting a lossy cast.
func geometrySRIDRuntimeValue(value any) (uint32, bool, error) {
	if value == nil {
		return 0, true, nil
	}
	var srid uint64
	switch value := value.(type) {
	case int8:
		if value < 0 {
			return 0, false, validateGeometrySRID(-1)
		}
		srid = uint64(value)
	case int16:
		if value < 0 {
			return 0, false, validateGeometrySRID(-1)
		}
		srid = uint64(value)
	case int32:
		if value < 0 {
			return 0, false, validateGeometrySRID(-1)
		}
		srid = uint64(value)
	case int64:
		if value < 0 {
			return 0, false, validateGeometrySRID(value)
		}
		srid = uint64(value)
	case uint8:
		srid = uint64(value)
	case uint16:
		srid = uint64(value)
	case uint32:
		srid = uint64(value)
	case uint64:
		srid = value
	case string:
		return parseGeometrySRIDText(value)
	case []byte:
		return parseGeometrySRIDText(string(value))
	default:
		return 0, false, moerr.NewInvalidInputNoCtx("SRID should be an integer")
	}
	if srid > uint64(geo.MaxSRID) {
		return 0, false, moerr.NewInvalidInputNoCtxf("SRID should be between 0 and %d", geo.MaxSRID)
	}
	return uint32(srid), false, nil
}

func parseGeometrySRIDText(value string) (uint32, bool, error) {
	text := strings.TrimSpace(value)
	if text == "" {
		return 0, false, moerr.NewInvalidInputNoCtx("SRID should be an integer")
	}
	if strings.HasPrefix(text, "-") {
		srid, err := strconv.ParseInt(text, 10, 64)
		if err == nil && srid < 0 {
			return 0, false, validateGeometrySRID(srid)
		}
		return 0, false, moerr.NewInvalidInputNoCtx("SRID should be an integer")
	}
	srid, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return 0, false, moerr.NewInvalidInputNoCtx("SRID should be an integer")
	}
	if srid > uint64(geo.MaxSRID) {
		return 0, false, moerr.NewInvalidInputNoCtxf("SRID should be between 0 and %d", geo.MaxSRID)
	}
	return uint32(srid), false, nil
}

func isDirectPreparedGeometrySRIDArg(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	if expr.GetP() != nil {
		return true
	}
	return isImplicitPreparedParamCast(expr)
}

// isGeometrySRIDConstFunction reports whether name is one of the geometry
// functions whose trailing argument the binder decodes as a constant
// integer SRID: the constructors that record the SRID in the geometry
// result type, and the ST_SRID setter. The decode treats the last bound
// argument of these calls identically, so the argument-level fold below
// addresses exactly that position.
func isGeometrySRIDConstFunction(name string) bool {
	switch strings.ToLower(name) {
	case "st_geomfromtext", "st_geomfromwkb", "st_geomfrombinary", "st_geometryfromtext",
		"st_geometryfromwkb", "st_pointfromtext", "st_linefromtext", "st_polygonfromtext",
		"st_mpointfromtext", "st_mlinefromtext", "st_mpolyfromtext", "st_geomcollfromtext",
		"st_pointfromgeohash", "st_geomfromgeojson", "st_srid":
		return true
	default:
		return false
	}
}

// isGeometrySRIDConstFoldSafe reports whether the whole SRID argument tree
// is built from literals, the same operator set the binder's own
// constant-fold switch covers (plus the conversion nodes the resolver adds
// inside those operators, down to their target-type metadata), and nested
// functions the function registry positively proves side-effect-free. Only
// such a tree may be folded here: every node is the pure number or typing
// machinery of those operators, or a curated pure-value builtin whose
// evaluation has no effect outside the expression tree, so the fold below
// cannot execute anything else of a stored definition, and the curated
// set's reserved entry conditions - the internal-machinery registration bit
// (plain or combined with other class flags, the python UDF builtin among
// them) and the volatile and real-time-related overload flags - exclude
// exactly the machinery and non-determinism the walk must not run.
// Anything else - a parameter, a column, an unproven builtin (llm_chat is
// registered STRICT without any excluded flag and still performs an HTTP
// request through its executor), a volatile or real-time-related builtin,
// internal machinery, or a function unresolved in the builtin registry (a
// caller-named user-defined function binds through the separate UDF path
// and its own marker veto instead) - keeps the argument untouched and the
// decode reports its own constant-integer error, exactly like an ordinary
// build of a non-constant definition.
func isGeometrySRIDConstFoldSafe(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	switch node := expr.Expr.(type) {
	case *plan.Expr_Lit:
		// Any literal atom is admissible: the fold result still has to
		// decode as a constant integer, so a folded fraction or string meets
		// the decode's own rejection, the same verdict ordinary binding
		// gives it.
		return true
	case *plan.Expr_T:
		// Expr_T is the conversion operators' target-type metadata: the
		// resolver appends it as the trailing argument of every cast node it
		// builds (appendCastBeforeExprWithOverload in base_binder.go), it
		// cannot be written from SQL, and nothing executes it - the fold
		// executor consumes it as a type descriptor. Accepting exactly this
		// structural leaf lets the implicit casts of otherwise safe
		// arithmetic ('4325' + 1) pass the walk, while every executable node
		// keeps requiring the operator whitelist above.
		return true
	case *plan.Expr_F:
		if !isProvenPureScalarFunction(node.F) {
			return false
		}
		for _, arg := range node.F.GetArgs() {
			if !isGeometrySRIDConstFoldSafe(arg) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// isProvenPureScalarFunction admits the binder's native scalar operators and
// the registry's positively verified pure builtins. Absence of a volatility
// flag alone is insufficient: some builtins perform external side effects.
func isProvenPureScalarFunction(fn *plan.Function) bool {
	if fn == nil || fn.Func == nil {
		return false
	}
	switch fn.Func.ObjName {
	case "+", "-", "*", "/", "div", "%", "mod", "unary_minus", "unary_plus",
		"unary_tilde", "cast", "serial", "serial_full":
		return true
	default:
		return function.GetFunctionIsProvenPureFoldableById(fn.Func.Obj)
	}
}

// isGeometrySRIDFoldableRoot reports whether the SRID argument's own root
// can reach the fold the ordinary binder applies. Only the fold-switch
// operator names fold there: an arithmetic root binds as a function
// expression and meets the post-bind fold switch, so an ordinary build
// folds its whole constant subtree - a nested pure function like ABS folds
// through that switch's recursion, never as the root itself. The explicit
// CAST root does not fold either: CAST syntax binds through the dedicated
// CastExpr path, which wraps its operand with the cast node directly and
// never visits the fold switch, so an ordinary build leaves a cast-rooted
// SRID argument unfolded and the decode rejects it with the
// constant-integer verdict. With the walk accepting deterministic builtins
// and the resolver's target-type metadata (Expr_T) as subtrees, this root
// check keeps the probe on the ordinary admission rule's side of both
// boundaries: it must not start folding at a root ordinary binding itself
// never folds.
func isGeometrySRIDFoldableRoot(expr *Expr) bool {
	fn := expr.GetF()
	if fn == nil {
		return true
	}
	switch strings.ToLower(fn.GetFunc().GetObjName()) {
	case "+", "-", "*", "/", "div", "%", "mod", "unary_minus", "unary_plus",
		"unary_tilde", "serial", "serial_full":
		return true
	default:
		return false
	}
}

// foldGeometrySRIDConstArg pre-folds a geometry function's constant
// expression SRID argument before the bind decodes it. An ordinary build
// folds the argument during its own nested binding (the post-bind
// arithmetic constant-fold switch runs for the argument expression), so the
// decode only ever meets a literal there and a definition with a constant
// expression SRID is a valid, creatable view. The publication binding
// marker returns in front of that switch, so the marked probe would meet
// the still un-folded argument and misclassify the same valid stored
// definition as broken. This fold runs the same executor-backed
// ConstantFold over the same already-bound argument, and only after
// isGeometrySRIDConstFoldSafe proved the tree is literals, that switch's
// own operator slice, the conversion metadata the resolver added inside it,
// and nested builtins the registry positively proves side-effect-free (see
// GetFunctionIsProvenPureFoldableById), and only when
// isGeometrySRIDFoldableRoot kept the argument on the
// ordinary admission rule's side of the explicit CAST and non-operator root
// boundaries - so the probe's admission and rejection verdicts keep
// matching the ordinary build for proven pure trees, nothing beyond that
// constant machinery and the curated pure
// set can execute during validation, and prepared SRID markers keep their own
// admission path.
func foldGeometrySRIDConstArg(proc *process.Process, name string, args []*Expr) {
	if proc == nil || len(args) < 2 || !isGeometrySRIDConstFunction(name) {
		return
	}
	sridArg := args[len(args)-1]
	if _, ok := sridArg.Expr.(*plan.Expr_Lit); ok {
		return
	}
	if isDirectPreparedGeometrySRIDArg(sridArg) {
		return
	}
	if !isGeometrySRIDFoldableRoot(sridArg) {
		return
	}
	if !isGeometrySRIDConstFoldSafe(sridArg) {
		return
	}
	folded, err := ConstantFold(batch.EmptyForConstFoldBatch, DeepCopyExpr(sridArg), proc, false, true)
	if err != nil || folded == nil {
		return
	}
	if _, ok := folded.Expr.(*plan.Expr_Lit); !ok {
		return
	}
	args[len(args)-1] = folded
}

// SRID lives in the geometry type, so bind its value before a parent function
// or assignment consumes that type. Only the configuration marker becomes a
// literal; geometry data and unrelated parameters keep their references.
func bindPreparedGeometrySRID(ctx context.Context, name string, args []*Expr) ([]*Expr, error) {
	if !isPreparedGeometrySRIDFunction(name) || len(args) < 2 {
		return args, nil
	}
	last := len(args) - 1
	stored, known := preparedConfigurationStoredValue(ctx, unwrapPreparedImplicitCast(args[last], true))
	if !known {
		return args, nil
	}
	value := preparedProtocolTextValue(stored)
	var srid uint32
	isNull := geometrySRIDSourceIsNull(ctx, args[0])
	if !isNull {
		var err error
		srid, isNull, err = geometrySRIDRuntimeValue(value)
		if err != nil {
			return nil, err
		}
	}
	literal := &plan.Literal{Isnull: isNull}
	if !isNull {
		literal.Value = &plan.Literal_I64Val{I64Val: int64(srid)}
	}
	args = append([]*Expr(nil), args...)
	args[last] = &Expr{Typ: makeSimplePlan2Type(types.T_int64), Expr: &plan.Expr_Lit{Lit: literal}}
	return args, nil
}

func isPreparedGeometrySRIDFunction(name string) bool {
	switch strings.ToLower(name) {
	case "st_srid", "st_geomfromwkb", "st_geomfrombinary", "st_geometryfromwkb":
		return true
	default:
		return false
	}
}

// isGeometrySRIDProducingFunction covers every geometry constructor whose
// explicit SRID is encoded in the result type.  The prepared marker support is
// intentionally narrower (see isPreparedGeometrySRIDFunction), but a static
// SRID constructor still has value-dependent metadata when its geometry source
// is a typed runtime NULL.
func isGeometrySRIDProducingFunction(name string) bool {
	switch strings.ToLower(name) {
	case "st_srid", "st_geomfromtext", "st_geomfromwkb", "st_geomfrombinary",
		"st_geometryfromtext", "st_geometryfromwkb", "st_pointfromtext",
		"st_linefromtext", "st_polygonfromtext", "st_mpointfromtext",
		"st_mlinefromtext", "st_mpolyfromtext", "st_geomcollfromtext",
		"st_pointfromgeohash", "st_geomfromgeojson":
		return true
	default:
		return false
	}
}

// geometryExprHasDeferredSRID reports whether a geometry expression contains
// a direct prepared SRID marker.  A Width of zero is also the representation
// of an ordinary, unconstrained geometry, so Width alone cannot tell the DML
// binder whether a mismatch check must be deferred until EXECUTE.
func geometryExprHasDeferredSRID(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	if fn := expr.GetF(); fn != nil {
		if fn.Func != nil && isPreparedGeometrySRIDFunction(fn.Func.GetObjName()) && len(fn.Args) >= 2 &&
			len(preparedGeometrySRIDParamPositionsInExpr(fn.Args[len(fn.Args)-1])) > 0 {
			return true
		}
		for _, arg := range fn.Args {
			if geometryExprHasDeferredSRID(arg) {
				return true
			}
		}
	}
	if list := expr.GetList(); list != nil {
		for _, item := range list.List {
			if geometryExprHasDeferredSRID(item) {
				return true
			}
		}
	}
	if sub := expr.GetSub(); sub != nil && sub.Child != nil {
		return geometryExprHasDeferredSRID(sub.Child)
	}
	return false
}

// geometrySRIDSourceIsNull is deliberately narrower than a general
// constant-folding predicate. It recognizes NULL at the geometry input of an
// SRID-producing expression, including a cast around NULL, so an invalid SRID
// cannot mask the SQL NULL result. Row-varying NULLs are left to the runtime
// evaluator and do not bypass scalar SRID validation.
func geometrySRIDSourceIsNull(ctx context.Context, expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	if value, known := preparedConfigurationValue(ctx, expr); known {
		return value == nil
	}
	if isNullLiteralExpr(expr) {
		return true
	}
	if fn := expr.GetF(); fn != nil && fn.Func != nil {
		name := strings.ToLower(fn.Func.GetObjName())
		if (name == "cast" || name == "cast_assign" || name == "cast_strict") && len(fn.Args) > 0 {
			// Generic CAST stores the source first and the TargetType second.
			return geometrySRIDSourceIsNull(ctx, fn.Args[0])
		}
		if isGeometrySRIDProducingFunction(name) && len(fn.Args) >= 2 {
			// These functions are strict NULL propagators: a NULL geometry or a
			// NULL SRID produces a NULL geometry result. This matters at a DML
			// assignment boundary, where the result Width is otherwise the same
			// encoding as an unconstrained geometry and could be mistaken for a
			// mismatched SRID.
			return geometrySRIDSourceIsNull(ctx, fn.Args[0]) ||
				geometrySRIDSourceIsNull(ctx, fn.Args[len(fn.Args)-1])
		}
	}
	return false
}

func isEnumPlanType(typ *plan.Type) bool {
	return typ != nil && typ.Id == int32(types.T_enum)
}

// isSetPlanType identifies a SET column. SET is stored as T_uint64 with a non-empty
// Enumvalues field holding the comma-separated member list. This is the sole
// discriminator between a plain uint64 column and a SET column — no other code
// path should populate Enumvalues on a T_uint64 type.
func isSetPlanType(typ *plan.Type) bool {
	return typ != nil && typ.Id == int32(types.T_uint64) && len(typ.GetEnumvalues()) > 0
}

func isEnumOrSetPlanType(typ *plan.Type) bool {
	return isEnumPlanType(typ) || isSetPlanType(typ)
}

// generatedColBinderDisplayOptIn reports whether the binder currently binding
// is a GeneratedColBinder that opted into synthesizing ENUM/SET display
// wrappers. Only that owner's CHECK and generated-column trees contain the
// wrappers the context-free structural recovery recognizes; every other
// BindContext-free caller that keeps the opt-in off - functional-index
// validation binds raw references - runs the original default path untouched.
func (b *baseBinder) generatedColBinderDisplayOptIn() bool {
	if b == nil {
		return false
	}
	gc, ok := b.impl.(*GeneratedColBinder)
	return ok && gc.displayMySQLSpecialTypes
}

// restoreRawStorageUnderBooleanCast rewalks a bound persisted expression and
// restores the raw stored reference under explicitly authored Boolean casts:
// CAST(ENUM/SET AS BOOL) evaluates storage truth in both session modes, never
// the displayed label text. Recovery rebinds the cast over the raw reference
// through the ordinary cast resolution, so the recovered tree is exactly the
// binding the raw reference alone produces. Within the supported stored
// ENUM/SET-to-BOOL contract the rebind cannot fail; a failure would mean an
// unsupported combination, and it surfaces as a typed error instead of
// persisting a mismatched cast identity. Only display wrappers binding itself
// synthesizes are recognized, so authored conversions and every no-opt-in
// binder are unaffected.
func restoreRawStorageUnderBooleanCast(ctx context.Context, expr *plan.Expr) (*plan.Expr, error) {
	if expr == nil {
		return expr, nil
	}
	if fn := expr.GetF(); fn != nil && fn.Func != nil {
		for i, arg := range fn.Args {
			if arg == nil {
				continue
			}
			recovered, err := restoreRawStorageUnderBooleanCast(ctx, arg)
			if err != nil {
				return nil, err
			}
			fn.Args[i] = recovered
		}
		if fn.GetSyntaxExplicitCast() && expr.Typ.Id == int32(types.T_bool) && len(fn.Args) > 0 && fn.Args[0] != nil {
			raw, injected := binderInjectedMySQLSpecialTypeDisplayRef(fn.Args[0])
			if !injected {
				if innerFn := fn.Args[0].GetF(); validMySQLSpecialDisplayCall(innerFn) &&
					innerFn.Args[1].GetLit() != nil && isEnumOrSetPlanType(&innerFn.Args[1].Typ) {
					raw = innerFn.Args[1]
					injected = true
				}
			}
			if injected {
				rebound, err := makePlan2CastExpr(ctx, DeepCopyExpr(raw), expr.Typ)
				if err != nil {
					return nil, moerr.NewInvalidInputf(ctx,
						"explicit boolean cast over stored ENUM/SET cannot rebind: %s", err.Error())
				}
				if rf := rebound.GetF(); rf != nil {
					rf.SyntaxExplicitCast = true
					if len(rf.Args) > 0 && rf.Args[0] != nil {
						// Cast re-resolution can normalize the operand's
						// declared type; restore the raw reference's
						// complete stored declaration so the recovered
						// tree keeps the legacy binding's shape.
						rf.Args[0].Typ = raw.Typ
					}
				}
				return rebound, nil
			}
		}
	}
	if list := expr.GetList(); list != nil {
		for i, entry := range list.List {
			if entry == nil {
				continue
			}
			recovered, err := restoreRawStorageUnderBooleanCast(ctx, entry)
			if err != nil {
				return nil, err
			}
			list.List[i] = recovered
		}
	}
	return expr, nil
}

// binderInjectedMySQLSpecialTypeDisplayRef reports whether expr is exactly the
// display wrapper binding synthesizes around one raw stored ENUM/SET column
// reference — cast_index_to_value / cast_index_to_set_value carrying that
// column's own member declaration — and returns the wrapped stored reference.
// Any other shape, including an explicitly authored conversion whose operand
// binds as another wrapper or a non-column, is not a binder-injected wrapper.
func binderInjectedMySQLSpecialTypeDisplayRef(expr *plan.Expr) (*plan.Expr, bool) {
	if expr == nil {
		return nil, false
	}
	fn := expr.GetF()
	if !validMySQLSpecialDisplayCall(fn) {
		return nil, false
	}
	if fn.Args[1].GetCol() == nil || !isEnumOrSetPlanType(&fn.Args[1].Typ) {
		return nil, false
	}
	return fn.Args[1], true
}

// foldConstEnumOrSetDefaultExpr evaluates a constant-argument catalog default
// conversion for an ENUM or SET column (such as cast_value_to_index or
// cast_set_value_to_index) into a typed ENUM/SET literal so DEFAULT(col)
// preserves a deterministic typed constant through binding.
func foldConstEnumOrSetDefaultExpr(ctx context.Context, colTyp plan.Type, expr *plan.Expr, proc *process.Process) (*plan.Expr, bool, error) {
	if proc == nil || expr == nil || !isEnumOrSetPlanType(&colTyp) {
		return nil, false, nil
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || len(fn.Args) == 0 {
		return nil, false, nil
	}
	switch fn.Func.ObjName {
	case moEnumCastValueToIndexFun, moEnumCastIndexValueToIndexFun,
		moSetCastValueToIndexFun, moSetCastIndexValueToIndexFun:
	default:
		return nil, false, nil
	}
	for _, arg := range fn.Args {
		if arg == nil || arg.GetLit() == nil {
			return nil, false, nil
		}
	}
	evalProc := processForBoundExpr(ctx, expr, proc)
	executor, err := colexec.NewExpressionExecutor(evalProc, expr)
	if err != nil {
		return nil, false, err
	}
	defer executor.Free()
	vec, err := executor.Eval(evalProc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	if err != nil {
		return nil, false, err
	}
	if vec.Length() == 0 || vec.IsNull(0) {
		return typedNullExpr(colTyp), true, nil
	}
	typ := colTyp
	typ.NotNullable = true
	if isEnumPlanType(&colTyp) {
		ordinal := vector.GetFixedAtWithTypeCheck[types.Enum](vec, 0)
		return &plan.Expr{
			Typ: typ,
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{
					Value: &plan.Literal_EnumVal{EnumVal: uint32(ordinal)},
				},
			},
		}, true, nil
	}
	bits := vector.GetFixedAtWithTypeCheck[uint64](vec, 0)
	return &plan.Expr{
		Typ: typ,
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Value: &plan.Literal_U64Val{U64Val: bits},
			},
		},
	}, true, nil
}

// foldConstMySQLSpecialTypeDisplayWrappers folds binder-synthesized ENUM/SET
// display wrappers (`cast_index_to_value` / `cast_index_to_set_value`) whose
// operand is a typed ENUM/SET constant literal (such as resolved DEFAULT(col))
// into deterministic VARCHAR constants while preserving display collation
// metadata. Non-constant operands and user-authored display calls remain
// untouched so schema volatility checks stay strict.
func foldConstMySQLSpecialTypeDisplayWrappers(ctx context.Context, expr *plan.Expr) (*plan.Expr, error) {
	if expr == nil {
		return nil, nil
	}
	if fn := expr.GetF(); fn != nil && fn.Func != nil {
		for i, arg := range fn.Args {
			if arg == nil {
				continue
			}
			folded, err := foldConstMySQLSpecialTypeDisplayWrappers(ctx, arg)
			if err != nil {
				return nil, err
			}
			fn.Args[i] = folded
		}
		if validMySQLSpecialDisplayCall(fn) {
			operand := fn.Args[1]
			if lit := operand.GetLit(); lit != nil && isEnumOrSetPlanType(&operand.Typ) {
				outTyp := expr.Typ
				if lit.Isnull {
					outTyp.NotNullable = false
					return &plan.Expr{
						Typ: outTyp,
						Expr: &plan.Expr_Lit{
							Lit: &plan.Literal{Isnull: true},
						},
					}, nil
				}
				if isEnumPlanType(&operand.Typ) {
					var ordinal uint64
					switch v := lit.Value.(type) {
					case *plan.Literal_EnumVal:
						ordinal = uint64(v.EnumVal)
					case *plan.Literal_U16Val:
						ordinal = uint64(v.U16Val)
					case *plan.Literal_U32Val:
						ordinal = uint64(v.U32Val)
					case *plan.Literal_U64Val:
						ordinal = v.U64Val
					case *plan.Literal_I64Val:
						if v.I64Val < 0 {
							return nil, moerr.NewInternalErrorf(ctx, "parse MySQL enum failed: invalid negative index %d", v.I64Val)
						}
						ordinal = uint64(v.I64Val)
					default:
						return expr, nil
					}
					members, err := types.DecodeEnumMembers(operand.Typ.Enumvalues, operand.Typ.GetEnumEncoding())
					if err != nil {
						return nil, err
					}
					var label string
					if ordinal != 0 {
						if ordinal > uint64(len(members)) {
							return nil, moerr.NewInternalErrorf(ctx, "parse MySQL enum failed: index %d overflow enum boundary [1, %d]", ordinal, len(members))
						}
						label = members[ordinal-1]
					}
					outTyp.NotNullable = true
					return &plan.Expr{
						Typ: outTyp,
						Expr: &plan.Expr_Lit{
							Lit: &plan.Literal{
								Value: &plan.Literal_Sval{Sval: label},
							},
						},
					}, nil
				}
				if isSetPlanType(&operand.Typ) {
					u64, ok := lit.Value.(*plan.Literal_U64Val)
					if !ok {
						return expr, nil
					}
					label, err := types.ParseSetIndex(operand.Typ.Enumvalues, u64.U64Val)
					if err != nil {
						return nil, err
					}
					outTyp.NotNullable = true
					return &plan.Expr{
						Typ: outTyp,
						Expr: &plan.Expr_Lit{
							Lit: &plan.Literal{
								Value: &plan.Literal_Sval{Sval: label},
							},
						},
					}, nil
				}
			}
		}
	}
	if list := expr.GetList(); list != nil {
		for i, entry := range list.List {
			if entry == nil {
				continue
			}
			folded, err := foldConstMySQLSpecialTypeDisplayWrappers(ctx, entry)
			if err != nil {
				return nil, err
			}
			list.List[i] = folded
		}
	}
	return expr, nil
}

// makeInsertIgnoreMySQLSpecialTypeConstExpr implements MySQL's INSERT IGNORE
// coercion for literal YEAR values. ENUM/SET use runtime conversion so their
// diagnostics and the current execution's SQL mode are preserved. BIT coercion
// stays in the shared literal parser; only IGNORE reaches this helper.
func makeInsertIgnoreMySQLSpecialTypeConstExpr(
	ctx context.Context,
	value *tree.NumVal,
	targetType plan.Type,
) (*plan.Expr, bool, error) {
	if value == nil || value.ValType == tree.P_null || value.ValType == tree.P_nulltext {
		return nil, false, nil
	}

	if types.T(targetType.Id) == types.T_year && !mysqlYearLiteralIsValid(value) {
		zero := makePlan2Int64ConstExprWithType(0)
		expr, err := appendCastBeforeExpr(ctx, zero, targetType)
		return expr, true, err
	}

	return nil, false, nil
}

func mysqlYearLiteralIsValid(value *tree.NumVal) bool {
	switch value.ValType {
	case tree.P_int64:
		v, ok := value.Int64()
		if !ok {
			return false
		}
		_, err := types.ParseMoYearFromInt(v)
		return err == nil
	case tree.P_uint64:
		v, ok := value.Uint64()
		if !ok || v > uint64(^uint64(0)>>1) {
			return false
		}
		_, err := types.ParseMoYearFromInt(int64(v))
		return err == nil
	case tree.P_char:
		_, err := types.ParseMoYear(value.String())
		return err == nil
	default:
		return true
	}
}

func isGeometryPlanType(typ *plan.Type) bool {
	return typ != nil && (typ.Id == int32(types.T_geometry) || typ.Id == int32(types.T_geometry32))
}

func isTypedArrayPlanType(typ *plan.Type) bool {
	return typ != nil && typ.Id == int32(types.T_json) && arrayPlanTypeString(typ) != ""
}

func arrayPlanTypeString(typ *plan.Type) string {
	if typ == nil {
		return ""
	}
	metadata := strings.TrimSpace(typ.GetEnumvalues())
	if strings.HasPrefix(strings.ToLower(metadata), "array(") {
		return metadata
	}
	return ""
}

func typedArrayTypeHasMediumInt(typ *plan.Type) bool {
	if !isTypedArrayPlanType(typ) {
		return false
	}
	normalized := strings.ToLower(strings.NewReplacer("(", " ", ")", " ", ",", " ").Replace(arrayPlanTypeString(typ)))
	for _, token := range strings.Fields(normalized) {
		if token == "mediumint" || token == "int3" {
			return true
		}
	}
	return false
}

func validateTypedArrayElementType(ctx context.Context, elem *tree.T) error {
	if elem == nil {
		return moerr.NewInternalError(ctx, "array type missing element type")
	}
	if elem.InternalType.Oid == uint32(defines.MYSQL_TYPE_TYPED_ARRAY) {
		if elem.InternalType.ArrayContents == nil {
			return moerr.NewInternalError(ctx, "array type missing element type")
		}
		return validateTypedArrayElementType(ctx, elem.InternalType.ArrayContents)
	}

	if isSupportedTypedArrayElementType(elem) {
		return nil
	}
	return moerr.NewInvalidInputf(ctx, "unsupported ARRAY element type %s", tree.String(&elem.InternalType, dialect.MYSQL))
}

func isSupportedTypedArrayElementType(elem *tree.T) bool {
	if elem == nil {
		return false
	}
	switch defines.MysqlType(elem.InternalType.Oid) {
	case defines.MYSQL_TYPE_BOOL,
		defines.MYSQL_TYPE_TINY,
		defines.MYSQL_TYPE_SHORT,
		defines.MYSQL_TYPE_LONG,
		defines.MYSQL_TYPE_INT24,
		defines.MYSQL_TYPE_LONGLONG,
		defines.MYSQL_TYPE_FLOAT,
		defines.MYSQL_TYPE_DOUBLE,
		defines.MYSQL_TYPE_DECIMAL,
		defines.MYSQL_TYPE_NEWDECIMAL,
		defines.MYSQL_TYPE_JSON,
		defines.MYSQL_TYPE_DATE,
		defines.MYSQL_TYPE_TIME,
		defines.MYSQL_TYPE_DATETIME,
		defines.MYSQL_TYPE_TIMESTAMP,
		defines.MYSQL_TYPE_YEAR,
		defines.MYSQL_TYPE_UUID:
		return true
	case defines.MYSQL_TYPE_STRING, defines.MYSQL_TYPE_VAR_STRING, defines.MYSQL_TYPE_VARCHAR:
		switch strings.ToLower(strings.TrimSpace(elem.InternalType.FamilyString)) {
		case "char", "varchar", "binary", "varbinary":
			return true
		default:
			return false
		}
	case defines.MYSQL_TYPE_BLOB:
		return strings.EqualFold(elem.InternalType.FamilyString, "blob")
	case defines.MYSQL_TYPE_TEXT:
		return strings.EqualFold(elem.InternalType.FamilyString, "text")
	default:
		return false
	}
}

// Geometry subtype and SRID are stored in the column type's Scale and Width
// (per docs/design/gisimpl.md §1.4), not in Enumvalues:
//
//   - Scale holds the geo.Subtype enum (0 GENERIC .. 7 GEOMETRYCOLLECTION).
//   - Width holds srid+1 when the column declares an SRID, or 0 when it does
//     not. The +1 offset preserves the "SRID defined vs unspecified"
//     distinction while still keeping the SRID in Width. Only SRID 0 and 4326
//     are meaningful for computation, so the int32 range of Width is ample.
func geometrySubtypeName(typ *plan.Type) string {
	if !isGeometryPlanType(typ) {
		return ""
	}
	return geometrySubtypeNameFromEnum(geo.Subtype(typ.Scale))
}

func geometrySRIDValue(typ *plan.Type) (uint32, bool) {
	if !isGeometryPlanType(typ) {
		return 0, false
	}
	return decodeGeometrySRIDWidth(typ.Width)
}

// geometrySubtypeEnum maps a subtype name (as it appears in DDL) to the
// geo.Subtype enum stored in Scale. "" and "GEOMETRY" map to GENERIC.
func geometrySubtypeEnum(name string) geo.Subtype {
	switch strings.ToUpper(strings.TrimSpace(name)) {
	case "POINT":
		return geo.POINT
	case "LINESTRING":
		return geo.LINESTRING
	case "POLYGON":
		return geo.POLYGON
	case "MULTIPOINT":
		return geo.MULTIPOINT
	case "MULTILINESTRING":
		return geo.MULTILINESTRING
	case "MULTIPOLYGON":
		return geo.MULTIPOLYGON
	case "GEOMETRYCOLLECTION":
		return geo.GEOMETRYCOLLECTION
	default:
		return geo.GENERIC
	}
}

// geometrySubtypeNameFromEnum is the inverse of geometrySubtypeEnum; GENERIC
// maps to "" (no subtype constraint), matching the convention callers expect.
func geometrySubtypeNameFromEnum(s geo.Subtype) string {
	if s == geo.GENERIC {
		return ""
	}
	return s.String()
}

func encodeGeometrySRIDWidth(srid uint32, defined bool) int32 {
	if !defined {
		return 0
	}
	return int32(srid + 1)
}

func decodeGeometrySRIDWidth(width int32) (uint32, bool) {
	if width <= 0 {
		return 0, false
	}
	return uint32(width - 1), true
}

func geometryMetadataString(subtype string, srid uint32, sridDefined bool) string {
	subtype = normalizeGeometrySubtype(subtype)
	if !sridDefined {
		return subtype
	}
	if subtype == "" {
		return fmt.Sprintf("SRID=%d", srid)
	}
	return fmt.Sprintf("%s;SRID=%d", subtype, srid)
}

func normalizeGeometrySubtype(subtype string) string {
	subtype = strings.ToUpper(strings.TrimSpace(subtype))
	switch subtype {
	case "", "GEOMETRY":
		return ""
	default:
		return subtype
	}
}

func geometrySubtypeCompatible(columnSubtype, valueSubtype string) bool {
	columnSubtype = strings.ToUpper(columnSubtype)
	valueSubtype = strings.ToUpper(valueSubtype)
	if columnSubtype == "" || columnSubtype == "GEOMETRY" {
		return true
	}
	if valueSubtype == "GEOMETRY" {
		return true
	}
	if valueSubtype == "" {
		return false
	}
	return columnSubtype == valueSubtype
}

func formatGeometrySRIDForError(srid uint32, defined bool) string {
	if !defined {
		return "UNSPECIFIED"
	}
	return strconv.FormatUint(uint64(srid), 10)
}

func mysqlSpecialTypeFuncNames(typ *plan.Type) (string, string, string, error) {
	switch {
	case isEnumPlanType(typ):
		return moEnumCastIndexToValueFun, moEnumCastValueToIndexFun, moEnumCastIndexValueToIndexFun, nil
	case isSetPlanType(typ):
		return moSetCastIndexToValueFun, moSetCastValueToIndexFun, moSetCastIndexValueToIndexFun, nil
	default:
		return "", "", "", moerr.NewInternalErrorNoCtx("not enum/set type")
	}
}

// The value stays at argument 1 for both the two- and three-argument forms.
// enumIgnoreFillName names mo_enum_ignore_fill in plans and EXPLAIN. The
// function has no SQL name: it is coalesce for two values of one ENUM type,
// without the assignment rules of an ENUM cast.
const enumIgnoreFillName = "mo_enum_ignore_fill"

// enumIgnoreFillExpr returns ref, or fill where ref is NULL, as the ENUM type
// typ. Both must be stored values of that type, such as a column reference
// and its implicit fill value.
func enumIgnoreFillExpr(ref, fill *plan.Expr, typ plan.Type) *plan.Expr {
	return &plan.Expr{
		Typ: typ,
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &ObjectRef{Obj: function.EnumIgnoreFillOverloadID(), ObjName: enumIgnoreFillName},
			Args: []*plan.Expr{ref, fill},
		}},
	}
}

func mysqlSpecialTypeArgs(typ *plan.Type, value *plan.Expr) []*plan.Expr {
	args := []*plan.Expr{makePlan2StringConstExprWithType(typ.Enumvalues), value}
	if isEnumPlanType(typ) && typ.GetEnumEncoding() != 0 {
		args = append(args, makePlan2Int64ConstExprWithType(int64(typ.GetEnumEncoding())))
	}
	return args
}

func enumValueToIndexArgs(typ *plan.Type, value *plan.Expr) []*plan.Expr {
	args := mysqlSpecialTypeArgs(typ, value)
	if isEnumPlanType(typ) && typ.EnumCollation != 0 {
		if len(args) == 2 {
			args = append(args, makePlan2Int64ConstExprWithType(0))
		}
		args = append(args, makePlan2Int64ConstExprWithType(int64(typ.EnumCollation)))
	}
	return args
}

// Bind both column references and DEFAULT(col) with their declared domain.
// A display wrapper retains the typed operand for consumers that need storage.
func (b *baseBinder) bindMySQLSpecialValue(value *Expr) (*Expr, error) {
	if value == nil || !isEnumOrSetPlanType(&value.Typ) {
		return value, nil
	}
	if b.bindRawMySQLSpecialType {
		if b.bindsStoredMySQLSpecialTypeExpr() {
			return mysqlSpecialNumericValue(value), nil
		}
		// Keep the declaration until overload selection. SET + VARCHAR,
		// for example, needs it to convert the string to DOUBLE.
		return value, nil
	}
	return makeEnumOrSetDisplayValue(b.GetContext(), value)
}

func mysqlSpecialNumericValue(value *Expr) *Expr {
	if isSetPlanType(&value.Typ) {
		// Stored numeric expressions and assignments use a plain uint64 bitmap.
		value = DeepCopyExpr(value)
		value.Typ.Enumvalues = ""
	}
	return value
}

func mysqlSpecialSourceColumn(root tree.Expr) *tree.UnresolvedName {
	switch source := unwrapParenExpr(root).(type) {
	case *tree.UnresolvedName:
		return source
	case *tree.DefaultFunc:
		return source.Col
	}
	return nil
}

// ENUM conversion needs the source declaration even across domains: ordinal
// zero has no label, and nonzero members must be looked up by their labels.
// SET bitmaps are only interchangeable within the same declaration.
func canAssignMySQLSpecialStorage(source, target *Type) bool {
	return isEnumPlanType(source) && isEnumPlanType(target) ||
		isSetPlanType(source) && mysqlSpecialOrderTypesCompatible(source, target)
}

// Only a direct assignment can consume the declared value. Compound expressions
// choose their own operand contracts, including explicit display conversions.
func mysqlSpecialAssignmentValue(root tree.Expr, bound *Expr, target Type) *Expr {
	if bound == nil || !validMySQLSpecialDisplayCall(bound.GetF()) || mysqlSpecialSourceColumn(root) == nil {
		return bound
	}
	raw := bound.GetF().Args[1]
	if isEnumOrSetPlanType(&target) {
		if canAssignMySQLSpecialStorage(&raw.Typ, &target) {
			return raw
		}
	} else if isNumericAssignmentTarget(target) {
		return mysqlSpecialNumericValue(raw)
	}
	return bound
}

// Only unwrap a display operation that describes the operand's own domain.
func validMySQLSpecialDisplayCall(fn *plan.Function) bool {
	if fn == nil || fn.Func == nil || len(fn.Args) < 2 || fn.Args[0] == nil || fn.Args[1] == nil {
		return false
	}
	operand := fn.Args[1]
	domain := fn.Args[0].GetLit()
	if domain == nil || domain.Isnull {
		return false
	}
	payload, ok := domain.Value.(*plan.Literal_Sval)
	if !ok || payload.Sval != operand.Typ.Enumvalues {
		return false
	}
	if fn.Func.ObjName == moSetCastIndexToValueFun {
		return len(fn.Args) == 2 && isSetPlanType(&operand.Typ)
	}
	if fn.Func.ObjName != moEnumCastIndexToValueFun || !isEnumPlanType(&operand.Typ) {
		return false
	}
	if len(fn.Args) == 2 {
		return operand.Typ.GetEnumEncoding() == 0
	}
	if len(fn.Args) != 3 || fn.Args[2] == nil {
		return false
	}
	tag := fn.Args[2].GetLit()
	if tag == nil || tag.Isnull {
		return false
	}
	value, ok := tag.Value.(*plan.Literal_I64Val)
	return ok && value.I64Val >= 0 && uint64(value.I64Val) == uint64(operand.Typ.GetEnumEncoding())
}

// mysqlSpecialOrderTypeForExpr returns the storage type whose definition order
// belongs to a visible string expression. Provenance is deliberately narrow:
// an exact ENUM/SET display call originates it, and an exact ColRef may carry it
// through a query boundary. Any cast or other string expression clears it.
func (bc *BindContext) mysqlSpecialOrderTypeForExpr(expr *plan.Expr) *plan.Type {
	if expr == nil || !types.T(expr.Typ.Id).IsMySQLString() {
		return nil
	}

	if isEnumOrSetDisplayValueExpr(expr) {
		fn := expr.GetF()
		if validMySQLSpecialDisplayCall(fn) {
			return DeepCopyType(&fn.Args[1].Typ)
		}
		return nil
	}

	col := expr.GetCol()
	if col == nil {
		return nil
	}
	if col.RelPos == bc.projectTag {
		if typ, recorded := bc.mysqlSpecialOrderTypes[col.ColPos]; recorded {
			return DeepCopyType(typ)
		}
	}
	if bc.groupTag > 0 && col.RelPos == bc.groupTag && col.ColPos >= 0 && int(col.ColPos) < len(bc.groups) {
		groupExpr := bc.groups[col.ColPos]
		if groupExpr == nil {
			return nil
		}
		if groupCol := groupExpr.GetCol(); groupCol != nil && groupCol.RelPos == bc.groupTag {
			return nil
		}
		return bc.mysqlSpecialOrderTypeForExpr(groupExpr)
	}
	binding := bc.bindingByTag[col.RelPos]
	if binding == nil || col.ColPos < 0 || int(col.ColPos) >= len(binding.mysqlSpecialOrderTypes) {
		return nil
	}
	return DeepCopyType(binding.mysqlSpecialOrderTypes[col.ColPos])
}

// A compound ORDER BY can decode a scalar key from the set output's display
// value. Keep this lookup separate from consumers of retained storage identity:
// materializing an extra column inside the set would change its equality tuple.
func (bc *BindContext) compoundNumericOrderTypeForExpr(expr *plan.Expr) *plan.Type {
	if bc.compoundOrderInputTag == 0 || expr == nil || !types.T(expr.Typ.Id).IsMySQLString() {
		return nil
	}
	if col := expr.GetCol(); col != nil && col.RelPos == bc.compoundOrderInputTag {
		return bc.mysqlSpecialOrderTypes[col.ColPos]
	}
	return nil
}

// mysqlSpecialGroupStorageSlotFor recovers the hidden storage-identity slot a
// GroupBinder registered beside a visible ENUM/SET display group key. The
// sibling is itself a group key of the same GROUP BY, so referencing it above
// the aggregation is remap-legal, and its per-group value is the stored
// ordinal/bitmap instead of the display text. That distinction is decisive
// for ENUM declarations containing an empty label (and for empty-member
// SETs), whose zero sentinel and that member display identically as text
// while their stored values decide opposite truths.
func (bc *BindContext) mysqlSpecialGroupStorageSlotFor(expr *plan.Expr) *plan.Expr {
	if bc == nil || bc.mysqlSpecialGroupStorageSlots == nil {
		return nil
	}
	col := expr.GetCol()
	if col == nil {
		return nil
	}
	if bc.groupTag > 0 && col.RelPos != bc.groupTag {
		return nil
	}
	storagePos, ok := bc.mysqlSpecialGroupStorageSlots[col.ColPos]
	if !ok || storagePos < 0 || int(storagePos) >= len(bc.groups) || bc.groups[storagePos] == nil {
		return nil
	}
	typ := bc.groups[storagePos].Typ
	if isSetPlanType(&typ) {
		// Truth reads the plain uint64 bitmap; SET metadata belongs only to
		// display-value semantics.
		typ.Enumvalues = ""
	}
	return GetColExpr(typ, col.RelPos, storagePos)
}

func (bc *BindContext) setMySQLSpecialOrderType(colPos int32, typ *plan.Type) {
	if bc.mysqlSpecialOrderTypes == nil {
		bc.mysqlSpecialOrderTypes = make(map[int32]*plan.Type)
	}
	bc.mysqlSpecialOrderTypes[colPos] = typ
}

func (bc *BindContext) mysqlSpecialOrderTypeForProject(colPos int32) *plan.Type {
	if typ, recorded := bc.mysqlSpecialOrderTypes[colPos]; recorded {
		return DeepCopyType(typ)
	}
	if colPos < 0 || int(colPos) >= len(bc.projects) {
		return nil
	}
	return bc.mysqlSpecialOrderTypeForExpr(bc.projects[colPos])
}

func (bc *BindContext) setMySQLSpecialCanonicalType(colPos int32, typ *plan.Type) {
	if bc.mysqlSpecialCanonicalTypes == nil {
		bc.mysqlSpecialCanonicalTypes = make(map[int32]*plan.Type)
	}
	bc.mysqlSpecialCanonicalTypes[colPos] = DeepCopyType(typ)
}

func (bc *BindContext) mysqlSpecialCanonicalTypeForExpr(expr *plan.Expr) *plan.Type {
	if expr == nil {
		return nil
	}
	col := expr.GetCol()
	if col == nil {
		return nil
	}
	// The final result projection preserves visible positions but has its own
	// tag (for example above DISTINCT or SORT/LIMIT). Resolve that output back
	// to this block's canonical metadata, never through its pre-boundary input.
	if bc.resultTag > 0 && col.RelPos == bc.resultTag {
		return bc.mysqlSpecialCanonicalTypeForProject(col.ColPos)
	}
	if col.RelPos == bc.projectTag && col.ColPos >= 0 && int(col.ColPos) < len(bc.projects) {
		if typ, recorded := bc.mysqlSpecialCanonicalTypes[col.ColPos]; recorded {
			return DeepCopyType(typ)
		}
		project := bc.projects[col.ColPos]
		if project == nil {
			return nil
		}
		if projectCol := project.GetCol(); projectCol != nil &&
			projectCol.RelPos == col.RelPos && projectCol.ColPos == col.ColPos {
			return nil
		}
		return bc.mysqlSpecialCanonicalTypeForExpr(project)
	}
	binding := bc.bindingByTag[col.RelPos]
	if binding == nil || col.ColPos < 0 || int(col.ColPos) >= len(binding.mysqlSpecialCanonicalTypes) {
		return nil
	}
	return DeepCopyType(binding.mysqlSpecialCanonicalTypes[col.ColPos])
}

func (bc *BindContext) mysqlSpecialCanonicalTypeForProject(colPos int32) *plan.Type {
	if typ, recorded := bc.mysqlSpecialCanonicalTypes[colPos]; recorded {
		return DeepCopyType(typ)
	}
	if colPos < 0 || int(colPos) >= len(bc.projects) {
		return nil
	}
	return bc.mysqlSpecialCanonicalTypeForExpr(bc.projects[colPos])
}

func mysqlSpecialTypeFromProvenance(provenance OutputColumnProvenance) *plan.Type {
	if provenance.State != ProvenanceSingleSource || provenance.Source == nil ||
		!isEnumOrSetPlanType(&provenance.Source.Metadata.Typ) {
		return nil
	}
	return DeepCopyType(&provenance.Source.Metadata.Typ)
}

func enumSetResultTypeFromProvenance(provenance OutputColumnProvenance) *plan.Type {
	if provenance.EnumSetResultType != nil {
		return DeepCopyType(provenance.EnumSetResultType)
	}
	return mysqlSpecialTypeFromProvenance(provenance)
}

// captureEnumSetResultTypes snapshots declared field identity before rewrites
// can remove a display adapter (including empty plans). Ordering provenance is
// deliberately not used: it can survive UNION even when field identity does not.
func (builder *QueryBuilder) captureEnumSetResultTypes(ctx *BindContext) {
	if builder.qry.StmtType != plan.Query_SELECT {
		return
	}
	builder.qry.EnumSetResultTypes = nil
	for i := range ctx.headings {
		typ := enumSetResultTypeFromProvenance(ctx.outputColumnProvenanceForProject(int32(i)))
		if typ == nil {
			continue
		}
		if builder.qry.EnumSetResultTypes == nil {
			builder.qry.EnumSetResultTypes = make([]plan.Type, len(ctx.headings))
		}
		builder.qry.EnumSetResultTypes[i] = *typ
	}
}

func mysqlSpecialOrderTypesCompatible(left, right *plan.Type) bool {
	return left != nil && right != nil && left.Id == right.Id && left.Enumvalues == right.Enumvalues &&
		left.Charset == right.Charset && left.EnumCollation == right.EnumCollation
}

// memberLists keeps the decoded members of ENUM and SET columns while one query
// is planned, so that a chain of joins decodes each column once.
type memberLists map[*plan.Type][]string

// members returns nil for a list that cannot be read. It agrees with every other
// list then, and is reported where its labels are read.
func (lists *memberLists) members(typ *plan.Type) []string {
	members, ok := (*lists)[typ]
	if !ok {
		if isSetPlanType(typ) {
			members = types.DecodeSetValues(typ.Enumvalues)
		} else if decoded, err := types.DecodeEnumMembers(typ.Enumvalues, typ.GetEnumEncoding()); err == nil {
			members = decoded
		}
		if *lists == nil {
			*lists = make(memberLists)
		}
		(*lists)[typ] = members
	}
	return members
}

// sameNumbering reports whether every column on the left numbers its labels like
// every column on the right: a position that two ENUM or two SET lists both have
// holds the same label, so one list may only append members to the other. Other
// pairs of types have no numbering in common and are not judged here.
//
// The columns of one side already agree with each other. A column declared like
// one on the other side therefore needs no comparison. And if all columns have
// one collation, the longest list speaks for its side, because equal labels are
// transitive then. In different collations they are not: 'red' and 'Red' agree
// in general_ci, but only one of them is equal to 'Red' in utf8mb4_bin.
func (lists *memberLists) sameNumbering(left, right []*plan.Type) bool {
	left = distinctDeclarations(left, nil)
	right = distinctDeclarations(right, left)
	if len(left) == 0 || len(right) == 0 {
		return true
	}
	if len(left)+len(right) > 2 && haveOneLabelCollation(left[0], left, right) {
		left, right = lists.longest(left), lists.longest(right)
	}
	for _, l := range left {
		for _, r := range right {
			if !lists.pairHasSameNumbering(l, r) {
				return false
			}
		}
	}
	return true
}

func (lists *memberLists) pairHasSameNumbering(left, right *plan.Type) bool {
	if left.Id != right.Id || left.Enumvalues == right.Enumvalues && left.GetEnumEncoding() == right.GetEnumEncoding() {
		return true
	}
	leftMembers, rightMembers := lists.members(left), lists.members(right)
	for i := range min(len(leftMembers), len(rightMembers)) {
		if !sameMySQLSpecialLabel(leftMembers[i], left, rightMembers[i], right) {
			return false
		}
	}
	return true
}

func (lists *memberLists) longest(columns []*plan.Type) []*plan.Type {
	longest := 0
	for i, typ := range columns {
		if len(lists.members(typ)) > len(lists.members(columns[longest])) {
			longest = i
		}
	}
	return columns[longest : longest+1]
}

// distinctDeclarations returns one ENUM or SET column per declaration that is
// not among the known ones.
func distinctDeclarations(columns, known []*plan.Type) []*plan.Type {
	var distinct []*plan.Type
	for _, typ := range columns {
		same := func(other *plan.Type) bool {
			return typ == other || typ.Id == other.Id && typ.Charset == other.Charset &&
				typ.EnumCollation == other.EnumCollation && typ.Enumvalues == other.Enumvalues
		}
		if isEnumOrSetPlanType(typ) && !slices.ContainsFunc(known, same) && !slices.ContainsFunc(distinct, same) {
			distinct = append(distinct, typ)
		}
	}
	return distinct
}

func haveOneLabelCollation(first *plan.Type, sides ...[]*plan.Type) bool {
	for _, side := range sides {
		for _, typ := range side {
			if typ.Id != first.Id || mysqlSpecialLabelCollation(typ) != mysqlSpecialLabelCollation(first) {
				return false
			}
		}
	}
	return true
}

// sameMySQLSpecialLabel compares two members in the collations of both columns.
// The type of a SET does not record its collation; its labels then count as
// equal regardless of case, as in the default collation.
func sameMySQLSpecialLabel(left string, leftType *plan.Type, right string, rightType *plan.Type) bool {
	if left == right {
		return true
	}
	leftCollation, rightCollation := mysqlSpecialLabelCollation(leftType), mysqlSpecialLabelCollation(rightType)
	return sameLabelIn(leftCollation, left, right) &&
		(leftCollation == rightCollation || sameLabelIn(rightCollation, left, right))
}

func mysqlSpecialLabelCollation(typ *plan.Type) uint32 {
	if isSetPlanType(typ) || typ.EnumCollation == 0 {
		return types.EnumCollationGeneralCI
	}
	return typ.EnumCollation
}

// isPlainLabel reports whether a label has only ASCII letters, digits and
// underscores. Collations then differ from its bytes in nothing but the case.
func isPlainLabel(label string) bool {
	for i := range len(label) {
		c := label[i]
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' {
			return false
		}
	}
	return true
}

func sameLabelIn(identity uint32, left, right string) bool {
	if identity == types.EnumCollationGeneralCI {
		return collation.EqualGeneralCI([]byte(left), []byte(right))
	}
	if identity == types.EnumCollationUTF8MB4UnicodeCI && isPlainLabel(left) && isPlainLabel(right) {
		return strings.EqualFold(left, right)
	}
	leftKey, leftErr := types.EnumMemberKey(identity, left)
	rightKey, rightErr := types.EnumMemberKey(identity, right)
	return leftErr == nil && rightErr == nil && leftKey == rightKey
}

// enumEqualityKey keeps error ordinal zero distinct from an empty member.
// Equivalent declared labels share their first ordinal, as they do in ENUM
// grouping and DISTINCT. The common unique-domain case uses the raw ordinal.
func enumEqualityKey(ctx context.Context, display *plan.Expr) (*plan.Expr, bool, error) {
	raw, ok := storedMySQLSpecialTypeExpr(display)
	if !ok || !isEnumPlanType(&raw.Typ) {
		return nil, false, nil
	}
	if raw.Typ.EnumCollation == 0 {
		return raw, true, nil
	}
	members, err := types.DecodeEnumMembers(raw.Typ.Enumvalues, raw.Typ.GetEnumEncoding())
	if err != nil {
		return nil, false, err
	}
	duplicate := false
	err = members.WalkDuplicates(raw.Typ.EnumCollation, ctx.Err, func(string) (bool, error) {
		duplicate = true
		return true, nil
	})
	if err != nil || !duplicate {
		return raw, true, err
	}
	args := enumValueToIndexArgs(&raw.Typ, raw)
	args = append(args, makePlan2StringConstExprWithType(raw.Typ.Enumvalues),
		makePlan2Int64ConstExprWithType(int64(raw.Typ.GetEnumEncoding())))
	key, err := BindFuncExprImplByPlanExpr(ctx, moEnumCastValueToIndexFun, args)
	if err != nil {
		return nil, false, err
	}
	key.Typ = *DeepCopyType(&raw.Typ)
	return key, true, nil
}

func mysqlSpecialOrderTypeReversible(typ *plan.Type) bool {
	switch {
	case isSetPlanType(typ):
		values, err := types.NormalizeSetValues(types.DecodeSetValues(typ.Enumvalues))
		if err != nil {
			return false
		}
		for _, value := range values {
			if value == "" {
				return false
			}
		}
		return true
	case isEnumPlanType(typ):
		members, err := types.DecodeEnumMembers(typ.Enumvalues, typ.GetEnumEncoding())
		if err != nil {
			return false
		}
		seen := make(map[string]struct{})
		for _, value := range members {
			// Ordinal zero and a declared empty label have the same display.
			if value == "" {
				return false
			}
			if _, exists := seen[value]; exists {
				return false
			}
			seen[value] = struct{}{}
		}
		return true
	default:
		return false
	}
}

// Numeric and order recovery both require an unambiguous display value.
func mysqlSpecialNumericTypeReversible(typ *plan.Type) bool {
	return mysqlSpecialOrderTypeReversible(typ)
}

// readsMySQLSpecialStorage reports whether expr is a stored ENUM or SET value,
// or an integer that IF, CASE, NULLIF or COALESCE selects from one.
func readsMySQLSpecialStorage(expr *plan.Expr) bool {
	if isEnumOrSetPlanType(&expr.Typ) {
		return true
	}
	fn := expr.GetF()
	if fn == nil || !types.T(expr.Typ.Id).IsInteger() {
		return false
	}
	for _, i := range conditionalValueIndexes(fn.Func.ObjName, len(fn.Args)) {
		value := fn.Args[i]
		// The selector casts its values to their common type.
		if cast := value.GetF(); cast != nil && cast.Func.ObjName == "cast" && !cast.SyntaxExplicitCast {
			value = cast.Args[0]
		}
		if readsMySQLSpecialStorage(value) {
			return true
		}
	}
	return false
}

// Rebinding stored expressions must preserve both the physical SET bitmap
// and the original operand conversions for existing table definitions.
func (b *baseBinder) bindsStoredMySQLSpecialTypeExpr() bool {
	switch b.impl.(type) {
	case *GeneratedColBinder, *PartitionBinder, *DefaultBinder:
		return true
	}
	return false
}

// castStringPeerOfMySQLSpecialType converts the string operand of +, -, *, %
// and MOD to DOUBLE when the other operand reads a stored ENUM or SET value,
// as MySQL does. Overload resolution would otherwise convert the string to the
// ENUM's uint16 ordinal or the SET's uint64 bitmap and reject valid numbers
// that do not fit it (#35512).
func (b *baseBinder) castStringPeerOfMySQLSpecialType(name string, args []*plan.Expr) ([]*plan.Expr, error) {
	if len(args) != 2 {
		return args, nil
	}
	switch name {
	case "+", "-", "*", "%", "mod":
	default:
		return args, nil
	}
	if b.bindsStoredMySQLSpecialTypeExpr() {
		return args, nil
	}
	for i, arg := range args {
		peer := args[1-i]
		if arg == nil || peer == nil || !readsMySQLSpecialStorage(peer) {
			continue
		}
		// HEX and BIT literals are strings only in form; they are exact integers.
		oid := types.T(arg.Typ.Id)
		if !oid.IsMySQLString() && !oid.IsRune() || isBinaryNumericLiteral(arg) {
			continue
		}
		var err error
		if oid.IsRune() {
			if arg, err = runeAsString(b.GetContext(), arg); err != nil {
				return nil, err
			}
		}
		number, err := appendCastBeforeExpr(b.GetContext(), arg, makeSimplePlan2Type(types.T_float64))
		if err != nil {
			return nil, err
		}
		result := append([]*plan.Expr(nil), args...)
		result[i] = number
		return result, nil
	}
	return args, nil
}

// useStoredMySQLSpecialTypesForNumericContractWithProvenance extends the
// structural row-level rewrite with a narrow recovery for display values that
// crossed a GROUP BY or transparent query boundary. It only rewrites operands
// whose resolved function contract is numeric and whose source provenance is
// still the exact ENUM/SET display value.
func (b *baseBinder) useStoredMySQLSpecialTypesForNumericContractWithProvenance(
	ctx context.Context,
	name string,
	args []*plan.Expr,
) ([]*plan.Expr, error) {
	// The ! operator reaches the general cast binder directly, without
	// mysqlSpecialBooleanTruthyOperand. Check before that binder recovers
	// the SET bitmap and drops its declaration.
	if name == "unary_mark" && len(args) == 1 {
		if err := b.validateQueryPublicationTruthOperand(ctx, args[0]); err != nil {
			return nil, err
		}
	}
	// SET storage is UINT64, but MySQL SUM/AVG return DOUBLE. Select that
	// domain while the operand still carries SET identity; the structural
	// rewrite below deliberately clears it from the recovered bitmap.
	if (name == "sum" || name == "avg") && len(args) == 1 && args[0] != nil {
		bitmap, isSet := storedSetBitmapExpr(args[0])
		if !isSet && isSetPlanType(&args[0].Typ) {
			bitmap = DeepCopyExpr(args[0])
			bitmap.Typ.Enumvalues = ""
			isSet = true
		}
		if !isSet && b != nil && b.ctx != nil && isSetPlanType(b.ctx.mysqlSpecialOrderTypeForExpr(args[0])) {
			var err error
			bitmap, err = b.mysqlSpecialNumericOperand(ctx, args[0])
			if err != nil {
				return nil, err
			}
			isSet = true
		}
		if isSet {
			doubleType := types.T_float64.ToType()
			value, err := forceCastExpr(ctx, bitmap, makePlan2Type(&doubleType))
			if err != nil {
				return nil, err
			}
			return []*plan.Expr{value}, nil
		}
	}
	// Boolean-truth consumers evaluate the operand's MySQL numeric truth:
	// IF/IFF and CASE WHEN conditions, AND/OR/XOR operands, NOT and IS
	// TRUE/FALSE values. ENUM/SET storage supplies the ordinal/bitmap that
	// decides truthiness, including for operands recovered across a GROUP BY or
	// transparent query boundary. The registry keeps these operands in their
	// own domain, so a display label would otherwise be re-parsed as unrelated
	// text and silently evaluate to FALSE for every valid nonzero member.
	if indexes := mysqlBooleanTruthOperandIndexes(name, len(args)); len(indexes) > 0 {
		changed := false
		for _, i := range indexes {
			if args[i] == nil {
				continue
			}
			// The display-wrapper recovery below needs the BindContext's
			// provenance machinery. The structural fallback belongs only to
			// binders that opted into synthesizing their own display wrappers
			// (CHECK and generated-column binding): those trees recover the
			// stored reference from exactly the injected shape, while every
			// other BindContext-free caller - functional-index validation
			// binds raw references - keeps the default path untouched. The
			// explicit storage-truth normalization ahead stays context-aware:
			// it applies only to a raw ENUM operand and the statement's mode
			// scalar gates it, so the SELECT path and the DDL paths hand the
			// bool-checker family the same BOOL-typed operand, and a
			// native-mode statement keeps the base checker's rejection
			// byte-identically.
			recovered := args[i]
			if b != nil && b.ctx != nil {
				var recoveryErr error
				recovered, recoveryErr = b.mysqlSpecialBooleanTruthyOperand(ctx, args[i])
				if recoveryErr != nil {
					return nil, recoveryErr
				}
			} else if b.generatedColBinderDisplayOptIn() {
				if raw, injected := binderInjectedMySQLSpecialTypeDisplayRef(args[i]); injected {
					recovered = raw
				}
			}
			// AND/OR/XOR/NOT and the IS TRUE/FALSE family bind through checkers
			// that only consult the general implicit-cast table - base keeps no
			// ENUM -> BOOL row there, and adding one would leak the contract's
			// admission into native-mode statements. Normalize a recovered ENUM
			// condition through the explicit storage-truth BOOL cast instead,
			// exactly the contract the caseCheck schedule and predicate casts
			// already use. IF/CASE keep their in-domain condition admission. A
			// native-mode statement skips this and keeps the base checker
			// failure byte-identically.
			if function.MySQLConditionalBooleanContracts(ctx) &&
				mysqlBooleanOperandBindsBoolChecker(name) && isEnumPlanType(&recovered.Typ) {
				casted, castErr := makePlan2CastExpr(ctx, recovered, plan.Type{Id: int32(types.T_bool)})
				if castErr != nil {
					return nil, castErr
				}
				recovered = casted
			}
			if recovered != args[i] {
				if !changed {
					args = append([]*plan.Expr(nil), args...)
					changed = true
				}
				args[i] = recovered
			}
		}
	}
	result := useStoredMySQLSpecialTypesForNumericContract(ctx, name, args)
	if b == nil || b.ctx == nil {
		return result, nil
	}

	hasProvenanceCandidate := false
	for _, arg := range args {
		if _, direct := storedMySQLSpecialTypeExpr(arg); direct {
			continue
		}
		if b.ctx.mysqlSpecialOrderTypeForExpr(arg) != nil || b.ctx.compoundNumericOrderTypeForExpr(arg) != nil {
			hasProvenanceCandidate = true
			break
		}
	}
	if !hasProvenanceCandidate {
		return result, nil
	}
	if usesMySQLSpecialNumericInput(name, len(args)) {
		recovered, err := b.mysqlSpecialNumericOperand(ctx, args[0])
		if err != nil {
			return nil, err
		}
		return []*plan.Expr{recovered}, nil
	}
	if mysqlSpecialNumericInList(name, args) {
		if _, direct := storedMySQLSpecialTypeExpr(args[0]); !direct {
			storageType := b.ctx.mysqlSpecialOrderTypeForExpr(args[0])
			// A numeric IN/NOT IN list reads the stored value, never display
			// text. SET operands always route through mysqlSpecialNumericOperand:
			// its recovery is identity-based (canonical-materialized or
			// transparent retained storage) and restores the stored bitmap
			// exactly even for declarations with an empty member, whose label
			// text overlaps the zero bitmask's display; when no exact identity
			// exists the helper fails closed with its typed error instead of
			// letting the pending comparison re-parse the labels. The narrow
			// display-decode reversibility requirement stays the ENUM arm's
			// policy - an empty/duplicate-label ENUM's text cannot decode
			// uniquely across a boundary, so its numeric lists keep the display
			// operand. The boolean-truth boundary policy (zone fail-closure)
			// is separate and lives in mysqlSpecialBooleanTruthyOperand.
			if storageType != nil && (isSetPlanType(storageType) || mysqlSpecialNumericTypeReversible(storageType)) {
				recovered, err := b.mysqlSpecialNumericOperand(ctx, args[0])
				if err != nil {
					return nil, err
				}
				result = append([]*plan.Expr(nil), result...)
				result[0] = recovered
				return result, nil
			}
		}
	}

	displayTypes := make([]types.Type, len(args))
	for i, arg := range args {
		displayTypes[i] = makeTypeByPlan2Expr(arg)
	}
	resolved, err := function.GetFunctionByName(ctx, name, displayTypes)
	if err != nil {
		return result, nil
	}
	targets, shouldCast := resolved.ShouldDoImplicitTypeCast()
	if !shouldCast || len(targets) != len(args) {
		return result, nil
	}

	changed := false
	for i, arg := range args {
		if !targets[i].IsNumeric() {
			continue
		}
		if _, direct := storedMySQLSpecialTypeExpr(arg); direct {
			continue
		}
		var recovered *plan.Expr
		var err error
		if storageType := b.ctx.compoundNumericOrderTypeForExpr(arg); storageType != nil {
			if !mysqlSpecialNumericTypeReversible(storageType) {
				continue
			}
			recovered, err = makeMySQLSpecialNumericValue(ctx, arg, storageType)
		} else if b.ctx.mysqlSpecialOrderTypeForExpr(arg) != nil {
			recovered, err = b.mysqlSpecialNumericOperand(ctx, arg)
		} else {
			continue
		}
		if err != nil {
			return nil, err
		}
		if !changed {
			result = append([]*plan.Expr(nil), result...)
			changed = true
		}
		result[i] = recovered
	}
	return result, nil
}

// mysqlBooleanTruthOperandIndexes reports the operands a function evaluates
// with MySQL numeric truth. IF/IFF, NOT and the IS TRUE/FALSE family consume
// their first argument, AND/OR/XOR consume both operands, and CASE WHEN
// consumes the condition slot that leads each searched pair; value slots and
// ELSE never decide truth. Operands with no ENUM/SET provenance pass through
// the recovery unchanged, so JSON, BIT and ordinary columns are unaffected.
func mysqlBooleanTruthOperandIndexes(name string, length int) []int {
	switch name {
	case "if", "iff":
		if length == 3 {
			return []int{0}
		}
	case "and", "or", "xor":
		if length == 2 {
			return []int{0, 1}
		}
	case "not", "istrue", "isnottrue", "isfalse", "isnotfalse":
		if length == 1 {
			return []int{0}
		}
	case "case":
		indexes := make([]int, 0, length/2)
		for i := 0; i < length-1; i += 2 {
			indexes = append(indexes, i)
		}
		return indexes
	}
	return nil
}

// mysqlBooleanOperandBindsBoolChecker reports the boolean-truth consumers whose
// registry checkers admit only operands the general implicit-cast table can
// convert to BOOL (AND/OR/XOR, NOT, IS TRUE/FALSE). A recovered ENUM condition
// for one of these consumers is normalized through the explicit storage-truth
// BOOL cast, because the implicit table deliberately keeps no ENUM -> BOOL row:
// a context-free row would admit the same operands on native-mode statements
// through the byte-identical base checkers. IF/CASE conditions keep their
// in-domain admission and are deliberately absent here.
func mysqlBooleanOperandBindsBoolChecker(name string) bool {
	switch name {
	case "and", "or", "xor", "not", "istrue", "isnottrue", "isfalse", "isnotfalse":
		return true
	}
	return false
}

// mysqlSpecialBooleanPredicateOperand recovers the stored ENUM ordinal or SET
// bitmap for a bare predicate condition (HAVING/ON/WHERE) that a GROUP BY
// flattened into a display-typed reference. Ungrouped display wrappers and
// operands without ENUM/SET provenance pass through unchanged, leaving the
// cast-time display rewrite in charge.
func (b *baseBinder) mysqlSpecialBooleanPredicateOperand(ctx context.Context, expr *plan.Expr) (*plan.Expr, error) {
	if b == nil || b.ctx == nil || expr == nil {
		return expr, nil
	}
	if _, direct := storedMySQLSpecialTypeExpr(expr); direct {
		return expr, nil
	}
	if b.ctx.mysqlSpecialOrderTypeForExpr(expr) == nil {
		return expr, nil
	}
	return b.mysqlSpecialBooleanTruthyOperand(ctx, expr)
}

// mysqlSpecialBooleanTruthyOperand recovers the stored ENUM ordinal / SET
// bitmap a boolean-truth consumer evaluates. Truth never converts back into a
// label, so the display-label reversibility numeric contracts require does
// not apply here: an empty-label ENUM declaration displays its zero sentinel
// and that member identically, and only the recovered storage resolves the
// correct MySQL truth for each. Direct display wrappers and the hidden
// storage slot beside a grouped display key are recovered first; canonical
// SET materializations and transparent boundaries follow; a reversible
// display falls back to label reconstruction, and operands without a
// recoverable stored value pass through unchanged so their pending cast keeps
// the previous behavior.
func (b *baseBinder) mysqlSpecialBooleanTruthyOperand(ctx context.Context, expr *plan.Expr) (*plan.Expr, error) {
	if b == nil || b.ctx == nil || expr == nil {
		return expr, nil
	}
	// Check the unconverted operand before the mode-specific recovery
	// replaces the display label with an ordinary UINT64 SET bitmap.
	if err := b.validateQueryPublicationTruthOperand(ctx, expr); err != nil {
		return nil, err
	}
	if !function.MySQLConditionalBooleanContracts(ctx) {
		// D11: a native-mode statement keeps every boolean context exactly as
		// the pre-contract behavior - no storage recovery, so display text
		// decides truth the way base does.
		return expr, nil
	}
	if raw, ok := storedMySQLSpecialTypeExpr(expr); ok {
		return raw, nil
	}
	if raw := b.ctx.mysqlSpecialGroupStorageSlotFor(expr); raw != nil {
		return raw, nil
	}
	typ := b.ctx.mysqlSpecialOrderTypeForExpr(expr)
	if typ == nil {
		return expr, nil
	}
	// Zone-1-class recovery first: through a proven row-preserving boundary the
	// stored value itself is carried, so it stays exact for every declaration.
	if b.builder != nil {
		if raw, ok := b.builder.materializeTransparentMySQLSpecialValue(expr); ok {
			return raw, nil
		}
	}
	// D10 complete-domain rule: every reconstruction below decodes display
	// text, so the declaration's whole stored domain must be reversibly
	// decodable (ENUM also rejects duplicated labels and the empty label; SET
	// also rejects an empty member). An ambiguous declaration cannot decide
	// truth from display at all - a silent fallthrough would let the pending
	// BOOL cast re-parse the labels and turn a valid nonzero member FALSE
	// (probe 2's empty-label '' row), so the third zone fails closed with the
	// typed error instead.
	if !mysqlSpecialNumericTypeReversible(typ) {
		return nil, moerr.NewNotSupportedNoCtxf(
			"boolean truth of an ENUM/SET value from declaration %s cannot recover the stored value across a query boundary; use the stored value in the same query block",
			typ.Enumvalues)
	}
	if isSetPlanType(typ) && b.ctx.mysqlSpecialCanonicalTypeForExpr(expr) != nil {
		return makeCanonicalSetValue(ctx, expr, typ)
	}
	return makeMySQLSpecialNumericValue(ctx, expr, typ)
}

// Numeric consumers distinguish retained input identity from a canonical
// materialized SET display. A same-block group key supplies neither a stable
// representative nor permission to interpret its text as an ordinary number.
func (b *baseBinder) mysqlSpecialNumericOperand(ctx context.Context, expr *plan.Expr) (*plan.Expr, error) {
	return b.mysqlSpecialNumericOperandWithIdentity(ctx, expr, false)
}

// When SET identity is required, a nil result leaves the display operand in
// place. A UNION can retain ordering metadata without exposing a SET field.
func (b *baseBinder) mysqlSpecialNumericOperandWithIdentity(ctx context.Context, expr *plan.Expr, requireSetIdentity bool) (*plan.Expr, error) {
	if raw, ok := storedMySQLSpecialTypeExpr(expr); ok {
		return raw, nil
	}
	if raw := b.ctx.mysqlSpecialGroupStorageSlotFor(expr); raw != nil {
		return raw, nil
	}
	typ := b.ctx.mysqlSpecialOrderTypeForExpr(expr)
	if typ == nil {
		return expr, nil
	}
	if isSetPlanType(typ) && b.ctx.mysqlSpecialCanonicalTypeForExpr(expr) != nil {
		return makeCanonicalSetValue(ctx, expr, typ)
	}
	if b.builder != nil {
		if raw, ok := b.builder.materializeTransparentMySQLSpecialValue(expr); ok {
			return raw, nil
		}
	}
	if requireSetIdentity && !isSetPlanType(enumSetResultTypeFromProvenance(b.ctx.outputColumnProvenanceForExpr(expr))) {
		return nil, nil
	}
	if mysqlSpecialNumericTypeReversible(typ) {
		return makeMySQLSpecialNumericValue(ctx, expr, typ)
	}
	if isSetPlanType(typ) {
		return nil, moerr.NewNotSupported(ctx, "numeric SET value without retained storage identity or canonical materialized output")
	}
	return expr, nil
}

// Canonical conversion is authorized only by a materialization/equality
// boundary, never simply by failure to recover the original bitmap.
func makeCanonicalSetValue(ctx context.Context, expr *plan.Expr, typ *plan.Type) (*plan.Expr, error) {
	_, valueToIndex, _, err := mysqlSpecialTypeFuncNames(typ)
	if err != nil {
		return nil, err
	}
	value, err := BindFuncExprImplByPlanExpr(ctx, valueToIndex, []*plan.Expr{
		makePlan2StringConstExprWithType(typ.Enumvalues), DeepCopyExpr(expr),
	})
	if err != nil {
		return nil, err
	}
	value.Typ.NotNullable = expr.Typ.NotNullable
	value.Typ.Enumvalues = ""
	return value, nil
}

func (builder *QueryBuilder) mysqlSpecialOrderKey(bc *BindContext, expr *plan.Expr, typ *plan.Type) (*plan.Expr, error) {
	if isEnumPlanType(typ) {
		if raw := bc.mysqlSpecialGroupStorageSlotFor(expr); raw != nil {
			return raw, nil
		}
		if raw, ok := builder.materializeTransparentMySQLSpecialValue(expr); ok {
			return raw, nil
		}
	}
	if isSetPlanType(typ) {
		col := expr.GetCol()
		if bc.mysqlSpecialCanonicalTypeForExpr(expr) != nil || (col != nil && col.RelPos == bc.groupTag) {
			return makeCanonicalSetValue(builder.GetContext(), expr, typ)
		}
		if raw, ok := builder.materializeTransparentMySQLSpecialValue(expr); ok {
			return raw, nil
		}
	}
	return makeMySQLSpecialOrderKey(builder.GetContext(), expr, typ)
}

func (b *baseBinder) mysqlSpecialOrderKey(expr *plan.Expr, typ *plan.Type) (*plan.Expr, error) {
	return b.builder.mysqlSpecialOrderKey(b.ctx, expr, typ)
}

func makeMySQLSpecialNumericValue(
	ctx context.Context,
	displayExpr *plan.Expr,
	storageType *plan.Type,
) (*plan.Expr, error) {
	if isEnumPlanType(storageType) {
		recovered, err := BindFuncExprImplByPlanExpr(ctx, moEnumDisplayToIndexFun, []*plan.Expr{
			makePlan2StringConstExprWithType(storageType.Enumvalues),
			DeepCopyExpr(displayExpr),
			makePlan2Int64ConstExprWithType(int64(storageType.GetEnumEncoding())),
		})
		if err != nil {
			return nil, err
		}
		recovered.Typ = *DeepCopyType(storageType)
		recovered.Typ.NotNullable = displayExpr.Typ.NotNullable
		return recovered, nil
	}

	if isSetPlanType(storageType) {
		numericExpr, err := makeMySQLSpecialOrderKey(ctx, displayExpr, storageType)
		if err != nil {
			return nil, err
		}
		// The SET value-to-index function returns an ordinary uint64 bitmap.
		// Do not let later SET-aware casts reinterpret it as a display value.
		numericExpr.Typ.Enumvalues = ""
		return numericExpr, nil
	}
	return nil, moerr.NewInternalError(ctx, "invalid ENUM/SET numeric provenance")
}

// setTypeHasEmptyMember identifies a SET definition that has at least one
// member whose display label is empty. Every bitmap containing only such a
// member renders as the empty string, so display text alone cannot recover
// the stored bitmap (the empty member may occur at any declaration position).
func setTypeHasEmptyMember(typ *plan.Type) bool {
	if !isSetPlanType(typ) {
		return false
	}
	values, err := types.NormalizeSetValues(types.DecodeSetValues(typ.Enumvalues))
	if err != nil {
		return false
	}
	for _, value := range values {
		if value == "" {
			return true
		}
	}
	return false
}

func newNonReversibleMySQLSpecialOrderError(ctx context.Context) error {
	return moerr.NewNotSupported(ctx,
		"definition-order sorting of projected ENUM/SET values with non-unique display labels or ambiguous SET display values")
}

// makeMySQLSpecialOrderKey restores definition-order comparison after a query
// boundary. The display-to-index conversion is allowed only when it is a true
// inverse; ambiguous ENUM/SET definitions must never silently collapse storage
// values that have the same display value.
func makeMySQLSpecialOrderKey(ctx context.Context, displayExpr *plan.Expr, storageType *plan.Type) (*plan.Expr, error) {
	if !mysqlSpecialOrderTypeReversible(storageType) {
		return nil, newNonReversibleMySQLSpecialOrderError(ctx)
	}
	if isEnumPlanType(storageType) {
		// An empty display in this domain is the stored error member, not an
		// invalid assignment. Reuse the safe label/typed-zero restoration.
		return makeMySQLSpecialNumericValue(ctx, displayExpr, storageType)
	}
	_, valueToIndex, _, err := mysqlSpecialTypeFuncNames(storageType)
	if err != nil {
		return nil, err
	}
	orderKey, err := BindFuncExprImplByPlanExpr(ctx, valueToIndex, []*plan.Expr{
		makePlan2StringConstExprWithType(storageType.Enumvalues),
		DeepCopyExpr(displayExpr),
	})
	if err != nil {
		return nil, err
	}
	orderKey.Typ.NotNullable = displayExpr.Typ.NotNullable
	orderKey.Typ.Enumvalues = storageType.Enumvalues
	return orderKey, nil
}

func funcCastForGeometryType(ctx context.Context, expr *Expr, targetType Type) (*Expr, error) {
	if !isGeometryPlanType(&targetType) {
		return expr, nil
	}
	targetType.NotNullable = expr.Typ.NotNullable
	if types.T(expr.Typ.Id) == types.T_any || isNullLiteralExpr(expr) {
		expr.Typ = targetType
		return expr, nil
	}

	// SRID is enforced here at bind time, from the types (the WKB payload does
	// not carry an SRID). A SRID-constrained column requires the value to carry
	// the same SRID; an unconstrained column (Width 0) accepts any SRID.
	if columnSRID, columnDefined := geometrySRIDValue(&targetType); columnDefined &&
		!geometryExprHasDeferredSRID(expr) && !geometrySRIDSourceIsNull(ctx, expr) {
		valueSRID, _ := geometrySRIDValue(&expr.Typ)
		if valueSRID != columnSRID {
			return nil, moerr.NewInvalidInputf(ctx,
				"The SRID of the geometry does not match the SRID of the column. The SRID of the geometry is %d, but the SRID of the column is %d.",
				valueSRID, columnSRID)
		}
	}

	if isGeometryPlanType(&expr.Typ) && expr.Typ.Id == targetType.Id &&
		expr.Typ.Scale == targetType.Scale && expr.Typ.Width == targetType.Width {
		expr.Typ = targetType
		return expr, nil
	}

	// The runtime cast_geometry_to_subtype validates the value's subtype and
	// normalizes the stored bytes to WKB. It needs the column subtype name and,
	// for a GEOMETRY32 column, a "32:" prefix so the bytes are written as
	// float32-coordinate WKB.
	targetMetadata := geometrySubtypeName(&targetType)
	if types.T(targetType.Id) == types.T_geometry32 {
		targetMetadata = "32:" + targetMetadata
	}
	args := make([]*Expr, 2)
	binder := NewDefaultBinder(ctx, nil, nil, targetType, nil)
	targetSubtypeExpr, err := binder.BindExpr(tree.NewNumVal(targetMetadata, targetMetadata, false, tree.P_char), 0, false)
	if err != nil {
		return nil, err
	}
	args[0] = targetSubtypeExpr
	args[1] = expr

	castedExpr, err := BindFuncExprImplByPlanExpr(ctx, moGeometryCastToSubtypeFun, args)
	if err != nil {
		return nil, err
	}
	castedExpr.Typ = targetType
	return castedExpr, nil
}

// validateGeometryAssignmentSRID rechecks a preserved DML assignment cast
// after execute-time specialization. The write root is intentionally kept
// stable for SQL-mode/physical-layout semantics, but its source geometry's
// SRID is value-dependent and must still agree with a constrained target.
func validateGeometryAssignmentSRID(ctx context.Context, expr *Expr, targetType Type) error {
	if !isGeometryPlanType(&targetType) {
		return nil
	}
	columnSRID, columnDefined := geometrySRIDValue(&targetType)
	if !columnDefined || expr == nil {
		return nil
	}
	source := expr
	if fn := expr.GetF(); fn != nil && fn.Func != nil &&
		strings.EqualFold(fn.Func.GetObjName(), moGeometryCastToSubtypeFun) && len(fn.Args) >= 2 {
		source = fn.Args[len(fn.Args)-1]
	}
	if source == nil || geometrySRIDSourceIsNull(ctx, source) || !isGeometryPlanType(&source.Typ) {
		return nil
	}
	valueSRID, _ := geometrySRIDValue(&source.Typ)
	if valueSRID != columnSRID {
		return moerr.NewInvalidInputf(ctx,
			"The SRID of the geometry does not match the SRID of the column. The SRID of the geometry is %d, but the SRID of the column is %d.",
			valueSRID, columnSRID)
	}
	return nil
}

func funcCastForTypedArrayType(ctx context.Context, expr *Expr, targetType Type) (*Expr, error) {
	if !isTypedArrayPlanType(&targetType) {
		return expr, nil
	}
	targetType.NotNullable = expr.Typ.NotNullable
	mediumIntArray := typedArrayTypeHasMediumInt(&targetType)
	if isNullLiteralExpr(expr) || (types.T(expr.Typ.Id) == types.T_any && !mediumIntArray) {
		expr.Typ = targetType
		return expr, nil
	}
	if isTypedArrayPlanType(&expr.Typ) && expr.Typ.GetEnumvalues() == targetType.GetEnumvalues() && !mediumIntArray {
		expr.Typ = targetType
		return expr, nil
	}

	jsonType := plan.Type{Id: int32(types.T_json), NotNullable: expr.Typ.NotNullable}
	var jsonExpr *Expr
	if types.T(expr.Typ.Id) == types.T_json || types.T(expr.Typ.Id) == types.T_any {
		jsonExpr = DeepCopyExpr(expr)
		jsonExpr.Typ = jsonType
	} else {
		var err error
		jsonExpr, err = forceCastExpr(ctx, expr, jsonType)
		if err != nil {
			return nil, err
		}
	}

	args := make([]*Expr, 2)
	binder := NewDefaultBinder(ctx, nil, nil, targetType, nil)
	targetArrayTypeExpr, err := binder.BindExpr(tree.NewNumVal(targetType.Enumvalues, targetType.Enumvalues, false, tree.P_char), 0, false)
	if err != nil {
		return nil, err
	}
	args[0] = targetArrayTypeExpr
	args[1] = jsonExpr

	castedExpr, err := BindFuncExprImplByPlanExpr(ctx, moJsonCastToArrayFun, args)
	if err != nil {
		return nil, err
	}
	castedExpr.Typ = targetType
	return castedExpr, nil
}

func isNullLiteralExpr(expr *Expr) bool {
	if expr == nil {
		return false
	}
	lit, ok := expr.Expr.(*plan.Expr_Lit)
	return ok && lit.Lit != nil && lit.Lit.Isnull
}

// A bare NULL is represented by the binder's legacy T_text placeholder.
// Explicitly typed NULL expressions must keep participating in type merging.
func isPureNullLiteralExpr(expr *Expr) bool {
	return isNullLiteralExpr(expr) &&
		types.T(expr.Typ.Id) == types.T_text && expr.Typ.Charset == uint32(types.CharsetLegacy)
}
