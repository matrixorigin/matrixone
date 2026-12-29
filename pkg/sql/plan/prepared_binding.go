// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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
	"regexp"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	planfunction "github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/rule"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// A binding fixes a parser ordinal's execution slot and SQL source domain.
// Ordinary parameters remain references throughout reusable planning.
type PreparedSourceBinding struct {
	Position     int32
	Type         types.Type
	NumericType  types.Type
	BitCountType types.Type
}

type preparedSourceBindingsKey struct{}
type preparedUserVariableBindingsKey struct{}

type preparedUserVariableBinding struct {
	typ          Type
	stringDomain uint32
}

// WithPreparedUserVariableBindings retains PREPARE-time user-variable types
// and row domains while execution-time parameter binding replans the statement.
func WithPreparedUserVariableBindings(ctx context.Context, prepared *Plan) context.Context {
	if prepared == nil {
		return ctx
	}
	bindings := make(map[string]preparedUserVariableBinding)
	var visit func(*Expr) error
	visit = func(expr *Expr) error {
		if v := expr.GetV(); v != nil && !v.System {
			bindings[strings.ToLower(v.Name)] = preparedUserVariableBinding{
				typ: expr.Typ, stringDomain: v.BoundStringDomain,
			}
		}
		if source := stringDomainWitness(expr); source != nil {
			return plan.VisitExprTree(source, visit)
		}
		return nil
	}
	_ = plan.VisitExpressionsInOwner(prepared, func(root *Expr) error {
		return plan.VisitExprTree(root, visit)
	})
	if len(bindings) == 0 {
		return ctx
	}
	return context.WithValue(ctx, preparedUserVariableBindingsKey{}, bindings)
}

func preparedUserVariable(ctx context.Context, name string) (preparedUserVariableBinding, bool) {
	if ctx == nil {
		return preparedUserVariableBinding{}, false
	}
	bindings, _ := ctx.Value(preparedUserVariableBindingsKey{}).(map[string]preparedUserVariableBinding)
	binding, ok := bindings[strings.ToLower(name)]
	return binding, ok
}

// Values are visible only during this binding. Consumers which require a
// value to determine schema/configuration mark the result value-dependent;
// such a plan must not enter the type-only cache.
type preparedSourceBindingState struct {
	temporalTypes        *PreparedTemporalTypes
	temporalTypesDirty   bool
	fieldReturnSources   map[*Expr]preparedFieldReturnSource
	fieldTypes           *preparedFieldTypeBinding
	bindings             []PreparedSourceBinding
	values               []any
	valueDependent       bool
	selectStatement      bool
	diagnosticCandidates []*Expr
	decimalFloatProofs   []PreparedDecimalFloatProof
	rangeProofs          []PreparedRangeProof
	diagnosticFree       bool
}

func withPreparedSourceBindings(ctx context.Context, bindings []PreparedSourceBinding, values ...[]any) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	bindings = append([]PreparedSourceBinding(nil), bindings...)
	state := &preparedSourceBindingState{bindings: bindings, diagnosticFree: true}
	state.temporalTypes, _ = ctx.Value(preparedTemporalTypesKey{}).(*PreparedTemporalTypes)
	if len(values) > 0 {
		state.values = values[0]
	}
	return context.WithValue(ctx, preparedSourceBindingsKey{}, state)
}

// WithPreparedExecutionBindings exposes one execution's prepared source
// bindings and current values to a frontend-owned statement evaluator whose
// binder binds directly from the stored AST. Only an EXECUTE installation
// supplies bindings, so ordinary statements keep the binder's marker gate;
// the bindings carry the explicit bound slot count, and markers outside it
// fail cleanly in the binder's ordinal check.
func WithPreparedExecutionBindings(ctx context.Context, bindings []PreparedSourceBinding, values []any) context.Context {
	return withPreparedSourceBindings(ctx, bindings, values)
}

func preparedBindingState(ctx context.Context) *preparedSourceBindingState {
	if ctx == nil {
		return nil
	}
	state, _ := ctx.Value(preparedSourceBindingsKey{}).(*preparedSourceBindingState)
	return state
}

// A consumer that asks for exact numeric spelling can choose different
// overloads for values with the same source type, including failed parses.
func preparedExactNumericStringType(ctx context.Context, ordinal int) (types.Type, bool) {
	state := preparedBindingState(ctx)
	if state == nil || ordinal < 0 || ordinal >= len(state.values) {
		return types.Type{}, false
	}
	value := state.values[ordinal]
	if param, ok := AsParamValue(value); ok {
		value = param.Value
	}
	spelling, ok := value.(string)
	if !ok {
		return types.Type{}, false
	}
	state.valueDependent = true
	if !PreparedNumericStringIsComplete(spelling) {
		return types.Type{}, false
	}
	return PreparedRuntimeTypeFromString(spelling)
}

// preparedStringIsNull reports whether the value at ordinal is NULL. Like the
// lexical type above, the answer depends on the value and not only on its type.
func preparedStringIsNull(ctx context.Context, ordinal int) bool {
	state := preparedBindingState(ctx)
	if state == nil || ordinal < 0 || ordinal >= len(state.values) {
		return false
	}
	state.valueDependent = true
	value := state.values[ordinal]
	if param, ok := AsParamValue(value); ok {
		value = param.Value
	}
	return value == nil
}

func preparedSourceBindings(ctx context.Context) []PreparedSourceBinding {
	if state := preparedBindingState(ctx); state != nil {
		return state.bindings
	}
	return nil
}

func preparedConfigurationValue(ctx context.Context, expr *Expr) (any, bool) {
	value, ok := preparedConfigurationStoredValue(ctx, expr)
	if param, isParam := AsParamValue(value); isParam {
		return param.Value, ok
	}
	return value, ok
}

// preparedConfigurationStoredValue is preparedConfigurationValue without
// unwrapping the stored ParamValue, for consumers that need its provenance.
func preparedConfigurationStoredValue(ctx context.Context, expr *Expr) (any, bool) {
	state := preparedBindingState(ctx)
	if state == nil || expr == nil || expr.GetP() == nil {
		return nil, false
	}
	position := expr.GetP().Pos
	if position < 0 || int(position) >= len(state.values) {
		return nil, false
	}
	state.valueDependent = true
	return state.values[position], true
}

// preparedProtocolTextValue returns the value a validator written for the
// COM_STMT text transport reads. A COM_STMT TINY 0/1 is decoded to a Boolean
// and a FLOAT/DOUBLE to a float; such a validator reads them as the text the
// wire carried (1, 0, 1.5, ...). A DECIMAL is kept as its canonical lexeme,
// which spells 10 as 1e1; one without a visible fraction is read as its
// integer digits. SQL EXECUTE values and every other type are returned
// unchanged.
func preparedProtocolTextValue(stored any) any {
	param, ok := AsParamValue(stored)
	if !ok {
		return stored
	}
	if param.IsBinaryProtocol {
		switch value := param.Value.(type) {
		case bool, float32, float64:
			return preparedNumericValueSpelling(param.Value)
		case string:
			if param.HasDirectResultType && param.DirectResultType.Oid.IsDecimal() &&
				param.DirectResultType.Scale == 0 {
				return preparedDecimalIntegerSpelling(value)
			}
		}
	}
	return param.Value
}

// preparedDecimalIntegerSpelling spells a canonical DECIMAL lexeme of an
// integer (digits, optionally followed by e and a non-negative exponent) as
// plain digits: 1e1 is 10. A lexeme of more than 20 digits exceeds every
// integer domain and, like anything that is not such a lexeme, is returned
// unchanged, so the caller's integer parse rejects it.
func preparedDecimalIntegerSpelling(canonical string) string {
	digits, exponent, found := strings.Cut(canonical, "e")
	if !found {
		return canonical
	}
	zeros, err := strconv.Atoi(exponent)
	if err != nil || zeros < 0 || len(strings.TrimPrefix(digits, "-"))+zeros > 20 {
		return canonical
	}
	return digits + strings.Repeat("0", zeros)
}

func preparedBoundDoubleValue(ctx context.Context, expr *Expr) (float64, bool) {
	raw, present := preparedConfigurationValue(ctx, expr)
	if !present {
		return 0, false
	}
	switch value := raw.(type) {
	case float64:
		return value, true
	case string:
		parsed, err := strconv.ParseFloat(value, 64)
		return parsed, err == nil
	default:
		return 0, false
	}
}

// preparedNumericValueSpelling spells a parameter value as the numeric text
// a witness or proof parses. A Boolean is TINYINT(1) in MySQL, so it spells as
// 1 or 0, the text a COM_STMT TINY 0/1 carries on the wire.
func preparedNumericValueSpelling(value any) string {
	switch value := value.(type) {
	case []byte:
		return string(value)
	case bool:
		if value {
			return "1"
		}
		return "0"
	}
	return fmt.Sprint(value)
}

func preparedSourceBindingAt(ctx context.Context, ordinal int) (PreparedSourceBinding, error) {
	bindings := preparedSourceBindings(ctx)
	if ordinal <= 0 || ordinal > len(bindings) {
		return PreparedSourceBinding{}, moerr.NewInternalErrorf(ctx,
			"prepared parameter ordinal %d has no source binding", ordinal)
	}
	return bindings[ordinal-1], nil
}

func bindPreparedSource(ctx context.Context, ordinal int) (*Expr, error) {
	binding, err := preparedSourceBindingAt(ctx, ordinal)
	if err != nil {
		return nil, err
	}
	// Keep the parameter executable even when this execution supplies NULL.
	// Consumers choose a concrete domain; relational materialization handles
	// the remaining domainless projection at its own boundary.
	return &Expr{
		Typ:  makePlan2Type(&binding.Type),
		Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: binding.Position}},
	}, nil
}

func integerDomainFits(source, target types.T) bool {
	if !source.IsInteger() || !target.IsInteger() {
		return false
	}
	if source.IsUnsignedInt() == target.IsUnsignedInt() {
		return source.TypeLen() <= target.TypeLen()
	}
	return source.IsUnsignedInt() && !target.IsUnsignedInt() && source.TypeLen() < target.TypeLen()
}

// Only an injective integer cast chain can reuse the marker's exact spelling.
// Keep the chain executable: an explicit cast still owns its SQL semantics.
func preparedDecimalIntegerParam(peer *Expr) *Expr {
	if peer == nil || !types.T(peer.Typ.Id).IsInteger() {
		return nil
	}
	for peer.GetP() == nil {
		fn := peer.GetF()
		if fn == nil || fn.Func == nil || fn.Func.ObjName != "cast" || len(fn.Args) != 2 ||
			fn.Args[0] == nil || fn.Args[1] == nil || fn.Args[1].GetT() == nil ||
			fn.Args[1].Typ.Id != peer.Typ.Id {
			return nil
		}
		id, overload := planfunction.DecodeOverloadID(fn.Func.Obj)
		if id != planfunction.CAST || overload > 1 ||
			!integerDomainFits(types.T(fn.Args[0].Typ.Id), types.T(peer.Typ.Id)) {
			return nil
		}
		peer = fn.Args[0]
	}
	return peer
}

// Integer peers share one exact DECIMAL admission before overload resolution.
// Lists and ranges publish their conversion guards only after every peer fits;
// a failed attempt retains the original predicate and its value dependency.
func bindPreparedDecimalIntegerArguments(ctx context.Context, name string, args []*Expr) ([]*Expr, bool, error) {
	state := preparedBindingState(ctx)
	if state == nil || !state.selectStatement {
		return args, false, nil
	}
	side := 0
	var peers []*Expr
	switch {
	case isDecimalComparisonOperator(name) && len(args) == 2:
		if args[0] == nil || args[0].GetCol() == nil || !types.T(args[0].Typ.Id).IsDecimal() {
			side = 1
		}
		peers = []*Expr{args[1-side]}
	case (name == "in" || name == "not_in") && len(args) == 2 && args[1].GetList() != nil:
		peers = args[1].GetList().List
	case name == "between" && len(args) == 3:
		peers = args[1:]
	default:
		return args, false, nil
	}
	column := args[side]
	if column == nil || column.GetCol() == nil || !types.T(column.Typ.Id).IsDecimal() || len(peers) == 0 {
		return args, false, nil
	}
	sources := make([]*Expr, len(peers))
	hasParam := false
	for i, peer := range peers {
		if peer == nil || !types.T(peer.Typ.Id).IsInteger() {
			return args, false, nil
		}
		if peer.GetLit() != nil && staticIntegerComparisonPeer(peer) {
			continue
		}
		source := preparedDecimalIntegerParam(peer)
		if source == nil {
			return args, false, nil
		}
		binding, ok := state.bindingForPosition(source.GetP().Pos)
		if !ok || binding.Type.Oid != types.T(source.Typ.Id) || !binding.Type.Oid.IsInteger() {
			return args, false, nil
		}
		sources[i], hasParam = source, true
	}
	if !hasParam {
		return args, false, nil
	}
	wasValueDependent := state.valueDependent
	converted := make([]*Expr, len(peers))
	guards := make([]*Expr, 0, len(peers))
	for i, peer := range peers {
		source := sources[i]
		if source == nil {
			digits, exact := decimalIntegerWidth(peer, makeTypeByPlan2Expr(peer))
			if !exact || digits > column.Typ.Width-column.Typ.Scale {
				return args, false, nil
			}
		} else {
			value, present := preparedConfigurationValue(ctx, source)
			if !present || value == nil {
				return args, false, nil
			}
			witness, exact, err := makePlan2ExactDecimalStringExprWithType(ctx, preparedNumericValueSpelling(value))
			if err != nil {
				return nil, false, err
			}
			if !exact {
				return args, false, nil
			}
			target, fits := mergeExactDecimalComparisonType(column.Typ, witness.Typ)
			if !fits || !sameDecimalComparisonType(target, column.Typ) {
				return args, false, nil
			}
			// Integer-to-DECIMAL execution does not check declared precision.
			// The original spelling is equivalent only under the chain proof.
			transport := DeepCopyExpr(source)
			transport.Typ = makeSimplePlan2Type(types.T_text)
			guard, err := makePlan2CastExpr(ctx, transport, column.Typ)
			if err != nil {
				return nil, false, err
			}
			guards = append(guards, guard)
		}
		var err error
		converted[i], err = makePlan2CastExpr(ctx, DeepCopyExpr(peer), column.Typ)
		if err != nil {
			return nil, false, err
		}
	}
	result := append([]*Expr(nil), args...)
	switch {
	case name == "in" || name == "not_in":
		result[1] = DeepCopyExpr(args[1])
		result[1].Typ = column.Typ
		result[1].GetList().List = converted
	case name == "between":
		copy(result[1:], converted)
	default:
		result[1-side] = converted[0]
	}
	state.diagnosticCandidates = append(state.diagnosticCandidates, guards...)
	state.valueDependent = wasValueDependent
	return result, true, nil
}

// Direct signed integer consumers share this admission. Keep the full cast
// before rewrites can remove the consumer; the existing per-EXECUTE diagnostic
// probe guards reuse while the executable expression retains its ParamRef.
func bindPreparedIntegerValue(ctx context.Context, column, source *Expr) (*Expr, bool, error) {
	state := preparedBindingState(ctx)
	if state == nil || column.GetCol() == nil || source.GetP() == nil {
		return source, false, nil
	}
	target := types.T(column.Typ.Id)
	// A signed source remains a signed marker here. Reject unsupported domains
	// before the linear lookup; the binding still owns positive admission.
	if !types.T(source.Typ.Id).IsSignedInt() || !target.IsSignedInt() || target.TypeLen() > 4 {
		return source, false, nil
	}
	binding, ok := state.bindingForPosition(source.GetP().Pos)
	if !ok || !binding.Type.Oid.IsSignedInt() || binding.Type.Oid.TypeLen() <= target.TypeLen() {
		return source, false, nil
	}
	wasValueDependent := state.valueDependent
	value, present := preparedConfigurationValue(ctx, source)
	if !present || value == nil {
		return source, false, nil
	}
	_, exact, err := preparedComparisonExactIntegerExpr(ctx, preparedNumericValueSpelling(value), column.Typ)
	if err != nil || !exact {
		// Unsafe fallbacks must not replace a valid cached narrowing plan.
		return source, false, err
	}
	converted, err := makePlan2CastExpr(ctx, source, column.Typ)
	if err != nil {
		return nil, false, err
	}
	state.diagnosticCandidates = append(state.diagnosticCandidates, DeepCopyExpr(converted))
	state.valueDependent = wasValueDependent
	// A decoded binary signed integer that fits the target has identical
	// text→source→target and text→target results. Lower only this consumer's
	// copy to one transport conversion; retain the original full guard above,
	// source marker, sibling consumers and source-domain cache key.
	if binding.Type.Oid == types.T(source.Typ.Id) {
		if value, ok := AsParamValue(state.values[source.GetP().Pos]); ok &&
			value.IsBinaryProtocol && !value.IsBin && !value.IsBinaryString &&
			ParamValueKind(value) == types.StringConversionInteger {
			narrowed := DeepCopyExpr(source)
			narrowed.Typ = converted.Typ
			return narrowed, true, nil
		}
	}
	return converted, true, nil
}

// A closed range is published only after both bounds preserve the column's
// domain. A failed bound discards this attempt's guards and leaves the original
// expression for normal comparison binding; its value dependency stays live.
func bindPreparedIntegerBetween(ctx context.Context, args []*Expr) ([]*Expr, bool, error) {
	state := preparedBindingState(ctx)
	if state == nil || !state.selectStatement || len(args) != 3 || args[0] == nil || args[0].GetCol() == nil {
		return args, false, nil
	}
	column := args[0]
	target := types.T(column.Typ.Id)
	if !target.IsSignedInt() || target.TypeLen() > 4 {
		return args, false, nil
	}
	// Reject derived/mixed domains before inspecting any current values.
	for _, source := range args[1:] {
		if source == nil || !types.T(source.Typ.Id).IsSignedInt() || (source.GetP() == nil && source.GetLit() == nil) {
			return args, false, nil
		}
		if param := source.GetP(); param != nil {
			binding, ok := state.bindingForPosition(param.Pos)
			if !ok || binding.Type.Oid != types.T(source.Typ.Id) {
				return args, false, nil
			}
		}
	}
	guardCount, wasValueDependent := len(state.diagnosticCandidates), state.valueDependent
	published := false
	defer func() {
		if !published {
			if len(state.diagnosticCandidates) > guardCount {
				state.valueDependent = true
				clear(state.diagnosticCandidates[guardCount:])
			}
			state.diagnosticCandidates = state.diagnosticCandidates[:guardCount]
		}
	}()
	converted := append([]*Expr(nil), args...)
	for i, source := range args[1:] {
		var err error
		if integerDomainFits(types.T(source.Typ.Id), target) || source.GetLit() != nil &&
			checkNoNeedCast(ctx, makeTypeByPlan2Expr(source), makeTypeByPlan2Expr(column), source) {
			converted[i+1], err = makePlan2CastExpr(ctx, source, column.Typ)
		} else {
			var admitted bool
			converted[i+1], admitted, err = bindPreparedIntegerValue(ctx, column, source)
			if !admitted || err != nil {
				return args, false, err
			}
		}
		if err != nil {
			return args, false, err
		}
	}
	state.valueDependent = wasValueDependent
	published = true
	return converted, true, nil
}

// Capture before relational rewrites can remove or duplicate a predicate.
// Each builder owns its proof: a safe child must not authorize an unprobed
// parent. Only immutable expression copies escape into the eventual cache.
func (builder *QueryBuilder) bindPreparedPredicateDiagnostics() error {
	state := preparedBindingState(builder.GetContext())
	if state == nil || state.values == nil || builder.preparedBindingProof != nil {
		return nil
	}
	p := &Plan{Plan: &plan.Plan_Query{Query: builder.qry}}
	if state.selectStatement {
		for _, node := range builder.qry.Nodes {
			if node == nil {
				continue
			}
			for _, exprs := range [][]*Expr{node.OnList, node.FilterList, node.BlockFilterList} {
				for _, expr := range exprs {
					if err := specializePreparedTemporalDecimalCasts(builder.compCtx.GetProcess(), state, expr); err != nil {
						return err
					}
				}
			}
		}
	}
	candidates := PreparedPlanDiagnosticCandidates(p)
	for i, expr := range candidates {
		candidates[i] = DeepCopyExpr(expr)
	}
	safe, err := ProbePreparedDiagnosticCandidates(builder.compCtx.GetProcess(), candidates)
	if err != nil {
		return err
	}
	builder.preparedBindingProof = &safe
	state.diagnosticFree = state.diagnosticFree && safe
	state.diagnosticCandidates = append(state.diagnosticCandidates, candidates...)
	if safe && state.selectStatement {
		for _, node := range builder.qry.Nodes {
			for _, filter := range node.GetFilterList() {
				if err := specializePreparedDatetimeRange(builder.compCtx.GetProcess(), state, filter); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// A text-to-DATETIME cast normally cannot be copied into block filters:
// evaluating it there could publish a second warning. After the predicate
// proof, specialize only direct bounds, using the actual cast and its scale.
func specializePreparedDatetimeRange(proc *process.Process, state *preparedSourceBindingState, expr *Expr) error {
	fn := expr.GetF()
	if !hasNonNilFunctionArgs(fn, 2) {
		return nil
	}
	id, _ := planfunction.DecodeOverloadID(fn.Func.Obj)
	switch id {
	case planfunction.GREAT_THAN, planfunction.GREAT_EQUAL, planfunction.LESS_THAN, planfunction.LESS_EQUAL:
	default:
		return nil
	}
	col, bound := fn.Args[0], fn.Args[1]
	if col.GetCol() == nil {
		col, bound = bound, col
	}
	if col.GetCol() == nil || types.T(col.Typ.Id) != types.T_datetime ||
		types.T(bound.Typ.Id) != types.T_datetime || !planfunction.IsTemporalTextDiagnosticCall(bound) {
		return nil
	}
	param := bound.GetF().Args[0].GetP()
	if param == nil || param.Pos < 0 || int(param.Pos) >= len(state.values) ||
		proc == nil || proc.Base == nil || proc.GetPrepareParams() == nil || int(param.Pos) >= proc.GetPrepareParams().Length() {
		return nil
	}
	// A warning-free zero date keeps the cast. Caching that fallback by
	// type would skip specialization for a later valid range on this handle.
	state.valueDependent = true
	vec, free, warned, err := rule.EvaluateConstantExpression(proc, bound, batch.EmptyForConstFoldBatch)
	if free != nil {
		defer free()
	}
	if err != nil && !isStatementConversionError(err) {
		return err
	}
	if err != nil || warned || vec == nil || vec.Length() == 0 {
		return nil
	}
	lit := rule.GetConstantValue(vec, false, 0, rule.ExprStringSource(bound, proc))
	if lit != nil && !lit.Isnull && types.Datetime(lit.GetDatetimeval()) != types.ZeroDatetime {
		bound.Expr = &plan.Expr_Lit{Lit: lit}
	}
	return nil
}

// A silent DECIMAL child must not hide its temporal parent's statement warning.
// Specialize only these constant predicate operands, before owner selection.
// Both successful and refused probes make the plan value-dependent: every
// EXECUTE must bind again rather than reuse a proof for a different value.
func specializePreparedTemporalDecimalCasts(proc *process.Process, state *preparedSourceBindingState, expr *Expr) error {
	if expr == nil {
		return nil
	}
	if !planfunction.IsStatementConstantTemporalCall(expr) {
		if fn := expr.GetF(); fn != nil {
			for _, arg := range fn.Args {
				if err := specializePreparedTemporalDecimalCasts(proc, state, arg); err != nil {
					return err
				}
			}
		}
		if list := expr.GetList(); list != nil {
			for _, item := range list.List {
				if err := specializePreparedTemporalDecimalCasts(proc, state, item); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return plan.VisitExprTree(expr, func(child *Expr) error {
		if !planfunction.IsExplicitDecimalCast(child) || !planfunction.ContainsParameter(child) ||
			!planfunction.IsStatementConstantInput(child) {
			return nil
		}
		state.valueDependent = true
		if proc == nil || proc.Base == nil || proc.GetPrepareParams() == nil {
			return nil
		}
		complete := true
		_ = plan.VisitExprTree(child, func(input *Expr) error {
			if param := input.GetP(); param != nil && (param.Pos < 0 ||
				int(param.Pos) >= len(state.values) || int(param.Pos) >= proc.GetPrepareParams().Length()) {
				complete = false
			}
			return nil
		})
		if !complete {
			return nil
		}
		vec, free, warned, err := rule.EvaluateConstantExpression(proc, child, batch.EmptyForConstFoldBatch)
		if free != nil {
			defer free()
		}
		if err != nil {
			if isStatementConversionError(err) {
				return nil
			}
			return err
		}
		if warned || vec == nil || vec.Length() == 0 {
			return nil
		}
		literal := rule.GetConstantValue(vec, false, 0, rule.ExprStringSource(child, proc))
		if literal != nil {
			rule.PreserveFoldedDecimalLiteralSemantics(child, literal)
			child.Expr = &plan.Expr_Lit{Lit: literal}
		} else {
			constant, err := rule.MaterializeDecimal256Constant(proc, child, vec)
			if err != nil {
				return err
			}
			if constant != nil {
				child.Expr = &plan.Expr_Vec{Vec: constant}
			}
		}
		return nil
	})
}

func (builder *QueryBuilder) preparedParameterDiagnosticsFree() bool {
	if builder.preparedBindingProof != nil {
		return *builder.preparedBindingProof
	}
	return false
}

// Source types are known during EXECUTE, but the resulting plan can still be
// reused. Keep that lifetime separate from PREPARE's unresolved-type mode.
func (builder *QueryBuilder) isReusablePlan() bool {
	return builder.isPrepareStatement || preparedBindingState(builder.GetContext()) != nil
}

// SQL EXECUTE exposes a bare marker as TEXT, even when its source domain is
// numeric or BOOL for expressions that consume it. Apply that presentation
// only at the final result edge, including transparent derived projections;
// inner columns retain their semantic source types.
func presentPreparedSQLResults(ctx context.Context, query *plan.Query) {
	state := preparedBindingState(ctx)
	if state == nil || query == nil || query.StmtType != plan.Query_SELECT {
		return
	}
	// Steps also contains internal producers, including dependent programs.
	// Their output types belong to semantic consumers, not client presentation.
	output := query.MainOutputStep()
	if output < 0 || int(output) >= len(query.Steps) {
		return
	}
	step := query.Steps[output]
	if step < 0 || int(step) >= len(query.Nodes) {
		return
	}
	root := query.Nodes[step]
	if root == nil {
		return
	}
	textType := types.T_text.ToType()
	for i, expr := range root.ProjectList {
		if expr == nil || expr.Typ.Id == int32(types.T_text) {
			continue
		}
		pos, direct := preparedProjectedParamPosition(query, root, expr,
			make(map[preparedSetOperationNullKey]bool), false)
		if !direct || pos < 0 || int(pos) >= len(state.values) {
			continue
		}
		param, ok := AsParamValue(state.values[pos])
		if !ok || param.IsBinaryProtocol {
			continue
		}
		// SQL EXECUTE already transports the original spelling as TEXT.
		// Reuse that source for presentation instead of formatting a
		// semantic BOOL/DECIMAL value back into a different string.
		root.ProjectList[i] = &Expr{
			Typ:  makePlan2Type(&textType),
			Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: pos}},
		}
	}
}

// Consumer-specific conversions are selected before their parent's overload
// and before key construction. The witness can determine a conversion domain,
// but only the original parameter reference enters the executable expression.
func bindPreparedConsumerArguments(ctx context.Context, name string, args []*Expr) ([]*Expr, error) {
	state := preparedBindingState(ctx)
	if state == nil {
		return args, nil
	}
	name = strings.ToLower(name)
	if converted, admitted, err := bindPreparedDecimalFloatArguments(ctx, name, args); err != nil {
		return nil, err
	} else if admitted {
		return converted, nil
	}
	if converted, admitted, err := bindPreparedDecimalIntegerArguments(ctx, name, args); err != nil {
		return nil, err
	} else if admitted {
		return converted, nil
	}
	if name == "between" {
		converted, admitted, err := bindPreparedIntegerBetween(ctx, args)
		if err != nil {
			return nil, err
		}
		if admitted {
			// This whole native range already owns its conversion and guards.
			// Generic numeric witnesses must not replace its consumer domain.
			return converted, nil
		}
	}
	args = append([]*Expr(nil), args...)
	// an IN list on a bf16/float16/float8/float4 operand expands to one comparison per item,
	// each binding its own marker; the list keeps the narrowed items
	lowPrecisionList := false
	for i, source := range args {
		if source == nil {
			continue
		}
		if source.GetP() == nil {
			if list := source.GetList(); list != nil && i == 1 && args[0] != nil &&
				(name == "in" || name == "not_in") {
				lowPrecisionList = types.T(args[0].Typ.Id).IsLowPrecisionFloat()
				var items []*Expr
				for j, item := range list.List {
					converted, narrowed, err := narrowPreparedLowPrecisionOperand(ctx, state, item, args[0])
					if err != nil {
						return nil, err
					}
					if !narrowed {
						continue
					}
					if items == nil {
						items = append([]*Expr(nil), list.List...)
					}
					items[j] = converted
				}
				if items != nil {
					copied := *source
					copied.Expr = &plan.Expr_List{List: &plan.ExprList{List: items}}
					args[i] = &copied
					continue
				}
			}
			if len(args) == 1 && types.T(source.Typ.Id).IsMySQLString() &&
				(name == "sum" || name == "avg" || name == "abs" || name == "sign" || name == "sleep") {
				// The source may be a projected marker, scalar subquery, or
				// ordinary string. These numeric consumers use the same text
				// conversion as a direct prepared marker.
				var err error
				args[i], err = makePlan2CastExpr(ctx, source, makeSimplePlan2Type(types.T_float64))
				if err != nil {
					return nil, err
				}
			}
			continue
		}
		binding, ok := state.bindingForPosition(source.GetP().Pos)
		if !ok {
			continue
		}
		if name == "member of" && i == 0 &&
			(binding.Type.Oid.IsArrayRelate() || binding.Type.Oid == types.T_bit) {
			// MEMBER OF rejects SQL arrays. A protocol BIT parameter carries no
			// width, so its JSON value would be ambiguous: reject it too.
			return nil, moerr.NewInvalidTypeForJSON(ctx, 1, "member of")
		}
		if len(args) == 2 && isPreparedNumericComparisonContext(name) &&
			args[1-i] != nil && args[1-i].Typ.Id == int32(types.T_float32) &&
			binding.Type.IsNumeric() && int(source.GetP().Pos) < len(state.values) {
			if param, ok := AsParamValue(state.values[source.GetP().Pos]); ok && !param.IsBinaryProtocol {
				// A SQL PREPARE marker compared directly with FLOAT inherits
				// that column's storage precision. Comparing DECIMAL transport
				// against FLOAT via DOUBLE would miss the stored rounded value.
				converted, castErr := makePlan2CastExpr(ctx, source, args[1-i].Typ)
				if castErr != nil {
					return nil, castErr
				}
				args[i] = converted
				continue
			}
		}
		if len(args) == 2 && isPreparedNumericComparisonContext(name) && args[1-i] != nil {
			converted, narrowed, castErr := narrowPreparedLowPrecisionOperand(ctx, state, source, args[1-i])
			if castErr != nil {
				return nil, castErr
			}
			if narrowed {
				args[i] = converted
				continue
			}
		}
		if len(args) == 2 && state.selectStatement && isPreparedNumericComparisonContext(name) &&
			binding.Type.Oid == types.T_float64 && args[1-i] != nil && args[1-i].GetCol() != nil &&
			types.T(args[1-i].Typ.Id).IsDecimal() {
			if value, ok := preparedBoundDoubleValue(ctx, source); ok &&
				decimalFloatComparisonHasUniqueValue(value, makeTypeByPlan2Expr(args[1-i])) {
				converted, castErr := makePlan2CastExpr(ctx, source, args[1-i].Typ)
				if castErr != nil {
					return nil, castErr
				}
				args[i] = converted
				continue
			}
		}
		// These signed domains share the same guarded conversion in SELECT,
		// DML and IN. On a guard miss, keep the original wide comparison and
		// its dependency instead of retrying the same value proof below.
		guardedIntegerKey := len(args) == 2 && args[1-i] != nil && args[1-i].GetCol() != nil &&
			binding.Type.Oid.IsSignedInt() && types.T(source.Typ.Id).IsSignedInt() &&
			types.T(args[1-i].Typ.Id).IsSignedInt() && types.T(args[1-i].Typ.Id).TypeLen() <= 4 &&
			binding.Type.Oid.TypeLen() > types.T(args[1-i].Typ.Id).TypeLen()
		if guardedIntegerKey && isPreparedNumericComparisonContext(name) {
			converted, _, err := bindPreparedIntegerValue(ctx, args[1-i], source)
			if err != nil {
				return nil, err
			}
			args[i] = converted
			continue
		}
		if len(args) == 2 && isPreparedNumericComparisonContext(name) && args[1-i] != nil &&
			(types.T(args[1-i].Typ.Id).IsInteger() || args[1-i].Typ.Id == int32(types.T_bit)) &&
			(binding.Type.Oid.IsMySQLString() ||
				(binding.Type.Oid.IsFloat() && types.T(args[1-i].Typ.Id).IsSignedInt()) ||
				(state.selectStatement && binding.Type.Oid.IsInteger() &&
					(binding.Type.Oid.TypeLen() > types.T(args[1-i].Typ.Id).TypeLen() ||
						binding.Type.Oid.IsSignedInt() != types.T(args[1-i].Typ.Id).IsSignedInt()))) {
			// A proven integral value can compare in the peer's integer domain
			// without casting the indexed column to a wider domain.
			// Other source domains retain their existing value dependency.
			if value, present := preparedConfigurationValue(ctx, source); present && value != nil {
				spelling := preparedNumericValueSpelling(value)
				_, exact, proofErr := preparedComparisonExactIntegerExpr(ctx, spelling, args[1-i].Typ)
				if proofErr != nil {
					return nil, proofErr
				}
				if binding.Type.Oid.IsInteger() || binding.Type.Oid.IsFloat() {
					// Some mixed integer comparisons enter an approximate domain.
					// Keep the existing comparison at values
					// whose adjacent integers may collide in DOUBLE.
					normalized, _ := planfunction.NormalizeExactIntegerString(spelling)
					integer, err := strconv.ParseInt(normalized, 10, 54)
					exact = exact && err == nil && integer >= -(1<<53)+1 && integer <= (1<<53)-1
				}
				if exact {
					target := args[1-i].Typ
					if target.Id == int32(types.T_bit) {
						// BIT stores an unsigned integer; a direct string→BIT cast
						// would interpret the source bytes instead of its numeric text.
						unsigned := types.T_uint64.ToType()
						target = makePlan2Type(&unsigned)
					}
					converted := source
					var castErr error
					if binding.Type.Oid.IsMySQLString() {
						// Decimal/scientific text needs an exact intermediate parser;
						// direct string→integer casts reject those spellings.
						decimalType := types.New(types.T_decimal128, 38, 0)
						converted, castErr = makePlan2CastExpr(ctx, source, makePlan2Type(&decimalType))
						if castErr != nil {
							return nil, castErr
						}
					}
					converted, castErr = makePlan2CastExpr(ctx, converted, target)
					if castErr != nil {
						return nil, castErr
					}
					args[i] = converted
					continue
				}
			}
		}
		if len(args) == 2 && isPreparedNumericComparisonContext(name) &&
			binding.Type.Oid.IsMySQLString() && args[1-i] != nil {
			peer := types.T(args[1-i].Typ.Id)
			if peer.IsInteger() || peer.IsFloat() {
				// A text marker compared with a numeric peer keeps its text
				// source identity, but comparison uses a fractional domain.
				// Scope this conversion to prepared parameters; ordinary SQL
				// comparisons retain their established coercion contract.
				var castErr error
				args[i], castErr = makePlan2CastExpr(ctx, source,
					makeSimplePlan2Type(types.T_float64))
				if castErr != nil {
					return nil, castErr
				}
				continue
			}
		}
		if len(args) == 2 && isPreparedNumericComparisonContext(name) &&
			binding.Type.IsNumeric() && args[1-i] != nil &&
			types.T(args[1-i].Typ.Id).IsMySQLString() {
			// A numeric marker compared with a text expression uses MySQL's
			// numeric comparison domain. Bind both operands here, where the
			// parameter source is known, instead of changing plain SQL casts.
			var castErr error
			args[i], castErr = makePlan2CastExpr(ctx, source,
				makeSimplePlan2Type(types.T_float64))
			if castErr != nil {
				return nil, castErr
			}
			args[1-i], castErr = makePlan2CastExpr(ctx, args[1-i],
				makeSimplePlan2Type(types.T_float64))
			if castErr != nil {
				return nil, castErr
			}
			continue
		}
		var target types.Type
		switch {
		case name == "bit_count" && len(args) == 1:
			target = binding.BitCountType
			if target.Oid == types.T_any && (binding.Type.Oid.IsMySQLString() || binding.Type.Oid == types.T_any) {
				target = types.T_varbinary.ToType()
			}
		case name == "ntile" && len(args) == 1 &&
			(binding.Type.Oid == types.T_any || binding.Type.Oid.IsMySQLString()):
			// Rebinding must retain NTILE's prepared integer consumer for
			// numeric text, without changing the marker's source domain.
			// The implicit cast rejects fractional/invalid text; NULL still
			// reaches NTILE's runtime argument check.
			target = types.T_int64.ToType()
		case len(args) == 1 && binding.Type.Oid.IsMySQLString() &&
			(name == "sum" || name == "avg"):
			// Aggregates consume the numeric prefix of a text marker. The
			// source remains text for every other occurrence of the marker.
			target = types.T_float64.ToType()
		case len(args) == 1 && binding.Type.Oid.IsMySQLString() &&
			(name == "abs" || name == "sign" || name == "sleep"):
			// Prepared string sources can contain fractions. Keep this
			// conversion at the marker consumer; ordinary string expressions
			// retain their established overload selection.
			target = types.T_float64.ToType()
			if name == "abs" {
				if exact, ok := preparedExactNumericStringType(ctx, int(source.GetP().Pos)); ok {
					target = exact
				}
			}
		case binding.NumericType.Oid.IsDecimal() &&
			(isNumericContextFunction(name) || supportsGenericNumericFunctionContext(name) ||
				preparedSQLExecuteNumericResultConsumer(name) || isPreparedNumericComparisonContext(name)):
			target = binding.NumericType
		}
		if name == "bit_count" && len(args) == 1 &&
			(binding.Type.Oid == types.T_date || binding.Type.Oid == types.T_datetime ||
				binding.Type.Oid == types.T_time || binding.Type.Oid == types.T_timestamp) {
			// A remembered numeric target applies to later string executions.
			// Native temporal values must reach bindIntegerFunctionArguments
			// unchanged so their own rounding and calendar conversion win.
			continue
		}
		if name == "bit_count" && len(args) == 1 && binding.Type.Oid.IsMySQLString() {
			// typeswitch:partial Prepared BIT_COUNT numeric latches use canonical target types;
			// other float-family members cannot be remembered numeric targets.
			switch target.Oid {
			case types.T_int64, types.T_uint64, types.T_float64, types.T_decimal256:
				// A numeric latch changes later string executions to MySQL's
				// numeric-prefix conversion. Generic CAST is strict and cannot
				// represent that consumer-specific contract or its diagnostics.
				converted, err := appendCastBeforeExprWithOverload(
					ctx, source, makePlan2Type(&target), planfunction.PreparedBitCountCastOverload)
				if err != nil {
					return nil, err
				}
				args[i] = converted
				continue
			}
		}
		if target.Oid != types.T_any {
			var err error
			args[i], err = makePlan2CastExpr(ctx, source, makePlan2Type(&target))
			if err != nil {
				return nil, err
			}
		}
		if int(source.GetP().Pos) < len(state.values) {
			if param, ok := AsParamValue(state.values[source.GetP().Pos]); ok {
				if target, ok := preparedSQLExecuteTextConsumerType(name, source, param); ok {
					var err error
					args[i], err = preparedSQLExecuteTextConsumerCast(ctx, source, target)
					if err != nil {
						return nil, err
					}
				}
			}
		}
	}
	if lowPrecisionList || !isPreparedNumericPrefixFunction(name) {
		return args, nil
	}
	positions := make(map[int]types.StringConversionKind)
	prefixArgs := make([]bool, len(args))
	prefixKinds := make([]types.StringConversionKind, len(args))
	prefixListArgs := make([][]bool, len(args))
	prefixListKinds := make([][]types.StringConversionKind, len(args))
	eligible := func(source *Expr) (bool, types.StringConversionKind) {
		if source == nil || source.GetP() == nil {
			return false, 0
		}
		pos := int(source.GetP().Pos)
		if pos < 0 || pos >= len(state.values) {
			return false, 0
		}
		param, ok := AsParamValue(state.values[pos])
		if !ok || !param.EnableNumericPrefix {
			return false, 0
		}
		positions[pos] = ParamValueKind(param)
		return true, ParamValueKind(param)
	}
	for i, source := range args {
		if list := source.GetList(); list != nil {
			prefixListArgs[i] = make([]bool, len(list.List))
			prefixListKinds[i] = make([]types.StringConversionKind, len(list.List))
			for j, item := range list.List {
				prefixListArgs[i][j], prefixListKinds[i][j] = eligible(item)
			}
		} else {
			prefixArgs[i], prefixKinds[i] = eligible(source)
		}
	}
	if !preparedNumericPrefixContext(name, args, prefixArgs, prefixKinds, prefixListArgs, prefixListKinds) {
		return args, nil
	}
	witnesses := append([]*Expr(nil), args...)
	witness := func(source *Expr) *Expr {
		if source == nil || !types.T(source.Typ.Id).IsMySQLString() {
			return source
		}
		value, ok := preparedConfigurationValue(ctx, source)
		if !ok {
			return source
		}
		if value == nil {
			return &Expr{Typ: source.Typ, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}}
		}
		return makePlan2StringConstExprWithType(preparedNumericValueSpelling(value))
	}
	for i, source := range args {
		if list := source.GetList(); list != nil {
			witnesses[i] = DeepCopyExpr(source)
			for j, item := range list.List {
				if prefixListArgs[i][j] {
					witnesses[i].GetList().List[j] = witness(item)
				}
			}
		} else if prefixArgs[i] {
			witnesses[i] = witness(source)
		}
	}
	fixed := preparedCommonValueFixedDecimalPeer(name, args, positions, state.values)
	if isPreparedCommonValueFunction(name) && !fixed {
		return args, nil
	}
	bound, _, err := preparedNumericPrefixArgs(ctx, name, args, witnesses,
		prefixArgs, prefixKinds, prefixListArgs, prefixListKinds, fixed)
	return bound, err
}

// narrowPreparedLowPrecisionOperand casts a marker compared with a
// bf16/float16/float8/float4 column to that column's type, as a literal is,
// when this execution's value is inside the type's finite range. Reading the
// value keeps the plan out of the type-only cache. Other values, and other
// peers, keep the wider comparison.
func narrowPreparedLowPrecisionOperand(ctx context.Context, state *preparedSourceBindingState,
	source *Expr, peerExpr *Expr) (*Expr, bool, error) {
	if source == nil || source.GetP() == nil || peerExpr.GetCol() == nil {
		return nil, false, nil
	}
	peer := peerExpr.Typ
	peerOid := types.T(peer.Id)
	if !peerOid.IsLowPrecisionFloat() {
		return nil, false, nil
	}
	binding, ok := state.bindingForPosition(source.GetP().Pos)
	if !ok || !(binding.Type.IsNumeric() || binding.Type.Oid.IsMySQLString()) {
		return nil, false, nil
	}
	value, ok := preparedLowPrecisionValue(ctx, source)
	if !ok || !value.fits(peerOid) {
		return nil, false, nil
	}
	converted, err := makePlan2CastExpr(ctx, source, peer)
	return converted, err == nil, err
}

var preparedDecimalNumeral = regexp.MustCompile(`^\s*[+-]?([0-9]+\.?[0-9]*|\.[0-9]+)([eE][+-]?[0-9]+)?\s*$`)

// lowPrecisionSource is a value narrowed to bf16/float16/float8/float4 as CAST narrows
// it: f rounded to float32 (to odd from a wider value), d the value as float64.
type lowPrecisionSource struct {
	f float32
	d float64
}

// fits reports whether CAST to oid accepts the value (types.RejectNarrowFloatInput).
func (v lowPrecisionSource) fits(oid types.T) bool {
	return types.RejectNarrowFloatInput(v.f, oid, v.d, nil) == nil
}

func lowPrecisionFloat64(v float64) lowPrecisionSource {
	return lowPrecisionSource{f: types.Float32RoundToOdd(v), d: v}
}

func lowPrecisionInt(v int64) lowPrecisionSource {
	return lowPrecisionSource{f: types.Float32RoundToOddInt(v), d: float64(v)}
}

func lowPrecisionUint(v uint64) lowPrecisionSource {
	return lowPrecisionSource{f: types.Float32RoundToOddUint(v), d: float64(v)}
}

// lowPrecisionText is decimal numeral text rounded as CAST to bf16/float16/float8/float4
// rounds it: to odd, from the text's exact value.
func lowPrecisionText(text string) (lowPrecisionSource, bool) {
	if !preparedDecimalNumeral.MatchString(text) {
		return lowPrecisionSource{}, false
	}
	f, d, err := types.Float32RoundToOddString(text)
	return lowPrecisionSource{f: f, d: d}, err == nil
}

// lowPrecisionLiteral is a numeric or decimal-numeral text literal as CAST to
// bf16/float16/float8/float4 narrows it.
func lowPrecisionLiteral(expr *Expr) (lowPrecisionSource, bool) {
	// a decimal literal binds as CAST('<digits>' AS DECIMAL(w, s))
	if fn := expr.GetF(); fn != nil && fn.Func.GetObjName() == "cast" && len(fn.Args) > 0 {
		lit := fn.Args[0].GetLit()
		sval, isStr := lit.GetValue().(*plan.Literal_Sval)
		if lit == nil || lit.Isnull || !isStr {
			return lowPrecisionSource{}, false
		}
		switch t := expr.Typ; types.T(t.Id) {
		case types.T_decimal64, types.T_decimal128:
			d, err := types.ParseDecimal128(sval.Sval, t.Width, t.Scale)
			if err != nil {
				return lowPrecisionSource{}, false
			}
			return lowPrecisionText(d.Format(t.Scale))
		case types.T_decimal256:
			d, err := types.ParseDecimal256(sval.Sval, t.Width, t.Scale)
			if err != nil {
				return lowPrecisionSource{}, false
			}
			return lowPrecisionText(d.Format(t.Scale))
		}
		return lowPrecisionSource{}, false
	}
	lit := expr.GetLit()
	if lit == nil || lit.Isnull {
		return lowPrecisionSource{}, false
	}
	switch v := lit.Value.(type) {
	case *plan.Literal_Dval:
		return lowPrecisionFloat64(v.Dval), true
	case *plan.Literal_Fval:
		return lowPrecisionSource{f: v.Fval, d: float64(v.Fval)}, true
	case *plan.Literal_I8Val:
		return lowPrecisionInt(int64(v.I8Val)), true
	case *plan.Literal_I16Val:
		return lowPrecisionInt(int64(v.I16Val)), true
	case *plan.Literal_I32Val:
		return lowPrecisionInt(int64(v.I32Val)), true
	case *plan.Literal_I64Val:
		return lowPrecisionInt(v.I64Val), true
	case *plan.Literal_U8Val:
		return lowPrecisionUint(uint64(v.U8Val)), true
	case *plan.Literal_U16Val:
		return lowPrecisionUint(uint64(v.U16Val)), true
	case *plan.Literal_U32Val:
		return lowPrecisionUint(uint64(v.U32Val)), true
	case *plan.Literal_U64Val:
		return lowPrecisionUint(v.U64Val), true
	case *plan.Literal_Decimal64Val:
		return lowPrecisionText(types.Decimal64(v.Decimal64Val.A).Format(expr.Typ.Scale))
	case *plan.Literal_Decimal128Val:
		d := types.Decimal128{B0_63: uint64(v.Decimal128Val.A), B64_127: uint64(v.Decimal128Val.B)}
		return lowPrecisionText(d.Format(expr.Typ.Scale))
	case *plan.Literal_Sval:
		return lowPrecisionText(v.Sval)
	}
	return lowPrecisionSource{}, false
}

// preparedLowPrecisionValue is this execution's value of a marker -- a float, a signed or
// unsigned integer, or text holding a decimal numeral -- as CAST to
// bf16/float16/float8/float4 narrows it.
func preparedLowPrecisionValue(ctx context.Context, expr *Expr) (lowPrecisionSource, bool) {
	raw, present := preparedConfigurationValue(ctx, expr)
	if !present {
		return lowPrecisionSource{}, false
	}
	switch value := raw.(type) {
	case float64:
		return lowPrecisionFloat64(value), true
	case float32:
		return lowPrecisionSource{f: value, d: float64(value)}, true
	case int64:
		return lowPrecisionInt(value), true
	case int32:
		return lowPrecisionInt(int64(value)), true
	case int:
		return lowPrecisionInt(int64(value)), true
	case uint64:
		return lowPrecisionUint(value), true
	case uint32:
		return lowPrecisionUint(uint64(value)), true
	case string:
		return lowPrecisionText(value)
	case []byte:
		return lowPrecisionText(string(value))
	default:
		return lowPrecisionSource{}, false
	}
}

func (state *preparedSourceBindingState) bindingForPosition(position int32) (PreparedSourceBinding, bool) {
	for _, binding := range state.bindings {
		if binding.Position == position {
			return binding, true
		}
	}
	return PreparedSourceBinding{}, false
}

// Retained for the legacy parameter-replacement path, which still handles
// prepared DDL and other statements not built through source bindings.
func preparedCharSourceCast(ctx context.Context, source *Expr, value string) (*Expr, error) {
	target, ok := PreparedCharSourceTypeFromString(value)
	if !ok {
		return source, nil
	}
	return makePlan2CastExpr(ctx, source, makePlan2Type(&target))
}

// PreparedExecutionPlan carries the immutable logical plan and the original
// predicate candidates that must be proved again for every cache hit.
type PreparedExecutionPlan struct {
	TemporalTypes        *PreparedTemporalTypes
	Plan                 *Plan
	FieldTypes           *PreparedFieldTypes
	DiagnosticCandidates []*Expr
	DecimalFloatProofs   []PreparedDecimalFloatProof
	RangeProofs          []PreparedRangeProof
	DiagnosticFree       bool
	ValueDependent       bool
}

// EXPLAIN must profile the same binding semantics as its underlying statement.
// Keep the wrapper for planning/authorization, and never classify explained DML
// as SELECT merely because it is wrapped in a diagnostic statement.
func preparedUnderlyingSelect(stmt tree.Statement) bool {
	for stmt != nil {
		switch wrapped := stmt.(type) {
		case *tree.ExplainStmt:
			stmt = wrapped.Statement
		case *tree.ExplainAnalyze:
			stmt = wrapped.Statement
		case *tree.ExplainPhyPlan:
			stmt = wrapped.Statement
		default:
			return stmt.GetQueryType() == tree.QueryTypeDQL
		}
	}
	return false
}

// BuildPreparedExecutionPlan binds SQL source domains before optimization.
// The caller installs the current Process parameter vector before invoking it.
// Prepared templates and bound execution plans keep their reusable-plan owner;
// they do not receive an optional candidate planning input.
func BuildPreparedExecutionPlan(ctx CompilerContext, stmt tree.Statement,
	bindings []PreparedSourceBinding, values []any) (*PreparedExecutionPlan, error) {
	previous := ctx.GetContext()
	if tree.ParameterCount(stmt) != len(bindings) {
		return nil, moerr.NewWrongArguments(previous, "EXECUTE")
	}
	planning := withPreparedSourceBindings(previous, bindings, values)
	fieldTypes := newPreparedFieldTypeBinding(previous, stmt)
	preparedBindingState(planning).fieldTypes = fieldTypes
	if fieldTypes != nil && fieldTypes.current != nil {
		fieldTypes.reprepare(preparedBindingState(planning))
	}
	preparedBindingState(planning).selectStatement = preparedUnderlyingSelect(stmt)
	ctx.SetContext(planning)
	defer ctx.SetContext(previous)
	query, err := NewPrepareOptimizer(ctx).Optimize(stmt, false, nil)
	if err != nil {
		return nil, err
	}
	if fieldTypes != nil && fieldTypes.current != nil && !fieldTypes.apply {
		fieldTypes.beginApplication()
		fieldTypes.reprepare(preparedBindingState(planning))
		planning = withPreparedSourceBindings(previous, bindings, values)
		preparedBindingState(planning).fieldTypes = fieldTypes
		preparedBindingState(planning).selectStatement = preparedUnderlyingSelect(stmt)
		ctx.SetContext(planning)
		query, err = NewPrepareOptimizer(ctx).Optimize(stmt, false, nil)
		if err != nil {
			return nil, err
		}
	}
	p := &Plan{Plan: &plan.Plan_Query{Query: query}, IsPrepare: true}
	presentPreparedSQLResults(planning, query)
	state := preparedBindingState(planning)
	return &PreparedExecutionPlan{
		Plan:                 p,
		TemporalTypes:        state.temporalTypes,
		FieldTypes:           state.fieldTypes.result(),
		DiagnosticCandidates: state.diagnosticCandidates,
		DecimalFloatProofs:   state.decimalFloatProofs,
		RangeProofs:          state.rangeProofs,
		DiagnosticFree:       state.diagnosticFree,
		ValueDependent:       state.valueDependent,
	}, nil
}

func (state *preparedSourceBindingState) stringDomainParamLookup(pos int) (any, types.Type, bool) {
	binding, found := state.bindingForPosition(int32(pos))
	if !found {
		return nil, types.Type{}, false
	}
	if pos >= 0 && pos < len(state.values) {
		return state.values[pos], binding.Type, true
	}
	// Binder-only callers may omit values; use the supplied type metadata.
	return ParamValue{Value: "", SourceType: binding.Type, HasSourceType: true}, binding.Type, true
}
