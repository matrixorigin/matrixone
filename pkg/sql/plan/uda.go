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

package plan

import (
	"context"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

// A user-defined aggregate (CREATE AGGREGATE) is a row of
// mo_user_defined_function with type AGGREGATE and language aggregate. Its
// body names the functions it calls and its state; see
// docs/rfcs/20261211_aggregate_framework_and_uda.md, section 5.

const (
	UdaLanguage    = "aggregate"
	UdaRoutineType = "AGGREGATE"

	udaDefinitionSchemaVersion = 1
)

// UdaFuncRef is a function a user-defined aggregate calls: a builtin by
// name, or a UDF by database, name and exact signature.
type UdaFuncRef struct {
	Builtin string `json:"builtin,omitempty"`
	Db      string `json:"db,omitempty"`
	Name    string `json:"name,omitempty"`
	// Signature is a UDF's argument types as its catalog row lists them.
	// Copies of the function keep it, unlike the function's id.
	Signature []string `json:"arg_types,omitempty"`
}

func (r *UdaFuncRef) String() string {
	if r.Builtin != "" {
		return r.Builtin
	}
	return r.Db + "." + r.Name
}

// UdaBody is the catalog body of a user-defined aggregate.
type UdaBody struct {
	DefinitionSchemaVersion int                    `json:"definition_schema_version"`
	SType                   []function.ReturnValue `json:"stype"`
	// InitCond is each state column's initial value, the text of a SQL
	// literal or nil for NULL. Nil: every column starts NULL.
	InitCond    []*string   `json:"initcond,omitempty"`
	SFunc       UdaFuncRef  `json:"sfunc"`
	CombineFunc *UdaFuncRef `json:"combinefunc,omitempty"`
	FinalFunc   *UdaFuncRef `json:"finalfunc,omitempty"`
	// Result is the aggregate's result type, which CREATE resolved.
	Result *function.ReturnValue `json:"result,omitempty"`
	// Moving is the moving-aggregate definition (MSFUNC, MSTYPE,
	// MFINALFUNC, MINITCOND as SFunc, SType, FinalFunc, InitCond, and
	// MINVFUNC as InvFunc); nil when there is none.
	Moving  *UdaBody    `json:"moving,omitempty"`
	InvFunc *UdaFuncRef `json:"invfunc,omitempty"`
}

// EncodeUdaBody is the catalog text of body.
func EncodeUdaBody(body *UdaBody) (string, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// DecodeUdaBody reads the catalog body of a user-defined aggregate.
func DecodeUdaBody(raw string) (*UdaBody, error) {
	body := &UdaBody{}
	if err := json.Unmarshal([]byte(raw), body); err != nil {
		return nil, moerr.NewInvalidInputNoCtxf("aggregate definition is not valid JSON: %v", err)
	}
	if body.DefinitionSchemaVersion != udaDefinitionSchemaVersion {
		return nil, moerr.NewInvalidInputNoCtxf(
			"UNSUPPORTED_ROUTINE_VERSION: aggregate definition schema version %d", body.DefinitionSchemaVersion)
	}
	for b := body; b != nil; b = b.Moving {
		if len(b.SType) == 0 || (b.SFunc.Builtin == "" && b.SFunc.Name == "") {
			return nil, moerr.NewInvalidInputNoCtx("aggregate definition lacks its state or SFUNC")
		}
		if b.InitCond != nil && len(b.InitCond) != len(b.SType) {
			return nil, moerr.NewInvalidInputNoCtx("aggregate definition has an INITCOND of another width than its state")
		}
	}
	if m := body.Moving; m != nil && (m.InvFunc == nil || m.CombineFunc != nil || m.Moving != nil) {
		return nil, moerr.NewInvalidInputNoCtx("aggregate definition has an invalid moving definition")
	}
	return body, nil
}

// StateTypes is the aggregate's state types.
func (body *UdaBody) StateTypes() []types.Type {
	out := make([]types.Type, len(body.SType))
	for i, v := range body.SType {
		out[i] = v.Type()
	}
	return out
}

// InitNull reports whether state column i starts NULL.
func (body *UdaBody) InitNull(i int) bool {
	return body.InitCond == nil || body.InitCond[i] == nil
}

// References calls fn with each UDF the aggregate calls, its moving
// functions included.
func (body *UdaBody) References(fn func(role string, ref *UdaFuncRef) bool) {
	body.references("", fn)
}

func (body *UdaBody) references(prefix string, fn func(role string, ref *UdaFuncRef) bool) bool {
	for _, r := range []struct {
		role string
		ref  *UdaFuncRef
	}{{"SFUNC", &body.SFunc}, {"COMBINEFUNC", body.CombineFunc}, {"FINALFUNC", body.FinalFunc}, {"INVFUNC", body.InvFunc}} {
		if r.ref != nil && r.ref.Builtin == "" && !fn(prefix+r.role, r.ref) {
			return false
		}
	}
	return body.Moving == nil || body.Moving.references("M", fn)
}

// UdaFunc is a function of an aggregate, resolved for its argument types.
type UdaFunc struct {
	Ref     UdaFuncRef
	Returns []types.Type
	// Strict: the function returns NULL for any NULL argument, so the
	// aggregate skips such calls (PostgreSQL's strict rules).
	Strict bool
	// Udf is the resolved UDF; nil for a builtin.
	Udf *function.Udf
	// Builtin is the resolved builtin overload.
	Builtin function.FuncGetResult
}

// UdaResolved is a user-defined aggregate resolved for a call.
type UdaResolved struct {
	Body        *UdaBody
	Inputs      []types.Type
	State       []types.Type
	Result      types.Type
	SFunc       *UdaFunc
	CombineFunc *UdaFunc
	FinalFunc   *UdaFunc
	// Moving is the moving-aggregate definition, whose InvFunc is MINVFUNC.
	Moving  *UdaResolved
	InvFunc *UdaFunc
}

// UdaRefFromAst is the reference a CREATE AGGREGATE option names, in an
// aggregate of database db: a qualified name is a UDF; otherwise a builtin
// when one has the name, and else a UDF of db.
func UdaRefFromAst(ref *tree.AggregateFuncRef, db string) UdaFuncRef {
	if ref.Name == nil {
		name := strings.ToLower(ref.Quoted)
		if function.IsBuiltinFunctionName(name) {
			return UdaFuncRef{Builtin: name}
		}
		return UdaFuncRef{Db: db, Name: name}
	}
	name := strings.ToLower(string(ref.Name.Name.ObjectName))
	if ref.Name.Name.ExplicitSchema {
		return UdaFuncRef{Db: string(ref.Name.Name.SchemaName), Name: name}
	}
	if function.IsBuiltinFunctionName(name) {
		return UdaFuncRef{Builtin: name}
	}
	return UdaFuncRef{Db: db, Name: name}
}

// UdaInitCond is the text of each INITCOND literal of opts, nil for NULL;
// nil when opts has none.
func UdaInitCond(opts *tree.AggregateOptions) []*string {
	if opts.InitCond == nil {
		return nil
	}
	initcond := make([]*string, len(opts.InitCond))
	for i := range opts.InitCond {
		if text, null := opts.InitCondText(i); !null {
			initcond[i] = &text
		}
	}
	return initcond
}

// NewUdaBody is the body of a CREATE AGGREGATE of database db, before
// ResolveUda checks it and pins the UDF signatures.
func NewUdaBody(db string, opts *tree.AggregateOptions) (*UdaBody, error) {
	body := &UdaBody{
		DefinitionSchemaVersion: udaDefinitionSchemaVersion,
		SFunc:                   UdaRefFromAst(opts.SFunc, db),
		InitCond:                UdaInitCond(opts),
	}
	for _, ref := range opts.SType {
		t, err := GetFunctionTypeFromAst(ref)
		if err != nil {
			return nil, err
		}
		body.SType = append(body.SType, function.NewReturnValue("", t))
	}
	if opts.CombineFunc != nil {
		r := UdaRefFromAst(opts.CombineFunc, db)
		body.CombineFunc = &r
	}
	if opts.FinalFunc != nil {
		r := UdaRefFromAst(opts.FinalFunc, db)
		body.FinalFunc = &r
	}
	if opts.InvFunc != nil {
		r := UdaRefFromAst(opts.InvFunc, db)
		body.InvFunc = &r
	}
	if opts.Moving != nil {
		m, err := NewUdaBody(db, opts.Moving)
		if err != nil {
			return nil, err
		}
		// The moving definition's version is its aggregate's.
		m.DefinitionSchemaVersion = 0
		body.Moving = m
	}
	return body, nil
}

// ResolveUda resolves the functions of an aggregate of inputs, checks their
// types (section 5.1) and pins each UDF's signature in body. The binder
// calls it for every call, as the catalog may have changed since CREATE.
// It leaves the moving definition to ResolveUdaMoving.
func ResolveUda(ctx context.Context, r ViewUdfResolver, body *UdaBody, inputs []types.Type) (*UdaResolved, error) {
	return resolveUdaBody(ctx, r, body, inputs, "")
}

// ResolveUdaMoving resolves and checks the moving definition of res, if
// it has one, into res.Moving: CREATE AGGREGATE and the binder of a window
// call run it, which a frame whose start moves runs.
func ResolveUdaMoving(ctx context.Context, r ViewUdfResolver, res *UdaResolved) error {
	m := res.Body.Moving
	if m == nil {
		return nil
	}
	// The moving definition computes the same result, over a state of its
	// own; MSFUNC and MINVFUNC take its state and the arguments, and return
	// it, and are strict alike.
	inputs := res.Inputs
	var err error
	if res.Moving, err = resolveUdaBody(ctx, r, m, inputs, "M"); err != nil {
		return err
	}
	if !UdaSameType(res.Moving.Result, res.Result) {
		return moerr.NewInvalidInputf(ctx, "the moving aggregate returns %s; the aggregate returns %s",
			res.Moving.Result.DescString(), res.Result.DescString())
	}
	mstate := res.Moving.State
	if res.Moving.InvFunc, err = resolveUdaFunc(ctx, r, m.InvFunc, "MINVFUNC", append(slices.Clone(mstate), inputs...), mstate); err != nil {
		return err
	}
	if res.Moving.InvFunc.Strict != res.Moving.SFunc.Strict {
		return moerr.NewInvalidInputf(ctx, "MSFUNC %s and MINVFUNC %s must both be strict or both not",
			m.SFunc.String(), m.InvFunc.String())
	}
	return nil
}

// resolveUdaBody is ResolveUda of body without its moving definition, whose
// option names take prefix ("M" for the moving one's).
func resolveUdaBody(ctx context.Context, r ViewUdfResolver, body *UdaBody, inputs []types.Type, prefix string) (*UdaResolved, error) {
	state := body.StateTypes()
	n := len(state)
	varlena := 0
	for _, t := range state {
		if t.IsVarlen() {
			varlena++
		}
	}
	if varlena > aggexec.MaxVarlenaStateColumns {
		return nil, moerr.NewNotSupportedf(ctx, "an aggregate state of more than %d variable-length values",
			aggexec.MaxVarlenaStateColumns)
	}
	res := &UdaResolved{Body: body, Inputs: inputs, State: state}
	var err error
	if res.SFunc, err = resolveUdaFunc(ctx, r, &body.SFunc, prefix+"SFUNC", append(slices.Clone(state), inputs...), state); err != nil {
		return nil, err
	}
	if body.CombineFunc != nil {
		if res.CombineFunc, err = resolveUdaFunc(ctx, r, body.CombineFunc, "COMBINEFUNC", append(slices.Clone(state), state...), state); err != nil {
			return nil, err
		}
	}
	if body.FinalFunc != nil {
		if res.FinalFunc, err = resolveUdaFunc(ctx, r, body.FinalFunc, prefix+"FINALFUNC", state, nil); err != nil {
			return nil, err
		}
		if len(res.FinalFunc.Returns) != 1 {
			return nil, moerr.NewInvalidInputf(ctx, "%sFINALFUNC %s returns %d values; it must return one",
				prefix, body.FinalFunc.String(), len(res.FinalFunc.Returns))
		}
		res.Result = res.FinalFunc.Returns[0]
	} else {
		if n != 1 {
			return nil, moerr.NewInvalidInputf(ctx, "an aggregate with a state of %d columns needs a %sFINALFUNC", n, prefix)
		}
		res.Result = state[0]
	}
	if body.Result == nil {
		v := function.NewReturnValue("", res.Result)
		body.Result = &v
	} else if !UdaSameType(res.Result, body.Result.Type()) {
		return nil, moerr.NewInvalidInputf(ctx, "aggregate returned %s when created and now %s",
			body.Result.Type().DescString(), res.Result.DescString())
	}
	if res.SFunc.Strict {
		// A strict SFUNC is not called while the state is NULL: the first
		// row's argument becomes the state, which needs one argument of the
		// one state type. Otherwise the state must start not NULL.
		firstBecomesState := n == 1 && len(inputs) == 1 && UdaSameType(inputs[0], state[0])
		if !firstBecomesState {
			for i := range state {
				if body.InitNull(i) {
					return nil, moerr.NewInvalidInputf(ctx,
						"%sSFUNC %s is strict, so the aggregate needs an %sINITCOND with no NULL",
						prefix, body.SFunc.String(), prefix)
				}
			}
		}
	}
	return res, nil
}

// resolveUdaFunc resolves ref for args; want, when not nil, is what the
// function must return, exactly.
func resolveUdaFunc(ctx context.Context, r ViewUdfResolver, ref *UdaFuncRef, role string, args, want []types.Type) (*UdaFunc, error) {
	if ref.Builtin != "" && len(want) > 1 {
		return nil, moerr.NewInvalidInputf(ctx, "%s %s is a builtin, which returns one value; the state has %d",
			role, ref.Builtin, len(want))
	}
	f, err := resolveCallback(ctx, r, ref, role, args)
	if err != nil {
		return nil, err
	}
	if want == nil {
		return f, nil
	}
	if len(f.Returns) != len(want) {
		return nil, moerr.NewInvalidInputf(ctx, "%s %s returns %d values; the state has %d",
			role, ref.String(), len(f.Returns), len(want))
	}
	for i := range want {
		if !UdaSameType(f.Returns[i], want[i]) {
			stype := "STYPE"
			if strings.HasPrefix(role, "M") {
				stype = "MSTYPE"
			}
			return nil, moerr.NewInvalidInputf(ctx, "%s %s returns %s as value %d; %s must be that type",
				role, ref.String(), f.Returns[i].DescString(), i+1, stype)
		}
	}
	return f, nil
}

// resolveCallback resolves ref, a function a user-defined aggregate or table
// function calls in role, for args, and pins a UDF's signature in ref.
func resolveCallback(ctx context.Context, r ViewUdfResolver, ref *UdaFuncRef, role string, args []types.Type) (*UdaFunc, error) {
	f := &UdaFunc{}
	if ref.Builtin != "" {
		res, strict, ok, err := function.ResolveScalarBuiltin(ctx, ref.Builtin, args)
		if !ok {
			return nil, moerr.NewInvalidInputf(ctx, "%s %s is not a function", role, ref.Builtin)
		}
		if err != nil {
			return nil, err
		}
		f.Returns, f.Strict, f.Builtin = []types.Type{res.GetReturnType()}, strict, res
	} else {
		exprs := make([]*plan.Expr, len(args))
		for i := range args {
			exprs[i] = &plan.Expr{Typ: makePlan2Type(&args[i]), Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}}
		}
		u, err := r.ResolveViewUdf(ref.Name, exprs, ref.Db)
		if err != nil {
			return nil, err
		}
		if IsTableUdfRetType(u.RetType) {
			return nil, moerr.NewInvalidInputf(ctx, "%s %s is a table function", role, ref.String())
		}
		signature := make([]string, len(u.Args))
		for i, a := range u.Args {
			signature[i] = a.Type
		}
		if ref.Signature == nil {
			ref.Signature = signature
		} else if !slices.Equal(ref.Signature, signature) {
			return nil, moerr.NewInvalidInputf(ctx, "%s %s(%s) no longer exists",
				role, ref.String(), strings.Join(ref.Signature, ", "))
		}
		values, err := u.ReturnValues()
		if err != nil {
			return nil, err
		}
		if values == nil {
			f.Returns = []types.Type{u.GetRetType()}
		} else {
			for _, v := range values {
				f.Returns = append(f.Returns, v.Type())
			}
		}
		nullPolicy := u.NullPolicy
		if strings.EqualFold(u.Language, udf.LanguagePython) {
			// A Python routine keeps its NULL policy in its body.
			body, err := function.DecodePythonRoutineBody(u.Body)
			if err != nil {
				return nil, err
			}
			nullPolicy = body.NullPolicy
		}
		f.Strict, f.Udf = strings.EqualFold(nullPolicy, udf.NullReturnNull), u
	}
	f.Ref = *ref
	return f, nil
}

// UdaSameType reports whether a function's result a is the state type b:
// the same type, and for a decimal or a time the same scale. A string of
// any width is the same state.
func UdaSameType(a, b types.Type) bool {
	if a.Oid != b.Oid {
		return false
	}
	// typeswitch:partial only the temporal types with a fractional-second scale; date and year have none
	switch {
	case a.Oid.IsDecimal():
		return a.Width == b.Width && a.Scale == b.Scale
	case a.Oid == types.T_time || a.Oid == types.T_datetime || a.Oid == types.T_timestamp: // typeswitch:partial date and year have no scale
		return a.Scale == b.Scale
	}
	return true
}
