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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

// A callback table function, CREATE FUNCTION f(a1..aM) RETURNS TABLE
// (c1..cK) (STYPE = ..., INITFUNC = ..., NEXTFUNC = ...), is a row of
// mo_user_defined_function with language callback. Its body names the
// functions it calls and its state. A call binds to the FUNCTION_SCAN
// __mo_udtf, whose param is a plan.UdtfDefinition. See
// docs/rfcs/20261214_user_defined_table_functions.md, section 4.

const (
	// UdtfFunctionName is the table function a callback table function's
	// call runs as.
	UdtfFunctionName = plan.UdtfFunctionName

	udtfDefinitionSchemaVersion = 1
)

// UdtfBody is the catalog body of a callback table function.
type UdtfBody struct {
	DefinitionSchemaVersion int `json:"definition_schema_version"`
	// SType is the state's types: STYPE, or the argument types without it.
	SType []function.ReturnValue `json:"stype"`
	// Columns is the output columns' types, which NEXTFUNC returns after
	// its first value: the checks of a REPLACE or DROP of a function it calls
	// read them here.
	Columns  []function.ReturnValue `json:"columns"`
	InitFunc *UdaFuncRef            `json:"initfunc,omitempty"`
	NextFunc UdaFuncRef             `json:"nextfunc"`
}

// NewUdtfBody is the body of a callback table function of database db with
// the argument types args and the column types cols, before ResolveUdtf
// checks it and pins the UDF signatures.
func NewUdtfBody(db string, opts *tree.TableCallbacks, args, cols []types.Type) (*UdtfBody, error) {
	body := &UdtfBody{
		DefinitionSchemaVersion: udtfDefinitionSchemaVersion,
		NextFunc:                UdaRefFromAst(opts.NextFunc, db),
	}
	if opts.InitFunc != nil {
		r := UdaRefFromAst(opts.InitFunc, db)
		body.InitFunc = &r
	}
	for _, t := range cols {
		body.Columns = append(body.Columns, function.NewReturnValue("", t))
	}
	if opts.SType == nil {
		for _, t := range args {
			body.SType = append(body.SType, function.NewReturnValue("", t))
		}
	}
	for _, ref := range opts.SType {
		t, err := GetFunctionTypeFromAst(ref)
		if err != nil {
			return nil, err
		}
		body.SType = append(body.SType, function.NewReturnValue("", t))
	}
	return body, nil
}

// EncodeUdtfBody is the catalog text of body.
func EncodeUdtfBody(body *UdtfBody) (string, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// DecodeUdtfBody reads the catalog body of a callback table function.
func DecodeUdtfBody(raw string) (*UdtfBody, error) {
	body := &UdtfBody{}
	if err := json.Unmarshal([]byte(raw), body); err != nil {
		return nil, moerr.NewInvalidInputNoCtxf("table function definition is not valid JSON: %v", err)
	}
	if body.DefinitionSchemaVersion != udtfDefinitionSchemaVersion {
		return nil, moerr.NewInvalidInputNoCtxf(
			"UNSUPPORTED_ROUTINE_VERSION: table function definition schema version %d", body.DefinitionSchemaVersion)
	}
	if len(body.SType) == 0 || len(body.Columns) == 0 || (body.NextFunc.Builtin == "" && body.NextFunc.Name == "") {
		return nil, moerr.NewInvalidInputNoCtx("table function definition lacks its state or NEXTFUNC")
	}
	return body, nil
}

// StateTypes is the table function's state types.
func (body *UdtfBody) StateTypes() []types.Type {
	return returnValueTypes(body.SType)
}

// Returns is what the function of role, INITFUNC or NEXTFUNC, returns.
func (body *UdtfBody) Returns(role string) []types.Type {
	if role == "INITFUNC" {
		return body.StateTypes()
	}
	return slices.Concat([]types.Type{types.T_bool.ToType()}, returnValueTypes(body.Columns), body.StateTypes())
}

func returnValueTypes(values []function.ReturnValue) []types.Type {
	out := make([]types.Type, len(values))
	for i, v := range values {
		out[i] = v.Type()
	}
	return out
}

// References calls fn with each UDF the table function calls.
func (body *UdtfBody) References(fn func(role string, ref *UdaFuncRef) bool) {
	for _, r := range []struct {
		role string
		ref  *UdaFuncRef
	}{{"INITFUNC", body.InitFunc}, {"NEXTFUNC", &body.NextFunc}} {
		if r.ref != nil && r.ref.Builtin == "" && !fn(r.role, r.ref) {
			return
		}
	}
}

// UdtfResolved is a callback table function resolved for its declared
// arguments and columns.
type UdtfResolved struct {
	Body     *UdtfBody
	Args     []types.Type
	State    []types.Type
	Columns  []types.Type
	InitFunc *UdaFunc
	NextFunc *UdaFunc
}

// ResolveUdtf resolves the functions of a table function of args returning
// cols, checks their types (section 4.1) and pins each UDF's signature in
// body. The binder calls it for every call, as the catalog may have changed
// since CREATE.
func ResolveUdtf(ctx context.Context, r ViewUdfResolver, body *UdtfBody, args, cols []types.Type) (*UdtfResolved, error) {
	state := body.StateTypes()
	res := &UdtfResolved{Body: body, Args: args, State: state, Columns: cols}
	var err error
	if body.InitFunc != nil {
		if res.InitFunc, err = resolveCallback(ctx, r, body.InitFunc, "INITFUNC", args); err != nil {
			return nil, err
		}
		if err = checkUdtfReturns(ctx, res.InitFunc, "INITFUNC", state, func(int) string { return "STYPE" }); err != nil {
			return nil, err
		}
	} else if len(state) != len(args) || !slices.EqualFunc(state, args, UdaSameType) {
		return nil, moerr.NewInvalidInputf(ctx,
			"without INITFUNC the arguments are the state, so STYPE must be the argument types")
	}
	if res.NextFunc, err = resolveCallback(ctx, r, &body.NextFunc, "NEXTFUNC", state); err != nil {
		return nil, err
	}
	want := slices.Concat([]types.Type{types.T_bool.ToType()}, cols, state)
	return res, checkUdtfReturns(ctx, res.NextFunc, "NEXTFUNC", want, func(i int) string {
		switch {
		case i == 0:
			return "its first value, whether it yields a row,"
		case i <= len(cols):
			return "the output column"
		}
		return "STYPE"
	})
}

// checkUdtfReturns checks that f returns exactly want; of names the
// declaration value i must match.
func checkUdtfReturns(ctx context.Context, f *UdaFunc, role string, want []types.Type, of func(i int) string) error {
	if len(f.Returns) != len(want) {
		return moerr.NewInvalidInputf(ctx, "%s %s returns %d values; it must return %d",
			role, f.Ref.String(), len(f.Returns), len(want))
	}
	for i := range want {
		if !UdaSameType(f.Returns[i], want[i]) {
			return moerr.NewInvalidInputf(ctx, "%s %s returns %s as value %d; %s must be %s",
				role, f.Ref.String(), f.Returns[i].DescString(), i+1, of(i), want[i].DescString())
		}
	}
	return nil
}

// TableUdfSignature is the declared argument types and output columns of
// a table function, from its catalog return_descriptor.
func TableUdfSignature(ctx context.Context, descriptor string) (args []types.Type, cols []TableUdfColumn, colTypes []types.Type, err error) {
	desc, err := decodeTableUdfReturnDescriptor(ctx, descriptor)
	if err != nil {
		return nil, nil, nil, err
	}
	for _, text := range desc.Args {
		t, err := tableUdfColumnType(ctx, text)
		if err != nil {
			return nil, nil, nil, err
		}
		args = append(args, makeTypeByPlan2Type(t))
	}
	for _, col := range desc.Columns {
		t, err := tableUdfColumnType(ctx, col.Type)
		if err != nil {
			return nil, nil, nil, err
		}
		colTypes = append(colTypes, makeTypeByPlan2Type(t))
	}
	return args, desc.Columns, colTypes, nil
}

// buildCallbackTableUdf plans a call of the callback table function udf as
// the FUNCTION_SCAN __mo_udtf. Its arguments may read other FROM items: the
// caller then runs it under APPLY, once per row.
func (builder *QueryBuilder) buildCallbackTableUdf(name string, udf *function.Udf, ctx *BindContext, binder *TableBinder, args []*plan.Expr) (int32, error) {
	reqCtx := builder.GetContext()
	argTypes, cols, colTypes, err := TableUdfSignature(reqCtx, udf.ReturnDescriptor)
	if err != nil {
		return 0, err
	}
	if len(argTypes) != len(args) {
		return 0, moerr.NewInternalErrorf(reqCtx, "table function %s declares %d arguments, called with %d", name, len(argTypes), len(args))
	}
	castArgs := make([]*plan.Expr, len(args))
	for i, arg := range args {
		if castArgs[i], err = appendCastBeforeExpr(reqCtx, arg, makePlan2Type(&argTypes[i])); err != nil {
			return 0, err
		}
	}
	// The plan runs the revision it bound: a REPLACE or DROP of the table
	// function rebinds it. A context that reads no revisions has none.
	if udf.Revision != 0 {
		routineCall, err := udf.GetRoutineCall()
		if err != nil {
			return 0, moerr.NewInvalidInputf(reqCtx, "table function %s is not executable: %v", name, err)
		}
		if err = builder.assignRoutineCallsite(routineCall); err != nil {
			return 0, moerr.NewInvalidInputf(reqCtx, "%v", err)
		}
		if err = builder.recordRoutinePlanDependency(routineCall); err != nil {
			return 0, moerr.NewInvalidInputf(reqCtx, "%v", err)
		}
	}
	resolver, ok := viewUdfResolverOf(builder.compCtx)
	if !ok {
		return 0, moerr.NewNotSupportedf(reqCtx, "table function %s in this context", name)
	}
	body, err := DecodeUdtfBody(udf.Body)
	if err != nil {
		return 0, err
	}
	resolved, err := ResolveUdtf(reqCtx, resolver, body, argTypes, colTypes)
	if err != nil {
		return 0, err
	}
	qualified := udf.Db + "." + strings.ToLower(name)
	def, err := binder.bindUdtfDefinition(qualified, resolved, cols)
	if err != nil {
		return 0, err
	}
	def.FunctionId = udf.FunctionID
	def.Revision = udf.Revision
	param, err := def.Marshal()
	if err != nil {
		return 0, err
	}
	colDefs := make([]*plan.ColDef, len(cols))
	for i, col := range cols {
		colDefs[i] = &plan.ColDef{Name: strings.ToLower(col.Name), OriginName: col.Name, Typ: makePlan2Type(&colTypes[i])}
	}
	nodeID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_FUNCTION_SCAN,
		Stats:    &plan.Stats{},
		TableDef: &plan.TableDef{
			TableType: "func_table",
			TblFunc:   &plan.TableFunction{Name: UdtfFunctionName, Param: param},
			Cols:      colDefs,
		},
		BindingTags:     []int32{builder.genNewBindTag()},
		TblFuncExprList: castArgs,
	}, ctx)
	if builder.tableUdfNodes == nil {
		builder.tableUdfNodes = make(map[int32]struct{})
	}
	builder.tableUdfNodes[nodeID] = struct{}{}
	return nodeID, nil
}

// bindUdtfDefinition binds the functions of a callback table function over
// the columns of their arguments.
func (b *baseBinder) bindUdtfDefinition(name string, res *UdtfResolved, cols []TableUdfColumn) (*plan.UdtfDefinition, error) {
	state := res.State
	def := &plan.UdtfDefinition{Name: name, StateTypes: make([]*plan.Type, len(state))}
	for i := range state {
		t := makePlan2Type(&state[i])
		def.StateTypes[i] = &t
	}
	for _, col := range cols {
		def.Columns = append(def.Columns, col.Name)
	}
	var err error
	if res.InitFunc != nil {
		if def.Initfunc, err = b.bindUdaFunc(res.InitFunc, udaColumns(res.Args), len(state), 0); err != nil {
			return nil, err
		}
		def.InitfuncStrict = res.InitFunc.Strict
	}
	if def.Nextfunc, err = b.bindUdaFunc(res.NextFunc, udaColumns(state), 1+len(cols)+len(state), 0); err != nil {
		return nil, err
	}
	def.NextfuncStrict = res.NextFunc.Strict
	exprs := slices.Concat(def.Initfunc, def.Nextfunc)
	for _, e := range exprs {
		if err := checkUdaExpr(b.GetContext(), "table function "+name, e); err != nil {
			return nil, err
		}
	}
	for _, e := range exprs {
		releaseUdaColumns(e)
	}
	return def, nil
}

// IsCallbackTableUdf reports whether a catalog row of language is a callback
// table function.
func IsCallbackTableUdf(language string) bool {
	return strings.EqualFold(language, udf.LanguageCallback)
}

// RefBody is the catalog body of a routine that calls functions by
// reference: an aggregate or a callback table function.
type RefBody interface {
	// References calls fn with each UDF the routine calls; fn may change the
	// reference.
	References(fn func(role string, ref *UdaFuncRef) bool)
	// Encode is the catalog text of the body.
	Encode() (string, error)
}

func (body *UdaBody) Encode() (string, error)  { return EncodeUdaBody(body) }
func (body *UdtfBody) Encode() (string, error) { return EncodeUdtfBody(body) }

// DecodeRefBody reads raw, the catalog body of a routine of language; ok is
// false when the language calls no function by reference.
func DecodeRefBody(language, raw string) (body RefBody, ok bool, err error) {
	switch {
	case strings.EqualFold(language, UdaLanguage):
		body, err = DecodeUdaBody(raw)
	case IsCallbackTableUdf(language):
		body, err = DecodeUdtfBody(raw)
	default:
		return nil, false, nil
	}
	return body, true, err
}
