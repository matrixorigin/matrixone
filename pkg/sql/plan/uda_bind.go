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
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/udf"
)

// A call of a user-defined aggregate (CREATE AGGREGATE) binds to the
// aggregate __mo_uda. Its configuration is the aggregate's definition, a
// plan.UdaDefinition: the functions of the aggregate bound to expressions
// over the columns of its state and arguments. See
// docs/rfcs/20261211_aggregate_framework_and_uda.md, section 5.3.

// UdaResolver is a compiler context that resolves user-defined aggregates.
type UdaResolver interface {
	// IsUda reports whether name in database is an aggregate. A name is one
	// kind of routine, so it tells an aggregate call before its arguments
	// bind, which they do in the aggregate's scope.
	IsUda(name, database string) (bool, error)
	// ResolveUda resolves a call of the aggregate name of database.
	ResolveUda(name string, args []*Expr, database string) (*function.Udf, error)
	// ViewUdfResolver resolves the aggregate's functions, in its database.
	ViewUdfResolver
}

// udaColumnRelPos marks a column of a definition's expression while it
// binds, so a column of the query that an expression reads is told apart.
// The definition stores its columns with RelPos 0.
const udaColumnRelPos = math.MinInt32

// binderFunctionNames are the functions the binder rewrites that have no
// entry of their own in the function registry.
var binderFunctionNames = map[string]struct{}{
	"adddate": {}, "subdate": {}, "nullif": {}, "partition_in": {},
}

// IsReservedFunctionName reports whether name, in lower case, calls a
// builtin, so no routine of that name can be called.
func IsReservedFunctionName(name string) bool {
	if _, ok := binderFunctionNames[name]; ok {
		return true
	}
	return function.IsBuiltinFunctionName(name)
}

// udfDatabase is the database an unqualified routine name resolves in.
func (b *baseBinder) udfDatabase() string {
	compiler := b.builder.compCtx
	database := compiler.DefaultDatabase()
	if restricted, ok := compiler.(interface{ IndexMaintenanceRestricted() bool }); ok && restricted.IndexMaintenanceRestricted() {
		if b.ctx != nil && b.ctx.defaultDatabase != "" {
			database = b.ctx.defaultDatabase
		}
	}
	return database
}

// isUdaCall reports whether a call of name is a call of a user-defined
// aggregate.
func (b *baseBinder) isUdaCall(name string) (bool, error) {
	if b.builder == nil {
		return false, nil
	}
	return b.builder.isUdaName(name, b.udfDatabase())
}

// isUdaName reports whether name in database is a user-defined aggregate,
// asking the catalog once a statement.
func (builder *QueryBuilder) isUdaName(name, database string) (bool, error) {
	name = strings.ToLower(name)
	if database == "" || IsReservedFunctionName(name) {
		return false, nil
	}
	resolver, ok := builder.compCtx.(UdaResolver)
	if !ok {
		return false, nil
	}
	key := database + "." + name
	if found, ok := builder.udaNames[key]; ok {
		return found, nil
	}
	found, err := resolver.IsUda(name, database)
	if err != nil {
		return false, err
	}
	if builder.udaNames == nil {
		builder.udaNames = make(map[string]bool)
	}
	builder.udaNames[key] = found
	return found, nil
}

// isAggregateName reports whether a call of name, outside a window, is an
// aggregate: a builtin one, or a user-defined one of the default database.
// The rewrites that read the AST before it binds use it; an error leaves the
// call to the binder, which reports it.
func (builder *QueryBuilder) isAggregateName(name string) bool {
	name = strings.ToLower(name)
	if function.GetFunctionIsAggregateByName(name) {
		return true
	}
	if builder == nil {
		return false
	}
	found, err := builder.isUdaName(name, builder.compCtx.DefaultDatabase())
	return err == nil && found
}

// bindUdaCall binds a call of the user-defined aggregate name, in the scope
// of an aggregate's arguments.
func (b *baseBinder) bindUdaCall(name string, astExpr *tree.FuncExpr, depth int32) (*plan.Expr, error) {
	ctx := b.GetContext()
	name = strings.ToLower(name)
	if b.ctx != nil && b.ctx.timeTag > 0 {
		return nil, moerr.NewNotSupportedf(ctx, "user-defined aggregate %s in a time window", name)
	}
	args := make([]*plan.Expr, len(astExpr.Exprs))
	for i, e := range astExpr.Exprs {
		arg, err := b.impl.BindExpr(e, depth, false)
		if err != nil {
			return nil, err
		}
		args[i] = arg
	}
	database := b.udfDatabase()
	u, err := b.builder.compCtx.(UdaResolver).ResolveUda(name, args, database)
	if err != nil {
		return nil, err
	}
	if u == nil || !strings.EqualFold(u.Language, udf.LanguageAggregate) {
		return nil, moerr.NewInvalidInputf(ctx, "%s is not an aggregate", name)
	}
	// The plan runs the revision it bound: a REPLACE or DROP of the
	// aggregate rebinds it.
	routineCall, err := u.GetRoutineCall()
	if err != nil {
		return nil, moerr.NewInvalidInputf(ctx, "aggregate %s is not executable: %v", name, err)
	}
	if err = b.builder.assignRoutineCallsite(routineCall); err != nil {
		return nil, moerr.NewInvalidInputf(ctx, "%v", err)
	}
	if err = b.builder.recordRoutinePlanDependency(routineCall); err != nil {
		return nil, moerr.NewInvalidInputf(ctx, "%v", err)
	}

	argTypes := u.GetArgsType()
	if len(argTypes) != len(args) {
		return nil, moerr.NewInvalidInputf(ctx, "aggregate %s takes %d arguments, got %d", name, len(argTypes), len(args))
	}
	for i := range args {
		if !makeTypeByPlan2Expr(args[i]).Eq(argTypes[i]) {
			if args[i], err = appendCastBeforeExpr(ctx, args[i], makePlan2Type(&argTypes[i])); err != nil {
				return nil, err
			}
		}
	}
	body, err := DecodeUdaBody(u.Body)
	if err != nil {
		return nil, err
	}
	resolved, err := ResolveUda(ctx, b.builder.compCtx.(UdaResolver), body, argTypes)
	if err != nil {
		return nil, err
	}
	if astExpr.WindowSpec != nil {
		// Only a window runs the moving definition.
		if err = ResolveUdaMoving(ctx, b.builder.compCtx.(UdaResolver), resolved); err != nil {
			return nil, err
		}
	}
	def, err := b.bindUdaDefinition(u.Db+"."+name, resolved, depth)
	if err != nil {
		return nil, err
	}
	def.FunctionId = u.FunctionID
	def.Revision = u.Revision
	encoded, err := def.Marshal()
	if err != nil {
		return nil, err
	}
	return &plan.Expr{
		Typ: makePlan2Type(&resolved.Result),
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{
				Obj:     function.EncodeOverloadID(function.UDA, 0),
				ObjName: function.UdaFunctionName,
			},
			Args: args,
			AggConfig: &plan.AggregateConfig{Kind: &plan.AggregateConfig_Uda{
				Uda: &plan.UdaConfig{Definition: encoded},
			}},
		}},
	}, nil
}

// bindUdaDefinition binds the functions of an aggregate over the columns of
// its state and arguments.
func (b *baseBinder) bindUdaDefinition(name string, res *UdaResolved, depth int32) (*plan.UdaDefinition, error) {
	ctx := b.GetContext()
	state := res.State
	def := &plan.UdaDefinition{Name: name, StateTypes: make([]*plan.Type, len(state))}
	for i := range state {
		t := makePlan2Type(&state[i])
		def.StateTypes[i] = &t
	}
	if res.Body.InitCond != nil {
		def.Initcond = make([]*plan.Expr, len(state))
		for i, text := range res.Body.InitCond {
			c := makePlan2NullConstExprWithType()
			if text != nil {
				var err error
				if c, err = b.bindUdaLiteral(*text, depth); err != nil {
					return nil, err
				}
			}
			cast, err := appendCastBeforeExpr(ctx, c, makePlan2Type(&state[i]))
			if err != nil {
				return nil, err
			}
			def.Initcond[i] = cast
		}
	}

	var err error
	if def.Sfunc, err = b.bindUdaFunc(res.SFunc, udaColumns(state, res.Inputs), len(state), depth); err != nil {
		return nil, err
	}
	def.SfuncStrict = res.SFunc.Strict
	if res.CombineFunc != nil {
		if def.Combinefunc, err = b.bindUdaFunc(res.CombineFunc, udaColumns(state, state), len(state), depth); err != nil {
			return nil, err
		}
		def.CombinefuncStrict = res.CombineFunc.Strict
	}
	if res.InvFunc != nil {
		if def.Invfunc, err = b.bindUdaFunc(res.InvFunc, udaColumns(state, res.Inputs), len(state), depth); err != nil {
			return nil, err
		}
		def.InvfuncStrict = res.InvFunc.Strict
	}
	if res.FinalFunc != nil {
		final, err := b.bindUdaFunc(res.FinalFunc, udaColumns(state), 1, depth)
		if err != nil {
			return nil, err
		}
		def.Finalfunc = final[0]
		def.FinalfuncStrict = res.FinalFunc.Strict
	}

	exprs := slices.Concat(def.Initcond, def.Sfunc, def.Combinefunc, def.Invfunc)
	if def.Finalfunc != nil {
		exprs = append(exprs, def.Finalfunc)
	}
	for _, e := range exprs {
		if err := checkUdaExpr(ctx, "aggregate "+name, e); err != nil {
			return nil, err
		}
	}
	for _, e := range exprs {
		releaseUdaColumns(e)
	}
	if res.Moving != nil {
		if def.Moving, err = b.bindUdaDefinition(name, res.Moving, depth); err != nil {
			return nil, err
		}
	}
	return def, nil
}

// bindUdaLiteral binds an INITCOND, the text of the SQL literal CREATE
// AGGREGATE kept, as CREATE checked it: "select cast(<text> as STYPE)".
func (b *baseBinder) bindUdaLiteral(text string, depth int32) (*plan.Expr, error) {
	ctx := b.GetContext()
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select "+text, 1)
	if err != nil {
		return nil, err
	}
	defer stmt.Free()
	if sel, ok := stmt.(*tree.Select); ok {
		if clause, ok := sel.Select.(*tree.SelectClause); ok && len(clause.Exprs) == 1 {
			e := clause.Exprs[0].Expr
			literal := e
			if u, ok := e.(*tree.UnaryExpr); ok && u.Op == tree.UNARY_MINUS {
				literal = u.Expr
			}
			if _, ok := literal.(*tree.NumVal); ok {
				return b.impl.BindExpr(e, depth, false)
			}
		}
	}
	return nil, moerr.NewInvalidInputf(ctx, "aggregate INITCOND %s is not a literal", text)
}

// udaColumns are the columns of a function's arguments: the types of each
// group in turn, numbered from 0.
func udaColumns(groups ...[]types.Type) []*plan.Expr {
	var cols []*plan.Expr
	for _, group := range groups {
		for i := range group {
			pos := len(cols)
			cols = append(cols, &plan.Expr{
				Typ: makePlan2Type(&group[i]),
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: udaColumnRelPos,
					ColPos: int32(pos),
					Name:   fmt.Sprintf("$%d", pos+1),
				}},
			})
		}
	}
	return cols
}

// bindUdaFunc binds values calls of f, one for each of its values, over
// args. Each call gets its own copy of the columns.
func (b *baseBinder) bindUdaFunc(f *UdaFunc, args []*plan.Expr, values int, depth int32) ([]*plan.Expr, error) {
	ctx := b.GetContext()
	out := make([]*plan.Expr, values)
	for k := range out {
		callArgs := make([]*plan.Expr, len(args))
		for i := range args {
			callArgs[i] = DeepCopyExpr(args[i])
		}
		var expr *plan.Expr
		var err error
		if f.Ref.Builtin != "" {
			expr, err = BindFuncExprImplByPlanExpr(ctx, f.Ref.Builtin, callArgs)
		} else {
			expr, err = b.bindUdaUdfValue(f, callArgs, k, depth)
		}
		if err != nil {
			return nil, err
		}
		out[k] = expr
	}
	return out, nil
}

// bindUdaUdfValue binds value k (0-based) of a call of the UDF of f.
func (b *baseBinder) bindUdaUdfValue(f *UdaFunc, args []*plan.Expr, k int, depth int32) (*plan.Expr, error) {
	u := f.Udf
	values, err := u.ReturnValues()
	if err != nil {
		return nil, err
	}
	switch strings.ToLower(u.Language) {
	case string(tree.PYTHON):
		return b.bindPythonUdfCall(u, args, values, k)
	case string(tree.STARLARK), string(tree.JQ), string(tree.C), string(tree.LIB):
		return b.bindScriptUdf(u, args, values, k)
	case string(tree.SQL):
		astArgs := make([]tree.Expr, len(args))
		outer := b.valueOf
		b.valueOf = nil
		if values != nil {
			b.valueOf = &valueSelection{call: &tree.FuncExpr{Exprs: astArgs}, index: int64(k + 1)}
		}
		defer func() { b.valueOf = outer }()
		return bindFuncExprImplUdf(b, f.Ref.Name, u, astArgs, args, depth, b.builder.beginZeroScalarArguments())
	}
	return nil, moerr.NewInvalidArg(b.GetContext(), "function language", u.Language)
}

// checkUdaExpr checks that a definition's expression reads only the columns
// of its function: no column of the query, no query, parameter or variable.
// owner names the routine the definition belongs to ("aggregate d.f").
func checkUdaExpr(ctx context.Context, owner string, e *plan.Expr) error {
	switch x := e.Expr.(type) {
	case *plan.Expr_Col:
		if x.Col.RelPos != udaColumnRelPos {
			return moerr.NewInvalidInputf(ctx, "a function of %s reads column %s", owner, x.Col.Name)
		}
	case *plan.Expr_Sub, *plan.Expr_Corr:
		return moerr.NewInvalidInputf(ctx, "a function of %s runs a query", owner)
	case *plan.Expr_P, *plan.Expr_V:
		return moerr.NewInvalidInputf(ctx, "a function of %s reads a parameter or variable", owner)
	case *plan.Expr_F:
		for _, arg := range x.F.Args {
			if err := checkUdaExpr(ctx, owner, arg); err != nil {
				return err
			}
		}
	case *plan.Expr_List:
		for _, item := range x.List.List {
			if err := checkUdaExpr(ctx, owner, item); err != nil {
				return err
			}
		}
	}
	return nil
}

// releaseUdaColumns gives the columns of a checked expression their stored
// RelPos.
func releaseUdaColumns(e *plan.Expr) {
	switch x := e.Expr.(type) {
	case *plan.Expr_Col:
		x.Col.RelPos = 0
	case *plan.Expr_F:
		for _, arg := range x.F.Args {
			releaseUdaColumns(arg)
		}
	case *plan.Expr_List:
		for _, item := range x.List.List {
			releaseUdaColumns(item)
		}
	}
}

// The compiler contexts that wrap another forward its aggregates, as they
// forward ResolveViewUdf: an embedded CompilerContext hides the optional
// interface.

func isUdaOf(c CompilerContext, name, database string) (bool, error) {
	if r, ok := c.(UdaResolver); ok {
		return r.IsUda(name, database)
	}
	return false, nil
}

func resolveUdaOf(c CompilerContext, name string, args []*Expr, database string) (*function.Udf, error) {
	if r, ok := c.(UdaResolver); ok {
		return r.ResolveUda(name, args, database)
	}
	return nil, moerr.NewNotSupportedf(c.GetContext(), "function or operator '%s'", name)
}

func resolveViewUdfOf(c CompilerContext, name string, args []*Expr, database string) (*function.Udf, error) {
	if r, ok := c.(ViewUdfResolver); ok {
		return r.ResolveViewUdf(name, args, database)
	}
	return nil, moerr.NewNotSupportedf(c.GetContext(), "function or operator '%s'", name)
}

func (c *viewRegenerationContext) ResolveViewUdf(name string, args []*Expr, database string) (*function.Udf, error) {
	return resolveViewUdfOf(c.CompilerContext, name, args, database)
}

func (c *viewDependencyCaptureContext) ResolveViewUdf(name string, args []*Expr, database string) (*function.Udf, error) {
	return resolveViewUdfOf(c.CompilerContext, name, args, database)
}

func (c *graphDependencyContext) ResolveViewUdf(name string, args []*Expr, database string) (*function.Udf, error) {
	return resolveViewUdfOf(c.CompilerContext, name, args, database)
}

func (c *charsetConversionCompilerContext) ResolveViewUdf(name string, args []*Expr, database string) (*function.Udf, error) {
	return resolveViewUdfOf(c.CompilerContext, name, args, database)
}

func (c *tableDumpBindContext) ResolveViewUdf(name string, args []*Expr, database string) (*function.Udf, error) {
	return resolveViewUdfOf(c.CompilerContext, name, args, database)
}

func (c *viewRegenerationContext) IsUda(name, database string) (bool, error) {
	return isUdaOf(c.CompilerContext, name, database)
}

func (c *viewRegenerationContext) ResolveUda(name string, args []*Expr, database string) (*function.Udf, error) {
	return resolveUdaOf(c.CompilerContext, name, args, database)
}

func (c *viewSchemaCompiler) IsUda(name, database string) (bool, error) {
	return isUdaOf(c.CompilerContext, name, database)
}

func (c *viewSchemaCompiler) ResolveUda(name string, args []*Expr, database string) (*function.Udf, error) {
	return resolveUdaOf(c.CompilerContext, name, args, database)
}

func (c *viewDescriptionDependencyContext) IsUda(name, database string) (bool, error) {
	return isUdaOf(c.CompilerContext, name, database)
}

func (c *viewDescriptionDependencyContext) ResolveUda(name string, args []*Expr, database string) (*function.Udf, error) {
	u, err := resolveUdaOf(c.CompilerContext, name, args, database)
	if err == nil && u != nil {
		c.dependsOnUdf = true
	}
	return u, err
}

func (c *viewDependencyCaptureContext) IsUda(name, database string) (bool, error) {
	return isUdaOf(c.CompilerContext, name, database)
}

func (c *viewDependencyCaptureContext) ResolveUda(name string, args []*Expr, database string) (*function.Udf, error) {
	return resolveUdaOf(c.CompilerContext, name, args, database)
}

func (c *graphDependencyContext) IsUda(name, database string) (bool, error) {
	return isUdaOf(c.CompilerContext, name, database)
}

func (c *graphDependencyContext) ResolveUda(name string, args []*Expr, database string) (*function.Udf, error) {
	return resolveUdaOf(c.CompilerContext, name, args, database)
}

func (c *charsetConversionCompilerContext) IsUda(name, database string) (bool, error) {
	return isUdaOf(c.CompilerContext, name, database)
}

func (c *charsetConversionCompilerContext) ResolveUda(name string, args []*Expr, database string) (*function.Udf, error) {
	return resolveUdaOf(c.CompilerContext, name, args, database)
}

func (c *tableDumpBindContext) IsUda(name, database string) (bool, error) {
	return isUdaOf(c.CompilerContext, name, database)
}

func (c *tableDumpBindContext) ResolveUda(name string, args []*Expr, database string) (*function.Udf, error) {
	return resolveUdaOf(c.CompilerContext, name, args, database)
}

// bindUdaOrderBy binds the ORDER BY of astExpr, a call of the user-defined
// aggregate name bound as expr: its keys that are not arguments become
// arguments after the aggregate's own.
func (b *HavingBinder) bindUdaOrderBy(name string, astExpr *tree.FuncExpr, expr *plan.Expr, depth int32, isRoot bool) error {
	if len(astExpr.OrderBy) == 0 {
		return nil
	}
	fn := expr.GetF()
	cfg := fn.GetAggConfig().GetUda()
	argCount := len(fn.Args)
	keys, err := b.bindAggregateOrderBy(name, astExpr, fn, depth, isRoot)
	if err != nil || len(keys) == 0 {
		return err
	}
	cfg.ArgCount = uint32(argCount)
	cfg.Order = keys
	return nil
}
