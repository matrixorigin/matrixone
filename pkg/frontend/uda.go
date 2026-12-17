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

package frontend

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

// CREATE AGGREGATE stores a row of mo_user_defined_function of type
// AGGREGATE and language aggregate, with its revisions as for a function.
// See docs/rfcs/20261211_aggregate_framework_and_uda.md, section 5.2.

// initAggregate runs CREATE [OR REPLACE] AGGREGATE.
func initAggregate(ses *Session, execCtx *ExecCtx, tenant *TenantInfo, cf *tree.CreateFunction) (err error) {
	ctx := execCtx.reqCtx
	var dbName string
	if cf.Name.HasNoNameQualifier() {
		if ses.DatabaseNameIsEmpty() {
			return moerr.NewNoDBNoCtx()
		}
		dbName = ses.GetDatabaseName()
	} else {
		dbName = string(cf.Name.Name.SchemaName)
	}
	name := string(cf.Name.Name.ObjectName)
	if plan2.IsReservedFunctionName(strings.ToLower(name)) {
		return moerr.NewInvalidInputNoCtxf("%s is a builtin function; an aggregate cannot take its name", name)
	}

	fmtctx := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true))
	argList := make([]*function.Arg, len(cf.Args))
	typeList := make([]string, len(cf.Args))
	inputs := make([]types.Type, len(cf.Args))
	for i, arg := range cf.Args {
		decl := arg.(*tree.FunctionArgDecl)
		argList[i] = &function.Arg{Name: arg.GetName(fmtctx)}
		fmtctx.Reset()
		if decl.DefaultVal != nil {
			return moerr.NewInvalidInputNoCtx("an aggregate's arguments take no DEFAULT")
		}
		if typeList[i], err = plan2.GetFunctionArgTypeStrFromAst(arg); err != nil {
			return err
		}
		argList[i].Type = typeList[i]
		if inputs[i], err = plan2.GetFunctionTypeFromAst(decl.Type); err != nil {
			return err
		}
	}
	if len(inputs) == 0 {
		return moerr.NewInvalidInputNoCtx("an aggregate takes at least one argument")
	}
	argsJSON, err := json.Marshal(argList)
	if err != nil {
		return err
	}
	argTypes, err := userDefinedFunctionArgumentTypes(typeList)
	if err != nil {
		return err
	}

	opts := cf.Aggregate
	body, err := plan2.NewUdaBody(dbName, opts)
	if err != nil {
		return err
	}
	// Resolve the functions as a call binds them, outside the catalog
	// transaction, and pin each UDF's signature in the body.
	resolved, err := plan2.ResolveUda(ctx, ses.GetTxnCompileCtx(), body, inputs)
	if err != nil {
		return err
	}
	if err = plan2.ResolveUdaMoving(ctx, ses.GetTxnCompileCtx(), resolved); err != nil {
		return err
	}
	if err = checkUdaInitCond(ctx, ses, opts); err != nil {
		return err
	}
	encoded, err := plan2.EncodeUdaBody(body)
	if err != nil {
		return err
	}
	if len(encoded) > types.MaxStringSize {
		return moerr.NewInvalidInputNoCtxf("aggregate definition exceeds %d bytes", types.MaxStringSize)
	}
	definition := userDefinedFunctionDefinition{
		name:     name,
		args:     string(argsJSON),
		argTypes: argTypes,
		retType:  udaRetTypeName(resolved.Result),
		body:     encoded,
		lang:     plan2.UdaLanguage,
		sqlMode:  sessionSQLModeForParser(ses),
		dbName:   dbName,
	}

	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true})
	defer bh.Close()
	if err = bh.Exec(ctx, "begin;"); err != nil {
		return err
	}
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	dbExists, err := lockDatabaseForUDFCreation(ctx, bh, dbName)
	if err != nil {
		return err
	}
	if !dbExists {
		return moerr.NewBadDB(ctx, dbName)
	}
	if err = checkUdfNameKind(ctx, bh, name, dbName, udfKindAggregate); err != nil {
		return err
	}
	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, fmt.Sprintf(checkUdfExistence, name, dbName)); err != nil {
		return err
	}
	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return err
	}
	matchedIDs, err := matchUserDefinedFunctionCandidates(ctx, erArray, plan2.UdaLanguage, argTypes, "")
	if err != nil {
		return err
	}
	if len(matchedIDs) > 1 {
		return moerr.NewInvalidInputNoCtxf("aggregate %s has multiple catalog identities for the same signature", name)
	}
	if len(matchedIDs) == 1 {
		if !cf.Replace {
			return moerr.NewUDFAlreadyExistsNoCtx(name)
		}
		return persistUserDefinedFunction(ctx, bh, tenant, ses.GetTenantInfo().GetDefaultRoleID(), definition, &matchedIDs[0])
	}
	return persistUserDefinedFunction(ctx, bh, tenant, ses.GetTenantInfo().GetDefaultRoleID(), definition, nil)
}

// udaRetTypeName is the catalog rettype of an aggregate's result: the
// logical type name, as a function's.
func udaRetTypeName(t types.Type) string {
	name := strings.ToLower(t.Oid.String())
	if strings.HasPrefix(name, "decimal") {
		return "decimal"
	}
	return name
}

// checkUdaInitCond casts each INITCOND and MINITCOND literal to its state
// type, as a bind of the aggregate later does, so a value that does not
// convert fails the CREATE.
func checkUdaInitCond(ctx context.Context, ses *Session, opts *tree.AggregateOptions) error {
	if err := checkUdaInitCondOf(ctx, ses, opts, ""); err != nil || opts.Moving == nil {
		return err
	}
	return checkUdaInitCondOf(ctx, ses, opts.Moving, "M")
}

// checkUdaInitCondOf is checkUdaInitCond of opts, whose option names take
// prefix ("M" for the moving ones).
func checkUdaInitCondOf(ctx context.Context, ses *Session, opts *tree.AggregateOptions, prefix string) error {
	var casts []string
	for i, text := range plan2.UdaInitCond(opts) {
		if text == nil {
			continue
		}
		f := tree.NewFmtCtx(dialect.MYSQL)
		opts.SType[i].(*tree.T).InternalType.Format(f)
		casts = append(casts, fmt.Sprintf("cast(%s as %s)", *text, f.String()))
	}
	if len(casts) == 0 {
		return nil
	}
	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()
	if err := bh.Exec(ctx, "select "+strings.Join(casts, ", ")); err != nil {
		return moerr.NewInvalidInputNoCtxf("%sINITCOND does not convert to %sSTYPE: %v", prefix, prefix, err)
	}
	return nil
}

// newUdtfCatalogBody is the catalog body of a callback table function of
// database db with the return_descriptor descriptor. It resolves the
// functions as a call binds them, outside the catalog transaction, and pins
// each UDF's signature.
func newUdtfCatalogBody(ctx context.Context, ses *Session, db string, opts *tree.TableCallbacks, descriptor string) (string, error) {
	args, _, cols, err := plan2.TableUdfSignature(ctx, descriptor)
	if err != nil {
		return "", err
	}
	body, err := plan2.NewUdtfBody(db, opts, args, cols)
	if err != nil {
		return "", err
	}
	if _, err = plan2.ResolveUdtf(ctx, ses.GetTxnCompileCtx(), body, args, cols); err != nil {
		return "", err
	}
	encoded, err := plan2.EncodeUdtfBody(body)
	if err != nil {
		return "", err
	}
	if len(encoded) > types.MaxStringSize {
		return "", moerr.NewInvalidInputNoCtxf("table function definition exceeds %d bytes", types.MaxStringSize)
	}
	return encoded, nil
}

// udaDependentsSQL reads the account's aggregates and callback table
// functions, the routines that call functions by reference.
const udaDependentsSQL = "select db, name, body, language from mo_catalog.mo_user_defined_function where language in ('aggregate', 'callback');"

// udaDependent is an aggregate or a callback table function that calls a
// UDF.
type udaDependent struct {
	db, name, role string
	// kind is "aggregate" or "table function".
	kind string
	// want is what the UDF must return in its role; nil when unknown.
	want []types.Type
}

// udaDependents lists the aggregates and callback table functions of the
// account that call the UDF db.name of signature, the argument types its
// catalog row lists.
func udaDependents(ctx context.Context, bh BackgroundExec, db, name string, signature []string) ([]udaDependent, error) {
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, udaDependentsSQL); err != nil {
		return nil, err
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}
	var out []udaDependent
	for _, rs := range rows {
		if rs == nil {
			continue
		}
		for i := uint64(0); i < rs.GetRowCount(); i++ {
			var cols [4]string
			for c := range cols {
				if cols[c], err = rs.GetString(ctx, i, uint64(c)); err != nil {
					return nil, err
				}
			}
			dep := udaDependent{db: cols[0], name: cols[1]}
			var references func(func(string, *plan2.UdaFuncRef) bool)
			var want func(role string) []types.Type
			if plan2.IsCallbackTableUdf(cols[3]) {
				body, err := plan2.DecodeUdtfBody(cols[2])
				if err != nil {
					// A routine this binary cannot read calls nothing it can drop.
					continue
				}
				dep.kind, references, want = "table function", body.References, body.Returns
			} else {
				body, err := plan2.DecodeUdaBody(cols[2])
				if err != nil {
					continue
				}
				dep.kind, references, want = "aggregate", body.References, func(role string) []types.Type {
					return udaReturns(body, role)
				}
			}
			references(func(role string, ref *plan2.UdaFuncRef) bool {
				if ref.Db == db && strings.EqualFold(ref.Name, name) && slices.Equal(ref.Signature, signature) {
					d := dep
					d.role, d.want = role, want(role)
					out = append(out, d)
				}
				return true
			})
		}
	}
	return out, nil
}

// udaReturns is what the function of role in an aggregate returns: its
// definition's state, or for a FINALFUNC the result; a moving one (MSFUNC
// ...) the moving state. Nil when unknown.
func udaReturns(body *plan2.UdaBody, role string) []types.Type {
	if strings.HasSuffix(role, "FINALFUNC") {
		if body.Result == nil {
			return nil
		}
		return []types.Type{body.Result.Type()}
	}
	state := body
	if strings.HasPrefix(role, "M") {
		state = body.Moving
	}
	return state.StateTypes()
}

// checkUdaDependentsOnDrop refuses to drop a UDF an aggregate or a callback
// table function calls.
func checkUdaDependentsOnDrop(ctx context.Context, bh BackgroundExec, db, name string, signature []string) error {
	deps, err := udaDependents(ctx, bh, db, name, signature)
	if err != nil || len(deps) == 0 {
		return err
	}
	return moerr.NewInvalidInputNoCtxf("function %s.%s is the %s of %s %s.%s; drop the %s first",
		db, name, deps[0].role, deps[0].kind, deps[0].db, deps[0].name, deps[0].kind)
}

// checkUdaDependentsOnReplace refuses a CREATE OR REPLACE FUNCTION that
// changes what a function an aggregate or a callback table function calls
// returns: returns are the new definition's return types.
func checkUdaDependentsOnReplace(ctx context.Context, bh BackgroundExec, db, name string, signature []string, returns []types.Type) error {
	deps, err := udaDependents(ctx, bh, db, name, signature)
	if err != nil {
		return err
	}
	for _, dep := range deps {
		if dep.want == nil {
			continue
		}
		if len(dep.want) != len(returns) || !slices.EqualFunc(returns, dep.want, plan2.UdaSameType) {
			return moerr.NewInvalidInputNoCtxf(
				"function %s.%s is the %s of %s %s.%s; REPLACE cannot change what it returns",
				db, name, dep.role, dep.kind, dep.db, dep.name)
		}
	}
	return nil
}

// createFunctionReturnTypes is what a CREATE FUNCTION's function returns:
// its values, or its one type.
func createFunctionReturnTypes(cf *tree.CreateFunction) ([]types.Type, error) {
	values, err := multiReturnValues(cf)
	if err != nil {
		return nil, err
	}
	if values == nil {
		t, err := plan2.GetFunctionTypeFromAst(cf.ReturnType.SingleType())
		if err != nil {
			return nil, err
		}
		return []types.Type{t}, nil
	}
	out := make([]types.Type, len(values))
	for i, v := range values {
		out[i] = v.Type()
	}
	return out, nil
}
