// Copyright 2026 Matrix Origin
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

package frontend

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/stretchr/testify/require"
)

// catalogTestRoutine is a routine as routineCatalogSQL reads it.
type catalogTestRoutine struct {
	id                                                   int64
	args, body, language, rettype, db, modified, sqlMode string
	// revision is the routine's columns of pythonRevisionCatalogSQL, nil for
	// a routine that has no revision.
	revision []interface{}
	datID    interface{} // int64, or nil when the database has no row
}

// noRevision is the revision columns of a routine without a revision.
func noRevision() []interface{} {
	values := []interface{}{int64(0), int64(0), nil, "", "", int64(0), ""}
	for range 15 {
		values = append(values, nil)
	}
	return append(values, "DEFINER")
}

// namespaceValues are the values of r's namespace state, as
// routineNamespaceColumns selects them.
func (r catalogTestRoutine) namespaceValues() []interface{} {
	revision := r.revision
	text := func(i int, empty string) interface{} {
		if revision[i] == nil {
			return empty
		}
		return revision[i]
	}
	return []interface{}{r.args, r.body, r.language, r.rettype, r.db, r.sqlMode, revision[22],
		text(7, "[]"), text(9, ""), text(10, ""), text(11, ""), text(21, "")}
}

// routineCatalogResult is the result of routineCatalogSQL for routines.
func routineCatalogReadResult(routines ...catalogTestRoutine) *MysqlResultSet {
	result := &MysqlResultSet{}
	for range routineCatalogColumns {
		result.AddColumn(&MysqlColumn{})
	}
	for _, r := range routines {
		if r.revision == nil {
			r.revision = noRevision()
		}
		row := []interface{}{r.id, r.args, r.body, r.language, r.rettype, r.db, r.modified, r.sqlMode}
		row = append(row, r.revision...)
		row = append(row, r.datID)
		result.AddRow(append(row, r.namespaceValues()...))
	}
	return result
}

// readRoutinesLegacy makes the routine catalog of name in database one that
// predates routineCatalogSQL.
func readRoutinesLegacy(t *testing.T, background *backgroundExecTestWithHistory, compiler *TxnCompilerContext, name, database string) {
	t.Helper()
	background.sql2err[catalogSQLOf(t, compiler, name, database)] = moerr.NewBadFieldError(context.Background(), "active_revision", "f")
}

func catalogSQLOf(t *testing.T, compiler *TxnCompilerContext, name, database string) string {
	t.Helper()
	accountID, err := compiler.GetAccountId()
	require.NoError(t, err)
	return routineCatalogSQL(name, database, routineCatalogAccountID(accountID, compiler.GetSnapshot()), compiler.routineCatalogSnapshot())
}

// selectList is the select list of a single-table or joined SELECT.
func selectList(t *testing.T, query string) []string {
	t.Helper()
	query = strings.Join(strings.Fields(query), " ")
	start := strings.Index(query, "select ") + len("select ")
	depth, from := 0, -1
	for i := start; i < len(query) && from < 0; i++ {
		switch query[i] {
		case '(':
			depth++
		case ')':
			depth--
		case ' ':
			if depth == 0 && strings.HasPrefix(query[i:], " from ") {
				from = i
			}
		}
	}
	require.Positive(t, from)
	var cols []string
	depth, last := 0, start
	for i := start; i < from; i++ {
		switch query[i] {
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				cols = append(cols, strings.TrimSpace(query[last:i]))
				last = i + 1
			}
		}
	}
	return append(cols, strings.TrimSpace(query[last:from]))
}

func unqualified(cols []string) []string {
	out := make([]string, len(cols))
	for i, col := range cols {
		_, out[i], _ = strings.Cut(col, ".")
	}
	return out
}

func pick(cols []string, at []uint64) []string {
	out := make([]string, len(at))
	for i, col := range at {
		out[i] = cols[col]
	}
	return out
}

// The one read places the columns of each separate read where its decoder
// reads them.
func TestRoutineCatalogColumnsMatchTheSeparateReads(t *testing.T) {
	cols := selectList(t, routineCatalogSQL("f", "app", 0, nil))
	require.Len(t, cols, routineCatalogColumns)

	_, candidates := udfCatalogLookupKind(context.Background(), nil, "f", "app", false)
	require.Equal(t, selectList(t, candidates), unqualified(cols[:routineCatalogRevision]))
	require.Equal(t, selectList(t, pythonRevisionCatalogSQL(nil, 1)), cols[routineCatalogRevision:routineCatalogRevision+23])
	require.Equal(t, []string{"active_revision", "namespace_version", "security_type"}, unqualified(pick(cols, sqlRevisionHeadColumns)))
	require.Equal(t, []string{"f.security_type"}, pick(cols, sqlRevisionHeadColumns[2:]))
	require.Equal(t, []string{"revision", "args", "arg_types", "body", "rettype", "language",
		"definition_schema_version", "definition_fingerprint", "volatility", "null_policy", "security_type"},
		unqualified(pick(cols, sqlRevisionColumns)))
	for _, col := range pick(cols, sqlRevisionColumns) {
		require.True(t, strings.HasPrefix(col, "r."), col)
	}
	require.Equal(t, "f.return_descriptor", cols[routineCatalogDescriptor])
	require.Equal(t, "d.dat_id", cols[routineCatalogDatID])

	// Every namespace read selects the same values.
	namespace := selectList(t, "select "+routineNamespaceColumns+" from t")
	require.Equal(t, namespace, cols[routineCatalogNamespace:])
	require.Equal(t, namespace, selectList(t, routineNamespacesSQL([]uint64{1}, nil))[4:])
	validation := selectList(t, routinePlanCatalogSQL([]uint64{1}, 0))
	require.Equal(t, "selected.function_id", validation[routinePlanCatalogGroup])
	require.Equal(t, namespace, validation[routinePlanCatalogGroup+1:])
	// Validation reads at a snapshot by suffixing each "mo_catalog.<table> ".
	query := routinePlanCatalogSQL([]uint64{1}, 0)
	require.Equal(t, strings.Count(query, "mo_catalog."), strings.Count(query, "mo_catalog.mo_user_defined_function ")+
		strings.Count(query, "mo_catalog.mo_database ")+strings.Count(query, "mo_catalog.mo_function_revisions "))
	require.Equal(t, 4, strings.Count(query, "mo_catalog."))
}

// pythonCatalogTestRoutine is a Python routine with a valid revision.
func pythonCatalogTestRoutine(t *testing.T, id int64, args string) catalogTestRoutine {
	t.Helper()
	body := pythonCatalogTestBody(t, types.T_int64)
	decoded, err := function.DecodePythonRoutineBody(body)
	require.NoError(t, err)
	input, ret, signature, err := function.PythonSignatureMetadata(decoded.ArgTypes, decoded.ReturnDescriptors())
	require.NoError(t, err)
	fingerprint, err := function.PythonRoutineFingerprint(body)
	require.NoError(t, err)
	return catalogTestRoutine{
		id: id, args: args, body: body, language: "python", rettype: "bigint", db: "app", modified: "2026-09-20 00:00:00",
		revision: []interface{}{
			int64(1), int64(1), int64(1), input, ret, int64(udf.PythonSignatureKeySchemaVersion),
			signature, args, input, body, "python", "bigint", int64(udf.PythonDefinitionSchemaVersion),
			udf.PythonABIContract, udf.PythonAdapterVersion, udf.PythonSDKVersion, udf.NullCallHandler, "VOLATILE",
			fingerprint, decoded.ArtifactDigest, decoded.EnvironmentDigest, "INVOKER", "INVOKER",
		},
		datID: int64(88),
	}
}

func newRoutineCatalogTest(t *testing.T) (*TxnCompilerContext, *backgroundExecTestWithHistory) {
	ctx := defines.AttachAccountId(context.Background(), 0)
	ses := &Session{feSessionImpl: feSessionImpl{}}
	ses.SetAccountId(0)
	background := &backgroundExecTestWithHistory{}
	background.init()
	previous := NewBackgroundExec
	NewBackgroundExec = func(context.Context, FeSession, ...*BackgroundExecOption) BackgroundExec {
		return background
	}
	t.Cleanup(func() { NewBackgroundExec = previous })
	compiler := &TxnCompilerContext{execCtx: &ExecCtx{reqCtx: ctx, ses: ses}}
	compiler.SetDatabase("app")
	return compiler, background
}

func bigintArgs(n int) []*pbplan.Expr {
	argumentType := types.T_int64.ToType()
	args := make([]*pbplan.Expr, n)
	for i := range args {
		args[i] = &pbplan.Expr{Typ: plan2.MakePlan2Type(&argumentType)}
	}
	return args
}

func countExecuted(background *backgroundExecTestWithHistory, sql string) int {
	n := 0
	for _, executed := range background.executedSqls {
		if executed == sql {
			n++
		}
	}
	return n
}

// A statement reads a name once: IsUda and every call of it share the read,
// and a repeated call is resolved once.
func TestRoutineCatalogIsReadOnceAStatement(t *testing.T) {
	compiler, background := newRoutineCatalogTest(t)
	const args = `[{"name":"value","type":"bigint"}]`
	catalogSQL := catalogSQLOf(t, compiler, "f", "app")
	background.sql2result[catalogSQL] = routineCatalogReadResult(pythonCatalogTestRoutine(t, 44, args))

	end := compiler.beginRoutineCatalogMemo()
	found, err := compiler.IsUda("f", "app")
	require.NoError(t, err)
	require.False(t, found)
	first, err := compiler.ResolveUdf("f", bigintArgs(1))
	require.NoError(t, err)
	again, err := compiler.ResolveUdf("f", bigintArgs(1))
	require.NoError(t, err)
	require.Equal(t, first, again)
	require.NotSame(t, first, again, "each call gets its own copy")
	_, err = compiler.ResolveUdf("f", bigintArgs(2))
	require.ErrorContains(t, err, "No matching function")
	require.Equal(t, 1, countExecuted(background, catalogSQL))
	end()

	// The next statement reads the catalog again.
	_, err = compiler.ResolveUdf("f", bigintArgs(1))
	require.NoError(t, err)
	require.Equal(t, 2, countExecuted(background, catalogSQL))
}

// The one read resolves a routine as the separate reads of an older catalog
// resolve it, to the same namespace state.
func TestRoutineCatalogResolvesAsTheSeparateReads(t *testing.T) {
	const args = `[{"name":"value","type":"bigint"}]`
	routine := pythonCatalogTestRoutine(t, 44, args)
	sibling := catalogTestRoutine{id: 45, args: `[]`, body: "select 1", language: "sql", rettype: "bigint", db: "app", modified: "2026-09-20 00:00:00"}

	resolve := func(legacy bool) *function.Udf {
		compiler, background := newRoutineCatalogTest(t)
		catalogSQL := catalogSQLOf(t, compiler, "f", "app")
		if legacy {
			readRoutinesLegacy(t, background, compiler, "f", "app")
			_, candidateSQL := udfCatalogLookup(compiler.execCtx.reqCtx, nil, "f", "app")
			background.sql2result[candidateSQL] = resolveUdfCatalogResult(
				[]string{"function_id", "args", "body", "language", "rettype", "db", "modified_time", "sql_mode"},
				[]interface{}{routine.id, routine.args, routine.body, routine.language, routine.rettype, routine.db, routine.modified, routine.sqlMode},
			)
			background.sql2result[pythonRevisionCatalogSQL(nil, 44)] = resolveUdfCatalogResult(make([]string, 23), routine.revision)
			background.sql2result["select dat_id from mo_catalog.mo_database where datname = 'app' and account_id = 0;"] = singleInt64Result("dat_id", 88)
			routines := []catalogTestRoutine{routine, sibling}
			rows := make([][]interface{}, len(routines))
			for i, r := range routines {
				if r.revision == nil {
					r.revision = noRevision()
				}
				rows[i] = append([]interface{}{uint64(44), uint64(r.id), uint64(r.revision[0].(int64)), uint64(r.revision[1].(int64))},
					r.namespaceValues()...)
			}
			background.sql2result[routineNamespacesSQL([]uint64{44}, nil)] = namespaceRows(rows...)
		} else {
			background.sql2result[catalogSQL] = routineCatalogReadResult(routine, sibling)
		}
		resolved, err := compiler.ResolveUdf("f", bigintArgs(1))
		require.NoError(t, err)
		require.Equal(t, 1, countExecuted(background, catalogSQL))
		if !legacy {
			require.Len(t, background.executedSqls, 3, "begin, the read and commit: %v", background.executedSqls)
		}
		return resolved
	}
	one, separate := resolve(false), resolve(true)
	require.Equal(t, int64(44), one.FunctionID)
	require.Equal(t, uint64(1), one.Revision)
	require.Equal(t, uint64(88), one.DatabaseID)
	require.NotEmpty(t, one.NamespaceFingerprint)
	require.Equal(t, separate, one)
}

func TestRoutineCatalogFailsClosed(t *testing.T) {
	const args = `[{"name":"value","type":"bigint"}]`
	for _, tc := range []struct {
		name string
		edit func(*catalogTestRoutine)
		want string
	}{
		{"no database row", func(r *catalogTestRoutine) { r.datID = nil }, "routine database identity returned 0 rows"},
		{"tampered revision", func(r *catalogTestRoutine) { r.revision[18] = strings.Repeat("0", 64) }, "fingerprint mismatch"},
		{"head without its revision", func(r *catalogTestRoutine) {
			for i := 2; i < 22; i++ {
				if i != 3 && i != 4 && i != 5 && i != 6 {
					r.revision[i] = nil
				}
			}
		}, "invalid revision head"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			compiler, background := newRoutineCatalogTest(t)
			routine := pythonCatalogTestRoutine(t, 44, args)
			tc.edit(&routine)
			background.sql2result[catalogSQLOf(t, compiler, "f", "app")] = routineCatalogReadResult(routine)
			_, err := compiler.ResolveUdf("f", bigintArgs(1))
			require.ErrorContains(t, err, tc.want)
		})
	}

	// A SQL head that names a revision the read did not find.
	compiler, background := newRoutineCatalogTest(t)
	revision := noRevision()
	revision[0], revision[1] = int64(3), int64(3)
	background.sql2result[catalogSQLOf(t, compiler, "s", "app")] = routineCatalogReadResult(catalogTestRoutine{
		id: 7, args: args, body: "$1", language: "sql", rettype: "bigint", db: "app", modified: "2026-09-20 00:00:00",
		revision: revision, datID: int64(88),
	})
	_, err := compiler.ResolveUdf("s", bigintArgs(1))
	require.ErrorContains(t, err, "function 7 active revision returned 0 rows")
}
