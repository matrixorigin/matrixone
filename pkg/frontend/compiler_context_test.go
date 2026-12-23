// Copyright 2024 Matrix Origin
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
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

var _ plan2.ViewDependencyIdentityResolver = (*TxnCompilerContext)(nil)

type sequenceShowContext struct {
	plan2.CompilerContext
	sessionCtx *TxnCompilerContext
}

func (c sequenceShowContext) ClientProgramName() string {
	return c.sessionCtx.ClientProgramName()
}

func (c sequenceShowContext) Resolve(db, name string, snapshot *plan2.Snapshot, out *plan2.TableResolution) (*plan2.ObjectRef, *plan2.TableDef, error) {
	obj, def, err := c.CompilerContext.Resolve(db, name, snapshot, out)
	if def != nil && name == "nation" {
		def.TableType = catalog.SystemSequenceRel
		def.Createsql = "CREATE SEQUENCE nation"
	}
	return obj, def, err
}

func TestSequenceShowSession(t *testing.T) {
	fs := testutil.NewFS(nil)
	t.Cleanup(func() { fs.Close(context.Background()) })
	proc := testutil.NewProcess(t, testutil.WithFileService(fs))
	mock := plan2.NewMockCompilerContext(false, proc)
	client := func(program string) *Session {
		ses := &Session{}
		ses.setResponser(NewMysqlResp(&MysqlProtocolImpl{connectAttrs: map[string]string{"program_name": program}}))
		return ses
	}
	for _, tc := range []struct {
		name   string
		ses    FeSession
		reject bool
	}{
		{"background", &backSession{feSessionImpl: feSessionImpl{respr: defResper}}, false},
		{"replay", &backSession{feSessionImpl: feSessionImpl{respr: &setReplayResponder{}}}, false},
		{"mysql", client("mysql"), false},
		{"mysqldump", client("mysqldump"), true},
	} {
		ctx := sequenceShowContext{mock, &TxnCompilerContext{execCtx: &ExecCtx{ses: tc.ses}}}
		for _, sql := range []string{"show create table nation", "show fields from nation", "show columns from nation", "desc nation"} {
			t.Run(tc.name+"/"+sql, func(t *testing.T) {
				stmt, err := parsers.ParseOne(proc.Ctx, dialect.MYSQL, sql, 1)
				require.NoError(t, err)
				defer stmt.Free()
				_, err = plan2.BuildPlan(ctx, stmt, false, nil)
				if tc.reject {
					require.ErrorContains(t, err, "mysqldump cannot preserve sequence state")
				} else {
					require.NoError(t, err)
				}
			})
		}
	}
}

func TestTxnCompilerContextCurrentUserIdentity(t *testing.T) {
	ses := &Session{tenant: &TenantInfo{User: "ru30467_a", UserID: 42}}
	ctx := InitTxnCompilerContext("")
	ctx.execCtx = &ExecCtx{ses: ses}

	userID, err := ctx.GetCurrentUserID()
	require.NoError(t, err)
	require.Equal(t, uint32(42), userID)

	userName, err := ctx.GetCurrentUserName()
	require.NoError(t, err)
	require.Equal(t, "ru30467_a", userName)
}

func TestDropPlanForgetsOnlyConfirmedMissingTemporaryTable(t *testing.T) {
	for _, background := range []bool{false, true} {
		for _, temporary := range []string{"", "temporary "} {
			for _, failure := range []string{"relation", "database", "lookup_error"} {
				t.Run(fmt.Sprint(background)+temporary+failure, func(t *testing.T) {
					proc := testutil.NewProcess(t)
					ctrl := gomock.NewController(t)
					txnOp := mock_frontend.NewMockTxnOperator(ctrl)
					txnOp.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
					txnOp.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).AnyTimes()
					storage := mock_frontend.NewMockEngine(ctrl)
					db := mock_frontend.NewMockDatabase(ctrl)
					ses, _ := newObservedProtocolSession()
					ses.tempTables, ses.tempTablesRev = make(map[string]string), make(map[string]string)
					ses.txnHandler = InitTxnHandler("", storage, proc.Ctx, txnOp)
					ses.AddTempTable("mo_catalog", "stale", "physical")
					var dbErr error
					if failure == "database" {
						dbErr = moerr.NewBadDBNoCtx("mo_catalog")
					}
					if failure == "lookup_error" {
						dbErr = errors.New("storage unavailable")
					}
					storage.EXPECT().Database(gomock.Any(), "mo_catalog", txnOp).Return(db, dbErr).AnyTimes()
					db.EXPECT().Relation(gomock.Any(), "physical", nil).Return(nil, moerr.NewNoSuchTableNoCtx("mo_catalog", "physical")).AnyTimes()
					var planningSession FeSession = ses
					if background {
						planningSession = &backSession{feSessionImpl: feSessionImpl{upstream: ses, txnHandler: ses.txnHandler}}
					}
					tcc := &TxnCompilerContext{execCtx: &ExecCtx{reqCtx: proc.Ctx, ses: planningSession, proc: proc}}
					// A normal resolver read must never mutate session ownership.
					_, _, _ = tcc.Resolve("mo_catalog", "stale", nil, nil)
					_, exists := ses.GetTempTable("mo_catalog", "stale")
					require.True(t, exists)
					stmt, err := parsers.ParseOne(proc.Ctx, dialect.MYSQL, "drop "+temporary+"table mo_catalog.stale", 1)
					require.NoError(t, err)
					defer stmt.Free()
					_, err = plan2.BuildPlan(tcc, stmt, false, nil)
					if failure == "lookup_error" {
						require.ErrorIs(t, err, dbErr)
					} else if failure == "database" {
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadDB), "%v", err)
					} else {
						// meow-31451 contract: a confirmed-missing DROP TABLE fails
						// with the public 1051/42S02 error now. The alias-forget
						// side effect above keys on the resolver-level error, so
						// this change does not affect the forget semantics below.
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrDropNonExistsTable), "%v", err)
					}
					_, exists = ses.GetTempTable("mo_catalog", "stale")
					require.Equal(t, failure == "lookup_error", exists)
					require.Empty(t, ses.retiredTempTables)
					if !exists {
						ses.AddTempTable("mo_catalog", "stale", "physical")
						name, ok := ses.GetTempTable("mo_catalog", "stale")
						require.True(t, ok)
						require.Equal(t, "physical", name)
					}
				})
			}
		}
	}

}

func TestSubscriptionMetasFromSubInfos(t *testing.T) {
	metas, err := subscriptionMetasFromSubInfos(context.Background(), []*pubsub.SubInfo{
		{
			SubName:        "Zulu",
			PubAccountId:   42,
			PubAccountName: "publisher",
			PubName:        "pub_z",
			PubDbName:      "db_z",
			PubTables:      "t1,t2",
			Status:         pubsub.SubStatusNormal,
		},
		nil,
		{SubName: "deleted", Status: pubsub.SubStatusDeleted},
		{SubName: "unauthorized", Status: pubsub.SubStatusNotAuthorized},
		{SubName: "", Status: pubsub.SubStatusNormal},
		{
			SubName:        "alpha",
			PubAccountId:   7,
			PubAccountName: "publisher_b",
			PubName:        "pub_a",
			PubDbName:      "db_a",
			PubTables:      pubsub.TableAll,
			Status:         pubsub.SubStatusNormal,
		},
	})
	require.NoError(t, err)

	require.Equal(t, []*pbplan.SubscriptionMeta{
		{
			Name:        "pub_a",
			AccountId:   7,
			DbName:      "db_a",
			AccountName: "publisher_b",
			SubName:     "alpha",
			Tables:      pubsub.TableAll,
		},
		{
			Name:        "pub_z",
			AccountId:   42,
			DbName:      "db_z",
			AccountName: "publisher",
			SubName:     "Zulu",
			Tables:      "t1,t2",
		},
	}, metas)
}

func TestResolveUdfBindsExactPythonRevisionAndNamespace(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), 0)
	ses := &Session{feSessionImpl: feSessionImpl{}}
	ses.SetAccountId(0)
	background := &backgroundExecTestWithHistory{}
	background.init()
	previousNewBackgroundExec := NewBackgroundExec
	NewBackgroundExec = func(context.Context, FeSession, ...*BackgroundExecOption) BackgroundExec {
		return background
	}
	t.Cleanup(func() { NewBackgroundExec = previousNewBackgroundExec })

	body := pythonCatalogTestBody(t, types.T_int64)
	decoded, err := function.DecodePythonRoutineBody(body)
	require.NoError(t, err)
	logicalArgs := `[{"name":"value","type":"bigint"}]`
	compiler := &TxnCompilerContext{execCtx: &ExecCtx{reqCtx: ctx, ses: ses}}
	compiler.SetDatabase("app")
	// The separate reads of a catalog that predates the one read.
	readRoutinesLegacy(t, background, compiler, "f", "app")
	_, candidateSQL := udfCatalogLookup(ctx, nil, "f", "app")
	background.sql2result[candidateSQL] = resolveUdfCatalogResult(
		[]string{"function_id", "args", "body", "language", "rettype", "db", "modified_time", "sql_mode"},
		[]interface{}{int64(44), logicalArgs, body, "python", "bigint", "app", "2026-09-20 00:00:00", ""},
	)

	inputDescriptor, returnDescriptor, signatureFingerprint, err := function.PythonSignatureMetadata(decoded.ArgTypes, decoded.ReturnDescriptors())
	require.NoError(t, err)
	definitionFingerprint, err := function.PythonRoutineFingerprint(body)
	require.NoError(t, err)
	background.sql2result[pythonRevisionCatalogSQL(nil, 44)] = resolveUdfCatalogResult(
		[]string{
			"active_revision", "namespace_version", "revision", "canonical_input_descriptor", "return_descriptor",
			"signature_key_schema_version", "signature_fingerprint", "args", "arg_types", "body", "language",
			"rettype", "definition_schema_version", "abi_contract", "adapter_version", "sdk_version", "null_policy",
			"volatility", "definition_fingerprint", "artifact_digest", "environment_digest", "revision_security_type", "head_security_type",
		},
		[]interface{}{
			int64(1), int64(1), int64(1), inputDescriptor, returnDescriptor, int64(udf.PythonSignatureKeySchemaVersion),
			signatureFingerprint, logicalArgs, inputDescriptor, body, "python", "bigint", int64(udf.PythonDefinitionSchemaVersion),
			udf.PythonABIContract, udf.PythonAdapterVersion, udf.PythonSDKVersion, udf.NullCallHandler, "VOLATILE",
			definitionFingerprint, decoded.ArtifactDigest, decoded.EnvironmentDigest, "INVOKER", "INVOKER",
		},
	)
	background.sql2result["select dat_id from mo_catalog.mo_database where datname = 'app' and account_id = 0;"] = singleInt64Result("dat_id", 88)
	namespaceSQL := routineNamespacesSQL([]uint64{44}, nil)
	background.sql2result[namespaceSQL] = namespaceRows(namespaceMember(44, "candidate-state"))

	argumentType := types.T_int64.ToType()
	resolved, err := compiler.ResolveUdf("f", []*pbplan.Expr{{Typ: plan2.MakePlan2Type(&argumentType)}})
	require.NoError(t, err)
	require.Equal(t, int64(44), resolved.FunctionID)
	require.Equal(t, uint64(1), resolved.Revision)
	require.Equal(t, uint64(1), resolved.NamespaceVersion)
	require.Equal(t, uint64(88), resolved.DatabaseID)
	require.NotEmpty(t, resolved.NamespaceFingerprint)
	require.Equal(t, body, resolved.Body)
	require.False(t, resolved.LegacyPower)
	require.Equal(t, []types.Type{types.T_int64.ToType()}, resolved.ArgsType)
	require.Contains(t, background.executedSqls, candidateSQL)
	require.Contains(t, background.executedSqls, pythonRevisionCatalogSQL(nil, 44))
	require.Contains(t, background.executedSqls, namespaceSQL)
}

func TestResolveUdfKeepsLegacySQLRoutineReadableWithoutRevisionCatalog(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), 0)
	ses := &Session{feSessionImpl: feSessionImpl{}}
	ses.SetAccountId(0)
	background := &backgroundExecTestWithHistory{}
	background.init()
	previousNewBackgroundExec := NewBackgroundExec
	NewBackgroundExec = func(context.Context, FeSession, ...*BackgroundExecOption) BackgroundExec {
		return background
	}
	t.Cleanup(func() { NewBackgroundExec = previousNewBackgroundExec })

	compiler := &TxnCompilerContext{execCtx: &ExecCtx{reqCtx: ctx, ses: ses}}
	compiler.SetDatabase("app")
	background.sql2err[catalogSQLOf(t, compiler, "legacy_f", "app")] = errors.New("no such table: mo_function_revisions")
	_, candidateSQL := udfCatalogLookup(ctx, nil, "legacy_f", "app")
	background.sql2result[candidateSQL] = resolveUdfCatalogResult(
		[]string{"function_id", "args", "body", "language", "rettype", "db", "modified_time", "sql_mode"},
		[]interface{}{int64(52), `[{"name":"value","type":"bigint"}]`, "select value + 1", "sql", "bigint", "app", "2026-09-20 00:00:00", ""},
	)
	background.sql2err["select active_revision, namespace_version, security_type from mo_catalog.mo_user_defined_function where function_id = 52;"] = errors.New("no such table: mo_function_revisions")
	argumentType := types.T_int64.ToType()
	resolved, err := compiler.ResolveUdf("legacy_f", []*pbplan.Expr{{Typ: plan2.MakePlan2Type(&argumentType)}})
	require.NoError(t, err)
	require.Equal(t, int64(52), resolved.FunctionID)
	require.Equal(t, "sql", resolved.Language)
	require.Zero(t, resolved.Revision, "a legacy SQL definition stays on its existing body while the shared revision table is absent")
	require.Equal(t, []types.Type{types.T_int64.ToType()}, resolved.ArgsType)
	require.Contains(t, background.executedSqls, "select active_revision, namespace_version, security_type from mo_catalog.mo_user_defined_function where function_id = 52;")
}

func TestResolveUdfDecodesActiveSQLPowerRevision(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 0)
	ses := &Session{feSessionImpl: feSessionImpl{}}
	ses.SetAccountId(0)
	background := &backgroundExecTestWithHistory{}
	background.init()
	previousNewBackgroundExec := NewBackgroundExec
	NewBackgroundExec = func(context.Context, FeSession, ...*BackgroundExecOption) BackgroundExec {
		return background
	}
	t.Cleanup(func() { NewBackgroundExec = previousNewBackgroundExec })

	const (
		functionID = int64(52)
		args       = `[{"name":"value","type":"double"}]`
		argTypes   = `["double"]`
		sql        = "power($1,0.5)"
		retType    = "double"
	)
	compiler := &TxnCompilerContext{execCtx: &ExecCtx{reqCtx: ctx, ses: ses}}
	compiler.SetDatabase("app")
	catalogSQL := catalogSQLOf(t, compiler, "f", "app")
	_, candidateSQL := udfCatalogLookup(ctx, nil, "f", "app")
	headSQL := fmt.Sprintf("select active_revision, namespace_version, security_type from mo_catalog.mo_user_defined_function where function_id = %d;", functionID)
	background.sql2result[headSQL] = resolveUdfCatalogResult(
		[]string{"active_revision", "namespace_version", "security_type"}, []interface{}{int64(1), int64(1), "DEFINER"},
	)
	revisionSQL := fmt.Sprintf("select revision, args, arg_types, body, rettype, language, definition_schema_version, definition_fingerprint, volatility, null_policy, security_type from mo_catalog.mo_function_revisions where function_id = %d and revision = 1 and namespace_version = 1;", functionID)
	background.sql2result["select dat_id from mo_catalog.mo_database where datname = 'app' and account_id = 0;"] = singleInt64Result("dat_id", 88)
	background.sql2result[routineNamespacesSQL([]uint64{uint64(functionID)}, nil)] = namespaceRows(namespaceMember(uint64(functionID), "candidate-state"))

	for _, tc := range []struct {
		name, baseBody, revisionBody string
		legacy, radix                bool
	}{
		{"released revision", function.EncodeSQLUdfBody(sql), sql, true, false},
		{"current revision", sql, function.EncodeSQLUdfBody(sql), false, false},
		{"current radix and power revision", sql, function.EncodeSQLRadixBody(function.EncodeSQLUdfBody(sql), true), false, true},
		{"radix only revision", function.EncodeSQLUdfBody(sql), function.EncodeSQLRadixBody(sql, true), true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			background.sql2result[candidateSQL] = resolveUdfCatalogResult(
				[]string{"function_id", "args", "body", "language", "rettype", "db", "modified_time", "sql_mode"},
				[]interface{}{functionID, args, tc.baseBody, "sql", retType, "app", "2026-09-20 00:00:00", "ANSI_QUOTES"},
			)
			fingerprint, err := function.SQLRoutineFingerprint(tc.revisionBody, argTypes, retType)
			require.NoError(t, err)
			background.sql2result[revisionSQL] = resolveUdfCatalogResult(
				[]string{"revision", "args", "arg_types", "body", "rettype", "language", "definition_schema_version", "definition_fingerprint", "volatility", "null_policy", "security_type"},
				[]interface{}{int64(1), args, argTypes, tc.revisionBody, retType, "sql", int64(udf.SQLDefinitionSchemaVersion), fingerprint, "VOLATILE", udf.NullCallHandler, "DEFINER"},
			)
			// The one read, and the separate reads of an older catalog.
			background.sql2result[catalogSQL] = routineCatalogReadResult(catalogTestRoutine{
				id: functionID, args: args, body: tc.baseBody, language: "sql", rettype: retType, db: "app",
				modified: "2026-09-20 00:00:00", sqlMode: "ANSI_QUOTES", datID: int64(88),
				revision: []interface{}{int64(1), int64(1), int64(1), "", "", int64(0), "",
					args, argTypes, tc.revisionBody, "sql", retType, int64(udf.SQLDefinitionSchemaVersion),
					nil, nil, nil, udf.NullCallHandler, "VOLATILE", fingerprint, nil, nil, "DEFINER", "DEFINER"},
			})
			argType := types.T_float64.ToType()
			resolved, err := compiler.ResolveUdf("f", []*pbplan.Expr{{Typ: plan2.MakePlan2Type(&argType)}})
			require.NoError(t, err)
			delete(background.sql2result, catalogSQL)
			readRoutinesLegacy(t, background, compiler, "f", "app")
			separate, err := compiler.ResolveUdf("f", []*pbplan.Expr{{Typ: plan2.MakePlan2Type(&argType)}})
			require.NoError(t, err)
			separate.NamespaceFingerprint = resolved.NamespaceFingerprint // the mocks' namespaces differ
			require.Equal(t, resolved, separate)
			delete(background.sql2err, catalogSQL)
			require.Equal(t, functionID, resolved.FunctionID)
			require.Equal(t, uint64(1), resolved.Revision)
			require.Equal(t, sql, resolved.Body)
			require.Equal(t, tc.legacy, resolved.LegacyPower)
			require.Equal(t, tc.radix, resolved.RadixMagnitude)
			require.Equal(t, fingerprint, resolved.DefinitionFingerprint)
			require.NotNil(t, resolved.SQLMode)
			require.Equal(t, "ANSI_QUOTES", *resolved.SQLMode)
			call, err := resolved.GetRoutineCall()
			require.NoError(t, err)
			require.Equal(t, []byte(fingerprint), call.GetSql().DefinitionFingerprint)
		})
	}
}

func resolveUdfCatalogResult(columns []string, row []interface{}) *MysqlResultSet {
	result := &MysqlResultSet{}
	for index, name := range columns {
		column := &MysqlColumn{}
		column.SetName(name)
		if _, ok := row[index].(int64); ok {
			column.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
		} else {
			column.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
		}
		result.AddColumn(column)
	}
	result.AddRow(row)
	return result
}

func TestSubscriptionMetadataEnumerationObservesCancellation(t *testing.T) {
	wantErr := errors.New("stop subscription metadata enumeration")
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(wantErr)

	metas, err := subscriptionMetasFromSubInfos(ctx, []*pubsub.SubInfo{{
		SubName: "sub_db",
		Status:  pubsub.SubStatusNormal,
	}})
	require.ErrorIs(t, err, wantErr)
	require.Nil(t, metas)

	bh := &backgroundExecTest{}
	bh.init()
	visible, err := getVisibleSubscriptionMetadata(ctx, bh, []*pbplan.SubscriptionMeta{{
		SubName: "sub_db",
	}}, defines.MORPCVersion41)
	require.ErrorIs(t, err, wantErr)
	require.Nil(t, visible)
	require.Empty(t, bh.executedSQLs,
		"canceled metadata enumeration must stop before constructing and executing the visibility query")

	result := &MysqlResultSet{}
	result.AddRow([]interface{}{})
	_, err = extractSubInfosFromExecResult(ctx, []ExecResult{result})
	require.ErrorIs(t, err, wantErr)
	_, err = extractSubInfosFromExecResultOld(ctx, []ExecResult{result})
	require.ErrorIs(t, err, wantErr)
}

func TestActiveSubscriptionMetadataCandidatesAreBoundedAtCatalogQuery(t *testing.T) {
	columnCheckSQL := "select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_subs' and attname = 'sub_account_name'"

	for _, test := range []struct {
		name          string
		modernCatalog bool
		maxCandidates int
		rowCount      int
		wantError     bool
	}{
		{name: "exact boundary", modernCatalog: true, maxCandidates: 256, rowCount: 256},
		{name: "overflow sentinel", modernCatalog: true, maxCandidates: 256, rowCount: 257, wantError: true},
		{name: "no remaining budget", modernCatalog: true, maxCandidates: 0, rowCount: 1, wantError: true},
		{name: "rolling upgrade catalog", maxCandidates: 1, rowCount: 2, wantError: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			columnExists := &MysqlResultSet{}
			candidateSQL := getSubsSqlOld
			if test.modernCatalog {
				columnExists.AddRow([]interface{}{int64(1)})
				candidateSQL = getSubsSql
			}
			candidateSQL += fmt.Sprintf(
				" and sub_account_id = 7 and status = 0 and sub_name is not null and sub_name <> '' limit %d",
				test.maxCandidates+1,
			)
			candidates := subscriptionCandidateResult(test.rowCount, test.modernCatalog)
			bh := &backgroundExecTest{}
			bh.init()
			bh.sql2result[columnCheckSQL] = columnExists
			bh.sql2result[candidateSQL] = candidates

			ctx := defines.AttachAccountId(context.Background(), 7)
			got, err := getActiveSubInfosFromSubBounded(ctx, bh, test.maxCandidates)
			if test.wantError {
				require.ErrorContains(t, err, fmt.Sprintf(
					"candidate enumeration exceeds planning budget of %d branches", test.maxCandidates))
				require.Nil(t, got, "overflow must not expose the bounded prefix as partial metadata")
			} else {
				require.NoError(t, err)
				require.Len(t, got, test.maxCandidates)
			}
			require.Equal(t, []string{columnCheckSQL, candidateSQL}, bh.executedSQLs)
			require.Equal(t, []uint32{catalog.System_Account, catalog.System_Account}, bh.executionAccountIDs)
			require.NotContains(t, candidateSQL, " IN (",
				"catalog admission must happen before constructing the visibility-name list")

			if !test.wantError {
				metas, convertErr := subscriptionMetasFromSubInfos(ctx, got)
				require.NoError(t, convertErr)
				names := make([]string, 0, len(metas))
				for _, meta := range metas {
					names = append(names, escapeSQLString(meta.SubName))
				}
				visibilitySQL := subscriptionMetadataVisibilitySQL(
					strings.Join(names, ","), defines.MORPCVersion41,
				)
				bh.sql2result[visibilitySQL] = &MysqlResultSet{}
				visible, visibilityErr := getVisibleSubscriptionMetadata(
					ctx, bh, metas, defines.MORPCVersion41,
				)
				require.NoError(t, visibilityErr)
				require.Empty(t, visible)
				require.Len(t, bh.executedSQLs, 3)
				require.Equal(t, visibilitySQL, bh.executedSQLs[2])
				require.Equal(t, test.maxCandidates, strings.Count(visibilitySQL, "'sub_"),
					"visibility SQL must encode only the admitted bounded candidate set")
			}
		})
	}
}

func subscriptionCandidateResult(rowCount int, modernCatalog bool) *MysqlResultSet {
	result := &MysqlResultSet{}
	columnCount := 10
	if modernCatalog {
		columnCount = 12
	}
	for i := 0; i < columnCount; i++ {
		column := &MysqlColumn{}
		column.SetName(fmt.Sprintf("column_%d", i))
		result.AddColumn(column)
	}
	for i := 0; i < rowCount; i++ {
		row := []interface{}{
			int64(7), "subscriber", fmt.Sprintf("sub_%03d", i), "2026-09-02",
			int64(42), "publisher", "publication", "database", "*",
			"2026-09-02", "", int64(pubsub.SubStatusNormal),
		}
		if !modernCatalog {
			row = []interface{}{
				int64(7), fmt.Sprintf("sub_%03d", i), "2026-09-02", "publisher",
				"publication", "database", "*", "2026-09-02", "",
				int64(pubsub.SubStatusNormal),
			}
		}
		result.AddRow(row)
	}
	return result
}

func subscriptionPublisherAccountResult(rows ...[]interface{}) *MysqlResultSet {
	result := &MysqlResultSet{}
	for _, name := range []string{"account_id", "account_name"} {
		column := &MysqlColumn{}
		column.SetName(name)
		result.AddColumn(column)
	}
	for _, row := range rows {
		result.AddRow(row)
	}
	return result
}

func TestLegacySubscriptionMetadataResolvesPublisherAccountAtCatalogBoundary(t *testing.T) {
	columnCheckSQL := "select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_subs' and attname = 'sub_account_name'"
	candidateSQL := getSubsSqlOld +
		" and sub_account_id = 7 and status = 0 and sub_name is not null and sub_name <> '' limit 2"
	lookupSQL := subscriptionPublisherAccountLookupSQL([]string{"publisher"})

	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result[columnCheckSQL] = &MysqlResultSet{}
	bh.sql2result[candidateSQL] = subscriptionCandidateResult(1, false)
	bh.sql2result[lookupSQL] = subscriptionPublisherAccountResult(
		[]interface{}{int64(42), "publisher"},
	)

	ctx := defines.AttachAccountId(context.Background(), 7)
	got, err := getActiveSubInfosFromSubBounded(ctx, bh, 1)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, int32(42), got[0].PubAccountId)

	metas, err := subscriptionMetasFromSubInfos(ctx, got)
	require.NoError(t, err)
	require.Len(t, metas, 1)
	require.Equal(t, int32(42), metas[0].AccountId,
		"the resolved legacy publisher identity must reach the planner metadata")
	require.Equal(t, []string{columnCheckSQL, candidateSQL, lookupSQL}, bh.executedSQLs)
	require.Equal(t, []uint32{
		catalog.System_Account, catalog.System_Account, catalog.System_Account,
	}, bh.executionAccountIDs)
}

func TestLegacySubscriptionMetadataPublisherResolutionFailsClosed(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), 7)
	for _, test := range []struct {
		name       string
		lookupRows [][]interface{}
		wantError  string
	}{
		{
			name:      "missing account",
			wantError: "cannot resolve publication account publisher",
		},
		{
			name: "zero id for non-system account",
			lookupRows: [][]interface{}{
				{int64(0), "publisher"},
			},
			wantError: "invalid publication account id 0",
		},
		{
			name: "duplicate account identity",
			lookupRows: [][]interface{}{
				{int64(42), "publisher"},
				{int64(43), "publisher"},
			},
			wantError: "ambiguous publication account publisher",
		},
		{
			name: "unexpected account identity",
			lookupRows: [][]interface{}{
				{int64(42), "other"},
			},
			wantError: "unexpected publication account other",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			lookupSQL := subscriptionPublisherAccountLookupSQL([]string{"publisher"})
			bh := &backgroundExecTest{}
			bh.init()
			bh.sql2result[lookupSQL] = subscriptionPublisherAccountResult(test.lookupRows...)
			subInfos := []*pubsub.SubInfo{{
				SubName: "sub_db", PubAccountName: "publisher",
			}}

			err := resolveMissingSubscriptionPublisherAccountIDs(ctx, bh, subInfos)
			require.ErrorContains(t, err, test.wantError)
			require.Equal(t, int32(0), subInfos[0].PubAccountId,
				"failed resolution must not leave a partially usable publisher identity")
			require.Equal(t, []string{lookupSQL}, bh.executedSQLs)
			require.Equal(t, []uint32{catalog.System_Account}, bh.executionAccountIDs)
		})
	}
}

func TestLegacySubscriptionMetadataPublisherResolutionIsBatched(t *testing.T) {
	const publisherCount = subscriptionPublisherAccountLookupBatchSize + 1
	subInfos := make([]*pubsub.SubInfo, 0, publisherCount+1)
	accountNames := make([]string, 0, publisherCount)
	for i := 0; i < publisherCount; i++ {
		accountName := fmt.Sprintf("publisher_%03d", i)
		accountNames = append(accountNames, accountName)
		subInfos = append(subInfos, &pubsub.SubInfo{
			SubName: fmt.Sprintf("sub_%03d", i), PubAccountName: accountName,
		})
	}
	// The real system publisher legitimately owns account id 0 and needs no
	// catalog lookup. It also proves that zero is not used as an unresolved
	// sentinel without considering the publisher name.
	subInfos = append(subInfos, &pubsub.SubInfo{
		SubName: "sys_sub", PubAccountName: sysAccountName,
	})

	firstBatch := accountNames[:subscriptionPublisherAccountLookupBatchSize]
	secondBatch := accountNames[subscriptionPublisherAccountLookupBatchSize:]
	firstSQL := subscriptionPublisherAccountLookupSQL(firstBatch)
	secondSQL := subscriptionPublisherAccountLookupSQL(secondBatch)
	firstRows := make([][]interface{}, 0, len(firstBatch))
	for i, accountName := range firstBatch {
		firstRows = append(firstRows, []interface{}{int64(i + 1), accountName})
	}
	secondRows := [][]interface{}{{int64(publisherCount), secondBatch[0]}}

	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result[firstSQL] = subscriptionPublisherAccountResult(firstRows...)
	bh.sql2result[secondSQL] = subscriptionPublisherAccountResult(secondRows...)

	err := resolveMissingSubscriptionPublisherAccountIDs(
		defines.AttachAccountId(context.Background(), 7), bh, subInfos,
	)
	require.NoError(t, err)
	require.Equal(t, []string{firstSQL, secondSQL}, bh.executedSQLs)
	require.Equal(t, []uint32{catalog.System_Account, catalog.System_Account}, bh.executionAccountIDs)
	require.Contains(t, firstSQL, " limit 65")
	require.Contains(t, secondSQL, " limit 2")
	for i := 0; i < publisherCount; i++ {
		require.Equal(t, int32(i+1), subInfos[i].PubAccountId)
	}
	require.Equal(t, int32(sysAccountID), subInfos[publisherCount].PubAccountId)
}

func TestLegacySubscriptionMetadataPublisherResolutionDoesNotPartiallyMutateAcrossBatches(t *testing.T) {
	const publisherCount = subscriptionPublisherAccountLookupBatchSize + 1
	subInfos := make([]*pubsub.SubInfo, 0, publisherCount)
	accountNames := make([]string, 0, publisherCount)
	for i := 0; i < publisherCount; i++ {
		accountName := fmt.Sprintf("publisher_%03d", i)
		accountNames = append(accountNames, accountName)
		subInfos = append(subInfos, &pubsub.SubInfo{
			SubName: fmt.Sprintf("sub_%03d", i), PubAccountName: accountName,
		})
	}

	firstBatch := accountNames[:subscriptionPublisherAccountLookupBatchSize]
	secondBatch := accountNames[subscriptionPublisherAccountLookupBatchSize:]
	firstSQL := subscriptionPublisherAccountLookupSQL(firstBatch)
	secondSQL := subscriptionPublisherAccountLookupSQL(secondBatch)
	firstRows := make([][]interface{}, 0, len(firstBatch))
	for i, accountName := range firstBatch {
		firstRows = append(firstRows, []interface{}{int64(i + 1), accountName})
	}

	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result[firstSQL] = subscriptionPublisherAccountResult(firstRows...)
	bh.sql2result[secondSQL] = subscriptionPublisherAccountResult()

	err := resolveMissingSubscriptionPublisherAccountIDs(
		defines.AttachAccountId(context.Background(), 7), bh, subInfos,
	)
	require.ErrorContains(t, err, "cannot resolve publication account publisher_064")
	require.Equal(t, []string{firstSQL, secondSQL}, bh.executedSQLs)
	for _, subInfo := range subInfos {
		require.Equal(t, int32(0), subInfo.PubAccountId,
			"a late batch failure must not publish identities from an earlier successful batch")
	}
}

func TestLegacySubscriptionMetadataPublisherResolutionObservesCancellation(t *testing.T) {
	wantErr := errors.New("stop legacy publisher identity resolution")
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(wantErr)
	bh := &backgroundExecTest{}
	bh.init()
	err := resolveMissingSubscriptionPublisherAccountIDs(ctx, bh, []*pubsub.SubInfo{{
		SubName: "sub_db", PubAccountName: "publisher",
	}})
	require.ErrorIs(t, err, wantErr)
	require.Empty(t, bh.executedSQLs)
}

func TestGetVisibleSubscriptionMetadata(t *testing.T) {
	metas := []*pbplan.SubscriptionMeta{
		{SubName: "all_visible", AccountId: 1, DbName: "pub_a", Tables: "*"},
		{SubName: "table_visible", AccountId: 2, DbName: "pub_b", Tables: "t1,t2"},
		{SubName: "hidden", AccountId: 3, DbName: "pub_c", Tables: "*"},
	}
	query := subscriptionMetadataVisibilitySQL(
		escapeSQLString("all_visible")+","+
			escapeSQLString("hidden")+","+
			escapeSQLString("table_visible"),
		defines.MORPCVersion41,
	)
	result := &MysqlResultSet{}
	for _, name := range []string{"datname", "all_tables", "table_id"} {
		column := &MysqlColumn{}
		column.SetName(name)
		result.AddColumn(column)
	}
	result.AddRow([]interface{}{"all_visible", int64(1), uint64(0)})
	result.AddRow([]interface{}{"table_visible", int64(1), uint64(0)})
	result.AddRow([]interface{}{"unknown", int64(1), uint64(0)})

	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result[query] = result
	got, err := getVisibleSubscriptionMetadata(
		context.Background(), bh, metas, defines.MORPCVersion41,
	)
	require.NoError(t, err)
	require.Equal(t, []*plan2.SubscriptionMetadata{
		{Meta: metas[0], AllTablesVisible: true},
		{Meta: metas[1], AllTablesVisible: true},
	}, got)
	require.Equal(t, []string{query}, bh.executedSQLs)
	require.Contains(t, query, "SELECT role_id FROM mo_current_roles() role_closure")
	require.Contains(t, query, "db.owner IN")
	require.NotContains(t, query, "rp.privilege_level IN ('d.t','t')")
	require.NotContains(t, query, "tbl.account_id")
}

func TestSubscriptionMetadataVisibilitySQLUsesRollingUpgradeFallback(t *testing.T) {
	query := subscriptionMetadataVisibilitySQL("'sub_db'", defines.MORPCVersion35)
	require.NotContains(t, query, "mo_current_roles()")
	require.Contains(t, query, "SELECT current_role_id() UNION")
	require.Contains(t, query, "FROM mo_catalog.mo_role_grant rg")
	require.Contains(t, query, "rg.grantee_id = current_role_id()")
}

func TestExecCtxWithRootSQLRestoresScopedValues(t *testing.T) {
	ses := &Session{}
	ses.SetSql("session SQL")
	execCtx := &ExecCtx{ses: ses}
	tcc := &TxnCompilerContext{execCtx: execCtx}
	wantErr := errors.New("stop")

	require.NoError(t, execCtx.withRootSQL("outer SQL", func() error {
		require.Equal(t, "outer SQL", tcc.GetRootSql())
		require.ErrorIs(t, execCtx.withRootSQL("inner SQL", func() error {
			require.Equal(t, "inner SQL", tcc.GetRootSql())
			return wantErr
		}), wantErr)
		require.Equal(t, "outer SQL", tcc.GetRootSql())
		return nil
	}))
	require.Equal(t, "session SQL", tcc.GetRootSql())
}

func TestExecCtxWithRootSQLRestoresAfterPanic(t *testing.T) {
	ses := &Session{}
	ses.SetSql("session SQL")
	execCtx := &ExecCtx{ses: ses}
	tcc := &TxnCompilerContext{execCtx: execCtx}

	require.PanicsWithValue(t, "boom", func() {
		_ = execCtx.withRootSQL("prepared SQL", func() error {
			require.Equal(t, "prepared SQL", tcc.GetRootSql())
			panic("boom")
		})
	})
	require.Equal(t, "session SQL", tcc.GetRootSql())
}

func TestExecCtxCloseClearsRootSQLOverride(t *testing.T) {
	rootSQL := "prepared SQL"
	execCtx := &ExecCtx{rootSQLOverride: &rootSQL}
	execCtx.Close()
	require.Nil(t, execCtx.rootSQLOverride)
}

func TestRecoverTableDefForPlanMigratesLegacyHex(t *testing.T) {
	proc := testutil.NewProcess(t)
	rt := moruntime.ServiceRuntime(proc.GetService())
	defer rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion74)

	hexExpr := &pbplan.Expr{Typ: plan2.MakePlan2Type(&types.Type{Oid: types.T_varchar}), Expr: &pbplan.Expr_F{
		F: &pbplan.Function{
			Func: &pbplan.ObjectRef{Obj: function.EncodeOverloadID(function.HEX, 5), ObjName: "hex"},
			Args: []*pbplan.Expr{plan2.MakePlan2Float64ConstExprWithType(14.5)},
		},
	}}
	tableDef := &pbplan.TableDef{DbName: "db", Checks: []*pbplan.CheckDef{{Check: hexExpr}}}
	tcc := &TxnCompilerContext{execCtx: &ExecCtx{reqCtx: context.Background(), proc: proc}}

	require.NoError(t, tcc.recoverLegacyTinyText(context.Background(), "db", tableDef, nil, nil))
	_, overloadID := function.DecodeOverloadID(tableDef.Checks[0].Check.GetF().GetFunc().GetObj())
	require.Equal(t, int32(function.HexFloat64Overload), overloadID)
}

func TestCollationMetadataResolveRejectsBeforeLegacyRecovery(t *testing.T) {
	for _, catalogDef := range []*pbplan.TableDef{
		{Cols: []*pbplan.ColDef{{Name: "v", Typ: pbplan.Type{Id: int32(types.T_varchar), Charset: 4, CollationVersion: 1}}}},
		{DefaultCharset: 3, CollationVersion: 1},
		{KeyFormat: 1},
		{Indexes: []*pbplan.IndexDef{{KeyFormat: 1}}},
	} {
		proc := testutil.NewProcess(t)
		ctrl := gomock.NewController(t)
		txnOp := mock_frontend.NewMockTxnOperator(ctrl)
		storage := mock_frontend.NewMockEngine(ctrl)
		relation := mock_frontend.NewMockRelation(ctrl)
		storage.EXPECT().GetRelationById(gomock.Any(), txnOp, uint64(42)).Return("db", "t", relation, nil)
		relation.EXPECT().GetTableDef(gomock.Any()).Return(catalogDef)
		ses, _ := newObservedProtocolSession()
		ses.txnHandler = InitTxnHandler("", storage, proc.Ctx, txnOp)
		tcc := &TxnCompilerContext{execCtx: &ExecCtx{reqCtx: proc.Ctx, ses: ses, proc: proc}}
		before, err := catalogDef.Marshal()
		require.NoError(t, err)
		obj, resolved, err := tcc.ResolveById(42, nil)
		require.ErrorContains(t, err, "disabled")
		require.Nil(t, obj)
		require.Nil(t, resolved)
		after, err := catalogDef.Marshal()
		require.NoError(t, err)
		require.Equal(t, before, after)
	}
}

func TestResolveByIdPreservesUnassignableLegacyHexDefault(t *testing.T) {
	proc := testutil.NewProcess(t)
	rt := moruntime.ServiceRuntime(proc.GetService())
	previous, present := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion74)
	t.Cleanup(func() {
		if present {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, previous)
		} else {
			rt.CompareAndDeleteGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion74)
		}
	})
	typ := pbplan.Type{Id: int32(types.T_decimal64), Width: 5, Scale: 1}
	catalogDef := &pbplan.TableDef{DbName: "db", Name: "t", Cols: []*pbplan.ColDef{{Name: "v", Typ: typ,
		Default: &pbplan.Default{OriginString: "(hex(cast(15.5 as double)))", Expr: &pbplan.Expr{Typ: typ,
			Expr: &pbplan.Expr_Lit{Lit: &pbplan.Literal{Value: &pbplan.Literal_Decimal64Val{
				Decimal64Val: &pbplan.Decimal64{A: 100},
			}}},
		}},
	}}}
	wire, err := catalogDef.Marshal()
	require.NoError(t, err)
	ctrl := gomock.NewController(t)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	storage := mock_frontend.NewMockEngine(ctrl)
	relation := mock_frontend.NewMockRelation(ctrl)
	storage.EXPECT().GetRelationById(gomock.Any(), txnOp, uint64(42)).Return("db", "t", relation, nil).Times(2)
	relation.EXPECT().GetTableDef(gomock.Any()).Return(catalogDef).Times(2)
	ses, _ := newObservedProtocolSession()
	ses.txnHandler = InitTxnHandler("", storage, proc.Ctx, txnOp)
	tcc := &TxnCompilerContext{execCtx: &ExecCtx{reqCtx: proc.Ctx, ses: ses, proc: proc}}
	for range 2 {
		obj, resolved, err := tcc.ResolveById(42, nil)
		require.NoError(t, err)
		require.Equal(t, "t", obj.ObjName)
		require.Equal(t, int64(100), resolved.Cols[0].Default.Expr.GetLit().GetDecimal64Val().A)
		require.Same(t, catalogDef.Cols[0].Default, resolved.Cols[0].Default)
	}
	after, err := catalogDef.Marshal()
	require.NoError(t, err)
	require.Equal(t, wire, after)
}

func TestResolveByIdNormalizesPersistedDecimalCoercions(t *testing.T) {
	data, err := os.ReadFile("../sql/plan/testdata/legacy_decimal_catalog_63a964a82f.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	for _, name := range []string{"signed_compare", "generated_compare"} {
		t.Run(name, func(t *testing.T) {
			catalogDef := new(pbplan.TableDef)
			require.NoError(t, catalogDef.Unmarshal(fixtures[name]))
			wire, err := catalogDef.Marshal()
			require.NoError(t, err)
			ctrl := gomock.NewController(t)
			proc := testutil.NewProcess(t)
			requestCtx := proc.GetTopContext()
			pipelineCtx, cancel := context.WithCancel(requestCtx)
			cancel()
			proc.Ctx = pipelineCtx // A completed pipeline must not cancel the next compilation.
			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			storage := mock_frontend.NewMockEngine(ctrl)
			relation := mock_frontend.NewMockRelation(ctrl)
			storage.EXPECT().GetRelationById(gomock.Any(), txnOp, uint64(42)).Return("db", "legacy_cmp", relation, nil).Times(2)
			relation.EXPECT().GetTableDef(gomock.Any()).Return(catalogDef).Times(2)
			ses, _ := newObservedProtocolSession()
			ses.txnHandler = InitTxnHandler("", storage, requestCtx, txnOp)
			tcc := &TxnCompilerContext{execCtx: &ExecCtx{reqCtx: requestCtx, ses: ses, proc: proc}}
			for range 2 {
				_, resolved, err := tcc.ResolveById(42, nil)
				require.NoError(t, err)
				var expr *pbplan.Expr
				if name == "signed_compare" {
					require.NotSame(t, catalogDef.Checks[0], resolved.Checks[0])
					expr = resolved.Checks[0].Check
				} else {
					require.NotSame(t, catalogDef.Cols[2], resolved.Cols[2])
					expr = resolved.Cols[2].GeneratedCol.Expr
				}
				for _, arg := range expr.GetF().Args {
					require.Equal(t, int32(types.T_decimal128), arg.Typ.Id)
					require.Equal(t, int32(19), arg.Typ.Width)
				}
			}
			after, err := catalogDef.Marshal()
			require.NoError(t, err)
			require.Equal(t, wire, after)
		})
	}
}

func TestDatabaseExistsSuppressesOnlyExpectedEOBLog(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := context.Background()
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	storage := mock_frontend.NewMockEngine(ctrl)
	storage.EXPECT().Database(gomock.Any(), "invisible", txnOp).
		Return(nil, moerr.GetOkExpectedEOB())
	realErr := moerr.NewInternalErrorNoCtx("database lookup failed")
	storage.EXPECT().Database(gomock.Any(), "broken", txnOp).
		Return(nil, realErr)

	ses, logs := newObservedProtocolSession()
	ses.txnHandler = InitTxnHandler("", storage, ctx, txnOp)
	tcc := &TxnCompilerContext{execCtx: &ExecCtx{reqCtx: ctx, ses: ses}}

	require.False(t, tcc.DatabaseExists("invisible", nil))
	require.Equal(t, 0, logs.Len())

	require.False(t, tcc.DatabaseExists("broken", nil))
	require.Equal(t, 1, logs.Len())
	require.Equal(t, "Failed to get database", logs.All()[0].Message)
}

func TestResolveSubscriptionViewByIDUsesSnapshot(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := defines.AttachAccountId(context.Background(), 7)
	current := mock_frontend.NewMockTxnOperator(ctrl)
	historical := mock_frontend.NewMockTxnOperator(ctrl)
	current.EXPECT().Txn().Return(txn.TxnMeta{SnapshotTS: timestamp.Timestamp{PhysicalTime: 100}})
	current.EXPECT().CloneSnapshotOp(timestamp.Timestamp{PhysicalTime: 50}).Return(historical)
	storage := mock_frontend.NewMockEngine(ctrl)
	relation := mock_frontend.NewMockRelation(ctrl)
	storage.EXPECT().GetRelationById(gomock.Any(), historical, uint64(42)).DoAndReturn(
		func(got context.Context, _ client.TxnOperator, _ uint64) (string, string, engine.Relation, error) {
			accountID, err := defines.GetAccountId(got)
			require.NoError(t, err)
			require.Equal(t, uint32(23), accountID)
			return "pub", "v", relation, nil
		})
	relation.EXPECT().GetTableDef(gomock.Any()).Return(&pbplan.TableDef{Name: "v"})
	ses, _ := newObservedProtocolSession()
	ses.txnHandler = InitTxnHandler("", storage, ctx, current)
	compiler := &TxnCompilerContext{execCtx: &ExecCtx{reqCtx: ctx, ses: ses}}
	compiler.SetSnapshot(&pbplan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 50}})
	obj, def, err := compiler.ResolveSubscriptionTableById(42, &pbplan.SubscriptionMeta{AccountId: 23})
	require.NoError(t, err)
	require.Equal(t, "v", obj.ObjName)
	require.Equal(t, "v", def.Name)
}

func TestResolveViewDependencyAccount(t *testing.T) {
	ses := &Session{}
	ses.SetTenantInfo(&TenantInfo{TenantID: 7})
	ses.SetAccountId(7)
	tcc := &TxnCompilerContext{execCtx: &ExecCtx{ses: ses}}

	for _, test := range []struct {
		name     string
		obj      *pbplan.ObjectRef
		tableDef *pbplan.TableDef
		snapshot *pbplan.Snapshot
		want     uint32
	}{
		{name: "ordinary tenant table", obj: &pbplan.ObjectRef{SchemaName: "db", ObjName: "t"}, want: 7},
		{name: "snapshot tenant", obj: &pbplan.ObjectRef{SchemaName: "db", ObjName: "t"},
			snapshot: &pbplan.Snapshot{Tenant: &pbplan.SnapshotTenant{TenantID: 8}}, want: 8},
		{name: "subscription publisher", obj: &pbplan.ObjectRef{SchemaName: "db", ObjName: "t",
			PubInfo: &pbplan.PubInfo{TenantId: 9}}, want: 9},
		{name: "subscription overrides snapshot", obj: &pbplan.ObjectRef{SchemaName: "db", ObjName: "t",
			PubInfo: &pbplan.PubInfo{TenantId: 9}},
			snapshot: &pbplan.Snapshot{Tenant: &pbplan.SnapshotTenant{TenantID: 8}}, want: 9},
		{name: "cluster table", obj: &pbplan.ObjectRef{SchemaName: catalog.MO_CATALOG, ObjName: "cluster_table"}, want: 0},
		{name: "SYS-only ordinary CDC snapshot table keeps tenant context",
			obj: &pbplan.ObjectRef{SchemaName: catalog.MO_CATALOG, ObjName: catalog.MO_CDC_SNAPSHOT}, want: 7},
		{name: "relation kind alone keeps tenant context", obj: &pbplan.ObjectRef{SchemaName: "db", ObjName: "cluster_table"},
			tableDef: &pbplan.TableDef{TableType: catalog.SystemClusterRel}, want: 7},
		{name: "publication overrides generic cluster name", obj: &pbplan.ObjectRef{
			SchemaName: catalog.MO_CATALOG, ObjName: "cluster_table",
			PubInfo: &pbplan.PubInfo{TenantId: 9}}, want: 9},
		{name: "statement info", obj: &pbplan.ObjectRef{SchemaName: catalog.MO_SYSTEM, ObjName: catalog.MO_STATEMENT}, want: 0},
		{name: "system relation overrides publisher", obj: &pbplan.ObjectRef{SchemaName: catalog.MO_SYSTEM,
			ObjName: catalog.MO_STATEMENT, PubInfo: &pbplan.PubInfo{TenantId: 9}}, want: 0},
		{name: "metric", obj: &pbplan.ObjectRef{SchemaName: catalog.MO_SYSTEM_METRICS, ObjName: catalog.MO_METRIC}, want: 0},
		{name: "sql statement cu", obj: &pbplan.ObjectRef{SchemaName: catalog.MO_SYSTEM_METRICS, ObjName: catalog.MO_SQL_STMT_CU}, want: 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			tableDef := test.tableDef
			if tableDef == nil {
				tableDef = &pbplan.TableDef{}
			}
			got, err := tcc.ResolveViewDependencyAccount(test.obj, tableDef, test.snapshot)
			require.NoError(t, err)
			require.Equal(t, test.want, got)
		})
	}
}

func TestResolveIndexTableByRefUsesPublisherDatabase(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := defines.AttachAccountId(context.Background(), 7)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	storage := mock_frontend.NewMockEngine(ctrl)
	database := mock_frontend.NewMockDatabase(ctrl)
	relation := mock_frontend.NewMockRelation(ctrl)

	storage.EXPECT().Database(gomock.Any(), "publisher_db", txnOp).DoAndReturn(
		func(gotCtx context.Context, _ string, _ client.TxnOperator) (engine.Database, error) {
			accountID, err := defines.GetAccountId(gotCtx)
			require.NoError(t, err)
			require.Equal(t, uint32(42), accountID)
			return database, nil
		},
	).Times(2)
	database.EXPECT().Relation(gomock.Any(), "__mo_index_secondary_events", gomock.Nil()).
		Return(relation, nil).Times(2)
	relation.EXPECT().GetTableID(gomock.Any()).Return(uint64(99)).Times(2)
	relation.EXPECT().GetTableDef(gomock.Any()).Return(&pbplan.TableDef{Name: "__mo_index_secondary_events"}).Times(2)

	ses, _ := newObservedProtocolSession()
	ses.txnHandler = InitTxnHandler("", storage, ctx, txnOp)
	tcc := &TxnCompilerContext{execCtx: &ExecCtx{reqCtx: ctx, ses: ses}}
	ref := &plan2.ObjectRef{
		SchemaName:       "publisher_db",
		ObjName:          "events",
		SubscriptionName: "subscriber_alias",
		PubInfo:          &pbplan.PubInfo{TenantId: 42},
	}

	gotRef, gotDef, err := tcc.ResolveIndexTableByRef(ref, "__mo_index_secondary_events", nil, nil)
	require.NoError(t, err)
	require.Equal(t, &plan2.ObjectRef{
		SchemaName:       "publisher_db",
		ObjName:          "__mo_index_secondary_events",
		Obj:              99,
		SubscriptionName: "subscriber_alias",
		PubInfo:          ref.PubInfo,
	}, gotRef)
	require.Equal(t, "__mo_index_secondary_events", gotDef.Name)
	resolvedBorrow1 := plan2.TableResolution{Borrow: &plan2.BorrowedTable{Owner: tcc.execCtx}}
	borrowRef, borrowDef, err := tcc.ResolveIndexTableByRef(ref, "__mo_index_secondary_events", nil, &resolvedBorrow1)
	borrow := resolvedBorrow1.Borrow
	require.NoError(t, err)
	require.Equal(t, gotRef, borrowRef)
	require.Equal(t, gotDef, borrowDef)
	require.Nil(t, borrow, "publisher resolution must not supply a local native borrow")
}

func TestGetConfig(t *testing.T) {
	tcc := &TxnCompilerContext{
		execCtx: &ExecCtx{
			ses: &Session{},
		},
	}

	tests := []struct {
		varName   string
		dbName    string
		tblName   string
		expected  string
		expectErr bool
	}{
		{
			varName:   "unique_check_on_autoincr",
			dbName:    "test_db",
			tblName:   "test_tbl",
			expected:  "None",
			expectErr: true,
		},
		{
			varName:  "unique_check_on_autoincr",
			dbName:   "mo_catalog",
			tblName:  "test_tbl",
			expected: "Check",
		},
		{
			varName:   "invalid_var",
			dbName:    "test_db",
			tblName:   "test_tbl",
			expectErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.varName, func(t *testing.T) {
			val, err := tcc.GetConfig(tt.varName, tt.dbName, tt.tblName)
			if tt.expectErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.expected, val)
			}
			require.True(t, len(tcc.GetAccountName()) > 0)
		})
	}
}

func TestResolveWithoutTemporaryAliasPreservesOwnership(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctrl := gomock.NewController(t)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	storage := mock_frontend.NewMockEngine(ctrl)
	db := mock_frontend.NewMockDatabase(ctrl)
	storage.EXPECT().Database(gomock.Any(), "mo_catalog", txnOp).Return(db, nil).AnyTimes()
	ses, _ := newObservedProtocolSession()
	ses.tempTables, ses.tempTablesRev = make(map[string]string), make(map[string]string)
	ses.txnHandler = InitTxnHandler("", storage, proc.Ctx, txnOp)
	const physical = "__mo_tmp_00112233445566778899aabbccddeeff_mo_catalog_t"
	ses.AddTempTable("mo_catalog", "t", physical)
	tcc := &TxnCompilerContext{execCtx: &ExecCtx{reqCtx: proc.Ctx, ses: ses, proc: proc}}
	for i, tc := range []struct {
		name   string
		kind   string
		column string
	}{
		{"t", catalog.SystemOrdinaryRel, "base_column"},
		{physical, catalog.SystemTemporaryTable, "temp_column"},
		{"foreign_physical", catalog.SystemTemporaryTable, "hidden"},
		{"__mo_tmp_ffeeddccbbaa99887766554433221100_mo_catalog_permanent", catalog.SystemOrdinaryRel, "permanent"},
	} {
		relation := mock_frontend.NewMockRelation(ctrl)
		def := &pbplan.TableDef{Name: tc.name, TblId: uint64(i + 11), TableType: tc.kind, Cols: []*pbplan.ColDef{{Name: tc.column, Typ: pbplan.Type{Id: int32(types.T_int32)}}}}
		relation.EXPECT().GetTableDef(gomock.Any()).Return(def).AnyTimes()
		relation.EXPECT().GetTableID(gomock.Any()).Return(def.TblId).AnyTimes()
		relation.EXPECT().Stats(gomock.Any(), true).Return(&statsinfo.StatsInfo{TableName: tc.name, TableCnt: float64(i + 1)}, nil).AnyTimes()
		if tc.kind == catalog.SystemOrdinaryRel && defines.IsTempTableName(tc.name) {
			relation.EXPECT().GetExtraInfo().Return(nil).AnyTimes()
		}
		db.EXPECT().Relation(gomock.Any(), tc.name, nil).Return(relation, nil).AnyTimes()
	}
	for _, skipAlias := range []bool{false, true, false} {
		resolve := tcc.Resolve
		if skipAlias {
			resolve = tcc.ResolveWithoutTemporaryAlias
		}
		obj, def, err := resolve("mo_catalog", "t", nil, nil)
		require.NoError(t, err)
		require.Equal(t, !skipAlias, def.IsTemporary)
		require.Equal(t, !skipAlias, obj.NotLockMeta)
		if skipAlias {
			require.Equal(t, uint64(11), def.TblId)
			require.Equal(t, "base_column", def.Cols[0].Name)
		} else {
			require.Equal(t, uint64(12), def.TblId)
		}
		stats, err := tcc.doStatsHeavyWork(obj, nil, uint64(obj.Obj))
		require.NoError(t, err)
		require.Equal(t, obj.ObjName, stats.TableName, "statistics must describe the bound object, not a same-name temporary alias")
	}
	stats, err := tcc.doStatsHeavyWork(&pbplan.ObjectRef{SchemaName: "mo_catalog", ObjName: "t", Obj: 12, NotLockMeta: true}, nil, 12)
	require.NoError(t, err)
	require.Equal(t, physical, stats.TableName, "an owned temporary reference may still carry its SQL alias")
	obj, def, err := tcc.ResolveWithoutTemporaryAlias("mo_catalog", physical, nil, nil)
	require.NoError(t, err)
	require.True(t, def.IsTemporary)
	require.True(t, obj.NotLockMeta)
	obj, def, err = tcc.ResolveWithoutTemporaryAlias("mo_catalog", "foreign_physical", nil, nil)
	require.NoError(t, err)
	require.Nil(t, obj)
	require.Nil(t, def)
	_, def, err = tcc.ResolveWithoutTemporaryAlias("mo_catalog", "__mo_tmp_ffeeddccbbaa99887766554433221100_mo_catalog_permanent", nil, nil)
	require.NoError(t, err)
	require.False(t, def.IsTemporary)
	_, _, err = (&viewSchemaCompilerContext{TxnCompilerContext: tcc}).ResolveWithoutTemporaryAlias("mo_catalog", "t", nil, nil)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
}
