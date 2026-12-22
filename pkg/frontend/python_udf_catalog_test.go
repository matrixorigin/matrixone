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
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"

	jqudf "github.com/matrixorigin/matrixone/pkg/udf/jq"
	starlarkudf "github.com/matrixorigin/matrixone/pkg/udf/starlark"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/udf"
	pythonudf "github.com/matrixorigin/matrixone/pkg/udf/python"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"
)

type definitionValidationRuntime struct {
	definition *udf.RoutineDefinition
	err        error
}

func (r *definitionValidationRuntime) Language() string { return udf.LanguagePython }

func (r *definitionValidationRuntime) Execute(
	context.Context,
	*udf.Invocation,
	vector.FunctionResultWrapper,
	*mpool.MPool,
) error {
	return nil
}

func (r *definitionValidationRuntime) CheckLanguageReady(context.Context, string) error {
	return nil
}

func (r *definitionValidationRuntime) ValidateDefinition(
	_ context.Context,
	definition *udf.RoutineDefinition,
) error {
	r.definition = definition
	return r.err
}

func TestValidatePythonUdfDefinitionAtCreateUsesTypedWorkerGate(t *testing.T) {
	const service = "python-definition-validation-test"
	InitServerLevelVars(service)
	previous := getPuIfPresent(service)
	t.Cleanup(func() { setPu(service, previous) })

	runtime := &definitionValidationRuntime{err: fmt.Errorf("USER_CODE: Python syntax error at line 1, column 22")}
	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	pu.UdfService = runtime
	setPu(service, pu)

	source := "def f(ctx, value): return value"
	body, err := function.DecodePythonRoutineBody(pythonCatalogTestBody(t, types.T_int64))
	require.NoError(t, err)
	body.Source = source
	body.ArtifactDigest = udf.PythonInlineArtifactDigest(body.Handler, source)
	body.EnvironmentDigest, err = udf.PythonEnvironmentDigest()
	require.NoError(t, err)

	ses := &Session{feSessionImpl: feSessionImpl{service: service}}
	tenant := &TenantInfo{TenantID: 27}
	err = validatePythonUdfDefinitionAtCreate(context.Background(), ses, tenant, body)
	require.ErrorContains(t, err, "Python syntax error")
	require.NotNil(t, runtime.definition)
	require.Equal(t, uint64(27), runtime.definition.AccountID)
	require.Equal(t, body.Handler, runtime.definition.Handler)
	require.Equal(t, body.Source, runtime.definition.Source)
	require.Equal(t, body.ArtifactDigest, runtime.definition.ArtifactDigest)
	require.Equal(t, body.EnvironmentDigest, runtime.definition.EnvironmentDigest)
	require.Equal(t, types.T_int64.ToType(), runtime.definition.ReturnType)
}

func TestInitPythonFunctionValidatesArtifactBeforeCatalogReadiness(t *testing.T) {
	const service = "python-create-catalog-gate-test"
	InitServerLevelVars(service)
	previousPU := getPuIfPresent(service)
	t.Cleanup(func() { setPu(service, previousPU) })

	fs, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	runtime := &definitionValidationRuntime{}
	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	pu.FileService = fs
	pu.UdfService = runtime
	setPu(service, pu)

	ctx := defines.AttachAccountId(context.Background(), 27)
	statement, err := parsers.ParseOne(ctx, dialect.MYSQL,
		"create function app.py_echo(value bigint) returns bigint language python as 'def py_echo(ctx, value): return value' handler 'py_echo' mode scalar called on null input", 1)
	require.NoError(t, err)
	defer statement.Free()
	createFunction, ok := statement.(*tree.CreateFunction)
	require.True(t, ok)

	background := &backgroundExecTestWithHistory{}
	background.init()
	background.sql2result[pythonUdfCatalogIdentitySchemaCheck] = emptyCatalogProbeResult(6)
	missingRevisionCatalog := errors.New("revision catalog has not been upgraded")
	background.sql2err[functionRevisionCatalogSchemaCheck] = missingRevisionCatalog
	previousNewBackgroundExec := NewBackgroundExec
	NewBackgroundExec = func(context.Context, FeSession, ...*BackgroundExecOption) BackgroundExec {
		return background
	}
	t.Cleanup(func() { NewBackgroundExec = previousNewBackgroundExec })

	tenant := &TenantInfo{User: "root", TenantID: 27, DefaultRoleID: accountAdminRoleID}
	session := &Session{feSessionImpl: feSessionImpl{service: service, tenant: tenant}}
	type typeCase struct {
		name, argument, result, wantError string
	}
	tests := make([]typeCase, 0, 16)
	tests = append(tests,
		typeCase{"signed_argument", "mediumint", "bigint", "python udf does not support MEDIUMINT"},
		typeCase{"unsigned_argument", "mediumint unsigned", "bigint", "python udf does not support MEDIUMINT"},
		typeCase{"signed_result", "bigint", "mediumint", "python udf does not support MEDIUMINT"},
		typeCase{"unsigned_result", "bigint", "mediumint unsigned", "python udf does not support MEDIUMINT"},
	)
	// These SQL types have no representation in the current Python ABI.
	// Reject both positions before worker validation or persistent publication.
	for _, sqlType := range []string{"bf16", "float16", "float8", "float4", "vecf8(3)", "vecf4(3)"} {
		tests = append(tests, typeCase{
			sqlType + "_argument", sqlType, "bigint", "python udf does not support MatrixOne type",
		}, typeCase{
			sqlType + "_result", "bigint", sqlType, "python udf does not support MatrixOne type",
		})
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			statement, err := parsers.ParseOne(ctx, dialect.MYSQL, fmt.Sprintf(
				"create function app.py_echo(value %s) returns %s language python as 'def py_echo(ctx, value): return value' handler 'py_echo'",
				test.argument, test.result), 1)
			require.NoError(t, err)
			defer statement.Free()
			runtime.definition = nil
			background.executedSqls = nil
			err = InitFunction(session, &ExecCtx{reqCtx: ctx}, tenant, statement.(*tree.CreateFunction))
			require.ErrorContains(t, err, test.wantError)
			require.Nil(t, runtime.definition, "unsupported types must fail before worker validation")
			require.Empty(t, background.executedSqls, "unsupported types must fail before catalog access")
		})
	}
	originalBody := createFunction.Body
	for _, replace := range []bool{false, true} {
		createFunction.Replace = replace
		createFunction.Body = strings.Repeat("#", 65109)
		runtime.definition = nil
		background.executedSqls = nil
		err = InitFunction(session, &ExecCtx{reqCtx: ctx}, tenant, createFunction)
		require.ErrorContains(t, err, "encoded catalog body exceeds")
		require.Nil(t, runtime.definition, "oversize envelopes fail before worker validation")
		require.Empty(t, background.executedSqls, "failed replacement cannot mutate the prior revision")
	}
	createFunction.Body, createFunction.Replace = originalBody, false
	// Invalid definitions never allocate persistent source or admission slots.
	for attempt := 0; attempt < 2; attempt++ {
		createFunction.Body = fmt.Sprintf("def broken( %d", attempt)
		runtime.err = errors.New("USER_CODE: rejected definition")
		background.executedSqls = nil
		err = InitFunction(session, &ExecCtx{reqCtx: ctx}, tenant, createFunction)
		require.ErrorContains(t, err, "rejected definition")
		require.Empty(t, background.executedSqls)
		for _, dir := range []string{"udf-artifacts", "udf-artifact-admission"} {
			for _, err := range fs.List(ctx, dir) {
				require.NoError(t, err)
				t.Fatal("rejected definition left persistent state")
			}
		}
	}
	createFunction.Body, runtime.err = originalBody, nil
	err = InitFunction(session, &ExecCtx{reqCtx: ctx}, tenant, createFunction)
	require.ErrorContains(t, err, "Python UDF catalog contract is not ready")
	require.ErrorContains(t, err, missingRevisionCatalog.Error())
	require.NotNil(t, runtime.definition, "CREATE must validate the source with the current worker before opening the catalog transaction")
	require.Equal(t, uint64(27), runtime.definition.AccountID)
	require.Equal(t, "py_echo", runtime.definition.Handler)
	require.Equal(t, "def py_echo(ctx, value): return value", runtime.definition.Source)
	require.Equal(t, "SCALAR", runtime.definition.Mode)
	require.Equal(t, udf.NullCallHandler, runtime.definition.NullPolicy)

	store, err := pythonudf.NewFileArtifactStore(fs, pythonudf.DefaultMaxArtifactBytes)
	require.NoError(t, err)
	resolved, err := store.Resolve(ctx, 27, runtime.definition.Handler, runtime.definition.ArtifactDigest)
	require.NoError(t, err)
	require.Equal(t, runtime.definition.Source, resolved)
	for _, query := range background.executedSqls {
		require.NotContains(t, query, "insert into mo_catalog.mo_user_defined_function")
		require.NotContains(t, query, "insert into mo_catalog.mo_function_revisions")
	}
}

func TestInitPythonFunctionChecksExactOverloadBeforePublishing(t *testing.T) {
	const service = "python-create-overload-check-test"
	InitServerLevelVars(service)
	previousPU := getPuIfPresent(service)
	t.Cleanup(func() { setPu(service, previousPU) })

	fs, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	runtime := &definitionValidationRuntime{}
	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	pu.FileService = fs
	pu.UdfService = runtime
	setPu(service, pu)

	ctx := defines.AttachAccountId(context.Background(), 27)
	statement, err := parsers.ParseOne(ctx, dialect.MYSQL,
		"create function app.py_echo(value bigint) returns bigint language python as 'def py_echo(ctx, value): return value' handler 'py_echo'", 1)
	require.NoError(t, err)
	defer statement.Free()
	createFunction := statement.(*tree.CreateFunction)

	background := &backgroundExecTestWithHistory{}
	background.init()
	background.sql2result[pythonUdfCatalogIdentitySchemaCheck] = emptyCatalogProbeResult(6)
	background.sql2result[functionRevisionCatalogSchemaCheck] = emptyCatalogProbeResult(20)
	databaseSQL, err := getSqlForCheckDatabaseByAccount(ctx, "app")
	require.NoError(t, err)
	databaseSQL = strings.TrimSuffix(databaseSQL, ";") + " for update;"
	background.sql2result[databaseSQL] = singleInt64Result("dat_id", 8)
	background.sql2result[udfNameKindSQL("py_echo", "app")] = emptyCatalogProbeResult(2)
	decoded, err := function.DecodePythonRoutineBody(pythonCatalogTestBody(t, types.T_int64))
	require.NoError(t, err)
	canonicalInput, _, _, err := function.PythonSignatureMetadata(decoded.ArgTypes, decoded.ReturnDescriptors())
	require.NoError(t, err)
	checkCandidatesSQL := fmt.Sprintf(checkPythonUdfExistence, "py_echo", "app")
	background.sql2result[checkCandidatesSQL] = resolveUdfCatalogResult(
		[]string{"function_id", "args", "language", "arg_types", "canonical_input_descriptor"},
		[]interface{}{int64(55), `[{"name":"value","type":"bigint"}]`, "python", `["bigint"]`,
			canonicalInput},
	)
	previousNewBackgroundExec := NewBackgroundExec
	NewBackgroundExec = func(context.Context, FeSession, ...*BackgroundExecOption) BackgroundExec {
		return background
	}
	t.Cleanup(func() { NewBackgroundExec = previousNewBackgroundExec })

	tenant := &TenantInfo{User: "root", TenantID: 27, DefaultRoleID: accountAdminRoleID}
	session := &Session{feSessionImpl: feSessionImpl{service: service, tenant: tenant}}
	err = InitFunction(session, &ExecCtx{reqCtx: ctx}, tenant, createFunction)
	require.ErrorContains(t, err, "already exists")
	require.NotNil(t, runtime.definition, "the submitted source must be validated before the locked exact-signature check")
	require.Equal(t, uint64(27), runtime.definition.AccountID)
	require.Equal(t, "py_echo", runtime.definition.Handler)
	require.Contains(t, background.executedSqls, databaseSQL)
	require.Contains(t, background.executedSqls, checkCandidatesSQL)
	require.Contains(t, background.executedSqls, "rollback;")
	for _, query := range background.executedSqls {
		require.NotContains(t, query, "insert into mo_catalog.mo_user_defined_function")
		require.NotContains(t, query, "insert into mo_catalog.mo_function_revisions")
	}
}

func TestPersistPythonReplaceRejectsLegacyHeadBeforeWriting(t *testing.T) {
	ctx := context.Background()
	functionID := int64(41)
	languageSQL := fmt.Sprintf(
		"select language from mo_catalog.mo_user_defined_function where function_id = %d;",
		functionID,
	)
	headSQL := fmt.Sprintf(
		"select active_revision, namespace_version from mo_catalog.mo_user_defined_function where function_id = %d;",
		functionID,
	)
	bh := &backgroundExecTestWithHistory{}
	bh.init()
	language := &MysqlResultSet{}
	languageColumn := &MysqlColumn{}
	languageColumn.SetName("language")
	languageColumn.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
	language.AddColumn(languageColumn)
	language.AddRow([]interface{}{"python"})
	bh.sql2result[languageSQL] = language
	head := &MysqlResultSet{}
	for _, name := range []string{"active_revision", "namespace_version"} {
		column := &MysqlColumn{}
		column.SetName(name)
		column.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
		head.AddColumn(column)
	}
	head.AddRow([]interface{}{int64(0), int64(0)})
	bh.sql2result[headSQL] = head

	err := persistUserDefinedFunction(ctx, bh, nil, 7, userDefinedFunctionDefinition{
		name:     "legacy_python",
		args:     "[]",
		argTypes: "[]",
		retType:  "int",
		body:     "legacy demo body",
		lang:     "python",
		dbName:   "db1",
	}, &functionID)

	require.ErrorContains(t, err, "UNSUPPORTED_ROUTINE_VERSION")
	require.ErrorContains(t, err, "DROP and CREATE")
	require.Equal(t, []string{languageSQL, headSQL}, bh.executedSqls)
}

func TestPersistFunctionReplaceRejectsLanguageChangeBeforeWriting(t *testing.T) {
	ctx := context.Background()
	functionID := int64(42)
	languageSQL := fmt.Sprintf(
		"select language from mo_catalog.mo_user_defined_function where function_id = %d;",
		functionID,
	)
	b := &backgroundExecTestWithHistory{}
	b.init()
	language := &MysqlResultSet{}
	column := &MysqlColumn{}
	column.SetName("language")
	column.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
	language.AddColumn(column)
	language.AddRow([]interface{}{"SQL"})
	b.sql2result[languageSQL] = language

	err := persistUserDefinedFunction(ctx, b, nil, 7, userDefinedFunctionDefinition{
		name: "cross_language",
		lang: "python",
		body: "not published",
	}, &functionID)

	require.ErrorContains(t, err, "cannot change language")
	require.ErrorContains(t, err, "DROP and CREATE")
	require.Equal(t, []string{languageSQL}, b.executedSqls)
}

func TestPersistPythonReplaceRejectsSignatureChangeBeforeWriting(t *testing.T) {
	ctx := context.Background()
	functionID := int64(43)
	languageSQL := fmt.Sprintf(
		"select language from mo_catalog.mo_user_defined_function where function_id = %d;",
		functionID,
	)
	headSQL := fmt.Sprintf(
		"select active_revision, namespace_version from mo_catalog.mo_user_defined_function where function_id = %d;",
		functionID,
	)
	bodySQL := fmt.Sprintf(
		"select body from mo_catalog.mo_function_revisions where function_id = %d and revision = %d and namespace_version = %d;",
		functionID, 1, 1,
	)
	b := &backgroundExecTestWithHistory{}
	b.init()
	b.sql2result[languageSQL] = singleStringResult("language", "python")
	head := &MysqlResultSet{}
	for _, name := range []string{"active_revision", "namespace_version"} {
		column := &MysqlColumn{}
		column.SetName(name)
		column.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
		head.AddColumn(column)
	}
	head.AddRow([]interface{}{int64(1), int64(1)})
	b.sql2result[headSQL] = head
	previous := pythonCatalogTestBody(t, types.T_int64)
	b.sql2result[bodySQL] = singleStringResult("body", previous)
	candidate := pythonCatalogTestBody(t, types.T_int32)

	err := persistUserDefinedFunction(ctx, b, nil, 7, userDefinedFunctionDefinition{
		name:     "current_python",
		args:     "[]",
		argTypes: "[]",
		retType:  "int",
		body:     candidate,
		lang:     "python",
		dbName:   "db1",
	}, &functionID)

	require.ErrorContains(t, err, "cannot change input or return descriptor")
	require.Equal(t, []string{languageSQL, headSQL, bodySQL}, b.executedSqls)
}

func singleStringResult(name, value string) *MysqlResultSet {
	result := &MysqlResultSet{}
	column := &MysqlColumn{}
	column.SetName(name)
	column.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
	result.AddColumn(column)
	result.AddRow([]interface{}{value})
	return result
}

func singleInt64Result(name string, value int64) *MysqlResultSet {
	result := &MysqlResultSet{}
	column := &MysqlColumn{}
	column.SetName(name)
	column.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
	result.AddColumn(column)
	result.AddRow([]interface{}{value})
	return result
}

func pythonCatalogTestBody(t *testing.T, oid types.T) string {
	t.Helper()
	descriptor, err := function.NewPythonTypeDescriptor(oid.ToType())
	require.NoError(t, err)
	source := "def f(ctx, value): return value"
	environment, err := udf.PythonEnvironmentDigest()
	require.NoError(t, err)
	body, err := json.Marshal(function.PythonRoutineBody{
		DefinitionSchemaVersion: udf.PythonDefinitionSchemaVersion,
		Handler:                 "f",
		Source:                  source,
		Mode:                    "SCALAR",
		NullPolicy:              udf.NullCallHandler,
		ABIContract:             udf.PythonABIContract,
		AdapterVersion:          udf.PythonAdapterVersion,
		ArtifactDigest:          udf.PythonInlineArtifactDigest("f", source),
		EnvironmentDigest:       environment,
		SDKVersion:              udf.PythonSDKVersion,
		ArgTypes:                []function.PythonTypeDescriptor{descriptor},
		ReturnType:              &descriptor,
	})
	require.NoError(t, err)
	return string(body)
}

func TestPersistPythonCreateRejectsMalformedDefinitionBeforeWriting(t *testing.T) {
	bh := &backgroundExecTestWithHistory{}
	bh.init()
	err := persistUserDefinedFunction(context.Background(), bh, &TenantInfo{User: "owner"}, 7, userDefinedFunctionDefinition{
		name:     "broken_python",
		args:     "[]",
		argTypes: "[]",
		retType:  "int",
		body:     "not current python routine json",
		lang:     "python",
		dbName:   "db1",
	}, nil)

	require.ErrorContains(t, err, "UNSUPPORTED_ROUTINE_VERSION")
	require.Empty(t, bh.executedSqls)
}

func TestNormalizePythonDefinitionRejectsCatalogSignatureDrift(t *testing.T) {
	body := pythonCatalogTestBody(t, types.T_int64)
	cases := []struct {
		name    string
		args    string
		retType string
		message string
	}{
		{
			name:    "arguments",
			args:    `[{"name":"value","type":"varchar"}]`,
			retType: "bigint",
			message: "catalog arguments",
		},
		{
			name:    "return",
			args:    `[{"name":"value","type":"bigint"}]`,
			retType: "varchar",
			message: "catalog return type",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := normalizePythonFunctionDefinition(userDefinedFunctionDefinition{
				args:    tc.args,
				retType: tc.retType,
				body:    body,
			})
			require.ErrorContains(t, err, "UNSUPPORTED_ROUTINE_VERSION")
			require.ErrorContains(t, err, tc.message)
		})
	}
}

func TestNormalizePythonDefinitionDerivesLogicalSignatureFromTypedBody(t *testing.T) {
	normalized, err := normalizePythonFunctionDefinition(userDefinedFunctionDefinition{
		args:    `[{"name":"value","type":"int"}]`,
		retType: "int",
		body:    pythonCatalogTestBody(t, types.T_int32),
	})
	require.NoError(t, err)
	require.Equal(t, `["int"]`, normalized.argTypes)
}

func TestNormalizePythonDefinitionAcceptsDecimalLogicalAlias(t *testing.T) {
	descriptor, err := function.NewPythonTypeDescriptor(types.New(types.T_decimal128, 38, 10))
	require.NoError(t, err)
	source := "def f(ctx, value): return value"
	environment, err := udf.PythonEnvironmentDigest()
	require.NoError(t, err)
	body, err := json.Marshal(function.PythonRoutineBody{
		DefinitionSchemaVersion: udf.PythonDefinitionSchemaVersion,
		Handler:                 "f",
		Source:                  source,
		Mode:                    "SCALAR",
		NullPolicy:              udf.NullCallHandler,
		ABIContract:             udf.PythonABIContract,
		AdapterVersion:          udf.PythonAdapterVersion,
		ArtifactDigest:          udf.PythonInlineArtifactDigest("f", source),
		EnvironmentDigest:       environment,
		SDKVersion:              udf.PythonSDKVersion,
		ArgTypes:                []function.PythonTypeDescriptor{descriptor},
		ReturnType:              &descriptor,
	})
	require.NoError(t, err)

	normalized, err := normalizePythonFunctionDefinition(userDefinedFunctionDefinition{
		args:    `[{"name":"value","type":"decimal"}]`,
		retType: "decimal",
		body:    string(body),
	})
	require.NoError(t, err)
	require.Equal(t, `["decimal"]`, normalized.argTypes)
}

func TestPersistPythonCreateIdentityLookupIncludesLanguage(t *testing.T) {
	definition := userDefinedFunctionDefinition{
		name:                     "python_identity",
		dbName:                   "db1",
		canonicalInputDescriptor: "{\"types\":[]}",
		lang:                     "python",
	}
	query := fmt.Sprintf(
		`select function_id from mo_catalog.mo_user_defined_function where name = "%s" and db = "%s" and canonical_input_descriptor = "%s" and language = '%s' order by function_id desc limit 1;`,
		escapeSQLStringForDoubleQuotes(definition.name),
		escapeSQLStringForDoubleQuotes(definition.dbName),
		escapeSQLStringForDoubleQuotes(definition.canonicalInputDescriptor),
		escapeSQLStringForDoubleQuotes(definition.lang),
	)
	b := &backgroundExecTest{}
	b.init()
	b.sql2result[query] = singleInt64Result("function_id", 101)

	id, err := findPersistedFunctionID(context.Background(), b, definition)
	require.NoError(t, err)
	require.Equal(t, int64(101), id)
	require.Equal(t, []string{query}, b.executedSQLs)
	require.Contains(t, b.executedSQLs[0], "language = 'python'")
}

func TestPersistSQLCreateKeepsHistoricalCatalogCompatibility(t *testing.T) {
	bh := &backgroundExecTestWithHistory{}
	bh.init()
	seedAccountUser(&bh.backgroundExecTest, 0, "owner")
	bh.sql2err[functionRevisionCatalogSchemaCheck] = moerr.NewNoSuchTableNoCtx(
		"mo_catalog", "mo_function_revisions")

	err := persistUserDefinedFunction(context.Background(), bh, &TenantInfo{User: "owner"}, 7, userDefinedFunctionDefinition{
		name:     "sql_function",
		args:     `[{"name":"value","type":"bigint"}]`,
		argTypes: `["bigint"]`,
		retType:  "bigint",
		body:     "select value + 1",
		lang:     string(tree.SQL),
		dbName:   "db1",
	}, nil)
	require.NoError(t, err)
	require.Len(t, bh.executedSqls, 3)
	require.Equal(t, functionRevisionCatalogSchemaCheck, bh.executedSqls[0])
	require.NotContains(t, bh.executedSqls[2], "canonical_input_descriptor")
	require.NotContains(t, bh.executedSqls[2], "mo_function_revisions")
}

func setRoutineProtocolForTest(t *testing.T, version int64) {
	t.Helper()
	rt := moruntime.ServiceRuntime("")
	previous, hadPrevious := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	t.Cleanup(func() {
		if hadPrevious {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, previous)
		} else {
			rt.CompareAndDeleteGlobalVariables(moruntime.MOProtocolVersion, version)
		}
	})
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, version)
}

func TestFunctionRevisionCatalogAvailablePropagatesMalformedProbeResult(t *testing.T) {
	bh := &backgroundExecTest{}
	bh.init()

	available, err := functionRevisionCatalogAvailable(context.Background(), bh)

	require.ErrorContains(t, err, "it is not the type of result set")
	require.False(t, available)
}

func TestFunctionRevisionCatalogAvailableRejectsSplitOrEmptyProbe(t *testing.T) {
	for _, tc := range []struct {
		name    string
		results []interface{}
	}{
		{name: "empty", results: []interface{}{}},
		{name: "split", results: []interface{}{emptyCatalogProbeResult(20), emptyCatalogProbeResult(20)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bh := &backgroundExecTestWithResults{results: tc.results}
			bh.init()
			available, err := functionRevisionCatalogAvailable(context.Background(), bh)
			require.ErrorContains(t, err, "expected exactly one")
			require.False(t, available)
		})
	}
}

type backgroundExecTestWithResults struct {
	backgroundExecTest
	results []interface{}
}

func (bt *backgroundExecTestWithResults) GetExecResultSet() []interface{} {
	return bt.results
}

func TestExactlyOneCatalogRowRejectsDuplicateOrSplitPointReads(t *testing.T) {
	one := singleStringResult("value", "current")
	row, err := exactlyOneCatalogRow(context.Background(), []ExecResult{one}, "routine point read")
	require.NoError(t, err)
	require.Same(t, one, row)

	one.AddRow([]interface{}{"duplicate"})
	_, err = exactlyOneCatalogRow(context.Background(), []ExecResult{one}, "routine point read")
	require.ErrorContains(t, err, "expected exactly one")

	_, err = exactlyOneCatalogRow(context.Background(), []ExecResult{singleStringResult("value", "one"), singleStringResult("value", "two")}, "routine point read")
	require.ErrorContains(t, err, "result sets")
}

func TestPersistSQLCreatePublishesSharedRevisionWhenCatalogIsReady(t *testing.T) {
	setRoutineProtocolForTest(t, defines.MORPCMinVersion)
	bh := &backgroundExecTestWithHistory{}
	bh.init()
	seedAccountUser(&bh.backgroundExecTest, 0, "owner")
	bh.sql2result[functionRevisionCatalogSchemaCheck] = emptyCatalogProbeResult(20)
	definition := userDefinedFunctionDefinition{
		name:     "sql_revision",
		args:     `[{"name":"value","type":"bigint"}]`,
		argTypes: `["bigint"]`,
		retType:  "bigint",
		body:     encodeSQLUdfDefinitionBody("select power($1,0.5)", ""),
		lang:     string(tree.SQL),
		dbName:   "db1",
	}
	findSQL := `select function_id from mo_catalog.mo_user_defined_function where name = "sql_revision" and db = "db1" and arg_types = '["bigint"]' and language = 'sql' order by function_id desc limit 1;`
	bh.sql2result[findSQL] = singleInt64Result("function_id", 91)

	err := persistUserDefinedFunction(context.Background(), bh, &TenantInfo{User: "owner"}, 7, definition, nil)
	require.NoError(t, err)
	require.Len(t, bh.executedSqls, 6)
	require.Equal(t, functionRevisionCatalogSchemaCheck, bh.executedSqls[0])
	require.Contains(t, bh.executedSqls[2], "insert into mo_catalog.mo_user_defined_function")
	require.Equal(t, findSQL, bh.executedSqls[3])
	require.Contains(t, bh.executedSqls[4], "insert into mo_catalog.mo_function_revisions")
	require.Contains(t, bh.executedSqls[4], `"sql_revision"`)
	expectedBody := function.EncodeSQLUdfBody("select power($1,0.5)")
	require.Equal(t, expectedBody, definition.body)
	require.Contains(t, bh.executedSqls[2], `"`+escapeSQLStringForDoubleQuotes(expectedBody)+`"`)
	require.Contains(t, bh.executedSqls[4], `"`+escapeSQLStringForDoubleQuotes(expectedBody)+`"`)
	fingerprint, err := function.SQLRoutineFingerprint(expectedBody, definition.argTypes, definition.retType)
	require.NoError(t, err)
	require.Contains(t, bh.executedSqls[4], `"`+fingerprint+`"`)
	require.Contains(t, bh.executedSqls[5], "active_revision = 1, namespace_version = 1")
}

func TestPersistPythonCreatePublishesInvokerSecurityType(t *testing.T) {
	bh := &backgroundExecTestWithHistory{}
	bh.init()
	seedAccountUser(&bh.backgroundExecTest, 0, "current_owner")
	body := pythonCatalogTestBody(t, types.T_int64)
	decoded, err := function.DecodePythonRoutineBody(body)
	require.NoError(t, err)
	canonicalInput, _, _, err := function.PythonSignatureMetadata(decoded.ArgTypes, decoded.ReturnDescriptors())
	require.NoError(t, err)
	definition := userDefinedFunctionDefinition{
		name:                     "python_invoker",
		args:                     `[{"name":"value","type":"bigint"}]`,
		argTypes:                 `["bigint"]`,
		retType:                  "bigint",
		body:                     body,
		lang:                     string(tree.PYTHON),
		dbName:                   "db1",
		canonicalInputDescriptor: canonicalInput,
	}
	findSQL := fmt.Sprintf(
		`select function_id from mo_catalog.mo_user_defined_function where name = "%s" and db = "%s" and canonical_input_descriptor = "%s" and language = '%s' order by function_id desc limit 1;`,
		escapeSQLStringForDoubleQuotes(definition.name),
		escapeSQLStringForDoubleQuotes(definition.dbName),
		escapeSQLStringForDoubleQuotes(canonicalInput),
		escapeSQLStringForDoubleQuotes(definition.lang),
	)
	bh.sql2result[findSQL] = singleInt64Result("function_id", 94)

	err = persistUserDefinedFunction(context.Background(), bh, &TenantInfo{User: "owner"}, 7, definition, nil)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(bh.executedSqls), 2)
	require.Contains(t, bh.executedSqls[1], `,'current_owner',`)
	require.Contains(t, bh.executedSqls[1], `"FUNCTION","INVOKER"`)
	for _, sql := range bh.executedSqls {
		if strings.Contains(sql, "mo_function_revisions") {
			require.Contains(t, sql, `"python_invoker"`)
		}
	}
}

func TestPublishRestoredPythonArtifactsRepublishesExactAccountArtifact(t *testing.T) {
	const (
		sid           = "python-artifact-restore-test"
		targetAccount = uint32(27)
	)
	InitServerLevelVars(sid)
	oldPU := getPuIfPresent(sid)
	t.Cleanup(func() { setPu(sid, oldPU) })

	fs, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	setPu(sid, &config.ParameterUnit{FileService: fs})

	body := pythonCatalogTestBody(t, types.T_int64)
	decoded, err := function.DecodePythonRoutineBody(body)
	require.NoError(t, err)
	const query = "select function_id, revision, language, artifact_digest, body from mo_catalog.mo_function_revisions order by function_id, revision limit 128;"
	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result[query] = newMrsForRestoreStringRows(
		[]string{"function_id", "revision", "language", "artifact_digest", "body"},
		[][]interface{}{{"44", "1", "python", decoded.ArtifactDigest, body}},
	)

	// More history than one page may share one immutable artifact identity.
	first := bh.sql2result[query].(*MysqlResultSet)
	for revision := 2; revision <= restoredFunctionRevisionPageSize; revision++ {
		row := append([]interface{}(nil), first.Data[0]...)
		row[1] = strconv.Itoa(revision)
		first.AddRow(row)
	}
	next := "select function_id, revision, language, artifact_digest, body from mo_catalog.mo_function_revisions where function_id > 44 or (function_id = 44 and revision > 128) order by function_id, revision limit 128;"
	bh.sql2result[next] = newMrsForRestoreStringRows([]string{"id", "revision", "language", "digest", "body"}, [][]interface{}{{"45", "1", "python", decoded.ArtifactDigest, body}})

	err = publishRestoredPythonArtifacts(
		t.Context(), sid,
		bh,
		defines.AttachAccountId(t.Context(), targetAccount), targetAccount,
	)
	require.NoError(t, err)

	require.Equal(t, []string{query, next}, bh.executedSQLs)

	store, err := pythonudf.NewFileArtifactStore(fs, pythonudf.DefaultMaxArtifactBytes)
	require.NoError(t, err)
	resolved, err := store.Resolve(t.Context(), uint64(targetAccount), decoded.Handler, decoded.ArtifactDigest)
	require.NoError(t, err)
	require.Equal(t, decoded.Source, resolved)
	_, err = store.Resolve(t.Context(), uint64(targetAccount-1), decoded.Handler, decoded.ArtifactDigest)
	require.ErrorContains(t, err, "unavailable")
	bh.sql2result[next].(*MysqlResultSet).Data[0][4] = "{"
	require.ErrorContains(t, publishRestoredPythonArtifacts(t.Context(), sid, bh, defines.AttachAccountId(t.Context(), targetAccount), targetAccount), "invalid")

}

func TestPublishRestoredPythonArtifactsRejectsMissingArtifactStore(t *testing.T) {
	const sid = "python-artifact-restore-missing-store-test"
	InitServerLevelVars(sid)
	oldPU := getPuIfPresent(sid)
	t.Cleanup(func() { setPu(sid, oldPU) })
	setPu(sid, &config.ParameterUnit{})

	body := pythonCatalogTestBody(t, types.T_int64)
	decoded, err := function.DecodePythonRoutineBody(body)
	require.NoError(t, err)
	const query = "select function_id, revision, language, artifact_digest, body from mo_catalog.mo_function_revisions order by function_id, revision limit 128;"
	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result[query] = newMrsForRestoreStringRows(
		[]string{"function_id", "revision", "language", "artifact_digest", "body"},
		[][]interface{}{{"44", "1", "python", decoded.ArtifactDigest, body}},
	)

	err = publishRestoredPythonArtifacts(
		t.Context(), sid, bh,
		defines.AttachAccountId(t.Context(), 27), 27,
	)
	require.ErrorContains(t, err, "artifact store is required")
}

func TestPersistSQLReplacePublishesNextImmutableRevision(t *testing.T) {
	bh := &backgroundExecTestWithHistory{}
	bh.init()
	seedAccountUser(&bh.backgroundExecTest, 0, "owner")
	bh.sql2result[functionRevisionCatalogSchemaCheck] = emptyCatalogProbeResult(20)
	functionID := int64(92)
	bh.sql2result[fmt.Sprintf(
		"select language from mo_catalog.mo_user_defined_function where function_id = %d;", functionID,
	)] = singleStringResult("language", string(tree.SQL))
	bh.sql2result[fmt.Sprintf(
		"select active_revision, namespace_version from mo_catalog.mo_user_defined_function where function_id = %d;", functionID,
	)] = func() *MysqlResultSet {
		result := &MysqlResultSet{}
		for _, name := range []string{"active_revision", "namespace_version"} {
			column := &MysqlColumn{}
			column.SetName(name)
			column.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
			result.AddColumn(column)
		}
		result.AddRow([]interface{}{int64(2), int64(5)})
		return result
	}()
	err := persistUserDefinedFunction(context.Background(), bh, &TenantInfo{User: "owner"}, 7, userDefinedFunctionDefinition{
		name:     "sql_revision",
		args:     `[{"name":"value","type":"bigint"}]`,
		argTypes: `["bigint"]`,
		retType:  "varchar",
		body:     "select value + 2",
		lang:     string(tree.SQL),
		dbName:   "db1",
	}, &functionID)
	require.NoError(t, err)
	require.Len(t, bh.executedSqls, 7)
	require.Equal(t, functionRevisionCatalogSchemaCheck, bh.executedSqls[0])
	require.Contains(t, bh.executedSqls[4], "retType = 'varchar'")
	require.Contains(t, bh.executedSqls[5], "function_id, revision, namespace_version")
	require.Contains(t, bh.executedSqls[5], ", 3, 6,")
	require.Contains(t, bh.executedSqls[5], "\"varchar\", \"select value + 2\"")
	require.Contains(t, bh.executedSqls[6], "active_revision = 3, namespace_version = 6")
}

// A Starlark function publishes revisions under the same in-process contract
// as SQL, with its own fingerprint; the language must match on both sides.
func TestReadSQLRevisionReadsScriptRevisions(t *testing.T) {
	starlarkBody, err := starlarkudf.EncodeBody(starlarkudf.NewBody("", "def main(v): return v + 1"))
	require.NoError(t, err)
	jqBody, err := jqudf.EncodeBody(jqudf.NewBody("$value + 1", []string{"value"}))
	require.NoError(t, err)
	for _, tc := range []struct {
		language, label, body string
		other                 string
	}{
		{udf.LanguageStarlark, "Starlark", starlarkBody, udf.LanguageJq},
		{udf.LanguageJq, "jq", jqBody, udf.LanguageStarlark},
	} {
		t.Run(tc.language, func(t *testing.T) {
			testReadScriptRevision(t, tc.language, tc.label, tc.body, tc.other)
		})
	}
}

func testReadScriptRevision(t *testing.T, language, label, body, otherLanguage string) {
	const functionID = int64(94)
	const args = `[{"name":"value","type":"bigint"}]`
	const argTypes = `["bigint"]`
	const retType = "bigint"
	schemaVersion, ok := udf.InProcessDefinitionSchemaVersion(language)
	require.True(t, ok)
	fingerprint, err := function.InProcessRoutineFingerprint(language, body, argTypes, retType)
	require.NoError(t, err)
	sqlFingerprint, err := function.SQLRoutineFingerprint(body, argTypes, retType)
	require.NoError(t, err)
	baseSQL := fmt.Sprintf("select active_revision, namespace_version, security_type from mo_catalog.mo_user_defined_function where function_id = %d;", functionID)
	revisionSQL := fmt.Sprintf("select revision, args, arg_types, body, rettype, language, definition_schema_version, definition_fingerprint, volatility, null_policy, security_type from mo_catalog.mo_function_revisions where function_id = %d and revision = 1 and namespace_version = 1;", functionID)
	setup := func(language, candidateFingerprint string) *backgroundExecTest {
		base := &MysqlResultSet{}
		for _, name := range []string{"active_revision", "namespace_version", "security_type"} {
			column := &MysqlColumn{}
			column.SetName(name)
			column.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
			if name == "security_type" {
				column.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
			}
			base.AddColumn(column)
		}
		base.AddRow([]interface{}{int64(1), int64(1), "DEFINER"})
		revision := &MysqlResultSet{}
		for _, name := range []string{"revision", "args", "arg_types", "body", "rettype", "language", "definition_schema_version", "definition_fingerprint", "volatility", "null_policy", "security_type"} {
			column := &MysqlColumn{}
			column.SetName(name)
			column.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
			if name == "revision" || name == "definition_schema_version" {
				column.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
			}
			revision.AddColumn(column)
		}
		revision.AddRow([]interface{}{int64(1), args, argTypes, body, retType, language, int64(schemaVersion), candidateFingerprint, "VOLATILE", udf.NullCallHandler, "DEFINER"})
		bh := &backgroundExecTest{}
		bh.init()
		bh.sql2result[baseSQL] = base
		bh.sql2result[revisionSQL] = revision
		return bh
	}

	got, found, err := readSQLRevision(context.Background(), setup(language, fingerprint), functionID, language, nil)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, body, got.Body)
	require.Equal(t, language, got.Language)
	require.Equal(t, fingerprint, got.DefinitionFingerprint)

	// A SQL fingerprint does not authenticate a script body.
	_, found, err = readSQLRevision(context.Background(), setup(language, sqlFingerprint), functionID, language, nil)
	require.ErrorContains(t, err, label+" function 94 revision fingerprint mismatch")
	require.False(t, found)

	// A revision of one language never serves an identity of another.
	for _, other := range []string{udf.LanguageSQL, otherLanguage} {
		_, found, err = readSQLRevision(context.Background(), setup(language, fingerprint), functionID, other, nil)
		require.ErrorContains(t, err, "revision contract is not supported", other)
		require.False(t, found)
		_, found, err = readSQLRevision(context.Background(), setup(other, fingerprint), functionID, language, nil)
		require.ErrorContains(t, err, "revision contract is not supported", other)
		require.False(t, found)
	}

	_, _, err = readSQLRevision(context.Background(), setup(language, fingerprint), functionID, udf.LanguagePython, nil)
	require.ErrorContains(t, err, "no in-process revision contract")
}

func TestReadSQLRevisionBindsActiveHeadAndRejectsTampering(t *testing.T) {
	const functionID = int64(93)
	const args = `[{"name":"value","type":"bigint"}]`
	const argTypes = `["bigint"]`
	const body = "select value + 1"
	const retType = "bigint"
	fingerprint, err := function.SQLRoutineFingerprint(body, argTypes, retType)
	require.NoError(t, err)
	baseSQL := fmt.Sprintf("select active_revision, namespace_version, security_type from mo_catalog.mo_user_defined_function where function_id = %d;", functionID)
	revisionSQL := fmt.Sprintf("select revision, args, arg_types, body, rettype, language, definition_schema_version, definition_fingerprint, volatility, null_policy, security_type from mo_catalog.mo_function_revisions where function_id = %d and revision = 1 and namespace_version = 1;", functionID)
	newBase := func() *MysqlResultSet {
		result := &MysqlResultSet{}
		for _, name := range []string{"active_revision", "namespace_version", "security_type"} {
			column := &MysqlColumn{}
			column.SetName(name)
			if name == "security_type" {
				column.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
			} else {
				column.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
			}
			result.AddColumn(column)
		}
		result.AddRow([]interface{}{int64(1), int64(1), "DEFINER"})
		return result
	}
	newRevision := func(candidateBody, candidateFingerprint string) *MysqlResultSet {
		result := &MysqlResultSet{}
		for _, name := range []string{"revision", "args", "arg_types", "body", "rettype", "language", "definition_schema_version", "definition_fingerprint", "volatility", "null_policy", "security_type"} {
			column := &MysqlColumn{}
			column.SetName(name)
			if name == "revision" || name == "definition_schema_version" {
				column.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
			} else {
				column.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
			}
			result.AddColumn(column)
		}
		result.AddRow([]interface{}{int64(1), args, argTypes, candidateBody, retType, string(tree.SQL), int64(udf.SQLDefinitionSchemaVersion), candidateFingerprint, "VOLATILE", udf.NullCallHandler, "DEFINER"})
		return result
	}

	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result[baseSQL] = newBase()
	bh.sql2result[revisionSQL] = newRevision(body, fingerprint)
	got, found, err := readSQLRevision(context.Background(), bh, functionID, udf.LanguageSQL, nil)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, uint64(1), got.Revision)
	require.Equal(t, body, got.Body)
	require.Equal(t, fingerprint, got.DefinitionFingerprint)

	bh.init()
	bh.sql2result[baseSQL] = newBase()
	bh.sql2result[revisionSQL] = newRevision(body, strings.Repeat("a", 64))
	_, found, err = readSQLRevision(context.Background(), bh, functionID, udf.LanguageSQL, nil)
	require.ErrorContains(t, err, "fingerprint mismatch")
	require.False(t, found)

	for _, tc := range []struct {
		name          string
		mutateBase    func(*MysqlResultSet)
		mutateVersion func(*MysqlResultSet)
		wantError     string
		wantFound     bool
	}{
		{
			name: "legacy head before shared revision upgrade",
			mutateBase: func(result *MysqlResultSet) {
				result.Data[0][0], result.Data[0][1] = int64(0), int64(0)
			},
		},
		{
			name: "partial revision head",
			mutateBase: func(result *MysqlResultSet) {
				result.Data[0][0] = int64(0)
			},
			wantError: "invalid revision head",
		},
		{
			name: "missing active revision row",
			mutateVersion: func(result *MysqlResultSet) {
				result.Data = nil
			},
			wantError: "expected exactly one",
		},
		{
			name: "revision id differs from head",
			mutateVersion: func(result *MysqlResultSet) {
				result.Data[0][0] = int64(2)
			},
			wantError: "revision contract is not supported",
		},
		{
			name: "wrong implementation language",
			mutateVersion: func(result *MysqlResultSet) {
				result.Data[0][5] = "python"
			},
			wantError: "revision contract is not supported",
		},
		{
			name: "wrong definition schema",
			mutateVersion: func(result *MysqlResultSet) {
				result.Data[0][6] = int64(udf.SQLDefinitionSchemaVersion + 100)
			},
			wantError: "revision contract is not supported",
		},
		{
			name: "non volatile revision",
			mutateVersion: func(result *MysqlResultSet) {
				result.Data[0][8] = "IMMUTABLE"
			},
			wantError: "revision contract is not supported",
		},
		{
			name: "wrong null policy",
			mutateVersion: func(result *MysqlResultSet) {
				result.Data[0][9] = "STRICT"
			},
			wantError: "revision contract is not supported",
		},
		{
			name: "security contract differs from head",
			mutateVersion: func(result *MysqlResultSet) {
				result.Data[0][10] = "INVOKER"
			},
			wantError: "revision contract is not supported",
		},
		{
			name: "malformed logical argument metadata",
			mutateVersion: func(result *MysqlResultSet) {
				result.Data[0][1] = "{"
			},
			wantError: "argument metadata is invalid",
		},
		{
			name: "logical argument metadata disagrees",
			mutateVersion: func(result *MysqlResultSet) {
				result.Data[0][2] = `["int"]`
			},
			wantError: "argument metadata is invalid",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			background := &backgroundExecTest{}
			background.init()
			base := newBase()
			if tc.mutateBase != nil {
				tc.mutateBase(base)
			}
			background.sql2result[baseSQL] = base
			version := newRevision(body, fingerprint)
			if tc.mutateVersion != nil {
				tc.mutateVersion(version)
			}
			background.sql2result[revisionSQL] = version
			_, found, err := readSQLRevision(context.Background(), background, functionID, udf.LanguageSQL, nil)
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				require.False(t, found)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantFound, found)
		})
	}
}

func TestEnsurePythonUdfCatalogReadyRequiresCurrentSchema(t *testing.T) {
	setRoutineProtocolForTest(t, defines.MORPCMinVersion)
	bh := &backgroundExecTestWithHistory{}
	bh.init()
	bh.sql2result[pythonUdfCatalogIdentitySchemaCheck] = emptyCatalogProbeResult(6)
	bh.sql2result[functionRevisionCatalogSchemaCheck] = emptyCatalogProbeResult(20)
	require.NoError(t, ensurePythonUdfCatalogReady(context.Background(), bh))
	require.Equal(t, []string{
		pythonUdfCatalogIdentitySchemaCheck,
		functionRevisionCatalogSchemaCheck,
	}, bh.executedSqls)

	bh.init()
	bh.sql2result[pythonUdfCatalogIdentitySchemaCheck] = emptyCatalogProbeResult(6)
	wantErr := fmt.Errorf("missing current revision catalog")
	bh.sql2err[functionRevisionCatalogSchemaCheck] = wantErr
	err := ensurePythonUdfCatalogReady(context.Background(), bh)
	require.ErrorContains(t, err, "Python UDF catalog contract is not ready")
	require.ErrorContains(t, err, wantErr.Error())
	require.Equal(t, []string{
		pythonUdfCatalogIdentitySchemaCheck,
		functionRevisionCatalogSchemaCheck,
	}, bh.executedSqls)

	bh.init()
	bh.sql2result[pythonUdfCatalogIdentitySchemaCheck] = emptyCatalogProbeResult(1)
	bh.sql2result[functionRevisionCatalogSchemaCheck] = emptyCatalogProbeResult(20)
	err = ensurePythonUdfCatalogReady(context.Background(), bh)
	require.ErrorContains(t, err, "catalog probe returned 1 columns, expected 6")
}

func emptyCatalogProbeResult(columnCount int) *MysqlResultSet {
	result := &MysqlResultSet{}
	for index := 0; index < columnCount; index++ {
		column := &MysqlColumn{}
		column.SetName(fmt.Sprintf("column_%d", index))
		column.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
		result.AddColumn(column)
	}
	values := make([]interface{}, columnCount)
	for index := range values {
		values[index] = int64(0)
	}
	result.AddRow(values)
	return result
}

func TestValidateRestoredPythonRevisionCatalogChecksCurrentContract(t *testing.T) {
	body := pythonCatalogTestBody(t, types.T_int64)
	fingerprint, err := function.PythonRoutineFingerprint(body)
	require.NoError(t, err)
	decodedBody, err := function.DecodePythonRoutineBody(body)
	require.NoError(t, err)
	inputDescriptor, _, _, err := function.PythonSignatureMetadata(decodedBody.ArgTypes, decodedBody.ReturnDescriptors())
	require.NoError(t, err)
	query := fmt.Sprintf(
		"select %s from %s order by function_id, revision limit 128;",
		functionRevisionCatalogColumns,
		"mo_catalog.mo_function_revisions",
	)
	result := &MysqlResultSet{}
	for index := 0; index < 20; index++ {
		column := &MysqlColumn{}
		column.SetName(fmt.Sprintf("column_%d", index))
		column.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
		result.AddColumn(column)
	}
	result.AddRow([]interface{}{
		"44", "1", "1", "f", `[ {"name":"value","type":"bigint"} ]`, inputDescriptor, "bigint", body,
		"python", "1", udf.PythonABIContract, udf.PythonAdapterVersion,
		udf.PythonInlineArtifactDigest("f", "def f(ctx, value): return value"),
		func() string {
			value, digestErr := udf.PythonEnvironmentDigest()
			require.NoError(t, digestErr)
			return value
		}(),
		udf.PythonSDKVersion, udf.NullCallHandler, "VOLATILE", fingerprint, "2026-09-11 00:00:00", "INVOKER",
	})

	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result[query] = result
	require.NoError(t, validateRestoredFunctionRevisionCatalog(context.Background(), bh, context.Background()))

	// Validation must visit the page boundary even with a repeated digest.
	for revision := 2; revision <= restoredFunctionRevisionPageSize; revision++ {
		row := append([]interface{}(nil), result.Data[0]...)
		row[1] = strconv.Itoa(revision)
		result.AddRow(row)
	}
	next := fmt.Sprintf("select %s from mo_catalog.mo_function_revisions where function_id > 44 or (function_id = 44 and revision > 128) order by function_id, revision limit 128;", functionRevisionCatalogColumns)
	last := append([]interface{}(nil), result.Data[0]...)
	last[0], last[1] = "45", "1"
	page := newMrsForRestoreStringRows(strings.Split(functionRevisionCatalogColumns, ","), [][]interface{}{last})
	bh.init()
	bh.sql2result[query], bh.sql2result[next] = result, page
	bh.executedSQLs = nil
	require.NoError(t, validateRestoredFunctionRevisionCatalog(t.Context(), bh, t.Context()))
	require.Equal(t, []string{query, next}, bh.executedSQLs)
	page.Data[0][17] = "stale-fingerprint"
	require.ErrorContains(t, validateRestoredFunctionRevisionCatalog(t.Context(), bh, t.Context()), "fingerprint mismatch")
	bh.sql2err[next] = errors.New("page read failed")
	require.ErrorContains(t, validateRestoredFunctionRevisionCatalog(t.Context(), bh, t.Context()), "page read failed")
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, validateRestoredFunctionRevisionCatalog(cancelled, bh, cancelled), context.Canceled)

	result.Data[0][17] = "stale-fingerprint"
	bh.init()
	bh.sql2result[query] = result
	require.ErrorContains(t,
		validateRestoredFunctionRevisionCatalog(context.Background(), bh, context.Background()),
		"fingerprint mismatch",
	)
}

func TestValidateRestoredPythonRevisionCatalogRejectsMalformedContracts(t *testing.T) {
	body := pythonCatalogTestBody(t, types.T_int64)
	decoded, err := function.DecodePythonRoutineBody(body)
	require.NoError(t, err)
	inputDescriptor, _, _, err := function.PythonSignatureMetadata(decoded.ArgTypes, decoded.ReturnDescriptors())
	require.NoError(t, err)
	fingerprint, err := function.PythonRoutineFingerprint(body)
	require.NoError(t, err)
	baseRow := []string{
		"44", "1", "1", "f", `[{"name":"value","type":"bigint"}]`, inputDescriptor, "bigint", body,
		udf.LanguagePython, strconv.Itoa(udf.PythonDefinitionSchemaVersion), udf.PythonABIContract,
		udf.PythonAdapterVersion, decoded.ArtifactDigest, decoded.EnvironmentDigest, udf.PythonSDKVersion,
		decoded.NullPolicy, "VOLATILE", fingerprint, "2026-09-11 00:00:00", "INVOKER",
	}
	query := fmt.Sprintf(
		"select %s from %s order by function_id, revision limit 128;",
		functionRevisionCatalogColumns,
		"mo_catalog.mo_function_revisions",
	)
	newResult := func(row []string) *MysqlResultSet {
		result := &MysqlResultSet{}
		for index := range row {
			column := &MysqlColumn{}
			column.SetName(fmt.Sprintf("column_%d", index))
			column.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
			result.AddColumn(column)
		}
		values := make([]interface{}, len(row))
		for index := range row {
			values[index] = row[index]
		}
		result.AddRow(values)
		return result
	}
	for _, tc := range []struct {
		name  string
		index int
		value string
		want  string
	}{
		{name: "function identity", index: 0, value: "not-an-id", want: "invalid function identity"},
		{name: "zero revision", index: 1, value: "0", want: "invalid revision"},
		{name: "zero namespace", index: 2, value: "0", want: "invalid namespace version"},
		{name: "definition schema", index: 9, value: "future", want: "invalid definition schema"},
		{name: "unsupported ABI", index: 10, value: "future-abi", want: "unsupported execution contract"},
		{name: "body encoding", index: 7, value: "{", want: "body is invalid"},
		{name: "artifact digest binding", index: 12, value: strings.Repeat("a", 64), want: "metadata does not match"},
		{name: "argument JSON", index: 4, value: "{", want: "arguments are invalid"},
		{name: "argument descriptor", index: 5, value: "stale-descriptor", want: "argument descriptor mismatch"},
		{name: "volatility", index: 16, value: "IMMUTABLE", want: "unsupported execution contract"},
		{name: "security mode", index: 19, value: "DEFINER", want: "unsupported execution contract"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := append([]string(nil), baseRow...)
			row[tc.index] = tc.value
			background := &backgroundExecTest{}
			background.init()
			background.sql2result[query] = newResult(row)
			err := validateRestoredFunctionRevisionCatalog(context.Background(), background, context.Background())
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestValidateRestoredSharedRevisionCatalogAcceptsSQLAndRejectsTampering(t *testing.T) {
	args := `[ {"name":"value","type":"bigint"} ]`
	argTypes, err := userDefinedFunctionArgumentTypesFromJSON(args)
	require.NoError(t, err)
	body := "select value + 1"
	retType := "bigint"
	fingerprint, err := function.SQLRoutineFingerprint(body, argTypes, retType)
	require.NoError(t, err)
	query := fmt.Sprintf(
		"select %s from %s order by function_id, revision limit 128;",
		functionRevisionCatalogColumns,
		"mo_catalog.mo_function_revisions",
	)
	newResult := func(body, digest string) *MysqlResultSet {
		result := &MysqlResultSet{}
		for index := 0; index < 20; index++ {
			column := &MysqlColumn{}
			column.SetName(fmt.Sprintf("column_%d", index))
			column.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
			result.AddColumn(column)
		}
		result.AddRow([]interface{}{
			"45", "1", "1", "f", args, argTypes, retType, body,
			string(tree.SQL), strconv.Itoa(udf.SQLDefinitionSchemaVersion), "", "", "", "", "",
			udf.NullCallHandler, "VOLATILE", digest, "2026-09-11 00:00:00", "DEFINER",
		})
		return result
	}

	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result[query] = newResult(body, fingerprint)
	require.NoError(t, validateRestoredFunctionRevisionCatalog(context.Background(), bh, context.Background()))

	bh.init()
	bh.sql2result[query] = newResult("select value + 2", fingerprint)
	require.ErrorContains(t,
		validateRestoredFunctionRevisionCatalog(context.Background(), bh, context.Background()),
		"fingerprint mismatch",
	)
}

// Match the bounded SQL issued through the background executor.
const restoredHeadPageFixtureQuery = `with head_page as (
		select function_id, active_revision, namespace_version,
			canonical_input_descriptor, return_descriptor, signature_key_schema_version,
			signature_fingerprint, language, security_type
		from mo_catalog.mo_user_defined_function
		where lower(language) in ("python", "sql", "starlark", "jq", "aggregate", "callback") order by function_id limit 128)
		select cast(f.function_id as char), cast(f.active_revision as char), cast(f.namespace_version as char),
		cast(coalesce(r.revision, 0) as char), cast(coalesce(r.namespace_version, 0) as char),
		f.canonical_input_descriptor, f.return_descriptor,
		cast(f.signature_key_schema_version as char), f.signature_fingerprint,
		coalesce(r.arg_types, ''), coalesce(r.rettype, ''), coalesce(r.body, ''),
		lower(f.language), coalesce(r.definition_fingerprint, ''),
		coalesce(r.security_type, ''), coalesce(f.security_type, '')
		from head_page f
		left join (
			select function_id, revision, namespace_version, arg_types, rettype,
				body, definition_fingerprint, security_type
			from mo_catalog.mo_function_revisions
			where (function_id, revision) in (select function_id, active_revision from head_page)
		) r
			on r.function_id = f.function_id and r.revision = f.active_revision
			and r.namespace_version = f.namespace_version
		order by f.function_id;`

func TestValidateRestoredPythonCatalogHeadsBindsIdentityToActiveRevision(t *testing.T) {
	body := pythonCatalogTestBody(t, types.T_int64)
	decoded, err := function.DecodePythonRoutineBody(body)
	require.NoError(t, err)
	input, output, signature, err := function.PythonSignatureMetadata(decoded.ArgTypes, decoded.ReturnDescriptors())
	require.NoError(t, err)
	fingerprint, err := function.PythonRoutineFingerprint(body)
	require.NoError(t, err)
	query := restoredHeadPageFixtureQuery
	newResult := func() *MysqlResultSet {
		result := &MysqlResultSet{}
		for index := 0; index < 16; index++ {
			column := &MysqlColumn{}
			column.SetName(fmt.Sprintf("column_%d", index))
			column.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
			result.AddColumn(column)
		}
		result.AddRow([]interface{}{
			"44", "2", "3", "2", "3", input, output,
			fmt.Sprintf("%d", udf.PythonSignatureKeySchemaVersion), signature,
			input, "bigint", body, string(tree.PYTHON), fingerprint,
			"INVOKER", "INVOKER",
		})
		return result
	}

	b := &backgroundExecTest{}
	b.init()
	b.sql2result[query] = newResult()
	require.NoError(t, validateRestoredFunctionCatalogHeads(context.Background(), b, context.Background()))

	// The artifact digest does not bound the number of active heads that
	// reference it. Exercise another page using the same valid body.
	firstPage := newResult()
	for id := 45; id < 44+restoredFunctionRevisionPageSize; id++ {
		row := append([]interface{}(nil), firstPage.Data[0]...)
		row[0] = strconv.Itoa(id)
		firstPage.AddRow(row)
	}
	nextQuery := strings.Replace(query, " order by function_id limit 128)", " and function_id > 171 order by function_id limit 128)", 1)
	later := newResult()
	later.Data[0][0] = "172"
	b.init()
	b.executedSQLs = nil
	b.sql2result[query], b.sql2result[nextQuery] = firstPage, later
	require.NoError(t, validateRestoredFunctionCatalogHeads(context.Background(), b, context.Background()))
	require.Equal(t, []string{query, nextQuery}, b.executedSQLs)

	later.Data[0][8] = "stale-signature"
	require.ErrorContains(t, validateRestoredFunctionCatalogHeads(context.Background(), b, context.Background()), "head identity does not match")
	later.Data[0][0] = "171"
	require.ErrorContains(t, validateRestoredFunctionCatalogHeads(context.Background(), b, context.Background()), "non-increasing function identity")

	mutated := newResult()
	mutated.Data[0][1] = "1"
	b.init()
	b.sql2result[query] = mutated
	require.ErrorContains(t,
		validateRestoredFunctionCatalogHeads(context.Background(), b, context.Background()),
		"active revision does not exist",
	)

	mutated = newResult()
	mutated.Data[0][8] = "stale-signature"
	b.init()
	b.sql2result[query] = mutated
	require.ErrorContains(t,
		validateRestoredFunctionCatalogHeads(context.Background(), b, context.Background()),
		"head identity does not match",
	)
}

func TestValidateRestoredLegacyPythonHeadIsPreservedButInert(t *testing.T) {
	query := restoredHeadPageFixtureQuery
	legacy := func(active, namespace string) *MysqlResultSet {
		result := &MysqlResultSet{}
		for index := 0; index < 16; index++ {
			column := &MysqlColumn{}
			column.SetName(fmt.Sprintf("column_%d", index))
			column.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
			result.AddColumn(column)
		}
		result.AddRow([]interface{}{
			"46", active, namespace, "0", "0", "", "", "0", "", "", "", "",
			string(tree.PYTHON), "", "INVOKER", "INVOKER",
		})
		return result
	}

	b := &backgroundExecTest{}
	b.init()
	b.sql2result[query] = legacy("0", "0")
	require.NoError(t, validateRestoredFunctionCatalogHeads(context.Background(), b, context.Background()))

	b.init()
	b.sql2result[query] = legacy("1", "0")
	require.ErrorContains(t,
		validateRestoredFunctionCatalogHeads(context.Background(), b, context.Background()),
		"invalid namespace version",
	)
}

func TestValidateRestoredSharedCatalogHeadsChecksSQLRevision(t *testing.T) {
	args := `[ {"name":"value","type":"bigint"} ]`
	argTypes, err := userDefinedFunctionArgumentTypesFromJSON(args)
	require.NoError(t, err)
	body := "select value + 1"
	retType := "bigint"
	fingerprint, err := function.SQLRoutineFingerprint(body, argTypes, retType)
	require.NoError(t, err)
	query := restoredHeadPageFixtureQuery
	newResult := func(body, digest string) *MysqlResultSet {
		result := &MysqlResultSet{}
		for index := 0; index < 16; index++ {
			column := &MysqlColumn{}
			column.SetName(fmt.Sprintf("column_%d", index))
			column.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
			result.AddColumn(column)
		}
		result.AddRow([]interface{}{
			"45", "1", "1", "1", "1", "", "", "0", "",
			argTypes, retType, body, string(tree.SQL), digest,
			"DEFINER", "DEFINER",
		})
		return result
	}

	b := &backgroundExecTest{}
	b.init()
	b.sql2result[query] = newResult(body, fingerprint)
	require.NoError(t, validateRestoredFunctionCatalogHeads(context.Background(), b, context.Background()))

	b.init()
	b.sql2result[query] = newResult("select value + 2", fingerprint)
	require.ErrorContains(t,
		validateRestoredFunctionCatalogHeads(context.Background(), b, context.Background()),
		"head fingerprint does not match",
	)
}

// An in-process head (Starlark, aggregate) binds its fingerprint to its
// language and its active revision.
func TestValidateRestoredSharedCatalogHeadsChecksInProcessRevision(t *testing.T) {
	argTypes := `["bigint"]`
	retType := "bigint"
	starlark, err := starlarkudf.EncodeBody(starlarkudf.NewBody("", "def main(v): return v + 1"))
	require.NoError(t, err)
	aggregate := `{"definition_schema_version":1,"stype":[{"oid":23,"width":64,"scale":-1}],"sfunc":{"builtin":"+"}}`
	for _, c := range []struct{ language, body string }{
		{string(tree.STARLARK), starlark},
		{udf.LanguageAggregate, aggregate},
	} {
		fingerprint, err := function.InProcessRoutineFingerprint(c.language, c.body, argTypes, retType)
		require.NoError(t, err)
		sqlFingerprint, err := function.SQLRoutineFingerprint(c.body, argTypes, retType)
		require.NoError(t, err)
		newResult := func(body, digest, security string) *MysqlResultSet {
			result := &MysqlResultSet{}
			for index := 0; index < 16; index++ {
				column := &MysqlColumn{}
				column.SetName(fmt.Sprintf("column_%d", index))
				column.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
				result.AddColumn(column)
			}
			result.AddRow([]interface{}{
				"46", "1", "1", "1", "1", "", "", "0", "",
				argTypes, retType, body, c.language, digest,
				security, security,
			})
			return result
		}
		validate := func(result *MysqlResultSet) error {
			b := &backgroundExecTest{}
			b.init()
			b.sql2result[restoredHeadPageFixtureQuery] = result
			return validateRestoredFunctionCatalogHeads(context.Background(), b, context.Background())
		}

		require.NoError(t, validate(newResult(c.body, fingerprint, "DEFINER")), c.language)
		require.ErrorContains(t, validate(newResult(c.body, sqlFingerprint, "DEFINER")),
			"restored "+c.language+" function 46 head fingerprint does not match")
		require.ErrorContains(t, validate(newResult(c.body, fingerprint, "INVOKER")),
			"inconsistent security contract")
	}
}

func TestReadPythonRevisionRequiresPersistedIdentitySignature(t *testing.T) {
	body := pythonCatalogTestBody(t, types.T_int64)
	inputDescriptor, returnDescriptor, signatureFingerprint, err := func() (string, string, string, error) {
		decoded, decodeErr := function.DecodePythonRoutineBody(body)
		if decodeErr != nil {
			return "", "", "", decodeErr
		}
		return function.PythonSignatureMetadata(decoded.ArgTypes, decoded.ReturnDescriptors())
	}()
	require.NoError(t, err)
	fingerprint, err := function.PythonRoutineFingerprint(body)
	require.NoError(t, err)
	environment, err := udf.PythonEnvironmentDigest()
	require.NoError(t, err)
	query := pythonRevisionCatalogSQL(nil, 44)
	result := &MysqlResultSet{}
	for index := 0; index < 23; index++ {
		column := &MysqlColumn{}
		column.SetName(fmt.Sprintf("column_%d", index))
		if index == 0 || index == 1 || index == 2 || index == 5 || index == 12 {
			column.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
		} else {
			column.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
		}
		result.AddColumn(column)
	}
	result.AddRow([]interface{}{
		int64(1), int64(1), int64(1), inputDescriptor, returnDescriptor, int64(udf.PythonSignatureKeySchemaVersion), signatureFingerprint,
		`[{"name":"value","type":"bigint"}]`, inputDescriptor, body, "python", "bigint", int64(udf.PythonDefinitionSchemaVersion),
		udf.PythonABIContract, udf.PythonAdapterVersion, udf.PythonSDKVersion, udf.NullCallHandler, "VOLATILE", fingerprint,
		udf.PythonInlineArtifactDigest("f", "def f(ctx, value): return value"), environment,
		"INVOKER", "INVOKER",
	})
	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result[query] = result
	revision, err := readPythonRevision(context.Background(), bh, 44, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(1), revision.Revision)
	require.Equal(t, inputDescriptor, revision.CanonicalInputDescriptor)

	result.Data[0][3] = "[]"
	bh.init()
	bh.sql2result[query] = result
	_, err = readPythonRevision(context.Background(), bh, 44, nil)
	require.ErrorContains(t, err, "identity descriptor metadata mismatch")

	result.Data[0][3] = inputDescriptor
	result.Data[0][8] = "[]"
	bh.init()
	bh.sql2result[query] = result
	_, err = readPythonRevision(context.Background(), bh, 44, nil)
	require.ErrorContains(t, err, "revision argument descriptor mismatch")

	result.Data[0][8] = inputDescriptor
	result.Data[0][21] = "DEFINER"
	bh.init()
	bh.sql2result[query] = result
	_, err = readPythonRevision(context.Background(), bh, 44, nil)
	require.ErrorContains(t, err, "revision contract is not supported")

	// An outer join lets us distinguish an unversioned legacy row from
	// dangling or partially published revision metadata.
	result.Data[0][2] = nil
	bh.init()
	bh.sql2result[query] = result
	_, err = readPythonRevision(context.Background(), bh, 44, nil)
	require.ErrorContains(t, err, "invalid revision head")

	result.Data[0][0], result.Data[0][1] = int64(0), int64(0)
	bh.init()
	bh.sql2result[query] = result
	_, err = readPythonRevision(context.Background(), bh, 44, nil)
	require.ErrorContains(t, err, "invalid revision head")

	result.Data[0][3], result.Data[0][4] = "", ""
	result.Data[0][5], result.Data[0][6] = int64(0), ""
	bh.init()
	bh.sql2result[query] = result
	revision, err = readPythonRevision(context.Background(), bh, 44, nil)
	require.NoError(t, err)
	require.Equal(t, pythonRevisionCatalogRow{}, revision)
}

func TestMatchUserDefinedFunctionCandidatesUsesExactPythonDescriptor(t *testing.T) {
	decimal2, err := function.NewPythonTypeDescriptor(types.New(types.T_decimal64, 18, 2))
	require.NoError(t, err)
	decimal6, err := function.NewPythonTypeDescriptor(types.New(types.T_decimal64, 18, 6))
	require.NoError(t, err)
	returnType, err := function.NewPythonTypeDescriptor(types.T_decimal64.ToType())
	require.NoError(t, err)
	exact2, err := canonicalPythonInputDescriptor([]function.PythonTypeDescriptor{decimal2}, []function.PythonTypeDescriptor{returnType})
	require.NoError(t, err)
	exact6, err := canonicalPythonInputDescriptor([]function.PythonTypeDescriptor{decimal6}, []function.PythonTypeDescriptor{returnType})
	require.NoError(t, err)

	result := &MysqlResultSet{}
	for _, name := range []string{"function_id", "args", "language", "arg_types", "canonical_input_descriptor"} {
		column := &MysqlColumn{}
		column.SetName(name)
		if name == "function_id" {
			column.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
		} else {
			column.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
		}
		result.AddColumn(column)
	}
	result.AddRow([]interface{}{int64(51), `[{"name":"value","type":"decimal"}]`, "python", exact2, exact2})
	result.AddRow([]interface{}{int64(52), `[{"name":"value","type":"decimal"}]`, "python", exact6, exact6})
	result.AddRow([]interface{}{int64(53), `[{"name":"value","type":"decimal"}]`, "sql", `["decimal"]`, ""})

	ids, err := matchUserDefinedFunctionCandidates(context.Background(), []ExecResult{result}, "python", `["decimal"]`, exact2)
	require.NoError(t, err)
	// A SQL routine with the same logical signature still occupies the shared
	// namespace. The exact descriptor distinguishes the two Python overloads;
	// it does not permit an ambiguous SQL/Python pair.
	require.Equal(t, []int64{51, 53}, ids)

	ids, err = matchUserDefinedFunctionCandidates(context.Background(), []ExecResult{result}, "sql", `["decimal"]`, `["decimal"]`)
	require.NoError(t, err)
	require.Equal(t, []int64{51, 52, 53}, ids)
}

func TestMatchUserDefinedFunctionCandidatesRejectsPythonRowWithoutExactDescriptor(t *testing.T) {
	result := &MysqlResultSet{}
	for _, name := range []string{"function_id", "args", "language", "arg_types", "canonical_input_descriptor"} {
		column := &MysqlColumn{}
		column.SetName(name)
		if name == "function_id" {
			column.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
		} else {
			column.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
		}
		result.AddColumn(column)
	}
	result.AddRow([]interface{}{int64(54), `[{"name":"value","type":"int"}]`, "python", `["int"]`, ""})

	_, err := matchUserDefinedFunctionCandidates(context.Background(), []ExecResult{result}, "python", `["int"]`, `{"types":[]}`)
	require.ErrorContains(t, err, "has no exact input descriptor")
}

func TestMatchUserDefinedFunctionCandidatesRejectsSplitResultSets(t *testing.T) {
	result := emptyCatalogProbeResult(5)
	_, err := matchUserDefinedFunctionCandidates(
		context.Background(),
		[]ExecResult{result, result},
		string(tree.PYTHON), `[]`, `[]`,
	)
	require.ErrorContains(t, err, "function catalog candidate lookup returned 2 result sets")
}

func TestMatchUserDefinedFunctionCandidatesAcceptsEmptyLookup(t *testing.T) {
	ids, err := matchUserDefinedFunctionCandidates(
		context.Background(), nil,
		string(tree.PYTHON), `[]`, `[]`,
	)
	require.NoError(t, err)
	require.Empty(t, ids)
}

func TestPythonDropSignatureUsesExactDescriptor(t *testing.T) {
	statement, err := parsers.ParseOne(context.Background(), dialect.MYSQL, "drop function db.f(decimal(18,2))", 1)
	require.NoError(t, err)
	defer statement.Free()
	drop, ok := statement.(*tree.DropFunction)
	require.True(t, ok)

	decimal2, err := function.NewPythonTypeDescriptor(types.New(types.T_decimal128, 18, 2))
	require.NoError(t, err)
	decimal6, err := function.NewPythonTypeDescriptor(types.New(types.T_decimal128, 18, 6))
	require.NoError(t, err)
	returnType, err := function.NewPythonTypeDescriptor(types.T_decimal64.ToType())
	require.NoError(t, err)
	makeBody := func(argument function.PythonTypeDescriptor) string {
		source := "def f(ctx, value): return value"
		environment, environmentErr := udf.PythonEnvironmentDigest()
		require.NoError(t, environmentErr)
		body, bodyErr := json.Marshal(function.PythonRoutineBody{
			DefinitionSchemaVersion: udf.PythonDefinitionSchemaVersion,
			Handler:                 "f",
			Source:                  source,
			Mode:                    "SCALAR",
			NullPolicy:              udf.NullCallHandler,
			ABIContract:             udf.PythonABIContract,
			AdapterVersion:          udf.PythonAdapterVersion,
			ArtifactDigest:          udf.PythonInlineArtifactDigest("f", source),
			EnvironmentDigest:       environment,
			SDKVersion:              udf.PythonSDKVersion,
			ArgTypes:                []function.PythonTypeDescriptor{argument},
			ReturnType:              &returnType,
		})
		require.NoError(t, bodyErr)
		return string(body)
	}

	require.True(t, pythonDropSignatureMatches(drop.Args, makeBody(decimal2)))
	require.False(t, pythonDropSignatureMatches(drop.Args, makeBody(decimal6)))

	// Exercise the catalog projection wiring, not only the descriptor helper.
	ctrl := gomock.NewController(t)
	ses := newSes(nil, ctrl)
	ctx := ses.GetTxnHandler().GetTxnCtx()
	bh := &backgroundExecTest{}
	bh.init()
	stub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer stub.Reset()
	checkDB, err := getSqlForCheckDatabaseByAccount(ctx, "db")
	require.NoError(t, err)
	bh.sql2result[checkDB] = newMrsForCheckDatabase([][]interface{}{{int64(1)}})
	bh.sql2result[fmt.Sprintf(checkUdfArgs, "f", "db")] = newMrsForCheckUdfArgs([][]interface{}{
		{`[{"name":"value","type":"decimal"}]`, int64(101), makeBody(decimal2)},
		{`[{"name":"value","type":"decimal"}]`, int64(102), makeBody(decimal6)},
	})
	bh.sql2result[udaDependentsSQL] = newMrsForCheckUdfArgs(nil)
	require.NoError(t, doDropFunction(ctx, ses, drop, nil))
	require.Contains(t, bh.executedSQLs, fmt.Sprintf(deleteUserDefinedFunctionFormat, 101))
	require.Contains(t, bh.executedSQLs, fmt.Sprintf(deleteUserDefinedFunctionRevisionsFormat, 101))
	require.NotContains(t, bh.executedSQLs, fmt.Sprintf(deleteUserDefinedFunctionFormat, 102))
	require.NotContains(t, bh.executedSQLs, fmt.Sprintf(deleteUserDefinedFunctionRevisionsFormat, 102))
}

func TestSQLRevisionReplacementRejectsIncompleteHead(t *testing.T) {
	for _, head := range [][2]int64{{0, 1}, {1, 0}} {
		t.Run(fmt.Sprint(head), func(t *testing.T) {
			bh := &backgroundExecTestWithHistory{}
			bh.init()
			bh.sql2result[functionRevisionCatalogSchemaCheck] = emptyCatalogProbeResult(20)
			id := int64(92)
			bh.sql2result[fmt.Sprintf("select language from mo_catalog.mo_user_defined_function where function_id = %d;", id)] = singleStringResult("language", string(tree.SQL))
			result := &MysqlResultSet{}
			for _, name := range []string{"active_revision", "namespace_version"} {
				column := &MysqlColumn{}
				column.SetName(name)
				column.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
				result.AddColumn(column)
			}
			result.AddRow([]interface{}{head[0], head[1]})
			bh.sql2result[fmt.Sprintf("select active_revision, namespace_version from mo_catalog.mo_user_defined_function where function_id = %d;", id)] = result
			err := persistUserDefinedFunction(context.Background(), bh, &TenantInfo{User: "owner"}, 7, userDefinedFunctionDefinition{
				name: "incomplete_head", args: `[{"name":"value","type":"bigint"}]`, argTypes: `["bigint"]`, retType: "bigint", body: "select value + 2", lang: string(tree.SQL), dbName: "db1",
			}, &id)
			require.ErrorContains(t, err, "invalid revision head")
			for _, sql := range bh.executedSqls {
				require.NotContains(t, sql, "insert into")
				require.NotContains(t, sql, "update mo_catalog.mo_user_defined_function")
			}
		})
	}
}
