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
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/metric/mometric"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace"
)

func newActivationAccountRowResultSet(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}
	colID := &MysqlColumn{}
	colID.SetName("account_id")
	colID.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
	colName := &MysqlColumn{}
	colName.SetName("account_name")
	colName.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	colVer := &MysqlColumn{}
	colVer.SetName("view_metadata_version")
	colVer.SetColumnType(defines.MYSQL_TYPE_SHORT)
	mrs.AddColumn(colID)
	mrs.AddColumn(colName)
	mrs.AddColumn(colVer)
	for _, r := range rows {
		mrs.AddRow(r)
	}
	return mrs
}

func newActivationViewsPageResultSet(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}
	for _, name := range []string{"rel_id", "reldatabase", "relname", "def_bytes", "viewdef"} {
		col := &MysqlColumn{}
		col.SetName(name)
		if name == "rel_id" || name == "def_bytes" {
			col.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
		} else {
			col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
		}
		mrs.AddColumn(col)
	}
	for _, r := range rows {
		if len(r) == 4 {
			defStr, _ := r[3].(string)
			mrs.AddRow([]interface{}{r[0], r[1], r[2], uint64(len(defStr)), defStr})
			continue
		}
		mrs.AddRow(r)
	}
	return mrs
}

func newActivationViewDefResultSet(viewdef string) *MysqlResultSet {
	mrs := &MysqlResultSet{}
	col := &MysqlColumn{}
	col.SetName("viewdef")
	col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(col)
	mrs.AddRow([]interface{}{viewdef})
	return mrs
}

func mustEncodeViewDataJSON(t *testing.T, stmt string, db *string, lower *int64) string {
	t.Helper()
	vd := map[string]any{
		"Stmt": stmt,
	}
	if db != nil {
		vd["DefaultDatabase"] = *db
	}
	if lower != nil {
		vd["lower_case_table_names"] = *lower
	}
	raw, err := json.Marshal(vd)
	require.NoError(t, err)
	return string(raw)
}

func TestAlterAccountViewMetadataGuardsAndIdempotency(t *testing.T) {
	ses, _, cleanup := setupViewModeEpochSession(t, sysAccountID)
	defer cleanup()

	// Non-sys tenant rejected.
	ses.SetTenantInfo(&TenantInfo{Tenant: "t1", TenantID: 10, User: "admin", DefaultRole: "accountadmin"})
	require.ErrorContains(t, doAlterAccountViewMetadata(t.Context(), ses, "t1", "DERIVED"), "system administrator")

	// Restore sys admin.
	ses.SetTenantInfo(&TenantInfo{Tenant: sysAccountName, TenantID: sysAccountID, User: rootName, DefaultRole: moAdminRoleName})

	// Unsupported mode values rejected.
	require.ErrorContains(t, doAlterAccountViewMetadata(t.Context(), ses, "t1", "COMPAT"), "DERIVED")
	require.ErrorContains(t, doAlterAccountViewMetadata(t.Context(), ses, "t1", "INVALID"), "DERIVED")

	// Idempotent when already version=1: must not issue UPDATE.
	var updated bool
	bh := &backgroundExecTest{}
	bh.init()
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(sql string) (*MysqlResultSet, error) {
			if strings.Contains(sql, "from mo_catalog.mo_account where account_name") {
				return newActivationAccountRowResultSet([][]interface{}{{uint64(10), "t1", uint64(1)}}), nil
			}
			if strings.Contains(sql, "update mo_catalog.mo_account") {
				updated = true
				return nil, nil
			}
			return nil, moerr.NewInternalErrorNoCtxf("unexpected sql: %s", sql)
		},
	}
	stub := gostub.StubFunc(&NewBackgroundExec, wrapper)
	defer stub.Reset()

	require.NoError(t, doAlterAccountViewMetadata(t.Context(), ses, "t1", "derived"))
	require.False(t, updated)
}

func TestAlterAccountViewMetadataPreflightAndPagination(t *testing.T) {
	ses, _, cleanup := setupViewModeEpochSession(t, sysAccountID)
	defer cleanup()
	ses.SetTenantInfo(&TenantInfo{Tenant: sysAccountName, TenantID: sysAccountID, User: rootName, DefaultRole: moAdminRoleName})

	db := "app"
	lower := int64(1)
	validDef := mustEncodeViewDataJSON(t, "create view app.v as select count(*) from app.t", &db, &lower)
	sysColsDef := mustEncodeViewDataJSON(t, sysview.InformationSchemaColumnsDDL, &db, &lower)
	legacyNoDB := mustEncodeViewDataJSON(t, "create view app.v_bad as select a from app.t", nil, &lower)
	legacyStar := mustEncodeViewDataJSON(t, "create view app.v_star as select * from app.t", &db, &lower)

	// 1. Legacy definition without DefaultDatabase blocks activation without UPDATE.
	var updated bool
	bh := &backgroundExecTest{}
	bh.init()
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(sql string) (*MysqlResultSet, error) {
			if strings.Contains(sql, "from mo_catalog.mo_account where account_name") {
				return newActivationAccountRowResultSet([][]interface{}{{uint64(10), "t1", uint64(0)}}), nil
			}
			if strings.Contains(sql, "select viewdef from mo_catalog.mo_tables") {
				return newActivationViewDefResultSet(legacyNoDB), nil
			}
			if strings.Contains(sql, "from mo_catalog.mo_tables") {
				return newActivationViewsPageResultSet([][]interface{}{
					{uint64(101), "app", "v_bad", legacyNoDB},
				}), nil
			}
			if strings.Contains(sql, "update mo_catalog.mo_account") {
				updated = true
			}
			return nil, nil
		},
	}
	stub := gostub.StubFunc(&NewBackgroundExec, wrapper)
	defer stub.Reset()

	err := doAlterAccountViewMetadata(t.Context(), ses, "t1", "DERIVED")
	require.ErrorContains(t, err, "ALTER VIEW repair")
	require.NotContains(t, err.Error(), "select a from app.t")
	require.False(t, updated)

	// 2. Unfrozen star blocks activation without UPDATE.
	wrapper.onQuery = func(sql string) (*MysqlResultSet, error) {
		if strings.Contains(sql, "from mo_catalog.mo_account where account_name") {
			return newActivationAccountRowResultSet([][]interface{}{{uint64(10), "t1", uint64(0)}}), nil
		}
		if strings.Contains(sql, "select viewdef from mo_catalog.mo_tables") {
			return newActivationViewDefResultSet(legacyStar), nil
		}
		if strings.Contains(sql, "from mo_catalog.mo_tables") {
			return newActivationViewsPageResultSet([][]interface{}{
				{uint64(102), "app", "v_star", legacyStar},
			}), nil
		}
		if strings.Contains(sql, "update mo_catalog.mo_account") {
			updated = true
		}
		return nil, nil
	}
	err = doAlterAccountViewMetadata(t.Context(), ses, "t1", "DERIVED")
	require.ErrorContains(t, err, "LEGACY_STAR_UNAVAILABLE")
	require.False(t, updated)

	// 3. Multi-page keyset scan (>64 views) + known I_S.COLUMNS succeeds and updates to 1.
	page1Rows := make([][]interface{}, viewMetadataActivationPageSize)
	for i := range page1Rows {
		page1Rows[i] = []interface{}{uint64(i + 1), "app", fmt.Sprintf("v_%d", i+1), validDef}
	}
	page2Rows := [][]interface{}{
		{uint64(100), "information_schema", "columns", sysColsDef},
	}
	var seenOffsets []string
	wrapper.onQuery = func(sql string) (*MysqlResultSet, error) {
		if strings.Contains(sql, "from mo_catalog.mo_account where account_name") {
			return newActivationAccountRowResultSet([][]interface{}{{uint64(10), "t1", uint64(0)}}), nil
		}
		if strings.Contains(sql, "select viewdef from mo_catalog.mo_tables") {
			if strings.Contains(sql, "rel_id = 100") {
				return newActivationViewDefResultSet(sysColsDef), nil
			}
			return newActivationViewDefResultSet(validDef), nil
		}
		if strings.Contains(sql, "from mo_catalog.mo_tables") {
			seenOffsets = append(seenOffsets, sql)
			if strings.Contains(sql, "rel_id > 0") {
				return newActivationViewsPageResultSet(page1Rows), nil
			}
			if strings.Contains(sql, "rel_id > 64") {
				return newActivationViewsPageResultSet(page2Rows), nil
			}
			return newActivationViewsPageResultSet(nil), nil
		}
		if strings.Contains(sql, "update mo_catalog.mo_account set view_metadata_version = 1") {
			updated = true
		}
		return nil, nil
	}
	require.NoError(t, doAlterAccountViewMetadata(t.Context(), ses, "t1", "DERIVED"))
	require.True(t, updated)
	require.Len(t, seenOffsets, 2)
}

func TestRestoreAccountViewMetadataProjectionAndValidation(t *testing.T) {
	bh := &backgroundExecTest{}
	bh.init()

	// 1. Missing view_metadata_version column in historical snapshot projects Compat (0).
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(sql string) (*MysqlResultSet, error) {
			if strings.Contains(sql, "from mo_catalog.mo_columns") {
				return newSingleInt64ResultSet(0, false), nil
			}
			return nil, moerr.NewInternalErrorNoCtxf("unexpected sql: %s", sql)
		},
	}
	mode, err := readHistoricalAccountViewMetadataVersion(t.Context(), wrapper, 1000, "acc1")
	require.NoError(t, err)
	require.Equal(t, ViewMetadataModeCompat, mode)

	// 2. Catalog/RPC error during schema check must fail, never project 0.
	wrapper.onQuery = func(sql string) (*MysqlResultSet, error) {
		return nil, moerr.NewInternalErrorNoCtx("snapshot rpc error")
	}
	mode, err = readHistoricalAccountViewMetadataVersion(t.Context(), wrapper, 1000, "acc1")
	require.ErrorContains(t, err, "snapshot rpc error")
	require.Equal(t, ViewMetadataModeUnset, mode)

	// 3. Restoring legacy view into DERIVED target rejects before publish.
	lower := int64(1)
	legacyStar := mustEncodeViewDataJSON(t, "create view app.v_star as select * from app.t", nil, &lower)
	wrapper.onQuery = func(sql string) (*MysqlResultSet, error) {
		if strings.Contains(sql, "from mo_catalog.mo_account where account_id = 10 for update") {
			return newSingleInt64ResultSet(1, true), nil
		}
		if strings.Contains(sql, "from mo_catalog.mo_tables") {
			mrs := &MysqlResultSet{}
			col := &MysqlColumn{}
			col.SetName("viewdef")
			col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
			mrs.AddColumn(col)
			mrs.AddRow([]interface{}{legacyStar})
			return mrs, nil
		}
		return nil, nil
	}
	err = validateRestoredViewsForTargetAccountMode(t.Context(), wrapper, 10, map[string]*tableInfo{
		"app.v_star": {dbName: "app", tblName: "v_star"},
	})
	require.ErrorContains(t, err, "ALTER VIEW repair")

	// 4. Existing target keeps its DERIVED mode (applyRestoredAccountViewMetadataVersion is no-op when !isNewAccount).
	require.NoError(t, applyRestoredAccountViewMetadataVersion(context.Background(), wrapper, 10, ViewMetadataModeCompat, false))
}

func TestRestoreAccountViewMetadataAdditionalCoverage(t *testing.T) {
	bh := &backgroundExecTest{}
	bh.init()

	// nil bh guard
	_, err := readHistoricalAccountViewMetadataVersion(t.Context(), nil, 1000, "acc1")
	require.Error(t, err)

	// Column present, value 1 -> ViewMetadataModeDerived
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(sql string) (*MysqlResultSet, error) {
			if strings.Contains(sql, "from mo_catalog.mo_columns") {
				return newSingleInt64ResultSet(1, true), nil
			}
			if strings.Contains(sql, "from mo_catalog.mo_account {MO_TS = 1000}") {
				return newSingleInt64ResultSet(1, true), nil
			}
			return nil, nil
		},
	}
	mode, err := readHistoricalAccountViewMetadataVersion(t.Context(), wrapper, 1000, "acc1")
	require.NoError(t, err)
	require.Equal(t, ViewMetadataModeDerived, mode)

	// Column present, missing row -> error
	wrapper.onQuery = func(sql string) (*MysqlResultSet, error) {
		if strings.Contains(sql, "from mo_catalog.mo_columns") {
			return newSingleInt64ResultSet(1, true), nil
		}
		return newSingleInt64ResultSet(0, false), nil
	}
	_, err = readHistoricalAccountViewMetadataVersion(t.Context(), wrapper, 1000, "acc1")
	require.ErrorContains(t, err, "missing historical mo_account row")

	// validateRestoredViewsForTargetAccountMode: target in Compat (0) skips view validation;
	// target in Derived (1) allows explicit-column valid view and system database entries.
	require.NoError(t, validateRestoredViewsForTargetAccountMode(t.Context(), wrapper, 10, nil))
	wrapper.onQuery = func(sql string) (*MysqlResultSet, error) {
		if strings.Contains(sql, "from mo_catalog.mo_account where account_id = 10 for update") {
			return newSingleInt64ResultSet(0, true), nil
		}
		return nil, nil
	}
	require.NoError(t, validateRestoredViewsForTargetAccountMode(t.Context(), wrapper, 10, map[string]*tableInfo{
		"app.v1": {dbName: "app", tblName: "v1"},
	}))

	lower := int64(1)
	db := "app"
	validViewJSON := mustEncodeViewDataJSON(t, "create view app.v_ok (c1) as select 1", &db, &lower)
	wrapper.onQuery = func(sql string) (*MysqlResultSet, error) {
		if strings.Contains(sql, "from mo_catalog.mo_account where account_id = 10 for update") {
			return newSingleInt64ResultSet(1, true), nil
		}
		if strings.Contains(sql, "from mo_catalog.mo_tables") {
			mrs := &MysqlResultSet{}
			col := &MysqlColumn{}
			col.SetName("viewdef")
			col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
			mrs.AddColumn(col)
			mrs.AddRow([]interface{}{validViewJSON})
			return mrs, nil
		}
		return nil, nil
	}
	require.NoError(t, validateRestoredViewsForTargetAccountMode(t.Context(), wrapper, 10, map[string]*tableInfo{
		"mo_catalog.v_sys": {dbName: "mo_catalog", tblName: "v_sys"},
		"app.v_ok":         {dbName: "app", tblName: "v_ok"},
	}))

	// applyRestoredAccountViewMetadataVersion: new account with DERIVED source passes preflight and updates to 1.
	updatedToOne := false
	wrapper.onQuery = func(sql string) (*MysqlResultSet, error) {
		if strings.Contains(sql, "from mo_catalog.mo_account where account_id = 11 for update") {
			return newSingleInt64ResultSet(0, true), nil
		}
		if strings.Contains(sql, "from mo_catalog.mo_tables") {
			return newActivationViewsPageResultSet(nil), nil
		}
		if strings.Contains(sql, "update mo_catalog.mo_account set view_metadata_version = 1 where account_id = 11") {
			updatedToOne = true
		}
		return nil, nil
	}
	require.NoError(t, applyRestoredAccountViewMetadataVersion(t.Context(), wrapper, 11, ViewMetadataModeDerived, true))
	require.True(t, updatedToOne)
}

func TestActivationAdminRoleAndSystemTemplateValidation(t *testing.T) {
	ses, _, cleanup := setupViewModeEpochSession(t, sysAccountID)
	defer cleanup()

	// Sys tenant non-admin role must be rejected.
	ses.SetTenantInfo(&TenantInfo{
		Tenant:        sysAccountName,
		TenantID:      sysAccountID,
		User:          "non_admin",
		DefaultRole:   "public",
		DefaultRoleID: 99,
	})
	require.ErrorContains(t, doAlterAccountViewMetadata(t.Context(), ses, "t1", "DERIVED"), "system administrator")

	// Known information_schema system views pass only with trusted templates and reject unknown/empty definitions.
	require.NoError(t, validatePersistedViewRowForDerivedMode(t.Context(), "information_schema", "views", sysview.InformationSchemaViewsDDL))
	require.NoError(t, validatePersistedViewRowForDerivedMode(t.Context(), "information_schema", "views", mustEncodeViewDataJSON(t, sysview.InformationSchemaViewsLegacyDDL, nil, nil)))
	require.NoError(t, validatePersistedViewRowForDerivedMode(t.Context(), "information_schema", "tables", sysview.InformationSchemaTablesV41DDL))
	require.NoError(t, validatePersistedViewRowForDerivedMode(t.Context(), "information_schema", "partitions", sysview.InformationSchemaPartitionsRelease428DDL))
	require.ErrorContains(t, validatePersistedViewRowForDerivedMode(t.Context(), "information_schema", "views", "CREATE VIEW information_schema.VIEWS AS SELECT 1"), "unsupported system view information_schema.views template")
	require.ErrorContains(t, validatePersistedViewRowForDerivedMode(t.Context(), "information_schema", "tables", "   "), "empty definition")
	// Legacy bootstrap views in other protected system databases (mo_catalog, system, system_metrics)
	// upgraded from predecessor releases omit creation-time lower_case_table_names, but must still
	// match their canonical built-in templates.
	require.NoError(t, validatePersistedViewRowForDerivedMode(t.Context(), "mo_catalog", "mo_sessions", mustEncodeViewDataJSON(t, MoCatalogMoSessionsDDL, nil, nil)))
	require.NoError(t, validatePersistedViewRowForDerivedMode(t.Context(), "system", "error_info", mustEncodeViewDataJSON(t, motrace.TrustedSystemViewDefinitions(t.Context())["error_info"], nil, nil)))
	require.NoError(t, validatePersistedViewRowForDerivedMode(t.Context(), "system_metrics", "server_connections", mustEncodeViewDataJSON(t, mometric.TrustedMetricViewDefinitions(t.Context())["server_connections"], nil, nil)))
	require.NoError(t, validatePersistedViewRowForDerivedMode(t.Context(), "system_metrics", "mo_log_message_count", mustEncodeViewDataJSON(t, mometric.TrustedMetricViewDefinitions(t.Context())["mo_log_message_count"], nil, nil)))
	require.ErrorContains(t, validatePersistedViewRowForDerivedMode(t.Context(), "mo_catalog", "mo_sessions", mustEncodeViewDataJSON(t, "CREATE VIEW mo_catalog.mo_sessions AS SELECT 1", nil, nil)), "unsupported system view mo_catalog.mo_sessions template")
	require.ErrorContains(t, validatePersistedViewRowForDerivedMode(t.Context(), "system_metrics", "server_connections", mustEncodeViewDataJSON(t, "CREATE VIEW IF NOT EXISTS system_metrics.server_connections AS SELECT 1", nil, nil)), "unsupported system view system_metrics.server_connections template")
	require.ErrorContains(t, validatePersistedViewRowForDerivedMode(t.Context(), "system_metrics", "mo_log_message_count", mustEncodeViewDataJSON(t, "CREATE VIEW IF NOT EXISTS system_metrics.mo_log_message_count AS SELECT 1", nil, nil)), "unsupported system view system_metrics.mo_log_message_count template")
	require.ErrorContains(t, validatePersistedViewRowForDerivedMode(t.Context(), "mo_catalog", "custom_view", mustEncodeViewDataJSON(t, "CREATE VIEW mo_catalog.custom_view AS SELECT 1", nil, nil)), "unsupported system view mo_catalog.custom_view template")
	require.ErrorContains(t, validatePersistedViewRowForDerivedMode(t.Context(), "mo_catalog", "mo_sessions", "   "), "empty definition")

	// Same-name unknown template in activation leaves mode unchanged (never updates view_metadata_version = 1).
	ses.SetTenantInfo(&TenantInfo{
		Tenant:        sysAccountName,
		TenantID:      sysAccountID,
		User:          rootName,
		DefaultRole:   moAdminRoleName,
		DefaultRoleID: moAdminRoleID,
	})
	bhUnknown := &backgroundExecTest{}
	bhUnknown.init()
	var updatedToDerived bool
	unknownWrapper := &viewModeExecWrapper{
		backgroundExecTest: bhUnknown,
		onQuery: func(sql string) (*MysqlResultSet, error) {
			if strings.Contains(sql, "update mo_catalog.mo_account set view_metadata_version = 1") {
				updatedToDerived = true
			}
			if strings.Contains(sql, "from mo_catalog.mo_account where account_name") {
				return newActivationAccountRowResultSet([][]interface{}{{uint64(10), "t1", uint64(0)}}), nil
			}
			if strings.Contains(sql, "select viewdef from mo_catalog.mo_tables") {
				return newActivationViewDefResultSet("CREATE VIEW information_schema.VIEWS AS SELECT 1"), nil
			}
			if strings.Contains(sql, "from mo_catalog.mo_tables") {
				return newActivationViewsPageResultSet([][]interface{}{
					{uint64(50), "information_schema", "views", "CREATE VIEW information_schema.VIEWS AS SELECT 1"},
				}), nil
			}
			return nil, nil
		},
	}
	stubUnknown := gostub.StubFunc(&NewBackgroundExec, unknownWrapper)
	errUnknown := doAlterAccountViewMetadata(t.Context(), ses, "t1", "DERIVED")
	stubUnknown.Reset()
	require.ErrorContains(t, errUnknown, "unsupported system view information_schema.views template")
	require.False(t, updatedToDerived)

	// Noncanonical mo_catalog system view template is also rejected during activation with mode unchanged.
	bhNonCanonicalSys := &backgroundExecTest{}
	bhNonCanonicalSys.init()
	updatedToDerived = false
	nonCanonicalSysDef := mustEncodeViewDataJSON(t, "CREATE VIEW mo_catalog.mo_sessions AS SELECT 1", nil, nil)
	nonCanonicalSysWrapper := &viewModeExecWrapper{
		backgroundExecTest: bhNonCanonicalSys,
		onQuery: func(sql string) (*MysqlResultSet, error) {
			if strings.Contains(sql, "update mo_catalog.mo_account set view_metadata_version = 1") {
				updatedToDerived = true
			}
			if strings.Contains(sql, "from mo_catalog.mo_account where account_name") {
				return newActivationAccountRowResultSet([][]interface{}{{uint64(10), "t1", uint64(0)}}), nil
			}
			if strings.Contains(sql, "select viewdef from mo_catalog.mo_tables") {
				return newActivationViewDefResultSet(nonCanonicalSysDef), nil
			}
			if strings.Contains(sql, "from mo_catalog.mo_tables") {
				return newActivationViewsPageResultSet([][]interface{}{
					{uint64(51), "mo_catalog", "mo_sessions", nonCanonicalSysDef},
				}), nil
			}
			return nil, nil
		},
	}
	stubNonCanonicalSys := gostub.StubFunc(&NewBackgroundExec, nonCanonicalSysWrapper)
	errNonCanonicalSys := doAlterAccountViewMetadata(t.Context(), ses, "t1", "DERIVED")
	stubNonCanonicalSys.Reset()
	require.ErrorContains(t, errNonCanonicalSys, "unsupported system view mo_catalog.mo_sessions template")
	require.False(t, updatedToDerived)

	// Unknown view inside system database is NOT exempted and must pass user-view validation.
	lower := int64(1)
	legacyStar := mustEncodeViewDataJSON(t, "create view information_schema.custom_bad as select * from app.t", nil, &lower)
	require.ErrorContains(t, validatePersistedViewRowForDerivedMode(t.Context(), "information_schema", "custom_bad", legacyStar), "ALTER VIEW repair")

	// Restore failure rolls back atomically via finishTxn without publishing partial view metadata.
	bh := &backgroundExecTest{}
	bh.init()
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(sql string) (*MysqlResultSet, error) {
			if strings.Contains(sql, "from mo_catalog.mo_account where account_id = 10 for update") {
				return newSingleInt64ResultSet(1, true), nil
			}
			if strings.Contains(sql, "from mo_catalog.mo_tables") {
				mrs := &MysqlResultSet{}
				col := &MysqlColumn{}
				col.SetName("viewdef")
				col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
				mrs.AddColumn(col)
				mrs.AddRow([]interface{}{legacyStar})
				return mrs, nil
			}
			return nil, nil
		},
	}
	err := func() (txnErr error) {
		if txnErr = wrapper.Exec(t.Context(), "begin;"); txnErr != nil {
			return txnErr
		}
		defer func() {
			txnErr = finishTxn(t.Context(), wrapper, txnErr)
		}()
		return validateRestoredViewsForTargetAccountMode(t.Context(), wrapper, 10, map[string]*tableInfo{
			"app.v_star": {dbName: "app", tblName: "v_star"},
		})
	}()
	require.ErrorContains(t, err, "ALTER VIEW repair")
}

func TestPreflightTenantViewsEnforcesBudgetBeforeMaterializing(t *testing.T) {
	bh := &backgroundExecTest{}
	bh.init()
	sawOctetLengthCheck := false
	sawDefQuery := false
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(sql string) (*MysqlResultSet, error) {
			if strings.Contains(sql, "select viewdef from mo_catalog.mo_tables") {
				sawDefQuery = true
				return nil, moerr.NewInternalErrorNoCtx("oversized view must not trigger per-row viewdef read")
			}
			if strings.Contains(sql, "octet_length(viewdef)") {
				sawOctetLengthCheck = true
			}
			mrs := &MysqlResultSet{}
			for _, colName := range []string{"rel_id", "reldatabase", "relname", "def_bytes"} {
				col := &MysqlColumn{}
				col.SetName(colName)
				if colName == "rel_id" || colName == "def_bytes" {
					col.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
				} else {
					col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
				}
				mrs.AddColumn(col)
			}
			mrs.AddRow([]any{uint64(101), "app", "huge_view", uint64(viewMetadataActivationMaxDefBytes + 1)})
			return mrs, nil
		},
	}

	err := preflightTenantViewsForDerivedMode(t.Context(), wrapper, 10)
	require.ErrorIs(t, err, plan2.ErrViewSchemaLimit)
	require.True(t, sawOctetLengthCheck)
	require.False(t, sawDefQuery)
}
