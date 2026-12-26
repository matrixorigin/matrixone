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
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestSessionNoBackslashEscapesToggleClearsPlanCache(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))

	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "STRICT_TRANS_TABLES"))

	stmt := &trackedStatement{}
	ses.cacheTestPlan("cached-json-search", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.True(t, ses.planCache.isCached("cached-json-search"))

	// Enabling NO_BACKSLASH_ESCAPES must invalidate the session plan cache.
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES"))
	require.False(t, ses.planCache.isCached("cached-json-search"))
	require.Equal(t, 1, stmt.freed)

	// Disabling NO_BACKSLASH_ESCAPES must also invalidate the session plan cache.
	stmt = &trackedStatement{}
	ses.cacheTestPlan("cached-json-search", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "STRICT_TRANS_TABLES"))
	require.False(t, ses.planCache.isCached("cached-json-search"))
	require.Equal(t, 1, stmt.freed)
}

func TestPreparedPlanRebuildsWhenNoBackslashEscapesTogglesViaSQL(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 119)
	scalarSQL(t, ses, wire, "set session sql_mode = ''")
	scalarSQL(t, ses, wire, "prepare p_nbe from 'select 1'")
	prepareStmt, err := ses.GetPrepareStmt(t.Context(), "p_nbe")
	require.NoError(t, err)
	initialPlan := prepareStmt.PreparePlan

	scalarSQL(t, ses, wire, "set session sql_mode = 'NO_BACKSLASH_ESCAPES'")
	requireScalarText(t, scalarSQL(t, ses, wire, "execute p_nbe"), "1")
	require.NotSame(t, initialPlan, prepareStmt.PreparePlan)

	rebuiltPlan := prepareStmt.PreparePlan
	scalarSQL(t, ses, wire, "set session sql_mode = ''")
	requireScalarText(t, scalarSQL(t, ses, wire, "execute p_nbe"), "1")
	require.NotSame(t, rebuiltPlan, prepareStmt.PreparePlan)
}

func TestMigrationPrepareProofEnforcesNoBackslashEscapesMode(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	ses.SetTenantInfo(&TenantInfo{TenantID: 1, UserID: 2, DefaultRoleID: 3})

	makePrepared := func(setFlag, nbe bool) *PrepareStmt {
		return &PrepareStmt{
			Name:                  "p_nbe_mig",
			Sql:                   "select 1",
			PrepareStmt:           &tree.Select{},
			PreparePlan:           &plan.Plan{Plan: &plan.Plan_Dcl{Dcl: &plan.DataControl{Control: &plan.DataControl_Prepare{Prepare: &plan.Prepare{}}}}},
			roleRules:             &roleRuleCache{},
			defaultDatabase:       ses.GetDatabaseName(),
			schedulingSQLMode:     sessionSQLModeForParser(ses),
			NativeMode:            ses.sqlModeHasMatrixOneNative(),
			tempTableVersion:      ses.tempTableVersion,
			noBackslashEscapesSet: setFlag,
			NoBackslashEscapes:    nbe,
		}
	}

	require.NoError(t, ses.SetSessionSysVar(t.Context(), "sql_mode", "STRICT_TRANS_TABLES"))
	normalProof := migrationPrepareProof(ses, makePrepared(true, false))
	require.NotEmpty(t, normalProof, "matching normal mode must produce migration proof")
	require.Nil(t, migrationPrepareProof(ses, makePrepared(true, true)), "NBE-prepared stmt under normal session must be rejected")
	require.NotEmpty(t, migrationPrepareProof(ses, makePrepared(false, true)), "legacy stmt without flag set remains accepted")

	require.NoError(t, ses.SetSessionSysVar(t.Context(), "sql_mode", "STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES"))
	nbeProof := migrationPrepareProof(ses, makePrepared(true, true))
	require.NotEmpty(t, nbeProof, "matching NBE mode must produce migration proof")
	require.Nil(t, migrationPrepareProof(ses, makePrepared(true, false)), "normal-prepared stmt under NBE session must be rejected")
	require.NotEqual(t, normalProof, nbeProof, "normal vs NBE migration proofs must differ")
}
