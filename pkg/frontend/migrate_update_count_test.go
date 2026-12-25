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
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

// A prepared UPDATE freezes its counting mode at PREPARE time. Migration replays
// session settings before preparing, so the proof must differ when the replayed
// mode differs from the frozen one. Other statements are unaffected.
func TestMigrationPrepareProofBindsUpdateCountMode(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	ses.SetTenantInfo(&TenantInfo{TenantID: 1, UserID: 2, DefaultRoleID: 3})

	proof := func(statement tree.Statement, count bool) []byte {
		t.Helper()
		prepared := &PrepareStmt{
			Name:              "p",
			Sql:               "update t set a = 1",
			PrepareStmt:       statement,
			PreparePlan:       &plan.Plan{Plan: &plan.Plan_Dcl{Dcl: &plan.DataControl{Control: &plan.DataControl_Prepare{Prepare: &plan.Prepare{}}}}},
			roleRules:         &roleRuleCache{},
			defaultDatabase:   ses.GetDatabaseName(),
			schedulingSQLMode: sessionSQLModeForParser(ses),
			NativeMode:        ses.sqlModeHasMatrixOneNative(),
			tempTableVersion:  ses.tempTableVersion,
			countChangedRows:  count,
		}
		digest := migrationPrepareProof(ses, prepared)
		require.NotEmpty(t, digest)
		return digest
	}

	require.Equal(t, proof(&tree.Update{}, true), proof(&tree.Update{}, true), "same mode must match")
	require.Equal(t, proof(&tree.Update{}, false), proof(&tree.Update{}, false), "same mode must match")
	require.NotEqual(t, proof(&tree.Update{}, true), proof(&tree.Update{}, false), "enabled to disabled must be rejected")
	require.NotEqual(t, proof(&tree.Update{}, false), proof(&tree.Update{}, true), "disabled to enabled must be rejected")
	require.Equal(t, proof(&tree.Select{}, true), proof(&tree.Select{}, false), "non-UPDATE statements ignore the mode")
}
