//go:build integration

// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// Exercise DATA BRANCH's actual source collection and admission against the
// fixture-owned storage/session, separately from intentional clone data I/O.
func AuthorizeNativeDataBranchSourceForTest(ctx context.Context, compiler *TxnCompilerContext, database string) (err error) {
	ses := compiler.GetSession().(*Session)
	tenant := ses.GetTenantInfo()
	ctx = defines.AttachAccount(ctx, tenant.TenantID, tenant.UserID, tenant.DefaultRoleID)
	previous := ses.GetFromRealUser()
	ses.SetFromRealUser(true)
	defer ses.SetFromRealUser(previous)
	bh, finish, err := getBackExecutor(ctx, ses)
	if err != nil {
		return err
	}
	defer func() { err = finish(err) }()
	stmt := &tree.DataBranchCreateDatabase{CloneDatabase: tree.CloneDatabase{
		SrcDatabase: tree.Identifier(database), DstDatabase: tree.Identifier("branch_admission_unused"),
	}}
	source, err := collectCloneDatabaseSource(ctx, ses, bh, &stmt.CloneDatabase, nil)
	if err != nil {
		return err
	}
	_, err = authenticateDataBranchCreateDatabaseSourceTables(ctx, ses, stmt, source)
	return err
}
