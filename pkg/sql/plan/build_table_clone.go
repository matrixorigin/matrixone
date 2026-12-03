// Copyright 2025 Matrix Origin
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

package plan

import (
	"context"
	"fmt"
	"runtime/trace"
	"slices"
	"strings"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func buildCloneTable(
	stmt *tree.CloneTable,
	ctx CompilerContext,
) (*Plan, error) {
	defer trace.StartRegion(ctx.GetContext(), "clone plan table").End()

	var (
		err       error
		srcTblDef *TableDef
		srcObj    *ObjectRef

		createTablePlan *Plan

		builder *QueryBuilder
		bindCtx *BindContext
	)

	builder = NewQueryBuilder(plan.Query_INSERT, ctx, false, true)
	bindCtx = NewBindContext(builder, nil)

	old := builder.compCtx.GetSnapshot()
	defer func() {
		builder.compCtx.SetSnapshot(old)
	}()

	srcObj, srcTblDef, bindCtx.snapshot, err = resolveCloneTableSource(builder, stmt)
	if err != nil {
		return nil, err
	}

	var (
		dstTableName    string
		dstDatabaseName string
	)

	dstTableName = stmt.CreateTable.Table.ObjectName.String()
	dstDatabaseName = stmt.CreateTable.Table.SchemaName.String()

	if dstDatabaseName == "" {
		dstDatabaseName = ctx.DefaultDatabase()
	}

	var (
		opAccount  uint32
		dstAccount uint32
		srcAccount uint32
	)

	if opAccount, err = ctx.GetAccountId(); err != nil {
		return nil, err
	}

	dstAccount = opAccount
	srcAccount = opAccount

	if stmt.IsRestoreByTS {
		dstAccount = stmt.ToAccountId
		srcAccount = stmt.FromAccount
	}

	if bindCtx.snapshot != nil && bindCtx.snapshot.Tenant != nil {
		srcAccount = bindCtx.snapshot.Tenant.TenantID
	}

	var subMeta *plan.SubscriptionMeta
	if srcObj.PubInfo != nil {
		if subMeta, err = ctx.GetSubscriptionMeta(
			string(stmt.SrcTable.SchemaName), bindCtx.snapshot,
		); err != nil {
			return nil, err
		}
		// The rest of this build needs the publisher's physical names, but the
		// AST may be planned again (e.g. compile retry after the definition
		// changed), and the subscriber can only resolve the subscription
		// alias. Restore the original names once this build returns.
		origObjectName, origSchemaName := stmt.SrcTable.ObjectName, stmt.SrcTable.SchemaName
		defer func() {
			stmt.SrcTable.ObjectName = origObjectName
			stmt.SrcTable.SchemaName = origSchemaName
		}()
		stmt.SrcTable.ObjectName = tree.Identifier(srcTblDef.Name)
		stmt.SrcTable.SchemaName = tree.Identifier(srcTblDef.DbName)
	}

	stmt.StmtType = tree.DecideCloneStmtType(
		ctx.GetContext(), stmt,
		srcTblDef.DbName, dstDatabaseName,
		dstAccount, srcAccount, subMeta,
	)

	if err = checkPrivilege(
		ctx.GetContext(),
		opAccount, srcAccount, subMeta,
		srcTblDef, dstDatabaseName,
		bindCtx.snapshot, stmt.StmtType,
	); err != nil {
		return nil, err
	}

	if createTablePlan, err = buildCreateTable(ctx, &stmt.CreateTable, stmt, false); err != nil {
		return nil, err
	}

	if target := createTablePlan.GetDdl().GetCreateTable().GetTableDef(); target != nil {
		target.FeatureFlag |= srcTblDef.FeatureFlag & features.BranchRestoreFlags
		if check, restoring := ctx.GetContext().Value(defines.RestoreBranchHistoryKey{}).(defines.RestoreBranchHistoryCheck); restoring &&
			!slices.Contains(catalog.SystemDatabases, dstDatabaseName) {
			target.FeatureFlag |= features.RestoredTable
			if target.FeatureFlag&features.BranchHistoryLostOnRestore == 0 {
				mark, err := check(ctx.GetContext(), srcTblDef.TblId, srcTblDef.LogicalId, dstAccount, dstDatabaseName, dstTableName)
				if err != nil {
					return nil, err
				}
				if mark {
					target.FeatureFlag |= features.BranchHistoryLostOnRestore
				}
			}
		}
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_CREATE_TABLE_WITH_CLONE,
				Definition: &plan.DataDefinition_CloneTable{
					CloneTable: &plan.CloneTable{
						SrcTableDef:     srcTblDef,
						SrcObjDef:       srcObj,
						DstDatabaseName: dstDatabaseName,
						DstTableName:    dstTableName,
						CreateTable:     createTablePlan,
						ScanSnapshot:    bindCtx.snapshot,
					},
				},
			},
		},
	}, nil
}

// resolveCloneTableSource is shared by the executable clone plan and the
// source-only carrier for a prepared clone with an explicit target account.
// Its caller restores the compiler snapshot after it finishes using the source.
func resolveCloneTableSource(builder *QueryBuilder, stmt *tree.CloneTable) (*ObjectRef, *TableDef, *Snapshot, error) {
	snapshot, err := builder.ResolveCloneTableSourceSnapshot(stmt)
	if err != nil {
		return nil, nil, nil, err
	}
	obj, def, err := builder.compCtx.Resolve(string(stmt.SrcTable.Schema()), string(stmt.SrcTable.Name()), snapshot, nil)
	if err != nil {
		return nil, nil, nil, err
	}
	if obj == nil || def == nil {
		return nil, nil, nil, moerr.NewParseErrorf(builder.GetContext(),
			"table %v-%v does not exist", stmt.SrcTable.Schema(), stmt.SrcTable.Name())
	}
	return obj, def, snapshot, nil
}

// buildPrepareCloneTableWithAccount records only the validated source. The
// destination belongs to another account that the frontend has not resolved
// yet; its CREATE/FK metadata is planned by the authorized execution owner.
func buildPrepareCloneTableWithAccount(stmt *tree.CloneTable, ctx CompilerContext) (*Plan, error) {
	previous := ctx.GetSnapshot()
	defer ctx.SetSnapshot(previous)
	builder := NewQueryBuilder(plan.Query_INSERT, ctx, false, true)
	obj, def, snapshot, err := resolveCloneTableSource(builder, stmt)
	if err != nil {
		return nil, err
	}
	opAccount, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}
	srcAccount, dstAccount := opAccount, opAccount
	if stmt.IsRestoreByTS {
		srcAccount, dstAccount = stmt.FromAccount, stmt.ToAccountId
	}
	if snapshot != nil && snapshot.Tenant != nil {
		srcAccount = snapshot.Tenant.TenantID
	}
	dstDatabase := string(stmt.CreateTable.Table.SchemaName)
	if dstDatabase == "" {
		dstDatabase = ctx.DefaultDatabase()
	}
	var subMeta *plan.SubscriptionMeta
	if obj.PubInfo != nil {
		subMeta, err = ctx.GetSubscriptionMeta(string(stmt.SrcTable.SchemaName), snapshot)
		if err != nil {
			return nil, err
		}
	}
	cloneType := tree.DecideCloneStmtType(ctx.GetContext(), stmt, def.DbName, dstDatabase, dstAccount, srcAccount, subMeta)
	if err = checkPrivilege(ctx.GetContext(), opAccount, srcAccount, subMeta, def, dstDatabase, snapshot, cloneType); err != nil {
		return nil, err
	}
	sourceDatabase := string(stmt.SrcTable.SchemaName)
	if sourceDatabase == "" {
		sourceDatabase = ctx.DefaultDatabase()
	}
	if _, _, err = prepareCreateLikeSource(ctx, def, snapshot, subMeta, sourceDatabase, string(stmt.SrcTable.ObjectName)); err != nil {
		return nil, err
	}
	return &Plan{Plan: &plan.Plan_Ddl{Ddl: &plan.DataDefinition{
		DdlType: plan.DataDefinition_CREATE_TABLE_WITH_CLONE,
		Definition: &plan.DataDefinition_CloneTable{CloneTable: &plan.CloneTable{
			SrcTableDef: def, SrcObjDef: obj, ScanSnapshot: snapshot,
		}},
	}}}, nil
}

// ResolveCloneTableSourceSnapshot establishes the same source scope for clone
// admission and planning. The caller owns restoration of the compiler's prior
// snapshot; the destination must never inherit this source scope.
func (builder *QueryBuilder) ResolveCloneTableSourceSnapshot(stmt *tree.CloneTable) (*Snapshot, error) {
	if stmt.IsRestore {
		builder.compCtx.SetSnapshot(&Snapshot{Tenant: &SnapshotTenant{TenantID: stmt.FromAccount}})
		builder.isRestore = true
		builder.isRestoreByTs = stmt.IsRestoreByTS
	}
	var snapshot *Snapshot
	if IsSnapshotValid(builder.compCtx.GetSnapshot()) {
		snapshot = builder.compCtx.GetSnapshot()
	}
	if stmt.SrcTable.AtTsExpr == nil {
		return snapshot, nil
	}
	var err error
	snapshot, err = builder.ResolveTsHint(stmt.SrcTable.AtTsExpr)
	if err != nil {
		if IsSnapshotNotFound(err) {
			return nil, NewSnapshotNotFoundError(builder.GetContext(), stmt.SrcTable.AtTsExpr.SnapshotName)
		}
		return nil, err
	}
	builder.compCtx.SetSnapshot(snapshot)
	return snapshot, nil
}

func checkPrivilege(
	ctx context.Context,
	opAccount uint32,
	srcAccount uint32,
	subMeta *plan.SubscriptionMeta,
	srcTblDef *TableDef,
	dstDatabaseName string,
	scanSnapshot *Snapshot,
	cloneType tree.CloneStmtType,
) (err error) {
	var snapshotErr error

	if scanSnapshot != nil && scanSnapshot.ExtraInfo != nil {
		switch scanSnapshot.ExtraInfo.Level {
		case tree.SNAPSHOTLEVELCLUSTER.String():
		case tree.SNAPSHOTLEVELACCOUNT.String():
			if scanSnapshot.ExtraInfo.ObjId != uint64(srcAccount) {
				snapshotErr = moerr.NewInternalErrorNoCtxf(
					"account-level snapshot(%s) does not belong to the account(%d)",
					scanSnapshot.ExtraInfo.Name, srcAccount,
				)
			}
		case tree.SNAPSHOTLEVELDATABASE.String():
			if cloneType == tree.CloneCluster || cloneType == tree.CloneAccount {
				snapshotErr = moerr.NewInternalErrorNoCtx("cannot use a database-level snapshot to clone cluster/account")
			} else if err := ValidateSnapshotScope(
				scanSnapshot,
				srcTblDef.DbName,
				srcTblDef.Name,
				srcTblDef.DbId,
				SnapshotTableID(srcTblDef),
			); err != nil {
				snapshotErr = err
			}
		case tree.SNAPSHOTLEVELTABLE.String():
			if cloneType == tree.CloneCluster || cloneType == tree.CloneAccount ||
				cloneType == tree.WithinAccCloneDB || cloneType == tree.BetweenAccCloneDB {
				snapshotErr = moerr.NewInternalErrorNoCtx("cannot use a table-level snapshot to clone cluster/account/database")
			} else if err := ValidateSnapshotScope(
				scanSnapshot,
				srcTblDef.DbName,
				srcTblDef.Name,
				srcTblDef.DbId,
				SnapshotTableID(srcTblDef),
			); err != nil {
				snapshotErr = err
			}
		}
	}

	if snapshotErr != nil {
		logutil.Error(
			"SNAPSHOT-MISMATCH",
			zap.String("snapshot",
				fmt.Sprintf("%s-%s-%d",
					scanSnapshot.ExtraInfo.Name,
					scanSnapshot.ExtraInfo.Level,
					scanSnapshot.ExtraInfo.ObjId)),
			zap.String("table",
				fmt.Sprintf("%s(%d)-%s(%d)",
					srcTblDef.DbName,
					srcTblDef.DbId,
					srcTblDef.Name,
					srcTblDef.TblId)),
		)

		return snapshotErr
	}

	// 1. only sys can clone from system databases
	// 2. sys and non-sys both cannot clone to system database
	// 3. if this is a restore clone stmt, skip this check

	if val := ctx.Value(tree.CloneLevelCtxKey{}); val != nil {
		switch val.(tree.CloneLevelType) {
		case tree.RestoreCloneLevelAccount,
			tree.RestoreCloneLevelCluster,
			tree.RestoreCloneLevelDatabase,
			tree.RestoreCloneLevelTable:
			// skip this check
			return nil
		default:
		}
	}

	var (
		typ int
	)

	if slices.Index(
		catalog.SystemDatabases, strings.ToLower(srcTblDef.DbName),
	) != -1 {
		// clone from system databases
		typ = 1
	} else if slices.Index(
		catalog.SystemDatabases, strings.ToLower(dstDatabaseName),
	) != -1 {
		// clone to a system database
		typ = 2
	}

	if typ == 2 {
		return moerr.NewInternalErrorNoCtx("cannot clone data into system database")
	} else if typ == 1 {
		if opAccount != catalog.System_Account {
			return moerr.NewInternalErrorNoCtx("non-sys account cannot clone data from system database")
		}
	}

	return nil
}
