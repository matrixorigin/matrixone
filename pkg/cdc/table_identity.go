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

package cdc

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"go.uber.org/zap"
)

// sinkTableSQL renders the table CDC creates on the target from its catalog
// definition.
func sinkTableSQL(tableDef *plan.TableDef, info *DbTableInfo, toMO bool) (string, error) {
	if tableDef == nil {
		return "", moerr.NewInternalErrorNoCtx("table definition is nil")
	}
	def := *tableDef
	def.DbName = info.SinkDbName
	def.Name = info.SinkTblName
	def.Fkeys = nil
	def.Partition = nil
	if !toMO {
		// 4.2 table defaults affect ENUM only. Applying one to a MySQL
		// table would also change the collation of ordinary text columns.
		// ENUM columns carry their own explicit collation in the DDL.
		def.DefaultCharset = 0
		def.EnumUnsupportedDefault = nil
	}
	switch def.TableType {
	case catalog.SystemClusterRel:
		return "", moerr.NewInternalErrorNoCtx("cluster table is not supported")
	case catalog.SystemExternalRel:
		return "", moerr.NewInternalErrorNoCtx("external table is not supported")
	}
	sql, stmt, err := plan2.ConstructCreateTableSQL(nil, &def, nil, true, nil)
	if stmt != nil {
		stmt.Free()
	}
	return sql, err
}

// canonicalSinkTableSQL renders from structured catalog metadata only,
// ignoring raw Createsql text so DDL normalization during TRUNCATE cannot
// hide an equivalent replacement.
func canonicalSinkTableSQL(tableDef *plan.TableDef, info *DbTableInfo, toMO bool) (string, error) {
	if tableDef == nil {
		return "", moerr.NewInternalErrorNoCtx("table definition is nil")
	}
	def := *tableDef
	def.Createsql = ""
	return sinkTableSQL(&def, info, toMO)
}

// tableLogicalID returns the table's logical lineage ID, falling back to its
// physical table ID for legacy or synthetic definitions with LogicalId == 0.
func tableLogicalID(def *plan.TableDef, tableID uint64) uint64 {
	if def != nil && def.LogicalId != 0 {
		return def.LogicalId
	}
	return tableID
}

// SourceReplacedSince reports whether checkpoint was produced by an earlier
// physical generation of the same logical table that renders the same target
// table. TRUNCATE and the DELETE it optimizes preserve logical identity while
// replacing the physical table; the replacement has no tombstones for rows
// delivered from its predecessor, so the target must be rebuilt before
// replaying it. Unrelated replacements (DROP+CREATE, RENAME swap, restore)
// carry a different logical ID and schema-changing ALTERs render a different
// target DDL, so neither triggers a destructive target rebuild. The decision
// is derived from catalog history at the checkpoint, so it survives pause,
// restart and failover.
var SourceReplacedSince = func(
	ctx context.Context,
	cnEngine engine.Engine,
	txnOp client.TxnOperator,
	info *DbTableInfo,
	checkpoint types.TS,
	current *plan.TableDef,
	toMO bool,
) (bool, error) {
	// An initial snapshot does not continue another table's history.
	if checkpoint.IsEmpty() {
		return false, nil
	}
	snapshot := txnOp.CloneSnapshotOp(checkpoint.ToTimestamp())
	db, err := cnEngine.Database(ctx, info.SourceDbName, snapshot)
	var rel engine.Relation
	if err == nil {
		rel, err = db.Relation(ctx, info.SourceTblName, nil)
	}
	switch {
	case moerr.IsMoErrCode(err, moerr.OkExpectedEOB) ||
		moerr.IsMoErrCode(err, moerr.ErrBadDB) ||
		moerr.IsMoErrCode(err, moerr.ErrNoSuchTable):
		// The name did not exist at the checkpoint, e.g. a start-ts before
		// the table was created. There is no predecessor to retract.
		return false, nil
	case moerr.IsMoErrCode(err, moerr.ErrStaleRead) || moerr.IsMoErrCode(err, moerr.ErrFileNotFound):
		// Reading the stream from this checkpoint fails the same way and is
		// recovered there. Keep the existing target.
		logutil.Warn("cdc.table_identity.history_unavailable",
			zap.String("table", info.String()),
			zap.String("checkpoint", checkpoint.ToString()),
			zap.Error(err))
		return false, nil
	case err != nil:
		return false, err
	}
	beforeID := rel.GetTableID(ctx)
	if beforeID == info.SourceTblId {
		return false, nil
	}
	beforeDef := rel.CopyTableDef(ctx)
	beforeLogical := tableLogicalID(beforeDef, beforeID)
	afterLogical := tableLogicalID(current, info.SourceTblId)
	if beforeLogical != afterLogical {
		logutil.Info("cdc.table_identity.source_replaced",
			zap.String("table", info.String()),
			zap.Uint64("checkpoint-table-id", beforeID),
			zap.Uint64("checkpoint-logical-id", beforeLogical),
			zap.Uint64("current-logical-id", afterLogical),
			zap.String("checkpoint", checkpoint.ToString()),
			zap.Bool("rebuild-target", false))
		return false, nil
	}
	before, err := canonicalSinkTableSQL(beforeDef, info, toMO)
	if err != nil {
		return false, err
	}
	after, err := canonicalSinkTableSQL(current, info, toMO)
	if err != nil {
		return false, err
	}
	replaced := before == after
	logutil.Info("cdc.table_identity.source_replaced",
		zap.String("table", info.String()),
		zap.Uint64("checkpoint-table-id", beforeID),
		zap.Uint64("logical-id", afterLogical),
		zap.String("checkpoint", checkpoint.ToString()),
		zap.Bool("rebuild-target", replaced))
	return replaced, nil
}
