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
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
)

type restoreStringRows func(context.Context, string, ...uint64) ([][]string, error)

func isSequence(tblInfo *tableInfo) bool {
	return tblInfo != nil && tblInfo.relKind == catalog.SystemSequenceRel
}

func getCreateSequenceSQL(
	ctx context.Context,
	snapshotTS timestamp.Timestamp,
	dbName string,
	tblName string,
	query restoreStringRows,
) (string, error) {
	snapshotSpec := moTimestampSQL(snapshotTS)

	typeSQL := fmt.Sprintf(
		"select mo_show_visible_bin(atttyp, 2) from %s.mo_columns%s where att_database = %s and att_relname = %s and attname = %s",
		moCatalog,
		snapshotSpec,
		quoteSQLStringLiteral(dbName),
		quoteSQLStringLiteral(tblName),
		quoteSQLStringLiteral(plan.Sequence_cols_name[0]),
	)
	typeRows, err := query(ctx, typeSQL, 0)
	if err != nil {
		return "", err
	}
	if len(typeRows) != 1 || len(typeRows[0]) != 1 || typeRows[0][0] == "" {
		return "", moerr.NewNoSuchTable(ctx, dbName, tblName)
	}

	stateSQL := fmt.Sprintf(
		"select %s, %s, %s, %s, %s from %s%s",
		quoteIdentifierForSQL(plan.Sequence_cols_name[1]),
		quoteIdentifierForSQL(plan.Sequence_cols_name[2]),
		quoteIdentifierForSQL(plan.Sequence_cols_name[3]),
		quoteIdentifierForSQL(plan.Sequence_cols_name[4]),
		quoteIdentifierForSQL(plan.Sequence_cols_name[5]),
		qualifiedTableName(dbName, tblName),
		snapshotSpec,
	)
	stateRows, err := query(ctx, stateSQL, 0, 1, 2, 3, 4)
	if err != nil {
		return "", err
	}
	if len(stateRows) != 1 || len(stateRows[0]) != 5 {
		return "", moerr.NewNoSuchTable(ctx, dbName, tblName)
	}

	cycleSQL := "no cycle"
	switch strings.ToLower(stateRows[0][4]) {
	case "1", "true":
		cycleSQL = "cycle"
	case "0", "false":
	default:
		return "", moerr.NewInternalErrorf(ctx,
			"invalid cycle state %q for sequence %s.%s", stateRows[0][4], dbName, tblName)
	}

	return fmt.Sprintf(
		"create sequence %s as %s increment by %s minvalue %s maxvalue %s start with %s %s",
		qualifiedTableName(dbName, tblName),
		typeRows[0][0],
		stateRows[0][3],
		stateRows[0][0],
		stateRows[0][1],
		stateRows[0][2],
		cycleSQL,
	), nil
}

func dropCurrentRestoreObject(
	ctx context.Context,
	bh BackgroundExec,
	dbName string,
	tblName string,
) error {
	tableInfos, err := showFullTables(ctx, "", bh, nil, dbName, tblName)
	if err != nil {
		return err
	}
	if len(tableInfos) == 0 {
		return nil
	}
	if len(tableInfos) != 1 {
		return moerr.NewInternalErrorf(ctx,
			"found %d current objects named %s.%s during restore", len(tableInfos), dbName, tblName)
	}

	current := tableInfos[0]
	name := qualifiedTableName(dbName, tblName)
	var dropSQL string
	switch current.relKind {
	case catalog.SystemSequenceRel:
		dropSQL = "drop sequence if exists " + name
	case catalog.SystemViewRel:
		dropSQL = "drop view if exists " + name
	default:
		dropSQL = dropTableIfExistsSQL(dbName, tblName)
	}
	return bh.Exec(ctx, dropSQL)
}

type restoreSequenceDDLKey struct{}

// Restore the definition before copying the exact historical row. The row
// also contains last_seq_num and is_called, which CREATE cannot recover.
func restoreSequence(
	ctx context.Context, bh BackgroundExec, info *tableInfo, ts int64, from, to uint32,
) error {
	ddlCtx := context.WithValue(ctx, restoreSequenceDDLKey{}, true)
	if err := dropCurrentRestoreObject(ddlCtx, bh, info.dbName, info.tblName); err != nil {
		return err
	}
	if err := bh.Exec(ddlCtx, info.createSql); err != nil {
		return err
	}
	name := qualifiedTableName(info.dbName, info.tblName)
	if err := bh.Exec(ctx, "delete from "+name+" where true"); err != nil {
		return err
	}
	copySQL := fmt.Sprintf("insert into %s select * from %s%s", name, name,
		moTimestampSQL(timestamp.Timestamp{PhysicalTime: ts}))
	return bh.ExecRestore(ctx, copySQL, from, to)
}
