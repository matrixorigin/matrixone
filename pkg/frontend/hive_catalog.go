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
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/hive/hms"
	"github.com/matrixorigin/matrixone/pkg/sql/hivecatalog"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func handleCreateHiveCatalog(ctx context.Context, ses *Session, stmt *tree.CreateHiveCatalog) error {
	var uri, stage string
	for _, opt := range stmt.Options {
		switch strings.ToLower(string(opt.Key)) {
		case "metastore_uri":
			if uri != "" || opt.Val == "" {
				return moerr.NewInvalidInput(ctx, "duplicate or empty metastore_uri")
			}
			uri = opt.Val
		case "storage_stage":
			if stage != "" || opt.Val == "" {
				return moerr.NewInvalidInput(ctx, "duplicate or empty storage_stage")
			}
			stage = opt.Val
		default:
			return moerr.NewInvalidInput(ctx, "unknown Hive catalog option")
		}
	}
	if err := hms.ValidateURI(uri); err != nil {
		return err
	}
	if stage == "" || len(stage) > 300 || len(uri) > 2048 || len(stmt.Name) > 300 {
		return moerr.NewInvalidInput(ctx, "invalid Hive catalog configuration")
	}
	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()
	// The unique tenant-local name serializes concurrent CREATE. A duplicate
	// must preserve the original endpoint, administrator, and storage binding.
	sql := fmt.Sprintf("insert into mo_catalog.mo_hive_catalogs(name,metastore_uri,storage_stage) values (%s,%s,%s)", sqlquote.String(string(stmt.Name)), sqlquote.String(uri), sqlquote.String(stage))
	err := bh.Exec(ctx, sql)
	if stmt.IfNotExists && moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry) {
		return nil
	}
	return err
}

func handleDropHiveCatalog(ctx context.Context, ses *Session, stmt *tree.DropHiveCatalog) (err error) {
	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()
	if err = bh.Exec(ctx, "begin"); err != nil {
		return err
	}
	defer func() { err = finishTxn(ctx, bh, err) }()
	pred := " where name=" + sqlquote.String(string(stmt.Name))
	rows, err := ExeSqlInBgSes(ctx, bh, "select catalog_id from mo_catalog.mo_hive_catalogs"+pred+" for update")
	if err != nil {
		return err
	}
	if len(rows) == 0 || rows[0].GetRowCount() == 0 {
		if stmt.IfExists {
			return nil
		}
		return moerr.NewInvalidInputf(ctx, "Hive catalog %q does not exist", stmt.Name)
	}
	return bh.Exec(ctx, "delete from mo_catalog.mo_hive_catalogs"+pred)
}

func handleShowHiveMetadata(execCtx *ExecCtx, ses *Session, stmt *tree.ShowHiveMetadata) error {
	ctx := execCtx.reqCtx
	if stmt.Catalog == "" {
		return showIcebergQuery(ctx, ses, "select name,metastore_uri,storage_stage from mo_catalog.mo_hive_catalogs order by name", []icebergShowColumn{{"catalog", defines.MYSQL_TYPE_VARCHAR}, {"metastore_uri", defines.MYSQL_TYPE_VARCHAR}, {"storage_stage", defines.MYSQL_TYPE_VARCHAR}})
	}
	c, err := hivecatalog.Resolve(ctx, execCtx.proc, string(stmt.Catalog))
	if err != nil {
		return err
	}
	var names []string
	label := "database"
	if stmt.Database != "" {
		label = "table"
		names, err = hms.Tables(ctx, c.Endpoint, string(stmt.Database))
	} else {
		names, err = hms.Databases(ctx, c.Endpoint)
	}
	if err != nil {
		return err
	}
	mrs := ses.GetMysqlResultSet()
	col := new(MysqlColumn)
	col.SetName(label)
	col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(col)
	for _, name := range names {
		mrs.AddRow([]interface{}{name})
	}
	return trySaveQueryResult(ctx, ses, mrs)
}
