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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

// The catalog columns SHOW CREATE FUNCTION and SHOW CREATE PROCEDURE read,
// the routine's own first and the session settings it was created with last.
const (
	showCreateFunctionSQL = "select name, args, rettype, body, language, return_descriptor, sql_mode, " +
		"character_set_client, collation_connection, database_collation " +
		"from mo_catalog.mo_user_defined_function where db = %s and name = %s order by function_id"
	showCreateProcedureSQL = "select name, args, lang, body, sql_mode, " +
		"character_set_client, collation_connection, database_collation " +
		"from mo_catalog.mo_stored_procedure where db = %s and name = %s"
)

// handleShowCreateRoutine answers SHOW CREATE FUNCTION and SHOW CREATE
// PROCEDURE with MySQL's columns: the name, sql_mode, the statement and the
// three character set settings. A function has a row for each overload.
func handleShowCreateRoutine(ctx context.Context, ses *Session, stmt *tree.ShowCreateRoutine) error {
	db := string(stmt.Name.Name.SchemaName)
	if stmt.Name.HasNoNameQualifier() {
		if ses.DatabaseNameIsEmpty() {
			return moerr.NewNoDBNoCtx()
		}
		db = ses.GetDatabaseName()
	}
	name := string(stmt.Name.Name.ObjectName)
	query := showCreateProcedureSQL
	kind := "Procedure"
	if stmt.IsFunction {
		query = showCreateFunctionSQL
		kind = "Function"
	}

	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()
	results, err := ExeSqlInBgSes(ctx, bh, fmt.Sprintf(query, sqlquote.String(db), sqlquote.String(name)))
	if err != nil {
		return err
	}
	if !execResultArrayHasData(results) {
		return moerr.NewNoUDFNoCtx(name)
	}
	result := results[0]
	str := func(row, col uint64) (string, error) {
		if null, err := result.ColumnIsNull(ctx, row, col); err != nil || null {
			return "", err
		}
		return result.GetString(ctx, row, col)
	}

	mrs := ses.GetMysqlResultSet()
	for _, title := range []string{kind, "sql_mode", "Create " + kind,
		"character_set_client", "collation_connection", "Database Collation"} {
		col := new(MysqlColumn)
		col.SetName(title)
		col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
		mrs.AddColumn(col)
	}
	// The trailing columns of either query are sql_mode and the three
	// character set settings.
	settings := result.GetColumnCount() - 4
	for row := uint64(0); row < result.GetRowCount(); row++ {
		fields := make([]string, result.GetColumnCount())
		for col := range fields {
			if fields[col], err = str(row, uint64(col)); err != nil {
				return err
			}
		}
		var create string
		if stmt.IsFunction {
			create, err = plan2.ShowCreateFunctionSQL(ctx, plan2.FunctionCatalogRow{
				Name: fields[0], Args: fields[1], RetType: fields[2], Body: fields[3],
				Language: fields[4], ReturnDescriptor: fields[5], SQLMode: fields[settings],
			})
		} else {
			create, err = plan2.ShowCreateProcedureSQL(ctx, plan2.ProcedureCatalogRow{
				Name: fields[0], Args: fields[1], Lang: fields[2], Body: fields[3], SQLMode: fields[settings],
			})
		}
		if err != nil {
			return err
		}
		mrs.AddRow([]interface{}{fields[0], fields[settings], create,
			fields[settings+1], fields[settings+2], fields[settings+3]})
	}
	return trySaveQueryResult(ctx, ses, mrs)
}
