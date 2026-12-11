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

package compile

import (
	"fmt"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// CheckIgnoredRows fails a build that read rows source rows and left out more of them than the
// limit of the index's ignored table ignoredDef in database db, or all of them.
func CheckIgnoredRows(ctx CompileContext, ignoredDef *plan.IndexDef, db string, rows int64) error {
	limit, err := catalog.IndexParamMaxBadRecords(ignoredDef.IndexAlgoParams)
	if err != nil {
		return err
	}
	tbl := sqlquote.QualifiedIdent(db, ignoredDef.IndexTableName)
	n, err := countIgnoredRows(ctx, tbl)
	if err != nil || n == 0 || n <= limit && n < rows {
		return err
	}
	pk, detail, err := readIgnoredRow(ctx, tbl)
	if err != nil {
		return err
	}
	if n > limit {
		return moerr.NewIndexTooManyBadRecordsNoCtx(limit, pk, detail)
	}
	return moerr.NewIndexAllRowsBadNoCtx(n, pk, detail)
}

// CheckIgnoredRowLimit enforces MAX_BAD_RECORDS without a source row count.
func CheckIgnoredRowLimit(ctx CompileContext, ignoredDef *plan.IndexDef, db string) error {
	limit, err := catalog.IndexParamMaxBadRecords(ignoredDef.IndexAlgoParams)
	if err != nil {
		return err
	}
	tbl := sqlquote.QualifiedIdent(db, ignoredDef.IndexTableName)
	n, err := countIgnoredRows(ctx, tbl)
	if err != nil || n <= limit {
		return err
	}
	pk, detail, err := readIgnoredRow(ctx, tbl)
	if err != nil {
		return err
	}
	return moerr.NewIndexTooManyBadRecordsNoCtx(limit, pk, detail)
}

func countIgnoredRows(ctx CompileContext, tbl string) (int64, error) {
	var n int64
	err := readRows(ctx, fmt.Sprintf("SELECT COUNT(*) FROM %s", tbl), func(cols []*vector.Vector, i int) {
		n = vector.GetFixedAtNoTypeCheck[int64](cols[0], i)
	})
	return n, err
}

func readIgnoredRow(ctx CompileContext, tbl string) (string, string, error) {
	var pk, detail string
	err := readRows(ctx, fmt.Sprintf("SELECT %s, %s, %s FROM %s LIMIT 1",
		ignoredPkSql(ctx.OriginalTableDef()), sqlquote.Ident(catalog.IndexIgnored_TblCol_Code),
		sqlquote.Ident(catalog.IndexIgnored_TblCol_Reason), tbl), func(cols []*vector.Vector, i int) {
		pk = cols[0].GetStringAt(i)
		if cols[2].IsNull(uint64(i)) {
			detail = moerr.MessageOf(uint16(vector.GetFixedAtNoTypeCheck[int32](cols[1], i)))
		} else {
			detail = cols[2].GetStringAt(i)
		}
	})
	return pk, detail, err
}

// ignoredPkSql formats the ignored table's primary key column identically to
// SHOW INDEX IGNORED: single-column keys as VARCHAR text, composite keys
// (stored as serialized tuples) as uppercase X'...' hex literals.
func ignoredPkSql(tableDef *plan.TableDef) string {
	pk := sqlquote.Ident(catalog.IndexIgnored_TblCol_Pk)
	if tableDef == nil || tableDef.Pkey == nil || tableDef.Pkey.PkeyColName != catalog.CPrimaryKeyColName {
		return fmt.Sprintf("CAST(%s AS VARCHAR)", pk)
	}
	return fmt.Sprintf("CONCAT('X''', HEX(%s), '''')", pk)
}

// readRows calls f for each row of the result of sql.
func readRows(ctx CompileContext, sql string, f func(cols []*vector.Vector, i int)) error {
	rs, err := ctx.RunSqlWithResult(sql)
	if err != nil {
		return err
	}
	defer rs.Close()
	rs.ReadRows(func(rows int, cols []*vector.Vector) bool {
		for i := 0; i < rows; i++ {
			f(cols, i)
		}
		return true
	})
	return nil
}
