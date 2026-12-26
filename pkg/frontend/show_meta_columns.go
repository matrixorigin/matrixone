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
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// SHOW has its own display widths. In particular, SHOW PRIVILEGES declares
// narrower columns than some of its values. Never apply these as SQL casts.
type showMetaField struct {
	name     string
	width    int
	nullable bool
	decimals int32
}

// The unresolved shape is sufficient for planning and column counts. The
// wire path resolves SHOW CREATE against the catalog before publishing it.
func showMetaColumns(stmt tree.Statement) []showMetaField {
	switch st := stmt.(type) {
	case *tree.ShowCreateProcedure:
		return showCreateProcedureColumns("", "")
	case *tree.ShowCreateUserStmt:
		if st.User == nil {
			return []showMetaField{{"CREATE USER for CURRENT_USER()", 256, false, mysqlDecimalNotSpecified}}
		}
		return showCreateUserColumns(st.User.Username, st.User.Hostname)
	}
	target, ok := stmt.(*tree.ShowTarget)
	if !ok {
		return nil
	}
	switch target.Type {
	case tree.ShowEngines:
		// ENGINES reads schema table fields (decimals 0). The other
		// three use Item_string/Item_empty_string (unspecified decimals).
		return []showMetaField{
			{"Engine", 64, false, 0},
			{"Support", 8, false, 0},
			{"Comment", 80, false, 0},
			{"Transactions", 3, true, 0},
			{"XA", 3, true, 0},
			{"Savepoints", 3, true, 0},
		}
	case tree.ShowPrivileges:
		return []showMetaField{
			{"Privilege", 10, false, mysqlDecimalNotSpecified},
			{"Context", 15, false, mysqlDecimalNotSpecified},
			{"Comment", 64, false, mysqlDecimalNotSpecified},
		}
	}
	return nil
}

func showCreateProcedureColumns(mode, ddl string) []showMetaField {
	return []showMetaField{
		{"Procedure", 64, false, mysqlDecimalNotSpecified},
		{"sql_mode", len(mode), false, mysqlDecimalNotSpecified},
		{"Create Procedure", max(1024, len(ddl)), true, mysqlDecimalNotSpecified},
		{"character_set_client", 32, false, mysqlDecimalNotSpecified},
		{"collation_connection", 32, false, mysqlDecimalNotSpecified},
		{"Database Collation", 32, false, mysqlDecimalNotSpecified},
	}
}

func showCreateUserColumns(user, host string) []showMetaField {
	return []showMetaField{{"CREATE USER for " + user + "@" + canonicalShowHost(host), 256, false, mysqlDecimalNotSpecified}}
}

func showResultCollation(ses FeSession) (uint16, uint64) {
	// Report the UTF-8 collation negotiated by the client. Internal
	// sessions have no handshake and use the server's UTF-8 default.
	if ses != nil {
		if resp, ok := ses.GetResponser().(*MysqlResp); ok {
			if mp, ok := resp.MysqlRrWr().(*MysqlProtocolImpl); ok {
				id := mp.GetCollationID()
				switch collationID2CharsetAndName[id].charset {
				case "utf8mb4":
					return uint16(id), 4
				case "utf8", "utf8mb3":
					return uint16(id), 3
				}
			}
		}
	}
	return uint16(Utf8mb4CollationID), 4
}

func (f showMetaField) column(collation uint16, mbmaxlen uint64) *MysqlColumn {
	col := new(MysqlColumn)
	col.SetName(f.name)
	col.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
	col.SetCharset(collation)
	col.SetDecimal(f.decimals)
	if !f.nullable {
		col.SetFlag(uint16(defines.NOT_NULL_FLAG))
	}
	// MySQL Item_empty_string uses utf8mb3 internally. Above VARCHAR's
	// byte limit, protocol_classic converts the TEXT byte capacity instead
	// of the character count. This matters for long procedure definitions.
	width := uint64(f.width)
	if width*3 > math.MaxUint16 {
		width *= 3
		if width > 1<<24-1 {
			col.SetColumnType(defines.MYSQL_TYPE_LONG_BLOB)
		} else {
			col.SetColumnType(defines.MYSQL_TYPE_MEDIUM_BLOB)
		}
	}
	col.SetLength(uint32(min(width*mbmaxlen, math.MaxUint32)))
	return col
}

func sendShowCreateRow(ctx context.Context, ses *Session, fields []showMetaField, values ...string) error {
	if len(fields) != len(values) {
		return moerr.NewInternalError(ctx, "SHOW CREATE row does not match metadata")
	}
	result := new(MysqlResultSet)
	row := make([]any, len(values))
	collation, mbmaxlen := showResultCollation(ses)
	for i, field := range fields {
		result.AddColumn(field.column(collation, mbmaxlen))
		row[i] = values[i]
	}
	result.AddRow(row)
	ses.SetMysqlResultSet(result)
	return nil
}

// COM_STMT_PREPARE publishes column definitions before the first execution.
// Resolve the stored host spelling and procedure widths under the caller's
// permissions. Only the column packets are cached. SHOW CREATE always
// reauthorizes and builds a fresh result, including its metadata, at EXECUTE.
func (mp *MysqlProtocolImpl) prepareShowMeta(ctx context.Context, ses *Session, stmt tree.Statement) ([][]byte, error) {
	var fields []showMetaField
	switch st := stmt.(type) {
	case *tree.ShowCreateProcedure:
		row, err := lookupShowCreateProcedure(ctx, ses, st)
		if err != nil {
			return nil, err
		}
		fields = showCreateProcedureColumns(row[1], row[2])
	case *tree.ShowCreateUserStmt:
		row, err := lookupShowCreateUser(ctx, ses, st)
		if err != nil {
			return nil, err
		}
		fields = showCreateUserColumns(row[0], row[1])
	default:
		fields = showMetaColumns(stmt)
	}
	collation, mbmaxlen := showResultCollation(ses)
	data := make([][]byte, len(fields))
	for i, field := range fields {
		data[i] = mp.makeColumnDefinition41Payload(field.column(collation, mbmaxlen), int(COM_STMT_PREPARE))
	}
	return data, nil
}
