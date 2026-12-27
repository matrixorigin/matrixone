// Copyright 2021 - 2022 Matrix Origin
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

package function

import (
	"encoding/json"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func databaseCollation(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, rows int, selected *FunctionSelectList) error {
	return opUnaryStrToStr(args, result, proc, rows, func(sql string) string {
		return sysview.DatabaseDefaultCollation(proc.Ctx, sql)
	}, selected)
}

func viewSQL(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, rows int, selected *FunctionSelectList) error {
	if len(args) == 1 {
		return opUnaryStrToStr(args, result, proc, rows, func(sql string) string {
			return viewSQLWithoutComments(sql, nil)
		}, selected)
	}
	return opBinaryBytesBytesToBytesWithErrorCheck(args, result, proc, rows, func(sql, viewDef []byte) ([]byte, error) {
		return []byte(viewSQLWithoutComments(string(sql), viewDef)), nil
	}, selected)
}

// Scan catalog SQL at read time so existing views need no metadata rewrite.
// Comments separate tokens. Quoted comment markers are part of their token.
func viewSQLWithoutComments(sql string, viewDef []byte) string {
	if !strings.Contains(sql, "--") && !strings.Contains(sql, "/*") && !strings.Contains(sql, "//") && !strings.Contains(sql, "#") {
		return sql
	}
	// Match view binding: comments depend on the creator's quoting rules,
	// never on the session reading information_schema.views.
	mode := "PIPES_AS_CONCAT"
	var metadata struct {
		SQLMode *string `json:"sql_mode"`
	}
	if len(viewDef) != 0 && json.Unmarshal(viewDef, &metadata) == nil && metadata.SQLMode != nil {
		mode = *metadata.SQLMode
	}
	scanner := mysql.NewScannerWithSQLMode(dialect.MYSQL, sql, mysql.ParseSQLModeFlags(mode))
	defer mysql.PutScanner(scanner)
	var out strings.Builder
	start := 0
	for {
		token, text := scanner.ScanWithComments()
		if token == 0 || token == mysql.EofChar() || token == mysql.LEX_ERROR {
			break
		}
		if token != mysql.COMMENT {
			continue
		}
		end := scanner.Pos
		begin := end - len(text)
		if begin < start || end > len(sql) || sql[begin:end] != text {
			continue
		}
		out.WriteString(sql[start:begin])
		out.WriteByte(' ')
		start = end
	}
	if start == 0 {
		return sql
	}
	out.WriteString(sql[start:])
	return strings.TrimRight(strings.TrimSuffix(strings.TrimSpace(out.String()), ";"), " \t\n\r")
}
