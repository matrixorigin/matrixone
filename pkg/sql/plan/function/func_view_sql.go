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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func viewSQL(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, rows int, selected *FunctionSelectList) error {
	return opUnaryStrToStr(args, result, proc, rows, viewSQLWithoutComments, selected)
}

// Scan catalog SQL at read time so existing views need no metadata rewrite.
// Comments separate tokens. Quoted comment markers are part of their token.
func viewSQLWithoutComments(sql string) string {
	if !strings.Contains(sql, "--") && !strings.Contains(sql, "/*") && !strings.Contains(sql, "#") {
		return sql
	}
	scanner := mysql.NewScanner(dialect.MYSQL, sql)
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
