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

package mysql

import (
	"strings"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
)

// ContainsIdentified avoids allocating a lowercase copy or scanning tokens
// on the common statement-recording path.
func ContainsIdentified(sql string) bool {
	const word = "identified"
	for i := 0; i+len(word) <= len(sql); i++ {
		if (sql[i] == 'i' || sql[i] == 'I') && strings.EqualFold(sql[i:i+len(word)], word) {
			return true
		}
	}
	return false
}

// RedactAccountPasswords operates on recording text, never on executable SQL.
// Token offsets refer to the original input, even for doubled or escaped quotes.
func RedactAccountPasswords(sql string, mode SQLModeFlags) string {
	if !ContainsIdentified(sql) {
		return sql
	}
	const masked = "'******'"
	s := NewScannerWithSQLMode(dialect.MYSQL, sql, mode)
	defer PutScanner(s)
	var out strings.Builder
	var last int
	var afterIdentified, afterWith, afterPlugin, credentialNext bool
	for {
		typ, value := s.Scan()
		if typ == LEX_ERROR {
			return masked
		}
		if typ == 0 || typ == EofChar() {
			break
		}
		// A malformed value (including an identifier under ANSI_QUOTES)
		// must not become visible through the parse-error recording path.
		if credentialNext && typ != STRING && typ != RANDOM && typ != VALUE_ARG {
			return masked
		}
		// WITH 'literal' alone is the pre-existing SSL form. Treat a
		// quoted plugin conservatively as well, then continue through BY.
		// Also protect a quoted account statement in PREPARE ... FROM.
		if typ == STRING && (credentialNext || afterWith || (ContainsIdentified(value) && strings.ContainsAny(value, "'\""))) {
			start := s.PrePos
			for start < s.Pos && strings.IndexByte(" \t\r\n", sql[start]) >= 0 {
				start++
			}
			out.WriteString(sql[last:start])
			out.WriteString(masked)
			last = s.Pos
		}
		// AS is unsupported here, but an unsuccessful statement can still
		// contain a sensitive value after it.
		credentialNext = typ == BY && afterIdentified || afterPlugin && (typ == BY || typ == AS)
		afterPlugin = afterWith
		afterWith = typ == WITH && afterIdentified
		afterIdentified = typ == IDENTIFIED
	}
	if last == 0 {
		return sql
	}
	out.WriteString(sql[last:])
	return out.String()
}
