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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
)

const redactedPasswordLiteral = "'******'"

// redactAccountPasswordLiterals masks the password literal of
// `IDENTIFIED BY ...` and `IDENTIFIED WITH <plugin> BY ...` in SQL text. It
// works on the token stream, so it also reaches account DDL that is wrapped in
// a string literal (PREPARE p FROM followed by a quoted CREATE USER) and text
// that could not be parsed. Text without the construct is returned unchanged.
func redactAccountPasswordLiterals(text string) string {
	return redactAccountPasswordLiteralsAt(text, 0, 0)
}

func redactAccountPasswordLiteralsAt(text string, mode mysql.SQLModeFlags, depth int) string {
	if !containsIdentified(text) {
		return text
	}
	// Never retain uncertain account text when a nested statement is too
	// deep, truncated, or cannot be tokenized with the active SQL mode.
	if depth > 3 {
		return redactedPasswordLiteral
	}
	scanner := mysql.NewScannerWithSQLMode(dialect.MYSQL, text, mode)
	defer mysql.PutScanner(scanner)

	type edit struct {
		start, end  int
		replacement string
	}
	var edits []edit
	// pending is the state after IDENTIFIED: 1 = saw IDENTIFIED, 2 = saw
	// IDENTIFIED BY, 3 = saw IDENTIFIED WITH, 4 = saw IDENTIFIED WITH <plugin>.
	pending := 0
	for scanner.Pos < len(text) {
		typ, val := scanner.Scan()
		if typ == mysql.LEX_ERROR {
			return redactedPasswordLiteral
		}
		if typ == mysql.EofChar() || typ == 0 {
			break
		}
		start := scanner.PrePos
		for start < scanner.Pos && (text[start] == ' ' || text[start] == '\t' || text[start] == '\n' || text[start] == '\r' || text[start] == '\f') {
			start++
		}
		switch pending {
		case 1:
			switch typ {
			case mysql.BY:
				pending = 2
				continue
			case mysql.WITH:
				pending = 3
				continue
			}
		case 2:
			if typ == mysql.STRING {
				edits = append(edits, edit{start, scanner.Pos, redactedPasswordLiteral})
			}
			pending = 0
			continue
		case 3:
			pending = 4
			continue
		case 4:
			if typ == mysql.BY {
				pending = 2
				continue
			}
		}
		if typ == mysql.IDENTIFIED {
			pending = 1
			continue
		}
		pending = 0
		if typ == mysql.STRING && containsIdentified(val) {
			if inner := redactAccountPasswordLiteralsAt(val, mode, depth+1); inner != val {
				quote := byte('\'')
				if start < len(text) && (text[start] == '\'' || text[start] == '"') {
					quote = text[start]
				}
				q := string(quote)
				edits = append(edits, edit{start, scanner.Pos, q + strings.ReplaceAll(inner, q, q+q) + q})
			}
		}
	}
	if len(edits) == 0 {
		return text
	}
	var b strings.Builder
	last := 0
	for _, e := range edits {
		if e.start < last {
			continue
		}
		b.WriteString(text[last:e.start])
		b.WriteString(e.replacement)
		last = e.end
	}
	b.WriteString(text[last:])
	return b.String()
}

// containsIdentified is a case-insensitive, allocation-free pre-check so the
// scanner only runs on text that can carry the construct. Every recorded
// statement passes through here, including very large INSERT/LOAD texts.
func containsIdentified(text string) bool {
	const word = "identified"
	for i := 0; i+len(word) <= len(text); i++ {
		if text[i]|0x20 != 'i' {
			continue
		}
		if strings.EqualFold(text[i:i+len(word)], word) {
			return true
		}
	}
	return false
}
