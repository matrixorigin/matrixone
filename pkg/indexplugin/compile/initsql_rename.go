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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
)

// InitSQLRename is an in-place rename of table DbName.OldTable to NewTable and of
// its columns (Columns: old name -> new name). NewTable equals OldTable when only
// columns are renamed.
type InitSQLRename struct {
	DbName   string
	OldTable string
	NewTable string
	Columns  map[string]string
}

// Column returns the new name of column name, matched case-insensitively.
func (r InitSQLRename) Column(name string) (string, bool) {
	for from, to := range r.Columns {
		if strings.EqualFold(from, name) {
			return to, true
		}
	}
	return "", false
}

// LiteralRewriter returns the new value of the string literal value that is the
// zero-based argument arg of function fn (lower case).
type LiteralRewriter func(fn string, arg int, value string) (string, error)

// RenameInitSQL applies r to each statement with RewriteInitSQL.
func RenameInitSQL(stmts []string, r InitSQLRename, literal LiteralRewriter) ([]string, error) {
	out := make([]string, len(stmts))
	for i, stmt := range stmts {
		renamed, err := RewriteInitSQL(stmt, r, literal)
		if err != nil {
			return nil, err
		}
		out[i] = renamed
	}
	return out, nil
}

type initSQLToken struct {
	id         int
	str        string
	start, end int
}

// RewriteInitSQL rewrites stmt token by token and keeps every other byte:
//   - DbName.OldTable becomes DbName.NewTable;
//   - Q.col becomes Q.newcol for a renamed column, where Q is OldTable or an alias
//     given to DbName.OldTable in stmt, and a qualifier OldTable becomes NewTable;
//   - a string literal argument of a function call becomes literal(fn, arg, value).
func RewriteInitSQL(stmt string, r InitSQLRename, literal LiteralRewriter) (string, error) {
	tokens, err := scanInitSQL(stmt)
	if err != nil {
		return "", err
	}
	isIdent := func(i int) bool {
		return i >= 0 && i < len(tokens) && (tokens[i].id == mysql.ID || tokens[i].id == mysql.QUOTE_ID)
	}
	isDot := func(i int) bool { return i >= 0 && i < len(tokens) && tokens[i].id == '.' }
	isTable := func(i int) bool {
		return isIdent(i) && isDot(i+1) && isIdent(i+2) && !isDot(i-1) &&
			strings.EqualFold(tokens[i].str, r.DbName) && strings.EqualFold(tokens[i+2].str, r.OldTable)
	}

	qualifiers := map[string]struct{}{strings.ToLower(r.OldTable): {}}
	for i := range tokens {
		if !isTable(i) {
			continue
		}
		alias := i + 3
		if alias < len(tokens) && tokens[alias].id == mysql.AS {
			alias++
		}
		if isIdent(alias) && !isDot(alias+1) && (alias+1 >= len(tokens) || tokens[alias+1].id != '(') {
			qualifiers[strings.ToLower(tokens[alias].str)] = struct{}{}
		}
	}

	replace := make(map[int]string)
	type call struct {
		fn  string
		arg int
	}
	var calls []call
	for i, tok := range tokens {
		switch {
		case isTable(i):
			if r.NewTable != r.OldTable {
				replace[i+2] = sqlquote.Ident(r.NewTable)
			}
		case isIdent(i) && isDot(i-1) && isIdent(i-2) && !isDot(i+1) && !isTable(i-2):
			if r.NewTable != r.OldTable && !isDot(i-3) && strings.EqualFold(tokens[i-2].str, r.OldTable) {
				replace[i-2] = sqlquote.Ident(r.NewTable)
			}
			if _, ok := qualifiers[strings.ToLower(tokens[i-2].str)]; ok {
				if to, ok := r.Column(tok.str); ok {
					replace[i] = sqlquote.Ident(to)
				}
			}
		case tok.id == '(':
			fn := ""
			if isIdent(i - 1) {
				fn = strings.ToLower(tokens[i-1].str)
			}
			calls = append(calls, call{fn: fn})
		case tok.id == ')':
			if len(calls) > 0 {
				calls = calls[:len(calls)-1]
			}
		case tok.id == ',':
			if len(calls) > 0 {
				calls[len(calls)-1].arg++
			}
		case tok.id == mysql.STRING:
			if literal == nil || len(calls) == 0 || calls[len(calls)-1].fn == "" {
				continue
			}
			top := calls[len(calls)-1]
			value, err := literal(top.fn, top.arg, tok.str)
			if err != nil {
				return "", err
			}
			if value != tok.str {
				replace[i] = sqlquote.String(value)
			}
		}
	}
	if len(replace) == 0 {
		return stmt, nil
	}
	var sb strings.Builder
	last := 0
	for i, tok := range tokens {
		text, ok := replace[i]
		if !ok {
			continue
		}
		sb.WriteString(stmt[last:tok.start])
		sb.WriteString(text)
		last = tok.end
	}
	sb.WriteString(stmt[last:])
	return sb.String(), nil
}

func scanInitSQL(stmt string) ([]initSQLToken, error) {
	scanner := mysql.NewScanner(dialect.MYSQL, stmt)
	defer mysql.PutScanner(scanner)
	var tokens []initSQLToken
	for {
		id, str := scanner.Scan()
		if scanner.LastError != nil {
			return nil, scanner.LastError
		}
		if id == 0 {
			return tokens, nil
		}
		raw := stmt[scanner.PrePos:scanner.Pos]
		start := scanner.PrePos + len(raw) - len(strings.TrimLeft(raw, " \t\r\n"))
		tokens = append(tokens, initSQLToken{id: id, str: str, start: start, end: scanner.Pos})
	}
}
