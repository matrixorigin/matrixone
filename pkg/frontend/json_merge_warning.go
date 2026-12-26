// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"context"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

const jsonMergeTokenName = "json_merge"

// containsJSONMergeCall checks whether sql invokes JSON_MERGE using the
// default parser SQL mode.
func containsJSONMergeCall(sql string) bool {
	return containsJSONMergeCallWithSQLMode(sql, "")
}

// containsJSONMergeCallWithSQLMode uses MatrixOne's MySQL lexer with the
// effective parser SQL mode so plan-cache bypass matches real parsing across
// executable comments (/*!...*/), NO_BACKSLASH_ESCAPES, ANSI_QUOTES, quoted
// strings, backtick identifiers, and comments. A statement containing the
// deprecated function is not cacheable because its warning is a bind-time
// diagnostic and must be recreated for every COM_QUERY.
func containsJSONMergeCallWithSQLMode(sql string, sqlMode string) bool {
	if !hasASCIIFoldSubstring(sql, jsonMergeTokenName) {
		return false
	}
	scanner := mysql.NewScannerWithSQLMode(
		dialect.MYSQL, sql, mysql.ParseSQLModeFlags(sqlMode))
	defer mysql.PutScanner(scanner)

	sawJSONMerge := false
	for {
		tok, val := scanner.Scan()
		if tok == 0 || tok == mysql.LEX_ERROR {
			return false
		}
		if sawJSONMerge && tok == '(' {
			return true
		}
		sawJSONMerge = tok == mysql.ID && strings.EqualFold(val, jsonMergeTokenName)
	}
}

func sqlModeForJSONMergeScan(ses FeSession, input *UserInput) string {
	if input != nil && input.useParserSQLMode {
		return mysql.SessionSQLModeForParser(input.parserSQLMode)
	}
	if ses == nil {
		return ""
	}
	return sessionSQLModeForParser(ses)
}

// hasASCIIFoldSubstring is a zero-allocation ASCII case-insensitive fast path
// avoiding lexer setup on statements that do not mention needle at all.
// needle must be lowercase ASCII.
func hasASCIIFoldSubstring(s, needle string) bool {
	n := len(needle)
	if len(s) < n {
		return false
	}
	first := needle[0]
	limit := len(s) - n
	for i := 0; i <= limit; i++ {
		if toLowerASCII(s[i]) != first {
			continue
		}
		matched := true
		for j := 1; j < n; j++ {
			if toLowerASCII(s[i+j]) != needle[j] {
				matched = false
				break
			}
		}
		if matched {
			return true
		}
	}
	return false
}

func toLowerASCII(ch byte) byte {
	if ch >= 'A' && ch <= 'Z' {
		return ch + ('a' - 'A')
	}
	return ch
}

// beginJSONMergeWarningStatement installs a fresh statement-local warning
// context for a top-level client statement so multi-statement batches and
// stored procedure CALLs never inherit an earlier statement's sink or origin.
func beginJSONMergeWarningStatement(
	ses *Session,
	execCtx *ExecCtx,
	input *UserInput,
	stmt tree.Statement,
) {
	if ses == nil || execCtx == nil {
		return
	}
	ctx := execCtx.reqCtx
	if ctx == nil {
		ctx = context.Background()
	}
	// EXECUTE (text or binary COM_STMT_EXECUTE) must not replay warnings that
	// were emitted at PREPARE time, including on schema-change replan or
	// definition-change compile retry.
	origin := plan2.JSONMergeWarningUser
	if _, isExec := stmt.(*tree.Execute); isExec || (input != nil && input.isBinaryProtExecute) {
		origin = plan2.JSONMergeWarningInternalReprepare
	}
	execCtx.reqCtx = plan2.WithJSONMergeWarningContext(ctx, ses, origin)
	if compilerCtx := ses.GetTxnCompileCtx(); compilerCtx != nil && compilerCtx.execCtx != nil {
		compilerCtx.SetContext(execCtx.reqCtx)
	}
}

// suppressJSONMergeWarningStatement clears any inherited user warning sink on
// non-derived internal or migration statements routed through doComQuery.
func suppressJSONMergeWarningStatement(ses *Session, execCtx *ExecCtx) {
	if execCtx == nil {
		return
	}
	ctx := execCtx.reqCtx
	if ctx == nil {
		ctx = context.Background()
	}
	execCtx.reqCtx = plan2.WithJSONMergeWarningContext(
		ctx, nil, plan2.JSONMergeWarningInternalReprepare)
	if ses != nil {
		if compilerCtx := ses.GetTxnCompileCtx(); compilerCtx != nil && compilerCtx.execCtx != nil {
			compilerCtx.SetContext(execCtx.reqCtx)
		}
	}
}

// beginBackJSONMergeWarningStatement installs a statement-local warning context
// for background execution. Statements inside an active user stored procedure
// emit warnings into the procedure's diagnostic session (except EXECUTE and
// diagnostics statements); non-procedure background SQL is always suppressed.
func beginBackJSONMergeWarningStatement(
	backSes *backSession,
	execCtx *ExecCtx,
	stmt tree.Statement,
) {
	if execCtx == nil {
		return
	}
	ctx := execCtx.reqCtx
	if ctx == nil {
		ctx = context.Background()
	}
	if backSes == nil || backSes.procedure == nil {
		execCtx.reqCtx = plan2.WithJSONMergeWarningContext(
			ctx, nil, plan2.JSONMergeWarningInternalReprepare)
		return
	}
	if isDiagnosticsStatement(stmt) {
		return
	}
	origin := plan2.JSONMergeWarningUser
	if _, isExec := stmt.(*tree.Execute); isExec {
		origin = plan2.JSONMergeWarningInternalReprepare
	}
	execCtx.reqCtx = plan2.WithJSONMergeWarningContext(ctx, backSes, origin)
}
