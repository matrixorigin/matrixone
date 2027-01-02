// Copyright 2021 Matrix Origin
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

package tree

import (
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
)

// FmtCtx contains formatted text of the node.
type FmtCtx struct {
	*strings.Builder
	dialectType dialect.DialectType
	// quoteString string
	quoteString       bool
	singleQuoteString bool
	quoteIdentifier   bool
	quoteIdentifierIf func(string) bool
	// noBackslashEscape mirrors the NO_BACKSLASH_ESCAPES sql_mode: when set, string
	// literals are emitted without backslash escaping (backslash is a literal char),
	// so a value deparsed here re-parses to the same string under that mode. Nodes that
	// re-escape a stored (already-unescaped) literal — e.g. FullTextMatchExpr's pattern
	// — must consult this to keep format->parse idempotent under NO_BACKSLASH_ESCAPES.
	noBackslashEscape bool
	// modeIndependentStringLiterals emits string values containing backslashes
	// as hex-to-varchar casts so the SQL reparses identically with or without
	// NO_BACKSLASH_ESCAPES.
	modeIndependentStringLiterals bool
	hexTextLiterals               bool
	preserveBinaryHexLiterals     bool
	preserveIndexType             bool
	viewDefinition                bool
	paramExprOffset               bool
	resultHeading                 bool
	detectDateTimeFormat          bool
	sawDateTimeFormat             bool
	stringLiteralPositions        *[]StringLiteralPosition
	parameterCount                *int
	caseExpressions               *[]*CaseExpr
	visitQueryAlias               func(SelectStatement, *AliasClause)
	visitFunction                 func(*FuncExpr)
	// compactArgLists joins expression-list items with "," instead of ", ".
	// It is for single-expression diagnostic text where the reader (a human or
	// an oracle with a substring expectation) matches the authored spelling;
	// persistence rendering must NOT use it, because its output is re-parsed
	// and compared canonically.
	compactArgLists bool
}

// VisitQueryAliases visits the output boundaries of derived tables and CTEs,
// including those inside expressions. The callback receives the source query
// and the alias that supplies its optional column list.
func VisitQueryAliases(node NodeFormatter, visit func(SelectStatement, *AliasClause)) {
	ctx := NewFmtCtx(dialect.MYSQL)
	ctx.visitQueryAlias = visit
	node.Format(ctx)
}

// VisitFunctionCalls walks calls in the original syntax, including nested
// SELECTs and expressions that optimization may later remove.
func VisitFunctionCalls(node NodeFormatter, visit func(*FuncExpr)) {
	ctx := NewFmtCtx(dialect.MYSQL)
	ctx.visitFunction = visit
	node.Format(ctx)
}

// CaseExpressions enumerates syntax producers before binding can duplicate or
// prune them. The ordinal is independent of values and physical binding tags.
func CaseExpressions(node NodeFormatter) []*CaseExpr {
	var cases []*CaseExpr
	ctx := NewFmtCtx(dialect.MYSQL)
	ctx.caseExpressions = &cases
	node.Format(ctx)
	return cases
}

// ParameterCount returns the parser's original parameter slot count. Use the
// formatter's complete AST traversal so optimizer pruning and duplicated
// occurrences cannot compact or increase the protocol parameter layout.
func ParameterCount(node NodeFormatter) int {
	count := 0
	ctx := NewFmtCtx(dialect.MYSQL)
	ctx.parameterCount = &count
	node.Format(ctx)
	return count
}

// StringLiteralPosition identifies the bytes occupied by one string literal
// in the formatted output. Positions are recorded only when requested by the
// caller and are relative to the FmtCtx builder.
type StringLiteralPosition struct {
	Start int
	End   int
}

func NewFmtCtx(dialectType dialect.DialectType, opts ...FmtCtxOption) *FmtCtx {
	ctx := &FmtCtx{
		Builder:     new(strings.Builder),
		dialectType: dialectType,
	}
	for _, opt := range opts {
		opt.Apply(ctx)
	}
	return ctx
}

type FmtCtxOption func(*FmtCtx)

func (f FmtCtxOption) Apply(ctx *FmtCtx) {
	f(ctx)
}

func WithQuoteString(quote bool) FmtCtxOption {
	return FmtCtxOption(func(ctx *FmtCtx) {
		ctx.quoteString = quote
	})
}

func WithSingleQuoteString() FmtCtxOption {
	return FmtCtxOption(func(ctx *FmtCtx) {
		ctx.singleQuoteString = true
	})
}

// WithCompactArgLists renders expression-list items (function argument lists,
// IN lists, value lists) separated by "," with no following space, so the
// rendered text stays a substring-faithful spelling of expressions authored
// without argument spacing. Intended for diagnostic messages that quote the
// offending expression; persisted SQL keeps the default ", " separator.
func WithCompactArgLists() FmtCtxOption {
	return FmtCtxOption(func(ctx *FmtCtx) {
		ctx.compactArgLists = true
	})
}

// WithQuoteIdentifierIf quotes individual name components for SQL replay.
// WithQuoteIdentifier still forces quoting regardless of the predicate.
func WithQuoteIdentifierIf(needsQuote func(string) bool) FmtCtxOption {
	return func(ctx *FmtCtx) {
		ctx.quoteIdentifierIf = needsQuote
	}
}

func WithQuoteIdentifier() FmtCtxOption {
	return FmtCtxOption(func(ctx *FmtCtx) {
		ctx.quoteIdentifier = true
	})
}

// WithNoBackslashEscape makes string-literal formatting match the
// NO_BACKSLASH_ESCAPES sql_mode: a deparse-then-reparse under that mode stays
// idempotent (a backslash is emitted literally, not doubled). Pass this when the
// output will be re-parsed with NO_BACKSLASH_ESCAPES active.
func WithNoBackslashEscape() FmtCtxOption {
	return FmtCtxOption(func(ctx *FmtCtx) {
		ctx.noBackslashEscape = true
	})
}

// NoBackslashEscape reports whether string literals should be formatted for the
// NO_BACKSLASH_ESCAPES sql_mode.
func (ctx *FmtCtx) NoBackslashEscape() bool { return ctx.noBackslashEscape }

// WithPreserveBinaryHexLiterals retains the binary introducer in executable SQL
// without converting string literals or changing their escaping rules.
func WithPreserveBinaryHexLiterals() FmtCtxOption {
	return FmtCtxOption(func(ctx *FmtCtx) {
		ctx.preserveBinaryHexLiterals = true
	})
}

// WithPreserveIndexType retains parsed ALTER/CREATE index algorithms (including
// trailing USING clauses and UNIQUE index algorithms) when serializing ASTs
// back to executable SQL, without altering default Format output.
func WithPreserveIndexType() FmtCtxOption {
	return FmtCtxOption(func(ctx *FmtCtx) {
		ctx.preserveIndexType = true
	})
}

func WithModeIndependentStringLiterals() FmtCtxOption {
	return FmtCtxOption(func(ctx *FmtCtx) {
		ctx.modeIndependentStringLiterals = true
	})
}

// WithModeIndependentHexTextLiterals emits text containing backslashes as
// charset-introduced hex literals, preserving the value and its inferred width
// when the SQL is parsed in either backslash mode.
func WithModeIndependentHexTextLiterals() FmtCtxOption {
	return func(ctx *FmtCtx) {
		ctx.modeIndependentStringLiterals = true
		ctx.hexTextLiterals = true
	}
}

func (ctx *FmtCtx) ModeIndependentStringLiterals() bool {
	return ctx.modeIndependentStringLiterals
}

// WithViewDefinition exports executable SELECT metadata. NAME_CONST values that
// require mode-independent string spelling are emitted as literals with their
// named output preserved, including inside derived tables. Text literals retain
// their inferred character width without a CAST size limit. Normal binding
// remains strict.
func WithViewDefinition() FmtCtxOption {
	return FmtCtxOption(func(ctx *FmtCtx) {
		WithModeIndependentHexTextLiterals().Apply(ctx)
		ctx.viewDefinition = true
		ctx.singleQuoteString = true
		ctx.quoteIdentifier = true
	})
}

// WithParamExprOffset includes a parameter's parser-assigned offset in its
// formatted form. It is intended for internal semantic keys; SQL restored for
// users must keep the default placeholder-only representation.
func WithParamExprOffset() FmtCtxOption {
	return FmtCtxOption(func(ctx *FmtCtx) {
		ctx.paramExprOffset = true
	})
}

// WithResultHeading keeps implicit column names stable independently of
// how string literals are quoted in the heading.
func WithResultHeading() FmtCtxOption {
	return func(ctx *FmtCtx) {
		ctx.resultHeading = true
	}
}

// WithDateTimeFormatDetection asks the formatter to report whether the
// expression tree contains a DATE_FORMAT or TIME_FORMAT call. Detection is
// performed by the formatter itself, so nested expressions and subqueries use
// the same complete traversal as normal SQL rendering.
func WithDateTimeFormatDetection() FmtCtxOption {
	return FmtCtxOption(func(ctx *FmtCtx) {
		ctx.detectDateTimeFormat = true
	})
}

// WithStringLiteralPositions records the output ranges of string literals.
// The caller normally combines this with WithSingleQuoteString so the ranges
// include their stable SQL quoting.
func WithStringLiteralPositions(positions *[]StringLiteralPosition) FmtCtxOption {
	return FmtCtxOption(func(ctx *FmtCtx) {
		ctx.stringLiteralPositions = positions
	})
}

// HasDateTimeFormatFunction reports whether formatting visited a
// DATE_FORMAT/TIME_FORMAT call while detection was enabled.
func (ctx *FmtCtx) HasDateTimeFormatFunction() bool {
	return ctx.sawDateTimeFormat
}

// NodeFormatter for formatted output of the node.
type NodeFormatter interface {
	Format(ctx *FmtCtx)
}

// Visitor Design Pattern
// NodeChecker is abstract tree Node
type NodeChecker interface {
	// `Accept` method accepts Visitor to visit itself. Visitor checks the current node
	// The returned node should replace original node.
	// The node returned by Accpet should replace the original node.
	// If OK returns false, it stops accessing other child nodes.

	//	The general implementation logic of the `Accept` method is:
	//	First, call the Visitor.`Enter` method, and assign the returned `node` to the receiver of the `Accept` method,
	//	If the returnd `skipChildren` value is true, then it is necessary to stop accessing the receiver's child node
	//	Otherwise, recursively call the` Accept` of its children nodes,
	//	Finally, don't forget to call the Visitor's `Exit` method
	Accept(v Visitor) (node Expr, ok bool)
}

// Visitor Design Pattern
// Visitor visits the ast node or sub ast nodes
type Visitor interface {
	// Call the 'Enter' method before visiting the children nodes.
	// The node type returned by the `Enter` method must be the same as the input node type
	// SkipChildren returning true means that access to child nodes should be skipped.
	Enter(n Expr) (node Expr, skipChildren bool)

	//`Exit` is called after all children nodes are visited.
	//The returned node of the `Exit` method is `Expr`, which is of the same type as the input node.
	//if `Exit` method returns OK as false ,means stop visiting.
	Exit(n Expr) (node Expr, ok bool)
}

func String(node NodeFormatter, dialectType dialect.DialectType) string {
	if node == nil {
		return "<nil>"
	}

	ctx := NewFmtCtx(dialectType)
	node.Format(ctx)
	return ctx.String()
}

// StringWithOpts Restore SQL and provide string formatting restore options
func StringWithOpts(node NodeFormatter, dialectType dialect.DialectType, opts ...FmtCtxOption) string {
	if node == nil {
		return "<nil>"
	}

	ctx := NewFmtCtx(dialectType, opts...)
	node.Format(ctx)
	return ctx.String()
}

func (ctx *FmtCtx) PrintExpr(currentExpr Expr, expr Expr, left bool) {
	if precedenceFor(currentExpr) == Syntactic {
		expr.Format(ctx)
	} else {
		needParens := needParens(currentExpr, expr, left)
		if needParens {
			ctx.WriteByte('(')
		}
		expr.Format(ctx)
		if needParens {
			ctx.WriteByte(')')
		}
	}
}

func formatSQLTextLiteral(ctx *FmtCtx, value string) {
	literalCtx := *ctx
	literalCtx.quoteString = false
	literalCtx.singleQuoteString = true
	if ctx.viewDefinition {
		// View exports may be replayed in another SQL mode. The view literal
		// formatter uses a hex text token, which is legal where CAST is not.
		NewNumVal(value, value, false, P_char).Format(&literalCtx)
		return
	}
	if !ctx.NoBackslashEscape() {
		value = strings.ReplaceAll(value, "\\", "\\\\")
	}
	literalCtx.WriteValue(P_char, value)
}

func (ctx *FmtCtx) WriteValue(t P_TYPE, v string) (int, error) {
	start := ctx.Len()
	var n int
	var err error
	if ctx.quoteString {
		switch t {
		case P_char:
			n, err = ctx.WriteString(fmt.Sprintf("%q", v))
		default:
			n, err = ctx.WriteString(v)
		}
	} else if ctx.singleQuoteString && (t == P_char || t == P_ScoreBinary) {
		if t == P_ScoreBinary {
			n, err = ctx.WriteString(fmt.Sprintf("_binary '%s'", strings.ReplaceAll(v, "'", "''")))
		} else {
			n, err = ctx.WriteString(fmt.Sprintf("'%s'", strings.ReplaceAll(v, "'", "''")))
		}
	} else {
		n, err = ctx.WriteString(v)
	}
	if err == nil && (t == P_char || t == P_ScoreBinary) && ctx.stringLiteralPositions != nil {
		*ctx.stringLiteralPositions = append(*ctx.stringLiteralPositions, StringLiteralPosition{
			Start: start,
			End:   ctx.Len(),
		})
	}
	return n, err
}

func (ctx *FmtCtx) WriteStringQuote(v string) (int, error) {
	if ctx.quoteString {
		return ctx.WriteString(fmt.Sprintf("%q", v))
	} else {
		return ctx.WriteString(v)
	}
}

// needParens says if we need a parenthesis
// op is the operator we are printing
// val is the value we are checking if we need parens around or not
// left let's us know if the value is on the lhs or rhs of the operator
func needParens(op, val Expr, left bool) bool {
	// Values are atomic and never need parens
	if IsValue(val) {
		return false
	}

	if areBothISExpr(op, val) {
		return true
	}

	opBinding := precedenceFor(op)
	valBinding := precedenceFor(val)

	if opBinding == Syntactic || valBinding == Syntactic {
		return false
	}

	if left {
		// for left associative operators, if the value is to the left of the operator,
		// we only need parens if the order is higher for the value expression
		return valBinding > opBinding
	}

	return valBinding >= opBinding
}

// IsValue returns true if the Expr is a string, integral or value arg.
// NULL is not considered to be a value.
func IsValue(node Expr) bool {
	switch node.(type) {
	case *NumVal, *StrVal:
		return true
	}
	return false
}

func areBothISExpr(op Expr, val Expr) bool {
	// when using IS on an IS op, we need special handling
	_, isOpIs := op.(*IsNullExpr)
	if isOpIs {
		_, isValIs := val.(*IsNullExpr)
		if isValIs {
			return true
		}
	}
	_, isOpIsNot := op.(*IsNullExpr)
	if isOpIsNot {
		_, isValIsNot := val.(*IsNullExpr)
		if isValIsNot {
			return true
		}
	}
	return false
}
