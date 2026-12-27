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

	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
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
	routineBody                   bool
	quoteSpecialIdentifiers       bool
	identifierNeedsQuotes         func(string) bool
	replayableComparisonOps       bool
	byteExactBinaryLiterals       bool
	explicitFloatZeroScale        bool
	paramExprOffset               bool
	normalizeExprNames            bool
	legacyCheckConstraintNames    bool
	stringLiteralPositions        *[]StringLiteralPosition
	formatName                    func(*FmtCtx, *UnresolvedName) bool
}

// StringLiteralPosition is the byte range of a formatted string literal.
type StringLiteralPosition struct {
	Start, End int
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

// WithStringLiteralPositions records string literal ranges when formatting SQL with WithSingleQuoteString.
func WithStringLiteralPositions(positions *[]StringLiteralPosition) FmtCtxOption {
	return func(ctx *FmtCtx) { ctx.stringLiteralPositions = positions }
}

// WithNameFormatter lets a stored expression substitute bound operands while
// formatting. Returning false retains ordinary identifier quoting.
func WithNameFormatter(f func(*FmtCtx, *UnresolvedName) bool) FmtCtxOption {
	return func(ctx *FmtCtx) { ctx.formatName = f }
}

func WithQuoteIdentifier() FmtCtxOption {
	return FmtCtxOption(func(ctx *FmtCtx) {
		ctx.quoteIdentifier = true
	})
}

// WithQuoteSpecialIdentifiers retains quotes around names that cannot be
// represented as bare identifiers. A supplied classifier determines which
// identifiers the SQL parser accepts bare.
func WithQuoteSpecialIdentifiers(needsQuotes func(string) bool) FmtCtxOption {
	return func(ctx *FmtCtx) {
		ctx.quoteSpecialIdentifiers = true
		ctx.identifierNeedsQuotes = needsQuotes
	}
}

// WithReplayableComparisonOps emits SQL syntax for comparisons whose catalog
// spelling is retained for compatibility.
func WithReplayableComparisonOps() FmtCtxOption {
	return func(ctx *FmtCtx) { ctx.replayableComparisonOps = true }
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

// WithByteExactBinaryLiterals keeps quoted binary bytes intact while deparsing.
func WithByteExactBinaryLiterals() FmtCtxOption {
	return func(ctx *FmtCtx) { ctx.byteExactBinaryLiterals = true }
}

// WithExplicitFloatZeroScale keeps an explicit zero scale on floating-point
// types (e.g. FLOAT(8, 0), DOUBLE(10, 0), REAL(10, 0)) so reparsing retains
// fixed-scale rounding semantics instead of collapsing to precision-only syntax.
func WithExplicitFloatZeroScale() FmtCtxOption {
	return func(ctx *FmtCtx) { ctx.explicitFloatZeroScale = true }
}

func WithModeIndependentStringLiterals() FmtCtxOption {
	return FmtCtxOption(func(ctx *FmtCtx) {
		ctx.modeIndependentStringLiterals = true
	})
}

func (ctx *FmtCtx) ModeIndependentStringLiterals() bool {
	return ctx.modeIndependentStringLiterals
}

// WithLegacyCheckConstraintNames reproduces the unquoted names hashed by
// released table DUMP archives.
func WithLegacyCheckConstraintNames() FmtCtxOption {
	return func(ctx *FmtCtx) { ctx.legacyCheckConstraintNames = true }
}

// WithNormalizedExprNames formats names as resolved by expression binding.
// It is used for internal matching and leaves literal contents unchanged.
func WithNormalizedExprNames() FmtCtxOption {
	return func(ctx *FmtCtx) { ctx.normalizeExprNames = true }
}

// WithParamExprOffset includes a parameter's parser-assigned offset in its
// formatted form. It is intended for internal semantic keys; SQL restored for
// users must keep the default placeholder-only representation.
func WithParamExprOffset() FmtCtxOption {
	return FmtCtxOption(func(ctx *FmtCtx) {
		ctx.paramExprOffset = true
	})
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

func (ctx *FmtCtx) WriteValue(t P_TYPE, v string) (int, error) {
	if ctx.quoteString {
		switch t {
		case P_char:
			return ctx.WriteString(fmt.Sprintf("%q", v))
		default:
			return ctx.WriteString(v)
		}
	}
	if ctx.singleQuoteString {
		var literal string
		switch t {
		case P_char:
			literal = "'" + strings.ReplaceAll(v, "'", "''") + "'"
		case P_ScoreBinary:
			literal = "_binary '" + strings.ReplaceAll(v, "'", "''") + "'"
		case P_ScoreBinaryHexnum:
			return ctx.WriteString("_binary " + v)
		default:
			return ctx.WriteString(v)
		}
		return ctx.writeSQLStringLiteral(literal)
	}
	return ctx.WriteString(v)
}

// writeSQLStringLiteral writes a complete, already quoted literal.
func (ctx *FmtCtx) writeSQLStringLiteral(literal string) (int, error) {
	start := ctx.Len()
	n, err := ctx.WriteString(literal)
	if ctx.stringLiteralPositions != nil {
		*ctx.stringLiteralPositions = append(*ctx.stringLiteralPositions, StringLiteralPosition{start, ctx.Len()})
	}
	return n, err
}

func (ctx *FmtCtx) WriteStringQuote(v string) (int, error) {
	if ctx.quoteString {
		return ctx.WriteString(fmt.Sprintf("%q", v))
	}
	if ctx.singleQuoteString {
		return ctx.writeSQLStringLiteral(sqlquote.StringWithMode(v, ctx.NoBackslashEscape()))
	}
	return ctx.WriteString(v)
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
