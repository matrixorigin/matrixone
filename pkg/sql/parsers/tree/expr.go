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
	"math"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
)

// AST for the expression
type Expr interface {
	fmt.Stringer
	NodeFormatter
	NodeChecker
}

type exprImpl struct {
	Expr
}

func (node *exprImpl) String() string {
	return ""
}

// Binary Operator
type BinaryOp int

const (
	PLUS BinaryOp = iota
	MINUS
	MULTI
	DIV         // /
	INTEGER_DIV //
	BIT_OR      // |
	BIT_AND     // &
	BIT_XOR     // ^
	LEFT_SHIFT  // <<
	RIGHT_SHIFT // >>
	MOD         // %
)

func (op BinaryOp) ToString() string {
	switch op {
	case PLUS:
		return "+"
	case MINUS:
		return "-"
	case MULTI:
		return "*"
	case DIV:
		return "/"
	case INTEGER_DIV:
		return "div"
	case BIT_OR:
		return "|"
	case BIT_AND:
		return "&"
	case BIT_XOR:
		return "^"
	case LEFT_SHIFT:
		return "<<"
	case RIGHT_SHIFT:
		return ">>"
	case MOD:
		return "%"
	default:
		return "Unknown BinaryExprOperator"
	}
}

// binary expression
type BinaryExpr struct {
	exprImpl

	//operator
	Op BinaryOp

	//left expression
	Left Expr

	//right expression
	Right Expr
}

func (node *BinaryExpr) Format(ctx *FmtCtx) {
	ctx.PrintExpr(node, node.Left, true)
	ctx.WriteByte(' ')
	ctx.WriteString(node.Op.ToString())
	ctx.WriteByte(' ')
	ctx.PrintExpr(node, node.Right, false)
}

// Accept implements NodeChecker interface
func (node *BinaryExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}

	node = newNode.(*BinaryExpr)
	tmpNode, ok := node.Left.Accept(v)
	if !ok {
		return node, false
	}
	node.Left = tmpNode

	tmpNode, ok = node.Right.Accept(v)
	if !ok {
		return node, false
	}
	node.Right = tmpNode
	return v.Exit(node)
}

func NewBinaryExpr(op BinaryOp, left Expr, right Expr) *BinaryExpr {
	return &BinaryExpr{
		Op:    op,
		Left:  left,
		Right: right,
	}
}

// unary expression
type UnaryOp int

const (
	//-
	UNARY_MINUS UnaryOp = iota
	//+
	UNARY_PLUS
	//~
	UNARY_TILDE
	//!
	UNARY_MARK
)

func (op UnaryOp) ToString() string {
	switch op {
	case UNARY_MINUS:
		return "-"
	case UNARY_PLUS:
		return "+"
	case UNARY_TILDE:
		return "~"
	case UNARY_MARK:
		return "!"
	default:
		return "Unknown UnaryExprOperator"
	}
}

// unary expression
type UnaryExpr struct {
	exprImpl

	//operator
	Op UnaryOp

	//expression
	Expr Expr
}

func (e *UnaryExpr) Format(ctx *FmtCtx) {
	if _, unary := e.Expr.(*UnaryExpr); unary {
		ctx.WriteString(e.Op.ToString())
		ctx.WriteByte(' ')
		ctx.PrintExpr(e, e.Expr, true)
		return
	}
	ctx.WriteString(e.Op.ToString())
	ctx.PrintExpr(e, e.Expr, true)
}

func (e *UnaryExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(e)
	if skipChildren {
		return v.Exit(newNode)
	}
	e = newNode.(*UnaryExpr)
	node, ok := e.Expr.Accept(v)
	if !ok {
		return e, false
	}
	e.Expr = node
	return v.Exit(e)
}

func (e *UnaryExpr) String() string {
	return unaryOpName[e.Op] + e.Expr.String()
}

func NewUnaryExpr(op UnaryOp, expr Expr) *UnaryExpr {
	return &UnaryExpr{
		Op:   op,
		Expr: expr,
	}
}

var unaryOpName = []string{
	"-",
	"+",
	"~",
	"!",
}

// comparion operation
type ComparisonOp int

const (
	EQUAL            ComparisonOp = iota // =
	LESS_THAN                            // <
	LESS_THAN_EQUAL                      // <=
	GREAT_THAN                           // >
	GREAT_THAN_EQUAL                     // >=
	NOT_EQUAL                            // <>, !=
	IN                                   // IN
	NOT_IN                               // NOT IN
	LIKE                                 // LIKE
	NOT_LIKE                             // NOT LIKE
	ILIKE
	NOT_ILIKE
	REG_MATCH     // REG_MATCH
	NOT_REG_MATCH // NOT REG_MATCH
	MEMBER_OF     // MEMBER [OF]
	IS_DISTINCT_FROM
	IS_NOT_DISTINCT_FROM
	NULL_SAFE_EQUAL // <=>
	//reference: https://dev.mysql.com/doc/refman/8.0/en/all-subqueries.html
	//subquery with ANY,SOME,ALL
	//operand comparison_operator [ANY | SOME | ALL] (subquery)
	ANY
	SOME
	ALL
)

func (op ComparisonOp) ToString() string {
	switch op {
	case EQUAL:
		return "="
	case LESS_THAN:
		return "<"
	case LESS_THAN_EQUAL:
		return "<="
	case GREAT_THAN:
		return ">"
	case GREAT_THAN_EQUAL:
		return ">="
	case NOT_EQUAL:
		return "!="
	case IN:
		return "in"
	case NOT_IN:
		return "not in"
	case LIKE:
		return "like"
	case NOT_LIKE:
		return "not like"
	case REG_MATCH:
		return "reg_match"
	case NOT_REG_MATCH:
		return "not reg_match"
	case IS_DISTINCT_FROM:
		return "is distinct from"
	case IS_NOT_DISTINCT_FROM:
		return "is not distinct from"
	case NULL_SAFE_EQUAL:
		return "<=>"
	case ANY:
		return "any"
	case SOME:
		return "some"
	case ALL:
		return "all"
	case ILIKE:
		return "ilike"
	case NOT_ILIKE:
		return "not ilike"
	case MEMBER_OF:
		return "member of"
	default:
		return "Unknown ComparisonExprOperator"
	}
}

type ComparisonExpr struct {
	exprImpl
	Op ComparisonOp

	//ANY SOME ALL with subquery
	SubOp  ComparisonOp
	Left   Expr
	Right  Expr
	Escape Expr
}

func (node *ComparisonExpr) Format(ctx *FmtCtx) {
	if node.Left != nil {
		ctx.PrintExpr(node, node.Left, true)
		ctx.WriteByte(' ')
	}
	ctx.WriteString(node.Op.ToString())
	if node.Op == MEMBER_OF {
		ctx.WriteString(" (")
		ctx.PrintExpr(node, node.Right, false)
		ctx.WriteByte(')')
		return
	}
	ctx.WriteByte(' ')

	if node.SubOp != ComparisonOp(0) {
		ctx.WriteString(node.SubOp.ToString())
		ctx.WriteByte(' ')
	}

	ctx.PrintExpr(node, node.Right, false)
	if node.Escape != nil {
		ctx.WriteString(" escape ")
		ctx.PrintExpr(node, node.Escape, true)
	}
}

// Accept implements NodeChecker interface
func (node *ComparisonExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}

	node = newNode.(*ComparisonExpr)
	tmpNode, ok := node.Left.Accept(v)
	if !ok {
		return node, false
	}
	node.Left = tmpNode

	tmpNode, ok = node.Right.Accept(v)
	if !ok {
		return node, false
	}
	node.Right = tmpNode

	// ESCAPE is an expression and may itself reference a column.
	if node.Escape != nil {
		tmpNode, ok = node.Escape.Accept(v)
		if !ok {
			return node, false
		}
		node.Escape = tmpNode
	}
	return v.Exit(node)
}

func NewComparisonExpr(op ComparisonOp, l, r Expr) *ComparisonExpr {
	return &ComparisonExpr{
		Op:    op,
		SubOp: ComparisonOp(0),
		Left:  l,
		Right: r,
	}
}

func NewSubqueryComparisonExpr(op ComparisonOp, subOp ComparisonOp, l, r Expr) *ComparisonExpr {
	return &ComparisonExpr{
		Op:    op,
		SubOp: subOp,
		Left:  l,
		Right: r,
	}
}

func NewComparisonExprWithSubop(op, subop ComparisonOp, l, r Expr) *ComparisonExpr {
	return &ComparisonExpr{
		Op:    op,
		SubOp: subop,
		Left:  l,
		Right: r,
	}
}

func NewComparisonExprWithEscape(op ComparisonOp, l, r, e Expr) *ComparisonExpr {
	return &ComparisonExpr{
		Op:     op,
		Left:   l,
		Right:  r,
		Escape: e,
	}
}

// and expression
type AndExpr struct {
	exprImpl
	Left, Right Expr
}

func (node *AndExpr) Format(ctx *FmtCtx) {
	ctx.PrintExpr(node, node.Left, true)
	ctx.WriteString(" and ")
	ctx.PrintExpr(node, node.Right, false)
}

func (node *AndExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}

	node = newNode.(*AndExpr)
	tmpNode, ok := node.Left.Accept(v)
	if !ok {
		return node, false
	}
	node.Left = tmpNode

	tmpNode, ok = node.Right.Accept(v)
	if !ok {
		return node, false
	}
	node.Right = tmpNode

	return v.Exit(node)
}

func NewAndExpr(l, r Expr) *AndExpr {
	return &AndExpr{
		Left:  l,
		Right: r,
	}
}

// xor expression
type XorExpr struct {
	exprImpl
	Left, Right Expr
}

func (node *XorExpr) Format(ctx *FmtCtx) {
	ctx.PrintExpr(node, node.Left, true)
	ctx.WriteString(" xor ")
	ctx.PrintExpr(node, node.Right, false)
}

func (node *XorExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}

	node = newNode.(*XorExpr)
	tmpNode, ok := node.Left.Accept(v)
	if !ok {
		return node, false
	}
	node.Left = tmpNode

	tmpNode, ok = node.Right.Accept(v)
	if !ok {
		return node, false
	}
	node.Right = tmpNode

	return v.Exit(node)
}

func NewXorExpr(l, r Expr) *XorExpr {
	return &XorExpr{
		Left:  l,
		Right: r,
	}
}

// or expression
type OrExpr struct {
	exprImpl
	Left, Right Expr
}

func (node *OrExpr) Format(ctx *FmtCtx) {
	ctx.PrintExpr(node, node.Left, true)
	ctx.WriteString(" or ")
	ctx.PrintExpr(node, node.Right, false)
}

func (node *OrExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}

	node = newNode.(*OrExpr)
	tmpNode, ok := node.Left.Accept(v)
	if !ok {
		return node, false
	}
	node.Left = tmpNode

	tmpNode, ok = node.Right.Accept(v)
	if !ok {
		return node, false
	}
	node.Right = tmpNode

	return v.Exit(node)
}

func NewOrExpr(l, r Expr) *OrExpr {
	return &OrExpr{
		Left:  l,
		Right: r,
	}
}

// not expression
type NotExpr struct {
	exprImpl
	Expr Expr
}

func (node *NotExpr) Format(ctx *FmtCtx) {
	ctx.WriteString("not ")
	ctx.PrintExpr(node, node.Expr, true)
}

func (node *NotExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}

	node = newNode.(*NotExpr)
	tmpNode, ok := node.Expr.Accept(v)
	if !ok {
		return node, false
	}
	node.Expr = tmpNode
	return v.Exit(node)
}

func NewNotExpr(e Expr) *NotExpr {
	return &NotExpr{
		Expr: e,
	}
}

// is null expression
type IsNullExpr struct {
	exprImpl
	Expr Expr
}

func (node *IsNullExpr) Format(ctx *FmtCtx) {
	ctx.PrintExpr(node, node.Expr, true)
	ctx.WriteString(" is null")
}

// Accept implements NodeChecker interface
func (node *IsNullExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	node = newNode.(*IsNullExpr)
	tmpNode, ok := node.Expr.Accept(v)
	if !ok {
		return node, false
	}
	node.Expr = tmpNode
	return v.Exit(node)
}

func NewIsNullExpr(e Expr) *IsNullExpr {
	return &IsNullExpr{
		Expr: e,
	}
}

// is not null expression
type IsNotNullExpr struct {
	exprImpl
	Expr Expr
}

func (node *IsNotNullExpr) Format(ctx *FmtCtx) {
	ctx.PrintExpr(node, node.Expr, true)
	ctx.WriteString(" is not null")
}

// Accept implements NodeChecker interface
func (node *IsNotNullExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	node = newNode.(*IsNotNullExpr)
	tmpNode, ok := node.Expr.Accept(v)
	if !ok {
		return node, false
	}
	node.Expr = tmpNode
	return v.Exit(node)
}

func NewIsNotNullExpr(e Expr) *IsNotNullExpr {
	return &IsNotNullExpr{
		Expr: e,
	}
}

// is unknown expression
type IsUnknownExpr struct {
	exprImpl
	Expr Expr
}

func (node *IsUnknownExpr) Format(ctx *FmtCtx) {
	ctx.PrintExpr(node, node.Expr, true)
	ctx.WriteString(" is unknown")
}

// Accept implements NodeChecker interface
func (node *IsUnknownExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	node = newNode.(*IsUnknownExpr)
	tmpNode, ok := node.Expr.Accept(v)
	if !ok {
		return node, false
	}
	node.Expr = tmpNode
	return v.Exit(node)
}

func NewIsUnknownExpr(e Expr) *IsUnknownExpr {
	return &IsUnknownExpr{
		Expr: e,
	}
}

// is not unknown expression
type IsNotUnknownExpr struct {
	exprImpl
	Expr Expr
}

func (node *IsNotUnknownExpr) Format(ctx *FmtCtx) {
	ctx.PrintExpr(node, node.Expr, true)
	ctx.WriteString(" is not unknown")
}

// Accept implements NodeChecker interface
func (node *IsNotUnknownExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	node = newNode.(*IsNotUnknownExpr)
	tmpNode, ok := node.Expr.Accept(v)
	if !ok {
		return node, false
	}
	node.Expr = tmpNode
	return v.Exit(node)
}

func NewIsNotUnknownExpr(e Expr) *IsNotUnknownExpr {
	return &IsNotUnknownExpr{
		Expr: e,
	}
}

// is true expression
type IsTrueExpr struct {
	exprImpl
	Expr Expr
}

// Accept implements NodeChecker interface
func (node *IsTrueExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	node = newNode.(*IsTrueExpr)
	tmpNode, ok := node.Expr.Accept(v)
	if !ok {
		return node, false
	}
	node.Expr = tmpNode
	return v.Exit(node)
}

func (node *IsTrueExpr) Format(ctx *FmtCtx) {
	ctx.PrintExpr(node, node.Expr, true)
	ctx.WriteString(" is true")
}

func NewIsTrueExpr(e Expr) *IsTrueExpr {
	return &IsTrueExpr{
		Expr: e,
	}
}

// is not true expression
type IsNotTrueExpr struct {
	exprImpl
	Expr Expr
}

func (node *IsNotTrueExpr) Format(ctx *FmtCtx) {
	ctx.PrintExpr(node, node.Expr, true)
	ctx.WriteString(" is not true")
}

// Accept implements NodeChecker interface
func (node *IsNotTrueExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	node = newNode.(*IsNotTrueExpr)
	tmpNode, ok := node.Expr.Accept(v)
	if !ok {
		return node, false
	}
	node.Expr = tmpNode
	return v.Exit(node)
}

func NewIsNotTrueExpr(e Expr) *IsNotTrueExpr {
	return &IsNotTrueExpr{
		Expr: e,
	}
}

// is false expression
type IsFalseExpr struct {
	exprImpl
	Expr Expr
}

func (node *IsFalseExpr) Format(ctx *FmtCtx) {
	ctx.PrintExpr(node, node.Expr, true)
	ctx.WriteString(" is false")
}

// Accept implements NodeChecker interface
func (node *IsFalseExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	node = newNode.(*IsFalseExpr)
	tmpNode, ok := node.Expr.Accept(v)
	if !ok {
		return node, false
	}
	node.Expr = tmpNode
	return v.Exit(node)
}

func NewIsFalseExpr(e Expr) *IsFalseExpr {
	return &IsFalseExpr{
		Expr: e,
	}
}

// is not false expression
type IsNotFalseExpr struct {
	exprImpl
	Expr Expr
}

func (node *IsNotFalseExpr) Format(ctx *FmtCtx) {
	ctx.PrintExpr(node, node.Expr, true)
	ctx.WriteString(" is not false")
}

// Accept implements NodeChecker interface
func (node *IsNotFalseExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	node = newNode.(*IsNotFalseExpr)
	tmpNode, ok := node.Expr.Accept(v)
	if !ok {
		return node, false
	}
	node.Expr = tmpNode
	return v.Exit(node)
}

func NewIsNotFalseExpr(e Expr) *IsNotFalseExpr {
	return &IsNotFalseExpr{
		Expr: e,
	}
}

// subquery interface
type SubqueryExpr interface {
	Expr
}

// subquery
type Subquery struct {
	SubqueryExpr

	Select SelectStatement
	Exists bool
}

func (node *Subquery) Format(ctx *FmtCtx) {
	if node.Exists {
		ctx.WriteString("exists ")
	}
	node.Select.Format(ctx)
}

func (node *Subquery) Accept(v Visitor) (Expr, bool) {
	panic("unimplement Subquery Accept")
}

func (node *Subquery) String() string {
	return "subquery"
}

func NewSubquery(s SelectStatement, e bool) *Subquery {
	return &Subquery{
		Select: s,
		Exists: e,
	}
}

// a list of expression.
type Exprs []Expr

func (node Exprs) Format(ctx *FmtCtx) {
	prefix := ""
	for _, n := range node {
		ctx.WriteString(prefix)
		n.Format(ctx)
		prefix = ", "
		if ctx.compactArgLists {
			prefix = ","
		}
	}
}

// ast fir the list of expression
type ExprList struct {
	exprImpl
	Exprs Exprs
}

func (n *ExprList) Accept(v Visitor) (Expr, bool) {
	panic("unimplement ExprList Accept")
}

// the parenthesized expression.
type ParenExpr struct {
	exprImpl
	Expr Expr
}

func (node *ParenExpr) Format(ctx *FmtCtx) {
	ctx.WriteByte('(')
	node.Expr.Format(ctx)
	ctx.WriteByte(')')
}

func (node *ParenExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	node = newNode.(*ParenExpr)
	if node.Expr != nil {
		tmpNode, ok := node.Expr.Accept(v)
		if !ok {
			return node, false
		}
		node.Expr = tmpNode
	}
	return v.Exit(node)
}

func NewParentExpr(e Expr) *ParenExpr {
	return &ParenExpr{
		Expr: e,
	}
}

type FuncType int

func (node *FuncType) ToString() string {
	switch *node {
	case FUNC_TYPE_DISTINCT:
		return "distinct"
	case FUNC_TYPE_ALL:
		return "all"
	case FUNC_TYPE_TABLE:
		return "table function"
	default:
		return "Unknown FuncType"
	}
}

const (
	FUNC_TYPE_DEFAULT FuncType = iota
	FUNC_TYPE_DISTINCT
	FUNC_TYPE_ALL
	FUNC_TYPE_TABLE
)

// AggType specifies the type of aggregation.
type AggType int

const (
	_ AggType = iota
	AGG_TYPE_GENERAL
)

// the common interface to UnresolvedName and QualifiedFunctionName.
type FunctionReference interface {
	fmt.Stringer
	NodeFormatter
}

var _ FunctionReference = &UnresolvedName{}

// function reference
type ResolvableFunctionReference struct {
	FunctionReference
}

func (node *ResolvableFunctionReference) Format(ctx *FmtCtx) {
	node.FunctionReference.(*UnresolvedName).Format(ctx)
}

func FuncName2ResolvableFunctionReference(funcName *UnresolvedName) ResolvableFunctionReference {
	return ResolvableFunctionReference{FunctionReference: funcName}
}

// function call expression
type FuncExpr struct {
	exprImpl
	Func     ResolvableFunctionReference
	FuncName *CStr
	// IsGeneric is true when the parser recognized a whitespace-sensitive
	// MySQL function through the generic identifier-function rule rather than
	// its native built-in rule. That distinction matters when IGNORE_SPACE is
	// disabled.
	IsGeneric bool
	Type      FuncType
	Exprs     Exprs

	//specify the type of aggregation.
	AggType AggType

	WindowSpec *WindowSpec

	OrderBy OrderBy
	// WithinGroup marks an ORDER BY clause that belongs to an ordered-set
	// aggregate. OrderBy is also used for GROUP_CONCAT's function-local
	// ordering, so the marker keeps the two syntaxes distinct.
	WithinGroup bool
}

func (node *FuncExpr) Format(ctx *FmtCtx) {
	if ctx.viewDefinition {
		if value, ok := viewNameConstValue(node); ok {
			// NAME_CONST returns its literal value. Keep the view export
			// independent of its literal-only argument syntax; SelectExpr
			// retains the named heading when emitting that value directly.
			ctx.WriteByte('(')
			value.Format(ctx)
			ctx.WriteByte(')')
			return
		}
	}

	funcName := ""
	if node.FuncName != nil {
		funcName = node.FuncName.Origin()
	}
	if ctx.detectDateTimeFormat && isDateTimeFormatFunction(funcName) {
		ctx.sawDateTimeFormat = true
	}

	if strings.ToLower(funcName) == "interval" && len(node.Exprs) == 2 {
		ctx.WriteString("INTERVAL ")
		node.Exprs[0].Format(ctx)
		ctx.WriteByte(' ')
		if nv, ok := node.Exprs[1].(*NumVal); ok {
			ctx.WriteString(nv.String())
		} else {
			node.Exprs[1].Format(ctx)
		}
		return
	}

	if funcName != "" {
		ctx.WriteString(funcName)
	} else {
		node.Func.Format(ctx)
	}

	if node.IsGeneric {
		// MySQL's whitespace-sensitive function names are parsed as generic
		// calls when IGNORE_SPACE is disabled. Preserve that separator so a
		// format/reparse cycle cannot silently turn the call into a native
		// built-in.
		ctx.WriteString(" (")
	} else {
		ctx.WriteByte('(')
	}
	if node.Type != FUNC_TYPE_DEFAULT && node.Type != FUNC_TYPE_TABLE {
		ctx.WriteString(node.Type.ToString())
		ctx.WriteByte(' ')
	}
	isConvertUsing := !node.IsGeneric && strings.EqualFold(funcName, "convert") && len(node.Exprs) == 2
	isExtract := !node.IsGeneric && strings.EqualFold(funcName, "extract") && len(node.Exprs) == 2
	isPosition := !node.IsGeneric && strings.EqualFold(funcName, "position") && len(node.Exprs) == 2
	isListAgg := !node.IsGeneric && strings.EqualFold(funcName, "listagg")
	isGroupConcat := !node.IsGeneric && (strings.EqualFold(funcName, "group_concat") ||
		strings.EqualFold(node.Func.FunctionReference.(*UnresolvedName).ColName(), "group_concat"))
	if isConvertUsing {
		node.Exprs[0].Format(ctx)
		ctx.WriteString(" using ")
		if charset, ok := node.Exprs[1].(*NumVal); ok {
			ctx.WriteString(charset.String())
		} else {
			node.Exprs[1].Format(ctx)
		}
	} else if isExtract {
		node.Exprs[0].Format(ctx)
		ctx.WriteString(" from ")
		node.Exprs[1].Format(ctx)
	} else if isPosition {
		node.Exprs[0].Format(ctx)
		ctx.WriteString(" in ")
		node.Exprs[1].Format(ctx)
	} else if isListAgg && len(node.Exprs) == 2 {
		node.Exprs[0].Format(ctx)
		ctx.WriteString(", ")
		node.Exprs[1].Format(ctx)
	} else if isGroupConcat && len(node.Exprs) > 0 {
		// The parser stores GROUP_CONCAT's separator as the final expression so
		// binders can consume it uniformly. It is not a concatenated argument.
		node.Exprs[:len(node.Exprs)-1].Format(ctx)
		if node.OrderBy != nil && !node.WithinGroup {
			ctx.WriteByte(' ')
			node.OrderBy.Format(ctx)
		}
		ctx.WriteString(" separator ")
		node.Exprs[len(node.Exprs)-1].Format(ctx)
	} else if !node.IsGeneric && node.Func.FunctionReference.(*UnresolvedName).ColName() == "trim" {
		trimExprsFormat(ctx, node.Exprs)
	} else {
		formatFuncExprs(ctx, node)

		if node.OrderBy != nil && !node.WithinGroup {
			ctx.WriteByte(' ')
			node.OrderBy.Format(ctx)
		}
	}

	ctx.WriteByte(')')
	if node.WithinGroup && node.OrderBy != nil {
		ctx.WriteString(" within group (")
		node.OrderBy.Format(ctx)
		ctx.WriteByte(')')
	}

	if node.WindowSpec != nil {
		ctx.WriteString(" ")
		node.WindowSpec.Format(ctx)
	}
}

func isDateTimeFormatFunction(name string) bool {
	return strings.EqualFold(name, "date_format") || strings.EqualFold(name, "time_format")
}

func formatFuncExprs(ctx *FmtCtx, node *FuncExpr) {
	if ctx.ModeIndependentStringLiterals() &&
		node.FuncName != nil &&
		strings.EqualFold(node.FuncName.Origin(), "name_const") &&
		len(node.Exprs) == 2 &&
		formatModeIndependentNameConstName(ctx, node.Exprs[0]) {
		ctx.WriteString(", ")
		node.Exprs[1].Format(ctx)
		return
	}
	if !ctx.singleQuoteString || len(node.Exprs) == 0 || node.FuncName == nil {
		node.Exprs.Format(ctx)
		return
	}

	switch strings.ToLower(node.FuncName.Origin()) {
	case "timestampdiff":
		formatExprWithSingleQuoteDisabled(ctx, node.Exprs[0])
		if len(node.Exprs) > 1 {
			ctx.WriteString(", ")
			node.Exprs[1:].Format(ctx)
		}
	case "interval":
		node.Exprs[0].Format(ctx)
		if len(node.Exprs) > 1 {
			ctx.WriteString(", ")
			formatExprWithSingleQuoteDisabled(ctx, node.Exprs[1])
			if len(node.Exprs) > 2 {
				ctx.WriteString(", ")
				node.Exprs[2:].Format(ctx)
			}
		}
	default:
		node.Exprs.Format(ctx)
	}
}

func formatModeIndependentNameConstName(ctx *FmtCtx, expr Expr) bool {
	parenCount := 0
	for {
		paren, ok := expr.(*ParenExpr)
		if !ok {
			break
		}
		parenCount++
		expr = paren.Expr
	}
	value, ok := expr.(*NumVal)
	if !ok || value.ValType != P_char || !strings.Contains(value.origString, "\\") {
		return false
	}
	for range parenCount {
		ctx.WriteByte('(')
	}
	fmt.Fprintf(ctx, "0x%x", []byte(value.origString))
	for range parenCount {
		ctx.WriteByte(')')
	}
	return true
}

func formatExprWithSingleQuoteDisabled(ctx *FmtCtx, expr Expr) {
	clone := *ctx
	clone.singleQuoteString = false
	expr.Format(&clone)
}

// TimeUnitExpr preserves SQL time-unit keywords such as HOUR and MINUTE
// without routing them through string-literal formatting.
type TimeUnitExpr struct {
	exprImpl
	Unit string
}

func NewTimeUnitExpr(unit string) *TimeUnitExpr {
	return &TimeUnitExpr{Unit: strings.ToLower(unit)}
}

func (node *TimeUnitExpr) Format(ctx *FmtCtx) {
	ctx.WriteString(node.Unit)
}

func (node *TimeUnitExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	return v.Exit(newNode)
}

// Accept implements NodeChecker interface
func (node *FuncExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	node = newNode.(*FuncExpr)
	for i, val := range node.Exprs {
		tmpNode, ok := val.Accept(v)
		if !ok {
			return node, false
		}
		node.Exprs[i] = tmpNode
	}
	for _, order := range node.OrderBy {
		if order == nil || order.Expr == nil {
			continue
		}
		tmpNode, ok := order.Expr.Accept(v)
		if !ok {
			return node, false
		}
		order.Expr = tmpNode
	}
	if node.WindowSpec != nil {
		for i, expr := range node.WindowSpec.PartitionBy {
			if expr == nil {
				continue
			}
			tmpNode, ok := expr.Accept(v)
			if !ok {
				return node, false
			}
			node.WindowSpec.PartitionBy[i] = tmpNode
		}
		for _, order := range node.WindowSpec.OrderBy {
			if order == nil || order.Expr == nil {
				continue
			}
			tmpNode, ok := order.Expr.Accept(v)
			if !ok {
				return node, false
			}
			order.Expr = tmpNode
		}
		if node.WindowSpec.Frame != nil {
			for _, bound := range []*FrameBound{node.WindowSpec.Frame.Start, node.WindowSpec.Frame.End} {
				if bound == nil || bound.Expr == nil {
					continue
				}
				tmpNode, ok := bound.Expr.Accept(v)
				if !ok {
					return node, false
				}
				bound.Expr = tmpNode
			}
		}
	}
	return v.Exit(node)
}

func trimExprsFormat(ctx *FmtCtx, exprs Exprs) {
	tp := exprs[0].(*NumVal).String()
	switch tp {
	case "0":
		exprs[3].Format(ctx)
	case "1":
		exprs[2].Format(ctx)
		ctx.WriteString(" from ")
		exprs[3].Format(ctx)
	case "2":
		ctx.WriteString(exprs[1].(*NumVal).String())
		ctx.WriteString(" from ")
		exprs[3].Format(ctx)
	case "3":
		ctx.WriteString(exprs[1].(*NumVal).String())
		ctx.WriteString(" ")
		exprs[2].Format(ctx)
		ctx.WriteString(" from ")
		exprs[3].Format(ctx)
	default:
		panic("unknown trim type")
	}
}

type WindowSpec struct {
	// RefName identifies a named window used as this specification's base.
	// ReferencedOnly distinguishes OVER name from the parenthesized OVER (name)
	// form, which matters for MySQL's inheritance rules.
	RefName        *CStr
	ReferencedOnly bool
	PartitionBy    Exprs
	OrderBy        OrderBy
	HasFrame       bool
	Frame          *FrameClause
}

func (node *WindowSpec) Format(ctx *FmtCtx) {
	ctx.WriteString("over ")
	if node.ReferencedOnly && node.RefName != nil {
		ctx.WriteIdentifier(Identifier(node.RefName.Origin()))
		return
	}
	ctx.WriteByte('(')
	node.formatBody(ctx)
	ctx.WriteByte(')')
}

func (node *WindowSpec) formatBody(ctx *FmtCtx) {
	flag := false
	if node.RefName != nil {
		ctx.WriteIdentifier(Identifier(node.RefName.Origin()))
		flag = true
	}
	if len(node.PartitionBy) > 0 {
		if flag {
			ctx.WriteByte(' ')
		}
		ctx.WriteString("partition by ")
		node.PartitionBy.Format(ctx)
		flag = true
	}

	if len(node.OrderBy) > 0 {
		if flag {
			ctx.WriteString(" ")
		}
		node.OrderBy.Format(ctx)
		flag = true
	}

	if node.Frame != nil && node.HasFrame {
		if flag {
			ctx.WriteString(" ")
		}
		node.Frame.Format(ctx)
	}
}

type WindowDefinition struct {
	Name *CStr
	Spec *WindowSpec
}

func (node *WindowDefinition) Format(ctx *FmtCtx) {
	ctx.WriteIdentifier(Identifier(node.Name.Origin()))
	ctx.WriteString(" as (")
	if node.Spec != nil {
		node.Spec.formatBody(ctx)
	}
	ctx.WriteByte(')')
}

type WindowDefinitions []*WindowDefinition

func (node *WindowDefinitions) Format(ctx *FmtCtx) {
	for i, definition := range *node {
		if i > 0 {
			ctx.WriteString(", ")
		}
		definition.Format(ctx)
	}
}

type FrameType int

const (
	Rows FrameType = iota
	Range
	Groups
)

type FrameClause struct {
	Type   FrameType
	HasEnd bool
	Start  *FrameBound
	End    *FrameBound
}

func (node *FrameClause) Format(ctx *FmtCtx) {
	switch node.Type {
	case Rows:
		ctx.WriteString("rows")
	case Range:
		ctx.WriteString("range")
	case Groups:
		ctx.WriteString("groups")
	}
	ctx.WriteString(" ")
	if !node.HasEnd {
		node.Start.Format(ctx)
		return
	}
	ctx.WriteString("between ")
	node.Start.Format(ctx)
	ctx.WriteString(" and ")
	node.End.Format(ctx)
}

type BoundType int

const (
	Following BoundType = iota
	Preceding
	CurrentRow
)

type FrameBound struct {
	Type      BoundType
	UnBounded bool
	Expr      Expr
}

func (node *FrameBound) Format(ctx *FmtCtx) {
	if node.UnBounded {
		ctx.WriteString("unbounded")
	}
	if node.Type == CurrentRow {
		ctx.WriteString("current row")
	} else {
		if node.Expr != nil {
			node.Expr.Format(ctx)
		}
		if node.Type == Preceding {
			ctx.WriteString(" preceding")
		} else {
			ctx.WriteString(" following")
		}
	}
}

// type reference
type ResolvableTypeReference interface {
}

var _ ResolvableTypeReference = &UnresolvedObjectName{}
var _ ResolvableTypeReference = &T{}

type SerialExtractExpr struct {
	exprImpl
	SerialExpr Expr
	IndexExpr  Expr
	ResultType ResolvableTypeReference
}

func (node *SerialExtractExpr) Format(ctx *FmtCtx) {
	ctx.WriteString("serial_extract(")
	node.SerialExpr.Format(ctx)
	ctx.WriteString(", ")
	node.IndexExpr.Format(ctx)
	ctx.WriteString(" as ")
	node.ResultType.(*T).InternalType.Format(ctx)
	ctx.WriteByte(')')
}

// Accept implements NodeChecker interface
func (node *SerialExtractExpr) Accept(v Visitor) (Expr, bool) {
	//TODO: need validation from @iamlinjunhong

	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	node = newNode.(*SerialExtractExpr)

	tmpNode, ok := node.SerialExpr.Accept(v)
	if !ok {
		return node, false
	}
	node.SerialExpr = tmpNode

	tmpNode, ok = node.IndexExpr.Accept(v)
	if !ok {
		return node, false
	}
	node.IndexExpr = tmpNode

	return v.Exit(node)
}

func NewSerialExtractExpr(serialExpr Expr, indexExpr Expr, typ ResolvableTypeReference) *SerialExtractExpr {
	return &SerialExtractExpr{
		SerialExpr: serialExpr,
		IndexExpr:  indexExpr,
		ResultType: typ,
	}
}

// the Cast expression
type CastExpr struct {
	exprImpl
	Expr Expr
	Type ResolvableTypeReference
}

func (node *CastExpr) Format(ctx *FmtCtx) {
	typ := node.Type.(*T).InternalType
	ctx.WriteString("cast(")
	emptyRadix := ""
	if typ.Oid == uint32(defines.MYSQL_TYPE_DECIMAL) {
		// Bare 0x/0b is an identifier when reparsed, not the scanner's
		// empty quoted literal. Preserve the DECIMAL cast's operand through
		// catalog SQL, including transparent parentheses. Other cast
		// targets retain their existing formatting and result headings.
		operand := node.Expr
		for {
			wrapper, ok := operand.(*ParenExpr)
			if !ok {
				break
			}
			operand = wrapper.Expr
		}
		if num, ok := operand.(*NumVal); ok {
			if num.ValType == P_hexnum && num.origString == "0x" {
				emptyRadix = "X''"
			} else if num.ValType == P_bit && num.origString == "0b" {
				emptyRadix = "B''"
			}
		}
	}
	if emptyRadix != "" {
		ctx.WriteString(emptyRadix)
	} else {
		node.Expr.Format(ctx)
	}
	ctx.WriteString(" as ")
	if !typ.CastCharsetSpecified {
		typ.Format(ctx)
	} else {
		// CHAR without a length is represented internally as VARCHAR for cast
		// width semantics. Keep the original CHAR target in formatted SQL so the
		// CHARACTER SET suffix remains parseable and round-trips.
		ctx.WriteString("char")
		if typ.DisplayWith >= 0 {
			ctx.WriteByte('(')
			ctx.WriteString(strconv.FormatInt(int64(typ.DisplayWith), 10))
			ctx.WriteByte(')')
		}
		ctx.WriteString(" character set ")
		if typ.CastCharsetName == "" {
			ctx.WriteString("''")
		} else {
			ctx.WriteString(typ.CastCharsetName)
		}
	}
	ctx.WriteByte(')')
}

// Accept implements NodeChecker interface
func (node *CastExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	node = newNode.(*CastExpr)
	tmpNode, ok := node.Expr.Accept(v)
	if !ok {
		return node, false
	}
	node.Expr = tmpNode
	return v.Exit(node)
}

func NewCastExpr(e Expr, t ResolvableTypeReference) *CastExpr {
	return &CastExpr{
		Expr: e,
		Type: t,
	}
}

type BitCastExpr struct {
	exprImpl
	Expr Expr
	Type ResolvableTypeReference
}

func (node *BitCastExpr) Format(ctx *FmtCtx) {
	ctx.WriteString("bit_cast(")
	node.Expr.Format(ctx)
	ctx.WriteString(" as ")
	node.Type.(*T).InternalType.Format(ctx)
	ctx.WriteByte(')')
}

// Accept implements NodeChecker interface
func (node *BitCastExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	node = newNode.(*BitCastExpr)
	tmpNode, ok := node.Expr.Accept(v)
	if !ok {
		return node, false
	}
	node.Expr = tmpNode
	return v.Exit(node)
}

func NewBitCastExpr(e Expr, t ResolvableTypeReference) *BitCastExpr {
	return &BitCastExpr{
		Expr: e,
		Type: t,
	}
}

// the parenthesized list of expressions.
type Tuple struct {
	exprImpl
	Partition bool
	Exprs     Exprs
}

func (node *Tuple) Format(ctx *FmtCtx) {
	if node.Exprs != nil {
		ctx.WriteByte('(')
		node.Exprs.Format(ctx)
		ctx.WriteByte(')')
	}
}

// Accept implements NodeChecker interface
func (node *Tuple) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	node = newNode.(*Tuple)
	for i, val := range node.Exprs {
		tmpNode, ok := val.Accept(v)
		if !ok {
			return node, false
		}
		node.Exprs[i] = tmpNode
	}
	return v.Exit(node)
}

func NewTuple(e Exprs) *Tuple {
	return &Tuple{Exprs: e}
}

// the BETWEEN or a NOT BETWEEN expression
type RangeCond struct {
	exprImpl
	Not      bool
	Left     Expr
	From, To Expr
}

func (node *RangeCond) Format(ctx *FmtCtx) {
	ctx.PrintExpr(node, node.Left, true)
	if node.Not {
		ctx.WriteString(" not")
	}
	ctx.WriteString(" between ")
	ctx.PrintExpr(node, node.From, true)
	ctx.WriteString(" and ")
	ctx.PrintExpr(node, node.To, false)
}

// Accept implements NodeChecker interface
func (node *RangeCond) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}

	node = newNode.(*RangeCond)
	tmpNode, ok := node.Left.Accept(v)
	if !ok {
		return node, false
	}
	node.Left = tmpNode

	tmpNode, ok = node.From.Accept(v)
	if !ok {
		return node, false
	}
	node.From = tmpNode

	tmpNode, ok = node.To.Accept(v)
	if !ok {
		return node, false
	}
	node.To = tmpNode

	return v.Exit(node)
}

func NewRangeCond(n bool, l, f, t Expr) *RangeCond {
	return &RangeCond{
		Not:  n,
		Left: l,
		From: f,
		To:   t,
	}
}

// Case-When expression.
type CaseExpr struct {
	exprImpl
	Expr  Expr
	Whens []*When
	Else  Expr
}

func (node *CaseExpr) Format(ctx *FmtCtx) {
	if ctx.caseExpressions != nil {
		*ctx.caseExpressions = append(*ctx.caseExpressions, node)
	}
	ctx.WriteString("case")
	if node.Expr != nil {
		ctx.WriteByte(' ')
		node.Expr.Format(ctx)
	}
	ctx.WriteByte(' ')
	prefix := ""
	for _, w := range node.Whens {
		ctx.WriteString(prefix)
		w.Format(ctx)
		prefix = " "
	}
	if node.Else != nil {
		ctx.WriteString(" else ")
		node.Else.Format(ctx)
	}
	ctx.WriteString(" end")
}

// Accept implements NodeChecker interface
func (node *CaseExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	node = newNode.(*CaseExpr)

	var tmpNode Expr
	var ok bool
	// Expr is absent for a searched CASE expression.
	if node.Expr != nil {
		tmpNode, ok = node.Expr.Accept(v)
		if !ok {
			return node, false
		}
		node.Expr = tmpNode
	}

	for _, when := range node.Whens {
		tmpNode, ok = when.Cond.Accept(v)
		if !ok {
			return node, false
		}
		when.Cond = tmpNode

		tmpNode, ok = when.Val.Accept(v)
		if !ok {
			return node, false
		}
		when.Val = tmpNode
	}

	// ELSE is optional; omitting it is equivalent to ELSE NULL during binding.
	if node.Else != nil {
		tmpNode, ok = node.Else.Accept(v)
		if !ok {
			return node, false
		}
		node.Else = tmpNode
	}

	return v.Exit(node)
}

func NewCaseExpr(e Expr, w []*When, el Expr) *CaseExpr {
	return &CaseExpr{
		Expr:  e,
		Whens: w,
		Else:  el,
	}
}

// When sub-expression.
type When struct {
	Cond Expr
	Val  Expr
}

func (node *When) Format(ctx *FmtCtx) {
	ctx.WriteString("when ")
	node.Cond.Format(ctx)
	ctx.WriteString(" then ")
	node.Val.Format(ctx)
}

func NewWhen(c, v Expr) *When {
	return &When{
		Cond: c,
		Val:  v,
	}
}

// IntervalType is the type for time and timestamp units.
type IntervalType int

func (node *IntervalType) ToString() string {
	switch *node {
	case INTERVAL_TYPE_SECOND:
		return "second"
	default:
		return "Unknown IntervalType"
	}
}

const (
	//an invalid time or timestamp unit
	INTERVAL_TYPE_INVALID IntervalType = iota
	//the time or timestamp unit MICROSECOND.
	INTERVAL_TYPE_MICROSECOND
	//the time or timestamp unit SECOND.
	INTERVAL_TYPE_SECOND
	//the time or timestamp unit MINUTE.
	INTERVAL_TYPE_MINUTE
	//the time or timestamp unit HOUR.
	INTERVAL_TYPE_HOUR
	//the time or timestamp unit DAY.
	INTERVAL_TYPE_DAY
	//the time or timestamp unit WEEK.
	INTERVAL_TYPE_WEEK
	//the time or timestamp unit MONTH.
	INTERVAL_TYPE_MONTH
	//the time or timestamp unit QUARTER.
	INTERVAL_TYPE_QUARTER
	//the time or timestamp unit YEAR.
	INTERVAL_TYPE_YEAR
	//the time unit SECOND_MICROSECOND.
	INTERVAL_TYPE_SECOND_MICROSECOND
	//the time unit MINUTE_MICROSECOND.
	INTERVAL_TYPE_MINUTE_MICROSECOND
	//the time unit MINUTE_SECOND.
	INTERVAL_TYPE_MINUTE_SECOND
	//the time unit HOUR_MICROSECOND.
	INTERVAL_TYPE_HOUR_MICROSECOND
	//the time unit HOUR_SECOND.
	INTERVAL_TYPE_HOUR_SECOND
	//the time unit HOUR_MINUTE.
	INTERVAL_TYPE_HOUR_MINUTE
	//the time unit DAY_MICROSECOND.
	INTERVAL_TYPE_DAY_MICROSECOND
	//the time unit DAY_SECOND.
	INTERVAL_TYPE_DAY_SECOND
	//the time unit DAY_MINUTE.
	INTERVAL_TYPE_DAYMINUTE
	//the time unit DAY_HOUR.
	INTERVAL_TYPE_DAYHOUR
	//the time unit YEAR_MONTH.
	INTERVAL_TYPE_YEARMONTH
)

// INTERVAL / time unit
type IntervalExpr struct {
	exprImpl
	Expr Expr
	Type IntervalType
}

func (node *IntervalExpr) Format(ctx *FmtCtx) {
	ctx.WriteString("interval")
	if node.Expr != nil {
		ctx.WriteByte(' ')
		node.Expr.Format(ctx)
	}
	if node.Type != INTERVAL_TYPE_INVALID {
		ctx.WriteByte(' ')
		ctx.WriteString(node.Type.ToString())
	}
}

// Accept implements NodeChecker Accept interface.
func (node *IntervalExpr) Accept(v Visitor) (Expr, bool) {
	// TODO:
	panic("unimplement interval expr Accept")
}

func NewIntervalExpr(t IntervalType) *IntervalExpr {
	return &IntervalExpr{
		Type: t,
	}
}

// the DEFAULT expression.
type DefaultVal struct {
	exprImpl
	Expr Expr
}

func (node *DefaultVal) Format(ctx *FmtCtx) {
	ctx.WriteString("default")
}

// Accept implements NodeChecker interface
func (node *DefaultVal) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	return v.Exit(node)
}

func NewDefaultVal(e Expr) *DefaultVal {
	return &DefaultVal{
		Expr: e,
	}
}

// DefaultFunc represents the DEFAULT(col_name) SQL function expression.
type DefaultFunc struct {
	exprImpl
	Col *UnresolvedName
}

func NewDefaultFunc(col *UnresolvedName) *DefaultFunc {
	return &DefaultFunc{
		Col: col,
	}
}

func (node *DefaultFunc) Format(ctx *FmtCtx) {
	ctx.WriteString("default(")
	if node.Col != nil {
		if !ctx.quoteIdentifier && defaultFuncNeedsQuotedIdentifier(node.Col) {
			quoted := ctx.quoteIdentifier
			ctx.quoteIdentifier = true
			node.Col.Format(ctx)
			ctx.quoteIdentifier = quoted
		} else {
			node.Col.Format(ctx)
		}
	}
	ctx.WriteByte(')')
}

// Accept implements NodeChecker interface
func (node *DefaultFunc) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	node = newNode.(*DefaultFunc)
	if node.Col != nil {
		tmpNode, ok := node.Col.Accept(v)
		if !ok {
			return node, false
		}
		if col, ok := tmpNode.(*UnresolvedName); ok {
			node.Col = col
		}
	}
	return v.Exit(node)
}

func defaultFuncNeedsQuotedIdentifier(col *UnresolvedName) bool {
	if col == nil {
		return false
	}
	for i := 0; i < col.NumParts; i++ {
		part := col.CStrParts[i].Origin()
		if !isPlainValueName(part) || defaultFuncIdentNeedsBacktick(part) {
			return true
		}
	}
	return false
}

// defaultFuncIdentNeedsBacktick reports whether an identifier that is otherwise
// a plain value name must be backtick-quoted inside DEFAULT(...) so that
// SHOW CREATE TABLE and stored generated-column expressions remain re-parseable
// under any sql_mode (including IGNORE_SPACE).
func defaultFuncIdentNeedsBacktick(ident string) bool {
	if len(ident) > 1 && ident[0] == '$' && strings.IndexByte(ident[1:], '$') >= 0 {
		return true
	}
	_, reserved := defaultFuncQuotedKeywords[strings.ToLower(ident)]
	return reserved
}

var defaultFuncQuotedKeywords = map[string]struct{}{
	// SQL-mode sensitive built-in function names (IGNORE_SPACE)
	"avg": {}, "bit_and": {}, "bit_or": {}, "bit_xor": {}, "cast": {}, "count": {},
	"curdate": {}, "curtime": {}, "date_add": {}, "date_sub": {}, "extract": {},
	"group_concat": {}, "json_arrayagg": {}, "json_objectagg": {}, "max": {}, "mid": {},
	"min": {}, "now": {}, "position": {}, "std": {}, "stddev": {}, "stddev_pop": {},
	"stddev_samp": {}, "substr": {}, "substring": {}, "sum": {}, "sysdate": {},
	"trim": {}, "var_pop": {}, "var_samp": {}, "variance": {},
	// Reserved SQL keywords that cannot appear unquoted as column_name_unresolved
	"accessible": {}, "add": {}, "all": {}, "alter": {}, "analyze": {}, "and": {},
	"as": {}, "asc": {}, "asensitive": {}, "before": {}, "between": {}, "bigint": {},
	"binary": {}, "blob": {}, "both": {}, "by": {}, "call": {}, "cascade": {},
	"case": {}, "change": {}, "char": {}, "character": {}, "check": {}, "collate": {},
	"column": {}, "condition": {}, "constraint": {}, "continue": {}, "convert": {},
	"create": {}, "cross": {}, "cube": {}, "cume_dist": {}, "current_date": {},
	"current_time": {}, "current_timestamp": {}, "current_user": {}, "cursor": {},
	"database": {}, "databases": {}, "day_hour": {}, "day_microsecond": {},
	"day_minute": {}, "day_second": {}, "dec": {}, "decimal": {}, "declare": {},
	"default": {}, "delayed": {}, "delete": {}, "dense_rank": {}, "desc": {},
	"describe": {}, "deterministic": {}, "distinct": {}, "distinctrow": {}, "div": {},
	"double": {}, "drop": {}, "dual": {}, "each": {}, "else": {}, "elseif": {},
	"empty": {}, "enclosed": {}, "escaped": {}, "except": {}, "exists": {}, "exit": {},
	"explain": {}, "false": {}, "fetch": {}, "first_value": {}, "float": {},
	"float4": {}, "float8": {}, "for": {}, "force": {}, "foreign": {}, "from": {},
	"fulltext": {}, "function": {}, "generated": {}, "get": {}, "grant": {}, "group": {},
	"grouping": {}, "groups": {}, "having": {}, "high_priority": {},
	"hour_microsecond": {}, "hour_minute": {}, "hour_second": {}, "if": {}, "ignore": {},
	"in": {}, "index": {}, "infile": {}, "inner": {}, "inout": {}, "insensitive": {},
	"insert": {}, "int": {}, "int1": {}, "int2": {}, "int3": {}, "int4": {}, "int8": {},
	"integer": {}, "intersect": {}, "interval": {}, "into": {}, "io_after_gtids": {},
	"io_before_gtids": {}, "is": {}, "iterate": {}, "join": {}, "json_table": {},
	"key": {}, "keys": {}, "kill": {}, "lag": {}, "last_value": {}, "lateral": {},
	"lead": {}, "leading": {}, "leave": {}, "left": {}, "like": {}, "limit": {},
	"linear": {}, "lines": {}, "load": {}, "localtime": {}, "localtimestamp": {},
	"lock": {}, "long": {}, "longblob": {}, "longtext": {}, "loop": {},
	"low_priority": {}, "master_bind": {}, "master_ssl_verify_server_cert": {},
	"match": {}, "maxvalue": {}, "mediumblob": {}, "mediumint": {}, "mediumtext": {},
	"middleint": {}, "minute_microsecond": {}, "minute_second": {}, "mod": {},
	"modifies": {}, "natural": {}, "not": {}, "no_write_to_binlog": {}, "nth_value": {},
	"ntile": {}, "null": {}, "numeric": {}, "of": {}, "on": {}, "optimize": {},
	"optimizer_costs": {}, "option": {}, "optionally": {}, "or": {}, "order": {},
	"out": {}, "outer": {}, "outfile": {}, "over": {}, "partition": {},
	"percent_rank": {}, "precision": {}, "primary": {}, "procedure": {}, "purge": {},
	"range": {}, "rank": {}, "read": {}, "reads": {}, "read_write": {}, "real": {},
	"recursive": {}, "references": {}, "regexp": {}, "release": {}, "rename": {},
	"repeat": {}, "replace": {}, "require": {}, "resignal": {}, "restrict": {},
	"return": {}, "revoke": {}, "right": {}, "rlike": {}, "row": {}, "rows": {},
	"row_number": {}, "schema": {}, "schemas": {}, "second_microsecond": {},
	"select": {}, "sensitive": {}, "separator": {}, "set": {}, "show": {}, "signal": {},
	"smallint": {}, "spatial": {}, "specific": {}, "sql": {}, "sqlexception": {},
	"sqlstate": {}, "sqlwarning": {}, "sql_big_result": {}, "sql_calc_found_rows": {},
	"sql_small_result": {}, "ssl": {}, "starting": {}, "stored": {}, "straight_join": {},
	"system": {}, "table": {}, "terminated": {}, "then": {}, "tinyblob": {},
	"tinyint": {}, "tinytext": {}, "to": {}, "trailing": {}, "trigger": {}, "true": {},
	"undo": {}, "union": {}, "unique": {}, "unlock": {}, "unsigned": {}, "update": {},
	"usage": {}, "use": {}, "using": {}, "utc_date": {}, "utc_time": {},
	"utc_timestamp": {}, "values": {}, "varbinary": {}, "varchar": {},
	"varcharacter": {}, "varying": {}, "virtual": {}, "when": {}, "where": {},
	"while": {}, "window": {}, "with": {}, "write": {}, "xor": {}, "year_month": {},
	"zerofill": {},
}

type UpdateVal struct {
	exprImpl
}

func (node *UpdateVal) Format(ctx *FmtCtx) {}

// Accept implements NodeChecker interface
func (node *UpdateVal) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	return v.Exit(node)
}

type TypeExpr interface {
	Expr
}

/*
Variable Expression Used in Set Statement,
Load Data statement, Show statement,etc.
Variable types:
User-Defined Variable
Local-Variable: DECLARE statement
System Variable: Global System Variable, Session System Variable
*/

type VarExpr struct {
	exprImpl
	Name   string
	System bool
	Global bool
	Expr   Expr
}

// incomplete
func (node *VarExpr) Format(ctx *FmtCtx) {
	if node.Name != "" {
		ctx.WriteByte('@')
		if node.System {
			ctx.WriteByte('@')
			if node.Global {
				ctx.WriteString("global.")
			}
			ctx.WriteString(node.Name)
		} else {
			ctx.WriteIdentifier(Identifier(node.Name))
		}
	}
}

// Accept implements NodeChecker Accept interface.
func (node *VarExpr) Accept(v Visitor) (Expr, bool) {
	panic("unimplement VarExpr Accept")
}

func NewVarExpr(n string, s bool, g bool, e Expr) *VarExpr {
	return &VarExpr{
		Name:   n,
		System: s,
		Global: g,
		Expr:   e,
	}
}

// select a from t1 where a > ?
type ParamExpr struct {
	exprImpl
	Offset int
}

func (node *ParamExpr) Format(ctx *FmtCtx) {
	if ctx.parameterCount != nil {
		*ctx.parameterCount = max(*ctx.parameterCount, node.Offset)
	}
	ctx.WriteByte('?')
	if ctx.paramExprOffset {
		ctx.WriteString(strconv.Itoa(node.Offset))
	}
}

// Accept implements NodeChecker Accept interface.
func (node *ParamExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	return v.Exit(newNode)
}

func NewParamExpr(offset int) *ParamExpr {
	return &ParamExpr{
		Offset: offset,
	}
}

type MaxValue struct {
	exprImpl
}

func (node *MaxValue) Format(ctx *FmtCtx) {
	ctx.WriteString("MAXVALUE")
}

func NewMaxValue() *MaxValue {
	return &MaxValue{}
}

// Accept implements NodeChecker interface
func (node *MaxValue) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	return v.Exit(node)
}

// SampleExpr for sample(exprList, N rows / R percent)
type SampleExpr struct {
	// rows or percent.
	typ sampleType
	// sample level.
	level sampleLevel

	// N or K
	n int
	k float64

	// sample by '*'
	isStar bool
	// sample by columns.
	columns Exprs
}

func (s SampleExpr) String() string {
	return "sample"
}

func (s SampleExpr) Format(ctx *FmtCtx) {
	ctx.WriteString("sample(")
	if s.isStar {
		ctx.WriteByte('*')
	} else {
		s.columns.Format(ctx)
	}
	ctx.WriteString(", ")
	if s.typ == SampleRows {
		ctx.WriteString(fmt.Sprintf("%d rows", s.n))
		if s.level == SampleUsingRow {
			ctx.WriteString(", 'row'")
		}
	} else {
		ctx.WriteString(fmt.Sprintf("%.1f percent", s.k))
	}
	ctx.WriteByte(')')
}

func (s *SampleExpr) Accept(v Visitor) (node Expr, ok bool) {
	newNode, skipChildren := v.Enter(s)
	if skipChildren {
		return v.Exit(newNode)
	}
	s = newNode.(*SampleExpr)
	for i, column := range s.columns {
		if column == nil {
			continue
		}
		newColumn, ok := column.Accept(v)
		if !ok {
			return s, false
		}
		s.columns[i] = newColumn
	}
	return v.Exit(s)
}

func (s SampleExpr) Valid() error {
	if s.typ == SampleRows {
		if s.n < 1 || s.n > 11_000 {
			return moerr.NewSyntaxErrorNoCtx("sample(expr list, N rows) requires N between 1 and 11000.")
		}
		return nil
	} else {
		if s.k < 0 || s.k > 100 {
			return moerr.NewSyntaxErrorNoCtx("sample(expr list, K percent) requires K between 0.00 and 100.00")
		}
		return nil
	}
}

func (s SampleExpr) GetColumns() (columns Exprs, isStar bool) {
	return s.columns, s.isStar
}

// SetColumns changes the sampled expressions while preserving the sampling
// mode and limit.  It is used by view-definition rewriting to replace
// SAMPLE(*) with the columns visible when the view is created.
func (s *SampleExpr) SetColumns(columns Exprs, isStar bool) {
	if s == nil {
		return
	}
	s.columns = columns
	s.isStar = isStar
}

func (s SampleExpr) GetSampleDetail() (isSampleRows bool, usingRow bool, n int32, k float64) {
	return s.typ == SampleRows, s.level == SampleUsingRow, int32(s.n), s.k
}

type sampleType int
type sampleLevel int

const (
	SampleRows    sampleType = 0
	SamplePercent sampleType = 1

	SampleUsingBlock sampleLevel = 0
	SampleUsingRow   sampleLevel = 1
)

func NewSampleRowsFuncExpression(number int, isStar bool, columns Exprs, sampleUnit string) (*SampleExpr, error) {
	e := &SampleExpr{
		typ:     SampleRows,
		n:       number,
		k:       0,
		isStar:  isStar,
		columns: columns,
	}
	if len(sampleUnit) == 5 && strings.ToLower(sampleUnit) == "block" {
		e.level = SampleUsingBlock
		return e, nil
	}
	if len(sampleUnit) == 3 && strings.ToLower(sampleUnit) == "row" {
		e.level = SampleUsingRow
		return e, nil
	}
	return e, moerr.NewInternalErrorNoCtx("sample(expr, N rows, unit) only support unit 'block' or 'row'")
}

func NewSamplePercentFuncExpression1(percent int64, isStar bool, columns Exprs) (*SampleExpr, error) {
	return &SampleExpr{
		typ:     SamplePercent,
		n:       0,
		k:       float64(percent),
		isStar:  isStar,
		columns: columns,
	}, nil
}

func NewSamplePercentFuncExpression2(percent float64, isStar bool, columns Exprs) (*SampleExpr, error) {
	if nan := math.IsNaN(percent); nan {
		return nil, moerr.NewSyntaxErrorNoCtx("sample(expr, K percent) requires K between 0.00 and 100.00")
	}
	k, _ := strconv.ParseFloat(fmt.Sprintf("%.2f", percent), 64)

	return &SampleExpr{
		typ:     SamplePercent,
		n:       0,
		k:       k,
		isStar:  isStar,
		columns: columns,
	}, nil
}

type FullTextSearchType int

const (
	FULLTEXT_DEFAULT FullTextSearchType = iota
	FULLTEXT_NL
	FULLTEXT_NL_QUERY_EXPANSION
	FULLTEXT_BOOLEAN
	FULLTEXT_QUERY_EXPANSION
	// FULLTEXT_BM25 — IN BM25 MODE: ranked bag-of-words retrieval on a fulltext2
	// index (each token an OR term, no positional phrase), so it works on a
	// POSITION_FREE index. Distinct from FullTextMatchExpr.IsBm25 (the BM25() verb
	// of the standalone bm25 index).
	FULLTEXT_BM25
)

type FullTextMatchExpr struct {
	exprImpl
	// columns.
	KeyParts []*KeyPart

	// pattern
	Pattern Expr

	Mode FullTextSearchType
}

func (node *FullTextSearchType) ToString() string {
	switch *node {
	case FULLTEXT_DEFAULT:
		return ""
	case FULLTEXT_NL:
		return "IN NATURAL LANGUAGE MODE"
	case FULLTEXT_NL_QUERY_EXPANSION:
		return "IN NATURAL LANGUAGE MODE WITH QUERY EXPANSION"
	case FULLTEXT_BOOLEAN:
		return "IN BOOLEAN MODE"
	case FULLTEXT_QUERY_EXPANSION:
		return "WITH QUERY EXPANSION"
	case FULLTEXT_BM25:
		return "IN BM25 MODE"

	default:
		return "Unknown FullSearchType"
	}
}

// Accept implements NodeChecker Accept interface.
func (node *FullTextMatchExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	node = newNode.(*FullTextMatchExpr)

	// MATCH stores its column expressions in KeyPart rather than Expr fields, so
	// they must be traversed explicitly for generic AST rewrites.
	for _, keyPart := range node.KeyParts {
		if keyPart.ColName != nil {
			tmpNode, ok := keyPart.ColName.Accept(v)
			if !ok {
				return node, false
			}
			keyPart.ColName = tmpNode.(*UnresolvedName)
		}
		if keyPart.Expr != nil {
			tmpNode, ok := keyPart.Expr.Accept(v)
			if !ok {
				return node, false
			}
			keyPart.Expr = tmpNode
		}
	}

	tmpNode, ok := node.Pattern.Accept(v)
	if !ok {
		return node, false
	}
	node.Pattern = tmpNode
	return v.Exit(node)
}

func (node *FullTextMatchExpr) Valid() error {
	if len(node.KeyParts) == 0 {
		return moerr.NewSyntaxErrorNoCtx("MATCH(expr list) expression list is empty.")
	}
	if node.Pattern == nil {
		return moerr.NewSyntaxErrorNoCtx("AGAINST('pattern') pattern is empty.")
	}
	if val, ok := node.Pattern.(*NumVal); ok && val.ValType == P_char && len(val.String()) == 0 {
		return moerr.NewSyntaxErrorNoCtx("AGAINST('pattern') pattern is empty.")
	}
	return nil
}

func NewFullTextMatchFuncExpression(columns []*KeyPart, pattern Expr, mode FullTextSearchType) (*FullTextMatchExpr, error) {

	e := &FullTextMatchExpr{KeyParts: columns, Pattern: pattern, Mode: mode}
	if err := e.Valid(); err != nil {
		return nil, err
	}
	return e, nil
}

func (node *FullTextMatchExpr) Format(ctx *FmtCtx) {
	ctx.WriteString("MATCH (")
	for i, k := range node.KeyParts {
		if i > 0 {
			ctx.WriteString(", ")
		}
		k.Format(ctx)
	}
	ctx.WriteString(") ")
	ctx.WriteString("AGAINST (")
	// Post-#24796 the pattern is an Expr: a *NumVal (search_pattern: STRING) for a
	// literal, a *ParamExpr (VALUE_ARG) for a prepared '?', or an
	// *UnresolvedName for a stored-procedure variable. For the string case
	// (the common one) emit it as a single-quoted, escaped SQL string literal
	// UNCONDITIONALLY — do NOT route it through NumVal.Format / ctx.WriteValue, which
	// only quotes when the FmtCtx opts in (quoteString/singleQuoteString). The default
	// tree.String() path does not opt in, so a bare pattern produced invalid SQL that
	// failed to re-parse (CREATE TABLE AS SELECT, view expansion, or any other
	// re-serialization) — #24823. Unconditional quoting is correct precisely because a
	// string pattern is never a number/null/bool: bare output is never valid SQL here.
	if val, ok := node.Pattern.(*NumVal); ok && val.ValType == P_char {
		// origString holds the already-unescaped literal (NewNumVal($1,$1,...)).
		pat := val.String()
		ctx.WriteString("'")
		if ctx.NoBackslashEscape() {
			// Under NO_BACKSLASH_ESCAPES a backslash is a literal char and only '' escapes
			// a quote. pat is the already-unescaped value, so routing it through
			// FormatString (which escapes '\' -> '\\') would double the backslashes on
			// every parse->format cycle. Emit it verbatim, quote-doubled only, to keep the
			// format->parse contract idempotent under that mode (#24823 follow-up).
			ctx.WriteString(strings.ReplaceAll(pat, "'", "''"))
		} else {
			ctx.WriteString(strings.ReplaceAll(FormatString(pat), "'", "''"))
		}
		ctx.WriteString("'")
	} else {
		// A non-string pattern (e.g. a prepared-statement '?' param, #24796) delegates
		// to its own Format.
		node.Pattern.Format(ctx)
	}

	if node.Mode != FULLTEXT_DEFAULT {
		ctx.WriteString(" ")
		ctx.WriteString(node.Mode.ToString())
	}
	ctx.WriteString(")")
}

// NameConstHeading returns the result name assigned by NAME_CONST, independently
// of the value's SQL rendering. Callers handle an explicit projection alias first.
func NameConstHeading(expr Expr) (string, bool) {
	for {
		paren, ok := expr.(*ParenExpr)
		if !ok {
			break
		}
		expr = paren.Expr
	}
	fn, ok := expr.(*FuncExpr)
	if !ok || fn.FuncName == nil || !strings.EqualFold(fn.FuncName.Origin(), "name_const") || len(fn.Exprs) != 2 {
		return "", false
	}

	nameExpr := fn.Exprs[0]
	for {
		paren, ok := nameExpr.(*ParenExpr)
		if !ok {
			break
		}
		nameExpr = paren.Expr
	}

	name, ok := nameExpr.(*NumVal)
	if !ok || (name.ValType == P_null || name.ValType == P_nulltext || name.ValType == P_star) {
		return "", false
	}
	return name.String(), true
}

// viewNameConstValue is intentionally restricted to the literal form whose
// normal rendering needs a cast. It does not make invalid NAME_CONST arguments
// valid, and ordinary SQL formatting keeps the function call unchanged.
func viewNameConstValue(expr Expr) (Expr, bool) {
	for {
		paren, ok := expr.(*ParenExpr)
		if !ok {
			break
		}
		expr = paren.Expr
	}
	fn, ok := expr.(*FuncExpr)
	if !ok || fn.Type != FUNC_TYPE_DEFAULT || fn.WindowSpec != nil || len(fn.OrderBy) != 0 || fn.WithinGroup || fn.IsGeneric {
		return nil, false
	}
	if _, ok := NameConstHeading(fn); !ok {
		return nil, false
	}
	value := fn.Exprs[1]
	for {
		switch node := value.(type) {
		case *ParenExpr:
			value = node.Expr
		case *CollateExpr:
			value = node.Expr
		case *NumVal:
			return fn.Exprs[1], node.ValType == P_char && strings.Contains(node.origString, "\\")
		default:
			return nil, false
		}
	}
}

// CollectOuterSubqueries appends the subqueries in expression order, without
// visiting the SELECT inside a subquery.
func CollectOuterSubqueries(expr Expr, subqueries *[]*Subquery) {
	if expr == nil {
		return
	}
	switch current := expr.(type) {
	case *Subquery:
		*subqueries = append(*subqueries, current)
	case *ComparisonExpr:
		CollectOuterSubqueries(current.Left, subqueries)
		CollectOuterSubqueries(current.Right, subqueries)
	case *AndExpr:
		CollectOuterSubqueries(current.Left, subqueries)
		CollectOuterSubqueries(current.Right, subqueries)
	case *OrExpr:
		CollectOuterSubqueries(current.Left, subqueries)
		CollectOuterSubqueries(current.Right, subqueries)
	case *XorExpr:
		CollectOuterSubqueries(current.Left, subqueries)
		CollectOuterSubqueries(current.Right, subqueries)
	case *BinaryExpr:
		CollectOuterSubqueries(current.Left, subqueries)
		CollectOuterSubqueries(current.Right, subqueries)
	case *UnaryExpr:
		CollectOuterSubqueries(current.Expr, subqueries)
	case *NotExpr:
		CollectOuterSubqueries(current.Expr, subqueries)
	case *ParenExpr:
		CollectOuterSubqueries(current.Expr, subqueries)
	case *IsNullExpr:
		CollectOuterSubqueries(current.Expr, subqueries)
	case *IsNotNullExpr:
		CollectOuterSubqueries(current.Expr, subqueries)
	case *IsUnknownExpr:
		CollectOuterSubqueries(current.Expr, subqueries)
	case *IsNotUnknownExpr:
		CollectOuterSubqueries(current.Expr, subqueries)
	case *IsTrueExpr:
		CollectOuterSubqueries(current.Expr, subqueries)
	case *IsNotTrueExpr:
		CollectOuterSubqueries(current.Expr, subqueries)
	case *IsFalseExpr:
		CollectOuterSubqueries(current.Expr, subqueries)
	case *IsNotFalseExpr:
		CollectOuterSubqueries(current.Expr, subqueries)
	case *CastExpr:
		CollectOuterSubqueries(current.Expr, subqueries)
	case *CollateExpr:
		CollectOuterSubqueries(current.Expr, subqueries)
	case *BitCastExpr:
		CollectOuterSubqueries(current.Expr, subqueries)
	case *IntervalExpr:
		CollectOuterSubqueries(current.Expr, subqueries)
	case *SerialExtractExpr:
		CollectOuterSubqueries(current.SerialExpr, subqueries)
		CollectOuterSubqueries(current.IndexExpr, subqueries)
	case *FuncExpr:
		for _, arg := range current.Exprs {
			CollectOuterSubqueries(arg, subqueries)
		}
		for _, order := range current.OrderBy {
			if order != nil {
				CollectOuterSubqueries(order.Expr, subqueries)
			}
		}
		if current.WindowSpec != nil {
			for _, partition := range current.WindowSpec.PartitionBy {
				CollectOuterSubqueries(partition, subqueries)
			}
			for _, order := range current.WindowSpec.OrderBy {
				if order != nil {
					CollectOuterSubqueries(order.Expr, subqueries)
				}
			}
			if frame := current.WindowSpec.Frame; frame != nil {
				if frame.Start != nil {
					CollectOuterSubqueries(frame.Start.Expr, subqueries)
				}
				if frame.End != nil {
					CollectOuterSubqueries(frame.End.Expr, subqueries)
				}
			}
		}
	case *Tuple:
		for _, item := range current.Exprs {
			CollectOuterSubqueries(item, subqueries)
		}
	case *RangeCond:
		CollectOuterSubqueries(current.Left, subqueries)
		CollectOuterSubqueries(current.From, subqueries)
		CollectOuterSubqueries(current.To, subqueries)
	case *CaseExpr:
		CollectOuterSubqueries(current.Expr, subqueries)
		for _, when := range current.Whens {
			CollectOuterSubqueries(when.Cond, subqueries)
			CollectOuterSubqueries(when.Val, subqueries)
		}
		CollectOuterSubqueries(current.Else, subqueries)
	case *ExprList:
		for _, item := range current.Exprs {
			CollectOuterSubqueries(item, subqueries)
		}
	}
}

// ValueOf is f(x).k or f(x).name: one value of a function that returns
// several; or f(x).*, all of them. Exactly one of Index (1-based), Name and
// All is set.
type ValueOf struct {
	exprImpl
	Call  *FuncExpr
	Index int64
	Name  Identifier
	All   bool
}

func NewValueOfIndex(call *FuncExpr, index int64) *ValueOf {
	return &ValueOf{Call: call, Index: index}
}

func NewValueOfName(call *FuncExpr, name Identifier) *ValueOf {
	return &ValueOf{Call: call, Name: name}
}

func NewValueOfAll(call *FuncExpr) *ValueOf {
	return &ValueOf{Call: call, All: true}
}

func (node *ValueOf) Format(ctx *FmtCtx) {
	node.Call.Format(ctx)
	ctx.WriteByte('.')
	if node.All {
		ctx.WriteByte('*')
		return
	}
	if node.Name != "" {
		// A name that is not a plain identifier is quoted, so that `1`
		// stays a name and never reads as position 1: in the text a view
		// stores and in the keys GROUP BY matches expressions by.
		if ctx.quoteIdentifier || !isPlainValueName(string(node.Name)) {
			ctx.WriteByte('`')
			ctx.WriteString(strings.ReplaceAll(string(node.Name), "`", "``"))
			ctx.WriteByte('`')
			return
		}
		ctx.WriteString(string(node.Name))
		return
	}
	ctx.WriteString(strconv.FormatInt(node.Index, 10))
}

// isPlainValueName reports whether name reads back as the same name after
// f(x).: a letter, '_' or '$', then letters, digits, '_' or '$'.
func isPlainValueName(name string) bool {
	for i, c := range name {
		switch {
		case c == '_' || c == '$' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z'):
		case c >= '0' && c <= '9' && i > 0:
		default:
			return false
		}
	}
	return name != ""
}

// Accept implements NodeChecker interface
func (node *ValueOf) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	node = newNode.(*ValueOf)
	call, ok := node.Call.Accept(v)
	if !ok {
		return node, false
	}
	if fn, isCall := call.(*FuncExpr); isCall {
		node.Call = fn
	}
	return v.Exit(node)
}
