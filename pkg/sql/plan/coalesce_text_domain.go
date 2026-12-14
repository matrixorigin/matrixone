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

package plan

import (
	"context"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// MySQL types COALESCE(txt, bin) as binary, yet the value it returns keeps the
// charset of the argument it came from. Character-aware functions applied to
// it (CHAR_LENGTH, LEFT, REVERSE, ...) therefore see text for rows taken from
// a text argument. The value-level charset survives only inside one
// expression: pass-through string functions forward it, while storage, casts
// and materialized derived tables do not.
//
// The executor has no value-level charset. Instead, when a statement contains
// such a mixed-domain COALESCE, the planner distributes the consumer over the
// COALESCE arguments:
//
//	char_length(coalesce(a, b)) =>
//	    case when a is not null then char_length(a) else char_length(b) end
//
// so each branch is evaluated on its own statically typed argument. Plans
// without a mixed-domain COALESCE are not visited.

// textDomainConsumers see the text charset of a value.
var textDomainConsumers = map[string]bool{
	"char_length": true, "character_length": true,
	"left": true, "right": true, "substring": true, "substr": true, "mid": true,
	"reverse": true, "lpad": true, "rpad": true, "insert": true, "ord": true,
}

// textDomainForwarders return their first argument's value with its charset.
var textDomainForwarders = map[string]bool{
	"left": true, "right": true, "substring": true, "substr": true, "mid": true,
	"reverse": true, "insert": true, "repeat": true, "rpad": true, "quote": true,
	"upper": true, "ucase": true, "to_upper": true,
	"lower": true, "lcase": true, "to_lower": true,
	"trim": true, "ltrim": true, "rtrim": true,
}

func funcName(expr *Expr) string {
	if fn := expr.GetF(); fn != nil && fn.Func != nil {
		return strings.ToLower(fn.Func.ObjName)
	}
	return ""
}

// implicitStringSource looks through a binder-inserted conversion of a string
// operand to another string type, such as coalesce's cast(txt AS VARBINARY).
// A conversion of a binary operand (a materialized derived column) is kept: it
// is where MySQL drops the value-level charset.
func implicitStringSource(expr *Expr) *Expr {
	for {
		fn := expr.GetF()
		if !isBinderConversion(expr) {
			return expr
		}
		source := fn.Args[0]
		if source == nil || !isStaticTextString(source) || !types.T(expr.Typ.Id).IsMySQLString() {
			return expr
		}
		expr = source
	}
}

// isBinderConversion reports a cast the binder inserted to align types. A SQL
// CAST, and the explicit overload that declares a binary value, are not.
func isBinderConversion(expr *Expr) bool {
	fn := expr.GetF()
	return fn != nil && funcName(expr) == "cast" && !fn.SyntaxExplicitCast &&
		!isCastOverload(expr, 1) && len(fn.Args) == 2 && fn.Args[0] != nil
}

func isStaticTextString(expr *Expr) bool {
	return types.T(expr.Typ.Id).IsMySQLString() &&
		types.StaticStringDomain(makeTypeByPlan2Expr(expr)) == types.StringDomainText
}

func isStaticBinaryString(expr *Expr) bool {
	return types.T(expr.Typ.Id).IsMySQLString() &&
		types.StaticStringDomain(makeTypeByPlan2Expr(expr)) == types.StringDomainBinary
}

// isMixedDomainCoalesce reports a binary-typed COALESCE that can return a
// text value.
func isMixedDomainCoalesce(expr *Expr) bool {
	for _, arg := range binaryCoalesceArgs(expr) {
		if arg != nil && carriesTextValue(arg) {
			return true
		}
	}
	return false
}

func binaryCoalesceArgs(expr *Expr) []*Expr {
	if funcName(expr) == "coalesce" && isStaticBinaryString(expr) {
		return expr.GetF().Args
	}
	return nil
}

// carriesTextValue reports whether expr's value can have a text charset.
func carriesTextValue(expr *Expr) bool {
	if isStaticTextString(implicitStringSource(expr)) {
		return true
	}
	return reachMixedDomainCoalesce(expr) != nil
}

// reachMixedDomainCoalesce follows the forwarded value argument from expr to a
// mixed-domain COALESCE, or returns nil.
func reachMixedDomainCoalesce(expr *Expr) *Expr {
	for expr != nil {
		if isMixedDomainCoalesce(expr) {
			return expr
		}
		next := forwardedArgument(expr)
		if next == nil {
			return nil
		}
		expr = next
	}
	return nil
}

// forwardedArgument returns the argument whose value (and charset) expr
// returns: the first argument of a forwarding function, or the value of
// NULLIF, which the binder spells case when a = b then null else a end.
func forwardedArgument(expr *Expr) *Expr {
	if index := forwardedArgumentIndex(expr); index >= 0 {
		return expr.GetF().Args[index]
	}
	return nil
}

func forwardedArgumentIndex(expr *Expr) int {
	name := funcName(expr)
	args := expr.GetF().GetArgs()
	if textDomainForwarders[name] && len(args) > 0 {
		return 0
	}
	if name == "case" && len(args) == 3 && isNullLiteralExpr(stripImplicitCasts(args[1])) {
		if cond := args[0]; funcName(cond) == "=" && len(cond.GetF().Args) == 2 &&
			sameValueShape(cond.GetF().Args[0], args[2]) {
			return 2
		}
	}
	return -1
}

// sameValueShape compares two bindings of one SQL expression, ignoring binder
// conversions and type metadata such as nullability.
func sameValueShape(left, right *Expr) bool {
	left, right = stripConversions(left), stripConversions(right)
	if left == nil || right == nil {
		return left == right
	}
	if l, r := left.GetCol(), right.GetCol(); l != nil || r != nil {
		return l != nil && r != nil && l.RelPos == r.RelPos && l.ColPos == r.ColPos
	}
	if l, r := left.GetLit(), right.GetLit(); l != nil || r != nil {
		return l != nil && r != nil && l.String() == r.String()
	}
	lf, rf := left.GetF(), right.GetF()
	if lf == nil || rf == nil || funcName(left) != funcName(right) || len(lf.Args) != len(rf.Args) {
		return exprStructurallyEqual(left, right)
	}
	for i := range lf.Args {
		if lf.Args[i].GetT() != nil && rf.Args[i].GetT() != nil {
			continue
		}
		if !sameValueShape(lf.Args[i], rf.Args[i]) {
			return false
		}
	}
	return true
}

func exprStructurallyEqual(left, right *Expr) bool {
	return left != nil && right != nil && left.String() == right.String()
}

// preserveProjectedTextHexWidth withdraws the byte-only slice bound before
// an outer expression or CTAS derives its type from HEX. A scalar subquery
// or transparent projection can hide a mixed COALESCE behind a reference
// until the later text-domain rewrite.
func (b *baseBinder) preserveProjectedTextHexWidth(expr *Expr) {
	args := expr.GetF().GetArgs()
	if !b.builder.mixedDomainCoalesce || len(args) != 1 || args[0].Typ.Id != int32(types.T_blob) {
		return
	}
	bounded, narrowed := boundedBinaryBlobSliceType(args[0])
	if !narrowed || bounded.Width == 0 {
		return
	}
	source := args[0].GetF().Args[0]
	if !b.projectedMixedCoalesce(source, make(map[projectedCoalesceRef]bool), make(map[projectedCoalesceRef]bool)) {
		return
	}
	// With a BLOB source the slice bound above comes from the requested
	// length. On text rows that length counts characters, so ask HEX for
	// the capacity of that many UTF-8 characters, not that many bytes.
	textSlice := types.NewWithCharset(types.T_varchar, bounded.Width, 0, types.CharsetUTF8)
	resolved, ok := function.GetFunctionByNameWithoutError("hex", []types.Type{textSlice})
	if ok {
		typ := resolved.GetReturnType()
		if typ.Oid == types.T_text {
			// A wide text slice can produce more than a plain TEXT can store.
			typ.Width = types.MaxLongTextLen
		}
		expr.Typ.Id, expr.Typ.Width = int32(typ.Oid), typ.Width
	}
}

// A scalar subquery's row-selection boundary is transparent, unlike the
// same projection reached as a derived-table column.
type projectedCoalesceRef struct {
	nodeID, pos int32
	scalar      bool
}

// projectedMixedCoalesce looks through the same forwarding functions and
// COALESCE result arms as the rewrite, plus the projections that can expose
// those values after binding. A declaration or explicit cast ends a branch.
func (b *baseBinder) projectedMixedCoalesce(
	source *Expr, visiting, memo map[projectedCoalesceRef]bool,
) bool {
	for next := forwardedArgument(source); next != nil; next = forwardedArgument(source) {
		source = next
	}
	if arms := binaryCoalesceArgs(source); len(arms) != 0 {
		// Scalar subqueries become column references before distribution.
		// Their projected values are checked separately when tracing the arms.
		if containsVolatileFunctionWithScalarRefs(source, false, true) {
			return false
		}
		for _, arm := range arms {
			if arm != nil && (isStaticTextString(implicitStringSource(arm)) || b.projectedMixedCoalesce(arm, visiting, memo)) {
				return true
			}
		}
		return false
	}

	var nodeID, pos int32
	if col := source.GetCol(); col != nil {
		var ok bool
		nodeID, ok = b.builder.tag2NodeID[col.RelPos]
		if !ok {
			return false
		}
		pos = col.ColPos
	} else if sub := source.GetSub(); sub != nil && sub.Typ == plan.SubqueryRef_SCALAR {
		nodeID = sub.NodeId
	} else {
		return false
	}
	if nodeID < 0 || int(nodeID) >= len(b.builder.qry.Nodes) || pos < 0 {
		return false
	}
	node := b.builder.qry.Nodes[nodeID]
	if node == nil || node.NodeType != plan.Node_PROJECT || int(pos) >= len(node.ProjectList) {
		return false
	}
	key := projectedCoalesceRef{nodeID: nodeID, pos: pos, scalar: source.GetSub() != nil}
	if result, ok := memo[key]; ok {
		return result
	}
	if visiting[key] {
		return false
	}
	visiting[key] = true
	defer delete(visiting, key)
	result := !b.stringSourceHasDeclarationBoundary(source, nil, nil) &&
		b.projectedMixedCoalesce(node.ProjectList[pos], visiting, memo)
	memo[key] = result
	return result
}

// textDomainRewriter distributes consumers of mixed-domain COALESCE values.
// A consumer may reach the COALESCE inside its own expression, or through a
// column of a Project below it (a derived table or flattened scalar
// subquery). In the latter case the Project gains one text-typed column, the
// value restricted to rows whose selected argument was text.
type textDomainRewriter struct {
	ctx      context.Context
	projects map[int32]*Node
	textCols map[[2]int32]*Expr
}

// distributeTextDomain rewrites every consumer of a mixed-domain COALESCE in
// expr. Expressions with volatile COALESCE arguments are left unchanged, since
// distribution evaluates an argument in both its test and its branch.
func (r *textDomainRewriter) distributeTextDomain(expr *Expr) (*Expr, error) {
	if expr == nil {
		return nil, nil
	}
	if textDomainConsumers[funcName(expr)] && len(expr.GetF().Args) > 0 {
		if target := reachMixedDomainCoalesce(expr.GetF().Args[0]); target != nil {
			if !containsVolatileFunction(target) {
				return r.distributeOverCoalesce(expr, target)
			}
		} else if column := reachColumn(expr.GetF().Args[0]); column != nil {
			if text, err := r.textColumn(column.GetCol(), 0); err != nil {
				return nil, err
			} else if text != nil {
				return r.distributeOverTextColumn(expr, column, text)
			}
		}
	}
	fn := expr.GetF()
	if fn == nil {
		return expr, nil
	}
	var args []*Expr
	for i, arg := range fn.Args {
		rewritten, err := r.distributeTextDomain(arg)
		if err != nil {
			return nil, err
		}
		if rewritten != arg {
			if args == nil {
				args = append([]*Expr(nil), fn.Args...)
			}
			args[i] = rewritten
		}
	}
	if args == nil {
		return expr, nil
	}
	copy := *expr
	copyFn := *fn
	copyFn.Args = args
	copy.Expr = &plan.Expr_F{F: &copyFn}
	return &copy, nil
}

// reachColumn follows forwarded arguments from expr to a column reference.
func reachColumn(expr *Expr) *Expr {
	for expr != nil {
		if expr.GetCol() != nil {
			return expr
		}
		expr = forwardedArgument(expr)
	}
	return nil
}

// preserveMaterializedBlobOutputs records the declaration on the producing
// projection. Inlining that projection must not expose a mixed COALESCE to
// consumers outside the query block.
func (builder *QueryBuilder) preserveMaterializedBlobOutputs(node *Node, scope *BindContext) error {
	if !builder.mixedDomainCoalesce || node.NodeType != plan.Node_PROJECT ||
		!builder.queryBlockOwnsStringDeclaration(node, scope) {
		return nil
	}
	for i, value := range node.ProjectList {
		if value.Typ.Id != int32(types.T_blob) ||
			(reachMixedDomainCoalesce(value) == nil && reachColumn(value) == nil) {
			continue
		}
		declared, err := appendCastBeforeExpr(builder.GetContext(), value, value.Typ)
		if err != nil {
			return err
		}
		declared.Typ = value.Typ
		node.ProjectList[i] = declared
	}
	return nil
}

// distributeOverCoalesce rewrites consumer(..coalesce(a1..an)..) as
// case when a1 is not null then consumer(..a1..) ... else consumer(..an..) end.
// A text argument replaces the COALESCE without its binary conversion, so the
// consumer is rebound on the text value.
func (r *textDomainRewriter) distributeOverCoalesce(consumer, target *Expr) (*Expr, error) {
	coalesceArgs := target.GetF().Args
	caseArgs := make([]*Expr, 0, 2*len(coalesceArgs)-1)
	for i, arg := range coalesceArgs {
		value := implicitStringSource(arg)
		if !isStaticTextString(value) {
			value = arg
		}
		branch, err := substituteForwardedValue(r.ctx, consumer, target, value)
		if err != nil {
			return nil, err
		}
		if branch, err = r.distributeTextDomain(branch); err != nil {
			return nil, err
		}
		if i == len(coalesceArgs)-1 {
			caseArgs = append(caseArgs, branch)
			break
		}
		test, err := BindFuncExprImplByPlanExpr(r.ctx, "isnotnull", []*Expr{DeepCopyExpr(arg)})
		if err != nil {
			return nil, err
		}
		caseArgs = append(caseArgs, test, branch)
	}
	return bindDistributedCase(r.ctx, consumer, caseArgs)
}

// distributeOverTextColumn rewrites consumer(..x..) as
// case when xt is not null then consumer(..xt..) else consumer(..x..) end,
// where xt is x restricted to rows whose selected value is text.
func (r *textDomainRewriter) distributeOverTextColumn(consumer, column, text *Expr) (*Expr, error) {
	branch, err := substituteForwardedValue(r.ctx, consumer, column, text)
	if err != nil {
		return nil, err
	}
	test, err := BindFuncExprImplByPlanExpr(r.ctx, "isnotnull", []*Expr{DeepCopyExpr(text)})
	if err != nil {
		return nil, err
	}
	return bindDistributedCase(r.ctx, consumer, []*Expr{test, branch, DeepCopyExpr(consumer)})
}

func bindDistributedCase(ctx context.Context, consumer *Expr, caseArgs []*Expr) (*Expr, error) {
	if types.T(consumer.Typ.Id) == types.T_blob {
		// CASE can resolve mixed text and BLOB as VARCHAR. Restore the
		// consumer's BLOB type on each result arm after domain-specific evaluation.
		for i, arm := range caseArgs {
			if (i%2 == 0 && i != len(caseArgs)-1) || arm.Typ.Id == consumer.Typ.Id {
				continue
			}
			cast, err := appendCastBeforeExpr(ctx, arm, consumer.Typ)
			if err != nil {
				return nil, err
			}
			caseArgs[i] = cast
		}
	}
	result, err := BindFuncExprImplByPlanExpr(ctx, "case", caseArgs)
	if err != nil {
		return nil, err
	}
	if result.Typ.Id != consumer.Typ.Id {
		return consumer, nil
	}
	result.Typ = consumer.Typ
	return result, nil
}

// textColumn returns a reference to the text-restricted value of column,
// adding it to the defining Project on first use, or nil when the column
// cannot carry a text value.
func (r *textDomainRewriter) textColumn(col *plan.ColRef, depth int) (*Expr, error) {
	if col == nil || depth > 8 {
		return nil, nil
	}
	key := [2]int32{col.RelPos, col.ColPos}
	if text, ok := r.textCols[key]; ok {
		return text, nil
	}
	r.textCols[key] = nil
	node := r.projects[col.RelPos]
	if node == nil || col.ColPos < 0 || int(col.ColPos) >= len(node.ProjectList) {
		return nil, nil
	}
	definition := node.ProjectList[col.ColPos]
	var text *Expr
	if inner := definition.GetCol(); inner != nil {
		deeper, err := r.textColumn(inner, depth+1)
		if err != nil || deeper == nil {
			return nil, err
		}
		text = deeper
	} else {
		target := reachMixedDomainCoalesce(definition)
		if target == nil || containsVolatileFunction(target) {
			return nil, nil
		}
		restricted, err := textOnlyCoalesce(r.ctx, target)
		if err != nil {
			return nil, err
		}
		if text, err = substituteForwardedValue(r.ctx, definition, target, restricted); err != nil {
			return nil, err
		}
		if !isStaticTextString(text) {
			return nil, nil
		}
	}
	node.ProjectList = append(node.ProjectList, text)
	ref := &Expr{
		Typ: text.Typ,
		Expr: &plan.Expr_Col{Col: &plan.ColRef{
			RelPos: col.RelPos,
			ColPos: int32(len(node.ProjectList) - 1),
			Name:   col.Name + "_text",
		}},
	}
	r.textCols[key] = ref
	return ref, nil
}

// textOnlyCoalesce is the COALESCE's value when its selected argument is text
// and NULL otherwise:
// case when a1 is not null then t1 ... else tn end, ti = ai or NULL.
func textOnlyCoalesce(ctx context.Context, target *Expr) (*Expr, error) {
	args := target.GetF().Args
	caseArgs := make([]*Expr, 0, 2*len(args)-1)
	for i, arg := range args {
		value := implicitStringSource(arg)
		if isStaticTextString(value) {
			value = DeepCopyExpr(value)
		} else {
			value = makePlan2NullConstExprWithType()
		}
		if i == len(args)-1 {
			caseArgs = append(caseArgs, value)
			break
		}
		test, err := BindFuncExprImplByPlanExpr(ctx, "isnotnull", []*Expr{DeepCopyExpr(arg)})
		if err != nil {
			return nil, err
		}
		caseArgs = append(caseArgs, test, value)
	}
	return BindFuncExprImplByPlanExpr(ctx, "case", caseArgs)
}

// substituteForwardedValue rebinds only the path that supplied target. Other
// operands, including NULLIF's comparison, retain their original binding.
func substituteForwardedValue(ctx context.Context, expr, target, value *Expr) (*Expr, error) {
	if expr == target {
		return DeepCopyExpr(value), nil
	}
	index := 0
	if !textDomainConsumers[funcName(expr)] {
		index = forwardedArgumentIndex(expr)
	}
	if index < 0 {
		return DeepCopyExpr(expr), nil
	}
	fn := expr.GetF()
	input := fn.Args[index]
	rewritten, err := substituteForwardedValue(ctx, input, target, value)
	if err != nil {
		return nil, err
	}
	functionID, _ := function.DecodeOverloadID(fn.Func.Obj)
	if (functionID == function.UPPER || functionID == function.LOWER) && isStaticBinaryString(input) {
		// Binary case conversion preserves bytes and NULLs. Keep that behavior
		// while forwarding the selected branch's domain to the outer consumer.
		return rewritten, nil
	}
	args := make([]*Expr, len(fn.Args))
	for i, arg := range fn.Args {
		if i == index {
			args[i] = rewritten
		} else {
			args[i] = DeepCopyExpr(arg)
		}
	}
	if index == 2 {
		// NULLIF's NULL arm takes its type from the rebound result arm.
		args[1] = stripImplicitCasts(args[1])
	}
	return BindFuncExprImplByPlanExpr(ctx, fn.Func.ObjName, args)
}

// stripConversions removes every cast that is not SQL CAST syntax, for
// comparing two bindings of one expression.
func stripConversions(expr *Expr) *Expr {
	for expr != nil {
		fn := expr.GetF()
		if fn == nil || funcName(expr) != "cast" || fn.SyntaxExplicitCast || len(fn.Args) == 0 {
			return expr
		}
		expr = fn.Args[0]
	}
	return expr
}

// stripImplicitCasts removes binder conversions from expr.
func stripImplicitCasts(expr *Expr) *Expr {
	for expr != nil {
		fn := expr.GetF()
		if !isBinderConversion(expr) {
			return expr
		}
		expr = fn.Args[0]
	}
	return expr
}

// distributeTextDomainInQuery applies the rewrite to the expressions of every
// node. It runs only for statements that bound a mixed-domain COALESCE.
func (builder *QueryBuilder) distributeTextDomainInQuery() error {
	if !builder.mixedDomainCoalesce {
		return nil
	}
	r := &textDomainRewriter{
		ctx:      builder.GetContext(),
		projects: make(map[int32]*Node),
		textCols: make(map[[2]int32]*Expr),
	}
	positional := make(map[int32]bool)
	for _, node := range builder.qry.Nodes {
		if node == nil {
			continue
		}
		switch node.NodeType {
		case plan.Node_UNION, plan.Node_UNION_ALL, plan.Node_INTERSECT, plan.Node_INTERSECT_ALL,
			plan.Node_MINUS, plan.Node_MINUS_ALL:
			// Set operations read their children's columns by position.
			for _, child := range node.Children {
				positional[child] = true
			}
		}
	}
	for _, node := range builder.qry.Nodes {
		if node != nil && node.NodeType == plan.Node_PROJECT && len(node.BindingTags) > 0 &&
			!positional[node.NodeId] {
			r.projects[node.BindingTags[0]] = node
		}
	}
	rewrite := func(list []*Expr) error {
		for i, expr := range list {
			rewritten, err := r.distributeTextDomain(expr)
			if err != nil {
				return err
			}
			list[i] = rewritten
		}
		return nil
	}
	for _, node := range builder.qry.Nodes {
		if node == nil {
			continue
		}
		for _, list := range [][]*Expr{node.ProjectList, node.FilterList, node.OnList, node.AggList, node.GroupBy} {
			if err := rewrite(list); err != nil {
				return err
			}
		}
		for _, spec := range node.OrderBy {
			if spec == nil {
				continue
			}
			rewritten, err := r.distributeTextDomain(spec.Expr)
			if err != nil {
				return err
			}
			spec.Expr = rewritten
		}
	}
	return nil
}
