// Copyright 2021 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"
	"encoding/hex"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type queryPublicationResolver interface {
	ResolveQueryPublicationSource(*SubscriptionMeta, string, *Snapshot) (*ObjectRef, *TableDef, error)
}

type queryPublicationPrepareParamsKey struct{}

type queryPublicationPrepareParams struct {
	proc  *process.Process
	proof *queryPublicationParamProof
}

type queryPublicationParamCast struct {
	ordinal int
	target  types.T
}

type queryPublicationParamProof struct {
	allowed map[queryPublicationParamCast]struct{} // nil admits all eligible casts
	used    map[queryPublicationParamCast]struct{}
	scratch []queryPublicationParamCast
}

// WithQueryPublicationPrepareParams exposes only the arguments for the current
// EXECUTE while a QUERY publication is rebound.
func WithQueryPublicationPrepareParams(ctx context.Context, proc *process.Process) context.Context {
	return context.WithValue(ctx, queryPublicationPrepareParamsKey{}, &queryPublicationPrepareParams{proc: proc})
}

type queryPublicationBoundary struct {
	total              bool
	keepForJoinRewrite bool
}

type queryPublicationBinding struct {
	meta                *SubscriptionMeta
	snapshot            *Snapshot
	ref                 uint32
	newDefinition       bool
	lowerCaseTableNames int64
	sqlMode             string
	divPrecision        int32
	tables              map[string]*pubsub.QueryPublicationSource
	scans               map[int32]*pb.Node
	rawDefs             map[int32]*TableDef
	selectList          tree.SelectExprs
	nullExtended        map[int32]bool
	integerArithmetic   map[*Expr]queryPublicationIntegerDomain
}

type queryPublicationSelectIssue struct {
	feature string
	clause  string
}

func ValidateQueryPublicationSelect(stmt *tree.Select) bool {
	return firstQueryPublicationSelectIssue(stmt).feature == ""
}

// Walk clauses in SQL order and report the first rejected construct. For
// supported expressions, visit operands in order and report the rejected child.
func firstQueryPublicationSelectIssue(stmt *tree.Select) queryPublicationSelectIssue {
	switch {
	case stmt == nil:
		return queryPublicationSelectIssue{feature: "missing SELECT"}
	case stmt.IsPerform:
		return queryPublicationSelectIssue{feature: "PERFORM"}
	case stmt.With != nil:
		return queryPublicationSelectIssue{feature: "WITH"}
	case stmt.RewriteOption != nil:
		return queryPublicationSelectIssue{feature: "query rewrite options"}
	}

	var clause *tree.SelectClause
	switch selectExpr := stmt.Select.(type) {
	case *tree.SelectClause:
		clause = selectExpr
	case *tree.UnionClause:
		return queryPublicationSelectIssue{feature: strings.ToUpper(selectExpr.Type.String())}
	case *tree.ParenSelect:
		return queryPublicationSelectIssue{feature: "parenthesized SELECT"}
	default:
		return queryPublicationSelectIssue{feature: "unsupported SELECT form"}
	}

	switch {
	case clause.Distinct:
		return queryPublicationSelectIssue{"DISTINCT", "SELECT"}
	case clause.Option != 0:
		return queryPublicationSelectIssue{feature: "SELECT modifier"}
	case len(clause.Exprs) == 0:
		return queryPublicationSelectIssue{feature: "empty SELECT list"}
	}

	for _, project := range clause.Exprs {
		if _, star := project.Expr.(tree.UnqualifiedStar); star {
			continue
		}
		if name, ok := project.Expr.(*tree.UnresolvedName); ok && name.Star {
			if name.NumParts > 3 || project.As != nil && !project.As.Empty() {
				return queryPublicationSelectIssue{"qualified wildcard with an alias or too many name parts", "SELECT list"}
			}
			continue
		}
		if feature := firstQueryPublicationExprIssue(project.Expr, false); feature != "" {
			return queryPublicationSelectIssue{feature, "SELECT list"}
		}
	}

	if clause.From == nil || len(clause.From.Tables) == 0 {
		return queryPublicationSelectIssue{feature: "missing FROM source"}
	}
	if len(clause.From.Tables) != 1 {
		return queryPublicationSelectIssue{"comma-separated table sources", "FROM"}
	}
	if issue := firstQueryPublicationTableIssue(clause.From.Tables[0]); issue.feature != "" {
		return issue
	}
	if clause.Where != nil {
		if feature := firstQueryPublicationExprIssue(clause.Where.Expr, true); feature != "" {
			return queryPublicationSelectIssue{feature, "WHERE"}
		}
	}

	switch {
	case clause.GroupBy != nil:
		return queryPublicationSelectIssue{feature: "GROUP BY"}
	case clause.Having != nil:
		return queryPublicationSelectIssue{feature: "HAVING"}
	case len(clause.Windows) != 0:
		return queryPublicationSelectIssue{feature: "WINDOW"}
	case stmt.TimeWindow != nil:
		return queryPublicationSelectIssue{feature: "time window"}
	case len(stmt.OrderBy) != 0:
		return queryPublicationSelectIssue{feature: "ORDER BY"}
	case stmt.Limit != nil:
		return queryPublicationSelectIssue{feature: "LIMIT"}
	case stmt.RankOption != nil:
		return queryPublicationSelectIssue{feature: "rank options"}
	case stmt.Ep != nil:
		return queryPublicationSelectIssue{feature: "INTO"}
	case stmt.SelectLockInfo != nil:
		return queryPublicationSelectIssue{feature: strings.ToUpper(stmt.SelectLockInfo.LockType.String())}
	default:
		return queryPublicationSelectIssue{}
	}
}

func firstQueryPublicationTableIssue(expr tree.TableExpr) queryPublicationSelectIssue {
	switch n := expr.(type) {
	case *tree.TableName:
		switch {
		case n.Catalog() != "":
			return queryPublicationSelectIssue{"catalog-qualified table name", "FROM"}
		case n.AtTsExpr != nil || n.IcebergRef != nil:
			return queryPublicationSelectIssue{"historical table reference", "FROM"}
		}
	case *tree.AliasedTableExpr:
		if issue := firstQueryPublicationTableIssue(n.Expr); issue.feature != "" {
			return issue
		}
		switch {
		case len(n.As.Cols) != 0:
			return queryPublicationSelectIssue{"table alias column list", "FROM"}
		case len(n.IndexHints) != 0:
			return queryPublicationSelectIssue{"index hint", "FROM"}
		}
	case *tree.ParenTableExpr:
		return firstQueryPublicationTableIssue(n.Expr)
	case *tree.JoinTableExpr:
		if issue := firstQueryPublicationTableIssue(n.Left); issue.feature != "" {
			return issue
		}
		if n.Option != "" {
			return queryPublicationSelectIssue{"join option", "FROM"}
		}
		if n.Right == nil && n.Cond == nil {
			return queryPublicationSelectIssue{}
		}
		switch n.JoinType {
		case tree.JOIN_TYPE_INNER, tree.JOIN_TYPE_LEFT, tree.JOIN_TYPE_CROSS:
		default:
			return queryPublicationSelectIssue{n.JoinType + " join", "FROM"}
		}
		if issue := firstQueryPublicationTableIssue(n.Right); issue.feature != "" {
			return issue
		}
		switch condition := n.Cond.(type) {
		case *tree.OnJoinCond:
			if feature := firstQueryPublicationExprIssue(condition.Expr, true); feature != "" {
				return queryPublicationSelectIssue{feature, "JOIN ON"}
			}
		case *tree.UsingJoinCond:
			return queryPublicationSelectIssue{"JOIN USING", "FROM"}
		default:
			return queryPublicationSelectIssue{"join without an ON condition", "FROM"}
		}
	case *tree.Select, *tree.Subquery:
		return queryPublicationSelectIssue{"subquery", "FROM"}
	default:
		return queryPublicationSelectIssue{"unsupported table expression", "FROM"}
	}
	return queryPublicationSelectIssue{}
}

func firstQueryPublicationExprIssue(expr tree.Expr, truth bool) string {
	switch n := expr.(type) {
	case *tree.UnresolvedName:
		switch {
		case n.Star:
			return "wildcard"
		case n.NumParts > 3:
			return "column name with too many parts"
		case n.ExplicitCollation != "":
			return "COLLATE expression"
		}
	case *tree.NumVal:
		if n.ValType == tree.P_star {
			return "wildcard"
		}
		if n.ExplicitCollation != "" {
			return "COLLATE expression"
		}
		// The MySQL binder can fold a bare BIT/HEX literal to BOOL before the
		// bound-plan admission check sees its session-dependent conversion.
		if truth {
			switch n.ValType {
			case tree.P_hexnum, tree.P_bit, tree.P_ScoreBinary, tree.P_ScoreBinaryHexnum:
				return "BIT or hexadecimal literal"
			}
		}
	case *tree.StrVal:
		return ""
	case *tree.ParenExpr:
		if n.ExplicitCollation != "" {
			return "COLLATE expression"
		}
		return firstQueryPublicationExprIssue(n.Expr, truth)
	case *tree.AndExpr:
		return firstQueryPublicationOperandIssue(n.Left, n.Right, true)
	case *tree.OrExpr:
		return firstQueryPublicationOperandIssue(n.Left, n.Right, true)
	case *tree.XorExpr:
		return firstQueryPublicationOperandIssue(n.Left, n.Right, true)
	case *tree.NotExpr:
		return firstQueryPublicationExprIssue(n.Expr, true)
	case *tree.IsNullExpr:
		return firstQueryPublicationExprIssue(n.Expr, false)
	case *tree.IsNotNullExpr:
		return firstQueryPublicationExprIssue(n.Expr, false)
	case *tree.IsTrueExpr:
		return "IS TRUE"
	case *tree.IsNotTrueExpr:
		return "IS NOT TRUE"
	case *tree.IsFalseExpr:
		return "IS FALSE"
	case *tree.IsNotFalseExpr:
		return "IS NOT FALSE"
	case *tree.IsUnknownExpr:
		return "IS UNKNOWN"
	case *tree.IsNotUnknownExpr:
		return "IS NOT UNKNOWN"
	case *tree.UnaryExpr:
		switch n.Op {
		case tree.UNARY_MARK:
			return firstQueryPublicationExprIssue(n.Expr, true)
		case tree.UNARY_PLUS, tree.UNARY_MINUS:
			return firstQueryPublicationExprIssue(n.Expr, false)
		default:
			return n.Op.ToString()
		}
	case *tree.BinaryExpr:
		switch n.Op {
		case tree.PLUS, tree.MINUS, tree.MULTI, tree.DIV, tree.INTEGER_DIV, tree.MOD:
			return firstQueryPublicationOperandIssue(n.Left, n.Right, false)
		default:
			return strings.ToUpper(n.Op.ToString())
		}
	case *tree.ComparisonExpr:
		switch n.Op {
		case tree.EQUAL, tree.LESS_THAN, tree.LESS_THAN_EQUAL, tree.GREAT_THAN,
			tree.GREAT_THAN_EQUAL, tree.NOT_EQUAL, tree.NULL_SAFE_EQUAL:
			if n.Escape != nil {
				return "ESCAPE"
			}
			return firstQueryPublicationOperandIssue(n.Left, n.Right, false)
		default:
			return strings.ToUpper(n.Op.ToString())
		}
	case *tree.FuncExpr:
		if n.FuncName != nil && n.FuncName.Origin() != "" {
			return strings.ToUpper(n.FuncName.Origin())
		}
		if name, ok := n.Func.FunctionReference.(*tree.UnresolvedName); ok && name.ColName() != "" {
			return strings.ToUpper(name.ColName())
		}
		return "function call"
	case *tree.CaseExpr:
		return "CASE"
	case *tree.Subquery:
		return "subquery"
	case *tree.CastExpr, *tree.BitCastExpr:
		return "cast expression"
	case *tree.CollateExpr:
		return "COLLATE expression"
	case *tree.RangeCond:
		return "BETWEEN"
	case *tree.Tuple:
		return "tuple"
	case *tree.ParamExpr:
		return "parameter marker"
	case *tree.VarExpr:
		return "variable reference"
	default:
		return "unsupported expression"
	}
	return ""
}

func firstQueryPublicationOperandIssue(left, right tree.Expr, truth bool) string {
	if feature := firstQueryPublicationExprIssue(left, truth); feature != "" {
		return feature
	}
	return firstQueryPublicationExprIssue(right, truth)
}

// ParseQueryPublicationSelect returns the single frozen SELECT owned by its caller.
func ParseQueryPublicationSelect(ctx context.Context, d *pubsub.QueryPublicationDefinition) (*tree.Select, error) {
	stmts, err := mysql.ParseWithSQLMode(ctx, d.SQL, d.LowerCaseTableNames, mysql.SessionSQLModeForParser(d.SQLMode))
	if err == nil && len(stmts) == 1 {
		if stmt, ok := stmts[0].(*tree.Select); ok && ValidateQueryPublicationSelect(stmt) && !queryPublicationHasStar(stmt) {
			return stmt, nil
		}
	}
	for _, stmt := range stmts {
		stmt.Free()
	}
	return nil, moerr.NewInvalidInput(ctx, "invalid stored query publication SELECT")
}

func BuildQueryPublicationDefinition(ctx CompilerContext, stmt *tree.Select, meta *SubscriptionMeta, lower int64, mode string, divPrecision int32) (*pubsub.QueryPublicationDefinition, error) {
	issue := firstQueryPublicationSelectIssue(stmt)
	if issue.feature != "" {
		if issue.clause == "" {
			return nil, moerr.NewNotSupportedf(ctx.GetContext(), "query publication SELECT contains %s", issue.feature)
		}
		return nil, moerr.NewNotSupportedf(ctx.GetContext(), "query publication SELECT contains %s in %s", issue.feature, issue.clause)
	}
	builder := NewQueryBuilder(pb.Query_SELECT, ctx, false, true)
	_, def, err := builder.bindQueryPublicationSelect(stmt, meta, nil, lower, mode, divPrecision, 0, true)
	if err != nil {
		return nil, err
	}
	if frozen, parseErr := ParseQueryPublicationSelect(ctx.GetContext(), def); parseErr != nil {
		return nil, parseErr
	} else {
		frozen.Free()
	}
	def.Version = pubsub.QueryPublicationVersion
	def.ID = uuid.NewString()
	return def, nil
}

// RebindQueryPublicationDefinition verifies a restored or historical schema
// against the persisted SELECT using the author's parsing settings.
func RebindQueryPublicationDefinition(ctx CompilerContext, stmt *tree.Select, meta *SubscriptionMeta, snapshot *Snapshot, def *pubsub.QueryPublicationDefinition) (*pubsub.QueryPublicationDefinition, error) {
	if !ValidateQueryPublicationSelect(stmt) {
		return nil, moerr.NewNotSupported(ctx.GetContext(), "query publication SELECT")
	}
	builder := NewQueryBuilder(pb.Query_SELECT, ctx, false, true)
	_, actual, err := builder.bindQueryPublicationSelect(stmt, meta, snapshot, def.LowerCaseTableNames, def.SQLMode, def.DivPrecisionIncrement, 0, false)
	return actual, err
}

func (builder *QueryBuilder) bindQueryPublicationSelect(stmt *tree.Select, meta *SubscriptionMeta, snapshot *Snapshot, lower int64, mode string, divPrecision int32, ref uint32, newDefinition bool) (int32, *pubsub.QueryPublicationDefinition, error) {
	binding := &queryPublicationBinding{
		meta: meta, snapshot: snapshot, ref: ref, newDefinition: newDefinition, lowerCaseTableNames: lower, sqlMode: mode, divPrecision: divPrecision,
		tables:       make(map[string]*pubsub.QueryPublicationSource),
		scans:        make(map[int32]*pb.Node),
		rawDefs:      make(map[int32]*TableDef),
		nullExtended: make(map[int32]bool),
	}
	previousBinding, previousForUpdate := builder.queryPublication, builder.isForUpdate
	builder.queryPublication, builder.isForUpdate = binding, false
	previousCompatibility, previousFullGroupByCompat, previousUnsignedSubtraction, previousNoBackslashEscapes :=
		builder.mysqlCompatible, builder.mysqlFullGroupByCompat, builder.noUnsignedSubtraction, builder.noBackslashEscapes
	onlyFullGroupBy := mysql.HasSQLMode(mode, "ONLY_FULL_GROUP_BY")
	builder.mysqlCompatible = !onlyFullGroupBy
	builder.mysqlFullGroupByCompat = onlyFullGroupBy && !mysql.HasMatrixOneNativeSQLMode(mode)
	builder.noUnsignedSubtraction = mysql.HasSQLMode(mode, mysql.SQLModeNoUnsignedSubtraction)
	builder.noBackslashEscapes = mysql.HasSQLMode(mode, "NO_BACKSLASH_ESCAPES")
	defer func() {
		builder.queryPublication, builder.isForUpdate = previousBinding, previousForUpdate
		builder.mysqlCompatible = previousCompatibility
		builder.mysqlFullGroupByCompat = previousFullGroupByCompat
		builder.noUnsignedSubtraction = previousUnsignedSubtraction
		builder.noBackslashEscapes = previousNoBackslashEscapes
	}()
	ctx := NewBindContext(builder, nil)
	ctx.defaultDatabase = meta.DbName
	ctx.cteName = meta.Name
	start := len(builder.qry.Nodes)
	node, err := builder.bindSelect(stmt, ctx, false)
	if err != nil {
		return 0, nil, err
	}

	if !queryPublicationConversionsAreStable(builder.qry.Nodes[start:]) {
		return 0, nil, moerr.NewNotSupported(builder.GetContext(), "session-dependent implicit conversion in a query publication")
	}
	def := &pubsub.QueryPublicationDefinition{LowerCaseTableNames: lower, SQLMode: mode, DivPrecisionIncrement: divPrecision}
	clause := *stmt.Select.(*tree.SelectClause)
	clause.Exprs = binding.selectList
	for i, heading := range ctx.headings {
		clause.Exprs[i].As = tree.NewCStr(heading, lower)
	}
	stable := *stmt
	stable.Select = &clause
	def.SQL = tree.StringWithOpts(&stable, dialect.MYSQL, tree.WithQuoteIdentifier(), tree.WithSingleQuoteString(), tree.WithModeIndependentStringLiterals(), tree.WithByteExactBinaryLiterals())
	for name, source := range binding.tables {
		slices.SortFunc(source.Columns, func(a, b pubsub.QueryPublicationColumn) int { return strings.Compare(a.Name, b.Name) })
		if source.Name != name {
			return 0, nil, moerr.NewInternalError(builder.GetContext(), "query publication relation naming changed")
		}
		def.Sources = append(def.Sources, *source)
	}
	sort.Slice(def.Sources, func(i, j int) bool { return def.Sources[i].Name < def.Sources[j].Name })
	seen := make(map[string]bool, len(ctx.headings))
	for i, name := range ctx.headings {
		key := strings.ToLower(name)
		if name == "" || seen[key] {
			return 0, nil, moerr.NewInvalidInput(builder.GetContext(), "query publication output requires unique column names")
		}
		seen[key] = true
		typ := ctx.results[i].Typ
		typ.Table = ""
		typ.AutoIncr = false
		if colRef := ctx.projects[i].GetCol(); colRef != nil && hasPlannerOnlyCollationType(&typ) {
			if rawDef := binding.rawDefs[colRef.RelPos]; rawDef != nil && colRef.ColPos >= 0 && int(colRef.ColPos) < len(rawDef.Cols) {
				rawTyp := rawDef.Cols[colRef.ColPos].Typ
				if types.T(typ.Id).IsMySQLString() && types.T(rawTyp.Id).IsMySQLString() {
					typ.EnumEncoding = rawTyp.EnumEncoding
					typ.CollationCoercibility = 0
					typ.CollationCoercibilitySet = false
				}
			}
		}
		if hasPlannerOnlyCollationType(&typ) {
			sanitizePlannerCollationType(&typ, true)
		}
		charset := pubsub.QueryPublicationCharset(typ, ctx.projects[i].GetCol() == nil)
		if lit := ctx.projects[i].GetLit(); lit != nil && lit.IsBin {
			charset = 1
		}
		col := pubsub.QueryPublicationColumn{Name: name, Type: typ, Charset: charset}
		if types.T(typ.Id).IsMySQLString() {
			if declared := ctx.mysqlSpecialOrderTypeForProject(int32(i)); declared != nil {
				declared.NotNullable = typ.NotNullable
				declared.Table = ""
				declared.AutoIncr = false
				col.DeclaredType = declared
				if isEnumOrSetPlanType(declared) && declared.EnumCollation == types.EnumCollationLegacy {
					// Preserve the v1 shape of legacy ENUM and SET labels in the catalog.
					// The bound expressions keep the runtime coercibility.
					col.Type.CollationCoercibility = 0
					col.Type.CollationCoercibilitySet = false
				}
				if ref != 0 {
					ctx.setMySQLSpecialOrderType(int32(i), declared)
				}
			}
		}
		def.Columns = append(def.Columns, col)
	}
	if ref != 0 {
		output := builder.qry.Nodes[node]
		if output.NodeType != pb.Node_PROJECT || len(output.BindingTags) != 1 || len(output.Children) != 1 || len(output.ProjectList) != len(def.Columns) {
			return 0, nil, moerr.NewInternalError(builder.GetContext(), "invalid query publication output projection")
		}
		descriptors := make([]*pb.QueryPublicationResultColumn, len(def.Columns))
		for i, column := range def.Columns {
			descriptors[i] = &pb.QueryPublicationResultColumn{
				Reference: ref, Name: column.Name, Metadata: &pb.QueryPublicationColumnMetadata{
					DeclaredType: column.DeclaredType, Charset: column.Charset, Width: column.Type.Width,
				},
			}
			output.ProjectList[i].Typ.AutoIncr = false
			ctx.projects[i].Typ.AutoIncr = false
			ctx.results[i].Typ.AutoIncr = false
		}
		if builder.queryPublicationOutputs == nil {
			builder.queryPublicationOutputs = make(map[int32][]*pb.QueryPublicationResultColumn)
		}
		builder.queryPublicationOutputs[output.BindingTags[0]] = descriptors

		if !queryPublicationDirectProjection(output, builder.qry.Nodes[output.Children[0]]) {
			if builder.queryPublicationBoundaries == nil {
				builder.queryPublicationBoundaries = make(map[int32]queryPublicationBoundary)
			}
			builder.queryPublicationBoundaries[output.BindingTags[0]] = queryPublicationBoundary{
				total: queryPublicationExpressionsAreTotal(builder.qry.Nodes[start:]),
			}
		}
	}
	return node, def, nil
}

func queryPublicationDirectProjection(output, source *pb.Node) bool {
	if source.NodeType != pb.Node_TABLE_SCAN || source.QueryPublicationRef == 0 ||
		len(source.BindingTags) != 1 || len(source.FilterList) != 0 {
		return false
	}
	for _, expr := range output.ProjectList {
		if col := expr.GetCol(); col == nil || col.RelPos != source.BindingTags[0] {
			return false
		}
	}
	return true
}

// A partial publisher expression keeps its original input relation. A total
// publisher can accept total subscriber predicates through its public output.
func queryPublicationExpressionsAreTotal(nodes []*pb.Node) bool {
	for _, node := range nodes {
		if !queryPublicationNodeExpressionsAreTotal(node, queryPublicationExprIsTotal) {
			return false
		}
	}
	return true
}

func queryPublicationNodeExpressionsAreTotal(node *pb.Node, isTotal func(*Expr) bool) bool {
	for _, expressions := range [][]*Expr{node.ProjectList, node.FilterList, node.OnList} {
		for _, expr := range expressions {
			if !isTotal(expr) {
				return false
			}
		}
	}
	// Moving an aggregate below a publication JOIN can feed it rows the JOIN
	// would discard. SUM and other possibly partial aggregates keep that input.
	for _, expr := range node.AggList {
		if !paginationAggregateSafe(expr) {
			return false
		}
		for _, arg := range expr.GetF().Args {
			if !isTotal(arg) {
				return false
			}
		}
	}
	return true
}

func queryPublicationExprIsTotal(expr *Expr) bool {
	return queryPublicationExprIsTotalWithParams(expr, nil)
}

func (builder *QueryBuilder) queryPublicationExprIsTotal(expr *Expr) bool {
	params, _ := builder.GetContext().Value(queryPublicationPrepareParamsKey{}).(*queryPublicationPrepareParams)
	if params == nil || params.proof == nil {
		return queryPublicationExprIsTotal(expr)
	}
	proof := params.proof
	proof.scratch = proof.scratch[:0]
	if !queryPublicationExprIsTotalWithParams(expr, proof) {
		return false
	}
	for _, cast := range proof.scratch {
		proof.used[cast] = struct{}{}
	}
	return true
}

func queryPublicationExprIsTotalWithParams(expr *Expr, proof *queryPublicationParamProof) bool {
	if expr == nil {
		return false
	}
	if expr.GetCol() != nil {
		return true
	}
	if lit := expr.GetLit(); lit != nil {
		return lit.Src == nil
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	overload, exists := function.GetFunctionByIdWithoutError(fn.Func.Obj)
	if !exists || overload.CannotFold() || overload.HasRowScopedDiagnostics() || overload.IsRealTimeRelated() {
		return false
	}
	id, overloadID := function.DecodeOverloadID(fn.Func.Obj)
	if function.HasExecutionSideEffects(id) {
		return false
	}
	switch id {
	case function.CAST:
		if overloadID > 1 {
			return false
		}
		if overloadID == 0 && proof.assumeIntegerCast(expr) {
			return true
		}
		if !paginationCastConversionSafe(expr) && !paginationIntegerLiteralCastSafe(expr) {
			// Comparison binding may explicitly widen a character literal.
			if len(fn.Args) != 2 || fn.Args[0].GetLit() == nil || fn.Args[0].GetLit().IsBin ||
				fn.Args[1].GetT() == nil || !makeTypeByPlan2Expr(expr).Eq(makeTypeByPlan2Expr(fn.Args[1])) {
				return false
			}
			from, to := makeTypeByPlan2Expr(fn.Args[0]), makeTypeByPlan2Expr(expr)
			if !from.Oid.IsMySQLString() || !to.Oid.IsMySQLString() || !checkNoNeedCast(from, to, fn.Args[0]) {
				return false
			}
		}
		return queryPublicationExprIsTotalWithParams(fn.Args[0], proof)
	case function.EQUAL, function.NOT_EQUAL, function.GREAT_THAN, function.GREAT_EQUAL,
		function.LESS_THAN, function.LESS_EQUAL, function.NULL_SAFE_EQUAL, function.BETWEEN:
		wantArgs := 2
		if id == function.BETWEEN {
			wantArgs = 3
		}
		if overloadID != 0 || !hasNonNilFunctionArgs(fn, wantArgs) {
			return false
		}
		domain := makeTypeByPlan2Expr(fn.Args[0])
		if !queryPublicationComparisonTypeIsTotal(id, domain.Oid) {
			return false
		}
		for _, arg := range fn.Args[1:] {
			operand := makeTypeByPlan2Expr(arg)
			if !isNullExpr(arg) && !sameIndexComparisonDomain(domain, operand) &&
				!(domain.Oid.IsMySQLString() && operand.Oid.IsMySQLString()) &&
				!(domain.Oid.IsFloat() && domain.Oid == operand.Oid) {
				return false
			}
		}
	case function.AND, function.OR, function.XOR, function.NOT:
		for _, arg := range fn.Args {
			if arg == nil || types.T(arg.Typ.Id) != types.T_bool {
				return false
			}
		}
	case function.ISNULL, function.ISNOTNULL:
		if !hasNonNilFunctionArgs(fn, 1) {
			return false
		}
	default:
		return false
	}
	for _, arg := range fn.Args {
		if !queryPublicationExprIsTotalWithParams(arg, proof) {
			return false
		}
	}
	return true
}

// Optimization still sees parser ordinals. Record the cast for validation
// against the current argument once PREPARE has assigned the execution slots.
func (proof *queryPublicationParamProof) assumeIntegerCast(expr *Expr) bool {
	if proof == nil {
		return false
	}
	fn := expr.GetF()
	if !hasNonNilFunctionArgs(fn, 2) || fn.Args[1].GetT() == nil || !makeTypeByPlan2Expr(expr).Eq(makeTypeByPlan2Expr(fn.Args[1])) ||
		fn.Args[0].GetP() == nil || types.T(fn.Args[0].Typ.Id) != types.T_text {
		return false
	}
	cast := queryPublicationParamCast{ordinal: int(fn.Args[0].GetP().Pos), target: types.T(expr.Typ.Id)}
	if _, _, integer := integerTypeWidth(cast.target); !integer {
		return false
	}
	if _, allowed := proof.allowed[cast]; proof.allowed != nil && !allowed {
		return false
	}
	proof.scratch = append(proof.scratch, cast)
	return true
}

func (proof *queryPublicationParamProof) retainProven(proc *process.Process, slots map[int]int) bool {
	allProven := true
	for cast := range proof.used {
		slot, exists := slots[cast.ordinal]
		if !exists || !queryPublicationParamFitsInteger(proc, slot, cast.target) {
			allProven = false
			delete(proof.used, cast)
		}
	}
	return allProven
}

func queryPublicationParamFitsInteger(proc *process.Process, slot int, oid types.T) bool {
	width, signed, ok := integerTypeWidth(oid)
	params := proc.GetPrepareParams()
	if !ok || params == nil || slot < 0 || slot >= params.Length() {
		return false
	}
	if params.IsNull(uint64(slot)) {
		return true
	}
	raw := params.GetRawBytesAt(slot)
	if proc.GetPrepareParamIsBin(slot) || len(raw) > 21 {
		return false
	}
	if signed {
		_, err := strconv.ParseInt(string(raw), 10, width)
		return err == nil
	}
	_, err := strconv.ParseUint(string(raw), 10, width)
	return err == nil
}

// The scalar executor dispatches on the first operand, including when
// another operand is NULL. Check its implementations independently of
// index key compatibility before considering the other argument types.
func queryPublicationComparisonTypeIsTotal(id int32, oid types.T) bool {
	switch oid { // typeswitch:partial scalar comparison executors
	case types.T_bit:
		return id != function.NOT_EQUAL
	case types.T_year:
		return id != function.BETWEEN
	case types.T_enum:
		return id == function.EQUAL || id == function.NULL_SAFE_EQUAL
	case types.T_bool, types.T_uuid, types.T_date, types.T_datetime,
		types.T_time, types.T_timestamp, types.T_binary, types.T_varbinary, types.T_blob:
		return true
	default:
		return oid.IsInteger() || oid.IsFloat() || oid.IsDecimal() || oid.IsMySQLString()
	}
}

func (builder *QueryBuilder) queryPublicationBoundary(node *Node) (queryPublicationBoundary, bool) {
	if len(builder.queryPublicationBoundaries) == 0 || node.NodeType != pb.Node_PROJECT || len(node.BindingTags) != 1 {
		return queryPublicationBoundary{}, false
	}
	boundary, exists := builder.queryPublicationBoundaries[node.BindingTags[0]]
	return boundary, exists
}

func (builder *QueryBuilder) hasPartialQueryPublication(nodeID int32) bool {
	boundary, exists := builder.queryPublicationBoundary(builder.qry.Nodes[nodeID])
	return exists && !boundary.total
}

// A public projection only needs to survive join rewrites when a predicate
// above it can be moved across relations or a projection can inline a partial
// expression into such a predicate. Sibling subtrees keep their normal rules.
func (builder *QueryBuilder) retainQueryPublicationProjections(nodeID int32) []int32 {
	if len(builder.queryPublicationBoundaries) == 0 {
		return nil
	}
	node := builder.qry.Nodes[nodeID]
	if _, exists := builder.queryPublicationBoundary(node); exists {
		return node.BindingTags
	}
	var tags []int32
	for _, child := range node.Children {
		tags = append(tags, builder.retainQueryPublicationProjections(child)...)
	}
	if len(tags) > 0 && !queryPublicationNodeExpressionsAreTotal(node, builder.queryPublicationExprIsTotal) {
		for _, tag := range tags {
			boundary := builder.queryPublicationBoundaries[tag]
			boundary.keepForJoinRewrite = true
			builder.queryPublicationBoundaries[tag] = boundary
		}
	}
	return tags
}

func (builder *QueryBuilder) queryPublicationBoundaryBelow(nodeID int32) bool {
	if len(builder.queryPublicationBoundaries) == 0 {
		return false
	}
	node := builder.qry.Nodes[nodeID]
	if _, exists := builder.queryPublicationBoundary(node); exists {
		return true
	}
	for _, child := range node.Children {
		if builder.queryPublicationBoundaryBelow(child) {
			return true
		}
	}
	return false
}

func (builder *QueryBuilder) splitPushdownConjunction(expr *Expr, publicationScope bool) []*Expr {
	if !publicationScope || builder.queryPublicationExprIsTotal(expr) {
		expr = applyDistributivity(builder.GetContext(), expr)
	}
	return splitPlanConjunction(expr)
}

func (builder *QueryBuilder) deducePushdownFilters(filters, onList []*Expr, publicationScope bool) []*Expr {
	if publicationScope {
		var total []*Expr
		for _, filter := range filters {
			if builder.queryPublicationExprIsTotal(filter) {
				total = append(total, filter)
			}
		}
		filters = total
	}
	return deduceNewFilterList(filters, onList)
}

func (builder *QueryBuilder) recordQueryPublicationResultColumns(root int32) {
	if len(builder.queryPublicationOutputs) == 0 {
		return
	}
	result := builder.qry.Nodes[root]
	for i, expr := range result.ProjectList {
		if i >= len(builder.qry.Headings) {
			break
		}
		if origin := builder.boundQueryPublicationColumn(root, expr); origin != nil {
			column := *origin
			column.Position = uint32(i)
			builder.qry.QueryPublicationResultColumns = append(builder.qry.QueryPublicationResultColumns, &column)
		}
	}
}

// Empty-label ENUM reads can use a hidden ordinal to preserve GROUP BY
// semantics. Keep the public descriptor associated with its display adapter.
func (builder *QueryBuilder) recordQueryPublicationEnumOrdinal(display, ordinal *Expr) {
	if len(builder.queryPublicationOutputs) == 0 {
		return
	}
	col := ordinal.GetCol()
	origin := builder.boundQueryPublicationColumn(int32(len(builder.qry.Nodes)), display)
	if col == nil || origin == nil {
		return
	}
	if builder.queryPublicationEnumOrdinals == nil {
		builder.queryPublicationEnumOrdinals = make(map[[2]int32]*pb.QueryPublicationResultColumn)
	}
	builder.queryPublicationEnumOrdinals[[2]int32{col.RelPos, col.ColPos}] = origin
}

// Bound column references still use global binding tags. Resolve the public
// source before optimization replaces projections or remaps their positions.
func (builder *QueryBuilder) boundQueryPublicationColumn(nodeID int32, expr *Expr) *pb.QueryPublicationResultColumn {
	for expr != nil {
		col := expr.GetCol()
		if col == nil && len(builder.queryPublicationEnumOrdinals) != 0 {
			col = enumDisplayColumn(expr).GetCol()
		}
		if col == nil || col.ColPos < 0 {
			break
		}
		// A transparent projection can forward a hidden ENUM ordinal under
		// a new binding tag, for example above a DISTINCT subquery.
		if origin := builder.queryPublicationEnumOrdinals[[2]int32{col.RelPos, col.ColPos}]; origin != nil {
			return origin
		}
		if output := builder.queryPublicationOutputs[col.RelPos]; int(col.ColPos) < len(output) {
			return output[col.ColPos]
		}
		sourceID, ok := builder.tag2NodeID[col.RelPos]
		if !ok || sourceID >= nodeID {
			break
		}
		source := builder.qry.Nodes[sourceID]
		if (source.NodeType != pb.Node_PROJECT && source.NodeType != pb.Node_MATERIAL) || int(col.ColPos) >= len(source.ProjectList) {
			break
		}
		nodeID, expr = sourceID, source.ProjectList[col.ColPos]
	}
	return nil
}

func (b *baseBinder) validateQueryPublicationTruthOperand(ctx context.Context, expr *Expr) error {
	if b != nil && b.builder != nil && b.builder.queryPublication != nil &&
		expr != nil && !queryPublicationTruthType(expr.Typ) {
		return moerr.NewNotSupported(ctx, "session-dependent implicit conversion in a query publication")
	}
	return nil
}

func queryPublicationTruthType(typ Type) bool {
	if isEnumOrSetPlanType(&typ) {
		return false
	}
	t := types.Type{Oid: types.T(typ.Id)}
	return t.IsBoolean() || t.IsNumeric() || t.Oid == types.T_any
}

func queryPublicationComparisonIsStable(name string, args []*Expr) bool {
	switch name {
	case "=", "!=", "<>", "<", "<=", ">", ">=", "<=>", "between", "in", "not_in", "not in":
	default:
		return true
	}

	var timestamp, other bool
	for _, arg := range args {
		values := []*Expr{arg}
		if list := arg.GetList(); list != nil {
			values = list.List
		}
		for _, value := range values {
			switch types.T(value.Typ.Id) {
			case types.T_timestamp:
				timestamp = true
			case types.T_any:
			default:
				if !isNullExpr(value) {
					other = true
				}
			}
		}
	}
	return !timestamp || !other
}

func queryPublicationCastIsStable(source *Expr, to Type) bool {
	from := source.Typ
	fromID, toID := types.T(from.Id), types.T(to.Id)
	if fromID == types.T_any {
		return true
	}
	if isEnumOrSetPlanType(&from) || isEnumOrSetPlanType(&to) {
		return mysqlSpecialOrderTypesCompatible(&from, &to)
	}
	if fromID.IsMySQLString() && toID.IsMySQLString() {
		if to.Width <= 0 || from.Width > 0 && from.Width <= to.Width {
			return true
		}
		// ENUM('') uses a CHAR(0) literal as the label-list argument of
		// its display adapter. Its cast cannot truncate data.
		literal, ok := source.GetLit().GetValue().(*pb.Literal_Sval)
		return from.Width == 0 && ok && literal.Sval == ""
	}
	if fromID == toID {
		return true
	}
	return queryPublicationTruthType(from) && queryPublicationTruthType(to)
}

func queryPublicationConversionsAreStable(nodes []*pb.Node) bool {
	stable := true
	for _, node := range nodes {
		for _, expressions := range [][]*pb.Expr{node.ProjectList, node.FilterList, node.OnList} {
			for _, expression := range expressions {
				walkQueryPublicationExpr(expression, func(e *pb.Expr) {
					if !stable {
						return
					}
					f := e.GetF()
					if f == nil {
						return
					}
					switch strings.ToLower(f.GetFunc().GetObjName()) {
					case "cast":
						stable = len(f.Args) > 0 && queryPublicationCastIsStable(f.Args[0], e.Typ)
					case "and", "or", "xor", "not", "unary_mark":
						for _, arg := range f.Args {
							stable = stable && queryPublicationTruthType(arg.Typ)
						}
					}
				})
				if !stable {
					return false
				}
			}
		}
	}
	return true
}

// An index is an access path of an admitted table. Open only its registered
// physical relation in the publisher database and the same scan snapshot.
func (builder *QueryBuilder) resolveScanIndex(scan *pb.Node, index *IndexDef, snapshot *Snapshot) (*ObjectRef, *TableDef, error) {
	if scan.QueryPublicationRef == 0 {
		return builder.compCtx.ResolveIndexTableByRef(scan.ObjRef, index.IndexTableName, snapshot)
	}
	resolver, ok := builder.compCtx.(queryPublicationResolver)
	source := scan.ObjRef
	if !ok || source.GetPubInfo() == nil || !usableRegularHintIndex(index) || !slices.Contains(scan.TableDef.Indexes, index) ||
		(!catalog.IsUniqueIndexTable(index.IndexTableName) && !catalog.IsSecondaryIndexTable(index.IndexTableName)) {
		return nil, nil, nil
	}
	meta := &SubscriptionMeta{AccountId: source.PubInfo.TenantId, DbName: source.SchemaName, QueryDatabaseId: scan.TableDef.DbId}
	obj, def, err := resolver.ResolveQueryPublicationSource(meta, index.IndexTableName, scan.ScanSnapshot)
	if err != nil {
		propagateKeySetControlError(builder.GetContext(), err)
		return nil, nil, nil
	}
	if obj.GetPubInfo() == nil || obj.PubInfo.TenantId != meta.AccountId || obj.SchemaName != meta.DbName ||
		obj.ObjName != index.IndexTableName || obj.Obj <= 0 || def == nil || uint64(obj.Obj) != def.TblId ||
		def.DbId != meta.QueryDatabaseId || def.Name != index.IndexTableName || def.TableType != catalog.SystemIndexRel ||
		def.IsTemporary || def.Pkey == nil || len(def.Cols) < 2 || def.Cols[0].GetName() != catalog.IndexTableIndexColName ||
		def.Cols[1].GetName() != catalog.IndexTablePrimaryColName {
		return nil, nil, nil
	}
	return obj, CloneTableDefForPlan(def, true), nil
}

func (builder *QueryBuilder) bindQueryPublicationSource(ctx *BindContext, schema, name string) (int32, error) {
	binding := builder.queryPublication
	resolver, ok := builder.compCtx.(queryPublicationResolver)
	if !ok || tree.NewCStr(schema, ctx.lower).Compare() != tree.NewCStr(binding.meta.DbName, ctx.lower).Compare() {
		return 0, moerr.NewInvalidInput(builder.GetContext(), "query publication requires sources in its own database")
	}
	obj, def, err := resolver.ResolveQueryPublicationSource(binding.meta, name, binding.snapshot)
	if err != nil {
		return 0, err
	}
	if obj == nil || def == nil || def.DbId != binding.meta.QueryDatabaseId || def.TableType != catalog.SystemOrdinaryRel ||
		def.IsTemporary || defines.IsTempTableName(name) || catalog.IsSystemTable(def.TblId) ||
		catalog.IsHiddenTable(name) {
		return 0, moerr.NewInvalidInput(builder.GetContext(), "query publication requires an ordinary persistent table")
	}
	logicalID := QueryPublicationLogicalID(def)
	if logicalID == 0 || obj.Obj == 0 {
		return 0, moerr.NewInvalidInput(builder.GetContext(), "invalid query publication source identity")
	}
	if existing := binding.tables[name]; existing == nil {
		binding.tables[name] = &pubsub.QueryPublicationSource{Name: name, LogicalID: logicalID, PhysicalID: uint64(obj.Obj)}
	} else if existing.LogicalID != logicalID {
		return 0, moerr.NewInvalidInput(builder.GetContext(), "query publication source changed during binding")
	}
	def = CloneTableDefForPlan(def, true)
	def.OriginalName = name
	// Physical substitutions are supported for standard secondary indexes.
	def.Indexes = slices.DeleteFunc(slices.Clone(def.Indexes), func(index *IndexDef) bool {
		return !usableRegularHintIndex(index)
	})
	tag := builder.genNewBindTag()
	scan := &pb.Node{
		NodeType: pb.Node_TABLE_SCAN, ObjRef: obj, TableDef: def, BindingTags: []int32{tag},
		ScanSnapshot: binding.snapshot, QueryPublicationRef: binding.ref,
	}
	binding.scans[tag] = scan
	binding.rawDefs[tag] = def
	return builder.appendNode(scan, ctx), nil
}

func (b *queryPublicationBinding) recordColumn(tag, position int32, ctx CompilerContext) error {
	scan := b.scans[tag]
	if scan == nil {
		return nil
	}
	if position < 0 || int(position) >= len(scan.TableDef.Cols) {
		return moerr.NewInternalError(ctx.GetContext(), "invalid query publication column binding")
	}
	col := scan.TableDef.Cols[position]
	if rawDef := b.rawDefs[tag]; rawDef != nil && int(position) < len(rawDef.Cols) {
		col = rawDef.Cols[position]
	}
	if col.Hidden || col.GeneratedCol != nil && !col.GeneratedCol.IsStored {
		return moerr.NewNotSupported(ctx.GetContext(), "hidden or generated column in query publication")
	}
	source := b.tables[scan.ObjRef.ObjName]
	if slices.ContainsFunc(source.Columns, func(old pubsub.QueryPublicationColumn) bool { return old.Name == col.Name }) {
		return nil
	}
	typ := col.Typ
	typ.Table = ""
	if hasPlannerOnlyCollationType(&typ) {
		sanitizePlannerCollationType(&typ, true)
	}
	source.Columns = append(source.Columns, pubsub.QueryPublicationColumn{Name: col.Name, Sequence: col.Seqnum, Type: typ, Charset: pubsub.QueryPublicationCharset(typ, false)})
	return nil
}

// bindQueryPublicationDependency exposes the export schema to the dependency
// binder without opening a publisher relation or rebinding its stored SELECT.
func (builder *QueryBuilder) bindQueryPublicationDependency(meta *SubscriptionMeta, ctx *BindContext, name string) (int32, error) {
	d, err := pubsub.DecodeQueryPublication(meta.QueryDefinition)
	if err != nil {
		return 0, moerr.NewInvalidInputf(builder.GetContext(), "query publication result %s is unavailable", name)
	}
	cols := make([]*ColDef, len(d.Columns))
	for i, col := range d.Columns {
		cols[i] = &ColDef{Name: col.Name, Typ: col.MetadataType()}
	}
	return builder.appendNode(&Node{
		NodeType:    pb.Node_VALUE_SCAN,
		TableDef:    &TableDef{Name: name, DbName: meta.SubName, Cols: cols},
		BindingTags: []int32{builder.genNewBindTag()},
		// A locking SELECT above a nested view still detects this source.
		QueryPublicationBarrier: true,
	}, ctx), nil
}

func (builder *QueryBuilder) bindQueryPublication(meta *SubscriptionMeta, outer *BindContext, snapshot *Snapshot, name string) (int32, error) {
	fail := func() error {
		return moerr.NewInvalidInputf(builder.GetContext(), "query publication result %s is unavailable", name)
	}
	if snapshot != nil || builder.isForUpdate {
		return 0, moerr.NewNotSupported(builder.GetContext(), "historical reads or locking reads of a query publication")
	}
	d, err := pubsub.DecodeQueryPublication(meta.QueryDefinition)
	if err != nil {
		return 0, fail()
	}
	id, err := builder.compCtx.GetDatabaseId(meta.SubName, nil)
	if err != nil || id == 0 {
		return 0, fail()
	}
	stmt, err := ParseQueryPublicationSelect(builder.GetContext(), d)
	if err != nil {
		return 0, fail()
	}
	defer stmt.Free()
	builder.qry.QueryPublicationReferences = append(builder.qry.QueryPublicationReferences, &pb.QueryPublicationReference{
		SubscriptionName: meta.SubName, SubscriptionId: id, PublisherId: uint32(meta.AccountId),
		PublicationName: meta.Name, DefinitionId: d.ID, OriginViews: slices.Clone(outer.viewChain),
	})
	node, actual, err := builder.bindQueryPublicationSelect(stmt, meta, nil, d.LowerCaseTableNames, d.SQLMode, d.DivPrecisionIncrement,
		uint32(len(builder.qry.QueryPublicationReferences)), false)
	if err != nil || !QueryPublicationContractMatches(d, actual, true) {
		return 0, fail()
	}
	builder.ctxByNode[node].cteDatabase = meta.SubName
	return node, nil
}

// QueryPublicationContractMatches compares the bound column contract. Only a
// restore that has already validated object correspondence may remap identity.
func QueryPublicationContractMatches(expected, actual *pubsub.QueryPublicationDefinition, sameIdentity bool) bool {
	return slices.EqualFunc(expected.Columns, actual.Columns, pubsub.QueryPublicationColumn.Matches) &&
		slices.EqualFunc(expected.Sources, actual.Sources, func(a, b pubsub.QueryPublicationSource) bool {
			return a.Name == b.Name && a.LogicalID != pubsub.InvalidQueryPublicationTable && (!sameIdentity || (a.LogicalID == b.LogicalID && a.PhysicalID == b.PhysicalID)) &&
				slices.EqualFunc(a.Columns, b.Columns, func(left, right pubsub.QueryPublicationColumn) bool {
					if left.Sequence == pubsub.InvalidQueryPublicationColumn {
						return false
					}
					if !sameIdentity {
						left.Sequence = right.Sequence
					}
					return left.Matches(right)
				})
		})
}

func markQueryPublicationMetadata(p *Plan, err error) (*Plan, error) {
	if err == nil && p != nil {
		query := p.GetQuery()
		if query == nil {
			query = p.GetDdl().GetQuery()
		}
		if query != nil {
			query.HasQueryPublicationMetadata = true
		}
	}
	return p, err
}

func buildShowQueryPublicationTables(stmt *tree.ShowTables, ctx CompilerContext, sub *SubscriptionMeta) (*Plan, error) {
	if stmt.AtTsExpr != nil {
		return nil, moerr.NewNotSupported(ctx.GetContext(), "historical metadata of a query publication")
	}
	sql := "SELECT relname AS " + sqlquote.Ident("Tables_in_"+sub.SubName)
	if stmt.Full {
		sql += ", 'VIEW' AS Table_type"
	}
	sql += " FROM (SELECT " + sqlquote.String(sub.Name) + " AS relname) exported"
	ddlType := pb.DataDefinition_SHOW_TABLES
	if stmt.Where != nil {
		return markQueryPublicationMetadata(returnByWhereAndBaseSQL(ctx, sql, stmt.Where, ddlType))
	}
	if stmt.Like != nil {
		like := *stmt.Like
		like.Left = tree.NewUnresolvedColName("relname")
		return markQueryPublicationMetadata(returnByLikeAndSQL(ctx, sql, &like, ddlType))
	}
	return markQueryPublicationMetadata(returnByRewriteSQL(ctx, sql, ddlType))
}

func queryPublicationExportMatches(export, name string, lower int64) bool {
	return tree.NewCStr(export, lower).Compare() == tree.NewCStr(name, lower).Compare()
}

func buildShowQueryPublicationColumns(stmt *tree.ShowColumns, ctx CompilerContext, sub *SubscriptionMeta, name string) (*Plan, error) {
	if !queryPublicationExportMatches(sub.Name, name, ctx.GetLowerCaseTableNames()) {
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), sub.SubName, name)
	}
	d, err := pubsub.DecodeQueryPublication(sub.QueryDefinition)
	if err != nil {
		return nil, moerr.NewInvalidInputf(ctx.GetContext(), "query publication result %s is unavailable", sub.Name)
	}
	cols := make([]*ColDef, len(d.Columns))
	for i, c := range d.Columns {
		cols[i] = &ColDef{Name: strings.ToLower(c.Name), OriginName: c.Name, Typ: c.MetadataType()}
	}
	relation, err := queryPublicationColumnsRelation(ctx, cols)
	if err != nil {
		return nil, err
	}
	sql := "SELECT attname AS Field, " + queryPublicationColumnTypeSQL("atttyp", "attr_enum") + " AS Type"
	if stmt.Full {
		sql += ", " + sysview.ColumnCollationSQL("atttyp", false) + " AS Collation"
	}
	sql += ", iff(attnotnull = 0, 'YES', 'NO') AS `Null`, '' AS `Key`, cast(null as varchar) AS `Default`, '' AS Extra"
	if stmt.Full {
		sql += ", 'select' AS Privileges"
	}
	sql += ", '' AS Comment FROM " + relation + " col ORDER BY attnum"
	if stmt.Where != nil {
		return markQueryPublicationMetadata(returnByWhereAndBaseSQL(ctx, sql, stmt.Where, pb.DataDefinition_SHOW_COLUMNS))
	}
	like := stmt.Like
	if stmt.ColName != nil && like == nil {
		pattern := stmt.ColName.ColNameOrigin()
		for _, col := range cols {
			if strings.EqualFold(col.OriginName, pattern) {
				pattern = col.OriginName
				break
			}
		}
		like = &tree.ComparisonExpr{Op: tree.LIKE, Right: tree.NewNumVal(pattern, pattern, false, tree.P_char)}
	}
	if like != nil {
		filter := *like
		filter.Left = tree.NewUnresolvedColName("attname")
		return markQueryPublicationMetadata(returnByLikeAndSQL(ctx, sql, &filter, pb.DataDefinition_SHOW_COLUMNS))
	}
	return markQueryPublicationMetadata(returnByRewriteSQL(ctx, sql, pb.DataDefinition_SHOW_COLUMNS))
}

// QueryPublicationCreate contains the public DDL and the author settings needed to replay it.
type QueryPublicationCreate struct {
	SQL                   string
	SQLMode               string
	DivPrecisionIncrement int32
	LowerCaseTableNames   int64
}

type queryPublicationCreateProvider interface {
	QueryPublicationCreate(string) (*QueryPublicationCreate, error)
}

func buildShowQueryPublicationCreate(ctx CompilerContext, name string, definition *QueryPublicationCreate) (*Plan, error) {
	return markQueryPublicationMetadata(returnByRewriteSQL(ctx,
		fmt.Sprintf("SELECT %s AS Publication, %s AS `Create Publication`, %s AS sql_mode, CAST(%d AS BIGINT) AS div_precision_increment, CAST(%d AS BIGINT) AS lower_case_table_names",
			sqlquote.String(name), sqlquote.String(definition.SQL), sqlquote.String(definition.SQLMode), definition.DivPrecisionIncrement, definition.LowerCaseTableNames),
		pb.DataDefinition_SHOW_TARGET))
}

func queryPublicationHasStar(stmt *tree.Select) bool {
	for _, project := range stmt.Select.(*tree.SelectClause).Exprs {
		switch expr := project.Expr.(type) {
		case tree.UnqualifiedStar:
			return true
		case *tree.UnresolvedName:
			if expr.Star {
				return true
			}
		}
	}
	return false
}

func walkQueryPublicationExpr(expr *Expr, visit func(*Expr)) {
	if expr == nil {
		return
	}
	visit(expr)
	for _, child := range expr.GetF().GetArgs() {
		walkQueryPublicationExpr(child, visit)
	}
}

func QueryPublicationLogicalID(def *TableDef) uint64 {
	if def.LogicalId != 0 {
		return def.LogicalId
	}
	return def.TblId
}

func queryPublicationBelow(qry *Query, nodeID int32) bool {
	node := qry.Nodes[nodeID]
	if node.QueryPublicationBarrier || node.QueryPublicationRef != 0 {
		return true
	}
	for _, child := range node.Children {
		if queryPublicationBelow(qry, child) {
			return true
		}
	}
	return false
}

func (b *queryPublicationBinding) markNullableScans(qry *Query, id int32, nullable bool) {
	node := qry.Nodes[id]
	if nullable && node.NodeType == pb.Node_TABLE_SCAN {
		for _, tag := range node.BindingTags {
			b.nullExtended[tag] = true
		}
	}
	for i, child := range node.Children {
		b.markNullableScans(qry, child, nullable || (i == 1 && node.NodeType == pb.Node_JOIN && node.JoinType == pb.Node_LEFT))
	}
}

func queryPublicationColumnsRelation(ctx CompilerContext, cols []*ColDef) (string, error) {
	rows := make([]string, 0, len(cols))
	for i, col := range cols {
		if err := ctx.GetContext().Err(); err != nil {
			return "", err
		}
		typ := MakeTypeByPlan2Type(col.Typ)
		encoded, err := types.Encode(&typ)
		if err != nil {
			return "", err
		}
		notNull := 0
		if col.Typ.NotNullable {
			notNull = 1
		}
		rows = append(rows, fmt.Sprintf("row(%s,%d,unhex('%s'),%s,%d)", sqlquote.String(col.GetOriginCaseName()), i+1, hex.EncodeToString(encoded), sqlquote.String(col.Typ.Enumvalues), notNull))
	}
	return "(select * from (values " + strings.Join(rows, ",") + ") as columns_metadata(attname,attnum,atttyp,attr_enum,attnotnull))", nil
}
