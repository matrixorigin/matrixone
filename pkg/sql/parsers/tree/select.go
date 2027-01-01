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
	"reflect"
	"sort"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
)

type SelectStatement interface {
	Statement
}

// SelectInto records either a SELECT INTO OUTFILE clause or MySQL's SELECT
// expression INTO @user_variable form while the parser constructs a Select.
type SelectInto struct {
	Export   *ExportParam
	UserVars []*VarExpr
}

// Select represents a SelectStatement with an ORDER and/or LIMIT.
type Select struct {
	statementImpl
	IsPerform      bool
	Select         SelectStatement
	RewriteOption  *RewriteOption
	TimeWindow     *TimeWindow
	OrderBy        OrderBy
	Limit          *Limit
	RankOption     *RankOption
	With           *With
	Ep             *ExportParam
	IntoVars       []*VarExpr
	DeprecatedInto bool
	SelectLockInfo *SelectLockInfo
}

func (node *Select) Format(ctx *FmtCtx) {
	if node.IsPerform {
		ctx.WriteString("perform ")
	}
	if node.With != nil {
		node.With.Format(ctx)
		ctx.WriteByte(' ')
	}
	node.Select.Format(ctx)
	// A select suffix prints its interval window before ORDER BY and LIMIT:
	// that is the only order the mysql select suffix grammar accepts, so every
	// rendered definition - most importantly a restored ViewDef definition,
	// which the metadata consumers prefer over the authored Stmt - is
	// reparseable by the production parser.
	if node.TimeWindow != nil {
		ctx.WriteByte(' ')
		node.TimeWindow.Format(ctx)
	}
	if len(node.OrderBy) > 0 {
		ctx.WriteByte(' ')
		node.OrderBy.Format(ctx)
	}
	if node.Limit != nil {
		ctx.WriteByte(' ')
		node.Limit.Format(ctx)
	}
	if node.RankOption != nil {
		ctx.WriteByte(' ')
		node.RankOption.Format(ctx)
	}
	if node.Ep != nil && SelectIntoExport(node.Select) == nil {
		ctx.WriteByte(' ')
		node.Ep.Format(ctx)
	} else if len(node.IntoVars) > 0 && len(SelectIntoVariables(node.Select)) == 0 {
		ctx.WriteString(" into ")
		for i, variable := range node.IntoVars {
			if i > 0 {
				ctx.WriteString(", ")
			}
			variable.Format(ctx)
		}
	}
	if node.SelectLockInfo != nil {
		ctx.WriteByte(' ')
		node.SelectLockInfo.Format(ctx)
	}
}

func (node *Select) GetStatementType() string {
	if node.IsPerform {
		return "Perform"
	}
	return "Select"
}
func (node *Select) GetQueryType() string { return QueryTypeDQL }

func NewSelect(s SelectStatement, o OrderBy, l *Limit) *Select {
	return &Select{
		Select:  s,
		OrderBy: o,
		Limit:   l,
	}
}

type RewriteOption struct {
	// key: db.table or table.
	// Each key maps to an ordered chain of rewrites applied as stacked views:
	// element 0 is the innermost layer (closest to the base table) and the last
	// element is the outermost layer (what the query's table reference resolves
	// to). A reference to the same table inside one layer's body resolves to the
	// next inner layer; once the chain is exhausted it resolves to the base
	// table.
	Rewrites map[string][]*Rewrite
	// RemapDb maps a source database name to a target database name. It is
	// applied before the table Rewrites: a reference to <src>.t (or an
	// unqualified table when the current database is <src>) is resolved against
	// <dst> instead.
	RemapDb map[string]string
}

type Rewrite struct {
	TableName string
	DbName    string
	Stmt      Statement
}

type TimeWindow struct {
	Interval *Interval
	Sliding  *Sliding
	GapFill  bool
	Fill     *Fill
}

func (node *TimeWindow) Format(ctx *FmtCtx) {
	node.Interval.Format(ctx)
	if node.Sliding != nil {
		ctx.WriteByte(' ')
		node.Sliding.Format(ctx)
	}
	if node.GapFill {
		ctx.WriteString(" gapfill(partition)")
	}
	if node.Fill != nil {
		ctx.WriteByte(' ')
		node.Fill.Format(ctx)
	}
}

type Interval struct {
	Col  *UnresolvedName
	Val  Expr
	Unit string
}

func (node *Interval) Format(ctx *FmtCtx) {
	ctx.WriteString("interval(")
	node.Col.Format(ctx)
	ctx.WriteString(", ")
	node.Val.Format(ctx)
	ctx.WriteString(", ")
	ctx.WriteString(node.Unit)
	ctx.WriteByte(')')
}

type Sliding struct {
	Val  Expr
	Unit string
}

func (node *Sliding) Format(ctx *FmtCtx) {
	ctx.WriteString("sliding(")
	node.Val.Format(ctx)
	ctx.WriteString(", ")
	ctx.WriteString(node.Unit)
	ctx.WriteByte(')')
}

type FillMode int

const (
	FillNone FillMode = iota
	FillPrev
	FillNext
	FillValue
	FillNull
	FillLinear
)

func (f FillMode) String() string {
	switch f {
	case FillNone:
		return "none"
	case FillPrev:
		return "prev"
	case FillNext:
		return "next"
	case FillValue:
		return "value"
	case FillNull:
		return "null"
	case FillLinear:
		return "linear"
	default:
		return ""
	}
}

type Fill struct {
	Mode FillMode
	Val  Expr
}

func (node *Fill) Format(ctx *FmtCtx) {
	ctx.WriteString("fill(")
	ctx.WriteString(node.Mode.String())

	if node.Mode == FillValue {
		ctx.WriteString(", ")
		node.Val.Format(ctx)
	}
	ctx.WriteByte(')')
}

// OrderBy represents an ORDER BY clause.
type OrderBy []*Order

func (node *OrderBy) Format(ctx *FmtCtx) {
	prefix := "order by "
	for _, n := range *node {
		ctx.WriteString(prefix)
		n.Format(ctx)
		prefix = ", "
	}
}

// the ordering expression.
type Order struct {
	Expr          Expr
	Direction     Direction
	NullsPosition NullsPosition
	//without order
	NullOrder bool
}

func (node *Order) Format(ctx *FmtCtx) {
	node.Expr.Format(ctx)
	if node.Direction != DefaultDirection {
		ctx.WriteByte(' ')
		ctx.WriteString(node.Direction.String())
	}
	if node.NullsPosition != DefaultNullsPosition {
		ctx.WriteByte(' ')
		ctx.WriteString(node.NullsPosition.String())
	}
}

func NewOrder(e Expr, d Direction, np NullsPosition, o bool) *Order {
	return &Order{
		Expr:          e,
		Direction:     d,
		NullsPosition: np,
		NullOrder:     o,
	}
}

// Direction for ordering results.
type Direction int8

// Direction values.
const (
	DefaultDirection Direction = iota
	Ascending
	Descending
)

var directionName = [...]string{
	DefaultDirection: "",
	Ascending:        "asc",
	Descending:       "desc",
}

func (d Direction) String() string {
	if d < 0 || d > Direction(len(directionName)-1) {
		return fmt.Sprintf("Direction(%d)", d)
	}
	return directionName[d]
}

type NullsPosition int8

const (
	DefaultNullsPosition NullsPosition = iota
	NullsFirst
	NullsLast
)

var nullsPositionName = [...]string{
	DefaultNullsPosition: "",
	NullsFirst:           "nulls first",
	NullsLast:            "nulls last",
}

func (np NullsPosition) String() string {
	if np < 0 || np >= NullsPosition(len(nullsPositionName)) {
		return fmt.Sprintf("NullsPosition(%d)", np)
	}
	return nullsPositionName[np]
}

// the LIMIT clause.
type Limit struct {
	Offset, Count Expr
}

func (node *Limit) Format(ctx *FmtCtx) {
	if node == nil {
		return
	}
	if node.Count != nil {
		ctx.WriteString("limit ")
		// Reparsed SQL binds ? by occurrence. Keep the comma spelling when
		// both expressions have markers and the offset was written first.
		if node.Offset != nil && ctx.parameterCount == nil {
			if pos := limitParamIndex(node.Offset); pos > 0 && pos < limitParamIndex(node.Count) {
				node.Offset.Format(ctx)
				ctx.WriteString(", ")
				node.Count.Format(ctx)
				return
			}
		}
		node.Count.Format(ctx)
	}
	if node.Offset != nil {
		if node.Count != nil {
			ctx.WriteByte(' ')
		}
		ctx.WriteString("offset ")
		node.Offset.Format(ctx)
	}
}

// The parser numbers parameters in source order, so comparing the last
// position in each expression also works for compound LIMIT operands.
func limitParamIndex(expr Expr) int {
	switch e := expr.(type) {
	case *NumVal:
		return 0
	case *ParamExpr:
		return e.Offset
	default:
		return ParameterCount(expr)
	}
}

func NewLimit(o, c Expr) *Limit {
	return &Limit{
		Offset: o,
		Count:  c,
	}
}

type RankOption struct {
	Option map[string]string
}

func (node *RankOption) Format(ctx *FmtCtx) {
	if node == nil {
		return
	}

	ctx.WriteString("by rank")
	if len(node.Option) == 0 {
		return
	}

	ctx.WriteString(" with option ")
	keys := make([]string, 0, len(node.Option))
	for key := range node.Option {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for idx, key := range keys {
		if idx > 0 {
			ctx.WriteString(", ")
		}
		ctx.WriteByte('\'')
		ctx.WriteString(key)
		ctx.WriteString("=")
		ctx.WriteString(node.Option[key])
		ctx.WriteByte('\'')
	}
}

// the parenthesized SELECT/UNION/VALUES statement.
type ParenSelect struct {
	SelectStatement
	Select *Select
}

func (node *ParenSelect) Format(ctx *FmtCtx) {
	ctx.WriteByte('(')
	node.Select.Format(ctx)
	ctx.WriteByte(')')
}

const (
	QuerySpecOptionNone             uint64 = 0
	QuerySpecOptionAll              uint64 = 1 << 1
	QuerySpecOptionDistinct         uint64 = 1 << 2
	QuerySpecOptionDistinctRow      uint64 = 1 << 3
	QuerySpecOptionHighPriority     uint64 = 1 << 4
	QuerySpecOptionStraightJoin     uint64 = 1 << 5
	QuerySpecOptionSqlSmallResult   uint64 = 1 << 6
	QuerySpecOptionSqlBigResult     uint64 = 1 << 7
	QuerySpecOptionSqlBufferResult  uint64 = 1 << 8
	QuerySpecOptionSqlNoCache       uint64 = 1 << 9
	QuerySpecOptionSqlCalcFoundRows uint64 = 1 << 10
)

var (
	QuerySpecOptionNames = map[uint64]string{
		QuerySpecOptionNone:             "none",
		QuerySpecOptionAll:              "all",
		QuerySpecOptionDistinct:         "distinct",
		QuerySpecOptionDistinctRow:      "distinctrow",
		QuerySpecOptionHighPriority:     "high_priority",
		QuerySpecOptionStraightJoin:     "straight_join",
		QuerySpecOptionSqlSmallResult:   "sql_small_result",
		QuerySpecOptionSqlBigResult:     "sql_big_result",
		QuerySpecOptionSqlBufferResult:  "sql_buffer_result",
		QuerySpecOptionSqlNoCache:       "sql_no_cache",
		QuerySpecOptionSqlCalcFoundRows: "sql_calc_found_rows",
	}
)

// SelectClause represents a SELECT statement.
type SelectClause struct {
	SelectStatement
	Distinct bool
	Exprs    SelectExprs
	// IntoVars is populated for MySQL's pre-FROM SELECT ... INTO @var form.
	// The enclosing Select also copies it so frontend execution can handle both
	// the pre-FROM and terminal placements uniformly.
	IntoVars   []*VarExpr
	IntoExport *ExportParam
	From       *From
	Where      *Where
	GroupBy    *GroupByClause
	Having     *Where
	Windows    WindowDefinitions
	Option     uint64
	// OrderByOriginalExprs is planner-internal metadata for a generated
	// projection whose derived-table columns must retain the original output
	// expression categories for ORDER BY duplicate-name resolution.
	OrderByOriginalExprs []Expr
	// OrderBySourceProbes is shared with generated grouping-set branches. Once
	// their real FROM scope is bound, it tells the outer ORDER BY whether a
	// potentially shadowed name denotes a source column or an output alias.
	OrderBySourceProbes map[string]*GroupingSetOrderSourceProbe
	// PaginationVisibleHeadings maps a generated carry projection's visible
	// prefix to the authored headings for view capture. It is never SQL syntax.
	PaginationVisibleHeadings []string
	// PaginationCarryProbes and PaginationCarryLookup are planner-only
	// metadata for a deferred input lookup in a nested ORDER subquery.
	// The subject binds a slot against its real FROM and the page consumes
	// the result by its internal alias; neither field is SQL syntax.
	PaginationCarryProbes []PaginationCarryProbe
	PaginationCarryLookup []PaginationCarryProbe
	// PaginationForwardProjectedCarry marks the synthetic WITH carrier,
	// whose star preserves the visible ordinals of its sole input.
	PaginationForwardProjectedCarry bool
}

// PaginationCarryProbe carries an original lookup identity. Ordinary
// subjects emit one of four disjoint internal headings; DISTINCT subjects
// instead publish only the ordinal of an already selected source column.
type PaginationCarryProbe struct {
	Database, Qualifier, Column                                   string
	ValueAlias, MissingAlias, AmbiguousAlias, AmbiguousTableAlias string
	ProjectedOnly                                                 bool
}

func (node *SelectClause) Format(ctx *FmtCtx) {
	ctx.WriteString("select ")
	if node.Distinct {
		ctx.WriteString("distinct ")
	}
	if node.Option != 0 {
		for i := uint64(1); i <= 10; i++ {
			opt := uint64(1 << i)
			//distinct printed already
			if opt == QuerySpecOptionDistinct || opt == QuerySpecOptionDistinctRow {
				continue
			}

			if node.Option&opt != 0 {
				ctx.WriteString(QuerySpecOptionNames[opt])
				ctx.WriteByte(' ')
			}
		}
	}
	node.Exprs.Format(ctx)
	if node.IntoExport != nil {
		ctx.WriteByte(' ')
		node.IntoExport.Format(ctx)
	} else if len(node.IntoVars) > 0 {
		ctx.WriteString(" into ")
		for i, variable := range node.IntoVars {
			if i > 0 {
				ctx.WriteString(", ")
			}
			variable.Format(ctx)
		}
	}
	if len(node.From.Tables) > 0 {
		canFrom := true
		als, ok := node.From.Tables[0].(*AliasedTableExpr)
		if ok {
			tbl, ok := als.Expr.(*TableName)
			if ok {
				if string(tbl.ObjectName) == "" {
					canFrom = false
				}
			}
		}
		if canFrom {
			ctx.WriteByte(' ')
			node.From.Format(ctx)
		}
	}
	if node.Where != nil {
		ctx.WriteByte(' ')
		node.Where.Format(ctx)
	}
	if node.GroupBy != nil {
		ctx.WriteByte(' ')
		node.GroupBy.Format(ctx)
	}
	if node.Having != nil {
		ctx.WriteByte(' ')
		node.Having.Format(ctx)
	}
	if len(node.Windows) > 0 {
		ctx.WriteString(" window ")
		node.Windows.Format(ctx)
	}
}

// SelectIntoVariables returns variables attached to the pre-FROM SELECT
// clause. It intentionally does not clear the clause field: tree formatting
// needs the original placement while the enclosing Select uses the same list
// for execution.
func SelectIntoVariables(stmt SelectStatement) []*VarExpr {
	vars, _, _ := SelectIntoVariablesForTopLevel(stmt)
	return vars
}

const MisplacedIntoClauseMessage = "Misplaced INTO clause, INTO is not allowed inside subqueries, and must be placed at end of UNION clauses."
const PerformIntoClauseMessage = "INTO is not allowed with PERFORM statements."

func SelectIntoVariablesForTopLevel(stmt SelectStatement) (vars []*VarExpr, deprecated bool, err string) {
	return selectIntoVariablesForTopLevel(stmt, false)
}

func selectIntoVariablesForTopLevel(stmt SelectStatement, insideUnion bool) (vars []*VarExpr, deprecated bool, err string) {
	switch node := stmt.(type) {
	case *Select:
		if len(node.IntoVars) > 0 {
			return node.IntoVars, insideUnion || node.DeprecatedInto, ""
		}
		vars, deprecated, err = selectIntoVariablesForTopLevel(node.Select, insideUnion)
		if err != "" {
			return nil, false, err
		}
		return vars, deprecated || node.DeprecatedInto, ""
	case *SelectClause:
		return node.IntoVars, insideUnion && len(node.IntoVars) > 0, ""
	case *ParenSelect:
		return selectIntoVariablesForTopLevel(node.Select, insideUnion)
	case *UnionClause:
		if selectTreeHasInto(node.Left) || selectTreeHasExport(node.Left) {
			return nil, false, MisplacedIntoClauseMessage
		}
		vars, deprecated, err = selectIntoVariablesForTopLevel(node.Right, true)
		if err != "" {
			return nil, false, err
		}
		if len(vars) > 0 {
			deprecated = true
		}
		return vars, deprecated, ""
	default:
		return nil, false, ""
	}
}

func SelectIntoActionConflict(stmt SelectStatement, suffix *SelectInto) bool {
	actions := 0
	if vars, _, _ := SelectIntoVariablesForTopLevel(stmt); len(vars) > 0 {
		actions++
	}
	if SelectIntoExport(stmt) != nil {
		actions++
	}
	if suffix != nil {
		if len(suffix.UserVars) > 0 {
			actions++
		}
		if suffix.Export != nil {
			actions++
		}
	}
	return actions > 1
}

func ValidateSelectIntoPlacement(stmt *Select) string {
	if stmt == nil {
		return ""
	}
	if stmt.IsPerform && (len(stmt.IntoVars) > 0 || selectTreeHasInto(stmt.Select)) {
		return PerformIntoClauseMessage
	}
	if withHasInto(stmt.With) ||
		selectStatementHasNestedInto(stmt.Select) ||
		timeWindowHasInto(stmt.TimeWindow) ||
		orderByHasInto(stmt.OrderBy) ||
		limitHasInto(stmt.Limit) {
		return MisplacedIntoClauseMessage
	}
	return ""
}

// ValidateSelectIntoNotAllowed validates a SELECT used as a source of an
// enclosing statement.  The source itself may own a direct user-variable
// assignment (INSERT ... SELECT ... INTO and CTAS ... SELECT ... INTO are
// accepted by MySQL), while nested assignments and SELECT ... INTO OUTFILE
// still have no owner in that context.
func ValidateSelectIntoNotAllowed(stmt *Select) string {
	if stmt == nil {
		return ""
	}
	if stmt.Ep != nil || selectTreeHasExport(stmt.Select) || withHasInto(stmt.With) ||
		selectStatementHasNestedInto(stmt.Select) || timeWindowHasInto(stmt.TimeWindow) ||
		orderByHasInto(stmt.OrderBy) || limitHasInto(stmt.Limit) {
		return MisplacedIntoClauseMessage
	}
	return ""
}

// ValidateSelectIntoEnclosingStatement applies the context-specific shape
// checks to statement forms which can contain a SELECT source.  The final
// statement-root validator invokes this after all trailing clauses have been
// attached.
func ValidateSelectIntoEnclosingStatement(stmt Statement) string {
	switch node := stmt.(type) {
	case *Select:
		if node.IsPerform {
			return ValidatePerformSelectIntoPlacement(node)
		}
		return ValidateSelectIntoPlacement(node)
	case *Insert:
		if err := ValidateSelectIntoNotAllowed(node.Rows); err != "" {
			return err
		}
		if withHasInto(node.With) || tableExprHasInto(node.Table) ||
			partitionValuesHaveInto(node.PartitionValues) {
			return MisplacedIntoClauseMessage
		}
		if updateExprsHaveInto(node.OnDuplicateUpdate) || selectExprsHaveInto(node.Returning) {
			return MisplacedIntoClauseMessage
		}
		return ""
	case *Replace:
		if err := ValidateSelectIntoNotAllowed(node.Rows); err != "" {
			return err
		}
		if tableExprHasInto(node.Table) || selectExprsHaveInto(node.Returning) {
			return MisplacedIntoClauseMessage
		}
		return ""
	case *Delete:
		if withHasInto(node.With) || tableExprsHaveInto(node.Tables) ||
			tableExprsHaveInto(node.TableRefs) || selectExprsHaveInto(node.Returning) ||
			(node.Where != nil && exprHasNestedInto(node.Where.Expr)) ||
			orderByHasInto(node.OrderBy) || limitHasInto(node.Limit) {
			return MisplacedIntoClauseMessage
		}
		return ""
	case *Update:
		if withHasInto(node.With) || tableExprsHaveInto(node.Tables) ||
			(node.From != nil && tableExprsHaveInto(node.From.Tables)) ||
			updateExprsHaveInto(node.Exprs) || selectExprsHaveInto(node.Returning) ||
			(node.Where != nil && exprHasNestedInto(node.Where.Expr)) ||
			orderByHasInto(node.OrderBy) || limitHasInto(node.Limit) {
			return MisplacedIntoClauseMessage
		}
		return ""
	default:
		return ""
	}
}

// ValidateSelectIntoStatementRoot applies the ownership rule after the full
// statement has been assembled.  Grammar productions historically validated
// a SELECT source before INSERT/REPLACE RETURNING and ON DUPLICATE clauses
// were attached, and a number of statement roots had no validation at all.
// Keeping this final boundary exhaustive prevents nested assignments from
// being silently discarded while retaining the MySQL-supported direct source
// forms.
func ValidateSelectIntoStatementRoot(stmt Statement) string {
	switch node := stmt.(type) {
	case *Select:
		if node.IsPerform {
			return ValidatePerformSelectIntoPlacement(node)
		}
		return ValidateSelectIntoPlacement(node)
	case *ValuesStatement:
		return ValidateValuesIntoPlacement(node)
	case *Insert:
		return ValidateSelectIntoEnclosingStatement(node)
	case *Replace:
		return ValidateSelectIntoEnclosingStatement(node)
	case *Delete:
		return ValidateSelectIntoEnclosingStatement(node)
	case *Update:
		return ValidateSelectIntoEnclosingStatement(node)
	case *CreateView:
		if node.AsSource != nil && selectStatementHasInto(node.AsSource) {
			return MisplacedIntoClauseMessage
		}
	case *CreateTable:
		if node.AsSource != nil {
			return ValidateSelectIntoNotAllowed(node.AsSource)
		}
	case *ExplainStmt:
		return ValidateSelectIntoStatementRoot(node.explainImpl.Statement)
	case *ExplainAnalyze:
		return ValidateSelectIntoStatementRoot(node.explainImpl.Statement)
	case *ExplainPhyPlan:
		return ValidateSelectIntoStatementRoot(node.explainImpl.Statement)
	case *CompoundStmt:
		for _, child := range node.Stmts {
			if err := ValidateSelectIntoStatementRoot(child); err != "" {
				return err
			}
		}
	case *SetVar:
		for _, assignment := range node.Assignments {
			// A nested user-variable assignment has no owner in SET and must
			// be rejected.  INTO OUTFILE is deliberately left to the existing
			// planner diagnostic; it is a distinct export action and is kept
			// valid by the expression-value path used by SET tests.
			if assignment != nil && (exprHasUserVariableInto(assignment.Value) ||
				exprHasUserVariableInto(assignment.Reserved)) {
				return MisplacedIntoClauseMessage
			}
		}
	case *Do:
		for _, item := range node.Exprs {
			if exprHasNestedInto(item.Expr) {
				return MisplacedIntoClauseMessage
			}
		}
	case *CallStmt:
		if exprsHaveInto(node.Args) {
			return MisplacedIntoClauseMessage
		}
	case *ShowTables:
		if node.Like != nil && exprHasNestedInto(node.Like) ||
			(node.Where != nil && exprHasNestedInto(node.Where.Expr)) {
			return MisplacedIntoClauseMessage
		}
	default:
		// SET, DO, CALL, SHOW predicates, and other statement roots do not
		// provide an owner for a SELECT assignment.  Reflection is deliberate
		// here: it follows every AST field, including newly added statement
		// forms, instead of another incomplete type switch.
		if selectTreeHasUserVariableInto(reflect.ValueOf(stmt)) {
			return MisplacedIntoClauseMessage
		}
	}
	return ""
}

func updateExprsHaveInto(exprs UpdateExprs) bool {
	for _, expr := range exprs {
		if expr != nil && exprHasNestedInto(expr.Expr) {
			return true
		}
	}
	return false
}

func partitionValuesHaveInto(values PartitionValues) bool {
	for _, value := range values {
		if value.Expr != nil && exprHasNestedInto(value.Expr) {
			return true
		}
	}
	return false
}

func ValidateValuesIntoPlacement(stmt *ValuesStatement) string {
	if stmt == nil {
		return ""
	}
	for _, row := range stmt.Rows {
		if exprsHaveInto(row) {
			return MisplacedIntoClauseMessage
		}
	}
	if orderByHasInto(stmt.OrderBy) || limitHasInto(stmt.Limit) {
		return MisplacedIntoClauseMessage
	}
	return ""
}

func ValidatePerformSelectIntoPlacement(stmt *Select) string {
	if stmt == nil {
		return ""
	}
	if selectTreeHasUserVariableInto(reflect.ValueOf(stmt)) {
		return PerformIntoClauseMessage
	}
	return ""
}

func selectTreeHasUserVariableInto(value reflect.Value) bool {
	if !value.IsValid() {
		return false
	}
	if value.Kind() == reflect.Interface || value.Kind() == reflect.Pointer {
		if value.IsNil() {
			return false
		}
		if value.CanInterface() {
			switch node := value.Interface().(type) {
			case *Select:
				if len(node.IntoVars) > 0 {
					return true
				}
			case *SelectClause:
				if len(node.IntoVars) > 0 {
					return true
				}
			case Expr:
				// Expression nodes may own private child fields (for example
				// SampleExpr.columns).  Once the expression is interfaceable,
				// use the user-variable-only expression traversal instead of
				// reflecting through those private fields, which are not
				// interfaceable.  EXPORT clauses are handled by the enclosing
				// statement validators and must not make PERFORM report the
				// user-variable error.
				return exprHasUserVariableInto(node)
			}
		}
		return selectTreeHasUserVariableInto(value.Elem())
	}

	switch value.Kind() {
	case reflect.Struct:
		for i := 0; i < value.NumField(); i++ {
			if selectTreeHasUserVariableInto(value.Field(i)) {
				return true
			}
		}
	case reflect.Slice, reflect.Array:
		for i := 0; i < value.Len(); i++ {
			if selectTreeHasUserVariableInto(value.Index(i)) {
				return true
			}
		}
	}
	return false
}

func withHasInto(with *With) bool {
	if with == nil {
		return false
	}
	for _, cte := range with.CTEs {
		if cte != nil && statementHasInto(cte.Stmt) {
			return true
		}
	}
	return false
}

func statementHasInto(stmt Statement) bool {
	switch node := stmt.(type) {
	case *Select:
		return len(node.IntoVars) > 0 || node.Ep != nil ||
			withHasInto(node.With) || selectTreeHasInto(node.Select) ||
			selectTreeHasExport(node.Select) || selectStatementHasNestedInto(node.Select) ||
			timeWindowHasInto(node.TimeWindow) || orderByHasInto(node.OrderBy) ||
			limitHasInto(node.Limit)
	case *ValuesStatement:
		return ValidateValuesIntoPlacement(node) != ""
	default:
		return false
	}
}

func selectStatementHasNestedInto(stmt SelectStatement) bool {
	switch node := stmt.(type) {
	case *Select:
		return withHasInto(node.With) ||
			selectStatementHasNestedInto(node.Select) ||
			timeWindowHasInto(node.TimeWindow) ||
			orderByHasInto(node.OrderBy) ||
			limitHasInto(node.Limit)
	case *SelectClause:
		if selectExprsHaveInto(node.Exprs) {
			return true
		}
		if node.From != nil && tableExprsHaveInto(node.From.Tables) {
			return true
		}
		if node.Where != nil && exprHasNestedInto(node.Where.Expr) {
			return true
		}
		if node.Having != nil && exprHasNestedInto(node.Having.Expr) {
			return true
		}
		if groupByHasInto(node.GroupBy) {
			return true
		}
		return windowDefinitionsHaveInto(node.Windows)
	case *ParenSelect:
		return selectStatementHasNestedInto(node.Select)
	case *UnionClause:
		return selectStatementHasNestedInto(node.Left) || selectStatementHasNestedInto(node.Right)
	case *ValuesClause:
		for _, row := range node.Rows {
			if exprsHaveInto(row) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func selectExprsHaveInto(exprs SelectExprs) bool {
	for _, expr := range exprs {
		if exprHasNestedInto(expr.Expr) {
			return true
		}
	}
	return false
}

func tableExprsHaveInto(exprs TableExprs) bool {
	for _, expr := range exprs {
		if tableExprHasInto(expr) {
			return true
		}
	}
	return false
}

func tableExprHasInto(expr TableExpr) bool {
	switch node := expr.(type) {
	case nil:
		return false
	case *Subquery:
		return selectStatementHasInto(node.Select)
	case *AliasedTableExpr:
		return tableExprHasInto(node.Expr)
	case *ParenTableExpr:
		return tableExprHasInto(node.Expr)
	case *UnpivotTableExpr:
		return tableExprHasInto(node.Source)
	case *JoinTableExpr:
		return tableExprHasInto(node.Left) || tableExprHasInto(node.Right) || joinCondHasInto(node.Cond)
	case *ApplyTableExpr:
		return tableExprHasInto(node.Left) || tableExprHasInto(node.Right)
	case *TableFunction:
		return exprHasNestedInto(node.Func) ||
			(node.SelectStmt != nil && selectStatementHasInto(node.SelectStmt))
	case *TableName:
		if node.AtTsExpr != nil && exprHasNestedInto(node.AtTsExpr.Expr) {
			return true
		}
		if node.IcebergRef != nil {
			return exprHasNestedInto(node.IcebergRef.Snapshot) ||
				exprHasNestedInto(node.IcebergRef.Timestamp)
		}
		return false
	case *StatementSource:
		return statementHasInto(node.Statement)
	case SelectStatement:
		return selectStatementHasInto(node)
	default:
		return false
	}
}

func joinCondHasInto(cond JoinCond) bool {
	switch node := cond.(type) {
	case nil:
		return false
	case *OnJoinCond:
		return exprHasNestedInto(node.Expr)
	default:
		return false
	}
}

func groupByHasInto(groupBy *GroupByClause) bool {
	if groupBy == nil {
		return false
	}
	for _, exprs := range groupBy.GroupByExprsList {
		if exprsHaveInto(exprs) {
			return true
		}
	}
	return exprsHaveInto(groupBy.GroupingSet)
}

func orderByHasInto(orderBy OrderBy) bool {
	for _, order := range orderBy {
		if order != nil && exprHasNestedInto(order.Expr) {
			return true
		}
	}
	return false
}

func limitHasInto(limit *Limit) bool {
	return limit != nil && (exprHasNestedInto(limit.Offset) || exprHasNestedInto(limit.Count))
}

func timeWindowHasInto(timeWindow *TimeWindow) bool {
	if timeWindow == nil {
		return false
	}
	if timeWindow.Interval != nil && exprHasNestedInto(timeWindow.Interval.Val) {
		return true
	}
	if timeWindow.Sliding != nil && exprHasNestedInto(timeWindow.Sliding.Val) {
		return true
	}
	return timeWindow.Fill != nil && exprHasNestedInto(timeWindow.Fill.Val)
}

func exprsHaveInto(exprs Exprs) bool {
	for _, expr := range exprs {
		if exprHasNestedInto(expr) {
			return true
		}
	}
	return false
}

// The generic SELECT-into checks distinguish a user-variable assignment from
// an INTO OUTFILE export.  PERFORM uses that distinction: a nested user
// variable has no owner and must be rejected by the parser, while a nested
// export is retained for the planner's existing PERFORM-specific diagnostic.
// Keep this traversal separate from exprHasNestedInto so private expression
// fields (notably SampleExpr.columns) are still visited without treating an
// export as a user-variable assignment.
func withHasUserVariableInto(with *With) bool {
	if with == nil {
		return false
	}
	for _, cte := range with.CTEs {
		if cte != nil && statementHasUserVariableInto(cte.Stmt) {
			return true
		}
	}
	return false
}

func statementHasUserVariableInto(stmt Statement) bool {
	switch node := stmt.(type) {
	case *Select:
		return selectStatementHasUserVariableInto(node)
	case *ValuesStatement:
		for _, row := range node.Rows {
			if exprsHaveUserVariableInto(row) {
				return true
			}
		}
	}
	return false
}

func selectStatementHasUserVariableInto(stmt SelectStatement) bool {
	switch node := stmt.(type) {
	case *Select:
		return len(node.IntoVars) > 0 ||
			withHasUserVariableInto(node.With) ||
			selectStatementHasUserVariableInto(node.Select) ||
			timeWindowHasUserVariableInto(node.TimeWindow) ||
			orderByHasUserVariableInto(node.OrderBy) ||
			limitHasUserVariableInto(node.Limit)
	case *SelectClause:
		if len(node.IntoVars) > 0 || selectExprsHaveUserVariableInto(node.Exprs) {
			return true
		}
		if node.From != nil && tableExprsHaveUserVariableInto(node.From.Tables) {
			return true
		}
		if node.Where != nil && exprHasUserVariableInto(node.Where.Expr) {
			return true
		}
		if node.Having != nil && exprHasUserVariableInto(node.Having.Expr) {
			return true
		}
		return groupByHasUserVariableInto(node.GroupBy) ||
			windowDefinitionsHaveUserVariableInto(node.Windows)
	case *ParenSelect:
		return selectStatementHasUserVariableInto(node.Select)
	case *UnionClause:
		return selectStatementHasUserVariableInto(node.Left) ||
			selectStatementHasUserVariableInto(node.Right)
	case *ValuesClause:
		for _, row := range node.Rows {
			if exprsHaveUserVariableInto(row) {
				return true
			}
		}
	}
	return false
}

func selectExprsHaveUserVariableInto(exprs SelectExprs) bool {
	for _, expr := range exprs {
		if exprHasUserVariableInto(expr.Expr) {
			return true
		}
	}
	return false
}

func tableExprsHaveUserVariableInto(exprs TableExprs) bool {
	for _, expr := range exprs {
		if tableExprHasUserVariableInto(expr) {
			return true
		}
	}
	return false
}

func tableExprHasUserVariableInto(expr TableExpr) bool {
	switch node := expr.(type) {
	case nil:
		return false
	case *Subquery:
		return selectStatementHasUserVariableInto(node.Select)
	case *AliasedTableExpr:
		return tableExprHasUserVariableInto(node.Expr)
	case *ParenTableExpr:
		return tableExprHasUserVariableInto(node.Expr)
	case *UnpivotTableExpr:
		return tableExprHasUserVariableInto(node.Source)
	case *JoinTableExpr:
		return tableExprHasUserVariableInto(node.Left) ||
			tableExprHasUserVariableInto(node.Right) ||
			joinCondHasUserVariableInto(node.Cond)
	case *ApplyTableExpr:
		return tableExprHasUserVariableInto(node.Left) ||
			tableExprHasUserVariableInto(node.Right)
	case *TableFunction:
		return exprHasUserVariableInto(node.Func) ||
			(node.SelectStmt != nil && selectStatementHasUserVariableInto(node.SelectStmt))
	case *TableName:
		if node.AtTsExpr != nil && exprHasUserVariableInto(node.AtTsExpr.Expr) {
			return true
		}
		if node.IcebergRef != nil {
			return exprHasUserVariableInto(node.IcebergRef.Snapshot) ||
				exprHasUserVariableInto(node.IcebergRef.Timestamp)
		}
		return false
	case *StatementSource:
		return statementHasUserVariableInto(node.Statement)
	case SelectStatement:
		return selectStatementHasUserVariableInto(node)
	}
	return false
}

func joinCondHasUserVariableInto(cond JoinCond) bool {
	switch node := cond.(type) {
	case *OnJoinCond:
		return exprHasUserVariableInto(node.Expr)
	}
	return false
}

func groupByHasUserVariableInto(groupBy *GroupByClause) bool {
	if groupBy == nil {
		return false
	}
	for _, exprs := range groupBy.GroupByExprsList {
		if exprsHaveUserVariableInto(exprs) {
			return true
		}
	}
	return exprsHaveUserVariableInto(groupBy.GroupingSet)
}

func orderByHasUserVariableInto(orderBy OrderBy) bool {
	for _, order := range orderBy {
		if order != nil && exprHasUserVariableInto(order.Expr) {
			return true
		}
	}
	return false
}

func limitHasUserVariableInto(limit *Limit) bool {
	return limit != nil && (exprHasUserVariableInto(limit.Offset) ||
		exprHasUserVariableInto(limit.Count))
}

func timeWindowHasUserVariableInto(timeWindow *TimeWindow) bool {
	if timeWindow == nil {
		return false
	}
	if timeWindow.Interval != nil && exprHasUserVariableInto(timeWindow.Interval.Val) {
		return true
	}
	if timeWindow.Sliding != nil && exprHasUserVariableInto(timeWindow.Sliding.Val) {
		return true
	}
	return timeWindow.Fill != nil && exprHasUserVariableInto(timeWindow.Fill.Val)
}

func exprsHaveUserVariableInto(exprs Exprs) bool {
	for _, expr := range exprs {
		if exprHasUserVariableInto(expr) {
			return true
		}
	}
	return false
}

func frameHasUserVariableInto(frame *FrameClause) bool {
	if frame == nil {
		return false
	}
	return frameBoundHasUserVariableInto(frame.Start) ||
		frameBoundHasUserVariableInto(frame.End)
}

func frameBoundHasUserVariableInto(bound *FrameBound) bool {
	return bound != nil && exprHasUserVariableInto(bound.Expr)
}

func windowDefinitionsHaveUserVariableInto(definitions WindowDefinitions) bool {
	for _, definition := range definitions {
		if definition == nil || definition.Spec == nil {
			continue
		}
		if exprsHaveUserVariableInto(definition.Spec.PartitionBy) ||
			orderByHasUserVariableInto(definition.Spec.OrderBy) ||
			frameHasUserVariableInto(definition.Spec.Frame) {
			return true
		}
	}
	return false
}

func exprHasUserVariableInto(expr Expr) bool {
	switch node := expr.(type) {
	case nil:
		return false
	case *Subquery:
		return selectStatementHasUserVariableInto(node.Select)
	case *ParenExpr:
		return exprHasUserVariableInto(node.Expr)
	case *BinaryExpr:
		return exprHasUserVariableInto(node.Left) || exprHasUserVariableInto(node.Right)
	case *UnaryExpr:
		return exprHasUserVariableInto(node.Expr)
	case *ComparisonExpr:
		return exprHasUserVariableInto(node.Left) ||
			exprHasUserVariableInto(node.Right) ||
			exprHasUserVariableInto(node.Escape)
	case *AndExpr:
		return exprHasUserVariableInto(node.Left) || exprHasUserVariableInto(node.Right)
	case *XorExpr:
		return exprHasUserVariableInto(node.Left) || exprHasUserVariableInto(node.Right)
	case *OrExpr:
		return exprHasUserVariableInto(node.Left) || exprHasUserVariableInto(node.Right)
	case *NotExpr:
		return exprHasUserVariableInto(node.Expr)
	case *IsNullExpr:
		return exprHasUserVariableInto(node.Expr)
	case *IsNotNullExpr:
		return exprHasUserVariableInto(node.Expr)
	case *IsUnknownExpr:
		return exprHasUserVariableInto(node.Expr)
	case *IsNotUnknownExpr:
		return exprHasUserVariableInto(node.Expr)
	case *IsTrueExpr:
		return exprHasUserVariableInto(node.Expr)
	case *IsNotTrueExpr:
		return exprHasUserVariableInto(node.Expr)
	case *IsFalseExpr:
		return exprHasUserVariableInto(node.Expr)
	case *IsNotFalseExpr:
		return exprHasUserVariableInto(node.Expr)
	case *FuncExpr:
		if exprsHaveUserVariableInto(node.Exprs) ||
			orderByHasUserVariableInto(node.OrderBy) {
			return true
		}
		if node.WindowSpec != nil {
			return exprsHaveUserVariableInto(node.WindowSpec.PartitionBy) ||
				orderByHasUserVariableInto(node.WindowSpec.OrderBy) ||
				frameHasUserVariableInto(node.WindowSpec.Frame)
		}
		return false
	case *SerialExtractExpr:
		return exprHasUserVariableInto(node.SerialExpr) ||
			exprHasUserVariableInto(node.IndexExpr)
	case *CastExpr:
		return exprHasUserVariableInto(node.Expr)
	case *CollateExpr:
		return exprHasUserVariableInto(node.Expr)
	case *BitCastExpr:
		return exprHasUserVariableInto(node.Expr)
	case *Tuple:
		return exprsHaveUserVariableInto(node.Exprs)
	case *RangeCond:
		return exprHasUserVariableInto(node.Left) ||
			exprHasUserVariableInto(node.From) ||
			exprHasUserVariableInto(node.To)
	case *CaseExpr:
		if exprHasUserVariableInto(node.Expr) || exprHasUserVariableInto(node.Else) {
			return true
		}
		for _, when := range node.Whens {
			if when != nil && (exprHasUserVariableInto(when.Cond) ||
				exprHasUserVariableInto(when.Val)) {
				return true
			}
		}
		return false
	case *IntervalExpr:
		return exprHasUserVariableInto(node.Expr)
	case *DefaultVal:
		return exprHasUserVariableInto(node.Expr)
	case *DefaultFunc:
		return false
	case *UpdateVal:
		return false
	case *SampleExpr:
		return exprsHaveUserVariableInto(node.columns)
	case *FullTextMatchExpr:
		if exprHasUserVariableInto(node.Pattern) {
			return true
		}
		for _, keyPart := range node.KeyParts {
			if keyPart != nil && (exprHasUserVariableInto(keyPart.ColName) ||
				exprHasUserVariableInto(keyPart.Expr)) {
				return true
			}
		}
	}
	return false
}

func exprHasNestedInto(expr Expr) bool {
	switch node := expr.(type) {
	case nil:
		return false
	case *Subquery:
		return selectStatementHasInto(node.Select)
	case *ParenExpr:
		return exprHasNestedInto(node.Expr)
	case *BinaryExpr:
		return exprHasNestedInto(node.Left) || exprHasNestedInto(node.Right)
	case *UnaryExpr:
		return exprHasNestedInto(node.Expr)
	case *ComparisonExpr:
		return exprHasNestedInto(node.Left) || exprHasNestedInto(node.Right) || exprHasNestedInto(node.Escape)
	case *AndExpr:
		return exprHasNestedInto(node.Left) || exprHasNestedInto(node.Right)
	case *XorExpr:
		return exprHasNestedInto(node.Left) || exprHasNestedInto(node.Right)
	case *OrExpr:
		return exprHasNestedInto(node.Left) || exprHasNestedInto(node.Right)
	case *NotExpr:
		return exprHasNestedInto(node.Expr)
	case *IsNullExpr:
		return exprHasNestedInto(node.Expr)
	case *IsNotNullExpr:
		return exprHasNestedInto(node.Expr)
	case *IsUnknownExpr:
		return exprHasNestedInto(node.Expr)
	case *IsNotUnknownExpr:
		return exprHasNestedInto(node.Expr)
	case *IsTrueExpr:
		return exprHasNestedInto(node.Expr)
	case *IsNotTrueExpr:
		return exprHasNestedInto(node.Expr)
	case *IsFalseExpr:
		return exprHasNestedInto(node.Expr)
	case *IsNotFalseExpr:
		return exprHasNestedInto(node.Expr)
	case *FuncExpr:
		if exprsHaveInto(node.Exprs) || orderByHasInto(node.OrderBy) {
			return true
		}
		if node.WindowSpec != nil {
			return exprsHaveInto(node.WindowSpec.PartitionBy) ||
				orderByHasInto(node.WindowSpec.OrderBy) ||
				frameHasInto(node.WindowSpec.Frame)
		}
		return false
	case *SerialExtractExpr:
		return exprHasNestedInto(node.SerialExpr) || exprHasNestedInto(node.IndexExpr)
	case *CastExpr:
		return exprHasNestedInto(node.Expr)
	case *CollateExpr:
		return exprHasNestedInto(node.Expr)
	case *BitCastExpr:
		return exprHasNestedInto(node.Expr)
	case *Tuple:
		return exprsHaveInto(node.Exprs)
	case *RangeCond:
		return exprHasNestedInto(node.Left) || exprHasNestedInto(node.From) || exprHasNestedInto(node.To)
	case *CaseExpr:
		if exprHasNestedInto(node.Expr) || exprHasNestedInto(node.Else) {
			return true
		}
		for _, when := range node.Whens {
			if when != nil && (exprHasNestedInto(when.Cond) || exprHasNestedInto(when.Val)) {
				return true
			}
		}
		return false
	case *IntervalExpr:
		return exprHasNestedInto(node.Expr)
	case *DefaultVal:
		return exprHasNestedInto(node.Expr)
	case *DefaultFunc:
		return false
	case *UpdateVal:
		return false
	case *SampleExpr:
		return exprsHaveInto(node.columns)
	case *FullTextMatchExpr:
		if exprHasNestedInto(node.Pattern) {
			return true
		}
		for _, keyPart := range node.KeyParts {
			if keyPart != nil && (exprHasNestedInto(keyPart.ColName) || exprHasNestedInto(keyPart.Expr)) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func frameHasInto(frame *FrameClause) bool {
	if frame == nil {
		return false
	}
	return frameBoundHasInto(frame.Start) || frameBoundHasInto(frame.End)
}

func frameBoundHasInto(bound *FrameBound) bool {
	return bound != nil && exprHasNestedInto(bound.Expr)
}

func windowDefinitionsHaveInto(definitions WindowDefinitions) bool {
	for _, definition := range definitions {
		if definition == nil || definition.Spec == nil {
			continue
		}
		if exprsHaveInto(definition.Spec.PartitionBy) ||
			orderByHasInto(definition.Spec.OrderBy) ||
			frameHasInto(definition.Spec.Frame) {
			return true
		}
	}
	return false
}

func selectStatementHasInto(stmt SelectStatement) bool {
	return selectTreeHasInto(stmt) || selectTreeHasExport(stmt) || selectStatementHasNestedInto(stmt)
}

func selectTreeHasInto(stmt SelectStatement) bool {
	switch node := stmt.(type) {
	case *Select:
		return len(node.IntoVars) > 0 || selectTreeHasInto(node.Select)
	case *SelectClause:
		return len(node.IntoVars) > 0
	case *ParenSelect:
		return selectTreeHasInto(node.Select)
	case *UnionClause:
		return selectTreeHasInto(node.Left) || selectTreeHasInto(node.Right)
	default:
		return false
	}
}

func SelectIntoExport(stmt SelectStatement) *ExportParam {
	return selectIntoExportForTopLevel(stmt)
}

func selectIntoExportForTopLevel(stmt SelectStatement) *ExportParam {
	switch node := stmt.(type) {
	case *Select:
		if node.Ep != nil {
			return node.Ep
		}
		return selectIntoExportForTopLevel(node.Select)
	case *SelectClause:
		return node.IntoExport
	case *ParenSelect:
		return selectIntoExportForTopLevel(node.Select)
	case *UnionClause:
		if selectTreeHasExport(node.Left) {
			return nil
		}
		return selectIntoExportForTopLevel(node.Right)
	default:
		return nil
	}
}

func selectTreeHasExport(stmt SelectStatement) bool {
	switch node := stmt.(type) {
	case *Select:
		return node.Ep != nil || selectTreeHasExport(node.Select)
	case *SelectClause:
		return node.IntoExport != nil
	case *ParenSelect:
		return selectTreeHasExport(node.Select)
	case *UnionClause:
		return selectTreeHasExport(node.Left) || selectTreeHasExport(node.Right)
	default:
		return false
	}
}

func SelectIntoExportOr(stmt SelectStatement, fallback *ExportParam) *ExportParam {
	if export := SelectIntoExport(stmt); export != nil {
		return export
	}
	return fallback
}

func (node *SelectClause) GetStatementType() string { return "Select" }
func (node *SelectClause) GetQueryType() string     { return QueryTypeDQL }

// WHERE or HAVING clause.
type Where struct {
	Type         string
	RollupHaving bool
	Expr         Expr
}

func (node *Where) Format(ctx *FmtCtx) {
	ctx.WriteString(node.Type)
	ctx.WriteByte(' ')
	node.Expr.Format(ctx)
}

const (
	AstWhere  = "where"
	AstHaving = "having"
)

func NewWhere(e Expr) *Where {
	return &Where{Expr: e}
}

// SELECT expressions.
type SelectExprs []SelectExpr

func (node *SelectExprs) Format(ctx *FmtCtx) {
	for i, n := range *node {
		if i > 0 {
			ctx.WriteString(", ")
		}
		n.Format(ctx)
	}
}

// a SELECT expression.
type SelectExpr struct {
	exprImpl
	Expr Expr
	As   *CStr
	// ImplicitOutput is set by the planner when it rewrites Expr in a way that
	// changes the name of an item without an alias. It lives here because
	// binding copies select items, and every copy must keep the name.
	ImplicitOutput ImplicitSelectOutput
}

// ImplicitSelectOutput is the planner's record of the name that a select item
// without an alias had before its expression was rewritten.
type ImplicitSelectOutput interface {
	ImplicitHeading() string
}

func (node *SelectExpr) Format(ctx *FmtCtx) {
	start := ctx.Len()
	node.Expr.Format(ctx)
	if node.As != nil && !node.As.Empty() {
		ctx.WriteString(" as ")
		ctx.WriteIdentifier(Identifier(node.As.Origin()))
	} else if ctx.viewDefinition {
		// Every query block is formatted through SelectExpr, including CTEs,
		// UNION branches and subqueries. Preserve its original implicit name
		// when canonical literal/identifier rendering would change that name.
		if heading, ok := viewOutputHeading(node.Expr); ok && heading != ctx.String()[start:] {
			ctx.WriteString(" as ")
			ctx.WriteIdentifier(Identifier(heading))
		}
	}
}

// a GROUP BY clause.
type GroupByClause struct {
	GroupByExprsList []Exprs
	GroupingSet      Exprs
	Apart            bool
	// The next four fields are planner-internal metadata for generated
	// grouping-set branches. They keep hidden ORDER BY expressions and bound
	// output identity in the original FROM scope.
	GroupingSetOrderHiddenCount  int
	GroupingSetOrderAliases      map[string][]Expr
	GroupingSetOrderSourceProbes map[string]*GroupingSetOrderSourceProbe
	PreserveOrderSemanticKeys    bool
	Cube                         bool
	GroupingSets                 bool
	Rollup                       bool
}

// GroupingSetOrderSourceProbe defers an otherwise unknowable name-resolution
// choice until a generated branch has bound its real FROM scope.
type GroupingSetOrderSourceProbe struct {
	FallbackName string
	Resolved     bool
	SourceFound  bool
}

func (node *GroupByClause) Format(ctx *FmtCtx) {
	if node.Apart {
		if len(node.GroupingSet) == 0 {
			return
		}
		ctx.WriteString("group by ")
		node.GroupingSet.Format(ctx)
		return
	}
	if node.Cube {
		ctx.WriteString("group by cube(")
		if len(node.GroupByExprsList) > 0 {
			node.GroupByExprsList[0].Format(ctx)
		}
		ctx.WriteByte(')')
		return
	}
	if node.GroupingSets {
		ctx.WriteString("group by grouping sets (")
		for i, list := range node.GroupByExprsList {
			if i > 0 {
				ctx.WriteString(", ")
			}
			ctx.WriteByte('(')
			list.Format(ctx)
			ctx.WriteByte(')')
		}
		ctx.WriteByte(')')
		return
	}

	prefix := "group by "
	for _, list := range node.GroupByExprsList {
		for _, n := range list {
			ctx.WriteString(prefix)
			n.Format(ctx)
			prefix = ", "
		}
	}
	if node.Rollup {
		ctx.WriteString(" with rollup")
	}
}

const (
	JOIN_TYPE_FULL          = "FULL"
	JOIN_TYPE_LEFT          = "LEFT"
	JOIN_TYPE_RIGHT         = "RIGHT"
	JOIN_TYPE_CROSS         = "CROSS"
	JOIN_TYPE_INNER         = "INNER"
	JOIN_TYPE_STRAIGHT      = "STRAIGHT_JOIN"
	JOIN_TYPE_NATURAL       = "NATURAL"
	JOIN_TYPE_NATURAL_LEFT  = "NATURAL LEFT"
	JOIN_TYPE_NATURAL_RIGHT = "NATURAL RIGHT"
	JOIN_TYPE_NATURAL_FULL  = "NATURAL FULL"
	JOIN_TYPE_CENTROIDX     = "CENTROIDX"
	JOIN_TYPE_DEDUP         = "DEDUP"
	JOIN_TYPE_ASOF          = "ASOF"
	JOIN_TYPE_ASOF_LEFT     = "ASOF LEFT"
)

// the table expression
type TableExpr interface {
	NodeFormatter
}

var _ TableExpr = &Subquery{}

type JoinTableExpr struct {
	TableExpr
	JoinType  string
	Left      TableExpr
	Right     TableExpr
	Cond      JoinCond
	Option    string
	Tolerance Expr
}

func (node *JoinTableExpr) Format(ctx *FmtCtx) {
	if node.Left != nil {
		node.Left.Format(ctx)
	}
	if node.JoinType != "" && node.Right != nil {
		ctx.WriteByte(' ')
		if node.JoinType == JOIN_TYPE_CENTROIDX {
			ctx.WriteString(strings.ToLower(node.JoinType))
			opt, err := ParseCentroidxOption(node.Option)
			if err != nil {
				opt = CentroidxOption{OpType: node.Option}
			}
			opt.format(ctx)
		} else {
			ctx.WriteString(strings.ToLower(node.JoinType))
		}
	}
	if node.JoinType != JOIN_TYPE_STRAIGHT && node.Right != nil {
		ctx.WriteByte(' ')
		ctx.WriteString("join")
	}
	if node.Right != nil {
		ctx.WriteByte(' ')
		// JOIN parses left-associatively. Keep the right subtree grouped so
		// reparsing a stored view preserves both the join order and conditions.
		_, rightIsJoin := node.Right.(*JoinTableExpr)
		if rightIsJoin {
			ctx.WriteByte('(')
		}
		node.Right.Format(ctx)
		if rightIsJoin {
			ctx.WriteByte(')')
		}
	}
	if node.Cond != nil {
		ctx.WriteByte(' ')
		node.Cond.Format(ctx)
	}
	if node.Tolerance != nil {
		ctx.WriteString(" tolerance ")
		node.Tolerance.Format(ctx)
	}
}

func NewJoinTableExpr(jt string, l, r TableExpr, jc JoinCond) *JoinTableExpr {
	return &JoinTableExpr{
		JoinType: jt,
		Left:     l,
		Right:    r,
		Cond:     jc,
	}
}

// the join condition.
type JoinCond interface {
	NodeFormatter
}

// the NATURAL join condition
type NaturalJoinCond struct {
	JoinCond
}

func (node *NaturalJoinCond) Format(ctx *FmtCtx) {
	ctx.WriteString("natural")
}

func NewNaturalJoinCond() *NaturalJoinCond {
	return &NaturalJoinCond{}
}

// the ON condition for join
type OnJoinCond struct {
	JoinCond
	Expr Expr
}

func (node *OnJoinCond) Format(ctx *FmtCtx) {
	ctx.WriteString("on ")
	node.Expr.Format(ctx)
}

func NewOnJoinCond(e Expr) *OnJoinCond {
	return &OnJoinCond{Expr: e}
}

// the USING condition
type UsingJoinCond struct {
	JoinCond
	Cols IdentifierList
}

func (node *UsingJoinCond) Format(ctx *FmtCtx) {
	ctx.WriteString("using (")
	node.Cols.Format(ctx)
	ctx.WriteByte(')')
}

func NewUsingJoinCond(c IdentifierList) *UsingJoinCond {
	return &UsingJoinCond{Cols: c}
}

const (
	APPLY_TYPE_CROSS = "CROSS APPLY"
	APPLY_TYPE_OUTER = "OUTER APPLY"
)

type ApplyTableExpr struct {
	TableExpr
	ApplyType string
	Left      TableExpr
	Right     TableExpr
}

type ApplyCond interface {
	NodeFormatter
}

func (node *ApplyTableExpr) Format(ctx *FmtCtx) {
	node.Left.Format(ctx)
	ctx.WriteByte(' ')
	ctx.WriteString(strings.ToLower(node.ApplyType))
	ctx.WriteByte(' ')
	node.Right.Format(ctx)
}

// the parenthesized TableExpr.
type ParenTableExpr struct {
	TableExpr
	Expr TableExpr
}

func (node *ParenTableExpr) Format(ctx *FmtCtx) {
	ctx.WriteByte('(')
	node.Expr.Format(ctx)
	ctx.WriteByte(')')
}

func NewParenTableExpr(e TableExpr) *ParenTableExpr {
	return &ParenTableExpr{Expr: e}
}

// The alias, optionally with a column list:
// "AS name" or "AS name(col1, col2)".
type AliasClause struct {
	NodeFormatter
	Alias Identifier
	Cols  IdentifierList
}

func (node *AliasClause) Format(ctx *FmtCtx) {
	if node.Alias != "" {
		ctx.WriteIdentifier(node.Alias)
	}
	if node.Cols != nil {
		ctx.WriteByte('(')
		node.Cols.Format(ctx)
		ctx.WriteByte(')')
	}
}

// the table expression coupled with an optional alias.
type AliasedTableExpr struct {
	TableExpr
	Expr       TableExpr
	As         AliasClause
	IndexHints []*IndexHint
}

func (node *AliasedTableExpr) Format(ctx *FmtCtx) {
	if ctx.visitQueryAlias != nil {
		inner := node.Expr
		if derived, ok := inner.(*ParenTableExpr); ok {
			inner = derived.Expr
		}
		switch query := inner.(type) {
		case *Select:
			ctx.visitQueryAlias(query, &node.As)
		case *Subquery:
			ctx.visitQueryAlias(query.Select, &node.As)
		}
	}
	node.Expr.Format(ctx)
	if node.As.Alias != "" {
		ctx.WriteString(" as ")
		node.As.Format(ctx)
	}
	if node.IndexHints != nil {
		prefix := " "
		for _, hint := range node.IndexHints {
			ctx.WriteString(prefix)
			hint.Format(ctx)
			prefix = " "
		}
	}
}

func NewAliasedTableExpr(e TableExpr, a string, i IdentifierList) *AliasedTableExpr {
	return &AliasedTableExpr{
		Expr: e,
		As: AliasClause{
			Alias: Identifier(a),
			Cols:  i,
		},
	}
}

// UnpivotTableExpr exposes the source's remaining columns followed by a
// column name and its corresponding non-NULL value.
type UnpivotTableExpr struct {
	TableExpr
	Source  TableExpr
	Value   Identifier
	Name    Identifier
	Columns IdentifierList
	Alias   Identifier
}

func (node *UnpivotTableExpr) Format(ctx *FmtCtx) {
	quoted := ctx.quoteIdentifier
	ctx.quoteIdentifier = true
	defer func() { ctx.quoteIdentifier = quoted }()
	switch node.Source.(type) {
	case *JoinTableExpr, *ApplyTableExpr:
		ctx.WriteByte('(')
		node.Source.Format(ctx)
		ctx.WriteByte(')')
	default:
		node.Source.Format(ctx)
	}
	ctx.WriteString(" unpivot (")
	ctx.WriteIdentifier(node.Value)
	ctx.WriteString(" for ")
	ctx.WriteIdentifier(node.Name)
	ctx.WriteString(" in (")
	node.Columns.Format(ctx)
	ctx.WriteString(")) as ")
	ctx.WriteIdentifier(node.Alias)
}

// the statements as a data source includes the select statement.
type StatementSource struct {
	TableExpr
	Statement Statement
}

func NewStatementSource(s Statement) *StatementSource {
	return &StatementSource{
		Statement: s,
	}
}

// the list of table expressions.
type TableExprs []TableExpr

func (node *TableExprs) Format(ctx *FmtCtx) {
	prefix := ""
	for _, n := range *node {
		ctx.WriteString(prefix)
		n.Format(ctx)
		prefix = ", "
	}
}

// the FROM clause.
type From struct {
	Tables TableExprs
}

func (node *From) Format(ctx *FmtCtx) {
	ctx.WriteString("from ")
	node.Tables.Format(ctx)
}

func NewFrom(t TableExprs) *From {
	return &From{Tables: t}
}

type IndexHintType int

const (
	HintUse IndexHintType = iota + 1
	HintIgnore
	HintForce
)

type IndexHintScope int

// Index hint scopes.
const (
	HintForScan IndexHintScope = iota + 1
	HintForJoin
	HintForOrderBy
	HintForGroupBy
)

type IndexHint struct {
	IndexNames []string
	HintType   IndexHintType
	HintScope  IndexHintScope
}

func (node *IndexHint) Format(ctx *FmtCtx) {
	indexHintType := ""
	switch node.HintType {
	case HintUse:
		indexHintType = "use index"
	case HintIgnore:
		indexHintType = "ignore index"
	case HintForce:
		indexHintType = "force index"
	}

	indexHintScope := ""
	switch node.HintScope {
	case HintForScan:
		indexHintScope = ""
	case HintForJoin:
		indexHintScope = " for join"
	case HintForOrderBy:
		indexHintScope = " for order by"
	case HintForGroupBy:
		indexHintScope = " for group by"
	}
	ctx.WriteString(indexHintType)
	ctx.WriteString(indexHintScope)
	ctx.WriteString("(")
	if node.IndexNames != nil {
		for i, value := range node.IndexNames {
			if i > 0 {
				ctx.WriteString(", ")
			}
			ctx.WriteIdentifier(Identifier(value))
		}
	}
	ctx.WriteString(")")
}

// viewOutputHeading mirrors the parser-derived heading rules for legacy view
// metadata. Bound view projections carry their resolved aliases from planning.
func viewOutputHeading(expr Expr) (string, bool) {
	if expr == nil {
		return "", false
	}
	for {
		paren, ok := expr.(*ParenExpr)
		if !ok {
			break
		}
		expr = paren.Expr
	}
	// These projections derive names from their binding or expand to multiple
	// columns; an expression alias would change their SQL semantics.
	switch expr.(type) {
	case *UnresolvedName, UnqualifiedStar, *SampleExpr:
		return "", false
	}
	if heading, ok := NameConstHeading(expr); ok {
		return heading, true
	}
	heading, _ := FormatExprHeading(expr)
	return heading, heading != ""
}

// FormatExprHeading renders the same implicit name for query plans and
// view aliases. Only DATE_FORMAT and TIME_FORMAT need a second pass to
// preserve case-sensitive patterns during identifier normalization.
func FormatExprHeading(expr Expr) (string, []StringLiteralPosition) {
	ctx := NewFmtCtx(dialect.MYSQL, WithResultHeading(), WithDateTimeFormatDetection())
	expr.Format(ctx)
	if !ctx.HasDateTimeFormatFunction() {
		return ctx.String(), nil
	}

	var positions []StringLiteralPosition
	quoted := NewFmtCtx(dialect.MYSQL, WithResultHeading(), WithSingleQuoteString(), WithStringLiteralPositions(&positions))
	expr.Format(quoted)
	if len(positions) == 0 {
		return ctx.String(), nil
	}
	return quoted.String(), positions
}
