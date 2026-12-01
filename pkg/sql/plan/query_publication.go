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
	"reflect"
	"slices"
	"sort"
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
)

type queryPublicationResolver interface {
	ResolveQueryPublicationSource(*SubscriptionMeta, string, *Snapshot) (*ObjectRef, *TableDef, error)
}

type queryPublicationBinding struct {
	meta         *SubscriptionMeta
	snapshot     *Snapshot
	ref          uint32
	sqlMode      string
	divPrecision int32
	tables       map[string]*pubsub.QueryPublicationSource
	scans        map[int32]*pb.Node
	selectList   tree.SelectExprs
	nullExtended map[int32]bool
}

func ValidateQueryPublicationSelect(stmt *tree.Select) bool {
	if stmt == nil || stmt.IsPerform || stmt.With != nil || stmt.RewriteOption != nil ||
		stmt.TimeWindow != nil || len(stmt.OrderBy) != 0 || stmt.Limit != nil || stmt.RankOption != nil ||
		stmt.Ep != nil || stmt.SelectLockInfo != nil {
		return false
	}
	clause, ok := stmt.Select.(*tree.SelectClause)
	if !ok || clause.Distinct || clause.Option != 0 || len(clause.Exprs) == 0 || clause.From == nil || len(clause.From.Tables) != 1 ||
		clause.GroupBy != nil || clause.Having != nil {
		return false
	}
	for _, project := range clause.Exprs {
		if _, star := project.Expr.(tree.UnqualifiedStar); star {
			continue
		}
		if name, ok := project.Expr.(*tree.UnresolvedName); ok && name.Star {
			if name.NumParts > 3 || project.As != nil && !project.As.Empty() {
				return false
			}
			continue
		}
		if !queryPublicationExpressionAllowed(project.Expr) {
			return false
		}
	}
	return queryPublicationTableAllowed(clause.From.Tables[0]) &&
		(clause.Where == nil || queryPublicationTruthExpressionAllowed(clause.Where.Expr))
}

func queryPublicationTableAllowed(expr tree.TableExpr) bool {
	switch n := expr.(type) {
	case *tree.TableName:
		return n.Catalog() == "" && n.AtTsExpr == nil && n.IcebergRef == nil
	case *tree.AliasedTableExpr:
		return len(n.As.Cols) == 0 && len(n.IndexHints) == 0 && queryPublicationTableAllowed(n.Expr)
	case *tree.ParenTableExpr:
		return queryPublicationTableAllowed(n.Expr)
	case *tree.JoinTableExpr:
		if n.Option != "" || !queryPublicationTableAllowed(n.Left) {
			return false
		}
		if n.Right == nil {
			return n.Cond == nil
		}
		condition, ok := n.Cond.(*tree.OnJoinCond)
		return ok && (n.JoinType == tree.JOIN_TYPE_INNER || n.JoinType == tree.JOIN_TYPE_LEFT ||
			n.JoinType == tree.JOIN_TYPE_CROSS) &&
			queryPublicationTruthExpressionAllowed(condition.Expr) && queryPublicationTableAllowed(n.Right)
	default:
		return false
	}
}

func queryPublicationTruthExpressionAllowed(expr tree.Expr) bool {
	// The MySQL binder can fold a bare BIT/HEX literal to BOOL before the
	// bound-plan admission check sees its session-dependent conversion.
	for {
		switch e := expr.(type) {
		case *tree.ParenExpr:
			expr = e.Expr
		case *tree.NumVal:
			switch e.ValType {
			case tree.P_hexnum, tree.P_bit, tree.P_ScoreBinary, tree.P_ScoreBinaryHexnum:
				return false
			default:
				return queryPublicationExpressionAllowed(expr)
			}
		default:
			return queryPublicationExpressionAllowed(expr)
		}
	}
}

func queryPublicationExpressionAllowed(expr tree.Expr) bool {
	switch n := expr.(type) {
	case *tree.UnresolvedName:
		return !n.Star && n.NumParts <= 3
	case *tree.NumVal:
		return n.ValType != tree.P_star
	case *tree.StrVal:
		return true
	case *tree.ParenExpr:
		return queryPublicationExpressionAllowed(n.Expr)
	case *tree.AndExpr:
		return queryPublicationTruthExpressionAllowed(n.Left) && queryPublicationTruthExpressionAllowed(n.Right)
	case *tree.OrExpr:
		return queryPublicationTruthExpressionAllowed(n.Left) && queryPublicationTruthExpressionAllowed(n.Right)
	case *tree.XorExpr:
		return queryPublicationTruthExpressionAllowed(n.Left) && queryPublicationTruthExpressionAllowed(n.Right)
	case *tree.NotExpr:
		return queryPublicationTruthExpressionAllowed(n.Expr)
	case *tree.IsNullExpr:
		return queryPublicationExpressionAllowed(n.Expr)
	case *tree.IsNotNullExpr:
		return queryPublicationExpressionAllowed(n.Expr)
	case *tree.UnaryExpr:
		if n.Op == tree.UNARY_MARK {
			return queryPublicationTruthExpressionAllowed(n.Expr)
		}
		return (n.Op == tree.UNARY_PLUS || n.Op == tree.UNARY_MINUS) &&
			queryPublicationExpressionAllowed(n.Expr)
	case *tree.BinaryExpr:
		switch n.Op {
		case tree.PLUS, tree.MINUS, tree.MULTI, tree.DIV, tree.INTEGER_DIV, tree.MOD:
			return queryPublicationExpressionAllowed(n.Left) && queryPublicationExpressionAllowed(n.Right)
		}
	case *tree.ComparisonExpr:
		switch n.Op {
		case tree.EQUAL, tree.LESS_THAN, tree.LESS_THAN_EQUAL, tree.GREAT_THAN,
			tree.GREAT_THAN_EQUAL, tree.NOT_EQUAL, tree.NULL_SAFE_EQUAL:
			return n.Escape == nil && queryPublicationExpressionAllowed(n.Left) && queryPublicationExpressionAllowed(n.Right)
		}
	}
	return false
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
	builder := NewQueryBuilder(pb.Query_SELECT, ctx, false, true)
	_, def, err := builder.bindQueryPublicationSelect(stmt, meta, nil, lower, mode, divPrecision, 0)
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
	builder := NewQueryBuilder(pb.Query_SELECT, ctx, false, true)
	_, actual, err := builder.bindQueryPublicationSelect(stmt, meta, snapshot, def.LowerCaseTableNames, def.SQLMode, def.DivPrecisionIncrement, 0)
	return actual, err
}

func (builder *QueryBuilder) bindQueryPublicationSelect(stmt *tree.Select, meta *SubscriptionMeta, snapshot *Snapshot, lower int64, mode string, divPrecision int32, ref uint32) (int32, *pubsub.QueryPublicationDefinition, error) {
	if !ValidateQueryPublicationSelect(stmt) {
		return 0, nil, moerr.NewNotSupported(builder.GetContext(), "query publication SELECT")
	}
	binding := &queryPublicationBinding{
		meta: meta, snapshot: snapshot, ref: ref, sqlMode: mode, divPrecision: divPrecision,
		tables:       make(map[string]*pubsub.QueryPublicationSource),
		scans:        make(map[int32]*pb.Node),
		nullExtended: make(map[int32]bool),
	}
	ctx := NewBindContext(builder, nil)
	ctx.queryPublication = true
	ctx.defaultDatabase = meta.DbName
	ctx.lower = lower
	ctx.cteName = meta.Name
	previousBinding, previousForUpdate := builder.queryPublication, builder.isForUpdate
	builder.queryPublication, builder.isForUpdate = binding, false
	previousCompatibility := builder.mysqlCompatible
	builder.mysqlCompatible = !mysql.HasSQLMode(mode, "ONLY_FULL_GROUP_BY")
	defer func() {
		builder.queryPublication, builder.isForUpdate = previousBinding, previousForUpdate
		builder.mysqlCompatible = previousCompatibility
	}()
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
				if ref != 0 {
					ctx.setMySQLSpecialOrderType(int32(i), declared)
				}
			}
		}
		def.Columns = append(def.Columns, col)
	}
	if ref != 0 {
		output := builder.qry.Nodes[node]
		if output.NodeType != pb.Node_PROJECT || len(output.ProjectList) != len(def.Columns) {
			return 0, nil, moerr.NewInternalError(builder.GetContext(), "invalid query publication output projection")
		}
		descriptors := make([]*pb.QueryPublicationColumnMetadata, len(def.Columns))
		output.QueryPublicationOutput = &pb.QueryPublicationOutput{
			Reference: ref, ColumnNames: slices.Clone(ctx.headings), ColumnMetadata: descriptors,
		}
		for i, column := range def.Columns {
			descriptors[i] = &pb.QueryPublicationColumnMetadata{
				DeclaredType: column.DeclaredType, Charset: column.Charset, Width: column.Type.Width,
			}
			output.ProjectList[i].Typ.AutoIncr = false
			ctx.projects[i].Typ.AutoIncr = false
			ctx.results[i].Typ.AutoIncr = false
		}
		// Keep the boundary outside the whole publisher subtree, including
		// ON predicates when the SELECT does not have a WHERE.
		node = builder.appendNode(&pb.Node{
			NodeType: pb.Node_FILTER, Children: []int32{node}, QueryPublicationBarrier: true,
			FilterList: []*Expr{MakePlan2BoolConstExprWithType(true)},
		}, ctx)
	}
	return node, def, nil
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
		return fromID == toID && from.Enumvalues == to.Enumvalues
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
	// Keep the physical scan tied to the admitted relation. Secondary-index
	// substitution would introduce an additional catalog object.
	def.Indexes = nil
	tag := builder.genNewBindTag()
	scan := &pb.Node{
		NodeType: pb.Node_TABLE_SCAN, ObjRef: obj, TableDef: def, BindingTags: []int32{tag},
		ScanSnapshot: binding.snapshot, QueryPublicationRef: binding.ref,
	}
	binding.scans[tag] = scan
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
	if col.Hidden || col.GeneratedCol != nil && !col.GeneratedCol.IsStored {
		return moerr.NewNotSupported(ctx.GetContext(), "hidden or generated column in query publication")
	}
	source := b.tables[scan.ObjRef.ObjName]
	if slices.ContainsFunc(source.Columns, func(old pubsub.QueryPublicationColumn) bool { return old.Name == col.Name }) {
		return nil
	}
	typ := col.Typ
	typ.Table = ""
	source.Columns = append(source.Columns, pubsub.QueryPublicationColumn{Name: col.Name, Sequence: col.Seqnum, Type: typ, Charset: pubsub.QueryPublicationCharset(typ, false)})
	return nil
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
		uint32(len(builder.qry.QueryPublicationReferences)))
	if err != nil || !QueryPublicationContractMatches(d, actual, true) {
		return 0, fail()
	}
	return node, nil
}

// QueryPublicationContractMatches compares the bound column contract. Only a
// restore that has already validated object correspondence may remap identity.
func QueryPublicationContractMatches(expected, actual *pubsub.QueryPublicationDefinition, sameIdentity bool) bool {
	return reflect.DeepEqual(expected.Columns, actual.Columns) &&
		slices.EqualFunc(expected.Sources, actual.Sources, func(a, b pubsub.QueryPublicationSource) bool {
			return a.Name == b.Name && a.LogicalID != pubsub.InvalidQueryPublicationTable && (!sameIdentity || (a.LogicalID == b.LogicalID && a.PhysicalID == b.PhysicalID)) &&
				slices.EqualFunc(a.Columns, b.Columns, func(left, right pubsub.QueryPublicationColumn) bool {
					return left.Name == right.Name && (!sameIdentity || left.Sequence == right.Sequence) && left.Sequence != pubsub.InvalidQueryPublicationColumn &&
						left.Charset == right.Charset && reflect.DeepEqual(left.Type, right.Type)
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

func buildShowQueryPublicationColumns(stmt *tree.ShowColumns, ctx CompilerContext, sub *SubscriptionMeta, name string) (*Plan, error) {
	if tree.NewCStr(sub.Name, ctx.GetLowerCaseTableNames()).Compare() != tree.NewCStr(name, ctx.GetLowerCaseTableNames()).Compare() {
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
	sql := "SELECT attname AS Field, CASE WHEN length(attr_enum) > 0 OR upper(mo_show_visible_bin(atttyp, 2)) = 'ENUM' THEN mo_show_visible_bin_enum(atttyp, attr_enum) ELSE mo_show_visible_bin(atttyp, 3) END AS Type"
	if stmt.Full {
		sql += ", " + "case internal_column_character_set(atttyp) when 1 then 'utf8mb4_bin' else null end" + " AS Collation"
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

type queryPublicationCreateProvider interface {
	QueryPublicationCreateSQL(string) (string, error)
}

func buildShowQueryPublicationCreate(ctx CompilerContext, name, sql string) (*Plan, error) {
	return markQueryPublicationMetadata(returnByRewriteSQL(ctx,
		fmt.Sprintf("SELECT %s AS Publication, %s AS `Create Publication`", sqlquote.String(name), sqlquote.String(sql)),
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
	if node.QueryPublicationBarrier || node.QueryPublicationOutput != nil || node.QueryPublicationRef != 0 {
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
