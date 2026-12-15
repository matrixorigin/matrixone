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
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
)

type queryPublicationResolver interface {
	ResolveQueryPublicationSource(*SubscriptionMeta, string, *Snapshot) (*ObjectRef, *TableDef, error)
}

func queryPublicationSourceResolver(ctx CompilerContext) (queryPublicationResolver, bool) {
	switch c := ctx.(type) {
	case *viewDependencyCaptureContext:
		return queryPublicationSourceResolver(c.CompilerContext)
	case *viewDescriptionDependencyContext:
		return queryPublicationSourceResolver(c.CompilerContext)
	case *viewRegenerationContext:
		return queryPublicationSourceResolver(c.CompilerContext)
	case *viewSchemaCompiler:
		return queryPublicationSourceResolver(c.CompilerContext)
	default:
		resolver, ok := ctx.(queryPublicationResolver)
		return resolver, ok
	}
}

type queryPublicationBinding struct {
	meta     *SubscriptionMeta
	snapshot *Snapshot
	ref      uint32
	tables   map[string]*pubsub.QueryPublicationSource
	scans    map[int32]*pb.Node
}

func ValidateQueryPublicationSelect(stmt *tree.Select) bool {
	if stmt == nil || stmt.IsPerform || stmt.With != nil || stmt.RewriteOption != nil ||
		stmt.TimeWindow != nil || len(stmt.OrderBy) != 0 || stmt.Limit != nil || stmt.RankOption != nil ||
		stmt.Ep != nil || len(stmt.IntoVars) != 0 || stmt.DeprecatedInto || stmt.SelectLockInfo != nil {
		return false
	}
	clause, ok := stmt.Select.(*tree.SelectClause)
	if !ok || clause.Distinct || clause.Option != 0 || len(clause.Exprs) == 0 || len(clause.IntoVars) != 0 ||
		clause.IntoExport != nil || clause.From == nil || len(clause.From.Tables) != 1 ||
		clause.GroupBy != nil || clause.Having != nil || len(clause.Windows) != 0 {
		return false
	}
	for _, project := range clause.Exprs {
		switch name := project.Expr.(type) {
		case tree.UnqualifiedStar:
			if project.As != nil && !project.As.Empty() {
				return false
			}
			continue
		case *tree.UnresolvedName:
			if name.Star {
				if name.NumParts > 3 || project.As != nil && !project.As.Empty() {
					return false
				}
				continue
			}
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
		if n.Option != "" || n.Tolerance != nil || !queryPublicationTableAllowed(n.Left) {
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
	return !isBinaryLiteralAst(expr) && queryPublicationExpressionAllowed(expr)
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
		if stmt, ok := stmts[0].(*tree.Select); ok && ValidateQueryPublicationSelect(stmt) && !viewSelectHasStar(stmt) {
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
		meta: meta, snapshot: snapshot, ref: ref,
		tables: make(map[string]*pubsub.QueryPublicationSource),
		scans:  make(map[int32]*pb.Node),
	}
	ctx := NewBindContext(builder, nil)
	ctx.defaultDatabase = meta.DbName
	ctx.lower = lower
	ctx.cteName = meta.Name
	ctx.cteDatabase = meta.SubName
	ctx.captureViewStarExpansion = true
	ctx.expandedSelectLists = make(map[*tree.SelectClause]tree.SelectExprs)
	previousBinding, previousForUpdate := builder.queryPublication, builder.isForUpdate
	previousUnsigned, previousDivPrecision := builder.noUnsignedSubtraction, builder.divPrecisionIncrement
	builder.queryPublication, builder.isForUpdate = binding, false
	builder.noUnsignedSubtraction = mysql.HasSQLMode(mode, mysql.SQLModeNoUnsignedSubtraction)
	builder.divPrecisionIncrement = divPrecision
	defer func() {
		builder.queryPublication, builder.isForUpdate = previousBinding, previousForUpdate
		builder.noUnsignedSubtraction, builder.divPrecisionIncrement = previousUnsigned, previousDivPrecision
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
	stable, _ := viewSelectWithExpandedStars(stmt, ctx.expandedSelectLists)
	if stable == nil {
		stable = stmt
	}
	stable = viewSelectWithStableOutputHeadings(stable, ctx.headings)
	def.SQL = tree.StringWithOpts(stable, dialect.MYSQL, tree.WithViewDefinition())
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
		col := pubsub.QueryPublicationColumn{Name: name, Type: typ}
		if types.T(typ.Id).IsMySQLString() {
			provenance := ctx.outputColumnProvenanceForProject(int32(i))
			if declared := enumSetResultTypeFromProvenance(provenance); declared != nil {
				declared.NotNullable = typ.NotNullable
				declared.Table = ""
				declared.AutoIncr = false
				col.DeclaredType = declared
				if ref != 0 {
					provenance.EnumSetResultType = declared
					ctx.setOutputColumnProvenance(int32(i), provenance)
				}
			}
		}
		def.Columns = append(def.Columns, col)
	}
	output := builder.qry.Nodes[node]
	if ref != 0 {
		if output.NodeType != pb.Node_PROJECT || len(output.ProjectList) != len(def.Columns) {
			return 0, nil, moerr.NewInternalError(builder.GetContext(), "invalid query publication output projection")
		}
		ctx.queryPublicationOutput = true
		publicColumns := make([]pb.QueryPublicationResultColumn, len(def.Columns))
		for i, column := range def.Columns {
			publicColumns[i] = pb.QueryPublicationResultColumn{
				Reference: ref, Name: column.Name, NotNullable: column.Type.NotNullable,
			}
			provenance := ctx.outputColumnProvenanceForProject(int32(i))
			provenance.QueryPublication = &publicColumns[i]
			ctx.setOutputColumnProvenance(int32(i), provenance)
			for _, expr := range []*Expr{output.ProjectList[i], ctx.projects[i], ctx.results[i]} {
				expr.Typ.AutoIncr = false
				if col := expr.GetCol(); col != nil {
					col.DbName, col.TblName = "", ""
				}
			}
		}
	}
	return node, def, nil
}

// Capture only SQL-visible subscription outputs before optimizer rewrites can
// inline the public projection or remove its scans.
func (builder *QueryBuilder) captureQueryPublicationResultColumns(ctx *BindContext) {
	if builder.qry.StmtType != pb.Query_SELECT || len(builder.qry.QueryPublicationReferences) == 0 {
		return
	}
	builder.qry.QueryPublicationResultColumns = nil
	for i := range ctx.headings {
		if provenance := ctx.outputColumnProvenanceForProject(int32(i)).QueryPublication; provenance != nil {
			column := *provenance
			column.Position = uint32(i)
			builder.qry.QueryPublicationResultColumns = append(builder.qry.QueryPublicationResultColumns, column)
		}
	}
}

// Query publication scans can use ordinary hidden index tables in the same
// physical database. Other index implementations resolve their own sources.
func queryPublicationIndexReadable(index *IndexDef) bool {
	return index != nil && index.TableExist && catalog.IsRegularIndexAlgo(index.IndexAlgo) &&
		!isSpatialIndexDef(index) &&
		(catalog.IsUniqueIndexTable(index.IndexTableName) || catalog.IsSecondaryIndexTable(index.IndexTableName))
}

// Resolve a registered index in the same physical read scope as its base scan.
func (builder *QueryBuilder) resolveRegularScanIndex(scan *pb.Node, index *IndexDef, snapshot *Snapshot) (*ObjectRef, *TableDef, error) {
	if scan.QueryPublicationRef == 0 {
		return builder.compCtx.ResolveIndexTableByRef(scan.ObjRef, index.IndexTableName, snapshot, nil)
	}
	return builder.resolveQueryPublicationIndex(scan, index)
}

func (builder *QueryBuilder) resolveQueryPublicationIndex(scan *pb.Node, index *IndexDef) (*ObjectRef, *TableDef, error) {
	resolver, ok := queryPublicationSourceResolver(builder.compCtx)
	source := scan.ObjRef
	if !ok || source.GetPubInfo() == nil || !queryPublicationIndexReadable(index) ||
		!slices.Contains(scan.TableDef.Indexes, index) {
		return nil, nil, nil
	}
	meta := &SubscriptionMeta{AccountId: source.PubInfo.TenantId, DbName: source.SchemaName, QueryDatabaseId: scan.TableDef.DbId}
	obj, def, err := resolver.ResolveQueryPublicationSource(meta, index.IndexTableName, scan.ScanSnapshot)
	if err != nil {
		return nil, nil, keySetPlanningControlError(builder.GetContext(), err)
	}
	if obj.GetPubInfo() == nil || obj.PubInfo.TenantId != meta.AccountId || obj.SchemaName != meta.DbName ||
		obj.ObjName != index.IndexTableName || obj.Obj <= 0 || def == nil || uint64(obj.Obj) != def.TblId ||
		def.Name != index.IndexTableName || def.DbId != meta.QueryDatabaseId ||
		def.TableType != catalog.SystemIndexRel || def.IsTemporary ||
		def.Pkey == nil || len(def.Cols) < 2 || def.Cols[0].GetName() != catalog.IndexTableIndexColName ||
		def.Cols[1].GetName() != catalog.IndexTablePrimaryColName {
		return nil, nil, nil
	}
	return obj, CloneTableDefForPlan(def, true), nil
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
	t := types.T(typ.Id).ToType()
	return t.IsBoolean() || t.IsNumeric() || t.Oid == types.T_any
}

func queryPublicationCastIsStable(cast *Expr) bool {
	source, to := cast.GetF().Args[0], cast.Typ
	from := source.Typ
	fromID, toID := types.T(from.Id), types.T(to.Id)
	if fromID == types.T_any {
		return true
	}
	if isEnumOrSetPlanType(&from) || isEnumOrSetPlanType(&to) {
		return mysqlSpecialOrderTypesCompatible(&from, &to)
	}
	if fromID.IsRune() || toID.IsRune() {
		return queryPublicationRuneCastIsStable(cast, source)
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

func queryPublicationRuneCastIsStable(cast, source *Expr) bool {
	from, to := makeTypeByPlan2Expr(source), makeTypeByPlan2Expr(cast)
	if to.Oid.IsRune() {
		if !isCastOverload(cast, 0) {
			return false
		}
		if !from.Oid.IsRune() {
			// Use the binder's packing proof, including CHAR's trailing-space rule.
			return from.Oid.IsMySQLString() && runeLiteralFits(to, source)
		}
		// Compare within one declared kind. Packing back into CHAR discards
		// any padding so the widened value is independent of sql_mode.
		return from.DeclaredType().Oid == to.DeclaredType().Oid && from.Width <= to.Width &&
			from.Oid.RuneLen() <= to.Oid.RuneLen()
	}
	if from.IsRuneVarchar() {
		// Only the ordinary cast preserves trailing spaces in a VARCHAR.
		if !isCastOverload(cast, 0) {
			return false
		}
	} else if !isCastOverload(cast, 2) {
		// Only the comparison cast suppresses PAD_CHAR_TO_FULL_LENGTH when
		// unpacking a RuneX CHAR into a variable-length representation.
		return false
	}
	return (to.Oid == types.T_char || to.Oid == types.T_varchar || to.Oid == types.T_text) &&
		(to.Width >= from.Width || to.Oid == types.T_text && to.Width <= 0)
}

func queryPublicationConversionsAreStable(nodes []*pb.Node) bool {
	stable := true
	for _, node := range nodes {
		for _, expressions := range [][]*pb.Expr{node.ProjectList, node.FilterList, node.OnList} {
			for _, expression := range expressions {
				walkLocalCTEExpr(expression, func(e *pb.Expr) {
					if !stable {
						return
					}
					f := e.GetF()
					if f == nil {
						return
					}
					switch strings.ToLower(f.GetFunc().GetObjName()) {
					case "cast":
						stable = len(f.Args) > 0 && queryPublicationCastIsStable(e)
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
	resolver, ok := queryPublicationSourceResolver(builder.compCtx)
	if !ok || tree.NewCStr(schema, ctx.lower).Compare() != tree.NewCStr(binding.meta.DbName, ctx.lower).Compare() {
		return 0, moerr.NewInvalidInput(builder.GetContext(), "query publication requires sources in its own database")
	}
	obj, def, err := resolver.ResolveQueryPublicationSource(binding.meta, name, binding.snapshot)
	if err != nil {
		return 0, err
	}
	if obj == nil || !queryPublicationSourceIsOrdinary(name, binding.meta.QueryDatabaseId, def) {
		return 0, moerr.NewInvalidInput(builder.GetContext(), "query publication requires an ordinary persistent table")
	}
	if err = pb.RequireLegacyCollations(def); err != nil {
		return 0, err
	}
	logicalID := SnapshotTableID(def)
	if existing := binding.tables[name]; existing == nil {
		binding.tables[name] = &pubsub.QueryPublicationSource{Name: name, LogicalID: logicalID, PhysicalID: uint64(obj.Obj)}
	} else if existing.LogicalID != logicalID {
		return 0, moerr.NewInvalidInput(builder.GetContext(), "query publication source changed during binding")
	}
	def = CloneTableDefForPlan(def, true)
	if binding.ref != 0 {
		def.Indexes = slices.DeleteFunc(slices.Clone(def.Indexes), func(index *IndexDef) bool {
			return !queryPublicationIndexReadable(index)
		})
	}
	def.OriginalName = name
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
	source.Columns = append(source.Columns, pubsub.QueryPublicationColumn{Name: col.Name, Sequence: col.Seqnum, Type: typ})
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
	if err != nil || d.Unavailable {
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
		PublicationName: meta.Name, DefinitionId: d.ID, ViewPath: DeepCopyViewPath(outer.viewPath),
	})
	node, actual, err := builder.bindQueryPublicationSelect(stmt, meta, nil, d.LowerCaseTableNames, d.SQLMode, d.DivPrecisionIncrement,
		uint32(len(builder.qry.QueryPublicationReferences)))
	if err != nil || !QueryPublicationContractMatches(d, actual, true) {
		return 0, fail()
	}
	return node, nil
}

func queryPublicationSourceIsOrdinary(name string, databaseID uint64, table *TableDef) bool {
	return table != nil && table.DbId == databaseID && table.TableType == catalog.SystemOrdinaryRel &&
		!table.IsTemporary && !defines.IsTempTableName(name) && !catalog.IsHiddenTable(name) &&
		!catalog.RequiresPrivilegedRelationAccess(name, table.TableType, table.FeatureFlag)
}

// QueryPublicationSourcesAvailable tests the frozen dependencies against one
// already admitted publisher database, in the statement's data view.
// An unrelated DDL change or a COPY that preserves the logical identities
// leaves the query discoverable.
func QueryPublicationSourcesAvailable(
	ctx context.Context, databaseID uint64, definition *pubsub.QueryPublicationDefinition,
	resolve func(string) (*TableDef, error),
) (bool, error) {
	if definition.Unavailable {
		return false, nil
	}
	for _, source := range definition.Sources {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if defines.IsTempTableName(source.Name) || catalog.IsHiddenTable(source.Name) {
			return false, nil
		}
		table, err := resolve(source.Name)
		if err != nil {
			if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) || moerr.IsMoErrCode(err, moerr.ErrBadDB) ||
				moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
				return false, nil
			}
			return false, err
		}
		if !queryPublicationSourceIsOrdinary(source.Name, databaseID, table) || !QueryPublicationSourceMatches(source, table) {
			return false, nil
		}
	}
	return true, nil
}

// QueryPublicationSourceMatches checks the recorded columns directly against a
// relation definition, without binding unrelated expressions over that schema.
func QueryPublicationSourceMatches(source pubsub.QueryPublicationSource, table *TableDef) bool {
	if table == nil || table.TableType != catalog.SystemOrdinaryRel || source.LogicalID != SnapshotTableID(table) {
		return false
	}
	for _, col := range source.Columns {
		if !col.MatchesSource(FindColumn(table.Cols, col.Name)) {
			return false
		}
	}
	return true
}

// QueryPublicationContractMatches compares the bound column contract. Only a
// restore that has already validated object correspondence may remap identity.
func QueryPublicationContractMatches(expected, actual *pubsub.QueryPublicationDefinition, sameIdentity bool) bool {
	return reflect.DeepEqual(expected.Columns, actual.Columns) &&
		slices.EqualFunc(expected.Sources, actual.Sources, func(a, b pubsub.QueryPublicationSource) bool {
			return a.Name == b.Name && (!sameIdentity || a.LogicalID == b.LogicalID) &&
				slices.EqualFunc(a.Columns, b.Columns, func(left, right pubsub.QueryPublicationColumn) bool {
					return left.Name == right.Name && (!sameIdentity || left.Sequence == right.Sequence) &&
						reflect.DeepEqual(left.Type, right.Type)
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
	relation, err := queryPublicationTableRelation(ctx, sub)
	if err != nil {
		return nil, err
	}
	sql += " FROM " + relation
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

func queryPublicationTableRelation(ctx CompilerContext, sub *SubscriptionMeta) (string, error) {
	definition, err := availableQueryPublicationMetadata(ctx, sub)
	if err != nil {
		return "", err
	}
	row := "SELECT " + sqlquote.String(sub.Name) + " AS relname"
	if definition == nil {
		row += " WHERE FALSE"
	}
	return "(" + row + ") exported", nil
}

func buildShowQueryPublicationTableNumber(ctx CompilerContext, sub *SubscriptionMeta) (*Plan, error) {
	relation, err := queryPublicationTableRelation(ctx, sub)
	if err != nil {
		return nil, err
	}
	sql := "SELECT count(relname) AS " + sqlquote.Ident("Number of tables in "+sub.SubName) + " FROM " + relation
	return markQueryPublicationMetadata(returnByRewriteSQL(ctx, sql, pb.DataDefinition_SHOW_TABLES))
}

func queryPublicationColumns(ctx CompilerContext, sub *SubscriptionMeta, name string, lower int64) ([]pubsub.QueryPublicationColumn, error) {
	if tree.NewCStr(sub.Name, lower).Compare() != tree.NewCStr(name, lower).Compare() {
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), sub.SubName, name)
	}
	definition, err := availableQueryPublicationMetadata(ctx, sub)
	if err != nil {
		return nil, err
	}
	if definition == nil {
		return nil, moerr.NewInvalidInputf(ctx.GetContext(), "query publication result %s is unavailable", sub.Name)
	}
	return definition.Columns, nil
}

func availableQueryPublicationMetadata(ctx CompilerContext, sub *SubscriptionMeta) (*pubsub.QueryPublicationDefinition, error) {
	definition, err := pubsub.DecodeQueryPublication(sub.QueryDefinition)
	if err != nil {
		return nil, nil
	}
	resolver, ok := queryPublicationSourceResolver(ctx)
	if !ok {
		return nil, moerr.NewInternalError(ctx.GetContext(), "missing query publication source resolver")
	}
	available, err := QueryPublicationSourcesAvailable(ctx.GetContext(), sub.QueryDatabaseId, definition, func(name string) (*TableDef, error) {
		_, table, err := resolver.ResolveQueryPublicationSource(sub, name, nil)
		return table, err
	})
	if err != nil || !available {
		return nil, err
	}
	return definition, nil
}

func buildShowQueryPublicationColumnNumber(ctx CompilerContext, sub *SubscriptionMeta, name string) (*Plan, error) {
	columns, err := queryPublicationColumns(ctx, sub, name, ctx.GetLowerCaseTableNames())
	if err != nil {
		return nil, err
	}
	sql := fmt.Sprintf("SELECT CAST(%d AS BIGINT) AS %s", len(columns), sqlquote.Ident("Number of columns in "+name))
	return markQueryPublicationMetadata(returnByRewriteSQL(ctx, sql, pb.DataDefinition_SHOW_COLUMNS))
}

func buildShowQueryPublicationColumns(stmt *tree.ShowColumns, ctx CompilerContext, sub *SubscriptionMeta, name string, prepare bool) (*Plan, error) {
	columns, err := queryPublicationColumns(ctx, sub, name, ctx.GetLowerCaseTableNames())
	if err != nil {
		return nil, err
	}
	cols := make([]*ColDef, len(columns))
	for i, c := range columns {
		cols[i] = &ColDef{Name: strings.ToLower(c.Name), OriginName: c.Name, Typ: c.MetadataType()}
	}
	relation, err := metadataDescriptionRelation(ctx, 0, cols, 0, sub.SubName, sub.Name)
	if err != nil {
		return nil, err
	}
	sql := "SELECT attname AS Field, CASE WHEN length(attr_enum) > 0 OR upper(mo_show_visible_bin(atttyp, 2)) = 'ENUM' THEN mo_show_visible_bin_enum(atttyp, attr_enum) ELSE mo_show_visible_bin(atttyp, 3) END AS Type"
	if stmt.Full {
		sql += ", " + sysview.ShowColumnCollationSQL("atttyp") + " AS Collation"
	}
	sql += ", iff(attnotnull = 0, 'YES', 'NO') AS `Null`, '' AS `Key`, cast(null as varchar) AS `Default`, '' AS Extra"
	if stmt.Full {
		sql += ", 'select' AS Privileges"
	}
	sql += ", '' AS Comment FROM " + relation + " col ORDER BY attnum"
	if stmt.Where != nil {
		return markQueryPublicationMetadata(buildShowWhereSelect(ctx, sql, stmt.Where, prepare, stmt.RewriteOption))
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
	return returnByRewriteSQL(ctx,
		fmt.Sprintf("SELECT %s AS Publication, %s AS `Create Publication`", sqlquote.String(name), sqlquote.String(sql)),
		pb.DataDefinition_SHOW_TARGET)
}
