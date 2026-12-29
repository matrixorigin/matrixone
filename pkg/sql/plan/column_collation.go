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

package plan

import (
	"context"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
)

// Resolve declared defaults once at CREATE time. Session collation controls
// literals, not stored columns. An explicit charset starts a new default.
func createTextDefault(ctx CompilerContext, db string, stmt *tree.CreateTable, table *TableDef) string {
	d := enumCreateTableDefault(stmt.Options)
	if inherited := stmt.InheritedTableDefault; inherited != nil {
		table.FeatureFlag |= inherited.DatabaseTextDefaults
	} else if getter, ok := ctx.(databaseCreateSQLGetter); ok && d.collation == "" && d.charset == "" &&
		db != "" && stmt.Param == nil && stmt.IcebergParam == nil && stmt.MongoDBParam == nil {
		if sql, err := getter.GetDatabaseCreateSql(db, nil); err == nil && strings.Contains(strings.ToLower(sql), "collate") {
			_, name, valid := sysview.ExtractDeclaredDatabaseCharsetCollation(ctx.GetContext(), sql)
			if valid {
				switch name {
				case "utf8mb4_bin":
					table.FeatureFlag |= features.DatabaseBinDefault
				case "utf8mb4_general_ci":
					table.FeatureFlag |= features.DatabaseGeneralCIDefault
				}
			}
		}
	}
	return effectiveTextDefault(table, d)
}

// ALTER uses the original table declaration, not the current database.
// The legacy catalog also reports utf8mb4_bin for undeclared defaults.
func applyAlterTextDefault(ctx context.Context, table *TableDef, typ *Type, attrs []tree.ColumnAttribute) {
	if !supportsColumnCharset(typ) {
		return
	}
	_, d := declaredColumnCollations(ctx, table)
	applyTextDefault(typ, attrs, effectiveTextDefault(table, d))
}

func effectiveTextDefault(table *TableDef, d enumDDLDefault) string {
	if d.collation != "" || d.charset != "" {
		return strings.ToLower(d.collation)
	}
	switch table.FeatureFlag & features.DatabaseTextDefaults {
	case features.DatabaseBinDefault:
		return "utf8mb4_bin"
	case features.DatabaseGeneralCIDefault:
		return "utf8mb4_general_ci"
	}
	return ""
}

func applyTextDefault(typ *Type, attrs []tree.ColumnAttribute, fallback string) {
	if !supportsColumnCharset(typ) {
		return
	}
	name := columnCollationAttribute(attrs)
	for _, attr := range attrs {
		if cs, ok := attr.(*tree.AttributeCharset); ok {
			if !strings.EqualFold(cs.Charset, "utf8mb4") || name == "" {
				return
			}
		}
	}
	if name == "" {
		name = fallback
	}
	switch name {
	case "utf8mb4_general_ci":
		typ.EnumEncoding = types.EnumCollationGeneralCI
	case "utf8mb4_bin":
		// Keep stored expressions and ALTER compatibility on the released type.
		typ.Scale = types.UTF8MB4BinColumnScale
	}
}

type schemaUnicodeCIKey struct{}

// Use the same key and comparison domains as a scan. Unicode and general
// share a storage type, so pass their distinction only to the local binder.
func freshSchemaColumns(ctx context.Context, table *TableDef, cols []*ColDef, declared map[string]string) ([]*ColDef, context.Context) {
	inputs := &TableDef{Cols: cols, Pkey: table.Pkey, Indexes: table.Indexes, Createsql: table.Createsql}
	bound, unicodeCI := bindTextColumns(ctx, inputs, true, declared)
	if unicodeCI != nil {
		ctx = context.WithValue(ctx, schemaUnicodeCIKey{}, unicodeCI)
	}
	return bound.Cols, ctx
}

// Bind from the catalog once, keeping the logical Unicode comparison
// separate from the vector encoding shared with general_ci. A raw primary
// or full unique key must still address one stored value on upgraded tables.
func bindTableTextColumns(ctx context.Context, table *TableDef) (*TableDef, []bool) {
	return bindTextColumns(ctx, table, false, nil)
}

func bindTextColumns(ctx context.Context, table *TableDef, schemaExpr bool, declared map[string]string) (*TableDef, []bool) {
	bound := table
	var unicodeCI []bool
	checked := declared != nil
	for i, col := range table.Cols {
		if !supportsColumnCharset(&col.Typ) {
			continue
		}
		if col.Typ.Scale == types.UTF8MB4BinColumnScale && col.Typ.EnumEncoding == types.EnumCollationLegacy {
			raw := hasRawTextKey(table, col.Name, false)
			if raw && !schemaExpr {
				continue
			}
			if bound == table {
				bound = CloneTableDefForPlan(table, true)
			}
			text := *col
			if raw {
				// Don't let the schema binder promote a raw key based on
				// its storage marker. Scans must keep the physical scale.
				text.Typ = storedExprType(text.Typ)
			} else {
				text.Typ.EnumEncoding = types.EnumCollationUTF8Bin
			}
			bound.Cols[i] = &text
			continue
		}
		if col.Typ.EnumEncoding != types.EnumCollationGeneralCI {
			continue
		}
		// A marked weight index is authoritative even without the source DDL.
		if !hasUnicodeCIIndex(table, col.Name) {
			if !checked {
				checked = true
				if strings.Contains(strings.ToLower(table.Createsql), "utf8mb4_unicode_ci") {
					declared, _ = declaredColumnCollations(ctx, table)
				}
			}
			unicode := declared[col.Name] == "utf8mb4_unicode_ci"
			if hasRawTextKey(table, col.Name, unicode) {
				// Both expression binding and runtime matchers use the scan
				// schema. Never mutate the catalog or the DDL column type.
				if bound == table {
					bound = CloneTableDefForPlan(table, true)
				}
				key := *col
				key.Typ.EnumEncoding = types.EnumCollationLegacy
				bound.Cols[i] = &key
				continue
			}
			if !unicode {
				continue
			}
		}
		if unicodeCI == nil {
			unicodeCI = make([]bool, len(table.Cols))
		}
		unicodeCI[i] = true
	}
	return bound, unicodeCI
}

// ALTER COPY replays the original COLLATE clause. A legacy text column
// can carry that declaration without a CI selector. The final COPY schema
// already accounts for renamed, added and explicitly redefined columns.
func AlterCopyTableDefault(table *TableDef) *tree.InheritedTableDefault {
	return tree.NewInheritedTableDefault(table)
}

func (b *Binding) markUnicodeCIColumn(pos int) {
	if b.unicodeCI == nil {
		b.unicodeCI = make([]bool, len(b.cols))
	}
	b.unicodeCI[pos] = true
}

func (b *Binding) isUnicodeCIColumn(pos int32) bool {
	return pos >= 0 && int(pos) < len(b.unicodeCI) && b.unicodeCI[pos]
}

func (bc *BindContext) applyExplicitTextCollation(expr *Expr, name string) {
	if name == "" || expr == nil || !supportsColumnCharset(&expr.Typ) {
		return
	}
	id := uint32(types.TextCollationForName(name))
	if strings.EqualFold(name, "utf8mb4_unicode_ci") {
		id = unicodeCILiteralCollation
	}
	if id != 0 {
		bc.applyTextCollation(expr, stringCollation{identity: id, rank: 0})
	}
}

// Both CI domains use one vector encoding. Record either choice, including
// general_ci when a scalar is replaced by its underlying Unicode column.
func (bc *BindContext) applyTextCollation(expr *Expr, domain stringCollation) {
	if bc != nil && (domain.identity == unicodeCILiteralCollation || domain.identity == types.EnumCollationGeneralCI) {
		bc.rememberUnicodeCI(expr, domain.identity == unicodeCILiteralCollation)
		domain.identity = types.EnumCollationGeneralCI
	}
	domain.apply(&expr.Typ)
}

func (bc *BindContext) rememberUnicodeCI(expr *Expr, unicode bool) {
	if bc.unicodeCIOverrides == nil {
		bc.unicodeCIOverrides = make(map[*Expr]bool)
	}
	bc.unicodeCIOverrides[expr] = unicode
}

func (bc *BindContext) unicodeCIResult(expr *Expr) bool {
	if bc == nil || expr == nil || expr.Typ.EnumEncoding != types.EnumCollationGeneralCI {
		return false
	}
	// The outer operand of IN/ANY/ALL was bound before the inner
	// comparison. An explicit general_ci (false) must also win here.
	for scope := bc; scope != nil; scope = scope.parent {
		if unicode, ok := scope.unicodeCIOverrides[expr]; ok {
			return unicode
		}
	}
	// Resolve only arguments that determine the returned text. A CASE
	// condition, for example, must not influence its result's collation.
	if fn := expr.GetF(); fn != nil && fn.Func != nil {
		domain, ok := bc.inheritedTextCollation(strings.ToLower(fn.Func.ObjName), fn.Args)
		return ok && domain.identity == unicodeCILiteralCollation
	}
	var rel, pos int32
	if col := expr.GetCol(); col != nil {
		rel, pos = col.RelPos, col.ColPos
	} else if corr := expr.GetCorr(); corr != nil {
		rel, pos = corr.RelPos, corr.ColPos
	} else {
		return false
	}
	// A quantified comparison is bound in the inner scope. Its left operand
	// may still refer to the outer table, and its right to a projected column.
	for scope := bc; scope != nil && pos >= 0; scope = scope.parent {
		if b := scope.bindingByTag[rel]; b != nil {
			return b.isUnicodeCIColumn(pos)
		}
		// A reference to a materialized slot retains the physical type
		// and coercibility, but its logical collation belongs to the
		// expression that produced it. Only follow the window value,
		// never its partition or ordering keys.
		if rel <= 0 {
			return false
		}
		var source *Expr
		switch {
		case (rel == scope.rootTag() || rel == scope.projectTag) && int(pos) < len(scope.projects):
			source = scope.projects[pos]
		case rel == scope.groupTag && int(pos) < len(scope.groups):
			source = scope.groups[pos]
		case rel == scope.aggregateTag && int(pos) < len(scope.aggregates):
			source = scope.aggregates[pos]
		case rel == scope.windowTag && int(pos) < len(scope.windows):
			source = scope.windows[pos].GetW().GetWindowFunc()
		default:
			continue
		}
		if col := source.GetCol(); col != nil && col.RelPos == rel {
			return false
		}
		return scope.unicodeCIResult(source)
	}
	return false
}

// A derived column retains the precedence of its source. Capture it
// before a literal or computed value becomes a column reference.
// Keep the added metadata local to the binding.
func projectedColumnType(expr *Expr) *Type {
	typ := &expr.Typ
	if !supportsColumnCharset(typ) || typ.CollationCoercibilitySet || expr.GetCol() != nil || expr.GetCorr() != nil {
		return typ
	}
	domain, ok := expressionStringCollation(expr)
	if !ok || domain.rank == 2 {
		return typ
	}
	projected := *typ
	domain.apply(&projected)
	return &projected
}

// A projected value can become a scalar and then a join column. Resolve
// coercibility while the source still has its original expression shape.
// The logical Unicode identity must never become a vector encoding.
func (bc *BindContext) inheritTextCollation(dst, src *Expr, owner *BindContext) {
	if bc == nil || dst == nil || src == nil || !supportsColumnCharset(&dst.Typ) || !supportsColumnCharset(&src.Typ) {
		return
	}
	if domain, ok := expressionStringCollationForComparison(src, owner, 0); ok {
		bc.applyTextCollation(dst, domain)
	}
}

// Quantified set and tuple comparisons can bind an independent copy of
// an operand. Preserve its resolved collation without changing the wire type.
func (bc *BindContext) copyComparisonExpr(expr *Expr) *Expr {
	clone := DeepCopyExpr(expr)
	if bc == nil || expr == nil {
		return clone
	}
	preserve := func(src, dst *Expr) {
		if src.Typ.EnumEncoding == types.EnumCollationGeneralCI {
			bc.rememberUnicodeCI(dst, bc.unicodeCIResult(src))
		}
	}
	if items := expr.GetList(); items != nil {
		for i, item := range items.List {
			preserve(item, clone.GetList().List[i])
		}
	} else {
		preserve(expr, clone)
	}
	return clone
}

func unicodeCISetOutput(branches []*BindContext, idx int) bool {
	var selected stringCollation
	found := false
	for _, branch := range branches {
		candidate, ok := expressionStringCollationForComparison(branch.results[idx], branch, 0)
		if !ok {
			continue
		}
		if !found {
			selected, found = candidate, true
		} else {
			selected = mergeStringCollation(selected, candidate)
		}
	}
	return found && selected.identity == unicodeCILiteralCollation
}

func hasRawTextKey(table *TableDef, name string, unicode bool) bool {
	if pk := table.Pkey; pk != nil && (pk.PkeyColName == name || slices.Contains(pk.Names, name)) {
		return true
	}
	for _, idx := range table.Indexes {
		if !idx.Unique || !slices.Contains(idx.Parts, name) || textWeightTransform(idx) != 0 {
			continue
		}
		// Composite and prefix indexes store raw parts. Their backfill
		// compares the stored keys, but adding one must not change the
		// declared Unicode comparison of the whole column in a predicate.
		if unicode && (len(idx.Parts) > 1 || catalog.IndexPrefixLengthsFromParams(idx.IndexAlgoParams)[name] > 0) {
			continue
		}
		return true
	}
	return false
}

func textColumnCollationScale(name string) (int32, bool) {
	switch name {
	case "", "utf8mb4_bin":
		return types.UTF8MB4BinColumnScale, true
	case "utf8_bin", "utf8_general_ci", "utf8_unicode_ci",
		"utf8mb3_bin", "utf8mb3_general_ci", "utf8mb3_unicode_ci",
		"utf8mb4_general_ci", "utf8mb4_unicode_ci", "utf8mb4_0900_ai_ci", "utf8mb4_0900_as_cs":
		// The declaration lives in rel_createsql. The released COLUMNS view
		// only reads text selectors 0 and 1.
		return 0, true
	default:
		return 0, false
	}
}

// CREATE accepts text collation declarations independently of the names
// represented by a released storage selector. Render either kind for replay.
func declaredTextColumnCollationClause(typ *Type, name, redundant string) string {
	if name == "" || !supportsColumnCharset(typ) {
		return ""
	}
	prefix := ""
	if strings.HasPrefix(name, "utf8mb4_") {
		prefix = " CHARACTER SET utf8mb4"
	}
	if _, supported := textColumnCollationScale(name); !supported {
		name = sqlquote.Ident(name)
	} else if strings.EqualFold(name, redundant) {
		return ""
	}
	return prefix + " COLLATE " + name
}

func columnCollationAttribute(attrs []tree.ColumnAttribute) string {
	var name string
	for _, attr := range attrs {
		if collate, ok := attr.(*tree.AttributeCollate); ok {
			name = strings.ToLower(collate.Collate)
		}
	}
	return name
}

// declaredColumnCollations reads display and replay metadata without changing
// the released encoding of column types in mo_columns.
func declaredColumnCollations(ctx context.Context, table *TableDef) (map[string]string, enumDDLDefault) {
	if table == nil {
		return nil, enumDDLDefault{}
	}
	sql := strings.ToLower(table.Createsql)
	if !strings.Contains(sql, "collate") && !strings.Contains(sql, "like") &&
		!strings.Contains(sql, "charset") && !strings.Contains(sql, "character") {
		return nil, enumDDLDefault{}
	}
	stmt := parsers.ParseCatalogDDL(ctx, table.Createsql)
	if stmt == nil {
		return nil, enumDDLDefault{}
	}
	defer stmt.Free()
	create, ok := stmt.(*tree.CreateTable)
	if !ok {
		return nil, enumDDLDefault{}
	}

	declared, tableDefault := createColumnCollations(create)
	if create.IsAsLike {
		// Older CREATE LIKE statements retain the source default separately.
		if fallback := table.EnumUnsupportedDefault; fallback != nil {
			tableDefault = enumDDLDefault{charset: fallback.Charset, collation: fallback.Collation}
		} else {
			tableDefault.collation = types.EnumCollationName(table.DefaultCharset)
		}
	}
	return declared, tableDefault
}

func createColumnCollations(create *tree.CreateTable) (map[string]string, enumDDLDefault) {
	tableDefault := enumCreateTableDefault(create.Options)
	tableDefault.collation = strings.ToLower(tableDefault.collation)
	var declared map[string]string
	for _, def := range create.Defs {
		if col, ok := def.(*tree.ColumnTableDef); ok {
			// Keep a charset-only declaration distinct from an absent one.
			// The empty value does not synthesize a COLLATE clause on replay.
			if name := columnCollationAttribute(col.Attributes); name != "" || slices.ContainsFunc(col.Attributes, func(attr tree.ColumnAttribute) bool {
				cs, ok := attr.(*tree.AttributeCharset)
				return ok && strings.EqualFold(cs.Charset, "utf8mb4")
			}) {
				if declared == nil {
					declared = make(map[string]string)
				}
				declared[col.Name.ColName()] = name
			}
		}
	}
	return declared, tableDefault
}

// A declared column collation takes precedence over the table default.
func effectiveColumnCollation(declared map[string]string, tableDefault enumDDLDefault, name string) string {
	if value := declared[name]; value != "" {
		return strings.ToLower(value)
	}
	return tableDefault.collation
}

func explicitLikeCollation(ast tree.Expr) string {
	for {
		paren, ok := ast.(*tree.ParenExpr)
		if !ok {
			break
		}
		if paren.ExplicitCollation != "" {
			return paren.ExplicitCollation
		}
		ast = paren.Expr
	}
	switch v := ast.(type) {
	case *tree.NumVal:
		return strings.ToLower(v.ExplicitCollation)
	case *tree.UnresolvedName:
		return v.ExplicitCollation
	case *tree.ParamExpr:
		return v.ExplicitCollation
	}
	return ""
}

// Resolve the comparison collation before falling back to a declared column
// or table default. COLLATE has coercibility zero in MySQL, so either explicit
// operand wins over an implicit declaration. Two different explicit names are
// an illegal mix even when both are otherwise accepted by the parser.
func (b *baseBinder) like0900Collation(subjectAst, patternAst tree.Expr, subject *Expr) (string, error) {
	subjectExplicit := explicitLikeCollation(subjectAst)
	patternExplicit := explicitLikeCollation(patternAst)
	if subjectExplicit != "" && patternExplicit != "" && subjectExplicit != patternExplicit {
		return "", moerr.NewIllegalMixOfCollations(
			b.GetContext(), subjectExplicit, "EXPLICIT", patternExplicit, "EXPLICIT", "like")
	}
	if subjectExplicit != "" {
		return subjectExplicit, nil
	}
	if patternExplicit != "" {
		return patternExplicit, nil
	}

	// For existing 4.2 tables the column declaration is retained in the
	// CREATE SQL, not the storage selector.
	if subject == nil {
		return "", nil
	}
	col := subject.GetCol()
	if col == nil || b.ctx == nil || b.builder == nil || b.builder.qry == nil {
		return "", nil
	}
	binding := b.ctx.bindingByTag[col.RelPos]
	if binding == nil || binding.nodeId < 0 || int(binding.nodeId) >= len(b.builder.qry.Nodes) {
		return "", nil
	}
	table := b.builder.qry.Nodes[binding.nodeId].TableDef
	if table == nil || col.ColPos < 0 || int(col.ColPos) >= len(table.Cols) || !strings.Contains(strings.ToLower(table.Createsql), "utf8mb4_0900_") {
		return "", nil
	}
	columns, tableDefault := declaredColumnCollations(b.GetContext(), table)
	return effectiveColumnCollation(columns, tableDefault, table.Cols[col.ColPos].Name), nil
}
