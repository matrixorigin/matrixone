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
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// mysqlFullGroupByRejectedColumn implements the MySQL ONLY_FULL_GROUP_BY
// exceptions that are local to one query block: a projected column is valid
// when it is constrained to one statement-stable value by WHERE, when its
// table's complete primary or eligible NOT NULL UNIQUE key is grouped, or when
// the query-block functional dependency closure proves it is determined.
// It returns the first column that does not satisfy any exception.
func (builder *QueryBuilder) mysqlFullGroupByRejectedColumn(ctx *BindContext, columns []boundColumn) (string, bool) {
	// Key coverage depends on the binding and current grouping set. Keep it
	// local to this list so a different grouping mask starts a new proof.
	groupedKeys := make(map[*Binding]bool)
	for _, column := range columns {
		binding := ctx.bindingByTag[column.relation]
		if binding != nil && column.columnPos >= 0 && int(column.columnPos) < len(binding.cols) &&
			builder.mysqlFullGroupByAllowsColumn(ctx, binding, column.columnPos, groupedKeys) {
			continue
		}
		return column.name, true
	}
	return "", false
}

func (builder *QueryBuilder) mysqlFullGroupByAllowsColRef(ctx *BindContext, expr *Expr) bool {
	allowed, found := builder.mysqlFullGroupByAllowsExprColumns(ctx, expr)
	return found && allowed
}

// mysqlFullGroupByAllowsExprColumns handles wrappers introduced while binding
// a column, notably ENUM/SET index-to-value conversion. Every source column in
// the wrapper must independently satisfy an ONLY_FULL_GROUP_BY exception.
func (builder *QueryBuilder) mysqlFullGroupByAllowsExprColumns(ctx *BindContext, expr *Expr) (allowed, found bool) {
	if col := expr.GetCol(); col != nil {
		binding := ctx.bindingByTag[col.RelPos]
		return binding != nil && builder.mysqlFullGroupByAllowsColumn(ctx, binding, col.ColPos, nil), true
	}
	if corr := expr.GetCorr(); corr != nil {
		binding := ctx.bindingByTag[corr.RelPos]
		return binding != nil && builder.mysqlFullGroupByAllowsColumn(ctx, binding, corr.ColPos, nil), true
	}

	fn := expr.GetF()
	if fn == nil {
		return true, false
	}
	for _, arg := range fn.Args {
		argAllowed, argFound := builder.mysqlFullGroupByAllowsExprColumns(ctx, arg)
		if argFound {
			found = true
			if !argAllowed {
				return false, true
			}
		}
	}
	return true, found
}

func (builder *QueryBuilder) mysqlFullGroupByAllowsColumn(ctx *BindContext, binding *Binding, columnPos int32, groupedKeys map[*Binding]bool) bool {
	if ctx.filterListHasSingleValueEqualityOnCol(ctx.whereFilters, binding.tag, columnPos, fullGroupByBindingColumnType(binding, columnPos)) {
		return true
	}
	grouped, ok := groupedKeys[binding]
	if !ok {
		grouped = builder.groupByIncludesPrimaryKey(ctx, binding) || builder.groupByIncludesNotNullUniqueKey(ctx, binding)
		if groupedKeys != nil {
			groupedKeys[binding] = grouped
		}
	}
	return grouped || builder.fullGroupByDependencyAllows(ctx, binding.tag, columnPos)
}

func fullGroupByBindingColumnType(binding *Binding, columnPos int32) *pbplan.Type {
	if binding == nil || columnPos < 0 || int(columnPos) >= len(binding.types) {
		return nil
	}
	return binding.types[columnPos]
}

// This is a binding-local acceptance proof, not a uniqueness property for
// optimizer rewrites. In particular, it does not infer keys through joins or
// derived relations, or turn filtered nullable keys into NOT NULL keys.
func (builder *QueryBuilder) groupByIncludesNotNullUniqueKey(ctx *BindContext, binding *Binding) bool {
	if binding.nodeId < 0 || int(binding.nodeId) >= len(builder.qry.Nodes) {
		return false
	}
	node := builder.qry.Nodes[binding.nodeId]
	if node == nil || node.NodeType != pbplan.Node_TABLE_SCAN || node.TableDef == nil {
		return false
	}
	for _, index := range node.TableDef.Indexes {
		positions, ok := fullGroupByUniqueKeyPositions(node.TableDef, index)
		if !ok {
			continue
		}
		complete := true
		for _, pos := range positions {
			if int(pos) >= len(binding.cols) || node.TableDef.Cols[pos].Default.NullAbility ||
				!groupByContainsColumn(ctx, binding.tag, pos, node.TableDef.Cols[pos].Typ) {
				complete = false
				break
			}
		}
		if complete {
			return true
		}
	}
	return false
}

// Eligibility independent of query-local non-null and grouping proofs.
func fullGroupByUniqueKeyPositions(table *pbplan.TableDef, index *pbplan.IndexDef) ([]int32, bool) {
	if index == nil || !index.Unique || !index.TableExist || index.IndexTableName == "" || len(index.Parts) == 0 ||
		!catalog.IsRegularIndexAlgo(index.IndexAlgo) || catalog.IsRTreeIndexAlgo(index.IndexAlgo) {
		return nil, false
	}
	prefixes, err := catalog.IndexPrefixLengthsFromParamsWithError(index.IndexAlgoParams)
	if err != nil || len(prefixes) != 0 {
		return nil, false
	}
	positions := make([]int32, 0, len(index.Parts))
	seen := make(map[int32]struct{}, len(index.Parts))
	for _, name := range index.Parts {
		pos, ok := tableColumnPosition(table, name)
		if !ok {
			return nil, false
		}
		if _, duplicate := seen[pos]; duplicate {
			return nil, false
		}
		seen[pos] = struct{}{}
		col := table.Cols[pos]
		if col.Hidden || col.GeneratedCol != nil || col.Default == nil ||
			!primaryKeyColumnTypeSupportsSQLEqualityProof(col.Typ) {
			return nil, false
		}
		positions = append(positions, pos)
	}
	return positions, true
}

func (builder *QueryBuilder) groupByIncludesPrimaryKey(ctx *BindContext, binding *Binding) bool {
	if binding.nodeId < 0 || int(binding.nodeId) >= len(builder.qry.Nodes) {
		return false
	}
	node := builder.qry.Nodes[binding.nodeId]
	if node == nil || node.NodeType != pbplan.Node_TABLE_SCAN || node.TableDef == nil {
		return false
	}
	primaryKeyPositions, ok := sqlEqualityCompatiblePrimaryKeyColumnPositions(node.TableDef)
	if !ok {
		return false
	}
	for _, colPos := range primaryKeyPositions {
		if colPos < 0 || int(colPos) >= len(binding.cols) ||
			!groupByContainsColumn(ctx, binding.tag, colPos, node.TableDef.Cols[colPos].Typ) {
			return false
		}
	}
	return true
}

// isClearedReversibleSetBitmapType matches the exact physical uint64 column
// normalization produced by storedSetBitmapExpr/normalizeSetNumericComparison
// for numeric comparisons on a reversible SET column, where only the SET
// display metadata was cleared and storage identity remains exact uint64.
func isClearedReversibleSetBitmapType(target, declared pbplan.Type) bool {
	if !isSetPlanType(&declared) || !mysqlSpecialOrderTypeReversible(&declared) {
		return false
	}
	cleared := declared
	cleared.Enumvalues = ""
	cleared.EnumEncoding = 0
	cleared.EnumCollation = 0
	return fullGroupBySameValueType(target, cleared)
}

// singleValueEqualityMatchesTargetCol accepts an ordinary equality conjunct
// only when SQL equality against a statement-stable value fixes one exact
// stored value of the target column (no mixed-type coercion, lossy numeric
// or pad-space/collated domain folding, or non-reversible display wrapper).
func singleValueEqualityMatchesTargetCol(targetExpr, valueExpr *Expr, tag, columnPos int32, colType *pbplan.Type) bool {
	if !isMySQLFullGroupBySingleValueExpr(valueExpr) {
		return false
	}
	if exprIsCol(targetExpr, tag, columnPos) {
		if colType != nil &&
			!fullGroupBySameValueType(targetExpr.Typ, *colType) &&
			!isClearedReversibleSetBitmapType(targetExpr.Typ, *colType) {
			return false
		}
		if isEnumPlanType(&targetExpr.Typ) || isSetPlanType(&targetExpr.Typ) {
			return fullGroupBySameValueType(targetExpr.Typ, valueExpr.Typ)
		}
		return primaryKeyColumnTypeSupportsSQLEqualityProof(targetExpr.Typ) &&
			primaryKeyColumnTypeSupportsSQLEqualityProof(valueExpr.Typ) &&
			sqlEqualityJoinUsesOneIdentityDomain(targetExpr.Typ, valueExpr.Typ)
	}
	if raw := mysqlSpecialDisplayColumn(targetExpr); raw != nil && exprIsCol(raw, tag, columnPos) {
		if colType != nil && !fullGroupBySameValueType(raw.Typ, *colType) {
			return false
		}
		return mysqlSpecialOrderTypeReversible(&raw.Typ) &&
			rawVarcharEqualityDomain(targetExpr.Typ) &&
			rawVarcharEqualityDomain(valueExpr.Typ)
	}
	return false
}

func isFullGroupByEqualityFunc(fn *pbplan.Function) bool {
	if fn == nil || fn.Func == nil || fn.Func.ObjName != "=" || len(fn.Args) != 2 {
		return false
	}
	funcID, overloadID := function.DecodeOverloadID(fn.Func.Obj)
	if funcID != function.EQUAL {
		return false
	}
	if overloadID == 0 {
		return true
	}
	// TemporalComparisonOverload (slot 2) runs exact same-type equality for
	// DATETIME/TIMESTAMP once operand domains match (mixed DATETIME/TIMESTAMP
	// is rejected by sqlEqualityJoinUsesOneIdentityDomain). Non-temporal types
	// and other overloads (such as collated slot 1) require slot 0.
	if overloadID == function.TemporalComparisonOverload {
		oid := types.T(fn.Args[0].Typ.Id)
		return (oid == types.T_datetime || oid == types.T_timestamp) &&
			fn.Args[0].Typ.Id == fn.Args[1].Typ.Id
	}
	return false
}

func (bc *BindContext) filterListHasSingleValueEqualityOnCol(filters []*Expr, tag, columnPos int32, colType *pbplan.Type) bool {
	for _, filter := range filters {
		// Consult the logical predicate only at its original conjunct. A
		// marker inside OR/NOT cannot establish a single-value constraint.
		if original := bc.logicalEqualities[filter]; original != nil {
			filter = original
		}
		fn := filter.GetF()
		if fn == nil || fn.Func == nil {
			continue
		}
		if fn.Func.ObjName == "and" {
			if bc.filterListHasSingleValueEqualityOnCol(fn.Args, tag, columnPos, colType) {
				return true
			}
			continue
		}
		if !isFullGroupByEqualityFunc(fn) {
			continue
		}
		if singleValueEqualityMatchesTargetCol(fn.Args[0], fn.Args[1], tag, columnPos, colType) ||
			singleValueEqualityMatchesTargetCol(fn.Args[1], fn.Args[0], tag, columnPos, colType) {
			return true
		}
	}
	return false
}

func isMySQLFullGroupBySingleValueExpr(expr *Expr) bool {
	if expr == nil {
		return false
	}
	switch e := expr.Expr.(type) {
	case *pbplan.Expr_Lit, *pbplan.Expr_P, *pbplan.Expr_V, *pbplan.Expr_Vec, *pbplan.Expr_T:
		return true
	case *pbplan.Expr_F:
		if e.F == nil || e.F.Func == nil {
			return false
		}
		overload, ok := function.GetFunctionByIdWithoutError(e.F.Func.Obj)
		if !ok || overload.CannotFold() {
			return false
		}
		for _, arg := range e.F.Args {
			if !isMySQLFullGroupBySingleValueExpr(arg) {
				return false
			}
		}
		return true
	case *pbplan.Expr_List:
		if e.List == nil {
			return false
		}
		for _, item := range e.List.List {
			if !isMySQLFullGroupBySingleValueExpr(item) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func groupByContainsColumn(ctx *BindContext, tag, columnPos int32, expectedType pbplan.Type) bool {
	for pos, group := range ctx.groups {
		if col := group.GetCol(); col != nil && col.RelPos == tag && col.ColPos == columnPos {
			if !fullGroupByGroupMatchesColumnType(group.Typ, expectedType) {
				continue
			}
			// ROLLUP and CUBE share the complete group expression list across
			// their grouping-set branches. A key column only establishes a
			// functional dependency in branches where that group is active.
			if len(ctx.groupingFlag) == 0 || (pos < len(ctx.groupingFlag) && ctx.groupingFlag[pos]) {
				return true
			}
		}
	}
	return false
}

func fullGroupByGroupMatchesColumnType(groupTyp, colTyp pbplan.Type) bool {
	// Synthetic unit-test group placeholders omit Typ (Id == 0 and no collation
	// metadata); real bound ColRefs always populate Id and must preserve the
	// column's exact SQL equality domain.
	if groupTyp.Id == 0 && groupTyp.EnumEncoding == 0 && groupTyp.EnumCollation == 0 && groupTyp.Enumvalues == "" {
		return true
	}
	return fullGroupBySameValueType(groupTyp, colTyp) &&
		primaryKeyColumnTypeSupportsSQLEqualityProof(groupTyp)
}

func primaryKeyColumnPositions(tableDef *pbplan.TableDef) ([]int32, bool) {
	if tableDef == nil || tableDef.Pkey == nil || tableDef.Pkey.PkeyColName == "" ||
		strings.EqualFold(tableDef.Pkey.PkeyColName, catalog.FakePrimaryKeyColName) {
		return nil, false
	}

	pkNames := tableDef.Pkey.Names
	if len(pkNames) == 0 {
		// A hidden composite key does not reveal its user-visible components.
		if strings.EqualFold(tableDef.Pkey.PkeyColName, catalog.CPrimaryKeyColName) ||
			hasCaseInsensitivePrefix(tableDef.Pkey.PkeyColName, catalog.PrefixPriColName) ||
			hasCaseInsensitivePrefix(tableDef.Pkey.PkeyColName, catalog.PrefixCBColName) {
			return nil, false
		}
		pkNames = []string{tableDef.Pkey.PkeyColName}
	} else if len(pkNames) == 1 {
		// A simple primary key is stored in that same user-visible column.
		// Conflicting redundant metadata must not let Names impersonate a key
		// whose storage identity is described by PkeyColName.
		if !strings.EqualFold(pkNames[0], tableDef.Pkey.PkeyColName) {
			return nil, false
		}
	} else if !isCompositePrimaryKeyStorageColumnName(tableDef.Pkey.PkeyColName, pkNames) {
		// Current catalogs use CPrimaryKeyColName; upgraded catalogs can retain
		// the older encoded composite-key prefix. A user-visible component name
		// or an unknown storage identity conflicts with the component list, so
		// neither redundant view is safe to use as a proof.
		return nil, false
	}

	positions := make([]int32, 0, len(pkNames))
	seen := make(map[int32]struct{}, len(pkNames))
	for _, name := range pkNames {
		pos, ok := tableColumnPosition(tableDef, name)
		if !ok {
			return nil, false
		}
		if _, duplicate := seen[pos]; duplicate {
			// Duplicate metadata can hide a missing composite-key component.
			return nil, false
		}
		seen[pos] = struct{}{}
		positions = append(positions, pos)
	}
	return positions, len(positions) > 0
}

func isCompositePrimaryKeyStorageColumnName(name string, components []string) bool {
	for _, component := range components {
		if len(component) == 0 {
			return false
		}
	}
	if strings.EqualFold(name, catalog.CPrimaryKeyColName) {
		return true
	}
	var legacy strings.Builder
	legacy.WriteString(catalog.PrefixPriColName)
	for _, component := range components {
		if len(component) > 999 {
			return false
		}
		length := strconv.Itoa(len(component))
		legacy.WriteString(strings.Repeat("0", 3-len(length)))
		legacy.WriteString(length)
		legacy.WriteString(component)
	}
	return strings.EqualFold(name, legacy.String())
}

func hasCaseInsensitivePrefix(value, prefix string) bool {
	return len(value) >= len(prefix) && strings.EqualFold(value[:len(prefix)], prefix)
}

// sqlEqualityCompatiblePrimaryKeyColumnPositions returns a primary key only
// when every component is a user-visible, non-generated, non-nullable column
// whose SQL equality implies identical storage-key identity.
func sqlEqualityCompatiblePrimaryKeyColumnPositions(tableDef *pbplan.TableDef) ([]int32, bool) {
	positions, ok := primaryKeyColumnPositions(tableDef)
	if !ok {
		return nil, false
	}
	for _, pos := range positions {
		col := tableDef.Cols[pos]
		if col == nil || col.Hidden || col.GeneratedCol != nil ||
			(col.Default != nil && col.Default.NullAbility) ||
			!primaryKeyColumnTypeSupportsSQLEqualityProof(col.Typ) {
			return nil, false
		}
	}
	return positions, true
}

func primaryKeyColumnTypeSupportsSQLEqualityProof(typ pbplan.Type) bool {
	if isEnumOrSetPlanType(&typ) {
		return false
	}
	oid := types.T(typ.Id)
	if !primaryKeyTypeSupportsSQLEqualityProof(oid) ||
		oid.IsDecimal() && !fullGroupByValidDecimalPlanType(typ) {
		return false
	}
	if oid == types.T_varchar {
		// Storage keys preserve the original bytes. Only the legacy and opaque
		// binary VARCHAR domains currently promise raw, NO PAD equality.
		// utf8mb4_bin is PAD SPACE, while utf8mb4_general_ci additionally folds
		// case and weights, so either can identify storage-distinct keys.
		return rawVarcharEqualityDomain(typ)
	}
	return true
}

func primaryKeyTypeSupportsSQLEqualityProof(oid types.T) bool {
	switch oid {
	case types.T_bool,
		types.T_bit,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_varchar,
		types.T_binary, types.T_varbinary,
		types.T_date, types.T_time, types.T_datetime, types.T_timestamp,
		types.T_uuid, types.T_year:
		return true
	default:
		// In particular, FLOAT/DOUBLE storage keys preserve signed-zero bits
		// while SQL equality canonicalizes +0 and -0. CHAR storage keys preserve
		// trailing spaces while comparison uses pad-space equality. Those primary
		// keys therefore cannot prove functional dependency under SQL equality.
		return false
	}
}

func fullGroupByValidDecimalPlanType(typ pbplan.Type) bool {
	oid := types.T(typ.Id)
	if !oid.IsDecimal() {
		return false
	}
	return typ.Width > 0 && typ.Width <= oid.ToType().Width &&
		typ.Scale >= 0 && typ.Scale <= typ.Width
}

// sqlEqualityJoinUsesOneIdentityDomain rejects resolved cross-type equality as
// a storage-key uniqueness proof. Most mixed operands are normalized by casts,
// which direct-column proofs already reject. DATETIME/TIMESTAMP is a direct
// special case, however, and its session-time-zone conversion is not injective
// across DST gaps and folds.
func sqlEqualityJoinUsesOneIdentityDomain(left, right pbplan.Type) bool {
	if left.Id != right.Id {
		return false
	}
	oid := types.T(left.Id)
	if oid.IsDecimal() {
		return fullGroupByValidDecimalPlanType(left) && fullGroupByValidDecimalPlanType(right) &&
			left.Scale == right.Scale
	}
	if oid == types.T_varchar {
		return rawVarcharEqualityDomain(left) && rawVarcharEqualityDomain(right)
	}
	return true
}

func rawVarcharEqualityDomain(typ pbplan.Type) bool {
	return types.T(typ.Id) == types.T_varchar &&
		(typ.EnumEncoding == types.EnumCollationLegacy ||
			typ.EnumEncoding == uint32(types.CharsetBinary))
}

func tableColumnPosition(tableDef *pbplan.TableDef, name string) (int32, bool) {
	if tableDef == nil {
		return 0, false
	}
	var indexedPos int32
	foundIndexed := false
	for indexedName, pos := range tableDef.Name2ColIndex {
		if !strings.EqualFold(indexedName, name) {
			continue
		}
		if foundIndexed && indexedPos != pos {
			return 0, false
		}
		indexedPos = pos
		foundIndexed = true
	}
	foundPos := int32(0)
	foundColumn := false
	for pos, col := range tableDef.Cols {
		if col != nil && strings.EqualFold(col.Name, name) {
			if foundColumn {
				return 0, false
			}
			foundPos = int32(pos)
			foundColumn = true
		}
	}
	if foundIndexed {
		if !foundColumn || indexedPos != foundPos {
			// Conflicting catalog views must not be repaired speculatively inside
			// a correctness proof. Scan the column list even when the name index
			// resolves so a duplicate case-insensitive name cannot be hidden by a
			// preferred map entry.
			return 0, false
		}
		return indexedPos, true
	}
	return foundPos, foundColumn
}
