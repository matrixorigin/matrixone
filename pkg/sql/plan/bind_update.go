// Copyright 2021 Matrix Origin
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
	"fmt"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	planplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/plan"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	planutil "github.com/matrixorigin/matrixone/pkg/sql/util"
)

// OLD row images already have the stored column type. Only presentation
// wrappers and type-specific constraints need normalization for index maintenance.
func normalizeUpdateStoredValue(ctx context.Context, expr *Expr, target Type) (*Expr, error) {
	switch {
	case isEnumPlanType(&target):
		return forceAssignmentCastExpr(ctx, expr, target)
	case isSetPlanType(&target):
		return funcCastForSetType(ctx, expr, target)
	case isGeometryPlanType(&target):
		return funcCastForGeometryType(ctx, expr, target)
	default:
		return expr, nil
	}
}

func (builder *QueryBuilder) makeUpdatedClusterByExpr(
	alias string,
	tableDef *plan.TableDef,
	selectNode *plan.Node,
	selectNodeTag int32,
	oldColName2Idx map[string]int32,
	newColName2Idx map[string]int32,
) (*plan.Expr, error) {
	if tableDef.ClusterBy == nil || !planutil.JudgeIsCompositeClusterByColumn(tableDef.ClusterBy.Name) {
		return nil, nil
	}

	clusterByCols := planutil.SplitCompositeClusterByColumnName(tableDef.ClusterBy.Name)
	args := make([]*plan.Expr, len(clusterByCols))
	clusterByUpdated := false
	for i, colName := range clusterByCols {
		qualifiedName := alias + "." + colName
		colPos, ok := oldColName2Idx[qualifiedName]
		if !ok {
			return nil, moerr.NewInternalErrorf(
				builder.GetContext(),
				"bind update err, can not find cluster by column %s",
				colName,
			)
		}
		if updatedPos, ok := newColName2Idx[qualifiedName]; ok {
			colPos = updatedPos
			clusterByUpdated = true
		}
		args[i] = &plan.Expr{
			Typ: selectNode.ProjectList[colPos].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: selectNodeTag,
					ColPos: colPos,
					Name:   colName,
				},
			},
		}
	}
	if !clusterByUpdated {
		return nil, nil
	}
	return BindFuncExprImplByPlanExpr(builder.GetContext(), "serial_full", args)
}

func shouldCountClientUpdateChanges(ctx CompilerContext, objRefs []*ObjectRef) bool {
	client, ok := ctx.(interface{ ClientUpdateCounts() bool })
	if !ok || !client.ClientUpdateCounts() {
		return false
	}
	// CDC and task leases issue conditional no-op writes over ordinary SQL
	// connections and use the matched count to check ownership.
	for _, ref := range objRefs {
		if ref == nil {
			continue
		}
		if strings.EqualFold(ref.GetSchemaName(), catalog.MO_CATALOG) ||
			strings.EqualFold(ref.GetSchemaName(), catalog.MOTaskDB) {
			return false
		}
	}
	return true
}

func updatePositions(alias string, oldCols, newCols map[string]int32) func(int, string) (int32, int32, bool) {
	return func(_ int, name string) (int32, int32, bool) {
		key := alias + "." + name
		old, existed := oldCols[key]
		next, assigned := newCols[key]
		return old, next, assigned && existed
	}
}

// Use column order, null-safe equality and already cast values. Re-evaluating
// SET expressions here would give volatile assignments a second value.
func (builder *QueryBuilder) updateRowsEqual(table *TableDef, source []*Expr,
	tag int32, positions func(int, string) (int32, int32, bool)) (*Expr, error) {
	ctx := builder.GetContext()
	var same *Expr
	for i, col := range table.Cols {
		old, next, assigned := positions(i, col.Name)
		if !assigned || old == next || col.Hidden {
			continue
		}
		args := []*Expr{GetColExpr(source[old].Typ, tag, old),
			GetColExpr(source[next].Typ, tag, next)}
		switch types.T(col.Typ.Id) {
		case types.T_geometry, types.T_geometry32:
			// SQL equality does not accept geometry. Compare the stored
			// bytes without changing the value or losing SQL NULL.
			for i, arg := range args {
				raw, err := appendCastBeforeExpr(ctx, arg, makeSimplePlan2Type(types.T_blob))
				if err != nil {
					return nil, err
				}
				args[i] = raw
			}
		case types.T_float32, types.T_float64, types.T_json:
			// SQL <=> ignores the sign of floating zero and equates JSON
			// numbers across types. Compare the stored images instead.
			// serial_full preserves nested JSON type tags and SQL NULL.
			for i, arg := range args {
				encoded, err := BindFuncExprImplByPlanExpr(ctx, "serial_full", []*Expr{arg})
				if err != nil {
					return nil, err
				}
				args[i] = encoded
			}
		case types.T_char:
			for i, arg := range args {
				trimmed, err := BindFuncExprImplByPlanExpr(ctx, "rtrim", []*Expr{arg})
				if err != nil {
					return nil, err
				}
				args[i] = trimmed
			}
		}
		equal, err := BindFuncExprImplByPlanExpr(ctx, "<=>", args)
		if err != nil {
			return nil, err
		}
		if same == nil {
			same = equal
		} else {
			same, err = BindFuncExprImplByPlanExpr(ctx, "and", []*Expr{same, equal})
			if err != nil {
				return nil, err
			}
		}
	}
	return same, nil
}

func (builder *QueryBuilder) updateChangeWeight(table *TableDef, source []*Expr,
	tag int32, positions func(int, string) (int32, int32, bool)) (*Expr, error) {
	same, err := builder.updateRowsEqual(table, source, tag, positions)
	if err != nil || same == nil {
		return nil, err
	}
	return BindFuncExprImplByPlanExpr(builder.GetContext(), "if", []*Expr{same,
		makePlan2Uint64ConstExprWithType(0), makePlan2Uint64ConstExprWithType(1)})
}

// Check a new physical key while excluding the row whose old key is deleted.
// UPDATE finds candidate conflicts by SQL equality but may only exclude
// physical keys that it actually removes. A pre-upgrade sibling can have
// the same comparison key and the opposite zero sign.
func updateOldKeys(t *TableDef, parts []string, projs *[]*Expr, tag, pos int32) []plan.ColRef {
	raw := plan.ColRef{RelPos: tag, ColPos: pos}
	e := (*projs)[pos]
	key := constraintKey(t, parts, e)
	if key == e {
		return []plan.ColRef{raw}
	}
	cmp := plan.ColRef{RelPos: tag, ColPos: int32(len(*projs))}
	*projs = append(*projs, DeepCopyExpr(key))
	return []plan.ColRef{cmp, raw}
}

func (builder *QueryBuilder) appendUpdatedPrimaryKeyDedup(
	bindCtx *BindContext, tableDef *TableDef, objRef *ObjectRef, input int32,
	oldKeys []plan.ColRef, newKey *Expr, action plan.Node_OnDuplicateAction, warningOrdinal *Expr,
) (int32, error) {
	scanTag := builder.genNewBindTag()
	scan := builder.appendNode(&plan.Node{
		NodeType:     plan.Node_TABLE_SCAN,
		TableDef:     tableDef,
		ObjRef:       objRef,
		BindingTags:  []int32{scanTag},
		ScanSnapshot: bindCtx.snapshot,
	}, bindCtx)

	pkPos := tableDef.Name2ColIndex[tableDef.Pkey.PkeyColName]
	cond, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{
		constraintKey(tableDef, tableDef.Pkey.Names, GetColExpr(tableDef.Cols[pkPos].Typ, scanTag, pkPos)),
		constraintKey(tableDef, tableDef.Pkey.Names, newKey),
	})
	if err != nil {
		return 0, err
	}
	name := tableDef.Pkey.Names[0]
	if len(tableDef.Pkey.Names) > 1 {
		name = "(" + strings.Join(tableDef.Pkey.Names, ",") + ")"
	}
	keyTypes := make([]plan.Type, len(tableDef.Pkey.Names))
	for i, part := range tableDef.Pkey.Names {
		keyTypes[i] = tableDef.Cols[tableDef.Name2ColIndex[part]].Typ
	}
	return builder.appendNode(&plan.Node{
		NodeType:          plan.Node_JOIN,
		Children:          []int32{scan, input},
		JoinType:          plan.Node_DEDUP,
		OnList:            []*Expr{cond},
		OnDuplicateAction: action,
		DedupColName:      name,
		DedupColTypes:     keyTypes,
		WarningOrdinal:    DeepCopyExpr(warningOrdinal),
		DedupJoinCtx:      &plan.DedupJoinCtx{OldColList: oldKeys},
	}, bindCtx), nil
}

// With at most one candidate, a rejected row cannot reserve a key needed
// by a later row. The ordinary dedup joins suffice. Only rely on the bound
// target scan, never on estimates or a floating key with two legacy owners.
func (builder *QueryBuilder) singleUpdateCandidate(id int32) bool {
	var filters []*plan.Expr
	for {
		n := builder.qry.Nodes[id]
		switch n.NodeType {
		case plan.Node_PROJECT, plan.Node_FILTER, plan.Node_SORT:
			if len(n.Children) != 1 {
				return false
			}
			filters = append(filters, n.FilterList...)
			id = n.Children[0]
		case plan.Node_TABLE_SCAN:
			return singletonPKScan(n, append(filters, n.FilterList...), true)
		default:
			return false
		}
	}
}

func (builder *QueryBuilder) bindUpdate(stmt *tree.Update, bindCtx *BindContext) (int32, error) {
	if err := validateUpdateWindowFunctions(builder.compCtx, stmt); err != nil {
		return 0, err
	}

	dmlCtx := NewDMLContext()
	err := dmlCtx.ResolveUpdateTables(builder.compCtx, stmt)
	if err != nil {
		return 0, err
	}
	targetAliases := make([]string, len(dmlCtx.tableDefs))
	for i, updateCol2Expr := range dmlCtx.updateCol2Expr {
		if len(updateCol2Expr) > 0 {
			targetAliases[i] = dmlCtx.aliases[i]
		}
	}
	if err = validateUpdateTargetSubqueries(
		builder.compCtx, stmt, dmlCtx.objRefs, dmlCtx.tableDefs, targetAliases,
	); err != nil {
		return 0, err
	}
	if stmt.HasReturning() {
		if len(dmlCtx.tableDefs) != 1 {
			return 0, returningNotSupported(builder, "multi-table UPDATE")
		}
		if err = validateReturningTarget(builder, dmlCtx.tableDefs[0], dmlCtx.objRefs[0]); err != nil {
			return 0, err
		}
	}
	var needsAdmission bool
	onDuplicateAction := plan.Node_FAIL
	if stmt.Ignore {
		onDuplicateAction = plan.Node_IGNORE
		if !stmt.HasReturning() {
			needsAdmission, err = builder.needsKeyAdmission(bindCtx, dmlCtx.tableDefs, dmlCtx.updateCol2Expr, 2)
			if err != nil {
				return 0, err
			}
		}
	}

	var selectList []tree.SelectExpr
	oldColName2Idx := make(map[string]int32)
	newColName2Idx := make(map[string]int32)
	updateAutoIncrCols := make([]bool, len(dmlCtx.aliases))
	colOffsets := make([]int32, len(dmlCtx.aliases))
	updateNumericTargets := make(map[int32]Type)
	inlineIrregularIndexes := make([][]*plan.IndexDef, len(dmlCtx.aliases))

	for i, alias := range dmlCtx.aliases {
		if len(dmlCtx.updateCol2Expr[i]) == 0 {
			continue
		}

		tableDef := dmlCtx.tableDefs[i]
		colOffsets[i] = int32(len(selectList))

		// append  table.* to project list
		for _, col := range tableDef.Cols {
			oldColName2Idx[alias+"."+col.Name] = int32(len(selectList))
			e := tree.NewUnresolvedName(tree.NewCStr(alias, bindCtx.lower), tree.NewCStr(col.Name, 1))
			e.StoredValue = isEnumOrSetPlanType(&col.Typ)
			selectList = append(selectList, tree.SelectExpr{
				Expr: e,
			})
		}

		var legacyIrregularRoute bool
		inlineIrregularIndexes[i], legacyIrregularRoute, err = classifyIrregularIndexesForUpdate(
			builder.GetContext(), tableDef, dmlCtx.updateCol2Expr[i])
		if err != nil {
			if stmt.HasReturning() {
				if feature := returningUpdatePlannerFeature(err); feature != "" {
					return 0, returningNotSupported(builder, feature)
				}
			}
			return 0, err
		}
		if legacyIrregularRoute {
			return 0, newLegacyUpdatePlannerRouteError(
				updateRouteReasonIrregularIndex,
				moerr.NewUnsupportedDML(builder.GetContext(), "update vector/full-text index"),
			)
		}
		validIndexes, _ := getValidIndexes(tableDef)
		tableDef.Indexes = validIndexes

		for colName, updateExpr := range dmlCtx.updateCol2Expr[i] {
			// Check: cannot update a generated column (unless SET gen_col = DEFAULT)
			isGenCol := false
			for _, colDef := range tableDef.Cols {
				if colDef.Name == colName && colDef.GeneratedCol != nil {
					isGenCol = true
					break
				}
			}
			if isGenCol {
				if _, ok := updateExpr.(*tree.DefaultVal); ok {
					// SET gen_col = DEFAULT is allowed — silently remove from update set
					delete(dmlCtx.updateCol2Expr[i], colName)
					continue
				}
				return 0, moerr.NewGeneratedColumnValue(builder.compCtx.GetContext(), colName, tableDef.Name)
			}

			for _, colDef := range tableDef.Cols {
				if colDef.Name == colName {
					if colDef.Typ.AutoIncr {
						if constExpr, ok := updateExpr.(*tree.NumVal); ok {
							if constExpr.ValType == tree.P_null {
								return 0, moerr.NewBadNullError(builder.compCtx.GetContext(), colName)
							}
						}

						updateAutoIncrCols[i] = true
					}
				}
			}

			oldPos := oldColName2Idx[alias+"."+colName]
			if typ := tableDef.Cols[tableDef.Name2ColIndex[colName]].Typ; !builder.isPreparedSpecialAssignmentParam(typ, updateExpr) && usesMySQLSpecialStorageOnAssignment(typ) {
				updateNumericTargets[oldPos] = typ
			}
			newColName2Idx[alias+"."+colName] = oldPos
			oldColName2Idx[alias+"."+colName] = int32(len(selectList))
			selectList = append(selectList, selectList[oldPos])
			selectList[oldPos] = tree.SelectExpr{Expr: updateExpr}
		}
	}

	// Merge target table list with PostgreSQL-style FROM sources so that the
	// inner SELECT can resolve column references against both, while dmlCtx
	// still tracks only the target tables. buildFrom requires a single
	// TableExpr, so cross-join target and the FROM-clause join tree here.
	selectFromTables := stmt.Tables
	if stmt.From != nil && len(stmt.From.Tables) > 0 {
		joined := tree.TableExpr(stmt.Tables[0])
		for _, src := range stmt.From.Tables {
			joined = &tree.JoinTableExpr{Left: joined, Right: src, JoinType: tree.JOIN_TYPE_CROSS}
		}
		selectFromTables = tree.TableExprs{joined}
	}

	selectAst := &tree.Select{
		Select: &tree.SelectClause{
			Exprs: selectList,
			From: &tree.From{
				Tables: selectFromTables,
			},
			Where: stmt.Where,
		},
		OrderBy: stmt.OrderBy,
		Limit:   stmt.Limit,
		With:    stmt.With,
	}
	bindCtx.division.working = true
	bindCtx.numericProjectionTypes = make([]Type, len(selectList))
	for pos, typ := range updateNumericTargets {
		bindCtx.numericProjectionTypes[pos] = typ
	}

	lastNodeID, err := builder.bindSelect(selectAst, bindCtx, false)
	if err != nil {
		return 0, err
	}

	if needsAdmission && !builder.singleUpdateCandidate(lastNodeID) {
		return 0, newLegacyUpdatePlannerRouteError(updateRouteReasonKeyAdmission, moerr.NewUnsupportedDML(builder.GetContext(), "UPDATE IGNORE with multiple affected keys"))
	}
	selectNode := builder.qry.Nodes[lastNodeID]
	selectNodeTag := selectNode.BindingTags[0]

	for i, alias := range dmlCtx.aliases {
		if len(dmlCtx.updateCol2Expr[i]) == 0 {
			continue
		}

		tableDef := dmlCtx.tableDefs[i]

		for originPos, col := range tableDef.Cols {
			if colPos, ok := newColName2Idx[alias+"."+col.Name]; ok {
				updateExpr := selectNode.ProjectList[colPos]
				if isDefaultValExpr(updateExpr) { // set col = default
					updateExpr, err = updateDefault(builder.GetContext(), col, stmt.Ignore)
					if err != nil {
						return 0, err
					}
				}
				err = checkNotNull(builder.GetContext(), updateExpr, tableDef, col)
				if err != nil {
					return 0, err
				}
				selectNode.ProjectList[colPos], err = builder.forceProjectedAssignmentCastExpr(
					updateExpr, updateExpr, col.Typ, stmt.Ignore, col.Name)
				if err != nil {
					return 0, err
				}

				// The generated OLD projection retains the physical ENUM/SET value.
				// Keep it aligned with the column type used for index maintenance.
				if oldPos, ok := oldColName2Idx[alias+"."+col.Name]; ok && oldPos != colPos {
					oldExpr := selectNode.ProjectList[oldPos]
					selectNode.ProjectList[oldPos], err = normalizeUpdateStoredValue(builder.GetContext(), oldExpr, col.Typ)
					if err != nil {
						return 0, err
					}
				}
			} else {
				if col.OnUpdate != nil && col.OnUpdate.Expr != nil {
					newDefExpr := DeepCopyExpr(col.OnUpdate.Expr)
					err = replaceFuncId(builder.GetContext(), newDefExpr)
					if err != nil {
						return 0, err
					}

					oldPos := oldColName2Idx[alias+"."+col.Name]
					newColName2Idx[alias+"."+col.Name] = oldPos
					oldColName2Idx[alias+"."+col.Name] = int32(len(selectList))
					selectNode.ProjectList = append(selectNode.ProjectList, selectNode.ProjectList[oldPos])
					selectNode.ProjectList[oldPos] = newDefExpr
				}

				selectNode.ProjectList[originPos], err = normalizeUpdateStoredValue(
					builder.GetContext(), selectNode.ProjectList[originPos], col.Typ)
				if err != nil {
					return 0, err
				}
			}
		}

	}

	// Rows of a strict single-table UPDATE claim keys in statement order.
	// Number them before later stages copy the assignment projection.
	orderPos := int32(-1)
	if updateHasOrderedKeyAdmission(stmt, dmlCtx) && !builder.singleUpdateCandidate(lastNodeID) {
		tableDef, alias := dmlCtx.tableDefs[0], dmlCtx.aliases[0]
		keyChanged, keyErr := singleTableUpdateMayChangeUniqueKey(tableDef, alias, newColName2Idx)
		if keyErr != nil {
			return 0, keyErr
		}
		if oldPK, ok := oldColName2Idx[alias+"."+tableDef.Pkey.PkeyColName]; ok && keyChanged {
			orderPos, err = builder.appendUpdateKeyOrder(bindCtx, selectNode, oldPK)
			if err != nil {
				return 0, err
			}
		}
	}

	if (stmt.From != nil && len(stmt.From.Tables) > 0) || len(dmlCtx.tableDefs) > 1 {
		lastNodeID, selectNode, selectNodeTag, err = builder.appendUpdateFromDedupNode(
			bindCtx, lastNodeID, selectNode, selectNodeTag, dmlCtx, oldColName2Idx, newColName2Idx)
		if err != nil {
			return 0, err
		}
	}

	var generatedProject []*plan.Expr
	for i, alias := range dmlCtx.aliases {
		if len(dmlCtx.updateCol2Expr[i]) == 0 {
			continue
		}

		tableDef := dmlCtx.tableDefs[i]

		if !slices.ContainsFunc(tableDef.Cols, func(c *ColDef) bool { return c.GeneratedCol != nil }) {
			continue
		}
		// Only claim indexes whose inputs changed. Use the bound slots so
		// implicit ON UPDATE assignments participate in the same closure.
		var assigned []string
		for _, col := range tableDef.Cols {
			if _, ok := newColName2Idx[alias+"."+col.Name]; ok {
				assigned = append(assigned, col.Name)
			}
		}
		generated, err := affectedGeneratedColumns(tableDef, assigned)
		if err != nil {
			return 0, err
		}
		// Reuse evaluated assignments after FROM dedup, including NEXTVAL.
		for _, pos := range generated {
			col := tableDef.Cols[pos]
			if generatedProject == nil {
				generatedProject = getProjectionByLastNodeWithTag(builder, lastNodeID, selectNodeTag)
			}
			genExpr := builder.applyGeneratedColumnAssignmentCast(
				DeepCopyExpr(col.GeneratedCol.Expr),
				stmt.Ignore, col.Name,
			)
			genExpr = substituteColRefsInExpr(genExpr, generatedProject, colOffsets[i])

			oldPos := oldColName2Idx[alias+"."+col.Name]
			newColName2Idx[alias+"."+col.Name] = oldPos
			oldColName2Idx[alias+"."+col.Name] = int32(len(generatedProject))
			generatedProject = append(generatedProject, generatedProject[oldPos])
			generatedProject[oldPos] = genExpr
		}
	}
	if generatedProject != nil {
		selectNodeTag = builder.genNewBindTag()
		selectNode = &plan.Node{
			NodeType:    plan.Node_PROJECT,
			Children:    []int32{lastNodeID},
			BindingTags: []int32{selectNodeTag},
			ProjectList: generatedProject,
		}
		lastNodeID = builder.appendNode(selectNode, bindCtx)
	}

	// Preserve the selected row order before CHECK, snapshot probes and key
	// arbitration can reject or reorder rows. Conversion-only updates do not
	// need an ordinal column.
	warningOrdinalPos := int32(-1)
	var warningOrdinalType plan.Type
	if stmt.Ignore && !builder.singleUpdateCandidate(lastNodeID) {
		for i, table := range dmlCtx.tableDefs {
			if len(dmlCtx.updateCol2Expr[i]) == 0 {
				continue
			}
			keyChanged, keyErr := singleTableUpdateMayChangeUniqueKey(table, dmlCtx.aliases[i], newColName2Idx)
			if keyErr != nil {
				return 0, keyErr
			}
			if !keyChanged && len(table.EnforcedChecks()) == 0 {
				continue
			}
			project := getProjectionByLastNodeWithTag(builder, lastNodeID, selectNodeTag)
			window, seq, e := builder.numberDMLRows(bindCtx, lastNodeID)
			if e != nil {
				return 0, e
			}
			warningOrdinalPos, warningOrdinalType = int32(len(project)), seq.Typ
			selectNodeTag = builder.genNewBindTag()
			selectNode = &plan.Node{NodeType: plan.Node_PROJECT, Children: []int32{window}, BindingTags: []int32{selectNodeTag}, ProjectList: append(project, seq)}
			lastNodeID = builder.appendNode(selectNode, bindCtx)
			break
		}
	}
	warningOrdinal := func(tag int32) *Expr {
		if warningOrdinalPos < 0 {
			return nil
		}
		return GetColExpr(warningOrdinalType, tag, warningOrdinalPos)
	}

	fkChecksEnabled, err := IsForeignKeyChecksEnabled(builder.compCtx)
	if err != nil {
		return 0, err
	}
	mayDependOnForeignKeys, err := builder.updateMayDependOnForeignKeys(
		bindCtx, dmlCtx, newColName2Idx)
	if err != nil {
		return 0, err
	}
	if mayDependOnForeignKeys {
		// The plan shape and planner route depend on foreign_key_checks.
		// Preserve that dependency even while checks are disabled so prepared
		// and generic plan caches rebuild after either session-state transition.
		builder.qry.HasForeignKeyAction = true
	}
	if fkChecksEnabled {
		for i, tableDef := range dmlCtx.tableDefs {
			if updateAutoIncrCols[i] &&
				len(affectedUpdateChildFks(tableDef, dmlCtx.aliases[i], newColName2Idx)) > 0 {
				return 0, newLegacyUpdatePlannerRouteError(
					updateRouteReasonAutoIncrementFK,
					moerr.NewUnsupportedDML(
						builder.compCtx.GetContext(),
						"auto_increment foreign key update",
					),
				)
			}
		}
	}

	for i, tableDef := range dmlCtx.tableDefs {
		if len(dmlCtx.updateCol2Expr[i]) == 0 {
			continue
		}
		alias := dmlCtx.aliases[i]
		lookup := func(name string) (int32, bool) {
			key := alias + "." + name
			if pos, ok := newColName2Idx[key]; ok {
				return pos, true
			}
			pos, ok := oldColName2Idx[key]
			return pos, ok
		}
		// Nullable join targets use the legacy per-target path. Here each row
		// belongs to the one writable target and already has its final values.
		if len(tableDef.Checks) > 0 {
			lastNodeID, err = appendCheckConstraintPlanWithColLookup(
				builder, bindCtx, tableDef, lastNodeID, selectNodeTag,
				func(name string, _ int32) (int32, bool) { return lookup(name) }, stmt.Ignore, warningOrdinal(selectNodeTag))
			if err != nil {
				return 0, err
			}
		}

		columns := asyncDatalinkUpdateColumns(dmlCtx, i, newColName2Idx)
		if len(columns) == 0 {
			continue
		}
		rowIDPos, ok := oldColName2Idx[alias+"."+catalog.Row_ID]
		if !ok {
			return 0, moerr.NewInternalErrorf(builder.GetContext(), "missing row_id for Datalink target %s", alias)
		}
		eligible, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull", []*plan.Expr{{Typ: selectNode.ProjectList[rowIDPos].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: selectNodeTag, ColPos: rowIDPos}}}})
		if err != nil {
			return 0, err
		}
		lastNodeID, err = appendAsyncDatalinkAdmission(builder, bindCtx, tableDef, columns, lastNodeID, selectNodeTag, lookup, eligible)
		if err != nil {
			return 0, err
		}
	}

	for i, tableDef := range dmlCtx.tableDefs {
		if updateAutoIncrCols[i] {
			lastNodeID = builder.appendNode(&plan.Node{
				NodeType: plan.Node_PRE_INSERT,
				Children: []int32{lastNodeID},
				PreInsertCtx: &plan.PreInsertCtx{
					Ref:         dmlCtx.objRefs[i],
					TableDef:    tableDef,
					HasAutoCol:  true,
					ColOffset:   colOffsets[i],
					IsNewUpdate: true,
				},
			}, bindCtx)
		}

	}

	lastNodeID, selectNodeTag, selectNode, err = builder.appendUpdateForeignKeyChecks(
		bindCtx,
		dmlCtx,
		lastNodeID,
		selectNodeTag,
		selectNode,
		oldColName2Idx,
		newColName2Idx,
		stmt.Ignore,
	)
	if err != nil {
		return 0, err
	}

	if stmt.HasReturning() {
		tableDef := dmlCtx.tableDefs[0]
		alias := dmlCtx.aliases[0]
		colPos := make(map[string]int32, len(tableDef.Cols))
		for _, col := range tableDef.Cols {
			qualifiedName := alias + "." + col.Name
			pos, ok := oldColName2Idx[qualifiedName]
			if !ok {
				return 0, moerr.NewInternalErrorf(
					builder.GetContext(), "DML RETURNING cannot locate old image column %s", col.Name,
				)
			}
			if newPos, ok := newColName2Idx[qualifiedName]; ok {
				pos = newPos
			}
			colPos[sqlcompat.ToLower(col.Name)] = pos
		}
		lastNodeID = builder.materializeReturningSource(
			bindCtx, lastNodeID, selectNodeTag, tableDef, dmlCtx.objRefs[0], tableDef.Name, alias, colPos,
		)
		selectNode = builder.qry.Nodes[lastNodeID]
		selectNodeTag = selectNode.BindingTags[0]
	}

	idxScanNodes := make([][]*plan.Node, len(dmlCtx.tableDefs))
	pkNeedUpdate := make([]bool, len(dmlCtx.tableDefs))
	idxNeedUpdate := make([][]bool, len(dmlCtx.tableDefs))
	updatePkOrUk := false

	for i, tableDef := range dmlCtx.tableDefs {
		if len(dmlCtx.updateCol2Expr[i]) == 0 {
			continue
		}

		alias := dmlCtx.aliases[i]

		for _, colName := range tableDef.Pkey.Names {
			if _, ok := newColName2Idx[alias+"."+colName]; ok {
				pkNeedUpdate[i] = true
				updatePkOrUk = true
				break
			}
		}

		// Moving a row also moves its partition-local index entries, even
		// when the indexed values themselves are unchanged.
		for _, ordinal := range partitionColumns(tableDef) {
			if ordinal < 0 || int(ordinal) >= len(tableDef.Cols) {
				return 0, moerr.NewInternalErrorf(builder.GetContext(), "invalid UPDATE partition column %d", ordinal)
			}
			if _, changed := newColName2Idx[alias+"."+tableDef.Cols[ordinal].Name]; changed {
				dmlCtx.updatePartCol[i] = true
				if len(tableDef.Indexes) > 0 {
					updatePkOrUk = true
				}
			}
		}

		idxNeedUpdate[i] = make([]bool, len(tableDef.Indexes))

		for j, idxDef := range tableDef.Indexes {
			for _, colName := range idxDef.Parts {
				if _, ok := newColName2Idx[alias+"."+catalog.ResolveAlias(colName)]; ok {
					idxNeedUpdate[i][j] = true
					updatePkOrUk = true
					break
				}
			}
		}
	}

	if updatePkOrUk {
		newProjTag := builder.genNewBindTag()
		newProjList := make([]*plan.Expr, len(selectNode.ProjectList))
		for i := range selectNode.ProjectList {
			newProjList[i] = &plan.Expr{
				Typ: selectNode.ProjectList[i].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: selectNodeTag,
						ColPos: int32(i),
					},
				},
			}
		}

		newProjNode := &plan.Node{
			NodeType:    plan.Node_PROJECT,
			ProjectList: newProjList,
			Children:    []int32{lastNodeID},
			BindingTags: []int32{newProjTag},
		}
		lastNodeID = builder.appendNode(newProjNode, bindCtx)
		dedupInputID := lastNodeID
		var orderedChecks []updateKeyOrderCheck

		makeUpdateIndexPartExpr := func(colPos int32, partName string, prefixLengths map[string]int) (*plan.Expr, error) {
			partName = catalog.ResolveAlias(partName)
			inputExpr := &plan.Expr{
				Typ: selectNode.ProjectList[colPos].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: selectNodeTag,
						ColPos: colPos,
						Name:   partName,
					},
				},
			}
			return builder.makeIndexPartExprFromInputExpr(inputExpr, partName, prefixLengths)
		}

		for i, tableDef := range dmlCtx.tableDefs {
			if len(dmlCtx.updateCol2Expr[i]) == 0 {
				continue
			}

			alias := dmlCtx.aliases[i]

			if pkNeedUpdate[i] {
				if len(tableDef.Pkey.Names) > 1 {
					newColName2Idx[alias+"."+catalog.CPrimaryKeyColName] = int32(len(newProjNode.ProjectList))
					args := make([]*plan.Expr, len(tableDef.Pkey.Names))

					for j, colName := range tableDef.Pkey.Names {
						colPos := int32(oldColName2Idx[alias+"."+colName])
						if updateIdx, ok := newColName2Idx[alias+"."+colName]; ok {
							colPos = int32(updateIdx)
						}

						args[j] = &plan.Expr{
							Typ: selectNode.ProjectList[colPos].Typ,
							Expr: &plan.Expr_Col{
								Col: &plan.ColRef{
									RelPos: selectNodeTag,
									ColPos: colPos,
								},
							},
						}
					}

					newPkExpr, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "serial", args)
					newProjNode.ProjectList = append(newProjNode.ProjectList, newPkExpr)
				}

				pkName := tableDef.Pkey.PkeyColName
				pkTyp := tableDef.Cols[tableDef.Name2ColIndex[pkName]].Typ
				newPK := GetColExpr(pkTyp, newProjTag, newColName2Idx[alias+"."+pkName])
				lastNodeID, err = builder.appendUpdatedPrimaryKeyDedup(bindCtx, tableDef, dmlCtx.objRefs[i], lastNodeID,
					updateOldKeys(tableDef, tableDef.Pkey.Names, &newProjNode.ProjectList, newProjTag, oldColName2Idx[alias+"."+pkName]),
					newPK, onDuplicateAction, warningOrdinal(newProjTag))
				if err != nil {
					return 0, err
				}
				if orderPos >= 0 {
					orderedChecks = append(orderedChecks, updateKeyOrderCheck{
						dedup: builder.qry.Nodes[lastNodeID], displayKey: newPK,
					})
				}
			}

			idxScanNodes[i] = make([]*plan.Node, len(tableDef.Indexes))

			for j, idxDef := range tableDef.Indexes {
				if !idxDef.Unique || !idxNeedUpdate[i][j] {
					continue
				}

				idxObjRef, idxTableDef, err := builder.compCtx.ResolveIndexTableByRef(dmlCtx.objRefs[i], idxDef.IndexTableName, bindCtx.snapshot)
				if err != nil {
					return 0, err
				}
				idxTag := builder.genNewBindTag()
				builder.addNameByColRef(idxTag, idxTableDef)

				idxScanNode := &plan.Node{
					NodeType:     plan.Node_TABLE_SCAN,
					TableDef:     idxTableDef,
					ObjRef:       idxObjRef,
					BindingTags:  []int32{idxTag},
					ScanSnapshot: bindCtx.snapshot,
				}
				idxTableNodeID := builder.appendNode(idxScanNode, bindCtx)

				prefixLengths, err := indexPartTransforms(idxDef)
				if err != nil {
					return 0, err
				}

				if len(idxDef.Parts) > 1 {
					oldColName2Idx[idxTableDef.Name+"."+catalog.IndexTableIndexColName] = int32(len(newProjNode.ProjectList))
					oldArgs := make([]*plan.Expr, len(idxDef.Parts))

					for j, colName := range idxDef.Parts {
						colName = catalog.ResolveAlias(colName)
						colPos, ok := oldColName2Idx[alias+"."+colName]
						if !ok {
							return 0, moerr.NewInternalErrorf(builder.GetContext(), "bind update err, can not find colName = %s", colName)
						}
						oldArgs[j], err = makeUpdateIndexPartExpr(colPos, colName, prefixLengths)
						if err != nil {
							return 0, err
						}
					}

					oldUkExpr, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "serial", oldArgs)
					newProjNode.ProjectList = append(newProjNode.ProjectList, oldUkExpr)

					newColName2Idx[idxTableDef.Name+"."+catalog.IndexTableIndexColName] = int32(len(newProjNode.ProjectList))
					newArgs := make([]*plan.Expr, len(idxDef.Parts))

					for j, colName := range idxDef.Parts {
						colName = catalog.ResolveAlias(colName)
						colPos, ok := oldColName2Idx[alias+"."+colName]
						if !ok {
							return 0, moerr.NewInternalErrorf(builder.GetContext(), "bind update err, can not find colName = %s", colName)
						}
						if updateIdx, ok := newColName2Idx[alias+"."+colName]; ok {
							colPos = updateIdx
						}

						newArgs[j], err = makeUpdateIndexPartExpr(colPos, colName, prefixLengths)
						if err != nil {
							return 0, err
						}
					}

					newUkExpr, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "serial", newArgs)
					newProjNode.ProjectList = append(newProjNode.ProjectList, newUkExpr)
				} else {
					partName := catalog.ResolveAlias(idxDef.Parts[0])
					if prefixLengths[partName] != 0 {
						oldColName2Idx[idxTableDef.Name+"."+catalog.IndexTableIndexColName] = int32(len(newProjNode.ProjectList))
						oldPartPos, ok := oldColName2Idx[alias+"."+partName]
						if !ok {
							return 0, moerr.NewInternalErrorf(builder.GetContext(), "bind update err, can not find colName = %s", partName)
						}
						oldPartExpr, err := makeUpdateIndexPartExpr(oldPartPos, partName, prefixLengths)
						if err != nil {
							return 0, err
						}
						newProjNode.ProjectList = append(newProjNode.ProjectList, oldPartExpr)

						newColName2Idx[idxTableDef.Name+"."+catalog.IndexTableIndexColName] = int32(len(newProjNode.ProjectList))
						newPartPos, ok := newColName2Idx[alias+"."+partName]
						if !ok {
							newPartPos = oldPartPos
						}
						newPartExpr, err := makeUpdateIndexPartExpr(newPartPos, partName, prefixLengths)
						if err != nil {
							return 0, err
						}
						newProjNode.ProjectList = append(newProjNode.ProjectList, newPartExpr)
					} else {
						oldColName2Idx[idxTableDef.Name+"."+catalog.IndexTableIndexColName] = oldColName2Idx[alias+"."+partName]
						newColName2Idx[idxTableDef.Name+"."+catalog.IndexTableIndexColName] = newColName2Idx[alias+"."+partName]
					}
				}

				rightPkPos := idxTableDef.Name2ColIndex[catalog.IndexTableIndexColName]
				pkTyp := idxTableDef.Cols[rightPkPos].Typ

				leftExpr := &plan.Expr{
					Typ: pkTyp,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: idxTag,
							ColPos: rightPkPos,
						},
					},
				}

				rightExpr := &plan.Expr{
					Typ: pkTyp,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: newProjTag,
							ColPos: newColName2Idx[idxTableDef.Name+"."+catalog.IndexTableIndexColName],
						},
					},
				}

				if len(idxDef.Parts) > 1 {
					leftExpr = constraintKey(tableDef, idxDef.Parts, leftExpr)
					rightExpr = constraintKey(tableDef, idxDef.Parts, rightExpr)
				}
				joinCond, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{
					leftExpr,
					rightExpr,
				})

				var dedupColName string
				dedupColTypes := make([]plan.Type, len(idxDef.Parts))

				if len(idxDef.Parts) == 1 {
					dedupColName = catalog.ResolveAlias(idxDef.Parts[0])
				} else {
					dedupColName = "(" + strings.Join(idxDef.Parts, ",") + ")"
				}

				for j, part := range idxDef.Parts {
					dedupColTypes[j] = tableDef.Cols[tableDef.Name2ColIndex[catalog.ResolveAlias(part)]].Typ
				}

				dedupJoinNode := &plan.Node{
					NodeType:          plan.Node_JOIN,
					Children:          []int32{idxTableNodeID, lastNodeID},
					JoinType:          plan.Node_DEDUP,
					OnList:            []*plan.Expr{joinCond},
					OnDuplicateAction: onDuplicateAction,
					DedupColName:      dedupColName,
					DedupColTypes:     dedupColTypes,
					WarningOrdinal:    warningOrdinal(newProjTag),
					DedupJoinCtx: &plan.DedupJoinCtx{
						OldColList: updateOldKeys(tableDef, idxDef.Parts, &newProjNode.ProjectList, newProjTag, oldColName2Idx[idxTableDef.Name+"."+catalog.IndexTableIndexColName]),
					},
				}

				lastNodeID = builder.appendNode(dedupJoinNode, bindCtx)
				if orderPos >= 0 {
					orderedChecks = append(orderedChecks, updateKeyOrderCheck{
						dedup:      dedupJoinNode,
						displayKey: GetColExpr(pkTyp, newProjTag, newColName2Idx[idxTableDef.Name+"."+catalog.IndexTableIndexColName]),
					})
				}
			}
		}

		if len(orderedChecks) > 0 {
			if err = builder.addUpdateKeyOrderChecks(bindCtx, dedupInputID, orderPos, orderedChecks); err != nil {
				return 0, err
			}
		}

		selectNodeTag = newProjTag
		selectNode = newProjNode
	}

	// join index tables to get old RowID
	for i, tableDef := range dmlCtx.tableDefs {
		if len(dmlCtx.updateCol2Expr[i]) == 0 {
			continue
		}

		alias := dmlCtx.aliases[i]

		for j, idxDef := range tableDef.Indexes {
			if !pkNeedUpdate[i] && !idxNeedUpdate[i][j] && !dmlCtx.updatePartCol[i] {
				continue
			}

			idxObjRef, idxTableDef, err := builder.compCtx.ResolveIndexTableByRef(dmlCtx.objRefs[i], idxDef.IndexTableName, bindCtx.snapshot)
			if err != nil {
				return 0, err
			}
			idxTag := builder.genNewBindTag()
			builder.addNameByColRef(idxTag, idxTableDef)

			idxScanNodes[i][j] = &plan.Node{
				NodeType:     plan.Node_TABLE_SCAN,
				TableDef:     idxTableDef,
				ObjRef:       idxObjRef,
				BindingTags:  []int32{idxTag},
				ScanSnapshot: bindCtx.snapshot,
			}
			idxTableNodeID := builder.appendNode(idxScanNodes[i][j], bindCtx)

			lookupColName := indexLookupColumnName(idxDef)
			rightPkPos := idxTableDef.Name2ColIndex[lookupColName]
			pkTyp := idxTableDef.Cols[rightPkPos].Typ

			rightExpr := &plan.Expr{
				Typ: pkTyp,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: idxTag,
						ColPos: rightPkPos,
					},
				},
			}

			var leftExpr *plan.Expr
			var prefixLengths map[string]int
			if isSpatialIndexDef(idxDef) {
				colPos := oldColName2Idx[alias+"."+tableDef.Pkey.PkeyColName]
				leftExpr = &plan.Expr{
					Typ: selectNode.ProjectList[colPos].Typ,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: selectNodeTag,
							ColPos: colPos,
						},
					},
				}
			} else {
				args := make([]*plan.Expr, len(idxDef.Parts))

				prefixLengths, err = indexPartTransforms(idxDef)
				if err != nil {
					return 0, err
				}

				var colPos int32
				var ok bool
				for k, colName := range idxDef.Parts {
					colName = catalog.ResolveAlias(colName)
					if colPos, ok = oldColName2Idx[alias+"."+colName]; !ok {
						errMsg := fmt.Sprintf("bind update err, can not find colName = %s", colName)
						return 0, moerr.NewInternalError(builder.GetContext(), errMsg)
					}
					inputExpr := &plan.Expr{
						Typ: selectNode.ProjectList[colPos].Typ,
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								RelPos: selectNodeTag,
								ColPos: colPos,
								Name:   colName,
							},
						},
					}
					args[k], err = builder.makeIndexPartExprFromInputExpr(inputExpr, colName, prefixLengths)
					if err != nil {
						return 0, err
					}
				}

				leftExpr = args[0]
				if indexTableStoresSerializedKey(idxDef) {
					funcName := "serial"
					if !idxDef.Unique {
						funcName = "serial_full"
					}
					leftExpr, _ = BindFuncExprImplByPlanExpr(builder.GetContext(), funcName, args)
				}
			}

			// A pre-upgrade index can contain both signs. Delete only the stored key.
			joinCond, err := bindStoredKeyEquality(builder, leftExpr, rightExpr, rightExpr.Typ)
			if err != nil {
				return 0, err
			}

			joinConditions := []*plan.Expr{joinCond}
			if indexNeedsOwnerMatch(tableDef, idxDef, prefixLengths) {
				pkName := tableDef.Pkey.PkeyColName
				basePos, ok := oldColName2Idx[alias+"."+pkName]
				if !ok || basePos < 0 || int(basePos) >= len(selectNode.ProjectList) {
					return 0, moerr.NewInternalErrorf(builder.GetContext(), "UPDATE cannot locate old primary key %s", pkName)
				}
				baseOwner := GetColExpr(selectNode.ProjectList[basePos].Typ, selectNodeTag, basePos)
				ownerCond, err := builder.bindIndexOwnerProbe(baseOwner, idxScanNodes[i][j], rightPkPos)
				if err != nil {
					return 0, err
				}
				joinConditions = append(joinConditions, ownerCond)
			}

			joinType := plan.Node_LEFT
			if !idxDef.Unique && !isSpatialIndexDef(idxDef) {
				joinType = plan.Node_INNER
			}
			lastNodeID = builder.appendNode(&plan.Node{
				NodeType: plan.Node_JOIN,
				Children: []int32{lastNodeID, idxTableNodeID},
				JoinType: joinType,
				OnList:   joinConditions,
			}, bindCtx)
		}
	}

	lockTargets := make([]*plan.LockTarget, 0)
	updateCtxList := make([]*plan.UpdateCtx, 0)

	finalProjTag := builder.genNewBindTag()
	finalColName2Idx := make(map[string]int32)
	var finalProjList []*plan.Expr

	finalProjNode := &plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{lastNodeID},
		BindingTags: []int32{finalProjTag},
	}
	lastNodeID = builder.appendNode(finalProjNode, bindCtx)

	for i, tableDef := range dmlCtx.tableDefs {
		if len(dmlCtx.updateCol2Expr[i]) == 0 {
			continue
		}

		alias := dmlCtx.aliases[i]
		insertCols := make([]plan.ColRef, len(tableDef.Cols)-1)
		updatedClusterByExpr, err := builder.makeUpdatedClusterByExpr(
			alias,
			tableDef,
			selectNode,
			selectNodeTag,
			oldColName2Idx,
			newColName2Idx,
		)
		if err != nil {
			return 0, err
		}

		for j, col := range tableDef.Cols {
			finalColIdx := len(finalProjList)

			if col.Name != catalog.Row_ID {
				insertCols[j].RelPos = finalProjTag
				insertCols[j].ColPos = int32(finalColIdx)
			}

			var finalExpr *plan.Expr
			if updatedClusterByExpr != nil && col.Name == tableDef.ClusterBy.Name {
				finalExpr = updatedClusterByExpr
			} else {
				colIdx := oldColName2Idx[alias+"."+col.Name]
				if updateIdx, ok := newColName2Idx[alias+"."+col.Name]; ok {
					colIdx = updateIdx
				}
				finalExpr = &plan.Expr{
					Typ: selectNode.ProjectList[colIdx].Typ,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: selectNodeTag,
							ColPos: colIdx,
						},
					},
				}
			}

			finalColName2Idx[alias+"."+col.Name] = int32(finalColIdx)
			finalProjList = append(finalProjList, finalExpr)
		}

		oldPkPos := finalColName2Idx[alias+"."+tableDef.Pkey.PkeyColName]
		newPkPos := oldPkPos
		if updateIdx, ok := newColName2Idx[alias+"."+tableDef.Pkey.PkeyColName]; ok {
			oldPkPos = int32(len(finalProjList))
			finalProjList = append(finalProjList, &plan.Expr{
				Typ: selectNode.ProjectList[updateIdx].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: selectNodeTag,
						ColPos: oldColName2Idx[alias+"."+tableDef.Pkey.PkeyColName],
					},
				},
			})
		}

		// InsertCols describes the new image. Retain the old routing inputs
		// separately only when a key change can move the row.
		var oldPartitionCols []plan.ColRef
		if dmlCtx.updatePartCol[i] {
			positions := partitionColumns(tableDef)
			oldPartitionCols = make([]plan.ColRef, 0, len(positions))
			for _, ordinal := range positions {
				name := alias + "." + tableDef.Cols[ordinal].Name
				pos := finalColName2Idx[name]
				if name == alias+"."+tableDef.Pkey.PkeyColName {
					pos = oldPkPos
				} else if _, changed := newColName2Idx[name]; changed {
					old, ok := oldColName2Idx[name]
					if !ok {
						return 0, moerr.NewInternalErrorf(builder.GetContext(), "UPDATE cannot locate old partition column %s", name)
					}
					pos = int32(len(finalProjList))
					finalProjList = append(finalProjList, GetColExpr(selectNode.ProjectList[old].Typ, selectNodeTag, old))
				}
				oldPartitionCols = append(oldPartitionCols, plan.ColRef{RelPos: finalProjTag, ColPos: pos})
			}
		}

		updateCtxList = append(updateCtxList, &plan.UpdateCtx{
			ObjRef:        dmlCtx.objRefs[i],
			TableDef:      tableDef,
			InsertCols:    insertCols,
			PartitionCols: oldPartitionCols,
			DeleteCols: []plan.ColRef{
				{
					RelPos: finalProjTag,
					ColPos: finalColName2Idx[alias+"."+catalog.Row_ID],
				},
				{
					RelPos: finalProjTag,
					ColPos: oldPkPos,
				},
			},
		})

		// SELECT FOR UPDATE and DELETE lock the physical row. Only a new
		// key claim needs the SQL comparison key.
		newLockPos := newPkPos
		if newPkPos != oldPkPos {
			newLockPos = constraintPos(tableDef, tableDef.Pkey.Names, &finalProjList, newPkPos)
		}
		exactCatalogRows := builder.requiresExactCatalogRows(dmlCtx.objRefs[i].GetSchemaName(), dmlCtx.objRefs[i].GetObjName())
		lockTargets = append(lockTargets, &plan.LockTarget{
			RequireExactRows:   exactCatalogRows,
			TableId:            tableDef.TblId,
			ObjRef:             dmlCtx.objRefs[i],
			PrimaryColIdxInBat: newLockPos,
			PrimaryColRelPos:   finalProjTag,
			PrimaryColTyp:      finalProjList[newPkPos].Typ,
		})
		if newPkPos != oldPkPos {
			lockTargets = append(lockTargets, &plan.LockTarget{
				RequireExactRows:   exactCatalogRows,
				TableId:            tableDef.TblId,
				ObjRef:             dmlCtx.objRefs[i],
				PrimaryColIdxInBat: oldPkPos,
				PrimaryColRelPos:   finalProjTag,
				PrimaryColTyp:      finalProjList[oldPkPos].Typ,
			})
		}

		for j, idxNode := range idxScanNodes[i] {
			if !pkNeedUpdate[i] && !idxNeedUpdate[i][j] && !dmlCtx.updatePartCol[i] {
				continue
			}

			insertCols := make([]plan.ColRef, 2)
			deleteCols := make([]plan.ColRef, 2)

			idxNodeTag := idxNode.BindingTags[0]

			oldIdx := len(finalProjList)
			rowIDIdx := idxNode.TableDef.Name2ColIndex[catalog.Row_ID]
			finalProjList = append(finalProjList, &plan.Expr{
				Typ: idxNode.TableDef.Cols[rowIDIdx].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: idxNodeTag,
						ColPos: rowIDIdx,
					},
				},
			})
			deleteCols[0].RelPos = finalProjTag
			deleteCols[0].ColPos = int32(oldIdx)

			oldIdx = len(finalProjList)
			lookupColName := indexLookupColumnName(tableDef.Indexes[j])
			idxColIdx := idxNode.TableDef.Name2ColIndex[lookupColName]
			finalProjList = append(finalProjList, &plan.Expr{
				Typ: idxNode.TableDef.Cols[idxColIdx].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: idxNodeTag,
						ColPos: idxColIdx,
					},
				},
			})
			deleteCols[1].RelPos = finalProjTag
			deleteCols[1].ColPos = int32(oldIdx)

			newIdx := oldIdx

			idxDef := tableDef.Indexes[j]
			prefixLengths, err := indexPartTransforms(idxDef)
			if err != nil {
				return 0, err
			}
			if idxDef.Unique {
				if idxNeedUpdate[i][j] {
					newPos := newColName2Idx[idxNode.TableDef.Name+"."+catalog.IndexTableIndexColName]
					newIdxExpr := &plan.Expr{
						Typ: selectNode.ProjectList[newPos].Typ,
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								RelPos: selectNodeTag,
								ColPos: newPos,
							},
						},
					}

					newIdx = len(finalProjList)
					finalProjList = append(finalProjList, newIdxExpr)
				}
			} else {
				var newIdxExpr *plan.Expr
				if !indexTableStoresSerializedKey(idxDef) {
					realColName := indexPrimaryPartName(idxDef)
					colPos := int32(oldColName2Idx[alias+"."+realColName])
					if updateIdx, ok := newColName2Idx[alias+"."+realColName]; ok {
						colPos = int32(updateIdx)
					}
					inputExpr := &plan.Expr{
						Typ: selectNode.ProjectList[colPos].Typ,
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								RelPos: selectNodeTag,
								ColPos: colPos,
								Name:   realColName,
							},
						},
					}
					newIdxExpr, err = builder.makeIndexPartExprFromInputExpr(inputExpr, realColName, prefixLengths)
					if err != nil {
						return 0, err
					}
				} else {
					args := make([]*plan.Expr, len(idxDef.Parts))

					for k, colName := range idxDef.Parts {
						realColName := catalog.ResolveAlias(colName)
						colPos := int32(oldColName2Idx[alias+"."+realColName])
						if updateIdx, ok := newColName2Idx[alias+"."+realColName]; ok {
							colPos = int32(updateIdx)
						}
						args[k] = &plan.Expr{
							Typ: selectNode.ProjectList[colPos].Typ,
							Expr: &plan.Expr_Col{
								Col: &plan.ColRef{
									RelPos: selectNodeTag,
									ColPos: colPos,
									Name:   realColName,
								},
							},
						}
						args[k], err = builder.makeIndexPartExprFromInputExpr(args[k], realColName, prefixLengths)
						if err != nil {
							return 0, err
						}
					}

					funcName := "serial"
					if !idxDef.Unique {
						funcName = "serial_full"
					}
					newIdxExpr, _ = BindFuncExprImplByPlanExpr(builder.GetContext(), funcName, args)
				}

				newIdx = len(finalProjList)
				finalProjList = append(finalProjList, newIdxExpr)
			}

			insertCols[0].RelPos = finalProjTag
			insertCols[0].ColPos = int32(newIdx)

			insertCols[1].RelPos = finalProjTag
			insertCols[1].ColPos = finalColName2Idx[alias+"."+tableDef.Pkey.PkeyColName]

			updateCtxList = append(updateCtxList, &plan.UpdateCtx{
				ObjRef:     idxNode.ObjRef,
				TableDef:   idxNode.TableDef,
				InsertCols: insertCols,
				DeleteCols: deleteCols,
			})

			if idxDef.Unique {
				lockTargets = append(lockTargets, &plan.LockTarget{
					TableId:            idxNode.TableDef.TblId,
					ObjRef:             idxNode.ObjRef,
					PrimaryColIdxInBat: int32(oldIdx),
					PrimaryColRelPos:   finalProjTag,
					PrimaryColTyp:      finalProjList[oldIdx].Typ,
				})
				if idxNeedUpdate[i][j] {
					lockTargets = append(lockTargets, &plan.LockTarget{
						TableId:            idxNode.TableDef.TblId,
						ObjRef:             idxNode.ObjRef,
						PrimaryColIdxInBat: constraintPos(tableDef, idxDef.Parts, &finalProjList, int32(newIdx)),
						PrimaryColRelPos:   finalProjTag,
						PrimaryColTyp:      finalProjList[newIdx].Typ,
					})
				}
			}
		}
	}

	// Count final stored images before the writer fans out to indexes or S3.
	// RETURNING owns a matched-row spool whose cardinality must not change.
	// A comma-join UPDATE may list read-only sources alongside its sole writable
	// target; multi-target statements were routed to buildTableUpdate earlier.
	targetIdx := -1
	for i, assigned := range dmlCtx.updateCol2Expr {
		if len(assigned) > 0 {
			targetIdx = i
			break
		}
	}
	var changeCount *plan.UpdateCountCtx
	if !stmt.HasReturning() && targetIdx >= 0 &&
		shouldCountClientUpdateChanges(builder.compCtx, []*ObjectRef{dmlCtx.objRefs[targetIdx]}) {
		weight, err := builder.updateChangeWeight(dmlCtx.tableDefs[targetIdx], selectNode.ProjectList,
			selectNodeTag, updatePositions(dmlCtx.aliases[targetIdx], oldColName2Idx, newColName2Idx))
		if err != nil {
			return 0, err
		}
		if weight != nil {
			changeCount = &plan.UpdateCountCtx{Column: int32(len(finalProjList))}
			finalProjList = append(finalProjList, weight)
		}
	}
	finalProjNode.ProjectList = finalProjList

	// Synchronous irregular indexes share the exact final row image with the
	// base-table MULTI_UPDATE. Their stale entries are deleted by the immutable
	// old PK and rebuilt after createQuery from this materialized step. Async
	// indexes are deliberately absent and remain CDC-only.
	hasInlineIrregularMaintenance := false
	for i, indexes := range inlineIrregularIndexes {
		if len(indexes) == 0 {
			continue
		}
		// Gate every synchronous maintenance branch on the existing base/regular-
		// index lock before the final row image is fanned out. Preserve the complete
		// image because the shared sink and RETURNING consume it positionally.
		lastNodeID = builder.appendNode(&plan.Node{
			NodeType:       plan.Node_LOCK_OP,
			Children:       []int32{lastNodeID},
			TableDef:       dmlCtx.tableDefs[i],
			BindingTags:    []int32{finalProjTag},
			LockTargets:    lockTargets,
			UpdateCountCtx: changeCount,
		}, bindCtx)
		if builder.preserveLockProjection == nil {
			builder.preserveLockProjection = make(map[int32]struct{})
		}
		builder.preserveLockProjection[lastNodeID] = struct{}{}

		pkPos := updateCtxList[0].DeleteCols[1].ColPos
		lastNodeID, err = builder.appendOnDupIrregularMaintSource(
			bindCtx,
			lastNodeID,
			finalProjTag,
			pkPos,
			indexes,
			dmlCtx.tableDefs[i],
			dmlCtx.objRefs[i],
		)
		if err != nil {
			return 0, err
		}
		if changeCount != nil {
			// The maintenance branches are added after pruning and address
			// the locked image positionally. Keep the same column layout at
			// the shared sink, including the trailing change marker.
			if builder.preserveSinkProjection == nil {
				builder.preserveSinkProjection = make(map[int32]struct{})
			}
			builder.preserveSinkProjection[builder.qry.Steps[builder.irregularMaintSourceStep]] = struct{}{}
		}
		hasInlineIrregularMaintenance = true
		// Multi-target UPDATE is routed to the legacy planner before this point,
		// so at most one target can require inline irregular maintenance here.
		break
	}

	dmlNode := &plan.Node{
		NodeType:      plan.Node_MULTI_UPDATE,
		BindingTags:   []int32{builder.genNewBindTag()},
		UpdateCtxList: updateCtxList,
	}

	if !hasInlineIrregularMaintenance {
		lockTableDef := dmlCtx.tableDefs[0]
		if targetIdx >= 0 {
			lockTableDef = dmlCtx.tableDefs[targetIdx]
		}
		lastNodeID = builder.appendNode(&plan.Node{
			NodeType:       plan.Node_LOCK_OP,
			Children:       []int32{lastNodeID},
			TableDef:       lockTableDef,
			BindingTags:    []int32{builder.genNewBindTag()},
			LockTargets:    lockTargets,
			UpdateCountCtx: changeCount,
		}, bindCtx)
		if changeCount != nil {
			if builder.preserveLockProjection == nil {
				builder.preserveLockProjection = make(map[int32]struct{})
			}
			builder.preserveLockProjection[lastNodeID] = struct{}{}
		}
	}
	reCheckifNeedLockWholeTable(builder)

	dmlNode.Children = append(dmlNode.Children, lastNodeID)
	lastNodeID = builder.appendNode(dmlNode, bindCtx)

	return lastNodeID, err
}

func irregularIndexAffectedByUpdate(
	tableDef *plan.TableDef,
	idxDef *plan.IndexDef,
	updateCols map[string]tree.Expr,
) (bool, error) {
	columnUpdated := func(colName string) bool {
		colName = catalog.ResolveAlias(colName)
		if _, ok := updateCols[colName]; ok {
			return true
		}
		if tableDef == nil {
			return false
		}
		colPos, ok := tableDef.Name2ColIndex[colName]
		return ok && colPos >= 0 && int(colPos) < len(tableDef.Cols) && tableDef.Cols[colPos].OnUpdate != nil
	}

	for _, part := range idxDef.Parts {
		if columnUpdated(part) {
			return true, nil
		}
	}

	p, ok := indexplugin.Get(idxDef.IndexAlgo)
	if !ok {
		for _, colName := range indexDefIncludedColumnsBestEffort(idxDef) {
			if columnUpdated(colName) {
				return true, nil
			}
		}
		return false, nil
	}
	rewriteHook, ok := p.Plan().(planplugin.UpdateColumnRewriteHook)
	if !ok {
		return false, nil
	}
	affectedCols := make(map[string]struct{}, len(updateCols))
	for colName := range updateCols {
		affectedCols[colName] = struct{}{}
	}
	if tableDef != nil {
		for _, col := range tableDef.Cols {
			if col.OnUpdate != nil {
				affectedCols[col.Name] = struct{}{}
			}
		}
	}
	for colName := range affectedCols {
		affected, err := rewriteHook.UpdateColumnRequiresIndexRewrite(tableDef, idxDef, colName)
		if err != nil {
			return false, err
		}
		if affected {
			return true, nil
		}
	}
	return false, nil
}

// classifyIrregularIndexesForUpdate separates synchronous inline maintenance
// from CDC-only indexes using plugin metadata. The bool return preserves the
// legacy route only for an affected irregular algorithm that has not migrated to
// the plugin contract (currently MASTER); supported plugin indexes never fall
// back. A synchronous-index PK update is rejected here, before lock/mutation
// nodes are built, because its hidden rows are keyed by the old source PK.
func classifyIrregularIndexesForUpdate(
	ctx context.Context,
	tableDef *plan.TableDef,
	updateCols map[string]tree.Expr,
) (inline []*plan.IndexDef, legacyRoute bool, err error) {
	if tableDef == nil || len(updateCols) == 0 {
		return nil, false, nil
	}

	pkUpdated := primaryKeyUpdated(tableDef, updateCols)
	affectedSyncGroups := make(map[string]bool)
	for _, idxDef := range tableDef.Indexes {
		if catalog.IsRegularIndexAlgo(idxDef.IndexAlgo) {
			continue
		}
		affected, err := irregularIndexAffectedByUpdate(tableDef, idxDef, updateCols)
		if err != nil {
			return nil, false, err
		}

		p, ok := indexplugin.Get(idxDef.IndexAlgo)
		if !ok {
			if affected || pkUpdated {
				return nil, true, nil
			}
			continue
		}
		desc := p.Catalog().SyncDescriptor()
		if desc.AlwaysAsync {
			continue
		}
		async, err := catalog.IndexParamAsync(idxDef.IndexAlgoParams)
		if err != nil {
			return nil, false, err
		}
		if async {
			continue
		}
		if pkUpdated {
			return nil, false, newUpdatePlannerRouteError(
				updatePlannerRejected,
				updateRouteReasonIrregularIndex,
				moerr.NewUnsupportedDML(
					ctx,
					"update primary key on a table with a synchronous full-text/vector index"),
			)
		}
		if affected {
			affectedSyncGroups[idxDef.IndexName+"\x00"+idxDef.IndexTableName] = true
		}
	}

	for _, idxDef := range tableDef.Indexes {
		if !idxDef.TableExist || !affectedSyncGroups[idxDef.IndexName+"\x00"+idxDef.IndexTableName] {
			continue
		}
		inline = append(inline, idxDef)
	}
	return inline, false, nil
}

func primaryKeyUpdated[T any](tableDef *plan.TableDef, updateCols map[string]T) bool {
	if tableDef == nil || tableDef.Pkey == nil || len(updateCols) == 0 {
		return false
	}
	for _, colName := range tableDef.Pkey.Names {
		if _, ok := updateCols[catalog.ResolveAlias(colName)]; ok {
			return true
		}
	}
	if tableDef.Pkey.PkeyColName != "" && tableDef.Pkey.PkeyColName != catalog.CPrimaryKeyColName {
		_, ok := updateCols[catalog.ResolveAlias(tableDef.Pkey.PkeyColName)]
		return ok
	}
	return false
}

func (builder *QueryBuilder) appendUpdateFromDedupNode(
	bindCtx *BindContext,
	lastNodeID int32,
	selectNode *plan.Node,
	selectNodeTag int32,
	dmlCtx *DMLContext,
	oldColName2Idx map[string]int32,
	newColName2Idx map[string]int32,
) (int32, *plan.Node, int32, error) {
	// Dedup duplicate source matches by partitioning on the target row's
	// physical identity (row_id), not on the whole old target row. Partitioning
	// on every old column is unsafe: GEOMETRY32 (T_geometry32) has no comparator
	// in pkg/compare so Node_PARTITION would build a nil comparator and crash,
	// float columns compare NaN != NaN so duplicate matches against a target row
	// holding NaN stop being recognized as duplicates, and two distinct rows
	// whose columns happen to be equal would be wrongly merged into one. row_id
	// is stable, unique, and always comparable. For multi-target UPDATE ... FROM
	// the key is the combination of every updated target table's row_id.
	partitionColPositions := make([]int32, 0)
	for i, alias := range dmlCtx.aliases {
		if len(dmlCtx.updateCol2Expr[i]) == 0 {
			continue
		}

		if pos, ok := oldColName2Idx[alias+"."+catalog.Row_ID]; ok {
			partitionColPositions = append(partitionColPositions, pos)
		}
	}

	return builder.appendRowNumberDedupNode(bindCtx, lastNodeID, selectNode, selectNodeTag, partitionColPositions)
}

func (builder *QueryBuilder) appendRowNumberDedupNode(
	bindCtx *BindContext,
	lastNodeID int32,
	selectNode *plan.Node,
	selectNodeTag int32,
	partitionColPositions []int32,
) (int32, *plan.Node, int32, error) {
	return builder.appendRowNumberGuardNode(
		bindCtx, lastNodeID, selectNode, selectNodeTag, partitionColPositions, "", "")
}

func (builder *QueryBuilder) appendRowNumberGuardNode(
	bindCtx *BindContext,
	lastNodeID int32,
	selectNode *plan.Node,
	selectNodeTag int32,
	partitionColPositions []int32,
	duplicateErrorMessage string,
	duplicateErrorType string,
) (int32, *plan.Node, int32, error) {
	partitionByExprs := make([]*plan.Expr, 0, len(partitionColPositions))
	childColExpr := func(pos int32) *plan.Expr {
		e := selectNode.ProjectList[pos]
		name := ""
		if col, ok := e.Expr.(*plan.Expr_Col); ok {
			name = col.Col.Name
		}
		return &plan.Expr{
			Typ: e.Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: selectNodeTag,
					ColPos: pos,
					Name:   name,
				},
			},
		}
	}
	for _, pos := range partitionColPositions {
		partitionByExprs = append(partitionByExprs, childColExpr(pos))
	}
	if len(partitionByExprs) == 0 {
		return lastNodeID, selectNode, selectNodeTag, nil
	}

	windowTag := builder.genNewBindTag()
	partitionBy := make([]*plan.OrderBySpec, 0, len(partitionByExprs))
	for _, expr := range partitionByExprs {
		partitionBy = append(partitionBy, &plan.OrderBySpec{
			Expr: expr,
			Flag: plan.OrderBySpec_INTERNAL,
		})
	}
	lastNodeID = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PARTITION,
		Children:    []int32{lastNodeID},
		OrderBy:     partitionBy,
		BindingTags: []int32{windowTag},
	}, bindCtx)

	rowNumberFunc, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "row_number", nil)
	if err != nil {
		return 0, nil, 0, err
	}
	rowNumberExpr := &plan.Expr{
		Typ: rowNumberFunc.Typ,
		Expr: &plan.Expr_W{
			W: &plan.WindowSpec{
				WindowFunc:  rowNumberFunc,
				Name:        "row_number",
				PartitionBy: partitionByExprs,
				Frame: &plan.FrameClause{
					Type: plan.FrameClause_ROWS,
					Start: &plan.FrameBound{
						Type:      plan.FrameBound_PRECEDING,
						UnBounded: true,
					},
					End: &plan.FrameBound{
						Type:      plan.FrameBound_FOLLOWING,
						UnBounded: true,
					},
				},
			},
		},
	}
	rowNumberIdx := int32(0)
	rowNumberProjectPos := int32(len(selectNode.ProjectList))
	lastNodeID = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_WINDOW,
		Children:    []int32{lastNodeID},
		WinSpecList: []*plan.Expr{rowNumberExpr},
		WindowIdx:   rowNumberIdx,
		BindingTags: []int32{windowTag},
	}, bindCtx)

	windowProjectTag := builder.genNewBindTag()
	windowProjectList := make([]*plan.Expr, 0, len(selectNode.ProjectList)+1)
	for pos := range selectNode.ProjectList {
		windowProjectList = append(windowProjectList, childColExpr(int32(pos)))
	}
	windowProjectList = append(windowProjectList, &plan.Expr{
		Typ: rowNumberFunc.Typ,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: windowTag,
				ColPos: rowNumberIdx,
				Name:   "__mo_update_from_dedup_row_number",
			},
		},
	})
	lastNodeID = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{lastNodeID},
		ProjectList: windowProjectList,
		BindingTags: []int32{windowProjectTag},
	}, bindCtx)

	rowNumberCol := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_int64), NotNullable: true},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: windowProjectTag,
				ColPos: rowNumberProjectPos,
				Name:   "__mo_update_from_dedup_row_number",
			},
		},
	}
	keepFirstRowExpr, err := BindFuncExprImplByPlanExpr(
		builder.GetContext(), "=", []*plan.Expr{rowNumberCol, makePlan2Int64ConstExprWithType(1)})
	if err != nil {
		return 0, nil, 0, err
	}
	guardExpr := keepFirstRowExpr
	if duplicateErrorType != "" {
		guardExpr, err = BindFuncExprImplByPlanExpr(
			builder.GetContext(),
			"assert",
			[]*plan.Expr{
				keepFirstRowExpr,
				makePlan2StringConstExprWithType(duplicateErrorMessage),
				makePlan2StringConstExprWithType(duplicateErrorType),
			},
		)
		if err != nil {
			return 0, nil, 0, err
		}
	}
	lastNodeID = builder.appendNode(&plan.Node{
		NodeType:   plan.Node_FILTER,
		Children:   []int32{lastNodeID},
		FilterList: []*plan.Expr{guardExpr},
	}, bindCtx)

	projectList := make([]*plan.Expr, len(selectNode.ProjectList))
	for pos, e := range selectNode.ProjectList {
		name := ""
		if col, ok := e.Expr.(*plan.Expr_Col); ok {
			name = col.Col.Name
		}
		projectList[pos] = &plan.Expr{
			Typ: e.Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: windowProjectTag,
					ColPos: int32(pos),
					Name:   name,
				},
			},
		}
	}

	projectNode := &plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{lastNodeID},
		ProjectList: projectList,
		BindingTags: []int32{builder.genNewBindTag()},
	}
	lastNodeID = builder.appendNode(projectNode, bindCtx)
	return lastNodeID, projectNode, projectNode.BindingTags[0], nil
}
