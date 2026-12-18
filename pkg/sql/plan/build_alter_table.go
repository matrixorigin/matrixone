// Copyright 2023 Matrix Origin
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
	"bytes"
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/gogo/protobuf/proto"
	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"go.uber.org/zap"
)

func skipPkDedup(old, new *TableDef, sourceColumns map[string]selectExpr, preservedGenerated map[string]bool) bool {
	oldPk := old.Pkey
	newPk := new.Pkey

	noOldPk := oldPk == nil || oldPk.PkeyColName == catalog.FakePrimaryKeyColName
	noNewPk := newPk == nil || newPk.PkeyColName == catalog.FakePrimaryKeyColName
	if noNewPk {
		return true
	}

	if noOldPk {
		return false
	}

	// The copy INSERT can skip PK dedup only when every target key value is
	// guaranteed to be identical to its source value. Matching column names are
	// not enough: a type conversion can collapse distinct values during copy.
	oldParts := AlterCopyPrimaryKeyParts(oldPk)
	newParts := AlterCopyPrimaryKeyParts(newPk)
	if len(oldParts) == 0 || !slices.Equal(oldParts, newParts) {
		return false
	}
	return alterCopyKeyPartsValueUnchanged(old, new, newParts, sourceColumns, preservedGenerated)
}

// AlterCopyPrimaryKeyParts returns the logical columns of a real primary key.
func AlterCopyPrimaryKeyParts(pk *PrimaryKeyDef) []string {
	if pk == nil || pk.PkeyColName == "" || catalog.IsFakePkName(pk.PkeyColName) {
		return nil
	}
	if len(pk.Names) > 0 {
		return pk.Names
	}
	if pk.PkeyColName == catalog.CPrimaryKeyColName {
		return nil
	}
	return []string{pk.PkeyColName}
}

func skipUniqueIdxDedup(old, new *TableDef, sourceColumns map[string]selectExpr, preservedGenerated map[string]bool) map[string]bool {
	var skip map[string]bool
	// In spite of the O(n^2) complexity,
	// it's rare for a table to have enough indexes to cause
	// meaningful performance degradation.
	for _, idx := range new.Indexes {
		if !idx.Unique {
			continue
		}
		for _, oldidx := range old.Indexes {
			if !oldidx.Unique {
				continue
			}
			if oldidx.IndexName == idx.IndexName &&
				slices.Equal(idx.Parts, oldidx.Parts) &&
				oldidx.IndexAlgo == idx.IndexAlgo &&
				oldidx.IndexAlgoParams == idx.IndexAlgoParams &&
				alterCopyKeyPartsValueUnchanged(old, new, idx.Parts, sourceColumns, preservedGenerated) {
				if skip == nil {
					skip = make(map[string]bool)
				}
				skip[idx.IndexName] = true
				break
			}
		}
	}
	return skip
}

func alterCopyKeyPartsValueUnchanged(
	old, new *TableDef,
	parts []string,
	sourceColumns map[string]selectExpr,
	preservedGenerated map[string]bool,
) bool {
	for _, part := range parts {
		name := catalog.ResolveAlias(part)
		source, ok := sourceColumns[name]
		// A same-name DROP/ADD creates a new target column, even when its type is
		// identical to the removed column. The copy INSERT then supplies a default
		// (or generated) value instead of reading the old column. Dedup can only be
		// skipped when the planner's source mapping proves this exact target key is
		// copied from the corresponding old key column.
		if !ok || source.sexprType != exprColumnName || !sqlcompat.EqualFold(source.sexprStr, name) {
			return false
		}
		oldCol := FindColumn(old.Cols, name)
		newCol := FindColumn(new.Cols, name)
		if oldCol != nil && newCol != nil && oldCol.GeneratedCol != nil && preservedGenerated[newCol.Name] {
			continue
		}
		if !AlterCopyKeyColumnValueUnchanged(oldCol, newCol, true) {
			return false
		}
	}
	return true
}

// AlterCopyKeyColumnValueUnchanged checks whether COPY can preserve a key value.
// Source identity is checked separately by the owner of the COPY mapping.
func AlterCopyKeyColumnValueUnchanged(oldCol, newCol *ColDef, sameNullability bool) bool {
	if oldCol == nil || newCol == nil {
		return false
	}
	// Unless the caller proved a generated value is preserved, recomputation may
	// change it even when the expression is unchanged. Keep dedup enabled.
	if oldCol.GeneratedCol != nil || newCol.GeneratedCol != nil {
		return false
	}
	return alterCopyTypeValueUnchanged(oldCol, newCol, sameNullability)
}

// alterCopyTypeValueUnchanged compares value semantics, not type provenance.
func alterCopyTypeValueUnchanged(oldCol, newCol *ColDef, sameNullability bool) bool {
	oldTyp, newTyp := &oldCol.Typ, &newCol.Typ
	return oldTyp.Id == newTyp.Id &&
		(!sameNullability || AlterCopyColumnNotNull(oldCol) == AlterCopyColumnNotNull(newCol)) &&
		oldTyp.AutoIncr == newTyp.AutoIncr &&
		oldTyp.Width == newTyp.Width &&
		oldTyp.Scale == newTyp.Scale &&
		sameTypeMemberDomain(oldTyp, newTyp)
}

// AlterCopyColumnNotNull reads the DDL constraint used by COPY INSERT and the
// catalog. A new plan column may not carry the catalog's derived Type.NotNullable.
func AlterCopyColumnNotNull(col *ColDef) bool {
	if col.Default != nil {
		return !col.Default.NullAbility
	}
	return col.NotNull || col.Typ.NotNullable
}

func buildAlterTableCopy(stmt *tree.AlterTable, cctx CompilerContext) (*Plan, error) {
	return BuildAlterTableCopy(stmt, cctx, nil)
}

// BuildAlterTableCopy finalizes the COPY projection and index policy. The
// execution owner supplies recompute only after checking stored values under
// the source locks.
func BuildAlterTableCopy(stmt *tree.AlterTable, cctx CompilerContext, recompute map[string]bool) (*Plan, error) {
	ctx := cctx.GetContext()
	// 1. get origin table name and Schema name
	schemaName, tableName := string(stmt.Table.Schema()), string(stmt.Table.Name())
	if schemaName == "" {
		schemaName = cctx.DefaultDatabase()
	}

	var snapshot *Snapshot
	var tableDef *TableDef
	var err error
	if resolver, ok := cctx.(interface {
		ResolveForAlterCopy(string, string) (*ObjectRef, *TableDef, error)
	}); ok {
		_, tableDef, err = resolver.ResolveForAlterCopy(schemaName, tableName)
	} else {
		_, tableDef, err = cctx.Resolve(schemaName, tableName, snapshot)
		tableDef = CloneTableDefForPlan(tableDef, true)
	}
	if err != nil {
		return nil, err
	}
	if tableDef == nil {
		return nil, moerr.NewNoSuchTable(ctx, schemaName, tableName)
	}
	if err := MigrateLegacyCatalogTableDef(ctx, tableDef); err != nil {
		return nil, err
	}

	isClusterTable := util.TableIsClusterTable(tableDef.GetTableType())
	accountId, err := cctx.GetAccountId()
	if err != nil {
		return nil, err
	}
	if isClusterTable && accountId != catalog.System_Account {
		return nil, moerr.NewInternalError(ctx, "only the sys account can alter the cluster table")
	}

	// 2. split alter_option list
	copyTableDef, err := buildCopyTableDef(ctx, tableDef)
	if err != nil {
		return nil, err
	}
	alterTableCtx := initAlterTableContext(tableDef, copyTableDef, schemaName)
	alterTableCtx.recomputeGenerated = recompute

	// 3. check alter_option list
	// set name for anonymous foreign key.
	tmpForeignKeyId := 0
	validAlterSpecs := stmt.Options
	for _, spec := range validAlterSpecs {
		if alterOpt, ok := spec.(*tree.AlterOptionAdd); ok {
			if foreignKey, ok2 := alterOpt.Def.(*tree.ForeignKey); ok2 && foreignKey.Name == "" {
				foreignKey.Name = fmt.Sprintf("fk_%d", tmpForeignKeyId)
			}
		}
	}

	// 4. traverse and handle alter options
	alterTablePlan := &plan.AlterTable{
		Database:       schemaName,
		TableDef:       tableDef,
		CopyTableDef:   copyTableDef,
		IsClusterTable: isClusterTable,
		AlgorithmType:  plan.AlterTable_COPY,
	}

	const unsupportedErrorFmt = "unsupported alter option in copy mode: %s"

	for _, spec := range validAlterSpecs {
		switch option := spec.(type) {
		case *tree.AlterOptionAdd:
			switch optionAdd := option.Def.(type) {
			case *tree.PrimaryKeyIndex:
				err = AddPrimaryKey(cctx, alterTablePlan, optionAdd, alterTableCtx)
			default:
				// column adding is handled in *tree.AlterAddCol
				// various indexes\fks adding are handled in inplace mode.
				return nil, moerr.NewInvalidInputf(ctx,
					unsupportedErrorFmt, formatTreeNode(option))
			}
		case *tree.AlterOptionDrop:
			switch option.Typ {
			case tree.AlterTableDropColumn:
				err = DropColumn(cctx, alterTablePlan, string(option.Name), alterTableCtx)
			case tree.AlterTableDropPrimaryKey:
				err = DropPrimaryKey(cctx, alterTablePlan, alterTableCtx)
			default:
				// various indexes\fks dropping are handled in inplace mode.
				return nil, moerr.NewInvalidInputf(ctx,
					unsupportedErrorFmt, formatTreeNode(option))
			}
		case *tree.AlterAddCol:
			err = AddColumn(cctx, alterTablePlan, option, alterTableCtx)
			if err == nil {
				alterTableCtx.recordGeneratedRedefinition(copyTableDef, option.Column)
			}
		case *tree.AlterTableModifyColumnClause:
			err = ModifyColumn(cctx, alterTablePlan, option)
			if err == nil {
				alterTableCtx.recordGeneratedRedefinition(copyTableDef, option.NewColumn)
			}
		case *tree.AlterTableChangeColumnClause:
			err = ChangeColumn(cctx, alterTablePlan, option, alterTableCtx)
			if err == nil {
				alterTableCtx.recordGeneratedRedefinition(copyTableDef, option.NewColumn)
			}
		case *tree.AlterTableRenameColumnClause:
			err = RenameColumn(cctx, alterTablePlan, option, alterTableCtx)
		case *tree.AlterTableAlterColumnClause:
			// Changing a default does not change values already stored in the table.
			err = alterColumn(cctx, alterTablePlan, option)
		case *tree.AlterTableOrderByColumnClause:
			err = OrderByColumn(cctx, alterTablePlan, option, alterTableCtx)
		case *tree.AlterOptionAlgorithm:
			// algorithm hint parsed for compatibility; the actual algorithm
			// is resolved by ResolveAlterTableAlgorithm via the full options list
		case *tree.AlterOptionLock:
			// lock already validated by resolveAndValidateLock; no-op here
		default:
			return nil, moerr.NewInvalidInputf(ctx,
				unsupportedErrorFmt, formatTreeNode(option))
		}
		if err != nil {
			return nil, err
		}
	}

	if err := remapAlterCopySchemaExpressions(cctx, tableDef, copyTableDef, alterTableCtx); err != nil {
		return nil, err
	}
	preservedGenerated := alterCopyPreservedGeneratedColumns(tableDef, copyTableDef, alterTableCtx)
	if err = checkAlterCopyReferencedColumns(cctx, tableDef, copyTableDef, alterTableCtx, preservedGenerated); err != nil {
		return nil, err
	}
	// Prove cloning from the final schema and actual source projection,
	// after every clause.
	locatorUnchanged := alterCopyPrimaryKeyUnchanged(tableDef, copyTableDef, alterTableCtx, preservedGenerated)
	copyFakePKCol := catalog.IsFakePkName(tableDef.Pkey.PkeyColName) && locatorUnchanged
	cloneIndexes, err := alterCopyCloneIndexes(tableDef, copyTableDef, alterTableCtx, preservedGenerated, locatorUnchanged)
	if err != nil {
		return nil, err
	}

	// COPY executes this SQL with the ordinary-mode internal parser, regardless
	// of the initiating session's SQL mode.
	createTmpDdl, _, err := constructCreateTableSQL(cctx, copyTableDef, snapshot, true, nil, true)
	if err != nil {
		return nil, err
	}

	alterTablePlan.CreateTmpTableSql = createTmpDdl

	opt := &plan.AlterCopyOpt{
		SkipPkDedup:        skipPkDedup(tableDef, copyTableDef, alterTableCtx.alterColMap, preservedGenerated),
		TargetTableName:    copyTableDef.Name,
		SkipUniqueIdxDedup: skipUniqueIdxDedup(tableDef, copyTableDef, alterTableCtx.alterColMap, preservedGenerated),
	}

	opt.SkipIndexesCopy = cloneIndexes

	alterTablePlan.Options = opt
	logutil.Info("alter copy option",
		zap.Any("originPk", tableDef.Pkey),
		zap.Any("copyPk", copyTableDef.Pkey),
		zap.Bool("locatorUnchanged", locatorUnchanged),
		zap.Any("option", opt))

	alterTablePlan.InsertTmpDataSql = buildAlterInsertDataSQL(alterTableCtx, copyTableDef, copyFakePKCol, preservedGenerated)

	alterTablePlan.ChangeTblColIdMap = alterTableCtx.changColDefMap
	alterTablePlan.UpdateFkSqls = append(alterTablePlan.UpdateFkSqls, alterTableCtx.UpdateSqls...)
	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_ALTER_TABLE,
				Definition: &plan.DataDefinition_AlterTable{
					AlterTable: alterTablePlan,
				},
			},
		},
	}, nil
}

var ID atomic.Int64

func buildAlterInsertDataSQL(
	alterCtx *AlterTableContext,
	target *TableDef,
	copyFakePK bool,
	preservedGenerated map[string]bool,
) string {
	var columns, expressions bytes.Buffer
	project := func(name, expr string) {
		if columns.Len() > 0 {
			columns.WriteString(", ")
			expressions.WriteString(", ")
		}
		columns.WriteString(sqlquote.Ident(name))
		expressions.WriteString(expr)
	}
	for _, col := range target.Cols {
		src, ok := alterCtx.alterColMap[col.Name]
		if !ok || (col.GeneratedCol != nil && !preservedGenerated[col.Name]) {
			continue
		}
		expr := src.sexprStr
		if src.sexprType == exprColumnName {
			expr = sqlquote.Ident(expr)
		} else if col.Typ.AutoIncr {
			// Allocate new values while preserving existing values, including zero.
			expr = "NULL"
		}
		project(col.Name, expr)
	}

	if copyFakePK {
		// Cloned index entries still address the original hidden keys, including gaps.
		project(catalog.FakePrimaryKeyColName, sqlquote.Ident(catalog.FakePrimaryKeyColName))
	}
	if columns.Len() == 0 {
		// INSERT SELECT still needs one input per source row when every copied
		// column is recomputed. Use an independently produced target value.
		for _, col := range target.Cols {
			if col.Hidden && !catalog.IsFakePkName(col.Name) {
				continue
			}
			expr := col.Default.GetOriginString()
			if gen := col.GeneratedCol; gen != nil {
				if exprHasColRef(gen.Expr) {
					continue
				}
				expr = gen.OriginString
			}
			if expr == "" {
				expr = "NULL"
			}
			project(col.Name, expr)
			break
		}
	}
	return fmt.Sprintf("INSERT INTO %s (%s) SELECT %s FROM %s",
		sqlquote.QualifiedIdent(alterCtx.schemaName, alterCtx.copyTableName), columns.Bytes(),
		expressions.Bytes(), sqlquote.QualifiedIdent(alterCtx.schemaName, alterCtx.originTableName))
}

const UnKnownColId uint64 = math.MaxUint64

type AlterTableContext struct {
	recomputeGenerated map[string]bool
	// key   --> Copy table column name, letter case: lower
	// value --> Original table column name
	alterColMap     map[string]selectExpr
	schemaName      string
	originTableName string
	copyTableName   string
	// key oldColId -> new ColDef
	changColDefMap    map[uint64]*ColDef
	modifiedGenerated map[uint64]bool
	// Statement-local identities distinguish pending definitions on columns that
	// do not have a catalog ID yet. Only the name lookup moves during RENAME.
	generatedIdentity map[string]int
	nextGeneratedID   int
	pendingGenerated  map[int]tree.Expr
	UpdateSqls        []string
}

// Resolve original references by catalog ID before rendering the replacement
// CREATE. Alter clauses can move an input or reuse the name of a dropped one.
func remapAlterCopySchemaExpressions(cctx CompilerContext, source, target *TableDef, alterCtx *AlterTableContext) error {
	ctx := cctx.GetContext()
	positions := make(map[uint64]int32, len(target.Cols))
	for i, col := range target.Cols {
		if !col.Hidden && col.ColId != UnKnownColId {
			positions[col.ColId] = int32(i)
		}
	}
	remap := func(bound *Expr, kind, name string) ([]bool, error) {
		changed := make([]bool, len(target.Cols))
		err := visitPlanExprTree(bound, func(expr *Expr) error {
			ref := expr.GetCol()
			if ref == nil {
				return nil
			}
			if ref.RelPos != 0 || ref.ColPos < 0 || int(ref.ColPos) >= len(source.Cols) {
				return moerr.NewInvalidInputf(ctx, "%s '%s' references an invalid column", kind, name)
			}
			old := source.Cols[ref.ColPos]
			pos, ok := positions[old.ColId]
			if !ok || target.Cols[pos].Name != old.Name {
				return moerr.NewInvalidInputf(ctx, "Cannot rename or drop column '%s': %s '%s' depends on it",
					old.GetOriginCaseName(), kind, name)
			}
			ref.ColPos = pos
			typ := target.Cols[pos].Typ
			changed[pos] = old.Typ.AutoIncr != typ.AutoIncr || !isSameColumnType(old.Typ, typ)
			return nil
		})
		return changed, err
	}
	for _, check := range target.Checks {
		changed, err := remap(check.Check, "CHECK constraint", check.Name)
		if err != nil {
			return err
		}
		if slices.Contains(changed, true) {
			rebound, err := bindCheckExpr(ctx, target, check.OriginSql, -1)
			if err != nil {
				return err
			}
			check.Check, err = preserveRetypedSchemaExpr(ctx, check.Check, rebound, changed, "CHECK constraint", check.Name)
			if err != nil {
				return err
			}
		}
	}
	for _, old := range source.Cols {
		pos, ok := positions[old.ColId]
		if !ok || old.GeneratedCol == nil || alterCtx.modifiedGenerated[old.ColId] {
			continue
		}
		col := target.Cols[pos]
		if col.GeneratedCol == nil {
			continue
		}
		bound := DeepCopyExpr(old.GeneratedCol.Expr)
		changed, err := remap(bound, "generated column", col.GetOriginCaseName())
		if err != nil {
			return err
		}
		if slices.Contains(changed, true) {
			bound, err = retypeAlterCopyGeneratedColumn(ctx, old, col, source.Cols, target.Cols, bound, changed)
			if err != nil {
				return err
			}
		}
		col.GeneratedCol.Expr = bound
	}
	// Bind every explicit definition against the completed column layout.
	for _, col := range target.Cols {
		ast := alterCtx.pendingGenerated[alterCtx.generatedIdentity[col.Name]]
		if ast != nil {
			bound, err := bindGeneratedExpr(ast, col.Typ, target.Cols, ctx)
			if err != nil {
				return err
			}
			col.GeneratedCol.Expr = bound
		}
	}
	// The completed graph includes freshly bound columns and forward references
	// to base columns. A generated dependency must precede its dependent.
	generated := make([]bool, len(target.Cols))
	for i, col := range target.Cols {
		generated[i] = col.GeneratedCol != nil
	}
	for i, col := range target.Cols {
		if gen := col.GeneratedCol; gen != nil {
			if gen.Expr == nil {
				return moerr.NewInvalidInputf(ctx, "generated column '%s' lacks a bound expression", col.GetOriginCaseName())
			}
			if err := checkGeneratedColCycle(ctx, target, col.Name, gen.Expr); err != nil {
				return err
			}
			if err := validateNoForwardGenRef(ctx, gen.Expr, i, target.Cols, generated); err != nil {
				return err
			}
			if err := checkGeneratedExprReferences(ctx, gen.Expr, col.GetOriginCaseName(), target.Cols, make(map[int32]bool)); err != nil {
				return err
			}
		}
	}
	return nil
}

type schemaColumnOccurrence struct {
	relation int32
	position int32
}

// Use the final positions, which remap proved correspond to source ColIds.
// Casts do not add column occurrences. Keep duplicates and their order.
func schemaExprColumnOccurrences(expr *Expr) []schemaColumnOccurrence {
	var refs []schemaColumnOccurrence
	_ = visitPlanExprTree(expr, func(node *Expr) error {
		if ref := node.GetCol(); ref != nil {
			refs = append(refs, schemaColumnOccurrence{ref.RelPos, ref.ColPos})
		}
		return nil
	})
	return refs
}

func preserveRetypedSchemaExpr(ctx context.Context, old, rebound *Expr, changed []bool, kind, name string) (*Expr, error) {
	// A stale catalog origin can resolve to a permutation of the same IDs, or
	// turn a quoted identifier into a literal. Reject both before reusing it.
	if !slices.Equal(schemaExprColumnOccurrences(old), schemaExprColumnOccurrences(rebound)) {
		return nil, moerr.NewInvalidInputf(ctx, "%s '%s' changed column dependencies", kind, name)
	}
	if expr, ok := preserveRetypedSchemaSubtree(old, rebound, changed); ok {
		return expr, nil
	}
	return nil, moerr.NewInvalidInputf(ctx, "cannot preserve binding of %s '%s' after changing a column type", kind, name)
}

func preserveRetypedSchemaSubtree(old, rebound *Expr, changed []bool) (*Expr, bool) {
	if old == nil || rebound == nil {
		return nil, false
	}
	oldRefs := schemaExprColumnOccurrences(old)
	if !slices.Equal(oldRefs, schemaExprColumnOccurrences(rebound)) {
		return nil, false
	}
	unchanged := true
	for _, ref := range oldRefs {
		unchanged = unchanged && !changed[ref.position]
	}
	if unchanged && isSameColumnType(old.Typ, rebound.Typ) {
		// Preserve the complete original expression, including implicit casts
		// and overload semantics that its displayed SQL cannot reconstruct.
		return old, true
	}
	// Retyping can insert or remove coercions. Compare the underlying nodes,
	// then keep the casts from the rebind on this changed path.
	oldCore := *schemaExprAfterImplicitCasts(&old)
	newCore := schemaExprAfterImplicitCasts(&rebound)
	if unchanged && isSameColumnType(oldCore.Typ, (*newCore).Typ) {
		*newCore = oldCore
		return rebound, true
	}
	oldFn, newFn := oldCore.GetF(), (*newCore).GetF()
	switch {
	case oldFn != nil && newFn != nil:
		id := oldFn.GetFunc().GetObj()
		fid, _ := function.DecodeOverloadID(id)
		if unchanged || id != newFn.GetFunc().GetObj() || len(oldFn.Args) != len(newFn.Args) ||
			(fid == function.CONVERT_TZ || fid == function.CAST) && oldCore.Typ.Id != (*newCore).Typ.Id {
			return nil, false
		}
		if !preserveRetypedSchemaArgs(oldFn.Args, newFn.Args, changed) {
			return nil, false
		}
	case oldCore.GetList() != nil && (*newCore).GetList() != nil:
		if !preserveRetypedSchemaArgs(oldCore.GetList().List, (*newCore).GetList().List, changed) {
			return nil, false
		}
	case oldCore.GetCol() != nil && (*newCore).GetCol() != nil:
		// The ordered correspondence check has verified this reference.
	default:
		// Literal operands can acquire a new coercion, but the value under
		// those casts must still be the value from the stored expression.
		oldLit, newLit := oldCore.GetLit(), (*newCore).GetLit()
		if oldLit == nil || newLit == nil || !proto.Equal(oldLit, newLit) {
			return nil, false
		}
	}
	return rebound, true
}

func preserveRetypedSchemaArgs(old, rebound []*Expr, changed []bool) bool {
	if len(old) != len(rebound) {
		return false
	}
	for i, arg := range old {
		preserved, ok := preserveRetypedSchemaSubtree(arg, rebound[i], changed)
		if !ok {
			return false
		}
		rebound[i] = preserved
	}
	return true
}

func schemaExprAfterImplicitCasts(expr **Expr) **Expr {
	for {
		fn := (*expr).GetF()
		if fn == nil || len(fn.Args) != 2 || fn.Args[1].GetT() == nil {
			return expr
		}
		obj := fn.GetFunc().GetObj()
		if obj != function.EncodeOverloadID(function.CAST, 0) &&
			obj != function.EncodeOverloadID(function.CAST_STRICT, 0) {
			return expr
		}
		expr = &fn.Args[0]
	}
}

func retypeAlterCopyGeneratedColumn(
	ctx context.Context, source, target *ColDef, oldCols, newCols []*ColDef, bound *Expr, changed []bool,
) (*Expr, error) {
	origin, verified := resolveGeneratedColumnOrigin(ctx, source, oldCols, true)
	rebound, err := bindGeneratedColumnOrigin(ctx, origin, target, newCols, source.GeneratedCol.IsStored)
	if err == nil {
		name := target.GetOriginCaseName()
		switch {
		case verified:
			// The origin reproduces the entire source binding. The new type
			// may select a different lowering, such as expanding BETWEEN.
			target.GeneratedCol.OriginString = rebound.OriginString
			return rebound.Expr, nil
		case !slices.Equal(schemaExprColumnOccurrences(bound), schemaExprColumnOccurrences(rebound.Expr)):
			err = moerr.NewInvalidInputf(ctx, "generated column '%s' changed column dependencies", name)
		default:
			// A released temporal binding can differ from today's binder.
			// Retain unchanged subtrees and prove each changed path.
			if preserved, ok := preserveRetypedSchemaSubtree(bound, rebound.Expr, changed); ok {
				return preserved, nil
			}
			err = moerr.NewInvalidInputf(ctx, "cannot preserve binding of generated column '%s' after changing a column type", name)
		}
	}
	return nil, moerr.NewNotSupportedf(ctx,
		"cannot rebind generated column '%s' after a dependency type change (%v); redefine it with MODIFY COLUMN",
		target.GetOriginCaseName(), err)
}

func (ctx *AlterTableContext) recordGeneratedRedefinition(table *TableDef, spec *tree.ColumnTableDef) {
	col := FindColumn(table.Cols, spec.Name.ColName())
	if col.GetGeneratedCol() == nil {
		ctx.forgetPendingGenerated(spec.Name.ColName())
		return
	}
	for _, attr := range spec.Attributes {
		if gen, ok := attr.(*tree.AttributeGeneratedAlways); ok {
			if ctx.pendingGenerated == nil {
				ctx.generatedIdentity = make(map[string]int)
				ctx.pendingGenerated = make(map[int]tree.Expr)
			}
			id := ctx.generatedIdentity[col.Name]
			if id == 0 {
				ctx.nextGeneratedID++
				id = ctx.nextGeneratedID
				ctx.generatedIdentity[col.Name] = id
			}
			ctx.pendingGenerated[id] = gen.Expr
			break
		}
	}
	if col.ColId != UnKnownColId {
		if ctx.modifiedGenerated == nil {
			ctx.modifiedGenerated = make(map[uint64]bool)
		}
		ctx.modifiedGenerated[col.ColId] = true
	}
}

func (ctx *AlterTableContext) forgetPendingGenerated(name string) {
	delete(ctx.pendingGenerated, ctx.generatedIdentity[name])
	delete(ctx.generatedIdentity, name)
}

func (ctx *AlterTableContext) renameColumnSource(oldName, newName string) {
	source, hasSource := ctx.alterColMap[oldName]
	delete(ctx.alterColMap, oldName)
	if hasSource {
		ctx.alterColMap[newName] = source
	}
	if id := ctx.generatedIdentity[oldName]; id != 0 {
		delete(ctx.generatedIdentity, oldName)
		ctx.generatedIdentity[newName] = id
	}
}

type exprType int

const (
	exprConstValue exprType = iota
	exprColumnName
)

type selectExpr struct {
	sexprType exprType
	sexprStr  string
}

func initAlterTableContext(originTableDef *TableDef, copyTableDef *TableDef, schemaName string) *AlterTableContext {
	alterTblColMap := make(map[string]selectExpr)
	changTblColIdMap := make(map[uint64]*ColDef)
	for _, coldef := range originTableDef.Cols {
		if coldef.Hidden {
			continue
		}

		alterTblColMap[coldef.Name] = selectExpr{
			sexprType: exprColumnName,
			sexprStr:  coldef.Name,
		}

		changTblColIdMap[coldef.ColId] = &plan.ColDef{
			ColId:      UnKnownColId,
			Name:       coldef.Name,
			OriginName: coldef.OriginName,
		}
	}
	return &AlterTableContext{
		alterColMap:     alterTblColMap,
		schemaName:      schemaName,
		originTableName: originTableDef.Name,
		copyTableName:   copyTableDef.Name,
		changColDefMap:  changTblColIdMap,
	}
}

func buildCopyTableDef(ctx context.Context, tableDef *TableDef) (*TableDef, error) {
	replicaTableDef := DeepCopyTableDef(tableDef, true)

	id, err := uuid.NewV7()
	if err != nil {
		return nil, moerr.NewInternalError(ctx, "new uuid failed")
	}
	replicaTableDef.Name = replicaTableDef.Name + "_copy_" + id.String()
	return replicaTableDef, nil
}

func buildAlterTable(stmt *tree.AlterTable, ctx CompilerContext) (*Plan, error) {
	// ALTER TABLE tbl_name
	//		[alter_option [, alter_option] ...]
	//		[partition_options]
	schemaName, tableName := string(stmt.Table.Schema()), string(stmt.Table.Name())
	if schemaName == "" {
		schemaName = ctx.DefaultDatabase()
	}
	objRef, tableDef, err := ctx.Resolve(schemaName, tableName, nil)
	if err != nil {
		return nil, err
	}
	if tableDef == nil {
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), schemaName, tableName)
	}
	isMongoDB, err := IsMongoDBTableDef(ctx.GetContext(), tableDef)
	if err != nil {
		return nil, err
	}
	if isMongoDB {
		return nil, moerr.NewNotSupported(ctx.GetContext(),
			"ALTER TABLE on a MongoDB external table; drop and recreate the external table to change its schema")
	}
	// The copy-based ALTER path cannot work for envelope-backed external
	// tables: it recreates the table from SHOW CREATE output (whose inline
	// config/secret is redacted) and would run the foreign/default query for
	// the data-copy step. Same rationale as the MongoDB guard above.
	if _, isForeign, err := IsForeignTableDef(ctx.GetContext(), tableDef); err != nil {
		return nil, err
	} else if isForeign {
		return nil, moerr.NewNotSupported(ctx.GetContext(),
			"ALTER TABLE on an ESQL/SQL external table; drop and recreate the external table to change its schema")
	}
	if _, isDataStream, err := IsDataStreamTableDef(ctx.GetContext(), tableDef); err != nil {
		return nil, err
	} else if isDataStream {
		return nil, moerr.NewNotSupported(ctx.GetContext(),
			"ALTER TABLE on a datastream external table; drop and recreate the external table to change its schema")
	}
	if _, isKafka, err := IsKafkaTableDef(ctx.GetContext(), tableDef); err != nil {
		return nil, err
	} else if isKafka {
		return nil, moerr.NewNotSupported(ctx.GetContext(),
			"ALTER TABLE on a kafka external table; drop and recreate the external table to change its schema")
	}

	if tableDef.IsTemporary {
		// Only allow a safe subset of alter operations on temporary tables.
		// For now: add index / drop index.
		if !allowTempTableAlterForIndex(stmt) {
			return nil, moerr.NewNYI(ctx.GetContext(), "alter table for temporary table")
		}
	}

	if tableDef.ViewSql != nil {
		return nil, moerr.NewInternalError(ctx.GetContext(), "you should use alter view statemnt for View")
	}
	if objRef.PubInfo != nil {
		return nil, moerr.NewInternalError(ctx.GetContext(), "cannot alter table in subscription database")
	}
	isClusterTable := util.TableIsClusterTable(tableDef.GetTableType())
	accountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}
	if isClusterTable && accountId != catalog.System_Account {
		return nil, moerr.NewInternalError(ctx.GetContext(), "only the sys account can alter the cluster table")
	}

	if stmt.PartitionOption != nil {
		if stmt.Options != nil {
			return nil, moerr.NewParseError(ctx.GetContext(), "Unsupported multi schema change")
		}
		return buildAlterTableInplace(stmt, ctx)
	}

	algorithm, err := ResolveAlterTableAlgorithm(ctx.GetContext(), stmt.Options, tableDef)
	if err != nil {
		return nil, err
	}

	if err := resolveAndValidateLock(ctx.GetContext(), stmt.Options, algorithm); err != nil {
		return nil, err
	}

	if algorithm == plan.AlterTable_COPY {
		return buildAlterTableCopy(stmt, ctx)
	} else {
		return buildAlterTableInplace(stmt, ctx)
	}
}

// allowTempTableAlterForIndex returns true if the alter table statement
// is limited to add/drop index operations, which we support for temp tables.
func allowTempTableAlterForIndex(stmt *tree.AlterTable) bool {
	// partition alter is not allowed for temp table
	if stmt.PartitionOption != nil {
		return false
	}
	for _, opt := range stmt.Options {
		switch o := opt.(type) {
		case *tree.AlterOptionAlgorithm, *tree.AlterOptionLock:
			// hints only; validated later by ResolveAlterTableAlgorithm / resolveAndValidateLock
		case *tree.AlterOptionAdd:
			switch o.Def.(type) {
			case *tree.Index, *tree.UniqueIndex, *tree.FullTextIndex:
				// supported add index variants
			default:
				return false
			}
		case *tree.AlterOptionDrop:
			switch o.Typ {
			case tree.AlterTableDropIndex, tree.AlterTableDropKey:
				// supported drop index/key
			default:
				return false
			}
		default:
			return false
		}
	}
	return true
}

func ResolveAlterTableAlgorithm(
	ctx context.Context,
	validAlterSpecs []tree.AlterTableOption,
	tableDef *TableDef,
) (algorithm plan.AlterTable_AlgorithmType, err error) {
	algorithm = plan.AlterTable_COPY

	// First pass: resolve algorithm based on operations, skipping ALGORITHM/LOCK hints.
Loop:
	for _, spec := range validAlterSpecs {
		switch option := spec.(type) {
		case *tree.AlterOptionAlgorithm, *tree.AlterOptionLock:
			continue
		case *tree.AlterOptionAdd:
			switch option.Def.(type) {
			case *tree.PrimaryKeyIndex:
				algorithm = plan.AlterTable_COPY
			case *tree.ForeignKey:
				algorithm = plan.AlterTable_INPLACE
			case *tree.UniqueIndex:
				algorithm = plan.AlterTable_INPLACE
			case *tree.Index:
				algorithm = plan.AlterTable_INPLACE
			default:
				algorithm = plan.AlterTable_INPLACE
			}
		case *tree.AlterOptionDrop:
			switch option.Typ {
			case tree.AlterTableDropColumn:
				algorithm = plan.AlterTable_COPY
			case tree.AlterTableDropIndex:
				algorithm = plan.AlterTable_INPLACE
			case tree.AlterTableDropKey:
				algorithm = plan.AlterTable_INPLACE
			case tree.AlterTableDropPrimaryKey:
				algorithm = plan.AlterTable_COPY
			case tree.AlterTableDropForeignKey:
				algorithm = plan.AlterTable_INPLACE
			default:
				algorithm = plan.AlterTable_INPLACE
			}
		case *tree.AlterOptionAlterIndex:
			algorithm = plan.AlterTable_INPLACE
		case *tree.AlterOptionAlterReIndex:
			algorithm = plan.AlterTable_INPLACE
		case *tree.AlterOptionAlterAutoUpdate:
			algorithm = plan.AlterTable_INPLACE
		case *tree.TableOptionComment:
			algorithm = plan.AlterTable_INPLACE
		case *tree.AlterOptionTableName:
			algorithm = plan.AlterTable_INPLACE
		case *tree.AlterAddCol:
			algorithm = plan.AlterTable_COPY
		case *tree.AlterTableModifyColumnClause:
			algorithm = plan.AlterTable_COPY
			var ok bool
			ok, err = isInplaceModifyColumn(ctx, option, tableDef)
			if err != nil {
				return
			}
			if ok {
				algorithm = plan.AlterTable_INPLACE
			}
		case *tree.AlterTableChangeColumnClause:
			algorithm = plan.AlterTable_COPY
		case *tree.AlterTableRenameColumnClause:
			algorithm = plan.AlterTable_INPLACE
			if option.OldColumnName.ColName() == option.NewColumnName.ColName() {
				break
			}
			requiresRebuild, err := renameColumnRequiresPluginIndexRebuild(tableDef, option.OldColumnName.ColName())
			if err != nil {
				return plan.AlterTable_DEFAULT, err
			}
			if requiresRebuild {
				algorithm = plan.AlterTable_COPY
			}
		case *tree.AlterTableAlterColumnClause:
			algorithm = plan.AlterTable_COPY
		case *tree.AlterTableOrderByColumnClause:
			algorithm = plan.AlterTable_COPY
		case *tree.TableOptionAutoIncrement:
			algorithm = plan.AlterTable_INPLACE
		default:
			algorithm = plan.AlterTable_INPLACE
		}
		if algorithm == plan.AlterTable_COPY {
			break Loop
		}
	}

	requiredAlgorithm := algorithm // stable baseline for hint validation; algorithm is mutated below

	// Second pass: apply ALGORITHM hint (takes precedence over operation-based resolution).
	for _, spec := range validAlterSpecs {
		alg, ok := spec.(*tree.AlterOptionAlgorithm)
		if !ok {
			continue
		}
		userAlg := resolveAlgorithmHint(alg.Type)
		if userAlg == plan.AlterTable_DEFAULT {
			continue
		}
		if requiredAlgorithm == plan.AlterTable_COPY && userAlg != plan.AlterTable_COPY {
			return algorithm, moerr.NewInvalidInputf(ctx,
				"ALGORITHM=%s is not supported. Reason: this operation requires ALGORITHM=COPY. Try ALGORITHM=COPY.",
				strings.ToUpper(alg.Type))
		}
		algorithm = userAlg
	}

	return
}

func resolveAlgorithmHint(algType string) plan.AlterTable_AlgorithmType {
	switch strings.ToUpper(algType) {
	case "INSTANT":
		return plan.AlterTable_INSTANT
	case "INPLACE":
		return plan.AlterTable_INPLACE
	case "COPY":
		return plan.AlterTable_COPY
	default:
		return plan.AlterTable_DEFAULT
	}
}

func resolveAndValidateLock(
	ctx context.Context,
	options []tree.AlterTableOption,
	algorithm plan.AlterTable_AlgorithmType,
) error {
	// MySQL uses the last LOCK clause if multiple are specified.
	lockType := ""
	for _, opt := range options {
		if lock, ok := opt.(*tree.AlterOptionLock); ok {
			lockType = strings.ToUpper(lock.Type)
		}
	}
	if lockType == "NONE" && algorithm == plan.AlterTable_COPY {
		return moerr.NewInvalidInputf(ctx,
			"LOCK=NONE is not supported. Reason: COPY algorithm requires an exclusive lock. Try LOCK=SHARED.")
	}
	return nil
}

func isInplaceModifyColumn(
	ctx context.Context,
	clause *tree.AlterTableModifyColumnClause,
	tableDef *TableDef,
) (ok bool, err error) {
	oCol := FindColumn(tableDef.Cols, clause.NewColumn.Name.ColName())
	if oCol == nil {
		err = moerr.NewBadFieldError(
			ctx, clause.NewColumn.Name.ColNameOrigin(), tableDef.Name)
		return
	}

	ok, err = positionMatched(ctx, clause.Position, tableDef, oCol)
	if err != nil {
		return
	}
	if !ok {
		return
	}

	ok, err = storageAgnosticType(ctx, clause.NewColumn, oCol)
	if err != nil {
		return
	}
	if !ok {
		return
	}

	ok, err = storageAgnosticAttrs(ctx, clause.NewColumn, oCol)
	if err != nil {
		return
	}
	if !ok {
		return
	}

	return
}

func positionMatched(
	ctx context.Context,
	nPos *tree.ColumnPosition,
	tableDef *TableDef,
	oCol *ColDef,
) (ok bool, err error) {
	ok = true
	if nPos != nil && nPos.Typ != tree.ColumnPositionNone {
		var newPos int
		newPos, err = findPositionRelativeColumn(ctx, tableDef.Cols, nPos)
		if err != nil {
			ok = false
			return
		}
		if newPos != int(oCol.ColId-1) {
			ok = false
		}
	}
	return
}

// return true for char and varchar with increased width
func storageAgnosticType(
	ctx context.Context,
	nCol *tree.ColumnTableDef,
	oCol *ColDef,
) (ok bool, err error) {
	oTy := oCol.Typ
	if oTy.Id != int32(types.T_varchar) && oTy.Id != int32(types.T_char) {
		return false, nil
	}
	// Only character types can qualify for an in-place width increase. Leave
	// all other type validation to the COPY planner, which has the effective
	// column and table collation available.
	astType, isBuiltin := nCol.Type.(*tree.T)
	if !isBuiltin {
		return false, nil
	}
	switch defines.MysqlType(astType.InternalType.Oid) {
	case defines.MYSQL_TYPE_STRING, defines.MYSQL_TYPE_VAR_STRING, defines.MYSQL_TYPE_VARCHAR:
	default:
		return false, nil
	}
	nTy, err := getTypeFromAst(ctx, nCol.Type)
	if err != nil {
		return
	}
	if err = applyColumnAttributesToType(ctx, &nTy, nCol.Attributes); err != nil {
		return
	}

	if nTy.Id != int32(types.T_varchar) && nTy.Id != int32(types.T_char) {
		return
	}

	if !applyColumnCharset(&nTy, nCol.Attributes) ||
		!ColumnStorageScalesEqual(&oTy, &nTy) ||
		!sameTypeMemberDomain(&oTy, &nTy) {
		return
	}

	widthIncrease := oTy.Width <= nTy.Width
	if !widthIncrease {
		return
	}

	ok = true
	return
}

func storageAgnosticAttrs(
	_ context.Context,
	nCol *tree.ColumnTableDef,
	oCol *ColDef,
) (ok bool, err error) {
	ok = true
	for _, attr := range nCol.Attributes {
		switch a := attr.(type) {
		case *tree.AttributeNull:
			oCanBeNull := oCol.Default != nil && oCol.Default.NullAbility
			nCanBeNull := a.Is
			// ❌ Null -> Not Null: rewrite to check
			// ✅ Not Null -> Null: drop not null is allowed
			// ✅ Not Null -> Not Null
			// ✅ Null -> Null
			if oCanBeNull != nCanBeNull && oCanBeNull {
				ok = false
			}
		case *tree.AttributeOnUpdate:
			oExpr := ""
			if oCol.OnUpdate != nil {
				oExpr = oCol.OnUpdate.OriginString
			}
			nExpr := tree.String(a.Expr, dialect.MYSQL)
			if oExpr != nExpr {
				ok = false
			}
		case *tree.AttributeComment, *tree.AttributeDefault:
			// keep ok true, we don't care about what comment or default is
			ok = true
		case *tree.AttributeCharset, *tree.AttributeCollate:
			// storageAgnosticType validates supported text declarations.
		default:
			// key, primary key, unique key, auto increment, reference etc.
			// all of these involve third party constraint tables
			// so we don't support them in inplace alter table
			ok = false
		}
		if !ok {
			return
		}
	}
	return
}

func buildNotNullColumnVal(col *ColDef) string {
	var defaultValue string
	// SET uses T_uint64 as its underlying OID, so this check must come before
	// the integer branch below to avoid treating SET columns as plain uint64.
	if isSetPlanType(&col.Typ) {
		defaultValue = "''"
	} else if isGeometryPlanType(&col.Typ) {
		defaultValue = buildGeometryNotNullColumnVal(col)
	} else if col.Typ.Id == int32(types.T_int8) ||
		col.Typ.Id == int32(types.T_int16) ||
		col.Typ.Id == int32(types.T_int32) ||
		col.Typ.Id == int32(types.T_int64) ||
		col.Typ.Id == int32(types.T_uint8) ||
		col.Typ.Id == int32(types.T_uint16) ||
		col.Typ.Id == int32(types.T_uint32) ||
		col.Typ.Id == int32(types.T_uint64) ||
		col.Typ.Id == int32(types.T_float32) ||
		col.Typ.Id == int32(types.T_float64) ||
		col.Typ.Id == int32(types.T_decimal64) ||
		col.Typ.Id == int32(types.T_decimal128) ||
		col.Typ.Id == int32(types.T_decimal256) ||
		col.Typ.Id == int32(types.T_bool) ||
		col.Typ.Id == int32(types.T_bit) {
		defaultValue = "0"
	} else if col.Typ.Id == int32(types.T_varchar) ||
		col.Typ.Id == int32(types.T_char) ||
		col.Typ.Id == int32(types.T_text) ||
		col.Typ.Id == int32(types.T_datalink) ||
		col.Typ.Id == int32(types.T_binary) ||
		col.Typ.Id == int32(types.T_blob) {
		defaultValue = "''"
	} else if col.Typ.Id == int32(types.T_date) {
		defaultValue = "'0001-01-01'"
	} else if col.Typ.Id == int32(types.T_datetime) {
		defaultValue = "'0001-01-01 00:00:00'"
	} else if col.Typ.Id == int32(types.T_time) {
		defaultValue = "'00:00:00'"
	} else if col.Typ.Id == int32(types.T_timestamp) {
		defaultValue = "'0001-01-01 00:00:00'"
	} else if col.Typ.Id == int32(types.T_json) {
		//defaultValue = "null"
		defaultValue = "'{}'"
	} else if isEnumPlanType(&col.Typ) {
		defaultValue = "1"
	} else if types.T(col.Typ.Id).IsArrayRelate() {
		// IsArrayRelate covers all six vector types. Enumerating only f32/f64
		// here made ALTER TABLE ... ADD v VECF16(n) NOT NULL fall through to
		// "null" below — an invalid backfill for a NOT NULL column, where the
		// same statement on vecf32 synthesized a zero vector.
		if col.Typ.Width > 0 {
			zerosWithCommas := strings.Repeat("0,", int(col.Typ.Width)-1)
			arrayAsString := zerosWithCommas + "0" // final zero
			defaultValue = fmt.Sprintf("'[%s]'", arrayAsString)
		} else {
			defaultValue = "'[]'"
		}
	} else {
		defaultValue = "null"
	}
	return defaultValue
}

func buildGeometryNotNullColumnVal(col *ColDef) string {
	emptyWKT := geometryEmptyWKTForSubtype(geometrySubtypeName(&col.Typ))
	srid, ok := geometrySRIDValue(&col.Typ)
	if ok {
		return fmt.Sprintf("st_geomfromtext('%s', %d)", emptyWKT, srid)
	}
	return fmt.Sprintf("st_geomfromtext('%s')", emptyWKT)
}

func geometryEmptyWKTForSubtype(subtype string) string {
	subtype = normalizeGeometrySubtype(subtype)
	switch subtype {
	case "", "GEOMETRY", "GEOMETRYCOLLECTION":
		return "GEOMETRYCOLLECTION EMPTY"
	case "POINT":
		return "POINT EMPTY"
	case "LINESTRING":
		return "LINESTRING EMPTY"
	case "POLYGON":
		return "POLYGON EMPTY"
	case "MULTIPOINT":
		return "MULTIPOINT EMPTY"
	case "MULTILINESTRING":
		return "MULTILINESTRING EMPTY"
	case "MULTIPOLYGON":
		return "MULTIPOLYGON EMPTY"
	default:
		return subtype + " EMPTY"
	}
}
