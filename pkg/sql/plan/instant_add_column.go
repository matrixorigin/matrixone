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
	"context"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
)

const InstantAddDisabled = "instant ADD COLUMN is disabled by enable_instant_add_column"

type forceCopyAddColumnKey struct{}

func ForceCopyAddColumn(ctx context.Context) context.Context {
	return context.WithValue(ctx, forceCopyAddColumnKey{}, true)
}

func ForceCopyAddColumnRequested(ctx context.Context) bool {
	forced, _ := ctx.Value(forceCopyAddColumnKey{}).(bool)
	return forced
}

func InstantAddUnsupported(ctx context.Context, reason string) error {
	return moerr.NewInvalidInputf(ctx, "ALGORITHM=INSTANT is not supported. Reason: %s. Try ALGORITHM=COPY.", reason)
}

func canPlanInstantAdd(
	ctx CompilerContext, ref *ObjectRef, def *TableDef, db string, account uint32, options []tree.AlterTableOption,
) (bool, string, error) {
	var add *tree.AlterAddCol
	for _, opt := range options {
		switch item := opt.(type) {
		case *tree.AlterAddCol:
			if add != nil || item == nil || item.Column == nil {
				return false, "", nil
			}
			add = item
		case *tree.AlterOptionAlgorithm:
			if hint := resolveAlgorithmHint(item.Type); hint == plan.AlterTable_COPY || hint == plan.AlterTable_INPLACE {
				return false, "", nil
			}
		case *tree.AlterOptionLock:
		default:
			if !isIgnoredStorageTableOption(opt) {
				return false, "", nil
			}
		}
	}
	if add == nil {
		return false, "", nil
	}
	coverage, ok := ctx.(interface {
		InstantAddSourceCovered(uint32, *TableDef) (bool, error)
	})
	if !ok || ForceCopyAddColumnRequested(ctx.GetContext()) {
		return false, InstantAddDisabled, nil
	}
	enabled, err := ctx.ResolveVariable("enable_instant_add_column", true, true)
	if err != nil {
		return false, "", err
	}
	if enabled != int8(1) {
		return false, InstantAddDisabled, nil
	}
	proc := ctx.GetProcess()
	if proc == nil {
		return false, instantAddTxnRequired, nil
	}
	if add.Position != nil && add.Position.Typ != tree.ColumnPositionNone {
		return false, "instant ADD COLUMN requires a tail column", nil
	}
	if isSystemDatabase(db) || def.IsTemporary || def.ViewSql != nil || def.Partition != nil ||
		(def.TableType != "" && def.TableType != catalog.SystemOrdinaryRel) ||
		features.IsPartitioned(def.FeatureFlag) || features.IsPartition(def.FeatureFlag) ||
		features.IsIndexTable(def.FeatureFlag) || ref.GetPubInfo() != nil || len(def.Indexes) != 0 ||
		len(def.Fkeys) != 0 || len(def.RefChildTbls) != 0 || len(def.Checks) != 0 {
		return false, "instant ADD COLUMN requires an ordinary table without indexes or constraints", nil
	}
	if !InstantAddTxnAllowed(ctx.GetContext(), proc.GetTxnOperator()) {
		return false, instantAddTxnRequired, nil
	}
	for _, attr := range add.Column.Attributes {
		switch item := attr.(type) {
		case *tree.AttributeNull:
			if item.Is {
				continue
			}
		case *tree.AttributeDefault:
			if literal, ok := item.Expr.(*tree.NumVal); ok && literal.ValType == tree.P_null {
				continue
			}
		case *tree.AttributeComment, *tree.AttributeCharset, *tree.AttributeCollate:
			continue
		}
		return false, "instant ADD COLUMN requires a nullable column with a NULL default", nil
	}
	typ, err := getColumnTypeFromAst(ctx.GetContext(), add.Column, def.DefaultCharset, nil)
	if err != nil {
		return false, "", err
	}
	switch types.T(typ.Id) {
	case types.T_any, types.T_bf16, types.T_float16, types.T_float8, types.T_float4:
		return false, "column type does not support instant ADD COLUMN", nil
	}
	if strings.Contains(strings.ToUpper(def.Createsql), "CHECK") {
		legacy := DeepCopyTableDef(def, true)
		if err := recoverLegacyChecks(ctx, legacy); err != nil || len(legacy.Checks) != 0 {
			return false, "instant ADD COLUMN requires a table without CHECK constraints", nil
		}
	}
	if nextColumnSequence(def) >= objectio.SEQNUM_UPPER {
		return false, "column sequence space is exhausted", nil
	}
	covered, err := coverage.InstantAddSourceCovered(account, def)
	if covered || err != nil {
		return false, "table is covered by CDC or a publication", err
	}
	return true, "", nil
}

const instantAddTxnRequired = "instant ADD COLUMN requires an autocommit pessimistic RC transaction"

func InstantAddTxnAllowed(ctx context.Context, op client.TxnOperator) bool {
	if op == nil {
		return false
	}
	fromExplicit, _ := ctx.Value(defines.ImplicitCommitFromExplicitTxn{}).(bool)
	options := op.TxnOptions()
	workspace := op.GetWorkspace()
	return !fromExplicit && op.Txn().IsPessimistic() && op.Txn().IsRCIsolation() &&
		options.GetAutocommit() && !options.GetByBegin() && workspace != nil && workspace.WriteOffset() == 0
}
func nextColumnSequence(def *TableDef) uint32 {
	var next uint32
	for _, defType := range def.Defs {
		for _, prop := range defType.GetProperties().GetProperties() {
			if prop.Key == catalog.PropSchemaExtra {
				var extra api.SchemaExtra
				if err := extra.Unmarshal([]byte(prop.Value)); err == nil {
					next = max(next, extra.NextColSeqnum)
				}
			}
		}
	}
	for _, col := range def.Cols {
		if !objectio.IsPhysicalAddr(col.Name) {
			next = max(next, col.Seqnum+1)
		}
	}
	return next
}

func denseCloneColumns(source *TableDef) bool {
	var position uint32
	for _, col := range source.Cols {
		if objectio.IsPhysicalAddr(col.Name) {
			continue
		}
		if col.Seqnum != position {
			return false
		}
		position++
	}
	return true
}

func preserveCloneColumnLayout(ctx context.Context, target, source *TableDef) error {
	next := nextColumnSequence(source)
	if !features.IsSchemaEvolved(source.FeatureFlag) && denseCloneColumns(source) {
		physicalColumns := len(source.Cols)
		if physicalColumns > 0 && objectio.IsPhysicalAddr(source.Cols[physicalColumns-1].Name) {
			physicalColumns--
		}
		if next == uint32(physicalColumns) {
			return nil
		}
	}
	for _, col := range target.Cols {
		src := FindColumn(source.Cols, col.Name)
		if src == nil {
			return moerr.NewInternalErrorf(ctx, "clone source is missing column %q", col.Name)
		}
		col.Seqnum = src.Seqnum

	}
	target.FeatureFlag |= source.FeatureFlag & features.SchemaEvolved
	target.Defs = append(target.Defs, &plan.TableDef_DefType{Def: &plan.TableDef_DefType_Properties{
		Properties: &plan.PropertiesDef{Properties: []*plan.Property{{
			Key: catalog.PropSchemaExtra, Value: string(api.MustMarshalTblExtra(&api.SchemaExtra{NextColSeqnum: next})),
		}}},
	}})
	return nil
}

func buildInstantAddColumn(
	stmt *tree.AlterTable, ctx CompilerContext, db string, source *TableDef,
) (*Plan, error) {
	var add *tree.AlterAddCol
	for _, opt := range stmt.Options {
		if item, ok := opt.(*tree.AlterAddCol); ok {
			add = item
			break
		}
	}
	next := nextColumnSequence(source)
	target := DeepCopyTableDef(source, true)
	alter := &plan.AlterTable{
		Database: db, TableDef: source, CopyTableDef: target, AlgorithmType: plan.AlterTable_INSTANT,
		RawSQL: tree.StringWithOpts(stmt, dialect.MYSQL, tree.WithQuoteIdentifier(), tree.WithSingleQuoteString()),
	}
	name := add.Column.Name.ColName()
	if FindColumn(target.Cols, name) != nil {
		return nil, moerr.NewErrDupFieldName(ctx.GetContext(), name)
	}
	if catalog.IsReservedExternalColName(name) {
		return nil, moerr.NewInvalidInputf(ctx.GetContext(), "column name %s is reserved for external table scans", name)
	}
	colType, err := getColumnTypeFromAst(ctx.GetContext(), add.Column, target.DefaultCharset, nil)
	if err != nil {
		return nil, err
	}
	if err := requireMediumIntProtocolForAuthoring(ctx.GetContext(), ctx.GetProcess(), colType); err != nil {
		return nil, err
	}
	if err := checkTypeCapSize(ctx.GetContext(), &colType, name); err != nil {
		return nil, err
	}
	col, err := buildAddColumnAndConstraint(ctx, alter, add.Column, colType)
	if err != nil {
		return nil, err
	}
	col.Seqnum = next
	pos := len(target.Cols)
	if pos > 0 && objectio.IsPhysicalAddr(target.Cols[pos-1].Name) {
		pos--
	}
	target.Cols = slices.Insert(target.Cols, pos, col)
	target.Name2ColIndex = make(map[string]int32, len(target.Cols))
	for i, def := range target.Cols {
		target.Name2ColIndex[def.Name] = int32(i)
	}
	target.FeatureFlag |= features.SchemaEvolved
	createSQL, createStmt, err := ConstructCreateTableSQL(ctx, target, nil, true, nil)
	if err != nil {
		return nil, err
	}
	if createStmt != nil {
		createStmt.Free()
	}
	target.Createsql = createSQL
	for _, def := range target.Defs {
		for _, prop := range def.GetProperties().GetProperties() {
			if prop.Key == catalog.SystemRelAttr_CreateSQL {
				prop.Value = createSQL
			}
		}
	}
	alter.Actions = []*plan.AlterTable_Action{
		{Action: &plan.AlterTable_Action_AddColumn{AddColumn: &plan.AlterAddColumn{Name: name, Type: colType, Pos: int32(pos)}}},
		{Action: &plan.AlterTable_Action_AlterReplaceDef{AlterReplaceDef: &plan.AlterReplaceDef{}}},
	}
	return &Plan{Plan: &plan.Plan_Ddl{Ddl: &plan.DataDefinition{
		DdlType: plan.DataDefinition_ALTER_TABLE, Definition: &plan.DataDefinition_AlterTable{AlterTable: alter},
	}}}, nil
}
