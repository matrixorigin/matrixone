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
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type mcapLoadTarget struct {
	dmlCtx          *DMLContext
	columns         []string
	firstSlot       int32
	checkPrimaryKey bool
}

// bindMCAPLoad resolves every target before inspecting the authorized source,
// then routes one nullable typed scan to the ordinary LOAD write tails.
func (builder *QueryBuilder) bindMCAPLoad(stmt *tree.Load, param *tree.ExternParam, bindCtx *BindContext) error {
	ctx := builder.compCtx
	builder.qry.LoadTag = true
	builder.isInsertIgnore = false
	builder.checkLoadPrimaryKey = false
	builder.insertInputKeysUnique = false
	builder.isODKU = false

	desc := param.MCAPLoad
	desc.RouteColumn = "__mcap_route"
	desc.Slots = make(map[string]tree.MCAPSlot)
	scanDef := &plan.TableDef{Name: "__mcap_source", Name2ColIndex: map[string]int32{desc.RouteColumn: 0}}
	scanDef.Cols = []*plan.ColDef{{Name: desc.RouteColumn, Typ: makeGeneratedPlan2Type(types.T_int32, 0, 0, true)}}
	targets := make([]mcapLoadTarget, 0, len(stmt.MCAPMappings))
	seen := make(map[string]bool, len(stmt.MCAPMappings))
	for route, mapping := range stmt.MCAPMappings {
		dmlCtx, err := builder.resolveMultiInsertTarget(&tree.MultiInsertTarget{Table: mapping.Table, Columns: mapping.Columns})
		if err != nil {
			return err
		}
		tableDef := dmlCtx.tableDefs[0]
		key := multiInsertGroupKey(dmlCtx.objRefs[0], tableDef)
		if seen[key] {
			return moerr.NewInvalidInput(builder.GetContext(), "repeated MCAP destination table")
		}
		seen[key] = true
		columns, err := builder.getInsertColsFromStmt(mapping.Columns, tableDef)
		if err != nil {
			return err
		}
		if len(desc.Slots)+len(columns) > MCAPMaxSlots {
			return moerr.NewInvalidInput(builder.GetContext(), "too many MCAP LOAD columns")
		}
		checkPrimaryKey, err := loadPrimaryKeyCheckEnabled(ctx, stmt, tableDef)
		if err != nil {
			return err
		}
		targets = append(targets, mcapLoadTarget{dmlCtx: dmlCtx, columns: columns, firstSlot: int32(len(scanDef.Cols)), checkPrimaryKey: checkPrimaryKey})
		for _, name := range columns {
			original := tableDef.Cols[tableDef.Name2ColIndex[name]]
			field := strings.ToLower(name)
			if err := ValidateMCAPColumn(builder.GetContext(), field, original.Typ); err != nil {
				return err
			}
			pos := int32(len(scanDef.Cols))
			slot := "__mcap_slot_" + strconv.Itoa(int(pos))
			typ := original.Typ
			typ.NotNullable = false
			typ.AutoIncr = false
			scanDef.Cols = append(scanDef.Cols, &plan.ColDef{Name: slot, Typ: typ})
			scanDef.Name2ColIndex[slot] = pos
			desc.Slots[slot] = tree.MCAPSlot{Route: route, Field: field}
		}
	}

	param.FileService = ctx.GetProcess().GetFileService()
	if _, err := checkFileExist(param, ctx); err != nil {
		return err
	}
	param.Ctx = nil
	param.FileService = nil
	scanDef = loadScanTableDef(scanDef)
	createsql, err := marshalLoadSourceParam(param)
	if err != nil {
		return err
	}
	scanDef.Createsql = createsql
	scanTag := builder.genNewBindTag()
	projectTag := builder.genNewBindTag()
	projections := make([]*plan.Expr, len(scanDef.Cols))
	sourceCols := make([]*plan.ColDef, len(scanDef.Cols))
	for i, col := range scanDef.Cols {
		typ := loadTimeInputType(tree.MCAP, col.Typ)
		sourceCols[i] = &plan.ColDef{Name: col.Name, Typ: typ}
		projections[i] = &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: int32(i), Name: col.Name}}}
	}
	scanID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_EXTERNAL_SCAN,
		Stats:    makeLoadExternalStats(param, scanDef, 0, process.SQLFileAccessContext(ctx.GetContext(), ctx.GetProcess())),
		TableDef: scanDef,
		ExternScan: &plan.ExternScan{
			Type:           int32(plan.ExternType_LOAD),
			LoadType:       int32(param.ScanType),
			Format:         tree.MCAP,
			TbColToDataCol: scanDef.Name2ColIndex,
		},
		BindingTags: []int32{scanTag},
	}, bindCtx)
	projectID := builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{scanID},
		BindingTags: []int32{projectTag},
		ProjectList: projections,
	}, bindCtx)
	sourceStep := builder.appendStep(appendSinkNodeWithTag(builder, bindCtx, projectID, builder.genNewBindTag()))

	for route, target := range targets {
		tCtx := NewBindContext(builder, nil)
		tCtx.snapshot = bindCtx.snapshot
		scanID, scanTag := builder.appendPositionalInsertSinkScan(tCtx, sourceStep, sourceCols)
		filter, err := builder.bindInsertRoutePredicate(scanTag, 0, int32(route))
		if err != nil {
			return err
		}
		filterID := builder.appendNode(&plan.Node{NodeType: plan.Node_FILTER, Children: []int32{scanID}, FilterList: []*plan.Expr{filter}}, tCtx)
		insertColToExpr := make(map[string]*plan.Expr, len(target.columns))
		for i, name := range target.columns {
			pos := target.firstSlot + int32(i)
			insertColToExpr[name] = &plan.Expr{Typ: sourceCols[pos].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: pos}}}
		}
		tableDef := target.dmlCtx.tableDefs[0]
		if err = builder.applyLoadAssignmentCasts(tableDef, insertColToExpr, false); err != nil {
			return err
		}
		builder.checkLoadPrimaryKey = target.checkPrimaryKey
		irregularIndexes := getIrregularIndexes(tableDef)
		lastID, colName2Idx, skipUniqueIdx, autoIncrementGeneratedColumn, err := builder.appendNodesForInsertStmt(tCtx, filterID, tableDef, target.dmlCtx.objRefs[0], insertColToExpr, false)
		if err != nil {
			return err
		}
		rootID, err := builder.appendDedupAndMultiUpdateNodesForBindInsert(tCtx, target.dmlCtx, lastID, colName2Idx, skipUniqueIdx, nil, irregularIndexes, autoIncrementGeneratedColumn, false)
		if err != nil {
			return err
		}
		builder.appendStep(rootID)
		if len(builder.irregularMaintIndexes) > 0 || len(builder.irregularMaintInsertOnlyIndexes) > 0 {
			builder.queueIrregularUpdateMaint()
		}
	}
	return nil
}
