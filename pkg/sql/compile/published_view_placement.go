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

package compile

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/schedule"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
)

const publishedViewPlacementObjectLimit = 128

// An advisory estimate may only inspect already-resident local metadata. The
// optional relation method returns false if it cannot complete the walk.
type localDataObjectStatsVisitor interface {
	VisitLocalDataObjectStats(context.Context, timestamp.Timestamp, int, func(objectio.ObjectStats) bool) bool
}

func (c *Compile) publishedViewObjectBlockEstimate(
	ctx context.Context, tx client.TxnOperator, scan *plan.Node, info *statsinfo.StatsInfo,
) (int32, bool) {
	if ctx.Err() != nil || info.BlockNumber <= int64(plan2.BlockThresholdForOneCN) ||
		info.AccurateObjectNumber <= 0 || info.AccurateObjectNumber > publishedViewPlacementObjectLimit ||
		len(scan.BlockFilterList) != 1 || scan.ScanSnapshot != nil ||
		plan2.GetForceScanOnMultiCN() || c.querySchedulingIntent.CurrentCNPolicy == schedule.CurrentCNExcluded ||
		plan2.GetExecType(&plan.Query{Nodes: []*plan.Node{scan}}, false, false) != plan2.ExecTypeAP_MULTICN {
		return 0, false
	}
	expr := scan.BlockFilterList[0]
	columnIndex, ok := plan2.PublishedViewRangeColumn(expr)
	if !ok {
		return 0, false
	}
	f := expr.GetF()
	column, bound := f.Args[columnIndex], f.Args[1-columnIndex]
	name := plan2.ColRefColumnName(column.GetCol())
	if !publishedViewPlacementKey(scan.TableDef, name, column.Typ) {
		return 0, false
	}
	value := publishedViewPlacementInteger(bound.GetLit(), types.T(bound.Typ.Id))
	if value == nil {
		return 0, false
	}
	if ws := tx.GetWorkspace(); ws == nil || !ws.Readonly() || tx.IsSnapOp() {
		return 0, false
	}
	rel, _, def, err := c.openCheckedPublishedSource(ctx, tx, scan)
	if err != nil || !publishedViewPlacementKey(def, name, column.Typ) {
		return 0, false
	}
	visitor, ok := rel.(localDataObjectStatsVisitor)
	if !ok {
		return 0, false
	}
	var objects, rows, blocks, matchingBlocks int64
	complete := visitor.VisitLocalDataObjectStats(ctx, c.publishedView.snapshot, publishedViewPlacementObjectLimit,
		func(obj objectio.ObjectStats) bool {
			objects++
			total, count := int64(obj.BlkCnt()), int64(obj.Rows())
			zm := obj.SortKeyZoneMap()
			// Integer comparisons use the OID. SQL display scale can
			// differ from the scale recorded in object metadata.
			if objects > info.AccurateObjectNumber || total == 0 || count < total || count > total*objectio.BlockMaxRows ||
				obj.GetAppendable() || !obj.GetSorted() || !zm.IsInited() || zm.GetType() != types.T(column.Typ.Id) {
				return false
			}
			rows += count
			blocks += total
			if publishedViewPlacementObjectMatches(zm, f.Func.ObjName, columnIndex, value) {
				matchingBlocks += total
			}
			return matchingBlocks <= int64(plan2.BlockThresholdForOneCN)
		})
	if !complete || ctx.Err() != nil || objects != info.AccurateObjectNumber || blocks != info.BlockNumber || float64(rows) != info.TableCnt {
		return 0, false
	}
	return int32(max(1, matchingBlocks)), true
}

func publishedViewPlacementKey(def *plan.TableDef, name string, typ plan.Type) bool {
	pk := def.GetPkey()
	if def.GetClusterBy() != nil || pk == nil || len(pk.Names) != 1 ||
		name == "" || name == catalog.FakePrimaryKeyColName || name != pk.PkeyColName || name != pk.Names[0] {
		return false
	}
	for _, col := range def.Cols {
		if col.GetName() == name {
			return col.Primary && !col.Hidden && col.Typ.Id == typ.Id && col.Typ.Scale == typ.Scale
		}
	}
	return false
}

func publishedViewPlacementInteger(lit *plan.Literal, oid types.T) []byte {
	switch v := lit.Value.(type) {
	case *plan.Literal_I8Val:
		if oid == types.T_int8 && int32(int8(v.I8Val)) == v.I8Val {
			return types.EncodeFixed(int8(v.I8Val))
		}
	case *plan.Literal_I16Val:
		if oid == types.T_int16 && int32(int16(v.I16Val)) == v.I16Val {
			return types.EncodeFixed(int16(v.I16Val))
		}
	case *plan.Literal_I32Val:
		if oid == types.T_int32 {
			return types.EncodeFixed(v.I32Val)
		}
	case *plan.Literal_I64Val:
		if oid == types.T_int64 {
			return types.EncodeFixed(v.I64Val)
		}
	case *plan.Literal_U8Val:
		if oid == types.T_uint8 && uint32(uint8(v.U8Val)) == v.U8Val {
			return types.EncodeFixed(uint8(v.U8Val))
		}
	case *plan.Literal_U16Val:
		if oid == types.T_uint16 && uint32(uint16(v.U16Val)) == v.U16Val {
			return types.EncodeFixed(uint16(v.U16Val))
		}
	case *plan.Literal_U32Val:
		if oid == types.T_uint32 {
			return types.EncodeFixed(v.U32Val)
		}
	case *plan.Literal_U64Val:
		if oid == types.T_uint64 {
			return types.EncodeFixed(v.U64Val)
		}
	}
	return nil
}

func publishedViewPlacementObjectMatches(zm objectio.ZoneMap, op string, columnIndex int, value []byte) bool {
	switch op {
	case "=":
		return zm.ContainsKey(value)
	case "<", ">":
		if (op == "<") == (columnIndex == 0) {
			return zm.AnyLTByValue(value)
		}
		return zm.AnyGTByValue(value)
	case "<=", ">=":
		if (op == "<=") == (columnIndex == 0) {
			return zm.AnyLEByValue(value)
		}
		return zm.AnyGEByValue(value)
	default:
		return true
	}
}
