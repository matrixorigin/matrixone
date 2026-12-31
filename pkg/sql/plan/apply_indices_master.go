// Copyright 2024 Matrix Origin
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
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

var (
	varcharType = types.T_varchar.ToType()
)

func (builder *QueryBuilder) applyIndicesForFiltersUsingMasterIndex(nodeID int32, scanNode *plan.Node, indexDef *plan.IndexDef) int32 {

	var pkPos = scanNode.TableDef.Name2ColIndex[scanNode.TableDef.Pkey.PkeyColName]
	var pkType = scanNode.TableDef.Cols[pkPos].Typ
	var colDefs = scanNode.TableDef.Cols

	var prevIndexPkCol *Expr
	var prevLastNodeId int32
	var lastNodeId int32

	//ts1 := scanNode.ScanTS
	for i, filterExp := range scanNode.FilterList {
		// TODO: node should hold snapshot info and account info
		idxObjRef, idxTableDef, err := builder.compCtx.ResolveIndexTableByRef(scanNode.ObjRef, indexDef.IndexTableName, nil, nil)
		if err != nil {
			panic(err)
		}

		// 1. SELECT pk from idx WHERE prefix_eq(`__mo_index_idx_col`,serial_full("0","value"))
		currIdxScanTag, currScanId := makeIndexTblScan(builder, builder.ctxByNode[nodeID], filterExp, idxTableDef, idxObjRef, scanNode.ScanSnapshot, colDefs)
		if currScanId < 0 {
			return nodeID
		}

		// 2. (SELECT pk from idx1 WHERE prefix_eq(`__mo_index_idx_col`,serial_full("0","value1")) )
		//    	INNER JOIN
		//    (SELECT pk from idx2 WHERE prefix_eq(`__mo_index_idx_col` =  serial_full("1","value2")) )
		//    	ON idx1.pk = idx2.pk
		//    ...
		lastNodeId = currScanId
		currIndexPkCol := &Expr{
			Typ: pkType,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: currIdxScanTag,
					ColPos: 1, // __mo_index_pk_col
				},
			},
		}
		if i != 0 {
			wherePrevPkEqCurrPk, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{
				currIndexPkCol,
				prevIndexPkCol,
			})
			lastNodeId = builder.appendNode(&plan.Node{
				NodeType: plan.Node_JOIN,
				JoinType: plan.Node_INNER,
				Children: []int32{currScanId, prevLastNodeId},
				OnList:   []*Expr{wherePrevPkEqCurrPk},
			}, builder.ctxByNode[nodeID])
		}

		prevIndexPkCol = DeepCopyExpr(currIndexPkCol)
		prevLastNodeId = lastNodeId
	}
	lastNodeFromIndexTbl := builder.qry.Nodes[lastNodeId]
	resultLimit := DeepCopyExpr(scanNode.Limit)
	resultOffset := DeepCopyExpr(scanNode.Offset)
	if candidateLimit, ok := buildCandidateLimit(resultLimit, resultOffset); ok {
		lastNodeFromIndexTbl.Limit = candidateLimit
	}
	lastNodeFromIndexTbl.Offset = nil
	scanNode.Limit, scanNode.Offset = nil, nil

	// 3. SELECT * from tbl INNER JOIN (
	//    	(SELECT pk from idx1 WHERE prefix_eq(`__mo_index_idx_col`,serial_full("0","value1")) )
	//    		INNER JOIN
	//    	(SELECT pk from idx2 WHERE prefix_eq(`__mo_index_idx_col`,serial_full("1","value2")) )
	//    		ON idx1.pk = idx2.pk
	//    ) ON tbl.pk = idx1.pk
	wherePkEqPk, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{
		{
			Typ: pkType,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: scanNode.BindingTags[0],
					ColPos: pkPos, // tbl.pk
				},
			},
		},
		{
			Typ: pkType,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: prevIndexPkCol.GetCol().RelPos, // last idxTbl (may be join) relPos
					ColPos: 1,                              // idxTbl.pk
				},
			},
		},
	})
	lastNodeId = builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN,
		JoinType: plan.Node_INDEX,
		Children: []int32{scanNode.NodeId, lastNodeId},
		OnList:   []*Expr{wherePkEqPk},
		Limit:    resultLimit,
		Offset:   resultOffset,
	}, builder.ctxByNode[nodeID])

	return lastNodeId
}

func makeIndexTblScan(builder *QueryBuilder, bindCtx *BindContext, filterExp *plan.Expr,
	idxTableDef *TableDef, idxObjRef *ObjectRef, scanSnapshot *Snapshot, colDefs []*plan.ColDef) (int32, int32) {

	// a. Scan * WHERE prefix_eq(`__mo_index_idx_col`,serial_full("0","value"))
	idxScanTag := builder.genNewBindTag()
	args := filterExp.GetF().Args

	var filterList *plan.Expr
	indexKeyCol := &plan.Expr{
		Typ: makePlan2Type(&varcharType),
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: idxScanTag, //__mo_index_idx_col
				ColPos: 0,
			},
		},
	}

	switch filterExp.GetF().Func.ObjName {
	case "=":
		serialExpr1, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "serial_full",
			[]*plan.Expr{
				makePlan2StringConstExprWithType(getColSeqFromColDef(colDefs[args[0].GetCol().GetColPos()])), // "0"
				args[1], // value
			})

		filterList, _ = BindFuncExprImplByPlanExpr(builder.GetContext(), "prefix_eq", []*Expr{
			indexKeyCol, // __mo_index_idx_col
			serialExpr1, // serial_full("0","value")
		})
	case "between":
		serialExpr1, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "serial_full", []*plan.Expr{
			makePlan2StringConstExprWithType(getColSeqFromColDef(colDefs[args[0].GetCol().GetColPos()])), // "0"
			args[1], // value1
		})
		serialExpr2, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "serial_full", []*plan.Expr{
			makePlan2StringConstExprWithType(getColSeqFromColDef(colDefs[args[0].GetCol().GetColPos()])), // "0"
			args[2], // value2
		})
		filterList, _ = bindFuncExprAndConstFold(builder.GetContext(), builder.compCtx.GetProcess(), "prefix_between", []*Expr{
			indexKeyCol, // __mo_index_idx_col
			serialExpr1, // serial_full("0","value1")
			serialExpr2, // serial_full("0","value2")
		})

	case "in":
		// Since this master index specifically for varchar, we assume the `IN` to contain only varchar values.
		colType := types.MustTypeFromPlan(colDefs[args[0].GetCol().GetColPos()].Typ)
		// The serialized value keeps the source column's collation identity, but
		// the sequence-name component is an ordinary raw varchar. Mixing those
		// domains would transform the component name as if it were user text.
		inVecType := colType
		inVecType.Oid = types.T_varchar
		nameVecType := types.T_varchar.ToType()

		// a. varchar vector ("value1", "value2", "value3")
		arg1AsColValuesVec := vector.NewVec(inVecType, nil)
		if err := arg1AsColValuesVec.UnmarshalBinary(args[1].GetVec().GetData()); err != nil {
			return -1, -1
		}
		defer arg1AsColValuesVec.Free(nil)
		inExprListLen := arg1AsColValuesVec.Length()
		if inExprListLen == 0 || arg1AsColValuesVec.AllNull() {
			return -1, -1
		}

		// b. const vector "0"
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		arg0AsColNameVec, err := vector.NewConstBytes(nameVecType, []byte(getColSeqFromColDef(colDefs[args[0].GetCol().GetColPos()])), inExprListLen, mp)
		if err != nil {
			return -1, -1
		}
		defer arg0AsColNameVec.Free(mp)

		// c. (serial_full("0","value1"), serial_full("0","value2"), serial_full("0","value3"))
		ps := types.NewPackerArray(inExprListLen)
		defer func() {
			for _, p := range ps {
				p.Close()
			}
		}()
		// Master-index selection is gated by !indexUsesUnicodeCollation in
		// applyIndicesForFilters. Versioned Unicode physical keys therefore do
		// not enter this legacy prefix payload path; regular/unique index paths
		// use the checked physical serializers instead.
		function.PhysicalSerialHelper(arg0AsColNameVec, nil, ps, true)
		function.PhysicalSerialHelper(arg1AsColValuesVec, nil, ps, true)
		arg1ForPrefixInVec := vector.NewVec(nameVecType, mp)
		defer arg1ForPrefixInVec.Free(mp)
		for i := 0; i < inExprListLen; i++ {
			// A SQL NULL cannot satisfy IN, but its encoded key could take
			// a place in the candidate limit before the original filter runs.
			if arg1AsColValuesVec.IsNull(uint64(i)) {
				continue
			}
			if err := vector.AppendBytes(arg1ForPrefixInVec, ps[i].Bytes(), false, mp); err != nil {
				return -1, -1
			}
		}

		// d. convert result vector to LiteralVec. Sorted first: zone-map pruning
		// binary-searches this payload (ZM.PrefixIn, via colexec.zoneMapInVector),
		// and an IN list arrives in whatever order it was written, so an unsorted
		// one is refused for pruning and scans every block. Compaction can shrink
		// it, which is why Len below is read from the vector afterwards.
		if err := arg1ForPrefixInVec.InplaceSortAndCompact(mp); err != nil {
			return -1, -1
		}
		arg1ForPrefixInBytes, err := arg1ForPrefixInVec.MarshalBinary()
		if err != nil {
			return -1, -1
		}
		arg1ForPrefixInLitVec := &plan.Expr{
			Typ: makePlan2Type(&varcharType),
			Expr: &plan.Expr_Vec{
				Vec: &plan.LiteralVec{
					Len:          int32(arg1ForPrefixInVec.Length()),
					Data:         arg1ForPrefixInBytes,
					IsSerialized: true,
				},
			},
		}

		// e. free memory for arg0, arg1 vector. Packer's memory is freed in defer.

		filterList, _ = bindFuncExprAndConstFold(builder.GetContext(), builder.compCtx.GetProcess(), "prefix_in", []*Expr{
			indexKeyCol,           // __mo_index_idx_col
			arg1ForPrefixInLitVec, // (serial_full("0","value1"), serial_full("0","value2"), serial_full("0","value3"))
		})

	default:
		panic("unsupported filter expression")
	}

	//NOTE: very important. You need to set ColName for the ColExpr to be pushed down to
	// the Storage Engine layer. Otherwise, we will end up scanning all the rows.
	builder.addNameByColRef(idxScanTag, idxTableDef)

	scanId := builder.appendNode(&Node{
		NodeType:    plan.Node_TABLE_SCAN,
		TableDef:    idxTableDef,
		ObjRef:      idxObjRef,
		FilterList:  []*plan.Expr{filterList},
		BindingTags: []int32{idxScanTag},
		//ScanTS:       &scanTs,
		ScanSnapshot: scanSnapshot,
	}, bindCtx)

	return idxScanTag, scanId
}

func isKeyPresentInList(key string, list []string) bool {
	for _, item := range list {
		if key == catalog.ResolveAlias(item) {
			return true
		}
	}
	return false
}
