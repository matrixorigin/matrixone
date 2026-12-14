// Copyright 2026 Matrix Origin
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

package odkuoverlay

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const maxInExprPayloadBytes = 4 * 1024 * 1024

// EngineTableReader implements TableReader directly against engine.Engine
// using the current transaction's snapshot and c.TxnOffset.
type EngineTableReader struct {
	eng       engine.Engine
	ctx       *plan.OdkuOverlayCtx
	txnOffset int

	baseAttrs []string
	baseTypes []types.Type
	ukAttrs   [][]string
	ukTypes   [][]types.Type
}

func NewEngineTableReader(eng engine.Engine, ctx *plan.OdkuOverlayCtx, txnOffset int) (*EngineTableReader, error) {
	if eng == nil || ctx == nil || ctx.BaseTableDef == nil {
		return nil, moerr.NewInternalErrorNoCtx("odku overlay reader requires engine and base table metadata")
	}
	baseCols := ctx.BaseTableDef.Cols
	baseAttrs := make([]string, len(baseCols))
	baseTypes := make([]types.Type, len(baseCols))
	for i, col := range baseCols {
		baseAttrs[i] = col.GetOriginCaseName()
		t, err := types.TypeFromPlan(col.Typ)
		if err != nil {
			return nil, err
		}
		baseTypes[i] = t
	}

	ukAttrs := make([][]string, len(ctx.UniqueIndexes))
	ukTypes := make([][]types.Type, len(ctx.UniqueIndexes))
	for u, idx := range ctx.UniqueIndexes {
		if idx == nil || idx.TableDef == nil {
			return nil, moerr.NewInternalErrorNoCtx("odku overlay missing unique index table metadata")
		}
		lookupPos, ok := idx.TableDef.Name2ColIndex[idx.LookupColName]
		if !ok {
			return nil, moerr.NewInternalErrorNoCtx(fmt.Sprintf("odku overlay missing lookup col %s", idx.LookupColName))
		}
		priPos, ok := idx.TableDef.Name2ColIndex[catalog.IndexTablePrimaryColName]
		if !ok {
			return nil, moerr.NewInternalErrorNoCtx("odku overlay missing unique index primary col")
		}
		rowIDPos, ok := idx.TableDef.Name2ColIndex[catalog.Row_ID]
		if !ok {
			return nil, moerr.NewInternalErrorNoCtx("odku overlay missing unique index __mo_rowid")
		}
		cols := []*plan.ColDef{
			idx.TableDef.Cols[lookupPos],
			idx.TableDef.Cols[priPos],
			idx.TableDef.Cols[rowIDPos],
		}
		ukAttrs[u] = make([]string, 3)
		ukTypes[u] = make([]types.Type, 3)
		for k, col := range cols {
			ukAttrs[u][k] = col.GetOriginCaseName()
			t, err := types.TypeFromPlan(col.Typ)
			if err != nil {
				return nil, err
			}
			ukTypes[u][k] = t
		}
	}

	return &EngineTableReader{
		eng:       eng,
		ctx:       ctx,
		txnOffset: txnOffset,
		baseAttrs: baseAttrs,
		baseTypes: baseTypes,
		ukAttrs:   ukAttrs,
		ukTypes:   ukTypes,
	}, nil
}

func (r *EngineTableReader) openRelation(
	ctx context.Context,
	proc *process.Process,
	objRef *plan.ObjectRef,
	tableDef *plan.TableDef,
) (engine.Relation, error) {
	txnOp := proc.GetTxnOperator()
	if txnOp == nil {
		return nil, moerr.NewInternalError(ctx, "odku overlay missing transaction operator")
	}
	if tableDef != nil && tableDef.TblId != 0 {
		_, _, rel, err := r.eng.GetRelationById(ctx, txnOp, tableDef.TblId)
		if err == nil {
			return rel, nil
		}
		if !moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
			return nil, err
		}
	}
	if objRef == nil || tableDef == nil {
		return nil, moerr.NewInternalError(ctx, "odku overlay missing table ref")
	}
	db, err := r.eng.Database(ctx, objRef.SchemaName, txnOp)
	if err != nil {
		return nil, err
	}
	return db.Relation(ctx, tableDef.Name, proc)
}

func (r *EngineTableReader) buildFilter(
	ctx context.Context,
	colName string,
	colPos int32,
	keyVec *vector.Vector,
	mp *mpool.MPool,
	pointEligible bool,
) (readutil.InExprHandle, error) {
	if !pointEligible || keyVec == nil || keyVec.Length() == 0 || keyVec.GetNulls().Any() {
		return readutil.InExprHandle{Close: func() {}}, nil
	}
	handle, err := readutil.ConstructInExprAtPos(ctx, colName, colPos, keyVec, mp, maxInExprPayloadBytes)
	if err != nil {
		if errors.Is(err, readutil.ErrInExprSingleKeyTooLarge) || errors.Is(err, readutil.ErrInExprPayloadTooLarge) {
			return readutil.InExprHandle{Close: func() {}}, nil
		}
		return readutil.InExprHandle{}, err
	}
	return handle, nil
}

func (r *EngineTableReader) scanTable(
	ctx context.Context,
	proc *process.Process,
	mp *mpool.MPool,
	objRef *plan.ObjectRef,
	tableDef *plan.TableDef,
	attrs []string,
	colTypes []types.Type,
	filter *plan.Expr,
	visit func(bat *batch.Batch) error,
) error {
	rel, err := r.openRelation(ctx, proc, objRef, tableDef)
	if err != nil {
		return err
	}
	rangesParam := engine.RangesParam{
		PreAllocBlocks: 2,
		TxnOffset:      r.txnOffset,
		Policy:         engine.Policy_CollectAllData,
	}
	if filter != nil {
		rangesParam.BlockFilters = []*plan.Expr{filter}
	}
	relData, err := rel.Ranges(ctx, rangesParam)
	if err != nil {
		return err
	}
	readers, err := rel.BuildReaders(ctx, proc, filter, relData, 1, r.txnOffset, false, engine.Policy_CheckAll, engine.FilterHint{})
	if err != nil {
		for _, rd := range readers {
			if rd != nil {
				_ = rd.Close()
			}
		}
		return err
	}
	defer func() {
		for _, rd := range readers {
			if rd != nil {
				_ = rd.Close()
			}
		}
	}()
	if len(readers) == 0 {
		return nil
	}

	readBat := batch.NewWithSize(len(attrs))
	for i, typ := range colTypes {
		readBat.Vecs[i] = vector.NewVec(typ, mp)
	}
	defer readBat.Clean(mp)

	for _, rd := range readers {
		if rd == nil {
			continue
		}
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			readBat.CleanOnlyData()
			isEnd, err := rd.Read(ctx, attrs, filter, mp, readBat)
			if err != nil {
				return err
			}
			if isEnd {
				break
			}
			if readBat.IsEmpty() {
				continue
			}
			if err := visit(readBat); err != nil {
				return err
			}
		}
	}
	return nil
}

func filterColName(col *plan.ColDef) string {
	if col == nil {
		return ""
	}
	if col.Name != "" {
		return strings.ToLower(col.Name)
	}
	return strings.ToLower(col.GetOriginCaseName())
}

func (r *EngineTableReader) LookupBaseByPK(
	ctx context.Context,
	proc *process.Process,
	mp *mpool.MPool,
	pkVec *vector.Vector,
	canonicalKey string,
	pointEligible bool,
) ([]BaseStorageRow, error) {
	pkPos := r.ctx.BasePkColPos
	rowIDPos := r.ctx.BaseRowidColPos
	// Block pruning (readutil.getColDefByName) resolves columns against
	// tableDef.Name2ColIndex, which disttae keys by lowercase Name.
	pkColName := filterColName(r.ctx.BaseTableDef.Cols[pkPos])

	handle, err := r.buildFilter(ctx, pkColName, pkPos, pkVec, mp, pointEligible)
	if err != nil {
		return nil, err
	}
	defer handle.Close()

	nonRowIDCount := len(r.baseTypes) - 1
	var matched []BaseStorageRow
	cleanup := func() {
		for i := range matched {
			matched[i].Free(mp)
		}
		matched = nil
	}

	err = r.scanTable(ctx, proc, mp, r.ctx.BaseObjRef, r.ctx.BaseTableDef, r.baseAttrs, r.baseTypes, handle.Expr, func(bat *batch.Batch) error {
		pkCol := bat.Vecs[pkPos]
		rowIDCol := bat.Vecs[rowIDPos]
		rc := bat.RowCount()
		for row := 0; row < rc; row++ {
			k, ok := canonicalKeyBytes(pkCol, row)
			if !ok || k != canonicalKey {
				continue
			}
			rid := vector.GetFixedAtNoTypeCheck[types.Rowid](rowIDCol, row)
			vals := make([]*vector.Vector, nonRowIDCount)
			for c := 0; c < nonRowIDCount; c++ {
				v, cErr := cloneSingleRowVec(bat.Vecs[c], row, mp)
				if cErr != nil {
					for prev := 0; prev < c; prev++ {
						vals[prev].Free(mp)
					}
					return cErr
				}
				vals[c] = v
			}
			matched = append(matched, BaseStorageRow{RowID: rid, Values: vals})
		}
		return nil
	})
	if err != nil {
		cleanup()
		return nil, err
	}
	return matched, nil
}

func (r *EngineTableReader) LookupUKByKey(
	ctx context.Context,
	proc *process.Process,
	mp *mpool.MPool,
	uIdx int,
	keyVec *vector.Vector,
	canonicalKey string,
	pointEligible bool,
) ([]UKStorageEntry, error) {
	idx := r.ctx.UniqueIndexes[uIdx]
	lookupPos := idx.TableDef.Name2ColIndex[idx.LookupColName]
	lookupFilterName := filterColName(idx.TableDef.Cols[lookupPos])
	handle, err := r.buildFilter(ctx, lookupFilterName, lookupPos, keyVec, mp, pointEligible)
	if err != nil {
		return nil, err
	}
	defer handle.Close()

	var matched []UKStorageEntry
	cleanup := func() {
		for i := range matched {
			matched[i].Free(mp)
		}
		matched = nil
	}

	err = r.scanTable(ctx, proc, mp, idx.ObjRef, idx.TableDef, r.ukAttrs[uIdx], r.ukTypes[uIdx], handle.Expr, func(bat *batch.Batch) error {
		keyCol := bat.Vecs[0]
		priCol := bat.Vecs[1]
		rowIDCol := bat.Vecs[2]
		rc := bat.RowCount()
		for row := 0; row < rc; row++ {
			k, ok := canonicalKeyBytes(keyCol, row)
			if !ok || k != canonicalKey {
				continue
			}
			ownerPK, cErr := cloneSingleRowVec(priCol, row, mp)
			if cErr != nil {
				return cErr
			}
			rid := vector.GetFixedAtNoTypeCheck[types.Rowid](rowIDCol, row)
			matched = append(matched, UKStorageEntry{
				KeyBytes:   k,
				OwnerPKVec: ownerPK,
				RowID:      rid,
			})
		}
		return nil
	})
	if err != nil {
		cleanup()
		return nil, err
	}
	return matched, nil
}
