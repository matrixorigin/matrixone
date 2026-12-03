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

package disttae

import (
	"bytes"
	"context"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
)

type dropTableRows struct {
	table   types.Rowid
	columns []types.Rowid
}

// The table PK encodes (tenant, database, table). It is also the complete
// encoded prefix of every column PK belonging to this name.
func (db *txnDatabase) lookupTableDropRows(ctx context.Context, id uint64, tablePK []byte, colPKs [][]byte) (dropTableRows, bool, error) {
	ctx = defines.AttachTemporaryTableAccess(defines.AttachAccountId(ctx, catalog.System_Account))
	catalogDB, err := db.getTxn().engine.Database(ctx, catalog.MO_CATALOG, db.op)
	if err != nil {
		return dropTableRows{}, false, err
	}
	var rows dropTableRows
	count := 0
	matchedID := false
	err = db.scanDropCatalog(ctx, catalogDB, catalog.MO_TABLES, tablePK, func(b *batch.Batch) {
		for i := 0; i < b.RowCount(); i++ {
			if bytes.Equal(b.Vecs[0].GetBytesAt(i), tablePK) {
				count++
				if vector.GetFixedAtNoTypeCheck[uint64](b.Vecs[2], i) == id {
					matchedID = true
					rows.table = vector.GetFixedAtNoTypeCheck[types.Rowid](b.Vecs[1], i)
				}
			}
		}
	})
	if err != nil || count != 1 || !matchedID {
		return dropTableRows{}, false, err
	}
	positions := make(map[string]int, len(colPKs))
	for i, key := range colPKs {
		positions[string(key)] = i
	}
	rows.columns = make([]types.Rowid, len(colPKs))
	ordinals := make([]int32, len(colPKs))
	seen := make([]bool, len(colPKs))
	valid := true
	count = 0
	err = db.scanDropCatalog(ctx, catalogDB, catalog.MO_COLUMNS, tablePK, func(b *batch.Batch) {
		for i := 0; i < b.RowCount(); i++ {
			key := b.Vecs[0].GetBytesAt(i)
			if !bytes.HasPrefix(key, tablePK) || vector.GetFixedAtNoTypeCheck[uint64](b.Vecs[2], i) != id {
				continue
			}
			pos, ok := positions[string(key)]
			if !ok || seen[pos] {
				valid = false
				continue
			}
			seen[pos] = true
			count++
			ordinals[pos] = vector.GetFixedAtNoTypeCheck[int32](b.Vecs[3], i)
			rows.columns[pos] = vector.GetFixedAtNoTypeCheck[types.Rowid](b.Vecs[1], i)
		}
	})
	if err != nil || !valid || count != len(colPKs) {
		return dropTableRows{}, false, err
	}
	for i := 1; i < len(ordinals); i++ {
		if ordinals[i] <= ordinals[i-1] {
			return dropTableRows{}, false, nil
		}
	}
	return rows, true, nil
}

// Use the same transaction and end-of-workspace boundary as an internal SQL
// read with DisableIncrStatement. The visitor verifies rows even when a storage
// reader uses the predicate only for block pruning.
func (db *txnDatabase) scanDropCatalog(ctx context.Context, cat engine.Database, name string, key []byte, visit func(*batch.Batch)) (err error) {
	txn := db.getTxn()
	rel, err := cat.Relation(ctx, name, txn.proc)
	if err != nil {
		return err
	}
	def := rel.GetTableDef(ctx)
	pk := catalog.CPrimaryKeyColName
	pos, ok := def.Name2ColIndex[pk]
	if !ok {
		return moerr.NewInternalError(ctx, "missing system catalog primary key")
	}
	col := readutil.NewColumnExpr(int(pos), def.Cols[pos].Typ, pk)
	op := "="
	attrs := []string{pk, catalog.Row_ID, catalog.SystemRelAttr_ID}
	typs := []types.Type{types.T_varchar.ToType(), types.T_Rowid.ToType(), types.T_uint64.ToType()}
	if name == catalog.MO_COLUMNS {
		op = "prefix_eq"
		attrs[2] = catalog.SystemColAttr_RelID
		attrs = append(attrs, catalog.SystemColAttr_Num)
		typs = append(typs, types.T_int32.ToType())
	}
	// Storage readers consume the folded bytes of scalar bounds. An ordinary
	// SQL literal here would silently select a full replay scan.
	bound := &plan.Expr{Typ: col.Typ, Expr: &plan.Expr_Fold{Fold: &plan.FoldVal{IsConst: true, Data: key}}}
	filter, err := plan2.BindFuncExprImplByPlanExpr(ctx, op, []*plan.Expr{col, bound})
	if err != nil {
		return err
	}
	offset := int(txn.WriteOffset())
	data, err := rel.Ranges(ctx, engine.RangesParam{BlockFilters: []*plan.Expr{filter}, PreAllocBlocks: 2, TxnOffset: offset, Policy: engine.Policy_CollectAllData})
	if err != nil {
		return err
	}
	readers, err := rel.BuildReaders(ctx, txn.proc, filter, data, 1, offset, false, engine.Policy_CheckAll, engine.FilterHint{})
	defer func() {
		for _, r := range readers {
			if r != nil {
				if closeErr := r.Close(); err == nil {
					err = closeErr
				}
			}
		}
	}()
	if err != nil {
		return err
	}
	if len(readers) != 1 || readers[0] == nil {
		return moerr.NewInternalError(ctx, "catalog lookup requires one reader")
	}
	mp := txn.proc.Mp()
	b := batch.NewWithTypes(typs, mp)
	defer b.Clean(mp)
	for {
		b.CleanOnlyData()
		end, err := readers[0].Read(ctx, attrs, filter, mp, b)
		if err != nil {
			return err
		}
		if end {
			return nil
		}
		visit(b)
	}
}
