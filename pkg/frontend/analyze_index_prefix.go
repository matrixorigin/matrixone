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

package frontend

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

type indexPrefixStatsStore interface {
	SetIndexPrefixStats(context.Context, timestamp.Timestamp, *plan.TableDef, engine.IndexPrefixFrequencies)
	IndexPrefixStats(context.Context, client.TxnOperator, engine.TableContentDependency, uint32) (engine.IndexPrefixFrequencies, engine.TableContentVersion)
}

func indexPrefixStore(th *TxnHandler) indexPrefixStatsStore {
	store := th.GetStorage()
	if wrapped, ok := store.(*engine.EntireEngine); ok {
		store = wrapped.Engine
	}
	s, _ := store.(indexPrefixStatsStore)
	return s
}

// Keep the content proof, including the absence of a usable ANALYZE, beside
// the local cached plan. The subscription remains the sole owner of the sketch.
type indexPrefixDependency struct {
	table   engine.TableContentDependency
	schema  uint32
	version engine.TableContentVersion
}

func (tcc *TxnCompilerContext) IndexPrefixStats(table *plan.TableDef) engine.IndexPrefixFrequencies {
	dep := indexPrefixDependency{
		table:  engine.TableContentDependency{DatabaseID: table.DbId, TableID: table.TblId},
		schema: table.Version,
	}
	frequencies, version := tcc.readIndexPrefixStats(dep)
	if cw, ok := tcc.execCtx.cw.(*TxnComputationWrapper); ok {
		dep.version = version
		cw.indexStats = append(cw.indexStats, dep)
	}
	return frequencies
}

func (tcc *TxnCompilerContext) readIndexPrefixStats(dep indexPrefixDependency) (engine.IndexPrefixFrequencies, engine.TableContentVersion) {
	th := tcc.GetTxnHandler()
	if s := indexPrefixStore(th); s != nil {
		return s.IndexPrefixStats(tcc.GetContext(), th.GetTxn(), dep.table, dep.schema)
	}
	return nil, engine.TableContentVersion{}
}

func (tcc *TxnCompilerContext) indexStatsChanged(deps []indexPrefixDependency) bool {
	for _, dep := range deps {
		_, version := tcc.readIndexPrefixStats(dep)
		if version != dep.version {
			return true
		}
	}
	return false
}

type analyzeIndexMeasurement struct {
	table    *plan.TableDef
	prefixes []plan2.AnalyzeIndexPrefix
	visible  int
	snapshot timestamp.Timestamp
}

// Capture the transaction that produced the aggregate row before it commits.
// The derived SELECT resolves its table independently of the outer ANALYZE.
func (m *analyzeIndexMeasurement) capture(execCtx *ExecCtx) {
	m.snapshot = timestamp.Timestamp{}
	var scanned *plan.TableDef
	for _, n := range execCtx.cw.Plan().GetQuery().GetNodes() {
		if n.NodeType != plan.Node_TABLE_SCAN {
			continue
		}
		if scanned != nil || n.TableDef.GetTblId() != m.table.TblId || n.TableDef.GetVersion() != m.table.Version {
			return
		}
		scanned = n.TableDef
	}
	if scanned != nil {
		m.snapshot = currentTxnSnapshotTSForProcess(execCtx.proc)
	}
}

func (m *analyzeIndexMeasurement) publish(ses *Session, ctx context.Context, result *MysqlResultSet) error {
	if result == nil || len(result.Data) != 1 {
		return moerr.NewInternalError(ctx, "missing ANALYZE aggregate result")
	}
	if len(result.Columns) != m.visible+len(m.prefixes) || len(result.Data[0]) != len(result.Columns) {
		return moerr.NewInternalError(ctx, "unexpected ANALYZE result shape")
	}
	measured := make(engine.IndexPrefixFrequencies, len(m.prefixes))
	for i, p := range m.prefixes {
		raw, err := result.GetString(ctx, 0, uint64(m.visible+i))
		if err != nil {
			return err
		}
		var dist pb.IndexPrefixStats
		if err = dist.Unmarshal([]byte(raw)); err != nil {
			return err
		}
		if !dist.ValidFrequencies() {
			return moerr.NewInternalError(ctx, "invalid ANALYZE frequency result")
		}
		measured[p.Key] = &dist
	}
	result.Columns = result.Columns[:m.visible]
	clear(result.Data[0][m.visible:])
	result.Data[0] = result.Data[0][:m.visible]
	if !m.snapshot.IsEmpty() {
		if store := indexPrefixStore(ses.GetTxnHandler()); store != nil {
			store.SetIndexPrefixStats(ctx, m.snapshot, m.table, measured)
		}
	}
	return nil
}
