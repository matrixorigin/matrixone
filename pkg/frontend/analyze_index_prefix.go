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
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

func publishAnalyzePrefixes(ses *Session, ctx context.Context, table *plan.TableDef, cols tree.IdentifierList, prefixes []plan2.AnalyzeIndexPrefix, result *MysqlResultSet) error {
	if result == nil || len(result.Data) != 1 {
		return moerr.NewInternalError(ctx, "missing ANALYZE aggregate result")
	}
	if len(result.Columns) != len(result.Data[0]) {
		return moerr.NewInternalError(ctx, "unexpected ANALYZE result shape")
	}
	next := len(cols)
	measured := make(map[string]*pb.IndexPrefixStats, len(prefixes))
	for _, p := range prefixes {
		raw, err := result.GetString(ctx, 0, uint64(next))
		if err != nil {
			return err
		}
		next++
		ndvCol := p.NDVColumn
		if ndvCol < 0 {
			ndvCol = next
			next++
		}
		ndv, err := result.GetUint64(ctx, 0, uint64(ndvCol))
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
		dist.Finalize(ndv)
		measured[p.Key] = &dist
	}
	if len(result.Columns) != next {
		return moerr.NewInternalError(ctx, "unexpected ANALYZE result shape")
	}
	result.Columns = result.Columns[:len(cols)]
	clear(result.Data[0][len(cols):])
	result.Data[0] = result.Data[0][:len(cols)]
	store := ses.GetTxnHandler().GetStorage()
	if wrapped, ok := store.(*engine.EntireEngine); ok {
		store = wrapped.Engine
	}
	publisher, ok := store.(interface {
		SetIndexPrefixStats(pb.StatsInfoKey, *pb.StatsInfo, map[string]*pb.IndexPrefixStats) *pb.StatsInfo
	})
	account, err := defines.GetAccountId(ctx)
	if !ok || err != nil {
		return nil
	}
	cache := ses.GetStatsCache()
	current := cache.Get(table.TblId)
	key := pb.StatsInfoKey{AccId: account, DatabaseID: table.DbId, TableID: table.TblId, DbName: table.DbName, TableName: table.Name}
	if published := publisher.SetIndexPrefixStats(key, current.GetStats(), measured); published != nil {
		cache.Set(table.TblId, published)
	}
	return nil
}
