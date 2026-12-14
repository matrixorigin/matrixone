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

package ivfflat

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	searchplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/search"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/cache"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
)

// searchIterativeFilter runs the search of mode=iterative_filter: each round probes the
// next BucketExpandStep lists of one centroid ranking and applies the pushed-down filters
// to the entries of those lists only, until the search holds the candidate budget, every
// list is probed, or the lists probed reach max_nprobe.
func searchIterativeFilter[T types.RealNumbers](
	r *planReader,
	sqlproc *sqlexec.SqlProcess,
	key string,
	algo *IvfflatSearch[T],
	query []T,
) error {
	limit := uint(r.req.CandidateBudget)
	if uint64(limit) != r.req.CandidateBudget {
		return moerr.NewInvalidInputNoCtx("IVF candidate limit exceeds platform uint")
	}
	if limit == 0 {
		return nil
	}
	cursor := &vectorindex.IvfSearchCursor{}
	if r.generation != nil {
		cursor.RankedCentroidIDs = r.generation.route
	}
	stats := searchplugin.SearchStats{Lists: uint64(algo.Idxcfg.Ivfflat.Lists)}
	step := uint64(max(r.opts.BucketExpandStep, 1))
	probe := uint64(max(r.opts.InitialProbeCount, 1))
	if capLists := iterativeListCap(r.req, stats); capLists != 0 {
		probe = min(probe, capLists)
	}
	r.includeData = make(map[string][]any, len(r.spec.IncludedColumns))
	r.includeNulls = make(map[string][]bool, len(r.spec.IncludedColumns))
	for {
		includeResult := &vectorindex.IvfIncludeResult{}
		keys, distances, err := cache.Cache.Search(sqlproc, key, algo, query, vectorindex.RuntimeConfig{
			Limit:                   limit,
			Probe:                   uint(probe),
			OrigFuncName:            r.spec.DistanceFunction,
			RequestedIncludeColumns: r.spec.IncludedColumns,
			PushdownFilters:         r.req.PreFilters,
			IncludeResult:           includeResult,
			SearchRoundLimit:        limit,
			SearchCursor:            cursor,
			IvfRoutePrepared:        r.generation != nil,
		})
		if err != nil {
			return err
		}
		keySlice, ok := keys.([]any)
		if !ok {
			return moerr.NewInternalErrorNoCtx("ivfflat keys are not []any")
		}
		r.recordSearchRoundDiagnostic(cursor, limit, limit, len(keySlice), nil)
		r.keys = append(r.keys, keySlice...)
		r.distances = append(r.distances, distances...)
		for _, name := range r.spec.IncludedColumns {
			r.includeData[name] = append(r.includeData[name], includeResult.Data[name]...)
			r.includeNulls[name] = append(r.includeNulls[name], includeResult.Nulls[name]...)
		}
		if cursor.Round == 0 || cursor.Exhausted {
			break
		}
		stats.Lists = uint64(len(cursor.RankedCentroidIDs))
		stats.Probed = uint64(cursor.NextBucketOffset + cursor.CurrentBucketCount)
		next, more := iterativeFilterNextLists(r.req, stats, uint64(len(r.keys)), step)
		if !more {
			break
		}
		advancePlanCursor(cursor, uint(next))
		probe = next
	}
	r.sortAndLimit(uint64(limit))
	return nil
}

// iterativeFilterNextLists returns the lists of the round after the probed ones: step
// lists, the last lists, or none when the search holds the candidate budget or the lists
// probed reach max_nprobe (all lists when unset).
func iterativeFilterNextLists(req searchplugin.Request, stats searchplugin.SearchStats, got, step uint64) (uint64, bool) {
	capLists := iterativeListCap(req, stats)
	if got >= max(req.CandidateBudget, 1) || (capLists != 0 && stats.Probed >= capLists) {
		return 0, false
	}
	next := max(step, 1)
	if capLists != 0 {
		next = min(next, capLists-stats.Probed)
	}
	return next, true
}
