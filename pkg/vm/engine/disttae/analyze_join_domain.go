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

package disttae

import (
	"errors"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	pbstats "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	analyzestats "github.com/matrixorigin/matrixone/pkg/statistics/analyze"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// Priority is independent of column pass order. The single-column PK is
// useful even when its values never fit the non-PK frequency collector.
type analyzeJoinDomains struct {
	columns   []*plan.ColDef
	summaries [analyzestats.MaxIntegerDomains]*pbstats.IntegerDomain
}

func selectJoinDomains(def *plan.TableDef, columns []*plan.ColDef, blocks analyzestats.Fraction, selected, total uint64) analyzeJoinDomains {
	var domains analyzeJoinDomains
	if blocks.Denominator == 0 || blocks.Numerator != blocks.Denominator || selected != total {
		return domains
	}
	pk := plan2.SinglePrimaryKeyColumn(def)
	for len(domains.columns) < analyzestats.MaxIntegerDomains {
		var best *plan.ColDef
		for _, col := range columns {
			if !types.T(col.Typ.Id).IsInteger() || slices.Contains(domains.columns, col) {
				continue
			}
			if col == pk {
				best = col
				break
			}
			if best == nil || col.Seqnum < best.Seqnum {
				best = col
			}
		}
		if best == nil {
			break
		}
		domains.columns = append(domains.columns, best)
	}
	return domains
}

// Only try after admitting the ordinary scan. Leave its batch headroom
// available. Parallel passes have one column and at most eight workers.
// Each tracker owns an 8 KiB ring, plus metadata and a compact output.
func (d *analyzeJoinDomains) admit(states []analyzeColumnState, cols []*plan.ColDef, workers int, reserve analyzeMemoryAdmission) (*process.ExecutionTransientMemoryReservation, error) {
	var active int
	for _, col := range d.columns {
		if slices.Contains(cols, col) {
			active++
		}
	}
	if active == 0 {
		return nil, nil
	}
	// A parallel scan needs a coordinator ring as well as its worker
	// rings. Allow 12 KiB per ring (including allocation overhead), and
	// one more per column for converting it to a compact result.
	trackers := workers
	if workers > 1 {
		trackers++
	}
	held, err := reserve(uint64(active*(trackers+1)) * (12 << 10))
	if err == nil {
		var probe *process.ExecutionTransientMemoryReservation
		probe, err = reserve(uint64(workers) * analyzeFixedBatchBytes)
		probe.Release()
	}
	if err != nil {
		held.Release()
		if errors.Is(err, process.ErrExecutionResourceAdmission) {
			return nil, nil
		}
		return nil, err
	}
	for i, col := range cols {
		if slices.Contains(d.columns, col) {
			states[i].domain = analyzestats.NewIntegerDomain(states[i].typ.Oid)
		}
	}
	return held, nil
}

func (d *analyzeJoinDomains) finishPass(states []analyzeColumnState, cols []*plan.ColDef, population uint64) {
	for i := range states {
		if domain := states[i].domain; domain != nil {
			col := cols[i]
			d.summaries[slices.Index(d.columns, col)] = domain.Distribution(col.Name, col.Seqnum, population)
			states[i].domain = nil
		}
	}
}

// Preserve existing frequency and pair indexes. Admit only whole domains
// into the remaining byte budget, including on row-sampled tables.
func (d *analyzeJoinDomains) attach(stats *pbstats.StatsInfo, version uint32, population uint64, snapshot types.TS) {
	if snapshot.IsEmpty() {
		return
	}
	dist := stats.JoinDistribution
	for _, summary := range d.summaries {
		if _, ok := analyzestats.IntegerDomainNDV(summary, population); !ok {
			continue
		}
		if dist == nil {
			dist = &pbstats.ExactJoinDistribution{Version: pbstats.ExactJoinDistributionVersion, TableVersion: version, PopulationRows: population}
		}
		dist.IntegerDomainSnapshot = snapshot[:]
		dist.IntegerDomains = append(dist.IntegerDomains, summary)
		if dist.ProtoSize() > pbstats.ExactJoinMaxProtoBytes {
			n := len(dist.IntegerDomains) - 1
			dist.IntegerDomains[n] = nil
			dist.IntegerDomains = dist.IntegerDomains[:n]
			if n == 0 {
				dist.IntegerDomainSnapshot = nil
			}
			continue
		}
		stats.JoinDistribution = dist
	}
}

// JoinDomainCurrent checks an ANALYZE observation even when the session still
// caches it. A row-only update can change key membership without changing the
// object count, the schema version or the number of rows. Borrow the existing
// subscription only. Costing must never subscribe, wait for replay or read data.
func (txn *Transaction) JoinDomainCurrent(db, table uint64, analyzed types.TS) bool {
	if txn == nil || txn.engine == nil || txn.op == nil || txn.op.IsSnapOp() ||
		!txn.Readonly() || txn.haveDDL.Load() || db == 0 || table == 0 || analyzed.IsEmpty() {
		return false
	}
	read, ok := client.TryCatalogReadStamp(txn.op)
	if !ok || read.Workspace != txn || read.Snapshot.Less(analyzed.ToTimestamp()) {
		return false
	}
	push := txn.engine.PushClient()
	state, sub, ok := push.planningInputSnapshot(db, table, read)
	if !ok || !state.DataVersion().VisibleAt(analyzed) {
		return false
	}
	// Reject a concurrent change to the transaction or subscription.
	current, ok := client.TryCatalogReadStamp(txn.op)
	if !ok || !read.MatchesRead(current, client.CatalogSnapshotSemantic) {
		return false
	}
	latest, entry, ok := push.planningInputSnapshot(db, table, current)
	return ok && latest == state && entry == sub
}
