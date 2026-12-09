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

package search

import (
	"strconv"

	searchplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/search"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/ivfflat"
	ivfflatplan "github.com/matrixorigin/matrixone/pkg/vectorindex/ivfflat/plugin/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type Hooks struct{}

var _ searchplugin.Hooks = Hooks{}
var _ searchplugin.ParallelHooks = Hooks{}
var _ searchplugin.ExplainHooks = Hooks{}
var _ searchplugin.MembershipHooks = Hooks{}
var _ searchplugin.ProbeKnobsHooks = Hooks{}
var _ searchplugin.IndexFilterHooks = Hooks{}
var _ searchplugin.IterativeSearchHooks = Hooks{}

// SupportsMembership reports true: the reader applies Request.MembershipFilter
// to the entries scan.
func (Hooks) SupportsMembership() bool { return true }

// SupportsProbeKnobs reports true: the search probes centroid lists.
func (Hooks) SupportsProbeKnobs() bool { return true }

// SupportsIndexFilter reports true: the search applies the INCLUDE and
// primary-key predicates of its filter inside the index search.
func (Hooks) SupportsIndexFilter() bool { return true }

// StartRound returns the first round of the ivfflat widening policy.
func (Hooks) StartRound(spec *plan.IndexSearchScan, req searchplugin.Request, stats searchplugin.SearchStats) searchplugin.Round {
	return ivfflat.IterativeSearch{}.StartRound(spec, req, stats)
}

// NextRound returns the round after prev of the ivfflat widening policy.
func (Hooks) NextRound(spec *plan.IndexSearchScan, req searchplugin.Request, stats searchplugin.SearchStats, prev searchplugin.Round, got uint64) (searchplugin.Round, bool) {
	return ivfflat.IterativeSearch{}.NextRound(spec, req, stats, prev, got)
}

func (Hooks) NewReader(proc *process.Process, spec *plan.IndexSearchScan, req searchplugin.Request) (engine.Reader, error) {
	return ivfflat.NewPlanReader(proc, spec, req)
}

// CanParallelize reports whether spec searches in one round; a multi-round
// search expands buckets from the merged result of the previous round.
// CanParallelize reports whether the search may split into local readers: neither a
// multi-round search nor an iterative one, which widens on a single reader.
func (Hooks) CanParallelize(spec *plan.IndexSearchScan) (bool, error) {
	multiRound, err := ivfflatplan.MultiRound(spec)
	if err != nil || multiRound {
		return false, err
	}
	opts, err := ivfflatplan.DecodeScanOptions(spec.GetAlgoOptions())
	return err == nil && !opts.Iterative, err
}

func (Hooks) NewReaders(proc *process.Process, spec *plan.IndexSearchScan, req searchplugin.Request, parallelism int) ([]engine.Reader, error) {
	return ivfflat.NewPlanReaders(proc, spec, req, parallelism)
}

// ExplainSettings keeps compact text stable and exposes all static search
// settings for detailed diagnostics.
func (Hooks) ExplainSettings(spec *plan.IndexSearchScan, detailed bool) ([]string, error) {
	opts, err := ivfflatplan.DecodeScanOptions(spec.GetAlgoOptions())
	if err != nil {
		return nil, err
	}
	settings := []string{"NProbe: " + strconv.FormatUint(uint64(opts.InitialProbeCount), 10)}
	if detailed {
		settings = append(settings,
			"BucketExpandStep: "+strconv.FormatUint(uint64(opts.BucketExpandStep), 10),
			"ThreadsSearch: "+strconv.FormatInt(opts.ThreadsSearch, 10),
		)
	}
	return settings, nil
}
