// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package hashbuild

import (
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// When compile binds LocalDomain, this build is one of the sources of its
// join's local domain: it adds the join key of every input batch, so the
// domain holds every build key as soon as the input ends, before the map is
// built. The join's probe scan waits for that and rejects the other keys.

func (hashBuild *HashBuild) beginLocalDomain(proc *process.Process) error {
	if hashBuild.LocalDomain == nil {
		return nil
	}
	id, count := hashBuild.LocalDomainID, hashBuild.LocalDomainSources
	if count == 0 {
		// The join's only compiled build: every copy made for its scope's
		// workers is a source, identified like a parallel table scan.
		id, count = int(hashBuild.ParallelID), max(1, int(hashBuild.GetMaxParallel()))
	}
	source, err := hashBuild.LocalDomain.Begin(proc, id, count)
	if err != nil {
		return err
	}
	hashBuild.ctr.domainSource = source
	hashBuild.ctr.domainRows, hashBuild.ctr.domainElapsed = 0, 0
	return nil
}

func (hashBuild *HashBuild) addLocalDomainKeys(proc *process.Process, bat *batch.Batch) error {
	source := hashBuild.ctr.domainSource
	if source == nil {
		return nil
	}
	pos := int(hashBuild.Conditions[0].GetCol().ColPos)
	if pos >= len(bat.Vecs) {
		hashBuild.completeLocalDomain(true)
		return nil
	}
	start := time.Now()
	err := source.AddVector(proc.Ctx, bat.Vecs[pos], bat.RowCount())
	hashBuild.ctr.domainElapsed += time.Since(start)
	hashBuild.ctr.domainRows += int64(bat.RowCount())
	return err
}

// completeLocalDomain ends this source once. pass, for a build that did not
// add its whole input, makes the domain let every probe row through.
func (hashBuild *HashBuild) completeLocalDomain(pass bool) {
	source := hashBuild.ctr.domainSource
	if source == nil {
		return
	}
	hashBuild.ctr.domainElapsed += source.Complete(pass)
	hashBuild.ctr.domainSource = nil
	if hashBuild.OpAnalyzer != nil {
		stats := hashBuild.OpAnalyzer.GetOpStats()
		stats.AddExtraStat("RuntimeDomainBuildRows", hashBuild.ctr.domainRows)
		stats.AddExtraStat("RuntimeDomainBuildElapsedNs", int64(hashBuild.ctr.domainElapsed))
	}
}

// offerLocalDomainTable tells the domain where the keys of this build are,
// after the map was published: a failed publication frees the map at once. jm
// is nil for a build without rows. The join may free jm at any time, so
// nothing is read from it here.
func (hashBuild *HashBuild) offerLocalDomainTable(jm *message.JoinMap, spilled bool) {
	if hashBuild.LocalDomain == nil {
		return
	}
	if jm != nil && (spilled || !hashBuild.NeedBatches) {
		// The probe's trial records no decision when a build declines
		// before offering its keys. Count builds that see this obstacle.
		if hashBuild.OpAnalyzer != nil && hashBuild.LocalDomain.WantsProbeRows() {
			reason := "RuntimeDomainBitmapNoBatches"
			if spilled {
				reason = "RuntimeDomainBitmapSpilled"
			}
			hashBuild.OpAnalyzer.GetOpStats().AddExtraStat(reason, 1)
		}
		hashBuild.LocalDomain.DeclineBitmap()
		return
	}
	hashBuild.LocalDomain.OfferTable(jm, int(hashBuild.Conditions[0].GetCol().ColPos),
		int64(hashBuild.ctr.hashmapBuilder.InputBatchRowCount))
}
