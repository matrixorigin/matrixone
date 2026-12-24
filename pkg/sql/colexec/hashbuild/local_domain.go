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
	if key := bat.Vecs[pos]; hashBuild.NullAwareOuter && (key.IsConstNull() || !key.IsConst() && key.GetNulls().Any()) {
		// The outer build of a null-aware RIGHT ANTI join has a NULL key: such a row stays only when
		// the list is empty, so the list's scan must not lose its rows.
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
	source.Complete(pass)
	hashBuild.ctr.domainSource = nil
	if hashBuild.OpAnalyzer != nil {
		stats := hashBuild.OpAnalyzer.GetOpStats()
		stats.AddExtraStat("RuntimeDomainBuildRows", hashBuild.ctr.domainRows)
		stats.AddExtraStat("RuntimeDomainBuildElapsedNs", int64(hashBuild.ctr.domainElapsed))
	}
}
