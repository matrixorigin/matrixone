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

package runtimefilter

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
)

// PlanExactKeySet permits a single build to replace its hash table with
// the local bitmap. Only compile can prove every consumer needs just hits.
func (d *LocalDomain) PlanExactKeySet() { d.exactJoin = true }

// WantsExactKeySet reports whether the build should finish copying keys
// before releasing the domain's scan workers.
func (p *LocalDomainSource) WantsExactKeySet() bool {
	return p != nil && p.owner.exactJoin && p.owner.bitmap.planned
}

// TryExactKeySet runs on the sole source at EOF, before Complete wakes
// readers. A nil set leaves the ordinary Bloom and hash build in charge.
func (p *LocalDomainSource) TryExactKeySet(ctx context.Context, batches []*batch.Batch, col int) (set docfilter.MembershipFilter, err error) {
	if !p.WantsExactKeySet() {
		return nil, nil
	}
	d := p.owner
	d.mu.Lock()
	defer d.mu.Unlock()
	state := d.bitmap.state.Load()
	if p.complete || d.expected != 1 || d.sealed || !d.nonempty.Load() ||
		state != localDomainTrial && !(state == localDomainBloomOnly && d.fallbackReplaced) {
		return nil, nil
	}
	d.bloom.Shrink(d.buildRows.Load())
	// Test the last batch second to catch a final outlier early.
	// The complete pass proves every offset before any write.
	probe := LocalDomainProbe{bloom: d.bloom}
	lo, hi, count := ^uint64(0), uint64(0), int64(0)
	for i := range batches {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		index := i / 2
		if i%2 != 0 {
			index = len(batches) - 1 - index
		}
		b := batches[index]
		if b == nil || col < 0 || col >= len(b.Vecs) {
			return nil, nil
		}
		v := b.Vecs[col]
		if v == nil || v.GetType().Oid != d.typ || v.IsDict() || v.Length() != b.RowCount() {
			return nil, nil
		}
		l, h, n, ok := docfilter.IntegerKeyRange(v)
		if !ok {
			return nil, nil
		}
		if n == 0 {
			continue
		}
		if v.IsConst() {
			n = v.Length()
		}
		lo, hi, count = min(lo, l), max(hi, h), count+int64(n)
		if !probe.bitmapFits(hi - lo) {
			return nil, nil
		}
	}
	if count == 0 || count != d.buildRows.Load() {
		return nil, nil
	}

	// Nothing can read the filter until Complete. After the first write,
	// failure (including panic) must never publish these bytes as Bloom.
	defer func() {
		if set == nil {
			d.disableLocked(LocalDomainPartial)
		}
	}()
	f, err := docfilter.NewCbitmapFilterIn(d.bloom.Storage(), lo, hi-lo+1)
	if err != nil {
		return nil, err
	}
	d.bitmap.filter = f
	localDomainStep("exact-overwrite")
	for _, b := range batches {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		if !f.AddFixedVector(b.Vecs[col]) {
			return nil, moerr.NewInternalErrorNoCtx("local domain: invalid integer build key")
		}
	}
	d.bitmap.state.Store(localDomainBitmapReady)
	return f.Share(), nil
}
