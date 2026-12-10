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

package perfcounter

import (
	"context"
	"slices"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

// BatchFlushInterval is how many Binds a Batch lets pass between flushes.
const BatchFlushInterval = 64

// Batch defers the shared counter updates of one owner, such as a block
// reader, that would otherwise update counters shared with every other core
// on each read.
//
// Under a context from Bind, Update still applies fn at once to the requester
// sets (see requesters): those belong to whoever issued the work, which reads
// them back per call, as an operator's analyzer does. Everything else Update
// would touch (the sets attached to the context, the extra sets and the
// global set) only see fn's effect on a private CounterSet, and so do the
// Prometheus counters passed to AddMetric. Flush adds the private sums to
// those shared counters. Totals are unchanged; the shared counters advance in
// steps of at most BatchFlushInterval Binds.
//
// A context from Bind defers only while it resolves to the same sets as at
// Bind: WithCounterSet and the Attach functions hide the batch from the
// contexts they derive, so updates under those go to their own sets at once.
//
// A Batch is used by one owner goroutine (Bind, Flush, Close, Pending); the
// contexts it returns may be used from any goroutine.
type Batch struct {
	cur   *binding
	binds int
}

type ctxKeyBinding struct{}

// binding holds the deferred updates for one resolution of the target sets.
type binding struct {
	mu         sync.Mutex
	requesters [2]*CounterSet
	shared     CounterSets
	key        sharedKey
	closed     bool
	entries    []batchEntry
	metrics    []batchMetric
}

type batchEntry struct {
	extra []*CounterSet
	sums  CounterSet
}

type batchMetric struct {
	counter prometheus.Counter
	sum     float64
}

// sharedKey identifies a set of attached counter sets by content: contexts
// rebuilt per call attach equal sets in new maps.
type sharedKey struct {
	sets [4]*CounterSet
	n    int
}

func sharedKeyOf(sets CounterSets) (key sharedKey, ok bool) {
	if len(sets) > len(key.sets) {
		return key, false
	}
	for set := range sets {
		key.sets[key.n] = set
		key.n++
	}
	return key, true
}

// equal reports whether k and o hold the same sets, in any order. The sets
// of one key are distinct: they are the keys of a CounterSets map.
func (k sharedKey) equal(o sharedKey) bool {
	if k.n != o.n {
		return false
	}
	for _, set := range k.sets[:k.n] {
		if !slices.Contains(o.sets[:o.n], set) {
			return false
		}
	}
	return true
}

// Bind returns a context under which updates defer into b. The owner calls it
// before each unit of work, such as a block read. Pending updates are flushed
// first when ctx resolves to other sets than they were made for, and every
// BatchFlushInterval Binds. A context with more attached sets than the batch
// tracks is returned unchanged, so its updates apply at once.
func (b *Batch) Bind(ctx context.Context) context.Context {
	shared, _ := ctx.Value(CtxKeyCounters).(CounterSets)
	key, ok := sharedKeyOf(shared)
	if !ok {
		b.Close()
		return ctx
	}
	reqs := requesters(ctx)
	if b.cur != nil && (!b.cur.key.equal(key) || b.cur.requesters != reqs) {
		b.Close()
	}
	if b.cur == nil {
		b.cur = &binding{requesters: reqs, shared: shared, key: key}
	} else if b.binds%BatchFlushInterval == 0 {
		b.cur.flush()
	}
	b.binds++
	return context.WithValue(ctx, ctxKeyBinding{}, b.cur)
}

// Bound reports whether contexts from the last Bind defer into b.
func (b *Batch) Bound() bool {
	return b.cur != nil
}

// Flush applies every pending update to the shared counters.
func (b *Batch) Flush() {
	if b.cur != nil {
		b.cur.flush()
	}
}

// Close flushes, and makes any later update under a context from an earlier
// Bind apply at once. The batch may be bound again.
func (b *Batch) Close() {
	if b.cur != nil {
		b.cur.close()
		b.cur = nil
	}
}

// Pending returns the sum of get over the updates deferred since the last
// flush, for an owner that measures its own work between two points without
// a Bind or Flush in between.
func (b *Batch) Pending(get func(*CounterSet) int64) int64 {
	if b.cur == nil {
		return 0
	}
	b.cur.mu.Lock()
	defer b.cur.mu.Unlock()
	var n int64
	for i := range b.cur.entries {
		n += get(&b.cur.entries[i].sums)
	}
	return n
}

// AddMetric adds v to c, deferred like a shared counter set when ctx is bound
// to a Batch.
func AddMetric(ctx context.Context, c prometheus.Counter, v float64) {
	if b, _ := ctx.Value(ctxKeyBinding{}).(*binding); b != nil && b.addMetric(c, v) {
		return
	}
	c.Add(v)
}

func (b *binding) update(fn func(*CounterSet), extra []*CounterSet) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, set := range b.requesters {
		if set != nil {
			fn(set)
		}
	}
	if b.closed {
		updateShared(b.shared, fn, extra)
		return
	}
	fn(&b.entry(extra).sums)
}

func (b *binding) entry(extra []*CounterSet) *batchEntry {
	for i := range b.entries {
		if slices.Equal(b.entries[i].extra, extra) {
			return &b.entries[i]
		}
	}
	b.entries = append(b.entries, batchEntry{extra: slices.Clone(extra)})
	return &b.entries[len(b.entries)-1]
}

func (b *binding) addMetric(c prometheus.Counter, v float64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return false
	}
	for i := range b.metrics {
		if b.metrics[i].counter == c {
			b.metrics[i].sum += v
			return true
		}
	}
	b.metrics = append(b.metrics, batchMetric{counter: c, sum: v})
	return true
}

func (b *binding) flush() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.flushLocked()
}

func (b *binding) flushLocked() {
	for i := range b.entries {
		e := &b.entries[i]
		if e.sums.isZero() {
			continue
		}
		updateShared(b.shared, e.sums.addTo, e.extra)
		e.sums.Reset()
	}
	for i := range b.metrics {
		if m := &b.metrics[i]; m.sum != 0 {
			m.counter.Add(m.sum)
			m.sum = 0
		}
	}
}

func (b *binding) close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.flushLocked()
	b.closed = true
}

// hideBatch returns ctx such that updates under it do not defer into a
// batch: a context that attaches counter sets resolves to other sets than
// the batch was bound for.
func hideBatch(ctx context.Context) context.Context {
	if b, _ := ctx.Value(ctxKeyBinding{}).(*binding); b != nil {
		return context.WithValue(ctx, ctxKeyBinding{}, (*binding)(nil))
	}
	return ctx
}
