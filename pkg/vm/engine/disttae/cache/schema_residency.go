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

package cache

import (
	"math"
	"sync"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
)

// MemoryBudget is a soft target for everything in the catalog cache: accounts,
// and decoded and encoded definitions. It is not a limit of the resident memory.
// With zero nothing is evicted, and no references per version are allocated.
type SchemaCacheConfig struct {
	MemoryBudget toml.ByteSize `toml:"memory-budget"`
}

func (c SchemaCacheConfig) Validate() error {
	if c.MemoryBudget != 0 && (c.MemoryBudget < 1<<20 || c.MemoryBudget > math.MaxInt64) {
		return moerr.NewBadConfigNoCtx("catalog schema memory-budget must be zero or at least 1 MiB")
	}
	return nil
}

func NewCatalogWithSchemaCache(cfg SchemaCacheConfig) *CatalogCache {
	cc := NewCatalog()
	if cfg.MemoryBudget != 0 && cfg.Validate() == nil {
		cc.accountBudget = int64(cfg.MemoryBudget)
		// Decoded definitions may use up to 4/5 of one half of it.
		budget := int64(cfg.MemoryBudget) / 2
		const concurrency = 4
		cc.residency = &schemaResidency{
			high: budget / 5 * 4, low: budget / 5 * 3,
			// Reserve up to 1/8 of the budget in estimated weight across cold readers.
			maxWeight: min(budget/(8*concurrency), 16<<20),
			readers:   make(chan struct{}, concurrency),
			grew:      cc.checkBudget,
		}
	}
	return cc
}

// Each publication owns a distinct reference, even for a same-TS replacement.
// After publication a reader can retain this reference independently of the
// tree. A nil hot pointer always implies an immutable, verified image.
type schemaRef struct {
	hot        atomic.Pointer[candidateSchema]
	recent     atomic.Bool
	item       *TableItem
	constraint schemaConstraint
	weight     int64

	// Protected by schemaResidency.mu. The image is set only once, before
	// clearing hot, and remains valid even after removal from the catalog.
	image   *schemaImage
	loading *schemaLoad
	slot    int
	retired bool
	charged int64 // the part of schemaResidency.bytes for this reference
}

type schemaResidency struct {
	high, low, maxWeight int64
	readers              chan struct{}
	grew                 func() // must not block
	// bytes counts all definitions: decoded, encoded, and the ones which are
	// always decoded because they are too large or cannot be encoded.
	bytes atomic.Int64

	// Never enter the catalog, encode, decode or wait for a reader under mu.
	mu            sync.Mutex
	clock         []*schemaRef
	hand          int
	ready, closed bool
	trimming      chan struct{}
	stats         SchemaCacheStats
}

type SchemaCacheStats struct {
	Resident                                            int
	ResidentBytes, EncodedBytes                         int64
	Encodes, Decodes, Oversized, Rejected, DecodeErrors uint64
}

func (cc *CatalogCache) SchemaCacheStats() SchemaCacheStats {
	if m := cc.residency; m != nil {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.stats
	}
	return SchemaCacheStats{}
}

// Do not compete for CPU with the initial replay or a reconnect.
func (cc *CatalogCache) CompleteReplay() {
	if m := cc.residency; m != nil {
		m.mu.Lock()
		m.ready = true
		m.scheduleLocked()
		m.mu.Unlock()
	}
}

// Stop after the current in-memory encoding. Selected readers need no
// teardown: they own Go references, and cannot repopulate the closed cache.
func (cc *CatalogCache) CloseSchemaCache() {
	if cc == nil || cc.residency == nil {
		return
	}
	m := cc.residency
	m.mu.Lock()
	m.closed = true
	done := m.trimming
	m.mu.Unlock()
	if done != nil {
		<-done
	}
}

// Account for the graph rather than serialized bytes. Keep exceptionally
// large definitions in memory instead of exceeding a cold reader's allowance.
func schemaWeight(item *TableItem, cols Columns) int64 {
	n := int64(1024 + len(cols)*384 + len(item.Partition) + item.ExtraInfo.ProtoSize())
	for i := range cols {
		c := &cols[i]
		n += int64(len(c.Name) + len(c.Comment) + len(c.EnumValues) + len(c.DefaultExpr) + len(c.UpdateExpr) + len(c.GeneratedExpr))
	}
	return n
}

func (m *schemaResidency) publish(item *TableItem, cols Columns) {
	s := item.schema
	item.unmanaged = 0
	if s == nil || item.deleted || item.Id <= catalog.MO_TABLES_LOGICAL_ID_INDEX_ID {
		return
	}
	n := schemaWeight(item, cols)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return
	}
	if n+int64(len(s.constraint.raw)) > m.maxWeight {
		m.stats.Oversized++
		item.unmanaged = n
		m.bytes.Add(n)
		m.grew()
		return
	}
	r := &schemaRef{item: item, weight: n, constraint: s.constraint}
	item.ref, item.schema = r, nil
	m.admitLocked(r, s)
}

func (m *schemaResidency) admitLocked(r *schemaRef, s *candidateSchema) {
	r.slot = len(m.clock)
	m.clock = append(m.clock, r)
	m.stats.Resident++
	m.stats.ResidentBytes += r.weight
	m.chargeLocked(r, r.weight)
	r.hot.Store(s)
	m.scheduleLocked()
	m.grew()
}

func (m *schemaResidency) chargeLocked(r *schemaRef, n int64) {
	r.charged += n
	m.bytes.Add(n)
}

// used returns the estimated memory of all definitions.
func (m *schemaResidency) used() int64 {
	if m == nil {
		return 0
	}
	return m.bytes.Load()
}

// usedParts returns the two parts of used at one moment.
func (m *schemaResidency) usedParts() (decoded, encoded int64) {
	if m == nil {
		return 0, 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.bytes.Load() - m.stats.EncodedBytes, m.stats.EncodedBytes
}

func (m *schemaResidency) removeLocked(r *schemaRef) {
	if r.slot < 0 {
		return
	}
	last := len(m.clock) - 1
	m.clock[r.slot] = m.clock[last]
	m.clock[r.slot].slot = r.slot
	m.clock[last] = nil
	m.clock = m.clock[:last]
	r.slot = -1
	m.stats.Resident--
	m.stats.ResidentBytes -= r.weight
}

// retire is called once for a version that was removed from the catalog.
func (m *schemaResidency) retire(item *TableItem) {
	r := item.ref
	if r == nil {
		m.bytes.Add(-item.unmanaged)
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !r.retired {
		r.retired = true
		m.removeLocked(r)
		m.chargeLocked(r, -r.charged)
		if r.image != nil {
			m.stats.EncodedBytes -= int64(len(r.image.data))
		}
	}
}

func (m *schemaResidency) scheduleLocked() {
	if !m.ready || m.closed || m.trimming != nil || m.stats.ResidentBytes < m.high {
		return
	}
	m.trimming = make(chan struct{})
	go m.trim()
}

// Only one trimmer per generation. Check retirement after encoding outside
// the lock. Bound consecutive second chances if every table is in active use.
func (m *schemaResidency) trim() {
	skipped := 0
	for {
		m.mu.Lock()
		if m.closed || m.stats.ResidentBytes <= m.low || skipped >= 2*len(m.clock) {
			close(m.trimming)
			m.trimming = nil
			m.mu.Unlock()
			return
		}
		if m.hand >= len(m.clock) {
			m.hand = 0
		}
		r := m.clock[m.hand]
		m.hand++
		if r.recent.Swap(false) {
			skipped++
			m.mu.Unlock()
			continue
		}
		if r.image == nil {
			m.mu.Unlock()
			img, err := checkedSchemaImage(r.item, r.hot.Load())
			m.mu.Lock()
			if m.closed || r.retired {
				m.mu.Unlock()
				continue
			}
			if err != nil {
				// Non-reversible definitions stay decoded, outside CLOCK.
				m.removeLocked(r)
				m.stats.Rejected++
				m.mu.Unlock()
				continue
			}
			r.image = &img
			m.stats.Encodes++
			m.stats.EncodedBytes += int64(len(img.data))
			m.chargeLocked(r, int64(len(img.data)))
		}
		if !r.recent.Load() {
			m.removeLocked(r)
			m.chargeLocked(r, -r.weight)
			r.hot.Store(nil)
			v2.CatalogCacheEvictDefinitionCounter.Inc()
			skipped = 0
		}
		m.mu.Unlock()
	}
}
