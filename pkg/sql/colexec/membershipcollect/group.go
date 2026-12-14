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

package membershipcollect

import (
	"math/rand/v2"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// Group hands the keys the collectors of one build gathered to its hash build. A
// collector registers on its first call and publishes its keys when its input ends,
// before its pipeline ends; the hash build takes them after its input ends, so every
// registered collector has published by then.
type Group struct {
	bloom BloomSize
	// consume makes the collectors keep their input batches: the hash build needs only
	// the keys and their row count.
	consume    bool
	mu         sync.Mutex
	registered int
	parts      []*KeyCollector
	err        error
	freed      bool
}

// NewGroup returns an empty group whose collectors hash non-integer keys with one seed
// when bloomKeys is nonzero; with consume they keep their input batches.
func NewGroup(bloomKeys uint64, consume bool) *Group {
	return &Group{bloom: BloomSize{Keys: bloomKeys, Seed: rand.Uint64()}, consume: consume}
}

// Consumes reports whether the collectors keep their input batches.
func (g *Group) Consumes() bool {
	return g.consume
}

// PassBatches makes the collectors pass their input batches on; it is called before
// the group's execution.
func (g *Group) PassBatches() {
	g.consume = false
}

// Bloom returns the bloom size the collectors of the group share.
func (g *Group) Bloom() BloomSize {
	return g.bloom
}

// Register counts one collector of the current execution.
func (g *Group) Register() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.registered++
}

// Publish hands over the keys of one collector, or the error that stopped it.
func (g *Group) Publish(keys *KeyCollector, err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.freed {
		keys.Free()
		return
	}
	if err != nil && g.err == nil {
		g.err = err
	}
	if keys != nil {
		g.parts = append(g.parts, keys)
	}
}

// Take returns the keys of every registered collector; the caller owns them. It fails
// when a collector failed or has not published.
func (g *Group) Take() ([]*KeyCollector, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	parts := g.parts
	g.parts = nil
	if g.err == nil && len(parts) != g.registered {
		g.err = moerr.NewInternalErrorNoCtxf("membership collectors published %d of %d key sets", len(parts), g.registered)
	}
	if g.err != nil {
		for _, p := range parts {
			p.Free()
		}
		return nil, g.err
	}
	return parts, nil
}

// Reset frees untaken keys and starts the next execution.
func (g *Group) Reset() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, p := range g.parts {
		p.Free()
	}
	g.parts, g.registered, g.err = nil, 0, nil
}

// Free frees untaken keys; keys published afterwards are freed at once.
func (g *Group) Free() {
	g.mu.Lock()
	parts := g.parts
	g.parts, g.registered, g.err, g.freed = nil, 0, nil, true
	g.mu.Unlock()
	for _, p := range parts {
		p.Free()
	}
}
