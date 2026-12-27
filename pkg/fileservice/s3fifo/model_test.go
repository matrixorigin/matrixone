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

package s3fifo

import (
	"context"
	"fmt"
	"math/rand"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// model is the cache's W-TinyLFU, in one shard, written as plainly as possible: see the package
// documentation. It shares only the frequency sketch with the cache, which is tested on its own.
type model struct {
	capacity                     int64
	window, probation, protected []*modelObject
	objects                      map[int]*modelObject
	sketch                       *sketch
}

type modelObject struct {
	key          int
	size         int64
	freq         int
	victimChecks int
}

func newModel(capacity int64) *model {
	return &model{capacity: capacity, objects: make(map[int]*modelObject), sketch: newSketch(capacity)}
}

func bytesOf(objects []*modelObject) (n int64) {
	for _, o := range objects {
		n += o.size
	}
	return n
}

func (m *model) used() int64 {
	return bytesOf(m.window) + bytesOf(m.probation) + bytesOf(m.protected)
}

func (m *model) windowLimit() int64    { return m.capacity / windowShare }
func (m *model) protectedLimit() int64 { return (m.capacity - m.windowLimit()) / 10 * 8 }

func (m *model) admits(candidate, resident *modelObject) bool {
	c := m.sketch.estimate(hashInt(candidate.key))
	r := m.sketch.estimate(hashInt(resident.key))
	if c == sketchMaxFrequency && r == sketchMaxFrequency {
		return resident.victimChecks >= staleVictimChecks
	}
	return c > r
}

func (m *model) get(key int) {
	m.sketch.increment(hashInt(key), sketchSampleFactor*int64(len(m.objects)))
	if o := m.objects[key]; o != nil {
		o.freq = min(o.freq+1, maxFreq)
		o.victimChecks = 0
	}
}

func (m *model) set(key int, size int64) {
	if size > m.capacity || m.objects[key] != nil {
		return
	}
	o := &modelObject{key: key, size: size}
	m.objects[key] = o
	m.window = append(m.window, o)
	m.maintain()
}

func popFront(q *[]*modelObject) *modelObject {
	o := (*q)[0]
	*q = (*q)[1:]
	return o
}

func without(q []*modelObject, o *modelObject) []*modelObject {
	for i, x := range q {
		if x == o {
			return append(q[:i:i], q[i+1:]...)
		}
	}
	return q
}

func (m *model) mainLimit() int64 { return m.capacity - m.windowLimit() }

// maintain brings the window within its share, moving its oldest object to probation while main
// has room for it and otherwise making it compete, then evicts while the cache is over capacity.
func (m *model) maintain() {
	for bytesOf(m.window) > m.windowLimit() {
		h := m.window[0]
		if bytesOf(m.probation)+bytesOf(m.protected)+h.size <= m.mainLimit() {
			popFront(&m.window)
			h.freq = 0
			m.probation = append(m.probation, h)
			continue
		}
		m.compete()
	}
	m.evictTo(m.capacity)
}

// evictTo evicts while the cache holds more than target bytes.
func (m *model) evictTo(target int64) {
	for m.used() > target && m.evict(m.used()-target) {
	}
}

// compete makes the window's oldest object compete with main's victim. It reports whether
// an object was evicted.
func (m *model) compete() bool {
	v, q := m.mainVictim()
	cand := popFront(&m.window)
	if v == nil || m.admits(cand, v) {
		cand.freq = 0
		m.probation = append(m.probation, cand)
		if v == nil {
			return false
		}
		*q = without(*q, v)
		delete(m.objects, v.key)
		return true
	}
	delete(m.objects, cand.key)
	return true
}

// mainVictim returns main's victim, keeping protected within its share on the way.
func (m *model) mainVictim() (*modelObject, *[]*modelObject) {
	for {
		if bytesOf(m.protected) > m.protectedLimit() && len(m.protected) > 0 {
			o := popFront(&m.protected)
			o.victimChecks = 0
			if o.freq > 0 {
				o.freq--
				m.protected = append(m.protected, o)
			} else {
				m.probation = append(m.probation, o)
			}
			continue
		}
		if len(m.probation) > 0 {
			o := m.probation[0]
			if o.freq > 0 {
				popFront(&m.probation)
				o.freq = 0
				m.protected = append(m.protected, o)
				continue
			}
			o.victimChecks++
			return o, &m.probation
		}
		if len(m.protected) > 0 {
			o := m.protected[0]
			if o.freq > 0 {
				popFront(&m.protected)
				o.freq--
				m.protected = append(m.protected, o)
				continue
			}
			o.victimChecks++
			return o, &m.protected
		}
		return nil, nil
	}
}

// evict evicts one object to free need bytes, and reports false when the cache is empty.
func (m *model) evict(need int64) bool {
	for {
		mainEmpty := len(m.probation) == 0 && len(m.protected) == 0
		if len(m.window) == 0 && mainEmpty {
			return false
		}
		if len(m.window) > 0 && (mainEmpty || bytesOf(m.window)+need > m.windowLimit()) {
			if m.compete() {
				return true
			}
			continue
		}
		v, q := m.mainVictim()
		*q = without(*q, v)
		delete(m.objects, v.key)
		return true
	}
}

// replace changes the size of a cached object, moving it to the back of its queue; a size over
// the capacity deletes the object.
func (m *model) replace(key int, size int64) bool {
	if size > m.capacity {
		m.delete(key)
		return false
	}
	o := m.objects[key]
	if o == nil {
		return false
	}
	for _, q := range []*[]*modelObject{&m.window, &m.probation, &m.protected} {
		if n := without(*q, o); len(n) != len(*q) {
			*q = append(n, o)
			break
		}
	}
	o.size = size
	o.victimChecks = 0
	m.maintain()
	return true
}

func (m *model) delete(key int) {
	o := m.objects[key]
	if o == nil {
		return
	}
	delete(m.objects, key)
	for _, q := range []*[]*modelObject{&m.window, &m.probation, &m.protected} {
		*q = without(*q, o)
	}
}

func TestModelReplaceRestartsVictimChecks(t *testing.T) {
	const capacity, size = 4 << 10, 3 << 10
	const resident, challenger = 1, 2
	c := newIntCache(capacity, hashInt)
	m := newModel(capacity)

	// Warm both frequencies on misses, before either key has a queue position.
	for _, key := range []int{resident, challenger} {
		for range sketchMaxFrequency {
			_, _, hit, err := c.Get(key, nil)
			require.NoError(t, err)
			require.False(t, hit)
			m.get(key)
		}
	}
	set := func(key int) {
		c.Set(key, intValue(key), size)
		m.set(key, size)
	}
	set(resident)
	for range staleVictimChecks - 1 {
		set(challenger)
	}
	require.True(t, c.Replace(resident, intValue(resident), size))
	require.True(t, m.replace(resident, size))

	for range staleVictimChecks - 1 {
		set(challenger)
	}
	require.True(t, c.Contains(resident))
	require.False(t, c.Contains(challenger))
	require.Contains(t, m.objects, resident)
	require.NotContains(t, m.objects, challenger)
	set(challenger)
	require.False(t, c.Contains(resident))
	require.True(t, c.Contains(challenger))
	require.NotContains(t, m.objects, resident)
	require.Contains(t, m.objects, challenger)
}

// Used sequentially, the cache keeps the keys, and fills its queues, as the model does: the
// sharded, concurrent queues and the competition across shards are the plain policy.
func TestMatchesModel(t *testing.T) {
	for _, capacity := range []int64{1, 1000, 20 << 10, 64 << 10} {
		t.Run(fmt.Sprintf("capacity=%d", capacity), func(t *testing.T) {
			t.Parallel()
			var misuse atomic.Int32
			c := newCache(capacity)
			m := newModel(capacity)
			r := rand.New(rand.NewSource(capacity + 7))
			for i := 0; i < 20000; i++ {
				k := r.Intn(400)
				op := r.Intn(20)
				switch {
				case op < 7:
					if v, _, ok, _ := c.Get(k, nil); ok {
						v.Release()
					}
					m.get(k)
				case op == 7:
					c.Delete(k)
					m.delete(k)
				case op == 8:
					size := int64(1 + r.Intn(int(min(capacity, 300))))
					require.Equal(t, m.replace(k, size), c.Replace(k, newValue(k, &misuse), size), "capacity %d, op %d", capacity, i)
				case op < 12:
					// As MemCache does: make room for the value before setting it.
					size := int64(1 + r.Intn(int(min(capacity, 300))))
					if !c.Contains(k) {
						c.EvictTo(context.Background(), capacity-size)
						m.evictTo(capacity - size)
					}
					c.Set(k, newValue(k, &misuse), size)
					m.set(k, size)
				default:
					size := int64(1 + r.Intn(int(min(capacity, 300))))
					c.Set(k, newValue(k, &misuse), size)
					m.set(k, size)
				}
				require.Equal(t, m.used(), c.Used(), "capacity %d, op %d", capacity, i)
				require.Equal(t, bytesOf(m.window), c.windowBytes.Load(), "capacity %d, op %d", capacity, i)
				require.Equal(t, bytesOf(m.probation), c.probationBytes.Load(), "capacity %d, op %d", capacity, i)
				require.Equal(t, bytesOf(m.protected), c.protectedBytes.Load(), "capacity %d, op %d", capacity, i)
				require.Equal(t, m.objects[k] != nil, c.Contains(k), "capacity %d, op %d, key %d", capacity, i, k)

				// Get cannot change resident membership. Keep the complete set
				// verification for mutations only; all other invariants above still
				// run after every operation.
				if op < 7 {
					continue
				}

				// This test is sequential within each capacity. Check the complete
				// resident set after each mutation without locking for every absent key.
				residents := 0
				for shard := range c.index {
					ix := &c.index[shard]
					for key, entry := range ix.residents {
						hash := c.opts.Hash(key)
						if entry == nil || m.objects[key] == nil || c.indexOf(hash) != ix || ix.lookup(hash, key) != entry {
							t.Fatalf("capacity %d, op %d: unexpected key %d in shard %d", capacity, i, key, shard)
						}
						residents++
					}
				}
				require.Equal(t, len(m.objects), residents, "capacity %d, op %d: resident count", capacity, i)
			}
			require.Zero(t, misuse.Load())
		})
	}
}
