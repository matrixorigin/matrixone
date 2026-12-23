// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package runtimefilter

import (
	"context"
	"math/rand/v2"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/stretchr/testify/require"
)

// bitmapDomain is a finished join-build domain and the hash tables, one per
// source, that its keys are also in.
type bitmapDomain struct {
	*LocalDomain
	mp     *mpool.MPool
	bloom  *bloomfilter.BlockedFilter
	tables []*message.JoinMap
	rows   []int64
	keys   map[int64]bool
}

// newBitmapDomain gives each source one batch of keys; every fifth is NULL if
// nulls is set. Every table has one reference, which the test releases.
func newBitmapDomain(t *testing.T, sources [][]int64, nulls bool) *bitmapDomain {
	t.Helper()
	proc, _ := localDomainTestProcess(t, 64<<20)
	total := 0
	for _, keys := range sources {
		total += len(keys)
	}
	d, _ := NewLocalDomain(types.T_int64, int64(max(total, 1)), len(sources), 8, 1e9)
	require.NotNil(t, d)
	d.PlanBitmap()
	d.ForceFillForTest(true)
	t.Cleanup(d.Close)
	require.NoError(t, d.PrepareProbe(proc))
	b := &bitmapDomain{LocalDomain: d, mp: proc.Mp(), keys: map[int64]bool{}}
	for i, keys := range sources {
		source, err := d.Begin(proc, i, len(sources))
		require.NoError(t, err)
		if len(keys) == 0 {
			source.Complete(false)
			d.OfferTable(nil, 0, 0)
			continue
		}
		vec := vector.NewVec(types.T_int64.ToType(), b.mp)
		for j, k := range keys {
			null := nulls && j%5 == 0
			require.NoError(t, vector.AppendFixed(vec, k, null, b.mp))
			if !null {
				b.keys[k] = true
			}
		}
		require.NoError(t, source.AddVector(proc.Ctx, vec, len(keys)))
		source.Complete(false)
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vec
		bat.SetRowCount(len(keys))
		table := message.NewJoinMap(message.GroupSels{}, nil, nil, nil, []*batch.Batch{bat}, b.mp)
		table.IncRef(1)
		b.tables = append(b.tables, table)
		b.rows = append(b.rows, int64(len(keys)))
	}
	bloom, _, err := d.Wait(proc.Ctx)
	require.NoError(t, err)
	require.NotNil(t, bloom)
	b.bloom = bloom
	return b
}

func (b *bitmapDomain) offer() {
	for i, table := range b.tables {
		b.OfferTable(table, 0, b.rows[i])
	}
}

func (b *bitmapDomain) free() {
	for _, table := range b.tables {
		table.Free()
	}
}

func setLocalDomainTestHook(t *testing.T, hook func(string)) {
	localDomainTestHook = hook
	t.Cleanup(func() { localDomainTestHook = nil })
}

func sequence(from, n int64) []int64 {
	keys := make([]int64, n)
	for i := range keys {
		keys[i] = from + int64(i)
	}
	return keys
}

// check tests a batch around the keys and compares it with the key set. A
// bloom filter may pass an absent key, a bitmap may not.
func (b *bitmapDomain) check(t testing.TB, p *LocalDomainProbe, vec *vector.Vector, mask []uint8) (filtered bool) {
	before := p.Stats().Rows
	ok, err := p.Test(context.Background(), vec, mask)
	if err != nil {
		t.Error(err)
		return false
	}
	if !ok {
		return false
	}
	exact := p.Stats().Rows > before
	for i, k := range vector.MustFixedColNoTypeCheck[int64](vec) {
		member := b.keys[k] && !vec.IsNull(uint64(i))
		if member && mask[i] == 0 || exact && !member && mask[i] != 0 {
			t.Errorf("key %d: member %v, mask %d, bitmap %v", k, member, mask[i], exact)
			return true
		}
	}
	return true
}

func TestLocalDomainBitmapReplacesBloom(t *testing.T) {
	for _, tc := range []struct {
		name    string
		sources [][]int64
		nulls   bool
	}{
		{name: "one source", sources: [][]int64{sequence(1000, 2000)}},
		{name: "duplicates and NULLs", sources: [][]int64{append(sequence(1000, 2000), sequence(1500, 1000)...)}, nulls: true},
		{name: "several sources, one empty", sources: [][]int64{sequence(1, 500), nil, sequence(4000, 500), {9000}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newBitmapDomain(t, tc.sources, tc.nulls)
			b.offer()
			b.AddProbeRows(1 << 20)
			vec := testutil.MakeInt64Vector(append(sequence(-100, 8000), sequence(1<<40, 192)...), []uint64{1200, 1300}, b.mp)
			t.Cleanup(func() { vec.Free(b.mp) })
			p, late := b.NewProbe(b.bloom), (*LocalDomainProbe)(nil)
			mask := make([]uint8, vec.Length())
			for range 4 {
				require.True(t, b.check(t, p, vec, mask))
			}
			s := p.Stats()
			require.EqualValues(t, 1, s.Fills)
			require.Equal(t, LocalDomainFillDone, s.Reason)
			require.Positive(t, s.Rows)
			require.Positive(t, s.Bytes)
			require.LessOrEqual(t, s.Bytes, int64(len(b.bloom.Storage())))
			b.free() // the bitmap needs the tables no more
			late = b.NewProbe(b.bloom)
			require.True(t, b.check(t, late, vec, mask))
			require.EqualValues(t, vec.Length(), late.Stats().Rows, "a late worker tests the bitmap")
		})
	}
}

func TestLocalDomainBitmapDeclines(t *testing.T) {
	keys := sequence(1000, 2000)
	for _, tc := range []struct {
		name   string
		keys   []int64
		change func(*bitmapDomain)
		fills  int64
		reason LocalDomainFillReason
	}{
		{name: "too few rows to come", keys: keys, change: func(b *bitmapDomain) { b.offer(); b.AddProbeRows(12 * 2000) }}, // 4 before the fill and 8 after it
		{name: "mostly NULL keys", keys: keys, change: func(b *bitmapDomain) {
			// The fill would read 30 rows per key.
			b.OfferTable(b.tables[0], 0, 60000)
			b.AddProbeRows(1 << 20)
		}},
		{name: "the fill does not pay", keys: keys, fills: 1, reason: LocalDomainFillTooDear,
			change: func(b *bitmapDomain) { b.offer(); b.AddProbeRows(1 << 20); b.ForceFillForTest(false) }},
		{name: "a table is not published yet", keys: keys, change: func(b *bitmapDomain) { b.AddProbeRows(1 << 20) }},
		{name: "a source has no table", keys: keys, change: func(b *bitmapDomain) { b.DeclineBitmap(); b.AddProbeRows(1 << 20) }},
		{name: "table freed", keys: keys, fills: 1, reason: LocalDomainFillTableGone,
			change: func(b *bitmapDomain) { b.offer(); b.AddProbeRows(1 << 20); b.tables[0].Free(); b.tables = nil }},
		{name: "wrong column", keys: keys, fills: 1, reason: LocalDomainFillKeyMismatch,
			change: func(b *bitmapDomain) { b.OfferTable(b.tables[0], 1, 2000); b.AddProbeRows(1 << 20) }},
		{name: "key missing in the table", keys: keys, fills: 1, reason: LocalDomainFillKeyMismatch,
			change: func(b *bitmapDomain) {
				b.offer()
				b.AddProbeRows(1 << 20)
				b.tables[0].GetBatches()[0].Vecs[0].SetLength(1999)
			}},
		{name: "wide range", keys: append(sequence(1000, 1999), 1<<30), fills: 1, reason: LocalDomainFillWideRange,
			change: func(b *bitmapDomain) { b.offer(); b.AddProbeRows(1 << 20) }},
		{name: "negative key", keys: append(sequence(0, 1999), -1), fills: 1, reason: LocalDomainFillWideRange,
			change: func(b *bitmapDomain) { b.offer(); b.AddProbeRows(1 << 20) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newBitmapDomain(t, [][]int64{tc.keys}, false)
			tc.change(b)
			vec := testutil.MakeInt64Vector(sequence(0, 8192), nil, b.mp)
			t.Cleanup(func() { vec.Free(b.mp) })
			p, mask := b.NewProbe(b.bloom), make([]uint8, 8192)
			for range 5 {
				require.True(t, b.check(t, p, vec, mask), "main's filter stays in use")
			}
			s := p.Stats()
			require.Zero(t, s.Rows)
			require.Equal(t, tc.fills, s.Fills)
			require.Equal(t, tc.reason, s.Reason)
			b.free() // blocks if the fill kept a loan
		})
	}
}

// The filling worker writes only after a worker that was inside its test when
// the fill was announced has left it.
func TestLocalDomainFillWaitsForARunningTest(t *testing.T) {
	b := newBitmapDomain(t, [][]int64{sequence(1000, 2000)}, false)
	b.offer()
	b.AddProbeRows(1 << 20)
	vec := testutil.MakeInt64Vector(sequence(0, 8192), nil, b.mp)
	t.Cleanup(func() { vec.Free(b.mp) })
	inside, release, announced := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var tests atomic.Int32
	var overwritten atomic.Bool
	setLocalDomainTestHook(t, func(step string) {
		switch step {
		case "test":
			if tests.Add(1) == 1 {
				close(inside)
				<-release
				if overwritten.Load() {
					t.Error("the filter was overwritten during a test")
				}
			}
		case "announced":
			close(announced)
		case "overwrite":
			overwritten.Store(true)
		}
	})
	held, filler, waiting := b.NewProbe(b.bloom), b.NewProbe(b.bloom), b.NewProbe(b.bloom)
	var wg sync.WaitGroup
	wg.Go(func() { b.check(t, held, vec, make([]uint8, 8192)) })
	<-inside
	wg.Go(func() { b.check(t, filler, vec, make([]uint8, 8192)) })
	<-announced
	wg.Go(func() { b.check(t, waiting, vec, make([]uint8, 8192)) })
	time.Sleep(20 * time.Millisecond)
	require.False(t, overwritten.Load())
	close(release)
	wg.Wait()
	require.True(t, overwritten.Load())
	require.EqualValues(t, 8192, waiting.Stats().Rows, "who waited tests the bitmap")
}

func TestLocalDomainFillCanceledOrPanics(t *testing.T) {
	for _, step := range []string{"range", "announced", "overwrite"} {
		for _, panics := range []bool{false, true} {
			name := step + " canceled"
			if panics {
				name = step + " panics"
			}
			t.Run(name, func(t *testing.T) {
				b := newBitmapDomain(t, [][]int64{sequence(1000, 2000)}, false)
				b.offer()
				b.AddProbeRows(1 << 20)
				vec := testutil.MakeInt64Vector(sequence(0, 8192), nil, b.mp)
				t.Cleanup(func() { vec.Free(b.mp) })
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				setLocalDomainTestHook(t, func(s string) {
					if s != step {
						return
					}
					if panics {
						panic("fill")
					}
					cancel()
				})
				p, other := b.NewProbe(b.bloom), b.NewProbe(b.bloom)
				mask := make([]uint8, 8192)
				func() {
					defer func() { require.Equal(t, panics, recover() != nil) }()
					_, _ = p.Test(ctx, vec, mask)
				}()
				require.False(t, p.busy.Load())
				freed := make(chan struct{})
				go func() { b.free(); close(freed) }()
				select {
				case <-freed:
				case <-time.After(10 * time.Second):
					t.Fatal("the fill kept the table")
				}
				// Before the first write the bloom filter is intact, after it
				// there is none: rows pass, none is lost.
				require.Equal(t, step != "overwrite", b.check(t, other, vec, mask))
				require.Zero(t, other.Stats().Rows)
			})
		}
	}
}

func TestLocalDomainWaitForFillEndsOnCancel(t *testing.T) {
	b := newBitmapDomain(t, [][]int64{sequence(1000, 2000)}, false)
	b.bitmap.state.Store(localDomainFilling)
	vec := testutil.MakeInt64Vector([]int64{1}, nil, b.mp)
	t.Cleanup(func() { vec.Free(b.mp) })
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(10*time.Millisecond, cancel)
	_, err := b.NewProbe(b.bloom).Test(ctx, vec, make([]uint8, 1))
	require.ErrorIs(t, err, context.Canceled)
	b.free()
}

// A fill that waits for a running test ends on cancel, and so does the join
// worker that frees the table meanwhile.
func TestLocalDomainFillReturnsTheTableOnCancel(t *testing.T) {
	b := newBitmapDomain(t, [][]int64{sequence(1000, 2000)}, false)
	b.offer()
	b.AddProbeRows(1 << 20)
	vec := testutil.MakeInt64Vector(sequence(0, 8192), nil, b.mp)
	t.Cleanup(func() { vec.Free(b.mp) })
	announced := make(chan struct{})
	setLocalDomainTestHook(t, func(step string) {
		if step == "announced" {
			close(announced)
		}
	})
	stuck, p := b.NewProbe(b.bloom), b.NewProbe(b.bloom)
	stuck.busy.Store(true)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { _, _ = p.Test(ctx, vec, make([]uint8, 8192)) })
	<-announced
	freed := make(chan struct{})
	go func() { b.free(); close(freed) }()
	select {
	case <-freed:
		t.Fatal("the table was freed during the fill")
	case <-time.After(20 * time.Millisecond):
	}
	cancel()
	wg.Wait()
	<-freed
	require.Equal(t, LocalDomainFillCanceled, p.Stats().Reason)
}

// Many short scans with a fill, whose tables are freed and which are canceled
// at random times. Run it with -race.
func TestLocalDomainFillConcurrent(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 35462))
	filled := 0
	for round := range 300 {
		workers := []int{1, 2, 8}[round%3]
		sources := make([][]int64, 1+rng.IntN(4))
		for i := range sources {
			for range rng.IntN(400) {
				sources[i] = append(sources[i], 100+rng.Int64N(3000))
			}
		}
		sources[0] = append(sources[0], 100, 3000)
		b := newBitmapDomain(t, sources, rng.IntN(2) == 0)
		b.AddProbeRows(1 << 20)
		vec := testutil.MakeInt64Vector(sequence(-50, 4096), []uint64{200, 300}, b.mp)
		ctx, cancel := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		probes := make([]*LocalDomainProbe, workers)
		cancelAfter := time.Duration(-1)
		if round%4 == 3 {
			cancelAfter = time.Duration(rng.IntN(300)) * time.Microsecond
		}
		for i := range probes {
			wg.Go(func() {
				p := b.NewProbe(b.bloom)
				probes[i] = p
				mask := make([]uint8, vec.Length())
				for range 12 {
					if ctx.Err() != nil {
						return
					}
					if cancelAfter < 0 {
						b.check(t, p, vec, mask)
					} else if _, err := p.Test(ctx, vec, mask); err != nil {
						return
					}
				}
			})
		}
		wg.Go(b.offer)
		if cancelAfter >= 0 {
			wg.Go(func() { time.Sleep(cancelAfter); cancel() })
		}
		if round%5 == 4 { // the join ends early
			time.Sleep(time.Duration(rng.IntN(200)) * time.Microsecond)
			b.free()
			wg.Wait()
		} else {
			wg.Wait()
			b.free()
		}
		fills, rows := int64(0), false
		for _, p := range probes {
			fills += p.Stats().Fills
			if p.Stats().Rows > 0 {
				rows = true
			}
		}
		if rows {
			filled++
		}
		require.LessOrEqual(t, fills, int64(1))
		cancel()
		vec.Free(b.mp)
		b.Close()
	}
	require.Greater(t, filled, 100, "most scans must reach the bitmap")
}

func BenchmarkLocalDomainProbeBusyFlag(b *testing.B) {
	mp := mpool.MustNewZero()
	bloom, ok := bloomfilter.NewBlockedFilter(1 << 20)
	require.True(b, ok)
	defer bloom.Free()
	vec := testutil.MakeInt64Vector(sequence(0, 8192), nil, mp)
	defer vec.Free(mp)
	for _, planned := range []bool{false, true} {
		name := "bloom"
		if planned {
			name = "planned"
		}
		b.Run(name, func(b *testing.B) {
			d := &LocalDomain{}
			if planned {
				d.PlanBitmap()
			}
			b.RunParallel(func(pb *testing.PB) {
				p, mask := d.NewProbe(bloom), make([]uint8, 8192)
				for pb.Next() {
					_, _ = p.Test(context.Background(), vec, mask)
				}
			})
		})
	}
}

// The per-worker state fits the 256 bytes that a domain reserves for it beside
// the mask and the row list: table_scan checks its own part.
func TestLocalDomainProbeSize(t *testing.T) {
	require.EqualValues(t, 64, reflect.TypeFor[LocalDomainProbe]().Size())
}

func TestLocalDomainFillPays(t *testing.T) {
	const rows = 1 << 20
	for _, test := range []struct {
		name      string
		bloomTime time.Duration // per 1000 rows
		rangeTime time.Duration
		workers   int
		pays      bool
	}{
		{name: "scattered keys", bloomTime: 1100, rangeTime: 20 * time.Microsecond, workers: 8, pays: true},
		{name: "runs of equal keys", bloomTime: 600, rangeTime: 20 * time.Microsecond, workers: 8},
		{name: "faster than a bitmap", bloomTime: 300, rangeTime: 0, workers: 1},
		{name: "many build rows", bloomTime: 1100, rangeTime: 50 * time.Microsecond, workers: 8},
		{name: "the same with one worker", bloomTime: 1100, rangeTime: 50 * time.Microsecond, workers: 1, pays: true},
		{name: "never timed", rangeTime: 1, workers: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			b := localDomainBitmap{workers: test.workers}
			b.listed.Store(rows)
			if test.bloomTime > 0 {
				b.addBloomTime(test.bloomTime, 1000)
				b.addBloomTime(time.Millisecond, 1000) // descheduled
			}
			require.Equal(t, test.pays, b.fillPays(test.rangeTime))
		})
	}
}

// One slow batch is not enough to start a fill.
func TestLocalDomainFillNeedsTimedBatches(t *testing.T) {
	b := newBitmapDomain(t, [][]int64{sequence(1000, 2000)}, false)
	b.bitmap.forced = nil
	b.offer()
	b.AddProbeRows(1 << 20)
	p := b.NewProbe(b.bloom)
	for range localDomainTimedBatches {
		require.False(t, p.fillDue(8192))
		b.bitmap.addBloomTime(time.Millisecond, 8192)
	}
	require.True(t, p.fillDue(8192))
	require.False(t, p.fillDue(8192), "only one fill")
	b.free()
}

// A worker that loses its CPU in a test holds up nobody for long: the fill
// gives up before its first write, and the bloom filter stays.
func TestLocalDomainFillGivesUpOnAStuckTest(t *testing.T) {
	b := newBitmapDomain(t, [][]int64{sequence(1000, 2000)}, false)
	b.bitmap.testWait = time.Millisecond
	b.offer()
	b.AddProbeRows(1 << 20)
	vec := testutil.MakeInt64Vector(sequence(0, 8192), nil, b.mp)
	t.Cleanup(func() { vec.Free(b.mp) })
	inside, release := make(chan struct{}), make(chan struct{})
	var tests atomic.Int32
	setLocalDomainTestHook(t, func(step string) {
		if step == "test" && tests.Add(1) == 1 {
			close(inside)
			<-release
		}
	})
	held, filler := b.NewProbe(b.bloom), b.NewProbe(b.bloom)
	var wg sync.WaitGroup
	wg.Go(func() { b.check(t, held, vec, make([]uint8, 8192)) })
	<-inside
	for range 2 { // returns although the other test still runs
		require.True(t, b.check(t, filler, vec, make([]uint8, 8192)))
	}
	require.Equal(t, LocalDomainFillTestRunning, filler.Stats().Reason)
	require.Equal(t, localDomainBloomOnly, b.bitmap.state.Load())
	close(release)
	wg.Wait()
	b.free()
}
