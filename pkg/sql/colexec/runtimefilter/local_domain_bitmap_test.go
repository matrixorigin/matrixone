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
	"fmt"
	"math/rand/v2"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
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

// manyRows are enough rows to come for any fill of these tests to pay.
const manyRows = 1 << 28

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

// testBatch tests vec as if every batch before it was a full block.
func testBatch(ctx context.Context, p *LocalDomainProbe, vec *vector.Vector, mask []uint8) LocalDomainTestResult {
	return p.Test(ctx, vec, mask, (int64(p.batches)+1)*LocalDomainBatchRows, nil)
}

// check tests a batch around the keys and compares it with the key set. A
// bloom filter may pass an absent key, a bitmap may not.
func (b *bitmapDomain) check(t testing.TB, p *LocalDomainProbe, vec *vector.Vector, mask []uint8) (filtered bool) {
	before := p.Stats().Rows
	if testBatch(context.Background(), p, vec, mask) != LocalDomainTested {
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
			b.AddProbeRows(manyRows)
			vec := testutil.MakeInt64Vector(append(sequence(-100, 8000), sequence(1<<40, 192)...), []uint64{1200, 1300}, b.mp)
			t.Cleanup(func() { vec.Free(b.mp) })
			p, late := b.NewProbe(b.bloom), (*LocalDomainProbe)(nil)
			mask := make([]uint8, vec.Length())
			require.False(t, p.TestSelected(vec, []int64{1}, mask), "trial")
			for range localDomainDecideBatches + 1 {
				require.True(t, b.check(t, p, vec, mask))
			}
			s := p.Stats()
			require.EqualValues(t, 1, s.Decided)
			require.EqualValues(t, 1, s.ReadyBatch)
			require.Equal(t, LocalDomainFillDone, s.Reason)
			require.Positive(t, s.Rows)
			require.Positive(t, s.Bytes)
			require.False(t, p.TestSelected(vec, []int64{1}, mask), "bitmap owns the bloom storage")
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
	many := func(b *bitmapDomain) { b.offer(); b.AddProbeRows(manyRows) }
	for _, tc := range []struct {
		name    string
		keys    []int64
		probe   []int64
		change  func(*bitmapDomain)
		decided int64
		reason  LocalDomainFillReason
	}{
		{name: "few rows to come", keys: keys, decided: 1, reason: LocalDomainFillTooDear,
			change: func(b *bitmapDomain) { b.offer(); b.AddProbeRows(1 << 16) }},
		{name: "mostly NULL keys", keys: keys, decided: 1, reason: LocalDomainFillTooDear, change: func(b *bitmapDomain) {
			b.OfferTable(b.tables[0], 0, manyRows/8)
			b.AddProbeRows(manyRows)
		}},
		{name: "few rows reach the filter", keys: keys, probe: sequence(0, 16), decided: 1, reason: LocalDomainFillTooDear,
			change: func(b *bitmapDomain) { b.offer(); b.AddProbeRows(1 << 24) }},
		{name: "runs of equal probe keys", keys: keys, probe: repeated(0, 8192, 4), decided: 1, reason: LocalDomainFillRuns, change: many},
		{name: "a table is not published in time", keys: keys, decided: 1, reason: LocalDomainFillTrialOver,
			change: func(b *bitmapDomain) { b.AddProbeRows(manyRows) }},
		{name: "a source has no table", keys: keys, change: func(b *bitmapDomain) { b.DeclineBitmap(); b.AddProbeRows(manyRows) }},
		{name: "table freed", keys: keys, decided: 1, reason: LocalDomainFillTableGone,
			change: func(b *bitmapDomain) { many(b); b.tables[0].Free(); b.tables = nil }},
		{name: "wrong column", keys: keys, decided: 1, reason: LocalDomainFillKeyMismatch,
			change: func(b *bitmapDomain) { b.OfferTable(b.tables[0], 1, 2000); b.AddProbeRows(manyRows) }},
		{name: "key missing in the table", keys: keys, decided: 1, reason: LocalDomainFillKeyMismatch,
			change: func(b *bitmapDomain) { many(b); b.tables[0].GetBatches()[0].Vecs[0].SetLength(1999) }},
		{name: "wide range", keys: append(sequence(1000, 1999), 1<<30), decided: 1, reason: LocalDomainFillWideRange, change: many},
		{name: "negative key", keys: append(sequence(0, 1999), -1), decided: 1, reason: LocalDomainFillWideRange, change: many},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newBitmapDomain(t, [][]int64{tc.keys}, false)
			tc.change(b)
			if tc.probe == nil {
				tc.probe = sequence(0, 8192)
			}
			vec := testutil.MakeInt64Vector(tc.probe, nil, b.mp)
			t.Cleanup(func() { vec.Free(b.mp) })
			p, mask := b.NewProbe(b.bloom), make([]uint8, 8192)
			for range localDomainTrialBatches + 1 {
				require.True(t, b.check(t, p, vec, mask), "main's filter stays in use")
			}
			require.True(t, p.bloomForGood, "the trial is over")
			s := p.Stats()
			require.Zero(t, s.Rows)
			require.Equal(t, tc.decided, s.Decided)
			require.Equal(t, tc.reason, s.Reason)
			b.free() // blocks if the fill kept a loan
		})
	}
}

// repeated returns n keys from from on, each of them times times.
func repeated(from, n, times int64) []int64 {
	keys := make([]int64, n)
	for i := range keys {
		keys[i] = from + int64(i)/times
	}
	return keys
}

// The trial ends for every worker when one of them has had its batches, even
// while the worker that decides reads the build rows.
func TestLocalDomainTrialEndsDuringADecision(t *testing.T) {
	b := newBitmapDomain(t, [][]int64{sequence(1000, 2000)}, false)
	b.offer()
	b.AddProbeRows(manyRows)
	vec := testutil.MakeInt64Vector(sequence(0, 8192), nil, b.mp)
	t.Cleanup(func() { vec.Free(b.mp) })
	reading, release := make(chan struct{}), make(chan struct{})
	setLocalDomainTestHook(t, func(step string) {
		switch step {
		case "range":
			close(reading)
			<-release
		case "announced":
			t.Error("announced after the trial")
		}
	})
	filler, other := b.NewProbe(b.bloom), b.NewProbe(b.bloom)
	var wg sync.WaitGroup
	wg.Go(func() {
		for range localDomainDecideBatches + 1 {
			b.check(t, filler, vec, make([]uint8, 8192))
		}
	})
	<-reading
	mask := make([]uint8, 8192)
	for range localDomainTrialBatches + 1 {
		require.True(t, b.check(t, other, vec, mask))
	}
	require.True(t, other.bloomForGood)
	require.EqualValues(t, localDomainTrialBatches, other.batches)
	close(release)
	wg.Wait()
	require.Equal(t, LocalDomainFillTrialOver, filler.Stats().Reason)
	require.True(t, filler.bloomForGood)
	b.free()
}

// One odd block does not decide for the scan.
func TestLocalDomainDecidesAfterEnoughRows(t *testing.T) {
	b := newBitmapDomain(t, [][]int64{sequence(1000, 2000)}, false)
	b.offer()
	b.AddProbeRows(manyRows)
	vec := testutil.MakeInt64Vector(sequence(0, 100), nil, b.mp)
	t.Cleanup(func() { vec.Free(b.mp) })
	p, mask := b.NewProbe(b.bloom), make([]uint8, 100)
	read := int64(0)
	for range localDomainDecideBatches * 3 {
		read += 100
		require.Equal(t, LocalDomainTested, p.Test(context.Background(), vec, mask, read, nil))
	}
	require.Zero(t, p.Stats().Decided)
	p.Test(context.Background(), vec, mask, localDomainDecideRows, nil)
	require.Zero(t, p.Stats().Decided, "a scan that now stops testing must not have filled")
	require.Equal(t, localDomainTrial, b.bitmap.state.Load())
	p.Test(context.Background(), vec, mask, localDomainDecideRows+100, nil)
	require.EqualValues(t, 1, p.Stats().Decided)
	b.free()
}

func TestLocalDomainFillPays(t *testing.T) {
	const m = 1_000_000
	for _, test := range []struct {
		name         string
		toRead, rows int64
		tested       float64
		workers      int
		pays         bool
	}{
		{name: "large scan, small build", toRead: 60 * m, tested: 1, rows: 100_000, workers: 18, pays: true},
		{name: "one row in 500 reaches the filter", toRead: 60 * m, tested: .002, rows: 100_000, workers: 18},
		{name: "large build", toRead: 60 * m, tested: 1, rows: 10 * m, workers: 18},
		{name: "medium build, many workers", toRead: 60 * m, tested: 1, rows: m, workers: 18},
		{name: "medium build, one worker", toRead: 60 * m, tested: 1, rows: m, workers: 1, pays: true},
		{name: "nothing to come", toRead: -5, tested: 1, rows: 1, workers: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.pays, localDomainFillPays(test.toRead, test.tested, 500, test.rows, test.workers))
		})
	}
}

type idleRecorder struct{ waits int }

func (r *idleRecorder) WaitStop(time.Time) { r.waits++ }

// A worker that meets a fill sleeps until it ends, however long the writer has
// no CPU, and leaves only when its statement is canceled.
func TestLocalDomainWaitForFill(t *testing.T) {
	b := newBitmapDomain(t, [][]int64{sequence(1000, 2000)}, false)
	b.offer()
	b.AddProbeRows(manyRows)
	vec := testutil.MakeInt64Vector(sequence(0, 8192), nil, b.mp)
	t.Cleanup(func() { vec.Free(b.mp) })
	writing, release := make(chan struct{}), make(chan struct{})
	setLocalDomainTestHook(t, func(step string) {
		if step == "overwrite" { // the writer loses its CPU
			close(writing)
			<-release
		}
	})
	filler, other, canceled := b.NewProbe(b.bloom), b.NewProbe(b.bloom), b.NewProbe(b.bloom)
	var wg sync.WaitGroup
	wg.Go(func() {
		for range localDomainDecideBatches + 1 {
			b.check(t, filler, vec, make([]uint8, 8192))
		}
	})
	<-writing
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	idle := &idleRecorder{}
	mask := make([]uint8, 8192)
	if canceled.TestSelected(vec, []int64{1}, mask) {
		t.Error("read keys from the bloom filter during a fill")
	}
	require.Equal(t, LocalDomainStopped, canceled.Test(ctx, vec, mask, 8192, idle))
	require.Equal(t, 1, idle.waits)
	tested := make(chan bool)
	go func() { tested <- b.check(t, other, vec, mask) }()
	select {
	case <-tested:
		t.Error("tested during the fill")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	require.True(t, <-tested)
	wg.Wait()
	require.EqualValues(t, 8192, other.Stats().Rows)
	b.free()
}

// The filling worker writes only after a worker that was inside its test when
// the fill was announced has left it.
func TestLocalDomainFillWaitsForARunningTest(t *testing.T) {
	b := newBitmapDomain(t, [][]int64{sequence(1000, 2000)}, false)
	b.offer()
	b.AddProbeRows(manyRows)
	vec := testutil.MakeInt64Vector(sequence(0, 8192), nil, b.mp)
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
	held, filler, other := b.NewProbe(b.bloom), b.NewProbe(b.bloom), b.NewProbe(b.bloom)
	var wg sync.WaitGroup
	wg.Go(func() { b.check(t, held, vec, make([]uint8, 8192)) })
	<-inside
	fill := func() {
		for range localDomainDecideBatches + 1 {
			b.check(t, filler, vec, make([]uint8, 8192))
		}
	}
	mask := make([]uint8, 8192)
	wg.Go(fill)
	<-announced
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.Equal(t, LocalDomainStopped, testBatch(ctx, other, vec, mask))
	time.Sleep(5 * time.Millisecond) // the fill has no time limit
	require.False(t, overwritten.Load())
	close(release)
	wg.Wait()
	require.True(t, overwritten.Load())
	require.True(t, b.check(t, other, vec, mask))
	require.EqualValues(t, 8192, other.Stats().Rows)
	b.free()
	vec.Free(b.mp)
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
				b.AddProbeRows(manyRows)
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
					for range localDomainDecideBatches + 1 {
						testBatch(ctx, p, vec, mask)
					}
				}()
				require.False(t, p.busy.Load())
				freed := make(chan struct{})
				go func() { b.free(); close(freed) }()
				select {
				case <-freed:
				case <-time.After(10 * time.Second):
					t.Fatal("the fill kept the table")
				}
				// Before the first write the bloom filter is intact. Then a
				// cancel does not stop the fill, and after a panic every other
				// worker ends the statement.
				overwrite := step == "overwrite"
				if overwrite && panics {
					require.Equal(t, LocalDomainStopped, testBatch(context.Background(), other, vec, mask))
				} else {
					require.True(t, b.check(t, other, vec, mask))
				}
				require.Equal(t, overwrite && !panics, other.Stats().Rows != 0)
			})
		}
	}
}

// A fill that waits for a running test ends on cancel, and so does the join
// worker that frees the table meanwhile.
func TestLocalDomainFillReturnsTheTableOnCancel(t *testing.T) {
	b := newBitmapDomain(t, [][]int64{sequence(1000, 2000)}, false)
	b.offer()
	b.AddProbeRows(manyRows)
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
	wg.Go(func() {
		for range localDomainDecideBatches + 1 {
			testBatch(ctx, p, vec, make([]uint8, 8192))
		}
	})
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
		b.AddProbeRows(manyRows)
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
				for range 20 {
					if ctx.Err() != nil {
						return
					}
					if cancelAfter < 0 {
						b.check(t, p, vec, mask)
					} else {
						testBatch(ctx, p, vec, mask)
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
			fills += p.Stats().Decided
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
	require.Positive(t, filled, "no scan reached the bitmap")
}

// What a trial without a fill costs a scan: each worker tests its batches of a
// scan whose tables are never ready. Compare "planned" with "bloom" per batch
// size; the difference must not grow with the number of batches.
func BenchmarkLocalDomainTrial(b *testing.B) {
	const workers = 8
	mp := mpool.MustNewZero()
	bloom, ok := bloomfilter.NewBlockedFilter(1 << 16)
	require.True(b, ok)
	defer bloom.Free()
	for _, rows := range []int64{16, 64, 8192} {
		vec := testutil.MakeInt64Vector(sequence(0, rows), nil, mp)
		for _, batches := range []int{1 << 10, 1 << 14} {
			for _, planned := range []bool{false, true} {
				name := fmt.Sprintf("rows=%d/batches=%d/bloom", rows, batches)
				if planned {
					name = fmt.Sprintf("rows=%d/batches=%d/planned", rows, batches)
				}
				b.Run(name, func(b *testing.B) {
					for range b.N {
						d := &LocalDomain{bitmap: localDomainBitmap{workers: workers}}
						if planned {
							d.PlanBitmap()
						}
						var wg sync.WaitGroup
						for range workers {
							wg.Go(func() {
								p, mask := d.NewProbe(bloom), make([]uint8, rows)
								for i := range batches {
									p.Test(context.Background(), vec, mask, int64(i)*LocalDomainBatchRows, nil)
								}
							})
						}
						wg.Wait()
					}
				})
			}
		}
		vec.Free(mp)
	}
}

// The constants of localDomainFillPays: a row tested by the bloom filter and by
// the bitmap that would replace it, and a build row read for the range and
// written. Run it with -cpu 1,10. The keys are those of TPC-H dimensions: every
// id up to span exists, build of them are in the filter, probes hit any id.
func BenchmarkLocalDomainFillCosts(b *testing.B) {
	const batches = 256
	mp := mpool.MustNewZero()
	for _, size := range []struct{ span, build int64 }{
		{100_000, 4_000}, {1_000_000, 40_000}, {1_000_000, 80_000}, {1_500_000, 190_000}, {1_500_000, 300_000},
		{15_000_000, 1_200_000}, {15_000_000, 1_900_000}, {15_000_000, 3_000_000},
	} {
		rng := rand.New(rand.NewPCG(1, uint64(size.build)))
		bloom, ok := bloomfilter.NewBlockedFilter(size.build)
		require.True(b, ok)
		var builds []*vector.Vector
		for from := int64(0); from < size.build; from += LocalDomainBatchRows {
			keys := make([]int64, min(LocalDomainBatchRows, size.build-from))
			for i := range keys {
				keys[i] = 1 + rng.Int64N(size.span)
			}
			vec := testutil.MakeInt64Vector(keys, nil, mp)
			require.True(b, bloom.AddVector(vec))
			builds = append(builds, vec)
		}
		probes := make([]*vector.Vector, batches)
		for i := range probes {
			keys := make([]int64, LocalDomainBatchRows)
			for j := range keys {
				keys[j] = 1 + rng.Int64N(size.span)
			}
			probes[i] = testutil.MakeInt64Vector(keys, nil, mp)
		}
		bytes, ok := docfilter.CbitmapBytes(uint64(size.span))
		require.True(b, ok)
		storage := make([]byte, bytes)
		bitmap, err := docfilter.NewCbitmapFilterIn(storage, 1, uint64(size.span))
		require.NoError(b, err)
		name := fmt.Sprintf("span=%d/build=%d/bloomKiB=%d/", size.span, size.build, bloom.Bytes()>>10)
		perRow := func(b *testing.B, rows int64) {
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())*float64(runtime.GOMAXPROCS(0))/float64(int64(b.N)*rows), "cpu-ns/row")
		}
		test := func(run func(*vector.Vector, []uint8) bool) func(*testing.B) {
			return func(b *testing.B) {
				var worker atomic.Int64
				b.RunParallel(func(pb *testing.PB) {
					mask := make([]uint8, LocalDomainBatchRows)
					for i := worker.Add(1) * 37; pb.Next(); i++ {
						run(probes[i%batches], mask)
					}
				})
				perRow(b, LocalDomainBatchRows)
			}
		}
		for _, vec := range builds {
			bitmap.AddFixedVector(vec)
		}
		b.Run(name+"bloom", test(bloom.TestFixedVectorInto))
		b.Run(name+"bitmap", test(bitmap.TestFixedVectorInto))
		b.Run(name+"range", func(b *testing.B) {
			for range b.N {
				for _, vec := range builds {
					docfilter.IntegerKeyRange(vec)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(int64(b.N)*size.build), "ns/buildrow")
		})
		b.Run(name+"write", func(b *testing.B) {
			for range b.N {
				f, _ := docfilter.NewCbitmapFilterIn(storage, 1, uint64(size.span))
				for _, vec := range builds {
					f.AddFixedVector(vec)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(int64(b.N)*size.build), "ns/buildrow")
		})
		bloom.Free()
		for _, vec := range append(builds, probes...) {
			vec.Free(mp)
		}
	}
}

// Several joins filter one scan: each batch is tested by every filter in turn,
// so the filters share the caches, which no filter's own size shows. "one" is a
// bitmap beside bloom filters; the spans marked wide make the bitmaps as large
// as bitmapFits allows. Run it with -cpu 1,10.
func BenchmarkLocalDomainFiltersInTurn(b *testing.B) {
	const batches = 64
	type size struct{ span, build int64 }
	type filter struct {
		bloom  *bloomfilter.BlockedFilter
		bitmap *docfilter.CbitmapFilter
		probes []*vector.Vector
	}
	small, medium, large := size{1_000_000, 80_000}, size{1_500_000, 190_000}, size{15_000_000, 1_900_000}
	for _, test := range []struct {
		name  string
		sizes []size
	}{
		{"small", []size{small, small, small}},
		{"medium", []size{medium, medium, medium}},
		{"large", []size{large, large, large}},
		{"mixed", []size{large, medium, small}},
		{"smallwide", []size{{1_300_000, 80_000}, {1_300_000, 80_000}, {1_300_000, 80_000}}},
		{"largewide", []size{{40_000_000, 1_900_000}, {40_000_000, 1_900_000}, {40_000_000, 1_900_000}}},
	} {
		mp := mpool.MustNewZero()
		rng := rand.New(rand.NewPCG(2, 3))
		filters := make([]filter, len(test.sizes))
		for i, size := range test.sizes {
			f := &filters[i]
			var ok bool
			f.bloom, ok = bloomfilter.NewBlockedFilter(size.build)
			require.True(b, ok)
			bytes, ok := docfilter.CbitmapBytes(uint64(size.span))
			require.True(b, ok)
			var err error
			f.bitmap, err = docfilter.NewCbitmapFilterIn(make([]byte, bytes), 1, uint64(size.span))
			require.NoError(b, err)
			keys := make([]int64, LocalDomainBatchRows)
			random := func() *vector.Vector {
				for j := range keys {
					keys[j] = 1 + rng.Int64N(size.span)
				}
				return testutil.MakeInt64Vector(keys, nil, mp)
			}
			for from := int64(0); from < size.build; from += LocalDomainBatchRows {
				vec := random()
				require.True(b, f.bloom.AddVector(vec))
				f.bitmap.AddFixedVector(vec)
				vec.Free(mp)
			}
			for range batches {
				f.probes = append(f.probes, random())
			}
		}
		for n := 1; n <= len(filters); n++ {
			for _, mode := range []string{"bloom", "one", "bitmap"} {
				b.Run(fmt.Sprintf("%s/filters=%d/%s", test.name, n, mode), func(b *testing.B) {
					var worker atomic.Int64
					b.RunParallel(func(pb *testing.PB) {
						mask := make([]uint8, LocalDomainBatchRows)
						for i := worker.Add(1) * 37; pb.Next(); i++ {
							for j := range filters[:n] {
								f := &filters[j]
								if mode == "bitmap" || mode == "one" && j == 0 {
									f.bitmap.TestFixedVectorInto(f.probes[i%batches], mask)
								} else {
									f.bloom.TestFixedVectorInto(f.probes[i%batches], mask)
								}
							}
						}
					})
					b.ReportMetric(float64(b.Elapsed().Nanoseconds())*float64(runtime.GOMAXPROCS(0))/
						float64(int64(b.N)*int64(n)*LocalDomainBatchRows), "cpu-ns/row")
				})
			}
		}
		for _, f := range filters {
			f.bloom.Free()
			for _, vec := range f.probes {
				vec.Free(mp)
			}
		}
	}
}

// The per-worker state fits the 256 bytes that a domain reserves for it beside
// the mask and the row list: table_scan checks its own part.
func TestLocalDomainProbeSize(t *testing.T) {
	require.EqualValues(t, 64, reflect.TypeFor[LocalDomainProbe]().Size())
}

func TestLocalDomainPreferSelected(t *testing.T) {
	const n = 1027 // both limits round down
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	for _, tc := range []struct {
		name              string
		bytes, run, limit int
	}{
		{"small", 1 << 20, 1, n / 4},
		{"large", 2 << 20, 1, n / 3},
		{"hot", 8 << 20, 1, n / 3},
		{"pairs", 2 << 20, 2, n / 4},
		{"long runs", 8 << 20, 16, n / 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bloom, ok := bloomfilter.NewBlockedFilter(int64(tc.bytes / 2))
			require.True(t, ok)
			defer bloom.Free()
			require.EqualValues(t, tc.bytes, bloom.Bytes())
			probe := &LocalDomainProbe{bloom: bloom, bloomForGood: true}
			input := make([]int32, n)
			for i := range input {
				input[i] = int32(i / tc.run)
				if tc.name == "hot" {
					input[i] %= 128
				}
			}
			keys := testutil.MakeInt32Vector(input, nil, mp)
			defer keys.Free(mp)
			require.True(t, probe.PreferSelected(keys, tc.limit))
			require.False(t, probe.PreferSelected(keys, tc.limit+1))
		})
	}
}

func TestLocalDomainPreferSelectedBorrowedNulls(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	bloom, ok := bloomfilter.NewBlockedFilter(1 << 20)
	require.True(t, ok)
	defer bloom.Free()
	require.EqualValues(t, 2<<20, bloom.Bytes())
	probe := &LocalDomainProbe{bloom: bloom, bloomForGood: true}

	// A NULL beyond the sample still gives the reader a full read-only bitmap.
	const n = 8192
	for _, runs := range []int{512, 513} {
		t.Run(fmt.Sprint(runs), func(t *testing.T) {
			input := make([]int64, n)
			for i := range input {
				input[i] = int64(i / 2)
			}
			if runs == 513 {
				input[1023]++
			}
			src := testutil.MakeInt64Vector(input, []uint64{n - 1}, mp)
			defer src.Free(mp)
			data, err := src.MarshalBinary()
			require.NoError(t, err)
			var keys vector.Vector
			require.NoError(t, keys.UnmarshalBinary(data))
			defer keys.Free(mp)
			require.True(t, keys.IsReadOnly())
			require.True(t, keys.IsNull(n-1))

			var selected bool
			allocs := testing.AllocsPerRun(100, func() {
				selected = probe.PreferSelected(&keys, n/4+1)
			})
			require.Equal(t, runs == 513, selected)
			require.Zero(t, allocs)
		})
	}
}
