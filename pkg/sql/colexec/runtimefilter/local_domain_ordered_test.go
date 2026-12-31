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

package runtimefilter

import (
	"context"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestOrderedBitmapCost(t *testing.T) {
	d, _ := NewLocalDomain(types.T_int64, 26_843_545, 10, 10, 150e6)
	defer d.Close()
	// A single unique key can afford this range. A repeated key cannot.
	p := d.OrderedBitmapCost(1, 600e6, 150e6, 120e6, true)
	require.Positive(t, p.Score)
	require.GreaterOrEqual(t, p.charge, uint64(75_000_016))
	require.LessOrEqual(t, p.charge, uint64(80<<20))
	require.Zero(t, d.OrderedBitmapCost(1, 600e6, 150e6, 120e6, false))
	for _, bounds := range [][2]int64{{0, 0}, {100, 99}, {-1, 42}, {0, 700e6}, {math.MaxInt64 - 1, math.MaxInt64}} {
		require.Zero(t, d.OrderedBitmapCost(bounds[0], bounds[1], 150e6, 120e6, true))
	}
	require.Zero(t, d.OrderedBitmapCost(1, 600e6, math.NaN(), 120e6, true))
	require.Zero(t, d.OrderedBitmapCost(1, 600e6, math.Inf(1), 120e6, true))
	require.Zero(t, d.OrderedBitmapCost(1, 600e6, 150e6, math.NaN(), true))
	require.Zero(t, d.OrderedBitmapCost(1, 600e6, 150e6, math.Ceil(p.rowLimit), true))
	require.Positive(t, d.OrderedBitmapCost(1, 600e6, 150e6, math.Ceil(p.rowLimit)-1, true).Score)
	single, _ := NewLocalDomain(types.T_int64, 100, 1, 1, 150e6)
	defer single.Close()
	require.Zero(t, single.OrderedBitmapCost(1, 1000, 150e6, 120e6, true))
	d.PlanBitmap()
	require.Zero(t, d.OrderedBitmapCost(1, 600e6, 150e6, 120e6, true))
}

func TestOrderedBitmapPublication(t *testing.T) {
	proc, g := localDomainTestProcess(t, 128<<20)
	d, peak := NewLocalDomain(types.T_int64, 1000, 10, 10, 1e6)
	defer d.Close()
	plan := d.OrderedBitmapCost(1, 4096, 10e6, 1000, false)
	d.PlanOrderedBitmap(plan)
	require.NoError(t, d.PrepareOrderedBitmap(proc))
	require.NoError(t, d.PrepareOrderedBitmap(proc))
	require.Equal(t, plan.charge, g.Used())
	require.Nil(t, d.bloom)
	var writers [10]*LocalDomainSource
	for i := range writers {
		s, err := d.Begin(proc, i, len(writers))
		require.NoError(t, err)
		writers[i] = s
	}
	done := make(chan error, len(writers))
	// Join the writers on every exit, before the domain and process are freed.
	var running sync.WaitGroup
	defer running.Wait()
	for i, s := range writers {
		running.Go(func() {
			// Duplicates and a word shared by all writers.
			var err error
			defer func() { done <- err }()
			v := testutil.MakeInt64Vector([]int64{1, 1, int64(2 + i), 4096}, nil, proc.Mp())
			defer v.Free(proc.Mp())
			err = s.AddVector(proc.Ctx, v, 4)
			s.Complete(err != nil)
		})
	}
	for range writers {
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(30 * time.Second):
			t.Fatal("bitmap writers did not finish")
		}
	}
	waitCtx, stop := context.WithTimeout(proc.Ctx, 30*time.Second)
	defer stop()
	b, empty, err := d.Wait(waitCtx)
	require.NoError(t, err)
	require.False(t, empty)
	stats := d.Snapshot().Ordered
	require.Equal(t, peak+plan.charge, g.Used())
	require.True(t, stats.Ready)
	require.Equal(t, plan.charge, stats.Charge)
	require.Zero(t, stats.Wait)
	p := d.NewProbe(b)
	keys := make([]int64, 4098)
	for i := range keys {
		keys[i] = int64(i)
	}
	v := testutil.MakeInt64Vector(keys, nil, proc.Mp())
	defer v.Free(proc.Mp())
	mask := make([]byte, len(keys))
	require.True(t, p.testOrdered(v, mask))
	for i, m := range mask {
		if (m == 1) != (i >= 1 && i <= 11 || i == 4096) {
			t.Fatalf("key %d, got %d", i, m)
		}
	}
	require.EqualValues(t, len(keys), p.Stats().Rows)
	require.Equal(t, LocalDomainTested, p.Test(proc.Ctx, v, mask, 0, nil))
	require.EqualValues(t, len(keys), p.Stats().Rows, "unknown order uses Bloom")
	keys[0] = -1
	crossing := testutil.MakeInt64Vector(keys, nil, proc.Mp())
	defer crossing.Free(proc.Mp())
	require.True(t, p.testOrdered(crossing, mask))
	require.Zero(t, mask[0])
	require.EqualValues(t, 1, mask[1])
	keys[0], keys[len(keys)-1] = math.MinInt64, math.MaxInt64
	sparse := testutil.MakeInt64Vector(keys, nil, proc.Mp())
	defer sparse.Free(proc.Mp())
	require.False(t, p.testOrdered(sparse, mask))
	nullable := testutil.MakeInt64Vector(keys, []uint64{1}, proc.Mp())
	defer nullable.Free(proc.Mp())
	require.False(t, p.testOrdered(nullable, mask))
	d.Close()
	d.Close()
	require.Zero(t, g.Used())
}

func TestOrderedBitmapRefusalLeavesAdmissionLazy(t *testing.T) {
	for _, limit := range []uint64{4096, LocalDomainQueryCap} {
		func() {
			proc, g := localDomainTestProcess(t, 128<<20)
			d, peak := NewLocalDomain(types.T_int64, 1000, 2, 2, 1e6)
			defer d.Close()
			d.PlanOrderedBitmap(d.OrderedBitmapCost(1, 4096, 10e6, 1000, false))
			NewLocalDomainAdmission([]*LocalDomain{d}, nil)
			capacity := g.Cap()
			require.GreaterOrEqual(t, capacity, limit)
			hold, err := g.ReserveTransientMemory(capacity - limit)
			defer hold.Release()
			require.NoError(t, err)
			require.NoError(t, d.PrepareOrderedBitmap(proc))
			require.Zero(t, d.Snapshot().Ordered.Charge)
			require.Nil(t, d.bloom)
			require.Nil(t, d.reservation)
			hold.Release()
			require.Zero(t, g.Used())
			require.NoError(t, d.PrepareProbe(proc))
			require.Equal(t, peak, g.Used())
			require.NotNil(t, d.bloom)
			d.Close()
			require.Zero(t, g.Used())
		}()
	}
}

func TestOrderedBitmapPhysicalHeadroom(t *testing.T) {
	for _, tc := range []struct {
		name            string
		available       uint64
		measured, ample bool
	}{{"low", 100 << 20, true, false}, {"ample", 256 << 20, true, true}, {"unavailable", 256 << 20, false, false}} {
		t.Run(tc.name, func(t *testing.T) {
			ample := tc.ample
			budget := process.NewMemoryHeadroomBudgetForTesting(256<<20, 0, func() (uint64, bool) { return tc.available, tc.measured })
			g, err := budget.OpenGeneration(1)
			require.NoError(t, err)
			defer g.Close()
			proc := testutil.NewProcess(t)
			defer proc.Free()
			proc.SetMessageBoard(message.NewMessageBoard())
			require.NoError(t, proc.SetExecutionResourceBudgetForTesting(g))
			d, peak := NewLocalDomain(types.T_int64, 26_843_545, 10, 10, 150e6)
			defer d.Close()
			plan := d.OrderedBitmapCost(0, 603979775, 150e6, 120e6, true)
			d.PlanOrderedBitmap(plan)
			require.NoError(t, d.PrepareOrderedBitmap(proc))
			require.Equal(t, ample, g.Used() != 0)
			require.NoError(t, d.PrepareProbe(proc))
			require.NotNil(t, d.bloom)
			if ample {
				require.Equal(t, peak+plan.charge, g.Used())
			}
			d.Disable()
			require.Equal(t, peak, g.Used())
			d.Close()
			require.Zero(t, g.Used())
		})
	}
}

func TestOrderedBitmapPreservesBloom(t *testing.T) {
	for _, tc := range []struct {
		name  string
		extra int64
		nulls []uint64
	}{
		{"above", 4097, nil}, {"below", 0, nil}, {"negative", -1, nil}, {"high", math.MaxInt64, nil},
		{"low", math.MinInt64, nil}, {"null", 3, []uint64{1}}, {"cost", 5, nil}, {"budget", 5, nil}, {"late", 5, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc, g := localDomainTestProcess(t, 128<<20)
			d, peak := NewLocalDomain(types.T_int64, 1000, 2, 2, 1e6)
			defer d.Close()
			plan := d.OrderedBitmapCost(1, 4096, 10e6, 1000, false)
			if tc.name == "cost" {
				plan.rowLimit = 3
			}
			d.PlanOrderedBitmap(plan)
			require.NoError(t, d.PrepareProbe(proc))
			if tc.name == "budget" {
				capacity := g.Cap()
				require.GreaterOrEqual(t, capacity, peak)
				hold, err := g.ReserveTransientMemory(capacity - peak)
				defer hold.Release()
				require.NoError(t, err)
				require.NoError(t, d.PrepareOrderedBitmap(proc))
				hold.Release()
				require.Zero(t, d.Snapshot().Ordered.Charge)
			}
			if tc.name != "late" {
				require.NoError(t, d.PrepareOrderedBitmap(proc))
			}
			s, err := d.Begin(proc, 0, 2)
			require.NoError(t, err)
			require.NoError(t, d.PrepareOrderedBitmap(proc))
			if tc.name == "late" || tc.name == "budget" {
				require.Equal(t, peak, g.Used())
			} else {
				require.Greater(t, g.Used(), peak)
			}
			v := testutil.MakeInt64Vector([]int64{1, tc.extra, 4096}, tc.nulls, proc.Mp())
			defer v.Free(proc.Mp())
			require.NoError(t, s.AddVector(proc.Ctx, v, 3))
			require.Equal(t, peak, g.Used(), "invalid fill released before other writers finish")
			if tc.name != "late" && tc.name != "budget" {
				require.Equal(t, plan.charge, d.Snapshot().Ordered.Charge)
			}
			s.Complete(false)
			other, err := d.Begin(proc, 1, 2)
			require.NoError(t, err)
			other.Complete(false)
			waitCtx, stop := context.WithTimeout(proc.Ctx, 30*time.Second)
			defer stop()
			b, empty, err := d.Wait(waitCtx)
			require.NoError(t, err)
			require.False(t, empty)
			require.NotNil(t, b)
			p := d.NewProbe(b)
			require.Nil(t, p.ordered)
			mask := make([]byte, 3)
			require.Equal(t, LocalDomainTested, p.Test(proc.Ctx, v, mask, 0, nil))
			want := []byte{1, 1, 1}
			if tc.nulls != nil {
				want[1] = 0
			}
			require.Equal(t, want, mask)
			d.Close()
			require.Zero(t, g.Used())
		})
	}
}

func TestOrderedBitmapIncomplete(t *testing.T) {
	for _, mode := range []string{"empty", "failure", "cancel", "close"} {
		t.Run(mode, func(t *testing.T) {
			proc, g := localDomainTestProcess(t, 128<<20)
			d, peak := NewLocalDomain(types.T_int64, 1000, 2, 2, 1e6)
			defer d.Close()
			d.PlanOrderedBitmap(d.OrderedBitmapCost(1, 4096, 10e6, 1000, false))
			require.NoError(t, d.PrepareOrderedBitmap(proc))
			s, err := d.Begin(proc, 0, 2)
			require.NoError(t, err)
			other, err := d.Begin(proc, 1, 2)
			require.NoError(t, err)
			if mode != "empty" {
				v := testutil.MakeInt64Vector([]int64{42}, nil, proc.Mp())
				defer v.Free(proc.Mp())
				require.NoError(t, s.AddVector(proc.Ctx, v, 1))
				if mode == "cancel" {
					ctx, cancel := context.WithCancel(proc.Ctx)
					cancel()
					require.ErrorIs(t, other.AddVector(ctx, v, 1), context.Canceled)
					_, _, err = d.Wait(ctx)
					require.ErrorIs(t, err, context.Canceled)
				}
			}
			s.Complete(false)
			if mode == "close" {
				d.Close()
			}
			other.Complete(mode != "empty")
			waitCtx, stop := context.WithTimeout(proc.Ctx, 30*time.Second)
			defer stop()
			b, empty, err := d.Wait(waitCtx)
			require.NoError(t, err)
			require.Equal(t, mode == "empty", empty)
			if mode != "empty" {
				require.Nil(t, b)
			}
			require.False(t, d.ordered.ready)
			if mode != "close" {
				require.Equal(t, peak, g.Used())
			}
			d.Close()
			require.Zero(t, g.Used())
		})
	}
}
