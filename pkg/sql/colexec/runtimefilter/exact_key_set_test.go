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
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestExactKeySetPublication(t *testing.T) {
	for _, test := range []string{"live fallback", "replaced", "sparse", "mismatch", "refused", "nulls", "canceled", "panic"} {
		t.Run(test, func(t *testing.T) {
			const workers = 4
			d, peak := NewLocalDomain(types.T_int64, 1000, 1, workers, 1e6)
			require.NotNil(t, d)
			d.PlanBitmap()
			d.PlanExactKeySet()
			capacity := peak
			if test == "refused" {
				capacity--
			}
			if test == "live fallback" {
				capacity *= 2
			}
			proc, g := localDomainTestProcess(t, capacity)
			t.Cleanup(d.Close)
			if test == "live fallback" || test == "replaced" {
				shared, _ := NewLocalDomain(types.T_int64, 1000, 1, workers, 1e6)
				t.Cleanup(shared.Close)
				a := NewLocalDomainAdmission([]*LocalDomain{shared}, []*LocalDomain{d})
				d.DeclineBitmap()
				if test == "replaced" {
					a.Replace(shared, d)
				}
			}
			src, err := d.Begin(proc, 0, 1)
			require.NoError(t, err)
			keys := []int64{-4, -1, 17}
			nulls := []uint64{2}
			if test == "sparse" {
				// Filter keys are zero-extended. -1 and 0 span the full uint64 range.
				keys[0] = -1
				keys[1] = 0
			}
			if test == "nulls" {
				nulls = []uint64{0, 1, 2}
			}
			b := batch.NewWithSize(1)
			b.Vecs[0] = testutil.MakeInt64Vector(keys, nulls, proc.Mp())
			b.SetRowCount(len(keys))
			defer b.Clean(proc.Mp())
			require.NoError(t, src.AddVector(proc.Ctx, b.Vecs[0], len(keys)))
			input := []*batch.Batch{b}
			if test == "mismatch" {
				input = append(input, b)
			}
			// A missed publication must release the readers before fixture cleanup.
			ctx, cancel := context.WithTimeout(proc.Ctx, 15*time.Second)
			var wg sync.WaitGroup
			defer func() {
				cancel()
				wg.Wait()
			}()
			if test == "canceled" || test == "panic" {
				fillCtx, cancelFill := context.WithCancel(ctx)
				defer cancelFill()
				setLocalDomainTestHook(t, func(step string) {
					if step == "exact-overwrite" {
						if test == "panic" {
							panic("injected")
						}
						cancelFill()
					}
				})
				if test == "panic" {
					require.PanicsWithValue(t, "injected", func() { _, _ = src.TryExactKeySet(fillCtx, input, 0) })
				} else {
					_, err = src.TryExactKeySet(fillCtx, input, 0)
					require.ErrorIs(t, err, context.Canceled)
				}
				select {
				case <-d.done:
				default:
					t.Fatal("a failed fill left the scan waiting")
				}
				src.Complete(true)
				bloom, _, err := d.Wait(ctx)
				require.NoError(t, err)
				require.Nil(t, bloom)
				return
			}
			set, err := src.TryExactKeySet(ctx, input, 0)
			require.NoError(t, err)
			if set != nil {
				t.Cleanup(set.Free)
			}
			if test != "replaced" {
				require.Nil(t, set)
				src.Complete(false)
				bloom, empty, err := d.Wait(ctx)
				require.NoError(t, err)
				if test == "refused" {
					require.Nil(t, bloom)
					return
				}
				require.NotNil(t, bloom)
				require.Equal(t, test == "nulls", empty)
				if !empty {
					mask := make([]byte, len(keys))
					require.True(t, bloom.TestFixedVectorInto(b.Vecs[0], mask))
					require.Equal(t, []byte{1, 1, 0}, mask)
				}
				return
			}
			require.NotNil(t, set)
			require.Equal(t, peak, g.Snapshot().Used)
			select {
			case <-d.done:
				t.Fatal("published before Complete")
			default:
			}
			results := make(chan []byte, workers)
			for range workers {
				wg.Go(func() {
					bloom, _, err := d.Wait(ctx)
					if err != nil || bloom == nil {
						return
					}
					p := d.NewProbe(bloom)
					mask := make([]byte, len(keys))
					if p.Test(ctx, b.Vecs[0], mask, 0, nil) == LocalDomainTested && p.Stats().Rows == int64(len(keys)) {
						results <- mask
					}
				})
			}
			src.Complete(false)
			got := set.TestVector(b.Vecs[0], nil)
			wg.Wait()
			require.NoError(t, ctx.Err(), "waiting for exact key set publication")
			require.Equal(t, []byte{1, 1, 0}, got)
			require.Len(t, results, workers)
			for range workers {
				require.Equal(t, got, <-results)
			}
		})
	}
}
