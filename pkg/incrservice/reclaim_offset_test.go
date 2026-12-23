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

package incrservice

import (
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/stretchr/testify/require"
	"golang.org/x/exp/constraints"
)

func TestReclaimUnusedOffset(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(
			defines.AttachAccountId(context.Background(), catalog.System_Account),
			10*time.Second,
		)
		defer cancel()

		svc := NewIncrService("", NewMemStore(), Config{CountPerAllocate: 10000}).(*service)
		defer svc.Close()

		createTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		otherTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)

		cols := []AutoColumn{{TableID: 10, ColName: "id", ColIndex: 0, Offset: 0, Step: 1}}
		require.NoError(t, svc.Create(ctx, 10, cols, createTxn))

		// Uncommitted create owned by same txn reclaims back to 0; another txn does not.
		got, reclaimed := ReclaimUnusedOffset(svc, 10, 0, "id", 0, 10000, createTxn)
		require.True(t, reclaimed)
		require.EqualValues(t, 0, got)
		got, reclaimed = ReclaimUnusedOffset(svc, 10, 0, "id", 0, 10000, otherTxn)
		require.False(t, reclaimed)
		require.EqualValues(t, 10000, got)

		// Commit table creation: zero rows issued yet, so reclamation returns 0.
		require.NoError(t, createTxn.Commit(ctx))
		require.NoError(t, otherTxn.Rollback(ctx))
		got, reclaimed = ReclaimUnusedOffset(svc, 10, 0, "id", 0, 10000, nil)
		require.True(t, reclaimed)
		require.EqualValues(t, 0, got)
		got, reclaimed = ReclaimUnusedOffset(svc, 10, 0, "id", 0, 0, nil)
		require.True(t, reclaimed)
		require.EqualValues(t, 0, got)

		// Issue IDs 1, 2, 3 on a TINYINT column: unused suffix is [4, 10001), stopping at 3.
		vec := newTestVector[int8](3, types.T_int8.ToType(), nil, nil)
		last, err := svc.InsertValues(ctx, 10, 0, nil, []*vector.Vector{vec}, 3, 3)
		require.NoError(t, err)
		require.Equal(t, GeneratedIDs{First: 1, Last: 3}, last)
		got, reclaimed = ReclaimUnusedOffset(svc, 10, 0, "id", 0, 10000, nil)
		require.True(t, reclaimed)
		require.EqualValues(t, 3, got)

		// Gap owned by another CN (persisted=20000 while this CN ends at 10000) must NOT reclaim.
		got, reclaimed = ReclaimUnusedOffset(svc, 10, 0, "id", 0, 20000, nil)
		require.False(t, reclaimed)
		require.EqualValues(t, 20000, got)

		// Epoch mismatch and missing remote table cache must NOT reclaim.
		got, reclaimed = ReclaimUnusedOffset(svc, 10, 1, "id", 0, 10000, nil)
		require.False(t, reclaimed)
		require.EqualValues(t, 10000, got)
		got, reclaimed = ReclaimUnusedOffset(svc, 999, 0, "id", 0, 10000, nil)
		require.False(t, reclaimed)
		require.EqualValues(t, 10000, got)

		// Unissued terminal MaxUint64 plus adjacent normal range reclaims cleanly.
		termCol := &columnCache{
			col:           AutoColumn{ColName: "id", Step: 1},
			committed:     true,
			terminal:      true,
			terminalValue: math.MaxUint64,
			ranges:        &ranges{step: 1, values: []uint64{math.MaxUint64 - 2, math.MaxUint64}},
		}
		got, reclaimed = termCol.reclaimUnusedOffset(math.MaxUint64, false)
		require.False(t, reclaimed)
		require.EqualValues(t, uint64(math.MaxUint64-3), got)

		// A second CN can open a cache at the persisted offset and reclaim the
		// range it just reserved. That does not prove that the residual belongs
		// to an issued value on this CN.
		remoteCol := &columnCache{
			col:       AutoColumn{ColName: "id", Offset: 10000, Step: 1},
			committed: true,
			ranges:    &ranges{step: 1, values: []uint64{10001, 20001}},
		}
		got, authoritative := remoteCol.reclaimUnusedOffset(20000, false)
		require.EqualValues(t, 10000, got)
		require.False(t, authoritative)

		// Consuming the local prefix makes the residual an authoritative
		// high-water mark, including when the highest row was deleted.
		issuedCol := &columnCache{
			col:        AutoColumn{ColName: "id", Offset: 0, Step: 1},
			committed:  true,
			hasIssued:  true,
			lastIssued: 3,
			ranges:     &ranges{step: 1, values: []uint64{4, 10001}},
		}
		got, authoritative = issuedCol.reclaimUnusedOffset(10000, false)
		require.EqualValues(t, 3, got)
		require.True(t, authoritative)

		// A later local reservation can sit above an unissued foreign range.
		// Its reclaimed boundary is not proven by the first local prefix.
		interleaved := &columnCache{
			col:        AutoColumn{ColName: "id", Offset: 0, Step: 1},
			committed:  true,
			hasIssued:  true,
			lastIssued: 10000,
			ranges:     &ranges{step: 1, values: []uint64{40001, 50001}},
		}
		got, authoritative = interleaved.reclaimUnusedOffset(50000, false)
		require.EqualValues(t, 40000, got)
		require.False(t, authoritative)

		// A foreign manual INSERT or ALTER AUTO_INCREMENT bump is not local
		// issuance, even when this cache later receives the range above it.
		foreignBump := &columnCache{
			col:       AutoColumn{ColName: "id", Offset: 0, Step: 1},
			committed: true,
			ranges:    &ranges{step: 1, values: []uint64{32768, 42768}},
		}
		got, authoritative = foreignBump.reclaimUnusedOffset(42767, false)
		require.EqualValues(t, 32767, got)
		require.False(t, authoritative)

		// Once this cache genuinely issues the entire range, the persisted
		// boundary is authoritative even though no suffix remains to reclaim.
		exhausted := &columnCache{
			col:        AutoColumn{ColName: "id", Offset: 0, Step: 1},
			committed:  true,
			hasIssued:  true,
			lastIssued: 10000,
			ranges:     &ranges{step: 1},
		}
		got, authoritative = exhausted.reclaimUnusedOffset(10000, false)
		require.EqualValues(t, 10000, got)
		require.True(t, authoritative)

		// A warmed cache that only prefetched after a foreign reservation must
		// retain the unresolved boundary.
		warmed := &columnCache{
			col:       AutoColumn{ColName: "id", Offset: 10000, Step: 1},
			committed: true,
			ranges:    &ranges{step: 1, values: []uint64{10001, 20001}},
		}
		got, authoritative = warmed.reclaimUnusedOffset(20000, false)
		require.EqualValues(t, 10000, got)
		require.False(t, authoritative)
	})
}

func TestNarrowAutoColumnLimitIssuanceReclaim(t *testing.T) {
	t.Run("int8", func(t *testing.T) { testNarrowLimitReclaim[int8](t, types.T_int8, math.MaxInt8) })
	t.Run("uint8", func(t *testing.T) { testNarrowLimitReclaim[uint8](t, types.T_uint8, math.MaxUint8) })
	t.Run("int16", func(t *testing.T) { testNarrowLimitReclaim[int16](t, types.T_int16, math.MaxInt16) })
	t.Run("uint16", func(t *testing.T) { testNarrowLimitReclaim[uint16](t, types.T_uint16, math.MaxUint16) })
}

func testNarrowLimitReclaim[T constraints.Integer](t *testing.T, typ types.T, limit uint64) {
	for _, target := range []uint64{limit - 1, limit} {
		for _, mode := range []string{"generated", "mixed", "explicit"} {
			t.Run(fmt.Sprintf("%d/%s", target, mode), func(t *testing.T) {
				ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
				mem := NewMemStore()
				require.NoError(t, mem.Create(ctx, 1, []AutoColumn{
					{TableID: 1, ColName: "id", Step: 1, Offset: target - 1, onDemand: true},
				}, nil))
				local := NewIncrService("", mem, Config{CountPerAllocate: 10})
				defer local.Close()
				remote := NewIncrService("", mem, Config{CountPerAllocate: 10})
				defer remote.Close()
				mp := mpool.MustNewZero()
				defer mpool.DeleteMPool(mp)
				input := vector.NewVec(typ.ToType())
				defer input.Free(mp)
				switch mode {
				case "generated":
					require.NoError(t, vector.AppendFixed(input, T(0), true, mp))
				case "mixed":
					require.NoError(t, vector.AppendFixed(input, T(1), false, mp))
					require.NoError(t, vector.AppendFixed(input, T(0), true, mp))
				case "explicit":
					require.NoError(t, vector.AppendFixed(input, T(target), false, mp))
				}
				ids, err := local.InsertValues(ctx, 1, 0, nil, []*vector.Vector{input}, input.Length(), 0)
				require.NoError(t, err)
				if mode == "explicit" {
					require.Zero(t, ids.Last)
				} else {
					require.Equal(t, target, ids.First)
					require.Equal(t, target, ids.Last)
				}
				cols, err := mem.GetColumns(ctx, 1, nil)
				require.NoError(t, err)
				require.Equal(t, target, cols[0].Offset)
				got, authoritative := ReclaimUnusedOffset(local, 1, 0, "id", 0, target, nil)
				require.Equal(t, target, got)
				require.Equal(t, mode != "explicit", authoritative)

				// Neither a cold remote service nor one warmed by SHOW has
				// generated the durable high-water value.
				for _, warm := range []bool{false, true} {
					if warm {
						_, err := remote.CurrentValueByIndex(ctx, 1, 0)
						require.NoError(t, err)
					}
					got, authoritative = ReclaimUnusedOffset(remote, 1, 0, "id", 0, target, nil)
					require.Equal(t, target, got)
					require.False(t, authoritative)
				}
				if target == limit {
					// A failed generation on a cache with only explicit
					// or remote issuance cannot certify the saturated offset.
					failed := vector.NewVec(typ.ToType())
					defer failed.Free(mp)
					require.NoError(t, vector.AppendFixed(failed, T(0), true, mp))
					require.NoError(t, vector.AppendFixed(failed, T(1), false, mp))
					_, err = remote.InsertValues(ctx, 1, 0, nil, []*vector.Vector{failed}, 2, 0)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange), "%v", err)
					got, authoritative = ReclaimUnusedOffset(remote, 1, 0, "id", 0, target, nil)
					require.Equal(t, target, got)
					require.False(t, authoritative)
				}
			})
		}
	}
}
