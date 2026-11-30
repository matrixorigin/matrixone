// Copyright 2021 Matrix Origin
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

package tables

import (
	"errors"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"github.com/stretchr/testify/require"
)

func mustDedupOp(t testing.TB, oid types.T, factories map[types.T]dedupOpFactory, args ...any) dedupOp {
	op, err := makeDedupOp(oid, factories, args...)
	require.NoError(t, err)
	return op
}

func TestCommitTSLoaderLoadsOnceAndReleases(t *testing.T) {
	mp := mpool.MustNewZero()
	commitTS := vector.NewVec(types.T_TS.ToType(), mp)
	commitTS.MustAppendValue(types.BuildTS(5, 0), false)

	loads := 0
	loader := &commitTSLoader{
		load: func() (*vector.Vector, *vector.Vector, error) {
			loads++
			return commitTS, nil, nil
		},
	}

	for range 2 {
		got, abort, err := loader.get()
		require.NoError(t, err)
		require.Same(t, commitTS, got)
		require.Nil(t, abort)
	}
	require.Equal(t, 1, loads)
	loader.close()
	require.Zero(t, mp.CurrNB())
}

func TestCommitTSLoaderCachesError(t *testing.T) {
	loadErr := errors.New("load commit timestamps")
	loads := 0
	loader := &commitTSLoader{
		load: func() (*vector.Vector, *vector.Vector, error) {
			loads++
			return nil, nil, loadErr
		},
	}

	for range 2 {
		got, abort, err := loader.get()
		require.ErrorIs(t, err, loadErr)
		require.Nil(t, got)
		require.Nil(t, abort)
	}
	require.Equal(t, 1, loads)
	loader.close()
}

func TestPersistedAppendableDedupSkipsAbortedRow(t *testing.T) {
	for _, test := range []struct {
		name     string
		commitTS types.TS
		aborted  bool
	}{
		{
			name:     "v11-abort-column",
			commitTS: types.BuildTS(5, 0),
			aborted:  true,
		},
		{
			name:     "v9-uncommitted-sentinel",
			commitTS: txnif.UncommitTS,
		},
	} {
		for _, typ := range []types.Type{types.T_int64.ToType(), types.T_varchar.ToType()} {
			t.Run(test.name+"/"+typ.String(), func(t *testing.T) {
				data := vector.NewVec(typ, common.DefaultAllocator)
				defer vector.ReleaseVector(data)
				keys := vector.NewVec(typ, common.DefaultAllocator)
				defer vector.ReleaseVector(keys)
				if typ.Oid == types.T_int64 {
					data.MustAppendValue(int64(42), false)
					keys.MustAppendValue(int64(42), false)
				} else {
					data.MustAppendValue([]byte("pk"), false)
					keys.MustAppendValue([]byte("pk"), false)
				}
				rowIDs := vector.NewVec(types.T_Rowid.ToType(), common.DefaultAllocator)
				defer vector.ReleaseVector(rowIDs)
				rowIDs.MustAppendValue(nil, true)

				commitTS := vector.NewVec(types.T_TS.ToType(), common.DefaultAllocator)
				commitTS.MustAppendValue(test.commitTS, false)
				var abort *vector.Vector
				if test.aborted {
					abort = vector.NewVec(types.T_bool.ToType(), common.DefaultAllocator)
					abort.MustAppendValue(true, false)
				} else {
					abort = vector.NewConstNull(
						types.T_bool.ToType(), 1, common.DefaultAllocator)

				}
				loader := &commitTSLoader{
					load: func() (*vector.Vector, *vector.Vector, error) {
						return commitTS, abort, nil
					},
				}
				defer loader.close()

				txn := txnbase.MockTxnReaderWithStartTS(types.BuildTS(10, 0))
				op := mustDedupOp(t,
					keys.GetType().Oid,
					getRowIDAlkFunctions,
					data,
					rowIDs,
					types.Blockid{},
					loader,
					txn,
					types.TS{},
					types.MaxTs(),
				)
				require.NoError(t, op(keys, nil))
				require.True(t, rowIDs.IsNull(0))
			})
		}
	}
}

func TestPersistedTombstoneContainsSkipsAbortedMatches(t *testing.T) {
	var blk types.Blockid
	target := types.NewRowid(&blk, 7)
	txn := txnbase.MockTxnReaderWithStartTS(types.BuildTS(10, 0))

	check := func(commitTSs []types.TS, aborts []bool) bool {
		persisted := vector.NewVec(types.T_Rowid.ToType(), common.DefaultAllocator)
		defer vector.ReleaseVector(persisted)
		commitTS := vector.NewVec(types.T_TS.ToType(), common.DefaultAllocator)
		var abortVec *vector.Vector
		if aborts == nil {
			abortVec = vector.NewConstNull(
				types.T_bool.ToType(),
				len(commitTSs),
				common.DefaultAllocator)

		} else {
			abortVec = vector.NewVec(types.T_bool.ToType(), common.DefaultAllocator)
		}
		for row, ts := range commitTSs {
			persisted.MustAppendValue(target, false)
			commitTS.MustAppendValue(ts, false)
			if aborts != nil {
				abortVec.MustAppendValue(aborts[row], false)
			}
		}
		keys := vector.NewVec(types.T_Rowid.ToType(), common.DefaultAllocator)
		defer vector.ReleaseVector(keys)
		keys.MustAppendValue(target, false)

		op := mustDedupOp(t,
			types.T_Rowid,
			containsAlkFunctions,
			persisted,
			keys,
			func(uint16) (*vector.Vector, *vector.Vector, error) {
				return commitTS, abortVec, nil
			},
			txn,
			func(any, types.TS) (types.TS, error) {
				t.Fatal("old committed tombstone must not invoke WW lookup")
				return types.TS{}, nil
			},
		)
		require.NoError(t, op(keys, nil))
		return keys.IsNull(0)
	}

	committed := types.BuildTS(5, 0)
	require.True(t, check([]types.TS{committed, committed}, []bool{true, false}), "a live physical match must delete the data row")
	require.False(t, check([]types.TS{committed, committed}, []bool{true, true}), "all-aborted physical matches must not delete the data row")
	require.False(t, check([]types.TS{txnif.UncommitTS}, nil), "a v9 rollback sentinel must not delete the data row")
}

func TestMissingCommitTSFollowsDedupPolicy(t *testing.T) {
	for _, typ := range []types.Type{
		types.T_int64.ToType(),
		types.T_varchar.ToType(),
	} {
		for _, policyCase := range []struct {
			name      string
			policy    txnif.DedupPolicy
			duplicate bool
		}{
			{
				name:      "strict",
				policy:    txnif.DedupPolicy_CheckAll,
				duplicate: true,
			},
			{
				name:      "incremental",
				policy:    txnif.DedupPolicy_CheckIncremental,
				duplicate: false,
			},
		} {
			for _, commitTSCase := range []struct {
				name string
				make func() *vector.Vector
			}{
				{
					name: "missing vector",
					make: func() *vector.Vector {
						return nil
					},
				},
				{
					name: "short vector",
					make: func() *vector.Vector {
						return vector.NewVec(types.T_TS.ToType(), common.DefaultAllocator)
					},
				},
				{
					name: "null row",
					make: func() *vector.Vector {
						return vector.NewConstNull(
							types.T_TS.ToType(),
							1,
							common.DefaultAllocator)

					},
				},
			} {
				t.Run(typ.String()+"/"+policyCase.name+"/"+commitTSCase.name, func(t *testing.T) {
					data := vector.NewVec(typ, common.DefaultAllocator)
					defer vector.ReleaseVector(data)
					keys := vector.NewVec(typ, common.DefaultAllocator)
					defer vector.ReleaseVector(keys)
					if typ.Oid == types.T_int64 {
						data.MustAppendValue(int64(1), false)
						keys.MustAppendValue(int64(1), false)
					} else {
						data.MustAppendValue([]byte("pk"), false)
						keys.MustAppendValue([]byte("pk"), false)
					}

					rowIDs := vector.NewVec(types.T_Rowid.ToType(), common.DefaultAllocator)
					defer vector.ReleaseVector(rowIDs)
					rowIDs.MustAppendValue(nil, true)

					commitTS := commitTSCase.make()
					loader := &commitTSLoader{
						load: func() (*vector.Vector, *vector.Vector, error) {
							return commitTS, nil, nil
						},
					}
					defer loader.close()

					txn := txnbase.MockTxnReaderWithStartTS(types.BuildTS(10, 0))
					txn.SetDedupType(policyCase.policy)
					op := mustDedupOp(t,
						keys.GetType().Oid,
						getRowIDAlkFunctions,
						data,
						rowIDs,
						types.Blockid{},
						loader,
						txn,
						types.BuildTS(1, 0),
						types.BuildTS(9, 0),
					)
					require.NoError(t, op(keys, nil))
					require.Equal(t, policyCase.duplicate, !rowIDs.IsNull(0))
				})
			}
		}
	}
}

func TestCommitTSAtDedupLowerBoundIsIncluded(t *testing.T) {
	from := types.BuildTS(5, 1)
	to := types.BuildTS(9, 0)
	txn := txnbase.MockTxnReaderWithStartTS(from.Prev())

	for _, typ := range []types.Type{
		types.T_int64.ToType(),
		types.T_varchar.ToType(),
	} {
		t.Run(typ.String(), func(t *testing.T) {
			data := vector.NewVec(typ, common.DefaultAllocator)
			defer vector.ReleaseVector(data)
			keys := vector.NewVec(typ, common.DefaultAllocator)
			defer vector.ReleaseVector(keys)
			if typ.Oid == types.T_int64 {
				data.MustAppendValue(int64(1), false)
				keys.MustAppendValue(int64(1), false)
			} else {
				data.MustAppendValue([]byte("pk"), false)
				keys.MustAppendValue([]byte("pk"), false)
			}

			rowIDs := vector.NewVec(types.T_Rowid.ToType(), common.DefaultAllocator)
			defer vector.ReleaseVector(rowIDs)
			rowIDs.MustAppendValue(nil, true)

			commitTS := vector.NewVec(types.T_TS.ToType(), common.DefaultAllocator)
			commitTS.MustAppendValue(from, false)
			loader := &commitTSLoader{
				load: func() (*vector.Vector, *vector.Vector, error) {
					return commitTS, nil, nil
				},
			}
			defer loader.close()

			op := mustDedupOp(t,
				keys.GetType().Oid,
				getRowIDAlkFunctions,
				data,
				rowIDs,
				types.Blockid{},
				loader,
				txn,
				from,
				to,
			)
			require.ErrorIs(
				t,
				op(keys, nil),
				txnif.ErrTxnWWConflict,
			)
		})
	}
}

func TestCommitTSIsNotLoadedWithoutExactPKMatch(t *testing.T) {
	for _, typ := range []types.Type{
		types.T_int64.ToType(),
		types.T_varchar.ToType(),
	} {
		t.Run(typ.String(), func(t *testing.T) {
			data := vector.NewVec(typ, common.DefaultAllocator)
			defer vector.ReleaseVector(data)
			keys := vector.NewVec(typ, common.DefaultAllocator)
			defer vector.ReleaseVector(keys)
			if typ.Oid == types.T_int64 {
				data.MustAppendValue(int64(1), false)
				keys.MustAppendValue(int64(2), false)
			} else {
				data.MustAppendValue([]byte("stored"), false)
				keys.MustAppendValue([]byte("incoming"), false)
			}

			rowIDs := vector.NewVec(types.T_Rowid.ToType(), common.DefaultAllocator)
			defer vector.ReleaseVector(rowIDs)
			rowIDs.MustAppendValue(nil, true)

			loads := 0
			loader := &commitTSLoader{
				load: func() (*vector.Vector, *vector.Vector, error) {
					loads++
					return nil, nil, errors.New("unexpected commit-TS read")
				},
			}
			defer loader.close()

			txn := txnbase.MockTxnReaderWithStartTS(types.BuildTS(10, 0))
			op := mustDedupOp(t,
				keys.GetType().Oid,
				getRowIDAlkFunctions,
				data,
				rowIDs,
				types.Blockid{},
				loader,
				txn,
				types.BuildTS(1, 0),
				types.BuildTS(9, 0),
			)
			require.NoError(t, op(keys, nil))
			require.Zero(t, loads)
			require.True(t, rowIDs.IsNull(0))
		})
	}
}

func BenchmarkFunctions(b *testing.B) {
	makeRowIDs := func(b *testing.B, length int) *vector.Vector {
		b.Helper()
		rowIDs := vector.NewVec(types.T_Rowid.ToType(), common.DefaultAllocator)
		b.Cleanup(func() { vector.ReleaseVector(rowIDs) })
		for range length {
			rowIDs.MustAppendValue(nil, true)
		}
		return rowIDs
	}
	checkNoMatches := func(b *testing.B, rowIDs *vector.Vector) {
		b.Helper()
		for i := 0; i < rowIDs.Length(); i++ {
			if !rowIDs.IsNull(uint64(i)) {
				b.Fatal("benchmark probes must not match the block")
			}
		}
	}
	vec := testutils.MockVector2(types.T_int64.ToType(), 10000, 0)
	defer vector.ReleaseVector(vec)
	vec2 := vector.NewVec(*vec.GetType(), common.DefaultAllocator)
	defer vector.ReleaseVector(vec2)
	for i := 9999999; i < 9999999+1000; i++ {
		vec2.MustAppendValue(int64(i), false)
	}

	b.Run("new-dedup-int64", func(b *testing.B) {
		rowIDs := makeRowIDs(b, vec2.Length())
		op := mustDedupOp(b, vec2.GetType().Oid, getDuplicatedRowIDNABlkFunctions, vec, rowIDs, types.Blockid{})
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := op(vec2, nil); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		checkNoMatches(b, rowIDs)
	})

	vec3 := testutils.MockVector(types.T_decimal128.ToType(), 20000, true, nil)
	defer vector.ReleaseVector(vec3)
	vec4, err := vec3.CloneWindow(0, 10000, vec3.MPool())
	require.NoError(b, err)
	defer vector.ReleaseVector(vec4)
	vec5, err := vec3.CloneWindow(11000, 11100, vec3.MPool())
	require.NoError(b, err)
	defer vector.ReleaseVector(vec5)

	b.Run("new-dedup-d128", func(b *testing.B) {
		rowIDs := makeRowIDs(b, vec5.Length())
		op := mustDedupOp(b, vec4.GetType().Oid, getDuplicatedRowIDNABlkFunctions, vec4, rowIDs, types.Blockid{})
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := op(vec5, nil); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		checkNoMatches(b, rowIDs)
	})

	vec6 := testutils.MockVector2(types.T_varchar.ToType(), 12000, 0)
	defer vector.ReleaseVector(vec6)
	vec7, err := vec6.CloneWindow(0, 10000, vec6.MPool())
	require.NoError(b, err)
	defer vector.ReleaseVector(vec7)
	vec8, err := vec6.CloneWindow(10500, 10510, vec6.MPool())
	require.NoError(b, err)
	defer vector.ReleaseVector(vec8)

	b.Run("new-dedup-chars", func(b *testing.B) {
		rowIDs := makeRowIDs(b, vec8.Length())
		op := mustDedupOp(b, vec7.GetType().Oid, getDuplicatedRowIDNABlkFunctions, vec7, rowIDs, types.Blockid{})
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := op(vec8, nil); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		checkNoMatches(b, rowIDs)
	})

	b.Run("new-dedup-achars", func(b *testing.B) {
		rowIDs := makeRowIDs(b, vec8.Length())
		loader := &commitTSLoader{load: func() (*vector.Vector, *vector.Vector, error) {
			return nil, nil, errors.New("benchmark probes must not match the block")
		}}
		b.Cleanup(loader.close)
		txn := txnbase.MockTxnReaderWithStartTS(types.BuildTS(10, 0))
		op := mustDedupOp(b, vec7.GetType().Oid, getRowIDAlkFunctions,
			vec7, rowIDs, types.Blockid{}, loader, txn, types.TS{}, types.MaxTs())
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := op(vec8, nil); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		checkNoMatches(b, rowIDs)
	})
}

func TestPersistedContainsReturnsTombstoneBitmapCapacityError(t *testing.T) {
	for _, appendable := range []bool{false, true} {
		name := "non-appendable"
		if appendable {
			name = "appendable"
		}
		t.Run(name, func(t *testing.T) {
			const capacity = 1 << 20
			pool, err := mpool.NewMPool(t.Name(), capacity, mpool.NoFixed)
			require.NoError(t, err)
			defer mpool.DeleteMPool(pool)

			typ := types.T_Rowid.ToType()
			var blk types.Blockid
			rowID := types.NewRowid(&blk, 7)
			persisted := vector.NewVec(typ, common.DefaultAllocator)
			defer vector.ReleaseVector(persisted)
			persisted.MustAppendValue(rowID, false)
			keys := vector.NewVec(typ, pool)
			defer vector.ReleaseVector(keys)
			keys.MustAppendValue(rowID, false)

			op := mustDedupOp(t, typ.Oid, containsNABlkFunctions, persisted, keys)
			if appendable {
				txn := txnbase.MockTxnReaderWithStartTS(types.BuildTS(10, 0))
				op = mustDedupOp(t,
					typ.Oid, containsAlkFunctions, persisted, keys,
					func(uint16) (*vector.Vector, *vector.Vector, error) {
						commitTS := vector.NewVec(types.T_TS.ToType(), common.DefaultAllocator)
						commitTS.MustAppendValue(types.BuildTS(5, 0), false)
						return commitTS, nil, nil
					},
					txn,
					func(any, types.TS) (types.TS, error) {
						t.Fatal("old committed tombstone must not perform a conflict lookup")
						return types.TS{}, nil
					},
				)
			}
			before := pool.CurrNB()
			t.Run("under pressure", func(t *testing.T) {
				filler, err := pool.Alloc(capacity-int(before), true)
				require.NoError(t, err)
				defer pool.Free(filler)
				err = op(keys, nil)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrMPoolCapacity), "%v", err)
				require.False(t, keys.IsNull(0))
				require.EqualValues(t, capacity, pool.CurrNB())
			})
			require.Equal(t, before, pool.CurrNB())
			require.NoError(t, op(keys, nil))
			require.True(t, keys.IsNull(0))
		})
	}
}

// Every key type of the dedup tables finds its duplicate, in persisted blocks
// with and without commit timestamps, for flat and for constant keys.
func TestPersistedDedupKeyTypes(t *testing.T) {
	require.Equal(t, len(getRowIDAlkFunctions), len(getDuplicatedRowIDNABlkFunctions))
	mp := common.DefaultAllocator
	blkID := types.Blockid{}
	for oid := range getDuplicatedRowIDNABlkFunctions {
		t.Run(oid.String(), func(t *testing.T) {
			_, ok := getRowIDAlkFunctions[oid]
			require.True(t, ok)
			typ := oid.ToType()
			data := vector.NewVec(typ, mp)
			defer vector.ReleaseVector(data)
			keys := vector.NewVec(typ, mp)
			defer vector.ReleaseVector(keys)
			for _, raw := range []byte{0, 1} {
				b := make([]byte, 8)
				b[0] = raw
				if !typ.IsVarlen() {
					b = make([]byte, typ.TypeSize())
					b[0] = raw
				}
				require.NoError(t, vector.AppendRaw(data, b, false, mp))
			}
			require.NoError(t, keys.UnionOne(data, 1, mp))
			constKeys := vector.NewVec(typ, mp)
			require.NoError(t, vector.SetConstValue(constKeys, vector.GetAny(keys, 0, true), 1, mp))
			require.True(t, constKeys.IsConst())
			defer vector.ReleaseVector(constKeys)
			for _, probe := range []*vector.Vector{keys, constKeys} {
				for _, appendable := range []bool{false, true} {
					rowIDs := vector.NewVec(types.T_Rowid.ToType(), mp)
					rowIDs.MustAppendValue(nil, true)
					op := mustDedupOp(t, oid, getDuplicatedRowIDNABlkFunctions, data, rowIDs, blkID)
					if appendable {
						loader := &commitTSLoader{load: func() (*vector.Vector, *vector.Vector, error) {
							ts := vector.NewVec(types.T_TS.ToType(), mp)
							ts.MustAppendValue(types.BuildTS(5, 0), false)
							ts.MustAppendValue(types.BuildTS(5, 0), false)
							return ts, nil, nil
						}}
						defer loader.close()
						op = mustDedupOp(t, oid, getRowIDAlkFunctions, data, rowIDs, blkID, loader,
							txnbase.MockTxnReaderWithStartTS(types.BuildTS(10, 0)), types.TS{}, types.MaxTs())
					}
					require.NoError(t, op(probe, nil))
					require.False(t, rowIDs.IsNull(0))
					rowID := rowIDs.GetValue(0).(types.Rowid)
					require.Equal(t, uint32(1), rowID.GetRowOffset())
					vector.ReleaseVector(rowIDs)
				}
			}
		})
	}
	_, err := makeDedupOp(types.T_interval, getRowIDAlkFunctions)
	require.Error(t, err)
}
