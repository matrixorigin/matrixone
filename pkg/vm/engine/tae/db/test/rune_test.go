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

package test

import (
	"context"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/stretchr/testify/require"
)

// TestRuneStorage stores a table keyed by a RuneX primary key, with a
// nullable RuneX column, through append, PK dedup (in memory and persisted),
// delete by key, flush, merge and restart, and reads back what it wrote.
func TestRuneStorage(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, nil)
	defer tae.Close()

	keyType, _ := types.NewRuneType(3, true, types.CharsetUTF8)
	flagType, _ := types.NewRuneType(1, false, types.CharsetUTF8)
	schema := catalog.NewEmptySchema("runes")
	require.NoError(t, schema.AppendPKCol("k", keyType, 0))
	require.NoError(t, schema.AppendCol("f", flagType))
	schema.ColDefs[len(schema.ColDefs)-1].NullAbility = true
	require.NoError(t, schema.AppendCol("n", types.T_int32.ToType()))
	schema.Extra.BlockMaxRows = 40
	schema.Extra.ObjectMaxBlocks = 4
	require.NoError(t, schema.Finalize(false))
	tae.BindSchema(schema)

	parse := func(typ types.Type, s string) any {
		v, err := types.ParseValue(typ, s, time.UTC)
		require.NoError(t, err)
		return v
	}
	rng := rand.New(rand.NewSource(5))
	alphabet := []rune{'a', 'B', ' ', 'é', '中', '😀', '0', 'z', 'Ω'}
	want := map[string]string{} // key -> flag text, "\x00" for NULL
	var keys []string
	makeBatch := func(ks []string) *batch.BatchWithDeletes {
		bat := batch.NewBatchWithDeletes(0)
		bat.AddVector(vector.NewVec(keyType, engine.DefaultAllocator))
		bat.AddVector(vector.NewVec(flagType, engine.DefaultAllocator))
		bat.AddVector(vector.NewVec(types.T_int32.ToType(), engine.DefaultAllocator))
		for i, k := range ks {
			bat.Vecs[0].MustAppendValue(parse(keyType, k), false)
			f := want[k]
			if f == "\x00" {
				bat.Vecs[1].MustAppendValue(parse(flagType, ""), true)
			} else {
				bat.Vecs[1].MustAppendValue(parse(flagType, f), false)
			}
			bat.Vecs[2].MustAppendValue(int32(i), false)
		}
		return bat
	}
	for len(keys) < 400 {
		rs := make([]rune, 1+rng.Intn(3))
		for i := range rs {
			rs[i] = alphabet[rng.Intn(len(alphabet))]
		}
		k := string(rs)
		if _, ok := want[k]; ok {
			continue
		}
		f := "\x00"
		if rng.Intn(5) != 0 {
			f = string(alphabet[rng.Intn(len(alphabet))])
			if f == " " {
				f = "" // a CHAR(1) stores a lone space as ''
			}
		}
		want[k] = f
		keys = append(keys, k)
	}
	// two halves, flushed apart below, make two objects for the merge
	half := len(keys) / 2
	bat := makeBatch(keys[:half])
	defer bat.Close()
	testutil.CreateRelationAndAppend(t, 0, tae.DB, testutil.DefaultTestDB, schema, bat, true)
	tae.CompactBlocks(false)
	bat2 := makeBatch(keys[half:])
	defer bat2.Close()
	tae.DoAppend(bat2)

	// a duplicate key is refused
	dup := makeBatch(keys[8:9]) // index 8 is never deleted (2 mod 3)
	defer dup.Close()
	appendDup := func() {
		txn, rel := tae.GetRelation()
		err := rel.Append(ctx, dup)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry), "%v", err)
		require.NoError(t, txn.Rollback(ctx))
	}
	appendDup()

	// delete every third key by its value
	deleteThird := func(from int) {
		txn, rel := tae.GetRelation()
		for i := from; i < len(keys); i += 3 {
			if _, ok := want[keys[i]]; !ok {
				continue
			}
			require.NoError(t, rel.DeleteByFilter(ctx, handle.NewEQFilter(parse(keyType, keys[i]))))
			delete(want, keys[i])
		}
		require.NoError(t, txn.Commit(ctx))
	}
	deleteThird(0)

	check := func(what string) {
		txn, rel := tae.GetRelation()
		got := map[string]string{}
		testutil.ForEachColumnView(t, rel, 0, func(view *batch.BatchWithDeletes) error {
			for i := 0; i < view.Vecs[0].Length(); i++ {
				if view.Deletes.Contains(uint64(i)) {
					continue
				}
				k := types.ValueText(keyType, vector.GetAny(view.Vecs[0], i, false))
				got[k] = ""
			}
			return nil
		})
		require.Len(t, got, len(want), what)
		for k := range want {
			_, ok := got[k]
			require.True(t, ok, "%s: key %q missing", what, k)
		}
		// flags come back with their key, by a point lookup on the key
		for k, f := range want {
			v, isNull, err := rel.GetValueByFilter(ctx, handle.NewEQFilter(parse(keyType, k)), 1)
			require.NoError(t, err, "%s: %q", what, k)
			if f == "\x00" {
				require.True(t, isNull, "%s: %q", what, k)
			} else {
				require.False(t, isNull, "%s: %q", what, k)
				require.Equal(t, f, types.ValueText(flagType, v), "%s: %q", what, k)
			}
		}
		require.NoError(t, txn.Commit(ctx))
	}
	check("appended")

	tae.CompactBlocks(false)
	check("flushed")
	appendDup()
	deleteThird(1)
	objects := func() int {
		txn, rel := tae.GetRelation()
		defer func() { require.NoError(t, txn.Commit(ctx)) }()
		return len(testutil.GetAllBlockMetas(rel, false))
	}
	flushed := objects()
	tae.MergeBlocks(false)
	require.Less(t, objects(), flushed, "the merge merged objects")
	check("merged")
	appendDup()

	tae.Restart(ctx, &options.Options{})
	check("restarted")
	appendDup()

	// merged objects are sorted by the key's byte order
	txn, rel := tae.GetRelation()
	testutil.ForEachColumnView(t, rel, 0, func(view *batch.BatchWithDeletes) error {
		var texts []string
		for i := 0; i < view.Vecs[0].Length(); i++ {
			texts = append(texts, types.ValueText(keyType, vector.GetAny(view.Vecs[0], i, false)))
		}
		require.True(t, slices.IsSorted(texts), "%q", texts)
		return nil
	})
	require.NoError(t, txn.Commit(ctx))
}
