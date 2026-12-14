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

package compile

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// siriusDecoder is a native input that decodes every published lease the way
// Sirius reads it (src/embedding/input.cpp), into one string per row and
// column: a string's text, a fixed value's bytes in hex, or "NULL".
type siriusDecoder struct {
	siriusBatchRecorder
	t       *testing.T
	columns []SiriusReadColumn
	mu      sync.Mutex
	rows    [][]string
	leases  [][]SiriusInputVector
}

func newSiriusDecoder(t *testing.T, columns []SiriusReadColumn) *siriusDecoder {
	d := &siriusDecoder{t: t, columns: columns}
	d.onPublish = func(rows uint32, vs []SiriusInputVector) error {
		d.mu.Lock()
		defer d.mu.Unlock()
		lease := make([]SiriusInputVector, len(vs))
		for i, v := range vs {
			lease[i] = SiriusInputVector{Class: v.Class, Data: append([]byte(nil), v.Data...), Area: append([]byte(nil), v.Area...)}
		}
		d.leases = append(d.leases, lease)
		for r := 0; r < int(rows); r++ {
			row := make([]string, len(vs))
			for c, v := range vs {
				row[c] = d.value(c, v, r)
			}
			d.rows = append(d.rows, row)
		}
		return nil
	}
	return d
}

func (d *siriusDecoder) value(c int, v SiriusInputVector, r int) string {
	typ := types.T(d.columns[c].Type.Id).ToType()
	width, err := siriusElementSize(typ.Oid)
	require.NoError(d.t, err)
	if v.Class == 1 {
		r = 0
	}
	if v.Class == 2 || (r/8 < len(v.Nulls) && v.Nulls[r/8]&(1<<(r%8)) != 0) {
		return "NULL"
	}
	u32 := func(b []byte, at int) int { return int(binary.LittleEndian.Uint32(b[at:])) }
	fixed := func(b []byte) string { return hex.EncodeToString(b) }
	switch v.Class {
	case siriusVectorStringOffsets:
		return string(v.Area[u32(v.Data, r*4):u32(v.Data, r*4+4)])
	case siriusVectorDict:
		code := int(v.Data[r])
		if !typ.IsVarlen() {
			require.Less(d.t, code, len(v.Area)/width, "a non-NULL code names an entry")
			return fixed(v.Area[code*width : (code+1)*width])
		}
		require.Less(d.t, code, u32(v.Area, 0)/4-1, "a non-NULL code names an entry")
		return string(v.Area[u32(v.Area, code*4):u32(v.Area, code*4+4)])
	}
	value := v.Data[r*width : (r+1)*width]
	if !typ.IsVarlen() {
		return fixed(value)
	}
	if value[0] <= types.VarlenaInlineSize {
		return string(value[1 : 1+value[0]])
	}
	return string(v.Area[u32(value, 4) : u32(value, 4)+u32(value, 8)])
}

// siriusDictVector dictionary-encodes src into a vector of mp, owned, or, with
// borrowed, lent the way the memory cache lends one: read-only, with its
// flatten charged to mp.
func siriusDictVector(t *testing.T, src *vector.Vector, mp *mpool.MPool, borrowed bool) *vector.Vector {
	if !borrowed {
		v := vector.NewVec(*src.GetType(), mp)
		ok, err := vector.EncodeDict(v, src, mp)
		require.NoError(t, err)
		require.True(t, ok)
		return v
	}
	cache := mpool.MustNewZero()
	dict := vector.NewVec(*src.GetType(), cache)
	ok, err := vector.EncodeDict(dict, src, cache)
	require.NoError(t, err)
	require.True(t, ok)
	bs, err := dict.MarshalBinary()
	require.NoError(t, err)
	dict.Free(cache)
	v := new(vector.Vector)
	require.NoError(t, v.UnmarshalBinary(bs))
	v.ChargeFlattenTo(mp)
	return v
}

// siriusDictBatch builds rows of (int64 n, varchar s, RuneX CHAR(4) s) from
// n(row) and s(row); row%11 == 5 is NULL in every column. With coded, every
// column is dictionary-coded: the first two owned, the RuneX one borrowed.
func siriusDictBatch(t *testing.T, mp *mpool.MPool, rows int, n func(int) int64, s func(int) string, coded bool) *batch.Batch {
	char4, ok := types.NewRuneType(4, false, types.CharsetUTF8)
	require.True(t, ok)
	parse, err := types.ParseAnyFunc(char4, types.TextParseOptions{})
	require.NoError(t, err)
	flat := []*vector.Vector{
		vector.NewVec(types.T_int64.ToType(), mp),
		vector.NewVec(types.T_varchar.ToType(), mp),
		vector.NewVec(char4, mp),
	}
	for row := range rows {
		null := row%11 == 5
		require.NoError(t, vector.AppendFixed(flat[0], n(row), null, mp))
		require.NoError(t, vector.AppendBytes(flat[1], []byte(s(row)), null, mp))
		value, err := parse(s(row))
		require.NoError(t, err)
		require.NoError(t, vector.AppendAny(flat[2], value, null, mp))
	}
	bat := batch.NewWithSize(3)
	bat.SetRowCount(rows)
	for i, v := range flat {
		if coded {
			bat.Vecs[i] = siriusDictVector(t, v, mp, i == 2)
			v.Free(mp)
		} else {
			bat.Vecs[i] = v
		}
	}
	return bat
}

var siriusDictColumns = []SiriusReadColumn{
	{Type: planpb.Type{Id: int32(types.T_int64)}},
	{Type: planpb.Type{Id: int32(types.T_varchar)}},
	{Type: planpb.Type{Id: int32(types.T_char), Width: 4}},
}

// siriusPublish sends bats through a coalescer the way the reader does, and
// returns what Sirius decodes.
func siriusPublish(t *testing.T, mp *mpool.MPool, dict bool, bats ...*batch.Batch) *siriusDecoder {
	decoder := newSiriusDecoder(t, siriusDictColumns)
	coalescer := newSiriusCoalescer(mp, 1, siriusDictColumns, dict)
	defer coalescer.free()
	for _, bat := range bats {
		published, free, err := siriusRuneText(bat, mp, dict)
		require.NoError(t, err)
		require.NoError(t, coalescer.add(t.Context(), decoder, published))
		free()
	}
	require.NoError(t, coalescer.flush(t.Context(), decoder))
	return decoder
}

func siriusClasses(vs []SiriusInputVector) []int {
	classes := make([]int, len(vs))
	for i, v := range vs {
		classes[i] = int(v.Class)
	}
	return classes
}

// Batches whose dictionaries differ merge into one coded lease per column,
// and decode to the rows the flat publication decodes to.
func TestSiriusCoalescerMergesDictionaries(t *testing.T) {
	proc := testutil.NewProcess(t)
	mp := proc.Mp()
	before := mp.CurrNB()
	const rows = 301
	words := []string{"AIR", "MAIL", "SHIP", "TRK", "RAIL", "FOB", "REG", "ÄÖÜ"}
	// Each batch's dictionary is a different window of words: the shard
	// dictionary grows and remaps every batch's codes.
	batches := func(coded bool) []*batch.Batch {
		out := make([]*batch.Batch, 0, 3)
		for b := range 3 {
			out = append(out, siriusDictBatch(t, mp, rows,
				func(row int) int64 { return int64(1000*b + row%3) },
				func(row int) string { return words[(b*2+row%4)%len(words)] }, coded))
		}
		return out
	}
	flat, coded := batches(false), batches(true)
	want := siriusPublish(t, mp, false, flat...)
	got := siriusPublish(t, mp, true, coded...)
	require.Equal(t, want.rows, got.rows)
	require.Len(t, got.leases, 1)
	require.Equal(t, []int{siriusVectorDict, siriusVectorDict, siriusVectorDict}, siriusClasses(got.leases[0]))
	require.Equal(t, 3*3*8, len(got.leases[0][0].Area), "nine distinct int64 entries")
	require.Equal(t, 3*rows, len(got.leases[0][1].Data), "one code per row")

	// Without the capability every column is published flat.
	old := siriusPublish(t, mp, false, coded...)
	require.Equal(t, want.rows, old.rows)
	require.Equal(t, []int{0, siriusVectorStringOffsets, siriusVectorStringOffsets}, siriusClasses(old.leases[0]))
	for _, bat := range append(flat, coded...) {
		bat.Clean(mp)
	}
	require.Equal(t, before, mp.CurrNB(), "dictionaries, text and flattens are freed")
}

// A coded column publishes early when a flat batch arrives or its dictionary
// would outgrow 256 entries; a coded batch joining a flat column is expanded.
func TestSiriusCoalescerSwitchesBetweenCodedAndFlat(t *testing.T) {
	proc := testutil.NewProcess(t)
	mp := proc.Mp()
	before := mp.CurrNB()
	small := func(coded bool) *batch.Batch {
		return siriusDictBatch(t, mp, 200,
			func(row int) int64 { return int64(row % 3) },
			func(row int) string { return fmt.Sprint(row % 2) }, coded)
	}
	// 200 distinct values per batch: two such dictionaries need 400 codes.
	wide := func(base int) *batch.Batch {
		return siriusDictBatch(t, mp, 200*50+1,
			func(row int) int64 { return int64(base + row%200) },
			func(row int) string { return fmt.Sprint(base + row%200) }, true)
	}
	for _, tc := range []struct {
		name    string
		batches []*batch.Batch
		classes [][]int
	}{
		{"flat after coded", []*batch.Batch{small(true), small(false)}, [][]int{{4, 4, 4}, {0, 3, 3}}},
		{"coded after flat", []*batch.Batch{small(false), small(true)}, [][]int{{0, 3, 3}}},
		{"dictionary overflow", []*batch.Batch{wide(0), wide(1000)}, [][]int{{4, 4, 4}, {4, 4, 4}}},
		{"dictionary within 256", []*batch.Batch{wide(0), wide(50)}, [][]int{{4, 4, 4}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var flat []*batch.Batch
			for _, bat := range tc.batches {
				f := batch.NewWithSize(len(bat.Vecs))
				for i, v := range bat.Vecs {
					var err error
					f.Vecs[i], err = v.CloneWindow(0, bat.RowCount(), mp)
					require.NoError(t, err)
					require.NoError(t, f.Vecs[i].Flatten())
				}
				f.SetRowCount(bat.RowCount())
				flat = append(flat, f)
			}
			want := siriusPublish(t, mp, false, flat...)
			got := siriusPublish(t, mp, true, tc.batches...)
			require.Equal(t, want.rows, got.rows)
			var classes [][]int
			for _, lease := range got.leases {
				classes = append(classes, siriusClasses(lease))
			}
			require.Equal(t, tc.classes, classes)
			for _, bat := range append(flat, tc.batches...) {
				bat.Clean(mp)
			}
		})
	}
	require.Equal(t, before, mp.CurrNB())
}
