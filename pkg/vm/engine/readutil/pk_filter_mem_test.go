// Copyright 2022 Matrix Origin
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

package readutil

import (
	"fmt"
	"math"
	"strconv"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/assert"
)

func TestNewMemPKFilter_WithBF(t *testing.T) {
	tableDef := &plan.TableDef{
		Name: "test",
		Pkey: &plan.PrimaryKeyDef{
			Names: []string{"pk"},
		},
		Cols: []*plan.ColDef{
			{Name: "a", Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: catalog.IndexTablePrimaryColName, Seqnum: 1, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Seqnum: 2, Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}

	ts := types.MaxTs().ToTimestamp()
	packerPool := fileservice.NewPool(8, func() *types.Packer { return types.NewPacker() }, func(p *types.Packer) { p.Reset() }, func(p *types.Packer) { p.Close() })

	bf := bloomfilter.NewCBloomFilterWithProbability(100, 0.01)
	defer bf.Free()

	hint := engine.FilterHint{BF: bf}
	base := BasePKFilter{Op: function.EQUAL, Valid: true, Oid: types.T_int64, LB: types.EncodeFixed(int64(1))}

	filter, err := NewMemPKFilter(tableDef, ts, packerPool, base, hint)
	require.NoError(t, err)
	require.True(t, filter.HasBF)
	require.Equal(t, int16(1), filter.BFSeqNum)
}

func TestIvfEntriesMembershipUsesOriginPrimaryKey(t *testing.T) {
	tableDef := &plan.TableDef{
		Name:      "__mo_index_ivf_entries",
		TableType: catalog.SystemSI_IVFFLAT_TblType_Entries,
		Name2ColIndex: map[string]int32{
			"version": 0, "centroid": 1,
			catalog.SystemSI_IVFFLAT_TblCol_Entries_pk:    2,
			catalog.SystemSI_IVFFLAT_TblCol_Entries_entry: 3,
			catalog.CPrimaryKeyColName:                    4,
		},
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"version", "centroid", catalog.SystemSI_IVFFLAT_TblCol_Entries_pk},
			PkeyColName: catalog.CPrimaryKeyColName,
		},
		Cols: []*plan.ColDef{
			{Name: "version", Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "centroid", Seqnum: 1, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: catalog.SystemSI_IVFFLAT_TblCol_Entries_pk, Seqnum: 2, Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: catalog.SystemSI_IVFFLAT_TblCol_Entries_entry, Seqnum: 3, Typ: plan.Type{Id: int32(types.T_array_float32)}},
			{Name: catalog.CPrimaryKeyColName, Seqnum: 4, Typ: plan.Type{Id: int32(types.T_varchar)}},
		},
	}
	packerPool := fileservice.NewPool(1, func() *types.Packer { return types.NewPacker() }, func(p *types.Packer) { p.Reset() }, func(p *types.Packer) { p.Close() })
	member := bloomfilter.NewCBloomFilterWithProbability(8, 0.01)
	defer member.Free()
	filter, err := NewMemPKFilter(tableDef, types.MaxTs().ToTimestamp(), packerPool, BasePKFilter{}, engine.FilterHint{BF: member})
	require.NoError(t, err)
	require.Equal(t, int16(2), filter.BFSeqNum, "membership probes the source origin PK")

	mixin := withFilterMixin{tableDef: tableDef}
	mixin.filterState.hasBF = true
	mixin.tryUpdateColumns([]string{"version", "centroid", catalog.SystemSI_IVFFLAT_TblCol_Entries_pk, catalog.SystemSI_IVFFLAT_TblCol_Entries_entry, catalog.CPrimaryKeyColName})
	require.Equal(t, []uint16{4, 2}, mixin.filterState.seqnums)
	require.Equal(t, int32(4), mixin.filterState.pkSeqNum)

	// Physical copies may expose only the hidden composite key in Pkey.Names;
	// the source-key binding must still be retained.
	copied := *tableDef
	copied.Pkey = &plan.PrimaryKeyDef{Names: []string{catalog.CPrimaryKeyColName}, PkeyColName: catalog.CPrimaryKeyColName}
	copiedMixin := withFilterMixin{tableDef: &copied}
	copiedMixin.filterState.hasBF = true
	copiedMixin.tryUpdateColumns([]string{"version", "centroid", catalog.SystemSI_IVFFLAT_TblCol_Entries_pk, catalog.SystemSI_IVFFLAT_TblCol_Entries_entry, catalog.CPrimaryKeyColName})
	require.Equal(t, []uint16{4, 2}, copiedMixin.filterState.seqnums)
	require.Equal(t, int32(4), copiedMixin.filterState.pkSeqNum)

	for _, hasBF := range []bool{false, true} {
		physicalOnly := withFilterMixin{tableDef: &copied}
		physicalOnly.filterState.hasBF = hasBF
		physicalOnly.tryUpdateColumns([]string{catalog.CPrimaryKeyColName})
		require.Equal(t, []uint16{4}, physicalOnly.filterState.seqnums)
		require.Equal(t, int32(4), physicalOnly.filterState.pkSeqNum)
	}
}

func TestNewMemPKFilter_WithBF_FulltextTable(t *testing.T) {
	tableDef := &plan.TableDef{
		Name:      "__mo_index_secondary_fulltext",
		TableType: catalog.FullTextIndex_TblType,
		Pkey: &plan.PrimaryKeyDef{
			Names: []string{catalog.FakePrimaryKeyColName},
		},
		Cols: []*plan.ColDef{
			{Name: catalog.FullTextIndex_TabCol_Id, Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "pos", Seqnum: 1, Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "word", Seqnum: 2, Typ: plan.Type{Id: int32(types.T_varchar)}},
			{Name: catalog.FakePrimaryKeyColName, Seqnum: 3, Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}

	ts := types.MaxTs().ToTimestamp()
	packerPool := fileservice.NewPool(8, func() *types.Packer { return types.NewPacker() }, func(p *types.Packer) { p.Reset() }, func(p *types.Packer) { p.Close() })

	bf := bloomfilter.NewCBloomFilterWithProbability(100, 0.01)
	defer bf.Free()

	hint := engine.FilterHint{BF: bf}
	base := BasePKFilter{Op: function.EQUAL, Valid: true, Oid: types.T_int64, LB: types.EncodeFixed(int64(1))}

	filter, err := NewMemPKFilter(tableDef, ts, packerPool, base, hint)
	require.NoError(t, err)
	require.True(t, filter.HasBF)
	// Should use doc_id column (seqnum=0), not __mo_index_pri_col (absent)
	require.Equal(t, int16(0), filter.BFSeqNum)
}

func TestNewMemPKFilter_FulltextBFWithoutBasePKFilter(t *testing.T) {
	tableDef := &plan.TableDef{
		Name:      "__mo_index_secondary_fulltext",
		TableType: catalog.FullTextIndex_TblType,
		Pkey: &plan.PrimaryKeyDef{
			Names: []string{catalog.FakePrimaryKeyColName},
		},
		Cols: []*plan.ColDef{
			{Name: catalog.FullTextIndex_TabCol_Id, Seqnum: 7, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "word", Seqnum: 8, Typ: plan.Type{Id: int32(types.T_varchar)}},
			{Name: catalog.FakePrimaryKeyColName, Seqnum: 9, Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}
	packerPool := fileservice.NewPool(8, func() *types.Packer { return types.NewPacker() }, func(p *types.Packer) { p.Reset() }, func(p *types.Packer) { p.Close() })
	bf := bloomfilter.NewCBloomFilterWithProbability(100, 0.01)
	defer bf.Free()

	filter, err := NewMemPKFilter(
		tableDef,
		types.MaxTs().ToTimestamp(),
		packerPool,
		BasePKFilter{},
		engine.FilterHint{BF: bf},
	)
	require.NoError(t, err)
	require.False(t, filter.Valid(), "membership filtering is independent of PK predicate pruning")
	require.True(t, filter.HasBF)
	require.Equal(t, int16(7), filter.BFSeqNum)
}

func TestNewMemPKFilterPreservesMembershipOnPKFailOpen(t *testing.T) {
	tableDef := &plan.TableDef{
		Name: "test",
		Pkey: &plan.PrimaryKeyDef{
			Names: []string{"pk"},
		},
		Cols: []*plan.ColDef{
			{Name: "pk", Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: catalog.IndexTablePrimaryColName, Seqnum: 1, Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}
	packerPool := fileservice.NewPool(
		8,
		func() *types.Packer { return types.NewPacker() },
		func(packer *types.Packer) { packer.Reset() },
		func(packer *types.Packer) { packer.Close() },
	)
	bf := bloomfilter.NewCBloomFilterWithProbability(100, 0.01)
	defer bf.Free()
	hint := engine.FilterHint{Must: true, BF: bf}

	valid := BasePKFilter{
		Valid: true,
		Op:    function.EQUAL,
		Oid:   types.T_int64,
		LB:    types.EncodeFixed(int64(1)),
	}
	invalid := BasePKFilter{
		Valid: true,
		Op:    function.EQUAL,
		Oid:   types.T_int64,
		LB:    []byte{1},
	}

	for _, test := range []struct {
		name      string
		base      BasePKFilter
		wantValid bool
		wantSpecs int
	}{
		{name: "invalid atomic predicate", base: invalid},
		{
			name: "invalid first disjunct",
			base: BasePKFilter{Valid: true, Disjuncts: []BasePKFilter{invalid, valid}},
		},
		{
			name: "invalid disjunct after partial construction",
			base: BasePKFilter{Valid: true, Disjuncts: []BasePKFilter{valid, invalid}},
		},
		{
			name:      "valid disjuncts keep both filters",
			base:      BasePKFilter{Valid: true, Disjuncts: []BasePKFilter{valid, valid}},
			wantValid: true,
			wantSpecs: 2,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			filter, err := NewMemPKFilter(
				tableDef,
				types.MaxTs().ToTimestamp(),
				packerPool,
				test.base,
				hint,
			)
			require.NoError(t, err)
			require.Equal(t, test.wantValid, filter.Valid())
			require.Len(t, filter.Specs(), test.wantSpecs)
			require.Len(t, filter.disjuncts, test.wantSpecs)
			require.True(t, filter.HasBF)
			require.Equal(t, int16(1), filter.BFSeqNum)
			require.True(t, filter.Must())
			require.Same(t, bf, filter.FilterHint.BF)
		})
	}
}

func TestNewMemPKFilter(t *testing.T) {

	lb, ub := 10, 20

	lbUUID := encodeIntToUUID(int32(lb))
	ubUUID := encodeIntToUUID(int32(ub))

	baseFilters := []BasePKFilter{
		{Op: function.BETWEEN, Valid: true, Oid: types.T_bool, LB: types.EncodeFixed(false), UB: types.EncodeFixed(true)},
		{Op: function.BETWEEN, Valid: true, Oid: types.T_bit, LB: types.EncodeFixed(uint64(lb)), UB: types.EncodeFixed(uint64(ub))},
		{Op: function.BETWEEN, Valid: true, Oid: types.T_int8, LB: types.EncodeFixed(int8(lb)), UB: types.EncodeFixed(int8(ub))},
		{Op: function.BETWEEN, Valid: true, Oid: types.T_int16, LB: types.EncodeFixed(int16(lb)), UB: types.EncodeFixed(int16(ub))},
		{Op: function.BETWEEN, Valid: true, Oid: types.T_int32, LB: types.EncodeFixed(int32(lb)), UB: types.EncodeFixed(int32(ub))},
		{Op: function.BETWEEN, Valid: true, Oid: types.T_int64, LB: types.EncodeFixed(int64(lb)), UB: types.EncodeFixed(int64(ub))},
		{Op: function.BETWEEN, Valid: true, Oid: types.T_uint8, LB: types.EncodeFixed(uint8(lb)), UB: types.EncodeFixed(uint8(ub))},
		{Op: function.BETWEEN, Valid: true, Oid: types.T_uint16, LB: types.EncodeFixed(uint16(lb)), UB: types.EncodeFixed(uint16(ub))},
		{Op: function.BETWEEN, Valid: true, Oid: types.T_uint32, LB: types.EncodeFixed(uint32(lb)), UB: types.EncodeFixed(uint32(ub))},
		{Op: function.BETWEEN, Valid: true, Oid: types.T_uint64, LB: types.EncodeFixed(uint64(lb)), UB: types.EncodeFixed(uint64(ub))},
		{Op: function.BETWEEN, Valid: true, Oid: types.T_float32, LB: types.EncodeFixed(float32(lb)), UB: types.EncodeFixed(float32(ub))},
		{Op: function.BETWEEN, Valid: true, Oid: types.T_float64, LB: types.EncodeFixed(float64(lb)), UB: types.EncodeFixed(float64(ub))},
		{Op: function.BETWEEN, Valid: true, Oid: types.T_year, LB: types.EncodeFixed(types.MoYear(lb)), UB: types.EncodeFixed(types.MoYear(ub))},
		{Op: function.BETWEEN, Valid: true, Oid: types.T_varbinary, LB: []byte("a"), UB: []byte("z")},
		{Op: function.BETWEEN, Valid: true, Oid: types.T_enum, LB: types.EncodeFixed(types.Enum(lb)), UB: types.EncodeFixed(types.Enum(ub))},
		{Op: function.BETWEEN, Valid: true, Oid: types.T_uuid, LB: lbUUID[:], UB: ubUUID[:]},
		{Op: function.BETWEEN, Valid: true, Oid: types.T_blob, LB: types.EncodeFixed(int32(lb)), UB: types.EncodeFixed(int32(ub))},
	}

	tableDef := &plan.TableDef{
		Name: "test",
		Pkey: &plan.PrimaryKeyDef{
			Names: []string{"a"},
		},
		Cols: []*plan.ColDef{
			{
				Name: "a",
				Typ: plan.Type{
					Id: int32(types.T_int64),
				},
			},
		},
	}

	ts := types.MaxTs().ToTimestamp()
	packerPool := fileservice.NewPool(
		128,
		func() *types.Packer {
			return types.NewPacker()
		},
		func(packer *types.Packer) {
			packer.Reset()
		},
		func(packer *types.Packer) {
			packer.Close()
		},
	)

	for i := range baseFilters {
		tableDef.Cols[0].Typ.Id = int32(baseFilters[i].Oid)
		filter, err := NewMemPKFilter(
			tableDef,
			ts,
			packerPool,
			baseFilters[i],
			engine.FilterHint{},
		)

		if baseFilters[i].Oid != types.T_blob {
			assert.Nil(t, err)
			assert.True(t, filter.isValid)
			assert.Equal(t, function.BETWEEN, filter.op)
		}
	}
}

func TestMemPKFilter_FilterVector(t *testing.T) {
	lb, ub := 10, 20

	mp := mpool.MustNewZeroNoFixed()

	inVec := vector.NewVec(types.T_int32.ToType(), mp)
	vector.AppendFixed(inVec, int32(1), false, mp)
	vector.AppendFixed(inVec, int32(10), false, mp)
	vector.AppendFixed(inVec, int32(20), false, mp)
	vector.AppendFixed(inVec, int32(21), false, mp)

	prefixInVec := vector.NewVec(types.T_varchar.ToType(), mp)
	vector.AppendBytes(prefixInVec, []byte("aa"), false, mp)
	vector.AppendBytes(prefixInVec, []byte("bb"), false, mp)
	vector.AppendBytes(prefixInVec, []byte("cc"), false, mp)

	baseFilters := []BasePKFilter{
		{Op: function.BETWEEN, Valid: true, Oid: types.T_int32, LB: types.EncodeFixed(int32(lb)), UB: types.EncodeFixed(int32(ub))},
		{Op: RangeBothOpen, Valid: true, Oid: types.T_int32, LB: types.EncodeFixed(int32(lb)), UB: types.EncodeFixed(int32(ub))},
		{Op: RangeLeftOpen, Valid: true, Oid: types.T_int32, LB: types.EncodeFixed(int32(lb)), UB: types.EncodeFixed(int32(ub))},
		{Op: RangeRightOpen, Valid: true, Oid: types.T_int32, LB: types.EncodeFixed(int32(lb)), UB: types.EncodeFixed(int32(ub))},
		{Op: function.LESS_EQUAL, Valid: true, Oid: types.T_int32, LB: types.EncodeFixed(int32(ub))},
		{Op: function.IN, Valid: true, Oid: types.T_int32, Vec: inVec},
		{Op: function.PREFIX_IN, Valid: true, Oid: types.T_varchar, Vec: prefixInVec},
		{Op: function.PREFIX_EQ, Valid: true, Oid: types.T_varchar, LB: []byte("aa")},
		{Op: function.PREFIX_BETWEEN, Valid: true, Oid: types.T_varchar, LB: []byte("aa"), UB: []byte("bb")},
		{Op: PrefixRangeLeftOpen, Valid: true, Oid: types.T_varchar, LB: []byte("aa"), UB: []byte("bb")},
		{Op: PrefixRangeRightOpen, Valid: true, Oid: types.T_varchar, LB: []byte("aa"), UB: []byte("bb")},
		{Op: PrefixRangeBothOpen, Valid: true, Oid: types.T_varchar, LB: []byte("aa"), UB: []byte("bb")},
	}

	skipCnt := []int{
		2, // between
		4, // ()
		3, // (]
		3, // [)
		1, // <=
		3, // in
		0, // prefix in
		2, // prefix eq
		1, // prefix between [,]
		2, // prefix between (,]
		2, // prefix between [,)
		3, // prefix between (,)
	}

	vecs := make([]*vector.Vector, 0, len(baseFilters))
	for _, f := range baseFilters {
		if f.Op != function.PREFIX_IN && f.Op != function.PREFIX_EQ &&
			f.Op != function.PREFIX_BETWEEN && f.Op != PrefixRangeLeftOpen &&
			f.Op != PrefixRangeRightOpen && f.Op != PrefixRangeBothOpen {
			vec := vector.NewVec(types.T_int32.ToType(), mp)
			vector.AppendFixed[int32](vec, int32(9), false, mp)
			vector.AppendFixed[int32](vec, int32(10), false, mp)
			vector.AppendFixed[int32](vec, int32(11), false, mp)
			vector.AppendFixed[int32](vec, int32(19), false, mp)
			vector.AppendFixed[int32](vec, int32(20), false, mp)
			vector.AppendFixed[int32](vec, int32(21), false, mp)
			vecs = append(vecs, vec)
		} else {
			vec := vector.NewVec(types.T_varchar.ToType(), mp)
			vector.AppendBytes(vec, []byte("aaa"), false, mp)
			vector.AppendBytes(vec, []byte("bbb"), false, mp)
			vector.AppendBytes(vec, []byte("ccc"), false, mp)
			vecs = append(vecs, vec)
		}
	}

	tableDef := &plan.TableDef{
		Name: "test",
		Pkey: &plan.PrimaryKeyDef{
			Names: []string{"a"},
		},
		Cols: []*plan.ColDef{
			{
				Name: "a",
				Typ: plan.Type{
					Id: int32(types.T_int64),
				},
			},
		},
	}

	ts := types.MaxTs().ToTimestamp()
	packerPool := fileservice.NewPool(
		128,
		func() *types.Packer {
			return types.NewPacker()
		},
		func(packer *types.Packer) {
			packer.Reset()
		},
		func(packer *types.Packer) {
			packer.Close()
		},
	)

	var packer *types.Packer
	var skipMask objectio.Bitmap

	for i := range baseFilters {
		tableDef.Cols[0].Typ.Id = int32(baseFilters[i].Oid)
		filter, err := NewMemPKFilter(
			tableDef,
			ts,
			packerPool,
			baseFilters[i],
			engine.FilterHint{})
		assert.Nil(t, err)
		assert.True(t, filter.isValid)

		skipMask = objectio.GetReusableBitmap()
		put := packerPool.Get(&packer)

		filter.FilterVector(vecs[i], packer, &skipMask)
		put.Put()

		require.Equal(t, skipCnt[i], skipMask.Count(), filter.String())

		skipMask.Release()
	}
}

func TestMemPKFilterINWorkspaceRows(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	vec := vector.NewVec(types.T_int64.ToType(), mp)
	t.Cleanup(func() { vec.Free(mp) })
	for _, value := range []int64{9, -1, 3, 7, 3, 10} {
		require.NoError(t, vector.AppendFixed(vec, value, false, mp))
	}
	packer := types.NewPacker()
	t.Cleanup(packer.Close)
	var filter MemPKFilter
	filter.SetFullData(function.IN, true,
		EncodePrimaryKey(int64(7), packer), EncodePrimaryKey(int64(3), packer),
		EncodePrimaryKey(int64(-1), packer), EncodePrimaryKey(int64(3), packer))
	skip := objectio.GetReusableBitmap()
	t.Cleanup(skip.Release)
	filter.FilterVector(vec, packer, &skip)
	for row, wantSkip := range []bool{true, false, false, false, false, true} {
		require.Equal(t, wantSkip, skip.Contains(uint64(row)), "row %d", row)
	}
}

func TestMemPKFilterPrefixInScales(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	defer func() { require.Zero(t, mp.CurrNB()) }()

	tableDef := &plan.TableDef{
		Name: "test",
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"pk"},
			PkeyColName: "pk",
		},
		Cols: []*plan.ColDef{{
			Name: "pk",
			Typ:  plan.Type{Id: int32(types.T_varchar)},
		}},
	}
	packerPool := fileservice.NewPool(
		8,
		func() *types.Packer { return types.NewPacker() },
		func(packer *types.Packer) { packer.Reset() },
		func(packer *types.Packer) { packer.Close() },
	)

	for _, count := range []int{0, 1, 4, 5, 64, 1024} {
		t.Run(strconv.Itoa(count), func(t *testing.T) {
			prefixes := vector.NewVec(types.T_varchar.ToType(), mp)
			defer prefixes.Free(mp)
			for idx := 0; idx < count; idx++ {
				require.NoError(t, vector.AppendBytes(prefixes, []byte(fmt.Sprintf("p%04d", idx)), false, mp))
			}

			filter, err := NewMemPKFilter(
				tableDef,
				types.MaxTs().ToTimestamp(),
				packerPool,
				BasePKFilter{Valid: true, Op: function.PREFIX_IN, Oid: types.T_varchar, Vec: prefixes},
				engine.FilterHint{},
			)
			require.NoError(t, err)
			require.True(t, filter.Valid())

			input := vector.NewVec(types.T_varchar.ToType(), mp)
			defer input.Free(mp)
			require.NoError(t, vector.AppendBytes(input, []byte("p0000-tail"), false, mp))
			last := max(count-1, 0)
			require.NoError(t, vector.AppendBytes(input, []byte(fmt.Sprintf("p%04d-tail", last)), false, mp))
			require.NoError(t, vector.AppendBytes(input, []byte("miss"), false, mp))

			packer := types.NewPacker()
			defer packer.Close()
			skipMask := objectio.GetReusableBitmap()
			defer skipMask.Release()
			filter.FilterVector(input, packer, &skipMask)

			wantSkipped := 1
			if count == 0 {
				wantSkipped = 3
			}
			require.Equal(t, wantSkipped, skipMask.Count())
		})
	}

	t.Run("overlap duplicate and empty", func(t *testing.T) {
		for _, test := range []struct {
			name        string
			prefixes    []string
			wantSkipped int
		}{
			{name: "overlap", prefixes: []string{"ab", "a", "b", "a"}, wantSkipped: 1},
			{name: "empty prefix", prefixes: []string{"z", ""}, wantSkipped: 0},
		} {
			t.Run(test.name, func(t *testing.T) {
				prefixes := vector.NewVec(types.T_varchar.ToType(), mp)
				defer prefixes.Free(mp)
				for _, prefix := range test.prefixes {
					require.NoError(t, vector.AppendBytes(prefixes, []byte(prefix), false, mp))
				}
				filter, err := NewMemPKFilter(
					tableDef,
					types.MaxTs().ToTimestamp(),
					packerPool,
					BasePKFilter{Valid: true, Op: function.PREFIX_IN, Oid: types.T_varchar, Vec: prefixes},
					engine.FilterHint{},
				)
				require.NoError(t, err)

				input := vector.NewVec(types.T_varchar.ToType(), mp)
				defer input.Free(mp)
				for _, value := range []string{"ax", "abx", "bx", "cx"} {
					require.NoError(t, vector.AppendBytes(input, []byte(value), false, mp))
				}
				packer := types.NewPacker()
				defer packer.Close()
				skipMask := objectio.GetReusableBitmap()
				defer skipMask.Release()
				filter.FilterVector(input, packer, &skipMask)
				require.Equal(t, test.wantSkipped, skipMask.Count())
			})
		}
	})
}

func TestMemPKFilterDisjunctsAndConcurrentRead(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	defer func() { require.Zero(t, mp.CurrNB()) }()
	tableDef := &plan.TableDef{
		Name: "test",
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"pk"},
			PkeyColName: "pk",
		},
		Cols: []*plan.ColDef{{Name: "pk", Typ: plan.Type{Id: int32(types.T_int64)}}},
	}
	packerPool := fileservice.NewPool(
		8,
		func() *types.Packer { return types.NewPacker() },
		func(packer *types.Packer) { packer.Reset() },
		func(packer *types.Packer) { packer.Close() },
	)
	filter, err := NewMemPKFilter(
		tableDef,
		types.MaxTs().ToTimestamp(),
		packerPool,
		BasePKFilter{
			Valid: true,
			Disjuncts: []BasePKFilter{
				{Valid: true, Op: function.EQUAL, Oid: types.T_int64, LB: types.EncodeFixed(int64(1))},
				{Valid: true, Op: function.BETWEEN, Oid: types.T_int64, LB: types.EncodeFixed(int64(4)), UB: types.EncodeFixed(int64(6))},
			},
		},
		engine.FilterHint{},
	)
	require.NoError(t, err)
	require.True(t, filter.Valid())
	require.Len(t, filter.Specs(), 2)

	input := vector.NewVec(types.T_int64.ToType(), mp)
	defer input.Free(mp)
	for value := int64(0); value < 10; value++ {
		require.NoError(t, vector.AppendFixed(input, value, false, mp))
	}

	const readers = 16
	errs := make(chan int, readers)
	var wg sync.WaitGroup
	for range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			packer := types.NewPacker()
			defer packer.Close()
			skipMask := objectio.GetReusableBitmap()
			defer skipMask.Release()
			filter.FilterVector(input, packer, &skipMask)
			if skipMask.Count() != 6 {
				errs <- skipMask.Count()
			}
		}()
	}
	wg.Wait()
	close(errs)
	for count := range errs {
		require.Equal(t, 6, count)
	}

	t.Run("invalid branch fails open", func(t *testing.T) {
		invalid, err := NewMemPKFilter(
			tableDef,
			types.MaxTs().ToTimestamp(),
			packerPool,
			BasePKFilter{
				Valid: true,
				Disjuncts: []BasePKFilter{
					{Valid: true, Op: function.EQUAL, Oid: types.T_int64, LB: types.EncodeFixed(int64(1))},
					{Valid: true, Op: function.EQUAL, Oid: types.T_int64, LB: []byte{1}},
				},
			},
			engine.FilterHint{},
		)
		require.NoError(t, err)
		require.False(t, invalid.Valid())
		require.Empty(t, invalid.Specs())
	})
}

func TestPKFiltersUseSameFailOpenValidation(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	packerPool := fileservice.NewPool(
		8,
		func() *types.Packer { return types.NewPacker() },
		func(packer *types.Packer) { packer.Reset() },
		func(packer *types.Packer) { packer.Close() },
	)
	ts := types.MaxTs().ToTimestamp()

	makeTable := func(oid types.T) *plan.TableDef {
		return &plan.TableDef{
			Name: "test",
			Pkey: &plan.PrimaryKeyDef{Names: []string{"pk"}, PkeyColName: "pk"},
			Cols: []*plan.ColDef{{
				Name: "pk",
				Typ:  plan.Type{Id: int32(oid)},
			}},
		}
	}
	assertFailOpen := func(t *testing.T, tableOID types.T, base BasePKFilter) {
		t.Helper()
		block, err := ConstructBlockPKFilter(false, base, nil)
		require.NoError(t, err)
		require.False(t, block.Valid)
		require.Nil(t, block.SortedSearchFunc)
		require.Nil(t, block.UnSortedSearchFunc)

		memory, err := NewMemPKFilter(makeTable(tableOID), ts, packerPool, base, engine.FilterHint{})
		require.NoError(t, err)
		require.False(t, memory.Valid())
	}

	t.Run("IN type mismatch", func(t *testing.T) {
		values := vector.NewVec(types.T_varchar.ToType(), mp)
		require.NoError(t, vector.AppendBytes(values, []byte("1"), false, mp))
		defer values.Free(mp)
		assertFailOpen(t, types.T_int64, BasePKFilter{
			Valid: true,
			Op:    function.IN,
			Oid:   types.T_int64,
			Vec:   values,
		})
	})

	t.Run("PREFIX_IN type mismatch", func(t *testing.T) {
		values := vector.NewVec(types.T_varbinary.ToType(), mp)
		require.NoError(t, vector.AppendBytes(values, []byte("prefix"), false, mp))
		defer values.Free(mp)
		assertFailOpen(t, types.T_varchar, BasePKFilter{
			Valid: true,
			Op:    function.PREFIX_IN,
			Oid:   types.T_varchar,
			Vec:   values,
		})
	})

	t.Run("PREFIX_IN null fails open", func(t *testing.T) {
		values := vector.NewVec(types.T_varchar.ToType(), mp)
		require.NoError(t, vector.AppendBytes(values, nil, true, mp))
		defer values.Free(mp)
		assertFailOpen(t, types.T_varchar, BasePKFilter{
			Valid: true,
			Op:    function.PREFIX_IN,
			Oid:   types.T_varchar,
			Vec:   values,
		})
	})

	for _, test := range []struct {
		name string
		oid  types.T
		add  func(*vector.Vector)
		lb   []byte
		inf  []byte
	}{
		{
			name: "float32",
			oid:  types.T_float32,
			add: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixedList(vec, []float32{1, float32(math.NaN())}, nil, mp))
			},
			lb:  types.EncodeFixed(float32(math.NaN())),
			inf: types.EncodeFixed(float32(math.Inf(1))),
		},
		{
			name: "float64",
			oid:  types.T_float64,
			add: func(vec *vector.Vector) {
				require.NoError(t, vector.AppendFixedList(vec, []float64{1, math.NaN()}, nil, mp))
			},
			lb:  types.EncodeFixed(math.NaN()),
			inf: types.EncodeFixed(math.Inf(1)),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			assertFailOpen(t, test.oid, BasePKFilter{
				Valid: true,
				Op:    function.GREAT_EQUAL,
				Oid:   test.oid,
				LB:    test.lb,
			})

			values := vector.NewVec(test.oid.ToType(), mp)
			test.add(values)
			defer values.Free(mp)
			assertFailOpen(t, test.oid, BasePKFilter{
				Valid: true,
				Op:    function.IN,
				Oid:   test.oid,
				Vec:   values,
			})

			infinity := BasePKFilter{
				Valid: true,
				Op:    function.GREAT_EQUAL,
				Oid:   test.oid,
				LB:    test.inf,
			}
			sorted, unsorted, err := buildBlockPKSearchFuncs(infinity)
			require.NoError(t, err)
			require.NotNil(t, sorted)
			require.NotNil(t, unsorted)
			memory, err := NewMemPKFilter(makeTable(test.oid), ts, packerPool, infinity, engine.FilterHint{})
			require.NoError(t, err)
			require.True(t, memory.Valid())
		})
	}

	require.Zero(t, mp.CurrNB())
}

var benchmarkMemPKFilterMatches int

func BenchmarkMemPKFilterPrefixIn(b *testing.B) {
	packer := types.NewPacker()
	defer packer.Close()

	for _, prefixCount := range []int{4, 64, 1024} {
		b.Run(strconv.Itoa(prefixCount), func(b *testing.B) {
			prefixes := make([][]byte, 0, prefixCount)
			for idx := 0; idx < prefixCount; idx++ {
				encoded := EncodePrimaryKey(fmt.Sprintf("p%04d", idx), packer)
				prefixes = append(prefixes, encoded[:len(encoded)-1])
			}
			var filter MemPKFilter
			filter.SetFullData(function.PREFIX_IN, true, prefixes...)

			keys := make([][]byte, 8192)
			for idx := range keys {
				keys[idx] = EncodePrimaryKey(fmt.Sprintf("p%04d-tail", idx%(prefixCount*2)), packer)
			}
			b.ReportAllocs()
			b.ResetTimer()
			matched := 0
			for range b.N {
				for idx := range keys {
					if filter.matches(keys[idx]) {
						matched++
					}
				}
			}
			benchmarkMemPKFilterMatches = matched
		})
	}
}

func TestMemPKFilterINConcurrentFirstUseAndReplacement(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	input := vector.NewVec(types.T_int64.ToType(), mp)
	t.Cleanup(func() { input.Free(mp) })
	for _, value := range []int64{1, 2, 2, 3} {
		require.NoError(t, vector.AppendFixed(input, value, false, mp))
	}
	packer := types.NewPacker()
	t.Cleanup(packer.Close)
	var filter MemPKFilter
	filter.SetFullData(function.IN, true, EncodePrimaryKey(int64(2), packer))
	require.Nil(t, filter.lookup.set)
	// Value copies share a holder; all first probes race at the same barrier.
	require.False(t, filter.MayMatchKeyRange(EncodePrimaryKey(int64(99), packer), EncodePrimaryKey(int64(100), packer)))
	require.Nil(t, filter.lookup.set, "range pruning must not initialize workspace lookup")
	var equal MemPKFilter
	equal.SetFullData(function.EQUAL, false, EncodePrimaryKey(int64(1), packer))
	copied := MemPKFilter{disjuncts: []MemPKFilter{filter, equal}}
	start := make(chan struct{})
	counts := make(chan int, 16)
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p := types.NewPacker()
			defer p.Close()
			skip := objectio.GetReusableBitmap()
			defer skip.Release()
			<-start
			copied.FilterVector(input, p, &skip)
			signature := 0
			for row := 0; row < input.Length(); row++ {
				if skip.Contains(uint64(row)) {
					signature |= 1 << row
				}
			}
			counts <- signature
		}()
	}
	close(start)
	wg.Wait()
	close(counts)
	for count := range counts {
		require.Equal(t, 8, count, "only row 3 lies outside IN(2) OR =1")
	}
	old := filter.lookup
	require.Len(t, old.set, 1)
	filter.SetFullData(function.IN, true, EncodePrimaryKey(int64(1), packer))
	require.NotSame(t, old, filter.lookup)
	require.Nil(t, filter.lookup.set)
	skip := objectio.GetReusableBitmap()
	defer skip.Release()
	filter.FilterVector(input, packer, &skip)
	require.Equal(t, 3, skip.Count())
	filter.SetFullData(function.IN, true)
	require.Nil(t, filter.lookup)
	skip.Clear()
	filter.FilterVector(input, packer, &skip)
	require.Equal(t, 4, skip.Count())
}

// The readers of one scan share the encoded keys, and nothing else: each has
// the filter it would have built alone, its own membership hint and its own
// exact-hit flag.
func TestSharedMemPKFilter(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	in := vector.NewVec(types.T_int64.ToType(), mp)
	defer in.Free(mp)
	for _, v := range []int64{9, 2, 5, 2} {
		require.NoError(t, vector.AppendFixed(in, v, false, mp))
	}
	tableDef := &plan.TableDef{
		Name: "test",
		Pkey: &plan.PrimaryKeyDef{Names: []string{"pk"}, PkeyColName: "pk"},
		Cols: []*plan.ColDef{
			{Name: "pk", Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: catalog.IndexTablePrimaryColName, Seqnum: 1, Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}
	ts := types.MaxTs().ToTimestamp()
	packers := newTestPackerPool()
	equal := BasePKFilter{Op: function.EQUAL, Valid: true, Oid: types.T_int64, LB: types.EncodeFixed(int64(1))}
	inList := BasePKFilter{Op: function.IN, Valid: true, Oid: types.T_int64, Vec: in}
	for name, base := range map[string]BasePKFilter{
		"equal":   equal,
		"in":      inList,
		"or":      {Valid: true, Oid: types.T_int64, Disjuncts: []BasePKFilter{equal, inList}},
		"invalid": {},
	} {
		t.Run(name, func(t *testing.T) {
			bf := bloomfilter.NewCBloomFilterWithProbability(100, 0.01)
			defer bf.Free()
			hints := []engine.FilterHint{{BF: bf}, {}, {BF: bf, Must: true}}
			var shared SharedMemPKFilter
			got := make([]MemPKFilter, len(hints))
			for i, hint := range hints {
				want, err := NewMemPKFilter(tableDef, ts, packers, base, hint)
				require.NoError(t, err)
				got[i], err = shared.reader(tableDef, ts, packers, base, hint)
				require.NoError(t, err)
				require.Equal(t, want.Valid(), got[i].Valid())
				require.Equal(t, want.TS, got[i].TS)
				require.Equal(t, want.Specs(), got[i].Specs())
				require.Equal(t, want.HasBF, got[i].HasBF)
				require.Equal(t, want.BFSeqNum, got[i].BFSeqNum)
				require.Equal(t, want.FilterHint, got[i].FilterHint)
				if want.Valid() {
					first, specs := got[0].Specs(), got[i].Specs()
					for j := range specs {
						require.Same(t, &first[j].Keys[0], &specs[j].Keys[0], "the keys are encoded once")
					}
				}
			}
			if got[0].RecordExactHit() {
				_, hit := got[1].Exact()
				require.False(t, hit, "a hit belongs to one reader")
			}
		})
	}

	// No shared filter: each reader encodes its own keys.
	var none *SharedMemPKFilter
	one, err := none.reader(tableDef, ts, packers, inList, engine.FilterHint{})
	require.NoError(t, err)
	two, err := none.reader(tableDef, ts, packers, inList, engine.FilterHint{})
	require.NoError(t, err)
	require.Equal(t, one.Keys(), two.Keys())
	require.NotSame(t, &one.Keys()[0], &two.Keys()[0])
}

func TestMemPKFilterSignedZero(t *testing.T) {
	checkSignedZeroFilter[float32](t, types.T_float32)
	checkSignedZeroFilter[float64](t, types.T_float64)
}

func checkSignedZeroFilter[T float32 | float64](t *testing.T, oid types.T) {
	t.Helper()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	packer := types.NewPacker()
	defer packer.Close()
	pool := newTestPackerPool()
	table := &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "id"},
		Cols: []*plan.ColDef{{Name: "id", Typ: oid.ToType().PlanType()}},
	}
	neg := T(math.Copysign(0, -1))
	rows := vector.NewVec(oid.ToType(), mp)
	defer rows.Free(mp)
	require.NoError(t, vector.AppendFixedList(rows, []T{-1, neg, 0, 1}, nil, mp))
	check := func(base BasePKFilter, want []int) {
		t.Helper()
		base.Valid, base.Oid = true, oid
		f, err := NewMemPKFilter(table, types.MaxTs().ToTimestamp(), pool, base, engine.FilterHint{})
		require.NoError(t, err)
		require.True(t, f.Valid())
		skip := objectio.GetReusableBitmap()
		defer skip.Release()
		f.FilterVector(rows, packer, &skip)
		var got []int
		for i := 0; i < rows.Length(); i++ {
			if !skip.Contains(uint64(i)) {
				got = append(got, i)
			}
		}
		require.Equal(t, want, got, "type %v op %d", oid, base.Op)
		if base.Op == function.EQUAL {
			require.Len(t, f.PointKeys(), len(want))
			require.Equal(t, len(want) == 1, f.RecordExactHit())
		}
	}
	check(BasePKFilter{Op: function.EQUAL, LB: types.EncodeFixed(T(1))}, []int{3})
	for _, z := range []T{0, neg} {
		bound := types.EncodeFixed(z)
		check(BasePKFilter{Op: function.EQUAL, LB: bound}, []int{1, 2})
		check(BasePKFilter{Op: function.LESS_THAN, LB: bound}, []int{0})
		check(BasePKFilter{Op: function.LESS_EQUAL, LB: bound}, []int{0, 1, 2})
		check(BasePKFilter{Op: function.GREAT_THAN, LB: bound}, []int{3})
		check(BasePKFilter{Op: function.GREAT_EQUAL, LB: bound}, []int{1, 2, 3})
		check(BasePKFilter{Op: function.BETWEEN, LB: bound, UB: bound}, []int{1, 2})
		check(BasePKFilter{Op: RangeLeftOpen, LB: bound, UB: types.EncodeFixed(T(1))}, []int{3})
		check(BasePKFilter{Op: RangeRightOpen, LB: types.EncodeFixed(T(-1)), UB: bound}, []int{0})
		in := vector.NewVec(oid.ToType(), mp)
		defer in.Free(mp)
		require.NoError(t, vector.AppendFixedList(in, []T{z, 1}, nil, mp))
		check(BasePKFilter{Op: function.IN, Vec: in}, []int{1, 2, 3})
		require.Equal(t, 2, in.Length())
		require.NoError(t, vector.AppendFixed(in, -z, false, mp))
		check(BasePKFilter{Op: function.IN, Vec: in}, []int{1, 2, 3})
	}
}

func TestFloatPKBloomSignedZero(t *testing.T) {
	checkZeroBloom[float32](t, types.T_float32)
	checkZeroBloom[float64](t, types.T_float64)
}

func checkZeroBloom[T float32 | float64](t *testing.T, oid types.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	typ := oid.ToType().PlanType()
	table := &plan.TableDef{
		Cols:          []*plan.ColDef{{Name: "id", Primary: true, Typ: typ}},
		Name2ColIndex: map[string]int32{"id": 0},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id"},
	}
	col := NewColumnExpr(0, typ, "id")
	for _, z := range []T{0, T(math.Copysign(0, -1))} {
		// Only the opposite sign exists in this block.
		rows := vector.NewVec(oid.ToType(), mp)
		require.NoError(t, vector.AppendFixed(rows, -z, false, mp))
		bf, err := index.NewBloomFilter(rows, nil, nil, nil)
		rows.Free(mp)
		require.NoError(t, err)
		data, err := bf.Marshal()
		require.NoError(t, err)
		hdr := objectio.BuildBlockIndex(1)
		hdr.SetBlockCount(1)
		hdr.SetBlockMetaPos(0, uint32(len(hdr)), uint32(len(data)))
		bloom := objectio.BloomFilter(append(hdr, data...))
		block := objectio.BuildMetaData(1, 1).GetBlockMeta(0)
		zm := index.NewZM(oid, 0)
		index.UpdateZM(zm, types.EncodeFixed(-z))
		block.MustGetColumn(0).SetZoneMap(zm)
		literal := &plan.Expr{Typ: typ, Expr: &plan.Expr_Fold{Fold: &plan.FoldVal{IsConst: true, Data: types.EncodeFixed(z)}}}
		for _, expr := range []*plan.Expr{
			foldedFunction("=", []*plan.Expr{col, literal}),
			MakeInExprForTest(col, []T{z, 1}, oid, mp),
		} {
			_, _, _, probe, _, ok, _ := CompileFilterExpr(expr, table, nil)
			require.True(t, ok)
			stop, keep, err := probe(0, block, bloom)
			require.NoError(t, err)
			require.False(t, stop)
			require.True(t, keep)
		}
	}
}
