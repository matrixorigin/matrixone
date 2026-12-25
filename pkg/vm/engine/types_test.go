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

package engine

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/stretchr/testify/require"
)

func TestConstraintDefMarshalBinaryWireCompatibility(t *testing.T) {
	constraint := &ConstraintDef{Cts: []Constraint{
		&IndexDef{Indexes: []*plan.IndexDef{{
			IdxId:          "idx-id",
			IndexName:      "idx_name",
			Parts:          []string{"id", "name"},
			IndexTableName: "__mo_index_idx_name",
			Unique:         true,
			TableExist:     true,
			Visible:        true,
		}}},
		&RefChildTableDef{Tables: []uint64{7, 11}},
		&ForeignKeyDef{Fkeys: []*plan.ForeignKeyDef{{
			Name:        "fk_parent",
			Cols:        []uint64{2},
			ForeignTbl:  42,
			ForeignCols: []uint64{1},
			OnDelete:    plan.ForeignKeyDef_SET_NULL,
			OnUpdate:    plan.ForeignKeyDef_CASCADE,
		}}},
		&PrimaryKeyDef{Pkey: &plan.PrimaryKeyDef{
			PkeyColId:   1,
			PkeyColName: "id",
			Names:       []string{"id"},
		}},
		&StreamConfigsDef{Configs: []*plan.Property{{Key: "k", Value: "v"}}},
	}}

	want, err := legacyConstraintDefMarshalBinary(constraint)
	require.NoError(t, err)

	got, err := constraint.MarshalBinary()
	require.NoError(t, err)
	require.Equal(t, want, got)

	decoded := new(ConstraintDef)
	require.NoError(t, decoded.UnmarshalBinary(got))
	require.Len(t, decoded.Cts, len(constraint.Cts))
}

// legacyConstraintDefMarshalBinary is kept only as a byte-for-byte oracle for
// the allocation-reduced encoder above.
func legacyConstraintDefMarshalBinary(def *ConstraintDef) ([]byte, error) {
	buf := bytes.NewBuffer(nil)
	for _, ct := range def.Cts {
		switch def := ct.(type) {
		case *IndexDef:
			buf.WriteByte(byte(Index))
			if err := binary.Write(buf, binary.BigEndian, uint64(len(def.Indexes))); err != nil {
				return nil, err
			}
			for _, indexDef := range def.Indexes {
				data, err := indexDef.Marshal()
				if err != nil {
					return nil, err
				}
				if err := binary.Write(buf, binary.BigEndian, uint64(len(data))); err != nil {
					return nil, err
				}
				if _, err := buf.Write(data); err != nil {
					return nil, err
				}
			}
		case *RefChildTableDef:
			buf.WriteByte(byte(RefChildTable))
			if err := binary.Write(buf, binary.BigEndian, uint64(len(def.Tables))); err != nil {
				return nil, err
			}
			for _, tableID := range def.Tables {
				if err := binary.Write(buf, binary.BigEndian, tableID); err != nil {
					return nil, err
				}
			}
		case *ForeignKeyDef:
			buf.WriteByte(byte(ForeignKey))
			if err := binary.Write(buf, binary.BigEndian, uint64(len(def.Fkeys))); err != nil {
				return nil, err
			}
			for _, foreignKey := range def.Fkeys {
				data, err := foreignKey.Marshal()
				if err != nil {
					return nil, err
				}
				if err := binary.Write(buf, binary.BigEndian, uint64(len(data))); err != nil {
					return nil, err
				}
				if _, err := buf.Write(data); err != nil {
					return nil, err
				}
			}
		case *PrimaryKeyDef:
			buf.WriteByte(byte(PrimaryKey))
			data, err := def.Pkey.Marshal()
			if err != nil {
				return nil, err
			}
			if err := binary.Write(buf, binary.BigEndian, uint64(len(data))); err != nil {
				return nil, err
			}
			if _, err := buf.Write(data); err != nil {
				return nil, err
			}
		case *StreamConfigsDef:
			buf.WriteByte(byte(StreamConfig))
			if err := binary.Write(buf, binary.BigEndian, uint64(len(def.Configs))); err != nil {
				return nil, err
			}
			for _, config := range def.Configs {
				data, err := config.Marshal()
				if err != nil {
					return nil, err
				}
				if err := binary.Write(buf, binary.BigEndian, uint64(len(data))); err != nil {
					return nil, err
				}
				if _, err := buf.Write(data); err != nil {
					return nil, err
				}
			}
		}
	}
	return buf.Bytes(), nil
}

// A membership scratch reuses each column's predicate view and its row mask
// from block to block, replaces a view whose type or pool changed, and frees
// everything with FreeMembership.
func TestReaderMembershipScratchReuse(t *testing.T) {
	mp := mpool.MustNewZero()
	other := mpool.MustNewZero()
	request := &ReaderFilterRequest{Membership: &ReaderMembershipFilter{}}
	s, err := request.MembershipScratch(3, mp)
	require.NoError(t, err)

	view := s.View(1, types.T_int32.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(view, []int32{1, 2, 3}, nil, mp))
	again := s.View(1, types.T_int32.ToType(), mp)
	require.Same(t, view, again, "same column, type and pool: the view is reused")
	require.Zero(t, again.Length(), "a reused view comes back empty")

	retyped := s.View(1, types.T_int64.ToType(), mp)
	require.NotSame(t, view, retyped)
	require.Equal(t, types.T_int64, retyped.GetType().Oid)
	moved := s.View(1, types.T_int64.ToType(), other)
	require.NotSame(t, retyped, moved)
	require.Zero(t, mp.CurrNB(), "views from the old pool are freed when the pool changes")
	require.NoError(t, vector.AppendFixedList(moved, []int64{4}, nil, other))

	mask := s.RowMask(mp)
	require.NoError(t, mask.InitWithRows(8192, []int64{0, 7, 8191}, mp))
	before := mp.CurrNB()
	mask = s.RowMask(mp)
	require.NoError(t, mask.InitWithRows(8192, []int64{5}, mp))
	require.Equal(t, before, mp.CurrNB(), "the row mask keeps its words")
	require.EqualValues(t, 1, mask.Count())
	require.True(t, mask.Contains(5))

	request.FreeMembership(mp)
	require.Zero(t, mp.CurrNB())
	require.Zero(t, other.CurrNB())
}

func TestPlanDefsToExeDefsPreservesEvolvedNextColSeqnum(t *testing.T) {
	t.Run("evolved non-monotonic table sets NextColSeqnum", func(t *testing.T) {
		def := &plan.TableDef{
			Name:        "evolved_cpk",
			FeatureFlag: features.SchemaEvolved,
			Cols: []*plan.ColDef{
				{Name: "a", Seqnum: 0},
				{Name: "b", Seqnum: 1},
				{Name: "tail", Seqnum: 5},
				{Name: "__mo_cpkey_col", Seqnum: 2, Hidden: true},
				{Name: "__mo_rowid", Seqnum: 65535, Hidden: true},
			},
		}
		_, extra, err := PlanDefsToExeDefs(def)
		require.NoError(t, err)
		require.True(t, features.IsSchemaEvolved(extra.FeatureFlag))
		require.Equal(t, uint32(6), extra.NextColSeqnum)
	})

	t.Run("ordinary dense table keeps NextColSeqnum zero", func(t *testing.T) {
		def := &plan.TableDef{
			Name: "plain",
			Cols: []*plan.ColDef{
				{Name: "a", Seqnum: 0},
				{Name: "b", Seqnum: 1},
			},
		}
		_, extra, err := PlanDefsToExeDefs(def)
		require.NoError(t, err)
		require.False(t, features.IsSchemaEvolved(extra.FeatureFlag))
		require.Zero(t, extra.NextColSeqnum)
	})

	t.Run("ordinary new CREATE TABLE with zero-initialized Seqnums keeps NextColSeqnum zero", func(t *testing.T) {
		def := &plan.TableDef{
			Name: "plain_new",
			Cols: []*plan.ColDef{
				{Name: "a"},
				{Name: "b"},
				{Name: "c"},
			},
		}
		_, extra, err := PlanDefsToExeDefs(def)
		require.NoError(t, err)
		require.False(t, features.IsSchemaEvolved(extra.FeatureFlag))
		require.Zero(t, extra.NextColSeqnum)
	})
}
