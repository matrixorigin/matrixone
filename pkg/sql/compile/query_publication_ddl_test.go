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

package compile

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestQueryPublicationCopyColumnContinuityUsesMapping(t *testing.T) {
	typ := plan.Type{Id: int32(types.T_varchar), Width: 12}
	label := &plan.ColDef{Name: "label", ColId: 2, Seqnum: 1, Typ: typ}
	original := &plan.TableDef{Name: "source", TblId: 12, LogicalId: 12, TableType: catalog.SystemOrdinaryRel,
		Cols: []*plan.ColDef{label}}
	newDefinition := func() *pubsub.QueryPublicationDefinition {
		return &pubsub.QueryPublicationDefinition{Sources: []pubsub.QueryPublicationSource{{
			Name: original.Name, LogicalID: 12, PhysicalID: 12,
			Columns: []pubsub.QueryPublicationColumn{{Name: label.Name, Sequence: label.Seqnum, Type: typ}},
		}}}
	}
	t.Run("matching sequence without retained mapping", func(t *testing.T) {
		replacement := &plan.ColDef{Name: label.Name, ColId: label.ColId, Seqnum: label.Seqnum, Typ: typ}
		next := &plan.TableDef{TblId: 13, LogicalId: 12, Cols: []*plan.ColDef{replacement}}
		changes, _ := queryPublicationCopyColumnChanges(original, next, nil)
		require.Contains(t, changes, label.Name)
		require.Nil(t, changes[label.Name])
		changed, err := rebindQueryPublicationCopyColumns(t.Context(), "export_name", newDefinition(), original, next, changes)
		require.ErrorContains(t, err, "source column source.label used by query publication export_name")
		require.False(t, changed)
	})
	t.Run("retained column follows a new physical slot", func(t *testing.T) {
		moved := &plan.ColDef{Name: label.Name, ColId: 3, Seqnum: 2, Typ: typ}
		next := &plan.TableDef{TblId: 13, LogicalId: 12, Cols: []*plan.ColDef{moved}}
		changes, _ := queryPublicationCopyColumnChanges(original, next, map[uint64]*plan.ColDef{2: moved})
		require.Same(t, moved, changes[label.Name])
		definition := newDefinition()
		changed, err := rebindQueryPublicationCopyColumns(t.Context(), "export_name", definition, original, next, changes)
		require.NoError(t, err)
		require.True(t, changed)
		require.Equal(t, uint32(2), definition.Sources[0].Columns[0].Sequence)
		require.Equal(t, uint64(13), definition.Sources[0].PhysicalID)
		require.Equal(t, uint64(12), definition.Sources[0].LogicalID)
	})
	t.Run("relation rename still uses its original publication identity", func(t *testing.T) {
		renamed := &plan.TableDef{Name: "renamed_source", TblId: 12, LogicalId: 12,
			TableType: catalog.SystemOrdinaryRel, Cols: []*plan.ColDef{label}}
		moved := &plan.ColDef{Name: label.Name, ColId: 3, Seqnum: 2, Typ: typ}
		next := &plan.TableDef{TblId: 13, LogicalId: 12, Cols: []*plan.ColDef{moved}}
		changes, _ := queryPublicationCopyColumnChanges(renamed, next, map[uint64]*plan.ColDef{2: moved})
		definition := newDefinition()
		changed, err := rebindQueryPublicationCopyColumns(t.Context(), "export_name", definition, renamed, next, changes)
		require.NoError(t, err)
		require.True(t, changed)
		require.Equal(t, original.Name, definition.Sources[0].Name)
		require.Equal(t, uint32(2), definition.Sources[0].Columns[0].Sequence)

		changes, _ = queryPublicationCopyColumnChanges(renamed, next, nil)
		changed, err = rebindQueryPublicationCopyColumns(t.Context(), "export_name", newDefinition(), renamed, next, changes)
		require.ErrorContains(t, err, "source column renamed_source.label used by query publication export_name")
		require.False(t, changed)
	})
	t.Run("retained column keeps its slot", func(t *testing.T) {
		next := &plan.TableDef{TblId: 13, LogicalId: 12, Cols: []*plan.ColDef{label}}
		changes, introduced := queryPublicationCopyColumnChanges(original, next, map[uint64]*plan.ColDef{2: label})
		require.Empty(t, changes)
		require.False(t, introduced)
	})
	t.Run("adding an unrelated column seals a stale definition", func(t *testing.T) {
		audit := &plan.ColDef{Name: "audit", ColId: 3, Seqnum: 2, Typ: typ}
		next := &plan.TableDef{TblId: 13, LogicalId: 12, Cols: []*plan.ColDef{label, audit}}
		changes, introduced := queryPublicationCopyColumnChanges(original, next, map[uint64]*plan.ColDef{2: label})
		require.Empty(t, changes)
		require.True(t, introduced)

		definition := newDefinition()
		definition.Sources[0].Columns[0].Name = "previous_label"
		changed, err := rebindQueryPublicationCopyColumns(t.Context(), "export_name", definition, original, next, changes)
		require.NoError(t, err)
		require.True(t, changed)
		require.True(t, definition.Unavailable)
		require.Equal(t, uint64(12), definition.Sources[0].PhysicalID)
		changed, err = rebindQueryPublicationCopyColumns(t.Context(), "export_name", definition, original, next, changes)
		require.NoError(t, err)
		require.False(t, changed)
	})
}

func TestQueryPublicationCopyColumnOriginsUsesRetainedColumns(t *testing.T) {
	typ := plan.Type{Id: int32(types.T_int32)}
	kept := &plan.ColDef{Name: "kept", ColId: 4, Seqnum: 3, Typ: typ}
	replaced := &plan.ColDef{Name: "replaced", ColId: 5, Seqnum: 4, Typ: typ}
	old := &plan.TableDef{TblId: 11, LogicalId: 5, TableType: catalog.SystemOrdinaryRel,
		Cols: []*plan.ColDef{kept, replaced}}
	next := &plan.TableDef{TblId: 15, LogicalId: 5, TableType: catalog.SystemOrdinaryRel,
		Cols: []*plan.ColDef{{Name: "replaced", Seqnum: 4, Typ: typ}, {Name: "kept", Seqnum: 1, Typ: typ}}}
	prior := &api.SchemaExtra{CopyColumnOrigins: &api.CopyColumnOrigins{PhysicalId: 11, Columns: []*api.CopyColumnOrigin{
		{Sequence: 3, OriginalPhysicalId: 5, OriginalSequence: 2},
	}}}
	retained := map[uint64]*plan.ColDef{kept.ColId: kept}
	require.Equal(t, map[string]api.CopyColumnIdentity{"kept": {PhysicalID: 5, Sequence: 2}},
		queryPublicationCopyColumnOrigins(old, next, prior, retained))
	require.Equal(t, map[string]api.CopyColumnIdentity{"kept": {PhysicalID: 11, Sequence: 3}},
		queryPublicationCopyColumnOrigins(old, next, nil, retained))
	next.Cols[1].Name = "renamed"
	retained[kept.ColId] = next.Cols[1]
	require.Equal(t, map[string]api.CopyColumnIdentity{"renamed": {PhysicalID: 5, Sequence: 2}},
		queryPublicationCopyColumnOrigins(old, next, prior, retained))
	next.Cols[1].Typ.Width++
	require.Empty(t, queryPublicationCopyColumnOrigins(old, next, prior, retained))
}
