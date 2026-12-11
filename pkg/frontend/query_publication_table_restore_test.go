// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"context"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

func TestTableQueryPublicationRestoreBindResult(t *testing.T) {
	ctx := t.Context()
	missing := moerr.NewBadFieldError(ctx, "label", "field list")
	bound, err := tableQueryPublicationRestoreBindResult(ctx, nil, missing, nil)
	require.NoError(t, err)
	require.Nil(t, bound)

	// A storage error wins even when the binder reports an unknown column.
	readErr := moerr.NewInternalError(ctx, "failed to read source")
	_, err = tableQueryPublicationRestoreBindResult(ctx, nil, missing, readErr)
	require.ErrorIs(t, err, readErr)
	_, err = tableQueryPublicationRestoreBindResult(ctx, nil, readErr, nil)
	require.ErrorIs(t, err, readErr)
	_, err = tableQueryPublicationRestoreBindResult(ctx, nil, missing, missing)
	require.ErrorIs(t, err, missing)

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = tableQueryPublicationRestoreBindResult(canceled, nil, missing, nil)
	require.ErrorIs(t, err, context.Canceled)
}

func TestMissingTableQueryPublicationRestoreSource(t *testing.T) {
	ctx := t.Context()
	const database, table = "publisher", "orders"
	for _, tc := range []struct {
		name    string
		err     error
		missing bool
	}{
		{"expected storage end", moerr.GetOkExpectedEOB(), true},
		{"unknown database", moerr.NewBadDB(ctx, database), true},
		{"source table is missing", moerr.NewNoSuchTable(ctx, database, table), true},
		{"same table name in another database", moerr.NewNoSuchTable(ctx, "foreign", table), false},
		{"another table in source database", moerr.NewNoSuchTable(ctx, database, "unrelated"), false},
		{"source database identity changed", moerr.NewInvalidInput(ctx, "query publication database identity changed"), true},
		{"unavailable source definition", moerr.NewInvalidInput(ctx, "query publication source definition is unavailable"), false},
		{"storage failure", moerr.NewInternalError(ctx, "catalog read failed"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.missing, missingTableQueryPublicationRestoreSource(ctx, database, table, tc.err))
		})
	}
}

func TestRecordTableQueryPublicationCloneRejectsForeignTenantAndPropagatesLookupFailure(t *testing.T) {
	const account, other = uint32(7), uint32(9)
	ctx := defines.AttachAccountId(t.Context(), account)
	ctrl := gomock.NewController(t)
	storage := mock_frontend.NewMockEngine(ctrl)
	txn := mock_frontend.NewMockTxnOperator(ctrl)
	ses := &Session{txnHandler: InitTxnHandler("", storage, ctx, txn)}
	pending := &tableQueryPublicationRestore{
		account: account, database: "publisher", table: "orders",
		compiler:   &TxnCompilerContext{execCtx: &ExecCtx{reqCtx: ctx, ses: ses}},
		candidates: []tableQueryPublicationRestoreCandidate{{pub: &pubsub.PubInfo{DbId: 31}}},
	}
	ctx = context.WithValue(ctx, tableQueryPublicationRestoreKey{}, pending)
	cloned := &tableInfo{dbName: "publisher", tblName: "orders", relKind: catalog.SystemOrdinaryRel}

	// The matching name from another tenant never reaches the publisher's storage.
	require.NoError(t, recordTableQueryPublicationClone(ctx, other, account, cloned))
	require.NoError(t, recordTableQueryPublicationClone(ctx, other, other, cloned))
	require.Zero(t, pending.clonedID)

	readErr := moerr.NewInternalError(ctx, "clone database lookup failed")
	storage.EXPECT().Database(gomock.Any(), "publisher", txn).Return(nil, readErr)
	require.ErrorIs(t, recordTableQueryPublicationClone(ctx, account, account, cloned), readErr)
	require.Zero(t, pending.clonedID)
}

func TestTableQueryPublicationRestoreCatalogAvailability(t *testing.T) {
	for _, ts := range []int64{0, 1700000000000000000} {
		available, err := tableQueryPublicationRestoreCatalogAvailable(t.Context(), "scope_kind", "query_definition", ts)
		require.NoError(t, err)
		require.True(t, available)
		available, err = tableQueryPublicationRestoreCatalogAvailable(t.Context(), "", "", ts)
		require.NoError(t, err)
		require.False(t, available)
		available, err = tableQueryPublicationRestoreCatalogAvailable(t.Context(), "scope_kind", "null", ts)
		require.NoError(t, err)
		require.False(t, available)
		available, err = tableQueryPublicationRestoreCatalogAvailable(t.Context(), "255", "null", ts)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal))
		require.False(t, available)
	}
}

func TestTableQueryPublicationRestoreBinding(t *testing.T) {
	makeDefinition := func() *pubsub.QueryPublicationDefinition {
		return &pubsub.QueryPublicationDefinition{
			ID: "9259fd04-e41c-4514-9bcb-4ad79a9ea052", Version: pubsub.QueryPublicationVersion,
			SQL: "select parent.id from parent join child on parent.id = child.parent_id",
			Sources: []pubsub.QueryPublicationSource{
				{Name: "child", LogicalID: 15, PhysicalID: 15, Columns: []pubsub.QueryPublicationColumn{{Name: "parent_id", Sequence: 1}}},
				{Name: "parent", LogicalID: 5, PhysicalID: 5, Columns: []pubsub.QueryPublicationColumn{{Name: "id", Sequence: 2}}},
			},
			Columns: []pubsub.QueryPublicationColumn{{Name: "id"}},
		}
	}
	frozen, before := makeDefinition(), makeDefinition()
	// An unrelated COPY can retain the JOIN source's logical binding while
	// changing its physical ID. Preserve the frozen entry and pin the live ID.
	before.Sources[0].PhysicalID = 16
	original := before.Sources[1]
	candidate := tableQueryPublicationRestoreCandidate{frozen: frozen, before: before, sourceIndex: 1, origin: tableQueryPublicationOrigin(original)}
	bindRestored := func() *pubsub.QueryPublicationDefinition {
		bound := makeDefinition()
		bound.Sources[0].PhysicalID = 16
		bound.Sources[1].LogicalID, bound.Sources[1].PhysicalID = 25, 25
		bound.Sources[1].Columns[0].Sequence = 4
		return bound
	}
	bound := bindRestored()
	remapped := remapRestoredTableQueryPublication(candidate, bound, 25)
	require.NotNil(t, remapped)
	require.Equal(t, uint64(25), remapped.Sources[1].PhysicalID)
	require.Equal(t, uint32(4), remapped.Sources[1].Columns[0].Sequence)
	require.Equal(t, original, frozen.Sources[1])
	require.Equal(t, frozen.Sources[0], remapped.Sources[0])
	require.Equal(t, frozen.ID, remapped.ID)
	require.Equal(t, frozen.SQL, remapped.SQL)
	raw, err := json.Marshal(remapped)
	require.NoError(t, err)
	persisted, err := pubsub.DecodeQueryPublication(string(raw))
	require.NoError(t, err)
	require.True(t, matchesTableQueryPublicationHistory(persisted.Sources[1], bound.Sources[1], original))
	foreign := original
	foreign.LogicalID, foreign.PhysicalID = 37, 37
	require.False(t, matchesTableQueryPublicationHistory(persisted.Sources[1], bound.Sources[1], foreign))
	changed := makeDefinition().Sources[1]
	changed.Columns[0].Sequence++
	require.False(t, matchesTableQueryPublicationHistory(persisted.Sources[1], bound.Sources[1], changed))

	for name, mutate := range map[string]func(*pubsub.QueryPublicationDefinition){
		"other JOIN source was replaced": func(d *pubsub.QueryPublicationDefinition) { d.Sources[0].PhysicalID++ },
		"other JOIN column changed":      func(d *pubsub.QueryPublicationDefinition) { d.Sources[0].Columns[0].Sequence++ },
		"restored source column changed": func(d *pubsub.QueryPublicationDefinition) { d.Sources[1].Columns[0].Type.Width++ },
		"output changed":                 func(d *pubsub.QueryPublicationDefinition) { d.Columns[0].Name = "elsewhere" },
		"clone ID differs":               func(d *pubsub.QueryPublicationDefinition) { d.Sources[1].PhysicalID++ },
	} {
		t.Run(name, func(t *testing.T) {
			bad := bindRestored()
			mutate(bad)
			require.Nil(t, remapRestoredTableQueryPublication(candidate, bad, 25))
		})
	}
	require.Nil(t, remapRestoredTableQueryPublication(candidate, before, before.Sources[1].PhysicalID))
	require.Nil(t, remapRestoredTableQueryPublication(candidate, bound, 0))
}

func TestTableQueryPublicationRestoreHistoricalDefinition(t *testing.T) {
	makeDefinition := func(tableID, root uint64) *pubsub.QueryPublicationDefinition {
		return &pubsub.QueryPublicationDefinition{
			ID: "9259fd04-e41c-4514-9bcb-4ad79a9ea052", Version: pubsub.QueryPublicationVersion, SQL: "select id from data",
			Sources: []pubsub.QueryPublicationSource{{Name: "data", LogicalID: tableID, PhysicalID: tableID,
				Columns:       []pubsub.QueryPublicationColumn{{Name: "id", Sequence: 1}},
				RestoreOrigin: &pubsub.QueryPublicationRestoreOrigin{LogicalID: root, PhysicalID: root, ColumnSequences: []uint32{1}}}},
			Columns: []pubsub.QueryPublicationColumn{{Name: "id"}},
		}
	}
	current, earlier := makeDefinition(18, 5), makeDefinition(13, 5)
	historical := earlier.Sources[0]
	historical.RestoreOrigin = nil
	require.True(t, matchesEarlierTableQueryPublication(current, 0, historical, earlier))

	// ADD COLUMN COPY can preserve every frozen column sequence, so the
	// publication still stores physical A at historical B and current C.
	frozen, atSnapshot, live := makeDefinition(5, 5), makeDefinition(5, 5), makeDefinition(5, 5)
	frozen.Sources[0].RestoreOrigin = nil
	atSnapshot.Sources[0].RestoreOrigin = nil
	historicalCopy := atSnapshot.Sources[0]
	historicalCopy.PhysicalID = 9
	live.Sources[0].PhysicalID = 11
	require.False(t, matchesTableQueryPublicationHistory(frozen.Sources[0], live.Sources[0], historicalCopy))
	require.True(t, matchesEarlierTableQueryPublication(frozen, 0, historicalCopy, atSnapshot))
	// Restore the original generation first. Its clone has a new logical ID,
	// but the historical publication still proves the intervening COPY.
	require.False(t, matchesTableQueryPublicationHistory(current.Sources[0], current.Sources[0], historicalCopy))
	require.True(t, matchesEarlierTableQueryPublication(current, 0, historicalCopy, atSnapshot))
	wrongOrigin := makeDefinition(18, 61)
	require.False(t, matchesEarlierTableQueryPublication(wrongOrigin, 0, historicalCopy, atSnapshot))
	historicalCopy.LogicalID = 9
	require.False(t, matchesEarlierTableQueryPublication(frozen, 0, historicalCopy, atSnapshot))
	require.False(t, matchesEarlierTableQueryPublication(current, 0, historicalCopy, atSnapshot))

	for name, mutate := range map[string]func(*pubsub.QueryPublicationDefinition){
		"recreated publication":  func(d *pubsub.QueryPublicationDefinition) { d.ID = "952dec78-6b7b-420e-afe9-4cb165709107" },
		"unavailable definition": func(d *pubsub.QueryPublicationDefinition) { d.Unavailable = true },
		"different source":       func(d *pubsub.QueryPublicationDefinition) { d.Sources[0].LogicalID++ },
		"different column slot":  func(d *pubsub.QueryPublicationDefinition) { d.Sources[0].Columns[0].Sequence++ },
		"different origin":       func(d *pubsub.QueryPublicationDefinition) { d.Sources[0].RestoreOrigin.PhysicalID++ },
		"different SQL mode":     func(d *pubsub.QueryPublicationDefinition) { d.SQLMode = "MO" },
	} {
		t.Run(name, func(t *testing.T) {
			bad := makeDefinition(13, 5)
			mutate(bad)
			require.False(t, matchesEarlierTableQueryPublication(current, 0, historical, bad))
		})
	}
}

func TestTableQueryPublicationRestoreCopyOrigins(t *testing.T) {
	source := func(physical uint64, sequence uint32) pubsub.QueryPublicationSource {
		return pubsub.QueryPublicationSource{Name: "orders", LogicalID: 5, PhysicalID: physical,
			Columns: []pubsub.QueryPublicationColumn{{Name: "id", Sequence: sequence}}}
	}
	proof := func(physical uint64, sequence, birthSequence uint32) *api.SchemaExtra {
		return &api.SchemaExtra{CopyColumnOrigins: &api.CopyColumnOrigins{PhysicalId: physical, Columns: []*api.CopyColumnOrigin{
			{Sequence: sequence, OriginalPhysicalId: 5, OriginalSequence: birthSequence},
		}}}
	}
	original, middle, latest := source(5, 1), source(9, 3), source(11, 2)
	middleProof, latestProof := proof(9, 3, 1), proof(11, 2, 1)
	require.True(t, matchesTableQueryPublicationCopyHistory(latest, latest, original, latestProof, nil))
	require.True(t, matchesTableQueryPublicationCopyHistory(latest, latest, middle, latestProof, middleProof))
	require.False(t, matchesTableQueryPublicationCopyHistory(latest, latest, original, nil, nil))
	// A same-name replacement in the original table can reuse the snapshot's
	// local sequence in a later COPY. The certificate still records a new birth.
	reused := source(11, 1)
	require.False(t, matchesTableQueryPublicationCopyHistory(reused, reused, original, proof(11, 1, 7), nil))
	require.False(t, matchesTableQueryPublicationCopyHistory(reused, reused, original, middleProof, nil))

	clone := source(20, 4)
	clone.LogicalID = 20
	require.False(t, matchesTableQueryPublicationCopyHistory(clone, clone, middle, middleProof, middleProof))
	clone.RestoreOrigin = tableQueryPublicationOrigin(original)
	require.True(t, matchesTableQueryPublicationCopyHistory(clone, clone, middle, nil, middleProof))
	clone.RestoreOrigin = tableQueryPublicationOriginWithCopyIdentity(middle, middleProof)
	require.True(t, matchesTableQueryPublicationCopyHistory(clone, clone, original, nil, nil))
	differentTable := source(5, 1)
	differentTable.LogicalID = 34
	require.False(t, matchesTableQueryPublicationCopyHistory(clone, clone, differentTable, nil, nil))

	// A constant-only publication grants this table's row set, with no
	// column provenance to compare. A sibling clone owns a different row set.
	original.Columns, latest.Columns, clone.Columns, differentTable.Columns = nil, nil, nil, nil
	clone.RestoreOrigin = nil
	require.True(t, matchesTableQueryPublicationCopyHistory(latest, latest, original, nil, nil))
	require.False(t, matchesTableQueryPublicationCopyHistory(clone, clone, original, nil, nil))
	clone.RestoreOrigin = tableQueryPublicationOrigin(original)
	require.True(t, matchesTableQueryPublicationCopyHistory(clone, clone, original, nil, nil))
	require.False(t, matchesTableQueryPublicationCopyHistory(clone, clone, differentTable, nil, nil))
}

func TestTableQueryPublicationRestoreCopyOriginCatalogLimit(t *testing.T) {
	frozen := &pubsub.QueryPublicationDefinition{
		ID: "9259fd04-e41c-4514-9bcb-4ad79a9ea052", Version: pubsub.QueryPublicationVersion,
		SQL: "select orders.id from orders join customers on orders.id = customers.id",
		Sources: []pubsub.QueryPublicationSource{
			{Name: "customers", LogicalID: 8, PhysicalID: 12, Columns: []pubsub.QueryPublicationColumn{{Name: "id", Sequence: 2}}},
			{Name: "orders", LogicalID: 5, PhysicalID: 9, Columns: []pubsub.QueryPublicationColumn{{Name: "id", Sequence: 2}}},
		},
		Columns: []pubsub.QueryPublicationColumn{{Name: "id"}},
	}
	origin := &pubsub.QueryPublicationRestoreOrigin{LogicalID: 5, PhysicalID: 9, ColumnSequences: []uint32{2}}
	otherOrigin := &pubsub.QueryPublicationRestoreOrigin{LogicalID: 8, PhysicalID: 12, ColumnSequences: []uint32{2}}
	restored := *frozen
	restored.Sources = []pubsub.QueryPublicationSource{frozen.Sources[0], frozen.Sources[1]}
	restored.Sources[0].LogicalID, restored.Sources[0].PhysicalID = 19, 19
	restored.Sources[0].RestoreOrigin = otherOrigin
	restored.Sources[1].LogicalID, restored.Sources[1].PhysicalID = 18, 18
	restored.Sources[1].RestoreOrigin = origin
	minimal, err := json.Marshal(&restored)
	require.NoError(t, err)
	origin.ColumnOrigins = []api.CopyColumnIdentity{{PhysicalID: 5, Sequence: 1}}
	otherOrigin.ColumnOrigins = []api.CopyColumnIdentity{{PhysicalID: 8, Sequence: 1}}
	belowLimit, err := marshalRestoredTableQueryPublication(t.Context(), &restored)
	require.NoError(t, err)
	require.Equal(t, 2, strings.Count(string(belowLimit), "ColumnOrigins"))

	baseSQL := restored.SQL
	copyOriginOverhead := (len(belowLimit) - len(minimal)) / 2
	restored.SQL += strings.Repeat(" ", pubsub.MaxStoredQueryPublicationDefinitionBytes-len(minimal)-copyOriginOverhead)
	trimmed, err := marshalRestoredTableQueryPublication(t.Context(), &restored)
	require.NoError(t, err)
	require.Len(t, trimmed, pubsub.MaxStoredQueryPublicationDefinitionBytes)
	require.Equal(t, 1, strings.Count(string(trimmed), "ColumnOrigins"))

	restored.SQL = baseSQL + strings.Repeat(" ", pubsub.MaxStoredQueryPublicationDefinitionBytes-len(minimal))
	trimmed, err = marshalRestoredTableQueryPublication(t.Context(), &restored)
	require.NoError(t, err)
	require.Len(t, trimmed, pubsub.MaxStoredQueryPublicationDefinitionBytes)
	loaded, err := pubsub.DecodeQueryPublication(string(trimmed))
	require.NoError(t, err)
	require.True(t, sameTableQueryPublicationOrigin(loaded.Sources[0].RestoreOrigin, otherOrigin))
	require.True(t, sameTableQueryPublicationOrigin(loaded.Sources[1].RestoreOrigin, origin))
	require.Empty(t, loaded.Sources[0].RestoreOrigin.ColumnOrigins)
	require.Empty(t, loaded.Sources[1].RestoreOrigin.ColumnOrigins)
	require.Len(t, origin.ColumnOrigins, 1)
	require.Len(t, otherOrigin.ColumnOrigins, 1)

	restored.SQL += "  "
	_, err = marshalRestoredTableQueryPublication(t.Context(), &restored)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
}
