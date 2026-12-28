// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestForceCopyAddColumnContext(t *testing.T) {
	require.False(t, ForceCopyAddColumnRequested(nil))
	require.False(t, ForceCopyAddColumnRequested(context.Background()))

	fromNil := ForceCopyAddColumn(nil)
	require.NotNil(t, fromNil)
	require.True(t, ForceCopyAddColumnRequested(fromNil))

	type testKey struct{}
	parent := context.WithValue(context.Background(), testKey{}, "kept")
	forced := ForceCopyAddColumn(parent)
	require.False(t, ForceCopyAddColumnRequested(parent))
	require.True(t, ForceCopyAddColumnRequested(forced))
	require.Equal(t, "kept", forced.Value(testKey{}))

	child, cancel := context.WithCancel(forced)
	defer cancel()
	require.True(t, ForceCopyAddColumnRequested(child))
}

func TestInstantAddCopyFallbackError(t *testing.T) {
	require.False(t, IsInstantAddCopyFallback(nil))
	require.False(t, IsInstantAddCopyFallback(errors.New("unrelated")))

	require.True(t, IsInstantAddCopyFallback(ErrInstantAddCopyFallback))
	require.Same(t, ErrInstantAddCopyFallback, NewInstantAddCopyFallback(""))
	require.NoError(t, errors.Unwrap(ErrInstantAddCopyFallback))
	require.EqualError(t, ErrInstantAddCopyFallback, "instant add column requires whole-transaction copy fallback")

	annotated := NewInstantAddCopyFallback("concurrent publication")
	require.True(t, IsInstantAddCopyFallback(annotated))
	require.ErrorIs(t, annotated, ErrInstantAddCopyFallback)
	require.Contains(t, annotated.Error(), "concurrent publication")

	wrapped := fmt.Errorf("alter failed: %w", annotated)
	require.True(t, IsInstantAddCopyFallback(wrapped))

	joined := errors.Join(errors.New("secondary"), annotated)
	require.True(t, IsInstantAddCopyFallback(joined))
}

func TestInstantAddTxnAdmission(t *testing.T) {
	for _, tc := range []struct {
		name       string
		mode       txn.TxnMode
		isolation  txn.TxnIsolation
		begin      bool
		autocommit bool
		writes     uint64
		explicit   bool
		allowed    bool
	}{
		{name: "pessimistic RC", mode: txn.TxnMode_Pessimistic, isolation: txn.TxnIsolation_RC, autocommit: true, allowed: true},
		{name: "pessimistic SI", mode: txn.TxnMode_Pessimistic, isolation: txn.TxnIsolation_SI, autocommit: true},
		{name: "optimistic RC", mode: txn.TxnMode_Optimistic, isolation: txn.TxnIsolation_RC, autocommit: true},
		{name: "BEGIN", mode: txn.TxnMode_Pessimistic, isolation: txn.TxnIsolation_RC, begin: true, autocommit: true},
		{name: "autocommit off", mode: txn.TxnMode_Pessimistic, isolation: txn.TxnIsolation_RC},
		{name: "uncommitted writes", mode: txn.TxnMode_Pessimistic, isolation: txn.TxnIsolation_RC, autocommit: true, writes: 1},
		{name: "implicit commit from BEGIN", mode: txn.TxnMode_Pessimistic, isolation: txn.TxnIsolation_RC, autocommit: true, explicit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			op := mock_frontend.NewMockTxnOperator(ctrl)
			workspace := mock_frontend.NewMockWorkspace(ctrl)
			workspace.EXPECT().WriteOffset().Return(tc.writes).AnyTimes()
			op.EXPECT().TxnOptions().Return(txn.TxnOptions{ByBegin: tc.begin, Autocommit: tc.autocommit})
			op.EXPECT().GetWorkspace().Return(workspace)
			op.EXPECT().Txn().Return(txn.TxnMeta{Mode: tc.mode, Isolation: tc.isolation}).AnyTimes()
			ctx := context.WithValue(t.Context(), defines.ImplicitCommitFromExplicitTxn{}, tc.explicit)
			require.Equal(t, tc.allowed, InstantAddTxnAllowed(ctx, op))
		})
	}
}

func TestInstantAddLockAdmission(t *testing.T) {
	for _, lock := range []string{"NONE", "DEFAULT", "SHARED", "EXCLUSIVE"} {
		t.Run("instant_add_"+lock, func(t *testing.T) {
			opts := []tree.AlterTableOption{&tree.AlterOptionLock{Type: lock}}
			err := resolveAndValidateLock(t.Context(), opts, plan.AlterTable_INSTANT, true)
			if lock == "NONE" {
				require.ErrorContains(t, err, "INSTANT algorithm requires an exclusive table lock")
			} else {
				require.NoError(t, err)
			}
		})
	}
	// Existing INPLACE operations that accept ALGORITHM=INSTANT (e.g. RENAME COLUMN)
	// must retain LOCK=NONE compatibility when Instant ADD is not selected (M7).
	t.Run("non_instant_add_inplace_keeps_lock_none", func(t *testing.T) {
		opts := []tree.AlterTableOption{&tree.AlterOptionLock{Type: "NONE"}}
		require.NoError(t, resolveAndValidateLock(t.Context(), opts, plan.AlterTable_INSTANT, false))
	})
}

func TestInstantAddCandidateSyntaxParity(t *testing.T) {
	for _, tc := range []struct {
		sql      string
		implicit bool
		explicit bool
	}{
		{sql: "ALTER TABLE t ADD COLUMN c INT", implicit: true},
		{sql: "ALTER TABLE t ADD COLUMN c INT DEFAULT NULL COMMENT 'ok'", implicit: true},
		{sql: "ALTER TABLE t ADD COLUMN c VARCHAR(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL", implicit: true},
		{sql: "ALTER TABLE t ADD COLUMN c INT, ALGORITHM=DEFAULT, LOCK=SHARED", implicit: true},
		// Trailing DEFAULT does not erase an earlier explicit ALGORITHM=INSTANT
		// hint (matches resolveAlterTableAlgorithm so T2 COPY fallback never contradicts it).
		{sql: "ALTER TABLE t ADD COLUMN c INT, ALGORITHM=INSTANT, ALGORITHM=DEFAULT", explicit: true},
		{sql: "ALTER TABLE t ADD COLUMN c INT, ALGORITHM=INSTANT", explicit: true},
		{sql: "ALTER TABLE t ADD COLUMN c INT, ALGORITHM=DEFAULT, ALGORITHM=INSTANT", explicit: true},
		{sql: "ALTER TABLE t ADD COLUMN c INT NOT NULL, ALGORITHM=INSTANT", explicit: true},
		{sql: "ALTER TABLE t ADD COLUMN c INT, ALGORITHM=COPY"},
		{sql: "ALTER TABLE t ADD COLUMN c INT, ALGORITHM=INPLACE"},
		{sql: "ALTER TABLE t ADD COLUMN c INT FIRST"},
		{sql: "ALTER TABLE t ADD COLUMN c INT AFTER a"},
		{sql: "ALTER TABLE t ADD COLUMN c INT NOT NULL"},
		{sql: "ALTER TABLE t ADD COLUMN c INT DEFAULT 1"},
		{sql: "ALTER TABLE t ADD COLUMN c INT AUTO_INCREMENT"},
		{sql: "ALTER TABLE t ADD COLUMN c INT UNIQUE"},
		{sql: "ALTER TABLE t ADD COLUMN c1 INT, ADD COLUMN c2 INT"},
		{sql: "ALTER TABLE t ADD COLUMN c1 INT, ADD COLUMN c2 INT, ALGORITHM=INSTANT"},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), tc.sql, 1)
			require.NoError(t, err)
			alter, ok := stmt.(*tree.AlterTable)
			require.True(t, ok)
			require.Equal(t, tc.implicit, IsImplicitInstantAddCandidate(alter), tc.sql)
			require.Equal(t, tc.explicit, IsExplicitInstantAddCandidate(alter), tc.sql)
		})
	}
}

func TestInstantAddNullDefault(t *testing.T) {
	mock := newTestCompiler(t, true)
	source := &plan.TableDef{
		Name: "t",
		Cols: []*plan.ColDef{
			{Name: "id", Typ: types.T_int32.ToType().PlanType(), Default: &plan.Default{}},
			{Name: catalog.Row_ID, Seqnum: uint32(objectio.SEQNUM_ROWID), Typ: types.T_Rowid.ToType().PlanType(), Hidden: true},
		},
		Name2ColIndex: map[string]int32{"id": 0, catalog.Row_ID: 1},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
	}
	for _, tc := range []struct {
		definition string
		oid        types.T
		width      int32
		omitted    bool
	}{
		{"MEDIUMINT DEFAULT NULL", types.T_int32, 24, false},
		{"MEDIUMINT UNSIGNED DEFAULT NULL", types.T_uint32, 24, false},
		{"INT DEFAULT NULL", types.T_int32, 32, false},
		{"MEDIUMINT", types.T_int32, 24, true},
	} {
		t.Run(tc.definition, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), "ALTER TABLE t ADD COLUMN c "+tc.definition+", ALGORITHM=INSTANT", 1)
			require.NoError(t, err)
			defer stmt.Free()
			pn, err := buildInstantAddColumn(stmt.(*tree.AlterTable), mock, "db", source)
			require.NoError(t, err)
			col := FindColumn(pn.GetDdl().GetAlterTable().CopyTableDef.Cols, "c")
			require.NotNil(t, col)
			require.Equal(t, int32(tc.oid), col.Typ.Id)
			require.Equal(t, tc.width, col.Typ.Width)
			require.True(t, col.Default.GetNullAbility())
			if tc.omitted {
				require.Nil(t, col.Default.Expr)
				require.Empty(t, col.Default.OriginString)
				return
			}
			require.True(t, col.Default.Expr.GetLit().GetIsnull())
			require.Equal(t, col.Typ, col.Default.Expr.Typ)
			require.Equal(t, "null", strings.ToLower(col.Default.OriginString))
			def := &plan.TableDef{Name: "copied", Cols: []*plan.ColDef{col}}
			catalogDef := tableDumpDDLCatalog(def)
			capture, err := AnalyzeTableDumpBindings(mock, catalogDef, catalogDef)
			require.NoError(t, err)
			if !isMediumIntPlanType(col.Typ) {
				return
			}
			require.True(t, capture)
			ordinary := tableDumpDDLCreate(t, mock, "create table copied (c "+tc.definition+")")
			_, err = AnalyzeTableDumpBindings(mock, ordinary, ordinary)
			require.NoError(t, err)
			_, err = AnalyzeTableDumpBindings(mock, ordinary, def)
			require.NoError(t, err)
			for _, change := range []func(*plan.Default){
				func(d *plan.Default) { d.Expr.Typ.Width = 32 },
				func(d *plan.Default) { d.Expr.Typ.Id = int32(types.T_int64) },
				func(d *plan.Default) { d.Expr.GetLit().Value = &plan.Literal_I32Val{I32Val: 1} },
				func(d *plan.Default) { d.Expr.GetLit().Isnull = false },
				func(d *plan.Default) { d.OriginString = "1" },
				func(d *plan.Default) { d.OriginString = "(null)" },
				func(d *plan.Default) { d.NullAbility = false },
			} {
				bad := DeepCopyTableDef(def, true)
				change(bad.Cols[0].Default)
				_, err = AnalyzeTableDumpBindings(mock, bad, bad)
				require.ErrorContains(t, err, "cannot verify bound default expression c")
			}
		})
	}
}

func TestInstantAddColumnCountLimit(t *testing.T) {
	mock := NewMockCompilerContext(true, nil)
	stmt, err := mysql.ParseOne(t.Context(), "ALTER TABLE wide ADD COLUMN extra INT, ALGORITHM=INSTANT", 1)
	require.NoError(t, err)
	alterStmt := stmt.(*tree.AlterTable)

	makeSource := func(n int) *plan.TableDef {
		cols := make([]*plan.ColDef, 0, n+1)
		name2idx := make(map[string]int32, n+1)
		for i := range n {
			name := fmt.Sprintf("c%d", i)
			name2idx[name] = int32(i)
			cols = append(cols, &plan.ColDef{
				Name:   name,
				Seqnum: uint32(i),
				Typ:    types.T_int32.ToType().PlanType(),
				Default: &plan.Default{
					NullAbility: true,
				},
			})
		}
		name2idx[catalog.Row_ID] = int32(n)
		cols = append(cols, &plan.ColDef{
			Name:   catalog.Row_ID,
			Seqnum: uint32(objectio.SEQNUM_ROWID),
			Typ:    types.T_Rowid.ToType().PlanType(),
			Hidden: true,
		})
		return &plan.TableDef{
			Name:          "wide",
			Cols:          cols,
			Name2ColIndex: name2idx,
			Pkey:          &plan.PrimaryKeyDef{PkeyColName: "c0", Names: []string{"c0"}},
		}
	}

	// Route directly through production buildInstantAddColumn (L04):
	// 4095 -> 4096 is allowed.
	pn, err := buildInstantAddColumn(alterStmt, mock, "db", makeSource(TableColumnCountLimit-1))
	require.NoError(t, err)
	require.Equal(t, plan.AlterTable_INSTANT, pn.GetDdl().GetAlterTable().AlgorithmType)
	require.Len(t, pn.GetDdl().GetAlterTable().CopyTableDef.Cols, TableColumnCountLimit+1)

	// 4096 -> 4097 must be rejected with ErrTooManyFields.
	_, err = buildInstantAddColumn(alterStmt, mock, "db", makeSource(TableColumnCountLimit))
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTooManyFields), "%v", err)

	// Historical table already above 4096 cannot grow further.
	_, err = buildInstantAddColumn(alterStmt, mock, "db", makeSource(TableColumnCountLimit+2))
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTooManyFields), "%v", err)
}

func TestInstantAddShortCharRuneRemap(t *testing.T) {
	mock := NewMockCompilerContext(true, nil)
	var shortChar int8
	mock.ResolveVariableFunc = func(varName string, _, _ bool) (any, error) {
		if varName == "map_short_char_type" {
			return shortChar, nil
		}
		return nil, nil
	}
	stmt, err := mysql.ParseOne(t.Context(), "ALTER TABLE t ADD COLUMN z CHAR(3), ALGORITHM=INSTANT", 1)
	require.NoError(t, err)
	alterStmt := stmt.(*tree.AlterTable)

	makeDef := func(charset uint32, collVer uint32) *plan.TableDef {
		return &plan.TableDef{
			Name:             "t",
			DefaultCharset:   charset,
			CollationVersion: collVer,
			Cols: []*plan.ColDef{
				{Name: "id", Seqnum: 0, Typ: types.T_int32.ToType().PlanType(), Default: &plan.Default{NullAbility: false}},
				{Name: catalog.Row_ID, Seqnum: uint32(objectio.SEQNUM_ROWID), Typ: types.T_Rowid.ToType().PlanType(), Hidden: true},
			},
			Name2ColIndex: map[string]int32{"id": 0, catalog.Row_ID: 1},
			Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		}
	}
	binDef := makeDef(uint32(types.CharsetUTF8MB4Bin), 0)
	ciDef := makeDef(uint32(types.CharsetUTF8MB4UnicodeCI), uint32(types.CollationVersionV1))

	// Route directly through production buildInstantAddColumn (L04):
	// map_short_char_type=0 keeps T_char.
	shortChar = 0
	pn, err := buildInstantAddColumn(alterStmt, mock, "db", binDef)
	require.NoError(t, err)
	alt := pn.GetDdl().GetAlterTable()
	require.Equal(t, int32(types.T_char), alt.Actions[0].GetAddColumn().Type.Id)
	require.Equal(t, int32(types.T_char), FindColumn(alt.CopyTableDef.Cols, "z").Typ.Id)

	// map_short_char_type=1 remaps compatible charset CHAR(3) to T_rune3.
	shortChar = 1
	pn, err = buildInstantAddColumn(alterStmt, mock, "db", binDef)
	require.NoError(t, err)
	alt = pn.GetDdl().GetAlterTable()
	require.Equal(t, int32(types.T_rune3), alt.Actions[0].GetAddColumn().Type.Id)
	require.Equal(t, int32(types.T_rune3), FindColumn(alt.CopyTableDef.Cols, "z").Typ.Id)

	// Incompatible unicode collation keeps T_char even when map_short_char_type=1.
	pn, err = buildInstantAddColumn(alterStmt, mock, "db", ciDef)
	require.NoError(t, err)
	alt = pn.GetDdl().GetAlterTable()
	require.Equal(t, int32(types.T_char), alt.Actions[0].GetAddColumn().Type.Id)
	require.Equal(t, int32(types.T_char), FindColumn(alt.CopyTableDef.Cols, "z").Typ.Id)
}

func TestInstantAddExistingIndexWhitelist(t *testing.T) {
	for _, tc := range []struct {
		name    string
		idx     *plan.IndexDef
		allowed bool
	}{
		{name: "default_btree", idx: &plan.IndexDef{IndexName: "idx_a", Parts: []string{"a"}}, allowed: true},
		{name: "explicit_btree", idx: &plan.IndexDef{IndexName: "idx_a", IndexAlgo: catalog.MoIndexBTreeAlgo.ToString(), Parts: []string{"a"}}, allowed: true},
		{name: "unique", idx: &plan.IndexDef{IndexName: "uk_a", Unique: true, Parts: []string{"a"}}, allowed: true},
		{name: "rtree_rejected", idx: &plan.IndexDef{IndexName: "idx_r", IndexAlgo: catalog.MoIndexRTreeAlgo.ToString(), Parts: []string{"a"}}, allowed: false},
		{name: "master_rejected", idx: &plan.IndexDef{IndexName: "idx_m", IndexAlgo: catalog.MOIndexMasterAlgo.ToString(), Parts: []string{"a"}}, allowed: false},
		{name: "fulltext_rejected", idx: &plan.IndexDef{IndexName: "idx_ft", IndexAlgo: catalog.MOIndexFullTextAlgo.ToString(), Parts: []string{"a"}}, allowed: false},
		{name: "ivfflat_rejected", idx: &plan.IndexDef{IndexName: "idx_v", IndexAlgo: catalog.MoIndexIvfFlatAlgo.ToString(), Parts: []string{"a"}}, allowed: false},
		{name: "hnsw_rejected", idx: &plan.IndexDef{IndexName: "idx_h", IndexAlgo: catalog.MoIndexHnswAlgo.ToString(), Parts: []string{"a"}}, allowed: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			def := &plan.TableDef{
				Cols:    []*plan.ColDef{{Name: "a", Seqnum: 0}},
				Indexes: []*plan.IndexDef{tc.idx},
			}
			allowed := isSchemaEvolvedAllowedIndexDef(tc.idx) && functionalIndexColumn(def, tc.idx) == nil
			require.Equal(t, tc.allowed, allowed)
		})
	}
}
