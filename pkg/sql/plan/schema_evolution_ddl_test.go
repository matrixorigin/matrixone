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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestPreserveEvolvedCloneLayout(t *testing.T) {
	ctx := context.Background()

	t.Run("composite PK evolved table preserves non-monotonic seqnums, CompPkeyCol, and SchemaEvolved", func(t *testing.T) {
		src := &TableDef{
			Name:        "src",
			FeatureFlag: features.SchemaEvolved,
			Cols: []*ColDef{
				{Name: "a", Seqnum: 0},
				{Name: "b", Seqnum: 1},
				{Name: "added_tail", Seqnum: 5},
				{Name: catalog.CPrimaryKeyColName, Seqnum: 2, Hidden: true},
				{Name: catalog.Row_ID, Seqnum: 65535, Hidden: true},
			},
			Pkey: &PrimaryKeyDef{
				PkeyColName: catalog.CPrimaryKeyColName,
				Names:       []string{"a", "b"},
				CompPkeyCol: &ColDef{Name: catalog.CPrimaryKeyColName, Seqnum: 2, Hidden: true},
			},
		}
		// Reconstructed CREATE TABLE produces dense seqnums [0, 1, 2, 3].
		dst := &TableDef{
			Name: "dst",
			Cols: []*ColDef{
				{Name: "a", Seqnum: 0},
				{Name: "b", Seqnum: 1},
				{Name: "added_tail", Seqnum: 2},
				{Name: catalog.CPrimaryKeyColName, Seqnum: 3, Hidden: true},
			},
			Pkey: &PrimaryKeyDef{
				PkeyColName: catalog.CPrimaryKeyColName,
				Names:       []string{"a", "b"},
				CompPkeyCol: &ColDef{Name: catalog.CPrimaryKeyColName, Seqnum: 3, Hidden: true},
			},
		}

		require.NoError(t, preserveEvolvedCloneLayout(ctx, dst, src, src.Name))
		require.True(t, features.IsSchemaEvolved(dst.FeatureFlag))
		require.Len(t, dst.Cols, 4)
		require.Equal(t, []string{"a", "b", "added_tail", catalog.CPrimaryKeyColName}, []string{
			dst.Cols[0].Name, dst.Cols[1].Name, dst.Cols[2].Name, dst.Cols[3].Name,
		})
		require.Equal(t, []uint32{0, 1, 5, 2}, []uint32{
			dst.Cols[0].Seqnum, dst.Cols[1].Seqnum, dst.Cols[2].Seqnum, dst.Cols[3].Seqnum,
		})
		require.Equal(t, uint32(2), dst.Pkey.CompPkeyCol.Seqnum)
		require.Equal(t, int32(2), dst.Name2ColIndex["added_tail"])
		require.Equal(t, int32(3), dst.Name2ColIndex[catalog.CPrimaryKeyColName])
	})

	t.Run("fake PK evolved table preserves non-monotonic seqnums and column order", func(t *testing.T) {
		src := &TableDef{
			Name:        "src_fakepk",
			FeatureFlag: features.SchemaEvolved,
			Cols: []*ColDef{
				{Name: "a", Seqnum: 0},
				{Name: "x", Seqnum: 3},
				{Name: catalog.FakePrimaryKeyColName, Seqnum: 1, Hidden: true},
			},
		}
		dst := &TableDef{
			Name: "dst_fakepk",
			Cols: []*ColDef{
				{Name: "a", Seqnum: 0},
				{Name: "x", Seqnum: 1},
				{Name: catalog.FakePrimaryKeyColName, Seqnum: 2, Hidden: true},
			},
		}
		require.NoError(t, preserveEvolvedCloneLayout(ctx, dst, src, src.Name))
		require.True(t, features.IsSchemaEvolved(dst.FeatureFlag))
		require.Equal(t, []string{"a", "x", catalog.FakePrimaryKeyColName}, []string{
			dst.Cols[0].Name, dst.Cols[1].Name, dst.Cols[2].Name,
		})
		require.Equal(t, []uint32{0, 3, 1}, []uint32{
			dst.Cols[0].Seqnum, dst.Cols[1].Seqnum, dst.Cols[2].Seqnum,
		})
	})

	t.Run("non-evolved source is untouched", func(t *testing.T) {
		src := &TableDef{Name: "plain", Cols: []*ColDef{{Name: "a", Seqnum: 0}}}
		dst := &TableDef{Name: "plain_clone", Cols: []*ColDef{{Name: "a", Seqnum: 0}}}
		require.NoError(t, preserveEvolvedCloneLayout(ctx, dst, src, src.Name))
		require.False(t, features.IsSchemaEvolved(dst.FeatureFlag))
	})

	t.Run("reorders destination columns when source physical order differs", func(t *testing.T) {
		src := &TableDef{
			Name:        "src_reordered",
			FeatureFlag: features.SchemaEvolved,
			Cols: []*ColDef{
				{Name: "a", Seqnum: 0},
				{Name: "tail", Seqnum: 5},
				{Name: "b", Seqnum: 1},
				{Name: catalog.CPrimaryKeyColName, Seqnum: 2, Hidden: true},
			},
		}
		dst := &TableDef{
			Name: "dst_reordered",
			Cols: []*ColDef{
				{Name: "a", Seqnum: 0},
				{Name: "b", Seqnum: 1},
				{Name: "tail", Seqnum: 2},
				{Name: catalog.CPrimaryKeyColName, Seqnum: 3, Hidden: true},
			},
		}
		require.NoError(t, preserveEvolvedCloneLayout(ctx, dst, src, src.Name))
		require.Equal(t, []string{"a", "tail", "b", catalog.CPrimaryKeyColName}, []string{
			dst.Cols[0].Name, dst.Cols[1].Name, dst.Cols[2].Name, dst.Cols[3].Name,
		})
		require.Equal(t, []uint32{0, 5, 1, 2}, []uint32{
			dst.Cols[0].Seqnum, dst.Cols[1].Seqnum, dst.Cols[2].Seqnum, dst.Cols[3].Seqnum,
		})
	})

	t.Run("partitioned evolved source fails closed in v1 and cites source table", func(t *testing.T) {
		// Mirror buildCreateTable where srcDef.Name was overwritten with dstName before calling preserveEvolvedCloneLayout.
		src := &TableDef{
			Name:        "dst_part",
			FeatureFlag: features.SchemaEvolved | features.Partitioned,
			Cols:        []*ColDef{{Name: "a", Seqnum: 0}, {Name: "b", Seqnum: 2}},
		}
		dst := &TableDef{
			Name: "dst_part",
			Cols: []*ColDef{{Name: "a", Seqnum: 0}, {Name: "b", Seqnum: 1}},
		}
		err := preserveEvolvedCloneLayout(ctx, dst, src, "src_part")
		require.Error(t, err)
		require.ErrorContains(t, err, "src_part")
		require.NotContains(t, err.Error(), "dst_part")
		require.ErrorContains(t, err, "ALGORITHM=COPY")
	})

	t.Run("column mismatch fails closed", func(t *testing.T) {
		src := &TableDef{
			Name:        "src",
			FeatureFlag: features.SchemaEvolved,
			Cols:        []*ColDef{{Name: "a", Seqnum: 0}, {Name: "b", Seqnum: 2}},
		}
		dst := &TableDef{
			Name: "dst",
			Cols: []*ColDef{{Name: "a", Seqnum: 0}},
		}
		require.ErrorContains(t, preserveEvolvedCloneLayout(ctx, dst, src, src.Name), "missing source column")
	})
}

func TestCheckSchemaEvolvedAddIndexAllowed(t *testing.T) {
	ctx := context.Background()
	evolved := &TableDef{Name: "t_evolved", FeatureFlag: features.SchemaEvolved}
	ordinary := &TableDef{Name: "t_plain"}

	allowed := []struct {
		name string
		def  *plan.IndexDef
	}{
		{name: "default secondary", def: &plan.IndexDef{IndexName: "idx_def", IndexAlgo: ""}},
		{name: "explicit btree", def: &plan.IndexDef{IndexName: "idx_bt", IndexAlgo: catalog.MoIndexBTreeAlgo.ToString()}},
		{name: "uppercase BTREE", def: &plan.IndexDef{IndexName: "idx_bt_upper", IndexAlgo: "BTREE"}},
		{name: "unique default", def: &plan.IndexDef{IndexName: "uk_def", Unique: true, IndexAlgo: ""}},
		{name: "unique btree", def: &plan.IndexDef{IndexName: "uk_bt", Unique: true, IndexAlgo: catalog.MoIndexBTreeAlgo.ToString()}},
	}
	for _, tc := range allowed {
		t.Run("allow/"+tc.name, func(t *testing.T) {
			require.NoError(t, CheckSchemaEvolvedAddIndexAllowed(ctx, evolved, []*plan.IndexDef{tc.def}))
		})
	}

	rejected := []struct {
		name string
		def  *plan.IndexDef
	}{
		{name: "rtree (must not inherit IsRegularIndexAlgo)", def: &plan.IndexDef{IndexName: "idx_rt", IndexAlgo: catalog.MoIndexRTreeAlgo.ToString()}},
		{name: "master", def: &plan.IndexDef{IndexName: "idx_m", IndexAlgo: catalog.MOIndexMasterAlgo.ToString()}},
		{name: "fulltext", def: &plan.IndexDef{IndexName: "idx_ft", IndexAlgo: catalog.MOIndexFullTextAlgo.ToString()}},
		{name: "fulltext2", def: &plan.IndexDef{IndexName: "idx_ft2", IndexAlgo: "fulltext2"}},
		{name: "ivfflat", def: &plan.IndexDef{IndexName: "idx_ivf", IndexAlgo: catalog.MoIndexIvfFlatAlgo.ToString()}},
		{name: "hnsw", def: &plan.IndexDef{IndexName: "idx_hnsw", IndexAlgo: catalog.MoIndexHnswAlgo.ToString()}},
		{name: "cagra", def: &plan.IndexDef{IndexName: "idx_cagra", IndexAlgo: catalog.MoIndexCagraAlgo.ToString()}},
		{name: "ivfpq", def: &plan.IndexDef{IndexName: "idx_ivfpq", IndexAlgo: "ivfpq"}},
	}
	for _, tc := range rejected {
		t.Run("reject/"+tc.name, func(t *testing.T) {
			err := CheckSchemaEvolvedAddIndexAllowed(ctx, evolved, []*plan.IndexDef{tc.def})
			require.Error(t, err)
			require.ErrorContains(t, err, "ALGORITHM=COPY")
			require.NoError(t, CheckSchemaEvolvedAddIndexAllowed(ctx, ordinary, []*plan.IndexDef{tc.def}))
		})
	}
}

type evolvedIndexTestCtx struct {
	CompilerContext
	ctx     context.Context
	rootSQL string
}

func (c *evolvedIndexTestCtx) GetContext() context.Context { return c.ctx }
func (c *evolvedIndexTestCtx) GetRootSql() string          { return c.rootSQL }
func (c *evolvedIndexTestCtx) ResolveVariable(varName string, _, _ bool) (any, error) {
	if varName == "sql_mode" {
		return "", nil
	}
	return nil, nil
}

func TestSchemaEvolvedParsedIndexAdmission(t *testing.T) {
	ctx := context.Background()
	evolved := &TableDef{Name: "t", FeatureFlag: features.SchemaEvolved}
	ordinary := &TableDef{Name: "t"}

	createCases := []struct {
		name      string
		sql       string
		wantAllow bool
	}{
		{name: "create_default", sql: "create index ix on t(v)", wantAllow: true},
		{name: "create_btree", sql: "create index ix on t(v) using btree", wantAllow: true},
		{name: "create_unique_default", sql: "create unique index uk on t(v)", wantAllow: true},
		{name: "create_unique_btree", sql: "create unique index uk on t(v) using btree", wantAllow: true},
		{name: "create_unique_prefix_master", sql: "create unique index uk using master on t(v)", wantAllow: false},
		{name: "create_unique_suffix_hash", sql: "create unique index uk on t(v) using hash", wantAllow: false},
		{name: "create_spatial", sql: "create spatial index sp on t(v)", wantAllow: false},
		{name: "create_rtree", sql: "create index rt on t(v) using rtree", wantAllow: false},
		{name: "create_fulltext", sql: "create fulltext index ft on t(v)", wantAllow: false},
		{name: "create_fulltext2", sql: "create fulltext2 index ft2 on t(v)", wantAllow: false},
		{name: "create_ivfflat", sql: "create index ivf using ivfflat on t(v)", wantAllow: false},
		{name: "create_hnsw", sql: "create index hnsw_i using hnsw on t(v)", wantAllow: false},
	}
	for _, tc := range createCases {
		t.Run("create/"+tc.name, func(t *testing.T) {
			stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			ci, ok := stmt.(*tree.CreateIndex)
			require.True(t, ok)

			err = checkSchemaEvolvedCreateIndexStmt(ctx, evolved, ci)
			if tc.wantAllow {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.ErrorContains(t, err, "ALGORITHM=COPY")
			}
			require.NoError(t, checkSchemaEvolvedCreateIndexStmt(ctx, ordinary, ci))
		})
	}

	alterCases := []struct {
		name      string
		sql       string
		rootSQL   string
		wantAllow bool
	}{
		{name: "alter_default", sql: "alter table t add index ix(v)", wantAllow: true},
		{name: "alter_prefix_btree", sql: "alter table t add index ix using btree (v)", wantAllow: true},
		{name: "alter_suffix_btree", sql: "alter table t add index ix(v) using btree", wantAllow: true},
		{name: "alter_unique_default", sql: "alter table t add unique index uk(v)", wantAllow: true},
		{name: "alter_unique_prefix_btree", sql: "alter table t add constraint uk unique using btree (v)", wantAllow: true},
		{name: "alter_unique_type_btree", sql: "alter table t add unique index uk type btree (v)", wantAllow: true},
		{name: "alter_unique_suffix_btree", sql: "alter table t add unique index uk(v) using btree", wantAllow: true},
		{name: "alter_suffix_master", sql: "alter table t add index ix(v) using master", wantAllow: false},
		{name: "alter_prefix_master", sql: "alter table t add index ix using master (v)", wantAllow: false},
		{name: "alter_unique_type_master", sql: "alter table t add unique index uk type master (v)", wantAllow: false},
		{name: "alter_constraint_unique_type_rtree", sql: "alter table t add constraint uk unique index ix type rtree (v)", wantAllow: false},
		{name: "alter_unique_type_master_and_suffix_btree", sql: "alter table t add unique index uk type master (v) using btree", wantAllow: false},
		{name: "alter_constraint_unique_prefix_rtree", sql: "alter table t add constraint uk unique using rtree (v)", wantAllow: false},
		{name: "alter_unique_suffix_hash", sql: "alter table t add unique index uk(v) using hash", wantAllow: false},
		{name: "alter_multi_action_copy_bypass", sql: "alter table t add column x int, add index ix using master (v)", wantAllow: false},
		{name: "alter_multi_action_suffix_bypass", sql: "alter table t add column x int, add index ix(v) using master", wantAllow: false},
		{name: "alter_multi_action_unique_type_bypass", sql: "alter table t add column x int, add unique index uk type master (v)", wantAllow: false},
		{name: "alter_explicit_copy_escape_hatch", sql: "alter table t algorithm=copy, add index ix using master (v)", wantAllow: true},
		{name: "alter_functional_index_allowed", sql: "alter table t add index ix((id + 1))", wantAllow: true},
		{name: "alter_check_convert_using_not_false_positive", sql: "alter table t add index ix(v), add check (convert(v using utf8mb4) <> '')", wantAllow: true},
		{
			name:      "multi_stmt_other_table_using_master_not_false_positive",
			sql:       "alter table t add index ix(v)",
			rootSQL:   "alter table other_tbl add index o using master (v); alter table t add index ix(v)",
			wantAllow: true,
		},
		{
			name:      "multi_stmt_same_table_name_cross_db_not_contaminated",
			sql:       "alter table db1.t add index ix(v)",
			rootSQL:   "alter table db1.t add index ix(v); alter table db2.t add index iy using master (v)",
			wantAllow: true,
		},
		{
			name:      "multi_stmt_same_table_later_copy_using_master_not_contaminated",
			sql:       "alter table db1.t add index ix(v)",
			rootSQL:   "alter table db1.t add index ix(v); alter table db1.t algorithm=copy, add index iy using master (v)",
			wantAllow: true,
		},
	}
	for _, tc := range alterCases {
		t.Run("alter/"+tc.name, func(t *testing.T) {
			stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			at, ok := stmt.(*tree.AlterTable)
			require.True(t, ok)

			rootSQL := tc.rootSQL
			if rootSQL == "" {
				rootSQL = tc.sql
			}
			cctx := &evolvedIndexTestCtx{ctx: ctx, rootSQL: rootSQL}
			err = checkSchemaEvolvedAlterAddIndexes(cctx, evolved, at.Options)
			if tc.wantAllow {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.ErrorContains(t, err, "ALGORITHM=COPY")
			}
			require.NoError(t, checkSchemaEvolvedAlterAddIndexes(cctx, ordinary, at.Options))
		})
	}

	// Non-evolved compatibility & formatter byte stability:
	// 1. Trailing USING on ALTER INDEX / UNIQUE does not allocate or mutate
	//    IndexOption.IType, keeping ordinary-table functional-index and native
	//    Unicode secondary-index checks identical to base.
	// 2. Default Format output keeps exact upstream bytes (including zero-valued
	//    IndexOption like KEY_BLOCK_SIZE=0), while WithPreserveIndexType()
	//    losslessly round-trips trailing USING and UNIQUE TYPE/USING clauses.
	t.Run("non_evolved_index_option_and_format_stability", func(t *testing.T) {
		fnStmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "alter table t add index ix((id + 1)) using hash", 1)
		require.NoError(t, err)
		defer fnStmt.Free()
		fnIdx := fnStmt.(*tree.AlterTable).Options[0].(*tree.AlterOptionAdd).Def.(*tree.Index)
		require.Equal(t, tree.INDEX_TYPE_INVALID, fnIdx.KeyType)
		require.Equal(t, tree.INDEX_TYPE_HASH, fnIdx.TrailingKeyType)
		require.Nil(t, fnIdx.IndexOption, "trailing USING must not fabricate IndexOption for ordinary-table callers")
		require.False(t, hasUnsupportedNativeUnicodeSecondaryIndex([]*tree.Index{fnIdx}))

		zeroOptStmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "alter table t add index ix(v) KEY_BLOCK_SIZE=0", 1)
		require.NoError(t, err)
		defer zeroOptStmt.Free()
		require.Equal(t, "alter table t add index ix (v) ", tree.String(zeroOptStmt, dialect.MYSQL))

		for _, raw := range []string{
			"alter table t add index ix(v) using master",
			"alter table t add index ix(v) using bm25",
			"alter table t add unique index uk type master (v)",
			"alter table t add unique index uk(v) using rtree",
		} {
			parsed, err := parsers.ParseOne(ctx, dialect.MYSQL, raw, 1)
			require.NoError(t, err)
			reserialized := tree.StringWithOpts(parsed, dialect.MYSQL, tree.WithSingleQuoteString(), tree.WithQuoteIdentifier(), tree.WithPreserveIndexType())
			parsed.Free()

			reparsed, err := parsers.ParseOne(ctx, dialect.MYSQL, reserialized, 1)
			require.NoError(t, err, "WithPreserveIndexType SQL must remain valid: %s", reserialized)
			err = checkSchemaEvolvedAlterAddIndexes(&evolvedIndexTestCtx{ctx: ctx}, evolved, reparsed.(*tree.AlterTable).Options)
			reparsed.Free()
			require.Error(t, err, "re-parsed SQL must still reject evolved table: %s", reserialized)
			require.ErrorContains(t, err, "ALGORITHM=COPY")
		}
	})
}
