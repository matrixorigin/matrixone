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

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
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

func TestSchemaEvolvedParsedIndexAdmission(t *testing.T) {
	ctx := context.Background()
	evolved := &TableDef{Name: "t", FeatureFlag: features.SchemaEvolved}
	ordinary := &TableDef{Name: "t"}

	newIndexContext := func(t *testing.T, rootSQL string) CompilerContext {
		c := NewMockCompilerContext2(gomock.NewController(t))
		c.EXPECT().GetContext().Return(ctx).AnyTimes()
		c.EXPECT().GetRootSql().Return(rootSQL).AnyTimes()
		c.EXPECT().ResolveVariable("sql_mode", gomock.Any(), gomock.Any()).Return("", nil).AnyTimes()
		return c
	}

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
			cctx := newIndexContext(t, rootSQL)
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
		fnStmt := mustParseStmt(t, ctx, "alter table t add index ix((id + 1)) using hash")
		defer fnStmt.Free()
		fnIdx := fnStmt.(*tree.AlterTable).Options[0].(*tree.AlterOptionAdd).Def.(*tree.Index)
		require.Equal(t, tree.INDEX_TYPE_INVALID, fnIdx.KeyType)
		require.Equal(t, tree.INDEX_TYPE_HASH, fnIdx.TrailingKeyType)
		require.Nil(t, fnIdx.IndexOption, "trailing USING must not fabricate IndexOption for ordinary-table callers")
		require.False(t, hasUnsupportedNativeUnicodeSecondaryIndex([]*tree.Index{fnIdx}))

		zeroOptStmt := mustParseStmt(t, ctx, "alter table t add index ix(v) KEY_BLOCK_SIZE=0")
		defer zeroOptStmt.Free()
		require.Equal(t, "alter table t add index ix (v) ", tree.String(zeroOptStmt, dialect.MYSQL))

		for _, raw := range []string{
			"alter table t add index ix(v) using master",
			"alter table t add index ix(v) using bm25",
			"alter table t add unique index uk type master (v)",
			"alter table t add unique index uk(v) using rtree",
		} {
			parsed := mustParseStmt(t, ctx, raw)
			reserialized := tree.StringWithOpts(parsed, dialect.MYSQL, tree.WithSingleQuoteString(), tree.WithQuoteIdentifier(), tree.WithPreserveIndexType())
			parsed.Free()

			reparsed, err := parsers.ParseOne(ctx, dialect.MYSQL, reserialized, 1)
			require.NoError(t, err, "WithPreserveIndexType SQL must remain valid: %s", reserialized)
			err = checkSchemaEvolvedAlterAddIndexes(newIndexContext(t, ""), evolved, reparsed.(*tree.AlterTable).Options)
			reparsed.Free()
			require.Error(t, err, "re-parsed SQL must still reject evolved table: %s", reserialized)
			require.ErrorContains(t, err, "ALGORITHM=COPY")
		}
	})
}

func TestSchemaEvolvedAddForeignKeyRequiresCopy(t *testing.T) {
	ctx := context.Background()
	evolved := &TableDef{Name: "c", FeatureFlag: features.SchemaEvolved}
	ordinary := &TableDef{Name: "c"}

	for _, tc := range []struct {
		name        string
		sql         string
		evolvedAlg  plan.AlterTable_AlgorithmType
		evolvedErr  string
		ordinaryAlg plan.AlterTable_AlgorithmType
		ordinaryErr string
	}{
		{
			name:        "default",
			sql:         "alter table c add constraint fk_c foreign key (pid) references p(id) on delete set null",
			evolvedAlg:  plan.AlterTable_COPY,
			ordinaryAlg: plan.AlterTable_INPLACE,
		},
		{
			name:        "explicit_copy",
			sql:         "alter table c add constraint fk_c foreign key (pid) references p(id), algorithm=copy",
			evolvedAlg:  plan.AlterTable_COPY,
			ordinaryAlg: plan.AlterTable_COPY,
		},
		{
			name:        "explicit_inplace",
			sql:         "alter table c add constraint fk_c foreign key (pid) references p(id), algorithm=inplace",
			evolvedErr:  "requires ALGORITHM=COPY",
			ordinaryAlg: plan.AlterTable_INPLACE,
		},
		{
			name:        "explicit_instant",
			sql:         "alter table c add constraint fk_c foreign key (pid) references p(id), algorithm=instant",
			evolvedErr:  "requires ALGORITHM=COPY",
			ordinaryAlg: plan.AlterTable_INSTANT,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt := mustParseStmt(t, ctx, tc.sql)
			defer stmt.Free()
			at := stmt.(*tree.AlterTable)

			alg, err := resolveAlterTableAlgorithm(ctx, at.Options, evolved, false, "")
			if tc.evolvedErr != "" {
				require.ErrorContains(t, err, tc.evolvedErr)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.evolvedAlg, alg)
			}

			algOrd, errOrd := resolveAlterTableAlgorithm(ctx, at.Options, ordinary, false, "")
			if tc.ordinaryErr != "" {
				require.ErrorContains(t, errOrd, tc.ordinaryErr)
			} else {
				require.NoError(t, errOrd)
				require.Equal(t, tc.ordinaryAlg, algOrd)
			}
		})
	}
}

func TestLegacyPreInsertReordersEvolvedColumnsToCatalogOrder(t *testing.T) {
	appendInstantCol := func(table *TableDef, name string) {
		insertPos := len(table.Cols)
		for i, col := range table.Cols {
			if col.Name == catalog.Row_ID {
				insertPos = i
				break
			}
		}
		added := &ColDef{
			Name:       name,
			OriginName: name,
			Typ:        Type{Id: int32(types.T_int32), Width: 32},
			Default:    &plan.Default{NullAbility: true},
		}
		table.Cols = append(table.Cols[:insertPos], append([]*ColDef{added}, table.Cols[insertPos:]...)...)
		table.Name2ColIndex = make(map[string]int32, len(table.Cols))
		for i, col := range table.Cols {
			col.ColId = uint64(i + 1)
			table.Name2ColIndex[col.Name] = int32(i)
		}
		table.FeatureFlag |= features.SchemaEvolved
	}

	colNames := func(cols []*ColDef) []string {
		names := make([]string, 0, len(cols))
		for _, col := range cols {
			names = append(names, col.Name)
		}
		return names
	}

	t.Run("evolved_cluster_by_no_pk_odku_reorders_to_catalog_order", func(t *testing.T) {
		ctx := newTestCompiler(t, true)
		ddl := mustPlanWithContext(t, t.Context(), ctx, "create table cb_odku (a int, b int) cluster by (a, b)")
		table := ddl.GetDdl().GetCreateTable().TableDef
		table.TblId = 990401
		appendInstantCol(table, "c")
		ctx.tables["cb_odku"] = table
		ctx.objects["cb_odku"] = &ObjectRef{Obj: int64(table.TblId), SchemaName: "tpch", ObjName: "cb_odku"}

		stmt := mustParseStmt(t, t.Context(), "insert into cb_odku values (1, 2, 3) on duplicate key update c = 4")
		defer stmt.Free()
		built, err := BuildPlan(ctx, stmt, false, nil)
		require.NoError(t, err)
		require.NotNil(t, built)

		var insertNode *Node
		var reorderNode *Node
		for _, n := range built.GetQuery().Nodes {
			if n.NodeType == plan.Node_INSERT {
				insertNode = n
			}
			if n.NodeType == plan.Node_PROJECT && len(n.Children) == 1 && built.GetQuery().Nodes[n.Children[0]].NodeType == plan.Node_PRE_INSERT {
				reorderNode = n
			}
		}
		require.NotNil(t, insertNode, "no-PK ODKU must fall back to legacy Node_INSERT")
		require.NotNil(t, reorderNode, "evolved cluster-by legacy insert must reorder PRE_INSERT output")
		require.Equal(t,
			[]string{"a", "b", catalog.FakePrimaryKeyColName, table.ClusterBy.Name, "c"},
			colNames(insertNode.InsertCtx.TableDef.Cols),
		)
		require.Len(t, reorderNode.ProjectList, 5)
		require.Equal(t, int32(4), reorderNode.ProjectList[3].GetCol().ColPos)
		require.Equal(t, int32(3), reorderNode.ProjectList[4].GetCol().ColPos)
	})

	t.Run("non_evolved_cluster_by_no_pk_odku_skips_reorder_project", func(t *testing.T) {
		ctx := newTestCompiler(t, true)
		ddl := mustPlanWithContext(t, t.Context(), ctx, "create table cb_plain (a int, b int) cluster by (a, b)")
		table := ddl.GetDdl().GetCreateTable().TableDef
		table.TblId = 990402
		table.Name2ColIndex = make(map[string]int32, len(table.Cols))
		for i, col := range table.Cols {
			col.ColId = uint64(i + 1)
			table.Name2ColIndex[col.Name] = int32(i)
		}
		ctx.tables["cb_plain"] = table
		ctx.objects["cb_plain"] = &ObjectRef{Obj: int64(table.TblId), SchemaName: "tpch", ObjName: "cb_plain"}

		stmt := mustParseStmt(t, t.Context(), "insert into cb_plain values (1, 2) on duplicate key update a = 3")
		defer stmt.Free()
		built, err := BuildPlan(ctx, stmt, false, nil)
		require.NoError(t, err)
		for _, n := range built.GetQuery().Nodes {
			if n.NodeType == plan.Node_PROJECT && len(n.Children) == 1 {
				require.NotEqual(t, plan.Node_PRE_INSERT, built.GetQuery().Nodes[n.Children[0]].NodeType,
					"non-evolved table must not add a reorder PROJECT after PRE_INSERT")
			}
		}
	})

	t.Run("legacy_self_fk_load_evolved_cpk_reorders_to_catalog_order", func(t *testing.T) {
		ctx := newTestCompiler(t, true)
		ddl := mustPlanWithContext(t, t.Context(), ctx, "create table self_fk_cpk (id int, b int, parent_id int, parent_b int, primary key (id, b))")
		table := ddl.GetDdl().GetCreateTable().TableDef
		table.TblId = 990403
		appendInstantCol(table, "extra")
		table.Fkeys = []*plan.ForeignKeyDef{{
			Name:        "fk_self",
			Cols:        []uint64{table.Cols[2].ColId, table.Cols[3].ColId},
			ForeignTbl:  0,
			ForeignCols: []uint64{table.Cols[0].ColId, table.Cols[1].ColId},
		}}
		ctx.tables["self_fk_cpk"] = table
		ctx.objects["self_fk_cpk"] = &ObjectRef{Obj: int64(table.TblId), SchemaName: "tpch", ObjName: "self_fk_cpk"}

		stmt := mustParseStmt(t, t.Context(),
			"load data inline format='csv', data='1,2,1,2,9\n' into table self_fk_cpk fields terminated by ','")
		defer stmt.Free()
		built, err := bindAndOptimizeLoadQuery(ctx, stmt.(*tree.Load), false, true)
		require.NoError(t, err)

		var insertNode *Node
		for _, n := range built.GetQuery().Nodes {
			if n.NodeType == plan.Node_INSERT && n.InsertCtx != nil && n.InsertCtx.TableDef.Name == "self_fk_cpk" {
				insertNode = n
			}
		}
		require.NotNil(t, insertNode)
		require.Equal(t,
			[]string{"id", "b", "parent_id", "parent_b", catalog.CPrimaryKeyColName, "extra"},
			colNames(insertNode.InsertCtx.TableDef.Cols),
		)
	})

	t.Run("rebuild_insert_col_pos_and_update_reorder_exclude_cluster_by_and_keep_rowid", func(t *testing.T) {
		ctx := newTestCompiler(t, true)
		ddl := mustPlanWithContext(t, t.Context(), ctx, "create table upd_cb (a int, b int, pid int) cluster by (a, b)")
		table := ddl.GetDdl().GetCreateTable().TableDef
		table.TblId = 990404
		appendInstantCol(table, "n")

		// Verify rebuildInsertColPos excludes both __mo_cluster_by and __mo_rowid.
		insertPos := rebuildInsertColPos(table, map[string]int{"pid": 10})
		require.Equal(t, []int{0, 1, 10, 3, 5}, insertPos)

		// Verify reorderLegacyPreInsertCols for isUpdate=true reorders cbkey before n
		// while preserving the trailing __mo_rowid slot.
		builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
		builder.queryCreated = true
		bindCtx := NewBindContext(builder, nil)
		updateTable := CloneTableDefForPlan(table, false)
		filtered := make([]*ColDef, 0, len(table.Cols))
		for _, col := range table.Cols {
			if !isLegacyUpdateExcludedHiddenCol(col) {
				filtered = append(filtered, col)
			}
		}
		updateTable.Cols = filtered
		inputProj := make([]*Expr, 0, len(filtered)+1)
		for i, col := range filtered {
			inputProj = append(inputProj, plan.NewColExpr(col.Typ, 0, int32(i), col.Name))
		}
		inputProj = append(inputProj, plan.NewColExpr(Type{Id: int32(types.T_Rowid)}, 0, int32(len(filtered)), catalog.Row_ID))
		srcID := builder.appendNode(&Node{NodeType: plan.Node_PROJECT, ProjectList: inputProj}, bindCtx)
		outID, preID := appendPreInsertNode(builder, bindCtx, &ObjectRef{SchemaName: "tpch", ObjName: "upd_cb"}, updateTable, srcID, true, table.Cols)
		require.NotEqual(t, preID, outID, "expected reorder PROJECT node after PRE_INSERT")
		require.Equal(t,
			[]string{"a", "b", "pid", catalog.FakePrimaryKeyColName, table.ClusterBy.Name, "n"},
			colNames(updateTable.Cols),
		)
		outNode := builder.qry.Nodes[outID]
		require.Equal(t, plan.Node_PROJECT, outNode.NodeType)
		require.Len(t, outNode.ProjectList, 7) // 6 data/key cols + trailing __mo_rowid
		require.Equal(t, int32(5), outNode.ProjectList[4].GetCol().ColPos)
		require.Equal(t, int32(4), outNode.ProjectList[5].GetCol().ColPos)
		require.Equal(t, int32(6), outNode.ProjectList[6].GetCol().ColPos)
		require.Equal(t, catalog.Row_ID, outNode.ProjectList[6].GetCol().Name)
	})

	// Regression for pre-createQuery REPLACE -> FK ON DELETE SET NULL on an
	// already-evolved child table (composite PK & composite CLUSTER BY):
	// createQuery()/remapAllColRefs must NOT panic on PRE_INSERT.BindingTags[0]
	// and must map the synthesized hidden key before trailing __mo_rowid.
	for _, tc := range []struct {
		name             string
		childDDL         string
		wantCols         []string
		wantHiddenPos    int
		wantHiddenSrcPos int32
		wantRowIDPos     int
		wantRowIDSrcPos  int32
	}{
		{
			name:             "replace_set_null_pre_create_query_evolved_cpk",
			childDDL:         "create table rep_c_cpk (a int, b int, pid int, primary key (a, b))",
			wantCols:         []string{"a", "b", "pid", catalog.CPrimaryKeyColName, "n"},
			wantHiddenPos:    3,
			wantHiddenSrcPos: 4, // PRE_INSERT outputs [a,b,pid,n,cpkey,rowid]
			wantRowIDPos:     5,
			wantRowIDSrcPos:  5,
		},
		{
			name:             "replace_set_null_pre_create_query_evolved_cluster_by",
			childDDL:         "create table rep_c_cb (a int, b int, pid int) cluster by (a, b)",
			wantCols:         []string{"a", "b", "pid", catalog.FakePrimaryKeyColName, "__mo_cbkey_col_a_b", "n"},
			wantHiddenPos:    4,
			wantHiddenSrcPos: 5, // PRE_INSERT outputs [a,b,pid,fakepk,n,cbkey,rowid]
			wantRowIDPos:     6,
			wantRowIDSrcPos:  6,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newTestCompiler(t, true)
			parentDDL := mustPlanWithContext(t, t.Context(), ctx, "create table rep_p (id int primary key, v int)")
			parent := parentDDL.GetDdl().GetCreateTable().TableDef
			parent.TblId = 990410
			parent.TableType = catalog.SystemOrdinaryRel
			parent.Cols = append(parent.Cols, MakeRowIdColDef())
			parent.Name2ColIndex = make(map[string]int32, len(parent.Cols))
			for i, col := range parent.Cols {
				col.ColId = uint64(i + 1)
				parent.Name2ColIndex[col.Name] = int32(i)
			}

			childDDL := mustPlanWithContext(t, t.Context(), ctx, tc.childDDL)
			child := childDDL.GetDdl().GetCreateTable().TableDef
			child.TblId = 990411
			child.TableType = catalog.SystemOrdinaryRel
			child.Cols = append(child.Cols, MakeRowIdColDef())
			appendInstantCol(child, "n")
			child.Fkeys = []*plan.ForeignKeyDef{{
				Name:        "fk_rep",
				Cols:        []uint64{child.Cols[2].ColId},
				ForeignTbl:  parent.TblId,
				ForeignCols: []uint64{parent.Cols[0].ColId},
				OnDelete:    plan.ForeignKeyDef_SET_NULL,
			}}
			parent.RefChildTbls = []uint64{child.TblId}

			ctx.tables["rep_p"] = parent
			ctx.objects["rep_p"] = &ObjectRef{Obj: int64(parent.TblId), SchemaName: "tpch", ObjName: "rep_p"}
			ctx.id2name[parent.TblId] = parent.Name
			ctx.tables[child.Name] = child
			ctx.objects[child.Name] = &ObjectRef{Obj: int64(child.TblId), SchemaName: "tpch", ObjName: child.Name}
			ctx.id2name[child.TblId] = child.Name

			stmt := mustParseStmt(t, t.Context(), "replace into rep_p values (1, 100)")
			defer stmt.Free()
			built, err := BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)
			require.NotNil(t, built)

			var childInsert *Node
			var reorderProj *Node
			for _, n := range built.GetQuery().Nodes {
				if n.NodeType == plan.Node_INSERT && n.InsertCtx != nil && n.InsertCtx.TableDef.Name == child.Name {
					childInsert = n
				}
				if n.NodeType == plan.Node_PROJECT && len(n.Children) == 1 &&
					built.GetQuery().Nodes[n.Children[0]].NodeType == plan.Node_PRE_INSERT &&
					built.GetQuery().Nodes[n.Children[0]].PreInsertCtx != nil &&
					built.GetQuery().Nodes[n.Children[0]].PreInsertCtx.TableDef.Name == child.Name {
					reorderProj = n
				}
			}
			require.NotNil(t, childInsert, "REPLACE must emit legacy child INSERT step for SET NULL")
			require.NotNil(t, reorderProj, "REPLACE SET NULL on evolved child must retain reorder PROJECT through createQuery")
			wantCols := append([]string(nil), tc.wantCols...)
			if child.ClusterBy != nil {
				wantCols[tc.wantHiddenPos] = child.ClusterBy.Name
			}
			require.Equal(t, wantCols, colNames(childInsert.InsertCtx.TableDef.Cols))
			require.Len(t, reorderProj.ProjectList, len(wantCols)+1)
			require.Equal(t, tc.wantHiddenSrcPos, reorderProj.ProjectList[tc.wantHiddenPos].GetCol().ColPos)
			require.Equal(t, tc.wantRowIDSrcPos, reorderProj.ProjectList[tc.wantRowIDPos].GetCol().ColPos)
		})
	}

	// Ordinary (non-evolved) child tables under REPLACE -> FK ON DELETE SET NULL
	// must NOT get an unreferenced BindingTag on the PRE_INSERT input PROJECT
	// (which would prune PRE_INSERT inputs down to 1 column) and must skip any
	// reorder PROJECT.
	for _, tc := range []struct {
		name               string
		childDDL           string
		wantPreInsertWidth int
		wantInsertCols     []string
	}{
		{
			name:               "replace_set_null_pre_create_query_ordinary_single_pk",
			childDDL:           "create table rep_ord_pk (id int primary key, pid int, v int)",
			wantPreInsertWidth: 4, // [id, pid, v, rowid]
			wantInsertCols:     []string{"id", "pid", "v"},
		},
		{
			name:               "replace_set_null_pre_create_query_ordinary_cpk",
			childDDL:           "create table rep_ord_cpk (a int, b int, pid int, primary key (a, b))",
			wantPreInsertWidth: 4, // [a, b, pid, rowid]
			wantInsertCols:     []string{"a", "b", "pid", catalog.CPrimaryKeyColName},
		},
		{
			name:               "replace_set_null_pre_create_query_ordinary_cluster_by",
			childDDL:           "create table rep_ord_cb (a int, b int, pid int) cluster by (a, b)",
			wantPreInsertWidth: 5, // [a, b, pid, fakepk, rowid]
			wantInsertCols:     []string{"a", "b", "pid", catalog.FakePrimaryKeyColName, "__mo_cbkey_col_a_b"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newTestCompiler(t, true)
			parentDDL := mustPlanWithContext(t, t.Context(), ctx, "create table rep_ord_p (id int primary key, v int)")
			parent := parentDDL.GetDdl().GetCreateTable().TableDef
			parent.TblId = 990415
			parent.TableType = catalog.SystemOrdinaryRel
			parent.Cols = append(parent.Cols, MakeRowIdColDef())
			parent.Name2ColIndex = make(map[string]int32, len(parent.Cols))
			for i, col := range parent.Cols {
				col.ColId = uint64(i + 1)
				parent.Name2ColIndex[col.Name] = int32(i)
			}

			childDDL := mustPlanWithContext(t, t.Context(), ctx, tc.childDDL)
			child := childDDL.GetDdl().GetCreateTable().TableDef
			child.TblId = 990416
			child.TableType = catalog.SystemOrdinaryRel
			child.Cols = append(child.Cols, MakeRowIdColDef())
			child.Name2ColIndex = make(map[string]int32, len(child.Cols))
			for i, col := range child.Cols {
				col.ColId = uint64(i + 1)
				child.Name2ColIndex[col.Name] = int32(i)
			}
			pidColIdx := child.Name2ColIndex["pid"]
			child.Fkeys = []*plan.ForeignKeyDef{{
				Name:        "fk_rep_ord",
				Cols:        []uint64{child.Cols[pidColIdx].ColId},
				ForeignTbl:  parent.TblId,
				ForeignCols: []uint64{parent.Cols[0].ColId},
				OnDelete:    plan.ForeignKeyDef_SET_NULL,
			}}
			parent.RefChildTbls = []uint64{child.TblId}

			ctx.tables["rep_ord_p"] = parent
			ctx.objects["rep_ord_p"] = &ObjectRef{Obj: int64(parent.TblId), SchemaName: "tpch", ObjName: "rep_ord_p"}
			ctx.id2name[parent.TblId] = parent.Name
			ctx.tables[child.Name] = child
			ctx.objects[child.Name] = &ObjectRef{Obj: int64(child.TblId), SchemaName: "tpch", ObjName: child.Name}
			ctx.id2name[child.TblId] = child.Name

			stmt := mustParseStmt(t, t.Context(), "replace into rep_ord_p values (1, 100)")
			defer stmt.Free()
			built, err := BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)
			require.NotNil(t, built)

			var childInsert *Node
			var childPreInsert *Node
			for _, n := range built.GetQuery().Nodes {
				if n.NodeType == plan.Node_INSERT && n.InsertCtx != nil && n.InsertCtx.TableDef.Name == child.Name {
					childInsert = n
				}
				if n.NodeType == plan.Node_PRE_INSERT && n.PreInsertCtx != nil && n.PreInsertCtx.TableDef.Name == child.Name {
					childPreInsert = n
				}
				if n.NodeType == plan.Node_PROJECT && len(n.Children) == 1 &&
					built.GetQuery().Nodes[n.Children[0]].NodeType == plan.Node_PRE_INSERT &&
					built.GetQuery().Nodes[n.Children[0]].PreInsertCtx != nil &&
					built.GetQuery().Nodes[n.Children[0]].PreInsertCtx.TableDef.Name == child.Name {
					t.Fatalf("ordinary child table %s must not insert a reorder PROJECT after PRE_INSERT", child.Name)
				}
			}
			require.NotNil(t, childInsert)
			require.NotNil(t, childPreInsert)
			preInput := built.GetQuery().Nodes[childPreInsert.Children[0]]
			require.Len(t, preInput.ProjectList, tc.wantPreInsertWidth,
				"ordinary child PRE_INSERT input must not be pruned")
			wantCols := append([]string(nil), tc.wantInsertCols...)
			if child.ClusterBy != nil {
				wantCols[len(wantCols)-1] = child.ClusterBy.Name
			}
			require.Equal(t, wantCols, colNames(childInsert.InsertCtx.TableDef.Cols))
		})
	}

	// Compatibility boundary for multi-clause ALTER TABLE ADD FOREIGN KEY:
	// ordinary tables keep INPLACE support for combined RENAME/COMMENT/DROP FK,
	// while evolved tables must route to COPY (never INPLACE) and fail closed
	// for COPY-unsupported companion clauses.
	t.Run("evolved_multi_clause_add_fk_never_falls_back_to_inplace", func(t *testing.T) {
		ctx := newTestCompiler(t, true)
		parentDDL := mustPlanWithContext(t, t.Context(), ctx, "create table mc_p (id int primary key)")
		parent := parentDDL.GetDdl().GetCreateTable().TableDef
		parent.TblId = 990420
		for i, col := range parent.Cols {
			col.ColId = uint64(i + 1)
		}
		ctx.tables["mc_p"] = parent
		ctx.objects["mc_p"] = &ObjectRef{Obj: int64(parent.TblId), SchemaName: "tpch", ObjName: "mc_p"}

		childDDL := mustPlanWithContext(t, t.Context(), ctx, "create table mc_c (a int, b int, pid int, primary key (a, b))")
		child := childDDL.GetDdl().GetCreateTable().TableDef
		child.TblId = 990421
		appendInstantCol(child, "n")
		ctx.tables["mc_c"] = child
		ctx.objects["mc_c"] = &ObjectRef{Obj: int64(child.TblId), SchemaName: "tpch", ObjName: "mc_c"}

		for _, sql := range []string{
			"alter table mc_c add constraint fk_mc foreign key (pid) references mc_p(id), rename to mc_c2",
			"alter table mc_c add constraint fk_mc foreign key (pid) references mc_p(id), comment = 'evolved'",
			"alter table mc_c add constraint fk_mc foreign key (pid) references mc_p(id), drop foreign key fk_mc",
		} {
			stmt := mustParseStmt(t, t.Context(), sql)
			alg, err := resolveAlterTableAlgorithm(t.Context(), stmt.(*tree.AlterTable).Options, child, false, "")
			require.NoError(t, err, sql)
			require.Equal(t, plan.AlterTable_COPY, alg, "evolved multi-clause ADD FK must require COPY: %s", sql)
			_, planErr := BuildPlan(ctx, stmt, false, nil)
			stmt.Free()
			require.ErrorContains(t, planErr, "unsupported alter option in copy mode",
				"COPY-unsupported companion clause must fail closed instead of running INPLACE: %s", sql)
		}
	})
}
