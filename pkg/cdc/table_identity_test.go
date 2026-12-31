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

package cdc

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

type identityStubTxn struct {
	client.TxnOperator
	clonedTS timestamp.Timestamp
}

func (t *identityStubTxn) CloneSnapshotOp(ts timestamp.Timestamp) client.TxnOperator {
	t.clonedTS = ts
	return &identityStubTxn{clonedTS: ts}
}

type identityStubEngine struct {
	engine.Engine
	db    engine.Database
	dbErr error
}

func (e *identityStubEngine) Database(_ context.Context, _ string, _ client.TxnOperator) (engine.Database, error) {
	if e.dbErr != nil {
		return nil, e.dbErr
	}
	return e.db, nil
}

type identityStubDB struct {
	engine.Database
	rel    engine.Relation
	relErr error
}

func (d *identityStubDB) Relation(_ context.Context, _ string, _ any) (engine.Relation, error) {
	if d.relErr != nil {
		return nil, d.relErr
	}
	return d.rel, nil
}

type identityStubRel struct {
	engine.Relation
	id  uint64
	def *plan.TableDef
}

func (r *identityStubRel) GetTableID(_ context.Context) uint64           { return r.id }
func (r *identityStubRel) CopyTableDef(_ context.Context) *plan.TableDef { return r.def }

func makeTestTableDef(tblID, logicalID uint64, createSQL string, extraCol bool) *plan.TableDef {
	cols := []*plan.ColDef{
		{
			Name:    "id",
			Typ:     plan.Type{Id: int32(types.T_int32)},
			Default: &plan.Default{NullAbility: false},
		},
		{
			Name:    "v",
			Typ:     plan.Type{Id: int32(types.T_varchar), Width: 100},
			Default: &plan.Default{NullAbility: true},
		},
	}
	name2Idx := map[string]int32{"id": 0, "v": 1}
	if extraCol {
		cols = append(cols, &plan.ColDef{
			Name:    "w",
			Typ:     plan.Type{Id: int32(types.T_int32)},
			Default: &plan.Default{NullAbility: true},
		})
		name2Idx["w"] = 2
	}
	return &plan.TableDef{
		TblId:         tblID,
		LogicalId:     logicalID,
		DbName:        "src",
		Name:          "t",
		Createsql:     createSQL,
		Cols:          cols,
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
		Name2ColIndex: name2Idx,
	}
}

func TestSourceReplacedSince(t *testing.T) {
	ctx := t.Context()
	cp := types.BuildTS(100, 1)
	info := &DbTableInfo{
		SourceDbName:  "src",
		SourceTblName: "t",
		SourceTblId:   200,
		SinkDbName:    "dst",
		SinkTblName:   "t",
	}

	t.Run("empty_checkpoint_never_rebuilds", func(t *testing.T) {
		got, err := SourceReplacedSince(ctx, nil, nil, info, types.TS{}, makeTestTableDef(200, 100, "", false), true)
		require.NoError(t, err)
		require.False(t, got)
	})

	t.Run("same_physical_table_does_not_rebuild", func(t *testing.T) {
		txn := &identityStubTxn{}
		eng := &identityStubEngine{
			db: &identityStubDB{
				rel: &identityStubRel{id: 200, def: makeTestTableDef(200, 100, "create table t(id int primary key, v varchar(100))", false)},
			},
		}
		got, err := SourceReplacedSince(ctx, eng, txn, info, cp, makeTestTableDef(200, 100, "CREATE TABLE `t` (`id` INT NOT NULL, `v` VARCHAR(100) DEFAULT NULL, PRIMARY KEY (`id`))", false), true)
		require.NoError(t, err)
		require.False(t, got)
		require.Equal(t, cp.ToTimestamp(), txn.clonedTS)
	})

	t.Run("truncate_rebuilds_even_when_stored_create_sql_differs", func(t *testing.T) {
		txn := &identityStubTxn{}
		beforeDef := makeTestTableDef(100, 100, "create table src.t (id int primary key, v varchar(100))", false)
		afterDef := makeTestTableDef(200, 100, "CREATE TABLE `t` (\n`id` INT NOT NULL,\n`v` VARCHAR(100) DEFAULT NULL,\nPRIMARY KEY (`id`)\n)", false)
		eng := &identityStubEngine{
			db: &identityStubDB{rel: &identityStubRel{id: 100, def: beforeDef}},
		}
		got, err := SourceReplacedSince(ctx, eng, txn, info, cp, afterDef, true)
		require.NoError(t, err)
		require.True(t, got)
	})

	t.Run("truncate_materializing_table_collation_onto_columns_still_rebuilds", func(t *testing.T) {
		// TRUNCATE materializes inherited table COLLATE onto column clauses in
		// rel_createsql. Canonical comparison ignores raw Createsql text so
		// equivalent replacements still rebuild the target for MO and MySQL.
		beforeDef := makeTestTableDef(100, 100,
			"CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(100)) COLLATE=utf8mb4_general_ci", false)
		beforeDef.DefaultCharset = types.EnumCollationGeneralCI
		beforeDef.Cols[1].Typ.EnumEncoding = types.EnumCollationGeneralCI

		afterDef := makeTestTableDef(200, 100,
			"CREATE TABLE `t` (`id` int NOT NULL, `v` varchar(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci DEFAULT NULL, PRIMARY KEY (`id`)) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci", false)
		afterDef.DefaultCharset = types.EnumCollationGeneralCI
		afterDef.Cols[1].Typ.EnumEncoding = types.EnumCollationGeneralCI

		for _, toMO := range []bool{true, false} {
			eng := &identityStubEngine{
				db: &identityStubDB{rel: &identityStubRel{id: 100, def: beforeDef}},
			}
			got, err := SourceReplacedSince(ctx, eng, &identityStubTxn{}, info, cp, afterDef, toMO)
			require.NoError(t, err)
			require.True(t, got, "toMO=%v", toMO)
		}
	})

	t.Run("legacy_zero_logical_id_falls_back_to_physical_id_on_first_truncate", func(t *testing.T) {
		txn := &identityStubTxn{}
		beforeDef := makeTestTableDef(100, 0, "create table t (id int primary key, v varchar(100))", false)
		afterDef := makeTestTableDef(200, 100, "CREATE TABLE `t` (`id` INT NOT NULL, `v` VARCHAR(100), PRIMARY KEY (`id`))", false)
		eng := &identityStubEngine{
			db: &identityStubDB{rel: &identityStubRel{id: 100, def: beforeDef}},
		}
		got, err := SourceReplacedSince(ctx, eng, txn, info, cp, afterDef, true)
		require.NoError(t, err)
		require.True(t, got)
	})

	t.Run("unrelated_same_schema_replacement_does_not_rebuild", func(t *testing.T) {
		// DROP + CREATE or RENAME swap: identical schema, different logical ID.
		txn := &identityStubTxn{}
		beforeDef := makeTestTableDef(100, 100, "create table t (id int primary key, v varchar(100))", false)
		afterDef := makeTestTableDef(200, 200, "create table t (id int primary key, v varchar(100))", false)
		eng := &identityStubEngine{
			db: &identityStubDB{rel: &identityStubRel{id: 100, def: beforeDef}},
		}
		got, err := SourceReplacedSince(ctx, eng, txn, info, cp, afterDef, true)
		require.NoError(t, err)
		require.False(t, got)
	})

	t.Run("same_logical_id_schema_change_does_not_rebuild", func(t *testing.T) {
		// Copy-ALTER preserving logical ID but changing columns.
		txn := &identityStubTxn{}
		beforeDef := makeTestTableDef(100, 100, "create table t (id int primary key, v varchar(100))", false)
		afterDef := makeTestTableDef(200, 100, "create table t (id int primary key, v varchar(100), w int)", true)
		eng := &identityStubEngine{
			db: &identityStubDB{rel: &identityStubRel{id: 100, def: beforeDef}},
		}
		got, err := SourceReplacedSince(ctx, eng, txn, info, cp, afterDef, true)
		require.NoError(t, err)
		require.False(t, got)
	})

	t.Run("absent_at_checkpoint_returns_false_without_error", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			dbErr  error
			relErr error
		}{
			{name: "db_eob", dbErr: moerr.GetOkExpectedEOB()},
			{name: "bad_db", dbErr: moerr.NewBadDB(ctx, "src")},
			{name: "no_such_table", relErr: moerr.NewNoSuchTable(ctx, "src", "t")},
		} {
			t.Run(tc.name, func(t *testing.T) {
				eng := &identityStubEngine{
					dbErr: tc.dbErr,
					db:    &identityStubDB{relErr: tc.relErr},
				}
				got, err := SourceReplacedSince(ctx, eng, &identityStubTxn{}, info, cp, makeTestTableDef(200, 100, "", false), true)
				require.NoError(t, err)
				require.False(t, got)
			})
		}
	})

	t.Run("stale_history_returns_false_without_error", func(t *testing.T) {
		for _, histErr := range []error{
			moerr.NewErrStaleReadNoCtx("min", "req"),
			moerr.NewFileNotFound(ctx, "obj"),
		} {
			eng := &identityStubEngine{db: &identityStubDB{relErr: histErr}}
			got, err := SourceReplacedSince(ctx, eng, &identityStubTxn{}, info, cp, makeTestTableDef(200, 100, "", false), true)
			require.NoError(t, err)
			require.False(t, got)
		}
	})

	t.Run("transient_engine_error_propagates", func(t *testing.T) {
		boom := moerr.NewRPCTimeout(ctx)
		eng := &identityStubEngine{dbErr: boom}
		got, err := SourceReplacedSince(ctx, eng, &identityStubTxn{}, info, cp, makeTestTableDef(200, 100, "", false), true)
		require.ErrorIs(t, err, boom)
		require.False(t, got)
	})

	t.Run("unsupported_table_types_rejected_before_drop", func(t *testing.T) {
		for _, typ := range []string{catalog.SystemClusterRel, catalog.SystemExternalRel} {
			def := makeTestTableDef(200, 100, "", false)
			def.TableType = typ
			_, err := sinkTableSQL(def, info, true)
			require.Error(t, err)
		}
	})
}
