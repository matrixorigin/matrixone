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

package compile_test

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	compileplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/compile"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	cagra "github.com/matrixorigin/matrixone/pkg/vectorindex/cagra/plugin/compile"
	ivfpq "github.com/matrixorigin/matrixone/pkg/vectorindex/ivfpq/plugin/compile"
	"github.com/stretchr/testify/require"
)

type snapshotContext struct {
	database string
	table    *plan.TableDef
	vars     map[string]any
}

func (c snapshotContext) QryDatabase() string              { return c.database }
func (c snapshotContext) OriginalTableDef() *plan.TableDef { return c.table }
func (c snapshotContext) ResolveVariable(name string, _, _ bool) (any, error) {
	v := c.vars[name]
	if err, ok := v.(error); ok {
		return nil, err
	}
	return v, nil
}

func TestSourceSnapshotSQL(t *testing.T) {
	for _, p := range []struct {
		algo, meta, storage string
		hook                compileplugin.SourceSnapshotInitializer
	}{
		{"cagra", catalog.Cagra_TblType_Metadata, catalog.Cagra_TblType_Storage, cagra.Hooks{}},
		{"ivfpq", catalog.Ivfpq_TblType_Metadata, catalog.Ivfpq_TblType_Storage, ivfpq.Hooks{}},
	} {
		t.Run(p.algo, func(t *testing.T) {
			threads := p.algo + "_threads_build"
			const workers, devices int64 = 4, 2
			table := &plan.TableDef{Name: "T", Pkey: &plan.PrimaryKeyDef{PkeyColName: "id"}}
			meta := &plan.IndexDef{IndexTableName: "meta"}
			storage := &plan.IndexDef{
				IndexTableName: "store", Parts: []string{"vec"},
				IndexAlgoParams: "{\"included_columns\":\"rank, ,a`b\"}",
			}
			ctx := snapshotContext{database: "db`1", table: table, vars: map[string]any{threads: workers, "gpu_multi_simulation": devices}}
			defs := map[string]*plan.IndexDef{p.meta: meta, p.storage: storage}
			require.Equal(t, []string{threads, "gpu_multi_simulation"}, p.hook.SourceSnapshotBuildVars())
			stmts, err := p.hook.SourceSnapshotInitSQL(ctx, defs)
			require.NoError(t, err)
			require.Len(t, stmts, 3)
			require.Equal(t, []string{"DELETE FROM `db``1`.`meta` WHERE TRUE", "DELETE FROM `db``1`.`store` WHERE TRUE"}, stmts[:2])
			require.Contains(t, stmts[2], "from `db``1`.`T` AS `src` CROSS APPLY "+p.algo+"_create(")
			require.Contains(t, stmts[2], `"threads_build":4`)
			require.Contains(t, stmts[2], `"gpu_multi_simulation":2`)
			require.Contains(t, stmts[2], "`src`.`id`, `src`.`vec`, `src`.`rank`, `src`.`a``b`) AS f;")

			for _, tc := range []struct {
				name              string
				table             *plan.TableDef
				meta, storage     *plan.IndexDef
				build, simulation any
				want              string
			}{
				{"missing metadata", table, nil, storage, workers, devices, "meta"},
				{"missing storage", table, meta, nil, workers, devices, "index"},
				{"missing source key", &plan.TableDef{Name: "T"}, meta, storage, workers, devices, "primary key"},
				{"missing source table", &plan.TableDef{Pkey: table.Pkey}, meta, storage, workers, devices, "source table"},
				{"missing vector column", table, meta, &plan.IndexDef{IndexTableName: "store"}, workers, devices, "vector column"},
				{"missing setting", table, meta, storage, nil, devices, threads},
				{"invalid setting", table, meta, storage, workers, "two", "gpu_multi_simulation"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					input := snapshotContext{database: ctx.database, table: tc.table, vars: map[string]any{threads: tc.build, "gpu_multi_simulation": tc.simulation}}
					got, err := p.hook.SourceSnapshotInitSQL(input, map[string]*plan.IndexDef{p.meta: tc.meta, p.storage: tc.storage})
					require.ErrorContains(t, err, tc.want)
					require.Nil(t, got)
				})
			}
			ctx.database = ""
			stmts, err = p.hook.SourceSnapshotInitSQL(ctx, defs)
			require.NoError(t, err)
			require.Equal(t, "DELETE FROM `meta` WHERE TRUE", stmts[0])

			ctx.vars[threads] = context.Canceled
			stmts, err = p.hook.SourceSnapshotInitSQL(ctx, defs)
			require.ErrorIs(t, err, context.Canceled)
			require.Nil(t, stmts)
		})
	}
}
