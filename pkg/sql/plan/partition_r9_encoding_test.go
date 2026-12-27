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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

func TestPartitionDDLR9UniqueEncoding(t *testing.T) {
	ctx := NewMockOptimizer(false).CurrentContext()
	build := func(ddl string, source ...*pb.IndexDef) (*pb.CreateTable, error) {
		t.Helper()
		stmt, err := mysql.ParseOne(t.Context(), ddl, 1)
		require.NoError(t, err)
		defer stmt.Free()
		p, err := BuildPlan(partitionReplayCompilerContext{CompilerContext: ctx, indexes: source}, stmt, false)
		if err != nil {
			return nil, err
		}
		return p.GetDdl().GetCreateTable(), nil
	}
	const ddl = "create table u(s varchar(16) collate utf8mb4_unicode_ci not null, v int, unique key uk(s))"
	const layout = " partition by range columns(s) (partition p0 values less than ('m'))"
	weighted, err := build(ddl)
	require.NoError(t, err)
	marked := weighted.TableDef.Indexes[0]
	require.Contains(t, marked.IndexAlgoParams, "utf8mb4_unicode_ci_v1")
	// A pre-upgrade ADD UNIQUE kept the declaration but stored raw text.
	// Construct the old key with the normal VARCHAR builder. The old and
	// new definitions must remain incompatible for already persisted data.
	legacy, err := build("create table u(s varchar(16) not null, v int, unique key UK(s))")
	require.NoError(t, err)
	raw := legacy.TableDef.Indexes[0]
	require.Empty(t, raw.IndexAlgoParams)
	_, err = catalog.FindPartitionIndex(legacy.TableDef, weighted.TableDef, raw.IndexTableName)
	require.ErrorContains(t, err, "incompatible partition index")
	for _, tc := range []struct {
		name   string
		index  *pb.IndexDef
		suffix string
		typ    types.T
		width  int32
	}{
		{"raw_child", raw, "", types.T_varchar, 16},
		{"raw_rebuild", raw, layout, types.T_varchar, 16},
		{"weighted_child", marked, "", types.T_varbinary, types.MaxVarcharLen},
		{"weighted_rebuild", marked, layout, types.T_varbinary, types.MaxVarcharLen},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst, err := build(ddl+tc.suffix, tc.index)
			require.NoError(t, err)
			require.Len(t, dst.IndexTables, 1)
			idx := dst.TableDef.Indexes[0]
			require.Equal(t, tc.index.IndexName, idx.IndexName)
			require.Equal(t, tc.index.IndexAlgoParams, idx.IndexAlgoParams)
			require.Equal(t, idx.IndexTableName, dst.IndexTables[0].Name)
			key := dst.IndexTables[0].Cols[0]
			require.Equal(t, tc.typ, types.T(key.Typ.Id))
			require.Equal(t, tc.width, key.Typ.Width)
			transforms, err := indexPartTransforms(idx)
			require.NoError(t, err)
			require.Equal(t, tc.typ == types.T_varbinary, transforms["s"] == unicodeCIWeightPart)
		})
	}
	t.Run("incompatible", func(t *testing.T) {
		unknown := DeepCopyIndexDef(marked)
		unknown.IndexAlgoParams = `{"key_encoding":"unsupported"}`
		_, err := build(ddl, unknown)
		require.Error(t, err)
		_, err = build("create table u(s varchar(16), v int, unique key uk(s(3)))", raw)
		require.ErrorContains(t, err, "incompatible partition index")
	})
}
