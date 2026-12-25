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

package partitionservice

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestReconstructPartitionIndexes_BinaryPrefixEncoding(t *testing.T) {
	makeTable := func(algoParams string) *plan.TableDef {
		return &plan.TableDef{
			Name: "t_part_bin",
			Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: "b", Typ: plan.Type{Id: int32(types.T_varbinary), Width: 40}},
			},
			Indexes: []*plan.IndexDef{
				{
					IndexName:       "idx_b",
					IndexTableName:  "__mo_index_secondary_part",
					Parts:           []string{"b", catalog.CreateAlias("id")},
					Unique:          false,
					TableExist:      true,
					IndexAlgoParams: algoParams,
				},
			},
		}
	}

	t.Run("bytes_v1_marker_accepted", func(t *testing.T) {
		defs, err := reconstructPartitionIndexes(
			context.Background(),
			makeTable(`{"binary_prefix_encoding":"bytes_v1","prefix_lengths":"b:4"}`),
			nil,
		)
		require.NoError(t, err)
		require.Len(t, defs, 1)
	})

	t.Run("unknown_binary_prefix_encoding_rejected", func(t *testing.T) {
		_, err := reconstructPartitionIndexes(
			context.Background(),
			makeTable(`{"binary_prefix_encoding":"bytes_v99","prefix_lengths":"b:4"}`),
			nil,
		)
		require.Error(t, err)
	})
}
