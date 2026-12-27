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

package compile

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	compileplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/compile"
)

// ALTER ... REINDEX MERGE is rejected, with or without options.
func TestValidateReindexParams_RejectsMerge(t *testing.T) {
	old := map[string]string{catalog.IndexAlgoParamOpType: "vector_l2_ops"}
	for _, params := range []map[string]string{nil, {catalog.IndexAlgoParamMaxIndexCapacity: "1000"}} {
		_, err := Hooks{}.ValidateReindexParams(old, compileplugin.ReindexParamUpdate{Params: params, Merge: true})
		require.Error(t, err)
		require.Contains(t, err.Error(), "ALTER ... REINDEX MERGE is not supported for a hnsw index")
	}
}

// ALTER ... REINDEX MAX_BAD_RECORDS changes the limit of the index.
func TestValidateReindexParams_MaxBadRecords(t *testing.T) {
	old := map[string]string{catalog.IndexAlgoParamOpType: "vector_l2_ops", catalog.IndexAlgoParamMaxBadRecords: "0"}
	got, err := Hooks{}.ValidateReindexParams(old, compileplugin.ReindexParamUpdate{Params: map[string]string{catalog.IndexAlgoParamMaxBadRecords: "100"}})
	require.NoError(t, err)
	require.Equal(t, "100", got[catalog.IndexAlgoParamMaxBadRecords])
	require.Equal(t, "0", old[catalog.IndexAlgoParamMaxBadRecords])
}

func TestHnswConnectivityReindex(t *testing.T) {
	old := map[string]string{catalog.HnswM: "1"}
	for _, params := range []map[string]string{nil, {catalog.HnswM: "1"}} {
		_, err := Hooks{}.ValidateReindexParams(old, compileplugin.ReindexParamUpdate{Params: params})
		require.ErrorContains(t, err, "Connectivity must be at least 2")
	}
	fixed, err := Hooks{}.ValidateReindexParams(old, compileplugin.ReindexParamUpdate{Params: map[string]string{catalog.HnswM: "2"}})
	require.NoError(t, err)
	require.Equal(t, "2", fixed[catalog.HnswM])
	require.Equal(t, "1", old[catalog.HnswM])
}
