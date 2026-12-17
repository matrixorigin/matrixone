// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package v4_0_10

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"
)

func TestCreateHiveCatalogPerTenantIsIdempotent(t *testing.T) {
	var account uint32
	created := map[uint32]bool{}
	stub := gostub.Stub(&versions.CheckTableDefinition, func(txn executor.TxnExecutor, id uint32, schema, table string) (bool, error) {
		require.Equal(t, catalog.MO_CATALOG, schema)
		require.Equal(t, catalog.HiveCatalogs, table)
		account = id
		return created[id], nil
	})
	defer stub.Reset()
	calls := 0
	tx := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
		require.Equal(t, catalog.HiveCatalogsDDL, sql)
		created[account] = true
		calls++
		return executor.Result{}, nil
	}, nil)
	for _, id := range []int32{0, 42, 42} {
		require.NoError(t, Handler.HandleTenantUpgrade(context.Background(), id, tx))
	}
	require.Equal(t, 2, calls)
}
