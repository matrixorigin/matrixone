// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package multicn

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	logpb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTemporaryTableGCReclaimsAfterOwnerRestart(t *testing.T) {
	cluster := startPrivateMultiCNCluster(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	survivor, err := cluster.GetCNService(0)
	require.NoError(t, err)
	retired, err := cluster.GetCNService(1)
	require.NoError(t, err)
	survivorID, retiredID := survivor.ServiceID(), retired.ServiceID()

	keeper, err := logservice.NewProxyHAKeeperClient(ctx, survivorID,
		survivor.GetServiceConfig().HAKeeperClient)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, keeper.Close()) })
	state, err := keeper.GetClusterState(ctx)
	require.NoError(t, err)
	require.Contains(t, state.CNState.Stores, retiredID)
	// Keep the connection open until CN shutdown. One table is tracked for
	// disconnect cleanup, the other simulates an orphan from a failed DROP.
	const schema = "temp_gc_retirement"
	const alias = "orphan_t"
	// Use the same database name in two accounts. A DROP in sys can
	// succeed with IF EXISTS while leaving the tenant's orphan intact.
	conn := openTempGCConnection(t, ctx, survivor, "dump")
	_, err = conn.ExecContext(ctx, "create database "+schema)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "create table "+schema+".control_t(v int)")
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "create account gc_tenant admin_name='admin' identified by '111'")
	require.NoError(t, err)
	waitTempGCCommit(t, ctx, survivor, retired)
	creator := openTempGCConnection(t, ctx, retired, "gc_tenant#admin")
	_, err = creator.ExecContext(ctx, "create database "+schema)
	require.NoError(t, err)
	_, err = creator.ExecContext(ctx, "create temporary table "+schema+"."+alias+"(v int)")
	require.NoError(t, err)
	_, err = creator.ExecContext(ctx, "create temporary table "+schema+".tracked_t(v int)")
	require.NoError(t, err)
	_, err = creator.ExecContext(ctx, "insert into "+schema+".tracked_t values (42)")
	require.NoError(t, err)
	owner, _ := tempGCOwner(t, ctx, retired, creator)
	orphan, ok := owner.GetTempTable(schema, alias)
	require.True(t, ok)
	tracked, ok := owner.GetTempTable(schema, "tracked_t")
	require.True(t, ok)
	owner.RemoveTempTable(schema, alias)
	waitTempGCCommit(t, ctx, retired, survivor)
	require.NoError(t, frontend.RunTempTableGC(survivorID))
	before := readTempGCCatalog(t, ctx, survivor, schema)
	require.Contains(t, before, "control_t")
	require.Contains(t, before, orphan)
	require.Contains(t, before, tracked)
	require.NoError(t, retired.Close())

	// Remove the stopped owner's registration through HAKeeper rather than
	// relying on wall-clock heartbeat expiry under load.
	require.NoError(t, keeper.DeleteCNStore(ctx, logpb.DeleteCNStore{StoreID: retiredID}))
	state, err = keeper.GetClusterState(ctx)
	require.NoError(t, err)
	require.Contains(t, state.CNState.Stores, survivorID)
	require.NotContains(t, state.CNState.Stores, retiredID)

	// The survivor can lag a committed DROP until it applies the logtail.
	waitGone := func(name string) map[string]tempGCCatalogRelation {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for {
			after := readTempGCCatalog(t, ctx, survivor, schema)
			require.Equal(t, before["control_t"], after["control_t"])
			if _, exists := after[name]; !exists {
				return after
			}
			require.True(t, time.Now().Before(deadline), "table %s still present", name)
			time.Sleep(50 * time.Millisecond)
		}
	}
	require.Contains(t, waitGone(tracked), orphan)

	// A stopped CN and a partitioned CN with live clients look identical
	// to the survivor. Membership expiry cannot authorize a peer DROP.
	require.NoError(t, frontend.RunTempTableGC(survivorID))
	require.Contains(t, readTempGCCatalog(t, ctx, survivor, schema), orphan)

	// The new frontend must reclaim its own orphan without a manual sweep.
	require.NoError(t, retired.Start())
	require.Equal(t, retiredID, retired.ServiceID())
	waitGone(orphan)
}
