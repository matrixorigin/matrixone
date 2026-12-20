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

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTemporaryTableGCReclaimsAfterOwnerRestart(t *testing.T) {
	cluster := startPrivateMultiCNCluster(t, embed.WithPreStart(func(op embed.ServiceOperator) {
		if op.ServiceType() == metadata.ServiceType_LOG {
			op.Adjust(func(cfg *embed.ServiceConfig) {
				cfg.LogService.HAKeeperConfig.CNStoreTimeout.Duration = 8 * time.Second
				cfg.LogService.HAKeeperCheckInterval.Duration = time.Second
			})
		}
	}))
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	survivor, err := cluster.GetCNService(0)
	require.NoError(t, err)
	retired, err := cluster.GetCNService(1)
	require.NoError(t, err)
	survivorID, retiredID := survivor.ServiceID(), retired.ServiceID()

	keeper, err := logservice.NewClusterHAKeeperClient(ctx, survivorID,
		survivor.GetServiceConfig().HAKeeperClient)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, keeper.Close()) })
	state, err := keeper.GetClusterState(ctx)
	require.NoError(t, err)
	require.Contains(t, state.CNState.Stores, retiredID)
	// Leave a committed orphan on the departing CN.
	const schema = "temp_gc_retirement"
	const alias = "orphan_t"
	// The permanent control must survive every sweep.
	conn := openTempGCConnection(t, ctx, survivor)
	_, err = conn.ExecContext(ctx, "create database "+schema)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "create table "+schema+".control_t(v int)")
	require.NoError(t, err)
	waitTempGCCommit(t, ctx, survivor, retired)
	creator := openTempGCConnection(t, ctx, retired)
	_, err = creator.ExecContext(ctx, "create temporary table "+schema+"."+alias+"(v int)")
	require.NoError(t, err)
	owner, manager := tempGCOwner(t, ctx, retired, creator)
	ownerID := owner.GetUUIDString()
	physical, ok := owner.GetTempTable(schema, alias)
	require.True(t, ok)
	owner.RemoveTempTable(schema, alias)
	require.NoError(t, creator.Close())
	waitTempGCOwnerGone(t, manager, ownerID)
	waitTempGCCommit(t, ctx, retired, survivor)
	require.NoError(t, frontend.RunTempTableGC(survivorID))
	require.Contains(t, readTempGCCatalog(t, ctx, survivor, schema), physical)
	require.NoError(t, retired.Close())

	require.Eventually(t, func() bool {
		pollCtx, stop := context.WithTimeout(ctx, time.Second)
		defer stop()
		state, err := keeper.GetClusterState(pollCtx)
		_, registered := state.CNState.Stores[retiredID]
		_, local := state.CNState.Stores[survivorID]
		return err == nil && local && !registered
	}, 25*time.Second, 100*time.Millisecond, "HAKeeper must observe the stopped CN's heartbeat expiry")

	// A stopped CN and a partitioned CN with live clients look identical
	// to the survivor. Membership expiry cannot authorize a peer DROP.
	require.NoError(t, frontend.RunTempTableGC(survivorID))
	require.Contains(t, readTempGCCatalog(t, ctx, survivor, schema), physical)

	// A new frontend with the same service identity owns this namespace.
	require.NoError(t, retired.Start())
	require.Equal(t, retiredID, retired.ServiceID())
	require.Contains(t, readTempGCCatalog(t, ctx, retired, schema), physical)
	require.NoError(t, frontend.RunTempTableGC(retiredID))
	waitTempGCCommit(t, ctx, retired, survivor)
	after := readTempGCCatalog(t, ctx, survivor, schema)
	require.Contains(t, after, "control_t")
	require.NotContains(t, after, physical)
}
