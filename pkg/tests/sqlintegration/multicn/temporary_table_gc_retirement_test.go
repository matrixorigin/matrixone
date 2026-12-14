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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	logpb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTemporaryTableGCCleansLocalOrphanAfterGracefulCNRetirement(t *testing.T) {
	cluster := startPrivateMultiCNCluster(t, embed.WithPreStart(func(op embed.ServiceOperator) {
		if op.ServiceType() == metadata.ServiceType_LOG {
			op.Adjust(func(cfg *embed.ServiceConfig) {
				cfg.LogService.HAKeeperConfig.CNStoreTimeout.Duration = 8 * time.Second
				cfg.LogService.HAKeeperCheckInterval.Duration = time.Second
			})
		}
	}))
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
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
	retiredGeneration := state.CNState.Stores[retiredID].ViewMetadataAdmissionGeneration
	require.NotZero(t, retiredGeneration)
	require.NoError(t, retired.Close())

	var evidence *logpb.CNDeletionSessionEvidence
	require.Eventually(t, func() bool {
		pollCtx, stop := context.WithTimeout(ctx, time.Second)
		defer stop()
		details, err := keeper.GetClusterDetails(pollCtx)
		if err != nil {
			return false
		}
		for _, store := range details.DeletedStores {
			if store.StoreType == "CN" && store.UUID == retiredID {
				evidence = store.CNDeletionSessionEvidence
				return true
			}
		}
		return false
	}, 25*time.Second, 100*time.Millisecond, "HAKeeper must observe the stopped CN's heartbeat expiry")
	state, err = keeper.GetClusterState(ctx)
	require.NoError(t, err)
	require.Contains(t, state.CNState.Stores, survivorID)
	require.NotContains(t, state.CNState.Stores, retiredID)

	// Create the orphan on the surviving CN after the peer has shut down.
	// Drop the session alias before closing to model a missed disconnect cleanup.
	const schema = "temp_gc_retirement"
	const alias = "orphan_t"
	conn := openTempGCConnection(t, ctx, survivor)
	// The DROP takes the snapshot lifecycle gate, whose lock binding may
	// still point to the retired CN after the setup DDL has succeeded.
	// Establish that the surviving CN can acquire the gate before running GC.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var feature string
		err := conn.QueryRowContext(ctx, catalog.SnapshotLifecycleSharedGateSQL).Scan(&feature)
		if !assert.NoError(c, err) || !assert.Equal(c, catalog.SnapshotLifecycleFeatureCode, feature) {
			return
		}
		_, err = conn.ExecContext(ctx, "create database if not exists "+schema)
		if assert.NoError(c, err) {
			_, err = conn.ExecContext(ctx, "create temporary table if not exists "+schema+"."+alias+"(v int)")
			assert.NoError(c, err)
		}
	}, 25*time.Second, 200*time.Millisecond)
	owner, manager := tempGCOwner(t, ctx, survivor, conn)
	ownerID := owner.GetUUIDString()
	physical, ok := owner.GetTempTable(schema, alias)
	require.True(t, ok)
	owner.RemoveTempTable(schema, alias)
	require.NoError(t, conn.Close())
	require.Eventually(t, func() bool {
		for _, session := range manager.GetAllSessions() {
			if session.GetUUIDString() == ownerID {
				return false
			}
		}
		return true
	}, 10*time.Second, 20*time.Millisecond)
	before := readTempGCCatalog(t, ctx, survivor, schema)
	require.Contains(t, before, physical)
	require.Equal(t, "temporary_table", before[physical].kind)

	assert.NoError(t, frontend.RunTempTableGC(survivorID))
	assert.NotContains(t, readTempGCCatalog(t, ctx, survivor, schema), physical,
		"a gracefully retired peer cannot own a table created later on the surviving CN")
	require.NotNil(t, evidence)
	assert.Equal(t, retiredGeneration, evidence.Generation)
	assert.Equal(t, logpb.CNSQLSessionDrained, evidence.State)
}
