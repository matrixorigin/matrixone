// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0

// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package compile

import (
	"context"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/value_scan"
	"github.com/matrixorigin/matrixone/pkg/sql/models"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	util2 "github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestExecutionResourceRecorder(t *testing.T) {
	root := resource.NewRoot(resource.ConnExternal)
	stats := statistic.NewStatsInfo()
	stats.ParseStage.ParseDuration = 5 * time.Nanosecond
	ctx := statistic.ContextWithStatsInfo(context.Background(), stats)
	recorder := newExecutionResourceRecorder(resource.ContextWithRoot(ctx, root), true)
	require.NotNil(t, recorder)
	require.Equal(t, uint64(5), root.PreResponseSummary().Usage.ExclusiveActiveNS)

	anal := &AnalyzeModule{}
	anal.appendRemoteResource(
		resource.Delta{Usage: resource.Usage{ExclusiveActiveNS: 30}},
		resource.MemoryTotals{
			AllocatedBytes:              100,
			FreedBytes:                  100,
			MaxDomainPeakLiveBytes:      80,
			SumDomainPeakLiveBytesBound: 80,
		},
		resource.AllocationAccountTotals{},
		0,
		0,
		nil,
		nil,
	)
	recorder.finishAttempt(
		0,
		time.Now().Add(-time.Millisecond),
		10*time.Microsecond,
		0,
		nil,
		nil,
		anal,
		"local:6001",
		false,
	)
	recorder.publish()

	summary := root.PreResponseSummary()
	require.Equal(t, uint64(1), summary.AttemptCount)
	require.GreaterOrEqual(t, summary.Usage.ExclusiveActiveNS, uint64(35))
	require.Equal(t, uint64(80), summary.Memory.MaxDomainPeakLiveBytes)
	require.Zero(t, summary.Quality&resource.QualityMissingMemoryDomain)
	require.Zero(t, summary.Quality&resource.QualityMissingFragment)
}

func TestRemoteODKUResultFromProcess(t *testing.T) {
	require.Nil(t, remoteODKUResultFromProcess(process.ODKUResultSummary{}))
	require.Equal(t, &remoteODKUResultSummary{UnknownSetNumber: 9, UnknownEnumNumber: 4, ReplaceDisplacements: 3},
		remoteODKUResultFromProcess(process.ODKUResultSummary{UnknownSetNumber: 9, UnknownEnumNumber: 4, ReplaceDisplacements: 3}))

	summary := process.ODKUResultSummary{
		HasGenerated:          true,
		FirstGeneratedOrdinal: 2,
		FirstGeneratedID:      11,
		HasAction:             true,
		LastActionOrdinal:     5,
		LastActionID:          13,
		HasSuccessfulAction:   true,
		LastSuccessfulOrdinal: 4,
		LastSuccessfulID:      12,
	}
	got := remoteODKUResultFromProcess(summary)
	require.NotNil(t, got)
	require.Equal(t, &remoteODKUResultSummary{
		HasGenerated:          true,
		FirstGeneratedOrdinal: 2,
		FirstGeneratedID:      11,
		HasAction:             true,
		LastActionOrdinal:     5,
		LastActionID:          13,
		HasSuccessfulAction:   true,
		LastSuccessfulOrdinal: 4,
		LastSuccessfulID:      12,
	}, got)
}

func TestExecutionResourceRecorderPublishesAllocationTerminal(t *testing.T) {
	require.Equal(t, uint8(mpool.AllocationOwnerMax), resource.AllocationOwnerMaxID)
	root := resource.NewRoot(resource.ConnExternal)
	recorder := newExecutionResourceRecorder(
		resource.ContextWithRoot(context.Background(), root),
		true,
	)
	require.NotNil(t, recorder)
	recorder.recordAllocationAccountTerminal(
		mpool.AllocationAccountTerminalSnapshot{
			AllocationAccountSnapshot: mpool.AllocationAccountSnapshot{
				Peak: 64,
			},
			State: mpool.AllocationAccountTerminalValid,
			Owners: []mpool.AllocationAccountOwnerSnapshot{{
				Owner: mpool.AllocationOwnerHashBuild,
				Peak:  64,
			}},
		},
	)
	recorder.finishAttempt(
		0,
		time.Now(),
		0,
		0,
		nil,
		nil,
		nil,
		"",
		false,
	)
	recorder.publish()

	summary := root.PreResponseSummary()
	require.Equal(t, uint64(1), summary.Allocation.GenerationCount)
	require.Equal(t, uint64(1), summary.Allocation.ValidGenerationCount)
	require.Equal(t, uint64(64), summary.Allocation.MaxGenerationPeak)
	owner, ok := summary.Allocation.Owner(uint8(mpool.AllocationOwnerHashBuild))
	require.True(t, ok)
	require.Equal(t, resource.AllocationOwnerTotals{
		MaxGenerationPeak: 64,
		SumGenerationPeak: 64,
	}, owner)
	require.Zero(t, summary.Allocation.LiveBytesAtTerminal)
	require.Zero(t, summary.Quality&resource.QualityInvariantFailure)
}

func TestAddAllocationAccountTerminalRejectsMalformedOwnerEvidence(t *testing.T) {
	var duplicate resource.AllocationAccountTotals
	quality := addAllocationAccountTerminal(
		&duplicate,
		mpool.AllocationAccountTerminalSnapshot{
			AllocationAccountSnapshot: mpool.AllocationAccountSnapshot{Peak: 10},
			State:                     mpool.AllocationAccountTerminalValid,
			Owners: []mpool.AllocationAccountOwnerSnapshot{
				{Owner: mpool.AllocationOwnerHashBuild, Peak: 5},
				{Owner: mpool.AllocationOwnerHashBuild, Peak: 7},
			},
		},
	)
	require.NotZero(t, quality&resource.QualityInvariantFailure)
	owner, ok := duplicate.Owner(uint8(mpool.AllocationOwnerHashBuild))
	require.True(t, ok)
	require.Equal(t, uint64(5), owner.SumGenerationPeak)

	for _, snapshot := range []mpool.AllocationAccountTerminalSnapshot{
		{
			AllocationAccountSnapshot: mpool.AllocationAccountSnapshot{Peak: 1},
			State:                     mpool.AllocationAccountTerminalValid,
		},
		{
			AllocationAccountSnapshot: mpool.AllocationAccountSnapshot{Peak: 1},
			State:                     mpool.AllocationAccountTerminalValid,
			Owners: []mpool.AllocationAccountOwnerSnapshot{{
				Owner: mpool.AllocationOwner(resource.AllocationOwnerMaxID + 1),
				Peak:  1,
			}},
		},
		{
			AllocationAccountSnapshot: mpool.AllocationAccountSnapshot{Peak: 1},
			State:                     mpool.AllocationAccountTerminalValid,
			Owners: []mpool.AllocationAccountOwnerSnapshot{{
				Owner: mpool.AllocationOwnerHashBuild,
			}},
		},
		{
			AllocationAccountSnapshot: mpool.AllocationAccountSnapshot{Peak: 10},
			State:                     mpool.AllocationAccountTerminalValid,
			Owners: []mpool.AllocationAccountOwnerSnapshot{{
				Owner: mpool.AllocationOwnerHashBuild,
				Peak:  1,
			}},
		},
	} {
		var totals resource.AllocationAccountTotals
		quality = addAllocationAccountTerminal(&totals, snapshot)
		require.NotZero(t, quality&resource.QualityInvariantFailure)
	}
}

func TestPartialAnalysisUsesObservedLocalAndRemoteScopes(t *testing.T) {
	proc := testutil.NewProcess(t)
	local := &value_scan.ValueScan{}
	local.Idx, local.IsFirst, local.IsLast = 0, true, true
	local.OpAnalyzer = process.NewAnalyzer(0, true, true, "test_scan")
	stats := local.OpAnalyzer.GetOpStats()
	stats.CallNum, stats.InputRows, stats.InputSize = 1, 3, 90

	stale := &value_scan.ValueScan{}
	stale.Idx, stale.IsFirst = 1, true
	stale.OpAnalyzer = process.NewAnalyzer(1, true, false, "stale")
	stale.OpAnalyzer.GetOpStats().InputRows = 100

	anal := &AnalyzeModule{qry: &plan.Query{Nodes: []*plan.Node{
		{NodeType: plan.Node_TABLE_SCAN},
		{NodeType: plan.Node_TABLE_SCAN},
	}}}
	run := &Compile{addr: "local:6001", proc: proc, anal: anal, scopes: []*Scope{
		{Magic: Merge, RootOp: local, PreScopes: []*Scope{{Magic: Normal, RootOp: stale}, {Magic: Normal, RootOp: local}}},
		{Magic: Remote, NodeInfo: engine.Node{Addr: "remote:6001"}, RootOp: stale},
		{Magic: Remote, NodeInfo: engine.Node{Addr: "missing:6001"}, RootOp: stale},
	}}
	anal.AppendRemotePhyPlan(models.PhyPlan{LocalScope: []models.PhyScope{
		{RootOperator: &models.PhyOperator{NodeIdx: 0, IsFirst: true, OpStats: &process.OperatorStats{CallNum: 1, InputRows: 2, InputSize: 55}}},
	}})
	run.capturePartialExecution(run, 2)
	phy, qry := anal.GetPhyPlan(), anal.GetPartialExecutionQuery()
	require.Equal(t, models.PartialExecutionCapture{
		Interrupted: true, Attempt: 2, RemoteExpected: 2, RemoteObserved: 1, RemoteMissing: true,
	}, phy.Partial)
	require.EqualValues(t, 5, qry.Nodes[0].AnalyzeInfo.InputRows)
	require.EqualValues(t, 145, qry.Nodes[0].AnalyzeInfo.InputSize)
	require.Nil(t, qry.Nodes[1].AnalyzeInfo)
	require.Nil(t, anal.qry.Nodes[0].AnalyzeInfo)
	stats.Reset()
	require.EqualValues(t, 3, phy.LocalScope[0].RootOperator.OpStats.InputRows)
}

func TestPartialAnalysisSnapshotConcurrentRemotePublish(t *testing.T) {
	anal := &AnalyzeModule{qry: &plan.Query{Nodes: []*plan.Node{{NodeType: plan.Node_TABLE_SCAN}}}}
	run := &Compile{anal: anal, addr: "local:6001"}
	first := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	report := func() models.PhyPlan {
		return models.PhyPlan{LocalScope: []models.PhyScope{{
			RootOperator: &models.PhyOperator{NodeIdx: 0, IsFirst: true,
				OpStats: &process.OperatorStats{CallNum: 1, InputRows: 1}},
		}}}
	}
	go func() {
		defer close(done)
		anal.AppendRemotePhyPlan(report())
		close(first)
		<-release
		for range 15 {
			anal.AppendRemotePhyPlan(report())
		}
	}()
	<-first
	run.capturePartialExecution(run, 0)
	before := anal.GetPhyPlan()
	close(release)
	run.capturePartialExecution(run, 0)
	<-done
	run.capturePartialExecution(run, 0)

	require.EqualValues(t, 1, before.Partial.RemoteObserved)
	require.Len(t, before.RemoteScope, 1)
	after := anal.GetPhyPlan()
	require.EqualValues(t, 16, after.Partial.RemoteObserved)
	require.EqualValues(t, 16, anal.GetPartialExecutionQuery().Nodes[0].AnalyzeInfo.InputRows)
}

func TestExplainPhyBufferUsesPublishedCurrentAttempt(t *testing.T) {
	root := resource.NewRoot(resource.ConnExternal)
	require.True(t, root.MergeExecution(resource.ExecutionSummary{
		Usage:        resource.Usage{ExclusiveActiveNS: 42},
		AttemptCount: 1,
	}))
	proc := testutil.NewProcess(t)
	ctx := resource.ContextWithRoot(proc.GetTopContext(), root)
	ctx = statistic.ContextWithStatsInfo(ctx, statistic.NewStatsInfo())
	proc.ReplaceTopCtx(ctx)
	c := &Compile{
		proc: proc,
		anal: &AnalyzeModule{phyPlan: models.NewPhyPlan()},
	}
	c.attachResourceSummary(c.anal.phyPlan)
	c.refreshExplainPhyPlanBuffer(c, &util2.RunResult{}, &ExplainOption{Analyze: true})

	output := c.anal.explainPhyBuffer.String()
	require.Contains(t, output, "ActiveTime:42ns")
	require.Contains(t, output, "Attempts:1")
}

func TestRetryBuildAndRemoteWaitBelongToRetryAttempt(t *testing.T) {
	root := resource.NewRoot(resource.ConnExternal)
	recorder := newExecutionResourceRecorder(resource.ContextWithRoot(context.Background(), root), true)
	require.NotNil(t, recorder)

	stats := statistic.NewStatsInfo()
	stats.PlanStage.BuildPlanStatsIOConsumption = 7
	stats.CompileStage.CompileIOConsumption = 5
	stats.PrepareRunStage.CompilePreRunOnceWaitLock = 3
	stats.PlanStage.BuildPlanS3Request = statistic.S3Request{Get: 2}
	stats.CompileStage.CompileS3Request = statistic.S3Request{Put: 1}
	recorder.finishAttempt(
		1,
		time.Now().Add(-time.Millisecond),
		100*time.Nanosecond,
		11*time.Nanosecond,
		stats,
		nil,
		nil,
		"local:6001",
		false,
	)
	recorder.publish()

	summary := root.PreResponseSummary()
	require.Equal(t, uint64(74), summary.Usage.ExclusiveActiveNS)
	require.Equal(t, uint64(12), summary.Usage.WaitNS[resource.WaitFilesystem])
	require.Equal(t, uint64(3), summary.Usage.WaitNS[resource.WaitLock])
	require.Equal(t, uint64(11), summary.Usage.WaitNS[resource.WaitRemote])
	require.Equal(t, uint64(2), summary.Usage.S3Requests[resource.S3Get])
	require.Equal(t, uint64(1), summary.Usage.S3Requests[resource.S3Put])
}

func TestAggregateWaitLargerThanCoordinatorWallIsPartial(t *testing.T) {
	root := resource.NewRoot(resource.ConnExternal)
	recorder := newExecutionResourceRecorder(resource.ContextWithRoot(context.Background(), root), true)
	stats := statistic.NewStatsInfo()
	stats.PrepareRunStage.CompilePreRunOnceWaitLock = 30
	stats.PlanStage.BuildPlanStatsIOConsumption = 20

	recorder.finishAttempt(
		1, time.Now().Add(-time.Millisecond), 10*time.Nanosecond, 0,
		stats, nil, nil, "local:6001", false,
	)
	recorder.publish()

	summary := root.PreResponseSummary()
	require.Zero(t, summary.Usage.ExclusiveActiveNS)
	require.Equal(t, uint64(30), summary.Usage.WaitNS[resource.WaitLock])
	require.Equal(t, uint64(20), summary.Usage.WaitNS[resource.WaitFilesystem])
	require.Equal(t, resource.QualityPartial, summary.Quality)
}

func TestRetryScopePrepareRequestsAreGenerationLocal(t *testing.T) {
	root := resource.NewRoot(resource.ConnExternal)
	recorder := newExecutionResourceRecorder(resource.ContextWithRoot(context.Background(), root), true)
	stats := statistic.NewStatsInfo()
	stats.PrepareRunStage.ScopePrepareS3Request = statistic.S3Request{Get: 2}
	recorder.finishAttempt(
		0, time.Now(), 0, 0, stats, nil, nil, "local:6001",
		true,
	)

	stats.ResetRetryAttemptResource()
	stats.PrepareRunStage.ScopePrepareS3Request = statistic.S3Request{Get: 3}
	recorder.finishAttempt(
		1, time.Now(), 0, 0, stats, nil, nil, "local:6001",
		false,
	)
	recorder.publish()

	summary := root.PreResponseSummary()
	require.Equal(t, uint64(5), summary.Usage.S3Requests[resource.S3Get])
	require.Equal(t, uint64(2), summary.AttemptCount)
}

func TestChildExecutionDoesNotInflateStatementAttemptCount(t *testing.T) {
	root := resource.NewRoot(resource.ConnExternal)
	ctx := resource.ContextWithRoot(context.Background(), root)
	parent := newExecutionResourceRecorder(ctx, true)
	parent.finishAttempt(
		0, time.Now(), 5*time.Nanosecond, 0, nil, nil, nil, "",
		false,
	)
	parent.publish()

	child := newExecutionResourceRecorder(ctx, false)

	child.finishAttempt(
		0, time.Now(), 10*time.Nanosecond, 0, nil, nil, nil, "",
		true,
	)
	child.finishAttempt(
		1, time.Now(), 20*time.Nanosecond, 0, nil, nil, nil, "",
		false,
	)
	child.publish()

	summary := root.PreResponseSummary()
	require.Equal(t, uint64(1), summary.AttemptCount)
	require.Zero(t, summary.RetryWallNS)
	require.Equal(t, uint64(35), summary.Usage.ExclusiveActiveNS)
}

func TestOnlyOneEligibleExecutionOwnsStatementAttempts(t *testing.T) {
	root := resource.NewRoot(resource.ConnExternal)
	ctx := resource.ContextWithRoot(context.Background(), root)

	child := newExecutionResourceRecorder(ctx, false)
	require.False(t, child.ownsAttempts)

	owner := newExecutionResourceRecorder(ctx, true)
	require.True(t, owner.ownsAttempts)
	secondEligible := newExecutionResourceRecorder(ctx, true)
	require.False(t, secondEligible.ownsAttempts)

	child.finishAttempt(
		0, time.Now(), 3*time.Nanosecond, 0, nil, nil, nil, "",
		false,
	)
	child.publish()
	owner.finishAttempt(
		0, time.Now(), 5*time.Nanosecond, 0, nil, nil, nil, "",
		true,
	)
	owner.finishAttempt(
		1, time.Now(), 7*time.Nanosecond, 0, nil, nil, nil, "",
		false,
	)
	owner.publish()
	secondEligible.finishAttempt(
		0, time.Now(), 11*time.Nanosecond, 0, nil, nil, nil, "",
		false,
	)
	secondEligible.publish()

	summary := root.PreResponseSummary()
	require.Equal(t, uint64(2), summary.AttemptCount)
	require.Greater(t, summary.RetryWallNS, uint64(0))
	require.Equal(t, uint64(26), summary.Usage.ExclusiveActiveNS)
}

func TestRemoteTerminalEnvelope(t *testing.T) {
	anal := &AnalyzeModule{}
	lastInsertID := uint64(0)
	statementLastInsertID := uint64(0)
	senderProc := &process.Process{Base: &process.BaseProcess{
		LastInsertID:          &lastInsertID,
		StatementLastInsertID: &statementLastInsertID,
	}}
	sender := &messageSenderOnClient{anal: anal, proc: senderProc}
	var allocation resource.AllocationAccountTotals
	require.Zero(t, allocation.AddGeneration(17, 0, true))
	require.Zero(t, allocation.AddOwnerGeneration(63, 17, 0))
	envelope := remoteTerminalEnvelope{
		PhyPlan: models.PhyPlan{
			Version:    "1.0",
			LocalScope: []models.PhyScope{{Magic: "Merge"}},
		},
		TerminalResourceVersion: remoteTerminalResourceVersion,
		StatementLastInsertID:   17,
		Delta: resource.Delta{
			Usage:   resource.Usage{ExclusiveActiveNS: 11, S3ReadBytes: 12},
			Quality: resource.QualityPartial,
		},
		Memory: resource.MemoryTotals{
			AllocatedBytes:              20,
			FreedBytes:                  20,
			MaxDomainPeakLiveBytes:      15,
			SumDomainPeakLiveBytesBound: 15,
		},
		Allocation: allocation,
		PendingAllocationGroups: []remoteAllocationGroupPending{{
			Key:   "pending@cn",
			Count: 2,
		}},
		CompletedAllocationGroups: []string{"completed@cn"},
	}
	data, err := json.Marshal(envelope)
	require.NoError(t, err)
	require.NoError(t, sender.dealRemoteTerminal(data))
	require.NoError(t, sender.dealRemoteTerminal(data))

	summary := anal.remoteResourceSummary()
	require.Equal(t, uint64(1), summary.DirectReportCount)
	require.Equal(t, uint64(11), summary.Usage.ExclusiveActiveNS)
	require.Equal(t, []remoteAllocationGroupPending{{
		Key:   "pending@cn",
		Count: 2,
	}}, summary.PendingAllocationGroups)
	require.Equal(t, []string{"completed@cn"}, summary.CompletedAllocationGroups)
	require.Equal(t, uint64(12), summary.Usage.S3ReadBytes)
	require.Equal(t, uint64(17), senderProc.GetStatementLastInsertID())
	require.Equal(t, uint64(17), senderProc.GetLastInsertID())
	require.Equal(t, uint64(15), summary.Memory.MaxDomainPeakLiveBytes)
	require.Equal(t, uint64(1), summary.Allocation.GenerationCount)
	require.Equal(t, uint64(17), summary.Allocation.MaxGenerationPeak)
	owner, ok := summary.Allocation.Owner(63)
	require.True(t, ok)
	require.Equal(t, resource.AllocationOwnerTotals{
		MaxGenerationPeak: 17,
		SumGenerationPeak: 17,
	}, owner)
	require.NotZero(t, summary.Quality&resource.QualityPartial)
	require.Len(t, anal.remotePhyPlans, 1)
	require.Equal(t, "Merge", anal.remotePhyPlans[0].LocalScope[0].Magic)

	// A pre-resource client decodes the same payload as a non-empty PhyPlan.
	var legacyClientPlan models.PhyPlan
	require.NoError(t, json.Unmarshal(data, &legacyClientPlan))
	require.Len(t, legacyClientPlan.LocalScope, 1)
}

func TestRemoteTerminalEnvelopeDecodesLegacyPlan(t *testing.T) {
	legacy := models.PhyPlan{
		Version:    "1.0",
		LocalScope: []models.PhyScope{{Magic: "Merge"}},
	}
	data, err := json.Marshal(legacy)
	require.NoError(t, err)

	anal := &AnalyzeModule{}
	sender := &messageSenderOnClient{anal: anal}
	require.NoError(t, sender.dealRemoteTerminal(data))
	require.Len(t, anal.remotePhyPlans, 1)
	require.Equal(t, "Merge", anal.remotePhyPlans[0].LocalScope[0].Magic)
	require.Zero(t, anal.remoteResourceSummary().DirectReportCount)

	// Empty legacy plans are ignored rather than becoming an out-of-range
	// access later in GenPhyPlan.
	empty, err := json.Marshal(models.PhyPlan{Version: "1.0"})
	require.NoError(t, err)
	emptySender := &messageSenderOnClient{anal: &AnalyzeModule{}}
	require.NoError(t, emptySender.dealRemoteTerminal(empty))
	require.Empty(t, emptySender.anal.remotePhyPlans)
}

func TestRemoteTerminalScanWork(t *testing.T) {
	for _, tc := range []struct {
		name         string
		remoteRows   int64
		remoteBlocks int64
		localRows    int64
		localBlocks  int64
		legacy       bool
	}{
		{name: "remote", remoteRows: 32768, remoteBlocks: 4},
		{name: "empty"},
		{name: "envelope-omitted-blocks", remoteRows: 32768},
		{name: "legacy-omitted-blocks", remoteRows: 32768, legacy: true},
		{name: "local-and-remote", remoteRows: 32768, remoteBlocks: 4, localRows: 8192, localBlocks: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scan := func(rows, blocks int64) models.PhyScope {
				return models.PhyScope{
					Magic: "Merge",
					RootOperator: &models.PhyOperator{
						OpName: "TableScan", NodeIdx: 0, IsFirst: true, IsLast: true,
						OpStats: &process.OperatorStats{InputRows: rows, InputBlocks: blocks},
					},
				}
			}
			message := &pipeline.Message{}
			receiver := &messageReceiverOnServer{phyPlan: &models.PhyPlan{
				Version: "1.0", LocalScope: []models.PhyScope{scan(tc.remoteRows, tc.remoteBlocks)},
			}}
			require.NoError(t, receiver.setTerminalAnalysis(message))
			if tc.legacy {
				// Older senders omitted InputBlocks. Missing diagnostic data must
				// remain zero, not be inferred from rows or a presumed block size.
				message.SetAnalysis([]byte(`{"version":"1.0","scope":[{"Magic":"Merge","RootOperator":{"OpName":"TableScan","NodeIdx":0,"IsFirst":true,"IsLast":true,"OpStats":{"InputRows":32768}}}]}`))
			}
			if tc.remoteBlocks == 0 {
				require.NotContains(t, string(message.GetAnalyse()), `"InputBlocks"`)
			}
			anal := &AnalyzeModule{qry: &plan.Query{Nodes: []*plan.Node{{NodeId: 0, NodeType: plan.Node_TABLE_SCAN}}}}
			sender := &messageSenderOnClient{anal: anal}
			require.NoError(t, sender.dealRemoteTerminal(message.GetAnalyse()))
			require.NoError(t, sender.dealRemoteTerminal(message.GetAnalyse()))
			require.Len(t, anal.remotePhyPlans, 1)
			remoteStats := anal.remotePhyPlans[0].LocalScope[0].RootOperator.OpStats
			require.Equal(t, tc.remoteRows, remoteStats.InputRows)
			require.Equal(t, tc.remoteBlocks, remoteStats.InputBlocks)

			compiled := &Compile{anal: anal}
			compiled.GenPhyPlan(compiled)
			if tc.localRows != 0 {
				anal.phyPlan.LocalScope = []models.PhyScope{scan(tc.localRows, tc.localBlocks)}
			}
			compiled.fillPlanNodeAnalyzeInfo(statistic.NewStatsInfo())
			got := anal.qry.Nodes[0].AnalyzeInfo
			require.Equal(t, tc.localRows+tc.remoteRows, got.InputRows)
			require.Equal(t, tc.localBlocks+tc.remoteBlocks, got.InputBlocks)
		})
	}
}

func TestRemoteTerminalV3OwnerGapRemainsPartialAcrossV4Hop(t *testing.T) {
	var legacyAllocation resource.AllocationAccountTotals
	require.Zero(t, legacyAllocation.AddGeneration(17, 0, true))
	legacyData, err := json.Marshal(remoteTerminalEnvelope{
		TerminalResourceVersion: remoteAllocationOwnerResourceVersion - 1,
		Allocation:              legacyAllocation,
	})
	require.NoError(t, err)

	intermediate := &AnalyzeModule{}
	require.NoError(t, (&messageSenderOnClient{anal: intermediate}).dealRemoteTerminal(
		legacyData,
	))
	intermediateSummary := intermediate.remoteResourceSummary()
	require.NotZero(t, intermediateSummary.Quality&resource.QualityPartial)
	require.NotZero(
		t,
		intermediateSummary.Quality&resource.QualityMissingAllocationOwner,
	)
	require.Zero(t, intermediateSummary.Quality&resource.QualityInvariantFailure)
	require.False(t, intermediateSummary.Allocation.HasOwnerAttribution())

	intermediateData, err := json.Marshal(remoteTerminalEnvelope{
		TerminalResourceVersion: remoteTerminalResourceVersion,
		Delta: resource.Delta{
			Quality: intermediateSummary.Quality,
		},
		Allocation: intermediateSummary.Allocation,
	})
	require.NoError(t, err)
	root := &AnalyzeModule{}
	require.NoError(t, (&messageSenderOnClient{anal: root}).dealRemoteTerminal(
		intermediateData,
	))
	rootSummary := root.remoteResourceSummary()
	require.NotZero(t, rootSummary.Quality&resource.QualityPartial)
	require.NotZero(
		t,
		rootSummary.Quality&resource.QualityMissingAllocationOwner,
	)
	require.Zero(t, rootSummary.Quality&resource.QualityInvariantFailure)
	require.Equal(t, uint64(1), rootSummary.Allocation.GenerationCount)
	require.False(t, rootSummary.Allocation.HasOwnerAttribution())
}

func TestRemoteTerminalV4RejectsEmptyOwnerEvidence(t *testing.T) {
	var allocation resource.AllocationAccountTotals
	require.Zero(t, allocation.AddGeneration(17, 0, true))
	require.Zero(t, allocation.AddOwnerGeneration(
		uint8(mpool.AllocationOwnerHashBuild),
		0,
		0,
	))
	data, err := json.Marshal(remoteTerminalEnvelope{
		TerminalResourceVersion: remoteTerminalResourceVersion,
		Allocation:              allocation,
	})
	require.NoError(t, err)

	anal := &AnalyzeModule{}
	require.NoError(t, (&messageSenderOnClient{anal: anal}).dealRemoteTerminal(data))
	quality := anal.remoteResourceSummary().Quality
	require.NotZero(t, quality&resource.QualityInvariantFailure)
}

func TestRemoteTerminalV4RejectsPartialOwnerEvidence(t *testing.T) {
	var allocation resource.AllocationAccountTotals
	require.Zero(t, allocation.AddGeneration(100, 0, true))
	require.Zero(t, allocation.AddOwnerGeneration(
		uint8(mpool.AllocationOwnerHashBuild),
		1,
		0,
	))
	data, err := json.Marshal(remoteTerminalEnvelope{
		TerminalResourceVersion: remoteTerminalResourceVersion,
		Allocation:              allocation,
	})
	require.NoError(t, err)

	anal := &AnalyzeModule{}
	require.NoError(t, (&messageSenderOnClient{anal: anal}).dealRemoteTerminal(data))
	quality := anal.remoteResourceSummary().Quality
	require.NotZero(t, quality&resource.QualityInvariantFailure)
	require.NotZero(t, quality&resource.QualityPartial)
	require.NotZero(t, quality&resource.QualityMissingAllocationOwner)
}

func TestCountExpectedRemoteScopes(t *testing.T) {
	scopes := []*Scope{
		{Magic: Normal, NodeInfo: engine.Node{Addr: "local:6001"}},
		{Magic: Remote, NodeInfo: engine.Node{Addr: "remote-a:6001"}},
		{
			Magic:                   Remote,
			NodeInfo:                engine.Node{Addr: "remote-fallback:6001"},
			resourceExecutedLocally: true,
		},
		{
			Magic:    Merge,
			NodeInfo: engine.Node{Addr: "local:6001"},
			PreScopes: []*Scope{
				{Magic: Remote, NodeInfo: engine.Node{Addr: "remote-b:6001"}},
			},
		},
	}
	require.Equal(t, uint64(2), countExpectedRemoteScopes(scopes, "local:6001"))
}

func TestLocalRemoteFallbackContributesResourceFacts(t *testing.T) {
	op := value_scan.NewArgument()
	defer op.Release()
	op.GetOperatorBase().OpAnalyzer = process.NewAnalyzer(0, false, false, "fallback")
	stats := op.GetOperatorBase().OpAnalyzer.GetOpStats()
	stats.TimeConsumed = 11
	stats.SpillSize = 7

	fallback := &Scope{
		Magic:                   Remote,
		NodeInfo:                engine.Node{Addr: "remote-fallback:6001"},
		RootOp:                  op,
		resourceExecutedLocally: true,
	}
	actualRemote := &Scope{
		Magic:    Remote,
		NodeInfo: engine.Node{Addr: "remote:6001"},
	}

	delta := collectScopeResourceDelta([]*Scope{fallback, actualRemote}, "local:6001")
	require.Equal(t, uint64(11), delta.Usage.ExclusiveActiveNS)
	require.Equal(t, uint64(7), delta.Usage.SpillBytes)
	require.Equal(t, uint64(1), countExpectedRemoteScopes(
		[]*Scope{fallback, actualRemote}, "local:6001"))
}

func TestMissingRemoteCountsFragmentAndMemoryDomain(t *testing.T) {
	root := resource.NewRoot(resource.ConnExternal)
	ctx := resource.ContextWithRoot(context.Background(), root)
	recorder := newExecutionResourceRecorder(ctx, true)
	scopes := []*Scope{{Magic: Remote, NodeInfo: engine.Node{Addr: "remote:6001"}}}

	recorder.finishAttempt(
		0,
		time.Now(),
		0,
		0,
		nil,
		scopes,
		nil,
		"local:6001",
		false,
	)
	recorder.publish()

	summary := root.PreResponseSummary()
	require.Equal(t, uint64(1), summary.MissingFragmentCount)
	require.Equal(t, uint64(1), summary.MissingMemoryDomainCount)
	require.NotZero(t, summary.Quality&resource.QualityMissingFragment)
	require.NotZero(t, summary.Quality&resource.QualityMissingMemoryDomain)
}

func TestComposeRemoteResourceAggregateAcrossHops(t *testing.T) {
	cn3 := composeRemoteResourceAggregate(
		resource.Delta{Usage: resource.Usage{ExclusiveActiveNS: 3}},
		resource.MemoryDomainSummary{PeakLiveBytes: 9},
		0,
		remoteResourceSnapshot{},
		0,
	)
	cn2 := composeRemoteResourceAggregate(
		resource.Delta{Usage: resource.Usage{ExclusiveActiveNS: 2}},
		resource.MemoryDomainSummary{PeakLiveBytes: 7},
		0,
		remoteResourceSnapshot{
			Usage:             cn3.Delta.Usage,
			Memory:            cn3.Memory,
			Quality:           cn3.Delta.Quality,
			DirectReportCount: 1,
		},
		1,
	)
	cn1 := composeRemoteResourceAggregate(
		resource.Delta{Usage: resource.Usage{ExclusiveActiveNS: 1}},
		resource.MemoryDomainSummary{PeakLiveBytes: 5},
		0,
		remoteResourceSnapshot{
			Usage:             cn2.Delta.Usage,
			Memory:            cn2.Memory,
			Quality:           cn2.Delta.Quality,
			DirectReportCount: 1,
		},
		1,
	)
	require.Equal(t, uint64(6), cn1.Delta.Usage.ExclusiveActiveNS)
	require.Equal(t, uint64(9), cn1.Memory.MaxDomainPeakLiveBytes)
	require.Equal(t, uint64(21), cn1.Memory.SumDomainPeakLiveBytesBound)
}

func TestComposeRemoteResourceAggregateForwardsMissingExactlyOnce(t *testing.T) {
	aggregate := composeRemoteResourceAggregate(
		resource.Delta{},
		resource.MemoryDomainSummary{},
		0,
		remoteResourceSnapshot{
			MissingFragmentCount:     2,
			MissingMemoryDomainCount: 3,
			Quality:                  resource.QualityInvariantFailure,
			DirectReportCount:        1,
		},
		3,
	)
	require.Equal(t, uint64(4), aggregate.MissingFragmentCount)
	require.Equal(t, uint64(5), aggregate.MissingMemoryDomainCount)
	require.NotZero(t, aggregate.Delta.Quality&resource.QualityMissingFragment)
	require.NotZero(t, aggregate.Delta.Quality&resource.QualityMissingMemoryDomain)
	require.NotZero(t, aggregate.Delta.Quality&resource.QualityInvariantFailure)

	noUnderflow := composeRemoteResourceAggregate(
		resource.Delta{}, resource.MemoryDomainSummary{}, 0,
		remoteResourceSnapshot{DirectReportCount: 4}, 3)
	require.Zero(t, noUnderflow.MissingFragmentCount)
	require.Zero(t, noUnderflow.MissingMemoryDomainCount)
}

func TestRemoteResourceCounterSaturates(t *testing.T) {
	anal := &AnalyzeModule{
		remoteMissingFragments:     math.MaxUint64,
		remoteMissingMemoryDomains: math.MaxUint64,
		remoteReports:              math.MaxUint64,
	}
	anal.appendRemoteResource(
		resource.Delta{},
		resource.MemoryTotals{},
		resource.AllocationAccountTotals{},
		1,
		1,
		nil,
		nil,
	)
	snapshot := anal.remoteResourceSummary()
	require.Equal(t, uint64(math.MaxUint64), snapshot.MissingFragmentCount)
	require.Equal(t, uint64(math.MaxUint64), snapshot.MissingMemoryDomainCount)
	require.Equal(t, uint64(math.MaxUint64), snapshot.DirectReportCount)
	require.NotZero(t, snapshot.Quality&resource.QualityInvariantFailure)
	aggregate := composeRemoteResourceAggregate(
		resource.Delta{}, resource.MemoryDomainSummary{}, 0,
		remoteResourceSnapshot{MissingFragmentCount: math.MaxUint64}, 0)
	require.Equal(t, uint64(math.MaxUint64), aggregate.MissingFragmentCount)
	require.Zero(t, aggregate.Delta.Quality&resource.QualityInvariantFailure)
	aggregate = composeRemoteResourceAggregate(
		resource.Delta{}, resource.MemoryDomainSummary{}, 0,
		remoteResourceSnapshot{MissingFragmentCount: math.MaxUint64, DirectReportCount: 0}, 1)
	require.Equal(t, uint64(math.MaxUint64), aggregate.MissingFragmentCount)
	require.NotZero(t, aggregate.Delta.Quality&resource.QualityInvariantFailure)
}

func TestAnalyzeModuleResetClearsRemoteResourceAggregate(t *testing.T) {
	anal := &AnalyzeModule{}
	anal.appendRemoteResource(
		resource.Delta{Usage: resource.Usage{S3ReadBytes: 11}, Quality: resource.QualityPartial},
		resource.MemoryTotals{MaxDomainPeakLiveBytes: 8},
		resource.AllocationAccountTotals{},
		2,
		3,
		[]remoteAllocationGroupPending{{Key: "pending", Count: 1}},
		[]string{"completed"},
	)
	anal.Reset(false, false)
	snapshot := anal.remoteResourceSummary()
	require.Equal(t, remoteResourceSnapshot{}, snapshot)
}

func TestAnalyzeModuleResolvesRemoteAllocationGroupsInEitherOrder(t *testing.T) {
	for _, tc := range []struct {
		name          string
		completeFirst bool
	}{
		{name: "pending-before-complete"},
		{name: "complete-before-pending", completeFirst: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			anal := &AnalyzeModule{}
			pending := []remoteAllocationGroupPending{{
				Key:   "execution@cn",
				Count: 1,
			}}
			var firstPending, secondPending []remoteAllocationGroupPending
			var firstCompleted, secondCompleted []string
			if tc.completeFirst {
				firstCompleted = []string{"execution@cn"}
				secondPending = pending
			} else {
				firstPending = pending
				secondCompleted = []string{"execution@cn"}
			}
			anal.appendRemoteResource(
				resource.Delta{}, resource.MemoryTotals{},
				resource.AllocationAccountTotals{}, 0, 0,
				firstPending, firstCompleted,
			)
			anal.appendRemoteResource(
				resource.Delta{}, resource.MemoryTotals{},
				resource.AllocationAccountTotals{}, 0, 0,
				secondPending, secondCompleted,
			)

			snapshot := anal.remoteResourceSummary()
			require.Empty(t, snapshot.PendingAllocationGroups)
			require.Equal(t, []string{"execution@cn"}, snapshot.CompletedAllocationGroups)
			require.Zero(t, snapshot.Quality&resource.QualityInvariantFailure)
		})
	}
}

func TestExecutionResourceRecorderMarksUnresolvedAllocationGroupPartial(t *testing.T) {
	root := resource.NewRoot(resource.ConnExternal)
	recorder := newExecutionResourceRecorder(
		resource.ContextWithRoot(context.Background(), root),
		true,
	)
	require.NotNil(t, recorder)
	anal := &AnalyzeModule{}
	anal.appendRemoteResource(
		resource.Delta{}, resource.MemoryTotals{},
		resource.AllocationAccountTotals{}, 0, 0,
		[]remoteAllocationGroupPending{{Key: "execution@cn", Count: 1}}, nil,
	)

	recorder.finishAttempt(
		0, time.Now(), 0, 0, nil, nil, anal, "local:6001", false,
	)
	recorder.publish()

	summary := root.PreResponseSummary()
	require.Equal(t, uint64(1), summary.MissingMemoryDomainCount)
	require.NotZero(t, summary.Quality&resource.QualityPartial)
	require.NotZero(t, summary.Quality&resource.QualityMissingMemoryDomain)
	require.Zero(t, summary.Quality&resource.QualityMissingFragment)
}

func TestExecutionResourceRecorderPreservesPendingGroupCardinality(t *testing.T) {
	root := resource.NewRoot(resource.ConnExternal)
	recorder := newExecutionResourceRecorder(
		resource.ContextWithRoot(context.Background(), root),
		true,
	)
	require.NotNil(t, recorder)
	anal := &AnalyzeModule{}
	for range 3 {
		anal.appendRemoteResource(
			resource.Delta{}, resource.MemoryTotals{},
			resource.AllocationAccountTotals{}, 0, 0,
			[]remoteAllocationGroupPending{{Key: "execution@cn", Count: 1}},
			nil,
		)
	}
	scopes := make([]*Scope, 4)
	for i := range scopes {
		scopes[i] = &Scope{
			Magic:    Remote,
			NodeInfo: engine.Node{Addr: "remote:6001"},
		}
	}

	recorder.finishAttempt(
		0, time.Now(), 0, 0, nil, scopes, anal, "local:6001", false,
	)
	recorder.publish()

	summary := root.PreResponseSummary()
	require.Equal(t, uint64(1), summary.MissingFragmentCount)
	require.Equal(t, uint64(4), summary.MissingMemoryDomainCount)
	require.NotZero(t, summary.Quality&resource.QualityPartial)
	require.NotZero(t, summary.Quality&resource.QualityMissingFragment)
	require.NotZero(t, summary.Quality&resource.QualityMissingMemoryDomain)
}

func TestAnalyzeModuleRemoteResourceConcurrentAccess(t *testing.T) {
	anal := &AnalyzeModule{}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				anal.appendRemoteResource(
					resource.Delta{Usage: resource.Usage{SpillBytes: 1}},
					resource.MemoryTotals{},
					resource.AllocationAccountTotals{},
					1,
					1,
					[]remoteAllocationGroupPending{{Key: "pending", Count: 1}},
					[]string{"completed"},
				)
				_ = anal.remoteResourceSummary()
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			anal.Reset(false, false)
		}
	}()
	wg.Wait()
	// The exact total is intentionally unspecified because Reset races with
	// append; the protected snapshot must remain internally consistent.
	snapshot := anal.remoteResourceSummary()
	require.LessOrEqual(t, snapshot.DirectReportCount, uint64(400))
	require.LessOrEqual(t, snapshot.MissingFragmentCount, uint64(400))
	require.LessOrEqual(t, snapshot.MissingMemoryDomainCount, uint64(400))
}

func TestRemoteODKUTerminalFailureCancellationAndRetry(t *testing.T) {
	for _, outcome := range []string{"success", "participant-error", "canceled", "late-retry"} {
		t.Run(outcome, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			sender := &messageSenderOnClient{proc: proc, ctx: ctx,
				odkuGeneration: proc.ODKUResultGeneration()}
			data, err := json.Marshal(remoteTerminalEnvelope{ODKUResult: &remoteODKUResultSummary{
				HasGenerated: true, FirstGeneratedOrdinal: 3, FirstGeneratedID: 17,
				UnknownSetNumber: 9, UnknownEnumNumber: 4, ReplaceDisplacements: 3}})
			require.NoError(t, err)
			message := &pipeline.Message{Analyse: data}
			if outcome == "participant-error" {
				message.SetMoError(ctx, moerr.NewTxnNeedRetry(ctx))
			}
			if outcome == "canceled" {
				cancel()
			}
			if outcome == "late-retry" {
				proc.ResetODKUResult()
			}
			err = sender.finishRemoteTerminal(message)
			if outcome == "participant-error" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, outcome == "success", proc.GetODKUResultSummary().HasGenerated)
			require.Equal(t, outcome == "success", proc.GetODKUResultSummary().UnknownSetNumber == 9 && proc.GetODKUResultSummary().UnknownEnumNumber == 4)
			require.Equal(t, outcome == "success", proc.GetODKUResultSummary().ReplaceDisplacements == 3)
			// The terminal owner consumes at most once, even after retry/reset.
			proc.ResetODKUResult()
			require.NoError(t, sender.dealRemoteTerminal(data))
			require.False(t, proc.GetODKUResultSummary().HasGenerated)
		})
	}
}
