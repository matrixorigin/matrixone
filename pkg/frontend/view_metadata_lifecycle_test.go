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

package frontend

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func TestPlanReuseDisablesPhysicalCompileForNotCacheableMetadata(t *testing.T) {
	viewRefPlan := &plan.Plan{
		Plan: &plan.Plan_Query{
			Query: &plan.Query{
				ViewReferences: []*plan.ViewReference{{}},
			},
		},
	}
	require.True(t, planReuse(false, viewRefPlan, preparedPhysicalCompile).reusable)
	require.True(t, planReuseWithViewMode(false, viewRefPlan, preparedPhysicalCompile, ViewMetadataModeCompat).reusable)
	require.False(t, planReuseWithViewMode(false, viewRefPlan, preparedPhysicalCompile, ViewMetadataModeDerived).reusable)

	viewColsPlan := &plan.Plan{
		Plan: &plan.Plan_Query{
			Query: &plan.Query{
				Nodes: []*plan.Node{
					{
						NodeType: plan.Node_FUNCTION_SCAN,
						TableDef: &plan.TableDef{TblFunc: &plan.TableFunction{Name: "mo_view_columns"}},
					},
				},
			},
		},
	}
	require.True(t, planReuse(false, viewColsPlan, preparedPhysicalCompile).reusable)
	require.True(t, planReuseWithViewMode(false, viewColsPlan, preparedPhysicalCompile, ViewMetadataModeCompat).reusable)
	require.False(t, planReuseWithViewMode(false, viewColsPlan, preparedPhysicalCompile, ViewMetadataModeDerived).reusable)
}

func TestMultiStatementEpochIsolationAfterFailure(t *testing.T) {
	ses, eng, cleanup := setupViewModeEpochSession(t, 55)
	defer cleanup()

	var failNext atomic.Bool
	var version atomic.Uint64
	failNext.Store(true)

	bh := &backgroundExecTest{}
	bh.init()
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(string) (*MysqlResultSet, error) {
			if failNext.Load() {
				return nil, moerr.NewInternalErrorNoCtx("statement 1 injected failure")
			}
			return newViewModeResultSet([][]interface{}{{int64(55), version.Load()}}), nil
		},
	}
	stub := gostub.StubFunc(&NewBackgroundExec, wrapper)
	defer stub.Reset()

	// Statement 1 fails and ends cleanly.
	ctx1, e1 := beginAuthorizationEpoch(t.Context(), ses, &ExecCtx{})
	pinEpochSnapshot(e1, eng)
	_, err := statementViewMetadataMode(ctx1, ses)
	require.ErrorContains(t, err, "statement 1 injected failure")
	e1.end()

	// Statement 2 starts a fresh epoch and observes version=1 without leaked state.
	failNext.Store(false)
	version.Store(1)
	ctx2, e2 := beginAuthorizationEpoch(t.Context(), ses, &ExecCtx{})
	pinEpochSnapshot(e2, eng)
	mode2, err := statementViewMetadataMode(ctx2, ses)
	require.NoError(t, err)
	require.Equal(t, ViewMetadataModeDerived, mode2)
	e2.end()
}

type blockingBranchProvider struct {
	gen      *process.ExecutionResourceGeneration
	entered  chan struct{}
	release  chan struct{}
	calls    atomic.Int64
	canceled atomic.Bool
}

func (p *blockingBranchProvider) OpenViewSchemaBinding(ctx context.Context) (*plan2.ViewSchemaBinding, error) {
	return &plan2.ViewSchemaBinding{
		Compiler:   &TxnCompilerContext{},
		Generation: p.gen,
		Check:      func() error { return nil },
		Authorize: func(authCtx context.Context, db, name string, _ *plan2.Snapshot) error {
			p.calls.Add(1)
			if db == "db1" && name == "slow_view" {
				close(p.entered)
				select {
				case <-p.release:
				case <-authCtx.Done():
					p.canceled.Store(true)
					return authCtx.Err()
				}
			}
			return plan2.ErrViewSchemaInvisible
		},
		Close: func() {},
	}, nil
}

func TestViewMetadataRequestBranchEarlyStopDoesNotPoisonSibling(t *testing.T) {
	proc := testutil.NewProc(t)
	gen, err := proc.GetExecutionResourceBudget()
	require.NoError(t, err)
	provider := &blockingBranchProvider{
		gen:     gen,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	stmtCtx, stmtCancel := context.WithCancel(defines.AttachAccount(t.Context(), 1, 2, 3))
	defer stmtCancel()
	req := plan2.NewViewMetadataRequest(stmtCtx, provider)
	defer req.Close()

	// Branch A completes normally and then cancels its own local context (LIMIT early stop).
	branchACtx, cancelBranchA := context.WithCancelCause(req.Context())
	_, _, err = plan2.DescribeViewMetadataCandidate(branchACtx, "db1", "fast_view", nil)
	require.ErrorIs(t, err, plan2.ErrViewSchemaInvisible)
	cancelBranchA(moerr.NewInternalErrorNoCtx("branch A limit reached"))

	// Shared ViewMetadataRequest must remain alive for sibling Branch B.
	require.NoError(t, context.Cause(req.Context()))
	_, _, err = plan2.DescribeViewMetadataCandidate(req.Context(), "db1", "sibling_view", nil)
	require.ErrorIs(t, err, plan2.ErrViewSchemaInvisible)

	// Now test statement-level cancellation unblocking a slow reader cleanly.
	done := make(chan error, 1)
	go func() {
		_, _, err := plan2.DescribeViewMetadataCandidate(req.Context(), "db1", "slow_view", nil)
		done <- err
	}()
	select {
	case <-provider.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("slow_view did not enter Authorize")
	}
	stmtCancel()
	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("statement cancel did not unblock candidate description")
	}
}
