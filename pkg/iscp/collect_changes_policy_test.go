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

package iscp

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

// collectChangesProbeRelation records the CollectChanges options the engine
// actually receives. Only CollectChanges is implemented; the rest of the
// embedded interface is unreachable here.
type collectChangesProbeRelation struct {
	engine.Relation
	calls           int
	gotSkipDeletes  bool
	gotKeepTrailing bool
	gotDebugLabel   string
	from, to        types.TS
}

func (r *collectChangesProbeRelation) CollectChanges(
	ctx context.Context, from, to types.TS, skipDeletes bool, mp *mpool.MPool,
) (engine.ChangesHandle, error) {
	r.calls++
	r.from, r.to = from, to
	r.gotSkipDeletes = skipDeletes
	r.gotKeepTrailing = engine.CollectChangesKeepTrailingDeletesFromContext(ctx)
	r.gotDebugLabel = engine.CollectChangesDebugLabelFromContext(ctx)
	return nil, nil
}

// TestCollectChangesForwardsCallerPolicy proves the shared wrapper adds no read
// policy of its own: it forwards the caller's context, so only the iteration
// that maintains an index can opt a range into keeping trailing deletes
// (#28847). An unconditional opt-in here would also apply to the mo_iscp_log
// self-scan in applyISCPLogWithRel, which maintains no copied index at all.
func TestCollectChangesForwardsCallerPolicy(t *testing.T) {
	from, to := types.BuildTS(1, 0), types.BuildTS(2, 0)

	plain := &collectChangesProbeRelation{}
	_, err := CollectChanges(context.Background(), plain, from, to, nil)
	require.NoError(t, err)
	require.Equal(t, 1, plain.calls)
	require.False(t, plain.gotKeepTrailing,
		"default collection coalesces insert-then-delete pairs")
	require.False(t, plain.gotSkipDeletes,
		"index maintenance still needs deletes; only the net-effect coalescing changes")

	optedIn := &collectChangesProbeRelation{}
	ctx := engine.WithCollectChangesKeepTrailingDeletes(
		engine.WithCollectChangesDebugLabel(context.Background(), "caller"))
	_, err = CollectChanges(ctx, optedIn, from, to, nil)
	require.NoError(t, err)
	require.True(t, optedIn.gotKeepTrailing, "the caller's policy reaches the engine")
	require.Equal(t, "caller", optedIn.gotDebugLabel, "and every other caller option survives")
}

// An empty prefix can advance the watermark before a clone's append is visible.
// IndexSync must still request the trailing DELETE in the following range.
func TestIndexSyncCollectChangesAfterClampedPrefix(t *testing.T) {
	job := &JobSpec{ConsumerInfo: ConsumerInfo{
		ConsumerType: int8(ConsumerType_IndexSync),
		InitSQL:      "U0VMRUNUIDE=",
	}}
	jobSpecs := []*JobSpec{job}
	from := types.BuildTS(1, 0)
	prefixEnd := types.BuildTS(from.Physical()+int64(30*time.Minute), 0)
	afterPrefix := prefixEnd.Next()
	end := types.BuildTS(afterPrefix.Physical()+int64(time.Minute), 0)

	for _, iter := range []IterationContext{
		{fromTS: from, toTS: prefixEnd},
		{fromTS: afterPrefix, toTS: end},
	} {
		probe := &collectChangesProbeRelation{}
		ctx := indexSyncChangesContext(t.Context(), jobSpecs)
		_, err := CollectChanges(ctx, probe, iter.fromTS, iter.toTS, nil)
		require.NoError(t, err)
		require.Equal(t, iter.fromTS, probe.from)
		require.Equal(t, iter.toTS, probe.to)
		require.True(t, probe.gotKeepTrailing)
	}
}
