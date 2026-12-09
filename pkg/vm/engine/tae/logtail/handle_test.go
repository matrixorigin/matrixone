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

package logtail

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/stretchr/testify/require"
)

func TestHandleSyncLogTailReqSlowCheckpointReturn(t *testing.T) {
	c := catalog.MockCatalog(nil)
	t.Cleanup(func() { require.NoError(t, c.Close()) })

	for _, tc := range []struct {
		name     string
		location string
		err      error
	}{
		{name: "checkpoint-only success", location: "test-checkpoint"},
		{name: "checkpoint collection error", err: errors.New("checkpoint collection failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				have := timestamp.Timestamp{PhysicalTime: 1}
				want := timestamp.Timestamp{PhysicalTime: 2}
				req := api.SyncLogTailReq{
					CnHave: &have,
					CnWant: &want,
					Table:  &api.TableID{DbId: pkgcatalog.MO_CATALOG_ID, TbId: pkgcatalog.MO_DATABASE_ID},
				}
				client := checkpointCollectorFunc(func(_ context.Context, start, end types.TS) (string, types.TS, error) {
					require.Equal(t, types.BuildTS(have.PhysicalTime, have.LogicalTime), start)
					require.Equal(t, types.BuildTS(want.PhysicalTime, want.LogicalTime), end)
					// Advance the fake clock beyond the slow-pull logging threshold.
					time.Sleep(2 * time.Second)
					if tc.err != nil {
						return "", types.TS{}, tc.err
					}
					return tc.location, end, nil
				})

				resp, closeCB, err := HandleSyncLogTailReq(t.Context(), client, &Manager{}, c, req, true)
				if closeCB != nil {
					defer closeCB()
				}
				if tc.err != nil {
					require.Same(t, tc.err, err)
				} else {
					require.NoError(t, err)
				}
				require.Equal(t, api.SyncLogTailResp{CkpLocation: tc.location}, resp)
				require.Nil(t, closeCB)
			})
		})
	}
}

func TestBoundTableOperatorReport(t *testing.T) {
	var operator *BoundTableOperator
	require.Equal(t, "not scanned", operator.Report())

	operator = &BoundTableOperator{dAScanCnt: 1, dSScanCnt: 2, tAScanCnt: 3, tSScanCnt: 4}
	require.Equal(t, "dAScanCnt: 1, dSScanCnt: 2, tAScanCnt: 3, tSScanCnt: 4", operator.Report())
}

type checkpointCollectorFunc func(context.Context, types.TS, types.TS) (string, types.TS, error)

func (collect checkpointCollectorFunc) CollectCheckpointsInRange(ctx context.Context, start, end types.TS) (string, types.TS, error) {
	return collect(ctx, start, end)
}

func (checkpointCollectorFunc) FlushTable(context.Context, uint32, uint64, uint64, types.TS) error {
	panic("unexpected checkpoint flush")
}
