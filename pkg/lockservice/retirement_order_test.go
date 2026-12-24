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

package lockservice

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/require"
)

func TestRetirementWatermarksAdvanceIndependently(t *testing.T) {
	for _, seq := range []string{"control", "equal", "overwrite"} {
		t.Run(seq, func(t *testing.T) {
			runLockServiceTestsWithAdjustConfig(t, []string{"old", "new"}, time.Hour, func(a *lockTableAllocator, n []*service) {
				o, p := n[0], n[1]
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				opt := newTestRowExclusiveOptions()
				opt.Policy = pb.WaitPolicy_FastFail
				lock := func(s *service, id string, table uint64) pb.LockTable {
					v, e := s.Lock(ctx, table, [][]byte{[]byte("same")}, []byte(id), opt)
					require.NoError(t, e)
					return v.LockedOn
				}
				unlock := func(s *service, id string) { require.NoError(t, s.Unlock(ctx, []byte(id), timestamp.Timestamp{})) }
				seed := lock(o, "seed", 11)
				unlock(o, "seed")
				a.getCtl(o.serviceID)
				beat := func() { o.remote.keeper.(*lockTableKeeper).doKeepLockTableBind(ctx) }
				fail := func() {
					a.cleanCommitStateOnce(ctx, func(_ context.Context, sid string) (bool, [][]byte, error) {
						if sid == o.serviceID {
							return false, nil, moerr.NewBackendClosedNoCtx()
						}
						return true, nil, nil
					}, time.Hour)
					require.True(t, a.HasInvalidService(o.serviceID))
				}
				if seq == "equal" {
					fail()
					beat()
					require.NotNil(t, o.tableGroups.get(0, 11))
				}
				retireSourceForTest(t, a, o.serviceID)
				current := lock(p, "new", 11)
				defer unlock(p, "new")
				require.NotEqual(t, current.ServiceID, seed.ServiceID)
				lock(o, "register", 12)
				unlock(o, "register")
				rebound := o.tableGroups.get(0, 12)
				require.NotNil(t, rebound)
				if seq == "overwrite" {
					fail()
				}
				if seq != "equal" {
					require.NoError(t, o.Resume())
				}
				beat()
				beat()
				require.Same(t, rebound, o.tableGroups.get(0, 12))
				require.Nil(t, o.tableGroups.get(0, 11))
				_, err := o.Lock(ctx, 11, [][]byte{[]byte("same")}, []byte("contender"), opt)
				defer unlock(o, "contender")
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "got %v", err)
			}, func(c *Config) { c.KeepBindDuration.Duration = time.Hour })
		})
	}
}
