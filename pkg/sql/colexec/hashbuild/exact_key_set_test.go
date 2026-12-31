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

package hashbuild

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestExactKeySetTerminals(t *testing.T) {
	for _, test := range []string{"budget", "publication", "two readers"} {
		t.Run(test, func(t *testing.T) {
			q := newLocalDomainQuery(t)
			estimate := int64(1000)
			if test == "budget" {
				// The planned filter exceeds this query's 16 MiB limit, but
				// the small actual input still fits in an ordinary map.
				estimate = 20_000_000
			}
			domain, _ := runtimefilter.NewLocalDomain(types.T_int64, estimate, 1, 2, 1e9)
			require.NotNil(t, domain)
			defer domain.Close()
			domain.PlanBitmap()
			domain.PlanExactKeySet()
			tc := localDomainBuild(t, q, domain, 0, 1)
			tc.arg.HashOnPK = true
			if test == "publication" {
				tc.arg.JoinMapRefCnt = 0
			}
			if test == "two readers" {
				tc.arg.JoinMapRefCnt = 2
			}
			require.NoError(t, tc.marg.Prepare(tc.proc))
			require.NoError(t, tc.arg.Prepare(tc.proc))
			sendKeys(t, tc, []int64{2, 4, 6}, nil)
			tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())
			_, err := vm.Exec(tc.arg, tc.proc)
			if test == "publication" {
				require.ErrorContains(t, err, "invalid join map reference count")
			} else {
				require.NoError(t, err)
				jm, e := message.ReceiveJoinMap(tc.arg.JoinMapTag, false, 0, q.board, waitContext(t))
				require.NoError(t, e)
				require.NotNil(t, jm)
				if test == "budget" {
					require.True(t, domain.AdmissionRefused())
					require.Nil(t, jm.Membership())
					require.EqualValues(t, 3, jm.GetGroupCount())
				} else {
					jm.Free()
					require.NotNil(t, jm.Membership())
				}
				jm.Free()
			}
			tc.arg.Reset(tc.proc, err != nil, err)
			tc.marg.Reset(tc.proc, err != nil, err)
			tc.arg.Free(tc.proc, err != nil, err)
			require.Nil(t, tc.arg.ctr.joinMembership)
			if test != "budget" {
				// Even failed JoinMap publication cannot invalidate the filter
				// already released to a waiting scan.
				bloom, _, e := domain.Wait(waitContext(t))
				require.NoError(t, e)
				require.NotNil(t, bloom)
				probe := domain.NewProbe(bloom)
				keys := testutil.MakeInt64Vector([]int64{2, 3, 4, 5, 6}, nil, tc.proc.Mp())
				defer keys.Free(tc.proc.Mp())
				hits := make([]byte, 5)
				require.Equal(t, runtimefilter.LocalDomainTested, probe.Test(tc.proc.Ctx, keys, hits, 0, nil))
				require.Equal(t, []byte{1, 0, 1, 0, 1}, hits)
				require.EqualValues(t, 5, probe.Stats().Rows)
			}
		})
	}
}
