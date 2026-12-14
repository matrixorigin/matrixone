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

package hashbuild

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/membershipcollect"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

type reviewMergeAdmission struct {
	deny bool
	used int64
}

func (a *reviewMergeAdmission) Acquire(n int64) (int64, bool) {
	if a.deny {
		return a.used, false
	}
	a.used += n
	return a.used, true
}

func (a *reviewMergeAdmission) Release(n int64) int64 {
	a.used -= n
	return a.used
}

// A required membership whose collected sets cannot be merged fails the build; it is
// never published as an empty build.
func TestHashBuildRequiredGroupMergeAdmission(t *testing.T) {
	for _, deny := range []bool{false, true} {
		name := "admitted_control"
		if deny {
			name = "denied"
		}
		t.Run(name, func(t *testing.T) {
			typ := types.T_int64.ToType()
			tc := newTestCase(t, []types.Type{typ}, []*plan.Expr{newExpr(0, typ)})
			t.Cleanup(func() {
				tc.arg.Free(tc.proc, false, nil)
				tc.proc.GetMessageBoard().Reset()
				tc.proc.Free()
			})
			group := membershipcollect.NewGroup(0, true)
			tc.arg.MembershipGroup = group
			tc.arg.MembershipProbe = true
			tc.arg.RuntimeFilterSpec = &plan.RuntimeFilterSpec{Tag: 197, Expr: newExpr(0, typ), UseMembershipFilter: true, MustApply: true}
			tc.arg.AppendChild(colexec.NewMockOperator())
			require.NoError(t, tc.arg.Prepare(tc.proc))
			admission := &reviewMergeAdmission{}
			for _, key := range []int64{1, 1 << 40} {
				group.Register()
				keys, err := membershipcollect.NewKeyCollector(types.T_int64, group.Bloom(), admission)
				require.NoError(t, err)
				v := testutil.MakeInt64Vector([]int64{key}, nil, tc.proc.Mp())
				require.NoError(t, keys.Add(v))
				v.Free(tc.proc.Mp())
				require.NoError(t, keys.Finish())
				group.Publish(keys, nil)
			}
			admission.deny = deny
			err := tc.arg.build(tc.proc, tc.arg.OpAnalyzer)
			if deny {
				require.ErrorContains(t, err, "admission denied", "a required membership whose merge is refused fails the build")
			} else {
				require.NoError(t, err)
				require.NotNil(t, tc.arg.ctr.joinMembership)
				require.True(t, tc.arg.ctr.joinMembership.Test(types.EncodeFixed(int64(1))))
				require.True(t, tc.arg.ctr.joinMembership.Test(types.EncodeFixed(int64(1<<40))))
			}
		})
	}
}
