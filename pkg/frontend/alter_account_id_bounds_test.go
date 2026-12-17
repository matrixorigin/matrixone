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
	"math"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestAlterAccountRejectsOutOfRangeAccountIDBeforeMutation(t *testing.T) {
	cases := []struct {
		name  string
		id    uint64
		valid bool
	}{
		{name: "zero", id: 0, valid: true},
		{name: "max-uint32", id: math.MaxUint32, valid: true},
		{name: "above-uint32", id: uint64(math.MaxUint32) + 1},
		{name: "max-uint64", id: math.MaxUint64},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			bh := &backgroundExecTest{}
			bh.init()
			stub := gostub.StubFunc(&NewBackgroundExec, bh)
			defer stub.Reset()

			ses := newSes(ctrl)
			pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
			pu.SV.SetDefaultValues()
			pu.SV.KillRountinesInterval = 0
			ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
			ses.rm = newTestRoutineManager(t, ctx)

			lookup, err := getSqlForCheckTenant(ctx, "acc")
			require.NoError(t, err)
			bh.sql2result[lookup] = newMrsForCheckTenant([][]interface{}{{tc.id, "acc", "open", uint64(1)}})
			update, err := getSqlForUpdateCommentsOfAccount(ctx, "updated", "acc")
			require.NoError(t, err)

			err = doAlterAccount(ses.GetTxnHandler().GetTxnCtx(), ses, &alterAccount{
				Name:    "acc",
				Comment: tree.AccountComment{Exist: true, Comment: "updated"},
			})
			if tc.valid {
				require.NoError(t, err)
				require.Contains(t, bh.executedSQLs, update)
				require.Contains(t, bh.executedSQLs, "commit;")
				require.NotContains(t, bh.executedSQLs, "rollback;")
			} else {
				require.ErrorContains(t, err, "exceeds supported uint32 range")
				require.NotContains(t, bh.executedSQLs, update)
				require.NotContains(t, bh.executedSQLs, "commit;")
				require.Contains(t, bh.executedSQLs, "rollback;")
			}
		})
	}
}
