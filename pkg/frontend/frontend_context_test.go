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

package frontend

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/stretchr/testify/require"
)

func TestDoComQueryContextAfterParseFailure(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	for _, stale := range []bool{false, true} {
		for _, state := range []string{"live", "canceled", "deadline"} {
			t.Run(fmt.Sprintf("stale=%v/%s", stale, state), func(t *testing.T) {
				previous, cancelPrevious := context.WithCancel(context.Background())
				defer cancelPrevious()
				ses.proc.ReplaceTopCtx(previous)
				ses.proc.ResetQueryContext()
				if stale {
					cancelPrevious()
				}
				current := defines.AttachAccountId(context.Background(), 0)
				var cancel context.CancelFunc
				switch state {
				case "live":
					current, cancel = context.WithCancel(current)
				case "canceled":
					current, cancel = context.WithCancel(current)
					cancel()
				case "deadline":
					current, cancel = context.WithDeadline(current, time.Unix(1, 0))
				}
				defer cancel()
				// Parse failure is still a request boundary. It must neither keep
				// an earlier cancellation nor revive a canceled current request.
				err := doComQuery(ses, &ExecCtx{reqCtx: current, ses: ses}, &UserInput{sql: "select from"})
				require.Error(t, err)
				require.Equal(t, current.Err(), ses.proc.Ctx.Err())
				require.Equal(t, current.Err(), ses.proc.GetQueryContextError())
				cancel()
				require.Error(t, ses.proc.Ctx.Err(), "current request cancellation must remain connected")
			})
		}
	}
}

func TestBuildPlanRestoresRequestScope(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	counters := new(perfcounter.CounterSet)
	original := perfcounter.AttachBuildPlanMarkKey(defines.AttachAccountId(t.Context(), 0), counters)
	compiler := ses.GetTxnCompileCtx()
	compiler.SetExecCtx(&ExecCtx{reqCtx: original, ses: ses, proc: ses.proc})
	for _, tc := range []struct {
		sql  string
		fail bool
	}{
		{sql: "select 1"}, {sql: "select missing_column", fail: true},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			_, err = buildPlan(original, ses, compiler, stmt)
			if tc.fail {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Same(t, original, compiler.GetContext())
			require.Same(t, counters, compiler.GetContext().Value(perfcounter.BuildPlanMarkKey{}))
		})
	}
}
