// Copyright 2023 Matrix Origin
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

package ctl

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHandleGetSnapshotTS(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	result, err := handleGetSnapshotTS(nil, cn, "", nil)
	assert.NoError(t, err)
	assert.NotEmpty(t, result.Data)
	ts, err := timestamp.ParseTimestamp(result.Data.(string))
	assert.NoError(t, err)
	assert.NotEqual(t, timestamp.Timestamp{}, ts)
}

type logtailAppliedTimeEngine struct {
	engine.Engine
	applied timestamp.Timestamp
}

func (e logtailAppliedTimeEngine) LatestLogtailAppliedTime() timestamp.Timestamp {
	return e.applied
}

func TestMoCtlGetLogtailAppliedTime(t *testing.T) {
	for _, tc := range []struct {
		name      string
		service   string
		parameter string
		eng       engine.Engine
		want      string
		wantError string
	}{
		{
			name:    "current CN watermark",
			service: "cn",
			eng:     logtailAppliedTimeEngine{applied: timestamp.Timestamp{PhysicalTime: 123456789, LogicalTime: 7}},
			want:    "123456789-7",
		},
		{
			name:    "empty CN watermark",
			service: "cn",
			eng:     logtailAppliedTimeEngine{},
			want:    "0-0",
		},
		{name: "DN target", service: "dn", wantError: "expecting CN, got DN"},
		{name: "nonempty parameter", service: "cn", parameter: "other-cn", wantError: "requires an empty parameter"},
		{name: "missing engine", service: "cn", wantError: "storage engine is unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			typ := types.T_varchar.ToType()
			args := make([]*vector.Vector, 0, 3)
			for _, value := range []string{tc.service, "getlogtailappliedtime", tc.parameter} {
				arg, err := vector.NewConstBytes(typ, []byte(value), 1, mp)
				require.NoError(t, err)
				defer arg.Free(mp)
				args = append(args, arg)
			}
			result := vector.NewFunctionResultWrapper(typ, mp)
			defer result.Free()
			require.NoError(t, result.PreExtendAndReset(1))

			proc := testutil.NewProc(t)
			ctx := defines.AttachAccount(t.Context(), catalog.System_Account, catalog.System_User, catalog.System_Role)
			proc.ReplaceTopCtx(ctx)
			proc.BuildPipelineContext(context.WithValue(ctx, defines.EngineKey{}, tc.eng))
			defer proc.Cancel(nil)
			err := MoCtl(args, result, proc, 1)
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				return
			}
			require.NoError(t, err)
			var response Result
			require.NoError(t, json.Unmarshal(result.GetResultVector().GetBytesAt(0), &response))
			require.Equal(t, Result{Method: "GETLOGTAILAPPLIEDTIME", Data: tc.want}, response)
		})
	}
}

func TestHandleUseSnapshotTS(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	result, err := handleUseSnapshotTS(nil, cn, "1-2", nil)
	assert.NoError(t, err)
	assert.Equal(t, "OK", result.Data)

	v, ok := runtime.ServiceRuntime("").GetGlobalVariables(runtime.TxnOptions)
	assert.True(t, ok)
	assert.NotEmpty(t, v)

	result, err = handleUseSnapshotTS(nil, cn, "", nil)
	assert.NoError(t, err)
	assert.Equal(t, "OK", result.Data)

	v, ok = runtime.ServiceRuntime("").GetGlobalVariables(runtime.TxnOptions)
	assert.True(t, ok)
	assert.Empty(t, v)
}
