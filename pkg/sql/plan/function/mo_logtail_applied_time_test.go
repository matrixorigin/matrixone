// Copyright 2021-2024 Matrix Origin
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

package function

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

type logtailWatermarkEngine struct{}

func (logtailWatermarkEngine) LatestLogtailAdmissionTime(context.Context) (timestamp.Timestamp, error) {
	return timestamp.Timestamp{PhysicalTime: 123, LogicalTime: 4}, nil
}

func TestMoLogtailAppliedTime(t *testing.T) {
	ctx := t.Context()
	bound, err := GetFunctionByName(ctx, "mo_logtail_applied_time", nil)
	require.NoError(t, err)
	require.Equal(t, types.T_varchar, bound.GetReturnType().Oid)
	overload, err := GetFunctionById(ctx, bound.GetEncodedOverloadID())
	require.NoError(t, err)
	require.True(t, overload.CannotFold())

	proc := testutil.NewProcess(t)
	result := vector.NewFunctionResultWrapper(bound.GetReturnType(), proc.Mp())
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(2))
	execute := overload.newOp()

	err = execute(nil, result, proc, 2, nil)
	require.ErrorContains(t, err, "storage engine is unavailable")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal))

	proc.Ctx = context.WithValue(ctx, defines.EngineKey{}, &engine.EntireEngine{})
	err = execute(nil, result, proc, 2, nil)
	require.ErrorContains(t, err, "logtail admission watermark")

	proc.Ctx = context.WithValue(ctx, defines.EngineKey{}, logtailWatermarkEngine{})
	local := proc.Ctx
	proc.Ctx = context.WithValue(local, defines.RemoteRunContext{}, true)
	err = execute(nil, result, proc, 2, nil)
	require.ErrorContains(t, err, "must run on the connection coordinator")
	proc.Ctx = local
	require.NoError(t, execute(nil, result, proc, 2, nil))
	values := result.GetResultVector()
	require.Equal(t, 2, values.Length())
	require.Equal(t, "123-4", string(values.GetBytesAt(0)))
	require.Equal(t, "123-4", string(values.GetBytesAt(1)))
}
