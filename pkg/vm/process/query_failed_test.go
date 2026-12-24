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

package process

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
)

// A failure marks the running query; cancellation fallout does not, and the
// next run of the query starts unmarked.
func TestMarkFailedRecordsOnlyFailures(t *testing.T) {
	proc := NewTopProcess(context.Background(), mpool.MustNewZero(), nil, nil, nil, nil, nil, nil, nil, nil, nil)
	base := proc.Base.GetContextBase()
	base.BuildQueryCtx(context.Background())

	for _, err := range []error{nil, context.Canceled, context.DeadlineExceeded, ErrPipelineStopped} {
		proc.MarkFailed(err)
		require.False(t, base.Failed(), "%v", err)
	}
	proc.MarkFailed(moerr.NewInternalErrorNoCtx("failed"))
	require.True(t, base.Failed())

	base.BuildQueryCtx(context.Background())
	require.False(t, base.Failed())

	var nilProc *Process
	nilProc.MarkFailed(moerr.NewInternalErrorNoCtx("failed"))
}
