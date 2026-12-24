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

package compile

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// A scope that fails marks the query run, so a CTE reader waiting in another
// scope falls back to main's cleanup wait at once. A stop does not mark it.
func TestCancelMergeSiblingsOnErrorMarksFailure(t *testing.T) {
	proc := testutil.NewProcess(t)
	base := proc.Base.GetContextBase()
	proc.BuildPipelineContext(base.BuildQueryCtx(context.Background()))
	s := &Scope{Proc: proc}

	_ = s.cancelMergeSiblingsOnError(process.ErrPipelineStopped)
	require.False(t, base.Failed())

	_ = s.cancelMergeSiblingsOnError(moerr.NewInternalErrorNoCtx("failed"))
	require.True(t, base.Failed())
}
