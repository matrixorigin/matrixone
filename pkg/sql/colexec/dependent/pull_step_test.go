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

package dependent

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// A failed pull returns no task. Its step must carry no child: a nil *pullTask
// in the Child interface is not nil, and the driver would close it (#35721).
func TestPullStepWithoutTask(t *testing.T) {
	failure := moerr.NewInternalErrorNoCtx("refused")
	step, err := pullStep(nil, failure)
	require.ErrorIs(t, err, failure)
	require.Nil(t, step.Child)
	require.False(t, step.Done)

	task := &pullTask{}
	step, err = pullStep(task, nil)
	require.NoError(t, err)
	require.Same(t, task, step.Child)
}
