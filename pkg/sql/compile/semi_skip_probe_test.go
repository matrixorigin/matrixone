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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

func TestRuntimeFiltersCoverJoinKeys(t *testing.T) {
	column := &plan.RuntimeFilterSpec{BuildExpr: &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: -1}}}}
	serialized := &plan.RuntimeFilterSpec{BuildExpr: &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{}}}}

	// One key: any exact filter on it decides the match.
	require.True(t, runtimeFiltersCoverJoinKeys([]*plan.RuntimeFilterSpec{column}, 1))
	require.True(t, runtimeFiltersCoverJoinKeys(nil, 2))
	// (a, b) = ANY (SELECT a, max(b) ...): a filter on a keeps rows whose b
	// differs, so the SEMI join must still probe them.
	require.False(t, runtimeFiltersCoverJoinKeys([]*plan.RuntimeFilterSpec{column}, 2))
	require.False(t, runtimeFiltersCoverJoinKeys([]*plan.RuntimeFilterSpec{{}}, 2))
	// A serialized key is built over every key of the join.
	require.True(t, runtimeFiltersCoverJoinKeys([]*plan.RuntimeFilterSpec{serialized}, 2))
}
