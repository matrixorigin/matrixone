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

package compile

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

type stubCompileViewMetadataProvider struct{}

func (s *stubCompileViewMetadataProvider) OpenViewSchemaBinding(context.Context) (*plan2.ViewSchemaBinding, error) {
	return &plan2.ViewSchemaBinding{}, nil
}

func TestShouldForceLogicalRebuildOnRetryAndNilBuildPlanFunc(t *testing.T) {
	proc := testutil.NewProc(t)
	c := &Compile{proc: proc}
	require.False(t, c.shouldForceLogicalRebuildOnRetry())

	req := plan2.NewViewMetadataRequest(t.Context(), &stubCompileViewMetadataProvider{})
	defer req.Close()
	proc.Ctx = req.Context()
	proc.ReplaceTopCtx(req.Context())

	require.False(t, c.shouldForceLogicalRebuildOnRetry())
	c.pn = &plan.Plan{Plan: &plan.Plan_Ddl{Ddl: &plan.DataDefinition{DdlType: plan.DataDefinition_SHOW_COLUMNS}}}
	require.True(t, c.shouldForceLogicalRebuildOnRetry())

	c.pn = nil
	c.stmt = &tree.ShowColumns{}
	require.True(t, c.shouldForceLogicalRebuildOnRetry())
	c.stmt = &tree.ExplainStmt{Statement: &tree.ShowColumns{}}
	require.True(t, c.shouldForceLogicalRebuildOnRetry())
	c.stmt = &tree.ExplainAnalyze{Statement: &tree.ShowColumns{}}
	require.True(t, c.shouldForceLogicalRebuildOnRetry())
	c.stmt = &tree.ExplainPhyPlan{Statement: &tree.ShowColumns{}}
	require.True(t, c.shouldForceLogicalRebuildOnRetry())
	c.stmt = &tree.Select{}
	require.False(t, c.shouldForceLogicalRebuildOnRetry())

	// Missing buildPlanFunc on rebuild retry returns a controlled error rather than panicking.
	_, err := c.buildRetryCompile(true, false, nil)
	require.ErrorContains(t, err, "compile retry requires a plan rebuild owner")
}
