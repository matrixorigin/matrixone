// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// BindSelectForAuthorization binds names, views, functions and snapshots for
// the frontend privilege owner. It preserves source authorization metadata
// without costing or optimizing a query that will never execute. The returned
// plan is an authorization input, not an executable query plan.
func BindSelectForAuthorization(ctx CompilerContext, stmt *tree.Select) (*Plan, error) {
	previous := ctx.GetContext()
	ctx.SetContext(defines.WithAuthorizationViewBinding(previous))
	defer ctx.SetContext(previous)
	return planWithGraphRetry(ctx, func() (*Plan, error) {
		return bindSelectForAuthorization(ctx, stmt)
	})
}

func bindSelectForAuthorization(ctx CompilerContext, stmt *tree.Select) (*Plan, error) {
	builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, true)
	builder.zeroScalarPolicy = zeroScalarValidateOnly
	bindCtx := NewBindContext(builder, nil)
	if IsSnapshotValid(ctx.GetSnapshot()) {
		bindCtx.snapshot = ctx.GetSnapshot()
	}
	builder.parseOptimizeHints()
	root, err := builder.bindSelect(stmt, bindCtx, true)
	if err != nil {
		return nil, err
	}
	ctx.SetViews(bindCtx.views)
	builder.qry.Steps = append(builder.qry.Steps, root)
	return &Plan{Plan: &planpb.Plan_Query{Query: builder.qry}}, nil
}
