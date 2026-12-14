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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
)

func viewSchemaModeProbeForSession(reqCtx context.Context, ses FeSession) plan.ViewSchemaModeProbe {
	if ses == nil || ses.IsBackgroundSession() {
		return nil
	}
	s, ok := ses.(*Session)
	if !ok || s == nil {
		return nil
	}
	return func(_ context.Context) (bool, error) {
		mode, err := statementViewMetadataMode(reqCtx, s)
		if err != nil {
			return false, err
		}
		return mode == ViewMetadataModeDerived, nil
	}
}

func viewAdmissionSurfaceForStatement(stmt tree.Statement) ViewAdmissionSurface {
	if isShowColumnsStatement(stmt) {
		return ViewAdmissionSurfaceShow
	}
	return ViewAdmissionSurfaceQuery
}

func buildDerivedViewSchemaPlan(
	reqCtx context.Context,
	ses FeSession,
	compiler plan.CompilerContext,
	stmt tree.Statement,
	isPrepare bool,
	planningInput *plan.PlanningInput,
) (*plan.Plan, error) {
	if ses == nil || ses.IsBackgroundSession() {
		return nil, moerr.NewInternalError(reqCtx, "derived view schema planning requires a user session")
	}
	tcc, ok := compiler.(*TxnCompilerContext)
	if !ok || tcc == nil {
		return nil, moerr.NewInternalError(reqCtx, "derived view schema planning requires a transaction compiler context")
	}
	return tcc.BuildPlanWithViewSchemaInput(reqCtx, stmt, isPrepare, planningInput, tcc.NewViewMetadataAuthorizer(viewAdmissionSurfaceForStatement(stmt)))
}

func buildDerivedViewSchemaPreparedPlan(
	planning context.Context,
	ses FeSession,
	compiler plan.CompilerContext,
	stmt tree.Statement,
	bindings []plan.PreparedSourceBinding,
	values []any,
) (*plan.PreparedExecutionPlan, error) {
	if ses == nil || ses.IsBackgroundSession() {
		return nil, moerr.NewInternalError(planning, "derived view schema prepared planning requires a user session")
	}
	tcc, ok := compiler.(*TxnCompilerContext)
	if !ok || tcc == nil {
		return nil, moerr.NewInternalError(planning, "derived view schema prepared planning requires a transaction compiler context")
	}
	request := tcc.NewViewSchemaRequest(planning, tcc.NewViewMetadataAuthorizer(viewAdmissionSurfaceForStatement(stmt)))
	defer request.Close()
	return request.BuildPreparedExecutionPlan(stmt, bindings, values, compiler.GetProcess())
}

func isShowColumnsStatement(stmt tree.Statement) bool {
	switch s := stmt.(type) {
	case *tree.ShowColumns:
		return true
	case *tree.PrepareStmt:
		return isShowColumnsStatement(s.Stmt)
	case *tree.ExplainStmt:
		return isShowColumnsStatement(s.Statement)
	case *tree.ExplainAnalyze:
		return isShowColumnsStatement(s.Statement)
	case *tree.ExplainPhyPlan:
		return isShowColumnsStatement(s.Statement)
	default:
		return false
	}
}

func (cwft *TxnComputationWrapper) ensureViewMetadataRequest(ctx context.Context, surface ViewAdmissionSurface) (context.Context, error) {
	if cwft.viewMetadataReq != nil {
		return cwft.viewMetadataReq.Context(), nil
	}
	ses, ok := cwft.ses.(*Session)
	if !ok || ses == nil || ses.IsBackgroundSession() {
		return ctx, nil
	}
	tcc := ses.GetTxnCompileCtx()
	if tcc == nil {
		return ctx, nil
	}
	if surface == ViewAdmissionSurfaceInfoSchema {
		if epoch := authorizationEpochFor(ctx, ses); epoch != nil {
			protocol := currentProtocolVersion(ses.GetProc())
			ctx = plan.WithViewMetadataPrefetcher(ctx, func(prefetchCtx context.Context, candidates []plan.ViewMetadataCandidate) error {
				return epoch.prefetchInfoSchemaCandidates(plan.ViewSchemaCatalogContext(prefetchCtx), ses, candidates, protocol)
			})
		}
	}
	req := tcc.NewViewMetadataRequest(ctx, tcc.NewViewMetadataAuthorizer(surface))
	cwft.viewMetadataReq = req
	if cwft.proc != nil {
		cwft.viewMetadataCtx = cwft.proc.Ctx
		cwft.viewMetadataSet = true
		cwft.proc.Ctx = req.Context()
	}
	return req.Context(), nil
}

func (cwft *TxnComputationWrapper) closeViewMetadataRequest() {
	if cwft.viewMetadataReq != nil {
		cwft.viewMetadataReq.Close()
		cwft.viewMetadataReq = nil
	}
	if cwft.viewMetadataSet {
		if cwft.proc != nil {
			cwft.proc.Ctx = cwft.viewMetadataCtx
		}
		cwft.viewMetadataCtx = nil
		cwft.viewMetadataSet = false
	}
}

type viewMetadataEnsurerKey struct{}

type viewMetadataEnsurer func(context.Context, ViewAdmissionSurface) (context.Context, error)

func withViewMetadataEnsurer(ctx context.Context, cwft *TxnComputationWrapper) context.Context {
	if ctx == nil || cwft == nil {
		return ctx
	}
	if _, ok := ctx.Value(viewMetadataEnsurerKey{}).(viewMetadataEnsurer); ok {
		return ctx
	}
	return context.WithValue(ctx, viewMetadataEnsurerKey{}, viewMetadataEnsurer(cwft.ensureViewMetadataRequest))
}

func ensureViewMetadataFromCtx(ctx context.Context, surface ViewAdmissionSurface) (context.Context, bool, error) {
	if ctx == nil {
		return ctx, false, nil
	}
	fn, ok := ctx.Value(viewMetadataEnsurerKey{}).(viewMetadataEnsurer)
	if !ok || fn == nil {
		return ctx, false, nil
	}
	nextCtx, err := fn(ctx, surface)
	return nextCtx, true, err
}
