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
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var (
	ErrViewSchemaSwitchToDerived   error = moerr.NewInvalidStateNoCtx("switch to derived view schema planning")
	ErrViewMetadataSwitchToDerived error = moerr.NewInvalidStateNoCtx("switch to derived view metadata planning")
)

type ViewSchemaModeProbe func(context.Context) (derived bool, err error)

type viewSchemaModeProbeKey struct{}

// WithViewSchemaModeProbe attaches a lazy tenant view-metadata mode probe used
// only when planning actually encounters a View or logical column metadata source.
func WithViewSchemaModeProbe(ctx context.Context, probe ViewSchemaModeProbe) context.Context {
	if ctx == nil {
		return nil
	}
	return context.WithValue(ctx, viewSchemaModeProbeKey{}, probe)
}

func viewSchemaModeProbe(ctx context.Context) ViewSchemaModeProbe {
	if ctx == nil {
		return nil
	}
	probe, _ := ctx.Value(viewSchemaModeProbeKey{}).(ViewSchemaModeProbe)
	return probe
}

// BuildPreparedExecutionPlan binds a parameterized prepared execution plan under
// the S3 read-only View derivation boundary using an isolated process.
func (r *ViewSchemaRequest) BuildPreparedExecutionPlan(
	stmt tree.Statement, bindings []PreparedSourceBinding, values []any, parent *process.Process,
) (*PreparedExecutionPlan, error) {
	var bound *PreparedExecutionPlan
	_, err := r.buildPlan(stmt, true, func(compiler CompilerContext) (*Plan, error) {
		proc := compiler.GetProcess()
		if proc == nil || parent == nil || proc == parent {
			return nil, moerr.NewInternalError(r.ctx, "prepared View binding requires an isolated process")
		}
		params := parent.GetPrepareParams()
		if params != nil {
			n := params.Length()
			isBin := make([]bool, n)
			for i := range n {
				isBin[i] = parent.GetPrepareParamIsBin(i)
			}
			proc.SetPrepareParamsWithIsBin(params, isBin)
			defer proc.SetPrepareParams(nil)
		}
		var buildErr error
		bound, buildErr = BuildPreparedExecutionPlan(compiler, stmt, bindings, values)
		if buildErr != nil {
			return nil, buildErr
		}
		return bound.Plan, nil
	})
	if err != nil {
		return nil, err
	}
	return bound, nil
}

// BuildPlan is the opt-in SELECT/CTAS/PREPARE consumer of the read-only View binding
// contract. It binds a real executable subtree, never a description memo scan.
// The caller owns stmt and the returned plan, and must perform the usual final
// statement/plan execution authorization before executing it. Binding.Authorize
// checks each root name before lookup; it does not replace View security chains.
// Neither the plan nor its provenance retains this request or its compiler.
// Existing SQL entry points do not select this mode automatically.
func (r *ViewSchemaRequest) BuildPlan(stmt tree.Statement, isPrepare bool) (*Plan, error) {
	return r.BuildPlanWithInput(stmt, isPrepare, nil)
}

// BuildPlanWithInput is like BuildPlan but forwards optimizer scheduling input
// while keeping admission, authorization, dependency capture, and request
// ownership identical across SELECT, DML, DDL, EXPLAIN, PREPARE, and CTAS.
func (r *ViewSchemaRequest) BuildPlanWithInput(stmt tree.Statement, isPrepare bool, planningInput *PlanningInput) (*Plan, error) {
	return r.buildPlan(stmt, isPrepare, func(compiler CompilerContext) (*Plan, error) {
		return BuildPlan(compiler, stmt, isPrepare, planningInput)
	})
}

func validateViewSchemaStatementSupported(ctx context.Context, stmt tree.Statement) error {
	switch s := stmt.(type) {
	case *tree.Select, *tree.ParenSelect, *tree.ValuesStatement:
	case *tree.Insert, *tree.MultiInsert, *tree.Replace, *tree.Update, *tree.Delete, *tree.Merge:
	case *tree.SetVar:
	case *tree.CreateView, *tree.AlterView:
	case *tree.ShowColumns, *tree.ShowTables, *tree.ShowTableValues, *tree.ShowDatabases,
		*tree.ShowSequences, *tree.ShowIndex, *tree.ShowIndexIgnored, *tree.ShowIndexStatus,
		*tree.ShowTableStatus, *tree.ShowTableNumber, *tree.ShowColumnNumber,
		*tree.ShowSnapShots, *tree.ShowTarget, *tree.ShowFunctionOrProcedureStatus,
		*tree.ShowPitr, *tree.ShowStatus, *tree.ShowVariables, *tree.ShowCollation, *tree.ShowLocks:
	case *tree.ExplainStmt, *tree.ExplainAnalyze, *tree.ExplainPhyPlan:
	case *tree.PrepareStmt:
	case *tree.PrepareString:
		if len(s.Sql) > viewSchemaInputLimit {
			return ErrViewSchemaLimit
		}
	case *tree.CreateTable:
		if !s.IsAsSelect || s.AsSource == nil {
			return moerr.NewNotSupported(ctx, "view schema planning requires SELECT or CTAS")
		}
	default:
		return moerr.NewNotSupported(ctx, "view schema planning requires SELECT or CTAS")
	}
	return nil
}

// buildPlan keeps admission, authorization, dependency capture and lifetime in
// one owner even when an integration validation uses the prepared binder.
func (r *ViewSchemaRequest) buildPlan(stmt tree.Statement, isPrepare bool, build func(CompilerContext) (*Plan, error)) (result *Plan, err error) {
	select {
	case <-r.ctx.Done():
		return nil, r.cause(nil)
	case <-r.gate:
	default:
		return nil, ErrViewSchemaBusy
	}
	completed := false
	defer func() {
		if !completed {
			r.clearMemo()
		}
		r.gate <- struct{}{}
	}()
	if err := validateViewSchemaStatementSupported(r.ctx, stmt); err != nil {
		return nil, err
	}
	if err = r.open(); err != nil {
		return nil, err
	}
	if r.roots == viewSchemaWorkLimit {
		return nil, ErrViewSchemaLimit
	}
	r.roots++
	state := newViewSchemaDerivation(r)
	defer state.close()
	state.planning = true
	previousSnapshot := state.compiler.GetSnapshot()
	defer state.compiler.SetSnapshot(previousSnapshot)
	// Inherited publication state belongs to a previous root, not to this
	// statement's namespace. bindView establishes/restores each publisher domain.
	previousSub := state.compiler.GetQueryingSubscription()
	state.compiler.SetQueryingSubscription(nil)
	defer state.compiler.SetQueryingSubscription(previousSub)
	result, err = build(state.compiler)
	if state.rootAuthorizationErr != nil {
		return nil, r.cause(state.rootAuthorizationErr)
	}
	if err != nil {
		return nil, r.cause(err)
	}
	if err = r.check(); err != nil {
		return nil, err
	}
	inner := result
	if prepared := result.GetDcl().GetPrepare(); prepared != nil {
		inner = prepared.Plan
	}
	query := inner.GetQuery()
	if query == nil && inner.GetDdl() != nil {
		query = inner.GetDdl().GetQuery()
	}
	if query != nil {
		query.CatalogDependencies = appendPrepareSchemas(query.CatalogDependencies, state.planDependencies...)
	}
	result.IsPrepare = isPrepare
	completed = true
	return result, nil
}
