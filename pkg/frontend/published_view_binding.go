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

package frontend

import (
	"context"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
)

// publishedViewAttempt lives only in the foreground computation wrapper. It
// pairs this exact plan and its completed binding checks with the original D.
type publishedViewAttempt struct {
	bound      *plan.PublishedViewBindingPlan
	txnID      []byte
	snapshot   timestamp.Timestamp
	authorized bool
}

func publishedViewSelectEntry(execCtx *ExecCtx, ses FeSession, stmt tree.Statement) (*TxnCompilerContext, *tree.Select) {
	selectStmt, ok := stmt.(*tree.Select)
	if !ok || !execCtx.clientSQLRequest || execCtx.inMigration || execCtx.analyzeDerived || execCtx.input == nil || execCtx.input.isInternalInput || execCtx.input.internalSQLSource || execCtx.input.isSetExpression {
		return nil, nil
	}
	writes, deferred := parsedSelectEffects(selectStmt)
	if writes || deferred || selectStmt.SelectLockInfo != nil {
		return nil, nil
	}
	owner, ok := ses.(*Session)
	if !ok || owner.GetTenantInfo() == nil || owner.IsBackgroundSession() || owner.IsDerivedStmt() || owner.GetIsInternal() || statementAuthorizationContext(owner) != execCtx {
		return nil, nil
	}
	tcc := owner.GetTxnCompileCtx()
	if tcc == nil || tcc.execCtx != execCtx || execCtx.showMetadataRead != nil || plan.IsSnapshotValid(tcc.GetSnapshot()) {
		return nil, nil
	}
	txn := execCtx.proc.GetTxnOperator()
	if txn == nil || txn.SnapshotTS().IsEmpty() || txn.IsSnapOp() {
		return nil, nil
	}
	return tcc, selectStmt
}

func buildForegroundPublishedView(tcc *TxnCompilerContext, stmt *tree.Select, prepare bool) (_ *plan.Plan, _ *publishedViewAttempt, _ bool, err error) {
	finishBuild := beginStatementPlanBuild(tcc, tcc.GetSession())
	defer func() { finishBuild(err) }()

	txn := tcc.execCtx.proc.GetTxnOperator()
	txnID, snapshot := slices.Clone(txn.Txn().ID), txn.SnapshotTS()
	bound, manifestChanged, err := tcc.buildPublishedViewSelect(stmt, prepare)
	if err != nil {
		return nil, nil, false, err
	}
	if len(bound.Requirements) == 0 {
		return bound.Plan, nil, manifestChanged, nil
	}
	if !compile.IsReadOnlySelectPlan(bound.Plan) || txn != tcc.execCtx.proc.GetTxnOperator() ||
		!slices.Equal(txnID, txn.Txn().ID) || !snapshot.Equal(txn.SnapshotTS()) {
		return nil, nil, false, publishedViewDenied(tcc.GetContext())
	}
	return bound.Plan, &publishedViewAttempt{bound: bound, txnID: txnID, snapshot: snapshot}, manifestChanged, nil
}

// tryBuildPublishedViewPrepare keeps the pair out of PrepareStmt. Its caller
// either validates PREPARE metadata or hands this execution's pair to Compile.
func tryBuildPublishedViewPrepare(execCtx *ExecCtx, ses FeSession, stmt tree.Statement) (*plan.Plan, *publishedViewAttempt, bool, error) {
	prepare, ok := stmt.(*tree.PrepareStmt)
	if !ok {
		return nil, nil, false, nil
	}
	tcc, selectStmt := publishedViewSelectEntry(execCtx, ses, prepare.Stmt)
	if tcc == nil {
		return nil, nil, false, nil
	}
	accountID, err := defines.GetAccountId(execCtx.reqCtx)
	if err != nil {
		return nil, nil, false, err
	}
	ses.SetAccountId(accountID)
	var attempt *publishedViewAttempt
	var manifestChanged bool
	p, err := plan.BuildPublishedViewPrepare(tcc, string(prepare.Name), selectStmt, prepare.Parameters, func(candidate *tree.Select) (*plan.PublishedViewBindingPlan, error) {
		var selectPlan *plan.Plan
		var bindErr error
		selectPlan, attempt, manifestChanged, bindErr = buildForegroundPublishedView(tcc, candidate, true)
		if bindErr != nil {
			return nil, bindErr
		}
		if attempt != nil {
			return attempt.bound, nil
		}
		return &plan.PublishedViewBindingPlan{Plan: selectPlan}, nil
	})
	if err != nil {
		return nil, nil, false, err
	}
	return p, attempt, manifestChanged, nil
}

// The private occurrence checks ran in binding, synchronously on the same A.
// Ordinary outside references and named table dependencies must still pass.
func (a *publishedViewAttempt) authorize(ctx context.Context, ses *Session, stmt tree.Statement, p *plan.Plan) (statistic.StatsArray, error) {
	a.authorized = false
	if a.bound.Plan != p {
		return statistic.StatsArray{}, publishedViewDenied(ctx)
	}
	admission := determinePrivilegeSetOfStatement(stmt)
	requirement := derivePlanAuthorizationWithPublishedViews(ses, stmt, p, admission, a.bound.Requirements)
	ok, stats, err := evaluatePlanAuthorization(ctx, ses, &requirement)
	if err == nil && !ok {
		err = publishedViewDenied(ctx)
	}
	a.authorized = err == nil
	return stats, err
}

func (a *publishedViewAttempt) authorizePrepared(ctx context.Context, owner *Session, stmt tree.Statement, p *plan.Plan) (statistic.StatsArray, error) {
	stats, err := authenticateStatementRequirement(ctx, owner, stmt, nil)
	if err != nil {
		return stats, err
	}
	delta, err := a.authorize(ctx, owner, stmt, p)
	stats.Add(&delta)
	return stats, err
}

// A newly installed protected handle has already passed prepared admission
// and paired plan authorization in createPrepareStmtInSession. This is only
// for the PREPARE response; EXECUTE must never consult it as a grant.
func authenticateNewPreparedStatement(ctx context.Context, owner *Session, p *PrepareStmt) error {
	if p.rebindPublishedView {
		return nil
	}
	_, err := authenticatePreparedStatement(ctx, owner, p.PrepareStmt, p.PreparePlan.GetDcl().GetPrepare().GetPlan(), p)
	return err
}

func (cwft *TxnComputationWrapper) authenticateSelectedPrepared(execCtx *ExecCtx, owner *Session, stmt tree.Statement, p *plan.Plan) (statistic.StatsArray, error) {
	if cwft.publishedView != nil {
		return cwft.publishedView.authorizePrepared(execCtx.reqCtx, owner, stmt, p)
	}
	return authenticatePreparedStatement(execCtx.reqCtx, owner, stmt, p, execCtx.prepareStmt)
}

// Binding only. No authorization results enter the plan.
func (tcc *TxnCompilerContext) buildPublishedViewSelect(stmt *tree.Select, prepare bool) (*plan.PublishedViewBindingPlan, bool, error) {
	if tcc.execCtx == nil {
		return nil, false, publishedViewDenied(context.Background())
	}
	ctx := tcc.GetContext()
	ses, ok := tcc.GetSession().(*Session)
	if !ok || ses.IsBackgroundSession() || tcc.execCtx.showMetadataRead != nil || statementAuthorizationContext(ses) != tcc.execCtx {
		return nil, false, publishedViewDenied(ctx)
	}
	var manifestChanged bool
	bound, err := plan.BuildPublishedViewSelect(tcc, stmt, prepare, tcc.publishedViewBindingEntry(ctx, ses, false, &manifestChanged))
	return bound, manifestChanged, err
}

// PublishedViewExplainBinding admits the actual SELECT, including when the
// statement owned by the frontend is PREPARE.
func (tcc *TxnCompilerContext) PublishedViewExplainBinding(stmt *tree.Select) plan.PublishedViewBindingEntry {
	if tcc.execCtx == nil || tcc.execCtx.proc == nil {
		return nil
	}
	ses, ok := tcc.GetSession().(*Session)
	if !ok {
		return nil
	}
	if owner, _ := publishedViewSelectEntry(tcc.execCtx, ses, stmt); owner != tcc {
		return nil
	}
	return tcc.publishedViewBindingEntry(tcc.GetContext(), ses, true, nil)
}

func (tcc *TxnCompilerContext) publishedViewBindingEntry(ctx context.Context, ses *Session, explain bool, manifestChanged *bool) plan.PublishedViewBindingEntry {
	return func(alias, name string, meta *pb.SubscriptionMeta, ref *pb.ObjectRef, def *pb.TableDef, bind func(plan.PublishedViewBindingMapping, plan.PublishedViewBindingAccess) error) error {
		if meta.Tables == "" || strings.EqualFold(meta.Tables, pubsub.TableAll) || !pubsub.InSubMetaTables(meta, name) {
			return nil
		}
		source, err := tcc.capturePublishedViewSource(ctx, alias, name, ref, def)
		if err != nil {
			return err
		}
		m := source.mapping
		if !m.matchesSubscription(meta) {
			return publishedViewDenied(ctx)
		}
		// A verified branch database retains legacy, allowlisted resolution.
		// It never grants access to an unlisted definition dependency.
		if m.databaseKind == catalog.SystemDBTypeDataBranch {
			return nil
		}
		changed, err := bindPublishedViewOnAuthorization(ctx, func(use func(*publishedViewAuth, *publishedViewAuthEdge) error) error {
			return withPublishedViewAuthorization(ctx, ses, source, func(auth *publishedViewAuth, root *publishedViewAuthEdge) error {
				auth.explain = explain
				return use(auth, root)
			})
		}, bind)
		if manifestChanged != nil {
			*manifestChanged = *manifestChanged || changed
		}
		return err
	}
}

func bindPublishedViewOnAuthorization(ctx context.Context, authorize func(func(*publishedViewAuth, *publishedViewAuthEdge) error) error, bind func(plan.PublishedViewBindingMapping, plan.PublishedViewBindingAccess) error) (bool, error) {
	var manifestChanged bool
	err := authorize(func(auth *publishedViewAuth, root *publishedViewAuthEdge) error {
		if root == nil { // ordinary binding after checking the unchanged manifest
			return nil
		}
		m := auth.source.mapping
		mapping := plan.PublishedViewBindingMapping{Subscriber: m.subscriber, AliasID: m.aliasID, Publication: m.publication}
		access := publishedViewBindingAccess(auth, root)
		manifestChanged = auth.manifestChanged
		if manifestChanged {
			// Reenter the fixed statement snapshot for the sibling batch;
			// do not keep the first reader or its grants past this callback.
			access.CheckPublicSiblings = func(relations []plan.PublishedViewBoundRelation) error {
				return authorize(func(current *publishedViewAuth, _ *publishedViewAuthEdge) error {
					if !current.manifestChanged {
						return publishedViewDenied(ctx)
					}
					for _, relation := range relations {
						if err := current.checkPublicDependency(ctx, relation); err != nil {
							return err
						}
					}
					return nil
				})
			}
		}
		return bind(mapping, access)
	})
	return manifestChanged, err
}

func publishedViewBindingAccess(auth *publishedViewAuth, edge *publishedViewAuthEdge) plan.PublishedViewBindingAccess {
	access := publishedViewSourceBindingAccess(auth, edge)
	if auth.manifestChanged {
		if auth.currentAll || defines.IsTempTableName(strings.ToLower(edge.object.name)) {
			access = plan.PublishedViewBindingAccess{}
		}
		access.CheckPublicDependency = auth.checkPublicDependency
	}
	return access
}

func publishedViewSourceBindingAccess(auth *publishedViewAuth, edge *publishedViewAuthEdge) plan.PublishedViewBindingAccess {
	access := plan.PublishedViewBindingAccess{
		Named: auth.named,
		Resolve: func(ctx context.Context, name string) (*pb.ObjectRef, *pb.TableDef, plan.PublishedViewBindingAccess, bool, error) {
			ref, def, child, named, err := auth.resolveDependency(ctx, edge, name)
			var next plan.PublishedViewBindingAccess
			if err == nil && child != nil && child.object.definition != "" {
				next = publishedViewSourceBindingAccess(auth, child)
			}
			return ref, def, next, named, err
		},
	}
	if auth.manifestChanged {
		access.ClassifySource = auth.classifySource
		access.StagePublicSource = func(ctx context.Context, name string, ref *pb.ObjectRef, def *pb.TableDef) (plan.PublishedViewBindingAccess, error) {
			child, err := auth.stagePublicSource(ctx, edge, name, ref, def)
			if err != nil || child.object.definition == "" {
				return plan.PublishedViewBindingAccess{}, err
			}
			return publishedViewSourceBindingAccess(auth, child), nil
		}
	}
	return access
}
