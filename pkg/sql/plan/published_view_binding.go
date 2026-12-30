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
	"errors"
	"maps"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// PublishedViewBindingEntry may call bind once, synchronously, after checking
// the public entry. Not calling bind leaves this occurrence on the public path.
// Neither resolver closures nor authorization results are returned in a plan.
type PublishedViewBindingEntry func(alias, name string, meta *SubscriptionMeta, ref *ObjectRef, def *TableDef, bind func(PublishedViewBindingMapping, PublishedViewBindingAccess) error) error

type PublishedViewBindingMapping struct {
	Subscriber  uint32
	AliasID     uint64
	Publication string
}

// ErrPublishedViewPublicOnly identifies a checked, explicitly published
// relation outside the private subset. The draft cannot use it; only the
// original public binder may proceed if no private edge has been requested.
var ErrPublishedViewPublicOnly error = moerr.NewInternalErrorNoCtx("relation is eligible for public binding only")

type PublishedViewBindingAccess struct {
	Named   func(string) bool
	Resolve func(context.Context, string) (*ObjectRef, *TableDef, PublishedViewBindingAccess, bool, error)
	// On a changed manifest, ClassifySource reports the D membership and
	// whether A agrees. StagePublicSource receives only same-source double
	// public candidates; it never sees ordinary fallback's actual bindings.
	ClassifySource    func(string) (named, stable bool)
	StagePublicSource func(context.Context, string, *ObjectRef, *TableDef) (PublishedViewBindingAccess, error)
	// Checks the ordinary fallback's actual bindings in the same callback.
	CheckPublicDependency func(context.Context, PublishedViewBoundRelation) error
	// Checks ordinary occurrences elsewhere in the statement for this alias
	// on the same authorization snapshot. Called after binding, if needed.
	CheckPublicSiblings func([]PublishedViewBoundRelation) error
}

// PublishedViewBoundRelation holds facts from the ordinary resolver, not a
// permission grant. These facts are statement-local and never enter the plan.
type PublishedViewBoundRelation struct {
	Schema, Name string
	Meta         *SubscriptionMeta
	Snapshot     *Snapshot
	Ref          *ObjectRef
	Def          *TableDef
	Local        bool // positively identified by ordinary relation resolution
}

type publishedViewRelationResolver interface {
	ResolvePublishedViewRelation(string, string, *Snapshot) (*ObjectRef, *TableDef, bool, error)
}

// PublishedViewBindingRequirement records D facts at one occurrence, not a
// grant. IDs and Parent are slice indexes; -1 denotes a public entry. Node is
// the original table scan, or -1 for views. Step and Consumer describe an
// output boundary when present, not a promise that the branch remains live.
type PublishedViewBindingRequirement struct {
	Parent, Node, Step, Consumer   int32
	Mapping                        PublishedViewBindingMapping
	Publisher                      uint32
	Alias, Database, Name          string
	DatabaseID, TableID, LogicalID uint64
	Version                        uint32
	Kind, Definition               string
	Named                          bool
	Output                         []Type // visible producer slots, before optimizer remapping
}

// PublishedViewBindingPlan must be handed off as a pair. The normal BuildPlan
// API cannot opt in. This API does not authorize compilation or execution.
type PublishedViewBindingPlan struct {
	Plan         *Plan
	Requirements []PublishedViewBindingRequirement
}

type publishedViewBuild struct {
	entry                 PublishedViewBindingEntry
	requirements          []PublishedViewBindingRequirement
	checkPublicDependency func(context.Context, PublishedViewBoundRelation) error
	ordinary              map[string][]PublishedViewBoundRelation
	manifestChecks        map[string]func([]PublishedViewBoundRelation) error
}

func (b *publishedViewBuild) recordOrdinary(rel PublishedViewBoundRelation) {
	if b == nil || b.checkPublicDependency != nil {
		return
	}
	if b.ordinary == nil {
		b.ordinary = make(map[string][]PublishedViewBoundRelation)
	}
	b.ordinary[rel.Schema] = append(b.ordinary[rel.Schema], rel)
}

func (b *publishedViewBuild) checkSiblings() error {
	// A table can bind before or after the root that detects the manifest change.
	for alias, check := range b.manifestChecks {
		if siblings := b.ordinary[alias]; len(siblings) != 0 {
			if err := check(siblings); err != nil {
				return err
			}
		}
	}
	return nil
}

// A private lookup is irreversible for this root, not for its siblings.
type publishedViewRoot struct {
	requestedPrivate  bool
	failedSourceCheck bool
}

type publishedViewScope struct {
	access     PublishedViewBindingAccess
	root       *publishedViewRoot
	occurrence int32
	depth      int
}

// BuildPublishedViewSelect is the explicit binding-only entry for an already
// identified foreground SELECT. Do not use for internal rewrite/DDL/DML SQL.
func BuildPublishedViewSelect(ctx CompilerContext, stmt *tree.Select, prepare bool, entry PublishedViewBindingEntry) (*PublishedViewBindingPlan, error) {
	bound, err := bindPublishedViewSelect(ctx, stmt, prepare, entry)
	if err != nil {
		return nil, err
	}
	if len(bound.Requirements) == 0 {
		// Finish with the ordinary optimizer without binding a second time.
		opt := NewBaseOptimizer(ctx)
		if prepare {
			opt = NewPrepareOptimizer(ctx)
		}
		opt.qry = bound.Plan.GetQuery()
		q, err := opt.optimize()
		if err != nil {
			return nil, err
		}
		bound.Plan = &Plan{Plan: &pb.Plan_Query{Query: q}}
	}
	return bound, nil
}

func bindPublishedViewSelect(ctx CompilerContext, stmt *tree.Select, prepare bool, entry PublishedViewBindingEntry) (*PublishedViewBindingPlan, error) {
	if stmt == nil || entry == nil || IsSnapshotValid(ctx.GetSnapshot()) || stmt.IsPerform || stmt.Ep != nil || stmt.HasLockingRead || stmt.SelectLockInfo != nil || stmt.HasExecutionEffectCall {
		return nil, publishedViewBindingUnsupported(ctx.GetContext())
	}
	state := &publishedViewBuild{entry: entry}
	p, err := buildSelectWithMetadata(pb.Query_SELECT, ctx, stmt, prepare, false, true, true, nil, state, nil)
	if err != nil {
		return nil, err
	}
	if err = ctx.GetContext().Err(); err != nil {
		return nil, err
	}
	if err = state.checkSiblings(); err != nil {
		return nil, err
	}
	return &PublishedViewBindingPlan{Plan: p, Requirements: state.requirements}, nil
}

func publishedViewBindingUnsupported(ctx context.Context) error {
	return moerr.NewNotSupported(ctx, "published view definition or source is not supported")
}

func (builder *QueryBuilder) addPublishedViewOccurrence(parent int32, mapping PublishedViewBindingMapping, ref *ObjectRef, def *TableDef, named bool) int32 {
	reqs := &builder.publishedViews.requirements
	id := int32(len(*reqs))
	*reqs = append(*reqs, PublishedViewBindingRequirement{
		Parent: parent, Node: -1, Step: -1, Consumer: -1, Mapping: mapping, Publisher: uint32(ref.PubInfo.TenantId),
		Alias: ref.SubscriptionName, Database: def.DbName, Name: def.Name, DatabaseID: def.DbId,
		TableID: def.TblId, LogicalID: def.LogicalId, Version: def.Version, Kind: def.TableType,
		Definition: def.GetViewSql().GetView(), Named: named,
	})
	return id
}

func publishedViewBindingIdentity(ref *ObjectRef, def *TableDef, alias, db, name string) bool {
	return ref != nil && ref.PubInfo != nil && ref.Snapshot == nil && def != nil &&
		!def.IsTemporary && !def.Hidden && !def.IsDynamic && def.TblFunc == nil &&
		def.DbId != 0 && def.TblId != 0 && def.LogicalId != 0 &&
		def.Name == name && def.DbName == db && ref.SchemaName == db && ref.ObjName == name &&
		uint64(ref.Obj) == def.TblId && ref.SubscriptionName == alias &&
		(def.TableType == catalog.SystemOrdinaryRel && def.ViewSql == nil ||
			def.TableType == catalog.SystemViewRel && def.GetViewSql().GetView() != "")
}

func (builder *QueryBuilder) subscriptionMetaForBinding(schema string, snapshot *Snapshot) (*SubscriptionMeta, error) {
	if resolver, ok := builder.compCtx.(interface {
		GetPublishedViewBindingSubscriptionMeta(string, *Snapshot) (*SubscriptionMeta, error)
	}); builder.publishedViews != nil && ok {
		return resolver.GetPublishedViewBindingSubscriptionMeta(schema, snapshot)
	}
	return builder.compCtx.GetSubscriptionMeta(schema, snapshot)
}

func (builder *QueryBuilder) bindPublishedViewEntry(ctx *BindContext, meta *SubscriptionMeta, schema, name string, ref *ObjectRef, def *TableDef) (node int32, handled bool, err error) {
	if builder.publishedViews == nil || len(ctx.viewChain) != 0 || ctx.snapshot != nil || builder.isForUpdate || meta == nil || ref == nil || ref.PubInfo == nil ||
		!publishedViewBindingIdentity(ref, def, schema, ref.SchemaName, name) {
		return 0, false, nil
	}
	root := &publishedViewRoot{}
	var candidate *QueryBuilder
	var views []string
	var publicBinding bool
	entryErr := builder.publishedViews.entry(schema, name, meta, ref, def, func(mapping PublishedViewBindingMapping, access PublishedViewBindingAccess) error {
		if handled {
			return publishedViewBindingUnsupported(builder.GetContext())
		}
		handled = true
		if access.CheckPublicDependency != nil {
			if access.CheckPublicSiblings == nil || builder.publishedViews.checkPublicDependency != nil {
				return publishedViewBindingUnsupported(builder.GetContext())
			}
			if builder.publishedViews.manifestChecks == nil {
				builder.publishedViews.manifestChecks = make(map[string]func([]PublishedViewBoundRelation) error)
			}
			builder.publishedViews.manifestChecks[schema] = access.CheckPublicSiblings
		}
		if access.Resolve != nil {
			if access.Named == nil || (access.ClassifySource == nil) != (access.StagePublicSource == nil) {
				return publishedViewBindingUnsupported(builder.GetContext())
			}
			var definitionErr error
			candidate, node, views, definitionErr = builder.draftPublishedView(ctx, schema, name, ref, def, mapping, access, root)
			if root.requestedPrivate || root.failedSourceCheck {
				return definitionErr
			}
		}
		// A discarded draft is not evidence about ordinary binding. Check
		// the actual dependencies, still on the entry's authorization snapshot.
		if access.CheckPublicDependency != nil {
			publicBinding = true
			builder.publishedViews.checkPublicDependency = access.CheckPublicDependency
			defer func() { builder.publishedViews.checkPublicDependency = nil }()
			node, err = builder.bindView(ctx, def, nil, ref, schema, name)
			return err
		}
		if access.Resolve == nil {
			return publishedViewBindingUnsupported(builder.GetContext())
		}
		return nil
	})
	if err := builder.GetContext().Err(); err != nil {
		return 0, true, err
	}
	if entryErr != nil {
		return 0, true, entryErr
	}
	if publicBinding {
		return node, true, err
	}
	if !root.requestedPrivate {
		return 0, false, nil
	}
	builder.commitPublishedViewDraft(candidate)
	ctx.recordViews(views)
	return node, true, nil
}

// Bind an isolated, append-only definition with statement-wide IDs. The
// admitted definition has no outer bindings or rewrites and hence cannot
// reference the prefix of Nodes, Steps, or binding tags. Give the draft only
// its own mutable bind-time indexes; the existing slices keep the ID offsets
// without copying the prefix. The binder keeps the address of builder throughout.
func (builder *QueryBuilder) draftPublishedView(ctx *BindContext, schema, name string, ref *ObjectRef, def *TableDef, mapping PublishedViewBindingMapping, access PublishedViewBindingAccess, root *publishedViewRoot) (*QueryBuilder, int32, []string, error) {
	saved := *builder
	defer func() { *builder = saved }()
	*builder = QueryBuilder{
		qry:     &Query{StmtType: saved.qry.StmtType, Nodes: saved.qry.Nodes, Steps: saved.qry.Steps},
		compCtx: saved.compCtx, ctxByNode: saved.ctxByNode,
		publishedViews: &publishedViewBuild{requirements: saved.publishedViews.requirements},
		nextBindTag:    saved.nextBindTag, nextMsgTag: saved.nextMsgTag,
		// The stored definition cannot have parameters. Use ordinary binding
		// on its source columns, not PREPARE's AST probes through compCtx.Resolve.
		mysqlCompatible:        saved.mysqlCompatible,
		mysqlFullGroupByCompat: saved.mysqlFullGroupByCompat,
		noBackslashEscapes:     saved.noBackslashEscapes,
		skipStats:              saved.skipStats, isSkipResolveTableDef: saved.isSkipResolveTableDef,
		aggSpillMem: saved.aggSpillMem, joinSpillMem: saved.joinSpillMem, sortSpillMem: saved.sortSpillMem,
		nameByColRef: make(map[[2]int32]string), tag2Table: make(map[int32]*TableDef),
		tag2NodeID: make(map[int32]int32), preserveSinkProjection: make(map[int32]struct{}),
		mysqlSpecialStorageByDisplayNode: make(map[[2]int32]int32),
	}

	caller := &BindContext{remapOption: ctx.remapOption, directView: ctx.directView}
	id := builder.addPublishedViewOccurrence(-1, mapping, ref, def, true)
	node, err := builder.bindViewDefinition(caller, def, nil, ref, schema, name, &publishedViewScope{access: access, root: root, occurrence: id, depth: 1})
	if err != nil || !root.requestedPrivate {
		clear(builder.qry.Nodes[len(saved.qry.Nodes):])
		clear(builder.ctxByNode[len(saved.ctxByNode):])
		clear(builder.publishedViews.requirements[len(saved.publishedViews.requirements):])
		return nil, 0, nil, err
	}
	draft := *builder
	return &draft, node, caller.views, nil
}

func (builder *QueryBuilder) commitPublishedViewDraft(draft *QueryBuilder) {
	builder.qry.Nodes, builder.qry.Steps = draft.qry.Nodes, draft.qry.Steps
	builder.ctxByNode = draft.ctxByNode
	builder.publishedViews.requirements = draft.publishedViews.requirements
	builder.nextBindTag, builder.nextMsgTag = draft.nextBindTag, draft.nextMsgTag
	maps.Copy(builder.nameByColRef, draft.nameByColRef)
	maps.Copy(builder.tag2Table, draft.tag2Table)
	maps.Copy(builder.tag2NodeID, draft.tag2NodeID)
	if builder.preserveSinkProjection == nil {
		builder.preserveSinkProjection = draft.preserveSinkProjection
	} else {
		maps.Copy(builder.preserveSinkProjection, draft.preserveSinkProjection)
	}
	builder.cteRefs = append(builder.cteRefs, draft.cteRefs...)
}

func (builder *QueryBuilder) bindPublishedViewRelation(ctx *BindContext, schema, name string) (int32, error) {
	scope := ctx.publishedView
	parent := builder.publishedViews.requirements[scope.occurrence]
	if schema != parent.Database || name == "" || catalog.IsHiddenTable(strings.ToLower(name)) {
		return 0, publishedViewBindingUnsupported(builder.GetContext())
	}
	if err := builder.GetContext().Err(); err != nil {
		return 0, err
	}
	named := scope.access.Named(name)
	changed := scope.access.ClassifySource != nil
	if changed {
		var stable bool
		named, stable = scope.access.ClassifySource(name)
		if !stable {
			// This name cannot bind in the source draft. Before any private
			// request the ordinary binder still gets to bind its own target.
			if scope.root.requestedPrivate {
				return 0, publishedViewBindingUnsupported(builder.GetContext())
			}
			return 0, ErrPublishedViewPublicOnly
		}
	}
	var ref *ObjectRef
	var def *TableDef
	var childAccess PublishedViewBindingAccess
	var err error
	checkedNamed := named
	if changed && named {
		ref, def, err = builder.compCtx.Resolve(parent.Alias, name, nil)
		if err == nil {
			childAccess, err = scope.access.StagePublicSource(builder.GetContext(), name, ref, def)
		}
	} else {
		if !named {
			scope.root.requestedPrivate = true
		}
		ref, def, childAccess, checkedNamed, err = scope.access.Resolve(builder.GetContext(), name)
	}
	if err != nil {
		scope.root.failedSourceCheck = !named || !errors.Is(err, ErrPublishedViewPublicOnly)
		return 0, err
	}
	if named != checkedNamed || !publishedViewBindingIdentity(ref, def, parent.Alias, parent.Database, name) ||
		uint32(ref.PubInfo.TenantId) != parent.Publisher || def.DbId != parent.DatabaseID {
		scope.root.failedSourceCheck = true
		return 0, publishedViewBindingUnsupported(builder.GetContext())
	}
	if def.TableType == catalog.SystemViewRel {
		for id := scope.occurrence; id >= 0; id = builder.publishedViews.requirements[id].Parent {
			if builder.publishedViews.requirements[id].TableID == def.TblId {
				return 0, moerr.NewParseErrorf(builder.GetContext(), "view %s reference itself", name)
			}
		}
		if scope.depth >= 32 || childAccess.Resolve == nil || childAccess.Named == nil {
			return 0, publishedViewBindingUnsupported(builder.GetContext())
		}
		id := builder.addPublishedViewOccurrence(scope.occurrence, parent.Mapping, ref, def, named)
		return builder.bindViewDefinition(ctx, def, nil, ref, parent.Alias, name, &publishedViewScope{access: childAccess, root: scope.root, occurrence: id, depth: scope.depth + 1})
	}
	id := builder.addPublishedViewOccurrence(scope.occurrence, parent.Mapping, ref, def, named)
	// Do not let binding-time stats or index admission do an unchecked reopen.
	def.Name2ColIndex = make(map[string]int32, len(def.Cols))
	for i, col := range def.Cols {
		def.Name2ColIndex[col.Name] = int32(i)
	}
	def.OriginalName = name
	def.Indexes = nil
	node := builder.appendNode(&Node{NodeType: pb.Node_TABLE_SCAN, ObjRef: ref, TableDef: def, BindingTags: []int32{builder.genNewBindTag()}}, ctx)
	builder.publishedViews.requirements[id].Node = node
	return node, nil
}

// Use the parser's fold, not Unicode strings.ToLower. The persisted SQL has
// neither the creator's case mode nor a dependency map. In an exact-mode AST
// the spellings that could affect name resolution must therefore be fixed
// points of the parser's folding. Column names and CTE declarations already
// use a fixed fold in the grammar, irrespective of table-name mode.
func publishedViewCaseInvariant(name string) bool {
	return sqlcompat.ToLower(name) == name
}

// Positive AST admission. Do not use the general expression visitor: some
// nodes (including subqueries) do not implement its traversal contract.
type publishedViewAdmission struct {
	builder *QueryBuilder
	// Only changed-manifest drafts preflight physical references against the source.
	sourceDB        string
	defaultDatabase string
	// A separate bind context preflights names without binding columns, opening
	// sources or changing the real view context. Cache only by declaration ref.
	ctx       *BindContext
	checkedCT map[*CTERef]bool
}

func (a publishedViewAdmission) selectAllowed(stmt *tree.Select) bool {
	// Keep the shape allowlist for all declarations, including unused ones.
	if !a.walkSelect(stmt) {
		return false
	}
	if a.sourceDB == "" {
		return true
	}
	// Check source ownership only for physical names the binder reaches,
	// whether qualified or not. Unused declarations never bind their inputs.
	a.ctx = NewBindContext(nil, nil)
	a.ctx.defaultDatabase = a.defaultDatabase
	a.checkedCT = make(map[*CTERef]bool)
	return a.walkSelect(stmt)
}

func (a publishedViewAdmission) childBlock() publishedViewAdmission {
	if a.ctx != nil {
		a.ctx = NewBindContext(nil, a.ctx)
	}
	return a
}

func (a publishedViewAdmission) physicalSourceAllowed(schema, name string) bool {
	if schema != "" {
		return schema == a.sourceDB
	}
	if a.ctx.nonRecursiveCTESelfReference(name) {
		return false
	}
	ref := a.ctx.findCTE(name)
	if ref == nil {
		return a.ctx.defaultDatabase == a.sourceDB
	}
	if a.ctx.cteInBinding(name) {
		return false
	}
	if allowed, ok := a.checkedCT[ref]; ok {
		return allowed
	}
	a.checkedCT[ref] = false // In progress; do not follow a cycle.
	a.ctx = newNonRecursiveCTEContext(nil, ref, name)
	allowed := a.walkSelect(cteSelectBody(ref.ast))
	a.checkedCT[ref] = allowed
	return allowed
}

func (a publishedViewAdmission) walkSelect(stmt *tree.Select) bool {
	if stmt == nil || stmt.IsPerform || stmt.Ep != nil || stmt.HasLockingRead || stmt.SelectLockInfo != nil || stmt.RewriteOption != nil ||
		stmt.HasExecutionEffectCall || stmt.TimeWindow != nil || stmt.RankOption != nil || len(stmt.OrderBy) != 0 || stmt.Limit != nil {
		return false
	}
	if stmt.With != nil {
		if stmt.With.IsRecursive {
			return false
		}
		if a.ctx != nil {
			if err := a.builder.preprocessCte(stmt, a.ctx); err != nil {
				return false
			}
		} else {
			for _, cte := range stmt.With.CTEs {
				switch s := cte.Stmt.(type) {
				case *tree.Select:
					if !a.walkSelect(s) {
						return false
					}
				case *tree.ParenSelect:
					if !a.walkSelect(s.Select) {
						return false
					}
				default:
					return false
				}
			}
		}
	}
	switch s := stmt.Select.(type) {
	case *tree.ParenSelect:
		// bindSelect strips these parentheses in the same context. Any
		// inner WITH replaces the current table, rather than pushing a layer.
		return a.walkSelect(s.Select)
	case *tree.SelectClause:
		if s.GroupBy != nil || s.Having != nil || len(s.Windows) > 0 || s.Option&^tree.QuerySpecOptionAll != 0 || s.InternalIndexBackfillSourceID != 0 {
			return false
		}
		if s.From != nil {
			for _, from := range s.From.Tables {
				if !a.tableAllowed(from) {
					return false
				}
			}
		}
		for _, e := range s.Exprs {
			if _, star := e.Expr.(tree.UnqualifiedStar); star {
				continue
			}
			if !a.exprAllowed(e.Expr) {
				return false
			}
		}
		return s.Where == nil || a.exprAllowed(s.Where.Expr)
	}
	return false
}

func (a publishedViewAdmission) tableAllowed(from tree.TableExpr) bool {
	switch t := from.(type) {
	case *tree.TableName:
		schema, name := string(t.SchemaName), string(t.ObjectName)
		return t.AtTsExpr == nil && t.IcebergRef == nil && !t.ExplicitCatalog &&
			publishedViewCaseInvariant(schema) && publishedViewCaseInvariant(name) &&
			(a.ctx == nil || isImplicitValueSource(schema, name) || a.physicalSourceAllowed(schema, name))
	case *tree.AliasedTableExpr:
		return len(t.IndexHints) == 0 && publishedViewCaseInvariant(string(t.As.Alias)) && a.tableAllowed(t.Expr)
	case *tree.ParenTableExpr:
		return a.tableAllowed(t.Expr)
	case *tree.Select:
		return a.childBlock().walkSelect(t)
	case *tree.JoinTableExpr:
		if t.Right == nil {
			return a.tableAllowed(t.Left)
		}
		// buildJoinTable gives each operand its own context; ON is bound
		// in the original context, not in either operand's context.
		if !a.childBlock().tableAllowed(t.Left) || !a.childBlock().tableAllowed(t.Right) {
			return false
		}
		switch c := t.Cond.(type) {
		case nil, *tree.NaturalJoinCond, *tree.UsingJoinCond:
			return true
		case *tree.OnJoinCond:
			return a.exprAllowed(c.Expr)
		}
	}
	return false
}

func (a publishedViewAdmission) exprAllowed(expr tree.Expr) bool {
	switch e := expr.(type) {
	case *tree.UnresolvedName:
		for i := 1; i < e.NumParts; i++ {
			if !publishedViewCaseInvariant(e.CStrParts[i].Origin()) {
				return false
			}
		}
		return true
	case *tree.NumVal, *tree.StrVal:
		return true
	case *tree.ParenExpr:
		return a.exprAllowed(e.Expr)
	case *tree.NotExpr:
		return a.exprAllowed(e.Expr)
	case *tree.IsNullExpr:
		return a.exprAllowed(e.Expr)
	case *tree.IsNotNullExpr:
		return a.exprAllowed(e.Expr)
	case *tree.IsTrueExpr:
		return a.exprAllowed(e.Expr)
	case *tree.IsNotTrueExpr:
		return a.exprAllowed(e.Expr)
	case *tree.IsFalseExpr:
		return a.exprAllowed(e.Expr)
	case *tree.IsNotFalseExpr:
		return a.exprAllowed(e.Expr)
	case *tree.IsUnknownExpr:
		return a.exprAllowed(e.Expr)
	case *tree.IsNotUnknownExpr:
		return a.exprAllowed(e.Expr)
	case *tree.RangeCond:
		return a.exprAllowed(e.Left) && a.exprAllowed(e.From) && a.exprAllowed(e.To)
	case *tree.AndExpr:
		return a.exprAllowed(e.Left) && a.exprAllowed(e.Right)
	case *tree.OrExpr:
		return a.exprAllowed(e.Left) && a.exprAllowed(e.Right)
	case *tree.XorExpr:
		return a.exprAllowed(e.Left) && a.exprAllowed(e.Right)
	case *tree.BinaryExpr:
		return a.exprAllowed(e.Left) && a.exprAllowed(e.Right)
	case *tree.UnaryExpr:
		return a.exprAllowed(e.Expr)
	case *tree.ComparisonExpr:
		return a.exprAllowed(e.Left) && a.exprAllowed(e.Right) && (e.Escape == nil || a.exprAllowed(e.Escape))
	case *tree.Tuple:
		for _, value := range e.Exprs {
			if !a.exprAllowed(value) {
				return false
			}
		}
		return true
	case *tree.Subquery:
		s, ok := e.Select.(*tree.ParenSelect)
		return ok && a.childBlock().walkSelect(s.Select)
	}
	return false
}
