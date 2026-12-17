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

package plan

import (
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// A view referenced more than once in a statement is expanded at each
// reference, like a CTE. A CTE's expansions are recorded as occurrences of
// one CTERef, and reuseMultiReferenceCTEs may compute them once and read the
// result at each reference. A view's expansions are recorded the same way,
// under a CTERef kept per view, so the same rule decides whether they share
// one producer (TPC-H Q15 written with CREATE VIEW, #30842).
//
// Two expansions belong to one CTERef only when everything that shapes the
// bound subtree is the same: the view and its snapshot (the dependency key),
// the name case rule, and what the outer query passes to the view's binding
// context. Expansions that bind differently (published views, subscription
// metadata, schema derivation) are not recorded.

// viewReuseKey returns the key of a view expansion bound from ctx, or "" when
// the expansion is not recorded for reuse.
func (builder *QueryBuilder) viewReuseKey(
	ctx *BindContext,
	obj *ObjectRef,
	metadataSubscription *SubscriptionMetadata,
	dependencyKey string,
	lower int64,
) string {
	if obj.PubInfo != nil || metadataSubscription != nil ||
		builder.compCtx.GetQueryingSubscription() != nil ||
		builder.GetContext().Value(viewSchemaContextKey{}) != nil {
		return ""
	}
	var key strings.Builder
	fmt.Fprintf(&key, "%s|%d|%p|%t|", dependencyKey, lower, ctx.remapOption, ctx.publishedViewInPublisherCatalog)
	if req := ctx.ctasExecutionProtocolRequirement; req != nil {
		fmt.Fprintf(&key, "%d", *req)
	}
	// The path of views this one is reached through is part of the plan's
	// authorization record, so references through different paths stay apart.
	for _, step := range ctx.viewPath {
		stepKey, err := FormatViewDependencyKey(step.DatabaseName, step.ViewName, step.Snapshot)
		if err != nil {
			return ""
		}
		fmt.Fprintf(&key, "|%s/%s", stepKey, step.SubscriptionName)
	}
	return key.String()
}

// recordViewOccurrence records the expansion rooted at nodeID, bound in
// viewCtx, as an occurrence of the view's CTERef.
func (builder *QueryBuilder) recordViewOccurrence(key, table string, nodeID int32, viewCtx *BindContext) {
	ref := builder.viewRefs[key]
	if ref == nil {
		if builder.viewRefs == nil {
			builder.viewRefs = make(map[string]*CTERef)
		}
		ref = &CTERef{ast: &tree.CTE{Name: &tree.AliasClause{Alias: tree.Identifier(table)}}}
		builder.viewRefs[key] = ref
		builder.cteRefs = append(builder.cteRefs, ref)
	}
	project := builder.qry.Nodes[nodeID].ProjectList
	types := make([]Type, len(project))
	for i, expr := range project {
		types[i] = expr.Typ
	}
	ref.occurrences = append(ref.occurrences, cteOccurrence{
		rootID:            nodeID,
		rootTag:           viewCtx.rootTag(),
		ctx:               viewCtx,
		headings:          append([]string(nil), viewCtx.headings...),
		headingProvenance: cloneHeadingProvenances(viewCtx.headingProvenance),
		types:             types,
		isCorrelated:      viewCtx.isCorrelated,
	})
}
