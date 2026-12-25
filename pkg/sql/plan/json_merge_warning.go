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

package plan

import (
	"context"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

const JSONMergeDeprecatedWarning = "'JSON_MERGE' is deprecated and will be removed in a future release. Please use JSON_MERGE_PRESERVE/JSON_MERGE_PATCH instead"

// JSONMergeWarningSink is intentionally smaller than process.Session. The
// planner only needs the optional diagnostic append operation and must remain
// usable by tests and compiler contexts that do not have a frontend session.
type JSONMergeWarningSink interface {
	AppendWarningDiagnostic(code uint16, msg string)
}

// JSONMergeWarningOrigin identifies why a statement is being bound. A plan
// rebuilt internally for EXECUTE and a persisted view expansion must not
// replay the warning emitted for the user's original PREPARE/statement.
type JSONMergeWarningOrigin uint8

const (
	JSONMergeWarningUser JSONMergeWarningOrigin = iota
	JSONMergeWarningInternalReprepare
	JSONMergeWarningStoredView
)

type jsonMergeWarningContextKey struct{}

type jsonMergeWarningContext struct {
	sink   JSONMergeWarningSink
	origin JSONMergeWarningOrigin
	seen   map[*tree.FuncExpr]struct{}
	// cloneOrigin maps any cloned *tree.FuncExpr back to the original
	// syntactic *tree.FuncExpr it was cloned from (transitively flattened).
	cloneOrigin map[*tree.FuncExpr]*tree.FuncExpr
}

// WithJSONMergeWarningContext installs the diagnostic sink and starts a new
// syntactic-call-site set for one top-level plan build.
func WithJSONMergeWarningContext(
	ctx context.Context,
	sink JSONMergeWarningSink,
	origin JSONMergeWarningOrigin,
) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, jsonMergeWarningContextKey{}, &jsonMergeWarningContext{
		sink:        sink,
		origin:      origin,
		seen:        make(map[*tree.FuncExpr]struct{}),
		cloneOrigin: make(map[*tree.FuncExpr]*tree.FuncExpr),
	})
}

// AttachJSONMergeWarningContext reuses the warning lifecycle already attached
// to ctx. Planning a single user statement can bind the same AST more than
// once (for example CTAS metadata/privilege planning or a definition retry),
// so replacing the seen set at every build-plan entry would duplicate the
// diagnostic. A caller that starts a new user statement must use
// WithJSONMergeWarningContext instead.
func AttachJSONMergeWarningContext(
	ctx context.Context,
	sink JSONMergeWarningSink,
	origin JSONMergeWarningOrigin,
) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	current, _ := ctx.Value(jsonMergeWarningContextKey{}).(*jsonMergeWarningContext)
	if current == nil {
		return WithJSONMergeWarningContext(ctx, sink, origin)
	}
	copied := *current
	if sink != nil {
		copied.sink = sink
	}
	copied.origin = origin
	return context.WithValue(ctx, jsonMergeWarningContextKey{}, &copied)
}

// WithJSONMergeWarningOrigin changes only the lifecycle origin, preserving the
// sink and syntactic-call-site state already attached to the planning context.
func WithJSONMergeWarningOrigin(ctx context.Context, origin JSONMergeWarningOrigin) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	current, _ := ctx.Value(jsonMergeWarningContextKey{}).(*jsonMergeWarningContext)
	if current == nil {
		return WithJSONMergeWarningContext(ctx, nil, origin)
	}
	copied := *current
	copied.origin = origin
	return context.WithValue(ctx, jsonMergeWarningContextKey{}, &copied)
}

// JSONMergeWarningOriginFromContext returns the explicitly selected planning
// origin, if a frontend caller installed one.
func JSONMergeWarningOriginFromContext(ctx context.Context) (JSONMergeWarningOrigin, bool) {
	if ctx == nil {
		return JSONMergeWarningUser, false
	}
	current, ok := ctx.Value(jsonMergeWarningContextKey{}).(*jsonMergeWarningContext)
	if !ok || current == nil {
		return JSONMergeWarningUser, false
	}
	return current.origin, true
}

func canonicalJSONMergeSite(current *jsonMergeWarningContext, expr *tree.FuncExpr) *tree.FuncExpr {
	if current == nil || expr == nil || current.cloneOrigin == nil {
		return expr
	}
	if root, ok := current.cloneOrigin[expr]; ok && root != nil {
		return root
	}
	return expr
}

// recordJSONMergeClone records that dst was cloned from src during AST
// expansion or rewriting (for example inline/named WINDOW expansion, ROLLUP
// ordering, or prepared retry) so all clones attribute back to the single
// original syntactic *tree.FuncExpr call site.
func recordJSONMergeClone(ctx context.Context, src, dst *tree.FuncExpr) {
	if ctx == nil || src == nil || dst == nil || src == dst {
		return
	}
	if !strings.EqualFold(jsonMergeFuncAstName(src), "json_merge") {
		return
	}
	current, ok := ctx.Value(jsonMergeWarningContextKey{}).(*jsonMergeWarningContext)
	if !ok || current == nil {
		return
	}
	if current.cloneOrigin == nil {
		current.cloneOrigin = make(map[*tree.FuncExpr]*tree.FuncExpr)
	}
	current.cloneOrigin[dst] = canonicalJSONMergeSite(current, src)
}

func appendJSONMergeWarning(ctx context.Context, expr *tree.FuncExpr) {
	if ctx == nil || expr == nil {
		return
	}
	current, ok := ctx.Value(jsonMergeWarningContextKey{}).(*jsonMergeWarningContext)
	if !ok || current == nil || current.origin != JSONMergeWarningUser || current.sink == nil {
		return
	}
	if current.seen == nil {
		current.seen = make(map[*tree.FuncExpr]struct{})
	}
	site := canonicalJSONMergeSite(current, expr)
	if _, exists := current.seen[site]; exists {
		return
	}
	current.seen[site] = struct{}{}
	current.sink.AppendWarningDiagnostic(moerr.ER_WARN_DEPRECATED_SYNTAX, JSONMergeDeprecatedWarning)
}

func jsonMergeFuncAstName(fn *tree.FuncExpr) string {
	if fn == nil {
		return ""
	}
	if ref, ok := fn.Func.FunctionReference.(*tree.UnresolvedName); ok {
		return ref.ColName()
	}
	return ""
}

// appendJSONMergeWarningsInExpr records warnings for syntactic JSON_MERGE call
// sites inside an expression satisfied by semantic AST-key reuse (such as
// GROUP BY, HAVING, aggregate, window, sample, or ORDER BY reuse) without
// descending through baseBinder.bindFuncExpr. Because warnings are deduplicated
// by *tree.FuncExpr pointer, alias and ordinal references that reuse the
// original SELECT AST node do not duplicate warnings, while independently
// written call sites warn once each.
func appendJSONMergeWarningsInExpr(ctx context.Context, astExpr tree.Expr) {
	if ctx == nil || astExpr == nil {
		return
	}
	current, ok := ctx.Value(jsonMergeWarningContextKey{}).(*jsonMergeWarningContext)
	if !ok || current == nil || current.origin != JSONMergeWarningUser || current.sink == nil {
		return
	}
	walkGroupingSetOrderByExpr(astExpr, func(node tree.Expr) bool {
		fn, ok := node.(*tree.FuncExpr)
		if !ok || fn.WindowSpec != nil {
			return true
		}
		if strings.EqualFold(jsonMergeFuncAstName(fn), "json_merge") {
			appendJSONMergeWarning(ctx, fn)
		}
		return true
	})
}
