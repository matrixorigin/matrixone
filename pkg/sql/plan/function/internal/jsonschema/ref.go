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

package jsonschema

import (
	"context"
	"errors"
	"sort"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

const (
	MaxNestingDepth         = 100
	MaxExpandedWork  uint64 = 1 << 16
	MaxSchemaNodes          = 65_536
	MaxSchemaBytes          = 16 << 20
	MaxSchemaRegexes        = 1_024
)

const (
	ErrReasonExternalRef   = "only local JSON Schema $ref values \"#\" and \"#/...\" are supported"
	ErrReasonRefSyntax     = "invalid local JSON Schema $ref"
	ErrReasonRefTarget     = "local JSON Schema $ref target does not exist"
	ErrReasonRefCycle      = "cyclic local JSON Schema $ref is not allowed"
	ErrReasonDepth         = "JSON Schema/JSON document nesting depth exceeds 100"
	ErrReasonExpansion     = "JSON Schema expansion depth exceeds 100"
	ErrReasonExpansionWork = "JSON Schema reference expansion work exceeds 65536"
)

var (
	errExternalRef   error = sentinelError(ErrReasonExternalRef)
	errRefSyntax     error = sentinelError(ErrReasonRefSyntax)
	errRefTarget     error = sentinelError(ErrReasonRefTarget)
	errRefCycle      error = sentinelError(ErrReasonRefCycle)
	errDepthExceeded error = sentinelError(ErrReasonDepth)
	errExpansion     error = sentinelError(ErrReasonExpansion)
	errExpansionWork error = sentinelError(ErrReasonExpansionWork)
)

// PreflightStats exposes bounded traversal metrics for white-box tests.
type PreflightStats struct {
	NodeVisits     int
	RefOccurrences int
	EdgeVisits     int
	RefEdges       int
}

type schemaIndexNode struct {
	value                      Value
	uriPointer                 string
	containment                []string
	edges                      []string
	refEdgePositions           map[int]struct{}
	evaluationEdges            []string
	evaluationRefEdgePositions map[int]struct{}
	baseExternal               bool
}

type schemaIndex struct {
	nodes  map[string]*schemaIndexNode
	values map[string]Value
	uris   map[string]string
	refs   map[string]string // source internal pointer -> target internal pointer
	stats  PreflightStats
}

func wrapSchemaError(ctx context.Context, fnName string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if errors.Is(err, errExternalRef) {
		return moerr.NewNotSupportedf(ctx, "%s: %s", fnName, ErrReasonExternalRef)
	}
	return moerr.NewInvalidArg(ctx, fnName, err.Error())
}

// analyzeSchemaRefs performs full-tree indexing, local-$ref validation,
// effective schema reachability, cycle detection, expansion depth (<=100), and
// reachable expansion work (<=65536) directly over Value.
func analyzeSchemaRefs(ctx context.Context, root Value) (*schemaIndex, error) {
	index, err := indexSchemaValue(ctx, root)
	if err != nil {
		return nil, err
	}
	refs, err := scanSchemaStringRefs(ctx, index)
	if err != nil {
		return nil, err
	}
	index.refs = refs
	if err := scanEffectiveSchemaRefs(ctx, index, refs); err != nil {
		return nil, err
	}
	if err := validateSchemaRefGraph(ctx, index); err != nil {
		return nil, err
	}
	return index, nil
}

func isContainerKind(k Kind) bool {
	return k == KindArray || k == KindObject
}

func indexSchemaValue(ctx context.Context, root Value) (*schemaIndex, error) {
	index := &schemaIndex{
		nodes:  make(map[string]*schemaIndexNode),
		values: make(map[string]Value),
		uris:   make(map[string]string),
	}
	type pending struct {
		pointer      string
		uriPointer   string
		value        Value
		depth        int
		baseExternal bool
	}
	stack := []pending{{pointer: "#", uriPointer: "#", value: root, depth: 1}}
	for len(stack) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		last := len(stack) - 1
		item := stack[last]
		stack = stack[:last]
		if item.depth > MaxNestingDepth {
			return nil, errDepthExceeded
		}
		baseExternal := item.baseExternal
		if item.value.Kind() == KindObject {
			var err error
			baseExternal, err = schemaObjectHasExternalBase(item.value, baseExternal)
			if err != nil {
				return nil, err
			}
		}
		index.values[item.pointer] = item.value
		index.uris[item.pointer] = item.uriPointer
		if !isContainerKind(item.value.Kind()) {
			continue
		}
		index.stats.NodeVisits++
		if index.stats.NodeVisits > MaxSchemaNodes {
			return nil, errCompileBudgetExceeded
		}
		node := &schemaIndexNode{
			value:        item.value,
			uriPointer:   item.uriPointer,
			baseExternal: baseExternal,
		}
		index.nodes[item.pointer] = node

		switch item.value.Kind() {
		case KindObject:
			n := item.value.ObjectLen()
			// Object keys are already strictly sorted by Value invariant.
			node.containment = make([]string, 0, n)
			for i := 0; i < n; i++ {
				if i&63 == 0 {
					if err := ctx.Err(); err != nil {
						return nil, err
					}
				}
				key := item.value.ObjectKey(i)
				child, err := item.value.ObjectVal(i)
				if err != nil {
					return nil, err
				}
				ptr := internalPointerChild(item.pointer, key)
				uriPtr := pointerChildString(item.uriPointer, key)
				index.values[ptr] = child
				index.uris[ptr] = uriPtr
				if isContainerKind(child.Kind()) {
					node.containment = append(node.containment, ptr)
					index.stats.EdgeVisits++
				}
			}
			// Push in reverse so stack visits in deterministic ascending key order.
			for i := n - 1; i >= 0; i-- {
				key := item.value.ObjectKey(i)
				child, err := item.value.ObjectVal(i)
				if err != nil {
					return nil, err
				}
				if !isContainerKind(child.Kind()) {
					continue
				}
				ptr := internalPointerChild(item.pointer, key)
				stack = append(stack, pending{
					pointer:      ptr,
					uriPointer:   index.uris[ptr],
					value:        child,
					depth:        item.depth + 1,
					baseExternal: baseExternal,
				})
			}
		case KindArray:
			n := item.value.ArrayLen()
			node.containment = make([]string, 0, n)
			for i := 0; i < n; i++ {
				if i&63 == 0 {
					if err := ctx.Err(); err != nil {
						return nil, err
					}
				}
				child, err := item.value.ArrayElem(i)
				if err != nil {
					return nil, err
				}
				ptr := internalPointerChildIndex(item.pointer, i)
				uriPtr := pointerChildIndex(item.uriPointer, i)
				index.values[ptr] = child
				index.uris[ptr] = uriPtr
				if isContainerKind(child.Kind()) {
					node.containment = append(node.containment, ptr)
					index.stats.EdgeVisits++
				}
			}
			for i := n - 1; i >= 0; i-- {
				child, err := item.value.ArrayElem(i)
				if err != nil {
					return nil, err
				}
				if !isContainerKind(child.Kind()) {
					continue
				}
				ptr := internalPointerChildIndex(item.pointer, i)
				stack = append(stack, pending{
					pointer:      ptr,
					uriPointer:   index.uris[ptr],
					value:        child,
					depth:        item.depth + 1,
					baseExternal: baseExternal,
				})
			}
		}
		node.edges = append(node.edges, node.containment...)
	}
	return index, nil
}

var (
	keyID    = []byte("id")
	keyDolID = []byte("$id")
	keyRef   = []byte("$ref")
)

func schemaObjectHasExternalBase(obj Value, inherited bool) (bool, error) {
	baseExternal := inherited
	for _, k := range [][]byte{keyID, keyDolID} {
		val, found, err := obj.ObjectLookup(k)
		if err != nil {
			return false, err
		}
		if !found || val.Kind() != KindString {
			continue
		}
		raw, err := val.StringBytes()
		if err != nil {
			return false, err
		}
		s := string(raw)
		if s == "" {
			continue
		}
		if s != "#" && !strings.HasPrefix(s, "#/") {
			baseExternal = true
		}
	}
	return baseExternal, nil
}

func scanSchemaStringRefs(ctx context.Context, index *schemaIndex) (map[string]string, error) {
	refs := make(map[string]string)
	var malformed, missing bool
	pointers := make([]string, 0, len(index.nodes))
	for ptr := range index.nodes {
		pointers = append(pointers, ptr)
	}
	sort.Strings(pointers)
	for _, ptr := range pointers {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		node := index.nodes[ptr]
		if node.value.Kind() != KindObject {
			continue
		}
		val, found, err := node.value.ObjectLookup(keyRef)
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		index.stats.RefOccurrences++
		if val.Kind() != KindString {
			// D7: non-string $ref is ignored while sibling keywords remain active.
			continue
		}
		if node.baseExternal {
			return nil, errExternalRef
		}
		rawBytes, err := val.StringBytes()
		if err != nil {
			return nil, err
		}
		target, err := resolveLocalSchemaRef(index, string(rawBytes))
		if err != nil {
			if errors.Is(err, errExternalRef) {
				return nil, errExternalRef
			}
			if errors.Is(err, errRefTarget) {
				missing = true
			} else {
				malformed = true
			}
			continue
		}
		refs[ptr] = target
	}
	if malformed {
		return nil, errRefSyntax
	}
	if missing {
		return nil, errRefTarget
	}
	return refs, nil
}

func resolveLocalSchemaRef(index *schemaIndex, raw string) (string, error) {
	if raw == "#" {
		return "#", nil
	}
	// D7: empty string "" and any non-"#/" reference are rejected as ErrNotSupported,
	// preserving MatrixOne's existing contract (func_json_valid_test.go:1407).
	if !strings.HasPrefix(raw, "#/") {
		return "", errExternalRef
	}
	decoded, err := strictPercentDecode(raw[1:])
	if err != nil || !strings.HasPrefix(decoded, "/") {
		return "", errRefSyntax
	}
	rawTokens := strings.Split(decoded[1:], "/")
	tokens := make([]string, len(rawTokens))
	for i, tok := range rawTokens {
		tokens[i], err = decodePointerToken(tok)
		if err != nil {
			return "", errRefSyntax
		}
	}

	ptr := "#"
	current, exists := index.values[ptr]
	for _, tok := range tokens {
		if !exists {
			return "", errRefTarget
		}
		switch current.Kind() {
		case KindObject:
			_, found, err := current.ObjectLookup([]byte(tok))
			if err != nil {
				return "", err
			}
			if !found {
				return "", errRefTarget
			}
			ptr = internalPointerChild(ptr, []byte(tok))
			current, exists = index.values[ptr]
		case KindArray:
			if !validPointerArrayIndex(tok) {
				return "", errRefSyntax
			}
			pos, parseErr := strconv.ParseUint(tok, 10, 64)
			if parseErr != nil || pos >= uint64(current.ArrayLen()) {
				return "", errRefTarget
			}
			ptr = internalPointerChildIndex(ptr, int(pos))
			current, exists = index.values[ptr]
		default:
			return "", errRefTarget
		}
	}
	return ptr, nil
}

func scanEffectiveSchemaRefs(ctx context.Context, index *schemaIndex, refs map[string]string) error {
	for _, node := range index.nodes {
		node.evaluationEdges = nil
		node.evaluationRefEdgePositions = nil
	}
	type pending struct {
		pointer string
		value   Value
	}
	stack := []pending{{pointer: "#", value: index.nodes["#"].value}}
	visited := make(map[string]struct{}, len(index.nodes))
	for len(stack) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		last := len(stack) - 1
		item := stack[last]
		stack = stack[:last]
		if _, ok := visited[item.pointer]; ok {
			continue
		}
		visited[item.pointer] = struct{}{}
		if item.value.Kind() != KindObject {
			continue
		}

		refVal, hasRef, err := item.value.ObjectLookup(keyRef)
		if err != nil {
			return err
		}
		if hasRef && refVal.Kind() == KindString {
			targetPtr, ok := refs[item.pointer]
			if !ok {
				return errRefSyntax
			}
			if index.nodes[item.pointer].baseExternal {
				return errExternalRef
			}
			if targetNode, ok := index.nodes[targetPtr]; ok {
				node := index.nodes[item.pointer]
				edgeIdx := len(node.edges)
				node.edges = append(node.edges, targetPtr)
				if node.refEdgePositions == nil {
					node.refEdgePositions = make(map[int]struct{})
				}
				node.refEdgePositions[edgeIdx] = struct{}{}

				evalIdx := len(node.evaluationEdges)
				node.evaluationEdges = append(node.evaluationEdges, targetPtr)
				if node.evaluationRefEdgePositions == nil {
					node.evaluationRefEdgePositions = make(map[int]struct{})
				}
				node.evaluationRefEdgePositions[evalIdx] = struct{}{}

				index.stats.EdgeVisits++
				index.stats.RefEdges++
				stack = append(stack, pending{pointer: targetPtr, value: targetNode.value})
			}
			// Draft 4 string $ref replaces siblings.
			continue
		}

		children, err := effectiveSchemaChildren(item.pointer, item.value)
		if err != nil {
			return err
		}
		node := index.nodes[item.pointer]
		for _, childPtr := range children {
			childNode, ok := index.nodes[childPtr]
			if !ok {
				continue
			}
			node.evaluationEdges = append(node.evaluationEdges, childPtr)
			stack = append(stack, pending{pointer: childPtr, value: childNode.value})
		}
	}
	return nil
}

var (
	kwProperties           = []byte("properties")
	kwPatternProperties    = []byte("patternProperties")
	kwDependencies         = []byte("dependencies")
	kwAdditionalItems      = []byte("additionalItems")
	kwAdditionalProperties = []byte("additionalProperties")
	kwNot                  = []byte("not")
	kwAllOf                = []byte("allOf")
	kwAnyOf                = []byte("anyOf")
	kwOneOf                = []byte("oneOf")
	kwItems                = []byte("items")
)

func effectiveSchemaChildren(ptr string, obj Value) ([]string, error) {
	var children []string
	pushNamed := func(kw []byte) error {
		v, found, err := obj.ObjectLookup(kw)
		if err != nil || !found || v.Kind() != KindObject {
			return err
		}
		parent := internalPointerChild(ptr, kw)
		n := v.ObjectLen()
		for i := 0; i < n; i++ {
			childVal, err := v.ObjectVal(i)
			if err != nil {
				return err
			}
			if isContainerKind(childVal.Kind()) {
				children = append(children, internalPointerChild(parent, v.ObjectKey(i)))
			}
		}
		return nil
	}
	if err := pushNamed(kwProperties); err != nil {
		return nil, err
	}
	if err := pushNamed(kwPatternProperties); err != nil {
		return nil, err
	}
	if deps, found, err := obj.ObjectLookup(kwDependencies); err != nil {
		return nil, err
	} else if found && deps.Kind() == KindObject {
		parent := internalPointerChild(ptr, kwDependencies)
		n := deps.ObjectLen()
		for i := 0; i < n; i++ {
			childVal, err := deps.ObjectVal(i)
			if err != nil {
				return nil, err
			}
			if childVal.Kind() == KindObject {
				children = append(children, internalPointerChild(parent, deps.ObjectKey(i)))
			}
		}
	}
	for _, kw := range [][]byte{kwAdditionalItems, kwAdditionalProperties, kwNot} {
		v, found, err := obj.ObjectLookup(kw)
		if err != nil {
			return nil, err
		}
		if found && v.Kind() == KindObject {
			children = append(children, internalPointerChild(ptr, kw))
		}
	}
	for _, kw := range [][]byte{kwAllOf, kwAnyOf, kwOneOf} {
		v, found, err := obj.ObjectLookup(kw)
		if err != nil {
			return nil, err
		}
		if found && v.Kind() == KindArray {
			parent := internalPointerChild(ptr, kw)
			n := v.ArrayLen()
			for i := 0; i < n; i++ {
				elem, err := v.ArrayElem(i)
				if err != nil {
					return nil, err
				}
				if elem.Kind() == KindObject {
					children = append(children, internalPointerChildIndex(parent, i))
				}
			}
		}
	}
	if items, found, err := obj.ObjectLookup(kwItems); err != nil {
		return nil, err
	} else if found {
		parent := internalPointerChild(ptr, kwItems)
		switch items.Kind() {
		case KindObject:
			children = append(children, parent)
		case KindArray:
			n := items.ArrayLen()
			for i := 0; i < n; i++ {
				elem, err := items.ArrayElem(i)
				if err != nil {
					return nil, err
				}
				if elem.Kind() == KindObject {
					children = append(children, internalPointerChildIndex(parent, i))
				}
			}
		}
	}
	return children, nil
}

func validateSchemaRefGraph(ctx context.Context, index *schemaIndex) error {
	colors := make(map[string]uint8, len(index.nodes))
	memo := make(map[string]int, len(index.nodes))
	pointers := make([]string, 0, len(index.nodes))
	for ptr := range index.nodes {
		pointers = append(pointers, ptr)
	}
	sort.Strings(pointers)
	for _, start := range pointers {
		if colors[start] != 0 {
			continue
		}
		type frame struct {
			pointer string
			next    int
			longest int
		}
		stack := []frame{{pointer: start}}
		colors[start] = 1
		for len(stack) > 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			last := len(stack) - 1
			cur := &stack[last]
			edges := index.nodes[cur.pointer].edges
			if cur.next < len(edges) {
				target := edges[cur.next]
				cur.next++
				switch colors[target] {
				case 0:
					colors[target] = 1
					stack = append(stack, frame{pointer: target})
				case 1:
					return errRefCycle
				case 2:
					if cand := memo[target] + 1; cand > cur.longest {
						cur.longest = cand
					}
				}
				continue
			}
			colors[cur.pointer] = 2
			memo[cur.pointer] = cur.longest
			stack = stack[:last]
			if len(stack) > 0 {
				parent := &stack[len(stack)-1]
				if cand := cur.longest + 1; cand > parent.longest {
					parent.longest = cand
				}
			}
		}
	}
	if memo["#"]+1 > MaxNestingDepth {
		return errExpansion
	}

	root, ok := index.nodes["#"]
	if !ok || len(root.evaluationEdges) == 0 {
		return nil
	}

	workColors := make(map[string]uint8, len(index.nodes))
	workMemo := make(map[string]uint64, len(index.nodes))
	type workFrame struct {
		pointer      string
		next         int
		expandedWork uint64
		incomingRef  bool
	}
	workStack := []workFrame{{pointer: "#"}}
	workColors["#"] = 1
	for len(workStack) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		last := len(workStack) - 1
		cur := &workStack[last]
		edges := index.nodes[cur.pointer].evaluationEdges
		if cur.next < len(edges) {
			edgeIdx := cur.next
			target := edges[edgeIdx]
			cur.next++
			_, refEdge := index.nodes[cur.pointer].evaluationRefEdgePositions[edgeIdx]
			switch workColors[target] {
			case 0:
				workColors[target] = 1
				workStack = append(workStack, workFrame{pointer: target, incomingRef: refEdge})
			case 1:
				return errRefCycle
			case 2:
				work := workMemo[target]
				if refEdge {
					work = addExpansionWork(work, 1)
				}
				cur.expandedWork = addExpansionWork(cur.expandedWork, work)
			}
			continue
		}
		workColors[cur.pointer] = 2
		work := cur.expandedWork
		workMemo[cur.pointer] = work
		workStack = workStack[:last]
		if len(workStack) > 0 {
			parent := &workStack[len(workStack)-1]
			if cur.incomingRef {
				work = addExpansionWork(work, 1)
			}
			parent.expandedWork = addExpansionWork(parent.expandedWork, work)
		}
	}
	if workMemo["#"] > MaxExpandedWork {
		return errExpansionWork
	}
	return nil
}

func addExpansionWork(current, additional uint64) uint64 {
	if current > MaxExpandedWork || additional > MaxExpandedWork-current {
		return MaxExpandedWork + 1
	}
	return current + additional
}
