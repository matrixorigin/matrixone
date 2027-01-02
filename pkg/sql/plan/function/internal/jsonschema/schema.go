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
	"reflect"
	"regexp"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// RegexTier distinguishes linear-time RE2 (Tier 1) from backtracking
// internal/regexp2 (Tier 2).
type RegexTier uint8

const (
	RegexTier1 RegexTier = 1
	RegexTier2 RegexTier = 2
)

// RegexEvalContext holds batch-local/row-local execution state (such as a
// bounded Tier-2 compilation cache and per-row evaluation limits) passed into
// Validate. It may be nil when only Tier-1 patterns are used.
type RegexEvalContext interface {
	ResetRow()
}

// RegexMatcher evaluates a compiled schema pattern against a UTF-8 byte slice.
// Implementations MUST NOT retain slices of subject or capture ctx/proc.
type RegexMatcher interface {
	Match(ctx context.Context, evalCtx RegexEvalContext, subject []byte) (bool, error)
}

// RegexCompiler compiles already-translated canonical Tier-1 or Tier-2 regex
// strings supplied by Compile().
type RegexCompiler interface {
	CompileRegex(translated string, tier RegexTier) (RegexMatcher, int, error)
}

// stdlibTier1Matcher is the default zero-dependency RE2 matcher used for Tier 1
// when a caller passes nil RegexCompiler or delegates Tier 1.
type stdlibTier1Matcher struct {
	re *regexp.Regexp
}

func (m *stdlibTier1Matcher) Match(ctx context.Context, _ RegexEvalContext, subject []byte) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	matched := m.re.Match(subject)
	return matched, ctx.Err()
}

// DefaultRegexCompiler handles Tier 1 via Go stdlib regexp; Tier 2 requires
// the MatrixOne adapter's bounded internal/regexp2 compiler.
type DefaultRegexCompiler struct{}

func (DefaultRegexCompiler) CompileRegex(translated string, tier RegexTier) (RegexMatcher, int, error) {
	if tier != RegexTier1 {
		return nil, 0, sentinelError("backtracking JSON Schema regular expression requires Tier-2 compiler")
	}
	owned := strings.Clone(translated)
	re, err := regexp.Compile(owned)
	if err != nil {
		// regexp/syntax errors include the offending source fragment.
		return nil, 0, sentinelError("JSON Schema regular expression cannot be compiled")
	}
	return &stdlibTier1Matcher{re: re}, 256 + len(owned)*4, nil
}

const (
	typeMaskNull    uint8 = 1 << 0
	typeMaskBool    uint8 = 1 << 1
	typeMaskObject  uint8 = 1 << 2
	typeMaskArray   uint8 = 1 << 3
	typeMaskNumber  uint8 = 1 << 4
	typeMaskString  uint8 = 1 << 5
	typeMaskInteger uint8 = 1 << 6
)

func typeMaskForName(name []byte) uint8 {
	switch string(name) {
	case "null":
		return typeMaskNull
	case "boolean":
		return typeMaskBool
	case "object":
		return typeMaskObject
	case "array":
		return typeMaskArray
	case "number":
		return typeMaskNumber
	case "string":
		return typeMaskString
	case "integer":
		return typeMaskInteger
	default:
		return 0
	}
}

const (
	additionalModeDefault uint8 = 0
	additionalModeFalse   uint8 = 1
	additionalModeSchema  uint8 = 2
)

type compiledPatternProp struct {
	matcher RegexMatcher
	schema  *schemaNode
}

type compiledDep struct {
	key       []byte
	propDeps  [][]byte
	schemaDep *schemaNode
}

type schemaNode struct {
	pointer   string // immutable RFC 6901 URI-fragment definition location
	refTarget *schemaNode

	hasType  bool
	typeMask uint8

	hasMin       bool
	min          numberVal
	exclusiveMin bool

	hasMax       bool
	max          numberVal
	exclusiveMax bool

	hasMultipleOf bool
	multipleOf    numberVal

	hasMinLength bool
	minLength    uint64
	hasMaxLength bool
	maxLength    uint64
	pattern      RegexMatcher

	hasMinItems  bool
	minItems     uint64
	hasMaxItems  bool
	maxItems     uint64
	uniqueItems  bool
	hasItemList  bool
	itemSchema   *schemaNode
	hasItemTuple bool
	itemTuple    []*schemaNode
	addItemsMode uint8
	addItemsNode *schemaNode

	hasMinProperties bool
	minProperties    uint64
	hasMaxProperties bool
	maxProperties    uint64
	required         [][]byte
	properties       map[string]*schemaNode
	patternProps     []compiledPatternProp
	addPropsMode     uint8
	addPropsNode     *schemaNode
	exemptAddProps   map[string]struct{}
	dependencies     []compiledDep

	enumValues []*ownedValue
	enumIndex  map[uint64][]int

	allOf []*schemaNode
	anyOf []*schemaNode
	oneOf []*schemaNode
	not   *schemaNode
}

// CompiledSchema is an immutable, self-owned compiled MySQL 8.0.45 Draft 4
// schema DAG. It holds zero pointers into input batch vectors and is safe to
// reuse across batches or concurrent goroutines.
type CompiledSchema struct {
	root           *schemaNode
	estimatedBytes int
	nodeCount      int
	regexCount     int
	hasTier2Regex  bool
}

// EstimatedBytes returns the conservative compiled memory footprint used for
// compile-budget and cache-admission checks.
func (s *CompiledSchema) EstimatedBytes() int {
	if s == nil {
		return 0
	}
	return s.estimatedBytes
}

// HasTier2Regex reports whether any compiled node uses a Tier-2 backtracking
// regex matcher.
func (s *CompiledSchema) HasTier2Regex() bool {
	return s != nil && s.hasTier2Regex
}

type compileBudget struct {
	usedBytes  int
	maxBytes   int
	nodes      int
	maxNodes   int
	regexes    int
	maxRegexes int
}

func newCompileBudget() *compileBudget {
	return &compileBudget{
		maxBytes:   MaxSchemaBytes,
		maxNodes:   MaxSchemaNodes,
		maxRegexes: MaxSchemaRegexes,
	}
}

func (b *compileBudget) chargeBytes(n int) error {
	if n < 0 {
		return nil
	}
	if n > b.maxBytes-b.usedBytes {
		return errCompileBudgetExceeded
	}
	b.usedBytes += n
	return nil
}

func (b *compileBudget) stringBytes(v Value) ([]byte, error) {
	if err := b.chargeBytes(v.StringScratchBytes()); err != nil {
		return nil, err
	}
	return v.StringBytes()
}

// Round up to include size-class slack on the target architecture.
var schemaNodeBytes = (int(reflect.TypeFor[schemaNode]().Size()) + 63) &^ 63

func (b *compileBudget) chargeNode() error {
	b.nodes++
	if b.nodes > b.maxNodes {
		return errCompileBudgetExceeded
	}
	return b.chargeBytes(schemaNodeBytes)
}

func (b *compileBudget) chargeRegex(estBytes int) error {
	b.regexes++
	if b.regexes > b.maxRegexes {
		return errCompileBudgetExceeded
	}
	return b.chargeBytes(estBytes)
}

type schemaCompiler struct {
	ctx           context.Context
	fnName        string
	index         *schemaIndex
	regexCompiler RegexCompiler
	budget        *compileBudget
	memo          map[string]*schemaNode
	hasTier2      bool
}

// Compile compiles a MySQL 8.0.45 Draft 4 JSON Schema from root (which must be
// KindObject) into an immutable, self-owned CompiledSchema.
func Compile(ctx context.Context, fnName string, root Value, regexCompiler RegexCompiler) (*CompiledSchema, error) {
	compiled, _, err := CompileWithStats(ctx, fnName, root, regexCompiler)
	return compiled, err
}

// CompileWithStats compiles root and also returns preflight traversal metrics
// used by white-box regression tests.
func CompileWithStats(ctx context.Context, fnName string, root Value, regexCompiler RegexCompiler) (*CompiledSchema, PreflightStats, error) {
	if err := ctx.Err(); err != nil {
		return nil, PreflightStats{}, err
	}
	if root == nil || root.Kind() != KindObject {
		return nil, PreflightStats{}, moerr.NewInvalidArg(ctx, fnName, "schema must be a JSON object")
	}
	if root.ByteSize() > MaxSchemaBytes {
		return nil, PreflightStats{}, moerr.NewInvalidArg(ctx, fnName, errCompileBudgetExceeded.Error())
	}
	index, err := analyzeSchemaRefs(ctx, root)
	if err != nil {
		return nil, PreflightStats{}, wrapSchemaError(ctx, fnName, err)
	}
	if regexCompiler == nil {
		regexCompiler = DefaultRegexCompiler{}
	}
	c := &schemaCompiler{
		ctx:           ctx,
		fnName:        fnName,
		index:         index,
		regexCompiler: regexCompiler,
		budget:        newCompileBudget(),
		memo:          make(map[string]*schemaNode, len(index.nodes)),
	}
	rootNode, err := c.compileAt("#")
	if err != nil {
		return nil, index.stats, wrapSchemaError(ctx, fnName, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, index.stats, err
	}
	return &CompiledSchema{
		root:           rootNode,
		estimatedBytes: c.budget.usedBytes,
		nodeCount:      c.budget.nodes,
		regexCount:     c.budget.regexes,
		hasTier2Regex:  c.hasTier2,
	}, index.stats, nil
}

var (
	kwType          = []byte("type")
	kwMinimum       = []byte("minimum")
	kwExclusiveMin  = []byte("exclusiveMinimum")
	kwMaximum       = []byte("maximum")
	kwExclusiveMax  = []byte("exclusiveMaximum")
	kwMultipleOf    = []byte("multipleOf")
	kwMinLength     = []byte("minLength")
	kwMaxLength     = []byte("maxLength")
	kwPattern       = []byte("pattern")
	kwMinItems      = []byte("minItems")
	kwMaxItems      = []byte("maxItems")
	kwUniqueItems   = []byte("uniqueItems")
	kwMinProperties = []byte("minProperties")
	kwMaxProperties = []byte("maxProperties")
	kwRequired      = []byte("required")
	kwEnum          = []byte("enum")
)

func (c *schemaCompiler) compileAt(internalPtr string) (*schemaNode, error) {
	if existing, ok := c.memo[internalPtr]; ok {
		return existing, nil
	}
	if err := c.ctx.Err(); err != nil {
		return nil, err
	}
	if err := c.budget.chargeNode(); err != nil {
		return nil, err
	}
	indexed := c.index.nodes[internalPtr]
	if indexed == nil || indexed.value.Kind() != KindObject {
		// A scalar is typeless. Do not retain its (potentially long) path.
		return &schemaNode{}, nil
	}
	node := &schemaNode{}
	c.memo[internalPtr] = node
	val := indexed.value
	if err := c.budget.chargeBytes(len(indexed.uriPointer)); err != nil {
		return nil, err
	}
	node.pointer = indexed.uriPointer

	// String $ref replaces sibling keywords in Draft 4 (D7).
	if targetPtr, isRef := c.index.refs[internalPtr]; isRef {
		targetNode, err := c.compileAt(targetPtr)
		if err != nil {
			return nil, err
		}
		node.refTarget = targetNode
		return node, nil
	}

	// 1. type
	if v, ok, err := val.ObjectLookup(kwType); err != nil {
		return nil, err
	} else if ok {
		node.hasType = true
		node.typeMask = 0
		switch v.Kind() {
		case KindString:
			sb, err := c.budget.stringBytes(v)
			if err != nil {
				return nil, err
			}
			node.typeMask |= typeMaskForName(sb)
		case KindArray:
			n := v.ArrayLen()
			for i := 0; i < n; i++ {
				if err := checkLoopContext(c.ctx, i); err != nil {
					return nil, err
				}
				elem, err := v.ArrayElem(i)
				if err != nil {
					return nil, err
				}
				if elem.Kind() == KindString {
					sb, err := c.budget.stringBytes(elem)
					if err != nil {
						return nil, err
					}
					node.typeMask |= typeMaskForName(sb)
				}
			}
		}
	}

	// 2. minimum / exclusiveMinimum
	if v, ok, err := val.ObjectLookup(kwMinimum); err != nil {
		return nil, err
	} else if ok {
		if num, valid := numberFromValue(v); valid {
			node.hasMin = true
			node.min = num
			if ev, eok, err := val.ObjectLookup(kwExclusiveMin); err != nil {
				return nil, err
			} else if eok && ev.Kind() == KindBool && ev.Bool() {
				node.exclusiveMin = true
			}
		}
	}

	// 3. maximum / exclusiveMaximum
	if v, ok, err := val.ObjectLookup(kwMaximum); err != nil {
		return nil, err
	} else if ok {
		if num, valid := numberFromValue(v); valid {
			node.hasMax = true
			node.max = num
			if ev, eok, err := val.ObjectLookup(kwExclusiveMax); err != nil {
				return nil, err
			} else if eok && ev.Kind() == KindBool && ev.Bool() {
				node.exclusiveMax = true
			}
		}
	}

	// 4. multipleOf (must be strictly positive finite number)
	if v, ok, err := val.ObjectLookup(kwMultipleOf); err != nil {
		return nil, err
	} else if ok {
		if num, valid := numberFromValue(v); valid && num.isPositive() {
			node.hasMultipleOf = true
			node.multipleOf = num
		}
	}

	// 5. minLength / maxLength / pattern
	if v, ok, err := val.ObjectLookup(kwMinLength); err != nil {
		return nil, err
	} else if ok {
		if u, valid := uint64LimitFromValue(v); valid {
			node.hasMinLength = true
			node.minLength = u
		}
	}
	if v, ok, err := val.ObjectLookup(kwMaxLength); err != nil {
		return nil, err
	} else if ok {
		if u, valid := uint64LimitFromValue(v); valid {
			node.hasMaxLength = true
			node.maxLength = u
		}
	}
	if v, ok, err := val.ObjectLookup(kwPattern); err != nil {
		return nil, err
	} else if ok && v.Kind() == KindString {
		sb, err := c.budget.stringBytes(v)
		if err != nil {
			return nil, err
		}
		m, err := c.compilePattern(string(sb))
		if err != nil {
			return nil, err
		}
		node.pattern = m
	}

	// 6. Array keywords: minItems, maxItems, uniqueItems, items, additionalItems
	if v, ok, err := val.ObjectLookup(kwMinItems); err != nil {
		return nil, err
	} else if ok {
		if u, valid := uint64LimitFromValue(v); valid {
			node.hasMinItems = true
			node.minItems = u
		}
	}
	if v, ok, err := val.ObjectLookup(kwMaxItems); err != nil {
		return nil, err
	} else if ok {
		if u, valid := uint64LimitFromValue(v); valid {
			node.hasMaxItems = true
			node.maxItems = u
		}
	}
	if v, ok, err := val.ObjectLookup(kwUniqueItems); err != nil {
		return nil, err
	} else if ok && v.Kind() == KindBool {
		node.uniqueItems = v.Bool()
	}
	if v, ok, err := val.ObjectLookup(kwItems); err != nil {
		return nil, err
	} else if ok {
		itemsPtr := internalPointerChild(internalPtr, kwItems)
		switch v.Kind() {
		case KindObject:
			sub, err := c.compileAt(itemsPtr)
			if err != nil {
				return nil, err
			}
			node.hasItemList = true
			node.itemSchema = sub
		case KindArray:
			n := v.ArrayLen()
			if err := c.budget.chargeBytes(n * 8); err != nil {
				return nil, err
			}
			node.hasItemTuple = true
			node.itemTuple = make([]*schemaNode, n)
			for i := 0; i < n; i++ {
				if err := checkLoopContext(c.ctx, i); err != nil {
					return nil, err
				}
				sub, err := c.compileAt(internalPointerChildIndex(itemsPtr, i))
				if err != nil {
					return nil, err
				}
				node.itemTuple[i] = sub
			}
		}
	}
	if v, ok, err := val.ObjectLookup(kwAdditionalItems); err != nil {
		return nil, err
	} else if ok {
		switch v.Kind() {
		case KindBool:
			if !v.Bool() {
				node.addItemsMode = additionalModeFalse
			}
		case KindObject:
			sub, err := c.compileAt(internalPointerChild(internalPtr, kwAdditionalItems))
			if err != nil {
				return nil, err
			}
			node.addItemsMode = additionalModeSchema
			node.addItemsNode = sub
		}
	}

	// 7. Object keywords: minProperties, maxProperties, required, properties,
	//    patternProperties, additionalProperties, dependencies
	if v, ok, err := val.ObjectLookup(kwMinProperties); err != nil {
		return nil, err
	} else if ok {
		if u, valid := uint64LimitFromValue(v); valid {
			node.hasMinProperties = true
			node.minProperties = u
		}
	}
	if v, ok, err := val.ObjectLookup(kwMaxProperties); err != nil {
		return nil, err
	} else if ok {
		if u, valid := uint64LimitFromValue(v); valid {
			node.hasMaxProperties = true
			node.maxProperties = u
		}
	}
	if v, ok, err := val.ObjectLookup(kwRequired); err != nil {
		return nil, err
	} else if ok && v.Kind() == KindArray {
		n := v.ArrayLen()
		seen := make(map[string]struct{})
		for i := 0; i < n; i++ {
			if err := checkLoopContext(c.ctx, i); err != nil {
				return nil, err
			}
			elem, err := v.ArrayElem(i)
			if err != nil {
				return nil, err
			}
			if elem.Kind() != KindString {
				continue
			}
			sb, err := c.budget.stringBytes(elem)
			if err != nil {
				return nil, err
			}
			s := string(sb)
			if _, dup := seen[s]; dup {
				continue
			}
			seen[s] = struct{}{}
			if err := c.budget.chargeBytes(112 + 2*len(sb)); err != nil {
				return nil, err
			}
			node.required = append(node.required, append([]byte(nil), sb...))
			c.addExemptProp(node, s)
		}
	}
	if v, ok, err := val.ObjectLookup(kwProperties); err != nil {
		return nil, err
	} else if ok && v.Kind() == KindObject {
		propsPtr := internalPointerChild(internalPtr, kwProperties)
		n := v.ObjectLen()
		if err := c.budget.chargeBytes(64 + n*64); err != nil {
			return nil, err
		}
		node.properties = make(map[string]*schemaNode, n)
		for i := 0; i < n; i++ {
			if err := checkLoopContext(c.ctx, i); err != nil {
				return nil, err
			}
			kBytes := v.ObjectKey(i)
			kOwned := string(kBytes)
			if err := c.budget.chargeBytes(len(kOwned)); err != nil {
				return nil, err
			}
			sub, err := c.compileAt(internalPointerChild(propsPtr, kBytes))
			if err != nil {
				return nil, err
			}
			node.properties[kOwned] = sub
		}
	}
	if v, ok, err := val.ObjectLookup(kwPatternProperties); err != nil {
		return nil, err
	} else if ok && v.Kind() == KindObject {
		ppPtr := internalPointerChild(internalPtr, kwPatternProperties)
		n := v.ObjectLen()
		for i := 0; i < n; i++ {
			if err := checkLoopContext(c.ctx, i); err != nil {
				return nil, err
			}
			kBytes := v.ObjectKey(i)
			m, err := c.compilePattern(string(kBytes))
			if err != nil {
				return nil, err
			}
			if m == nil {
				// D3: syntax-invalid patternProperties key never matches any key.
				continue
			}
			sub, err := c.compileAt(internalPointerChild(ppPtr, kBytes))
			if err != nil {
				return nil, err
			}
			if err := c.budget.chargeBytes(48); err != nil {
				return nil, err
			}
			node.patternProps = append(node.patternProps, compiledPatternProp{
				matcher: m,
				schema:  sub,
			})
		}
	}
	if v, ok, err := val.ObjectLookup(kwAdditionalProperties); err != nil {
		return nil, err
	} else if ok {
		switch v.Kind() {
		case KindBool:
			if !v.Bool() {
				node.addPropsMode = additionalModeFalse
			}
		case KindObject:
			sub, err := c.compileAt(internalPointerChild(internalPtr, kwAdditionalProperties))
			if err != nil {
				return nil, err
			}
			node.addPropsMode = additionalModeSchema
			node.addPropsNode = sub
		}
	}
	if v, ok, err := val.ObjectLookup(kwDependencies); err != nil {
		return nil, err
	} else if ok && v.Kind() == KindObject {
		depPtr := internalPointerChild(internalPtr, kwDependencies)
		n := v.ObjectLen()
		for i := 0; i < n; i++ {
			if err := checkLoopContext(c.ctx, i); err != nil {
				return nil, err
			}
			kBytes := v.ObjectKey(i)
			depVal, err := v.ObjectVal(i)
			if err != nil {
				return nil, err
			}
			if depVal.Kind() != KindObject && depVal.Kind() != KindArray {
				continue
			}
			// The exempt-key map and dependency slice both own the key.
			if err := c.budget.chargeBytes(176 + 2*len(kBytes)); err != nil {
				return nil, err
			}
			kOwned := string(kBytes)
			switch depVal.Kind() {
			case KindArray:
				dn := depVal.ArrayLen()
				seen := make(map[string]struct{})
				var targets [][]byte
				for j := 0; j < dn; j++ {
					if err := checkLoopContext(c.ctx, j); err != nil {
						return nil, err
					}
					elem, err := depVal.ArrayElem(j)
					if err != nil {
						return nil, err
					}
					if elem.Kind() != KindString {
						continue
					}
					sb, err := c.budget.stringBytes(elem)
					if err != nil {
						return nil, err
					}
					ts := string(sb)
					if _, dup := seen[ts]; dup {
						continue
					}
					seen[ts] = struct{}{}
					if err := c.budget.chargeBytes(112 + 2*len(sb)); err != nil {
						return nil, err
					}
					targets = append(targets, append([]byte(nil), sb...))
					// Phase 0 verified: property-array dependency targets exempt additionalProperties:false.
					c.addExemptProp(node, ts)
				}
				c.addExemptProp(node, kOwned)
				if len(targets) > 0 {
					node.dependencies = append(node.dependencies, compiledDep{
						key:      append([]byte(nil), kBytes...),
						propDeps: targets,
					})
				}
			case KindObject:
				// Phase 0 verified: schema-dependency trigger key itself is exempt,
				// but inner properties inside schemaDep do NOT exempt parent additionalProperties:false.
				c.addExemptProp(node, kOwned)
				sub, err := c.compileAt(internalPointerChild(depPtr, kBytes))
				if err != nil {
					return nil, err
				}
				node.dependencies = append(node.dependencies, compiledDep{
					key:       append([]byte(nil), kBytes...),
					schemaDep: sub,
				})
			}
		}
	}

	// 8. enum (non-empty array only; empty or non-array ignored per Phase 0)
	if v, ok, err := val.ObjectLookup(kwEnum); err != nil {
		return nil, err
	} else if ok && v.Kind() == KindArray && v.ArrayLen() > 0 {
		n := v.ArrayLen()
		if err := c.budget.chargeBytes(64 + n*112); err != nil {
			return nil, err
		}
		node.enumValues = make([]*ownedValue, 0, n)
		node.enumIndex = make(map[uint64][]int, n)
		for i := 0; i < n; i++ {
			if err := checkLoopContext(c.ctx, i); err != nil {
				return nil, err
			}
			elem, err := v.ArrayElem(i)
			if err != nil {
				return nil, err
			}
			owned, err := cloneToOwned(c.ctx, elem, 1, c.budget)
			if err != nil {
				return nil, err
			}
			h, err := hashValue(c.ctx, owned, 1, nil)
			if err != nil {
				return nil, err
			}
			// Deduplicate identical entries inside compiled enum cleanly without erroring
			// (Phase 0 verified: {"enum":[1,1.0]} is valid!).
			dup := false
			for j, idx := range node.enumIndex[h] {
				if err := checkLoopContext(c.ctx, j); err != nil {
					return nil, err
				}
				eq, err := valuesEqual(c.ctx, owned, node.enumValues[idx], 1, nil)
				if err != nil {
					return nil, err
				}
				if eq {
					dup = true
					break
				}
			}
			if dup {
				continue
			}
			idx := len(node.enumValues)
			node.enumValues = append(node.enumValues, owned)
			node.enumIndex[h] = append(node.enumIndex[h], idx)
		}
	}

	// 9. Combinators: allOf, anyOf, oneOf (D2: empty or non-array silently ignored)
	for _, spec := range []struct {
		kw  []byte
		dst *[]*schemaNode
	}{
		{kwAllOf, &node.allOf},
		{kwAnyOf, &node.anyOf},
		{kwOneOf, &node.oneOf},
	} {
		v, ok, err := val.ObjectLookup(spec.kw)
		if err != nil {
			return nil, err
		}
		if !ok || v.Kind() != KindArray || v.ArrayLen() == 0 {
			continue
		}
		combPtr := internalPointerChild(internalPtr, spec.kw)
		n := v.ArrayLen()
		if err := c.budget.chargeBytes(n * 8); err != nil {
			return nil, err
		}
		list := make([]*schemaNode, n)
		for i := 0; i < n; i++ {
			if err := checkLoopContext(c.ctx, i); err != nil {
				return nil, err
			}
			sub, err := c.compileAt(internalPointerChildIndex(combPtr, i))
			if err != nil {
				return nil, err
			}
			list[i] = sub
		}
		*spec.dst = list
	}

	// 10. not (D1: non-object compiles as typeless, so {"not":123} rejects everything)
	if _, ok, err := val.ObjectLookup(kwNot); err != nil {
		return nil, err
	} else if ok {
		sub, err := c.compileAt(internalPointerChild(internalPtr, kwNot))
		if err != nil {
			return nil, err
		}
		node.not = sub
	}

	return node, nil
}

func (c *schemaCompiler) addExemptProp(node *schemaNode, name string) {
	if node.exemptAddProps == nil {
		node.exemptAddProps = make(map[string]struct{})
	}
	node.exemptAddProps[name] = struct{}{}
}

func (c *schemaCompiler) compilePattern(raw string) (RegexMatcher, error) {
	tr := TranslateMySQLRegex(raw)
	if err := c.ctx.Err(); err != nil {
		return nil, err
	}
	switch tr.Status {
	case RegexStatusSyntaxInvalid:
		// D3: syntax errors in Linux MySQL 8.0.45 std::regex are silently ignored.
		return nil, nil
	case RegexStatusBudgetExceeded:
		return nil, errCompileBudgetExceeded
	case RegexStatusValidTier1:
		if err := c.budget.chargeBytes(tr.programBytes); err != nil {
			return nil, err
		}
		m, est, err := c.regexCompiler.CompileRegex(tr.Translated, RegexTier1)
		if err != nil {
			return nil, err
		}
		if err := c.budget.chargeRegex(est); err != nil {
			return nil, err
		}
		return m, nil
	case RegexStatusValidTier2:
		c.hasTier2 = true
		m, est, err := c.regexCompiler.CompileRegex(tr.Translated, RegexTier2)
		if err != nil {
			return nil, err
		}
		if err := c.budget.chargeRegex(est); err != nil {
			return nil, err
		}
		return m, nil
	default:
		return nil, sentinelError("unsupported JSON Schema regular expression")
	}
}

// uint64LimitFromValue accepts non-negative JSON integer tokens up to
// math.MaxUint64 (matching 64-bit MySQL RapidJSON SizeType = std::size_t),
// rejecting negatives, floats (e.g., 2.0), and non-numbers.
func uint64LimitFromValue(v Value) (uint64, bool) {
	switch v.Kind() {
	case KindInt64:
		i := v.Int64()
		if i < 0 {
			return 0, false
		}
		return uint64(i), true
	case KindUint64:
		return v.Uint64(), true
	default:
		return 0, false
	}
}

// MatchesTypeBit reports whether a JSON Kind matches a compiled typeMask.
func matchesTypeMask(k Kind, mask uint8) bool {
	switch k {
	case KindNull:
		return mask&typeMaskNull != 0
	case KindBool:
		return mask&typeMaskBool != 0
	case KindObject:
		return mask&typeMaskObject != 0
	case KindArray:
		return mask&typeMaskArray != 0
	case KindString:
		return mask&typeMaskString != 0
	case KindInt64, KindUint64:
		return mask&(typeMaskInteger|typeMaskNumber) != 0
	case KindFloat64:
		return mask&typeMaskNumber != 0
	default:
		return false
	}
}
