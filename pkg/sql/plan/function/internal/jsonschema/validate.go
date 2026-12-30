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
	"strconv"
	"unicode/utf8"
)

const (
	minValidationVisits   int64 = 1 << 20
	minValidationEquality int64 = 1 << 20
	maxAuxMemoryBytes     int64 = 16 << 20 // 16 MiB per-document aux budget
)

// Check long loops even when iterations do not visit a child schema.
func checkLoopContext(ctx context.Context, i int) error {
	if i&63 == 0 {
		return ctx.Err()
	}
	return nil
}

// Validate checks doc against the compiled schema. When needReport is false,
// no report strings are allocated on failure.
func (s *CompiledSchema) Validate(
	ctx context.Context,
	doc Value,
	needReport bool,
	regexEval RegexEvalContext,
) (ValidationResult, error) {
	if err := ctx.Err(); err != nil {
		return ValidationResult{}, err
	}
	if regexEval != nil {
		regexEval.ResetRow()
	}

	docScale := int64(doc.ByteSize())
	if docScale < 0 {
		docScale = 0
	}
	visitLimit := minValidationVisits
	if scaled := docScale * 16; scaled > visitLimit {
		visitLimit = scaled
	}
	eqLimit := minValidationEquality
	if scaled := docScale * 16; scaled > eqLimit {
		eqLimit = scaled
	}
	wb := &workBudget{
		visitsLeft:   visitLimit,
		equalityLeft: eqLimit,
		auxBytesCap:  maxAuxMemoryBytes,
	}

	var docPathBuf [16][]byte
	vErr, err := validateNode(ctx, s.root, doc, docPathBuf[:0], needReport, wb, regexEval)
	if err != nil {
		return ValidationResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return ValidationResult{}, err
	}
	if vErr != nil {
		return ValidationResult{Valid: false, Err: vErr}, nil
	}
	return ValidationResult{Valid: true}, nil
}

func makeViolation(keyword, schemaLoc string, docPath [][]byte, needReport bool) *ValidationError {
	if !needReport {
		return &sentinelViolation
	}
	return &ValidationError{
		Keyword:          keyword,
		SchemaLocation:   schemaLoc,
		DocumentLocation: buildDocPointer(docPath),
	}
}

func makeViolationWithChild(keyword, schemaLoc string, docPath [][]byte, child []byte, needReport bool) *ValidationError {
	if !needReport {
		return &sentinelViolation
	}
	return &ValidationError{
		Keyword:          keyword,
		SchemaLocation:   schemaLoc,
		DocumentLocation: buildDocPointer(append(docPath, child)),
	}
}

// sentinelViolation is a zero-allocation non-nil marker used when needReport is false.
var sentinelViolation ValidationError

func validateNode(
	ctx context.Context,
	node *schemaNode,
	doc Value,
	docPath [][]byte,
	needReport bool,
	wb *workBudget,
	regexEval RegexEvalContext,
) (*ValidationError, error) {
	for node.refTarget != nil {
		node = node.refTarget
	}
	if err := wb.chargeVisit(1); err != nil {
		return nil, err
	}
	if wb.visitsLeft&63 == 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	kind := doc.Kind()

	// 1. type (always evaluated first, before entering containers)
	if node.hasType && !matchesTypeMask(kind, node.typeMask) {
		return makeViolation("type", node.pointer, docPath, needReport), nil
	}

	// 2. Kind-specific constraints (verified against Phase 0 MySQL 8.0.45 order)
	switch kind {
	case KindInt64, KindUint64, KindFloat64:
		if vErr := validateNumber(node, doc, docPath, needReport); vErr != nil {
			return vErr, nil
		}
	case KindString:
		vErr, err := validateString(ctx, node, doc, docPath, needReport, wb, regexEval)
		if err != nil || vErr != nil {
			return vErr, err
		}
	case KindArray:
		vErr, err := validateArray(ctx, node, doc, docPath, needReport, wb, regexEval)
		if err != nil || vErr != nil {
			return vErr, err
		}
	case KindObject:
		vErr, err := validateObject(ctx, node, doc, docPath, needReport, wb, regexEval)
		if err != nil || vErr != nil {
			return vErr, err
		}
	}

	// 3. enum
	if len(node.enumValues) > 0 {
		h, err := hashValue(ctx, doc, 1, wb)
		if err != nil {
			return nil, err
		}
		matched := false
		for i, idx := range node.enumIndex[h] {
			if err := checkLoopContext(ctx, i); err != nil {
				return nil, err
			}
			eq, err := valuesEqual(ctx, doc, node.enumValues[idx], 1, wb)
			if err != nil {
				return nil, err
			}
			if eq {
				matched = true
				break
			}
		}
		if !matched {
			return makeViolation("enum", node.pointer, docPath, needReport), nil
		}
	}

	// 4. Combinators: allOf -> anyOf -> oneOf -> not (report parent location per Phase 0)
	if len(node.allOf) > 0 {
		for _, sub := range node.allOf {
			vErr, err := validateNode(ctx, sub, doc, docPath, false, wb, regexEval)
			if err != nil {
				return nil, err
			}
			if vErr != nil {
				return makeViolation("allOf", node.pointer, docPath, needReport), nil
			}
		}
	}
	if len(node.anyOf) > 0 {
		anyMatched := false
		for _, sub := range node.anyOf {
			vErr, err := validateNode(ctx, sub, doc, docPath, false, wb, regexEval)
			if err != nil {
				return nil, err
			}
			if vErr == nil {
				anyMatched = true
				break
			}
		}
		if !anyMatched {
			return makeViolation("anyOf", node.pointer, docPath, needReport), nil
		}
	}
	if len(node.oneOf) > 0 {
		matches := 0
		for _, sub := range node.oneOf {
			vErr, err := validateNode(ctx, sub, doc, docPath, false, wb, regexEval)
			if err != nil {
				return nil, err
			}
			if vErr == nil {
				matches++
				if matches > 1 {
					break
				}
			}
		}
		if matches != 1 {
			return makeViolation("oneOf", node.pointer, docPath, needReport), nil
		}
	}
	if node.not != nil {
		vErr, err := validateNode(ctx, node.not, doc, docPath, false, wb, regexEval)
		if err != nil {
			return nil, err
		}
		if vErr == nil {
			return makeViolation("not", node.pointer, docPath, needReport), nil
		}
	}

	return nil, nil
}

func validateNumber(node *schemaNode, doc Value, docPath [][]byte, needReport bool) *ValidationError {
	num, ok := numberFromValue(doc)
	if !ok {
		return nil
	}
	if node.hasMin {
		cmp := compareBound(num, node.min)
		if cmp < 0 || (node.exclusiveMin && cmp == 0) {
			return makeViolation("minimum", node.pointer, docPath, needReport)
		}
	}
	if node.hasMax {
		cmp := compareBound(num, node.max)
		if cmp > 0 || (node.exclusiveMax && cmp == 0) {
			return makeViolation("maximum", node.pointer, docPath, needReport)
		}
	}
	if node.hasMultipleOf {
		if !isMultipleOf(num, node.multipleOf) {
			return makeViolation("multipleOf", node.pointer, docPath, needReport)
		}
	}
	return nil
}

func validateString(
	ctx context.Context,
	node *schemaNode,
	doc Value,
	docPath [][]byte,
	needReport bool,
	wb *workBudget,
	regexEval RegexEvalContext,
) (*ValidationError, error) {
	if !node.hasMinLength && !node.hasMaxLength && node.pattern == nil {
		return nil, nil
	}
	s, err := wb.stringBytes(doc)
	if err != nil {
		return nil, err
	}
	if node.hasMinLength || node.hasMaxLength {
		runeLen := uint64(utf8.RuneCount(s))
		if node.hasMinLength && runeLen < node.minLength {
			return makeViolation("minLength", node.pointer, docPath, needReport), nil
		}
		if node.hasMaxLength && runeLen > node.maxLength {
			return makeViolation("maxLength", node.pointer, docPath, needReport), nil
		}
	}
	if node.pattern != nil {
		ok, err := node.pattern.Match(ctx, regexEval, s)
		if err != nil {
			return nil, err
		}
		if !ok {
			return makeViolation("pattern", node.pointer, docPath, needReport), nil
		}
	}
	return nil, nil
}

func validateArray(
	ctx context.Context,
	node *schemaNode,
	doc Value,
	docPath [][]byte,
	needReport bool,
	wb *workBudget,
	regexEval RegexEvalContext,
) (*ValidationError, error) {
	n := doc.ArrayLen()
	needElemLoop := node.hasItemList || node.hasItemTuple || node.uniqueItems

	if needElemLoop && n > 0 {
		// A fixed-size table uses exactly 16 bytes per item. Each entry
		// doubles as a bucket head and a link in its own hash chain.
		// Indices are one-based so zero is the end of a chain.
		type uniqueEntry struct {
			hash       uint64
			head, next uint32
		}
		var seen []uniqueEntry
		if node.uniqueItems {
			if err := wb.chargeAuxBytes(int64(n) * 16); err != nil {
				return nil, err
			}
			seen = make([]uniqueEntry, n)
		}
		var idxBuf [24]byte

		for i := 0; i < n; i++ {
			if err := checkLoopContext(ctx, i); err != nil {
				return nil, err
			}
			elem, err := doc.ArrayElem(i)
			if err != nil {
				return nil, err
			}
			idxToken := strconv.AppendInt(idxBuf[:0], int64(i), 10)

			// 1. Validate element i against items / additionalItems first.
			if node.hasItemList {
				vErr, err := validateNode(ctx, node.itemSchema, elem, append(docPath, idxToken), needReport, wb, regexEval)
				if err != nil || vErr != nil {
					return vErr, err
				}
			} else if node.hasItemTuple {
				if i < len(node.itemTuple) {
					vErr, err := validateNode(ctx, node.itemTuple[i], elem, append(docPath, idxToken), needReport, wb, regexEval)
					if err != nil || vErr != nil {
						return vErr, err
					}
				} else {
					switch node.addItemsMode {
					case additionalModeFalse:
						return makeViolationWithChild("additionalItems", node.pointer, docPath, idxToken, needReport), nil
					case additionalModeSchema:
						vErr, err := validateNode(ctx, node.addItemsNode, elem, append(docPath, idxToken), needReport, wb, regexEval)
						if err != nil || vErr != nil {
							return vErr, err
						}
					}
				}
			}

			// 2. Interleaved uniqueItems check immediately after element i
			//    (verified Phase 0: order_items_vs_unique_interleaved reports uniqueItems at #/1).
			if node.uniqueItems {
				h, err := hashValue(ctx, elem, 1, wb)
				if err != nil {
					return nil, err
				}
				bucket := &seen[h%uint64(n)]
				for pos := bucket.head; pos != 0; pos = seen[pos-1].next {
					if err := ctx.Err(); err != nil {
						return nil, err
					}
					if err := wb.chargeEquality(1); err != nil {
						return nil, err
					}
					if seen[pos-1].hash != h {
						continue
					}
					prev, err := doc.ArrayElem(int(pos - 1))
					if err != nil {
						return nil, err
					}
					eq, err := valuesEqual(ctx, elem, prev, 1, wb)
					if err != nil {
						return nil, err
					}
					if eq {
						return makeViolationWithChild("uniqueItems", node.pointer, docPath, idxToken, needReport), nil
					}
				}
				seen[i].hash, seen[i].next = h, bucket.head
				bucket.head = uint32(i + 1)
			}
		}
	}

	if node.hasMinItems && uint64(n) < node.minItems {
		return makeViolation("minItems", node.pointer, docPath, needReport), nil
	}
	if node.hasMaxItems && uint64(n) > node.maxItems {
		return makeViolation("maxItems", node.pointer, docPath, needReport), nil
	}
	return nil, nil
}

func validateObject(
	ctx context.Context,
	node *schemaNode,
	doc Value,
	docPath [][]byte,
	needReport bool,
	wb *workBudget,
	regexEval RegexEvalContext,
) (*ValidationError, error) {
	n := doc.ObjectLen()
	needPropLoop := len(node.properties) > 0 || len(node.patternProps) > 0 || node.addPropsMode != additionalModeDefault

	if needPropLoop && n > 0 {
		for i := 0; i < n; i++ {
			if err := checkLoopContext(ctx, i); err != nil {
				return nil, err
			}
			key := doc.ObjectKey(i)
			val, err := doc.ObjectVal(i)
			if err != nil {
				return nil, err
			}

			matched := false
			if len(node.patternProps) > 0 {
				for j, pp := range node.patternProps {
					if err := checkLoopContext(ctx, j); err != nil {
						return nil, err
					}
					ok, err := pp.matcher.Match(ctx, regexEval, key)
					if err != nil {
						return nil, err
					}
					if !ok {
						continue
					}
					matched = true
					vErr, err := validateNode(ctx, pp.schema, val, append(docPath, key), false, wb, regexEval)
					if err != nil {
						return nil, err
					}
					if vErr != nil {
						// Phase 0 verified: failing patternProperties reports parent schema location
						// with keyword "patternProperties" and property document location (including
						// when overlapping with properties).
						return makeViolationWithChild("patternProperties", node.pointer, docPath, key, needReport), nil
					}
				}
			}

			if sub, ok := node.properties[string(key)]; ok {
				// When both keywords apply, RapidJSON reports either failure
				// against the parent's patternProperties constraint.
				vErr, err := validateNode(ctx, sub, val, append(docPath, key), needReport && !matched, wb, regexEval)
				if err != nil {
					return nil, err
				}
				if vErr != nil {
					if matched {
						return makeViolationWithChild("patternProperties", node.pointer, docPath, key, needReport), nil
					}
					return vErr, nil
				}
				matched = true
			}

			if !matched && node.addPropsMode != additionalModeDefault {
				if _, exempt := node.exemptAddProps[string(key)]; !exempt {
					switch node.addPropsMode {
					case additionalModeFalse:
						return makeViolationWithChild("additionalProperties", node.pointer, docPath, key, needReport), nil
					case additionalModeSchema:
						vErr, err := validateNode(ctx, node.addPropsNode, val, append(docPath, key), needReport, wb, regexEval)
						if err != nil || vErr != nil {
							return vErr, err
						}
					}
				}
			}
		}
	}

	// Exact Phase 0 object-end order: required -> minProperties -> maxProperties -> dependencies
	if len(node.required) > 0 {
		for i, reqKey := range node.required {
			if err := checkLoopContext(ctx, i); err != nil {
				return nil, err
			}
			_, found, err := doc.ObjectLookup(reqKey)
			if err != nil {
				return nil, err
			}
			if !found {
				return makeViolation("required", node.pointer, docPath, needReport), nil
			}
		}
	}
	if node.hasMinProperties && uint64(n) < node.minProperties {
		return makeViolation("minProperties", node.pointer, docPath, needReport), nil
	}
	if node.hasMaxProperties && uint64(n) > node.maxProperties {
		return makeViolation("maxProperties", node.pointer, docPath, needReport), nil
	}
	if len(node.dependencies) > 0 {
		for i, dep := range node.dependencies {
			if err := checkLoopContext(ctx, i); err != nil {
				return nil, err
			}
			_, found, err := doc.ObjectLookup(dep.key)
			if err != nil {
				return nil, err
			}
			if !found {
				continue
			}
			if len(dep.propDeps) > 0 {
				for j, targetKey := range dep.propDeps {
					if err := checkLoopContext(ctx, j); err != nil {
						return nil, err
					}
					_, targetFound, err := doc.ObjectLookup(targetKey)
					if err != nil {
						return nil, err
					}
					if !targetFound {
						return makeViolation("dependencies", node.pointer, docPath, needReport), nil
					}
				}
			} else if dep.schemaDep != nil {
				vErr, err := validateNode(ctx, dep.schemaDep, doc, docPath, false, wb, regexEval)
				if err != nil {
					return nil, err
				}
				if vErr != nil {
					return makeViolation("dependencies", node.pointer, docPath, needReport), nil
				}
			}
		}
	}
	return nil, nil
}
