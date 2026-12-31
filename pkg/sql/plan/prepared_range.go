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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// PreparedRangeProof describes the conversion around a live RANGE marker.
// It belongs to the cached plan and retains no parameter data.
type PreparedRangeProof struct {
	position   int32
	source     types.T
	scale      int32
	round      rangeRounding
	conversion rangeConversion
}

type rangeConversion struct {
	domain types.Type // empty for a direct cast to the ORDER BY domain
	adjust int8       // units to add after a nearest cast of oversized text
}

// MatchPreparedRangeProofs requires every bound to keep its conversion.
// Source and diagnostic checks in the frontend still apply independently.
func MatchPreparedRangeProofs(proofs []PreparedRangeProof, bindings []PreparedSourceBinding, values []any) bool {
	state := preparedSourceBindingState{bindings: bindings}
	for _, p := range proofs {
		binding, found := state.bindingForPosition(p.position)
		if !found || binding.Type.Oid != p.source || p.position < 0 || int(p.position) >= len(values) {
			return false
		}
		conversion, ok := p.classify(values[p.position])
		if !ok || conversion != p.conversion {
			return false
		}
	}
	return true
}

func (p PreparedRangeProof) classify(raw any) (rangeConversion, bool) {
	if param, ok := AsParamValue(raw); ok {
		raw = param.Value
	}
	var text string
	switch v := raw.(type) {
	case string:
		text = v
	case []byte:
		text = string(v)
	case float32:
		return p.floatConversion(float64(v))
	case float64:
		return p.floatConversion(v)
	default:
		return rangeConversion{}, false
	}
	if !p.source.IsMySQLString() || strings.HasPrefix(strings.TrimSpace(text), "-") {
		return rangeConversion{}, false
	}
	domain, _, ok := PreparedDecimalRuntimeTypes(text)
	if ok {
		return rangeConversion{domain: rangeWorkingDecimal(domain)}, true
	}
	// An oversized lexeme can only be cast at the target scale. Retain
	// the one-unit correction when nearest and directed rounding disagree.
	inexact, up := function.DecimalScaleRounding(text, p.scale)
	if !inexact {
		return rangeConversion{}, false
	}
	c := rangeConversion{domain: types.New(types.T_decimal256, types.T_decimal256.ToType().Width, p.scale)}
	if up && p.round == rangeFloor {
		c.adjust = -1
	} else if !up && p.round == rangeCeil {
		c.adjust = 1
	}
	return c, true
}

// A Decimal128 at scale 18 holds every Decimal64 plus a carry. This lets
// ordinary markers vary their fractional precision without a new plan.
func rangeWorkingDecimal(domain types.Type) types.Type {
	if domain.Oid == types.T_decimal64 {
		return types.New(types.T_decimal128, types.T_decimal128.ToType().Width, types.T_decimal64.ToType().Width)
	}
	return domain
}

func (p PreparedRangeProof) floatConversion(value float64) (rangeConversion, bool) {
	if !p.source.IsFloat() || value < 0 {
		return rangeConversion{}, false
	}
	domain, _, ok := PreparedDecimalRuntimeTypes(preparedNumericValueSpelling(value))
	if !ok {
		return rangeConversion{}, false
	}
	// For large integers Decimal128 takes the binary integer while Decimal256
	// parses the shortest spelling. Preserve the target's own conversion.
	if value < 1<<53 && p.scale < types.T_decimal64.ToType().Width {
		domain = rangeWorkingDecimal(domain)
	}
	if domain.Scale <= p.scale {
		return rangeConversion{}, true
	}
	return rangeConversion{domain: domain}, true
}

func (round rangeRounding) bindPreparedRange(ctx context.Context, e *Expr, scale int32) (rangeConversion, bool) {
	state := preparedBindingState(ctx)
	if state == nil {
		return rangeConversion{}, false // PREPARE has no execution value yet.
	}
	p := PreparedRangeProof{position: e.GetP().Pos, source: types.T(e.Typ.Id), scale: scale, round: round}
	if p.position < 0 || int(p.position) >= len(state.values) {
		state.valueDependent = true
		return rangeConversion{}, false
	}
	var ok bool
	p.conversion, ok = p.classify(state.values[p.position])
	if !ok {
		state.valueDependent = true
		// Invalid text keeps the target cast's diagnostics. A float outside
		// Decimal256 still needs the generic floating-point reduction.
		return rangeConversion{}, p.source.IsMySQLString()
	}
	binding, found := state.bindingForPosition(p.position)
	if !found || binding.Type.Oid != p.source || !state.selectStatement {
		state.valueDependent = true
	} else {
		state.rangeProofs = append(state.rangeProofs, p)
	}
	return p.conversion, true
}
