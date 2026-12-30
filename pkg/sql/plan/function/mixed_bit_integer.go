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

package function

import (
	"context"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/types"
)

type legacyMixedBitIntegerBindingKey struct{}
type mixedBitIntegerBindingProbeKey struct{}

// WithLegacyMixedBitIntegerBinding limits historical coercion to a complete
// DUMP/LOAD proof. Stored expressions already carry their executable casts.
func WithLegacyMixedBitIntegerBinding(ctx context.Context) context.Context {
	return context.WithValue(ctx, legacyMixedBitIntegerBindingKey{}, true)
}

func legacyMixedBitIntegerBinding(ctx context.Context) bool {
	return ctx != nil && ctx.Value(legacyMixedBitIntegerBindingKey{}) != nil
}

// WithMixedBitIntegerBindingProbe records whether rebinding actually resolves
// a mixed BIT and signed integer operator, even when its result later folds.
func WithMixedBitIntegerBindingProbe(ctx context.Context, resolved *bool) context.Context {
	return context.WithValue(ctx, mixedBitIntegerBindingProbeKey{}, resolved)
}

// mixedBitIntegerOperands supplies the full unsigned domain of BIT only to
// the existing exact integer comparison and IF checks. Original inputs stay
// BIT at the executable cast boundary and in the column schema.
func mixedBitIntegerOperands(ctx context.Context, id int32, args []types.Type) []types.Type {
	start, count := 0, 2
	switch id {
	case EQUAL, NOT_EQUAL, NULL_SAFE_EQUAL, GREAT_THAN, GREAT_EQUAL, LESS_THAN, LESS_EQUAL:
	case BETWEEN:
		count = 3
	case IFF:
		start, count = 1, 3
	default:
		return args
	}
	if len(args) != count {
		return args
	}
	hasBit := false
	signedOID := types.T_any
	untypedBound := -1
	for i, arg := range args[start:] {
		switch arg.Oid {
		case types.T_bit:
			hasBit = true
		case types.T_int8, types.T_int16, types.T_int32, types.T_int64:
			signedOID = arg.Oid
		case types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64:
		case types.T_any:
			if id != BETWEEN || i == 0 {
				return args
			}
			untypedBound = i
		default:
			return args
		}
	}
	if !hasBit || signedOID == types.T_any {
		return args
	}
	if ctx != nil {
		if resolved, ok := ctx.Value(mixedBitIntegerBindingProbeKey{}).(*bool); ok {
			*resolved = true
		}
	}
	if legacyMixedBitIntegerBinding(ctx) {
		return args
	}
	inputs := slices.Clone(args)
	if untypedBound >= 0 {
		// NULL and an unbound marker contribute no numeric domain. Use the
		// known signed peer for overload lookup only; the executable cast
		// still receives the original NULL or parameter.
		inputs[untypedBound] = signedOID.ToType()
	}
	for i := start; i < len(inputs); i++ {
		if inputs[i].Oid == types.T_bit {
			inputs[i] = types.T_uint64.ToType()
		}
	}
	return inputs
}
