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
	"math"
	"strconv"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// v4.2-dev already owns CAST 12 (numeric prefix) and 13 (float widening).
// v4.2.9 persisted CAST 0 for assignments and CAST 1 for explicit decimals.
const exactJSONDecimalCastOverload = 14

type legacyJSONDecimalBindingKey struct{}
type preExactJSONDecimalFoldKey struct{}

// WithPreExactJSONDecimalFold replays main's intermediate conversion only
// while proving a folded DEFAULT. No new overload is written to the catalog.
func WithPreExactJSONDecimalFold(ctx context.Context) context.Context {
	return context.WithValue(WithLegacyJSONDecimalBinding(ctx), preExactJSONDecimalFoldKey{}, true)
}

// WithLegacyJSONDecimalBinding reconstructs pre-exact CASTs for DUMP/LOAD
// without opting newer catalogs into unrelated v4.2 coercion rules.
func WithLegacyJSONDecimalBinding(ctx context.Context) context.Context {
	return context.WithValue(ctx, legacyJSONDecimalBindingKey{}, true)
}

func legacyJSONDecimalBinding(ctx context.Context) bool {
	return ctx != nil && (V42TableDumpBinding(ctx) || ctx.Value(legacyJSONDecimalBindingKey{}) != nil)
}

func isJSONDecimalCast(from, to types.T) bool {
	return from == types.T_json && (to == types.T_decimal64 || to == types.T_decimal128)
}

// Keep the release's float conversion attached to its original wire IDs.
// Direct NewCast calls and newly bound SQL use the exact conversion.
func withReleasedJSONDecimal(other executeLogicOfOverload) executeLogicOfOverload {
	return func(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
		target := *parameters[1].GetType()
		if !isJSONDecimalCast(parameters[0].GetType().Oid, target.Oid) {
			return other(parameters, result, proc, length)
		}
		source := vector.GenerateFunctionStrParameter(parameters[0])
		preExact := proc.Ctx != nil && proc.Ctx.Value(preExactJSONDecimalFoldKey{}) != nil
		if target.Oid == types.T_decimal64 {
			out := vector.MustFunctionResult[types.Decimal64](result)
			if preExact {
				return legacyJSONDecimal(proc.Ctx, source, out, length, target, types.Decimal64FromFloat64, types.ParseDecimal64)
			}
			return legacyJSONDecimal(proc.Ctx, source, out, length, target, releasedDecimal64, nil)
		}
		out := vector.MustFunctionResult[types.Decimal128](result)
		if preExact {
			return legacyJSONDecimal(proc.Ctx, source, out, length, target, types.Decimal128FromFloat64, types.ParseDecimal128)
		}
		return legacyJSONDecimal(proc.Ctx, source, out, length, target, releasedDecimal128, nil)
	}
}

func legacyJSONDecimal[T types.Decimal](ctx context.Context, source vector.FunctionParameterWrapper[types.Varlena], result *vector.FunctionResult[T],
	length int, target types.Type, convert func(float64, int32, int32) (T, error), parseInteger func(string, int32, int32) (T, error)) error {
	for i := uint64(0); i < uint64(length); i++ {
		raw, null := source.GetStrValue(i)
		if null {
			result.AppendMustNull()
			continue
		}
		bj := types.DecodeJson(raw)
		var f float64
		var ok bool
		if parseInteger != nil && (bj.Type == bytejson.TpCodeInt64 || bj.Type == bytejson.TpCodeUint64) {
			// Main retained integer digits when they fit, falling back to
			// the float conversion (including its errors) otherwise.
			text, _ := jsonDecimalText(bj)
			if value, err := parseInteger(text, target.Width, target.Scale); err == nil {
				if err = result.Append(value, false); err != nil {
					return err
				}
				continue
			}
		}
		if parseInteger == nil && bj.Type == bytejson.TpCodeString {
			// v4.2.9 stripped a second pair of quotes before ParseFloat.
			s := bj.GetString()
			if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
				s = s[1 : len(s)-1]
			}
			var err error
			f, err = strconv.ParseFloat(string(s), 64)
			ok = err == nil
		} else {
			f, null, ok = jsonToScalar(bj)
		}
		if !ok {
			return jsonCastErr(ctx, target.Oid)
		}
		if null {
			result.AppendMustNull()
			continue
		}
		value, err := convert(f, target.Width, target.Scale)
		if err != nil {
			return err
		}
		if err = result.Append(value, false); err != nil {
			return err
		}
	}
	return nil
}

// The release scaled the binary float before rounding (e.g. 1.005 at
// scale 2). Today's Decimal*FromFloat64 rounds the shortest decimal text.
func releasedDecimal64(x float64, width, scale int32) (types.Decimal64, error) {
	if math.IsNaN(x) || x+1 == x || width > 18 || width < 1 || scale > width || scale < 0 {
		return 0, moerr.NewInvalidInputNoCtxf("Can't convert Float64 To Decimal64: %f(%d,%d)", x, width, scale)
	}
	z := math.Abs(x) * float64(types.Pow10[scale])
	if z >= float64(types.Pow10[width]) {
		return 0, moerr.NewInvalidInputNoCtxf("Can't convert Float64 To Decimal64: %f(%d,%d)", x, width, scale)
	}
	y := types.Decimal64((uint64(z*2) + 1) >> 1)
	if uint64(y) >= types.Pow10[width] {
		return 0, moerr.NewInvalidInputNoCtxf("Can't convert Float64 To Decimal64: %f(%d,%d)", x, width, scale)
	}
	if x < 0 {
		y = y.Minus()
	}
	return y, nil
}

func releasedDecimal128(x float64, width, scale int32) (types.Decimal128, error) {
	var y types.Decimal128
	if math.IsInf(x, 0) || math.IsNaN(x) {
		return y, moerr.NewInvalidInputNoCtx("Can't convert Float64 To Decimal128, Float64 is Inf or NaN")
	}
	invalid := func() error {
		return moerr.NewInvalidInputNoCtxf("Can't convert Float64 To Decimal128: %f(%d,%d)", x, width, scale)
	}
	if width > 38 || width < 1 || scale > width || scale < 0 {
		return y, invalid()
	}
	z := math.Abs(x)
	nScale := scale
	if nScale > 19 {
		z *= float64(types.Pow10[19])
		nScale -= 19
	}
	z *= float64(types.Pow10[nScale])
	// A finite JSON number can overflow during either multiplication.
	// Dividing infinity by ten would never reduce it.
	if math.IsInf(z, 0) {
		return y, invalid()
	}
	if z > types.FloatHigh {
		var n int32
		for z > types.FloatHigh {
			z /= 10
			n++
		}
		digits := int32(19)
		if z >= float64(types.Pow10[19]) {
			digits = 20
		}
		if width-n < digits {
			return y, invalid()
		}
		y.B0_63 = uint64(z)
		var err error
		y, err = y.Scale(n)
		if err != nil {
			return y, err
		}
	} else {
		y.B0_63 = uint64(z)
		if z*2 <= types.FloatHigh && uint64(z*2)&1 != 0 {
			y.B0_63++
		}
		if width <= 19 && y.B0_63 >= types.Pow10[width] {
			return y, invalid()
		}
	}
	if x < 0 {
		y = y.Minus()
	}
	return y, nil
}
