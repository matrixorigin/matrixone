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

// CAST 12 is TextTimeCastOverload on main (and numeric prefix on 4.2-dev);
// CAST 13 is float widening on 4.2-dev.
// v4.2.9 persisted CAST 0 for assignments and CAST 1 for explicit decimals.
const exactJSONDecimalCastOverload = 14

// ReleasedJSONDecimalCastOverload records a verified v4.2 archive producer.
// CAST 0/1 alone cannot distinguish v4.2 from pre-exact main.
const ReleasedJSONDecimalCastOverload = 15

type legacyJSONDecimalBindingKey struct{}
type persistedJSONDecimalBindingKey struct{}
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

// WithPersistedJSONDecimalBinding scopes JSON-to-DECIMAL CAST binding to one
// stored SQL definition. Passing legacy=false overrides an enclosing legacy
// view scope when entering a freshly authored nested view or routine.
func WithPersistedJSONDecimalBinding(ctx context.Context, legacy bool) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, persistedJSONDecimalBindingKey{}, legacy)
}

// PersistedJSONDecimalBinding reports whether a stored SQL definition
// explicitly scoped JSON-to-DECIMAL binding.
func PersistedJSONDecimalBinding(ctx context.Context) (legacy, present bool) {
	if ctx != nil {
		legacy, present = ctx.Value(persistedJSONDecimalBindingKey{}).(bool)
	}
	return
}

// LegacyPersistedJSONDecimalBinding reports whether ctx explicitly carries the
// historical released JSON-to-DECIMAL policy for a persisted SQL definition.
func LegacyPersistedJSONDecimalBinding(ctx context.Context) bool {
	legacy, _ := PersistedJSONDecimalBinding(ctx)
	return legacy
}

// WithBoundJSONDecimalBinding preserves a bound JSON-to-DECIMAL CAST overload
// when a prepared call is resolved again against execution-time arguments.
func WithBoundJSONDecimalBinding(ctx context.Context, boundOverload int64) context.Context {
	fid, overload := DecodeOverloadID(boundOverload)
	if fid != CAST || (overload != exactJSONDecimalCastOverload && overload != ReleasedJSONDecimalCastOverload) {
		return ctx
	}
	legacy := overload == ReleasedJSONDecimalCastOverload
	if cur, present := PersistedJSONDecimalBinding(ctx); present && cur == legacy {
		return ctx
	}
	return WithPersistedJSONDecimalBinding(ctx, legacy)
}

func legacyJSONDecimalBinding(ctx context.Context) bool {
	return ctx != nil && (V42TableDumpBinding(ctx) || ctx.Value(legacyJSONDecimalBindingKey{}) != nil)
}

// IsJSONDecimalTarget reports the decimal destination types whose JSON cast
// changed from float64-backed rounding to exact decimal conversion.
func IsJSONDecimalTarget(to types.T) bool {
	// typeswitch:partial DECIMAL256 already parses JSON strings and integers directly, never via float64
	return to == types.T_decimal64 || to == types.T_decimal128
}

func isJSONDecimalCast(from, to types.T) bool {
	return from == types.T_json && IsJSONDecimalTarget(to)
}

type jsonDecimalEra uint8

const (
	unknownJSONDecimal jsonDecimalEra = iota
	releasedJSONDecimal
	preExactJSONDecimal
)

// Stored CAST 0/1 can come from either producer. Only the archive proof
// process may evaluate a specific historical candidate on those wire IDs.
func withHistoricalJSONDecimal(other executeLogicOfOverload) executeLogicOfOverload {
	return func(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
		if !isJSONDecimalCast(parameters[0].GetType().Oid, parameters[1].GetType().Oid) {
			return other(parameters, result, proc, length)
		}
		era := unknownJSONDecimal
		if proc.Ctx != nil && proc.Ctx.Value(preExactJSONDecimalFoldKey{}) != nil {
			era = preExactJSONDecimal
		} else if legacyJSONDecimalBinding(proc.Ctx) {
			era = releasedJSONDecimal
		}
		return evalHistoricalJSONDecimal(parameters, result, proc, length, era)
	}
}

func verifiedReleaseJSONDecimal(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	if !isJSONDecimalCast(parameters[0].GetType().Oid, parameters[1].GetType().Oid) {
		return moerr.NewInvalidInput(proc.Ctx, "invalid released JSON to DECIMAL cast")
	}
	return evalHistoricalJSONDecimal(parameters, result, proc, length, releasedJSONDecimal)
}

func evalHistoricalJSONDecimal(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, era jsonDecimalEra) error {
	target := *parameters[1].GetType()
	source := vector.GenerateFunctionStrParameter(parameters[0])
	if target.Oid == types.T_decimal64 {
		return legacyJSONDecimal(proc.Ctx, source, vector.MustFunctionResult[types.Decimal64](result),
			length, target, era, releasedDecimal64, types.Decimal64FromFloat64, types.ParseDecimal64)
	}
	return legacyJSONDecimal(proc.Ctx, source, vector.MustFunctionResult[types.Decimal128](result),
		length, target, era, releasedDecimal128, types.Decimal128FromFloat64, types.ParseDecimal128)
}

func legacyJSONDecimal[T types.Decimal](ctx context.Context, source vector.FunctionParameterWrapper[types.Varlena], result *vector.FunctionResult[T],
	length int, target types.Type, era jsonDecimalEra, release, main func(float64, int32, int32) (T, error), parseInteger func(string, int32, int32) (T, error)) error {
	for i := uint64(0); i < uint64(length); i++ {
		raw, null := source.GetStrValue(i)
		if null {
			result.AppendMustNull()
			continue
		}
		bj := types.DecodeJson(raw)
		f, null, ok := jsonToScalar(bj)
		if null {
			result.AppendMustNull()
			continue
		}
		var value, intermediate T
		var err, mainErr error
		if era != releasedJSONDecimal {
			if !ok {
				mainErr = jsonCastErr(ctx, target.Oid)
			} else {
				// Main tried the integer digits first and fell back to
				// the float conversion when the target could not hold them.
				integer := bj.Type == bytejson.TpCodeInt64 || bj.Type == bytejson.TpCodeUint64
				if integer {
					text, _ := jsonDecimalText(bj)
					intermediate, mainErr = parseInteger(text, target.Width, target.Scale)
				}
				if !integer || mainErr != nil {
					intermediate, mainErr = main(f, target.Width, target.Scale)
				}
			}
		}
		if era == preExactJSONDecimal {
			value, err = intermediate, mainErr
		} else {
			// v4.2.9 stripped a second pair of quotes before ParseFloat.
			if bj.Type == bytejson.TpCodeString {
				s := bj.GetString()
				if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
					f, err = strconv.ParseFloat(string(s[1:len(s)-1]), 64)
					ok = err == nil
				}
			}
			if !ok {
				err = jsonCastErr(ctx, target.Oid)
			} else {
				value, err = release(f, target.Width, target.Scale)
			}
			if era == unknownJSONDecimal && ((err == nil) != (mainErr == nil) || err == nil && value != intermediate) {
				return moerr.NewNotSupported(ctx, "ambiguous historical JSON to DECIMAL conversion; verify the original table version before recomputing this value")
			}
		}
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
