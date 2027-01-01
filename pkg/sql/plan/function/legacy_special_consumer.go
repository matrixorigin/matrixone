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

	"github.com/matrixorigin/matrixone/pkg/container/types"
)

type legacySpecialConsumerContextKey struct{}
type legacyTimestampAddSecondContextKey struct{}
type legacyDecimalIntegerDivContextKey struct{}
type unixTimestampBindingKey struct{}
type legacyPowerContextKey struct{}

type v42TableDumpBindingKey struct{}

// WithV42TableDumpBinding selects published v4.2 coercions and overloads
// when rebinding a stored definition for table dump verification.
func WithV42TableDumpBinding(ctx context.Context) context.Context {
	return context.WithValue(ctx, v42TableDumpBindingKey{}, true)
}

func V42TableDumpBinding(ctx context.Context) bool {
	return ctx != nil && ctx.Value(v42TableDumpBindingKey{}) != nil
}

type legacyBinaryContextKey struct{}

// WithLegacyBinaryForTableDump selects the released unary BINARY overload only
// while verifying a persisted SQL origin in DUMP/LOAD. Fresh DDL and ordinary
// query binding always use the current overload.
func WithLegacyBinaryForTableDump(ctx context.Context) context.Context {
	return context.WithValue(ctx, legacyBinaryContextKey{}, true)
}

// LegacyBinaryForTableDump reports whether this candidate is reconstructing a
// released unary BINARY expression for DUMP/LOAD verification.
func LegacyBinaryForTableDump(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	legacy, _ := ctx.Value(legacyBinaryContextKey{}).(bool)
	return legacy
}

// WithLegacyPowerForTableDump selects the released POW and decimal literal
// bindings only while verifying an expression's SQL origin in DUMP/LOAD.
func WithLegacyPowerForTableDump(ctx context.Context) context.Context {
	return context.WithValue(ctx, legacyPowerContextKey{}, true)
}

// LegacyPowerForTableDump reports whether DUMP/LOAD is reconstructing a
// released POW expression and its numeric literal bindings.
func LegacyPowerForTableDump(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	legacy, _ := ctx.Value(legacyPowerContextKey{}).(bool)
	return legacy
}

type persistedRadixContextKey struct{}

// WithPersistedRadixBinding scopes explicit radix-to-DECIMAL binding to the
// owner of the stored SQL text or the archive expression being verified.
func WithPersistedRadixBinding(ctx context.Context, legacy bool) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, persistedRadixContextKey{}, legacy)
}

// LegacyPersistedRadixBinding reports the historical coefficient policy.
// Direct SQL and newly authored definitions use the magnitude by default.
func LegacyPersistedRadixBinding(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	legacy, _ := PersistedRadixBinding(ctx)
	return legacy
}

func PersistedRadixBinding(ctx context.Context) (legacy, present bool) {
	if ctx != nil {
		legacy, present = ctx.Value(persistedRadixContextKey{}).(bool)
	}
	return
}

// PeriodBinding selects a complete pair of argument and execution policies.
// Only dump verification reproduces historical NOT NULL annotations. Reparsed
// SQL definitions must still admit a NULL result from either kernel.
type PeriodBinding uint8

const (
	PeriodBindingCurrent PeriodBinding = iota
	periodBindingLegacyDefinition
	PeriodBindingPreMain
	PeriodBindingV42
	PeriodBindingV42Dev
)

type periodBindingKey struct{}
type periodBindingProbeKey struct{}

// WithPeriodBindingProbe records PERIOD resolution even when an expression
// later folds into a constant (for example a LIST partition bound).
func WithPeriodBindingProbe(ctx context.Context, resolved *bool) context.Context {
	return context.WithValue(ctx, periodBindingProbeKey{}, resolved)
}

// UsesReleasedArguments reports whether the binding uses the original seven
// physical signatures with ordinary casts instead of integer parameters.
func (binding PeriodBinding) UsesReleasedArguments() bool {
	switch binding {
	case periodBindingLegacyDefinition, PeriodBindingV42, PeriodBindingV42Dev:
		return true
	}
	return false
}

func WithPeriodBinding(ctx context.Context, binding PeriodBinding) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, periodBindingKey{}, binding)
}

func PeriodBindingFromContext(ctx context.Context) PeriodBinding {
	if ctx == nil {
		return PeriodBindingCurrent
	}
	binding, _ := ctx.Value(periodBindingKey{}).(PeriodBinding)
	return binding
}

// WithPersistedPeriodBinding scopes both argument and execution policy to one
// stored SQL body. Markerless definitions keep the released signatures and
// conversions; the current marker selects the integer parameter contract.
func WithPersistedPeriodBinding(ctx context.Context, legacy bool) context.Context {
	if legacy {
		return WithPeriodBinding(ctx, periodBindingLegacyDefinition)
	}
	return WithPeriodBinding(ctx, PeriodBindingCurrent)
}

// WithBoundPeriodBinding keeps a prepared call in the body owner's epoch
// when EXECUTE resolves the argument types outside that binding scope.
func WithBoundPeriodBinding(ctx context.Context, boundOverload int64) context.Context {
	if !IsPeriodOverload(boundOverload) {
		return ctx
	}
	_, slot := DecodeOverloadID(boundOverload)
	return WithPersistedPeriodBinding(ctx, slot < PeriodCurrentOverload)
}

type persistedPowerContextKey struct{}

// WithPersistedPowerBinding scopes POW binding to one stored SQL definition.
func WithPersistedPowerBinding(ctx context.Context, legacy bool) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, persistedPowerContextKey{}, legacy)
}

// WithBoundPowerBinding preserves the definition's POW semantics when a
// prepared call is resolved again against its execution-time argument types.
// Both variants share a signature and still require normal argument coercion.
func WithBoundPowerBinding(ctx context.Context, boundOverload int64) context.Context {
	fid, overload := DecodeOverloadID(boundOverload)
	if fid != POW || (overload != 0 && overload != powerNullOnNonFiniteOverload) {
		return ctx
	}
	legacy := overload == 0
	if legacyPersistedPowerBinding(ctx) == legacy {
		return ctx
	}
	return WithPersistedPowerBinding(ctx, legacy)
}

func legacyPersistedPowerBinding(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	legacy, _ := ctx.Value(persistedPowerContextKey{}).(bool)
	return legacy
}

// UnixTimestampBinding selects one complete registry when verifying a
// persisted expression. Ordinary queries always use the current registry.
type UnixTimestampBinding uint8

const (
	UnixTimestampCurrent UnixTimestampBinding = iota
	UnixTimestampBeforeBounds
	UnixTimestampBeforeDatetime
	UnixTimestampV42
)

func WithUnixTimestampBinding(ctx context.Context, binding UnixTimestampBinding) context.Context {
	return context.WithValue(ctx, unixTimestampBindingKey{}, binding)
}

func UnixTimestampBindingFromContext(ctx context.Context) UnixTimestampBinding {
	binding, _ := ctx.Value(unixTimestampBindingKey{}).(UnixTimestampBinding)
	return binding
}

// WithLegacySpecialConsumers is only for validating pre-migration catalog
// expressions against their SQL origin in table DUMP/LOAD. It must never be
// used for new DDL or ordinary query binding.
func WithLegacySpecialConsumers(ctx context.Context) context.Context {
	return WithLegacyDecimalIntegerDiv(context.WithValue(ctx, legacySpecialConsumerContextKey{}, true))
}

// LegacySpecialConsumers reports whether dump origin validation is using
// pre-migration execution signatures. It must not affect normal SQL binding.
func LegacySpecialConsumers(ctx context.Context) bool {
	value, _ := ctx.Value(legacySpecialConsumerContextKey{}).(bool)
	return value
}

// WithLegacyTimestampAddSecond reconstructs pre-fractional TIMESTAMPADD trees
// only while verifying persisted SQL origins. Other consumer migrations remain
// current so definitions authored between migrations can still be verified.
func WithLegacyTimestampAddSecond(ctx context.Context) context.Context {
	return context.WithValue(ctx, legacyTimestampAddSecondContextKey{}, true)
}

func LegacyTimestampAddSecond(ctx context.Context) bool {
	value, _ := ctx.Value(legacyTimestampAddSecondContextKey{}).(bool)
	return value
}

func legacySpecialConsumerCheck(id int32, overloads []overload, inputs []types.Type) (checkResult, bool) {
	switch id {
	case FORMAT:
		return legacyFormatCheck(overloads[:FormatIntegerPrecisionOverload], inputs), true
	case MAKEDATE:
		return fixedTypeMatch(overloads[:MakeDateIntegerOverload], inputs), true
	case MAKETIME:
		return legacyMakeTimeCheck(overloads[:MakeTimeIntegerFloatOverload], inputs), true
	default:
		return checkResult{}, false
	}
}

// Keep the pre-migration FORMAT type checker byte-for-byte in behavior: dump
// verification compares the entire bound tree, including implicit CAST types.
func legacyFormatCheck(overloads []overload, inputs []types.Type) checkResult {
	if len(inputs) < 2 || len(inputs) > 3 {
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}
	if inputs[0].IsNumeric() {
		index := len(inputs) - 2
		targets := append([]types.Type(nil), inputs...)
		needsCast := false
		for i := 1; i < len(targets); i++ {
			if targets[i].Oid.IsMySQLString() {
				continue
			}
			targets[i] = formattedScalarStringType(targets[i])
			SetTargetScaleFromSource(&inputs[i], &targets[i])
			needsCast = true
		}
		if needsCast {
			return newCheckResultWithCast(index, targets)
		}
		return newCheckResultWithSuccess(index)
	}
	if inputs[0].Oid.IsDateRelate() {
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}
	return fixedTypeMatch(overloads, inputs)
}

// Historical mixed-domain MAKETIME overload selection is used only to prove
// the SQL origin of an already persisted execution tree.
func legacyMakeTimeCheck(overloads []overload, inputs []types.Type) checkResult {
	if len(inputs) != 3 {
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}
	exactSecond := isMakeTimeTextType(inputs[2].Oid) || inputs[2].Oid.IsDecimal()
	exactHour := inputs[0].Oid.IsDecimal()
	exactMinute := inputs[1].Oid.IsDecimal()
	if !isMakeTimeTextType(inputs[0].Oid) && !isMakeTimeTextType(inputs[1].Oid) && !exactHour && !exactMinute && !exactSecond {
		return fixedTypeMatch(overloads, inputs)
	}
	targetOids := []types.T{types.T_float64, types.T_float64, types.T_float64}
	if isMakeTimeTextType(inputs[0].Oid) {
		targetOids[0] = types.T_varchar
	} else if exactHour {
		if inputs[0].Oid == types.T_decimal256 {
			targetOids[0] = types.T_decimal256
		} else {
			targetOids[0] = types.T_decimal128
		}
	}
	if isMakeTimeTextType(inputs[1].Oid) {
		targetOids[1] = types.T_varchar
	} else if exactMinute {
		if inputs[1].Oid == types.T_decimal256 {
			targetOids[1] = types.T_decimal256
		} else {
			targetOids[1] = types.T_decimal128
		}
	}
	if exactSecond {
		targetOids[2] = types.T_varchar
	}
	status, _ := tryToMatch(inputs, targetOids)
	if status == matchFailed {
		return fixedTypeMatch(overloads, inputs)
	}
	for i, ov := range overloads {
		if len(ov.args) != len(targetOids) || ov.args[0] != targetOids[0] || ov.args[1] != targetOids[1] || ov.args[2] != targetOids[2] {
			continue
		}
		if status == matchDirectly && !exactSecond {
			return newCheckResultWithSuccess(i)
		}
		targets := make([]types.Type, len(inputs))
		for j := range targets {
			if inputs[j].Oid == targetOids[j] {
				targets[j] = inputs[j]
			} else {
				targets[j] = targetOids[j].ToType()
				SetTargetScaleFromSource(&inputs[j], &targets[j])
			}
		}
		if exactSecond {
			if inputs[2].Oid.IsDecimal() {
				targets[2].Scale = inputs[2].Scale
			} else {
				targets[2].Scale = -1
			}
		}
		return newCheckResultWithCast(i, targets)
	}
	return newCheckResultWithFailure(failedFunctionParametersWrong)
}

// WithLegacyDecimalIntegerDiv verifies catalog trees from before main's v121
// migration. Fractional TIMESTAMPADD was also unavailable in that published era.
func WithLegacyDecimalIntegerDiv(ctx context.Context) context.Context {
	return WithLegacyTimestampAddSecond(context.WithValue(ctx, legacyDecimalIntegerDivContextKey{}, true))
}

func LegacyDecimalIntegerDiv(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	value, _ := ctx.Value(legacyDecimalIntegerDivContextKey{}).(bool)
	return value
}

// legacyIntegerDivCheck retains the pre-v121 overload and physical cast contract.
// Normal binding shares this fallback after its unsigned DECIMAL case.
func legacyIntegerDivCheck(inputs []types.Type) checkResult {
	if len(inputs) == 2 {
		if t1, t2, ok := integerDivBitTypes(inputs[0], inputs[1]); ok {
			if inputs[0].Eq(t1) && inputs[1].Eq(t2) {
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithCast(0, []types.Type{t1, t2})
		}
		// Keep same-domain operands unchanged where possible.
		if integerDivOperatorSupports(inputs[0], inputs[1]) {
			return newCheckResultWithSuccess(0)
		}
		if t1, t2, ok := integerDivUnsignedMixedTypes(inputs[0], inputs[1]); ok {
			if inputs[0].Eq(t1) && inputs[1].Eq(t2) {
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithCast(0, []types.Type{t1, t2})
		}
		if t1, t2, ok := integerDivExactTypes(inputs[0], inputs[1]); ok {
			if inputs[0].Eq(t1) && inputs[1].Eq(t2) {
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithCast(0, []types.Type{t1, t2})
		}
		if t1, t2, ok := integerDivStringTypes(inputs[0], inputs[1]); ok {
			return newCheckResultWithCast(0, []types.Type{t1, t2})
		}
		// Then check with type casting
		has, t1, t2 := fixedTypeCastRule2(inputs[0], inputs[1])
		if has && integerDivOperatorSupports(t1, t2) {
			return newCheckResultWithCast(0, []types.Type{t1, t2})
		}
	}
	return newCheckResultWithFailure(failedFunctionParametersWrong)
}

type legacyTemporalNullabilityContextKey struct{}

// WithLegacyTemporalNullability reconstructs pre-8dd catalog binding metadata.
// Execution conversions and ordinary query binding retain current semantics.
func WithLegacyTemporalNullability(ctx context.Context) context.Context {
	return context.WithValue(ctx, legacyTemporalNullabilityContextKey{}, true)
}

// LegacyTemporalNullability reports the private dump-origin binding epoch.
func LegacyTemporalNullability(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	value, _ := ctx.Value(legacyTemporalNullabilityContextKey{}).(bool)
	return value
}

type legacyTimeNullabilityContextKey struct{}

// WithLegacyTimeNullability reconstructs the post-8dd TIME binding metadata
// from before the row-local NULL synthesis change. DATE and CAST keep their
// current inference; only the TIME() string overloads restore NOT NULL.
func WithLegacyTimeNullability(ctx context.Context) context.Context {
	return context.WithValue(ctx, legacyTimeNullabilityContextKey{}, true)
}

// LegacyTimeNullability reports the private dump-origin intermediate TIME
// binding era.
func LegacyTimeNullability(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	value, _ := ctx.Value(legacyTimeNullabilityContextKey{}).(bool)
	return value
}

type legacyTimeDurationKey struct{}

// WithLegacyTimeDuration replays saved bindings independently of nullability.
func WithLegacyTimeDuration(ctx context.Context) context.Context {
	return context.WithValue(ctx, legacyTimeDurationKey{}, true)
}

func LegacyTimeDuration(ctx context.Context) bool {
	return ctx != nil && ctx.Value(legacyTimeDurationKey{}) == true
}

type legacyIncompleteTemporalStringsContextKey struct{}

// WithLegacyIncompleteTemporalStrings reconstructs complete pre-migration
// catalog origins only during DUMP/LOAD verification; never ordinary binding.
func WithLegacyIncompleteTemporalStrings(ctx context.Context) context.Context {
	return context.WithValue(ctx, legacyIncompleteTemporalStringsContextKey{}, true)
}

func LegacyIncompleteTemporalStrings(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	enabled, _ := ctx.Value(legacyIncompleteTemporalStringsContextKey{}).(bool)
	return enabled
}

func legacyIncompleteTemporalCheck(ctx context.Context, id int32, overloads []overload, inputs []types.Type) (checkResult, bool) {
	if !LegacyIncompleteTemporalStrings(ctx) {
		return checkResult{}, false
	}
	count := 0
	switch id {
	case DATE_FORMAT:
		count = 2
	case DATEDIFF, TO_DAYS, TO_SECONDS:
		count = 1
	case DAYOFWEEK:
		count = 3
	case WEEK:
		count = 4
	default:
		return checkResult{}, false
	}
	return fixedTypeMatch(overloads[:count], inputs), true
}

type storedUnaryOperandBindingContextKey struct{}

// WithStoredUnaryOperandBinding keeps the 8-bit operand that a unary sign takes
// from ENUM, TEXT, BLOB, BINARY and VARBINARY in an expression stored with a table
// (DEFAULT, ON UPDATE, generated column, CHECK, index, partition). DUMP/LOAD
// binds the SQL text of a stored expression again and requires the same tree,
// so a wider operand needs a binding era there (#35530). Queries never use it.
// TRIM keeps overload 0 in these expressions for the same reason.
func WithStoredUnaryOperandBinding(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, storedUnaryOperandBindingContextKey{}, true)
}

func storedUnaryOperandBinding(ctx context.Context) bool {
	return ctx != nil && ctx.Value(storedUnaryOperandBindingContextKey{}) != nil
}

type boundTrimOverloadContextKey struct{}

// WithBoundTrimBinding preserves a TRIM call's overload when its arguments
// are resolved again against new types.
func WithBoundTrimBinding(ctx context.Context, boundOverload int64) context.Context {
	fid, overload := DecodeOverloadID(boundOverload)
	if fid != TRIM || (overload != 0 && overload != trimLeadingFirstOverload) {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, boundTrimOverloadContextKey{}, overload)
}

func trimBindingOverload(ctx context.Context) int {
	if ctx != nil {
		if overload, ok := ctx.Value(boundTrimOverloadContextKey{}).(int32); ok {
			return int(overload)
		}
	}
	if storedUnaryOperandBinding(ctx) {
		return 0
	}
	return trimLeadingFirstOverload
}
