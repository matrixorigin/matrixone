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
	"bytes"
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/functionUtil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// enumGeneralCIKey is a transient PAD SPACE equality key; storage and index
// keys keep the original ENUM ordinal.
func enumGeneralCIKey(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, rows int) error {
	input := vector.GenerateFunctionStrParameter(args[0])
	out := vector.MustFunctionResult[types.Varlena](result)
	var scratch []byte
	for row := range rows {
		value, null := input.GetStrValue(uint64(row))
		scratch = scratch[:0]
		if !null {
			if len(value) > math.MaxInt/4 {
				return moerr.NewInvalidInputNoCtx("ENUM comparison key is too large")
			}
			scratch = collation.AppendGeneralCIKey(scratch, bytes.TrimRight(value, " "))
		}
		if err := out.AppendBytes(scratch, null); err != nil {
			return err
		}
	}
	return nil
}

// enumGeneralCICompare uses PAD SPACE order, which cannot be obtained by
// lexicographically ordering the unpadded equality keys above.
func enumGeneralCICompare(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, rows int) error {
	left := vector.GenerateFunctionStrParameter(args[0])
	right := vector.GenerateFunctionStrParameter(args[1])
	out := vector.MustFunctionResult[int64](result)
	for row := range rows {
		l, lNull := left.GetStrValue(uint64(row))
		r, rNull := right.GetStrValue(uint64(row))
		var comparison int64
		if !lNull && !rNull {
			comparison = int64(collation.CompareGeneralCI(l, r))
		}
		if err := out.Append(comparison, lNull || rNull); err != nil {
			return err
		}
	}
	return nil
}

// enumAssignmentTarget keeps a decoded definition and, when worthwhile, a
// lookup index for a single batch. Dynamic definition inputs are resolved per row.
type enumAssignmentTarget struct {
	domain     enumDomainResolver
	identities vector.FunctionParameterWrapper[int64]
	constant   bool
	rows       int
	ready      bool
	lookup     types.EnumLookup
	present    bool
}

func newEnumAssignmentTarget(args []*vector.Vector, rows int) enumAssignmentTarget {
	domain := newEnumDomainResolver(args[0], args[2])
	return enumAssignmentTarget{
		domain: domain, identities: vector.GenerateFunctionFixedTypeParameter[int64](args[3]),
		constant: domain.constant && args[3].IsConst(), rows: rows,
	}
}

func (target *enumAssignmentTarget) at(row uint64) (*types.EnumLookup, error) {
	if target.constant && target.ready {
		if target.present {
			return &target.lookup, nil
		}
		return nil, nil
	}
	identity, identityNull := target.identities.GetValue(row)
	target.lookup, target.present = types.EnumLookup{}, false
	if !identityNull {
		members, err := target.domain.at(row)
		if err != nil {
			return nil, err
		}
		if members != nil {
			if identity < 0 || uint64(identity) > math.MaxUint32 {
				return nil, moerr.NewInvalidInputNoCtxf("unsupported ENUM collation %d", identity)
			}
			indexed := target.constant && target.rows >= enumValueIndexMinRows && len(members) >= enumValueIndexMinLabels
			target.lookup, err = types.NewEnumLookup(members, uint32(identity), indexed)
			if err != nil {
				return nil, err
			}
			target.present = true
		}
	}
	if target.constant {
		target.ready = true
	}
	if target.present {
		return &target.lookup, nil
	}
	return nil, nil
}

func assignEnumLabel(lookup *types.EnumLookup, value string, proc *process.Process, warnings *process.WarningAccumulator) (types.Enum, error) {
	ordinal, truncated, err := lookup.Assign(value)
	if err == nil && truncated {
		err = recordEnumSetTruncation(proc, warnings, allowEnumSetAdjustment(proc), "ENUM", value)
	}
	return ordinal, err
}

func castCollatedEnumValueToIndex(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, rows int) error {
	target := newEnumAssignmentTarget(args, rows)
	values := vector.GenerateFunctionStrParameter(args[1])
	out := vector.MustFunctionResult[types.Enum](result)
	var warnings process.WarningAccumulator
	defer warnings.Reset()
	for i := range rows {
		value, null := values.GetStrValue(uint64(i))
		if null {
			if err := out.Append(0, true); err != nil {
				return err
			}
			continue
		}
		lookup, err := target.at(uint64(i))
		if err != nil {
			return err
		}
		if lookup == nil {
			if err := out.Append(0, true); err != nil {
				return err
			}
			continue
		}
		ordinal, err := assignEnumLabel(lookup, functionUtil.QuickBytesToStr(value), proc, &warnings)
		if err != nil {
			return err
		}
		if err = out.Append(ordinal, false); err != nil {
			return err
		}
	}
	warnings.Flush(proc)
	return nil
}

// A source ordinal is interpreted in its own domain before target assignment.
// Zero is preserved as the error member and never confused with an empty label.
func castEnumToEnum(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, rows int) error {
	target := newEnumAssignmentTarget(args, rows)
	source := newEnumDomainResolver(args[4], args[5])
	values := vector.GenerateFunctionFixedTypeParameter[types.Enum](args[1])
	out := vector.MustFunctionResult[types.Enum](result)
	var warnings process.WarningAccumulator
	defer warnings.Reset()
	for i := range rows {
		value, null := values.GetValue(uint64(i))
		if null {
			if err := out.Append(0, true); err != nil {
				return err
			}
			continue
		}
		lookup, err := target.at(uint64(i))
		if err != nil {
			return err
		}
		members, err := source.at(uint64(i))
		if err != nil {
			return err
		}
		if lookup == nil || members == nil {
			if err := out.Append(0, true); err != nil {
				return err
			}
			continue
		}
		var ordinal types.Enum
		if value != 0 {
			label, err := members.Value(value)
			if err != nil {
				return err
			}
			ordinal, err = assignEnumLabel(lookup, label, proc, &warnings)
			if err != nil {
				return err
			}
		}
		if err = out.Append(ordinal, false); err != nil {
			return err
		}
	}
	warnings.Flush(proc)
	return nil
}

// A typed tuple extraction already contains an ordinal in the declared domain.
// Preserve it, including zero, while rejecting corrupt nonzero values.
func validateEnumOrdinal(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, rows int) error {
	domain := newEnumDomainResolver(args[0], args[2])
	values := vector.GenerateFunctionFixedTypeParameter[types.Enum](args[1])
	out := vector.MustFunctionResult[types.Enum](result)
	for i := range rows {
		value, null := values.GetValue(uint64(i))
		if null {
			if err := out.Append(0, true); err != nil {
				return err
			}
			continue
		}
		members, err := domain.at(uint64(i))
		if err != nil {
			return err
		}
		if members == nil {
			if err := out.Append(0, true); err != nil {
				return err
			}
			continue
		}
		if int(value) > len(members) {
			return moerr.NewInvalidInputNoCtxf("ENUM ordinal %d outside [0, %d]", value, len(members))
		}
		if err := out.Append(value, false); err != nil {
			return err
		}
	}
	return nil
}

func castTaggedIntegerToEnum[T uint16 | uint64 | int64](args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, rows int) error {
	domain := newEnumDomainResolver(args[0], args[2])
	values := vector.GenerateFunctionFixedTypeParameter[T](args[1])
	out := vector.MustFunctionResult[types.Enum](result)
	var warnings process.WarningAccumulator
	defer warnings.Reset()
	for i := range rows {
		value, null := values.GetValue(uint64(i))
		if null {
			if err := out.Append(0, true); err != nil {
				return err
			}
			continue
		}
		members, err := domain.at(uint64(i))
		if err != nil {
			return err
		}
		if members == nil {
			if err := out.Append(0, true); err != nil {
				return err
			}
			continue
		}
		var ordinal types.Enum
		if uint64(value) == 0 || uint64(value) > uint64(len(members)) {
			if err := recordEnumSetTruncation(proc, &warnings, allowEnumSetAdjustment(proc), "ENUM", value); err != nil {
				return err
			}
		} else {
			ordinal = types.Enum(value)
		}
		if err = out.Append(ordinal, false); err != nil {
			return err
		}
	}
	warnings.Flush(proc)
	return nil
}
