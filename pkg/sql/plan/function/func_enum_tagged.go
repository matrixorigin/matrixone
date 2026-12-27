// Copyright 2021 - 2022 Matrix Origin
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

package function

import (
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/functionUtil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// A resolver decodes a constant definition once per batch and otherwise per
// row. Both assignment and display use it, including cross-domain assignment.
type enumDomainResolver struct {
	payload  vector.FunctionParameterWrapper[types.Varlena]
	tag      vector.FunctionParameterWrapper[int64]
	constant bool
	ready    bool
	members  types.EnumMembers
}

func newEnumDomainResolver(payload, tag *vector.Vector) enumDomainResolver {
	domain := enumDomainResolver{
		payload:  vector.GenerateFunctionStrParameter(payload),
		constant: payload.IsConst(),
	}
	if tag != nil {
		domain.tag = vector.GenerateFunctionFixedTypeParameter[int64](tag)
		domain.constant = domain.constant && tag.IsConst()
	}
	return domain
}

func (domain *enumDomainResolver) at(row uint64) (types.EnumMembers, error) {
	if domain.constant && domain.ready {
		return domain.members, nil
	}
	raw, payloadNull := domain.payload.GetStrValue(row)
	var tag int64
	var tagNull bool
	if domain.tag != nil {
		tag, tagNull = domain.tag.GetValue(row)
	}
	var members types.EnumMembers
	if !payloadNull && !tagNull {
		var err error
		members, err = decodeTaggedEnumDomain(raw, tag)
		if err != nil {
			return nil, err
		}
	}
	if domain.constant {
		domain.members, domain.ready = members, true
	}
	return members, nil
}

// A nil domain is SQL NULL; an empty non-nil domain is a legacy value.
type enumDomainRange func(start, end int, members types.EnumMembers) error

func evalTaggedEnumDomains(args []*vector.Vector, rows int, eval, indexed enumDomainRange) error {
	if rows == 0 {
		return nil
	}
	var tag *vector.Vector
	if len(args) > 2 {
		tag = args[2]
	}
	domain := newEnumDomainResolver(args[0], tag)
	if rows == 1 || domain.constant {
		members, err := domain.at(0)
		if err != nil {
			return err
		}
		if indexed != nil && rows >= enumValueIndexMinRows && len(members) >= enumValueIndexMinLabels {
			return indexed(0, rows, members)
		}
		return eval(0, rows, members)
	}
	for i := range rows {
		members, err := domain.at(uint64(i))
		if err != nil {
			return err
		}
		if err = eval(i, i+1, members); err != nil {
			return err
		}
	}
	return nil
}

func decodeTaggedEnumDomain(raw []byte, tag int64) (types.EnumMembers, error) {
	if uint64(tag) > math.MaxUint32 {
		return nil, moerr.NewInvalidInputNoCtxf("unsupported ENUM member encoding %d", tag)
	}
	if tag == int64(types.EnumEncodingLegacy) && len(raw) == 0 {
		return types.EnumMembers{}, nil
	}
	return types.DecodeEnumMembers(functionUtil.QuickBytesToStr(raw), uint32(tag))
}

func castTaggedEnumIndexToValue(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, rows int) error {
	values := vector.GenerateFunctionFixedTypeParameter[types.Enum](args[1])
	out := vector.MustFunctionResult[types.Varlena](result)
	return evalTaggedEnumDomains(args, rows, func(start, end int, members types.EnumMembers) error {
		if members == nil {
			return out.AppendMultiBytes(nil, true, end-start)
		}
		return appendEnumLabels(out, values, start, end, members)
	}, nil)
}

func appendEnumLabels(
	out *vector.FunctionResult[types.Varlena], values vector.FunctionParameterWrapper[types.Enum], start, end int, members types.EnumMembers,
) error {
	for i := start; i < end; i++ {
		ordinal, null := values.GetValue(uint64(i))
		var label string
		if !null && ordinal != 0 {
			if int(ordinal) > len(members) {
				return moerr.NewInternalErrorNoCtxf("parse MySQL enum failed: index %d overflow enum boundary [1, %d]", ordinal, len(members))
			}
			label = members[ordinal-1]
		}
		if err := out.AppendBytes(functionUtil.QuickStrToBytes(label), null); err != nil {
			return err
		}
	}
	return nil
}

// newLabelReader returns the execution of cast_index_to_value or
// cast_index_to_set_value for a definition that is a literal in the plan. It decodes
// the definition once for its executor and not for every call: ON DUPLICATE KEY
// UPDATE evaluates its expressions for one row at a time. It returns nil if f is
// another function or its definition is not a literal.
func newLabelReader(f *plan.Function) executeLogicOfOverload {
	fid, _ := DecodeOverloadID(f.GetFunc().GetObj())
	if fid != CAST_INDEX_TO_VALUE && fid != CAST_INDEX_TO_SET_VALUE || len(f.Args) < 2 {
		return nil
	}
	definition, ok := f.Args[0].GetLit().GetValue().(*plan.Literal_Sval)
	if !ok || f.Args[0].GetLit().Isnull {
		return nil
	}
	if fid == CAST_INDEX_TO_SET_VALUE {
		return (&setLabelReader{definition: definition.Sval}).eval
	}
	reader := &enumLabelReader{definition: definition.Sval}
	if len(f.Args) > 2 {
		tag, ok := f.Args[2].GetLit().GetValue().(*plan.Literal_I64Val)
		if !ok || f.Args[2].GetLit().Isnull {
			return nil
		}
		reader.tag = tag.I64Val
	}
	return reader.eval
}

type enumLabelReader struct {
	definition string
	tag        int64
	called     bool
	members    types.EnumMembers
}

func (reader *enumLabelReader) eval(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, rows int) error {
	if rows == 0 {
		return nil
	}
	values := vector.GenerateFunctionFixedTypeParameter[types.Enum](args[1])
	out := vector.MustFunctionResult[types.Varlena](result)
	if rows == 1 && !reader.called && reader.definition != "" && uint64(reader.tag) <= math.MaxUint32 {
		// This is the only call if the statement has one row. Finding one label
		// costs less than decoding all.
		reader.called = true
		if value, null := values.GetValue(0); !null && value != 0 {
			label, found, err := types.FindEnumMember(reader.definition, uint32(reader.tag), int(value))
			if err == nil && found {
				return out.AppendBytes(functionUtil.QuickStrToBytes(label), false)
			}
		}
	}
	if reader.members == nil {
		members, err := decodeTaggedEnumDomain(functionUtil.QuickStrToBytes(reader.definition), reader.tag)
		if err != nil {
			return err
		}
		reader.members = members
	}
	return appendEnumLabels(out, values, 0, rows, reader.members)
}

type setLabelReader struct {
	definition string
	parse      func(bits uint64) (string, error)
}

func (reader *setLabelReader) eval(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, rows int) error {
	values := vector.GenerateFunctionFixedTypeParameter[uint64](args[1])
	out := vector.MustFunctionResult[types.Varlena](result)
	for i := range uint64(rows) {
		bits, null := values.GetValue(i)
		var label string
		if !null {
			var err error
			if reader.parse == nil {
				if reader.parse, err = types.SetIndexParser(reader.definition); err != nil {
					return err
				}
			}
			if label, err = reader.parse(bits); err != nil {
				return err
			}
		}
		if err := out.AppendBytes(functionUtil.QuickStrToBytes(label), null); err != nil {
			return err
		}
	}
	return nil
}

func appendNullEnumOrdinals(out *vector.FunctionResult[types.Enum], count int) {
	for range count {
		out.AppendMustNull()
	}
}

func castTaggedEnumIndexValueToIndex(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, rows int) error {
	values := vector.GenerateFunctionFixedTypeParameter[uint16](args[1])
	out := vector.MustFunctionResult[types.Enum](result)
	ignore := statementIgnore(proc)
	return evalTaggedEnumDomains(args, rows, func(start, end int, members types.EnumMembers) error {
		if members == nil {
			appendNullEnumOrdinals(out, end-start)
			return nil
		}
		for i := start; i < end; i++ {
			value, null := values.GetValue(uint64(i))
			var ordinal types.Enum
			if !null {
				var err error
				ordinal, err = releasedEnumOrdinal(types.Enum(value), len(members), ignore)
				if err != nil {
					return err
				}
			}
			if err := out.Append(ordinal, null); err != nil {
				return err
			}
		}
		return nil
	}, nil)
}

// enumIgnoreFill is coalesce for two values of the same ENUM type: the stored
// value, or the fill value where it is NULL. Both are stored ENUM values
// already, so it applies no assignment rules and no checks (the empty error
// value 0 passes outside IGNORE too).
func enumIgnoreFill(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, rows int) error {
	values := vector.GenerateFunctionFixedTypeParameter[types.Enum](args[0])
	fills := vector.GenerateFunctionFixedTypeParameter[types.Enum](args[1])
	out := vector.MustFunctionResult[types.Enum](result)
	for i := uint64(0); i < uint64(rows); i++ {
		value, null := values.GetValue(i)
		if null {
			value, null = fills.GetValue(i)
		}
		if err := out.Append(value, null); err != nil {
			return err
		}
	}
	return nil
}

// EnumIgnoreFillOverloadID identifies enumIgnoreFill for plan
// expressions; the function has no SQL name.
func EnumIgnoreFillOverloadID() int64 {
	return encodeOverloadID(MO_ENUM_IGNORE_FILL, 0)
}

// Assignment and display share vector I/O. Each supplies its label matching
// and its behavior for a missing label. The lookup is borrowed for this range.
type enumTextOutput struct {
	values vector.FunctionParameterWrapper[types.Varlena]
	out    *vector.FunctionResult[types.Enum]
}

func (r *enumTextOutput) append(
	start, end int, members types.EnumMembers,
	lookup func(string) types.Enum,
	missing func(string, types.EnumMembers) (types.Enum, error),
) error {
	if members == nil {
		appendNullEnumOrdinals(r.out, end-start)
		return nil
	}
	for i := start; i < end; i++ {
		value, null := r.values.GetStrValue(uint64(i))
		if null {
			r.out.AppendMustNull()
			continue
		}
		name := functionUtil.QuickBytesToStr(value)
		ordinal := lookup(name)
		if ordinal == 0 {
			var err error
			ordinal, err = missing(name, members)
			if err != nil {
				return err
			}
		}
		r.out.AppendMustValue(ordinal)
	}
	return nil
}

// Released assignments match labels case-insensitively before trying a number.
func castTaggedEnumValueToIndex(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, rows int) error {
	ignore := statementIgnore(proc)
	r := enumTextOutput{
		values: vector.GenerateFunctionStrParameter(args[1]),
		out:    vector.MustFunctionResult[types.Enum](result),
	}
	missing := func(name string, members types.EnumMembers) (types.Enum, error) {
		return releasedEnumNumericText(name, members, ignore)
	}
	return evalTaggedEnumDomains(args, rows, func(start, end int, members types.EnumMembers) error {
		return r.append(start, end, members, func(name string) types.Enum {
			return types.Enum(slices.IndexFunc(members, func(member string) bool { return strings.EqualFold(member, name) }) + 1)
		}, missing)
	}, func(start, end int, members types.EnumMembers) error {
		return r.append(start, end, members, newEnumValueIndex(members).lookupRaw, missing)
	})
}

// EnumDisplayToIndex reconstructs an ordinal from the original display bytes.
// An empty display without a matching member denotes the zero ordinal.
func EnumDisplayToIndex(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, rows int) error {
	r := enumTextOutput{
		values: vector.GenerateFunctionStrParameter(args[1]),
		out:    vector.MustFunctionResult[types.Enum](result),
	}
	missing := func(name string, _ types.EnumMembers) (types.Enum, error) {
		if name != "" {
			return 0, moerr.NewInternalErrorNoCtxf("ENUM display value %q is not in its source domain", name)
		}
		return 0, nil
	}
	return evalTaggedEnumDomains(args, rows, func(start, end int, members types.EnumMembers) error {
		return r.append(start, end, members, func(name string) types.Enum { return types.Enum(slices.Index(members, name) + 1) }, missing)
	}, func(start, end int, members types.EnumMembers) error {
		exact := make(map[string]types.Enum, len(members))
		for i, member := range members {
			if _, exists := exact[member]; !exists {
				exact[member] = types.Enum(i + 1)
			}
		}
		return r.append(start, end, members, func(name string) types.Enum { return exact[name] }, missing)
	})
}

// The public two- and three-argument overloads use a base-zero integer after
// label matching. Four-argument column assignment uses the declared domain.
func releasedEnumNumericText(name string, members types.EnumMembers, ignore bool) (types.Enum, error) {
	n, err := strconv.ParseUint(name, 0, 64)
	if err == nil {
		return releasedEnumOrdinal(types.Enum(n), len(members), ignore)
	}
	if ignore {
		return 0, nil
	}
	return 0, moerr.NewInternalErrorNoCtxf("convert to MySQL enum failed: item %s is not in enum %v", name, members)
}

func releasedEnumOrdinal(ordinal types.Enum, count int, ignore bool) (types.Enum, error) {
	if ordinal != 0 && int(ordinal) <= count {
		return ordinal, nil
	}
	if ignore {
		return 0, nil
	}
	return 0, moerr.NewInternalErrorNoCtxf("convert to MySQL enum failed: number %d overflow enum boundary [1, %d]", ordinal, count)
}
