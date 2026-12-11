// Copyright 2024 Matrix Origin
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

package external

import (
	"cmp"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func dateLiteralText(d types.Date) string {
	if d == types.ZeroDate {
		return "0000-00-00"
	}
	return d.String()
}

// Bind once per statement. Only a bare column compared with constants in
// an executable text/date domain reaches this evaluator. Paths and HMS
// partitions use the same value parser as the external column reader.
func bindTypedPartitionComparison(pred PartitionPredicate, args []*plan.Expr) func(string, tree.HivePartColType) MatchResult {
	if len(args) < 2 || len(pred.Values) == 0 {
		return nil
	}
	column := args[0]
	if column.GetCol() == nil {
		column = args[1]
	}
	if column.GetCol() == nil {
		return nil
	}
	if types.T(column.Typ.Id) != types.T_date && !partitionTextType(types.T(column.Typ.Id)) {
		return nil
	}
	// SQL IN wraps its constants in a tuple; the wrapper type is T_tuple.
	// Use the executable element type, validated by tryExtractIn.
	operandTypes := make([]plan.Type, 0, len(args))
	for _, arg := range args {
		if v := arg.GetVec(); v != nil {
			if v.IsSerialized || len(v.Data) < 1+types.TSize {
				return nil
			}
			typ, err := types.DecodeTypeChecked(v.Data[1 : 1+types.TSize])
			if err != nil {
				return nil
			}
			operandTypes = append(operandTypes, typ.PlanType())
		} else if l := arg.GetList(); l != nil {
			for _, item := range l.List {
				operandTypes = append(operandTypes, item.Typ)
			}
		} else {
			operandTypes = append(operandTypes, arg.Typ)
		}
	}
	if types.T(column.Typ.Id) == types.T_date {
		for _, t := range operandTypes {
			if types.T(t.Id) != types.T_date {
				return nil
			}
		}
		dates := make([]types.Date, 0, len(pred.Values))
		for _, value := range pred.Values {
			d, err := types.ParseDateCast(value)
			if err != nil {
				return nil
			}
			dates = append(dates, d)
		}
		var members map[types.Date]struct{}
		if pred.Op == PartOpIn {
			members = make(map[types.Date]struct{}, len(dates))
			for _, d := range dates {
				members[d] = struct{}{}
			}
		}
		return func(raw string, declared tree.HivePartColType) MatchResult {
			if types.T(declared.Id) != types.T_date {
				return MatchUnknown
			}
			if raw == HiveDefaultPartition {
				return boundPartitionNull(declared)
			}
			date, err := types.ParseDateCast(raw)
			if err != nil {
				return MatchUnknown
			}
			if members != nil {
				if _, ok := members[date]; ok {
					return MatchTrue
				}
				return MatchFalse
			}
			return matchBoundPartition(pred.Op, date, dates, cmp.Compare[types.Date])
		}
	}
	// Scalar comparison and BETWEEN use the type of the first operand.
	// Reject implicit numeric coercions and non-text bound operands.
	for _, t := range operandTypes {
		if !partitionTextType(types.T(t.Id)) {
			return nil
		}
	}
	domain := types.NewWithCharset(types.T(args[0].Typ.Id), args[0].Typ.Width, args[0].Typ.Scale, uint8(args[0].Typ.Charset))
	if pred.Op == PartOpIn {
		// An IN list can carry a different native collation. Keep that
		// expression as a residual unless its comparison domain is certain.
		for _, t := range operandTypes[1:] {
			if types.IsUnicodeCollation(uint8(t.Charset)) && t.Charset != column.Typ.Charset {
				return nil
			}
			if types.T(t.Id) == types.T_char {
				domain.Oid = types.T_char
			}
		}
	}
	var members map[string]struct{}
	key := func(s string) string {
		if domain.Oid == types.T_char {
			s = strings.TrimRight(s, " ")
		}
		if types.IsUnicodeCollation(domain.Charset) {
			return string(types.CollationKeyOrOriginal(domain.Charset, []byte(s)))
		}
		return s
	}
	if pred.Op == PartOpIn {
		members = make(map[string]struct{}, len(pred.Values))
		for _, v := range pred.Values {
			members[key(v)] = struct{}{}
		}
	}
	compare := func(a, b string) int { return types.CompareStringValues(domain, []byte(a), []byte(b)) }
	return func(raw string, declared tree.HivePartColType) MatchResult {
		if declared.Id != column.Typ.Id || declared.Charset != column.Typ.Charset {
			return MatchUnknown
		}
		if raw == HiveDefaultPartition {
			return boundPartitionNull(declared)
		}
		if members != nil {
			if _, ok := members[key(raw)]; ok {
				return MatchTrue
			}
			return MatchFalse
		}
		return matchBoundPartition(pred.Op, raw, pred.Values, compare)
	}
}

// A NULL comparison cannot pass WHERE. Keep invalid NOT NULL partitions
// for the reader's constraint check.
func boundPartitionNull(declared tree.HivePartColType) MatchResult {
	if declared.NullAbility {
		return MatchFalse
	}
	return MatchUnknown
}

func partitionTextType(t types.T) bool {
	return t == types.T_char || t == types.T_varchar || t == types.T_text
}

func matchBoundPartition[T any](op PartitionOp, value T, literals []T, compare func(T, T) int) MatchResult {
	ok := false
	switch op {
	case PartOpEq, PartOpIn:
		for _, lit := range literals {
			if compare(value, lit) == 0 {
				return MatchTrue
			}
		}
	case PartOpLt:
		ok = compare(value, literals[0]) < 0
	case PartOpLe:
		ok = compare(value, literals[0]) <= 0
	case PartOpGt:
		ok = compare(value, literals[0]) > 0
	case PartOpGe:
		ok = compare(value, literals[0]) >= 0
	case PartOpBetween:
		ok = compare(value, literals[0]) >= 0 && compare(value, literals[1]) <= 0
	default:
		return MatchUnknown
	}
	if ok {
		return MatchTrue
	}
	return MatchFalse
}
