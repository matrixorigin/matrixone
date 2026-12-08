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
	if types.T(column.Typ.Id) == types.T_date {
		for _, arg := range args {
			if types.T(arg.Typ.Id) != types.T_date {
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
			return matchBoundPartition(pred.Op, date, dates, cmp.Compare[types.Date])
		}
	}
	if !partitionTextType(types.T(column.Typ.Id)) {
		return nil
	}
	// Scalar comparison and BETWEEN use the type of the first operand.
	// Reject implicit numeric coercions and non-text bound operands.
	for _, arg := range args {
		if !partitionTextType(types.T(arg.Typ.Id)) {
			return nil
		}
	}
	domain := types.NewWithCharset(types.T(args[0].Typ.Id), args[0].Typ.Width, args[0].Typ.Scale, uint8(args[0].Typ.Charset))
	if pred.Op == PartOpIn {
		// IN may choose the tuple's native Unicode identity. Validate the
		// serialized vector's identity before using its literals for pruning.
		tuple := args[1].Typ
		if v := args[1].GetVec(); v != nil {
			if len(v.Data) < 1+types.TSize {
				return nil
			}
			typ := types.DecodeType(v.Data[1 : 1+types.TSize])
			tuple.Charset, tuple.Id = uint32(typ.Charset), int32(typ.Oid)
		}
		if types.IsUnicodeCollation(uint8(tuple.Charset)) && tuple.Charset != column.Typ.Charset {
			return nil
		}
		if types.T(tuple.Id) == types.T_char {
			domain.Oid = types.T_char
		}
	}
	compare := func(a, b string) int {
		if pred.Op == PartOpIn && domain.Oid == types.T_char {
			a, b = strings.TrimRight(a, " "), strings.TrimRight(b, " ")
		}
		return types.CompareStringValues(domain, []byte(a), []byte(b))
	}
	return func(raw string, declared tree.HivePartColType) MatchResult {
		if !partitionTextType(types.T(declared.Id)) || declared.Charset != column.Typ.Charset {
			return MatchUnknown
		}
		if raw == HiveDefaultPartition {
			return boundPartitionNull(declared)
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
