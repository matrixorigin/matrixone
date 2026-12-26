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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// stringCollation describes the result of an expression. Coercibility is a
// property of that result, not of every expression evaluated to produce it.
type stringCollation struct {
	identity uint32
	rank     uint32
}

func userVariableStringCollation(identity uint8) stringCollation {
	rank := uint32(2)
	if identity == 0 {
		// Legacy values without a recorded collation remain coercible.
		rank = 4
	}
	return stringCollation{identity: uint32(identity), rank: rank}
}

func (c stringCollation) apply(typ *Type) {
	typ.EnumEncoding = c.identity
	typ.CollationCoercibility = c.rank
	typ.CollationCoercibilitySet = true
}

func expressionStringCollation(expr *Expr) (stringCollation, bool) {
	if expr == nil {
		return stringCollation{}, false
	}
	if isNullLiteralExpr(expr) {
		return stringCollation{rank: 6}, true
	}
	if raw, ok := storedMySQLSpecialTypeExpr(expr); ok && isEnumPlanType(&raw.Typ) {
		return stringCollation{identity: raw.Typ.EnumCollation, rank: 2}, true
	}
	if isEnumPlanType(&expr.Typ) {
		return stringCollation{identity: expr.Typ.EnumCollation, rank: 2}, true
	}
	if !types.T(expr.Typ.Id).IsMySQLString() {
		return stringCollation{}, false
	}
	identity := expr.Typ.EnumEncoding
	if expr.GetLit() != nil && expr.GetLit().IsBin {
		identity = uint32(types.CharsetBinary)
	}
	switch types.T(expr.Typ.Id) {
	case types.T_binary, types.T_varbinary, types.T_blob:
		identity = uint32(types.CharsetBinary)
	}
	if expr.Typ.CollationCoercibilitySet {
		return stringCollation{identity: identity, rank: expr.Typ.CollationCoercibility}, true
	}
	rank := uint32(4)
	if expr.GetCol() != nil || expr.GetCorr() != nil || expr.GetV() != nil {
		rank = 2
	} else if fn := expr.GetF(); fn != nil && fn.Func != nil {
		switch strings.ToLower(fn.Func.ObjName) {
		case "cast", "convert", "binary":
			rank = 2
		}
	}
	return stringCollation{identity: identity, rank: rank}, true
}

// mergeStringCollation applies the SQL precedence relation. The legacy text
// identity has the bytewise behavior of an implicit 4.2 string column.
func mergeStringCollation(left, right stringCollation) stringCollation {
	if left.rank < right.rank {
		return left
	}
	if right.rank < left.rank {
		return right
	}
	if left.identity == uint32(types.CharsetBinary) || right.identity == uint32(types.CharsetBinary) {
		return stringCollation{identity: uint32(types.CharsetBinary), rank: left.rank}
	}
	if left.identity == types.EnumCollationLegacy || right.identity == types.EnumCollationLegacy {
		return stringCollation{identity: types.EnumCollationLegacy, rank: left.rank}
	}
	if left.identity == types.EnumCollationUTF8Bin || right.identity == types.EnumCollationUTF8Bin {
		return stringCollation{identity: types.EnumCollationUTF8Bin, rank: left.rank}
	}
	// For a mixed, equally coercible pair retain the 4.2 general_ci
	// comparison in either order. Explicit conflicts are checked first.
	if left.identity == types.EnumCollationGeneralCI && right.identity == unicodeCILiteralCollation ||
		right.identity == types.EnumCollationGeneralCI && left.identity == unicodeCILiteralCollation {
		return stringCollation{identity: types.EnumCollationGeneralCI, rank: left.rank}
	}
	return left
}

// stringResultValueIndexes is shared result-type metadata: a function either
// combines values, derives its result domain from a value input, or owns a
// result independent of its inputs (for example HEX or CAST).
func stringResultValueIndexes(name string, count int) []int {
	if indexes := controlFlowValueIndexes(name, count); len(indexes) != 0 {
		return indexes
	}
	switch name {
	case "concat", "concat_ws", "least", "greatest":
		indexes := make([]int, count)
		for i := range indexes {
			indexes[i] = i
		}
		return indexes
	case "lower", "to_lower", "lcase", "upper", "to_upper", "ucase", "ltrim", "rtrim", "quote", "soundex",
		"substring", "substr", "mid", "left", "right", "reverse", "repeat", "rpad", "lpad",
		"substring_index", "replace", "insert", "split_part", "first_value", "last_value", "nth_value",
		"any_value", "min", "max", "max_by", "max_by_non_null":
		if count != 0 {
			return []int{0}
		}
	case "elt", "make_set":
		indexes := make([]int, 0, count)
		for i := 1; i < count; i++ {
			indexes = append(indexes, i)
		}
		return indexes
	case "export_set":
		indexes := make([]int, 0, 3)
		for i := 1; i < min(count, 4); i++ {
			indexes = append(indexes, i)
		}
		return indexes
	case "regexp_replace", "regexp_substr":
		if count >= 2 {
			return []int{0, 1}
		}
	case "name_const":
		if count == 2 {
			return []int{1}
		}
	case "trim":
		if count > 2 {
			return []int{2}
		}
	case "lag", "lead":
		if count >= 3 {
			return []int{0, 2}
		}
		if count > 0 {
			return []int{0}
		}
	}
	return nil
}

func inheritedStringCollation(name string, args []*Expr, resolve func(*Expr) (stringCollation, bool)) (stringCollation, bool) {
	var result stringCollation
	found := false
	for _, index := range stringResultValueIndexes(name, len(args)) {
		if candidate, ok := resolve(args[index]); ok {
			if !found {
				result, found = candidate, true
			} else {
				result = mergeStringCollation(result, candidate)
			}
		}
	}
	return result, found
}

func stringResultCollation(name string, args []*Expr, typ *Type) {
	if !types.T(typ.Id).IsMySQLString() {
		return
	}
	// Both CONVERT USING and CHAR USING carry the target charset as
	// their second argument; CHAR USING adds an internal validation marker.
	if name == "binary" || name == "char" ||
		(name == "convert" && (len(args) == 2 || len(args) == 3) && strings.EqualFold(args[1].GetLit().GetSval(), "binary")) {
		(stringCollation{identity: uint32(types.CharsetBinary), rank: 2}).apply(typ)
		return
	}
	result, found := inheritedStringCollation(name, args, expressionStringCollation)
	if found {
		// A coercible result with the type's own default needs no additional
		// metadata. In particular, keep ordinary binary-valued functions
		// indistinguishable from an equivalent declared binary type.
		if result.rank != 4 || !stringCollationIsTypeDefault(result.identity, types.T(typ.Id)) {
			result.apply(typ)
		}
		return
	}
	// Independent string results (for example HEX or SHA2) take their own
	// domain rather than inheriting the collation of an input value.
	result.rank = 4
	switch name {
	case "user", "current_user", "version", "database", "schema":
		result.rank = 3
	case "cast", "convert":
		result.rank = 2
	}
	switch types.T(typ.Id) {
	case types.T_binary, types.T_varbinary, types.T_blob:
		result.identity = uint32(types.CharsetBinary)
	}
	if result.rank != 4 || !stringCollationIsTypeDefault(result.identity, types.T(typ.Id)) {
		result.apply(typ)
	}
}

// These scalar functions produce new character text rather than returning a
// string argument. Their result uses the connection collation in MySQL.
func stringResultUsesConnectionCollation(name string) bool {
	switch name {
	case "bin", "conv", "date_format", "dayname", "format", "from_unixtime", "get_format", "hex",
		"inet_ntoa", "inet6_ntoa", "md5", "monthname", "sha1", "sha2", "space", "time_format", "to_base64":
		return true
	default:
		return false
	}
}

func stringCollationIsTypeDefault(identity uint32, oid types.T) bool {
	if oid == types.T_binary || oid == types.T_varbinary || oid == types.T_blob {
		return identity == uint32(types.CharsetBinary)
	}
	return identity == types.EnumCollationLegacy
}
