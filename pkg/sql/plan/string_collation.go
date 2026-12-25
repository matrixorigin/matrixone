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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// stringCollation describes the result of an expression. Coercibility is a
// property of that result, not of every expression evaluated to produce it.
// Equal-rank incompatible collations record a deterministic conflict pair
// (rank 0 for EXPLICIT conflicts, rank 1 for derived NONE conflicts).
type stringCollation struct {
	identity      uint32
	rank          uint32
	conflictLeft  uint32
	conflictRight uint32
}

func (c stringCollation) hasConflict() bool {
	return c.conflictLeft != 0 || c.rank == 1
}

func (c stringCollation) conflictError(ctx context.Context, op string) error {
	if !c.hasConflict() {
		return nil
	}
	if c.conflictLeft == 0 {
		return moerr.NewIllegalMixOfCollations(ctx, "NONE", "NONE", "NONE", "NONE", op)
	}
	coercibility := "IMPLICIT"
	if c.rank == 0 {
		coercibility = "EXPLICIT"
	}
	return moerr.NewIllegalMixOfCollations(ctx,
		explicitCollationName(c.conflictLeft), coercibility,
		explicitCollationName(c.conflictRight), coercibility, op)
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
	if c.hasConflict() {
		typ.EnumEncoding = 0
		typ.CollationCoercibility = c.rank
		typ.CollationCoercibilitySet = true
		return
	}
	typ.EnumEncoding = c.identity
	typ.CollationCoercibility = c.rank
	typ.CollationCoercibilitySet = true
}

func expressionStringCollation(expr *Expr) (stringCollation, bool) {
	if expr == nil {
		return stringCollation{}, false
	}
	if isNullLiteralExpr(expr) {
		if expr.Typ.CollationCoercibilitySet && expr.Typ.CollationCoercibility == 0 {
			return stringCollation{identity: expr.Typ.EnumEncoding, rank: 0}, true
		}
		return stringCollation{rank: 6}, true
	}
	if expr.Typ.CollationCoercibilitySet && expr.Typ.CollationCoercibility == 0 && types.T(expr.Typ.Id).IsMySQLString() {
		return stringCollation{identity: expr.Typ.EnumEncoding, rank: 0}, true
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
		if expr.Typ.CollationCoercibility == 1 {
			return stringCollation{rank: 1}, true
		}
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

// stringCollationAccumulator combines any number of string operands without
// depending on traversal order. Conflict synthesis happens once in result()
// after inspecting every operand at the strongest (lowest) original rank, so a
// later binary, legacy, or utf8mb4_bin operand at the same rank cannot lose to
// an intermediate CI tie.
type stringCollationAccumulator struct {
	hasAny  bool
	minRank uint32
	ids     [8]uint32
	idCount int
}

func (a *stringCollationAccumulator) resetTo(rank uint32) {
	a.hasAny = true
	a.minRank = rank
	a.idCount = 0
}

func (a *stringCollationAccumulator) addIdentity(id uint32) {
	for i := 0; i < a.idCount; i++ {
		if a.ids[i] == id {
			return
		}
	}
	if a.idCount < len(a.ids) {
		a.ids[a.idCount] = id
		a.idCount++
	}
}

func (a *stringCollationAccumulator) add(c stringCollation) {
	if !a.hasAny || c.rank < a.minRank {
		a.resetTo(c.rank)
	} else if c.rank > a.minRank {
		return
	}
	if c.rank == 1 {
		return
	}
	a.addIdentity(c.identity)
}

func smallestTwoDistinct(ids []uint32) (uint32, uint32) {
	first, second := ids[0], ids[1]
	if second < first {
		first, second = second, first
	}
	for _, id := range ids[2:] {
		if id < first {
			second, first = first, id
		} else if id < second {
			second = id
		}
	}
	return first, second
}

func (a *stringCollationAccumulator) result() stringCollation {
	if !a.hasAny {
		return stringCollation{}
	}
	if a.minRank == 1 {
		return stringCollation{rank: 1}
	}
	if a.minRank == 0 {
		if a.idCount >= 2 {
			left, right := smallestTwoDistinct(a.ids[:a.idCount])
			return stringCollation{rank: 0, conflictLeft: left, conflictRight: right}
		}
		return stringCollation{identity: a.ids[0], rank: 0}
	}
	has := func(target uint32) bool {
		for i := 0; i < a.idCount; i++ {
			if a.ids[i] == target {
				return true
			}
		}
		return false
	}
	if has(uint32(types.CharsetBinary)) {
		return stringCollation{identity: uint32(types.CharsetBinary), rank: a.minRank}
	}
	if has(types.EnumCollationLegacy) {
		return stringCollation{identity: types.EnumCollationLegacy, rank: a.minRank}
	}
	if has(types.EnumCollationUTF8Bin) {
		return stringCollation{identity: types.EnumCollationUTF8Bin, rank: a.minRank}
	}
	if a.idCount == 1 {
		return stringCollation{identity: a.ids[0], rank: a.minRank}
	}
	left, right := smallestTwoDistinct(a.ids[:a.idCount])
	return stringCollation{rank: 1, conflictLeft: left, conflictRight: right}
}

// mergeStringCollation applies the SQL precedence relation commutatively.
// The legacy text identity has the bytewise behavior of an implicit 4.2 string column.
func mergeStringCollation(left, right stringCollation) stringCollation {
	var acc stringCollationAccumulator
	acc.add(left)
	acc.add(right)
	return acc.result()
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

func stringResultCollation(ctx context.Context, name string, args []*Expr, typ *Type) error {
	if !types.T(typ.Id).IsMySQLString() {
		return nil
	}
	// Both CONVERT USING and CHAR USING carry the target charset as
	// their second argument; CHAR USING adds an internal validation marker.
	if name == "binary" || name == "char" ||
		(name == "convert" && (len(args) == 2 || len(args) == 3) && strings.EqualFold(args[1].GetLit().GetSval(), "binary")) {
		(stringCollation{identity: uint32(types.CharsetBinary), rank: 2}).apply(typ)
		return nil
	}
	indexes := stringResultValueIndexes(name, len(args))
	var acc stringCollationAccumulator
	for _, index := range indexes {
		if candidate, ok := expressionStringCollation(args[index]); ok {
			acc.add(candidate)
		}
	}
	if acc.hasAny {
		result := acc.result()
		if result.rank == 0 && result.hasConflict() {
			return result.conflictError(ctx, name)
		}
		// A coercible result with the type's own default needs no additional
		// metadata. In particular, keep ordinary binary-valued functions
		// indistinguishable from an equivalent declared binary type.
		if result.rank != 4 || !stringCollationIsTypeDefault(result.identity, types.T(typ.Id)) {
			result.apply(typ)
		}
		return nil
	}
	// Independent string results (for example HEX or SHA2) take their own
	// domain rather than inheriting the collation of an input value.
	result := stringCollation{rank: 4}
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
	return nil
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
