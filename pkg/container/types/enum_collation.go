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

package types

import (
	"math"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
)

// These values describe ENUM/SET member lookup, not the physical string type.
const (
	EnumCollationLegacy    uint32 = 0
	EnumCollationUTF8Bin   uint32 = uint32(CharsetUTF8MB4Bin)
	EnumCollationGeneralCI uint32 = uint32(CharsetUTF8)
)

// EnumCollationName returns the SQL name of a supported explicit identity.
func EnumCollationName(id uint32) string {
	switch id {
	case EnumCollationUTF8Bin:
		return "utf8mb4_bin"
	case EnumCollationGeneralCI:
		return "utf8mb4_general_ci"
	default:
		return ""
	}
}

// TextCollationForName maps the text collations supported by this branch.
// Zero retains the existing bytewise behavior for an unspecified collation.
func TextCollationForName(name string) uint8 {
	switch strings.ToLower(name) {
	case "binary":
		return CharsetBinary
	case "utf8_bin", "utf8mb4_bin":
		return CharsetUTF8MB4Bin
	case "utf8_general_ci", "utf8mb4_general_ci":
		return CharsetUTF8
	default:
		return 0
	}
}

func ValidateEnumCollation(id uint32) error {
	switch id {
	case EnumCollationLegacy, EnumCollationUTF8Bin, EnumCollationGeneralCI:
		return nil
	default:
		return moerr.NewInvalidInputNoCtxf("unsupported ENUM/SET collation %d", id)
	}
}

// GetEnumCollation interprets the otherwise unused charset byte for ENUM and
// SET (stored as uint64). Untagged released SETs retain identity zero.
func (t Type) GetEnumCollation() uint32 {
	if t.Oid != T_enum && t.Oid != T_uint64 {
		return 0
	}
	return uint32(t.Charset)
}

// SetEnumCollation retains invalid wide tags as invalid instead of narrowing
// them into a supported identity. Admission must call ValidateEnumCollation.
func (t *Type) SetEnumCollation(id uint32) {
	if t.Oid != T_enum && t.Oid != T_uint64 {
		return
	}
	if id > math.MaxUint8 {
		t.Charset = math.MaxUint8
	} else {
		t.Charset = uint8(id)
	}
}

// EnumMemberKey is a non-padding key for a declared member or input value.
// Callers handle the input-only trailing-space rule before constructing keys.
func EnumMemberKey(id uint32, value string) (string, error) {
	switch id {
	case EnumCollationLegacy:
		return sqlcompat.FoldKey(value), nil
	case EnumCollationUTF8Bin:
		return value, nil
	case EnumCollationGeneralCI:
		if len(value) > math.MaxInt/4 {
			return "", moerr.NewInvalidInputNoCtx("ENUM member key is too large")
		}
		var buf [128]byte
		return string(collation.AppendGeneralCIKey(buf[:0], value)), nil
	default:
		return "", moerr.NewInvalidInputNoCtxf("unsupported ENUM collation %d", id)
	}
}

// ParseCollated resolves an input against the ordered domain. An explicitly
// padded MO member retains precedence for a matching padded input. Otherwise
// only the input's trailing ASCII spaces are discarded before member lookup.
func (elems EnumMembers) ParseCollated(name string, id uint32) (Enum, error) {
	lookup, err := NewEnumLookup(elems, id, false)
	if err != nil {
		return 0, err
	}
	return lookup.Parse(name)
}

// EnumLookup resolves values in one immutable ordered domain. Short batches
// scan labels directly. A caller reusing the domain can precompute its keys.
type EnumLookup struct {
	members  EnumMembers
	identity uint32
	byKey    map[string]Enum
	exact    map[string]Enum // legacy fast path for repeated stored spellings
	padded   map[string]Enum // only domains with stored trailing spaces
}

func NewEnumLookup(members EnumMembers, id uint32, indexed bool) (EnumLookup, error) {
	if err := ValidateEnumCollation(id); err != nil {
		return EnumLookup{}, err
	}
	lookup := EnumLookup{members: members, identity: id}
	if !indexed {
		return lookup, nil
	}
	lookup.byKey = make(map[string]Enum, len(members))
	if id == EnumCollationLegacy {
		lookup.exact = make(map[string]Enum, len(members))
	}
	for i, member := range members {
		key, err := EnumMemberKey(id, member)
		if err != nil {
			return EnumLookup{}, err
		}
		ordinal := Enum(i + 1)
		if lookup.byKey[key] == 0 {
			lookup.byKey[key] = ordinal
		}
		if id == EnumCollationLegacy {
			lookup.exact[member] = lookup.byKey[key]
		} else if strings.HasSuffix(member, " ") {
			if lookup.padded == nil {
				lookup.padded = make(map[string]Enum)
			}
			if lookup.padded[key] == 0 {
				lookup.padded[key] = ordinal
			}
		}
	}
	return lookup, nil
}

func (lookup *EnumLookup) trimInput(name string) string {
	if lookup.identity == EnumCollationLegacy {
		return name
	}
	return strings.TrimRight(name, " ")
}

func (lookup *EnumLookup) matchExplicit(value string, paddedOnly bool) Enum {
	if lookup.byKey != nil {
		byKey := lookup.byKey
		if paddedOnly {
			byKey = lookup.padded
		}
		if len(byKey) == 0 {
			return 0
		}
		if lookup.identity == EnumCollationUTF8Bin {
			return byKey[value]
		}
		var buf [128]byte
		return byKey[string(collation.AppendGeneralCIKey(buf[:0], value))]
	}
	for i, member := range lookup.members {
		if paddedOnly && !strings.HasSuffix(member, " ") {
			continue
		}
		if member == value || (lookup.identity == EnumCollationGeneralCI && collation.EqualGeneralCI(member, value)) {
			return Enum(i + 1)
		}
	}
	return 0
}

func (lookup *EnumLookup) lookupName(name, trimmed string) Enum {
	if lookup.identity == EnumCollationLegacy {
		if lookup.byKey == nil {
			ordinal, _ := lookup.members.ParseName(name)
			return ordinal
		}
		if ordinal := lookup.exact[name]; ordinal != 0 {
			return ordinal
		}
		// ASCII's lowest simple-fold equivalent is its uppercase spelling.
		// Build it on the stack so repeated lookups do not allocate a key.
		var key [64]byte
		if len(name) <= len(key) {
			hasLetter := false
			for i := range len(name) {
				c := name[i]
				if c >= 0x80 {
					return lookup.byKey[sqlcompat.FoldKey(name)]
				}
				if c >= 'a' && c <= 'z' {
					c -= 'a' - 'A'
				}
				hasLetter = hasLetter || (c >= 'A' && c <= 'Z')
				key[i] = c
			}
			if !hasLetter {
				return 0 // Exact lookup already covered case-invariant ASCII.
			}
			return lookup.byKey[string(key[:len(name)])]
		}
		return lookup.byKey[sqlcompat.FoldKey(name)]
	}
	if trimmed != name {
		if ordinal := lookup.matchExplicit(name, true); ordinal != 0 {
			return ordinal
		}
	}
	return lookup.matchExplicit(trimmed, false)
}

// LookupName resolves only a declared member; it does not interpret a
// numeric string as an ordinal. Zero means no member matched.
func (lookup *EnumLookup) LookupName(name string) Enum {
	return lookup.lookupName(name, lookup.trimInput(name))
}

func (lookup *EnumLookup) Parse(name string) (Enum, error) {
	ordinal, invalidOrdinal, ok := lookup.parse(name)
	if ok {
		return ordinal, nil
	}
	if invalidOrdinal != 0 {
		return 0, moerr.NewInternalErrorNoCtxf("convert to MySQL enum failed: number %d overflow enum boundary [1, %d]", invalidOrdinal, len(lookup.members))
	}
	return 0, moerr.NewInternalErrorNoCtxf("convert to MySQL enum failed: item %s is not in enum %v", name, lookup.members)
}

// TryParse resolves a value without allocating an error for an invalid input.
// Assignment paths use it when they report their own truncation diagnostics.
func (lookup *EnumLookup) TryParse(name string) (Enum, bool) {
	ordinal, _, ok := lookup.parse(name)
	return ordinal, ok
}

// TryParseReleased interprets a value in a persisted 4.2.9 assignment
// expression. Numeric text used base 0, but must not wrap when narrowed.
func (lookup *EnumLookup) TryParseReleased(name string) (Enum, bool) {
	if ordinal := lookup.LookupName(name); ordinal != 0 {
		return ordinal, true
	}
	number, err := strconv.ParseUint(name, 0, 64)
	if err != nil || !lookup.members.ValidOrdinal(number) {
		return 0, false
	}
	return Enum(number), true
}

// An invalid numeric ordinal is returned separately for Parse's detailed error.
func (lookup *EnumLookup) parse(name string) (Enum, uint64, bool) {
	input := lookup.trimInput(name)
	if ordinal := lookup.lookupName(name, input); ordinal != 0 {
		return ordinal, 0, true
	}
	// Numeric strings use the same decimal ordinal rules for every domain.
	// The collation controls member lookup, not numeric interpretation.
	numeric := input
	if len(numeric) > 0 && numeric[len(numeric)-1] == ' ' {
		numeric = strings.TrimRight(numeric, " ")
	}
	if len(numeric) > 0 && len(numeric) <= 5 {
		negative := false
		if numeric[0] < '0' || numeric[0] > '9' {
			numeric = strings.TrimLeft(numeric, " \t\n\r\v\f")
			negative = strings.HasPrefix(numeric, "-")
			if strings.HasPrefix(numeric, "+") || negative {
				numeric = numeric[1:]
			}
		}
		if len(numeric) > 0 {
			var num uint64
			for i := 0; i < len(numeric); i++ {
				if numeric[i] < '0' || numeric[i] > '9' {
					return 0, 0, false
				}
				// The input is at most five bytes, so this cannot overflow.
				num = num*10 + uint64(numeric[i]-'0')
			}
			if negative && num != 0 {
				return 0, 0, false
			}
			// A quoted numeric zero denotes the error member without truncation.
			if num == 0 {
				return 0, 0, true
			}
			if !lookup.members.ValidOrdinal(num) {
				return 0, num, false
			}
			return Enum(num), 0, true
		}
	}
	return 0, 0, false
}
