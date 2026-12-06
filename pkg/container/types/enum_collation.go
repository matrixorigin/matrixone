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

// These values describe ENUM member lookup, not the physical string type.
const (
	EnumCollationLegacy    uint32 = 0
	EnumCollationUTF8Bin   uint32 = 2
	EnumCollationGeneralCI uint32 = 3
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

func ValidateEnumCollation(id uint32) error {
	switch id {
	case EnumCollationLegacy, EnumCollationUTF8Bin, EnumCollationGeneralCI:
		return nil
	default:
		return moerr.NewInvalidInputNoCtxf("unsupported ENUM collation %d", id)
	}
}

// GetEnumCollation only interprets the physical charset byte for ENUM values.
func (t Type) GetEnumCollation() uint32 {
	if t.Oid != T_enum {
		return 0
	}
	return uint32(t.Charset)
}

// SetEnumCollation retains invalid wide tags as invalid instead of narrowing
// them into a supported identity. Admission must call ValidateEnumCollation.
func (t *Type) SetEnumCollation(id uint32) {
	if t.Oid != T_enum {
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
	input := lookup.trimInput(name)
	if ordinal := lookup.lookupName(name, input); ordinal != 0 {
		return ordinal, nil
	}
	if lookup.identity == EnumCollationLegacy {
		if num, err := strconv.ParseUint(input, 0, 64); err == nil {
			return parseCollatedEnumOrdinal(lookup.members, num)
		}
	} else {
		// MySQL accepts at most five bytes after removing trailing spaces,
		// then parses a decimal integer with optional leading whitespace/sign.
		numeric := strings.TrimRight(input, " ")
		if len(numeric) > 0 && len(numeric) <= 5 {
			numeric = strings.TrimLeft(numeric, " \t\n\r\v\f")
			negative := strings.HasPrefix(numeric, "-")
			if strings.HasPrefix(numeric, "+") || negative {
				numeric = numeric[1:]
			}
			if num, err := strconv.ParseUint(numeric, 10, 64); err == nil && (!negative || num == 0) {
				// A quoted numeric zero denotes the error member without truncation.
				if num == 0 {
					return 0, nil
				}
				return parseCollatedEnumOrdinal(lookup.members, num)
			}
		}
	}
	return 0, moerr.NewInternalErrorNoCtxf("convert to MySQL enum failed: item %s is not in enum %v", name, lookup.members)
}

// Validate the original number before narrowing to ENUM's 16-bit storage.
func parseCollatedEnumOrdinal(members EnumMembers, number uint64) (Enum, error) {
	if number == 0 || number > MaxEnumLen || number > uint64(len(members)) {
		return 0, moerr.NewInternalErrorNoCtxf("convert to MySQL enum failed: number %d overflow enum boundary [1, %d]", number, len(members))
	}
	return Enum(number), nil
}
