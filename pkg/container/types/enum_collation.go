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
	"context"
	"encoding/binary"
	"math"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
)

const (
	EnumCollationLegacy           uint32 = 0
	EnumCollationUTF8Bin          uint32 = 2
	EnumCollationGeneralCI        uint32 = 3
	EnumCollationUTF8UnicodeCI    uint32 = 9 // Reserved; utf8mb3 ENUM conversion is not supported.
	EnumCollationUTF8MB4UnicodeCI uint32 = 10
)

func ValidateEnumCollation(id uint32) error {
	switch id {
	case EnumCollationLegacy, EnumCollationUTF8Bin, EnumCollationGeneralCI, EnumCollationUTF8MB4UnicodeCI:
		return nil
	default:
		return moerr.NewInvalidInputNoCtxf("unsupported ENUM collation %d", id)
	}
}

func (t Type) GetEnumCollation() uint32 {
	if t.Oid != T_enum {
		return 0
	}
	return uint32(t.Charset)
}

// EnumMemberKey uses non-padding weights. Input-only ASCII space handling is
// performed by the lookup owner, not by the key's stored-member side.
func EnumMemberKey(id uint32, value string) (string, error) {
	switch id {
	case EnumCollationLegacy:
		return util.EqualFoldKey(value), nil
	case EnumCollationUTF8Bin:
		return value, nil
	default:
		key, err := appendEnumMemberWeights(nil, id, value)
		return string(key), err
	}
}

func appendEnumMemberWeights(dst []byte, id uint32, value string) ([]byte, error) {
	switch id {
	case EnumCollationGeneralCI:
		if len(value) > (math.MaxInt-len(dst))/4 {
			return nil, moerr.NewInvalidInputNoCtx("ENUM member key is too large")
		}
		return AppendEnumGeneralCIKey(slices.Grow(dst, len(value)*4), util.UnsafeStringToBytes(value)), nil
	case EnumCollationUTF8MB4UnicodeCI:
		// MySQL UCA4 ENUM comparison stops at the first malformed UTF-8 byte.
		// Apply the same rule to both stored labels and input before weighting.
		if !utf8.ValidString(value) {
			for i := 0; i < len(value); {
				r, size := utf8.DecodeRuneInString(value[i:])
				if r == utf8.RuneError && size == 1 {
					value = value[:i]
					break
				}
				i += size
			}
		}
		return collation.AppendEnumMemberWeights(dst, collation.UTF8MB4UnicodeCI, util.UnsafeStringToBytes(value))
	default:
		return nil, moerr.NewInvalidInputNoCtxf("unsupported ENUM collation %d", id)
	}
}

// ENUM member comparison uses the same weights as the batch lookup index.
// Trailing spaces in a released member remain significant at this step.
func enumGeneralCIEqual(a, b []byte) bool {
	for len(a) > 0 && len(b) > 0 {
		wa, na := collation.NextGeneralCIWeight(a)
		wb, nb := collation.NextGeneralCIWeight(b)
		if wa != wb {
			return false
		}
		a, b = a[na:], b[nb:]
	}
	return len(a) == len(b)
}

func AppendEnumGeneralCIKey(dst, value []byte) []byte {
	for len(value) != 0 {
		w, n := collation.NextGeneralCIWeight(value)
		dst = binary.BigEndian.AppendUint32(dst, w)
		value = value[n:]
	}
	return dst
}

// EnumCollatedIndex belongs to one evaluation batch or validation pass.
// Parse reuses its weight buffer, so callers use the index sequentially.
type EnumCollatedIndex struct {
	members  []string
	identity uint32
	all      map[string]Enum
	padded   map[string]Enum
	scratch  []byte
}

func NewEnumCollatedIndex(members []string, id uint32) (*EnumCollatedIndex, error) {
	if err := ValidateEnumCollation(id); err != nil || id == EnumCollationLegacy {
		if err != nil {
			return nil, err
		}
		return nil, moerr.NewInvalidInputNoCtx("legacy ENUM lookup has its own index")
	}
	if err := validateEnumMemberCount(len(members)); err != nil {
		return nil, err
	}
	index := &EnumCollatedIndex{members: members, identity: id, all: make(map[string]Enum, len(members))}
	for i, member := range members {
		key, err := EnumMemberKey(id, member)
		if err != nil {
			return nil, err
		}
		if _, ok := index.all[key]; !ok {
			index.all[key] = Enum(i + 1)
		}
		if strings.HasSuffix(member, " ") {
			if index.padded == nil {
				index.padded = make(map[string]Enum)
			}
			if _, ok := index.padded[key]; !ok {
				index.padded[key] = Enum(i + 1)
			}
		}
	}
	return index, nil
}

func (index *EnumCollatedIndex) Parse(name string) (Enum, bool, error) {
	trimmed := strings.TrimRight(name, " ")
	if trimmed != name && len(index.padded) != 0 {
		value, err := index.lookup(index.padded, name)
		if err != nil {
			return 0, false, err
		}
		if value != 0 {
			return value, false, nil
		}
	}
	value, err := index.lookup(index.all, trimmed)
	if err != nil {
		return 0, false, err
	}
	if value != 0 {
		return value, false, nil
	}
	return ParseEnumNumericText(trimmed, len(index.members))
}

func (index *EnumCollatedIndex) lookup(ordinals map[string]Enum, value string) (Enum, error) {
	if index.identity == EnumCollationUTF8Bin {
		return ordinals[value], nil
	}
	key, err := appendEnumMemberWeights(index.scratch[:0], index.identity, value)
	if err != nil {
		return 0, err
	}
	index.scratch = key
	return ordinals[string(key)], nil
}

func ParseEnumCollatedAssignment(definition, name string, id uint32) (Enum, bool, error) {
	return EnumMembers(strings.Split(definition, ",")).Assign(name, id)
}

func (members EnumMembers) Assign(name string, id uint32) (Enum, bool, error) {
	if err := ValidateEnumCollation(id); err != nil {
		return 0, false, err
	}
	if err := validateEnumMemberCount(len(members)); err != nil {
		return 0, false, err
	}
	if id == EnumCollationLegacy {
		ordinal, err := parseEnumName(members, name)
		if ordinal != 0 || err != nil {
			return ordinal, false, err
		}
		return ParseEnumNumericText(name, len(members))
	}
	match := func(value string, paddedOnly bool) (Enum, error) {
		var inputKey string
		if id == EnumCollationUTF8MB4UnicodeCI {
			var err error
			inputKey, err = EnumMemberKey(id, value)
			if err != nil {
				return 0, err
			}
		}
		for i, member := range members {
			if paddedOnly && !strings.HasSuffix(member, " ") {
				continue
			}
			equal := member == value
			if !equal {
				switch id {
				case EnumCollationGeneralCI:
					equal = enumGeneralCIEqual([]byte(member), []byte(value))
				case EnumCollationUTF8MB4UnicodeCI:
					key, err := EnumMemberKey(id, member)
					if err != nil {
						return 0, err
					}
					equal = key == inputKey
				}
			}
			if equal {
				return Enum(i + 1), nil
			}
		}
		return 0, nil
	}
	trimmed := strings.TrimRight(name, " ")
	if trimmed != name {
		v, err := match(name, true)
		if err != nil || v != 0 {
			return v, false, err
		}
	}
	v, err := match(trimmed, false)
	if err != nil || v != 0 {
		return v, false, err
	}
	return ParseEnumNumericText(trimmed, len(members))
}

func (members EnumMembers) ParseStrict(ctx context.Context, value string, identity uint32) (Enum, error) {
	ordinal, truncated, err := members.Assign(value, identity)
	if err != nil {
		return 0, err
	}
	if truncated {
		return 0, moerr.NewInternalErrorf(parseErrorContext(ctx), "convert to MySQL enum failed: item %s is not in enum %v", value, members)
	}
	return ordinal, nil
}

// ParseEnumCollated keeps the existing strict conversion API for consumers
// that do not own SQL-mode warnings, such as external scan validation.
func ParseEnumCollated(definition, name string, id uint32) (Enum, error) {
	return ParseEnumCollatedWithContext(defaultParseContext, definition, name, id)
}

func ParseEnumCollatedWithContext(ctx context.Context, definition, name string, id uint32) (Enum, error) {
	if id == EnumCollationLegacy {
		return ParseEnumWithContext(ctx, definition, name)
	}
	value, truncated, err := ParseEnumCollatedAssignment(definition, name, id)
	if err != nil {
		return 0, err
	}
	if truncated {
		return 0, moerr.NewInternalErrorf(parseErrorContext(ctx), "convert to MySQL enum failed: item %s is not in enum %v", name, strings.Split(definition, ","))
	}
	return value, nil
}
