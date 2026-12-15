// Copyright 2021 Matrix Origin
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

package types

import (
	"math/bits"
	"strconv"
	"strings"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
)

const MaxSetMembers = 64

var setDescriptorCache [EnumCollationGeneralCI + 1]sync.Map

// IsSetType identifies a SET from its physical type and logical metadata.
// A collation tag also distinguishes the singleton empty member from uint64.
func IsSetType(oid T, definition string, identity uint32) bool {
	return oid == T_uint64 && (definition != "" || identity != EnumCollationLegacy)
}

func setMemberKey(identity uint32, value string) (string, error) {
	if identity == EnumCollationLegacy {
		return sqlcompat.ToLower(value), nil
	}
	return EnumMemberKey(identity, value)
}

func NormalizeSetValues(values []string, identity uint32) ([]string, error) {
	if err := ValidateEnumCollation(identity); err != nil {
		return nil, err
	}
	if len(values) == 0 {
		return nil, moerr.NewInvalidInputNoCtx("set type length err")
	}
	if len(values) > MaxSetMembers {
		return nil, moerr.NewInvalidInputNoCtxf("set type out of max length %d", MaxSetMembers)
	}

	// Legacy definitions rejected duplicates at decode time. New definitions
	// retain every bit position and diagnose duplicates at DDL execution.
	var legacyKeys map[string]struct{}
	if identity == EnumCollationLegacy {
		legacyKeys = make(map[string]struct{}, len(values))
	}
	result := make([]string, 0, len(values))
	for _, value := range values {
		if strings.Contains(value, ",") {
			return nil, moerr.NewInvalidInputNoCtxf("set member %q contains ','", value)
		}

		trimmed := strings.TrimRight(value, " ")
		if legacyKeys != nil {
			key := sqlcompat.ToLower(trimmed)
			if _, ok := legacyKeys[key]; ok {
				return nil, moerr.NewInvalidInputNoCtxf("duplicate set member %q", value)
			}
			legacyKeys[key] = struct{}{}
		}
		result = append(result, trimmed)
	}
	return result, nil
}

func ParseSet(setStr, name string, identity uint32) (uint64, error) {
	descriptor, err := GetSetDomain(setStr, identity)
	if err != nil {
		return 0, err
	}
	return descriptor.Parse(name)
}

// Parse resolves member names or, if none match, a numeric bitmap.
func (d *SetDomain) Parse(name string) (uint64, error) {
	setBits, matched := d.ParseMembers(name)
	if matched {
		return setBits, nil
	}

	number, err := strconv.ParseUint(name, 0, 64)
	if err == nil {
		return d.ParseValue(number)
	}

	return 0, moerr.NewInternalErrorNoCtxf("convert to MySQL set failed: item %s is not in set [%s]", name, strings.Join(d.values, ","))
}

func ParseSetValue(setStr string, bits uint64, identity uint32) (uint64, error) {
	descriptor, err := GetSetDomain(setStr, identity)
	if err != nil {
		return 0, err
	}
	return descriptor.ParseValue(bits)
}

// MaskSetValue removes bits that are outside the declared SET domain.
func MaskSetValue(setStr string, bits uint64, identity uint32) (uint64, error) {
	descriptor, err := GetSetDomain(setStr, identity)
	if err != nil {
		return 0, err
	}
	return descriptor.MaskValue(bits), nil
}

func ParseSetIndex(setStr string, bits uint64, identity uint32) (string, error) {
	descriptor, err := GetSetDomain(setStr, identity)
	if err != nil {
		return "", err
	}
	return descriptor.FormatValue(bits)
}

// SetMapping maps the selected members of one SET domain to another.
// It is built per expression batch and does not retain domain pairs globally.
type SetMapping struct {
	source  *SetDomain
	target  *SetDomain
	bits    [MaxSetMembers]uint64
	missing uint64
}

// NewSetMapping builds a member mapping using the existing SET domain rules.
func NewSetMapping(source, target string, sourceIdentity, targetIdentity uint32) (SetMapping, error) {
	from, err := GetSetDomain(source, sourceIdentity)
	if err != nil {
		return SetMapping{}, err
	}
	to, err := GetSetDomain(target, targetIdentity)
	if err != nil {
		return SetMapping{}, err
	}
	mapping := SetMapping{source: from, target: to}
	if from == to {
		return mapping, nil
	}
	for i, member := range from.values {
		if bit, ok := to.lookupMember(member); ok {
			mapping.bits[i] = bit
		} else {
			mapping.missing |= uint64(1) << uint(i)
		}
	}
	return mapping, nil
}

// Convert validates the source bitmap, then maps its members. IGNORE drops
// members absent from the target; it never masks a corrupt source bitmap.
func (mapping *SetMapping) Convert(value uint64, ignore bool) (uint64, error) {
	if _, err := mapping.source.ParseValue(value); err != nil {
		return 0, err
	}
	// Identical cached domains preserve positions even when names repeat.
	if mapping.source == mapping.target {
		return value, nil
	}
	if missing := value & mapping.missing; missing != 0 && !ignore {
		member := mapping.source.values[bits.TrailingZeros64(missing)]
		return 0, moerr.NewInternalErrorNoCtxf("convert to MySQL set failed: item %q is not in set [%s]", member, strings.Join(mapping.target.values, ","))
	}
	var result uint64
	for value != 0 {
		result |= mapping.bits[bits.TrailingZeros64(value)]
		value &= value - 1
	}
	return result, nil
}

// SetDomain owns the member lookup and bitmap rules for one SET definition.
type SetDomain struct {
	values      []string
	memberBits  map[string]uint64
	identity    uint32
	validBitmap uint64
}

// GetSetDomain returns the cached immutable descriptor for a SET definition.
func GetSetDomain(setStr string, identity uint32) (*SetDomain, error) {
	if identity != EnumCollationLegacy && identity != EnumCollationUTF8Bin && identity != EnumCollationGeneralCI {
		return nil, ValidateEnumCollation(identity)
	}
	cache := &setDescriptorCache[identity]
	if descriptor, ok := cache.Load(setStr); ok {
		return descriptor.(*SetDomain), nil
	}

	// The input can reference a reusable vector buffer. Own it before the
	// descriptor retains member substrings or the cache retains the key.
	setStr = strings.Clone(setStr)
	descriptor, err := NewSetDomain(setStr, identity)
	if err != nil {
		return nil, err
	}

	actual, _ := cache.LoadOrStore(setStr, descriptor)
	return actual.(*SetDomain), nil
}

// NewSetDomain parses a definition without retaining it in the runtime cache.
func NewSetDomain(setStr string, identity uint32) (*SetDomain, error) {
	if len(setStr) == 0 && identity == EnumCollationLegacy {
		return nil, moerr.NewInternalErrorNoCtxf("convert to MySQL set failed: set define is empty %v", setStr)
	}

	values, err := NormalizeSetValues(strings.Split(setStr, ","), identity)
	if err != nil {
		return nil, err
	}

	memberBits := make(map[string]uint64, len(values))
	var validBitmap uint64
	for i, value := range values {
		bit := uint64(1) << uint(i)
		key, err := setMemberKey(identity, value)
		if err != nil {
			return nil, err
		}
		// A name selects its first occurrence. Numeric masks can still
		// address all declared positions, including equivalent labels.
		if _, exists := memberBits[key]; !exists {
			memberBits[key] = bit
		}
		validBitmap |= bit
	}

	return &SetDomain{
		values:      values,
		memberBits:  memberBits,
		identity:    identity,
		validBitmap: validBitmap,
	}, nil
}

// DisplayReversible reports whether a displayed SET uniquely identifies its bitmap.
func (d *SetDomain) DisplayReversible() bool {
	_, empty := d.memberBits[""]
	return !empty && len(d.memberBits) == len(d.values)
}

func (d *SetDomain) lookupMember(item string) (uint64, bool) {
	item = strings.TrimRight(item, " ")
	switch d.identity {
	case EnumCollationUTF8Bin:
		bit, ok := d.memberBits[item]
		return bit, ok
	case EnumCollationGeneralCI:
		var buf [128]byte
		bit, ok := d.memberBits[string(collation.AppendGeneralCIKey(buf[:0], item))]
		return bit, ok
	default:
		bit, ok := d.memberBits[sqlcompat.ToLower(item)]
		return bit, ok
	}
}

// ParseMembers matches names without interpreting an unmatched numeric string as a bitmap.
func (d *SetDomain) ParseMembers(name string) (uint64, bool) {
	if len(name) == 0 {
		return 0, true
	}

	setBits := uint64(0)
	for {
		item, rest, more := strings.Cut(name, ",")
		bit, ok := d.lookupMember(item)
		if !ok {
			return 0, false
		}
		setBits |= bit
		if !more {
			break
		}
		name = rest
	}
	return setBits, true
}

// ParseValue validates a bitmap against the declared members.
func (d *SetDomain) ParseValue(bits uint64) (uint64, error) {
	if bits&^d.validBitmap != 0 {
		return 0, moerr.NewInternalErrorNoCtxf("convert to MySQL set failed: value %d overflow set boundary %d", bits, d.validBitmap)
	}
	return bits, nil
}

// MaskValue removes bits outside the declared domain.
func (d *SetDomain) MaskValue(bits uint64) uint64 {
	return bits & d.validBitmap
}

// FormatValue renders a validated bitmap as its member labels.
func (d *SetDomain) FormatValue(bits uint64) (string, error) {
	if bits, err := d.ParseValue(bits); err != nil {
		return "", err
	} else {
		builder := strings.Builder{}
		for idx, value := range d.values {
			mask := uint64(1) << uint(idx)
			if bits&mask == 0 {
				continue
			}

			if builder.Len() > 0 {
				builder.WriteByte(',')
			}
			builder.WriteString(value)
		}
		return builder.String(), nil
	}
}
