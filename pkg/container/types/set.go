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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
)

const MaxSetMembers = 64

var setDescriptorCache sync.Map

func NormalizeSetValues(values []string) ([]string, error) {
	if len(values) == 0 {
		return nil, moerr.NewInvalidInputNoCtx("set type length err")
	}
	if len(values) > MaxSetMembers {
		return nil, moerr.NewInvalidInputNoCtxf("set type out of max length %d", MaxSetMembers)
	}

	normalized := make(map[string]struct{}, len(values))
	result := make([]string, 0, len(values))
	for _, value := range values {
		if strings.Contains(value, ",") {
			return nil, moerr.NewInvalidInputNoCtxf("set member %q contains ','", value)
		}

		trimmed := strings.TrimRight(value, " ")
		key := sqlcompat.ToLower(trimmed)
		if _, ok := normalized[key]; ok {
			return nil, moerr.NewInvalidInputNoCtxf("duplicate set member %q", value)
		}

		normalized[key] = struct{}{}
		result = append(result, trimmed)
	}
	return result, nil
}

func ParseSet(setStr string, name string) (uint64, error) {
	descriptor, err := getSetDescriptor(setStr)
	if err != nil {
		return 0, err
	}

	setBits, matched := descriptor.ParseMembers(name)
	if matched {
		return setBits, nil
	}

	number, err := strconv.ParseUint(name, 0, 64)
	if err == nil {
		return descriptor.ParseValue(number)
	}

	return 0, moerr.NewInternalErrorNoCtxf("convert to MySQL set failed: item %s is not in set [%s]", name, strings.Join(descriptor.values, ","))
}

func ParseSetValue(setStr string, bits uint64) (uint64, error) {
	descriptor, err := getSetDescriptor(setStr)
	if err != nil {
		return 0, err
	}
	return descriptor.ParseValue(bits)
}

// MaskSetValue removes bits that are outside the declared SET domain.
func MaskSetValue(setStr string, bits uint64) (uint64, error) {
	descriptor, err := getSetDescriptor(setStr)
	if err != nil {
		return 0, err
	}
	return bits & descriptor.validBitmap, nil
}

func ParseSetIndex(setStr string, bits uint64) (string, error) {
	descriptor, err := getSetDescriptor(setStr)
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
func NewSetMapping(source, target string) (SetMapping, error) {
	from, err := getSetDescriptor(source)
	if err != nil {
		return SetMapping{}, err
	}
	to, err := getSetDescriptor(target)
	if err != nil {
		return SetMapping{}, err
	}
	mapping := SetMapping{source: from, target: to}
	for i, member := range from.values {
		if origin, ok := to.normalizedToOrigin[sqlcompat.ToLower(member)]; ok {
			mapping.bits[i] = to.valueToBit[origin]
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
	values             []string
	valueToBit         map[string]uint64
	normalizedToOrigin map[string]string
	validBitmap        uint64
}

func getSetDescriptor(setStr string) (*SetDomain, error) {
	if descriptor, ok := setDescriptorCache.Load(setStr); ok {
		return descriptor.(*SetDomain), nil
	}

	// Callers may supply a string backed by a reusable vector buffer. The
	// cached key and member slices must own their bytes after that buffer dies.
	setStr = strings.Clone(setStr)
	descriptor, err := NewSetDomain(setStr)
	if err != nil {
		return nil, err
	}

	actual, _ := setDescriptorCache.LoadOrStore(setStr, descriptor)
	return actual.(*SetDomain), nil
}

// NewSetDomain parses a definition without retaining it in the runtime cache.
func NewSetDomain(setStr string) (*SetDomain, error) {
	if len(setStr) == 0 {
		return nil, moerr.NewInternalErrorNoCtxf("convert to MySQL set failed: set define is empty %v", setStr)
	}

	values, err := NormalizeSetValues(strings.Split(setStr, ","))
	if err != nil {
		return nil, err
	}

	valueToBit := make(map[string]uint64, len(values))
	normalizedToOrigin := make(map[string]string, len(values))
	var validBitmap uint64
	for i, value := range values {
		bit := uint64(1) << uint(i)
		valueToBit[value] = bit
		normalizedToOrigin[sqlcompat.ToLower(value)] = value
		validBitmap |= bit
	}

	return &SetDomain{
		values:             values,
		valueToBit:         valueToBit,
		normalizedToOrigin: normalizedToOrigin,
		validBitmap:        validBitmap,
	}, nil
}

// ParseMembers matches names without interpreting an unmatched numeric string as a bitmap.
func (d *SetDomain) ParseMembers(name string) (uint64, bool) {
	if len(name) == 0 {
		return 0, true
	}

	setBits := uint64(0)
	for _, item := range strings.Split(name, ",") {
		normalized := sqlcompat.ToLower(strings.TrimRight(item, " "))
		origin, ok := d.normalizedToOrigin[normalized]
		if !ok {
			return 0, false
		}
		setBits |= d.valueToBit[origin]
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
