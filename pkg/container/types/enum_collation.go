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
	"bytes"
	"math"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
)

const (
	EnumCollationUTF8Bin          = uint32(collation.UTF8MB4BinIdentity)
	EnumCollationGeneralCI        = uint32(collation.UTF8MB4GeneralCIIdentity)
	EnumCollationUTF8MB4UnicodeCI = uint32(collation.UTF8MB4UnicodeCIIdentity)
)

// EnumMemberKey is the non-padding lookup identity of a normalized member.
func EnumMemberKey(identity uint32, value string) (string, error) {
	if identity == EnumCollationUTF8Bin {
		return value, nil
	}
	var scratch [128]byte
	key, err := appendEnumMemberKey(scratch[:0], identity, value)
	return string(key), err
}

func appendEnumMemberKey(dst []byte, identity uint32, value string) ([]byte, error) {
	input := util.UnsafeStringToBytes(value)
	switch identity {
	case EnumCollationGeneralCI:
		if len(input) > (math.MaxInt-len(dst))/4 {
			return nil, moerr.NewInvalidInputNoCtx("ENUM member key is too large")
		}
		return collation.AppendGeneralCIKey(dst, input), nil
	case EnumCollationUTF8MB4UnicodeCI:
		return collation.AppendEnumMemberWeights(dst, collation.UTF8MB4UnicodeCI, input)
	default:
		return nil, moerr.NewInvalidInputNoCtxf("unsupported ENUM collation %d", identity)
	}
}

// EnumLookup owns an optional index and scratch space for one evaluation batch.
// The caller supplies members after DDL normalization; neither stored labels
// nor the member slice are mutated.
type EnumLookup struct {
	members  EnumMembers
	identity uint32
	keys     map[string]Enum
	scratch  []byte
}

func NewEnumLookup(members EnumMembers, identity uint32, indexed bool) (EnumLookup, error) {
	if err := validateEnumMemberCount(len(members)); err != nil {
		return EnumLookup{}, err
	}
	if identity == 0 {
		return EnumLookup{}, moerr.NewInvalidInputNoCtx("ENUM lookup requires a collation")
	}
	if err := collation.ValidateEnumIdentity(identity); err != nil {
		return EnumLookup{}, err
	}
	lookup := EnumLookup{members: members, identity: identity}
	if indexed {
		lookup.keys = make(map[string]Enum, len(members))
		for i, member := range members {
			key, err := EnumMemberKey(identity, member)
			if err != nil {
				return EnumLookup{}, err
			}
			if _, exists := lookup.keys[key]; !exists {
				lookup.keys[key] = Enum(i + 1)
			}
		}
	}
	return lookup, nil
}

// Match resolves a label without treating numeric-looking text as an ordinal.
func (lookup *EnumLookup) Match(value string) (Enum, error) {
	if len(value) > 0 && value[len(value)-1] == ' ' {
		value = strings.TrimRight(value, " ")
	}
	if lookup.identity == EnumCollationUTF8Bin {
		if lookup.keys != nil {
			return lookup.keys[value], nil
		}
		for i, member := range lookup.members {
			if member == value {
				return Enum(i + 1), nil
			}
		}
		return 0, nil
	}
	if lookup.identity == EnumCollationGeneralCI && lookup.keys == nil {
		input := util.UnsafeStringToBytes(value)
		for i, member := range lookup.members {
			if member == value || collation.EqualGeneralCI(input, util.UnsafeStringToBytes(member)) {
				return Enum(i + 1), nil
			}
		}
		return 0, nil
	}
	key, err := appendEnumMemberKey(lookup.scratch[:0], lookup.identity, value)
	if err != nil {
		return 0, err
	}
	lookup.scratch = key
	if lookup.keys != nil {
		return lookup.keys[string(key)], nil
	}
	for i, member := range lookup.members {
		var scratch [128]byte
		memberKey, err := appendEnumMemberKey(scratch[:0], lookup.identity, member)
		if err != nil {
			return 0, err
		}
		if bytes.Equal(memberKey, key) {
			return Enum(i + 1), nil
		}
	}
	return 0, nil
}

// Assign first matches a label, then applies MySQL's numeric-text fallback.
func (lookup *EnumLookup) Assign(value string) (Enum, bool, error) {
	member, err := lookup.Match(value)
	if err != nil || member != 0 {
		return member, false, err
	}
	return ParseEnumNumericText(value, len(lookup.members))
}

func (members EnumMembers) Value(index Enum) (string, error) {
	if index == 0 || int(index) > len(members) {
		return "", moerr.NewInvalidInputNoCtxf("ENUM ordinal %d outside [1, %d]", index, len(members))
	}
	return members[index-1], nil
}

// WalkDuplicates visits all but the last member of each equivalent group in
// declaration order. It uses the same key as assignment, without PAD SPACE.
func (members EnumMembers) WalkDuplicates(identity uint32, check func() error, visit func(string) (bool, error)) error {
	if err := validateEnumMemberCount(len(members)); err != nil {
		return err
	}
	keys := make([]string, len(members))
	last := make(map[string]int, len(members))
	for i, member := range members {
		if i&255 == 0 && check != nil {
			if err := check(); err != nil {
				return err
			}
		}
		key, err := EnumMemberKey(identity, member)
		if err != nil {
			return err
		}
		keys[i], last[key] = key, i
	}
	for i, member := range members {
		if i&255 == 0 && check != nil {
			if err := check(); err != nil {
				return err
			}
		}
		if last[keys[i]] != i {
			stop, err := visit(member)
			if stop || err != nil {
				return err
			}
		}
	}
	if check != nil {
		return check()
	}
	return nil
}
