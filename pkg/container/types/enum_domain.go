// Copyright 2021 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package types

import (
	"math"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

const (
	EnumEncodingLegacy uint32 = iota
	EnumEncodingFramed
)

type EnumMembers []string

// DecodeEnumMembers reads the explicitly tagged domain used by released 4.2
// expressions. Framed members can contain commas and empty strings.
func DecodeEnumMembers(payload string, encoding uint32) (EnumMembers, error) {
	switch encoding {
	case EnumEncodingLegacy:
		if uint64(len(payload)) > math.MaxUint32 || strings.Count(payload, ",") >= MaxEnumLen {
			return nil, moerr.NewInvalidInputNoCtx("ENUM member definition exceeds capacity")
		}
		return strings.Split(payload, ","), nil
	case EnumEncodingFramed:
	default:
		return nil, moerr.NewInvalidInputNoCtxf("unsupported ENUM member encoding %d", encoding)
	}

	count, rest, err := readEnumDomainSize(payload, '#', MaxEnumLen)
	if err != nil || count == 0 {
		return nil, moerr.NewInvalidInputNoCtx("invalid ENUM member count framing")
	}
	// Even an empty member requires "0:". Bound allocation by actual input.
	if count > uint64(len(rest)/2) {
		return nil, moerr.NewInvalidInputNoCtx("truncated ENUM member definition")
	}
	members := make(EnumMembers, 0, int(count))
	for range int(count) {
		length, tail, err := readEnumDomainSize(rest, ':', math.MaxUint32)
		if err != nil {
			return nil, err
		}
		if length > uint64(len(tail)) {
			return nil, moerr.NewInvalidInputNoCtx("truncated ENUM member value")
		}
		members = append(members, tail[:int(length)])
		rest = tail[int(length):]
	}
	if rest != "" {
		return nil, moerr.NewInvalidInputNoCtx("trailing bytes in ENUM member definition")
	}
	return members, nil
}

func readEnumDomainSize(input string, delimiter byte, limit uint64) (uint64, string, error) {
	var value uint64
	for i := 0; i < len(input); i++ {
		c := input[i]
		if c == delimiter {
			if i == 0 || (i > 1 && input[0] == '0') {
				break
			}
			return value, input[i+1:], nil
		}
		if c < '0' || c > '9' {
			break
		}
		digit := uint64(c - '0')
		if value > (limit-digit)/10 {
			break
		}
		value = value*10 + digit
	}
	return 0, "", moerr.NewInvalidInputNoCtx("invalid ENUM member length framing")
}
