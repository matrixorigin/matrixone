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
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

const (
	EnumEncodingLegacy uint32 = iota
	EnumEncodingFramed
)

type EnumMembers []string

// EncodeEnumMembers records member boundaries without interpreting the bytes.
// Every new ENUM column uses this encoding, including singleton empty domains.
func EncodeEnumMembers(members []string) (string, uint32, error) {
	if len(members) == 0 || len(members) > MaxEnumLen {
		return "", 0, moerr.NewInvalidInputNoCtxf("invalid ENUM member count %d", len(members))
	}
	size := uint64(len(strconv.Itoa(len(members))) + 1)
	for _, member := range members {
		size += uint64(len(strconv.Itoa(len(member)))+1) + uint64(len(member))
		if size > math.MaxUint32 {
			return "", 0, moerr.NewInvalidInputNoCtx("ENUM member definition is too large")
		}
	}
	if size > uint64(^uint(0)>>1) {
		return "", 0, moerr.NewInvalidInputNoCtx("ENUM member definition exceeds addressable size")
	}
	var out strings.Builder
	out.Grow(int(size))
	out.WriteString(strconv.Itoa(len(members)))
	out.WriteByte('#')
	for _, member := range members {
		out.WriteString(strconv.Itoa(len(member)))
		out.WriteByte(':')
		out.WriteString(member)
	}
	return out.String(), EnumEncodingFramed, nil
}

func ValidateEnumEncoding(encoding uint32) error {
	if encoding > EnumEncodingFramed {
		return moerr.NewInvalidInputNoCtxf("unsupported ENUM member encoding %d", encoding)
	}
	return nil
}

// GetEnumEncoding interprets the last header byte only for ENUM. For text
// types that byte remains the collation revision.
func (t Type) GetEnumEncoding() uint32 {
	if t.Oid == T_enum {
		return uint32(t.CollationVersion)
	}
	return 0
}

func (t *Type) SetEnumEncoding(encoding uint32) error {
	if t.Oid != T_enum {
		return moerr.NewInvalidInputNoCtx("ENUM encoding on a non-ENUM type")
	}
	if err := ValidateEnumEncoding(encoding); err != nil {
		return err
	}
	t.CollationVersion = uint8(encoding)
	return nil
}

// DecodeEnumMembers reads the explicitly tagged domain used by released 4.2
// expressions. Framed members can contain commas and empty strings.
func DecodeEnumMembers(payload string, encoding uint32) (EnumMembers, error) {
	if encoding == EnumEncodingLegacy {
		if err := validateLegacyEnumPayload(payload); err != nil {
			return nil, err
		}
		return strings.Split(payload, ","), nil
	}
	count, rest, err := readEnumFrameHeader(payload, encoding)
	if err != nil {
		return nil, err
	}
	members := make(EnumMembers, 0, count)
	for range count {
		var member string
		if member, rest, err = readEnumMember(rest); err != nil {
			return nil, err
		}
		members = append(members, member)
	}
	if rest != "" {
		return nil, moerr.NewInvalidInputNoCtx("trailing bytes in ENUM member definition")
	}
	return members, nil
}

// CountEnumMembers returns the number of members without reading them.
func CountEnumMembers(payload string, encoding uint32) (int, error) {
	if encoding == EnumEncodingLegacy {
		return strings.Count(payload, ",") + 1, nil
	}
	count, _, err := readEnumFrameHeader(payload, encoding)
	return count, err
}

// FindEnumMember returns the member with the given ordinal. It fails for the same
// definitions as DecodeEnumMembers, but does not allocate memory. It is the cheaper
// way if a statement needs the members only once.
func FindEnumMember(payload string, encoding uint32, ordinal int) (text string, found bool, err error) {
	if encoding == EnumEncodingLegacy {
		if err = validateLegacyEnumPayload(payload); err != nil {
			return "", false, err
		}
		for i, more := 1, true; more && i <= ordinal; i++ {
			if text, payload, more = strings.Cut(payload, ","); i == ordinal {
				return text, true, nil
			}
		}
		return "", false, nil
	}
	count, rest, err := readEnumFrameHeader(payload, encoding)
	if err != nil {
		return "", false, err
	}
	for i := 1; i <= count; i++ {
		var member string
		if member, rest, err = readEnumMember(rest); err != nil {
			return "", false, err
		}
		if i == ordinal {
			text, found = member, true
		}
	}
	if rest != "" {
		return "", false, moerr.NewInvalidInputNoCtx("trailing bytes in ENUM member definition")
	}
	return text, found, nil
}

// ValidateEnumMembers returns the error of DecodeEnumMembers.
func ValidateEnumMembers(payload string, encoding uint32) error {
	_, _, err := FindEnumMember(payload, encoding, 0)
	return err
}

func validateLegacyEnumPayload(payload string) error {
	if uint64(len(payload)) > math.MaxUint32 || strings.Count(payload, ",") >= MaxEnumLen {
		return moerr.NewInvalidInputNoCtx("ENUM member definition exceeds capacity")
	}
	return nil
}

// readEnumFrameHeader returns the number of members and the framed members.
func readEnumFrameHeader(payload string, encoding uint32) (int, string, error) {
	if encoding != EnumEncodingFramed {
		return 0, "", moerr.NewInvalidInputNoCtxf("unsupported ENUM member encoding %d", encoding)
	}
	count, rest, err := readEnumDomainSize(payload, '#', MaxEnumLen)
	if err != nil || count == 0 {
		return 0, "", moerr.NewInvalidInputNoCtx("invalid ENUM member count framing")
	}
	// Even an empty member requires "0:". Bound allocation by actual input.
	if count > uint64(len(rest)/2) {
		return 0, "", moerr.NewInvalidInputNoCtx("truncated ENUM member definition")
	}
	return int(count), rest, nil
}

func readEnumMember(input string) (member, rest string, err error) {
	if len(input) > 2 && input[2] == ':' {
		// Most labels have a length of two digits. A statement can read all the
		// labels of a column only to check its definition.
		tens, ones := input[0]-'1', input[1]-'0'
		if end := 3 + (int(tens)+1)*10 + int(ones); tens < 9 && ones <= 9 && end <= len(input) {
			return input[3:end], input[end:], nil
		}
	}
	length, tail, err := readEnumDomainSize(input, ':', math.MaxUint32)
	if err != nil {
		return "", "", err
	}
	if length > uint64(len(tail)) {
		return "", "", moerr.NewInvalidInputNoCtx("truncated ENUM member value")
	}
	return tail[:int(length)], tail[int(length):], nil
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
