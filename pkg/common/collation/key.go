// Copyright 2026 Matrix Origin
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

// Package collation constructs byte-ordered comparison keys. Keys are opaque:
// they do not contain the original value or their comparison domain.
package collation

import (
	"math"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// Domain is resolved from schema metadata, never from a key's contents.
type Domain uint8

const (
	Raw Domain = iota
	UTF8MB4Bin
	UTF8MB4GeneralCI
	UTF8MB40900AI
	UTF8MB40900Bin
	// Native UCA 4.0.0 domains. SQL metadata maps utf8_unicode_ci and
	// utf8mb4_unicode_ci to these identities; they remain distinct from the
	// compatibility general_ci domain.
	UTF8MB4UnicodeCI
	UTF8MB3UnicodeCI
)

var (
	ErrDomain     = moerr.NewNotSupportedNoCtx("unsupported collation key domain")
	ErrUTF8       = moerr.NewInvalidInputNoCtx("invalid UTF-8 in collation key")
	ErrKey        = moerr.NewInvalidInputNoCtx("invalid collation key encoding")
	ErrSize       = moerr.NewInvalidInputNoCtx("collation key size overflow")
	ErrRepertoire = moerr.NewInvalidInputNoCtx("supplementary character in utf8mb3 collation key")
)

// KeySizeUpperBound bounds the payload allocation for an input byte length.
// The pinned UCA 9.0 primary-weight iterator emits at most eight uint16
// collation elements per code point. Counting every input byte as a code point
// is conservative. This is not a SQL column or storage-engine key-size limit.
func (d Domain) KeySizeUpperBound(inputBytes int) (int, error) {
	if inputBytes < 0 {
		return 0, ErrSize
	}
	multiplier, extra := 1, 0
	switch d {
	case Raw, UTF8MB40900Bin:
	case UTF8MB4Bin, UTF8MB4GeneralCI:
		multiplier, extra = 4, 1
	case UTF8MB40900AI:
		multiplier = 16
	case UTF8MB4UnicodeCI, UTF8MB3UnicodeCI:
		// Frozen UCA4 table: at most 18 primary elements per scalar,
		// each encoded in three bytes, plus the PAD terminator.
		multiplier, extra = 54, 1
	default:
		return 0, ErrDomain
	}
	if inputBytes > (math.MaxInt-extra)/multiplier {
		return 0, ErrSize
	}
	return inputBytes*multiplier + extra, nil
}

// Key returns borrowed bytes: Raw and 0900-bin borrow the input; other domains
// reuse scratch[:0]. Scratch must not overlap value. Callers must copy retained
// keys before reusing input/scratch. Invalid text/domain/size leaves scratch
// unchanged. Bin/general-ci PAD domains use C1; Unicode-ci uses U4P1;
// 0900 uses unpadded primary weights/raw UTF-8.
// New transformed keys reject malformed UTF-8; legacy Raw preserves all bytes.
func (d Domain) Key(scratch, value []byte) ([]byte, error) {
	if d == UTF8MB4UnicodeCI || d == UTF8MB3UnicodeCI {
		return d.uca400Key(scratch, value)
	}
	if d == Raw {
		return value, nil
	}
	if d != UTF8MB4Bin && d != UTF8MB4GeneralCI && d != UTF8MB40900AI && d != UTF8MB40900Bin {
		return nil, ErrDomain
	}
	if _, err := d.KeySizeUpperBound(len(value)); err != nil {
		return nil, err
	}
	if !utf8.Valid(value) {
		return nil, ErrUTF8
	}
	if d == UTF8MB40900AI {
		return UCA0900AIWeight(scratch[:0], value), nil
	}
	if d == UTF8MB40900Bin {
		return value, nil
	}
	return d.appendPadKey(scratch[:0], value, -1), nil
}

// KeyPrefix appends to dst the first limit bytes of value's UTF8MB4Bin or
// UTF8MB4GeneralCI comparison key, or the whole key when it is shorter. It does
// not validate value: an invalid byte keeps the synthetic weight that
// CompareGeneralCI orders it by. dst needs capacity limit+3 to never grow.
func (d Domain) KeyPrefix(dst, value []byte, limit int) ([]byte, error) {
	if d != UTF8MB4Bin && d != UTF8MB4GeneralCI || limit < 0 {
		return nil, ErrDomain
	}
	return d.appendPadKey(dst, value, limit), nil
}

// padTerminator ends a PAD SPACE key. Trailing spaces are implicit; the
// terminator is in the middle of the weight order, unlike a zero terminator or
// a shorter byte slice.
const padTerminator = 0x22

// padSpaceByte encodes an interior space followed by a character of weight next:
// it sorts on the side of the implicit PAD SPACE terminator determined by that
// weight, which also orders unequal runs of spaces without full-width padding.
func padSpaceByte(next uint32) byte {
	if next < 0x20 {
		return 0x21
	}
	return 0x23
}

// padWeightByte encodes a weight below 128 as one key byte.
func padWeightByte(w uint32) byte {
	if w < 32 {
		return byte(w + 1)
	}
	return byte(w + 3)
}

// GeneralCIKeyBytesASCII writes bytes [off, off+8) of value's UTF8MB4GeneralCI
// key into dst, zero past the key's end, when value's first off+8 bytes are
// ASCII (each then gives one key byte), and reports whether it did and whether
// the key reaches past off. It agrees with KeyPrefix.
func GeneralCIKeyBytesASCII(dst *[8]byte, value []byte, off int) (ok, more bool) {
	limit := min(len(value), off+8)
	for _, c := range value[:limit] {
		if c >= utf8.RuneSelf {
			return false, false
		}
	}
	*dst = [8]byte{}
	for p := off; p < off+8; p++ {
		if p >= len(value) {
			// the key ends at the value's end, or earlier where trailing spaces start
			if p == len(value) && (p == 0 || value[p-1] != ' ') {
				dst[p-off] = padTerminator
				more = true
			}
			return true, more
		}
		w := uint32(plane00[value[p]])
		if w == generalCISpaceWeight {
			q := p + 1
			for q < len(value) {
				if nw, size := NextGeneralCIWeight(value[q:]); nw != generalCISpaceWeight {
					w = nw
					break
				} else {
					q += size
				}
			}
			if q == len(value) {
				// trailing spaces: the key ends where they start
				if p == off && p > 0 && value[p-1] == ' ' {
					return true, false
				}
				dst[p-off] = padTerminator
				return true, true
			}
			dst[p-off] = padSpaceByte(w)
		} else {
			dst[p-off] = padWeightByte(w)
		}
		more = true
	}
	return true, more
}

// appendPadKey appends the PAD SPACE key of value to out, stopping once out has
// limit bytes when limit >= 0.
func (d Domain) appendPadKey(out, value []byte, limit int) []byte {
	spaces := 0
	for len(value) != 0 {
		if limit >= 0 && len(out) >= limit {
			return out[:limit]
		}
		w, n := d.next(value)
		value = value[n:]
		if w == 0x20 {
			spaces++
			continue
		}
		space := padSpaceByte(w)
		for ; spaces > 0 && (limit < 0 || len(out) < limit); spaces-- {
			out = append(out, space)
		}
		if w < 128 {
			out = append(out, padWeightByte(w))
		} else {
			out = utf8.AppendRune(out, rune(w))
		}
	}
	out = append(out, padTerminator)
	if limit >= 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}

// ValidateValue checks whether value can be encoded in this collation domain
// without materializing its comparison key. Raw preserves arbitrary bytes,
// while every transformed domain applies the same size/UTF-8/repertoire checks
// as Key. Physical-key callers use this as an abortable admission check
// immediately before encoding; keeping validation separate avoids constructing
// and discarding the same UCA key twice.
func (d Domain) ValidateValue(value []byte) error {
	if d == Raw {
		return nil
	}
	if _, err := d.KeySizeUpperBound(len(value)); err != nil {
		return err
	}
	if !utf8.Valid(value) {
		return ErrUTF8
	}
	if d == UTF8MB3UnicodeCI {
		for _, r := range string(value) {
			if r > 0xffff {
				return ErrRepertoire
			}
		}
	}
	return nil
}

func (d Domain) next(value []byte) (uint32, int) {
	if d == UTF8MB4GeneralCI {
		return NextGeneralCIWeight(value)
	}
	r, n := utf8.DecodeRune(value)
	return uint32(r), n
}

// ValidateKey checks canonical framing and weight bounds without decoding into
// user text. The caller has already removed the outer tuple escaping.
func (d Domain) ValidateKey(key []byte) error {
	if d == UTF8MB4UnicodeCI || d == UTF8MB3UnicodeCI {
		return validateUCA400Key(key)
	}
	if d == Raw {
		return nil
	}
	if d != UTF8MB4Bin && d != UTF8MB4GeneralCI && d != UTF8MB40900AI && d != UTF8MB40900Bin {
		return ErrDomain
	}
	if d == UTF8MB40900Bin {
		if !utf8.Valid(key) {
			return ErrUTF8
		}
		return nil
	}
	if d == UTF8MB40900AI {
		// The fixed ai_ci backend emits primary weights as big-endian uint16s.
		// This validates alignment, not membership in the set of generated keys;
		// framing is checked by the tuple decoder. We never reverse weights.
		if len(key)%2 != 0 {
			return ErrKey
		}
		return nil
	}
	space := byte(0)
	for i := 0; i < len(key); {
		m := key[i]
		i++
		switch {
		case m == 0x22:
			if i == len(key) && space == 0 {
				return nil
			}
			return ErrKey
		case m == 0x21 || m == 0x23:
			if space != 0 && space != m {
				return ErrKey
			}
			space = m
		case m >= 1 && m <= 0x20:
			if space == 0x23 {
				return ErrKey
			}
			space = 0
		case m >= 0x24 && m <= 0x82:
			if space == 0x21 || (d == UTF8MB4GeneralCI && utf8mb4GeneralCIWeight(rune(m-3)) != uint32(m-3)) {
				return ErrKey
			}
			space = 0
		case m >= 0xc2:
			r, n := utf8.DecodeRune(key[i-1:])
			if n == 1 || (d == UTF8MB4GeneralCI && (r > 0xffff || utf8mb4GeneralCIWeight(r) != uint32(r))) || space == 0x21 {
				return ErrKey
			}
			i += n - 1
			space = 0
		default:
			return ErrKey
		}
	}
	return ErrKey
}
