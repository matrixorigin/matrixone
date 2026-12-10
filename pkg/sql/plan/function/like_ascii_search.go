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

package function

import (
	"encoding/binary"
	"math/bits"
	"unicode/utf8"
)

const (
	asciiSearchOnes  = 0x0101010101010101
	asciiSearchHighs = 0x8080808080808080
	// asciiVerifySlack is how many compared bytes the candidate checks may
	// spend beyond the bytes the search has passed.
	asciiVerifySlack = 64
)

// asciiSegment finds one literal LIKE segment in a row of ASCII bytes without
// folding the row. On ASCII, the general_ci and ILIKE folds only change the
// case of the 26 letters, so a caseless segment compares each letter with its
// 0x20 bit set on both sides; any other byte must be equal. Of all bytes, only
// the two cases of a letter set that bit to the letter's lower case, so the
// comparison is exactly "equal after folding".
//
// A candidate start must match the segment's first and last bytes. Both are
// checked for eight starts at a time, which skips the frequent first letters
// (TPC-H Q13's 's') that make bytes.Index stop at every one.
//
// Candidates that pass that filter are compared in full. A long segment can
// pass it at many starts (a segment of repeated letters in a row of them), so
// the comparisons may not exceed the bytes scanned by more than
// asciiVerifySlack; past that, index gives up and the caller searches the
// folded row with bytes.Index, which bounds such inputs on its own.
type asciiSegment struct {
	needle []byte // the segment, letters in lower case when caseless
	mask   []byte // 0x20 under each letter when caseless, else 0
	first  uint64 // needle[0] in every byte
	last   uint64 // needle[len-1] in every byte
	// firstMask and lastMask hold mask[0] and mask[len-1] in every byte.
	firstMask, lastMask uint64
}

// newASCIISegment returns the searcher for a folded segment, or false when the
// segment is not ASCII.
func newASCIISegment(segment []byte, caseless bool) (asciiSegment, bool) {
	s := asciiSegment{needle: make([]byte, len(segment)), mask: make([]byte, len(segment))}
	for i, b := range segment {
		if b >= utf8.RuneSelf {
			return asciiSegment{}, false
		}
		if caseless && (b|0x20)-'a' < 26 {
			b |= 0x20
			s.mask[i] = 0x20
		}
		s.needle[i] = b
	}
	if n := len(segment); n > 0 {
		s.first, s.last = asciiSearchOnes*uint64(s.needle[0]), asciiSearchOnes*uint64(s.needle[n-1])
		s.firstMask, s.lastMask = asciiSearchOnes*uint64(s.mask[0]), asciiSearchOnes*uint64(s.mask[n-1])
	}
	return s, true
}

// index returns the first position of the segment in row, which must be ASCII,
// or -1. ok is false when the candidate checks used up their budget before the
// search ended; the position is then unknown.
func (s *asciiSegment) index(row []byte) (at int, ok bool) {
	k := len(s.needle)
	if k == 0 {
		return 0, true
	}
	// compared counts the bytes the candidate checks compare.
	compared, i := 0, 0
	// Eight starts i..i+7 at a time; the last byte's word ends at i+k+6.
	for ; i+k+7 <= len(row); i += 8 {
		a := binary.LittleEndian.Uint64(row[i:]) | s.firstMask
		b := binary.LittleEndian.Uint64(row[i+k-1:]) | s.lastMask
		x := (a ^ s.first) | (b ^ s.last)
		// A zero byte of x is a candidate. Every byte of x is below 0x80, so
		// this marks each zero byte, plus at most bytes just above a zero,
		// which the full comparison rejects.
		for z := (x - asciiSearchOnes) &^ x & asciiSearchHighs; z != 0; z &= z - 1 {
			at := i + bits.TrailingZeros64(z)/8
			n, found := s.matchAt(row, at)
			if found {
				return at, true
			}
			if compared += n; compared > at+asciiVerifySlack {
				return -1, false
			}
		}
	}
	for ; i+k <= len(row); i++ {
		n, found := s.matchAt(row, i)
		if found {
			return i, true
		}
		if compared += n; compared > i+asciiVerifySlack {
			return -1, false
		}
	}
	return -1, true
}

// matchAt reports whether the segment occurs at row[at:], and how many bytes
// it compared to find out.
func (s *asciiSegment) matchAt(row []byte, at int) (compared int, found bool) {
	row = row[at : at+len(s.needle)]
	for i, b := range s.needle {
		if row[i]|s.mask[i] != b {
			return i + 1, false
		}
	}
	return len(s.needle), true
}

// isASCII reports whether every byte of row is below 0x80.
func isASCII(row []byte) bool {
	var acc uint64
	i := 0
	for ; i+8 <= len(row); i += 8 {
		acc |= binary.LittleEndian.Uint64(row[i:])
	}
	for ; i < len(row); i++ {
		acc |= uint64(row[i])
	}
	return acc&asciiSearchHighs == 0
}

// asciiSegments returns searchers for the folded segments of a LIKE pattern,
// or false when one of them is not ASCII. Only the caseless folds get them:
// without a fold, bytes.Index already searches the row as it is and can stop
// at an early match, where isASCII would first read the whole row.
func asciiSegments(segments [][]byte, fold likeFoldMode) ([]asciiSegment, bool) {
	if fold != likeFoldGeneralCI && fold != likeFoldILike {
		return nil, false
	}
	searchers := make([]asciiSegment, len(segments))
	for i, segment := range segments {
		s, ok := newASCIISegment(segment, true)
		if !ok {
			return nil, false
		}
		searchers[i] = s
	}
	return searchers, true
}

// matchASCIISegments reports whether the segments occur in row in order,
// without overlapping. row must be ASCII. decided is false when a search gave
// up; the caller then matches the folded row instead.
func matchASCIISegments(row []byte, segments []asciiSegment) (matched, decided bool) {
	for i := range segments {
		at, ok := segments[i].index(row)
		if !ok {
			return false, false
		}
		if at < 0 {
			return false, true
		}
		row = row[at+len(segments[i].needle):]
	}
	return true, true
}
