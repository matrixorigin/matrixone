// Copyright 2026 Matrix Origin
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

package bytejson

import (
	"context"
	"encoding/binary"
	"math"
	"math/bits"
	"strconv"
	"unicode"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
)

// NewRecursiveSearchPath selects the root and therefore all descendants.
func NewRecursiveSearchPath() *Path { return &Path{} }

// searchStringPaths returns the complete locations of matching string values
// in the subtrees selected by paths. Overlapping filters are deduplicated.
// The callback receives a view into the source document which is valid only
// during the call.
//
// A non-positive limit disables the encoded result size check.
func (bj ByteJson) searchStringPaths(
	ctx context.Context,
	paths []*Path,
	match func([]byte) (bool, error),
	stopAfterFirst bool,
	maxBytes int,
	reserve func(uint64) (func(), error),
) ([]string, int, func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}

	var result []string
	var seen map[string]struct{}
	if len(paths) > 1 && !stopAfterFirst {
		seen = make(map[string]struct{})
	}
	arraySize := uint64(1 + headerSize)
	var encodedSize uint64
	var retained, admitted uint64
	var releases []func()
	release := func() {
		for _, undo := range releases {
			undo()
		}
	}
	// The walker reuses its frames across filters. Charge each growth
	// before allocating, sharing the same chunks as retained locations.
	admit := func(size uint64) error {
		if reserve == nil {
			return nil
		}
		retained += size
		if retained <= admitted {
			return nil
		}
		delta := max(retained-admitted, 4096)
		undo, err := reserve(delta)
		if err != nil {
			return err
		}
		releases = append(releases, undo)
		admitted += delta
		return nil
	}
	var scratch []byte
	var releaseScratch func()
	defer func() {
		if releaseScratch != nil {
			releaseScratch()
		}
	}()
	visit := func(steps []searchLocationStep, value []byte) (bool, error) {
		matched, err := match(value)
		if err != nil {
			return false, err
		}
		if err := ctx.Err(); err != nil || !matched {
			return false, err
		}
		locationLength := searchLocationLength(steps)
		size := searchPathStringSize(locationLength)
		if 1+size > uint64(math.MaxUint32)+1 || maxBytes > 0 && 1+size > uint64(maxBytes) {
			return false, moerr.NewInvalidInputNoCtx("JSON_SEARCH result exceeds the byte limit")
		}
		if locationLength > cap(scratch) {
			var nextRelease func()
			if reserve != nil {
				nextRelease, err = reserve(uint64(locationLength))
				if err != nil {
					return false, err
				}
			}
			scratch = make([]byte, 0, locationLength)
			if releaseScratch != nil {
				releaseScratch()
			}
			releaseScratch = nextRelease
		}
		location, err := appendSearchLocation(scratch[:0], steps)
		if err != nil {
			return false, err
		}
		if _, ok := seen[string(location)]; ok {
			return false, nil
		}
		arraySize += valEntrySize + size
		encodedSize = arraySize
		if len(result) == 0 {
			encodedSize = 1 + size
		}
		if encodedSize > uint64(math.MaxUint32)+1 || maxBytes > 0 && encodedSize > uint64(maxBytes) {
			return false, moerr.NewInvalidInputNoCtx("JSON_SEARCH result exceeds the byte limit")
		}
		if reserve != nil {
			// Include the path bytes, spare string-slice capacity and, when
			// multiple filters overlap, the map's key and bucket storage.
			charge := uint64(len(location)) + 32
			if seen != nil {
				charge += 48
			}
			if err := admit(charge); err != nil {
				return false, err
			}
		}
		path := string(location)
		if seen != nil {
			seen[path] = struct{}{}
		}
		result = append(result, path)
		return stopAfterFirst, nil
	}
	walker := stringSearchWalker{ctx: ctx, visit: visit, admit: admit}
	for _, path := range paths {
		if path == nil {
			release()
			return nil, 0, nil, moerr.NewInvalidInputNoCtx("JSON search path is nil")
		}
		walker.steps = path.paths
		done, err := walker.walk(bj, 0, []int{0})
		if err != nil {
			release()
			return nil, 0, nil, err
		}
		if done {
			break
		}
	}
	return result, int(encodedSize), release, nil
}

// Each depth has a set of reachable filter positions, shared by all siblings.
// Expanding recursive legs at the current node before descending keeps both
// retained traversal state and stack depth independent of document width.
type stringSearchWalker struct {
	ctx      context.Context
	admit    func(uint64) error
	steps    []subPath
	frames   []searchFrame
	location []searchLocationStep
	visit    func([]searchLocationStep, []byte) (bool, error)
}

type searchFrame struct {
	positions []int
	child     []int
}

func appendSearchPosition(positions []int, leg int) []int {
	if len(positions) == 0 || positions[len(positions)-1] < leg {
		return append(positions, leg)
	}
	return positions
}

// The accepting position stays active for every descendant. Treat it
// as a virtual recursive leg instead of copying and extending the filter.
func (w *stringSearchWalker) step(leg int) subPath {
	if leg == len(w.steps) {
		return subPath{tp: subPathDoubleStar}
	}
	return w.steps[leg]
}

func (w *stringSearchWalker) walk(current ByteJson, depth int, reached []int) (bool, error) {
	if err := w.ctx.Err(); err != nil {
		return false, err
	}
	if depth == len(w.frames) {
		// One frame and one borrowed location per depth, including spare
		// capacity and overlap while the slices grow.
		if err := w.admit(256); err != nil {
			return false, err
		}
		w.frames = append(w.frames, searchFrame{})
	}
	frame := &w.frames[depth]
	positions := frame.positions[:0]
	for _, leg := range reached {
		for {
			if len(positions) > 0 && positions[len(positions)-1] >= leg {
				break
			}
			if len(positions) == cap(positions) {
				// Each position yields at most one child position.
				n := max(2*cap(positions), 1)
				if err := w.admit(16 * uint64(n)); err != nil {
					return false, err
				}
				buf := make([]int, 2*n)
				copy(buf, positions)
				positions, frame.child = buf[:len(positions):n], buf[n:n]
			}
			positions = append(positions, leg)
			if leg == len(w.steps) || w.steps[leg].tp != subPathDoubleStar {
				break
			}
			leg++
		}
	}
	frame.positions = positions
	accepted := positions[len(positions)-1] == len(w.steps)
	switch current.Type {
	case TpCodeString:
		if accepted {
			return w.visit(w.location, current.GetString())
		}
	case TpCodeObject:
		key, exact, relevant := w.memberSelection(positions)
		if !relevant {
			return false, nil
		}
		if exact {
			if child, exists := current.queryValByKeyExists([]byte(key)); exists {
				return w.walkMember(child, depth, positions, key)
			}
			return false, nil
		}
		for i := 0; i < current.GetElemCnt(); i++ {
			done, err := w.walkMember(current.GetObjectVal(i), depth, positions, util.UnsafeBytesToString(current.getObjectKey(i)))
			if done || err != nil {
				return done, err
			}
		}
	case TpCodeArray:
		count := current.GetElemCnt()
		low, high := count, -1
		for _, leg := range positions {
			if start, end := searchArrayRange(w.step(leg), count); start <= end {
				low, high = min(low, start), max(high, end)
			}
		}
		for i := low; i <= high; i++ {
			next := w.frames[depth].child[:0]
			for _, leg := range positions {
				step := w.step(leg)
				if step.tp == subPathDoubleStar {
					next = appendSearchPosition(next, leg)
					continue
				}
				start, end := searchArrayRange(step, count)
				if start <= i && i <= end {
					next = appendSearchPosition(next, leg+1)
				}
			}
			w.frames[depth].child = next
			if len(next) == 0 {
				if err := w.ctx.Err(); err != nil {
					return false, err
				}
				continue
			}
			w.location = append(w.location, searchLocationStep{index: i})
			done, err := w.walk(current.GetArrayElem(i), depth+1, next)
			w.location = w.location[:depth]
			if done || err != nil {
				return done, err
			}
		}
	}
	return false, nil
}

func searchArrayRange(step subPath, count int) (int, int) {
	switch step.tp {
	case subPathDoubleStar:
		return 0, count - 1
	case subPathIdx:
		index, _, _ := step.idx.genIndex(count)
		if step.idx.tp == numberIndices && index == subPathIdxALL {
			return 0, count - 1
		}
		if index >= 0 && index < count {
			return index, index
		}
	case subPathRange:
		if count > 0 {
			bounds := step.iRange.genRange(count)
			if bounds[0] >= 0 && bounds[1] >= 0 {
				return bounds[0], bounds[1]
			}
		}
	}
	return 0, -1
}

func (w *stringSearchWalker) memberSelection(positions []int) (key string, exact, relevant bool) {
	for _, leg := range positions {
		step := w.step(leg)
		switch step.tp {
		case subPathDoubleStar, subPathKeyWildcard:
			return "", false, true
		case subPathKey:
			if relevant && key != step.key {
				return "", false, true
			}
			key, relevant = step.key, true
		}
	}
	return key, relevant, relevant
}

func (w *stringSearchWalker) walkMember(child ByteJson, depth int, positions []int, key string) (bool, error) {
	next := w.frames[depth].child[:0]
	for _, leg := range positions {
		step := w.step(leg)
		switch step.tp {
		case subPathDoubleStar:
			next = appendSearchPosition(next, leg)
		case subPathKeyWildcard:
			next = appendSearchPosition(next, leg+1)
		case subPathKey:
			if step.key == key {
				next = appendSearchPosition(next, leg+1)
			}
		}
	}
	w.frames[depth].child = next
	if len(next) == 0 {
		return false, w.ctx.Err()
	}
	w.location = append(w.location, searchLocationStep{key: key, index: -1})
	done, err := w.walk(child, depth+1, next)
	w.location = w.location[:depth]
	return done, err
}

// Object keys borrow the validated document. The traversal keeps only one
// location step per depth and formats a path only after matching a string.
type searchLocationStep struct {
	key   string
	index int // -1 identifies an object key (including the empty key).
}

func searchLocationLength(steps []searchLocationStep) int {
	length := 1 // $
	var index [20]byte
	for _, step := range steps {
		if step.index >= 0 {
			length += 2 + len(strconv.AppendInt(index[:0], int64(step.index), 10))
			continue
		}
		length += 1 + len(step.key) // dot and key bytes
		if canEmitUnquotedSearchKey(step.key) {
			continue
		}
		length += 2 // quotes
		for i := 0; i < len(step.key); i++ {
			switch c := step.key[i]; c {
			case '"', '\\', '\b', '\f', '\n', '\r', '\t':
				length++
			default:
				if c < ' ' {
					length += 5 // \u00xx
				}
			}
		}
	}
	return length
}

func appendSearchLocation(dst []byte, steps []searchLocationStep) ([]byte, error) {
	dst = append(dst, '$')
	for _, step := range steps {
		if step.index >= 0 {
			dst = append(dst, '[')
			dst = strconv.AppendInt(dst, int64(step.index), 10)
			dst = append(dst, ']')
			continue
		}
		dst = append(dst, '.')
		if canEmitUnquotedSearchKey(step.key) {
			dst = append(dst, step.key...)
			continue
		}
		var err error
		dst, err = appendString(dst, step.key)
		if err != nil {
			return nil, err
		}
	}
	return dst, nil
}

func searchPathStringSize(length int) uint64 {
	return uint64(length) + uint64(max(1, (bits.Len(uint(length))+6)/7))
}

// WriteSearchStringPaths searches in filter order and writes the bounded binary
// result directly into the caller's destination. A single path is a JSON
// string. reserve, when supplied, accounts for the retained temporary paths.
func (bj ByteJson) WriteSearchStringPaths(
	ctx context.Context,
	paths []*Path,
	match func([]byte) (bool, error),
	stopAfterFirst bool,
	maxBytes int,
	reserve func(uint64) (func(), error),
	write func(int, func([]byte) error) error,
) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	locations, size, release, err := bj.searchStringPaths(ctx, paths, match, stopAfterFirst, maxBytes, reserve)
	if err != nil {
		return false, err
	}
	defer release()
	if err := ctx.Err(); err != nil || len(locations) == 0 {
		return false, err
	}
	err = write(size, func(dst []byte) error {
		return encodeSearchStringPaths(ctx, locations, dst)
	})
	return err == nil, err
}

func encodeSearchStringPaths(ctx context.Context, locations []string, dst []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(locations) == 1 {
		dst[0] = byte(TpCodeString)
		lengthSize := binary.PutUvarint(dst[1:], uint64(len(locations[0])))
		copy(dst[1+lengthSize:], locations[0])
		return ctx.Err()
	}
	dst[0] = byte(TpCodeArray)
	endian.PutUint32(dst[1:], uint32(len(locations)))
	endian.PutUint32(dst[1+docSizeOff:], uint32(len(dst)-1))
	offset := 1 + headerSize + len(locations)*valEntrySize
	for i, location := range locations {
		if i%queryCheckInterval == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		entry := 1 + headerSize + i*valEntrySize
		dst[entry] = byte(TpCodeString)
		endian.PutUint32(dst[entry+valTypeSize:], uint32(offset-1))
		offset += binary.PutUvarint(dst[offset:], uint64(len(location)))
		offset += copy(dst[offset:], location)
	}
	return ctx.Err()
}

// Search results are also inputs to the legacy path parser. Its byte-based
// separator rule can split a UTF-8 identifier, so quote those keys.
func canEmitUnquotedSearchKey(key string) bool {
	if !isSearchPathIdentifier(key) {
		return false
	}
	for i := 0; i < len(key); i++ {
		if isJSONPathSpace(key[i], false) {
			return false
		}
	}
	return true
}

// JSON path names without quotes use ECMAScript identifier characters.
func isSearchPathIdentifier(key string) bool {
	for i, r := range key {
		if r == '$' || r == '_' || unicode.IsLetter(r) || unicode.In(r, unicode.Nl, unicode.Other_ID_Start) {
			continue
		}
		if i != 0 && (unicode.In(r, unicode.Mn, unicode.Mc, unicode.Nd, unicode.Pc, unicode.Other_ID_Continue) || r == '\u200c' || r == '\u200d') {
			continue
		}
		return false
	}
	return key != ""
}
