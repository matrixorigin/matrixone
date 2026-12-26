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

package bytejson

import (
	"bytes"
	"math/bits"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
)

type searchPathStep struct {
	isArray bool
	index   int
	key     []byte
}

type searchScanFrame struct {
	node  ByteJson
	index int
}

type jsonSearchState struct {
	stopAfterFirst bool
	needDedup      bool
	match          func([]byte) (bool, error)
	check          func() error
	steps          []searchPathStep
	results        []string
	seenLocations  map[string]struct{}
	done           bool
	ops            uint64
}

// Search traverses bj (or the subtrees selected by paths when len(paths) > 0)
// and returns the distinct canonical JSON path locations of JSON string scalar
// values for which match returns true.
//
// Object keys and non-string scalar values (numbers, booleans, JSON null,
// temporal and opaque values) are never matched. When stopAfterFirst is true,
// traversal stops immediately after the first match. Overlapping path filters
// and recursive descent matches are deduplicated by exact location while
// preserving deterministic traversal order.
func (bj ByteJson) Search(
	paths []*Path,
	stopAfterFirst bool,
	match func([]byte) (bool, error),
	check func() error,
) ([]string, error) {
	if match == nil {
		return nil, nil
	}

	var stepBuf [16]searchPathStep
	state := jsonSearchState{
		stopAfterFirst: stopAfterFirst,
		needDedup:      !stopAfterFirst && (len(paths) > 1 || (len(paths) == 1 && !paths[0].IsSimple())),
		match:          match,
		check:          check,
		steps:          stepBuf[:0],
	}

	if len(paths) == 0 {
		if err := state.scanSubtree(bj); err != nil {
			return nil, err
		}
		return state.results, nil
	}

	for _, path := range paths {
		if state.done {
			break
		}
		if path == nil {
			continue
		}
		if path.flag&pathFlagDoubleStar != 0 {
			if err := state.seekDoubleStarNFA(bj, path); err != nil {
				return nil, err
			}
			continue
		}
		if err := state.seekPath(bj, path, 0); err != nil {
			return nil, err
		}
	}
	return state.results, nil
}

// BuildJSONSearchResult encodes matched JSON_SEARCH path locations into the
// MySQL JSON return shape: one location becomes a JSON string scalar, and two
// or more locations become a JSON array of string scalars.
func BuildJSONSearchResult(locations []string) ByteJson {
	if len(locations) == 0 {
		return Null
	}
	if len(locations) == 1 {
		return ByteJson{
			Type: TpCodeString,
			Data: appendBinaryString(nil, locations[0]),
		}
	}
	elems := make([]ByteJson, len(locations))
	for i, loc := range locations {
		elems[i] = ByteJson{
			Type: TpCodeString,
			Data: appendBinaryString(nil, loc),
		}
	}
	return buildBinaryJSONArray(elems)
}

func (s *jsonSearchState) checkCancel() error {
	if s.check == nil {
		return nil
	}
	s.ops++
	if s.ops&63 == 1 {
		return s.check()
	}
	return nil
}

func (s *jsonSearchState) matchStringNode(node ByteJson) error {
	if err := s.checkCancel(); err != nil {
		return err
	}
	matched, err := s.match(node.GetString())
	if err != nil || !matched {
		return err
	}
	loc, err := formatSearchLocation(s.steps)
	if err != nil {
		return err
	}
	if s.needDedup {
		if s.seenLocations == nil {
			s.seenLocations = make(map[string]struct{})
		}
		if _, dup := s.seenLocations[loc]; dup {
			return nil
		}
		s.seenLocations[loc] = struct{}{}
	}
	s.results = append(s.results, loc)
	if s.stopAfterFirst {
		s.done = true
	}
	return nil
}

func (s *jsonSearchState) scanSubtree(root ByteJson) error {
	if s.done {
		return nil
	}
	if root.Type != TpCodeObject && root.Type != TpCodeArray {
		if root.Type != TpCodeString {
			return nil
		}
		return s.matchStringNode(root)
	}

	baseStepLen := len(s.steps)
	defer func() {
		s.steps = s.steps[:baseStepLen]
	}()

	var frameBuf [16]searchScanFrame
	frames := frameBuf[:1]
	frames[0] = searchScanFrame{node: root}

	for len(frames) > 0 && !s.done {
		if err := s.checkCancel(); err != nil {
			return err
		}
		top := &frames[len(frames)-1]
		if top.index >= top.node.GetElemCnt() {
			frames = frames[:len(frames)-1]
			if len(frames) > 0 {
				s.steps = s.steps[:len(s.steps)-1]
			}
			continue
		}

		idx := top.index
		top.index++

		var step searchPathStep
		var child ByteJson
		if top.node.Type == TpCodeObject {
			step = searchPathStep{key: top.node.getObjectKey(idx)}
			child = top.node.getObjectVal(idx)
		} else {
			step = searchPathStep{isArray: true, index: idx}
			child = top.node.getArrayElem(idx)
		}

		switch child.Type {
		case TpCodeString:
			s.steps = append(s.steps, step)
			err := s.matchStringNode(child)
			s.steps = s.steps[:len(s.steps)-1]
			if err != nil {
				return err
			}
		case TpCodeObject, TpCodeArray:
			if len(s.steps)+2 > JSONDocumentMaxNestingDepth {
				return newJSONDocumentDepthError(JSONDocumentMaxNestingDepth)
			}
			s.steps = append(s.steps, step)
			frames = append(frames, searchScanFrame{node: child})
		}
	}
	return nil
}

func bitsetSet(bitsSlice []uint64, idx int) {
	bitsSlice[idx>>6] |= uint64(1) << (uint(idx) & 63)
}

func bitsetHas(bitsSlice []uint64, idx int) bool {
	return (bitsSlice[idx>>6] & (uint64(1) << (uint(idx) & 63))) != 0
}

func bitsetIsZero(bitsSlice []uint64) bool {
	for _, w := range bitsSlice {
		if w != 0 {
			return false
		}
	}
	return true
}

// searchDoubleStarNFA evaluates paths containing one or more ** legs in a
// single tree-DFS pass using an O(depth * pathLen) active-state bitset slab
// (stack-backed for paths <= 63 legs), avoiding any per-node visited map and
// preventing exponential backtracking on multi-** paths.
type searchDoubleStarNFA struct {
	legs   []subPath
	words  int
	inline [256]uint64
	slab   []uint64
}

func (s *jsonSearchState) seekDoubleStarNFA(root ByteJson, path *Path) error {
	pathLen := len(path.paths)
	words := (pathLen + 64) / 64
	need := (JSONDocumentMaxNestingDepth + 1) * 2 * words
	nfa := searchDoubleStarNFA{
		legs:  path.paths,
		words: words,
	}
	if need <= len(nfa.inline) {
		nfa.slab = nfa.inline[:need]
	} else {
		nfa.slab = make([]uint64, need)
	}
	bitsetSet(nfa.activeAt(0), 0)
	return nfa.dfs(s, root)
}

func (n *searchDoubleStarNFA) activeAt(depth int) []uint64 {
	off := depth * 2 * n.words
	return n.slab[off : off+n.words]
}

func (n *searchDoubleStarNFA) baseAt(depth int) []uint64 {
	off := (depth*2 + 1) * n.words
	return n.slab[off : off+n.words]
}

func (n *searchDoubleStarNFA) dfs(s *jsonSearchState, node ByteJson) error {
	if s.done {
		return nil
	}
	if err := s.checkCancel(); err != nil {
		return err
	}
	depth := len(s.steps)
	if (node.Type == TpCodeObject || node.Type == TpCodeArray) &&
		depth+1 > JSONDocumentMaxNestingDepth {
		return newJSONDocumentDepthError(JSONDocumentMaxNestingDepth)
	}

	pathLen := len(n.legs)
	active := n.activeAt(depth)
	for i := 0; i < pathLen; i++ {
		if bitsetHas(active, i) && n.legs[i].tp == subPathDoubleStar {
			bitsetSet(active, i+1)
		}
	}
	if bitsetHas(active, pathLen) {
		return s.scanSubtree(node)
	}

	switch node.Type {
	case TpCodeObject:
		cnt := node.GetElemCnt()
		if cnt == 0 {
			return nil
		}
		baseNext := n.baseAt(depth)
		clear(baseNext)
		hasKeyLeg := false
		for wi, w := range active {
			for w != 0 {
				b := bits.TrailingZeros64(w)
				i := wi*64 + b
				w &= w - 1
				if i >= pathLen {
					break
				}
				switch n.legs[i].tp {
				case subPathDoubleStar:
					bitsetSet(baseNext, i)
				case subPathKeyWildcard:
					bitsetSet(baseNext, i+1)
				case subPathKey:
					hasKeyLeg = true
				}
			}
		}
		if !hasKeyLeg && bitsetIsZero(baseNext) {
			return nil
		}
		childNext := n.activeAt(depth + 1)
		for idx := 0; idx < cnt && !s.done; idx++ {
			if err := s.checkCancel(); err != nil {
				return err
			}
			keyBytes := node.getObjectKey(idx)
			copy(childNext, baseNext)
			if hasKeyLeg {
				for wi, w := range active {
					for w != 0 {
						b := bits.TrailingZeros64(w)
						i := wi*64 + b
						w &= w - 1
						if i >= pathLen {
							break
						}
						if n.legs[i].tp == subPathKey &&
							bytes.Equal(keyBytes, util.UnsafeStringToBytes(n.legs[i].key)) {
							bitsetSet(childNext, i+1)
						}
					}
				}
			}
			if bitsetIsZero(childNext) {
				continue
			}
			s.steps = append(s.steps, searchPathStep{key: keyBytes})
			err := n.dfs(s, node.getObjectVal(idx))
			s.steps = s.steps[:len(s.steps)-1]
			if err != nil {
				return err
			}
		}
		return nil

	case TpCodeArray:
		cnt := node.GetElemCnt()
		if cnt == 0 {
			return nil
		}
		baseNext := n.baseAt(depth)
		clear(baseNext)
		hasIdxOrRange := false
		for wi, w := range active {
			for w != 0 {
				b := bits.TrailingZeros64(w)
				i := wi*64 + b
				w &= w - 1
				if i >= pathLen {
					break
				}
				switch n.legs[i].tp {
				case subPathDoubleStar:
					bitsetSet(baseNext, i)
				case subPathIdx:
					if n.legs[i].idx.tp == numberIndices && n.legs[i].idx.num == subPathIdxALL {
						bitsetSet(baseNext, i+1)
					} else {
						hasIdxOrRange = true
					}
				case subPathRange:
					hasIdxOrRange = true
				}
			}
		}
		if !hasIdxOrRange && bitsetIsZero(baseNext) {
			return nil
		}
		childNext := n.activeAt(depth + 1)
		for idx := 0; idx < cnt && !s.done; idx++ {
			if err := s.checkCancel(); err != nil {
				return err
			}
			copy(childNext, baseNext)
			if hasIdxOrRange {
				for wi, w := range active {
					for w != 0 {
						b := bits.TrailingZeros64(w)
						i := wi*64 + b
						w &= w - 1
						if i >= pathLen {
							break
						}
						switch n.legs[i].tp {
						case subPathIdx:
							if n.legs[i].idx.tp == numberIndices && n.legs[i].idx.num == subPathIdxALL {
								continue
							}
							targetIdx, _, last := n.legs[i].idx.genIndex(cnt)
							if !(last && targetIdx < 0) && targetIdx == idx {
								bitsetSet(childNext, i+1)
							}
						case subPathRange:
							se := n.legs[i].iRange.genRange(cnt)
							if se[0] >= 0 && se[1] >= 0 && se[0] <= idx && idx <= se[1] {
								bitsetSet(childNext, i+1)
							}
						}
					}
				}
			}
			if bitsetIsZero(childNext) {
				continue
			}
			s.steps = append(s.steps, searchPathStep{isArray: true, index: idx})
			err := n.dfs(s, node.getArrayElem(idx))
			s.steps = s.steps[:len(s.steps)-1]
			if err != nil {
				return err
			}
		}
		return nil

	default:
		return nil
	}
}

func (s *jsonSearchState) seekPath(
	node ByteJson,
	path *Path,
	pathIdx int,
) error {
	baseStepLen := len(s.steps)
	defer func() {
		s.steps = s.steps[:baseStepLen]
	}()

	for {
		if s.done {
			return nil
		}
		if err := s.checkCancel(); err != nil {
			return err
		}
		if (node.Type == TpCodeObject || node.Type == TpCodeArray) &&
			len(s.steps)+1 > JSONDocumentMaxNestingDepth {
			return newJSONDocumentDepthError(JSONDocumentMaxNestingDepth)
		}
		if pathIdx >= len(path.paths) {
			return s.scanSubtree(node)
		}

		sub := path.paths[pathIdx]
		switch sub.tp {
		case subPathKey:
			if node.Type != TpCodeObject {
				return nil
			}
			keyBytes := util.UnsafeStringToBytes(sub.key)
			val, exists := node.queryValByKeyExists(keyBytes)
			if !exists {
				return nil
			}
			s.steps = append(s.steps, searchPathStep{key: keyBytes})
			node = val
			pathIdx++

		case subPathKeyWildcard:
			if node.Type != TpCodeObject {
				return nil
			}
			cnt := node.GetElemCnt()
			for i := 0; i < cnt && !s.done; i++ {
				s.steps = append(s.steps, searchPathStep{key: node.getObjectKey(i)})
				err := s.seekPath(node.getObjectVal(i), path, pathIdx+1)
				s.steps = s.steps[:len(s.steps)-1]
				if err != nil {
					return err
				}
			}
			return nil

		case subPathIdx:
			// MySQL 8.0 JSON_SEARCH passes auto_wrap=false: array selectors
			// match actual JSON arrays only.
			if node.Type != TpCodeArray {
				return nil
			}
			cnt := node.GetElemCnt()
			idx, _, last := sub.idx.genIndex(cnt)
			if (last && idx < 0) || cnt <= idx {
				return nil
			}
			if idx == subPathIdxALL {
				for i := 0; i < cnt && !s.done; i++ {
					s.steps = append(s.steps, searchPathStep{isArray: true, index: i})
					err := s.seekPath(node.getArrayElem(i), path, pathIdx+1)
					s.steps = s.steps[:len(s.steps)-1]
					if err != nil {
						return err
					}
				}
				return nil
			}
			s.steps = append(s.steps, searchPathStep{isArray: true, index: idx})
			node = node.getArrayElem(idx)
			pathIdx++

		case subPathRange:
			if node.Type != TpCodeArray {
				return nil
			}
			cnt := node.GetElemCnt()
			if cnt == 0 {
				return nil
			}
			se := sub.iRange.genRange(cnt)
			if se[0] < 0 || se[1] < 0 {
				return nil
			}
			for i := se[0]; i <= se[1] && !s.done; i++ {
				s.steps = append(s.steps, searchPathStep{isArray: true, index: i})
				err := s.seekPath(node.getArrayElem(i), path, pathIdx+1)
				s.steps = s.steps[:len(s.steps)-1]
				if err != nil {
					return err
				}
			}
			return nil

		default:
			return nil
		}
	}
}

func isASCIIJSONSpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '\v' || b == '\f'
}

func trimSearchASCII(pg *pathGenerator) {
	for pg.hasNext() && isASCIIJSONSpace(pg.front()) {
		pg.next()
	}
}

func isSearchECMAScriptStart(r rune) bool {
	return r == '$' || r == '_' || unicode.IsLetter(r) || unicode.In(r, unicode.Nl)
}

func isSearchECMAScriptPart(r rune) bool {
	return isSearchECMAScriptStart(r) ||
		unicode.In(r, unicode.Nd, unicode.Mn, unicode.Mc, unicode.Pc) ||
		r == '\u200c' || r == '\u200d'
}

// isSearchECMAScriptIdentifier matches MySQL 8.0 JSON path unquoted member
// identifier rules on Unicode codepoints (ECMAScript IdentifierStart /
// IdentifierPart) without altering shared bytejson identifier helpers.
func isSearchECMAScriptIdentifier(key string) bool {
	if len(key) == 0 || !utf8.ValidString(key) {
		return false
	}
	for i, r := range key {
		if i == 0 {
			if !isSearchECMAScriptStart(r) {
				return false
			}
			continue
		}
		if !isSearchECMAScriptPart(r) {
			return false
		}
	}
	return true
}

func generateSearchKey(pg *pathGenerator, legs []subPath) ([]subPath, bool) {
	pg.next()
	trimSearchASCII(pg)
	if !pg.hasNext() {
		return nil, false
	}
	if pg.front() == '*' {
		pg.next()
		return append(legs, subPath{tp: subPathKeyWildcard, key: "*"}), true
	}
	var key string
	if pg.front() == '"' {
		start := pg.pos
		pg.next()
		for pg.hasNext() && pg.front() != '"' {
			if pg.next() == '\\' {
				if !pg.hasNext() {
					return nil, false
				}
				pg.next()
			}
		}
		if !pg.hasNext() {
			return nil, false
		}
		pg.next()
		var ok bool
		key, ok = unquoteQuotedPathKey(pg.pathStr[start:pg.pos])
		if !ok {
			return nil, false
		}
	} else {
		key, _ = pg.nextUtil(func(b byte) bool {
			return !(isASCIIJSONSpace(b) || b == '.' || b == '[' || b == '*')
		})
		if len(key) == 0 {
			return nil, false
		}
		if strings.IndexByte(key, '\\') >= 0 {
			var ok bool
			key, ok = unquoteQuotedPathKey(`"` + key + `"`)
			if !ok {
				return nil, false
			}
		}
		if !isSearchECMAScriptIdentifier(key) {
			return nil, false
		}
	}
	return append(legs, subPath{tp: subPathKey, key: key}), true
}

func trySearchNumberIndex(pg *pathGenerator) (int, bool) {
	str, _ := pg.nextUtil(func(b byte) bool {
		return b >= '0' && b <= '9'
	})
	if len(str) == 0 {
		return 0, false
	}
	index, err := strconv.ParseUint(str, 10, 32)
	if err != nil {
		return 0, false
	}
	return int(index), true
}

func trySearchArrayIndex(pg *pathGenerator, rs *subPathIndices) bool {
	rs.num = 0
	if pg.tryNext(lastKeyLen) == lastKey {
		rs.tp = lastIndices
		pg.skip(lastKeyLen)
		trimSearchASCII(pg)
		if pg.hasNext() && pg.front() == '-' {
			pg.next()
			trimSearchASCII(pg)
			idx, ok := trySearchNumberIndex(pg)
			if !ok {
				return false
			}
			rs.num = idx
			return true
		}
		return true
	}
	idx, ok := trySearchNumberIndex(pg)
	if !ok {
		return false
	}
	rs.tp = numberIndices
	rs.num = idx
	return true
}

// generateSearchIndex matches MySQL 8.0 parse_array_leg / parse_array_index
// whitespace and range validation rules without altering shared path.go callers.
func generateSearchIndex(pg *pathGenerator, legs []subPath) ([]subPath, bool) {
	pg.next()
	trimSearchASCII(pg)
	if !pg.hasNext() {
		return nil, false
	}
	if pg.front() == '*' {
		pg.next()
		legs = append(legs, subPath{
			tp: subPathIdx,
			idx: &subPathIndices{
				tp:  numberIndices,
				num: subPathIdxALL,
			},
		})
	} else {
		i1 := &subPathIndices{}
		if !trySearchArrayIndex(pg, i1) {
			return nil, false
		}
		trimSearchASCII(pg)
		if !pg.hasNext() {
			return nil, false
		}
		if len(pg.pathStr)-pg.pos > 3 &&
			isASCIIJSONSpace(pg.pathStr[pg.pos-1]) &&
			pg.pathStr[pg.pos] == 't' &&
			pg.pathStr[pg.pos+1] == 'o' &&
			isASCIIJSONSpace(pg.pathStr[pg.pos+2]) {
			pg.skip(3)
			trimSearchASCII(pg)
			i2 := &subPathIndices{}
			if !trySearchArrayIndex(pg, i2) {
				return nil, false
			}
			if i1.tp == i2.tp && ((i1.tp == lastIndices && i1.num < i2.num) ||
				(i1.tp == numberIndices && i1.num > i2.num)) {
				return nil, false
			}
			legs = append(legs, subPath{
				tp: subPathRange,
				iRange: &subPathRangeExpr{
					start: i1,
					end:   i2,
				},
			})
		} else {
			legs = append(legs, subPath{
				tp:  subPathIdx,
				idx: i1,
			})
		}
	}
	trimSearchASCII(pg)
	if !pg.hasNext() || pg.next() != ']' {
		return nil, false
	}
	return legs, true
}

// ParseSearchJsonPath parses a JSON path filter for JSON_SEARCH with MySQL 8.0
// codepoint-exact ECMAScript validation for unquoted member names.
func ParseSearchJsonPath(path string) (Path, error) {
	var p Path
	if !utf8.ValidString(path) {
		return p, moerr.NewInvalidInputNoCtxf("invalid json path '%s'", path)
	}
	pg := newPathGenerator(path)
	trimSearchASCII(pg)
	if !pg.hasNext() || pg.next() != '$' {
		return p, moerr.NewInvalidInputNoCtxf("invalid json path '%s'", path)
	}
	trimSearchASCII(pg)
	subPaths := make([]subPath, 0, 8)
	var ok bool
	for pg.hasNext() {
		switch pg.front() {
		case '.':
			subPaths, ok = generateSearchKey(pg, subPaths)
		case '[':
			subPaths, ok = generateSearchIndex(pg, subPaths)
		case '*':
			subPaths, ok = pg.generateDoubleStar(subPaths)
		default:
			ok = false
		}
		if !ok {
			return p, moerr.NewInvalidInputNoCtxf("invalid json path '%s'", path)
		}
		trimSearchASCII(pg)
	}
	if len(subPaths) > 0 && subPaths[len(subPaths)-1].tp == subPathDoubleStar {
		return p, moerr.NewInvalidInputNoCtxf("invalid json path '%s'", path)
	}
	p.init(subPaths)
	return p, nil
}

func formatSearchLocation(steps []searchPathStep) (string, error) {
	buf := make([]byte, 0, 1+len(steps)*8)
	buf = append(buf, '$')
	for _, st := range steps {
		if st.isArray {
			buf = append(buf, '[')
			buf = strconv.AppendInt(buf, int64(st.index), 10)
			buf = append(buf, ']')
			continue
		}
		buf = append(buf, '.')
		keyStr := util.UnsafeBytesToString(st.key)
		if isSearchECMAScriptIdentifier(keyStr) {
			buf = append(buf, st.key...)
		} else {
			var err error
			buf, err = appendString(buf, keyStr)
			if err != nil {
				return "", err
			}
		}
	}
	return string(buf), nil
}
