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
	"strconv"
	"unicode"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// NewRecursiveSearchPath returns the implicit JSON_SEARCH filter that walks
// every value in the document. The public path parser intentionally rejects a
// bare double-star token, so this package-owned constructor keeps the
// internal traversal contract explicit.
func NewRecursiveSearchPath() *Path {
	return &Path{paths: []subPath{{tp: subPathDoubleStar}}}
}

// SearchStringPaths returns the complete locations of matching string values
// in the subtrees selected by paths. Overlapping filters are deduplicated.
// The callback receives a view into the source document which is valid only
// during the call.
//
// A non-positive maxResults or maxBytes means that the corresponding result
// limit is disabled. JSON_SEARCH callers should supply both limits.
func (bj ByteJson) SearchStringPaths(
	ctx context.Context,
	paths []*Path,
	match func([]byte) (bool, error),
	stopAfterFirst bool,
	maxResults int,
	maxBytes int,
) ([]string, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	result := make([]string, 0, min(len(paths), 8))
	seen := make(map[string]struct{})
	totalBytes := 0
	location := append(make([]byte, 0, 64), '$')

	// Different placements of successive recursive legs can reach the same
	// node with the same remaining filter. Explore that state once per path.
	type recursiveState struct {
		node *byte
		leg  *subPath
	}
	var visited map[recursiveState]struct{}
	var firstRecursive *subPath
	var walk func(ByteJson, []subPath) (bool, error)
	walkMember := func(child ByteJson, filter []subPath, key string) (bool, error) {
		prefix := len(location)
		location = append(location, '.')
		if isSearchPathIdentifier(key) {
			location = append(location, key...)
		} else {
			var err error
			location, err = appendString(location, key)
			if err != nil {
				return false, err
			}
		}
		done, err := walk(child, filter)
		location = location[:prefix]
		return done, err
	}
	walkIndex := func(parent ByteJson, filter []subPath, index int) (bool, error) {
		prefix := len(location)
		location = append(location, '[')
		location = strconv.AppendInt(location, int64(index), 10)
		location = append(location, ']')
		done, err := walk(parent.GetArrayElem(index), filter)
		location = location[:prefix]
		return done, err
	}
	walk = func(current ByteJson, filter []subPath) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if len(filter) == 0 {
			if current.Type != TpCodeString {
				return false, nil
			}
			if _, ok := seen[string(location)]; ok {
				return false, nil
			}
			matched, err := match(current.GetString())
			if err != nil || !matched {
				return false, err
			}
			if maxResults > 0 && len(result) >= maxResults {
				return false, moerr.NewInvalidInputNoCtx("JSON_SEARCH result exceeds the path-count limit")
			}
			if maxBytes > 0 && len(location) > maxBytes-totalBytes {
				return false, moerr.NewInvalidInputNoCtx("JSON_SEARCH result exceeds the byte limit")
			}
			matchedPath := string(location)
			seen[matchedPath] = struct{}{}
			result = append(result, matchedPath)
			totalBytes += len(location)
			return stopAfterFirst, nil
		}

		sub, remaining := &filter[0], filter[1:]
		if sub.tp == subPathDoubleStar {
			if current.Type != TpCodeObject && current.Type != TpCodeArray && current.Type != TpCodeString {
				return false, nil
			}
			if visited != nil && sub != firstRecursive {
				// These payloads are distinct positions in a canonical ByteJSON
				// document. Keys hold offsets by address without copying paths.
				state := recursiveState{node: &current.Data[0], leg: sub}
				if _, ok := visited[state]; ok {
					return false, nil
				}
				visited[state] = struct{}{}
			}
			done, err := walk(current, remaining)
			if err != nil || done {
				return done, err
			}
			switch current.Type {
			case TpCodeObject:
				for i := 0; i < current.GetElemCnt(); i++ {
					done, err = walkMember(current.GetObjectVal(i), filter, string(current.getObjectKey(i)))
					if err != nil || done {
						return done, err
					}
				}
			case TpCodeArray:
				for i := 0; i < current.GetElemCnt(); i++ {
					done, err = walkIndex(current, filter, i)
					if err != nil || done {
						return done, err
					}
				}
			}
			return false, nil
		}

		switch current.Type {
		case TpCodeObject:
			switch sub.tp {
			case subPathKey:
				child, exists := current.queryValByKeyExists([]byte(sub.key))
				if exists {
					return walkMember(child, remaining, sub.key)
				}
			case subPathKeyWildcard:
				for i := 0; i < current.GetElemCnt(); i++ {
					done, err := walkMember(current.GetObjectVal(i), remaining, string(current.getObjectKey(i)))
					if err != nil || done {
						return done, err
					}
				}
			}

		case TpCodeArray:
			count := current.GetElemCnt()
			switch sub.tp {
			case subPathIdx:
				idx, _, last := sub.idx.genIndex(count)
				if last && idx < 0 || count <= idx {
					return false, nil
				}
				if idx == subPathIdxALL {
					for i := 0; i < count; i++ {
						done, err := walkIndex(current, remaining, i)
						if err != nil || done {
							return done, err
						}
					}
					return false, nil
				}
				return walkIndex(current, remaining, idx)
			case subPathRange:
				if count == 0 {
					return false, nil
				}
				bounds := sub.iRange.genRange(count)
				if bounds[0] < 0 || bounds[1] < 0 {
					return false, nil
				}
				for i := bounds[0]; i <= bounds[1]; i++ {
					done, err := walkIndex(current, remaining, i)
					if err != nil || done {
						return done, err
					}
				}
			}
		}
		return false, nil
	}

	for _, path := range paths {
		if path == nil {
			return nil, moerr.NewInvalidInputNoCtx("JSON search path is nil")
		}
		// A user path selects the root of a search, not just a string leaf.
		// Extend a private copy so callers' parsed paths remain unchanged.
		steps := path.paths
		visited = nil
		firstRecursive = nil
		if len(steps) == 0 || steps[len(steps)-1].tp != subPathDoubleStar {
			steps = make([]subPath, len(path.paths)+1)
			copy(steps, path.paths)
			steps[len(path.paths)] = subPath{tp: subPathDoubleStar}
			if path.flag&pathFlagDoubleStar != 0 {
				for i := range steps {
					if steps[i].tp == subPathDoubleStar {
						firstRecursive = &steps[i]
						visited = make(map[recursiveState]struct{})
						break
					}
				}
			}
		}
		done, err := walk(bj, steps)
		if err != nil {
			return nil, err
		}
		if done {
			break
		}
	}
	return result, nil
}

// JSON path names without quotes use ECMAScript identifier characters.
func isSearchPathIdentifier(key string) bool {
	for i, r := range key {
		if r == '$' || r == '_' || unicode.IsLetter(r) || unicode.Is(unicode.Nl, r) {
			continue
		}
		if i != 0 && (unicode.In(r, unicode.Mn, unicode.Mc, unicode.Nd, unicode.Pc) || r == '\u200c' || r == '\u200d') {
			continue
		}
		return false
	}
	return key != ""
}
