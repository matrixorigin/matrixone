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

package functionUtil

import "bytes"

// RemoveEscapeChar returns a decoded copy of src.
func RemoveEscapeChar(src []byte, escapeChar byte) []byte {
	return RemoveEscapeCharInPlace(bytes.Clone(src), escapeChar)
}

// RemoveEscapeCharInPlace decodes escapes in an owned buffer. The output
// never overtakes the input. A trailing unpaired escape stays literal.
func RemoveEscapeCharInPlace(src []byte, escapeChar byte) []byte {
	dst := src[:0]
	for {
		i := bytes.IndexByte(src, escapeChar)
		if i < 0 || i+1 == len(src) {
			return append(dst, src...)
		}
		dst = append(dst, src[:i]...)
		dst = append(dst, src[i+1])
		src = src[i+2:]
	}
}
