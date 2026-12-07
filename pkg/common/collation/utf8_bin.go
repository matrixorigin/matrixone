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

package collation

// CompareUTF8Bin compares UTF-8 bytes using PAD SPACE semantics. Valid UTF-8
// has the same lexical order as its Unicode code points. Missing bytes compare
// as spaces, including when the longer value ends with control characters.
func CompareUTF8Bin(left, right string) int {
	for len(left) != 0 && len(right) != 0 {
		if left[0] < right[0] {
			return -1
		}
		if left[0] > right[0] {
			return 1
		}
		left, right = left[1:], right[1:]
	}
	for i := 0; i < len(left); i++ {
		if left[i] < ' ' {
			return -1
		}
		if left[i] > ' ' {
			return 1
		}
	}
	for i := 0; i < len(right); i++ {
		if right[i] < ' ' {
			return 1
		}
		if right[i] > ' ' {
			return -1
		}
	}
	return 0
}
