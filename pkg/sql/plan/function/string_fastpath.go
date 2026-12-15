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

import "unicode/utf8"

// isASCIIString reports whether every byte is ASCII. Non-ASCII and invalid
// UTF-8 input both take the general rune path, preserving existing semantics.
func isASCIIString(value string) bool {
	for i := 0; i < len(value); i++ {
		if value[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

// stringRuneCount avoids UTF-8 rune decoding for the common ASCII case.
func stringRuneCount(value string) int {
	if isASCIIString(value) {
		return len(value)
	}
	return utf8.RuneCountInString(value)
}
