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

package sqlcompat

import "testing"

func TestQuoteGoString(t *testing.T) {
	tests := []struct {
		name, input, want string
	}{
		{"empty", "", `""`},
		{"punctuation", `a"b\c'd`, `"a\"b\\c'd"`},
		{"control characters", "\a\b\f\n\r\t\v\x00\x7f", `"\a\b\f\n\r\t\v\x00\x7f"`},
		{"Unicode 15 printability", "😀\uFFFD\u00a0\ua7cb\U000105c0", `"😀�\u00a0\ua7cb\U000105c0"`},
		{"invalid UTF-8", "\xff\xc0\xaf", `"\xff\xc0\xaf"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := QuoteGoString(tt.input); got != tt.want {
				t.Errorf("QuoteGoString(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}
