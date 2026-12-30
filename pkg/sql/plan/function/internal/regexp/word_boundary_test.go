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

package regexp

import (
	"strings"
	"testing"
)

func TestUnicodeWordBoundaryAllExecutors(t *testing.T) {
	for _, tc := range []struct {
		name    string
		pattern string
		prefix  string
	}{
		{name: "onepass", pattern: `\A(?:é|A| )\b1\z`},
		{name: "bitstate", pattern: `(a|ab)*\b1$`},
		{name: "nfa", pattern: `(a|ab)*\b1$`, prefix: strings.Repeat("x", 1<<18)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			unicodeRE, err := CompileUnicodePOSIX(tc.pattern, tc.pattern, UnixLines)
			if err != nil {
				t.Fatal(err)
			}
			asciiRE, err := CompileWithLineMode(tc.pattern, UnixLines)
			if err != nil {
				t.Fatal(err)
			}

			switch tc.name {
			case "onepass":
				if unicodeRE.onepass == nil {
					t.Fatal("did not select one-pass executor")
				}
			case "bitstate":
				if unicodeRE.onepass != nil || len(tc.prefix) >= unicodeRE.maxBitStateLen {
					t.Fatal("did not select bit-state executor")
				}
			case "nfa":
				if unicodeRE.onepass != nil || len(tc.prefix) < unicodeRE.maxBitStateLen {
					t.Fatal("did not select NFA executor")
				}
			}

			for _, suffix := range []struct {
				name        string
				value       string
				wantASCII   bool
				wantUnicode bool
			}{
				{name: "unicode_letter_digit", value: "é1", wantASCII: true, wantUnicode: false},
				{name: "ascii_letter_digit", value: "A1", wantASCII: false, wantUnicode: false},
				{name: "ascii_space_digit", value: " 1", wantASCII: true, wantUnicode: true},
			} {
				t.Run(suffix.name, func(t *testing.T) {
					subject := tc.prefix + suffix.value
					if got := unicodeRE.MatchString(subject); got != suffix.wantUnicode {
						t.Fatalf("Unicode boundary got %v, want %v", got, suffix.wantUnicode)
					}
					if got := asciiRE.MatchString(subject); got != suffix.wantASCII {
						t.Fatalf("default ASCII boundary got %v, want %v", got, suffix.wantASCII)
					}
				})
			}
		})
	}
}
