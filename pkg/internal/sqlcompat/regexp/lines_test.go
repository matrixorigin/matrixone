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
	"reflect"
	"strings"
	"sync"
	"testing"
)

func TestCompileWithLineModeErrorsAndDefault(t *testing.T) {
	if _, err := CompileWithLineMode(`[`, WideTextLines); err == nil {
		t.Fatal("expected compile error for invalid pattern")
	}
	re, err := CompileWithLineMode(`(?m)^b`, UnixLines)
	if err != nil {
		t.Fatal(err)
	}
	if re.MatchString("a\rb") {
		t.Fatal("UnixLines must not match ^ after CR")
	}
	if !re.MatchString("a\nb") {
		t.Fatal("UnixLines must match ^ after LF")
	}
	if UnixLines.isWideTerminator('\r') {
		t.Fatal("UnixLines must not report wide terminators")
	}
}

func TestWideAssertionsAllExecutors(t *testing.T) {
	for _, tc := range []struct {
		name, pattern, subject string
		want                   []int
	}{
		{"bitstate", `(?m)^b`, "a\rb", []int{2, 3}},
		{"nfa", `(?m)^b`, strings.Repeat("a", 1<<18) + "\rb", []int{1<<18 + 1, 1<<18 + 2}},
		{"onepass", `\A(?m:a$\r^b)\z`, "a\rb", []int{0, 3}},
		{"crlf_atomic", `\A(?m:a\r$\n^b)\z`, "a\r\nb", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re, err := CompileWithLineMode(tc.pattern, WideTextLines)
			if err != nil {
				t.Fatal(err)
			}
			switch tc.name {
			case "onepass":
				if re.onepass == nil {
					t.Fatal("did not select one-pass executor")
				}
			case "bitstate":
				if re.onepass != nil || len(tc.subject) >= re.maxBitStateLen {
					t.Fatal("did not select bit-state executor")
				}
			case "nfa":
				if re.onepass != nil || len(tc.subject) < re.maxBitStateLen {
					t.Fatal("did not select NFA executor")
				}
			}
			if got := re.FindStringIndex(tc.subject); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestWideBoundaryTruthTable(t *testing.T) {
	for _, sep := range []string{"\n", "\r", "\r\n", "\v", "\f", "\u0085", "\u2028", "\u2029"} {
		subject := "a" + sep + "b"
		for _, tc := range []struct {
			pattern string
			want    []int
		}{
			{`(?m)a$`, []int{0, 1}},
			{`(?m)^b`, []int{1 + len(sep), 2 + len(sep)}},
			{`\Ab`, nil},
			{`a\z`, nil},
			{`(?m)(?-m:^b)|^z`, nil},
		} {
			re, err := CompileWithLineMode(tc.pattern, WideTextLines)
			if err != nil {
				t.Fatal(err)
			}
			if got := re.FindStringIndex(subject); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("sep=%q pattern=%q got=%v want=%v", sep, tc.pattern, got, tc.want)
			}
		}

		// Trailing LF allows empty trailing line; lone wide terminators do not.
		reEmpty, _ := CompileWithLineMode(`(?m)^$`, WideTextLines)
		if got := reEmpty.MatchString("a" + sep); got != strings.HasSuffix(sep, "\n") {
			t.Fatalf("terminal caret for %q: got %v", sep, got)
		}
	}

	// Offset context and concurrent reuse.
	re, err := CompileWithLineMode(`(?m)(^b)`, WideTextLines)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 64; i++ {
				got := re.FindAllStringSubmatchIndexFrom("a\rb", 2, 1)
				if !reflect.DeepEqual(got, [][]int{{2, 3, 2, 3}}) {
					t.Errorf("concurrent wide match mismatch: %v", got)
					return
				}
			}
		}()
	}
	wg.Wait()
}

// TestLineMaskCandidatePolicy verifies the #31125 CRLF-interior candidate rule
// on bit-state and NFA candidate loops: only line-anchored, non-exempt patterns
// skip the CRLF interior; initial case-sensitive literal runs of length >= 2,
// alternations, and non-initial carets admit the interior candidate.
func TestLineMaskCandidatePolicy(t *testing.T) {
	for _, tc := range []struct {
		name, pattern, subject string
		mode                   LineMode
		want                   []int
	}{
		{"caret_single_literal", `(?m)^\n`, "a\r\nb", WideTextLines, nil},
		{"caret_single_literal_nfa", `(?m)^\n`, strings.Repeat("a", 1<<18) + "\r\nb", WideTextLines, nil},
		{"caret_single_literal_next_lf", `(?m)^\n`, "a\r\n\nb", WideTextLines, []int{3, 4}},
		{"caret_literal_string", `(?m)^\nx`, "a\r\nxb", WideTextLines, []int{2, 4}},
		{"caret_literal_string_nfa", `(?m)^\nx`, strings.Repeat("a", 1<<18) + "\r\nxb", WideTextLines, []int{1<<18 + 1, 1<<18 + 3}},
		{"caret_adjacent_literal_run", `(?m)^\n\nx`, "a\r\n\nxb", WideTextLines, []int{2, 5}},
		{"assertion_sealed", `(?m)^\n$\nx`, "a\r\n\nxb", WideTextLines, nil},
		{"case_insensitive_not_exempt", `(?mi)^\nx`, "a\r\nxb", WideTextLines, nil},
		{"group_seals_run", `(?m)^(?:\n)x`, "a\r\nxb", WideTextLines, nil},
		{"quantifier_plus_splits_run", `(?m)^\n+x`, "a\r\nxb", WideTextLines, nil},
		{"quantifier_quest_splits_run", `(?m)^\nx?`, "a\r\nxb", WideTextLines, nil},
		{"quantifier_zero_deleted", `(?m)^z{0}\nx`, "a\r\nxb", WideTextLines, []int{2, 4}},
		{"quantifier_one_kept", `(?m)^(?:\n){1}x`, "a\r\nxb", WideTextLines, nil},
		{"alternation_interior", `(?m)^\n|z`, "a\r\nb", WideTextLines, []int{2, 3}},
		{"noninitial_caret", `(?m)x?^\n`, "a\r\nb", WideTextLines, []int{2, 3}},
		{"dollar_crlf_interior_stays_false", `(?m)\r$`, "a\r\nb", WideTextLines, nil},
		{"singleton_class_c1_exempt", `(?m)^[\n]x`, "a\r\nxb", WideTextLines, []int{2, 4}},
		{"complemented_singleton_e2_exempt", `(?m)^[^\x00-\t\x0b-\x{10ffff}]x`, "a\r\nxb", WideTextLines, []int{2, 4}},
		{"backslash_v_x1_sealed", `(?m)^\n\v`, "a\r\n\vb", WideTextLines, nil},
		{"plus_v1_masked", `(?m)(?:^\n)+`, "a\r\nb", WideTextLines, nil},
		{"open_interval_v2_unmasked", `(?m)(?:^\n){1,}`, "a\r\nb", WideTextLines, []int{2, 3}},
		{"unix_baseline", `(?m)^b`, "a\rb\nb", UnixLines, []int{4, 5}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re, err := CompileWithLineMode(tc.pattern, tc.mode)
			if err != nil {
				t.Fatal(err)
			}
			if got := re.FindStringIndex(tc.subject); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("search got %v, want %v", got, tc.want)
			}
			if tc.want == nil {
				if got := re.FindAllStringSubmatchIndexFrom(tc.subject, len(tc.subject)/2, 1); len(got) != 0 {
					t.Fatalf("offset search got %v, want empty", got)
				}
			}
		})
	}
}
