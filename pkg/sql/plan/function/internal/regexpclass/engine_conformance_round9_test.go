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

package regexpclass

import (
	"testing"
	"unicode"
)

// TestForkFoldPropertyEngineSplitR9 checks the former differences
// between the fork and the ICU/Go contract. Both the classifier and
// the consuming engine must agree with the independent Go RE2 oracle.
func TestForkFoldPropertyEngineSplitR9(t *testing.T) {
	high := []rune{
		0x00B5, 0x017F, 0x212A, 0x039C, 0x03BC, 0x0130, 0x0131,
		0x0138, 0x0149, 0x0345, 0x03D2, 0x03D3, 0x03D4, 0x2102,
		0xFB00, 0xFB01, 0x1E9E, 0x1E9B, 0x02B0, 0x4E2D, 0x10FFFF,
		0x0666, 0x1D7CE, 0xFEFF, 0x2028, 0x2029, 0x3000,
	}
	for _, tc := range []struct {
		pattern string
		note    string
	}{
		{`(?i)[\p{Lu}]`, "ICU closure of Lu"},
		{`(?i)[\P{Lu}]`, "complement after the merge"},
		{`(?i)[\p{Ll}]`, "U+0130 excluded: ToLower(0130)='i' but its SimpleFold orbit is a singleton"},
		{`(?i)[\P{Ll}]`, "U+0130 included in the complement"},
		{`(?i)[\p{Lt}]`, "ordinary uppercase letters are outside Lt"},
		{`(?i)[\P{Lt}]`, "complement"},
		{`(?i)[\p{L}]`, "0345 joins the letters"},
		{`(?i)[\P{L}]`, "complement"},
		{`(?i)[\p{Greek}]`, "micro and 0345 join Greek via the fold companion"},
		{`(?i)[\P{Greek}]`, "complement"},
		{`(?i)[\p{Lm}]`, "engine-stable (kept as a breadth guard)"},
		{`(?i)[\P{Lm}]`, "engine-stable"},
		{`(?i)[\p{LC}]`, "engine-stable"},
		{`(?i)[\P{LC}]`, "engine-stable"},
		{`(?i)[\p{Nd}]`, "engine-stable"},
		{`(?i)[\P{Nd}]`, "engine-stable"},
		{`(?i)[^\p{Lu}\P{Ll}]`, "review example: stays live (U+FB00, U+0149, U+0131, ...)"},
		{`(?i)[^\p{L}\P{Lu}]`, "complement pair: empty on every reading"},
	} {
		got, conservative := captureClassMembers(t, tc.pattern, DialectRegexp2)
		if conservative {
			t.Fatalf("pattern %q: classifier stayed conservative, conformance impossible (%s)", tc.pattern, tc.note)
		}
		want := engineMember(t, tc.pattern, false)
		fork := forkEngineMember(t, tc.pattern)
		for _, r := range conformanceRunes(high...) {
			if fork(r) != want(r) {
				t.Errorf("pattern %q rune U+%04X: fork %v, ICU/Go contract %v (%s)", tc.pattern, r, fork(r), want(r), tc.note)
			}
			if got(r) != want(r) {
				t.Errorf("pattern %q rune U+%04X: classifier %v, ICU/Go contract %v (%s)", tc.pattern, r, got(r), want(r), tc.note)
			}
		}
	}

	// Keep explicit expectations for each former divergence even if
	// the standard library changes its Unicode tables.
	for _, w := range []struct {
		pattern      string
		r            rune
		wantContract bool
	}{
		{`(?i)[\p{Lu}]`, 0x0131, false},
		{`(?i)[\p{Lu}]`, 0x0138, false},
		{`(?i)[\p{Lu}]`, 0x0149, false},
		{`(?i)[\P{Lu}]`, 0x0131, true},
		{`(?i)[\P{Lu}]`, 0x0149, true},
		{`(?i)[\p{Ll}]`, 0x0130, false},
		{`(?i)[\p{Ll}]`, 0x0345, true},
		{`(?i)[\p{Ll}]`, 0x03D2, false},
		{`(?i)[\p{Ll}]`, 0x03D4, false},
		{`(?i)[\p{Ll}]`, 0x2102, false},
		{`(?i)[\P{Ll}]`, 0x0130, true},
		{`(?i)[\P{Ll}]`, 0x0345, false},
		{`(?i)[\p{Lt}]`, 0x0041, false},
		{`(?i)[\P{Lt}]`, 0x0041, true},
		{`(?i)[\p{L}]`, 0x0345, true},
		{`(?i)[\P{L}]`, 0x0345, false},
		{`(?i)[\p{Greek}]`, 0x00B5, true},
		{`(?i)[\P{Greek}]`, 0x00B5, false},
		{`(?i)[^\p{Lu}\P{Ll}]`, 0xFB00, true},
		{`(?i)[^\p{Lu}\P{Ll}]`, 0x0149, true},
		{`(?i)[^\p{Lu}\P{Ll}]`, 0x0131, true},
	} {
		got, conservative := captureClassMembers(t, w.pattern, DialectRegexp2)
		if conservative {
			t.Fatalf("pattern %q: classifier stayed conservative", w.pattern)
		}
		if got(w.r) != w.wantContract {
			t.Errorf("pattern %q rune U+%04X: classifier %v, want contract %v", w.pattern, w.r, got(w.r), w.wantContract)
		}
		if fork := forkEngineMember(t, w.pattern); fork(w.r) != w.wantContract {
			t.Errorf("pattern %q rune U+%04X: fork engine %v, want contract %v", w.pattern, w.r, fork(w.r), w.wantContract)
		}
	}
}

// TestSubtractionPredecessorConformanceR9 pins review round 9 finding
// 2: the fork recognizes -[...] subtraction after any completed member
// form (literal, range, shorthand, POSIX class or property) and
// consumes the complete nested class at both nesting levels, matching
// parser.go:1599. Membership on the fork dialect must equal the live
// fork engine over the full conformance spread. The RE2 dialect has no
// subtraction; the forms Go happens to accept are pinned equal to Go's
// own reading, while the forms Go rejects stay conservative atoms.
func TestSubtractionPredecessorConformanceR9(t *testing.T) {
	high := []rune{
		0x00B5, 0x017F, 0x212A, 0x212B, 0x039C, 0x03BC, 0x00C5, 0x00E5,
		0x0130, 0x0131, 0xFB00, 0x4E2D, 0x10FFFF, 0x0666, 0x1D7CE,
	}
	for _, tc := range []struct {
		pattern string
		note    string
	}{
		// Finding 2: subtraction after every member form, nesting included.
		{`[a-z-[b]]`, "review example: range predecessor"},
		{`(?i)[a-z-[b]]`, "folded range predecessor"},
		{`[A-Z-[B]]`, "uppercase range"},
		{`[\d-[5]]`, "shorthand predecessor"},
		{`[\w-[x]]`, "shorthand predecessor"},
		{`[[:alpha:]-[b]]`, "POSIX-class predecessor"},
		{`[\p{L}-[a]]`, "property predecessor"},
		{`[s-[b]]`, "single literal predecessor (round-8 form)"},
		{`[--[b]]`, "literal dash member then subtraction"},
		{`[a-[b-[c]]]`, "nested subtraction at the inner level"},
		{`[a-z-[b-[c]]]`, "nested subtraction after a range"},
		{`[0-[^0]]`, "negated nested operand"},
		{`(?i)[0-[^0]]`, "folded negated nested operand"},
		// Finding 2 round-8 rows kept exact.
		{`(?i)[s-[ſ]]`, "{s,S} live"},
		{`(?i)[µ-[μ]]`, "{µ} singleton"},
		{`(?i)[A-[µ]]`, "{a,A} minus µ"},
		// Finding 3 adjacent fold specials and the interval spelling.
		{`(?i)[k-[KÅ]]`, "{k,K,K} live: subtrahend canonicalizes to [K-Å]"},
		{`(?i)[k-[K-Å]]`, "equivalent interval spelling"},
		{`(?i)[k-[kK]]`, "empty: ToLower(K)=k subtracts out"},
		{`(?i)[KÅ]`, "empty: coalesced [K-Å] has no lcTable image"},
		{`(?i)[K-Å]`, "equivalent interval spelling, empty"},
	} {
		got, conservative := captureClassMembers(t, tc.pattern, DialectRegexp2)
		if conservative {
			t.Fatalf("pattern %q: classifier stayed conservative (%s)", tc.pattern, tc.note)
		}
		want := forkEngineMember(t, tc.pattern)
		for _, r := range conformanceRunes(high...) {
			if got(r) != want(r) {
				t.Errorf("pattern %q rune U+%04X: classifier %v, fork engine %v (%s)", tc.pattern, r, got(r), want(r), tc.note)
			}
		}
	}

	// RE2 side: Go 1.27.1 has no subtraction; it reads [a-z-[b]] as the
	// class {-, [, a-z} followed by the literal tail "b]" (Concat), so
	// the classifier's first class is pinned against Go's exact
	// concatSub membership dump (syntax.Parse on this toolchain).
	for _, tc := range []struct {
		pattern string
		members []rune
		absent  []rune
		note    string
	}{
		{`[a-z-[b]]`, []rune{'-', '[', 'a', 'z', 'b'}, []rune{']', '5', 'A'}, "Go class {-,[,a-z}; b rides the range"},
		{`(?i)[a-z-[b]]`, []rune{'-', '[', 'A', 'Z', 'a', 'z', 0x017F, 0x212A}, []rune{']', '5', 0x00B5}, "folded reading incl. fold specials"},
		{`[A-Z-[B]]`, []rune{'-', '[', 'A', 'Z'}, []rune{'a', ']', '5'}, "{-,[,A-Z}"},
		{`[\d-[5]]`, []rune{'-', '[', '0', '5', '9'}, []rune{'a', ']'}, "{-,[,Nd}"},
		{`[\w-[x]]`, []rune{'-', '[', '0', 'A', '_', 'a', 'x'}, []rune{']', '!'}, "{-,[,word}"},
		{`[[:alpha:]-[b]]`, []rune{'-', '[', 'A', 'Z', 'a', 'z'}, []rune{'5', ']'}, "{-,[,alpha}"},
		{`[\p{L}-[a]]`, []rune{'-', '[', 'a', 0x4E2D}, []rune{'5', ']'}, "{-,[,L}"},
		{`[--[b]]`, []rune{'-', '.', '/', '0', '3', '5', '[', 'b'}, []rune{'a', ']'}, "Go: range '-' to '[' (incl. digits) plus 'b'"},
		{`[0-[^0]]`, []rune{'0', '3', '5', '@', 'A', '[', '^'}, []rune{'/', ']', 'a'}, "Go: range '0' to '[' plus '^'"},
	} {
		got, conservative := captureClassMembers(t, tc.pattern, DialectRE2)
		if conservative {
			t.Fatalf("pattern %q: classifier stayed conservative on the RE2 route (%s)", tc.pattern, tc.note)
		}
		for _, r := range tc.members {
			if !got(r) {
				t.Errorf("pattern %q rune U+%04X: classifier false, Go reading true (%s)", tc.pattern, r, tc.note)
			}
		}
		for _, r := range tc.absent {
			if got(r) {
				t.Errorf("pattern %q rune U+%04X: classifier true, Go reading false (%s)", tc.pattern, r, tc.note)
			}
		}
	}
	// RE2 rejects x-[...]] with "invalid character class range" when the
	// lone predecessor sorts above '['; the classifier keeps the
	// conservative atom on the unreachable route.
	for _, pattern := range []string{`[s-[b]]`, `(?i)[µ-[μ]]`, `(?i)[s-[ſ]]`, `(?i)[k-[K]]`} {
		if _, conservative := captureClassMembers(t, pattern, DialectRE2); !conservative {
			t.Errorf("pattern %q: want conservative on the RE2 route (engine parse error)", pattern)
		}
	}
}

// TestAnyCanonicalConformanceR9 pins review round 9 finding 4: every
// canonical spelling of Any (any, a_n_y, ANY, Any - regexp/syntax
// canonicalName drops '_', '-' and ' ' and case-normalizes) resolves
// through the one goPropertyTable path to the same universe table, for
// bracketed and standalone properties, folded or not. Negated forms
// match nothing. The fork rejects every Any spelling at parse, so the
// fork dialect keeps the conservative recorded atom.
func TestAnyCanonicalConformanceR9(t *testing.T) {
	high := []rune{'\n', 0x00B5, 0x4E2D, 0x10FFFF}
	for _, pattern := range []string{
		`[\p{Any}]`, `[\p{any}]`, `[\p{a_n_y}]`, `[\p{ANY}]`,
		`[^\p{Any}]`, `[^\p{any}]`, `[^\p{a_n_y}]`, `[^\p{ANY}]`,
		`[\P{Any}]`, `[\P{ANY}]`, `[\p{^Any}]`,
		`(?i)[\p{ANY}]`, `(?i)[^\p{any}]`, `(?i)[\P{ANY}]`,
	} {
		got, conservative := captureClassMembers(t, pattern, DialectRE2)
		if conservative {
			t.Fatalf("pattern %q: classifier stayed conservative on the RE2 route", pattern)
		}
		want := engineMember(t, pattern, false)
		for _, r := range conformanceRunes(high...) {
			if got(r) != want(r) {
				t.Errorf("pattern %q rune U+%04X: classifier %v, RE2 engine %v", pattern, r, got(r), want(r))
			}
		}
	}
	// Fork route: every Any spelling is a parse error there, so the
	// classifier keeps the conservative atom.
	for _, pattern := range []string{`[\p{Any}]`, `[^\p{any}]`, `(?i)[\p{ANY}]`} {
		events := DebugEvents(pattern, DialectRegexp2)
		if !closeEventIs(events, "class-close card=2") {
			t.Errorf("pattern %q: got %v, want the conservative many close (fork parse error)", pattern, events)
		}
	}
	// \p{^Any} rides the round-6 resolved-empty atom semantics: \P{Any}
	// provably covers nothing, so the fork dialect closes empty there
	// as well (engine still parse-errors; deterministic, unreachable).
	for _, pattern := range []string{`[\p{^Any}]`, `[\P{Any}]`} {
		events := DebugEvents(pattern, DialectRegexp2)
		if !closeEventIs(events, "class-close card=0") {
			t.Errorf("pattern %q: got %v, want the resolved-empty close (round-6 atom semantics)", pattern, events)
		}
	}
}

func TestForkFoldPropertyBinary(t *testing.T) {
	for name, table := range unicode.Properties {
		for _, neg := range []bool{false, true} {
			sign := "p"
			if neg {
				sign = "P"
			}
			pattern := "(?i)[\\" + sign + "{" + name + "}]"
			got, conservative := captureClassMembers(t, pattern, DialectRegexp2)
			if conservative {
				t.Fatalf("%s did not resolve", pattern)
			}
			fork := forkEngineMember(t, pattern)
			for _, r := range foldOrbitRunes {
				want := unicode.Is(table, r)
				for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
					want = want || unicode.Is(table, f)
				}
				want = want != neg
				if got(r) != want || fork(r) != want {
					t.Errorf("%s on %U: classifier=%v engine=%v want=%v", pattern, r, got(r), fork(r), want)
					break
				}
			}
		}
	}
}
