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

import "testing"

func TestCoverageEventStrings(t *testing.T) {
	for _, k := range []Kind{
		KindLiteral, KindClassOpen, KindClassClose, KindGroupOpen,
		KindGroupClose, KindFlags, KindQuant, KindBranch,
		KindAnchor, KindBackref, KindBackslashV, KindOpaque,
		KindEnd, Kind(99),
	} {
		if k.String() == "" {
			t.Fatalf("empty Kind(%d).String()", k)
		}
	}
	for _, g := range []GroupKind{
		GroupCapture, GroupNonCapture, GroupScoped, GroupAtomic,
		GroupLookahead, GroupLookbehind, GroupKind(99),
	} {
		if g.String() == "" {
			t.Fatalf("empty GroupKind(%d).String()", g)
		}
	}
	for _, f := range []QuantForm{
		FormStar, FormPlus, FormQuestion, FormInterval, QuantForm(99),
	} {
		if f.String() == "" {
			t.Fatalf("empty QuantForm(%d).String()", f)
		}
	}
	for _, fl := range []Flavor{
		FlavorOrdinary, FlavorLazy, FlavorPossessive, Flavor(99),
	} {
		if fl.String() == "" {
			t.Fatalf("empty Flavor(%d).String()", fl)
		}
	}
	for _, ev := range []Event{
		{Kind: KindLiteral, Rune: 'a', Fold: true},
		{Kind: KindLiteral, Rune: 'a', Fold: false},
		{Kind: KindClassClose, Card: CardEmpty},
		{Kind: KindClassClose, Card: CardOne, Rune: 'a', Fold: true},
		{Kind: KindClassClose, Card: CardMany},
		{Kind: KindGroupOpen, Group: GroupLookbehind},
		{Kind: KindQuant, Form: FormInterval, Min: 1, Max: 3, Flavor: FlavorLazy},
		{Kind: KindAnchor, Anchor: AnchorCaretLine},
		{Kind: KindEnd},
	} {
		if ev.String() == "" {
			t.Fatalf("empty Event.String() for %+v", ev)
		}
	}
}

func TestCoverageScannerAndClassDefensivePaths(t *testing.T) {
	re2AndR2 := []Dialect{DialectRE2, DialectRegexp2, DialectRegexp2Binary}
	patterns := []string{
		// Intervals: invalid, unclosed, runaway cap.
		`(?m)^a{x}`, `(?m)^a{1,x}`, `(?m)^a{1`, `(?m)^a{1,2`, `(?m)^a{999999999}`,
		// Group prologues: empty (?), conditionals, named forms, comments, flags, unclosed.
		`(?m)(?)^a`, `(?m)(?`, `(?m)(?R)^a`, `(?m)(?(1)a|b)`, `(?m)(?(?=[a\]])(\))|b)`,
		`(?m)(?(1)unclosed`, `(?m)(?'nm'^\n)x`, `(?m)(?P<nm>^\n)x`, `(?m)(?P=nm)^\n`,
		`(?m)(?#comment)^\n`, `(?m)(?#unclosed`, `(?m)(?<=a)^\n`, `(?m)(?<!a)^\n`,
		`(?m)(?ndexr)^a`, `(?m)(?r)^a`, `(?m)(?z)^a`, `(?m)(?m`, `(?m)(?-)`,
		// Escapes outside class.
		`(?m)^\`, `(?m)^\t\r\f\a\e\0\012`,
		`(?m)^\x{0A}\x{110000}\x{}\x{ZZ}\xZZ`,
		`(?m)^\u000A\uZZZZ`, `(?m)^\U00110000\U00000041\UZZZZ`,
		`(?m)^\cA\ca\c`, `(?m)^\G\Z\l\N\h\H\K\M\R\V\X`,
		`(?m)^\k<foo>\k'foo'\k`, `(?m)^\g{1}\g<1>\g1\gZ`,
		`(?m)^(a)\1\999999999\12`, `(?m)^\pL\p{Any}\P{Any}\p{unclosed`,
		// Character class escapes, POSIX, Unicode scripts, subtraction, complements, folding.
		`(?m)^[\t\r\f\a\e\b\0\012]`,
		`(?m)^[\x{0A}\x{110000}\x{}\x{ZZ}\xZZ]`,
		`(?m)^[\u000A\uZZZZ\U00110000\U00000041\UZZZZ]`,
		`(?m)^[\cA\ca\c]`,
		`(?m)^[\Qab\E]`, `(?m)^[\Qabc`, `(?m)^[a\`,
		`(?m)^[[:unknown:]][[:^unknown:]][[:alpha:`,
		`(?m)^[\p{Latin}](?i)[\p{Latin}][\p{Unknown}]`,
		`(?m)^[^\p{Unknown}\P{Unknown}]`, `(?m)^[^\p{Unknown}a]`,
		`(?m)^[^\p{Unknown}]`, `(?m)^[a-z-[a]b]`, `(?m)^[a-z-[a`,
		`(?m)^[^a-z-[a]]`, `(?m)^[a-[b]`, `(?m)^(?i)[a-z-[\p{Unknown}]]`,
		`(?m)^(?i)[\x{017f}\x{212a}]`, `(?m)^(?i)[\p{Latin}a-z]`,
		`(?m)^[\x00-\x{10ffff}-[\x00-\t\x0b-\x{10ffff}]]x`,
		// Core defensive paths: bare close paren, bare quant, dead path.
		`(?m)^a)`, `(?m)*^a`, `(?m)^[^\x00-\x{10ffff}]`, `(?m)^[^\x00-\x{10ffff}]+`,
	}

	for _, d := range re2AndR2 {
		for _, pat := range patterns {
			_ = Classify(pat, d)
			_ = DebugEvents(pat, d)
		}
	}

	// Direct unit check on empty/unmatched core stack guards and foldCycleInto.
	var c core
	c.groupClose()
	c.popTopFrame()
	c.branch()
	acc := &classAccumulator{}
	foldCycleInto(acc, 'a')
	foldCycleInto(acc, '\u017f')
	acc.addInterval(0, maxRunes-1)
	acc.recordAtom("x", false)
	acc.applyComplement()
	acc2 := &classAccumulator{}
	acc2.recordAtom("u", false)
	acc2.recordAtom("u", true)
	acc2.applyComplement()
	if acc2.count() != 0 {
		t.Fatal("expected complementary atoms after complement to be empty")
	}
	if _, ok := acc2.singleton(); ok {
		t.Fatal("expected empty accumulator not to be singleton")
	}
	acc3 := &classAccumulator{}
	acc3.recordAtom("u", false)
	acc3.addInterval('a', 'a')
	acc3.applyComplement()
	if !acc3.conservative {
		t.Fatal("expected unresolved atom complement to stay conservative")
	}
	accFull := &classAccumulator{}
	accFull.recordAtom("u", false)
	accFull.recordAtom("u", true)
	accSubFull := &classAccumulator{}
	accSubFull.addInterval('a', 'z')
	accSubFull.subtract(accFull)
	if accSubFull.count() != 0 {
		t.Fatal("expected subtracting full atom coverage to empty class")
	}
	accUnres := &classAccumulator{}
	accUnres.recordAtom("u", false)
	accSubUnres := &classAccumulator{}
	accSubUnres.addInterval('a', 'z')
	accSubUnres.subtract(accUnres)
	if !accSubUnres.conservative {
		t.Fatal("expected subtracting unresolved atom to stay conservative")
	}
	acc4 := &classAccumulator{}
	acc4.conservative = true
	acc4.subtract(acc2)
	acc5 := &classAccumulator{}
	acc5.addInterval('a', 'z')
	acc5.subtract(acc4)
	if !acc5.conservative {
		t.Fatal("expected subtracting conservative class to stay conservative")
	}
}
