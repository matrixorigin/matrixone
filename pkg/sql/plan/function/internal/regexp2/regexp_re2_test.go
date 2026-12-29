package regexp2

import (
	"testing"
)

func TestRE2CompatCapture(t *testing.T) {
	r := MustCompile(`re(?P<a>2)`, RE2)
	if m, err := r.FindStringMatch("blahre2blah"); m == nil {
		t.Fatal("Expected match")
	} else if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	} else {
		g := m.GroupByName("a")
		if want, got := "2", g.String(); want != got {
			t.Fatalf("Wanted %v got %v", want, got)
		}
	}
}

func TestRE2CompatCapture_Invalid(t *testing.T) {
	bogus := []string{
		`(?P<name>a`,
		`(?P<name>`,
		`(?P<name`,
		`(?P<x y>a)`,
		`(?P<>a)`,
	}
	for _, inp := range bogus {
		t.Run(inp, func(t *testing.T) {
			r, err := Compile(inp, RE2)
			if err == nil {
				t.Fatal("Expected failure to parse")
			}
			if r != nil {
				t.Fatal("expected regexp to be nil")
			}
		})
	}
}

func TestRE2NamedAscii(t *testing.T) {
	table := []struct {
		nm  string
		pos string
		neg string
	}{
		{nm: "alnum", pos: "1", neg: "!"},
		{nm: "alpha", pos: "g", neg: "0"},
		{nm: "blank", pos: " ", neg: "_"},
		{nm: "ascii", pos: "*", neg: "\x8f"},
		{nm: "cntrl", pos: "\t", neg: "A"},
		{nm: "graph", pos: "!", neg: " "},
		{nm: "lower", pos: "a", neg: "A"},
		{nm: "print", pos: " ", neg: "\r"},
		{nm: "punct", pos: "@", neg: "A"},
		{nm: "space", pos: " ", neg: "A"},
		{nm: "digit", pos: "1", neg: "A"},
		{nm: "upper", pos: "A", neg: "a"},
		{nm: "word", pos: "_", neg: "-"},
		{nm: "xdigit", pos: "A", neg: "G"},
	}

	for _, row := range table {
		t.Run(row.nm, func(t *testing.T) {
			r := MustCompile(`[[:`+row.nm+`:]]`, RE2)
			if m, _ := r.MatchString(row.pos); !m {
				t.Fatal("Expected match")
			}
			if m, _ := r.MatchString(row.neg); m {
				t.Fatal("Expected no match")
			}
		})
		t.Run(row.nm+" negate", func(t *testing.T) {
			r := MustCompile(`[[:^`+row.nm+`:]]`, RE2)
			if m, _ := r.MatchString(row.neg); !m {
				t.Fatal("Expected match")
			}
			if m, _ := r.MatchString(row.pos); m {
				t.Fatal("Expected no match")
			}
		})
	}

}
func TestRE2NamedAscii_Concat(t *testing.T) {
	r := MustCompile(`[[:digit:]a]`, RE2)
	if m, _ := r.MatchString("b"); m {
		t.Fatal("Expected no match")
	}
	if m, _ := r.MatchString("a"); !m {
		t.Fatal("Expected match")
	}
	if m, _ := r.MatchString("["); m {
		t.Fatal("Expected no match")
	}
	if m, _ := r.MatchString("5"); !m {
		t.Fatal("Expected match")
	}
}

func TestRE2FoldedPropertyComplement(t *testing.T) {
	for _, property := range []string{"Lu", "Ll", "Lt"} {
		for _, tc := range []struct {
			subject string
			want    bool
		}{
			{subject: "A", want: property == "Lt"},
			{subject: "a", want: property == "Lt"},
			{subject: "ℂ", want: property != "Lu"},
			{subject: "İ", want: property != "Lu"},
			{subject: "ı", want: property != "Ll"},
			{subject: "Ǆ", want: false},
			{subject: "ǅ", want: false},
			{subject: "ǆ", want: false},
			{subject: "1", want: true},
			{subject: "!", want: true},
		} {
			t.Run(property+"/"+tc.subject, func(t *testing.T) {
				r := MustCompile(`(?i)^[\P{`+property+`}]$`, RE2)
				got, err := r.MatchString(tc.subject)
				if err != nil {
					t.Fatal(err)
				}
				if got != tc.want {
					t.Fatalf("MatchString(%q) = %v, want %v", tc.subject, got, tc.want)
				}
			})
		}
	}
	for _, tc := range []struct {
		name, pattern, subject string
		want                   bool
	}{
		{name: "standalone_upper_A", pattern: `(?i)^\P{Lu}$`, subject: "A", want: false},
		{name: "standalone_upper_a", pattern: `(?i)^\P{Lu}$`, subject: "a", want: false},
		{name: "standalone_sensitive_A", pattern: `^\P{Lu}$`, subject: "A", want: false},
		{name: "standalone_sensitive_a", pattern: `^\P{Lu}$`, subject: "a", want: true},
		{name: "union_A", pattern: `(?i)^[\P{Lu}[:digit:]]$`, subject: "A", want: false},
		{name: "union_reversed_A", pattern: `(?i)^[[:digit:]\P{Lu}]$`, subject: "A", want: false},
		{name: "union_number", pattern: `(?i)^[\P{Lu}[:digit:]]$`, subject: "1", want: true},
		{name: "outer_negation_A", pattern: `(?i)^[^\P{Lu}\P{Ll}]$`, subject: "A", want: true},
		{name: "outer_negation_number", pattern: `(?i)^[^\P{Lu}\P{Ll}]$`, subject: "1", want: false},
		{name: "subtraction_A", pattern: `(?i)^[\P{Lu}-[1]]$`, subject: "A", want: false},
		{name: "subtraction_removed", pattern: `(?i)^[\P{Lu}-[1]]$`, subject: "1", want: false},
		{name: "subtraction_other_number", pattern: `(?i)^[\P{Lu}-[2]]$`, subject: "2", want: false},
		{name: "subtraction_surviving_one", pattern: `(?i)^[\P{Lu}-[2]]$`, subject: "1", want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := MustCompile(tc.pattern, RE2)
			got, err := r.MatchString(tc.subject)
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Fatalf("MatchString(%q) = %v, want %v", tc.subject, got, tc.want)
			}
		})
	}
}

func TestRE2Dollar_Singleline(t *testing.T) {
	// PCRE allows for \n after the $ and RE2 doesn't
	r := MustCompile(`^ac$\n`, RE2)
	if m, _ := r.MatchString("ac"); m {
		t.Fatal("Expected no match")
	}
	if m, _ := r.MatchString("ac\n"); m {
		t.Fatal("Expected no match")
	}
}

func TestRE2Dollar_Multiline(t *testing.T) {
	r := MustCompile(`^ac$\n`, RE2|Multiline)
	if m, _ := r.MatchString("ac"); m {
		t.Fatal("Expected no match")
	}
	if m, err := r.MatchString("ac\n"); err != nil {
		t.Fatal(err)
	} else if !m {
		t.Fatal("Expected match")
	}
}

func TestRE2ExtendedZero(t *testing.T) {
	notZero := "߀" // \u07c0
	r := MustCompile(`^\d$`, RE2)
	if m, _ := r.MatchString(notZero); m {
		t.Fatal("Expected no match")
	}

	r = MustCompile(`^\D$`, RE2)
	if m, _ := r.MatchString(notZero); !m {
		t.Fatal("Expected match")
	}
}

func TestRegularExtendedZero(t *testing.T) {
	notZero := "߀" // \u07c0

	r := MustCompile(`^\d$`, 0)
	if m, _ := r.MatchString(notZero); !m {
		t.Fatal("Expected match")
	}

	r = MustCompile(`^\D$`, 0)
	if m, _ := r.MatchString(notZero); m {
		t.Fatal("Expected no match")
	}
}

func TestRE2Word(t *testing.T) {
	r := MustCompile(`\w`, RE2)
	if m, _ := r.MatchString("å"); m {
		t.Fatal("Expected no match")
	}

	r = MustCompile(`\W`, RE2)
	if m, _ := r.MatchString("å"); !m {
		t.Fatal("Expected match")
	}

}

func TestRegularWord(t *testing.T) {
	r := MustCompile(`\w`, 0)
	if m, _ := r.MatchString("å"); !m {
		t.Fatal("Expected match")
	}
	r = MustCompile(`\W`, 0)
	if m, _ := r.MatchString("å"); m {
		t.Fatal("Expected no match")
	}
}

func TestRE2Space(t *testing.T) {
	r := MustCompile(`\s`, RE2)
	if m, _ := r.MatchString("\x0b"); m {
		t.Fatal("Expected no match")
	}
	r = MustCompile(`\S`, RE2)
	if m, _ := r.MatchString("\x0b"); !m {
		t.Fatal("Expected match")
	}
}

func TestRegularSpace(t *testing.T) {
	r := MustCompile(`\s`, 0)
	if m, _ := r.MatchString("\x0b"); !m {
		t.Fatal("Expected match")
	}
	r = MustCompile(`\S`, 0)
	if m, _ := r.MatchString("\x0b"); m {
		t.Fatal("Expected no match")
	}
}

func TestEscapeLiteralDefaults(t *testing.T) {
	_, err := Compile(`a\_test`, 0)
	if err == nil {
		t.Fatal("Expected compile fail")
	}

	r := MustCompile(`a\_test`, RE2)
	if m, _ := r.MatchString("a_test"); !m {
		t.Fatal("Expected match")
	}
	if m, _ := r.MatchString("a\\_test"); m {
		t.Fatal("Expected no match")
	}
}

/*
func TestRE2EndZ_Singleline(t *testing.T) {
	// PCRE allows for \n after the $ and RE2 doesn't
	r := MustCompile(`^ac$\Z`, RE2|Debug)
	if m, _ := r.MatchString("ac"); m {
		t.Fatal("Expected no match")
	}
	if m, _ := r.MatchString("ac\n"); m {
		t.Fatal("Expected no match")
	}
}*/

func TestRE2FoldedPropertyIdentity(t *testing.T) {
	for _, tc := range []struct {
		pattern, subject string
		want             bool
	}{
		{`(?i)\p{Ll}`, "ℂ", false},
		{`(?i)\p{Lu}`, "ℂ", true},
		{`(?i)\p{Lt}`, "A", false},
		{`(?i)\p{Lt}`, "ǆ", true},
		{`(?i)\P{Ll}`, "İ", true},
		{`(?i)^[\P{Ll}[:digit:]]+$`, "ℂİ1", true},
		{`(?i)^[[:digit:]\P{Ll}]+?$`, "ℂİ1", true},
		{`(?i)^[\P{Ll}]{2}$`, "ℂİ", true},
		{`(?i)^[^\P{Ll}]$`, "ℂ", false},
		{`(?i)^[\P{Lt}\p{Ll}]$`, "Ǆ", true},
		{`(?i)^[\P{Lt}-[a]]$`, "A", false},
	} {
		re := MustCompile(tc.pattern, RE2)
		if got, err := re.MatchString(tc.subject); err != nil || got != tc.want {
			t.Errorf("%s on %q returned %v, %v; want %v", tc.pattern, tc.subject, got, err, tc.want)
		}
	}
}
