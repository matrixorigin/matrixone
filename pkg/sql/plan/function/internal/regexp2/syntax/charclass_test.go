package syntax

import (
	"bytes"
	"testing"
)

func TestCharSetCategoryUnionContinuesAfterRejectedComplement(t *testing.T) {
	for _, tc := range []struct {
		name       string
		categories []category
		negateSet  bool
		subject    rune
		want       bool
	}{
		{
			name:       "unicode_category",
			categories: []category{{cat: "Lu", negate: true}, {cat: "L"}},
			subject:    'A',
			want:       true,
		},
		{
			name:       "unicode_category_reversed",
			categories: []category{{cat: "L"}, {cat: "Lu", negate: true}},
			subject:    'A',
			want:       true,
		},
		{
			name:       "unicode_category_outer_negation",
			categories: []category{{cat: "Lu", negate: true}, {cat: "L"}},
			negateSet:  true,
			subject:    'A',
			want:       false,
		},
		{
			name:       "later_category_does_not_match",
			categories: []category{{cat: "Lu", negate: true}, {cat: "Nd"}},
			subject:    'A',
			want:       false,
		},
		{
			name:       "complement_matches_before_later_category",
			categories: []category{{cat: "Lu", negate: true}, {cat: "L"}},
			subject:    '1',
			want:       true,
		},
		{
			name:       "space_category",
			categories: []category{{cat: spaceCategoryText, negate: true}, {cat: "Zs"}},
			subject:    ' ',
			want:       true,
		},
		{
			name:       "word_category",
			categories: []category{{cat: wordCategoryText, negate: true}, {cat: "L"}},
			subject:    'A',
			want:       true,
		},
		{
			name:       "single_rejected_complement",
			categories: []category{{cat: "Lu", negate: true}},
			subject:    'A',
			want:       false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			set := CharSet{categories: tc.categories, negate: tc.negateSet}
			if got := set.CharIn(tc.subject); got != tc.want {
				t.Fatalf("CharIn(%q) = %v, want %v", tc.subject, got, tc.want)
			}
		})
	}
}

func TestCharSetFoldedComplementSetOperations(t *testing.T) {
	var original CharSet
	original.addCategory("Lu", true, true, "")
	clone := original.Copy()
	var originalHash, cloneHash bytes.Buffer
	original.mapHashFill(&originalHash)
	clone.mapHashFill(&cloneHash)
	if !bytes.Equal(originalHash.Bytes(), cloneHash.Bytes()) {
		t.Fatal("cloned set has different serialized membership")
	}
	var sensitive CharSet
	sensitive.addCategory("Lu", true, false, "")
	var sensitiveHash bytes.Buffer
	sensitive.mapHashFill(&sensitiveHash)
	if bytes.Equal(originalHash.Bytes(), sensitiveHash.Bytes()) {
		t.Fatal("folded and case-sensitive complements have the same serialization")
	}
	var merged CharSet
	merged.addSet(original)
	for _, tc := range []struct {
		subject rune
		want    bool
	}{
		{subject: 'A', want: false},
		{subject: 'a', want: false},
		{subject: '1', want: true},
	} {
		for name, set := range map[string]*CharSet{
			"original": &original,
			"clone":    &clone,
			"merged":   &merged,
		} {
			t.Run(name+"/"+string(tc.subject), func(t *testing.T) {
				if got := set.CharIn(tc.subject); got != tc.want {
					t.Fatalf("CharIn(%q) = %v, want %v", tc.subject, got, tc.want)
				}
			})
		}
	}
	if len(original.categories) != 1 || len(clone.categories) != 1 {
		t.Fatal("test requires one folded category in each set")
	}
	clone.categories[0].cat = "Ll"
	if original.categories[0].cat != "Lu" {
		t.Fatal("mutating the copied categories changed the original set")
	}
	var originalAfterMutation, cloneAfterMutation bytes.Buffer
	original.mapHashFill(&originalAfterMutation)
	clone.mapHashFill(&cloneAfterMutation)
	if !bytes.Equal(originalHash.Bytes(), originalAfterMutation.Bytes()) {
		t.Fatal("mutating the copy changed the original serialization")
	}
	if bytes.Equal(originalAfterMutation.Bytes(), cloneAfterMutation.Bytes()) {
		t.Fatal("category mutation did not change the copied set")
	}
}
