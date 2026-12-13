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

package main

import (
	"slices"
	"strings"
	"testing"
)

func TestCheckSources(t *testing.T) {
	files := []sourceFile{
		{"pkg/common/malloc/c_allocator.go", []string{"C", "unsafe"}},
		{"pkg/common/xcall/xcall.go", []string{"github.com/ebitengine/purego"}},
		{"pkg/cuvs/cagra.go", []string{"C"}},
		{"pkg/common/malloc/sub/x.go", []string{"C"}},        // a subpackage is not the allocator
		{"pkg/sql/plan/function/f.go", []string{"fmt", "C"}}, // new cgo user
		{"pkg/common/system/memory_darwin.go", []string{"github.com/ebitengine/purego/internal/strings"}},
	}
	problems, used := checkSources(files)
	if len(problems) != 3 {
		t.Fatalf("got %d problems: %q", len(problems), problems)
	}
	for i, want := range []string{"pkg/common/malloc/sub/x.go", "pkg/sql/plan/function/f.go", "pkg/common/system/memory_darwin.go"} {
		if !strings.HasPrefix(problems[i], want+":") {
			t.Errorf("problem %d = %q, want %s", i, problems[i], want)
		}
	}
	if !used["pkg/cuvs"] || used["pkg/vectorindex/usearchex"] {
		t.Errorf("used = %v", used)
	}
	stale := stale(cgoPending, used, "package")
	if !slices.ContainsFunc(stale, func(s string) bool { return strings.Contains(s, "pkg/sql/compile/siriusbridge ") }) ||
		slices.ContainsFunc(stale, func(s string) bool { return strings.Contains(s, "pkg/cuvs ") }) {
		t.Errorf("stale = %q", stale)
	}
}

func TestInPackages(t *testing.T) {
	dirs := []string{"pkg/common/malloc"}
	for path, want := range map[string]bool{
		"pkg/common/malloc/a.go":     true,
		"pkg/common/malloc/sub/a.go": false,
		"pkg/common/mallocx/a.go":    false,
		"xpkg/common/malloc/a.go":    false,
	} {
		if got := inPackages(path, dirs); got != want {
			t.Errorf("inPackages(%q) = %v", path, got)
		}
	}
}
