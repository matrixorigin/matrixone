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
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// Line numbers matter: the diffs below address them.
const touchedP = `package p

import "testing"

var table = []int{1}

type fixture struct{}

func (fixture) setup() {}

func helper() { inner() }

func inner() {}

func TestDirect(t *testing.T) {
	_ = 1
}

func TestHelper(t *testing.T) { helper() }

func TestTable(t *testing.T) { _ = table }

func TestMethod(t *testing.T) { var f fixture; f.setup() }

func TestUntouched(t *testing.T) {}
`

const touchedR = `package r

import "testing"

func TestMain(m *testing.M) { setupR(); m.Run() }

func TestR1(t *testing.T) {}

func TestR2(t *testing.T) {}

func setupR() {}

func unusedR() {}
`

// touchedModule writes a module with packages p, q and r and returns its root.
func touchedModule(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	writeFile(t, filepath.Join(root, "go.mod"), "module example.com/m\n")
	writeFile(t, filepath.Join(root, "pkg", "p", "p_test.go"), touchedP)
	writeFile(t, filepath.Join(root, "pkg", "q", "q_test.go"), "package q\n\nimport \"testing\"\n\nfunc TestQ1(t *testing.T) {}\n\nfunc TestQ2(t *testing.T) {}\n")
	writeFile(t, filepath.Join(root, "pkg", "r", "r_test.go"), touchedR)
	return root
}

func diffOf(file string, hunks ...string) string {
	return "diff --git a/" + file + " b/" + file + "\n--- a/" + file + "\n+++ b/" + file + "\n" + strings.Join(hunks, "\n") + "\n"
}

// The change selects a root whose code changed, or that reaches a changed
// helper, table, type or method of the same test files; whatever the
// rotation bucket.
func TestTouchedRoots(t *testing.T) {
	root := touchedModule(t)
	dirs := []string{filepath.Join(root, "pkg", "p"), filepath.Join(root, "pkg", "q"), filepath.Join(root, "pkg", "r")}
	for _, tc := range []struct {
		name string
		diff string
		want []string
	}{
		{"direct", diffOf("pkg/p/p_test.go", "@@ -16 +16 @@"), []string{"p TestDirect"}},
		{"helper-of-helper", diffOf("pkg/p/p_test.go", "@@ -12,0 +13 @@"), []string{"p TestHelper"}},
		{"table", diffOf("pkg/p/p_test.go", "@@ -5 +5 @@"), []string{"p TestTable"}},
		{"method", diffOf("pkg/p/p_test.go", "@@ -9 +9 @@"), []string{"p TestMethod"}},
		{"removed-inside", diffOf("pkg/p/p_test.go", "@@ -17,2 +16,0 @@"), []string{"p TestDirect"}},
		// Lines removed between two declarations touch neither.
		{"removed-between", diffOf("pkg/p/p_test.go", "@@ -18,3 +17,0 @@"), nil},
		{"imports-only", diffOf("pkg/p/p_test.go", "@@ -3 +3 @@"), nil},
		{"new-file", "diff --git a/pkg/q/q_test.go b/pkg/q/q_test.go\nnew file mode 100644\n--- /dev/null\n+++ b/pkg/q/q_test.go\n@@ -0,0 +1,7 @@\n+package q\n", []string{"q TestQ1", "q TestQ2"}},
		{"deleted-file", "diff --git a/pkg/q/q_test.go b/pkg/q/q_test.go\ndeleted file mode 100644\n--- a/pkg/q/q_test.go\n+++ /dev/null\n@@ -1,7 +0,0 @@\n-package q\n", nil},
		{"test-main", diffOf("pkg/r/r_test.go", "@@ -5 +5 @@"), []string{"r TestR1", "r TestR2"}},
		// A helper only TestMain reaches changes every root's setup.
		{"indirect-setup", diffOf("pkg/r/r_test.go", "@@ -11 +11 @@"), []string{"r TestR1", "r TestR2"}},
		{"unrelated-helper", diffOf("pkg/r/r_test.go", "@@ -13 +13 @@"), nil},
		{"other-files", diffOf("pkg/p/p.go", "@@ -1 +1 @@") + diffOf("pkg/z/z_test.go", "@@ -1 +1 @@"), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "diff")
			writeFile(t, path, tc.diff)
			touched, err := readTouched(path)
			if err != nil {
				t.Fatal(err)
			}
			// No rotation: only the touched roots run under -race.
			lines, err := run("", false, dirs, rotation{}, touched)
			if err != nil {
				t.Fatal(err)
			}
			got := make([]string, 0, len(lines))
			for _, line := range lines {
				dir, name, _ := strings.Cut(line, "\t")
				got = append(got, filepath.Base(dir)+" "+name)
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
			verbose, err := run("", true, dirs, rotation{mod: 1, seed: "s"}, touched)
			if err != nil {
				t.Fatal(err)
			}
			for _, line := range verbose {
				f := strings.Split(line, "\t")
				want := "rotation bucket 0/1"
				for _, w := range tc.want {
					if w == filepath.Base(f[0])+" "+f[1] {
						want = touchedReason
					}
				}
				if f[2] != want {
					t.Errorf("%s: got %q, want %q", line, f[2], want)
				}
			}
		})
	}
}

// Packages run by go test are touched by any change to their test files.
func TestTouchedPackages(t *testing.T) {
	root := touchedModule(t)
	t.Chdir(root)
	path := filepath.Join(t.TempDir(), "diff")
	writeFile(t, path, diffOf("pkg/p/p_test.go", "@@ -3 +3 @@")+diffOf("pkg/p/sub/s_test.go", "@@ -1 +1 @@")+diffOf("pkg/q/q.go", "@@ -1 +1 @@"))
	touched, err := readTouched(path)
	if err != nil {
		t.Fatal(err)
	}
	pkgs := []string{"example.com/m/pkg/p", "example.com/m/pkg/q", "example.com/m/pkg/r", "example.com/other/pkg/p"}
	got, err := runPackages("", false, pkgs, rotation{}, touched)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"example.com/m/pkg/p"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
	writeFile(t, path, diffOf("go_test.go", "@@ -1 +1 @@"))
	if touched, err = readTouched(path); err != nil {
		t.Fatal(err)
	}
	got, err = runPackages("", false, []string{"example.com/m", "example.com/m/pkg/p"}, rotation{}, touched)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"example.com/m"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("module root package: got %q, want %q", got, want)
	}
}

func TestTouchedErrors(t *testing.T) {
	if _, err := readTouched(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Fatal("missing diff accepted")
	}
	path := filepath.Join(t.TempDir(), "diff")
	writeFile(t, path, "+++ \"b/pkg/p/\\q_test.go\"\n")
	if _, err := readTouched(path); err == nil {
		t.Error("bad quoted path accepted")
	}
	for _, hunk := range []string{"@@ -1 1 @@", "@@ -1 +x @@", "@@ -1 +1,y @@", "@@ -1 +1,-2 @@", "@@ -1 @@"} {
		path := filepath.Join(t.TempDir(), "diff")
		writeFile(t, path, diffOf("pkg/p/p_test.go", hunk))
		if _, err := readTouched(path); err == nil {
			t.Errorf("hunk %q accepted", hunk)
		}
	}
	// A hunk outside any file is ignored.
	path = filepath.Join(t.TempDir(), "diff")
	writeFile(t, path, "@@ -1 +1 @@\n")
	if touched, err := readTouched(path); err != nil || len(touched) != 0 {
		t.Fatalf("stray hunk: %v %v", touched, err)
	}
}

// The diff the UT runner feeds racyroots, from real git: an edit inside a
// helper, a whole new test file, a deleted file, a rename and a file whose
// name git quotes.
func TestTouchedFromGitDiff(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("no git")
	}
	root := touchedModule(t)
	writeFile(t, filepath.Join(root, "pkg", "s", "s_test.go"), "package s\n\nimport \"testing\"\n\nfunc TestS(t *testing.T) {}\n")
	const quoted = "package u\n\nimport \"testing\"\n\nfunc TestU1(t *testing.T) {}\n\nfunc TestU2(t *testing.T) {}\n"
	writeFile(t, filepath.Join(root, "pkg", "u", "ü_test.go"), quoted)
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", root, "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"}, args...)...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return string(out)
	}
	git("init", "-q")
	git("add", ".")
	git("commit", "-q", "-m", "base")
	writeFile(t, filepath.Join(root, "pkg", "p", "p_test.go"), strings.Replace(touchedP, "func inner() {}", "func inner() {\n\t_ = 2\n}", 1))
	git("rm", "-q", "pkg/q/q_test.go")
	git("mv", "pkg/r/r_test.go", "pkg/r/renamed_test.go")
	writeFile(t, filepath.Join(root, "pkg", "s", "new_test.go"), "package s\n\nimport \"testing\"\n\nfunc TestNew(t *testing.T) {}\n")
	writeFile(t, filepath.Join(root, "pkg", "u", "ü_test.go"), strings.Replace(quoted, "TestU2(t *testing.T) {}", "TestU2(t *testing.T) { _ = 1 }", 1))
	git("add", "-A")
	git("commit", "-q", "-m", "change")
	path := filepath.Join(t.TempDir(), "diff")
	writeFile(t, path, git("-c", "core.quotePath=true", "diff", "--no-color", "--no-ext-diff", "--no-renames", "-U0", "HEAD~1", "HEAD", "--", "*_test.go"))
	touched, err := readTouched(path)
	if err != nil {
		t.Fatal(err)
	}
	dirs := make([]string, 0, 4)
	for _, d := range []string{"p", "r", "s", "u"} {
		dirs = append(dirs, filepath.Join(root, "pkg", d))
	}
	lines, err := run("", false, dirs, rotation{}, touched)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]string, 0, len(lines))
	for _, line := range lines {
		dir, name, _ := strings.Cut(line, "\t")
		got = append(got, filepath.Base(dir)+" "+name)
	}
	// The renamed file is new under its new name; TestS is untouched.
	want := []string{"p TestHelper", "r TestR1", "r TestR2", "s TestNew", "u TestU2"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q, want %q\ndiff:\n%s", got, want, mustRead(t, path))
	}
}

func mustRead(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}
