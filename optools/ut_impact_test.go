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

package optools

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// Exercise the event, git diff and real race graph together. In particular,
// importing a helper from a test must not affect users of the package itself.
func TestUTImpact(t *testing.T) {
	script, err := filepath.Abs("ut_impact.py")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	t.Setenv("GOWORK", "off")
	t.Setenv("GOFLAGS", "")
	t.Setenv("GITHUB_ACTIONS", "false")
	t.Setenv("GITHUB_EVENT_PATH", filepath.Join(dir, "event.json"))
	t.Setenv("GIT_AUTHOR_NAME", "fixture")
	t.Setenv("GIT_COMMITTER_NAME", "fixture")
	t.Setenv("GIT_AUTHOR_EMAIL", "fixture@example.org")
	t.Setenv("GIT_COMMITTER_EMAIL", "fixture@example.org")
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %s: %v", args, out, err)
		}
		return strings.TrimSpace(string(out))
	}
	write := func(path, data string) {
		t.Helper()
		p := filepath.Join(dir, path)
		if err := os.MkdirAll(filepath.Dir(p), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(data), 0644); err != nil {
			t.Fatal(err)
		}
	}
	git("init", "-q")
	write("go.mod", "module example.org/m\n\ngo 1.22\n")
	write("lib/lib.go", "package lib\n")
	write("untested/code.go", "package untested\n")
	write("helper/helper.go", "package helper\nimport _ \"example.org/m/lib\"\n")
	write("app/app.go", "package app\n")
	write("app/external_test.go", "//go:build race && matrixone_test\n\npackage app_test\nimport _ \"example.org/m/helper\"\n")
	write("app/app_test.go", "package app\n")
	write("client/client.go", "package client\nimport _ \"example.org/m/app\"\n")
	write("client/client_test.go", "package client\n")
	// These test-only source dependencies have no import edges. Mirror the
	// paths of the real readers, including the repository-wide import audit.
	write("pkg/iceberg/api/import_boundary_test.go", "package api\n")
	write("pkg/util/sysview/data.go", "package sysview\nconst Reserved = 1\n")
	write("pkg/util/sysview/data_test.go", "package sysview\n")
	write("pkg/sql/parsers/dialect/mysql/keyword_policy_test.go", `package mysql
import ("os"; "testing")
func TestPolicy(t *testing.T) {
	if _, err := os.ReadFile("../../../../util/sysview/data.go"); err != nil { t.Fatal(err) }
}
`)
	write("pkg/frontend/data_branch_snapshot_test.go", "package frontend\n")
	write("pkg/fileservice/sql_file_access_source_test.go", "package fileservice\n")
	write("pkg/sql/plan/build_show.go", "package plan\n")
	write("pkg/sql/plan/other_test.go", "package plan\n")
	inventory := []string{"untested", "lib", "app", "client", "pkg/util/sysview", "pkg/sql/parsers/dialect/mysql",
		"pkg/sql/plan", "pkg/frontend", "pkg/fileservice", "pkg/iceberg/api"}
	git("add", ".")
	git("commit", "-qm", "fixture")
	base := git("rev-parse", "HEAD")
	check := func(ref, head string, want ...string) {
		t.Helper()
		write("event.json", fmt.Sprintf(`{"pull_request":{"base":{"sha":%q,"ref":%q,"repo":{"full_name":"matrixorigin/matrixone"}},"head":{"sha":%q}}}`, base, ref, head))
		cmd := exec.Command("python3", script, "matrixone_test")
		cmd.Dir = dir
		scope := func(pkgs []string) string {
			const prefix = "example.org/m/"
			return prefix + strings.Join(pkgs, "\n"+prefix) + "\n"
		}
		cmd.Stdin = strings.NewReader(scope(inventory))
		out, err := cmd.Output()
		if len(want) == 0 {
			if err == nil || len(out) > 0 {
				t.Fatalf("expected full fallback, got %q, %v", out, err)
			}
			return
		}
		want = append(want, "pkg/iceberg/api")
		if err != nil || string(out) != scope(want) {
			t.Fatalf("scope %q, want %q, err=%v", out, scope(want), err)
		}
	}
	change := func(path, text string) string {
		t.Helper()
		write(path, text)
		git("add", path)
		git("commit", "-qm", "change")
		return git("rev-parse", "HEAD")
	}
	head := change("app/app_test.go", "package app\n// changed\n")
	check("4.2-dev", head, "app")
	check("main", head)
	check("4.2-dev", base)
	base = head
	head = change("lib/lib.go", "package lib\n// changed\n")
	check("4.2-dev", head, "lib", "app")
	base = head
	head = change("app/app.go", "package app\n// changed\n")
	check("4.2-dev", head, "app", "client")
	write("client/dirty.go", "package client\n")
	check("4.2-dev", head)
	if err := os.Remove(filepath.Join(dir, "client/dirty.go")); err != nil {
		t.Fatal(err)
	}
	base = head
	head = change("pkg/util/sysview/data.go", "package sysview\nconst Reserved = 0\n")
	check("4.2-dev", head, "pkg/util/sysview", "pkg/sql/parsers/dialect/mysql")
	base = head
	head = change("pkg/sql/plan/build_show.go", "package plan\n// changed\n")
	check("4.2-dev", head, "pkg/sql/plan", "pkg/frontend", "pkg/fileservice")
	base = head
	head = change("pkg/sql/plan/other_test.go", "package plan\n// changed\n")
	check("4.2-dev", head, "pkg/sql/plan")
	base = head
	check("4.2-dev", change("untested/code.go", "package untested\n// changed\n"))
	base = git("rev-parse", "HEAD")
	check("4.2-dev", change("hidden_windows.go", "package hidden\n"))
	base = git("rev-parse", "HEAD")
	check("4.2-dev", change("fixture.test", "select 1;"))
	// A missing reader must not silently narrow the scope.
	base = git("rev-parse", "HEAD")
	inventory = slices.DeleteFunc(inventory, func(pkg string) bool { return pkg == "pkg/sql/parsers/dialect/mysql" })
	check("4.2-dev", change("pkg/util/sysview/data.go", "package sysview\nconst Reserved = 1\n"))
}
