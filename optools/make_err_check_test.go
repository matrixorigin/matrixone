// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package optools

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestMakeErrCheckRunsOnlyWhenRequested(t *testing.T) {
	t.Parallel()
	makefile, err := filepath.Abs("../Makefile")
	if err != nil {
		t.Fatal(err)
	}
	grep, err := exec.LookPath("grep")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, source, goal string
		scans              int
		fail               bool
		messages           []string
	}{
		{
			name: "unrelated goal", goal: "noop", scans: 0,
			source: "package p\nfunc f() { fmt.Errorf(\"x\"); errors.New(\"x\") }\n",
		},
		{
			name: "clean source", goal: "err-check", scans: 4,
			source: "package p\nvar x = 1\n", messages: []string{"Does not find 'fmt.Errorf()'"},
		},
		{
			name: "violations", goal: "err-check", scans: 4, fail: true,
			source:   "package p\nfunc f() { fmt.Errorf(\"x\"); errors.New(\"x\"); context.WithTimeout(ctx, d); context.WithDeadline(ctx, d) }\n",
			messages: []string{"'fmt.Errorf()' is found", "'errors.New()' is found", "'context.WithTimeout' is found", "'context.WithDeadline' is found", "Use moerr instead"},
		},
		{
			name: "indirect goal", goal: "via", scans: 4, fail: true,
			source:   "package p\nfunc f() { fmt.Errorf(\"x\") }\n",
			messages: []string{"'fmt.Errorf()' is found", "Use moerr instead"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			for _, dir := range []string{"pkg", "bin"} {
				if err := os.Mkdir(filepath.Join(root, dir), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(filepath.Join(root, "pkg", "probe.go"), []byte(tc.source), 0o600); err != nil {
				t.Fatal(err)
			}
			wrapper := "#!/bin/sh\nprintf 'scan\\n' >> \"$ERRCHECK_SCAN_LOG\"\nexec \"$ERRCHECK_REAL_GREP\" \"$@\"\n"
			if err := os.WriteFile(filepath.Join(root, "bin", "grep"), []byte(wrapper), 0o700); err != nil {
				t.Fatal(err)
			}
			logPath := filepath.Join(root, "grep.log")
			cmd := exec.CommandContext(t.Context(), "make", "--no-print-directory", "-s", "-f", makefile, "-f", "-", tc.goal,
				"BRANCH_NAME=fixture", "LAST_COMMIT_ID=fixture", "MO_VERSION=fixture")
			cmd.Dir = root
			cmd.Stdin = strings.NewReader(".PHONY: noop via\nnoop:\n\t@:\nvia: err-check\n")
			for _, value := range os.Environ() {
				key, _, _ := strings.Cut(value, "=")
				switch key {
				case "PATH", "MAKEFLAGS", "MFLAGS", "MAKEOVERRIDES", "GIT_DIR", "GIT_WORK_TREE", "ERRCHECK_SCAN_LOG", "ERRCHECK_REAL_GREP":
					continue
				}
				cmd.Env = append(cmd.Env, value)
			}
			cmd.Env = append(cmd.Env, "PATH="+filepath.Join(root, "bin")+string(os.PathListSeparator)+os.Getenv("PATH"),
				"ERRCHECK_SCAN_LOG="+logPath, "ERRCHECK_REAL_GREP="+grep)
			output, err := cmd.CombinedOutput()
			if (err != nil) != tc.fail {
				t.Fatalf("make %s: unexpected error %v\n%s", tc.goal, err, output)
			}
			for _, message := range tc.messages {
				if !strings.Contains(string(output), message) {
					t.Errorf("missing %q in output:\n%s", message, output)
				}
			}
			scans, err := os.ReadFile(logPath)
			if err != nil && !os.IsNotExist(err) {
				t.Fatal(err)
			}
			if got := strings.Count(string(scans), "scan\n"); got != tc.scans {
				t.Errorf("make %s ran %d scans, want %d\n%s", tc.goal, got, tc.scans, output)
			}
		})
	}
}
