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
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const goUTAnalysisModule = "github.com/matrixorigin/go-ut-analysis@v0.0.0-20250711025253-f31acb12d3b1"

func writeMockGo(t *testing.T) string {
	t.Helper()

	dir := t.TempDir()
	path := filepath.Join(dir, "go")
	script := `#!/bin/bash
count=0
if [[ -f "${MOCK_GO_COUNTER}" ]]; then count=$(<"${MOCK_GO_COUNTER}"); fi
count=$((count + 1))
echo "${count}" > "${MOCK_GO_COUNTER}"
echo "$*" >> "${MOCK_GO_ARGS}"
if (( count >= MOCK_GO_SUCCEED_AFTER )); then exit 0; fi
exit "${MOCK_GO_FAILURE_STATUS}"
`
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return dir
}

func runInstall(t *testing.T, attempts, succeedAfter, failureStatus int) ([]byte, int, string, string) {
	t.Helper()

	toolsPath, err := filepath.Abs("ut_tools.bash")
	if err != nil {
		t.Fatal(err)
	}
	counter := filepath.Join(t.TempDir(), "attempts")
	arguments := filepath.Join(t.TempDir(), "arguments")
	mockGoDir := writeMockGo(t)
	cmd := exec.Command("bash", "-c", `source "$1"; install_go_ut_analysis "$2" 0`,
		"bash", toolsPath, strconv.Itoa(attempts))
	cmd.Env = append(os.Environ(),
		"PATH="+mockGoDir+string(os.PathListSeparator)+os.Getenv("PATH"),
		"MOCK_GO_COUNTER="+counter,
		"MOCK_GO_ARGS="+arguments,
		"MOCK_GO_SUCCEED_AFTER="+strconv.Itoa(succeedAfter),
		"MOCK_GO_FAILURE_STATUS="+strconv.Itoa(failureStatus),
	)
	output, err := cmd.CombinedOutput()
	if err == nil {
		return output, 0, counter, arguments
	}
	if exitError, ok := err.(*exec.ExitError); ok {
		return output, exitError.ExitCode(), counter, arguments
	}
	t.Fatalf("install go-ut-analysis: %v", err)
	return nil, 0, "", ""
}

func assertAttempts(t *testing.T, counter, arguments string, expected int) {
	t.Helper()

	attempts, err := os.ReadFile(counter)
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(attempts)) != strconv.Itoa(expected) {
		t.Fatalf("expected %d attempts, got %q", expected, attempts)
	}
	invocations, err := os.ReadFile(arguments)
	if err != nil {
		t.Fatal(err)
	}
	for lineNumber, invocation := range strings.Split(strings.TrimSpace(string(invocations)), "\n") {
		if invocation != "install "+goUTAnalysisModule {
			t.Fatalf("attempt %d used unexpected arguments %q", lineNumber+1, invocation)
		}
	}
}

func TestInstallGoUTAnalysisRetriesTransientFailures(t *testing.T) {
	output, status, counter, arguments := runInstall(t, 3, 3, 42)
	if status != 0 {
		t.Fatalf("install failed with status %d: %s", status, output)
	}
	assertAttempts(t, counter, arguments, 3)
}

func TestInstallGoUTAnalysisDoesNotRetrySuccess(t *testing.T) {
	output, status, counter, arguments := runInstall(t, 3, 1, 42)
	if status != 0 {
		t.Fatalf("install failed with status %d: %s", status, output)
	}
	assertAttempts(t, counter, arguments, 1)
}

func TestInstallGoUTAnalysisPreservesFinalFailure(t *testing.T) {
	output, status, counter, arguments := runInstall(t, 3, 4, 42)
	if status != 42 {
		t.Fatalf("expected status 42, got %d: %s", status, output)
	}
	assertAttempts(t, counter, arguments, 3)
}

// Run the actual shard driver on a tiny module so list and execution must
// agree on build tags, working directory, per-process isolation and JSON.
func TestPlanRaceShardDriver(t *testing.T) {
	tools, err := filepath.Abs("ut_tools.bash")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "plan"), 0755); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]string{
		"go.mod": "module example.org/fixture\n\ngo 1.22\n",
		"plan/shard_test.go": `//go:build race && matrixone_test

package plan
import ("os"; "runtime"; "testing")
var seen bool
func check(t *testing.T) {
 if seen { t.Fatal("shared process") }
 seen = true
 if _, err := os.Stat("shard_test.go"); err != nil { t.Fatal(err) }
 if os.Getenv("MO_TEST_CLUSTER_ADMISSION_SLOTS") != "1" { t.Fatal("missing admission") }
}
func TestFirst(t *testing.T) { check(t); if os.Getenv("FAIL_FIRST")=="true" {t.Fatal("injected")} }
func TestSecond(t *testing.T) {
 if os.Getenv("CHECK_CPU") == "true" {
  t.Logf("observed cpu=%d", runtime.GOMAXPROCS(0))
  return
 }
 check(t)
}
`,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0644); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name, flags             string
		fail, matrix, persisted bool
	}{
		{name: "prebuilt"},
		{name: "prebuilt failure", fail: true},
		{name: "custom flags", flags: "-cpu=1,2 -skip=TestFirst", matrix: true},
		{name: "persistent flags", flags: "-cpu=1,2 -skip=TestFirst", matrix: true, persisted: true},
		{name: "custom failure", flags: "-parallel=2", fail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command("bash", "-uc", `
logger() { echo "$*"; }
G_WKSP=$PWD G_TS=test PLAN_RACE_SHARDS=2 GO_MODULE_MODE=-mod=readonly TAGS=matrixone_test
UT_REPORT=$PWD/report UT_TIMEOUT=1 LD_LIBRARY_PATH= CGO_CFLAGS= CGO_LDFLAGS=
: > "$UT_REPORT"
source "$1"
run_plan_race_shards example.org/fixture/plan`, "bash", tools)
			cmd.Dir = dir
			goenv, flags := "off", tc.flags
			if tc.persisted {
				goenv = filepath.Join(t.TempDir(), "goenv")
				if err := os.WriteFile(goenv, []byte("GOFLAGS="+flags+"\n"), 0600); err != nil {
					t.Fatal(err)
				}
				flags = ""
			}
			cmd.Env = append(os.Environ(), "GOWORK=off", "GOENV="+goenv, "GOFLAGS="+flags,
				"GOMAXPROCS=4", "CHECK_CPU="+strconv.FormatBool(tc.matrix), "FAIL_FIRST="+strconv.FormatBool(tc.fail),
				"CGO_ENABLED=1", "GORACE=atexit_sleep_ms=0")
			out, err := cmd.CombinedOutput()
			if (err != nil) != tc.fail {
				t.Fatalf("want failure=%t: %v, %s", tc.fail, err, out)
			}
			data, err := os.ReadFile(filepath.Join(dir, "report"))
			if err != nil {
				t.Fatal(err)
			}
			report := string(data)
			if tc.matrix {
				if strings.Contains(report, `"Test":"TestFirst`) ||
					strings.Count(report, "observed cpu=") != 2 ||
					!strings.Contains(report, "observed cpu=1") || !strings.Contains(report, "observed cpu=2") {
					t.Fatalf("GOFLAGS selection or CPU matrix lost: %s", report)
				}
			} else {
				for _, name := range []string{"TestFirst", "TestSecond"} {
					if strings.Count(report, `"Action":"run","Package":"example.org/fixture/plan","Test":"`+name+`"`) != 1 {
						t.Fatalf("invalid report: %s", report)
					}
				}
				if !strings.Contains(report, `"Action":"pass","Package":"example.org/fixture/plan","Test":"TestSecond"`) {
					t.Fatal(report)
				}
			}
			if paths, _ := filepath.Glob(filepath.Join(dir, "plan-race.*")); len(paths) != 0 {
				t.Fatalf("leaked binaries %v", paths)
			}
		})
	}
}

func TestCoverageClusterPackages(t *testing.T) {
	tools, err := filepath.Abs("ut_tools.bash")
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	const module = "github.com/matrixorigin/matrixone"
	for name, src := range map[string]string{
		"go.mod":                  "module " + module + "\n\ngo 1.24\n",
		"pkg/embed/embed.go":      "package embed",
		"pkg/embed/embed_test.go": "package embed",
		"pkg/testutil/clusteradmission/admission.go": "package clusteradmission",
		"pkg/helper/helper.go":                       "package helper\nimport _ \"" + module + "/pkg/embed\"",
		"pkg/consumer/consumer_test.go":              "//go:build matrixone_test\n\npackage consumer_test\nimport _ \"" + module + "/pkg/helper\"",
		"pkg/service/service_test.go":                "package service\nimport _ \"" + module + "/pkg/testutil/clusteradmission\"",
		"pkg/light/light_test.go":                    "package light",
	} {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(src+"\n"), 0644); err != nil {
			t.Fatal(err)
		}
	}
	run := func(scope string) (string, error) {
		cmd := exec.Command("bash", "-c", `source "$1"; TAGS=matrixone_test GO_MODULE_MODE=-mod=readonly list_embedded_cluster_test_packages "$2"`, "bash", tools, scope)
		cmd.Dir = root
		cmd.Env = append(os.Environ(), "GOWORK=off")
		out, err := cmd.Output()
		return strings.TrimSpace(string(out)), err
	}
	want := strings.Join([]string{module + "/pkg/consumer", module + "/pkg/embed", module + "/pkg/service"}, "\n")
	if got, err := run("./..."); err != nil || got != want {
		t.Fatalf("full scope: %q, %v", got, err)
	}
	if got, err := run("./pkg/consumer"); err != nil || got != module+"/pkg/consumer" {
		t.Fatalf("partial scope: %q, %v", got, err)
	}
	if _, err := run("./missing"); err == nil {
		t.Fatal("lost discovery failure")
	}
}
