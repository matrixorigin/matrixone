// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package optools

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// Use real race-only tests to exercise inventory discovery, exact matching,
// skipped tests, process isolation and a failure in the first wave.
func TestRaceBatches(t *testing.T) {
	tools, err := filepath.Abs(".")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.Symlink(tools, filepath.Join(dir, "optools")); err != nil {
		t.Fatal(err)
	}
	const module = "example.org/fixture"
	for name, source := range map[string]string{
		"go.mod": "module " + module + "\n\ngo 1.22\n",
		"pkg/logservice/check_test.go": `//go:build race && matrixone_test
package logservice
import ("os"; "testing")
func TestExclusive(t *testing.T) {
	if os.Getenv("SCENARIO")=="exclusive" { t.Fatal("injected") }
}
`,
		"pkg/sql/plan/check_test.go": `//go:build race && matrixone_test
package plan
import "testing"
func TestPlan(t *testing.T){}
`,
		"pkg/vm/engine/test/check_test.go": `//go:build race && matrixone_test
package test
import ("os"; "testing")
func TestEngine(t *testing.T) {
	if os.Getenv("SCENARIO")=="engine" { t.Fatal("injected") }
}
`,
		"pkg/embed/check_test.go": `//go:build race && matrixone_test
package embed
import ("os"; "testing")
var seen bool
func check(t *testing.T) {
	if _,err:=os.Stat("check_test.go");err!=nil { t.Fatal(err) }
	if !testing.Short() || (seen && os.Getenv("SCENARIO")!="prebuild") { t.Fatal("bad flags or shared process") }
	seen=true
}
func TestA(t *testing.T){ check(t);t.Run("nested",func(t *testing.T){}) }
func TestAB(t *testing.T){ check(t) }
func TestUnprofiled(t *testing.T){ check(t);t.Skip() }
// Fill the six shared batches so the dedicated catalog would otherwise share a process.
func TestD(t *testing.T){ check(t) }
func TestE(t *testing.T){ check(t) }
func TestF(t *testing.T){ check(t) }
var catalogClosed bool
func TestShowMetaWire(t *testing.T){
    check(t)
    t.Cleanup(func(){ catalogClosed=true })
}
func TestClusterCanStartNewCNServices(t *testing.T){
    if !catalogClosed { t.Fatal("expected reuse of the private catalog batch after cleanup") }
}
`,
		"pkg/tests/issues/check_test.go": `//go:build race && matrixone_test
package issues
import ("os"; "testing")
func TestMain(m *testing.M) { os.Exit(m.Run()) }
func TestWhole(t *testing.T){}
`,
		"pkg/tests/other/check_test.go": `//go:build race && matrixone_test
package other
import "testing"
func TestOther(t *testing.T){}
`,
	} {
		file := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(file), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte(source), 0644); err != nil {
			t.Fatal(err)
		}
	}
	for _, scenario := range []string{"success", "engine", "exclusive", "prebuild"} {
		report := filepath.Join(t.TempDir(), "report.json")
		cmd := exec.CommandContext(t.Context(), "bash", "-uc", `
source optools/ut_tools.bash
logger() { echo "$*"; }
UT_REPORT=$1 G_WKSP=$(dirname "$1") G_TS=test
TAGS=matrixone_test GO_MODULE_MODE=-mod=readonly race_gcflags=
UT_TIMEOUT=1 UT_PARALLEL=2 PLAN_RACE_SHARDS=1 PLAN_RACE_PARALLEL=1
batch_race=1 HEAVY_RACE_PARALLEL=2 HEAVY_CLUSTER_SLOTS=2 LIGHT_CLUSTER_SLOTS=2
if [[ "$SCENARIO" == prebuild ]]; then
    prebuild_race_binaries() { touch "$1/plan.test"; return 42; }
fi
run_race_phases "$2" <<PKGS
$2/pkg/logservice
$2/pkg/vm/engine/test
$2/pkg/embed
$2/pkg/tests/issues
$2/pkg/tests/other
$2/pkg/sql/plan
PKGS
`, "bash", report, module)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GOWORK=off", "GOENV=off", "GOFLAGS=", "GOMAXPROCS=2",
			"CGO_ENABLED=1", "CGO_CFLAGS=", "CGO_LDFLAGS=", "GORACE=atexit_sleep_ms=0", "SCENARIO="+scenario)
		log, err := cmd.CombinedOutput()
		wantFailure := scenario == "engine" || scenario == "exclusive"
		message := "unaudited TestMain"
		if scenario == "prebuild" {
			message = "Race prebuild failed"
		}
		if (err != nil) != wantFailure || !strings.Contains(string(log), message) {
			t.Fatalf("scenario %s: got %v\n%s", scenario, err, log)
		}
		data, err := os.ReadFile(report)
		if err != nil {
			t.Fatal(err)
		}
		got := make(map[string]int)
		decoder := json.NewDecoder(bytes.NewReader(data))
		for {
			var event struct{ Action, Test string }
			if err := decoder.Decode(&event); err == io.EOF {
				break
			} else if err != nil {
				t.Fatal(err)
			}
			if event.Action == "run" {
				got[event.Test]++
			}
		}
		want := map[string]int{
			"TestExclusive": 1, "TestEngine": 1, "TestA": 1, "TestA/nested": 1, "TestAB": 1,
			"TestD": 1, "TestE": 1, "TestF": 1, "TestShowMetaWire": 1, "TestClusterCanStartNewCNServices": 1,
			"TestUnprofiled": 1, "TestWhole": 1, "TestOther": 1, "TestPlan": 1,
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got starts %v, want %v\n%s", got, want, log)
		}
		if paths, err := filepath.Glob(filepath.Join(filepath.Dir(report), "ut-race-*")); err != nil || len(paths) != 0 {
			t.Fatalf("temporary race binaries not cleaned up: %v, %v", paths, err)
		}
	}
}

func TestRaceBatchDefaults(t *testing.T) {
	for _, tc := range []struct {
		name, flags, batches, slots, want string
	}{
		{"eight-way CI", "", "", "", "1 4 4 engine dml"},
		{"custom GOFLAGS", "-cpu=1,2", "", "", "0 3 3"},
		{"opt out", "", "0", "", "0 3 3"},
		{"single slot", "", "", "1", "0 3 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), "bash", "-eu", "-c", `
source ./ut_tools.bash
GITHUB_ACTIONS=true OSTYPE=linux-gnu UT_PARALLEL=8 MO_CL_CUDA=0
HEAVY_RACE_PARALLEL= UT_RACE_BATCHES=$2 HEAVY_CLUSTER_SLOTS=$3
configure_race_pool "$1"
light=() serial=() heavy=() long_heavy=() plan_package=
partition_race_packages example.org/m <<'PKGS'
example.org/m/pkg/vm/engine/test
example.org/m/pkg/tests/dml
PKGS
echo "$batch_race" "$HEAVY_RACE_PARALLEL" "$HEAVY_CLUSTER_SLOTS" "${long_heavy[@]}"
`, "bash", tc.flags, tc.batches, tc.slots)
			out, err := cmd.CombinedOutput()
			got := strings.NewReplacer("example.org/m/pkg/vm/engine/test", "engine", "example.org/m/pkg/tests/dml", "dml").Replace(strings.TrimSpace(string(out)))
			if err != nil || got != tc.want {
				t.Fatalf("got %q, want %q: %v", got, tc.want, err)
			}
		})
	}
}
