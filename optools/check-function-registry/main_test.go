// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Use Git trees just as the CLI uses release tags. The fixture has a persisted
// ENUM conversion below 562, a newer allocation, and an unrelated older ID.
func TestReleaseAndPeerRegistries(t *testing.T) {
	t.Chdir(t.TempDir())
	git := func(args ...string) string {
		t.Helper()
		out, err := exec.Command("git", args...).CombinedOutput()
		require.NoError(t, err, string(out))
		return strings.TrimSpace(string(out))
	}
	git("init", "-q")
	require.NoError(t, os.MkdirAll(registryPath, 0755))
	require.NoError(t, os.WriteFile(filepath.Join(registryPath, "function.go"), []byte(
		"package function\nconst (_ = iota; second)\nfunc initAllSupportedFunctions(){for _, f := range builtins { registry[f.functionId] = f }}\n"), 0644))
	const ids = "OLD = 17\nCAST_VALUE_TO_INDEX = 306\nLOAD_TEXT = 562\n"
	const zero = `{overloadId:0, args:[]T{varchar}, retType:func(in []T) T { return varchar }},`
	const one = `{overloadId:1, args:[]T{varchar, tag}, retType:func(in []T) T { return varchar }},`
	const two = `{overloadId:2, args:[]T{varchar, tag, coll}, retType:func(in []T) T { return varchar }},`
	snapshot := func(declarations, casts string, old ...string) string {
		t.Helper()
		write := func(file, contents string) {
			t.Helper()
			require.NoError(t, os.WriteFile(filepath.Join(registryPath, file), []byte("package function\n"+contents), 0644))
		}
		write("function_id.go", "const (\n"+declarations+"FUNCTION_END_NUMBER = 600\n)\n")
		defs := "var builtins = []FuncNew{{functionId:LOAD_TEXT,Overloads:[]overload{" + zero + "}},"
		for _, entry := range old {
			defs += entry + ","
		}
		if casts != "" {
			defs += "{functionId:CAST_VALUE_TO_INDEX,Overloads:[]overload{" + casts + "}},"
		}
		write("list_builtIn.go", defs+"}\n")
		git("add", "--", registryPath)
		return git("write-tree")
	}
	release := snapshot(ids, zero+one)
	for _, tc := range []struct {
		name, ids, casts, releaseError, peerError string
	}{
		{"append overload", ids, zero + one + two, "", ""},
		{"equivalent numeric declarations", strings.Replace(ids, "306", "0x132", 1), strings.Replace(zero, "overloadId:0,", "", 1) + one, "", ""},
		{"named ordinal has the same value", ids, zero + strings.Replace(one, "overloadId:1", "overloadId:int(second)", 1), "", ""},
		{"named ordinal has the wrong value", ids, zero + strings.Replace(one, "overloadId:1", "overloadId:second + 1", 1), "position 1 has ID 2", "position 1 has ID 2"},
		{"rename unused parameter", ids, strings.ReplaceAll(zero+one, "in []T", "[]T"), "", ""},
		{"remove released ordinal", ids, zero, "overload 1 changed", "overload 1 changed"},
		{"different argument type", ids, zero + strings.Replace(one, "varchar, tag", "number, tag", 1), "overload 1 changed", "overload 1 changed"},
		{"different result type", ids, zero + strings.Replace(one, "return varchar", "return number", 1), "overload 1 changed", "overload 1 changed"},
		{"reorder overloads", ids, one + zero, "position 0", "position 0"},
		{"remove released function", strings.ReplaceAll(ids, "CAST_VALUE_TO_INDEX = 306\n", ""), "", "released function CAST_VALUE_TO_INDEX", "function CAST_VALUE_TO_INDEX"},
		{"reuse old numeric ID", strings.ReplaceAll(ids, "OLD =", "OTHER ="), zero + one, "ID 17 belongs to", "ID 17 belongs to"},
		{"move existing ID", strings.ReplaceAll(ids, "OLD = 17", "OLD = 18"), zero + one, "OLD uses IDs", "OLD uses IDs"},
		{"duplicate ID", ids + "COLLISION = 562\n", zero + one, "ID 562 is used by both", "ID 562 is used by both"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			head := snapshot(tc.ids, tc.casts)
			for _, peer := range []bool{false, true} {
				want := tc.releaseError
				if peer {
					want = tc.peerError
				}
				source, err := loadRegistry(release)
				require.NoError(t, err)
				candidate, err := loadRegistry(head)
				if err == nil {
					err = compare(source, candidate, source, source, peer)
				}
				if want == "" {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, want)
				}
			}
		})
	}
	// A previous difference is identified by its exact source and target slots.
	// Aligning them is safe. Changing either side again needs review.
	oldFunction := func(slots string) string { return "{functionId:OLD,Overloads:" + slots + "}" }
	overloads := func(slots string) string { return oldFunction("[]overload{" + slots + "}") }
	oldRelease := snapshot(ids, zero+one, overloads(zero+one))
	oldBase := snapshot(ids, zero+one, overloads(zero+strings.Replace(one, "tag", "date", 1)))
	newChange := snapshot(ids, zero+one, overloads(zero+strings.Replace(one, "tag", "json", 1)))
	for _, tc := range []struct{ name, source, head, previous, base, want string }{
		{"known low-ID divergence", oldRelease, oldBase, oldRelease, oldBase, ""},
		{"align historical difference", oldRelease, oldRelease, oldRelease, oldBase, ""},
		{"alter previously divergent argument", oldRelease, newChange, oldRelease, oldBase, "OLD (17) overload 1"},
		{"new peer-side change", newChange, oldBase, oldRelease, oldBase, "OLD (17) overload 1"},
		{"reintroduce resolved divergence", oldRelease, oldBase, oldRelease, oldRelease, "OLD (17) overload 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := run([]string{"-base", tc.base, "-release-base", tc.previous, tc.source, tc.head})
			if tc.want == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.want)
			}
		})
	}
	t.Run("only a direct result forwarding call is transparent", func(t *testing.T) {
		resolver := func(result, expr string) string {
			t.Helper()
			body := "package function\nfunc result(input []T) T {return " + result + "}\n"
			require.NoError(t, os.WriteFile(filepath.Join(registryPath, "factory.go"), []byte(body), 0644))
			return snapshot(ids, zero+one, overloads("{overloadId:0, args:[]T{varchar}, retType:"+expr+"},"))
		}
		wrapped := resolver("input[0]", "func(args []T) T {return result(args)}")
		direct := resolver("input[0]", "result")
		require.NoError(t, run([]string{"-base", wrapped, wrapped, direct}))
		require.ErrorContains(t, run([]string{"-base", wrapped, wrapped, resolver("number", "result")}), "OLD (17) overload 0")
		changed := resolver("input[0]", "func(args []T) T {return result(args[1:])}")
		require.ErrorContains(t, run([]string{"-base", direct, direct, changed}), "OLD (17) overload 0")
	})
	t.Run("transparent function and scalar constructors", func(t *testing.T) {
		literal := snapshot(ids, zero+one, overloads(zero))
		compact := func(id int, arg, result string) string {
			t.Helper()
			body := fmt.Sprintf(`package function
func strict(id int, check matcher, slots []overload) FuncNew {
	return FuncNew{functionId: id, class: STRICT, layout: STANDARD, checkFn: check, Overloads: slots}
}
func scalar(result resolver, id int, inputs []T, fn evalFunc) overload {
	return overload{args: inputs, retType: result, overloadId: id, eval: fn}
}
func fixed([]T) T { return %s }
`, result)
			require.NoError(t, os.WriteFile(filepath.Join(registryPath, "factory.go"), []byte(body), 0644))
			return snapshot(ids, zero+one, fmt.Sprintf("strict(OLD, match, []overload{scalar(fixed, %d, []T{%s}, exec)})", id, arg))
		}
		same := compact(0, "varchar", "varchar")
		require.NoError(t, run([]string{"-base", literal, literal, same}))
		require.ErrorContains(t, run([]string{"-base", same, same, compact(0, "int64", "varchar")}), "OLD (17) overload 0")
		require.ErrorContains(t, run([]string{"-base", same, same, compact(0, "varchar", "int64")}), "OLD (17) overload 0")
		require.ErrorContains(t, run([]string{"-base", same, same, compact(1, "varchar", "varchar")}), "position 0 has ID 1")
	})
	generated := func(arg, executor string) string {
		body := fmt.Sprintf("package function\nfunc generated() []overload {return []overload{{args:[]T{%s},%s}}}\n", arg, executor)
		require.NoError(t, os.WriteFile(filepath.Join(registryPath, "factory.go"), []byte(body), 0644))
		return snapshot(ids, zero+one, oldFunction("generated()"))
	}
	source := generated("varchar", "newOp:execOne")
	execOnly := generated("varchar", "eval:execTwo")
	newArgs := generated("int64", "eval:execTwo")
	require.NoError(t, run([]string{"-base", source, source, execOnly, source}))
	require.ErrorContains(t, run([]string{"-base", source, source, newArgs}), "OLD (17) overload 0")
	assigned := func(index int, field, result string) string {
		body := fmt.Sprintf("package function\nfunc generated() []overload {xs := []overload{{retType:%s}}; xs[%d].%s; return xs}\n", result, index, field)
		require.NoError(t, os.WriteFile(filepath.Join(registryPath, "factory.go"), []byte(body), 0644))
		return snapshot(ids, zero+one, oldFunction("generated()"))
	}
	old := assigned(0, "newOp = factory", "varchar")
	require.NoError(t, run([]string{"-base", old, old, assigned(0, "eval = exec", "varchar")}))
	require.ErrorContains(t, run([]string{"-base", old, old, assigned(1, "eval = exec", "varchar")}), "OLD (17) overload 0")
	require.ErrorContains(t, run([]string{"-base", old, old, assigned(0, "eval = exec", "int64")}), "OLD (17) overload 0")
	require.ErrorContains(t, run([]string{"missing-ref", source}), "resolve")

}
