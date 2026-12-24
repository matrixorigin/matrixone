// Copyright 2024 Matrix Origin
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

package stageutil

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/stage"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func TestStageCache(t *testing.T) {

	proc := testutil.NewProcess(t)
	cache := proc.GetStageCache()

	credentials := make(map[string]string)
	credentials["aws_region"] = "region"
	credentials["aws_id"] = "id"
	credentials["aws_secret"] = "secret"

	rsu, err := url.Parse("file:///tmp")
	require.Nil(t, err)
	subu, err := url.Parse("stage://rsstage/substage")
	require.Nil(t, err)

	cache.Set("rsstage", stage.StageDef{Id: 1, Name: "rsstage", Url: rsu, Credentials: credentials})
	cache.Set("substage", stage.StageDef{Id: 1, Name: "ftstage", Url: subu})

	// get the final URL totally based on cache value
	s, err := UrlToStageDef("stage://substage/a.csv", proc)
	require.Nil(t, err)

	require.Equal(t, s.Url.String(), "file:///tmp/substage/a.csv")
	require.Equal(t, s.Credentials["aws_region"], "region")
	require.Equal(t, s.Credentials["aws_id"], "id")
	require.Equal(t, s.Credentials["aws_secret"], "secret")

	// change the local stagedef does not change the cache
	s.Url, err = url.Parse("https://localhost/path")
	require.Nil(t, err)

	// preserve the cache
	rs, ok := cache.Get("rsstage")
	require.True(t, ok)
	require.Equal(t, rs.Url.String(), "file:///tmp")
	ss, ok := cache.Get("substage")
	require.True(t, ok)
	require.Equal(t, ss.Url.String(), "stage://rsstage/substage")
}

func TestStageLoadCatalogUninitializedProcess(t *testing.T) {
	for _, tc := range []struct {
		name string
		proc *process.Process
	}{
		{name: "nil process"},
		{name: "nil base", proc: &process.Process{}},
		{name: "nil stage cache", proc: &process.Process{Base: &process.BaseProcess{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := StageLoadCatalog(tc.proc, "example")
			require.ErrorContains(t, err, "stage catalog lookup requires an initialized process")
			require.Equal(t, stage.StageDef{}, got)
		})
	}
}

func TestStageResolversRequireProcess(t *testing.T) {
	t.Run("export", func(t *testing.T) {
		got, err := UrlToStageDefForExport("stage:///example/part-%05d.csv", nil)
		require.ErrorContains(t, err, "stage catalog lookup requires an initialized process")
		require.Equal(t, stage.StageDef{}, got)
	})
	t.Run("nested", func(t *testing.T) {
		u, err := url.Parse("stage://example/child")
		require.NoError(t, err)
		got, err := ExpandSubStage(stage.StageDef{Name: "outer", Url: u}, nil)
		require.ErrorContains(t, err, "stage catalog lookup requires an initialized process")
		require.Equal(t, stage.StageDef{}, got)
	})
}

func TestStageFail(t *testing.T) {

	proc := testutil.NewProcess(t)
	_, err := UrlToStageDef("stage:///", proc)
	require.NotNil(t, err)

	u, err := url.Parse("stage:///")
	require.Nil(t, err)
	s := stage.StageDef{Id: 1, Name: "rsstage", Url: u}
	_, err = ExpandSubStage(s, proc)
	require.NotNil(t, err)

	_, err = UrlToStageDef("not a url", proc)
	require.NotNil(t, err)
}

// setStage seeds the process stage cache so resolution runs entirely off the cache — the same
// state a repeated lookup reaches in production, and the state in which a cycle spins without
// issuing any SQL.
func setStage(t *testing.T, proc *process.Process, name, rawurl string) {
	setStageWithStatus(t, proc, name, rawurl, "")
}

func setStageWithStatus(t *testing.T, proc *process.Process, name, rawurl, status string) {
	u, err := url.Parse(rawurl)
	require.NoError(t, err)
	proc.GetStageCache().Set(name, stage.StageDef{Id: 1, Name: name, Url: u, Status: status})
}

func TestStageStatus(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   string
		rejected bool
	}{
		{name: "empty legacy fixture", status: ""},
		{name: "legacy in_use", status: "in_use"},
		{name: "enabled", status: "enabled"},
		{name: "disabled", status: "disabled", rejected: true},
		{name: "disabled with whitespace and case", status: " DISABLED ", rejected: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			setStageWithStatus(t, proc, "status_stage", "file:///tmp", tc.status)

			resolved, err := UrlToStageDef("stage://status_stage/file.csv", proc)
			if tc.rejected {
				require.Error(t, err)
				require.Contains(t, err.Error(), "stage status_stage is disabled")
				return
			}
			require.NoError(t, err)
			require.Equal(t, "file:///tmp/file.csv", resolved.Url.String())
		})
	}
}

func TestDisabledSubStageAndExportRejected(t *testing.T) {
	proc := testutil.NewProcess(t)
	setStageWithStatus(t, proc, "disabled_stage", "file:///tmp", "disabled")
	setStage(t, proc, "outer_stage", "stage://disabled_stage/prefix")

	_, err := UrlToStageDef("stage://outer_stage/file.csv", proc)
	require.Error(t, err)
	require.Contains(t, err.Error(), "stage disabled_stage is disabled")

	_, err = UrlToStageDefForExport("stage://disabled_stage/file-%U.csv", proc)
	require.Error(t, err)
	require.Contains(t, err.Error(), "stage disabled_stage is disabled")

	setStageWithStatus(t, proc, "disabled_stage", "file:///tmp", "enabled")
	resolved, err := UrlToStageDef("stage://outer_stage/file.csv", proc)
	require.NoError(t, err)
	require.Equal(t, "file:///tmp/prefix/file.csv", resolved.Url.String())
}

// TestStageCyclicReference: a stage:// cycle has no concrete URL to resolve to, so resolution must
// fail with a bounded error instead of walking the cycle forever (#26890). Self-cycle, two-node and
// three-node cycles are all reached through the normal UrlToStageDef entry point.
func TestStageCyclicReference(t *testing.T) {
	for _, tc := range []struct {
		name   string
		stages map[string]string
		furl   string
	}{
		{
			name:   "self",
			stages: map[string]string{"selfa": "stage://selfa/loop"},
			furl:   "stage://selfa/a.csv",
		},
		{
			name:   "two-node",
			stages: map[string]string{"twoa": "stage://twob/x", "twob": "stage://twoa/y"},
			furl:   "stage://twoa/a.csv",
		},
		{
			name: "three-node",
			stages: map[string]string{
				"tria": "stage://trib/x", "trib": "stage://tric/y", "tric": "stage://tria/z",
			},
			furl: "stage://tria/a.csv",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			for name, u := range tc.stages {
				setStage(t, proc, name, u)
			}

			done := make(chan error, 1)
			go func() {
				_, err := UrlToStageDef(tc.furl, proc)
				done <- err
			}()

			select {
			case err := <-done:
				require.Error(t, err)
				require.Contains(t, err.Error(), "cyclic stage reference")
			case <-time.After(30 * time.Second):
				t.Fatal("UrlToStageDef hung on a cyclic stage reference")
			}
		})
	}
}

func TestJoinStagePath(t *testing.T) {
	for _, tc := range []struct {
		name        string
		base        string
		suffix      string
		want        string
		outsideRoot bool
	}{
		{name: "empty prefix and suffix"},
		{name: "empty bucket prefix", suffix: "/file.csv", want: "file.csv"},
		{name: "explicit bucket root", base: "/", suffix: "/file.csv", want: "/file.csv"},
		{name: "explicit bucket root without suffix", base: "/", want: "/"},
		{name: "relative prefix", base: "root", suffix: "/file.csv", want: "root/file.csv"},
		{name: "empty suffix", base: "/root/", want: "/root"},
		{name: "root directory", base: "/root", suffix: "/", want: "/root/"},
		{name: "nested directory", base: "/root", suffix: "/child//./", want: "/root/child/"},
		{name: "normalize within root", base: "/root", suffix: "/child/../file.csv", want: "/root/file.csv"},
		{name: "normalize to root", base: "/root", suffix: "/child/..", want: "/root"},
		{name: "glob", base: "/root", suffix: "/reports/part_[ab]*.csv", want: "/root/reports/part_[ab]*.csv"},
		{name: "write filename", base: "/root", suffix: "/reports/part-20260101.csv", want: "/root/reports/part-20260101.csv"},
		{name: "outside root", base: "/root", suffix: "../shared/file.csv", outsideRoot: true},
		{name: "similar directory name", base: "/root", suffix: "../root-other/file.csv", outsideRoot: true},
		{name: "write filename outside root", base: "/root", suffix: "../reports/part-20260101.csv", outsideRoot: true},
		{name: "within backing root", base: "/root", suffix: "shared/part*.csv", want: "/root/shared/part*.csv"},
		{name: "outside nested root", base: "/root/child", suffix: "../shared/part*.csv", outsideRoot: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := joinStagePath(tc.base, tc.suffix)
			if tc.outsideRoot {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadConfig))
				require.EqualError(t, err, "invalid configuration: stage path is outside the stage root")
				require.Empty(t, got)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

// A legal multi-hop chain can repeat directory segments. Resolution must
// preserve the concrete Stage, and each use must start from its cached path.
func TestStageChainNoFalseCycle(t *testing.T) {
	for _, tc := range []struct {
		name string
		base string
	}{
		{name: "file", base: "file:///tmp/%62ase?base=1"},
		{name: "s3", base: "s3://bucket/tmp/%62ase?base=1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			setStage(t, proc, "chaina", "stage:///chainb/one?outer=2")
			setStage(t, proc, "chainb", "stage://chainc/one?inner=3")
			backingURL, err := url.Parse(tc.base)
			require.NoError(t, err)
			backing := stage.StageDef{
				Id: 3, Name: "chainc", Url: backingURL, Status: "enabled",
				Credentials: map[string]string{"aws_region": "region"},
			}
			cache := proc.GetStageCache()
			cache.Set("chainc", backing)

			pattern, err := url.Parse("stage:///chaina/part%2520[ab]*.csv?offset=1")
			require.NoError(t, err)
			patternSnapshot := *pattern
			first, err := UrlToStageDefFromURL(pattern, proc)
			require.NoError(t, err)
			require.Equal(t, "/tmp/base/one/one/part%20[ab]*.csv", first.Url.Path)
			require.Empty(t, first.Url.RawPath)
			matched, err := path.Match(first.Url.Path, "/tmp/base/one/one/part%20a1.csv")
			require.NoError(t, err)
			require.True(t, matched)
			require.Equal(t, "offset=1", first.Url.RawQuery)
			require.Equal(t, backingURL.Scheme, first.Url.Scheme)
			require.Equal(t, backingURL.Host, first.Url.Host)
			require.Equal(t, backing.Id, first.Id)
			require.Equal(t, backing.Name, first.Name)
			require.Equal(t, backing.Status, first.Status)
			require.Equal(t, backing.Credentials, first.Credentials)

			second, err := UrlToStageDef("stage://chaina/child/../dir/", proc)
			require.NoError(t, err)
			require.Equal(t, "/tmp/base/one/one/dir/", second.Url.Path)
			require.Empty(t, second.Url.RawQuery)
			require.Equal(t, patternSnapshot, *pattern)
			require.Equal(t, "/tmp/base/one/one/part%20[ab]*.csv", first.Url.Path)
			require.Equal(t, "offset=1", first.Url.RawQuery)

			outer, ok := cache.Get("chaina")
			require.True(t, ok)
			resolved, err := ExpandSubStage(outer, proc)
			require.NoError(t, err)
			require.Equal(t, "/tmp/base/one/one", resolved.Url.Path)
			require.Equal(t, "outer=2", resolved.Url.RawQuery)
			require.Equal(t, "stage:///chainb/one?outer=2", outer.Url.String())
			inner, ok := cache.Get("chainb")
			require.True(t, ok)
			require.Equal(t, "stage://chainc/one?inner=3", inner.Url.String())
			cached, ok := cache.Get("chainc")
			require.True(t, ok)
			require.Equal(t, tc.base, cached.Url.String())
			require.Equal(t, map[string]string{"aws_region": "region"}, cached.Credentials)
		})
	}
}

func TestUrlToStageDefForExportDoesNotMutateCachedURL(t *testing.T) {
	proc := testutil.NewProcess(t)
	dir := t.TempDir()
	u, err := url.Parse("file://" + dir)
	require.NoError(t, err)
	proc.GetStageCache().Set("exportstage", stage.StageDef{Id: 1, Name: "exportstage", Url: u})

	expectedFirst := path.Join(dir, "first_%03d.parquet")
	expectedSecond := path.Join(dir, "second_%03d.parquet")
	first, err := UrlToStageDefForExport("stage://exportstage/first_%03d.parquet", proc)
	require.NoError(t, err)
	firstSnapshot := first.Url.String()
	require.Equal(t, expectedFirst, first.Url.Path)
	cached, ok := proc.GetStageCache().Get("exportstage")
	require.True(t, ok)
	require.Equal(t, dir, cached.Url.Path)

	second, err := UrlToStageDefForExport("stage://exportstage/second_%03d.parquet", proc)
	require.NoError(t, err)
	require.Equal(t, expectedSecond, second.Url.Path)
	require.Equal(t, expectedFirst, first.Url.Path)
	require.Equal(t, firstSnapshot, first.Url.String())
	cached, ok = proc.GetStageCache().Get("exportstage")
	require.True(t, ok)
	require.Equal(t, dir, cached.Url.Path)

	input, err := url.Parse("stage://exportstage/child.txt?offset=1&size=2")
	require.NoError(t, err)
	snapshot := *input
	resolved, err := UrlToStageDefFromURL(input, proc)
	require.NoError(t, err)
	require.Equal(t, path.Join(dir, "child.txt"), resolved.Url.Path)
	require.Equal(t, "offset=1&size=2", resolved.Url.RawQuery)
	require.Equal(t, snapshot, *input)
	cached, ok = proc.GetStageCache().Get("exportstage")
	require.True(t, ok)
	require.Equal(t, dir, cached.Url.Path)
}

func Test_runSql(t *testing.T) {
	rt := moruntime.DefaultRuntime()
	moruntime.SetupServiceBasedRuntime("", rt)
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, executor.NewMemExecutor(func(sql string) (executor.Result, error) {
		return executor.Result{}, nil
	}))

	proc := testutil.NewProcess(t)
	_, err := runSql(proc, "")
	require.Nil(t, err)
}

func TestDeleteStageFiles(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.Base.SessionInfo.Account = "sys"
	proc.Base.SessionInfo.Role = "moadmin"
	cache := proc.GetStageCache()

	dir := t.TempDir()
	stageURL := &url.URL{Scheme: stage.FILE_PROTOCOL, Path: dir}
	cache.Set("mystage", stage.StageDef{Id: 1, Name: "mystage", Url: stageURL})

	fileA := filepath.Join(dir, "a.txt")
	require.NoError(t, os.WriteFile(fileA, []byte("a"), 0600))

	deleted, err := DeleteStageFiles(context.Background(), proc, "stage://mystage/a.txt", false)
	require.NoError(t, err)
	require.Equal(t, 1, deleted)
	_, err = os.Stat(fileA)
	require.True(t, os.IsNotExist(err))

	fileB := filepath.Join(dir, "b.txt")
	fileC := filepath.Join(dir, "c.log")
	require.NoError(t, os.WriteFile(fileB, []byte("b"), 0600))
	require.NoError(t, os.WriteFile(fileC, []byte("c"), 0600))

	deleted, err = DeleteStageFiles(context.Background(), proc, "stage://mystage/*.txt", false)
	require.NoError(t, err)
	require.Equal(t, 1, deleted)
	_, err = os.Stat(fileB)
	require.True(t, os.IsNotExist(err))
	_, err = os.Stat(fileC)
	require.NoError(t, err)

	deleted, err = DeleteStageFiles(context.Background(), proc, "stage://mystage/*.missing", true)
	require.NoError(t, err)
	require.Equal(t, 0, deleted)

	_, err = DeleteStageFiles(context.Background(), proc, "stage://mystage/*.missing", false)
	require.Error(t, err)
}

func TestDeleteStageFilesErrors(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.Base.SessionInfo.Account = "sys"
	proc.Base.SessionInfo.Role = "moadmin"
	cache := proc.GetStageCache()

	dir := t.TempDir()
	stageURL := &url.URL{Scheme: stage.FILE_PROTOCOL, Path: dir}
	cache.Set("mystage", stage.StageDef{Id: 1, Name: "mystage", Url: stageURL})

	_, err := DeleteStageFiles(context.Background(), proc, "", false)
	require.Error(t, err)

	_, err = DeleteStageFiles(context.Background(), proc, "stage://mystage/a.txt?version=1", false)
	require.Error(t, err)

	deleted, err := DeleteStageFiles(context.Background(), proc, "stage://mystage/missing.txt", true)
	require.NoError(t, err)
	require.Equal(t, 0, deleted)

	_, err = DeleteStageFiles(context.Background(), proc, "stage://mystage/missing.txt", false)
	require.Error(t, err)

	cache.Set("emptystage", stage.StageDef{Id: 2, Name: "emptystage", Url: &url.URL{Scheme: stage.FILE_PROTOCOL}})
	_, err = DeleteStageFiles(context.Background(), proc, "stage://emptystage", false)
	require.Error(t, err)
}

func TestStageListWithPatternNoWildcard(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.Base.SessionInfo.Account = "sys"
	proc.Base.SessionInfo.Role = "moadmin"
	dir := t.TempDir()
	filePath := filepath.Join(dir, "a.txt")
	require.NoError(t, os.WriteFile(filePath, []byte("a"), 0600))

	list, err := StageListWithPattern("", dir, proc)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{path.Join(dir, "a.txt")}, list)
}

func TestStagePatternsAuthorizeBeforeExpansion(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.Base.SessionInfo.Account = "sys"
	proc.Base.SessionInfo.Role = "moadmin"
	dir := t.TempDir()
	for _, name := range []string{"part_a1.txt", "part_b2.txt", "part_c3.txt"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(name), 0600))
	}
	proc.GetStageCache().Set("patterns", stage.StageDef{Id: 1, Name: "patterns", Url: &url.URL{Scheme: stage.FILE_PROTOCOL, Path: dir}})
	for _, pattern := range []string{"part_[ab]*.txt", "part_[ab]?.txt", "part_[ab][12].txt"} {
		files, err := StageListWithPattern("", path.Join(dir, pattern), proc)
		require.NoError(t, err)
		require.ElementsMatch(t, []string{path.Join(dir, "part_a1.txt"), path.Join(dir, "part_b2.txt")}, files)
	}
	proc.Base.SessionInfo.Role = "public"
	_, err := StageListWithPattern("", path.Join(dir, "part_[ab]*.txt"), proc)
	require.ErrorContains(t, err, "only the sys account moadmin role")
	_, err = DeleteStageFiles(t.Context(), proc, "stage://patterns/part_[ab]*.txt", false)
	require.ErrorContains(t, err, "only the sys account moadmin role")
	_, err = os.Stat(filepath.Join(dir, "part_a1.txt"))
	require.NoError(t, err)
	proc.Base.SessionInfo.Role = "moadmin"
	n, err := DeleteStageFiles(t.Context(), proc, "stage://patterns/part_[ab]%3F.txt", false)
	require.NoError(t, err)
	require.Equal(t, 2, n)
	_, err = os.Stat(filepath.Join(dir, "part_c3.txt"))
	require.NoError(t, err)
}

func TestLogicalStageNameResolutionAndExport(t *testing.T) {
	proc := testutil.NewProcess(t)
	base, err := url.Parse("file:///tmp/base")
	require.NoError(t, err)
	for _, name := range []string{"two words", "o'connor{v1}", "part/name", "literal%2F"} {
		proc.GetStageCache().Set(tree.NewCStr(name, 1).Compare(), stage.StageDef{Name: tree.NewCStr(name, 1).Compare(), Url: base})
		uri := "stage:///" + url.PathEscape(name) + "/child.csv?offset=1"
		resolved, err := UrlToStageDef(uri, proc)
		require.NoError(t, err)
		require.Equal(t, "file:///tmp/base/child.csv?offset=1", resolved.Url.String())
		output, err := UrlToStageDefForExport("stage:///"+url.PathEscape(name)+"/part-%05d.csv?size=2", proc)
		require.NoError(t, err)
		require.Equal(t, "/tmp/base/part-%05d.csv", output.Url.Path)
		require.Equal(t, "size=2", output.Url.RawQuery)
		nested, err := url.Parse("stage:///" + url.PathEscape(name) + "/nested")
		require.NoError(t, err)
		proc.GetStageCache().Set("nested", stage.StageDef{Name: "nested", Url: nested})
		resolved, err = UrlToStageDef("stage://nested/leaf.csv", proc)
		require.NoError(t, err)
		require.Equal(t, "/tmp/base/nested/leaf.csv", resolved.Url.Path)
	}
	for _, uri := range []string{"", "not-stage", "stage:///", "stage:///%2e%2e/file"} {
		_, err := UrlToStageDefForExport(uri, proc)
		require.Error(t, err)
	}
}

func TestLegacyStageExportPreservesEncodedQuery(t *testing.T) {
	proc := testutil.NewProcess(t)
	base, err := url.Parse("file:///tmp/base")
	require.NoError(t, err)
	proc.GetStageCache().Set("plain", stage.StageDef{Name: "plain", Url: base})
	result, err := UrlToStageDefForExport("stage://plain/part-%05d.csv?q=%2F", proc)
	require.NoError(t, err)
	require.Equal(t, "/tmp/base/part-%05d.csv", result.Url.Path)
	require.Equal(t, "q=%2F", result.Url.RawQuery)

	setStage(t, proc, "nested", "stage://plain/export?prior=1")
	result, err = UrlToStageDefForExport("stage://nested/part-%05d.csv?q=%2F", proc)
	require.NoError(t, err)
	require.Equal(t, "/tmp/base/export/part-%05d.csv", result.Url.Path)
	require.Equal(t, "q=%2F", result.Url.RawQuery)
}

func TestStageCatalogLookupMatchesStageSQLIdentity(t *testing.T) {
	for _, lower := range []int64{0, 1} {
		t.Run(fmt.Sprint(lower), func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
				t.Fatal("Stage identity must not read table-name policy")
				return lower, nil
			})
			root, err := url.Parse("file:///tmp/canonical")
			require.NoError(t, err)
			proc.GetStageCache().Set("école%2f", stage.StageDef{Name: "école%2f", Url: root})
			resolved, err := UrlToStageDef("stage:///%C3%89COLE%252F/data.csv", proc)
			require.NoError(t, err)
			require.Equal(t, "/tmp/canonical/data.csv", resolved.Url.Path)
			proc.SetResolveVariableFunc(nil)
			resolved, err = UrlToStageDef("stage:///%C3%89COLE%252F/data.csv", proc)
			require.NoError(t, err)
			require.Equal(t, "/tmp/canonical/data.csv", resolved.Url.Path)
		})
	}
}

func TestPathFormStageRoot(t *testing.T) {
	proc := testutil.NewProcess(t)
	root, err := url.Parse("file:///tmp/root")
	require.NoError(t, err)
	proc.GetStageCache().Set("path", stage.StageDef{Name: "path", Url: root})
	result, err := UrlToStageDef("stage:///path", proc)
	require.NoError(t, err)
	require.Equal(t, "/tmp/root", result.Url.Path)
}

type closeCountingETLFS struct {
	fileservice.ETLFileService
	closed int
}

func (c *closeCountingETLFS) Close(context.Context) { c.closed++ }

// Deleting, listing and stating a file of a named service leave that shared service open.
func TestStageFilesOfNamedServiceLeaveItOpen(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.Base.SessionInfo.Account = "sys"
	proc.Base.SessionInfo.Role = "moadmin"
	dir := t.TempDir()
	local, err := fileservice.NewLocalETLFS("etl", dir)
	require.NoError(t, err)
	shared := &closeCountingETLFS{ETLFileService: local}
	services, err := fileservice.NewFileServices("etl", shared)
	require.NoError(t, err)
	proc.Base.FileService = services
	for _, name := range []string{"a.txt", "b.txt"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(name), 0600))
	}

	ctx := process.SQLFileAccessContext(t.Context(), proc)
	deleted, err := deleteStageFile(ctx, proc, "etl", "/a.txt", false)
	require.NoError(t, err)
	require.Equal(t, 1, deleted)
	_, err = StageListWithPattern("etl", "/*.txt", proc)
	require.NoError(t, err)
	_, err = StageStatFile("etl", "/b.txt", proc)
	require.NoError(t, err)
	require.Zero(t, shared.closed)
}

func TestHiveStageRejectsAmbiguousDirectoryBeforeNormalization(t *testing.T) {
	for _, raw := range []string{
		"stage://base/../elsewhere", "stage://base/%2e%2e/other", "stage://base/%252e%252e/other",
		"stage://base/a%2fb", "stage://u@base/sub", "stage://base/sub#x", "stage://base/sub?", "stage://base/a%5cb",
	} {
		_, err := ResolveHiveStage(raw, nil)
		require.Error(t, err, raw)
		require.NotContains(t, err.Error(), "initialized process", raw)
	}
}

func TestHiveCatalogStorageStage(t *testing.T) {
	proc := testutil.NewProcess(t)
	setStage(t, proc, "root", "s3://bucket/warehouse/")
	setStage(t, proc, "middle", "stage://root/sales")
	setStage(t, proc, "store", "stage://middle/2026")
	s, err := StageLoadCatalog(proc, "store")
	require.NoError(t, err)
	resolved, err := ExpandHiveStage(s, proc)
	require.NoError(t, err)
	require.Equal(t, "s3://bucket/warehouse/sales/2026", resolved.Url.String())

	setStage(t, proc, "middle", "stage://root/sales?unexpected")
	_, err = ExpandHiveStage(s, proc)
	require.Error(t, err)

	setStageWithStatus(t, proc, "middle", "stage://root/sales", "disabled")
	_, err = ExpandHiveStage(s, proc)
	require.ErrorContains(t, err, "disabled")

	setStage(t, proc, "middle", "stage://store/2026")
	_, err = ExpandHiveStage(s, proc)
	require.ErrorContains(t, err, "cyclic")
}
