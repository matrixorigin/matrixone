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

package graphbench

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLDBCDatasetFromFixture(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, WriteLDBCFixture(dir))
	ds, err := LDBCDataset(dir)
	require.NoError(t, err)
	require.Len(t, ds.Tables, len(ldbcTables))
	// One CREATE TABLE and one LOAD DATA per table, with absolute paths.
	require.Len(t, ds.Setup, 2*len(ldbcTables))
	require.Contains(t, ds.Setup[1], "load data infile '"+filepath.Join(dir, "dynamic/person_0_0.csv")+"' into table snb_person fields terminated by '|' ignore 1 lines")

	// A directory that is not the dataset root names what is missing.
	require.NoError(t, os.Remove(filepath.Join(dir, "dynamic/post_0_0.csv")))
	_, err = LDBCDataset(dir)
	require.ErrorContains(t, err, "missing dynamic/post_0_0.csv")
}

func TestKnowsBranchesCoverEveryOrientation(t *testing.T) {
	sql := knowsBranches(3, "hub", "p3.id")
	require.Equal(t, 8, strings.Count(sql, "select p3.id"))
	require.Equal(t, 7, strings.Count(sql, " union all "))
	// The first branch follows every edge forward, the last every edge backward.
	branches := strings.Split(sql, " union all ")
	require.Contains(t, branches[0], "k1.person1id = p0.id")
	require.Contains(t, branches[7], "k3.person2id = p2.id join snb_person p3 on p3.id = k3.person1id")
}

func TestCaseWithParams(t *testing.T) {
	c := newCase("x", rowSelective, "g {{hub}}", "b {{hub}} {{post}}")
	got := c.WithParams(map[string]string{"hub": "1", "post": "100"})
	require.Equal(t, "g 1", got.Graph.SQL)
	require.Equal(t, "b 1 100", got.Baselines[0].SQL)
	require.Equal(t, "b {{hub}} {{post}}", c.Baselines[0].SQL, "the original case is unchanged")
}

func TestSyntheticCasesNameDistinct(t *testing.T) {
	seen := map[string]bool{}
	for _, c := range append(SyntheticDataset(3000).Cases, ldbcCases()...) {
		require.False(t, seen[c.Name], c.Name)
		seen[c.Name] = true
		require.NotEmpty(t, c.Baselines, c.Name)
	}
}
