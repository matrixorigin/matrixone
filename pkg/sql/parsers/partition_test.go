// Copyright 2021 Matrix Origin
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

package parsers

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPartitionCreateGeneratedSkeleton(t *testing.T) {
	for _, tc := range []struct{ name, sql, mode, want string }{
		{"nested", "create table t (a int, g int as ((a + abs(a)) * 2) stored) partition by hash(a) partitions 3", "", "create table t (a int, g int as (NULL) stored) partition by hash(a) partitions 3"},
		{"quotes and comments", "create table t (a varchar(20), g varchar(20) generated always as (concat(a, 'a)(', `k(e)y`) /* ) ( */) virtual, h int as (length(a))) partition by key(a) partitions 2", "", "create table t (a varchar(20), g varchar(20) generated always as (NULL) virtual, h int as (NULL)) partition by key(a) partitions 2"},
		{"ansi quotes", `create table t ("a(b)" int, g int as ("a(b)" + 1)) partition by hash(g)`, "ANSI_QUOTES", `create table t ("a(b)" int, g int as (NULL)) partition by hash(g)`},
		{"no generated columns", "create table t (a int, check (a > 0)) partition by hash(a)", "", ""},
		{"unterminated", "create table t (a int, g int as (a + (1)", "", ""},
		{"invalid token", "create table t (a int, g int as ('unterminated))", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, partitionCreateGeneratedSkeleton(tc.sql, tc.mode))
		})
	}
}
