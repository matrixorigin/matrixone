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

package tree

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/stretchr/testify/require"
)

func TestPartitionCheckFormatting(t *testing.T) {
	check := NewCheckIndex(NewUnresolvedColName("flag"), false)
	defer check.Free()
	require.Equal(t, "check (flag) not enforced", String(check, dialect.MYSQL))
	check.Enforced = true
	require.Equal(t, "check (flag) enforced", String(check, dialect.MYSQL))
}
