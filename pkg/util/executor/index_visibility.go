// Copyright 2023 Matrix Origin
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

package executor

import (
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// ReadInvisibleIndexNames reads the authoritative catalog visibility using the
// caller's transaction and account. The caller supplies the SQL execution context.
func ReadInvisibleIndexNames(tableID uint64, snapshotTS string, run func(string) (Result, error)) ([]string, error) {
	table := "mo_catalog.mo_indexes"
	if snapshotTS != "" {
		table += " {MO_TS = " + sqlquote.String(snapshotTS) + "}"
	}
	sql := fmt.Sprintf("select distinct name from %s where table_id = %d and is_visible = 0", table, tableID)
	result, err := run(sql)
	if err != nil {
		return nil, err
	}
	defer result.Close()
	var names []string
	result.ReadRows(func(rows int, cols []*vector.Vector) bool {
		for i := 0; i < rows; i++ {
			names = append(names, strings.Clone(cols[0].GetStringAt(i)))
		}
		return true
	})
	return names, nil
}
