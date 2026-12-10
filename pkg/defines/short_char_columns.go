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

package defines

import (
	"context"
	"strings"
)

type shortCharColumnsKey struct{}

// WithShortCharColumns returns ctx, in which DDL stores as RuneX exactly the
// short CHAR(N) / VARCHAR(N), N <= 4, columns named in runeColumns, and every
// other column as declared, whatever map_short_char_type says or whether the
// statement is internal SQL. A DDL that recreates the storage of an existing
// table from its CREATE text (LOAD of a dump, a partitioned table's
// partitions) uses it, because the text declares CHAR / VARCHAR but not which
// columns the table stores as RuneX.
func WithShortCharColumns(ctx context.Context, runeColumns []string) context.Context {
	set := make(map[string]struct{}, len(runeColumns))
	for _, name := range runeColumns {
		set[strings.ToLower(name)] = struct{}{}
	}
	return context.WithValue(ctx, shortCharColumnsKey{}, set)
}

// ShortCharColumns returns the lower-case names WithShortCharColumns fixed in
// ctx as RuneX, and whether it fixed any layout at all.
func ShortCharColumns(ctx context.Context) (map[string]struct{}, bool) {
	set, ok := ctx.Value(shortCharColumnsKey{}).(map[string]struct{})
	return set, ok
}
