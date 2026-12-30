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

package types

import (
	"fmt"
	"strings"
)

// AlterCopyBackfillLiteral returns the SQL literal for a new NOT NULL column
// with no explicit DEFAULT in ALTER TABLE COPY. Assignment must still enforce
// the session's zero-temporal, uniqueness and other constraints. This is not
// the persisted column default. Schema-dependent SET/ENUM/geometry literals
// are constructed by the planner before calling this function.
func AlterCopyBackfillLiteral(t T, width int32) string {
	switch {
	case t.IsInteger() || t.IsFloat() || t.IsDecimal() || t == T_bool || t == T_bit || t == T_year:
		return "0"
	case t.IsMySQLString() || t == T_datalink || t.IsRune():
		return "''"
	case t == T_date:
		return "'0001-01-01'"
	case t == T_datetime:
		return "'0001-01-01 00:00:00'"
	case t == T_time:
		return "'00:00:00'"
	case t == T_timestamp:
		return "'0000-00-00 00:00:00'"
	case t == T_uuid:
		return "'00000000-0000-0000-0000-000000000000'"
	case t == T_json:
		return "'{}'"
	case t.IsArray():
		if width > 0 {
			return fmt.Sprintf("'[%s0]'", strings.Repeat("0,", int(width)-1))
		}
		return "'[]'"
	default:
		return "null"
	}
}
