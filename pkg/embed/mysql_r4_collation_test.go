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

package embed

import (
	"database/sql"
	"testing"
)

func TestMySQLRoutineR4Collation(t *testing.T) {
	withRoutineR2(t, func(a, _ *sql.Conn) {
		routineR2Exec(t, a, "create function f_coll(s varchar(20)) returns int return s collate utf8mb4_0900_as_cs like 'A%'")
		routineR2Row(t, a, "select f_coll('a'), f_coll('A')", "0", "1")

		// Opposite case rules ensure the default LIKE behavior cannot mask a lost COLLATE.
		routineR2Exec(t, a, "create function f_local(s varchar(20)) returns int begin "+
			"declare v varchar(20) default s; return v collate utf8mb4_0900_ai_ci like 'A%'; end")
		routineR2Row(t, a, "select f_local('a'), f_local('A')", "1", "1")
	})
}
