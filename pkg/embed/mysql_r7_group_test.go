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

func TestMySQLRoutineR7GroupedSets(t *testing.T) {
	withRoutineR2(t, func(a, _ *sql.Conn) {
		routineR2Exec(t, a, "create table masks_gb(id int, bits set('','a'))")
		routineR2Exec(t, a, `create procedure p_gb() begin
			declare s set('','a');
			declare n1,n2 bigint unsigned;
			select bits into s from masks_gb where id < 2 group by bits;
			select bits into n1 from masks_gb where id = 3 group by bits;
			select bits as b into n2 from masks_gb group by bits order by length(b) desc limit 1;
			select cast(s as unsigned), n1, n2;
		end`)
		// The group label determines the bitmap, even for a group with
		// just one row carrying a noncanonical bitmap.
		for _, values := range []string{"(1,1),(0,0),(3,3)", "(3,3),(0,0),(1,1)"} {
			t.Run(values, func(t *testing.T) {
				routineR2Exec(t, a, "truncate table masks_gb")
				routineR2Exec(t, a, "insert into masks_gb values "+values)
				routineR2Row(t, a, "call p_gb()", "0", "2", "2")
			})
		}
		t.Run("mixed", func(t *testing.T) {
			routineR2Exec(t, a, "create table mixed_gb(id int, bits set(''), flag set('0','1'))")
			routineR2Exec(t, a, "insert into mixed_gb values (7,1,2)")
			routineR2Exec(t, a, `create procedure p_mixed_gb() begin
				declare n1,n3 bigint unsigned;
				declare label_value varchar(10);
				select bits, flag, id into n1,label_value,n3 from mixed_gb group by bits, flag, id;
				select n1,label_value,n3;
			end`)
			routineR2Row(t, a, "call p_mixed_gb()", "0", "1", "7")
		})
	})
}
