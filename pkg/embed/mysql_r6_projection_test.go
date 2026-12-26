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

func TestMySQLRoutineR6IntoProjection(t *testing.T) {
	withRoutineR2(t, func(a, _ *sql.Conn) {
		routineR2Exec(t, a, "create table masks(id int, bits set('','a'), flag set('0','1'))")
		routineR2Exec(t, a, "insert into masks values (0,0,1),(1,1,2),(2,2,1),(3,3,2)")
		t.Run("distinct", func(t *testing.T) {
			routineR2Row(t, a, "select distinct bits from masks where id < 2", "")
			routineR2Exec(t, a, `create procedure p_distinct() begin
				declare s set('','a');
				select distinct bits into s from masks where id < 2;
				select s, cast(s as unsigned);
			end`)
			routineR2Row(t, a, "call p_distinct()", "", "0")
		})
		t.Run("distinct_order", func(t *testing.T) {
			// Only bitmap 3 supplies 'a' here. DISTINCT materializes the
			// label and its canonical bitmap 2, independent of input order.
			routineR2Row(t, a, "select distinct bits as b from masks where id in (1,3) order by length(b) desc limit 1", "a")
			routineR2Exec(t, a, `create procedure p_distinct_order() begin
				declare n bigint unsigned;
				select distinct bits as b into n from masks where id in (1,3) order by length(b) desc limit 1;
				select n;
			end`)
			routineR2Row(t, a, "call p_distinct_order()", "2")
		})
		t.Run("order_limit", func(t *testing.T) {
			// A sort alone keeps the original bitmap. The empty member at
			// bit 1 moves to bit 2 in the reversed target domain.
			routineR2Row(t, a, "select bits as b from masks where id in (1,3) order by length(b), id desc limit 1", "")
			routineR2Exec(t, a, `create procedure p_order() begin
				declare s set('a','');
				declare n bigint unsigned;
				select bits as b, bits into s,n from masks where id in (1,3) order by length(b), id desc limit 1;
				select cast(s as unsigned), n;
			end`)
			routineR2Row(t, a, "call p_order()", "2", "1")
		})
		t.Run("having", func(t *testing.T) {
			routineR2Row(t, a, "select flag as b from masks where id < 2 having b", "1")
			routineR2Exec(t, a, `create procedure p_having() begin
				declare n bigint unsigned;
				select flag as b into n from masks where id < 2 having b;
				select n;
			end`)
			routineR2Row(t, a, "call p_having()", "2")
		})
	})
}
