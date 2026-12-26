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

	"github.com/stretchr/testify/require"
)

func TestMySQLRoutineR5SetMasks(t *testing.T) {
	withRoutineR2(t, func(a, b *sql.Conn) {
		exec := func(q string) { t.Helper(); routineR2Exec(t, a, q) }
		exec(`create procedure p_mask() begin
			declare s set('','a') default 1;
			select cast(s as unsigned);
			set s=3;
			select cast(s as unsigned);
		end`)
		t.Run("declare_and_set", func(t *testing.T) {
			rows, err := a.QueryContext(t.Context(), "call p_mask()")
			require.NoError(t, err)
			defer rows.Close()
			for i, want := range []int{1, 3} {
				if i > 0 {
					require.True(t, rows.NextResultSet())
				}
				require.True(t, rows.Next())
				var mask int
				require.NoError(t, rows.Scan(&mask))
				require.Equal(t, want, mask)
				require.False(t, rows.Next())
				require.NoError(t, rows.Err())
			}
			require.False(t, rows.NextResultSet())
			require.NoError(t, rows.Err())
		})
		exec("create table masks(id int primary key, bits set('','a'))")
		exec("insert into masks values (0,0),(1,1),(2,2),(3,3),(4,null)")
		exec(`create procedure p_copy(in k int, out o set('','a')) begin
			declare s set('','a');
			declare reversed set('a','');
			declare n bigint unsigned;
			select bits, bits into s, n from masks where id=k;
			set reversed=s;
			select reversed into o;
			select cast(s as unsigned),cast(reversed as unsigned),cast(o as unsigned),n;
		end`)
		exec(`create procedure p_read(inout s set('','a')) begin select cast(s as unsigned); end`)
		exec("prepare ps_mask from 'select cast(? as unsigned)'")
		defer exec("deallocate prepare ps_mask")
		// SET display uses the same labels as table columns. The numeric
		// values must distinguish 0/1 and 2/3 even when those labels coincide.
		for _, tc := range []struct{ key, bits, rev, display string }{
			{"0", "0", "0", ""}, {"1", "1", "2", ""}, {"2", "2", "1", "a"}, {"3", "3", "3", "a"}, {"4", "NULL", "NULL", "NULL"},
		} {
			t.Run("copy_"+tc.key, func(t *testing.T) {
				routineR2Row(t, a, "call p_copy("+tc.key+",@s)", tc.bits, tc.rev, tc.bits, tc.bits)
				routineR2Row(t, a, "select @s,cast(@s as unsigned)", tc.display, tc.bits)
				routineR2Row(t, a, "call p_read(@s)", tc.bits)
				routineR2Row(t, a, "execute ps_mask using @s", tc.bits)
			})
		}
		t.Run("empty_member_input", func(t *testing.T) {
			routineR2Exec(t, a, "set @mask=',a'")
			routineR2Row(t, a, "call p_read(@mask)", "3")
			routineR2Row(t, a, "select cast(@mask as unsigned)", "3")
		})
		t.Run("into", func(t *testing.T) {
			routineR2Exec(t, a, "create procedure p_into(out o set('','a')) begin select 1 into o; end")
			routineR2Exec(t, a, "call p_into(@o)")
			routineR2Row(t, a, "select @o,cast(@o as unsigned)", "", "1")
			routineR2Row(t, b, "select @o", "NULL")
			routineR2Exec(t, a, "set @o=2")
			routineR2Row(t, a, "select @o,cast(@o as unsigned)", "2", "2")
		})
	})
}
