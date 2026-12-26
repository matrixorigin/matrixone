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

func TestMySQLRoutineR6SingletonSet(t *testing.T) {
	withRoutineR2(t, func(a, b *sql.Conn) {
		t.Run("singleton", func(t *testing.T) {
			routineR2Exec(t, a, "create table singleton_src(bits set('a',''))")
			routineR2Exec(t, a, "insert into singleton_src values (2)")
			routineR2Exec(t, a, "create procedure psingle(out o set('')) begin select bits into o from singleton_src; end")
			routineR2Exec(t, a, "call psingle(@o)")
			routineR2Row(t, a, "select @o, cast(@o as unsigned)", "", "1")
			routineR2Row(t, b, "select @o", "NULL")
			routineR2Exec(t, a, "prepare single_mask from 'select ?, cast(? as unsigned)'")
			defer routineR2Exec(t, a, "deallocate prepare single_mask")
			routineR2Row(t, a, "execute single_mask using @o,@o", "", "1")
			routineR2Exec(t, a, "create procedure preverse(in x set('','a')) begin select cast(x as unsigned); end")
			routineR2Row(t, a, "call preverse(@o)", "1")
		})
		t.Run("space_trimmed", func(t *testing.T) {
			routineR2Exec(t, a, "create procedure pspace() begin declare s set(' ') default 1; select s, cast(s as unsigned); end")
			routineR2Row(t, a, "call pspace()", "", "1")
		})
		t.Run("starlark", func(t *testing.T) {
			routineR2Exec(t, a, "create procedure pseed(out v set('','a')) begin set v=3; end")
			routineR2Exec(t, a, `create procedure pread(in s varchar(10),out x varchar(10),out y varchar(10)) language 'starlark'
'out_x = s
out_y, err = mo.getvar("sink")'`)
			routineR2Exec(t, a, "call pseed(@sink)")
			routineR2Exec(t, a, "call pread(@sink,@x,@y)")
			routineR2Row(t, a, "select @x,@y,cast(@sink as unsigned)", "a", "a", "3")
		})
	})
}
