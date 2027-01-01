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

package frontend

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
)

func TestMultiAssignmentSetIssue34587(t *testing.T) {
	t.Run("text_reads_pre_statement_values", func(t *testing.T) {
		ses, wire := newScalarSQLTestSession(t, 34587)
		scalarSQL(t, ses, wire, "set @a = 1, @b = @a + 1")
		requireScalarText(t, scalarSQL(t, ses, wire, "select @a = 1 and @b is null"), "1")
		scalarSQL(t, ses, wire, "set @a = 3, @b = @a + 1")
		requireScalarText(t, scalarSQL(t, ses, wire, "select concat(@a, '/', @b)"), "3/2")
	})

	t.Run("duplicate_targets_keep_assignment_history", func(t *testing.T) {
		ses, wire := newScalarSQLTestSession(t, 34594)
		scalarSQL(t, ses, wire, "set @a = 10")
		scalarSQL(t, ses, wire, "set @A = 1, @a = 2, @b = @A + 1")
		requireScalarText(t, scalarSQL(t, ses, wire, "select concat(@a, '/', @b)"), "2/11")

		// A literal NULL inherits the preceding write's result category,
		// even though RHS expressions still read the original string.
		scalarSQL(t, ses, wire, "set @a = 'old'")
		scalarSQL(t, ses, wire, "set @a = 1, @A = null, @b = @a")
		a, err := ses.GetUserDefinedVar("a")
		require.NoError(t, err)
		require.Nil(t, a.Value)
		require.Equal(t, int32(types.T_any), a.Type.Id)
		require.False(t, a.RegexpStringResult)
		require.False(t, a.Replayable)
		requireScalarText(t, scalarSQL(t, ses, wire, "select @b"), "old")
	})

	t.Run("text_reads_pre_statement_types", func(t *testing.T) {
		ses, wire := newScalarSQLTestSession(t, 34595)
		scalarSQL(t, ses, wire, "set @a = '10'")
		scalarSQL(t, ses, wire, "set @a = 99, @b = @A")
		b, err := ses.GetUserDefinedVar("b")
		require.NoError(t, err)
		require.Equal(t, "10", b.Value)
		require.True(t, types.T(b.Type.Id).IsMySQLString())

		// A NULL projection must copy the source's logical type, too.
		scalarSQL(t, ses, wire, "set @a = cast(null as decimal(38,2))")
		scalarSQL(t, ses, wire, "set @a = 99, @b = @a")
		b, err = ses.GetUserDefinedVar("b")
		require.NoError(t, err)
		require.Nil(t, b.Value)
		require.Equal(t, int32(types.T_decimal128), b.Type.Id)
		require.Equal(t, int32(2), b.Type.Scale)
	})

	t.Run("null_forward_reference_and_single_assignment", func(t *testing.T) {
		ses, wire := newScalarSQLTestSession(t, 34588)
		scalarSQL(t, ses, wire, "set @a = 10")
		scalarSQL(t, ses, wire, "set @a = null, @b = @a + 5, @before = @later, @later = 7")
		requireScalarText(t, scalarSQL(t, ses, wire, "select @a is null and @b = 15 and @before is null and @later = 7"), "1")
		scalarSQL(t, ses, wire, "set @a = coalesce(@a, 3)")
		requireScalarText(t, scalarSQL(t, ses, wire, "select @a = 3 and @b = 15 and @before is null and @later = 7"), "1")
	})

	t.Run("late_rhs_error_isolates_all_targets", func(t *testing.T) {
		ses, wire := newScalarSQLTestSession(t, 34589)
		scalarSQL(t, ses, wire, "set @a = 7, @b = 4")
		beforeA, err := ses.GetUserDefinedVar("a")
		require.NoError(t, err)
		beforeB, err := ses.GetUserDefinedVar("b")
		require.NoError(t, err)
		// Snapshot the complete metadata, including migration replayability.
		wantA, wantB := *beforeA, *beforeB

		_, err = scalarSQLRequest(t, ses, wire, COM_QUERY, []byte(
			"set @a = 99, @new = @a + 1, @b = cast('invalid_json' as json)"))
		require.Error(t, err)
		gotA, err := ses.GetUserDefinedVar("a")
		require.NoError(t, err)
		gotB, err := ses.GetUserDefinedVar("b")
		require.NoError(t, err)
		require.Equal(t, wantA, *gotA)
		require.Equal(t, wantB, *gotB)
		_, err = ses.GetUserDefinedVar("new")
		require.Error(t, err, "a failed SET must not create a new user variable")
		requireScalarText(t, scalarSQL(t, ses, wire, "select concat(@a, '/', @b)"), "7/4")

		// The next statement starts with the real state and can still succeed.
		scalarSQL(t, ses, wire, "set @new = @a + 1, @a = 5")
		requireScalarText(t, scalarSQL(t, ses, wire, "select concat(@a, '/', @new, '/', @b)"), "5/8/4")
	})

	t.Run("mixed_session_assignment_error", func(t *testing.T) {
		ses, wire := newScalarSQLTestSession(t, 34590)
		scalarSQL(t, ses, wire, "set @a = 8, session lock_wait_timeout = 17")
		_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte(
			"set @a = 10, session lock_wait_timeout = 18, @b = @a + 1, session lock_wait_timeout = 0"))
		require.Error(t, err)
		// The failed statement must not publish user variables. Preserve the
		// existing application order of successful system-variable assignments.
		requireScalarText(t, scalarSQL(t, ses, wire, "select @a = 8 and @@lock_wait_timeout = 18 and @b is null"), "1")

		scalarSQL(t, ses, wire, "set session lock_wait_timeout = 19, @b = @@lock_wait_timeout, @a = @b + 1")
		requireScalarText(t, scalarSQL(t, ses, wire, "select @a is null and @b = 19 and @@lock_wait_timeout = 19"), "1")
	})
}

func TestMultiAssignmentSetIssue34587Prepared(t *testing.T) {
	t.Run("sql_execute_rebind_and_error", func(t *testing.T) {
		ses, wire := newScalarSQLTestSession(t, 34591)
		scalarSQL(t, ses, wire, "set @a = 'old', @p = 10, @q = 5")
		scalarSQL(t, ses, wire, "prepare staged from 'set @a = ?, @b = @a + ?, @c = @b + 1'")
		scalarSQL(t, ses, wire, "execute staged using @p, @q")
		requireScalarText(t, scalarSQL(t, ses, wire, "select concat(@a, '/', @b, '/', @c)"), "10/15/16")
		scalarSQL(t, ses, wire, "set @p = 20, @q = 2")
		scalarSQL(t, ses, wire, "execute staged using @p, @q")
		requireScalarText(t, scalarSQL(t, ses, wire, "select concat(@a, '/', @b, '/', @c)"), "20/22/23")
		scalarSQL(t, ses, wire, "set @p = null")
		scalarSQL(t, ses, wire, "execute staged using @p, @q")
		requireScalarText(t, scalarSQL(t, ses, wire, "select @a is null and @b is null and @c is null"), "1")
		scalarSQL(t, ses, wire, "deallocate prepare staged")

		scalarSQL(t, ses, wire, "set @a = 10, @b = 15, @bad = 'invalid_json'")
		scalarSQL(t, ses, wire, "prepare staged from 'set @a = 99, @new = @a + 1, @b = cast(? as json)'")
		_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte("execute staged using @bad"))
		require.Error(t, err)
		requireScalarText(t, scalarSQL(t, ses, wire, "select @a = 10 and @b = 15 and @new is null"), "1")
		require.Nil(t, ses.GetProc().GetPrepareParams())
		scalarSQL(t, ses, wire, "deallocate prepare staged")
	})

	t.Run("mixed_prepared_assignment_still_rejected", func(t *testing.T) {
		ses, wire := newScalarSQLTestSession(t, 34593)
		scalarSQL(t, ses, wire, "set @a = 8, @p = 10, session lock_wait_timeout = 17")
		scalarSQL(t, ses, wire, "prepare staged from 'set @a = ?, session lock_wait_timeout = 18'")
		_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte("execute staged using @p"))
		require.ErrorContains(t, err, "prepared multi-assignment SET supports user variables only")
		requireScalarText(t, scalarSQL(t, ses, wire, "select @a = 8 and @@lock_wait_timeout = 17"), "1")
		scalarSQL(t, ses, wire, "deallocate prepare staged")
	})

	t.Run("binary_execute_reuses_statement", func(t *testing.T) {
		ses, wire := newScalarSQLTestSession(t, 34592)
		scalarSQL(t, ses, wire, "set @a = 'old'")
		packets, err := scalarSQLRequest(t, ses, wire, COM_STMT_PREPARE, []byte("set @a = ?, @b = @a + ?"))
		require.NoError(t, err)
		require.NotEmpty(t, packets)
		require.GreaterOrEqual(t, len(packets[0]), 5)
		stmtID := binary.LittleEndian.Uint32(packets[0][1:5])
		for _, values := range []struct {
			a, b uint32
			want string
		}{
			{10, 5, "10/15"},
			{25, 3, "25/28"},
		} {
			payload := binary.LittleEndian.AppendUint32(nil, stmtID)
			payload = append(payload, 0, 1, 0, 0, 0, 0, 1) // flags, iteration count, NULL bitmap, new types
			payload = append(payload, byte(defines.MYSQL_TYPE_LONG), 0, byte(defines.MYSQL_TYPE_LONG), 0)
			payload = binary.LittleEndian.AppendUint32(payload, values.a)
			payload = binary.LittleEndian.AppendUint32(payload, values.b)
			_, err = scalarSQLRequest(t, ses, wire, COM_STMT_EXECUTE, payload)
			require.NoError(t, err)
			require.Nil(t, ses.GetProc().GetPrepareParams())
			requireScalarText(t, scalarSQL(t, ses, wire, "select concat(@a, '/', @b)"), values.want)
		}
		_, err = scalarSQLRequest(t, ses, wire, COM_STMT_CLOSE, binary.LittleEndian.AppendUint32(nil, stmtID))
		require.NoError(t, err)
	})
}
