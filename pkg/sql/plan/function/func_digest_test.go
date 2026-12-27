// Copyright 2026 Matrix Origin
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

package function

import (
	"context"
	"strconv"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestStatementDigestFunctions(t *testing.T) {
	proc := testutil.NewProc(t)
	mp := proc.Mp()
	proc.SetResolveVariableFunc(func(name string, isSystemVar, isGlobal bool) (any, error) {
		switch name {
		case "sql_mode":
			return "", nil
		case "max_digest_length":
			return int64(1024), nil
		}
		return nil, nil
	})

	t.Run("bind and execute by encoded ID", func(t *testing.T) {
		arg := types.T_varchar.ToType()
		bound, err := GetFunctionByName(t.Context(), "statement_digest_text", []types.Type{arg})
		require.NoError(t, err)
		// Bound expressions carry the numeric ID and overload ordinal.
		id := EncodeOverloadID(665, 0)
		require.Equal(t, id, bound.GetEncodedOverloadID())

		inVec, err := vector.NewConstBytes(arg, []byte("SELECT a FROM t WHERE b = 42"), 1, mp)
		require.NoError(t, err)
		defer inVec.Free(mp)

		out, err := RunFunctionDirectly(proc, id, []*vector.Vector{inVec}, 1)
		require.NoError(t, err)
		defer out.Free(mp)
		require.Equal(t, types.T_text, out.GetType().Oid)
		require.Equal(t, "SELECT `a` FROM `t` WHERE `b` = ?", out.GetStringAt(0))
	})

	t.Run("const valid input multi-row batch", func(t *testing.T) {
		inVec, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("SELECT a FROM t WHERE b = 42"), 3, mp)
		require.NoError(t, err)
		defer inVec.Free(mp)

		wrapper := vector.NewFunctionResultWrapper(types.T_text.ToType(), mp)
		defer wrapper.Free()
		require.NoError(t, wrapper.PreExtendAndReset(3))
		require.NoError(t, StatementDigestText([]*vector.Vector{inVec}, wrapper, proc, 3))
		resVec := wrapper.GetResultVector()
		for i := 0; i < 3; i++ {
			require.Equal(t, "SELECT `a` FROM `t` WHERE `b` = ?", resVec.GetStringAt(i))
		}
	})

	t.Run("batch column with null", func(t *testing.T) {
		inVec := vector.NewVec(types.T_varchar.ToType(), mp)
		defer inVec.Free(mp)
		require.NoError(t, vector.AppendBytes(inVec, []byte("SELECT 1"), false, mp))
		require.NoError(t, vector.AppendBytes(inVec, nil, true, mp))
		require.NoError(t, vector.AppendBytes(inVec, []byte("SELECT 2"), false, mp))

		wrapper := vector.NewFunctionResultWrapper(types.T_text.ToType(), mp)
		defer wrapper.Free()
		require.NoError(t, wrapper.PreExtendAndReset(3))
		require.NoError(t, StatementDigestText([]*vector.Vector{inVec}, wrapper, proc, 3))
		textVec := wrapper.GetResultVector()
		require.Equal(t, "SELECT ?", textVec.GetStringAt(0))
		require.True(t, textVec.IsNull(1))
		require.Equal(t, "SELECT ?", textVec.GetStringAt(2))
	})

	t.Run("max_digest_length zero returns null", func(t *testing.T) {
		zeroProc := testutil.NewProc(t)
		zeroProc.SetResolveVariableFunc(func(name string, isSystemVar, isGlobal bool) (any, error) {
			if name == "max_digest_length" {
				return int64(0), nil
			}
			return "", nil
		})
		inVec, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("SELECT 1"), 1, mp)
		require.NoError(t, err)
		defer inVec.Free(mp)

		wrapper := vector.NewFunctionResultWrapper(types.T_text.ToType(), zeroProc.Mp())
		defer wrapper.Free()
		require.NoError(t, wrapper.PreExtendAndReset(1))
		require.NoError(t, StatementDigestText([]*vector.Vector{inVec}, wrapper, zeroProc, 1))
		require.True(t, wrapper.GetResultVector().IsNull(0))
	})

	t.Run("invalid sql error codes", func(t *testing.T) {
		constBad, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("SELECT FROM"), 1, mp)
		require.NoError(t, err)
		defer constBad.Free(mp)

		wrapper := vector.NewFunctionResultWrapper(types.T_text.ToType(), mp)
		defer wrapper.Free()
		require.NoError(t, wrapper.PreExtendAndReset(1))
		err = StatementDigestText([]*vector.Vector{constBad}, wrapper, proc, 1)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrParseErrorInDigestFn))

		colBad := vector.NewVec(types.T_varchar.ToType(), mp)
		defer colBad.Free(mp)
		require.NoError(t, vector.AppendBytes(colBad, []byte("SELECT FROM"), false, mp))
		wrapper2 := vector.NewFunctionResultWrapper(types.T_text.ToType(), mp)
		defer wrapper2.Free()
		require.NoError(t, wrapper2.PreExtendAndReset(1))
		err = StatementDigestText([]*vector.Vector{colBad}, wrapper2, proc, 1)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrUndisclosedParseErrorInDigestFn))

		// Undisclosed overloads must return 3677 even when the runtime vector is const
		// (for example user variables or folded non-literal expressions).
		require.NoError(t, wrapper.PreExtendAndReset(1))
		err = StatementDigestTextUndisclosed([]*vector.Vector{constBad}, wrapper, proc, 1)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrUndisclosedParseErrorInDigestFn))

		require.False(t, IsStatementDigestUndisclosedOverload(0))
		require.True(t, IsStatementDigestUndisclosedOverload(3))
		require.Equal(t, int32(4), StatementDigestUndisclosedOverload(1))
		require.Equal(t, int32(4), StatementDigestUndisclosedOverload(4))
	})

	t.Run("json input vector decoded before parsing", func(t *testing.T) {
		bj, err := types.ParseStringToByteJson(`{"k":1}`)
		require.NoError(t, err)
		bjBytes, err := bj.Marshal()
		require.NoError(t, err)

		constJSON, err := vector.NewConstBytes(types.T_json.ToType(), bjBytes, 1, mp)
		require.NoError(t, err)
		defer constJSON.Free(mp)

		wrapper := vector.NewFunctionResultWrapper(types.T_text.ToType(), mp)
		defer wrapper.Free()
		require.NoError(t, wrapper.PreExtendAndReset(1))
		err = StatementDigestText([]*vector.Vector{constJSON}, wrapper, proc, 1)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrParseErrorInDigestFn))
		require.Contains(t, err.Error(), `{"k": 1}`)

		inVec := vector.NewVec(types.T_json.ToType(), mp)
		defer inVec.Free(mp)
		require.NoError(t, vector.AppendBytes(inVec, bjBytes, false, mp))
		wrapper2 := vector.NewFunctionResultWrapper(types.T_text.ToType(), mp)
		defer wrapper2.Free()
		require.NoError(t, wrapper2.PreExtendAndReset(1))
		err = StatementDigestText([]*vector.Vector{inVec}, wrapper2, proc, 1)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrUndisclosedParseErrorInDigestFn))
	})

	t.Run("function registration across string types", func(t *testing.T) {
		for _, typ := range []types.Type{
			types.T_varchar.ToType(),
			types.T_char.ToType(),
			types.T_text.ToType(),
			types.T_blob.ToType(),
			types.T_json.ToType(),
		} {
			fn2, err := GetFunctionByName(context.Background(), "statement_digest_text", []types.Type{typ})
			require.NoError(t, err, typ.String())
			require.Equal(t, types.T_text, fn2.GetReturnType().Oid)
		}
	})
}

func TestResolveDigestSettingsFallback(t *testing.T) {
	sqlMode, maxLen := resolveDigestSettings(nil)
	require.Equal(t, "", sqlMode)
	require.Equal(t, defaultMaxDigestLength, maxLen)

	p := &process.Process{}
	sqlMode, maxLen = resolveDigestSettings(p)
	require.Equal(t, "", sqlMode)
	require.Equal(t, defaultMaxDigestLength, maxLen)

	proc := testutil.NewProc(t)
	for _, tc := range []struct {
		name string
		val  any
		want int
	}{
		{"uint64", uint64(512), 512},
		{"int32", int32(256), 256},
		{"uint32", uint32(128), 128},
		{"int", int(64), 64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc.SetResolveVariableFunc(func(name string, isSystemVar, isGlobal bool) (any, error) {
				if name == "sql_mode" {
					return "ANSI_QUOTES", nil
				}
				if name == "max_digest_length" {
					if !isGlobal {
						return nil, moerr.NewInternalErrorNoCtx("scope mismatch")
					}
					return tc.val, nil
				}
				return nil, nil
			})
			mode, got := resolveDigestSettings(proc)
			require.Equal(t, "ANSI_QUOTES", mode)
			require.Equal(t, tc.want, got)
		})
	}

	t.Run("remote CN fallback to SessionInfo.SqlMode when ResolveVariableFunc is nil", func(t *testing.T) {
		remoteProc := testutil.NewProc(t)
		remoteProc.SetResolveVariableFunc(nil)
		remoteProc.GetSessionInfo().SqlMode = "ANSI_QUOTES"

		mode, maxLen := resolveDigestSettings(remoteProc)
		require.Equal(t, "ANSI_QUOTES", mode)
		require.Equal(t, defaultMaxDigestLength, maxLen)

		inVec, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte(`SELECT "ColA" FROM "TblB"`), 1, remoteProc.Mp())
		require.NoError(t, err)
		defer inVec.Free(remoteProc.Mp())

		wrapper := vector.NewFunctionResultWrapper(types.T_text.ToType(), remoteProc.Mp())
		defer wrapper.Free()
		require.NoError(t, wrapper.PreExtendAndReset(1))
		require.NoError(t, StatementDigestText([]*vector.Vector{inVec}, wrapper, remoteProc, 1))
		require.Equal(t, "SELECT `ColA` FROM `TblB`", wrapper.GetResultVector().GetStringAt(0))

		remoteProc.GetSessionInfo().SqlMode = process.EmptySqlModeSentinel
		mode, _ = resolveDigestSettings(remoteProc)
		require.Equal(t, "", mode)
	})

	t.Run("non-frontend empty resolver preserves SessionInfo.SqlMode", func(t *testing.T) {
		bgProc := testutil.NewProc(t)
		bgProc.Base.IsFrontend = false
		bgProc.GetSessionInfo().SqlMode = "ANSI_QUOTES"
		bgProc.SetResolveVariableFunc(func(name string, isSystemVar, isGlobal bool) (any, error) {
			if name == "sql_mode" {
				return "", nil
			}
			return nil, nil
		})
		mode, _ := resolveDigestSettings(bgProc)
		require.Equal(t, "ANSI_QUOTES", mode)

		bgProc.GetSessionInfo().SqlMode = process.EmptySqlModeSentinel
		mode, _ = resolveDigestSettings(bgProc)
		require.Equal(t, "", mode)
	})

	t.Run("literal provenance context helper", func(t *testing.T) {
		require.False(t, IsStatementDigestLiteralArg(nil))
		require.False(t, IsStatementDigestLiteralArg(context.Background()))
		require.True(t, IsStatementDigestLiteralArg(WithStatementDigestLiteralArg(nil, true)))
		require.False(t, IsStatementDigestLiteralArg(WithStatementDigestLiteralArg(context.Background(), false)))
	})
}

func TestStatementDigestHash(t *testing.T) {
	// Independent SHA-256 vectors for the normalized bytes "SELECT ?", "SELECT ...",
	// "..." and "SELECT `x`". In particular, the ellipsis is part of the hash.
	const value = "66cbb3a40d4bbd150b75825ad291a6545399f3098fc1079e4d8b5bb061a6a481"
	for _, tc := range []struct {
		sql, mode string
		limit     int
		want      string
	}{
		{"SELECT 1", "", 8, value},
		{"select /* comment */ -42;", "", 1024, value},
		{"SELECT 1", "", 7, "3e73e60b43785c8715710b8faa8d2884e2274f9878cec4f4ec68150457731820"},
		{"SELECT 1", "", 1, "ab5df625bc76dbd4e163bed2dd888df828f90159bb93556525c31821b6541d46"},
		{"SELECT 1", "", 0, ""},
		{`SELECT "x"`, "", 1024, value},
		{`SELECT "x"`, "ANSI_QUOTES", 1024, "3e9abff3ecbf7177543d7dfdd45f6f35f64c3c1bd114cacb41734f5b9491b2c8"},
	} {
		got, null, err := computeStatementDigest(t.Context(), tc.sql, tc.mode, tc.limit)
		require.NoError(t, err, tc)
		require.Equal(t, tc.want == "", null, tc)
		require.Equal(t, tc.want, got, tc)
	}
	for _, sql := range []string{"", "SELECT FROM", "SELECT 1; SELECT 2", "SELECT ?"} {
		// Even a disabled or very short digest must validate the full statement.
		for _, limit := range []int{0, 1, 1024} {
			got, _, err := computeStatementDigest(t.Context(), sql, "", limit)
			require.Error(t, err, sql)
			require.Empty(t, got)
		}
	}
}

func TestStatementDigestHashOverloads(t *testing.T) {
	proc := testutil.NewProc(t)
	mp := proc.Mp()
	for i, oid := range []types.T{types.T_varchar, types.T_text, types.T_blob} {
		t.Run(oid.String(), func(t *testing.T) {
			arg := oid.ToType()
			fn, err := GetFunctionByName(t.Context(), "statement_digest", []types.Type{arg})
			require.NoError(t, err)
			require.Equal(t, EncodeOverloadID(666, int32(i)), fn.GetEncodedOverloadID())
			require.Equal(t, types.T_varchar, fn.GetReturnType().Oid)
			require.Equal(t, int32(64), fn.GetReturnType().Width)
			input, err := vector.NewConstBytes(arg, []byte("SELECT 1"), 2, mp)
			require.NoError(t, err)
			defer input.Free(mp)
			invalid, err := vector.NewConstBytes(arg, []byte("SELECT FROM private_table"), 1, mp)
			require.NoError(t, err)
			defer invalid.Free(mp)
			for _, ordinal := range []int32{int32(i), int32(i + 3)} {
				t.Run(strconv.Itoa(int(ordinal)), func(t *testing.T) {
					id := EncodeOverloadID(666, ordinal)
					out, err := RunFunctionDirectly(proc, id, []*vector.Vector{input}, 2)
					require.NoError(t, err)
					defer out.Free(mp)
					require.Equal(t, int32(64), out.GetType().Width)
					for row := 0; row < 2; row++ {
						require.Equal(t, "66cbb3a40d4bbd150b75825ad291a6545399f3098fc1079e4d8b5bb061a6a481", out.GetStringAt(row))
					}
					_, err = RunFunctionDirectly(proc, id, []*vector.Vector{invalid}, 1)
					require.Error(t, err)
					if ordinal < 3 {
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrParseErrorInDigestFn))
					} else {
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrUndisclosedParseErrorInDigestFn))
						require.NotContains(t, err.Error(), "private_table")
					}
				})
			}
		})
	}
}

func TestStatementDigestHashJSON(t *testing.T) {
	proc := testutil.NewProc(t)
	arg := types.T_json.ToType()
	fn, err := GetFunctionByName(t.Context(), "statement_digest", []types.Type{arg})
	require.NoError(t, err)
	obj, err := types.ParseStringToByteJson(`{"k":1}`)
	require.NoError(t, err)
	raw, err := obj.Marshal()
	require.NoError(t, err)
	input, err := vector.NewConstBytes(arg, raw, 1, proc.Mp())
	require.NoError(t, err)
	defer input.Free(proc.Mp())
	_, err = RunFunctionDirectly(proc, fn.GetEncodedOverloadID(), []*vector.Vector{input}, 1)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrParseErrorInDigestFn))
	require.Contains(t, err.Error(), `{"k": 1}`)
}
