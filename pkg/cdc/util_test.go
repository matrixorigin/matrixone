// Copyright 2024 Matrix Origin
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

package cdc

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	mysqlparser "github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/changebatch"
	"github.com/matrixorigin/mysql"
)

// Keep the scalar conversion fixtures on the same reader as live batches.
func extractRowFromVector(ctx context.Context, vec *vector.Vector, i int, row []any, offset int) error {
	return changebatch.ReadRow(ctx, &batch.Batch{Vecs: []*vector.Vector{vec}}, offset, row[i:i+1], nil)
}

var (
	_ func(context.Context, client.TxnOperator, string) func()          = EnterRunSql
	_ func(context.Context, client.TxnOperator, string) (func(), error) = TryEnterRunSql
)

type legacyRunSQLTxnOperator struct {
	client.TxnOperator
	token      uint64
	exitTokens []uint64
}

func (op *legacyRunSQLTxnOperator) EnterRunSqlWithTokenAndSQL(context.CancelFunc, string) uint64 {
	return op.token
}

func (op *legacyRunSQLTxnOperator) ExitRunSqlWithToken(token uint64) {
	op.exitTokens = append(op.exitTokens, token)
}

func TestEnterRunSqlPreservesLegacyContract(t *testing.T) {
	op := &legacyRunSQLTxnOperator{token: 0}
	finish := EnterRunSql(nil, op, "select 1")
	require.NotNil(t, finish)
	finish()
	require.Equal(t, []uint64{0}, op.exitTokens)
}

func Test_aes(t *testing.T) {
	AesKey = "test-aes-key-not-use-it-in-cloud"
	defer func() { AesKey = "" }()

	data := "test ase"
	encData, err := AesCFBEncode([]byte(data))
	assert.NoError(t, err)
	decData, err := AesCFBDecode(context.Background(), encData)
	assert.NoError(t, err)
	assert.Equal(t, data, decData)
}

func Test_appendByte(t *testing.T) {
	type args struct {
		buf []byte
		d   byte
	}
	tests := []struct {
		name string
		args args
		want []byte
	}{
		{
			args: args{buf: []byte{}, d: 'a'},
			want: []byte{'a'},
		},
		{
			args: args{buf: []byte{'a'}, d: 'b'},
			want: []byte{'a', 'b'},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equalf(t, tt.want, appendByte(tt.args.buf, tt.args.d), "appendByte(%v, %v)", tt.args.buf, tt.args.d)
		})
	}
}

func Test_appendBytes(t *testing.T) {
	type args struct {
		buf  []byte
		data []byte
	}
	tests := []struct {
		name string
		args args
		want []byte
	}{
		{
			args: args{buf: []byte{}, data: []byte{}},
			want: []byte{},
		},
		{
			args: args{buf: []byte{}, data: []byte{'a', 'b', 'c'}},
			want: []byte{'a', 'b', 'c'},
		},
		{
			args: args{buf: []byte{'a', 'b'}, data: []byte{'c', 'd'}},
			want: []byte{'a', 'b', 'c', 'd'},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equalf(t, tt.want, appendBytes(tt.args.buf, tt.args.data), "appendBytes(%v, %v)", tt.args.buf, tt.args.data)
		})
	}
}

func Test_appendFloat64(t *testing.T) {
	type args struct {
		buf     []byte
		value   float64
		bitSize int
	}
	tests := []struct {
		name string
		args args
		want []byte
	}{
		{
			args: args{buf: []byte{}, value: 1.1, bitSize: 64},
			want: []byte("1.1"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equalf(t, tt.want, appendFloat64(tt.args.buf, tt.args.value, tt.args.bitSize), "appendFloat64(%v, %v, %v)", tt.args.buf, tt.args.value, tt.args.bitSize)
		})
	}
}

func Test_appendInt64(t *testing.T) {
	type args struct {
		buf   []byte
		value int64
	}
	tests := []struct {
		name string
		args args
		want []byte
	}{
		{
			args: args{buf: []byte{}, value: 1},
			want: []byte{'1'},
		},
		{
			args: args{buf: []byte{1}, value: math.MaxInt64},
			want: []byte{1, '9', '2', '2', '3', '3', '7', '2', '0', '3', '6', '8', '5', '4', '7', '7', '5', '8', '0', '7'},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equalf(t, tt.want, appendInt64(tt.args.buf, tt.args.value), "appendInt64(%v, %v)", tt.args.buf, tt.args.value)
		})
	}
}

func Test_appendString(t *testing.T) {
	type args struct {
		buf []byte
		s   string
	}
	tests := []struct {
		name string
		args args
		want []byte
	}{
		{
			args: args{buf: []byte{}, s: "test"},
			want: []byte{116, 101, 115, 116},
		},
		{
			args: args{buf: []byte{116, 101, 115, 116}, s: "test"},
			want: []byte{116, 101, 115, 116, 116, 101, 115, 116},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equalf(t, tt.want, appendString(tt.args.buf, tt.args.s), "appendString(%v, %v)", tt.args.buf, tt.args.s)
		})
	}
}

func Test_appendUint64(t *testing.T) {
	type args struct {
		buf   []byte
		value uint64
	}
	tests := []struct {
		name string
		args args
		want []byte
	}{
		{
			args: args{buf: []byte{}, value: 1},
			want: []byte("1"),
		},
		{
			args: args{buf: []byte{}, value: math.MaxUint64},
			want: []byte("18446744073709551615"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equalf(t, tt.want, appendUint64(tt.args.buf, tt.args.value), "appendUint64(%v, %v)", tt.args.buf, tt.args.value)
		})
	}
}

func TestCDCBitLiteralPreservesBytes(t *testing.T) {
	for _, tc := range []struct {
		width int32
		value uint64
		want  string
	}{
		{8, 39, "x'27'"},
		{8, 92, "x'5c'"},
		{16, 39, "x'0027'"},
		{64, 0xff005c27000000ff, "x'ff005c27000000ff'"},
	} {
		got, err := convertColIntoSql(context.Background(), tc.value, &types.Type{Oid: types.T_bit, Width: tc.width}, nil, false)
		assert.NoError(t, err)
		assert.Equal(t, tc.want, string(got))
	}
}

func Test_convertColIntoSql(t *testing.T) {
	bj, err := bytejson.ParseFromString("{\"a\": 1}")
	require.Nil(t, err)

	date, err := types.ParseDateCast("2023-02-03")
	require.Nil(t, err)

	rowid := types.BuildTestRowid(1234, 5678)
	blockid := types.BuildTestBlockid(1234, 5678)

	ts := types.BuildTS(1234, 5678)

	dt, err := types.ParseDatetime("2023-02-03 01:23:45", 0)
	require.Nil(t, err)
	tm, err := types.ParseTime("01:23:45", 0)
	require.Nil(t, err)
	tstamp, err := types.ParseTimestamp(time.UTC, "2023-02-03 01:23:45", 0)
	require.Nil(t, err)
	d64, err := types.ParseDecimal64("1.1", 10, 1)
	require.Nil(t, err)
	d128, err := types.ParseDecimal128("1.1", 20, 1)
	require.Nil(t, err)
	uid, err := types.ParseUuid("123e4567-e89b-12d3-a456-426614174000")
	require.Nil(t, err)

	type args struct {
		ctx     context.Context
		data    any
		typ     *types.Type
		sqlBuff []byte
	}
	tests := []struct {
		name    string
		args    args
		want    []byte
		wantErr assert.ErrorAssertionFunc
	}{
		{
			args:    args{ctx: context.Background(), data: nil, typ: &types.Type{Oid: types.T_int8}, sqlBuff: []byte{}},
			want:    []byte("NULL"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: bj, typ: &types.Type{Oid: types.T_json}, sqlBuff: []byte{}},
			want:    []byte("'{\"a\": 1}'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: false, typ: &types.Type{Oid: types.T_bool}, sqlBuff: []byte{}},
			want:    []byte("false"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: true, typ: &types.Type{Oid: types.T_bool}, sqlBuff: []byte{}},
			want:    []byte("true"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: uint64(1), typ: &types.Type{Oid: types.T_bit, Width: 5}, sqlBuff: []byte{}},
			want:    []byte("x'01'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: uint64(1), typ: &types.Type{Oid: types.T_bit, Width: 0}, sqlBuff: []byte{}},
			want:    []byte("x'01'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: uint64(0x5c), typ: &types.Type{Oid: types.T_bit, Width: 8}, sqlBuff: []byte{}},
			want:    []byte("x'5c'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: uint64(0x27), typ: &types.Type{Oid: types.T_bit, Width: 8}, sqlBuff: []byte{}},
			want:    []byte("x'27'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: uint64(0x5c6e), typ: &types.Type{Oid: types.T_bit, Width: 16}, sqlBuff: []byte{}},
			want:    []byte("x'5c6e'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: uint64(0), typ: &types.Type{Oid: types.T_bit, Width: 16}, sqlBuff: []byte{}},
			want:    []byte("x'0000'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: uint64(0x5c27000affffffff), typ: &types.Type{Oid: types.T_bit, Width: 64}, sqlBuff: []byte{}},
			want:    []byte("x'5c27000affffffff'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: int8(1), typ: &types.Type{Oid: types.T_int8}, sqlBuff: []byte{}},
			want:    []byte{'1'},
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: uint8(1), typ: &types.Type{Oid: types.T_uint8}, sqlBuff: []byte{}},
			want:    []byte{'1'},
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: int16(1), typ: &types.Type{Oid: types.T_int16}, sqlBuff: []byte{}},
			want:    []byte{'1'},
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: uint16(1), typ: &types.Type{Oid: types.T_uint16}, sqlBuff: []byte{}},
			want:    []byte{'1'},
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: int32(1), typ: &types.Type{Oid: types.T_int32}, sqlBuff: []byte{}},
			want:    []byte{'1'},
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: uint32(1), typ: &types.Type{Oid: types.T_uint32}, sqlBuff: []byte{}},
			want:    []byte{'1'},
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: int64(1), typ: &types.Type{Oid: types.T_int64}, sqlBuff: []byte{}},
			want:    []byte{'1'},
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: uint64(1), typ: &types.Type{Oid: types.T_uint64}, sqlBuff: []byte{}},
			want:    []byte{'1'},
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: float32(1.1), typ: &types.Type{Oid: types.T_float32}, sqlBuff: []byte{}},
			want:    []byte("1.1"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: 1.1, typ: &types.Type{Oid: types.T_float64}, sqlBuff: []byte{}},
			want:    []byte("1.1"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: []byte("test"), typ: &types.Type{Oid: types.T_char}, sqlBuff: []byte{}},
			want:    []byte("'test'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: []byte("test"), typ: &types.Type{Oid: types.T_varchar}, sqlBuff: []byte{}},
			want:    []byte("'test'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: []byte("test"), typ: &types.Type{Oid: types.T_blob}, sqlBuff: []byte{}},
			want:    []byte("x'74657374'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: []byte("test"), typ: &types.Type{Oid: types.T_text}, sqlBuff: []byte{}},
			want:    []byte("'test'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: []byte("test"), typ: &types.Type{Oid: types.T_binary}, sqlBuff: []byte{}},
			want:    []byte("x'74657374'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: []byte("test"), typ: &types.Type{Oid: types.T_varbinary}, sqlBuff: []byte{}},
			want:    []byte("x'74657374'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: []byte("test"), typ: &types.Type{Oid: types.T_datalink}, sqlBuff: []byte{}},
			want:    []byte("'test'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: []float32{1.1, 2.2, 3.3}, typ: &types.Type{Oid: types.T_array_float32}, sqlBuff: []byte{}},
			want:    []byte("'[1.1, 2.2, 3.3]'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: []float64{1.1, 2.2, 3.3}, typ: &types.Type{Oid: types.T_array_float64}, sqlBuff: []byte{}},
			want:    []byte("'[1.1, 2.2, 3.3]'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: date, typ: &types.Type{Oid: types.T_date}, sqlBuff: []byte{}},
			want:    []byte("'2023-02-03'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: dt, typ: &types.Type{Oid: types.T_datetime}, sqlBuff: []byte{}},
			want:    []byte("'2023-02-03 01:23:45'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: tm, typ: &types.Type{Oid: types.T_time}, sqlBuff: []byte{}},
			want:    []byte("'01:23:45'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: tstamp, typ: &types.Type{Oid: types.T_timestamp}, sqlBuff: []byte{}},
			want:    []byte("'2023-02-03 01:23:45'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: d64, typ: &types.Type{Oid: types.T_decimal64, Scale: 1}, sqlBuff: []byte{}},
			want:    []byte("'1.1'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: d128, typ: &types.Type{Oid: types.T_decimal128, Scale: 1}, sqlBuff: []byte{}},
			want:    []byte("'1.1'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: uid, typ: &types.Type{Oid: types.T_uuid}, sqlBuff: []byte{}},
			want:    []byte("'123e4567-e89b-12d3-a456-426614174000'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: rowid, typ: &types.Type{Oid: types.T_Rowid}, sqlBuff: []byte{}},
			want:    []byte("'d2040000-0000-0000-2e16-000000000000-0-0-5678'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: blockid, typ: &types.Type{Oid: types.T_Blockid}, sqlBuff: []byte{}},
			want:    []byte("'d2040000-0000-0000-2e16-000000000000-0-0'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: ts, typ: &types.Type{Oid: types.T_TS}, sqlBuff: []byte{}},
			want:    []byte("'1234-5678'"),
			wantErr: assert.NoError,
		},
		{
			args:    args{ctx: context.Background(), data: types.Enum(1), typ: &types.Type{Oid: types.T_enum}, sqlBuff: []byte{}},
			want:    []byte("1"), // the member ordinal; '1' would name a member labelled 1
			wantErr: assert.NoError,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := convertColIntoSql(tt.args.ctx, tt.args.data, tt.args.typ, tt.args.sqlBuff, false)
			if !tt.wantErr(t, err, fmt.Sprintf("convertColIntoSql(%v, %v, %v, %v)", tt.args.ctx, tt.args.data, tt.args.typ, tt.args.sqlBuff)) {
				return
			}
			assert.Equalf(t, tt.want, got, "convertColIntoSql(%v, %v, %v, %v)", tt.args.ctx, tt.args.data, tt.args.typ, tt.args.sqlBuff)
		})
	}
}

func Test_extractRowFromEveryVector(t *testing.T) {
	var err error
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)

	bat := batch.NewWithSize(3)
	bat.Vecs[0] = vector.NewConstNull(types.T_int32.ToType(), 3, mp)
	bat.Vecs[1] = testutil.MakeScalarInt64(1, 3, mp)
	bat.Vecs[2] = testutil.MakeInt32Vector([]int32{1, 2, 3}, nil, mp)

	row := make([]any, 3)
	defer bat.Clean(mp)
	err = changebatch.ReadRow(context.Background(), bat, 0, row, nil)
	require.NoError(t, err)
	assert.Equal(t, []any{nil, int64(1), int32(1)}, row)
}

func Test_extractRowFromVector(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)

	bj, err := bytejson.ParseFromString("{\"a\": 1}")
	require.Nil(t, err)

	date, err := types.ParseDateCast("2023-02-03")
	require.Nil(t, err)

	rowid := types.BuildTestRowid(1234, 5678)
	blockid := types.BuildTestBlockid(1234, 5678)

	ts := types.BuildTS(1234, 5678)

	timeVec := testutil.MakeTimeVector([]string{"2023-02-03 01:23:45"}, nil, mp)
	datetimeVec := testutil.MakeDatetimeVector([]string{"2023-02-03 01:23:45"}, nil, mp)
	timestampVec := testutil.MakeTimestampVector([]string{"2023-02-03 01:23:45"}, nil, mp)

	type args struct {
		ctx      context.Context
		vec      *vector.Vector
		i        int
		row      []any
		rowIndex int
	}
	tests := []struct {
		name    string
		args    args
		wantRow []any
		wantErr assert.ErrorAssertionFunc
	}{
		{
			args: args{
				ctx:      context.Background(),
				vec:      vector.NewConstNull(types.T_int32.ToType(), 3, mp),
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{nil},
			wantErr: assert.NoError,
		},
		{
			args: args{
				ctx:      context.Background(),
				vec:      testutil.MakeJsonVector([]string{"{\"a\": 1}"}, nil, mp),
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{bj},
			wantErr: assert.NoError,
		},
		{
			args: args{
				ctx:      context.Background(),
				vec:      testutil.MakeBoolVector([]bool{true}, nil, mp),
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{true},
			wantErr: assert.NoError,
		},
		{
			args: args{
				ctx:      context.Background(),
				vec:      testutil.MakeBitVector([]uint64{1}, nil, mp),
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{uint64(1)},
			wantErr: assert.NoError,
		},
		{
			args: args{
				ctx:      context.Background(),
				vec:      testutil.MakeInt8Vector([]int8{1, 2, 3}, nil, mp),
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{int8(1)},
			wantErr: assert.NoError,
		},
		{
			args: args{
				ctx:      context.Background(),
				vec:      testutil.MakeInt16Vector([]int16{1, 2, 3}, nil, mp),
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{int16(1)},
			wantErr: assert.NoError,
		},
		{
			args: args{
				ctx:      context.Background(),
				vec:      testutil.MakeInt32Vector([]int32{1, 2, 3}, nil, mp),
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{int32(1)},
			wantErr: assert.NoError,
		},
		{
			args: args{
				ctx:      context.Background(),
				vec:      testutil.MakeInt64Vector([]int64{1, 2, 3}, nil, mp),
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{int64(1)},
			wantErr: assert.NoError,
		},
		{
			args: args{
				ctx:      context.Background(),
				vec:      testutil.MakeUint8Vector([]uint8{1, 2, 3}, nil, mp),
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{uint8(1)},
			wantErr: assert.NoError,
		},
		{
			args: args{
				ctx:      context.Background(),
				vec:      testutil.MakeUint16Vector([]uint16{1, 2, 3}, nil, mp),
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{uint16(1)},
			wantErr: assert.NoError,
		},
		{
			args: args{
				ctx:      context.Background(),
				vec:      testutil.MakeUint32Vector([]uint32{1, 2, 3}, nil, mp),
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{uint32(1)},
			wantErr: assert.NoError,
		},
		{
			args: args{
				ctx:      context.Background(),
				vec:      testutil.MakeUint64Vector([]uint64{1, 2, 3}, nil, mp),
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{uint64(1)},
			wantErr: assert.NoError,
		},
		{
			args: args{
				ctx:      context.Background(),
				vec:      testutil.MakeFloat32Vector([]float32{1.1, 2.2, 3.3}, nil, mp),
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{float32(1.1)},
			wantErr: assert.NoError,
		},
		{
			args: args{
				ctx:      context.Background(),
				vec:      testutil.MakeFloat64Vector([]float64{1.1, 2.2, 3.3}, nil, mp),
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{1.1},
			wantErr: assert.NoError,
		},
		{
			args: args{
				ctx:      context.Background(),
				vec:      testutil.MakeVarcharVector([]string{"abc"}, nil, mp),
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{[]byte("abc")},
			wantErr: assert.NoError,
		},
		// TODO vector
		{
			args: args{
				ctx:      context.Background(),
				vec:      testutil.MakeDateVector([]string{"2023-02-03 01:23:45"}, nil, mp),
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{date},
			wantErr: assert.NoError,
		},
		{
			args: args{
				ctx:      context.Background(),
				vec:      timeVec,
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{vector.GetFixedAtNoTypeCheck[types.Time](timeVec, 0)},
			wantErr: assert.NoError,
		},
		{
			args: args{
				ctx:      context.Background(),
				vec:      datetimeVec,
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{vector.GetFixedAtNoTypeCheck[types.Datetime](datetimeVec, 0)},
			wantErr: assert.NoError,
		},
		{
			args: args{
				ctx:      context.Background(),
				vec:      timestampVec,
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{vector.GetFixedAtNoTypeCheck[types.Timestamp](timestampVec, 0)},
			wantErr: assert.NoError,
		},
		// TODO decimal
		{
			args: args{
				ctx:      context.Background(),
				vec:      testutil.MakeUUIDVector([]types.Uuid{types.Uuid([]byte("1234567890123456"))}, nil, mp),
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{types.Uuid([]byte("1234567890123456"))},
			wantErr: assert.NoError,
		},
		{
			args: args{
				ctx:      context.Background(),
				vec:      testutil.MakeRowIdVector([]types.Rowid{rowid}, nil, mp),
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{rowid},
			wantErr: assert.NoError,
		},
		{
			args: args{
				ctx:      context.Background(),
				vec:      testutil.MakeBlockIdVector([]types.Blockid{blockid}, nil, mp),
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{blockid},
			wantErr: assert.NoError,
		},
		{
			args: args{
				ctx:      context.Background(),
				vec:      testutil.MakeTSVector([]types.TS{ts}, nil, mp),
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{ts},
			wantErr: assert.NoError,
		},
		{
			args: args{
				ctx:      context.Background(),
				vec:      vector.NewVec(types.T_any.ToType(), mp),
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{},
			wantErr: assert.Error,
		},
		{
			args: args{
				ctx: context.Background(),
				vec: func() *vector.Vector {
					v := vector.NewVec(types.New(types.T_decimal256, 50, 2), mp)
					_ = vector.AppendFixed(v, types.Decimal256{B0_63: 12345}, false, mp)
					return v
				}(),
				i:        0,
				row:      make([]any, 1),
				rowIndex: 0,
			},
			wantRow: []any{types.Decimal256{B0_63: 12345}},
			wantErr: assert.NoError,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err = extractRowFromVector(tt.args.ctx, tt.args.vec, tt.args.i, tt.args.row, tt.args.rowIndex)
			tt.wantErr(t, err, fmt.Sprintf("extractRowFromVector(%v, %v, %v, %v, %v)", tt.args.ctx, tt.args.vec, tt.args.i, tt.args.row, tt.args.rowIndex))
			if err == nil {
				assert.Equal(t, tt.wantRow, tt.args.row)
			}
		})
	}
}

func Test_openDbConn(t *testing.T) {
	deadlineSeen := false
	stub := gostub.Stub(&tryConn, func(ctx context.Context, _ *mysql.Config) (*sql.DB, error) {
		deadline, ok := ctx.Deadline()
		remaining := time.Until(deadline)
		deadlineSeen = ok && remaining > 0 && remaining <= openDbConnAttemptTimeout
		return nil, nil
	})
	defer stub.Reset()

	conn, err := OpenDbConn(context.Background(), "user", "password", "host", 1234, CDCDefaultSendSqlTimeout)
	assert.Nil(t, err)
	assert.Nil(t, conn)
	assert.True(t, deadlineSeen)
}

func Test_openDbConnFailed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var attempts int
		failure := errors.New("connection failed")
		stub := gostub.Stub(&tryConn, func(_ context.Context, _ *mysql.Config) (*sql.DB, error) {
			attempts++
			return nil, failure
		})
		t.Cleanup(stub.Reset)

		conn, err := OpenDbConn(context.Background(), "user", "password", "host", 1234, CDCDefaultSendSqlTimeout)
		require.Error(t, err)
		require.ErrorIs(t, err, failure)
		require.True(t, IsRetryableConnectionError(err))
		require.Nil(t, conn)
		require.Equal(t, 3, attempts)
	})
}

func TestOpenDbConnConfigurationErrorIsNotRetryable(t *testing.T) {
	conn, err := OpenDbConn(context.Background(), "user", "password", "host", 1234, "invalid timeout")
	require.Error(t, err)
	require.False(t, IsRetryableConnectionError(err))
	require.Nil(t, conn)
}

func TestOpenDbConnClosesSuccessfulConnectionAfterConcurrentCancellation(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	mock.ExpectClose()

	ctx, cancel := context.WithCancel(context.Background())
	stub := gostub.Stub(&tryConn, func(_ context.Context, _ *mysql.Config) (*sql.DB, error) {
		cancel()
		return db, nil
	})
	defer stub.Reset()

	conn, err := OpenDbConn(ctx, "user", "password", "host", 1234, CDCDefaultSendSqlTimeout)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, conn)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestOpenDbConnCancellationStopsRetryBackoff(t *testing.T) {
	attempted := make(chan struct{})
	stub := gostub.Stub(&tryConn, func(_ context.Context, _ *mysql.Config) (*sql.DB, error) {
		close(attempted)
		return nil, errors.New("connect failed")
	})
	defer stub.Reset()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := OpenDbConn(ctx, "user", "password", "host", 1234, CDCDefaultSendSqlTimeout)
		done <- err
	}()
	<-attempted
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("connection retry did not observe caller cancellation")
	}
}

func Test_makeMysqlConfig(t *testing.T) {
	cfg, err := makeMysqlConfig("account:user:role", "p@ss", "127.0.0.1", 6001, CDCDefaultSendSqlTimeout)
	require.NoError(t, err)
	assert.Equal(t, "account:user:role", cfg.User)
	assert.Equal(t, "p@ss", cfg.Passwd)
	assert.Equal(t, "tcp", cfg.Net)
	assert.Equal(t, "127.0.0.1:6001", cfg.Addr)
	assert.Equal(t, 10*time.Minute, cfg.Timeout)
	assert.Equal(t, 10*time.Minute, cfg.ReadTimeout)
	assert.Equal(t, 10*time.Minute, cfg.WriteTimeout)
	assert.True(t, cfg.MultiStatements)
	assert.True(t, cfg.AllowNativePasswords)
	// Every physical sink session must establish the literal dialect assumed
	// by convertColIntoSql and the UTC zone extractRowFromEveryVector renders
	// timestamps in. The driver applies both Params on every physical
	// connection after the handshake - so pooled or reconnected sessions
	// included - and a zone-free UTC literal then parses as the same instant
	// whatever the server or account default time zone is.
	assert.Equal(t, map[string]string{
		"sql_mode":  sinkSessionSQLModeExpr,
		"time_zone": "'+00:00'",
	}, cfg.Params)
}

// convertColIntoSql emits backslash-escaped text literals. They round-trip
// only in the session dialect makeMysqlConfig establishes; under
// NO_BACKSLASH_ESCAPES the same SQL is rejected or decodes to other bytes.
func TestConvertColIntoSqlLiteralRequiresBackslashEscapes(t *testing.T) {
	ctx := context.Background()
	text := types.T_varchar.ToType()
	jsonType := types.T_json.ToType()

	parseLiteral := func(sqlMode, sql string) (string, error) {
		stmt, err := mysqlparser.ParseOneWithSQLMode(ctx, sql, 1, sqlMode)
		if err != nil {
			return "", err
		}
		sel, ok := stmt.(*tree.Select)
		require.True(t, ok)
		clause, ok := sel.Select.(*tree.SelectClause)
		require.True(t, ok)
		require.Len(t, clause.Exprs, 1)
		val, ok := clause.Exprs[0].Expr.(*tree.NumVal)
		require.True(t, ok)
		return val.String(), nil
	}

	type literalCase struct {
		name  string
		data  any
		typ   *types.Type
		value string
	}
	texts := []string{`back\slash`, `a'b`, `path\to\dir 'q' 中文`, `\'`, `trailing\`}
	cases := make([]literalCase, 0, len(texts)+1)
	for _, v := range texts {
		cases = append(cases, literalCase{name: "text " + v, data: []byte(v), typ: &text, value: v})
	}
	bj, err := types.ParseStringToByteJson(`{"k": "x\"y\\z'w"}`)
	require.NoError(t, err)
	cases = append(cases, literalCase{name: "json", data: bj, typ: &jsonType, value: bj.String()})

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf, err := convertColIntoSql(ctx, tc.data, tc.typ, []byte("SELECT "), false)
			require.NoError(t, err)

			got, err := parseLiteral("", string(buf))
			require.NoError(t, err)
			require.Equal(t, tc.value, got)

			got, err = parseLiteral("NO_BACKSLASH_ESCAPES", string(buf))
			require.True(t, err != nil || got != tc.value,
				"literal unexpectedly round-trips under NO_BACKSLASH_ESCAPES: %s", buf)
		})
	}
}

func TestConvertColIntoSqlBitLiteralIndependentOfSQLMode(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name  string
		value uint64
		width int32
		want  string
	}{
		{name: "bit8_backslash", value: 0x5c, width: 8, want: "0x5c"},
		{name: "bit8_quote", value: 0x27, width: 8, want: "0x27"},
		{name: "bit16_backslash_n", value: 0x5c6e, width: 16, want: "0x5c6e"},
		{name: "bit16_zero", value: 0x0000, width: 16, want: "0x0000"},
		{name: "bit64_mixed", value: 0x5c27000affffffff, width: 64, want: "0x5c27000affffffff"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			typ := types.Type{Oid: types.T_bit, Width: tc.width}
			buf, err := convertColIntoSql(ctx, tc.value, &typ, []byte("SELECT "), false)
			require.NoError(t, err)

			for _, mode := range []string{"", "NO_BACKSLASH_ESCAPES"} {
				stmt, parseErr := mysqlparser.ParseOneWithSQLMode(ctx, string(buf), 1, mode)
				require.NoError(t, parseErr, "sql_mode=%q sql=%s", mode, buf)
				sel, ok := stmt.(*tree.Select)
				require.True(t, ok)
				clause, ok := sel.Select.(*tree.SelectClause)
				require.True(t, ok)
				require.Len(t, clause.Exprs, 1)
				val, ok := clause.Exprs[0].Expr.(*tree.NumVal)
				require.True(t, ok)
				require.Equal(t, tree.P_hexnum, val.ValType)
				require.Equal(t, tc.want, val.String())
			}
		})
	}
}

func Test_tryConn(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	assert.NoError(t, err)
	mock.ExpectPing()
	mock.ExpectClose()

	stub := gostub.Stub(&openDbWithConnector, func(_ driver.Connector) *sql.DB {
		return db
	})
	defer stub.Reset()

	cfg, err := makeMysqlConfig("user", "password", "host", 1234, CDCDefaultSendSqlTimeout)
	require.NoError(t, err)
	got, err := tryConn(context.Background(), cfg)
	assert.NoError(t, err)
	assert.Equal(t, db, got)
	require.NoError(t, got.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestTryConnClosesDatabaseAfterPingFailure(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	require.NoError(t, err)
	pingErr := errors.New("ping failed")
	mock.ExpectPing().WillReturnError(pingErr)
	mock.ExpectClose()

	stub := gostub.Stub(&openDbWithConnector, func(_ driver.Connector) *sql.DB {
		return db
	})
	defer stub.Reset()

	cfg, err := makeMysqlConfig("user", "password", "host", 1234, CDCDefaultSendSqlTimeout)
	require.NoError(t, err)
	got, err := tryConn(context.Background(), cfg)
	require.ErrorIs(t, err, pingErr)
	require.Nil(t, got)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestGetTxnOp(t *testing.T) {
	type args struct {
		ctx         context.Context
		cnEngine    engine.Engine
		cnTxnClient client.TxnClient
		info        string
	}
	tests := []struct {
		name    string
		args    args
		want    client.TxnOperator
		wantErr assert.ErrorAssertionFunc
	}{
		// TODO: Add test cases.
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := GetTxnOp(tt.args.ctx, tt.args.cnEngine, tt.args.cnTxnClient, tt.args.info)
			if !tt.wantErr(t, err, fmt.Sprintf("GetTxnOp(%v, %v, %v, %v)", tt.args.ctx, tt.args.cnEngine, tt.args.cnTxnClient, tt.args.info)) {
				return
			}
			assert.Equalf(t, tt.want, got, "GetTxnOp(%v, %v, %v, %v)", tt.args.ctx, tt.args.cnEngine, tt.args.cnTxnClient, tt.args.info)
		})
	}
}

func TestFinishTxnOp(t *testing.T) {
	type args struct {
		ctx      context.Context
		inputErr error
		txnOp    client.TxnOperator
		cnEngine engine.Engine
	}
	tests := []struct {
		name string
		args args
	}{
		// TODO: Add test cases.
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			FinishTxnOp(tt.args.ctx, tt.args.inputErr, tt.args.txnOp, tt.args.cnEngine)
		})
	}
}

func TestGetTableDef(t *testing.T) {
	type args struct {
		ctx      context.Context
		txnOp    client.TxnOperator
		cnEngine engine.Engine
		tblId    uint64
	}
	tests := []struct {
		name    string
		args    args
		want    *plan.TableDef
		wantErr assert.ErrorAssertionFunc
	}{
		// TODO: Add test cases.
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := GetTableDef(tt.args.ctx, tt.args.txnOp, tt.args.cnEngine, tt.args.tblId)
			if !tt.wantErr(t, err, fmt.Sprintf("GetTableDef(%v, %v, %v, %v)", tt.args.ctx, tt.args.txnOp, tt.args.cnEngine, tt.args.tblId)) {
				return
			}
			assert.Equalf(t, tt.want, got, "GetTableDef(%v, %v, %v, %v)", tt.args.ctx, tt.args.txnOp, tt.args.cnEngine, tt.args.tblId)
		})
	}
}

func TestGetInitDataKeySql(t *testing.T) {
	{
		stub := gostub.Stub(&cryptoRandRead, func([]byte) (int, error) {
			return 0, moerr.NewInternalErrorNoCtx("")
		})
		_, err := GetInitDataKeySql("01234567890123456789012345678901")
		assert.Error(t, err)
		stub.Reset()
	}
	{
		stub := gostub.Stub(&encrypt, func(data []byte, aesKey []byte) (string, error) {
			return "encrypted", nil
		})
		s, err := GetInitDataKeySql("01234567890123456789012345678901")
		assert.NoError(t, err)
		assert.Equal(t, "replace into mo_catalog.mo_data_key (account_id, key_id, encrypted_key) values (0, '4e3da275-5003-4ca0-8667-5d3cdbecdd35', 'encrypted')", s)
		stub.Reset()
	}
}

func TestAesCFBEncodeWithKey_EmptyKey(t *testing.T) {
	_, err := aesCFBEncodeWithKey([]byte("01234567890123456789012345678901"), []byte{})
	assert.Error(t, err)
}

func TestAesCFBDecodeWithKey_EmptyKey(t *testing.T) {
	_, err := AesCFBDecodeWithKey(context.Background(), "01234567890123456789012345678901", []byte{})
	assert.Error(t, err)
}

func Test_compUriInfo(t *testing.T) {
	ret, _ := compositedUriInfo("", "prefix")
	assert.False(t, ret)

	ret, _ = compositedUriInfo("prefix", "prefix")
	assert.False(t, ret)

	ret, _ = compositedUriInfo("prefixroot@3", "prefix")
	assert.False(t, ret)

	ret, _ = compositedUriInfo("prefixroot:111@3", "prefix")
	assert.False(t, ret)

	ret, _ = compositedUriInfo("prefixroot:111@3:65536", "prefix")
	assert.False(t, ret)

	ret, _ = compositedUriInfo("prefixroot:111@3:4", "prefix")
	assert.True(t, ret)

	ret, info := compositedUriInfo("prefixaccount:user:role:p@ss@127.0.0.1:6001", "prefix")
	assert.True(t, ret)
	assert.Equal(t, "account:user:role", info.User)
	assert.Equal(t, "p@ss", info.Password)
	assert.Equal(t, "127.0.0.1", info.Ip)
	assert.Equal(t, 6001, info.Port)

	ret, info = compositedUriInfo("prefixaccount%3Auser%3Arole:p%40ss@127.0.0.1:6001", "prefix")
	assert.True(t, ret)
	assert.Equal(t, "account:user:role", info.User)
	assert.Equal(t, "p@ss", info.Password)

	ret, info = compositedUriInfo("prefixaccount%3Auser%3Arole:p%2540ss@127.0.0.1:6001", "prefix")
	assert.True(t, ret)
	assert.Equal(t, "account:user:role", info.User)
	assert.Equal(t, "p%40ss", info.Password)

	ret, _ = compositedUriInfo("prefixaccount%zzuser:111@127.0.0.1:6001", "prefix")
	assert.False(t, ret)

	ret, _ = compositedUriInfo("prefixaccount:user:role:@127.0.0.1:6001", "prefix")
	assert.False(t, ret)
}

func Test_uriHasPrefix(t *testing.T) {
	assert.False(t, uriHasPrefix("ab", "abc"))
}

func Test_extractUriInfo(t *testing.T) {
	_, _, err := ExtractUriInfo(context.Background(), "abc", "t")
	assert.Error(t, err)
}

func TestParseFrequencyToDuration(t *testing.T) {
	for _, freq := range []string{"100ms", "200ms", "1m"} {
		want, err := time.ParseDuration(freq)
		require.NoError(t, err)
		require.Equal(t, want, ParseFrequencyToDuration(freq))
	}
	if got := ParseFrequencyToDuration("1h"); got != 1*time.Hour {
		t.Errorf("1h: got %v, want %v", got, 1*time.Hour)
	}
	if got := ParseFrequencyToDuration("30m"); got != 30*time.Minute {
		t.Errorf("30m: got %v, want %v", got, 30*time.Minute)
	}
}

// CDC enumerated only vecf32/vecf64 in BOTH halves of the pipeline, so a table
// with a bf16/f16/int8/uint8 vector column failed permanently on its first row:
// extractRowFromVector errored, and even past that convertColIntoSql errored
// again. Test the pair together — fixing one alone still leaves CDC broken.
func Test_narrowVectorCdcRoundTrip(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)
	ctx := context.Background()

	cases := []struct {
		name    string
		typ     types.Type
		payload []byte
		wantSQL string
	}{
		{"bf16", types.New(types.T_array_bf16, 3, 0),
			types.ArrayToBytes[types.BF16](types.Float32ToBF16Slice([]float32{1, 2, 3})), "'[1, 2, 3]'"},
		{"f16", types.New(types.T_array_float16, 3, 0),
			types.ArrayToBytes[types.Float16](types.Float32ToFloat16Slice([]float32{1, 2, 3})), "'[1, 2, 3]'"},
		{"int8", types.New(types.T_array_int8, 3, 0),
			types.ArrayToBytes[int8]([]int8{-1, 0, 7}), "'[-1, 0, 7]'"},
		{"uint8", types.New(types.T_array_uint8, 3, 0),
			types.ArrayToBytes[uint8]([]uint8{1, 128, 255}), "'[1, 128, 255]'"},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			vec := vector.NewVec(c.typ, mp)
			require.NoError(t, vector.AppendBytes(vec, c.payload, false, mp))
			defer vec.Free(mp)

			// half 1: extraction must not error and must yield a typed slice
			row := make([]any, 1)
			require.NoError(t, extractRowFromVector(ctx, vec, 0, row, 0))
			require.NotNil(t, row[0], "extractRowFromVector produced no value")

			// half 2: that same value must serialize to a quoted vector literal
			buf, err := convertColIntoSql(ctx, row[0], &c.typ, []byte{}, false)
			require.NoError(t, err)
			require.Equal(t, c.wantSQL, string(buf))
		})
	}
}

func TestCDCFloatLiteralPreservesNegativeZeroDomain(t *testing.T) {
	negativeZero := math.Copysign(0, -1)
	for _, tc := range []struct {
		name  string
		oid   types.T
		value any
		want  string
	}{
		{"float-negative-zero", types.T_float32, float32(negativeZero), "-0e0"},
		{"double-negative-zero", types.T_float64, negativeZero, "-0e0"},
		{"float-positive-zero", types.T_float32, float32(0), "0"},
		{"double-nonzero", types.T_float64, -1.25, "-1.25"},
		{"null", types.T_float64, nil, "NULL"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			typ := tc.oid.ToType()
			got, err := convertColIntoSql(t.Context(), tc.value, &typ, []byte("VALUES("), false)
			require.NoError(t, err)
			require.Equal(t, "VALUES("+tc.want, string(got))
		})
	}
}
