// Copyright 2025 Matrix Origin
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

package frontend

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/stage"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestDataBranchColumnClassification(t *testing.T) {
	require.True(t, catalog.IsUserVisibleColumn(&plan.ColDef{Name: "tenant"}))
	require.True(t, isDataBranchWritableColumn(&plan.ColDef{Name: "tenant"}))
	require.True(t, catalog.IsUserVisibleColumn(&plan.ColDef{
		Name: "stored_total", GeneratedCol: &plan.GeneratedCol{IsStored: true},
	}))
	require.False(t, isDataBranchWritableColumn(&plan.ColDef{
		Name: "stored_total", GeneratedCol: &plan.GeneratedCol{IsStored: true},
	}))
	require.True(t, catalog.IsUserVisibleColumn(&plan.ColDef{
		Name: "virtual_total", GeneratedCol: &plan.GeneratedCol{IsStored: false},
	}))
	require.False(t, isDataBranchWritableColumn(&plan.ColDef{
		Name: "virtual_total", GeneratedCol: &plan.GeneratedCol{IsStored: false},
	}))
	require.False(t, catalog.IsUserVisibleColumn(&plan.ColDef{Name: catalog.FakePrimaryKeyColName, Hidden: true}))
	require.False(t, catalog.IsUserVisibleColumn(&plan.ColDef{Name: catalog.CPrimaryKeyColName, Hidden: true}))
	require.False(t, catalog.IsUserVisibleColumn(&plan.ColDef{Name: "__mo_cbkey_006tenant003seq", Hidden: true}))
	require.False(t, catalog.IsUserVisibleColumn(&plan.ColDef{Name: catalog.Row_ID, Hidden: true}))
	require.False(t, dataBranchGeneratedColumnsEqual(&plan.GeneratedCol{}, &plan.GeneratedCol{}))
	require.True(t, dataBranchGeneratedColumnsEqual(
		&plan.GeneratedCol{OriginString: "tenant * 2", IsStored: true},
		&plan.GeneratedCol{OriginString: "tenant * 2", IsStored: true},
	))
}

func TestPrepareDataBranchWorkerValidatesBeforeAllocation(t *testing.T) {
	t.Run("invalid diff projection", func(t *testing.T) {
		tblStuff := tableStuff{}
		tblStuff.def.colNames = []string{"id"}
		tblStuff.def.visibleIdxes = []int{0}
		stmt := &tree.DataBranchDiff{
			Columns: tree.IdentifierList{tree.Identifier("missing")},
		}

		err := prepareDataBranchWorker(stmt, nil, &tblStuff)
		require.Error(t, err)
		require.Nil(t, tblStuff.worker)
	})

	t.Run("pick without primary key", func(t *testing.T) {
		tblStuff := tableStuff{}
		tblStuff.def.pkKind = fakeKind
		stmt := &tree.DataBranchPick{}

		err := prepareDataBranchWorker(nil, stmt, &tblStuff)
		require.ErrorContains(t, err, "requires a table with a primary key")
		require.Nil(t, tblStuff.worker)
	})

	t.Run("valid statement creates releasable worker", func(t *testing.T) {
		tblStuff := tableStuff{}

		require.NoError(t, prepareDataBranchWorker(nil, nil, &tblStuff))
		require.NotNil(t, tblStuff.worker)
		tblStuff.worker.Release()
		require.True(t, tblStuff.worker.IsClosed())
	})
}

func TestValidateDataBranchCreateTxn(t *testing.T) {
	require.NoError(t, validateDataBranchCreateTxn(true))
	err := validateDataBranchCreateTxn(false)
	require.ErrorContains(t, err,
		"CREATE DATA BRANCH is not supported with optimistic transactions")
}

func TestBranchQuotaUsageSQLUsesTargetOwnerAndExcludesRootAlterLineage(t *testing.T) {
	require.Equal(t,
		"select count(*) from mo_catalog.mo_branch_metadata b join mo_catalog.mo_tables t on b.table_id = t.rel_id where t.account_id = 7 and b.table_deleted = false and b.level != 'alter' for update",
		branchQuotaUsageSQL(7),
	)
}

func TestDataBranchFakePKColIdxesUseOnlyVisibleColumns(t *testing.T) {
	tblDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: catalog.Row_ID, Hidden: true},
			{Name: "tenant"},
			{Name: "__mo_cbkey_006tenant003seq", Hidden: true},
			{Name: "payload"},
			{Name: "generated_payload", GeneratedCol: &plan.GeneratedCol{IsStored: true}},
			{Name: catalog.FakePrimaryKeyColName, Hidden: true},
		},
	}
	require.Equal(t, []int{0, 2, 3}, dataBranchFakePKColIdxes(tblDef))
}

func TestDataBranchSchemaEquivalentRequiresCompleteLogicalTypes(t *testing.T) {
	newTableDef := func() *plan.TableDef {
		return &plan.TableDef{Cols: []*plan.ColDef{
			{ColId: 1, Name: "id", Primary: true, NotNull: true, Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64), NotNullable: true}},
			{ColId: 2, Name: "payload", Seqnum: 1, Typ: plan.Type{Id: int32(types.T_varchar), Width: 20}},
			{ColId: 3, Name: "amount", Seqnum: 2, Typ: plan.Type{Id: int32(types.T_decimal128), Width: 12, Scale: 2}},
			{ColId: 4, Name: "color", Seqnum: 3, Typ: plan.Type{Id: int32(types.T_enum), Enumvalues: "red,blue"}},
		}}
	}

	t.Run("equal schemas", func(t *testing.T) {
		require.True(t, isSchemaEquivalent(newTableDef(), newTableDef()))
	})

	for _, tc := range []struct {
		name   string
		mutate func(*plan.TableDef)
	}{
		{
			name: "varchar width",
			mutate: func(def *plan.TableDef) {
				def.Cols[1].Typ.Width = 80
			},
		},
		{
			name: "decimal scale",
			mutate: func(def *plan.TableDef) {
				def.Cols[2].Typ.Scale = 4
			},
		},
		{
			name: "enum definition",
			mutate: func(def *plan.TableDef) {
				def.Cols[3].Typ.Enumvalues = "red,green"
			},
		},
		{
			name: "type nullability",
			mutate: func(def *plan.TableDef) {
				def.Cols[1].Typ.NotNullable = true
			},
		},
		{
			name: "auto increment",
			mutate: func(def *plan.TableDef) {
				def.Cols[1].Typ.AutoIncr = true
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			left, right := newTableDef(), newTableDef()
			tc.mutate(right)
			require.False(t, isSchemaEquivalent(left, right))
		})
	}
}

func TestFormatValIntoString_StringEscaping(t *testing.T) {
	var buf bytes.Buffer
	ses := &Session{}

	val := "a'b\"c\\\n\t\r\x1a\x00"
	require.NoError(t, formatValIntoString(ses, val, types.New(types.T_varchar, 0, 0), &buf))
	require.Equal(t, `'a\'b"c\\\n\t\r\Z\0'`, buf.String())
}

func TestFormatValIntoString_ControlByteRoundTrip(t *testing.T) {
	value := make([]byte, 0x21)
	for controlByte := byte(0); controlByte < 0x20; controlByte++ {
		value = append(value, controlByte)
	}
	value = append(value, 0x7f)

	var literal bytes.Buffer
	require.NoError(t, formatValIntoString(&Session{}, value, types.T_varchar.ToType(), &literal))
	require.NotContains(t, literal.String(), `\x`)

	scanner := mysql.NewScanner(dialect.MYSQL, literal.String())
	defer mysql.PutScanner(scanner)
	token, got := scanner.Scan()
	require.Equal(t, mysql.STRING, token)
	require.Equal(t, value, []byte(got))
}

func TestFormatValIntoString_BinaryHexLiteral(t *testing.T) {
	val := []byte{'x', 0x00, '\\', 0x07, '\''}
	for _, oid := range []types.T{types.T_varbinary, types.T_blob} {
		t.Run(oid.String(), func(t *testing.T) {
			var buf bytes.Buffer
			require.NoError(t, formatValIntoString(&Session{}, val, types.New(oid, 0, 0), &buf))
			require.Equal(t, `x'78005c0727'`, buf.String())

			buf.Reset()
			require.NoError(t, formatValIntoString(&Session{}, []byte{}, types.New(oid, 0, 0), &buf))
			require.Equal(t, `x''`, buf.String())

			buf.Reset()
			require.NoError(t, formatValIntoString(&Session{}, "x\x00", types.New(oid, 0, 0), &buf))
			require.Equal(t, `x'7800'`, buf.String())
		})
	}
}

func TestFormatValIntoString_BinaryTypedLiteral(t *testing.T) {
	for _, width := range []int32{1, 255} {
		for _, tc := range []struct {
			value any
			hex   string
		}{
			{[]byte{}, ""},
			{[]byte{0xff, 0x00, '\\', '\''}, "ff005c27"},
			{"AB\x00", "414200"},
		} {
			var buf bytes.Buffer
			require.NoError(t, formatValIntoString(&Session{}, tc.value, types.New(types.T_binary, width, 0), &buf))
			require.Equal(t, fmt.Sprintf("serial_extract(serial(x'%s'),0 as BINARY(%d))", tc.hex, width), buf.String())
		}
	}
	var buf bytes.Buffer
	require.NoError(t, formatValIntoString(&Session{}, nil, types.New(types.T_binary, 255, 0), &buf))
	require.Equal(t, "NULL", buf.String())
}

func TestFormatValIntoString_Time(t *testing.T) {
	var buf bytes.Buffer
	ses := &Session{}

	val, err := types.ParseTime("12:34:56.123456", 6)
	require.NoError(t, err)

	require.NoError(t, formatValIntoString(ses, val, types.New(types.T_time, 0, 6), &buf))
	require.Equal(t, `'12:34:56.123456'`, buf.String())
}

func TestFormatValIntoString_TimestampIdentity(t *testing.T) {
	ses := &Session{}
	typ := types.New(types.T_timestamp, 0, 6)
	ts := types.FromClockUTC(2024, 11, 3, 6, 30, 0, 123456)
	var probe, apply bytes.Buffer
	ses.SetTimeZone(time.UTC)
	require.NoError(t, formatValIntoStringWithFloatCast(ses, ts, typ, &probe, true))
	ses.SetTimeZone(time.FixedZone("EST", -5*3600))
	require.NoError(t, formatValIntoString(ses, ts, typ, &apply))
	require.Equal(t, probe.String(), apply.String())
}

func TestFormatValIntoString_Bit(t *testing.T) {
	var buf bytes.Buffer
	ses := &Session{}

	require.NoError(t, formatValIntoString(ses, uint64(7), types.New(types.T_bit, 0, 0), &buf))
	require.Equal(t, "7", buf.String())
}

func TestFormatValIntoString_UUID(t *testing.T) {
	var buf bytes.Buffer
	ses := &Session{}
	uuidValue := types.Uuid{0x1b, 0x50, 0xc1, 0x37, 0x2d, 0xba, 0x11, 0xed, 0x94, 0x0f, 0x00, 0x0c, 0x29, 0x84, 0x79, 0x04}

	require.NoError(t, formatValIntoString(ses, uuidValue, types.New(types.T_uuid, 0, 0), &buf))
	require.Equal(t, "'1b50c137-2dba-11ed-940f-000c29847904'", buf.String())
}

func TestFormatValIntoString_GeometryText(t *testing.T) {
	var buf bytes.Buffer
	ses := &Session{}

	require.NoError(t, formatValIntoString(ses, []byte("POINT(2 2)"), types.New(types.T_geometry, 0, 0), &buf))
	require.Equal(t, "st_geomfromtext('POINT(2 2)')", buf.String())

	buf.Reset()
	require.NoError(t, formatValIntoString(ses, []byte("POINT(2 2)"), types.New(types.T_geometry32, 0, 0), &buf))
	require.Equal(t, "st_geomfromtext('POINT(2 2)')", buf.String())

	buf.Reset()
	require.NoError(t, formatValIntoString(ses, []byte("POINT(2 2)"), types.New(types.T_geometry32, 4326+1, 0), &buf))
	require.Equal(t, "st_geomfromtext('POINT(2 2)', 4326)", buf.String())
}

func TestFormatValIntoString_JSONEscaping(t *testing.T) {
	var buf bytes.Buffer
	ses := &Session{}

	val := `{"k":"` + string([]byte{0x01, '\n'}) + `"}`
	require.NoError(t, formatValIntoString(ses, val, types.New(types.T_json, 0, 0), &buf))
	require.Equal(t, `'{"k":"\\u0001\\u000a"}'`, buf.String())
}

func TestFormatValIntoString_JSONByteJson(t *testing.T) {
	var buf bytes.Buffer
	ses := &Session{}

	bj, err := types.ParseStringToByteJson(`{"a":1}`)
	require.NoError(t, err)

	require.NoError(t, formatValIntoString(ses, bj, types.New(types.T_json, 0, 0), &buf))
	require.Equal(t, `'{"a": 1}'`, buf.String())
}

func TestFormatValIntoString_Nil(t *testing.T) {
	var buf bytes.Buffer
	ses := &Session{}

	require.NoError(t, formatValIntoString(ses, nil, types.New(types.T_varchar, 0, 0), &buf))
	require.Equal(t, "NULL", buf.String())
}

type dataBranchFloatLiteral struct {
	name    string
	value   any
	rawHex  string
	decimal string // Empty when even the untyped path must write a bit literal.
}

var dataBranchFloatLiterals = []struct {
	sqlType string
	typ     types.T
	values  []dataBranchFloatLiteral
}{
	{"float", types.T_float32, []dataBranchFloatLiteral{
		{"finite", float32(1.25), "0000a03f", "1.25"},
		{"positive max", float32(math.MaxFloat32), "ffff7f7f", ""},
		{"negative max", -float32(math.MaxFloat32), "ffff7fff", ""},
		{"smallest subnormal", float32(math.SmallestNonzeroFloat32), "01000000", "1e-45"},
		{"positive zero", float32(0), "00000000", "0"},
		{"negative zero", math.Float32frombits(0x80000000), "00000080", ""},
		{"NaN payload 0", math.Float32frombits(0x7fc00000), "0000c07f", ""},
		{"NaN payload 1", math.Float32frombits(0x7fc00001), "0100c07f", ""},
		{"signaling NaN", math.Float32frombits(0x7f800001), "0100807f", ""},
		{"positive infinity", float32(math.Inf(1)), "0000807f", ""},
		{"negative infinity", float32(math.Inf(-1)), "000080ff", ""},
	}},
	{"double", types.T_float64, []dataBranchFloatLiteral{
		{"finite", 1.25, "000000000000f43f", "1.25"},
		{"max", math.MaxFloat64, "ffffffffffffef7f", "1.7976931348623157e+308"},
		{"smallest subnormal", math.SmallestNonzeroFloat64, "0100000000000000", "5e-324"},
		{"positive zero", float64(0), "0000000000000000", "0"},
		{"negative zero", math.Float64frombits(0x8000000000000000), "0000000000000080", ""},
		{"NaN payload 0", math.Float64frombits(0x7ff8000000000000), "000000000000f87f", ""},
		{"NaN payload 1", math.Float64frombits(0x7ff8000000000001), "010000000000f87f", ""},
		{"positive infinity", math.Inf(1), "000000000000f07f", ""},
		{"negative infinity", math.Inf(-1), "000000000000f0ff", ""},
	}},
}

func (v dataBranchFloatLiteral) bitLiteral(sqlType string) string {
	return "bit_cast(unhex('" + v.rawHex + "') as " + sqlType + ")"
}

func TestFormatValIntoStringWithFloatCast(t *testing.T) {
	for _, group := range dataBranchFloatLiterals {
		for _, value := range group.values {
			t.Run(group.sqlType+"/"+value.name, func(t *testing.T) {
				var buf bytes.Buffer
				bitLiteral := value.bitLiteral(group.sqlType)
				want := value.decimal
				if want == "" {
					want = bitLiteral
				}
				require.NoError(t, formatValIntoString(nil, value.value, group.typ.ToType(), &buf))
				require.Equal(t, want, buf.String())

				buf.Reset()
				require.NoError(t, formatValIntoStringWithFloatCast(nil, value.value, group.typ.ToType(), &buf, true))
				require.Equal(t, bitLiteral, buf.String())
			})
		}
	}

	t.Run("non-float unchanged", func(t *testing.T) {
		var buf bytes.Buffer
		require.NoError(t, formatValIntoStringWithFloatCast(nil, int64(7), types.T_int64.ToType(), &buf, true))
		require.Equal(t, "7", buf.String())
	})
}

func TestFormatValIntoString_DataBranchSpecialTypes(t *testing.T) {
	tests := []struct {
		name string
		val  any
		typ  types.Type
		want string
	}{
		{"bit", uint64(7), types.New(types.T_bit, 10, 0), "7"},
		{"uuid string", "12345678-1234-1234-1234-123456789012", types.T_uuid.ToType(), "'12345678-1234-1234-1234-123456789012'"},
		{"uuid value", types.Uuid{0x12, 0x34, 0x56, 0x78, 0x12, 0x34, 0x12, 0x34, 0x12, 0x34, 0x12, 0x34, 0x56, 0x78, 0x90, 0x12}, types.T_uuid.ToType(), "'12345678-1234-1234-1234-123456789012'"},
		{"enum", types.Enum(2), types.T_enum.ToType(), "2"},
		{"datalink", []byte("file:///tmp/a.csv"), types.T_datalink.ToType(), "cast('file:///tmp/a.csv' as datalink)"},
		{"geometry", []byte("POINT(1 2)"), types.T_geometry.ToType(), "st_geomfromtext('POINT(1 2)')"},
		{"geometry32", []byte("POINT(1 2)"), types.T_geometry32.ToType(), "st_geomfromtext('POINT(1 2)')"},
		{"geometry SRID", []byte("POINT(1 2)"), types.New(types.T_geometry, 4327, 0), "st_geomfromtext('POINT(1 2)', 4326)"},
		{"geometry32 SRID", []byte("POINT(1 2)"), types.New(types.T_geometry32, 4327, 0), "st_geomfromtext('POINT(1 2)', 4326)"},
		{"geometry SRID zero", []byte("POINT(1 2)"), types.New(types.T_geometry, 1, 0), "st_geomfromtext('POINT(1 2)', 0)"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			require.NoError(t, formatValIntoString(&Session{}, tt.val, tt.typ, &buf))
			require.Equal(t, tt.want, buf.String())
		})
	}
}

func TestFormatValIntoString_UnsupportedType(t *testing.T) {
	var buf bytes.Buffer
	ses := &Session{}

	err := formatValIntoString(ses, true, types.New(types.T_Rowid, 0, 0), &buf)
	require.Error(t, err)
	require.Contains(t, err.Error(), "not support type")
}

func TestShouldUseLCAReaderFallback(t *testing.T) {
	ctx := context.Background()
	testCases := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "nil",
			err:  nil,
			want: false,
		},
		{
			name: "stale read",
			err:  moerr.NewErrStaleReadNoCtx("10-0", "9-0"),
			want: true,
		},
		{
			name: "file not found",
			err:  moerr.NewFileNotFoundNoCtx("obj"),
			want: true,
		},
		{
			name: "unknown database",
			err:  moerr.NewBadDB(ctx, "test"),
			want: true,
		},
		{
			name: "unknown table",
			err:  moerr.NewNoSuchTable(ctx, "test", "t0"),
			want: true,
		},
		{
			name: "other error",
			err:  moerr.NewInvalidInput(ctx, "other"),
			want: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, shouldUseLCAReaderFallback(tc.err))
		})
	}
}

func TestExtractDataBranchSQLRowValueDecimal256(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	typ := types.New(types.T_decimal256, 39, 4)
	vec := vector.NewVec(typ)
	defer vec.Free(mp)

	val, err := types.ParseDecimal256("12345678901234567890123456789012345.6789", typ.Width, typ.Scale)
	require.NoError(t, err)
	require.NoError(t, vector.AppendFixed(vec, val, false, mp))

	row := make([]any, 1)
	require.NoError(t, extractDataBranchSQLRowValue(context.Background(), nil, vec, 0, row, 0))
	require.Equal(t, val, row[0])

	var buf bytes.Buffer
	require.NoError(t, formatValIntoString(nil, row[0], typ, &buf))
	require.Equal(t, "12345678901234567890123456789012345.6789", buf.String())
}

func TestExtractDataBranchSQLRowValueUint8Array(t *testing.T) {
	for _, values := range [][]uint8{{}, {0, 1, 255}} {
		mp := mpool.MustNewZero()
		vec := vector.NewVec(types.T_array_uint8.ToType())
		require.NoError(t, vector.AppendArrayList(vec, [][]uint8{values}, nil, mp))

		genericRow := make([]any, 1)
		require.NoError(t, extractRowFromVector(context.Background(), nil, vec, 0, genericRow, 0, false))
		require.IsType(t, "", genericRow[0])

		dataBranchRow := make([]any, 1)
		require.NoError(t, extractDataBranchSQLRowValue(
			context.Background(), nil, vec, 0, dataBranchRow, 0,
		))
		require.IsType(t, []uint8{}, dataBranchRow[0])
		require.Equal(t, types.ArrayToString(values), types.ArrayToString(dataBranchRow[0].([]uint8)))

		var buf bytes.Buffer
		require.NoError(t, formatValIntoString(
			nil, dataBranchRow[0], types.T_array_uint8.ToType(), &buf,
		))
		require.Equal(t, "'"+types.ArrayToString(values)+"'", buf.String())

		vec.Free(mp)
		mpool.DeleteMPool(mp)
	}

	mp := mpool.MustNewZero()
	vec := vector.NewVec(types.T_array_uint8.ToType())
	require.NoError(t, vector.AppendArrayList(vec, [][]uint8{nil}, []bool{true}, mp))

	row := make([]any, 1)
	require.NoError(t, extractDataBranchSQLRowValue(context.Background(), nil, vec, 0, row, 0))
	require.Nil(t, row[0])

	var buf bytes.Buffer
	require.NoError(t, formatValIntoString(nil, row[0], types.T_array_uint8.ToType(), &buf))
	require.Equal(t, "NULL", buf.String())

	vec.Free(mp)
	mpool.DeleteMPool(mp)

	mp = mpool.MustNewZero()
	vec = vector.NewConstNull(types.T_array_uint8.ToType(), 3, mp)

	row = make([]any, 1)
	require.NoError(t, extractDataBranchSQLRowValue(context.Background(), nil, vec, 0, row, 2))
	require.Nil(t, row[0])

	buf.Reset()
	require.NoError(t, formatValIntoString(nil, row[0], types.T_array_uint8.ToType(), &buf))
	require.Equal(t, "NULL", buf.String())

	vec.Free(mp)
	mpool.DeleteMPool(mp)
}

func TestAppendTupleValueToVector_VarlenaAndNull(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	varcharVec := vector.NewVec(types.New(types.T_varchar, 64, 0))
	defer varcharVec.Free(mp)
	require.NoError(t, appendTupleValueToVector(varcharVec, []byte("hello"), mp))
	require.Equal(t, 1, varcharVec.Length())
	require.Equal(t, "hello", string(varcharVec.GetBytesAt(0)))

	require.NoError(t, appendTupleValueToVector(varcharVec, nil, mp))
	require.Equal(t, 2, varcharVec.Length())
	require.True(t, varcharVec.GetNulls().Contains(1))

	decimalVec := vector.NewVec(types.New(types.T_decimal256, 65, 30))
	defer decimalVec.Free(mp)
	decimalValue, err := types.ParseDecimal256("42.000000000000000000000000000000", 65, 30)
	require.NoError(t, err)
	require.NoError(t, appendTupleValueToVector(decimalVec, types.EncodeDecimal256(&decimalValue), mp))
	require.Equal(t, decimalValue, vector.GetFixedAtNoTypeCheck[types.Decimal256](decimalVec, 0))

	datetimeVec := vector.NewVec(types.New(types.T_datetime, 0, 6))
	defer datetimeVec.Free(mp)
	err = appendTupleValueToVector(datetimeVec, []byte("not-raw-fixed"), mp)
	require.Error(t, err)
	require.Contains(t, err.Error(), "unexpected byte slice for fixed-width column")

	decimalTyp := types.New(types.T_decimal256, 39, 4)
	wideDecimalVec := vector.NewVec(decimalTyp)
	defer wideDecimalVec.Free(mp)
	decimalVal, err := types.ParseDecimal256("12345678901234567890123456789012344.1234", decimalTyp.Width, decimalTyp.Scale)
	require.NoError(t, err)
	require.NoError(t, appendTupleValueToVector(wideDecimalVec, types.EncodeDecimal256(&decimalVal), mp))
	require.Equal(t, 1, wideDecimalVec.Length())
	require.Equal(t, decimalVal, vector.GetFixedAtNoTypeCheck[types.Decimal256](wideDecimalVec, 0))

	yearVec := vector.NewVec(types.T_year.ToType())
	defer yearVec.Free(mp)
	yearVal := types.MoYear(2024)
	require.NoError(t, appendTupleValueToVector(yearVec, types.EncodeValue(yearVal, types.T_year), mp))
	require.Equal(t, 1, yearVec.Length())
	require.Equal(t, yearVal, vector.GetFixedAtNoTypeCheck[types.MoYear](yearVec, 0))
}

func TestAppendTupleValueToVector_BranchHashmapYear(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	src := vector.NewVec(types.T_year.ToType())
	defer src.Free(mp)

	yearVal := types.MoYear(2024)
	require.NoError(t, vector.AppendFixed(src, yearVal, false, mp))

	bh, err := databranchutils.NewBranchHashmap()
	require.NoError(t, err)
	defer func() { require.NoError(t, bh.Close()) }()

	require.NoError(t, bh.PutByVectors([]*vector.Vector{src}, []int{0}))
	results, err := bh.GetByVectors([]*vector.Vector{src})
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.True(t, results[0].Exists)
	require.Len(t, results[0].Rows, 1)

	tuple, _, err := bh.DecodeRow(results[0].Rows[0])
	require.NoError(t, err)
	require.Equal(t, yearVal, tuple[0])

	dst := vector.NewVec(types.T_year.ToType())
	defer dst.Free(mp)

	require.NoError(t, appendTupleValueToVector(dst, tuple[0], mp))
	require.Equal(t, 1, dst.Length())
	require.Equal(t, yearVal, vector.GetFixedAtNoTypeCheck[types.MoYear](dst, 0))
}

func TestCompareSingleValInVector_AllTypes(t *testing.T) {
	ctx := context.Background()
	ses := &Session{}
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	cases := []struct {
		name  string
		build func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int)
	}{
		{
			name: "json",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_json.ToType()
				leftVec := vector.NewVec(typ)
				rightVec := vector.NewVec(typ)
				leftVal, err := types.ParseStringToByteJson(`{"k":1}`)
				require.NoError(t, err)
				rightVal, err := types.ParseStringToByteJson(`{"k":2}`)
				require.NoError(t, err)
				leftBytes, err := leftVal.Marshal()
				require.NoError(t, err)
				rightBytes, err := rightVal.Marshal()
				require.NoError(t, err)
				require.NoError(t, vector.AppendBytes(leftVec, leftBytes, false, mp))
				require.NoError(t, vector.AppendBytes(rightVec, rightBytes, false, mp))
				expected := types.CompareValue(types.DecodeJson(leftBytes), types.DecodeJson(rightBytes))
				return leftVec, rightVec, expected
			},
		},
		{
			name: "bool",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_bool.ToType()
				leftVal, rightVal := false, true
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "bit",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_bit.ToType()
				leftVal, rightVal := uint64(1), uint64(3)
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "int8",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_int8.ToType()
				leftVal, rightVal := int8(1), int8(2)
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "uint8",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_uint8.ToType()
				leftVal, rightVal := uint8(1), uint8(2)
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "int16",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_int16.ToType()
				leftVal, rightVal := int16(1), int16(2)
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "uint16",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_uint16.ToType()
				leftVal, rightVal := uint16(1), uint16(2)
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "int32",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_int32.ToType()
				leftVal, rightVal := int32(1), int32(2)
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "uint32",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_uint32.ToType()
				leftVal, rightVal := uint32(1), uint32(2)
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "int64",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_int64.ToType()
				leftVal, rightVal := int64(1), int64(2)
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "uint64",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_uint64.ToType()
				leftVal, rightVal := uint64(1), uint64(2)
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "float32",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_float32.ToType()
				leftVal, rightVal := float32(1.1), float32(2.2)
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "float64",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_float64.ToType()
				leftVal, rightVal := float64(1.1), float64(2.2)
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "char",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.New(types.T_char, 8, 0)
				leftVal, rightVal := []byte("a"), []byte("b")
				leftVec := buildBytesVector(t, mp, typ, leftVal)
				rightVec := buildBytesVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "varchar",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.New(types.T_varchar, 16, 0)
				leftVal, rightVal := []byte("alpha"), []byte("beta")
				leftVec := buildBytesVector(t, mp, typ, leftVal)
				rightVec := buildBytesVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "blob",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_blob.ToType()
				leftVal, rightVal := []byte("blob-a"), []byte("blob-b")
				leftVec := buildBytesVector(t, mp, typ, leftVal)
				rightVec := buildBytesVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "text",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_text.ToType()
				leftVal, rightVal := []byte("text-a"), []byte("text-b")
				leftVec := buildBytesVector(t, mp, typ, leftVal)
				rightVec := buildBytesVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "binary",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.New(types.T_binary, 4, 0)
				leftVal, rightVal := []byte{0x00, 0x01}, []byte{0x00, 0x02}
				leftVec := buildBytesVector(t, mp, typ, leftVal)
				rightVec := buildBytesVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "varbinary",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.New(types.T_varbinary, 8, 0)
				leftVal, rightVal := []byte{0x01, 0x02}, []byte{0x02, 0x03}
				leftVec := buildBytesVector(t, mp, typ, leftVal)
				rightVec := buildBytesVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "datalink",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_datalink.ToType()
				leftVal, rightVal := []byte("link-a"), []byte("link-b")
				leftVec := buildBytesVector(t, mp, typ, leftVal)
				rightVec := buildBytesVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "geometry32",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_geometry32.ToType()
				leftVal, rightVal := []byte{0x01, 0x02, 0x03}, []byte{0x01, 0x02, 0x04}
				leftVec := buildBytesVector(t, mp, typ, leftVal)
				rightVec := buildBytesVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "array_float32",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.New(types.T_array_float32, 2, 0)
				leftVal := []float32{1, 2}
				rightVal := []float32{1, 3}
				leftVec := buildArrayVector(t, mp, typ, [][]float32{leftVal})
				rightVec := buildArrayVector(t, mp, typ, [][]float32{rightVal})
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "array_float64",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.New(types.T_array_float64, 2, 0)
				leftVal := []float64{1, 2}
				rightVal := []float64{2, 3}
				leftVec := buildArrayVector(t, mp, typ, [][]float64{leftVal})
				rightVec := buildArrayVector(t, mp, typ, [][]float64{rightVal})
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "date",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_date.ToType()
				leftVal, rightVal := types.Date(1), types.Date(2)
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "datetime",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_datetime.ToType()
				leftVal, rightVal := types.Datetime(1), types.Datetime(2)
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "time",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_time.ToType()
				leftVal, rightVal := types.Time(1), types.Time(2)
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "timestamp",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_timestamp.ToType()
				leftVal, rightVal := types.Timestamp(1), types.Timestamp(2)
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "decimal64",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.New(types.T_decimal64, 18, 2)
				leftVal, err := types.Decimal64FromFloat64(12.34, 18, 2)
				require.NoError(t, err)
				rightVal, err := types.Decimal64FromFloat64(23.45, 18, 2)
				require.NoError(t, err)
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "decimal128",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.New(types.T_decimal128, 38, 4)
				leftVal, err := types.Decimal128FromFloat64(12.34, 38, 4)
				require.NoError(t, err)
				rightVal, err := types.Decimal128FromFloat64(23.45, 38, 4)
				require.NoError(t, err)
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "decimal256",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.New(types.T_decimal256, 39, 4)
				leftVal, err := types.ParseDecimal256("12345678901234567890123456789012344.1234", typ.Width, typ.Scale)
				require.NoError(t, err)
				rightVal, err := types.ParseDecimal256("12345678901234567890123456789012345.1234", typ.Width, typ.Scale)
				require.NoError(t, err)
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "uuid",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_uuid.ToType()
				var leftVal, rightVal types.Uuid
				copy(leftVal[:], []byte("aaaaaaaaaaaaaaaa"))
				copy(rightVal[:], []byte("bbbbbbbbbbbbbbbb"))
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "rowid",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_Rowid.ToType()
				var blk types.Blockid
				copy(blk[:], []byte("block-identifier"))
				leftVal := types.NewRowid(&blk, 1)
				rightVal := types.NewRowid(&blk, 2)
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "blockid",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_Blockid.ToType()
				var leftVal, rightVal types.Blockid
				copy(leftVal[:], []byte("block-00000000001"))
				copy(rightVal[:], []byte("block-00000000002"))
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "ts",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_TS.ToType()
				leftVal := types.BuildTS(1, 0)
				rightVal := types.BuildTS(2, 0)
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
		{
			name: "enum",
			build: func(t *testing.T, mp *mpool.MPool) (*vector.Vector, *vector.Vector, int) {
				typ := types.T_enum.ToType()
				leftVal, rightVal := types.Enum(1), types.Enum(2)
				leftVec := buildFixedVector(t, mp, typ, leftVal)
				rightVec := buildFixedVector(t, mp, typ, rightVal)
				return leftVec, rightVec, types.CompareValue(leftVal, rightVal)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			leftVec, rightVec, expected := tc.build(t, mp)
			defer leftVec.Free(mp)
			defer rightVec.Free(mp)

			cmp, err := compareSingleValInVector(ctx, ses, 0, 0, leftVec, rightVec)
			require.NoError(t, err)
			require.Equal(t, expected, cmp)
		})
	}
}

func TestCompareSingleValInVector_ConstVectors(t *testing.T) {
	ctx := context.Background()
	ses := &Session{}
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	typ := types.T_int32.ToType()
	leftVec := buildFixedVector(t, mp, typ, int32(5))
	rightVec, err := vector.NewConstFixed[int32](typ, int32(7), 3, mp)
	require.NoError(t, err)
	defer leftVec.Free(mp)
	defer rightVec.Free(mp)

	cmp, err := compareSingleValInVector(ctx, ses, 0, 2, leftVec, rightVec)
	require.NoError(t, err)
	require.Equal(t, types.CompareValue(int32(5), int32(7)), cmp)
}

func TestDataBranchPrimaryKeyFloatIdentity(t *testing.T) {
	ctx := context.Background()
	ses := &Session{}
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	float32Vec := buildFixedVector(t, mp, types.T_float32.ToType(),
		math.Float32frombits(0x00000000),
		math.Float32frombits(0x80000000),
	)
	defer float32Vec.Free(mp)
	cmp, err := compareDataBranchPrimaryKeyInVectors(ctx, ses, 0, 1, float32Vec, float32Vec)
	require.NoError(t, err)
	require.Equal(t, -1, cmp)
	cmp, err = compareDataBranchPrimaryKeyInVectors(ctx, ses, 1, 0, float32Vec, float32Vec)
	require.NoError(t, err)
	require.Equal(t, 1, cmp)

	float64Vec := buildFixedVector(t, mp, types.T_float64.ToType(),
		math.Float64frombits(0x7ff8000000000000),
		math.Float64frombits(0x7ff8000000000001),
	)
	defer float64Vec.Free(mp)
	cmp, err = compareDataBranchPrimaryKeyInVectors(ctx, ses, 0, 1, float64Vec, float64Vec)
	require.NoError(t, err)
	require.Equal(t, -1, cmp)
	cmp, err = compareDataBranchPrimaryKeyInVectors(ctx, ses, 1, 1, float64Vec, float64Vec)
	require.NoError(t, err)
	require.Zero(t, cmp)

	constFloat, err := vector.NewConstFixed[float64](
		types.T_float64.ToType(), math.Float64frombits(0x8000000000000000), 2, mp,
	)
	require.NoError(t, err)
	defer constFloat.Free(mp)
	identity, isNull, err := dataBranchFloatPKIdentityAt(constFloat, 1)
	require.NoError(t, err)
	require.False(t, isNull)
	require.Equal(t, uint64(0x8000000000000000), identity)

	nullFloat := vector.NewConstNull(types.T_float64.ToType(), 1, mp)
	defer nullFloat.Free(mp)
	cmp, err = compareDataBranchPrimaryKeyInVectors(ctx, ses, 0, 0, nullFloat, float64Vec)
	require.NoError(t, err)
	require.Equal(t, -1, cmp)
	cmp, err = compareDataBranchPrimaryKeyInVectors(ctx, ses, 0, 0, float64Vec, nullFloat)
	require.NoError(t, err)
	require.Equal(t, 1, cmp)
	cmp, err = compareDataBranchPrimaryKeyInVectors(ctx, ses, 0, 0, nullFloat, nullFloat)
	require.NoError(t, err)
	require.Zero(t, cmp)

	intVec := buildFixedVector(t, mp, types.T_int64.ToType(), int64(1), int64(2))
	defer intVec.Free(mp)
	cmp, err = compareDataBranchPrimaryKeyInVectors(ctx, ses, 0, 1, intVec, intVec)
	require.NoError(t, err)
	require.Equal(t, -1, cmp)
	_, _, err = dataBranchFloatPKIdentityAt(intVec, 0)
	require.ErrorContains(t, err, "requires FLOAT/DOUBLE")
}

func TestSortDataBranchBatchByExactFloatPrimaryKey(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	bat := batch.NewWithSize(2)
	bat.Vecs[0] = buildFixedVector(t, mp, types.T_float64.ToType(),
		math.Float64frombits(0x7ff8000000000001),
		math.Float64frombits(0x0000000000000000),
		math.Float64frombits(0x7ff8000000000000),
		math.Float64frombits(0x8000000000000000),
	)
	bat.Vecs[1] = buildFixedVector(t, mp, types.T_int64.ToType(), int64(1), int64(2), int64(3), int64(4))
	bat.SetRowCount(4)
	defer bat.Clean(mp)

	require.NoError(t, sortDataBranchBatchByPrimaryKey(bat, 0, mp))
	require.Equal(t, []uint64{
		0x0000000000000000,
		0x7ff8000000000000,
		0x7ff8000000000001,
		0x8000000000000000,
	}, []uint64{
		math.Float64bits(vector.GetFixedAtNoTypeCheck[float64](bat.Vecs[0], 0)),
		math.Float64bits(vector.GetFixedAtNoTypeCheck[float64](bat.Vecs[0], 1)),
		math.Float64bits(vector.GetFixedAtNoTypeCheck[float64](bat.Vecs[0], 2)),
		math.Float64bits(vector.GetFixedAtNoTypeCheck[float64](bat.Vecs[0], 3)),
	})
	require.Equal(t, []int64{2, 3, 1, 4}, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[1]))
}

func TestCompareTupleValueWithVectorDecimal256(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	typ := types.New(types.T_decimal256, 39, 4)
	leftVal, err := types.ParseDecimal256("12345678901234567890123456789012344.1234", typ.Width, typ.Scale)
	require.NoError(t, err)
	rightVal, err := types.ParseDecimal256("12345678901234567890123456789012345.1234", typ.Width, typ.Scale)
	require.NoError(t, err)

	vec := buildFixedVector(t, mp, typ, rightVal)
	defer vec.Free(mp)

	cmp, err := compareTupleValueWithVector(leftVal, vec, 0)
	require.NoError(t, err)
	require.Equal(t, types.CompareValue(leftVal, rightVal), cmp)

	cmp, err = compareTupleValueWithVector(rightVal, vec, 0)
	require.NoError(t, err)
	require.Equal(t, 0, cmp)
}

func buildFixedVector[T any](t *testing.T, mp *mpool.MPool, typ types.Type, vals ...T) *vector.Vector {
	vec := vector.NewVec(typ)
	for _, v := range vals {
		require.NoError(t, vector.AppendFixed(vec, v, false, mp))
	}
	return vec
}

func buildBytesVector(t *testing.T, mp *mpool.MPool, typ types.Type, vals ...[]byte) *vector.Vector {
	vec := vector.NewVec(typ)
	for _, v := range vals {
		require.NoError(t, vector.AppendBytes(vec, v, false, mp))
	}
	return vec
}

func buildArrayVector[T types.RealNumbers](t *testing.T, mp *mpool.MPool, typ types.Type, vals [][]T) *vector.Vector {
	vec := vector.NewVec(typ)
	require.NoError(t, vector.AppendArrayList(vec, vals, nil, mp))
	return vec
}

func newValidateSession(t testing.TB) *Session {
	t.Helper()

	proc := testutil.NewProcess(t)
	proc.Base.SessionInfo.Account = sysAccountName
	proc.Base.SessionInfo.Role = moAdminRoleName
	service := "validate-output-dir"

	InitServerLevelVars(service)
	setPu(service, &config.ParameterUnit{
		SV:          &config.FrontendParameters{},
		FileService: proc.Base.FileService,
	})

	return &Session{
		feSessionImpl: feSessionImpl{service: service},
		proc:          proc,
	}
}

func TestValidateOutputDirPath(t *testing.T) {
	ctx := context.Background()
	ses := newValidateSession(t)

	t.Run("empty path", func(t *testing.T) {
		require.NoError(t, validateOutputDirPath(ctx, ses, ""))
	})

	t.Run("local directory exists", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, validateOutputDirPath(ctx, ses, dir))
	})

	t.Run("local directory missing", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "missing")
		err := validateOutputDirPath(ctx, ses, dir)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
		require.Contains(t, err.Error(), "does not exist")
	})

	t.Run("local path is file", func(t *testing.T) {
		f, err := os.CreateTemp(t.TempDir(), "file")
		require.NoError(t, err)
		require.NoError(t, f.Close())

		err = validateOutputDirPath(ctx, ses, f.Name())
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
		require.Contains(t, err.Error(), "not a directory")
	})

	t.Run("stage path through cache", func(t *testing.T) {
		stageDir := t.TempDir()
		stageURL, err := url.Parse("file://" + stageDir)
		require.NoError(t, err)
		stageName := "stage_local"

		cache := ses.proc.GetStageCache()
		cache.Set(stageName, stage.StageDef{
			Name: stageName,
			Url:  stageURL,
		})

		err = validateOutputDirPath(ctx, ses, fmt.Sprintf("stage://%s", stageName))
		require.NoError(t, err)
	})

	t.Run("shared fileservice directory exists", func(t *testing.T) {
		fs := ses.proc.Base.FileService
		dirPath := fmt.Sprintf("%s:/exists", defines.SharedFileServiceName)
		filePath := fmt.Sprintf("%s/file.txt", dirPath)

		write := fileservice.IOVector{
			FilePath: filePath,
			Entries: []fileservice.IOEntry{{
				Offset: 0,
				Size:   int64(len("x")),
				Data:   []byte("x"),
			}},
		}
		require.NoError(t, fs.Write(ctx, write))

		require.NoError(t, validateOutputDirPath(ctx, ses, dirPath))
	})

	t.Run("shared fileservice missing directory", func(t *testing.T) {
		dirPath := fmt.Sprintf("%s:/not-exist", defines.SharedFileServiceName)

		err := validateOutputDirPath(ctx, ses, dirPath)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
	})

	t.Run("shared fileservice path is file", func(t *testing.T) {
		fs := ses.proc.Base.FileService
		filePath := fmt.Sprintf("%s:/just-file", defines.SharedFileServiceName)

		write := fileservice.IOVector{
			FilePath: filePath,
			Entries: []fileservice.IOEntry{{
				Offset: 0,
				Size:   int64(len("abc")),
				Data:   []byte("abc"),
			}},
		}
		require.NoError(t, fs.Write(ctx, write))

		err := validateOutputDirPath(ctx, ses, filePath)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
		require.Contains(t, err.Error(), "not a directory")
	})

	t.Run("invalid path format", func(t *testing.T) {
		err := validateOutputDirPath(ctx, ses, string([]byte{0x00, ':'}))
		require.Error(t, err)
	})

	t.Run("service argument error", func(t *testing.T) {
		err := validateOutputDirPath(ctx, ses, "s3,bad:/bucket")
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
	})

	t.Run("service root unreachable", func(t *testing.T) {
		err := validateOutputDirPath(ctx, ses, "s3-opts,endpoint=http://127.0.0.1:65535,region=us-east-1,bucket=b,key=k,secret=s,prefix=tmp:")
		require.Error(t, err)
	})
}

func TestCheckSchemaCompatibility_Identical(t *testing.T) {
	tarDef := &plan.TableDef{
		Name: "target",
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"a"},
			PkeyColName: "a",
		},
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}
	baseDef := &plan.TableDef{
		Name: "base",
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"a"},
			PkeyColName: "a",
		},
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}

	commonIdxes, commonVisibleIdxes, tarOnlyIdxes, err := checkSchemaCompatibility(tarDef, baseDef)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1}, commonIdxes)
	require.Equal(t, []int{0, 1}, commonVisibleIdxes)
	require.Empty(t, tarOnlyIdxes)
}

func TestCheckSchemaCompatibility_ExtraColumnOnTarget(t *testing.T) {
	tarDef := &plan.TableDef{
		Name: "target",
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"a"},
			PkeyColName: "a",
		},
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "c", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}
	baseDef := &plan.TableDef{
		Name: "base",
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"a"},
			PkeyColName: "a",
		},
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}

	commonIdxes, commonVisibleIdxes, tarOnlyIdxes, err := checkSchemaCompatibility(tarDef, baseDef)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1}, commonIdxes)
	require.Equal(t, []int{0, 1}, commonVisibleIdxes)
	require.Equal(t, []int{2}, tarOnlyIdxes)
}

func TestCheckSchemaCompatibility_ReturnsDataBatchIndexes(t *testing.T) {
	tarDef := &plan.TableDef{
		Name: "target",
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"a"},
			PkeyColName: "a",
		},
		Cols: []*plan.ColDef{
			{Name: catalog.Row_ID, Hidden: true},
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "c", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}
	baseDef := &plan.TableDef{
		Name: "base",
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"a"},
			PkeyColName: "a",
		},
		Cols: []*plan.ColDef{
			{Name: catalog.Row_ID, Hidden: true},
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}

	commonIdxes, commonVisibleIdxes, tarOnlyIdxes, err := checkSchemaCompatibility(tarDef, baseDef)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1}, commonIdxes)
	require.Equal(t, []int{0, 1}, commonVisibleIdxes)
	require.Equal(t, []int{2}, tarOnlyIdxes)
}

func TestCheckSchemaCompatibility_SeparatesPhysicalAndVisibleCommonIndexes(t *testing.T) {
	tarDef := &plan.TableDef{
		Name: "target",
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"a"},
			PkeyColName: "a",
		},
		Cols: []*plan.ColDef{
			{Name: catalog.Row_ID, Hidden: true},
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "__mo_cbkey_001a", Typ: plan.Type{Id: int32(types.T_varchar)}, Hidden: true},
			{Name: "c", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}
	baseDef := &plan.TableDef{
		Name: "base",
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"a"},
			PkeyColName: "a",
		},
		Cols: []*plan.ColDef{
			{Name: catalog.Row_ID, Hidden: true},
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "__mo_cbkey_001a", Typ: plan.Type{Id: int32(types.T_varchar)}, Hidden: true},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}

	commonIdxes, commonVisibleIdxes, tarOnlyIdxes, err := checkSchemaCompatibility(tarDef, baseDef)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1, 3}, commonIdxes)
	require.Equal(t, []int{0, 3}, commonVisibleIdxes)
	require.Equal(t, []int{2}, tarOnlyIdxes)
}

func TestCheckSchemaCompatibility_HiddenColumnsAreNotOutputColumns(t *testing.T) {
	tarDef := &plan.TableDef{Pkey: &plan.PrimaryKeyDef{PkeyColName: "a"}, Cols: []*plan.ColDef{
		{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: "hidden", Hidden: true, Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
	}}
	baseDef := &plan.TableDef{Pkey: &plan.PrimaryKeyDef{PkeyColName: "a"}, Cols: []*plan.ColDef{
		{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: "hidden", Hidden: true, Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
	}}

	commonIdxes, commonVisibleIdxes, tarOnlyIdxes, err := checkSchemaCompatibility(tarDef, baseDef)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1, 2}, commonIdxes)
	require.Equal(t, []int{0, 2}, commonVisibleIdxes)
	require.Empty(t, tarOnlyIdxes)
}

func TestCheckSchemaCompatibility_GeneratedColumnsRemainVisible(t *testing.T) {
	newTableDef := func(stored bool) *plan.TableDef {
		return &plan.TableDef{
			Pkey: &plan.PrimaryKeyDef{PkeyColName: "id"},
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}},
				{Name: "value", Typ: plan.Type{Id: int32(types.T_int64)}},
				{
					Name:         "generated_value",
					Typ:          plan.Type{Id: int32(types.T_int64)},
					GeneratedCol: &plan.GeneratedCol{OriginString: "value * 2", IsStored: stored},
				},
			},
		}
	}

	for _, tc := range []struct {
		name   string
		stored bool
	}{
		{name: "stored", stored: true},
		{name: "virtual", stored: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			commonIdxes, commonVisibleIdxes, tarOnlyIdxes, err :=
				checkSchemaCompatibility(newTableDef(tc.stored), newTableDef(tc.stored))
			require.NoError(t, err)
			require.Equal(t, []int{0, 1, 2}, commonIdxes)
			require.Equal(t, []int{0, 1, 2}, commonVisibleIdxes)
			require.Empty(t, tarOnlyIdxes)
		})
	}
}

func TestCheckSchemaCompatibility_RejectsGeneratedAndOrdinaryMismatch(t *testing.T) {
	ordinaryDef := &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "id"},
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "value", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "derived", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}
	generatedDef := &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "id"},
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "value", Typ: plan.Type{Id: int32(types.T_int64)}},
			{
				Name:         "derived",
				Typ:          plan.Type{Id: int32(types.T_int64)},
				GeneratedCol: &plan.GeneratedCol{OriginString: "value * 2", IsStored: true},
			},
		},
	}

	_, _, _, err := checkSchemaCompatibility(ordinaryDef, generatedDef)
	require.ErrorContains(t, err, "column 'derived' has different generated definitions")

	_, _, _, err = checkSchemaCompatibility(generatedDef, ordinaryDef)
	require.ErrorContains(t, err, "column 'derived' has different generated definitions")
}

func TestCheckSchemaCompatibility_RejectsDifferentGeneratedDefinitions(t *testing.T) {
	newTableDef := func(expr string, generatedPK bool) *plan.TableDef {
		pkeyName := "id"
		if generatedPK {
			pkeyName = "generated_id"
		}
		return &plan.TableDef{
			Pkey: &plan.PrimaryKeyDef{Names: []string{pkeyName}, PkeyColName: pkeyName},
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}},
				{
					Name: "generated_id", Typ: plan.Type{Id: int32(types.T_int64)},
					GeneratedCol: &plan.GeneratedCol{OriginString: expr, IsStored: true},
				},
			},
		}
	}

	for _, generatedPK := range []bool{false, true} {
		_, _, _, err := checkSchemaCompatibility(
			newTableDef("id * 2", generatedPK), newTableDef("id * 3", generatedPK),
		)
		require.ErrorContains(t, err, "column 'generated_id' has different generated definitions")
	}
}

func TestCheckSchemaCompatibility_GeneratedDefinitionsUseLogicalColumnIdentity(t *testing.T) {
	intType := plan.Type{Id: int32(types.T_int64)}
	generatedExpr := func(colPos int32) *plan.Expr {
		return &plan.Expr{
			Typ: intType,
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: 1, ObjName: "*"},
				Args: []*plan.Expr{
					{Typ: intType, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: colPos}}},
					{Typ: intType, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 2}}}},
				},
			}},
		}
	}
	newTableDef := func(reordered, generatedPK, referencesA bool) *plan.TableDef {
		pkeyName := "id"
		if generatedPK {
			pkeyName = "g"
		}
		cols := []*plan.ColDef{
			{Name: "id", Typ: intType},
			{Name: "a", Typ: intType},
			{Name: "b", Typ: intType},
		}
		if reordered {
			cols[1], cols[2] = cols[2], cols[1]
		}
		refName := "b"
		if referencesA {
			refName = "a"
		}
		refPos := int32(0)
		for i, col := range cols {
			if col.Name == refName {
				refPos = int32(i)
				break
			}
		}
		cols = append(cols, &plan.ColDef{
			Name: "g", Typ: intType,
			GeneratedCol: &plan.GeneratedCol{Expr: generatedExpr(refPos), OriginString: refName + " * 2", IsStored: true},
		})
		cols = append([]*plan.ColDef{{Name: catalog.Row_ID, Hidden: true}}, cols...)
		return &plan.TableDef{
			Pkey: &plan.PrimaryKeyDef{Names: []string{pkeyName}, PkeyColName: pkeyName},
			Cols: cols,
		}
	}

	for _, generatedPK := range []bool{false, true} {
		t.Run(fmt.Sprintf("generated_pk_%t_matching_reordered", generatedPK), func(t *testing.T) {
			_, _, _, err := checkSchemaCompatibility(
				newTableDef(false, generatedPK, true),
				newTableDef(true, generatedPK, true),
			)
			require.NoError(t, err)
		})
		t.Run(fmt.Sprintf("generated_pk_%t_mismatching_reordered", generatedPK), func(t *testing.T) {
			_, _, _, err := checkSchemaCompatibility(
				newTableDef(false, generatedPK, true),
				newTableDef(true, generatedPK, false),
			)
			require.ErrorContains(t, err, "column 'g' has different generated definitions")
		})
	}

	t.Run("lineage_resolver_canonicalizes_renamed_reference", func(t *testing.T) {
		tarDef := &plan.TableDef{
			Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}, PkeyColName: "id"},
			Cols: []*plan.ColDef{
				{Name: "id", Typ: intType},
				{Name: "new_a", Typ: intType},
				{
					Name: "g", Typ: intType,
					GeneratedCol: &plan.GeneratedCol{Expr: generatedExpr(1), IsStored: true},
				},
			},
		}
		tarDef.Cols = append([]*plan.ColDef{{Name: catalog.Row_ID, Hidden: true}}, tarDef.Cols...)
		baseDef := &plan.TableDef{
			Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}, PkeyColName: "id"},
			Cols: []*plan.ColDef{
				{Name: "id", Typ: intType},
				{Name: "old_a", Typ: intType},
				{
					Name: "g", Typ: intType,
					GeneratedCol: &plan.GeneratedCol{Expr: generatedExpr(1), IsStored: true},
				},
			},
		}
		baseDef.Cols = append([]*plan.ColDef{{Name: catalog.Row_ID, Hidden: true}}, baseDef.Cols...)
		resolveBaseColumn := func(tarCol *plan.ColDef) *plan.ColDef {
			switch tarCol.Name {
			case "id":
				return baseDef.Cols[1]
			case "new_a":
				return baseDef.Cols[2]
			case "g":
				return baseDef.Cols[3]
			default:
				return nil
			}
		}
		_, _, _, err := checkSchemaCompatibilityWithResolver(
			tarDef, baseDef, resolveBaseColumn,
		)
		require.NoError(t, err)
	})
}

type dataBranchGeneratedDDLContext struct {
	plan2.CompilerContext
	table *plan.TableDef
}

func (ctx *dataBranchGeneratedDDLContext) Resolve(db, name string, snapshot *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, error) {
	if ctx.table == nil || ctx.table.Name != name {
		return ctx.CompilerContext.Resolve(db, name, snapshot)
	}
	return &plan.ObjectRef{SchemaName: db, ObjName: name, Obj: int64(ctx.table.TblId)},
		plan2.DeepCopyTableDef(ctx.table, true), nil
}

func TestCheckSchemaCompatibility_AlterAddedGeneratedCharset(t *testing.T) {
	build := func(name, charset, copied string) *plan.TableDef {
		t.Helper()
		ctx := &dataBranchGeneratedDDLContext{CompilerContext: plan2.NewMockOptimizer(false).CurrentContext()}
		planSQL := func(sql string, inherited *plan.TableDef) *plan.Plan {
			t.Helper()
			stmt, err := mysql.ParseOne(t.Context(), sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			if inherited != nil {
				stmt.(*tree.CreateTable).InheritedGenerated = tree.InheritedGenerated(inherited)
			}
			p, err := plan2.BuildPlan(ctx, stmt, false)
			require.NoError(t, err)
			return p
		}
		ctx.table = planSQL("create table "+name+"(id int primary key, payload varchar(20))", nil).
			GetDdl().GetCreateTable().GetTableDef()
		ctx.table.TblId = 812
		for _, col := range ctx.table.Cols {
			col.Typ.Table = name // catalog-resolved type provenance
		}

		alter := planSQL("alter table "+name+" algorithm=copy, add column copied varchar(20)"+charset+
			" generated always as ("+copied+") stored, add column fixed varchar(20)"+charset+
			" generated always as ('a') stored", nil).GetDdl().GetAlterTable()
		return planSQL(alter.CreateTmpTableSql, alter.CopyTableDef).GetDdl().GetCreateTable().GetTableDef()
	}
	const explicit = " character set utf8mb4 collate utf8mb4_bin"
	plain := build("charset_generated_plain", "", "payload")
	declared := build("charset_generated_explicit", explicit, "payload")
	plainExpr := plan2.FindColumn(plain.Cols, "copied").GeneratedCol.Expr
	declaredExpr := generatedTextCastSource(plan2.FindColumn(declared.Cols, "copied").GeneratedCol.Expr)
	require.NotNil(t, declaredExpr)
	require.Empty(t, plainExpr.Typ.Table)
	require.Empty(t, declaredExpr.Typ.Table)
	_, _, _, err := checkSchemaCompatibility(declared, plain)
	require.NoError(t, err)

	// Released COPY bindings could retain the source table name.
	plainExpr.Typ.Table = "charset_generated_plain"
	declaredExpr.Typ.Table = "charset_generated_explicit"
	_, _, _, err = checkSchemaCompatibility(declared, plain)
	require.NoError(t, err)

	different := build("charset_generated_different", explicit, "upper(payload)")
	_, _, _, err = checkSchemaCompatibility(different, plain)
	require.ErrorContains(t, err, "column 'copied' has different generated definitions")
}

func TestCanonicalizeDataBranchGeneratedExpr(t *testing.T) {
	intType := plan.Type{Id: int32(types.T_int64)}
	expr := &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
		{Typ: intType, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 9, ColPos: 0}}},
		{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Src: &plan.Expr{
			Typ: intType, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 9, ColPos: 1}},
		}}}},
	}}}}
	references := []string{"old_a", "old_b"}
	require.True(t, canonicalizeDataBranchGeneratedExpr(expr, func(pos int32) (string, bool) {
		if pos < 0 || int(pos) >= len(references) {
			return "", false
		}
		return references[pos], true
	}))
	require.Equal(t, &plan.ColRef{Name: "old_a"}, expr.GetList().List[0].GetCol())
	require.Equal(t, &plan.ColRef{Name: "old_b"}, expr.GetList().List[1].GetLit().Src.GetCol())

	require.True(t, canonicalizeDataBranchGeneratedExpr(nil, nil))
	require.True(t, canonicalizeDataBranchGeneratedExpr(
		&plan.Expr{Expr: &plan.Expr_T{T: &plan.TargetType{}}}, nil,
	))
	require.False(t, canonicalizeDataBranchGeneratedExpr(
		&plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 2}}},
		func(int32) (string, bool) { return "", false },
	))
	require.False(t, canonicalizeDataBranchGeneratedExpr(
		&plan.Expr{Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{ColPos: 0}}}, nil,
	))
}

func TestDataBranchGeneratedColumnsLogicallyEqualBoundaries(t *testing.T) {
	intType := plan.Type{Id: int32(types.T_int64)}
	colExpr := func(pos int32) *plan.Expr {
		return &plan.Expr{Typ: intType, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: pos}}}
	}
	newTableDef := func(expr *plan.Expr, origin string, stored bool) (*plan.TableDef, *plan.ColDef) {
		generated := &plan.ColDef{
			Name: "g", Typ: intType,
			GeneratedCol: &plan.GeneratedCol{Expr: expr, OriginString: origin, IsStored: stored},
		}
		return &plan.TableDef{Cols: []*plan.ColDef{
			{Name: catalog.Row_ID, Hidden: true},
			{Name: "a", Typ: intType},
			generated,
		}}, generated
	}
	resolveByName := func(def *plan.TableDef) dataBranchEndpointColumnResolver {
		return func(col *plan.ColDef) *plan.ColDef {
			return catalog.FindLineageColumnByName(def, col)
		}
	}

	tarDef, tarCol := newTableDef(nil, "a * 2", true)
	baseDef, baseCol := newTableDef(nil, "a * 2", true)
	require.True(t, dataBranchGeneratedColumnsLogicallyEqual(
		tarCol, baseCol, tarDef, baseDef, resolveByName(baseDef),
	))
	baseCol.GeneratedCol.OriginString = ""
	require.False(t, dataBranchGeneratedColumnsLogicallyEqual(
		tarCol, baseCol, tarDef, baseDef, resolveByName(baseDef),
	))

	baseCol.GeneratedCol = nil
	require.False(t, dataBranchGeneratedColumnsLogicallyEqual(
		tarCol, baseCol, tarDef, baseDef, resolveByName(baseDef),
	))
	baseDef, baseCol = newTableDef(colExpr(0), "a", true)
	require.False(t, dataBranchGeneratedColumnsLogicallyEqual(
		tarCol, baseCol, tarDef, baseDef, resolveByName(baseDef),
	))
	baseDef, baseCol = newTableDef(nil, "a * 2", false)
	require.False(t, dataBranchGeneratedColumnsLogicallyEqual(
		tarCol, baseCol, tarDef, baseDef, resolveByName(baseDef),
	))

	tarDef, tarCol = newTableDef(colExpr(9), "missing", true)
	baseDef, baseCol = newTableDef(colExpr(0), "a", true)
	require.False(t, dataBranchGeneratedColumnsLogicallyEqual(
		tarCol, baseCol, tarDef, baseDef, resolveByName(baseDef),
	))
	tarDef, tarCol = newTableDef(colExpr(0), "a", true)
	baseDef, baseCol = newTableDef(colExpr(9), "missing", true)
	require.False(t, dataBranchGeneratedColumnsLogicallyEqual(
		tarCol, baseCol, tarDef, baseDef, resolveByName(baseDef),
	))
}

type dataBranchGeneratedCopyContext struct {
	*plan2.MockCompilerContext
	source *plan.TableDef
}

func (c *dataBranchGeneratedCopyContext) Resolve(db, name string, snapshot *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, error) {
	if c.source != nil && name == c.source.Name {
		return &plan.ObjectRef{ObjName: name}, c.source, nil
	}
	return c.MockCompilerContext.Resolve(db, name, snapshot)
}

func TestDataBranchGeneratedCharsetAfterAlterCopy(t *testing.T) {
	buildReplacement := func(name, charset string) *plan.TableDef {
		cc := &dataBranchGeneratedCopyContext{MockCompilerContext: plan2.NewMockCompilerContext(true)}
		build := func(query string) *plan.Plan {
			stmt, err := mysql.ParseOne(t.Context(), query, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := plan2.BuildPlan(cc, stmt, false)
			require.NoError(t, err)
			return p
		}
		cc.source = build("create table " + name + " (id int primary key, payload varchar(20))").GetDdl().GetCreateTable().TableDef
		cc.source.DbName = cc.DefaultDatabase()
		for i, col := range cc.source.Cols {
			col.ColId, col.Seqnum = uint64(i+1), uint32(i+1)
			col.Typ.Table = name
			col.Typ.NotNullable = col.Default != nil && !col.Default.NullAbility
		}
		alter := build("alter table " + name +
			" add column copied varchar(20)" + charset + " generated always as (payload) stored," +
			" add column fixed varchar(20)" + charset + " generated always as ('a') stored").GetDdl().GetAlterTable()
		require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
		stmt, err := mysql.ParseOne(t.Context(), alter.CreateTmpTableSql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		create := stmt.(*tree.CreateTable)
		create.InheritedGenerated = tree.InheritedGeneratedForReplay(alter.CopyTableDef)
		replacement, err := plan2.BuildPlan(cc, create, false)
		require.NoError(t, err)
		return replacement.GetDdl().GetCreateTable().TableDef
	}

	base := buildReplacement("charset_generated_plain", "")
	target := buildReplacement("charset_generated_explicit", " character set utf8mb4 collate utf8mb4_bin")
	resolveBase := func(col *plan.ColDef) *plan.ColDef {
		return catalog.FindLineageColumnByName(base, col)
	}
	for _, name := range []string{"copied", "fixed"} {
		require.True(t, dataBranchGeneratedColumnsLogicallyEqual(
			plan2.FindColumn(target.Cols, name), plan2.FindColumn(base.Cols, name), target, base, resolveBase,
		), name)
	}
	_, _, _, err := checkSchemaCompatibilityWithResolver(target, base, resolveBase)
	require.NoError(t, err)
}

func TestDataBranchGeneratedNotNullReferenceCreateVsAlterCopy(t *testing.T) {
	const generated = "g int generated always as (id + 1) stored, h int generated always as (n) stored"
	cc := &dataBranchGeneratedCopyContext{MockCompilerContext: plan2.NewMockCompilerContext(true)}
	// ALTER COPY plans are followed by their replacement CREATE.
	var build func(tree.Statement) *plan.TableDef
	build = func(stmt tree.Statement) *plan.TableDef {
		p, err := plan2.BuildPlan(cc, stmt, false)
		require.NoError(t, err)
		if alter := p.GetDdl().GetAlterTable(); alter != nil {
			require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
			replay, err := mysql.ParseOne(t.Context(), alter.CreateTmpTableSql, 1)
			require.NoError(t, err)
			defer replay.Free()
			replay.(*tree.CreateTable).InheritedGenerated = tree.InheritedGeneratedForReplay(alter.CopyTableDef)
			return build(replay)
		}
		return p.GetDdl().GetCreateTable().TableDef
	}
	// Mirror the disttae catalog readers, which attach the owning table and
	// derive nullability from the stored default.
	load := func(name, query string) *plan.TableDef {
		stmt, err := mysql.ParseOne(t.Context(), query, 1)
		require.NoError(t, err)
		defer stmt.Free()
		def := build(stmt)
		def.Name, def.DbName = name, cc.DefaultDatabase()
		for i, col := range def.Cols {
			col.ColId, col.Seqnum = uint64(i+1), uint32(i+1)
			col.Typ.Table = name
			col.Typ.NotNullable = col.Default != nil && !col.Default.NullAbility
		}
		return def
	}

	created := load("generated_nn_created", "create table generated_nn_created (id int primary key, n int not null, "+generated+")")
	cc.source = load("generated_nn_copied", "create table generated_nn_copied (id int primary key, n int not null)")
	require.True(t, plan2.FindColumn(cc.source.Cols, "id").Typ.NotNullable)
	require.True(t, plan2.FindColumn(cc.source.Cols, "n").Typ.NotNullable)
	copied := load("generated_nn_copied", "alter table generated_nn_copied add column "+
		strings.ReplaceAll(generated, ", ", ", add column ")+", algorithm=copy")

	for _, pair := range [][2]*plan.TableDef{{copied, created}, {created, copied}} {
		tar, base := pair[0], pair[1]
		resolveBase := func(col *plan.ColDef) *plan.ColDef {
			return catalog.FindLineageColumnByName(base, col)
		}
		for _, name := range []string{"g", "h"} {
			require.True(t, dataBranchGeneratedColumnsLogicallyEqual(
				plan2.FindColumn(tar.Cols, name), plan2.FindColumn(base.Cols, name), tar, base, resolveBase,
			), "%s: %s against %s", name, tar.Name, base.Name)
		}
		_, _, _, err := checkSchemaCompatibilityWithResolver(tar, base, resolveBase)
		require.NoError(t, err, "%s against %s", tar.Name, base.Name)
	}
}

func TestCheckSchemaCompatibility_StoredGeneratedPrimaryKey(t *testing.T) {
	newTableDef := func() *plan.TableDef {
		return &plan.TableDef{
			Pkey: &plan.PrimaryKeyDef{Names: []string{"generated_id"}, PkeyColName: "generated_id"},
			Cols: []*plan.ColDef{
				{Name: "value", Typ: plan.Type{Id: int32(types.T_int64)}},
				{
					Name:         "generated_id",
					Typ:          plan.Type{Id: int32(types.T_int64)},
					GeneratedCol: &plan.GeneratedCol{OriginString: "value * 2", IsStored: true},
				},
			},
		}
	}

	commonIdxes, commonVisibleIdxes, tarOnlyIdxes, err :=
		checkSchemaCompatibility(newTableDef(), newTableDef())
	require.NoError(t, err)
	require.Equal(t, []int{0, 1}, commonIdxes)
	require.Equal(t, []int{0, 1}, commonVisibleIdxes)
	require.Empty(t, tarOnlyIdxes)
}

func TestCheckSchemaCompatibility_RejectsBaseOnlyVisibleColumn(t *testing.T) {
	for _, generated := range []bool{false, true} {
		tarDef := &plan.TableDef{Pkey: &plan.PrimaryKeyDef{PkeyColName: "a"}, Cols: []*plan.ColDef{{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}}}}
		baseOnly := &plan.ColDef{Name: "removed", Typ: plan.Type{Id: int32(types.T_int64)}}
		if generated {
			baseOnly.GeneratedCol = &plan.GeneratedCol{OriginString: "a * 2", IsStored: true}
		}
		baseDef := &plan.TableDef{Pkey: &plan.PrimaryKeyDef{PkeyColName: "a"}, Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			baseOnly,
		}}

		_, _, _, err := checkSchemaCompatibility(tarDef, baseDef)
		require.ErrorContains(t, err, "base column 'removed' is not present in target schema")
	}
}

func TestCheckSchemaCompatibility_PKChanged(t *testing.T) {
	// base has PK on column "a" which is also in target, so it passes.
	// We need a case where the BASE's PK column does NOT exist in target.
	// Target has different columns entirely, so base PK "a" is missing from common.
	tarDef := &plan.TableDef{
		Name: "target",
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"x"},
			PkeyColName: "x",
		},
		Cols: []*plan.ColDef{
			{Name: "x", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "y", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}
	baseDef := &plan.TableDef{
		Name: "base",
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"a"},
			PkeyColName: "a",
		},
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}

	_, _, _, err := checkSchemaCompatibility(tarDef, baseDef)
	require.Error(t, err)
	require.Contains(t, err.Error(), "primary key column")
}

func TestCheckSchemaCompatibility_RejectsChangedPrimaryKeyWithCommonColumns(t *testing.T) {
	tarDef := &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{Names: []string{"b"}, PkeyColName: "b"},
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}
	baseDef := &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{Names: []string{"a"}, PkeyColName: "a"},
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}

	_, _, _, err := checkSchemaCompatibility(tarDef, baseDef)
	require.ErrorContains(t, err, "primary key columns")
}

func TestCheckSchemaCompatibilityWithResolver_AcceptsRenamedPrimaryKey(t *testing.T) {
	tarDef := &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{Names: []string{"id_new"}, PkeyColName: "id_new"},
		Cols: []*plan.ColDef{
			{ColId: 1, Seqnum: 0, Name: "id_new", Primary: true, Typ: plan.Type{Id: int32(types.T_int64)}},
			{ColId: 2, Seqnum: 1, Name: "payload", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}
	baseDef := &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}, PkeyColName: "id"},
		Cols: []*plan.ColDef{
			{ColId: 1, Seqnum: 0, Name: "id", Primary: true, Typ: plan.Type{Id: int32(types.T_int64)}},
			{ColId: 2, Seqnum: 1, Name: "payload", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}

	commonIdxes, commonVisibleIdxes, tarOnlyIdxes, err := checkSchemaCompatibilityWithResolver(
		tarDef,
		baseDef,
		func(tarCol *plan.ColDef) *plan.ColDef {
			return dataBranchEndpointColumnDef(baseDef, tarCol)
		},
	)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1}, commonIdxes)
	require.Equal(t, []int{0, 1}, commonVisibleIdxes)
	require.Empty(t, tarOnlyIdxes)
}

func TestCheckSchemaCompatibility_TypeMismatch(t *testing.T) {
	tarDef := &plan.TableDef{
		Name: "target",
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"a"},
			PkeyColName: "a",
		},
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_varchar)}}, // varchar in target
		},
	}
	baseDef := &plan.TableDef{
		Name: "base",
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"a"},
			PkeyColName: "a",
		},
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}}, // int in base
		},
	}

	_, _, _, err := checkSchemaCompatibility(tarDef, baseDef)
	require.Error(t, err)
	require.Contains(t, err.Error(), "has different types")
}

func TestCheckSchemaCompatibility_AllowsCopyAlterIdentityReassignment(t *testing.T) {
	baseDef := &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{Names: []string{"a"}, PkeyColName: "a"},
		Cols: []*plan.ColDef{
			{Name: "a", Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Seqnum: 1, Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}
	targetDef := &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{Names: []string{"a"}, PkeyColName: "a"},
		Cols: []*plan.ColDef{
			{Name: "a", Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Seqnum: 2, Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}

	_, _, _, err := checkSchemaCompatibility(targetDef, baseDef)
	require.NoError(t, err)

	// Physical reordering preserves Seqnum and remains compatible.
	targetDef.Cols[1].Seqnum = 1
	targetDef.Cols[0], targetDef.Cols[1] = targetDef.Cols[1], targetDef.Cols[0]
	_, _, _, err = checkSchemaCompatibility(targetDef, baseDef)
	require.NoError(t, err)
}

func TestValidateDataBranchColumnLineage(t *testing.T) {
	tableDef := func(cols ...*plan.ColDef) *plan.TableDef {
		return &plan.TableDef{Cols: cols}
	}
	col := func(name string, id uint64, seq uint32) *plan.ColDef {
		return &plan.ColDef{
			Name: name, ColId: id, Seqnum: seq,
			Typ: plan.Type{Id: int32(types.T_int64)},
		}
	}

	t.Run("copy alter preserves same-name columns", func(t *testing.T) {
		tarDefs := []*plan.TableDef{
			tableDef(col("a", 1, 0), col("b", 2, 1)),
			tableDef(col("a", 10, 1), col("c", 11, 0), col("b", 12, 2)),
		}
		baseDefs := []*plan.TableDef{
			tableDef(col("a", 1, 0), col("b", 2, 1)),
			tableDef(col("a", 20, 0), col("b", 21, 1)),
		}
		require.NoError(t, validateDataBranchColumnLineage(
			tarDefs, []bool{false, true}, baseDefs, []bool{false, false},
		))
	})

	t.Run("drop and add same name is discontinuous", func(t *testing.T) {
		tarDefs := []*plan.TableDef{
			tableDef(col("a", 1, 0), col("b", 2, 1)),
			tableDef(col("a", 10, 0)),
			tableDef(col("a", 20, 0), col("b", 21, 1)),
		}
		baseDefs := []*plan.TableDef{
			tableDef(col("a", 1, 0), col("b", 2, 1)),
			tableDef(col("a", 30, 0), col("b", 31, 1)),
		}
		err := validateDataBranchColumnLineage(
			tarDefs, []bool{false, true, true}, baseDefs, []bool{false, false},
		)
		require.ErrorContains(t, err, "column 'b' has different identity")
	})

	t.Run("independent additions are compatible", func(t *testing.T) {
		tarDefs := []*plan.TableDef{
			tableDef(col("a", 1, 0)),
			tableDef(col("a", 10, 0), col("c", 11, 1)),
		}
		baseDefs := []*plan.TableDef{
			tableDef(col("a", 1, 0)),
			tableDef(col("a", 20, 0), col("c", 21, 1)),
		}
		require.NoError(t, validateDataBranchColumnLineage(
			tarDefs, []bool{false, true}, baseDefs, []bool{false, true},
		))
	})

	t.Run("added column cannot be dropped and recreated", func(t *testing.T) {
		tarDefs := []*plan.TableDef{
			tableDef(col("a", 1, 0)),
			tableDef(col("a", 10, 0), col("c", 11, 1)),
			tableDef(col("a", 20, 0)),
			tableDef(col("a", 30, 0), col("c", 31, 1)),
		}
		baseDefs := []*plan.TableDef{
			tableDef(col("a", 1, 0)),
			tableDef(col("a", 40, 0), col("c", 41, 1)),
		}
		err := validateDataBranchColumnLineage(
			tarDefs, []bool{false, true, true, true}, baseDefs, []bool{false, true},
		)
		require.ErrorContains(t, err, "column 'c' has different identity")
	})

	t.Run("rename across a clone edge preserves identity", func(t *testing.T) {
		tarDefs := []*plan.TableDef{
			tableDef(col("a", 1, 0), col("b", 2, 1)),
			tableDef(col("a", 1, 0), &plan.ColDef{
				Name: "bb", OriginName: "b", ColId: 2, Seqnum: 1,
				Typ: plan.Type{Id: int32(types.T_int64)},
			}),
		}
		baseDefs := []*plan.TableDef{
			tableDef(col("a", 1, 0), col("b", 2, 1)),
			tableDef(col("a", 1, 0), col("b", 2, 1)),
		}
		require.NoError(t, validateDataBranchColumnLineage(
			tarDefs, []bool{false, false}, baseDefs, []bool{false, false},
		))
	})

	t.Run("rename on LCA endpoint after fork preserves identity", func(t *testing.T) {
		lcaAtFork := tableDef(col("a", 1, 0), col("b", 2, 1))
		tarEndpoint := tableDef(col("a", 1, 0), col("b", 2, 1))
		baseEndpoint := tableDef(col("a", 1, 0), col("bb", 2, 1))

		endpointColumns, err := dataBranchLineageEndpointColumns(
			[]*plan.TableDef{lcaAtFork, tarEndpoint}, []bool{false, false},
			[]*plan.TableDef{baseEndpoint}, []bool{false},
		)
		require.NoError(t, err)
		require.Same(t, baseEndpoint.Cols[1], endpointColumns["b"])
	})

	t.Run("replacement on LCA endpoint after fork remains discontinuous", func(t *testing.T) {
		lcaAtFork := tableDef(col("a", 1, 0), col("b", 2, 1))
		tarEndpoint := tableDef(col("a", 1, 0), col("b", 2, 1))
		baseWithoutColumn := tableDef(col("a", 10, 0))
		baseReplacement := tableDef(col("a", 20, 0), col("bb", 2, 1))

		endpointColumns, err := dataBranchLineageEndpointColumns(
			[]*plan.TableDef{lcaAtFork, tarEndpoint}, []bool{false, false},
			[]*plan.TableDef{lcaAtFork, baseWithoutColumn, baseReplacement}, []bool{false, true, true},
		)
		require.NoError(t, err)
		require.NotContains(t, endpointColumns, "b")
	})

	t.Run("rename preserves stable identity across edge kinds", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			originName  string
			lineageOnly bool
		}{
			{name: "ordinary with origin name", originName: "b"},
			{name: "ordinary without origin name"},
			{name: "alter with origin name", originName: "b", lineageOnly: true},
			{name: "alter without origin name", lineageOnly: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				renamed := col("bb", 2, 1)
				renamed.OriginName = tc.originName
				tarDefs := []*plan.TableDef{
					tableDef(col("a", 1, 0), col("b", 2, 1)),
					tableDef(col("a", 1, 0), renamed),
				}
				baseDefs := []*plan.TableDef{
					tableDef(col("a", 1, 0), col("b", 2, 1)),
					tableDef(col("a", 1, 0), col("b", 2, 1)),
				}

				reachesLCA, lcaCol, redefined := dataBranchColumnReachesLCA(
					tarDefs, []bool{false, tc.lineageOnly}, renamed,
				)
				require.True(t, reachesLCA)
				require.False(t, redefined)
				require.Same(t, tarDefs[0].Cols[1], lcaCol)
				require.NoError(t, validateDataBranchColumnLineage(
					tarDefs, []bool{false, tc.lineageOnly},
					baseDefs, []bool{false, false},
				))
			})
		}
	})

	t.Run("replacement with colliding endpoint identity remains discontinuous", func(t *testing.T) {
		tarDefs := []*plan.TableDef{
			tableDef(col("a", 1, 0), col("b", 2, 1)),
			tableDef(col("a", 10, 0)),
			tableDef(col("a", 20, 0), col("c", 2, 1)),
		}
		baseDefs := []*plan.TableDef{
			tableDef(col("a", 1, 0), col("b", 2, 1)),
			tableDef(col("a", 1, 0), col("b", 2, 1)),
		}
		endpointColumns, err := dataBranchLineageEndpointColumns(
			tarDefs, []bool{false, true, true}, baseDefs, []bool{false, false},
		)
		require.NoError(t, err)
		require.NotContains(t, endpointColumns, "c")
	})

	t.Run("independent different-name additions do not pair on colliding identity", func(t *testing.T) {
		tarDefs := []*plan.TableDef{
			tableDef(col("a", 1, 0)),
			tableDef(col("a", 10, 0), col("c", 2, 1)),
		}
		baseDefs := []*plan.TableDef{
			tableDef(col("a", 1, 0)),
			tableDef(col("a", 20, 0), col("d", 2, 1)),
		}
		endpointColumns, err := dataBranchLineageEndpointColumns(
			tarDefs, []bool{false, true}, baseDefs, []bool{false, true},
		)
		require.NoError(t, err)
		require.NotContains(t, endpointColumns, "c")
	})

	t.Run("target-only addition does not reuse a preserved column identity", func(t *testing.T) {
		tarDefs := []*plan.TableDef{
			tableDef(col("a", 1, 0), col("b", 2, 1)),
			tableDef(col("a", 10, 0), col("c", 2, 1), col("b", 11, 2)),
		}
		baseDefs := []*plan.TableDef{
			tableDef(col("a", 1, 0), col("b", 2, 1)),
			tableDef(col("a", 20, 0), col("b", 21, 1)),
		}
		endpointColumns, err := dataBranchLineageEndpointColumns(
			tarDefs, []bool{false, true}, baseDefs, []bool{false, false},
		)
		require.NoError(t, err)
		require.NotContains(t, endpointColumns, "c")
	})

	t.Run("endpoint-ambiguous rename shape is excluded by producer guard", func(t *testing.T) {
		previousDef := tableDef(col("a", 1, 0), col("b", 2, 1))
		currentDef := tableDef(col("a", 1, 0), col("c", 2, 1))
		// Endpoint schemas alone are indistinguishable from a rename. The
		// ALTER producer rejects this DROP+ADD shape before publishing the
		// lineage edge; this assertion documents the remaining local signal.
		require.Same(t, previousDef.Cols[1], catalog.FindRenamedLineageColumn(
			previousDef, currentDef, currentDef.Cols[1],
		))
	})

	t.Run("rename identity survives unrelated modify and reorder", func(t *testing.T) {
		previousDef := tableDef(col("a", 1, 0), col("b", 2, 1))
		renamed := col("bb", 2, 1)
		renamed.Typ.Id = int32(types.T_varchar)
		modified := col("a", 1, 0)
		modified.NotNull = true
		currentDef := tableDef(renamed, modified)
		require.Same(t, previousDef.Cols[1], catalog.FindRenamedLineageColumn(
			previousDef, currentDef, renamed,
		))
	})

	t.Run("unchanged names cannot exchange physical identities", func(t *testing.T) {
		previousDef := tableDef(col("a", 1, 0), col("b", 2, 1))
		renamed := col("bb", 1, 0)
		currentDef := tableDef(col("a", 2, 1), renamed)
		require.Nil(t, catalog.FindRenamedLineageColumn(
			previousDef, currentDef, renamed,
		))
	})

	t.Run("column dropped by sibling remains target only after type change", func(t *testing.T) {
		varcharCol := col("c", 12, 1)
		varcharCol.Typ.Id = int32(types.T_varchar)
		tarDefs := []*plan.TableDef{
			tableDef(col("a", 1, 0), col("c", 2, 1)),
			tableDef(col("a", 10, 0), varcharCol),
		}
		baseDefs := []*plan.TableDef{
			tableDef(col("a", 1, 0), col("c", 2, 1)),
			tableDef(col("a", 20, 0)),
		}
		endpointColumns, err := dataBranchLineageEndpointColumns(
			tarDefs, []bool{false, true}, baseDefs, []bool{false, true},
		)
		require.NoError(t, err)
		require.NotContains(t, endpointColumns, "c")
	})
}

func TestCheckSchemaCompatibility_AllowsStableIdentityRename(t *testing.T) {
	baseDef := &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{Names: []string{"a"}, PkeyColName: "a"},
		Cols: []*plan.ColDef{
			{Name: "a", ColId: 1, Seqnum: 0, Primary: true, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", ColId: 2, Seqnum: 1, Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}
	targetDef := &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{Names: []string{"a"}, PkeyColName: "a"},
		Cols: []*plan.ColDef{
			{Name: "a", ColId: 1, Seqnum: 0, Primary: true, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "bb", ColId: 2, Seqnum: 1, Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}

	endpointColumns, err := dataBranchLineageEndpointColumns(
		[]*plan.TableDef{baseDef, targetDef}, []bool{false, true},
		[]*plan.TableDef{baseDef, baseDef}, []bool{false, false},
	)
	require.NoError(t, err)
	common, visible, targetOnly, err := checkSchemaCompatibilityWithResolver(
		targetDef, baseDef,
		func(targetCol *plan.ColDef) *plan.ColDef {
			if baseCol := endpointColumns[strings.ToLower(targetCol.Name)]; baseCol != nil {
				return baseCol
			}
			return catalog.FindLineageColumnByName(baseDef, targetCol)
		},
	)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1}, common)
	require.Equal(t, []int{0, 1}, visible)
	require.Empty(t, targetOnly)
}

func TestCheckSchemaCompatibility_RejectsDifferentTypeAttributes(t *testing.T) {
	tarDef := &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{Names: []string{"a"}, PkeyColName: "a"},
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "amount", Typ: plan.Type{Id: int32(types.T_decimal64), Width: 12, Scale: 2}},
		},
	}
	baseDef := &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{Names: []string{"a"}, PkeyColName: "a"},
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "amount", Typ: plan.Type{Id: int32(types.T_decimal64), Width: 12, Scale: 0}},
		},
	}

	_, _, _, err := checkSchemaCompatibility(tarDef, baseDef)
	require.ErrorContains(t, err, "different type attributes")
}

func TestCheckSchemaCompatibility_RejectsDifferentColumnNullability(t *testing.T) {
	tarDef := &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{Names: []string{"a"}, PkeyColName: "a"},
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}, NotNull: false},
		},
	}
	baseDef := &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{Names: []string{"a"}, PkeyColName: "a"},
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}, NotNull: true},
		},
	}

	_, _, _, err := checkSchemaCompatibility(tarDef, baseDef)
	require.ErrorContains(t, err, "different nullability")
}

func TestCheckSchemaCompatibility_BaseOnlyVisibleColumnRejected(t *testing.T) {
	tarDef := &plan.TableDef{
		Name: "target",
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"a"},
			PkeyColName: "a",
		},
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}
	baseDef := &plan.TableDef{
		Name: "base",
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"a"},
			PkeyColName: "a",
		},
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}

	_, _, _, err := checkSchemaCompatibility(tarDef, baseDef)
	require.Error(t, err)
	require.Contains(t, err.Error(), "base column 'b' is not present in target schema")
}

func TestCheckSchemaCompatibility_CompositePK(t *testing.T) {
	tarDef := &plan.TableDef{
		Name: "target",
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"a", "b"},
			PkeyColName: "__cpkey__",
			CompPkeyCol: &plan.ColDef{Name: "__cpkey__"},
		},
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "c", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}
	baseDef := &plan.TableDef{
		Name: "base",
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"a", "b"},
			PkeyColName: "__cpkey__",
			CompPkeyCol: &plan.ColDef{Name: "__cpkey__"},
		},
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}

	commonIdxes, commonVisibleIdxes, tarOnlyIdxes, err := checkSchemaCompatibility(tarDef, baseDef)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1}, commonIdxes)
	require.Equal(t, []int{0, 1}, commonVisibleIdxes)
	require.Equal(t, []int{2}, tarOnlyIdxes)
}

func TestCheckSchemaCompatibility_FakePKRejectsTargetOnlyColumns(t *testing.T) {
	tarDef := &plan.TableDef{
		Name: "target",
		Pkey: &plan.PrimaryKeyDef{
			PkeyColName: catalog.FakePrimaryKeyColName,
		},
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "c", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}
	baseDef := &plan.TableDef{
		Name: "base",
		Pkey: &plan.PrimaryKeyDef{
			PkeyColName: catalog.FakePrimaryKeyColName,
		},
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}

	_, _, _, err := checkSchemaCompatibility(tarDef, baseDef)
	require.Error(t, err)
	require.Contains(t, err.Error(), "require an explicit primary key")
}

func TestDataBranchCollectRelationSnapshot(t *testing.T) {
	endpointSP := types.BuildTS(300, 7)
	transitionTS := types.BuildTS(200, 3)

	require.Equal(t, endpointSP, dataBranchCollectRelationSnapshot(endpointSP, transitionTS, true))
	require.Equal(t, transitionTS, dataBranchCollectRelationSnapshot(endpointSP, transitionTS, false))
}

func TestBranchMetaInfoLCASnapshotIgnoresAlterLineageEdges(t *testing.T) {
	alterTS := types.BuildTS(200, 0)
	forkTS := types.BuildTS(100, 0)
	tarSP := types.BuildTS(300, 0)
	baseSP := types.BuildTS(250, 0)
	info := branchMetaInfo{
		pathFromLCAToTar:             []uint64{1, 2},
		pathFromLCAToTarTS:           []types.TS{{}, alterTS},
		pathFromLCAToTarLineageOnly:  []bool{false, true},
		pathFromLCAToBase:            []uint64{1, 3},
		pathFromLCAToBaseTS:          []types.TS{{}, forkTS},
		pathFromLCAToBaseLineageOnly: []bool{false, false},
	}

	require.Equal(t, forkTS, info.lcaProbeSnapshot(tarSP, baseSP))
	tarProbe, baseProbe := info.lcaProbeSnapshots(tarSP, baseSP, true)
	require.Equal(t, forkTS, tarProbe)
	require.Equal(t, forkTS, baseProbe)
}

func TestBranchMetaInfoLCASnapshotUsesEarlierObservation(t *testing.T) {
	old := types.BuildTS(100, 1)
	alter := types.BuildTS(200, 1)
	fork := types.BuildTS(300, 1)
	secondFork := types.BuildTS(400, 1)
	now := types.BuildTS(500, 1)

	for _, tc := range []struct {
		name                    string
		tarPath, basePath       []types.TS
		tarLineage, baseLineage []bool
		tarSP, baseSP, want     types.TS
		wantPickBase            types.TS
	}{
		{name: "clone against old ancestor", tarPath: []types.TS{{}, fork}, tarSP: now, baseSP: old, want: old},
		{name: "old ancestor against clone", basePath: []types.TS{{}, fork}, tarSP: old, baseSP: now, want: old},
		{name: "multi-hop clone", tarPath: []types.TS{{}, fork, secondFork}, tarSP: now, baseSP: old, want: old},
		{
			name:    "old ancestor before copy alter",
			tarPath: []types.TS{{}, alter, fork}, tarLineage: []bool{false, true, false},
			tarSP: now, baseSP: old, want: old,
		},
		{
			name:    "alter-only ancestor path is not a branch",
			tarPath: []types.TS{{}, alter}, tarLineage: []bool{false, true},
			basePath: []types.TS{{}, secondFork}, tarSP: fork, baseSP: now, want: fork,
		},
		{name: "live ancestor", tarPath: []types.TS{{}, fork}, tarSP: now, baseSP: now, want: fork},
		{
			name: "siblings", tarPath: []types.TS{{}, fork}, basePath: []types.TS{{}, secondFork},
			tarSP: now, baseSP: now, want: fork, wantPickBase: secondFork,
		},
		{name: "same table", tarSP: now, baseSP: old, want: old},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := branchMetaInfo{
				pathFromLCAToTarTS:           tc.tarPath,
				pathFromLCAToBaseTS:          tc.basePath,
				pathFromLCAToTarLineageOnly:  tc.tarLineage,
				pathFromLCAToBaseLineageOnly: tc.baseLineage,
			}
			require.Equal(t, tc.want, info.lcaProbeSnapshot(tc.tarSP, tc.baseSP))
			tarProbe, baseProbe := info.lcaProbeSnapshots(tc.tarSP, tc.baseSP, true)
			wantPickBase := tc.want
			if !tc.wantPickBase.IsEmpty() {
				wantPickBase = tc.wantPickBase
			}
			require.Equal(t, tc.want, tarProbe)
			require.Equal(t, wantPickBase, baseProbe)
		})
	}
}

func TestLCAStartFromVisibility(t *testing.T) {
	earlyFork := types.BuildTS(100, 0)
	laterFork := types.BuildTS(150, 0)
	endpoint := types.BuildTS(200, 0)
	siblings := branchMetaInfo{
		pathFromLCAToTar:    []uint64{1, 2},
		pathFromLCAToTarTS:  []types.TS{{}, laterFork},
		pathFromLCAToBase:   []uint64{1, 3},
		pathFromLCAToBaseTS: []types.TS{{}, earlyFork},
	}

	t.Run("earlier sibling visibility proves the shared history boundary", func(t *testing.T) {
		require.Equal(t, earlyFork, siblings.lcaStartFromVisibility(endpoint, endpoint, laterFork, earlyFork))
	})
	t.Run("later sibling alone has no evidence at the earlier fork", func(t *testing.T) {
		require.Equal(t, types.TS{}, siblings.lcaStartFromVisibility(endpoint, endpoint, laterFork, types.TS{}))
	})
	t.Run("historical parent endpoint comes before the fork", func(t *testing.T) {
		info := siblings
		info.pathFromLCAToBase = []uint64{1}
		info.pathFromLCAToBaseTS = []types.TS{{}}
		parentSnapshot := types.BuildTS(120, 0)
		require.Equal(t, types.TS{}, info.lcaStartFromVisibility(endpoint, parentSnapshot, laterFork, types.TS{}))
	})
	t.Run("physical transition precedes the logical forks", func(t *testing.T) {
		info := siblings
		transition := types.BuildTS(80, 0)
		info.pathFromLCAToTar = []uint64{1, 4, 2}
		info.pathFromLCAToTarTS = []types.TS{{}, transition, laterFork}
		info.pathFromLCAToTarLineageOnly = []bool{false, true, false}
		require.Equal(t, transition, info.lcaStartFromVisibility(endpoint, endpoint, transition, earlyFork))
		require.Equal(t, types.TS{}, info.lcaStartFromVisibility(endpoint, endpoint, types.TS{}, earlyFork))
	})
}

func TestDataBranchMergeRejectsDestinationSnapshot(t *testing.T) {
	stmt, err := mysql.ParseOne(context.Background(), "data branch merge t1 into t0{snapshot='s'} when conflict fail", 1)
	require.NoError(t, err)
	defer stmt.Free()
	err = handleBranchMerge(nil, nil, stmt.(*tree.DataBranchMerge))
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
	require.ErrorContains(t, err, "destination snapshot option is not supported for DATA BRANCH MERGE")
}

func TestDataBranchSiblingPickProbeGenerationSelection(t *testing.T) {
	const oldID, newID, earlyID, lateID = uint64(1), uint64(2), uint64(3), uint64(4)
	earlyFork, copyAlter, lateFork := types.BuildTS(100, 0), types.BuildTS(200, 0), types.BuildTS(300, 0)
	now := types.BuildTS(400, 0)
	info := branchMetaInfo{
		lcaTableId:                   oldID,
		pathFromLCAToTar:             []uint64{oldID, newID, lateID},
		pathFromLCAToTarTS:           []types.TS{{}, copyAlter, lateFork},
		pathFromLCAToTarLineageOnly:  []bool{false, true, false},
		pathFromLCAToBase:            []uint64{oldID, earlyID},
		pathFromLCAToBaseTS:          []types.TS{{}, earlyFork},
		pathFromLCAToBaseLineageOnly: []bool{false, false},
	}
	tarID, baseID := info.lcaProbeTableIDs(true)
	require.Equal(t, newID, tarID)
	require.Equal(t, oldID, baseID)
	tarID, baseID = info.lcaProbeTableIDs(false)
	require.Equal(t, oldID, tarID)
	require.Equal(t, oldID, baseID)

	var tables tableStuff
	tables.def.lcaColNames = []string{"id", "v"}
	tables.def.tarLCAColNames = []string{"id", "w"}
	tables.def.baseLCAColNames = []string{"id", "v"}
	pick := compositeOption{preservePickConflicts: true}
	late := sideTableStuffForLCAProbe(tables, pick, info, now, now, false)
	require.Equal(t, newID, late.lcaProbeTableId)
	require.Equal(t, []string{"id", "w"}, late.def.lcaColNames)
	early := sideTableStuffForLCAProbe(tables, pick, info, now, now, true)
	require.Zero(t, early.lcaProbeTableId)
	require.Equal(t, []string{"id", "v"}, early.def.lcaColNames)
	for _, forBase := range []bool{false, true} {
		diff := sideTableStuffForLCAProbe(tables, compositeOption{}, info, now, now, forBase)
		require.Zero(t, diff.lcaProbeTableId)
		require.Equal(t, []string{"id", "v"}, diff.def.lcaColNames)
	}
}
