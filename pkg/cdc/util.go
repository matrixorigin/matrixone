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
	"crypto/aes"
	"crypto/cipher"
	cryptorand "crypto/rand"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"fmt"
	"math"
	"math/rand"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/mysql"
)

// escapeSQLString escapes special characters in SQL string literals to prevent SQL injection.
//
// It follows the SQL standard escaping rules:
//  1. Single quotes (') are escaped as double single quotes (”)
//  2. Backslashes (\) are escaped as double backslashes (\\)
//
// This function is critical for security: it prevents SQL injection attacks by ensuring
// that user-provided strings (TaskId, DBName, TableName, ErrMsg) cannot break out of
// string literals and execute arbitrary SQL commands.
//
// Example:
//
//	Input:  "task'; DROP TABLE users; --"
//	Output: "task''; DROP TABLE users; --"
//	Result: The SQL will treat this as a literal string value, not as SQL commands
func escapeSQLString(s string) string {
	// Replace backslash first (before replacing quotes) to avoid double-escaping
	s = strings.ReplaceAll(s, `\`, `\\`)
	// Replace single quotes with double single quotes (SQL standard escaping)
	s = strings.ReplaceAll(s, "'", "''")
	return s
}

// extractRowFromEveryVector gets the j row from the every vector and outputs the row
// bat columns layout:
// 1. data: user defined cols | cpk (if needed) | commit-ts
// 2. tombstone: pk/cpk | commit-ts
// return user defined cols for data or only one cpk column for tombstone
func extractRowFromEveryVector(
	ctx context.Context,
	dataSet *batch.Batch,
	rowIndex int,
	row []any,
) error {
	for i := 0; i < len(row); i++ {
		vec := dataSet.Vecs[i]
		rowIndexBackup := rowIndex
		if vec.IsConstNull() {
			row[i] = nil
			continue
		}
		if vec.IsConst() {
			rowIndex = 0
		}

		if err := extractRowFromVector(ctx, vec, i, row, rowIndex); err != nil {
			return err
		}
		rowIndex = rowIndexBackup
	}
	return nil
}

//func extractRowFromWantedVecs(
//	ctx context.Context,
//	dataSet *batch.Batch,
//	rowIndex int,
//	wantedVecIdxes []int,
//	row []any,
//) error {
//	for i := 0; i < len(row); i++ {
//		vec := dataSet.Vecs[wantedVecIdxes[i]]
//		rowIndexBackup := rowIndex
//		if vec.IsConstNull() {
//			row[i] = nil
//			continue
//		}
//		if vec.IsConst() {
//			rowIndex = 0
//		}
//
//		err := extractRowFromVector(ctx, vec, i, row, rowIndex)
//		if err != nil {
//			return err
//		}
//		rowIndex = rowIndexBackup
//	}
//	return nil
//}

// extractRowFromVector gets the rowIndex row from the i vector
func extractRowFromVector(ctx context.Context, vec *vector.Vector, i int, row []any, rowIndex int) error {
	if vec.IsConstNull() || vec.GetNulls().Contains(uint64(rowIndex)) {
		row[i] = nil
		return nil
	}

	switch vec.GetType().Oid { //get col
	case types.T_json:
		row[i] = types.DecodeJson(vec.CloneBytesAt(rowIndex))
	case types.T_bool:
		row[i] = vector.GetFixedAtWithTypeCheck[bool](vec, rowIndex)
	case types.T_bit:
		row[i] = vector.GetFixedAtWithTypeCheck[uint64](vec, rowIndex)
	case types.T_int8:
		row[i] = vector.GetFixedAtWithTypeCheck[int8](vec, rowIndex)
	case types.T_uint8:
		row[i] = vector.GetFixedAtWithTypeCheck[uint8](vec, rowIndex)
	case types.T_int16:
		row[i] = vector.GetFixedAtWithTypeCheck[int16](vec, rowIndex)
	case types.T_uint16:
		row[i] = vector.GetFixedAtWithTypeCheck[uint16](vec, rowIndex)
	case types.T_int32:
		row[i] = vector.GetFixedAtWithTypeCheck[int32](vec, rowIndex)
	case types.T_uint32:
		row[i] = vector.GetFixedAtWithTypeCheck[uint32](vec, rowIndex)
	case types.T_int64:
		row[i] = vector.GetFixedAtWithTypeCheck[int64](vec, rowIndex)
	case types.T_uint64:
		row[i] = vector.GetFixedAtWithTypeCheck[uint64](vec, rowIndex)
	case types.T_float32:
		row[i] = vector.GetFixedAtWithTypeCheck[float32](vec, rowIndex)
	case types.T_float64:
		row[i] = vector.GetFixedAtWithTypeCheck[float64](vec, rowIndex)
	case types.T_char, types.T_varchar, types.T_blob, types.T_text, types.T_binary, types.T_varbinary, types.T_datalink:
		row[i] = vec.CloneBytesAt(rowIndex)
	case types.T_array_float32:
		// NOTE: Don't merge it with T_varchar. You will get raw binary in the SQL output
		//+------------------------------+
		//| abs(cast([1,2,3] as vecf32)) |
		//+------------------------------+
		//|   �?   @  @@                  |
		//+------------------------------+
		row[i] = vector.GetArrayAt[float32](vec, rowIndex)
	// Narrow vector element types — kept separate from T_varchar for the same
	// raw-binary reason noted above. Without these, CDC on a table with a
	// bf16/f16/int8/uint8 vector column fails permanently on the first row.
	case types.T_array_bf16:
		row[i] = vector.GetArrayAt[types.BF16](vec, rowIndex)
	case types.T_array_float16:
		row[i] = vector.GetArrayAt[types.Float16](vec, rowIndex)
	case types.T_array_int8:
		row[i] = vector.GetArrayAt[int8](vec, rowIndex)
	case types.T_array_uint8:
		row[i] = vector.GetArrayAt[uint8](vec, rowIndex)
	case types.T_array_float64:
		row[i] = vector.GetArrayAt[float64](vec, rowIndex)
	case types.T_date:
		row[i] = vector.GetFixedAtWithTypeCheck[types.Date](vec, rowIndex)
	case types.T_datetime:
		scale := vec.GetType().Scale
		row[i] = vector.GetFixedAtWithTypeCheck[types.Datetime](vec, rowIndex).String2(scale)
	case types.T_time:
		scale := vec.GetType().Scale
		row[i] = vector.GetFixedAtWithTypeCheck[types.Time](vec, rowIndex).String2(scale)
	case types.T_timestamp:
		scale := vec.GetType().Scale
		//TODO:get the right timezone
		//timeZone := ses.GetTimeZone()
		timeZone := time.UTC
		row[i] = vector.GetFixedAtWithTypeCheck[types.Timestamp](vec, rowIndex).String2(timeZone, scale)
	case types.T_decimal64:
		scale := vec.GetType().Scale
		row[i] = vector.GetFixedAtWithTypeCheck[types.Decimal64](vec, rowIndex).Format(scale)
	case types.T_decimal128:
		scale := vec.GetType().Scale
		row[i] = vector.GetFixedAtWithTypeCheck[types.Decimal128](vec, rowIndex).Format(scale)
	case types.T_decimal256:
		row[i] = vector.GetFixedAtWithTypeCheck[types.Decimal256](vec, rowIndex).Format(vec.GetType().Scale)
	case types.T_uuid:
		row[i] = vector.GetFixedAtWithTypeCheck[types.Uuid](vec, rowIndex).String()
	case types.T_Rowid:
		row[i] = vector.GetFixedAtWithTypeCheck[types.Rowid](vec, rowIndex)
	case types.T_Blockid:
		row[i] = vector.GetFixedAtWithTypeCheck[types.Blockid](vec, rowIndex)
	case types.T_TS:
		row[i] = vector.GetFixedAtWithTypeCheck[types.TS](vec, rowIndex)
	case types.T_enum:
		row[i] = vector.GetFixedAtWithTypeCheck[types.Enum](vec, rowIndex)
	default:
		logutil.Error(
			"Failed to extract row from vector, unsupported type",
			zap.Int("typeID", int(vec.GetType().Oid)))
		return moerr.NewInternalErrorf(ctx, "extractRowFromVector : unsupported type %d", vec.GetType().Oid)
	}
	return nil
}

// appendExactDecimal keeps key comparisons in decimal arithmetic. A string literal
// can trigger a float comparison and match an adjacent key.
func appendExactDecimal(ctx context.Context, buf []byte, value string, declaredWidth int32) ([]byte, error) {
	integer, fraction, _ := strings.Cut(value, ".")
	// Legacy coefficients can exceed their declared precision. Ignore fractional
	// trailing zeros so a stored 100000 in DECIMAL(65,60) remains representable.
	fraction = strings.TrimRight(fraction, "0")
	integerDigits := len(strings.TrimLeft(integer, "-0"))
	width := max(int(declaredWidth), integerDigits+len(fraction), 1)
	if width > 65 {
		return nil, moerr.NewInternalErrorf(ctx, "CDC decimal key requires %d digits for an exact SQL literal", width)
	}
	literal := integer
	if fraction != "" {
		// A 38-place fraction needs every digit of DECIMAL128. Use a numeric
		// literal without the leading zero: older sinks reparse even a wider
		// string CAST through Decimal128 when assigning it to a column.
		if integerDigits == 0 && len(fraction) == 38 {
			return append(buf, (strings.TrimSuffix(integer, "0") + "." + fraction)...), nil
		}
		literal += "." + fraction
	}
	return fmt.Appendf(buf, "cast('%s' as decimal(%d,%d))", literal, width, len(fraction)), nil
}

func convertColIntoSql(
	ctx context.Context,
	data any,
	typ *types.Type,
	sqlBuff []byte) ([]byte, error) {
	if data == nil {
		sqlBuff = appendString(sqlBuff, "NULL")
		return sqlBuff, nil
	}
	var temp string
	switch typ.Oid { //get col
	case types.T_json:
		sqlBuff = appendByte(sqlBuff, '\'')
		temp = data.(bytejson.ByteJson).String()
		temp = strings.Replace(temp, "\\", "\\\\", -1)
		temp = strings.Replace(temp, "'", "\\'", -1)
		sqlBuff = appendString(sqlBuff, temp)
		sqlBuff = appendByte(sqlBuff, '\'')
	case types.T_bool:
		b := data.(bool)
		if b {
			temp = "true"
		} else {
			temp = "false"
		}
		sqlBuff = appendString(sqlBuff, temp)
	case types.T_bit:
		value := data.(uint64)
		bitLength := typ.Width
		byteLength := (bitLength + 7) / 8
		b := types.EncodeUint64(&value)[:byteLength]
		slices.Reverse(b)
		sqlBuff = appendByte(sqlBuff, '\'')
		sqlBuff = appendBytes(sqlBuff, b)
		sqlBuff = appendByte(sqlBuff, '\'')
	case types.T_int8:
		value := data.(int8)
		sqlBuff = appendInt64(sqlBuff, int64(value))
	case types.T_uint8:
		value := data.(uint8)
		sqlBuff = appendUint64(sqlBuff, uint64(value))
	case types.T_int16:
		value := data.(int16)
		sqlBuff = appendInt64(sqlBuff, int64(value))
	case types.T_uint16:
		value := data.(uint16)
		sqlBuff = appendUint64(sqlBuff, uint64(value))
	case types.T_int32:
		value := data.(int32)
		sqlBuff = appendInt64(sqlBuff, int64(value))
	case types.T_uint32:
		value := data.(uint32)
		sqlBuff = appendUint64(sqlBuff, uint64(value))
	case types.T_int64:
		value := data.(int64)
		sqlBuff = appendInt64(sqlBuff, value)
	case types.T_uint64:
		value := data.(uint64)
		sqlBuff = appendUint64(sqlBuff, value)
	case types.T_float32:
		value := data.(float32)
		sqlBuff = appendFloat64(sqlBuff, float64(value), 32)
	case types.T_float64:
		value := data.(float64)
		sqlBuff = appendFloat64(sqlBuff, value, 64)
	case types.T_binary, types.T_varbinary, types.T_blob:
		sqlBuff = appendHex(sqlBuff, data.([]byte))
	case types.T_char,
		types.T_varchar,
		types.T_text,
		types.T_datalink:
		value := string(data.([]byte))
		value = strings.Replace(value, "\\", "\\\\", -1)
		value = strings.Replace(value, "'", "\\'", -1)
		sqlBuff = appendByte(sqlBuff, '\'')
		sqlBuff = appendBytes(sqlBuff, []byte(value))
		sqlBuff = appendByte(sqlBuff, '\'')
	case types.T_array_float32:
		// NOTE: Don't merge it with T_varchar. You will get raw binary in the SQL output
		//+------------------------------+
		//| abs(cast([1,2,3] as vecf32)) |
		//+------------------------------+
		//|   �?   @  @@                  |
		//+------------------------------+
		value := data.([]float32)
		sqlBuff = appendByte(sqlBuff, '\'')
		sqlBuff = appendString(sqlBuff, types.ArrayToString(value))
		sqlBuff = appendByte(sqlBuff, '\'')
	case types.T_array_float64:
		value := data.([]float64)
		sqlBuff = appendByte(sqlBuff, '\'')
		sqlBuff = appendString(sqlBuff, types.ArrayToString(value))
		sqlBuff = appendByte(sqlBuff, '\'')
	// Narrow vector element types — ArrayToString is generic over
	// types.ArrayElement, so each decodes to its own slice type and formats the
	// same way. Quoted like the f32/f64 cases.
	case types.T_array_bf16:
		value := data.([]types.BF16)
		sqlBuff = appendByte(sqlBuff, '\'')
		sqlBuff = appendString(sqlBuff, types.ArrayToString(value))
		sqlBuff = appendByte(sqlBuff, '\'')
	case types.T_array_float16:
		value := data.([]types.Float16)
		sqlBuff = appendByte(sqlBuff, '\'')
		sqlBuff = appendString(sqlBuff, types.ArrayToString(value))
		sqlBuff = appendByte(sqlBuff, '\'')
	case types.T_array_int8:
		value := data.([]int8)
		sqlBuff = appendByte(sqlBuff, '\'')
		sqlBuff = appendString(sqlBuff, types.ArrayToString(value))
		sqlBuff = appendByte(sqlBuff, '\'')
	case types.T_array_uint8:
		value := data.([]uint8)
		sqlBuff = appendByte(sqlBuff, '\'')
		sqlBuff = appendString(sqlBuff, types.ArrayToString(value))
		sqlBuff = appendByte(sqlBuff, '\'')
	case types.T_date:
		value := data.(types.Date)
		sqlBuff = appendByte(sqlBuff, '\'')
		sqlBuff = appendString(sqlBuff, value.String())
		sqlBuff = appendByte(sqlBuff, '\'')
	case types.T_decimal64, types.T_decimal128, types.T_decimal256:
		// Vector rows are preformatted, while unpacked composite keys are native.
		switch v := data.(type) {
		case string:
			temp = v
		case interface{ Format(int32) string }:
			temp = v.Format(typ.Scale)
		default:
			return nil, moerr.NewInternalErrorf(ctx, "cannot format %T for CDC decimal column", data)
		}
		return appendExactDecimal(ctx, sqlBuff, temp, typ.Width)
	case types.T_datetime, types.T_time, types.T_timestamp, types.T_uuid:
		switch v := data.(type) {
		case string:
			temp = v
		case types.Datetime:
			temp = v.String2(typ.Scale)
		case types.Time:
			temp = v.String2(typ.Scale)
		case types.Timestamp:
			// Existing sinks may have interpreted UTC text in their local time zone.
			// Without that history a timestamp predicate could delete a different key.
			return nil, moerr.NewInternalError(ctx, "CDC cannot safely render a native TIMESTAMP composite key without the sink time zone")
		case types.Uuid:
			temp = v.String()
		default:
			return nil, moerr.NewInternalErrorf(ctx, "cannot format %T for CDC column type %s", data, typ.Oid)
		}
		sqlBuff = appendByte(sqlBuff, '\'')
		sqlBuff = appendString(sqlBuff, temp)
		sqlBuff = appendByte(sqlBuff, '\'')
	case types.T_Rowid:
		value := data.(types.Rowid)
		sqlBuff = appendByte(sqlBuff, '\'')
		sqlBuff = appendString(sqlBuff, value.String())
		sqlBuff = appendByte(sqlBuff, '\'')
	case types.T_Blockid:
		value := data.(types.Blockid)
		sqlBuff = appendByte(sqlBuff, '\'')
		sqlBuff = appendString(sqlBuff, value.String())
		sqlBuff = appendByte(sqlBuff, '\'')
	case types.T_TS:
		value := data.(types.TS)
		sqlBuff = appendByte(sqlBuff, '\'')
		sqlBuff = appendString(sqlBuff, value.ToString())
		sqlBuff = appendByte(sqlBuff, '\'')
	case types.T_enum:
		value := data.(types.Enum)
		// A quoted number may be a declared ENUM label. A numeric literal is
		// an ordinal in both MatrixOne and MySQL.
		sqlBuff = strconv.AppendUint(sqlBuff, uint64(value), 10)
	default:
		logutil.Error(
			"Failed to extract row from vector, unsupported type",
			zap.Int("typeID", int(typ.Oid)))
		return nil, moerr.NewInternalErrorf(ctx, "extractRowFromVector : unsupported type %d", typ.Oid)
	}

	return sqlBuff, nil
}

func appendHex(dst []byte, src []byte) []byte {
	dst = append(dst, "x'"...)
	dst = hex.AppendEncode(dst, src)
	dst = append(dst, '\'')
	return dst
}

func appendByte(buf []byte, d byte) []byte {
	return append(buf, d)
}

func appendBytes(buf []byte, data []byte) []byte {
	return append(buf, data...)
}

func appendString(buf []byte, s string) []byte {
	return appendBytes(buf, []byte(s))
}

func appendInt64(buf []byte, value int64) []byte {
	return strconv.AppendInt(buf, value, 10)
}

func appendUint64(buf []byte, value uint64) []byte {
	return strconv.AppendUint(buf, value, 10)
}

func appendFloat64(buf []byte, value float64, bitSize int) []byte {
	if !math.IsInf(value, 0) {
		buf = strconv.AppendFloat(buf, value, 'f', -1, bitSize)
	} else {
		if math.IsInf(value, 1) {
			buf = append(buf, []byte("+Infinity")...)
		} else {
			buf = append(buf, []byte("-Infinity")...)
		}
	}
	return buf
}

func floatArrayToString[T float32 | float64](arr []T) string {
	str := "'["
	for i, v := range arr {
		if i == 0 {
			str += fmt.Sprintf("%f", v)
		} else {
			str += fmt.Sprintf(",%f", v)
		}
	}
	str += "]'"
	return str
}

//func getPkIdxesAndTypes(ctx context.Context, tableDef *plan.TableDef) (pkIdxes []int, pkAndTsTypes []*types.Type, err error) {
//	pkIdxes = make([]int, 0, len(tableDef.Pkey.Names))
//	pkAndTsTypes = make([]*types.Type, 0, len(tableDef.Pkey.Names)+1)
//	for _, colName := range tableDef.Pkey.Names {
//		idx, ok := tableDef.Name2ColIndex[colName]
//		if !ok {
//			err = moerr.NewInternalErrorf(ctx, "pk column %s not found", colName)
//			return
//		}
//
//		pkIdxes = append(pkIdxes, int(idx))
//
//		col := tableDef.Cols[idx]
//		pkAndTsTypes = append(pkAndTsTypes, &types.Type{
//			Oid:   types.T(col.Typ.Id),
//			Width: col.Typ.Width,
//			Scale: col.Typ.Scale,
//		})
//	}
//	pkAndTsTypes = append(pkAndTsTypes, &types.Type{
//		Oid:  types.T_TS,
//		Size: types.TxnTsSize,
//	})
//	return
//}
//
//// getPksFromBat gets the pk from the bat, pk is separated by ',' if it's a multi-column pk
//func getAllPkAndTsFromBat(
//	ctx context.Context,
//	bat *batch.Batch,
//	tableDef *plan.TableDef,
//	isDelete bool,
//) (pks []string, err error) {
//	if bat == nil || len(bat.Vecs) == 0 {
//		return
//	}
//
//	pkIdxes, pkAndTsTypes, err := getPkIdxesAndTypes(ctx, tableDef)
//	if err != nil {
//		return
//	}
//
//	// pk and ts
//	var wantedIdxes []int
//	if isDelete {
//		wantedIdxes = []int{0, 1}
//	} else {
//		wantedIdxes = append(pkIdxes, len(bat.Vecs)-1)
//	}
//	readRow := make([]any, len(wantedIdxes))
//	dataRow := make([]any, len(pkAndTsTypes))
//
//	pks = make([]string, bat.Vecs[0].Length())
//	for i := 0; i < len(pks); i++ {
//		if pks[i], err = getPkAndTsFromRow(ctx, bat, isDelete, i, pkAndTsTypes, wantedIdxes, readRow, dataRow); err != nil {
//			return
//		}
//	}
//	return
//}
//
//func getRowPkAndTsFromBat(
//	ctx context.Context,
//	bat *batch.Batch,
//	tableDef *plan.TableDef,
//	isDelete bool,
//	offset int,
//) (s string, err error) {
//	if bat == nil || len(bat.Vecs) == 0 || offset < 0 || offset >= bat.Vecs[0].Length() {
//		return
//	}
//
//	pkIdxes, pkAndTsTypes, err := getPkIdxesAndTypes(ctx, tableDef)
//	if err != nil {
//		return
//	}
//
//	// pk and ts
//	var wantedIdxes []int
//	if isDelete {
//		wantedIdxes = []int{0, 1}
//	} else {
//		wantedIdxes = append(pkIdxes, len(bat.Vecs)-1)
//	}
//	readRow := make([]any, len(wantedIdxes))
//	dataRow := make([]any, len(pkAndTsTypes))
//
//	return getPkAndTsFromRow(ctx, bat, isDelete, offset, pkAndTsTypes, wantedIdxes, readRow, dataRow)
//}
//
//func getPkAndTsFromRow(
//	ctx context.Context,
//	bat *batch.Batch,
//	isDelete bool,
//	offset int,
//	pkAndTsTypes []*types.Type,
//	wantedIdxes []int,
//	readRow []any,
//	dataRow []any,
//) (s string, err error) {
//	if err = extractRowFromWantedVecs(ctx, bat, offset, wantedIdxes, readRow); err != nil {
//		return
//	}
//
//	row := &readRow
//	if isDelete && len(pkAndTsTypes) > 2 {
//		// composite pk
//		var pkTuple types.Tuple
//		if pkTuple, _, err = unpackWithSchema(readRow[0].([]byte)); err != nil {
//			return
//		}
//
//		for j := range pkTuple {
//			dataRow[j] = pkTuple[j]
//		}
//		dataRow[len(pkTuple)] = readRow[1]
//
//		row = &dataRow
//	}
//
//	pkBytes := make([]byte, 0, 64)
//	for j := range pkAndTsTypes {
//		if j != 0 {
//			pkBytes = appendByte(pkBytes, ',')
//		}
//		if pkBytes, err = convertColIntoSql(ctx, (*row)[j], pkAndTsTypes[j], pkBytes); err != nil {
//			return
//		}
//	}
//	s = string(pkBytes)
//	return
//}

var OpenDbConn = func(ctx context.Context, user, password string, ip string, port int, timeout string) (db *sql.DB, err error) {
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	logutil.Info("cdc.util.open_db_conn", zap.String("timeout", timeout))
	cfg, err := makeMysqlConfig(user, password, ip, port, timeout)
	if err != nil {
		return nil, err
	}
	for i := 0; i < 3; i++ {
		if db, err = tryConn(ctx, cfg); err == nil || isTaskLeaseError(err) {
			return
		}
		v2.CdcMysqlConnErrorCounter.Inc()
		if i == 2 {
			break
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}
	logutil.Error("cdc.util.open_db_conn_failed", zap.Error(err))
	return
}

func makeMysqlConfig(user, password string, ip string, port int, timeout string) (*mysql.Config, error) {
	timeoutDuration, err := time.ParseDuration(timeout)
	if err != nil {
		return nil, err
	}
	cfg := mysql.NewConfig()
	cfg.User = user
	cfg.Passwd = password
	cfg.Net = "tcp"
	cfg.Addr = net.JoinHostPort(ip, strconv.Itoa(port))
	cfg.Timeout = timeoutDuration
	cfg.ReadTimeout = timeoutDuration
	cfg.WriteTimeout = timeoutDuration
	cfg.MultiStatements = true
	return cfg, nil
}

// database/sql may reconnect inside ExecContext or BeginTx. Recheck the
// owner's lease after the handshake, before the pool can use the connection.
type leasedConnector struct {
	driver.Connector
	lease taskservice.TaskLease
}

func (c leasedConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	if err := c.lease.EnsureValid(ctx); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

func newSinkDB(ctx context.Context, connector driver.Connector) *sql.DB {
	// The pool may open a connection using its own background context.
	if lease := taskservice.TaskLeaseFromContext(ctx); lease != nil {
		connector = leasedConnector{Connector: connector, lease: lease}
	}
	db := sql.OpenDB(connector)
	db.SetConnMaxLifetime(3 * time.Minute)
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	return db
}

var tryConn = func(ctx context.Context, cfg *mysql.Config) (*sql.DB, error) {
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		return nil, err
	}
	db := newSinkDB(ctx, connector)
	timer := time.NewTimer(time.Millisecond * 100)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		_ = db.Close()
		return nil, ctx.Err()
	case <-timer.C:
	}

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, err
}

var GetTxnOp = func(
	ctx context.Context,
	cnEngine engine.Engine,
	cnTxnClient client.TxnClient,
	info string,
) (client.TxnOperator, error) {
	nowTs := cnEngine.LatestLogtailAppliedTime()
	createByOpt := client.WithTxnCreateBy(
		0,
		"",
		info,
		0)
	return cnTxnClient.New(ctx, nowTs, createByOpt)
}

var GetTxn = func(
	ctx context.Context,
	cnEngine engine.Engine,
	txnOp client.TxnOperator,
) error {
	return cnEngine.New(ctx, txnOp)
}

var FinishTxnOp = func(ctx context.Context, inputErr error, txnOp client.TxnOperator, cnEngine engine.Engine) {
	//same timeout value as it in frontend
	ctx2, cancel := context.WithTimeoutCause(ctx, cnEngine.Hints().CommitOrRollbackTimeout, moerr.CauseFinishTxnOp)
	defer cancel()
	if inputErr != nil {
		_ = txnOp.Rollback(ctx2)
	} else {
		_ = txnOp.Commit(ctx2)
	}
}

var GetRelationById = func(ctx context.Context, cnEngine engine.Engine, txnOp client.TxnOperator, tableId uint64) (dbName string, tblName string, rel engine.Relation, err error) {
	return cnEngine.GetRelationById(ctx, txnOp, tableId)
}

var GetSnapshotTS = func(txnOp client.TxnOperator) timestamp.Timestamp {
	return txnOp.SnapshotTS()
}

var CollectChanges = func(ctx context.Context, rel engine.Relation, fromTs, toTs types.TS, mp *mpool.MPool) (engine.ChangesHandle, error) {
	return rel.CollectChanges(ctx, fromTs, toTs, true, mp)
}

func enterRunSQL(
	ctx context.Context,
	txnOp client.TxnOperator,
	sql string,
	rejectionAware bool,
) (func(), error) {
	if txnOp == nil {
		return func() {}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	_, cancel := context.WithCancel(ctx)
	var (
		token uint64
		err   error
	)
	if rejectionAware {
		token, err = client.TryEnterRunSqlWithTokenAndSQL(txnOp, cancel, sql)
	} else {
		token = txnOp.EnterRunSqlWithTokenAndSQL(cancel, sql)
	}
	if err != nil {
		cancel()
		return func() {}, err
	}
	return func() {
		txnOp.ExitRunSqlWithToken(token)
		cancel()
	}, nil
}

// EnterRunSql preserves the original, non-rejecting API contract. Callers that
// need an admission error should use TryEnterRunSql.
var EnterRunSql = func(ctx context.Context, txnOp client.TxnOperator, sql string) func() {
	finish, _ := enterRunSQL(ctx, txnOp, sql, false)
	return finish
}

// TryEnterRunSql registers one SQL execution and reports admission rejection.
var TryEnterRunSql = func(ctx context.Context, txnOp client.TxnOperator, sql string) (func(), error) {
	return enterRunSQL(ctx, txnOp, sql, true)
}

var GetTableDef = func(
	ctx context.Context,
	txnOp client.TxnOperator,
	cnEngine engine.Engine,
	tblId uint64,
) (*plan.TableDef, error) {
	ctx, cancel := context.WithTimeoutCause(ctx, time.Minute*5, moerr.CauseGetTableDef)
	defer cancel()
	_, _, rel, err := cnEngine.GetRelationById(ctx, txnOp, tblId)
	if err != nil {
		return nil, err
	}

	return rel.CopyTableDef(ctx), nil
}

const (
	InitKeyId           = "4e3da275-5003-4ca0-8667-5d3cdbecdd35"
	InsertDataKeyFormat = "replace into mo_catalog.mo_data_key (account_id, key_id, encrypted_key) values (%d, '%s', '%s')"
)

var (
	aesKeyMu sync.RWMutex
	AesKey   string
)

func GetAesKey() string {
	aesKeyMu.RLock()
	key := AesKey
	aesKeyMu.RUnlock()
	return key
}

func SetAesKey(key string) {
	aesKeyMu.Lock()
	AesKey = key
	aesKeyMu.Unlock()
}

func EnsureAesKey(load func() (string, error)) error {
	if len(GetAesKey()) > 0 {
		return nil
	}
	aesKeyMu.Lock()
	defer aesKeyMu.Unlock()
	if len(AesKey) > 0 {
		return nil
	}
	key, err := load()
	if err != nil {
		return err
	}
	AesKey = key
	return nil
}

func AesCFBEncode(data []byte) (string, error) {
	return aesCFBEncodeWithKey(data, []byte(GetAesKey()))
}

func AesCFBEncodeWithKey(data []byte, aesKey []byte) (string, error) {
	return aesCFBEncodeWithKey(data, aesKey)
}

func aesCFBEncodeWithKey(data []byte, aesKey []byte) (string, error) {
	if len(aesKey) == 0 {
		return "", moerr.NewInternalErrorNoCtx("AesKey is not initialized")
	}

	block, err := aes.NewCipher(aesKey)
	if err != nil {
		return "", err
	}

	encoded := make([]byte, aes.BlockSize+len(data))
	iv := encoded[:aes.BlockSize]
	salt := generateSalt(aes.BlockSize)
	copy(iv, salt)
	stream := cipher.NewCTR(block, iv)
	stream.XORKeyStream(encoded[aes.BlockSize:], data)
	return hex.EncodeToString(encoded), nil
}

func AesCFBDecode(ctx context.Context, data string) (string, error) {
	return AesCFBDecodeWithKey(ctx, data, []byte(GetAesKey()))
}

var AesCFBDecodeWithKey = func(ctx context.Context, data string, aesKey []byte) (string, error) {
	if len(aesKey) == 0 {
		return "", moerr.NewInternalErrorNoCtx("AesKey is not initialized")
	}

	encodedData, err := hex.DecodeString(data)
	if err != nil {
		return "", err
	}
	block, err := aes.NewCipher(aesKey)
	if err != nil {
		return "", err
	}
	if len(encodedData) < aes.BlockSize {
		return "", moerr.NewInternalError(ctx, "encoded string is too short")
	}
	iv := encodedData[:aes.BlockSize]
	encodedData = encodedData[aes.BlockSize:]
	stream := cipher.NewCTR(block, iv)
	stream.XORKeyStream(encodedData, encodedData)
	return string(encodedData), nil
}

func generateSalt(n int) []byte {
	buf := make([]byte, n)
	r := rand.New(rand.NewSource(time.Now().UTC().UnixNano()))
	r.Read(buf)
	for i := 0; i < n; i++ {
		buf[i] &= 0x7f
		if buf[i] == 0 || buf[i] == '$' {
			buf[i]++
		}
	}
	return buf
}

var (
	encrypt        = aesCFBEncodeWithKey
	cryptoRandRead = cryptorand.Read
)

func GetInitDataKeySql(kek string) (_ string, err error) {
	aesKey := make([]byte, 32)
	if _, err = cryptoRandRead(aesKey); err != nil {
		return
	}

	encryptedKey, err := encrypt(aesKey, []byte(kek))
	if err != nil {
		return
	}

	return fmt.Sprintf(InsertDataKeyFormat, catalog.System_Account, InitKeyId, encryptedKey), nil
}

func batchRowCount(bat *batch.Batch) int {
	if bat == nil || len(bat.Vecs) == 0 {
		return 0
	}
	return bat.Vecs[0].Length()
}

// AddSingleQuotesJoin [a, b, c] -> 'a','b','c'
func AddSingleQuotesJoin(s []string) string {
	if len(s) == 0 {
		return ""
	}
	return "'" + strings.Join(s, "','") + "'"
}

func GenDbTblKey(dbName, tblName string) string {
	return dbName + "." + tblName
}

func SplitDbTblKey(dbTblKey string) (dbName, tblName string) {
	s := strings.Split(dbTblKey, ".")
	if len(s) != 2 {
		return
	}
	return s[0], s[1]
}

// uriHasPrefix
func uriHasPrefix(uri string, prefix string) bool {
	if len(uri) < len(prefix) || strings.ToLower(uri[:len(prefix)]) != prefix {
		return false
	}
	return true
}

/*
ExtractUriInfo extracts the uriInfo
return serialized uriInfo
*/
func ExtractUriInfo(
	ctx context.Context,
	uri string,
	uriPrefix string,
) (string, UriInfo, error) {
	ok, uriInfo := compositedUriInfo(uri, uriPrefix)
	if !ok {
		return "", UriInfo{}, moerr.NewInternalErrorf(ctx, "invalid uri format: %s", uri)
	}

	jsonUriInfo, err := JsonEncode(&uriInfo)
	if err != nil {
		return "", UriInfo{}, err
	}
	return jsonUriInfo, uriInfo, nil
}

// compositedUriInfo uri according to the format: mysql://root:111@127.0.0.1:6001
// if valid, return true and extracted info
func compositedUriInfo(uri string, uriPrefix string) (bool, UriInfo) {
	if !uriHasPrefix(uri, uriPrefix) {
		return false, UriInfo{}
	}
	//locate user password
	rest := uri[len(uriPrefix):]
	atIdx := strings.LastIndex(rest, "@")
	if atIdx <= 0 || atIdx == len(rest)-1 {
		return false, UriInfo{}
	}
	userInfo := rest[:atIdx]
	hostInfo := rest[atIdx+1:]

	colonIdx := strings.LastIndex(userInfo, ":")
	if colonIdx <= 0 || colonIdx == len(userInfo)-1 {
		return false, UriInfo{}
	}
	userName, err := url.PathUnescape(userInfo[:colonIdx])
	if err != nil || userName == "" {
		return false, UriInfo{}
	}
	passwordStart := len(uriPrefix) + colonIdx + 1
	passwordEnd := len(uriPrefix) + atIdx
	password, err := url.PathUnescape(uri[passwordStart:passwordEnd])
	if err != nil {
		return false, UriInfo{}
	}

	sep3 := strings.Split(hostInfo, ":")
	if len(sep3) != 2 || len(sep3[0]) == 0 || len(sep3[1]) == 0 {
		return false, UriInfo{}
	}
	ip := sep3[0]
	port := sep3[1]
	portInt32, err := strconv.ParseUint(port, 10, 32)
	if err != nil || portInt32 > 65535 {
		return false, UriInfo{}
	}
	return true, UriInfo{
		User:          userName,
		Password:      password,
		Ip:            ip,
		Port:          int(portInt32),
		PasswordStart: passwordStart,
		PasswordEnd:   passwordEnd,
	}
}

// ParseFrequencyToDuration parses a frequency string (e.g., "1h", "30m") to time.Duration
func ParseFrequencyToDuration(freq string) time.Duration {
	return parseFrequencyToDuration(freq)
}

func parseFrequencyToDuration(freq string) time.Duration {
	if strings.HasSuffix(freq, "h") {
		hours, _ := strconv.Atoi(strings.TrimSuffix(freq, "h"))
		return time.Duration(hours) * time.Hour
	}
	minutes, _ := strconv.Atoi(strings.TrimSuffix(freq, "m"))
	return time.Duration(minutes) * time.Minute
}
