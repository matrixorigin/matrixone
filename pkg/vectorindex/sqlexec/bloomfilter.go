// Copyright 2022 Matrix Origin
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

package sqlexec

import (
	"context"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
)

// WaitUniqueJoinKeys blocks until it receives a RuntimeFilter_UNIQUEJOINKEYS message
// that matches sqlproc.RuntimeFilterSpecs (if any). The caller owns a retained
// reference to the complete immutable key set and must Release it after use.
func WaitUniqueJoinKeys(sqlproc *SqlProcess) (*keycodec.KeyPayload, error) {
	if sqlproc.Proc == nil {
		return nil, nil
	}

	if len(sqlproc.RuntimeFilterSpecs) == 0 {
		return nil, nil
	}
	spec := sqlproc.RuntimeFilterSpecs[0]
	if !spec.UseMembershipFilter {
		return nil, nil
	}

	msgReceiver := message.NewMessageReceiver(
		[]int32{spec.Tag},
		message.AddrBroadCastOnCurrentCN(),
		sqlproc.Proc.GetMessageBoard(),
	)
	msgs, ctxDone, err := msgReceiver.ReceiveMessage(true, sqlproc.GetContext())
	if err != nil {
		return nil, err
	}
	if ctxDone {
		if spec.MustApply {
			if cause := context.Cause(sqlproc.GetContext()); cause != nil {
				return nil, cause
			}
			return nil, moerr.NewInternalErrorf(sqlproc.GetContext(), "required runtime filter %d wait was canceled", spec.Tag)
		}
		return nil, nil
	}

	for i := range msgs {
		m, ok := msgs[i].(message.RuntimeFilterMessage)
		if !ok {
			continue
		}
		if m.Typ != message.RuntimeFilter_UNIQUEJOINKEYS {
			if m.Typ == message.RuntimeFilter_DROP {
				return nil, nil
			}
			if spec.MustApply && m.Typ == message.RuntimeFilter_PASS {
				return nil, moerr.NewInternalErrorf(sqlproc.GetContext(), "required runtime filter %d is unavailable: producer returned PASS", spec.Tag)
			}
			continue
		}
		if m.Keys == nil || (spec.MustApply && m.Keys.Rows() == 0) || !m.Keys.Retain() {
			return nil, moerr.NewInvalidStateNoCtx("runtime filter has missing or released keys")
		}
		return m.Keys, nil
	}

	if spec.MustApply {
		return nil, moerr.NewInternalErrorf(sqlproc.GetContext(), "required runtime filter %d did not provide an exact payload", spec.Tag)
	}
	return nil, nil
}

// BuildExactPkFilter converts a vector of primary key values into a comma-separated
// SQL literal string suitable for use in an IN (...) clause.
//
// This is the legacy, unbounded helper used by callers that already impose
// their own cardinality limit. Callers that use the generated predicate as a
// required semantic filter should use BuildExactPkFilterWithLimit instead.
func BuildExactPkFilter(ctx context.Context, vec *vector.Vector) (string, error) {
	return buildExactPkFilter(ctx, vec, 0)
}

// BuildExactPkFilterWithLimit is the bounded form of BuildExactPkFilter. It
// returns an error before publishing a partial predicate once the generated
// SQL exceeds maxBytes. A required membership filter must fail closed rather
// than silently switching to an approximate filter, truncating the key set, or
// emitting an unbounded SQL statement.
func BuildExactPkFilterWithLimit(
	ctx context.Context,
	vec *vector.Vector,
	maxBytes int,
) (string, error) {
	if maxBytes <= 0 {
		return "", moerr.NewInvalidInputf(ctx, "ivf_search: exact primary-key filter limit must be positive")
	}
	return buildExactPkFilter(ctx, vec, maxBytes)
}

func buildExactPkFilter(ctx context.Context, vec *vector.Vector, maxBytes int) (string, error) {
	buf, err := appendExactPkFilter(ctx, vec, maxBytes, nil)
	return string(buf), err
}

// BuildExactPkFilterKeys visits the complete key set without concatenating its
// vectors. maxBytes bounds the entire predicate, including inter-chunk commas;
// zero is reserved for callers that already impose a small cardinality limit.
func BuildExactPkFilterKeys(ctx context.Context, keys *keycodec.KeyPayload, maxBytes int) (string, error) {
	var buf []byte
	err := keys.Visit(ctx, func(v *vector.Vector) (err error) {
		buf, err = appendExactPkFilter(ctx, v, maxBytes, buf)
		return err
	})
	if err != nil {
		return "", err
	}
	return string(buf), nil
}

// VisitExactPkFilters partitions the unique domain into disjoint IN lists.
// The budget bounds each statement, not the cardinality of the SQL query.
// A single unrepresentable key or a failed batch must fail the entire search.
func VisitExactPkFilters(ctx context.Context, keys *keycodec.KeyPayload, maxBytes int, visit func(string) error) error {
	if maxBytes <= 0 {
		return moerr.NewInvalidInputNoCtx("invalid exact PK predicate budget")
	}
	var buf []byte
	rows := 0
	flush := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := visit(string(buf))
		buf, rows = buf[:0], 0
		return err
	}
	err := keys.Visit(ctx, func(v *vector.Vector) error {
		for i := 0; i < v.Length(); i++ {
			if v.IsNull(uint64(i)) {
				continue
			}
			// Bound parser nodes as well as SQL bytes for many short keys.
			if rows == keycodec.KeyChunkRows {
				if err := flush(); err != nil {
					return err
				}
			}
			next, fits, err := appendExactPkLiteral(ctx, v, i, buf, maxBytes)
			if err != nil {
				return err
			}
			if !fits && rows != 0 {
				if err := flush(); err != nil {
					return err
				}
				next, fits, err = appendExactPkLiteral(ctx, v, i, buf, maxBytes)
				if err != nil {
					return err
				}
			}
			if !fits {
				return moerr.NewInvalidInputf(ctx, "ivf_search: one primary-key literal exceeds %d bytes", maxBytes)
			}
			buf, rows = next, rows+1
		}
		return nil
	})
	if err != nil {
		return err
	}
	// An empty domain is still an exact result, never permission to search
	// without a predicate. Empty string is the explicit no-rows callback.
	return flush()
}

func appendExactPkFilter(ctx context.Context, vec *vector.Vector, maxBytes int, buf []byte) ([]byte, error) {
	for i := 0; i < vec.Length(); i++ {
		if vec.IsNull(uint64(i)) {
			continue
		}
		next, fits, err := appendExactPkLiteral(ctx, vec, i, buf, maxBytes)
		if err != nil {
			return nil, err
		}
		if !fits {
			return nil, moerr.NewInvalidInputf(ctx, "ivf_search: exact primary-key filter exceeds %d bytes", maxBytes)
		}
		buf = next
	}
	return buf, nil
}

// On budget exhaustion the caller's predicate is unchanged and can be flushed.
func appendExactPkLiteral(ctx context.Context, v *vector.Vector, row int, buf []byte, maxBytes int) ([]byte, bool, error) {
	if maxBytes > 0 {
		remaining := maxBytes - len(buf)
		if len(buf) > 0 {
			remaining-- // comma
		}
		if n, bounded := exactPkLiteralBytes(v, row); bounded && n > remaining {
			return buf, false, nil
		}
	}
	out := buf
	if len(out) > 0 {
		out = append(out, ',')
	}
	out, err := AppendVectorSQLLiteral(ctx, v, row, out)
	if err != nil || (maxBytes > 0 && len(out) > maxBytes) {
		return buf, false, err
	}
	return out, true, nil
}

// exactPkLiteralBytes returns the exact encoded length for variable-width
// literals. Doing this check before AppendVectorSQLLiteral prevents a single
// oversized VARCHAR/BLOB value from forcing an allocation far beyond the
// bounded predicate budget. Fixed-width literals are small enough that the
// post-append check in buildExactPkFilter is sufficient.
func exactPkLiteralBytes(vec *vector.Vector, row int) (int, bool) {
	maxInt := int(^uint(0) >> 1)
	switch vec.GetType().Oid {
	case types.T_binary, types.T_varbinary, types.T_blob:
		n := len(vec.GetBytesAt(row))
		if n > (maxInt-3)/2 {
			return maxInt, true
		}
		return 3 + 2*n, true // x' + two hex digits per byte + '
	case types.T_char, types.T_varchar, types.T_text, types.T_datalink:
		n := 2 // opening and closing quote
		for _, b := range vec.GetBytesAt(row) {
			n++
			if b == '\\' || b == '\'' {
				if n == maxInt {
					return maxInt, true
				}
				n++
			}
		}
		return n, true
	default:
		return 0, false
	}
}

// AppendVectorSQLLiteral appends the SQL literal representation of vec[row] to buf.
func AppendVectorSQLLiteral(ctx context.Context, vec *vector.Vector, row int, buf []byte) ([]byte, error) {
	typ := vec.GetType()
	switch typ.Oid {
	case types.T_bool:
		if vector.GetFixedAtWithTypeCheck[bool](vec, row) {
			buf = append(buf, "true"...)
		} else {
			buf = append(buf, "false"...)
		}
	case types.T_bit:
		value := vector.GetFixedAtWithTypeCheck[uint64](vec, row)
		bitLength := typ.Width
		byteLength := (bitLength + 7) / 8
		b := types.EncodeUint64(&value)[:byteLength]
		slices.Reverse(b)
		// Emit as a hex literal x'..' rather than quoting the raw bytes: the
		// big-endian bit bytes can contain quotes, backslashes, or comment-like
		// sequences that would otherwise break out of the string literal and
		// alter the IN (...) SQL this feeds into. Hex is byte-identical and safe.
		buf = AppendHex(buf, b)
	case types.T_int8:
		value := vector.GetFixedAtWithTypeCheck[int8](vec, row)
		buf = AppendInt64(buf, int64(value))
	case types.T_uint8:
		value := vector.GetFixedAtWithTypeCheck[uint8](vec, row)
		buf = AppendUint64(buf, uint64(value))
	case types.T_int16:
		value := vector.GetFixedAtWithTypeCheck[int16](vec, row)
		buf = AppendInt64(buf, int64(value))
	case types.T_uint16:
		value := vector.GetFixedAtWithTypeCheck[uint16](vec, row)
		buf = AppendUint64(buf, uint64(value))
	case types.T_int32:
		value := vector.GetFixedAtWithTypeCheck[int32](vec, row)
		buf = AppendInt64(buf, int64(value))
	case types.T_uint32:
		value := vector.GetFixedAtWithTypeCheck[uint32](vec, row)
		buf = AppendUint64(buf, uint64(value))
	case types.T_int64:
		value := vector.GetFixedAtWithTypeCheck[int64](vec, row)
		buf = AppendInt64(buf, value)
	case types.T_uint64:
		value := vector.GetFixedAtWithTypeCheck[uint64](vec, row)
		buf = AppendUint64(buf, value)
	case types.T_float32:
		value := vector.GetFixedAtWithTypeCheck[float32](vec, row)
		buf = AppendFloat64(buf, float64(value), 32)
	case types.T_float64:
		value := vector.GetFixedAtWithTypeCheck[float64](vec, row)
		buf = AppendFloat64(buf, value, 64)
	case types.T_binary, types.T_varbinary, types.T_blob:
		buf = AppendHex(buf, vec.GetBytesAt(row))
	case types.T_char,
		types.T_varchar,
		types.T_text,
		types.T_datalink:
		value := string(vec.GetBytesAt(row))
		value = strings.ReplaceAll(value, "\\", "\\\\")
		value = strings.ReplaceAll(value, "'", "\\'")
		buf = append(buf, '\'')
		buf = append(buf, value...)
		buf = append(buf, '\'')
	case types.T_date:
		value := vector.GetFixedAtWithTypeCheck[types.Date](vec, row)
		buf = append(buf, '\'')
		buf = append(buf, value.String()...)
		buf = append(buf, '\'')
	case types.T_datetime:
		scale := typ.Scale
		value := vector.GetFixedAtWithTypeCheck[types.Datetime](vec, row).String2(scale)
		buf = append(buf, '\'')
		buf = append(buf, value...)
		buf = append(buf, '\'')
	case types.T_time:
		scale := typ.Scale
		value := vector.GetFixedAtWithTypeCheck[types.Time](vec, row).String2(scale)
		buf = append(buf, '\'')
		buf = append(buf, value...)
		buf = append(buf, '\'')
	case types.T_timestamp:
		// A wall-clock literal loses the instant (even using the session zone,
		// the two sides of a DST fold have the same wall clock). Use MO's
		// existing typed tuple codec, not Unix nanoseconds with a limited range.
		var scratch [16]byte // type tag, integer tag, and at most eight value bytes
		p := types.NewPackerWithFixedBuffer(scratch[:])
		p.EncodeTimestamp(vector.GetFixedAtWithTypeCheck[types.Timestamp](vec, row))
		if err := p.Err(); err != nil {
			return nil, err
		}
		buf = append(buf, "serial_extract("...)
		buf = AppendHex(buf, p.GetBuf())
		buf = append(buf, ",0 as timestamp(6))"...)
	case types.T_year:
		buf = append(buf, "cast("...)
		buf = AppendInt64(buf, vector.GetFixedAtWithTypeCheck[types.MoYear](vec, row).ToInt64())
		buf = append(buf, " as year)"...)
	case types.T_decimal64:
		buf = appendDecimalPK(buf, vector.GetFixedAtWithTypeCheck[types.Decimal64](vec, row).Format(typ.Scale), typ)
	case types.T_decimal128:
		buf = appendDecimalPK(buf, vector.GetFixedAtWithTypeCheck[types.Decimal128](vec, row).Format(typ.Scale), typ)
	case types.T_decimal256:
		buf = appendDecimalPK(buf, vector.GetFixedAtWithTypeCheck[types.Decimal256](vec, row).Format(typ.Scale), typ)
	case types.T_uuid:
		value := vector.GetFixedAtWithTypeCheck[types.Uuid](vec, row).String()
		buf = append(buf, '\'')
		buf = append(buf, value...)
		buf = append(buf, '\'')
	case types.T_Rowid:
		value := vector.GetFixedAtWithTypeCheck[types.Rowid](vec, row).String()
		buf = append(buf, '\'')
		buf = append(buf, value...)
		buf = append(buf, '\'')
	case types.T_Blockid:
		value := vector.GetFixedAtWithTypeCheck[types.Blockid](vec, row)
		buf = append(buf, '\'')
		buf = append(buf, (&value).String()...)
		buf = append(buf, '\'')
	case types.T_TS:
		value := vector.GetFixedAtWithTypeCheck[types.TS](vec, row).ToString()
		buf = append(buf, '\'')
		buf = append(buf, value...)
		buf = append(buf, '\'')
	case types.T_enum:
		value := vector.GetFixedAtWithTypeCheck[types.Enum](vec, row).String()
		buf = append(buf, '\'')
		buf = append(buf, value...)
		buf = append(buf, '\'')
	default:
		return nil, moerr.NewInternalErrorf(ctx, "ivf_search: unsupported pk type %d", typ.Oid)
	}

	return buf, nil
}

// Keep IN comparisons in the decimal domain: comparing a quoted string with
// a DECIMAL column can coerce both to DOUBLE and collapse adjacent keys.
func appendDecimalPK(buf []byte, value string, typ *types.Type) []byte {
	buf = append(buf, "cast('"...)
	buf = append(buf, value...)
	buf = append(buf, "' as decimal("...)
	buf = strconv.AppendInt(buf, int64(typ.Width), 10)
	buf = append(buf, ',')
	buf = strconv.AppendInt(buf, int64(typ.Scale), 10)
	return append(buf, ')', ')')
}

// AppendHex appends hex-encoded binary literal to buf.
func AppendHex(dst []byte, src []byte) []byte {
	dst = append(dst, "x'"...)
	dst = hex.AppendEncode(dst, src)
	dst = append(dst, '\'')
	return dst
}

// AppendInt64 appends an int64 value as decimal text.
func AppendInt64(buf []byte, value int64) []byte {
	return strconv.AppendInt(buf, value, 10)
}

// AppendUint64 appends a uint64 value as decimal text.
func AppendUint64(buf []byte, value uint64) []byte {
	return strconv.AppendUint(buf, value, 10)
}

// AppendFloat64 emits a round-trippable SQL constant of the key's own type.
// Bare fixed-point literals go through MO's decimal parser, which can round
// a tiny key to zero or reject a large one before it is compared.
func AppendFloat64(buf []byte, value float64, bitSize int) []byte {
	buf = append(buf, "cast('"...)
	buf = strconv.AppendFloat(buf, value, 'g', -1, bitSize)
	if bitSize == 32 {
		return append(buf, "' as float)"...)
	}
	return append(buf, "' as double)"...)
}
