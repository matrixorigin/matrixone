// Copyright 2021 Matrix Origin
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

package types

import "fmt"

// FormatSQLColumnType formats the scalar column type for SQL schema metadata and DDL.
// Enum/set values, arrays and geometry subtypes require column metadata and
// are handled by their callers. String remains the internal type name.
func FormatSQLColumnType(t Type) (string, bool) {
	name := t.String()
	if t.IsMediumInt() {
		if t.Oid == T_uint32 {
			return "MEDIUMINT UNSIGNED", true
		}
		return "MEDIUMINT", true
	}
	switch t.Oid {
	case T_bool:
		return "BOOLEAN", true
	case T_text:
		switch t.Width {
		case MaxTinyTextLen:
			return "TINYTEXT", true
		case MaxMediumTextLen:
			return "MEDIUMTEXT", true
		case MaxLongTextLen:
			return "LONGTEXT", true
		default:
			return "TEXT", true
		}
	case T_blob:
		switch {
		case t.Width == 0:
			return "LONGBLOB", true
		case t.Width > 0 && t.Width <= MaxTinyTextLen:
			return "TINYBLOB", true
		case t.Width > MaxStringSize && t.Width <= MaxMediumTextLen:
			return "MEDIUMBLOB", true
		case t.Width > MaxMediumTextLen:
			return "LONGBLOB", true
		default:
			return "BLOB", true
		}
	case T_decimal64, T_decimal128, T_decimal256:
		return fmt.Sprintf("DECIMAL(%d,%d)", t.Width, t.Scale), true
	case T_timestamp, T_datetime, T_time:
		if t.Width > 0 {
			return fmt.Sprintf("%s(%d)", name, t.Width), true
		}
	case T_bf16, T_float16, T_float8, T_float4:
		// the low-precision floats take no (M,D) precision
		return name, true
	case T_float32, T_float64:
		if t.Width > 0 && t.Scale != -1 {
			return fmt.Sprintf("%s(%d,%d)", name, t.Width, t.Scale), true
		}
	case T_bit, T_char, T_varchar, T_binary, T_varbinary:
		return fmt.Sprintf("%s(%d)", name, t.Width), true
	case T_rune1, T_rune2, T_rune3, T_rune4:
		// shown as the CHAR(N) / VARCHAR(N) it stands for
		return FormatSQLColumnType(t.RuneStringType())
	case T_int8:
		if t.Width == 1 {
			return "TINYINT(1)", true
		}
		return name, true
	case T_int16, T_int32, T_int64, T_uint8, T_uint16, T_uint32, T_uint64,
		T_date, T_year, T_json, T_uuid, T_datalink:
		return name, true
	default:
		return "", false
	}
	return name, true
}

// FormatSQLColumnTypeWithAttributes formats the scalar column type and appends
// the numeric attribute suffixes carried by attributed DECIMAL columns
// (SHOW CREATE, dump, clone and the CDC/data-branch renderers inherit the
// same spelling). Other oids and a zero mask format byte-identically to
// FormatSQLColumnType. ZEROFILL implies UNSIGNED: the normalized stored mask
// carries both bits and renders the combined suffix. Callers pass the raw
// mask; unknown bits outside NumericAttributeMask are tolerated by the switch
// on the masked value, and the unsigned bit alone renders UNSIGNED.
func FormatSQLColumnTypeWithAttributes(t Type, attrs uint32) (string, bool) {
	base, ok := FormatSQLColumnType(t)
	if !ok || !t.IsDecimal() {
		return base, ok
	}
	switch attrs & NumericAttributeMask {
	case NumericAttributeZerofillMask:
		return base + " UNSIGNED ZEROFILL", true
	case NumericAttributeUnsigned:
		return base + " UNSIGNED", true
	}
	return base, true
}
