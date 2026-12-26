// Copyright 2021 - 2022 Matrix Origin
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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/stretchr/testify/require"
)

func TestAggregateExecutorIDs(t *testing.T) {
	tests := []struct {
		name       string
		functionID int
		executorID int64
	}{
		{"any_value", ANY_VALUE, aggexec.AggIdOfAny},
		{"approx_count", APPROX_COUNT, aggexec.AggIdOfApproxCount},
		{"avg", AVG, aggexec.AggIdOfAvg},
		{"avg_tw_cache", AVG_TW_CACHE, aggexec.AggIdOfAvgTwCache},
		{"avg_tw_result", AVG_TW_RESULT, aggexec.AggIdOfAvgTwResult},
		{"bit_and", BIT_AND, aggexec.AggIdOfBitAnd},
		{"bit_or", BIT_OR, aggexec.AggIdOfBitOr},
		{"bit_xor", BIT_XOR, aggexec.AggIdOfBitXor},
		{"count", COUNT, aggexec.AggIdOfCountColumn},
		{"cume_dist", CUME_DIST, aggexec.WinIdOfCumeDist},
		{"dense_rank", DENSE_RANK, aggexec.WinIdOfDenseRank},
		{"first_value", FIRST_VALUE, aggexec.WinIdOfFirstValue},
		{"lag", LAG, aggexec.WinIdOfLag},
		{"last_value", LAST_VALUE, aggexec.WinIdOfLastValue},
		{"lead", LEAD, aggexec.WinIdOfLead},
		{"max", MAX, aggexec.AggIdOfMax},
		{"median", MEDIAN, aggexec.AggIdOfMedian},
		{"min", MIN, aggexec.AggIdOfMin},
		{"nth_value", NTH_VALUE, aggexec.WinIdOfNthValue},
		{"ntile", NTILE, aggexec.WinIdOfNtile},
		{"percent_rank", PERCENT_RANK, aggexec.WinIdOfPercentRank},
		{"rank", RANK, aggexec.WinIdOfRank},
		{"row_number", ROW_NUMBER, aggexec.WinIdOfRowNumber},
		{"count_star", STARCOUNT, aggexec.AggIdOfCountStar},
		{"stddev_pop", STDDEV_POP, aggexec.AggIdOfStdDevPop},
		{"stddev_sample", STDDEV_SAMPLE, aggexec.AggIdOfStdDevSample},
		{"sum", SUM, aggexec.AggIdOfSum},
		{"group_concat", GROUP_CONCAT, aggexec.AggIdOfGroupConcat},
		{"var_pop", VAR_POP, aggexec.AggIdOfVarPop},
		{"var_sample", VAR_SAMPLE, aggexec.AggIdOfVarSample},
		{"approx_count_distinct", APPROX_COUNT_DISTINCT, aggexec.AggIdOfApproxCountDistinct},
		{"bitmap_construct_agg", BITMAP_CONSTRUCT_AGG, aggexec.AggIdOfBitmapConstruct},
		{"bitmap_or_agg", BITMAP_OR_AGG, aggexec.AggIdOfBitmapOr},
		{"json_arrayagg", JSON_ARRAYAGG, aggexec.AggIdOfJsonArrayAgg},
		{"json_objectagg", JSON_OBJECTAGG, aggexec.AggIdOfJsonObjectAgg},
		{"hll_add_agg", HLL_ADD_AGG, aggexec.AggIdOfHllAdd},
		{"hll_merge_agg", HLL_MERGE_AGG, aggexec.AggIdOfHllMerge},
		{"approx_percentile", APPROX_PERCENTILE, aggexec.AggIdOfApproxPercentile},
		{"vector_matmul", VECTOR_MATMUL, aggexec.AggIdOfVectorMatmul},
		{"percentile_cont", PERCENTILE_CONT, aggexec.AggIdOfPercentileCont},
		{"percentile_disc", PERCENTILE_DISC, aggexec.AggIdOfPercentileDisc},
		{"quantileExactWeighted", QUANTILE_EXACT_WEIGHTED, aggexec.AggIdOfQuantileExactWeighted},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			overloads := allSupportedFunctions[test.functionID].Overloads
			require.Len(t, overloads, 1)
			require.Equal(t,
				encodeOverloadID(int32(test.functionID), int32(overloads[0].overloadId)),
				test.executorID)
		})
	}
}

// These functions were allocated on concurrent branches. Verify name binding
// still selects each distinct registry entry after the branches are combined.
func TestPhysicalIndexAndBuiltinFunctionRegistration(t *testing.T) {
	varchar := types.T_varchar.ToType()
	int64Type := types.T_int64.ToType()
	vec := types.New(types.T_array_float8, 4, 0)
	tests := []struct {
		name      string
		args      []types.Type
		id        int32
		result    types.T
		aggregate bool
	}{
		{"vector_matmul", []types.Type{int64Type, int64Type, vec, varchar}, VECTOR_MATMUL, types.T_json, true},
		{"vecblock_json", []types.Type{vec}, VECBLOCK_JSON, types.T_text, false},
		{"vecblock_binary", []types.Type{vec}, VECBLOCK_BINARY, types.T_blob, false},
		{"unzip_file", []types.Type{varchar}, UNZIP_FILE, types.T_blob, false},
		{"mo_is_physical_index", []types.Type{varchar, varchar, varchar}, MO_IS_PHYSICAL_INDEX, types.T_bool, false},
		{"statement_digest_text", []types.Type{varchar}, STATEMENT_DIGEST_TEXT, types.T_text, false},
		{"statement_digest", []types.Type{varchar}, STATEMENT_DIGEST, types.T_varchar, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fn, err := GetFunctionByName(context.Background(), tc.name, tc.args)
			require.NoError(t, err)
			id, _ := DecodeOverloadID(fn.GetEncodedOverloadID())
			require.Equal(t, tc.id, id)
			require.Equal(t, tc.result, fn.GetReturnType().Oid)
			require.Equal(t, tc.aggregate, GetFunctionIsAggregateByName(tc.name))
		})
	}
	for i, overload := range allSupportedFunctions[UNZIP_FILE].Overloads {
		require.True(t, overload.CannotFold(), "unzip_file overload %d", i)
		require.False(t, GetFunctionIsProvenPureFoldableById(encodeOverloadID(UNZIP_FILE, int32(i))), "unzip_file overload %d", i)
	}
}

func TestJSONFunctionAliases(t *testing.T) {
	integer := types.T_int64.ToType()
	for _, tc := range []struct {
		alias, canonical string
		args             []types.Type
	}{
		{"json_member_of", JsonMemberOfFunctionName, []types.Type{integer, types.T_json.ToType()}},
		{"json_group_array", "json_arrayagg", []types.Type{integer}},
		{"json_group_object", "json_objectagg", []types.Type{types.T_varchar.ToType(), integer}},
	} {
		t.Run(tc.alias, func(t *testing.T) {
			want, err := GetFunctionByName(t.Context(), tc.canonical, tc.args)
			require.NoError(t, err)
			got, err := GetFunctionByName(t.Context(), tc.alias, tc.args)
			require.NoError(t, err)
			require.Equal(t, want.GetEncodedOverloadID(), got.GetEncodedOverloadID())
			require.Equal(t, want.GetReturnType(), got.GetReturnType())
			require.Equal(t, GetFunctionIsAggregateByName(tc.canonical), GetFunctionIsAggregateByName(tc.alias))
			_, err = GetFunctionByName(t.Context(), tc.alias, nil)
			require.Error(t, err)
		})
	}
}

func TestMinMaxAcceptJSON(t *testing.T) {
	for _, name := range []string{"min", "max"} {
		fn, err := GetFunctionByName(
			context.Background(),
			name,
			[]types.Type{types.T_json.ToType()},
		)
		require.NoError(t, err, name)
		require.Equal(t, types.T_json, fn.GetReturnType().Oid, name)
	}
}

func TestMaxByJSONTypeBoundary(t *testing.T) {
	for _, name := range []string{"max_by", "max_by_non_null"} {
		t.Run(name, func(t *testing.T) {
			for _, key := range []int{1, 2} {
				args := []types.Type{types.T_varchar.ToType(), types.T_int64.ToType(), types.T_int64.ToType()}
				args[key] = types.T_json.ToType()
				_, err := GetFunctionByName(context.Background(), name, args)
				badTypes := "[VARCHAR JSON BIGINT]"
				if key == 2 {
					badTypes = "[VARCHAR BIGINT JSON]"
				}
				require.EqualError(t, err, "invalid argument aggregate function "+name+", bad value "+badTypes)
			}
			for _, valueType := range []types.T{types.T_varchar, types.T_json} {
				fn, err := GetFunctionByName(context.Background(), name,
					[]types.Type{valueType.ToType(), types.T_int64.ToType(), types.T_int64.ToType()})
				require.NoError(t, err)
				require.Equal(t, valueType, fn.GetReturnType().Oid, "return values do not participate in key comparison")
			}
		})
	}
}

func TestInOverloadWireIDsRemainAppendOnly(t *testing.T) {
	// GetFunctionByName encodes the matched slice index, and remote executors
	// decode that index directly. These pre-existing mappings are therefore a
	// wire contract even when overload.overloadId contains a different value.
	existing := []types.T{
		types.T_uint8,
		types.T_uint16,
		types.T_uint32,
		types.T_uint64,
		types.T_int8,
		types.T_int16,
		types.T_int32,
		types.T_int64,
		types.T_float32,
		types.T_float64,
		types.T_decimal64,
		types.T_decimal128,
		types.T_decimal256,
		types.T_varchar,
		types.T_char,
		types.T_date,
		types.T_datetime,
		types.T_bool,
		types.T_timestamp,
		types.T_blob,
		types.T_uuid,
		types.T_text,
		types.T_time,
		types.T_binary,
		types.T_varbinary,
		types.T_year,
		types.T_array_float32,
		types.T_array_float64,
	}
	for want, oid := range existing {
		result, err := GetFunctionByName(
			context.Background(),
			InFunctionName,
			[]types.Type{oid.ToType(), oid.ToType()},
		)
		require.NoError(t, err, oid.String())
		_, got := DecodeOverloadID(result.GetEncodedOverloadID())
		require.Equal(t, int32(want), got, oid.String())
	}

	enumResult, err := GetFunctionByName(
		context.Background(),
		InFunctionName,
		[]types.Type{types.T_enum.ToType(), types.T_enum.ToType()},
	)
	require.NoError(t, err)
	_, enumIndex := DecodeOverloadID(enumResult.GetEncodedOverloadID())
	require.Equal(t, int32(len(existing)), enumIndex)

	for _, width := range []int32{1, 8, 16, 64} {
		bitType := types.New(types.T_bit, width, 0)
		bitResult, err := GetFunctionByName(
			context.Background(),
			InFunctionName,
			[]types.Type{bitType, bitType},
		)
		require.NoError(t, err, bitType.String())
		_, bitIndex := DecodeOverloadID(bitResult.GetEncodedOverloadID())
		require.Equal(t, enumIndex+1, bitIndex, bitType.String())
		_, shouldCast := bitResult.ShouldDoImplicitTypeCast()
		require.False(t, shouldCast, bitType.String())
	}
}

func TestNotInOverloadWireIDsRemainAppendOnly(t *testing.T) {
	for _, test := range []struct {
		typ      types.T
		wantID   int32
		bitWidth int32
	}{
		{typ: types.T_uint8, wantID: 0},
		{typ: types.T_year, wantID: 25},
		{typ: types.T_bit, wantID: 26, bitWidth: 1},
		{typ: types.T_bit, wantID: 26, bitWidth: 8},
		{typ: types.T_bit, wantID: 26, bitWidth: 16},
		{typ: types.T_bit, wantID: 26, bitWidth: 64},
	} {
		typ := test.typ.ToType()
		if test.typ == types.T_bit {
			typ = types.New(types.T_bit, test.bitWidth, 0)
		}
		result, err := GetFunctionByName(
			context.Background(),
			"not_in",
			[]types.Type{typ, typ},
		)
		require.NoError(t, err, typ.String())
		_, gotID := DecodeOverloadID(result.GetEncodedOverloadID())
		require.Equal(t, test.wantID, gotID, typ.String())
		if test.typ == types.T_bit {
			_, shouldCast := result.ShouldDoImplicitTypeCast()
			require.False(t, shouldCast)
		}
	}
}

// all fixed function ids defined at 2024-12-12
var predefinedFunids = map[int]int{
	EQUAL:              0,
	NOT_EQUAL:          1,
	GREAT_THAN:         2,
	GREAT_EQUAL:        3,
	LESS_THAN:          4,
	LESS_EQUAL:         5,
	BETWEEN:            6,
	UNARY_PLUS:         7,
	UNARY_MINUS:        8,
	UNARY_TILDE:        9,
	PLUS:               10,
	MINUS:              11,
	MULTI:              12,
	DIV:                13,
	INTEGER_DIV:        14,
	MOD:                15,
	CONCAT:             16,
	AND:                17,
	OR:                 18,
	XOR:                19,
	NOT:                20,
	CAST:               21,
	BIT_CAST:           22,
	IS:                 23,
	ISNOT:              24,
	ISNULL:             25,
	ISNOTNULL:          26,
	ISTRUE:             27,
	ISNOTTRUE:          28,
	ISFALSE:            29,
	ISNOTFALSE:         30,
	ISEMPTY:            31,
	NOT_IN_ROWS:        32,
	OP_BIT_AND:         33,
	OP_BIT_OR:          34,
	OP_BIT_XOR:         35,
	OP_BIT_SHIFT_LEFT:  36,
	OP_BIT_SHIFT_RIGHT: 37,

	ABS:               38,
	ACOS:              39,
	ADDDATE:           40,
	ADDTIME:           41,
	AES_DECRYPT:       42,
	AES_ENCRYPT:       43,
	ANY_VALUE:         44,
	APPROX_COUNT:      45,
	ARRAY_AGG:         46,
	ARRAY_APPEND:      47,
	ARRAY_CAT:         48,
	ARRAY_CONTAINS:    49,
	ARRAY_POSITION:    50,
	ARRAY_SIZE:        51,
	ASCII:             52,
	ASIN:              53,
	ASSERT:            54,
	ATAN:              55,
	ATAN2:             56,
	AVG:               57,
	AVG_TW_CACHE:      58,
	AVG_TW_RESULT:     59,
	BASE64_DECODE:     60,
	BASE64_ENCODE:     61,
	BIT_AND:           62,
	BIT_LENGTH:        63,
	BIT_NOT:           64,
	BIT_OR:            65,
	BIT_XOR:           66,
	BITAGG_AND:        67,
	BITAGG_OR:         68,
	BOOLAGG_AND:       69,
	BOOLAGG_OR:        70,
	CASE:              71,
	CEIL:              72,
	CHR:               73,
	COALESCE:          74,
	FIELD:             75,
	CONCAT_WS:         76,
	CONTAINS:          77,
	CORR:              78,
	COS:               79,
	COT:               80,
	CRC32:             81,
	COUNT:             82,
	COUNT_IF:          83,
	COVAR_POP:         84,
	COVAR_SAMPLE:      85,
	CONVERT_TZ:        86,
	CUME_DIST:         87,
	CURRENT_DATE:      88,
	CURRENT_TIMESTAMP: 89,
	DATE_FROM_PARTS:   90,
	DATE_PART:         91,
	DATEADD:           92,
	DATEDIFF:          93,
	TIMEDIFF:          94,
	TIMESTAMPDIFF:     95,
	DENSE_RANK:        96,
	MO_WIN_DIVISOR:    97,
	EMPTY:             98,
	ENDSWITH:          99,
	EXP:               100,
	FINDINSET:         101,
	FIRST_VALUE:       102,
	FLOOR:             103,
	GREATEST:          104,
	GROUPING:          105,
	HASH:              106,
	HASH_AGG:          107,
	HEX_DECODE:        108,
	HEX_ENCODE:        109,
	HEX:               110,
	UNHEX:             111,
	MD5:               112,
	IFF:               113,
	IFNULL:            114,
	ILIKE:             115,
	ILIKE_ALL:         116,
	ILIKE_ANY:         117,
	IN:                118,
	LAG:               119,
	LAST_VALUE:        120,
	LEAD:              121,
	LEAST:             122,
	LEFT:              123,
	LENGTH:            124,
	LENGTH_UTF8:       125,
	LIKE:              126,
	LIKE_ALL:          127,
	LIKE_ANY:          128,
	LN:                129,
	NOT_IN:            130,
	LOG:               131,
	LOG2:              132,
	LOG10:             133,
	LOWER:             134,
	LPAD:              135,
	LTRIM:             136,
	MAX:               137,
	MEDIAN:            138,
	MIN:               139,
	MODE:              140,
	MONTH:             141,
	NORMAL:            142,
	NTH_VALUE:         143,
	NTILE:             144,
	NULLIF:            145,
	PERCENT_RANK:      146,
	PI:                147,
	POSITION:          148,
	POW:               149,
	PREFIX_EQ:         150,
	PREFIX_IN:         151,
	PREFIX_BETWEEN:    152,
	RADIAN:            153,
	RANDOM:            154,
	RANK:              155,
	REGEXP:            156,
	REGEXP_INSTR:      157,
	REGEXP_LIKE:       158,
	REGEXP_REPLACE:    159,
	REGEXP_SUBSTR:     160,
	REG_MATCH:         161,
	NOT_REG_MATCH:     162,
	REPEAT:            163,
	REPLACE:           164,
	REVERSE:           165,
	RIGHT:             166,
	ROUND:             167,
	ROW_NUMBER:        168,
	RPAD:              169,
	RTRIM:             170,
	SIGN:              171,
	SIN:               172,
	SINH:              173,
	SPACE:             174,
	SPLIT:             175,
	SPLIT_PART:        176,
	SQRT:              177,
	STARCOUNT:         178,
	STARTSWITH:        179,
	STDDEV_POP:        180,
	STDDEV_SAMPLE:     181,
	SUBSTR:            182,
	SUM:               183,
	SYSDATE:           184,
	GROUP_CONCAT:      185,
	TAN:               186,
	TO_DATE:           187,
	STR_TO_DATE:       188,
	TO_INTERVAL:       189,
	TRANSLATE:         190,
	TRIM:              191,
	UNIFORM:           192,
	SHA1:              193,
	SHA2:              194,
	UTC_TIMESTAMP:     195,
	UNIX_TIMESTAMP:    196,
	FROM_UNIXTIME:     197,
	UPPER:             198,
	VAR_POP:           199,
	VAR_SAMPLE:        200,
	LAST_DAY:          201,
	MAKEDATE:          202,
	DATE:              203,
	TIME:              204,
	DAY:               205,
	DAYOFYEAR:         206,
	INTERVAL:          207,
	EXTRACT:           208,
	OCT:               209,
	SUBSTRING:         210,
	ENCODE:            211,
	DECODE:            212,
	TO_BASE64:         213,
	FROM_BASE64:       214,
	SUBSTRING_INDEX:   215,
	WEEK:              216,
	WEEKDAY:           217,
	YEAR:              218,
	HOUR:              219,
	MINUTE:            220,
	SECOND:            221,
	TO_DAYS:           222,
	TO_SECONDS:        223,

	DATE_ADD:              224,
	DATE_SUB:              225,
	APPROX_COUNT_DISTINCT: 226,

	LOAD_FILE:            227,
	SAVE_FILE:            228,
	DATABASE:             229,
	USER:                 230,
	CONNECTION_ID:        231,
	CHARSET:              232,
	CONVERT:              233,
	CURRENT_ROLE:         234,
	FOUND_ROWS:           235,
	ICULIBVERSION:        236,
	LAST_INSERT_ID:       237,
	LAST_QUERY_ID:        238,
	LAST_UUID:            239,
	ROLES_GRAPHML:        240,
	ROW_COUNT:            241,
	VERSION:              242,
	COLLATION:            243,
	CURRENT_ACCOUNT_ID:   244,
	CURRENT_ACCOUNT_NAME: 245,
	CURRENT_ROLE_ID:      246,
	CURRENT_ROLE_NAME:    247,
	CURRENT_USER_ID:      248,
	CURRENT_USER_NAME:    249,

	TIMESTAMP:            250,
	DATE_FORMAT:          251,
	JSON_EXTRACT:         252,
	JSON_EXTRACT_STRING:  253,
	JSON_EXTRACT_FLOAT64: 254,
	JSON_QUOTE:           255,
	JSON_UNQUOTE:         256,
	JSON_ROW:             257,

	JQ:       258,
	TRY_JQ:   259,
	WASM:     260,
	TRY_WASM: 261,
	FORMAT:   262,
	SLEEP:    263,
	INSTR:    264,
	LOCATE:   265,

	UUID:           266,
	SERIAL:         267,
	SERIAL_FULL:    268,
	SERIAL_EXTRACT: 269,
	BIN:            270,

	ENABLE_FAULT_INJECTION:  271,
	DISABLE_FAULT_INJECTION: 272,
	ADD_FAULT_POINT:         273,
	REMOVE_FAULT_POINT:      274,
	TRIGGER_FAULT_POINT:     275,
	MO_WIN_TRUNCATE:         276,

	MO_MEMORY_USAGE:                277,
	MO_ENABLE_MEMORY_USAGE_DETAIL:  278,
	MO_DISABLE_MEMORY_USAGE_DETAIL: 279,

	MO_CTL: 280,

	MO_SHOW_VISIBLE_BIN:      281,
	MO_SHOW_VISIBLE_BIN_ENUM: 282,
	MO_SHOW_COL_UNIQUE:       283,

	MO_TABLE_ROWS:    284,
	MO_TABLE_SIZE:    285,
	MO_TABLE_COL_MAX: 286,
	MO_TABLE_COL_MIN: 287,

	MO_LOG_DATE:    288,
	PURGE_LOG:      289,
	MO_ADMIN_NAME:  290,
	MO_CU:          291,
	MO_CU_V1:       292,
	MO_EXPLAIN_PHY: 293,

	GIT_VERSION:   294,
	BUILD_VERSION: 295,

	VALUES:                        296,
	BINARY:                        297,
	INTERNAL_CHAR_LENGTH:          298,
	INTERNAL_CHAR_SIZE:            299,
	INTERNAL_NUMERIC_PRECISION:    300,
	INTERNAL_NUMERIC_SCALE:        301,
	INTERNAL_DATETIME_SCALE:       302,
	INTERNAL_COLUMN_CHARACTER_SET: 303,
	INTERNAL_AUTO_INCREMENT:       304,

	CAST_INDEX_TO_VALUE:       305,
	CAST_VALUE_TO_INDEX:       306,
	CAST_INDEX_VALUE_TO_INDEX: 307,

	CAST_NANO_TO_TIMESTAMP: 308,
	CAST_RANGE_VALUE_UNIT:  309,

	NEXTVAL: 310,
	SETVAL:  311,
	CURRVAL: 312,
	LASTVAL: 313,

	SUMMATION:         314,
	L1_NORM:           315,
	L2_NORM:           316,
	INNER_PRODUCT:     317,
	COSINE_SIMILARITY: 318,
	VECTOR_DIMS:       319,
	NORMALIZE_L2:      320,
	L2_DISTANCE:       321,
	L2_DISTANCE_SQ:    322,
	COSINE_DISTANCE:   323,
	CLUSTER_CENTERS:   324,
	SUB_VECTOR:        325,

	PYTHON_UDF: 326,

	MO_CPU:      327,
	MO_MEMORY:   328,
	MO_CPU_DUMP: 329,

	BITMAP_BIT_POSITION:  330,
	BITMAP_BUCKET_NUMBER: 331,
	BITMAP_COUNT:         332,
	BITMAP_CONSTRUCT_AGG: 333,
	BITMAP_OR_AGG:        334,

	FULLTEXT_MATCH:       335,
	FULLTEXT_MATCH_SCORE: 336,

	JSON_SET:     337,
	JSON_INSERT:  338,
	JSON_REPLACE: 339,

	FAULT_INJECT: 340,

	L2_DISTANCE_XC:    341,
	L2_DISTANCE_SQ_XC: 342,

	TS_TO_TIME: 343,
	STRCMP:     344,

	STARLARK:     345,
	TRY_STARLARK: 346,

	LLM_CHAT:      347,
	LLM_EMBEDDING: 348,

	HASH_PARTITION: 349,

	MO_TUPLE_EXPR: 350,

	CURRENT_TIME:                  351,
	TRUNCATE:                      352,
	CHAR:                          353,
	INSERT:                        354,
	ORD:                           355,
	QUOTE:                         356,
	SOUNDEX:                       357,
	DEGREES:                       358,
	RADIANS:                       359,
	DAYOFWEEK:                     360,
	MICROSECOND:                   361,
	QUARTER:                       362,
	TIME_FORMAT:                   363,
	TIMESTAMPADD:                  364,
	JSON_ARRAY:                    365,
	JSON_OBJECT:                   366,
	CONV:                          367,
	DAYNAME:                       368,
	DAYOFMONTH:                    369,
	FROM_DAYS:                     370,
	GET_FORMAT:                    371,
	LOCALTIME:                     372,
	MAKETIME:                      373,
	MONTHNAME:                     374,
	PERIOD_ADD:                    375,
	PERIOD_DIFF:                   376,
	SEC_TO_TIME:                   377,
	SUBTIME:                       378,
	TIME_TO_SEC:                   379,
	UTC_DATE:                      380,
	UTC_TIME:                      381,
	WEEKOFYEAR:                    382,
	YEARWEEK:                      383,
	ELT:                           384,
	EXPORT_SET:                    385,
	MAKE_SET:                      386,
	COMPRESS:                      387,
	UNCOMPRESS:                    388,
	UNCOMPRESSED_LENGTH:           389,
	RANDOM_BYTES:                  390,
	VALIDATE_PASSWORD_STRENGTH:    391,
	INET6_ATON:                    392,
	INET6_NTOA:                    393,
	INET_ATON:                     394,
	INET_NTOA:                     395,
	IS_IPV4:                       396,
	IS_IPV6:                       397,
	IS_IPV4_COMPAT:                398,
	IS_IPV4_MAPPED:                399,
	JSON_ARRAYAGG:                 400,
	JSON_OBJECTAGG:                401,
	MO_FEATURE_REGISTRY_UPSERT:    402,
	MO_FEATURE_LIMIT_UPSERT:       403,
	IN_RANGE:                      404,
	PREFIX_IN_RANGE:               405,
	NULL_SAFE_EQUAL:               406,
	CAST_INDEX_TO_SET_VALUE:       407,
	CAST_SET_VALUE_TO_INDEX:       408,
	CAST_SET_INDEX_VALUE_TO_INDEX: 409,
	VECF32_FROM_BASE64:            410,
	VECF64_FROM_BASE64:            411,
	CAST_GEOMETRY_TO_SUBTYPE:      412,
	ST_ASTEXT:                     413,
	ST_GEOMFROMTEXT:               414,
	ST_GEOMETRYTYPE:               415,
	ST_X:                          416,
	ST_Y:                          417,
	ST_NUMGEOMETRIES:              418,
	ST_GEOMETRYN:                  419,
	ST_ISEMPTY:                    420,
	ST_DISTANCE:                   421,
	ST_SRID:                       422,
	ST_LENGTH:                     423,
	ST_AREA:                       424,
	ST_CONTAINS:                   425,
	ST_WITHIN:                     426,
	ST_STARTPOINT:                 427,
	ST_ENDPOINT:                   428,
	ST_POINTN:                     429,
	ST_EXTERIORRING:               430,
	ST_NUMINTERIORRINGS:           431,
	ST_INTERIORRINGN:              432,
	ST_NUMPOINTS:                  433,
	ST_ISCLOSED:                   434,
	ST_ISCOLLECTION:               435,
	ST_DIMENSION:                  436,
	ST_ISSIMPLE:                   437,
	ST_ISRING:                     438,
	ST_ENVELOPE:                   439,
	ST_CENTROID:                   440,
	ST_BOUNDARY:                   441,
	ST_ISVALID:                    442,
	ST_POINTONSURFACE:             443,
	ST_INTERSECTS:                 444,
	ST_DISJOINT:                   445,
	ST_TOUCHES:                    446,
	ST_CROSSES:                    447,
	ST_OVERLAPS:                   448,
	ST_EQUALS:                     449,
	ST_COVERS:                     450,
	ST_COVEREDBY:                  451,
	JSON_LENGTH:                   452,
	HLL_ADD_AGG:                   453,
	HLL_MERGE_AGG:                 454,
	HLL_CARDINALITY:               455,
	JSON_TYPE:                     456,
	JSON_VALID:                    457,
	JSON_KEYS:                     458,
	JSON_PRETTY:                   459,
	JSON_SCHEMA_VALID:             460,
	JSON_SCHEMA_VALID_REPORT:      461,
	JSON_VALUE:                    462,
	ST_ASWKB:                      463,
	ST_GEOMFROMWKB:                464,
	ST_POINTFROMTEXT:              465,
	ST_LINEFROMTEXT:               466,
	ST_POLYFROMTEXT:               467,
	ST_MPOINTFROMTEXT:             468,
	ST_MLINEFROMTEXT:              469,
	ST_MPOLYFROMTEXT:              470,
	ST_GEOMCOLLFROMTEXT:           471,
	ST_POINTFROMWKB:               472,
	ST_LINEFROMWKB:                473,
	ST_POLYFROMWKB:                474,
	ST_MPOINTFROMWKB:              475,
	ST_MLINEFROMWKB:               476,
	ST_MPOLYFROMWKB:               477,
	ST_GEOMCOLLFROMWKB:            478,
	ST_LONGITUDE:                  479,
	ST_LATITUDE:                   480,
	ST_SWAPXY:                     481,
	ST_VALIDATE:                   482,
	ST_MAKEENVELOPE:               483,
	ST_DISTANCE_SPHERE:            484,
	ST_GEOHASH:                    485,
	ST_LATFROMGEOHASH:             486,
	ST_LONGFROMGEOHASH:            487,
	ST_POINTFROMGEOHASH:           488,
	MBRCONTAINS:                   489,
	MBRCOVEREDBY:                  490,
	MBRCOVERS:                     491,
	MBRDISJOINT:                   492,
	MBREQUALS:                     493,
	MBRINTERSECTS:                 494,
	MBROVERLAPS:                   495,
	MBRTOUCHES:                    496,
	MBRWITHIN:                     497,
	ST_ASGEOJSON:                  498,
	ST_GEOMFROMGEOJSON:            499,
	ST_CONVEXHULL:                 500,
	ST_SIMPLIFY:                   501,
	ST_COLLECT:                    502,
	ST_LINEINTERPOLATEPOINT:       503,
	ST_LINEINTERPOLATEPOINTS:      504,
	ST_POINTATDISTANCE:            505,
	ST_FRECHETDISTANCE:            506,
	ST_HAUSDORFFDISTANCE:          507,
	ST_UNION:                      508,
	ST_INTERSECTION:               509,
	ST_DIFFERENCE:                 510,
	ST_SYMDIFFERENCE:              511,
	ST_BUFFER:                     512,
	CAST_JSON_TO_ARRAY:            513,
	BIT_COUNT:                     514,
	IS_UUID:                       515,
	UUID_TO_BIN:                   516,
	BIN_TO_UUID:                   517,
	NAME_CONST:                    518,
	GET_LOCK:                      519,
	RELEASE_LOCK:                  520,
	IS_FREE_LOCK:                  521,
	IS_USED_LOCK:                  522,
	RELEASE_ALL_LOCKS:             523,
	S2_CELLID:                     524,
	S2_CELLID_LEVEL:               525,
	S2_CELLID_CENTER:              526,
	S2_CELLID_AREA:                527,
	S2_CELLID_PARENT:              528,
	S2_CELLID_EDGENEIGHBORS:       529,
	S2_CELLID_ALLNEIGHBORS:        530,
	S2_CELLID_ARENEIGHBORS:        531,
	H3_H3INDEX:                    532,
	H3_H3INDEX_RESOLUTION:         533,
	H3_H3INDEX_CENTER:             534,
	H3_H3INDEX_BOUNDARY:           535,
	H3_H3INDEX_PARENT:             536,
	H3_H3INDEX_NEIGHBORS:          537,
	H3_H3INDEX_ARENEIGHBORS:       538,
	ST_POINT:                      539,
	ST_POINT32:                    540,
	CAST_STRICT:                   541,
	DATE_TRUNC:                    542,
	JSON_CONTAINS:                 543,
	JSON_REMOVE:                   544,
	JSON_CONTAINS_PATH:            545,
	546:                           546, // retired prepared JSON ordering adapter; ID stays reserved
	JSON_MERGE_PATCH:              547,
	JSON_MERGE_PRESERVE:           548,
	JSON_OVERLAPS:                 549,
	VECBF16_FROM_BASE64:           550,
	VECF16_FROM_BASE64:            551,
	VECINT8_FROM_BASE64:           552,
	VECUINT8_FROM_BASE64:          553,
	CAST_ASSIGN:                   554,
	CAST_IGNORE:                   555,
	ONNX_RUN:                      556,
	APPROX_PERCENTILE:             557,
	MO_IS_LEGACY_TEMPORARY_TABLE:  558,
	MO_VIEW_DEFINITION:            603,
	MO_VIEW_CHECK_OPTION:          604,
	MAX_BY:                        559,
	MAX_BY_NON_NULL:               560,
	CHECK_CONSTRAINT_ASSERT:       561,
	LOAD_TEXT:                     562,
	ESQL_TVF_CONNECT:              563,
	ESQL_TVF_DISCONNECT:           564,
	SQL_TVF_CONNECT:               565,
	SQL_TVF_DISCONNECT:            566,
	LAST_KAFKA_MESSAGE_ID:         567,
	ENUM_DISPLAY_TO_INDEX:         568,
	L1_DISTANCE:                   570,
	JSON_ARRAY_APPEND:             571,
	577:                           577, // retired prepared JSON comparison adapter; ID stays reserved
	INTERNAL_JSON_MEMBER_OF:       578,
	JSON_STORAGE_SIZE:             579,
	JSON_STORAGE_FREE:             580,
	JSON_DEPTH:                    584,
	JSON_AGG_TO_DOUBLE:            585,
	JSON_ARRAY_INSERT:             586,
	PHYSICAL_SERIAL:               588,
	PHYSICAL_SERIAL_FULL:          589,
	PHYSICAL_COLLATION_KEY:        590,
	// FUNCTION_END_NUMBER is not a function, just a flag to record the max number of function.
	// TODO: every one should put the new function id in front of this one if you want to make a new function.
	EXTRACTVALUE:                      581,
	UPDATEXML:                         582,
	TO_INTERVAL_MICROSECOND:           583,
	UUID_SHORT:                        587,
	TANH:                              591,
	COSH:                              592,
	ASINH:                             593,
	ACOSH:                             594,
	ATANH:                             595,
	FORMAT_BYTES:                      596,
	FORMAT_PICO_TIME:                  597,
	TO_CALENDAR_INTERVAL:              598,
	CHECK_ASYNC_DATALINK_SOURCE:       599,
	INTERNAL_TABLE_COLLATION:          600,
	TIMESTAMPADD_SECOND_INTERVAL:      601,
	LOAD_FK_IGNORE_CHECK:              602,
	SMA:                               605,
	WMA:                               606,
	TRIMA:                             607,
	EMA:                               608,
	WILDER:                            609,
	KAMA:                              610,
	DEMA:                              611,
	TEMA:                              612,
	T3:                                613,
	MMAXDRAWDOWN:                      614,
	CUMPOSITIVESTREAK:                 615,
	MRANK:                             616,
	CUMRANK:                           617,
	TMRANK:                            618,
	QUANTILE_EXACT_WEIGHTED:           619,
	UNSIGNED_DECIMAL_ADMISSION:        620,
	UNSIGNED_DECIMAL_ADMISSION_STRICT: 621,
	UNSIGNED_DECIMAL_ADMISSION_IGNORE: 622,
	MO_INDEX_SUB_PART:                 623,
	// Exponentially weighted window statistics (issue #29945); renumbered
	// above main's 605..623 allocation during the PR rebase.
	EWM_MEAN:                 624,
	EWM_VAR:                  625,
	EWM_STD:                  626,
	EWM_COV:                  627,
	EWM_CORR:                 628,
	VECTOR_MATMUL:            629,
	VECBLOCK_JSON:            630,
	VECBLOCK_BINARY:          631,
	UNZIP_FILE:               632,
	TEMPORAL_DATETIME_BOUND:  634,
	TEMPORAL_TIMESTAMP_BOUND: 635,
	MO_IS_PHYSICAL_INDEX:     633,
	MO_ASSERT_SNAPSHOT_AFTER: 636,
	UUID_V1:                  642,
	UUID_V4:                  643,
	UUID_V6:                  644,
	UUID_EXTRACT_VERSION:     645,
	UUID_EXTRACT_TIMESTAMP:   646,
	PERCENTILE_CONT:          647,
	PERCENTILE_DISC:          648,
	FK_IGNORE_CHECK:          649,
	NOT_NULL_ASSERT:          651,
	ENUM_GENERAL_CI_KEY:      653,
	ENUM_GENERAL_CI_COMPARE:  654,
	PREFIX_IN_ROW:            655,
	MO_LOGTAIL_APPLIED_TIME:  659,
	STARLARK_UDF:             660,
	JQ_UDF:                   661,
	UDA:                      662,
	NATIVE_UDF:               663,
	MO_ENUM_IGNORE_FILL:      664,
	STATEMENT_DIGEST_TEXT:    665,
	STATEMENT_DIGEST:         666,
	FUNCTION_END_NUMBER:      667,
}

func Test_funids(t *testing.T) {
	check := func(fid int) {
		if _, ok := predefinedFunids[fid]; !ok {
			require.Failf(t, "no functionid in 'predefinedFunids'", "put funtion id %d into 'predefinedFunids'", fid)
		} else {
			require.Equal(t, fid, predefinedFunids[fid])
		}
		require.Greater(t, FUNCTION_END_NUMBER, fid)
	}
	for _, fun := range allSupportedFunctions {
		check(fun.functionId)
	}

	for _, fid := range functionIdRegister {
		check(int(fid))
	}
}

func TestEnumIgnoreFillOverloadID(t *testing.T) {
	// This internal function has no SQL name to rebind a stored expression.
	id := EnumIgnoreFillOverloadID()
	require.Equal(t, EncodeOverloadID(664, 0), id)
	registered, err := GetFunctionById(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, []types.T{types.T_enum, types.T_enum}, registered.args)
	require.Equal(t, types.T_enum, registered.retType(nil).Oid)
}

func TestReleased42FunctionOverloads(t *testing.T) {
	// 4.2 stores these numeric identities in bound expressions. Verify
	// both paths that consume them: lookup by ID and rebinding by SQL name.
	tests := []struct {
		name     string
		function int32
		overload int32
		args     []types.T
		result   types.T
	}{
		{"cast_index_to_value", 305, 1, []types.T{types.T_varchar, types.T_enum, types.T_int64}, types.T_varchar},
		{"cast_value_to_index", 306, 1, []types.T{types.T_varchar, types.T_varchar, types.T_int64}, types.T_enum},
		// A same-domain tuple extraction is validated without changing its ordinal.
		{"cast_value_to_index", 306, 4, []types.T{types.T_varchar, types.T_enum, types.T_int64}, types.T_enum},
		{"cast_index_value_to_index", 307, 1, []types.T{types.T_varchar, types.T_uint16, types.T_int64}, types.T_enum},
		// Main's wide integer overloads follow the released slots.
		{"cast_index_value_to_index", 307, 2, []types.T{types.T_varchar, types.T_int64}, types.T_enum},
		{"cast_index_value_to_index", 307, 3, []types.T{types.T_varchar, types.T_uint64}, types.T_enum},
		{"load_text", 562, 0, []types.T{types.T_varchar}, types.T_text},
		{"load_text", 562, 1, []types.T{types.T_char}, types.T_text},
		{"load_text", 562, 2, []types.T{types.T_datalink}, types.T_text},
		{"esql_tvf_connect", 563, 0, []types.T{types.T_varchar}, types.T_varchar},
		{"esql_tvf_disconnect", 564, 0, []types.T{types.T_varchar}, types.T_bool},
		{"sql_tvf_connect", 565, 0, []types.T{types.T_varchar}, types.T_varchar},
		{"sql_tvf_disconnect", 566, 0, []types.T{types.T_varchar}, types.T_bool},
		{"last_kafka_message_id", 567, 0, []types.T{}, types.T_int64},
		{"_enum_display_to_index", 568, 0, []types.T{types.T_varchar, types.T_varchar, types.T_int64}, types.T_enum},
	}
	for _, tc := range tests {
		args := make([]types.Type, len(tc.args))
		for i, arg := range tc.args {
			args[i] = arg.ToType()
		}
		bound, err := GetFunctionByName(t.Context(), tc.name, args)
		require.NoError(t, err, tc.name)
		id := EncodeOverloadID(tc.function, tc.overload)
		require.Equal(t, id, bound.GetEncodedOverloadID(), "%s(%v)", tc.name, tc.args)
		registered, err := GetFunctionById(t.Context(), id)
		require.NoError(t, err, tc.name)
		require.Equal(t, tc.args, registered.args, tc.name)
		require.Equal(t, tc.result, registered.retType(args).Oid, tc.name)
	}
}

// The EWM window functions and temporal planning helpers were added on
// parallel branches. Both families must survive binding and plan encoding.
func TestEWMAndTemporalFunctionRegistryCoexist(t *testing.T) {
	f := types.T_float64.ToType()
	n := types.T_int32.ToType()
	tests := []struct {
		name   string
		id     int32
		args   []types.Type
		window bool
	}{
		{"ewmmean", EWM_MEAN, []types.Type{f, f}, true},
		{"ewmvar", EWM_VAR, []types.Type{f, f}, true},
		{"ewmstd", EWM_STD, []types.Type{f, f}, true},
		{"ewmcov", EWM_COV, []types.Type{f, f, f}, true},
		{"ewmcorr", EWM_CORR, []types.Type{f, f, f}, true},
		{"__mo_temporal_datetime_bound", TEMPORAL_DATETIME_BOUND, []types.Type{types.T_timestamp.ToType(), n, n, n}, false},
		{"__mo_temporal_timestamp_bound", TEMPORAL_TIMESTAMP_BOUND, []types.Type{types.T_datetime.ToType(), n, n, n}, false},
	}
	seen := make(map[int32]string)
	for _, tc := range tests {
		result, err := GetFunctionByName(context.Background(), tc.name, tc.args)
		require.NoError(t, err, tc.name)
		encoded := result.GetEncodedOverloadID()
		id, _ := DecodeOverloadID(encoded)
		require.Equal(t, tc.id, id, tc.name)
		if old, exists := seen[id]; exists {
			require.Equal(t, old, tc.name)
		} else {
			seen[id] = tc.name
		}
		implementation, ok := GetFunctionByIdWithoutError(encoded)
		require.True(t, ok, tc.name)
		require.Equal(t, tc.window, implementation.IsWin(), tc.name)
		expr := &planpb.Expr{Expr: &planpb.Expr_F{F: &planpb.Function{Func: &planpb.ObjectRef{Obj: encoded, ObjName: tc.name}}}}
		require.Equal(t, !tc.window, RequiresRuntimeEvaluation(expr), tc.name)
		wire, err := expr.Marshal()
		require.NoError(t, err)
		var decoded planpb.Expr
		require.NoError(t, decoded.Unmarshal(wire))
		require.Equal(t, encoded, decoded.GetF().Func.Obj)
		actual, ok := GetFunctionByIdWithoutError(decoded.GetF().Func.Obj)
		require.True(t, ok)
		require.Equal(t, tc.window, actual.IsWin(), tc.name)
	}
	require.Len(t, seen, 7)
	_, err := GetFunctionByName(context.Background(), "__mo_temporal_bound_not_empty", []types.Type{types.T_timestamp.ToType(), n, n})
	require.Error(t, err)
	_, err = GetFunctionByName(context.Background(), "__mo_temporal_datetime_bound", []types.Type{types.T_timestamp.ToType(), n, n, n, types.T_bool.ToType()})
	require.Error(t, err)
}
