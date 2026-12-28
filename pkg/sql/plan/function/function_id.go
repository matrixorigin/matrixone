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

const (
	Distinct     = 0x8000000000000000
	DistinctMask = 0x7FFFFFFFFFFFFFFF
)

// All function IDs
// Before allocating an ID, check the registries on main and 4.2-dev.
// Released expressions can retain their numeric function and overload IDs.
// Compare the changed registry with the latest 4.2 release and the active peer:
// bash optools/check-function-registry/ci.sh main origin/main HEAD.
const (
	EQUAL              = 0 // =
	NOT_EQUAL          = 1 // <>
	GREAT_THAN         = 2 // >
	GREAT_EQUAL        = 3 // >=
	LESS_THAN          = 4 // <
	LESS_EQUAL         = 5 // <=
	BETWEEN            = 6
	UNARY_PLUS         = 7  // UNARY_PLUS +
	UNARY_MINUS        = 8  // UNARY_MINUS -
	UNARY_TILDE        = 9  // UNARY_TILDE ~
	PLUS               = 10 // +
	MINUS              = 11 // -
	MULTI              = 12 // *
	DIV                = 13 // /
	INTEGER_DIV        = 14 // Div
	MOD                = 15 // %
	CONCAT             = 16 // ||
	AND                = 17
	OR                 = 18
	XOR                = 19
	NOT                = 20
	CAST               = 21
	BIT_CAST           = 22
	IS                 = 23
	ISNOT              = 24
	ISNULL             = 25
	ISNOTNULL          = 26
	ISTRUE             = 27
	ISNOTTRUE          = 28
	ISFALSE            = 29
	ISNOTFALSE         = 30
	ISEMPTY            = 31
	NOT_IN_ROWS        = 32
	OP_BIT_AND         = 33 // &
	OP_BIT_OR          = 34 // |
	OP_BIT_XOR         = 35 // ^
	OP_BIT_SHIFT_LEFT  = 36 // <<
	OP_BIT_SHIFT_RIGHT = 37 // >>

	ABS               = 38
	ACOS              = 39
	ADDDATE           = 40
	ADDTIME           = 41
	AES_DECRYPT       = 42
	AES_ENCRYPT       = 43
	ANY_VALUE         = 44
	APPROX_COUNT      = 45
	ARRAY_AGG         = 46
	ARRAY_APPEND      = 47
	ARRAY_CAT         = 48
	ARRAY_CONTAINS    = 49
	ARRAY_POSITION    = 50
	ARRAY_SIZE        = 51
	ASCII             = 52
	ASIN              = 53
	ASSERT            = 54
	ATAN              = 55
	ATAN2             = 56
	AVG               = 57
	AVG_TW_CACHE      = 58
	AVG_TW_RESULT     = 59
	BASE64_DECODE     = 60
	BASE64_ENCODE     = 61
	BIT_AND           = 62
	BIT_LENGTH        = 63
	BIT_NOT           = 64
	BIT_OR            = 65
	BIT_XOR           = 66
	BITAGG_AND        = 67
	BITAGG_OR         = 68
	BOOLAGG_AND       = 69
	BOOLAGG_OR        = 70
	CASE              = 71
	CEIL              = 72
	CHR               = 73
	COALESCE          = 74
	FIELD             = 75
	CONCAT_WS         = 76
	CONTAINS          = 77
	CORR              = 78
	COS               = 79
	COT               = 80
	CRC32             = 81
	COUNT             = 82
	COUNT_IF          = 83
	COVAR_POP         = 84
	COVAR_SAMPLE      = 85
	CONVERT_TZ        = 86
	CUME_DIST         = 87
	CURRENT_DATE      = 88
	CURRENT_TIMESTAMP = 89
	DATE_FROM_PARTS   = 90
	DATE_PART         = 91
	DATEADD           = 92
	DATEDIFF          = 93
	TIMEDIFF          = 94
	TIMESTAMPDIFF     = 95
	DENSE_RANK        = 96
	MO_WIN_DIVISOR    = 97
	EMPTY             = 98
	ENDSWITH          = 99
	EXP               = 100
	FINDINSET         = 101
	FIRST_VALUE       = 102
	FLOOR             = 103
	GREATEST          = 104
	GROUPING          = 105
	HASH              = 106
	HASH_AGG          = 107
	HEX_DECODE        = 108
	HEX_ENCODE        = 109
	HEX               = 110
	UNHEX             = 111
	MD5               = 112
	IFF               = 113
	IFNULL            = 114
	ILIKE             = 115
	ILIKE_ALL         = 116
	ILIKE_ANY         = 117
	IN                = 118
	LAG               = 119
	LAST_VALUE        = 120
	LEAD              = 121
	LEAST             = 122
	LEFT              = 123
	LENGTH            = 124
	LENGTH_UTF8       = 125
	LIKE              = 126
	LIKE_ALL          = 127
	LIKE_ANY          = 128
	LN                = 129
	NOT_IN            = 130
	LOG               = 131
	LOG2              = 132
	LOG10             = 133
	LOWER             = 134
	LPAD              = 135
	LTRIM             = 136
	MAX               = 137
	MEDIAN            = 138
	MIN               = 139
	MODE              = 140
	MONTH             = 141
	NORMAL            = 142
	NTH_VALUE         = 143
	NTILE             = 144
	NULLIF            = 145
	PERCENT_RANK      = 146
	PI                = 147
	POSITION          = 148
	POW               = 149
	PREFIX_EQ         = 150
	PREFIX_IN         = 151
	PREFIX_BETWEEN    = 152
	RADIAN            = 153
	RANDOM            = 154
	RANK              = 155
	REGEXP            = 156
	REGEXP_INSTR      = 157
	REGEXP_LIKE       = 158
	REGEXP_REPLACE    = 159
	REGEXP_SUBSTR     = 160
	REG_MATCH         = 161
	NOT_REG_MATCH     = 162
	REPEAT            = 163
	REPLACE           = 164
	REVERSE           = 165
	RIGHT             = 166
	ROUND             = 167
	ROW_NUMBER        = 168
	RPAD              = 169
	RTRIM             = 170
	SIGN              = 171
	SIN               = 172
	SINH              = 173
	SPACE             = 174
	SPLIT             = 175
	SPLIT_PART        = 176
	SQRT              = 177
	STARCOUNT         = 178
	STARTSWITH        = 179
	STDDEV_POP        = 180
	STDDEV_SAMPLE     = 181
	SUBSTR            = 182
	SUM               = 183
	SYSDATE           = 184
	GROUP_CONCAT      = 185
	TAN               = 186
	TO_DATE           = 187
	STR_TO_DATE       = 188
	TO_INTERVAL       = 189
	TRANSLATE         = 190
	TRIM              = 191
	UNIFORM           = 192
	SHA1              = 193
	SHA2              = 194
	UTC_TIMESTAMP     = 195
	UNIX_TIMESTAMP    = 196
	FROM_UNIXTIME     = 197
	UPPER             = 198
	VAR_POP           = 199
	VAR_SAMPLE        = 200

	// Date and Time functions
	LAST_DAY = 201
	MAKEDATE = 202

	DATE            = 203
	TIME            = 204
	DAY             = 205
	DAYOFYEAR       = 206
	INTERVAL        = 207
	EXTRACT         = 208
	OCT             = 209
	SUBSTRING       = 210
	ENCODE          = 211
	DECODE          = 212
	TO_BASE64       = 213
	FROM_BASE64     = 214
	SUBSTRING_INDEX = 215
	WEEK            = 216
	WEEKDAY         = 217
	YEAR            = 218
	HOUR            = 219
	MINUTE          = 220
	SECOND          = 221
	TO_DAYS         = 222
	TO_SECONDS      = 223

	DATE_ADD              = 224
	DATE_SUB              = 225
	APPROX_COUNT_DISTINCT = 226

	LOAD_FILE = 227
	SAVE_FILE = 228

	// information functions
	// Reference to : https://dev.mysql.com/doc/refman/8.0/en/information-functions.html
	DATABASE             = 229
	USER                 = 230
	CONNECTION_ID        = 231
	CHARSET              = 232
	CONVERT              = 233
	CURRENT_ROLE         = 234
	FOUND_ROWS           = 235
	ICULIBVERSION        = 236
	LAST_INSERT_ID       = 237
	LAST_QUERY_ID        = 238
	LAST_UUID            = 239
	ROLES_GRAPHML        = 240
	ROW_COUNT            = 241
	VERSION              = 242
	COLLATION            = 243
	CURRENT_ACCOUNT_ID   = 244
	CURRENT_ACCOUNT_NAME = 245
	CURRENT_ROLE_ID      = 246
	CURRENT_ROLE_NAME    = 247
	CURRENT_USER_ID      = 248
	CURRENT_USER_NAME    = 249

	TIMESTAMP            = 250
	DATE_FORMAT          = 251
	JSON_EXTRACT         = 252
	JSON_EXTRACT_STRING  = 253
	JSON_EXTRACT_FLOAT64 = 254
	JSON_QUOTE           = 255
	JSON_UNQUOTE         = 256
	JSON_ROW             = 257

	JQ       = 258
	TRY_JQ   = 259
	WASM     = 260
	TRY_WASM = 261
	FORMAT   = 262
	SLEEP    = 263
	INSTR    = 264
	LOCATE   = 265

	UUID           = 266
	SERIAL         = 267
	SERIAL_FULL    = 268
	SERIAL_EXTRACT = 269
	BIN            = 270

	ENABLE_FAULT_INJECTION  = 271
	DISABLE_FAULT_INJECTION = 272
	ADD_FAULT_POINT         = 273 // Add a fault point
	REMOVE_FAULT_POINT      = 274 // Remove
	TRIGGER_FAULT_POINT     = 275 // Trigger.
	MO_WIN_TRUNCATE         = 276

	MO_MEMORY_USAGE                = 277 // Dump memory usage
	MO_ENABLE_MEMORY_USAGE_DETAIL  = 278
	MO_DISABLE_MEMORY_USAGE_DETAIL = 279

	// MO_CTL is used to check some internal status, and issue some ctl commands to the service.
	// see builtin.ctl.ctl.go to get detail.
	MO_CTL = 280

	MO_SHOW_VISIBLE_BIN      = 281 // parse type/onUpdate/default []byte to visible string
	MO_SHOW_VISIBLE_BIN_ENUM = 282 //  parse type/onUpdate/default []byte to visible string for enum
	MO_SHOW_COL_UNIQUE       = 283 // show column whether unique key

	MO_TABLE_ROWS    = 284 // table rows
	MO_TABLE_SIZE    = 285 // table size
	MO_TABLE_COL_MAX = 286 // table column max value
	MO_TABLE_COL_MIN = 287 // table column min value

	MO_LOG_DATE    = 288 // parse date from string, like __mo_filepath
	PURGE_LOG      = 289 // purge mo internal log, like rawlog, statement_info, metric
	MO_ADMIN_NAME  = 290 // get mo admin name of account
	MO_CU          = 291
	MO_CU_V1       = 292
	MO_EXPLAIN_PHY = 293

	GIT_VERSION   = 294
	BUILD_VERSION = 295

	// be used: insert into t1 values(1,1) on duplicate key update a=values(a)+a+1
	VALUES                        = 296
	BINARY                        = 297
	INTERNAL_CHAR_LENGTH          = 298
	INTERNAL_CHAR_SIZE            = 299
	INTERNAL_NUMERIC_PRECISION    = 300
	INTERNAL_NUMERIC_SCALE        = 301
	INTERNAL_DATETIME_SCALE       = 302
	INTERNAL_COLUMN_CHARACTER_SET = 303
	INTERNAL_AUTO_INCREMENT       = 304

	// be used: enum
	CAST_INDEX_TO_VALUE       = 305
	CAST_VALUE_TO_INDEX       = 306
	CAST_INDEX_VALUE_TO_INDEX = 307

	// be used: show snapshots
	CAST_NANO_TO_TIMESTAMP = 308
	// be used: show pitr
	CAST_RANGE_VALUE_UNIT = 309

	// Sequence function
	NEXTVAL = 310
	SETVAL  = 311
	CURRVAL = 312
	LASTVAL = 313

	// Array Function
	SUMMATION         = 314
	L1_NORM           = 315 // L1_NORMALIZATION
	L2_NORM           = 316 // L2 NORMALIZATION
	INNER_PRODUCT     = 317
	COSINE_SIMILARITY = 318
	VECTOR_DIMS       = 319 // VECTOR DIMENSIONS
	NORMALIZE_L2      = 320 // NORMALIZE L2
	L2_DISTANCE       = 321 // L2_DISTANCE
	L2_DISTANCE_SQ    = 322 // L2_DISTANCE_SQ
	COSINE_DISTANCE   = 323 // COSINE_DISTANCE
	CLUSTER_CENTERS   = 324 // CLUSTER_CENTERS
	SUB_VECTOR        = 325 // SUB_VECTOR

	PYTHON_UDF = 326

	// observation function
	MO_CPU      = 327
	MO_MEMORY   = 328
	MO_CPU_DUMP = 329

	// bitmap function
	BITMAP_BIT_POSITION  = 330
	BITMAP_BUCKET_NUMBER = 331
	BITMAP_COUNT         = 332
	BITMAP_CONSTRUCT_AGG = 333
	BITMAP_OR_AGG        = 334

	// fulltext function
	FULLTEXT_MATCH       = 335
	FULLTEXT_MATCH_SCORE = 336

	JSON_SET     = 337
	JSON_INSERT  = 338
	JSON_REPLACE = 339

	// fault inject function
	FAULT_INJECT = 340

	L2_DISTANCE_XC    = 341
	L2_DISTANCE_SQ_XC = 342

	TS_TO_TIME = 343
	STRCMP     = 344

	STARLARK     = 345
	TRY_STARLARK = 346

	LLM_CHAT      = 347
	LLM_EMBEDDING = 348

	// hash partition function
	HASH_PARTITION = 349

	// mo_tuple_expr function
	MO_TUPLE_EXPR = 350

	// function `current_time`, `curtime`
	CURRENT_TIME = 351

	// function `truncate`
	TRUNCATE = 352

	// function `char`
	CHAR = 353

	// function `insert`
	INSERT = 354

	// function `ord`
	ORD = 355

	// function `quote`
	QUOTE = 356

	// function `soundex`
	SOUNDEX = 357

	// function `degrees`
	DEGREES = 358

	// function `radians`
	RADIANS = 359

	// function `dayofweek`
	DAYOFWEEK = 360

	// function `microsecond`
	MICROSECOND = 361

	// function `quarter`
	QUARTER = 362

	// function `time_format`
	TIME_FORMAT = 363

	// function `timestampadd`
	TIMESTAMPADD = 364

	// function `json_array`
	JSON_ARRAY = 365

	// function `json_object`
	JSON_OBJECT = 366

	// function `conv`
	CONV = 367

	// function `dayname`
	DAYNAME = 368

	// function `dayofmonth`
	DAYOFMONTH = 369

	// function `from_days`
	FROM_DAYS = 370

	// function `get_format`
	GET_FORMAT = 371

	// function `localtime`
	LOCALTIME = 372

	// function `maketime`
	MAKETIME = 373

	// function `monthname`
	MONTHNAME = 374

	// function `period_add`
	PERIOD_ADD = 375

	// function `period_diff`
	PERIOD_DIFF = 376

	// function `sec_to_time`
	SEC_TO_TIME = 377

	// function `subtime`
	SUBTIME = 378

	// function `time_to_sec`
	TIME_TO_SEC = 379

	// function `utc_date`
	UTC_DATE = 380

	// function `utc_time`
	UTC_TIME = 381

	// function `weekofyear`
	WEEKOFYEAR = 382

	// function `yearweek`
	YEARWEEK = 383

	// function `elt`
	ELT = 384

	// function `export_set`
	EXPORT_SET = 385

	// function `make_set`
	MAKE_SET = 386

	// function `compress`
	COMPRESS = 387

	// function `uncompress`
	UNCOMPRESS = 388

	// function `uncompressed_length`
	UNCOMPRESSED_LENGTH = 389

	// function `random_bytes`
	RANDOM_BYTES = 390

	// function `validate_password_strength`
	VALIDATE_PASSWORD_STRENGTH = 391

	// function `inet6_aton`
	INET6_ATON = 392

	// function `inet6_ntoa`
	INET6_NTOA = 393

	// function `inet_aton`
	INET_ATON = 394

	// function `inet_ntoa`
	INET_NTOA = 395

	// function `is_ipv4`
	IS_IPV4 = 396

	// function `is_ipv6`
	IS_IPV6 = 397

	// function `is_ipv4_compat`
	IS_IPV4_COMPAT = 398

	// function `is_ipv4_mapped`
	IS_IPV4_MAPPED = 399

	// function `json_arrayagg`
	JSON_ARRAYAGG = 400

	// function `json_objectagg`
	JSON_OBJECTAGG = 401

	// function `mo_feature_registry_upsert`
	MO_FEATURE_REGISTRY_UPSERT = 402

	// function `mo_feature_limit_upsert`
	MO_FEATURE_LIMIT_UPSERT = 403

	IN_RANGE        = 404
	PREFIX_IN_RANGE = 405
	NULL_SAFE_EQUAL = 406

	CAST_INDEX_TO_SET_VALUE       = 407
	CAST_SET_VALUE_TO_INDEX       = 408
	CAST_SET_INDEX_VALUE_TO_INDEX = 409

	VECF32_FROM_BASE64       = 410
	VECF64_FROM_BASE64       = 411
	CAST_GEOMETRY_TO_SUBTYPE = 412
	ST_ASTEXT                = 413
	ST_GEOMFROMTEXT          = 414
	ST_GEOMETRYTYPE          = 415
	ST_X                     = 416
	ST_Y                     = 417
	ST_NUMGEOMETRIES         = 418
	ST_GEOMETRYN             = 419
	ST_ISEMPTY               = 420
	ST_DISTANCE              = 421
	ST_SRID                  = 422
	ST_LENGTH                = 423
	ST_AREA                  = 424
	ST_CONTAINS              = 425
	ST_WITHIN                = 426
	ST_STARTPOINT            = 427
	ST_ENDPOINT              = 428
	ST_POINTN                = 429
	ST_EXTERIORRING          = 430
	ST_NUMINTERIORRINGS      = 431
	ST_INTERIORRINGN         = 432
	ST_NUMPOINTS             = 433
	ST_ISCLOSED              = 434
	ST_ISCOLLECTION          = 435
	ST_DIMENSION             = 436
	ST_ISSIMPLE              = 437
	ST_ISRING                = 438
	ST_ENVELOPE              = 439
	ST_CENTROID              = 440
	ST_BOUNDARY              = 441
	ST_ISVALID               = 442
	ST_POINTONSURFACE        = 443
	ST_INTERSECTS            = 444
	ST_DISJOINT              = 445
	ST_TOUCHES               = 446
	ST_CROSSES               = 447
	ST_OVERLAPS              = 448
	ST_EQUALS                = 449
	ST_COVERS                = 450
	ST_COVEREDBY             = 451
	JSON_LENGTH              = 452
	HLL_ADD_AGG              = 453
	HLL_MERGE_AGG            = 454
	HLL_CARDINALITY          = 455
	JSON_TYPE                = 456
	JSON_VALID               = 457
	JSON_KEYS                = 458
	JSON_PRETTY              = 459
	JSON_SCHEMA_VALID        = 460
	JSON_SCHEMA_VALID_REPORT = 461
	JSON_VALUE               = 462

	// GIS binary I/O
	ST_ASWKB       = 463
	ST_GEOMFROMWKB = 464

	// GIS typed text constructors
	ST_POINTFROMTEXT    = 465
	ST_LINEFROMTEXT     = 466
	ST_POLYFROMTEXT     = 467
	ST_MPOINTFROMTEXT   = 468
	ST_MLINEFROMTEXT    = 469
	ST_MPOLYFROMTEXT    = 470
	ST_GEOMCOLLFROMTEXT = 471

	// GIS typed WKB constructors
	ST_POINTFROMWKB    = 472
	ST_LINEFROMWKB     = 473
	ST_POLYFROMWKB     = 474
	ST_MPOINTFROMWKB   = 475
	ST_MLINEFROMWKB    = 476
	ST_MPOLYFROMWKB    = 477
	ST_GEOMCOLLFROMWKB = 478

	// GIS point/misc
	ST_LONGITUDE       = 479
	ST_LATITUDE        = 480
	ST_SWAPXY          = 481
	ST_VALIDATE        = 482
	ST_MAKEENVELOPE    = 483
	ST_DISTANCE_SPHERE = 484

	// GIS GeoHash
	ST_GEOHASH          = 485
	ST_LATFROMGEOHASH   = 486
	ST_LONGFROMGEOHASH  = 487
	ST_POINTFROMGEOHASH = 488

	// GIS MBR (minimum bounding rectangle) predicates
	MBRCONTAINS   = 489
	MBRCOVEREDBY  = 490
	MBRCOVERS     = 491
	MBRDISJOINT   = 492
	MBREQUALS     = 493
	MBRINTERSECTS = 494
	MBROVERLAPS   = 495
	MBRTOUCHES    = 496
	MBRWITHIN     = 497

	// GIS GeoJSON
	ST_ASGEOJSON       = 498
	ST_GEOMFROMGEOJSON = 499

	// GIS constructive operations
	ST_CONVEXHULL = 500
	ST_SIMPLIFY   = 501
	ST_COLLECT    = 502

	// GIS linear referencing
	ST_LINEINTERPOLATEPOINT  = 503
	ST_LINEINTERPOLATEPOINTS = 504
	ST_POINTATDISTANCE       = 505

	// GIS discrete curve distances
	ST_FRECHETDISTANCE   = 506
	ST_HAUSDORFFDISTANCE = 507

	// GIS Boolean overlay operations
	ST_UNION         = 508
	ST_INTERSECTION  = 509
	ST_DIFFERENCE    = 510
	ST_SYMDIFFERENCE = 511

	// GIS buffer
	ST_BUFFER = 512

	// merged from upstream/main (renumbered to avoid colliding with the GIS block above)
	CAST_JSON_TO_ARRAY = 513

	BIT_COUNT         = 514
	IS_UUID           = 515
	UUID_TO_BIN       = 516
	BIN_TO_UUID       = 517
	NAME_CONST        = 518
	GET_LOCK          = 519
	RELEASE_LOCK      = 520
	IS_FREE_LOCK      = 521
	IS_USED_LOCK      = 522
	RELEASE_ALL_LOCKS = 523

	// S2 geometry (github.com/golang/geo/s2) cell functions. A CellId is a
	// BIGINT UNSIGNED (uint64). See docs/design/s2h3_funcs.md.
	S2_CELLID               = 524
	S2_CELLID_LEVEL         = 525
	S2_CELLID_CENTER        = 526
	S2_CELLID_AREA          = 527
	S2_CELLID_PARENT        = 528
	S2_CELLID_EDGENEIGHBORS = 529
	S2_CELLID_ALLNEIGHBORS  = 530
	S2_CELLID_ARENEIGHBORS  = 531

	// H3 hierarchical hexagonal index (github.com/uber/h3-go) functions. An
	// H3Index is a BIGINT UNSIGNED (uint64). See docs/design/s2h3_funcs.md.
	H3_H3INDEX              = 532
	H3_H3INDEX_RESOLUTION   = 533
	H3_H3INDEX_CENTER       = 534
	H3_H3INDEX_BOUNDARY     = 535
	H3_H3INDEX_PARENT       = 536
	H3_H3INDEX_NEIGHBORS    = 537
	H3_H3INDEX_ARENEIGHBORS = 538

	// GIS numeric point constructors: ST_Point(x, y) -> GEOMETRY (POINT),
	// ST_Point32(x, y) -> GEOMETRY32 (POINT), where x is longitude/X and y is
	// latitude/Y.
	ST_POINT   = 539
	ST_POINT32 = 540

	// function `cast_strict`
	CAST_STRICT                  = 541
	DATE_TRUNC                   = 542
	JSON_CONTAINS                = 543
	JSON_REMOVE                  = 544
	JSON_CONTAINS_PATH           = 545
	INTERNAL_JSON_ORDERING_PARAM = 546 // retired: prepared parameters are typed
	JSON_MERGE_PATCH             = 547
	JSON_MERGE_PRESERVE          = 548
	JSON_OVERLAPS                = 549

	// vec{bf16,f16,int8}_from_base64: decode a base64 payload of the narrow type's
	// raw bytes into that narrow vector type — the narrow siblings of
	// vecf32_from_base64 / vecf64_from_base64. Used by the ivfflat narrow re-rank,
	// where the query must be a constant narrow vec literal matching the narrow
	// entries (a cast of vecf32_from_base64 does not constant-fold, breaking the
	// ORDER BY index pushdown).
	// Renumbered after the main merge, which took 524-548 for the S2/H3/ST_POINT/
	// CAST_STRICT/DATE_TRUNC/JSON_CONTAINS/JSON_REMOVE and the new JSON_CONTAINS_PATH/
	// INTERNAL_JSON_ORDERING_PARAM/JSON_MERGE_PATCH/JSON_MERGE_PRESERVE functions (545-548).
	// These IDs are referenced by name only (name map + list_builtIn registration), so
	// renumbering is safe.
	VECBF16_FROM_BASE64  = 550
	VECF16_FROM_BASE64   = 551
	VECINT8_FROM_BASE64  = 552
	VECUINT8_FROM_BASE64 = 553
	// function `cast_assign`
	CAST_ASSIGN = 554
	// function `cast_ignore`
	CAST_IGNORE = 555
	// function `approx_percentile`
	APPROX_PERCENTILE = 557
	// function `mo_is_legacy_temporary_table`
	MO_IS_LEGACY_TEMPORARY_TABLE = 558
	// function `mo_view_definition`
	MO_VIEW_DEFINITION = 603
	// function `mo_view_check_option`
	MO_VIEW_CHECK_OPTION = 604

	// Local sliding-window ranks (issue #29947): argument-windowed frame-local
	// competition rank, registered as value-window functions. Renumbered
	// 605/606/607 -> 616/617/618 when main's technical-indicator kernels
	// (#31017) claimed 605..615; ids are referenced by name everywhere, so
	// renumbering is safe, and the ranks stay below the sentinel.
	MRANK   = 616
	CUMRANK = 617
	TMRANK  = 618

	// onnx_run: evaluate an ONNX model. Renumbered as main merges claim ids
	// (549->554->556); referenced by name only, so renumbering is safe.
	ONNX_RUN = 556
	// Internal CHECK constraint assertion. This is protocol-gated because older
	// CNs do not have this function ID.
	CHECK_CONSTRAINT_ASSERT = 561

	MAX_BY          = 559
	MAX_BY_NON_NULL = 560

	// IDs carried by released 4.2 expressions. Preserve their overload order.
	LOAD_TEXT             = 562
	ESQL_TVF_CONNECT      = 563
	ESQL_TVF_DISCONNECT   = 564
	SQL_TVF_CONNECT       = 565
	SQL_TVF_DISCONNECT    = 566
	LAST_KAFKA_MESSAGE_ID = 567
	ENUM_DISPLAY_TO_INDEX = 568

	// Manhattan distance. Completes the op_type set an IVF-FLAT index can be built
	// with: vector_l1_ops was already accepted at CREATE INDEX, but without this
	// function neither the user query nor the index's own generated search SQL
	// (MetricTypeToDistFuncName) could name the metric (#25966).
	L1_DISTANCE = 570

	// JSON_ARRAY_APPEND appends values to arrays within a JSON document.
	JSON_ARRAY_APPEND = 571

	INTERNAL_JSON_COMPARISON_PARAM = 577 // retired: prepared parameters are typed
	INTERNAL_JSON_MEMBER_OF        = 578
	// JSON_STORAGE_SIZE and JSON_STORAGE_FREE expose MatrixOne's ByteJson
	// logical payload size and currently-supported free-space contract.
	JSON_STORAGE_SIZE = 579
	JSON_STORAGE_FREE = 580
	JSON_DEPTH        = 584
	// JSON_AGG_TO_DOUBLE is the MySQL warning-conversion boundary used by
	// numeric aggregates (SUM/AVG/VAR_*/STDDEV_*). It is not public SQL.
	JSON_AGG_TO_DOUBLE = 585
	// JSON_ARRAY_INSERT inserts values before array elements selected by paths.
	// Keep main's allocated id stable when adding newer internal functions.
	JSON_ARRAY_INSERT = 586
	// Internal schema-aware serializers used by index maintenance. They are
	// deliberately separate from generic SERIAL, whose value round trip must
	// remain lossless for SQL callers.
	// Keep UUID_SHORT's main-branch id stable. The physical serializers are
	// internal functions introduced by this change and therefore follow it.
	PHYSICAL_SERIAL        = 588
	PHYSICAL_SERIAL_FULL   = 589
	PHYSICAL_COLLATION_KEY = 590

	EXTRACTVALUE            = 581
	UPDATEXML               = 582
	TO_INTERVAL_MICROSECOND = 583
	// Technical-indicator window-function family (issue #29949): eleven
	// native SQL window kernels with per-partition sequential state, per
	// docs/design/technical_indicator_window_kernels.md section 5.1.
	// IDs follow the upstream convention (newest id one below
	// FUNCTION_END_NUMBER): 605..615 are the first free block above the
	// internal helpers MO_VIEW_DEFINITION(603)/MO_VIEW_CHECK_OPTION(604);
	// reusing those silently swaps their overloads and breaks the
	// information_schema views maintenance.
	SMA               = 605
	WMA               = 606
	TRIMA             = 607
	EMA               = 608
	WILDER            = 609
	KAMA              = 610
	DEMA              = 611
	TEMA              = 612
	T3                = 613
	MMAXDRAWDOWN      = 614
	CUMPOSITIVESTREAK = 615

	// FUNCTION_END_NUMBER is not a function, just a flag to record the max number of function.
	// TODO: every one should put the new function id in front of this one if you want to make a new function.
	UUID_SHORT = 587

	TANH  = 591
	COSH  = 592
	ASINH = 593
	ACOSH = 594
	ATANH = 595

	FORMAT_BYTES     = 596
	FORMAT_PICO_TIME = 597

	TO_CALENDAR_INTERVAL        = 598
	CHECK_ASYNC_DATALINK_SOURCE = 599
	INTERNAL_TABLE_COLLATION    = 600

	TIMESTAMPADD_SECOND_INTERVAL = 601

	// Internal LOAD IGNORE predicate; gated by cluster protocol 125.
	LOAD_FK_IGNORE_CHECK = 602

	// 616/617/618 hold the local sliding-window ranks (MRANK/CUMRANK/TMRANK)
	// renumbered above main's 605..615 indicator block.

	// SQL exact weighted percentile aggregate quantileExactWeighted; remote
	// dispatch is gated by cluster protocol 131. Re-issued 616 -> 619 when
	// main's #31020 claimed 616..618 first; every reference is by name, so
	// renumbering is safe.
	QUANTILE_EXACT_WEIGHTED = 619

	// Unsigned DECIMAL domain admission (issue #30940/#30941). Plan-composed
	// identity step evaluated on the raw source value before the assignment
	// cast quantizes to the target scale. The mode-resolved entry answers
	// sql_mode at execution time (volatile, like cast_assign); the strict
	// entry is built only by authoring-time DEFAULT validation; the ignore
	// entry is chosen at build time for INSERT/UPDATE IGNORE. All are internal
	// plan functions, never user-callable.
	UNSIGNED_DECIMAL_ADMISSION        = 620
	UNSIGNED_DECIMAL_ADMISSION_STRICT = 621
	UNSIGNED_DECIMAL_ADMISSION_IGNORE = 622

	// Retained index prefix length of one index part, read from
	// mo_catalog.mo_indexes.algo_params and reported by information_schema
	// STATISTICS SUB_PART and SHOW INDEX Sub_part. Upstream #31739 allocated
	// 620..622 first; the id is internal plan wiring only and every reference
	// is by name, so this entry renumbers to 623 (design D13-5).
	MO_INDEX_SUB_PART = 623

	// VECTOR_MATMUL is the batch dot-product top-k aggregate over vecf8/vecf4 columns.
	VECTOR_MATMUL = 629

	// VECBLOCK_JSON returns the exact text of a vecf8/vecf4 value: its blocks as stored.
	VECBLOCK_JSON = 630

	// VECBLOCK_BINARY returns the stored cell of a vecf8/vecf4 value as a BLOB.
	VECBLOCK_BINARY = 631

	// Exponentially weighted window statistics (issue #29945). Renumbered
	// from 605..609 when main's #31017/#31020/#31000/#31739 claimed 605..623;
	// every reference is by name, so renumbering is safe.
	EWM_MEAN = 624
	EWM_VAR  = 625
	EWM_STD  = 626
	EWM_COV  = 627
	EWM_CORR = 628

	// UNZIP_FILE returns the decompressed bytes of the first file of a zip archive.
	UNZIP_FILE           = 632
	MO_IS_PHYSICAL_INDEX = 633

	// Internal temporal candidate helpers.
	TEMPORAL_DATETIME_BOUND  = 634
	TEMPORAL_TIMESTAMP_BOUND = 635

	MO_ASSERT_SNAPSHOT_AFTER = 636

	// 4.2-dev uses 637–641 for FIRST_ROW, IVF_EXACT_PK_IN, COMPRESS_V2,
	// UNCOMPRESS_V2 and IVF_F32_L2_SCORE.

	// Version-specific UUID generators. Plain uuid() also has the uuid_v7 alias.
	UUID_V1 = 642
	UUID_V4 = 643
	UUID_V6 = 644
	// PostgreSQL-style UUID inspection functions.
	UUID_EXTRACT_VERSION   = 645
	UUID_EXTRACT_TIMESTAMP = 646

	// SQL ordered-set aggregate functions.
	PERCENTILE_CONT = 647
	PERCENTILE_DISC = 648

	FK_IGNORE_CHECK = 649

	// Slot 650 stays unassigned after the IVF runtime revert.
	NOT_NULL_ASSERT = 651

	// Slot 652 stays unassigned after the AVG runtime revert.
	ENUM_GENERAL_CI_KEY     = 653
	ENUM_GENERAL_CI_COMPARE = 654
	// Shared with the corresponding 4.2-dev prefix_in correction.
	PREFIX_IN_ROW = 655

	// IDs 656..658 are allocated on 4.2-dev.
	MO_LOGTAIL_APPLIED_TIME = 659
	// STARLARK_UDF evaluates a CREATE FUNCTION ... LANGUAGE starlark call.
	STARLARK_UDF = 660
	// JQ_UDF evaluates a CREATE FUNCTION ... LANGUAGE jq call.
	JQ_UDF = 661
	// UDA runs a CREATE AGGREGATE aggregate; see UdaFunctionName.
	UDA = 662
	// NATIVE_UDF evaluates a CREATE FUNCTION ... LANGUAGE C or LIB call.
	NATIVE_UDF = 663
	// MO_ENUM_IGNORE_FILL returns a stored ENUM value, or the fill value
	// where it is NULL. Plan-internal: it has no SQL name, so it cannot be
	// called from SQL or shadow a user function; only the INSERT IGNORE fill
	// rewrite builds it, through EnumIgnoreFillOverloadID.
	MO_ENUM_IGNORE_FILL = 664

	STATEMENT_DIGEST_TEXT = 665
	STATEMENT_DIGEST      = 666

	// Match 4.2-dev JSON_SEARCH. IDs 667 and 668 are reserved there.
	JSON_SEARCH = 669

	// Keep FUNCTION_END_NUMBER one past the highest allocated function id.
	FUNCTION_END_NUMBER = 670
)

// functionIdRegister is what function we have registered already.
var functionIdRegister = map[string]int32{
	"_enum_display_to_index":        ENUM_DISPLAY_TO_INDEX,
	"_enum_general_ci_key":          ENUM_GENERAL_CI_KEY,
	"_enum_general_ci_compare":      ENUM_GENERAL_CI_COMPARE,
	"mo_assert_snapshot_after":      MO_ASSERT_SNAPSHOT_AFTER,
	"__mo_temporal_datetime_bound":  TEMPORAL_DATETIME_BOUND,
	"__mo_temporal_timestamp_bound": TEMPORAL_TIMESTAMP_BOUND,
	"timestampadd_second_interval":  TIMESTAMPADD_SECOND_INTERVAL,
	"_check_async_datalink_source":  CHECK_ASYNC_DATALINK_SOURCE,

	"format_bytes":            FORMAT_BYTES,
	"format_pico_time":        FORMAT_PICO_TIME,
	"to_interval_microsecond": TO_INTERVAL_MICROSECOND,
	"to_calendar_interval":    TO_CALENDAR_INTERVAL,
	"extractvalue":            EXTRACTVALUE,
	"updatexml":               UPDATEXML,
	// operators
	"=":           EQUAL,
	"<=>":         NULL_SAFE_EQUAL,
	">":           GREAT_THAN,
	">=":          GREAT_EQUAL,
	"<":           LESS_THAN,
	"<=":          LESS_EQUAL,
	"<>":          NOT_EQUAL,
	"!=":          NOT_EQUAL,
	"not":         NOT,
	"and":         AND,
	"or":          OR,
	"xor":         XOR,
	"like":        LIKE,
	"between":     BETWEEN,
	"in":          IN,
	"not_in":      NOT_IN,
	"in_range":    IN_RANGE,
	"+":           PLUS,
	"-":           MINUS,
	"*":           MULTI,
	"/":           DIV,
	"div":         INTEGER_DIV,
	"%":           MOD,
	"mod":         MOD,
	"unary_plus":  UNARY_PLUS,
	"unary_minus": UNARY_MINUS,
	"unary_tilde": UNARY_TILDE,
	"unary_mark":  NOT,
	"case":        CASE,
	"coalesce":    COALESCE,
	"cast":        CAST,
	"cast_strict": CAST_STRICT,
	"cast_assign": CAST_ASSIGN,
	"cast_ignore": CAST_IGNORE,

	"unsigned_decimal_admission":        UNSIGNED_DECIMAL_ADMISSION,
	"unsigned_decimal_admission_strict": UNSIGNED_DECIMAL_ADMISSION_STRICT,
	"unsigned_decimal_admission_ignore": UNSIGNED_DECIMAL_ADMISSION_IGNORE,
	"bit_cast":                          BIT_CAST,
	"is":                                IS,
	"is_not":                            ISNOT,
	"isnot":                             ISNOT,
	"is_null":                           ISNULL,
	"isnull":                            ISNULL,
	"ifnull":                            ISNULL,
	"ilike":                             ILIKE,
	"is_not_null":                       ISNOTNULL,
	"isnotnull":                         ISNOTNULL,
	"isunknown":                         ISNULL,
	"isnotunknown":                      ISNOTNULL,
	"istrue":                            ISTRUE,
	"isnottrue":                         ISNOTTRUE,
	"isfalse":                           ISFALSE,
	"isnotfalse":                        ISNOTFALSE,
	"&":                                 OP_BIT_AND,
	"|":                                 OP_BIT_OR,
	"^":                                 OP_BIT_XOR,
	"<<":                                OP_BIT_SHIFT_LEFT,
	">>":                                OP_BIT_SHIFT_RIGHT,
	"decode":                            DECODE,

	"prefix_eq":       PREFIX_EQ,
	"prefix_in":       PREFIX_IN,
	"prefix_in_row":   PREFIX_IN_ROW,
	"prefix_between":  PREFIX_BETWEEN,
	"prefix_in_range": PREFIX_IN_RANGE,
	// aggregate
	"max":                          MAX,
	"min":                          MIN,
	"sum":                          SUM,
	"group_concat":                 GROUP_CONCAT,
	"listagg":                      GROUP_CONCAT,
	"grouping":                     GROUPING,
	"avg":                          AVG,
	"avg_tw_cache":                 AVG_TW_CACHE,
	"avg_tw_result":                AVG_TW_RESULT,
	"count":                        COUNT,
	"starcount":                    STARCOUNT,
	"bit_or":                       BIT_OR,
	"bit_and":                      BIT_AND,
	"bit_xor":                      BIT_XOR,
	"bit_count":                    BIT_COUNT,
	"cluster_centers":              CLUSTER_CENTERS,
	"subvector":                    SUB_VECTOR,
	"std":                          STDDEV_POP,
	"stddev":                       STDDEV_POP,
	"stddev_pop":                   STDDEV_POP,
	"stddev_samp":                  STDDEV_SAMPLE,
	"variance":                     VAR_POP,
	"var_pop":                      VAR_POP,
	"var_samp":                     VAR_SAMPLE,
	"approx_count":                 APPROX_COUNT,
	"approx_count_distinct":        APPROX_COUNT_DISTINCT,
	"hll_add_agg":                  HLL_ADD_AGG,
	"hll_merge_agg":                HLL_MERGE_AGG,
	"any_value":                    ANY_VALUE,
	"median":                       MEDIAN,
	"approx_percentile":            APPROX_PERCENTILE,
	"ewmmean":                      EWM_MEAN,
	"ewmvar":                       EWM_VAR,
	"ewmstd":                       EWM_STD,
	"ewmcov":                       EWM_COV,
	"ewmcorr":                      EWM_CORR,
	"mo_is_legacy_temporary_table": MO_IS_LEGACY_TEMPORARY_TABLE,
	"mo_is_physical_index":         MO_IS_PHYSICAL_INDEX,
	"mo_view_definition":           MO_VIEW_DEFINITION,
	"mo_view_check_option":         MO_VIEW_CHECK_OPTION,
	"mrank":                        MRANK,
	"cumrank":                      CUMRANK,
	"tmrank":                       TMRANK,
	"max_by":                       MAX_BY,
	"max_by_non_null":              MAX_BY_NON_NULL,
	"percentile_cont":              PERCENTILE_CONT,
	"percentile_disc":              PERCENTILE_DISC,
	"quantileexactweighted":        QUANTILE_EXACT_WEIGHTED,
	// count window
	"rank":         RANK,
	"row_number":   ROW_NUMBER,
	"dense_rank":   DENSE_RANK,
	"ntile":        NTILE,
	"cume_dist":    CUME_DIST,
	"percent_rank": PERCENT_RANK,
	// value window functions
	"lag":         LAG,
	"lead":        LEAD,
	"first_value": FIRST_VALUE,
	"last_value":  LAST_VALUE,
	"nth_value":   NTH_VALUE,
	// builtin
	// whoever edit this, please follow the lexical order, or come up with a better ordering method
	// binary functions
	"endswith":    ENDSWITH,
	"findinset":   FINDINSET,
	"find_in_set": FINDINSET,
	"pow":         POW,
	"power":       POW,
	"startswith":  STARTSWITH,
	"to_date":     STR_TO_DATE,
	"to_interval": TO_INTERVAL,
	"str_to_date": STR_TO_DATE,
	"ts_to_time":  TS_TO_TIME,
	"date_format": DATE_FORMAT,
	// whoever edit this, please follow the lexical order, or come up with a better ordering method
	// variadic functions
	"ceil":              CEIL,
	"ceiling":           CEIL,
	"char":              CHAR,
	"concat_ws":         CONCAT_WS,
	"concat":            CONCAT,
	"current_timestamp": CURRENT_TIMESTAMP,
	"now":               CURRENT_TIMESTAMP,
	"localtime":         LOCALTIME,
	"localtimestamp":    LOCALTIME,
	"current_time":      CURRENT_TIME,
	"curtime":           CURRENT_TIME,
	"sysdate":           SYSDATE,
	"floor":             FLOOR,
	"lpad":              LPAD,
	"pi":                PI,
	"position":          POSITION,
	"quote":             QUOTE,
	"round":             ROUND,
	"rpad":              RPAD,
	"soundex":           SOUNDEX,
	"strcmp":            STRCMP,
	"substr":            SUBSTRING,
	"substring":         SUBSTRING,
	"mid":               SUBSTRING,
	"encode":            ENCODE,
	"utc_timestamp":     UTC_TIMESTAMP,
	"unix_timestamp":    UNIX_TIMESTAMP,
	"from_days":         FROM_DAYS,
	"from_unixtime":     FROM_UNIXTIME,
	"get_format":        GET_FORMAT,
	"interval":          INTERVAL,
	"left":              LEFT,
	"right":             RIGHT,
	// unary functions
	// whoever edit this, please follow the lexical order, or come up with a better ordering method
	"abs":                            ABS,
	"acos":                           ACOS,
	"aes_decrypt":                    AES_DECRYPT,
	"aes_encrypt":                    AES_ENCRYPT,
	"addtime":                        ADDTIME,
	"compress":                       COMPRESS,
	"uncompress":                     UNCOMPRESS,
	"uncompressed_length":            UNCOMPRESSED_LENGTH,
	"random_bytes":                   RANDOM_BYTES,
	"validate_password_strength":     VALIDATE_PASSWORD_STRENGTH,
	"inet6_aton":                     INET6_ATON,
	"inet6_ntoa":                     INET6_NTOA,
	"inet_aton":                      INET_ATON,
	"inet_ntoa":                      INET_NTOA,
	"is_ipv4":                        IS_IPV4,
	"is_ipv6":                        IS_IPV6,
	"is_ipv4_compat":                 IS_IPV4_COMPAT,
	"is_ipv4_mapped":                 IS_IPV4_MAPPED,
	"asin":                           ASIN,
	"assert":                         ASSERT,
	"_check_constraint_assert":       CHECK_CONSTRAINT_ASSERT,
	"_not_null_assert":               NOT_NULL_ASSERT,
	"_load_fk_ignore_check":          LOAD_FK_IGNORE_CHECK,
	"_fk_ignore_check":               FK_IGNORE_CHECK,
	"bit_length":                     BIT_LENGTH,
	"date":                           DATE,
	"time":                           TIME,
	"time_format":                    TIME_FORMAT,
	"timestampadd":                   TIMESTAMPADD,
	"hour":                           HOUR,
	"microsecond":                    MICROSECOND,
	"minute":                         MINUTE,
	"quarter":                        QUARTER,
	"second":                         SECOND,
	"sqrt":                           SQRT,
	"to_seconds":                     TO_SECONDS,
	"day":                            DAY,
	"to_days":                        TO_DAYS,
	"dayofweek":                      DAYOFWEEK,
	"dayname":                        DAYNAME,
	"dayofmonth":                     DAYOFMONTH,
	"monthname":                      MONTHNAME,
	"dayofyear":                      DAYOFYEAR,
	"exp":                            EXP,
	"empty":                          EMPTY,
	"length":                         LENGTH,
	"octet_length":                   LENGTH,
	"lengthutf8":                     LENGTH_UTF8,
	"char_length":                    LENGTH_UTF8,
	"character_length":               LENGTH_UTF8,
	"ln":                             LN,
	"log":                            LOG,
	"log2":                           LOG2,
	"log10":                          LOG10,
	"ltrim":                          LTRIM,
	"month":                          MONTH,
	"not_in_rows":                    NOT_IN_ROWS,
	"oct":                            OCT,
	"radians":                        RADIANS,
	"rand":                           RANDOM,
	"reverse":                        REVERSE,
	"rtrim":                          RTRIM,
	"sign":                           SIGN,
	"sin":                            SIN,
	"sinh":                           SINH,
	"tanh":                           TANH,
	"cosh":                           COSH,
	"asinh":                          ASINH,
	"acosh":                          ACOSH,
	"atanh":                          ATANH,
	"space":                          SPACE,
	"tan":                            TAN,
	"week":                           WEEK,
	"weekday":                        WEEKDAY,
	"year":                           YEAR,
	"extract":                        EXTRACT,
	"if":                             IFF,
	"iff":                            IFF,
	"isempty":                        ISEMPTY,
	"date_add":                       DATE_ADD,
	"date_sub":                       DATE_SUB,
	"degrees":                        DEGREES,
	"atan":                           ATAN,
	"atan2":                          ATAN2,
	"cos":                            COS,
	"cot":                            COT,
	"crc32":                          CRC32,
	"timestamp":                      TIMESTAMP,
	"database":                       DATABASE,
	"schema":                         DATABASE,
	"user":                           USER,
	"system_user":                    USER,
	"session_user":                   USER,
	"current_user":                   USER,
	"connection_id":                  CONNECTION_ID,
	"charset":                        CHARSET,
	"convert":                        CONVERT,
	"convert_tz":                     CONVERT_TZ,
	"conv":                           CONV,
	"current_account_id":             CURRENT_ACCOUNT_ID,
	"current_account_name":           CURRENT_ACCOUNT_NAME,
	"current_role":                   CURRENT_ROLE,
	"current_role_id":                CURRENT_ROLE_ID,
	"current_role_name":              CURRENT_ROLE_NAME,
	"current_user_id":                CURRENT_USER_ID,
	"current_user_name":              CURRENT_USER_NAME,
	"found_rows":                     FOUND_ROWS,
	"greatest":                       GREATEST,
	"icu_version":                    ICULIBVERSION,
	"last_insert_id":                 LAST_INSERT_ID,
	"last_query_id":                  LAST_QUERY_ID,
	"last_uuid":                      LAST_QUERY_ID,
	"least":                          LEAST,
	"roles_graphml":                  ROLES_GRAPHML,
	"row_count":                      ROW_COUNT,
	"version":                        VERSION,
	"collation":                      COLLATION,
	"json_array":                     JSON_ARRAY,
	"json_extract":                   JSON_EXTRACT,
	"json_extract_string":            JSON_EXTRACT_STRING,
	"json_extract_float64":           JSON_EXTRACT_FLOAT64,
	"json_object":                    JSON_OBJECT,
	"json_arrayagg":                  JSON_ARRAYAGG,
	"array_agg":                      JSON_ARRAYAGG,
	"json_group_array":               JSON_ARRAYAGG,
	"json_objectagg":                 JSON_OBJECTAGG,
	"json_group_object":              JSON_OBJECTAGG,
	"json_quote":                     JSON_QUOTE,
	"json_unquote":                   JSON_UNQUOTE,
	"json_row":                       JSON_ROW,
	"json_set":                       JSON_SET,
	"json_insert":                    JSON_INSERT,
	"json_replace":                   JSON_REPLACE,
	"json_array_append":              JSON_ARRAY_APPEND,
	"json_array_insert":              JSON_ARRAY_INSERT,
	"json_remove":                    JSON_REMOVE,
	"hll_cardinality":                HLL_CARDINALITY,
	"json_type":                      JSON_TYPE,
	"json_valid":                     JSON_VALID,
	"json_length":                    JSON_LENGTH,
	"json_storage_size":              JSON_STORAGE_SIZE,
	"json_agg_to_double":             JSON_AGG_TO_DOUBLE,
	"json_storage_free":              JSON_STORAGE_FREE,
	"json_search":                    JSON_SEARCH,
	"json_depth":                     JSON_DEPTH,
	"vector_matmul":                  VECTOR_MATMUL,
	"json_contains":                  JSON_CONTAINS,
	"json_contains_path":             JSON_CONTAINS_PATH,
	"json_merge":                     JSON_MERGE_PRESERVE,
	"json_merge_patch":               JSON_MERGE_PATCH,
	"json_merge_preserve":            JSON_MERGE_PRESERVE,
	"json_overlaps":                  JSON_OVERLAPS,
	"member of":                      INTERNAL_JSON_MEMBER_OF,
	"json_member_of":                 INTERNAL_JSON_MEMBER_OF,
	"onnx_run":                       ONNX_RUN,
	"json_keys":                      JSON_KEYS,
	"json_pretty":                    JSON_PRETTY,
	"json_schema_valid":              JSON_SCHEMA_VALID,
	"json_schema_validation_report":  JSON_SCHEMA_VALID_REPORT,
	"json_value":                     JSON_VALUE,
	"jq":                             JQ,
	"try_jq":                         TRY_JQ,
	"moplugin":                       WASM,
	"try_moplugin":                   TRY_WASM,
	"enable_fault_injection":         ENABLE_FAULT_INJECTION,
	"disable_fault_injection":        DISABLE_FAULT_INJECTION,
	"mo_win_divisor":                 MO_WIN_DIVISOR,
	"add_fault_point":                ADD_FAULT_POINT,
	"remove_fault_point":             REMOVE_FAULT_POINT,
	"trigger_fault_point":            TRIGGER_FAULT_POINT,
	"mo_win_truncate":                MO_WIN_TRUNCATE,
	"uuid":                           UUID,
	"esql_tvf_connect":               ESQL_TVF_CONNECT,
	"esql_tvf_disconnect":            ESQL_TVF_DISCONNECT,
	"sql_tvf_connect":                SQL_TVF_CONNECT,
	"sql_tvf_disconnect":             SQL_TVF_DISCONNECT,
	"last_kafka_message_id":          LAST_KAFKA_MESSAGE_ID,
	"uuid_v7":                        UUID,
	"uuid_short":                     UUID_SHORT,
	"uuid_v1":                        UUID_V1,
	"uuid_v4":                        UUID_V4,
	"uuid_v6":                        UUID_V6,
	"uuid_extract_version":           UUID_EXTRACT_VERSION,
	"uuid_extract_timestamp":         UUID_EXTRACT_TIMESTAMP,
	"is_uuid":                        IS_UUID,
	"uuid_to_bin":                    UUID_TO_BIN,
	"bin_to_uuid":                    BIN_TO_UUID,
	"load_file":                      LOAD_FILE,
	"unzip_file":                     UNZIP_FILE,
	"load_text":                      LOAD_TEXT,
	"save_file":                      SAVE_FILE,
	"hex":                            HEX,
	"unhex":                          UNHEX,
	"md5":                            MD5,
	"to_base64":                      TO_BASE64,
	"from_base64":                    FROM_BASE64,
	"vecf32_from_base64":             VECF32_FROM_BASE64,
	"vecf64_from_base64":             VECF64_FROM_BASE64,
	"vecbf16_from_base64":            VECBF16_FROM_BASE64,
	"vecf16_from_base64":             VECF16_FROM_BASE64,
	"vecint8_from_base64":            VECINT8_FROM_BASE64,
	"vecuint8_from_base64":           VECUINT8_FROM_BASE64,
	"serial":                         SERIAL,
	"serial_full":                    SERIAL_FULL,
	"serial_extract":                 SERIAL_EXTRACT,
	"physical_serial":                PHYSICAL_SERIAL,
	"physical_serial_full":           PHYSICAL_SERIAL_FULL,
	"physical_collation_key":         PHYSICAL_COLLATION_KEY,
	"hash_value":                     HASH,
	"hash_partition":                 HASH_PARTITION,
	"mo_tuple_expr":                  MO_TUPLE_EXPR,
	"bin":                            BIN,
	"datediff":                       DATEDIFF,
	"timestampdiff":                  TIMESTAMPDIFF,
	"timediff":                       TIMEDIFF,
	"last_day":                       LAST_DAY,
	"makedate":                       MAKEDATE,
	"maketime":                       MAKETIME,
	"period_add":                     PERIOD_ADD,
	"period_diff":                    PERIOD_DIFF,
	"sec_to_time":                    SEC_TO_TIME,
	"subtime":                        SUBTIME,
	"time_to_sec":                    TIME_TO_SEC,
	"reg_match":                      REG_MATCH,
	"not_reg_match":                  NOT_REG_MATCH,
	"regexp_instr":                   REGEXP_INSTR,
	"regexp_like":                    REGEXP_LIKE,
	"regexp_replace":                 REGEXP_REPLACE,
	"regexp_substr":                  REGEXP_SUBSTR,
	"repeat":                         REPEAT,
	"mo_memory_usage":                MO_MEMORY_USAGE,
	"mo_enable_memory_usage_detail":  MO_ENABLE_MEMORY_USAGE_DETAIL,
	"mo_disable_memory_usage_detail": MO_DISABLE_MEMORY_USAGE_DETAIL,
	"mo_ctl":                         MO_CTL,
	"mo_logtail_applied_time":        MO_LOGTAIL_APPLIED_TIME,
	"mo_show_visible_bin":            MO_SHOW_VISIBLE_BIN,
	"mo_show_visible_bin_enum":       MO_SHOW_VISIBLE_BIN_ENUM,
	"mo_index_sub_part":              MO_INDEX_SUB_PART,
	"mo_show_col_unique":             MO_SHOW_COL_UNIQUE,
	"substring_index":                SUBSTRING_INDEX,
	"field":                          FIELD,
	"format":                         FORMAT,
	"sleep":                          SLEEP,
	"get_lock":                       GET_LOCK,
	"release_lock":                   RELEASE_LOCK,
	"is_free_lock":                   IS_FREE_LOCK,
	"is_used_lock":                   IS_USED_LOCK,
	"release_all_locks":              RELEASE_ALL_LOCKS,
	"split_part":                     SPLIT_PART,
	"insert":                         INSERT,
	"instr":                          INSTR,
	"ord":                            ORD,
	"locate":                         LOCATE,
	"curdate":                        CURRENT_DATE,
	"current_date":                   CURRENT_DATE,
	"utc_date":                       UTC_DATE,
	"utc_time":                       UTC_TIME,
	"weekofyear":                     WEEKOFYEAR,
	"yearweek":                       YEARWEEK,
	"elt":                            ELT,
	"export_set":                     EXPORT_SET,
	"make_set":                       MAKE_SET,
	"ascii":                          ASCII,
	"replace":                        REPLACE,
	"mo_table_rows":                  MO_TABLE_ROWS,
	"mo_table_size":                  MO_TABLE_SIZE,
	"mo_table_col_max":               MO_TABLE_COL_MAX,
	"mo_table_col_min":               MO_TABLE_COL_MIN,
	"truncate":                       TRUNCATE,
	"trim":                           TRIM,
	"sha2":                           SHA2,
	"mo_log_date":                    MO_LOG_DATE,
	"purge_log":                      PURGE_LOG,
	"mo_admin_name":                  MO_ADMIN_NAME,
	"mo_cu":                          MO_CU,
	"mo_cu_v1":                       MO_CU_V1,
	"mo_explain_phy":                 MO_EXPLAIN_PHY,
	"git_version":                    GIT_VERSION,
	"build_version":                  BUILD_VERSION,
	"name_const":                     NAME_CONST,
	"values":                         VALUES,
	"binary":                         BINARY,
	"internal_char_length":           INTERNAL_CHAR_LENGTH,
	"internal_char_size":             INTERNAL_CHAR_SIZE,
	"internal_numeric_precision":     INTERNAL_NUMERIC_PRECISION,
	"internal_numeric_scale":         INTERNAL_NUMERIC_SCALE,
	"internal_datetime_scale":        INTERNAL_DATETIME_SCALE,
	"internal_column_character_set":  INTERNAL_COLUMN_CHARACTER_SET,
	"internal_table_collation":       INTERNAL_TABLE_COLLATION,
	"internal_auto_increment":        INTERNAL_AUTO_INCREMENT,
	"nextval":                        NEXTVAL,
	"setval":                         SETVAL,
	"currval":                        CURRVAL,
	"lastval":                        LASTVAL,
	"cast_index_to_value":            CAST_INDEX_TO_VALUE,
	"cast_value_to_index":            CAST_VALUE_TO_INDEX,
	"cast_index_value_to_index":      CAST_INDEX_VALUE_TO_INDEX,
	"cast_index_to_set_value":        CAST_INDEX_TO_SET_VALUE,
	"cast_set_value_to_index":        CAST_SET_VALUE_TO_INDEX,
	"cast_set_index_value_to_index":  CAST_SET_INDEX_VALUE_TO_INDEX,
	"cast_geometry_to_subtype":       CAST_GEOMETRY_TO_SUBTYPE,
	"cast_json_to_array":             CAST_JSON_TO_ARRAY,
	"st_astext":                      ST_ASTEXT,
	"st_aswkt":                       ST_ASTEXT,
	"st_aswkb":                       ST_ASWKB,
	"st_asbinary":                    ST_ASWKB,
	"st_geomfromtext":                ST_GEOMFROMTEXT,
	"st_geometryfromtext":            ST_GEOMFROMTEXT,
	"st_geomfromwkb":                 ST_GEOMFROMWKB,
	"st_geomfrombinary":              ST_GEOMFROMWKB,
	"point":                          ST_POINT,
	"st_point":                       ST_POINT,
	"st_point32":                     ST_POINT32,
	"st_pointfromtext":               ST_POINTFROMTEXT,
	"st_linefromtext":                ST_LINEFROMTEXT,
	"st_linestringfromtext":          ST_LINEFROMTEXT,
	"st_polyfromtext":                ST_POLYFROMTEXT,
	"st_polygonfromtext":             ST_POLYFROMTEXT,
	"st_mpointfromtext":              ST_MPOINTFROMTEXT,
	"st_multipointfromtext":          ST_MPOINTFROMTEXT,
	"st_mlinefromtext":               ST_MLINEFROMTEXT,
	"st_multilinestringfromtext":     ST_MLINEFROMTEXT,
	"st_mpolyfromtext":               ST_MPOLYFROMTEXT,
	"st_multipolygonfromtext":        ST_MPOLYFROMTEXT,
	"st_geomcollfromtext":            ST_GEOMCOLLFROMTEXT,
	"st_geomcollfromtxt":             ST_GEOMCOLLFROMTEXT,
	"st_geometrycollectionfromtext":  ST_GEOMCOLLFROMTEXT,
	"st_geometryfromwkb":             ST_GEOMFROMWKB,
	"st_pointfromwkb":                ST_POINTFROMWKB,
	"st_linefromwkb":                 ST_LINEFROMWKB,
	"st_linestringfromwkb":           ST_LINEFROMWKB,
	"st_polyfromwkb":                 ST_POLYFROMWKB,
	"st_polygonfromwkb":              ST_POLYFROMWKB,
	"st_mpointfromwkb":               ST_MPOINTFROMWKB,
	"st_multipointfromwkb":           ST_MPOINTFROMWKB,
	"st_mlinefromwkb":                ST_MLINEFROMWKB,
	"st_multilinestringfromwkb":      ST_MLINEFROMWKB,
	"st_mpolyfromwkb":                ST_MPOLYFROMWKB,
	"st_multipolygonfromwkb":         ST_MPOLYFROMWKB,
	"st_geomcollfromwkb":             ST_GEOMCOLLFROMWKB,
	"st_geometrycollectionfromwkb":   ST_GEOMCOLLFROMWKB,
	"st_longitude":                   ST_LONGITUDE,
	"st_latitude":                    ST_LATITUDE,
	"st_swapxy":                      ST_SWAPXY,
	"st_validate":                    ST_VALIDATE,
	"st_makeenvelope":                ST_MAKEENVELOPE,
	"st_distance_sphere":             ST_DISTANCE_SPHERE,
	"st_geohash":                     ST_GEOHASH,
	"st_latfromgeohash":              ST_LATFROMGEOHASH,
	"st_longfromgeohash":             ST_LONGFROMGEOHASH,
	"st_pointfromgeohash":            ST_POINTFROMGEOHASH,
	"mbrcontains":                    MBRCONTAINS,
	"mbrcoveredby":                   MBRCOVEREDBY,
	"mbrcovers":                      MBRCOVERS,
	"mbrdisjoint":                    MBRDISJOINT,
	"mbrequals":                      MBREQUALS,
	"mbrintersects":                  MBRINTERSECTS,
	"mbroverlaps":                    MBROVERLAPS,
	"mbrtouches":                     MBRTOUCHES,
	"mbrwithin":                      MBRWITHIN,
	"st_asgeojson":                   ST_ASGEOJSON,
	"st_geomfromgeojson":             ST_GEOMFROMGEOJSON,
	"st_convexhull":                  ST_CONVEXHULL,
	"st_simplify":                    ST_SIMPLIFY,
	"st_collect":                     ST_COLLECT,
	"st_lineinterpolatepoint":        ST_LINEINTERPOLATEPOINT,
	"st_lineinterpolatepoints":       ST_LINEINTERPOLATEPOINTS,
	"st_pointatdistance":             ST_POINTATDISTANCE,
	"st_frechetdistance":             ST_FRECHETDISTANCE,
	"st_hausdorffdistance":           ST_HAUSDORFFDISTANCE,
	"st_union":                       ST_UNION,
	"st_intersection":                ST_INTERSECTION,
	"st_difference":                  ST_DIFFERENCE,
	"st_symdifference":               ST_SYMDIFFERENCE,
	"st_buffer":                      ST_BUFFER,
	"s2_cellid":                      S2_CELLID,
	"s2_cellid_level":                S2_CELLID_LEVEL,
	"s2_cellid_center":               S2_CELLID_CENTER,
	"s2_cellid_area":                 S2_CELLID_AREA,
	"s2_cellid_parent":               S2_CELLID_PARENT,
	"s2_cellid_edgeneighbours":       S2_CELLID_EDGENEIGHBORS,
	"s2_cellid_edgeneighbors":        S2_CELLID_EDGENEIGHBORS,
	"s2_cellid_allneighbours":        S2_CELLID_ALLNEIGHBORS,
	"s2_cellid_allneighbors":         S2_CELLID_ALLNEIGHBORS,
	"s2_cellid_areneighbours":        S2_CELLID_ARENEIGHBORS,
	"s2_cellid_areneighbors":         S2_CELLID_ARENEIGHBORS,
	"h3_h3index":                     H3_H3INDEX,
	"h3_h3index_resolution":          H3_H3INDEX_RESOLUTION,
	"h3_h3index_center":              H3_H3INDEX_CENTER,
	"h3_h3index_boundary":            H3_H3INDEX_BOUNDARY,
	"h3_h3index_parent":              H3_H3INDEX_PARENT,
	"h3_h3index_neighbours":          H3_H3INDEX_NEIGHBORS,
	"h3_h3index_neighbors":           H3_H3INDEX_NEIGHBORS,
	"h3_h3index_areneighbours":       H3_H3INDEX_ARENEIGHBORS,
	"h3_h3index_areneighbors":        H3_H3INDEX_ARENEIGHBORS,
	"st_geometrytype":                ST_GEOMETRYTYPE,
	"st_x":                           ST_X,
	"st_y":                           ST_Y,
	"st_numgeometries":               ST_NUMGEOMETRIES,
	"st_geometryn":                   ST_GEOMETRYN,
	"st_isempty":                     ST_ISEMPTY,
	"st_distance":                    ST_DISTANCE,
	"st_srid":                        ST_SRID,
	"st_length":                      ST_LENGTH,
	"st_area":                        ST_AREA,
	"st_contains":                    ST_CONTAINS,
	"st_within":                      ST_WITHIN,
	"st_intersects":                  ST_INTERSECTS,
	"st_disjoint":                    ST_DISJOINT,
	"st_touches":                     ST_TOUCHES,
	"st_crosses":                     ST_CROSSES,
	"st_overlaps":                    ST_OVERLAPS,
	"st_equals":                      ST_EQUALS,
	"st_covers":                      ST_COVERS,
	"st_coveredby":                   ST_COVEREDBY,
	"st_startpoint":                  ST_STARTPOINT,
	"st_endpoint":                    ST_ENDPOINT,
	"st_pointn":                      ST_POINTN,
	"st_exteriorring":                ST_EXTERIORRING,
	"st_numinteriorrings":            ST_NUMINTERIORRINGS,
	"st_numinteriorring":             ST_NUMINTERIORRINGS,
	"st_interiorringn":               ST_INTERIORRINGN,
	"st_numpoints":                   ST_NUMPOINTS,
	"st_isclosed":                    ST_ISCLOSED,
	"st_iscollection":                ST_ISCOLLECTION,
	"st_dimension":                   ST_DIMENSION,
	"st_issimple":                    ST_ISSIMPLE,
	"st_isring":                      ST_ISRING,
	"st_envelope":                    ST_ENVELOPE,
	"st_centroid":                    ST_CENTROID,
	"st_boundary":                    ST_BOUNDARY,
	"st_isvalid":                     ST_ISVALID,
	"st_pointonsurface":              ST_POINTONSURFACE,
	"cast_nano_to_timestamp":         CAST_NANO_TO_TIMESTAMP,
	"cast_range_value_unit":          CAST_RANGE_VALUE_UNIT,
	"to_upper":                       UPPER,
	"upper":                          UPPER,
	"ucase":                          UPPER,
	"to_lower":                       LOWER,
	"lower":                          LOWER,
	"lcase":                          LOWER,
	"sha1":                           SHA1,
	"sha":                            SHA1,

	"summation":         SUMMATION,
	"l1_norm":           L1_NORM,
	"l2_norm":           L2_NORM,
	"inner_product":     INNER_PRODUCT,
	"cosine_similarity": COSINE_SIMILARITY,
	"vector_dims":       VECTOR_DIMS,
	"normalize_l2":      NORMALIZE_L2,
	"vecblock_json":     VECBLOCK_JSON,
	"vecblock_binary":   VECBLOCK_BINARY,
	"l1_distance":       L1_DISTANCE,
	"l2_distance":       L2_DISTANCE,
	"l2_distance_xc":    L2_DISTANCE_XC,
	"l2_distance_sq":    L2_DISTANCE_SQ,
	"l2_distance_sq_xc": L2_DISTANCE_SQ_XC,
	"cosine_distance":   COSINE_DISTANCE,

	"python_user_defined_function": PYTHON_UDF,

	"mo_feature_registry_upsert": MO_FEATURE_REGISTRY_UPSERT,
	"mo_feature_limit_upsert":    MO_FEATURE_LIMIT_UPSERT,

	"mo_cpu":      MO_CPU,
	"mo_memory":   MO_MEMORY,
	"mo_cpu_dump": MO_CPU_DUMP,
	// bitmap function
	"bitmap_bit_position":  BITMAP_BIT_POSITION,
	"bitmap_bucket_number": BITMAP_BUCKET_NUMBER,
	"bitmap_count":         BITMAP_COUNT,
	"bitmap_construct_agg": BITMAP_CONSTRUCT_AGG,
	"bitmap_or_agg":        BITMAP_OR_AGG,

	// match function
	"fulltext_match":       FULLTEXT_MATCH,
	"fulltext_match_score": FULLTEXT_MATCH_SCORE,

	// starlark function
	"starlark":     STARLARK,
	"try_starlark": TRY_STARLARK,
	// Bound only from a Starlark function call; see StarlarkUdfFunctionName.
	StarlarkUdfFunctionName: STARLARK_UDF,
	// Bound only from a jq function call; see JqUdfFunctionName.
	JqUdfFunctionName: JQ_UDF,
	// Bound only from a C or LIB function call; see NativeUdfFunctionName.
	NativeUdfFunctionName: NATIVE_UDF,
	// Bound only from a user-defined aggregate call; see UdaFunctionName.
	UdaFunctionName: UDA,

	// llm function
	"llm_chat":      LLM_CHAT,
	"llm_embedding": LLM_EMBEDDING,

	// fault inject function
	"fault_inject": FAULT_INJECT,

	// date_trunc function
	"date_trunc": DATE_TRUNC,

	// technical-indicator window functions (issue #29949)
	"sma":                   SMA,
	"wma":                   WMA,
	"trima":                 TRIMA,
	"ema":                   EMA,
	"wilder":                WILDER,
	"kama":                  KAMA,
	"dema":                  DEMA,
	"tema":                  TEMA,
	"t3":                    T3,
	"mmaxdrawdown":          MMAXDRAWDOWN,
	"cumpositivestreak":     CUMPOSITIVESTREAK,
	"statement_digest_text": STATEMENT_DIGEST_TEXT,
	"statement_digest":      STATEMENT_DIGEST,
}
