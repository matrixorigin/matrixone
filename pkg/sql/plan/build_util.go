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

package plan

import (
	"context"
	"fmt"
	"math"
	"reflect"
	"slices"
	"sort"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	lockpb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// func appendQueryNode(query *Query, node *Node) int32 {
// 	nodeID := int32(len(query.Nodes))
// 	node.NodeId = nodeID
// 	query.Nodes = append(query.Nodes, node)

// 	return nodeID
// }

// applyLockTableFallback upgrades cardinality-known lock targets before their
// first row lock is acquired. Shared targets need this planner fallback because
// converting already-shared rows is not always possible without changing
// Shared compatibility. Exclusive targets normally coarsen on the owner side;
// the only planner exception is an admitted unrestricted single-target UPDATE:
// its target universe is the whole table, every written keyspace has a total
// range, and no earlier lock target would have its order reversed. Bounded
// predicates retain row/range locks even when their estimate is large.
func applyLockTableFallback(builder *QueryBuilder) {
	proc := builder.compCtx.GetProcess()
	if proc == nil || proc.Base.LockService == nil {
		return
	}
	maxRows := float64(proc.Base.LockService.GetConfig().MaxLockRowCount)
	if maxRows <= 0 {
		return
	}
	fullUpdateRows := estimateFullTableUpdateRows(builder)

	for _, node := range builder.qry.Nodes {
		if node.NodeType != plan.Node_LOCK_OP ||
			node.Stats == nil {
			continue
		}
		for _, target := range node.LockTargets {
			// Nonblocking reads require exact row targets. Physical admission owns
			// their resource limits; estimates must not select coarse locks.
			if target.NoWait || target.SkipLocked {
				continue
			}
			_, fullUpdateTarget := builder.fullTableUpdateLockTargets[target]
			estimatedRows := node.Stats.Outcnt
			if fullUpdateTarget && fullUpdateRows > estimatedRows {
				estimatedRows = fullUpdateRows
			}
			if estimatedRows <= maxRows {
				continue
			}
			if target.Mode == lockpb.LockMode_Shared {
				target.LockTable = true
				continue
			}
			if fullUpdateTarget {
				target.LockTable = true
			}
		}
	}
}

// estimateFullTableUpdateRows returns the unfiltered cardinality of the target
// scan for an UPDATE already proven to cover its complete keyspace. Join and
// projection estimates can undercount the final LOCK_OP, especially with stale
// hidden-index statistics. TableCnt is safe only under that semantic proof: a
// bounded UPDATE must never acquire a table lock just because its source table
// is large.
func estimateFullTableUpdateRows(builder *QueryBuilder) float64 {
	if !builder.hasFullTableUpdateSourceTableID {
		return 0
	}

	var rows float64
	for _, node := range builder.qry.Nodes {
		if node.NodeType != plan.Node_TABLE_SCAN ||
			node.TableDef == nil ||
			node.TableDef.TblId != builder.fullTableUpdateSourceTableID ||
			node.Stats == nil {
			continue
		}
		candidate := node.Stats.TableCnt
		if candidate <= 0 || math.IsNaN(candidate) || math.IsInf(candidate, 0) {
			continue
		}
		if candidate > rows {
			rows = candidate
		}
	}
	return rows
}

// GetFunctionArgTypeStrFromAst function arg type do not have scale and width, it depends on the data that it process
func GetFunctionArgTypeStrFromAst(arg tree.FunctionArg) (string, error) {
	argDecl := arg.(*tree.FunctionArgDecl)
	return GetFunctionTypeStrFromAst(argDecl.Type)
}

// GetFunctionTypeFromAst retains the full type attributes needed by external
// routine ABIs. GetFunctionTypeStrFromAst intentionally returns only the
// logical catalog name for legacy UDF overload identity.
func GetFunctionTypeFromAst(typRef tree.ResolvableTypeReference) (types.Type, error) {
	typ, err := getTypeFromAst(moerr.Context(), typRef)
	if err != nil {
		return types.Type{}, err
	}
	// The external routine descriptor has no numeric-attribute channel. Reject
	// attributed DECIMAL declarations before narrowing to types.Type, whose
	// native layout deliberately does not carry these plan-side flags.
	if typ.NumericAttributes != 0 {
		return types.Type{}, moerr.NewNotSupportedNoCtx("Python UDF does not support attributed DECIMAL declarations")
	}
	if isEnumPlanType(&typ) {
		return types.TypeFromPlan(typ)
	}
	return types.NewWithCharset(types.T(typ.Id), typ.Width, typ.Scale, uint8(typ.Charset)), nil
}

func GetFunctionTypeStrFromAst(typRef tree.ResolvableTypeReference) (string, error) {
	typ, err := getTypeFromAst(moerr.Context(), typRef)
	if err != nil {
		return "", err
	}
	ret := strings.ToLower(types.T(typ.Id).String())
	// do not display precision, because the choice of decimal64 or decimal128 is not exposed to user
	if strings.HasPrefix(ret, "decimal") {
		return "decimal", nil
	}
	return ret, nil
}

func getTypeFromAst(ctx context.Context, typ tree.ResolvableTypeReference) (plan.Type, error) {
	ret, err := getTypeFromAstWithoutCharset(ctx, typ)
	if err != nil {
		return plan.Type{}, err
	}
	if astType, ok := typ.(*tree.T); ok && astType.InternalType.CastCharsetSpecified {
		name := astType.InternalType.CastCharsetName
		identity, ok := collation.ResolveCharset(name)
		if !ok || (identity != collation.BinaryIdentity && identity != collation.UTF8MB4GeneralCIIdentity) {
			return plan.Type{}, moerr.NewInvalidInputf(ctx, "unsupported character set '%s' for CHAR cast", name)
		}
		// This is an expression target, not a DDL column declaration. In
		// particular, CHAR(N) CHARACTER SET binary must stay variable length;
		// mapping it through the DDL CHAR->BINARY helper would pad short values.
		if identity == collation.BinaryIdentity {
			ret.Id = int32(types.T_varbinary)
			ret.Charset = uint32(types.CharsetBinary)
		} else {
			// utf8 and utf8mb3 retain MatrixOne's existing utf8mb4 alias.
			applyTextCharsetToPlanType(&ret, uint32(identity))
		}
		return ret, nil
	}
	// AST-authored types are new metadata. Assign their explicit charset here so
	// CharsetLegacy remains reserved for types decoded from pre-collation catalogs.
	if ret.Id != int32(types.T_enum) {
		ret.Charset = uint32(types.CharsetType(types.T(ret.Id)))
	}
	return ret, nil
}

// getColumnTypeFromAst resolves the type that stores a DDL column
// declaration: the declared type, or the RuneX type columnStorageType picks
// for it.
func getColumnTypeFromAst(
	ctx context.Context,
	column *tree.ColumnTableDef,
	tableCharset uint32,
	replay *persistedDDLReplay,
) (plan.Type, error) {
	typ, err := getDeclaredColumnTypeFromAst(ctx, column, tableCharset, replay)
	if err != nil {
		return plan.Type{}, err
	}
	return columnStorageType(ctx, column, typ, replay), nil
}

// getDeclaredColumnTypeFromAst resolves a DDL declaration before applying its
// charset's byte budget. Expression and CAST types deliberately keep their
// wider domain.
func getDeclaredColumnTypeFromAst(
	ctx context.Context,
	column *tree.ColumnTableDef,
	tableCharset uint32,
	replay *persistedDDLReplay,
) (plan.Type, error) {
	astType, isVarchar := column.Type.(*tree.T)
	isVarchar = isVarchar && strings.EqualFold(astType.InternalType.FamilyString, "varchar")
	internal := defines.IsInternalExecutor(ctx)
	parseType := column.Type
	if isVarchar && !internal && astType.InternalType.DisplayWith > types.MaxVarcharLen {
		// Resolve all other type properties through the common parser, but leave
		// DDL VARCHAR capacity errors to the final charset-aware admission rule.
		// Copy the AST so CAST/expression consumers and reconstruction are untouched.
		bounded := *astType
		bounded.InternalType.DisplayWith = types.MaxVarcharLen
		parseType = &bounded
	}
	typ, err := getTypeFromAst(ctx, parseType)
	if err != nil {
		if !internal && astType != nil && moerr.IsMoErrCode(err, moerr.ErrOutOfRange) {
			family := strings.ToLower(astType.InternalType.FamilyString)
			if (family == "char" || family == "binary") && astType.InternalType.DisplayWith > types.MaxCharLen {
				return plan.Type{}, moerr.NewTooBigFieldLength(ctx, column.Name.ColNameOrigin(), types.MaxCharLen)
			}
		}
		return plan.Type{}, err
	}
	// Reconstructed DDL already has a target schema. When its domain matches,
	// reuse that column's identity rather than re-inheriting a table default.
	var replayedEnum *ColDef
	if replay != nil && replay.target != nil && typ.Id == int32(types.T_enum) {
		candidate := FindColumn(replay.target.Cols, column.Name.ColName())
		if candidate != nil && candidate.Typ.Id == typ.Id && candidate.Typ.Charset == typ.Charset &&
			candidate.Typ.Enumvalues == typ.Enumvalues {
			replayedEnum = candidate
			tableCharset = candidate.Typ.EnumCollation
		}
	}
	if isVarchar && astType.InternalType.DisplayWith > types.MaxVarcharLen {
		typ.Width = astType.InternalType.DisplayWith
	}
	if err = applyDefaultAndColumnAttributesToType(ctx, &typ, tableCharset, column.Attributes); err != nil {
		return plan.Type{}, err
	}
	if replayedEnum != nil {
		typ.EnumCollation = replayedEnum.Typ.EnumCollation
	}
	if internal {
		// Trusted internal DDL includes bootstrap and versioned catalog upgrades.
		// Preserve those schemas and their historical omitted-length defaults.
		return typ, nil
	}
	maxWidth := int32(types.MaxVarcharLen)
	switch types.T(typ.Id) {
	case types.T_varchar:
		charset := typ.Charset
		if charset == uint32(types.CharsetLegacy) {
			// Legacy catalogs lack a charset identity, but text is still UTF-8.
			charset = uint32(types.CharsetUTF8)
		}
		definition, err := collation.EffectiveDefinition(charset, typ.CollationVersion)
		if err != nil {
			return plan.Type{}, err
		}
		maxWidth /= definition.Charset.MaxBytes()
	case types.T_varbinary:
		if !isVarchar {
			return typ, nil
		}
	default:
		return typ, nil
	}
	if astType, ok := column.Type.(*tree.T); ok && astType.InternalType.DisplayWith == -1 {
		// Preserve MO's omitted-length syntax without publishing an oversized
		// default column. This must happen after binary charset conversion.
		typ.Width = maxWidth
	}
	if typ.Width > maxWidth {
		if replay != nil && typ.Width <= types.MaxVarcharLen {
			if preserved := replay.columns[strings.ToLower(column.Name.ColName())]; preserved != nil {
				old := preserved.columnType
				// Internal LIKE/COPY reconstruction may retain a pre-existing
				// oversized column, never a new or changed declaration. LIKE
				// renders legacy bytewise text as explicit utf8mb4_bin.
				if old.Id == typ.Id && old.Width == typ.Width &&
					old.CollationVersion == typ.CollationVersion &&
					(old.Charset == typ.Charset || old.Charset == uint32(types.CharsetLegacy) &&
						typ.Charset == uint32(types.CharsetUTF8MB4Bin)) {
					return typ, nil
				}
			}
		}
		return plan.Type{}, moerr.NewTooBigFieldLength(ctx, column.Name.ColNameOrigin(), maxWidth)
	}
	return typ, nil
}

func getTypeFromAstWithoutCharset(ctx context.Context, typ tree.ResolvableTypeReference) (plan.Type, error) {
	if n, ok := typ.(*tree.T); ok {
		switch defines.MysqlType(n.InternalType.Oid) {
		case defines.MYSQL_TYPE_BIT:
			return plan.Type{Id: int32(types.T_bit), Width: n.InternalType.DisplayWith, Scale: -1}, nil
		case defines.MYSQL_TYPE_TINY:
			if n.InternalType.Unsigned {
				return plan.Type{Id: int32(types.T_uint8), Width: n.InternalType.Width, Scale: -1}, nil
			}
			return plan.Type{Id: int32(types.T_int8), Width: n.InternalType.Width, Scale: -1}, nil
		case defines.MYSQL_TYPE_SHORT:
			if n.InternalType.Unsigned {
				return plan.Type{Id: int32(types.T_uint16), Width: n.InternalType.Width, Scale: -1}, nil
			}
			return plan.Type{Id: int32(types.T_int16), Width: n.InternalType.Width, Scale: -1}, nil
		case defines.MYSQL_TYPE_INT24:
			if n.InternalType.Unsigned || n.InternalType.Zerofill {
				return plan.Type{Id: int32(types.T_uint32), Width: n.InternalType.Width, Scale: -1}, nil
			}
			return plan.Type{Id: int32(types.T_int32), Width: n.InternalType.Width, Scale: -1}, nil
		case defines.MYSQL_TYPE_LONG:
			if n.InternalType.Unsigned {
				return plan.Type{Id: int32(types.T_uint32), Width: n.InternalType.Width, Scale: -1}, nil
			}
			return plan.Type{Id: int32(types.T_int32), Width: n.InternalType.Width, Scale: -1}, nil
		case defines.MYSQL_TYPE_LONGLONG:
			if n.InternalType.Unsigned {
				return plan.Type{Id: int32(types.T_uint64), Width: n.InternalType.Width, Scale: -1}, nil
			}
			return plan.Type{Id: int32(types.T_int64), Width: n.InternalType.Width, Scale: -1}, nil
		case defines.MYSQL_TYPE_FLOAT:
			// The scalar low-precision float types (#20567) reuse MYSQL_TYPE_FLOAT on the wire and
			// are disambiguated by FamilyString; they carry no width/scale.
			switch strings.ToLower(n.InternalType.FamilyString) {
			case "bf16":
				return plan.Type{Id: int32(types.T_bf16), Width: 0, Scale: -1}, nil
			case "float16":
				return plan.Type{Id: int32(types.T_float16), Width: 0, Scale: -1}, nil
			case "float8":
				return plan.Type{Id: int32(types.T_float8), Width: 0, Scale: -1}, nil
			case "float4":
				return plan.Type{Id: int32(types.T_float4), Width: 0, Scale: -1}, nil
			}
			return plan.Type{Id: int32(types.T_float32), Width: n.InternalType.DisplayWith, Scale: n.InternalType.Scale}, nil
		case defines.MYSQL_TYPE_DOUBLE:
			return plan.Type{Id: int32(types.T_float64), Width: n.InternalType.DisplayWith, Scale: n.InternalType.Scale}, nil
		case defines.MYSQL_TYPE_STRING:
			width := n.InternalType.DisplayWith
			// for char type,if we didn't specify the length,
			// the default width should be 1, and for varchar,it's
			// the defaultMaxLength
			fstr := strings.ToLower(n.InternalType.FamilyString)
			if width == -1 {
				// create table t1(a char) -> DisplayWith = -1；but get width=1 in MySQL and PgSQL
				if fstr == "char" {
					width = 1
				} else {
					width = types.MaxVarcharLen
				}
			}
			if fstr == "char" && width > types.MaxCharLen {
				return plan.Type{}, moerr.NewOutOfRangef(ctx, "char", " typeLen is over the MaxCharLen: %v", types.MaxCharLen)
			} else if fstr == "varchar" && width > types.MaxVarcharLen {
				return plan.Type{}, moerr.NewOutOfRangef(ctx, "varchar", " typeLen is over the MaxVarcharLen: %v", types.MaxVarcharLen)
			}
			if fstr == "char" { // type char
				return plan.Type{Id: int32(types.T_char), Width: width}, nil
			}
			return plan.Type{Id: int32(types.T_varchar), Width: width}, nil
		case defines.MYSQL_TYPE_VAR_STRING, defines.MYSQL_TYPE_VARCHAR:
			width := n.InternalType.DisplayWith
			// for char type,if we didn't specify the length,
			// the default width should be 1, and for varchar,it's
			// the defaultMaxLength
			// Should always specify length to varbinary.
			fstr := strings.ToLower(n.InternalType.FamilyString)
			// Check explicit casting.
			if fstr == "binary" && n.InternalType.Scale == -1 {
				r := plan.Type{Id: int32(types.T_binary), Width: width}
				r.Scale = -1
				return r, nil
			}
			if width == -1 {
				// create table t1(a char) -> DisplayWith = -1；but get width=1 in MySQL and PgSQL
				if fstr == "char" || fstr == "binary" {
					width = 1
				} else if _, isVec := types.ArrayTypeBySQLName(fstr); isVec {
					width = types.MaxArrayDimension
				} else {
					width = types.MaxVarcharLen
				}
			}

			if (fstr == "char" || fstr == "binary") && width > types.MaxCharLen {
				return plan.Type{}, moerr.NewOutOfRangef(ctx, fstr, " typeLen is over the MaxCharLen: %v", types.MaxCharLen)
			} else if (fstr == "varchar" || fstr == "varbinary") && width > types.MaxVarcharLen {
				return plan.Type{}, moerr.NewOutOfRangef(ctx, fstr, " typeLen is over the MaxVarcharLen: %v", types.MaxVarcharLen)
			} else if _, isVec := types.ArrayTypeBySQLName(fstr); isVec {
				if width > types.MaxArrayDimension {
					return plan.Type{}, moerr.NewOutOfRangef(ctx, fstr, " typeLen is over the MaxVectorLen : %v", types.MaxArrayDimension)
				}
				if width < 1 {
					return plan.Type{}, moerr.NewOutOfRange(ctx, fstr, " typeLen cannot be less than 1")
				}
			}
			switch fstr {
			case "char":
				return plan.Type{Id: int32(types.T_char), Width: width}, nil
			case "binary":
				return plan.Type{Id: int32(types.T_binary), Width: width}, nil
			case "varchar":
				return plan.Type{Id: int32(types.T_varchar), Width: width}, nil
			}
			if vecType, isVec := types.ArrayTypeBySQLName(fstr); isVec {
				return plan.Type{Id: int32(vecType), Width: width}, nil
			}
			// varbinary
			return plan.Type{Id: int32(types.T_varbinary), Width: width}, nil
		case defines.MYSQL_TYPE_DATE:
			return plan.Type{Id: int32(types.T_date)}, nil
		case defines.MYSQL_TYPE_TIME:
			return plan.Type{Id: int32(types.T_time), Width: n.InternalType.DisplayWith, Scale: n.InternalType.Scale}, nil
		case defines.MYSQL_TYPE_DATETIME:
			// currently the ast's width for datetime's is 26, this is not accurate and may need revise, not important though, as we don't need it anywhere else except to differentiate empty vector.Typ.
			return plan.Type{Id: int32(types.T_datetime), Width: n.InternalType.DisplayWith, Scale: n.InternalType.Scale}, nil
		case defines.MYSQL_TYPE_TIMESTAMP:
			return plan.Type{Id: int32(types.T_timestamp), Width: n.InternalType.DisplayWith, Scale: n.InternalType.Scale}, nil
		case defines.MYSQL_TYPE_YEAR:
			return plan.Type{Id: int32(types.T_year), Width: 4}, nil
		case defines.MYSQL_TYPE_DECIMAL:
			// UNSIGNED/ZEROFILL ride the plan-side attribute channel (proto
			// field 14); ZEROFILL implies UNSIGNED and is normalized to both
			// bits so the durable mask never shows bit 1 without bit 0.
			var attrs uint32
			if n.InternalType.Zerofill {
				attrs = types.NumericAttributeZerofillMask
			} else if n.InternalType.Unsigned {
				attrs = types.NumericAttributeUnsigned
			}
			if n.InternalType.DisplayWith > 38 {
				return plan.Type{Id: int32(types.T_decimal256), Width: n.InternalType.DisplayWith, Scale: n.InternalType.Scale, NumericAttributes: attrs}, nil
			}
			if n.InternalType.DisplayWith > 16 {
				return plan.Type{Id: int32(types.T_decimal128), Width: n.InternalType.DisplayWith, Scale: n.InternalType.Scale, NumericAttributes: attrs}, nil
			}
			return plan.Type{Id: int32(types.T_decimal64), Width: n.InternalType.DisplayWith, Scale: n.InternalType.Scale, NumericAttributes: attrs}, nil
		case defines.MYSQL_TYPE_BOOL:
			return plan.Type{Id: int32(types.T_bool)}, nil
		case defines.MYSQL_TYPE_BLOB:
			return plan.Type{Id: int32(types.T_blob), Width: mysqlStringFamilyWidth(n.InternalType.FamilyString)}, nil
		case defines.MYSQL_TYPE_TEXT:
			//NOTE: This is an important part where datatype is assigned to the column
			fstr := strings.ToLower(n.InternalType.FamilyString)
			if fstr == "datalink" {
				return plan.Type{Id: int32(types.T_datalink)}, nil
			}
			switch fstr {
			case "tinytext":
				// TEXT-family limits are byte limits in MySQL. Preserve TINYTEXT's
				// 255-byte bound in the plan so DML assignment casts can enforce it
				// without changing the externally visible TEXT type family.
				return plan.Type{Id: int32(types.T_text), Width: types.MaxTinyTextLen}, nil
			case "mediumtext":
				return plan.Type{Id: int32(types.T_text), Width: types.MaxMediumTextLen}, nil
			case "longtext":
				// The protocol column-length field is a uint32, but Connector/J
				// exposes LONGTEXT's effective signed maximum as its precision.
				return plan.Type{Id: int32(types.T_text), Width: types.MaxLongTextLen}, nil
			}

			return plan.Type{Id: int32(types.T_text)}, nil
		case defines.MYSQL_TYPE_JSON:
			return plan.Type{Id: int32(types.T_json)}, nil
		case defines.MYSQL_TYPE_TYPED_ARRAY:
			if n.InternalType.ArrayContents == nil {
				return plan.Type{}, moerr.NewInternalError(ctx, "array type missing element type")
			}
			if _, err := getTypeFromAst(ctx, n.InternalType.ArrayContents); err != nil {
				return plan.Type{}, err
			}
			if err := validateTypedArrayElementType(ctx, n.InternalType.ArrayContents); err != nil {
				return plan.Type{}, err
			}
			arrayType := tree.String(&n.InternalType, dialect.MYSQL)
			return plan.Type{Id: int32(types.T_json), Enumvalues: arrayType}, nil
		case defines.MYSQL_TYPE_GEOMETRY:
			fstr := strings.ToUpper(n.InternalType.FamilyString)
			oid := types.T_geometry
			srid := uint32(0)
			sridDefined := false
			if n.InternalType.GeoMetadata != nil {
				srid = n.InternalType.GeoMetadata.SRID
				sridDefined = n.InternalType.GeoMetadata.SRIDDefined
				if n.InternalType.GeoMetadata.Float32 {
					oid = types.T_geometry32
				}
			}
			if sridDefined {
				if err := validateGeometrySRID(int64(srid)); err != nil {
					return plan.Type{}, err
				}
			}
			typ := plan.Type{Id: int32(oid)}
			typ.Scale = int32(geometrySubtypeEnum(fstr))
			typ.Width = encodeGeometrySRIDWidth(srid, sridDefined)
			return typ, nil
		case defines.MYSQL_TYPE_UUID:
			return plan.Type{Id: int32(types.T_uuid)}, nil
		case defines.MYSQL_TYPE_TINY_BLOB:
			return plan.Type{Id: int32(types.T_blob), Width: types.MaxTinyTextLen}, nil
		case defines.MYSQL_TYPE_MEDIUM_BLOB:
			return plan.Type{Id: int32(types.T_blob), Width: types.MaxMediumTextLen}, nil
		case defines.MYSQL_TYPE_LONG_BLOB:
			return plan.Type{Id: int32(types.T_blob), Width: types.MaxLongTextLen}, nil
		case defines.MYSQL_TYPE_ENUM:
			if len(n.InternalType.EnumValues) > types.MaxEnumLen {
				return plan.Type{}, moerr.NewNYI(ctx, "enum type out of max length")
			}
			if len(n.InternalType.EnumValues) == 0 {
				return plan.Type{}, moerr.NewNYI(ctx, "enum type length err")
			}

			members := make([]string, len(n.InternalType.EnumValues))
			for i, value := range n.InternalType.EnumValues {
				members[i] = strings.TrimRight(value, " ")
			}
			payload, encoding, err := types.EncodeEnumMembers(members)
			if err != nil {
				return plan.Type{}, err
			}
			return plan.Type{Id: int32(types.T_enum), Enumvalues: payload, Charset: encoding}, nil
		case defines.MYSQL_TYPE_SET:
			setValues, err := types.EncodeSetValues(n.InternalType.EnumValues)
			if err != nil {
				return plan.Type{}, err
			}

			return plan.Type{Id: int32(types.T_uint64), Enumvalues: setValues}, nil
		default:
			return plan.Type{}, moerr.NewNYIf(ctx, "data type: '%s'", tree.String(&n.InternalType, dialect.MYSQL))
		}
	}
	return plan.Type{}, moerr.NewInternalError(ctx, "unknown data type")
}

// mysqlStringFamilyWidth returns the byte capacity carried by a declared
// binary string family. Width zero is reserved for computed/unknown BLOB
// expressions; a declared ordinary BLOB is the 65535-byte family member.
func mysqlStringFamilyWidth(family string) int32 {
	switch strings.ToLower(family) {
	case "tinyblob":
		return types.MaxTinyTextLen
	case "blob":
		return types.MaxStringSize
	case "mediumblob":
		return types.MaxMediumTextLen
	case "longblob":
		return types.MaxLongTextLen
	default:
		return 0
	}
}

// GetTypeFromAst resolves a parser SQL type into its plan representation.
// Stored procedure variables use this to retain their declared type, including
// metadata such as DECIMAL width and scale, throughout interpretation.
func GetTypeFromAst(ctx context.Context, typ tree.ResolvableTypeReference) (plan.Type, error) {
	return getTypeFromAst(ctx, typ)
}

func applyColumnAttributesToType(ctx context.Context, colType *plan.Type, attrs []tree.ColumnAttribute) error {
	return applyDefaultAndColumnAttributesToType(ctx, colType, colType.Charset, attrs)
}

func applyDefaultAndColumnAttributesToType(
	ctx context.Context,
	colType *plan.Type,
	tableCharset uint32,
	attrs []tree.ColumnAttribute,
) error {
	isGeometry := isGeometryPlanType(colType)
	srid, sridDefined := geometrySRIDValue(colType)
	var columnCharset string
	var columnCollation string
	for _, attr := range attrs {
		switch attribute := attr.(type) {
		case *tree.AttributeVisable:
			if !attribute.Is {
				return moerr.NewNotSupported(ctx, "invisible columns")
			}
		case *tree.AttributeCharset:
			columnCharset = attribute.Charset
		case *tree.AttributeCollate:
			columnCollation = attribute.Collate
		case *tree.AttributeSRID:
			if !isGeometry {
				return moerr.NewInvalidInputf(ctx, "SRID is only supported for GEOMETRY columns")
			}
			sridAttr := attribute
			srid = sridAttr.Value
			sridDefined = true
		}
	}
	// Charset and collation clauses are independent attributes. Resolve both
	// after scanning the list so a compatible COLLATE wins regardless of
	// textual order.
	var charset uint32
	if columnCharset != "" {
		var ok bool
		charset, ok = charsetForName(columnCharset)
		if !ok {
			return moerr.NewInvalidInputf(ctx, "unsupported character set '%s'", columnCharset)
		}
	}
	var columnCollationID uint32
	if columnCollation != "" {
		var ok bool
		columnCollationID, ok = collationForName(columnCollation)
		if !ok {
			return unsupportedCollationError(ctx, columnCollation)
		}
	}
	if columnCharset != "" && columnCollation != "" &&
		!charsetAndCollationCompatible(columnCharset, columnCollation) {
		return moerr.NewInvalidInputf(ctx,
			"COLLATION '%s' is not valid for CHARACTER SET '%s'",
			columnCollation, columnCharset)
	}
	if colType.Id == int32(types.T_enum) {
		identity := tableCharset
		if columnCharset != "" {
			identity = charset
		}
		if columnCollation != "" {
			identity = columnCollationID
		}
		if identity == 0 {
			return moerr.NewInvalidInput(ctx, "ENUM requires a supported column or table collation")
		}
		if err := collation.ValidateEnumIdentity(identity); err != nil {
			return err
		}
		colType.EnumCollation = identity
		return nil
	}
	// Resolve the effective identity before applying it. In particular, a binary
	// table default converts VARCHAR to VARBINARY; applying that conversion before
	// an explicit nonbinary column override would make the override irreversible.
	switch {
	case columnCharset != "":
		applyCharsetToPlanType(colType, charset)
		if columnCollation != "" {
			applyTextCharsetToPlanType(colType, columnCollationID)
		}
	case columnCollation != "":
		applyTextCharsetToPlanType(colType, columnCollationID)
	default:
		applyTableDefaultCharsetToPlanType(colType, tableCharset)
	}
	if isGeometry {
		// Scale (subtype) is already set by getTypeFromAst; an SRID column
		// attribute only overrides the SRID, which lives in Width.
		colType.Width = encodeGeometrySRIDWidth(srid, sridDefined)
	}
	return nil
}

func applyTextCharsetToPlanType(typ *plan.Type, charset uint32) {
	switch types.T(typ.Id) {
	case types.T_char, types.T_varchar, types.T_text:
		typ.Charset = charset
		typ.CollationVersion = uint32(types.CollationVersionLegacy)
		if types.IsUnicodeCollation(uint8(charset)) {
			typ.CollationVersion = uint32(types.CollationVersionV1)
		}
	}
}

func applyCharsetToPlanType(typ *plan.Type, charset uint32) {
	if charset != uint32(types.CharsetBinary) {
		applyTextCharsetToPlanType(typ, charset)
		return
	}

	// MySQL defines CHARACTER SET binary on a nonbinary string column as the
	// corresponding binary string type, not as a _bin collation on text.
	switch types.T(typ.Id) {
	case types.T_char:
		typ.Id = int32(types.T_binary)
	case types.T_varchar:
		typ.Id = int32(types.T_varbinary)
	case types.T_text:
		typ.Id = int32(types.T_blob)
	default:
		return
	}
	typ.Charset = uint32(types.CharsetBinary)
	typ.CollationVersion = uint32(types.CollationVersionLegacy)
}

func charsetForName(name string) (uint32, bool) {
	identity, ok := collation.ResolveDDLCharset(name)
	return uint32(identity), ok
}

func collationForName(name string) (uint32, bool) {
	// Native Unicode collations are executable only through their versioned
	// identity. Resolve them directly instead of the legacy SQL admission path,
	// which intentionally maps compatible spellings such as utf8mb4_0900_ai_ci
	// to general_ci.
	if definition, ok := collation.Lookup(name); ok && definition.Semantics == collation.UCA400 {
		return uint32(definition.Identity), true
	}
	identity, ok := collation.ResolveDDLCollation(name)
	return uint32(identity), ok
}

func unsupportedCollationError(ctx context.Context, name string) error {
	// Older MatrixOne releases accepted these spellings but collapsed them to
	// general_ci or byte ordering. A dump can preserve that historical MO
	// behavior by replacing the name with the explicit supported identity below;
	// keeping the rejected spelling would falsely promise MySQL UCA semantics.
	var replacement string
	switch strings.ToLower(name) {
	case "utf8mb4_de_pb_0900_ai_ci", "utf8mb4_is_0900_ai_ci", "utf8mb4_lv_0900_ai_ci":
		replacement = "utf8mb4_general_ci"
	case "utf8mb4_0900_bin":
		replacement = "utf8mb4_bin"
	}
	if replacement != "" {
		return moerr.NewInvalidInputf(ctx,
			"unsupported collation '%s'; replace it with '%s' when restoring legacy MatrixOne DDL",
			name, replacement)
	}
	return moerr.NewInvalidInputf(ctx, "unsupported collation '%s'", name)
}

func applyTableDefaultCharsetToPlanType(typ *plan.Type, charset uint32) {
	applyCharsetToPlanType(typ, charset)
}

func charsetAndCollationCompatible(charset, collation string) bool {
	rawCharset := strings.ToLower(charset)
	collation = strings.ToLower(collation)
	if rawCharset == "binary" || collation == "binary" {
		return rawCharset == collation
	}
	// The native UCA 4.0.0 identities retain MySQL's distinct utf8mb3 and
	// utf8mb4 repertoire contracts. Do not let the compatibility canonicalizer
	// collapse them into one general_ci family.
	if separator := strings.IndexByte(collation, '_'); separator > 0 {
		collationCharset := collation[:separator]
		if strings.HasSuffix(collation, "_unicode_ci") {
			switch collationCharset {
			case "utf8", "utf8mb3":
				return rawCharset == "utf8" || rawCharset == "utf8mb3"
			case "utf8mb4":
				return rawCharset == "utf8mb4"
			}
		}
	}
	charset = canonicalCharsetName(rawCharset)
	if separator := strings.IndexByte(collation, '_'); separator > 0 {
		return canonicalCharsetName(collation[:separator]) == charset
	}
	return true
}

func canonicalCharsetName(name string) string {
	if identity, ok := collation.ResolveDDLCharset(name); ok {
		d, _ := collation.EffectiveDefinition(uint32(identity), 0)
		return d.Charset.Name()
	}
	return collation.CanonicalCharsetName(name)
}

func tableDefaultCharset(ctx CompilerContext, options []tree.TableOption) (uint32, error) {
	tableCharset := uint32(types.CharsetUTF8)
	tableCollation := uint32(types.CharsetUTF8)
	var tableCharsetName string
	var tableCollationName string
	hasTableCollation := false
	for _, option := range options {
		switch opt := option.(type) {
		case *tree.TableOptionCharset:
			tableCharsetName = opt.Charset
			var ok bool
			tableCharset, ok = charsetForName(opt.Charset)
			if !ok {
				return 0, moerr.NewInvalidInputf(ctx.GetContext(), "unsupported character set '%s'", opt.Charset)
			}
		case *tree.TableOptionCollate:
			tableCollationName = opt.Collate
			var ok bool
			tableCollation, ok = collationForName(opt.Collate)
			if !ok {
				return 0, unsupportedCollationError(ctx.GetContext(), opt.Collate)
			}
			hasTableCollation = true
		}
	}
	if tableCharsetName != "" && tableCollationName != "" &&
		!charsetAndCollationCompatible(tableCharsetName, tableCollationName) {
		return 0, moerr.NewInvalidInputf(ctx.GetContext(),
			"COLLATION '%s' is not valid for CHARACTER SET '%s'",
			tableCollationName, tableCharsetName)
	}
	if hasTableCollation {
		return tableCollation, nil
	}
	if tableCharsetName == "" {
		// An unqualified table inherits the effective server collation. Older
		// compiler contexts and internal callers may not expose session variables,
		// in which case the compiled-in general_ci default remains the fallback.
		value, err := ctx.ResolveVariable("collation_server", true, false)
		if err != nil {
			return tableCharset, nil
		}
		if value != nil {
			name, ok := value.(string)
			if !ok {
				return 0, moerr.NewInternalError(ctx.GetContext(), "collation_server is not a string")
			}
			if name != "" {
				if serverCollation, supported := collationForName(name); supported {
					return serverCollation, nil
				}
				return 0, unsupportedCollationError(ctx.GetContext(), name)
			}
		}
	}
	return tableCharset, nil
}

func buildDefaultExpr(bindCtx context.Context, col *tree.ColumnTableDef, typ plan.Type, proc *process.Process) (*plan.Default, error) {
	return buildDefaultExprWithColumns(bindCtx, col, typ, proc, nil)
}

// MySQL treats an integer zero column default as the zero date for temporal
// columns. Keep this conversion at the DDL boundary: ordinary numeric casts
// and expressions have different semantics.
func zeroTemporalDefaultLiteral(expr tree.Expr, typ plan.Type) (string, bool) {
	num, ok := expr.(*tree.NumVal)
	if !ok {
		return "", false
	}
	switch num.ValType {
	case tree.P_int64:
		value, _ := num.Int64()
		if value != 0 {
			return "", false
		}
	case tree.P_uint64:
		value, _ := num.Uint64()
		if value != 0 {
			return "", false
		}
	default:
		return "", false
	}
	switch types.T(typ.Id) {
	case types.T_date:
		return "0000-00-00", true
	case types.T_datetime, types.T_timestamp:
		return "0000-00-00 00:00:00", true
	default:
		return "", false
	}
}

func legacyImplicitTimestampDefaults(ctx CompilerContext) bool {
	if ctx == nil {
		return false
	}
	value, err := ctx.ResolveVariable("explicit_defaults_for_timestamp", true, false)
	if err != nil {
		return false
	}
	switch value := value.(type) {
	case int:
		return value == 0
	case int8:
		return value == 0
	case int32:
		return value == 0
	case int64:
		return value == 0
	case uint:
		return value == 0
	case uint8:
		return value == 0
	case uint32:
		return value == 0
	case uint64:
		return value == 0
	case bool:
		return !value
	default:
		return false
	}
}

func hasExplicitNullableAttribute(col *tree.ColumnTableDef) bool {
	for _, attr := range col.Attributes {
		if nullAttr, ok := attr.(*tree.AttributeNull); ok && nullAttr.Is {
			return true
		}
	}
	return false
}

func hasExplicitDefaultAttribute(col *tree.ColumnTableDef) bool {
	for _, attr := range col.Attributes {
		if defaultAttr, ok := attr.(*tree.AttributeDefault); ok && defaultAttr.Expr != nil {
			return true
		}
	}
	return false
}

func buildImplicitCurrentTimestampExpr(typ plan.Type, proc *process.Process) (*plan.Expr, error) {
	ast := &tree.FuncExpr{
		Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("current_timestamp")),
		Exprs: tree.Exprs{tree.NewNumVal(int64(typ.Scale), fmt.Sprint(typ.Scale), false, tree.P_int64)},
	}
	binder := NewDefaultBinder(proc.Ctx, nil, nil, typ, nil)
	bound, err := binder.BindExpr(ast, 0, false)
	if err != nil {
		return nil, err
	}
	return makePlan2AssignmentCastExpr(proc.Ctx, bound, typ)
}

func buildImplicitCurrentTimestampDefault(typ plan.Type, proc *process.Process) (*plan.Default, error) {
	expr, err := buildImplicitCurrentTimestampExpr(typ, proc)
	if err != nil {
		return nil, err
	}
	return &plan.Default{NullAbility: false, Expr: expr, OriginString: "CURRENT_TIMESTAMP()"}, nil
}

// isLegacyImplicitTimestampColumn identifies a non-nullable TIMESTAMP under
// the legacy explicit_defaults_for_timestamp=OFF assignment rule. The rule is
// about the effective column policy, not the exact CURRENT_TIMESTAMP strings
// produced by one DDL path; persisted and explicitly-defaulted definitions
// must follow the same NULL assignment semantics.
func isLegacyImplicitTimestampColumn(ctx CompilerContext, col *plan.ColDef) bool {
	return legacyImplicitTimestampDefaults(ctx) && col != nil &&
		types.T(col.Typ.Id) == types.T_timestamp &&
		col.Default != nil && !col.Default.NullAbility
}

// buildLegacyTimestampNullAssignment implements the legacy MySQL assignment
// rule. NULL assigned to a non-nullable TIMESTAMP is the current timestamp;
// it is not the column's literal DEFAULT value. Keep this policy at the DML
// assignment boundary so INSERT, UPDATE and duplicate-key UPDATE agree.
func buildLegacyTimestampNullAssignment(ctx CompilerContext, col *plan.ColDef) (*plan.Expr, error) {
	if !isLegacyImplicitTimestampColumn(ctx, col) {
		return nil, nil
	}
	return buildImplicitCurrentTimestampExpr(col.Typ, ctx.GetProcess())
}

// wrapLegacyTimestampAssignment applies the same rule to runtime NULLs (for
// example a source-column or prepared parameter), which cannot be recognized
// from the AST. Repeated volatile operands share the existing expression-local
// memo owner; deterministic column/literal operands need no additional state.
func (builder *QueryBuilder) wrapLegacyTimestampAssignment(col *plan.ColDef, expr *plan.Expr) (*plan.Expr, error) {
	ctx := builder.compCtx
	if !isLegacyImplicitTimestampColumn(ctx, col) || expr == nil {
		return expr, nil
	}
	source := DeepCopyExpr(expr)
	if containsVolatileFunction(source) {
		binder := &baseBinder{builder: builder, sysCtx: ctx.GetContext()}
		memoID, err := binder.allocateVolatileExprMemoID()
		if err != nil {
			return nil, err
		}
		source.AuxId = memoID
	}
	nullExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "isnull", []*plan.Expr{DeepCopyExpr(source)})
	if err != nil {
		return nil, err
	}
	currentExpr, err := buildImplicitCurrentTimestampExpr(col.Typ, ctx.GetProcess())
	if err != nil {
		return nil, err
	}
	return BindFuncExprImplByPlanExpr(ctx.GetContext(), "if", []*plan.Expr{
		nullExpr, currentExpr, source,
	})
}

// buildDefaultExprWithColumns is the scoped form of buildDefaultExpr.  The
// unscoped form remains for call sites that bind an expression which is not a
// table-row default (for example internal compatibility expressions).
func buildDefaultExprWithColumns(
	bindCtx context.Context,
	col *tree.ColumnTableDef,
	typ plan.Type,
	proc *process.Process,
	columns []*ColDef,
	sources ...*ColDef,
) (*plan.Default, error) {
	if source := crc32SourceColumn(sources); source != nil && preserveCRC32Default(source.Default) {
		value := *source.Default
		value.Expr = DeepCopyExpr(value.Expr)
		// A retained DEFAULT may hash a referenced column. Its bound ColRef
		// types must still describe that column, or COPY would publish a
		// legacy CRC32 overload against a converted input representation.
		if err := validateLegacyCRC32ExprInputs(bindCtx, value.Expr, columns, "default expression"); err != nil {
			return nil, err
		}
		if err := RequirePersistedIPFunctionProtocolForAuthoring(proc.Ctx, proc, value.Expr); err != nil {
			return nil, err
		}
		return &value, nil
	}
	return retryTableDumpRadixBinding(bindCtx, func(binding context.Context) (*plan.Default, error) {
		value, err := buildDefaultExprWithColumnsObserved(binding, col, typ, proc, columns, defaultExprForDDL, nil)
		if err == nil || binding.Value(tableDumpRadixReplayKey{}) != true || binding.Err() != nil ||
			!moerr.IsMoErrCode(err, moerr.ErrInvalidArg) {
			return value, err
		}
		// A bound archive can contain a folded value in range even when the
		// exact JSON number overflows. Only reconstruct a literal for CREATE.
		// LOAD still proves the complete supplied expression independently.
		for _, historical := range []context.Context{
			function.WithPreExactJSONDecimalFold(binding), function.WithLegacyJSONDecimalBinding(binding),
		} {
			child := proc.NewNoContextChildProc(0)
			child.Ctx = historical
			child.WarningSink = &process.WarningProbe{}
			var converted bool
			candidate, retryErr := buildDefaultExprWithColumnsObserved(historical, col, typ, child, columns, defaultExprForDDL, func(_, assigned *plan.Expr) {
				converted = hasLegacyJSONDecimalCast(assigned)
			})
			if retryErr == nil && converted && candidate.GetExpr().GetLit() != nil {
				return candidate, nil
			}
			if !converted || binding.Err() != nil {
				break
			}
		}
		return value, err
	})
}

// Dump verification needs resolved session dependencies before folding removes
// them. Ordinary DDL uses the same owner without retaining an extra tree.
// Persisted origins already passed their authoring session's zero-date admission.
// Verification still binds, folds and compares the complete expression under the
// reader's conversion semantics; it does not re-admit a newly authored default.
type defaultExprBindingPurpose uint8

const (
	defaultExprForDDL defaultExprBindingPurpose = iota
	defaultExprForPersistedVerification
	// Reproduce defaults admitted before integer-zero temporal normalization.
	defaultExprForPersistedLegacyZero
)

// buildDefaultExprWithColumnsObserved binds one default through the purpose's
// owning chain, and first discriminates the two producers of a persisted
// parenthesized signed plain-decimal origin into CHAR/VARCHAR: an older tree
// admitted the expression default and stored its historical fold (DEFAULT
// (-0.25) into VARCHAR(1) stores '0'; that expression owner keeps admitting
// it), while this tree authored the bare literal whose origin formatter
// parenthesizes the stored text ('-1.25' as '(-1.25)')). The stored value is
// the producer's witness: the historical expression binding is reproduced
// first, and only its inner conversion failure (bad value / out of range,
// raised at any stage of the chain, including constant folding) falls back
// to this tree's numeric-domain rebinding. When BOTH producers bind legally —
// a leading-zero raw text folds to its destination-truncated width with no
// error while this tree stored the normalized number — a first success
// cannot decide, so both witnesses are compared against the reader's real
// stored payload with the same expression equality the dump verifier uses,
// and the matching one wins; without a stored witness the reader keeps the
// historical order. A mismatched or tampered stored payload keeps failing
// the caller's comparison either way.
func buildDefaultExprWithColumnsObserved(
	bindCtx context.Context,
	col *tree.ColumnTableDef,
	typ plan.Type,
	proc *process.Process,
	columns []*ColDef,
	purpose defaultExprBindingPurpose,
	observe func(source, assigned *plan.Expr),
) (*plan.Default, error) {
	if purpose != defaultExprForDDL {
		var originExpr tree.Expr
		for _, attr := range col.Attributes {
			if attrDefault, ok := attr.(*tree.AttributeDefault); ok {
				originExpr = attrDefault.Expr
				break
			}
		}
		if _, isParenthesized := originExpr.(*tree.ParenExpr); isParenthesized &&
			bareSignedDecimalCharFamilyDefault(typ, unwrapParenExpr(originExpr)) {
			legacy, legacyErr := buildDefaultExprWithColumnsForceDomain(
				bindCtx, col, typ, proc, columns, purpose, observe, false)
			if legacyErr != nil {
				if moerr.IsMoErrCode(legacyErr, moerr.ErrInvalidArg) ||
					moerr.IsMoErrCode(legacyErr, moerr.ErrOutOfRange) {
					return buildDefaultExprWithColumnsForceDomain(
						bindCtx, col, typ, proc, columns, purpose, observe, true)
				}
				return nil, legacyErr
			}
			// Both legal producers of this shape bind without an error and
			// fold differently: the historical destination cast truncates a
			// leading-zero raw text to the column width and folds the
			// integer remainder ('(-000001.25)' into VARCHAR(5) folds '0'),
			// while this tree stores the normalized value ('-1.25'). Route
			// both witnesses through the real stored-expression comparison
			// and return the matching one; the caller re-verifies it.
			numeric, numericErr := buildDefaultExprWithColumnsForceDomain(
				bindCtx, col, typ, proc, columns, purpose, observe, true)
			if numericErr == nil && !sameTableDumpBoundExpression(legacy.Expr, numeric.Expr) {
				if stored := persistedStoredDefaultExpr(col, columns); stored != nil &&
					!sameTableDumpBoundExpression(legacy.Expr, stored) {
					return numeric, nil
				}
			}
			return legacy, nil
		}
	}
	return buildDefaultExprWithColumnsForceDomain(bindCtx, col, typ, proc, columns, purpose, observe, false)
}

// persistedStoredDefaultExpr returns the catalog-stored default expression
// of the named column for the persisted reading owners; exactly this payload
// is the witness that discriminates the two legal producers of a
// parenthesized signed-decimal origin.
func persistedStoredDefaultExpr(col *tree.ColumnTableDef, columns []*ColDef) *plan.Expr {
	if columns == nil {
		return nil
	}
	name := col.Name.ColNameOrigin()
	for _, column := range columns {
		if column != nil && column.Default != nil && column.Default.Expr != nil &&
			column.Name == name {
			return column.Default.Expr
		}
	}
	return nil
}

// Views store the defining SQL. Other persisted expression definitions
// do not support JSON_SEARCH in the initial compatibility subset.
func rejectJSONSearchInPersistedExpr(ctx context.Context, expr *plan.Expr) error {
	return plan.VisitExprTree(expr, func(current *plan.Expr) error {
		if ref := current.GetF().GetFunc(); ref != nil {
			id, _ := function.DecodeOverloadID(ref.GetObj())
			if id == function.JSON_SEARCH {
				return moerr.NewNotSupported(ctx, "JSON_SEARCH is not supported in non-view persisted expressions")
			}
		}
		return nil
	})
}

// buildDefaultExprWithColumnsForceDomain is the single-chain binder behind
// buildDefaultExprWithColumnsObserved. With signedDecimalLiteralDomain the
// bare signed-decimal shape takes the numeric literal domain regardless of the
// parenthesized expression form; every other purpose keeps the chain that the
// existing owner verdicts already describe.
func buildDefaultExprWithColumnsForceDomain(
	bindCtx context.Context,
	col *tree.ColumnTableDef,
	typ plan.Type,
	proc *process.Process,
	columns []*ColDef,
	purpose defaultExprBindingPurpose,
	observe func(source, assigned *plan.Expr),
	signedDecimalLiteralDomain bool,
) (*plan.Default, error) {
	if types.T(typ.Id).IsRune() {
		return buildRuneDefaultExpr(bindCtx, col, typ, proc, columns, purpose, observe, signedDecimalLiteralDomain)
	}
	nullAbility := true
	var expr tree.Expr = nil
	for _, attr := range col.Attributes {
		if s, ok := attr.(*tree.AttributeNull); ok {
			nullAbility = s.Is
			break
		}
	}

	for _, attr := range col.Attributes {
		if s, ok := attr.(*tree.AttributeDefault); ok {
			expr = s.Expr
			break
		}
	}

	originExpr := expr
	semanticExpr := unwrapParenExpr(expr)
	_, isExpressionDefault := originExpr.(*tree.ParenExpr)

	colNameOrigin := col.Name.ColNameOrigin()
	if typ.Id == int32(types.T_json) {
		if semanticExpr != nil && !isNullAstExpr(semanticExpr) && !isExpressionDefault {
			return nil, moerr.NewNotSupported(bindCtx, fmt.Sprintf("JSON column '%s' cannot have default value", colNameOrigin))
		}
	}
	if isGeometryPlanType(&typ) {
		if semanticExpr != nil && !isNullAstExpr(semanticExpr) {
			return nil, moerr.NewNotSupported(bindCtx, fmt.Sprintf("GEOMETRY column '%s' cannot have default value", colNameOrigin))
		}
	}
	if !nullAbility && isNullAstExpr(semanticExpr) {
		if isEnumPlanType(&typ) {
			return nil, moerr.NewErrInvalidDefault(bindCtx, colNameOrigin)
		}
		return nil, moerr.NewInvalidInputf(bindCtx, "invalid default value for column '%s'", colNameOrigin)
	}

	if expr == nil {
		return &plan.Default{
			NullAbility:  nullAbility,
			Expr:         nil,
			OriginString: "",
		}, nil
	}
	var binder *DefaultBinder
	if columns != nil {
		binder = NewDefaultBinderWithColumns(bindCtx, typ, columns)
	} else {
		binder = NewDefaultBinder(bindCtx, nil, nil, typ, nil)
	}
	// Attributed DECIMAL destinations bind the DEFAULT source target-free:
	// numeric literal precision and raw string text must reach the admission
	// boundary unrounded (the same predicate as the VALUES builders).
	if isAttributedDecimalPlanType(typ) {
		binder.baseBinder.suppressDefaultValueBindType = true
	}
	// An unparenthesized plain decimal with a zero fractional part is an exact
	// integer literal. Keep its source in the exact decimal domain until the
	// ordinary integer assignment/range check; the integer target's early
	// textual bind rejects the literal before that check can run. The same gate
	// is required when persisted verification reparses the authored origin.
	if !isExpressionDefault && bareExactPlainDecimalIntegerDefault(typ, semanticExpr) {
		binder.baseBinder.suppressDefaultValueBindType = true
	}
	enumLiteral, enumOrdinal := enumLiteralDefault(typ, semanticExpr, isExpressionDefault, purpose)
	if enumLiteral {
		// A quoted number is a label; an integer literal is an ordinal. The
		// destination must not erase that distinction while binding the source.
		binder.baseBinder.suppressDefaultValueBindType = true
	}
	// A bare signed plain-decimal literal into CHAR/VARCHAR must bind its
	// magnitude in the numeric domain before the sign is applied. With the
	// narrow destination type driving the literal bind, the magnitude first
	// becomes destination text and unary_minus then parses that text as an
	// integer, so pristine main rejects a fitting v varchar(5) DEFAULT -1.25
	// with "invalid argument cast to int, bad value 1.25". The assignment
	// cast and the new-DDL width admission below judge the converted value.
	// Only the bare literal authored as new DDL is rebound: a parenthesized
	// DEFAULT (-1.25) is an expression default whose existing owner and raw
	// error classification stay untouched (E1). For a persisted
	// parenthesized origin the wrapper above owns the producer
	// discrimination: this chain binds exactly the semantics it is asked
	// for — the historical expression owner with no suppression, or the
	// forced numeric-domain literal rebinding — because the historical
	// expression chain can fail late, during constant folding.
	suppressSignedDecimalLiteralDomain := bareSignedDecimalCharFamilyDefault(typ, semanticExpr) &&
		(purpose != defaultExprForDDL || !isExpressionDefault)
	if bareSignedDecimalCharFamilyDefault(typ, semanticExpr) &&
		purpose != defaultExprForDDL && isExpressionDefault {
		suppressSignedDecimalLiteralDomain = signedDecimalLiteralDomain
	}
	if suppressSignedDecimalLiteralDomain {
		binder.baseBinder.suppressDefaultValueBindType = true
	}
	planExpr, err := binder.bindPersistedExpr(semanticExpr, 0, false)
	if err != nil {
		if isNewDDLLiteralDefaultConversionError(purpose, semanticExpr, isExpressionDefault, err) {
			return nil, moerr.NewErrInvalidDefault(bindCtx, colNameOrigin)
		}
		return nil, err
	}
	// New DDL width admission (#31860): a CHAR/VARCHAR destination must not
	// silently truncate its stored default away from the numeric literal's
	// converted value. Persisted verification keeps reading historical
	// defaults exactly as the catalog stored them.
	if purpose == defaultExprForDDL &&
		newDDLNumericLiteralDefaultExceedsCharWidth(bindCtx, proc, typ, semanticExpr, isExpressionDefault) {
		return nil, moerr.NewErrInvalidDefault(bindCtx, colNameOrigin)
	}
	if zeroValue, ok := zeroTemporalDefaultLiteral(semanticExpr, typ); ok && purpose != defaultExprForPersistedLegacyZero {
		planExpr = makePlan2StringConstExprWithType(zeroValue)
	}
	if err = preservePersistedFormatCompatibility(bindCtx, planExpr); err != nil {
		return nil, err
	}
	if err = RequirePersistedIPFunctionProtocolForAuthoring(bindCtx, proc, planExpr); err != nil {
		return nil, err
	}
	if err = rejectJSONSearchInPersistedExpr(bindCtx, planExpr); err != nil {
		return nil, err
	}
	if exprHasLocalColumnRef(planExpr) {
		if err := requireExpressionDefaultProtocol(proc); err != nil {
			return nil, err
		}
	}

	if defaultFunc := planExpr.GetF(); defaultFunc != nil {
		// Enforce the declared precision at DDL authoring. Archive CREATE
		// reconstructs historical origins (including the no-arg spelling of
		// implicit defaults) and verifies the schema and bindings separately.
		_, archiveReplay := TableDumpSchemaReplay(bindCtx)
		if purpose == defaultExprForDDL && !archiveReplay && !isExpressionDefault &&
			acceptsCurrentTimestampDefault(typ) {
			if scale, ok := currentTimestampDefaultFSP(defaultFunc); ok && scale != typ.Scale {
				return nil, moerr.NewErrInvalidDefault(bindCtx, colNameOrigin)
			}
		}
		if int(typ.Id) != int(types.T_uuid) && defaultFunc.Func.ObjName == "uuid" && !isExpressionDefault {
			return nil, moerr.NewInvalidInputf(bindCtx, "invalid default value for column '%s'", colNameOrigin)
		}
	}

	if observe != nil {
		observe(planExpr, nil)
	}
	if enumLiteral {
		if err := validateEnumLiteralDefault(bindCtx, proc, typ, planExpr, colNameOrigin, enumOrdinal); err != nil {
			return nil, err
		}
	}
	assignmentSource := planExpr
	if enumLiteral && !enumOrdinal {
		assignmentSource, err = enumNumericLiteralAssignment(bindCtx, planExpr)
		if err != nil {
			return nil, err
		}
	}
	defaultExpr, err := makePlan2AssignmentCastExprForColumn(bindCtx, assignmentSource, typ, colNameOrigin)
	if err != nil {
		return nil, err
	}
	// Constant folding removes the function identity, so rolling-upgrade
	// admission must happen while the resolved HEX overload is still present.
	if err = requireHexMySQLNumericProtocol(proc, defaultExpr); err != nil {
		return nil, err
	}
	// Attributed DECIMAL strict constant validation: a constant negative
	// default is ER_INVALID_DEFAULT (1067) regardless of session sql_mode,
	// while volatile sources stay unevaluated here (I4).
	if err = validateUnsignedDecimalStrictConstantDefault(bindCtx, proc, typ, planExpr, colNameOrigin); err != nil {
		return nil, err
	}
	if observe != nil {
		observe(planExpr, defaultExpr)
	}

	// try to calculate default value, return err if fails
	newExpr, err := foldBoundConstant(bindCtx, DeepCopyExpr(defaultExpr), proc)
	// cast_assign remains an executable expression because its behavior depends
	// on sql_mode, so function.IsConstant rejects the outer function. Validate when
	// its source value is constant, without eagerly evaluating volatile defaults.
	constantMediumIntDefault := false
	if err == nil && isMediumIntPlanType(typ) && newExpr.GetLit() == nil {
		if cast := newExpr.GetF(); cast != nil && len(cast.Args) > 0 {
			constantMediumIntDefault = function.IsConstant(cast.Args[0], false)
		}
	}
	if constantMediumIntDefault {
		cast := newExpr.GetF()
		proc := processForBoundExpr(bindCtx, cast.Args[0], proc)
		strictExpr, strictErr := forceAssignmentCastExprWithName(
			bindCtx, cast.Args[0], typ, "cast_strict")
		if strictErr != nil {
			err = strictErr
		} else if strictExecutor, strictExecErr := colexec.NewExpressionExecutor(proc, strictExpr); strictExecErr != nil {
			err = strictExecErr
		} else {
			_, err = strictExecutor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
			strictExecutor.Free()
		}
	}
	if err != nil {
		if constantMediumIntDefault && moerr.IsMoErrCode(err, moerr.ErrOutOfRange) {
			return nil, moerr.NewErrInvalidDefault(bindCtx, colNameOrigin)
		}
		if isNewDDLLiteralDefaultConversionError(purpose, semanticExpr, isExpressionDefault, err) {
			return nil, moerr.NewErrInvalidDefault(bindCtx, colNameOrigin)
		}
		return nil, mapDDLAssignmentCastError(bindCtx, typ, colNameOrigin, err)
	}
	zeroTemporalDefault := false
	if lit := newExpr.GetLit(); lit != nil && !lit.Isnull {
		switch types.T(typ.Id) {
		case types.T_date:
			zeroTemporalDefault = lit.GetDateval() == int32(types.ZeroDate)
		case types.T_datetime:
			zeroTemporalDefault = lit.GetDatetimeval() == int64(types.ZeroDatetime)
		case types.T_timestamp:
			zeroTemporalDefault = lit.GetTimestampval() == int64(types.ZeroTimestamp)
		}
	}
	if purpose == defaultExprForDDL && zeroTemporalDefault {
		var mode interface{} = proc.GetSessionInfo().SqlMode
		if resolve := proc.GetResolveVariableFunc(); resolve != nil {
			mode, err = resolve("sql_mode", true, false)
			if err != nil {
				return nil, err
			}
		}
		if process.IsStrictNoZeroDateMode(mode) {
			return nil, moerr.NewErrInvalidDefault(bindCtx, colNameOrigin)
		}
	}

	if lit := newExpr.GetLit(); lit != nil && exprContainsHexOverload(defaultExpr, 0) {
		// Preserve resolved types rather than reparsing display SQL after upgrade.
		lit.Src = DeepCopyExpr(defaultExpr)
	}

	// PrintExpr treats the root unary operator as its own right operand,
	// adding parentheses that would turn a literal into an expression
	// default on replay. Only the original AST can tell the two apart.
	originString := signedNumericDefaultOrigin(originExpr)
	if originString == "" {
		fmtCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithSingleQuoteString(), tree.WithQuoteIdentifierIf(mysql.IdentifierNeedsQuoting))
		fmtCtx.PrintExpr(originExpr, originExpr, false)
		originString = fmtCtx.String()
	}
	return &plan.Default{
		NullAbility:  nullAbility,
		Expr:         newExpr,
		OriginString: originString,
	}, nil
}

func acceptsCurrentTimestampDefault(typ plan.Type) bool {
	// typeswitch:partial Only TIMESTAMP and DATETIME accept CURRENT_TIMESTAMP as a bare default clause.
	return typ.Id == int32(types.T_timestamp) || typ.Id == int32(types.T_datetime)
}

func currentTimestampDefaultFSP(fn *plan.Function) (int32, bool) {
	if fn.GetFunc() == nil {
		return 0, false
	}
	id, _ := function.DecodeOverloadID(fn.Func.Obj)
	if id == function.CURRENT_TIMESTAMP || id == function.LOCALTIME {
		switch len(fn.Args) {
		case 0:
			return 0, true
		case 1:
			return temporalFunctionFSPFromPlanExpr(fn.Args[0])
		}
	}
	return 0, false
}

// A stored no-argument clock with a six-digit result type came from the
// legacy binder. A current no-argument node has scale zero even inside a cast.
func legacyNoArgCurrentTimestamp(expr *plan.Expr) *plan.Function {
	if expr == nil || expr.Typ.Id != int32(types.T_timestamp) || expr.Typ.Scale != 6 {
		return nil
	}
	fn := expr.GetF()
	if scale, ok := currentTimestampDefaultFSP(fn); ok && scale == 0 && len(fn.Args) == 0 {
		return fn
	}
	return nil
}

func restoreStoredTemporalPrecision(expr *plan.Expr) {
	_ = plan.VisitExprTree(expr, func(node *plan.Expr) error {
		if fn := legacyNoArgCurrentTimestamp(node); fn != nil {
			fn.Args = []*plan.Expr{makePlan2Int64ConstExprWithType(6)}
		}
		return nil
	})
}

// Admission must precede catalog publication: older VALUE_SCAN consumers cannot
// evaluate a persisted default containing row references. The deployment must
// keep its protocol at the old value until all CNs have been upgraded.
func requireExpressionDefaultProtocol(proc *process.Process) error {
	if proc != nil {
		if rt := moruntime.ServiceRuntime(proc.GetService()); rt != nil {
			value, ok := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
			version, valid := value.(int64)
			if ok && valid && version >= defines.MORPCVersion60 {
				return nil
			}
		}
	}
	return moerr.NewNotSupported(context.Background(),
		"column-reference defaults require all CNs to support protocol version 60")
}

func buildOnUpdate(bindCtx context.Context, col *tree.ColumnTableDef, typ plan.Type, proc *process.Process) (*plan.OnUpdate, error) {
	return retryTableDumpRadixBinding(bindCtx, func(binding context.Context) (*plan.OnUpdate, error) {
		return bindOnUpdate(binding, col, typ, proc)
	})
}

func bindOnUpdate(bindCtx context.Context, col *tree.ColumnTableDef, typ plan.Type, proc *process.Process) (*plan.OnUpdate, error) {
	var expr tree.Expr = nil

	for _, attr := range col.Attributes {
		if s, ok := attr.(*tree.AttributeOnUpdate); ok {
			expr = s.Expr
			break
		}
	}

	if expr == nil {
		return nil, nil
	}

	binder := NewDefaultBinder(bindCtx, nil, nil, typ, nil)
	// Attributed DECIMAL destinations bind the ON UPDATE source target-free,
	// the same predicate as the DEFAULT owner.
	if isAttributedDecimalPlanType(typ) {
		binder.baseBinder.suppressDefaultValueBindType = true
	}
	planExpr, err := binder.bindPersistedExpr(expr, 0, false)
	if err != nil {
		return nil, err
	}
	if err = preservePersistedFormatCompatibility(bindCtx, planExpr); err != nil {
		return nil, err
	}
	if err = RequirePersistedIPFunctionProtocolForAuthoring(bindCtx, proc, planExpr); err != nil {
		return nil, err
	}
	if err = rejectJSONSearchInPersistedExpr(bindCtx, planExpr); err != nil {
		return nil, err
	}

	onUpdateExpr, err := makePlan2AssignmentCastExprForColumn(bindCtx, planExpr, typ, col.Name.ColName())
	if err != nil {
		return nil, err
	}
	// Attributed DECIMAL strict constant validation: a constant negative
	// ON UPDATE source is ER_INVALID_DEFAULT (1067) regardless of session
	// sql_mode; volatile sources stay unevaluated here (I4).
	if err = validateUnsignedDecimalStrictConstantDefault(bindCtx, proc, typ, planExpr, col.Name.ColNameOrigin()); err != nil {
		return nil, err
	}

	// try to calculate on update value, return err if fails
	executor, err := colexec.NewExpressionExecutor(proc, onUpdateExpr)
	if err != nil {
		return nil, err
	}
	defer executor.Free()
	_, err = executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	if err != nil {
		return nil, mapDDLAssignmentCastError(bindCtx, typ, col.Name.ColNameOrigin(), err)
	}

	ret := &plan.OnUpdate{
		Expr:         onUpdateExpr,
		OriginString: tree.String(expr, dialect.MYSQL),
	}
	return ret, nil
}

// buildGeneratedExpr builds the expression for a GENERATED ALWAYS AS column.
// existingCols contains the columns defined before this generated column, used
// to resolve column references in the expression.
// getColumnNullAbility returns the nullability of a column based on its attributes.
// Returns true if the column allows NULL (default), false if NOT NULL is specified.
func getColumnNullAbility(col *tree.ColumnTableDef) bool {
	for _, attr := range col.Attributes {
		if s, ok := attr.(*tree.AttributeNull); ok {
			return s.Is
		}
	}
	return true
}

// Identity preservation must not bypass the existing generated-column
// attribute contract or silently discard an illegal DEFAULT/ON UPDATE clause.
func validateGeneratedColumnAttributes(bindCtx context.Context, col *tree.ColumnTableDef) error {
	colNameOrigin := col.Name.ColNameOrigin()
	// Validate: generated column cannot have DEFAULT
	for _, attr := range col.Attributes {
		if _, ok := attr.(*tree.AttributeDefault); ok {
			return moerr.NewInvalidInputf(bindCtx, "generated column '%s' cannot have a default value", colNameOrigin)
		}
	}
	// Validate: generated column cannot have ON UPDATE
	for _, attr := range col.Attributes {
		if _, ok := attr.(*tree.AttributeOnUpdate); ok {
			return moerr.NewInvalidInputf(bindCtx, "generated column '%s' cannot have ON UPDATE", colNameOrigin)
		}
	}
	// Validate: generated column cannot have AUTO_INCREMENT
	for _, attr := range col.Attributes {
		if _, ok := attr.(*tree.AttributeAutoIncrement); ok {
			return moerr.NewInvalidInputf(bindCtx, "generated column '%s' cannot have AUTO_INCREMENT", colNameOrigin)
		}
	}
	return nil
}

func buildGeneratedExpr(bindCtx context.Context, col *tree.ColumnTableDef, typ plan.Type, existingCols []*ColDef, proc *process.Process, sources ...*ColDef) (*plan.GeneratedCol, error) {
	return retryTableDumpRadixBinding(bindCtx, func(binding context.Context) (*plan.GeneratedCol, error) {
		return bindGeneratedExpr(binding, col, typ, existingCols, proc, sources...)
	})
}

func bindGeneratedExpr(bindCtx context.Context, col *tree.ColumnTableDef, typ plan.Type, existingCols []*ColDef, proc *process.Process, sources ...*ColDef) (*plan.GeneratedCol, error) {
	if source := crc32SourceColumn(sources); source != nil && source.GeneratedCol != nil && containsLegacyCRC32(source.GeneratedCol.Expr) {
		if err := validateGeneratedColumnAttributes(bindCtx, col); err != nil {
			return nil, err
		}
		if err := validateLegacyCRC32GeneratedInputs(bindCtx, source.GeneratedCol.Expr, existingCols); err != nil {
			return nil, err
		}
		if err := checkGeneratedExprReferences(bindCtx, source.GeneratedCol.Expr, col.Name.ColNameOrigin(), existingCols, make(map[int32]bool)); err != nil {
			return nil, err
		}
		value := *source.GeneratedCol
		value.Expr = DeepCopyExpr(value.Expr)
		if err := RequirePersistedIPFunctionProtocolForAuthoring(proc.Ctx, proc, value.Expr); err != nil {
			return nil, err
		}
		return &value, nil
	}
	var genAttr *tree.AttributeGeneratedAlways
	for _, attr := range col.Attributes {
		if ga, ok := attr.(*tree.AttributeGeneratedAlways); ok {
			genAttr = ga
			break
		}
	}
	if genAttr == nil {
		return nil, nil
	}

	colNameOrigin := col.Name.ColNameOrigin()

	if err := validateGeneratedColumnAttributes(bindCtx, col); err != nil {
		return nil, err
	}

	genExpr, err := bindGeneratedExprAST(bindCtx, genAttr.Expr, colNameOrigin, typ, existingCols, "", proc)
	if err != nil {
		return nil, err
	}

	if source := crc32SourceColumn(sources); source != nil {
		// COPY may have folded a different DEFAULT, so the old expression
		// cannot be replayed verbatim in the temporary CREATE.
		if err := preserveGeneratedJSONDecimalCasts(bindCtx, source.GetGeneratedCol().GetExpr(), genExpr); err != nil {
			return nil, err
		}
	}
	fmtOpts := []tree.FmtCtxOption{tree.WithSingleQuoteString(), tree.WithQuoteIdentifierIf(mysql.IdentifierNeedsQuoting)}
	if astContainsDefaultFunc(genAttr.Expr) {
		fmtOpts = append(fmtOpts, tree.WithQuoteIdentifier())
	}
	fmtCtx := tree.NewFmtCtx(dialect.MYSQL, fmtOpts...)
	fmtCtx.PrintExpr(genAttr.Expr, genAttr.Expr, false)
	return &plan.GeneratedCol{
		Expr:         genExpr,
		OriginString: fmtCtx.String(),
		IsStored:     genAttr.Stored,
	}, nil
}

func bindGeneratedExprAST(
	bindCtx context.Context,
	astExpr tree.Expr,
	colNameOrigin string,
	typ plan.Type,
	existingCols []*ColDef,
	ownerDb string,
	proc *process.Process,
) (*plan.Expr, error) {
	// Collect column names and types from existing (non-generated or already-defined generated) columns
	colNames := make([]string, len(existingCols))
	colTypes := make([]plan.Type, len(existingCols))
	for i, c := range existingCols {
		colNames[i] = c.Name
		colTypes[i] = c.Typ
	}

	binder := NewGeneratedColBinder(bindCtx, colNames, colTypes)
	binder.setDefaultFuncContext(existingCols, colNameOrigin, ownerDb, proc)
	if !tableDumpEnumSetOrdinalBinding(bindCtx) {
		binder.enableDisplayMySQLSpecialTypes()
	}
	planExpr, err := binder.bindPersistedExpr(astExpr, 0, false)
	if err != nil {
		return nil, err
	}
	// Explicit Boolean casts evaluate ENUM/SET storage truth in both session
	// modes, never the displayed label text; only the opt-in path synthesizes
	// the wrappers this recovery recognizes, so a raw-era table-dump binding and
	// every no-opt-in binder pass through unchanged.
	if binder.displayMySQLSpecialTypes {
		var walkErr error
		planExpr, walkErr = restoreRawStorageUnderBooleanCast(bindCtx, planExpr)
		if walkErr != nil {
			return nil, walkErr
		}
	}
	// A bare ENUM/SET reference feeding a storage-coercion target keeps the
	// raw stored reference: INT/numeric targets consume the ordinal or
	// bitmap, and BOOL keeps the mode-gated storage-truth contract,
	// preserving the established DDL admission and target coercion. An
	// ENUM/SET target with exactly the source's declaration keeps the raw
	// stored reference too, so the bitmap passes through unmodified; string
	// targets and differing ENUM/SET declarations keep the displayed label
	// semantics of this repair.
	if raw, ok := bareColumnDisplayRootToStorageRef(astExpr, planExpr, colNames, colTypes); ok &&
		((!types.T(typ.Id).IsMySQLString() && !isEnumOrSetPlanType(&typ)) || mysqlSpecialOrderTypesCompatible(&raw.Typ, &typ)) {
		planExpr = raw
	}
	if err = preservePersistedFormatCompatibility(bindCtx, planExpr); err != nil {
		return nil, err
	}
	if err = RequirePersistedIPFunctionProtocolForAuthoring(bindCtx, proc, planExpr); err != nil {
		return nil, err
	}
	if err = rejectJSONSearchInPersistedExpr(bindCtx, planExpr); err != nil {
		return nil, err
	}
	if planExpr, err = foldConstMySQLSpecialTypeDisplayWrappers(bindCtx, planExpr); err != nil {
		return nil, err
	}

	if err := checkSchemaExprForVolatileFunc(bindCtx, planExpr, true); err != nil {
		return nil, err
	}
	if err := checkGeneratedExprReferences(bindCtx, planExpr, colNameOrigin, existingCols, make(map[int32]bool)); err != nil {
		return nil, err
	}

	// Persist only stable function IDs in generated-column catalog metadata.
	// DML plan construction rewrites this wrapper to cast_assign/cast_ignore
	// when the active protocol supports those functions.
	var genExpr *plan.Expr
	if isTemporalBigIntAssignment(planExpr.Typ, typ) {
		// Virtual reads and DML share the catalog expression. Keep the
		// rounding boundary on new definitions so legacy casts retain the
		// semantics of their materialized values and index keys.
		genExpr, err = makePlan2CastExprWithName(bindCtx, planExpr, typ, "cast_strict")
	} else {
		genExpr, err = makePlan2AssignmentCastExprForColumn(bindCtx, planExpr, typ, colNameOrigin)
	}
	if err != nil {
		return nil, err
	}
	// The assignment wrapper is itself persisted: a BOOL target around an
	// ENUM operand binds the conditional storage-truth cast the raw expression
	// alone does not carry (g BOOL AS (e) is merely an ENUM reference before
	// this point, so the first authoring check computed no requirement).
	// Validate the final stored expression so this cast cannot be authored
	// while the cluster is below the protocol floor.
	if err = RequirePersistedIPFunctionProtocolForAuthoring(bindCtx, proc, genExpr); err != nil {
		return nil, err
	}
	if err = rejectJSONSearchInPersistedExpr(bindCtx, genExpr); err != nil {
		return nil, err
	}
	return genExpr, nil
}

func isTemporalBigIntAssignment(source, target plan.Type) bool {
	return target.Id == int32(types.T_int64) &&
		// typeswitch:partial only DATETIME and TIME assignments to BIGINT use fractional-second rounding.
		(source.Id == int32(types.T_datetime) || source.Id == int32(types.T_time))
}

func isTemporalBigIntAssignmentWrapper(expr *plan.Expr) bool {
	f := expr.GetF()
	return f != nil && f.GetFunc().GetObjName() == "cast_strict" &&
		len(f.Args) == 2 && f.Args[0] != nil && isTemporalBigIntAssignment(f.Args[0].Typ, expr.Typ)
}

// Compare syntax independently of binding. Quote every identifier so a
// column named `x-y` cannot match subtraction, even after constant folding.
func generatedOperandSQL(ctx context.Context, sql string) (string, bool) {
	stmt, expr, _, err := parseTableDumpExpression(ctx, sql, "")
	if err != nil {
		return "", false
	}
	defer stmt.Free()
	return tree.StringWithOpts(unwrapParenExpr(expr), dialect.MYSQL,
		tree.WithQuoteIdentifier(), tree.WithSingleQuoteString()), true
}

// generatedReferences resolves each occurrence in traversal order. The parsed
// SQL comparison owns explicit casts, literals and operators. Rebinding may
// insert alignment casts or select different overloads without changing references.
func generatedReferences(expr *plan.Expr, cols []*ColDef) ([]string, bool) {
	var names []string
	valid := true
	_ = plan.VisitExprTree(expr, func(node *plan.Expr) error {
		if col := node.GetCol(); col != nil {
			if col.RelPos != 0 || col.ColPos < 0 || int(col.ColPos) >= len(cols) || cols[col.ColPos] == nil {
				valid = false
				return nil
			}
			names = append(names, cols[col.ColPos].Name)
		}
		return nil
	})
	return names, valid
}

// MODIFY and COPY's internal CREATE can bind the same generated SQL again.
// Keep the catalog's assignment semantics while using the freshly bound
// operand, whose column positions or input types may have changed.
func preserveLegacyTemporalGeneratedAssignment(ctx context.Context, source, bound *plan.GeneratedCol, src, dst []*ColDef) error {
	if !isTemporalBigIntAssignmentWrapper(bound.GetExpr()) ||
		source.GetOriginString() == "" ||
		source.IsStored != bound.IsStored {
		return nil
	}
	old := source.Expr.GetF()
	if !isCastOverload(source.Expr, 0) || old.SyntaxExplicitCast ||
		len(old.Args) != 2 || old.Args[0] == nil ||
		!isTemporalBigIntAssignment(old.Args[0].Typ, source.Expr.Typ) {
		return nil
	}
	if source.OriginString != bound.OriginString {
		before, ok := generatedOperandSQL(ctx, source.OriginString)
		after, valid := generatedOperandSQL(ctx, bound.OriginString)
		if !ok || !valid || before != after {
			return nil
		}
		oldRefs, oldOK := generatedReferences(old.Args[0], src)
		newRefs, newOK := generatedReferences(bound.Expr.GetF().Args[0], dst)
		if !oldOK || !newOK || len(oldRefs) == 0 || !slices.Equal(oldRefs, newRefs) {
			return nil
		}
	}
	expr, err := makePlan2CastExpr(ctx, bound.Expr.GetF().Args[0], bound.Expr.Typ)
	if err != nil {
		return err
	}
	bound.Expr = expr
	return nil
}

// isNewDDLLiteralDefaultConversionError reports whether a binding failure of a
// bare literal DEFAULT authored as new DDL belongs to the literal's
// conversion domain and must surface as ER_INVALID_DEFAULT (#31894). MySQL's
// prepare_default_value clears the inner conversion error and reports the
// invalid default; only bad-value (ErrInvalidArg) and out-of-range
// (ErrOutOfRange) codes map. OOM/context/protocol/bind/internal failures keep
// their owners, expression defaults keep the raw error, and hex/bit literals
// keep their dedicated admission guards by ValType exclusion.
func isNewDDLLiteralDefaultConversionError(
	purpose defaultExprBindingPurpose,
	semanticExpr tree.Expr,
	expressionDefault bool,
	err error,
) bool {
	if purpose != defaultExprForDDL || expressionDefault {
		return false
	}
	num, ok := bareLiteralWithOptionalSign(semanticExpr)
	if !ok {
		return false
	}
	switch num.ValType {
	case tree.P_int64, tree.P_uint64, tree.P_float64, tree.P_decimal, tree.P_char:
	default:
		return false
	}
	return moerr.IsMoErrCode(err, moerr.ErrInvalidArg) ||
		moerr.IsMoErrCode(err, moerr.ErrOutOfRange)
}

// bareLiteralWithOptionalSign recognizes a literal and a single leading SQL
// sign. Callers choose whether parentheses are meaningful in their context.
func bareLiteralWithOptionalSign(semanticExpr tree.Expr) (*tree.NumVal, bool) {
	switch expr := semanticExpr.(type) {
	case *tree.NumVal:
		return expr, true
	case *tree.UnaryExpr:
		if expr.Op == tree.UNARY_MINUS || expr.Op == tree.UNARY_PLUS {
			if num, ok := expr.Expr.(*tree.NumVal); ok {
				return num, true
			}
		}
	}
	return nil, false
}

// bareExactPlainDecimalIntegerDefault recognizes only the literal shape fixed
// by #33594. In particular, this is a lexical zero-fraction check, not a
// float64 conversion: exponents, strings, expressions and every nonintegral
// value keep their existing owners and admission policies.
func bareExactPlainDecimalIntegerDefault(typ plan.Type, semanticExpr tree.Expr) bool {
	if !types.T(typ.Id).IsInteger() {
		return false
	}
	num, ok := bareLiteralWithOptionalSign(semanticExpr)
	if !ok || (num.ValType != tree.P_decimal && num.ValType != tree.P_float64) {
		return false
	}
	literal := num.String()
	if !isPlainDecimalLiteral(literal) {
		return false
	}
	dot := strings.IndexByte(literal, '.')
	if dot < 0 {
		return false
	}
	for i := dot + 1; i < len(literal); i++ {
		if literal[i] != '0' {
			return false
		}
	}
	return true
}

// bareSignedDecimalCharFamilyDefault reports whether a DEFAULT source is a
// bare signed plain-decimal literal (a single leading unary minus or unary
// plus over a NumVal, the form the parser emits for unparenthesized signed
// decimal literals) written into a CHAR/VARCHAR destination. Only this shape
// is broken by the destination type driving the literal bind: signed integers
// survive because their text parses back, scientific floats never take the
// text path, string literals keep their own domain, and non-CHAR/VARCHAR
// destinations keep their existing owners.
func bareSignedDecimalCharFamilyDefault(typ plan.Type, semanticExpr tree.Expr) bool {
	if typ.Id != int32(types.T_char) && typ.Id != int32(types.T_varchar) {
		return false
	}
	unary, ok := semanticExpr.(*tree.UnaryExpr)
	if !ok || (unary.Op != tree.UNARY_MINUS && unary.Op != tree.UNARY_PLUS) {
		return false
	}
	num, ok := unary.Expr.(*tree.NumVal)
	if !ok {
		return false
	}
	if num.ValType == tree.P_decimal {
		return true
	}
	// The MySQL dialect parser labels plain decimal literal text P_float64;
	// bindNumVal routes it back to the exact decimal domain through
	// isPlainDecimalLiteral, which is the path the narrow CHAR/VARCHAR
	// destination type breaks. Scientific notation keeps its working float
	// path and stays out.
	return num.ValType == tree.P_float64 && isPlainDecimalLiteral(num.String())
}

// newDDLNumericLiteralDefaultExceedsCharWidth reports whether the converted
// value of a bare numeric DEFAULT exceeds the destination CHAR/VARCHAR width
// (#31860). The untruncated converted text is recovered from real SQL value
// semantics: the same declaration is bound against an unbounded width of the
// destination family and folded, so signs, exponents and decimal scale count
// as stored characters rather than source SQL text. The persisted
// verification and legacy-zero purposes never call this admission: historical
// catalogs keep the defaults the older trees admitted.
func newDDLNumericLiteralDefaultExceedsCharWidth(
	bindCtx context.Context,
	proc *process.Process,
	typ plan.Type,
	semanticExpr tree.Expr,
	expressionDefault bool,
) bool {
	if typ.Id != int32(types.T_char) && typ.Id != int32(types.T_varchar) {
		return false
	}
	if expressionDefault || proc == nil {
		return false
	}
	num, ok := bareLiteralWithOptionalSign(semanticExpr)
	if !ok {
		return false
	}
	switch num.ValType {
	case tree.P_int64, tree.P_uint64, tree.P_float64, tree.P_decimal:
	default:
		return false
	}
	// The probe must not truncate the converted text before it is measured:
	// any width-capped probe clips every wider literal to that cap, so at a
	// maximum-width destination — the exact boundary this admission must
	// decide — the clip equals the destination width and the wider value is
	// silently admitted as a stored prefix. Numeric-to-text conversion is
	// family-independent — only the width cap differs — so both destination
	// families measure their converted text through the unbounded TEXT
	// family's identical real cast, which has no capacity to clip.
	probe := plan.Type{Id: int32(types.T_text)}
	probeBinder := NewDefaultBinder(bindCtx, nil, nil, probe, nil)
	if bareSignedDecimalCharFamilyDefault(typ, semanticExpr) {
		probeBinder.baseBinder.suppressDefaultValueBindType = true
	}
	probeExpr, err := probeBinder.bindPersistedExpr(semanticExpr, 0, false)
	if err != nil {
		// The authoring flow owns the verdict when the probe cannot decide;
		// the admission never introduces a new failure mode.
		return false
	}
	// Binding is not destination conversion for every numeric literal form:
	// uint64 and scientific float64 bind as raw numeric literals whose folded
	// GetSval is empty, and a signed decimal binds numerically once the
	// destination bind type is suppressed. Route the bound value through the
	// real cast owner so the measured text is the untruncated converted value
	// the destination would store, never the SQL source text.
	probeExpr, err = appendCastBeforeExpr(bindCtx, probeExpr, probe)
	if err != nil {
		return false
	}
	folded, err := ConstantFold(batch.EmptyForConstFoldBatch, probeExpr, proc, false, true)
	if err != nil {
		return false
	}
	lit := folded.GetLit()
	if lit == nil || lit.Isnull {
		return false
	}
	if folded.Typ.Id != int32(types.T_char) && folded.Typ.Id != int32(types.T_varchar) &&
		folded.Typ.Id != int32(types.T_text) {
		// The probe measures real destination text only; a non-string fold
		// means the conversion did not happen and the authoring flow keeps
		// the verdict.
		return false
	}
	return len([]rune(lit.GetSval())) > int(typ.Width)
}

func mapDDLAssignmentCastError(ctx context.Context, typ plan.Type, colName string, err error) error {
	if useSqlModeStringAssignmentCast(typ) &&
		moerr.IsMoErrCode(err, moerr.ErrInternal) {
		return moerr.NewErrInvalidDefault(ctx, colName)
	}
	return err
}

// validateUnsignedDecimalStrictConstantDefault is the shared DDL strict
// constant-validation boundary for attributed DECIMAL defaults (MEDIUMINT
// precedent, node-corrected): the raw target-free bound source is captured
// BEFORE the admission/assignment composition, and only a constant source
// (function.IsConstant(src, false)) is validated. The separate
// authoring-time STRICT validation composition — the strict admission entry
// selected by name over the source, wrapped by
// forceAssignmentCastExprWithName cast_strict — is force-evaluated in an
// isolated executor, so a non-strict authoring session cannot route the
// inner admission through its clip+warning branch. A domain (out-of-range)
// violation maps to ER_INVALID_DEFAULT; every other error keeps the owner's
// mapDDLAssignmentCastError outcome. Volatile or non-constant sources are
// never evaluated early, and unattributed destinations are unchanged (I4).
func validateUnsignedDecimalStrictConstantDefault(ctx context.Context, proc *process.Process, typ plan.Type, src *plan.Expr, colNameOrigin string) error {
	if src == nil || !isAttributedDecimalPlanType(typ) {
		return nil
	}
	// NULL-by-construction defaults (DEFAULT NULL, including the shape the
	// mo_sql replay carries) have no domain to validate.
	if unsignedDecimalNullIdentitySource(src) {
		return nil
	}
	if !function.IsConstant(src, false) {
		return nil
	}
	inner, err := forceUnsignedDecimalAdmissionExpr(ctx, DeepCopyExpr(src), typ, unsignedDecimalAdmissionStrictName, colNameOrigin)
	if err != nil {
		return err
	}
	strictExpr, err := forceAssignmentCastExprWithName(ctx, inner, typ, "cast_strict")
	if err != nil {
		return err
	}
	proc = processForBoundExpr(ctx, strictExpr, proc)
	executor, err := colexec.NewExpressionExecutor(proc, strictExpr)
	if err != nil {
		return err
	}
	_, err = executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	executor.Free()
	if err == nil {
		return nil
	}
	if moerr.IsMoErrCode(err, moerr.ErrOutOfRange) ||
		moerr.IsMoErrCode(err, moerr.ErrOutOfRangeValueForColumn) {
		// The strict admission rejects with the 1264 assignment vocabulary;
		// the DDL boundary keeps its own MySQL contract (ER_INVALID_DEFAULT).
		return moerr.NewErrInvalidDefault(ctx, colNameOrigin)
	}
	return mapDDLAssignmentCastError(ctx, typ, colNameOrigin, err)
}

// checkGeneratedExprReferences rejects variable references and auto-increment
// dependencies in generated-column expressions, including indirect references
// through earlier generated columns.
func checkGeneratedExprReferences(ctx context.Context, expr *plan.Expr, currentColName string, cols []*ColDef, visited map[int32]bool) error {
	if expr == nil {
		return nil
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		if int(e.Col.ColPos) >= len(cols) {
			return nil
		}
		refCol := cols[e.Col.ColPos]
		if refCol.Typ.AutoIncr {
			return moerr.NewInvalidInputf(ctx, "generated column '%s' cannot refer to auto-increment column", currentColName)
		}
		if refCol.GeneratedCol != nil && refCol.GeneratedCol.Expr != nil && !visited[e.Col.ColPos] {
			visited[e.Col.ColPos] = true
			return checkGeneratedExprReferences(ctx, refCol.GeneratedCol.Expr, currentColName, cols, visited)
		}
	case *plan.Expr_V:
		return moerr.NewInvalidInputf(ctx, "expression of generated column cannot refer to a variable")
	case *plan.Expr_P:
		return moerr.NewInvalidInputf(ctx, "expression of generated column cannot contain parameter marker")
	case *plan.Expr_F:
		for _, arg := range e.F.Args {
			if err := checkGeneratedExprReferences(ctx, arg, currentColName, cols, visited); err != nil {
				return err
			}
		}
	case *plan.Expr_List:
		for _, item := range e.List.List {
			if err := checkGeneratedExprReferences(ctx, item, currentColName, cols, visited); err != nil {
				return err
			}
		}
	}
	return nil
}

// checkExprForVolatileFunc walks a plan expression tree and reports an error
// if any function call is volatile or real-time related, which is not allowed
// in generated column expressions.
func checkExprForVolatileFunc(ctx context.Context, expr *plan.Expr) error {
	return checkSchemaExprForVolatileFunc(ctx, expr, false)
}

// Generated and CHECK expressions permit the ENUM/SET display conversions
// synthesized by their binders. Persisted replay also permits the historical
// RANDOM_BYTES declarations in those two expression kinds.
func checkSchemaExprForVolatileFunc(ctx context.Context, expr *plan.Expr, generatedOrCheck bool) error {
	if expr == nil {
		return nil
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_F:
		if _, injected := binderInjectedMySQLSpecialTypeDisplayRef(expr); !(generatedOrCheck && injected) {
			ov, exists := function.GetFunctionByIdWithoutError(e.F.Func.Obj)
			if exists && (ov.IsVolatile() || ov.IsRealTimeRelated()) {
				id, _ := function.DecodeOverloadID(e.F.Func.Obj)
				if !generatedOrCheck || id != function.RANDOM_BYTES || ctx.Value(legacyTableExpressionReplayKey{}) == nil {
					return moerr.NewInvalidInputf(ctx,
						"expression of generated column cannot refer to a non-deterministic function '%s'", e.F.Func.ObjName)
				}
			}
		}
		for _, arg := range e.F.Args {
			if err := checkSchemaExprForVolatileFunc(ctx, arg, generatedOrCheck); err != nil {
				return err
			}
		}
	case *plan.Expr_List:
		for _, item := range e.List.List {
			if err := checkSchemaExprForVolatileFunc(ctx, item, generatedOrCheck); err != nil {
				return err
			}
		}
	case *plan.Expr_Lit, *plan.Expr_Max, *plan.Expr_Vec:
		// Leaf nodes – nothing to recurse into.
	}
	return nil
}

// validateNoForwardGenRef checks that a generated column expression does not
// reference another generated column that is defined after it in the CREATE TABLE
// statement. Forward references to base (non-generated) columns are allowed.
func validateNoForwardGenRef(ctx context.Context, expr *plan.Expr, currentIdx int, allCols []*ColDef, isGenerated []bool) error {
	if expr == nil {
		return nil
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		refIdx := int(e.Col.ColPos)
		if refIdx > currentIdx && refIdx < len(isGenerated) && isGenerated[refIdx] {
			return moerr.NewInvalidInputf(ctx,
				"generated column '%s' cannot refer to generated column '%s' defined later",
				allCols[currentIdx].Name, allCols[refIdx].Name)
		}
	case *plan.Expr_F:
		for _, arg := range e.F.Args {
			if err := validateNoForwardGenRef(ctx, arg, currentIdx, allCols, isGenerated); err != nil {
				return err
			}
		}
	case *plan.Expr_List:
		for _, item := range e.List.List {
			if err := validateNoForwardGenRef(ctx, item, currentIdx, allCols, isGenerated); err != nil {
				return err
			}
		}
	case *plan.Expr_Lit, *plan.Expr_Max, *plan.Expr_Vec:
		// Leaf nodes – nothing to recurse into.
	}
	return nil
}

// validateDefaultColumnDependencies validates the references persisted in
// expression defaults.  Defaults are evaluated per row, so a reference to a
// generated or auto-increment column is not a stable input.  The dependency
// graph also has to be acyclic; otherwise DML expansion would recurse forever
// (and, more importantly, the schema would have no defined row value).
func validateDefaultColumnDependencies(ctx context.Context, cols []*ColDef) error {
	state := make([]uint8, len(cols)) // 0=unvisited, 1=visiting, 2=done
	var visit func(int) error
	visit = func(colIdx int) error {
		if colIdx < 0 || colIdx >= len(cols) || cols[colIdx] == nil {
			return moerr.NewInvalidInput(ctx, "default expression references an invalid column")
		}
		switch state[colIdx] {
		case 1:
			return moerr.NewInvalidInputf(ctx,
				"default expression for column '%s' has a circular dependency",
				cols[colIdx].Name)
		case 2:
			return nil
		}
		state[colIdx] = 1
		col := cols[colIdx]
		if col.Default != nil && col.Default.Expr != nil {
			for _, refIdx := range collectRefColPos(col.Default.Expr) {
				ref := int(refIdx)
				if ref < 0 || ref >= len(cols) || cols[ref] == nil {
					return moerr.NewInvalidInputf(ctx,
						"default expression for column '%s' references an invalid column position %d",
						col.Name, ref)
				}
				refCol := cols[ref]
				if ref == colIdx {
					return moerr.NewInvalidInputf(ctx,
						"default expression for column '%s' cannot refer to itself",
						col.Name)
				}
				if refCol.GeneratedCol != nil {
					return moerr.NewInvalidInputf(ctx,
						"default expression for column '%s' cannot refer to generated column '%s'",
						col.Name, refCol.Name)
				}
				if refCol.Typ.AutoIncr {
					return moerr.NewInvalidInputf(ctx,
						"default expression for column '%s' cannot refer to auto-increment column '%s'",
						col.Name, refCol.Name)
				}
				if refCol.Default != nil && refCol.Default.Expr != nil {
					if err := visit(ref); err != nil {
						return err
					}
					if ref > colIdx && isExpressionDefault(refCol.Default) {
						return moerr.NewInvalidInputf(ctx,
							"default expression for column '%s' cannot refer to column '%s' defined after it when that column has an expression default",
							col.Name, refCol.Name)
					}
				}
			}
		}
		state[colIdx] = 2
		return nil
	}

	for i, col := range cols {
		if col == nil || col.Default == nil || col.Default.Expr == nil {
			continue
		}
		if err := visit(i); err != nil {
			return err
		}
	}
	return nil
}

// isExpressionDefault distinguishes an expression default from a plain
// literal default in the persisted catalog metadata. Parentheses survive in
// OriginString when constant folding turns an expression into a literal;
// column references and non-literal roots cover expressions that remain as
// plan nodes. This lets us retain MySQL's forward-reference compatibility for
// ordinary base columns while rejecting a forward reference to another
// expression default.
func isExpressionDefault(def *plan.Default) bool {
	if def == nil {
		return false
	}
	if isGeneratedExpressionDefault(def) || len(collectRefColPos(def.Expr)) > 0 {
		return true
	}
	if def.Expr == nil {
		return false
	}
	switch def.Expr.Expr.(type) {
	case *plan.Expr_Lit:
		return false
	default:
		// Non-literal roots (for example CURRENT_TIMESTAMP) remain expressions
		// even when the source syntax did not use an outer pair of parentheses.
		return true
	}
}

// defaultExprExpander replaces row-local ColRef(0, colIdx) references with
// the expression that supplies that column for the current DML row.  It is
// deliberately memoized: a chain such as c -> b -> a is expanded once per
// column, avoiding repeated tree growth when several defaults share a base
// column.  RelPos values other than zero belong to the surrounding plan and
// must remain untouched.
type defaultExprExpander struct {
	ctx      context.Context
	resolve  func(int32) (*plan.Expr, bool)
	state    map[int32]uint8
	memo     map[int32]*plan.Expr
	nodes    int
	maxNodes int
}

// A few planner-only callers still need expression inlining (for example,
// checks that are not attached to a writable projection). Keep those callers
// fail-fast when a malformed or adversarial dependency graph would otherwise
// produce an exponential protobuf tree. DML write paths use
// appendMaterializedExprProjections and do not depend on this limit.
const maxDefaultExpansionNodes = 1 << 20

// appendMaterializedExprProjections evaluates row-local expressions in dependency
// order. A PROJECT cannot safely read a sibling expression from the same
// projection: each sibling is evaluated against the child batch. Inlining a
// dependency therefore both duplicates work and re-evaluates volatile defaults
// (for example, b DEFAULT (a) where a DEFAULT (rand())). Keep one fixed-width
// row image and add a projection boundary for each dependency level. Independent
// expressions share a boundary, so a wide schema does not pay one full-width
// projection per materialized column. Every dependent expression then reads the
// already materialized value from the preceding boundary.
//
// projection contains one expression per output position. expressions maps a
// table-column position to the raw expression supplying that column, and order
// is the deterministic table-column order in which those expressions were
// collected. materialize marks the expressions that must be evaluated after the
// initial projection (normally defaults/generated columns containing local
// references). The helper preserves projection width and positions throughout,
// so downstream PRE_INSERT and index projections need only retag their column
// references to the returned tag.
func (builder *QueryBuilder) appendMaterializedExprProjections(
	nodeCtx *BindContext,
	childID int32,
	initialTag int32,
	projection []*plan.Expr,
	colIdxToProjPos map[int32]int32,
	expressions map[int32]*plan.Expr,
	materialize map[int32]bool,
	order []int32,
) (int32, int32, error) {
	// Keep the caller's map immutable. Some callers reuse the expression map to
	// build index/update projections after this function returns.
	materialized := make(map[int32]bool, len(materialize))
	for colIdx, needsStage := range materialize {
		if needsStage {
			materialized[colIdx] = true
		}
	}

	// A generated column can depend on a volatile default without having a
	// local reference itself. For example, a DEFAULT (rand()) and g AS (a+1)
	// would otherwise inline rand() into g and evaluate it twice. Detect that
	// dependency closure here, after all raw expressions (including generated
	// expressions) are known, so every DML entry point gets the same rule.
	// Only sort and inspect the full projection when at least one raw
	// expression contains a row-local reference. Ordinary INSERTs with literal
	// values/defaults still use this helper, but do not need the dependency
	// closure or its O(width log width) work.
	needsVolatileClosure := false
	for colIdx := range colIdxToProjPos {
		if raw, ok := expressions[colIdx]; ok && raw != nil && exprHasLocalColumnRef(raw) {
			needsVolatileClosure = true
			break
		}
	}
	var projectionColumns []int32
	if needsVolatileClosure {
		projectionColumns = make([]int32, 0, len(colIdxToProjPos))
		for colIdx := range colIdxToProjPos {
			projectionColumns = append(projectionColumns, colIdx)
		}
		sort.Slice(projectionColumns, func(i, j int) bool {
			left, right := colIdxToProjPos[projectionColumns[i]], colIdxToProjPos[projectionColumns[j]]
			if left == right {
				return projectionColumns[i] < projectionColumns[j]
			}
			return left < right
		})
		for _, colIdx := range projectionColumns {
			if materialized[colIdx] {
				continue
			}
			raw, ok := expressions[colIdx]
			if !ok || raw == nil {
				continue
			}
			if !exprHasLocalColumnRef(raw) {
				continue
			}
			needsStage, err := hasVolatileLocalDependency(
				builder.GetContext(), colIdx, expressions, materialized,
			)
			if err != nil {
				return 0, 0, err
			}
			if needsStage {
				materialized[colIdx] = true
			}
		}
	}

	materializationOrder := make([]int32, 0, len(materialized))
	ordered := make(map[int32]struct{}, len(materialized))
	appendOrder := func(colIdx int32) {
		if !materialized[colIdx] {
			return
		}
		if _, exists := ordered[colIdx]; exists {
			return
		}
		ordered[colIdx] = struct{}{}
		materializationOrder = append(materializationOrder, colIdx)
	}
	for _, colIdx := range order {
		appendOrder(colIdx)
	}
	// The volatile-closure pass can add columns that the caller did not know
	// needed a stage. Include all such columns in stable projection order.
	for _, colIdx := range projectionColumns {
		appendOrder(colIdx)
	}

	initial := DeepCopyExprList(projection)
	for colIdx := range materialized {
		projPos, ok := colIdxToProjPos[colIdx]
		raw, rawOK := expressions[colIdx]
		if !ok || projPos < 0 || int(projPos) >= len(initial) || !rawOK || raw == nil {
			return 0, 0, moerr.NewInvalidInputf(builder.GetContext(),
				"expression for column position %d cannot be materialized", colIdx)
		}
		// The value is filled by a later stage. A typed NULL keeps the initial
		// projection executable while preserving the target column metadata.
		nullExpr := makePlan2NullConstExprWithType()
		nullExpr.Typ = raw.Typ
		nullExpr.Typ.NotNullable = false
		initial[projPos] = nullExpr
	}
	for pos, expr := range initial {
		if expr == nil {
			return 0, 0, moerr.NewInternalErrorf(builder.GetContext(),
				"nil expression at projection position %d", pos)
		}
	}

	currentID := builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		ProjectList: initial,
		Children:    []int32{childID},
		BindingTags: []int32{initialTag},
	}, nodeCtx)
	currentTag := initialTag
	currentProjection := initial
	// Compute the longest materialized dependency distance for each column.
	// Columns with the same distance can be evaluated against the same input
	// image: none of them may depend on another column in that group. Besides
	// reducing plan depth, this preserves the rule that every local reference
	// reads a value from an earlier projection boundary.
	state := make(map[int32]uint8, len(materialized))
	level := make(map[int32]int, len(materialized))
	var levelOf func(int32) (int, error)
	levelOf = func(colIdx int32) (int, error) {
		if !materialized[colIdx] {
			return -1, nil
		}
		switch state[colIdx] {
		case 1:
			return 0, moerr.NewInvalidInputf(builder.GetContext(),
				"expression has a circular dependency at column position %d", colIdx)
		case 2:
			return level[colIdx], nil
		}
		raw, ok := expressions[colIdx]
		if !ok || raw == nil {
			return 0, moerr.NewInvalidInputf(builder.GetContext(),
				"expression for column position %d is missing", colIdx)
		}
		state[colIdx] = 1
		columnLevel := 0
		for _, refIdx := range collectRefColPos(raw) {
			if _, mapped := colIdxToProjPos[refIdx]; !mapped {
				return 0, moerr.NewInvalidInputf(builder.GetContext(),
					"expression for column position %d references unavailable column position %d",
					colIdx, refIdx)
			}
			if !materialized[refIdx] {
				continue
			}
			refLevel, err := levelOf(refIdx)
			if err != nil {
				return 0, err
			}
			if refLevel+1 > columnLevel {
				columnLevel = refLevel + 1
			}
		}
		state[colIdx] = 2
		level[colIdx] = columnLevel
		return columnLevel, nil
	}

	maxLevel := -1
	for _, colIdx := range materializationOrder {
		columnLevel, err := levelOf(colIdx)
		if err != nil {
			return 0, 0, err
		}
		if columnLevel > maxLevel {
			maxLevel = columnLevel
		}
	}
	levels := make([][]int32, maxLevel+1)
	for _, colIdx := range materializationOrder {
		levels[level[colIdx]] = append(levels[level[colIdx]], colIdx)
	}

	for _, columns := range levels {
		stage := make([]*plan.Expr, len(currentProjection))
		for pos, expr := range currentProjection {
			stage[pos] = GetColExpr(expr.Typ, currentTag, int32(pos))
		}
		for _, colIdx := range columns {
			raw := expressions[colIdx]
			rewritten, err := rewriteLocalRefsToProjection(builder.GetContext(), raw, currentTag, colIdxToProjPos)
			if err != nil {
				return 0, 0, err
			}
			stage[colIdxToProjPos[colIdx]] = rewritten
		}
		nextTag := builder.genNewBindTag()
		currentID = builder.appendNode(&plan.Node{
			NodeType:    plan.Node_PROJECT,
			ProjectList: stage,
			Children:    []int32{currentID},
			BindingTags: []int32{nextTag},
		}, nodeCtx)
		currentTag = nextTag
		currentProjection = stage
	}
	return currentID, currentTag, nil
}

// hasVolatileLocalDependency reports whether expr depends on a non-foldable
// expression through the local table-column namespace. It follows raw
// expressions rather than expanded copies, so the check is linear in the
// dependency graph and cannot recreate the exponential planner tree that the
// materialization boundary is intended to avoid.
func hasVolatileLocalDependency(
	ctx context.Context,
	colIdx int32,
	expressions map[int32]*plan.Expr,
	materialized map[int32]bool,
) (bool, error) {
	state := make(map[int32]uint8)
	memo := make(map[int32]bool)
	var visit func(int32) (bool, error)
	visit = func(current int32) (bool, error) {
		if value, ok := memo[current]; ok {
			return value, nil
		}
		if state[current] == 1 {
			return false, moerr.NewInvalidInputf(ctx,
				"expression has a circular dependency at column position %d", current)
		}
		expr, ok := expressions[current]
		if !ok || expr == nil {
			return false, moerr.NewInvalidInputf(ctx,
				"expression for column position %d references unavailable expression", current)
		}
		state[current] = 1
		if containsVolatileFunction(expr) {
			state[current] = 2
			memo[current] = true
			return true, nil
		}
		for _, refIdx := range collectRefColPos(expr) {
			if materialized[refIdx] {
				state[current] = 2
				memo[current] = true
				return true, nil
			}
			if _, exists := expressions[refIdx]; !exists {
				return false, moerr.NewInvalidInputf(ctx,
					"expression for column position %d references unavailable column position %d",
					current, refIdx)
			}
			needsStage, err := visit(refIdx)
			if err != nil {
				return false, err
			}
			if needsStage {
				state[current] = 2
				memo[current] = true
				return true, nil
			}
		}
		state[current] = 2
		memo[current] = false
		return false, nil
	}
	return visit(colIdx)
}

// rewriteLocalRefsToProjection makes a single expression read the current
// materialized row image. Outer references (RelPos != 0) are intentionally
// untouched; only the default/generated-column local namespace is remapped.
func rewriteLocalRefsToProjection(
	ctx context.Context,
	expr *plan.Expr,
	tag int32,
	colIdxToProjPos map[int32]int32,
) (*plan.Expr, error) {
	ret := DeepCopyExpr(expr)
	var rewrite func(*plan.Expr) error
	rewrite = func(node *plan.Expr) error {
		if node == nil {
			return nil
		}
		switch impl := node.Expr.(type) {
		case *plan.Expr_Col:
			if impl.Col == nil || impl.Col.RelPos != 0 {
				return nil
			}
			projPos, ok := colIdxToProjPos[impl.Col.ColPos]
			if !ok {
				return moerr.NewInvalidInputf(ctx,
					"local expression references unavailable column position %d", impl.Col.ColPos)
			}
			name := impl.Col.Name
			node.Expr = &plan.Expr_Col{Col: &plan.ColRef{
				RelPos: tag,
				ColPos: projPos,
				Name:   name,
			}}
		case *plan.Expr_F:
			for _, arg := range impl.F.Args {
				if err := rewrite(arg); err != nil {
					return err
				}
			}
		case *plan.Expr_List:
			for _, item := range impl.List.List {
				if err := rewrite(item); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := rewrite(ret); err != nil {
		return nil, err
	}
	return ret, nil
}

func newDefaultExprExpander(ctx context.Context, resolve func(int32) (*plan.Expr, bool)) *defaultExprExpander {
	return &defaultExprExpander{
		ctx:      ctx,
		resolve:  resolve,
		state:    make(map[int32]uint8),
		memo:     make(map[int32]*plan.Expr),
		maxNodes: maxDefaultExpansionNodes,
	}
}

func (e *defaultExprExpander) expandColumn(colIdx int32) (*plan.Expr, error) {
	switch e.state[colIdx] {
	case 1:
		return nil, moerr.NewInvalidInputf(e.ctx,
			"default expression has a circular dependency at column position %d", colIdx)
	case 2:
		return e.copyExpandedExpr(e.memo[colIdx])
	}
	raw, ok := e.resolve(colIdx)
	if !ok || raw == nil {
		return nil, nil
	}
	e.state[colIdx] = 1
	expanded, err := e.expandExpr(raw)
	if err != nil {
		return nil, err
	}
	e.state[colIdx] = 2
	e.memo[colIdx] = expanded
	return e.copyExpandedExpr(expanded)
}

func (e *defaultExprExpander) expandExpr(expr *plan.Expr) (*plan.Expr, error) {
	if expr == nil {
		return nil, nil
	}
	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col:
		if err := e.consumeNode(); err != nil {
			return nil, err
		}
		if impl.Col == nil || impl.Col.RelPos != 0 {
			return DeepCopyExpr(expr), nil
		}
		raw, ok := e.resolve(impl.Col.ColPos)
		if !ok || raw == nil {
			return DeepCopyExpr(expr), nil
		}
		return e.expandColumn(impl.Col.ColPos)
	case *plan.Expr_F:
		if err := e.consumeNode(); err != nil {
			return nil, err
		}
		ret := &plan.Expr{Typ: expr.Typ, Expr: &plan.Expr_F{F: &plan.Function{}}}
		*ret.GetF() = *impl.F
		ret.GetF().Args = make([]*plan.Expr, len(impl.F.Args))
		ret.GetF().AggConfig = DeepCopyAggregateConfig(impl.F.AggConfig)
		retFunc := ret.GetF()
		for i, arg := range impl.F.Args {
			child, err := e.expandExpr(arg)
			if err != nil {
				return nil, err
			}
			retFunc.Args[i] = child
		}
		return ret, nil
	case *plan.Expr_List:
		if err := e.consumeNode(); err != nil {
			return nil, err
		}
		ret := &plan.Expr{Typ: expr.Typ, Expr: &plan.Expr_List{List: &plan.ExprList{}}}
		retList := ret.GetList()
		retList.List = make([]*plan.Expr, len(impl.List.List))
		for i, item := range impl.List.List {
			child, err := e.expandExpr(item)
			if err != nil {
				return nil, err
			}
			retList.List[i] = child
		}
		return ret, nil
	default:
		if err := e.consumeTree(expr); err != nil {
			return nil, err
		}
		return DeepCopyExpr(expr), nil
	}
}

func (e *defaultExprExpander) consumeNode() error {
	if err := e.ctx.Err(); err != nil {
		return err
	}
	if e.nodes >= e.maxNodes {
		return moerr.NewInvalidInput(e.ctx,
			"default expression expansion exceeds the planner limit")
	}
	e.nodes++
	return nil
}

func (e *defaultExprExpander) consumeTree(expr *plan.Expr) error {
	if expr == nil {
		return nil
	}
	if err := e.consumeNode(); err != nil {
		return err
	}
	switch impl := expr.Expr.(type) {
	case *plan.Expr_F:
		for _, arg := range impl.F.Args {
			if err := e.consumeTree(arg); err != nil {
				return err
			}
		}
	case *plan.Expr_List:
		for _, item := range impl.List.List {
			if err := e.consumeTree(item); err != nil {
				return err
			}
		}
	}
	return nil
}

func (e *defaultExprExpander) copyExpandedExpr(expr *plan.Expr) (*plan.Expr, error) {
	if err := e.consumeTree(expr); err != nil {
		return nil, err
	}
	return DeepCopyExpr(expr), nil
}

func expandDefaultExprWithColumnExprs(
	ctx context.Context,
	expr *plan.Expr,
	columnExprs map[int32]*plan.Expr,
) (*plan.Expr, error) {
	expander := newDefaultExprExpander(ctx, func(colIdx int32) (*plan.Expr, bool) {
		expr, ok := columnExprs[colIdx]
		return expr, ok
	})
	return expander.expandExpr(expr)
}

// expandDefaultExprsInValueScan resolves row-local default references in a
// VALUES rowset.  The rowset is column-major, so defaults are expanded one row
// at a time without constructing a second full-width row matrix.  That keeps
// the extra memory bounded by the expression dependency chain rather than by
// (number of rows * number of table columns).
func expandDefaultExprsInValueScan(
	ctx context.Context,
	tableDef *TableDef,
	inputColumns []string,
	rowsetData *plan.RowsetData,
) error {
	if tableDef == nil || rowsetData == nil || len(inputColumns) == 0 {
		return nil
	}
	inputToTable := make(map[int]int, len(inputColumns))
	tableToInput := make(map[int32]int32, len(inputColumns))
	for inputPos, name := range inputColumns {
		tablePos, ok := tableDef.Name2ColIndex[name]
		if !ok {
			for i, col := range tableDef.Cols {
				if col != nil && strings.EqualFold(col.Name, name) {
					tablePos = int32(i)
					ok = true
					break
				}
			}
		}
		if !ok || tablePos < 0 || int(tablePos) >= len(tableDef.Cols) {
			return moerr.NewInvalidInputf(ctx, "insert column '%s' does not exist", name)
		}
		inputToTable[inputPos] = int(tablePos)
		if _, exists := tableToInput[tablePos]; exists {
			return moerr.NewInvalidInputf(ctx, "insert column '%s' is specified more than once", name)
		}
		tableToInput[tablePos] = int32(inputPos)
	}
	rowCount := int(rowsetData.RowCount)
	for row := 0; row < rowCount; row++ {
		// Most VALUES statements contain only constants or parameters.  Check
		// the current row before allocating the dependency map; local
		// references are only produced by DEFAULT (and by REPLACE's
		// DEFAULT-like binder).
		needsExpansion := false
		for inputPos := range inputToTable {
			if inputPos >= len(rowsetData.Cols) || rowsetData.Cols[inputPos] == nil ||
				row >= len(rowsetData.Cols[inputPos].Data) || rowsetData.Cols[inputPos].Data[row] == nil ||
				rowsetData.Cols[inputPos].Data[row].Expr == nil {
				return moerr.NewInvalidInputf(ctx, "invalid VALUES rowset at row %d", row+1)
			}
			if exprHasLocalColumnRef(rowsetData.Cols[inputPos].Data[row].Expr) {
				needsExpansion = true
			}
		}
		if !needsExpansion {
			continue
		}

		raw := make(map[int32]*plan.Expr, len(inputToTable))
		for inputPos, tablePos := range inputToTable {
			raw[int32(tablePos)] = rowsetData.Cols[inputPos].Data[row].Expr
		}

		defaultExprs := make(map[int32]*plan.Expr, len(tableDef.Cols))
		var resolveErr error
		expander := newDefaultExprExpander(ctx, func(colIdx int32) (*plan.Expr, bool) {
			// Values supplied by this row already have an executable vector
			// position. Keep their local reference intact so the VALUE_SCAN
			// operator can read the materialized source value instead of replaying
			// a volatile expression (a DEFAULT (a) chain is the canonical case).
			if _, ok := raw[colIdx]; ok {
				return nil, false
			}
			if colIdx < 0 || int(colIdx) >= len(tableDef.Cols) || tableDef.Cols[colIdx] == nil {
				return nil, false
			}
			if expr, ok := defaultExprs[colIdx]; ok {
				return expr, true
			}
			expr, err := getDefaultExpr(ctx, tableDef.Cols[colIdx], tableDef.DbName)
			if err != nil {
				resolveErr = err
				return nil, false
			}
			defaultExprs[colIdx] = expr
			return expr, true
		})

		for inputPos, tablePos := range inputToTable {
			rowExpr := raw[int32(tablePos)]
			if !exprHasLocalColumnRef(rowExpr) {
				continue
			}
			expr, err := expander.expandExpr(rowExpr)
			if err != nil {
				return err
			}
			if resolveErr != nil {
				return resolveErr
			}
			if err := remapValueScanLocalRefs(ctx, expr, tableToInput); err != nil {
				return err
			}
			rowsetData.Cols[inputPos].Data[row].Expr = expr
		}
	}
	return nil
}

// valueScanColumnsWithDefaultDependencies returns the input columns plus any
// target-table columns required by row-local expressions in the VALUES rowset.
// VALUE_SCAN owns the row image used to evaluate those expressions.  Keeping
// an omitted dependency in that image is important for volatile defaults:
//
//	a DEFAULT (rand()), b DEFAULT (a), INSERT INTO t(b) VALUES (DEFAULT)
//
// must evaluate rand() once and let both stored columns observe that value.
// The closure follows persisted default expressions transitively and emits
// newly discovered columns in deterministic first-reference order.
func valueScanColumnsWithDefaultDependencies(
	ctx context.Context,
	tableDef *TableDef,
	inputColumns []string,
	rowsetData *plan.RowsetData,
) ([]string, error) {
	if tableDef == nil {
		return append([]string(nil), inputColumns...), nil
	}
	columns := append([]string(nil), inputColumns...)
	tableToInput := make(map[int32]struct{}, len(columns))
	for _, name := range columns {
		pos, ok := tableDef.Name2ColIndex[name]
		if !ok {
			for i, col := range tableDef.Cols {
				if col != nil && strings.EqualFold(col.Name, name) {
					pos = int32(i)
					ok = true
					break
				}
			}
		}
		if !ok || pos < 0 || int(pos) >= len(tableDef.Cols) || tableDef.Cols[pos] == nil {
			return nil, moerr.NewInvalidInputf(ctx,
				"insert column '%s' does not exist", name)
		}
		if _, duplicate := tableToInput[pos]; duplicate {
			return nil, moerr.NewInvalidInputf(ctx,
				"insert column '%s' is specified more than once", name)
		}
		tableToInput[pos] = struct{}{}
	}

	refs := make([]int32, 0)
	if rowsetData != nil {
		for _, col := range rowsetData.Cols {
			if col == nil {
				continue
			}
			for _, row := range col.Data {
				if row != nil {
					refs = append(refs, collectRefColPos(row.Expr)...)
				}
			}
		}
	}
	for next := 0; next < len(refs); next++ {
		ref := refs[next]
		if ref < 0 || int(ref) >= len(tableDef.Cols) || tableDef.Cols[ref] == nil {
			return nil, moerr.NewInvalidInputf(ctx,
				"VALUES expression references invalid column position %d", ref)
		}
		if _, present := tableToInput[ref]; !present {
			col := tableDef.Cols[ref]
			if col.GeneratedCol != nil {
				return nil, moerr.NewInvalidInputf(ctx,
					"VALUES expression cannot depend on generated column '%s'", col.Name)
			}
			if col.Typ.AutoIncr {
				return nil, moerr.NewInvalidInputf(ctx,
					"VALUES expression cannot depend on auto-increment column '%s'", col.Name)
			}
			tableToInput[ref] = struct{}{}
			columns = append(columns, col.Name)
			// A nullable ordinary column may have no persisted Default metadata
			// (older catalogs and synthetic plans are both allowed to omit it).
			// Its implicit default is NULL; do not dereference the absent metadata
			// while discovering the dependency closure.
			if col.Default != nil {
				refs = append(refs, collectRefColPos(col.Default.GetExpr())...)
			}
		}
	}
	return columns, nil
}

func exprHasLocalColumnRef(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col:
		return impl.Col != nil && impl.Col.RelPos == 0
	case *plan.Expr_F:
		for _, arg := range impl.F.Args {
			if exprHasLocalColumnRef(arg) {
				return true
			}
		}
	case *plan.Expr_List:
		for _, item := range impl.List.List {
			if exprHasLocalColumnRef(item) {
				return true
			}
		}
	}
	return false
}

// remapValueScanLocalRefs changes table-column positions in a VALUES expression
// to positions in the synthetic VALUE_SCAN batch. INSERT permits an explicit
// column list in any order (for example, INSERT INTO t(b, a) ...), while the
// rowset vectors follow that input order. References retained for supplied
// values therefore must use the input position, not the physical table
// position. References to omitted columns are expanded away before this pass.
func remapValueScanLocalRefs(
	ctx context.Context,
	expr *plan.Expr,
	tableToInput map[int32]int32,
) error {
	if expr == nil {
		return nil
	}
	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col:
		if impl.Col == nil || impl.Col.RelPos != 0 {
			return nil
		}
		inputPos, ok := tableToInput[impl.Col.ColPos]
		if !ok {
			return moerr.NewInvalidInputf(ctx,
				"VALUES expression references unavailable column position %d", impl.Col.ColPos)
		}
		impl.Col.ColPos = inputPos
	case *plan.Expr_F:
		for _, arg := range impl.F.Args {
			if err := remapValueScanLocalRefs(ctx, arg, tableToInput); err != nil {
				return err
			}
		}
	case *plan.Expr_List:
		for _, item := range impl.List.List {
			if err := remapValueScanLocalRefs(ctx, item, tableToInput); err != nil {
				return err
			}
		}
	}
	return nil
}

// remapGeneratedColExpr rewrites ColRef positions in a generated column expression
// for use in INSERT/UPDATE projections. The stored expression has ColRef(0, colIdx)
// inlineGeneratedColExpr replaces ColRef(0, colIdx) in a generated column expression
// with a deep copy of the corresponding expression from projList1.
// colIdxToProjPos maps tableDef column index → projList1 position.
// This is used in INSERT to compute the generated value in projList1 directly.
func inlineGeneratedColExpr(expr *plan.Expr, colIdxToProjPos map[int32]int32, projList1 []*plan.Expr) {
	if expr == nil {
		return
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		if e.Col.RelPos == 0 {
			if projPos, ok := colIdxToProjPos[e.Col.ColPos]; ok {
				if int(projPos) < len(projList1) {
					src := DeepCopyExpr(projList1[projPos])
					expr.Expr = src.Expr
					expr.Typ = src.Typ
				}
			}
		}
	case *plan.Expr_F:
		for _, arg := range e.F.Args {
			inlineGeneratedColExpr(arg, colIdxToProjPos, projList1)
		}
	case *plan.Expr_List:
		for _, item := range e.List.List {
			inlineGeneratedColExpr(item, colIdxToProjPos, projList1)
		}
	}
}

// remapCTASColumnExprsToTableOrder normalizes expressions from the two
// independent CTAS input schemas. Explicit target definitions are bound
// against declaration order; inherited defaults on SELECT-only columns retain
// the SELECT output order. Treating every final column as if it came from the
// explicit declaration list can silently corrupt an inherited source default
// when target-only columns are prepended.
func remapCTASColumnExprsToTableOrder(
	tableCols, declarationCols, sourceCols []*ColDef,
) {
	if len(tableCols) == 0 {
		return
	}

	explicitNames := make(map[string]struct{}, len(declarationCols))
	for _, col := range declarationCols {
		if col != nil {
			explicitNames[strings.ToLower(col.Name)] = struct{}{}
		}
	}

	explicitOwners := make([]*ColDef, 0, len(declarationCols))
	sourceOwners := make([]*ColDef, 0, len(sourceCols))
	for _, col := range tableCols {
		if col == nil {
			continue
		}
		if _, ok := explicitNames[strings.ToLower(col.Name)]; ok {
			explicitOwners = append(explicitOwners, col)
		} else {
			sourceOwners = append(sourceOwners, col)
		}
	}

	remapColumnExprsToTableOrder(explicitOwners, declarationCols, tableCols)
	remapColumnExprsToTableOrder(sourceOwners, sourceCols, tableCols)
}

// remapColumnExprsToTableOrder remaps expressions owned by tableCols. The
// origin list supplies the coordinates used when those expressions were
// bound, while finalTableCols supplies the coordinates persisted in the
// resulting table. DEFAULT and generated expressions share the same row-local
// ColRef representation and therefore must be remapped together.
func remapColumnExprsToTableOrder(
	tableCols, originCols, finalTableCols []*ColDef,
) {
	if len(tableCols) == 0 || len(originCols) == 0 || len(finalTableCols) == 0 {
		return
	}

	finalPosByName := make(map[string]int, len(finalTableCols))
	for pos, col := range finalTableCols {
		if col != nil {
			finalPosByName[strings.ToLower(col.Name)] = pos
		}
	}
	originToFinal := make(map[int32]int32, len(originCols))
	for originPos, col := range originCols {
		if col == nil {
			continue
		}
		if finalPos, ok := finalPosByName[strings.ToLower(col.Name)]; ok {
			originToFinal[int32(originPos)] = int32(finalPos)
		}
	}
	remapColumnExprsByPosition(tableCols, originToFinal)
}

// remapColumnExprsByPosition applies a complete coordinate map to every
// row-local expression attached to the supplied columns.
func remapColumnExprsByPosition(cols []*ColDef, positions map[int32]int32) {
	if len(cols) == 0 || len(positions) == 0 {
		return
	}
	for _, col := range cols {
		if col == nil {
			continue
		}
		if col.Default != nil && col.Default.Expr != nil {
			remapGeneratedColExprPositions(col.Default.Expr, positions)
		}
		if col.GeneratedCol != nil && col.GeneratedCol.Expr != nil {
			remapGeneratedColExprPositions(col.GeneratedCol.Expr, positions)
		}
	}
}

func remapGeneratedColExprPositions(expr *plan.Expr, positions map[int32]int32) {
	if expr == nil {
		return
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		if e.Col != nil && e.Col.RelPos == 0 {
			if pos, ok := positions[e.Col.ColPos]; ok {
				e.Col.ColPos = pos
			}
		}
	case *plan.Expr_F:
		for _, arg := range e.F.Args {
			remapGeneratedColExprPositions(arg, positions)
		}
	case *plan.Expr_List:
		for _, item := range e.List.List {
			remapGeneratedColExprPositions(item, positions)
		}
	}
}

// applyGeneratedColumnAssignmentCast upgrades persisted legacy cast_strict
// wrappers to cast_assign and uses cast_ignore for INSERT/UPDATE IGNORE. This
// keeps generated-column assignment semantics compatible across catalog
// versions without rewriting catalog rows.
func (builder *QueryBuilder) applyGeneratedColumnAssignmentCast(expr *plan.Expr, isIgnore bool) (*plan.Expr, error) {
	if expr == nil {
		return expr, nil
	}
	f := expr.GetF()
	if alterCopyBinaryAssignment(builder.GetContext(), expr.Typ) {
		target := expr.Typ
		// Replace the persisted assignment wrapper, not a user-written
		// explicit CAST inside the expression. Validate its final value once.
		if f != nil && f.Func != nil && len(f.Args) > 0 &&
			IsAssignmentCastFamilyName(f.Func.ObjName) {
			expr = f.Args[0]
		}
		return builder.forceAssignmentCastExpr(expr, target, isIgnore)
	}
	if types.T(expr.Typ.Id).IsArray() && needsSameTypeAssignmentCast(expr.Typ) {
		// 旧目录中的生成列表达式可能没有赋值 CAST；执行新 DML 时补齐，
		// 已有的根 CAST 则继续复用，避免重复复制每个向量。
		if f != nil && f.Func != nil && f.Func.ObjName == "cast" {
			return expr, nil
		}
		return forceAssignmentCastExprWithName(builder.GetContext(), expr, expr.Typ, "cast")
	}
	if _, _, ok := matchUnsignedDecimalAssignmentComposition(expr); ok {
		// Attributed DECIMAL generated columns persist the admission
		// composition; re-police BOTH layers to the statement policy instead
		// of swapping only the outer wrapper.
		return rePoliceUnsignedDecimalAssignmentBoundary(
			builder.GetContext(), expr, isIgnore, builder.compCtx.GetProcess())
	}
	if f != nil && f.Func != nil &&
		(f.Func.ObjName == "cast_assign" || f.Func.ObjName == "cast_strict" || f.Func.ObjName == "cast_ignore") &&
		len(f.Args) > 0 {
		funcName := assignmentCastFunctionName(expr.Typ, isIgnore, builder.compCtx.GetProcess())
		return forceAssignmentCastExprWithName(builder.GetContext(), f.Args[0], expr.Typ, funcName)
	}
	if expr.Typ.Id == int32(types.T_blob) || expr.Typ.Id == int32(types.T_text) {
		return builder.forceAssignmentCastExpr(expr, expr.Typ, isIgnore)
	}
	return expr, nil
}

// substituteColRefsInExpr replaces ColRef(0, colIdx) in a generated column expression
// with the actual expressions from projList at offset+colIdx. This is used in UPDATE
// to inline referenced column values into the generated expression.
func substituteColRefsInExpr(expr *plan.Expr, projList []*plan.Expr, offset int32) *plan.Expr {
	if expr == nil {
		return nil
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		if e.Col.RelPos == 0 {
			pos := offset + e.Col.ColPos
			if int(pos) < len(projList) {
				return DeepCopyExpr(projList[pos])
			}
		}
		return expr
	case *plan.Expr_F:
		newArgs := make([]*plan.Expr, len(e.F.Args))
		for i, arg := range e.F.Args {
			newArgs[i] = substituteColRefsInExpr(arg, projList, offset)
		}
		return &plan.Expr{
			Typ: expr.Typ,
			Expr: &plan.Expr_F{
				F: &plan.Function{
					Func:        e.F.Func,
					Args:        newArgs,
					AggConfig:   DeepCopyAggregateConfig(e.F.AggConfig),
					ReturnTypes: DeepCopyTypeList(e.F.ReturnTypes),
					ValueIndex:  e.F.ValueIndex,
				},
			},
		}
	case *plan.Expr_List:
		newItems := make([]*plan.Expr, len(e.List.List))
		for i, item := range e.List.List {
			newItems[i] = substituteColRefsInExpr(item, projList, offset)
		}
		return &plan.Expr{
			Typ: expr.Typ,
			Expr: &plan.Expr_List{
				List: &plan.ExprList{List: newItems},
			},
		}
	default:
		return expr
	}
}

// collectRefColPos returns the ColPos of every base-table column reference
// (RelPos == 0) inside expr, e.g. the source columns of a generated column's
// definition expression.
func collectRefColPos(expr *plan.Expr) []int32 {
	if expr == nil {
		return nil
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		if e.Col != nil && e.Col.RelPos == 0 {
			return []int32{e.Col.ColPos}
		}
		return nil
	case *plan.Expr_F:
		var res []int32
		for _, arg := range e.F.Args {
			res = append(res, collectRefColPos(arg)...)
		}
		return res
	case *plan.Expr_List:
		var res []int32
		for _, item := range e.List.List {
			res = append(res, collectRefColPos(item)...)
		}
		return res
	default:
		return nil
	}
}

func isNullExpr(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	switch ef := expr.Expr.(type) {
	case *plan.Expr_Lit:
		return expr.Typ.Id == int32(types.T_any) && ef.Lit.Isnull
	default:
		return false
	}
}

func isNullAstExpr(expr tree.Expr) bool {
	if expr == nil {
		return false
	}
	v, ok := expr.(*tree.NumVal)
	return ok && v.ValType == tree.P_null
}

func convertValueIntoBool(name string, args []*Expr, isLogic bool) error {
	if !isLogic && (len(args) != 2 || (args[0].Typ.Id != int32(types.T_bool) && args[1].Typ.Id != int32(types.T_bool))) {
		return nil
	}
	for _, arg := range args {
		if arg.Typ.Id == int32(types.T_bool) {
			continue
		}
		switch ex := arg.Expr.(type) {
		case *plan.Expr_Lit:
			switch value := ex.Lit.Value.(type) {
			case *plan.Literal_I64Val:
				// In a comparison TRUE/FALSE are the integers 1/0 (MySQL), so
				// only 0 and 1 are the same value as a BOOL: `b = 2` must not
				// become `b = true`. Other literals keep the integer path,
				// which compares CAST(b AS BIGINT) with the literal.
				if !isLogic && value.I64Val != 0 && value.I64Val != 1 {
					continue
				}
				if value.I64Val == 0 {
					ex.Lit.Value = &plan.Literal_Bval{Bval: false}
				} else {
					ex.Lit.Value = &plan.Literal_Bval{Bval: true}
				}
				arg.Typ.Id = int32(types.T_bool)
			}
		}
	}
	return nil
}

func getFunctionObjRef(funcID int64, name string) *ObjectRef {
	return &ObjectRef{
		Obj:     funcID,
		ObjName: name,
	}
}

// getDefaultExprForAssignment restores a catalog default under the current
// statement policy. The column owns the byte limit, including for legacy
// expressions that lack an assignment wrapper or carry stale type widths.
// ownerDb is the database of the table owning the default; unqualified
// sequence functions inside it are pinned to that database.
func getDefaultExprForAssignment(ctx context.Context, col *plan.ColDef, ownerDb string, proc *process.Process, ignore bool) (*Expr, error) {
	expr, err := getDefaultExpr(ctx, col, ownerDb)
	if err != nil {
		return nil, err
	}
	if isAttributedDecimalPlanType(col.Typ) {
		// Attributed DECIMAL defaults persist the DDL-authored boundary
		// cast_assign(admission(src), target); replay it under the statement
		// policy. Unattributed shapes pass through byte-identically.
		return rePoliceUnsignedDecimalAssignmentBoundary(ctx, expr, ignore, proc)
	}
	if col.Typ.Id != int32(types.T_blob) && col.Typ.Id != int32(types.T_text) {
		return expr, nil
	}
	if lit := expr.GetLit(); lit != nil && lit.Isnull {
		return expr, nil
	}
	if f := expr.GetF(); f != nil && f.Func != nil && len(f.Args) > 0 &&
		(f.Func.ObjName == "cast_strict" || f.Func.ObjName == "cast_assign" || f.Func.ObjName == "cast_ignore") {
		// Replace only the persisted assignment boundary; ordinary explicit
		// CAST expressions inside the default retain their own semantics.
		expr = f.Args[0]
	}
	return forceAssignmentCastExprWithProcess(ctx, expr, col.Typ, ignore, proc, col.Name)
}

// getDefaultExpr restores a catalog default expression. ownerDb is the
// database of the table owning d; sequence functions referenced without a
// database are pinned to it so evaluation never resolves them in the caller's
// current database.
func getDefaultExpr(ctx context.Context, d *plan.ColDef, ownerDb string) (*Expr, error) {
	if d == nil {
		return nil, moerr.NewInvalidInput(ctx, "cannot resolve default value for a missing column definition")
	}
	if d.Default == nil {
		if d.Typ.NotNullable && !d.Typ.AutoIncr {
			return nil, moerr.NewInvalidInputf(ctx, "invalid default value for column '%s'", d.Name)
		}
		typ := d.Typ
		typ.NotNullable = false
		return plan.NewLiteralExpr(typ, &Const{Isnull: true}), nil
	}
	if !d.Default.NullAbility && d.Default.Expr == nil && !d.Typ.AutoIncr {
		return nil, moerr.NewInvalidInputf(ctx, "invalid default value for column '%s'", d.Name)
	}
	if d.Default.Expr == nil {
		typ := d.Typ
		typ.NotNullable = false
		return plan.NewLiteralExpr(typ, &Const{
			Isnull: true,
		}), nil
	}
	newDefExpr := DeepCopyExpr(d.Default.Expr)
	restoreStoredTemporalPrecision(newDefExpr)
	err := replaceFuncId(ctx, newDefExpr)
	if err != nil {
		return newDefExpr, err
	}
	pinSequenceFunctionsToOwnerDb(newDefExpr, ownerDb)
	return newDefExpr, nil
}

// pinSequenceFunctionsToOwnerDb appends the owner table's database as the
// internal trailing argument of every unqualified nextval/currval/setval call
// in a restored default expression, so execution-time sequence resolution uses
// the table owner's database instead of the caller's current one.  It mirrors
// the view-expansion pin in base_binder.bindFuncExprImplByAstExpr, including
// the SETVAL arity normalization; calls that already carry a database are left
// untouched.  A no-op when ownerDb is empty.
func pinSequenceFunctionsToOwnerDb(expr *plan.Expr, ownerDb string) {
	if expr == nil || ownerDb == "" {
		return
	}
	fn, ok := expr.Expr.(*plan.Expr_F)
	if !ok || fn.F == nil || fn.F.Func == nil {
		return
	}
	for _, arg := range fn.F.Args {
		pinSequenceFunctionsToOwnerDb(arg, ownerDb)
	}
	switch strings.ToLower(fn.F.Func.ObjName) {
	case "nextval", "currval":
		if len(fn.F.Args) == 1 {
			fn.F.Args = append(fn.F.Args, makePlan2StringConstExprWithType(ownerDb))
			fid, _ := function.DecodeOverloadID(fn.F.Func.Obj)
			fn.F.Func.Obj = function.EncodeOverloadID(fid, 1)
		}
	case "setval":
		// Normalize the optional is_called argument before appending the
		// database, matching the single internal four-argument overload.
		if len(fn.F.Args) == 2 {
			fn.F.Args = append(fn.F.Args, makePlan2BoolConstExprWithType(true))
		}
		if len(fn.F.Args) == 3 {
			fn.F.Args = append(fn.F.Args, makePlan2StringConstExprWithType(ownerDb))
			fid, _ := function.DecodeOverloadID(fn.F.Func.Obj)
			fn.F.Func.Obj = function.EncodeOverloadID(fid, 2)
		}
	}
}

func replaceFuncId(ctx context.Context, expr *Expr) error {
	switch fun := expr.Expr.(type) {
	case *plan.Expr_F:
		for _, arg := range fun.F.Args {
			err := replaceFuncId(ctx, arg)
			if err != nil {
				return err
			}
		}

		fnName := fun.F.Func.ObjName
		newFID, err := function.GetFunctionIdByName(ctx, fnName)
		if err != nil {
			return err
		}
		oldFID, oldIdx := function.DecodeOverloadID(fun.F.Func.Obj)
		if oldFID != newFID {
			fun.F.Func.Obj = function.EncodeOverloadID(newFID, oldIdx)
		}
	default:
	}
	return nil
}

func judgeUnixTimestampReturnType(timestr string) types.T {
	retDecimal := 0
	if dotIdx := strings.LastIndex(timestr, "."); dotIdx >= 0 {
		retDecimal = len(timestr) - dotIdx - 1
	}

	if retDecimal > 6 || retDecimal == -1 {
		retDecimal = 6
	}

	if retDecimal == 0 {
		return types.T_int64
	} else {
		return types.T_decimal128
	}
}

// Get the primary key name of the table
func getTablePriKeyName(priKeyDef *plan.PrimaryKeyDef) string {
	if priKeyDef == nil {
		return ""
	} else {
		return priKeyDef.PkeyColName
	}
}

// Check whether the table column name is an internal key
func checkTableColumnNameValid(name string) bool {
	if name == catalog.Row_ID || name == catalog.CPrimaryKeyColName ||
		name == catalog.TableTailAttrDeleteRowID || name == catalog.TableTailAttrAborted ||
		name == catalog.TableTailAttrPKVal || name == catalog.TableTailAttrCommitTs ||
		catalog.IsAlias(name) {
		return false
	}
	return true
}

// Check the expr has paramExpr
func checkExprHasParamExpr(exprs []tree.Expr) bool {
	visited := make(map[paramExprVisit]struct{})
	for _, expr := range exprs {
		if hasParamExprReflectively(reflect.ValueOf(expr), visited) {
			return true
		}
	}
	return false
}

// The parser's Expr visitor is incomplete for several valid AST nodes,
// including Subquery, VarExpr, ExprList, and IntervalExpr. The no-key INSERT
// fallback must still find parameter markers in those discarded expressions,
// so inspect the AST data directly instead of invoking Accept and potentially
// panicking. Reflection keeps this traversal complete as expression nodes gain
// more nested AST fields; it does not call methods or mutate the tree.
type paramExprVisit struct {
	typ reflect.Type
	ptr uintptr
}

func hasParamExprReflectively(value reflect.Value, visited map[paramExprVisit]struct{}) bool {
	if !value.IsValid() {
		return false
	}

	switch value.Kind() {
	case reflect.Interface:
		if value.IsNil() {
			return false
		}
		return hasParamExprReflectively(value.Elem(), visited)

	case reflect.Pointer:
		if value.IsNil() {
			return false
		}
		if value.Type() == reflect.TypeOf((*tree.ParamExpr)(nil)) {
			return true
		}
		visit := paramExprVisit{typ: value.Type(), ptr: value.Pointer()}
		if _, ok := visited[visit]; ok {
			return false
		}
		visited[visit] = struct{}{}
		return hasParamExprReflectively(value.Elem(), visited)

	case reflect.Struct:
		for i := 0; i < value.NumField(); i++ {
			if hasParamExprReflectively(value.Field(i), visited) {
				return true
			}
		}

	case reflect.Slice, reflect.Array:
		for i := 0; i < value.Len(); i++ {
			if hasParamExprReflectively(value.Index(i), visited) {
				return true
			}
		}
	}

	return false
}

// makeSelectList forms SELECT Clause "Select t.a,t.b,... "
func makeSelectList(table string, strs []string) string {
	bb := strings.Builder{}
	for i, str := range strs {
		if i > 0 {
			bb.WriteByte(',')
		}
		bb.WriteString(sqlquote.QualifiedIdent(table, str))
	}
	return bb.String()
}

// makeWhere forms WHERE Clause "Where t.a is not null and ..."
func makeWhere(table string, strs []string) string {
	bb := strings.Builder{}
	for i, str := range strs {
		if i > 0 {
			bb.WriteString(" and ")
		}
		bb.WriteString(sqlquote.QualifiedIdent(table, str))
		//is not null
		bb.WriteString(" is not null")
	}
	bb.WriteByte(' ')
	return bb.String()
}

// colIdsToNames convert the colId to the col name
func colIdsToNames(ctx context.Context, colIds []uint64, colDefs []*plan.ColDef) ([]string, error) {
	colId2Name := make(map[uint64]string)
	for _, def := range colDefs {
		colId2Name[def.ColId] = def.Name
	}
	names := make([]string, 0)
	for _, colId := range colIds {
		if name, has := colId2Name[colId]; !has {
			return nil, moerr.NewInternalError(ctx, fmt.Sprintf("colId %d does exist", colId))
		} else {
			names = append(names, name)
		}
	}
	return names, nil
}

// foreignKeyMixedEndpointFamily identifies the mixed endpoint types MySQL
// admits for a foreign key and their comparison family. Text uses PAD SPACE
// semantics; binary keeps every byte, including BINARY's NULs.
func foreignKeyMixedEndpointFamily(child, parent types.T) (types.T, bool) {
	switch {
	case child == types.T_varchar && parent == types.T_char,
		child == types.T_char && parent == types.T_varchar:
		return types.T_char, true
	case child == types.T_varbinary && parent == types.T_binary,
		child == types.T_binary && parent == types.T_varbinary:
		return types.T_varbinary, true
	default:
		return 0, false
	}
}

// bindForeignKeyEndpointEquality preserves the comparison semantics of mixed
// FK endpoints without changing general SQL coercion. The common width avoids
// truncating either declared value before the comparison.
func bindForeignKeyEndpointEquality(ctx context.Context, child, parent *Expr) (*Expr, error) {
	childTyp := makeTypeByPlan2Expr(child).DeclaredType()
	parentTyp := makeTypeByPlan2Expr(parent).DeclaredType()
	if family, mixed := foreignKeyMixedEndpointFamily(childTyp.Oid, parentTyp.Oid); mixed {
		target := types.MergeStringCollationMetadata(childTyp, []types.Type{childTyp, parentTyp})
		target.Oid = family
		if family == types.T_char {
			target.Oid = types.T_varchar
		}
		target.Width = max(childTyp.Width, parentTyp.Width)
		targetPlan := makePlan2Type(&target)
		var err error
		child, err = appendComparisonCastBeforeExpr(ctx, child, targetPlan)
		if err != nil {
			return nil, err
		}
		parent, err = appendComparisonCastBeforeExpr(ctx, parent, targetPlan)
		if err != nil {
			return nil, err
		}
		if family == types.T_char {
			child, err = BindFuncExprImplByPlanExpr(ctx, "rtrim", []*Expr{child})
			if err != nil {
				return nil, err
			}
			parent, err = BindFuncExprImplByPlanExpr(ctx, "rtrim", []*Expr{parent})
			if err != nil {
				return nil, err
			}
		}
	}
	return BindFuncExprImplByPlanExpr(ctx, "=", []*Expr{child, parent})
}

// makeForeignKeyLockExpr keeps exact-type lock casting unchanged. Mixed
// endpoints use a parent table lock so no child value is narrowed before FK
// validation; lockop's full-table range does not inspect the key values.
func makeForeignKeyLockExpr(ctx context.Context, child *Expr, parent plan.Type, parentName string) (*Expr, bool, error) {
	childTyp := makeTypeByPlan2Expr(child).DeclaredType()
	parentTyp := makeTypeByPlan2Type(parent).DeclaredType()
	if _, mixed := foreignKeyMixedEndpointFamily(childTyp.Oid, parentTyp.Oid); mixed {
		return child, true, nil
	}
	expr, err := makePlan2AssignmentCastExprForColumn(ctx, child, parent, parentName)
	return expr, false, err
}

// InnoDB compares packed index values in foreign key lookups. TIME and
// cross-table DECIMAL keys with different packed lengths cannot match.
func foreignKeyTypesCanMatch(child, parent plan.Type, selfReference bool) bool {
	if child.Id != parent.Id {
		return true
	}
	if selfReference {
		return true
	}
	oid := types.T(child.Id)
	if oid == types.T_time {
		// Precisions 0, 1–2, 3–4 and 5–6 use 0, 1, 2 and 3 fractional bytes.
		return (child.Scale+1)/2 == (parent.Scale+1)/2
	}
	// Legacy self FKs can reach row-level validation with the physical table ID.
	// Keep the existing numeric DECIMAL comparison for those checks.
	if !oid.IsDecimal() || child.Width == parent.Width && child.Scale == parent.Scale {
		return true
	}
	childBytes, parentBytes := mysqlDecimalPackedBytes(child), mysqlDecimalPackedBytes(parent)
	return childBytes == 0 || parentBytes == 0 || childBytes == parentBytes
}

// mysqlDecimalPackedBytes returns zero for declarations outside MySQL's range.
// The integer and fractional parts are each packed in nine-digit groups.
func mysqlDecimalPackedBytes(typ plan.Type) int32 {
	if typ.Width < 1 || typ.Width > 65 || typ.Scale < 0 || typ.Scale > 30 || typ.Scale > typ.Width {
		return 0
	}
	integerDigits := typ.Width - typ.Scale
	return 4*(integerDigits/9+typ.Scale/9) + (integerDigits%9+1)/2 + (typ.Scale%9+1)/2
}

// An external FK whose packed lengths differ cannot identify any child rows
// for a parent action. Self references retain their existing rules.
func foreignKeyReferencesMatchableParent(fk *plan.ForeignKeyDef, child, parent *plan.TableDef) bool {
	if child.TblId == parent.TblId {
		return fk.ForeignTbl == 0 || fk.ForeignTbl == parent.TblId
	}
	if fk.ForeignTbl == 0 || fk.ForeignTbl != parent.TblId {
		return false
	}
	for i, id := range fk.Cols {
		col := FindColumnByColId(child.Cols, id)
		if col == nil {
			continue
		}
		oid := types.T(col.Typ.Id)
		if oid != types.T_time && !oid.IsDecimal() {
			continue
		}
		refCol := FindColumnByColId(parent.Cols, fk.ForeignCols[i])
		if refCol != nil && !foreignKeyTypesCanMatch(col.Typ, refCol.Typ, false) {
			return false
		}
	}
	return true
}

/*
genSqlForCheckFKConstraints generates the fk constraint checking sql.

basic logic of fk constraint check.

	parent table:
		T(a)
	child table:
		S(b)
		foreign key (b) references T(a)


	generated sql :
		select count(*) == 0 from (
			select distinct S.b from S where S.b is not null
			except
			select distinct T.a from T
		) as __mo_fk_check_source
	if the result is true, then the fk constraint confirmed.
*/
func genSqlForCheckFKConstraints(ctx context.Context,
	fkey *plan.ForeignKeyDef,
	childDbName, childTblName string, colsOfChild []*plan.ColDef,
	parentDbName, parentTblName string, colsOfParent []*plan.ColDef) (string, error) {

	//fk column names
	fkCols, err := colIdsToNames(ctx, fkey.Cols, colsOfChild)
	if err != nil {
		return "", err
	}
	//referred column names
	referCols, err := colIdsToNames(ctx, fkey.ForeignCols, colsOfParent)
	if err != nil {
		return "", err
	}

	if len(fkey.Cols) != len(fkey.ForeignCols) {
		return "", moerr.NewInternalError(ctx, "foreign key column counts do not match")
	}
	childTableClause := sqlquote.QualifiedIdent(childDbName, childTblName)
	parentTableClause := sqlquote.QualifiedIdent(parentDbName, parentTblName)
	where := fmt.Sprintf("where %s", makeWhere(childTblName, fkCols))
	// Self-referencing DML revalidates the entire table through this helper.
	// Keep its existing comparison so historical rows do not block unrelated writes.
	if fkey.ForeignTbl != 0 {
		for i, childID := range fkey.Cols {
			child := FindColumnByColId(colsOfChild, childID)
			parent := FindColumnByColId(colsOfParent, fkey.ForeignCols[i])
			if !foreignKeyTypesCanMatch(child.Typ, parent.Typ, false) {
				// A composite foreign key with any NULL is exempt under MATCH SIMPLE.
				return fmt.Sprintf("select count(*) = 0 from %s %s", childTableClause, where), nil
			}
		}
	}
	except := fmt.Sprintf("select distinct %s from %s %s except select distinct %s from %s",
		makeSelectList(childTblName, fkCols),
		childTableClause,
		where,
		makeSelectList(parentTblName, referCols),
		parentTableClause,
	)

	//make detect sql
	sql := strings.Join([]string{
		"select count(*) = 0 from (",
		except,
		") as __mo_fk_check_source",
	}, " ")
	return sql, nil
}

// genSqlsForCheckFKSelfRefer generates the fk constraint checking sql.
// the only difference between genSqlsForCheckFKSelfRefer and genSqlForCheckFKConstraints
// is the parent table and child table are same in the fk self refer.
func genSqlsForCheckFKSelfRefer(ctx context.Context,
	dbName, tblName string,
	cols []*plan.ColDef, fkeys []*plan.ForeignKeyDef) ([]string, error) {
	ret := make([]string, 0)
	for _, fkey := range fkeys {
		if fkey.ForeignTbl != 0 {
			continue
		}
		sql, err := genSqlForCheckFKConstraints(ctx, fkey, dbName, tblName, cols, dbName, tblName, cols)
		if err != nil {
			return nil, err
		}
		ret = append(ret, sql)
	}
	return ret, nil
}

// genPreCheckSqlsForReplaceFKSelfRefer generates pre-check SQLs that verify
// no other row references the PK values being replaced (parent→child safety).
// These run BEFORE the REPLACE execution to enforce RESTRICT semantics.
func genPreCheckSqlsForReplaceFKSelfRefer(
	ctx context.Context,
	dbName, tblName string,
	cols []*plan.ColDef,
	fkeys []*plan.ForeignKeyDef,
	stmt *tree.Replace,
) ([]string, error) {
	if stmt.Rows == nil {
		return nil, nil
	}
	valuesClause, ok := stmt.Rows.Select.(*tree.ValuesClause)
	if !ok {
		return nil, nil
	}

	ret := make([]string, 0, len(fkeys))
	for _, fkey := range fkeys {
		if fkey.ForeignTbl != 0 {
			continue
		}
		// Only RESTRICT / NO_ACTION need a parent→child pre-check.
		// CASCADE / SET_NULL / SET_DEFAULT semantics allow the operation to
		// proceed and let the cascading action handle the children, so a
		// pre-check would incorrectly block valid REPLACEs.
		if fkey.OnDelete != plan.ForeignKeyDef_RESTRICT &&
			fkey.OnDelete != plan.ForeignKeyDef_NO_ACTION {
			continue
		}
		fkCols, err := colIdsToNames(ctx, fkey.Cols, cols)
		if err != nil {
			return nil, err
		}
		referCols, err := colIdsToNames(ctx, fkey.ForeignCols, cols)
		if err != nil {
			return nil, err
		}
		if len(referCols) != 1 || len(fkCols) != 1 {
			continue
		}

		// Build column name → position in the Replace column list.
		// Names are stored lower-cased in ColDef.Name; the user-supplied
		// AST identifiers may use any casing, so normalize both sides.
		colNameToPos := make(map[string]int)
		if len(stmt.Columns) > 0 {
			for i, col := range stmt.Columns {
				colNameToPos[strings.ToLower(string(col))] = i
			}
		} else {
			// Implicit column list: same visible-column rule as
			// getInsertColsFromStmt — skip hidden cols (e.g. composite PK
			// helper, fake PK, cluster-by composite, Row_ID), since the
			// user VALUES list never supplies them.
			pos := 0
			for _, col := range cols {
				if col.Hidden {
					continue
				}
				colNameToPos[col.Name] = pos
				pos++
			}
		}

		refPos, ok := colNameToPos[referCols[0]]
		if !ok {
			continue
		}

		// The pre-check SQL embeds referenced PK values directly into a
		// background statement. That is only semantics-preserving for
		// static literals (NumVal/StrVal, including NULL via NumVal
		// P_null). Non-literals such as prepared-statement parameters
		// (ParamExpr "?"), function calls (rand(), uuid(), now()),
		// subqueries, arithmetic, etc. would be re-evaluated when the
		// pre-check runs and may not match the value actually written
		// by REPLACE — skip pre-check generation in those cases.
		//
		// Trade-off: prepared REPLACE on RESTRICT self-ref FK tables and
		// REPLACE with non-literal PK expressions lose the parent-row
		// safety check. The full fix needs to defer pre-check generation
		// to compile time after parameters/expressions are evaluated,
		// which is a larger change left for follow-up work.
		isSimpleLiteralExpr := func(expr tree.Expr) bool {
			switch expr.(type) {
			case *tree.NumVal, *tree.StrVal:
				return true
			default:
				return false
			}
		}

		hasUnsafeRefExpr := false
		var valStrs []string
		for _, row := range valuesClause.Rows {
			if refPos >= len(row) {
				continue
			}
			if !isSimpleLiteralExpr(row[refPos]) {
				hasUnsafeRefExpr = true
				break
			}
			valStrs = append(valStrs, tree.String(row[refPos], dialect.MYSQL))
		}
		if hasUnsafeRefExpr || len(valStrs) == 0 {
			continue
		}

		inList := strings.Join(valStrs, ",")
		tableClause := fmt.Sprintf("`%s`.`%s`", dbName, tblName)
		sql := fmt.Sprintf(
			"select count(*) = 0 from %s where `%s` in (%s) and `%s` is not null and `%s` not in (%s)",
			tableClause, fkCols[0], inList, fkCols[0], referCols[0], inList,
		)
		ret = append(ret, sql)
	}
	return ret, nil
}

func cleanHint(sql, sqlMode string) string {
	if !strings.Contains(sql, "/*") {
		return sql
	}
	scanner := mysql.NewScannerWithSQLMode(dialect.MYSQL, sql, mysql.ParseSQLModeFlags(sqlMode))
	defer mysql.PutScanner(scanner)

	var cleaned strings.Builder
	var copied, previous int
	for scanner.Pos < len(sql) {
		scan := scanner.ScanWithComments
		if previous == '.' {
			scan = scanner.ScanWithCommentsAfterDot
		}
		token, comment := scan()
		if token == mysql.LEX_ERROR {
			return sql
		}
		if token != mysql.COMMENT {
			previous = token
			continue
		}
		// The scanner distinguishes block comments from quoted literals and
		// retains executable comments, whose contents can affect the view.
		if scanner.CommentFlag || !strings.HasPrefix(comment, "/*") || strings.HasPrefix(comment, "/*!") {
			continue
		}
		end := scanner.Pos
		start := end - len(comment)
		cleaned.WriteString(sql[copied:start])
		if start > 0 && end < len(sql) && sql[start-1] > ' ' && sql[end] > ' ' {
			cleaned.WriteByte(' ')
		}
		copied = end
	}
	if copied == 0 {
		return sql
	}
	cleaned.WriteString(sql[copied:])
	return cleaned.String()
}

// RewriteCountNotNullColToStarcount rewrites count(not_null_col) to starcount (ObjName + Obj) on node.AggList
// so that compile uses countStarExec instead of countColumnExec. tableDef must be the child's (e.g. TABLE_SCAN).
func RewriteCountNotNullColToStarcount(node *plan.Node, tableDef *plan.TableDef) {
	if node == nil || tableDef == nil || len(node.AggList) == 0 {
		return
	}
	for i := range node.AggList {
		agg := node.AggList[i].GetF()
		if !IsBuiltinFunction(agg, function.COUNT) {
			continue
		}
		if uint64(agg.Func.Obj)&function.Distinct != 0 {
			continue
		}
		if len(agg.Args) == 0 {
			continue
		}
		arg := agg.Args[0]
		col := arg.GetCol()
		if col == nil {
			continue
		}
		colPos := int(col.ColPos)
		if colPos < 0 || colPos >= len(tableDef.Cols) {
			continue
		}
		if !tableDef.Cols[colPos].Typ.NotNullable {
			continue
		}
		agg.Func.ObjName = "starcount"
		agg.Func.Obj = function.EncodeOverloadID(int32(function.STARCOUNT), 0)
	}
}
