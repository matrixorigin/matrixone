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
	"bytes"
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/rule"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// func appendQueryNode(query *Query, node *Node) int32 {
// 	nodeID := int32(len(query.Nodes))
// 	node.NodeId = nodeID
// 	query.Nodes = append(query.Nodes, node)

// 	return nodeID
// }

// Bounded catalog lock statements require point locks on the base table.
// Unique index and catalog metadata locks use their usual scope.
func (builder *QueryBuilder) requiresExactCatalogRows(database, table string) bool {
	return (database == catalog.MO_CATALOG && (table == catalog.MOAccountTable || table == catalog.MO_PUBS || table == catalog.MO_SUBS) ||
		database == catalog.MOTaskDB && table == catalog.MO_QUERY_PUBLICATION_SOURCES) &&
		defines.ExactCatalogRows(builder.compCtx.GetProcess().Ctx)
}

// Shared reads of the catalog snapshot owners or publication gate must route
// to the owner from the first statement. COPY can reuse that ownership later.
func (builder *QueryBuilder) requiresExactLockingReadRows(database, table string, mode lock.LockMode) bool {
	return (mode == lock.LockMode_Shared && database == catalog.MO_CATALOG &&
		(table == catalog.MO_SNAPSHOTS || table == catalog.MO_FEATURE_REGISTRY)) ||
		builder.requiresExactCatalogRows(database, table)
}

func estimatedLockRowLimit(builder *QueryBuilder) (float64, bool) {
	proc := builder.compCtx.GetProcess()
	if proc.Base.LockService == nil {
		return 0, false
	}
	return float64(proc.Base.LockService.GetConfig().MaxLockRowCount), true
}

// reCheckifNeedLockWholeTable checks if the whole table needs to be locked based on the last node's statistics.
// It returns true if the out count of the last node is greater than the maximum lock count, otherwise it returns false.
func reCheckifNeedLockWholeTable(builder *QueryBuilder) {
	maxRows, ok := estimatedLockRowLimit(builder)
	if !ok {
		return
	}

	for _, n := range builder.qry.Nodes {
		if n.NodeType != plan.Node_LOCK_OP {
			continue
		}
		builder.upgradeEstimatedRowLocks(n, maxRows)
	}
}

func (builder *QueryBuilder) upgradeEstimatedRowLocks(node *plan.Node, maxRows float64) {
	if node.LockTargets[0].LockTable || !(node.Stats.Outcnt > maxRows) {
		return
	}
	upgraded := false
	for _, target := range node.LockTargets {
		if !target.LockTable && !target.RequireExactRows {
			target.LockTable = true
			upgraded = true
		}
	}
	if upgraded {
		logutil.Infof("Row lock upgraded to table lock for SQL : %s", builder.compCtx.GetRootSql())
		logutil.Infof("the outcnt stats is %f", node.Stats.Outcnt)
	}
}

// GetFunctionArgTypeStrFromAst function arg type do not have scale and width, it depends on the data that it process
func GetFunctionArgTypeStrFromAst(arg tree.FunctionArg) (string, error) {
	argDecl := arg.(*tree.FunctionArgDecl)
	return GetFunctionTypeStrFromAst(argDecl.Type)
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
	if n, ok := typ.(*tree.T); ok {
		switch defines.MysqlType(n.InternalType.Oid) {
		case defines.MYSQL_TYPE_BIT:
			return plan.Type{Id: int32(types.T_bit), Width: n.InternalType.DisplayWith, Scale: -1}, nil
		case defines.MYSQL_TYPE_TINY:
			if n.InternalType.Unsigned {
				return plan.Type{Id: int32(types.T_uint8), Width: n.InternalType.Width, Scale: -1}, nil
			}
			// Preserve signed TINYINT(1) for MySQL clients using tinyInt1isBit.
			width := n.InternalType.Width
			if n.InternalType.DisplayWith == 1 {
				width = 1
			}
			return plan.Type{Id: int32(types.T_int8), Width: width, Scale: -1}, nil
		case defines.MYSQL_TYPE_SHORT:
			if n.InternalType.Unsigned {
				return plan.Type{Id: int32(types.T_uint16), Width: n.InternalType.Width, Scale: -1}, nil
			}
			return plan.Type{Id: int32(types.T_int16), Width: n.InternalType.Width, Scale: -1}, nil
		case defines.MYSQL_TYPE_LONG, defines.MYSQL_TYPE_INT24:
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
				} else if fstr == types.ArrayFloat32SQLName || fstr == types.ArrayFloat64SQLName || fstr == types.ArrayBF16SQLName || fstr == types.ArrayFloat16SQLName || fstr == types.ArrayInt8SQLName || fstr == types.ArrayUint8SQLName {
					width = types.MaxArrayDimension
				} else {
					width = types.MaxVarcharLen
				}
			}

			if (fstr == "char" || fstr == "binary") && width > types.MaxCharLen {
				return plan.Type{}, moerr.NewOutOfRangef(ctx, fstr, " typeLen is over the MaxCharLen: %v", types.MaxCharLen)
			} else if (fstr == "varchar" || fstr == "varbinary") && width > types.MaxVarcharLen {
				return plan.Type{}, moerr.NewOutOfRangef(ctx, fstr, " typeLen is over the MaxVarcharLen: %v", types.MaxVarcharLen)
			} else if fstr == types.ArrayFloat32SQLName || fstr == types.ArrayFloat64SQLName || fstr == types.ArrayBF16SQLName || fstr == types.ArrayFloat16SQLName || fstr == types.ArrayInt8SQLName || fstr == types.ArrayUint8SQLName {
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
			case types.ArrayFloat32SQLName:
				return plan.Type{Id: int32(types.T_array_float32), Width: width}, nil
			case types.ArrayFloat64SQLName:
				return plan.Type{Id: int32(types.T_array_float64), Width: width}, nil
			case types.ArrayBF16SQLName:
				return plan.Type{Id: int32(types.T_array_bf16), Width: width}, nil
			case types.ArrayFloat16SQLName:
				return plan.Type{Id: int32(types.T_array_float16), Width: width}, nil
			case types.ArrayInt8SQLName:
				return plan.Type{Id: int32(types.T_array_int8), Width: width}, nil
			case types.ArrayUint8SQLName:
				return plan.Type{Id: int32(types.T_array_uint8), Width: width}, nil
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
			if n.InternalType.DisplayWith > 38 {
				return plan.Type{Id: int32(types.T_decimal256), Width: n.InternalType.DisplayWith, Scale: n.InternalType.Scale}, nil
			}
			if n.InternalType.DisplayWith > 16 {
				return plan.Type{Id: int32(types.T_decimal128), Width: n.InternalType.DisplayWith, Scale: n.InternalType.Scale}, nil
			}
			return plan.Type{Id: int32(types.T_decimal64), Width: n.InternalType.DisplayWith, Scale: n.InternalType.Scale}, nil
		case defines.MYSQL_TYPE_BOOL:
			return plan.Type{Id: int32(types.T_bool)}, nil
		case defines.MYSQL_TYPE_BLOB:
			return plan.Type{Id: int32(types.T_blob)}, nil
		case defines.MYSQL_TYPE_TEXT:
			//NOTE: This is an important part where datatype is assigned to the column
			fstr := strings.ToLower(n.InternalType.FamilyString)
			if fstr == "datalink" {
				return plan.Type{Id: int32(types.T_datalink)}, nil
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
			return plan.Type{Id: int32(types.T_blob)}, nil
		case defines.MYSQL_TYPE_MEDIUM_BLOB:
			return plan.Type{Id: int32(types.T_blob)}, nil
		case defines.MYSQL_TYPE_LONG_BLOB:
			return plan.Type{Id: int32(types.T_blob)}, nil
		case defines.MYSQL_TYPE_ENUM:
			return makeEnumType(ctx, n.InternalType.EnumValues, types.EnumCollationLegacy)
		case defines.MYSQL_TYPE_SET:
			return makeSetType(n.InternalType.EnumValues, types.EnumCollationLegacy)
		default:
			return plan.Type{}, moerr.NewNYIf(ctx, "data type: '%s'", tree.String(&n.InternalType, dialect.MYSQL))
		}
	}
	return plan.Type{}, moerr.NewInternalError(ctx, "unknown data type")
}

// GetTypeFromAst resolves a parser SQL type into its plan representation.
// Stored procedure variables use this to retain their declared type, including
// metadata such as DECIMAL width and scale, throughout interpretation.
func GetTypeFromAst(ctx context.Context, typ tree.ResolvableTypeReference) (plan.Type, error) {
	return getTypeFromAst(ctx, typ)
}

func applyColumnAttributesToType(ctx context.Context, colType *plan.Type, attrs []tree.ColumnAttribute) error {
	for _, attr := range attrs {
		if visibility, ok := attr.(*tree.AttributeVisable); ok && !visibility.Is {
			return moerr.NewNotSupported(ctx, "invisible columns")
		}
	}
	if !isGeometryPlanType(colType) {
		for _, attr := range attrs {
			if _, ok := attr.(*tree.AttributeSRID); ok {
				return moerr.NewInvalidInputf(ctx, "SRID is only supported for GEOMETRY columns")
			}
		}
		return nil
	}
	// Scale (subtype) is already set by getTypeFromAst; an SRID column attribute
	// only overrides the SRID, which lives in Width.
	srid, sridDefined := geometrySRIDValue(colType)
	for _, attr := range attrs {
		if sridAttr, ok := attr.(*tree.AttributeSRID); ok {
			srid = sridAttr.Value
			sridDefined = true
		}
	}
	colType.Width = encodeGeometrySRIDWidth(srid, sridDefined)
	return nil
}

func supportsColumnCharset(typ *plan.Type) bool {
	return typ.Id == int32(types.T_char) || typ.Id == int32(types.T_varchar) || typ.Id == int32(types.T_text)
}

// ColumnStorageScalesEqual compares scales for storage compatibility. In 4.2,
// an explicit utf8mb4_bin declaration uses the legacy text representation.
func ColumnStorageScalesEqual(left, right *plan.Type) bool {
	return left.Id == right.Id &&
		types.TextStorageScale(types.T(left.Id), left.Scale) == types.TextStorageScale(types.T(right.Id), right.Scale)
}

func hasExplicitUTF8MB4Bin(typ *plan.Type) bool {
	return supportsColumnCharset(typ) && typ.Scale == types.UTF8MB4BinColumnScale
}

func applyColumnCharset(typ *plan.Type, attrs []tree.ColumnAttribute) bool {
	var charset, collation string
	for _, attr := range attrs {
		switch a := attr.(type) {
		case *tree.AttributeCharset:
			charset = strings.ToLower(a.Charset)
		case *tree.AttributeCollate:
			collation = strings.ToLower(a.Collate)
		}
	}
	if charset == "" && collation == "" {
		return true
	}
	if !supportsColumnCharset(typ) || (charset != "" && charset != "utf8mb4") {
		return false
	}
	scale, ok := textColumnCollationScale(collation)
	if ok {
		typ.Scale = scale
		// CREATE and ALTER must agree on the matcher when checking whether
		// a character column can be widened in place.
		switch collation {
		case "utf8mb4_general_ci", "utf8mb4_unicode_ci":
			typ.EnumEncoding = uint32(types.CharsetUTF8)
		}
	}
	return ok
}

func buildDefaultExpr(col *tree.ColumnTableDef, typ plan.Type, proc *process.Process) (*plan.Default, error) {
	return buildDefaultExprForColumn(col, typ, proc, true, nil)
}

// The binary marker belongs to column storage, not the persisted
// expression type. SHOW CREATE may spell out an implicit table default.
func storedExprType(typ plan.Type) plan.Type {
	if hasExplicitUTF8MB4Bin(&typ) {
		typ.Scale = 0
	}
	return typ
}

func buildDefaultExprForColumn(col *tree.ColumnTableDef, typ plan.Type, proc *process.Process, validateLiteralDefault bool, invalidLiteralDefault *bool) (*plan.Default, error) {
	typ = storedExprType(typ)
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

	colNameOrigin := col.Name.ColNameOrigin()
	// MySQL accepts JSON defaults as parenthesized expressions. Keep bare
	// literals on the existing rejection path and bind expressions normally.
	_, isExpressionDefault := originExpr.(*tree.ParenExpr)
	if typ.Id == int32(types.T_json) && !isExpressionDefault {
		if semanticExpr != nil && !isNullAstExpr(semanticExpr) {
			return nil, moerr.NewErrBlobCantHaveDefault(proc.Ctx, colNameOrigin)
		}
	}
	if isGeometryPlanType(&typ) {
		if semanticExpr != nil && !isNullAstExpr(semanticExpr) {
			return nil, moerr.NewNotSupported(proc.Ctx, fmt.Sprintf("GEOMETRY column '%s' cannot have default value", colNameOrigin))
		}
	}
	if !nullAbility && isNullAstExpr(expr) {
		if typ.Id == int32(types.T_enum) || isSetPlanType(&typ) {
			return nil, moerr.NewErrInvalidDefault(proc.Ctx, colNameOrigin)
		}
		return nil, moerr.NewInvalidInputf(proc.Ctx, "invalid default value for column '%s'", colNameOrigin)
	}

	if expr == nil {
		return &plan.Default{
			NullAbility:  nullAbility,
			Expr:         nil,
			OriginString: "",
		}, nil
	}
	var enumLiteralDefault, setLiteralDefault, ordinalLiteral bool
	if typ.Id == int32(types.T_enum) && validateLiteralDefault && !isExpressionDefault {
		enumLiteralDefault, ordinalLiteral = mysqlSpecialDefaultLiteral(semanticExpr)
	} else if isSetPlanType(&typ) && validateLiteralDefault && !isExpressionDefault {
		setLiteralDefault, _ = mysqlSpecialDefaultLiteral(semanticExpr)
	}

	binderType := typ
	if enumLiteralDefault || setLiteralDefault {
		// Numeric literals keep ordinal/bitmap semantics; strings name members.
		binderType = plan.Type{}
	}
	var planExpr *plan.Expr
	var decimalText string
	var err error
	if binderType.IsEmpty() && (typ.Id == int32(types.T_enum) || isSetPlanType(&typ)) {
		if text, ok := mysqlDecimalLiteral(semanticExpr); ok {
			// Preserve MySQL's decimal text for member validation before
			// converting the number for ordinal or bitmap assignment.
			decimalText = text
			value, parseErr := strconv.ParseFloat(text, 64)
			if parseErr != nil {
				if invalidLiteralDefault != nil {
					*invalidLiteralDefault = true
				}
				return nil, moerr.NewErrInvalidDefault(proc.Ctx, colNameOrigin)
			}
			planExpr = makePlan2Float64ConstExprWithType(value)
		}
	}
	if planExpr == nil {
		binder := NewDefaultBinder(proc.Ctx, nil, nil, binderType, nil)
		planExpr, err = binder.BindExpr(semanticExpr, 0, false)
	}
	if err != nil {
		return nil, err
	}

	if defaultFunc := planExpr.GetF(); defaultFunc != nil {
		if int(typ.Id) != int(types.T_uuid) && defaultFunc.Func.ObjName == "uuid" && !isExpressionDefault {
			return nil, moerr.NewInvalidInputf(proc.Ctx, "invalid default value for column '%s'", colNameOrigin)
		}
	}

	var defaultExpr *plan.Expr
	var normalizedSpecialDefault string
	constantLiteral := (enumLiteralDefault || setLiteralDefault) && rule.IsConstant(planExpr, false)
	if constantLiteral && enumLiteralDefault {
		defaultExpr, normalizedSpecialDefault, err = buildEnumLiteralDefault(proc, planExpr, typ, colNameOrigin, decimalText, ordinalLiteral)
	} else if constantLiteral {
		defaultExpr, normalizedSpecialDefault, err = buildSetLiteralDefault(proc, planExpr, typ, colNameOrigin, decimalText)
	} else {
		defaultExpr, err = makePlan2AssignmentCastExpr(proc.Ctx, planExpr, typ)
	}
	if err != nil {
		if invalidLiteralDefault != nil && constantLiteral && moerr.IsMoErrCode(err, moerr.ErrInvalidDefault) {
			*invalidLiteralDefault = true
		}
		return nil, err
	}

	// try to calculate default value, return err if fails
	newExpr, err := ConstantFold(batch.EmptyForConstFoldBatch, DeepCopyExpr(defaultExpr), proc, false, true)
	if err != nil {
		return nil, mapDDLAssignmentCastError(proc.Ctx, typ, colNameOrigin, err)
	}

	originForStorage := originExpr
	if call, ok := semanticExpr.(*tree.FuncExpr); ok {
		source := planExpr.GetF()
		if source != nil && source == defaultExpr.GetF() && source.Func != nil &&
			(len(source.Args) == 2 || len(source.Args) == 3) && len(call.Exprs) == len(source.Args) {
			id, _ := function.DecodeOverloadID(source.Func.Obj)
			if id == function.CAST_VALUE_TO_INDEX {
				// The stored expression already owns this conversion. Keep its
				// value expression as the origin so DDL rendering adds it once.
				originForStorage = call.Exprs[1]
			}
		}
	}
	fmtCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithSingleQuoteString())
	fmtCtx.PrintExpr(originForStorage, originForStorage, false)
	originSQL := fmtCtx.String()
	if normalizedSpecialDefault != "" {
		originSQL = normalizedSpecialDefault
	}
	return &plan.Default{
		NullAbility:  nullAbility,
		Expr:         newExpr,
		OriginString: originSQL,
	}, nil
}

// mysqlSpecialDefaultLiteral distinguishes literal signs from numeric expressions.
// Expressions keep the existing default binder, even if they are constant.
func mysqlSpecialDefaultLiteral(expr tree.Expr) (literal, ordinal bool) {
	signed := false
	for {
		unary, ok := expr.(*tree.UnaryExpr)
		if !ok || (unary.Op != tree.UNARY_PLUS && unary.Op != tree.UNARY_MINUS) {
			break
		}
		signed = true
		expr = unary.Expr
	}
	num, ok := expr.(*tree.NumVal)
	if !ok {
		return false, false
	}
	ordinal = num.ValType == tree.P_int64 || num.ValType == tree.P_uint64
	return !signed || ordinal || num.ValType == tree.P_float64 || num.ValType == tree.P_decimal, ordinal
}

// mysqlDecimalLiteral returns the text MySQL uses to compare a decimal literal
// with an ENUM/SET member. MySQL stores decimals in nine groups of nine digits;
// leading zeroes do not consume groups and excess fractional digits are lost.
func mysqlDecimalLiteral(expr tree.Expr) (string, bool) {
	negative := false
	for {
		unary, ok := expr.(*tree.UnaryExpr)
		if !ok {
			break
		}
		switch unary.Op {
		case tree.UNARY_MINUS:
			negative = !negative
		case tree.UNARY_PLUS:
		default:
			return "", false
		}
		expr = unary.Expr
	}
	num, ok := expr.(*tree.NumVal)
	if !ok || (num.ValType != tree.P_decimal &&
		(num.ValType != tree.P_float64 || strings.ContainsAny(num.String(), "eE"))) {
		return "", false
	}
	integer, fraction, _ := strings.Cut(num.String(), ".")
	integer = strings.TrimLeft(integer, "0")
	if integer == "" {
		integer = "0"
	}
	maxFraction := 81 - ((len(integer)+8)/9)*9
	if maxFraction < 0 {
		maxFraction = 0
	}
	if len(fraction) > maxFraction {
		fraction = fraction[:maxFraction]
	}
	result := integer
	if fraction != "" {
		result += "." + fraction
	}
	if negative && strings.Trim(integer+fraction, "0") != "" {
		result = "-" + result
	}
	return result, true
}

// literalDefaultText owns the temporary vector while copying its value. The
// decimal text is retained separately because it can exceed the decimal binder.
func literalDefaultText(proc *process.Process, expr *plan.Expr, decimalText string) (string, bool, error) {
	if decimalText != "" {
		return decimalText, true, nil
	}
	textExpr := expr
	var err error
	if textExpr.Typ.Id == int32(types.T_bool) {
		textExpr, err = appendCastBeforeExpr(proc.Ctx, textExpr, plan.Type{Id: int32(types.T_int64)})
		if err != nil {
			return "", false, err
		}
	}
	textExpr, err = appendCastBeforeExpr(proc.Ctx, textExpr, plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen})
	if err != nil {
		return "", false, err
	}
	executor, err := colexec.NewExpressionExecutor(proc, textExpr)
	if err != nil {
		return "", false, err
	}
	defer executor.Free()
	value, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	if err != nil || value.IsNull(0) {
		return "", false, err
	}
	return strings.Clone(value.GetStringAt(0)), true, nil
}

func mapSpecialLiteralDefaultError(ctx context.Context, colName string, err error) error {
	if moerr.IsMoErrCode(err, moerr.ErrInternal) || moerr.IsMoErrCode(err, moerr.ErrOutOfRange) ||
		moerr.IsMoErrCode(err, moerr.ErrEnumSetValueTruncated) {
		return moerr.NewErrInvalidDefault(ctx, colName)
	}
	return err
}

func formatDefaultLabel(label string) string {
	labelExpr := tree.NewNumVal(label, label, false, tree.P_char)
	labelCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithSingleQuoteString())
	labelCtx.PrintExpr(labelExpr, labelExpr, false)
	return labelCtx.String()
}

// SET accepts the unsigned representation of signed bitmap literals. Decimal
// literals first truncate to a signed 64-bit value, clamped at its boundaries.
func setDefaultBitmap(proc *process.Process, expr *plan.Expr) (uint64, error) {
	typ := types.T(expr.Typ.Id)
	target := types.T_int64
	if typ.IsFloat() || typ.IsDecimal() {
		target = types.T_float64
	} else if typ.IsUnsignedInt() {
		target = types.T_uint64
	}
	expr, err := appendCastBeforeExpr(proc.Ctx, expr, plan.Type{Id: int32(target)})
	if err != nil {
		return 0, err
	}
	executor, err := colexec.NewExpressionExecutor(proc, expr)
	if err != nil {
		return 0, err
	}
	defer executor.Free()
	value, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	if err != nil {
		return 0, err
	}
	if value.IsNull(0) {
		return 0, moerr.NewInvalidInput(proc.Ctx, "NULL SET bitmap literal")
	}
	switch target {
	case types.T_uint64:
		return vector.GetFixedAtWithTypeCheck[uint64](value, 0), nil
	case types.T_float64:
		f := vector.GetFixedAtWithTypeCheck[float64](value, 0)
		bits, ok := function.EnumSetFloatToUint64(f)
		if !ok {
			return 0, moerr.NewInvalidInput(proc.Ctx, "NaN SET bitmap literal")
		}
		return bits, nil
	default:
		return uint64(vector.GetFixedAtWithTypeCheck[int64](value, 0)), nil
	}
}

// buildSetLiteralDefault validates member names at DDL time, then assigns the
// literal using its own type: numeric literals are bitmaps, strings are names.
func buildSetLiteralDefault(proc *process.Process, expr *plan.Expr, typ plan.Type, colName, decimalText string) (*plan.Expr, string, error) {
	if isNullExpr(expr) {
		bound, err := makePlan2AssignmentCastExpr(proc.Ctx, expr, typ)
		return bound, "", err
	}
	numeric := makeTypeByPlan2Type(expr.Typ).IsNumeric() || expr.Typ.Id == int32(types.T_bool)
	text, present, err := literalDefaultText(proc, expr, decimalText)
	if err != nil {
		return nil, "", err
	}
	domain, err := types.NewSetDomain(typ.Enumvalues, typ.EnumCollation)
	if err != nil {
		return nil, "", err
	}
	bits, matched := domain.ParseMembers(text)
	if present && !matched {
		return nil, "", moerr.NewErrInvalidDefault(proc.Ctx, colName)
	}
	if !present {
		bound, err := makePlan2AssignmentCastExpr(proc.Ctx, expr, typ)
		return bound, "", err
	}
	var normalized string
	if numeric {
		bits, err = setDefaultBitmap(proc, expr)
		if err != nil {
			if moerr.IsMoErrCode(err, moerr.ErrInvalidInput) {
				return nil, "", moerr.NewErrInvalidDefault(proc.Ctx, colName)
			}
			return nil, "", mapSpecialLiteralDefaultError(proc.Ctx, colName, err)
		}
		label, err := domain.FormatValue(bits)
		if err != nil {
			return nil, "", mapSpecialLiteralDefaultError(proc.Ctx, colName, err)
		}
		if restored, ok := domain.ParseMembers(label); ok && restored == bits {
			normalized = formatDefaultLabel(label)
		} else {
			// An empty member can make the display value lossy.
			normalized = fmt.Sprintf("(%d)", bits)
		}
	}
	bound := makePlan2Uint64ConstExprWithType(bits)
	bound.Typ = typ
	return bound, normalized, nil
}

// buildEnumLiteralDefault preserves bare integer ordinal defaults. Strings and
// other numeric literals must match a member before assignment is evaluated.
func buildEnumLiteralDefault(proc *process.Process, expr *plan.Expr, typ plan.Type, colName, decimalText string, ordinalLiteral bool) (*plan.Expr, string, error) {
	if isNullExpr(expr) {
		bound, err := makePlan2AssignmentCastExpr(proc.Ctx, expr, typ)
		return bound, "", err
	}
	members, err := types.DecodeEnumMembers(typ.Enumvalues, typ.EnumEncoding)
	if err != nil {
		return nil, "", err
	}
	lookup, err := types.NewEnumLookup(members, typ.EnumCollation, false)
	if err != nil {
		return nil, "", err
	}
	numeric := makeTypeByPlan2Type(expr.Typ).IsNumeric() || expr.Typ.Id == int32(types.T_bool)
	if decimalText != "" || !ordinalLiteral {
		text, present, textErr := literalDefaultText(proc, expr, decimalText)
		if textErr != nil {
			return nil, "", textErr
		}
		if present && lookup.LookupName(text) == 0 {
			return nil, "", moerr.NewErrInvalidDefault(proc.Ctx, colName)
		}
	}

	// MySQL converts decimal values to double and truncates toward zero before
	// interpreting them as ENUM ordinals. Member lookup above uses exact text.
	if t := types.T(expr.Typ.Id); t.IsFloat() || t.IsDecimal() {
		if t.IsDecimal() {
			expr, err = appendCastBeforeExpr(proc.Ctx, expr, plan.Type{Id: int32(types.T_float64)})
		}
		if err == nil {
			expr, err = BindFuncExprImplByPlanExpr(proc.Ctx, "truncate", []*plan.Expr{expr, makePlan2Int64ConstExprWithType(0)})
		}
		if err == nil {
			expr, err = appendCastBeforeExpr(proc.Ctx, expr, plan.Type{Id: int32(types.T_int64)})
		}
	} else if t == types.T_bool {
		expr, err = appendCastBeforeExpr(proc.Ctx, expr, plan.Type{Id: int32(types.T_int64)})
	}
	if err != nil {
		return nil, "", err
	}
	bound, err := makePlan2AssignmentCastExpr(proc.Ctx, expr, typ)
	if err != nil {
		return nil, "", err
	}
	// ENUM assignment functions are not constant-folded, since ordinary
	// statements can use IGNORE. Validate the completed conversion once here.
	executor, err := colexec.NewExpressionExecutor(proc, bound)
	if err != nil {
		return nil, "", err
	}
	value, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	var normalized string
	if err == nil && numeric && !value.IsNull(0) {
		ordinal := vector.GetFixedAtWithTypeCheck[types.Enum](value, 0)
		label, valueErr := members.Value(ordinal)
		if valueErr != nil {
			err = valueErr
		} else if lookup.LookupName(label) == ordinal {
			normalized = formatDefaultLabel(label)
		} else {
			// Released domains may contain collating duplicate labels. Preserve
			// the exact ordinal when their default is reconstructed.
			normalized = fmt.Sprintf("(%d)", ordinal)
		}
	}
	executor.Free()
	if err != nil {
		return nil, "", mapSpecialLiteralDefaultError(proc.Ctx, colName, err)
	}
	return bound, normalized, nil
}

func buildOnUpdate(col *tree.ColumnTableDef, typ plan.Type, proc *process.Process) (*plan.OnUpdate, error) {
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

	binder := NewDefaultBinder(proc.Ctx, nil, nil, typ, nil)
	planExpr, err := binder.BindExpr(expr, 0, false)
	if err != nil {
		return nil, err
	}

	onUpdateExpr, err := makePlan2AssignmentCastExpr(proc.Ctx, planExpr, typ)
	if err != nil {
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
		return nil, mapDDLAssignmentCastError(proc.Ctx, typ, col.Name.ColNameOrigin(), err)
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

// recoverLegacyGeneratedOrigins repairs the executable spelling on a private
// table header. The saved declaration and the bound expression must agree.
func recoverLegacyGeneratedOrigins(ctx context.Context, table *plan.TableDef) error {
	if !strings.ContainsAny(table.Createsql, "`\"") || !slices.ContainsFunc(table.Cols, func(col *ColDef) bool {
		return col.GetGeneratedCol() != nil
	}) {
		return nil
	}
	for _, mode := range mysql.ParserSQLModeCombinations() {
		stmt, err := mysql.ParseOneWithSQLMode(ctx, table.Createsql, 1, mode)
		if err != nil {
			continue
		}
		if create, ok := stmt.(*tree.CreateTable); ok {
			err = repairGeneratedDeclarations(ctx, table, create, false)
		}
		stmt.Free()
		if err != nil {
			return err
		}
	}
	return nil
}

// ValidatePartitionGeneratedDeclarations proves that a partition replay can
// reuse each source binding. The caller supplies a private table header.
func ValidatePartitionGeneratedDeclarations(ctx context.Context, table *plan.TableDef, stmt *tree.CreateTable) error {
	if err := MigrateLegacyCatalogTableDef(ctx, table); err != nil {
		return err
	}
	return repairGeneratedDeclarations(ctx, table, stmt, true)
}

func repairGeneratedDeclarations(ctx context.Context, table *plan.TableDef, stmt *tree.CreateTable, requireAll bool) error {
	decls := make(map[string]*tree.AttributeGeneratedAlways)
	for _, def := range stmt.Defs {
		if col, ok := def.(*tree.ColumnTableDef); ok {
			for _, attr := range col.Attributes {
				if decl, ok := attr.(*tree.AttributeGeneratedAlways); ok {
					decls[col.Name.ColName()] = decl
				}
			}
		}
	}
	cols := table.Cols
	copied := false
	for pos, col := range table.Cols {
		gen := col.GetGeneratedCol()
		decl := decls[col.GetName()]
		if gen == nil && (!requireAll || decl == nil) {
			continue
		}
		if requireAll && (decl == nil || gen == nil || gen.Expr == nil || decl.Stored != gen.IsStored) {
			return moerr.NewInvalidInputf(ctx, "cannot reconstruct generated column '%s' from partition metadata", col.GetOriginCaseName())
		}
		if decl == nil || decl.Stored != gen.IsStored {
			continue
		}
		if usesGeneratedPlaceholder(stmt.InheritedGenerated[col.Name], decl) {
			continue
		}

		quoted := generatedExprSQL(decl.Expr, tree.WithQuoteIdentifier())
		matchesSQL := gen.OriginString == quoted || gen.OriginString == formatGeneratedColumnExpr(decl.Expr) ||
			schemaExprMatchesSQL(ctx, decl.Expr, gen.OriginString)
		repair := !matchesSQL && generatedExprSQL(decl.Expr) == gen.OriginString
		if !requireAll && !repair {
			continue
		}
		if (!matchesSQL && !repair) || !generatedDeclarationMatchesBinding(ctx, decl.Expr, table.Cols, pos) {
			return moerr.NewInvalidInputf(ctx, "cannot prove the saved declaration for generated column '%s'", col.GetOriginCaseName())
		}
		if repair {
			if !copied {
				cols = slices.Clone(table.Cols)
				copied = true
			}
			updatedGen, updatedCol := *gen, *col
			updatedGen.OriginString = quoted
			updatedCol.GeneratedCol = &updatedGen
			cols[pos] = &updatedCol
		}
	}
	if requireAll {
		for name := range decls {
			if FindColumn(cols, name) == nil {
				return moerr.NewInvalidInputf(ctx, "missing generated column '%s' in partition metadata", name)
			}
		}
	}
	table.Cols = cols
	return nil
}

// Used only to prove a saved partition declaration, never to bind new SQL.
type legacyDateFallbackBindingKey struct{}

func generatedDeclarationMatchesBinding(ctx context.Context, ast tree.Expr, cols []*ColDef, pos int) bool {
	col := cols[pos]
	gen := col.GeneratedCol
	if gen.GetExpr() == nil {
		return false
	}
	bindCtx := schemaExprRebindContext(ctx, gen.Expr)
	normalize := func(expr *Expr) *Expr {
		out := DeepCopyExpr(expr)
		_ = visitPlanExprTree(out, func(node *Expr) error {
			node.Typ.NotNullable = false
			node.Typ.Table = ""
			node.AuxId, node.Ndv, node.Selectivity = 0, 0, 0
			if ref := node.GetCol(); ref != nil {
				ref.Name = ""
				// A prior replay can record the collation selector on the
				// column while retaining the released reference type.
				node.Typ.Scale = types.TextStorageScale(types.T(node.Typ.Id), node.Typ.Scale)
			}
			if fn := node.GetF(); fn != nil && fn.Func != nil {
				fn.Func = &plan.ObjectRef{Obj: fn.Func.Obj}
			}
			return nil
		})
		return out
	}
	saved := normalize(gen.Expr)
	generated := make([]bool, len(cols))
	for i, input := range cols {
		generated[i] = input.GetGeneratedCol() != nil
	}
	matches := func(bindCtx context.Context, inputs []*ColDef) bool {
		bound, err := bindGeneratedColumnExpression(bindCtx, ast, col.Typ, col.GetOriginCaseName(), inputs)
		if err != nil || exprReferencesColumn(bound, col.Name, cols) ||
			validateNoForwardGenRef(ctx, bound, pos, cols, generated) != nil {
			return false
		}
		if proto.Equal(saved, normalize(bound)) {
			return true
		}
		normalized, changed, err := normalizeCatalogColumnExpr(ctx, bound)
		return err == nil && changed && proto.Equal(saved, normalize(normalized))
	}
	// Reproduce saved epoch conversions before comparing the full binding.
	// Mixed temporal comparisons changed independently, so try both modes
	// without changing the overload, input casts or assignment cast proof.
	if matches(bindCtx, cols) || matches(context.WithValue(bindCtx, legacyTemporalComparisonBindingKey{}, true), cols) {
		return true
	}
	// A released literal CAST('5x' AS SIGNED) was constant-folded to a literal
	// (either standalone or nested in a larger expression), leaving no CAST
	// node for schemaExprRebindContext to inspect.
	if bindCtx.Value(legacyIntegerCastBindingKey{}) == nil && !exprHasFreshIntegerCast(gen.Expr) {
		legacyCastCtx := context.WithValue(bindCtx, legacyIntegerCastBindingKey{}, true)
		if matches(legacyCastCtx, cols) ||
			matches(context.WithValue(legacyCastCtx, legacyTemporalComparisonBindingKey{}, true), cols) {
			return true
		}
	}

	// A DATE arm can also occur in a saved binary result, for example
	// COALESCE(date, varbinary, varbinary). Retry by conditional kind and
	// still require the entire saved binding, including casts, to match.
	hasConditional := false
	_ = visitPlanExprTree(saved, func(node *Expr) error {
		if fn := node.GetF(); !hasConditional && fn != nil {
			id, _ := function.DecodeOverloadID(fn.GetFunc().GetObj())
			hasConditional = hasSelectiveArgs(id)
		}
		return nil
	})
	if hasConditional {
		legacyCtx := context.WithValue(bindCtx, legacyDateFallbackBindingKey{}, true)
		if matches(legacyCtx, cols) || matches(context.WithValue(legacyCtx, legacyTemporalComparisonBindingKey{}, true), cols) {
			return true
		}
	}

	// Released direct text references can survive replay with scale zero while
	// the input column gains the utf8mb4_bin selector. Restore the released
	// input type before assignment so the binder can reproduce the bare column.
	ref := gen.Expr.GetCol()
	if _, direct := unwrapParenExpr(ast).(*tree.UnresolvedName); !direct ||
		ref == nil || ref.ColPos < 0 || int(ref.ColPos) >= pos {
		return false
	}
	input := *cols[ref.ColPos]
	if gen.Expr.Typ.Scale != 0 || !hasExplicitUTF8MB4Bin(&input.Typ) ||
		!sameReplayColumnType(gen.Expr.Typ, input.Typ) {
		return false
	}
	input.Typ.Scale = gen.Expr.Typ.Scale
	inputs := slices.Clone(cols)
	inputs[ref.ColPos] = &input
	return matches(bindCtx, inputs)
}

// planLiteralToAST renders a stored scalar in the session time zone.
// Unsupported literal kinds have no SQL representation here.
func planLiteralToAST(lit *plan.Literal, typ plan.Type, timeZone *time.Location) tree.Expr {
	if lit == nil || lit.Isnull {
		return tree.NewNumVal("", "", false, tree.P_null)
	}
	if timeZone == nil {
		timeZone = time.UTC
	}

	switch v := lit.Value.(type) {
	case *plan.Literal_I8Val:
		val := int64(int8(v.I8Val))
		return tree.NewNumVal(val, fmt.Sprintf("%d", val), false, tree.P_int64)
	case *plan.Literal_I16Val:
		val := int64(int16(v.I16Val))
		return tree.NewNumVal(val, fmt.Sprintf("%d", val), false, tree.P_int64)
	case *plan.Literal_I32Val:
		val := int64(v.I32Val)
		return tree.NewNumVal(val, fmt.Sprintf("%d", val), false, tree.P_int64)
	case *plan.Literal_I64Val:
		return tree.NewNumVal(v.I64Val, fmt.Sprintf("%d", v.I64Val), false, tree.P_int64)
	case *plan.Literal_U8Val:
		val := uint64(uint8(v.U8Val))
		return tree.NewNumVal(val, fmt.Sprintf("%d", val), false, tree.P_uint64)
	case *plan.Literal_U16Val:
		val := uint64(uint16(v.U16Val))
		return tree.NewNumVal(val, fmt.Sprintf("%d", val), false, tree.P_uint64)
	case *plan.Literal_U32Val:
		val := uint64(v.U32Val)
		return tree.NewNumVal(val, fmt.Sprintf("%d", val), false, tree.P_uint64)
	case *plan.Literal_U64Val:
		return tree.NewNumVal(v.U64Val, fmt.Sprintf("%d", v.U64Val), false, tree.P_uint64)
	case *plan.Literal_Fval:
		val := float64(v.Fval)
		return tree.NewNumVal(val, fmt.Sprintf("%g", val), false, tree.P_float64)
	case *plan.Literal_Dval:
		return tree.NewNumVal(v.Dval, fmt.Sprintf("%g", v.Dval), false, tree.P_float64)
	case *plan.Literal_Sval:
		return tree.NewNumVal(v.Sval, v.Sval, false, tree.P_char)
	case *plan.Literal_Bval:
		return tree.NewNumVal(v.Bval, "", false, tree.P_bool)
	case *plan.Literal_Dateval:
		str := types.Date(v.Dateval).String()
		return tree.NewNumVal(str, str, false, tree.P_char)
	case *plan.Literal_Timeval:
		str := types.Time(v.Timeval).String2(typ.Scale)
		return tree.NewNumVal(str, str, false, tree.P_char)
	case *plan.Literal_Datetimeval:
		str := types.Datetime(v.Datetimeval).String2(typ.Scale)
		return tree.NewNumVal(str, str, false, tree.P_char)
	case *plan.Literal_Timestampval:
		str := types.Timestamp(v.Timestampval).String2(timeZone, typ.Scale)
		return tree.NewNumVal(str, str, false, tree.P_char)
	case *plan.Literal_Decimal64Val:
		str := types.Decimal64(v.Decimal64Val.A).Format(typ.Scale)
		return tree.NewNumVal(str, str, false, tree.P_decimal)
	case *plan.Literal_Decimal128Val:
		str := types.Decimal128{
			B0_63:   uint64(v.Decimal128Val.A),
			B64_127: uint64(v.Decimal128Val.B),
		}.Format(typ.Scale)
		return tree.NewNumVal(str, str, false, tree.P_decimal)
	case *plan.Literal_Jsonval:
		str := string(v.Jsonval)
		return tree.NewNumVal(str, str, false, tree.P_char)
	case *plan.Literal_EnumVal:
		val := uint64(v.EnumVal)
		return tree.NewNumVal(val, fmt.Sprintf("%d", val), false, tree.P_uint64)
	case *plan.Literal_VecVal:
		return tree.NewNumVal(v.VecVal, v.VecVal, false, tree.P_char)
	default:
		return nil
	}
}

func generatedExprSQL(expr tree.Expr, opts ...tree.FmtCtxOption) string {
	fmtCtx := tree.NewFmtCtx(dialect.MYSQL, append(opts, tree.WithSingleQuoteString())...)
	fmtCtx.PrintExpr(expr, expr, false)
	return fmtCtx.String()
}

func extractGeneratedAttr(col *tree.ColumnTableDef) *tree.AttributeGeneratedAlways {
	for _, attr := range col.Attributes {
		if generated, ok := attr.(*tree.AttributeGeneratedAlways); ok {
			return generated
		}
	}
	return nil
}

func usesGeneratedPlaceholder(source tree.InheritedSchemaExpr, decl *tree.AttributeGeneratedAlways) bool {
	if !source.AllowPlaceholder || decl == nil {
		return false
	}
	value, ok := unwrapParenExpr(decl.Expr).(*tree.NumVal)
	return ok && value.ValType == tree.P_null
}

func buildGeneratedExpr(col *tree.ColumnTableDef, typ plan.Type, existingCols []*ColDef, ctx context.Context, inherited map[string]tree.InheritedSchemaExpr) (*plan.GeneratedCol, error) {
	genAttr := extractGeneratedAttr(col)
	if genAttr == nil {
		return nil, nil
	}

	gen, err := prepareGeneratedColumn(ctx, col, genAttr)
	if err != nil {
		return nil, err
	}
	colNameOrigin := col.Name.ColNameOrigin()
	originString := gen.OriginString

	columnName := col.Name.ColName()
	source := inherited[sqlcompat.ToLower(columnName)]
	previous := source.ResultColumn
	if usesGeneratedPlaceholder(source, genAttr) {
		gen, err := inheritGeneratedColumn(ctx, source, existingCols)
		if err != nil {
			return nil, err
		}
		if gen == nil || gen.IsStored != genAttr.Stored || !sameReplayColumnType(previous.Typ, typ) {
			return nil, moerr.NewInvalidInputf(ctx, "cannot reuse the binding for generated column '%s'", colNameOrigin)
		}
		if source.RequireSameBinding {
			err := visitGeneratedColumnRefs(source.Expr, func(ref *plan.ColRef, _ *Expr) error {
				old := source.Columns[ref.ColPos] // inheritGeneratedColumn validated source ordinals.
				if current := FindColumn(existingCols, old.Name); !sameReplayColumnType(old.Typ, current.Typ) {
					return moerr.NewInvalidInputf(ctx, "cannot reuse the binding for generated column '%s' after changing its types", colNameOrigin)
				}
				return nil
			})
			if err != nil {
				return nil, err
			}
		}
		return gen, checkGeneratedExprReferences(ctx, gen.Expr, colNameOrigin, existingCols, make(map[int32]bool))
	}
	if previous != nil && source.SQL != originString && !schemaExprMatchesSQL(ctx, genAttr.Expr, source.SQL) {
		if recovered, verified := generatedColumnOrigin(ctx, previous, source.Columns); verified {
			source.SQL = recovered
		}
	}
	expr, changed, err := inheritBoundSchemaExpr(ctx, source, genAttr.Expr, originString, existingCols,
		previous != nil && previous.GeneratedCol.GetIsStored() == genAttr.Stored && sameReplayColumnType(previous.Typ, typ))
	if err != nil {
		return nil, err
	}
	inheritedBinding := expr != nil
	if expr == nil || changed != nil {
		rebound, err := bindGeneratedColumnExpression(schemaExprRebindContext(ctx, expr), genAttr.Expr, typ, colNameOrigin, existingCols)
		if err != nil {
			return nil, err
		}
		if expr != nil {
			preserved, ok := preserveRetypedSchemaSubtree(expr, rebound, changed)
			if !ok {
				return nil, moerr.NewInvalidInputf(ctx, "cannot preserve binding of generated column '%s' after changing a column type", colNameOrigin)
			}
			rebound = preserved
		}
		expr = rebound
	} else if err := checkGeneratedExprReferences(ctx, expr, colNameOrigin, existingCols, make(map[int32]bool)); err != nil {
		return nil, err
	}
	if inheritedBinding {
		originString = source.SQL
		if hasLegacyGeneratedComparison(previous.GeneratedCol.GetOriginString()) {
			originString = previous.GeneratedCol.OriginString
		}
	}
	return &plan.GeneratedCol{Expr: expr, OriginString: originString, IsStored: genAttr.Stored}, nil
}

func prepareGeneratedColumn(ctx context.Context, col *tree.ColumnTableDef, genAttr *tree.AttributeGeneratedAlways) (*plan.GeneratedCol, error) {
	colNameOrigin := col.Name.ColNameOrigin()

	// Validate: generated column cannot have DEFAULT
	for _, attr := range col.Attributes {
		if _, ok := attr.(*tree.AttributeDefault); ok {
			return nil, moerr.NewInvalidInputf(ctx, "generated column '%s' cannot have a default value", colNameOrigin)
		}
	}
	// Validate: generated column cannot have ON UPDATE
	for _, attr := range col.Attributes {
		if _, ok := attr.(*tree.AttributeOnUpdate); ok {
			return nil, moerr.NewInvalidInputf(ctx, "generated column '%s' cannot have ON UPDATE", colNameOrigin)
		}
	}
	// Validate: generated column cannot have AUTO_INCREMENT
	for _, attr := range col.Attributes {
		if _, ok := attr.(*tree.AttributeAutoIncrement); ok {
			return nil, moerr.NewInvalidInputf(ctx, "generated column '%s' cannot have AUTO_INCREMENT", colNameOrigin)
		}
	}

	originString := formatGeneratedColumnExpr(genAttr.Expr)
	replaySQL := originString
	if hasLegacyGeneratedComparison(originString) {
		replaySQL = formatReplayableGeneratedColumnExpr(genAttr.Expr)
	}
	// Prove the executable spelling before storing the archive spelling.
	if !schemaExprMatchesSQL(ctx, genAttr.Expr, replaySQL) {
		originString = generatedExprSQL(genAttr.Expr, tree.WithQuoteIdentifier())
	}

	return &plan.GeneratedCol{OriginString: originString, IsStored: genAttr.Stored}, nil
}

func bindGeneratedColumnExpression(ctx context.Context, ast tree.Expr, typ plan.Type, colNameOrigin string, existingCols []*ColDef) (*Expr, error) {
	expr, err := bindGeneratedExpr(ast, typ, existingCols, ctx)
	if err != nil {
		return nil, err
	}
	return expr, checkGeneratedExprReferences(ctx, expr, colNameOrigin, existingCols, make(map[int32]bool))
}

func bindGeneratedExpr(ast tree.Expr, typ plan.Type, existingCols []*ColDef, ctx context.Context) (*Expr, error) {
	// Collect column names and types from existing (non-generated or already-defined generated) columns
	// Generated expressions are bound by column position. Keep catalog-derived
	// table names and nullability out of the persisted expression, including
	// its assignment cast, so it matches the CREATE TABLE binding.
	typ.Table = ""
	typ.NotNullable = false
	colNames := make([]string, len(existingCols))
	colTypes := make([]plan.Type, len(existingCols))
	for i, c := range existingCols {
		colNames[i] = c.Name
		colTypes[i] = c.Typ
		colTypes[i].Table = ""
		colTypes[i].NotNullable = false
	}

	binder := NewGeneratedColBinder(ctx, colNames, colTypes)
	planExpr, err := binder.bindSchemaExpr(ast, false)
	if err != nil {
		return nil, err
	}

	// Validate functions according to the schema's admission policy.
	if err := checkSchemaExprFunctions(ctx, planExpr); err != nil {
		return nil, err
	}
	if _, direct := unwrapParenExpr(ast).(*tree.UnresolvedName); direct {
		if raw := mysqlSpecialDisplayColumn(planExpr); raw != nil {
			if makeTypeByPlan2Type(typ).IsNumeric() {
				planExpr, _ = storedMySQLSpecialTypeExpr(planExpr)
			} else if typ.Id == int32(types.T_bool) {
				planExpr, err = bindMySQLSpecialTruthOperand(ctx, nil, nil, ast, planExpr)
				if err != nil {
					return nil, err
				}
			}
		}
	}

	// A direct copy between different charset selectors needs the released
	// assignment cast. Normalize a shared selector, not a conversion boundary.
	if ref := planExpr.GetCol(); ref != nil && supportsColumnCharset(&typ) &&
		ColumnStorageScalesEqual(&planExpr.Typ, &typ) && colTypes[ref.ColPos].Scale != typ.Scale {
		planExpr.Typ.Scale = colTypes[ref.ColPos].Scale
	} else {
		typ = storedExprType(typ)
	}

	// Persist only stable function IDs in generated-column catalog metadata.
	// DML plan construction rewrites this wrapper to cast_assign/cast_ignore
	// when the active protocol supports those functions.
	return makePlan2AssignmentCastExpr(ctx, planExpr, typ)
}

func mapDDLAssignmentCastError(ctx context.Context, typ plan.Type, colName string, err error) error {
	if (typ.Id == int32(types.T_char) || typ.Id == int32(types.T_varchar)) &&
		moerr.IsMoErrCode(err, moerr.ErrInternal) {
		return moerr.NewErrInvalidDefault(ctx, colName)
	}
	return err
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

// checkSchemaExprFunctions applies the schema admission policy to an expression.
func checkSchemaExprFunctions(ctx context.Context, expr *plan.Expr) error {
	if expr == nil {
		return nil
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_F:
		fid, _ := function.DecodeOverloadID(e.F.Func.Obj)
		if fid == function.INDEX_BINARY_PREFIX || strings.EqualFold(e.F.Func.ObjName, indexBinaryPrefixFuncName) {
			return moerr.NewNotSupported(ctx, indexBinaryPrefixFuncName)
		}
		ov, exists := function.GetFunctionByIdWithoutError(e.F.Func.Obj)
		// ENUM/SET display is deterministic for a bound domain and stored value.
		// Its volatile classification is used to prevent unrelated folding.
		if exists && ov.InvalidInSchema() && mysqlSpecialDisplayColumn(expr) == nil {
			return moerr.NewInvalidInputf(ctx,
				"expression of generated column cannot refer to a non-deterministic function '%s'", e.F.Func.ObjName)
		}
		for _, arg := range e.F.Args {
			if err := checkSchemaExprFunctions(ctx, arg); err != nil {
				return err
			}
		}
	case *plan.Expr_List:
		for _, item := range e.List.List {
			if err := checkSchemaExprFunctions(ctx, item); err != nil {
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

// generatedColumnAssignmentExpr copies a persisted generated expression for a
// write. The released catalog uses ordinary CAST 0 for both explicit
// width-specific conversions and the outer column assignment.
func (builder *QueryBuilder) generatedColumnAssignmentExpr(col *ColDef, isIgnore bool, cols []*ColDef) *Expr {
	expr := DeepCopyExpr(col.GeneratedCol.Expr)
	if fn := expr.GetF(); fn != nil && fn.GetFunc().GetObj() == function.EncodeOverloadID(function.CAST, 0) &&
		!fn.GetSyntaxExplicitCast() && types.T(expr.Typ.Id).IsInteger() &&
		!isGeneratedIntegerAssignmentCast(builder.GetContext(), col, cols) {
		return expr
	}
	return builder.applyGeneratedColumnAssignmentCast(expr, isIgnore, col.Name)
}

// isGeneratedIntegerAssignmentCast proves that the ordinary root cast is the
// additional conversion inserted by bindGeneratedExpr. A mismatching declared
// root type establishes the assignment boundary. Only ambiguous roots need
// their leading integer CAST chain aligned with the persisted expression.
func isGeneratedIntegerAssignmentCast(ctx context.Context, col *ColDef, cols []*ColDef) bool {
	gen := col.GeneratedCol
	origin := gen.OriginString
	names, err := generatedColumnOriginNames(ctx, gen.Expr, cols)
	if err != nil {
		return false
	}
	resolved, verified := origin, false
	if len(names) != 0 {
		// A parseable origin is ambiguous until it is bound against the
		// actual referenced columns. Fresh quoted SQL verifies immediately.
		resolved, verified = generatedColumnOriginCandidateWithNames(ctx, col, cols, names, false, false)
	}
	stmt, spec, err := parseGeneratedColumnOrigin(ctx, resolved, gen.IsStored)
	if err != nil && !verified {
		if len(names) == 0 {
			// Ordinary column names need no rebind on the parse fast path.
			// Legacy reg_match spelling can still require token recovery.
			resolved, _ = generatedColumnOriginCandidateWithNames(ctx, col, cols, names, false, false)
			if resolved != origin {
				stmt, spec, err = parseGeneratedColumnOrigin(ctx, resolved, gen.IsStored)
			}
		} else if resolved != origin {
			// Width loss in legacy aliases can prevent exact rebind. Use
			// the original syntax if the recovered spelling cannot parse.
			stmt, spec, err = parseGeneratedColumnOrigin(ctx, origin, gen.IsStored)
		}
	}
	if err != nil {
		return false
	}
	defer stmt.Free()
	ast := unwrapParenExpr(extractGeneratedAttr(spec).Expr)
	cast, explicit := ast.(*tree.CastExpr)
	if !explicit {
		return true
	}
	expr := gen.Expr
	if !matchesGeneratedCastType(ctx, cast.Type, expr.Typ, 0) {
		return true
	}
	fn := expr.GetF()
	if len(fn.GetArgs()) != 2 || fn.Args[0] == nil || isSameColumnType(expr.Typ, fn.Args[0].Typ) {
		return false
	}
	return matchesGeneratedCastChain(ctx, cast, fn.Args[0])
}

// matchesGeneratedCastChain aligns only leading explicit integer conversions.
// Non-integer CAST syntax may lower to other functions (e.g. JSON_QUOTE), so
// its physical shape cannot determine whether an integer root is implicit.
func matchesGeneratedCastChain(ctx context.Context, ast tree.Expr, bound *Expr) bool {
	for {
		cast, explicit := unwrapParenExpr(ast).(*tree.CastExpr)
		if !explicit {
			return true
		}
		target, err := getTypeFromAst(ctx, cast.Type)
		if err != nil {
			return false
		}
		if !types.T(target.Id).IsInteger() {
			return true
		}
		fn := bound.GetF()
		id, overload := function.DecodeOverloadID(fn.GetFunc().GetObj())
		if id != function.CAST || (overload != 0 && overload != 1) || len(fn.GetArgs()) != 2 ||
			fn.Args[1].GetT() == nil || !isSameColumnType(fn.Args[1].Typ, bound.Typ) ||
			!matchesGeneratedCastType(ctx, cast.Type, bound.Typ, overload) {
			return false
		}
		ast, bound = cast.Expr, fn.Args[0]
	}
}

// Integer CAST provenance depends on the storage type and overload. Display
// widths are release-dependent (notably signed TINYINT(1)). The archive also
// renders SIGNED/UNSIGNED INT and INTEGER as the corresponding column type,
// losing the original LONGLONG width.
func matchesGeneratedCastType(ctx context.Context, ast tree.ResolvableTypeReference, bound Type, overload int32) bool {
	target, err := getTypeFromAst(ctx, ast)
	if err != nil {
		return false
	}
	if !types.T(target.Id).IsInteger() {
		return isSameColumnType(target, bound)
	}
	if target.Id == bound.Id {
		return (overload == 1) == useExplicitCastOverload(ctx, ast)
	}
	typ, ok := ast.(*tree.T)
	if !ok || typ.InternalType.Oid != uint32(defines.MYSQL_TYPE_LONG) ||
		typ.InternalType.DisplayWith != 0 || typ.InternalType.Zerofill {
		return false
	}
	switch strings.ToLower(typ.InternalType.FamilyString) {
	case "int", "integer":
		wide := *typ
		wide.InternalType.Oid = uint32(defines.MYSQL_TYPE_LONGLONG)
		wide.InternalType.Width = 64
		target, err = getTypeFromAst(ctx, &wide)
		return err == nil && target.Id == bound.Id &&
			(overload == 1) == useExplicitCastOverload(ctx, &wide)
	default:
		return false
	}
}

// applyGeneratedColumnAssignmentCast upgrades persisted legacy cast_strict
// wrappers to cast_assign and uses cast_ignore for INSERT/UPDATE IGNORE. This
// keeps generated-column assignment semantics compatible across catalog
// versions without rewriting catalog rows.
func (builder *QueryBuilder) applyGeneratedColumnAssignmentCast(expr *plan.Expr, isIgnore bool, column ...string) *plan.Expr {
	if expr == nil {
		return expr
	}
	f := expr.GetF()
	if f == nil || f.Func == nil ||
		len(f.Args) == 0 {
		return expr
	}
	if f.Func.ObjName != "cast_assign" && f.Func.ObjName != "cast_strict" &&
		!(f.Func.ObjName == "cast" && f.Func.Obj == function.EncodeOverloadID(function.CAST, 0) &&
			!f.GetSyntaxExplicitCast() && types.T(expr.Typ.Id).IsInteger()) {
		return expr
	}
	funcName := assignmentCastFunctionName(expr.Typ, isIgnore, builder.compCtx.GetProcess())
	// Preserve a proven width-only integer assignment. Runtime type equality
	// ignores integer display widths and would otherwise elide this wrapper.
	cast := forceCastExprWithName
	if types.T(expr.Typ.Id).IsInteger() && f.Args[0].Typ.Id == expr.Typ.Id {
		cast = makePlan2CastExprWithName
	}
	assignmentCast, err := cast(builder.GetContext(), f.Args[0], expr.Typ, funcName)
	if err != nil {
		return expr
	}
	return integerAssignmentColumn(assignmentCast, column...)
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
					Func:               e.F.Func,
					Args:               newArgs,
					AggConfig:          bytes.Clone(e.F.AggConfig),
					AggConfigType:      e.F.AggConfigType,
					SyntaxExplicitCast: e.F.SyntaxExplicitCast,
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
		if e.Col.RelPos == 0 {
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

// getAccountIds transforms the account names into account ids.
// if accounts is nil, return the id of the sys account.
// func getAccountIds(ctx CompilerContext, accounts tree.IdentifierList) ([]uint32, error) {
// 	var accountIds []uint32
// 	var err error
// 	if len(accounts) != 0 {
// 		accountNames := make([]string, len(accounts))
// 		for i, account := range accounts {
// 			accountNames[i] = string(account)
// 		}
// 		accountIds, err = ctx.ResolveAccountIds(accountNames)
// 		if err != nil {
// 			return nil, err
// 		}
// 	} else {
// 		accountIds = []uint32{catalog.System_Account}
// 	}
// 	if len(accountIds) == 0 {
// 		return nil, moerr.NewInternalError(ctx.GetContext(), "need specify account for the cluster tables")
// 	}
// 	return accountIds, err
// }

// func getAccountInfoOfClusterTable(ctx CompilerContext, accounts tree.IdentifierList, tableDef *TableDef, isClusterTable bool) (*plan.ClusterTable, error) {
// 	var accountIds []uint32
// 	var columnIndexOfAccountId int32 = -1
// 	var err error
// 	if isClusterTable {
// 		accountIds, err = getAccountIds(ctx, accounts)
// 		if err != nil {
// 			return nil, err
// 		}
// 		for i, col := range tableDef.GetCols() {
// 			if util.IsClusterTableAttribute(col.Name) {
// 				if columnIndexOfAccountId >= 0 {
// 					return nil, moerr.NewInternalError(ctx.GetContext(), "there are two account_ids in the cluster table")
// 				} else {
// 					columnIndexOfAccountId = int32(i)
// 				}
// 			}
// 		}

// 		if columnIndexOfAccountId == -1 {
// 			return nil, moerr.NewInternalError(ctx.GetContext(), "there is no account_id in the cluster table")
// 		} else if columnIndexOfAccountId >= int32(len(tableDef.GetCols())) {
// 			return nil, moerr.NewInternalError(ctx.GetContext(), "the index of the account_id in the cluster table is invalid")
// 		}
// 	} else {
// 		if len(accounts) != 0 {
// 			return nil, moerr.NewInvalidInput(ctx.GetContext(), "can not specify the accounts for the non cluster table")
// 		}
// 	}
// 	return &plan.ClusterTable{
// 		IsClusterTable:         isClusterTable,
// 		AccountIDs:             accountIds,
// 		ColumnIndexOfAccountId: columnIndexOfAccountId,
// 	}, nil
// }

// DEFAULT(col) asks for the column's declared value, even in a non-strict
// statement. A dropped default differs from an explicit DEFAULT NULL.
func namedDefault(ctx context.Context, col *plan.ColDef) (*Expr, error) {
	if col.GeneratedCol != nil {
		return nil, moerr.NewInvalidInputf(ctx, "generated column '%s' has no default value", col.Name)
	}
	if col.Default == nil || col.Default.GetDefaultDropped() ||
		(!col.Default.NullAbility && col.Default.Expr == nil && !col.Typ.AutoIncr) {
		return nil, moerr.NewNoDefaultForField(ctx, col.Name)
	}
	v, err := getDefaultExpr(ctx, col)
	if err != nil {
		return nil, err
	}
	return makeEnumOrSetDisplayValue(ctx, v)
}

// ENUM has an implicit assignment value even after DROP DEFAULT. The
// existing default resolver supplies NULL or the first member as appropriate.
// A named DEFAULT(col) lookup still requires a declared default.
func missingWriteDefault(col *plan.ColDef) bool {
	return col.Default.GetDefaultDropped() && !col.Typ.AutoIncr && !isEnumPlanType(&col.Typ)
}

// INSERT and REPLACE leave a nullable column NULL in non-strict mode.
func assignmentDefault(ctx context.Context, col *plan.ColDef, ignore bool) (*Expr, error) {
	v, err := getDefaultExpr(ctx, col)
	if err != nil || ignore || !missingWriteDefault(col) {
		return v, err
	}
	return checkedDefault(col, v), nil
}

// UPDATE (including ON DUPLICATE KEY UPDATE) resets a field without a
// default to its type's zero value when the error is downgraded.
func updateDefault(ctx context.Context, col *plan.ColDef, ignore bool) (*Expr, error) {
	if !missingWriteDefault(col) {
		return getDefaultExpr(ctx, col)
	}
	var v *Expr
	oid := types.T(col.Typ.Id)
	switch {
	case oid == types.T_date:
		v = makePlan2DateConstExprWithType(int32(types.ZeroDate))
	case oid == types.T_datetime:
		v = makePlan2DateTimeConstExprWithType(int64(types.ZeroDatetime))
	case oid == types.T_timestamp:
		v = makePlan2TimestampConstExprWithType(int64(types.ZeroTimestamp))
	case oid == types.T_json:
		// Reset a JSON field to the JSON literal null.
		v = makePlan2StringConstExprWithType("null")
	case oid.IsMySQLString():
		v = makePlan2StringConstExprWithType("")
	case oid.ToType().IsNumeric() || oid == types.T_bool || oid == types.T_time || oid == types.T_year:
		v = makePlan2Int64ConstExprWithType(0)
	default:
		return assignmentDefault(ctx, col, ignore)
	}
	v, err := appendCastBeforeExpr(ctx, v, col.Typ)
	if err != nil || ignore {
		return v, err
	}
	return checkedDefault(col, v), nil
}

// SQL mode can change after PREPARE. Defer the check until a row actually
// needs a default, including empty UPDATE and INSERT ... SELECT inputs.
func checkedDefault(col *plan.ColDef, fallback *Expr) *Expr {
	id := function.EncodeOverloadID(function.ASSERT, function.DroppedDefaultOverload)
	return &Expr{Typ: col.Typ, Expr: &plan.Expr_F{F: &plan.Function{
		Func: getFunctionObjRef(id, "assert"),
		Args: []*Expr{makePlan2StringConstExprWithType(col.Name), fallback},
	}}}
}

func getDefaultExpr(ctx context.Context, d *plan.ColDef) (*Expr, error) {
	if !d.Default.NullAbility && d.Default.Expr == nil && !d.Typ.AutoIncr {
		if isEnumPlanType(&d.Typ) {
			// A required ENUM without an explicit default uses its first member,
			// including when that member is the empty string (ordinal 1).
			return &Expr{
				Typ: d.Typ,
				Expr: &plan.Expr_Lit{Lit: &Const{
					Value: &plan.Literal_EnumVal{EnumVal: 1},
				}},
			}, nil
		}
		return nil, moerr.WithMySQLDiagnostic(moerr.NewInvalidInputf(ctx, "invalid default value for column '%s'", d.Name), moerr.ER_NO_DEFAULT_FOR_FIELD, "HY000")
	}
	if d.Default.Expr == nil {
		return &Expr{
			Expr: &plan.Expr_Lit{
				Lit: &Const{
					Isnull: true,
				},
			},
			Typ: plan.Type{
				Id:            d.Typ.Id,
				NotNullable:   false,
				Width:         d.Typ.Width,
				Scale:         d.Typ.Scale,
				Enumvalues:    d.Typ.Enumvalues,
				EnumEncoding:  d.Typ.EnumEncoding,
				EnumCollation: d.Typ.EnumCollation,
			},
		}, nil
	}
	newDefExpr := DeepCopyExpr(d.Default.Expr)
	if err := checkFoldedDecimalDefault(ctx, d, newDefExpr); err != nil {
		return nil, err
	}
	err := replaceFuncId(ctx, newDefExpr)
	return newDefExpr, err
}

// checkFoldedDecimalDefault validates a constant DECIMAL default against its
// column's declared precision when a write applies it. CREATE TABLE folds a
// constant DEFAULT into a typed literal. Catalogs written before integer ->
// DECIMAL casts enforced their target width (#34559) can hold a literal outside
// the column's domain, e.g. DEFAULT 10 for DECIMAL(1,0). Existing rows, SELECT,
// SHOW CREATE TABLE and ALTER keep the stored definition, and a write that
// supplies the column is unaffected. Only DECIMAL64 and DECIMAL128 fold into
// literals; a DECIMAL256 default keeps its cast, which checks the width when
// it runs.
//
// The stored binary coefficient is checked directly. Formatting it and
// parsing the text again is not exact: DECIMAL(38,38) .99999999999999999999999999999999999999
// formats as "0.999...", whose leading zero costs the parser a digit, so the
// parser rounds the valid value up to the out-of-range 1.
func checkFoldedDecimalDefault(ctx context.Context, col *plan.ColDef, expr *Expr) error {
	lit := expr.GetLit()
	if lit == nil || lit.Isnull || col.Typ.Width <= 0 {
		return nil
	}
	var coefficient types.Decimal256
	var text string
	switch v := lit.Value.(type) {
	case *plan.Literal_Decimal64Val:
		value := types.Decimal64(v.Decimal64Val.GetA())
		coefficient = types.Decimal256FromInt64(int64(value))
		text = value.Format(expr.Typ.Scale)
	case *plan.Literal_Decimal128Val:
		value := types.Decimal128{
			B0_63:   uint64(v.Decimal128Val.GetA()),
			B64_127: uint64(v.Decimal128Val.GetB()),
		}
		coefficient = types.Decimal256FromDecimal128(value)
		text = value.Format(expr.Typ.Scale)
	default:
		return nil
	}
	var target string
	switch types.T(col.Typ.Id) {
	case types.T_decimal64:
		target = "Decimal64"
	case types.T_decimal128:
		target = "Decimal128"
	case types.T_decimal256:
		target = "Decimal256"
	default:
		return nil
	}
	if decimalCoefficientFitsColumn(coefficient, expr.Typ.Scale, col.Typ.Width, col.Typ.Scale) {
		return nil
	}
	return moerr.NewInvalidInputf(ctx, "%s beyond the range, can't be converted to %s(%d,%d).",
		text, target, col.Typ.Width, col.Typ.Scale)
}

// decimalCoefficientFitsColumn reports whether the value coefficient*10^-scale
// fits DECIMAL(width, targetScale) after the rescaling a DECIMAL cast applies:
// exact when targetScale is larger, rounded half away from zero when it is
// smaller. A DECIMAL(w,s) value v satisfies -10^w < v*10^s < 10^w; the
// magnitude check cannot overflow because coefficients come from 64- or
// 128-bit literals and are widened to 256 bits first.
func decimalCoefficientFitsColumn(coefficient types.Decimal256, scale, width, targetScale int32) bool {
	if scale < 0 || targetScale < 0 {
		return true
	}
	if scale != targetScale {
		var err error
		if coefficient, err = coefficient.Scale(targetScale - scale); err != nil {
			return false
		}
	}
	return decimal256FitsPrecision(coefficient, width)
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
		name == catalog.TableTailAttrPKVal || name == catalog.TableTailAttrCommitTs {
		return false
	}
	return true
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

	childTableClause := sqlquote.QualifiedIdent(childDbName, childTblName)
	parentTableClause := sqlquote.QualifiedIdent(parentDbName, parentTblName)
	where := fmt.Sprintf("where %s", makeWhere(childTblName, fkCols))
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
				colNameToPos[sqlcompat.ToLower(string(col))] = i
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

// cleanHint removes ordinary block comments from stored view SQL. Use the
// original parser mode so quoted text and executable comments survive replay.
func cleanHint(sql, sqlMode string) string {
	if !strings.Contains(sql, "/*") {
		return sql
	}
	scanner := mysql.NewScannerWithSQLMode(dialect.MYSQL, sql, mysql.ParseSQLModeFlags(sqlMode))
	defer mysql.PutScanner(scanner)
	var out strings.Builder
	isSpace := func(b byte) bool { return b == ' ' || b == '\t' || b == '\n' || b == '\r' }
	// Join retained spans so adjacent comments introduce at most one separator.
	writePart := func(part string) {
		if n := out.Len(); n > 0 && part != "" && !isSpace(out.String()[n-1]) && !isSpace(part[0]) {
			out.WriteByte(' ')
		}
		out.WriteString(part)
	}
	start := 0
	for {
		token, comment := scanner.ScanWithComments()
		if token == 0 || token == mysql.EofChar() || token == mysql.LEX_ERROR {
			break
		}
		if token == mysql.COMMENT && strings.HasPrefix(comment, "/*") {
			writePart(sql[start : scanner.Pos-len(comment)])
			start = scanner.Pos
		}
	}
	if start == 0 {
		return sql
	}
	writePart(sql[start:])
	return out.String()
}

// RewriteCountNotNullColToStarcount rewrites count(not_null_col) to starcount (ObjName + Obj) on node.AggList
// so that compile uses countStarExec instead of countColumnExec. tableDef must be the child's (e.g. TABLE_SCAN).
func RewriteCountNotNullColToStarcount(node *plan.Node, tableDef *plan.TableDef) {
	if node == nil || tableDef == nil || len(node.AggList) == 0 {
		return
	}
	for i := range node.AggList {
		agg := node.AggList[i].GetF()
		if agg == nil || agg.Func == nil || agg.Func.ObjName != "count" {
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
