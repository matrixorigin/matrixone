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

package plan

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/geo"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/rule"
)

// validateGeometrySRID rejects SRIDs that cannot be stored in the type Width
// (see geo.MaxSRID).
func validateGeometrySRID(srid int64) error {
	if srid < 0 || srid > int64(geo.MaxSRID) {
		return moerr.NewInvalidInputNoCtxf("SRID should be between 0 and %d", geo.MaxSRID)
	}
	return nil
}

func isEnumPlanType(typ *plan.Type) bool {
	return typ != nil && typ.Id == int32(types.T_enum) && len(typ.GetEnumvalues()) > 0
}

func enumHasEmptyMember(typ *plan.Type) bool {
	if !isEnumPlanType(typ) {
		return false
	}
	members, err := types.DecodeEnumMembers(typ.Enumvalues, typ.EnumEncoding)
	return err == nil && slices.Contains(members, "")
}

// retainMemberProject keeps the typed ordinal or bitmap alongside its
// visible label. The DISTINCT equality key excludes this payload slot.
func retainMemberProject(ctx *BindContext, visible int32) (int32, bool, error) {
	if pos, ok := ctx.mysqlSpecialRawProjectPositions[visible]; ok {
		return pos, true, nil
	}
	if visible < 0 || int(visible) >= len(ctx.projects) {
		return 0, false, nil
	}
	display := ctx.projects[visible]
	if !isEnumOrSetDisplayValueExpr(display) {
		return 0, false, nil
	}
	raw := display.GetF().Args[1]
	if !isEnumOrSetPlanType(&raw.Typ) {
		return 0, false, nil
	}
	pos, err := appendOrderByProjectExpr(ctx, DeepCopyExpr(raw))
	if err != nil {
		return 0, false, err
	}
	if ctx.mysqlSpecialRawProjectPositions == nil {
		ctx.mysqlSpecialRawProjectPositions = make(map[int32]int32)
	}
	ctx.mysqlSpecialRawProjectPositions[visible] = pos
	return pos, true, nil
}

// enumDisplayColumn recognizes a read of one stored ordinal with a fixed
// domain. A computed operand or a sourced literal can have other dependencies.
func enumDisplayColumn(expr *plan.Expr) *plan.Expr {
	return enumDisplayColumnForBuilder(expr, nil)
}

func enumDisplayColumnForBuilder(expr *plan.Expr, builder *QueryBuilder) *plan.Expr {
	if expr == nil {
		return nil
	}
	f := expr.GetF()
	if f == nil || f.Func == nil || f.Func.ObjName != moEnumCastIndexToValueFun ||
		!validMySQLSpecialDisplayCallForBuilder(f, builder) {
		return nil
	}
	id, overload := function.DecodeOverloadID(f.Func.Obj)
	if id != function.CAST_INDEX_TO_VALUE || overload != int32(len(f.Args)-2) ||
		f.Args[0].GetLit().Src != nil || (len(f.Args) == 3 && f.Args[2].GetLit().Src != nil) {
		return nil
	}
	ordinal := f.Args[1]
	if ordinal.GetCol() == nil && ordinal.GetCorr() == nil {
		return nil
	}
	return ordinal
}

// mysqlSpecialDisplayColumn recognizes the deterministic wrapper the binder
// creates for a stored ENUM or SET column and its fixed member domain.
func mysqlSpecialDisplayColumn(expr *plan.Expr) *plan.Expr {
	if raw := enumDisplayColumn(expr); raw != nil {
		return raw
	}
	if !isSetDisplayValueExpr(expr) {
		return nil
	}
	fn := expr.GetF()
	id, overload := function.DecodeOverloadID(fn.Func.Obj)
	if id != function.CAST_INDEX_TO_SET_VALUE || overload != int32(len(fn.Args)-2) ||
		fn.Args[0].GetLit().Src != nil || (len(fn.Args) == 3 && fn.Args[2].GetLit().Src != nil) {
		return nil
	}
	raw := fn.Args[1]
	if raw.GetCol() == nil && raw.GetCorr() == nil {
		return nil
	}
	return raw
}

// A direct column or a singleton SELECT without FROM can expose a stored
// ordinal or bitmap. A materialized scalar is an ordinary SQL value.
func bindMySQLSpecialTruthOperand(ctx context.Context, builder *QueryBuilder, bindCtx *BindContext, ast tree.Expr, expr *plan.Expr) (*plan.Expr, error) {
	operand := expr
	switch unwrapParenExpr(ast).(type) {
	case *tree.Subquery:
		operand = builder.noFromSpecialScalarProjection(bindCtx, ast, expr)
		if operand == nil {
			if !builder.scalarMemberLabel(expr) {
				return expr, nil
			}
			// Use the label's numeric prefix, then supply a boolean to all
			// predicate consumers, including searched CASE.
			number, err := appendCastBeforeExpr(ctx, expr, makeSimplePlan2Type(types.T_float64))
			if err != nil {
				return nil, err
			}
			return makePlan2CastExpr(ctx, number, plan.Type{Id: int32(types.T_bool)})
		}
	case *tree.UnresolvedName:
		if mysqlSpecialDisplayColumn(expr) != nil {
			break
		}
		// A transparent projection can carry only the display value. If its
		// domain has no empty member, the empty display uniquely denotes the
		// zero ordinal; every nonempty display denotes a true ordinal.
		typ := bindCtx.mysqlSpecialNumericTypeForExpr(expr)
		if !isEnumPlanType(typ) || enumHasEmptyMember(typ) || !isDirectEnumTruthProjection(builder, bindCtx, expr) {
			return expr, nil
		}
		length, err := BindFuncExprImplByPlanExpr(ctx, "octet_length", []*plan.Expr{expr})
		if err != nil {
			return nil, err
		}
		return BindFuncExprImplByPlanExpr(ctx, ">", []*plan.Expr{length, makePlan2Int64ConstExprWithType(0)})
	default:
		return expr, nil
	}
	raw, ok, err := builder.storedMySQLSpecialNumericExpr(ctx, bindCtx, operand)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, moerr.NewNYI(ctx, "numeric scalar with non-reversible ENUM/SET display")
	}
	if !isEnumPlanType(&raw.Typ) {
		// Publication validation needs the logical SET before bitmap erasure.
		if builder != nil && builder.queryPublication != nil {
			return expr, nil
		}
		return makePlan2CastExpr(ctx, raw, plan.Type{Id: int32(types.T_bool)})
	}
	ordinal, err := appendCastBeforeExpr(ctx, raw, plan.Type{Id: int32(types.T_uint16)})
	if err != nil {
		return nil, err
	}
	return makePlan2CastExpr(ctx, ordinal, plan.Type{Id: int32(types.T_bool)})
}

// Sort-order provenance also crosses set operations whose result is a string.
// Boolean ENUM semantics are valid only through a direct ENUM projection.
func isDirectEnumTruthProjection(builder *QueryBuilder, bindCtx *BindContext, expr *plan.Expr) bool {
	if builder == nil || bindCtx == nil {
		return false
	}
	if col := expr.GetCol(); col != nil && bindCtx.groupTag > 0 && col.RelPos == bindCtx.groupTag {
		if col.ColPos < 0 || int(col.ColPos) >= len(bindCtx.groups) {
			return false
		}
		expr = bindCtx.groups[col.ColPos]
	}
	return builder.projectedExprMatches(expr,
		func(e *plan.Expr) bool { return enumDisplayColumn(e) != nil }, true,
		func(n *plan.Node, _ int32) bool { return n.NodeType == plan.Node_PROJECT }, nil)
}

func sameTypeMemberDomain(left, right *plan.Type) bool {
	if left.Id == int32(types.T_enum) && right.Id == int32(types.T_enum) {
		return left.EnumCollation == right.EnumCollation && types.EnumMembersEqual(left.Enumvalues, left.EnumEncoding, right.Enumvalues, right.EnumEncoding)
	}
	return left.Enumvalues == right.Enumvalues && left.EnumEncoding == right.EnumEncoding &&
		left.EnumCollation == right.EnumCollation
}

// enumConversionResultType recovers the domain carried by a conversion's
// constant arguments. Its physical ENUM return type otherwise loses the domain
// before a subsequent assignment can distinguish an ordinal from a label.
func enumConversionResultType(expr *plan.Expr) (plan.Type, bool) {
	if expr == nil || expr.Typ.Id != int32(types.T_enum) || isEnumPlanType(&expr.Typ) {
		return plan.Type{}, false
	}
	f := expr.GetF()
	if f == nil || f.Func == nil {
		return plan.Type{}, false
	}
	id, _ := function.DecodeOverloadID(f.Func.Obj)
	valueConversion := id == function.CAST_VALUE_TO_INDEX
	if valueConversion {
		if len(f.Args) != 2 && len(f.Args) != 3 && len(f.Args) != 4 && len(f.Args) != 5 && len(f.Args) != 6 {
			return plan.Type{}, false
		}
	} else if id != function.CAST_INDEX_VALUE_TO_INDEX || (len(f.Args) != 2 && len(f.Args) != 3) {
		return plan.Type{}, false
	}
	domain := f.Args[0].GetLit()
	if domain == nil || domain.Isnull || domain.Src != nil {
		return plan.Type{}, false
	}
	payload, ok := domain.Value.(*plan.Literal_Sval)
	if !ok {
		return plan.Type{}, false
	}
	var encoding, collation int64
	if len(f.Args) >= 3 {
		tag := f.Args[2].GetLit()
		if tag == nil || tag.Isnull || tag.Src != nil {
			return plan.Type{}, false
		}
		value, ok := tag.Value.(*plan.Literal_I64Val)
		if !ok {
			return plan.Type{}, false
		}
		encoding = value.I64Val
	}
	if valueConversion && len(f.Args) >= 4 {
		identity := f.Args[3].GetLit()
		if identity == nil || identity.Isnull || identity.Src != nil {
			return plan.Type{}, false
		}
		value, ok := identity.Value.(*plan.Literal_I64Val)
		if !ok {
			return plan.Type{}, false
		}
		collation = value.I64Val
	}
	if encoding < 0 || encoding > int64(types.EnumEncodingFramed) || collation < 0 || collation > int64(^uint32(0)) ||
		(payload.Sval == "" && encoding == int64(types.EnumEncodingLegacy)) {
		return plan.Type{}, false
	}
	if err := types.ValidateEnumMembers(payload.Sval, uint32(encoding)); err != nil {
		return plan.Type{}, false
	}
	if err := types.ValidateEnumCollation(uint32(collation)); err != nil {
		return plan.Type{}, false
	}
	typ := expr.Typ
	typ.Enumvalues, typ.EnumEncoding, typ.EnumCollation = payload.Sval, uint32(encoding), uint32(collation)
	return typ, true
}

// projectedEnumConversionType recovers the domain only when every non-NULL
// source of a projection is a conversion in the same domain.
func (builder *QueryBuilder) projectedEnumConversionType(expr *Expr) (plan.Type, bool) {
	var domain plan.Type
	found := false
	matches := func(source *Expr) bool {
		if isNullLiteralExpr(source) {
			return true
		}
		typ, ok := enumConversionResultType(source)
		if !ok {
			return false
		}
		if !found {
			domain, found = typ, true
			return true
		}
		return sameTypeMemberDomain(&domain, &typ)
	}
	if !builder.projectedExprMatches(expr, matches, true, nil, nil) {
		return plan.Type{}, false
	}
	return domain, found
}

// Domain arguments are VARCHAR even when the definition is empty. This keeps
// the literal visible to consumers that safely unwrap the display conversion.
func mysqlSpecialDomainConst(definition string) *plan.Expr {
	expr := makePlan2StringConstExprWithType(definition)
	expr.Typ.Id = int32(types.T_varchar)
	return expr
}

// Slot 1 remains the value for both persisted overload shapes.
func mysqlSpecialTypeArgs(typ *plan.Type, value *plan.Expr) []*plan.Expr {
	args := []*plan.Expr{mysqlSpecialDomainConst(typ.Enumvalues), value}
	if typ.Id == int32(types.T_enum) && typ.EnumEncoding != 0 {
		args = append(args, makePlan2Int64ConstExprWithType(int64(typ.EnumEncoding)))
	} else if isSetPlanType(typ) && typ.EnumCollation != types.EnumCollationLegacy {
		args = append(args, makePlan2Int64ConstExprWithType(int64(typ.EnumCollation)))
	}
	return args
}

func enumValueToIndexArgs(typ *plan.Type, value *plan.Expr) []*plan.Expr {
	if isEnumPlanType(typ) {
		return []*plan.Expr{mysqlSpecialDomainConst(typ.Enumvalues), value,
			makePlan2Int64ConstExprWithType(int64(typ.EnumEncoding)), makePlan2Int64ConstExprWithType(int64(typ.EnumCollation))}
	}
	return mysqlSpecialTypeArgs(typ, value)
}

// SET uses T_uint64 with its member definition or explicit collation as marker.
func isSetPlanType(typ *plan.Type) bool {
	return typ != nil && types.IsSetType(types.T(typ.Id), typ.Enumvalues, typ.EnumCollation)
}

func isEnumOrSetPlanType(typ *plan.Type) bool {
	return isEnumPlanType(typ) || isSetPlanType(typ)
}

// A direct prepared marker must retain its runtime type until the ENUM/SET
// assignment converter interprets its value.
func (builder *QueryBuilder) isPreparedSpecialAssignmentParam(typ Type, expr tree.Expr) bool {
	// Bare integer parameters must also retain their source value until
	// the assignment cast checks the destination range.
	if !builder.isPrepareStatement || (!isEnumOrSetPlanType(&typ) && !types.T(typ.Id).IsInteger()) {
		return false
	}
	_, isParam := unwrapParenExpr(expr).(*tree.ParamExpr)
	return isParam
}

// makeInsertIgnoreMySQLSpecialTypeConstExpr implements MySQL's INSERT IGNORE
// coercion for literal ENUM and SET values. BIT coercion stays in the
// shared literal parser. Regular INSERT keeps the existing strict conversion
// path; only IGNORE reaches this helper.
func makeInsertIgnoreMySQLSpecialTypeConstExpr(
	value *tree.NumVal,
	targetType plan.Type,
) (*plan.Expr, bool, error) {
	if value == nil || value.ValType == tree.P_null || value.ValType == tree.P_nulltext {
		return nil, false, nil
	}

	if isEnumPlanType(&targetType) {
		members, err := types.DecodeEnumMembers(targetType.Enumvalues, targetType.EnumEncoding)
		if err != nil {
			return nil, true, err
		}
		if err := types.ValidateEnumCollation(targetType.EnumCollation); err != nil {
			return nil, true, err
		}
		index, err := mysqlEnumMembersLiteralIndex(members, value, targetType.EnumCollation)
		if err != nil {
			// The executor must observe invalid input to emit its warning.
			return nil, false, nil
		}
		return &plan.Expr{
			Typ: targetType,
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{
				Value: &plan.Literal_EnumVal{EnumVal: uint32(index)},
			}},
		}, true, nil
	}

	if isSetPlanType(&targetType) {
		domain, err := types.GetSetDomain(targetType.Enumvalues, targetType.EnumCollation)
		if err != nil {
			return nil, true, err
		}
		bits := mysqlSetIgnoreLiteralBits(domain, value)
		return &plan.Expr{
			Typ: targetType,
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{
				Value: &plan.Literal_U64Val{U64Val: bits},
			}},
		}, true, nil
	}

	return nil, false, nil
}

func mysqlEnumMembersLiteralIndex(members types.EnumMembers, value *tree.NumVal, collation uint32) (types.Enum, error) {
	switch value.ValType {
	case tree.P_int64:
		v, ok := value.Int64()
		if !ok || v < 0 || v > int64(^uint16(0)) {
			return 0, moerr.NewInvalidInputNoCtx("invalid ENUM index")
		}
		return members.ParseValue(uint16(v))
	case tree.P_uint64:
		v, ok := value.Uint64()
		if !ok || v > uint64(^uint16(0)) {
			return 0, moerr.NewInvalidInputNoCtx("invalid ENUM index")
		}
		return members.ParseValue(uint16(v))
	default:
		return members.ParseCollated(value.String(), collation)
	}
}

func mysqlSetIgnoreLiteralBits(domain *types.SetDomain, value *tree.NumVal) uint64 {
	if value.ValType == tree.P_int64 {
		if v, ok := value.Int64(); ok && v >= 0 {
			return domain.MaskValue(uint64(v))
		}
	}
	if value.ValType == tree.P_uint64 {
		if v, ok := value.Uint64(); ok {
			return domain.MaskValue(v)
		}
	}

	bits := uint64(0)
	for _, member := range strings.Split(value.String(), ",") {
		memberBits, err := domain.Parse(member)
		if err == nil {
			bits |= memberBits
		}
	}
	return bits
}

func isGeometryPlanType(typ *plan.Type) bool {
	return typ != nil && (typ.Id == int32(types.T_geometry) || typ.Id == int32(types.T_geometry32))
}

func isTypedArrayPlanType(typ *plan.Type) bool {
	return typ != nil && typ.Id == int32(types.T_json) && arrayPlanTypeString(typ) != ""
}

func arrayPlanTypeString(typ *plan.Type) string {
	if typ == nil {
		return ""
	}
	metadata := strings.TrimSpace(typ.GetEnumvalues())
	if strings.HasPrefix(strings.ToLower(metadata), "array(") {
		return metadata
	}
	return ""
}

func validateTypedArrayElementType(ctx context.Context, elem *tree.T) error {
	if elem == nil {
		return moerr.NewInternalError(ctx, "array type missing element type")
	}
	if elem.InternalType.Oid == uint32(defines.MYSQL_TYPE_TYPED_ARRAY) {
		if elem.InternalType.ArrayContents == nil {
			return moerr.NewInternalError(ctx, "array type missing element type")
		}
		return validateTypedArrayElementType(ctx, elem.InternalType.ArrayContents)
	}

	if isSupportedTypedArrayElementType(elem) {
		return nil
	}
	return moerr.NewInvalidInputf(ctx, "unsupported ARRAY element type %s", tree.String(&elem.InternalType, dialect.MYSQL))
}

func isSupportedTypedArrayElementType(elem *tree.T) bool {
	if elem == nil {
		return false
	}
	switch defines.MysqlType(elem.InternalType.Oid) {
	case defines.MYSQL_TYPE_BOOL,
		defines.MYSQL_TYPE_TINY,
		defines.MYSQL_TYPE_SHORT,
		defines.MYSQL_TYPE_LONG,
		defines.MYSQL_TYPE_INT24,
		defines.MYSQL_TYPE_LONGLONG,
		defines.MYSQL_TYPE_FLOAT,
		defines.MYSQL_TYPE_DOUBLE,
		defines.MYSQL_TYPE_DECIMAL,
		defines.MYSQL_TYPE_NEWDECIMAL,
		defines.MYSQL_TYPE_JSON,
		defines.MYSQL_TYPE_DATE,
		defines.MYSQL_TYPE_TIME,
		defines.MYSQL_TYPE_DATETIME,
		defines.MYSQL_TYPE_TIMESTAMP,
		defines.MYSQL_TYPE_YEAR,
		defines.MYSQL_TYPE_UUID:
		return true
	case defines.MYSQL_TYPE_STRING, defines.MYSQL_TYPE_VAR_STRING, defines.MYSQL_TYPE_VARCHAR:
		switch strings.ToLower(strings.TrimSpace(elem.InternalType.FamilyString)) {
		case "char", "varchar", "binary", "varbinary":
			return true
		default:
			return false
		}
	case defines.MYSQL_TYPE_BLOB:
		return strings.EqualFold(elem.InternalType.FamilyString, "blob")
	case defines.MYSQL_TYPE_TEXT:
		return strings.EqualFold(elem.InternalType.FamilyString, "text")
	default:
		return false
	}
}

// Geometry subtype and SRID are stored in the column type's Scale and Width
// (per docs/design/gisimpl.md §1.4), not in Enumvalues:
//
//   - Scale holds the geo.Subtype enum (0 GENERIC .. 7 GEOMETRYCOLLECTION).
//   - Width holds srid+1 when the column declares an SRID, or 0 when it does
//     not. The +1 offset preserves the "SRID defined vs unspecified"
//     distinction while still keeping the SRID in Width. Only SRID 0 and 4326
//     are meaningful for computation, so the int32 range of Width is ample.
func geometrySubtypeName(typ *plan.Type) string {
	if !isGeometryPlanType(typ) {
		return ""
	}
	return geometrySubtypeNameFromEnum(geo.Subtype(typ.Scale))
}

func geometrySRIDValue(typ *plan.Type) (uint32, bool) {
	if !isGeometryPlanType(typ) {
		return 0, false
	}
	return decodeGeometrySRIDWidth(typ.Width)
}

// geometrySubtypeEnum maps a subtype name (as it appears in DDL) to the
// geo.Subtype enum stored in Scale. "" and "GEOMETRY" map to GENERIC.
func geometrySubtypeEnum(name string) geo.Subtype {
	switch strings.ToUpper(strings.TrimSpace(name)) {
	case "POINT":
		return geo.POINT
	case "LINESTRING":
		return geo.LINESTRING
	case "POLYGON":
		return geo.POLYGON
	case "MULTIPOINT":
		return geo.MULTIPOINT
	case "MULTILINESTRING":
		return geo.MULTILINESTRING
	case "MULTIPOLYGON":
		return geo.MULTIPOLYGON
	case "GEOMETRYCOLLECTION":
		return geo.GEOMETRYCOLLECTION
	default:
		return geo.GENERIC
	}
}

// geometrySubtypeNameFromEnum is the inverse of geometrySubtypeEnum; GENERIC
// maps to "" (no subtype constraint), matching the convention callers expect.
func geometrySubtypeNameFromEnum(s geo.Subtype) string {
	if s == geo.GENERIC {
		return ""
	}
	return s.String()
}

func encodeGeometrySRIDWidth(srid uint32, defined bool) int32 {
	if !defined {
		return 0
	}
	return int32(srid + 1)
}

func decodeGeometrySRIDWidth(width int32) (uint32, bool) {
	if width <= 0 {
		return 0, false
	}
	return uint32(width - 1), true
}

func geometryMetadataString(subtype string, srid uint32, sridDefined bool) string {
	subtype = normalizeGeometrySubtype(subtype)
	if !sridDefined {
		return subtype
	}
	if subtype == "" {
		return fmt.Sprintf("SRID=%d", srid)
	}
	return fmt.Sprintf("%s;SRID=%d", subtype, srid)
}

func normalizeGeometrySubtype(subtype string) string {
	subtype = strings.ToUpper(strings.TrimSpace(subtype))
	switch subtype {
	case "", "GEOMETRY":
		return ""
	default:
		return subtype
	}
}

func geometrySubtypeCompatible(columnSubtype, valueSubtype string) bool {
	columnSubtype = strings.ToUpper(columnSubtype)
	valueSubtype = strings.ToUpper(valueSubtype)
	if columnSubtype == "" || columnSubtype == "GEOMETRY" {
		return true
	}
	if valueSubtype == "GEOMETRY" {
		return true
	}
	if valueSubtype == "" {
		return false
	}
	return columnSubtype == valueSubtype
}

func formatGeometrySRIDForError(srid uint32, defined bool) string {
	if !defined {
		return "UNSPECIFIED"
	}
	return strconv.FormatUint(uint64(srid), 10)
}

func mysqlSpecialTypeFuncNames(typ *plan.Type) (string, string, string, error) {
	switch {
	case isEnumPlanType(typ):
		return moEnumCastIndexToValueFun, moEnumCastValueToIndexFun, moEnumCastIndexValueToIndexFun, nil
	case isSetPlanType(typ):
		return moSetCastIndexToValueFun, moSetCastValueToIndexFun, moSetCastIndexValueToIndexFun, nil
	default:
		return "", "", "", moerr.NewInternalErrorNoCtx("not enum/set type")
	}
}

// Carry a stored ordinal or bitmap only through projections that retain
// the same member domain. A hidden bitmap must not widen a DISTINCT or
// set-operation equality key.
func (builder *QueryBuilder) canProjectMemberStorage(col *Expr, domain *plan.Type) bool {
	if col == nil || col.GetCol() == nil || !isEnumOrSetPlanType(domain) {
		return false
	}
	nodeID, ok := builder.tag2NodeID[col.GetCol().RelPos]
	if !ok {
		return false
	}
	distinctInputs := builder.specialStorageEqualityBoundaries(nodeID, isSetPlanType(domain))
	transparent := func(node *plan.Node, _ int32) bool {
		_, distinct := distinctInputs[node.NodeId]
		if distinct {
			return false
		}
		switch node.NodeType {
		case plan.Node_PROJECT, plan.Node_UNION, plan.Node_UNION_ALL,
			plan.Node_MINUS, plan.Node_MINUS_ALL, plan.Node_INTERSECT, plan.Node_INTERSECT_ALL:
			return true
		default:
			return false
		}
	}
	isMemberColumn := func(e *Expr) bool {
		e = unwrapSpecialDisplayWidening(e)
		if isNullLiteralExpr(e) {
			return true
		}
		raw := mysqlSpecialDisplayColumn(e)
		return raw.GetCol() != nil && raw.Typ.Id == domain.Id && sameTypeMemberDomain(&raw.Typ, domain)
	}
	return builder.projectedExprMatches(col, isMemberColumn, true, transparent, nil)
}

func (builder *QueryBuilder) projectedMemberValue(col *Expr, domain *plan.Type) (*Expr, bool, error) {
	if !builder.canProjectMemberStorage(col, domain) {
		return nil, false, nil
	}
	nullType := domain
	if isSetPlanType(domain) {
		nullType = &Type{Id: int32(types.T_uint64)}
	}
	value, ok, err := builder.materializeProjectedMySQLSpecialStorage(col, nil, nil, nullType)
	if ok && isSetPlanType(domain) {
		// The hidden slot is a plain uint64. Restore the domain only on this reference.
		value.Typ.Enumvalues, value.Typ.EnumCollation = domain.Enumvalues, domain.EnumCollation
	}
	return value, ok, err
}

// Preserve the original ordinal when display values cannot recover it.
func (builder *QueryBuilder) projectedNonReversibleEnumOrdinal(binding *Binding, pos int32) (*Expr, error) {
	if binding == nil || pos < 0 || int(pos) >= len(binding.mysqlSpecialOrderTypes) ||
		!isEnumPlanType(binding.mysqlSpecialOrderTypes[pos]) ||
		mysqlSpecialOrderTypeReversible(binding.mysqlSpecialOrderTypes[pos]) {
		return nil, nil
	}
	col := GetColExpr(*binding.types[pos], binding.tag, pos)
	ordinal, found, err := builder.projectedMemberValue(col, binding.mysqlSpecialOrderTypes[pos])
	if !found || err != nil {
		return nil, err
	}
	builder.recordQueryPublicationEnumOrdinal(col, ordinal)
	return ordinal, nil
}

// mysqlSpecialOrderTypeForExpr returns the storage type whose definition order
// belongs to a visible string expression. Provenance is deliberately narrow:
// an exact ENUM/SET display call originates it, and an exact ColRef may carry it
// through a query boundary. Any cast or other string expression clears it.
func (bc *BindContext) mysqlSpecialOrderTypeForExpr(expr *plan.Expr) *plan.Type {
	if expr == nil || !types.T(expr.Typ.Id).IsMySQLString() {
		return nil
	}

	if isEnumOrSetDisplayValueExpr(expr) {
		return DeepCopyType(&expr.GetF().Args[1].Typ)
	}

	col := expr.GetCol()
	if col == nil {
		return nil
	}
	if col.RelPos == bc.projectTag {
		if typ, recorded := bc.mysqlSpecialOrderTypes[col.ColPos]; recorded {
			return DeepCopyType(typ)
		}
	}
	if bc.groupTag > 0 && col.RelPos == bc.groupTag && col.ColPos >= 0 && int(col.ColPos) < len(bc.groups) {
		groupExpr := bc.groups[col.ColPos]
		if groupExpr == nil {
			return nil
		}
		if groupCol := groupExpr.GetCol(); groupCol != nil && groupCol.RelPos == bc.groupTag {
			return nil
		}
		return bc.mysqlSpecialOrderTypeForExpr(groupExpr)
	}
	binding := bc.bindingByTag[col.RelPos]
	if binding == nil || col.ColPos < 0 || int(col.ColPos) >= len(binding.mysqlSpecialOrderTypes) {
		return nil
	}
	return DeepCopyType(binding.mysqlSpecialOrderTypes[col.ColPos])
}

func (bc *BindContext) setMySQLSpecialOrderType(colPos int32, typ *plan.Type) {
	if bc.mysqlSpecialOrderTypes == nil {
		bc.mysqlSpecialOrderTypes = make(map[int32]*plan.Type)
	}
	bc.mysqlSpecialOrderTypes[colPos] = typ
}

func (bc *BindContext) mysqlSpecialOrderTypeForProject(colPos int32) *plan.Type {
	if typ, recorded := bc.mysqlSpecialOrderTypes[colPos]; recorded {
		return DeepCopyType(typ)
	}
	if colPos < 0 || int(colPos) >= len(bc.projects) {
		return nil
	}
	return bc.mysqlSpecialOrderTypeForExpr(bc.projects[colPos])
}

func mysqlSpecialOrderTypesCompatible(left, right *plan.Type) bool {
	return left != nil && right != nil && left.Id == right.Id && sameTypeMemberDomain(left, right)
}

func mysqlSpecialOrderTypeReversible(typ *plan.Type) bool {
	switch {
	case isSetPlanType(typ):
		domain, err := types.NewSetDomain(typ.Enumvalues, typ.EnumCollation)
		return err == nil && domain.DisplayReversible()
	case isEnumPlanType(typ):
		values, err := types.DecodeEnumMembers(typ.Enumvalues, typ.EnumEncoding)
		if err != nil {
			return false
		}
		seen := make(map[string]struct{}, len(values))
		for _, value := range values {
			// Ordinal zero also displays as an empty string. Explicitly padded
			// members can be selected differently by padded and unpadded input.
			if value == "" || (typ.EnumCollation != types.EnumCollationLegacy && strings.HasSuffix(value, " ")) {
				return false
			}
			key, err := types.EnumMemberKey(typ.EnumCollation, value)
			if err != nil {
				return false
			}
			if _, exists := seen[key]; exists {
				return false
			}
			seen[key] = struct{}{}
		}
		return true
	default:
		return false
	}
}

// mysqlSpecialEqualityHasStableDisplay reports whether equal stored values
// always produce the same display bytes. Unlike order-key reconstruction,
// this does not require each display value to identify a unique stored value.
func mysqlSpecialEqualityHasStableDisplay(typ *plan.Type) bool {
	if !isEnumPlanType(typ) {
		return mysqlSpecialOrderTypeReversible(typ)
	}
	members, err := types.DecodeEnumMembers(typ.Enumvalues, typ.EnumEncoding)
	if err != nil {
		return false
	}
	identity := typ.EnumCollation
	if identity == types.EnumCollationLegacy {
		identity = types.EnumCollationUTF8Bin
	}
	seen := make(map[string]string, len(members))
	for _, member := range members {
		key, err := types.EnumMemberKey(identity, member)
		if err != nil {
			return false
		}
		if previous, exists := seen[key]; exists && previous != member {
			return false
		}
		seen[key] = member
	}
	return true
}

func newNonReversibleMySQLSpecialOrderError(ctx context.Context) error {
	return moerr.NewNotSupported(ctx,
		"definition-order sorting of projected ENUM/SET values with non-unique display labels or ambiguous SET display values")
}

// mysqlSpecialNumericTypeForExpr also resolves correlated references using the
// same binder-bearing ancestor traversal as baseBindColRef. The temporary
// ColRef is only for provenance lookup; recovery keeps the original CorrColRef.
func (bc *BindContext) mysqlSpecialNumericTypeForExpr(expr *plan.Expr) *plan.Type {
	if bc == nil || expr == nil || !types.T(expr.Typ.Id).IsMySQLString() {
		return nil
	}
	corr := expr.GetCorr()
	if corr == nil {
		return bc.mysqlSpecialOrderTypeForExpr(expr)
	}
	if corr.Depth <= 0 {
		return nil
	}
	owner := bc
	for depth := int32(0); depth < corr.Depth; depth++ {
		owner = owner.parent
		for owner != nil && owner.binder == nil {
			owner = owner.parent
		}
		if owner == nil {
			return nil
		}
	}
	return owner.mysqlSpecialOrderTypeForExpr(&plan.Expr{
		Typ:  expr.Typ,
		Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: corr.RelPos, ColPos: corr.ColPos}},
	})
}

func (bc *BindContext) mysqlSpecialNumericTypeForProject(colPos int32) *plan.Type {
	if typ, recorded := bc.mysqlSpecialOrderTypes[colPos]; recorded {
		return DeepCopyType(typ)
	}
	if colPos < 0 || int(colPos) >= len(bc.projects) {
		return nil
	}
	return bc.mysqlSpecialNumericTypeForExpr(bc.projects[colPos])
}

// Compound keys are display columns. Decode them only for an established
// numeric contract, without adding storage columns to the set equality tuple.
func (bc *BindContext) compoundNumericOrderTypeForExpr(expr *plan.Expr) *plan.Type {
	if bc.compoundOrderInputTag != 0 && expr != nil && types.T(expr.Typ.Id).IsMySQLString() {
		if col := expr.GetCol(); col != nil && col.RelPos == bc.compoundOrderInputTag {
			return bc.mysqlSpecialOrderTypes[col.ColPos]
		}
	}
	return nil
}

func (bc *BindContext) mysqlSpecialNumericOperandType(expr *plan.Expr) *plan.Type {
	if typ := bc.compoundNumericOrderTypeForExpr(expr); typ != nil {
		return typ
	}
	return bc.mysqlSpecialNumericTypeForExpr(expr)
}

// For a direct UNION ALL, carry the stored number alongside the label
// instead of decoding the label for every row.
func (builder *QueryBuilder) numericOrderOperand(ctx context.Context, bc *BindContext, expr *Expr, domain *Type) (*Expr, error) {
	if builder != nil && bc.compoundNumericOrderTypeForExpr(expr) != nil && builder.canProjectOrderStorage(expr.GetCol(), domain) {
		nullType := domain
		if isSetPlanType(domain) {
			nullType = &Type{Id: int32(types.T_uint64)}
		}
		if raw, found, err := builder.materializeProjectedMySQLSpecialStorage(expr, nil, nil, nullType); found || err != nil {
			return raw, err
		}
	}
	return makeMySQLSpecialNumericValue(ctx, expr, domain)
}

// Check both arms before adding a hidden slot. Do not change a set equality
// key or duplicate the evaluation of a computed expression.
func (builder *QueryBuilder) canProjectOrderStorage(col *plan.ColRef, domain *Type) bool {
	id, ok := builder.tag2NodeID[col.RelPos]
	if !ok {
		return false
	}
	union := builder.qry.Nodes[id]
	if union.NodeType != plan.Node_UNION_ALL || col.ColPos < 0 || int(col.ColPos) >= len(union.ProjectList) {
		return false
	}
	for _, child := range union.Children {
		arm := builder.qry.Nodes[child]
		if arm.NodeType != plan.Node_PROJECT || len(arm.ProjectList) != len(union.ProjectList) {
			return false
		}
		value := unwrapSpecialDisplayWidening(arm.ProjectList[col.ColPos])
		if isNullLiteralExpr(value) {
			continue
		}
		raw := mysqlSpecialDisplayColumn(value)
		if raw.GetCol() == nil || !mysqlSpecialOrderTypesCompatible(&raw.Typ, domain) {
			return false
		}
	}
	return true
}

// useStoredMySQLSpecialTypesForNumericContractWithProvenance extends the
// structural row-level rewrite with a narrow recovery for display values that
// crossed a GROUP BY or transparent query boundary. It only rewrites operands
// whose resolved function contract is numeric and whose source provenance is
// still the exact ENUM/SET display value.
func (b *baseBinder) useStoredMySQLSpecialTypesForNumericContractWithProvenance(
	ctx context.Context,
	name string,
	args []*plan.Expr,
) ([]*plan.Expr, error) {
	if isMembershipList(name, args) {
		return b.bindNumericMembership(ctx, name, args)
	}
	result := useStoredMySQLSpecialTypesForNumericContract(ctx, name, args)
	if b == nil || b.ctx == nil {
		return result, nil
	}

	// A compound display must not turn VARCHAR + VARCHAR into arithmetic.
	// For numeric consumers, recover the compound inputs together or leave
	// the original binding intact. Decoding only one side can coerce the
	// other side's display label to a number instead of its storage value.
	concatenates := name == "+" && stringPlusConcatenates(args)
	operandType := b.ctx.mysqlSpecialNumericTypeForExpr
	if b.ctx.compoundOrderInputTag != 0 && !concatenates {
		operandType = b.ctx.mysqlSpecialNumericOperandType
		for _, arg := range args {
			if typ := b.ctx.compoundNumericOrderTypeForExpr(arg); typ != nil && !mysqlSpecialOrderTypeReversible(typ) {
				operandType = b.ctx.mysqlSpecialNumericTypeForExpr
				break
			}
		}
	}

	hasSpecial, hasProvenanceCandidate := false, false
	for _, arg := range args {
		if _, direct := storedMySQLSpecialTypeExpr(arg); direct {
			hasSpecial = true
		} else if operandType(arg) != nil {
			hasSpecial, hasProvenanceCandidate = true, true
		}
	}
	if !hasSpecial {
		return result, nil
	}

	// An operator such as '+' may resolve two display strings as concatenation.
	// A proven special column still uses the numeric operator contract.
	if concatenates {
		var numeric []*plan.Expr
		for i, arg := range args {
			raw, direct := storedMySQLSpecialTypeExpr(arg)
			typ := operandType(arg)
			if !direct && typ == nil {
				continue
			}
			if !direct {
				if !mysqlSpecialOrderTypeReversible(typ) {
					return nil, moerr.NewNYI(ctx, "numeric expression with non-reversible ENUM/SET display")
				}
				var err error
				raw, err = makeMySQLSpecialNumericValue(ctx, arg, typ)
				if err != nil {
					return nil, err
				}
			}
			if numeric == nil {
				numeric = append([]*plan.Expr(nil), result...)
			}
			numeric[i] = raw
		}
		if numeric != nil {
			return numeric, nil
		}
	}

	if !hasProvenanceCandidate {
		return result, nil
	}
	targets, shouldCast := mysqlSpecialNumericFunctionTargets(ctx, name, args)
	if !shouldCast {
		return result, nil
	}

	changed := false
	for i, arg := range args {
		if !targets[i].IsNumeric() {
			continue
		}
		if _, direct := storedMySQLSpecialTypeExpr(arg); direct {
			continue
		}
		if err := rejectNonReversibleCorrelatedNumeric(ctx, b.ctx, arg); err != nil {
			return nil, err
		}
		storageType := operandType(arg)
		if storageType == nil || !mysqlSpecialOrderTypeReversible(storageType) {
			continue
		}

		recovered, err := b.builder.numericOrderOperand(ctx, b.ctx, arg, storageType)
		if err != nil {
			return nil, err
		}
		if !changed {
			result = append([]*plan.Expr(nil), result...)
			changed = true
		}
		result[i] = recovered
	}
	return result, nil
}

// An IN list has no scalar overload for (display, tuple). Only an
// all-numeric list (ignoring NULLs) selects the stored ordinal or bitmap.
// Mixed lists resolve each comparison in the IN binder.
func (b *baseBinder) bindNumericMembership(ctx context.Context, name string, args []*plan.Expr) ([]*plan.Expr, error) {
	if b != nil && b.ctx != nil {
		if err := b.rejectUnprovenCorrelatedSpecialIn(ctx, name, args); err != nil {
			return nil, err
		}
	}
	// Only a display string can need recovery. Avoid scanning a numeric
	// list again for ordinary integer columns.
	if !types.T(args[0].Typ.Id).IsMySQLString() || !mysqlSpecialNumericInList(name, args) {
		return args, nil
	}
	if raw, ok := storedMySQLSpecialTypeExpr(args[0]); ok {
		return []*plan.Expr{raw, args[1]}, nil
	}
	if b == nil || b.ctx == nil {
		return args, nil
	}
	typ := b.ctx.mysqlSpecialNumericOperandType(args[0])
	if typ == nil || !mysqlSpecialOrderTypeReversible(typ) {
		return args, nil
	}
	raw, err := b.builder.numericOrderOperand(ctx, b.ctx, args[0], typ)
	if err != nil {
		return nil, err
	}
	return []*plan.Expr{raw, args[1]}, nil
}

// A mixed or dynamic IN list may compare a display value numerically.
// Only NULL and literal string members are known to need no numeric recovery.
func mysqlSpecialInListMayNeedNumeric(name string, args []*plan.Expr) bool {
	if !isMembershipList(name, args) {
		return false
	}
	for _, member := range args[1].GetList().List {
		if !mysqlSpecialInOperandIsLexical(member) {
			return true
		}
	}
	return false
}

func mysqlSpecialInOperandIsLexical(expr *plan.Expr) bool {
	lit := expr.GetLit()
	return lit != nil && (lit.Isnull || (lit.Src == nil && types.T(expr.Typ.Id).IsMySQLString()))
}

func correlatedMySQLSpecialDisplay(bindCtx *BindContext, expr *plan.Expr) bool {
	if bindCtx == nil || expr == nil || !hasCorrCol(expr) {
		return false
	}
	if _, raw := storedMySQLSpecialTypeExpr(expr); raw {
		return true
	}
	return bindCtx.mysqlSpecialNumericTypeForExpr(expr) != nil
}

// IN expands some lists into separate comparisons. Do not let that expansion
// lose correlated special-type provenance on either side of a numeric test.
func (b *baseBinder) rejectUnprovenCorrelatedSpecialIn(ctx context.Context, name string, args []*plan.Expr) error {
	if correlatedMySQLSpecialDisplay(b.ctx, args[0]) && mysqlSpecialInListMayNeedNumeric(name, args) {
		// A direct display wrapper still has the original stored value. The
		// existing IN owner uses it for an entirely numeric, static list.
		_, raw := storedMySQLSpecialTypeExpr(args[0])
		proven := raw && mysqlSpecialNumericInList(name, args)
		for _, member := range args[1].GetList().List {
			lit := member.GetLit()
			if containsDynamicParam(member) || (lit != nil && lit.Src != nil) {
				proven = false
			}
		}
		if !proven {
			return moerr.NewNYI(ctx, "correlated special IN comparison requires a proven numeric contract")
		}
	}
	if !mysqlSpecialInOperandIsLexical(args[0]) {
		for _, member := range args[1].GetList().List {
			if correlatedMySQLSpecialDisplay(b.ctx, member) {
				return moerr.NewNYI(ctx, "correlated special IN comparison requires a proven numeric contract")
			}
		}
	}
	return nil
}

// A correlated grouped display with an ambiguous domain cannot be converted
// back to its stored ordinal or bitmap without guessing.
func rejectNonReversibleCorrelatedNumeric(ctx context.Context, bindCtx *BindContext, expr *plan.Expr) error {
	if bindCtx != nil && hasCorrCol(expr) {
		if _, raw := storedMySQLSpecialTypeExpr(expr); raw {
			return nil
		}
		if typ := bindCtx.mysqlSpecialNumericTypeForExpr(expr); typ != nil && !mysqlSpecialOrderTypeReversible(typ) {
			return moerr.NewNYI(ctx, "numeric correlated value with non-reversible ENUM/SET display")
		}
	}
	return nil
}

// DISTINCT and ORDER BY can forward a hidden ordinal/bitmap in place of
// the visible member. An intervening order projection can change the tag
// but preserves both slot positions. Never invert the display string.
func (bc *BindContext) visibleMemberResult(project *Expr, pos int32) *Expr {
	if bc == nil || pos < 0 || int(pos) >= len(bc.projects) {
		return nil
	}
	visible := bc.projects[pos]
	if col := project.GetCol(); col != nil {
		if raw, ok := bc.mysqlSpecialRawProjectPositions[pos]; ok && col.ColPos == raw {
			return GetColExpr(*projectedColumnType(visible), col.RelPos, pos)
		}
		return nil
	}

	// For a non-reversible SET, appendResultProjectionNode materializes
	// the bitmap from the visible slot itself. Reuse that slot for text
	// peers without undoing a conversion from another slot or domain.
	fn := project.GetF()
	if fn == nil || fn.Func.GetObjName() != moSetCastValueToIndexFun || len(fn.Args) < 2 ||
		!ambiguousSetDisplay(visible) || !sameTypeMemberDomain(&project.Typ, &visible.GetF().Args[1].Typ) {
		return nil
	}
	col := fn.Args[1].GetCol()
	if col == nil || col.ColPos != pos {
		return nil
	}
	return GetColExpr(*projectedColumnType(visible), col.RelPos, pos)
}

// A scalar consumes the visible label, even when its caller later needs a number.
func (b *baseBinder) useVisibleScalarResult(expr *plan.Expr) {
	sub := expr.GetSub()
	if sub == nil || sub.Typ != plan.SubqueryRef_SCALAR || sub.RowSize != 1 || !isEnumOrSetPlanType(&expr.Typ) {
		return
	}
	node, ctx := b.subqueryNodeAndContext(expr)
	if node == nil || node.NodeType != plan.Node_PROJECT || ctx == nil || len(ctx.results) != 1 || len(node.ProjectList) != 1 {
		return
	}
	display := ctx.visibleMemberResult(node.ProjectList[0], 0)
	if display == nil {
		return
	}
	node.ProjectList[0], ctx.results[0] = display, display
	expr.Typ = display.Typ
	expr.Typ.NotNullable = false
}

// A string scalar is a member label only when the projection still has
// its original ENUM/SET provenance. Explicit string expressions opt out.
func (builder *QueryBuilder) scalarMemberLabel(expr *plan.Expr) bool {
	sub := expr.GetSub()
	if builder == nil || sub == nil || sub.Typ != plan.SubqueryRef_SCALAR || sub.RowSize != 1 ||
		sub.NodeId < 0 || int(sub.NodeId) >= len(builder.ctxByNode) || !types.T(expr.Typ.Id).IsMySQLString() {
		return false
	}
	ctx := builder.ctxByNode[sub.NodeId]
	return ctx != nil && (ctx.projectsScalarMemberLabel || ctx.mysqlSpecialNumericTypeForProject(0) != nil)
}

// A cached literal can still depend on a parameter or session value.
func hasSourcedLiteral(expr *plan.Expr) bool {
	if expr.GetLit().GetSrc() != nil {
		return true
	}
	return slices.ContainsFunc(scalarExprChildren(expr), hasSourcedLiteral)
}

// Prove the bound predicate, not its SQL spelling. Parameters, session
// inputs, volatile calls and warnings must stay on the execution path.
func (builder *QueryBuilder) singletonFilterTrue(expr *plan.Expr) bool {
	if lit := expr.GetLit(); lit != nil {
		return lit.Src == nil && !lit.Isnull && lit.GetBval()
	}
	if builder.compCtx == nil || !rule.IsConstant(expr, false) || evaluationCountMatters(expr) || hasSourcedLiteral(expr) ||
		defines.IsAuthorizationViewBinding(builder.GetContext()) || builder.odkuValidationParams != nil {
		return false
	}
	folded, err := ConstantFold(batch.EmptyForConstFoldBatch, DeepCopyExpr(expr), builder.compCtx.GetProcess(), false, true)
	return err == nil && folded.GetLit() != nil && folded.GetLit().Src == nil && folded.GetLit().GetBval()
}

// Only look through operators that preserve one implicit row within the
// same query block. In particular, no input-dependent filter may be lost.
func (builder *QueryBuilder) singletonMemberProjection(id int32) *plan.Expr {
	if builder.qry == nil || id < 0 || int(id) >= len(builder.ctxByNode) {
		return nil
	}
	ctx := builder.ctxByNode[id]
	if ctx == nil || len(ctx.projects) == 0 || len(ctx.results) != 1 {
		return nil
	}
	for id >= 0 && int(id) < len(builder.qry.Nodes) && int(id) < len(builder.ctxByNode) && builder.ctxByNode[id] == ctx {
		node := builder.qry.Nodes[id]
		if node == nil || node.RankOption != nil || len(node.BlockFilterList) != 0 {
			return nil
		}
		if node.Offset != nil {
			if n, literal := getLiteralUint64(node.Offset); !literal || n != 0 || node.Offset.GetLit().Src != nil {
				return nil
			}
		}
		for _, filter := range node.FilterList {
			if !builder.singletonFilterTrue(filter) {
				return nil
			}
		}
		// Ordering the lone result by itself (or its member key) is a no-op.
		// Extra expressions may have effects or errors and cannot be elided.
		for _, order := range node.OrderBy {
			col := order.Expr.GetCol()
			if col == nil || col.RelPos != ctx.projectTag || (col.ColPos != 0 && col.ColPos != ctx.mysqlSpecialRawProjectPositions[0]) {
				return nil
			}
		}
		if node.Limit != nil {
			if n, literal := getLiteralUint64(node.Limit); !literal || n == 0 || node.Limit.GetLit().Src != nil {
				return nil
			}
		}
		switch node.NodeType {
		case plan.Node_VALUE_SCAN:
			if singleRowSetInput(node) {
				return ctx.projects[0]
			}
			return nil
		case plan.Node_PROJECT, plan.Node_DISTINCT, plan.Node_FILTER, plan.Node_SORT:
			if len(node.Children) != 1 || node.Children[0] >= id {
				return nil
			}
			id = node.Children[0]
		default:
			return nil
		}
	}
	return nil
}

// Only expose a direct outer column when the SELECT cannot suppress its row.
func (builder *QueryBuilder) noFromSpecialScalarProjection(bindCtx *BindContext, ast tree.Expr, expr *plan.Expr) *plan.Expr {
	if builder == nil || bindCtx == nil || expr == nil || expr.GetSub() == nil ||
		expr.GetSub().Typ != plan.SubqueryRef_SCALAR || expr.GetSub().RowSize != 1 {
		return nil
	}
	subquery, ok := scalarSubqueryExpr(ast)
	if !ok || subquery.Exists {
		return nil
	}
	var selectStmt *tree.Select
	switch stmt := subquery.Select.(type) {
	case *tree.Select:
		selectStmt = stmt
	case *tree.ParenSelect:
		selectStmt = stmt.Select
	}
	if selectStmt == nil || selectStmt.With != nil ||
		selectStmt.RankOption != nil || selectStmt.TimeWindow != nil {
		return nil
	}
	clause, ok := selectStmt.Select.(*tree.SelectClause)
	if !ok || clause.GroupBy != nil || clause.Having != nil ||
		len(clause.Exprs) != 1 || clause.From == nil || len(clause.From.Tables) != 1 {
		return nil
	}
	if _, ok := unwrapParenExpr(clause.Exprs[0].Expr).(*tree.UnresolvedName); !ok {
		return nil
	}
	project := builder.singletonMemberProjection(expr.GetSub().NodeId)
	if project == nil {
		return nil
	}
	corr := project.GetCorr()
	if corr == nil {
		fn := project.GetF()
		raw, valid := storedMySQLSpecialTypeExpr(project)
		if !valid || fn == nil || fn.Func == nil || fn.Args[0].GetLit().Src != nil {
			return nil
		}
		id, overload := function.DecodeOverloadID(fn.Func.Obj)
		if _, exists := function.GetFunctionByIdWithoutError(fn.Func.Obj); !exists {
			return nil
		}
		if !((id == function.CAST_INDEX_TO_VALUE && ((overload == 0 && len(fn.Args) == 2) ||
			(overload == 1 && len(fn.Args) == 3 && fn.Args[2].GetLit().Src == nil))) ||
			(id == function.CAST_INDEX_TO_SET_VALUE && ((overload == 0 && len(fn.Args) == 2) ||
				(overload == 1 && len(fn.Args) == 3 && fn.Args[2].GetLit().Src == nil)))) {
			return nil
		}
		corr = raw.GetCorr()
	}
	if corr == nil || corr.Depth != 1 {
		return nil
	}
	exposed, remainsCorrelated := decreaseDepth(DeepCopyExpr(project))
	if remainsCorrelated {
		return nil
	}
	if _, raw := storedMySQLSpecialTypeExpr(exposed); !raw && bindCtx.mysqlSpecialNumericTypeForExpr(exposed) == nil {
		return nil
	}
	return exposed
}

// A materialized label participates in arithmetic as a DOUBLE. Against
// an exact number it needs the MySQL numeric prefix, without rounding
// either the label or the other operand. The comparison key reserves one
// integral digit for overflow and one fractional digit for a remainder.
func (b *baseBinder) numericScalarLabel(name string, args []*Expr, label *Expr) (*Expr, error) {
	switch name {
	case "=", "<=>", "!=", "<>", "<", "<=", ">", ">=", "between":
		var whole, scale int32
		for _, arg := range args {
			if arg == label || isNullLiteralExpr(arg) || b.builder.scalarMemberLabel(arg) {
				continue
			}
			t := makeTypeByPlan2Expr(arg)
			if digits, ok := function.IntegerDecimalDigits(t); ok {
				whole = max(whole, digits)
			} else if t.IsDecimal() {
				if t.Width <= 0 {
					t.Width = t.Oid.ToType().Width
				}
				whole = max(whole, t.Width-t.Scale)
				scale = max(scale, t.Scale)
			} else {
				return appendCastBeforeExpr(b.GetContext(), label, makeSimplePlan2Type(types.T_float64))
			}
		}
		if whole+scale > 0 {
			precision := whole + scale + 2
			oid := types.T_decimal128
			if precision > 38 {
				oid = types.T_decimal256
			}
			if precision > 76 {
				return nil, moerr.NewNotSupported(b.GetContext(), "exact scalar comparison exceeds decimal precision")
			}
			target := types.New(oid, precision, scale+1)
			return appendCastBeforeExprWithOverload(b.GetContext(), label, makePlan2Type(&target), function.NumericPrefixCastOverload)
		}
	}
	return appendCastBeforeExpr(b.GetContext(), label, makeSimplePlan2Type(types.T_float64))
}

// A singleton column can expose its storage value. A scalar label in a
// numeric expression uses MySQL's string-to-number conversion instead.
func (b *baseBinder) bindSpecialScalarArgs(name string, astArgs []tree.Expr, args []*plan.Expr) ([]*plan.Expr, error) {
	if len(astArgs) != len(args) {
		return args, nil
	}
	if (name == "in" || name == "not_in" || name == "partition_in") && len(args) == 2 &&
		args[1].GetList() != nil && !mysqlSpecialInOperandIsLexical(args[0]) {
		if tuple, ok := unwrapParenExpr(astArgs[1]).(*tree.Tuple); ok && len(tuple.Exprs) == len(args[1].GetList().List) {
			for i, member := range args[1].GetList().List {
				if b.builder.noFromSpecialScalarProjection(b.ctx, tuple.Exprs[i], member) != nil {
					return nil, moerr.NewNYI(b.GetContext(), "numeric scalar IN list needs a proven lossless shared type")
				}
			}
		}
	}
	var result, staged []*plan.Expr
	var candidates []bool
	var targets []types.Type
	var resolved bool
	for i, arg := range args {
		if arg.GetSub() == nil {
			continue
		}
		if exposed := b.builder.noFromSpecialScalarProjection(b.ctx, astArgs[i], arg); exposed != nil {
			if staged == nil {
				staged = slices.Clone(args)
				candidates = make([]bool, len(args))
			}
			staged[i], candidates[i] = exposed, true
			continue
		}
		if !b.builder.scalarMemberLabel(arg) {
			continue
		}
		// Resolve once from the unmodified types so lexical comparisons stay
		// lexical. Like a direct member, a label makes string + string numeric.
		if name != "+" || !stringPlusConcatenates(args) {
			if !resolved {
				resolved = true
				if t, ok := mysqlSpecialDisplayCastTargets(b.GetContext(), name, args); ok {
					targets = t
				}
			}
			if targets == nil || !targets[i].IsNumeric() {
				continue
			}
		}
		if result == nil {
			result = slices.Clone(args)
		}
		value, err := b.numericScalarLabel(name, args, arg)
		if err != nil {
			return nil, err
		}
		result[i] = value
	}
	if staged == nil {
		if result == nil {
			return args, nil
		}
		return result, nil
	}
	if candidates[0] && mysqlSpecialInListMayNeedNumeric(name, staged) && !mysqlSpecialNumericInList(name, staged) {
		return nil, moerr.NewNYI(b.GetContext(), "numeric scalar IN list needs a proven lossless shared type")
	}
	rewritten, err := b.useStoredMySQLSpecialTypesForNumericContractWithProvenance(b.GetContext(), name, staged)
	if err != nil {
		return nil, err
	}
	for i, candidate := range candidates {
		if !candidate {
			continue
		}
		value := rewritten[i]
		if value == staged[i] {
			if typ := b.ctx.mysqlSpecialNumericTypeForExpr(staged[i]); typ != nil && !mysqlSpecialOrderTypeReversible(typ) {
				targets, hasTargets := mysqlSpecialNumericFunctionTargets(b.GetContext(), name, staged)
				if (hasTargets && targets[i].IsNumeric()) || (i == 0 && mysqlSpecialNumericInList(name, staged)) {
					return nil, moerr.NewNYI(b.GetContext(), "numeric scalar with non-reversible ENUM/SET display")
				}
			}
			continue
		}
		if result == nil {
			result = append([]*plan.Expr(nil), args...)
		}
		result[i] = value
		if i == 0 && mysqlSpecialNumericInList(name, staged) {
			// Reuse the IN owner's typed vector so grouped recovery executes
			// once. Do not round fractional or otherwise unsafe members.
			if types.T(result[i].Typ.Id) == types.T_enum {
				intType := types.T_int64.ToType()
				result[i], err = appendCastBeforeExpr(b.GetContext(), result[i], makePlan2Type(&intType))
				if err != nil {
					return nil, err
				}
			}
			list := DeepCopyExpr(args[1])
			for _, member := range list.GetList().List {
				if lit := member.GetLit(); lit != nil && lit.Isnull {
					if lit.Src != nil {
						return nil, moerr.NewNYI(b.GetContext(), "numeric scalar IN list needs a proven lossless shared type")
					}
					member.Typ = result[i].Typ
					member.Typ.NotNullable = false
				} else {
					memberType, targetType := makeTypeByPlan2Expr(member), makeTypeByPlan2Expr(result[i])
					if (member.GetP() != nil && !memberType.Eq(targetType)) || !checkNoNeedCast(memberType, targetType, member) {
						return nil, moerr.NewNYI(b.GetContext(), "numeric scalar IN list needs a proven lossless shared type")
					}
				}
			}
			result[1] = list
		}
	}
	if result != nil {
		return result, nil
	}
	return args, nil
}

func makeMySQLSpecialNumericValue(
	ctx context.Context,
	displayExpr *plan.Expr,
	storageType *plan.Type,
) (*plan.Expr, error) {
	if isEnumPlanType(storageType) || isSetPlanType(storageType) {
		numericExpr, err := makeMySQLSpecialOrderKey(ctx, displayExpr, storageType)
		if err != nil {
			return nil, err
		}
		if isEnumPlanType(storageType) {
			return numericExpr, nil
		}
		// The SET value-to-index function returns an ordinary uint64 bitmap.
		// Do not let later SET-aware casts reinterpret it as a display value.
		numericExpr.Typ.Enumvalues = ""
		numericExpr.Typ.EnumEncoding = 0
		numericExpr.Typ.EnumCollation = 0
		return numericExpr, nil
	}
	return nil, moerr.NewInternalError(ctx, "invalid ENUM/SET numeric provenance")
}

// makeMySQLSpecialOrderKey restores definition-order comparison after a query
// boundary. The display-to-index conversion is allowed only when it is a true
// inverse; ambiguous ENUM/SET definitions must never silently collapse storage
// values that have the same display value.
func makeMySQLSpecialOrderKey(ctx context.Context, displayExpr *plan.Expr, storageType *plan.Type) (*plan.Expr, error) {
	if !mysqlSpecialOrderTypeReversible(storageType) {
		return nil, newNonReversibleMySQLSpecialOrderError(ctx)
	}
	var name string
	var args []*plan.Expr
	if isEnumPlanType(storageType) {
		name = moEnumDisplayToIndexFun
		args = []*plan.Expr{makePlan2StringConstExprWithType(storageType.Enumvalues), DeepCopyExpr(displayExpr),
			makePlan2Int64ConstExprWithType(int64(storageType.EnumEncoding))}
	} else {
		_, valueToIndex, _, err := mysqlSpecialTypeFuncNames(storageType)
		if err != nil {
			return nil, err
		}
		name, args = valueToIndex, enumValueToIndexArgs(storageType, DeepCopyExpr(displayExpr))
	}
	orderKey, err := BindFuncExprImplByPlanExpr(ctx, name, args)
	if err != nil {
		return nil, err
	}
	orderKey.Typ.NotNullable = displayExpr.Typ.NotNullable
	orderKey.Typ.Enumvalues = storageType.Enumvalues
	orderKey.Typ.EnumEncoding = storageType.EnumEncoding
	orderKey.Typ.EnumCollation = storageType.EnumCollation
	return orderKey, nil
}

func funcCastForGeometryType(ctx context.Context, expr *Expr, targetType Type) (*Expr, error) {
	if !isGeometryPlanType(&targetType) {
		return expr, nil
	}
	targetType.NotNullable = expr.Typ.NotNullable
	if types.T(expr.Typ.Id) == types.T_any || isNullLiteralExpr(expr) {
		expr.Typ = targetType
		return expr, nil
	}

	// SRID is enforced here at bind time, from the types (the WKB payload does
	// not carry an SRID). A SRID-constrained column requires the value to carry
	// the same SRID; an unconstrained column (Width 0) accepts any SRID.
	if columnSRID, columnDefined := geometrySRIDValue(&targetType); columnDefined {
		valueSRID, _ := geometrySRIDValue(&expr.Typ)
		if valueSRID != columnSRID {
			return nil, moerr.NewInvalidInputf(ctx,
				"The SRID of the geometry does not match the SRID of the column. The SRID of the geometry is %d, but the SRID of the column is %d.",
				valueSRID, columnSRID)
		}
	}

	if isGeometryPlanType(&expr.Typ) && expr.Typ.Id == targetType.Id &&
		expr.Typ.Scale == targetType.Scale && expr.Typ.Width == targetType.Width {
		expr.Typ = targetType
		return expr, nil
	}

	// The runtime cast_geometry_to_subtype validates the value's subtype and
	// normalizes the stored bytes to WKB. It needs the column subtype name and,
	// for a GEOMETRY32 column, a "32:" prefix so the bytes are written as
	// float32-coordinate WKB.
	targetMetadata := geometrySubtypeName(&targetType)
	if types.T(targetType.Id) == types.T_geometry32 {
		targetMetadata = "32:" + targetMetadata
	}
	args := make([]*Expr, 2)
	binder := NewDefaultBinder(ctx, nil, nil, targetType, nil)
	targetSubtypeExpr, err := binder.BindExpr(tree.NewNumVal(targetMetadata, targetMetadata, false, tree.P_char), 0, false)
	if err != nil {
		return nil, err
	}
	args[0] = targetSubtypeExpr
	args[1] = expr

	castedExpr, err := BindFuncExprImplByPlanExpr(ctx, moGeometryCastToSubtypeFun, args)
	if err != nil {
		return nil, err
	}
	castedExpr.Typ = targetType
	return castedExpr, nil
}

func funcCastForTypedArrayType(ctx context.Context, expr *Expr, targetType Type) (*Expr, error) {
	if !isTypedArrayPlanType(&targetType) {
		return expr, nil
	}
	targetType.NotNullable = expr.Typ.NotNullable
	if types.T(expr.Typ.Id) == types.T_any || isNullLiteralExpr(expr) {
		expr.Typ = targetType
		return expr, nil
	}
	if isTypedArrayPlanType(&expr.Typ) && expr.Typ.GetEnumvalues() == targetType.GetEnumvalues() {
		expr.Typ = targetType
		return expr, nil
	}

	jsonType := plan.Type{Id: int32(types.T_json), NotNullable: expr.Typ.NotNullable}
	jsonExpr, err := forceCastExpr(ctx, expr, jsonType)
	if err != nil {
		return nil, err
	}

	args := make([]*Expr, 2)
	binder := NewDefaultBinder(ctx, nil, nil, targetType, nil)
	targetArrayTypeExpr, err := binder.BindExpr(tree.NewNumVal(targetType.Enumvalues, targetType.Enumvalues, false, tree.P_char), 0, false)
	if err != nil {
		return nil, err
	}
	args[0] = targetArrayTypeExpr
	args[1] = jsonExpr

	castedExpr, err := BindFuncExprImplByPlanExpr(ctx, moJsonCastToArrayFun, args)
	if err != nil {
		return nil, err
	}
	castedExpr.Typ = targetType
	return castedExpr, nil
}

func isNullLiteralExpr(expr *Expr) bool {
	if expr == nil {
		return false
	}
	lit, ok := expr.Expr.(*plan.Expr_Lit)
	return ok && lit.Lit != nil && lit.Lit.Isnull
}

type enumDomainKey struct {
	values   string
	encoding uint32
}

type enumDomainInfo struct {
	key              enumDomainKey
	valid, validated bool
	width            int32
	widthKnown       bool
}

func (builder *QueryBuilder) enumDomain(values string, encoding uint32, create bool) *enumDomainInfo {
	if builder == nil {
		return nil
	}
	key := enumDomainKey{values: values, encoding: encoding}
	// A statement often revisits the same large definition. Check the last
	// entry first to avoid repeatedly hashing the complete encoded domain.
	if info := builder.lastEnumDomain; info != nil && info.key == key {
		return info
	}
	info := builder.enumDomains[key]
	if info == nil && create {
		info = &enumDomainInfo{key: key}
		if builder.enumDomains == nil {
			builder.enumDomains = make(map[enumDomainKey]*enumDomainInfo)
		}
		builder.enumDomains[key] = info
	}
	builder.lastEnumDomain = info
	return info
}

func (builder *QueryBuilder) validEnumDomain(values string, encoding uint32) bool {
	if builder == nil {
		return types.ValidateEnumMembers(values, encoding) == nil
	}
	info := builder.enumDomain(values, encoding, true)
	if info.validated {
		return info.valid
	}
	info.valid = types.ValidateEnumMembers(values, encoding) == nil
	info.validated = true
	return info.valid
}

// rememberEnumDomainWidth is called only for a freshly bound display wrapper,
// whose domain literal width was calculated by the normal literal constructor.
func (builder *QueryBuilder) rememberEnumDomainWidth(typ *plan.Type, display *plan.Expr) {
	if builder == nil || !isEnumPlanType(typ) || display == nil || display.GetF() == nil || len(display.GetF().Args) == 0 {
		return
	}
	info := builder.enumDomain(typ.Enumvalues, typ.EnumEncoding, true)
	if info.widthKnown {
		return
	}
	info.width = display.GetF().Args[0].Typ.Width
	info.widthKnown = true
}

func (builder *QueryBuilder) enumDomainLiteral(typ *plan.Type) *plan.Expr {
	if info := builder.enumDomain(typ.Enumvalues, typ.EnumEncoding, false); info != nil && info.widthKnown {
		return makePlan2StringConstExprWithWidth(typ.Enumvalues, info.width)
	}
	return makePlan2StringConstExprWithType(typ.Enumvalues)
}

// validMySQLSpecialDisplayCall recognizes only a well-formed presentation
// wrapper for its stored operand. Dynamic or mismatched definitions must still
// execute their conversion and cannot be unwrapped to bypass an error.
func validMySQLSpecialDisplayCall(fn *plan.Function) bool {
	return validMySQLSpecialDisplayCallForBuilder(fn, nil)
}

func validMySQLSpecialDisplayCallForBuilder(fn *plan.Function, builder *QueryBuilder) bool {
	if fn == nil || fn.Func == nil || (len(fn.Args) != 2 && len(fn.Args) != 3) ||
		fn.Args[0] == nil || fn.Args[1] == nil {
		return false
	}
	literal := fn.Args[0].GetLit()
	if literal == nil || literal.Isnull {
		return false
	}
	value, ok := literal.Value.(*plan.Literal_Sval)
	if !ok {
		return false
	}
	typ := &fn.Args[1].Typ
	if value.Sval != typ.Enumvalues {
		return false
	}
	if fn.Func.ObjName == moSetCastIndexToValueFun {
		if !isSetPlanType(typ) || typ.EnumEncoding != 0 {
			return false
		}
		if len(fn.Args) == 2 {
			return typ.EnumCollation == types.EnumCollationLegacy
		}
		if fn.Args[2] == nil {
			return false
		}
		tag := fn.Args[2].GetLit()
		if tag == nil || tag.Isnull {
			return false
		}
		value, ok := tag.Value.(*plan.Literal_I64Val)
		return ok && value.I64Val > 0 && uint64(value.I64Val) == uint64(typ.EnumCollation) &&
			types.ValidateEnumCollation(typ.EnumCollation) == nil
	}
	if fn.Func.ObjName != moEnumCastIndexToValueFun || !isEnumPlanType(typ) {
		return false
	}
	var encoding uint32
	if len(fn.Args) == 3 {
		if fn.Args[2] == nil {
			return false
		}
		tag := fn.Args[2].GetLit()
		if tag == nil || tag.Isnull {
			return false
		}
		v, ok := tag.Value.(*plan.Literal_I64Val)
		if !ok || v.I64Val < 0 || v.I64Val > int64(types.EnumEncodingFramed) {
			return false
		}
		encoding = uint32(v.I64Val)
	}
	if encoding != typ.EnumEncoding {
		return false
	}
	return builder.validEnumDomain(value.Sval, encoding)
}
