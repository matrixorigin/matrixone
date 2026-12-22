// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

type enumDDLDefault struct {
	charset, collation string
}

// The options in this CREATE statement are authoritative for its new columns.
func enumCreateTableDefault(options []tree.TableOption) enumDDLDefault {
	var d enumDDLDefault
	for _, option := range options {
		switch opt := option.(type) {
		case *tree.TableOptionCharset:
			d.charset = opt.Charset
		case *tree.TableOptionCollate:
			d.collation = opt.Collate
		}
	}
	return d
}

func enumTableDefault(ctx CompilerContext, options []tree.TableOption) (uint32, *plan.EnumUnsupportedDefault, error) {
	fallback := enumCreateTableDefault(options)
	if fallback.collation == "" && fallback.charset == "" {
		value, err := ctx.ResolveVariable("collation_server", true, true)
		if err != nil {
			return 0, nil, err
		}
		name, ok := value.(string)
		if !ok {
			return 0, nil, moerr.NewBadConfig(ctx.GetContext(), "collation_server must be a string")
		}
		if name == "" {
			// The 4.2 variable setter has historically accepted an empty
			// value. Treat it as the built-in server default.
			name = types.EnumCollationName(types.EnumCollationUTF8Bin)
		}
		fallback.collation = name
	}
	id, err := resolveEnumColumnCollation(ctx.GetContext(), nil, fallback)
	if err != nil {
		return 0, &plan.EnumUnsupportedDefault{Charset: fallback.charset, Collation: fallback.collation}, nil
	}
	return id, nil, nil
}

func enumDefaultForTable(ctx CompilerContext, table *plan.TableDef) (enumDDLDefault, error) {
	if unsupported := table.GetEnumUnsupportedDefault(); unsupported != nil {
		if table.GetDefaultCharset() != 0 || (unsupported.Charset == "" && unsupported.Collation == "") {
			return enumDDLDefault{}, moerr.NewInvalidInput(ctx.GetContext(), "invalid ENUM table default metadata")
		}
		return enumDDLDefault{charset: unsupported.Charset, collation: unsupported.Collation}, nil
	}
	id := table.GetDefaultCharset()
	if id == types.EnumCollationLegacy {
		// Released tables have no persisted default. Existing columns retain
		// their identity; newly declared columns use the current server default.
		var unsupported *plan.EnumUnsupportedDefault
		var err error
		id, unsupported, err = enumTableDefault(ctx, nil)
		if err != nil {
			return enumDDLDefault{}, err
		}
		if unsupported != nil {
			return enumDDLDefault{charset: unsupported.Charset, collation: unsupported.Collation}, nil
		}
	}
	if name := types.EnumCollationName(id); name != "" {
		return enumDDLDefault{collation: name}, nil
	}
	return enumDDLDefault{}, moerr.NewInvalidInputf(ctx.GetContext(), "unknown stored table collation %d", id)
}

func getTableDDLColumnType(ctx CompilerContext, col *tree.ColumnTableDef, table *plan.TableDef) (plan.Type, error) {
	if alias, ok := mysqlBooleanColumn(ctx, col); ok {
		return alias, nil
	}
	decl, ok := col.Type.(*tree.T)
	if !ok || (decl.InternalType.Oid != uint32(defines.MYSQL_TYPE_ENUM) && decl.InternalType.Oid != uint32(defines.MYSQL_TYPE_SET)) {
		return getTypeFromAst(ctx.GetContext(), col.Type)
	}
	fallback, err := enumDefaultForTable(ctx, table)
	if err != nil {
		return plan.Type{}, err
	}
	return getDDLColumnType(ctx.GetContext(), col, fallback)
}

// getDDLColumnType authors a column definition. Typed reconstruction takes
// its domain from the catalog and does not enter this path.
func getDDLColumnType(ctx context.Context, col *tree.ColumnTableDef, fallback enumDDLDefault) (plan.Type, error) {
	decl, ok := col.Type.(*tree.T)
	if !ok || (decl.InternalType.Oid != uint32(defines.MYSQL_TYPE_ENUM) && decl.InternalType.Oid != uint32(defines.MYSQL_TYPE_SET)) {
		return getTypeFromAst(ctx, col.Type)
	}
	identity, err := resolveEnumColumnCollation(ctx, col.Attributes, fallback)
	if err != nil {
		return plan.Type{}, err
	}
	if decl.InternalType.Oid == uint32(defines.MYSQL_TYPE_ENUM) {
		return makeEnumType(ctx, decl.InternalType.EnumValues, identity)
	}
	return makeSetType(decl.InternalType.EnumValues, identity)
}

func makeSetType(members []string, identity uint32) (plan.Type, error) {
	values, err := types.NormalizeSetValues(members, identity)
	if err != nil {
		return plan.Type{}, err
	}
	return plan.Type{Id: int32(types.T_uint64), Enumvalues: strings.Join(values, ","), EnumCollation: identity}, nil
}

func makeEnumType(ctx context.Context, members []string, identity uint32) (plan.Type, error) {
	if len(members) > types.MaxEnumLen {
		return plan.Type{}, moerr.NewNYI(ctx, "enum type out of max length")
	}
	if len(members) == 0 {
		return plan.Type{}, moerr.NewNYI(ctx, "enum type length err")
	}
	if identity != types.EnumCollationLegacy {
		if err := types.ValidateEnumCollation(identity); err != nil {
			return plan.Type{}, err
		}
		normalized := make([]string, len(members))
		for i, member := range members {
			normalized[i] = strings.TrimRight(member, " ")
		}
		members = normalized
	}
	payload, encoding, err := types.EncodeEnumMembers(members)
	if err != nil {
		return plan.Type{}, err
	}
	return plan.Type{
		Id: int32(types.T_enum), Enumvalues: payload, EnumEncoding: encoding, EnumCollation: identity,
	}, nil
}

// WalkEnumSetDuplicates visits all but the last member of each equal-key group
// in declaration order. A visitor may stop early after finding a duplicate.
func WalkEnumSetDuplicates(typ plan.Type, check func() error, visit func(string) (bool, error)) error {
	if typ.EnumCollation == types.EnumCollationLegacy || (typ.Id != int32(types.T_enum) && !isSetPlanType(&typ)) {
		return nil
	}
	if err := check(); err != nil {
		return err
	}
	// SET uses the comma-separated encoding shared with unframed ENUMs.
	members, err := types.DecodeEnumMembers(typ.Enumvalues, typ.EnumEncoding)
	if err != nil {
		return err
	}
	if err = check(); err != nil {
		return err
	}
	if len(members) < 2 {
		return nil
	}
	keys := make([]string, len(members))
	last := make(map[string]int, len(members))
	for i, member := range members {
		if i&255 == 0 {
			if err = check(); err != nil {
				return err
			}
		}
		key, err := types.EnumMemberKey(typ.EnumCollation, member)
		if err != nil {
			return err
		}
		keys[i], last[key] = key, i
	}
	for i, member := range members {
		if i&255 == 0 {
			if err = check(); err != nil {
				return err
			}
		}
		if last[keys[i]] != i {
			stop, err := visit(member)
			if err != nil {
				return err
			}
			if stop {
				return nil
			}
		}
	}
	return check()
}

// An explicit column COLLATE overrides the default in its CREATE statement.
func resolveEnumColumnCollation(ctx context.Context, attrs []tree.ColumnAttribute, fallback enumDDLDefault) (uint32, error) {
	var collation string
	var charsetSpecified, collationSpecified bool
	for _, attr := range attrs {
		switch opt := attr.(type) {
		case *tree.AttributeCharset:
			charsetSpecified = true
			if !enumUTF8Charset(opt.Charset) {
				return 0, moerr.NewNotSupportedf(ctx, "ENUM/SET CHARACTER SET %s", opt.Charset)
			}
		case *tree.AttributeCollate:
			collationSpecified = true
			collation = opt.Collate
		}
	}
	if !collationSpecified {
		if charsetSpecified {
			// An explicit charset chooses that charset's default, not the
			// table default. 4.2 advertises utf8mb4_bin as its default.
			collation = "utf8mb4_bin"
		} else if fallback.charset != "" && !enumUTF8Charset(fallback.charset) {
			return 0, moerr.NewNotSupportedf(ctx, "ENUM/SET CHARACTER SET %s", fallback.charset)
		} else {
			collation = fallback.collation
		}
		if collation == "" {
			// 4.2's built-in server collation defaults to utf8mb4_bin.
			return types.EnumCollationUTF8Bin, nil
		}
	}
	switch strings.ToLower(collation) {
	case "utf8_bin", "utf8mb4_bin":
		return types.EnumCollationUTF8Bin, nil
	case "utf8_general_ci", "utf8mb4_general_ci":
		return types.EnumCollationGeneralCI, nil
	default:
		return 0, moerr.NewNotSupportedf(ctx, "ENUM/SET collation %s", collation)
	}
}

// 4.2 exposes both UTF-8 charset names as four-byte encodings with the same
// default and comparison rules; persist their canonical utf8mb4 identity.
func enumUTF8Charset(name string) bool {
	return strings.EqualFold(name, "utf8") || strings.EqualFold(name, "utf8mb4")
}
