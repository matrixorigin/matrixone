// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package checkpointtool

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

type RestoreTableOptions struct {
	ReadOnlyExternal bool
	LoadData         bool
}

// RestoreTableCollation validates the typed schema before SQL-script export.
// Raw CSV export does not make this replay guarantee and does not call it.
// A read-only external relation cannot inherit an ENUM through ALTER and
// retains its established non-ENUM rendering without a table-default clause.
func RestoreTableCollation(ctx context.Context, schema *TableSchema, options RestoreTableOptions) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if schema == nil || len(schema.Columns) == 0 {
		return "", moerr.NewNotSupported(ctx, "checkpoint restore requires resolved column metadata")
	}
	reject := func(reason string) (string, error) {
		return "", moerr.NewNotSupportedf(ctx, "checkpoint restore of %s.%s is not supported: %s; use raw CSV export instead", schema.DatabaseName, schema.TableName, reason)
	}
	for _, col := range schema.Columns {
		sqlType := strings.TrimSpace(col.SQLType)
		if i := strings.IndexAny(sqlType, " (\t\r\n"); i >= 0 {
			sqlType = sqlType[:i]
		}
		if (col.NativeType != nil && col.NativeType.Oid == types.T_enum) || strings.EqualFold(sqlType, "ENUM") {
			return reject("ENUM identity, stored ordinal and default replay cannot yet be proved")
		}
	}
	if schema.schemaExtraError != nil {
		_, err := reject("invalid table collation metadata")
		return "", errors.Join(err, schema.schemaExtraError)
	}
	extra := schema.SchemaExtra
	if extra == nil {
		return reject("missing or unrecognized table collation metadata")
	}
	if err := extra.ValidateCollation(); err != nil {
		_, outer := reject("invalid table collation metadata")
		return "", errors.Join(outer, err)
	}
	if len(extra.XXX_unrecognized) != 0 {
		return reject("unknown table metadata fields")
	}
	for _, col := range schema.Columns {
		if col.NativeType == nil {
			return reject("a column has no validated native type")
		}
		if !col.expressionReplayProved {
			return reject("stored expression replay is not proved")
		}
	}
	if options.ReadOnlyExternal {
		return "", nil
	}
	if extra.DefaultCharset == uint32(collation.LegacyIdentity) && extra.EnumUnsupportedDefault != "" {
		return reject("the table has a split ENUM and text default collation")
	}
	if extra.KeyFormat != collation.KeyFormatLegacy || len(extra.Checks) != 0 {
		return reject("index format or CHECK expression replay is not proved")
	}
	// A released SchemaExtra with no recorded default resolves to an empty name.
	name, err := checkpointCollationName(extra.DefaultCharset, extra.CollationVersion)
	if err != nil {
		_, outer := reject("the table default has no proven SQL representation")
		return "", errors.Join(outer, err)
	}
	for _, key := range schema.UniqueKeys {
		if len(key.Expressions) != 0 {
			return reject("functional index replay is not proved")
		}
	}
	for _, col := range schema.Columns {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		typ := *col.NativeType
		if sqlTypeFromMOType(typ) != col.SQLType {
			return reject("a column's SQL and native types disagree")
		}
		if err := typ.ValidateCollation(); err != nil {
			return "", err
		}
		if col.EnumValues != "" {
			if typ.Oid != types.T_uint64 {
				return reject("special-domain replay is not proved")
			}
			members := types.DecodeSetValues(col.EnumValues)
			encoded, err := types.EncodeSetValues(members)
			if err != nil || encoded != col.EnumValues {
				return reject("SET member replay is not proved")
			}
			if options.LoadData && setReplayHasAmbiguousBitmap(members) {
				return reject("SET CSV replay has an ambiguous numeric member; use --no-load for schema-only export")
			}
		}
		if _, err := checkpointColumnReplayCollation(typ, extra); err != nil {
			return "", err
		}
	}
	if extra.EnumUnsupportedDefault != "" {
		// Validation established that the spelling has the same text default.
		// Keep it so subsequent ENUM DDL still sees the original inheritance.
		return extra.EnumUnsupportedDefault, nil
	}
	return name, nil
}

func setReplayHasAmbiguousBitmap(members []string) bool {
	// Physical UINT64 cells are exported as canonical decimal bitmaps.
	// LOAD resolves a member label before considering a numeric bitmap.
	validBitmap := (uint64(1) << len(members)) - 1
	for i, member := range members {
		bitmap, err := strconv.ParseUint(member, 10, 64)
		if err == nil && bitmap <= validBitmap && strconv.FormatUint(bitmap, 10) == member &&
			bitmap != uint64(1)<<i {
			return true
		}
	}
	return false
}

func checkpointColumnReplayCollation(typ types.Type, defaults *api.SchemaExtra) (string, error) {
	switch typ.Oid {
	case types.T_char, types.T_varchar, types.T_text:
	default:
		return "", nil
	}
	identity, revision := uint32(typ.Charset), uint32(typ.CollationVersion)
	if identity == defaults.DefaultCharset && revision == defaults.CollationVersion {
		return "", nil
	}
	if identity == uint32(collation.LegacyIdentity) {
		return "", moerr.NewNotSupportedNoCtx("checkpoint restore cannot spell a legacy text column with a different table default")
	}
	return checkpointCollationName(identity, revision)
}

func checkpointCollationName(identity, revision uint32) (string, error) {
	if err := collation.RequireLegacy(identity, revision, collation.KeyFormatLegacy); err != nil {
		return "", err
	}
	definition, err := collation.EffectiveDefinition(identity, revision)
	return definition.Name, err
}

// A partial or duplicate header is not an authority for a persisted type or
// table default. Raw catalog-display fallbacks keep their existing behavior.
func uniqueCatalogColumnIndex(view *LogicalTableView, name string) int {
	if view == nil {
		return -1
	}
	found := -1
	for i := logicalViewDataOffset(view); i < len(view.Headers); i++ {
		if view.Headers[i] != name {
			continue
		}
		if found >= 0 {
			return -1
		}
		found = i - logicalViewDataOffset(view)
	}
	return found
}

// Display decoders alone can turn malformed expression bytes into empty text.
// A typed catalog payload must account for each expression the SQL renderer
// emits. An unset flag must also agree with the absence of its payload.
func provedColumnExpressionReplay(view *LogicalTableView, row []string) bool {
	var flags [4]bool
	for i, name := range [...]string{
		catalog.SystemColAttr_NullAbility,
		catalog.SystemColAttr_HasExpr,
		catalog.SystemColAttr_HasUpdate,
		catalog.SystemColAttr_HasGenerated,
	} {
		index := uniqueCatalogColumnIndex(view, name)
		if index < 0 || index >= len(row) {
			return false
		}
		switch row[index] {
		case "0", "false":
		case "1", "true":
			flags[i] = true
		default:
			return false
		}
	}
	defaultSQL, ok := catalogExpressionCell(view, row, catalog.SystemColAttr_DefaultExpr, flags[1])
	if !ok {
		return false
	}
	if flags[1] {
		var def plan.Default
		if types.Decode([]byte(defaultSQL), &def) != nil ||
			len(def.XXX_unrecognized) != 0 || def.NullAbility == flags[0] {
			return false
		}
		if def.Expr == nil {
			if !def.NullAbility || def.OriginString != "" {
				return false
			}
		} else if flags[3] || !hasReplayExpression(def.Expr, def.OriginString) {
			return false
		}
	}
	updateSQL, ok := catalogExpressionCell(view, row, catalog.SystemColAttr_Update, flags[2])
	if !ok {
		return false
	}
	if flags[2] {
		var update plan.OnUpdate
		if types.Decode([]byte(updateSQL), &update) != nil ||
			len(update.XXX_unrecognized) != 0 || !hasReplayExpression(update.Expr, update.OriginString) {
			return false
		}
	}
	generatedSQL, ok := catalogExpressionCell(view, row, catalog.SystemColAttr_Generated, flags[3])
	if !ok {
		return false
	}
	if flags[3] {
		// The renderer writes either a generated definition or default/update
		// clauses. An implicit nullable default needs no explicit clause.
		if flags[2] {
			return false
		}
		var generated plan.GeneratedCol
		return types.Decode([]byte(generatedSQL), &generated) == nil &&
			len(generated.XXX_unrecognized) == 0 && hasReplayExpression(generated.Expr, generated.OriginString)
	}
	return true
}

func catalogExpressionCell(view *LogicalTableView, row []string, name string, present bool) (string, bool) {
	index := uniqueCatalogColumnIndex(view, name)
	if index < 0 || index >= len(row) || present != (row[index] != "") {
		return "", false
	}
	return row[index], true
}

func hasReplayExpression(expr *plan.Expr, sql string) bool {
	return expr.GetExpr() != nil && len(expr.XXX_unrecognized) == 0 &&
		strings.TrimSpace(sql) != "" && isPrintableDDLExpression(sql)
}
