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

package plan

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/bytedance/sonic"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	sqldatastream "github.com/matrixorigin/matrixone/pkg/sql/datastream"
	"github.com/matrixorigin/matrixone/pkg/sql/foreignext"
	sqliceberg "github.com/matrixorigin/matrixone/pkg/sql/iceberg"
	sqlkafka "github.com/matrixorigin/matrixone/pkg/sql/kafka"
	sqlmongodb "github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// ConstructCreateTableSQL renders replay DDL with the catalog's stored defaults.
func ConstructCreateTableSQL(
	ctx CompilerContext,
	tableDef *plan.TableDef,
	snapshot *Snapshot,
	useDbName bool,
	cloneStmt *tree.CloneTable,
) (string, tree.Statement, error) {
	parseCtx := context.Background()
	sqlMode := ""
	if ctx != nil {
		parseCtx = ctx.GetContext()
		sqlMode = *parserSQLModeFromContext(ctx)
	}
	columnCollations, declared := declaredColumnCollations(parseCtx, tableDef)
	var saved *enumDDLDefault
	// An implicit server default rendered as explicit COLLATE would turn
	// bytewise comparisons into PAD SPACE when rebinding schema SQL.
	if tableDef.DefaultCharset == types.EnumCollationUTF8Bin && effectiveTextDefault(tableDef, declared) == "" &&
		(len(tableDef.Checks) != 0 || slices.ContainsFunc(tableDef.Cols, func(c *ColDef) bool { return c.GetGeneratedCol() != nil })) {
		saved = &declared
	}
	return constructCreateTableSQLWithFormat(ctx, tableDef, snapshot, useDbName, cloneStmt, true, false, sqlMode, columnCollations, saved, false, false, true)
}

// ConstructCreateTableSQLForTruncate preserves the catalog's declarations
// when rebuilding a table with the ordinary-mode internal executor.
func ConstructCreateTableSQLForTruncate(ctx CompilerContext, tableDef *plan.TableDef, invisibleIndexes ...string) (string, *plan.TableDef, error) {
	source, err := tableDefForSchemaReplay(ctx, tableDef)
	if err != nil {
		return "", nil, err
	}
	columnCollations, tableDefault := declaredColumnCollations(ctx.GetContext(), source)
	sql, stmt, err := constructCreateTableSQLWithFormat(ctx, source, nil, false, nil, true, false, "", columnCollations, &tableDefault, false, true, true, invisibleIndexes...)
	if stmt != nil {
		stmt.Free()
	}
	return sql, source, err
}

// Index visibility lives in mo_indexes. A released IndexDef can have an unset
// Visible field even when the index is visible.
func invisibleIndexesForReplay(ctx CompilerContext, ref *ObjectRef, table *TableDef, snapshot *Snapshot) ([]string, error) {
	if len(table.Indexes) == 0 || ref.GetObj() == 0 {
		return nil, nil
	}
	if catalog, ok := ctx.(interface {
		ResolveInvisibleIndexNames(*ObjectRef, *Snapshot) ([]string, error)
	}); ok {
		return catalog.ResolveInvisibleIndexNames(ref, snapshot)
	}
	return nil, nil
}

func constructShowCreateTableSQL(ctx CompilerContext, tableDef *plan.TableDef, snapshot *Snapshot, invisibleIndexes ...string) (string, tree.Statement, error) {
	source := *tableDef
	if err := recoverLegacyGeneratedOrigins(ctx.GetContext(), &source); err != nil {
		return "", nil, err
	}
	tableDef = &source
	columnCollations, tableDefault := declaredColumnCollations(ctx.GetContext(), tableDef)
	restoreMetadata := ctx.GetContext().Value(restoreTableMetadataKey{}) != nil
	sqlMode := ""
	if !restoreMetadata {
		sqlMode = *parserSQLModeFromContext(ctx)
	}
	return constructCreateTableSQLWithFormat(ctx, tableDef, snapshot, false, nil, true, false, sqlMode, columnCollations, &tableDefault, true, restoreMetadata, true, invisibleIndexes...)
}

// ConstructCreateTableSQLForSchemaHash preserves the 4.2 persisted DUMP
// fingerprint. This is hash input, not executable DDL: its legacy default
// escaping must not change when SHOW CREATE becomes replayable (#31066).
func ConstructCreateTableSQLForSchemaHash(tableDef *plan.TableDef) (string, error) {
	sql, _, err := constructCreateTableSQLWithFormat(nil, tableDef, nil, false, nil, true, true, "", nil, nil, false, false, false)
	return sql, err
}

// GeneratedOriginsForSchemaHash maps the executable generated declaration to
// either spelling accepted by LOAD. The legacy spelling is hash input only.
func GeneratedOriginsForSchemaHash(ctx context.Context, table *plan.TableDef, legacy bool) (*plan.TableDef, error) {
	source := *table
	if err := recoverLegacyGeneratedOrigins(ctx, &source); err != nil {
		return nil, err
	}
	if !legacy {
		return &source, nil
	}
	source.Cols = slices.Clone(source.Cols)
	for pos, col := range source.Cols {
		gen := col.GetGeneratedCol()
		if gen == nil || !strings.Contains(gen.OriginString, "`") {
			continue
		}
		stmt, err := mysql.ParseOne(ctx, "select "+gen.OriginString, 1)
		if err != nil {
			return nil, err
		}
		ast := schemaSelectExpr(stmt)
		if ast == nil {
			stmt.Free()
			return nil, moerr.NewInvalidInput(ctx, "invalid generated column origin in table dump")
		}
		released := generatedExprSQL(ast)
		proven := released == gen.OriginString || generatedDeclarationMatchesBinding(ctx, ast, source.Cols, pos)
		stmt.Free()
		if !proven {
			return nil, moerr.NewInvalidInputf(ctx, "cannot prove the released origin for generated column '%s'", col.GetOriginCaseName())
		}
		updatedGen, updatedCol := *gen, *col
		updatedGen.OriginString = released
		updatedCol.GeneratedCol = &updatedGen
		source.Cols[pos] = &updatedCol
	}
	return &source, nil
}

func constructCreateTableSQLWithFormat(
	ctx CompilerContext,
	tableDef *plan.TableDef,
	snapshot *Snapshot,
	useDbName bool,
	cloneStmt *tree.CloneTable,
	includeChecks bool,
	legacySchemaHash bool,
	sqlMode string,
	columnCollations map[string]string,
	savedTableDefault *enumDDLDefault,
	showCreate bool,
	inheritGenerated bool,
	parse bool,
	invisibleIndexes ...string,
) (string, tree.Statement, error) {
	return constructCreateTableSQLWithAutoIncrement(
		ctx,
		tableDef,
		snapshot,
		useDbName,
		cloneStmt,
		includeChecks,
		legacySchemaHash,
		sqlMode,
		columnCollations,
		savedTableDefault,
		showCreate,
		inheritGenerated,
		parse,
		0,
		invisibleIndexes...,
	)
}

func constructCreateTableSQLWithAutoIncrement(
	ctx CompilerContext,
	tableDef *plan.TableDef,
	snapshot *Snapshot,
	useDbName bool,
	cloneStmt *tree.CloneTable,
	includeChecks bool,
	legacySchemaHash bool,
	sqlMode string,
	columnCollations map[string]string,
	savedTableDefault *enumDDLDefault,
	showCreate bool,
	inheritGenerated bool,
	parse bool,
	autoIncrementNext uint64,
	invisibleIndexes ...string,
) (string, tree.Statement, error) {
	var err error
	var createStr string
	var unrecoveredGenerated bool
	bytewiseText := func(col *ColDef) bool {
		return !col.Hidden && supportsColumnCharset(&col.Typ) && columnCollations[col.Name] == "" &&
			!hasExplicitUTF8MB4Bin(&col.Typ) && col.Typ.EnumEncoding == types.EnumCollationLegacy
	}
	var preserveBytewiseText bool
	var tableDefaultClause, redundantCollation string
	if !legacySchemaHash && tableDef.TableType != catalog.SystemExternalRel {
		catalogCollation := types.EnumCollationName(tableDef.DefaultCharset)
		databaseTextDefault := effectiveTextDefault(tableDef, enumDDLDefault{})
		implicitTextDefault := showCreate && savedTableDefault != nil &&
			savedTableDefault.collation == "" && databaseTextDefault == ""
		// A charset-only table clause would reset the ENUM/SET default to binary.
		// Keep general_ci on the table and pin bytewise text columns separately.
		preserveBytewiseText = implicitTextDefault && tableDef.DefaultCharset == types.EnumCollationGeneralCI
		switch {
		case savedTableDefault != nil && !showCreate:
			// Preserve an absent declaration when the caller reconstructs a
			// table using its original table options.
			tableDefaultClause = formatDeclaredTableDefault(*savedTableDefault)
		case implicitTextDefault && tableDef.DefaultCharset == types.EnumCollationUTF8Bin &&
			slices.ContainsFunc(tableDef.Cols, bytewiseText):
			// The catalog fallback is not an explicit text collation. Replaying
			// COLLATE utf8mb4_bin would enable PAD SPACE for bytewise columns.
			// Charset alone pins the ENUM/SET default without changing equality.
			tableDefaultClause = " DEFAULT CHARACTER SET utf8mb4"
		case savedTableDefault != nil && (savedTableDefault.charset != "" || savedTableDefault.collation != ""):
			declared := *savedTableDefault
			if declared.collation == "" && enumUTF8Charset(declared.charset) && catalogCollation != "" {
				declared = enumDDLDefault{collation: catalogCollation}
			}
			tableDefaultClause = formatDeclaredTableDefault(declared)
			redundantCollation = declared.collation
		case databaseTextDefault != "":
			tableDefaultClause = formatDeclaredTableDefault(enumDDLDefault{collation: databaseTextDefault})
			redundantCollation = databaseTextDefault
		case tableDef.EnumUnsupportedDefault != nil:
			unsupported := tableDef.EnumUnsupportedDefault
			tableDefaultClause = formatDeclaredTableDefault(enumDDLDefault{charset: unsupported.Charset, collation: unsupported.Collation})
			redundantCollation = unsupported.Collation
		case catalogCollation != "":
			tableDefaultClause = " DEFAULT CHARACTER SET utf8mb4 COLLATE " + catalogCollation
			redundantCollation = catalogCollation
		}
	}
	if !showCreate {
		redundantCollation = ""
	}
	noBackslashEscapes := mysql.ParseSQLModeFlags(sqlMode).Has(mysql.SQLModeNoBackslashEscapes)
	// Match the parser to the rendering mode. In 4.2 getRewriteSQLStmt always
	// parses ordinary mode, which would corrupt a NO_BACKSLASH_ESCAPES AST.
	parseRenderedSQL := func(sql string) (tree.Statement, error) {
		return mysql.ParseOneWithSQLMode(ctx.GetContext(), sql, 0, sqlMode)
	}
	rewritePairs := make([]struct {
		display string
		rewrite string
	}, 0)
	catalogCtx := context.Background()
	if ctx != nil {
		catalogCtx = ctx.GetContext()
	}
	var checkDefs []string
	if includeChecks {
		checkDefs, err = constructCheckDefs(catalogCtx, tableDef, legacySchemaHash, inheritGenerated)
		if err != nil {
			return "", nil, err
		}
	}
	var mongoEnvelope sqlmongodb.CreateSQLEnvelope
	mongoColumns := make(map[string]sqlmongodb.ColumnMapping)
	if tableDef.TableType == catalog.SystemExternalRel {
		var isMongoDB bool
		isMongoDB, err = IsMongoDBTableDef(ctx.GetContext(), tableDef)
		if err != nil {
			return "", nil, err
		}
		if isMongoDB {
			mongoEnvelope, _, err = sqlmongodb.ParseCreateSQLEnvelope(ctx.GetContext(), tableDef.Createsql)
			if err != nil {
				return "", nil, err
			}
			for _, column := range mongoEnvelope.Columns {
				mongoColumns[sqlcompat.ToLower(column.Name)] = column
			}
		}
	}

	tblName := tableDef.Name
	schemaName := tableDef.DbName
	dbTblName := sqlquote.Ident(tblName)
	if useDbName {
		dbTblName = sqlquote.QualifiedIdent(schemaName, tblName)
	}

	if tableDef.TableType == catalog.SystemExternalRel {
		createStr = fmt.Sprintf("CREATE EXTERNAL TABLE %s (", dbTblName)
	} else if tableDef.TableType == catalog.SystemClusterRel {
		createStr = fmt.Sprintf("CREATE CLUSTER TABLE %s (", dbTblName)
	} else if tableDef.IsTemporary {
		createStr = fmt.Sprintf("CREATE TEMPORARY TABLE %s (", dbTblName)
	} else {
		createStr = fmt.Sprintf("CREATE TABLE %s (", dbTblName)
	}

	restoreSkeleton := inheritGenerated && catalogCtx.Value(restoreTableMetadataKey{}) != nil
	rowCount := 0
	var pkDefs []string
	isClusterTable := util.TableIsClusterTable(tableDef.TableType)

	// col.Name -> col.OriginName
	expressions := make(map[string]string)
	colNameToOriginName := make(map[string]string)
	colIdToOriginName := make(map[uint64]string)
	for _, col := range tableDef.Cols {
		if isLowerIndexColumn(col) {
			expressions[col.Name] = "(" + col.GeneratedCol.OriginString + ")"
		}
		if col.Hidden {
			continue
		}
		colNameOrigin := col.GetOriginCaseName()
		colNameToOriginName[col.Name] = colNameOrigin
		colIdToOriginName[col.ColId] = colNameOrigin
		if colNameOrigin == catalog.Row_ID {
			continue
		}
		//the non-sys account skips the column account_id of the cluster table

		if util.IsClusterTableAttribute(colNameOrigin) && isClusterTable {
			accountId, err := ctx.GetAccountId()
			if err != nil {
				return "", nil, err
			}
			if accountId != catalog.System_Account || IsSnapshotValid(snapshot) || useDbName {
				// useDbName reuse in build alter table sql
				// if use in other place, need to check or add a new parameter
				continue
			}
		}

		//-------------------------------------------------------------------------------------------------------------
		buf := bytes.NewBuffer(make([]byte, 0, 64))

		if rowCount == 0 {
			buf.WriteString("\n")
		} else {
			buf.WriteString(",\n")
		}

		typeStr, err := formatColType(col.Typ, !legacySchemaHash, noBackslashEscapes)
		if err != nil {
			return "", nil, err
		}
		if strings.HasPrefix(typeStr, "ENUM") || (!legacySchemaHash && strings.HasPrefix(typeStr, "SET")) {
			prefix := strings.IndexByte(typeStr, '(')
			if prefix < 0 {
				// Legacy 4.2 schema hashes spell a single-empty-member ENUM
				// without a domain suffix. Retain that spelling for hashes.
				prefix = len(typeStr)
			}
			typeStr = strings.ToLower(typeStr[:prefix]) + typeStr[prefix:]
		} else {
			// The legacy DUMP fingerprint also lowercases SET member labels.
			typeStr = sqlcompat.ToLower(typeStr)
		}
		fmt.Fprintf(buf, "  %s %s", sqlquote.Ident(colNameOrigin), typeStr)
		if !legacySchemaHash {
			name := columnCollations[col.Name]
			if preserveBytewiseText && bytewiseText(col) {
				name = "utf8_bin"
			}
			// Older catalogs may carry only the case-insensitive matcher.
			// Respect the declared spelling whenever it is available.
			if name == "" && inheritGenerated && !showCreate && supportsColumnCharset(&col.Typ) &&
				col.Typ.EnumEncoding == uint32(types.CharsetUTF8) {
				name = "utf8mb4_general_ci"
			}
			redundant := redundantCollation
			// Replaying a weighted UNIQUE needs an explicit column COLLATE,
			// even when it matches the table default. Keep legacy raw keys raw.
			if showCreate && name == "utf8mb4_unicode_ci" && hasUnicodeCIIndex(tableDef, col.Name) {
				redundant = ""
			}
			if clause := declaredTextColumnCollationClause(&col.Typ, name, redundant); clause != "" {
				buf.WriteString(clause)
			} else if name == "" && hasExplicitUTF8MB4Bin(&col.Typ) &&
				savedTableDefault != nil && savedTableDefault.collation != "" {
				// The type selector is shared by an explicit binary collation
				// and a charset-only column. Preserve table collation inheritance.
				buf.WriteString(" CHARACTER SET utf8mb4")
			} else {
				buf.WriteString(ColumnCharsetClause(&col.Typ))
			}
		}

		//-------------------------------------------------------------------------------------------------------------
		if col.GeneratedCol != nil && col.GeneratedCol.Expr != nil {
			// Generated column: output GENERATED ALWAYS AS (expr) STORED/VIRTUAL
			if !col.Default.NullAbility {
				buf.WriteString(" NOT NULL")
			}
			generatedSQL := col.GeneratedCol.OriginString
			verified := true
			if restoreSkeleton {
				generatedSQL = "NULL"
			} else if !legacySchemaHash {
				generatedSQL, verified = generatedColumnOrigin(catalogCtx, col, tableDef.Cols)
				if !inheritGenerated {
					generatedSQL, err = standaloneSchemaExprSQL(catalogCtx, tableDef, col, col.GeneratedCol.Expr, generatedSQL)
					if err != nil {
						return "", nil, err
					}
				}
				if inheritGenerated && !verified {
					generatedSQL = "NULL"
				} else {
					unrecoveredGenerated = unrecoveredGenerated || !verified
				}
			}
			if !legacySchemaHash && noBackslashEscapes && strings.Contains(generatedSQL, "\\") {
				// Catalog origins use ordinary escaping; format the expression
				// for the session parser without changing its stored AST.
				stmt, spec, formatErr := parseGeneratedColumnOrigin(catalogCtx, generatedSQL, col.GeneratedCol.IsStored)
				if formatErr == nil {
					generatedSQL = formatReplayableGeneratedColumnExpr(extractGeneratedAttr(spec).Expr, tree.WithNoBackslashEscape())
					stmt.Free()
				} else if verified {
					return "", nil, formatErr
				}
			}
			buf.WriteString(" GENERATED ALWAYS AS (" + generatedSQL + ")")
			if col.GeneratedCol.IsStored {
				buf.WriteString(" STORED")
			} else {
				buf.WriteString(" VIRTUAL")
			}
		} else if col.Typ.AutoIncr {
			buf.WriteString(" NOT NULL AUTO_INCREMENT")
		} else {
			if !col.Default.NullAbility {
				buf.WriteString(" NOT NULL")
			}

			if strings.EqualFold(col.Default.OriginString, "null") ||
				len(col.Default.OriginString) == 0 {
				if col.Default.NullAbility {
					if col.Typ.Id == int32(types.T_timestamp) {
						buf.WriteString(" NULL")
					}
					if !col.Default.DefaultDropped {
						buf.WriteString(" DEFAULT NULL")
					}
				}
			} else if len(col.Default.OriginString) > 0 {
				var defaultSQL string
				if legacySchemaHash {
					defaultSQL = formatDefaultExpr(col.Default.OriginString)
				} else {
					defaultSQL, err = replayDefaultSQL(catalogCtx, ctx, col, noBackslashEscapes)
					if err != nil {
						return "", nil, err
					}
				}
				buf.WriteString(" DEFAULT " + defaultSQL)
			}

			if col.OnUpdate != nil && col.OnUpdate.Expr != nil {
				buf.WriteString(" ON UPDATE " + col.OnUpdate.OriginString)
			}
		}

		if col.Comment != "" {
			buf.WriteString(" COMMENT ")
			if legacySchemaHash {
				// The persisted DUMP fingerprint uses the original spelling.
				buf.WriteString("'" + col.Comment + "'")
			} else {
				buf.WriteString(formatDDLComment(col.Comment, noBackslashEscapes))
			}
		}
		if mapping, ok := mongoColumns[sqlcompat.ToLower(col.Name)]; ok {
			buf.WriteString(" MONGODB_PATH '")
			buf.WriteString(formatStrInSingleQuotes(mapping.Path))
			buf.WriteString("' MONGODB_CONVERT '")
			buf.WriteString(formatStrInSingleQuotes(mapping.Conversion))
			buf.WriteString("'")
		}

		createStr += buf.String()
		rowCount++
		if col.Primary {
			pkDefs = append(pkDefs, col.Name)
		}
	}

	// If it is a composite primary key, get the component columns of the composite primary key
	if tableDef.Pkey != nil && len(tableDef.Pkey.Names) > 1 {
		pkDefs = append(pkDefs, tableDef.Pkey.Names...)
	}

	if len(pkDefs) != 0 {
		pkStr := "  PRIMARY KEY ("
		for i, def := range pkDefs {
			def = colNameToOriginName[def]
			if i == len(pkDefs)-1 {
				pkStr += fmt.Sprintf("%s)", sqlquote.Ident(def))
			} else {
				pkStr += fmt.Sprintf("%s,", sqlquote.Ident(def))
			}
		}
		if rowCount != 0 {
			createStr += ",\n"
		}
		createStr += pkStr
	}

	if tableDef.Indexes != nil {
		// We only print distinct index names. This is used to avoid printing the same index multiple times for IVFFLAT or
		// other multi-table indexes.
		indexNames := make(map[string]bool)

		for _, indexdef := range tableDef.Indexes {
			// Index Name can be empty string when CREATE TABLE with index
			// avoid duplicate only work when index name is not empty
			if len(indexdef.IndexName) > 0 {
				if _, ok := indexNames[indexdef.IndexName]; ok {
					continue
				} else {
					indexNames[indexdef.IndexName] = true
				}
			}

			var indexStr string
			if !indexdef.Unique && (catalog.IsFullTextIndexAlgo(indexdef.IndexAlgo) || catalog.IsFullText2IndexAlgo(indexdef.IndexAlgo)) {
				if catalog.IsFullText2IndexAlgo(indexdef.IndexAlgo) {
					indexStr += " FULLTEXT2 "
				} else {
					indexStr += " FULLTEXT "
				}

				if len(indexdef.IndexName) > 0 {
					indexStr += sqlquote.Ident(indexdef.IndexName)
				}
				indexStr += "("
				i := 0
				for _, part := range indexdef.Parts {
					if catalog.IsAlias(part) {
						continue
					}
					if i > 0 {
						indexStr += ","
					}

					part = colNameToOriginName[part]
					indexStr += sqlquote.Ident(part)
					i++
				}

				indexStr += ")"

				// INCLUDE columns: render so SHOW CREATE round-trips — a rebuild from
				// the clause-less DDL would silently drop the covering/prefilter columns.
				// Uses the same helper as the vector-index branch below (INCLUDE is an
				// order-flexible index_option, so it may precede WITH PARSER).
				includedColumns, incErr := indexDefIncludedColumns(indexdef)
				if incErr != nil {
					return "", nil, incErr
				}
				indexStr += indexIncludeColumnsToString(includedColumns, colNameToOriginName)

				if indexdef.IndexAlgoParams != "" {
					val, err := sonic.Get([]byte(indexdef.IndexAlgoParams), "parser")
					// ignore err != nil --> value not found
					if err == nil {
						parser, err := val.StrictString()
						if err != nil {
							// value exists but not string type
							return "", nil, err
						}

						if len(parser) > 0 {
							indexStr += " WITH PARSER " + parser
						}
					}

					if catalog.IsFullText2IndexAlgo(indexdef.IndexAlgo) {
						// fulltext2 carries persisted build options (position_free,
						// max_index_capacity, max_postings_capacity) plus async / cron
						// scheduling. Render the FULL set via the shared list so SHOW CREATE
						// round-trips — a rebuild from parser-only DDL would silently drop
						// POSITION_FREE and the capacities and build a different index.
						paramStr, err := catalog.IndexParamsToStringList(indexdef.IndexAlgoParams)
						if err != nil {
							return "", nil, err
						}
						indexStr += strings.TrimRight(paramStr, " ")
					} else {
						val, err = sonic.Get([]byte(indexdef.IndexAlgoParams), catalog.Async)
						// ignore err != nil --> value not found
						if err == nil {
							async, err := val.StrictString()
							if err != nil {
								// value exists but not string type
								return "", nil, err
							}

							if async == "true" {
								indexStr += " ASYNC"
							}
						}
					}
				}

			} else {
				rewriteIndexStr := ""
				if catalog.IsRTreeIndexAlgo(indexdef.IndexAlgo) {
					indexStr = "  SPATIAL KEY "
					rewriteIndexStr = "  KEY "
				} else if indexdef.Unique {
					indexStr = "  UNIQUE KEY "
					rewriteIndexStr = "  UNIQUE KEY "
				} else {
					indexStr = "  KEY "
					rewriteIndexStr = "  KEY "
				}
				indexStr += fmt.Sprintf("%s ", sqlquote.Ident(indexdef.IndexName))
				rewriteIndexStr += fmt.Sprintf("%s ", sqlquote.Ident(indexdef.IndexName))
				if !catalog.IsNullIndexAlgo(indexdef.IndexAlgo) && !catalog.IsRTreeIndexAlgo(indexdef.IndexAlgo) {
					indexStr += fmt.Sprintf("USING %s ", indexdef.IndexAlgo)
				}
				if !catalog.IsNullIndexAlgo(indexdef.IndexAlgo) {
					rewriteIndexStr += fmt.Sprintf("USING %s ", indexdef.IndexAlgo)
				}
				prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(indexdef.IndexAlgoParams)
				if err != nil {
					return "", nil, err
				}
				order := ""
				if value, err := sonic.Get([]byte(indexdef.IndexAlgoParams), catalog.IndexAlgoParamKeyPartOrder); err == nil {
					order, err = value.StrictString()
					if err != nil {
						return "", nil, err
					}
				}
				indexStr += "("
				rewriteIndexStr += "("
				i := 0
				for _, part := range indexdef.Parts {
					if catalog.IsAlias(part) {
						continue
					}
					if i > 0 {
						indexStr += ","
						rewriteIndexStr += ","
					}

					if expr, ok := expressions[part]; ok {
						indexStr += expr
						rewriteIndexStr += expr
						i++
						continue
					}
					originPart := colNameToOriginName[part]
					indexStr += sqlquote.Ident(originPart)
					rewriteIndexStr += sqlquote.Ident(originPart)
					if length, ok := prefixLengths[part]; ok {
						prefixLength := fmt.Sprintf("(%d)", length)
						indexStr += prefixLength
						rewriteIndexStr += prefixLength
					}
					if i < len(order) && order[i] == 'D' {
						indexStr += " DESC"
						rewriteIndexStr += " DESC"
					}
					i++
				}

				indexStr += ")"
				rewriteIndexStr += ")"
				if indexdef.IndexAlgoParams != "" {
					var paramList string
					paramList, err = catalog.IndexParamsToStringList(indexdef.IndexAlgoParams)
					if err != nil {
						return "", nil, err
					}
					indexStr += paramList
					rewriteIndexStr += paramList
				}
				includedColumns, err := indexDefIncludedColumns(indexdef)
				if err != nil {
					return "", nil, err
				}
				includeList := indexIncludeColumnsToString(includedColumns, colNameToOriginName)
				indexStr += includeList
				rewriteIndexStr += includeList
				if indexStr != rewriteIndexStr {
					rewritePairs = append(rewritePairs, struct {
						display string
						rewrite string
					}{display: indexStr, rewrite: rewriteIndexStr})
				}
			}
			if indexdef.Comment != "" {
				comment := " COMMENT " + formatDDLString(indexdef.Comment, noBackslashEscapes)
				if legacySchemaHash {
					comment = " COMMENT '" + formatStr(indexdef.Comment) + "'"
				}
				indexStr += comment
				if len(rewritePairs) > 0 && rewritePairs[len(rewritePairs)-1].display != rewritePairs[len(rewritePairs)-1].rewrite &&
					strings.HasPrefix(indexStr, rewritePairs[len(rewritePairs)-1].display) {
					rewritePairs[len(rewritePairs)-1] = struct {
						display string
						rewrite string
					}{
						display: indexStr,
						rewrite: rewritePairs[len(rewritePairs)-1].rewrite + comment,
					}
				}
			}
			if slices.Contains(invisibleIndexes, indexdef.IndexName) {
				indexStr += " INVISIBLE"
			}
			if rowCount != 0 {
				createStr += ",\n"
			}
			createStr += indexStr
		}
	}

	updateFKTableDef := func(fkDef *TableDef) (*TableDef, error) {
		if cloneStmt == nil || cloneStmt.StmtType == tree.NoClone {
			return fkDef, nil
		}

		if fkDef == nil || tableDef == fkDef {
			// self refer
			return fkDef, nil
		}

		var (
			referType    int
			tempTableDef *TableDef
		)

		update := func(snap *Snapshot) error {
			if _, tempTableDef, err = ctx.Resolve(schemaName, fkDef.Name, snap); err != nil {
				return err
			}
			if tempTableDef == nil {
				enabled, resolveErr := IsForeignKeyChecksEnabled(ctx)
				if resolveErr != nil {
					return resolveErr
				}
				if !enabled {
					return nil
				}
			}
			fkDef = tempTableDef
			return err
		}

		if cloneStmt.SrcTable.SchemaName.String() == fkDef.DbName {
			// within db refer
			referType = 1
		} else {
			// between db refer
			referType = 2
		}

		switch cloneStmt.StmtType {
		case tree.CloneCluster, tree.CloneAccount, tree.WithinDBCloneTable, tree.WithinAccBetweenDBCloneTable:
			return fkDef, nil
		case tree.WithinAccCloneDB:
			if referType == 1 {
				err = update(nil)
			}
			return fkDef, err
		case tree.BetweenAccCloneDB:
			if referType == 1 {
				err = update(nil)
			} else {
				err = moerr.NewInternalErrorNoCtx(
					"cannot clone a db to another account when it has foreign key reference on another db",
				)
			}
			return fkDef, err
		case tree.BetweenAccCloneTable:
			return nil, moerr.NewInternalErrorNoCtx(
				"cannot clone a table to another account when it has foreign key reference on another table",
			)
		default:
			return fkDef, nil
		}
	}

	dedupFkName := make(UnorderedSet[string])
	for _, fk := range tableDef.Fkeys {
		if len(fk.Name) != 0 {
			if dedupFkName.Find(fk.Name) {
				continue
			}
			dedupFkName.Insert(fk.Name)
		}

		colOriginNames := make([]string, len(fk.Cols))
		for i, colId := range fk.Cols {
			colOriginNames[i] = colIdToOriginName[colId]
		}

		var fkTableDef *TableDef
		//fk self reference
		if fk.ForeignTbl == 0 {
			fkTableDef = tableDef
		} else {
			if ctx.GetQueryingSubscription() != nil {
				if _, fkTableDef, err = ctx.ResolveSubscriptionTableById(fk.ForeignTbl, ctx.GetQueryingSubscription()); err != nil {
					return "", nil, err
				}
				if fkTableDef, err = updateFKTableDef(fkTableDef); err != nil {
					return "", nil, err
				}
			} else {
				if _, fkTableDef, err = ctx.ResolveById(fk.ForeignTbl, snapshot); err != nil {
					return "", nil, err
				}
				if fkTableDef, err = updateFKTableDef(fkTableDef); err != nil {
					return "", nil, err
				}
			}
		}

		// fkTable may not exist in snapshot restoration
		if fkTableDef == nil {
			return "", nil, moerr.NewInternalErrorNoCtxf(
				"can't find fkTable from fk %s.%s.(%s) {%s}",
				tableDef.DbName, tableDef.Name,
				strings.Join(colOriginNames, ","),
				snapshot.String(),
			)
		}

		fkColIdToOriginName := make(map[uint64]string)
		for _, col := range fkTableDef.Cols {
			fkColIdToOriginName[col.ColId] = col.GetOriginCaseName()
		}
		fkColOriginNames := make([]string, len(fk.ForeignCols))
		for i, colId := range fk.ForeignCols {
			fkColOriginNames[i] = fkColIdToOriginName[colId]
		}

		if rowCount != 0 {
			createStr += ",\n"
		}

		fkRefDbName := fkTableDef.DbName
		if cloneStmt != nil && (cloneStmt.StmtType == tree.WithinAccCloneDB || cloneStmt.StmtType == tree.BetweenAccCloneDB) &&
			cloneStmt.SrcTable.SchemaName.String() == fkTableDef.DbName {
			fkRefDbName = schemaName
		}
		fkRefDbTblName := sqlquote.Ident(fkTableDef.Name)
		if useDbName || cloneStmt != nil || tableDef.DbName != fkTableDef.DbName {
			fkRefDbTblName = sqlquote.QualifiedIdent(fkRefDbName, fkTableDef.Name)
		}
		createStr += fmt.Sprintf("  CONSTRAINT %s FOREIGN KEY (%s) REFERENCES %s (%s) ON DELETE %s ON UPDATE %s",
			sqlquote.Ident(fk.Name), joinQuotedIdentifiers(colOriginNames), fkRefDbTblName, joinQuotedIdentifiers(fkColOriginNames), strings.ReplaceAll(fk.OnDelete.String(), "_", " "), strings.ReplaceAll(fk.OnUpdate.String(), "_", " "))
	}

	for _, checkDef := range checkDefs {
		createStr += ",\n  " + checkDef
	}

	if rowCount != 0 {
		createStr += "\n"
	}
	createStr += ")" + tableDefaultClause

	var comment string
	var properties []*plan.Property // Collect non-system properties for PROPERTIES clause
	for _, def := range tableDef.Defs {
		if proDef, ok := def.Def.(*plan.TableDef_DefType_Properties); ok {
			for _, kv := range proDef.Properties.Properties {
				if kv.Key == catalog.SystemRelAttr_Comment {
					if legacySchemaHash {
						comment = " COMMENT='" + kv.Value + "'"
					} else {
						comment = " COMMENT=" + formatDDLComment(kv.Value, noBackslashEscapes)
					}
				} else if kv.Key != catalog.SystemRelAttr_Kind &&
					kv.Key != catalog.SystemRelAttr_CreateSQL &&
					kv.Key != catalog.PropSchemaExtra {
					// Collect non-system properties (excluding Comment, Kind, CreateSQL, SchemaExtra)
					// These will be included in PROPERTIES clause
					properties = append(properties, kv)
				}
			}
		}
	}

	createStr += comment
	if autoIncrementNext > 0 && tableDef.TableType != catalog.SystemExternalRel {
		createStr += fmt.Sprintf(" AUTO_INCREMENT=%d", autoIncrementNext)
	}

	if tableDef.Partition != nil {
		ps := ctx.GetProcess().GetPartitionService()
		if ps.Enabled() {
			partitionBy := " partition by "

			txn := ctx.GetProcess().GetTxnOperator()
			newCtx := ctx.GetContext()
			if snapshot != nil && snapshot.TS != nil {
				txn = txn.CloneSnapshotOp(*snapshot.TS)

				if snapshot.Tenant != nil {
					newCtx = defines.AttachAccountId(newCtx, snapshot.Tenant.TenantID)
				}
			}

			meta, err := ps.GetPartitionMetadata(newCtx, tableDef.GetTblId(), txn)
			if err != nil {
				return "", nil, err
			}

			partitionBy += meta.Description

			switch meta.Method {
			case partition.PartitionMethod_Hash,
				partition.PartitionMethod_LinearHash,
				partition.PartitionMethod_Key,
				partition.PartitionMethod_LinearKey:
				partitionBy += hashKeyPartitionClause(meta.Partitions)
			default:
				partitionBy += " ("
				for i, p := range meta.Partitions {
					if i > 0 {
						partitionBy += ", "
					}
					partitionBy += "partition" + " " + p.Name + " " + p.ExprStr
				}
				partitionBy += ")"
			}

			createStr += partitionBy
		}
	}

	// Add PROPERTIES clause if there are any non-system properties
	// PROPERTIES is a table option and should be before CLUSTER BY
	if len(properties) > 0 {
		propsStr := " PROPERTIES("
		for i, prop := range properties {
			if i > 0 {
				propsStr += ", "
			}
			propsStr += fmt.Sprintf(`"%s" = "%s"`, prop.Key, prop.Value)
		}
		propsStr += ")"
		createStr += propsStr
	}

	/**
	Fix issue: https://github.com/matrixorigin/MO-Cloud/issues/1028#issuecomment-1667642384
	Based on the grammar of the 'create table' in the file pkg/sql/parsers/dialect/mysql/mysql_sql.y
		https://github.com/matrixorigin/matrixone/blob/68db7260e411e5a4541eaccf78ca9bb57e810f24/pkg/sql/parsers/dialect/mysql/mysql_sql.y#L6076C7-L6076C7
		https://github.com/matrixorigin/matrixone/blob/68db7260e411e5a4541eaccf78ca9bb57e810f24/pkg/sql/parsers/dialect/mysql/mysql_sql.y#L6097
	The 'cluster by' is after the 'partition by' and the 'table options', so we need to add the 'cluster by' string after the 'partition by' and the 'table options'.
	*/
	if tableDef.ClusterBy != nil {
		clusterby := " CLUSTER BY ("
		if util.JudgeIsCompositeClusterByColumn(tableDef.ClusterBy.Name) {
			//multi column clusterby
			cbNames := util.SplitCompositeClusterByColumnName(tableDef.ClusterBy.Name)
			for i, cbName := range cbNames {
				if i != 0 {
					clusterby += fmt.Sprintf(", %s", sqlquote.Ident(cbName))
				} else {
					clusterby += sqlquote.Ident(cbName)
				}
			}
		} else {
			//single column cluster by
			clusterby += sqlquote.Ident(tableDef.ClusterBy.Name)
		}
		clusterby += ")"
		createStr += clusterby
	}

	if tableDef.TableType == catalog.SystemExternalRel {
		if env, found, parseErr := sqliceberg.ParseCreateSQLEnvelope(ctx.GetContext(), tableDef.Createsql); parseErr != nil {
			return "", nil, parseErr
		} else if found {
			createStr += formatIcebergTableOptionsForShowCreate(env, noBackslashEscapes)
			var stmt tree.Statement
			if ctx != nil {
				stmt, err = parseRenderedSQL(createStr)
			}
			return createStr, stmt, err
		}
		if len(mongoColumns) > 0 {
			createStr += formatMongoDBTableOptionsForShowCreate(mongoEnvelope, noBackslashEscapes)
			var stmt tree.Statement
			if ctx != nil {
				stmt, err = parseRenderedSQL(createStr)
			}
			return createStr, stmt, err
		}
		if dsCfg, found, parseErr := IsDataStreamTableDef(ctx.GetContext(), tableDef); parseErr != nil {
			return "", nil, parseErr
		} else if found {
			createStr += formatDataStreamTableOptionsForShowCreate(dsCfg, noBackslashEscapes)
			var stmt tree.Statement
			if ctx != nil {
				stmt, err = parseRenderedSQL(createStr)
			}
			return createStr, stmt, err
		}
		if fCfg, found, parseErr := IsForeignTableDef(ctx.GetContext(), tableDef); parseErr != nil {
			return "", nil, parseErr
		} else if found {
			createStr += formatForeignTableOptionsForShowCreate(fCfg, noBackslashEscapes)
			var stmt tree.Statement
			if ctx != nil {
				stmt, err = parseRenderedSQL(createStr)
			}
			return createStr, stmt, err
		}
		if kCfg, found, parseErr := IsKafkaTableDef(ctx.GetContext(), tableDef); parseErr != nil {
			return "", nil, parseErr
		} else if found {
			createStr += formatKafkaTableOptionsForShowCreate(kCfg, noBackslashEscapes)
			var stmt tree.Statement
			if ctx != nil {
				stmt, err = parseRenderedSQL(createStr)
			}
			return createStr, stmt, err
		}

		param := &tree.ExternParam{}
		if err = json.Unmarshal([]byte(tableDef.Createsql), param); err != nil {
			return "", nil, err
		}
		if param.ScanType == tree.S3 {
			if err = InitS3Param(param); err != nil {
				return "", nil, err
			}
		} else {
			if err = InitInfileParam(param); err != nil {
				return "", nil, err
			}
		}
		createStr += formatExternalTableOptionsForShowCreate(param, noBackslashEscapes)

		fields := ""
		if param.Tail != nil && param.Tail.Fields != nil {
			if param.Tail.Fields.Terminated != nil {
				if param.Tail.Fields.Terminated.Value == "" {
					fields += " TERMINATED BY ''"
				} else {
					if noBackslashEscapes {
						fields += " TERMINATED BY " + formatDDLString(param.Tail.Fields.Terminated.Value, true)
					} else {
						fields += fmt.Sprintf(" TERMINATED BY '%s'", formatStrInSingleQuotes(param.Tail.Fields.Terminated.Value))
					}
				}
			}

			escape := func(value byte) string {
				switch value {
				case 0:
					return ""
				case '\\':
					return "\\\\"
				case '\'':
					// A single quote inside the emitted DDL literal is doubled.
					return "''"
				default:
					return fmt.Sprintf("%c", value)
				}
			}
			formatFieldByte := func(value byte) string {
				if noBackslashEscapes && value != 0 {
					return formatDDLString(string(value), true)
				}
				return "'" + escape(value) + "'"
			}
			if param.Tail.Fields.EnclosedBy != nil {
				fields += " ENCLOSED BY " + formatFieldByte(param.Tail.Fields.EnclosedBy.Value)
			}
			if param.Tail.Fields.EscapedBy != nil {
				fields += " ESCAPED BY " + formatFieldByte(param.Tail.Fields.EscapedBy.Value)
			}
		}

		line := ""
		if param.Tail != nil && param.Tail.Lines != nil {
			if param.Tail.Lines.StartingBy != "" {
				if noBackslashEscapes {
					line += " STARTING BY " + formatDDLString(param.Tail.Lines.StartingBy, true)
				} else {
					line += fmt.Sprintf(" STARTING BY '%s'", formatStrInSingleQuotes(param.Tail.Lines.StartingBy))
				}
			}
			if param.Tail.Lines.TerminatedBy != nil {
				line += " TERMINATED BY " + formatDDLString(param.Tail.Lines.TerminatedBy.Value, noBackslashEscapes)
			}
		}

		if len(fields) > 0 {
			fields = " FIELDS" + fields
			createStr += fields
		}
		if len(line) > 0 {
			line = " LINES" + line
			createStr += line
		}

		if param.Tail != nil && param.Tail.IgnoredLines > 0 {
			createStr += fmt.Sprintf(" IGNORE %d LINES", param.Tail.IgnoredLines)
		}
	}
	var stmt tree.Statement
	if parse && ctx != nil {
		rewriteStr := createStr
		for _, pair := range rewritePairs {
			rewriteStr = strings.Replace(rewriteStr, pair.display, pair.rewrite, 1)
		}
		stmt, err = parseRenderedSQL(rewriteStr)
		if err != nil && unrecoveredGenerated {
			// SHOW CREATE still reports the stored SQL for a legacy
			// definition that cannot be verified for replay.
			return createStr, nil, nil
		}
	}
	return createStr, stmt, err
}

func formatDeclaredTableDefault(d enumDDLDefault) string {
	// Keep the canonical spelling for the built-in ENUM/SET defaults.
	for _, id := range [...]uint32{types.EnumCollationUTF8Bin, types.EnumCollationGeneralCI} {
		name := types.EnumCollationName(id)
		if strings.EqualFold(d.collation, name) && (d.charset == "" || enumUTF8Charset(d.charset)) {
			return " DEFAULT CHARACTER SET utf8mb4 COLLATE " + name
		}
	}
	var clause string
	if d.charset != "" {
		clause = " DEFAULT CHARACTER SET " + sqlquote.Ident(d.charset)
	}
	if d.collation != "" {
		if clause == "" {
			clause = " DEFAULT"
		}
		clause += " COLLATE " + sqlquote.Ident(d.collation)
	}
	return clause
}

func indexIncludeColumnsToString(includedColumns []string, colNameToOriginName map[string]string) string {
	if len(includedColumns) == 0 {
		return ""
	}

	names := make([]string, 0, len(includedColumns))
	for _, colName := range includedColumns {
		resolvedName := catalog.ResolveAlias(colName)
		if originName := colNameToOriginName[resolvedName]; originName != "" {
			resolvedName = originName
		}
		names = append(names, fmt.Sprintf("`%s`", formatStr(resolvedName)))
	}
	return fmt.Sprintf(" INCLUDE (%s)", strings.Join(names, ", "))
}

func extractTopLevelCheckDefs(tableDef *plan.TableDef) []string {
	if tableDef == nil || tableDef.Createsql == "" || tableDef.TableType == catalog.SystemExternalRel {
		return nil
	}
	if !containsKeywordOutsideQuotes(tableDef.Createsql, "CHECK") {
		return nil
	}

	defsSection, ok := extractCreateTableDefsSection(tableDef.Createsql)
	if !ok {
		return nil
	}

	segments := splitTopLevelDefs(defsSection)
	checks := make([]string, 0, len(segments))
	for _, segment := range segments {
		segment = strings.TrimSpace(segment)
		if isTopLevelCheckDef(segment) {
			checks = append(checks, segment)
		}
	}
	return checks
}

// Standalone CREATE has no saved binding. For generated columns and CHECKs,
// make the released JSON-to-text comparison explicit only if the original
// spelling no longer binds to the stored expression.
func standaloneSchemaExprSQL(ctx context.Context, table *TableDef, col *ColDef, saved *Expr, origin string) (string, error) {
	// Hold unrelated catalog bindings (e.g. the JSON CAST overload) fixed
	// when checking that the new comparison rule reproduces the saved plan.
	ctx, legacyJSON := schemaExprBindings(ctx, saved)
	if !legacyJSON {
		return origin, nil
	}
	matches := func(sql string) bool {
		if col == nil {
			check, err := bindCheckExpr(ctx, table, sql, -1)
			return err == nil && generatedOriginExprEqual(ctx, saved, check)
		}
		gen, err := bindGeneratedColumnOrigin(ctx, sql, col, table.Cols, col.GeneratedCol.IsStored)
		return err == nil && generatedOriginExprEqual(ctx, saved, gen.Expr)
	}
	if matches(origin) {
		return origin, nil
	}
	stmt, err := mysql.ParseOne(ctx, "select "+origin, 1)
	if err != nil {
		return "", err
	}
	defer stmt.Free()
	ast := schemaSelectExpr(stmt)
	if ast == nil {
		return "", moerr.NewInvalidInput(ctx, "invalid schema expression")
	}
	colNames := make([]string, len(table.Cols))
	colTypes := make([]plan.Type, len(table.Cols))
	for i, c := range table.Cols {
		if col == nil && c.Name == catalog.Row_ID {
			continue
		}
		colNames[i] = c.Name
		colTypes[i] = c.Typ
		colTypes[i].Table = ""
		colTypes[i].NotNullable = false
	}
	binder := NewGeneratedColBinder(context.WithValue(ctx, legacyJSONStringEqualityKey{}, true), colNames, colTypes)
	if col == nil {
		binder.enableCanonicalNameConstValueCast()
	}
	ast = rewriteLegacyJSONStringComparisons(ast, func(expr tree.Expr) (*Expr, error) {
		return binder.bindSchemaExpr(expr, false)
	})
	var sql string
	if col == nil {
		sql = formatCheckConstraintExpr(ast, tree.WithReplayableComparisonOps())
	} else {
		sql = formatReplayableGeneratedColumnExpr(ast)
	}
	if !matches(sql) {
		return "", moerr.NewInvalidInputf(ctx, "cannot preserve JSON comparison in table %s", table.Name)
	}
	return sql, nil
}

func constructCheckDefs(ctx context.Context, tableDef *plan.TableDef, legacySchemaHash, inherit bool) ([]string, error) {
	if tableDef == nil || tableDef.TableType == catalog.SystemExternalRel {
		return nil, nil
	}
	if len(tableDef.Checks) == 0 {
		return extractTopLevelCheckDefs(tableDef), nil
	}

	checks := make([]string, 0, len(tableDef.Checks))
	for _, check := range tableDef.Checks {
		if check == nil || check.OriginSql == "" {
			continue
		}
		name, origin := sqlquote.Ident(check.Name), check.OriginSql
		if legacySchemaHash {
			name = "`" + formatStr(check.Name) + "`"
		} else if !inherit {
			var err error
			origin, err = standaloneSchemaExprSQL(ctx, tableDef, nil, check.Check, origin)
			if err != nil {
				return nil, err
			}
		}
		clause := fmt.Sprintf("CONSTRAINT %s CHECK (%s)", name, origin)
		if !tableDef.CheckEnforced(check.Name) {
			clause += " NOT ENFORCED"
		}
		checks = append(checks, clause)
	}
	if len(checks) == 0 {
		return extractTopLevelCheckDefs(tableDef), nil
	}
	return checks, nil
}

// SHOW CREATE, LIKE and ALTER COPY all replay this clause. A count alone
// reconstructs p0, p1, ...; any other layout needs every name in order.
func hashKeyPartitionClause(parts []partition.Partition) string {
	count := fmt.Sprintf(" partitions %d", len(parts))
	for i, p := range parts {
		if p.Name == "" || p.Name == fmt.Sprintf("p%d", i) {
			continue
		}
		defs := make([]string, len(parts))
		for j, part := range parts {
			name := part.Name
			if name == "" {
				name = fmt.Sprintf("p%d", j)
			}
			defs[j] = "partition " + sqlquote.Ident(name)
		}
		return count + " (" + strings.Join(defs, ", ") + ")"
	}
	return count
}

func joinQuotedIdentifiers(names []string) string {
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = sqlquote.Ident(name)
	}
	return strings.Join(quoted, ",")
}

func extractCreateTableDefsSection(createSQL string) (string, bool) {
	start := findTopLevelByte(createSQL, '(')
	if start == -1 {
		return "", false
	}

	end := findMatchingParen(createSQL, start)
	if end == -1 || end <= start {
		return "", false
	}
	return createSQL[start+1 : end], true
}

func splitTopLevelDefs(defs string) []string {
	parts := make([]string, 0, 8)
	start := 0
	depth := 0
	for i := 0; i < len(defs); i++ {
		switch defs[i] {
		case '\'', '"', '`':
			i = skipQuoted(defs, i)
		case '#':
			i = skipLineComment(defs, i)
		case '-':
			if i+1 < len(defs) && defs[i+1] == '-' {
				i = skipLineComment(defs, i+1)
			}
		case '/':
			if i+1 < len(defs) && defs[i+1] == '*' {
				i = skipBlockComment(defs, i)
			}
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				parts = append(parts, defs[start:i])
				start = i + 1
			}
		}
	}
	parts = append(parts, defs[start:])
	return parts
}

func isTopLevelCheckDef(def string) bool {
	if def == "" {
		return false
	}

	trimmed := strings.TrimSpace(def)
	upper := strings.ToUpper(trimmed)
	if hasKeywordAt(upper, "CHECK", 0) {
		return true
	}
	if !hasKeywordAt(upper, "CONSTRAINT", 0) {
		return false
	}
	return containsKeywordOutsideQuotes(trimmed, "CHECK")
}

func containsKeywordOutsideQuotes(s string, keyword string) bool {
	upper := strings.ToUpper(s)
	for i := 0; i < len(upper); i++ {
		switch upper[i] {
		case '\'', '"', '`':
			i = skipQuoted(upper, i)
		case '#':
			i = skipLineComment(upper, i)
		case '-':
			if i+1 < len(upper) && upper[i+1] == '-' {
				i = skipLineComment(upper, i+1)
			}
		case '/':
			if i+1 < len(upper) && upper[i+1] == '*' {
				i = skipBlockComment(upper, i)
			}
		default:
			if hasKeywordAt(upper, keyword, i) {
				return true
			}
		}
	}
	return false
}

func hasKeywordAt(s string, keyword string, pos int) bool {
	end := pos + len(keyword)
	if end > len(s) || s[pos:end] != keyword {
		return false
	}
	prevIsIdent := pos > 0 && isIdentChar(s[pos-1])
	nextIsIdent := end < len(s) && isIdentChar(s[end])
	return !prevIsIdent && !nextIsIdent
}

func isIdentChar(ch byte) bool {
	return ch == '_' || ch == '$' || ch >= '0' && ch <= '9' || ch >= 'A' && ch <= 'Z' || ch >= 'a' && ch <= 'z'
}

func findTopLevelByte(s string, target byte) int {
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\'', '"', '`':
			i = skipQuoted(s, i)
		case '#':
			i = skipLineComment(s, i)
		case '-':
			if i+1 < len(s) && s[i+1] == '-' {
				i = skipLineComment(s, i+1)
			}
		case '/':
			if i+1 < len(s) && s[i+1] == '*' {
				i = skipBlockComment(s, i)
			}
		default:
			if s[i] == target {
				return i
			}
		}
	}
	return -1
}

func findMatchingParen(s string, start int) int {
	depth := 0
	for i := start; i < len(s); i++ {
		switch s[i] {
		case '\'', '"', '`':
			i = skipQuoted(s, i)
		case '#':
			i = skipLineComment(s, i)
		case '-':
			if i+1 < len(s) && s[i+1] == '-' {
				i = skipLineComment(s, i+1)
			}
		case '/':
			if i+1 < len(s) && s[i+1] == '*' {
				i = skipBlockComment(s, i)
			}
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

func skipQuoted(s string, start int) int {
	quote := s[start]
	for i := start + 1; i < len(s); i++ {
		if s[i] == '\\' && quote != '`' {
			i++
			continue
		}
		if s[i] != quote {
			continue
		}
		if i+1 < len(s) && s[i+1] == quote && quote != '`' {
			i++
			continue
		}
		return i
	}
	return len(s) - 1
}

func skipLineComment(s string, start int) int {
	for i := start + 1; i < len(s); i++ {
		if s[i] == '\n' {
			return i
		}
	}
	return len(s) - 1
}

func skipBlockComment(s string, start int) int {
	for i := start + 2; i < len(s); i++ {
		if s[i-1] == '*' && s[i] == '/' {
			return i
		}
	}
	return len(s) - 1
}

// ColumnCharsetClause returns the explicit charset clause with its leading space.
func ColumnCharsetClause(typ *plan.Type) string {
	var name string
	if isEnumOrSetPlanType(typ) {
		name = types.EnumCollationName(typ.EnumCollation)
	} else if hasExplicitUTF8MB4Bin(typ) {
		name = "utf8mb4_bin"
	}
	if name != "" {
		return " CHARACTER SET utf8mb4 COLLATE " + name
	}
	return ""
}

// FormatColType Get the formatted description of the column type.
func FormatColType(colType plan.Type) (string, error) {
	return formatColType(colType, true, false)
}

func formatColType(colType plan.Type, replayableEnum, noBackslashEscapes bool) (string, error) {
	if arrayType := arrayPlanTypeString(&colType); arrayType != "" {
		return strings.ToUpper(arrayType[:len("array")]) + arrayType[len("array"):], nil
	}

	typ := types.T(colType.Id).ToType()

	ts := typ.String()
	// after decimal fix, remove this
	if typ.Oid.IsDecimal() {
		ts = "DECIMAL"
	}
	if isSetPlanType(&colType) {
		ts = "SET"
	}
	if subtype := geometrySubtypeName(&colType); subtype != "" {
		ts = subtype
		// A GEOMETRY32 subtype column renders with the "32" suffix (e.g.
		// POINT32) so SHOW CREATE round-trips the float32 family.
		if types.T(colType.Id) == types.T_geometry32 {
			ts += "32"
		}
	}
	if srid, ok := geometrySRIDValue(&colType); ok {
		ts = fmt.Sprintf("%s SRID %d", ts, srid)
	}

	suffix := ""
	switch types.T(colType.Id) {
	case types.T_int8:
		if colType.Width == 1 {
			suffix = "(1)"
		}
	case types.T_enum:
		fallthrough
	case types.T_uint64:
		if !isEnumOrSetPlanType(&colType) && !(replayableEnum && typ.Oid == types.T_enum) {
			break
		}
		elements := strings.Split(colType.GetEnumvalues(), ",")
		if typ.Oid == types.T_enum {
			var err error
			elements, err = types.DecodeEnumMembers(colType.Enumvalues, colType.EnumEncoding)
			if err != nil {
				return "", err
			}
		}
		// format enum as ENUM ('e1', 'e2')
		elems := make([]string, 0, len(elements))
		for _, e := range elements {
			if replayableEnum {
				elems = append(elems, formatDDLString(e, noBackslashEscapes))
			} else {
				// Preserve the legacy type spelling used by the 4.2 hash.
				elems = append(elems, "'"+EscapeFormat(e)+"'")
			}
		}
		suffix = "(" + strings.Join(elems, ",") + ")"

	case types.T_timestamp, types.T_datetime, types.T_time:
		if colType.Width > 0 {
			suffix = fmt.Sprintf("(%d)", colType.Width)
		}

	case types.T_float64, types.T_float32:
		if colType.Width > 0 && colType.Scale != -1 {
			suffix = fmt.Sprintf("(%d,%d)", colType.Width, colType.Scale)
		}

	case types.T_decimal64, types.T_decimal128, types.T_decimal256:
		suffix = fmt.Sprintf("(%d,%d)", colType.Width, colType.Scale)

	case types.T_bit, types.T_char, types.T_varchar, types.T_binary, types.T_varbinary:
		suffix = fmt.Sprintf("(%d)", colType.Width)

	case types.T_array_float32, types.T_array_float64, types.T_array_bf16, types.T_array_float16, types.T_array_int8, types.T_array_uint8:
		suffix = fmt.Sprintf("(%d)", colType.Width)

	}
	return ts + suffix, nil
}

// formatStrInSingleQuotes escapes s for emission inside a single-quoted SQL
// string literal under ordinary mode.
func formatStrInSingleQuotes(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	return strings.ReplaceAll(s, `'`, `''`)
}

// formatDDLString quotes a raw value for the parser that will replay the DDL.
func formatDDLString(value string, noBackslashEscapes bool) string {
	if noBackslashEscapes {
		return sqlquote.StringWithMode(value, true)
	}
	return formatStrLit(value)
}

func replayDefaultSQL(ctx context.Context, compiler CompilerContext, col *ColDef, noBackslashEscapes bool) (string, error) {
	// Restore the assignment before checking its input. Catalog expressions
	// use ordinary escaping, regardless of the reader's SQL mode.
	origin, err := renderReleasedEnumDefault(col, strings.TrimSpace(col.Default.OriginString))
	if err != nil {
		return "", err
	}
	sql, err := standaloneDefaultExprSQL(ctx, compiler, col, origin)
	if err != nil {
		return "", err
	}
	if noBackslashEscapes && strings.Contains(sql, "\\") {
		return formatExprWithoutBackslashEscapes(sql, tree.WithReplayableComparisonOps())
	}
	return sql, nil
}

// Defaults retain the result of constant folding. Find affected comparisons
// before folding, then verify the entire reconstructed assignment against
// the saved expression, including any parts still evaluated at insert time.
func standaloneDefaultExprSQL(ctx context.Context, compiler CompilerContext, col *ColDef, origin string) (string, error) {
	saved := col.Default.Expr
	if saved == nil || !strings.Contains(origin, "(") || exprHasJSONStringScalar(saved) {
		return origin, nil
	}
	// DEFAULT has no column inputs. Only calls and casts can produce JSON,
	// and equality can also be implicit in IN, simple CASE and NULLIF.
	if !strings.ContainsAny(origin, "=<>") && !containsKeywordOutsideQuotes(origin, "IN") &&
		!containsKeywordOutsideQuotes(origin, "CASE") && !containsKeywordOutsideQuotes(origin, "NULLIF") {
		return origin, nil
	}
	stmt, err := mysql.ParseOne(ctx, "select "+origin, 1)
	if err != nil {
		return origin, nil
	}
	defer stmt.Free()
	ast := schemaSelectExpr(stmt)
	if ast == nil {
		return origin, nil
	}
	ctx, _ = schemaExprBindings(ctx, saved)

	var proc *process.Process
	if compiler != nil {
		proc = compiler.GetProcess()
	}
	offline := proc == nil
	if offline {
		// CDC and publication DDL have no destination session. Verify in UTC.
		mp := mpool.MustNew("default-replay")
		defer mpool.DeleteMPool(mp)
		proc = process.NewTopProcess(ctx, mp, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		defer proc.Free()
		proc.GetSessionInfo().TimeZone = time.UTC
	} else {
		proc = proc.NewNoContextChildProc(0)
		proc.Ctx = ctx
	}
	// Use the same assignment and folding rules as CREATE, without
	// evaluating dynamic parts or changing the caller's binding context.
	matches := func(expr tree.Expr) bool {
		def := &tree.ColumnTableDef{
			Name:       tree.NewUnresolvedColName(col.Name),
			Attributes: []tree.ColumnAttribute{&tree.AttributeDefault{Expr: expr}},
		}
		rebound, err := buildDefaultExpr(def, col.Typ, proc)
		return err == nil && generatedOriginExprEqual(ctx, saved, rebound.Expr)
	}
	// Fresh session defaults match immediately without probing legacy rules.
	if !offline && matches(ast) {
		return origin, nil
	}
	legacy := context.WithValue(ctx, legacyJSONStringEqualityKey{}, true)
	binder := NewDefaultBinder(legacy, nil, nil, storedExprType(col.Typ), nil)
	released, err := binder.BindExpr(unwrapParenExpr(ast), 0, false)
	if err != nil {
		return origin, nil
	}
	_, legacyJSON := schemaExprBindings(ctx, released)
	if !legacyJSON {
		return origin, nil
	}

	matchesSQL := func(sql string) bool {
		replay, err := mysql.ParseOne(ctx, "select "+sql, 1)
		if err != nil {
			return false
		}
		defer replay.Free()
		expr := schemaSelectExpr(replay)
		return expr != nil && matches(expr)
	}
	// A TIMESTAMP is an instant. Without a destination session a wall
	// time has no unambiguous meaning. Keep all six fractional digits.
	ts, isTimestamp := saved.GetLit().GetValue().(*plan.Literal_Timestampval)
	if offline && isTimestamp && saved.GetLit().Src == nil && types.Timestamp(ts.Timestampval) != types.ZeroTimestamp {
		epoch, err := types.Timestamp(ts.Timestampval).UnixToDecimal64()
		if err != nil {
			return "", err
		}
		sql := "(from_unixtime(cast('" + epoch.Format(6) + "' as decimal(20,6))))"
		if !matchesSQL(sql) {
			return "", moerr.NewInvalidInputf(ctx, "cannot preserve timestamp default for column %s", col.Name)
		}
		return sql, nil
	}
	candidate := origin
	if !offline || !matches(ast) {
		ast = rewriteLegacyJSONStringComparisons(ast, func(expr tree.Expr) (*Expr, error) {
			return binder.BindExpr(expr, 0, false)
		})
		candidate = generatedExprSQL(ast, tree.WithReplayableComparisonOps())
		if !matchesSQL(candidate) {
			candidate = ""
		}
	}
	// Other folds can also depend on the creation session. Prefer
	// saved constants when exporting to an unknown session, and when
	// explicit casts alone cannot reproduce the stored expression.
	if offline || candidate == "" {
		recovery := schemaExprRecovery{foldedLiteralZone: proc.GetSessionInfo().TimeZone}
		sql := generatedExprSQL(recovery.rewrite(ast, saved), tree.WithReplayableComparisonOps())
		if matchesSQL(sql) {
			return sql, nil
		}
	}
	if candidate == "" {
		return "", moerr.NewInvalidInputf(ctx, "cannot preserve JSON comparison in default for column %s", col.Name)
	}
	return candidate, nil
}

// renderReleasedEnumDefault makes a 4.2.9 persisted assignment replayable.
// Literal defaults can be written as ordinals; dynamic defaults must retain
// the released conversion because their value is not known at DDL time.
func renderReleasedEnumDefault(col *plan.ColDef, origin string) (string, error) {
	if col.Typ.Id != int32(types.T_enum) || col.Default == nil || col.Default.Expr == nil {
		return origin, nil
	}
	f := col.Default.Expr.GetF()
	if f == nil || f.Func == nil || f.Func.ObjName != moEnumCastValueToIndexFun || (len(f.Args) != 2 && len(f.Args) != 3) {
		return origin, nil
	}
	domain := f.Args[0].GetLit()
	if domain == nil || domain.Isnull {
		return "", moerr.NewInternalErrorNoCtx("invalid released ENUM default domain")
	}
	payload, ok := domain.Value.(*plan.Literal_Sval)
	if !ok {
		return "", moerr.NewInternalErrorNoCtx("invalid released ENUM default domain")
	}
	var encoding int64
	if len(f.Args) == 3 {
		tag := f.Args[2].GetLit()
		if tag == nil || tag.Isnull {
			return "", moerr.NewInternalErrorNoCtx("invalid released ENUM default encoding")
		}
		value, ok := tag.Value.(*plan.Literal_I64Val)
		if !ok || value.I64Val < 0 || value.I64Val > int64(types.EnumEncodingFramed) {
			return "", moerr.NewInternalErrorNoCtx("invalid released ENUM default encoding")
		}
		encoding = value.I64Val
	}
	members, err := types.DecodeEnumMembers(payload.Sval, uint32(encoding))
	if err != nil {
		return "", err
	}
	if literal := f.Args[1].GetLit(); literal != nil && !literal.Isnull {
		if value, ok := literal.Value.(*plan.Literal_Sval); ok {
			lookup, err := types.NewEnumLookup(members, types.EnumCollationLegacy, false)
			if err != nil {
				return "", err
			}
			if ordinal, ok := lookup.TryParseReleased(value.Sval); ok {
				if members[int(ordinal)-1] == value.Sval {
					return origin, nil
				}
				return strconv.Itoa(int(ordinal)), nil
			}
		}
	}
	args := formatStrLit(payload.Sval) + ", " + origin
	if len(f.Args) == 3 {
		args += ", " + strconv.FormatInt(encoding, 10)
	}
	return "(" + moEnumCastValueToIndexFun + "(" + args + "))", nil
}

// Preserve ordinary-mode ENGINE WITH spelling (also used by the 4.2 schema
// hash), but render literal backslashes for NO_BACKSLASH_ESCAPES replay.
func formatEngineOptionValueForShowCreate(value string, noBackslashEscapes bool) string {
	if noBackslashEscapes {
		return formatDDLString(value, true)
	}
	return "'" + formatStrInSingleQuotes(value) + "'"
}

// The CREATE/ALTER parser stores comments with single quotes already doubled.
// Undo that catalog spelling before quoting the value for the replay mode.
func formatDDLComment(value string, noBackslashEscapes bool) string {
	return formatDDLString(strings.ReplaceAll(value, "''", "'"), noBackslashEscapes)
}

func formatExternalTableOptionsForShowCreate(param *tree.ExternParam, noBackslashEscapes bool) string {
	if param.ScanType == tree.S3 {
		return formatS3ExternalOptionsForShowCreate(param, noBackslashEscapes)
	}
	return formatInfileExternalOptionsForShowCreate(param, noBackslashEscapes)
}

func formatIcebergTableOptionsForShowCreate(env sqliceberg.CreateSQLEnvelope, noBackslashEscapes bool) string {
	options := []struct {
		key   string
		value string
	}{
		{key: "catalog", value: env.Catalog},
		{key: "namespace", value: env.Namespace},
		{key: "table", value: env.Table},
		{key: "ref", value: env.DefaultRef},
		{key: "read_mode", value: env.ReadMode},
		{key: "write_mode", value: env.WriteMode},
	}
	var builder strings.Builder
	builder.WriteString(" ENGINE = ICEBERG WITH (")
	for i, option := range options {
		if i > 0 {
			builder.WriteString(", ")
		}
		builder.WriteString("\"")
		builder.WriteString(option.key)
		builder.WriteString("\" = ")
		builder.WriteString(formatEngineOptionValueForShowCreate(option.value, noBackslashEscapes))
	}
	builder.WriteString(")")
	return builder.String()
}

func formatMongoDBTableOptionsForShowCreate(env sqlmongodb.CreateSQLEnvelope, noBackslashEscapes bool) string {
	options := []struct {
		key   string
		value string
	}{
		{key: "connection", value: env.Connection},
		{key: "database", value: env.Database},
		{key: "collection", value: env.Collection},
		{key: "schema_mode", value: env.SchemaMode},
		{key: "conversion_mode", value: env.ConversionMode},
		{key: "max_parallelism", value: fmt.Sprintf("%d", env.MaxParallelism)},
	}
	if env.SplitKey != "" {
		options = append(options, struct {
			key   string
			value string
		}{key: "split_key", value: env.SplitKey})
	}
	var builder strings.Builder
	builder.WriteString(" ENGINE = MONGODB WITH (")
	for i, option := range options {
		if i > 0 {
			builder.WriteString(", ")
		}
		builder.WriteString("\"")
		builder.WriteString(option.key)
		builder.WriteString("\" = ")
		builder.WriteString(formatEngineOptionValueForShowCreate(option.value, noBackslashEscapes))
	}
	builder.WriteString(")")
	return builder.String()
}

func formatDataStreamTableOptionsForShowCreate(cfg sqldatastream.Config, noBackslashEscapes bool) string {
	options := []struct {
		key   string
		value string
	}{
		{key: "server", value: cfg.Server},
		{key: "port", value: fmt.Sprintf("%d", cfg.Port)},
		{key: "table", value: cfg.Table},
		{key: "recheck", value: fmt.Sprintf("%t", cfg.Recheck)},
		// cfg.APIKey is intentionally NOT emitted: SHOW CREATE output is
		// widely visible and would leak the shared secret. A datastream table
		// restored from SHOW CREATE (snapshot/PITR replay) must have its
		// 'apikey' re-supplied if the server requires one.
	}
	var builder strings.Builder
	builder.WriteString(" ENGINE = DATASTREAM WITH (")
	for i, option := range options {
		if i > 0 {
			builder.WriteString(", ")
		}
		builder.WriteString("\"")
		builder.WriteString(option.key)
		builder.WriteString("\" = ")
		builder.WriteString(formatEngineOptionValueForShowCreate(option.value, noBackslashEscapes))
	}
	builder.WriteString(")")
	return builder.String()
}

// formatKafkaTableOptionsForShowCreate renders the ENGINE = KAFKA clause of
// SHOW CREATE TABLE. No option carries a credential in v1, so everything is
// emitted verbatim and the output round-trips through CREATE.
func formatKafkaTableOptionsForShowCreate(cfg sqlkafka.Config, noBackslashEscapes bool) string {
	options := []struct {
		key   string
		value string
	}{
		{key: "brokers", value: cfg.Brokers},
		{key: "topic", value: cfg.Topic},
		{key: "partition", value: fmt.Sprintf("%d", cfg.Partition)},
		{key: "autocommit", value: fmt.Sprintf("%t", cfg.Autocommit)},
		{key: "group", value: cfg.Group},
		{key: "format", value: cfg.Format},
	}
	if cfg.Format == sqlkafka.FormatCSV {
		options = append(options, struct{ key, value string }{key: "separator", value: cfg.Separator})
	}
	var builder strings.Builder
	builder.WriteString(" ENGINE = KAFKA WITH (")
	for i, option := range options {
		if i > 0 {
			builder.WriteString(", ")
		}
		builder.WriteString("\"")
		builder.WriteString(option.key)
		builder.WriteString("\" = ")
		builder.WriteString(formatEngineOptionValueForShowCreate(option.value, noBackslashEscapes))
	}
	builder.WriteString(")")
	return builder.String()
}

func formatForeignTableOptionsForShowCreate(cfg foreignext.Config, noBackslashEscapes bool) string {
	var builder strings.Builder
	builder.WriteString(" ENGINE = ")
	builder.WriteString(strings.ToUpper(cfg.Kind))
	options := make([]struct{ key, value string }, 0, 2)
	if cfg.ConfigJSON != "" {
		// A config carries credentials (ES password, DSN password): SHOW
		// CREATE output is widely visible, so it is always redacted. A table
		// restored from SHOW CREATE (snapshot/PITR replay) must have its
		// 'config' re-supplied, or be created without one and use the
		// @esql_tvf_config / @sql_tvf_config session variable.
		options = append(options, struct{ key, value string }{"config", "<redacted>"})
	}
	if cfg.DefaultQuery != "" {
		options = append(options, struct{ key, value string }{"query", cfg.DefaultQuery})
	}
	if cfg.Pushdown {
		// Only the non-default is rendered: a table that never opted into
		// pushdown keeps showing exactly the options its owner wrote.
		options = append(options, struct{ key, value string }{"pushdown", "true"})
	}
	if len(options) > 0 {
		builder.WriteString(" WITH (")
		for i, option := range options {
			if i > 0 {
				builder.WriteString(", ")
			}
			builder.WriteString("\"")
			builder.WriteString(option.key)
			builder.WriteString("\" = ")
			builder.WriteString(formatEngineOptionValueForShowCreate(option.value, noBackslashEscapes))
		}
		builder.WriteString(")")
	}
	return builder.String()
}

func formatInfileExternalOptionsForShowCreate(param *tree.ExternParam, noBackslashEscapes bool) string {
	if pattern, writable := GetWriteFilePattern(param); writable {
		// Writable external tables must be recreatable from their own DDL:
		// snapshot/PITR restore replays SHOW CREATE output, so masking the
		// read FILEPATH (or emitting empty optional keys, which the read-side
		// option validator rejects — e.g. 'JSONDATA'='') would silently
		// produce a table that can write but not read its files.
		parts := make([]string, 0, 6)
		appendInfileOptionForShowCreate(&parts, "FILEPATH", param.Filepath, noBackslashEscapes)
		appendInfileOptionForShowCreate(&parts, "COMPRESSION", param.CompressType, noBackslashEscapes)
		appendInfileOptionForShowCreate(&parts, "FORMAT", param.Format, noBackslashEscapes)
		appendInfileOptionForShowCreate(&parts, "JSONDATA", param.JsonData, noBackslashEscapes)
		appendInfileOptionForShowCreate(&parts, "WRITE_FILE_PATTERN", pattern, noBackslashEscapes)
		// The CSV reader skips lines whose raw prefix matches COMMENT (the writer
		// encloses colliding first fields), so the marker affects readback and
		// must round-trip; omitted when unset.
		appendInfileOptionForShowCreate(&parts, "COMMENT", GetCSVComment(param), noBackslashEscapes)
		return " INFILE{" + strings.Join(parts, ",") + "}"
	}
	filepath := ""
	if param.HivePartitioning {
		filepath = param.Filepath
	}
	parts := []string{
		"'FILEPATH'=" + formatDDLString(filepath, noBackslashEscapes),
		"'COMPRESSION'=" + formatDDLString(param.CompressType, noBackslashEscapes),
		"'FORMAT'=" + formatDDLString(param.Format, noBackslashEscapes),
		"'JSONDATA'=" + formatDDLString(param.JsonData, noBackslashEscapes),
	}
	// The CSV reader skips lines whose raw prefix matches COMMENT, so the marker
	// changes which rows are returned; round-trip it (omitted when unset).
	appendInfileOptionForShowCreate(&parts, "COMMENT", GetCSVComment(param), noBackslashEscapes)
	appendInfileOptionForShowCreate(&parts, "JSON_BINARY", param.JsonBinary, noBackslashEscapes)
	appendHivePartitionOptionsForShowCreate(&parts, param, true, noBackslashEscapes)
	return " INFILE{" + strings.Join(parts, ",") + "}"
}

// appendInfileOptionForShowCreate appends 'KEY'='value' when the value is
// non-empty (the read-side option validators reject empty values for keys
// like jsondata, so omitted is the recreatable form of "unset").
func appendInfileOptionForShowCreate(parts *[]string, key, value string, noBackslashEscapes bool) {
	if value == "" {
		return
	}
	*parts = append(*parts, "'"+key+"'="+formatDDLString(value, noBackslashEscapes))
}

func formatS3ExternalOptionsForShowCreate(param *tree.ExternParam, noBackslashEscapes bool) string {
	parts := make([]string, 0, len(param.Option)/2+2)
	if param.S3Param != nil {
		appendExternalOptionForShowCreate(&parts, "endpoint", param.S3Param.Endpoint, false, noBackslashEscapes)
		appendExternalOptionForShowCreate(&parts, "region", param.S3Param.Region, false, noBackslashEscapes)
		if hasExternalOption(param, "access_key_id") {
			appendExternalOptionForShowCreate(&parts, "access_key_id", param.S3Param.APIKey, true, noBackslashEscapes)
		}
		if hasExternalOption(param, "secret_access_key") {
			appendExternalOptionForShowCreate(&parts, "secret_access_key", param.S3Param.APISecret, true, noBackslashEscapes)
		}
		appendExternalOptionForShowCreate(&parts, "bucket", param.S3Param.Bucket, false, noBackslashEscapes)
	}
	appendExternalOptionForShowCreate(&parts, "filepath", param.Filepath, false, noBackslashEscapes)
	if param.S3Param != nil {
		appendExternalOptionForShowCreate(&parts, "provider", param.S3Param.Provider, false, noBackslashEscapes)
		appendExternalOptionForShowCreate(&parts, "role_arn", param.S3Param.RoleArn, false, noBackslashEscapes)
		appendExternalOptionForShowCreate(&parts, "external_id", param.S3Param.ExternalId, false, noBackslashEscapes)
	}
	appendExternalOptionForShowCreate(&parts, "compression", param.CompressType, false, noBackslashEscapes)
	appendExternalOptionForShowCreate(&parts, "format", param.Format, false, noBackslashEscapes)
	appendExternalOptionForShowCreate(&parts, "jsondata", param.JsonData, false, noBackslashEscapes)
	appendExternalOptionForShowCreate(&parts, JSONBinaryOptionKey, param.JsonBinary, false, noBackslashEscapes)
	if pattern, ok := GetWriteFilePattern(param); ok {
		appendExternalOptionForShowCreate(&parts, ExternalWriteFilePatternKey, pattern, false, noBackslashEscapes)
	}
	// The CSV reader skips lines whose raw prefix matches COMMENT, so the marker
	// changes which rows are returned; round-trip it (omitted when unset).
	appendExternalOptionForShowCreate(&parts, CSVCommentKey, GetCSVComment(param), false, noBackslashEscapes)
	appendHivePartitionOptionsForShowCreate(&parts, param, false, noBackslashEscapes)
	return " URL s3option{" + strings.Join(parts, ",") + "}"
}

func appendHivePartitionOptionsForShowCreate(parts *[]string, param *tree.ExternParam, upperKey, noBackslashEscapes bool) {
	if !param.HivePartitioning {
		return
	}
	hivePartitioningKey := "hive_partitioning"
	hivePartitionColsKey := "hive_partition_columns"
	if upperKey {
		hivePartitioningKey = "HIVE_PARTITIONING"
		hivePartitionColsKey = "HIVE_PARTITION_COLUMNS"
	}
	appendExternalOptionForShowCreate(parts, hivePartitioningKey, "true", false, noBackslashEscapes)
	appendExternalOptionForShowCreate(parts, hivePartitionColsKey, strings.Join(param.HivePartitionCols, ","), false, noBackslashEscapes)
}

func appendExternalOptionForShowCreate(parts *[]string, key, value string, mask, noBackslashEscapes bool) {
	if value == "" && !mask {
		return
	}
	if mask {
		value = "******"
	}
	*parts = append(*parts, formatDDLString(key, noBackslashEscapes)+"="+formatDDLString(value, noBackslashEscapes))
}

func hasExternalOption(param *tree.ExternParam, key string) bool {
	for i := 0; i < len(param.Option); i += 2 {
		if strings.EqualFold(param.Option[i], key) {
			return true
		}
	}
	return false
}

// Character replace mapping maps certain special characters to their escape sequences.
var replaceMap = map[rune]string{
	'\000': "\\0",
	'\'':   "''",
	'\n':   "\\n",
	'\r':   "\\r",
}

// EscapeFormat output escape character with backslash.
func EscapeFormat(s string) string {
	var buf bytes.Buffer
	for _, old := range s {
		if newVal, ok := replaceMap[old]; ok {
			buf.WriteString(newVal)
			continue
		}
		buf.WriteRune(old)
	}
	return buf.String()
}

func formatStrLit(s string) string {
	var buf strings.Builder
	buf.Grow(len(s) + 2)
	buf.WriteByte('\'')
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\':
			buf.WriteString("\\\\")
		case '\'':
			buf.WriteString("''")
		case '\n':
			buf.WriteString("\\n")
		case '\r':
			buf.WriteString("\\r")
		case '\x00':
			buf.WriteString("\\0")
		default:
			buf.WriteByte(s[i])
		}
	}
	buf.WriteByte('\'')
	return buf.String()
}

func formatStr(str string) string {
	tmp := strings.Replace(str, "`", "``", -1)
	strLen := len(tmp)
	if strLen < 2 {
		return tmp
	}
	if tmp[0] == '\'' && tmp[strLen-1] == '\'' {
		return "'" + strings.Replace(tmp[1:strLen-1], "'", "''", -1) + "'"
	}
	return strings.Replace(tmp, "'", "''", -1)
}

// Historical 4.2 archive hashes include this exact policy. Do not use it for
// replayable DDL, and do not replace it with main's newer fingerprint policy.
func formatDefaultExpr(expr string) string {
	trimmed := strings.TrimSpace(expr)
	if strings.HasPrefix(trimmed, "(") && strings.HasSuffix(trimmed, ")") {
		return trimmed
	}
	return formatStr(expr)
}

// Catalog origins use ordinary backslash escaping regardless of the reader's
// mode. Reformat the scalar AST without evaluating or rebinding it.
func formatExprWithoutBackslashEscapes(origin string, opts ...tree.FmtCtxOption) (string, error) {
	stmt, err := mysql.ParseOne(context.Background(), "select "+origin, 1)
	if err != nil {
		return "", err
	}
	defer stmt.Free()
	selectStmt, ok := stmt.(*tree.Select)
	if !ok {
		return "", moerr.NewInternalErrorNoCtx("invalid stored default expression")
	}
	clause, ok := selectStmt.Select.(*tree.SelectClause)
	if !ok || len(clause.Exprs) != 1 || (clause.Exprs[0].As != nil && !clause.Exprs[0].As.Empty()) ||
		clause.Where != nil || clause.GroupBy != nil || clause.Having != nil ||
		selectStmt.With != nil || len(selectStmt.OrderBy) != 0 || selectStmt.Limit != nil {
		return "", moerr.NewInternalErrorNoCtx("invalid stored default expression")
	}
	// A SELECT without FROM has a single implicit empty table name in this AST.
	if clause.From == nil || len(clause.From.Tables) != 1 {
		return "", moerr.NewInternalErrorNoCtx("invalid stored default expression")
	}
	table, ok := clause.From.Tables[0].(*tree.AliasedTableExpr)
	if !ok {
		return "", moerr.NewInternalErrorNoCtx("invalid stored default expression")
	}
	name, ok := table.Expr.(*tree.TableName)
	if !ok || name.ObjectName != "" {
		return "", moerr.NewInternalErrorNoCtx("invalid stored default expression")
	}
	opts = append(opts, tree.WithSingleQuoteString(), tree.WithNoBackslashEscape())
	return tree.StringWithOpts(clause.Exprs[0].Expr, dialect.MYSQL, opts...), nil
}

func getTimeStampByTsHint(ctx CompilerContext, AtTsExpr *tree.AtTimeStamp) (snapshot *plan.Snapshot, err error) {
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	return builder.ResolveTsHint(AtTsExpr)
}
