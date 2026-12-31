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
	"encoding/csv"
	"fmt"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	sqldatastream "github.com/matrixorigin/matrixone/pkg/sql/datastream"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/foreignext"
	sqliceberg "github.com/matrixorigin/matrixone/pkg/sql/iceberg"
	sqlkafka "github.com/matrixorigin/matrixone/pkg/sql/kafka"
	sqlmongodb "github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

// ConstructCreateTableSQL used to build CREATE Table statement
func ConstructCreateTableSQL(
	ctx CompilerContext,
	tableDef *plan.TableDef,
	snapshot *Snapshot,
	useDbName bool,
	cloneStmt *tree.CloneTable,
) (string, tree.Statement, error) {
	return constructPublicCreateTableSQL(ctx, tableDef, snapshot, useDbName, cloneStmt, nil, nil)
}

// ConstructCreateTableSQLWithDependencies renders the SHOW CREATE TABLE form
// (no clone scope, no database qualification) and additionally reports the
// foreign-key parent identities the rendered REFERENCES clauses resolved. The
// dependencies come from the same successful catalog lookups that supplied
// the clause, so the capture can never diverge from what was rendered
// (review 6098082745): the render loop's per-name deduplication and its
// lookup, error and early-return rules apply to the capture identically.
// A self-reference contributes no extra identity (the SHOW target itself is
// captured); repeated parents are deduplicated where the captured refs reach
// the plan's dependency list.
func ConstructCreateTableSQLWithDependencies(
	ctx CompilerContext,
	tableDef *plan.TableDef,
	snapshot *Snapshot,
) (string, tree.Statement, []*ObjectRef, *ObjectRef, error) {
	var fkParents []*ObjectRef
	var dbDefaultRef *ObjectRef
	displaySQL, stmt, err := constructPublicCreateTableSQL(ctx, tableDef, snapshot, false, nil, &fkParents, &dbDefaultRef)
	if err != nil {
		return "", nil, nil, nil, err
	}
	return displaySQL, stmt, fkParents, dbDefaultRef, nil
}

// Only standalone CREATE text must carry its own semantics. LIKE, CLONE,
// ALTER COPY and physical archives retain separate bound expressions.
func constructPublicCreateTableSQL(
	ctx CompilerContext, tableDef *plan.TableDef, snapshot *Snapshot, useDbName bool, cloneStmt *tree.CloneTable,
	fkParents *[]*ObjectRef, dbDefaultRef **ObjectRef,
) (string, tree.Statement, error) {
	// This formatter is also used by context-free consumers that do not own a
	// source catalog snapshot (CDC, publication, and dump). Planner entry points
	// reconcile index visibility before calling here. Subscription-aware clone
	// planning additionally passes its scoped publisher identity explicitly.
	var sourceSubscription *SubscriptionMeta
	sqlMode := ""
	if ctx != nil {
		sqlMode = *parserSQLModeFromContext(ctx)
		sourceSubscription = ctx.GetQueryingSubscription()
	}
	for _, col := range tableDef.Cols {
		if gen := col.GetGeneratedCol(); gen != nil && !canReplayGeneratedDateCasts(gen, sqlMode) {
			return "", nil, moerr.NewNotSupportedNoCtxf(
				"cannot emit CREATE TABLE for generated column %s: SQL cannot preserve the legacy text-to-DATE cast", col.Name)
		}
	}
	return constructCreateTableSQL(
		ctx, tableDef, snapshot, useDbName, cloneStmt, true,
		sourceSubscription,
		false, sqlMode, nil, fkParents, dbDefaultRef,
	)
}

func canReplayGeneratedDateCasts(gen *plan.GeneratedCol, sqlMode string) bool {
	// CAST.0 also implements implicit assignment. Released trees have no
	// syntax markers, so check for DATE casts in the original SQL only when
	// a text-to-DATE CAST.0 could have come from explicit syntax.
	var unmarked, legacy bool
	marked := 0
	_ = plan.VisitExprTree(gen.Expr, func(node *plan.Expr) error {
		if node.Typ.Id == int32(types.T_date) && node.GetF().GetSyntaxExplicitCast() {
			marked++
			legacy = legacy || isTextDateCast(node, 0)
		} else {
			unmarked = unmarked || isTextDateCast(node, 0)
		}
		return nil
	})
	if legacy || !unmarked {
		return !legacy
	}
	stmt, _, visit, err := parseTableDumpExpression(context.Background(), gen.OriginString, sqlMode)
	if err != nil {
		return false
	}
	defer stmt.Free()
	return visit.dateCasts == marked
}

func createTableIndexVisible(indexDef *plan.IndexDef) bool {
	if visible, isSet := catalog.GetIndexVisibility(indexDef); isSet {
		return visible
	}
	// A context-free caller cannot query mo_indexes. Preserve proto3's
	// historical default rather than treating an omitted bool as INVISIBLE.
	return true
}

func constructCreateTableSQL(
	ctx CompilerContext,
	tableDef *plan.TableDef,
	snapshot *Snapshot,
	useDbName bool,
	cloneStmt *tree.CloneTable,
	includeChecks bool,
	sourceSubscription *SubscriptionMeta,
	legacyDumpDefaults bool,
	sqlMode string,
	replayOut *string,
	fkParents *[]*ObjectRef,
	dbDefaultRef **ObjectRef,
) (string, tree.Statement, error) {
	return constructCreateTableSQLWithCommentFormat(
		ctx, tableDef, snapshot, useDbName, cloneStmt, includeChecks,
		sourceSubscription, legacyDumpDefaults, false, false, false, sqlMode, replayOut, fkParents, dbDefaultRef,
	)
}

// ConstructCreateTableSQLForSchemaHash preserves the historical column/table
// comment and string-default representation used by persisted DUMP schema
// fingerprints. Its output is hash input, not replayable SQL. Ordinary SQL
// consumers must use ConstructCreateTableSQL, which renders both for replay.
func ConstructCreateTableSQLForSchemaHash(tableDef *plan.TableDef) (string, error) {
	return constructCreateTableSQLForDumpHash(tableDef, false)
}

// ConstructCreateTableSQLForReleasedV1DumpHash renders the v4.2 physical
// fingerprint. The caller proves the native layout or bytewise text payload.
func ConstructCreateTableSQLForReleasedV1DumpHash(tableDef *plan.TableDef) (string, error) {
	return constructCreateTableSQLForDumpHash(tableDef, true)
}

// ConstructCreateTableSQLForReleasedDumpShow reconstructs the historical
// SHOW declaration used to verify a released archive's composite key schema.
func ConstructCreateTableSQLForReleasedDumpShow(tableDef *plan.TableDef) (string, error) {
	var replay string
	display, _, err := constructCreateTableSQL(
		nil, tableDef, nil, false, nil, true, nil, false, "", &replay, nil, nil,
	)
	return display, err
}

func constructCreateTableSQLForDumpHash(tableDef *plan.TableDef, releasedV1Fingerprint bool) (string, error) {
	sql, _, err := constructCreateTableSQLWithCommentFormat(
		nil, tableDef, nil, false, nil, true, nil, true, true, false, releasedV1Fingerprint, "", nil, nil, nil,
	)
	return sql, err
}

// ConstructCreateTableSQLForDump renders the current schema for replay in the
// default parser mode, with explicit database-independent defaults.
func ConstructCreateTableSQLForDump(tableDef *plan.TableDef) (string, error) {
	var replay string
	_, _, err := constructCreateTableSQLWithCommentFormat(
		nil, tableDef, nil, false, nil, true, nil, false, false, true, false, "", &replay, nil, nil,
	)
	return replay, err
}

func constructCreateTableSQLWithCommentFormat(
	ctx CompilerContext,
	tableDef *plan.TableDef,
	snapshot *Snapshot,
	useDbName bool,
	cloneStmt *tree.CloneTable,
	includeChecks bool,
	sourceSubscription *SubscriptionMeta,
	legacyDumpDefaults bool,
	legacyStoredComments bool,
	omitImplicitNullDefault bool,
	releasedV1Fingerprint bool,
	sqlMode string,
	replayOut *string,
	fkParents *[]*ObjectRef,
	dbDefaultRef **ObjectRef,
) (string, tree.Statement, error) {
	// Replaying native metadata through a legacy SQL alias would change its
	// semantics. Until activation, reject rather than emit a lossy dump.
	if err := plan.RequireLegacyCollations(tableDef); err != nil {
		return "", nil, err
	}
	var err error
	var createStr string
	noBackslashEscapes := mysql.ParseSQLModeFlags(sqlMode).Has(mysql.SQLModeNoBackslashEscapes)
	rewritePairs := make([]struct {
		start   int
		length  int
		rewrite string
	}, 0)
	var checkDefs []string
	if includeChecks {
		checkDefs = constructCheckDefs(tableDef, legacyStoredComments)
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
				mongoColumns[strings.ToLower(column.Name)] = column
			}
		}
	}

	tblName := tableDef.Name
	schemaName := tableDef.DbName
	dbTblName := sqlquote.Ident(tblName)
	if useDbName {
		dbTblName = sqlquote.QualifiedIdent(schemaName, tblName)
	}

	if tableDef.FeatureFlag&features.HiveExternal != 0 {
		p := getExternParamFromTableDef(tableDef)
		ref := p.HiveTable
		if ref == nil {
			return "", nil, moerr.NewInternalErrorNoCtx("missing Hive table mapping")
		}
		createStr = fmt.Sprintf("CREATE EXTERNAL TABLE %s FROM HIVE CATALOG %s DATABASE %s TABLE %s", dbTblName, sqlquote.Ident(ref.Catalog), sqlquote.Ident(ref.Database), sqlquote.Ident(ref.Table))
		var stmt tree.Statement
		if ctx != nil {
			stmt, err = getRewriteSQLStmtWithSQLMode(ctx, createStr, sqlMode)
		}
		return createStr, stmt, err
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

	rowCount := 0
	var pkDefs []string
	isClusterTable := util.TableIsClusterTable(tableDef.TableType)
	displayTableCharset := effectiveTableCharsetForShowCreate(tableDef)
	columnTableCharset := displayTableCharset
	if tableDef.TableType == catalog.SystemExternalRel || tableDef.EnumUnsupportedDefault != nil {
		// External-table grammar has no table charset option. Use a sentinel
		// that makes every text column emit its own replay-safe collation instead
		// of relying on a table clause that would make the DDL unparsable. A
		// persisted unsupported default likewise cannot describe its columns.
		columnTableCharset = uint32(types.CharsetLegacy)
	}

	// col.Name -> col.OriginName
	colNameToOriginName := make(map[string]string)
	colIdToOriginName := make(map[uint64]string)
	var columnSQL strings.Builder
	columnSQL.WriteString(createStr)
	for _, col := range tableDef.Cols {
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

		typeStr := formatColTypeForSQLMode(col.Typ, sqlMode)
		if releasedV1Fingerprint && col.Typ.Id == int32(types.T_bool) {
			// Released v1 writers hashed BOOL for the native boolean type.
			typeStr = "BOOL"
		}
		if strings.HasPrefix(typeStr, "ENUM") || strings.HasPrefix(typeStr, "SET") {
			prefix := strings.IndexByte(typeStr, '(')
			typeStr = strings.ToLower(typeStr[:prefix]) + typeStr[prefix:]
		} else {
			typeStr = strings.ToLower(typeStr)
		}
		fmt.Fprintf(buf, "  %s %s", sqlquote.Ident(colNameOrigin), typeStr)
		// The released writer had no column clause for the proven v1
		// bytewise VARCHAR. Its replay-safe collation is modern metadata.
		releasedBytewisePayload := releasedV1Fingerprint && col.Typ.Id == int32(types.T_varchar) &&
			col.Typ.Charset == uint32(types.CharsetUTF8MB4Bin) &&
			columnTableCharset == uint32(types.CharsetUTF8MB4Bin)
		if !releasedBytewisePayload {
			appendTextCharsetForShowCreate(buf, col.Typ, columnTableCharset)
		}

		//-------------------------------------------------------------------------------------------------------------
		if col.GeneratedCol != nil && col.GeneratedCol.Expr != nil {
			// Generated column: output GENERATED ALWAYS AS (expr) STORED/VIRTUAL
			if !col.Default.NullAbility {
				buf.WriteString(" NOT NULL")
			}
			buf.WriteString(" GENERATED ALWAYS AS (" + col.GeneratedCol.OriginString + ")")
			if col.GeneratedCol.IsStored {
				buf.WriteString(" STORED")
			} else {
				buf.WriteString(" VIRTUAL")
			}
		} else if col.Typ.AutoIncr {
			buf.WriteString(" NOT NULL AUTO_INCREMENT")
		} else {
			// Archive and ALTER COPY replay verify the stored origins directly.
			renderPublicDefault := !legacyDumpDefaults && replayOut == nil
			if !col.Default.NullAbility {
				buf.WriteString(" NOT NULL")
			}

			if strings.EqualFold(col.Default.OriginString, "null") ||
				len(col.Default.OriginString) == 0 {
				if col.Default.NullAbility {
					if col.Typ.Id == int32(types.T_timestamp) {
						buf.WriteString(" NULL")
					}
					if !omitImplicitNullDefault || col.Default.OriginString != "" {
						buf.WriteString(" DEFAULT NULL")
					}
				}
			} else if len(col.Default.OriginString) > 0 {
				defaultSQL := strings.TrimSpace(col.Default.OriginString)
				if renderPublicDefault {
					defaultSQL, err = formatTemporalDefaultForReplay(defaultSQL, col.Default.Expr, col.Typ)
					if err != nil {
						return "", nil, err
					}
				}
				if legacyDumpDefaults {
					defaultSQL = formatTableDumpHashDefault(col.Default.OriginString, col.Default.Expr)
				} else if noBackslashEscapes && strings.Contains(defaultSQL, "\\") {
					defaultSQL, err = formatDefaultWithoutBackslashEscapes(defaultSQL)
					if err != nil {
						return "", nil, err
					}
				}
				buf.WriteString(" DEFAULT " + defaultSQL)
			}

			if col.OnUpdate != nil && col.OnUpdate.Expr != nil {
				onUpdateSQL := col.OnUpdate.OriginString
				if renderPublicDefault {
					if fn := legacyNoArgCurrentTimestamp(temporalDefaultSource(col.OnUpdate.Expr)); fn != nil {
						onUpdateSQL = strings.ToUpper(fn.Func.ObjName) + "(6)"
					} else if col.Typ.Id == int32(types.T_timestamp) && col.Typ.Scale > 0 {
						onUpdateSQL = formatImplicitTimestampPrecision(onUpdateSQL, col.OnUpdate.Expr, col.Typ.Scale)
					}
				}
				buf.WriteString(" ON UPDATE " + onUpdateSQL)
			}
		}

		if col.Comment != "" {
			comment := col.Comment
			if !legacyStoredComments {
				comment = formatStoredComment(comment, sqlMode)
			}
			buf.WriteString(" COMMENT '" + comment + "'")
		}
		if mapping, ok := mongoColumns[strings.ToLower(col.Name)]; ok {
			buf.WriteString(" MONGODB_PATH '")
			buf.WriteString(formatStrInSingleQuotesForSQLMode(mapping.Path, sqlMode))
			buf.WriteString("' MONGODB_CONVERT '")
			buf.WriteString(formatStrInSingleQuotesForSQLMode(mapping.Conversion, sqlMode))
			buf.WriteString("'")
		}

		columnSQL.Write(buf.Bytes())
		rowCount++
		if col.Primary {
			pkDefs = append(pkDefs, col.Name)
		}
	}
	createStr = columnSQL.String()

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
			if indexdef == nil {
				continue
			}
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
			indexVisible := createTableIndexVisible(indexdef)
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
				indexStr += indexIncludeColumnsToString(includedColumns, colNameToOriginName, legacyStoredComments)

				if indexdef.IndexAlgoParams != "" {
					val, err := json.Get([]byte(indexdef.IndexAlgoParams), "parser")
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
						indexStr += paramStr
					} else {
						val, err = json.Get([]byte(indexdef.IndexAlgoParams), catalog.Async)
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
				if !indexVisible {
					indexStr += " INVISIBLE"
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
				if value, err := json.Get([]byte(indexdef.IndexAlgoParams), catalog.IndexAlgoParamKeyPartOrder); err == nil {
					order, err = value.StrictString()
					if err != nil {
						return "", nil, err
					}
				}
				indexStr += "("
				rewriteIndexStr += "("
				i := 0
				for ordinal, part := range indexdef.Parts {
					if catalog.IsAlias(part) {
						continue
					}
					if i > 0 {
						indexStr += ","
						rewriteIndexStr += ","
					}

					if col := functionalIndexPartColumn(tableDef, indexdef, ordinal); col != nil {
						if err := validateFunctionalTable(ctx.GetContext(), tableDef); err != nil {
							return "", nil, err
						}
						expressionPart := "(" + col.GeneratedCol.OriginString + ")"
						indexStr += expressionPart
						rewriteIndexStr += expressionPart
					} else {
						originPart := colNameToOriginName[part]
						indexStr += sqlquote.Ident(originPart)
						rewriteIndexStr += sqlquote.Ident(originPart)
						if length, ok := prefixLengths[part]; ok {
							prefixLength := fmt.Sprintf("(%d)", length)
							indexStr += prefixLength
							rewriteIndexStr += prefixLength
						}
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
				includeList := indexIncludeColumnsToString(includedColumns, colNameToOriginName, legacyStoredComments)
				indexStr += includeList
				rewriteIndexStr += includeList
				if !indexVisible {
					indexStr += " INVISIBLE"
					rewriteIndexStr += " INVISIBLE"
				}
				if indexStr != rewriteIndexStr {
					rewritePairs = append(rewritePairs, struct {
						start   int
						length  int
						rewrite string
					}{start: -1, length: len(indexStr), rewrite: rewriteIndexStr})
				}
			}
			if indexdef.Comment != "" {
				formattedComment := formatStrInSingleQuotesForSQLMode(indexdef.Comment, sqlMode)
				indexStr += fmt.Sprintf(" COMMENT '%s'", formattedComment)
				if len(rewritePairs) > 0 && rewritePairs[len(rewritePairs)-1].start < 0 &&
					rewritePairs[len(rewritePairs)-1].length < len(indexStr) {
					rewritePairs[len(rewritePairs)-1].length = len(indexStr)
					rewritePairs[len(rewritePairs)-1].rewrite = rewritePairs[len(rewritePairs)-1].rewrite + fmt.Sprintf(" COMMENT '%s'", formattedComment)
				}
			}
			if rowCount != 0 {
				createStr += ",\n"
			}
			if len(rewritePairs) > 0 && rewritePairs[len(rewritePairs)-1].start < 0 {
				rewritePairs[len(rewritePairs)-1].start = len(createStr)
			}
			createStr += indexStr
		}
	}

	sourceDatabaseName := ""
	if cloneStmt != nil {
		sourceDatabaseName = cloneStmt.SrcTable.SchemaName.String()
		if sourceSubscription != nil {
			sourceDatabaseName = sourceSubscription.DbName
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
			if _, tempTableDef, err = ctx.Resolve(schemaName, fkDef.Name, snap, nil); err != nil {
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

		if sourceDatabaseName == fkDef.DbName {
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

		var (
			fkTableDef  *TableDef
			fkParentRef *ObjectRef
		)
		//fk self reference
		if fk.ForeignTbl == 0 {
			fkTableDef = tableDef
		} else {
			if sourceSubscription != nil {
				if fkParentRef, fkTableDef, err = ctx.ResolveSubscriptionTableById(fk.ForeignTbl, sourceSubscription); err != nil {
					return "", nil, err
				}
				if fkTableDef, err = updateFKTableDef(fkTableDef); err != nil {
					return "", nil, err
				}
			} else {
				if fkParentRef, fkTableDef, err = ctx.ResolveById(fk.ForeignTbl, snapshot); err != nil {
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

		// Record the parent identity from the same successful lookup that
		// supplied this REFERENCES clause, never a second catalog observation
		// (review 6098082745). Capturing here keeps this loop's per-name
		// deduplication and its lookup, error and early-return rules
		// authoritative for the captured dependency set. A self-reference
		// contributes no extra identity: the SHOW target itself is captured.
		if fkParents != nil && fk.ForeignTbl != 0 && fkParentRef != nil {
			if ref := prepareSchemaRefWithSnapshot(fkParentRef, fkTableDef, snapshot); ref != nil {
				if sourceSubscription != nil {
					ref.SubscriptionName = sourceSubscription.SubName
					ref.PubInfo = &plan.PubInfo{TenantId: int32(sourceSubscription.AccountId)}
				}
				*fkParents = append(*fkParents, ref)
			}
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
		if cloneStmt == nil && sourceSubscription != nil && fkRefDbName == sourceSubscription.DbName {
			fkRefDbName = sourceSubscription.SubName
		}
		if cloneStmt != nil && (cloneStmt.StmtType == tree.WithinAccCloneDB || cloneStmt.StmtType == tree.BetweenAccCloneDB) &&
			sourceDatabaseName == fkTableDef.DbName {
			fkRefDbName = schemaName
		}
		fkRefDbTblName := sqlquote.Ident(fkTableDef.Name)
		// CREATE TABLE LIKE rewrites the target database into tableDef before
		// rebuilding the source definition. Keep ordinary same-database references
		// qualified so the recursive planner does not fall back to the session DB.
		if cloneStmt != nil || tableDef.DbName != fkTableDef.DbName ||
			(useDbName && sourceSubscription == nil && fkRefDbName != "") {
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
	createStr += ")"
	if !releasedV1Fingerprint && tableDef.TableType != catalog.SystemExternalRel {
		// Replayed definitions (LIKE, rebuilds and historical restore) must not
		// inherit a different target database default. Ordinary SHOW can omit
		// general_ci only when the current database would actually supply it.
		charsetContext := ctx
		if useDbName || IsSnapshotValid(snapshot) {
			charsetContext = nil
		} else if tableDef.EnumUnsupportedDefault == nil && charsetContext != nil && displayTableCharset == uint32(types.CharsetUTF8) {
			database := schemaName
			if sourceSubscription != nil {
				// The compiler owns the subscriber, not the publisher database.
				// Omission is safe only under the subscriber's replay default.
				database = sourceSubscription.SubName
			}
			if database == "" {
				database = ctx.DefaultDatabase()
			}
			defaults, err := GetDatabaseDefaults(ctx, database, snapshot)
			if err != nil {
				return "", nil, err
			}
			if !DatabaseDefaultOmitSafeCollation(defaults) {
				charsetContext = nil
			}
			if dbDefaultRef != nil && defaults != nil {
				// The table-level charset spelling above depends on whether
				// this database's default still supplies utf8mb4_general_ci.
				// Capture the exact catalog input the renderer read (review
				// 6099442104) so prepared reuse revalidates it: the class
				// marker records which emission this render chose, and a flip
				// in either direction must rebuild the plan. The nil gate
				// (system database or disabled service) reads no row and so
				// captures nothing.
				class := int64(2)
				if DatabaseDefaultOmitSafeCollation(defaults) {
					class = 1
				}
				*dbDefaultRef = &ObjectRef{
					Db:         int64(defaults.DatabaseId),
					Obj:        DatabaseDefaultDependencyObjID,
					SchemaName: database,
					ObjName:    catalog.MODatabaseDefaults,
					Server:     class,
				}
			}
		}
		if unsupported := tableDef.EnumUnsupportedDefault; unsupported != nil {
			createStr += collation.FormatTableDefault(unsupported.Charset, unsupported.Collation)
		} else {
			createStr += tableCharsetForShowCreate(charsetContext, displayTableCharset)
		}
	}

	var comment string
	var properties []*plan.Property // Collect non-system properties for PROPERTIES clause
	for _, def := range tableDef.Defs {
		if proDef, ok := def.Def.(*plan.TableDef_DefType_Properties); ok {
			for _, kv := range proDef.Properties.Properties {
				if kv.Key == catalog.SystemRelAttr_Comment {
					value := kv.Value
					if !legacyStoredComments {
						value = formatStoredComment(value, sqlMode)
					}
					comment = " COMMENT='" + value + "'"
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
	if tableDef.AutoIdCache != 0 {
		createStr += fmt.Sprintf(" AUTO_ID_CACHE=%d", tableDef.AutoIdCache)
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
				partitionBy += fmt.Sprintf(" partitions %d", len(meta.Partitions))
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
			propsStr += fmt.Sprintf("%s = %s", formatStrLitForSQLMode(prop.Key, sqlMode), formatStrLitForSQLMode(prop.Value, sqlMode))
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
			createStr += formatIcebergTableOptionsForShowCreate(env, sqlMode)
			var stmt tree.Statement
			if ctx != nil {
				stmt, err = getRewriteSQLStmtWithSQLMode(ctx, createStr, sqlMode)
			}
			return createStr, stmt, err
		}
		if len(mongoColumns) > 0 {
			createStr += formatMongoDBTableOptionsForShowCreate(mongoEnvelope, sqlMode)
			var stmt tree.Statement
			if ctx != nil {
				stmt, err = getRewriteSQLStmtWithSQLMode(ctx, createStr, sqlMode)
			}
			return createStr, stmt, err
		}
		if dsCfg, found, parseErr := IsDataStreamTableDef(ctx.GetContext(), tableDef); parseErr != nil {
			return "", nil, parseErr
		} else if found {
			createStr += formatDataStreamTableOptionsForShowCreate(dsCfg, sqlMode)
			var stmt tree.Statement
			if ctx != nil {
				stmt, err = getRewriteSQLStmtWithSQLMode(ctx, createStr, sqlMode)
			}
			return createStr, stmt, err
		}
		if fCfg, found, parseErr := IsForeignTableDef(ctx.GetContext(), tableDef); parseErr != nil {
			return "", nil, parseErr
		} else if found {
			createStr += formatForeignTableOptionsForShowCreate(fCfg, sqlMode)
			var stmt tree.Statement
			if ctx != nil {
				stmt, err = getRewriteSQLStmtWithSQLMode(ctx, createStr, sqlMode)
			}
			return createStr, stmt, err
		}
		if kCfg, found, parseErr := IsKafkaTableDef(ctx.GetContext(), tableDef); parseErr != nil {
			return "", nil, parseErr
		} else if found {
			createStr += formatKafkaTableOptionsForShowCreate(kCfg, sqlMode)
			var stmt tree.Statement
			if ctx != nil {
				stmt, err = getRewriteSQLStmtWithSQLMode(ctx, createStr, sqlMode)
			}
			return createStr, stmt, err
		}

		param := &tree.ExternParam{}
		if err = json.Unmarshal([]byte(tableDef.Createsql), param); err != nil {
			return "", nil, err
		}
		if err = ValidateExternalMCAPOptions(param.Ctx, param); err != nil {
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
		createStr += formatExternalTableOptionsForShowCreate(param, sqlMode)

		fields := ""
		if param.Tail != nil && param.Tail.Fields != nil {
			if param.Tail.Fields.Terminated != nil {
				if param.Tail.Fields.Terminated.Value == "" {
					fields += " TERMINATED BY \"\""
				} else {
					fields += fmt.Sprintf(" TERMINATED BY '%s'", formatStrInSingleQuotesForSQLMode(param.Tail.Fields.Terminated.Value, sqlMode))
				}
			}

			escape := func(value byte) string {
				if value == 0 {
					return ""
				}
				return formatStrInSingleQuotesForSQLMode(string([]byte{value}), sqlMode)
			}
			if param.Tail.Fields.EnclosedBy != nil {
				fields += " ENCLOSED BY '" + escape(param.Tail.Fields.EnclosedBy.Value) + "'"
			}
			if param.Tail.Fields.EscapedBy != nil {
				fields += " ESCAPED BY '" + escape(param.Tail.Fields.EscapedBy.Value) + "'"
			}
		}

		line := ""
		if param.Tail != nil && param.Tail.Lines != nil {
			if param.Tail.Lines.StartingBy != "" {
				line += fmt.Sprintf(" STARTING BY '%s'", formatStrInSingleQuotesForSQLMode(param.Tail.Lines.StartingBy, sqlMode))
			}
			if param.Tail.Lines.TerminatedBy != nil {
				line += fmt.Sprintf(" TERMINATED BY '%s'", formatLinesTerminatedBy(param.Tail.Lines.TerminatedBy.Value, sqlMode))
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
	// replayStr is the executable shape of the same statement: the display
	// string with the recorded index fragments rewritten at their recorded
	// construction offsets (for example the SHOW CREATE display
	// "SPATIAL KEY" becomes the parseable "KEY ... USING RTREE"). Splicing by
	// construction offsets cannot collide with identical text quoted
	// elsewhere in the statement (for example inside a column COMMENT), and
	// no text is searched or replaced inside arbitrary quoted input.
	// Internal replay owners must consume this spelling; SHOW CREATE and
	// persisted DUMP schema fingerprints keep the display string.
	replayStr := createStr
	if len(rewritePairs) > 0 {
		var replayBuf strings.Builder
		replayBuf.Grow(len(createStr))
		prev := 0
		for _, pair := range rewritePairs {
			if pair.start < prev || pair.start+pair.length > len(createStr) {
				continue
			}
			replayBuf.WriteString(createStr[prev:pair.start])
			replayBuf.WriteString(pair.rewrite)
			prev = pair.start + pair.length
		}
		replayBuf.WriteString(createStr[prev:])
		replayStr = replayBuf.String()
	}
	// replayOut, when non-nil, receives the replay form so this builder's
	// long-standing error exits stay unchanged.
	if replayOut != nil {
		*replayOut = replayStr
	}
	if ctx != nil {
		stmt, err = getRewriteSQLStmtWithSQLMode(ctx, replayStr, sqlMode)
	}
	return createStr, stmt, err
}

func appendTextCharsetForShowCreate(buf *bytes.Buffer, typ plan.Type, tableCharset uint32) {
	if types.T(typ.Id) == types.T_enum {
		typ.Charset = typ.EnumCollation
	} else if !isCharacterColumnType(typ) {
		return
	}

	switch typ.Charset {
	case uint32(types.CharsetLegacy):
		// A migrated table default can coexist with a text column whose old
		// catalog row still has no charset metadata. Preserve that column's
		// historical bytewise ordering even when it cannot inherit the table
		// display default.
		if tableCharset != uint32(types.CharsetUTF8MB4Bin) {
			buf.WriteString(" COLLATE utf8mb4_bin")
		}
	case uint32(types.CharsetUTF8MB4Bin):
		buf.WriteString(" COLLATE utf8mb4_bin")
	case uint32(types.CharsetUTF8MB3UnicodeCI):
		buf.WriteString(" COLLATE utf8_unicode_ci")
	case uint32(types.CharsetUTF8MB4UnicodeCI):
		buf.WriteString(" COLLATE utf8mb4_unicode_ci")
	case uint32(types.CharsetBinary):
		// Packed binary values can deliberately use a VARCHAR container. COLLATE
		// binary is the lossless MO spelling for that representation; CHARACTER
		// SET binary would instead change the physical type to VARBINARY/BLOB.
		buf.WriteString(" COLLATE binary")
	case uint32(types.CharsetUTF8):
		if tableCharset != uint32(types.CharsetUTF8) {
			buf.WriteString(" COLLATE utf8mb4_general_ci")
		}
	}
}

// ExplicitColumnCollation renders a replayable column collation independent of
// the receiving table's default.
func ExplicitColumnCollation(typ plan.Type) string {
	var buf bytes.Buffer
	appendTextCharsetForShowCreate(&buf, typ, uint32(types.CharsetLegacy))
	return buf.String()
}

func effectiveTableCharsetForShowCreate(tableDef *plan.TableDef) uint32 {
	if tableDef.DefaultCharset != uint32(types.CharsetLegacy) {
		return tableDef.DefaultCharset
	}
	hasTextColumn := false
	for _, col := range tableDef.Cols {
		if isCharacterColumnType(col.Typ) {
			hasTextColumn = true
			if col.Typ.Charset == uint32(types.CharsetLegacy) {
				// Legacy text was ordered bytewise before charset metadata became
				// meaningful. There is no SQL spelling for CharsetLegacy, so use
				// utf8mb4_bin as its replay-safe, nonbinary text identity. Using
				// COLLATE binary here would incorrectly advertise VARCHAR as binary
				// protocol data.
				return uint32(types.CharsetUTF8MB4Bin)
			}
		}
	}
	if !hasTextColumn {
		return tableDef.DefaultCharset
	}
	// Program-authored system definitions predate the table-default field but
	// now carry explicit UTF-8 on every text column. Treat UTF-8 as their display
	// default so SHOW CREATE stays concise. A genuinely legacy column above uses
	// the bytewise display default, causing explicit general_ci peers to be shown.
	return uint32(types.CharsetUTF8)
}

func tableCharsetForShowCreate(ctx CompilerContext, charset uint32) string {
	switch charset {
	case uint32(types.CharsetUTF8):
		// collation_server is runtime-configurable. Spell general_ci whenever it
		// differs from the effective runtime default. Callers such as CDC and
		// table dump have no compiler context, so they must also spell it: an
		// unknown target default is not safe to inherit during DDL replay.
		if ctx == nil {
			return " COLLATE=utf8mb4_general_ci"
		}
		serverCharset, err := tableDefaultCharset(ctx, nil)
		if err == nil && serverCharset == uint32(types.CharsetUTF8) {
			return ""
		}
		return " COLLATE=utf8mb4_general_ci"
	case uint32(types.CharsetUTF8MB4Bin):
		return " COLLATE=utf8mb4_bin"
	case uint32(types.CharsetUTF8MB3UnicodeCI):
		return " COLLATE=utf8_unicode_ci"
	case uint32(types.CharsetUTF8MB4UnicodeCI):
		return " COLLATE=utf8mb4_unicode_ci"
	case uint32(types.CharsetBinary):
		return " CHARACTER SET=binary"
	default:
		return ""
	}
}

// dumpHashIdent renders a persisted-schema-hash identifier. Historical archive
// fingerprints froze the apostrophe-doubled formatStr spelling of CHECK and
// INCLUDE identifiers into the SHA-256 input that DUMP manifests store and LOAD
// compares exactly, so that path must keep those bytes. SHOW CREATE and
// executable replay quote identifiers verbatim so authored names round-trip.
func dumpHashIdent(name string, historicalDumpIdent bool) string {
	if historicalDumpIdent {
		return fmt.Sprintf("`%s`", formatStr(name))
	}
	return sqlquote.Ident(name)
}

func indexIncludeColumnsToString(includedColumns []string, colNameToOriginName map[string]string, historicalDumpIdent bool) string {
	if len(includedColumns) == 0 {
		return ""
	}

	names := make([]string, 0, len(includedColumns))
	for _, colName := range includedColumns {
		resolvedName := catalog.ResolveAlias(colName)
		if originName := colNameToOriginName[resolvedName]; originName != "" {
			resolvedName = originName
		}
		// INCLUDE columns are identifiers. Backtick quoting must not also
		// apply string-literal apostrophe doubling, or replay would decode
		// `pay'load` as a different column name; only the persisted DUMP
		// schema-hash input keeps the historical doubled spelling.
		names = append(names, dumpHashIdent(resolvedName, historicalDumpIdent))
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

func constructCheckDefs(tableDef *plan.TableDef, historicalDumpIdent bool) []string {
	if tableDef == nil || tableDef.TableType == catalog.SystemExternalRel {
		return nil
	}
	if len(tableDef.Checks) == 0 {
		return extractTopLevelCheckDefs(tableDef)
	}

	checks := make([]string, 0, len(tableDef.Checks))
	for _, check := range tableDef.Checks {
		if check == nil || check.OriginSql == "" {
			continue
		}
		if check.Name == "" {
			checks = append(checks, "CHECK ("+check.OriginSql+")")
			continue
		}
		// CHECK names are identifiers. Backtick quoting must not also apply
		// string-literal apostrophe doubling, or COPY replay would persist the
		// constraint under a doubled name and the authored name would stop
		// matching DROP CONSTRAINT; only the persisted DUMP schema-hash input
		// keeps the historical doubled spelling.
		checks = append(
			checks,
			fmt.Sprintf(
				"CONSTRAINT %s CHECK (%s)",
				dumpHashIdent(check.Name, historicalDumpIdent),
				check.OriginSql,
			),
		)
	}
	if len(checks) == 0 {
		return extractTopLevelCheckDefs(tableDef)
	}
	return checks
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

// FormatColType Get the formatted description of the column type.
func FormatColType(colType plan.Type) string {
	return formatColTypeForSQLMode(colType, "")
}

func formatColTypeForSQLMode(colType plan.Type, sqlMode string) string {
	if arrayType := arrayPlanTypeString(&colType); arrayType != "" {
		return strings.ToUpper(arrayType[:len("array")]) + arrayType[len("array"):]
	}
	if types.T(colType.Id) == types.T_enum || isSetPlanType(&colType) {
		name := "ENUM"
		if isSetPlanType(&colType) {
			name = "SET"
		}
		var elements []string
		if isSetPlanType(&colType) {
			elements = types.DecodeSetValues(colType.Enumvalues)
		} else {
			members, err := types.DecodeEnumMembers(colType.Enumvalues, colType.GetEnumEncoding())
			if err != nil {
				return "invalid ENUM"
			}
			elements = members
		}
		for i := range elements {
			elements[i] = formatStrLitForSQLMode(elements[i], sqlMode)
		}
		return name + "(" + strings.Join(elements, ",") + ")"
	}
	if types.T(colType.Id) == types.T_geometry || types.T(colType.Id) == types.T_geometry32 {
		name := types.T(colType.Id).String()
		if subtype := geometrySubtypeName(&colType); subtype != "" {
			name = subtype
			if types.T(colType.Id) == types.T_geometry32 {
				name += "32"
			}
		}
		if srid, ok := geometrySRIDValue(&colType); ok {
			name = fmt.Sprintf("%s SRID %d", name, srid)
		}
		return name
	}
	typ := types.T(colType.Id).ToType()
	typ.Width, typ.Scale = colType.Width, colType.Scale
	if formatted, ok := types.FormatSQLColumnTypeWithAttributes(typ, colType.NumericAttributes); ok {
		return formatted
	}
	switch typ.Oid {
	case types.T_array_float32, types.T_array_float64, types.T_array_bf16, types.T_array_float16, types.T_array_int8, types.T_array_uint8,
		types.T_array_float8, types.T_array_float4:
		return fmt.Sprintf("%s(%d)", typ.String(), typ.Width)
	}
	return typ.String()
}

// formatStrInSingleQuotes returns the contents of a default-mode SQL string
// literal. Use formatStrInSingleQuotesForSQLMode when the generated DDL will be
// reparsed under a specific session SQL mode.
func formatStrInSingleQuotes(s string) string {
	return formatStrInSingleQuotesForSQLMode(s, "")
}

// formatStrInSingleQuotesForSQLMode returns the contents of a string literal
// that reparses to s under sqlMode. In NO_BACKSLASH_ESCAPES, backslashes must
// remain single because they are data, while quote doubling remains valid.
func formatStrInSingleQuotesForSQLMode(s, sqlMode string) string {
	literal := formatStrLitForSQLMode(s, sqlMode)
	return literal[1 : len(literal)-1]
}

// formatLinesTerminatedBy renders a LINES TERMINATED BY value for SHOW CREATE
// using the same SQL-mode contract as the surrounding generated DDL. In the
// default mode, LF and CRLF are emitted as \n and \r\n source escapes; under
// NO_BACKSLASH_ESCAPES their raw bytes are emitted instead.
func formatLinesTerminatedBy(value, sqlMode string) string {
	return formatStrInSingleQuotesForSQLMode(value, sqlMode)
}

func formatExternalTableOptionsForShowCreate(param *tree.ExternParam, sqlMode string) string {
	if param.ScanType == tree.S3 {
		return formatS3ExternalOptionsForShowCreate(param, sqlMode)
	}
	return formatInfileExternalOptionsForShowCreate(param, sqlMode)
}

func formatIcebergTableOptionsForShowCreate(env sqliceberg.CreateSQLEnvelope, sqlMode string) string {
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
		builder.WriteString("\" = '")
		builder.WriteString(formatStrInSingleQuotesForSQLMode(option.value, sqlMode))
		builder.WriteString("'")
	}
	builder.WriteString(")")
	return builder.String()
}

func formatMongoDBTableOptionsForShowCreate(env sqlmongodb.CreateSQLEnvelope, sqlMode string) string {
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
		builder.WriteString("\" = '")
		builder.WriteString(formatStrInSingleQuotesForSQLMode(option.value, sqlMode))
		builder.WriteString("'")
	}
	builder.WriteString(")")
	return builder.String()
}

func formatDataStreamTableOptionsForShowCreate(cfg sqldatastream.Config, sqlMode string) string {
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
		builder.WriteString("\" = '")
		builder.WriteString(formatStrInSingleQuotesForSQLMode(option.value, sqlMode))
		builder.WriteString("'")
	}
	builder.WriteString(")")
	return builder.String()
}

// formatKafkaTableOptionsForShowCreate renders the ENGINE = KAFKA clause of
// SHOW CREATE TABLE. No option carries a credential in v1, so everything is
// emitted verbatim and the output round-trips through CREATE.
func formatKafkaTableOptionsForShowCreate(cfg sqlkafka.Config, sqlMode string) string {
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
		builder.WriteString("\" = '")
		builder.WriteString(formatStrInSingleQuotesForSQLMode(option.value, sqlMode))
		builder.WriteString("'")
	}
	builder.WriteString(")")
	return builder.String()
}

func formatForeignTableOptionsForShowCreate(cfg foreignext.Config, sqlMode string) string {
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
			builder.WriteString("\" = '")
			builder.WriteString(formatStrInSingleQuotesForSQLMode(option.value, sqlMode))
			builder.WriteString("'")
		}
		builder.WriteString(")")
	}
	return builder.String()
}

// showCreateCredentialServiceArgKeys is the key=value service-argument
// vocabulary that carries credentials, mirroring the parsing dispatch of
// fileservice (parseFileServiceArguments → ObjectStorageArguments.SetFromString).
// Key comparison is case-insensitive there, so it is here. Identity handles
// (role-arn, external-id, ram-role, role-session-name) stay visible, matching
// the explicit-S3 renderer in this file which shows role_arn/external_id.
var showCreateCredentialServiceArgKeys = map[string]struct{}{
	"key":        {},
	"key-id":     {},
	"secret":     {},
	"key-secret": {},
	"secret-id":  {},
	// credential tokens are not distinguishable from user data except by
	// these names, so every token alias is a credential-bearing argument
	"bearer-token":      {},
	"security-token":    {},
	"token":             {},
	"session-token":     {},
	"kerberos-password": {},
}

// redactMalformedServiceClaim implements fail-closed handling for sections
// that claim a known credential-bearing fileservice service but do not
// survive the production service CSV grammar (unbalanced quote, embedded
// newline record). Claim detection compares only the token before the FIRST
// comma with all surrounding quote chars de-quoted, so an ordinary local
// path can never trigger it: a path whose prefix is exactly `s3,`/
// `s3-opts,`/... before the final colon sits inside the service grammar's
// claim zone the production loader also treats as a service path. Unknown
// claims pass through as-is.
// s3-no-key is credential-free and left untouched.
func redactMalformedServiceClaim(section, file, fp string) string {
	claim, _, ok := strings.Cut(section, ",")
	if !ok {
		return fp
	}
	// Reviewer witness: the service field itself may be a fully quoted
	// CSV token ("s3-opts",key=K,"secret=S:file) or carry escaped/bare
	// quote chars; dequote all surrounding quote chars so the exact
	// service-name equality below still claims them, while ordinary local
	// paths (including quoted ones that do not dequote to a service name)
	// are never rewritten.
	claim = strings.Trim(claim, `"`)
	switch strings.ToLower(claim) {
	case "s3", "minio", "s3-opts", "opts", "options", "hdfs":
		if file == "" {
			return claim + ",<redacted>"
		}
		return fileservice.JoinPath(claim+",<redacted>", file)
	}
	return fp
}

// maskServiceArgumentCredentialsForShowCreate redacts credential-bearing
// service arguments from a saved INFILE FILEPATH before SHOW CREATE renders
// it. The saved path may use fileservice's service-qualified forms:
//
//	SERVICE,args...:file          (get.go: parseFileServiceArguments)
//	s3,endpoint,region,bucket,key,secret,prefix[,name]:file
//	s3-opts|opts|options|hdfs,key=value,...:file
//
// SHOW CREATE output feeds mo-dump and snapshot/PITR replay (#31261), so
// embedded credentials must not ship; a restored table then carries a
// non-secret path and the owner re-supplies credentials, mirroring the
// redacted foreignext 'config' convention. Only recognized credential-bearing
// services are rewritten; ordinary local paths and unknown services are
// returned byte-for-byte unchanged (SHOW CREATE rendering is never the place
// that validates or fails a stored path). Sections that claim a known
// service while failing the production grammar are fail-closed redacted
// (redactMalformedServiceClaim for CSV errors, the credential-zone
// positional mask, the colonless claim path, and the encode-failure
// fallback): CREATE admission (InitInfileParam) validates only option keys
// and never parses the path grammar, so malformed-but-credential-bearing
// forms can be stored and would otherwise be rendered raw. Splitting uses the same rules as parseService
// (plain comma split, CSV reader for quoted sections) and the service-name
// separator is the LAST colon, so files named a:b.csv round-trip.
func maskServiceArgumentCredentialsForShowCreate(fp string) string {
	const sep = ":"
	i := strings.LastIndex(fp, sep)
	if i <= 0 {
		// Under the production grammar (fileservice.ParsePath) a string
		// without a usable service separator is an ordinary local path and is
		// preserved byte-for-byte — except a colonless credential-claimed
		// service form (s3-opts,key=K,secret=S), which fail-closed redacts.
		return redactMalformedServiceClaim(fp, "", fp)
	}
	section := fp[:i]
	file := fp[i+1:]

	var fields []string
	record := strings.TrimSuffix(section, "\n")
	if record == "" {
		return fp
	}
	if !strings.ContainsAny(record, "\"\r\n") {
		fields = strings.Split(record, ",")
	} else {
		r := csv.NewReader(strings.NewReader(section))
		records, err := r.ReadAll()
		if err != nil || len(records) != 1 {
			// Fail closed: CREATE admission (InitInfileParam) validates only
			// option keys, never the path grammar, so a malformed but
			// credential-bearing service section can be stored while reads
			// fail only later at stat/list time. A claim-looking section is
			// redacted rather than rendered raw.
			return redactMalformedServiceClaim(section, file, fp)
		}
		fields = records[0]
	}
	if len(fields) == 0 {
		return fp
	}

	changed := false
	switch strings.ToLower(fields[0]) {
	case "s3-opts", "opts", "options", "hdfs":
		for j := 1; j < len(fields); j++ {
			key, _, ok := strings.Cut(fields[j], "=")
			if !ok {
				continue
			}
			if _, cred := showCreateCredentialServiceArgKeys[strings.ToLower(key)]; cred {
				fields[j] = key + "=<redacted>"
				changed = true
			}
		}
	case "s3", "minio":
		// Production grammar (fileservice/get.go parseFileServiceArguments):
		// argv = [endpoint region bucket key secret [prefix [name]]]; key sits
		// at index 4 and secret at index 5. Mask each positional credential
		// independently whenever it exists so a short-but-credential-bearing
		// form (len==5 leaks argv[0..4], key included) is redacted, while
		// canonical non-credential positions (prefix at 6, name at 7) and
		// credential-free short forms (s3,ep:) stay byte-for-byte.
		if len(fields) > 4 {
			fields[4] = "<redacted>"
			changed = true
		}
		if len(fields) > 5 {
			fields[5] = "<redacted>"
		}
	default:
		return fp
	}
	if !changed {
		return fp
	}
	// Re-encode through the production service CSV encoder so fields carrying
	// commas/quotes keep their exact value boundaries after redaction; every
	// non-credential token must round-trip byte-faithfully for a replayed DDL.
	// The encoder appends a line terminator the path parser tolerates but
	// which has no place inside a rendered SQL string literal.
	encoded, err := fileservice.EncodeServiceCSV(fields)
	if err != nil {
		// Presently unreachable (csv.Writer on strings.Builder cannot fail on
		// decoded fields), but an encoding failure must never surface the
		// credentials that were found: fail closed.
		return fileservice.JoinPath(fields[0]+",<redacted>", file)
	}
	svcOut := strings.TrimSuffix(encoded, "\n")
	svcOut = strings.TrimSuffix(svcOut, "\r")
	return fileservice.JoinPath(svcOut, file)
}

func formatInfileExternalOptionsForShowCreate(param *tree.ExternParam, sqlMode string) string {
	// External tables must be recreatable from their own DDL: SHOW CREATE
	// output feeds mo-dump restores and snapshot/PITR replay, so the read
	// FILEPATH is preserved rather than masked (#24372 covered the
	// Hive-partitioned scope, #31261 the ordinary infile scope), and empty
	// optional keys are omitted because the read-side option validator rejects
	// them (e.g. 'JSONDATA'=''). Credential-bearing S3 sources keep their
	// masking in formatS3ExternalOptionsForShowCreate; a plain server-local
	// path is not a secret, and masking it builds an unreadable table. An
	// INFILE FILEPATH carrying object-storage service arguments
	// (s3-opts,endpoint=...,key=...,secret=...:file) is different: #31261
	// requires dumps to be secret-free, so credentials embedded in the path
	// itself are redacted here (maskServiceArgumentCredentialsForShowCreate);
	// the replayed DDL then keeps a non-secret path and the owner re-supplies
	// credentials, mirroring the redacted foreignext 'config' convention.
	parts := make([]string, 0, 7)
	parts = append(parts,
		formatStrLitForSQLMode("FILEPATH", sqlMode)+"="+formatStrLitForSQLMode(maskServiceArgumentCredentialsForShowCreate(param.Filepath), sqlMode))
	appendInfileOptionForShowCreate(&parts, "COMPRESSION", param.CompressType, sqlMode)
	appendInfileOptionForShowCreate(&parts, "FORMAT", param.Format, sqlMode)
	appendInfileOptionForShowCreate(&parts, "TOPIC", GetMCAPTopic(param), sqlMode)
	appendInfileOptionForShowCreate(&parts, "JSONDATA", param.JsonData, sqlMode)
	if pattern, writable := GetWriteFilePattern(param); writable {
		// A writable external table must retain its write pattern or the
		// recreated table silently degrades to read-only.
		appendInfileOptionForShowCreate(&parts, "WRITE_FILE_PATTERN", pattern, sqlMode)
	}
	// The CSV reader skips lines whose raw prefix matches COMMENT (the writer
	// encloses colliding first fields), so the marker affects readback and
	// must round-trip; omitted when unset.
	appendInfileOptionForShowCreate(&parts, "COMMENT", GetCSVComment(param), sqlMode)
	appendInfileOptionForShowCreate(&parts, "JSON_BINARY", param.JsonBinary, sqlMode)
	appendHivePartitionOptionsForShowCreate(&parts, param, true, sqlMode)
	return " INFILE{" + strings.Join(parts, ",") + "}"
}

// appendInfileOptionForShowCreate appends 'KEY'='value' when the value is
// non-empty (the read-side option validators reject empty values for keys
// like jsondata, so omitted is the recreatable form of "unset").
func appendInfileOptionForShowCreate(parts *[]string, key, value, sqlMode string) {
	if value == "" {
		return
	}
	*parts = append(*parts, formatStrLitForSQLMode(key, sqlMode)+"="+formatStrLitForSQLMode(value, sqlMode))
}

func formatS3ExternalOptionsForShowCreate(param *tree.ExternParam, sqlMode string) string {
	parts := make([]string, 0, len(param.Option)/2+2)
	if param.S3Param != nil {
		appendExternalOptionForShowCreate(&parts, "endpoint", param.S3Param.Endpoint, false, sqlMode)
		appendExternalOptionForShowCreate(&parts, "region", param.S3Param.Region, false, sqlMode)
		if hasExternalOption(param, "access_key_id") {
			appendExternalOptionForShowCreate(&parts, "access_key_id", param.S3Param.APIKey, true, sqlMode)
		}
		if hasExternalOption(param, "secret_access_key") {
			appendExternalOptionForShowCreate(&parts, "secret_access_key", param.S3Param.APISecret, true, sqlMode)
		}
		appendExternalOptionForShowCreate(&parts, "bucket", param.S3Param.Bucket, false, sqlMode)
	}
	// A filepath string can be service-qualified with embedded credentials
	// (fileservice service-argument grammar); redact the same way the INFILE
	// branch does so SHOW CREATE/dump output never ships them.
	appendExternalOptionForShowCreate(&parts, "filepath", maskServiceArgumentCredentialsForShowCreate(param.Filepath), false, sqlMode)
	if param.S3Param != nil {
		appendExternalOptionForShowCreate(&parts, "provider", param.S3Param.Provider, false, sqlMode)
		appendExternalOptionForShowCreate(&parts, "role_arn", param.S3Param.RoleArn, false, sqlMode)
		appendExternalOptionForShowCreate(&parts, "external_id", param.S3Param.ExternalId, false, sqlMode)
	}
	appendExternalOptionForShowCreate(&parts, "compression", param.CompressType, false, sqlMode)
	appendExternalOptionForShowCreate(&parts, "format", param.Format, false, sqlMode)
	appendExternalOptionForShowCreate(&parts, "topic", GetMCAPTopic(param), false, sqlMode)
	appendExternalOptionForShowCreate(&parts, "jsondata", param.JsonData, false, sqlMode)
	appendExternalOptionForShowCreate(&parts, JSONBinaryOptionKey, param.JsonBinary, false, sqlMode)
	if pattern, ok := GetWriteFilePattern(param); ok {
		appendExternalOptionForShowCreate(&parts, ExternalWriteFilePatternKey, pattern, false, sqlMode)
	}
	// The CSV reader skips lines whose raw prefix matches COMMENT, so the marker
	// changes which rows are returned; round-trip it (omitted when unset).
	appendExternalOptionForShowCreate(&parts, CSVCommentKey, GetCSVComment(param), false, sqlMode)
	appendHivePartitionOptionsForShowCreate(&parts, param, false, sqlMode)
	return " URL s3option{" + strings.Join(parts, ",") + "}"
}

func appendHivePartitionOptionsForShowCreate(parts *[]string, param *tree.ExternParam, upperKey bool, sqlMode string) {
	if !param.HivePartitioning {
		return
	}
	hivePartitioningKey := "hive_partitioning"
	hivePartitionColsKey := "hive_partition_columns"
	if upperKey {
		hivePartitioningKey = "HIVE_PARTITIONING"
		hivePartitionColsKey = "HIVE_PARTITION_COLUMNS"
	}
	appendExternalOptionForShowCreate(parts, hivePartitioningKey, "true", false, sqlMode)
	appendExternalOptionForShowCreate(parts, hivePartitionColsKey, strings.Join(param.HivePartitionCols, ","), false, sqlMode)
}

func appendExternalOptionForShowCreate(parts *[]string, key, value string, mask bool, sqlMode string) {
	if value == "" && !mask {
		return
	}
	if mask {
		value = "******"
	}
	*parts = append(*parts, formatStrLitForSQLMode(key, sqlMode)+"="+formatStrLitForSQLMode(value, sqlMode))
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

// formatStrLit quotes s as a replayable MySQL string literal.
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

// formatStrLitForSQLMode quotes s for a generated SQL statement that will be
// reparsed under sqlMode. The two MySQL string-literal modes have different
// meanings for backslashes, so quote doubling alone is sufficient only when
// NO_BACKSLASH_ESCAPES is active.
func formatStrLitForSQLMode(s, sqlMode string) string {
	if mysql.ParseSQLModeFlags(sqlMode).Has(mysql.SQLModeNoBackslashEscapes) {
		return "'" + strings.ReplaceAll(s, "'", "''") + "'"
	}
	return formatStrLit(s)
}

// formatStoredComment returns the body of a quoted COMMENT literal for a
// column or table comment. The parser stores these comments with single
// quotes already doubled (util.DealCommentString) but backslashes raw, so
// only backslashes still need escaping for the default SQL mode.
func formatStoredComment(comment, sqlMode string) string {
	if mysql.ParseSQLModeFlags(sqlMode).Has(mysql.SQLModeNoBackslashEscapes) {
		return comment
	}
	return strings.ReplaceAll(comment, `\`, `\\`)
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

// Historical archive hashes include this exact policy, including the outer
// whitespace of nonliteral expressions. Do not use it for replayable DDL.
func formatTableDumpHashDefault(origin string, expr *plan.Expr) string {
	trimmed := strings.TrimSpace(origin)
	if strings.HasPrefix(trimmed, "(") && strings.HasSuffix(trimmed, ")") {
		return trimmed
	}
	if expr != nil && expr.GetLit() == nil {
		return origin
	}
	return formatStr(origin)
}

func temporalDefaultSource(expr *plan.Expr) *plan.Expr {
	fn := expr.GetF()
	switch fn.GetFunc().GetObjName() {
	case "cast", "cast_strict":
		if len(fn.Args) == 2 && !fn.SyntaxExplicitCast {
			return fn.Args[0]
		}
	}
	return expr
}

// The legacy implicit TIMESTAMP builder stores CURRENT_TIMESTAMP() as the
// origin of both clauses, but binds the column scale as an argument. Recover
// that precision for executable CREATE SQL without changing catalog origins.
func formatImplicitTimestampPrecision(origin string, expr *plan.Expr, scale int32) string {
	if origin != "CURRENT_TIMESTAMP()" {
		return origin
	}
	fn := temporalDefaultSource(expr).GetF()
	if fn.GetFunc().GetObjName() == "current_timestamp" && len(fn.Args) == 1 {
		if boundScale, ok := temporalFunctionFSPFromPlanExpr(fn.Args[0]); ok && boundScale == scale {
			return fmt.Sprintf("CURRENT_TIMESTAMP(%d)", boundScale)
		}
	}
	return origin
}

func formatTemporalDefaultForReplay(origin string, expr *plan.Expr, typ plan.Type) (string, error) {
	if strings.HasPrefix(origin, "(") || !acceptsCurrentTimestampDefault(typ) {
		return formatLegacyClockDefault(origin, expr)
	}
	if fn := legacyNoArgCurrentTimestamp(temporalDefaultSource(expr)); fn != nil {
		sql := strings.ToUpper(fn.Func.ObjName) + "(6)"
		if typ.Scale != 6 {
			return "(" + sql + ")", nil
		}
		return sql, nil
	}
	if typ.Id == int32(types.T_timestamp) && typ.Scale > 0 {
		origin = formatImplicitTimestampPrecision(origin, expr, typ.Scale)
	}
	// Use the existing expression DEFAULT syntax so the function keeps its
	// stored precision and the normal assignment cast still owns rounding.
	if scale, ok := currentTimestampDefaultFSP(temporalDefaultSource(expr).GetF()); ok && scale != typ.Scale {
		return "(" + origin + ")", nil
	}
	return formatLegacyClockDefault(origin, expr)
}

// Rewrite only authored no-argument clock calls whose bound nodes prove the
// legacy precision. Keep explicit precision and the surrounding AST intact.
func formatLegacyClockDefault(origin string, expr *plan.Expr) (string, error) {
	var legacy, current int
	_ = plan.VisitExprTree(expr, func(node *plan.Expr) error {
		fn := node.GetF()
		if _, ok := currentTimestampDefaultFSP(fn); ok && len(fn.Args) == 0 {
			if legacyNoArgCurrentTimestamp(node) != nil {
				legacy++
			} else {
				current++
			}
		}
		return nil
	})
	if legacy == 0 {
		return origin, nil
	}
	ctx := context.Background()
	stmt, ast, _, err := parseTableDumpExpression(ctx, origin, "")
	if err != nil {
		return "", err
	}
	defer stmt.Free()
	rewrite := &legacyClockReplayVisitor{}
	if _, ok := ast.Accept(rewrite); !ok || current != 0 || rewrite.calls == 0 {
		return "", moerr.NewInvalidInput(ctx, "cannot verify nested legacy timestamp default for replay")
	}
	sql := tree.StringWithOpts(ast, dialect.MYSQL, tree.WithSingleQuoteString())
	if rewrite.calls != legacy {
		// NULLIF, IFNULL, simple CASE and BETWEEN can bind the same AST
		// operand more than once. Verify the rewritten AST at bound cardinality.
		binder := NewDefaultBinder(ctx, nil, nil, expr.Typ, nil)
		bound, err := binder.bindPersistedExpr(ast, 0, false)
		if err != nil {
			return "", err
		}
		if !slices.Equal(replayClockBindings(expr, true), replayClockBindings(bound, false)) {
			return "", moerr.NewInvalidInput(ctx, "cannot verify nested legacy timestamp default for replay")
		}
	}
	return sql, nil
}

type replayClockBinding struct {
	name  string
	scale int32
}

func replayClockBindings(expr *plan.Expr, restoreLegacy bool) (clocks []replayClockBinding) {
	_ = plan.VisitExprTree(expr, func(node *plan.Expr) error {
		fn := node.GetF()
		if scale, ok := currentTimestampDefaultFSP(fn); ok {
			if restoreLegacy && legacyNoArgCurrentTimestamp(node) != nil {
				scale = 6
			} else if len(fn.Args) == 0 {
				scale = -1 // Distinguish an unrewritten call from explicit FSP 0.
			}
			clocks = append(clocks, replayClockBinding{fn.Func.ObjName, scale})
		}
		return nil
	})
	return clocks
}

type legacyClockReplayVisitor struct {
	calls int
}

func (v *legacyClockReplayVisitor) Enter(expr tree.Expr) (tree.Expr, bool) {
	if fn, ok := expr.(*tree.FuncExpr); ok && len(fn.Exprs) == 0 {
		switch numericAstFunctionName(fn) {
		case "current_timestamp", "now", "localtime", "localtimestamp":
			v.calls++
			fn.Exprs = tree.Exprs{tree.NewNumVal(int64(6), "6", false, tree.P_int64)}
		}
	}
	return expr, false
}

func (*legacyClockReplayVisitor) Exit(expr tree.Expr) (tree.Expr, bool) {
	return expr, true
}

// Catalog origins use ordinary backslash escaping regardless of the reader's
// mode. Reformat the scalar AST without evaluating or rebinding its default.
func formatDefaultWithoutBackslashEscapes(origin string) (string, error) {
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
		clause.Where != nil || clause.GroupBy != nil || clause.Having != nil || len(clause.Windows) != 0 ||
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
	return tree.StringWithOpts(clause.Exprs[0].Expr, dialect.MYSQL,
		tree.WithSingleQuoteString(), tree.WithNoBackslashEscape(), tree.WithQuoteIdentifierIf(mysql.IdentifierNeedsQuoting)), nil
}

func getTimeStampByTsHint(ctx CompilerContext, AtTsExpr *tree.AtTimeStamp) (snapshot *plan.Snapshot, err error) {
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	return builder.ResolveTsHint(AtTsExpr)
}
