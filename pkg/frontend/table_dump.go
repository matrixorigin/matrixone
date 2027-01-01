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

package frontend

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"path"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/lockop"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"golang.org/x/sync/errgroup"
)

const (
	tableDumpFormatVersion            = 1
	tableDumpLegacyBoundFormatVersion = 2
	tableDumpBoundFormatVersion       = 3
	tableDumpManifestName             = "manifest.json"
	tableDumpReadyName                = "READY"
	tableDumpMaxManifest              = 64 << 20
	tableDumpMaxRelations             = 4_096
	tableDumpMaxObjects               = 250_000
	tableDumpMaxBlocks                = 1_000_000
	tableDumpMaxAutoIncr              = tableDumpMaxRelations * 16
	tableDumpMaxChecks                = 16_384
	// MySQL's column limit bounds the RuneX columns a table can declare.
	tableDumpMaxRuneColumns = 4_096

	// Keep LOAD object installation separate from real catalog table locks.
	// The high synthetic table ID follows the existing user-level-lock
	// namespace and serializes installs until the owning transaction ends.
	tableDumpObjectInstallLockTableID uint64 = (1 << 62) + 1
)

type tableDumpManifest struct {
	Version                 int                            `json:"version"`
	SourceDatabase          string                         `json:"source_database"`
	SourceTable             string                         `json:"source_table"`
	CreateSQL               string                         `json:"create_sql,omitempty"`
	SchemaHash              string                         `json:"schema_hash"`
	BoundExpressions        []byte                         `json:"bound_expressions,omitempty"`
	CheckOrdinals           sqlplan.TableDumpCheckOrdinals `json:"check_ordinals,omitempty"`
	ExpressionHash          string                         `json:"expression_hash,omitempty"`
	IndexVisibilityRecorded bool                           `json:"index_visibility_recorded,omitempty"`
	MetadataOnly            bool                           `json:"metadata_only"`
	Relations               []tableDumpRelation            `json:"relations"`

	// RuneColumns names the columns the source stores as RuneX, so LOAD can
	// recreate a table that mixes RuneX and legacy CHAR / VARCHAR columns
	// (one created with map_short_char_type off, then altered with it on).
	// Absent from archives written before RuneX and from tables without
	// RuneX columns.
	RuneColumns []string `json:"rune_columns,omitempty"`
}

type tableDumpRelation struct {
	Role               string              `json:"role"`
	IndexName          string              `json:"index_name,omitempty"`
	IndexAlgoTableType string              `json:"index_algo_table_type,omitempty"`
	SourceTable        string              `json:"source_table"`
	SchemaHash         string              `json:"schema_hash"`
	LogicalSchemaHash  string              `json:"logical_schema_hash,omitempty"`
	AutoIncrement      []tableDumpAutoIncr `json:"auto_increment,omitempty"`
	Objects            []tableDumpObject   `json:"objects"`
}

// HighWatermark is the last AUTO_INCREMENT value already used or reserved by
// the source relation. The next generated value starts after it.
type tableDumpAutoIncr struct {
	Column        string `json:"column"`
	HighWatermark uint64 `json:"high_watermark"`
}

type tableDumpObject struct {
	Name        string `json:"name"`
	Stats       []byte `json:"stats"`
	Tombstone   bool   `json:"tombstone"`
	Size        int64  `json:"size,omitempty"`
	SHA256      string `json:"sha256,omitempty"`
	FixturePath string `json:"fixture_path,omitempty"`
}

type tableDumpRelationRef struct {
	tableDumpRelation
	relation engine.Relation
}

var newImmutableTableMetaReader = disttae.NewImmutableTableMetaReader

func openLocalTableDump(path string) (fileservice.FileService, error) {
	path = strings.TrimPrefix(path, "file://")
	if strings.Contains(path, "://") || !filepath.IsAbs(path) {
		return nil, moerr.NewInvalidInputNoCtx("table dump path must be an absolute local path or file:// URL")
	}
	return fileservice.NewLocalETLFS("table-dump", filepath.Clean(path))
}

func openTableDumpFS(
	ctx context.Context,
	ses *Session,
	dumpPath string,
) (fileservice.FileService, func(), error) {
	if decoded, ok, err := tryDecodeStagePath(ses, dumpPath); err != nil {
		return nil, nil, err
	} else if ok {
		if err := process.AuthorizeSQLFileAccess(ses.proc, decoded); err != nil {
			return nil, nil, err
		}
		etlFS, root, err := fileservice.GetForETL(process.SQLFileAccessContext(ctx, ses.proc), nil, decoded)
		if err != nil {
			return nil, nil, err
		}
		return fileservice.SubPath(etlFS, root), func() { fileservice.CloseOwnedETL(ctx, decoded, etlFS) }, nil
	}
	// This branch always opens a local directory. Filename spelling must not
	// reclassify its provider through the generic ETL service-path parser.
	if err := process.AuthorizeSQLFileAccessPath(ses.proc, fileservice.Path{File: dumpPath}); err != nil {
		return nil, nil, err
	}
	fs, err := openLocalTableDump(dumpPath)
	if err != nil {
		return nil, nil, err
	}
	return fs, func() { fs.Close(ctx) }, nil
}

func resolveTableName(ses *Session, table *tree.TableName) (string, string, error) {
	if table == nil || table.Name() == "" {
		return "", "", moerr.NewInvalidInputNoCtx("table name is required")
	}
	dbName := string(table.Schema())
	if dbName == "" {
		dbName = ses.GetDatabaseName()
	}
	if dbName == "" {
		return "", "", moerr.NewNoDBNoCtx()
	}
	return dbName, string(table.Name()), nil
}

func getTableForDump(ctx context.Context, ses *Session, table *tree.TableName) (string, string, engine.Relation, error) {
	dbName, tableName, err := resolveTableName(ses, table)
	if err != nil {
		return "", "", nil, err
	}
	eng := ses.GetTxnHandler().GetStorage()
	txn := ses.GetTxnHandler().GetTxn()
	db, err := eng.Database(ctx, dbName, txn)
	if err != nil {
		return "", "", nil, err
	}
	rel, err := db.Relation(ctx, tableName, nil)
	if err != nil {
		return dbName, tableName, nil, err
	}
	def := rel.GetTableDef(ctx)
	if def == nil {
		return "", "", nil, moerr.NewInternalError(ctx, "table definition is unavailable for index relation admission")
	}
	if err := checkResolvedIndexRelation(&ExecCtx{reqCtx: ctx, ses: ses}, tableName, def.Name, def.TableType, def.FeatureFlag); err != nil {
		return "", "", nil, err
	}
	return dbName, tableName, rel, nil
}

func tableDumpRelationKey(role, indexName, indexAlgoTableType string) string {
	return role + "\x00" + indexName + "\x00" + indexAlgoTableType
}

func tableDumpRelationSchemaMatches(target, dump tableDumpRelation) bool {
	if dump.LogicalSchemaHash != "" {
		return target.LogicalSchemaHash == dump.LogicalSchemaHash
	}
	return target.SchemaHash == dump.SchemaHash
}

func tableDumpLegacyTinyTextResolver(
	ses *Session,
	defaultDB string,
	defaultDatabase engine.Database,
) sqlplan.LegacyTinyTextTableResolver {
	return func(
		ctx context.Context,
		sourceDB string,
		sourceTable string,
	) (*plan.TableDef, error) {
		if sourceDB == "" {
			sourceDB = defaultDB
		}
		database := defaultDatabase
		if database == nil || !strings.EqualFold(sourceDB, defaultDB) {
			var err error
			database, err = ses.GetTxnHandler().GetStorage().Database(
				ctx, sourceDB, ses.GetTxnHandler().GetTxn(),
			)
			if err != nil {
				return nil, err
			}
		}
		relation, err := database.Relation(ctx, sourceTable, nil)
		if err != nil {
			if moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
				return nil, nil
			}
			return nil, err
		}
		sourceDef := sqlplan.CloneTableDefForPlan(relation.GetTableDef(ctx), true)
		if sourceDef.DbName == "" {
			sourceDef.DbName = sourceDB
		}
		return sourceDef, nil
	}
}

func getTableDumpRelations(
	ctx context.Context,
	ses *Session,
	dbName string,
	master engine.Relation,
	def *plan.TableDef,
) ([]tableDumpRelationRef, error) {
	if def == nil {
		return nil, moerr.NewInternalErrorNoCtx("table definition is unavailable")
	}
	db, err := ses.GetTxnHandler().GetStorage().Database(ctx, dbName, ses.GetTxnHandler().GetTxn())
	if err != nil {
		return nil, err
	}
	resolve := tableDumpLegacyTinyTextResolver(ses, dbName, db)
	masterHash, err := tableSchemaHashWithResolver(ctx, def, resolve)
	if err != nil {
		return nil, err
	}
	refs := []tableDumpRelationRef{{
		tableDumpRelation: tableDumpRelation{
			Role: "main", SourceTable: master.GetTableName(), SchemaHash: masterHash,
			LogicalSchemaHash: masterHash,
		},
		relation: master,
	}}
	seen := map[string]struct{}{tableDumpRelationKey("main", "", ""): {}}
	for _, index := range def.Indexes {
		key := tableDumpRelationKey("index", index.IndexName, index.IndexAlgoTableType)
		if _, ok := seen[key]; ok {
			return nil, moerr.NewInternalErrorNoCtxf(
				"duplicate index relation mapping for %s/%s", index.IndexName, index.IndexAlgoTableType,
			)
		}
		indexRel, err := db.Relation(ctx, index.IndexTableName, nil)
		if err != nil {
			return nil, err
		}
		indexDef := indexRel.GetTableDef(ctx)
		indexHash, err := tableSchemaHashWithResolver(ctx, indexDef, resolve)
		if err != nil {
			return nil, err
		}
		indexLogicalHash, err := tableLogicalSchemaHashWithResolver(ctx, indexDef, resolve)
		if err != nil {
			return nil, err
		}
		seen[key] = struct{}{}
		refs = append(refs, tableDumpRelationRef{
			tableDumpRelation: tableDumpRelation{
				Role:               "index",
				IndexName:          index.IndexName,
				IndexAlgoTableType: index.IndexAlgoTableType,
				SourceTable:        index.IndexTableName,
				SchemaHash:         indexHash,
				LogicalSchemaHash:  indexLogicalHash,
			},
			relation: indexRel,
		})
	}
	return refs, nil
}

func tableSchemaHash(def *plan.TableDef) (string, error) {
	return tableSchemaHashWithResolver(context.Background(), def, nil)
}

func tableSchemaHashWithResolver(
	ctx context.Context,
	def *plan.TableDef,
	resolve sqlplan.LegacyTinyTextTableResolver,
) (string, error) {
	return tableSchemaHashWithOptions(ctx, def, resolve, tableDumpSchemaCurrent)
}

func tableLogicalSchemaHashWithResolver(
	ctx context.Context,
	def *plan.TableDef,
	resolve sqlplan.LegacyTinyTextTableResolver,
) (string, error) {
	return tableSchemaHashWithOptions(ctx, def, resolve, tableDumpSchemaLogicalIndex)
}

type tableDumpSchemaFormat uint8

const (
	tableDumpSchemaCurrent tableDumpSchemaFormat = iota
	tableDumpSchemaLogicalIndex
	tableDumpSchemaReleasedV1
)

func tableSchemaHashWithOptions(
	ctx context.Context,
	def *plan.TableDef,
	resolve sqlplan.LegacyTinyTextTableResolver,
	format tableDumpSchemaFormat,
) (string, error) {
	if def == nil {
		return "", moerr.NewInternalErrorNoCtx("table definition is unavailable")
	}
	// Catalogs written before TINYTEXT had a durable width marker retain the
	// subtype only in Createsql. Normalize a planner-owned clone before hashing
	// so DUMP and LOAD compare the same logical schema without mutating the
	// catalog definition shared by the engine cache. Keeping this at the common
	// hash boundary covers both main and index relations.
	def = sqlplan.CloneTableDefForPlan(def, true)
	if err := sqlplan.RecoverLegacyTinyText(ctx, def, resolve); err != nil {
		return "", moerr.NewInternalErrorNoCtxf("cannot normalize table schema: %v", err)
	}
	// LOAD can recreate internal index relations with equivalent columns but
	// different catalog-only defaults and CREATE SQL provenance. Normalize those
	// identities for the new index hash without changing the engine-owned catalog
	// definition. Keep the legacy hash above for old manifest compatibility.
	if format == tableDumpSchemaLogicalIndex {
		normalizeTableDumpIndexSchema(def)
		// Programmatically created index relations can have no Createsql, while
		// the same relations recreated from SHOW CREATE retain one. Use the
		// structural fallback for both forms so that the presence of catalog DDL
		// does not select two different hashing representations.
		def.Createsql = ""
	} else if tableDumpHasLegacyTextMetadata(def) {
		normalizeTableDumpLegacyTextMetadata(def)
	}
	hash, err := tableSchemaFingerprint(def, format)
	if err != nil {
		return "", err
	}
	return withRuneStorageFingerprint(hash, def), nil
}

// withRuneStorageFingerprint adds to a schema hash which columns are stored
// as RuneX. The fingerprints above see a RuneX column as the CHAR / VARCHAR
// it declares, but the dumped objects hold its stored type, so a restore must
// recreate exactly that storage. A table without RuneX columns keeps the hash
// it always had.
func withRuneStorageFingerprint(hash string, def *plan.TableDef) string {
	var b strings.Builder
	for _, col := range def.Cols {
		if types.T(col.Typ.Id).IsRune() {
			fmt.Fprintf(&b, "\x00%s:%d", col.Name, col.Typ.Id)
		}
	}
	if b.Len() == 0 {
		return hash
	}
	sum := sha256.Sum256([]byte(hash + "\x00rune-storage" + b.String()))
	return hex.EncodeToString(sum[:])
}

func tableSchemaFingerprint(def *plan.TableDef, format tableDumpSchemaFormat) (string, error) {
	// For ordinary tables, reconstruct the DDL from the expanded TableDef. This
	// makes CREATE TABLE ... LIKE ... compare equal to an equivalent explicit
	// CREATE TABLE statement stored by another cluster.
	if canReconstructTableSchema(def) {
		canonical, err := tableDumpCanonicalCreate(def, format)
		if err != nil {
			return "", moerr.NewInternalErrorNoCtxf("cannot reconstruct table schema: %v", err)
		}
		sum := sha256.Sum256([]byte(canonical))
		return hex.EncodeToString(sum[:]), nil
	}
	if format == tableDumpSchemaReleasedV1 {
		return "", moerr.NewInvalidInputNoCtx("cannot verify released v1 table dump schema")
	}
	// CREATE SQL is catalog-normalized and deliberately excludes physical table,
	// database, column and constraint IDs, which differ between clusters.
	if createSQL := strings.TrimSpace(def.Createsql); createSQL != "" {
		stmt, err := mysql.ParseOne(context.Background(), createSQL, 1)
		if err != nil {
			return "", moerr.NewInternalErrorNoCtxf("cannot normalize table schema: %v", err)
		}
		defer stmt.Free()
		create, ok := stmt.(*tree.CreateTable)
		if !ok {
			return "", moerr.NewInternalErrorNoCtx("catalog CREATE SQL is not a CREATE TABLE statement")
		}
		create.Table.ExplicitSchema = false
		create.Table.SchemaName = ""
		create.Table.ObjectName = "__table_dump_target__"
		normalized := tree.String(create, dialect.MYSQL)
		sum := sha256.Sum256([]byte(normalized))
		return hex.EncodeToString(sum[:]), nil
	}
	// Some old catalog entries do not retain CREATE SQL. Keep a fallback for
	// those entries while removing the top-level physical identity fields.
	clone := *def
	clone.TblId = 0
	clone.Name = ""
	clone.Createsql = ""
	clone.DbName = ""
	clone.DbId = 0
	clone.Name2ColIndex = nil
	clone.IsLocked = false
	clone.AutoIncrOffset = 0
	clone.AutoIncrEpoch = 0
	clone.LogicalId = 0
	clone.OriginalName = ""
	data, err := clone.Marshal()
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func tableDumpCanonicalCreate(def *plan.TableDef, format tableDumpSchemaFormat) (string, error) {
	clone := *def
	clone.Name = "__table_dump_target__"
	clone.DbName = ""
	clone.Createsql = ""
	// Keep the historical comment and default bytes in persisted fingerprints.
	if format == tableDumpSchemaReleasedV1 {
		return sqlplan.ConstructCreateTableSQLForReleasedV1DumpHash(&clone)
	}
	return sqlplan.ConstructCreateTableSQLForSchemaHash(&clone)
}

// Internal index relations cannot be altered directly, so their table-level
// default charset does not affect stored objects. It is also not stable: an
// index created with an implicit legacy default and the same index recreated
// from SHOW CREATE can have identical column charsets but a different default.
// Normalize that non-storage metadata while retaining each column's effective
// charset, including binary containers used for packed index keys.
func normalizeTableDumpIndexSchema(def *plan.TableDef) {
	def.DefaultCharset = uint32(types.CharsetLegacy)
	for i, col := range def.Cols {
		if col == nil {
			continue
		}
		if isTableDumpTextType(col.Typ) && col.Typ.Charset == uint32(types.CharsetLegacy) {
			cloned := *col
			cloned.Typ.Charset = uint32(types.CharsetUTF8MB4Bin)
			def.Cols[i] = &cloned
		}
	}
}

func canReconstructTableSchema(def *plan.TableDef) bool {
	if def == nil || def.TableType == catalog.SystemClusterRel ||
		def.TableType == catalog.SystemExternalRel || def.Partition != nil ||
		len(def.Fkeys) != 0 || def.ViewSql != nil || def.TblFunc != nil {
		return false
	}
	for _, col := range def.Cols {
		if col == nil || col.Default == nil {
			return false
		}
	}
	return true
}

func tableDumpManifestCreateSQL(
	ctx context.Context,
	def *plan.TableDef,
	resolve sqlplan.LegacyTinyTextTableResolver,
) (string, sqlplan.TableDumpCheckOrdinals, error) {
	if def == nil {
		return "", nil, moerr.NewInternalErrorNoCtx("table definition is unavailable")
	}
	if !canReconstructTableSchema(def) {
		return def.Createsql, nil, nil
	}
	clone := sqlplan.CloneTableDefForPlan(def, true)
	if err := sqlplan.RecoverLegacyTinyText(ctx, clone, resolve); err != nil {
		return "", nil, moerr.NewInternalErrorNoCtxf("cannot normalize table schema: %v", err)
	}
	if tableDumpHasLegacyTextMetadata(def) {
		// CharsetLegacy was persisted before the charset field had semantics, but
		// its text ordering was bytewise. A bare historical CREATE statement is
		// no longer replay-safe now that newly authored text defaults to
		// general_ci. Use the same public compatibility identity as SHOW CREATE
		// and CREATE LIKE so dump/load preserves both the table default and any
		// partially migrated column overrides.
		normalizeTableDumpLegacyTextMetadata(clone)
	}
	ordinals := preserveTableDumpAnonymousChecks(ctx, clone)
	clone.Createsql = ""
	canonical, err := sqlplan.ConstructCreateTableSQLForDump(clone)
	if err != nil {
		return "", nil, moerr.NewInternalErrorNoCtxf("cannot reconstruct table schema: %v", err)
	}
	return canonical, ordinals, nil
}

func preserveTableDumpAnonymousChecks(ctx context.Context, def *plan.TableDef) sqlplan.TableDumpCheckOrdinals {
	var ordinals sqlplan.TableDumpCheckOrdinals
	if len(def.Checks) == 0 {
		return nil
	}
	def.Checks = slices.Clone(sqlplan.RecoverGeneratedCheckOrdinals(ctx, def).Checks)
	for i, check := range def.Checks {
		ordinal := check.GetGeneratedNameOrdinal()
		if ordinal == 0 {
			continue
		}
		releasedName := strings.HasPrefix(check.Name, "__mo_chk_") && check.Name == sqlplan.LegacyGeneratedCheckName(ordinal)
		if releasedName || ordinal != uint32(i+1) {
			if ordinals == nil {
				ordinals = make(sqlplan.TableDumpCheckOrdinals, len(def.Checks))
			}
			ordinals[i] = ordinal
		}
		// Keep the released spelling in the archive so the reader can verify
		// the source fingerprint, including mixed old and new generated names.
		if !releasedName {
			copy := *check
			copy.Name = ""
			def.Checks[i] = &copy
		}
	}
	return ordinals
}

func tableDumpHasLegacyTextMetadata(def *plan.TableDef) bool {
	hasText := false
	for _, col := range def.Cols {
		if col == nil {
			continue
		}
		if isTableDumpTextType(col.Typ) {
			hasText = true
			if col.Typ.Charset == uint32(types.CharsetLegacy) {
				return true
			}
		}
	}
	return hasText && def.DefaultCharset == uint32(types.CharsetLegacy)
}

func normalizeTableDumpLegacyTextMetadata(def *plan.TableDef) {
	if def.DefaultCharset == uint32(types.CharsetLegacy) {
		def.DefaultCharset = uint32(types.CharsetUTF8MB4Bin)
	}
	for i, col := range def.Cols {
		if col == nil {
			continue
		}
		if isTableDumpTextType(col.Typ) && col.Typ.Charset == uint32(types.CharsetLegacy) {
			cloned := *col
			cloned.Typ.Charset = uint32(types.CharsetUTF8MB4Bin)
			def.Cols[i] = &cloned
		}
	}
}

func validateTableDumpSchema(def *plan.TableDef) error {
	if def == nil {
		return moerr.NewInternalErrorNoCtx("table definition is unavailable")
	}
	if def.IsTemporary {
		return moerr.NewNotSupportedNoCtx("DUMP TABLE and LOAD TABLE with temporary tables")
	}
	if sqlplan.IsMaterializedViewTableDef(def) || sqlplan.IsMaterializedViewStateTableDef(def) {
		return moerr.NewNotSupportedNoCtx("DUMP TABLE and LOAD TABLE with materialized view target or state relations")
	}
	switch def.TableType {
	case catalog.SystemExternalRel, catalog.SystemSourceRel:
		return moerr.NewNotSupportedNoCtx("DUMP TABLE and LOAD TABLE with external or source tables")
	case catalog.SystemViewRel:
		return moerr.NewNotSupportedNoCtx("DUMP TABLE and LOAD TABLE with views")
	case catalog.SystemGraphRel:
		return moerr.NewNotSupportedNoCtx("DUMP TABLE and LOAD TABLE with property graphs")
	case catalog.SystemSequenceRel:
		return moerr.NewNotSupportedNoCtx("DUMP TABLE and LOAD TABLE with sequences")
	case catalog.SystemTransientRel:
		return moerr.NewNotSupportedNoCtx("DUMP TABLE and LOAD TABLE with transient relations")
	}
	if def.ViewSql != nil || def.TblFunc != nil {
		return moerr.NewNotSupportedNoCtx("DUMP TABLE and LOAD TABLE with non-object-backed relations")
	}
	if def.Partition != nil {
		return moerr.NewNotSupportedNoCtx("DUMP TABLE and LOAD TABLE with partitions")
	}
	if len(def.Fkeys) != 0 || len(def.RefChildTbls) != 0 {
		return moerr.NewNotSupportedNoCtx("DUMP TABLE and LOAD TABLE with foreign key constraints")
	}
	if features.IsSchemaEvolved(def.FeatureFlag) {
		return moerr.NewNotSupportedNoCtxf(
			"DUMP TABLE and LOAD TABLE with schema-evolved table %q; run ALTER TABLE %s ALGORITHM=COPY first",
			def.Name, quoteIdentifierForSQL(def.Name),
		)
	}
	return nil
}

func validateTableDumpRelations(ctx context.Context, refs []tableDumpRelationRef) error {
	for _, ref := range refs {
		if err := validateTableDumpSchema(ref.relation.GetTableDef(ctx)); err != nil {
			return err
		}
	}
	return nil
}

func collectTableDumpAutoIncrementState(
	ctx context.Context,
	ses *Session,
	dbName string,
	ref tableDumpRelationRef,
) ([]tableDumpAutoIncr, error) {
	def := ref.relation.GetTableDef(ctx)
	cols := incrservice.GetAutoColumnFromDef(def)
	if len(cols) == 0 {
		return nil, nil
	}

	bh := ses.GetShareTxnBackgroundExec(ctx, false)
	defer bh.Close()
	return collectTableDumpAutoIncrementStateWithExec(ctx, bh, dbName, ref, cols)
}

func collectTableDumpAutoIncrementStateWithExec(
	ctx context.Context,
	bh BackgroundExec,
	dbName string,
	ref tableDumpRelationRef,
	cols []incrservice.AutoColumn,
) ([]tableDumpAutoIncr, error) {
	offsets := make(map[int64]uint64, len(cols))
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, fmt.Sprintf(
		"select col_index, offset from mo_catalog.mo_increment_columns where table_id = %d",
		ref.relation.GetTableID(ctx),
	)); err != nil {
		return nil, err
	}
	results, err := getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}
	for _, result := range results {
		for row := uint64(0); row < result.GetRowCount(); row++ {
			index, err := result.GetInt64(ctx, row, 0)
			if err != nil {
				return nil, err
			}
			offset, err := result.GetUint64(ctx, row, 1)
			if err != nil {
				return nil, err
			}
			offsets[index] = offset
		}
	}

	state := make([]tableDumpAutoIncr, 0, len(cols))
	for _, col := range cols {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		offset, ok := offsets[int64(col.ColIndex)]
		if !ok {
			return nil, moerr.NewInternalErrorf(ctx, "missing AUTO_INCREMENT allocator for column %q at index %d", col.ColName, col.ColIndex)
		}
		column := sqlquote.Ident(col.ColName)
		table := sqlquote.QualifiedIdent(dbName, ref.SourceTable)
		bh.ClearExecResultSet()
		if err := bh.Exec(ctx, fmt.Sprintf(
			"select cast(coalesce(max(case when %s > 0 then %s else 0 end), 0) as unsigned) from %s",
			column, column, table,
		)); err != nil {
			return nil, err
		}
		results, err = getResultSet(ctx, bh)
		if err != nil {
			return nil, err
		}
		var maxValue uint64
		for _, result := range results {
			if result.GetRowCount() == 0 {
				continue
			}
			maxValue, err = result.GetUint64(ctx, 0, 0)
			if err != nil {
				return nil, err
			}
			break
		}
		state = append(state, tableDumpAutoIncr{
			Column:        col.ColName,
			HighWatermark: max(offset, maxValue),
		})
	}
	return state, nil
}

func hashTableDumpFile(ctx context.Context, fs fileservice.FileService, name string) (int64, string, error) {
	var reader io.ReadCloser
	if err := fs.Read(ctx, &fileservice.IOVector{
		FilePath: name,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: -1, ReadCloserForRead: &reader}},
		Policy:   fileservice.SkipAllCache,
	}); err != nil {
		return 0, "", err
	}
	defer reader.Close()

	hasher := sha256.New()
	n, err := io.Copy(hasher, reader)
	if err != nil {
		return 0, "", err
	}
	return n, hex.EncodeToString(hasher.Sum(nil)), nil
}

func copyTableDumpFile(
	ctx context.Context,
	srcFS, dstFS fileservice.FileService,
	src, dst string,
) (size int64, hash string, providerCopied bool, err error) {
	srcEntry, err := srcFS.StatFile(ctx, src)
	if err != nil {
		return 0, "", false, err
	}
	if copier, ok := dstFS.(fileservice.ObjectCopier); ok {
		copied, err := copier.CopyObject(ctx, srcFS, src, dst)
		if err != nil {
			return 0, "", false, err
		}
		if copied {
			dstEntry, err := dstFS.StatFile(ctx, dst)
			if err != nil {
				return 0, "", false, err
			}
			if dstEntry.Size != srcEntry.Size {
				return 0, "", false, moerr.NewInternalErrorNoCtxf(
					"server-side object copy size mismatch: source %d, destination %d",
					srcEntry.Size, dstEntry.Size,
				)
			}
			// LOAD TABLE is an administrator-only operation, and CopyObject is a
			// trusted provider-side primitive. Reading the entire destination back
			// through CN solely to recompute SHA-256 defeats server-side copy and
			// makes load time proportional to the fixture size. The provider result
			// plus the destination size is sufficient here.
			return srcEntry.Size, "", true, nil
		}
	}
	size, hash, err = streamTableDumpFile(ctx, srcFS, dstFS, src, dst)
	return size, hash, false, err
}

func streamTableDumpFile(ctx context.Context, srcFS, dstFS fileservice.FileService, src, dst string) (int64, string, error) {
	var reader io.ReadCloser
	if err := srcFS.Read(ctx, &fileservice.IOVector{
		FilePath: src,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: -1, ReadCloserForRead: &reader}},
		Policy:   fileservice.SkipAllCache,
	}); err != nil {
		return 0, "", err
	}
	defer reader.Close()

	hasher := sha256.New()
	counter := &countingWriter{}
	stream := io.TeeReader(reader, io.MultiWriter(hasher, counter))
	if err := dstFS.Write(ctx, fileservice.IOVector{
		FilePath: dst,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: -1, ReaderForWrite: stream}},
		Policy:   fileservice.SkipAllCache,
	}); err != nil {
		return 0, "", err
	}
	return counter.n, hex.EncodeToString(hasher.Sum(nil)), nil
}

func copyTableDumpObjects(
	ctx context.Context,
	sourceFS, dumpFS fileservice.FileService,
	objects []tableDumpObject,
) ([]string, error) {
	if len(objects) == 0 {
		return nil, nil
	}

	copies := make([]fileservice.ObjectCopy, len(objects))
	for i := range objects {
		copies[i] = fileservice.ObjectCopy{
			SourcePath:      objects[i].Name,
			DestinationPath: objects[i].FixturePath,
		}
	}
	results, batchErr := fileservice.CopyObjects(
		ctx, sourceFS, dumpFS, copies, fileservice.ObjectCopyOptions{},
	)
	if len(results) != len(objects) {
		return nil, moerr.NewInternalErrorNoCtxf(
			"object batch copier returned %d results for %d objects", len(results), len(objects),
		)
	}
	written := make([]string, 0, len(objects))
	for i := range objects {
		if !results[i].Copied {
			continue
		}
		written = append(written, objects[i].FixturePath)
	}
	var next atomic.Uint64
	group, statCtx := errgroup.WithContext(ctx)
	concurrency := min(fileservice.DefaultObjectCopyConcurrency, len(objects))
	for range concurrency {
		group.Go(func() error {
			for {
				if err := statCtx.Err(); err != nil {
					return err
				}
				i := int(next.Add(1) - 1)
				if i >= len(objects) {
					return nil
				}
				if !results[i].Copied {
					continue
				}
				srcEntry, err := sourceFS.StatFile(statCtx, objects[i].Name)
				if err != nil {
					return err
				}
				dstSize, hash, err := hashTableDumpFile(statCtx, dumpFS, objects[i].FixturePath)
				if err != nil {
					return err
				}
				if dstSize != srcEntry.Size {
					return moerr.NewInternalErrorNoCtxf(
						"server-side object copy size mismatch: source %d, destination %d",
						srcEntry.Size, dstSize,
					)
				}
				objects[i].Size = srcEntry.Size
				objects[i].SHA256 = hash
			}
		})
	}
	if err := group.Wait(); err != nil {
		return written, err
	}
	if batchErr != nil {
		return written, batchErr
	}
	for i := range objects {
		if results[i].Copied {
			continue
		}
		size, hash, err := streamTableDumpFile(
			ctx, sourceFS, dumpFS, objects[i].Name, objects[i].FixturePath,
		)
		if err != nil {
			return written, err
		}
		objects[i].Size = size
		objects[i].SHA256 = hash
		written = append(written, objects[i].FixturePath)
	}
	return written, nil
}

type countingWriter struct{ n int64 }

func (w *countingWriter) Write(p []byte) (int, error) {
	w.n += int64(len(p))
	return len(p), nil
}

func writeTableDumpJSON(ctx context.Context, fs fileservice.FileService, name string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	if len(data) > tableDumpMaxManifest {
		return moerr.NewInvalidInputNoCtxf(
			"table dump manifest exceeds %d bytes", tableDumpMaxManifest,
		)
	}
	return fileservice.WriteExclusive(ctx, fs, fileservice.IOVector{
		FilePath: name,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(data)), ReaderForWrite: bytes.NewReader(data)}},
	})
}

func readTableDumpManifest(ctx context.Context, fs fileservice.FileService, checksum string) (*tableDumpManifest, error) {
	entry, err := fs.StatFile(ctx, tableDumpManifestName)
	if err != nil {
		return nil, err
	}
	if entry.Size < 0 || entry.Size > tableDumpMaxManifest {
		return nil, moerr.NewInvalidInputNoCtxf(
			"table dump manifest size %d exceeds the %d-byte limit", entry.Size, tableDumpMaxManifest,
		)
	}
	vec := &fileservice.IOVector{FilePath: tableDumpManifestName, Entries: []fileservice.IOEntry{{Offset: 0, Size: entry.Size}}}
	if err = fs.Read(ctx, vec); err != nil {
		return nil, err
	}
	data := vec.Entries[0].Data
	if checksum != "" {
		sum := sha256.Sum256(data)
		if !strings.EqualFold(hex.EncodeToString(sum[:]), checksum) {
			return nil, moerr.NewInvalidInputNoCtx("table dump manifest checksum does not match")
		}
	}
	manifest, err := decodeTableDumpManifest(data)
	if err != nil {
		return nil, moerr.NewInvalidInputNoCtxf("invalid table dump manifest: %v", err)
	}
	if manifest.Version != tableDumpFormatVersion && manifest.Version != tableDumpLegacyBoundFormatVersion && manifest.Version != tableDumpBoundFormatVersion {
		return nil, moerr.NewInvalidInputNoCtxf("unsupported table dump format version %d", manifest.Version)
	}
	if (manifest.Version == tableDumpLegacyBoundFormatVersion || manifest.Version == tableDumpBoundFormatVersion) &&
		(len(manifest.BoundExpressions) == 0 || manifest.ExpressionHash == "") {
		return nil, moerr.NewInvalidInputNoCtx("table dump is missing bound expression metadata")
	}
	return manifest, nil
}

func decodeTableDumpManifest(data []byte) (*tableDumpManifest, error) {
	if err := rejectDuplicateTableDumpFields(data); err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	start, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	if start != json.Delim('{') {
		return nil, moerr.NewInvalidInputNoCtx("table dump manifest must be a JSON object")
	}

	manifest := new(tableDumpManifest)
	relationCount := 0
	objectCount := 0
	autoIncrCount := 0
	for decoder.More() {
		name, err := decodeTableDumpFieldName(decoder)
		if err != nil {
			return nil, err
		}
		switch name {
		case "version":
			err = decoder.Decode(&manifest.Version)
		case "source_database":
			err = decoder.Decode(&manifest.SourceDatabase)
		case "source_table":
			err = decoder.Decode(&manifest.SourceTable)
		case "create_sql":
			err = decoder.Decode(&manifest.CreateSQL)
		case "schema_hash":
			err = decoder.Decode(&manifest.SchemaHash)
		case "bound_expressions":
			err = decoder.Decode(&manifest.BoundExpressions)
		case "check_ordinals":
			var count int
			manifest.CheckOrdinals, err = decodeTableDumpArray[uint32](decoder, "check_ordinals", &count, tableDumpMaxChecks)
		case "expression_hash":
			err = decoder.Decode(&manifest.ExpressionHash)
		case "index_visibility_recorded":
			err = decoder.Decode(&manifest.IndexVisibilityRecorded)
		case "rune_columns":
			var count int
			manifest.RuneColumns, err = decodeTableDumpArray[string](decoder, "rune_columns", &count, tableDumpMaxRuneColumns)
		case "metadata_only":
			err = decoder.Decode(&manifest.MetadataOnly)
		case "relations":
			manifest.Relations, err = decodeTableDumpRelations(
				decoder, &relationCount, &objectCount, &autoIncrCount,
			)
		default:
			err = skipTableDumpJSONValue(decoder)
		}
		if err != nil {
			return nil, err
		}
	}
	if end, err := decoder.Token(); err != nil || end != json.Delim('}') {
		if err != nil {
			return nil, err
		}
		return nil, moerr.NewInvalidInputNoCtx("invalid table dump manifest object")
	}
	if _, err = decoder.Token(); err != io.EOF {
		if err == nil {
			return nil, moerr.NewInvalidInputNoCtx("table dump manifest contains trailing JSON data")
		}
		return nil, err
	}
	return manifest, nil
}

// encoding/json accepts duplicate object keys and silently keeps the last
// value. A dump is an untrusted restore instruction, so reject ambiguous
// metadata at every nesting level before interpreting it.
func rejectDuplicateTableDumpFields(data []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	type frame struct {
		object    bool
		fieldName bool
		seen      map[string]struct{}
	}
	var stack []frame
	for {
		token, err := decoder.Token()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if delimiter, ok := token.(json.Delim); ok && (delimiter == '}' || delimiter == ']') {
			if len(stack) == 0 {
				return moerr.NewInvalidInputNoCtx("invalid table dump JSON")
			}
			stack = stack[:len(stack)-1]
			continue
		}
		if len(stack) != 0 && stack[len(stack)-1].object && stack[len(stack)-1].fieldName {
			name, ok := token.(string)
			if !ok {
				return moerr.NewInvalidInputNoCtx("invalid table dump field name")
			}
			current := &stack[len(stack)-1]
			if _, exists := current.seen[name]; exists {
				return moerr.NewInvalidInputNoCtxf("duplicate table dump field %s", name)
			}
			current.seen[name] = struct{}{}
			current.fieldName = false
			continue
		}
		if len(stack) != 0 && stack[len(stack)-1].object {
			stack[len(stack)-1].fieldName = true
		}
		if delimiter, ok := token.(json.Delim); ok && (delimiter == '{' || delimiter == '[') {
			if len(stack) >= 64 {
				return moerr.NewInvalidInputNoCtx("table dump JSON nesting exceeds limit")
			}
			stack = append(stack, frame{object: delimiter == '{', fieldName: delimiter == '{', seen: make(map[string]struct{})})
		}
	}
}

func decodeTableDumpRelations(
	decoder *json.Decoder,
	relationCount, objectCount, autoIncrCount *int,
) ([]tableDumpRelation, error) {
	start, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	if start == nil {
		return nil, nil
	}
	if start != json.Delim('[') {
		return nil, moerr.NewInvalidInputNoCtx("table dump relations must be a JSON array")
	}
	relations := make([]tableDumpRelation, 0)
	for decoder.More() {
		if *relationCount >= tableDumpMaxRelations {
			return nil, moerr.NewInvalidInputNoCtxf(
				"table dump contains more than %d relations", tableDumpMaxRelations,
			)
		}
		(*relationCount)++
		relation, err := decodeTableDumpRelation(decoder, objectCount, autoIncrCount)
		if err != nil {
			return nil, err
		}
		relations = append(relations, relation)
	}
	if end, err := decoder.Token(); err != nil || end != json.Delim(']') {
		if err != nil {
			return nil, err
		}
		return nil, moerr.NewInvalidInputNoCtx("invalid table dump relations array")
	}
	return relations, nil
}

func decodeTableDumpRelation(
	decoder *json.Decoder,
	objectCount, autoIncrCount *int,
) (tableDumpRelation, error) {
	var relation tableDumpRelation
	start, err := decoder.Token()
	if err != nil {
		return relation, err
	}
	if start != json.Delim('{') {
		return relation, moerr.NewInvalidInputNoCtx("table dump relation must be a JSON object")
	}
	for decoder.More() {
		name, err := decodeTableDumpFieldName(decoder)
		if err != nil {
			return relation, err
		}
		switch name {
		case "role":
			err = decoder.Decode(&relation.Role)
		case "index_name":
			err = decoder.Decode(&relation.IndexName)
		case "index_algo_table_type":
			err = decoder.Decode(&relation.IndexAlgoTableType)
		case "source_table":
			err = decoder.Decode(&relation.SourceTable)
		case "schema_hash":
			err = decoder.Decode(&relation.SchemaHash)
		case "logical_schema_hash":
			err = decoder.Decode(&relation.LogicalSchemaHash)
		case "auto_increment":
			relation.AutoIncrement, err = decodeTableDumpArray[tableDumpAutoIncr](decoder, "auto_increment", autoIncrCount, tableDumpMaxAutoIncr)
		case "objects":
			relation.Objects, err = decodeTableDumpObjects(decoder, objectCount)
		default:
			err = skipTableDumpJSONValue(decoder)
		}
		if err != nil {
			return relation, err
		}
	}
	if end, err := decoder.Token(); err != nil || end != json.Delim('}') {
		if err != nil {
			return relation, err
		}
		return relation, moerr.NewInvalidInputNoCtx("invalid table dump relation object")
	}
	return relation, nil
}

func decodeTableDumpArray[T any](
	decoder *json.Decoder,
	field string, count *int, limit int,
) ([]T, error) {
	start, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	if start == nil {
		return nil, nil
	}
	if start != json.Delim('[') {
		return nil, moerr.NewInvalidInputNoCtxf("table dump %s must be a JSON array", field)
	}
	state := make([]T, 0)
	for decoder.More() {
		if *count >= limit {
			return nil, moerr.NewInvalidInputNoCtxf(
				"table dump contains more than %d %s entries", limit, field,
			)
		}
		(*count)++
		var item T
		if err = decoder.Decode(&item); err != nil {
			return nil, err
		}
		state = append(state, item)
	}
	if end, err := decoder.Token(); err != nil || end != json.Delim(']') {
		if err != nil {
			return nil, err
		}
		return nil, moerr.NewInvalidInputNoCtxf("invalid table dump %s array", field)
	}
	return state, nil
}

func decodeTableDumpObjects(decoder *json.Decoder, objectCount *int) ([]tableDumpObject, error) {
	start, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	if start == nil {
		return nil, nil
	}
	if start != json.Delim('[') {
		return nil, moerr.NewInvalidInputNoCtx("table dump objects must be a JSON array")
	}
	objects := make([]tableDumpObject, 0)
	for decoder.More() {
		if *objectCount >= tableDumpMaxObjects {
			return nil, moerr.NewInvalidInputNoCtxf(
				"table dump contains more than %d objects", tableDumpMaxObjects,
			)
		}
		(*objectCount)++
		var object tableDumpObject
		if err = decoder.Decode(&object); err != nil {
			return nil, err
		}
		objects = append(objects, object)
	}
	if end, err := decoder.Token(); err != nil || end != json.Delim(']') {
		if err != nil {
			return nil, err
		}
		return nil, moerr.NewInvalidInputNoCtx("invalid table dump objects array")
	}
	return objects, nil
}

func decodeTableDumpFieldName(decoder *json.Decoder) (string, error) {
	token, err := decoder.Token()
	if err != nil {
		return "", err
	}
	name, ok := token.(string)
	if !ok {
		return "", moerr.NewInvalidInputNoCtx("table dump object field name must be a string")
	}
	return name, nil
}

func skipTableDumpJSONValue(decoder *json.Decoder) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	delim, ok := token.(json.Delim)
	if !ok || (delim != '{' && delim != '[') {
		return nil
	}
	depth := 1
	for depth > 0 {
		token, err = decoder.Token()
		if err != nil {
			return err
		}
		if delim, ok = token.(json.Delim); ok {
			switch delim {
			case '{', '[':
				depth++
			case '}', ']':
				depth--
			}
		}
	}
	return nil
}

func dumpTableRelationObjects(
	ctx context.Context,
	ref tableDumpRelationRef,
	metadataOnly bool,
	sourceFS, dumpFS fileservice.FileService,
	mp *mpool.MPool,
) (tableDumpRelation, []string, error) {
	result := ref.tableDumpRelation
	reader, err := newImmutableTableMetaReader(ctx, ref.relation, tableDumpMaxObjects)
	if err != nil {
		return result, nil, err
	}
	defer reader.Close()
	dataBatch := colexec.AllocCNS3ResultBat(false, mp)
	defer dataBatch.Clean(mp)
	tombstoneBatch := colexec.AllocCNS3ResultBat(true, mp)
	defer tombstoneBatch.Clean(mp)
	if _, err = reader.Read(ctx, nil, nil, mp, dataBatch); err != nil {
		return result, nil, err
	}
	if _, err = reader.Read(ctx, nil, nil, mp, tombstoneBatch); err != nil {
		return result, nil, err
	}

	result.Objects = make([]tableDumpObject, 0, dataBatch.RowCount()+tombstoneBatch.RowCount())
	written := make([]string, 0, cap(result.Objects))
	appendObjects := func(bat *batch.Batch, statsIndex int, tombstone bool) error {
		statsVec := bat.Vecs[statsIndex]
		// A data metadata batch has one BlockInfo row per block, but only one
		// ObjectStats entry per object.  Iterate the stats vector itself rather
		// than the batch row count, which follows the BlockInfo vector.
		for i := 0; i < statsVec.Length(); i++ {
			statsBytes := append([]byte(nil), statsVec.GetBytesAt(i)...)
			stats := objectio.ObjectStats(statsBytes)
			if stats.GetAppendable() {
				return moerr.NewInternalErrorNoCtxf(
					"table metadata reader returned appendable object %s for relation %s",
					stats.ObjectName().String(), ref.SourceTable,
				)
			}
			item := tableDumpObject{Name: stats.ObjectName().String(), Stats: statsBytes, Tombstone: tombstone}
			if !metadataOnly {
				item.FixturePath = path.Join("objects", item.Name)
			}
			result.Objects = append(result.Objects, item)
		}
		return nil
	}
	if err = appendObjects(dataBatch, 1, false); err != nil {
		return result, written, err
	}
	if err = appendObjects(tombstoneBatch, 0, true); err != nil {
		return result, written, err
	}
	if len(result.Objects) > tableDumpMaxObjects {
		return result, written, moerr.NewInvalidInputNoCtxf(
			"table dump relation contains more than %d objects", tableDumpMaxObjects,
		)
	}
	if !metadataOnly {
		written, err = copyTableDumpObjects(ctx, sourceFS, dumpFS, result.Objects)
		if err != nil {
			return result, written, err
		}
	}
	return result, written, nil
}

func handleDumpTable(ctx context.Context, ses *Session, stmt *tree.DumpTable) error {
	dbName, tableName, rel, err := getTableForDump(ctx, ses, stmt.Table)
	if err != nil {
		return err
	}
	def := rel.GetTableDef(ctx)
	if err = validateTableDumpSchema(def); err != nil {
		return err
	}
	dumpFS, closeDumpFS, err := openTableDumpFS(ctx, ses, stmt.Path)
	if err != nil {
		return err
	}
	defer closeDumpFS()
	if err = fileservice.CheckExclusiveWrite(dumpFS); err != nil {
		return err
	}
	for _, name := range []string{tableDumpManifestName, tableDumpReadyName} {
		if _, err = dumpFS.StatFile(ctx, name); err == nil {
			return moerr.NewFileAlreadyExistsNoCtx(name)
		} else if !moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
			return err
		}
	}
	if len(def.GetIndexes()) != 0 {
		def, err = sqlplan.TableDefWithIndexVisibility(ses.GetTxnCompileCtx(), rel.GetTableID(ctx), def)
		if err != nil {
			return err
		}
	}
	// Old catalogs can retain CHECK syntax they never enforced. Both the
	// archive and an existing target must describe the live constraints.
	refs, err := getTableDumpRelations(ctx, ses, dbName, rel, def)
	if err != nil {
		return err
	}
	manifestCreateSQL, ordinals, err := tableDumpManifestCreateSQL(
		ctx, def, tableDumpLegacyTinyTextResolver(ses, dbName, nil),
	)
	if err != nil {
		return err
	}
	if err = validateTableDumpRelations(ctx, refs); err != nil {
		return err
	}

	manifest := &tableDumpManifest{
		Version: tableDumpFormatVersion, SourceDatabase: dbName, SourceTable: tableName,
		CreateSQL: manifestCreateSQL, CheckOrdinals: ordinals, SchemaHash: refs[0].SchemaHash, MetadataOnly: stmt.MetadataOnly,
		IndexVisibilityRecorded: len(def.Indexes) != 0,
		RuneColumns:             sqlplan.RuneColumnNames(def),
		Relations:               make([]tableDumpRelation, 0, len(refs)),
	}
	if tableDumpHasBoundExpressions(def) {
		var sensitive, historicalMixedBitInteger bool
		sensitive, historicalMixedBitInteger, err = sqlplan.AnalyzeTableDumpWriteBindings(ses.GetTxnCompileCtx(), def)
		if err != nil {
			return err
		}
		if sensitive {
			manifest.Version = tableDumpBoundFormatVersion
			manifest.BoundExpressions, manifest.ExpressionHash, err = tableDumpBoundExpressions(def)
			if err != nil {
				return err
			}
		}
		if historicalMixedBitInteger {
			// A bound expression can be authentic even when its CREATE
			// declaration cannot reconstruct the physical schema. Do not
			// publish an archive that the current loader would reject.
			proof := *manifest
			proof.Relations = []tableDumpRelation{refs[0].tableDumpRelation}
			if _, err = replayTableDumpTarget(ctx, ses, &proof, dbName, "__table_dump_target__", false, false); err != nil {
				return err
			}
		}
	}
	sourceFS, err := GetObjectFSProvider(ses)
	if err != nil {
		return err
	}

	// Multiple CNs may copy immutable source objects before one exclusively
	// creates the manifest. Object copies have no publication ownership. Do not delete
	// copied fixture objects on failure: that could remove files published by a
	// concurrent successful DUMP. Failed fixtures are reclaimed with the stage
	// fixture lifecycle.
	objectCount := 0
	for _, ref := range refs {
		autoIncrement, err := collectTableDumpAutoIncrementState(ctx, ses, dbName, ref)
		if err != nil {
			return err
		}
		ref.AutoIncrement = autoIncrement
		relationDump, _, err := dumpTableRelationObjects(
			ctx, ref, stmt.MetadataOnly, sourceFS, dumpFS, ses.GetMemPool(),
		)
		if err != nil {
			return err
		}
		objectCount += len(relationDump.Objects)
		if objectCount > tableDumpMaxObjects {
			return moerr.NewInvalidInputNoCtxf(
				"table dump contains more than %d objects", tableDumpMaxObjects,
			)
		}
		manifest.Relations = append(manifest.Relations, relationDump)
	}
	// These context-aware barriers let integration tests hold real SQL requests
	// at the publication boundaries without replacing storage operations.
	fault.TriggerFaultWithContext(ctx, "table_dump_before_manifest")
	if err = ctx.Err(); err != nil {
		return err
	}
	if err = writeTableDumpJSON(ctx, dumpFS, tableDumpManifestName, manifest); err != nil {
		return err
	}
	fault.TriggerFaultWithContext(ctx, "table_dump_after_manifest")
	if err = ctx.Err(); err != nil {
		return err
	}
	if !stmt.MetadataOnly {
		if err = fileservice.WriteExclusive(ctx, dumpFS, fileservice.IOVector{FilePath: tableDumpReadyName, Entries: []fileservice.IOEntry{{Offset: 0, Size: 1, Data: []byte("1")}}}); err != nil {
			return err
		}
	}
	return nil
}

func verifyTableDumpObject(ctx context.Context, fs fileservice.FileService, name string, expectedSize int64, expectedHash string) error {
	if expectedHash == "" {
		entry, err := fs.StatFile(ctx, name)
		if err != nil {
			return err
		}
		if entry.Size != expectedSize {
			return moerr.NewInvalidInputNoCtxf("object %s does not match manifest size", name)
		}
		return nil
	}
	n, checksum, err := hashTableDumpFile(ctx, fs, name)
	if err != nil {
		return err
	}
	if n != expectedSize || !strings.EqualFold(checksum, expectedHash) {
		return moerr.NewInvalidInputNoCtxf("object %s does not match manifest checksum", name)
	}
	return nil
}

func installTableDumpObject(ctx context.Context, dumpFS, targetFS fileservice.FileService, item tableDumpObject, verifyArchiveObject bool) (bool, error) {
	if _, err := targetFS.StatFile(ctx, item.Name); err == nil {
		return false, verifyTableDumpObject(ctx, targetFS, item.Name, item.Size, item.SHA256)
	} else if !moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
		return false, err
	}
	if verifyArchiveObject {
		// Reject a corrupt archive before reserving its immutable object name
		// in shared storage. A corrected archive can then retry immediately.
		if err := verifyTableDumpObject(ctx, dumpFS, item.FixturePath, item.Size, item.SHA256); err != nil {
			return false, err
		}
	}
	size, hash, providerCopied, err := copyTableDumpFile(ctx, dumpFS, targetFS, item.FixturePath, item.Name)
	if err != nil {
		return true, err
	}
	if providerCopied && !verifyArchiveObject {
		if size != item.Size {
			return true, moerr.NewInvalidInputNoCtxf("object %s does not match manifest size", item.Name)
		}
		return true, nil
	}
	checksumMismatch := item.SHA256 != "" && hash != "" && !strings.EqualFold(hash, item.SHA256)
	if size != item.Size || checksumMismatch {
		return true, moerr.NewInvalidInputNoCtxf("object %s does not match manifest checksum", item.Name)
	}
	if item.SHA256 != "" && hash == "" {
		if err = verifyTableDumpObject(ctx, targetFS, item.Name, item.Size, item.SHA256); err != nil {
			return true, err
		}
	}
	return true, nil
}

func installTableDumpObjects(
	ctx context.Context,
	dumpFS, targetFS fileservice.FileService,
	items []tableDumpObject,
	onCreated func(string),
	verifyArchiveObjects bool,
) error {
	if len(items) == 0 {
		return nil
	}
	concurrency := min(fileservice.DefaultObjectCopyConcurrency, len(items))
	var next atomic.Uint64
	group, copyCtx := errgroup.WithContext(ctx)
	for range concurrency {
		group.Go(func() error {
			for {
				if err := copyCtx.Err(); err != nil {
					return err
				}
				i := int(next.Add(1) - 1)
				if i >= len(items) {
					return nil
				}
				created, err := installTableDumpObject(copyCtx, dumpFS, targetFS, items[i], verifyArchiveObjects)
				if created && onCreated != nil {
					onCreated(items[i].Name)
				}
				if err != nil {
					return err
				}
			}
		})
	}
	return group.Wait()
}

func setTableDumpObjectFlags(stats *objectio.ObjectStats, tombstone, hasFakePK bool) {
	level := stats.GetLevel()
	flags := stats.Marshal()
	flags[objectio.ObjectStatsLen-1] &= 0xe0
	if tombstone || !hasFakePK {
		flags[objectio.ObjectStatsLen-1] |= objectio.ObjectFlag_Sorted
	}
	flags[objectio.ObjectStatsLen-1] |= objectio.ObjectFlag_CNCreated
	stats.UnMarshal(flags)
	stats.SetLevel(level)
}

func submitTableDumpObjects(
	ctx context.Context,
	rel engine.Relation,
	objects []tableDumpObject,
	mp *mpool.MPool,
) ([]string, error) {
	def := rel.GetTableDef(ctx)
	hasFakePK := def != nil && def.Pkey != nil && catalog.IsFakePkName(def.Pkey.PkeyColName)
	dataStats := make([]objectio.ObjectStats, 0, len(objects))
	tombstoneStats := make([]objectio.ObjectStats, 0, len(objects))
	dataNames := make([]string, 0, len(objects))
	tombstoneNames := make([]string, 0, len(objects))
	submitted := make([]string, 0, len(objects))
	for _, item := range objects {
		if len(item.Stats) != objectio.ObjectStatsLen {
			return submitted, moerr.NewInvalidInputNoCtxf("invalid object stats for %s", item.Name)
		}
		stats := objectio.ObjectStats(item.Stats)
		if stats.GetAppendable() || stats.ObjectName().String() != item.Name {
			return submitted, moerr.NewInvalidInputNoCtxf("invalid immutable object metadata for %s", item.Name)
		}
		setTableDumpObjectFlags(&stats, item.Tombstone, hasFakePK)
		if item.Tombstone {
			tombstoneStats = append(tombstoneStats, stats)
			tombstoneNames = append(tombstoneNames, item.Name)
		} else {
			dataStats = append(dataStats, stats)
			dataNames = append(dataNames, item.Name)
		}
	}
	if len(dataStats) != 0 {
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = vector.NewVec(types.T_text.ToType(), mp)
		bat.Vecs[1] = vector.NewVec(types.T_binary.ToType(), mp)
		if err := colexec.ExpandObjectStatsToBatch(mp, false, bat, true, dataStats...); err != nil {
			bat.Clean(mp)
			return submitted, err
		}
		if err := rel.Write(ctx, bat, []string{catalog.BlockMeta_BlockInfo, catalog.ObjectMeta_ObjectStats}); err != nil {
			bat.Clean(mp)
			return submitted, err
		}
		submitted = append(submitted, dataNames...)
		bat.Clean(mp)
	}
	if len(tombstoneStats) != 0 {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_binary.ToType(), mp)
		for i := range tombstoneStats {
			if err := vector.AppendBytes(bat.Vecs[0], tombstoneStats[i].Marshal(), false, mp); err != nil {
				bat.Clean(mp)
				return submitted, err
			}
		}
		bat.SetRowCount(len(tombstoneStats))
		if err := rel.Delete(context.WithValue(ctx, defines.SkipTransferKey{}, true), bat, []string{catalog.ObjectMeta_ObjectStats}, ""); err != nil {
			bat.Clean(mp)
			return submitted, err
		}
		submitted = append(submitted, tombstoneNames...)
		bat.Clean(mp)
	}
	return submitted, nil
}

type tableDumpAutoIncrRestore struct {
	column incrservice.AutoColumn
	offset uint64
}

func validateTableDumpAutoIncrementRestore(
	ctx context.Context,
	rel engine.Relation,
	state []tableDumpAutoIncr,
) ([]tableDumpAutoIncrRestore, uint64, error) {
	def := rel.GetTableDef(ctx)
	if def == nil {
		return nil, 0, moerr.NewInternalErrorNoCtx("table definition is unavailable")
	}
	columns := incrservice.GetAutoColumnFromDef(def)
	if len(state) == 0 {
		if len(columns) == 0 {
			return nil, 0, nil
		}
		return nil, 0, moerr.NewInvalidInputNoCtxf(
			"table dump auto-increment metadata does not match target relation %s",
			rel.GetTableName(),
		)
	}
	byName := make(map[string]incrservice.AutoColumn, len(columns))
	for _, column := range columns {
		byName[strings.ToLower(column.ColName)] = column
	}

	restores := make([]tableDumpAutoIncrRestore, 0, len(state))
	seen := make(map[string]struct{}, len(state))
	schemaOffset := def.AutoIncrOffset
	for _, item := range state {
		name := strings.ToLower(item.Column)
		column, ok := byName[name]
		if !ok {
			return nil, 0, moerr.NewInvalidInputNoCtxf(
				"auto-increment column %s is not present in target relation %s",
				item.Column, rel.GetTableName(),
			)
		}
		if _, ok = seen[name]; ok {
			return nil, 0, moerr.NewInvalidInputNoCtxf(
				"duplicate auto-increment column %s in table dump", item.Column,
			)
		}
		seen[name] = struct{}{}
		offset := item.HighWatermark
		colDef := def.Cols[column.ColIndex]
		if !colDef.Hidden {
			offset = max(offset, def.AutoIncrOffset)
			schemaOffset = max(schemaOffset, offset)
		}
		if err := incrservice.ValidateAutoColumnOffset(ctx, types.MustTypeFromPlan(colDef.Typ), offset); err != nil {
			return nil, 0, err
		}
		restores = append(restores, tableDumpAutoIncrRestore{column: column, offset: offset})
	}
	if len(seen) != len(columns) {
		return nil, 0, moerr.NewInvalidInputNoCtxf(
			"table dump auto-increment metadata does not match target relation %s",
			rel.GetTableName(),
		)
	}
	return restores, schemaOffset, nil
}

func applyTableDumpAutoIncrementRestore(
	ctx context.Context,
	ses *Session,
	rel engine.Relation,
	restores []tableDumpAutoIncrRestore,
	schemaOffset uint64,
) (resetInstalled bool, err error) {
	if len(restores) == 0 {
		return false, nil
	}
	proc := ses.GetProc()
	if proc == nil || proc.GetTxnOperator() == nil || proc.GetIncrService() == nil {
		return false, moerr.NewInternalErrorNoCtx("LOAD TABLE requires an auto-increment service")
	}
	def := rel.GetTableDef(ctx)
	if def == nil {
		return false, moerr.NewInternalErrorNoCtx("table definition is unavailable")
	}
	tableID := rel.GetTableID(ctx)
	if err = rel.AlterTable(ctx, nil, []*api.AlterTableReq{
		api.NewUpdateAutoIncrementReq(def.DbId, tableID, schemaOffset, 0),
	}); err != nil {
		return false, err
	}
	resetInstalled = true
	for _, restore := range restores {
		if err = proc.GetIncrService().SetOffset(
			incrservice.WithAutoIDCachePolicy(ctx, def.TblId, def.AutoIdCache),
			tableID,
			restore.column.ColIndex,
			restore.column.ColName,
			restore.offset,
			proc.GetTxnOperator(),
		); err != nil {
			return resetInstalled, err
		}
	}
	return resetInstalled, nil
}

type cloneFileProtector interface {
	ProtectCloneFiles(names ...string)
}

type loadFileTracker interface {
	TrackLoadFiles(names ...string)
}

var lockTableForTableDump = lockop.LockTableWithContext

var lockTableDumpLoadTargets = func(
	ctx context.Context,
	ses *Session,
	refs []tableDumpRelationRef,
	lockObjectInstall bool,
) error {
	proc := ses.GetProc()
	if proc == nil || proc.GetTxnOperator() == nil {
		return moerr.NewInternalErrorNoCtx("LOAD TABLE requires an active transaction process")
	}
	if !proc.GetTxnOperator().Txn().IsPessimistic() {
		return moerr.NewNotSupportedNoCtx("LOAD TABLE in optimistic transactions")
	}
	ordered := append([]tableDumpRelationRef(nil), refs...)
	sort.Slice(ordered, func(i, j int) bool {
		return ordered[i].relation.GetTableID(ctx) < ordered[j].relation.GetTableID(ctx)
	})
	eng := ses.GetTxnHandler().GetStorage()
	var previous uint64
	for i, ref := range ordered {
		tableID := ref.relation.GetTableID(ctx)
		if i != 0 && tableID == previous {
			continue
		}
		previous = tableID
		primaryKeys, err := ref.relation.GetPrimaryKeys(ctx)
		if err != nil {
			return err
		}
		if len(primaryKeys) != 1 {
			return moerr.NewInternalErrorNoCtxf("target relation %s has invalid primary key metadata", ref.relation.GetTableName())
		}
		changeDef := len(incrservice.GetAutoColumnFromDef(ref.relation.GetTableDef(ctx))) != 0
		if err = lockTableForTableDump(ctx, eng, proc, tableID, primaryKeys[0].Type, changeDef); err != nil {
			return err
		}
	}
	if lockObjectInstall {
		return lockTableForTableDump(
			ctx, eng, proc, tableDumpObjectInstallLockTableID, types.T_varchar.ToType(), false,
		)
	}
	return nil
}

// tableDumpReleasedSchemaHash reconstructs the released fingerprint
// for v1 LOAD or for a bound re-dump of a released table. The original DDL
// must confirm the implicit table collation or automatic CHECK name.
func tableDumpReleasedSchemaHash(
	ctx context.Context, target *plan.TableDef, manifest *tableDumpManifest, checkAliases map[string]string, sqlMode string,
) (string, error) {
	return tableDumpReleasedSchemaHashWithCollationProof(ctx, target, manifest, checkAliases, sqlMode, nil, tableDumpSchemaCurrent)
}

func tableDumpReleasedSchemaHashWithCollationProof(
	ctx context.Context, target *plan.TableDef, manifest *tableDumpManifest, checkAliases map[string]string, sqlMode string, legacyCollation *bool,
	format tableDumpSchemaFormat,
) (string, error) {
	if !canReconstructTableSchema(target) {
		return "", nil
	}
	sourceDDL := parseTableDumpCreateDeclaration(ctx, manifest.CreateSQL, sqlMode)
	if sourceDDL == nil {
		return "", nil
	}
	defer sourceDDL.Free()
	targetDDL := parseTableDumpCreateDeclaration(ctx, target.Createsql, sqlMode)
	if targetDDL == nil {
		return "", nil
	}
	defer targetDDL.Free()
	sourceMatches := sqlplan.MatchesCatalogTableName(&sourceDDL.Table, manifest.SourceDatabase, manifest.SourceTable)
	targetMatches := sqlplan.MatchesCatalogTableName(&targetDDL.Table, target.DbName, target.Name)
	if (!sourceMatches && !tableDumpOrdinaryRenameDeclaration(&sourceDDL.Table, manifest.SourceDatabase)) ||
		(!targetMatches && !tableDumpOrdinaryRenameDeclaration(&targetDDL.Table, target.DbName)) {
		return "", nil
	}
	sourceNames, sourceImplicit := sqlplan.TableDumpCheckDeclarations(sourceDDL)
	targetNames, targetImplicit := sqlplan.TableDumpCheckDeclarations(targetDDL)
	// LIKE can persist the CREATE skeleton without CHECK text while copying
	// each bound CHECK and its generated ordinal into the live catalog.
	checksOmitted := len(targetNames) == 0 && len(target.Checks) != 0
	if len(sourceNames) != len(target.Checks) || (!checksOmitted && len(targetNames) != len(target.Checks)) {
		return "", nil
	}
	legacy := *target
	legacy.Checks = make([]*plan.CheckDef, len(target.Checks))
	var renderedTargetNames map[int]bool
	legacyShowProof, durableTargetName := false, false
	sourceCompositeShow, renamed := false, false
	targetOwner := string(targetDDL.Table.ObjectName)
	for i, check := range target.Checks {
		if check == nil {
			return "", nil
		}
		releasedName := sqlplan.LegacyGeneratedCheckName(uint32(i + 1))
		sourceLegacyGenerated := manifest.CheckOrdinals.IsLegacyGenerated(i, sourceNames[i])
		generatedForTarget := tableDumpHasGeneratedCheckName(target.Name, check, i+1)
		var targetName string
		if checksOmitted {
			if check.GeneratedNameOrdinal == 0 || !generatedForTarget {
				return "", nil
			}
		} else {
			targetName = targetNames[i]
		}
		renderedGenerated := check.GeneratedNameOrdinal != 0 && generatedForTarget &&
			(strings.EqualFold(targetName, check.Name) || !targetMatches &&
				strings.EqualFold(targetName, sqlplan.AutoCheckConstraintName(targetOwner, int(check.GeneratedNameOrdinal))))
		targetAnonymous := targetName == "" || renderedGenerated
		if !strings.EqualFold(sourceNames[i], targetName) {
			switch {
			case sourceNames[i] == "" && renderedGenerated,
				sourceLegacyGenerated && targetAnonymous && generatedForTarget:
				// TRUNCATE and LIKE can retain a SHOW CREATE spelling for a
				// generated name. The live ordinal proves its origin.
			case sourceNames[i] == "" && targetName == releasedName && check.Name == releasedName:
				// Older SHOW CREATE has no durable marker. Prove the entire
				// declaration after removing the rendered label.
				legacyShowProof = true
			case manifest.Version == tableDumpBoundFormatVersion && !sourceImplicit &&
				sourceNames[i] == releasedName && targetAnonymous &&
				(generatedForTarget || check.Name == releasedName):
				// A v3 replayable SHOW CREATE for a packed composite key
				// must be proved below against the complete old declaration.
				sourceCompositeShow = true
			default:
				return "", nil
			}
			durableTargetName = durableTargetName || renderedGenerated
			if renderedGenerated || targetName == releasedName {
				if renderedTargetNames == nil {
					renderedTargetNames = make(map[int]bool)
				}
				renderedTargetNames[i] = true
			}
		}
		copy := *check
		key := strings.ToLower(check.Name)
		if alias := checkAliases[key]; alias != "" {
			// Rename matching has already proved the source identity. Change
			// only the fingerprint copy, keeping the live name for DDL proof.
			copy.Name = alias
		} else if targetAnonymous && generatedForTarget &&
			(sourceNames[i] == "" || sourceLegacyGenerated || sourceCompositeShow && sourceNames[i] == releasedName) {
			copy.Name = releasedName
			if sourceLegacyGenerated {
				copy.Name = sourceNames[i]
			}
			if checkAliases != nil {
				checkAliases[key] = copy.Name
			}
			renamed = true
		}
		legacy.Checks[i] = &copy
	}
	// A retained target SHOW name can attest its old table owner after
	// RENAME. A stale source header or markerless SHOW still needs full DDL
	// equivalence. The catalog fingerprints verify the live target below.
	if (!sourceMatches || !targetMatches && !durableTargetName && !checksOmitted || legacyShowProof) &&
		!sameTableDumpRenameDeclaration(sourceDDL, targetDDL, target, renderedTargetNames) {
		return "", nil
	}
	if sourceCompositeShow && !tableDumpMatchesReleasedCompositeShow(ctx, &legacy, sourceDDL) {
		return "", nil
	}
	if format == tableDumpSchemaReleasedV1 {
		// The caller has already proved the bytewise schema. Apply the same
		// released renderer to this copy with the verified CHECK identities.
		return tableSchemaHashWithOptions(ctx, &legacy, nil, format)
	}
	// The CHECK-free LIKE skeleton can also spell the table default explicitly.
	targetCanUseReleasedCollation := targetImplicit || checksOmitted
	if !sourceImplicit && targetCanUseReleasedCollation && manifest.Version == tableDumpBoundFormatVersion {
		// Some v3 writers rendered SHOW CREATE for the legacy packed
		// carrier. Accept only that complete, independently reproduced DDL.
		sourceImplicit = sourceCompositeShow || tableDumpMatchesReleasedCompositeShow(ctx, target, sourceDDL)
	}
	// Only a collation-independent live definition can use the released hash.
	if sourceImplicit && targetCanUseReleasedCollation && tableDumpV1CollationIndependent(ctx, target) {
		if legacyCollation != nil {
			*legacyCollation = true
		}
		legacy.DefaultCharset = uint32(types.CharsetLegacy)
		if manifest.Version == tableDumpFormatVersion && tableDumpNativeCompositePK(target) {
			legacy.Cols = append([]*plan.ColDef(nil), target.Cols...)
			for i, col := range legacy.Cols {
				if col.Name == catalog.CPrimaryKeyColName {
					packed := *col
					packed.Typ.Charset = uint32(types.CharsetLegacy)
					legacy.Cols[i] = &packed
					break
				}
			}
			return tableDumpV1UndecoratedPackedHash(&legacy)
		}
	} else if manifest.Version == tableDumpBoundFormatVersion && !renamed {
		return "", nil
	}
	return tableSchemaHashWithResolver(ctx, &legacy, nil)
}

// A compatibility match requires the same full fingerprint in the header
// and in the main relation. Index relations keep their normal checks.
func tableDumpReleasedMainHash(
	ctx context.Context, target *plan.TableDef, manifest *tableDumpManifest, checkAliases map[string]string, sqlMode string,
) (string, error) {
	hash, err := tableDumpReleasedSchemaHash(ctx, target, manifest, checkAliases, sqlMode)
	if hash == "" || hash != manifest.SchemaHash || err != nil {
		return "", err
	}
	if !tableDumpMainRelationHasHash(manifest, hash) {
		return "", nil
	}
	return hash, nil
}

func tableDumpMainRelationHasHash(manifest *tableDumpManifest, hash string) bool {
	for _, relation := range manifest.Relations {
		if relation.Role == "main" && strings.EqualFold(relation.SourceTable, manifest.SourceTable) && relation.SchemaHash == hash &&
			(relation.LogicalSchemaHash == hash || relation.LogicalSchemaHash == "" && manifest.Version == tableDumpFormatVersion) {
			return true
		}
	}
	return false
}

func tableDumpHasGeneratedCheckName(table string, check *plan.CheckDef, ordinal int) bool {
	if generated := check.GetGeneratedNameOrdinal(); generated != 0 {
		ordinal = int(generated)
	}
	return check.GetName() == sqlplan.AutoCheckConstraintName(table, ordinal)
}

func matchTableDumpRenamedChecks(
	ctx context.Context, target *plan.TableDef, manifest *tableDumpManifest, declaredNames []string, mode string,
) (tableDumpSchemaMatch, error) {
	if len(target.Checks) != len(declaredNames) {
		return tableDumpSchemaMatch{}, nil
	}
	verification := *target
	checks := sqlplan.RecoverGeneratedCheckOrdinals(ctx, target).Checks
	var aliases map[string]string
	for i, name := range declaredNames {
		check := checks[i]
		ordinal := int(manifest.CheckOrdinals.ForCheck(i))
		sourceName := sqlplan.AutoCheckConstraintName(manifest.SourceTable, ordinal)
		if name != "" {
			if !manifest.CheckOrdinals.IsLegacyGenerated(i, name) {
				continue
			}
			sourceName = name
		}
		if check.GetGeneratedNameOrdinal() == 0 || check.Name == sourceName || !tableDumpHasGeneratedCheckName(target.Name, check, ordinal) {
			continue
		}
		if aliases == nil {
			aliases = make(map[string]string)
			verification.Checks = slices.Clone(target.Checks)
		}
		copy := *check
		copy.Name = sourceName
		verification.Checks[i] = &copy
		aliases[strings.ToLower(check.Name)] = copy.Name
	}
	if aliases == nil {
		return tableDumpSchemaMatch{}, nil
	}
	hash, err := tableSchemaHashWithResolver(ctx, &verification, nil)
	if err != nil {
		return tableDumpSchemaMatch{}, err
	}
	if hash == manifest.SchemaHash && tableDumpMainRelationHasHash(manifest, hash) {
		match := ordinaryTableDumpSchemaMatch(manifest, hash)
		match.checkAliases = aliases
		return match, nil
	}
	// A re-dump can carry both the source CHECK names and a released
	// collation. Verify that complete source schema against the same hashes.
	return matchTableDumpReleasedSchema(ctx, target, manifest, aliases, mode, tableDumpSchemaCurrent)
}

// tableDumpReleasedV1Fingerprint deterministically reproduces the released v1
// fingerprint emission from a recovered binding. The exact format was
// measured byte-for-byte from the supported release binary's own DUMP
// fingerprint path and proven against a released artifact's manifest hash.
// The renderer is restricted to the shape family it can prove — ordinary
// user tables whose salient identity is fully emitted (column order, names,
// types, ENUM/SET members, nullability, generated expression text, and the
// primary key). Any field outside the proven family — default or on-update
// expressions, column comments, auto-increment, table comments or extra
// table properties, secondary indexes, checks, foreign keys, partitions,
// views, table functions, cluster or external tables, unprovable column
// types, or composite keys — refuses with an empty fingerprint, so the
// strict 20301 schema gate keeps applying unchanged and no two distinct
// target schemas can emit the same text.
func tableDumpReleasedV1Fingerprint(recovered *plan.TableDef) (string, error) {
	if recovered == nil {
		return "", nil
	}
	emission, ok := tableDumpReleasedV1Emission(recovered)
	if !ok {
		return "", nil
	}
	sum := sha256.Sum256([]byte(emission))
	return hex.EncodeToString(sum[:]), nil
}

// tableDumpReleasedV1Emission renders the proven portion of the released v1
// canonical CREATE TABLE emission. ok is false whenever any field of the
// definition is outside the proven family.
func tableDumpReleasedV1Emission(def *plan.TableDef) (string, bool) {
	if def == nil || def.TableType == catalog.SystemClusterRel ||
		def.TableType == catalog.SystemExternalRel || def.Partition != nil ||
		len(def.Fkeys) != 0 || def.ViewSql != nil || def.TblFunc != nil ||
		len(def.Indexes) != 0 || len(def.Checks) != 0 {
		return "", false
	}
	// Table-level collation fencing: freshly created implicit-family tables
	// carry the zero (legacy) CollationVersion, while ALTER TABLE ... DEFAULT
	// COLLATE routes set a fenced revision (V1 for unicode defaults) while the
	// per-column Charset bytes stay equal — the release fingerprint never
	// recorded that revision, and a live mismatch proved reachable through
	// that route, so a fenced table refuses rather than conflating equal
	// identity with a differing effective revision.
	if def.CollationVersion != 0 {
		return "", false
	}
	for _, meta := range def.Defs {
		if meta == nil {
			continue
		}
		properties, ok := meta.Def.(*plan.TableDef_DefType_Properties)
		if !ok {
			// Def entries the released emission renders outside the column
			// and primary-key blocks are already refused above; anything
			// else is unproven here.
			return "", false
		}
		for _, kv := range properties.Properties.Properties {
			if kv.Key == catalog.SystemRelAttr_Comment && kv.Value != "" {
				// The released fingerprint includes the table comment.
				return "", false
			}
			if kv.Key != catalog.SystemRelAttr_Comment &&
				kv.Key != catalog.SystemRelAttr_Kind &&
				kv.Key != catalog.SystemRelAttr_CreateSQL &&
				kv.Key != catalog.PropSchemaExtra {
				// The released emission would render this table property; this
				// renderer cannot transcribe it, so refuse.
				return "", false
			}
		}
	}
	var out strings.Builder
	out.WriteString("CREATE TABLE `__table_dump_target__` (")
	rendered := 0
	pkName := ""
	pkCount := 0
	for _, col := range def.Cols {
		if col == nil || col.Hidden || col.Name == catalog.Row_ID {
			continue
		}
		if col.Default == nil ||
			(col.OnUpdate != nil && col.OnUpdate.Expr != nil) ||
			col.Comment != "" || col.Typ.AutoIncr {
			return "", false
		}
		typeText, ok := tableDumpReleasedV1TypeText(&col.Typ)
		if !ok {
			return "", false
		}
		line := &strings.Builder{}
		fmt.Fprintf(line, "  %s ", sqlquote.Ident(col.GetOriginCaseName()))
		line.WriteString(typeText)
		if col.GeneratedCol != nil && col.GeneratedCol.Expr != nil {
			if !col.Default.NullAbility {
				line.WriteString(" NOT NULL")
			}
			fmt.Fprintf(line, " GENERATED ALWAYS AS (%s)", col.GeneratedCol.OriginString)
			if col.GeneratedCol.IsStored {
				line.WriteString(" STORED")
			} else {
				line.WriteString(" VIRTUAL")
			}
		} else {
			explicitDefault := len(col.Default.OriginString) > 0 &&
				!strings.EqualFold(col.Default.OriginString, "null")
			if explicitDefault {
				return "", false
			}
			if !col.Default.NullAbility {
				line.WriteString(" NOT NULL")
			} else {
				line.WriteString(" DEFAULT NULL")
			}
		}
		if rendered == 0 {
			out.WriteString("\n")
		} else {
			out.WriteString(",\n")
		}
		out.WriteString(line.String())
		rendered++
		if col.Primary {
			pkCount++
			pkName = col.Name
		}
	}
	if rendered == 0 || pkCount != 1 || (def.Pkey != nil && len(def.Pkey.Names) > 1) {
		return "", false
	}
	fmt.Fprintf(&out, ",\n  PRIMARY KEY (%s)", sqlquote.Ident(pkName))
	out.WriteString("\n)")
	return out.String(), true
}

// tableDumpReleasedV1TypeText renders the proven column type strings of the
// released v1 emission: int32 integers, sized varchar members, and SET
// declarations (stored as unsigned-64 bitmap containers with the full member
// list). Types outside the proven family refuse rather than guessing the
// released transcription.
func tableDumpReleasedV1TypeText(typ *plan.Type) (string, bool) {
	switch types.T(typ.Id) {
	case types.T_int32:
		// The released emission renders int32 columns as plain `int`; Scale is
		// not emission-salient for the type (live definitions carry the unset
		// marker -1), so it is neither rendered nor a refusal reason. Member
		// lists on an integer column stay refused.
		if typ.Enumvalues != "" {
			return "", false
		}
		return "int", true
	case types.T_varchar:
		// The ordinary v1 replay path supplies the bytewise spelling.
		if typ.Charset != uint32(types.CharsetUTF8MB4Bin) || !sqlplan.IsReleasedV1TableDumpBytewiseVarchar(*typ) {
			return "", false
		}
		return fmt.Sprintf("varchar(%d)", typ.Width), true
	case types.T_uint64:
		return tableDumpReleasedV1MemberListType("set", typ)
	default:
		return "", false
	}
}

func tableDumpReleasedV1MemberListType(keyword string, typ *plan.Type) (string, bool) {
	if typ.Scale != 0 || typ.Enumvalues == "" {
		return "", false
	}
	members := strings.Split(typ.Enumvalues, ",")
	for _, member := range members {
		if len(member) == 0 || strings.ContainsAny(member, "'`,\\") {
			return "", false
		}
	}
	return fmt.Sprintf("%s('%s')", keyword, strings.Join(members, "','")), true
}

// tableDumpRecoveredBindingMainHash proves that the recovered pre-label legacy
// binding reproduces the released v1 manifest's schema fingerprint, with the
// source's table-default identity authenticated before acceptance. A v1
// writer stored the manifest hash over exactly the binding recovered by
// RecoverTableDumpV1Bindings, so the load is accepted only when the recovered
// binding hashes to the manifest's schema hash — under the current fingerprint
// contract or the released v1 emission — and the manifest's main relation
// carries that same fingerprint, and the target's effective table default is
// identity-equal to the source's. Any other target schema never reproduces a
// foreign manifest fingerprint and keeps the strict 20301 rejection; nothing
// is waived globally.
func tableDumpRecoveredBindingMainHash(
	ctx context.Context,
	recovered *plan.TableDef,
	manifest *tableDumpManifest,
) (string, error) {
	if recovered == nil {
		return "", nil
	}
	hash, err := tableSchemaHash(recovered)
	if err != nil {
		return "", err
	}
	currentMatched := hash == manifest.SchemaHash
	if !currentMatched {
		released, releaseErr := tableDumpReleasedV1Fingerprint(recovered)
		if releaseErr != nil {
			return "", releaseErr
		}
		hash = released
	}
	if hash == "" || hash != manifest.SchemaHash {
		return "", nil
	}
	if !tableDumpMainRelationHasHash(manifest, hash) {
		return "", nil
	}
	if !currentMatched && !tableDumpReleasedV1DefaultMatches(recovered) {
		return "", nil
	}
	return hash, nil
}

// tableDumpReleasedV1DefaultMatches proves the target's effective table
// default is the measured release-family default, and only for the lossy
// released fingerprint. The release-era writer persisted no table-default
// identity of its own — its DDL build assigned no DefaultCharset and
// discarded charset/collate table options entirely (an option-declaring
// source dumps the identical released fingerprint), its catalog reported
// every per-column Collation as NULL, and its effective text comparisons
// were bytewise with the server default utf8mb4_bin. On this system the
// era's bytewise default text replays as the utf8mb4_bin identity (the
// same mapping the SHOW CREATE replay owner documents for bytewise legacy
// text), so a lossy released archive may restore only into a target whose
// table default and text columns are that measured family; a general_ci
// default would impose a different, unauthorized comparison regime, a
// bin-default target with explicitly general_ci columns mixes identities,
// and both keep the strict 20301 rejection before any write. A previously
// accepted restore into a general_ci-default target does not authorize
// the regime change: the archival numeric results (ordinals, bitmaps,
// generated values) were never collation evidence. The canonical current
// fingerprint never reaches this check: it already authenticates
// DefaultCharset bit-exactly.
func tableDumpReleasedV1DefaultMatches(recovered *plan.TableDef) bool {
	return recovered != nil && recovered.DefaultCharset == uint32(types.CharsetUTF8MB4Bin)
}

// Released regular packed indexes stored the same serialized tuples under
// a legacy VARCHAR collation tag. Prove the ordinary numeric/native key
// layout before reconstructing the old presentation and hashing everything.
func tableDumpReleasedPackedIndex(master, def *plan.TableDef, index tableDumpRelation) *plan.TableDef {
	if def == nil || def.TableType != catalog.SystemIndexRel || def.DefaultCharset != uint32(types.CharsetLegacy) ||
		master.KeyFormat != collation.KeyFormatLegacy || def.KeyFormat != collation.KeyFormatLegacy || len(def.Cols) != 3 ||
		def.GetPkey().GetPkeyColName() != catalog.IndexTableIndexColName {
		return nil
	}
	var metadata *plan.IndexDef
	for _, candidate := range master.Indexes {
		if candidate.GetIndexName() == index.IndexName && candidate.GetIndexAlgoTableType() == index.IndexAlgoTableType {
			metadata = candidate
			break
		}
	}
	if metadata == nil || metadata.Unique || metadata.KeyFormat != collation.KeyFormatLegacy || metadata.IndexTableName != def.Name ||
		index.IndexAlgoTableType != "" || len(metadata.Parts) < 2 ||
		(!catalog.IsNullIndexAlgo(metadata.IndexAlgo) && catalog.ToLower(metadata.IndexAlgo) != catalog.MoIndexBTreeAlgo.ToString()) {
		return nil
	}
	masterPKName := master.GetPkey().GetPkeyColName()
	compositePK := masterPKName == catalog.CPrimaryKeyColName
	for _, part := range metadata.Parts {
		if compositePK && catalog.IsAlias(part) && catalog.ResolveAlias(part) == masterPKName {
			// The hidden VARCHAR is the serialized primary tuple, not a
			// user text key. Check every actual primary key component.
			if !tableDumpNativeCompositePK(master) {
				return nil
			}
			continue
		}
		if !tableDumpNativePackedIndexPart(master, catalog.ResolveAlias(part)) {
			return nil
		}
	}
	key, primary, rowID := def.Cols[0], def.Cols[1], def.Cols[2]
	masterPK := sqlplan.FindColumn(master.Cols, masterPKName)
	if masterPK == nil || key.GetName() != catalog.IndexTableIndexColName ||
		primary.GetName() != catalog.IndexTablePrimaryColName || rowID.GetName() != catalog.Row_ID ||
		!tableDumpPackedVarchar(key.Typ) || !canReconstructTableSchema(def) {
		return nil
	}
	primaryType := masterPK.Typ
	// Both index builders copy the primary value's type without copying
	// its allocator, including when the main relation has a hidden PK.
	primaryType.AutoIncr = false
	if !sameTableDumpValueType(primary.Typ, primaryType) || compositePK && !tableDumpPackedVarchar(primary.Typ) {
		return nil
	}
	legacy := *def
	legacy.Cols = append([]*plan.ColDef(nil), def.Cols...)
	legacyKey := *key
	legacyKey.Typ.Charset = uint32(types.CharsetLegacy)
	legacy.Cols[0] = &legacyKey
	if compositePK {
		legacyPrimary := *primary
		legacyPrimary.Typ.Charset = uint32(types.CharsetLegacy)
		legacy.Cols[1] = &legacyPrimary
	}
	return &legacy
}

func tableDumpMatchesReleasedCompositeShow(ctx context.Context, target *plan.TableDef, source *tree.CreateTable) bool {
	if source == nil || !tableDumpNativeCompositePK(target) || !tableDumpV1CollationIndependent(ctx, target) {
		return false
	}
	witness := *target
	witness.DefaultCharset = uint32(types.CharsetUTF8MB4Bin)
	sql, err := sqlplan.ConstructCreateTableSQLForReleasedDumpShow(&witness)
	if err != nil {
		return false
	}
	ddl := parseTableDumpCreateDeclaration(ctx, sql, "")
	if ddl == nil {
		return false
	}
	defer ddl.Free()
	return sameTableDumpRenameDeclaration(source, ddl, target, nil)
}

func tableDumpNativeCompositePK(def *plan.TableDef) bool {
	pk := def.GetPkey()
	if pk.GetPkeyColName() != catalog.CPrimaryKeyColName || len(pk.Names) < 2 || def.KeyFormat != collation.KeyFormatLegacy {
		return false
	}
	packed := sqlplan.FindColumn(def.Cols, catalog.CPrimaryKeyColName)
	if packed == nil || !packed.Hidden || !tableDumpPackedVarchar(packed.Typ) {
		return false
	}
	for _, name := range pk.Names {
		col := sqlplan.FindColumn(def.Cols, name)
		if col == nil || col.Hidden || !tableDumpV1CollationIndependentType(types.T(col.Typ.Id)) {
			return false
		}
	}
	return true
}

func tableDumpNativePackedIndexPart(master *plan.TableDef, name string) bool {
	col := sqlplan.FindColumn(master.Cols, name)
	return col != nil && tableDumpV1CollationIndependentType(types.T(col.Typ.Id))
}

func tableDumpPackedVarchar(typ plan.Type) bool {
	return typ.Id == int32(types.T_varchar) && typ.Width == types.MaxVarcharLen &&
		typ.CollationVersion == 0 && !typ.PadSpace &&
		(typ.Charset == uint32(types.CharsetBinary) || typ.Charset == uint32(types.CharsetLegacy))
}

func tableDumpReleasedIndexSchemaMatches(
	ctx context.Context, master, indexDef *plan.TableDef, target, dump tableDumpRelation, version int,
) (bool, error) {
	ordinaryMatch := tableDumpRelationSchemaMatches(target, dump)
	if ordinaryMatch && (version != tableDumpBoundFormatVersion || target.SchemaHash == dump.SchemaHash) {
		return true, nil
	}
	released := tableDumpReleasedPackedIndex(master, indexDef, target)
	if released == nil {
		return ordinaryMatch, nil
	}
	suffix, secondary := strings.CutPrefix(dump.SourceTable, catalog.SecondaryIndexTableNamePrefix)
	releasedName := secondary && sqlplan.IsCanonicalUUIDv7(suffix)
	switch {
	case version == tableDumpFormatVersion && dump.LogicalSchemaHash == "":
		// The released v1 writer used the raw catalog declaration, before
		// modern SHOW CREATE started spelling its legacy collation tags.
		masterPK := sqlplan.FindColumn(master.Cols, master.GetPkey().GetPkeyColName())
		if !releasedName || masterPK.Typ.AutoIncr {
			return false, nil
		}
		hash, err := tableDumpV1UndecoratedPackedHash(released)
		return err == nil && hash == dump.SchemaHash, err
	case version == tableDumpFormatVersion || version == tableDumpBoundFormatVersion:
		// A current dump of an upgraded packed index records both fingerprints
		// with the released physical carrier tag, regardless of expression format.
		physical, err := tableSchemaHashWithResolver(ctx, released, nil)
		if err != nil {
			return false, err
		}
		logical, err := tableLogicalSchemaHashWithResolver(ctx, released, nil)
		if err != nil {
			return false, err
		}
		if physical == dump.SchemaHash || logical == dump.LogicalSchemaHash {
			// Two halves from different layouts do not identify an index.
			return releasedName && physical == dump.SchemaHash && logical == dump.LogicalSchemaHash, nil
		}
		return ordinaryMatch, nil
	default:
		return false, nil
	}
}

func tableDumpV1UndecoratedPackedHash(def *plan.TableDef) (string, error) {
	canonical, err := tableDumpCanonicalCreate(def, tableDumpSchemaCurrent)
	if err != nil {
		return "", err
	}
	// The current renderer derives a table default from a legacy VARCHAR.
	// Packed key carriers did not contribute that suffix in v4.2.9.
	raw := strings.TrimSuffix(canonical, " COLLATE=utf8mb4_bin")
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:]), nil
}

func parseTableDumpCreateDeclaration(ctx context.Context, sql, mode string) *tree.CreateTable {
	// Keep the original identifier spelling for the internal UUID check.
	stmt, err := mysql.ParseOneWithSQLMode(ctx, sql, 0, mode)
	if err != nil {
		return nil
	}
	create, ok := stmt.(*tree.CreateTable)
	if !ok || create.IsAsLike || create.IsAsSelect {
		stmt.Free()
		return nil
	}
	return create
}

func tableDumpOrdinaryRenameDeclaration(table *tree.TableName, database string) bool {
	// Keep UUID-shaped suffixes on the stricter COPY path. A user's
	// ordinary historical name may include "_copy_" without a UUID.
	name := strings.ToLower(string(table.ObjectName))
	copyTag := strings.LastIndex(name, "_copy_")
	if copyTag >= 0 {
		suffix := name[copyTag+len("_copy_"):]
		if len(suffix) >= 24 && suffix[8] == '-' && suffix[13] == '-' && suffix[18] == '-' && suffix[23] == '-' {
			return false
		}
	}
	return table.AtTsExpr == nil && table.IcebergRef == nil && !table.ExplicitCatalog &&
		(!table.ExplicitSchema || strings.EqualFold(string(table.SchemaName), database))
}

func sameTableDumpRenameDeclaration(source, target *tree.CreateTable, catalogDef *plan.TableDef, renderedTargetNames map[int]bool) bool {
	left, leftPK, leftOwners := tableDumpCreateWithoutIdentity(source, nil)
	right, rightPK, rightOwners := tableDumpCreateWithoutIdentity(target, renderedTargetNames)
	// Formatting can erase expression syntax, including the distinction
	// between a string operand and an identifier. Compare the parsed trees.
	if leftPK != rightPK || !reflect.DeepEqual(left, right) {
		return false
	}
	for i, leftOwner := range leftOwners {
		rightOwner := rightOwners[i]
		if leftOwner == rightOwner {
			continue
		}
		if leftOwner != "" && rightOwner != "" {
			return false
		}
		owner := leftOwner
		if owner == "" {
			owner = rightOwner
		}
		if !tableDumpCheckBindsColumn(catalogDef, i, owner) {
			return false
		}
	}
	return true
}

func tableDumpCheckBindsColumn(def *plan.TableDef, ordinal int, owner string) bool {
	if ordinal >= len(def.Checks) || def.Checks[ordinal] == nil || def.Checks[ordinal].Check.GetExpr() == nil {
		return false
	}
	position := slices.IndexFunc(def.Cols, func(col *plan.ColDef) bool {
		return col != nil && !col.Hidden && col.Name == owner
	})
	if position < 0 {
		return false
	}
	err := plan.VisitExprTree(def.Checks[ordinal].Check, func(expr *plan.Expr) error {
		ref := expr.GetCol()
		if ref != nil && (ref.RelPos != 0 || int(ref.ColPos) != position) {
			return moerr.NewInvalidInputNoCtx("table dump column CHECK does not match its bound column")
		}
		return nil
	})
	return err == nil
}

func tableDumpCreateWithoutIdentity(create *tree.CreateTable, renderedNames map[int]bool) (*tree.CreateTable, string, []string) {
	clone := *create
	clone.Table = tree.TableName{}
	clone.IfNotExists = false
	pkColumns, tablePK := tableDumpPrimaryKeyColumns(create.Defs)
	var pk string
	if len(pkColumns) == 1 {
		pk = pkColumns[0]
	} else {
		tablePK = nil // Keep a composite PRIMARY KEY's declaration and order.
	}
	clone.Defs = make(tree.TableDefs, 0, len(create.Defs))
	var checks tree.TableDefs
	var owners []string
	checkOrdinal := 0
	for _, def := range create.Defs {
		if check, ok := def.(*tree.CheckIndex); ok {
			if renderedNames[checkOrdinal] {
				copy := *check
				copy.ConstraintSymbol = ""
				check = &copy
			}
			checkOrdinal++
			checks = append(checks, check)
			owners = append(owners, "")
			continue
		}
		if tablePK != nil && def == tablePK {
			continue
		}
		if col, ok := def.(*tree.ColumnTableDef); ok {
			isPK := slices.Contains(pkColumns, col.Name.ColName())
			plainNullable := !isPK && tableDumpNullableNullDeclaration(col)
			column := *col
			column.Attributes = nil
			for _, attr := range col.Attributes {
				switch node := attr.(type) {
				case *tree.AttributeCheckConstraint:
					name := node.Name
					if renderedNames[checkOrdinal] {
						name = ""
					}
					checks = append(checks, &tree.CheckIndex{ConstraintSymbol: name, Expr: node.Expr, Enforced: node.Enforced})
					owners = append(owners, col.Name.ColName())
					checkOrdinal++
					continue
				case *tree.AttributePrimaryKey, *tree.AttributeKey:
					if isPK {
						continue
					}
				case *tree.AttributeNull:
					if (isPK && !node.Is) || (plainNullable && node.Is) {
						continue
					}
				case *tree.AttributeDefault:
					if plainNullable {
						continue
					}
				}
				column.Attributes = append(column.Attributes, attr)
			}
			def = &column
		}
		clone.Defs = append(clone.Defs, def)
	}
	// SHOW CREATE emits both kinds of CHECK after keys, in catalog order.
	clone.Defs = append(clone.Defs, checks...)
	return &clone, pk, owners
}

// SHOW CREATE spells the implicit default of a nullable column as DEFAULT
// NULL. TIMESTAMP has a historical implicit default policy of its own.
func tableDumpNullableNullDeclaration(col *tree.ColumnTableDef) bool {
	typ, ok := col.Type.(*tree.T)
	if !ok || typ.InternalType.Family == tree.TimestampFamily {
		return false
	}
	var defaultNull bool
	for _, attr := range col.Attributes {
		switch attr := attr.(type) {
		case *tree.AttributeNull:
			if !attr.Is {
				return false
			}
		case *tree.AttributeAutoIncrement, *tree.AttributePrimaryKey, *tree.AttributeKey, *tree.AttributeGeneratedAlways:
			return false
		case *tree.AttributeDefault:
			literal, ok := attr.Expr.(*tree.NumVal)
			if defaultNull || !ok || literal.ValType != tree.P_null {
				return false
			}
			defaultNull = true
		}
	}
	return true
}

// Only an unnamed, unadorned PRIMARY KEY accounts for a NOT NULL emitted
// by SHOW. A single member can also move between a column and a table clause.
func tableDumpPrimaryKeyColumns(defs tree.TableDefs) ([]string, *tree.PrimaryKeyIndex) {
	var names []string
	var tablePK *tree.PrimaryKeyIndex
	for _, def := range defs {
		switch def := def.(type) {
		case *tree.PrimaryKeyIndex:
			if len(names) != 0 || def.Name != "" || def.ConstraintSymbol != "" || !def.Empty ||
				def.IndexOption != nil || len(def.KeyParts) == 0 {
				return nil, nil
			}
			for _, part := range def.KeyParts {
				if part.ColName == nil || part.ColName.NumParts != 1 || part.Expr != nil || part.Length != 0 ||
					part.Direction != tree.DefaultDirection {
					return nil, nil
				}
				names = append(names, part.ColName.ColName())
			}
			tablePK = def
		case *tree.ColumnTableDef:
			for _, attr := range def.Attributes {
				switch attr.(type) {
				case *tree.AttributePrimaryKey, *tree.AttributeKey:
					if len(names) != 0 {
						return nil, nil
					}
					names = []string{def.Name.ColName()}
				}
			}
		}
	}
	return names, tablePK
}

func tableDumpV1CollationIndependentType(typ types.T) bool {
	// These domains compare native values or bytes independent of the
	// default text collation.
	return typ.ToType().IsNumeric() || typ == types.T_bool || typ.IsDateRelate() ||
		typ == types.T_uuid || typ == types.T_binary || typ == types.T_varbinary
}

func tableDumpV1CollationIndependent(ctx context.Context, def *plan.TableDef) bool {
	return tableDumpV1CollationIndependentWithPayload(ctx, def, false)
}

func tableDumpV1CollationIndependentWithPayload(ctx context.Context, def *plan.TableDef, verifiedBytewiseText bool) bool {
	expressions := def
	for i, col := range def.Cols {
		if col.Hidden {
			continue
		}
		typ := types.T(col.Typ.Id)
		// These payloads are proved by their storage layout. The expression
		// walk still checks expressions that consume these payloads.
		payload := typ == types.T_json || typ.IsArray() || verifiedBytewiseText && typ == types.T_varchar
		if !tableDumpV1CollationIndependentType(typ) && !payload {
			return false
		}
		if payload && tableDumpDirectNullDefault(col) {
			// SHOW CREATE spells this implicit NULL explicitly. Exclude just
			// this default owner, leaving every other expression visible.
			if expressions == def {
				copy := *def
				copy.Cols = append([]*plan.ColDef(nil), def.Cols...)
				expressions = &copy
			}
			column, defaultValue := *col, *col.Default
			defaultValue.Expr = nil
			column.Default = &defaultValue
			expressions.Cols[i] = &column
		}
	}
	if verifiedBytewiseText {
		for _, check := range def.Checks {
			if check != nil && !tableDumpV1CollationIndependentExpression(check.Check) &&
				!sqlplan.ProveReleasedV1TableDumpBytewiseCheck(ctx, def, check, tableDumpV1CollationIndependentExpression) {
				return false
			}
		}
		// All other owners still use the original expression guard.
		withoutChecks := *expressions
		withoutChecks.Checks = nil
		expressions = &withoutChecks
	}
	err := plan.VisitExpressionsInOwner(expressions, func(expr *plan.Expr) error {
		if !tableDumpV1CollationIndependentExpression(expr) {
			return moerr.NewInvalidInputNoCtx("table expression may depend on collation")
		}
		return nil
	})
	return err == nil
}

func tableDumpV1CollationIndependentExpression(expr *plan.Expr) bool {
	if expr == nil {
		return true
	}
	typ := types.T(expr.Typ.Id)
	if !tableDumpV1CollationIndependentType(typ) && typ != types.T_any && typ != types.T_blob {
		return false
	}
	if fn := expr.GetF(); fn != nil {
		for i, arg := range fn.Args {
			// A decimal literal is represented by a numeric cast from a text
			// token. The cast parses the token without consulting collation.
			if i == 0 && fn.Func.GetObjName() == "cast" && typ.IsDecimal() && arg.GetLit().GetSval() != "" {
				continue
			}
			if !tableDumpV1CollationIndependentExpression(arg) {
				return false
			}
		}
	}
	for _, arg := range expr.GetList().GetList() {
		if !tableDumpV1CollationIndependentExpression(arg) {
			return false
		}
	}
	return tableDumpV1CollationIndependentExpression(expr.GetLit().GetSrc())
}

func validTableDumpSHA256(checksum string) bool {
	if len(checksum) != sha256.Size*2 {
		return false
	}
	_, err := hex.DecodeString(checksum)
	return err == nil
}

func validateReleasedV1TableDump(manifest *tableDumpManifest) error {
	if manifest.Version != tableDumpFormatVersion || manifest.MetadataOnly ||
		len(manifest.BoundExpressions) != 0 || manifest.ExpressionHash != "" ||
		len(manifest.CheckOrdinals) != 0 || manifest.IndexVisibilityRecorded {
		return moerr.NewInvalidInputNoCtx("release-qualified LOAD TABLE requires an original physical v1 table dump")
	}
	for _, relation := range manifest.Relations {
		if relation.LogicalSchemaHash != "" || len(relation.AutoIncrement) != 0 {
			return moerr.NewInvalidInputNoCtx("released v1 table dump contains newer relation metadata")
		}
		for _, item := range relation.Objects {
			if !validTableDumpSHA256(item.SHA256) {
				return moerr.NewInvalidInputNoCtx("released table dump object requires a SHA-256 checksum")
			}
		}
	}
	return nil
}

// Released text can accompany numeric bindings as payload. Any key that
// owns a text column needs a separate proof of its historical encoding.
func tableDumpReleasedV1TextIsPayload(def *plan.TableDef, text map[string]struct{}) bool {
	if def.CollationVersion != 0 || def.KeyFormat != collation.KeyFormatLegacy ||
		(def.DefaultCharset != uint32(types.CharsetLegacy) && !tableDumpReleasedV1DefaultMatches(def)) ||
		def.ClusterBy != nil {
		return false
	}
	for _, name := range def.GetPkey().GetNames() {
		if _, found := text[strings.ToLower(name)]; found {
			return false
		}
	}
	for _, index := range def.Indexes {
		for _, part := range index.GetParts() {
			if _, found := text[strings.ToLower(catalog.ResolveAlias(part))]; found {
				return false
			}
		}
		for _, included := range index.GetIncludedColumns() {
			if _, found := text[strings.ToLower(included)]; found {
				return false
			}
		}
	}
	return true
}

func matchReleasedV1TableDumpSchema(
	ctx context.Context, def *plan.TableDef, manifest *tableDumpManifest,
	resolve sqlplan.LegacyTinyTextTableResolver, mode string,
) (tableDumpSchemaMatch, error) {
	needsIndependentProof := false
	var bytewiseText map[string]struct{}
	for _, col := range def.Cols {
		if col == nil {
			return tableDumpSchemaMatch{}, moerr.NewInvalidInputNoCtx("released v1 table dump has an invalid target column")
		}
		oid := types.T(col.Typ.Id)
		// Released v1 predates the low-precision floating encodings. SET
		// carries text member metadata despite its numeric storage type.
		if col.Typ.Enumvalues == "" && !oid.IsLowPrecisionFloat() {
			if oid.ToType().IsNumeric() || col.Hidden && oid == types.T_Rowid {
				continue
			}
			if !col.Hidden {
				if tableDumpV1CollationIndependentType(oid) {
					needsIndependentProof = true
					continue
				}
				// typeswitch:partial Released v1 writers used only VECF32 and VECF64.
				switch oid {
				case types.T_json, types.T_array_float32, types.T_array_float64:
					needsIndependentProof = true
					continue
				case types.T_varchar:
					if !col.Primary && !col.Typ.PadSpace && sqlplan.IsReleasedV1TableDumpBytewiseVarchar(col.Typ) {
						if bytewiseText == nil {
							bytewiseText = make(map[string]struct{})
						}
						bytewiseText[strings.ToLower(col.Name)] = struct{}{}
						needsIndependentProof = true
						continue
					}
				}
			}
		}
		// Composite keys pack the declared native components into a hidden
		// VARCHAR. The main fingerprint checks those types and key order.
		pk := def.Pkey
		if col.Hidden && col.Primary && oid == types.T_varchar && col.Name == catalog.CPrimaryKeyColName &&
			pk != nil && pk.PkeyColName == col.Name && pk.CompPkeyCol != nil && len(pk.Names) > 1 {
			continue
		}
		return tableDumpSchemaMatch{}, moerr.NewInvalidInputNoCtx("release-qualified LOAD TABLE requires numeric columns, compatible native columns or bytewise VARCHAR payloads")
	}
	hasBytewiseText := len(bytewiseText) != 0
	if hasBytewiseText && !tableDumpReleasedV1TextIsPayload(def, bytewiseText) {
		return tableDumpSchemaMatch{}, moerr.NewInvalidInputNoCtx("release-qualified LOAD TABLE requires a legacy bytewise table default and independently encoded keys for VARCHAR payloads")
	}
	legacyCharset := def.DefaultCharset == uint32(types.CharsetLegacy)
	independent := (needsIndependentProof || legacyCharset) &&
		tableDumpV1CollationIndependentWithPayload(ctx, def, hasBytewiseText)
	if needsIndependentProof && !independent {
		return tableDumpSchemaMatch{}, moerr.NewInvalidInputNoCtx("release-qualified LOAD TABLE requires a collation-independent schema")
	}
	if legacyCharset && independent && !hasBytewiseText {
		// Native layouts can reproduce the released fingerprint independently
		// of the table charset, including targets carried across upgrades.
		fingerprintDef := *def
		fingerprintDef.DefaultCharset = uint32(types.CharsetUTF8)
		def = &fingerprintDef
	}
	if !hasBytewiseText && def.DefaultCharset != uint32(types.CharsetUTF8) {
		return tableDumpSchemaMatch{}, moerr.NewInvalidInputNoCtx("released v1 table dump requires the default table collation")
	}
	hash, err := tableSchemaHashWithOptions(ctx, def, resolve, tableDumpSchemaReleasedV1)
	if err != nil {
		return tableDumpSchemaMatch{}, err
	}
	if hash == manifest.SchemaHash && tableDumpMainRelationHasHash(manifest, hash) {
		return tableDumpSchemaMatch{hash: hash}, nil
	}
	if len(def.Checks) != 0 {
		// Released writers used a different generated name for anonymous
		// CHECK constraints. Verify the full declaration before remapping it.
		format := tableDumpSchemaCurrent
		if hasBytewiseText {
			format = tableDumpSchemaReleasedV1
		}
		return matchTableDumpReleasedSchema(ctx, def, manifest, nil, mode, format)
	}
	return tableDumpSchemaMatch{}, nil
}

// The parser has already verified a self-contained CREATE TABLE. Rewrite
// only its header so the original definitions, literals and options are read
// under the same SQL mode during planning and execution.
func tableDumpTargetSQL(sql, mode, database, table string) string {
	scanner := mysql.NewScannerWithSQLMode(dialect.MYSQL, sql, mysql.ParseSQLModeFlags(mode))
	defer mysql.PutScanner(scanner)
	if tok, _ := scanner.Scan(); tok != mysql.CREATE {
		return ""
	}
	if tok, _ := scanner.Scan(); tok != mysql.TABLE {
		return ""
	}
	for scanner.Pos < len(sql) {
		token, _ := scanner.Scan()
		switch token {
		case '(':
			if !scanner.CommentFlag {
				return "CREATE TABLE " + sqlquote.QualifiedIdent(database, table) + " " + sql[scanner.Pos-1:]
			}
			return ""
		case 0, ';', mysql.LEX_ERROR:
			return ""
		}
	}
	return ""
}

type tableDumpDDLPlanContext struct {
	sqlplan.CompilerContext
	proc *process.Process
	ctx  context.Context
	mode string
	sql  string
}

func (c *tableDumpDDLPlanContext) GetContext() context.Context  { return c.ctx }
func (c *tableDumpDDLPlanContext) GetRootSql() string           { return c.sql }
func (c *tableDumpDDLPlanContext) GetProcess() *process.Process { return c.proc }

func (c *tableDumpDDLPlanContext) ResolveVariable(name string, system, global bool) (any, error) {
	if system && !global && strings.EqualFold(name, "sql_mode") {
		return c.mode, nil
	}
	return c.CompilerContext.ResolveVariable(name, system, global)
}

type tableDumpSchemaMatch struct {
	hash           string
	checkAliases   map[string]string
	released       bool
	randomBytesEra sqlplan.TableDumpV1RandomBytesEra
}

func ordinaryTableDumpSchemaMatch(manifest *tableDumpManifest, hash string) tableDumpSchemaMatch {
	match := tableDumpSchemaMatch{hash: hash}
	if manifest.Version == tableDumpFormatVersion {
		for _, relation := range manifest.Relations {
			if relation.Role == "main" && strings.EqualFold(relation.SourceTable, manifest.SourceTable) &&
				relation.SchemaHash == hash && relation.LogicalSchemaHash == hash {
				// The logical main fingerprint was introduced with the
				// current binder. The v4.2 writer recorded only SchemaHash.
				match.randomBytesEra = sqlplan.TableDumpV1RandomBytesCurrent
				break
			}
		}
	}
	return match
}

// Use the same fingerprint proofs for a proposed CREATE and the live target.
// Compatibility still requires the matching fingerprint on the main relation.
func matchTableDumpMainSchema(
	ctx context.Context, target *plan.TableDef, manifest *tableDumpManifest, hash, mode string,
) (tableDumpSchemaMatch, error) {
	if hash == manifest.SchemaHash && tableDumpMainRelationHasHash(manifest, hash) {
		match := ordinaryTableDumpSchemaMatch(manifest, hash)
		if manifest.Version == tableDumpFormatVersion && match.randomBytesEra == sqlplan.TableDumpV1RandomBytesUnknown &&
			target.DefaultCharset == uint32(types.CharsetLegacy) && tableDumpHasBoundExpressions(target) {
			// An upgraded original can match directly and still carry a
			// separately provable release binding.
			released, err := matchTableDumpReleasedSchema(ctx, target, manifest, nil, mode, tableDumpSchemaCurrent)
			if err != nil {
				return tableDumpSchemaMatch{}, err
			}
			match.randomBytesEra = released.randomBytesEra
		}
		return match, nil
	}
	if len(target.Checks) != 0 {
		names := sqlplan.TableCheckDeclarationNames(ctx, manifest.CreateSQL, manifest.SourceDatabase, manifest.SourceTable)
		match, err := matchTableDumpRenamedChecks(ctx, target, manifest, names, mode)
		if err != nil || match.hash != "" {
			return match, err
		}
	}
	return matchTableDumpReleasedSchema(ctx, target, manifest, nil, mode, tableDumpSchemaCurrent)
}

func matchTableDumpReleasedSchema(
	ctx context.Context, target *plan.TableDef, manifest *tableDumpManifest, aliases map[string]string, mode string, format tableDumpSchemaFormat,
) (tableDumpSchemaMatch, error) {
	if manifest.Version != tableDumpFormatVersion && manifest.Version != tableDumpBoundFormatVersion {
		return tableDumpSchemaMatch{}, nil
	}
	if aliases == nil {
		aliases = make(map[string]string)
	}
	var legacyCollation bool
	hash, err := tableDumpReleasedSchemaHashWithCollationProof(ctx, target, manifest, aliases, mode, &legacyCollation, format)
	if err != nil || hash == "" || hash != manifest.SchemaHash || !tableDumpMainRelationHasHash(manifest, hash) {
		return tableDumpSchemaMatch{}, err
	}
	match := tableDumpSchemaMatch{hash: hash, checkAliases: aliases, released: true}
	if legacyCollation && manifest.Version == tableDumpFormatVersion {
		match.randomBytesEra = sqlplan.TableDumpV1RandomBytesReleased
	}
	return match, nil
}

func createTableDumpTarget(
	ctx context.Context, ses *Session, manifest *tableDumpManifest, dbName, tableName string, verifiedRelease bool,
) (string, error) {
	// Released v1 writers recorded the original CREATE, which could contain
	// integer ZEROFILL even though the stored type had no padding attribute.
	// Limit the old binder to LOAD target creation, including its preflight.
	if manifest.Version == tableDumpFormatVersion {
		ctx = sqlplan.WithTableDumpV1IntegerZerofillReplay(ctx)
	}
	return replayTableDumpTarget(ctx, ses, manifest, dbName, tableName, verifiedRelease, true)
}

// replayTableDumpTarget applies the loader's fingerprint checks and can stop
// before creating anything when used as DUMP's publication preflight.
func replayTableDumpTarget(
	ctx context.Context, ses *Session, manifest *tableDumpManifest, dbName, tableName string, verifiedRelease, createTarget bool,
) (string, error) {
	ctx = sqlplan.WithTableDumpSchemaReplay(ctx, manifest.CheckOrdinals)
	ctx = sqlplan.WithTableDumpRadixReplay(ctx, manifest.Version != tableDumpFormatVersion)
	// The archive's objects are copied as they are, so the target stores
	// every column as the source did. The CREATE TABLE text declares short
	// CHAR / VARCHAR columns but not whether the source stored them as RuneX
	// (the session's map_short_char_type when each was declared, so one table
	// can mix both). The manifest names the RuneX columns; the schema
	// fingerprint, which covers them, proves the recreated layout.
	if len(manifest.RuneColumns) != 0 {
		mode, ok, err := replayTableDumpTargetWithStorage(
			sqlplan.WithShortCharColumnStorage(ctx, manifest.RuneColumns), ses, manifest, dbName, tableName, verifiedRelease, createTarget)
		if err != nil || ok {
			return mode, err
		}
		return "", moerr.NewInvalidInput(ctx, "table dump CREATE TABLE definition does not match its schema fingerprint")
	}
	// No RuneX column is recorded: an archive written before RuneX, or a
	// table without RuneX columns. Every eligible column is then legacy; the
	// all-RuneX attempt is kept for archives written before RuneColumns.
	for _, runes := range [2]bool{true, false} {
		mode, ok, err := replayTableDumpTargetWithStorage(
			sqlplan.WithShortCharStorage(ctx, runes), ses, manifest, dbName, tableName, verifiedRelease, createTarget)
		if err != nil || ok {
			return mode, err
		}
	}
	return "", moerr.NewInvalidInput(ctx, "table dump CREATE TABLE definition does not match its schema fingerprint")
}

// replayTableDumpTargetWithStorage fixes short CHAR / VARCHAR storage in ctx.
// ok is false when no definition matches the schema fingerprint.
func replayTableDumpTargetWithStorage(
	ctx context.Context, ses *Session, manifest *tableDumpManifest, dbName, tableName string, verifiedRelease, createTarget bool,
) (string, bool, error) {
	lower := parserLowerCaseTableNames(ses)
	parent := ses.GetTxnCompileCtx()
	proc := parent.GetProcess().NewViewBindingProcess(ctx)
	defer proc.Free()
	proc.WarningSink = &process.WarningProbe{}
	proc.SetStmtProfile(nil)
	compiler := tableDumpDDLPlanContext{CompilerContext: parent, proc: proc, ctx: ctx}
	// Default folding reads the process resolver as well as the compiler.
	// Isolate both from the restoring session, just as the background CREATE is.
	proc.SetResolveVariableFunc(compiler.ResolveVariable)
	for _, mode := range sqlplan.TableDumpParserModesForOrigin(manifest.CreateSQL) {
		if err := ctx.Err(); err != nil {
			return "", false, err
		}
		node, err := mysql.ParseOneWithSQLMode(ctx, manifest.CreateSQL, lower, mode)
		if err != nil {
			continue
		}
		create, ok := node.(*tree.CreateTable)
		valid := ok && sqlplan.IsTableDumpTargetDefinition(create)
		node.Free()
		if !valid {
			return "", false, moerr.NewInvalidInput(ctx, "table dump requires a self-contained CREATE TABLE definition to create the target")
		}
		sql := tableDumpTargetSQL(manifest.CreateSQL, mode, dbName, tableName)
		if sql == "" {
			continue
		}
		candidate, err := mysql.ParseOneWithSQLMode(ctx, sql, lower, mode)
		if err != nil {
			continue
		}
		compiler.mode, compiler.sql = mode, sql
		proc.GetSessionInfo().SqlMode = mode
		refreshStatementScopedSessionInfoWithSQLMode(mode, proc)
		planned, err := sqlplan.BuildPlan(&compiler, candidate, false, nil)
		candidate.Free()
		if err != nil {
			continue
		}
		def := planned.GetDdl().GetCreateTable().GetTableDef()
		if !canReconstructTableSchema(def) {
			continue
		}
		def.DbName = dbName
		def.Createsql = sql
		var match tableDumpSchemaMatch
		if verifiedRelease {
			match, err = matchReleasedV1TableDumpSchema(ctx, def, manifest, nil, mode)
		} else {
			var hash string
			hash, err = tableSchemaHashWithResolver(ctx, def, nil)
			if err == nil {
				match, err = matchTableDumpMainSchema(ctx, def, manifest, hash, mode)
			}
		}
		if err != nil {
			return "", false, err
		}
		if match.hash == "" && !verifiedRelease && manifest.Version == tableDumpFormatVersion && tableDumpHasBoundExpressions(def) {
			recovered, _, recoverErr := sqlplan.RecoverTableDumpV1Bindings(&compiler, def)
			if recoverErr == nil {
				match.hash, err = tableDumpRecoveredBindingMainHash(ctx, recovered, manifest)
				if err != nil {
					return "", false, err
				}
			}
		}
		if match.hash != "" && !verifiedRelease && manifest.Version == tableDumpFormatVersion && tableDumpHasBoundExpressions(def) {
			// Run the same bounded recovery analysis before CREATE so an unknown-era
			// binding cannot leave a new target or install any physical objects.
			if _, _, recoverErr := sqlplan.RecoverTableDumpV1BindingsForEra(&compiler, def, match.randomBytesEra); recoverErr != nil {
				return "", false, recoverErr
			}
		}
		if match.hash != "" {
			if !createTarget {
				if manifest.Version == tableDumpLegacyBoundFormatVersion || manifest.Version == tableDumpBoundFormatVersion {
					// CREATE planning does not include the engine-owned physical
					// row ID. Reconstruct that independent catalog declaration
					// before applying the reader's strict column/metadata proof.
					if sqlplan.FindColumn(def.Cols, catalog.Row_ID) == nil {
						rowID := sqlplan.MakeRowIdColDef()
						rowID.Typ.Table = def.Name
						rowID.Typ.NotNullable = true
						def.Cols = append(def.Cols, rowID)
					}
					if _, _, err = proveTableDumpBoundTarget(ctx, &compiler, def, manifest, match, mode); err != nil {
						return "", false, err
					}
				}
				return mode, true, nil
			}
			exec := ses.GetShareTxnBackgroundExec(ctx, false)
			defer exec.Close()
			if err := exec.ExecWithSQLMode(ctx, sql, mode); err != nil {
				return "", false, err
			}
			return mode, true, nil
		}
	}
	return "", false, nil
}

// A pre-reconciliation writer could use the visibility recorded on the index
// constraint instead of the effective value in mo_indexes. Only try its hash
// when the target still carries a different persisted visibility.
func tableDumpUsesLegacyIndexVisibility(stored, reconciled *plan.TableDef) bool {
	for i, index := range stored.Indexes {
		old, _ := catalog.GetIndexVisibility(index)
		current, _ := catalog.GetIndexVisibility(reconciled.Indexes[i])
		if old != current {
			return true
		}
	}
	return false
}

func isVerifiedTableDumpRelease(release string) bool {
	switch release {
	case "v4.2.0", "v4.2.1", "v4.2.2", "v4.2.3", "v4.2.4",
		"v4.2.5", "v4.2.6", "v4.2.7", "v4.2.8", "v4.2.9":
		return true
	// These exact published labels share their GA family's physical v1
	// writer, schema fingerprint and supported expression bindings.
	case "v4.2.1-hotfix-20260902", "v4.2.1-hotfix-20260909", "v4.2.1-hotfix-20260916",
		"v4.2.1-hotfix-20261025", "v4.2.1-hotfix-20261026", "v4.2.1-hotfix-20261029", "v4.2.1-hotfix-20261030",
		"v4.2.1-hotfix-20261103", "v4.2.1-hotfix-20261115", "v4.2.1-hotfix-20261117",
		"v4.2.6-hotfix-20261021", "v4.2.6-hotfix-20261025",
		"v4.2.8-hotfix-20261114", "v4.2.8-hotfix-20261119", "v4.2.8-hotfix-20261124":
		return true
	default:
		return false
	}
}

// proveTableDumpBoundTarget applies the loader's complete typed expression
// proof to a target declaration, including during the writer's dry run.
func proveTableDumpBoundTarget(
	ctx context.Context, compiler sqlplan.CompilerContext, targetDef *plan.TableDef, manifest *tableDumpManifest, match tableDumpSchemaMatch, ddlMode string,
) (tableDumpExpressionRestore, bool, error) {
	var releasedPower bool
	restored, err := prepareTableDumpRestoredExpressions(
		targetDef, manifest.BoundExpressions, manifest.ExpressionHash, match.checkAliases, false)
	releasedBindings := false
	if err != nil && manifest.Version == tableDumpBoundFormatVersion {
		// A released schema fingerprint can reflect only an old CHECK name
		// or collation. Use the ordinary expression proof whenever it fits.
		releasedBindings = match.released
		if !releasedBindings && tableDumpNativeCompositePK(targetDef) &&
			tableDumpMainRelationHasHash(manifest, match.hash) {
			sourceDDL := parseTableDumpCreateDeclaration(ctx, manifest.CreateSQL, ddlMode)
			if sourceDDL != nil {
				releasedBindings = sqlplan.MatchesCatalogTableName(&sourceDDL.Table, manifest.SourceDatabase, manifest.SourceTable) &&
					tableDumpMatchesReleasedCompositeShow(ctx, targetDef, sourceDDL)
				sourceDDL.Free()
			}
		}
		if releasedBindings {
			restored, err = prepareTableDumpRestoredExpressions(
				targetDef, manifest.BoundExpressions, manifest.ExpressionHash, match.checkAliases, true)
		}
	}
	if err != nil {
		return tableDumpExpressionRestore{}, false, err
	}
	if manifest.Version == tableDumpBoundFormatVersion && (match.released || releasedBindings || len(targetDef.Indexes) != 0) {
		releasedPower, err = sqlplan.ProveTableDumpReleasedPower(compiler, restored.bindingScope, restored.definition)
		if err != nil {
			return tableDumpExpressionRestore{}, false, err
		}
		if releasedBindings && !releasedPower {
			return tableDumpExpressionRestore{}, false, moerr.NewInvalidInputNoCtx("target table schema does not match table dump")
		}
	} else if _, err = sqlplan.AnalyzeTableDumpBindings(compiler, restored.bindingScope, restored.definition); err != nil {
		return tableDumpExpressionRestore{}, false, err
	}
	return restored, releasedPower, nil
}

func handleLoadTable(ctx context.Context, ses *Session, stmt *tree.LoadTable) (err error) {
	var checksum string
	verifiedRelease := stmt.Source != nil
	if verifiedRelease {
		checksum = stmt.Source.Checksum
		if !isVerifiedTableDumpRelease(stmt.Source.Release) || !validTableDumpSHA256(checksum) {
			return moerr.NewInvalidInputNoCtx("LOAD TABLE requires a supported v4.2 GA release or verified hotfix, with a SHA-256 manifest checksum")
		}
	}
	dbName, tableName, rel, err := getTableForDump(ctx, ses, stmt.Table)
	if err != nil && !moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
		return err
	}
	if rel != nil {
		if err = validateTableDumpSchema(rel.GetTableDef(ctx)); err != nil {
			return err
		}
	}
	dumpFS, closeDumpFS, err := openTableDumpFS(ctx, ses, stmt.Path)
	if err != nil {
		return err
	}
	defer closeDumpFS()
	manifest, err := readTableDumpManifest(ctx, dumpFS, checksum)
	if err != nil {
		return err
	}
	if verifiedRelease {
		if err = validateReleasedV1TableDump(manifest); err != nil {
			return err
		}
	}
	if !manifest.MetadataOnly {
		if _, err = dumpFS.StatFile(ctx, tableDumpReadyName); err != nil {
			return moerr.NewInvalidInputNoCtx("table dump is incomplete: READY marker is missing")
		}
	}
	var ddlMode string
	if rel == nil {
		if ddlMode, err = createTableDumpTarget(ctx, ses, manifest, dbName, tableName, verifiedRelease); err != nil {
			return err
		}
		_, _, rel, err = getTableForDump(ctx, ses, stmt.Table)
		if err != nil {
			return err
		}
	}
	storedTarget := rel.GetTableDef(ctx)
	targetDef := storedTarget
	if len(storedTarget.GetIndexes()) != 0 {
		targetDef, err = sqlplan.TableDefWithIndexVisibility(ses.GetTxnCompileCtx(), rel.GetTableID(ctx), storedTarget)
		if err != nil {
			return err
		}
	}
	targetRefs, err := getTableDumpRelations(ctx, ses, dbName, rel, targetDef)
	if err != nil {
		return err
	}
	if err = validateTableDumpRelations(ctx, targetRefs); err != nil {
		return err
	}
	resolve := tableDumpLegacyTinyTextResolver(ses, dbName, nil)
	matchSchema := func(def *plan.TableDef, hash string) (tableDumpSchemaMatch, error) {
		if verifiedRelease {
			return matchReleasedV1TableDumpSchema(ctx, def, manifest, resolve, ddlMode)
		}
		return matchTableDumpMainSchema(ctx, def, manifest, hash, ddlMode)
	}
	match, err := matchSchema(targetDef, targetRefs[0].SchemaHash)
	if err != nil {
		return err
	}
	if match.hash == "" && !manifest.IndexVisibilityRecorded && tableDumpUsesLegacyIndexVisibility(storedTarget, targetDef) {
		// Keep the effective catalog metadata for LOAD. The old fingerprint
		// is usable only as a witness for an archive written before reconciliation.
		legacyHash, err := tableSchemaHashWithResolver(ctx, storedTarget, resolve)
		if err != nil {
			return err
		}
		match, err = matchSchema(storedTarget, legacyHash)
		if err != nil {
			return err
		}
	}
	if verifiedRelease && match.hash == "" {
		return moerr.NewInvalidInputNoCtx("target table schema does not match table dump")
	}
	var restoredDef *plan.TableDef
	var restoreExpressions bool
	var releasedPower bool
	if manifest.Version == tableDumpFormatVersion && tableDumpHasBoundExpressions(targetDef) {
		if verifiedRelease {
			restoredDef, releasedPower, err = sqlplan.RecoverTableDumpV1BindingsForVerifiedRelease(ses.GetTxnCompileCtx(), targetDef)
		} else {
			restoredDef, releasedPower, err = sqlplan.RecoverTableDumpV1BindingsForEra(
				ses.GetTxnCompileCtx(), targetDef, match.randomBytesEra,
			)
		}
		if err != nil {
			return err
		}
		restoreExpressions = restoredDef != nil
		if match.hash == "" && restoreExpressions {
			match.hash, err = tableDumpRecoveredBindingMainHash(ctx, restoredDef, manifest)
			if err != nil {
				return err
			}
		}
	}
	if match.hash == "" {
		return moerr.NewInvalidInputNoCtx("target table schema does not match table dump")
	}
	targetRefs[0].SchemaHash = match.hash
	targetRefs[0].LogicalSchemaHash = match.hash
	if manifest.Version == tableDumpLegacyBoundFormatVersion || manifest.Version == tableDumpBoundFormatVersion {
		var restored tableDumpExpressionRestore
		restored, releasedPower, err = proveTableDumpBoundTarget(ctx, ses.GetTxnCompileCtx(), targetDef, manifest, match, ddlMode)
		if err != nil {
			return err
		}
		restoredDef, restoreExpressions = restored.definition, restored.changed
	}
	if len(targetRefs) != len(manifest.Relations) {
		return moerr.NewInvalidInputNoCtx("target table index topology does not match table dump")
	}
	targetByKey := make(map[string]tableDumpRelationRef, len(targetRefs))
	for _, ref := range targetRefs {
		key := tableDumpRelationKey(ref.Role, ref.IndexName, ref.IndexAlgoTableType)
		targetByKey[key] = ref
	}

	targetFS, err := GetObjectFSProvider(ses)
	if err != nil {
		return err
	}
	txn := ses.GetTxnHandler().GetTxn()
	workspace := txn.GetWorkspace()
	workspace.SetCloneTxn(txn.Txn().SnapshotTS.PhysicalTime)
	if err = lockTableDumpLoadTargets(ctx, ses, targetRefs, !manifest.MetadataOnly); err != nil {
		return err
	}
	autoRestores := make(map[string][]tableDumpAutoIncrRestore, len(manifest.Relations))
	autoSchemaOffsets := make(map[string]uint64, len(manifest.Relations))
	for _, relationDump := range manifest.Relations {
		key := tableDumpRelationKey(relationDump.Role, relationDump.IndexName, relationDump.IndexAlgoTableType)
		targetRef, ok := targetByKey[key]
		if !ok {
			return moerr.NewInvalidInputNoCtx("target table index topology does not match table dump")
		}
		restores, schemaOffset, validateErr := validateTableDumpAutoIncrementRestore(
			ctx, targetRef.relation, relationDump.AutoIncrement,
		)
		if validateErr != nil {
			return validateErr
		}
		if len(restores) != 0 {
			autoRestores[key] = restores
			autoSchemaOffsets[key] = schemaOffset
		}
	}
	protector, ok := workspace.(cloneFileProtector)
	if !ok {
		return moerr.NewNotSupportedNoCtx("LOAD TABLE reusing existing objects with this transaction workspace")
	}
	var tracker loadFileTracker
	if !manifest.MetadataOnly {
		tracker, ok = workspace.(loadFileTracker)
		if !ok {
			return moerr.NewNotSupportedNoCtx("LOAD TABLE installing objects with this transaction workspace")
		}
	}
	seenRelations := make(map[string]struct{}, len(manifest.Relations))
	seenObjects := make(map[string]struct{})
	var totalBlocks uint64
	for _, relationDump := range manifest.Relations {
		key := tableDumpRelationKey(relationDump.Role, relationDump.IndexName, relationDump.IndexAlgoTableType)
		if _, ok := seenRelations[key]; ok {
			return moerr.NewInvalidInputNoCtx("duplicate relation in table dump")
		}
		seenRelations[key] = struct{}{}
		targetRef, ok := targetByKey[key]
		if !ok {
			return moerr.NewInvalidInputNoCtx("target table index topology does not match table dump")
		}
		matches := tableDumpRelationSchemaMatches(targetRef.tableDumpRelation, relationDump)
		if relationDump.Role == "index" && (releasedPower || verifiedRelease || !matches) {
			matches, err = tableDumpReleasedIndexSchemaMatches(
				ctx, targetDef, targetRef.relation.GetTableDef(ctx), targetRef.tableDumpRelation, relationDump, manifest.Version)
			if err != nil {
				return err
			}
		}
		if !matches {
			return moerr.NewInvalidInputNoCtx("target table index topology does not match table dump")
		}
		existingRows, err := targetRef.relation.Rows(ctx)
		if err != nil {
			return err
		}
		if existingRows != 0 {
			return moerr.NewInvalidInputNoCtxf("target relation %s must be empty", targetRef.relation.GetTableName())
		}
		for _, item := range relationDump.Objects {
			if len(item.Stats) != objectio.ObjectStatsLen {
				return moerr.NewInvalidInputNoCtxf("invalid object stats for %s", item.Name)
			}
			stats := objectio.ObjectStats(item.Stats)
			if stats.GetAppendable() || stats.ObjectName().String() != item.Name {
				return moerr.NewInvalidInputNoCtxf("invalid immutable object metadata for %s", item.Name)
			}
			totalBlocks += uint64(stats.BlkCnt())
			if totalBlocks > tableDumpMaxBlocks {
				return moerr.NewInvalidInputNoCtxf("table dump contains more than %d blocks", tableDumpMaxBlocks)
			}
			if manifest.MetadataOnly {
				if item.FixturePath != "" {
					return moerr.NewInvalidInputNoCtxf("metadata-only object %s contains a fixture path", item.Name)
				}
			} else if item.FixturePath != path.Join("objects", item.Name) || item.Size < 0 || item.SHA256 == "" {
				return moerr.NewInvalidInputNoCtxf("object %s is missing file metadata", item.Name)
			}
			if _, ok := seenObjects[item.Name]; ok {
				return moerr.NewInvalidInputNoCtxf("duplicate object %s in table dump", item.Name)
			}
			seenObjects[item.Name] = struct{}{}
			if manifest.MetadataOnly {
				if _, err = targetFS.StatFile(ctx, item.Name); err != nil {
					return moerr.NewInvalidInputNoCtxf("metadata-only object %s is not present in target storage", item.Name)
				}
			}
		}
	}
	if restoreExpressions {
		if err = sqlplan.RequirePersistedExpressionProtocol(ctx, ses.GetProc(), restoredDef); err != nil {
			return err
		}
		creator, owner, createdTime, ownerErr := tableDumpTargetOwnership(ctx, ses, targetDef.TblId)
		if ownerErr != nil {
			return ownerErr
		}
		if err = rel.AlterTable(ctx, nil, []*api.AlterTableReq{
			api.NewGuardedReplaceDefReq(
				targetDef.DbId, targetDef.TblId, targetDef.Version,
				creator, owner, createdTime, restoredDef),
		}); err != nil {
			return err
		}
	}
	sharedObjects := make([]string, 0)
	for _, relationDump := range manifest.Relations {
		for _, item := range relationDump.Objects {
			// Object creation has no cross-CN ownership token. Protect every
			// installed or reused name from transaction rollback and let the
			// reference-aware object GC reclaim files left by a failed LOAD.
			sharedObjects = append(sharedObjects, item.Name)
		}
		if len(sharedObjects) != 0 {
			protector.ProtectCloneFiles(sharedObjects...)
			sharedObjects = sharedObjects[:0]
		}
		if !manifest.MetadataOnly {
			if err = installTableDumpObjects(ctx, dumpFS, targetFS, relationDump.Objects, func(name string) {
				tracker.TrackLoadFiles(name)
			}, stmt.Source != nil); err != nil {
				return err
			}
		}
		// LOAD TABLE is an administrator-only restore operation, and its manifest
		// is produced by DUMP TABLE. Reopening every copied object to duplicate
		// the manifest's physical metadata makes load time proportional to the
		// object count and defeats provider-side CopyObject. Manifest validation,
		// bounded block counts, and copy/size checks are sufficient here.
	}
	for _, relationDump := range manifest.Relations {
		key := tableDumpRelationKey(relationDump.Role, relationDump.IndexName, relationDump.IndexAlgoTableType)
		_, submitErr := submitTableDumpObjects(
			ctx, targetByKey[key].relation, relationDump.Objects, ses.GetMemPool(),
		)
		if submitErr != nil {
			err = submitErr
			return err
		}
	}
	resetTables := make([]uint64, 0, len(autoRestores))
	defer func() {
		if err == nil || len(resetTables) == 0 {
			return
		}
		cleanupCtx := context.WithoutCancel(ctx)
		for _, tableID := range resetTables {
			_ = ses.GetProc().GetIncrService().DiscardOffsetReset(
				cleanupCtx, tableID, ses.GetProc().GetTxnOperator(),
			)
		}
	}()
	for _, relationDump := range manifest.Relations {
		key := tableDumpRelationKey(relationDump.Role, relationDump.IndexName, relationDump.IndexAlgoTableType)
		restores := autoRestores[key]
		installed, restoreErr := applyTableDumpAutoIncrementRestore(
			ctx, ses, targetByKey[key].relation, restores, autoSchemaOffsets[key],
		)
		if installed {
			resetTables = append(resetTables, targetByKey[key].relation.GetTableID(ctx))
		}
		if restoreErr != nil {
			err = restoreErr
			return err
		}
	}
	return nil
}
