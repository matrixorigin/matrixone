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
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"io"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/lockop"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"golang.org/x/sync/errgroup"
)

const (
	tableDumpFormatVersion = 1
	// Main already uses versions 2 and 3 for bound-table dump formats.
	tableDumpDomainVersion = 4
	tableDumpManifestName  = "manifest.json"
	tableDumpReadyName     = "READY"
	tableDumpMaxManifest   = 64 << 20
	tableDumpMaxRelations  = 4_096
	tableDumpMaxObjects    = 250_000
	tableDumpMaxBlocks     = 1_000_000

	// Keep LOAD object installation separate from real catalog table locks.
	// The high synthetic table ID follows the existing user-level-lock
	// namespace and serializes installs until the owning transaction ends.
	tableDumpObjectInstallLockTableID uint64 = (1 << 62) + 1
)

type tableDumpManifest struct {
	Version             int                 `json:"version"`
	SourceDatabase      string              `json:"source_database"`
	SourceTable         string              `json:"source_table"`
	CreateSQL           string              `json:"create_sql,omitempty"`
	SchemaHash          string              `json:"schema_hash"`
	ExpressionSemantics string              `json:"expression_semantics,omitempty"`
	MetadataOnly        bool                `json:"metadata_only"`
	Relations           []tableDumpRelation `json:"relations"`
}

type tableDumpRelation struct {
	Role               string            `json:"role"`
	IndexName          string            `json:"index_name,omitempty"`
	IndexAlgoTableType string            `json:"index_algo_table_type,omitempty"`
	SourceTable        string            `json:"source_table"`
	SchemaHash         string            `json:"schema_hash"`
	Objects            []tableDumpObject `json:"objects"`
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
		return fileservice.SubPath(etlFS, root), func() { etlFS.Close(ctx) }, nil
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
		return "", "", nil, err
	}
	return dbName, tableName, rel, nil
}

func tableDumpRelationKey(role, indexName, indexAlgoTableType string) string {
	return role + "\x00" + indexName + "\x00" + indexAlgoTableType
}

func getTableDumpRelations(
	ctx context.Context,
	ses *Session,
	dbName string,
	master engine.Relation,
	version int,
) ([]tableDumpRelationRef, error) {
	def := master.GetTableDef(ctx)
	if def == nil {
		return nil, moerr.NewInternalErrorNoCtx("table definition is unavailable")
	}
	db, err := ses.GetTxnHandler().GetStorage().Database(ctx, dbName, ses.GetTxnHandler().GetTxn())
	if err != nil {
		return nil, err
	}
	masterHash, err := tableSchemaHashForVersion(def, version)
	if err != nil {
		return nil, err
	}
	refs := []tableDumpRelationRef{{
		tableDumpRelation: tableDumpRelation{
			Role: "main", SourceTable: master.GetTableName(), SchemaHash: masterHash,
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
		indexHash, err := tableSchemaHashForVersion(indexRel.GetTableDef(ctx), version)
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
			},
			relation: indexRel,
		})
	}
	return refs, nil
}

// Version 1 predates ENUM/SET assignment identities. Version 4 supplements
// its schema hash with each ordered domain and collation.
func tableSchemaHashForVersion(def *plan.TableDef, version int) (string, error) {
	legacy, err := tableSchemaHash(def)
	if err != nil {
		return "", err
	}
	profile, legacyCompatible, err := tableDumpExpressionSemantics(def)
	if err != nil {
		return "", err
	}
	if !legacyCompatible {
		// Released readers ignore the profile but verify both schema hashes.
		semanticHash := sha256.Sum256([]byte("matrixone-table-dump-expressions\x00" + profile + "\x00" + legacy))
		legacy = hex.EncodeToString(semanticHash[:])
	}
	if version == tableDumpFormatVersion {
		return legacy, nil
	}
	if version != tableDumpDomainVersion {
		return "", moerr.NewInvalidInputNoCtxf("unsupported table dump format version %d", version)
	}
	hash := sha256.New()
	_, _ = hash.Write([]byte("matrixone-table-dump-v4\x00"))
	_, _ = hash.Write([]byte(legacy))
	var length [8]byte
	writeUint := func(n uint64) {
		binary.BigEndian.PutUint64(length[:], n)
		_, _ = hash.Write(length[:])
	}
	for i, col := range def.Cols {
		if col == nil {
			continue
		}
		isEnum := col.Typ.Id == int32(types.T_enum)
		isSet := types.IsSetType(types.T(col.Typ.Id), col.Typ.Enumvalues, col.Typ.EnumCollation)
		if !isEnum && !isSet {
			continue
		}
		if err := types.ValidateEnumCollation(col.Typ.EnumCollation); err != nil {
			return "", err
		}
		var members []string
		if isEnum {
			members, err = types.DecodeEnumMembers(col.Typ.Enumvalues, col.Typ.EnumEncoding)
		} else {
			members, err = types.NormalizeSetValues(strings.Split(col.Typ.Enumvalues, ","), col.Typ.EnumCollation)
		}
		if err != nil {
			return "", err
		}
		writeUint(uint64(i))
		writeUint(uint64(col.Typ.EnumCollation))
		writeUint(uint64(len(members)))
		for _, member := range members {
			writeUint(uint64(len(member)))
			_, _ = hash.Write([]byte(member))
		}
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func tableDumpVersion(def *plan.TableDef) int {
	for _, col := range def.Cols {
		if col != nil && col.Typ.EnumCollation != types.EnumCollationLegacy &&
			(col.Typ.Id == int32(types.T_enum) || types.IsSetType(types.T(col.Typ.Id), col.Typ.Enumvalues, col.Typ.EnumCollation)) {
			return tableDumpDomainVersion
		}
	}
	return tableDumpFormatVersion
}

// The profile records executable bindings in argument order without catalog
// or query-local IDs. The schema hash also retains the declared SQL.
func tableDumpExpressionSemantics(def *plan.TableDef) (signature string, legacyCompatible bool, err error) {
	ordinals := make([]int32, len(def.Cols))
	var visible int32
	for i, col := range def.Cols {
		ordinals[i] = -1
		if col != nil && !col.Hidden && col.Name != catalog.Row_ID {
			ordinals[i] = visible
			visible++
		}
	}
	legacyCompatible = true
	hash := sha256.New()
	hasExpressions := false
	generatedRefs := make([]bool, len(def.Cols))
	var checkOrigin string
	var quotedCheckRefs map[string]struct{}
	var normalize func(*plan.Expr, byte) (*plan.Expr, error)
	normalize = func(expr *plan.Expr, kind byte) (*plan.Expr, error) {
		if expr == nil {
			return nil, moerr.NewInvalidInputNoCtx("missing table dump expression binding")
		}
		typ := expr.Typ
		out := &plan.Expr{Typ: plan.Type{
			Id: typ.Id, Width: typ.Width, Scale: typ.Scale,
			Enumvalues: typ.Enumvalues, EnumEncoding: typ.EnumEncoding, EnumCollation: typ.EnumCollation,
			CollationCoercibility: typ.CollationCoercibility, CollationCoercibilitySet: typ.CollationCoercibilitySet,
		}}
		switch node := expr.Expr.(type) {
		case *plan.Expr_Col:
			pos := node.Col.GetColPos()
			if node.Col == nil || node.Col.RelPos != 0 || pos < 0 || int(pos) >= len(ordinals) || ordinals[pos] < 0 {
				return nil, moerr.NewInvalidInputNoCtx("invalid column in table dump expression binding")
			}
			if kind == 'g' {
				generatedRefs[pos] = true
			} else if name := def.Cols[pos].GetOriginCaseName(); legacyCompatible && !tableDumpLegacyIdentifier(name) {
				// Released CHECK SQL quotes identifiers. Require that spelling
				// for each unsafe reference in an archive without a profile.
				if quotedCheckRefs == nil {
					quotedCheckRefs = tableDumpQuotedIdentifiers(checkOrigin)
				}
				if _, quoted := quotedCheckRefs[strings.ToLower(name)]; !quoted {
					legacyCompatible = false
				}
			}
			out.Expr = &plan.Expr_Col{Col: &plan.ColRef{ColPos: ordinals[pos]}}
		case *plan.Expr_Lit:
			lit := node.Lit
			if lit == nil {
				return nil, moerr.NewInvalidInputNoCtx("missing literal in table dump expression binding")
			}
			out.Expr = &plan.Expr_Lit{Lit: &plan.Literal{
				Isnull: lit.Isnull, Value: lit.Value, IsBin: lit.IsBin, RuntimeParameterKind: lit.RuntimeParameterKind,
			}}
		case *plan.Expr_F:
			if node.F.GetFunc() == nil {
				return nil, moerr.NewInvalidInputNoCtx("missing function in table dump expression binding")
			}
			id := node.F.Func.Obj
			fid, _ := function.DecodeOverloadID(id)
			if fid == function.CONVERT_TZ && typ.Id == int32(types.T_datetime) ||
				fid == function.STR_TO_DATE && (len(node.F.Args) != 3 || !node.F.Args[2].GetLit().GetIsnull()) ||
				function.IsFullPrecisionTemporalComparison(id) &&
					!tableDumpLegacyTemporalComparisonCompatible(fid, node.F.Args) {
				legacyCompatible = false
			}
			fn := &plan.Function{Func: &plan.ObjectRef{Obj: id}, Args: make([]*plan.Expr, len(node.F.Args))}
			for i, arg := range node.F.Args {
				bound, err := normalize(arg, kind)
				if err != nil {
					return nil, err
				}
				fn.Args[i] = bound
			}
			out.Expr = &plan.Expr_F{F: fn}
		case *plan.Expr_List:
			items := make([]*plan.Expr, len(node.List.List))
			for i, item := range node.List.List {
				bound, err := normalize(item, kind)
				if err != nil {
					return nil, err
				}
				items[i] = bound
			}
			out.Expr = &plan.Expr_List{List: &plan.ExprList{List: items}}
		case *plan.Expr_T:
			// CAST stores its semantic target in Expr.Typ.
			out.Expr = &plan.Expr_T{T: &plan.TargetType{}}
		case *plan.Expr_Vec, *plan.Expr_Max:
			out.Expr = expr.Expr
		default:
			return nil, moerr.NewInvalidInputNoCtx("unsupported table dump expression binding")
		}
		return out, nil
	}
	writeExpr := func(kind byte, ordinal int32, expr *plan.Expr) error {
		bound, err := normalize(expr, kind)
		if err != nil {
			return err
		}
		data, err := bound.Marshal()
		if err != nil {
			return err
		}
		var frame [13]byte
		frame[0] = kind
		binary.BigEndian.PutUint32(frame[1:5], uint32(ordinal))
		binary.BigEndian.PutUint64(frame[5:], uint64(len(data)))
		_, _ = hash.Write(frame[:])
		_, _ = hash.Write(data)
		hasExpressions = true
		return nil
	}
	var generatedOrigins []string
	for i, col := range def.Cols {
		if gen := col.GetGeneratedCol(); gen != nil && ordinals[i] >= 0 {
			generatedOrigins = append(generatedOrigins, gen.OriginString)
			if err := writeExpr('g', ordinals[i], gen.Expr); err != nil {
				return "", false, err
			}
		}
	}
	for i, check := range def.Checks {
		checkOrigin = check.GetOriginSql()
		quotedCheckRefs = nil
		if err := writeExpr('c', int32(i), check.GetCheck()); err != nil {
			return "", false, err
		}
	}
	if !hasExpressions {
		return "", true, nil
	}
	if legacyCompatible && len(generatedOrigins) > 0 {
		legacyCompatible = !tableDumpAmbiguousGeneratedOrigins(def, ordinals, generatedRefs, generatedOrigins)
	}
	return "v2:" + hex.EncodeToString(hash.Sum(nil)), legacyCompatible, nil
}

func tableDumpCastSource(expr *plan.Expr) (*plan.Expr, bool) {
	fn := expr.GetF()
	if fn == nil || fn.GetFunc() == nil || len(fn.Args) != 2 {
		return nil, false
	}
	fid, _ := function.DecodeOverloadID(fn.Func.Obj)
	if fid != function.CAST {
		return nil, false
	}
	return fn.Args[0], true
}

func tableDumpLosslessTemporalLiteral(expr *plan.Expr, domain types.T, scale int32) bool {
	lit := expr.GetLit()
	if lit == nil {
		return false
	}
	if lit.Isnull {
		return true
	}
	switch domain {
	case types.T_datetime:
		v, ok := lit.Value.(*plan.Literal_Datetimeval)
		if !ok {
			return false
		}
		dt := types.Datetime(v.Datetimeval)
		return dt >= 0 && dt.TruncateToScale(scale) == dt && dt.TruncateToScaleWithoutRounding(scale) == dt
	case types.T_timestamp:
		v, ok := lit.Value.(*plan.Literal_Timestampval)
		if !ok {
			return false
		}
		ts := types.Timestamp(v.Timestampval)
		return ts >= 0 && ts.TruncateToScale(scale) == ts && ts.TruncateToScaleWithoutRounding(scale) == ts
	default:
		return false
	}
}

func tableDumpLosslessTextTemporalLiteral(src *plan.Expr, scale int32) bool {
	lit := src.GetLit()
	if lit == nil {
		return false
	}
	if lit.Isnull {
		return true
	}
	sval, ok := lit.Value.(*plan.Literal_Sval)
	if !ok {
		return false
	}
	full, err := types.ParseDatetime(sval.Sval, 6)
	if err != nil {
		return false
	}
	narrow, err := types.ParseDatetime(sval.Sval, scale)
	return err == nil && full == narrow
}

func tableDumpKnownNonNullTemporalArg(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	if lit := expr.GetLit(); lit != nil {
		if lit.Isnull {
			return false
		}
		switch v := lit.Value.(type) {
		case *plan.Literal_Datetimeval:
			return types.Datetime(v.Datetimeval) != types.ZeroDatetime
		case *plan.Literal_Timestampval:
			return types.Timestamp(v.Timestampval) != types.ZeroTimestamp
		case *plan.Literal_Dateval:
			return types.Date(v.Dateval) != types.ZeroDate
		default:
			return true
		}
	}
	src, isCast := tableDumpCastSource(expr)
	if !isCast {
		return false
	}
	lit := src.GetLit()
	if lit == nil || lit.Isnull {
		return false
	}
	sval, ok := lit.Value.(*plan.Literal_Sval)
	if !ok {
		return false
	}
	// Zero dates can convert to NULL under strict NO_ZERO_DATE, which changes
	// three-valued BETWEEN outcomes against values outside the other bound.
	dt, err := types.ParseDatetime(sval.Sval, 6)
	return err == nil && dt != types.ZeroDatetime
}

// tableDumpLegacyTemporalComparisonCompatible reports whether a freshly bound
// slot-2 temporal comparison has identical runtime semantics to v4.2.9 slot 0.
// It fails closed whenever fractional precision, cross-type rounding, or
// three-valued BETWEEN NULL propagation could diverge.
func tableDumpLegacyTemporalComparisonCompatible(fid int32, args []*plan.Expr) bool {
	if fid == function.BETWEEN {
		if len(args) != 3 {
			return false
		}
		if !tableDumpKnownNonNullTemporalArg(args[1]) || !tableDumpKnownNonNullTemporalArg(args[2]) {
			return false
		}
	} else if len(args) != 2 {
		return false
	}

	domain := types.T(args[0].Typ.Id)
	if domain != types.T_datetime && domain != types.T_timestamp {
		return false
	}
	baseScale := int32(-1)
	for _, arg := range args {
		if arg == nil || types.T(arg.Typ.Id) != domain {
			return false
		}
		if src, isCast := tableDumpCastSource(arg); isCast {
			srcOid := types.T(src.Typ.Id)
			if srcOid.IsMySQLString() || srcOid == types.T_any {
				continue
			}
			if domain == types.T_timestamp && srcOid == types.T_datetime {
				return false
			}
		}
		if baseScale < 0 || arg.Typ.Scale < baseScale {
			baseScale = arg.Typ.Scale
		}
	}
	if baseScale < 0 || baseScale > 6 {
		return false
	}
	for _, arg := range args {
		src, isCast := tableDumpCastSource(arg)
		if !isCast {
			if arg.Typ.Scale > baseScale && !tableDumpLosslessTemporalLiteral(arg, domain, baseScale) {
				return false
			}
			continue
		}
		srcOid := types.T(src.Typ.Id)
		if !srcOid.IsMySQLString() && srcOid != types.T_any {
			continue
		}
		if baseScale == 6 {
			continue
		}
		if !tableDumpLosslessTextTemporalLiteral(src, baseScale) {
			return false
		}
	}
	return true
}

type tableDumpSQLToken struct {
	kind       int
	text       string
	start, end int
}

func tableDumpSQLTokens(sql string) (tokens []tableDumpSQLToken, complete bool) {
	scanner := mysql.NewScanner(dialect.MYSQL, sql)
	defer mysql.PutScanner(scanner)
	for {
		kind, text := scanner.Scan()
		if kind == 0 || kind == mysql.LEX_ERROR {
			return tokens, kind == 0
		}
		tokens = append(tokens, tableDumpSQLToken{kind, text, scanner.PrePos, scanner.Pos})
	}
}

func tableDumpQuotedIdentifiers(sql string) map[string]struct{} {
	quoted := make(map[string]struct{})
	tokens, complete := tableDumpSQLTokens(sql)
	if complete {
		for _, token := range tokens {
			if token.kind == mysql.QUOTE_ID {
				quoted[strings.ToLower(token.text)] = struct{}{}
			}
		}
	}
	return quoted
}

// A release hash could confuse a quoted column with a literal or operator
// sequence. Check both bound references (including repaired, quoted origins)
// and complete tokens in the saved expression (including literal targets).
func tableDumpAmbiguousGeneratedOrigins(def *plan.TableDef, ordinals []int32, refs []bool, origins []string) bool {
	var expressions [][]tableDumpSQLToken
	for i, col := range def.Cols {
		if ordinals[i] < 0 || tableDumpUnambiguousLegacyIdentifier(col.GetOriginCaseName()) {
			continue
		}
		if refs[i] {
			return true
		}
		name, complete := tableDumpSQLTokens(col.GetOriginCaseName())
		if !complete || len(name) == 0 {
			continue
		}
		if expressions == nil {
			expressions = make([][]tableDumpSQLToken, len(origins))
			for j, origin := range origins {
				expressions[j], _ = tableDumpSQLTokens(origin)
			}
		}
		for i, expr := range expressions {
			for j := 0; j+len(name) <= len(expr); j++ {
				span := expr[j : j+len(name)]
				if slices.EqualFunc(name, span, func(a, b tableDumpSQLToken) bool {
					return a.kind == b.kind && strings.EqualFold(a.text, b.text)
				}) && tableDumpCanReferenceColumn(origins[i], span, col.GetOriginCaseName()) {
					return true
				}
			}
		}
	}
	return false
}

// The historical formatter could leave a column name bare in an operand
// position. Let the parser distinguish those positions from type parameters
// such as the width in CAST(id AS CHAR(1)).
func tableDumpCanReferenceColumn(origin string, span []tableDumpSQLToken, name string) bool {
	start, end := span[0].start, span[len(span)-1].end
	if start < 0 || end > len(origin) || start >= end {
		return true
	}
	parse := func(expr string) bool {
		stmt, err := mysql.ParseOne(context.Background(), "select ("+expr+")", 1)
		if err != nil {
			return false
		}
		stmt.Free()
		return true
	}
	if parse(origin[:start] + " " + sqlquote.Ident(name) + " " + origin[end:]) {
		return true
	}
	// An unparseable released origin cannot disprove an ambiguity.
	return !parse(origin)
}

// A blank between two ordinary identifier tokens cannot belong to a SQL
// expression without quotes. Other unsafe spellings (such as a numeric name)
// need the bound profile, even if the destination expression uses a literal.
func tableDumpUnambiguousLegacyIdentifier(name string) bool {
	if tableDumpLegacyIdentifier(name) {
		return true
	}
	parts := strings.Split(name, " ")
	if len(parts) < 2 {
		return false
	}
	if stmt, err := mysql.ParseOne(context.Background(), "select ("+name+")", 1); err == nil {
		stmt.Free()
		return false
	}
	for _, part := range parts {
		if !tableDumpLegacyIdentifier(part) {
			return false
		}
	}
	return true
}

func tableDumpLegacyIdentifier(name string) bool {
	stmt, err := mysql.ParseOne(context.Background(), "select ("+name+")", 1)
	if err != nil {
		return false
	}
	defer stmt.Free()
	sel, ok := stmt.(*tree.Select)
	if !ok {
		return false
	}
	clause, ok := sel.Select.(*tree.SelectClause)
	if !ok || len(clause.Exprs) != 1 {
		return false
	}
	paren, ok := clause.Exprs[0].Expr.(*tree.ParenExpr)
	if !ok {
		return false
	}
	ref, ok := paren.Expr.(*tree.UnresolvedName)
	return ok && ref.NumParts == 1 && !ref.Star && ref.ColNameOrigin() == name
}

func validateTableDumpExpressionBindings(def *plan.TableDef, manifestProfile string) error {
	profile, legacyCompatible, err := tableDumpExpressionSemantics(def)
	if err != nil {
		return err
	}
	if manifestProfile == "" && legacyCompatible || manifestProfile != "" && manifestProfile == profile {
		return nil
	}
	return moerr.NewInvalidInputNoCtx("target table expression bindings do not match table dump")
}

func validateTableDumpTarget(def *plan.TableDef, manifest *tableDumpManifest) error {
	if err := validateTableDumpExpressionBindings(def, manifest.ExpressionSemantics); err != nil {
		return err
	}
	targetHash, err := tableSchemaHashForVersion(def, manifest.Version)
	if err != nil {
		return err
	}
	if targetHash == manifest.SchemaHash {
		return nil
	}
	// A rebuilt table may keep its bound tree but repair the spelling that the
	// release hashed. For profiled dumps, also accept the repaired spelling
	// when restoring to an upgraded table that still has the released origin.
	for _, legacy := range []bool{true, false} {
		if !legacy && manifest.ExpressionSemantics == "" {
			break
		}
		alternate, err := sqlplan.GeneratedOriginsForSchemaHash(context.Background(), def, legacy)
		if err != nil {
			return err
		}
		hash, err := tableSchemaHashForVersion(alternate, manifest.Version)
		if err != nil {
			return err
		}
		if hash == manifest.SchemaHash {
			return nil
		}
	}
	return moerr.NewInvalidInputNoCtx("target table schema does not match table dump")
}

func tableSchemaHash(def *plan.TableDef) (string, error) {
	if def == nil {
		return "", moerr.NewInternalErrorNoCtx("table definition is unavailable")
	}
	// For ordinary tables, reconstruct the DDL from the expanded TableDef. This
	// makes CREATE TABLE ... LIKE ... compare equal to an equivalent explicit
	// CREATE TABLE statement stored by another cluster.
	canReconstruct := def.TableType != catalog.SystemClusterRel &&
		def.TableType != catalog.SystemExternalRel &&
		def.Partition == nil && len(def.Fkeys) == 0 && def.ViewSql == nil && def.TblFunc == nil
	for _, col := range def.Cols {
		canReconstruct = canReconstruct && col != nil && col.Default != nil
	}
	if canReconstruct {
		clone := *def
		clone.Name = "__table_dump_target__"
		clone.DbName = ""
		clone.Createsql = ""
		canonical, err := sqlplan.ConstructCreateTableSQLForSchemaHash(&clone)
		if err != nil {
			return "", moerr.NewInternalErrorNoCtxf("cannot reconstruct table schema: %v", err)
		}
		sum := sha256.Sum256([]byte(canonical))
		return hex.EncodeToString(sum[:]), nil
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
		normalized := tree.StringWithOpts(create, dialect.MYSQL, tree.WithLegacyCheckConstraintNames())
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
	clone.LogicalId = 0
	clone.OriginalName = ""
	// These fields were not present in the v1 schema fingerprint.
	clone.DefaultCharset = 0
	clone.EnumUnsupportedDefault = nil
	data, err := clone.Marshal()
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func validateTableDumpSchema(def *plan.TableDef, version int) error {
	if def == nil {
		return moerr.NewInternalErrorNoCtx("table definition is unavailable")
	}
	if def.IsTemporary {
		return moerr.NewNotSupportedNoCtx("DUMP TABLE and LOAD TABLE with temporary tables")
	}
	switch def.TableType {
	case catalog.SystemExternalRel, catalog.SystemSourceRel:
		return moerr.NewNotSupportedNoCtx("DUMP TABLE and LOAD TABLE with external or source tables")
	case catalog.SystemViewRel:
		return moerr.NewNotSupportedNoCtx("DUMP TABLE and LOAD TABLE with views")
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
	for _, col := range def.Cols {
		if col == nil {
			continue
		}
		if col.Typ.AutoIncr {
			return moerr.NewNotSupportedNoCtx("DUMP TABLE and LOAD TABLE with auto-increment columns")
		}
		// A v1 archive has no reliable fingerprint for tagged assignment identities.
		if version == tableDumpFormatVersion && col.Typ.EnumCollation != types.EnumCollationLegacy {
			if col.Typ.Id == int32(types.T_enum) {
				return moerr.NewNotSupportedNoCtx("DUMP TABLE and LOAD TABLE with explicit ENUM collation")
			}
			if types.IsSetType(types.T(col.Typ.Id), col.Typ.Enumvalues, col.Typ.EnumCollation) {
				return moerr.NewNotSupportedNoCtx("DUMP TABLE and LOAD TABLE with explicit SET collation")
			}
		}
	}
	if len(def.Fkeys) != 0 || len(def.RefChildTbls) != 0 {
		return moerr.NewNotSupportedNoCtx("DUMP TABLE and LOAD TABLE with foreign key constraints")
	}
	return nil
}

func validateTableDumpRelations(ctx context.Context, refs []tableDumpRelationRef, version int) error {
	for _, ref := range refs {
		if err := validateTableDumpSchema(ref.relation.GetTableDef(ctx), version); err != nil {
			return err
		}
	}
	return nil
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
	return fs.Write(ctx, fileservice.IOVector{
		FilePath: name,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(data)), ReaderForWrite: bytes.NewReader(data)}},
	})
}

func readTableDumpManifest(ctx context.Context, fs fileservice.FileService) (*tableDumpManifest, error) {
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
	manifest, err := decodeTableDumpManifest(vec.Entries[0].Data)
	if err != nil {
		return nil, moerr.NewInvalidInputNoCtxf("invalid table dump manifest: %v", err)
	}
	if manifest.Version != tableDumpFormatVersion && manifest.Version != tableDumpDomainVersion {
		return nil, moerr.NewInvalidInputNoCtxf("unsupported table dump format version %d", manifest.Version)
	}
	return manifest, nil
}

func decodeTableDumpManifest(data []byte) (*tableDumpManifest, error) {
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
		case "expression_semantics":
			err = decoder.Decode(&manifest.ExpressionSemantics)
		case "metadata_only":
			err = decoder.Decode(&manifest.MetadataOnly)
		case "relations":
			manifest.Relations, err = decodeTableDumpRelations(decoder, &relationCount, &objectCount)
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

func decodeTableDumpRelations(decoder *json.Decoder, relationCount, objectCount *int) ([]tableDumpRelation, error) {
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
		relation, err := decodeTableDumpRelation(decoder, objectCount)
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

func decodeTableDumpRelation(decoder *json.Decoder, objectCount *int) (tableDumpRelation, error) {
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
	dataBatch := colexec.AllocCNS3ResultBat(false)
	defer dataBatch.Clean(mp)
	tombstoneBatch := colexec.AllocCNS3ResultBat(true)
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
	if def == nil {
		return moerr.NewInternalErrorNoCtx("table definition is unavailable")
	}
	version := tableDumpVersion(def)
	if err = validateTableDumpSchema(def, version); err != nil {
		return err
	}
	refs, err := getTableDumpRelations(ctx, ses, dbName, rel, version)
	if err != nil {
		return err
	}
	if err = validateTableDumpRelations(ctx, refs, version); err != nil {
		return err
	}

	profile, _, err := tableDumpExpressionSemantics(def)
	if err != nil {
		return err
	}
	manifest := &tableDumpManifest{
		Version: version, SourceDatabase: dbName, SourceTable: tableName,
		CreateSQL: def.Createsql, SchemaHash: refs[0].SchemaHash, MetadataOnly: stmt.MetadataOnly,
		ExpressionSemantics: profile,
		Relations:           make([]tableDumpRelation, 0, len(refs)),
	}
	dumpFS, closeDumpFS, err := openTableDumpFS(ctx, ses, stmt.Path)
	if err != nil {
		return err
	}
	defer closeDumpFS()
	sourceFS, err := GetObjectFSProvider(ses)
	if err != nil {
		return err
	}

	// A stage path can be targeted concurrently by multiple CNs, and object
	// stores do not give this workflow an exclusive create token. Do not delete
	// copied fixture objects on failure: that could remove files published by a
	// concurrent successful DUMP. Failed fixtures are reclaimed with the stage
	// fixture lifecycle.
	objectCount := 0
	for _, ref := range refs {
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
	if err = writeTableDumpJSON(ctx, dumpFS, tableDumpManifestName, manifest); err != nil {
		return err
	}
	if !stmt.MetadataOnly {
		if err = dumpFS.Write(ctx, fileservice.IOVector{FilePath: tableDumpReadyName, Entries: []fileservice.IOEntry{{Offset: 0, Size: 1, Data: []byte("1")}}}); err != nil {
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
	var reader io.ReadCloser
	if err := fs.Read(ctx, &fileservice.IOVector{
		FilePath: name, Entries: []fileservice.IOEntry{{Offset: 0, Size: -1, ReadCloserForRead: &reader}}, Policy: fileservice.SkipAllCache,
	}); err != nil {
		return err
	}
	defer reader.Close()
	hasher := sha256.New()
	n, err := io.Copy(hasher, reader)
	if err != nil {
		return err
	}
	if n != expectedSize || !strings.EqualFold(hex.EncodeToString(hasher.Sum(nil)), expectedHash) {
		return moerr.NewInvalidInputNoCtxf("object %s does not match manifest checksum", name)
	}
	return nil
}

func installTableDumpObject(ctx context.Context, dumpFS, targetFS fileservice.FileService, item tableDumpObject) (bool, error) {
	if _, err := targetFS.StatFile(ctx, item.Name); err == nil {
		return false, verifyTableDumpObject(ctx, targetFS, item.Name, item.Size, item.SHA256)
	} else if !moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
		return false, err
	}
	size, hash, providerCopied, err := copyTableDumpFile(ctx, dumpFS, targetFS, item.FixturePath, item.Name)
	if err != nil {
		return true, err
	}
	if providerCopied {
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
				created, err := installTableDumpObject(copyCtx, dumpFS, targetFS, items[i])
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
		bat.SetAttributes([]string{catalog.BlockMeta_BlockInfo, catalog.ObjectMeta_ObjectStats})
		bat.Vecs[0] = vector.NewVec(types.T_text.ToType())
		bat.Vecs[1] = vector.NewVec(types.T_binary.ToType())
		if err := colexec.ExpandObjectStatsToBatch(mp, false, bat, true, dataStats...); err != nil {
			bat.Clean(mp)
			return submitted, err
		}
		if err := rel.Write(ctx, bat); err != nil {
			bat.Clean(mp)
			return submitted, err
		}
		submitted = append(submitted, dataNames...)
		bat.Clean(mp)
	}
	if len(tombstoneStats) != 0 {
		bat := batch.NewWithSize(1)
		bat.SetAttributes([]string{catalog.ObjectMeta_ObjectStats})
		bat.Vecs[0] = vector.NewVec(types.T_binary.ToType())
		for i := range tombstoneStats {
			if err := vector.AppendBytes(bat.Vecs[0], tombstoneStats[i].Marshal(), false, mp); err != nil {
				bat.Clean(mp)
				return submitted, err
			}
		}
		bat.SetRowCount(len(tombstoneStats))
		if err := rel.Delete(context.WithValue(ctx, defines.SkipTransferKey{}, true), bat, ""); err != nil {
			bat.Clean(mp)
			return submitted, err
		}
		submitted = append(submitted, tombstoneNames...)
		bat.Clean(mp)
	}
	return submitted, nil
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
		if err = lockTableForTableDump(ctx, eng, proc, tableID, primaryKeys[0].Type, false); err != nil {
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

func handleLoadTable(ctx context.Context, ses *Session, stmt *tree.LoadTable) (err error) {
	dbName, _, rel, err := getTableForDump(ctx, ses, stmt.Table)
	if err != nil {
		return err
	}
	targetDef := rel.GetTableDef(ctx)
	dumpFS, closeDumpFS, err := openTableDumpFS(ctx, ses, stmt.Path)
	if err != nil {
		return err
	}
	defer closeDumpFS()
	manifest, err := readTableDumpManifest(ctx, dumpFS)
	if err != nil {
		return err
	}
	if err = validateTableDumpSchema(targetDef, manifest.Version); err != nil {
		return err
	}
	if !manifest.MetadataOnly {
		if _, err = dumpFS.StatFile(ctx, tableDumpReadyName); err != nil {
			return moerr.NewInvalidInputNoCtx("table dump is incomplete: READY marker is missing")
		}
	}
	if err = validateTableDumpTarget(targetDef, manifest); err != nil {
		return err
	}
	targetRefs, err := getTableDumpRelations(ctx, ses, dbName, rel, manifest.Version)
	if err != nil {
		return err
	}
	if err = validateTableDumpRelations(ctx, targetRefs, manifest.Version); err != nil {
		return err
	}
	if len(targetRefs) != len(manifest.Relations) {
		return moerr.NewInvalidInputNoCtx("target table index topology does not match table dump")
	}
	targetByKey := make(map[string]tableDumpRelationRef, len(targetRefs))
	for _, ref := range targetRefs {
		key := tableDumpRelationKey(ref.Role, ref.IndexName, ref.IndexAlgoTableType)
		if ref.Role == "main" {
			// The manifest's main hash was validated above, including the
			// released spelling when it is provably equivalent.
			ref.SchemaHash = manifest.SchemaHash
		}
		targetByKey[key] = ref
	}

	seenRelations := make(map[string]struct{}, len(manifest.Relations))
	for _, relationDump := range manifest.Relations {
		key := tableDumpRelationKey(relationDump.Role, relationDump.IndexName, relationDump.IndexAlgoTableType)
		if _, ok := seenRelations[key]; ok {
			return moerr.NewInvalidInputNoCtx("duplicate relation in table dump")
		}
		seenRelations[key] = struct{}{}
		targetRef, ok := targetByKey[key]
		if !ok || targetRef.SchemaHash != relationDump.SchemaHash {
			return moerr.NewInvalidInputNoCtx("target table index topology does not match table dump")
		}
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
	sharedObjects := make([]string, 0)
	seenObjects := make(map[string]struct{})
	var totalBlocks uint64
	for _, relationDump := range manifest.Relations {
		key := tableDumpRelationKey(relationDump.Role, relationDump.IndexName, relationDump.IndexAlgoTableType)
		targetRef := targetByKey[key]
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
			}); err != nil {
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
	return nil
}
