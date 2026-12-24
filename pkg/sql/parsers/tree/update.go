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

package tree

import (
	"bytes"
	"context"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
)

// update statement
type Update struct {
	statementImpl
	Tables   TableExprs
	Exprs    UpdateExprs
	Priority string
	Ignore   bool
	// MultiTable records the comma-separated multi-target parser production.
	// The normalized Tables tree alone cannot distinguish it from an explicit
	// CROSS JOIN, but DML RETURNING gives those forms different stable errors.
	MultiTable bool
	// From is the optional PostgreSQL-style FROM clause that introduces
	// additional read-only join sources. It is nil for the classic
	// single-table and multi-table (comma) UPDATE syntaxes.
	From          *From
	Where         *Where
	OrderBy       OrderBy
	Limit         *Limit
	With          *With
	Returning     SelectExprs
	RewriteOption *RewriteOption
}

func (node *Update) Format(ctx *FmtCtx) {
	if node.With != nil {
		node.With.Format(ctx)
		ctx.WriteByte(' ')
	}
	ctx.WriteString("update")
	if node.Priority != "" {
		ctx.WriteByte(' ')
		ctx.WriteString(strings.ToLower(node.Priority))
	}
	if node.Ignore {
		ctx.WriteString(" ignore")
	}
	if node.Tables != nil {
		ctx.WriteByte(' ')
		node.Tables.Format(ctx)
	}
	ctx.WriteString(" set")
	if node.Exprs != nil {
		ctx.WriteByte(' ')
		node.Exprs.Format(ctx)
	}
	if node.From != nil {
		ctx.WriteByte(' ')
		// JoinTableExpr.Format does not parenthesize nested join trees in the
		// right operand, so "FROM b, c JOIN d ON ..." (AST: b CROSS (c INNER
		// d)) would emit "b cross join c inner join d on ..." and re-parse
		// left-associatively as "(b CROSS c) INNER d", changing semantics.
		// Walk the FROM tree and rebuild it with a ParenTableExpr wrapping
		// each JoinTableExpr that appears as a right operand, leaving the
		// original AST untouched.
		fromOut := node.From
		needRebuild := false
		for _, t := range node.From.Tables {
			if joinTreeHasRightJoin(t) {
				needRebuild = true
				break
			}
		}
		if needRebuild {
			rebuilt := make(TableExprs, len(node.From.Tables))
			for i, t := range node.From.Tables {
				rebuilt[i] = parenthesizeRightJoins(t)
			}
			fromOut = &From{Tables: rebuilt}
		}
		fromOut.Format(ctx)
	}
	if node.Where != nil {
		ctx.WriteByte(' ')
		node.Where.Format(ctx)
	}
	if len(node.OrderBy) > 0 {
		ctx.WriteByte(' ')
		node.OrderBy.Format(ctx)
	}
	if node.Limit != nil {
		ctx.WriteByte(' ')
		node.Limit.Format(ctx)
	}
	if node.HasReturning() {
		ctx.WriteString(" returning ")
		node.Returning.Format(ctx)
	}
}

func (node *Update) HasReturning() bool { return len(node.Returning) > 0 }

func (node *Update) GetStatementType() string { return "Update" }
func (node *Update) GetQueryType() string     { return QueryTypeDML }

// joinTreeHasRightJoin reports whether t contains a JoinTableExpr that appears
// as a right operand of another JoinTableExpr — the shape that re-parses with
// different associativity if printed without parentheses.
func joinTreeHasRightJoin(t TableExpr) bool {
	j, ok := t.(*JoinTableExpr)
	if !ok {
		return false
	}
	if _, rightIsJoin := j.Right.(*JoinTableExpr); rightIsJoin {
		return true
	}
	return joinTreeHasRightJoin(j.Left) || joinTreeHasRightJoin(j.Right)
}

// parenthesizeRightJoins returns a copy of t in which any JoinTableExpr that
// occupies a right-operand position is wrapped in ParenTableExpr. The original
// AST is left untouched so this rewrite is safe to perform during Format only.
func parenthesizeRightJoins(t TableExpr) TableExpr {
	j, ok := t.(*JoinTableExpr)
	if !ok {
		return t
	}
	left := parenthesizeRightJoins(j.Left)
	right := j.Right
	if right != nil {
		right = parenthesizeRightJoins(right)
		if _, rightIsJoin := j.Right.(*JoinTableExpr); rightIsJoin {
			right = NewParenTableExpr(right)
		}
	}
	if left == j.Left && right == j.Right {
		return t
	}
	clone := *j
	clone.Left = left
	clone.Right = right
	return &clone
}

type UpdateExprs []*UpdateExpr

func (node *UpdateExprs) Format(ctx *FmtCtx) {
	prefix := ""
	for _, u := range *node {
		ctx.WriteString(prefix)
		u.Format(ctx)
		prefix = ", "
	}
}

// the update expression.
type UpdateExpr struct {
	NodeFormatter
	Tuple bool
	Names []*UnresolvedName
	Expr  Expr
}

func (node *UpdateExpr) Format(ctx *FmtCtx) {
	if node == nil {
		return
	}
	prefix := ""
	for _, n := range node.Names {
		ctx.WriteString(prefix)
		n.Format(ctx)
		prefix = " "
	}
	ctx.WriteString(" = ")
	if node.Expr != nil {
		node.Expr.Format(ctx)
	}
}

func NewUpdateExpr(t bool, n []*UnresolvedName, e Expr) *UpdateExpr {
	return &UpdateExpr{
		Tuple: t,
		Names: n,
		Expr:  e,
	}
}

const (
	AUTO       = "auto"
	NOCOMPRESS = "none"
	GZIP       = "gzip"
	GZ         = "gz" // alias of gzip
	BZIP2      = "bzip2"
	BZ2        = "bz2" // alias for bzip2
	FLATE      = "flate"
	LZW        = "lzw"
	ZLIB       = "zlib"
	LZ4        = "lz4"
	ZSTD       = "zstd"
	ZIP        = "zip"
	TAR_GZ     = "tar.gz"
	TAR_BZ2    = "tar.bz2"
)

// load data fotmat
const (
	CSV      = "csv"
	JSONLINE = "jsonline"
	PARQUET  = "parquet"
	ARROW    = "arrow"
	MCAP     = "mcap"
)

// Arrow IPC container kinds. AUTO probes the object content; it never relies
// on a filename suffix.
const (
	ARROW_CONTAINER_AUTO   = "auto"
	ARROW_CONTAINER_FILE   = "file"
	ARROW_CONTAINER_STREAM = "stream"
)

// if $format is jsonline
const (
	OBJECT = "object"
	ARRAY  = "array"
)

const (
	INFILE = 0
	S3     = 1
	INLINE = 2
)

type ExternParam struct {
	// params which come from parser
	ExParamConst
	// params which come from internal construct
	ExParam
}

type ExParamConst struct {
	ScanType     int
	FileSize     int64
	FileStartOff int64
	Filepath     string
	// StageFilepath preserves the original dependency after binding resolves
	// Filepath to a backing source. Prepared LOAD must revalidate it on execution.
	StageFilepath  string `json:",omitempty"`
	CompressType   string
	Format         string
	ArrowContainer string
	// ArrowMatchByPosition is planner-derived from an explicit LOAD column
	// list. It is inert unless the compile-only Arrow execution scope is set.
	ArrowMatchByPosition bool
	// ArrowForceMaterialize is a compile-time snapshot of the CN rollout
	// setting. Keeping it with the external-scan payload makes local and remote
	// scopes use one conversion policy for the whole statement generation.
	ArrowForceMaterialize bool
	Option                []string
	Data                  string
	Tail                  *TailParameter
	StageName             Identifier

	// MCAPLoad is a derived LOAD-only descriptor. The source options retain
	// the original format and allow_missing value.
	MCAPLoad *MCAPLoadDescriptor `json:",omitempty"`

	HiveStageAccountID    *uint32       `json:",omitempty"`
	HiveTable             *HiveTableRef `json:",omitempty"`
	HivePartitioning      bool
	HivePartitionCols     []string
	HivePartitionColTypes []HivePartColType
}

// A worker that cannot honor the coordinator's generation must reject the scan.
const ParquetLoadWireFormat = "parquet_load_identity_v1"

const HiveCatalogWireFormat = "hive_catalog_parquet_v1"

// HiveTableRef binds a local read-only alias to a tenant catalog identity.
// The schema snapshot keeps a prepared projection tied to its original types.
type HiveTableRef struct {
	AccountID     uint32
	Catalog       string
	CatalogID     uint64
	Database      string
	Table         string
	Columns       []HiveColumn
	PartitionKeys []HiveColumn
}

type HiveColumn struct {
	Name string
	Type string
}

// HiveScanFiles holds only the current shard's registered partition values.
// A nil value is SQL NULL. An empty partition tuple denotes an unpartitioned table.
type HiveScanFiles struct {
	FilePartition map[string]int
	Values        [][]*string
}

// HivePartColType is a compact snapshot of a partition column's type info.
// Defined in tree package to avoid importing pkg/pb/plan.
type HivePartColType struct {
	Id          int32
	Width       int32
	Scale       int32
	Enumvalues  string
	Charset     uint32
	NullAbility bool
}

type ExParam struct {
	// Object identities captured by LOAD during file discovery or footer planning.
	ParquetLoadIdentities map[string]fileservice.ObjectIdentity `json:",omitempty"`
	HiveFiles             *HiveScanFiles                        `json:",omitempty"`
	ExternType            int32
	JsonData              string
	JsonBinary            string
	FileService           fileservice.FileService
	NullMap               map[string]([]string)
	S3Param               *S3Parameter
	Ctx                   context.Context
	Local                 bool
	Parallel              bool
	ParallelSpecified     bool
	ParallelLoadRequested bool
	ParallelLoadMinSize   int64
	// CSVRecordLimit carries the coordinator's upper bound for strict
	// parallel LOAD splits. A worker may enforce a smaller local limit.
	CSVRecordLimit int64 `json:",omitempty"`
	Strict         bool
}

type S3Parameter struct {
	Endpoint   string `json:"s3-test-endpoint"`
	Region     string `json:"s3-test-region"`
	APIKey     string `json:"s3-test-key"`
	APISecret  string `json:"s3-test-secret"`
	Bucket     string `json:"s3-test-bucket"`
	Provider   string `json:"s3-test-rovider"`
	RoleArn    string `json:"s3-test-rolearn"`
	ExternalId string `json:"s3-test-externalid"`
}

type TailParameter struct {
	//Charset
	Charset string
	//Fields
	Fields *Fields
	//Lines
	Lines *Lines
	//Ignored lines
	IgnoredLines uint64
	//col_name_or_user_var
	ColumnList []LoadColumn
	//set col_name
	Assignments UpdateExprs
}

// MCAPLoadDescriptor describes the typed slots of a shared LOAD source.
// Slot names are the physical scan column names, independent of pruning.
type MCAPLoadDescriptor struct {
	Topics       []string
	AllowMissing bool
	RouteColumn  string
	Slots        map[string]MCAPSlot
}

type MCAPSlot struct {
	Route int
	Field string
}

type MCAPMapping struct {
	Table   *TableName
	Topic   string
	Columns IdentifierList
}

// Load data statement
type Load struct {
	statementImpl
	Local             bool
	DuplicateHandling DuplicateKey
	Table             *TableName
	MCAPMappings      []MCAPMapping
	Accounts          IdentifierList
	//Partition
	Param *ExternParam
}

// TargetTables returns each written table once, in statement order. Table is
// a compatibility alias of the first mapping for mapped LOAD statements.
func (node *Load) TargetTables() TableNames {
	if len(node.MCAPMappings) == 0 {
		return TableNames{node.Table}
	}
	tables := make(TableNames, len(node.MCAPMappings))
	for i, mapping := range node.MCAPMappings {
		tables[i] = mapping.Table
	}
	return tables
}

// HasMCAPOptions recognizes the entire option list, including invalid mixed
// formats that must reach MCAP admission rather than ordinary LOAD binding.
func (param *ExternParam) HasMCAPOptions() bool {
	if param == nil {
		return false
	}
	if strings.EqualFold(param.Format, MCAP) || param.MCAPLoad != nil {
		return true
	}
	for i := 0; i+1 < len(param.Option); i += 2 {
		switch strings.ToLower(param.Option[i]) {
		case "topic", "allow_missing":
			return true
		case "format":
			if strings.EqualFold(param.Option[i+1], MCAP) {
				return true
			}
		}
	}
	return false
}

func formatMCAPLiteral(ctx *FmtCtx, value string) {
	if !ctx.NoBackslashEscape() {
		value = FormatString(value)
	}
	ctx.WriteByte('\'')
	ctx.WriteString(strings.ReplaceAll(value, "'", "''"))
	ctx.WriteByte('\'')
}

func formatMCAPOptions(ctx *FmtCtx, options []string) {
	ctx.WriteByte('{')
	for i := 0; i+1 < len(options); i += 2 {
		if i > 0 {
			ctx.WriteString(", ")
		}
		key, value := options[i], options[i+1]
		formatMCAPLiteral(ctx, key)
		ctx.WriteByte('=')
		if strings.EqualFold(key, "access_key_id") || strings.EqualFold(key, "secret_access_key") {
			value = "******"
		}
		formatMCAPLiteral(ctx, value)
	}
	ctx.WriteByte('}')
}

func (node *Load) Format(ctx *FmtCtx) {
	ctx.WriteString("load data")
	if node.Local {
		ctx.WriteString(" local")
	}
	if len(node.Param.StageName) != 0 {
		ctx.WriteString(" url from stage ")
		node.Param.StageName.Format(ctx)
	} else {
		if node.Param.ScanType == INLINE {
			ctx.WriteString(" inline format='")
			ctx.WriteString(node.Param.Format)
			ctx.WriteString("', data='")
			ctx.WriteString(node.Param.Data)
			if node.Param.JsonData == "" {
				ctx.WriteString("'")
			} else {
				ctx.WriteString("', jsontype='")
				ctx.WriteString(node.Param.JsonData)
				ctx.WriteString("'")
			}
		} else {
			if len(node.Param.Option) == 0 {
				ctx.WriteString(" infile ")
				ctx.WriteString("'")
				if ctx.NoBackslashEscape() {
					ctx.WriteString(strings.ReplaceAll(node.Param.Filepath, "'", "''"))
				} else {
					ctx.WriteString(strings.ReplaceAll(FormatString(node.Param.Filepath), "'", "''"))
				}
				ctx.WriteString("'")
			} else {
				if node.Param.ScanType == S3 {
					ctx.WriteString(" url s3option ")
				} else {
					ctx.WriteString(" infile ")
				}
				if node.Param.HasMCAPOptions() || len(node.MCAPMappings) > 0 {
					formatMCAPOptions(ctx, node.Param.Option)
				} else {
					formatS3option(ctx, node.Param.Option)
				}
			}
		}
	}

	switch node.DuplicateHandling.(type) {
	case *DuplicateKeyError:
		break
	case *DuplicateKeyIgnore:
		ctx.WriteString(" ignore")
	case *DuplicateKeyReplace:
		ctx.WriteString(" replace")
	}
	if len(node.MCAPMappings) > 0 {
		quoteIdentifier := ctx.quoteIdentifier
		ctx.quoteIdentifier = true
		for i, mapping := range node.MCAPMappings {
			if i > 0 {
				ctx.WriteByte(',')
			}
			ctx.WriteString(" into table ")
			mapping.Table.Format(ctx)
			ctx.WriteString(" from ")
			formatMCAPLiteral(ctx, mapping.Topic)
			if len(mapping.Columns) > 0 {
				ctx.WriteString(" (")
				mapping.Columns.Format(ctx)
				ctx.WriteByte(')')
			}
		}
		ctx.quoteIdentifier = quoteIdentifier
	} else {
		ctx.WriteString(" into table ")
		node.Table.Format(ctx)
	}

	if node.Accounts != nil {
		ctx.WriteString(" accounts(")
		node.Accounts.Format(ctx)
		ctx.WriteByte(')')
	}

	if len(node.Param.Tail.Charset) != 0 {
		ctx.WriteByte(' ')
		ctx.WriteString("character set ")
		ctx.WriteString(node.Param.Tail.Charset)
	}

	if node.Param.Tail.Fields != nil {
		ctx.WriteByte(' ')
		node.Param.Tail.Fields.Format(ctx)
	}

	if node.Param.Tail.Lines != nil {
		ctx.WriteByte(' ')
		node.Param.Tail.Lines.Format(ctx)
	}

	if node.Param.Tail.IgnoredLines != 0 {
		ctx.WriteString(" ignore ")
		ctx.WriteString(strconv.FormatUint(node.Param.Tail.IgnoredLines, 10))
		ctx.WriteString(" lines")
	}
	if node.Param.Tail.ColumnList != nil {
		prefix := " ("
		for _, c := range node.Param.Tail.ColumnList {
			ctx.WriteString(prefix)
			c.Format(ctx)
			prefix = ", "
		}
		ctx.WriteByte(')')
	}
	if node.Param.Tail.Assignments != nil {
		ctx.WriteString(" set ")
		node.Param.Tail.Assignments.Format(ctx)
	}
	if node.Param.Parallel || node.Param.ParallelSpecified {
		ctx.WriteString(" parallel ")
		ctx.WriteByte('\'')
		ctx.WriteString(strconv.FormatBool(node.Param.Parallel))
		ctx.WriteByte('\'')
		ctx.WriteByte(' ')
		if node.Param.Strict {
			ctx.WriteString("strict 'true' ")
			return
		}
	}
	// STRICT defaults to true when omitted. Only false needs spelling out to
	// preserve the parsed statement when formatting it back into SQL.
	if !node.Param.Strict {
		ctx.WriteString(" strict 'false'")
	}
}

func formatS3option(ctx *FmtCtx, option []string) {
	ctx.WriteString("{")
	for i := 0; i < len(option); i += 2 {
		switch strings.ToLower(option[i]) {
		case "endpoint":
			ctx.WriteString("'endpoint'='" + option[i+1] + "'")
		case "region":
			ctx.WriteString("'region'='" + option[i+1] + "'")
		case "access_key_id":
			ctx.WriteString("'access_key_id'='******'")
		case "secret_access_key":
			ctx.WriteString("'secret_access_key'='******'")
		case "bucket":
			ctx.WriteString("'bucket'='" + option[i+1] + "'")
		case "filepath":
			ctx.WriteString("'filepath'='" + option[i+1] + "'")
		case "compression":
			ctx.WriteString("'compression'='" + option[i+1] + "'")
		case "format":
			ctx.WriteString("'format'='" + option[i+1] + "'")
		case "jsondata":
			ctx.WriteString("'jsondata'='" + option[i+1] + "'")
		case "json_binary":
			ctx.WriteString("'json_binary'='" + option[i+1] + "'")
		case "role_arn":
			ctx.WriteString("'role_arn'='" + option[i+1] + "'")
		case "external_id":
			ctx.WriteString("'external_id'='" + option[i+1] + "'")
		}
		if i != len(option)-2 {
			ctx.WriteString(", ")
		}
	}
	ctx.WriteString("}")
}

func (node *Load) GetStatementType() string { return "Load" }
func (node *Load) GetQueryType() string     { return QueryTypeDML }

type DuplicateKey interface{}

type duplicateKeyImpl struct {
	DuplicateKey
}

type DuplicateKeyError struct {
	duplicateKeyImpl
}

func NewDuplicateKeyError() *DuplicateKeyError {
	return &DuplicateKeyError{}
}

type DuplicateKeyReplace struct {
	duplicateKeyImpl
}

func NewDuplicateKeyReplace() *DuplicateKeyReplace {
	return &DuplicateKeyReplace{}
}

type DuplicateKeyIgnore struct {
	duplicateKeyImpl
}

func NewDuplicateKeyIgnore() *DuplicateKeyIgnore {
	return &DuplicateKeyIgnore{}
}

type EscapedBy struct {
	Value byte
}

type EnclosedBy struct {
	Value byte
}

type Terminated struct {
	Value string
}

const (
	DefaultFieldsTerminated = ","
	DefaultFieldsEnclosedBy = "\""
	DefaultFieldsEscapedBy  = "\\"
)

type Fields struct {
	Terminated *Terminated
	Optionally bool
	EnclosedBy *EnclosedBy
	EscapedBy  *EscapedBy
}

func (node *Fields) Format(ctx *FmtCtx) {
	ctx.WriteString("fields")
	prefix := ""
	if node.Terminated != nil {
		ctx.WriteString(" terminated by ")
		if node.Terminated.Value == "" {
			ctx.WriteString("''")
		} else {
			ctx.WriteStringQuote(node.Terminated.Value)
		}
		prefix = " "
	}
	if node.Optionally {
		ctx.WriteString(prefix)
		ctx.WriteString("optionally enclosed by ")
		if node.EnclosedBy.Value == 0 {
			ctx.WriteString("''")
		} else {
			ctx.WriteStringQuote(string(node.EnclosedBy.Value))
		}
	} else if node.EnclosedBy != nil && node.EnclosedBy.Value != 0 {
		ctx.WriteString(prefix)
		ctx.WriteString("enclosed by ")
		ctx.WriteStringQuote(string(node.EnclosedBy.Value))
	}
	if node.EscapedBy != nil {
		ctx.WriteString(prefix)
		ctx.WriteString("escaped by ")
		if node.EscapedBy.Value == 0 {
			ctx.WriteString("''")
		} else {
			ctx.WriteStringQuote(string(node.EscapedBy.Value))
		}
	}
}

func NewFields(t string, o bool, en byte, es byte) *Fields {
	return &Fields{
		Terminated: &Terminated{
			Value: t,
		},
		Optionally: o,
		EnclosedBy: &EnclosedBy{
			Value: en,
		},
		EscapedBy: &EscapedBy{
			Value: es,
		},
	}
}

type Lines struct {
	StartingBy   string
	TerminatedBy *Terminated
}

func (node *Lines) Format(ctx *FmtCtx) {
	ctx.WriteString("lines")
	if node.StartingBy != "" {
		ctx.WriteString(" starting by ")
		ctx.WriteStringQuote(node.StartingBy)
	}
	if node.TerminatedBy != nil {
		ctx.WriteString(" terminated by ")
		if node.TerminatedBy.Value == "" {
			ctx.WriteString("''")
		} else {
			ctx.WriteStringQuote(node.TerminatedBy.Value)
		}
	}
}

func NewLines(s string, t string) *Lines {
	return &Lines{
		StartingBy: s,
		TerminatedBy: &Terminated{
			Value: t,
		},
	}
}

// column element in load data column list
type LoadColumn interface {
	NodeFormatter
}

type ExportParam struct {
	// outfile flag
	Outfile bool
	// query id
	QueryId string
	// filename path
	FilePath string
	// Fields
	Fields *Fields
	// Lines
	Lines *Lines
	// fileSize
	MaxFileSize uint64
	// header flag
	Header     bool
	ForceQuote []string
	// stage filename path
	StageFilePath string
	// ExportFormat: "csv", "jsonline", "parquet", default is ""(csv)
	ExportFormat string
	// SplitSize: split file size in bytes, 0 means no split
	SplitSize uint64
}

func (ep *ExportParam) String() string {
	buf := bytes.Buffer{}
	if ep.Fields != nil {
		if ep.Fields.Terminated != nil {
			buf.WriteString("FIELDS TERMINATED BY ")
			buf.WriteString(escapeExportParamLiteral(ep.Fields.Terminated.Value))
			buf.WriteString(" ")
		}

		if ep.Fields.EnclosedBy != nil {
			buf.WriteString("ENCLOSED BY ")
			buf.WriteString(escapeExportParamLiteral(string(ep.Fields.EnclosedBy.Value)))
			buf.WriteString(" ")
		}

		// ESCAPED BY is optional in the grammar: nil means "not specified"
		// (both reader and writer then fall back to '\\'), not "disabled".
		if ep.Fields.EscapedBy != nil {
			buf.WriteString("ESCAPED BY ")
			buf.WriteString(escapeExportParamLiteral(string(ep.Fields.EscapedBy.Value)))
			buf.WriteString(" ")
		}
	}

	if ep.Lines != nil {
		// STARTING BY is optional; an empty value is omitted.
		if ep.Lines.StartingBy != "" {
			buf.WriteString("LINES STARTING BY ")
			buf.WriteString(escapeExportParamLiteral(ep.Lines.StartingBy))
			buf.WriteString(" ")
		}
		if ep.Lines.TerminatedBy != nil {
			buf.WriteString("LINES TERMINATED BY ")
			buf.WriteString(escapeExportParamLiteral(ep.Lines.TerminatedBy.Value))
		}
	}

	return buf.String()
}

func escapeExportParamLiteral(val string) string {
	if val == "" || val == "\x00" {
		// A NUL byte is the tree representation of an explicit '' clause
		// (e.g. ENCLOSED BY '' / ESCAPED BY ''): render it as that clause,
		// not as a quoted literal NUL.
		return "''"
	}

	var b strings.Builder
	for _, r := range val {
		switch r {
		case '\\':
			b.WriteString(`'\\'`)
		case '\n':
			b.WriteString(`'\n'`)
		case '\r':
			b.WriteString(`'\r'`)
		case '\t':
			b.WriteString(`'\t'`)
		default:
			b.WriteByte('\'')
			b.WriteRune(r)
			b.WriteByte('\'')
		}
	}
	return b.String()
}

func (ep *ExportParam) Format(ctx *FmtCtx) {
	if ep.FilePath == "" {
		return
	}
	ep.format(ctx, true)
}

func (ep *ExportParam) format(ctx *FmtCtx, withOutfile bool) {
	ctx.WriteString("into")
	if withOutfile {
		ctx.WriteString(" outfile")
	}
	ctx.WriteByte(' ')
	ctx.WriteString(ep.FilePath)
	// Format option (csv, jsonline, parquet)
	if ep.ExportFormat != "" {
		ctx.WriteString(" format ")
		ctx.WriteString(ep.ExportFormat)
	}
	// SplitSize option
	if ep.SplitSize != 0 {
		ctx.WriteString(" splitsize ")
		ctx.WriteString(strconv.FormatUint(ep.SplitSize, 10))
	}
	// Fields option (only for csv format or when format is not specified)
	if ep.Fields != nil && (ep.ExportFormat == "" || ep.ExportFormat == "csv") {
		ctx.WriteByte(' ')
		ep.Fields.Format(ctx)
	}
	if ep.Lines != nil && (ep.ExportFormat == "" || ep.ExportFormat == "csv") {
		ctx.WriteByte(' ')
		ep.Lines.Format(ctx)
	}
	ctx.WriteString(" header ")
	if ep.Header {
		ctx.WriteString("true")
	} else {
		ctx.WriteString("false")
	}
	if ep.MaxFileSize != 0 {
		ctx.WriteString(" max_file_size ")
		ctx.WriteString(strconv.FormatUint(ep.MaxFileSize, 10))
	}
	if len(ep.ForceQuote) > 0 {
		ctx.WriteString(" force_quote")
		prefix := " "
		for i := 0; i < len(ep.ForceQuote); i++ {
			ctx.WriteString(prefix)
			ctx.WriteString(ep.ForceQuote[i])
			prefix = ", "
		}
	}
}

var _ LoadColumn = &UnresolvedName{}
var _ LoadColumn = &VarExpr{}
