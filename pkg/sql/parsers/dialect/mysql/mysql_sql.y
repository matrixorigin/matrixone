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

%{
package mysql

import (
    "fmt"
    "strings"

    "github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
    "github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
    "github.com/matrixorigin/matrixone/pkg/sql/parsers/util"
    "github.com/matrixorigin/matrixone/pkg/defines"
)

func sqlTaskNodeString(node tree.NodeFormatter) string {
    if node == nil {
        return ""
    }
    return tree.StringWithOpts(node, dialect.MYSQL, tree.WithQuoteIdentifier(), tree.WithSingleQuoteString())
}

// makeSelectStarFromTable builds the `SELECT * FROM tbl` clause used to desugar
// MySQL TABLE query terms and their REPLACE source form.
func makeSelectStarFromTable(tbl tree.TableExpr) *tree.SelectClause {
    return &tree.SelectClause{
        Exprs: tree.SelectExprs{tree.SelectExpr{Expr: tree.StarExpr()}},
        From: &tree.From{
            Tables: tree.TableExprs{&tree.AliasedTableExpr{Expr: tbl}},
        },
    }
}

func sqlTaskBodyString(stmt tree.Statement) string {
    compound, ok := stmt.(*tree.CompoundStmt)
    if !ok || compound == nil {
        return ""
    }
    parts := make([]string, 0, len(compound.Stmts))
    for _, s := range compound.Stmts {
        if s != nil {
            parts = append(parts, tree.StringWithOpts(s, dialect.MYSQL, tree.WithQuoteIdentifier(), tree.WithSingleQuoteString()))
        }
    }
    return strings.Join(parts, "; ")
}

func sqlTaskInt64(v any) int64 {
    switch value := v.(type) {
    case int:
        return int64(value)
    case int64:
        return value
    case uint64:
        return int64(value)
    default:
        panic(fmt.Sprintf("unexpected integral type %T", v))
    }
}

const restoreSnapshotFromSyntaxHint = `FROM SNAPSHOT is not supported; use RESTORE DATABASE [account.]database{snapshot="snapshot_name"}`

func makeCharsetCastCharType(width int32, charsetName string) *tree.T {
	locale := ""
	familyString := "char"
	oid := uint32(defines.MYSQL_TYPE_STRING)
	if width == -1 {
		// Match the existing CAST/CONVERT no-length CHAR target, which uses
		// VARCHAR's expression width while preserving CHAR syntax for deparse.
		familyString = "varchar"
		oid = uint32(defines.MYSQL_TYPE_VARCHAR)
	}
	return &tree.T{InternalType: tree.InternalType{
		Family:          tree.StringFamily,
		FamilyString:    familyString,
		DisplayWith:     width,
		Locale:          &locale,
		Oid:             oid,
		CastCharsetSpecified: true,
		CastCharsetName: charsetName,
	}}
}

func parseIndexTypeString(raw string) (tree.IndexType, bool) {
	switch strings.ToLower(raw) {
	case "":
		return tree.INDEX_TYPE_INVALID, true
	case "btree":
		return tree.INDEX_TYPE_BTREE, true
	case "ivfflat":
		return tree.INDEX_TYPE_IVFFLAT, true
	case "master":
		return tree.INDEX_TYPE_MASTER, true
	case "hash":
		return tree.INDEX_TYPE_HASH, true
	case "rtree":
		return tree.INDEX_TYPE_RTREE, true
	case "zonemap":
		return tree.INDEX_TYPE_ZONEMAP, true
	case "bsi":
		return tree.INDEX_TYPE_BSI, true
	case "hnsw":
		return tree.INDEX_TYPE_HNSW, true
	case "cagra":
		return tree.INDEX_TYPE_CAGRA, true
	case "ivfpq":
		return tree.INDEX_TYPE_IVFPQ, true
	case "bm25":
		return tree.INDEX_TYPE_FULLTEXT2, true
	default:
		return tree.INDEX_TYPE_INVALID, false
	}
}

func mergeParsedIndexType(cur tree.IndexType, raw string) (tree.IndexType, bool) {
	typ, ok := parseIndexTypeString(raw)
	if !ok {
		return cur, false
	}
	if typ == tree.INDEX_TYPE_INVALID {
		return cur, true
	}
	// If an earlier clause already recorded a non-BTREE algorithm (e.g.
	// prefix TYPE MASTER + suffix USING BTREE), do not let BTREE mask it.
	if cur == tree.INDEX_TYPE_INVALID || cur == tree.INDEX_TYPE_BTREE || typ != tree.INDEX_TYPE_BTREE {
		return typ, true
	}
	return cur, true
}

func mergeIndexOption(left, right *tree.IndexOption) *tree.IndexOption {
    if left == nil {
        return right
    }
    if right == nil {
        return left
    }
    if right.IType != tree.INDEX_TYPE_INVALID {
        left.IType = right.IType
    } else if len(right.Comment) > 0 {
        left.Comment = right.Comment
    } else if right.KeyBlockSize > 0 {
        left.KeyBlockSize = right.KeyBlockSize
    } else if len(right.ParserName) > 0 {
        left.ParserName = right.ParserName
    } else if right.Visible != tree.VISIBLE_TYPE_INVALID {
        left.Visible = right.Visible
    } else if right.AlgoParamList > 0 {
        left.AlgoParamList = right.AlgoParamList
    } else if len(right.AlgoParamVectorOpType) > 0 {
        left.AlgoParamVectorOpType = right.AlgoParamVectorOpType
    } else if right.AlgoParamM > 0 {
        left.AlgoParamM = right.AlgoParamM
    } else if right.HnswEfConstruction > 0 {
        left.HnswEfConstruction = right.HnswEfConstruction
    } else if right.HnswEfSearch > 0 {
        left.HnswEfSearch = right.HnswEfSearch
    } else if right.Async {
        left.Async = right.Async
    } else if right.ForceSync {
        left.ForceSync = right.ForceSync
    } else if right.Merge {
        left.Merge = right.Merge
    } else if right.AutoUpdate {
        left.AutoUpdate = right.AutoUpdate
    } else if right.Day > 0 {
        left.Day = right.Day
    } else if right.Hour > 0 {
        left.Hour = right.Hour
    } else if right.Second > 0 {
        left.Second = right.Second
    } else if right.IntermediateGraphDegree > 0 {
        left.IntermediateGraphDegree = right.IntermediateGraphDegree
    } else if right.GraphDegree > 0 {
        left.GraphDegree = right.GraphDegree
    } else if right.BitsPerCode > 0 {
        left.BitsPerCode = right.BitsPerCode
    } else if len(right.Quantization) > 0 {
        left.Quantization = right.Quantization
    } else if len(right.DistributionMode) > 0 {
        left.DistributionMode = right.DistributionMode
    } else if right.ITopkSize > 0 {
        left.ITopkSize = right.ITopkSize
    } else if right.KmeansTrainPercent > 0 {
        left.KmeansTrainPercent = right.KmeansTrainPercent
    } else if right.KmeansMaxIteration > 0 {
        left.KmeansMaxIteration = right.KmeansMaxIteration
    } else if right.MaxIndexCapacity > 0 {
        left.MaxIndexCapacity = right.MaxIndexCapacity
    } else if right.MaxBadRecordsSet {
        left.MaxBadRecords = right.MaxBadRecords
        left.MaxBadRecordsSet = true
    } else if right.MaxPostingsCapacity > 0 {
        left.MaxPostingsCapacity = right.MaxPostingsCapacity
    } else if right.QuantizerTrainLimit > 0 {
        left.QuantizerTrainLimit = right.QuantizerTrainLimit
    } else if right.PositionFreeSet {
        left.PositionFree = right.PositionFree
        left.PositionFreeSet = true
    } else if len(right.IncludeColumns) > 0 {
        left.IncludeColumns = right.IncludeColumns
    } else if len(right.TokenFilters) > 0 {
        left.TokenFilters = right.TokenFilters
    }
    return left
}

func makeWindowSpec(refName *tree.CStr, partitionBy tree.Exprs, orderBy tree.OrderBy, frame *tree.FrameClause) *tree.WindowSpec {
    hasFrame := frame != nil
    if frame == nil {
        frame = &tree.FrameClause{Type: tree.Range}
        frame.Start = &tree.FrameBound{Type: tree.Preceding, UnBounded: true}
        if orderBy == nil {
            frame.End = &tree.FrameBound{Type: tree.Following, UnBounded: true}
        } else {
            frame.End = &tree.FrameBound{Type: tree.CurrentRow}
        }
    }
    return &tree.WindowSpec{
        RefName: refName,
        PartitionBy: partitionBy,
        OrderBy: orderBy,
        Frame: frame,
        HasFrame: hasFrame,
    }
}
%}

%struct {
    id  int
    str string
    item interface{}
    pos int
}

%union {
    doExpr tree.DoExpr
    doExprs []tree.DoExpr
    doParamStart int
    graphLabelDecls []tree.GraphLabelDeclaration
    graphLabelDecl tree.GraphLabelDeclaration
    graphLabelNames []*tree.CStr
    graphTableDecl tree.GraphTableDeclaration
    graphTableDecls []tree.GraphTableDeclaration
    graphEdgeDecl tree.GraphEdgeDeclaration
    graphEdgeDecls []tree.GraphEdgeDeclaration
    graphEndpointDecl tree.GraphEndpointDeclaration
    graphProperty tree.GraphProperty
    graphProperties []tree.GraphProperty
    graphHop tree.GraphHop
    graphHops []tree.GraphHop
    graphElement tree.GraphElement
    graphPath tree.GraphPath
    graphPaths []tree.GraphPath
    graphQuantifier *tree.GraphQuantifier
    renameUserPairs []tree.RenameUserPair

    statement tree.Statement
    statements []tree.Statement

    alterTable tree.AlterTable
    alterTableOptions tree.AlterTableOptions
    alterTableOption tree.AlterTableOption
    alterPartitionOption  tree.AlterPartitionOption
    alterColPosition *tree.ColumnPosition
    alterColumnOrderBy []*tree.AlterColumnOrder
    alterColumnOrder *tree.AlterColumnOrder
    renameTableOptions []*tree.AlterTable
    renameTableOption *tree.AlterTable

    PartitionNames tree.IdentifierList

    atTimeStamp *tree.AtTimeStamp
    tableDef tree.TableDef
    tableDefs tree.TableDefs
    tableName *tree.TableName
    tableNames tree.TableNames
    columnTableDef *tree.ColumnTableDef
    tableOption tree.TableOption
    charsetNameOrigin tree.CharsetNameOrigin
    tableOptions []tree.TableOption
    tableExprs tree.TableExprs
    tableExpr tree.TableExpr
    jsonTableColumn *tree.JSONTableColumn
    jsonTableColumns []*tree.JSONTableColumn
    jsonTableResponse *tree.JSONTableResponse
    jsonTableCharset *string
    rowFormatType tree.RowFormatType
    matchType tree.MatchType
    fullTextSearchType tree.FullTextSearchType
    attributeReference *tree.AttributeReference
    loadParam *tree.ExternParam
    tailParam *tree.TailParameter
    icebergOption *tree.IcebergOption
    icebergOptions tree.IcebergOptions
    icebergTableParam *tree.IcebergTableParam
    icebergRefSpec *tree.IcebergRefSpec
    mongodbOption *tree.MongoDBOption
    mongodbOptions tree.MongoDBOptions
    mongodbTableParam *tree.MongoDBTableParam
    datastreamOption *tree.DataStreamOption
    datastreamOptions tree.DataStreamOptions
    datastreamTableParam *tree.DataStreamTableParam
    kafkaTableParam *tree.KafkaTableParam
    kafkaTableOptions tree.KafkaTableOptions
    kafkaTableOption *tree.KafkaTableOption
    foreignTableOption tree.ForeignTableOption
    foreignTableOptions tree.ForeignTableOptions
    foreignTableParam *tree.ForeignTableParam

    functionName *tree.FunctionName
    funcArg tree.FunctionArg
    funcArgs tree.FunctionArgs
    funcArgDecl *tree.FunctionArgDecl
    funcReturn *tree.ReturnType
    aggOptions *tree.AggregateOptions
    tableCallbacks *tree.TableCallbacks
    aggFuncRef *tree.AggregateFuncRef
    typeRefs []tree.ResolvableTypeReference
    funcReturnColumn *tree.ReturnColumn
    funcReturnColumns []*tree.ReturnColumn
    pythonFunctionOptions tree.PythonFunctionOptions

    procName *tree.ProcedureName
    procArg tree.ProcedureArg
    procArgs tree.ProcedureArgs
    procArgDecl *tree.ProcedureArgDecl
    procArgType tree.InOutArgType

    from *tree.From
    where *tree.Where
    groupBy *tree.GroupByClause
    aliasedTableExpr *tree.AliasedTableExpr
    direction tree.Direction
    nullsPosition tree.NullsPosition
    orderBy tree.OrderBy
    order *tree.Order
    limit *tree.Limit
    rankOption *tree.RankOption
    unionTypeRecord *tree.UnionTypeRecord
    parenTableExpr *tree.ParenTableExpr
    identifierList tree.IdentifierList
    insertColumns tree.InsertColumns
    joinCond tree.JoinCond
    selectLockInfo *tree.SelectLockInfo

    columnType *tree.T
    unresolvedName *tree.UnresolvedName
    lengthScaleOpt tree.LengthScaleOpt
    tuple *tree.Tuple
    funcType tree.FuncType

    columnAttribute tree.ColumnAttribute
    columnAttributes []tree.ColumnAttribute
    attributeNull tree.AttributeNull
    expr tree.Expr
    exprs tree.Exprs
    rowsExprs []tree.Exprs
    comparisonOp tree.ComparisonOp
    referenceOptionType tree.ReferenceOptionType
    referenceOnRecord *tree.ReferenceOnRecord
    sqlTaskSchedule *tree.SQLTaskSchedule
    int64Val int64

    select *tree.Select
    selectStatement tree.SelectStatement
    selectExprs tree.SelectExprs
    selectExpr tree.SelectExpr
    selectOptions uint64
    selectOption uint64

    insert *tree.Insert
    insertRowAlias *tree.AliasClause
    mcapMapping tree.MCAPMapping
    mcapMappings []tree.MCAPMapping
    multiInsertTarget *tree.MultiInsertTarget
    multiInsertTargets []*tree.MultiInsertTarget
    multiInsertWhen *tree.MultiInsertWhen
    multiInsertWhens []*tree.MultiInsertWhen
    insertPartition *tree.InsertPartitionClause
    partitionValues tree.PartitionValues
    replace *tree.Replace
    merge *tree.Merge
    mergeClause *tree.MergeClause
    mergeClauses tree.MergeClauses
    createOption tree.CreateOption
    createOptions []tree.CreateOption
    indexType tree.IndexType
    indexCategory tree.IndexCategory
    keyParts []*tree.KeyPart
    keyPart *tree.KeyPart
    indexOption *tree.IndexOption
    comparisionExpr *tree.ComparisonExpr

    userMiscOption tree.UserMiscOption
    userMiscOptions []tree.UserMiscOption
    updateExpr *tree.UpdateExpr
    updateExprs tree.UpdateExprs
    completionType tree.CompletionType
    varAssignmentExpr *tree.VarAssignmentExpr
    varAssignmentExprs []*tree.VarAssignmentExpr
    setRole *tree.SetRole
    setDefaultRole *tree.SetDefaultRole
    privilege *tree.Privilege
    privileges []*tree.Privilege
    objectType tree.ObjectType
    privilegeType tree.PrivilegeType
    privilegeLevel *tree.PrivilegeLevel
    unresolveNames []*tree.UnresolvedName

    partitionOption *tree.PartitionOption
    clusterByOption *tree.ClusterByOption
    partitionBy *tree.PartitionBy
    windowSpec *tree.WindowSpec
    windowDefinition *tree.WindowDefinition
    windowDefinitions tree.WindowDefinitions
    frameClause *tree.FrameClause
    frameBound *tree.FrameBound
    frameType tree.FrameType
    partition *tree.Partition
    partitions []*tree.Partition
    values tree.Values
    numVal *tree.NumVal
    subPartition *tree.SubPartition
    subPartitions []*tree.SubPartition

    upgrade_target *tree.Target

    subquery *tree.Subquery
    funcExpr *tree.FuncExpr

    roles []*tree.Role
    role *tree.Role
    usernameRecord *tree.UsernameRecord
    authRecord *tree.AuthRecord
    user *tree.User
    users []*tree.User
    tlsOptions []tree.TlsOption
    tlsOption tree.TlsOption
    resourceOption tree.ResourceOption
    resourceOptions []tree.ResourceOption
    unresolvedObjectName *tree.UnresolvedObjectName
    lengthOpt int32
    unsignedOpt bool
    zeroFillOpt bool
    ifNotExists bool
    defaultOptional bool
    sourceOptional bool
	materializedViewRefreshMethod tree.MaterializedViewRefreshMethod
	materializedViewRefreshTiming tree.MaterializedViewRefreshTiming

    fullOpt bool
    boolVal bool
    int64Val int64
    uint64Val uint64
    strs []string

    duplicateKey tree.DuplicateKey
    fields *tree.Fields
    fieldsList []*tree.Fields
    lines *tree.Lines
    varExpr *tree.VarExpr
    varExprs []*tree.VarExpr
    loadColumn tree.LoadColumn
    loadColumns []tree.LoadColumn
    assignments []*tree.Assignment
    assignment *tree.Assignment
    properties []tree.Property
    property tree.Property
    exportParm *tree.ExportParam
    selectInto *tree.SelectInto

    explainOptions []tree.OptionElem
    explainOption tree.OptionElem
    whenClause *tree.When
    whenClauseList []*tree.When
    withClause *tree.With
    cte *tree.CTE
    cteList []*tree.CTE

    accountAuthOption tree.AccountAuthOption
    alterAccountAuthOption tree.AlterAccountAuthOption
    accountIdentified tree.AccountIdentified
    accountStatus tree.AccountStatus
    accountComment tree.AccountComment
    stageComment tree.StageComment
    stageStatus tree.StageStatus
    stageUrl tree.StageUrl
    stageCredentials tree.StageCredentials
    accountCommentOrAttribute tree.AccountCommentOrAttribute
    userIdentified *tree.AccountIdentified
    accountRole *tree.Role
    showType tree.ShowType
    checkTableOption tree.CheckTableOption
    analyzeTableEntries []*tree.AnalyzeTableEntry
    analyzeTableEntry *tree.AnalyzeTableEntry
    joinTableExpr *tree.JoinTableExpr
    applyTableExpr *tree.ApplyTableExpr

    indexHintType tree.IndexHintType
    indexHintScope tree.IndexHintScope
    indexHint *tree.IndexHint
    indexHintList []*tree.IndexHint
    indexVisibility tree.VisibleType

    killOption tree.KillOption
    toAccountOpt *tree.ToAccountOpt
    conflictOpt *tree.ConflictOpt
    pickKeys *tree.PickKeys
    diffOutputOpt   *tree.DiffOutputOpt
    statementOption tree.StatementOption

    tableLock tree.TableLock
    tableLocks []tree.TableLock
    tableLockType tree.TableLockType
    cstr *tree.CStr
    incrementByOption *tree.IncrementByOption
    minValueOption  *tree.MinValueOption
    maxValueOption  *tree.MaxValueOption
    startWithOption *tree.StartWithOption
    sequenceOptions *sequenceOptions
    cycleOption     *tree.CycleOption
    alterTypeOption *tree.TypeOption

    whenClause2 *tree.WhenStmt
    whenClauseList2 []*tree.WhenStmt

    elseIfClause *tree.ElseIfStmt
    elseIfClauseList []*tree.ElseIfStmt
    subscriptionOption *tree.SubscriptionOption
    accountsSetOption *tree.AccountsSetOption

    transactionCharacteristic *tree.TransactionCharacteristic
    transactionCharacteristicList []*tree.TransactionCharacteristic
    isolationLevel tree.IsolationLevelType
    accessMode tree.AccessModeType

    timeWindow  *tree.TimeWindow
    timeInterval *tree.Interval
    timeSliding *tree.Sliding
    timeFill *tree.Fill
    fillMode tree.FillMode

    snapshotObject tree.ObjectInfo
    allCDCOption   *tree.AllOrNotCDC

}

%token LEX_ERROR
%token <str> JSON_TABLE JSON_TABLE_PATH JSON_TABLE_NESTED JSON_TABLE_ORDINALITY JSON_TABLE_EMPTY JSON_TABLE_ERROR
%type <renameUserPairs> rename_user_pairs

%type <jsonTableColumn> json_table_column json_table_policies
%type <jsonTableColumns> json_table_columns
%type <jsonTableResponse> json_table_response json_table_on_empty json_table_on_error
%type <str> json_table_path_opt
%type <jsonTableCharset> json_table_charset_opt
%nonassoc EMPTY
%left <str> UNION EXCEPT INTERSECT MINUS
%nonassoc LOWER_THAN_ORDER
%nonassoc ORDER
%nonassoc LOWER_THAN_COMMA
%nonassoc LOWER_THAN_WITH
%nonassoc WITH
%token <str> SELECT INSERT UPDATE DELETE FROM WHERE GROUP HAVING BY LIMIT REFRESH FAST COMPLETE DEMAND INCREMENTAL AUTO
%nonassoc <str> OFFSET
%token <str> FOR OF CONNECT MANAGE GRANTS OWNERSHIP REFERENCE
%nonassoc LOWER_THAN_SET
%nonassoc <str> SET
%token <str> ALL DISTINCT DISTINCTROW AS EXISTS ASC DESC
%nonassoc <str> INTO
%token <str> DUPLICATE DEFAULT LOCK KEYS NULLS FIRST LAST AFTER OVERWRITE
%token <str> INSTANT INPLACE COPY DISABLE ENABLE UNDEFINED MERGE TEMPTABLE DEFINER INVOKER SQL SECURITY CASCADED
%token <str> VALUES
%token <str> NEXT VALUE SHARE MODE
%token <str> SQL_NO_CACHE SQL_CACHE
%left <str> JOIN STRAIGHT_JOIN LEFT RIGHT INNER OUTER CROSS NATURAL USE FORCE CENTROIDX APPLY DEDUP
%nonassoc LOWER_THAN_ON
%nonassoc <str> ON USING
%left <str> SUBQUERY_AS_EXPR
%nonassoc LOWER_THAN_LPAREN
%right <str> '('
%left <str> ')'
%nonassoc LOWER_THAN_STRING
%nonassoc <str> ID AT_ID AT_AT_ID STRING VALUE_ARG LIST_ARG COMMENT COMMENT_KEYWORD QUOTE_ID STAGE CREDENTIALS STAGES SNAPSHOTS
%token <item> INTEGRAL HEX FLOAT
%token <str>  HEXNUM BIT_LITERAL
%token <str> NULL TRUE FALSE
%nonassoc LOWER_THAN_CHARSET
%nonassoc <str> CHARSET
%right <str> UNIQUE KEY
%left <str> OR
%token <str> PIPE_CONCAT
%left <str> XOR
%left <str> AND
%right <str> NOT '!'
%left <str> BETWEEN CASE WHEN THEN ELSE END ELSEIF
%nonassoc LOWER_THAN_EQ
%left <str> '=' '<' '>' LE GE NE NULL_SAFE_EQUAL IS LIKE REGEXP IN ASSIGNMENT ILIKE
%left <str> '|'
%left <str> '&'
%left <str> SHIFT_LEFT SHIFT_RIGHT ARROW LONG_ARROW
%left <str> '+' '-'
%left <str> '*' '/' DIV '%' MOD
%left <str> '^'
%left PIPE_CONCAT
// HIGH_NOT shares the unary precedence used by the `!` production. The lexer
// emits it only when HIGH_NOT_PRECEDENCE is active.
%right <str> '~' UNARY HIGH_NOT
%nonassoc LOWER_THAN_COLLATE
%left <str> COLLATE
%left TYPECAST
%nonassoc LOWER_THAN_SIGNED
%left SIGNED UNSIGNED
%nonassoc LOWER_THAN_ZEROFILL
%left ZEROFILL
%nonassoc LOWER_THAN_INT
%left INT INTEGER
%right <str> BINARY UNDERSCORE_BINARY
%right <str> INTERVAL
%nonassoc <str> '.' ','

%token <str> OUT INOUT

// Transaction
%token <str> BEGIN START TRANSACTION COMMIT ROLLBACK WORK CONSISTENT SNAPSHOT SAVEPOINT
%token <str> CHAIN NO RELEASE PRIORITY QUICK

// Type
%token <str> BIT TINYINT SMALLINT MEDIUMINT INT INTEGER BIGINT INTNUM
%token <str> REAL DOUBLE FLOAT_TYPE DECIMAL NUMERIC DECIMAL_VALUE PRECISION
%token <str> TIME TIMESTAMP DATETIME YEAR
%token <str> CHAR
%nonassoc <str> VARCHAR
%token <str> BOOL CHARACTER
%nonassoc <str> VARBINARY
%token <str> NCHAR LONG
%token <str> TEXT TINYTEXT MEDIUMTEXT LONGTEXT DATALINK
%token <str> BLOB TINYBLOB MEDIUMBLOB LONGBLOB JSON ENUM UUID VECF32 VECF64 VECBF16 VECF16 VECINT8 VECUINT8 VECF8 VECF4
%token <str> BF16 FLOAT16 FLOAT8 FLOAT4
%token <str> GEOMETRY POINT LINESTRING POLYGON GEOMETRYCOLLECTION MULTIPOINT MULTILINESTRING MULTIPOLYGON
%token <str> GEOMETRY32 GEOGRAPHY GEOGRAPHY32 POINT32 LINESTRING32 POLYGON32 GEOMETRYCOLLECTION32 MULTIPOINT32 MULTILINESTRING32 MULTIPOLYGON32
%token <str> INT1 INT2 INT3 INT4 INT8 S3OPTION STAGEOPTION

// Select option
%token <str> SQL_SMALL_RESULT SQL_BIG_RESULT SQL_BUFFER_RESULT SQL_CALC_FOUND_ROWS
%token <str> LOW_PRIORITY HIGH_PRIORITY DELAYED

// Create Table
%token <str> CREATE ALTER DROP RENAME REMOVE ANALYZE PHYPLAN ADD RETURNS
%token <str> SCHEMA TABLE SEQUENCE INDEX VIEW MATERIALIZED TO IGNORE IF PRIMARY COLUMN CONSTRAINT SPATIAL FULLTEXT FOREIGN KEY_BLOCK_SIZE
%token <str> SHOW DESCRIBE EXPLAIN DATE ESCAPE REPAIR OPTIMIZE TRUNCATE
%token <str> MAXVALUE PARTITION REORGANIZE LESS THAN PROCEDURE TRIGGER
%token <str> STATUS VARIABLES ROLE PROXY AVG_ROW_LENGTH STORAGE DISK MEMORY
%token <str> CHECKSUM COMPRESSION DATA DIRECTORY DELAY_KEY_WRITE ENCRYPTION ENGINE
%token <str> MAX_ROWS MIN_ROWS PACK_KEYS ROW_FORMAT STATS_AUTO_RECALC STATS_PERSISTENT STATS_SAMPLE_PAGES
%token <str> DYNAMIC COMPRESSED REDUNDANT COMPACT FIXED COLUMN_FORMAT AUTO_RANDOM ENGINE_ATTRIBUTE SECONDARY_ENGINE_ATTRIBUTE INSERT_METHOD
%token <str> RESTRICT CASCADE ACTION PARTIAL SIMPLE CHECK ENFORCED
%nonassoc <str> RANGE
%token <str> LIST ALGORITHM LINEAR PARTITIONS SUBPARTITION SUBPARTITIONS CLUSTER
%token <str> TYPE ANY SOME EXTERNAL LOCALFILE URL
%token <str> PREPARE DEALLOCATE RESET
%token <str> EXTENSION
%token <str> RETENTION PERIOD
%token <str> CLONE BRANCH LOG REVERT REBASE DIFF PICK
%token <str> CONFLICT CONFLICT_FAIL CONFLICT_SKIP CONFLICT_ACCEPT OUTPUT SUMMARY

// Sequence
%token <str> INCREMENT CYCLE MINVALUE
// publication
%token <str> PUBLICATION SUBSCRIPTION SUBSCRIPTIONS PUBLICATIONS SYNC_INTERVAL SYNC COVERAGE CCPR

// MO table option
%token <str> PROPERTIES

// SQL/PGQ property graphs
%token <str> PROPERTY GRAPH VERTEX EDGE LABEL SOURCE DESTINATION

// Secondary Index
%token <str> PARSER VISIBLE INVISIBLE BTREE HASH RTREE BSI IVFFLAT MASTER HNSW CAGRA IVFPQ BM25
%token <str> ZONEMAP LEADING BOTH TRAILING UNKNOWN LISTS OP_TYPE REINDEX EF_SEARCH EF_CONSTRUCTION M ASYNC FORCE_SYNC AUTO_UPDATE INTERMEDIATE_GRAPH_DEGREE GRAPH_DEGREE QUANTIZATION BITS_PER_CODE DISTRIBUTION_MODE ITOPK_SIZE INCLUDE KMEANS_TRAIN_PERCENT KMEANS_MAX_ITERATION MAX_INDEX_CAPACITY MAX_BAD_RECORDS MAX_POSTINGS_CAPACITY QUANTIZER_TRAIN_LIMIT FULLTEXT2 POSITION_FREE FULLSCAN TOKEN_FILTER

// Alter
%token <str> EXPIRE ACCOUNT ACCOUNTS UNLOCK DAY NEVER PUMP MYSQL_COMPATIBILITY_MODE UNIQUE_CHECK_ON_AUTOINCR
%token <str> MODIFY CHANGE

// Time
%token <str> SECOND ASCII COALESCE COLLATION HOUR MICROSECOND MINUTE MONTH QUARTER REPEAT
%token <str> REVERSE ROW_COUNT WEEK

// Revoke
%token <str> REVOKE FUNCTION PRIVILEGES TABLESPACE EXECUTE SUPER GRANT OPTION REFERENCES REPLICATION
%token <str> SLAVE CLIENT USAGE RELOAD FILE FILES TEMPORARY ROUTINE EVENT SHUTDOWN
%token <str> CALLED INPUT SCALAR VECTOR

// Type Modifiers
%token <str> NULLX AUTO_INCREMENT APPROXNUM SIGNED UNSIGNED ZEROFILL ENGINES LOW_CARDINALITY AUTOEXTEND_SIZE

// Account
%token <str> ADMIN_NAME RANDOM SUSPEND ATTRIBUTE HISTORY REUSE CURRENT OPTIONAL FAILED_LOGIN_ATTEMPTS PASSWORD_LOCK_TIME UNBOUNDED SECONDARY RESTRICTED

// GRANT role TO user WITH ADMIN OPTION: ADMIN is a contextual token, the
// lexer only yields it inside that clause (see mysql_lexer.go), so the word
// admin keeps parsing as a plain identifier everywhere else.
%token <str> ADMIN

// User
%token <str> USER IDENTIFIED CIPHER ISSUER X509 SUBJECT SAN REQUIRE SSL NONE PASSWORD SHARED EXCLUSIVE
%token <str> MAX_QUERIES_PER_HOUR MAX_UPDATES_PER_HOUR MAX_CONNECTIONS_PER_HOUR MAX_USER_CONNECTIONS

// Explain
%token <str> FORMAT VERBOSE CONNECTION TRIGGERS PROFILES PROFILE

// Load
%token <str> LOAD INLINE INFILE TERMINATED OPTIONALLY ENCLOSED ESCAPED STARTING LINES ROWS IMPORT DISCARD JSONTYPE
%token TYPECAST

// MODump
%token <str> MODUMP

// Window function
%token <str> OVER PRECEDING FOLLOWING GROUPS

// Supported SHOW tokens
%token <str> DATABASES TABLES SEQUENCES EXTENDED FULL PROCESSLIST FIELDS COLUMNS OPEN ERRORS WARNINGS INDEXES IGNORED SCHEMAS NODE LOCKS ROLES RULE RULES
%token <str> TABLE_NUMBER COLUMN_NUMBER TABLE_VALUES TABLE_SIZE TASKS RUNS

// SET tokens
%token <str> NAMES GLOBAL PERSIST SESSION ISOLATION LEVEL READ WRITE ONLY REPEATABLE COMMITTED UNCOMMITTED SERIALIZABLE
%token <str> LOCAL EVENTS PLUGINS

// Functions
%token <str> CURRENT_TIMESTAMP DATABASE
%token <str> CURRENT_TIME LOCALTIME LOCALTIMESTAMP
%token <str> UTC_DATE UTC_TIME UTC_TIMESTAMP
%token <str> REPLACE CONVERT
%token <str> SEPARATOR TIMESTAMPDIFF TIMESTAMPADD
%token <str> CURRENT_DATE CURRENT_USER CURRENT_ROLE

// Time unit
%token <str> SECOND_MICROSECOND MINUTE_MICROSECOND MINUTE_SECOND HOUR_MICROSECOND
%token <str> HOUR_SECOND HOUR_MINUTE DAY_MICROSECOND DAY_SECOND DAY_MINUTE DAY_HOUR YEAR_MONTH
%token <str> SQL_TSI_HOUR SQL_TSI_DAY SQL_TSI_WEEK SQL_TSI_MONTH SQL_TSI_QUARTER SQL_TSI_YEAR
%token <str> SQL_TSI_SECOND SQL_TSI_MINUTE

// With
%token <str> RECURSIVE CONFIG DRAINER

%token <str> DAEMON PAUSE CANCEL RESUME SCHEDULE TIMEZONE TIMEOUT
%nonassoc <str> TASK

// Match
%token <str> MATCH AGAINST BOOLEAN LANGUAGE WITH QUERY EXPANSION WITHOUT VALIDATION

// upgrade
%token <str> UPGRADE RETRY

// Built-in function
%token <str> ADDDATE BIT_AND BIT_OR BIT_XOR CAST COUNT APPROX_COUNT APPROX_COUNT_DISTINCT SERIAL_EXTRACT
%token <str> APPROX_PERCENTILE QUANTILE_EXACT_WEIGHTED CURDATE CURTIME DATE_ADD DATE_SUB EXTRACT
%token <str> GROUP_CONCAT MAX MID MIN NOW POSITION SESSION_USER STD STDDEV MEDIAN
%token <str> CLUSTER_CENTERS KMEANS
%token <str> STDDEV_POP STDDEV_SAMP SUBDATE SUBSTR SUBSTRING SUM SYSDATE
%token <str> SYSTEM_USER TRANSLATE TRIM VARIANCE VAR_POP VAR_SAMP AVG RANK ROW_NUMBER
%token <str> DENSE_RANK CUME_DIST BIT_CAST LAG LEAD FIRST_VALUE LAST_VALUE NTH_VALUE NTILE PERCENT_RANK MRANK CUMRANK TMRANK
%token <str> SMA WMA TRIMA EMA WILDER KAMA DEMA TEMA T3 MMAXDRAWDOWN CUMPOSITIVESTREAK
%token <str> EWM_MEAN EWM_VAR EWM_STD EWM_COV EWM_CORR
%token <str> BITMAP_BIT_POSITION BITMAP_BUCKET_NUMBER BITMAP_COUNT BITMAP_CONSTRUCT_AGG BITMAP_OR_AGG
%token <str> JSON_ARRAYAGG JSON_OBJECTAGG
%token <str> GET_FORMAT
%token <str> SRID

// Sequence function
%token <str> NEXTVAL SETVAL CURRVAL LASTVAL

//JSON function: ARROW and LONG_ARROW declared via %left for precedence

// Insert
%token <str> ROW OUTFILE HEADER MAX_FILE_SIZE FORCE_QUOTE PARALLEL STRICT SPLITSIZE

%token <str> UNUSED BINDINGS

// Generated Columns
%token <str> GENERATED ALWAYS STORED VIRTUAL

// Do
%token <str> DO

// Perform
%token <str> PERFORM

// Declare
%token <str> DECLARE

// Iteration
%token <str> LOOP WHILE LEAVE ITERATE UNTIL

// Call
%token <str> CALL

// Time window
%token <str> PREV SLIDING FILL GAPFILL

// sp_begin_sym
%token <str> SPBEGIN

%token <str> BACKEND SERVERS

// python udf
%token <str> HANDLER

// user-defined aggregates
%token <str> AGGREGATE SFUNC STYPE COMBINEFUNC FINALFUNC INITCOND
%token <str> MSFUNC MINVFUNC MSTYPE MFINALFUNC MINITCOND
%token <str> INITFUNC NEXTFUNC

// Sample Related.
%token <str> PERCENT SAMPLE

// Snapshot READ
%token <str> MO_TS

// PITR
%token <str> PITR RECOVERY_WINDOW
%nonassoc <str> INTERNAL
%nonassoc CDC_TASK_NAME

// CDC
%token <str> CDC

// Iceberg
%token <str> HIVE ICEBERG CATALOG CATALOGS NAMESPACE NAMESPACES REF FOR_ICEBERG
%token <str> MONGODB MONGODB_PATH MONGODB_CONVERT CONNECTIONS
%token <str> DATASTREAM ESQL KAFKA

// ROLLUP
%token <str> GROUPING SETS CUBE ROLLUP 

// Logservice
%token <str> LOGSERVICE REPLICAS STORES SETTINGS

// Native table object transfer
%token <str> DUMP METADATA

%type <statement> stmt block_stmt block_type_stmt normal_stmt
%type <statements> stmt_list stmt_list_return
%type <statement> create_stmt insert_stmt insert_no_with_stmt delete_stmt merge_stmt drop_stmt alter_stmt truncate_table_stmt alter_sequence_stmt upgrade_stmt
%type <statement> refresh_materialized_view_stmt
%type <statement> delete_without_using_stmt delete_with_using_stmt
%type <statement> drop_ddl_stmt drop_database_stmt drop_table_stmt drop_index_stmt drop_prepare_stmt drop_view_stmt drop_function_stmt drop_procedure_stmt drop_sequence_stmt drop_iceberg_catalog_stmt drop_mongodb_connection_stmt
%type <statement> drop_account_stmt drop_role_stmt drop_user_stmt
%type <statement> create_account_stmt create_user_stmt create_role_stmt
%type <statement> create_ddl_stmt create_table_stmt create_database_stmt create_index_stmt create_view_stmt create_function_stmt create_extension_stmt create_procedure_stmt create_sequence_stmt create_iceberg_catalog_stmt create_mongodb_connection_stmt
%type <statement> pause_daemon_task_stmt cancel_daemon_task_stmt resume_daemon_task_stmt create_sql_task_stmt drop_sql_task_stmt alter_sql_task_stmt show_sql_tasks_stmt show_sql_task_runs_stmt
%type <statement> show_stmt show_create_stmt show_columns_stmt show_databases_stmt show_target_filter_stmt show_table_status_stmt show_grants_stmt show_collation_stmt show_accounts_stmt show_roles_stmt show_stages_stmt show_snapshots_stmt show_upgrade_stmt show_rules_on_role_stmt show_iceberg_stmt show_mongodb_connections_stmt
%type <statement> show_tables_stmt show_sequences_stmt show_property_graphs_stmt show_process_stmt show_errors_stmt show_warnings_stmt show_target
%type <statement> show_procedure_status_stmt show_function_status_stmt show_node_list_stmt show_locks_stmt
%type <statement> show_table_num_stmt show_column_num_stmt show_table_values_stmt show_table_size_stmt
%type <statement> show_variables_stmt show_status_stmt show_index_stmt show_index_ignored_stmt show_index_status_stmt
%type <statement> show_servers_stmt show_logservice_replicas_stmt show_logservice_stores_stmt show_logservice_settings_stmt
%type <statement> alter_account_stmt alter_user_stmt alter_view_stmt update_stmt use_stmt update_no_with_stmt alter_database_config_stmt alter_table_stmt alter_role_stmt rename_stmt alter_iceberg_catalog_stmt alter_mongodb_connection_stmt alter_database_defaults_stmt
%type <merge> merge_no_with_stmt
%type <mergeClauses> merge_when_list
%type <mergeClause> merge_when_clause
%type <expr> merge_search_condition_opt
%type <str> matched_keyword
%type <statement> transaction_stmt begin_stmt commit_stmt rollback_stmt savepoint_stmt release_savepoint_stmt rollback_to_savepoint_stmt
%type <statement> explain_stmt explain_plan_stmt explainable_stmt describe_table_stmt
%type <statement> set_stmt set_variable_stmt set_password_stmt set_role_stmt set_default_role_stmt set_transaction_stmt set_connection_id_stmt set_logservice_non_voting_replica_num
%type <statement> lock_stmt lock_table_stmt unlock_table_stmt
%type <statement> revoke_stmt grant_stmt
%type <mcapMapping> mcap_load_mapping
%type <mcapMappings> mcap_load_mappings
%type <statement> load_data_stmt load_table_stmt dump_table_stmt
%type <statement> analyze_stmt check_table_stmt show_profile_stmt
%type <statement> prepare_stmt prepareable_stmt deallocate_stmt execute_stmt reset_stmt flush_privileges_stmt
%type <statement> replace_stmt
%type <statement> do_stmt perform_stmt
%type <doParamStart> do_param_start
%type <doExpr> do_expression
%type <doExprs> do_expression_list
%type <statement> declare_stmt
%type <statement> values_stmt
%type <statement> call_stmt
%type <statement> mo_dump_stmt
%type <statement> load_extension_stmt
%type <statement> kill_stmt
%type <sqlTaskSchedule> sql_task_schedule_opt
%type <expr> sql_task_when_opt sql_task_when_expr
%type <str> sql_task_timezone_opt sql_task_timeout_opt sql_task_runs_for_opt
%type <int64Val> sql_task_retry_opt sql_task_runs_limit_opt
%type <statement> backup_stmt snapshot_restore_stmt
%type <statement> create_cdc_stmt show_cdc_stmt pause_cdc_stmt drop_cdc_stmt resume_cdc_stmt restart_cdc_stmt
%type <rowsExprs> row_constructor_list grouping_sets 
%type <exprs>  row_constructor
%type <selectInto> select_into_param_opt
%type <loadParam> load_param_opt load_param_opt_2
%type <tailParam> tail_param_opt
%type <str> json_type_opt restore_snapshot_name restore_snapshot_from_name restore_to_account_name_opt

// case statement
%type <statement> case_stmt
%type <whenClause2> when_clause2
%type <whenClauseList2> when_clause_list2
%type <statements> else_clause_opt2

// if statement
%type <statement> if_stmt
%type <elseIfClause> elseif_clause
%type <elseIfClauseList> elseif_clause_list elseif_clause_list_opt

// iteration
%type <statement> loop_stmt iterate_stmt leave_stmt repeat_stmt while_stmt
%type <statement> create_publication_stmt drop_publication_stmt alter_publication_stmt show_publications_stmt show_subscriptions_stmt show_publication_coverage_stmt show_ccpr_subscriptions_stmt drop_ccpr_subscription_stmt resume_ccpr_subscription_stmt pause_ccpr_subscription_stmt
%type <statement> create_stage_stmt drop_stage_stmt alter_stage_stmt remove_stage_files_stmt
%type <statement> create_snapshot_stmt drop_snapshot_stmt
%type <statement> create_pitr_stmt drop_pitr_stmt show_pitr_stmt alter_pitr_stmt restore_pitr_stmt show_recovery_window_stmt
%type <str> urlparams
%type <str> comment_opt view_list_opt view_opt security_opt view_tail check_type ctas_conflict_opt ctas_conflict_required
%type <str> iceberg_namespace_value iceberg_option_key iceberg_option_value iceberg_ref_name
%type <subscriptionOption> subscription_opt
%type <accountsSetOption> alter_publication_accounts_opt create_publication_accounts query_publication_accounts
%type <str> alter_publication_db_name_opt
%type <statement> branch_stmt
%type <toAccountOpt> to_account_opt
%type <boolVal> copy_grants_opt
%type <conflictOpt> conflict_opt
%type <pickKeys> pick_keys_clause
%type <diffOutputOpt> diff_output_opt

%type <select> select_stmt ctas_select_stmt select_no_parens perform_select table_stmt
%type <selectStatement> simple_select select_with_parens simple_select_clause table_query_subquery table_query_expr table_query_term table_query_primary values_query_subquery values_query_expr values_query_term values_query_primary
%type <selectExprs> select_expression_list returning_clause_opt
%type <statement> create_property_graph_stmt
%type <graphTableDecl> graph_table_decl graph_vertex_decl
%type <graphTableDecls> graph_vertex_decls
%type <graphEdgeDecl> graph_edge_decl
%type <graphEdgeDecls> graph_edge_decls graph_edge_tables_opt
%type <graphEndpointDecl> graph_endpoint_decl
%type <graphProperty> graph_property
%type <graphProperties> graph_property_list
%type <graphLabelDecl> graph_label_decl
%type <graphLabelDecls> graph_label_decls graph_label_decls_opt
%type <graphLabelNames> graph_label_names graph_label_opt
%type <graphElement> graph_element
%type <graphHop> graph_hop
%type <graphHops> graph_hops graph_hops_opt
%type <graphPath> graph_path
%type <boolVal> graph_path_search
%type <graphPaths> graph_paths
%type <graphQuantifier> graph_quantifier_opt
%type <tableExpr> graph_table
%type <cstr> graph_variable_opt graph_alias_opt
%type <identifierList> graph_key_opt
%type <selectExpr> select_expression
%type <selectOptions> select_options_opt select_option_list
%type <selectOption> select_option_opt
%type <tableExprs> table_name_wild_list
%type <joinTableExpr>  join_table
%type <expr> tolerance_opt
%type <applyTableExpr> apply_table
%type <tableExpr> into_table_name table_function table_factor outer_join_rhs table_reference escaped_table_reference table_references
%type <direction> asc_desc_opt
%type <nullsPosition> nulls_first_last_opt
%type <order> order
%type <orderBy> order_list order_by_clause order_by_opt within_group_opt
%type <limit> limit_opt limit_clause query_limit_opt offset_clause
%type <rankOption> rank_opt
%type <unresolvedName> insert_target_column
%type <str> optype_opt
%type <str> optype
%type <identifierList> column_list column_list_opt insert_row_alias_column_list insert_row_alias_column_list_opt partition_clause_opt partition_id_list accounts_list restore_db_scope restore_table_scope diff_columns_opt merge_insert_column_list
%type <insertColumns> insert_column_list
%type <insertPartition> insert_partition_clause_opt
%type <partitionValues> insert_partition_value_list
%type <joinCond> join_condition join_condition_opt outer_join_condition
%type <selectLockInfo> select_lock_opt
%type <upgrade_target> target
%type <analyzeTableEntries> analyze_table_list
%type <analyzeTableEntry> analyze_table_entry
%type <boolVal> analyze_fullscan_opt
%type <checkTableOption> check_table_option_opt
%type <int64Val> for_query_opt

%type <functionName> func_name
%type <funcArgs> func_args_list_opt func_args_list
%type <funcArg> func_arg
%type <funcArgDecl> func_arg_decl
%type <aggOptions> aggregate_option_list aggregate_option
%type <tableCallbacks> table_callback_option_list table_callback_option
%type <aggFuncRef> aggregate_func_ref
%type <typeRefs> aggregate_stype_list
%type <exprs> aggregate_init_list
%type <expr> aggregate_init_value
%type <statement> create_aggregate_stmt drop_aggregate_stmt
%type <funcReturn> func_return func_return_list func_return_value
%type <funcReturnColumn> func_return_column
%type <funcReturnColumns> func_return_column_list
%type <boolVal> func_body_import internal_opt
%type <str> func_lang extension_lang extension_name func_null_policy func_mode
%type <pythonFunctionOptions> func_python_options_opt

%type <procName> proc_name
%type <procArgs> proc_args_list_opt proc_args_list
%type <procArg> proc_arg
%type <procArgDecl> proc_arg_decl
%type <procArgType> proc_arg_in_out_type

%type <atTimeStamp> table_snapshot_opt
%type <icebergRefSpec> iceberg_ref_opt
%type <tableDefs> table_elem_list_opt table_elem_list
%type <tableDef> table_elem constaint_def constraint_elem index_def table_elem_2
%type <tableName> table_name table_name_opt_wild
%type <tableNames> table_name_list alter_publication_table_opt
%type <columnTableDef> column_def
%type <columnType> mo_cast_type mysql_cast_type
%type <columnType> column_type char_type spatial_type time_type numeric_type decimal_type int_type as_datatype_opt
%type <str> integer_opt spatial_type_name
%type <columnAttribute> column_attribute_elem keys
%type <columnAttributes> column_attribute_list column_attribute_list_opt
%type <tableOptions> table_option_list_opt table_option_list
%type <icebergTableParam> iceberg_table_param
%type <icebergOptions> iceberg_option_list_opt iceberg_option_list
%type <icebergOption> iceberg_option
%type <mongodbTableParam> mongodb_table_param
%type <mongodbOptions> mongodb_option_list_opt mongodb_option_list
%type <mongodbOption> mongodb_option
%type <str> mongodb_option_key mongodb_option_value
%type <datastreamTableParam> datastream_table_param
%type <datastreamOptions> datastream_option_list_opt datastream_option_list
%type <datastreamOption> datastream_option
%type <str> datastream_option_key datastream_option_value
%type <foreignTableParam> foreign_table_param
%type <kafkaTableParam> kafka_table_param
%type <kafkaTableOptions> kafka_option_list_opt kafka_option_list
%type <kafkaTableOption> kafka_option
%type <foreignTableOptions> foreign_option_list_opt foreign_option_list
%type <foreignTableOption> foreign_option
%type <str> foreign_engine_kind
%type <str> charset_name storage_opt collate_name column_format storage_media algorithm_type able_type space_type lock_type with_type rename_type algorithm_type_2 load_charset
%type <charsetNameOrigin> table_charset_name
%type <str> table_charset_bare_ident
%type <rowFormatType> row_format_options
%type <int64Val> field_length_opt max_file_size_opt
%type <matchType> match match_opt
%type <fullTextSearchType> fulltext_search_opt
%type <expr> search_pattern
%type <referenceOptionType> ref_opt on_delete on_update
%type <referenceOnRecord> on_delete_update_opt
%type <attributeReference> references_def
%type <alterTableOptions> alter_option_list
%type <alterTableOption> alter_option alter_table_drop alter_table_alter alter_table_rename alter_table_reindex
%type <renameTableOptions> rename_table_list
%type <renameTableOption> rename_option
%type <alterPartitionOption> alter_partition_option partition_option
%type <alterColPosition> column_position
%type <alterColumnOrder> alter_column_order
%type <alterColumnOrderBy> alter_column_order_list
%type <indexVisibility> visibility
%type <boolVal> auto_update
%type <PartitionNames> AllOrPartitionNameList PartitionNameList

%type <tableOption> table_option
%type <from> from_clause from_opt
%type <where> where_expression_opt having_opt
%type <groupBy> group_by_opt
%type <aliasedTableExpr> aliased_table_name
%type <unionTypeRecord> union_op
%type <parenTableExpr> table_subquery
%type <str> inner_join straight_join outer_join natural_join apply_type dedup_join asof_join
%type <funcType> func_type_opt
%type <funcExpr> function_call_generic
%type <funcExpr> function_call_keyword
%type <funcExpr> function_call_nonkeyword
%type <funcExpr> function_call_aggregate
%type <funcExpr> function_call_window
%type <expr> sample_function_expr

%type <unresolvedName> column_name column_name_unresolved column_decl_name normal_ident
%type <strs> enum_values force_quote_opt force_quote_list infile_or_s3_param infile_or_s3_params credentialsparams credentialsparam create_cdc_opt create_cdc_opts
%type <str> charset_keyword db_name db_name_opt
%type <str> backup_type_opt backup_timestamp_opt
%type <str> not_keyword func_not_keyword
%type <str> non_reserved_keyword
%type <str> equal_opt column_keyword_opt
%type <str> as_opt_id name_string
%type <cstr> ident as_name_opt db_name_ident ident_or_end
%type <str> table_alias unpivot_alias explain_sym prepare_sym deallocate_sym stmt_name reset_sym
%type <unresolvedObjectName> unresolved_object_name table_column_name
%type <unresolvedObjectName> table_name_unresolved
%type <comparisionExpr> like_opt
%type <fullOpt> full_opt
%type <str> database_name_opt auth_string
%type <cstr> constraint_keyword_opt constraint_keyword
%type <userMiscOption> pwd_or_lck pwd_or_lck_opt
//%type <userMiscOptions> pwd_or_lck_list

%type <expr> literal num_literal
%type <expr> predicate
%type <expr> bit_expr interval_expr
%type <expr> simple_expr else_opt
%type <expr> expression value_expression like_escape_opt boolean_primary col_tuple expression_opt
%type <exprs> expression_list_opt
%type <exprs> value_expression_list
%type <exprs> expression_list window_partition_by window_partition_by_opt
%type <expr> datetime_scale_opt datetime_scale
%type <tuple> tuple_expression
%type <comparisonOp> comparison_operator and_or_some
%type <createOption> create_option database_default_option database_safe_default_option
%type <createOptions> create_option_list_opt create_option_list database_default_options database_safe_default_options
%type <ifNotExists> not_exists_opt
%type <defaultOptional> default_opt
%type <sourceOptional> replace_opt
%type <str> database_or_schema
%type <indexType> using_opt using_type
%type <str> opt_lang
%type <indexCategory> index_prefix
%type <keyParts> index_column_list index_column_list_opt
%type <keyPart> index_column
%type <indexOption> index_option_list index_option create_index_option_list create_index_option
%type <roles> role_spec_list using_roles_opt
%type <role> role_spec
%type <cstr> role_name
%type <str> id_only_bare_name generic_function_name
%type <usernameRecord> user_name
%type <user> user_spec drop_user_spec user_spec_with_identified
%type <users> user_spec_list drop_user_spec_list user_spec_list_of_create_user
//%type <tlsOptions> require_clause_opt require_clause require_list
//%type <tlsOption> require_elem
//%type <resourceOptions> conn_option_list conn_options
//%type <resourceOption> conn_option
%type <updateExpr> update_value
%type <updateExprs> update_list on_duplicate_key_update on_duplicate_key_update_opt
%type <completionType> completion_type completion_options
%type <str> password_opt
%type <boolVal> grant_option_opt grant_role_option_opt enforce enforce_opt generated_column_type_opt

%type <varAssignmentExpr> var_assignment
%type <varAssignmentExprs> var_assignment_list
%type <str> var_name equal_or_assignment
%type <strs> var_name_list
%type <expr> set_expr
//%type <setRole> set_role_opt
%type <setDefaultRole> set_default_role_opt
%type <privilege> priv_elem
%type <privileges> priv_list
%type <objectType> object_type
%type <privilegeType> priv_type
%type <privilegeLevel> priv_level
%type <unresolveNames> column_name_list
%type <unresolveNames> partition_column_name_list
%type <unresolveNames> include_decl_name_list
%type <unresolveNames> cluster_decl_name_list
%type <partitionOption> partition_by_opt
%type <clusterByOption> cluster_by_opt
%type <partitionBy> partition_method sub_partition_method sub_partition_opt
%type <windowSpec> window_spec_opt window_spec window_spec_body
%type <windowDefinition> window_definition
%type <windowDefinitions> window_clause_opt window_definition_list
%type <cstr> window_name_opt
%type <frameClause> window_frame_clause window_frame_clause_opt
%type <frameBound> frame_bound frame_bound_start
%type <frameType> frame_type
%type <str> fields_or_columns
%type <int64Val> algorithm_opt partition_num_opt sub_partition_num_opt opt_retry pitr_value sync_interval_opt
%type <boolVal> linear_opt
%type <partition> partition
%type <partitions> partition_list_opt partition_list
%type <values> values_opt
%type <tableOptions> partition_option_list
%type <tableOption> partition_table_option
%type <subPartition> sub_partition
%type <subPartitions> sub_partition_list sub_partition_list_opt
%type <subquery> subquery
%type <incrementByOption> increment_by_opt
%type <minValueOption> min_value_opt
%type <maxValueOption> max_value_opt
%type <startWithOption> start_with_opt
%type <sequenceOptions> sequence_option_list_opt sequence_option_list sequence_option
%type <cycleOption> alter_cycle_opt
%type <alterTypeOption> alter_as_datatype_opt
%type <lengthOpt> length_opt length_option_opt length timestamp_option_opt
%type <lengthScaleOpt> float_length_opt decimal_length_opt
%type <unsignedOpt> unsigned_opt header_opt
%type <int64Val> parallel_opt
%type <unsignedOpt> strict_opt
%type <zeroFillOpt> zero_fill_opt
%type <boolVal> global_scope exists_opt temporary_opt drop_table_opt rollup_opt
%type <item> pwd_expire clear_pwd_opt
%type <str> name_confict separator_opt kmeans_opt
%type <insert> insert_data insert_values
%type <insertRowAlias> insert_row_alias_opt
%type <statement> multi_insert_stmt
%type <multiInsertTarget> multi_insert_into
%type <multiInsertTargets> multi_insert_into_list multi_insert_else_opt
%type <multiInsertWhen> multi_insert_when
%type <multiInsertWhens> multi_insert_when_list
%type <replace> replace_data
%type <rowsExprs> values_list values_list_with_row replace_values_list
%type <str> name_datetime_scale braces_opt name_braces
%type <str> std_dev_pop extended_opt
%type <expr> expr_or_default
%type <exprs> data_values data_opt
%type <exprs> row_value explicit_row_value
%type <boolVal> local_opt
%type <materializedViewRefreshMethod> materialized_view_refresh_method
%type <materializedViewRefreshTiming> materialized_view_refresh_timing materialized_view_refresh_timing_opt
%type <item> materialized_view_refresh_opt
%type <duplicateKey> duplicate_opt
%type <fields> load_fields field_item export_fields
%type <fieldsList> field_item_list
%type <str> field_terminator starting_opt lines_terminated_opt starting lines_terminated
%type <lines> load_lines export_lines_opt
%type <str> export_format_opt
%type <uint64Val> export_splitsize_opt
%type <int64Val> ignore_lines
%type <varExpr> user_variable variable system_variable
%type <varExprs> variable_list user_variable_list
%type <loadColumn> columns_or_variable
%type <loadColumns> columns_or_variable_list columns_or_variable_list_opt
%type <updateExpr> load_set_item
%type <updateExprs> load_set_list load_set_spec_opt
%type <strs> index_name_and_type_opt index_name_list
%type <str> index_name index_type key_or_index_opt key_or_index insert_method_options
// type <str> mo_keywords
%type <properties> properties_list
%type <property> property_elem
%type <assignments> set_value_list
%type <assignment> set_value
%type <str> substr_option
%type <str> time_unit time_stamp_unit
%type <str> get_format_type
%type <whenClause> when_clause
%type <whenClauseList> when_clause_list
%type <withClause> with_clause
%type <cte> common_table_expr
%type <cteList> cte_list

%type <explainOptions> utility_option_list
%type <explainOption> utility_option_elem
%type <str> utility_option_name utility_option_arg
%type <str> explain_option_key
%type <str> explain_format_value trim_direction
%type <str> priority_opt priority quick_opt ignore_opt wild_opt

%type <str> account_name account_role_name
%type <expr> account_name_or_param account_admin_name
%type <accountAuthOption> account_auth_option
%type <alterAccountAuthOption> alter_account_auth_option
%type <accountIdentified> account_identified
%type <accountStatus> account_status_option
%type <accountComment> account_comment_opt
%type <accountCommentOrAttribute> user_comment_or_attribute_opt
%type <stageComment> stage_comment_opt
%type <stageStatus> stage_status_opt
%type <stageUrl> stage_url_opt
%type <stageCredentials> stage_credentials_opt
%type <userIdentified> user_identified user_identified_opt
%type <accountRole> default_role_opt
%type <snapshotObject> snapshot_object_opt
%type <allCDCOption> all_cdc_opt show_cdc_opt drop_cdc_opt

%type <indexHintType> index_hint_type
%type <indexHintScope> index_hint_scope
%type <indexHint> index_hint
%type <indexHintList> index_hint_list index_hint_list_opt

%token <str> KILL
%type <killOption> kill_opt
%token <str> BACKUP FILESYSTEM PARALLELISM RESTORE
%type <statementOption> statement_id_opt
%token <str> QUERY_RESULT
%left <str> RETURNING
%token <str> ARRAY
// Ordered-set aggregate syntax. Keep these tokens at the end of the token
// declarations so adding them does not renumber the existing generated lexer
// constants and downstream serialized plans.
%token <str> WITHIN PERCENTILE_CONT PERCENTILE_DISC
%token <str> ASOF TOLERANCE
// ASOF has higher precedence than the empty table alias. In the only
// ambiguous legacy form, `t asof JOIN u`, this shifts ASOF into table_alias.
// Once an alias or table-factor suffix is complete, ASOF can only be reduced
// as the native join modifier.
%left ASOF
%nonassoc FULL
// Named window clause. Keep new tokens at the end of the token declarations
// so regenerating the parser does not renumber every existing token.
%token <str> WINDOW
%nonassoc WINDOW_NAME_EMPTY
// Explicit MySQL default for value-window null treatment.
%token <str> RESPECT
%left <str> MEMBER
%token <str> AUTO_ID_CACHE
// Shift the contextual SOUNDS LIKE phrase before reducing a bare select alias.
%left <str> SOUNDS
// MySQL SERIAL column-alias type. Keep new tokens after this append-only
// boundary so existing generated lexer constants remain stable.
%token <str> SERIAL
%token <str> FLUSH
%token UNPIVOT
%type<tableLock> table_lock_elem
%type<tableLocks> table_lock_list
%type<tableLockType> table_lock_type

%type<transactionCharacteristic> transaction_characteristic
%type<transactionCharacteristicList> transaction_characteristic_list
%type<isolationLevel> isolation_level
%type<accessMode> access_mode

%type <timeWindow> time_window_opt time_window
%type <timeInterval> interval
%type <timeSliding> sliding_opt
%type <boolVal> gapfill_opt
%type <timeFill> fill_opt
%type <fillMode> fill_mode

%start start_command
// python udf
%type<str> func_handler func_handler_opt
%type <alterTableOptions> alter_add_column_list
%%

start_command:
    stmt_type

stmt_type:
    stmt_list

stmt_list:
    stmt
    {
        if $1 != nil {
            yylex.(*Lexer).AppendStmt($1)
        }
    }
|   flush_privileges_stmt
    {
        yylex.(*Lexer).AppendStmt($1)
    }
|   stmt_list ';' stmt
    {
        yylex.(*Lexer).AppendTopLevelSemicolon($<pos>2)
        if $3 != nil {
            yylex.(*Lexer).AppendStmt($3)
        }
    }
|   stmt_list ';' flush_privileges_stmt
    {
        yylex.(*Lexer).AppendTopLevelSemicolon($<pos>2)
        yylex.(*Lexer).AppendStmt($3)
    }

block_stmt:
    SPBEGIN stmt_list_return END
    {
        $$ = tree.NewCompoundStmt($2)
    }

stmt_list_return:
    block_type_stmt
    {
        $$ = []tree.Statement{$1}
    }
|   stmt_list_return ';' block_type_stmt
    {
        $$ = append($1, $3)
    }

block_type_stmt:
    block_stmt
|   case_stmt
|   if_stmt
|   loop_stmt
|   repeat_stmt
|   while_stmt
|   iterate_stmt
|   leave_stmt
|   normal_stmt
|   declare_stmt
    {
        $$ = $1
    }
|   /* EMPTY */
    {
        $$ = tree.Statement(nil)
    }

stmt:
    block_stmt
    {
        $$ = $1
    }
|   normal_stmt
    {
        $$ = $1
    }
|   declare_stmt
|   transaction_stmt
    {
        $$ = $1
    }
|   /* EMPTY */
    {
        $$ = tree.Statement(nil)
    }

normal_stmt:
    create_stmt
|   upgrade_stmt
|   call_stmt
|   dump_table_stmt
|   mo_dump_stmt
|   insert_stmt
|   replace_stmt
|   delete_stmt
|   merge_stmt
|   drop_stmt
|   remove_stage_files_stmt
|   truncate_table_stmt
|   explain_stmt
|   prepare_stmt
|   deallocate_stmt
|   reset_stmt
|   execute_stmt
|   show_stmt
|   alter_stmt
|   analyze_stmt
|   check_table_stmt
|   show_profile_stmt
|   update_stmt
|   use_stmt
|   set_stmt
|   lock_stmt
|   revoke_stmt
|   grant_stmt
|   load_data_stmt
|   load_table_stmt
|   load_extension_stmt
|   do_stmt
|   perform_stmt
|   values_stmt
|   select_stmt
    {
        $$ = $1
    }
|   kill_stmt
|   backup_stmt
|   snapshot_restore_stmt
|   restore_pitr_stmt
|   pause_cdc_stmt
|   resume_cdc_stmt
|   restart_cdc_stmt
|   resume_ccpr_subscription_stmt
|   pause_ccpr_subscription_stmt
|   branch_stmt
|   refresh_materialized_view_stmt

flush_privileges_stmt:
    FLUSH PRIVILEGES
    {
        $$ = &tree.FlushPrivileges{}
    }

backup_stmt:
    BACKUP STRING FILESYSTEM STRING PARALLELISM STRING backup_type_opt backup_timestamp_opt
	{
        var timestamp = $2
        var isS3 = false
        var dir = $4
        var parallelism = $6
        var option []string
        var backuptype = $7
        var backupts = $8
        $$ = tree.NewBackupStart(timestamp, isS3, dir, parallelism, option, backuptype, backupts)
	}
    | BACKUP STRING S3OPTION '{' infile_or_s3_params '}' backup_type_opt backup_timestamp_opt
    {
        var timestamp = $2
        var isS3 = true
        var dir string
        var parallelism string
        var option = $5
        var backuptype = $7
        var backupts = $8
        $$ = tree.NewBackupStart(timestamp, isS3, dir, parallelism, option, backuptype, backupts)
    }

backup_type_opt:
    {
        $$ = ""
    }
|    TYPE STRING
    {
        $$ = $2
    }

backup_timestamp_opt:
    {
        $$ = ""
    }
|   TIMESTAMP STRING
    {
        $$ = $2
    }

create_cdc_stmt:
    CREATE CDC not_exists_opt ident STRING STRING STRING STRING '{' create_cdc_opts '}' internal_opt
    {
        $$ = &tree.CreateCDC{
             		IfNotExists: $3,
             		TaskName:    tree.Identifier($4.Compare()),
             		SourceUri:   $5,
             		SinkType:    $6,
             		SinkUri:     $7,
             		Tables:      $8,
             		Option:      $10,
             		Internal:    $12,
             	}
    }

create_cdc_opts:
    create_cdc_opt
    {
        $$ = $1
    }
|   create_cdc_opts ',' create_cdc_opt
    {
        $$ = append($1, $3...)
    }
create_cdc_opt:
    {
        $$ = []string{}
    }
|   STRING '=' STRING
    {
        $$ = append($$, $1)
        $$ = append($$, $3)
    }

show_cdc_stmt:
    SHOW CDC show_cdc_opt
    {
        $$ = &tree.ShowCDC{
                    Option:      $3,
        }
    }

pause_cdc_stmt:
    PAUSE CDC all_cdc_opt
    {
        $$ = &tree.PauseCDC{
                    Option:      $3,
        }
    }

drop_cdc_stmt:
    DROP CDC exists_opt drop_cdc_opt internal_opt
    {
        $$ = tree.NewDropCDC($4, $3, $5)
    }

show_cdc_opt:
    {
        $$ = &tree.AllOrNotCDC{
                    All: true,
                    TaskName: "",
        }
    }
|   all_cdc_opt
    {
        $$ = $1
    }

drop_cdc_opt:
    all_cdc_opt
    {
        $$ = $1
    }
|   ident
    %prec CDC_TASK_NAME
    {
        $$ = &tree.AllOrNotCDC{
            All: false,
            TaskName: tree.Identifier($1.Compare()),
        }
    }

all_cdc_opt:
    ALL
    {
        $$ = &tree.AllOrNotCDC{
                    All: true,
                    TaskName: "",
        }
    }
|   TASK ident
    {
        $$ = &tree.AllOrNotCDC{
            All: false,
            TaskName: tree.Identifier($2.Compare()),
        }
    }

resume_cdc_stmt:
    RESUME CDC TASK ident
    {
        $$ = &tree.ResumeCDC{
                    TaskName:    tree.Identifier($4.Compare()),
        }
    }

restart_cdc_stmt:
    RESUME CDC TASK ident STRING
    {
        $$ = &tree.RestartCDC{
                    TaskName:    tree.Identifier($4.Compare()),
        }
    }

create_snapshot_stmt:
    CREATE SNAPSHOT not_exists_opt ident FOR snapshot_object_opt
    {
        $$ = &tree.CreateSnapShot{
            IfNotExists: $3,
            Name: tree.Identifier($4.Compare()),
            Object: $6,
        }
    }

snapshot_object_opt:
    CLUSTER
    {
        spLevel := tree.SnapshotLevelType{
            Level: tree.SNAPSHOTLEVELCLUSTER,
        }
        $$ = tree.ObjectInfo{
            SLevel: spLevel,
            ObjName: "",
        }
    }
|   ACCOUNT ident
    {
        spLevel := tree.SnapshotLevelType{
            Level: tree.SNAPSHOTLEVELACCOUNT,
        }
        $$ = tree.ObjectInfo{
            SLevel: spLevel,
            ObjName: tree.Identifier($2.Compare()),
        }
    }
|   ACCOUNT
    {
        spLevel := tree.SnapshotLevelType{
            Level: tree.SNAPSHOTLEVELACCOUNT,
        }
        $$ = tree.ObjectInfo{
            SLevel: spLevel,
            ObjName: tree.Identifier(""),
        }
    }
|   DATABASE ident
    {
        spLevel := tree.SnapshotLevelType{
            Level: tree.SNAPSHOTLEVELDATABASE,
        }
        $$ = tree.ObjectInfo{
            SLevel: spLevel,
            ObjName: tree.Identifier(yylex.(*Lexer).GetDbOrTblNameCStr($2.Origin()).Compare()),
        }
    }
|   TABLE ident ident
    {
        dbName := yylex.(*Lexer).GetDbOrTblNameCStr($2.Origin()).Compare()
        tableName := yylex.(*Lexer).GetDbOrTblNameCStr($3.Origin()).Compare()
        spLevel := tree.SnapshotLevelType{Level: tree.SNAPSHOTLEVELTABLE}
        $$ = tree.ObjectInfo{
            SLevel: spLevel,
            ObjName: tree.Identifier(dbName + "." + tableName),
            DatabaseName: tree.Identifier(dbName),
            TableName: tree.Identifier(tableName),
        }
    }
|   TABLE ident ident FROM ident PUBLICATION ident
    {
        dbName := yylex.(*Lexer).GetDbOrTblNameCStr($2.Origin()).Compare()
        tableName := yylex.(*Lexer).GetDbOrTblNameCStr($3.Origin()).Compare()
        spLevel := tree.SnapshotLevelType{Level: tree.SNAPSHOTLEVELTABLE}
        $$ = tree.ObjectInfo{
            SLevel: spLevel,
            ObjName: tree.Identifier(dbName + "." + tableName),
            DatabaseName: tree.Identifier(dbName),
            TableName: tree.Identifier(tableName),
            AccountName: tree.Identifier($5.Compare()),
            PubName: tree.Identifier($7.Compare()),
        }
    }
|   DATABASE ident FROM ident PUBLICATION ident
    {
        spLevel := tree.SnapshotLevelType{
            Level: tree.SNAPSHOTLEVELDATABASE,
        }
        $$ = tree.ObjectInfo{
            SLevel: spLevel,
            ObjName: tree.Identifier(yylex.(*Lexer).GetDbOrTblNameCStr($2.Origin()).Compare()),
            AccountName: tree.Identifier($4.Compare()),
            PubName: tree.Identifier($6.Compare()),
        }
    }
|   ACCOUNT FROM ident PUBLICATION ident
    {
        spLevel := tree.SnapshotLevelType{
            Level: tree.SNAPSHOTLEVELACCOUNT,
        }
        $$ = tree.ObjectInfo{
            SLevel: spLevel,
            AccountName: tree.Identifier($3.Compare()),
            PubName: tree.Identifier($5.Compare()),
        }
    }

create_pitr_stmt:
    CREATE PITR not_exists_opt ident FOR ACCOUNT RANGE pitr_value STRING internal_opt
    {
        $$ = &tree.CreatePitr{
            IfNotExists: $3,
            Name: tree.Identifier($4.Compare()),
            Level: tree.PITRLEVELACCOUNT,
            PitrValue: $8,
            PitrUnit: $9,
            Internal: $10,
        }
    }
|   CREATE PITR not_exists_opt ident FOR CLUSTER RANGE pitr_value STRING internal_opt
    {
       $$ = &tree.CreatePitr{
            IfNotExists: $3,
            Name: tree.Identifier($4.Compare()),
            Level: tree.PITRLEVELCLUSTER,
            PitrValue: $8,
            PitrUnit: $9,
            Internal: $10,
        }
    }
|   CREATE PITR not_exists_opt ident FOR ACCOUNT ident RANGE pitr_value STRING internal_opt
    {
       $$ = &tree.CreatePitr{
            IfNotExists: $3,
            Name: tree.Identifier($4.Compare()),
            Level: tree.PITRLEVELACCOUNT,
            AccountName: tree.Identifier($7.Compare()),
            PitrValue: $9,
            PitrUnit: $10,
            Internal: $11,
        }
    }
|   CREATE PITR not_exists_opt ident FOR DATABASE ident RANGE pitr_value STRING internal_opt
    {
        $$ = &tree.CreatePitr{
            IfNotExists: $3,
            Name: tree.Identifier($4.Compare()),
            Level: tree.PITRLEVELDATABASE,
            DatabaseName: tree.Identifier(yylex.(*Lexer).GetDbOrTblNameCStr($7.Origin()).Compare()),
            PitrValue: $9,
            PitrUnit: $10,
            Internal: $11,
        }
    }
|   CREATE PITR not_exists_opt ident FOR TABLE ident ident RANGE pitr_value STRING internal_opt
    {
        $$ = &tree.CreatePitr{
            IfNotExists: $3,
            Name: tree.Identifier($4.Compare()),
            Level: tree.PITRLEVELTABLE,
            DatabaseName: tree.Identifier(yylex.(*Lexer).GetDbOrTblNameCStr($7.Origin()).Compare()),
            TableName: tree.Identifier(yylex.(*Lexer).GetDbOrTblNameCStr($8.Origin()).Compare()),
            PitrValue: $10,
            PitrUnit: $11,
            Internal: $12,
        }
    }
|   CREATE PITR not_exists_opt ident RANGE pitr_value STRING internal_opt
    {
        $$ = &tree.CreatePitr{
            IfNotExists: $3,
            Name: tree.Identifier($4.Compare()),
            Level: tree.PITRLEVELACCOUNT,
            PitrValue: $6,
            PitrUnit: $7,
            Internal: $8,
        }
    }
|   CREATE PITR not_exists_opt ident FOR DATABASE ident TABLE ident RANGE pitr_value STRING internal_opt
    {
         $$ = &tree.CreatePitr{
            IfNotExists: $3,
            Name: tree.Identifier($4.Compare()),
            Level: tree.PITRLEVELTABLE,
            DatabaseName: tree.Identifier(yylex.(*Lexer).GetDbOrTblNameCStr($7.Origin()).Compare()),
            TableName: tree.Identifier(yylex.(*Lexer).GetDbOrTblNameCStr($9.Origin()).Compare()),
            PitrValue: $11,
            PitrUnit: $12,
            Internal: $13,
        }
    }

pitr_value:
    INTEGRAL
    {
        value, ok := signedIntegral(yylex, $1)
        if !ok { goto ret1 }
        $$ = value
    }
   

snapshot_restore_stmt:
    RESTORE DATABASE restore_db_scope restore_snapshot_name restore_to_account_name_opt
    {
        var account tree.Identifier
        var database tree.Identifier
        switch len($3) {
        case 1:
            database = $3[0]
        case 2:
            account = $3[0]
            database = $3[1]
        default:
            yylex.Error("invalid restore database target")
            goto ret1
        }

        snapshotName := tree.Identifier($4)
        result := &tree.RestoreSnapShot{
            Level:        tree.RESTORELEVELDATABASE,
            DatabaseName: database,
            SnapShotName: snapshotName,
        }

        if len(account) > 0 {
            result.AccountName = account
        }

        if len($5) > 0 {
            result.ToAccountName = tree.Identifier($5)
        }

        $$ = result
    }
|   RESTORE DATABASE ident FROM SNAPSHOT restore_snapshot_from_name
    {
        yylex.Error(restoreSnapshotFromSyntaxHint)
        goto ret1
    }
|   RESTORE DATABASE ident '.' ident FROM SNAPSHOT restore_snapshot_from_name
    {
        yylex.Error(restoreSnapshotFromSyntaxHint)
        goto ret1
    }
|   RESTORE TABLE restore_table_scope restore_snapshot_name restore_to_account_name_opt
    {
        var account tree.Identifier
        var database tree.Identifier
        var table tree.Identifier

        switch len($3) {
        case 2:
            database = $3[0]
            table = $3[1]
        case 3:
            account = $3[0]
            database = $3[1]
            table = $3[2]
        default:
            yylex.Error("invalid restore table target")
            goto ret1
        }

        snapshotName := tree.Identifier($4)
        result := &tree.RestoreSnapShot{
            Level:        tree.RESTORELEVELTABLE,
            DatabaseName: database,
            TableName:    table,
            SnapShotName: snapshotName,
        }

        if len(account) > 0 {
            result.AccountName = account
        }

        if len($5) > 0 {
            result.ToAccountName = tree.Identifier($5)
        }

        $$ = result
    }
|   RESTORE CLUSTER restore_snapshot_name
    {
        $$ = &tree.RestoreSnapShot{
            Level:        tree.RESTORELEVELCLUSTER,
            SnapShotName: tree.Identifier($3),
        }
    }
|   RESTORE ACCOUNT ident restore_snapshot_name restore_to_account_name_opt
    {
        result := &tree.RestoreSnapShot{
            Level:        tree.RESTORELEVELACCOUNT,
            AccountName:  tree.Identifier($3.Compare()),
            SnapShotName: tree.Identifier($4),
        }

        if len($5) > 0 {
            result.ToAccountName = tree.Identifier($5)
        }

        $$ = result
    }
|   RESTORE ACCOUNT ident DATABASE ident FROM SNAPSHOT restore_snapshot_from_name
    {
        yylex.Error(restoreSnapshotFromSyntaxHint)
        goto ret1
    }

restore_db_scope:
    ident
    {
        $$ = tree.IdentifierList{tree.Identifier(yylex.(*Lexer).GetDbOrTblNameCStr($1.Origin()).Compare())}
    }
|   ident '.' ident
    {
        $$ = tree.IdentifierList{
            tree.Identifier($1.Compare()),
            tree.Identifier(yylex.(*Lexer).GetDbOrTblNameCStr($3.Origin()).Compare()),
        }
    }

restore_table_scope:
    ident '.' ident
    {
        $$ = tree.IdentifierList{
            tree.Identifier(yylex.(*Lexer).GetDbOrTblNameCStr($1.Origin()).Compare()),
            tree.Identifier(yylex.(*Lexer).GetDbOrTblNameCStr($3.Origin()).Compare()),
        }
    }
|   ident '.' ident '.' ident
    {
        $$ = tree.IdentifierList{
            tree.Identifier($1.Compare()),
            tree.Identifier(yylex.(*Lexer).GetDbOrTblNameCStr($3.Origin()).Compare()),
            tree.Identifier(yylex.(*Lexer).GetDbOrTblNameCStr($5.Origin()).Compare()),
        }
    }

restore_snapshot_name:
    '{' SNAPSHOT '=' ident '}'
    {
        $$ = $4.Compare()
    }
|   '{' SNAPSHOT '=' STRING '}' {
        yylex.(*Lexer).markDigestNames($<pos>4)
        $$ = strings.ToLower($4)
    }

restore_snapshot_from_name:
    ident
    {
        $$ = $1.Compare()
    }
|   STRING
    {
        $$ = $1
    }

restore_to_account_name_opt:
    {
        $$ = ""
    }
|   TO ACCOUNT ident
    {
        $$ = $3.Compare()
    }

restore_pitr_stmt:
   RESTORE FROM PITR ident STRING
   {
       $$ = &tree.RestorePitr{
           Level: tree.RESTORELEVELACCOUNT,
           Name: tree.Identifier($4.Compare()),
           TimeStamp: $5,
       }
   }
|  RESTORE DATABASE ident FROM PITR ident STRING
   {
       $$ = &tree.RestorePitr{
            Level: tree.RESTORELEVELDATABASE,
            DatabaseName: tree.Identifier(yylex.(*Lexer).GetDbOrTblNameCStr($3.Origin()).Compare()),
            Name: tree.Identifier($6.Compare()),
            TimeStamp: $7,
       }
   }
|  RESTORE ACCOUNT ident DATABASE ident FROM PITR ident STRING
   {
       $$ = &tree.RestorePitr{
            Level: tree.RESTORELEVELDATABASE,
            AccountName: tree.Identifier($3.Compare()),
            DatabaseName: tree.Identifier(yylex.(*Lexer).GetDbOrTblNameCStr($5.Origin()).Compare()),
            Name: tree.Identifier($8.Compare()),
            TimeStamp: $9,
       }
   }
|   RESTORE DATABASE ident TABLE ident FROM PITR ident STRING
   {
      $$ = &tree.RestorePitr{
            Level: tree.RESTORELEVELTABLE,
            DatabaseName: tree.Identifier(yylex.(*Lexer).GetDbOrTblNameCStr($3.Origin()).Compare()),
            TableName: tree.Identifier(yylex.(*Lexer).GetDbOrTblNameCStr($5.Origin()).Compare()),
            Name: tree.Identifier($8.Compare()),
            TimeStamp: $9,
       }
   }
|   RESTORE ACCOUNT ident DATABASE ident TABLE ident FROM PITR ident STRING
    {
      $$ = &tree.RestorePitr{
            Level: tree.RESTORELEVELTABLE,
            AccountName: tree.Identifier($3.Compare()),
            DatabaseName: tree.Identifier(yylex.(*Lexer).GetDbOrTblNameCStr($5.Origin()).Compare()),
            TableName: tree.Identifier(yylex.(*Lexer).GetDbOrTblNameCStr($7.Origin()).Compare()),
            Name: tree.Identifier($10.Compare()),
            TimeStamp: $11,
       }
    }
|  RESTORE ACCOUNT ident FROM PITR ident STRING as_name_opt
    {
        $$ = &tree.RestorePitr{
           Level: tree.RESTORELEVELACCOUNT,
           AccountName: tree.Identifier($3.Compare()),
           Name: tree.Identifier($6.Compare()),
           TimeStamp: $7,
           SrcAccountName: tree.Identifier($8.Compare()),
       }
    }
|  RESTORE CLUSTER FROM PITR ident STRING
    {
        $$ = &tree.RestorePitr{
            Level: tree.RESTORELEVELCLUSTER,
            Name: tree.Identifier($5.Compare()),
            TimeStamp: $6,
        }
    }

kill_stmt:
    KILL kill_opt INTEGRAL statement_id_opt
    {
        var connectionId uint64
        switch v := $3.(type) {
        case uint64:
	    connectionId = v
        case int64:
	    connectionId = uint64(v)
        default:
	    yylex.Error("parse integral fail")
		goto ret1
        }

	$$ = &tree.Kill{
            Option: $2,
            ConnectionId: connectionId,
            StmtOption:  $4,
	}
    }

kill_opt:
{
    $$ = tree.KillOption{
        Exist: false,
    }
}
| CONNECTION
{
    $$ = tree.KillOption{
	Exist: true,
	Typ: tree.KillTypeConnection,
    }
}
| QUERY
{
    $$ = tree.KillOption{
	Exist: true,
	Typ: tree.KillTypeQuery,
    }
}

statement_id_opt:
{
    $$ = tree.StatementOption{
        Exist: false,
    }
}
| STRING
{
    $$ = tree.StatementOption{
        Exist: true,
        StatementId: $1,
    }
}

call_stmt:
    CALL proc_name '(' expression_list_opt ')'
    {
        $$ = &tree.CallStmt{
            Name: $2,
            Args: $4,
        }
    }

leave_stmt:
    LEAVE ident
    {
        $$ = &tree.LeaveStmt{
            Name: tree.Identifier($2.Compare()),
        }
    }

iterate_stmt:
    ITERATE ident
    {
        $$ = &tree.IterateStmt{
            Name: tree.Identifier($2.Compare()),
        }
    }

while_stmt:
    WHILE expression DO stmt_list_return END WHILE
    {
        $$ = &tree.WhileStmt{
            Name: "",
            Cond: $2,
            Body: $4,
        }
    }
|   ident ':' WHILE expression DO stmt_list_return END WHILE ident
    {
        $$ = &tree.WhileStmt{
            Name: tree.Identifier($1.Compare()),
            Cond: $4,
            Body: $6,
        }
    }

repeat_stmt:
    REPEAT stmt_list_return UNTIL expression END REPEAT
    {
        $$ = &tree.RepeatStmt{
            Name: "",
            Body: $2,
            Cond: $4,
        }
    }
|    ident ':' REPEAT stmt_list_return UNTIL expression END REPEAT ident
    {
        $$ = &tree.RepeatStmt{
            Name: tree.Identifier($1.Compare()),
            Body: $4,
            Cond: $6,
        }
    }

loop_stmt:
    LOOP stmt_list_return END LOOP
    {
        $$ = &tree.LoopStmt{
            Name: "",
            Body: $2,
        }
    }
|   ident ':' LOOP stmt_list_return END LOOP loop_end_label_opt
    {
        $$ = &tree.LoopStmt{
            Name: tree.Identifier($1.Compare()),
            Body: $4,
        }
    }

// The opening label supplies the loop name. The closing label is optional.
loop_end_label_opt:
    /* empty */
|   ident

if_stmt:
    IF expression THEN stmt_list_return elseif_clause_list_opt else_clause_opt2 END IF
    {
        $$ = &tree.IfStmt{
            Cond: $2,
            Body: $4,
            Elifs: $5,
            Else: $6,
        }
    }

elseif_clause_list_opt:
    {
        $$ = nil
    }
|    elseif_clause_list
    {
        $$ = $1
    }

elseif_clause_list:
    elseif_clause
    {
        $$ = []*tree.ElseIfStmt{$1}
    }
|   elseif_clause_list elseif_clause
    {
        $$ = append($1, $2)
    }

elseif_clause:
    ELSEIF expression THEN stmt_list_return
    {
        $$ = &tree.ElseIfStmt{
            Cond: $2,
            Body: $4,
        }
    }

case_stmt:
    CASE expression when_clause_list2 else_clause_opt2 END CASE
    {
        $$ = &tree.CaseStmt{
            Expr: $2,
            Whens: $3,
            Else: $4,
        }
    }

when_clause_list2:
    when_clause2
    {
        $$ = []*tree.WhenStmt{$1}
    }
|   when_clause_list2 when_clause2
    {
        $$ = append($1, $2)
    }

when_clause2:
    WHEN expression THEN stmt_list_return
    {
        $$ = &tree.WhenStmt{
            Cond: $2,
            Body: $4,
        }
    }

else_clause_opt2:
    /* empty */
    {
        $$ = nil
    }
|   ELSE stmt_list_return
    {
        $$ = $2
    }

mo_dump_stmt:
   MODUMP QUERY_RESULT STRING INTO STRING export_fields export_lines_opt header_opt max_file_size_opt force_quote_opt
    {
        ep := &tree.ExportParam{
		Outfile:    true,
		QueryId:    $3,
		FilePath :  $5,
		Fields:     $6,
		Lines:      $7,
		Header:     $8,
		MaxFileSize:uint64($9)*1024,
		ForceQuote: $10,
	}
        $$ = &tree.MoDump{
            ExportParams: ep,
        }
    }

load_data_stmt:
    LOAD DATA local_opt load_param_opt duplicate_opt INTO TABLE table_name tail_param_opt parallel_opt strict_opt
    {
        $$ = &tree.Load{
            Local: $3,
            Param: $4,
            DuplicateHandling: $5,
            Table: $8,
        }
        $$.(*tree.Load).Param.Tail = $9
		setLoadParallelOption($$.(*tree.Load).Param, $10)
        $$.(*tree.Load).Param.Strict = $11
    }
|   LOAD DATA local_opt load_param_opt duplicate_opt mcap_load_mappings parallel_opt strict_opt
    {
        $$ = &tree.Load{
            Local: $3,
            Param: $4,
            DuplicateHandling: $5,
            Table: $6[0].Table,
            MCAPMappings: $6,
        }
        $4.Tail = &tree.TailParameter{}
        setLoadParallelOption($4, $7)
        $4.Strict = $8
    }

mcap_load_mappings:
    mcap_load_mapping
    {
        $$ = []tree.MCAPMapping{$1}
    }
|   mcap_load_mappings ',' mcap_load_mapping
    {
        $$ = append($1, $3)
    }

mcap_load_mapping:
    INTO TABLE table_name FROM STRING column_list_opt
    {
        $$ = tree.MCAPMapping{Table: $3, Topic: $5, Columns: $6}
    }


dump_table_stmt:
    DUMP TABLE table_name TO STRING
    {
        $$ = &tree.DumpTable{Table: $3, Path: $5}
    }
|   DUMP TABLE table_name TO STRING METADATA ONLY
    {
        $$ = &tree.DumpTable{Table: $3, Path: $5, MetadataOnly: true}
    }

load_table_stmt:
    LOAD TABLE table_name FROM STRING
    {
        $$ = &tree.LoadTable{Table: $3, Path: $5}
    }
|   LOAD TABLE table_name FROM STRING WITH RELEASE STRING CHECKSUM STRING
    {
        $$ = &tree.LoadTable{Table: $3, Path: $5, Source: &tree.TableDumpSource{Release: $8, Checksum: $10}}
    }

load_extension_stmt:
    LOAD extension_name
    {
        $$ = &tree.LoadExtension{
            Name: tree.Identifier($2),
        }
    }

load_set_spec_opt:
    {
        $$ = nil
    }
|   SET load_set_list
    {
        $$ = $2
    }

load_set_list:
    load_set_item
    {
        $$ = tree.UpdateExprs{$1}
    }
|   load_set_list ',' load_set_item
    {
        $$ = append($1, $3)
    }

load_set_item:
    normal_ident '=' DEFAULT
    {
        $$ = &tree.UpdateExpr{
            Names: []*tree.UnresolvedName{$1},
            Expr: &tree.DefaultVal{},
        }
    }
|   normal_ident '=' expression
    {
        $$ = &tree.UpdateExpr{
            Names: []*tree.UnresolvedName{$1},
            Expr: $3,
        }
    }

parallel_opt:
    {
		$$ = -1
    }
|   PARALLEL STRING
    {
        str := strings.ToLower($2)
        if str == "true" {
			$$ = 1
        } else if str == "false" {
			$$ = 0
        } else {
            yylex.Error("error parallel flag")
            goto ret1
        }
    }
strict_opt:
    {
        $$ = true
    }
|   STRICT STRING
    {
        str := strings.ToLower($2)
        if str == "true" {
            $$ = true
        } else if str == "false" {
            $$ = false
        } else {
            yylex.Error("error strict flag")
            goto ret1
        }
    }

normal_ident:
    ident
    {
        $$ = tree.NewUnresolvedName($1)
    }
|   ident '.' ident
    {
        tblNameCStr := yylex.(*Lexer).GetDbOrTblNameCStr($1.Origin())
        $$ = tree.NewUnresolvedName(tblNameCStr, $3)
    }
|   ident '.' ident '.' ident
    {
        dbNameCStr := yylex.(*Lexer).GetDbOrTblNameCStr($1.Origin())
        tblNameCStr := yylex.(*Lexer).GetDbOrTblNameCStr($3.Origin())
        $$ = tree.NewUnresolvedName(dbNameCStr, tblNameCStr, $5)
    }
|   END {
        yylex.(*Lexer).markDigestToken($<pos>1, ID)
        $$ = tree.NewUnresolvedName(tree.NewCStr($1, 1))
    }

columns_or_variable_list_opt:
    {
        $$ = nil
    }
|   '(' ')'
    {
        $$ = nil
    }
|   '(' columns_or_variable_list ')'
    {
        $$ = $2
    }

columns_or_variable_list:
    columns_or_variable
    {
        switch $1.(type) {
        case *tree.UnresolvedName:
            $$ = []tree.LoadColumn{$1.(*tree.UnresolvedName)}
        case *tree.VarExpr:
            $$ = []tree.LoadColumn{$1.(*tree.VarExpr)}
        }
    }
|   columns_or_variable_list ',' columns_or_variable
    {
        switch $3.(type) {
        case *tree.UnresolvedName:
            $$ = append($1, $3.(*tree.UnresolvedName))
        case *tree.VarExpr:
            $$ = append($1, $3.(*tree.VarExpr))
        }
    }

columns_or_variable:
    column_decl_name
    {
        $$ = $1
    }
|   user_variable
    {
        $$ = $1
    }

variable_list:
    variable
    {
        $$ = []*tree.VarExpr{$1}
    }
|   variable_list ',' variable
    {
        $$ = append($1, $3)
    }

user_variable_list:
    user_variable
    {
        $$ = []*tree.VarExpr{$1}
    }
|   user_variable_list ',' user_variable
    {
        $$ = append($1, $3)
    }

variable:
    system_variable
    {
        $$ = $1
    }
|   user_variable
    {
        $$ = $1
    }

system_variable:
    AT_AT_ID
    {
        v := strings.ToLower($1)
        var isGlobal bool
        if strings.HasPrefix(v, "global.") {
			isGlobal = true
			v = strings.TrimPrefix(v, "global.")
		} else if strings.HasPrefix(v, "session.") {
			v = strings.TrimPrefix(v, "session.")
		} else if strings.HasPrefix(v, "local.") {
			v = strings.TrimPrefix(v, "local.")
		}
        $$ = &tree.VarExpr{
            Name: v,
            System: true,
            Global: isGlobal,
        }
    }

user_variable:
    AT_ID
    {
//        vs := strings.Split($1, ".")
//        var r string
//        if len(vs) == 2 {
//           r = vs[1]
//        } else if len(vs) == 1 {
//           r = vs[0]
//        } else {
//            yylex.Error("variable syntax error")
//            goto ret1
//        }
        $$ = &tree.VarExpr{
            Name: $1,
            System: false,
            Global: false,
        }
    }

ignore_lines:
    {
        $$ = 0
    }
|   IGNORE INTEGRAL LINES
    {
        value, ok := signedIntegral(yylex, $2)
        if !ok { goto ret1 }
        $$ = value
    }
|   IGNORE INTEGRAL ROWS
    {
        value, ok := signedIntegral(yylex, $2)
        if !ok { goto ret1 }
        $$ = value
    }

load_lines:
    {
        $$ = nil
    }
|   LINES starting lines_terminated_opt
    {
        $$ = &tree.Lines{
            StartingBy: $2,
            TerminatedBy: &tree.Terminated{
                Value : $3,
            },
        }
    }
|   LINES lines_terminated starting_opt
    {
        $$ = &tree.Lines{
            StartingBy: $3,
            TerminatedBy: &tree.Terminated{
                Value : $2,
	        },
        }
    }

starting_opt:
    {
        $$ = ""
    }
|   starting

starting:
    STARTING BY STRING
    {
        $$ = $3
    }

lines_terminated_opt:
    {
        $$ = "\n"
    }
|   lines_terminated

lines_terminated:
    TERMINATED BY STRING
    {
        $$ = $3
    }

load_fields:
    {
        $$ = nil
    }
|   fields_or_columns field_item_list
    {
        res := &tree.Fields{
            Terminated: &tree.Terminated{
                Value: "\t",
            },
            EnclosedBy: &tree.EnclosedBy{
                Value: byte(0),
            },
        }
        for _, f := range $2 {
            if f.Terminated != nil {
                res.Terminated = f.Terminated
            }
            if f.Optionally {
                res.Optionally = f.Optionally
            }
            if f.EnclosedBy != nil {
                res.EnclosedBy = f.EnclosedBy
            }
            if f.EscapedBy != nil {
                res.EscapedBy = f.EscapedBy
            }
        }
        $$ = res
    }

field_item_list:
    field_item
    {
        $$ = []*tree.Fields{$1}
    }
|   field_item_list field_item
    {
        $$ = append($1, $2)
    }

field_item:
    TERMINATED BY field_terminator
    {
        $$ = &tree.Fields{
            Terminated: &tree.Terminated{
                Value: $3,
            },
        }
    }
|   OPTIONALLY ENCLOSED BY field_terminator
    {
        str := $4
        if str != "\\" && len(str) > 1 {
            yylex.Error("error field terminator")
            goto ret1
        }
        var b byte
        if len(str) != 0 {
            b = byte(str[0])
        } else {
            b = 0
        }
        $$ = &tree.Fields{
            Optionally: true,
            EnclosedBy: &tree.EnclosedBy{
                Value: b,
            },
        }
    }
|   ENCLOSED BY field_terminator
    {
        str := $3
        if str != "\\" && len(str) > 1 {
            yylex.Error("error field terminator")
            goto ret1
        }
        var b byte
        if len(str) != 0 {
           b = byte(str[0])
        } else {
           b = 0
        }
        $$ = &tree.Fields{
            EnclosedBy: &tree.EnclosedBy{
                Value: b,
            },
        }
    }
|   ESCAPED BY field_terminator
    {
        str := $3
        if str != "\\" && len(str) > 1 {
            yylex.Error("error field terminator")
            goto ret1
        }
        var b byte
        if len(str) != 0 {
           b = byte(str[0])
        } else {
           b = 0
        }
        $$ = &tree.Fields{
            EscapedBy: &tree.EscapedBy{
                Value: b,
            },
        }
    }

field_terminator:
    STRING
// |   HEXNUM
// |   BIT_LITERAL

duplicate_opt:
    {
        $$ = &tree.DuplicateKeyError{}
    }
|   IGNORE
    {
        $$ = &tree.DuplicateKeyIgnore{}
    }
|   REPLACE
    {
        $$ = &tree.DuplicateKeyReplace{}
    }

local_opt:
    {
        $$ = false
    }
|   LOCAL
    {
        $$ = true
    }

grant_stmt:
    GRANT priv_list ON object_type priv_level TO role_spec_list grant_option_opt
    {
        $$ = &tree.Grant{
            Typ: tree.GrantTypePrivilege,
            GrantPrivilege: tree.GrantPrivilege{
                Privileges: $2,
                ObjType: $4,
                Level: $5,
                Roles: $7,
                GrantOption: $8,
            },
        }
    }
|   GRANT priv_list ON priv_level TO role_spec_list grant_option_opt
    {
        // MySQL permits omitting object_type in `GRANT priv ON level`; the
        // omitted form defaults to TABLE and shares the parse of the
        // keyword form downstream.
        $$ = &tree.Grant{
            Typ: tree.GrantTypePrivilege,
            GrantPrivilege: tree.GrantPrivilege{
                Privileges: $2,
                ObjType: tree.OBJECT_TYPE_TABLE,
                Level: $4,
                Roles: $6,
                GrantOption: $7,
            },
        }
    }
|   GRANT role_spec_list TO drop_user_spec_list grant_role_option_opt
    {
        $$ = &tree.Grant{
            Typ: tree.GrantTypeRole,
            GrantRole:tree.GrantRole{
                Roles: $2,
                Users: $4,
                GrantOption: $5,
            },
        }
    }
|   GRANT PROXY ON user_spec TO user_spec_list grant_option_opt
    {
        $$ =  &tree.Grant{
            Typ: tree.GrantTypeProxy,
            GrantProxy:tree.GrantProxy{
                ProxyUser: $4,
                Users: $6,
                GrantOption: $7,
            },
        }

    }

grant_option_opt:
    {
        $$ = false
    }
|   WITH GRANT OPTION
    {
        $$ = true
    }
// |    WITH MAX_QUERIES_PER_HOUR INTEGRAL
// |    WITH MAX_UPDATES_PER_HOUR INTEGRAL
// |    WITH MAX_CONNECTIONS_PER_HOUR INTEGRAL
// |    WITH MAX_USER_CONNECTIONS INTEGRAL

// The role grant accepts MySQL 8.0's WITH ADMIN OPTION alongside the legacy
// WITH GRANT OPTION; both set the same GrantRole.GrantOption flag, persisted
// as with_grant_option and enforced on re-grants. Privilege and proxy grants
// keep grant_option_opt and therefore reject ADMIN.
grant_role_option_opt:
    {
        $$ = false
    }
|   WITH GRANT OPTION
    {
        $$ = true
    }
|   WITH ADMIN OPTION
    {
        $$ = true
    }

revoke_stmt:
    REVOKE exists_opt  priv_list ON object_type priv_level FROM role_spec_list
    {
        $$ = &tree.Revoke{
            Typ: tree.RevokeTypePrivilege,
            RevokePrivilege: tree.RevokePrivilege{
                IfExists: $2,
                Privileges: $3,
                ObjType: $5,
                Level: $6,
                Roles: $8,
            },
        }
    }
|   REVOKE exists_opt priv_list ON priv_level FROM role_spec_list
    {
        // MySQL permits omitting object_type in `REVOKE priv ON level`; the
        // omitted form defaults to TABLE and revokes the same grants as the
        // keyword form.
        $$ = &tree.Revoke{
            Typ: tree.RevokeTypePrivilege,
            RevokePrivilege: tree.RevokePrivilege{
                IfExists: $2,
                Privileges: $3,
                ObjType: tree.OBJECT_TYPE_TABLE,
                Level: $5,
                Roles: $7,
            },
        }
    }
|   REVOKE exists_opt role_spec_list FROM user_spec_list
    {
        $$ = &tree.Revoke{
            Typ: tree.RevokeTypeRole,
            RevokeRole: tree.RevokeRole{
                IfExists: $2,
                Roles: $3,
                Users: $5,
            },
        }
    }

priv_level:
    '*'
    {
        $$ = &tree.PrivilegeLevel{
            Level: tree.PRIVILEGE_LEVEL_TYPE_STAR,
        }
    }
|   '*' '.' '*'
    {
        $$ = &tree.PrivilegeLevel{
            Level: tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR,
        }
    }
|   ident '.' '*'
    {
        tblName := yylex.(*Lexer).GetDbOrTblName($1.Origin())
        $$ = &tree.PrivilegeLevel{
            Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR,
            DbName: tblName,
        }
    }
|   ident '.' ident
    {
        dbName := yylex.(*Lexer).GetDbOrTblName($1.Origin())
        tblName := yylex.(*Lexer).GetDbOrTblName($3.Origin())
        $$ = &tree.PrivilegeLevel{
            Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
            DbName: dbName,
            TabName: tblName,
        }
    }
|   ident
    {
        tblName := yylex.(*Lexer).GetDbOrTblName($1.Origin())
        $$ = &tree.PrivilegeLevel{
            Level: tree.PRIVILEGE_LEVEL_TYPE_TABLE,
            TabName: tblName,
        }
    }

object_type:
    TABLE
    {
        $$ = tree.OBJECT_TYPE_TABLE
    }
|   DATABASE
    {
        $$ = tree.OBJECT_TYPE_DATABASE
    }
|   FUNCTION
    {
        $$ = tree.OBJECT_TYPE_FUNCTION
    }
|   PROCEDURE
    {
        $$ = tree.OBJECT_TYPE_PROCEDURE
    }
|   VIEW
    {
        $$ = tree.OBJECT_TYPE_VIEW
    }
|   PROPERTY GRAPH
    {
        $$ = tree.OBJECT_TYPE_PROPERTY_GRAPH
    }
|   ACCOUNT
    {
        $$ = tree.OBJECT_TYPE_ACCOUNT
    }

priv_list:
    priv_elem
    {
        $$ = []*tree.Privilege{$1}
    }
|   priv_list ',' priv_elem
    {
        $$ = append($1, $3)
    }

priv_elem:
    priv_type
    {
        $$ = &tree.Privilege{
            Type: $1,
            ColumnList: nil,
        }
    }
|   priv_type '(' column_name_list ')'
    {
        $$ = &tree.Privilege{
            Type: $1,
            ColumnList: $3,
        }
    }

column_name_list:
    column_name
    {
        $$ = []*tree.UnresolvedName{$1}
    }
|   column_name_list ',' column_name
    {
        $$ = append($1, $3)
    }

priv_type:
    ALL
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_ALL
    }
|    CREATE ACCOUNT
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_CREATE_ACCOUNT
    }
|    DROP ACCOUNT
        {
            $$ = tree.PRIVILEGE_TYPE_STATIC_DROP_ACCOUNT
        }
|    ALTER ACCOUNT
        {
                $$ = tree.PRIVILEGE_TYPE_STATIC_ALTER_ACCOUNT
        }
|    UPGRADE ACCOUNT
	{
		$$ = tree.PRIVILEGE_TYPE_STATIC_UPGRADE_ACCOUNT
	}
|    ALL PRIVILEGES
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_ALL
    }
|    ALTER TABLE
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_ALTER_TABLE
    }
|    ALTER VIEW
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_ALTER_VIEW
    }
|    CREATE
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_CREATE
    }
|    CREATE USER
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_CREATE_USER
    }
|    DROP USER
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_DROP_USER
    }
|    ALTER USER
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_ALTER_USER
    }
|    CREATE TABLESPACE
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_CREATE_TABLESPACE
    }
|    TRIGGER
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_TRIGGER
    }
|    DELETE
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_DELETE
    }
|    DROP TABLE
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_DROP_TABLE
    }
|    DROP VIEW
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_DROP_VIEW
    }
|    EXECUTE
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_EXECUTE
    }
|    INDEX
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_INDEX
    }
|    INSERT
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_INSERT
    }
|    SELECT
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_SELECT
    }
|    SUPER
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_SUPER
    }
|    CREATE DATABASE
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_CREATE_DATABASE
    }
|    DROP DATABASE
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_DROP_DATABASE
    }
|    SHOW DATABASES
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_SHOW_DATABASES
    }
|    CONNECT
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_CONNECT
    }
|    MANAGE GRANTS
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_MANAGE_GRANTS
    }
|    OWNERSHIP
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_OWNERSHIP
    }
|    SHOW TABLES
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_SHOW_TABLES
    }
|    CREATE TABLE
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_CREATE_TABLE
    }
|    UPDATE
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_UPDATE
    }
|    GRANT OPTION
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_GRANT_OPTION
    }
|    REFERENCES
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_REFERENCES
    }
|    REFERENCE
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_REFERENCE
    }
|    REPLICATION SLAVE
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_REPLICATION_SLAVE
    }
|    REPLICATION CLIENT
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_REPLICATION_CLIENT
    }
|    USAGE
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_USAGE
    }
|    RELOAD
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_RELOAD
    }
|    FILE
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_FILE
    }
|    CREATE TEMPORARY TABLES
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_CREATE_TEMPORARY_TABLES
    }
|    LOCK TABLES
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_LOCK_TABLES
    }
|    CREATE VIEW
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_CREATE_VIEW
    }
|    SHOW VIEW
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_SHOW_VIEW
    }
|    CREATE ROLE
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_CREATE_ROLE
    }
|    DROP ROLE
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_DROP_ROLE
    }
|    ALTER ROLE
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_ALTER_ROLE
    }
|      CREATE ROUTINE
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_CREATE_ROUTINE
    }
|    ALTER ROUTINE
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_ALTER_ROUTINE
    }
|    EVENT
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_EVENT
    }
|    SHUTDOWN
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_SHUTDOWN
    }
|    TRUNCATE
    {
        $$ = tree.PRIVILEGE_TYPE_STATIC_TRUNCATE
    }

set_stmt:
    set_variable_stmt
|   set_password_stmt
|   set_role_stmt
|   set_default_role_stmt
|   set_transaction_stmt
|   set_connection_id_stmt
|   set_logservice_non_voting_replica_num

set_logservice_non_voting_replica_num:
  SET LOGSERVICE SETTINGS var_name equal_or_assignment set_expr
  {
    $$ = &tree.SetLogserviceSettings{
      Name: $4,
      Value: $6,
    }
  }

set_transaction_stmt:
    SET TRANSACTION transaction_characteristic_list
    {
	$$ = &tree.SetTransaction{
	    Scope: tree.TransactionScopeNext,
	    CharacterList: $3,
	    }
    }
|   SET GLOBAL TRANSACTION transaction_characteristic_list
    {
        $$ = &tree.SetTransaction{
            Scope: tree.TransactionScopeGlobal,
            CharacterList: $4,
            }
    }
|   SET SESSION TRANSACTION transaction_characteristic_list
    {
        $$ = &tree.SetTransaction{
            Scope: tree.TransactionScopeSession,
            CharacterList: $4,
            }
    }

set_connection_id_stmt:
  SET CONNECTION ID TO INTEGRAL
  {
    var connID uint32
    switch v := $5.(type) {
    case uint64:
      connID = uint32(v)
    case int64:
      connID = uint32(v)
    default:
      yylex.Error("parse integral fail")
      goto ret1
    }
    $$ = &tree.SetConnectionID{
      ConnectionID: connID,
    }
  }

transaction_characteristic_list:
    transaction_characteristic
    {
	$$ = []*tree.TransactionCharacteristic{ $1 }
    }
|   transaction_characteristic_list ',' transaction_characteristic
    {
	$$ = append($1, $3)
    }

transaction_characteristic:
    ISOLATION LEVEL isolation_level
    {
	$$ = &tree.TransactionCharacteristic{
	    IsLevel: true,
	    Isolation: $3,
	}
    }
|   access_mode
    {
	$$ = &tree.TransactionCharacteristic{
	    Access: $1,
	}
    }

isolation_level:
    REPEATABLE READ
    {
	$$ = tree.ISOLATION_LEVEL_REPEATABLE_READ
    }
|   READ COMMITTED
    {
	$$ = tree.ISOLATION_LEVEL_READ_COMMITTED
    }
|   READ UNCOMMITTED
    {
	$$ = tree.ISOLATION_LEVEL_READ_UNCOMMITTED
    }
|   SERIALIZABLE
    {
	$$ = tree.ISOLATION_LEVEL_SERIALIZABLE
    }

access_mode:
   READ WRITE
   {
	$$ = tree.ACCESS_MODE_READ_WRITE
   }
| READ ONLY
   {
	$$ = tree.ACCESS_MODE_READ_ONLY
   }

set_role_stmt:
    SET ROLE role_spec
    {
        $$ = &tree.SetRole{
            SecondaryRole: false,
            Role: $3,
        }
    }
|   SET SECONDARY ROLE ALL
    {
    $$ = &tree.SetRole{
            SecondaryRole: true,
            SecondaryRoleType: tree.SecondaryRoleTypeAll,
        }
    }
|   SET SECONDARY ROLE NONE
    {
    $$ = &tree.SetRole{
            SecondaryRole: true,
            SecondaryRoleType: tree.SecondaryRoleTypeNone,
        }
    }

set_default_role_stmt:
    SET DEFAULT ROLE set_default_role_opt TO user_spec_list
    {
        dr := $4
        dr.Users = $6
        $$ = dr
    }

//set_role_opt:
//    ALL EXCEPT role_spec_list
//    {
//        $$ = &tree.SetRole{Type: tree.SET_ROLE_TYPE_ALL_EXCEPT, Roles: $3}
//    }
//|   DEFAULT
//    {
//        $$ = &tree.SetRole{Type: tree.SET_ROLE_TYPE_DEFAULT, Roles: nil}
//    }
//|   NONE
//    {
//        $$ = &tree.SetRole{Type: tree.SET_ROLE_TYPE_NONE, Roles: nil}
//    }
//|   ALL
//    {
//        $$ = &tree.SetRole{Type: tree.SET_ROLE_TYPE_ALL, Roles: nil}
//    }
//|   role_spec_list
//    {
//        $$ = &tree.SetRole{Type: tree.SET_ROLE_TYPE_NORMAL, Roles: $1}
//    }

set_default_role_opt:
    NONE
    {
        $$ = &tree.SetDefaultRole{Type: tree.SET_DEFAULT_ROLE_TYPE_NONE, Roles: nil}
    }
|   ALL
    {
        $$ = &tree.SetDefaultRole{Type: tree.SET_DEFAULT_ROLE_TYPE_ALL, Roles: nil}
    }
|   role_spec_list
    {
        $$ = &tree.SetDefaultRole{Type: tree.SET_DEFAULT_ROLE_TYPE_NORMAL, Roles: $1}
    }

set_variable_stmt:
    SET var_assignment_list
    {
        $$ = &tree.SetVar{Assignments: $2}
    }

set_password_stmt:
    SET PASSWORD '=' password_opt
    {
        $$ = &tree.SetPassword{Password: $4}
    }
|   SET PASSWORD FOR user_spec '=' password_opt
    {
        $$ = &tree.SetPassword{User: $4, Password: $6}
    }

password_opt:
    STRING
|   PASSWORD '(' auth_string ')'
    {
        $$ = $3
    }

var_assignment_list:
    var_assignment
    {
        $$ = []*tree.VarAssignmentExpr{$1}
    }
|   var_assignment_list ',' var_assignment
    {
        $$ = append($1, $3)
    }

var_assignment:
    var_name equal_or_assignment set_expr
    {
        $$ = &tree.VarAssignmentExpr{
            System: true,
            TxnScope: tree.TransactionScopeSession,
            Name: $1,
            Value: $3,
        }
    }
|   GLOBAL var_name equal_or_assignment set_expr
    {
        $$ = &tree.VarAssignmentExpr{
            System: true,
            Global: true,
            TxnScope: tree.TransactionScopeGlobal,
            Name: $2,
            Value: $4,
        }
    }
|   PERSIST var_name equal_or_assignment set_expr
    {
        $$ = &tree.VarAssignmentExpr{
            System: true,
            Global: true,
            TxnScope: tree.TransactionScopeGlobal,
            Name: $2,
            Value: $4,
        }
    }
|   SESSION var_name equal_or_assignment set_expr
    {
        $$ = &tree.VarAssignmentExpr{
            System: true,
            TxnScope: tree.TransactionScopeSession,
            Name: $2,
            Value: $4,
        }
    }
|   LOCAL var_name equal_or_assignment set_expr
    {
        $$ = &tree.VarAssignmentExpr{
            System: true,
            TxnScope: tree.TransactionScopeSession,
            Name: $2,
            Value: $4,
        }
    }
|   AT_ID equal_or_assignment set_expr
    {
        vs := strings.Split($1, ".")
        var isGlobal bool
        if strings.ToLower(vs[0]) == "global" {
            isGlobal = true
        }
        var r string
        if len(vs) == 2 {
            r = vs[1]
        } else if len(vs) == 1{
            r = vs[0]
        } else {
            yylex.Error("variable syntax error")
            goto ret1
        }
        $$ = &tree.VarAssignmentExpr{
            System: false,
            Global: isGlobal,
            Name: r,
            Value: $3,
        }
    }
|   AT_AT_ID equal_or_assignment set_expr
    {
        v := strings.ToLower($1)
		var isGlobal bool
		txnScope := tree.TransactionScopeNext
		if strings.HasPrefix(v, "global.") {
			isGlobal = true
			txnScope = tree.TransactionScopeGlobal
			v = strings.TrimPrefix(v, "global.")
		} else if strings.HasPrefix(v, "session.") {
			txnScope = tree.TransactionScopeSession
			v = strings.TrimPrefix(v, "session.")
		} else if strings.HasPrefix(v, "local.") {
			txnScope = tree.TransactionScopeSession
			v = strings.TrimPrefix(v, "local.")
		} 
        $$ = &tree.VarAssignmentExpr{
            System: true,
            Global: isGlobal,
			TxnScope: txnScope,
            Name: v,
            Value: $3,
        }
    }
|   NAMES charset_name
    {
        $$ = &tree.VarAssignmentExpr{
			SetNames: true,
            Name: strings.ToLower($1),
            Value: tree.NewNumVal($2, $2, false, tree.P_char),
        }
    }
|   NAMES charset_name COLLATE DEFAULT
    {
        $$ = &tree.VarAssignmentExpr{
			SetNames: true,
            Name: strings.ToLower($1),
            Value: tree.NewNumVal($2, $2, false, tree.P_char),
        }
    }
|   NAMES charset_name COLLATE name_string
    {
        $$ = &tree.VarAssignmentExpr{
			SetNames: true,
            Name: strings.ToLower($1),
            Value: tree.NewNumVal($2, $2, false, tree.P_char),
            Reserved: tree.NewNumVal($4, $4, false, tree.P_char),
        }
    }
|   NAMES DEFAULT
    {
        $$ = &tree.VarAssignmentExpr{
			SetNames: true,
            Name: strings.ToLower($1),
            Value: &tree.DefaultVal{},
        }
    }
|   charset_keyword charset_name
    {
        $$ = &tree.VarAssignmentExpr{
            CharsetRequest: true,
            Name: strings.ToLower($1),
            Value: tree.NewNumVal($2, $2, false, tree.P_char),
        }
    }
|   charset_keyword DEFAULT
    {
        $$ = &tree.VarAssignmentExpr{
            CharsetRequest: true,
            Name: strings.ToLower($1),
            Value: &tree.DefaultVal{},
        }
    }

set_expr:
    ON
    {
        $$ = tree.NewNumVal($1, $1, false, tree.P_char)
    }
|   BINARY
    {
        $$ = tree.NewNumVal($1, $1, false, tree.P_char)
    }
|   expr_or_default
    {
        $$ = $1
    }

equal_or_assignment:
    '='
    {
        $$ = string($1)
    }
|   ASSIGNMENT
    {
        $$ = $1
    }

var_name:
    ident
    {
    	$$ = $1.Compare()
    }
|   ident '.' ident
    {
        $$ = $1.Compare() + "." + $3.Compare()
    }

var_name_list:
    var_name
    {
        $$ = []string{$1}
    }
|   var_name_list ',' var_name
    {
        $$ = append($1, $3)
    }

transaction_stmt:
    begin_stmt
|   commit_stmt
|   rollback_stmt
|   savepoint_stmt
|   release_savepoint_stmt
|   rollback_to_savepoint_stmt

savepoint_stmt:
    SAVEPOINT ident
    {
        $$ = &tree.SavePoint{Name: tree.Identifier($2.Compare())}
    }

release_savepoint_stmt:
    RELEASE SAVEPOINT ident
    {
        $$ = &tree.ReleaseSavePoint{Name: tree.Identifier($3.Compare())}
    }

rollback_to_savepoint_stmt:
    ROLLBACK TO ident
    {
        $$ = &tree.RollbackToSavePoint{Name: tree.Identifier($3.Compare())}
    }
|
    ROLLBACK TO SAVEPOINT ident
    {
        $$ = &tree.RollbackToSavePoint{Name: tree.Identifier($4.Compare())}
    }
|
    ROLLBACK WORK TO SAVEPOINT ident
    {
        $$ = &tree.RollbackToSavePoint{Name: tree.Identifier($5.Compare())}
    }
|
    ROLLBACK WORK TO ident
    {
        $$ = &tree.RollbackToSavePoint{Name: tree.Identifier($4.Compare())}
    }

rollback_stmt:
    ROLLBACK completion_type
    {
        $$ = &tree.RollbackTransaction{Type: $2}
    }

commit_stmt:
    COMMIT completion_type
    {
        $$ = &tree.CommitTransaction{Type: $2}
    }

completion_type:
    completion_options
|   WORK completion_options
    {
        $$ = $2
    }

completion_options:
    {
        $$ = 0
    }
|   AND CHAIN NO RELEASE
    {
        $$ = tree.COMPLETION_TYPE_CHAIN | tree.COMPLETION_TYPE_NO_RELEASE
    }
|   AND CHAIN
    {
        $$ = tree.COMPLETION_TYPE_CHAIN
    }
|   AND NO CHAIN RELEASE
    {
        $$ = tree.COMPLETION_TYPE_NO_CHAIN | tree.COMPLETION_TYPE_RELEASE
    }
|   RELEASE
    {
        $$ = tree.COMPLETION_TYPE_RELEASE
    }
|   AND NO CHAIN NO RELEASE
    {
        $$ = tree.COMPLETION_TYPE_NO_CHAIN | tree.COMPLETION_TYPE_NO_RELEASE
    }
|   AND NO CHAIN
    {
        $$ = tree.COMPLETION_TYPE_NO_CHAIN
    }
|   NO RELEASE
    {
        $$ = tree.COMPLETION_TYPE_NO_RELEASE
    }

begin_stmt:
    BEGIN
    {
        $$ = &tree.BeginTransaction{}
    }
|   BEGIN WORK
    {
        $$ = &tree.BeginTransaction{}
    }
|   START TRANSACTION
    {
        $$ = &tree.BeginTransaction{}
    }
|   START TRANSACTION READ WRITE
    {
        m := tree.MakeTransactionModes(tree.READ_WRITE_MODE_READ_WRITE)
        $$ = &tree.BeginTransaction{Modes: m}
    }
|   START TRANSACTION READ ONLY
    {
        m := tree.MakeTransactionModes(tree.READ_WRITE_MODE_READ_ONLY)
        $$ = &tree.BeginTransaction{Modes: m}
    }
|   START TRANSACTION WITH CONSISTENT SNAPSHOT
    {
        $$ = &tree.BeginTransaction{}
    }

use_stmt:
    USE db_name_ident
    {
        name := tree.NewCStr(yylex.(*Lexer).GetDbOrTblName($2.Origin()), 0)
        secondaryRole := false
        var secondaryRoleType tree.SecondaryRoleType = 0
        var role *tree.Role
        $$ = tree.NewUse(
            name,
            secondaryRole,
            secondaryRoleType,
            role,
        )
    }
|   USE
    {
        name := yylex.(*Lexer).GetDbOrTblNameCStr("")
        secondaryRole := false
        var secondaryRoleType tree.SecondaryRoleType = 0
        var role *tree.Role
        $$ = tree.NewUse(
            name,
            secondaryRole,
            secondaryRoleType,
            role,
        )
    }
|   USE ACCOUNT account_name
    {
        use := tree.NewUse(yylex.(*Lexer).GetDbOrTblNameCStr(""), false, 0, nil)
        use.Account = $3
        $$ = use
    }
|   USE ROLE role_spec
    {
        name := yylex.(*Lexer).GetDbOrTblNameCStr("")
        secondaryRole := false
        var secondaryRoleType tree.SecondaryRoleType = 0
        role := $3
        $$ = tree.NewUse(
            name,
            secondaryRole,
            secondaryRoleType,
            role,
        )
    }
|   USE SECONDARY ROLE ALL
    {
        name := yylex.(*Lexer).GetDbOrTblNameCStr("")
        secondaryRole := true
        secondaryRoleType := tree.SecondaryRoleTypeAll
        var role *tree.Role
        $$ = tree.NewUse(
            name,
            secondaryRole,
            secondaryRoleType,
            role,
        )
    }
|   USE SECONDARY ROLE NONE
    {
        name := yylex.(*Lexer).GetDbOrTblNameCStr("")
        secondaryRole := true
        secondaryRoleType := tree.SecondaryRoleTypeNone
        var role *tree.Role
        $$ = tree.NewUse(
            name,
            secondaryRole,
            secondaryRoleType,
            role,
        )
    }

update_stmt:
    update_no_with_stmt
    {
        if intoErr := tree.ValidateSelectIntoEnclosingStatement($1); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        $$ = $1
    }
|    with_clause update_no_with_stmt
    {
        $2.(*tree.Update).With = $1
        if intoErr := tree.ValidateSelectIntoEnclosingStatement($2); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        $$ = $2
    }

update_no_with_stmt:
    UPDATE priority_opt ignore_opt table_reference SET update_list where_expression_opt order_by_opt limit_opt returning_clause_opt {
        yylex.(*Lexer).markDigestToken($<pos>1, digestHintPrefix)
        // Single-table syntax
        $$ = &tree.Update{
            Tables: tree.TableExprs{$4},
            Exprs: $6,
            Priority: $2,
            Ignore: $3 != "",
            Where: $7,
            OrderBy: $8,
            Limit: $9,
            Returning: $10,
        }
    }
|    UPDATE priority_opt ignore_opt table_references SET update_list where_expression_opt returning_clause_opt {
        yylex.(*Lexer).markDigestToken($<pos>1, digestHintPrefix)
        // Multiple-table syntax
        $$ = &tree.Update{
            Tables: tree.TableExprs{$4},
            Exprs: $6,
            Priority: $2,
            Ignore: $3 != "",
            Where: $7,
            Returning: $8,
            MultiTable: true,
        }
    }
|    UPDATE priority_opt ignore_opt table_reference SET update_list FROM table_references where_expression_opt returning_clause_opt {
        yylex.(*Lexer).markDigestToken($<pos>1, digestHintPrefix)
        // PostgreSQL-style UPDATE target SET ... FROM source_tables WHERE ...
        // The target table is kept in Tables; FROM-clause sources are stored
        // separately in From so the binder/planner can treat them as read-only
        // join sources rather than DML targets.
        $$ = &tree.Update{
            Tables: tree.TableExprs{$4},
            Exprs:  $6,
            Priority: $2,
            Ignore: $3 != "",
            From:   &tree.From{Tables: tree.TableExprs{$8}},
            Where:  $9,
            Returning: $10,
        }
    }

update_list:
    update_value
    {
        $$ = tree.UpdateExprs{$1}
    }
|   update_list ',' update_value
    {
        $$ = append($1, $3)
    }

update_value:
    column_name '=' expr_or_default
    {
        $$ = &tree.UpdateExpr{Names: []*tree.UnresolvedName{$1}, Expr: $3}
    }
|   END '=' expr_or_default {
        yylex.(*Lexer).markDigestToken($<pos>1, ID)
        $$ = &tree.UpdateExpr{
            Names: []*tree.UnresolvedName{
                tree.NewUnresolvedName(tree.NewCStr($1, 1)),
            },
            Expr: $3,
        }
    }

lock_stmt:
    lock_table_stmt
|   unlock_table_stmt

lock_table_stmt:
    LOCK TABLES table_lock_list
    {
        $$ = &tree.LockTableStmt{TableLocks:$3}
    }

table_lock_list:
    table_lock_elem
    {
       $$ = []tree.TableLock{$1}
    }
|   table_lock_list ',' table_lock_elem
    {
       $$ = append($1, $3)
    }

table_lock_elem:
    table_name table_lock_type
    {
        $$ = tree.TableLock{Table: *$1, LockType: $2}
    }

table_lock_type:
    READ
    {
        $$ = tree.TableLockRead
    }
|   READ LOCAL
    {
        $$ = tree.TableLockReadLocal
    }
|   WRITE
    {
        $$ = tree.TableLockWrite
    }
|   LOW_PRIORITY WRITE
    {
        $$ = tree.TableLockLowPriorityWrite
    }

unlock_table_stmt:
    UNLOCK TABLES
    {
       $$ = &tree.UnLockTableStmt{}
    }

prepareable_stmt:
    create_stmt
|   alter_stmt
|   describe_table_stmt
|   explain_plan_stmt
|   insert_stmt
|   replace_stmt
|   delete_stmt
|   drop_stmt
|   show_stmt
|   update_stmt
|   SET var_assignment_list
    {
		$$ = &tree.SetVar{Assignments: $2}
    }
|   do_stmt
|   perform_stmt
|   analyze_stmt
|   branch_stmt
|   select_stmt
    {
        $$ = $1
    }

prepare_stmt:
    prepare_sym stmt_name FROM prepareable_stmt
    {
        $$ = tree.NewPrepareStmt(tree.Identifier($2), $4)
    }
|   prepare_sym stmt_name FROM STRING
    {
        $$ = tree.NewPrepareString(tree.Identifier($2), $4)
    }
|   prepare_sym stmt_name FROM user_variable
    {
        $$ = tree.NewPrepareVar(tree.Identifier($2), $4)
    }

execute_stmt:
    execute_sym TASK ident
    {
        $$ = &tree.ExecuteSQLTask{
            Name: tree.Identifier($3.Compare()),
        }
    }
|   execute_sym stmt_name
    {
        $$ = tree.NewExecute(tree.Identifier($2))
    }
|   execute_sym stmt_name USING variable_list
    {
        $$ = tree.NewExecuteWithVariables(tree.Identifier($2), $4)
    }

deallocate_stmt:
    deallocate_sym PREPARE stmt_name
    {
        $$ = tree.NewDeallocate(tree.Identifier($3), false)
    }

reset_stmt:
    reset_sym PREPARE stmt_name
    {
        $$ = tree.NewReset(tree.Identifier($3))
    }

explainable_stmt:
    delete_stmt
|   load_data_stmt
|   insert_stmt
|   replace_stmt
|   update_stmt
|   values_stmt
|   select_stmt
    {
        $$ = $1
    }

describe_table_stmt:
    explain_sym unresolved_object_name
    {
        $$ = &tree.ShowColumns{Table: $2}
    }
|   explain_sym unresolved_object_name column_name
    {
        $$ = &tree.ShowColumns{Table: $2, ColName: $3}
    }
|   explain_sym unresolved_object_name STRING
    {
        // The quoted argument is the SHOW COLUMNS LIKE wildcard pattern:
        // the scanner-decoded literal, never an identifier impersonation.
        $$ = &tree.ShowColumns{
            Table: $2,
            Like:  tree.NewComparisonExpr(tree.LIKE, nil, tree.NewNumVal($3, $3, false, tree.P_char)),
        }
    }

explain_stmt:
    describe_table_stmt
|   explain_sym FOR CONNECTION INTEGRAL
    {
        $$ = tree.NewExplainFor("", integralToUint64($4))
    }
|   explain_sym FORMAT '=' STRING FOR CONNECTION INTEGRAL
    {
        $$ = tree.NewExplainFor($4, integralToUint64($7))
    }
|   explain_plan_stmt
    {
        $$ = $1
    }

explain_plan_stmt:
    explain_sym FORMAT '=' explain_format_value explainable_stmt
    {
        if intoErr := tree.ValidateSelectIntoEnclosingStatement($5); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        options := []tree.OptionElem{
            tree.MakeOptionElem(tree.FormatOption, $4),
        }
        $$ = tree.MakeExplainStmt($5, options)
    }
|   explain_sym FORMAT '=' STRING explainable_stmt
    {
        if intoErr := tree.ValidateSelectIntoEnclosingStatement($5); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        options := []tree.OptionElem{
            tree.MakeOptionElem(tree.FormatOption, $4),
        }
        $$ = tree.MakeExplainStmt($5, options)
    }
|   explain_sym ANALYZE FORMAT '=' explain_format_value explainable_stmt
    {
        if intoErr := tree.ValidateSelectIntoEnclosingStatement($6); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        options := []tree.OptionElem{
            tree.MakeOptionElem(tree.AnalyzeOption, "NULL"),
            tree.MakeOptionElem(tree.FormatOption, $5),
        }
        $$ = tree.MakeExplainStmt($6, options)
    }
|   explain_sym ANALYZE FORMAT '=' STRING explainable_stmt
    {
        if intoErr := tree.ValidateSelectIntoEnclosingStatement($6); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        options := []tree.OptionElem{
            tree.MakeOptionElem(tree.AnalyzeOption, "NULL"),
            tree.MakeOptionElem(tree.FormatOption, $5),
        }
        $$ = tree.MakeExplainStmt($6, options)
    }
|   explain_sym PHYPLAN FORMAT '=' explain_format_value explainable_stmt
    {
        if intoErr := tree.ValidateSelectIntoEnclosingStatement($6); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        options := []tree.OptionElem{
            tree.MakeOptionElem(tree.PhyPlanOption, "NULL"),
            tree.MakeOptionElem(tree.FormatOption, $5),
        }
        $$ = tree.MakeExplainStmt($6, options)
    }
|   explain_sym PHYPLAN FORMAT '=' STRING explainable_stmt
    {
        if intoErr := tree.ValidateSelectIntoEnclosingStatement($6); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        options := []tree.OptionElem{
            tree.MakeOptionElem(tree.PhyPlanOption, "NULL"),
            tree.MakeOptionElem(tree.FormatOption, $5),
        }
        $$ = tree.MakeExplainStmt($6, options)
    }
|   explain_sym explainable_stmt
    {
        if intoErr := tree.ValidateSelectIntoEnclosingStatement($2); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        $$ = tree.NewExplainStmt($2, "text")
    }
|   explain_sym VERBOSE explainable_stmt
    {
        if intoErr := tree.ValidateSelectIntoEnclosingStatement($3); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        options := []tree.OptionElem{
            tree.MakeOptionElem(tree.VerboseOption, "NULL"),
        }
        $$ = tree.MakeExplainStmt($3, options)
    }
|   explain_sym ANALYZE explainable_stmt
    {
        if intoErr := tree.ValidateSelectIntoEnclosingStatement($3); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        options := []tree.OptionElem{
            tree.MakeOptionElem(tree.AnalyzeOption, "NULL"),
        }
        $$ = tree.MakeExplainStmt($3, options)
    }
|   explain_sym ANALYZE VERBOSE explainable_stmt
    {
        if intoErr := tree.ValidateSelectIntoEnclosingStatement($4); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        options := []tree.OptionElem{
            tree.MakeOptionElem(tree.AnalyzeOption, "NULL"),
            tree.MakeOptionElem(tree.VerboseOption, "NULL"),
        }
        $$ = tree.MakeExplainStmt($4, options)
    }
|   explain_sym PHYPLAN explainable_stmt
    {
        if intoErr := tree.ValidateSelectIntoEnclosingStatement($3); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        options := []tree.OptionElem{
            tree.MakeOptionElem(tree.PhyPlanOption, "NULL"),
        }
        $$ = tree.MakeExplainStmt($3, options)
    }
|   explain_sym PHYPLAN VERBOSE explainable_stmt
    {
        if intoErr := tree.ValidateSelectIntoEnclosingStatement($4); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
         options := []tree.OptionElem{
            tree.MakeOptionElem(tree.PhyPlanOption, "NULL"),
            tree.MakeOptionElem(tree.VerboseOption, "NULL"),
        }
        $$ = tree.MakeExplainStmt($4, options)
    }
|   explain_sym PHYPLAN ANALYZE explainable_stmt
    {
        if intoErr := tree.ValidateSelectIntoEnclosingStatement($4); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        options := []tree.OptionElem{
            tree.MakeOptionElem(tree.PhyPlanOption, "NULL"),
            tree.MakeOptionElem(tree.AnalyzeOption, "NULL"),
        }
        $$ = tree.MakeExplainStmt($4, options)
    }
|   explain_sym '(' utility_option_list ')' explainable_stmt
    {
        if intoErr := tree.ValidateSelectIntoEnclosingStatement($5); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        $$ = tree.MakeExplainStmt($5, $3)
    }
|   explain_sym FORCE execute_stmt
    {
        $$ = tree.MakeExplainStmt($3, nil)
    }
|   explain_sym VERBOSE FORCE execute_stmt
    {
        options := []tree.OptionElem{
            tree.MakeOptionElem(tree.VerboseOption, "NULL"),
        }
        $$ = tree.MakeExplainStmt($4, options)
    }
|   explain_sym ANALYZE FORCE execute_stmt
    {
        options := []tree.OptionElem{
            tree.MakeOptionElem(tree.AnalyzeOption, "NULL"),
        }
        $$ = tree.MakeExplainStmt($4, options)
    }
|   explain_sym ANALYZE VERBOSE FORCE execute_stmt
    {
        options := []tree.OptionElem{
            tree.MakeOptionElem(tree.AnalyzeOption, "NULL"),
            tree.MakeOptionElem(tree.VerboseOption, "NULL"),
        }
        $$ = tree.MakeExplainStmt($5, options)
    }

explain_option_key:
    ANALYZE
|   VERBOSE
|   FORMAT
|   PHYPLAN
|   CHECK

explain_format_value:
    JSON
|   TEXT
|   ID
    {
        if !strings.EqualFold($1, "tree") {
            yylex.Error("expected JSON, TEXT or TREE")
            goto ret1
        }
        $$ = $1
    }

prepare_sym:
    PREPARE

deallocate_sym:
    DEALLOCATE

execute_sym:
    EXECUTE

reset_sym:
    RESET

explain_sym:
    EXPLAIN
|   DESCRIBE
|   DESC

utility_option_list:
    utility_option_elem
    {
        $$ = []tree.OptionElem{$1}
    }
|     utility_option_list ',' utility_option_elem
    {
        $$ = append($1, $3);
    }

utility_option_elem:
    utility_option_name utility_option_arg
    {
        $$ = tree.MakeOptionElem($1, $2)
    }

utility_option_name:
    explain_option_key
    {
         $$ = $1
    }

utility_option_arg:
    TRUE                        { $$ = "true" }
|   FALSE                       { $$ = "false" }
|   explain_format_value        { $$ = $1 }
|   STRING                      { $$ = $1 }

analyze_stmt:
    ANALYZE TABLE analyze_table_list analyze_fullscan_opt
    {
        stmt := tree.NewAnalyzeStmt($3)
        stmt.FullScan = $4
        $$ = stmt
    }

analyze_fullscan_opt:
    /* empty */
    {
        $$ = false
    }
|   FULLSCAN
    {
        $$ = true
    }

analyze_table_list:
    analyze_table_entry
    {
        $$ = []*tree.AnalyzeTableEntry{$1}
    }
|   analyze_table_list ',' analyze_table_entry
    {
        $$ = append($1, $3)
    }

analyze_table_entry:
    table_name
    {
        $$ = &tree.AnalyzeTableEntry{Table: $1}
    }
|   table_name '(' column_list ')'
    {
        $$ = &tree.AnalyzeTableEntry{Table: $1, Cols: $3}
    }

check_table_stmt:
    CHECK TABLE table_name_list check_table_option_opt
    {
        $$ = tree.NewCheckTableStmt($3, $4)
    }

check_table_option_opt:
    /* empty */
    {
        $$ = tree.CheckTableOptionNone
    }
|   EXTENDED
    {
        $$ = tree.CheckTableOptionExtended
    }
|   FOR UPGRADE
    {
        $$ = tree.CheckTableOptionForUpgrade
    }

show_profile_stmt:
    SHOW PROFILE for_query_opt limit_opt
    {
        $$ = tree.NewShowProfileStmt($3, $4)
    }

for_query_opt:
    /* empty */
    {
        $$ = 0
    }
|   FOR QUERY INTEGRAL
    {
        value, ok := signedIntegral(yylex, $3)
        if !ok { goto ret1 }
        $$ = value
    }

upgrade_stmt:
    UPGRADE ACCOUNT target opt_retry
    {
        $$ = &tree.UpgradeStatement{
        	Target: $3,
        	Retry: $4,
        }
    }

target:
    STRING
    {
        $$ = &tree.Target{
        	AccountName: $1,
        	IsALLAccount: false,
        }
    }
    | ALL
    {
        $$ = &tree.Target{
        	AccountName: "",
        	IsALLAccount: true,
        }
    }

opt_retry:
    {
        $$ = -1
    }
|   WITH RETRY INTEGRAL
    {
	res, ok := signedIntegral(yylex, $3)
	if !ok { goto ret1 }
    	if res <= 0 {
            yylex.Error("retry value can not less than 0")
            $$ = -1
        }
        $$ = res
    }

alter_stmt:
    alter_user_stmt
|   alter_account_stmt
|   alter_database_config_stmt
|   alter_database_defaults_stmt
|   alter_view_stmt
|   alter_table_stmt
|   alter_publication_stmt
|   alter_stage_stmt
|   alter_sequence_stmt
|   alter_pitr_stmt
|   alter_role_stmt
|   alter_sql_task_stmt
|   alter_iceberg_catalog_stmt
|   alter_mongodb_connection_stmt
|   rename_stmt
// |    alter_ddl_stmt

alter_iceberg_catalog_stmt:
    ALTER ICEBERG CATALOG ident SET iceberg_option_list
    {
        $$ = &tree.AlterIcebergCatalog{
            Name: tree.Identifier($4.Compare()),
            Options: $6,
        }
    }
|   ALTER ICEBERG CATALOG ident SET '(' iceberg_option_list ')'
    {
        $$ = &tree.AlterIcebergCatalog{
            Name: tree.Identifier($4.Compare()),
            Options: $7,
        }
    }

alter_mongodb_connection_stmt:
    ALTER MONGODB CONNECTION ident SET mongodb_option_list
    {
        $$ = &tree.AlterMongoDBConnection{
            Name: tree.Identifier($4.Compare()),
            Action: tree.AlterMongoDBConnectionSet,
            Options: $6,
        }
    }
|   ALTER MONGODB CONNECTION ident SET '(' mongodb_option_list ')'
    {
        $$ = &tree.AlterMongoDBConnection{
            Name: tree.Identifier($4.Compare()),
            Action: tree.AlterMongoDBConnectionSet,
            Options: $7,
        }
    }
|   ALTER MONGODB CONNECTION ident ENABLE
    {
        $$ = &tree.AlterMongoDBConnection{
            Name: tree.Identifier($4.Compare()),
            Action: tree.AlterMongoDBConnectionEnable,
        }
    }
|   ALTER MONGODB CONNECTION ident DISABLE
    {
        $$ = &tree.AlterMongoDBConnection{
            Name: tree.Identifier($4.Compare()),
            Action: tree.AlterMongoDBConnectionDisable,
        }
    }

alter_sequence_stmt:
    ALTER SEQUENCE exists_opt table_name alter_as_datatype_opt increment_by_opt min_value_opt max_value_opt start_with_opt alter_cycle_opt
    {
        var ifExists = $3
        var name = $4
        var typ = $5
        var incrementBy = $6
        var minValue = $7
        var maxValue = $8
        var startWith = $9
        var cycle = $10
        $$ = tree.NewAlterSequence(
            ifExists,
            name,
            typ,
            incrementBy,
            minValue,
            maxValue,
            startWith,
            cycle,
        )
    }

alter_view_stmt:
    ALTER VIEW exists_opt table_name column_list_opt AS select_stmt
    {
        var ifExists = $3
        var name = $4
        var colNames = $5
        var asSource = $7
        $$ = tree.NewAlterView(ifExists, name, colNames, asSource)
    }

alter_table_stmt:
    ALTER TABLE table_name alter_option_list
    {
        var table = $3
        alterTable := tree.NewAlterTable(table)
        alterTable.Options = $4
        $$ = alterTable
    }
|   ALTER TABLE table_name alter_partition_option
    {
        var table = $3
        alterTable := tree.NewAlterTable(table)
        alterTable.PartitionOption = $4
        $$ = alterTable
    }
|   ALTER TABLE table_name alter_table_reindex
    {
        var table = $3
        alterTable := tree.NewAlterTable(table)
        alterTable.Options = []tree.AlterTableOption{$4}
        $$ = alterTable
    }

rename_stmt:
    RENAME TABLE rename_table_list
    {
        alterTables := $3
        renameTables := tree.NewRenameTable(alterTables)
        $$ = renameTables
    }

|   RENAME USER rename_user_pairs
    { $$ = &tree.RenameUser{Pairs: $3} }

rename_user_pairs:
    drop_user_spec TO drop_user_spec
    { $$ = []tree.RenameUserPair{{From: $1, To: $3}} }
|   rename_user_pairs ',' drop_user_spec TO drop_user_spec
    { $$ = append($1, tree.RenameUserPair{From: $3, To: $5}) }

rename_table_list:
    rename_option
    {
        $$ = []*tree.AlterTable{$1}
    }
|   rename_table_list ',' rename_option
    {
        $$ = append($1, $3)
    }

rename_option:
    table_name TO alter_table_rename
    {
        var table = $1
        alterTable := tree.NewAlterTable(table)
        opt := tree.AlterTableOption($3)
        alterTable.Options = []tree.AlterTableOption{opt}
        $$ = alterTable
    }

alter_table_reindex:
    ALTER REINDEX ident IVFFLAT index_option_list
    {
        var io *tree.IndexOption = nil
        if $5 == nil {
            io = tree.NewIndexOption()
            io.IType = tree.INDEX_TYPE_IVFFLAT
        } else {
            io = $5
            io.IType = tree.INDEX_TYPE_IVFFLAT
        }
        var name = tree.Identifier($3.Compare())
        $$ = tree.NewAlterOptionAlterReIndex(name, io)
    }
|   ALTER REINDEX ident HNSW index_option_list
    {
        var io *tree.IndexOption = nil
        if $5 == nil {
            io = tree.NewIndexOption()
            io.IType = tree.INDEX_TYPE_HNSW
        } else {
            io = $5
            io.IType = tree.INDEX_TYPE_HNSW
        }
        var name = tree.Identifier($3.Compare())
        $$ = tree.NewAlterOptionAlterReIndex(name, io)
    }
|   ALTER REINDEX ident IVFPQ index_option_list
    {
        var io *tree.IndexOption = nil
        if $5 == nil {
            io = tree.NewIndexOption()
            io.IType = tree.INDEX_TYPE_IVFPQ
        } else {
            io = $5
            io.IType = tree.INDEX_TYPE_IVFPQ
        }
        var name = tree.Identifier($3.Compare())
        $$ = tree.NewAlterOptionAlterReIndex(name, io)
    }
|   ALTER REINDEX ident CAGRA index_option_list
    {
        var io *tree.IndexOption = nil
        if $5 == nil {
            io = tree.NewIndexOption()
            io.IType = tree.INDEX_TYPE_CAGRA
        } else {
            io = $5
            io.IType = tree.INDEX_TYPE_CAGRA
        }
        var name = tree.Identifier($3.Compare())
        $$ = tree.NewAlterOptionAlterReIndex(name, io)
    }
|   ALTER REINDEX ident FULLTEXT2 index_option_list
    {
        var io *tree.IndexOption = nil
        if $5 == nil {
            io = tree.NewIndexOption()
            io.IType = tree.INDEX_TYPE_FULLTEXT2
        } else {
            io = $5
            io.IType = tree.INDEX_TYPE_FULLTEXT2
        }
        var name = tree.Identifier($3.Compare())
        $$ = tree.NewAlterOptionAlterReIndex(name, io)
    }

alter_option_list:
    alter_option
    {
        $$ = []tree.AlterTableOption{$1}
    }
|   alter_option_list ',' alter_option
    {
        $$ = append($1, $3)
    }

alter_partition_option:
    partition_option
    {
	    $$ = $1
    }
|   PARTITION BY partition_method partition_num_opt sub_partition_opt partition_list_opt
    {
     	$3.Num = uint64($4)
        var PartBy =     $3
	    var SubPartBy =  $5
	    var Partitions = $6

     	partitionDef := tree.NewPartitionOption(
	        PartBy,
	        SubPartBy,
	        Partitions,
        )

        var typ tree.AlterPartitionOptionType

	    opt := tree.NewAlterPartitionRedefinePartitionClause(
            typ,
	        partitionDef,
	    )

	    $$ = tree.AlterPartitionOption(opt)
    }

alter_pitr_stmt:
    ALTER PITR exists_opt ident RANGE pitr_value STRING
    {
       var ifExists = $3
       var name = tree.Identifier($4.Compare())
       var pitrValue = $6
       var pitrUnit = $7
       $$ = tree.NewAlterPitr(ifExists, name, pitrValue, pitrUnit)
    }

alter_sql_task_stmt:
    ALTER TASK ident SUSPEND
    {
        $$ = &tree.AlterSQLTask{
            Name: tree.Identifier($3.Compare()),
            Action: tree.AlterTaskSuspend,
        }
    }
|   ALTER TASK ident RESUME
    {
        $$ = &tree.AlterSQLTask{
            Name: tree.Identifier($3.Compare()),
            Action: tree.AlterTaskResume,
        }
    }
|   ALTER TASK ident SET SCHEDULE STRING sql_task_timezone_opt
    {
        $$ = &tree.AlterSQLTask{
            Name: tree.Identifier($3.Compare()),
            Action: tree.AlterTaskSetSchedule,
            CronExpr: $6,
            Timezone: $7,
        }
    }
|   ALTER TASK ident SET WHEN '(' sql_task_when_expr ')'
    {
        $$ = &tree.AlterSQLTask{
            Name: tree.Identifier($3.Compare()),
            Action: tree.AlterTaskSetWhen,
            GateCondition: sqlTaskNodeString($7),
        }
    }
|   ALTER TASK ident SET RETRY INTEGRAL
    {
        $$ = &tree.AlterSQLTask{
            Name: tree.Identifier($3.Compare()),
            Action: tree.AlterTaskSetRetry,
            RetryLimit: sqlTaskInt64($6),
        }
    }
|   ALTER TASK ident SET TIMEOUT STRING
    {
        $$ = &tree.AlterSQLTask{
            Name: tree.Identifier($3.Compare()),
            Action: tree.AlterTaskSetTimeout,
            Timeout: $6,
        }
    }
|   ALTER TASK ident RESET RUNS INTEGRAL FORCE
    {
        runID, ok := signedIntegral(yylex, $6)
        if !ok { goto ret1 }
        if runID <= 0 {
            yylex.Error("SQL task run ID must be positive")
            goto ret1
        }
        $$ = &tree.AlterSQLTask{
            Name: tree.Identifier($3.Compare()),
            Action: tree.AlterTaskResetRun,
            RunID: runID,
        }
    }

alter_role_stmt:
    ALTER ROLE IF EXISTS role_name RENAME TO role_name
    {
        var oldName = $5.Compare()
        var newName = $8.Compare()
        $$ = tree.NewAlterRole(true, oldName, newName)
    }
|   ALTER ROLE role_name RENAME TO role_name
    {
        var oldName = $3.Compare()
        var newName = $6.Compare()
        $$ = tree.NewAlterRole(false, oldName, newName)
    }
|   ALTER ROLE role_name ADD RULE STRING ON TABLE ident '.' ident
    {
        var roleName = $3.Compare()
        var ruleSQL = $6
        var dbName = yylex.(*Lexer).GetDbOrTblNameCStr($9.Origin()).Compare()
        var tblName = yylex.(*Lexer).GetDbOrTblNameCStr($11.Origin()).Compare()
        var ruleName = dbName + "." + tblName
        $$ = tree.NewAlterRoleAddRule(roleName, ruleName, ruleSQL, dbName, tblName)
    }
|   ALTER ROLE role_name DROP RULE ON TABLE ident '.' ident
    {
        var roleName = $3.Compare()
        var dbName = yylex.(*Lexer).GetDbOrTblNameCStr($8.Origin()).Compare()
        var tblName = yylex.(*Lexer).GetDbOrTblNameCStr($10.Origin()).Compare()
        $$ = tree.NewAlterRoleDropRule(roleName, dbName, tblName)
    }

partition_option:
    ADD PARTITION partition_list_opt
    {
        var typ = tree.AlterPartitionAddPartition
        var partitions = $3
	    opt := tree.NewAlterPartitionAddPartitionClause(
            typ,
	        partitions,
	    )
        $$ = tree.AlterPartitionOption(opt)
    }
|    DROP PARTITION AllOrPartitionNameList
    {
        var typ = tree.AlterPartitionDropPartition
        var partitionNames = $3
        opt := tree.NewAlterPartitionDropPartitionClause(
            typ,
            partitionNames,
        )

        if $3 == nil {
            opt.OnAllPartitions = true
        } else {
            opt.PartitionNames = $3
        }
        $$ = tree.AlterPartitionOption(opt)
    }
|     TRUNCATE PARTITION AllOrPartitionNameList
    {
        var typ = tree.AlterPartitionTruncatePartition
        var partitionNames = $3
        opt := tree.NewAlterPartitionTruncatePartitionClause(
            typ,
            partitionNames,
        )

        if $3 == nil {
            opt.OnAllPartitions = true
        } else {
            opt.PartitionNames = $3
        }
        $$ = tree.AlterPartitionOption(opt)
    }

AllOrPartitionNameList:
	ALL
	{
		$$ = nil
	}
|	PartitionNameList %prec LOWER_THAN_COMMA
    {
        $$ = $1
    }

PartitionNameList:
	ident
	{
        $$ = tree.IdentifierList{tree.Identifier($1.Compare())}
	}
|	PartitionNameList ',' ident
	{
		$$ = append($1 , tree.Identifier($3.Compare()))
	}

alter_option:
    ADD table_elem_2
    {
        var def = $2
        opt := tree.NewAlterOptionAdd(def)
        $$ = tree.AlterTableOption(opt)
    }
|    MODIFY column_keyword_opt column_def column_position
    {
        var typ  = tree.AlterTableModifyColumn
        var newColumn  = $3
        var position = $4
        opt := tree.NewAlterTableModifyColumnClause(typ, newColumn, position)
	    $$ = tree.AlterTableOption(opt)
    }
|   CHANGE column_keyword_opt column_decl_name column_def column_position
    {
        // Type OldColumnName NewColumn Position
        var typ = tree.AlterTableChangeColumn
        var oldColumnName = $3
        var newColumn = $4
        var position = $5
        opt := tree.NewAlterTableChangeColumnClause(typ, oldColumnName, newColumn, position)
    	$$ = tree.AlterTableOption(opt)
    }
|  RENAME key_or_index ident TO ident
    {
        $$ = &tree.AlterOptionRenameIndex{OldName: $3.Origin(), NewName: $5.Origin()}
    }
|  RENAME COLUMN column_decl_name TO column_decl_name
    {
        var typ = tree.AlterTableRenameColumn
        var oldColumnName = $3
        var newColumnName = $5
        opt := tree.NewAlterTableRenameColumnClause(typ, oldColumnName, newColumnName)
	    $$ = tree.AlterTableOption(opt)
    }
|  ALTER column_keyword_opt column_decl_name SET DEFAULT bit_expr
    {
        var typ = tree.AlterTableAlterColumn
        var columnName = $3
        var defaultExpr = tree.NewAttributeDefault($6)
        var visibility tree.VisibleType
        var optionType = tree.AlterColumnOptionSetDefault
        opt := tree.NewAlterTableAlterColumnClause(typ, columnName, defaultExpr, visibility, optionType)
	    $$ = tree.AlterTableOption(opt)
    }
|  ALTER column_keyword_opt column_decl_name SET visibility
    {
        var typ = tree.AlterTableAlterColumn
        var columnName = $3
        var defaultExpr = tree.NewAttributeDefault(nil)
        var visibility = $5
        var optionType = tree.AlterColumnOptionSetVisibility
        opt := tree.NewAlterTableAlterColumnClause(typ, columnName, defaultExpr, visibility, optionType)
	    $$ = tree.AlterTableOption(opt)
    }
|  ALTER column_keyword_opt column_decl_name DROP DEFAULT
    {
        var typ = tree.AlterTableAlterColumn
        var columnName = $3
        var defaultExpr = tree.NewAttributeDefault(nil)
        var visibility tree.VisibleType
        var optionType = tree.AlterColumnOptionDropDefault
        opt := tree.NewAlterTableAlterColumnClause(typ, columnName, defaultExpr, visibility, optionType)
	    $$ = tree.AlterTableOption(opt)
    }
|  ORDER BY alter_column_order_list %prec LOWER_THAN_ORDER
    {
        var orderByClauseType = tree.AlterTableOrderByColumn
        var orderByColumnList = $3
        opt := tree.NewAlterTableOrderByColumnClause(orderByClauseType, orderByColumnList)
	    $$ = tree.AlterTableOption(opt)
    }
|   DROP alter_table_drop
    {
        $$ = tree.AlterTableOption($2)
    }
|   ALTER alter_table_alter
    {
    	$$ = tree.AlterTableOption($2)
    }
|   table_option
    {
        $$ = tree.AlterTableOption($1)
    }
|   RENAME rename_type alter_table_rename
    {
        $$ = tree.AlterTableOption($3)
    }
|   ADD column_keyword_opt column_def column_position
    {
        var column = $3
        var position = $4
        opt := tree.NewAlterAddCol(column, position)
        $$ = tree.AlterTableOption(opt)
    }
|   ALGORITHM equal_opt algorithm_type
    {
        $$ = tree.NewAlterOptionAlgorithm($3)
    }
|   default_opt charset_keyword equal_opt charset_name COLLATE equal_opt charset_name
    {
        opt := tree.NewTableOptionCharset($4, false)
        opt.Collate = $7
        $$ = opt
    }
|   CONVERT TO charset_keyword charset_name
    {
        opt := tree.NewTableOptionCharset($4, false)
        opt.Convert = true
        $$ = opt
    }
|   CONVERT TO charset_keyword charset_name COLLATE equal_opt charset_name
    {
        opt := tree.NewTableOptionCharset($4, false)
        opt.Collate = $7
        opt.Convert = true
        $$ = opt
    }
|   able_type KEYS
    {
        opt := tree.NewTableOptionCharset($1, false)
        opt.NonCharsetSyntax = true
        $$ = opt
    }
|   space_type TABLESPACE
    {
        opt := tree.NewTableOptionCharset($1, false)
        opt.NonCharsetSyntax = true
        $$ = opt
    }
|   FORCE
    {
        opt := tree.NewTableOptionCharset($1, false)
        opt.NonCharsetSyntax = true
        $$ = opt
    }
|   LOCK equal_opt lock_type
    {
        $$ = tree.NewAlterOptionLock($3)
    }
|   with_type VALIDATION
    {
        opt := tree.NewTableOptionCharset($1, false)
        opt.NonCharsetSyntax = true
        $$ = opt
    }

rename_type:
    {
        $$ = ""
    }
|   TO
|   AS

algorithm_type:
    DEFAULT
|   INSTANT
|   INPLACE
|   COPY

able_type:
    DISABLE
|   ENABLE

space_type:
    DISCARD
|   IMPORT

lock_type:
    DEFAULT
|   NONE
|   SHARED
|   EXCLUSIVE

with_type:
    WITHOUT
|   WITH

column_keyword_opt:
    {
	$$ = ""
    }
|   COLUMN
    {
        $$ = string("COLUMN")
    }

column_position:
    {
        var typ = tree.ColumnPositionNone;
        var relativeColumn *tree.UnresolvedName
        $$ = tree.NewColumnPosition(typ, relativeColumn);
    }
|   FIRST
    {
        var typ = tree.ColumnPositionFirst;
        var relativeColumn *tree.UnresolvedName
        $$ = tree.NewColumnPosition(typ, relativeColumn);
    }
|   AFTER column_decl_name
    {
        var typ = tree.ColumnPositionAfter;
        var relativeColumn = $2
        $$ = tree.NewColumnPosition(typ, relativeColumn);
    }

alter_column_order_list:
     alter_column_order
     {
	    $$ = []*tree.AlterColumnOrder{$1}
     }
|   alter_column_order_list ',' alter_column_order
    {
	    $$ = append($1, $3)
    }

alter_column_order:
    column_decl_name asc_desc_opt
    {
        var column = $1
        var direction = $2
	    $$ = tree.NewAlterColumnOrder(column, direction)
    }

alter_table_rename:
    table_name_unresolved
    {
        var name = $1
        $$ = tree.NewAlterOptionTableName(name)
    }

ident_or_end:
    ident
    {
        $$ = $1
    }
|   END {
        yylex.(*Lexer).markDigestToken($<pos>1, ID)
        $$ = tree.NewCStr($1, 1)
    }

alter_table_drop:
    INDEX ident
    {
        var dropType = tree.AlterTableDropIndex;
        var name = tree.Identifier($2.Compare());
        $$ = tree.NewAlterOptionDrop(dropType, name);
    }
|   KEY ident
    {
        var dropType = tree.AlterTableDropKey;
        var name = tree.Identifier($2.Compare());
        $$ = tree.NewAlterOptionDrop(dropType, name);
    }
|   ident_or_end
    {
        var dropType = tree.AlterTableDropColumn;
        var name = tree.Identifier($1.Compare());
        $$ = tree.NewAlterOptionDrop(dropType, name);
    }
|   COLUMN ident_or_end
    {
        var dropType = tree.AlterTableDropColumn;
        var name = tree.Identifier($2.Compare());
        $$ = tree.NewAlterOptionDrop(dropType, name);
    }
|   FOREIGN KEY ident
    {
        var dropType = tree.AlterTableDropForeignKey;
        var name = tree.Identifier($3.Compare());
        $$ = tree.NewAlterOptionDrop(dropType, name);

    }
|   CONSTRAINT ident
        {
            $$ = &tree.AlterOptionDrop{
                Typ:  tree.AlterTableDropConstraint,
                Name: tree.Identifier($2.Compare()),
            }
        }
|   CHECK ident
    {
        $$ = tree.NewAlterOptionDrop(tree.AlterTableDropCheck, tree.Identifier($2.Compare()));
    }
|   PRIMARY KEY
    {
        var dropType = tree.AlterTableDropPrimaryKey;
        var name = tree.Identifier("");
        $$ = tree.NewAlterOptionDrop(dropType, name);
    }

alter_table_alter:
    INDEX ident visibility
    {
        var indexName = tree.Identifier($2.Compare())
        var visibility = $3
        $$ = tree.NewAlterOptionAlterIndex(indexName, visibility)
    }
| INDEX ident IVFFLAT auto_update index_option_list
    {
        var io *tree.IndexOption = nil
        if $5 == nil {
            io = tree.NewIndexOption()
            io.IType = tree.INDEX_TYPE_IVFFLAT
        } else {
            io = $5
            io.IType = tree.INDEX_TYPE_IVFFLAT
        }
        var name = tree.Identifier($2.Compare())
	var auto_update = $4
	io.AutoUpdate = auto_update
        $$ = tree.NewAlterOptionAlterAutoUpdate(name, io)
    }
|   CHECK ident enforce
    {
        var checkType = $1
        var enforce = $3
        $$ = tree.NewAlterOptionAlterCheck(checkType, enforce)
    }
|   CONSTRAINT ident enforce
    {
        var checkType = $1
        var enforce = $3
        $$ = tree.NewAlterOptionAlterCheck(checkType, enforce)
    }

visibility:
    VISIBLE
    {
        $$ = tree.VISIBLE_TYPE_VISIBLE
    }
|   INVISIBLE
    {
   	    $$ = tree.VISIBLE_TYPE_INVISIBLE
    }

auto_update:
    AUTO_UPDATE '=' TRUE
    {
	$$ = true
    }
|   AUTO_UPDATE '=' FALSE
    {
	$$ = false
    }

alter_account_stmt:
    ALTER ACCOUNT exists_opt account_name_or_param alter_account_auth_option account_status_option account_comment_opt
    {
        var ifExists = $3
        var name = $4
        var authOption = $5
        var statusOption = $6
        var comment = $7

        $$ = tree.NewAlterAccount(
            ifExists,
            name,
            authOption,
            statusOption,
            comment,
        )
    }

alter_database_defaults_stmt:
    ALTER database_or_schema db_name database_default_options
    {
        $$ = &tree.AlterDatabase{Name: tree.Identifier($3), Options: $4}
    }
|   ALTER database_or_schema database_safe_default_options
    {
        $$ = &tree.AlterDatabase{Options: $3}
    }

database_default_options:
    database_default_option
    {
        $$ = []tree.CreateOption{$1}
    }
|   database_default_options database_default_option
    {
        $$ = append($1, $2)
    }

database_default_option:
    charset_keyword equal_opt charset_name
    {
        $$ = tree.NewCreateOptionCharset(false, $3)
    }
|   DEFAULT charset_keyword equal_opt charset_name
    {
        $$ = tree.NewCreateOptionCharset(true, $4)
    }
|   COLLATE equal_opt collate_name
    {
        $$ = tree.NewCreateOptionCollate(false, $3)
    }
|   DEFAULT COLLATE equal_opt collate_name
    {
        $$ = tree.NewCreateOptionCollate(true, $4)
    }

database_safe_default_options:
    database_safe_default_option
    {
        $$ = []tree.CreateOption{$1}
    }
|   database_safe_default_options database_default_option
    {
        $$ = append($1, $2)
    }

database_safe_default_option:
    CHARACTER SET equal_opt charset_name
    {
        $$ = tree.NewCreateOptionCharset(false, $4)
    }
|   DEFAULT charset_keyword equal_opt charset_name
    {
        $$ = tree.NewCreateOptionCharset(true, $4)
    }
|   COLLATE equal_opt collate_name
    {
        $$ = tree.NewCreateOptionCollate(false, $3)
    }
|   DEFAULT COLLATE equal_opt collate_name
    {
        $$ = tree.NewCreateOptionCollate(true, $4)
    }

alter_database_config_stmt:
    ALTER database_or_schema db_name SET MYSQL_COMPATIBILITY_MODE '=' STRING
    {
        var accountName = ""
        var dbName = $3
        var isAccountLevel = false
        var updateConfig = $7

        $$ = tree.NewAlterDataBaseConfig(
            accountName,
            dbName,
            isAccountLevel,
            tree.MYSQL_COMPATIBILITY_MODE,
            updateConfig,
        )
    }
|   ALTER database_or_schema db_name SET UNIQUE_CHECK_ON_AUTOINCR '=' STRING
    {
        var accountName = ""
        var dbName = $3
        var isAccountLevel = false
        var updateConfig = $7

        $$ = tree.NewAlterDataBaseConfig(
            accountName,
            dbName,
            isAccountLevel,
            tree.UNIQUE_CHECK_ON_AUTOINCR,
            updateConfig,
        )
    }
|   ALTER ACCOUNT CONFIG account_name SET MYSQL_COMPATIBILITY_MODE '=' STRING
    {
        var accountName = $4
        var dbName = ""
        var isAccountLevel = true
        var updateConfig = $8

        $$ = tree.NewAlterDataBaseConfig(
            accountName,
            dbName,
            isAccountLevel,
            tree.MYSQL_COMPATIBILITY_MODE,
            updateConfig,
        )
    }
|   ALTER ACCOUNT CONFIG SET MYSQL_COMPATIBILITY_MODE  var_name equal_or_assignment set_expr
    {
        assignments := []*tree.VarAssignmentExpr{
            {
                System: true,
                Global: true,
                Name: $6,
                Value: $8,
            },
        }
        $$ = &tree.SetVar{Assignments: assignments}
    }

alter_account_auth_option:
{
    $$ = tree.AlterAccountAuthOption{
       Exist: false,
    }
}
| ADMIN_NAME equal_opt account_admin_name account_identified
{
    $$ = tree.AlterAccountAuthOption{
        Exist: true,
        Equal:$2,
        AdminName:$3,
        IdentifiedType:$4,
    }
}

alter_user_stmt:
    ALTER USER exists_opt user_spec_list_of_create_user default_role_opt pwd_or_lck_opt user_comment_or_attribute_opt
    {
        // Create temporary variables with meaningful names
        ifExists := $3
        users := $4
        role := $5
        miscOpt := $6
        commentOrAttribute := $7

        // Use the temporary variables to call the function
        $$ = tree.NewAlterUser(ifExists, users, role, miscOpt, commentOrAttribute)
    }
|   ALTER USER exists_opt user_name UNLOCK user_comment_or_attribute_opt
    {
        ifExists := $3
        var Username = $4.Username
        var Hostname = $4.Hostname
        user := tree.NewUser(Username,Hostname,nil)
        users := []*tree.User{user}
        miscOpt := tree.NewUserMiscOptionAccountUnlock()
        commentOrAttribute := $6
        $$ = tree.NewAlterUser(ifExists, users, nil, miscOpt, commentOrAttribute)
    }
|   ALTER USER exists_opt user_name LOCK user_comment_or_attribute_opt
    {
        ifExists := $3
        var Username = $4.Username
        var Hostname = $4.Hostname
        user := tree.NewUser(Username,Hostname,nil)
        users := []*tree.User{user}
        miscOpt := tree.NewUserMiscOptionAccountLock()
        commentOrAttribute := $6
        $$ = tree.NewAlterUser(ifExists, users, nil, miscOpt, commentOrAttribute)
    }

default_role_opt:
    {
        $$ = nil
    }
|   DEFAULT ROLE account_role_name
    {
        var UserName = $3
        $$ = tree.NewRole(
            UserName,
        )
    }

exists_opt:
    {
        $$ = false
    }
|   IF EXISTS
    {
        $$ = true
    }

pwd_or_lck_opt:
    {
        $$ = nil
    }
|   pwd_or_lck
    {
        $$ = $1
    }

//pwd_or_lck_list:
//    pwd_or_lck
//    {
//        $$ = []tree.UserMiscOption{$1}
//    }
//|   pwd_or_lck_list pwd_or_lck
//    {
//        $$ = append($1, $2)
//    }

pwd_or_lck:
    UNLOCK
    {
        $$ = tree.NewUserMiscOptionAccountUnlock()
    }
|   LOCK
    {
        $$ = tree.NewUserMiscOptionAccountLock()
    }
|   pwd_expire
    {
        $$ = tree.NewUserMiscOptionPasswordExpireNone()
    }
|   pwd_expire INTERVAL INTEGRAL DAY
    {
        Value, ok := signedIntegral(yylex, $3)
        if !ok { goto ret1 }
        $$ = tree.NewUserMiscOptionPasswordExpireInterval(
            Value,
        )
    }
|   pwd_expire NEVER
    {
        $$ = tree.NewUserMiscOptionPasswordExpireNever()
    }
|   pwd_expire DEFAULT
    {
        $$ = tree.NewUserMiscOptionPasswordExpireDefault()
    }
|   PASSWORD HISTORY DEFAULT
    {
        $$ = tree.NewUserMiscOptionPasswordHistoryDefault()
    }
|   PASSWORD HISTORY INTEGRAL
    {
        Value, ok := signedIntegral(yylex, $3)
        if !ok { goto ret1 }
        $$ = tree.NewUserMiscOptionPasswordHistoryCount(
            Value,
        )
    }
|   PASSWORD REUSE INTERVAL DEFAULT
    {
        $$ = tree.NewUserMiscOptionPasswordReuseIntervalDefault()
    }
|   PASSWORD REUSE INTERVAL INTEGRAL DAY
    {
        Value, ok := signedIntegral(yylex, $4)
        if !ok { goto ret1 }
        $$ = tree.NewUserMiscOptionPasswordReuseIntervalCount(
            Value,
        )
    }
|   PASSWORD REQUIRE CURRENT
    {
        $$ = tree.NewUserMiscOptionPasswordRequireCurrentNone()
    }
|   PASSWORD REQUIRE CURRENT DEFAULT
    {
        $$ = tree.NewUserMiscOptionPasswordRequireCurrentDefault()
    }
|   PASSWORD REQUIRE CURRENT OPTIONAL
    {
        $$ = tree.NewUserMiscOptionPasswordRequireCurrentOptional()
    }
|   FAILED_LOGIN_ATTEMPTS INTEGRAL
    {
        Value, ok := signedIntegral(yylex, $2)
        if !ok { goto ret1 }
        $$ = tree.NewUserMiscOptionFailedLoginAttempts(
            Value,
        )
    }
|   PASSWORD_LOCK_TIME INTEGRAL
    {
        Value, ok := signedIntegral(yylex, $2)
        if !ok { goto ret1 }
        $$ = tree.NewUserMiscOptionPasswordLockTimeCount(
            Value,
        )
    }
|   PASSWORD_LOCK_TIME UNBOUNDED
    {
        $$ = tree.NewUserMiscOptionPasswordLockTimeUnbounded()
    }

pwd_expire:
    PASSWORD EXPIRE clear_pwd_opt
    {
        $$ = nil
    }

clear_pwd_opt:
    {
        $$ = nil
    }

auth_string:
    STRING

show_stmt:
    show_create_stmt
|   show_columns_stmt
|   show_databases_stmt
|   show_tables_stmt
|   show_sequences_stmt
|   show_property_graphs_stmt
|   show_process_stmt
|   show_errors_stmt
|   show_warnings_stmt
|   show_variables_stmt
|   show_status_stmt
|   show_index_stmt
|   show_index_ignored_stmt
|   show_index_status_stmt
|   show_target_filter_stmt
|   show_table_status_stmt
|   show_grants_stmt
|   show_roles_stmt
|   show_collation_stmt
|   show_function_status_stmt
|   show_procedure_status_stmt
|   show_node_list_stmt
|   show_locks_stmt
|   show_table_num_stmt
|   show_column_num_stmt
|   show_table_values_stmt
|   show_table_size_stmt
|   show_accounts_stmt
|   show_upgrade_stmt
|   show_publications_stmt
|   show_subscriptions_stmt
|   show_publication_coverage_stmt
|   show_ccpr_subscriptions_stmt
|   show_servers_stmt
|   show_stages_stmt
|   show_snapshots_stmt
|   show_pitr_stmt
|   show_recovery_window_stmt
|   show_cdc_stmt
|   show_logservice_replicas_stmt
|   show_logservice_stores_stmt
|   show_logservice_settings_stmt
|   show_rules_on_role_stmt
|   show_sql_tasks_stmt
|   show_sql_task_runs_stmt
|   show_iceberg_stmt
|   show_mongodb_connections_stmt

show_sql_tasks_stmt:
    SHOW TASKS
    {
        $$ = &tree.ShowSQLTasks{}
    }

show_sql_task_runs_stmt:
    SHOW TASK RUNS sql_task_runs_for_opt sql_task_runs_limit_opt
    {
        stmt := &tree.ShowSQLTaskRuns{}
        if $4 != "" {
            stmt.TaskName = tree.Identifier($4)
            stmt.HasTask = true
        }
        if $5 >= 0 {
            stmt.Limit = $5
            stmt.HasLimit = true
        }
        $$ = stmt
    }

sql_task_runs_for_opt:
    {
        $$ = ""
    }
|   FOR ident
    {
        $$ = $2.Compare()
    }

sql_task_runs_limit_opt:
    {
        $$ = -1
    }
|   LIMIT INTEGRAL
    {
        $$ = sqlTaskInt64($2)
    }

show_iceberg_stmt:
    SHOW HIVE CATALOGS
    { $$ = &tree.ShowHiveMetadata{} }
|   SHOW HIVE DATABASES IN CATALOG ident
    { $$ = &tree.ShowHiveMetadata{Catalog:tree.Identifier($6.Compare())} }
|   SHOW HIVE TABLES IN DATABASE ident IN CATALOG ident
    { $$ = &tree.ShowHiveMetadata{Catalog:tree.Identifier($9.Compare()), Database:tree.Identifier($6.Compare())} }
|   SHOW ICEBERG CATALOGS like_opt where_expression_opt
    {
        $$ = &tree.ShowIcebergCatalogs{
            Like: $4,
            Where: $5,
        }
    }

|   SHOW ICEBERG NAMESPACES FROM ident like_opt where_expression_opt
    {
        $$ = &tree.ShowIcebergNamespaces{
            Catalog: tree.Identifier($5.Compare()),
            Like: $6,
            Where: $7,
        }
    }
|   SHOW ICEBERG NAMESPACES IN CATALOG ident like_opt where_expression_opt
    {
        $$ = &tree.ShowIcebergNamespaces{
            Catalog: tree.Identifier($6.Compare()),
            Like: $7,
            Where: $8,
        }
    }
|   SHOW ICEBERG NAMESPACES like_opt where_expression_opt
    {
        $$ = &tree.ShowIcebergNamespaces{
            Like: $4,
            Where: $5,
        }
    }
|   SHOW ICEBERG TABLES like_opt where_expression_opt
    {
        $$ = &tree.ShowIcebergTables{
            Like: $4,
            Where: $5,
        }
    }
|   SHOW ICEBERG TABLES FROM ident like_opt where_expression_opt
    {
        $$ = &tree.ShowIcebergTables{
            Catalog: tree.Identifier($5.Compare()),
            Like: $6,
            Where: $7,
        }
    }
|   SHOW ICEBERG TABLES FROM ident '.' iceberg_namespace_value like_opt where_expression_opt
    {
        $$ = &tree.ShowIcebergTables{
            Catalog: tree.Identifier($5.Compare()),
            Namespace: $7,
            Like: $8,
            Where: $9,
        }
    }
|   SHOW ICEBERG TABLES IN CATALOG ident like_opt where_expression_opt
    {
        $$ = &tree.ShowIcebergTables{
            Catalog: tree.Identifier($6.Compare()),
            Like: $7,
            Where: $8,
        }
    }
|   SHOW ICEBERG TABLES IN NAMESPACE iceberg_namespace_value like_opt where_expression_opt
    {
        $$ = &tree.ShowIcebergTables{
            Namespace: $6,
            Like: $7,
            Where: $8,
        }
    }
|   SHOW ICEBERG TABLES IN NAMESPACE iceberg_namespace_value IN CATALOG ident like_opt where_expression_opt
    {
        $$ = &tree.ShowIcebergTables{
            Namespace: $6,
            Catalog: tree.Identifier($9.Compare()),
            Like: $10,
            Where: $11,
        }
    }

show_mongodb_connections_stmt:
    SHOW MONGODB CONNECTIONS like_opt where_expression_opt
    {
        $$ = &tree.ShowMongoDBConnections{
            Like: $4,
            Where: $5,
        }
    }

iceberg_namespace_value:
    iceberg_option_value {
        yylex.(*Lexer).markDigestNames($<pos>1)
        $$ = $1
    }

show_logservice_replicas_stmt:
    SHOW LOGSERVICE REPLICAS
    {
        $$ = &tree.ShowLogserviceReplicas{}
    }

show_logservice_stores_stmt:
    SHOW LOGSERVICE STORES
    {
        $$ = &tree.ShowLogserviceStores{}
    }

show_logservice_settings_stmt:
    SHOW LOGSERVICE SETTINGS
    {
        $$ = &tree.ShowLogserviceSettings{}
    }

show_rules_on_role_stmt:
    SHOW RULES ON ROLE role_name
    {
        $$ = &tree.ShowRules{
            RoleName: $5.Compare(),
        }
    }

show_collation_stmt:
    SHOW COLLATION like_opt where_expression_opt
    {
        $$ = &tree.ShowCollation{
            Like: $3,
            Where: $4,
        }
    }

show_stages_stmt:
    SHOW STAGES like_opt
    {
        $$ = &tree.ShowStages{
            Like: $3,
        }
    }

show_snapshots_stmt:
    SHOW SNAPSHOTS  where_expression_opt
    {
        $$ = &tree.ShowSnapShots{
            Where: $3,
        }
    }

show_pitr_stmt:
    SHOW PITR where_expression_opt
    {
        $$ = &tree.ShowPitr{
            Where: $3,
        }
    }

show_recovery_window_stmt:
    SHOW RECOVERY_WINDOW FOR ACCOUNT
    {
        $$ = &tree.ShowRecoveryWindow{
            Level: tree.RECOVERYWINDOWLEVELACCOUNT,
        }
    }
|   SHOW RECOVERY_WINDOW FOR DATABASE ident
    {
        $$ = &tree.ShowRecoveryWindow{
            Level: tree.RECOVERYWINDOWLEVELDATABASE,
            DatabaseName: tree.Identifier(yylex.(*Lexer).GetDbOrTblNameCStr($5.Origin()).Compare()),
        }
    }
|   SHOW RECOVERY_WINDOW FOR TABLE ident ident
    {
        $$ = &tree.ShowRecoveryWindow{
            Level: tree.RECOVERYWINDOWLEVELTABLE,
            DatabaseName: tree.Identifier(yylex.(*Lexer).GetDbOrTblNameCStr($5.Origin()).Compare()),
            TableName: tree.Identifier(yylex.(*Lexer).GetDbOrTblNameCStr($6.Origin()).Compare()),
        }
    }
|   SHOW RECOVERY_WINDOW FOR ACCOUNT ident
    {
        $$ = &tree.ShowRecoveryWindow{
            Level: tree.RECOVERYWINDOWLEVELACCOUNT,
            AccountName: tree.Identifier($5.Compare()),
        }
    }

show_grants_stmt:
    SHOW GRANTS
    {
        $$ = &tree.ShowGrants{ShowGrantType: tree.GrantForUser}
    }
|   SHOW GRANTS FOR user_name using_roles_opt
    {
        $$ = &tree.ShowGrants{Username: $4.Username, Hostname: $4.Hostname, Roles: $5, ShowGrantType: tree.GrantForUser}
    }
|   SHOW GRANTS FOR CURRENT_USER braces_opt using_roles_opt
    {
        $$ = &tree.ShowGrants{CurrentUser: true, Roles: $6, ShowGrantType: tree.GrantForUser}
    }
|   SHOW GRANTS FOR ROLE ident
    {
        s := &tree.ShowGrants{}
        roles := []*tree.Role{
            {UserName: $5.Compare()},
        }
        s.Roles = roles
        s.ShowGrantType = tree.GrantForRole
        $$ = s
    }

using_roles_opt:
    {
        $$ = nil
    }
|    USING role_spec_list
    {
        $$ = $2
    }

show_table_status_stmt:
    SHOW TABLE STATUS from_or_in_opt db_name_opt like_opt where_expression_opt
    {
        $$ = &tree.ShowTableStatus{DbName: $5, Like: $6, Where: $7}
    }

from_or_in_opt:
    {}
|    from_or_in

db_name_opt:
    {}
|    db_name

show_function_status_stmt:
    SHOW FUNCTION STATUS like_opt where_expression_opt
    {
       $$ = &tree.ShowFunctionOrProcedureStatus{
            Like: $4,
            Where: $5,
            IsFunction: true,
        }
    }

show_procedure_status_stmt:
    SHOW PROCEDURE STATUS like_opt where_expression_opt
    {
        $$ = &tree.ShowFunctionOrProcedureStatus{
            Like: $4,
            Where: $5,
            IsFunction: false,
        }
    }

show_roles_stmt:
    SHOW ROLES like_opt
    {
        $$ = &tree.ShowRolesStmt{
            Like: $3,
        }
    }

show_node_list_stmt:
    SHOW NODE LIST
    {
       $$ = &tree.ShowNodeList{}
    }

show_locks_stmt:
    SHOW LOCKS
    {
       $$ = &tree.ShowLocks{}
    }

show_table_num_stmt:
    SHOW TABLE_NUMBER from_or_in_opt db_name_opt
    {
      $$ = &tree.ShowTableNumber{DbName: $4}
    }

show_column_num_stmt:
    SHOW COLUMN_NUMBER table_column_name database_name_opt
    {
       $$ = &tree.ShowColumnNumber{Table: $3, DbName: $4}
    }

show_table_values_stmt:
    SHOW TABLE_VALUES table_column_name database_name_opt
    {
       $$ = &tree.ShowTableValues{Table: $3, DbName: $4}
    }

show_table_size_stmt:
    SHOW TABLE_SIZE table_column_name database_name_opt
    {
       $$ = &tree.ShowTableSize{Table: $3, DbName: $4}
    }

show_target_filter_stmt:
    SHOW show_target like_opt where_expression_opt
    {
        s := $2.(*tree.ShowTarget)
        s.Like = $3
        s.Where = $4
        $$ = s
    }

show_target:
    CONFIG
    {
        $$ = &tree.ShowTarget{Type: tree.ShowConfig}
    }
|    charset_keyword
    {
        $$ = &tree.ShowTarget{Type: tree.ShowCharset}
    }
|    ENGINES
    {
        $$ = &tree.ShowTarget{Type: tree.ShowEngines}
    }
|    TRIGGERS from_or_in_opt db_name_opt
    {
        $$ = &tree.ShowTarget{DbName: $3, Type: tree.ShowTriggers}
    }
|    EVENTS from_or_in_opt db_name_opt
    {
        $$ = &tree.ShowTarget{DbName: $3, Type: tree.ShowEvents}
    }
|    PLUGINS
    {
        $$ = &tree.ShowTarget{Type: tree.ShowPlugins}
    }
|    PRIVILEGES
    {
        $$ = &tree.ShowTarget{Type: tree.ShowPrivileges}
    }
|    PROFILES
    {
        $$ = &tree.ShowTarget{Type: tree.ShowProfiles}
    }

show_index_stmt:
    SHOW extended_opt index_kwd table_column_name database_name_opt where_expression_opt
    {
        $$ = &tree.ShowIndex{
            TableName: $4,
            DbName: $5,
            Where: $6,
        }
    }

show_index_ignored_stmt:
    SHOW extended_opt index_kwd IGNORED from_or_in unresolved_object_name where_expression_opt
    {
        $$ = &tree.ShowIndexIgnored{
            TableName: $6,
            Where: $7,
        }
    }

show_index_status_stmt:
    SHOW extended_opt index_kwd STATUS from_or_in unresolved_object_name where_expression_opt
    {
        $$ = &tree.ShowIndexStatus{
            TableName: $6,
            Where: $7,
        }
    }

extended_opt:
    {}
|    EXTENDED
    {}

index_kwd:
    INDEX
|   INDEXES
|   KEYS

show_variables_stmt:
    SHOW global_scope VARIABLES like_opt where_expression_opt
    {
        $$ = &tree.ShowVariables{
            Global: $2,
            Like: $4,
            Where: $5,
        }
    }

show_status_stmt:
    SHOW global_scope STATUS like_opt where_expression_opt
    {
        $$ = &tree.ShowStatus{
            Global: $2,
            Like: $4,
            Where: $5,
        }
    }

global_scope:
    {
        $$ = false
    }
|   GLOBAL
    {
        $$ = true
    }
|   SESSION
    {
        $$ = false
    }

show_warnings_stmt:
    SHOW WARNINGS limit_opt
    {
        $$ = &tree.ShowWarnings{Limit: $3}
    }
|   SHOW COUNT '(' '*' ')' WARNINGS
    {
        $$ = &tree.ShowWarnings{Count: true}
    }

show_errors_stmt:
    SHOW ERRORS limit_opt
    {
        $$ = &tree.ShowErrors{Limit: $3}
    }
|   SHOW COUNT '(' '*' ')' ERRORS
    {
        $$ = &tree.ShowErrors{Count: true}
    }

show_process_stmt:
    SHOW full_opt PROCESSLIST
    {
        $$ = &tree.ShowProcessList{Full: $2}
    }

show_property_graphs_stmt:
    SHOW PROPERTY ident database_name_opt
    {
        // GRAPHS is matched as text so that it stays an ordinary identifier.
        if $3.Compare() != "graphs" {
            yylex.Error("expected GRAPHS after SHOW PROPERTY")
            goto ret1
        }
        $$ = &tree.ShowPropertyGraphs{DBName: $4}
    }

show_sequences_stmt:
    SHOW SEQUENCES database_name_opt where_expression_opt
    {
        $$ = &tree.ShowSequences{
           DBName: $3,
           Where: $4,
        }
    }

show_tables_stmt:
    SHOW full_opt TABLES database_name_opt like_opt where_expression_opt table_snapshot_opt
    {
        $$ = &tree.ShowTables{
            Open: false,
            Full: $2,
            DBName: $4,
            Like: $5,
            Where: $6,
            AtTsExpr: $7,
        }
    }
|   SHOW OPEN full_opt TABLES database_name_opt like_opt where_expression_opt
    {
        $$ = &tree.ShowTables{
            Open: true,
            Full: $3,
            DBName: $5,
            Like: $6,
            Where: $7,
        }
    }

show_databases_stmt:
    SHOW DATABASES like_opt where_expression_opt table_snapshot_opt
    {
        $$ = &tree.ShowDatabases{
            Like: $3, 
            Where: $4,
            AtTsExpr: $5,
        }
    }
|   SHOW SCHEMAS like_opt where_expression_opt
    {
        $$ = &tree.ShowDatabases{Like: $3, Where: $4}
    }

show_columns_stmt:
    SHOW full_opt fields_or_columns table_column_name database_name_opt like_opt where_expression_opt
    {
        $$ = &tree.ShowColumns{
            Ext: false,
            Full: $2,
            Table: $4,
            // colName: $3,
            DBName: $5,
            Like: $6,
            Where: $7,
        }
    }
|   SHOW EXTENDED full_opt fields_or_columns table_column_name database_name_opt like_opt where_expression_opt
    {
        $$ = &tree.ShowColumns{
            Ext: true,
            Full: $3,
            Table: $5,
            // colName: $3,
            DBName: $6,
            Like: $7,
            Where: $8,
        }
    }

show_accounts_stmt:
    SHOW ACCOUNTS like_opt
    {
        $$ = &tree.ShowAccounts{Like: $3}
    }

show_publications_stmt:
    SHOW PUBLICATIONS like_opt
    {
	$$ = &tree.ShowPublications{Like: $3}
    }

show_publication_coverage_stmt:
    SHOW PUBLICATION COVERAGE db_name
    {
	$$ = &tree.ShowPublicationCoverage{Name: $4}
    }

show_upgrade_stmt:
    SHOW UPGRADE
    {
    	$$ = &tree.ShowAccountUpgrade{}
    }

show_subscriptions_stmt:
    SHOW SUBSCRIPTIONS like_opt
    {
	    $$ = &tree.ShowSubscriptions{Like: $3}
    }
|   SHOW SUBSCRIPTIONS ALL like_opt
    {
	    $$ = &tree.ShowSubscriptions{All: true, Like: $4}
    }

show_ccpr_subscriptions_stmt:
    SHOW CCPR SUBSCRIPTION STRING {
        yylex.(*Lexer).markDigestNames($<pos>4)
        $$ = &tree.ShowCcprSubscriptions{TaskId: $4}
    }
|   SHOW CCPR SUBSCRIPTIONS
    {
	    $$ = &tree.ShowCcprSubscriptions{}
    }

like_opt:
    {
        $$ = nil
    }
|   LIKE simple_expr
    {
        $$ = tree.NewComparisonExpr(tree.LIKE, nil, $2)
    }
|   ILIKE simple_expr
    {
        $$ = tree.NewComparisonExpr(tree.ILIKE, nil, $2)
    }

database_name_opt:
    {
        $$ = ""
    }
|   from_or_in ident
    {
        $$ = $2.Compare()
    }

table_column_name:
    from_or_in unresolved_object_name
    {
        $$ = $2
    }

from_or_in:
    FROM
|   IN

fields_or_columns:
    FIELDS
|   COLUMNS

full_opt:
    {
        $$ = false
    }
|   FULL
    {
        $$ = true
    }

show_create_stmt:
    SHOW CREATE TABLE table_name_unresolved table_snapshot_opt
    {
        $$ = &tree.ShowCreateTable{
            Name: $4,
            AtTsExpr: $5,
        }
    }
|   SHOW CREATE PROPERTY GRAPH table_name
    {
        $$ = &tree.ShowCreatePropertyGraph{Name: $5}
    }
|
    SHOW CREATE VIEW table_name_unresolved table_snapshot_opt
    {
        $$ = &tree.ShowCreateView{
            Name: $4,
            AtTsExpr: $5,
        }
    }
|   SHOW CREATE DATABASE not_exists_opt db_name table_snapshot_opt
    {
        $$ = &tree.ShowCreateDatabase{
            IfNotExists: $4,
            Name: $5,
            AtTsExpr: $6,
        }
    }
|   SHOW CREATE PUBLICATION db_name
    {
	    $$ = &tree.ShowCreatePublications{Name: $4}
    }
|   SHOW CREATE FUNCTION proc_name
    {
        $$ = &tree.ShowCreateRoutine{IsFunction: true, Name: $4}
    }
|   SHOW CREATE PROCEDURE proc_name
    {
        $$ = &tree.ShowCreateRoutine{Name: $4}
    }

show_servers_stmt:
    SHOW BACKEND SERVERS
    {
        $$ = &tree.ShowBackendServers{}
    }

table_name_unresolved:
    ident
    {
        tblName := yylex.(*Lexer).GetDbOrTblName($1.Origin())
        $$ = tree.NewUnresolvedObjectName(tblName)
    }
|   ident '.' ident
    {
        dbName := yylex.(*Lexer).GetDbOrTblName($1.Origin())
        tblName := yylex.(*Lexer).GetDbOrTblName($3.Origin())
        $$ = tree.NewUnresolvedObjectName(dbName, tblName)
    }

db_name:
    ident
    {
		$$ = yylex.(*Lexer).GetDbOrTblName($1.Origin())
    }

unresolved_object_name:
    ident
    {
        tblName := yylex.(*Lexer).GetDbOrTblName($1.Origin())
        $$ = tree.NewUnresolvedObjectName(tblName)
    }
|   ident '.' ident
    {
        dbName := yylex.(*Lexer).GetDbOrTblName($1.Origin())
        tblName := yylex.(*Lexer).GetDbOrTblName($3.Origin())
        $$ = tree.NewUnresolvedObjectName(dbName, tblName)
    }
|   ident '.' ident '.' ident
    {
        $$ = tree.NewUnresolvedObjectName($1.Compare(), $3.Compare(), $5.Compare())
    }

truncate_table_stmt:
    TRUNCATE table_name
    {
    	$$ = tree.NewTruncateTable($2)
    }
|   TRUNCATE TABLE table_name
    {
	    $$ = tree.NewTruncateTable($3)
    }

drop_stmt:
    drop_ddl_stmt

drop_ddl_stmt:
    DROP PROPERTY GRAPH exists_opt table_name
    {
        $$ = &tree.DropPropertyGraph{IfExists: $4, Name: $5}
    }
|   drop_database_stmt
|   drop_prepare_stmt
|   drop_table_stmt
|   drop_view_stmt
|   drop_index_stmt
|   drop_role_stmt
|   drop_user_stmt
|   drop_account_stmt
|   drop_function_stmt
|   drop_aggregate_stmt
|   drop_sequence_stmt
|   drop_publication_stmt
|   drop_ccpr_subscription_stmt
|   drop_procedure_stmt
|   drop_stage_stmt
|   drop_snapshot_stmt
|   drop_pitr_stmt
|   drop_cdc_stmt
|   drop_sql_task_stmt
|   drop_iceberg_catalog_stmt
|   drop_mongodb_connection_stmt

drop_sql_task_stmt:
    DROP TASK exists_opt ident
    {
        $$ = &tree.DropSQLTask{
            IfExists: $3,
            Name: tree.Identifier($4.Compare()),
        }
    }

drop_iceberg_catalog_stmt:
    DROP HIVE CATALOG exists_opt ident
    {
        $$ = &tree.DropHiveCatalog{Name:tree.Identifier($5.Compare()), IfExists:$4}
    }
|   DROP ICEBERG CATALOG exists_opt ident
    {
        $$ = &tree.DropIcebergCatalog{
            IfExists: $4,
            Name: tree.Identifier($5.Compare()),
        }
    }

drop_mongodb_connection_stmt:
    DROP MONGODB CONNECTION exists_opt ident
    {
        $$ = &tree.DropMongoDBConnection{
            IfExists: $4,
            Name: tree.Identifier($5.Compare()),
        }
    }

drop_sequence_stmt:
    DROP SEQUENCE exists_opt table_name_list
    {
        var ifExists = $3
        var name = $4
        $$ = tree.NewDropSequence(ifExists, name)
    }

drop_account_stmt:
    DROP ACCOUNT exists_opt account_name_or_param
    {
        var ifExists = $3
        var name = $4
        $$ = tree.NewDropAccount(ifExists, name)
    }

drop_user_stmt:
    DROP USER exists_opt drop_user_spec_list
    {
        var ifExists = $3
        var users = $4
        $$ = tree.NewDropUser(ifExists, users)
    }

drop_user_spec_list:
    drop_user_spec
    {
        $$ = []*tree.User{$1}
    }
|   drop_user_spec_list ',' drop_user_spec
    {
        $$ = append($1, $3)
    }

drop_user_spec:
    user_name
    {
        var Username = $1.Username
        var Hostname = $1.Hostname
        var AuthOption *tree.AccountIdentified
        $$ = tree.NewUser(
            Username,
            Hostname,
            AuthOption,
        )
    }

drop_role_stmt:
    DROP ROLE exists_opt role_spec_list
    {
        var ifExists = $3
        var roles = $4
        $$ = tree.NewDropRole(ifExists, roles)
    }

drop_index_stmt:
    DROP INDEX exists_opt ident ON table_name
    {
        var name = tree.Identifier($4.Compare())
        var tableName = $6
        var ifExists = $3
        $$ = tree.NewDropIndex(name, tableName, ifExists)
    }

drop_table_stmt:
    DROP temporary_opt TABLE exists_opt table_name_list drop_table_opt
    {
        var ifExists = $4
        var names = $5
        var stmt = tree.NewDropTable(ifExists, names)
        stmt.Temporary = $2
        $$ = stmt
    }

drop_view_stmt:
	DROP MATERIALIZED VIEW exists_opt table_name_list
	{
		$$ = tree.NewDropMaterializedView($4, $5)
	}
|
    DROP VIEW exists_opt table_name_list drop_table_opt
    {
        var ifExists = $3
        var names = $4
        $$ = tree.NewDropView(ifExists, names)
    }

drop_database_stmt:
    DROP DATABASE exists_opt db_name_ident
    {
        var name = tree.Identifier(yylex.(*Lexer).GetDbOrTblName($4.Origin()))
        var ifExists = $3
        $$ = tree.NewDropDatabase(name, ifExists)
    }
|   DROP SCHEMA exists_opt db_name_ident
    {
        var name = tree.Identifier(yylex.(*Lexer).GetDbOrTblName($4.Origin()))
        var ifExists = $3
        $$ = tree.NewDropDatabase(name, ifExists)
    }

drop_prepare_stmt:
    DROP PREPARE stmt_name
    {
        $$ = tree.NewDeallocate(tree.Identifier($3), true)
    }

drop_function_stmt:
    DROP FUNCTION exists_opt func_name '(' func_args_list_opt ')'
    {
        var ifExists = $3
        var name = $4
        var args = $6
        var dropFunction = tree.NewDropFunction(name, args)
        dropFunction.IfExists = ifExists
        $$ = dropFunction
    }

drop_aggregate_stmt:
    DROP AGGREGATE exists_opt func_name '(' func_args_list_opt ')'
    {
        var dropFunction = tree.NewDropFunction($4, $6)
        dropFunction.IfExists = $3
        dropFunction.Aggregate = true
        $$ = dropFunction
    }

drop_procedure_stmt:
    DROP PROCEDURE proc_name
    {
        var name = $3
        var ifExists = false
        $$ = tree.NewDropProcedure(name, ifExists)
    }
|    DROP PROCEDURE IF EXISTS proc_name
    {
        var name = $5
        var ifExists = true
        $$ = tree.NewDropProcedure(name, ifExists)
    }

delete_stmt:
    delete_without_using_stmt
    {
        if intoErr := tree.ValidateSelectIntoEnclosingStatement($1); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        $$ = $1
    }
|    delete_with_using_stmt
    {
        if intoErr := tree.ValidateSelectIntoEnclosingStatement($1); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        $$ = $1
    }
|    with_clause delete_with_using_stmt
    {
        $2.(*tree.Delete).With = $1
        if intoErr := tree.ValidateSelectIntoEnclosingStatement($2); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        $$ = $2
    }
|    with_clause delete_without_using_stmt
    {
        $2.(*tree.Delete).With = $1
        if intoErr := tree.ValidateSelectIntoEnclosingStatement($2); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        $$ = $2
    }

delete_without_using_stmt:
    DELETE priority_opt quick_opt ignore_opt FROM table_name partition_clause_opt as_opt_id where_expression_opt order_by_opt limit_opt returning_clause_opt {
        yylex.(*Lexer).markDigestToken($<pos>1, digestHintPrefix)
        // Single-Table Syntax
        t := &tree.AliasedTableExpr {
            Expr: $6,
            As: tree.AliasClause{
                Alias: tree.Identifier($8),
            },
        }
        $$ = &tree.Delete{
            Tables: tree.TableExprs{t},
            Priority: $2,
            Quick: $3 != "",
            Ignore: $4 != "",
            PartitionNames: $7,
            Where: $9,
            OrderBy: $10,
            Limit: $11,
            Returning: $12,
        }
    }
|    DELETE priority_opt quick_opt ignore_opt table_name_wild_list FROM table_references where_expression_opt returning_clause_opt {
        yylex.(*Lexer).markDigestToken($<pos>1, digestHintPrefix)
        // Multiple-Table Syntax
        $$ = &tree.Delete{
            Tables: $5,
            Priority: $2,
            Quick: $3 != "",
            Ignore: $4 != "",
            Where: $8,
            TableRefs: tree.TableExprs{$7},
            Returning: $9,
        }
    }

delete_with_using_stmt:
    DELETE priority_opt quick_opt ignore_opt FROM table_name_wild_list USING table_references where_expression_opt returning_clause_opt {
        yylex.(*Lexer).markDigestToken($<pos>1, digestHintPrefix)
        // Multiple-Table Syntax
        $$ = &tree.Delete{
            Tables: $6,
            Priority: $2,
            Quick: $3 != "",
            Ignore: $4 != "",
            Where: $9,
            TableRefs: tree.TableExprs{$8},
            Returning: $10,
        }
    }

table_name_wild_list:
    table_name_opt_wild
    {
        $$ = tree.TableExprs{$1}
    }
|    table_name_wild_list ',' table_name_opt_wild
    {
        $$ = append($1, $3)
    }

table_name_opt_wild:
    ident wild_opt
    {
        tblName := yylex.(*Lexer).GetDbOrTblName($1.Origin())
        prefix := tree.ObjectNamePrefix{ExplicitSchema: false}
        $$ = tree.NewTableName(tree.Identifier(tblName), prefix, nil)
    }
|    ident '.' ident wild_opt
    {
        dbName := yylex.(*Lexer).GetDbOrTblName($1.Origin())
        tblName := yylex.(*Lexer).GetDbOrTblName($3.Origin())
        prefix := tree.ObjectNamePrefix{SchemaName: tree.Identifier(dbName), ExplicitSchema: true}
        $$ = tree.NewTableName(tree.Identifier(tblName), prefix, nil)
    }

wild_opt:
    %prec EMPTY
    {}
|    '.' '*'
    {}

priority_opt:
    { $$ = "" }
|    priority

priority:
    LOW_PRIORITY
|    HIGH_PRIORITY
|    DELAYED

quick_opt:
    { $$ = "" }
|    QUICK

ignore_opt:
    {
        $$ = ""
    }
|    IGNORE
    {
        $$ = "ignore"
    }

// MySQL REPLACE only allows LOW_PRIORITY or DELAYED (not HIGH_PRIORITY). Both are
// accepted for compatibility and ignored: MatrixOne has no corresponding scheduling,
// and DELAYED is treated as a plain REPLACE (as in MySQL 8.0).
replace_priority_opt:
    {}
|    LOW_PRIORITY
|    DELAYED

replace_stmt:
    REPLACE replace_priority_opt into_table_name partition_clause_opt replace_data returning_clause_opt {
        yylex.(*Lexer).markDigestToken($<pos>1, digestHintPrefix)
        rep := $5
        if intoErr := tree.ValidateSelectIntoNotAllowed(rep.Rows); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        rep.Table = $3
		target := $3.(*tree.TableName)
		rep.TargetDatabaseName = target.SchemaName
		rep.TargetTableName = target.ObjectName
        rep.PartitionNames = $4
        rep.Returning = $6
        $$ = rep
    }

replace_data:
    VALUES replace_values_list
    {
        vc := tree.NewValuesClause($2)
        $$ = &tree.Replace{
            Rows: tree.NewSelect(vc, nil, nil),
        }
    }
|   select_stmt
    {
        $$ = &tree.Replace{
            Rows: $1,
        }
    }
|   '(' insert_column_list ')' VALUES replace_values_list
    {
        vc := tree.NewValuesClause($5)
        $$ = &tree.Replace{
            Columns: $2.Identifiers,
            ColumnNames: $2.Names,
            Rows: tree.NewSelect(vc, nil, nil),
        }
    }
|   '(' ')' VALUES replace_values_list
    {
        vc := tree.NewValuesClause($4)
        $$ = &tree.Replace{
            Rows: tree.NewSelect(vc, nil, nil),
        }
    }
|   '(' insert_column_list ')' select_stmt
    {
        $$ = &tree.Replace{
            Columns: $2.Identifiers,
            ColumnNames: $2.Names,
            Rows: $4,
        }
    }
|	SET set_value_list
	{
		if $2 == nil {
			yylex.Error("the set list of replace can not be empty")
			goto ret1
		}
		var identList tree.IdentifierList
		var columnNames []*tree.UnresolvedName
		var valueList tree.Exprs
		for _, a := range $2 {
			identList = append(identList, a.Column)
			columnNames = append(columnNames, a.ColumnName)
			valueList = append(valueList, a.Expr)
		}
		vc := tree.NewValuesClause([]tree.Exprs{valueList})
		$$ = &tree.Replace{
			Columns: identList,
			ColumnNames: columnNames,
			Rows: tree.NewSelect(vc, nil, nil),
			IsSetFormat: true,
		}
	}

insert_stmt:
    insert_no_with_stmt
|   with_clause insert_no_with_stmt
    {
        $2.(*tree.Insert).With = $1
        if intoErr := tree.ValidateSelectIntoEnclosingStatement($2); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        $$ = $2
    }
|   multi_insert_stmt
|   with_clause multi_insert_stmt
    {
        $2.(*tree.MultiInsert).With = $1
        $$ = $2
    }

// Snowflake-style multi-table INSERT. The source query must not start with
// '(' unless the preceding INTO clause carries a column list, because the
// grammar cannot tell a parenthesized subquery from an INTO column list.
multi_insert_stmt:
    INSERT ALL multi_insert_into_list select_stmt {
        yylex.(*Lexer).markDigestToken($<pos>1, digestHintPrefix)
        if intoErr := tree.ValidateSelectIntoNotAllowed($4); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        $$ = &tree.MultiInsert{Targets: $3, Source: $4}
    }
|   INSERT ALL multi_insert_when_list multi_insert_else_opt select_stmt {
        yylex.(*Lexer).markDigestToken($<pos>1, digestHintPrefix)
        if intoErr := tree.ValidateSelectIntoNotAllowed($5); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        $$ = &tree.MultiInsert{Whens: $3, Else: $4, Source: $5}
    }
|   INSERT FIRST multi_insert_when_list multi_insert_else_opt select_stmt {
        yylex.(*Lexer).markDigestToken($<pos>1, digestHintPrefix)
        if intoErr := tree.ValidateSelectIntoNotAllowed($5); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        $$ = &tree.MultiInsert{First: true, Whens: $3, Else: $4, Source: $5}
    }

multi_insert_when_list:
    multi_insert_when
    {
        $$ = []*tree.MultiInsertWhen{$1}
    }
|   multi_insert_when_list multi_insert_when
    {
        $$ = append($1, $2)
    }

multi_insert_when:
    WHEN expression THEN multi_insert_into_list
    {
        $$ = &tree.MultiInsertWhen{Cond: $2, Targets: $4}
    }

multi_insert_else_opt:
    {
        $$ = nil
    }
|   ELSE multi_insert_into_list
    {
        $$ = $2
    }

multi_insert_into_list:
    multi_insert_into
    {
        $$ = []*tree.MultiInsertTarget{$1}
    }
|   multi_insert_into_list multi_insert_into
    {
        $$ = append($1, $2)
    }

multi_insert_into:
    INTO table_name %prec LOWER_THAN_LPAREN
    {
        $$ = &tree.MultiInsertTarget{Table: $2}
    }
|   INTO table_name VALUES '(' expression_list ')'
    {
        $$ = &tree.MultiInsertTarget{Table: $2, Values: $5}
    }
|   INTO table_name '(' insert_column_list ')'
    {
        $$ = &tree.MultiInsertTarget{Table: $2, Columns: $4.Identifiers, ColumnNames: $4.Names}
    }
|   INTO table_name '(' insert_column_list ')' VALUES '(' expression_list ')'
    {
        $$ = &tree.MultiInsertTarget{Table: $2, Columns: $4.Identifiers, ColumnNames: $4.Names, Values: $8}
    }

insert_no_with_stmt:
    INSERT into_table_name insert_partition_clause_opt insert_data on_duplicate_key_update_opt returning_clause_opt {
        yylex.(*Lexer).markDigestToken($<pos>1, digestHintPrefix)
        ins := $4
        if intoErr := tree.ValidateSelectIntoNotAllowed(ins.Rows); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        ins.Table = $2
		target := $2.(*tree.TableName)
		ins.TargetDatabaseName = target.SchemaName
		ins.TargetTableName = target.ObjectName
        if $3 != nil {
            ins.PartitionNames = $3.Names
            ins.PartitionValues = $3.Values
        }
        ins.OnDuplicateUpdate = $5
        if len(ins.OnDuplicateUpdate) == 1 && ins.OnDuplicateUpdate[0] == nil {
            ins.Ignore = true
            ins.OnDuplicateUpdate = nil
        }
        ins.Returning = $6
        $$ = ins
    }
|   INSERT OVERWRITE into_table_name insert_partition_clause_opt insert_data returning_clause_opt {
        yylex.(*Lexer).markDigestToken($<pos>1, digestHintPrefix)
        ins := $5
        if ins.RowAlias != nil {
            yylex.Error("INSERT OVERWRITE does not support a row alias")
            goto ret1
        }
        if intoErr := tree.ValidateSelectIntoNotAllowed(ins.Rows); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        ins.Table = $3
		target := $3.(*tree.TableName)
		ins.TargetDatabaseName = target.SchemaName
		ins.TargetTableName = target.ObjectName
        if $4 != nil {
            ins.PartitionNames = $4.Names
            ins.PartitionValues = $4.Values
        }
        ins.Overwrite = true
        ins.Returning = $6
        $$ = ins
    }
|   INSERT IGNORE into_table_name insert_partition_clause_opt insert_data returning_clause_opt {
        yylex.(*Lexer).markDigestToken($<pos>1, digestHintPrefix)
        ins := $5
        if intoErr := tree.ValidateSelectIntoNotAllowed(ins.Rows); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        ins.Table = $3
		target := $3.(*tree.TableName)
		ins.TargetDatabaseName = target.SchemaName
		ins.TargetTableName = target.ObjectName
        if $4 != nil {
            ins.PartitionNames = $4.Names
            ins.PartitionValues = $4.Values
        }
        ins.Ignore = true
        ins.OnDuplicateUpdate = nil
        ins.Returning = $6
        $$ = ins
    }
|   INSERT IGNORE into_table_name insert_partition_clause_opt insert_data on_duplicate_key_update returning_clause_opt {
        yylex.(*Lexer).markDigestToken($<pos>1, digestHintPrefix)
        ins := $5
        if intoErr := tree.ValidateSelectIntoNotAllowed(ins.Rows); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        ins.Table = $3
		target := $3.(*tree.TableName)
		ins.TargetDatabaseName = target.SchemaName
		ins.TargetTableName = target.ObjectName
        if $4 != nil {
            ins.PartitionNames = $4.Names
            ins.PartitionValues = $4.Values
        }
        ins.Ignore = true
        ins.OnDuplicateUpdate = $6
        if len(ins.OnDuplicateUpdate) == 1 && ins.OnDuplicateUpdate[0] == nil {
            ins.OnDuplicateUpdate = nil
        }
        ins.Returning = $7
        $$ = ins
    }

returning_clause_opt:
    {
        $$ = nil
    }
|   RETURNING select_expression_list
    {
        $$ = $2
    }

merge_stmt:
    merge_no_with_stmt
    {
        $$ = $1
    }
|   with_clause merge_no_with_stmt
    {
        $2.With = $1
        $$ = $2
    }

merge_no_with_stmt:
    MERGE INTO table_reference USING table_reference ON expression merge_when_list
    {
        $$ = &tree.Merge{
            Target: $3,
            Source: $5,
            On: $7,
            Clauses: $8,
        }
    }
|   MERGE INTO table_reference USING table_reference ON expression merge_when_list RETURNING select_expression_list
    {
        $$ = &tree.Merge{
            Target: $3,
            Source: $5,
            On: $7,
            Clauses: $8,
            Returning: $10,
        }
    }

merge_when_list:
    merge_when_clause
    {
        $$ = tree.MergeClauses{$1}
    }
|   merge_when_list merge_when_clause
    {
        $$ = append($1, $2)
    }

merge_when_clause:
    WHEN matched_keyword merge_search_condition_opt THEN UPDATE SET update_list
    {
        $$ = &tree.MergeClause{
            Matched: true,
            Condition: $3,
            Action: tree.MergeActionUpdate,
            UpdateExprs: $7,
        }
    }
|   WHEN matched_keyword merge_search_condition_opt THEN DELETE
    {
        $$ = &tree.MergeClause{
            Matched: true,
            Condition: $3,
            Action: tree.MergeActionDelete,
        }
    }
|   WHEN NOT matched_keyword merge_search_condition_opt THEN INSERT '(' merge_insert_column_list ')' VALUES '(' expression_list ')'
    {
        $$ = &tree.MergeClause{
            Matched: false,
            Condition: $4,
            Action: tree.MergeActionInsert,
            InsertColumns: $8,
            InsertValues: $12,
        }
    }
|   WHEN HIGH_NOT matched_keyword merge_search_condition_opt THEN INSERT '(' merge_insert_column_list ')' VALUES '(' expression_list ')'
    {
        $$ = &tree.MergeClause{
            Matched: false,
            Condition: $4,
            Action: tree.MergeActionInsert,
            InsertColumns: $8,
            InsertValues: $12,
        }
    }
|   WHEN NOT matched_keyword merge_search_condition_opt THEN INSERT VALUES '(' expression_list ')'
    {
        $$ = &tree.MergeClause{
            Matched: false,
            Condition: $4,
            Action: tree.MergeActionInsert,
            InsertValues: $9,
        }
    }
|   WHEN HIGH_NOT matched_keyword merge_search_condition_opt THEN INSERT VALUES '(' expression_list ')'
    {
        $$ = &tree.MergeClause{
            Matched: false,
            Condition: $4,
            Action: tree.MergeActionInsert,
            InsertValues: $9,
        }
    }

matched_keyword:
    ident
    {
        if !strings.EqualFold($1.Origin(), "matched") {
            yylex.Error("expected MATCHED")
            goto ret1
        }
        $$ = $1.Origin()
    }

merge_search_condition_opt:
    {
        $$ = nil
    }
|   AND expression
    {
        $$ = $2
    }

accounts_list:
    account_name
    {
        $$ = tree.IdentifierList{tree.Identifier($1)}
    }
|   accounts_list ',' account_name
    {
        $$ = append($1, tree.Identifier($3))
    }

insert_data:
    VALUES insert_values
    {
        $$ = $2
    }
|   select_stmt
    {
        $$ = &tree.Insert{
            Rows: $1,
        }
    }
|   '(' insert_column_list ')' VALUES insert_values
    {
        ins := $5
        ins.Columns = $2.Identifiers
        ins.ColumnNames = $2.Names
        $$ = ins
    }
|   '(' ')' VALUES insert_values
    {
        $$ = $4
    }
|   '(' insert_column_list ')' select_stmt
    {
        $$ = &tree.Insert{
            Columns: $2.Identifiers,
            ColumnNames: $2.Names,
            Rows: $4,
        }
    }
|   SET set_value_list insert_row_alias_opt
    {
        if $2 == nil {
            yylex.Error("the set list of insert can not be empty")
            goto ret1
        }
		var identList tree.IdentifierList
		var columnNames []*tree.UnresolvedName
        var valueList tree.Exprs
        for _, a := range $2 {
			identList = append(identList, a.Column)
			columnNames = append(columnNames, a.ColumnName)
            valueList = append(valueList, a.Expr)
        }
        vc := tree.NewValuesClause([]tree.Exprs{valueList})
        $$ = &tree.Insert{
			Columns: identList,
			ColumnNames: columnNames,
            Rows: tree.NewSelect(vc, nil, nil),
            RowAlias: $3,
        }
    }

insert_values:
    values_list insert_row_alias_opt
    {
        $$ = &tree.Insert{
            Rows: tree.NewSelect(tree.NewValuesClause($1), nil, nil),
            RowAlias: $2,
        }
    }
|   values_list_with_row insert_row_alias_opt
    {
        if $2 != nil {
            yylex.Error("VALUES ROW(...) does not support an INSERT row alias")
            goto ret1
        }
        $$ = &tree.Insert{
            Rows: tree.NewSelect(tree.NewValuesClause($1), nil, nil),
        }
    }

insert_row_alias_opt:
    %prec RETURNING
    {
        $$ = nil
    }
|   AS ident insert_row_alias_column_list_opt
    {
        $$ = &tree.AliasClause{
            Alias: tree.Identifier($2.Origin()),
            Cols:  $3,
        }
    }

insert_row_alias_column_list_opt:
    {
        $$ = nil
    }
|   '(' insert_row_alias_column_list ')'
    {
        $$ = $2
    }

insert_row_alias_column_list:
    ident
    {
        $$ = tree.IdentifierList{tree.Identifier($1.Origin())}
    }
|   insert_row_alias_column_list ',' ident
    {
        $$ = append($1, tree.Identifier($3.Origin()))
    }

on_duplicate_key_update_opt:
    {
		$$ = []*tree.UpdateExpr{}
    }
|   on_duplicate_key_update
    {
	      $$ = $1
    }

on_duplicate_key_update:
    ON DUPLICATE KEY UPDATE update_list
    {
        $$ = $5
    }
|   ON DUPLICATE KEY IGNORE
    {
	      $$ = []*tree.UpdateExpr{nil}
    }

set_value_list:
    %prec RETURNING
    {
        $$ = nil
    }
|    set_value
    {
        $$ = []*tree.Assignment{$1}
    }
|    set_value_list ',' set_value
    {
        $$ = append($1, $3)
    }

set_value:
    insert_target_column '=' expr_or_default
    {
        $$ = &tree.Assignment{
            Column: tree.Identifier($1.ColName()),
            ColumnName: $1,
            Expr: $3,
        }
    }

insert_column_list:
    insert_target_column
    {
        $$ = tree.InsertColumns{
            Identifiers: tree.IdentifierList{tree.Identifier($1.ColName())},
            Names: []*tree.UnresolvedName{$1},
        }
    }
|   insert_column_list ',' insert_target_column
    {
		$$ = $1
        $$.Identifiers = append($1.Identifiers, tree.Identifier($3.ColName()))
        $$.Names = append($1.Names, $3)
    }

insert_target_column:
    ident
    {
        $$ = tree.NewUnresolvedName(yylex.(*Lexer).GetDbOrTblNameCStr($1.Origin()))
    }
|   END {
        yylex.(*Lexer).markDigestToken($<pos>1, ID)
        $$ = tree.NewUnresolvedName(yylex.(*Lexer).GetDbOrTblNameCStr($1))
    }
|   ident '.' ident
    {
        tblName := yylex.(*Lexer).GetDbOrTblNameCStr($1.Origin())
        $$ = tree.NewUnresolvedName(tblName, $3)
    }
|   ident '.' ident '.' ident
    {
        dbName := yylex.(*Lexer).GetDbOrTblNameCStr($1.Origin())
        tblName := yylex.(*Lexer).GetDbOrTblNameCStr($3.Origin())
        $$ = tree.NewUnresolvedName(dbName, tblName, $5)
    }

merge_insert_column_list:
    ident_or_end
    {
        $$ = tree.IdentifierList{tree.Identifier($1.Compare())}
    }
|   ident_or_end '.' ident_or_end
    {
        $$ = tree.IdentifierList{tree.Identifier($3.Compare())}
    }
|   merge_insert_column_list ',' ident_or_end
    {
        $$ = append($1, tree.Identifier($3.Compare()))
    }
|   merge_insert_column_list ',' ident_or_end '.' ident_or_end
    {
        $$ = append($1, tree.Identifier($5.Compare()))
    }

replace_values_list:
    values_list
|   values_list_with_row

values_list:
    row_value
    {
        $$ = []tree.Exprs{$1}
    }
|   values_list ',' row_value
    {
        $$ = append($1, $3)
    }

// Once an explicit ROW has been seen, keep that fact in the grammar and
// keep both forms on the legacy []tree.Exprs representation.
values_list_with_row:
    explicit_row_value
    {
        $$ = []tree.Exprs{$1}
    }
|   values_list ',' explicit_row_value
    {
        $$ = append($1, $3)
    }
|   values_list_with_row ',' explicit_row_value
    {
        $$ = append($1, $3)
    }
|   values_list_with_row ',' row_value
    {
        $$ = append($1, $3)
    }

row_value:
    '(' data_opt ')' {
        yylex.(*Lexer).markDigestList($<pos>1, $<pos>3, $2, digestRow)
        $$ = $2
    }

explicit_row_value:
    ROW row_value
    {
        $$ = $2
    }

data_opt:
    {
        $$ = nil
    }
|   data_values

data_values:
    expr_or_default
    {
        $$ = tree.Exprs{$1}
    }
|   data_values ',' expr_or_default
    {
        $$ = append($1, $3)
    }

expr_or_default:
    expression
|   DEFAULT
    {
        $$ = &tree.DefaultVal{}
    }

partition_clause_opt:
    {
        $$ = nil
    }
|   PARTITION '(' partition_id_list ')'
    {
        $$ = $3
    }

insert_partition_clause_opt:
    {
        $$ = nil
    }
|   PARTITION '(' partition_id_list ')'
    {
        $$ = &tree.InsertPartitionClause{Names: $3}
    }
|   PARTITION '(' insert_partition_value_list ')'
    {
        $$ = &tree.InsertPartitionClause{Values: $3}
    }

insert_partition_value_list:
    ident '=' expression
    {
        $$ = tree.PartitionValues{{Name: tree.Identifier($1.Compare()), Expr: $3}}
    }
|   insert_partition_value_list ',' ident '=' expression
    {
        $$ = append($1, tree.PartitionValue{Name: tree.Identifier($3.Compare()), Expr: $5})
    }

partition_id_list:
    ident
    {
        $$ = tree.IdentifierList{tree.Identifier($1.Compare())}
    }
|   partition_id_list ',' ident
    {
        $$ = append($1 , tree.Identifier($3.Compare()))
    }

into_table_name:
    INTO table_name
    {
        $$ = $2
    }
|   table_name
    {
        $$ = $1
    }

select_into_param_opt:
    %prec EMPTY
    {
        $$ = &tree.SelectInto{}
    }
|   INTO OUTFILE STRING export_format_opt export_splitsize_opt export_fields export_lines_opt header_opt max_file_size_opt force_quote_opt
    {
        $$ = &tree.SelectInto{Export: &tree.ExportParam{
            Outfile:      true,
            FilePath:     $3,
            ExportFormat: $4,
            SplitSize:    $5,
            Fields:       $6,
            Lines:        $7,
            Header:       $8,
            MaxFileSize:  uint64($9)*1024,
            ForceQuote:   $10,
        }}
    }
|   INTO user_variable_list
    {
        $$ = &tree.SelectInto{UserVars: $2}
    }

export_format_opt:
    {
        $$ = ""
    }
|   FORMAT STRING
    {
        str := strings.ToLower($2)
        if str != "csv" && str != "jsonline" && str != "parquet" {
            yylex.Error("invalid format, must be csv, jsonline or parquet")
            goto ret1
        }
        $$ = str
    }

export_splitsize_opt:
    {
        $$ = uint64(0)
    }
|   SPLITSIZE STRING
    {
        size, err := util.ParseDataSize($2)
        if err != nil {
            yylex.Error("invalid splitsize format: " + err.Error())
            goto ret1
        }
        $$ = size
    }

export_fields:
    {
        // Defaults match the historical SELECT INTO OUTFILE framing:
        // comma-separated, double-quoted. ESCAPED BY stays unset here so the
        // writer keeps its built-in backslash default (tree.Fields.EscapedBy
        // == nil means "not specified").
        $$ = &tree.Fields{
            Terminated: &tree.Terminated{
                Value: ",",
            },
            EnclosedBy:  &tree.EnclosedBy{
                Value: '"',
            },
        }
    }
|   FIELDS field_item_list
    {
        // Match LOAD DATA's last-wins handling of repeated FIELDS options.
        res := &tree.Fields{
            Terminated: &tree.Terminated{Value: ","},
        }
        for _, f := range $2 {
            if f.Terminated != nil {
                res.Terminated = f.Terminated
            }
            if f.Optionally {
                res.Optionally = f.Optionally
            }
            if f.EnclosedBy != nil {
                res.EnclosedBy = f.EnclosedBy
            }
            if f.EscapedBy != nil {
                res.EscapedBy = f.EscapedBy
            }
        }
        // Preserve the historical OUTFILE default. When the caller sets
        // ESCAPED BY to the default enclosure byte, leave an omitted
        // enclosure distinguishable from an explicitly shared pair.
        if res.EnclosedBy == nil &&
            (res.EscapedBy == nil || res.EscapedBy.Value != tree.DefaultFieldsEnclosedBy[0]) {
            res.EnclosedBy = &tree.EnclosedBy{Value: tree.DefaultFieldsEnclosedBy[0]}
        }
        $$ = res
    }

export_lines_opt:
    {
        $$ = &tree.Lines{
            TerminatedBy: &tree.Terminated{
                Value: "\n",
            },
        }
    }
|   LINES starting lines_terminated_opt
    {
        $$ = &tree.Lines{
            StartingBy: $2,
            TerminatedBy: &tree.Terminated{
                Value: $3,
            },
        }
    }
|   LINES lines_terminated starting_opt
    {
        $$ = &tree.Lines{
            StartingBy: $3,
            TerminatedBy: &tree.Terminated{
                Value: $2,
            },
        }
    }

header_opt:
    {
        $$ = true
    }
|   HEADER STRING
    {
        str := strings.ToLower($2)
        if str == "true" {
            $$ = true
        } else if str == "false" {
            $$ = false
        } else {
            yylex.Error("error header flag")
            goto ret1
        }
    }

max_file_size_opt:
    {
        $$ = 0
    }
|   MAX_FILE_SIZE INTEGRAL
    {
        value, ok := signedIntegral(yylex, $2)
        if !ok { goto ret1 }
        $$ = value
    }

force_quote_opt:
    {
        $$ = []string{}
    }
|   FORCE_QUOTE '(' force_quote_list ')'
    {
        $$ = $3
    }

force_quote_list:
    ident
    {
        $$ = make([]string, 0, 4)
        $$ = append($$, $1.Compare())
    }
|   force_quote_list ',' ident
    {
        $$ = append($1, $3.Compare())
    }

// MySQL permits TABLE as a top-level query statement. Keep it separate from
// simple_select so TABLE query terms can be composed with UNION without
// introducing reduce/reduce conflicts.
table_stmt:
    table_query_expr order_by_opt query_limit_opt {
        yylex.(*Lexer).markDigestOrderBy($2)
        intoVars, deprecatedInto, intoErr := tree.SelectIntoVariablesForTopLevel($1)
        if intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
        $$ = &tree.Select{Select: $1, OrderBy: $2, Limit: $3, Ep: tree.SelectIntoExportOr($1, nil), IntoVars: intoVars, DeprecatedInto: deprecatedInto}
        if intoErr := tree.ValidateSelectIntoPlacement($$); intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
    }

select_stmt:
    select_no_parens
|   table_stmt
    {
        $$ = $1
    }
|   select_with_parens
    {
        intoVars, deprecatedInto, intoErr := tree.SelectIntoVariablesForTopLevel($1)
        if intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
        $$ = &tree.Select{Select: $1, IntoVars: intoVars, DeprecatedInto: deprecatedInto}
        if intoErr := tree.ValidateSelectIntoPlacement($$); intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
    }

// CTAS and CREATE VIEW accept VALUES as a query expression without requiring
// an extra pair of parentheses. Keep this entry point scoped to statements
// that accept a SELECT source; top-level VALUES continues to use
// ValuesStatement, and parenthesized query expressions keep their existing
// AST shape.
ctas_select_stmt:
    select_stmt
    {
        $$ = $1
    }
|   VALUES row_constructor_list order_by_opt query_limit_opt {
        yylex.(*Lexer).markDigestOrderBy($3)
        $$ = tree.NewSelect(&tree.ValuesClause{Rows: $2, RowWord: true}, $3, $4)
    }

select_no_parens:
    simple_select time_window_opt order_by_opt query_limit_opt rank_opt select_into_param_opt select_lock_opt {
        yylex.(*Lexer).markDigestOrderBy($3)
        intoVars, deprecatedInto, intoErr := tree.SelectIntoVariablesForTopLevel($1)
        if intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
        if tree.SelectIntoActionConflict($1, $6) {
            yylex.Error(tree.MisplacedIntoClauseMessage)
            return 1
        }
        $$ = &tree.Select{Select: $1, TimeWindow: $2, OrderBy: $3, Limit: $4, RankOption: $5, Ep: tree.SelectIntoExportOr($1, $6.Export), IntoVars: append(intoVars, $6.UserVars...), DeprecatedInto: deprecatedInto, SelectLockInfo: $7}
        if intoErr := tree.ValidateSelectIntoPlacement($$); intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
    }
|   select_with_parens time_window_opt order_by_clause select_into_param_opt {
        yylex.(*Lexer).markDigestOrderBy($3)
        intoVars, deprecatedInto, intoErr := tree.SelectIntoVariablesForTopLevel($1)
        if intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
        if tree.SelectIntoActionConflict($1, $4) {
            yylex.Error(tree.MisplacedIntoClauseMessage)
            return 1
        }
        $$ = &tree.Select{Select: $1, TimeWindow: $2, OrderBy: $3, Ep: tree.SelectIntoExportOr($1, $4.Export), IntoVars: append(intoVars, $4.UserVars...), DeprecatedInto: deprecatedInto}
        if intoErr := tree.ValidateSelectIntoPlacement($$); intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
    }
|   select_with_parens time_window_opt order_by_opt limit_clause rank_opt select_into_param_opt {
        yylex.(*Lexer).markDigestOrderBy($3)
        intoVars, deprecatedInto, intoErr := tree.SelectIntoVariablesForTopLevel($1)
        if intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
        if tree.SelectIntoActionConflict($1, $6) {
            yylex.Error(tree.MisplacedIntoClauseMessage)
            return 1
        }
        $$ = &tree.Select{Select: $1, TimeWindow: $2, OrderBy: $3, Limit: $4, RankOption: $5, Ep: tree.SelectIntoExportOr($1, $6.Export), IntoVars: append(intoVars, $6.UserVars...), DeprecatedInto: deprecatedInto}
        if intoErr := tree.ValidateSelectIntoPlacement($$); intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
    }
|   select_with_parens offset_clause rank_opt select_into_param_opt
    {
        intoVars, deprecatedInto, intoErr := tree.SelectIntoVariablesForTopLevel($1)
        if intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
        if tree.SelectIntoActionConflict($1, $4) {
            yylex.Error(tree.MisplacedIntoClauseMessage)
            return 1
        }
        $$ = &tree.Select{Select: $1, Limit: $2, RankOption: $3, Ep: tree.SelectIntoExportOr($1, $4.Export), IntoVars: append(intoVars, $4.UserVars...), DeprecatedInto: deprecatedInto}
        if intoErr := tree.ValidateSelectIntoPlacement($$); intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
    }
|   select_with_parens time_window offset_clause rank_opt select_into_param_opt
    {
        intoVars, deprecatedInto, intoErr := tree.SelectIntoVariablesForTopLevel($1)
        if intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
        if tree.SelectIntoActionConflict($1, $5) {
            yylex.Error(tree.MisplacedIntoClauseMessage)
            return 1
        }
        $$ = &tree.Select{Select: $1, TimeWindow: $2, Limit: $3, RankOption: $4, Ep: tree.SelectIntoExportOr($1, $5.Export), IntoVars: append(intoVars, $5.UserVars...), DeprecatedInto: deprecatedInto}
        if intoErr := tree.ValidateSelectIntoPlacement($$); intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
    }
|   select_with_parens time_window_opt order_by_clause offset_clause rank_opt select_into_param_opt {
        yylex.(*Lexer).markDigestOrderBy($3)
        intoVars, deprecatedInto, intoErr := tree.SelectIntoVariablesForTopLevel($1)
        if intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
        if tree.SelectIntoActionConflict($1, $6) {
            yylex.Error(tree.MisplacedIntoClauseMessage)
            return 1
        }
        $$ = &tree.Select{Select: $1, TimeWindow: $2, OrderBy: $3, Limit: $4, RankOption: $5, Ep: tree.SelectIntoExportOr($1, $6.Export), IntoVars: append(intoVars, $6.UserVars...), DeprecatedInto: deprecatedInto}
        if intoErr := tree.ValidateSelectIntoPlacement($$); intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
    }
|   with_clause simple_select time_window_opt order_by_opt query_limit_opt rank_opt select_into_param_opt select_lock_opt {
        yylex.(*Lexer).markDigestOrderBy($4)
        intoVars, deprecatedInto, intoErr := tree.SelectIntoVariablesForTopLevel($2)
        if intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
        if tree.SelectIntoActionConflict($2, $7) {
            yylex.Error(tree.MisplacedIntoClauseMessage)
            return 1
        }
        $$ = &tree.Select{Select: $2, TimeWindow: $3, OrderBy: $4, Limit: $5, RankOption: $6, Ep: tree.SelectIntoExportOr($2, $7.Export), IntoVars: append(intoVars, $7.UserVars...), DeprecatedInto: deprecatedInto, SelectLockInfo:$8, With: $1}
        if intoErr := tree.ValidateSelectIntoPlacement($$); intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
    }
|   with_clause select_with_parens order_by_clause select_into_param_opt {
        yylex.(*Lexer).markDigestOrderBy($3)
        intoVars, deprecatedInto, intoErr := tree.SelectIntoVariablesForTopLevel($2)
        if intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
        if tree.SelectIntoActionConflict($2, $4) {
            yylex.Error(tree.MisplacedIntoClauseMessage)
            return 1
        }
        $$ = &tree.Select{Select: $2, OrderBy: $3, Ep: tree.SelectIntoExportOr($2, $4.Export), IntoVars: append(intoVars, $4.UserVars...), DeprecatedInto: deprecatedInto, With: $1}
        if intoErr := tree.ValidateSelectIntoPlacement($$); intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
    }
|   with_clause select_with_parens order_by_opt limit_clause rank_opt select_into_param_opt {
        yylex.(*Lexer).markDigestOrderBy($3)
        intoVars, deprecatedInto, intoErr := tree.SelectIntoVariablesForTopLevel($2)
        if intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
        if tree.SelectIntoActionConflict($2, $6) {
            yylex.Error(tree.MisplacedIntoClauseMessage)
            return 1
        }
        $$ = &tree.Select{Select: $2, OrderBy: $3, Limit: $4, RankOption: $5, Ep: tree.SelectIntoExportOr($2, $6.Export), IntoVars: append(intoVars, $6.UserVars...), DeprecatedInto: deprecatedInto, With: $1}
        if intoErr := tree.ValidateSelectIntoPlacement($$); intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
    }
|   with_clause select_with_parens offset_clause rank_opt select_into_param_opt
    {
        intoVars, deprecatedInto, intoErr := tree.SelectIntoVariablesForTopLevel($2)
        if intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
        if tree.SelectIntoActionConflict($2, $5) {
            yylex.Error(tree.MisplacedIntoClauseMessage)
            return 1
        }
        $$ = &tree.Select{Select: $2, Limit: $3, RankOption: $4, Ep: tree.SelectIntoExportOr($2, $5.Export), IntoVars: append(intoVars, $5.UserVars...), DeprecatedInto: deprecatedInto, With: $1}
        if intoErr := tree.ValidateSelectIntoPlacement($$); intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
    }
|   with_clause select_with_parens order_by_clause offset_clause rank_opt select_into_param_opt {
        yylex.(*Lexer).markDigestOrderBy($3)
        intoVars, deprecatedInto, intoErr := tree.SelectIntoVariablesForTopLevel($2)
        if intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
        if tree.SelectIntoActionConflict($2, $6) {
            yylex.Error(tree.MisplacedIntoClauseMessage)
            return 1
        }
        $$ = &tree.Select{Select: $2, OrderBy: $3, Limit: $4, RankOption: $5, Ep: tree.SelectIntoExportOr($2, $6.Export), IntoVars: append(intoVars, $6.UserVars...), DeprecatedInto: deprecatedInto, With: $1}
        if intoErr := tree.ValidateSelectIntoPlacement($$); intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
    }
|   with_clause select_with_parens
    {
        intoVars, deprecatedInto, intoErr := tree.SelectIntoVariablesForTopLevel($2)
        if intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
        $$ = &tree.Select{Select: $2, Ep: tree.SelectIntoExportOr($2, nil), IntoVars: intoVars, DeprecatedInto: deprecatedInto, With: $1}
        if intoErr := tree.ValidateSelectIntoPlacement($$); intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
    }

time_window_opt:
	{
		$$ = nil
	}
|	time_window
	{
		$$ = $1
	}

time_window:
	interval sliding_opt gapfill_opt fill_opt
	{
		$$ = &tree.TimeWindow{
			Interval: $1,
			Sliding: $2,
			GapFill: $3,
			Fill: $4,
		}
	}

interval:
	INTERVAL '(' column_decl_name ',' INTEGRAL ',' time_unit ')'
	{
		str := fmt.Sprintf("%v", $5)
		v, errStr := util.GetInt64($5)
        if errStr != "" {
           yylex.Error(errStr)
           goto ret1
        }
		$$ = &tree.Interval{
			Col: $3,
			Val: tree.NewNumVal(v, str, false, tree.P_int64),
			Unit: $7,
		}
	}

sliding_opt:
	{
		$$ = nil
	}
|	SLIDING '(' INTEGRAL ',' time_unit ')'
	{
		str := fmt.Sprintf("%v", $3)
        v, errStr := util.GetInt64($3)
        if errStr != "" {
            yylex.Error(errStr)
            goto ret1
        }
		$$ = &tree.Sliding{
        	Val: tree.NewNumVal(v, str, false, tree.P_int64),
        	Unit: $5,
        }
	}

gapfill_opt:
	{
		$$ = false
	}
|	GAPFILL '(' PARTITION ')'
	{
		$$ = true
	}

fill_opt:
	{
		$$ = nil
	}
|	FILL '(' fill_mode ')'
	{
		$$ = &tree.Fill{
        	Mode: $3,
        }
	}
|	FILL '(' VALUE ','  expression ')'
	{
		$$ = &tree.Fill{
			Mode: tree.FillValue,
			Val: $5,
		}
	}

fill_mode:
	PREV
	{
		$$ = tree.FillPrev
	}
|	NEXT
	{
		$$ = tree.FillNext
	}
|	NONE
	{
		$$ = tree.FillNone
	}
|	NULL
	{
		$$ = tree.FillNull
	}
|	LINEAR
	{
		$$ = tree.FillLinear
	}

with_clause:
    WITH cte_list
    {
        $$ = &tree.With{
            IsRecursive: false,
            CTEs: $2,
        }
    }
|    WITH RECURSIVE cte_list
    {
        $$ = &tree.With{
            IsRecursive: true,
            CTEs: $3,
        }
    }

cte_list:
    common_table_expr
    {
        $$ = []*tree.CTE{$1}
    }
|    cte_list ',' common_table_expr
    {
        $$ = append($1, $3)
    }

common_table_expr:
    ident column_list_opt AS '(' stmt ')'
    {
        // stmt has an EMPTY alternative used for bare trailing semicolons.
        // Inside a CTE body that produces a nil Stmt and panics in Format
        // (CTAS / PREPARE). Reject like MySQL. See #30146.
        if $5 == nil {
            yylex.Error("empty common table expression body")
            goto ret1
        }
        $$ = &tree.CTE{
            Name: &tree.AliasClause{Alias: tree.Identifier($1.Compare()), Cols: $2},
            Stmt: $5,
        }
    }

column_list_opt:
    {
        $$ = nil
    }
|    '(' column_list ')'
    {
        $$ = $2
    }

limit_opt:
    {
        $$ = nil
    }
|   limit_clause
    {
        $$ = $1
    }

query_limit_opt:
    {
        $$ = nil
    }
|   limit_clause
    {
        $$ = $1
    }
|   offset_clause
    {
        $$ = $1
    }

limit_clause:
    LIMIT expression
    {
        $$ = &tree.Limit{Count: $2}
    }
|   LIMIT expression ',' expression
    {
        $$ = &tree.Limit{Offset: $2, Count: $4}
    }
|   LIMIT expression OFFSET expression
    {
        $$ = &tree.Limit{Offset: $4, Count: $2}
    }

offset_clause:
    OFFSET expression
    {
        $$ = &tree.Limit{Offset: $2}
    }

rank_opt:
    {
        $$ = nil
    }
|   BY RANK WITH OPTION expression_list
    {
        // Parse option strings to extract key=value pairs into a map
        optionMap := make(map[string]string)
        
        for _, expr := range $5 {
            var str string
            // Handle both NumVal (P_char) and StrVal
            if numVal, ok := expr.(*tree.NumVal); ok && numVal.ValType == tree.P_char {
                str = numVal.String()
            } else if strVal, ok := expr.(*tree.StrVal); ok {
                str = strVal.String()
            } else {
                yylex.Error("rank options must be string literals containing key=value")
                return 1
            }
            
            // Remove quotes if present
            if len(str) >= 2 && ((str[0] == '\'' && str[len(str)-1] == '\'') || (str[0] == '"' && str[len(str)-1] == '"')) {
                str = str[1 : len(str)-1]
            }
            
            // Parse key=value pairs
            parts := strings.Split(str, "=")
            if len(parts) != 2 || strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" {
                yylex.Error("rank options must contain a nonempty key=value pair")
                return 1
            }
            key := strings.TrimSpace(strings.ToLower(parts[0]))
            value := strings.TrimSpace(parts[1])
            optionMap[key] = value
        }
        
        $$ = &tree.RankOption{
            Option: optionMap,
        }
    }

order_by_opt:
    {
        $$ = nil
    }
|   order_by_clause
    {
        $$ = $1
    }

within_group_opt:
    {
        $$ = nil
    }
|   WITHIN GROUP '(' order_by_clause ')'
    {
        $$ = $4
    }

order_by_clause:
    ORDER BY order_list
    {
        $$ = $3
    }

order_list:
    order
    {
        $$ = tree.OrderBy{$1}
    }
|   order_list ',' order
    {
        $$ = append($1, $3)
    }

order:
    expression asc_desc_opt nulls_first_last_opt
    {
        $$ = &tree.Order{Expr: $1, Direction: $2, NullsPosition: $3}
    }

asc_desc_opt:
    {
        $$ = tree.DefaultDirection
    }
|   ASC
    {
        $$ = tree.Ascending
    }
|   DESC
    {
        $$ = tree.Descending
    }

nulls_first_last_opt:
    {
        $$ = tree.DefaultNullsPosition
    }
|   NULLS FIRST
    {
        yylex.Error("NULLS FIRST is not supported in MySQL syntax"); return 1
    }
|   NULLS LAST
    {
        yylex.Error("NULLS LAST is not supported in MySQL syntax"); return 1
    }

select_lock_opt:
    {
        $$ = nil
    }
|   FOR UPDATE
    {
        $$ = &tree.SelectLockInfo{
            LockType:tree.SelectLockForUpdate,
        }
        if strings.EqualFold($2, "update nowait") {
            $$.LockType = tree.SelectLockForUpdateNoWait
        }
    }
|   FOR SHARE
    {
        $$ = &tree.SelectLockInfo{
            LockType:tree.SelectLockForShare,
        }
        if strings.EqualFold($2, "share nowait") {
            $$.LockType = tree.SelectLockForShareNoWait
        } else if strings.EqualFold($2, "share skip locked") {
            $$.LockType = tree.SelectLockForShareSkipLocked
        }
    }
|   LOCK IN SHARE MODE
    {
        $$ = &tree.SelectLockInfo{
            LockType:tree.SelectLockForShare,
        }
    }

select_with_parens:
    '(' select_no_parens ')'
    {
        $$ = &tree.ParenSelect{Select: $2}
    }
|   '(' select_with_parens ')'
    {
        $$ = &tree.ParenSelect{Select: &tree.Select{Select: $2}}
    }
|   values_query_subquery
    {
        $$ = $1
    }
|   table_query_subquery
    {
        $$ = $1
    }
simple_select:
    simple_select_clause
    {
        $$ = $1
    }
|   simple_select union_op simple_select_clause
    {
        $$ = &tree.UnionClause{
            Type: $2.Type,
            Left: $1,
            Right: $3,
            All: $2.All,
            Distinct: $2.Distinct,
        }
    }
|   select_with_parens union_op simple_select_clause
    {
        $$ = &tree.UnionClause{
            Type: $2.Type,
            Left: $1,
            Right: $3,
            All: $2.All,
            Distinct: $2.Distinct,
        }
    }
|   simple_select union_op select_with_parens
    {
        $$ = &tree.UnionClause{
            Type: $2.Type,
            Left: $1,
            Right: $3,
            All: $2.All,
            Distinct: $2.Distinct,
        }
    }
|   select_with_parens union_op select_with_parens
    {
        $$ = &tree.UnionClause{
            Type: $2.Type,
            Left: $1,
            Right: $3,
            All: $2.All,
            Distinct: $2.Distinct,
        }
    }
|   simple_select union_op table_query_primary
    {
        $$ = &tree.UnionClause{Type: $2.Type, Left: $1, Right: $3, All: $2.All, Distinct: $2.Distinct}
    }
|   select_with_parens union_op table_query_primary
    {
        $$ = &tree.UnionClause{Type: $2.Type, Left: $1, Right: $3, All: $2.All, Distinct: $2.Distinct}
    }
|   simple_select union_op values_query_primary
    {
        $$ = &tree.UnionClause{Type: $2.Type, Left: $1, Right: $3, All: $2.All, Distinct: $2.Distinct}
    }
|   select_with_parens union_op values_query_primary
    {
        $$ = &tree.UnionClause{Type: $2.Type, Left: $1, Right: $3, All: $2.All, Distinct: $2.Distinct}
    }
// TABLE is a query term in MySQL. Keep it separate from the ordinary
// simple-select path, and preserve top-level VALUES as the existing
// ValuesStatement AST.
table_query_subquery:
    '(' table_query_expr order_by_opt query_limit_opt ')' {
        yylex.(*Lexer).markDigestOrderBy($3)
        $$ = &tree.ParenSelect{Select: tree.NewSelect($2, $3, $4)}
    }

table_query_expr:
    table_query_primary
    {
        $$ = $1
    }
|   table_query_expr union_op table_query_term
    {
        $$ = &tree.UnionClause{Type: $2.Type, Left: $1, Right: $3, All: $2.All, Distinct: $2.Distinct}
    }

table_query_primary:
    TABLE table_name
    {
        $$ = makeSelectStarFromTable($2)
    }
table_query_term:
    simple_select_clause
    {
        $$ = $1
    }
|   table_query_primary
    {
        $$ = $1
    }
|   select_with_parens
    {
        $$ = $1
    }
|   VALUES row_constructor_list
    {
        $$ = &tree.ValuesClause{Rows: $2, RowWord: true}
    }

values_query_subquery:
    '(' values_query_expr order_by_opt query_limit_opt ')' {
        yylex.(*Lexer).markDigestOrderBy($3)
        $$ = &tree.ParenSelect{Select: tree.NewSelect($2, $3, $4)}
    }

values_query_expr:
    values_query_primary
    {
        $$ = $1
    }
|   values_query_expr union_op values_query_term
    {
        $$ = &tree.UnionClause{Type: $2.Type, Left: $1, Right: $3, All: $2.All, Distinct: $2.Distinct}
    }

values_query_primary:
    VALUES row_constructor_list
    {
        $$ = &tree.ValuesClause{Rows: $2, RowWord: true}
    }

values_query_term:
    simple_select_clause
    {
        $$ = $1
    }
|   values_query_primary
    {
        $$ = $1
    }
|   table_query_primary
    {
        $$ = $1
    }
|   select_with_parens
    {
        $$ = $1
    }

union_op:
    UNION
    {
        $$ = &tree.UnionTypeRecord{
            Type: tree.UNION,
            All: false,
            Distinct: false,
        }
    }
|   UNION ALL
    {
        $$ = &tree.UnionTypeRecord{
            Type: tree.UNION,
            All: true,
            Distinct: false,
        }
    }
|   UNION DISTINCT
    {
        $$ = &tree.UnionTypeRecord{
            Type: tree.UNION,
            All: false,
            Distinct: true,
        }
    }
|
    EXCEPT
    {
        $$ = &tree.UnionTypeRecord{
            Type: tree.EXCEPT,
            All: false,
            Distinct: false,
        }
    }
|   EXCEPT ALL
    {
        $$ = &tree.UnionTypeRecord{
            Type: tree.EXCEPT,
            All: true,
            Distinct: false,
        }
    }
|   EXCEPT DISTINCT
    {
        $$ = &tree.UnionTypeRecord{
            Type: tree.EXCEPT,
            All: false,
            Distinct: true,
        }
    }
|    INTERSECT
    {
        $$ = &tree.UnionTypeRecord{
            Type: tree.INTERSECT,
            All: false,
            Distinct: false,
        }
    }
|   INTERSECT ALL
    {
        $$ = &tree.UnionTypeRecord{
            Type: tree.INTERSECT,
            All: true,
            Distinct: false,
        }
    }
|   INTERSECT DISTINCT
    {
        $$ = &tree.UnionTypeRecord{
            Type: tree.INTERSECT,
            All: false,
            Distinct: true,
        }
    }
|    MINUS
    {
        $$ = &tree.UnionTypeRecord{
            Type: tree.UT_MINUS,
            All: false,
            Distinct: false,
        }
    }
|   MINUS ALL
    {
        $$ = &tree.UnionTypeRecord{
            Type: tree.UT_MINUS,
            All: true,
            Distinct: false,
        }
    }
|    MINUS DISTINCT
    {
        $$ = &tree.UnionTypeRecord{
            Type: tree.UT_MINUS,
            All: false,
            Distinct: true,
        }
    }

simple_select_clause:
    SELECT select_options_opt select_expression_list select_into_param_opt from_opt where_expression_opt group_by_opt having_opt window_clause_opt {
        yylex.(*Lexer).markDigestSelect($<pos>1, $7)
        $$ = &tree.SelectClause{
            Distinct: tree.QuerySpecOptionDistinct & $2 != 0,
            Exprs: $3,
            IntoVars: $4.UserVars,
            IntoExport: $4.Export,
            From: $5,
            Where: $6,
            GroupBy: $7,
            Having: $8,
            Windows: $9,
            Option: $2,
        }
    }

select_options_opt:
    %prec EMPTY
    {
        $$ = tree.QuerySpecOptionNone
    }
|   select_option_list
    {
        $$ = $1
    }

select_option_list:
    select_option_opt
    {
        $$ = $1
    }
|   select_option_list select_option_opt
    {
        $$ = $1 | $2
    }

select_option_opt:
    SQL_SMALL_RESULT
    {
    	$$ = tree.QuerySpecOptionSqlSmallResult
    }
|   SQL_BIG_RESULT
    {
       $$ = tree.QuerySpecOptionSqlBigResult
    }
|   SQL_BUFFER_RESULT
	{
    	$$ = tree.QuerySpecOptionSqlBufferResult
    }
|   STRAIGHT_JOIN
    {
    	$$ = tree.QuerySpecOptionStraightJoin
    }
|   HIGH_PRIORITY
    {
    	$$ = tree.QuerySpecOptionHighPriority
    }
|   SQL_CALC_FOUND_ROWS
    {
    	$$ = tree.QuerySpecOptionSqlCalcFoundRows
    }
|   SQL_NO_CACHE
    {
    	$$ = tree.QuerySpecOptionSqlNoCache
    }
|   ALL
    {
        $$ = tree.QuerySpecOptionAll
    }
|   DISTINCT
    {
        $$ = tree.QuerySpecOptionDistinct
    }
|   DISTINCTROW
    {
        $$ = tree.QuerySpecOptionDistinctRow
    }

//distinct_opt:
//    {
//        $$ = false
//    }
//|   ALL
//    {
//        $$ = false
//    }
//|   distinct_keyword
//    {
//        $$ = true
//    }
//
//distinct_keyword:
//    DISTINCT
//|   DISTINCTROW

having_opt:
    {
        $$ = nil
    }
|   HAVING expression
    {
        $$ = &tree.Where{Type: tree.AstHaving, Expr: $2}
    }

group_by_opt:
    {
        $$ = nil
    }
|   GROUP BY expression_list rollup_opt
    {
        exprsList := []tree.Exprs{$3}
        $$ = &tree.GroupByClause{
            GroupByExprsList: exprsList,
            Apart:      false,
            Cube :      false,
            Rollup:     $4,
        }
    }
|   GROUP BY GROUPING SETS '(' grouping_sets ')'
    {
        $$ = &tree.GroupByClause{
            GroupByExprsList: $6,
            Apart:      false,
            Cube :      false,
            GroupingSets: true,
            Rollup:     false,
        }
    }
|   GROUP BY CUBE '('  expression_list ')'
    {
        $$ = &tree.GroupByClause{
            GroupByExprsList: []tree.Exprs{$5},
            Apart:      false,
            Cube :      true,
            Rollup:     false,
        }
    }
|   GROUP BY ROLLUP '(' expression_list ')'
    {
        $$ = &tree.GroupByClause{
            GroupByExprsList: []tree.Exprs{$5},
            Apart:      false,
            Cube :      false,
            Rollup:     true,
        }
    }

grouping_sets:
    '(' expression_list_opt ')'
    {
        $$ = []tree.Exprs{$2}
    }
|   grouping_sets ',' '(' expression_list_opt ')'
    {
        $$ = append($1, $4)
    }

rollup_opt:
    %prec LOWER_THAN_WITH
    {
        $$ = false
    }
|   WITH ROLLUP
    {
        $$ = true
    }

where_expression_opt:
    {
        $$ = nil
    }
|   WHERE expression
    {
        $$ = yylex.(*Lexer).whereClause($2, $<pos>1, yyrcvr.Lookahead() >= 0)
    }

select_expression_list:
    select_expression
    {
        $$ = tree.SelectExprs{$1}
    }
|   select_expression_list ',' select_expression
    {
        $$ = append($1, $3)
    }

select_expression:
    '*' %prec '*'
    {
        $$ = tree.SelectExpr{Expr: tree.StarExpr()}
    }
|   expression as_name_opt
    {
        $$ = tree.SelectExpr{Expr: $1, As: $2}
    }
|   ident '.' '*' %prec '*'
    {
        $$ = tree.SelectExpr{Expr: tree.NewUnresolvedNameWithStar($1)}
    }
|   ident '.' ident '.' '*' %prec '*'
    {
        $$ = tree.SelectExpr{Expr: tree.NewUnresolvedNameWithStar($1, $3)}
    }

from_opt:
    {
        prefix := tree.ObjectNamePrefix{ExplicitSchema: false}
        tn := tree.NewTableName(tree.Identifier(""), prefix, nil)
        $$ = &tree.From{
            Tables: tree.TableExprs{&tree.AliasedTableExpr{Expr: tn}},
        }
    }
|   from_clause
    {
        $$ = $1
    }

from_clause:
    FROM table_references
    {
        $$ = &tree.From{
            Tables: tree.TableExprs{$2},
        }
    }

table_references:
    escaped_table_reference
   	{
   		if t, ok := $1.(*tree.JoinTableExpr); ok {
   			$$ = t
   		} else if t, ok := $1.(*tree.ApplyTableExpr); ok {
   			$$ = t
        } else {
   			$$ = &tree.JoinTableExpr{Left: $1, Right: nil, JoinType: tree.JOIN_TYPE_CROSS}
   		}
    }
|   table_references ',' escaped_table_reference
    {
        $$ = &tree.JoinTableExpr{Left: $1, Right: $3, JoinType: tree.JOIN_TYPE_CROSS}
    }

escaped_table_reference:
    table_reference %prec LOWER_THAN_SET
|   '{' ID table_reference '}'
    {
        if !strings.EqualFold($2, "OJ") {
            yylex.Error("expected OJ in table reference escape")
            goto ret1
        }
        $$ = $3
    }

table_reference:
    table_factor
|   join_table
	{
		$$ = $1
	}
|   apply_table
    {
        $$ = $1
    }

join_table:
    table_reference inner_join table_factor join_condition_opt
    {
	if strings.Contains($2, ":") {
		ss := strings.SplitN($2, ":", 2)
        	$$ = &tree.JoinTableExpr{
            		Left: $1,
            		JoinType: ss[0],
            		Right: $3,
            		Cond: $4,
			Option: ss[1],
        	}
	} else {
        	$$ = &tree.JoinTableExpr{
            		Left: $1,
            		JoinType: $2,
            		Right: $3,
            		Cond: $4,
        	}
	}
    }
|   table_reference straight_join table_factor join_condition_opt
    {
        $$ = &tree.JoinTableExpr{
            Left: $1,
            JoinType: $2,
            Right: $3,
            Cond: $4,
        }
    }
|   table_reference outer_join outer_join_rhs outer_join_condition
    {
        $$ = tree.NewJoinTableExpr($2, $1, $3, $4)
    }
|   table_reference natural_join table_factor
    {
        $$ = &tree.JoinTableExpr{
            Left: $1,
            JoinType: $2,
            Right: $3,
        }
    }
|   table_reference dedup_join table_factor join_condition
    {
        $$ = &tree.JoinTableExpr{
            Left: $1,
            JoinType: $2,
            Right: $3,
            Cond: $4,
        }
    }
|   table_reference asof_join table_factor join_condition tolerance_opt
    {
		if !hasAsofLeftFactorAlias($1) {
			yylex.Error("native ASOF JOIN requires an aliased left table factor")
			goto ret1
		}
        $$ = &tree.JoinTableExpr{
            Left: $1,
            JoinType: $2,
            Right: $3,
            Cond: $4,
            Tolerance: $5,
        }
    }

apply_table:
    table_reference apply_type table_factor
    {
        $$ = &tree.ApplyTableExpr{
            Left: $1,
            ApplyType: $2,
            Right: $3,
        }
    }

apply_type:
    CROSS APPLY
    {
        $$ = tree.APPLY_TYPE_CROSS
    }
|   OUTER APPLY
    {
        $$ = tree.APPLY_TYPE_OUTER
    }

natural_join:
    NATURAL JOIN
    {
        $$ = tree.JOIN_TYPE_NATURAL
    }
|   NATURAL INNER JOIN
    {
        $$ = tree.JOIN_TYPE_NATURAL
    }
|   NATURAL outer_join
    {
        switch $2 {
        case tree.JOIN_TYPE_LEFT:
            $$ = tree.JOIN_TYPE_NATURAL_LEFT
        case tree.JOIN_TYPE_RIGHT:
            $$ = tree.JOIN_TYPE_NATURAL_RIGHT
        case tree.JOIN_TYPE_FULL:
            $$ = tree.JOIN_TYPE_NATURAL_FULL
        }
    }

outer_join:
    LEFT JOIN
    {
        $$ = tree.JOIN_TYPE_LEFT
    }
|   LEFT OUTER JOIN
    {
        $$ = tree.JOIN_TYPE_LEFT
    }
|   RIGHT JOIN
    {
        $$ = tree.JOIN_TYPE_RIGHT
    }
|   RIGHT OUTER JOIN
    {
        $$ = tree.JOIN_TYPE_RIGHT
    }
|   FULL JOIN
    {
        $$ = tree.JOIN_TYPE_FULL
    }
|   FULL OUTER JOIN
    {
        $$ = tree.JOIN_TYPE_FULL
    }

dedup_join:
    DEDUP JOIN
    {
        $$ = tree.JOIN_TYPE_DEDUP
    }

asof_join:
    ASOF JOIN
    {
        $$ = tree.JOIN_TYPE_ASOF
    }
|   ASOF LEFT JOIN
    {
        $$ = tree.JOIN_TYPE_ASOF_LEFT
    }
|   ASOF LEFT OUTER JOIN
    {
        $$ = tree.JOIN_TYPE_ASOF_LEFT
    }

tolerance_opt:
    {
        $$ = nil
    }
|   TOLERANCE interval_expr
    {
        $$ = $2
    }

values_stmt:
    VALUES row_constructor_list order_by_opt query_limit_opt {
        yylex.(*Lexer).markDigestOrderBy($3)
        stmt := &tree.ValuesStatement{
            Rows: $2,
            OrderBy: $3,
            Limit: $4,
        }
        if intoErr := tree.ValidateValuesIntoPlacement(stmt); intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
        $$ = stmt
    }

row_constructor_list:
    row_constructor
    {
        $$ = []tree.Exprs{$1}
    }
|   row_constructor_list ',' row_constructor
    {
        $$ = append($1, $3)
    }

row_constructor:
    ROW '(' data_values ')' {
        yylex.(*Lexer).markDigestList($<pos>2, $<pos>4, $3, digestRow)
        $$ = $3
    }

optype:
    STRING
    {
        $$ = $1
    }

optype_opt:
	  '(' optype ')'
    {
	$$ = $2
    }
|	'(' optype ',' STRING ',' STRING ')'
    {
	$$ = tree.CentroidxOption{OpType: $2, Params: $4, Config: $6}.String()
    }

straight_join:
    STRAIGHT_JOIN
    {
        $$ = tree.JOIN_TYPE_STRAIGHT
    }

inner_join:
    JOIN
    {
        $$ = tree.JOIN_TYPE_INNER
    }
|   INNER JOIN
    {
        $$ = tree.JOIN_TYPE_INNER
    }
|   CROSS JOIN
    {
        $$ = tree.JOIN_TYPE_CROSS
    }
|   CENTROIDX optype_opt JOIN
    {
        $$ = tree.JOIN_TYPE_CENTROIDX + ":" + $2
    }

// Before the first ON/USING, each additional outer join belongs to the right subtree.
outer_join_rhs:
    table_factor %prec EMPTY
|   table_factor outer_join outer_join_rhs outer_join_condition
    {
        $$ = tree.NewJoinTableExpr($2, $1, $3, $4)
    }

outer_join_condition:
    join_condition_opt
    {
        if $1 == nil {
            yylex.Error("outer join requires ON/USING clause")
            goto ret1
        }
        $$ = $1
    }

join_condition_opt:
    %prec JOIN
    {
        $$ = nil
    }
|   join_condition
    {
        $$ = $1
    }

join_condition:
    ON expression
    {
        $$ = &tree.OnJoinCond{Expr: $2}
    }
|   USING '(' column_list ')'
    {
        $$ = &tree.UsingJoinCond{Cols: $3}
    }

column_list:
    ident_or_end
    {
        $$ = tree.IdentifierList{tree.Identifier($1.Compare())}
    }
|   column_list ',' ident_or_end
    {
        $$ = append($1, tree.Identifier($3.Compare()))
    }

graph_table:
    ident '(' db_name_ident MATCH graph_paths where_expression_opt COLUMNS '(' select_expression_list ')' ')'
    {
        // GRAPH_TABLE is not a keyword, so it remains usable as an identifier.
        if $1.Compare() != "graph_table" {
            yylex.Error("expected GRAPH_TABLE before a graph pattern")
            goto ret1
        }
        $$ = &tree.GraphTable{Graph: $3, Paths: $5, Where: $6, Columns: $9}
    }

graph_paths:
    graph_path
    {
        $$ = []tree.GraphPath{$1}
    }
|   graph_paths ',' graph_path
    {
        $$ = append($1, $3)
    }

graph_path:
    graph_path_search '(' graph_element ')' graph_hops_opt
    {
        $$ = tree.GraphPath{AnyShortest: $1, Source: $3, Hops: $5}
    }
|   ident '=' graph_path_search '(' graph_element ')' graph_hops_opt
    {
        $$ = tree.GraphPath{Variable: $1, AnyShortest: $3, Source: $5, Hops: $7}
    }

// SHORTEST is not a keyword, so it remains usable as an identifier.
graph_path_search:
    {
        $$ = false
    }
|   ANY ident
    {
        if $2.Compare() != "shortest" {
            yylex.Error("expected SHORTEST after ANY in a graph path pattern")
            goto ret1
        }
        $$ = true
    }

graph_element:
    graph_variable_opt graph_label_opt where_expression_opt
    {
        $$ = tree.GraphElement{Variable: $1, Labels: $2, Where: $3}
    }

graph_variable_opt:
    {
        $$ = nil
    }
|   ident
    {
        $$ = $1
    }

graph_label_opt:
    {
        $$ = nil
    }
|   IS graph_label_names
    {
        $$ = $2
    }

graph_label_names:
    ident
    {
        $$ = []*tree.CStr{$1}
    }
|   graph_label_names '|' ident
    {
        $$ = append($1, $3)
    }

graph_hops_opt:
    {
        $$ = nil
    }
|   graph_hops

graph_hops:
    graph_hop
    {
        $$ = []tree.GraphHop{$1}
    }
|   graph_hops graph_hop
    {
        $$ = append($1, $2)
    }

graph_hop:
    '-' '[' graph_element ']' ARROW graph_quantifier_opt '(' graph_element ')'
    {
        $$ = tree.GraphHop{Edge: $3, Destination: $8, Direction: tree.GraphOutgoing, Quantifier: $6}
    }
|   '<' '-' '[' graph_element ']' '-' graph_quantifier_opt '(' graph_element ')'
    {
        $$ = tree.GraphHop{Edge: $4, Destination: $9, Direction: tree.GraphIncoming, Quantifier: $7}
    }
|   '-' '[' graph_element ']' '-' graph_quantifier_opt '(' graph_element ')'
    {
        $$ = tree.GraphHop{Edge: $3, Destination: $8, Direction: tree.GraphEither, Quantifier: $6}
    }
|   ARROW graph_quantifier_opt '(' graph_element ')'
    {
        $$ = tree.GraphHop{Destination: $4, Direction: tree.GraphOutgoing, Abbreviated: true, Quantifier: $2}
    }
|   '<' '-' graph_quantifier_opt '(' graph_element ')'
    {
        $$ = tree.GraphHop{Destination: $5, Direction: tree.GraphIncoming, Abbreviated: true, Quantifier: $3}
    }
|   '-' graph_quantifier_opt '(' graph_element ')'
    {
        $$ = tree.GraphHop{Destination: $4, Direction: tree.GraphEither, Abbreviated: true, Quantifier: $2}
    }

graph_quantifier_opt:
    {
        $$ = nil
    }
|   '*'
    {
        $$ = &tree.GraphQuantifier{Text: "*", Min: 0, Max: -1}
    }
|   '+'
    {
        $$ = &tree.GraphQuantifier{Text: "+", Min: 1, Max: -1}
    }
|   '{' INTEGRAL '}'
    {
        value, ok := signedIntegral(yylex, $2)
        if !ok { goto ret1 }
        $$ = &tree.GraphQuantifier{Min: value, Max: value}
    }
|   '{' INTEGRAL ',' INTEGRAL '}'
    {
        lo, ok := signedIntegral(yylex, $2)
        if !ok { goto ret1 }
        hi, ok := signedIntegral(yylex, $4)
        if !ok { goto ret1 }
        $$ = &tree.GraphQuantifier{Min: lo, Max: hi}
    }
|   '{' INTEGRAL ',' '}'
    {
        lo, ok := signedIntegral(yylex, $2)
        if !ok { goto ret1 }
        $$ = &tree.GraphQuantifier{Min: lo, Max: -1}
    }
|   '{' ',' INTEGRAL '}'
    {
        hi, ok := signedIntegral(yylex, $3)
        if !ok { goto ret1 }
        $$ = &tree.GraphQuantifier{Min: -1, Max: hi}
    }

table_factor:
    graph_table as_opt_id
    {
        $$ = tree.NewAliasedTableExpr($1, $2, nil)
    }
|   aliased_table_name
    {
        $$ = $1
    }
|   table_subquery as_opt_id column_list_opt
    {
        $$ = &tree.AliasedTableExpr{
            Expr: $1,
            As: tree.AliasClause{
                Alias: tree.Identifier($2),
                Cols: $3,
            },
        }
    }
|   table_function as_opt_id
    {
        if $2 != "" {
            $$ = &tree.AliasedTableExpr{
                Expr: $1,
                As: tree.AliasClause{
                    Alias: tree.Identifier($2),
                },
            }
        } else {
            $$ = $1
        }
    }
|   '(' table_references ')'
	{
		$$ = $2
	}
|   table_factor UNPIVOT '(' ident FOR ident IN '(' column_list ')' ')' unpivot_alias
    {
        $$ = &tree.UnpivotTableExpr{
            Source: $1,
            Value: tree.Identifier($4.Origin()),
            Name: tree.Identifier($6.Origin()),
            Columns: $9,
            Alias: tree.Identifier($12),
        }
    }

unpivot_alias:
    ident
    {
        $$ = yylex.(*Lexer).GetDbOrTblName($1.Origin())
    }
|   AS ident
    {
        $$ = yylex.(*Lexer).GetDbOrTblName($2.Origin())
    }

table_subquery:
    // The scanner returns ID when OFFSET is an implicit alias. A real OFFSET
    // token must shift into select_no_parens' parenthesized-query clause.
    select_with_parens %prec WITH
    {
    	$$ = &tree.ParenTableExpr{Expr: $1.(*tree.ParenSelect).Select}
    }

table_function:
    JSON_TABLE '(' expression ',' STRING COLUMNS '(' json_table_columns ')' ')'
    {
        name := tree.NewUnresolvedName(tree.NewCStr("json_table", 1))
        $$ = &tree.TableFunction{
            Func: &tree.FuncExpr{Func: tree.FuncName2ResolvableFunctionReference(name), FuncName: tree.NewCStr("json_table", 1), Exprs: tree.Exprs{$3}, Type: tree.FUNC_TYPE_TABLE},
            JSONTable: &tree.JSONTable{Path: $5, Columns: $8},
        }
    }
|
    ident '(' expression_list_opt ')'
    {
        name := tree.NewUnresolvedName($1)
        $$ = &tree.TableFunction{
       	        Func: &tree.FuncExpr{
        	        Func: tree.FuncName2ResolvableFunctionReference(name),
                    FuncName: $1,
        	        Exprs: $3,
        	        Type: tree.FUNC_TYPE_TABLE,
                },
        }
    }
|   ident '.' ident '(' expression_list_opt ')'
    {
        // Only a user-defined table function has a database.
        name := tree.NewUnresolvedName($1, $3)
        $$ = &tree.TableFunction{
            Func: &tree.FuncExpr{
                Func: tree.FuncName2ResolvableFunctionReference(name),
                FuncName: $3,
                Exprs: $5,
                Type: tree.FUNC_TYPE_TABLE,
            },
        }
    }

json_table_columns:
    json_table_column
    { $$ = []*tree.JSONTableColumn{$1} }
|   json_table_columns ',' json_table_column
    { $$ = append($1, $3) }

json_table_column:
    ident FOR JSON_TABLE_ORDINALITY
    { $$ = &tree.JSONTableColumn{Name: $1.Origin(), Kind: "ordinality"} }
|   ident column_type json_table_charset_opt JSON_TABLE_PATH STRING json_table_policies
    { $$ = $6; $$.Name = $1.Origin(); $$.Kind = "path"; $$.Type = $2; $$.Charset = $3; $$.Path = $5 }
|   ident column_type json_table_charset_opt EXISTS JSON_TABLE_PATH STRING
    { $$ = &tree.JSONTableColumn{Name: $1.Origin(), Kind: "exists", Type: $2, Charset: $3, Path: $6} }
|   JSON_TABLE_NESTED json_table_path_opt STRING COLUMNS '(' json_table_columns ')'
    { $$ = &tree.JSONTableColumn{Kind: "nested", Path: $3, Children: $6} }

json_table_charset_opt:
    { $$ = nil }
|   charset_keyword charset_name
    { charset := $2; $$ = &charset }

json_table_path_opt:
    { $$ = "" }
|   JSON_TABLE_PATH
    { $$ = $1 }

json_table_response:
    NULL
    { $$ = &tree.JSONTableResponse{Action: "null"} }
|   JSON_TABLE_ERROR
    { $$ = &tree.JSONTableResponse{Action: "error"} }
|   DEFAULT STRING
    { $$ = &tree.JSONTableResponse{Action: "default", Default: $2} }

json_table_policies:
    { $$ = &tree.JSONTableColumn{} }
|   json_table_response ON JSON_TABLE_EMPTY json_table_on_error
    { $$ = &tree.JSONTableColumn{OnEmpty: $1, OnError: $4} }
|   json_table_response ON JSON_TABLE_ERROR json_table_on_empty
    { $$ = &tree.JSONTableColumn{OnEmpty: $4, OnError: $1, ReversePolicies: $4 != nil}; if $4 != nil { yylex.(*Lexer).recordJSONTablePolicyWarning() } }

json_table_on_empty:
    { $$ = nil }
|   json_table_response ON JSON_TABLE_EMPTY
    { $$ = $1 }

json_table_on_error:
    { $$ = nil }
|   json_table_response ON JSON_TABLE_ERROR
    { $$ = $1 }

aliased_table_name:
    table_name as_opt_id index_hint_list_opt
    {
        $$ = &tree.AliasedTableExpr{
            Expr: $1,
            As: tree.AliasClause{
                Alias: tree.Identifier($2),
            },
            IndexHints: $3,
        }
    }

index_hint_list_opt:
	{
		$$ = nil
	}
|	index_hint_list

index_hint_list:
	index_hint
	{
		$$ = []*tree.IndexHint{$1}
	}
|	index_hint_list index_hint
	{
		$$ = append($1, $2)
	}

index_hint:
	index_hint_type index_hint_scope '(' index_name_list ')'
	{
		$$ = &tree.IndexHint{
			IndexNames: $4,
			HintType: $1,
			HintScope: $2,
		}
	}

index_hint_type:
	USE key_or_index
	{
		$$ = tree.HintUse
	}
|	IGNORE key_or_index
	{
		$$ = tree.HintIgnore
	}
|	FORCE key_or_index
	{
		$$ = tree.HintForce
	}

index_hint_scope:
	{
		$$ = tree.HintForScan
	}
|	FOR JOIN
	{
		$$ = tree.HintForJoin
	}
|	FOR ORDER BY
	{
		$$ = tree.HintForOrderBy
	}
|	FOR GROUP BY
	{
		$$ = tree.HintForGroupBy
	}

index_name_list:
	{
		$$ = nil
	}
|	ident
	{
		$$ = []string{$1.Compare()}
	}
|	index_name_list ',' ident
	{
		$$ = append($1, $3.Compare())
	}
|	PRIMARY {
		yylex.(*Lexer).markDigestToken($<pos>1, ID)
		$$ = []string{$1}
	}
|	index_name_list ',' PRIMARY {
		yylex.(*Lexer).markDigestToken($<pos>3, ID)
		$$ = append($1, $3)
	}

as_opt_id:
    %prec RETURNING
    {
        $$ = ""
    }
|   table_alias
    {
        $$ = $1
    }
|   AS table_alias
    {
        $$ = $2
    }

table_alias:
    ident
    {
	    $$ = yylex.(*Lexer).GetDbOrTblName($1.Origin())
    }
|   STRING {
        yylex.(*Lexer).markDigestToken($<pos>1, ID)
	    $$ = yylex.(*Lexer).GetDbOrTblName($1)
    }

as_name_opt:
    %prec RETURNING
    {
        $$ = tree.NewCStr("", 1)
    }
|   ident
    {
        $$ = $1
    }
|   AS ident
    {
        $$ = $2
    }
|   STRING {
        yylex.(*Lexer).markDigestToken($<pos>1, ID)
        $$ = tree.NewCStr($1, 1)
    }
|   AS STRING {
        yylex.(*Lexer).markDigestToken($<pos>2, ID)
        $$ = tree.NewCStr($2, 1)
    }

stmt_name:
    ident
    {
    	$$ = $1.Compare()
    }

//table_id:
//    id_or_var
//|   non_reserved_keyword

//id_or_var:
//    ID
//|	QUOTE_ID
//|   AT_ID
//|   AT_AT_ID

create_stmt:
    create_ddl_stmt
|   create_role_stmt
|   create_user_stmt
|   create_account_stmt
|   create_publication_stmt
|   create_stage_stmt
|   create_snapshot_stmt
|   create_pitr_stmt
|   create_cdc_stmt
|   create_sql_task_stmt

create_ddl_stmt:
    create_table_stmt
|   create_property_graph_stmt
|   create_database_stmt
|   create_index_stmt
|   create_view_stmt
|   create_function_stmt
|   create_aggregate_stmt
|   create_extension_stmt
|   create_sequence_stmt
|   create_procedure_stmt
|   create_iceberg_catalog_stmt
|   create_mongodb_connection_stmt
|   pause_daemon_task_stmt
|   cancel_daemon_task_stmt
|   resume_daemon_task_stmt

create_property_graph_stmt:
    CREATE PROPERTY GRAPH not_exists_opt table_name VERTEX TABLES '(' graph_vertex_decls ')' graph_edge_tables_opt
    {
        $$ = &tree.CreatePropertyGraph{IfNotExists: $4, Name: $5, Vertices: $9, Edges: $11}
    }

graph_edge_tables_opt:
    {
        $$ = nil
    }
|   EDGE TABLES '(' graph_edge_decls ')'
    {
        $$ = $4
    }

graph_table_decl:
    db_name_ident graph_alias_opt graph_key_opt
    {
        $$ = tree.GraphTableDeclaration{Table: tree.Identifier($1.Compare()), Key: $3}
        if $2 != nil {
            $$.Alias = tree.Identifier($2.Compare())
        }
    }

graph_alias_opt:
    {
        $$ = nil
    }
|   AS ident
    {
        $$ = $2
    }

graph_key_opt:
    {
        $$ = nil
    }
|   KEY '(' column_list ')'
    {
        $$ = $3
    }

graph_vertex_decls:
    graph_vertex_decl
    {
        $$ = []tree.GraphTableDeclaration{$1}
    }
|   graph_vertex_decls ',' graph_vertex_decl
    {
        $$ = append($1, $3)
    }

graph_vertex_decl:
    graph_table_decl graph_label_decls_opt
    {
        $$ = $1
        $$.Labels = $2
    }

graph_edge_decls:
    graph_edge_decl
    {
        $$ = []tree.GraphEdgeDeclaration{$1}
    }
|   graph_edge_decls ',' graph_edge_decl
    {
        $$ = append($1, $3)
    }

graph_edge_decl:
    graph_table_decl SOURCE graph_endpoint_decl DESTINATION graph_endpoint_decl graph_label_decls_opt
    {
        $$ = tree.GraphEdgeDeclaration{GraphTableDeclaration: $1, Source: $3, Destination: $5}
        $$.Labels = $6
    }

graph_endpoint_decl:
    KEY '(' column_list ')' REFERENCES ident '(' column_list ')'
    {
        $$ = tree.GraphEndpointDeclaration{Columns: $3, Vertex: tree.Identifier($6.Compare()), ReferencedKey: $8}
    }

graph_label_decls_opt:
    {
        $$ = nil
    }
|   graph_label_decls

graph_label_decls:
    graph_label_decl
    {
        $$ = []tree.GraphLabelDeclaration{$1}
    }
|   graph_label_decls graph_label_decl
    {
        $$ = append($1, $2)
    }

graph_label_decl:
    LABEL ident NO PROPERTIES
    {
        $$ = tree.GraphLabelDeclaration{Name: tree.Identifier($2.Compare())}
    }
|   LABEL ident PROPERTIES '(' graph_property_list ')'
    {
        $$ = tree.GraphLabelDeclaration{Name: tree.Identifier($2.Compare()), Properties: $5}
    }

graph_property_list:
    graph_property
    {
        $$ = []tree.GraphProperty{$1}
    }
|   graph_property_list ',' graph_property
    {
        $$ = append($1, $3)
    }

graph_property:
    ident
    {
        $$ = tree.GraphProperty{Column: tree.Identifier($1.Compare())}
    }
|   ident AS ident
    {
        $$ = tree.GraphProperty{Column: tree.Identifier($1.Compare()), Alias: tree.Identifier($3.Compare())}
    }

create_iceberg_catalog_stmt:
    CREATE HIVE CATALOG not_exists_opt ident iceberg_option_list_opt
    {
        $$ = &tree.CreateHiveCatalog{Name:tree.Identifier($5.Compare()), IfNotExists:$4, Options:$6}
    }
|   CREATE ICEBERG CATALOG not_exists_opt ident iceberg_option_list_opt
    {
        $$ = &tree.CreateIcebergCatalog{
            IfNotExists: $4,
            Name: tree.Identifier($5.Compare()),
            Options: $6,
        }
    }

create_mongodb_connection_stmt:
    CREATE MONGODB CONNECTION not_exists_opt ident mongodb_option_list_opt
    {
        $$ = &tree.CreateMongoDBConnection{
            IfNotExists: $4,
            Name: tree.Identifier($5.Compare()),
            Options: $6,
        }
    }

create_sql_task_stmt:
    CREATE TASK not_exists_opt ident sql_task_schedule_opt sql_task_when_opt sql_task_retry_opt sql_task_timeout_opt AS block_stmt
    {
        cronExpr := ""
        timezone := ""
        if $5 != nil {
            cronExpr = $5.CronExpr
            timezone = $5.Timezone
        }
        $$ = &tree.CreateSQLTask{
            IfNotExists: $3,
            Name: tree.Identifier($4.Compare()),
            CronExpr: cronExpr,
            Timezone: timezone,
            GateCondition: sqlTaskNodeString($6),
            RetryLimit: $7,
            Timeout: $8,
            SQLBody: sqlTaskBodyString($10),
        }
    }

sql_task_schedule_opt:
    {
        $$ = nil
    }
|   SCHEDULE STRING sql_task_timezone_opt
    {
        $$ = &tree.SQLTaskSchedule{
            CronExpr: $2,
            Timezone: $3,
        }
    }

sql_task_timezone_opt:
    {
        $$ = ""
    }
|   TIMEZONE STRING
    {
        $$ = $2
    }

sql_task_when_opt:
    {
        $$ = tree.Expr(nil)
    }
|   WHEN '(' sql_task_when_expr ')'
    {
        $$ = $3
    }

sql_task_when_expr:
    expression
    {
        $$ = $1
    }
	|   select_no_parens
	    {
	        $$ = tree.NewSubquery($1, false)
	    }

sql_task_retry_opt:
    {
        $$ = 0
    }
|   RETRY INTEGRAL
    {
        $$ = sqlTaskInt64($2)
    }

sql_task_timeout_opt:
    {
        $$ = ""
    }
|   TIMEOUT STRING
    {
        $$ = $2
    }

create_extension_stmt:
    CREATE EXTENSION extension_lang AS extension_name FILE STRING
    {
        var Language = $3
        var Name = tree.Identifier($5)
        var Filename = tree.Identifier($7)
        $$ = tree.NewCreateExtension(
            Language,
            Name,
            Filename,
        )
    }

extension_lang:
    ident
    {
        $$ = $1.Compare()
    }

extension_name:
    ident
    {
        $$ = $1.Compare()
    }

create_procedure_stmt:
    CREATE replace_opt PROCEDURE proc_name '(' proc_args_list_opt ')' opt_lang STRING
    {
        $$ = tree.NewCreateProcedure(
            $2, $4, $6, $8, $9,
        )
    }

proc_name:
    ident
    {
        prefix := tree.ObjectNamePrefix{ExplicitSchema: false}
        $$ = tree.NewProcedureName(tree.Identifier($1.Compare()), prefix)
    }
|   ident '.' ident
    {
        dbName := yylex.(*Lexer).GetDbOrTblName($1.Origin())
        prefix := tree.ObjectNamePrefix{SchemaName: tree.Identifier(dbName), ExplicitSchema: true}
        $$ = tree.NewProcedureName(tree.Identifier($3.Compare()), prefix)
    }

proc_args_list_opt:
    {
        $$ = tree.ProcedureArgs(nil)
    }
|   proc_args_list

proc_args_list:
    proc_arg
    {
        $$ = tree.ProcedureArgs{$1}
    }
|   proc_args_list ',' proc_arg
    {
        $$ = append($1, $3)
    }

proc_arg:
    proc_arg_decl
    {
        $$ = tree.ProcedureArg($1)
    }

proc_arg_decl:
    proc_arg_in_out_type column_name column_type
    {
        $$ = tree.NewProcedureArgDecl($1, $2, $3)
    }

proc_arg_in_out_type:
    {
        $$ = tree.TYPE_IN
    }
|   IN
    {
        $$ = tree.TYPE_IN
    }
|   OUT
    {
        $$ = tree.TYPE_OUT
    }
|   INOUT
    {
        $$ = tree.TYPE_INOUT
    }

opt_lang:
    {
        $$ = "sql"
    }
|   LANGUAGE STRING
    {   
        $$ = $2
    }

create_function_stmt:
    CREATE replace_opt FUNCTION func_name '(' func_args_list_opt ')' RETURNS func_return LANGUAGE func_lang func_body_import STRING func_handler_opt func_python_options_opt
    {
    	if $13 == "" {
            yylex.Error("no function body error")
            goto ret1
        }
        if $11 == "python" && $14 == "" {
            yylex.Error("no handler error")
            goto ret1
        }

        var Replace = $2
        var Name = $4
        var Args = $6
        var ReturnType = $9
        var Language = $11
        var Import = $12
        var Body = $13
        var Handler = $14
        var Options = $15

        node := tree.NewCreateFunction(
            Replace,
            Name,
            Args,
            ReturnType,
            Language,
            Import,
            Body,
            Handler,
        )
        node.Mode = Options.Mode
        node.NullPolicy = Options.NullPolicy
        $$ = node
    }
|   CREATE replace_opt FUNCTION func_name '(' func_args_list_opt ')' RETURNS TABLE '(' func_return_column_list ')' '(' table_callback_option_list ')'
    {
        node := tree.NewCreateFunction($2, $4, $6, tree.NewTableReturnType($11), "", false, "", "")
        node.Callbacks = $14
        $$ = node
    }

table_callback_option_list:
    table_callback_option
    {
        $$ = $1
    }
|   table_callback_option_list ',' table_callback_option
    {
        if err := $1.Merge($3); err != nil {
            yylex.Error(err.Error())
            goto ret1
        }
        $$ = $1
    }

table_callback_option:
    STYPE '=' column_type
    {
        $$ = &tree.TableCallbacks{SType: []tree.ResolvableTypeReference{$3}}
    }
|   STYPE '=' '(' aggregate_stype_list ')'
    {
        $$ = &tree.TableCallbacks{SType: $4, Multi: true}
    }
|   INITFUNC '=' aggregate_func_ref
    {
        $$ = &tree.TableCallbacks{InitFunc: $3}
    }
|   NEXTFUNC '=' aggregate_func_ref
    {
        $$ = &tree.TableCallbacks{NextFunc: $3}
    }

create_aggregate_stmt:
    CREATE replace_opt AGGREGATE func_name '(' func_args_list_opt ')' '(' aggregate_option_list ')'
    {
        $$ = tree.NewCreateAggregate($2, $4, $6, $9)
    }

aggregate_option_list:
    aggregate_option
    {
        $$ = $1
    }
|   aggregate_option_list ',' aggregate_option
    {
        if err := $1.Merge($3); err != nil {
            yylex.Error(err.Error())
            goto ret1
        }
        $$ = $1
    }

aggregate_option:
    SFUNC '=' aggregate_func_ref
    {
        $$ = &tree.AggregateOptions{SFunc: $3}
    }
|   COMBINEFUNC '=' aggregate_func_ref
    {
        $$ = &tree.AggregateOptions{CombineFunc: $3}
    }
|   FINALFUNC '=' aggregate_func_ref
    {
        $$ = &tree.AggregateOptions{FinalFunc: $3}
    }
|   STYPE '=' column_type
    {
        $$ = &tree.AggregateOptions{SType: []tree.ResolvableTypeReference{$3}}
    }
|   STYPE '=' '(' aggregate_stype_list ')'
    {
        $$ = &tree.AggregateOptions{SType: $4, Multi: true}
    }
|   INITCOND '=' aggregate_init_value
    {
        $$ = &tree.AggregateOptions{InitCond: tree.Exprs{$3}}
    }
|   INITCOND '=' '(' aggregate_init_list ')'
    {
        $$ = &tree.AggregateOptions{InitCond: $4}
    }
|   MSFUNC '=' aggregate_func_ref
    {
        $$ = &tree.AggregateOptions{Moving: &tree.AggregateOptions{SFunc: $3}}
    }
|   MINVFUNC '=' aggregate_func_ref
    {
        $$ = &tree.AggregateOptions{Moving: &tree.AggregateOptions{InvFunc: $3}}
    }
|   MFINALFUNC '=' aggregate_func_ref
    {
        $$ = &tree.AggregateOptions{Moving: &tree.AggregateOptions{FinalFunc: $3}}
    }
|   MSTYPE '=' column_type
    {
        $$ = &tree.AggregateOptions{Moving: &tree.AggregateOptions{SType: []tree.ResolvableTypeReference{$3}}}
    }
|   MSTYPE '=' '(' aggregate_stype_list ')'
    {
        $$ = &tree.AggregateOptions{Moving: &tree.AggregateOptions{SType: $4, Multi: true}}
    }
|   MINITCOND '=' aggregate_init_value
    {
        $$ = &tree.AggregateOptions{Moving: &tree.AggregateOptions{InitCond: tree.Exprs{$3}}}
    }
|   MINITCOND '=' '(' aggregate_init_list ')'
    {
        $$ = &tree.AggregateOptions{Moving: &tree.AggregateOptions{InitCond: $4}}
    }

aggregate_func_ref:
    func_name
    {
        $$ = &tree.AggregateFuncRef{Name: $1}
    }
|   STRING
    {
        $$ = &tree.AggregateFuncRef{Quoted: $1}
    }

aggregate_stype_list:
    column_type
    {
        $$ = []tree.ResolvableTypeReference{$1}
    }
|   aggregate_stype_list ',' column_type
    {
        $$ = append($1, $3)
    }

aggregate_init_list:
    aggregate_init_value
    {
        $$ = tree.Exprs{$1}
    }
|   aggregate_init_list ',' aggregate_init_value
    {
        $$ = append($1, $3)
    }

aggregate_init_value:
    literal
    {
        $$ = $1
    }
|   '-' literal {
        $$ = tree.NewUnaryExpr(tree.UNARY_MINUS, $2)
        yylex.(*Lexer).markDigestSign($<pos>1, $$, $2)
    }

func_name:
    ident
    {
        prefix := tree.ObjectNamePrefix{ExplicitSchema: false}
        $$ = tree.NewFuncName(tree.Identifier($1.Compare()), prefix)
    }
|   ident '.' ident
    {
        dbName := yylex.(*Lexer).GetDbOrTblName($1.Origin())
        prefix := tree.ObjectNamePrefix{SchemaName: tree.Identifier(dbName), ExplicitSchema: true}
        $$ = tree.NewFuncName(tree.Identifier($3.Compare()), prefix)
    }

func_args_list_opt:
    {
        $$ = tree.FunctionArgs(nil)
    }
|   func_args_list

func_args_list:
    func_arg
    {
        $$ = tree.FunctionArgs{$1}
    }
|   func_args_list ',' func_arg
    {
        $$ = append($1, $3)
    }

func_arg:
    func_arg_decl
    {
        $$ = tree.FunctionArg($1)
    }

func_arg_decl:
    column_type
    {
        $$ = tree.NewFunctionArgDecl(nil, $1, nil)
    }
|   column_name column_type
    {
        $$ = tree.NewFunctionArgDecl($1, $2, nil)
    }
|   column_name column_type DEFAULT literal
    {
        $$ = tree.NewFunctionArgDecl($1, $2, $4)
    }

func_lang:
    ident
    {
        $$ = $1.Compare()
    }
|   STRING
    {
        $$ = strings.ToLower($1)
    }

func_return:
    column_type
    {
        $$ = tree.NewReturnType($1)
    }
|   '(' func_return_list ')'
    {
        if err := tree.ValidateReturnValues($2.Values); err != nil {
            yylex.Error(err.Error())
            goto ret1
        }
        $$ = $2
    }
|   TABLE '(' func_return_column_list ')'
    {
        $$ = tree.NewTableReturnType($3)
    }

func_return_list:
    func_return_value
    {
        $$ = $1
    }
|   func_return_list ',' func_return_value
    {
        $1.Values = append($1.Values, $3.Values...)
        $$ = $1
    }

func_return_value:
    column_type
    {
        $$ = tree.NewReturnType($1)
    }
|   ident column_type
    {
        $$ = tree.NewMultiReturnType([]tree.ReturnValue{{Name: tree.Identifier($1.Compare()), Type: $2}})
    }

func_return_column_list:
    func_return_column
    {
        $$ = []*tree.ReturnColumn{$1}
    }
|   func_return_column_list ',' func_return_column
    {
        $$ = append($1, $3)
    }

func_return_column:
    ident column_type
    {
        $$ = &tree.ReturnColumn{Name: tree.Identifier($1.Origin()), Type: $2}
    }

func_body_import:
    AS
    {
    	$$ = false
    }
|   IMPORT
    {
    	$$ = true
    }

func_handler_opt:
    {
    	$$ = ""
    }
|   func_handler

func_handler:
    HANDLER STRING
    {
    	$$ = $2
    }

func_python_options_opt:
    {
        $$ = tree.PythonFunctionOptions{}
    }
|   MODE func_mode
    {
        $$ = tree.PythonFunctionOptions{Mode: $2}
    }
|   func_null_policy
    {
        $$ = tree.PythonFunctionOptions{NullPolicy: $1}
    }
|   MODE func_mode func_null_policy
    {
        $$ = tree.PythonFunctionOptions{Mode: $2, NullPolicy: $3}
    }
|   func_null_policy MODE func_mode
    {
        $$ = tree.PythonFunctionOptions{Mode: $3, NullPolicy: $1}
    }

func_mode:
    SCALAR
    {
        $$ = "SCALAR"
    }
|   VECTOR
    {
        $$ = "VECTOR"
    }

func_null_policy:
    CALLED ON NULL INPUT
    {
        $$ = "CALLED_ON_NULL_INPUT"
    }
|   RETURNS NULL ON NULL INPUT
    {
        $$ = "RETURNS_NULL_ON_NULL_INPUT"
    }

create_view_stmt:
	CREATE MATERIALIZED VIEW not_exists_opt table_name column_list_opt materialized_view_refresh_opt AS select_stmt view_tail
	{
		refresh := $7.([2]int8)
		$$ = tree.NewCreateMaterializedViewWithRefresh($5, $6, $9, $4, tree.MaterializedViewRefreshMethod(refresh[0]), tree.MaterializedViewRefreshTiming(refresh[1]))
	}
|
    CREATE view_list_opt VIEW not_exists_opt table_name column_list_opt AS ctas_select_stmt view_tail
    {
        var Replace bool
        var Name = $5
        var ColNames = $6
        var AsSource = $8
        var IfNotExists = $4; var CheckOption = $9
        if intoErr := tree.ValidateSelectIntoNotAllowed(AsSource); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        $$ = tree.NewCreateView(
            Replace,
            Name,
            ColNames,
            AsSource,
            IfNotExists, CheckOption,
        )
    }
|   CREATE replace_opt VIEW not_exists_opt table_name column_list_opt AS ctas_select_stmt view_tail
    {
        var Replace = $2
        var Name = $5
        var ColNames = $6
        var AsSource = $8
        var IfNotExists = $4; var CheckOption = $9
        if intoErr := tree.ValidateSelectIntoNotAllowed(AsSource); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        $$ = tree.NewCreateView(
            Replace,
            Name,
            ColNames,
            AsSource,
            IfNotExists, CheckOption,
        )
    }

materialized_view_refresh_opt:
	{
		$$ = [2]int8{int8(tree.MaterializedViewRefreshForce), int8(tree.MaterializedViewRefreshOnChange)}
	}
|   REFRESH materialized_view_refresh_method materialized_view_refresh_timing_opt
	{
		$$ = [2]int8{int8($2), int8($3)}
	}

materialized_view_refresh_method:
	FORCE       { $$ = tree.MaterializedViewRefreshForce }
|   AUTO        { $$ = tree.MaterializedViewRefreshForce }
|   FAST        { $$ = tree.MaterializedViewRefreshFast }
|   INCREMENTAL { $$ = tree.MaterializedViewRefreshFast }
|   COMPLETE    { $$ = tree.MaterializedViewRefreshComplete }
|   FULL        { $$ = tree.MaterializedViewRefreshComplete }

materialized_view_refresh_timing_opt:
	{ $$ = tree.MaterializedViewRefreshOnChange }
|   ON materialized_view_refresh_timing { $$ = $2 }

materialized_view_refresh_timing:
	CHANGE { $$ = tree.MaterializedViewRefreshOnChange }
|   DEMAND { $$ = tree.MaterializedViewRefreshOnDemand }

refresh_materialized_view_stmt:
	REFRESH MATERIALIZED VIEW table_name
	{
		$$ = tree.NewRefreshMaterializedView($4)
	}

create_account_stmt:
    CREATE ACCOUNT not_exists_opt account_name_or_param account_auth_option account_status_option account_comment_opt
    {
        var IfNotExists = $3
        var Name = $4
        var AuthOption = $5
        var StatusOption = $6
        var Comment = $7
   		$$ = tree.NewCreateAccount(
        	IfNotExists,
            Name,
            AuthOption,
            StatusOption,
            Comment,
    	)
    }
|   CREATE ACCOUNT FROM STRING ident PUBLICATION ident sync_interval_opt
    {
        var FromUri = $4
        var SubscriptionAccountName = $5.Compare()
        var PubName = tree.Identifier($7.Compare())
        var SyncInterval = $8
        var cs = tree.NewCreateSubscription(
            true,  // isDatabase
            tree.Identifier(""),  // dbName (empty for account level)
            "",  // tableName
            FromUri,
            SubscriptionAccountName,
            PubName,
            SyncInterval,
        )
        $$ = cs
    }

view_list_opt:
    view_opt
    {
        $$ = $1
    }
|   view_list_opt view_opt
    {
        $$ = $$ + $2
    }

view_opt:
    ALGORITHM '=' algorithm_type_2
    {
        $$ = "ALGORITHM = " + $3
    }
|   DEFINER '=' user_name
    {
        $$ = "DEFINER = "
    }
|   SQL SECURITY security_opt
    {
        $$ = "SQL SECURITY " + $3
    }

view_tail:
    {
        $$ = "NONE"
    }
|   WITH check_type CHECK OPTION
    {
        $$ = $2; if $$ == "" { $$ = "CASCADED" }
    }

algorithm_type_2:
    UNDEFINED
|   MERGE
|   TEMPTABLE

security_opt:
    DEFINER
|   INVOKER

check_type:
    {
        $$ = ""
    }
|   CASCADED
|   LOCAL

account_name:
    ident
    {
    	$$ = $1.Compare()
    }

account_name_or_param:
    ident
    {
        var str = $1.Compare()
        $$ = tree.NewNumVal(str, str, false, tree.P_char)
    }
|   VALUE_ARG
    {
        $$ = tree.NewParamExpr(yylex.(*Lexer).GetParamIndex())
    }

account_auth_option:
    ADMIN_NAME equal_opt account_admin_name account_identified
    {
        var Equal = $2
        var AdminName = $3
        var IdentifiedType = $4
        $$ = *tree.NewAccountAuthOption(
            Equal,
            AdminName,
            IdentifiedType,
        )
    }

account_admin_name:
    STRING {
        yylex.(*Lexer).markDigestNames($<pos>1)
        var str = $1
        $$ = tree.NewNumVal(str, str, false, tree.P_char)
    }
|	ident
	{
		var str = $1.Compare()
        $$ = tree.NewNumVal(str, str, false, tree.P_char)
	}
|   VALUE_ARG
    {
        $$ = tree.NewParamExpr(yylex.(*Lexer).GetParamIndex())
    }

account_identified:
    IDENTIFIED BY STRING
    {
        $$ = *tree.NewAccountIdentified(
            tree.AccountIdentifiedByPassword,
            tree.NewNumVal($3, $3, false, tree.P_char),
        )
    }
|   IDENTIFIED BY VALUE_ARG
    {
        $$ = *tree.NewAccountIdentified(
            tree.AccountIdentifiedByPassword,
            tree.NewParamExpr(yylex.(*Lexer).GetParamIndex()),
        )
    }
|   IDENTIFIED BY RANDOM PASSWORD
    {
        $$ = *tree.NewAccountIdentified(
            tree.AccountIdentifiedByRandomPassword,
            nil,
        )
    }
|   IDENTIFIED WITH STRING
    {
        $$ = *tree.NewAccountIdentified(
            tree.AccountIdentifiedWithSSL,
            tree.NewNumVal($3, $3, false, tree.P_char),
        )
    }
|   IDENTIFIED WITH VALUE_ARG
    {
        $$ = *tree.NewAccountIdentified(
            tree.AccountIdentifiedWithSSL,
            tree.NewParamExpr(yylex.(*Lexer).GetParamIndex()),
        )
    }

account_status_option:
    {
        as := tree.NewAccountStatus()
        as.Exist = false
        $$ = *as
    }
|   OPEN
    {
        as := tree.NewAccountStatus()
        as.Exist = true
        as.Option = tree.AccountStatusOpen
        $$ = *as
    }
|   SUSPEND
    {
        as := tree.NewAccountStatus()
        as.Exist = true
        as.Option = tree.AccountStatusSuspend
        $$ = *as
    }
|   RESTRICTED
    {
        as := tree.NewAccountStatus()
        as.Exist = true
        as.Option = tree.AccountStatusRestricted
        $$ = *as
    }

account_comment_opt:
    {
        ac := tree.NewAccountComment()
        ac.Exist = false
        $$ = *ac
    }
|   COMMENT_KEYWORD STRING
    {
        ac := tree.NewAccountComment()
        ac.Exist = true
        ac.Comment = $2
        $$ = *ac
    }

create_user_stmt:
    CREATE USER not_exists_opt user_spec_list_of_create_user default_role_opt pwd_or_lck_opt user_comment_or_attribute_opt
    {
        var IfNotExists = $3
        var Users = $4
        var Role = $5
        var MiscOpt = $6
        var CommentOrAttribute = $7
        $$ = tree.NewCreateUser(
            IfNotExists,
            Users,
            Role,
            MiscOpt,
            CommentOrAttribute,
        )
    }

create_publication_stmt:
    CREATE PUBLICATION not_exists_opt ident DATABASE db_name create_publication_accounts comment_opt
    {
        var IfNotExists = $3
        var Name = tree.Identifier($4.Compare())
        var Database = tree.Identifier($6)
        var AccountsSet = $7
        var Comment = $8
        $$ = tree.NewCreatePublication(
            IfNotExists,
            Name,
            Database,
            nil,
            AccountsSet,
            Comment,
        )
    }
|   CREATE PUBLICATION not_exists_opt ident DATABASE db_name TABLE table_name_list create_publication_accounts comment_opt
    {
        var IfNotExists = $3
        var Name = tree.Identifier($4.Compare())
        var Database = tree.Identifier($6)
        var Table = $8
        var AccountsSet = $9
        var Comment = $10
        $$ = tree.NewCreatePublication(
            IfNotExists,
            Name,
            Database,
            Table,
            AccountsSet,
            Comment,
        )
    }
|   CREATE PUBLICATION not_exists_opt ident DATABASE db_name QUERY '(' select_stmt ')' query_publication_accounts comment_opt
    {
        cp := tree.NewCreatePublication($3, tree.Identifier($4.Compare()), tree.Identifier($6), nil, $11, $12)
        cp.Query = $9
        $$ = cp
    }
|   CREATE PUBLICATION not_exists_opt ident DATABASE '*' create_publication_accounts comment_opt
    {
        var IfNotExists = $3
        var Name = tree.Identifier($4.Compare())
        var Database = tree.Identifier("*")
        var AccountsSet = $7
        var Comment = $8
        $$ = tree.NewCreatePublication(
            IfNotExists,
            Name,
            Database,
            nil,
            AccountsSet,
            Comment,
        )
    }

query_publication_accounts:
    create_publication_accounts
    {
        $$ = $1
    }
|   ACCOUNT '(' ')'
    {
        $$ = &tree.AccountsSetOption{}
    }

create_publication_accounts:
    ACCOUNT ALL
    {
	    $$ = &tree.AccountsSetOption{
	        All: true,
	    }
    }
    | ACCOUNT accounts_list
    {
    	$$ = &tree.AccountsSetOption{
	        SetAccounts: $2,
	    }
    }

create_stage_stmt:
    CREATE STAGE not_exists_opt ident urlparams stage_credentials_opt stage_status_opt stage_comment_opt
    {
        var IfNotExists = $3
        var Name = tree.Identifier($4.Compare())
        var Url = $5
        var Credentials = $6
        var Status = $7
        var Comment = $8
        $$ = tree.NewCreateStage(
            IfNotExists,
            Name,
            Url,
            Credentials,
            Status,
            Comment,
        )
    }

stage_status_opt:
    {
        $$ = tree.StageStatus{
            Exist: false,
        }
    }
|   ENABLE '=' TRUE
    {
        $$ = tree.StageStatus{
            Exist: true,
            Option: tree.StageStatusEnabled,
        }
    }
|   ENABLE '=' FALSE
    {
        $$ = tree.StageStatus{
            Exist: true,
            Option: tree.StageStatusDisabled,
        }
    }

stage_comment_opt:
    {
        $$ = tree.StageComment{
            Exist: false,
        }
    }
|   COMMENT_KEYWORD '=' STRING
    {
        $$ = tree.StageComment{
            Exist: true,
            Comment: $3,
        }
    }


sync_interval_opt:
    {
        $$ = int64(0)
    }
|   SYNC INTERVAL INTEGRAL
    {
        switch v := $3.(type) {
        case int64:
            $$ = v
        case uint64:
            $$ = int64(v)
        default:
            $$ = int64(0)
        }
    }

stage_url_opt:
    {
        $$ = tree.StageUrl{
            Exist: false,
        }
    }
|   URL '=' STRING
    {
        $$ = tree.StageUrl{
            Exist: true,
            Url: $3,
        }
    }

stage_credentials_opt:
    {
        $$ = tree.StageCredentials {
            Exist:false,
        }
    }
|   CREDENTIALS '=' '{' credentialsparams '}'
    {
        $$ = tree.StageCredentials {
            Exist:true,
            Credentials:$4,
        }
    }

credentialsparams:
    credentialsparam
    {
        $$ = $1
    }
|   credentialsparams ',' credentialsparam
    {
        $$ = append($1, $3...)
    }

credentialsparam:
    {
        $$ = []string{}
    }
|   STRING '=' STRING
    {
        $$ = append($$, $1)
        $$ = append($$, $3)
    }

urlparams:
    URL '=' STRING
    {
        $$ = $3
    }

comment_opt:
    {
        $$ = ""
    }
|   COMMENT_KEYWORD STRING
    {
        $$ = $2
    }

alter_stage_stmt:
    ALTER STAGE exists_opt ident SET stage_url_opt stage_credentials_opt stage_status_opt stage_comment_opt
    {
        var ifNotExists = $3
        var name = tree.Identifier($4.Compare())
        var urlOption = $6
        var credentialsOption = $7
        var statusOption = $8
        var comment = $9
        $$ = tree.NewAlterStage(ifNotExists, name, urlOption, credentialsOption, statusOption, comment)
    }

alter_publication_stmt:
    ALTER PUBLICATION exists_opt ident alter_publication_accounts_opt alter_publication_db_name_opt alter_publication_table_opt comment_opt
    {
        var ifExists = $3
        var name = tree.Identifier($4.Compare())
        var accountsSet = $5
        var dbName = $6
        var table = $7
        var comment = $8
        $$ = tree.NewAlterPublication(ifExists, name, accountsSet, dbName, table, comment)
    }

alter_publication_accounts_opt:
    {
	    $$ = nil
    }
    | ACCOUNT ALL
    {
	    $$ = &tree.AccountsSetOption{
	        All: true,
	    }
    }
    | ACCOUNT accounts_list
    {
    	$$ = &tree.AccountsSetOption{
	        SetAccounts: $2,
	    }
    }
    | ACCOUNT ADD accounts_list
    {
    	$$ = &tree.AccountsSetOption{
	        AddAccounts: $3,
	    }
    }
    | ACCOUNT DROP accounts_list
    {
    	$$ = &tree.AccountsSetOption{
	        DropAccounts: $3,
	    }
    }

alter_publication_db_name_opt:
    {
	    $$ = ""
    }
    | DATABASE db_name
    {
	    $$ = $2
    }

alter_publication_table_opt:
    {
	    $$ = nil
    }
    | TABLE table_name_list
    {
	    $$ = $2
    }

drop_publication_stmt:
    DROP PUBLICATION exists_opt ident
    {
        var ifExists = $3
        var name = tree.Identifier($4.Compare())
        $$ = tree.NewDropPublication(ifExists, name)
    }

drop_ccpr_subscription_stmt:
    DROP CCPR SUBSCRIPTION exists_opt STRING {
        yylex.(*Lexer).markDigestNames($<pos>5)
        var ifExists = $4
        var taskID = $5
        $$ = tree.NewDropCcprSubscription(ifExists, taskID)
    }

resume_ccpr_subscription_stmt:
    RESUME CCPR SUBSCRIPTION STRING {
        yylex.(*Lexer).markDigestNames($<pos>4)
        var taskID = $4
        $$ = tree.NewResumeCcprSubscription(taskID)
    }

pause_ccpr_subscription_stmt:
    PAUSE CCPR SUBSCRIPTION STRING {
        yylex.(*Lexer).markDigestNames($<pos>4)
        var taskID = $4
        $$ = tree.NewPauseCcprSubscription(taskID)
    }

drop_stage_stmt:
    DROP STAGE exists_opt ident
    {
        var ifNotExists = $3
        var name = tree.Identifier($4.Compare())
        $$ = tree.NewDropStage(ifNotExists, name)
    }

remove_stage_files_stmt:
    REMOVE FILES FROM STAGE exists_opt STRING
    {
        var ifExists = $5
        var path = $6
        $$ = tree.NewRemoveStageFiles(ifExists, path)
    }

drop_snapshot_stmt:
   DROP SNAPSHOT exists_opt ident
   {
        var ifExists = $3
        var name = tree.Identifier($4.Compare())
        $$ = tree.NewDropSnapShot(ifExists, name, "", "")
    }
|   DROP SNAPSHOT exists_opt ident FROM ident PUBLICATION ident
   {
        var ifExists = $3
        var name = tree.Identifier($4.Compare())
        var accountName = tree.Identifier($6.Compare())
        var pubName = tree.Identifier($8.Compare())
        $$ = tree.NewDropSnapShot(ifExists, name, accountName, pubName)
    }

drop_pitr_stmt:
   DROP PITR exists_opt ident internal_opt
   {
       var ifExists = $3
       var name = tree.Identifier($4.Compare())
       $$ = &tree.DropPitr {
	   		IfExists: ifExists,
			Name: name,
			Internal: $5,
       }

   }

account_role_name:
    ident
    {
   		$$ = $1.Compare()
    }

user_comment_or_attribute_opt:
    {
        var Exist = false
        var IsComment bool
        var Str string
        $$ = *tree.NewAccountCommentOrAttribute(
            Exist,
            IsComment,
            Str,
        )

    }
|   COMMENT_KEYWORD STRING
    {
        var Exist = true
        var IsComment = true
        var Str = $2
        $$ = *tree.NewAccountCommentOrAttribute(
            Exist,
            IsComment,
            Str,
        )
    }
|   ATTRIBUTE STRING
    {
        var Exist = true
        var IsComment = false
        var Str = $2
        $$ = *tree.NewAccountCommentOrAttribute(
            Exist,
            IsComment,
            Str,
        )
    }

//conn_options:
//    {
//        $$ = nil
//    }
//|   WITH conn_option_list
//    {
//        $$ = $2
//    }
//
//conn_option_list:
//    conn_option
//    {
//        $$ = []tree.ResourceOption{$1}
//    }
//|   conn_option_list conn_option
//    {
//        $$ = append($1, $2)
//    }
//
//conn_option:
//    MAX_QUERIES_PER_HOUR INTEGRAL
//    {
//        $$ = &tree.ResourceOptionMaxQueriesPerHour{Count: $2.(int64)}
//    }
//|   MAX_UPDATES_PER_HOUR INTEGRAL
//    {
//        $$ = &tree.ResourceOptionMaxUpdatesPerHour{Count: $2.(int64)}
//    }
//|   MAX_CONNECTIONS_PER_HOUR INTEGRAL
//    {
//        $$ = &tree.ResourceOptionMaxConnectionPerHour{Count: $2.(int64)}
//    }
//|   MAX_USER_CONNECTIONS INTEGRAL
//    {
//        $$ = &tree.ResourceOptionMaxUserConnections{Count: $2.(int64)}
//    }

//require_clause_opt:
//    {
//        $$ = nil
//    }
//|   require_clause
//
//require_clause:
//    REQUIRE NONE
//    {
//        t := &tree.TlsOptionNone{}
//        $$ = []tree.TlsOption{t}
//    }
//|   REQUIRE SSL
//    {
//        t := &tree.TlsOptionSSL{}
//        $$ = []tree.TlsOption{t}
//    }
//|   REQUIRE X509
//    {
//        t := &tree.TlsOptionX509{}
//        $$ = []tree.TlsOption{t}
//    }
//|   REQUIRE require_list
//    {
//        $$ = $2
//    }
//
//require_list:
//    require_elem
//    {
//        $$ = []tree.TlsOption{$1}
//    }
//|   require_list AND require_elem
//    {
//        $$ = append($1, $3)
//    }
//|   require_list require_elem
//    {
//        $$ = append($1, $2)
//    }
//
//require_elem:
//    ISSUER STRING
//    {
//        $$ = &tree.TlsOptionIssuer{Issuer: $2}
//    }
//|   SUBJECT STRING
//    {
//        $$ = &tree.TlsOptionSubject{Subject: $2}
//    }
//|   CIPHER STRING
//    {
//        $$ = &tree.TlsOptionCipher{Cipher: $2}
//    }
//|   SAN STRING
//    {
//        $$ = &tree.TlsOptionSan{San: $2}
//    }
user_spec_list_of_create_user:
    user_spec_with_identified
    {
        $$ = []*tree.User{$1}
    }
|   user_spec_list_of_create_user ',' user_spec_with_identified
    {
        $$ = append($1, $3)
    }

user_spec_with_identified:
    user_name user_identified
    {
        var Username = $1.Username
        var Hostname = $1.Hostname
        var AuthOption = $2
        $$ = tree.NewUser(
            Username,
            Hostname,
            AuthOption,
        )
    }

user_spec_list:
    user_spec
    {
        $$ = []*tree.User{$1}
    }
|   user_spec_list ',' user_spec
    {
        $$ = append($1, $3)
    }

user_spec:
    user_name user_identified_opt {
        var Username = $1.Username
        var Hostname = $1.Hostname
        var AuthOption = $2
        $$ = tree.NewUser(
            Username,
            Hostname,
            AuthOption,
        )
    }

user_name:
    name_string
    {
        $$ = &tree.UsernameRecord{Username: $1, Hostname: "%"}
    }
|   name_string '@' name_string
    {
        $$ = &tree.UsernameRecord{Username: $1, Hostname: $3}
    }
|   name_string AT_ID
    {
        yylex.(*Lexer).markDigestToken($<pos>2, digestUserHost)
        $$ = &tree.UsernameRecord{Username: $1, Hostname: $2}
    }

user_identified_opt:
    {
        $$ = nil
    }
|   user_identified
    {
        $$ = $1
    }

user_identified:
    IDENTIFIED BY STRING
    {
    $$ = &tree.AccountIdentified{
        Typ: tree.AccountIdentifiedByPassword,
        Str: tree.NewNumVal($3, $3, false, tree.P_char),
    }
    }
|   IDENTIFIED BY RANDOM PASSWORD
    {
    $$ = &tree.AccountIdentified{
        Typ: tree.AccountIdentifiedByRandomPassword,
    }
    }
|   IDENTIFIED WITH STRING
    {
    $$ = &tree.AccountIdentified{
        Typ: tree.AccountIdentifiedWithSSL,
        Str: tree.NewNumVal($3, $3, false, tree.P_char),
    }
    }

name_string:
    ident { $$ = $1.Compare() }
|   STRING {
        yylex.(*Lexer).markDigestNames($<pos>1)
        $$ = $1
    }

create_role_stmt:
    CREATE ROLE not_exists_opt role_spec_list
    {
        var IfNotExists = $3
        var Roles = $4
        $$ = tree.NewCreateRole(
            IfNotExists,
            Roles,
        )
    }

role_spec_list:
    role_spec
    {
        $$ = []*tree.Role{$1}
    }
|   role_spec_list ',' role_spec
    {
        $$ = append($1, $3)
    }

role_spec:
    role_name
    {
        var UserName = $1.Compare()
        $$ = tree.NewRole(
            UserName,
        )
    }

// Keep the words that were bare IDs before they became Python function
// options usable in ordinary calls, role names and Iceberg refs.
generic_function_name:
    ID
|   CALLED
|   INPUT
|   SCALAR
|   VECTOR
// SQL/PGQ graph declaration words were bare IDs before CREATE PROPERTY GRAPH.
|   PROPERTY
|   GRAPH
|   VERTEX
|   EDGE
|   LABEL
|   SOURCE
|   DESTINATION

// The bitmap aggregate names were also bare IDs before they needed dedicated
// tokens for window calls. Their call syntax is handled separately.
id_only_bare_name:
    generic_function_name
|   BITMAP_CONSTRUCT_AGG
|   BITMAP_OR_AGG

role_name:
    id_only_bare_name {
        yylex.(*Lexer).markDigestNames($<pos>1)
		$$ = tree.NewCStr($1, 1)
    }
|   FLUSH {
        yylex.(*Lexer).markDigestNames($<pos>1)
        $$ = tree.NewCStr($1, 1)
    }
|   QUOTE_ID
	{
		$$ = tree.NewCStr($1, 1)
    }
|   STRING {
        yylex.(*Lexer).markDigestNames($<pos>1)
    	$$ = tree.NewCStr($1, 1)
    }
|   LAG {
        yylex.(*Lexer).markDigestNames($<pos>1)
        $$ = tree.NewCStr("lag", 1)
    }
|   LEAD {
        yylex.(*Lexer).markDigestNames($<pos>1)
        $$ = tree.NewCStr("lead", 1)
    }
|   FIRST_VALUE {
        yylex.(*Lexer).markDigestNames($<pos>1)
        $$ = tree.NewCStr("first_value", 1)
    }
|   LAST_VALUE {
        yylex.(*Lexer).markDigestNames($<pos>1)
        $$ = tree.NewCStr("last_value", 1)
    }
|   NTH_VALUE {
        yylex.(*Lexer).markDigestNames($<pos>1)
        $$ = tree.NewCStr("nth_value", 1)
    }

index_prefix:
    {
        $$ = tree.INDEX_CATEGORY_NONE
    }
|   FULLTEXT
    {
        $$ = tree.INDEX_CATEGORY_FULLTEXT
    }
|   FULLTEXT2
    {
        $$ = tree.INDEX_CATEGORY_FULLTEXT2
    }
|   SPATIAL
    {
        $$ = tree.INDEX_CATEGORY_SPATIAL
    }
|   UNIQUE
    {
        $$ = tree.INDEX_CATEGORY_UNIQUE
    }

create_index_stmt:
    CREATE index_prefix INDEX ident using_opt ON table_name '(' index_column_list ')' create_index_option_list
    {
        io := $11
        if io == nil {
            io = tree.NewIndexOption()
        }
        // MySQL permits the index type before ON or after the key parts.
        // When both forms are present, the trailing type takes precedence.
        if io.IType == tree.INDEX_TYPE_INVALID {
            io.IType = $5
        }
        var Name = tree.Identifier($4.Origin())
        var Table = $7
        var ifNotExists = false
        var IndexCat = $2
        var KeyParts = $9
        var IndexOption = io
        var MiscOption []tree.MiscOption
        $$ = tree.NewCreateIndex(
            Name,
            Table,
            ifNotExists,
            IndexCat,
            KeyParts,
            IndexOption,
            MiscOption,
        )
    }

index_option_list:
    {
        $$ = nil
    }
|   index_option_list index_option
    {
        $$ = mergeIndexOption($1, $2)
    }

create_index_option_list:
    {
        $$ = nil
    }
|   create_index_option_list create_index_option
    {
        $$ = mergeIndexOption($1, $2)
    }

create_index_option:
    index_option
    {
        $$ = $1
    }
|   using_type
    {
        io := tree.NewIndexOption()
        io.IType = $1
        $$ = io
    }

index_option:
    KEY_BLOCK_SIZE equal_opt INTEGRAL
    {
        io := tree.NewIndexOption()
        io.KeyBlockSize = integralToUint64($3)
        $$ = io
    }
|   LISTS equal_opt INTEGRAL
    {
	val, ok := signedIntegral(yylex, $3)
	if !ok { goto ret1 }
    	if val <= 0 {
    		yylex.Error("LISTS should be greater than 0")
    		return 1
    	}

	io := tree.NewIndexOption()
	io.AlgoParamList = val
	$$ = io
    }
|   OP_TYPE STRING
    {
        io := tree.NewIndexOption()
        io.AlgoParamVectorOpType = $2
        $$ = io
    }
|   COMMENT_KEYWORD STRING
    {
        io := tree.NewIndexOption()
        io.Comment = $2
        $$ = io
    }
|   WITH PARSER ident
    {
        io := tree.NewIndexOption()
        io.ParserName = $3.Compare()
        $$ = io
    }
|   VISIBLE
    {
        io := tree.NewIndexOption()
        io.Visible = tree.VISIBLE_TYPE_VISIBLE
        $$ = io
    }
|   INVISIBLE
    {
        io := tree.NewIndexOption()
        io.Visible = tree.VISIBLE_TYPE_INVISIBLE
        $$ = io
    }
|   M equal_opt INTEGRAL
    {
        val, ok := signedIntegral(yylex, $3)
        if !ok { goto ret1 }
	if val <= 0 {
		yylex.Error("M should be greater than 0")
		return 1
	}
	io := tree.NewIndexOption()
	io.AlgoParamM = val
	$$ = io
    }
|   EF_CONSTRUCTION equal_opt INTEGRAL
    {
        val, ok := signedIntegral(yylex, $3)
        if !ok { goto ret1 }
	if val <= 0 {
		yylex.Error("EF_CONSTRUCTION should be greater than 0")
		return 1
	}
	io := tree.NewIndexOption()
	io.HnswEfConstruction = val
	$$ = io
     }
|   EF_SEARCH equal_opt INTEGRAL
    {
        val, ok := signedIntegral(yylex, $3)
        if !ok { goto ret1 }
	if val <= 0 {
		yylex.Error("EF_SEARCH should be greater than 0")
		return 1
	}
	io := tree.NewIndexOption()
	io.HnswEfSearch = val
	$$ = io
     }
|   INTERMEDIATE_GRAPH_DEGREE equal_opt INTEGRAL
    {
        val, ok := signedIntegral(yylex, $3)
        if !ok { goto ret1 }
	if val <= 0 {
		yylex.Error("INTERMEDIATE_GRAPH_DEGREE should be greater than 0")
		return 1
	}
	io := tree.NewIndexOption()
	io.IntermediateGraphDegree = val
	$$ = io
     }
|   GRAPH_DEGREE equal_opt INTEGRAL
    {
        val, ok := signedIntegral(yylex, $3)
        if !ok { goto ret1 }
	if val <= 0 {
		yylex.Error("GRAPH_DEGREE should be greater than 0")
		return 1
	}
	io := tree.NewIndexOption()
	io.GraphDegree = val
	$$ = io
     }
|   ITOPK_SIZE equal_opt INTEGRAL
    {
        val, ok := signedIntegral(yylex, $3)
        if !ok { goto ret1 }
        if val <= 0 {
                yylex.Error("GRAPH_DEGREE should be greater than 0")
                return 1
        }
        io := tree.NewIndexOption()
        io.ITopkSize = val
        $$ = io
     }
|   INCLUDE '(' include_decl_name_list ')'
    {
        io := tree.NewIndexOption()
        io.IncludeColumns = $3
        $$ = io
    }
|   QUANTIZATION STRING
    {
        io := tree.NewIndexOption()
        io.Quantization = $2
        $$ = io
    }
|   DISTRIBUTION_MODE STRING
    {
        io := tree.NewIndexOption()
        io.DistributionMode = $2
        $$ = io
    }
|   BITS_PER_CODE equal_opt INTEGRAL
    {
        val, ok := signedIntegral(yylex, $3)
        if !ok { goto ret1 }
	if val <= 0 {
		yylex.Error("M should be greater than 0")
		return 1
	}
	io := tree.NewIndexOption()
	io.BitsPerCode = val
	$$ = io
    }
|   KMEANS_TRAIN_PERCENT equal_opt INTEGRAL
    {
	val, ok := signedIntegral(yylex, $3)
	if !ok { goto ret1 }
	if val <= 0 {
		yylex.Error("KMEANS_TRAIN_PERCENT should be greater than 0")
		return 1
	}
	io := tree.NewIndexOption()
	io.KmeansTrainPercent = val
	$$ = io
    }
|   QUANTIZER_TRAIN_LIMIT equal_opt INTEGRAL
    {
	val, ok := signedIntegral(yylex, $3)
	if !ok { goto ret1 }
	if val <= 0 {
		yylex.Error("QUANTIZER_TRAIN_LIMIT should be greater than 0")
		return 1
	}
	io := tree.NewIndexOption()
	io.QuantizerTrainLimit = val
	$$ = io
    }
|   KMEANS_MAX_ITERATION equal_opt INTEGRAL
    {
	val, ok := signedIntegral(yylex, $3)
	if !ok { goto ret1 }
	if val <= 0 {
		yylex.Error("KMEANS_MAX_ITERATION should be greater than 0")
		return 1
	}
	io := tree.NewIndexOption()
	io.KmeansMaxIteration = val
	$$ = io
    }
|   MAX_INDEX_CAPACITY equal_opt INTEGRAL
    {
	val, ok := signedIntegral(yylex, $3)
	if !ok { goto ret1 }
	if val <= 0 {
		yylex.Error("MAX_INDEX_CAPACITY should be greater than 0")
		return 1
	}
	io := tree.NewIndexOption()
	io.MaxIndexCapacity = val
	$$ = io
    }
|   MAX_BAD_RECORDS equal_opt INTEGRAL
    {
	val, ok := signedIntegral(yylex, $3)
	if !ok { goto ret1 }
	if val < 0 {
		yylex.Error("MAX_BAD_RECORDS should not be negative")
		return 1
	}
	io := tree.NewIndexOption()
	io.MaxBadRecords = val
	io.MaxBadRecordsSet = true
	$$ = io
    }
|   MAX_POSTINGS_CAPACITY equal_opt INTEGRAL
    {
	val, ok := signedIntegral(yylex, $3)
	if !ok { goto ret1 }
	if val <= 0 {
		yylex.Error("MAX_POSTINGS_CAPACITY should be greater than 0")
		return 1
	}
	io := tree.NewIndexOption()
	io.MaxPostingsCapacity = val
	$$ = io
    }
|   POSITION_FREE '=' TRUE
    {
	io := tree.NewIndexOption()
	io.PositionFree = true
	io.PositionFreeSet = true
	$$ = io
    }
|   POSITION_FREE '=' FALSE
    {
	io := tree.NewIndexOption()
	io.PositionFree = false
	io.PositionFreeSet = true
	$$ = io
    }
|   TOKEN_FILTER equal_opt STRING
    {
	io := tree.NewIndexOption()
	parts := strings.Split($3, ",")
	names := make([]string, 0, len(parts))
	for _, p := range parts {
		if n := strings.TrimSpace(p); n != "" {
			names = append(names, n)
		}
	}
	io.TokenFilters = names
	$$ = io
    }
|    ASYNC
     {
	io := tree.NewIndexOption()
	io.Async = true
	$$ = io
     }
|    FORCE_SYNC
     {
	io := tree.NewIndexOption()
	io.ForceSync = true
	$$ = io
     }
|    MERGE
     {
	io := tree.NewIndexOption()
	io.Merge = true
	$$ = io
     }
|    AUTO_UPDATE '=' TRUE
     {
	io := tree.NewIndexOption()
	io.AutoUpdate = true
	$$ = io
     }
|    AUTO_UPDATE '=' FALSE
     {
	io := tree.NewIndexOption()
	io.AutoUpdate = false
	$$ = io
     }
|    DAY equal_opt INTEGRAL
     {
        val, ok := signedIntegral(yylex, $3)
        if !ok { goto ret1 }
	if val < 0 {
		yylex.Error("DAY should be greater than or equal to 0")
		return 1
	}
	io := tree.NewIndexOption()
	io.Day = val
	$$ = io
     }
|    HOUR equal_opt INTEGRAL
     {
        val, ok := signedIntegral(yylex, $3)
        if !ok { goto ret1 }
	if val < 0 || val > 23 {
		yylex.Error("HOUR should be between 0 and 23")
		return 1
	}
	io := tree.NewIndexOption()
	io.Hour = val
	$$ = io
     }
|    SECOND equal_opt INTEGRAL
     {
        val, ok := signedIntegral(yylex, $3)
        if !ok { goto ret1 }
	if val < 0 {
		yylex.Error("SECOND should be greater than or equal to 0")
		return 1
	}
	io := tree.NewIndexOption()
	io.Second = val
	$$ = io
     }


index_column_list:
    index_column
    {
        $$ = []*tree.KeyPart{$1}
    }
|   index_column_list ',' index_column
    {
        $$ = append($1, $3)
    }

index_column:
    column_name length_opt asc_desc_opt
    {
        // Order is parsed but just ignored as MySQL dtree.
        var ColName = $1
        var Length = int($2)
        var Direction = $3
        var Expr tree.Expr
        $$ = tree.NewKeyPart(
            ColName,
            Length, 
            Direction,
            Expr,
        )
    }
|   END length_opt asc_desc_opt {
        yylex.(*Lexer).markDigestToken($<pos>1, ID)
        // A bare END column name is already accepted at declaration sites
        // (column_def) and by inline primary keys; extend the same name
        // resolution to the unambiguous table-level key position. END stays a block terminator everywhere else.
        var ColName = tree.NewUnresolvedName(tree.NewCStr($1, 1))
        var Length = int($2)
        var Direction = $3
        var Expr tree.Expr
        $$ = tree.NewKeyPart(
            ColName,
            Length,
            Direction,
            Expr,
        )
    }
|   '(' expression ')' asc_desc_opt
    {
        var ColName *tree.UnresolvedName
        var Length int
        var Expr = $2
        var Direction = $4
        $$ = tree.NewKeyPart(
            ColName,
            Length,
            Direction,
            Expr,
        )
    }

using_opt:
    {
        $$ = tree.INDEX_TYPE_INVALID
    }
|   using_type
    {
        $$ = $1
    }

using_type:
    USING BTREE
    {
        $$ = tree.INDEX_TYPE_BTREE
    }
|   USING IVFFLAT
    {
	$$ = tree.INDEX_TYPE_IVFFLAT
    }
|   USING HNSW
    {
	$$ = tree.INDEX_TYPE_HNSW
    }
|   USING IVFPQ
    {
	$$ = tree.INDEX_TYPE_IVFPQ
    }
|   USING CAGRA
    {
	$$ = tree.INDEX_TYPE_CAGRA
    }
|   USING MASTER
    {
	$$ = tree.INDEX_TYPE_MASTER
    }
|   USING HASH
    {
        $$ = tree.INDEX_TYPE_HASH
    }
|   USING RTREE
    {
        $$ = tree.INDEX_TYPE_RTREE
    }
|   USING BSI
    {
        $$ = tree.INDEX_TYPE_BSI
    }

create_database_stmt:
    CREATE database_or_schema not_exists_opt db_name subscription_opt create_option_list_opt
    {
        var IfNotExists = $3
        var Name = tree.Identifier($4)
        var SubscriptionOption = $5
        var CreateOptions = $6
        $$ = tree.NewCreateDatabase(
            IfNotExists,
            Name,
            SubscriptionOption,
            CreateOptions,
        )
    }
// CREATE comment_opt database_or_schema comment_opt not_exists_opt ident
|   CREATE database_or_schema not_exists_opt db_name CLONE db_name table_snapshot_opt to_account_opt
    {
    	var t = tree.NewCloneDatabase()
		t.IfNotExists = $3
    	t.DstDatabase = tree.Identifier($4)
    	t.SrcDatabase = tree.Identifier($6)
    	t.AtTsExpr = $7
    	t.ToAccountOpt = $8
    	$$ = t
    }
|   CREATE database_or_schema not_exists_opt db_name FROM STRING ident PUBLICATION ident sync_interval_opt
    {
        var DbName = tree.Identifier($4)
        var FromUri = $6
        var SubscriptionAccountName = $7.Compare()
        var PubName = tree.Identifier($9.Compare())
        var SyncInterval = $10
        $$ = tree.NewCreateSubscription(
            true,  // isDatabase
            DbName,
            "",
            FromUri,
            SubscriptionAccountName,
            PubName,
            SyncInterval,
        )
    }

subscription_opt:
    {
	$$ = nil
    }
|   FROM account_name PUBLICATION ident
    {
        var From = tree.Identifier($2)
        var Publication = tree.Identifier($4.Compare())
   	    $$ = tree.NewSubscriptionOption(From, Publication)
    }

database_or_schema:
    DATABASE
|   SCHEMA

not_exists_opt:
    {
        $$ = false
    }
|   IF NOT EXISTS
    {
        $$ = true
    }
|   IF HIGH_NOT EXISTS
    {
        $$ = true
    }

internal_opt:
    {
        $$ = false
    }
|   INTERNAL
    {
        $$ = true
    }

create_option_list_opt:
    {
        $$ = nil
    }
|   create_option_list
    {
        $$ = $1
    }

create_option_list:
    create_option
    {
        $$ = []tree.CreateOption{$1}
    }
|   create_option_list create_option
    {
        $$ = append($1, $2)
    }

create_option:
    default_opt charset_keyword equal_opt charset_name
    {
        var IsDefault = $1
        var Charset = $4
        $$ = tree.NewCreateOptionCharset(
            IsDefault,
            Charset,
        )
    }
|   default_opt COLLATE equal_opt collate_name
    {
        var IsDefault = $1
        var Collate = $4
        $$ = tree.NewCreateOptionCollate(
            IsDefault, 
            Collate,
        )
    }
|   default_opt ENCRYPTION equal_opt STRING
    {
        var Encrypt = $4
        $$ = tree.NewCreateOptionEncryption(Encrypt)
    }

default_opt:
    {
        $$ = false
    }
|   DEFAULT
    {
        $$ = true
    }

pause_daemon_task_stmt:
    PAUSE DAEMON TASK INTEGRAL
    {
        var taskID uint64
        switch v := $4.(type) {
        case uint64:
    	    taskID = v
        case int64:
    	    taskID = uint64(v)
        default:
    	    yylex.Error("parse integral fail")
    	    goto ret1
        }
        $$ = &tree.PauseDaemonTask{
            TaskID: taskID,
        }
    }

cancel_daemon_task_stmt:
    CANCEL DAEMON TASK INTEGRAL
    {
        var taskID uint64
        switch v := $4.(type) {
        case uint64:
    	    taskID = v
        case int64:
    	    taskID = uint64(v)
        default:
    	    yylex.Error("parse integral fail")
    	    goto ret1
        }
        $$ = &tree.CancelDaemonTask{
            TaskID: taskID,
        }
    }

resume_daemon_task_stmt:
    RESUME DAEMON TASK INTEGRAL
    {
        var taskID uint64
        switch v := $4.(type) {
        case uint64:
    	    taskID = v
        case int64:
    	    taskID = uint64(v)
        default:
    	    yylex.Error("parse integral fail")
    	    goto ret1
        }
        $$ = &tree.ResumeDaemonTask{
            TaskID: taskID,
        }
    }

replace_opt:
    {
        $$ = false
    }
|   OR REPLACE
    {
        $$ = true
    }

branch_stmt:
    DATA BRANCH CREATE TABLE table_name FROM table_name to_account_opt
    {
    	t := tree.NewDataBranchCreateTable()
    	t.CreateTable.Table = *$5
        t.CreateTable.LikeTableName = *$7
        t.CreateTable.IsAsLike = true
        t.SrcTable = *$7
        t.ToAccountOpt = $8
        $$ = t
    }
|   DATA BRANCH CREATE DATABASE db_name FROM db_name table_snapshot_opt to_account_opt
    {
    	t := tree.NewDataBranchCreateDatabase()
        t.DstDatabase = tree.Identifier($5)
        t.SrcDatabase = tree.Identifier($7)
        t.AtTsExpr = $8
        t.ToAccountOpt = $9
        $$ = t
    }
|   DATA BRANCH DELETE TABLE table_name
    {
    	t := tree.NewDataBranchDeleteTable()
    	t.TableName = *$5
    	$$ = t
    }
|   DATA BRANCH DELETE DATABASE db_name
    {
	t := tree.NewDataBranchDeleteDatabase()
	t.DatabaseName = tree.Identifier($5)
	$$ = t
    }
|   DATA BRANCH DIFF table_name AGAINST table_name diff_columns_opt diff_output_opt
    {
    	t := tree.NewDataBranchDiff()
    	t.TargetTable = *$4
    	t.BaseTable = *$6
    	t.Columns = $7
    	t.OutputOpt = $8
    	$$ = t
    }
|   DATA BRANCH MERGE table_name INTO table_name conflict_opt
    {
    	t := tree.NewDataBranchMerge()
    	t.SrcTable = *$4
    	t.DstTable = *$6
    	t.ConflictOpt = $7
    	$$ = t
    }
|   DATA BRANCH PICK table_name INTO table_name pick_keys_clause conflict_opt
    {
    	t := tree.NewDataBranchPick()
    	t.SrcTable = *$4
    	t.DstTable = *$6
    	t.Keys = $7
    	t.ConflictOpt = $8
    	$$ = t
    }
|   DATA BRANCH PICK table_name INTO table_name BETWEEN SNAPSHOT ident AND ident conflict_opt
    {
    	t := tree.NewDataBranchPick()
    	t.SrcTable = *$4
    	t.DstTable = *$6
    	t.BetweenFrom = yylex.(*Lexer).GetDbOrTblName($9.Origin())
    	t.BetweenTo = yylex.(*Lexer).GetDbOrTblName($11.Origin())
    	t.ConflictOpt = $12
    	$$ = t
    }
|   DATA BRANCH PICK table_name INTO table_name BETWEEN SNAPSHOT STRING AND STRING conflict_opt {
        yylex.(*Lexer).markDigestNames($<pos>9, $<pos>11)
    	t := tree.NewDataBranchPick()
    	t.SrcTable = *$4
    	t.DstTable = *$6
    	t.BetweenFrom = $9
    	t.BetweenTo = $11
    	t.ConflictOpt = $12
    	$$ = t
    }
|   DATA BRANCH PICK table_name INTO table_name BETWEEN SNAPSHOT ident AND ident pick_keys_clause conflict_opt
    {
    	t := tree.NewDataBranchPick()
    	t.SrcTable = *$4
    	t.DstTable = *$6
    	t.BetweenFrom = yylex.(*Lexer).GetDbOrTblName($9.Origin())
    	t.BetweenTo = yylex.(*Lexer).GetDbOrTblName($11.Origin())
    	t.Keys = $12
    	t.ConflictOpt = $13
    	$$ = t
    }
|   DATA BRANCH PICK table_name INTO table_name BETWEEN SNAPSHOT STRING AND STRING pick_keys_clause conflict_opt {
        yylex.(*Lexer).markDigestNames($<pos>9, $<pos>11)
    	t := tree.NewDataBranchPick()
    	t.SrcTable = *$4
    	t.DstTable = *$6
    	t.BetweenFrom = $9
    	t.BetweenTo = $11
    	t.Keys = $12
    	t.ConflictOpt = $13
    	$$ = t
    }

diff_columns_opt:
    {
        $$ = nil
    }
|   COLUMNS '(' column_list ')'
    {
        $$ = $3
    }

diff_output_opt:
    {
       $$ = nil
    }
    | OUTPUT AS table_name
    {
        $$ = &tree.DiffOutputOpt {
            As: *$3,
        }
    }
    | OUTPUT FILE STRING
    {
        $$ = &tree.DiffOutputOpt {
            DirPath: $3,
        }
    }
    | OUTPUT LIMIT INTEGRAL
    {
        x, errStr := util.GetInt64($3); if errStr != "" { yylex.Error("OUTPUT LIMIT is out of range"); goto ret1 }
    	$$ = &tree.DiffOutputOpt {
           Limit: &x,
        }
    }
    | OUTPUT COUNT
    {
    	$$ = &tree.DiffOutputOpt {
           Count: true,
        }
    }
    | OUTPUT SUMMARY
    {
    	$$ = &tree.DiffOutputOpt {
           Summary: true,
        }
    }

conflict_opt:
     %prec EMPTY
     {
     	$$ = nil
     }
     | WHEN CONFLICT CONFLICT_FAIL
     {
     	$$ = &tree.ConflictOpt {
             Opt: tree.CONFLICT_FAIL,
     	}
     }
    | WHEN CONFLICT CONFLICT_SKIP
    {
     	$$ = &tree.ConflictOpt {
             Opt: tree.CONFLICT_SKIP,
     	}
    }
    | WHEN CONFLICT CONFLICT_ACCEPT
    {
    	$$ = &tree.ConflictOpt {
            Opt: tree.CONFLICT_ACCEPT,
    	}
    }

pick_keys_clause:
    KEYS '(' expression_list ')'
    {
    	$$ = &tree.PickKeys{
    	    Type:     tree.PickKeysValues,
    	    KeyExprs: $3,
    	}
    }
|   KEYS '(' select_no_parens ')'
    {
    	$$ = &tree.PickKeys{
    	    Type:   tree.PickKeysSubquery,
    	    Select: $3,
    	}
    }

to_account_opt:
    /* empty */
    {
    	$$ = nil
    }
    | TO ACCOUNT ident
    {
    	$$ = &tree.ToAccountOpt {
    	    AccountName: tree.Identifier($3.Compare()),
    	}
    }

copy_grants_opt:
    /* empty */
    {
        $$ = false
    }
    | COPY GRANTS
    {
        $$ = true
    }

ctas_conflict_opt:
    /* empty */ { $$ = "" }
    | IGNORE { $$ = "ignore" }
    | REPLACE { $$ = "replace" }

ctas_conflict_required:
    IGNORE { $$ = "ignore" }
    | REPLACE { $$ = "replace" }

create_table_stmt:
    CREATE temporary_opt TABLE not_exists_opt table_name '(' table_elem_list_opt ')' table_option_list_opt partition_by_opt cluster_by_opt
    {
        t := tree.NewCreateTable()
        t.Temporary = $2
        t.IfNotExists = $4
        t.Table = *$5
        t.Defs = $7
        t.Options = $9
        t.PartitionOption =$10
        t.ClusterByOption =$11
        $$ = t
    }
|   CREATE EXTERNAL TABLE not_exists_opt table_name FROM HIVE CATALOG ident DATABASE ident TABLE ident
    {
        t := tree.NewCreateTable()
        t.IfNotExists = $4
        t.Table = *$5
        t.Param = &tree.ExternParam{ExParamConst:tree.ExParamConst{HiveTable:&tree.HiveTableRef{Catalog:$9.Compare(), Database:$11.Compare(), Table:$13.Compare()}}}
        $$ = t
    }
|   CREATE EXTERNAL TABLE not_exists_opt table_name '(' table_elem_list_opt ')' load_param_opt_2
    {
        t := tree.NewCreateTable()
        t.IfNotExists = $4
        t.Table = *$5
        t.Defs = $7
        t.Param = $9
        $$ = t
    }
|   CREATE EXTERNAL TABLE not_exists_opt table_name '(' table_elem_list_opt ')' iceberg_table_param
    {
        t := tree.NewCreateTable()
        t.IfNotExists = $4
        t.Table = *$5
        t.Defs = $7
        t.IcebergParam = $9
        $$ = t
    }
|   CREATE EXTERNAL TABLE not_exists_opt table_name '(' table_elem_list_opt ')' mongodb_table_param
    {
        t := tree.NewCreateTable()
        t.IfNotExists = $4
        t.Table = *$5
        t.Defs = $7
        t.MongoDBParam = $9
        $$ = t
    }
|   CREATE EXTERNAL TABLE not_exists_opt table_name '(' table_elem_list_opt ')' datastream_table_param
    {
        t := tree.NewCreateTable()
        t.IfNotExists = $4
        t.Table = *$5
        t.Defs = $7
        t.DataStreamParam = $9
        $$ = t
    }
|   CREATE EXTERNAL TABLE not_exists_opt table_name '(' table_elem_list_opt ')' foreign_table_param
    {
        t := tree.NewCreateTable()
        t.IfNotExists = $4
        t.Table = *$5
        t.Defs = $7
        t.ForeignParam = $9
        $$ = t
    }
|   CREATE EXTERNAL TABLE not_exists_opt table_name '(' table_elem_list_opt ')' kafka_table_param
    {
        t := tree.NewCreateTable()
        t.IfNotExists = $4
        t.Table = *$5
        t.Defs = $7
        t.KafkaParam = $9
        $$ = t
    }
|   CREATE EXTERNAL TABLE not_exists_opt table_name iceberg_table_param
    {
        t := tree.NewCreateTable()
        t.IfNotExists = $4
        t.Table = *$5
        t.IcebergParam = $6
        $$ = t
    }
|   CREATE CLUSTER TABLE not_exists_opt table_name '(' table_elem_list_opt ')' table_option_list_opt partition_by_opt cluster_by_opt
    {
        t := tree.NewCreateTable()
        t.IsClusterTable = true
        t.IfNotExists = $4
        t.Table = *$5
        t.Defs = $7
        t.Options = $9
        t.PartitionOption = $10
        t.ClusterByOption = $11
        $$ = t
    }
|   CREATE temporary_opt TABLE not_exists_opt table_name ctas_select_stmt
    {
        if intoErr := tree.ValidateSelectIntoNotAllowed($6); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        t := tree.NewCreateTable()
        t.IsAsSelect = true
        t.Temporary = $2
        t.IfNotExists = $4
        t.Table = *$5
        t.AsSource = $6
        $$ = t
    }
|   CREATE temporary_opt TABLE not_exists_opt table_name '(' table_elem_list_opt ')' ctas_select_stmt
    {
        if intoErr := tree.ValidateSelectIntoNotAllowed($9); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        t := tree.NewCreateTable()
        t.IsAsSelect = true
        t.Temporary = $2
        t.IfNotExists = $4
        t.Table = *$5
        t.Defs = $7
        t.AsSource = $9
        $$ = t
    }
|   CREATE temporary_opt TABLE not_exists_opt table_name ctas_conflict_required ctas_select_stmt
    {
        if intoErr := tree.ValidateSelectIntoNotAllowed($7); intoErr != "" { yylex.Error(intoErr); goto ret1 }
        t := tree.NewCreateTable(); t.IsAsSelect = true; t.Temporary = $2; t.IfNotExists = $4; t.Table = *$5; t.CTASConflict = $6; t.AsSource = $7; $$ = t
    }
|   CREATE temporary_opt TABLE not_exists_opt table_name '(' table_elem_list_opt ')' ctas_conflict_required ctas_select_stmt
    {
        if intoErr := tree.ValidateSelectIntoNotAllowed($10); intoErr != "" { yylex.Error(intoErr); goto ret1 }
        t := tree.NewCreateTable(); t.IsAsSelect = true; t.Temporary = $2; t.IfNotExists = $4; t.Table = *$5; t.Defs = $7; t.CTASConflict = $9; t.AsSource = $10; $$ = t
    }
|   CREATE temporary_opt TABLE not_exists_opt table_name ctas_conflict_opt AS ctas_select_stmt
    {
        if intoErr := tree.ValidateSelectIntoNotAllowed($8); intoErr != "" { yylex.Error(intoErr); goto ret1 }
        t := tree.NewCreateTable(); t.IsAsSelect = true; t.Temporary = $2; t.IfNotExists = $4; t.Table = *$5; t.CTASConflict = $6; t.AsSource = $8; $$ = t
    }
|   CREATE temporary_opt TABLE not_exists_opt table_name '(' table_elem_list_opt ')' ctas_conflict_opt AS ctas_select_stmt
    {
        if intoErr := tree.ValidateSelectIntoNotAllowed($11); intoErr != "" { yylex.Error(intoErr); goto ret1 }
        t := tree.NewCreateTable(); t.IsAsSelect = true; t.Temporary = $2; t.IfNotExists = $4; t.Table = *$5; t.Defs = $7; t.CTASConflict = $9; t.AsSource = $11; $$ = t
    }
// MySQL orders table options before [IGNORE|REPLACE] [AS] query_expression
// (options after the query stay rejected). The option list is the non-empty
// table_option_list so an empty list can never compete with '(' (#32542).
|   CREATE temporary_opt TABLE not_exists_opt table_name table_option_list ctas_select_stmt
    {
        if intoErr := tree.ValidateSelectIntoNotAllowed($7); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        t := tree.NewCreateTable()
        t.IsAsSelect = true
        t.Temporary = $2
        t.IfNotExists = $4
        t.Table = *$5
        t.Options = $6
        t.AsSource = $7
        $$ = t
    }
|   CREATE temporary_opt TABLE not_exists_opt table_name '(' table_elem_list_opt ')' table_option_list ctas_select_stmt
    {
        if intoErr := tree.ValidateSelectIntoNotAllowed($10); intoErr != "" {
            yylex.Error(intoErr)
            goto ret1
        }
        t := tree.NewCreateTable()
        t.IsAsSelect = true
        t.Temporary = $2
        t.IfNotExists = $4
        t.Table = *$5
        t.Defs = $7
        t.Options = $9
        t.AsSource = $10
        $$ = t
    }
|   CREATE temporary_opt TABLE not_exists_opt table_name table_option_list ctas_conflict_required ctas_select_stmt
    {
        if intoErr := tree.ValidateSelectIntoNotAllowed($8); intoErr != "" { yylex.Error(intoErr); goto ret1 }
        t := tree.NewCreateTable(); t.IsAsSelect = true; t.Temporary = $2; t.IfNotExists = $4; t.Table = *$5; t.Options = $6; t.CTASConflict = $7; t.AsSource = $8; $$ = t
    }
|   CREATE temporary_opt TABLE not_exists_opt table_name '(' table_elem_list_opt ')' table_option_list ctas_conflict_required ctas_select_stmt
    {
        if intoErr := tree.ValidateSelectIntoNotAllowed($11); intoErr != "" { yylex.Error(intoErr); goto ret1 }
        t := tree.NewCreateTable(); t.IsAsSelect = true; t.Temporary = $2; t.IfNotExists = $4; t.Table = *$5; t.Defs = $7; t.Options = $9; t.CTASConflict = $10; t.AsSource = $11; $$ = t
    }
|   CREATE temporary_opt TABLE not_exists_opt table_name table_option_list ctas_conflict_opt AS ctas_select_stmt
    {
        if intoErr := tree.ValidateSelectIntoNotAllowed($9); intoErr != "" { yylex.Error(intoErr); goto ret1 }
        t := tree.NewCreateTable(); t.IsAsSelect = true; t.Temporary = $2; t.IfNotExists = $4; t.Table = *$5; t.Options = $6; t.CTASConflict = $7; t.AsSource = $9; $$ = t
    }
|   CREATE temporary_opt TABLE not_exists_opt table_name '(' table_elem_list_opt ')' table_option_list ctas_conflict_opt AS ctas_select_stmt
    {
        if intoErr := tree.ValidateSelectIntoNotAllowed($12); intoErr != "" { yylex.Error(intoErr); goto ret1 }
        t := tree.NewCreateTable(); t.IsAsSelect = true; t.Temporary = $2; t.IfNotExists = $4; t.Table = *$5; t.Defs = $7; t.Options = $9; t.CTASConflict = $10; t.AsSource = $12; $$ = t
    }
|   CREATE temporary_opt TABLE not_exists_opt table_name LIKE table_name
    {
        t := tree.NewCreateTable()
        t.IsAsLike = true
        t.Temporary = $2
        t.IfNotExists = $4
        t.Table = *$5
        t.LikeTableName = *$7
        $$ = t
    }
|   CREATE temporary_opt TABLE not_exists_opt table_name subscription_opt
    {
        t := tree.NewCreateTable()
        t.Temporary = $2
        t.IfNotExists = $4
        t.Table = *$5
        t.SubscriptionOption = $6
        $$ = t
    }
|   CREATE temporary_opt TABLE not_exists_opt table_name CLONE table_name copy_grants_opt to_account_opt
    {
        t := tree.NewCloneTable()
        t.CreateTable.Temporary = $2
        t.CreateTable.IfNotExists = $4
        t.CreateTable.Table = *$5
        t.CreateTable.LikeTableName = *$7
        t.CreateTable.IsAsLike = true
        t.SrcTable = *$7
        t.CopyGrants = $8
        t.ToAccountOpt = $9
        $$ = t
    }
|   CREATE temporary_opt TABLE not_exists_opt table_name FROM STRING ident PUBLICATION ident sync_interval_opt
    {
        var TableName = $5
        var FromUri = $7
        var SubscriptionAccountName = $8.Compare()
        var PubName = tree.Identifier($10.Compare())
        var SyncInterval = $11
        var TableNameStr = string(TableName.ObjectName)
        var DbName = tree.Identifier("")
        // Extract database name from table name if explicitly specified
        if TableName.ExplicitSchema {
            DbName = TableName.SchemaName
        }
        $$ = tree.NewCreateSubscription(
            false,  // isDatabase
            DbName,
            TableNameStr,
            FromUri,
            SubscriptionAccountName,
            PubName,
            SyncInterval,
        )
    }

load_param_opt_2:
    load_param_opt tail_param_opt
    {
        $$ = $1
        $$.Tail = $2
    }

load_param_opt:
    INFILE STRING
    {
        $$ = &tree.ExternParam{
            ExParamConst: tree.ExParamConst{
                Filepath: $2,
                CompressType: tree.AUTO,
                Format: tree.CSV,
            },
        }
    }
|   INLINE  FORMAT '=' STRING ','  DATA '=' STRING  json_type_opt
    {
        $$ = &tree.ExternParam{
            ExParamConst: tree.ExParamConst{
                ScanType: tree.INLINE,
                Format: strings.ToLower($4),
                Data: $8,
            },
            ExParam:tree.ExParam{
                JsonData:$9,
            },
        }
    }
|   INFILE '{' infile_or_s3_params '}'
    {
        $$ = &tree.ExternParam{
            ExParamConst: tree.ExParamConst{
                Option: $3,
            },
        }
    }
|   URL S3OPTION '{' infile_or_s3_params '}'
    {
        $$ = &tree.ExternParam{
            ExParamConst: tree.ExParamConst{
                ScanType: tree.S3,
                Option: $4,
            },
        }
    }
|   URL STAGEOPTION ident
    {
        $$ = &tree.ExternParam{
            ExParamConst: tree.ExParamConst{
                StageName: tree.Identifier($3.Compare()),
            },
        }
    }

json_type_opt:
    {
        $$ = ""
    }
|    ',' JSONTYPE '=' STRING 
    {
        $$ = $4
    }

infile_or_s3_params:
    infile_or_s3_param
    {
        $$ = $1
    }
|   infile_or_s3_params ',' infile_or_s3_param
    {
        $$ = append($1, $3...)
    }

infile_or_s3_param:
    {
        $$ = []string{}
    }
|   STRING '=' STRING
    {
        $$ = append($$, $1)
        $$ = append($$, $3)
    }

tail_param_opt:
    load_charset load_fields load_lines ignore_lines columns_or_variable_list_opt load_set_spec_opt
    {
        $$ = &tree.TailParameter{
            Charset: $1,
            Fields: $2,
            Lines: $3,
            IgnoredLines: uint64($4),
            ColumnList: $5,
            Assignments: $6,
        }
    }

load_charset:
    {
        $$ = ""
    }
|   charset_keyword charset_name
    {
    	$$ = $2
    }

create_sequence_stmt:
    CREATE SEQUENCE not_exists_opt table_name as_datatype_opt sequence_option_list_opt
    {
        opts := $6
        $$ = tree.NewCreateSequence(
            $4,
            $5,
            $3,
            opts.incrementBy,
            opts.minValue,
            opts.maxValue,
            opts.startWith,
            opts.cycle,
        )
    }
sequence_option_list_opt:
    {
        $$ = &sequenceOptions{}
    }
|   sequence_option_list
    {
        $$ = $1
    }
sequence_option_list:
    sequence_option
    {
        $$ = $1
    }
|   sequence_option_list sequence_option
    {
        if name := $1.merge($2); name != "" {
            yylex.Error("option '" + name + "' used twice in CREATE SEQUENCE")
            goto ret1
        }
        $$ = $1
    }
sequence_option:
    INCREMENT BY INTEGRAL
    {
        $$ = &sequenceOptions{incrementBy: &tree.IncrementByOption{Minus: false, Num: $3}}
    }
|   INCREMENT INTEGRAL
    {
        $$ = &sequenceOptions{incrementBy: &tree.IncrementByOption{Minus: false, Num: $2}}
    }
|   INCREMENT BY '-' INTEGRAL {
        yylex.(*Lexer).markDigestToken($<pos>3, digestNumericSign)
        $$ = &sequenceOptions{incrementBy: &tree.IncrementByOption{Minus: true, Num: $4}}
    }
|   INCREMENT '-' INTEGRAL {
        yylex.(*Lexer).markDigestToken($<pos>2, digestNumericSign)
        $$ = &sequenceOptions{incrementBy: &tree.IncrementByOption{Minus: true, Num: $3}}
    }
|   MINVALUE INTEGRAL
    {
        $$ = &sequenceOptions{minValue: &tree.MinValueOption{Minus: false, Num: $2}}
    }
|   MINVALUE '-' INTEGRAL {
        yylex.(*Lexer).markDigestToken($<pos>2, digestNumericSign)
        $$ = &sequenceOptions{minValue: &tree.MinValueOption{Minus: true, Num: $3}}
    }
|   MAXVALUE INTEGRAL
    {
        $$ = &sequenceOptions{maxValue: &tree.MaxValueOption{Minus: false, Num: $2}}
    }
|   MAXVALUE '-' INTEGRAL {
        yylex.(*Lexer).markDigestToken($<pos>2, digestNumericSign)
        $$ = &sequenceOptions{maxValue: &tree.MaxValueOption{Minus: true, Num: $3}}
    }
|   START WITH INTEGRAL
    {
        $$ = &sequenceOptions{startWith: &tree.StartWithOption{Minus: false, Num: $3}}
    }
|   START INTEGRAL
    {
        $$ = &sequenceOptions{startWith: &tree.StartWithOption{Minus: false, Num: $2}}
    }
|   START WITH '-' INTEGRAL {
        yylex.(*Lexer).markDigestToken($<pos>3, digestNumericSign)
        $$ = &sequenceOptions{startWith: &tree.StartWithOption{Minus: true, Num: $4}}
    }
|   START '-' INTEGRAL {
        yylex.(*Lexer).markDigestToken($<pos>2, digestNumericSign)
        $$ = &sequenceOptions{startWith: &tree.StartWithOption{Minus: true, Num: $3}}
    }
|   NO CYCLE
    {
        $$ = &sequenceOptions{cycle: false, cycleSet: true}
    }
|   CYCLE
    {
        $$ = &sequenceOptions{cycle: true, cycleSet: true}
    }
as_datatype_opt:
    {
        locale := ""
        fstr := "bigint"
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.IntFamily,
                FamilyString: fstr,
                Width:  64,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_LONGLONG),
            },
        }
    }
|   AS column_type
    {
        $$ = $2
    }
alter_as_datatype_opt:
    {
        $$ = nil
    }
|   AS column_type
    {
        $$ = &tree.TypeOption{
            Type: $2,
        }
    }
increment_by_opt:
    {
        $$ = nil
    }
|   INCREMENT BY INTEGRAL
    {
        $$ = &tree.IncrementByOption{
            Minus: false,
            Num: $3,
        }
    }
|   INCREMENT INTEGRAL
    {
        $$ = &tree.IncrementByOption{
            Minus: false,
            Num: $2,
        }
    }
|   INCREMENT BY '-' INTEGRAL {
        yylex.(*Lexer).markDigestToken($<pos>3, digestNumericSign)
        $$ = &tree.IncrementByOption{
            Minus: true,
            Num: $4,
        }
    }
|   INCREMENT '-' INTEGRAL {
        yylex.(*Lexer).markDigestToken($<pos>2, digestNumericSign)
        $$ = &tree.IncrementByOption {
            Minus: true,
            Num: $3,
        }
    }
min_value_opt:
    {
        $$ = nil
    }
|   MINVALUE INTEGRAL
    {
        $$ = &tree.MinValueOption{
            Minus: false,
            Num: $2,
        }
    }
|   MINVALUE '-' INTEGRAL {
        yylex.(*Lexer).markDigestToken($<pos>2, digestNumericSign)
        $$ = &tree.MinValueOption{
            Minus: true,
            Num: $3,
        }
    }
max_value_opt:
    {
        $$ = nil
    }
|   MAXVALUE INTEGRAL
    {
        $$ = &tree.MaxValueOption{
            Minus: false,
            Num: $2,
        }
    }
|   MAXVALUE '-' INTEGRAL {
        yylex.(*Lexer).markDigestToken($<pos>2, digestNumericSign)
        $$ = &tree.MaxValueOption{
            Minus: true,
            Num: $3,
        }
    }
alter_cycle_opt:
    {
        $$ = nil
    }
|   NO CYCLE
    {
        $$ = &tree.CycleOption{
            Cycle: false,
        }
    }
|   CYCLE
    {
        $$ = &tree.CycleOption{
            Cycle: true,
        }
    }
start_with_opt:
    {
        $$ = nil
    }
|   START WITH INTEGRAL
    {
        $$ = &tree.StartWithOption{
            Minus: false,
            Num: $3,
        }
    }
|   START INTEGRAL
    {
        $$ = &tree.StartWithOption{
            Minus:  false,
            Num: $2,
        }
    }
|   START WITH '-' INTEGRAL {
        yylex.(*Lexer).markDigestToken($<pos>3, digestNumericSign)
        $$ = &tree.StartWithOption{
            Minus: true,
            Num: $4,
        }
    }
|   START '-' INTEGRAL {
        yylex.(*Lexer).markDigestToken($<pos>2, digestNumericSign)
        $$ = &tree.StartWithOption{
            Minus: true,
            Num: $3,
        }
    }
temporary_opt:
    {
        $$ = false
    }
|   TEMPORARY
    {
        $$ = true
    }

drop_table_opt:
    {
        $$ = true
    }
|   RESTRICT
    {
        $$ = true
    }
|   CASCADE
    {
        $$ = true
    }

partition_by_opt:
    {
        $$ = nil
    }
|   PARTITION BY partition_method partition_num_opt sub_partition_opt partition_list_opt
    {
        $3.Num = uint64($4)
        var PartBy = $3
        var SubPartBy = $5
        var Partitions = $6
        $$ = tree.NewPartitionOption(
            PartBy,
            SubPartBy,
            Partitions,
        )
    }

cluster_by_opt:
    {
        $$ = nil
    }
|   CLUSTER BY column_decl_name
    {
        var ColumnList = []*tree.UnresolvedName{$3}
        $$ = tree.NewClusterByOption(
            ColumnList,
        )

    }
    | CLUSTER BY '(' cluster_decl_name_list ')'
    {
        var ColumnList = $4
        $$ = tree.NewClusterByOption(
            ColumnList,
        )
    }

// partition_column_name_list is confined to the PARTITION BY name lists of
// KEY, RANGE COLUMNS and LIST COLUMNS: it accepts the same declaration
// identifier rule (including the unquoted END column) without widening the
// shared column_name_list used by privilege/INCLUDE contexts.
partition_column_name_list:
    column_decl_name
    {
        $$ = []*tree.UnresolvedName{$1}
    }
|   partition_column_name_list ',' column_decl_name
    {
        $$ = append($1, $3)
    }

// include_decl_name_list is confined to the index INCLUDE option: it
// accepts the same declaration identifier rule (including the unquoted
// END column this compatibility work admits at its true column-reference
// positions) without widening the shared column_name_list used by
// privilege contexts.
include_decl_name_list:
    column_decl_name
    {
        $$ = []*tree.UnresolvedName{$1}
    }
|   include_decl_name_list ',' column_decl_name
    {
        $$ = append($1, $3)
    }

// cluster_decl_name_list is confined to CLUSTER BY: it accepts the same
// declaration identifier rule (including the unquoted END column) without
// widening the shared column_name_list used by privilege/INCLUDE contexts.
cluster_decl_name_list:
    column_decl_name
    {
        $$ = []*tree.UnresolvedName{$1}
    }
|   cluster_decl_name_list ',' column_decl_name
    {
        $$ = append($1, $3)
    }

sub_partition_opt:
    {
        $$ = nil
    }
|   SUBPARTITION BY sub_partition_method sub_partition_num_opt
    {
        var IsSubPartition = true
        var PType = $3.PType
        var Num = uint64($4)
        $3.PType = nil
        $3.Free()
        $$ = tree.NewPartitionBy2(
            IsSubPartition,
            PType,
            Num,
        )
    }

partition_list_opt:
    {
        $$ = nil
    }
|   '(' partition_list ')'
    {
        $$ = $2
    }

partition_list:
    partition
    {
        $$ = []*tree.Partition{$1}
    }
|   partition_list ',' partition
    {
        $$ = append($1, $3)
    }

partition:
    PARTITION ident values_opt sub_partition_list_opt
    {
        var Name = tree.Identifier($2.Compare())
        var Values = $3
        var Options []tree.TableOption
        var Subs = $4
        $$ = tree.NewPartition(
            Name,
            Values,
            Options,
            Subs,
        )
    }
|   PARTITION ident values_opt partition_option_list sub_partition_list_opt
    {
        var Name = tree.Identifier($2.Compare())
        var Values = $3
        var Options = $4
        var Subs = $5
        $$ = tree.NewPartition(
            Name,
            Values,
            Options,
            Subs,
        )
    }

sub_partition_list_opt:
    {
        $$ = nil
    }
|   '(' sub_partition_list ')'
    {
        $$ = $2
    }

sub_partition_list:
    sub_partition
    {
        $$ = []*tree.SubPartition{$1}
    }
|   sub_partition_list ',' sub_partition
    {
        $$ = append($1, $3)
    }

sub_partition:
    SUBPARTITION ident
    {
        var Name = tree.Identifier($2.Compare())
        var Options []tree.TableOption
        $$ = tree.NewSubPartition(
            Name,
            Options,
        )
    }
|   SUBPARTITION ident partition_option_list
    {
        var Name = tree.Identifier($2.Compare())
        var Options = $3
        $$ = tree.NewSubPartition(
            Name,
            Options,
        )
    }

partition_option_list:
    partition_table_option
    {
        $$ = []tree.TableOption{$1}
    }
|   partition_option_list partition_table_option
    {
        $$ = append($1, $2)
    }

partition_table_option:
    table_option
    {
        if option, ok := $1.(*tree.TableOptionAutoIDCache); ok {
            option.Free()
            yylex.Error("AUTO_ID_CACHE is a table option, not a partition or subpartition option")
            goto ret1
        }
        $$ = $1
    }

values_opt:
    {
        $$ = nil
    }
|   VALUES LESS THAN MAXVALUE
    {
        expr := tree.NewMaxValue()
        var valueList = tree.Exprs{expr}
        $$ = tree.NewValuesLessThan(valueList)
    }
|   VALUES LESS THAN '(' value_expression_list ')'
    {
        var valueList = $5
        $$ = tree.NewValuesLessThan(valueList)
    }
|   VALUES IN '(' value_expression_list ')'
    {
        var valueList = $4
        $$ = tree.NewValuesIn(
            valueList,
        )
    }

sub_partition_num_opt:
    {
        $$ = 0
    }
|   SUBPARTITIONS INTEGRAL
    {
        res, ok := signedIntegral(yylex, $2)
        if !ok { goto ret1 }
        if res == 0 {
            yylex.Error("partitions can not be 0")
            goto ret1
        }
        $$ = res
    }

partition_num_opt:
    {
        $$ = 0
    }
|   PARTITIONS INTEGRAL
    {
        res, ok := signedIntegral(yylex, $2)
        if !ok { goto ret1 }
        if res == 0 {
            yylex.Error("partitions can not be 0")
            goto ret1
        }
        $$ = res
    }

partition_method:
    RANGE '(' bit_expr ')'
    {
        rangeTyp := tree.NewRangeType()
        rangeTyp.Expr = $3
        $$ = tree.NewPartitionBy(
            rangeTyp,
        )
    }
|   RANGE fields_or_columns '(' partition_column_name_list ')'
    {
        rangeTyp := tree.NewRangeType()
        rangeTyp.ColumnList = $4
        $$ = tree.NewPartitionBy(
            rangeTyp,
        )
    }
|   LIST '(' bit_expr ')'
    {
        listTyp := tree.NewListType()
        listTyp.Expr = $3
        $$ = tree.NewPartitionBy(
            listTyp,
        )
    }
|   LIST fields_or_columns '(' partition_column_name_list ')'
    {
        listTyp := tree.NewListType()
        listTyp.ColumnList = $4
        $$ = tree.NewPartitionBy(
            listTyp,
        )
    }
|   sub_partition_method

sub_partition_method:
    linear_opt KEY algorithm_opt '(' ')'
    {
        keyTyp := tree.NewKeyType()
        keyTyp.Linear = $1
        keyTyp.Algorithm = $3
        $$ = tree.NewPartitionBy(
            keyTyp,
        )
    }
|   linear_opt KEY algorithm_opt '(' partition_column_name_list ')'
    {
        keyTyp := tree.NewKeyType()
        keyTyp.Linear = $1
        keyTyp.Algorithm = $3
        keyTyp.ColumnList = $5
        $$ = tree.NewPartitionBy(
            keyTyp,
        )
    }
|   linear_opt HASH '(' bit_expr ')'
    {
        Linear := $1
        Expr := $4
        hashTyp := tree.NewHashType(Linear, Expr)
        $$ = tree.NewPartitionBy(
            hashTyp,
        )
    }

algorithm_opt:
    {
        $$ = 2
    }
|   ALGORITHM '=' INTEGRAL
    {
        value, ok := signedIntegral(yylex, $3)
        if !ok { goto ret1 }
        $$ = value
    }

linear_opt:
    {
        $$ = false
    }
|   LINEAR
    {
        $$ = true
    }

iceberg_table_param:
    ENGINE equal_opt ICEBERG iceberg_option_list_opt
    {
        $$ = tree.NewIcebergTableParam($4)
    }

iceberg_option_list_opt:
    {
        $$ = nil
    }
|   WITH '(' iceberg_option_list ')'
    {
        $$ = $3
    }

iceberg_option_list:
    iceberg_option
    {
        $$ = tree.IcebergOptions{$1}
    }
|   iceberg_option_list ',' iceberg_option
    {
        $$ = append($1, $3)
    }

iceberg_option:
    iceberg_option_key '=' iceberg_option_value
    {
        $$ = tree.NewIcebergOption(tree.Identifier($1), $3)
    }

iceberg_option_key:
    ident
    {
        $$ = $1.Compare()
    }
|   STRING {
        yylex.(*Lexer).markDigestNames($<pos>1)
        $$ = $1
    }

iceberg_option_value:
    ident
    {
        $$ = $1.Compare()
    }
|   STRING
    {
        $$ = $1
    }

mongodb_table_param:
    ENGINE equal_opt MONGODB mongodb_option_list_opt
    {
        $$ = tree.NewMongoDBTableParam($4)
    }

mongodb_option_list_opt:
    {
        $$ = nil
    }
|   WITH '(' mongodb_option_list ')'
    {
        $$ = $3
    }

mongodb_option_list:
    mongodb_option
    {
        $$ = tree.MongoDBOptions{$1}
    }
|   mongodb_option_list ',' mongodb_option
    {
        $$ = append($1, $3)
    }

mongodb_option:
    mongodb_option_key '=' mongodb_option_value
    {
        $$ = tree.NewMongoDBOption(tree.Identifier($1), $3)
    }

mongodb_option_key:
    ident
    {
        $$ = $1.Compare()
    }
|   STRING {
        yylex.(*Lexer).markDigestNames($<pos>1)
        $$ = $1
    }

mongodb_option_value:
    ident
    {
        $$ = $1.Compare()
    }
|   STRING
    {
        $$ = $1
    }

datastream_table_param:
    ENGINE equal_opt DATASTREAM datastream_option_list_opt
    {
        $$ = tree.NewDataStreamTableParam($4)
    }

datastream_option_list_opt:
    {
        $$ = nil
    }
|   WITH '(' datastream_option_list ')'
    {
        $$ = $3
    }

datastream_option_list:
    datastream_option
    {
        $$ = tree.DataStreamOptions{$1}
    }
|   datastream_option_list ',' datastream_option
    {
        $$ = append($1, $3)
    }

datastream_option:
    datastream_option_key '=' datastream_option_value
    {
        $$ = tree.NewDataStreamOption(tree.Identifier($1), $3)
    }

foreign_table_param:
    ENGINE equal_opt foreign_engine_kind foreign_option_list_opt
    {
        $$ = tree.NewForeignTableParam($3, $4)
    }

kafka_table_param:
    ENGINE equal_opt KAFKA kafka_option_list_opt
    {
        $$ = tree.NewKafkaTableParam($4)
    }

kafka_option_list_opt:
    {
        $$ = nil
    }
|   WITH '(' kafka_option_list ')'
    {
        $$ = $3
    }

kafka_option_list:
    kafka_option
    {
        $$ = tree.KafkaTableOptions{$1}
    }
|   kafka_option_list ',' kafka_option
    {
        $$ = append($1, $3)
    }

kafka_option:
    datastream_option_key '=' datastream_option_value
    {
        $$ = tree.NewKafkaTableOption(tree.Identifier($1), $3)
    }

foreign_engine_kind:
    ESQL
    {
        $$ = "esql"
    }
|   SQL
    {
        $$ = "sql"
    }

foreign_option_list_opt:
    {
        $$ = nil
    }
|   WITH '(' foreign_option_list ')'
    {
        $$ = $3
    }

foreign_option_list:
    foreign_option
    {
        $$ = tree.ForeignTableOptions{$1}
    }
|   foreign_option_list ',' foreign_option
    {
        $$ = append($1, $3)
    }

foreign_option:
    datastream_option_key '=' datastream_option_value
    {
        $$ = tree.NewForeignTableOption(tree.Identifier($1), $3)
    }

datastream_option_key:
    ident
    {
        $$ = $1.Compare()
    }
|   STRING {
        yylex.(*Lexer).markDigestNames($<pos>1)
        $$ = $1
    }

datastream_option_value:
    ident
    {
        $$ = $1.Compare()
    }
|   STRING
    {
        $$ = $1
    }

table_option_list_opt:
    {
        $$ = nil
    }
|   table_option_list
    {
        $$ = $1
    }

table_option_list:
    table_option
    {
        $$ = []tree.TableOption{$1}
    }
|   table_option_list ',' table_option
    {
        $$ = append($1, $3)
    }
|   table_option_list table_option
    {
        $$ = append($1, $2)
    }

table_option:
    AUTOEXTEND_SIZE equal_opt INTEGRAL
    {
        $$ = tree.NewTableOptionAUTOEXTEND_SIZE(integralToUint64($3))
    }
|   AUTO_INCREMENT equal_opt INTEGRAL
    {
        $$ = tree.NewTableOptionAutoIncrement(integralToUint64($3))
    }
|   AUTO_ID_CACHE equal_opt INTEGRAL
    {
        $$ = tree.NewTableOptionAutoIDCache(integralToUint64($3))
    }
|   AVG_ROW_LENGTH equal_opt INTEGRAL
    {
        $$ = tree.NewTableOptionAvgRowLength(integralToUint64($3))
    }
|   default_opt charset_keyword equal_opt table_charset_name
    {
        $$ = tree.NewTableOptionCharsetFrom($4)
    }
|   default_opt COLLATE equal_opt table_charset_name
    {
        $$ = tree.NewTableOptionCollateFrom($4)
    }
|   CHECKSUM equal_opt INTEGRAL
    {
        $$ = tree.NewTableOptionChecksum(integralToUint64($3))
    }
|   COMMENT_KEYWORD equal_opt STRING
    {
    	str := util.DealCommentString($3)
        $$ = tree.NewTableOptionComment(str)
    }
|   COMPRESSION equal_opt STRING
    {
        $$ = tree.NewTableOptionCompression($3)
    }
|   CONNECTION equal_opt STRING
    {
        $$ = tree.NewTableOptionConnection($3)
    }
|   DATA DIRECTORY equal_opt STRING
    {
        $$ = tree.NewTableOptionDataDirectory($4)
    }
|   INDEX DIRECTORY equal_opt STRING
    {
        $$ = tree.NewTableOptionIndexDirectory($4)
    }
|   DELAY_KEY_WRITE equal_opt INTEGRAL
    {
        $$ = tree.NewTableOptionDelayKeyWrite(integralToUint64($3))
    }
|   ENCRYPTION equal_opt STRING
    {
        $$ = tree.NewTableOptionEncryption($3)
    }
|   ENGINE equal_opt table_alias
    {
        $$ = tree.NewTableOptionEngine($3)
    }
|   ENGINE_ATTRIBUTE equal_opt STRING
    {
        $$ = tree.NewTableOptionEngineAttr($3)
    }
|   INSERT_METHOD equal_opt insert_method_options
    {
        $$ = tree.NewTableOptionInsertMethod($3)
    }
|   KEY_BLOCK_SIZE equal_opt INTEGRAL
    {
        $$ = tree.NewTableOptionKeyBlockSize(integralToUint64($3))
    }
|   MAX_ROWS equal_opt INTEGRAL
    {
        $$ = tree.NewTableOptionMaxRows(integralToUint64($3))
    }
|   MIN_ROWS equal_opt INTEGRAL
    {
        $$ = tree.NewTableOptionMinRows(integralToUint64($3))
    }
|   PACK_KEYS equal_opt INTEGRAL
    {
        t := tree.NewTableOptionPackKeys()
        value, ok := signedIntegral(yylex, $3)
        if !ok { goto ret1 }
        t.Value = value
        $$ = t
    }
|   PACK_KEYS equal_opt DEFAULT
    {
        t := tree.NewTableOptionPackKeys()
        t.Default = true
        $$ = t
    }
|   PASSWORD equal_opt STRING
    {
        $$ = tree.NewTableOptionPassword($3)
    }
|   ROW_FORMAT equal_opt row_format_options
    {
        $$ = tree.NewTableOptionRowFormat($3)
    }
|   START TRANSACTION
    {
        $$ = tree.NewTTableOptionStartTrans(true)
    }
|   SECONDARY_ENGINE_ATTRIBUTE equal_opt STRING
    {
        $$ = tree.NewTTableOptionSecondaryEngineAttr($3)
    }
|   STATS_AUTO_RECALC equal_opt INTEGRAL
    {
        t := tree.NewTableOptionStatsAutoRecalc()
        t.Value = integralToUint64($3)
        $$ = t
    }
|   STATS_AUTO_RECALC equal_opt DEFAULT
    {
        t := tree.NewTableOptionStatsAutoRecalc()
        t.Default = true
        $$ = t
    }
|   STATS_PERSISTENT equal_opt INTEGRAL
    {
        t := tree.NewTableOptionStatsPersistent()
        t.Value = integralToUint64($3)
        $$ = t
    }
|   STATS_PERSISTENT equal_opt DEFAULT
    {
        t := tree.NewTableOptionStatsPersistent()
        t.Default = true
        $$ = t
    }
|   STATS_SAMPLE_PAGES equal_opt INTEGRAL
    {
        t := tree.NewTableOptionStatsSamplePages()
        t.Value = integralToUint64($3)
        $$ = t
    }
|   STATS_SAMPLE_PAGES equal_opt DEFAULT
    {
        t := tree.NewTableOptionStatsSamplePages()
        t.Default = true
        $$ = t
    }
|   TABLESPACE equal_opt ident
    {
        $$ = tree.NewTableOptionTablespace($3.Compare(), "")
    }
|   storage_opt
    {
        $$ = tree.NewTableOptionTablespace("", $1)
    }
|   UNION equal_opt '(' table_name_list ')'
    {
        $$ = tree.NewTableOptionUnion($4)
    }
|   PROPERTIES '(' properties_list ')'
    {
        var Preperties = $3
        $$ = tree.NewTableOptionProperties(Preperties)
    }

properties_list:
    property_elem
    {
        $$ = []tree.Property{$1}
    }
|    properties_list ',' property_elem
    {
        $$ = append($1, $3)
    }

property_elem:
    STRING '=' STRING
    {
        var Key = $1
        var Value = $3
        $$ = *tree.NewProperty(
            Key, 
            Value,
        )
    }

storage_opt:
    STORAGE DISK
    {
        $$ = " " + $1 + " " + $2
    }
|   STORAGE MEMORY
    {
        $$ = " " + $1 + " " + $2
    }

row_format_options:
    DEFAULT
    {
        $$ = tree.ROW_FORMAT_DEFAULT
    }
|   DYNAMIC
    {
        $$ = tree.ROW_FORMAT_DYNAMIC
    }
|   FIXED
    {
        $$ = tree.ROW_FORMAT_FIXED
    }
|   COMPRESSED
    {
        $$ = tree.ROW_FORMAT_COMPRESSED
    }
|   REDUNDANT
    {
        $$ = tree.ROW_FORMAT_REDUNDANT
    }
|   COMPACT
    {
        $$ = tree.ROW_FORMAT_COMPACT
    }

charset_name:
    name_string { $$ = yylex.(*Lexer).rewriteMergeName($1) }
|   BINARY { yylex.(*Lexer).markDigestNames($<pos>1); $$ = $1 }

// table_charset_name captures the authored charset/collate name together
// with the grammar alternative that produced it: the CREATE-side table
// options carry that origin into the tree so the canonical catalog render
// re-emits every accepted spelling - bare identifier keywords folded
// exactly as before, backtick identifiers re-quoted, string literals
// escaped - instead of a bare token the parser cannot consume back.
table_charset_name:
      table_charset_bare_ident {
        yylex.(*Lexer).markDigestNames($<pos>1)
        $$ = tree.CharsetNameOrigin{Kind: tree.CharsetNameBare, Value: $1}
    }
|   QUOTE_ID
    {
        $$ = tree.CharsetNameOrigin{Kind: tree.CharsetNameBacktick, Value: yylex.(*Lexer).rewriteMergeName(tree.NewCStr($1, 1).Compare())}
    }
|   STRING {
        yylex.(*Lexer).markDigestNames($<pos>1)
        $$ = tree.CharsetNameOrigin{Kind: tree.CharsetNameString, Value: yylex.(*Lexer).rewriteMergeName($1)}
    }
|   BINARY {
        yylex.(*Lexer).markDigestNames($<pos>1)
        $$ = tree.CharsetNameOrigin{Kind: tree.CharsetNameBare, Value: $1}
    }

table_charset_bare_ident:
      ID
    {
		if rejectSQLModeReservedFunctionName(yylex, $1) { goto ret1 }; $$ = yylex.(*Lexer).rewriteMergeName(tree.NewCStr($1, 1).Compare())
    }
|   not_keyword
    {
		if rejectSQLModeReservedFunctionName(yylex, $1) { goto ret1 }; $$ = yylex.(*Lexer).rewriteMergeName(tree.NewCStr($1, 1).Compare())
    }
|   non_reserved_keyword
    {
		if rejectSQLModeReservedFunctionName(yylex, $1) { goto ret1 }; $$ = yylex.(*Lexer).rewriteMergeName(tree.NewCStr($1, 1).Compare())
    }

collate_name:
    name_string { $$ = yylex.(*Lexer).rewriteMergeName($1) }
|   BINARY { yylex.(*Lexer).markDigestNames($<pos>1); $$ = $1 }

table_name_list:
    table_name
    {
        $$ = tree.TableNames{$1}
    }
|   table_name_list ',' table_name
    {
        $$ = append($1, $3)
    }

// Accepted patterns:
// <table>
// <schema>.<table>
table_name:
    ident table_snapshot_opt iceberg_ref_opt
    {
        tblName := yylex.(*Lexer).GetDbOrTblName($1.Origin())
        prefix := tree.ObjectNamePrefix{ExplicitSchema: false}
        $$ = tree.NewTableName(tree.Identifier(tblName), prefix, $2)
        $$.IcebergRef = $3
    }
|   ident '.' ident table_snapshot_opt iceberg_ref_opt
    {
        dbName := yylex.(*Lexer).GetDbOrTblName($1.Origin())
        tblName := yylex.(*Lexer).GetDbOrTblName($3.Origin())
        prefix := tree.ObjectNamePrefix{SchemaName: tree.Identifier(dbName), ExplicitSchema: true}
        $$ = tree.NewTableName(tree.Identifier(tblName), prefix, $4)
        $$.IcebergRef = $5
    }

iceberg_ref_opt:
    {
        $$ = nil
    }
|   FOR_ICEBERG SNAPSHOT INTEGRAL
    {
        raw := fmt.Sprintf("%v", $3)
        $$ = tree.NewIcebergSnapshotRef(tree.NewNumVal(raw, raw, false, tree.P_int64))
    }
|   FOR_ICEBERG SNAPSHOT STRING
    {
        $$ = tree.NewIcebergSnapshotRef(tree.NewNumVal($3, $3, false, tree.P_char))
    }
|   FOR_ICEBERG TIMESTAMP AS OF TIMESTAMP STRING
    {
        $$ = tree.NewIcebergTimestampRef(tree.NewNumVal($6, $6, false, tree.P_char))
    }
|   FOR_ICEBERG TIMESTAMP AS OF STRING
    {
        $$ = tree.NewIcebergTimestampRef(tree.NewNumVal($5, $5, false, tree.P_char))
    }
|   FOR_ICEBERG REF iceberg_ref_name
    {
        $$ = tree.NewIcebergNamedRef(tree.Identifier($3))
    }

iceberg_ref_name:
    id_only_bare_name {
        yylex.(*Lexer).markDigestNames($<pos>1)
        $$ = $1
    }
|   FLUSH {
        yylex.(*Lexer).markDigestNames($<pos>1)
        $$ = $1
    }
|   QUOTE_ID
    {
        $$ = $1
    }
|   STRING {
        yylex.(*Lexer).markDigestNames($<pos>1)
        $$ = $1
    }

table_snapshot_opt:
    {
        $$ = nil
    }
|   '{' TIMESTAMP '=' expression '}'
    {
        $$ = &tree.AtTimeStamp{
            Type: tree.ATTIMESTAMPTIME,
            Expr: $4,
        }
    }
|   '{' SNAPSHOT '=' ident '}'
    {
        var str = $4.Compare()
        $$ = &tree.AtTimeStamp{
            Type: tree.ATTIMESTAMPSNAPSHOT,
            SnapshotName: yylex.(*Lexer).GetDbOrTblName($4.Origin()),
            Expr: tree.NewNumVal(str, str, false, tree.P_char),
        }
    }
|   '{' SNAPSHOT '=' STRING '}' {
        yylex.(*Lexer).markDigestNames($<pos>4)
        $$ = &tree.AtTimeStamp{
           Type: tree.ATTIMESTAMPSNAPSHOT,
           SnapshotName: $4,
           Expr: tree.NewNumVal($4, $4, false, tree.P_char),
        }
    }
|   '{' MO_TS '=' expression '}'
    {
        $$ = &tree.AtTimeStamp{
            Type: tree.ATMOTIMESTAMP,
            Expr: $4,
        }
    }
|   '{' AS OF TIMESTAMP STRING '}'
    {
        $$ = &tree.AtTimeStamp{
           Type: tree.ASOFTIMESTAMP,
           Expr: tree.NewNumVal($5, $5, false, tree.P_char),
        }
    }

table_elem_list_opt:
    {
        $$ = tree.TableDefs(nil)
    }
|   table_elem_list

table_elem_list:
    table_elem
    {
        $$ = tree.TableDefs{$1}
    }
|   table_elem_list ',' table_elem
    {
        $$ = append($1, $3)
    }

table_elem:
    column_def
    {
        $$ = tree.TableDef($1)
    }
|   constaint_def
    {
        $$ = $1
    }
|   index_def
    {
        $$ = $1
    }

table_elem_2:
    constaint_def
    {
        $$ = $1
    }
|   index_def
    {
        $$ = $1
    }

index_def:
    FULLTEXT key_or_index_opt index_name '(' index_column_list ')' index_option_list
    {
        var KeyParts = $5
        var Name = $3
        var Empty = true
        var IndexOption = $7
        $$ = tree.NewFullTextIndex(
            KeyParts,
            Name,
            Empty,
            IndexOption,
        )
    }
|   FULLTEXT key_or_index_opt index_name '(' index_column_list ')' USING index_type index_option_list
    {
        var KeyParts = $5
        var Name = $3
        var Empty = true
        var IndexOption = $9
        $$ = tree.NewFullTextIndex(
            KeyParts,
            Name,
            Empty,
            IndexOption,
        )
    }
|   FULLTEXT2 key_or_index_opt index_name '(' index_column_list ')' index_option_list
    {
        var KeyParts = $5
        var Name = $3
        var Empty = true
        var IndexOption = $7
        fti := tree.NewFullTextIndex(
            KeyParts,
            Name,
            Empty,
            IndexOption,
        )
        fti.IsV2 = true
        $$ = fti
    }
|   key_or_index not_exists_opt index_name_and_type_opt '(' index_column_list ')' index_option_list
    {
        keyTyp := tree.INDEX_TYPE_INVALID
        if $3[1] != "" {
               t := strings.ToLower($3[1])
            switch t {
 	    case "btree":
            	keyTyp = tree.INDEX_TYPE_BTREE
	    case "ivfflat":
		keyTyp = tree.INDEX_TYPE_IVFFLAT
	    case "master":
	    	keyTyp = tree.INDEX_TYPE_MASTER
            case "hash":
            	keyTyp = tree.INDEX_TYPE_HASH
	    case "rtree":
	   	keyTyp = tree.INDEX_TYPE_RTREE
            case "zonemap":
                keyTyp = tree.INDEX_TYPE_ZONEMAP
            case "bsi":
                keyTyp = tree.INDEX_TYPE_BSI
	    case "hnsw":
 	        keyTyp = tree.INDEX_TYPE_HNSW
	    case "cagra":
 	        keyTyp = tree.INDEX_TYPE_CAGRA
	    case "ivfpq":
 	        keyTyp = tree.INDEX_TYPE_IVFPQ
            default:
                yylex.Error("Invalid the type of index")
                goto ret1
            }
        }

        var IfNotExists = $2
        var KeyParts = $5
        var Name = $3[0]
        var KeyType = keyTyp
        var IndexOption = $7
        $$ = tree.NewIndex(
            IfNotExists,
            KeyParts,
            Name,
            KeyType,
            IndexOption,
        )
    }
|   key_or_index not_exists_opt index_name_and_type_opt '(' index_column_list ')' USING index_type index_option_list
    {
        keyTyp := tree.INDEX_TYPE_INVALID
        if $3[1] != "" {
               t := strings.ToLower($3[1])
            switch t {
             case "btree":
		keyTyp = tree.INDEX_TYPE_BTREE
	     case "ivfflat":
		keyTyp = tree.INDEX_TYPE_IVFFLAT
	     case "master":
        	keyTyp = tree.INDEX_TYPE_MASTER
	     case "hash":
		keyTyp = tree.INDEX_TYPE_HASH
	     case "rtree":
		keyTyp = tree.INDEX_TYPE_RTREE
	     case "zonemap":
		keyTyp = tree.INDEX_TYPE_ZONEMAP
	     case "bsi":
		keyTyp = tree.INDEX_TYPE_BSI
	     case "hnsw":
	        keyTyp = tree.INDEX_TYPE_HNSW
	     case "cagra":
	        keyTyp = tree.INDEX_TYPE_CAGRA
	     case "ivfpq":
	        keyTyp = tree.INDEX_TYPE_IVFPQ
            default:
                yylex.Error("Invalid type of index")
                goto ret1
            }
        }
        var IfNotExists = $2
        var KeyParts = $5
        var Name = $3[0]
        var KeyType = keyTyp
        var IndexOption = $9
        trailingKeyTyp, ok := parseIndexTypeString($8)
        if !ok {
            yylex.Error("Invalid type of index")
            goto ret1
        }
        idx := tree.NewIndex(
            IfNotExists,
            KeyParts,
            Name,
            KeyType,
            IndexOption,
        )
        idx.TrailingKeyType = trailingKeyTyp
        $$ = idx
    }
constaint_def:
    constraint_keyword constraint_elem
    {
        if $1.Origin() != "" {
            switch v := $2.(type) {
            case *tree.PrimaryKeyIndex:
                v.ConstraintSymbol = $1.Compare()
            case *tree.ForeignKey:
                v.ConstraintSymbol = $1.Compare()
            case *tree.UniqueIndex:
                v.ConstraintSymbol = $1.Origin()
            case *tree.CheckIndex: v.ConstraintSymbol = $1.Compare()
            }
        }
        $$ = $2
    }
|   constraint_elem
    {
        $$ = $1
    }

constraint_elem:
    PRIMARY KEY index_name_and_type_opt '(' index_column_list ')' index_option_list
    {
        var KeyParts = $5
        var Name = $3[0]
        var Empty = $3[1] == ""
        var IndexOption = $7
        $$ = tree.NewPrimaryKeyIndex(
            KeyParts,
            Name,
            Empty,
            IndexOption,
        )
    }
|   PRIMARY KEY index_name_and_type_opt '(' index_column_list ')' USING index_type index_option_list
    {
        var KeyParts = $5
        var Name = $3[0]
        var Empty = $3[1] == ""
        var IndexOption = $9
        $$ = tree.NewPrimaryKeyIndex(
            KeyParts,
            Name,
            Empty,
            IndexOption,
        )
    }
|   UNIQUE key_or_index_opt index_name_and_type_opt '(' index_column_list ')' index_option_list
    {
        var KeyParts = $5
        var Name = $3[0]
        var Empty = $3[1] == ""
        var IndexOption = $7
        keyTyp, ok := mergeParsedIndexType(tree.INDEX_TYPE_INVALID, $3[1])
        if !ok {
            yylex.Error("Invalid type of index")
            goto ret1
        }
        ui := tree.NewUniqueIndex(
            KeyParts,
            Name,
            Empty,
            IndexOption,
        )
        ui.KeyType = keyTyp
        $$ = ui
    }
|   UNIQUE key_or_index_opt index_name_and_type_opt '(' index_column_list ')' USING index_type index_option_list
    {
        var KeyParts = $5
        var Name = $3[0]
        var Empty = $3[1] == ""
        var IndexOption = $9
        keyTyp, ok := mergeParsedIndexType(tree.INDEX_TYPE_INVALID, $3[1])
        if !ok {
            yylex.Error("Invalid type of index")
            goto ret1
        }
        if keyTyp, ok = mergeParsedIndexType(keyTyp, $8); !ok {
            yylex.Error("Invalid type of index")
            goto ret1
        }
        ui := tree.NewUniqueIndex(
            KeyParts,
            Name,
            Empty,
            IndexOption,
        )
        ui.KeyType = keyTyp
        $$ = ui
    }
|   FOREIGN KEY not_exists_opt index_name '(' index_column_list ')' references_def
    {
        var IfNotExists = $3
        var KeyParts = $6
        var Name = tree.NewCStr($4, 1).Compare()
        var Refer = $8
        var Empty = true
        $$ = tree.NewForeignKey(
            IfNotExists,
            KeyParts,
            Name,
            Refer,
            Empty,
        )
    }
|   CHECK '(' expression ')' enforce_opt
    {
        var Expr = $3
        var Enforced = $5
        $$ = tree.NewCheckIndex(
            Expr,
            Enforced,
        )
    }

enforce_opt:
    {
        $$ = true
    }
|   enforce

key_or_index_opt:
    {
        $$ = ""
    }
|   key_or_index
    {
        $$ = $1
    }

key_or_index:
    KEY
|   INDEX

index_name_and_type_opt:
    index_name
    {
        $$ = make([]string, 2)
        $$[0] = $1
        $$[1] = ""
    }
|   index_name USING index_type
    {
        $$ = make([]string, 2)
        $$[0] = $1
        $$[1] = $3
    }
|   ident TYPE index_type
    {
        $$ = make([]string, 2)
        $$[0] = $1.Origin()
        $$[1] = $3
    }

index_type:
    BTREE
|   HASH
|   RTREE
|   ZONEMAP
|   IVFFLAT
|   MASTER
|   BSI
|   HNSW
|   CAGRA
|   IVFPQ
|   BM25

insert_method_options:
    NO
|   FIRST
|   LAST

index_name:
    {
        $$ = ""
    }
|    ident
	{
		$$ = $1.Origin()
	}

column_def:
    column_decl_name column_type column_attribute_list_opt
    {
        $$ = tree.NewColumnTableDef($1, $2, $3)
    }
|   column_decl_name SERIAL column_attribute_list_opt
    {
        // MySQL SERIAL is the alias for BIGINT UNSIGNED NOT NULL
        // AUTO_INCREMENT UNIQUE. Expanding at the column-definition owner
        // keeps the alias out of CAST/CONVERT, sequence AS, JSON_TABLE and
        // ARRAY, which parse their types through column_type; CREATE and
        // ALTER ADD both accept column definitions here.
        locale := ""
        typ := &tree.T{
            InternalType: tree.InternalType{
                Family: tree.IntFamily,
                FamilyString: "bigint",
                Width:  64,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_LONGLONG),
                Unsigned: true,
            },
        }
        serialAttrs := []tree.ColumnAttribute{
            tree.NewAttributeNull(false),
            tree.NewAttributeAutoIncrement(),
            tree.NewAttributeUnique(),
        }
        $$ = tree.NewColumnTableDef($1, typ, append(serialAttrs, $3...))
    }

// The bare END declaration name shares one owner rule across the ordinary
// column_type alternative and the SERIAL alias alternative, so `end SERIAL`
// parses exactly like the quoted name and the expanded type. END outside a declaration position is untouched.
column_decl_name:
    column_name
    {
        $$ = $1
    }
|   END {
        yylex.(*Lexer).markDigestToken($<pos>1, ID)
        $$ = tree.NewUnresolvedName(tree.NewCStr($1, 1))
    }

column_name_unresolved:
    ident
    {
        $$ = tree.NewUnresolvedName($1)
    }
|   ident '.' ident
    {
        tblNameCStr := yylex.(*Lexer).GetDbOrTblNameCStr($1.Origin())
        $$ = tree.NewUnresolvedName(tblNameCStr, $3)
    }
|   ident '.' ident '.' ident
    {
        dbNameCStr := yylex.(*Lexer).GetDbOrTblNameCStr($1.Origin())
        tblNameCStr := yylex.(*Lexer).GetDbOrTblNameCStr($3.Origin())
        $$ = tree.NewUnresolvedName(dbNameCStr, tblNameCStr, $5)
    }

ident:
    ID
    {
		if rejectSQLModeReservedFunctionName(yylex, $1) { goto ret1 }; $$ = tree.NewCStr($1, 1)
    }
|	QUOTE_ID
	{
    	$$ = tree.NewCStr($1, 1)
    }
|   not_keyword {
        yylex.(*Lexer).markDigestToken($<pos>1, ID)
		if rejectSQLModeReservedFunctionName(yylex, $1) { goto ret1 }; $$ = tree.NewCStr($1, 1)
    }
|   non_reserved_keyword {
        yylex.(*Lexer).markDigestToken($<pos>1, ID)
		if rejectSQLModeReservedFunctionName(yylex, $1) { goto ret1 }; $$ = tree.NewCStr($1, 1)
    }

db_name_ident:
    ident
    {
    	$$ = yylex.(*Lexer).GetDbOrTblNameCStr($1.Origin())
    }

column_name:
    ident
    {
        $$ = tree.NewUnresolvedName($1)
    }
|   ident '.' ident
    {
        tblNameCStr := yylex.(*Lexer).GetDbOrTblNameCStr($1.Origin())
        $$ = tree.NewUnresolvedName(tblNameCStr, $3)
    }
|   ident '.' ident '.' ident
    {
        dbNameCStr := yylex.(*Lexer).GetDbOrTblNameCStr($1.Origin())
        tblNameCStr := yylex.(*Lexer).GetDbOrTblNameCStr($3.Origin())
        $$ = tree.NewUnresolvedName(dbNameCStr, tblNameCStr, $5)
    }

column_attribute_list_opt:
    {
        $$ = nil
    }
|   column_attribute_list
    {
        $$ = $1
    }

column_attribute_list:
    column_attribute_elem
    {
        $$ = []tree.ColumnAttribute{$1}
    }
|   column_attribute_list column_attribute_elem
    {
        $$ = append($1, $2)
    }

column_attribute_elem:
    NULL
    {
        $$ = tree.NewAttributeNull(true)
    }
|   NOT NULL
    {
        $$ = tree.NewAttributeNull(false)
    }
|   HIGH_NOT NULL
    {
        $$ = tree.NewAttributeNull(false)
    }
|   DEFAULT bit_expr
    {
        $$ = tree.NewAttributeDefault($2)
    }
|   AUTO_INCREMENT
    {
        $$ = tree.NewAttributeAutoIncrement()
    }
|   keys
    {
        $$ = $1
    }
|   COMMENT_KEYWORD STRING
    {
    	str := util.DealCommentString($2)
        $$ = tree.NewAttributeComment(tree.NewNumVal(str, str, false, tree.P_char))
    }
|   MONGODB_PATH STRING
    {
        $$ = tree.NewAttributeMongoDBPath($2)
    }
|   MONGODB_CONVERT STRING
    {
        $$ = tree.NewAttributeMongoDBConvert($2)
    }
|   COLLATE collate_name
    {
        $$ = tree.NewAttributeCollate($2)
    }
|   COLUMN_FORMAT column_format
    {
        $$ = tree.NewAttributeColumnFormat($2)
    }
|   SECONDARY_ENGINE_ATTRIBUTE '=' STRING
    {
        $$ = nil
    }
|   ENGINE_ATTRIBUTE '=' STRING
    {
        $$ = nil
    }
|   STORAGE storage_media
    {
        $$ = tree.NewAttributeStorage($2)
    }
|   AUTO_RANDOM field_length_opt
    {
        $$ = tree.NewAttributeAutoRandom(int($2))
   }
|   references_def
    {
        $$ = $1
    }
|   constraint_keyword_opt CHECK '(' expression ')'
    {
        $$ = tree.NewAttributeCheckConstraint($4, true, $1.Compare())
    }
|   constraint_keyword_opt CHECK '(' expression ')' enforce
    {
        $$ = tree.NewAttributeCheckConstraint($4, $6, $1.Compare())
    }
|   ON UPDATE name_datetime_scale datetime_scale_opt
    {
        name := tree.NewUnresolvedColName($3)
        var es tree.Exprs = nil
        if $4 != nil {
            es = append(es, $4)
        }
        expr := &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($3, 1),
            Exprs: es,
        }
        $$ = tree.NewAttributeOnUpdate(expr)
    }
|   SRID INTEGRAL
    {
        v, errStr := util.GetInt64($2)
        if errStr != "" {
            yylex.Error(errStr)
            goto ret1
        }
        if v < 0 || v > 4294967295 {
            yylex.Error("SRID should be between 0 and 4294967295")
            goto ret1
        }
        $$ = tree.NewAttributeSRID(uint32(v))
    }
|   LOW_CARDINALITY
    {
	    $$ = tree.NewAttributeLowCardinality()
    }
|   VISIBLE
    {
        $$ = tree.NewAttributeVisable(true)
    }
|   INVISIBLE
    {
        $$ = tree.NewAttributeVisable(false)
    }
|   charset_keyword equal_opt charset_name
    {
		$$ = tree.NewAttributeCharset($3)
    }
|   DEFAULT CHARACTER SET equal_opt charset_name
    {
		$$ = tree.NewAttributeCharset($5)
    }
|   GENERATED ALWAYS AS '(' expression ')' generated_column_type_opt
    {
        $$ = tree.NewAttributeGeneratedAlways($5, $7)
    }
|   AS '(' expression ')' generated_column_type_opt
    {
        $$ = tree.NewAttributeGeneratedAlways($3, $5)
    }

generated_column_type_opt:
    {
        $$ = false
    }
|   VIRTUAL
    {
        $$ = false
    }
|   STORED
    {
        $$ = true
    }

enforce:
    ENFORCED
    {
        $$ = true
    }
|   NOT ENFORCED
    {
        $$ = false
    }
|   HIGH_NOT ENFORCED
    {
        $$ = false
    }

constraint_keyword_opt:
    {
        $$ = tree.NewCStr("", 1)
    }
 |    constraint_keyword
     {
         $$ = $1
     }

constraint_keyword:
    CONSTRAINT
    {
        $$ = tree.NewCStr("", 1)
    }
|   CONSTRAINT ident
    {
        $$ = $2
    }

references_def:
    REFERENCES table_name index_column_list_opt match_opt on_delete_update_opt
    {
        var TableName = $2
        var KeyParts = $3
        var Match = $4
        var OnDelete = $5.OnDelete
        var OnUpdate = $5.OnUpdate
        $$ = tree.NewAttributeReference(
            TableName,
            KeyParts,
            Match,
            OnDelete,
            OnUpdate,
        )
    }

on_delete_update_opt:
    %prec LOWER_THAN_ON
    {
        $$ = &tree.ReferenceOnRecord{
            OnDelete: tree.REFERENCE_OPTION_INVALID,
            OnUpdate: tree.REFERENCE_OPTION_INVALID,
        }
    }
|   on_delete %prec LOWER_THAN_ON
    {
        $$ = &tree.ReferenceOnRecord{
            OnDelete: $1,
            OnUpdate: tree.REFERENCE_OPTION_INVALID,
        }
    }
|   on_update %prec LOWER_THAN_ON
    {
        $$ = &tree.ReferenceOnRecord{
            OnDelete: tree.REFERENCE_OPTION_INVALID,
            OnUpdate: $1,
        }
    }
|   on_delete on_update
    {
        $$ = &tree.ReferenceOnRecord{
            OnDelete: $1,
            OnUpdate: $2,
        }
    }
|   on_update on_delete
    {
        $$ = &tree.ReferenceOnRecord{
            OnDelete: $2,
            OnUpdate: $1,
        }
    }

on_delete:
    ON DELETE ref_opt
    {
        $$ = $3
    }

on_update:
    ON UPDATE ref_opt
    {
        $$ = $3
    }

ref_opt:
    RESTRICT
    {
        $$ = tree.REFERENCE_OPTION_RESTRICT
    }
|   CASCADE
    {
        $$ = tree.REFERENCE_OPTION_CASCADE
    }
|   SET NULL
    {
        $$ = tree.REFERENCE_OPTION_SET_NULL
    }
|   NO ACTION
    {
        $$ = tree.REFERENCE_OPTION_NO_ACTION
    }
|   SET DEFAULT
    {
        $$ = tree.REFERENCE_OPTION_SET_DEFAULT
    }

match_opt:
    {
        $$ = tree.MATCH_INVALID
    }
|   match

match:
    MATCH FULL
    {
        $$ = tree.MATCH_FULL
    }
|   MATCH PARTIAL
    {
        $$ = tree.MATCH_PARTIAL
    }
|   MATCH SIMPLE
    {
        $$ = tree.MATCH_SIMPLE
    }

fulltext_search_opt:
    {
	$$ = tree.FULLTEXT_DEFAULT
    }
|   IN NATURAL LANGUAGE MODE
    {
	$$ = tree.FULLTEXT_NL
    }
|   IN NATURAL LANGUAGE MODE WITH QUERY EXPANSION
    {
	$$ = tree.FULLTEXT_NL_QUERY_EXPANSION
    }
|   IN BOOLEAN MODE
    {
	$$ = tree.FULLTEXT_BOOLEAN
    }
|   WITH QUERY EXPANSION
    {
	$$ = tree.FULLTEXT_QUERY_EXPANSION
    }
|   IN BM25 MODE
    {
	$$ = tree.FULLTEXT_BM25
    }

index_column_list_opt:
    {
        $$ = nil
    }
|   '(' index_column_list ')'
    {
        $$ = $2
    }

field_length_opt:
    {
        $$ = -1
    }
|   '(' INTEGRAL ')'
    {
        value, ok := signedIntegral(yylex, $2)
        if !ok { goto ret1 }
        $$ = value
    }

storage_media:
    DEFAULT
|   DISK
|   MEMORY

column_format:
    DEFAULT
|   FIXED
|   DYNAMIC

subquery:
    select_with_parens %prec SUBQUERY_AS_EXPR
    {
        $$ = &tree.Subquery{Select: $1, Exists: false}
    }

bit_expr:
    bit_expr '&' bit_expr %prec '&'
    {
        $$ = tree.NewBinaryExpr(tree.BIT_AND, $1, $3)
    }
|   bit_expr '|' bit_expr %prec '|'
    {
        $$ = tree.NewBinaryExpr(tree.BIT_OR, $1, $3)
    }
|   bit_expr '^' bit_expr %prec '^'
    {
        $$ = tree.NewBinaryExpr(tree.BIT_XOR, $1, $3)
    }
|   bit_expr '+' bit_expr %prec '+'
    {
        $$ = tree.NewBinaryExpr(tree.PLUS, $1, $3)
    }
|   bit_expr '-' bit_expr %prec '-'
    {
        $$ = tree.NewBinaryExpr(tree.MINUS, $1, $3)
    }
|   bit_expr '*' bit_expr %prec '*'
    {
        $$ = tree.NewBinaryExpr(tree.MULTI, $1, $3)
    }
|   bit_expr '/' bit_expr %prec '/'
    {
        $$ = tree.NewBinaryExpr(tree.DIV, $1, $3)
    }
|   bit_expr DIV bit_expr %prec DIV
    {
        $$ = tree.NewBinaryExpr(tree.INTEGER_DIV, $1, $3)
    }
|   bit_expr '%' bit_expr %prec '%'
    {
        $$ = tree.NewBinaryExpr(tree.MOD, $1, $3)
    }
|   bit_expr MOD bit_expr %prec MOD
    {
        $$ = tree.NewBinaryExpr(tree.MOD, $1, $3)
    }
|   bit_expr SHIFT_LEFT bit_expr %prec SHIFT_LEFT
    {
        $$ = tree.NewBinaryExpr(tree.LEFT_SHIFT, $1, $3)
    }
|   bit_expr SHIFT_RIGHT bit_expr %prec SHIFT_RIGHT
    {
        $$ = tree.NewBinaryExpr(tree.RIGHT_SHIFT, $1, $3)
    }
|   bit_expr ARROW simple_expr %prec SHIFT_RIGHT
    {
        name := tree.NewUnresolvedColName("json_extract")
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr("json_extract", 1),
            Exprs: tree.Exprs{$1, $3},
        }
    }
|   bit_expr LONG_ARROW simple_expr %prec SHIFT_RIGHT
    {
        extractName := tree.NewUnresolvedColName("json_extract")
        inner := &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(extractName),
            FuncName: tree.NewCStr("json_extract", 1),
            Exprs: tree.Exprs{$1, $3},
        }
        unquoteName := tree.NewUnresolvedColName("json_unquote")
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(unquoteName),
            FuncName: tree.NewCStr("json_unquote", 1),
            Exprs: tree.Exprs{inner},
        }
    }
|   simple_expr %prec LOWER_THAN_COLLATE
    {
        $$ = $1
    }

simple_expr:
    normal_ident
    {
        $$ = $1
    }
|   variable
    {
        $$ = $1
    }
|   literal
    {
        $$ = $1
    }
|   simple_expr PIPE_CONCAT simple_expr
    {
        name := tree.NewUnresolvedColName("concat")
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr("concat", 1),
            Exprs: tree.Exprs{$1, $3},
        }
    }
|   '(' expression ')'
    {
        $$ = tree.NewParentExpr($2)
    }
|   '(' expression_list ',' expression ')'
    {
        $$ = tree.NewTuple(append($2, $4))
    }
|   ROW '(' expression_list ',' expression ')'
    {
        $$ = tree.NewTuple(append($3, $5))
    }
|   '+'  simple_expr %prec UNARY {
        $$ = tree.NewUnaryExpr(tree.UNARY_PLUS, $2)
        yylex.(*Lexer).markDigestSign($<pos>1, $$, $2)
    }
|   '-'  simple_expr %prec UNARY {
        $$ = tree.NewUnaryExpr(tree.UNARY_MINUS, $2)
        yylex.(*Lexer).markDigestSign($<pos>1, $$, $2)
    }
|   '~'  simple_expr
    {
        $$ = tree.NewUnaryExpr(tree.UNARY_TILDE, $2)
    }
|   '!' simple_expr %prec UNARY
    {
        $$ = tree.NewUnaryExpr(tree.UNARY_MARK, $2)
    }
|   HIGH_NOT simple_expr %prec UNARY
    {
        $$ = tree.NewNotExpr($2)
    }
|   BINARY simple_expr
    {
        name := tree.NewUnresolvedColName($1)
        exprs := make([]tree.Expr, 1)
        arg := $2
        // `binary(<expr>)` is the functional notation of the same operator;
        // unwrap one paren layer so the AST stays identical to the legacy
        // `BINARY '(' expression_list ')'` form and the formatted output
        // re-parses to itself.
        if paren, ok := arg.(*tree.ParenExpr); ok {
            arg = paren.Expr
        }
        if sub, ok := arg.(*tree.Subquery); ok {
            // Flatten redundant nested-paren subqueries produced by
            // `select_with_parens: '(' select_with_parens ')'`, keeping the
            // canonical single-layer `Subquery{ParenSelect{...}}` shape so
            // formatted output re-parses to itself. Only collapse an
            // intermediate layer whose *tree.Select is a genuinely empty
            // wrapper: select_no_parens attaches Limit, OrderBy, With and the
            // other semantic clauses to that same Select shape, and dropping
            // any of them would change the subquery's meaning (e.g. LIMIT 0
            // pins a zero-row scalar result, and a CTE definition binds the
            // body select). See PR review 5688289986.
            for {
                ps, ok1 := sub.Select.(*tree.ParenSelect)
                if !ok1 {
                    break
                }
                mid := ps.Select
                if mid == nil || mid.IsPerform || mid.RewriteOption != nil ||
                    mid.TimeWindow != nil || len(mid.OrderBy) > 0 || mid.Limit != nil ||
                    mid.RankOption != nil || mid.With != nil || mid.Ep != nil ||
                    len(mid.IntoVars) > 0 || mid.DeprecatedInto || mid.SelectLockInfo != nil {
                    break
                }
                inner, ok2 := mid.Select.(*tree.ParenSelect)
                if !ok2 || inner == ps {
                    break
                }
                sub.Select = inner
            }
        }
        exprs[0] = arg
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: exprs,
        }
    }
|   '{'  ident expression '}'
    {   
        hint := strings.ToLower($2.Compare())
        switch hint {
		case "d":
            locale := ""
            t := &tree.T{
                InternalType: tree.InternalType{
                   Family: tree.DateFamily,
                   FamilyString: "DATE",
                   Locale: &locale,
                   Oid: uint32(defines.MYSQL_TYPE_DATE),
                },
            }
            $$ = tree.NewCastExpr($3, t)
        case "t":
            locale := ""
            t := &tree.T{
                InternalType: tree.InternalType{
                   Family: tree.TimeFamily,
                   FamilyString: "TIME",
                   Locale: &locale,
                   Oid: uint32(defines.MYSQL_TYPE_TIME),
               },
            }    
            $$ = tree.NewCastExpr($3, t)
        case "ts":
            locale := ""
            t := &tree.T{
                InternalType: tree.InternalType{
                    Family: tree.TimestampFamily,
                    FamilyString: "TIMESTAMP",
                    Locale:  &locale,
                    Oid: uint32(defines.MYSQL_TYPE_TIMESTAMP),
                },
            }
            $$ = tree.NewCastExpr($3, t) 
        default:
            yylex.Error("Invalid type")
            return 1
        }
    }
|   interval_expr
    {
        $$ = $1
    }
|   subquery
    {
        $$ = $1
    }
|   EXISTS subquery
    {
        $2.Exists = true
        $$ = $2
    }
|   CASE expression_opt when_clause_list else_opt END
    {
        $$ = &tree.CaseExpr{
            Expr: $2,
            Whens: $3,
            Else: $4,
        }
    }
|   CAST '(' expression AS mo_cast_type ')'
    {
        $$ = tree.NewCastExpr($3, $5)
    }
|   CAST '(' expression AS CHAR length_option_opt charset_keyword charset_name ')'
    {
        $$ = tree.NewCastExpr($3, makeCharsetCastCharType($6, $8))
    }
|   SERIAL_EXTRACT '(' expression ',' expression AS mo_cast_type ')'
    {
	$$ = tree.NewSerialExtractExpr($3, $5, $7)
    }
|   BIT_CAST '(' expression AS mo_cast_type ')'
    {
        $$ = tree.NewBitCastExpr($3, $5)
    }
|   simple_expr TYPECAST mo_cast_type %prec TYPECAST
    {
        $$ = tree.NewCastExpr($1, $3)
    }
|   CONVERT '(' expression ',' mysql_cast_type ')'
    {
        $$ = tree.NewCastExpr($3, $5)
    }
|   CONVERT '(' expression USING charset_name ')'
    {
        name := tree.NewUnresolvedColName($1)
        es := tree.NewNumVal($5, $5, false, tree.P_char)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$3, es},
        }
    }
|   function_call_generic
    {
        $$ = $1
    }
|   function_call_generic '.' INTEGRAL {
        yylex.(*Lexer).markDigestToken($<pos>3, digestOrdinal)
        index, ok := signedIntegral(yylex, $3)
        if !ok { goto ret1 }
        $$ = tree.NewValueOfIndex($1, index)
    }
|   function_call_generic FLOAT {
        yylex.(*Lexer).markDigestToken($<pos>2, digestOrdinal)
        index, ok := valueIndexFromFloatToken(yylex, $<str>2)
        if !ok { goto ret1 }
        $$ = tree.NewValueOfIndex($1, index)
    }
|   function_call_generic '.' ident
    {
        $$ = tree.NewValueOfName($1, tree.Identifier($3.Compare()))
    }
|   function_call_generic '.' '*'
    {
        $$ = tree.NewValueOfAll($1)
    }
|   function_call_keyword
    {
        $$ = $1
    }
|   function_call_nonkeyword
    {
        $$ = $1
    }
|   function_call_aggregate
    {
        $$ = $1
    }
|   function_call_window
    {
        $$ = $1
    }
|   sample_function_expr
    {
        $$ = $1
    }
|   simple_expr COLLATE collate_name
    {
        $$ = &tree.CollateExpr{Expr: $1, Collation: $3}
    }
|   DEFAULT '(' column_name_unresolved ')'
    {
        $$ = tree.NewDefaultFunc($3)
    }
|   MATCH '(' index_column_list ')' AGAINST '(' search_pattern fulltext_search_opt ')'
    {
	val, err := tree.NewFullTextMatchFuncExpression($3, $7, $8)
	if err != nil {
		yylex.Error(err.Error())
		goto ret1
	}
	$$ = val
    }
search_pattern:
    STRING
    {
        $$ = tree.NewNumVal($1, $1, false, tree.P_char)
    }
|   VALUE_ARG
    {
        $$ = tree.NewParamExpr(yylex.(*Lexer).GetParamIndex())
    }
|   ident
    {
        $$ = tree.NewUnresolvedName($1)
    }

function_call_window:
	RANK '(' ')' window_spec
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            WindowSpec: $4,
        }
    }
|	ROW_NUMBER '(' ')' window_spec
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            WindowSpec: $4,
        }
    }
|	DENSE_RANK '(' ')' window_spec
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            WindowSpec: $4,
        }
    }
|	PERCENT_RANK '(' ')' window_spec
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            WindowSpec: $4,
        }
    }
|	NTILE '(' expression ')' window_spec
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$3},
            WindowSpec: $5,
        }
    }
|	CUME_DIST '(' ')' window_spec
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            WindowSpec: $4,
        }
    }
|	LAG '(' expression ')' value_window_null_treatment_opt window_spec
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$3},
            WindowSpec: $6,
        }
    }
|	LAG '(' expression ',' expression ')' value_window_null_treatment_opt window_spec
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$3, $5},
            WindowSpec: $8,
        }
    }
|	LAG '(' expression ',' expression ',' expression ')' value_window_null_treatment_opt window_spec
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$3, $5, $7},
            WindowSpec: $10,
        }
    }
|	LEAD '(' expression ')' value_window_null_treatment_opt window_spec
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$3},
            WindowSpec: $6,
        }
    }
|	LEAD '(' expression ',' expression ')' value_window_null_treatment_opt window_spec
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$3, $5},
            WindowSpec: $8,
        }
    }
|	LEAD '(' expression ',' expression ',' expression ')' value_window_null_treatment_opt window_spec
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$3, $5, $7},
            WindowSpec: $10,
        }
    }
|	FIRST_VALUE '(' expression ')' value_window_null_treatment_opt window_spec
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$3},
            WindowSpec: $6,
        }
    }
|	LAST_VALUE '(' expression ')' value_window_null_treatment_opt window_spec
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$3},
            WindowSpec: $6,
        }
    }
|	NTH_VALUE '(' expression ',' expression ')' nth_value_from_first_opt value_window_null_treatment_opt window_spec
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$3, $5},
            WindowSpec: $9,
        }
    }
|	MRANK '(' expression ',' expression ')' window_spec
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$3, $5},
            WindowSpec: $7,
        }
    }
|	CUMRANK '(' expression ')' window_spec
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$3},
            WindowSpec: $5,
        }
    }
|	TMRANK '(' expression ',' interval_expr ')' window_spec
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$3, $5},
            WindowSpec: $7,
        }
    }

|	SMA '(' expression_list ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
            WindowSpec: $5,
        }
    }
|	WMA '(' expression_list ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
            WindowSpec: $5,
        }
    }
|	TRIMA '(' expression_list ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
            WindowSpec: $5,
        }
    }
|	EMA '(' expression_list ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
            WindowSpec: $5,
        }
    }
|	WILDER '(' expression_list ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
            WindowSpec: $5,
        }
    }
|	KAMA '(' expression_list ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
            WindowSpec: $5,
        }
    }
|	DEMA '(' expression_list ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
            WindowSpec: $5,
        }
    }
|	TEMA '(' expression_list ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
            WindowSpec: $5,
        }
    }
|	T3 '(' expression_list ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
            WindowSpec: $5,
        }
    }
|	MMAXDRAWDOWN '(' expression_list ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
            WindowSpec: $5,
        }
    }
|	CUMPOSITIVESTREAK '(' expression_list ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
            WindowSpec: $5,
        }
    }

sample_function_expr:
    generic_function_name '(' expression_list ',' INTEGRAL ROWS ')'
    {
        value, ok := signedIntegral(yylex, $5)
        if !ok { goto ret1 }
        val, err := tree.NewOrderedRowsExpr($1, value, false, $3)
        if err != nil {
            yylex.Error(err.Error())
            goto ret1
        }
        $$ = val
    }
|   generic_function_name '(' '*' ',' INTEGRAL ROWS ')'
    {
        value, ok := signedIntegral(yylex, $5)
        if !ok { goto ret1 }
        val, err := tree.NewOrderedRowsExpr($1, value, true, nil)
        if err != nil {
            yylex.Error(err.Error())
            goto ret1
        }
        $$ = val
    }
|   SAMPLE '(' '*' ',' INTEGRAL ROWS ')'
    {
	value, ok := signedIntegral(yylex, $5)
	if !ok { goto ret1 }
	v := int(value)
	val, err := tree.NewSampleRowsFuncExpression(v, true, nil, "block")
	if err != nil {
	    yylex.Error(err.Error())
	    goto ret1
	}
	$$ = val
    }
|   SAMPLE '(' '*' ',' INTEGRAL ROWS ',' STRING ')'
        {
	value, ok := signedIntegral(yylex, $5)
	if !ok { goto ret1 }
	v := int(value)
    	val, err := tree.NewSampleRowsFuncExpression(v, true, nil, $8)
    	if err != nil {
    	    yylex.Error(err.Error())
    	    goto ret1
    	}
    	$$ = val
        }
|   SAMPLE '(' '*' ',' INTEGRAL PERCENT ')'
    {
	value, ok := signedIntegral(yylex, $5)
	if !ok { goto ret1 }
	val, err := tree.NewSamplePercentFuncExpression1(value, true, nil)
	if err != nil {
	    yylex.Error(err.Error())
	    goto ret1
	}
	$$ = val
    }
|   SAMPLE '(' '*' ',' FLOAT PERCENT ')'
    {
	val, err := tree.NewSamplePercentFuncExpression2($5.(float64), true, nil)
	if err != nil {
	    yylex.Error(err.Error())
	    goto ret1
	}
	$$ = val
    }
|
    SAMPLE '(' expression_list ',' INTEGRAL ROWS ')'
    {
	value, ok := signedIntegral(yylex, $5)
	if !ok { goto ret1 }
	v := int(value)
    	val, err := tree.NewSampleRowsFuncExpression(v, false, $3, "block")
    	if err != nil {
    	    yylex.Error(err.Error())
    	    goto ret1
    	}
    	$$ = val
    }
|   SAMPLE '(' expression_list ',' INTEGRAL ROWS ',' STRING ')'
    {
	value, ok := signedIntegral(yylex, $5)
	if !ok { goto ret1 }
	v := int(value)
	val, err := tree.NewSampleRowsFuncExpression(v, false, $3, $8)
	if err != nil {
	    yylex.Error(err.Error())
	    goto ret1
	}
	$$ = val
    }
|   SAMPLE '(' expression_list ',' INTEGRAL PERCENT ')'
    {
        value, ok := signedIntegral(yylex, $5)
        if !ok { goto ret1 }
        val, err := tree.NewSamplePercentFuncExpression1(value, false, $3)
        if err != nil {
            yylex.Error(err.Error())
            goto ret1
        }
        $$ = val
    }
|   SAMPLE '(' expression_list ',' FLOAT PERCENT ')'
    {
        val, err := tree.NewSamplePercentFuncExpression2($5.(float64), false, $3)
        if err != nil {
            yylex.Error(err.Error())
            goto ret1
        }
        $$ = val
    }

else_opt:
    {
        $$ = nil
    }
|    ELSE expression
    {
        $$ = $2
    }

expression_opt:
    {
        $$ = nil
    }
|    expression
    {
        $$ = $1
    }

when_clause_list:
    when_clause
    {
        $$ = []*tree.When{$1}
    }
|    when_clause_list when_clause
    {
        $$ = append($1, $2)
    }

when_clause:
    WHEN expression THEN expression
    {
        $$ = &tree.When{
            Cond: $2,
            Val: $4,
        }
    }

mo_cast_type:
    column_type
{
   t := $$
   str := strings.ToLower(t.InternalType.FamilyString)
   if str == "binary" {
        t.InternalType.Scale = -1
   } else if str == "char" {
   	if t.InternalType.DisplayWith == -1 {
   		t.InternalType.FamilyString = "varchar"
   		t.InternalType.Oid = uint32(defines.MYSQL_TYPE_VARCHAR)
   	}
   }
}
|   SIGNED integer_opt
    {
        name := $1
        if $2 != "" {
            name = $2
        }
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.IntFamily,
                FamilyString: name,
                Width:  64,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_LONGLONG),
            },
        }
    }
|   UNSIGNED integer_opt
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.IntFamily,
                FamilyString: $2,
                Width:  64,
                Locale: &locale,
                Unsigned: true,
                Oid:    uint32(defines.MYSQL_TYPE_LONGLONG),
            },
        }
    }

mysql_cast_type:
    decimal_type
|   JSON
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family:       tree.JsonFamily,
                FamilyString: $1,
                Locale:       &locale,
                Oid:          uint32(defines.MYSQL_TYPE_JSON),
            },
        }
    }
|   BINARY length_option_opt
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.StringFamily,
                FamilyString: $1,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_VARCHAR),
                DisplayWith: $2,
                Scale: -1,
            },
        }
    }
|   CHAR length_option_opt
    {
        locale := ""
        oid := uint32(defines.MYSQL_TYPE_STRING)
        familyString := $1
        if $2 == -1 {
            oid = uint32(defines.MYSQL_TYPE_VARCHAR)
            familyString = "varchar"
        }
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.StringFamily,
                FamilyString: familyString,
                Locale: &locale,
                Oid:    oid,
                DisplayWith: $2,
            },
        }
    }
|   CHAR length_option_opt charset_keyword charset_name
    {
        $$ = makeCharsetCastCharType($2, $4)
    }
|   DATE
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.DateFamily,
                FamilyString: $1,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_DATE),
            },
        }
    }
|   YEAR length_opt
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.IntFamily,
                FamilyString: $1,
                DisplayWith: $2,
                Width:  16,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_YEAR),
            },
        }
    }
|   DATETIME timestamp_option_opt
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family:             tree.TimestampFamily,
                Scale:          $2,
                FamilyString: $1,
                DisplayWith: $2,
                TimePrecisionIsSet: false,
                Locale:             &locale,
                Oid:                uint32(defines.MYSQL_TYPE_DATETIME),
            },
        }
    }
|   TIME length_opt
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.TimeFamily,
                FamilyString: $1,
                DisplayWith: $2,
                Scale: $2,
                TimePrecisionIsSet: false,
                Locale: &locale,
                Oid: uint32(defines.MYSQL_TYPE_TIME),
            },
        }
    }
|   SIGNED integer_opt
    {
        name := $1
        if $2 != "" {
            name = $2
        }
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.IntFamily,
                FamilyString: name,
                Width:  64,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_LONGLONG),
            },
        }
    }
|   UNSIGNED integer_opt
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.IntFamily,
                FamilyString: $2,
                Width:  64,
                Locale: &locale,
                Unsigned: true,
                Oid:    uint32(defines.MYSQL_TYPE_LONGLONG),
            },
        }
    }

integer_opt:
    %prec LOWER_THAN_INT
    {
        $$ = ""
    }
|    INTEGER
|    INT

frame_bound:
	frame_bound_start
|   UNBOUNDED FOLLOWING
    {
        $$ = &tree.FrameBound{Type: tree.Following, UnBounded: true}
    }
|   num_literal FOLLOWING
    {
        $$ = &tree.FrameBound{Type: tree.Following, Expr: $1}
    }
|   VALUE_ARG FOLLOWING
    {
        $$ = &tree.FrameBound{Type: tree.Following, Expr: tree.NewParamExpr(yylex.(*Lexer).GetParamIndex())}
    }
|	interval_expr FOLLOWING
	{
		$$ = &tree.FrameBound{Type: tree.Following, Expr: $1}
	}

frame_bound_start:
    CURRENT ROW
    {
        $$ = &tree.FrameBound{Type: tree.CurrentRow}
    }
|   UNBOUNDED PRECEDING
    {
        $$ = &tree.FrameBound{Type: tree.Preceding, UnBounded: true}
    }
|   num_literal PRECEDING
    {
        $$ = &tree.FrameBound{Type: tree.Preceding, Expr: $1}
    }
|   VALUE_ARG PRECEDING
    {
        $$ = &tree.FrameBound{Type: tree.Preceding, Expr: tree.NewParamExpr(yylex.(*Lexer).GetParamIndex())}
    }
|	interval_expr PRECEDING
	{
		$$ = &tree.FrameBound{Type: tree.Preceding, Expr: $1}
	}

frame_type:
    ROWS
    {
        $$ = tree.Rows
    }
|   RANGE
    {
        $$ = tree.Range
    }
|   GROUPS
    {
        $$ = tree.Groups
    }

window_frame_clause:
    frame_type frame_bound_start
    {
        $$ = &tree.FrameClause{
            Type: $1,
            Start: $2,
            End: &tree.FrameBound{Type: tree.CurrentRow},
        }
    }
|   frame_type BETWEEN frame_bound AND frame_bound
    {
        $$ = &tree.FrameClause{
            Type: $1,
            HasEnd: true,
            Start: $3,
            End: $5,
        }
    }

window_frame_clause_opt:
    {
        $$ = nil
    }
|   window_frame_clause
    {
        $$ = $1
    }

window_partition_by:
   PARTITION BY expression_list
    {
        $$ = $3
    }

window_partition_by_opt:
    {
        $$ = nil
    }
|   window_partition_by
    {
        $$ = $1
    }

separator_opt:
    {
        $$ = ","
    }
|   SEPARATOR STRING
    {
       $$ = $2
    }

kmeans_opt:
    {
        $$ = "1,vector_l2_ops,random,false"
    }
|   KMEANS STRING
    {
       $$ = $2
    }

window_spec_opt:
    {
        $$ = nil
    }
|	window_spec

window_spec:
    OVER ident
    {
		$$ = makeWindowSpec($2, nil, nil, nil)
		$$.ReferencedOnly = true
    }
|   OVER '(' window_spec_body ')'
    {
        $$ = $3
    }

window_spec_body:
    window_name_opt window_partition_by_opt order_by_opt window_frame_clause_opt
    {
        $$ = makeWindowSpec($1, $2, $3, $4)
    }

window_name_opt:
    // RANGE remains a non-reserved identifier outside a window specification.
    // Here it must start a frame instead of being consumed as a base-window
    // name; a named window called `range` can still be quoted.
    %prec WINDOW_NAME_EMPTY
    {
        $$ = nil
    }
|   ident
    {
        $$ = $1
    }

window_clause_opt:
    {
        $$ = nil
    }
|   WINDOW window_definition_list
    {
        $$ = $2
    }

window_definition_list:
    window_definition
    {
        $$ = tree.WindowDefinitions{$1}
    }
|   window_definition_list ',' window_definition
    {
        $$ = append($1, $3)
    }

window_definition:
    ident AS '(' window_spec_body ')'
    {
        $$ = &tree.WindowDefinition{Name: $1, Spec: $4}
    }

function_call_aggregate:
    GROUP_CONCAT '(' func_type_opt expression_list order_by_opt separator_opt ')' within_group_opt window_spec_opt {
	        functionName := $1
	        arguments := $4
	        separator := tree.Expr(tree.NewNumVal($6, $6, false, tree.P_char))
	        if strings.EqualFold(functionName, "listagg") {
	            // LISTAGG is a compatibility surface over GROUP_CONCAT. Keep the
	            // spelling in FuncName for deparsing, but bind the canonical name.
	            functionName = "group_concat"
	            if len(arguments) < 1 || len(arguments) > 2 {
	                yylex.Error("listagg requires one value and an optional delimiter")
	                return 1
	            }
	            if len(arguments) == 2 {
	                literal, ok := arguments[1].(*tree.NumVal)
	                if !ok || (literal.ValType != tree.P_char && literal.ValType != tree.P_null) {
	                    yylex.Error("listagg delimiter must be a string literal or NULL")
	                    return 1
	                }
	                separator = arguments[1]
	                arguments = arguments[:1]
	            }
	        }
	        name := tree.NewUnresolvedColName(functionName)
	        if $5 != nil && $8 != nil {
	            yylex.Error($1 + " cannot use both ORDER BY and WITHIN GROUP ORDER BY")
	            return 1
	        }
	        orderBy := $5
	        if $8 != nil {
	            orderBy = $8
	        }
	        yylex.(*Lexer).markDigestOrderBy(orderBy)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: append(arguments, separator),
            Type: $3,
            WindowSpec: $9,
            OrderBy: orderBy,
			WithinGroup: $8 != nil,
        }
    }
|   PERCENTILE_CONT '(' expression ')' within_group_opt window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$3},
            WindowSpec: $6,
            OrderBy: $5,
            WithinGroup: $5 != nil,
        }
    }
|   PERCENTILE_DISC '(' expression ')' within_group_opt window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$3},
            WindowSpec: $6,
            OrderBy: $5,
            WithinGroup: $5 != nil,
        }
    }
|   QUANTILE_EXACT_WEIGHTED '(' func_type_opt expression_list ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $4,
            Type: $3,
            WindowSpec: $6,
        }
    }
|  CLUSTER_CENTERS '(' func_type_opt expression_list order_by_opt kmeans_opt ')' window_spec_opt
      {
  	    name := tree.NewUnresolvedColName($1)
		$$ = &tree.FuncExpr{
		Func: tree.FuncName2ResolvableFunctionReference(name),
        FuncName: tree.NewCStr($1, 1),
		Exprs: append($4,tree.NewNumVal($6, $6, false, tree.P_char)),
		Type: $3,
		WindowSpec: $8,
		OrderBy:$5,
	    }
      }
|   AVG '(' func_type_opt expression  ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$4},
            Type: $3,
            WindowSpec: $6,
        }
    }
|   APPROX_COUNT '(' func_type_opt expression_list ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $4,
            Type: $3,
            WindowSpec: $6,
        }
    }
|   APPROX_COUNT '(' '*' ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        es := tree.NewNumVal("*", "*", false, tree.P_star)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{es},
            WindowSpec: $5,
        }
    }
|   APPROX_COUNT_DISTINCT '(' expression_list ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
            WindowSpec: $5,
        }
    }
|   APPROX_PERCENTILE '(' expression_list ')' within_group_opt window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
            WindowSpec: $6,
            OrderBy: $5,
            WithinGroup: $5 != nil,
        }
    }
|   EWM_MEAN '(' expression_list ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
            WindowSpec: $5,
        }
    }
|   EWM_VAR '(' expression_list ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
            WindowSpec: $5,
        }
    }
|   EWM_STD '(' expression_list ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
            WindowSpec: $5,
        }
    }
|   EWM_COV '(' expression_list ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
            WindowSpec: $5,
        }
    }
|   EWM_CORR '(' expression_list ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
            WindowSpec: $5,
        }
    }
|   BIT_AND '(' func_type_opt expression ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$4},
            Type: $3,
            WindowSpec: $6,
        }
    }
|   BIT_OR '(' func_type_opt expression ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$4},
            Type: $3,
            WindowSpec: $6,
        }
    }
|   BIT_XOR '(' func_type_opt expression ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$4},
            Type: $3,
            WindowSpec: $6,
        }
    }
|   COUNT '(' func_type_opt expression_list ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $4,
            Type: $3,
            WindowSpec: $6,
        }
    }
|   COUNT '(' '*' ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        es := tree.NewNumVal("*", "*", false, tree.P_star)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{es},
            WindowSpec: $5,
        }
    }
|   MAX '(' func_type_opt expression ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$4},
            Type: $3,
            WindowSpec: $6,
        }
    }
|   MIN '(' func_type_opt expression ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$4},
            Type: $3,
            WindowSpec: $6,
        }
    }
|   SUM '(' func_type_opt expression ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$4},
            Type: $3,
            WindowSpec: $6,
        }
    }
|   std_dev_pop '(' func_type_opt expression ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$4},
            Type: $3,
            WindowSpec: $6,
        }
    }
|   STDDEV_SAMP '(' func_type_opt expression ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$4},
            Type: $3,
            WindowSpec: $6,
        }
    }
|   VAR_POP '(' func_type_opt expression ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$4},
            Type: $3,
            WindowSpec: $6,
        }
    }
|   VAR_SAMP '(' func_type_opt expression ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$4},
            Type: $3,
            WindowSpec: $6,
        }
    }
|   MEDIAN '(' func_type_opt expression ')' window_spec_opt
    {
	name := tree.NewUnresolvedColName($1)
	$$ = &tree.FuncExpr{
	    Func: tree.FuncName2ResolvableFunctionReference(name),
        FuncName: tree.NewCStr($1, 1),
	    Exprs: tree.Exprs{$4},
	    Type: $3,
	    WindowSpec: $6,
	}
    }
|   MEDIAN '(' ')' WITHIN GROUP '(' order_by_clause ')' window_spec_opt
    {
	name := tree.NewUnresolvedColName($1)
	$$ = &tree.FuncExpr{
	    Func: tree.FuncName2ResolvableFunctionReference(name),
        FuncName: tree.NewCStr($1, 1),
	    OrderBy: $7,
	    WithinGroup: true,
	    WindowSpec: $9,
	}
    }
|   BITMAP_CONSTRUCT_AGG '(' func_type_opt expression ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$4},
            Type: $3,
            WindowSpec: $6,
        }
    }
|   BITMAP_OR_AGG '(' func_type_opt expression ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$4},
            Type: $3,
            WindowSpec: $6,
        }
    }
|   GROUPING '(' func_type_opt expression_list ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $4,
            Type: $3,
            WindowSpec: $6,
        }
    }
|   JSON_ARRAYAGG '(' func_type_opt expression ')' window_spec_opt
    {
	    functionName := $1
	    if strings.EqualFold(functionName, "array_agg") {
	        // MatrixOne has no general SQL ARRAY value. ARRAY_AGG deliberately
	        // adopts JSON_ARRAYAGG's JSON return contract instead.
	        functionName = "json_arrayagg"
	    }
	    name := tree.NewUnresolvedColName(functionName)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$4},
            Type: $3,
            WindowSpec: $6,
        }
    }
|   JSON_OBJECTAGG '(' func_type_opt expression ',' expression ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$4, $6},
            Type: $3,
            WindowSpec: $8,
        }
    }

std_dev_pop:
    STD
|   STDDEV
|   STDDEV_POP

function_call_generic:
    generic_function_name '(' expression_list_opt ')'
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            IsGeneric: isSQLModeSensitiveFunctionName($1),
            Exprs: $3,
        }
    }
|   generic_function_name '(' expression_list_opt ')' window_spec
    {
        // A user-defined aggregate over a window: the binder refuses OVER on
        // any other function that is not a window function.
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
            WindowSpec: $5,
        }
    }
|   generic_function_name '(' expression_list order_by_clause ')' {
        yylex.(*Lexer).markDigestOrderBy($4)
        // An aggregate's ORDER BY: the binder takes it for a user-defined
        // aggregate and refuses it elsewhere.
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
            OrderBy: $4,
        }
    }
|   FLUSH '(' expression_list_opt ')'
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            IsGeneric: isSQLModeSensitiveFunctionName($1),
            Exprs: $3,
        }
    }
|   SERIAL '(' expression_list_opt ')'
    {
        // `serial` is a keyword (SERIAL column-alias type, see column_def) but
        // the serial(...)/serial_extract(serial(...))/composite-index consumers
        // use it as an ordinary generic function. Keep the generic-call shape
        // of the first arm above so the write/spellings, nesting and arity are
        // byte-identical to what `serial` parsed as before the keyword was
        // introduced (#31748).
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            IsGeneric: isSQLModeSensitiveFunctionName($1),
            Exprs: $3,
        }
    }
|   INTERVAL '(' bit_expr ',' expression_list ')'
    {
        name := tree.NewUnresolvedColName($1)
        exprs := tree.Exprs{$3}
        exprs = append(exprs, $5...)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: exprs,
        }
    }
|   substr_option '(' expression_list_opt ')'
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
        }
    }
|   substr_option '(' expression FROM expression ')'
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$3, $5},
        }
    }
|   substr_option '(' expression FROM expression FOR expression ')'
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$3, $5, $7},
        }
    }
|   EXTRACT '(' time_unit FROM expression ')'
    {
        name := tree.NewUnresolvedColName($1)
        str := strings.ToLower($3)
        timeUinit := tree.NewTimeUnitExpr(str)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{timeUinit, $5},
        }
    }
|   POSITION '(' bit_expr IN bit_expr ')'
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$3, $5},
        }
    }
|   func_not_keyword '(' expression_list_opt ')'
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
        }
    }
|   VARIANCE '(' func_type_opt expression ')' window_spec_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$4},
            Type: $3,
            WindowSpec: $6,
        }
    }
|   NEXTVAL '(' expression_list ')'
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
        }
    }
|   SETVAL '(' expression_list  ')'
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
        }
    }
|   CURRVAL '(' expression_list  ')'
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
        }
    }
|   LASTVAL '('')'
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: nil,
        }
    }
|   TRIM '(' expression ')'
    {
        name := tree.NewUnresolvedColName($1)
        arg0 := tree.NewNumVal(int64(0), "0", false, tree.P_int64)
        arg1 := tree.NewNumVal("both", "both", false, tree.P_char)
        arg2 := tree.NewNumVal(" ", " ", false, tree.P_char)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{arg0, arg1, arg2, $3},
        }
    }
|   TRIM '(' expression FROM expression ')'
    {
        name := tree.NewUnresolvedColName($1)
        arg0 := tree.NewNumVal(int64(1), "1", false, tree.P_int64)
        arg1 := tree.NewNumVal("both", "both", false, tree.P_char)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{arg0, arg1, $3, $5},
        }
    }
|   TRIM '(' trim_direction FROM expression ')'
    {
        name := tree.NewUnresolvedColName($1)
        arg0 := tree.NewNumVal(int64(2), "2", false, tree.P_int64)
        str := strings.ToLower($3)
        arg1 := tree.NewNumVal(str, str, false, tree.P_char)
        arg2 := tree.NewNumVal(" ", " ", false, tree.P_char)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{arg0, arg1, arg2, $5},
        }
    }
|   TRIM '(' trim_direction expression FROM expression ')'
    {
        name := tree.NewUnresolvedColName($1)
        arg0 := tree.NewNumVal(int64(3), "3", false, tree.P_int64)
        str := strings.ToLower($3)
        arg1 := tree.NewNumVal(str, str, false, tree.P_char)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{arg0, arg1, $4, $6},
        }
    }
|   VALUES '(' column_name_unresolved ')'
    {
        name := tree.NewUnresolvedColName($1)
    	$$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$3},
        }
    }
|   VALUES '(' END ')' {
        yylex.(*Lexer).markDigestToken($<pos>3, ID)
        // Syntax: VALUES(<column>) in INSERT ... ON DUPLICATE KEY UPDATE
        // resolves the conflicting row's column value. The ON DUPLICATE KEY
        // UPDATE binder owns this accessor, and the bare END keyword resolves
        // as that column reference only here; every other END use outside its
        // explicitly admitted positions stays rejected.
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{tree.NewUnresolvedName(tree.NewCStr($3, 1))},
        }
    }

trim_direction:
    BOTH
|   LEADING
|   TRAILING

substr_option:
    SUBSTRING
|   SUBSTR
|   MID

time_unit:
    time_stamp_unit
    {
        $$ = $1
    }
|    SECOND_MICROSECOND
|    MINUTE_MICROSECOND
|    MINUTE_SECOND
|    HOUR_MICROSECOND
|    HOUR_SECOND
|    HOUR_MINUTE
|    DAY_MICROSECOND
|    DAY_SECOND
|    DAY_MINUTE
|    DAY_HOUR
|    YEAR_MONTH

time_stamp_unit:
    MICROSECOND
|    SECOND
|    MINUTE
|    HOUR
|    DAY
|    WEEK
|    MONTH
|    QUARTER
|    YEAR
|    SQL_TSI_SECOND
    {
        $$ = "second"
    }
|    SQL_TSI_MINUTE
    {
        $$ = "minute"
    }
|    SQL_TSI_HOUR
    {
        $$ = "hour"
    }
|    SQL_TSI_DAY
    {
        $$ = "day"
    }
|    SQL_TSI_WEEK
    {
        $$ = "week"
    }
|    SQL_TSI_MONTH
    {
        $$ = "month"
    }
|    SQL_TSI_QUARTER
    {
        $$ = "quarter"
    }
|    SQL_TSI_YEAR
    {
        $$ = "year"
    }

get_format_type:
    DATE
|   TIME
|   DATETIME
|   TIMESTAMP

function_call_nonkeyword:
    CURTIME datetime_scale
    {
        name := tree.NewUnresolvedColName($1)
        var es tree.Exprs = nil
        if $2 != nil {
            es = append(es, $2)
        }
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: es,
        }
    }
|   SYSDATE datetime_scale
    {
        name := tree.NewUnresolvedColName($1)
        var es tree.Exprs = nil
        if $2 != nil {
            es = append(es, $2)
        }
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: es,
        }
    }
|	TIMESTAMPDIFF '(' time_stamp_unit ',' expression ',' expression ')'
	{
        name := tree.NewUnresolvedColName($1)
        str := strings.ToLower($3)
        arg1 := tree.NewTimeUnitExpr(str)
		$$ =  &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{arg1, $5, $7},
        }
	}
|	TIMESTAMPADD '(' time_stamp_unit ',' expression ',' expression ')'
	{
        name := tree.NewUnresolvedColName($1)
        str := strings.ToLower($3)
        arg1 := tree.NewTimeUnitExpr(str)
		$$ =  &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{arg1, $5, $7},
        }
	}
|	GET_FORMAT '(' get_format_type ',' expression ')'
	{
        name := tree.NewUnresolvedColName($1)
        str := strings.ToUpper($3)
        arg1 := tree.NewNumVal(str, str, false, tree.P_char)
		$$ =  &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{arg1, $5},
        }
	}
function_call_keyword:
    name_confict '(' expression_list_opt ')'
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
        }
    }
|   name_braces braces_opt
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
        }
    }
|   SCHEMA '('')'
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
        }
    }
|   name_datetime_scale datetime_scale_opt
    {
        name := tree.NewUnresolvedColName($1)
        var es tree.Exprs = nil
        if $2 != nil {
            es = append(es, $2)
        }
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: es,
        }
    }
|   CHAR '(' expression_list ')'
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
        }
    }
|   CHAR '(' expression_list USING charset_name ')'
    {
        charName := tree.NewUnresolvedColName($1)
        charExpr := &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(charName),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
        }
        charset := tree.NewNumVal($5, $5, false, tree.P_char)
        name := tree.NewUnresolvedColName("convert")
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr("convert", 1),
            Exprs: tree.Exprs{charExpr, charset},
        }
    }
|   DATE STRING {
        val := tree.NewNumVal($2, $2, false, tree.P_char)
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{val},
        }
        yylex.(*Lexer).markDigestLiteral($$, digestValue)
    }
|   TIME STRING {
        val := tree.NewNumVal($2, $2, false, tree.P_char)
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{val},
        }
        yylex.(*Lexer).markDigestLiteral($$, digestValue)
    }
|   INSERT '(' expression_list_opt ')'
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
        }
    }
|   MOD '(' bit_expr ',' bit_expr ')'
    {
        es := tree.Exprs{$3}
        es = append(es, $5)
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: es,
        }
    }
|   PASSWORD '(' expression_list_opt ')'
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
        }
    }
|   TIMESTAMP STRING {
        val := tree.NewNumVal($2, $2, false, tree.P_char)
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{val},
        }
        yylex.(*Lexer).markDigestLiteral($$, digestValue)
    }
|   BITMAP_BIT_POSITION '(' expression_list_opt ')'
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
        }
    }
|   BITMAP_BUCKET_NUMBER '(' expression_list_opt ')'
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
        }
    }
|   BITMAP_COUNT '(' expression_list_opt ')'
    {
        name := tree.NewUnresolvedColName($1)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: $3,
        }
    }

datetime_scale_opt:
    {
        $$ = nil
    }
|   datetime_scale
    {
        $$ = $1
    }

datetime_scale:
   '(' ')'
    {
        $$ = nil
    }
|   '(' INTEGRAL ')'
    {
        ival, errStr := util.GetInt64($2)
        if errStr != "" {
            yylex.Error(errStr)
            goto ret1
        }
        str := fmt.Sprintf("%v", $2)
        $$ = tree.NewNumVal(ival, str, false, tree.P_int64)
    }

name_datetime_scale:
    CURRENT_TIME
|   CURRENT_TIMESTAMP
|   LOCALTIME
|   LOCALTIMESTAMP
|   UTC_TIME
|   UTC_TIMESTAMP

braces_opt:
    {}
|   '(' ')'
    {}

name_braces:
    CURRENT_USER
|   CURRENT_DATE
|   CURRENT_ROLE
|   UTC_DATE

name_confict:
    ASCII
|   CHARSET
|   COALESCE
|   COLLATION
|   DATE
|   DATABASE
|   DAY
|   DEDUP
|   HOUR
|   IF
|   FORMAT
|   JSON_TABLE_EMPTY
|   LEFT
|   MICROSECOND
|   MINUTE
|   MONTH
|   QUARTER
|   POINT
|   REPEAT
|   REPLACE
|   REVERSE
|   RESPECT
|   RIGHT
|   ROW_COUNT
|   SECOND
|   TIME
|   TIMESTAMP
|   TRUNCATE
|   USER
|   WEEK
|   YEAR
|   UUID

interval_expr:
    INTERVAL expression time_unit
    {
        name := tree.NewUnresolvedColName($1)
        str := strings.ToLower($3)
        arg2 := tree.NewTimeUnitExpr(str)
        $$ = &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(name),
            FuncName: tree.NewCStr($1, 1),
            Exprs: tree.Exprs{$2, arg2},
        }
    }

func_type_opt:
    {
        $$ = tree.FUNC_TYPE_DEFAULT
    }
|   DISTINCT
    {
        $$ = tree.FUNC_TYPE_DISTINCT
    }
|   ALL
    {
        $$ = tree.FUNC_TYPE_ALL
    }

tuple_expression:
    '(' expression_list ')' {
        yylex.(*Lexer).markDigestList($<pos>1, $<pos>3, $2, digestInList)
        $$ = tree.NewTuple($2)
    }

expression_list_opt:
    {
        $$ = nil
    }
|   expression_list
    {
        $$ = $1
    }

value_expression_list:
    value_expression
    {
        $$ = tree.Exprs{$1}
    }
|   value_expression_list ',' value_expression
    {
        $$ = append($1, $3)
    }

expression_list:
    expression
    {
        $$ = tree.Exprs{$1}
    }
|   expression_list ',' expression
    {
        $$ = append($1, $3)
    }

// See https://dev.mysql.com/doc/refman/8.0/en/expressions.html
expression:
    expression AND expression %prec AND
    {
        $$ = tree.NewAndExpr($1, $3)
    }
|   expression OR expression %prec OR
    {
        $$ = tree.NewOrExpr($1, $3)
    }
|   expression XOR expression %prec XOR
    {
        $$ = tree.NewXorExpr($1, $3)
    }
|   NOT expression %prec NOT
    {
        $$ = tree.NewNotExpr($2)
    }
|   boolean_primary
    {
        $$ = $1
    }

value_expression:
    expression {
        $$ = $1
    }
|   MAXVALUE
    {
        $$ = tree.NewMaxValue()
    }

boolean_primary:
    boolean_primary IS NULL %prec IS
    {
        $$ = tree.NewIsNullExpr($1)
    }
|   boolean_primary IS NOT NULL %prec IS
    {
        $$ = tree.NewIsNotNullExpr($1)
    }
|   boolean_primary IS HIGH_NOT NULL %prec IS
    {
        $$ = tree.NewIsNotNullExpr($1)
    }
|   boolean_primary IS UNKNOWN %prec IS
    {
        $$ = tree.NewIsUnknownExpr($1)
    }
|   boolean_primary IS NOT UNKNOWN %prec IS
    {
        $$ = tree.NewIsNotUnknownExpr($1)
    }
|   boolean_primary IS HIGH_NOT UNKNOWN %prec IS
    {
        $$ = tree.NewIsNotUnknownExpr($1)
    }
|   boolean_primary IS TRUE %prec IS
    {
        $$ = tree.NewIsTrueExpr($1)
    }
|   boolean_primary IS NOT TRUE %prec IS
    {
        $$ = tree.NewIsNotTrueExpr($1)
    }
|   boolean_primary IS HIGH_NOT TRUE %prec IS
    {
        $$ = tree.NewIsNotTrueExpr($1)
    }
|   boolean_primary IS FALSE %prec IS
    {
        $$ = tree.NewIsFalseExpr($1)
    }
|   boolean_primary IS NOT FALSE %prec IS
    {
        $$ = tree.NewIsNotFalseExpr($1)
    }
|   boolean_primary IS HIGH_NOT FALSE %prec IS
    {
        $$ = tree.NewIsNotFalseExpr($1)
    }
|   boolean_primary comparison_operator predicate %prec '='
    {
        $$ = tree.NewComparisonExpr($2, $1, $3)
    }
|   boolean_primary comparison_operator and_or_some subquery %prec '='
    {
        $$ = tree.NewSubqueryComparisonExpr($2, $3, $1, $4)
        $$ = tree.NewSubqueryComparisonExpr($2, $3, $1, $4)
    }
|   predicate

predicate:
    bit_expr IN col_tuple
    {
        $$ = tree.NewComparisonExpr(tree.IN, $1, $3)
    }
|   bit_expr NOT IN col_tuple
    {
        $$ = tree.NewComparisonExpr(tree.NOT_IN, $1, $4)
    }
|   bit_expr HIGH_NOT IN col_tuple
    {
        $$ = tree.NewComparisonExpr(tree.NOT_IN, $1, $4)
    }
|   bit_expr MEMBER opt_of '(' simple_expr ')' %prec IN
    {
        $$ = tree.NewComparisonExpr(tree.MEMBER_OF, $1, $5)
    }
|   bit_expr SOUNDS LIKE bit_expr %prec LIKE
    {
        left := &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("soundex")),
            FuncName: tree.NewCStr("soundex", 1),
            Exprs: tree.Exprs{$1},
        }
        right := &tree.FuncExpr{
            Func: tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("soundex")),
            FuncName: tree.NewCStr("soundex", 1),
            Exprs: tree.Exprs{$4},
        }
        $$ = tree.NewComparisonExpr(tree.EQUAL, left, right)
    }
|   bit_expr LIKE simple_expr like_escape_opt
    {
        $$ = tree.NewComparisonExprWithEscape(tree.LIKE, $1, $3, $4)
    }
|   bit_expr NOT LIKE simple_expr like_escape_opt
    {
        $$ = tree.NewComparisonExprWithEscape(tree.NOT_LIKE, $1, $4, $5)
    }
|   bit_expr HIGH_NOT LIKE simple_expr like_escape_opt
    {
        $$ = tree.NewComparisonExprWithEscape(tree.NOT_LIKE, $1, $4, $5)
    }
|   bit_expr ILIKE simple_expr like_escape_opt
    {
        $$ = tree.NewComparisonExprWithEscape(tree.ILIKE, $1, $3, $4)
    }
|   bit_expr NOT ILIKE simple_expr like_escape_opt
    {
        $$ = tree.NewComparisonExprWithEscape(tree.NOT_ILIKE, $1, $4, $5)
    }
|   bit_expr HIGH_NOT ILIKE simple_expr like_escape_opt
    {
        $$ = tree.NewComparisonExprWithEscape(tree.NOT_ILIKE, $1, $4, $5)
    }
|   bit_expr REGEXP bit_expr
    {
        $$ = tree.NewComparisonExpr(tree.REG_MATCH, $1, $3)
    }
|   bit_expr NOT REGEXP bit_expr
    {
        $$ = tree.NewComparisonExpr(tree.NOT_REG_MATCH, $1, $4)
    }
|   bit_expr HIGH_NOT REGEXP bit_expr
    {
        $$ = tree.NewComparisonExpr(tree.NOT_REG_MATCH, $1, $4)
    }
|   bit_expr BETWEEN bit_expr AND predicate
    {
        $$ = tree.NewRangeCond(false, $1, $3, $5)
    }
|   bit_expr NOT BETWEEN bit_expr AND predicate
    {
        $$ = tree.NewRangeCond(true, $1, $4, $6)
    }
|   bit_expr HIGH_NOT BETWEEN bit_expr AND predicate
    {
        $$ = tree.NewRangeCond(true, $1, $4, $6)
    }
|   bit_expr %prec LOWER_THAN_COMMA

like_escape_opt:
    {
        $$ = nil
    }
|   ESCAPE simple_expr
    {
        $$ = $2
    }

opt_of:
    /* EMPTY */
|   OF

col_tuple:
    tuple_expression
    {
        $$ = $1
    }
|   subquery
    {
        $$ = $1
    }
// |   LIST_ARG

and_or_some:
    ALL
    {
        $$ = tree.ALL
    }
|    ANY
    {
        $$ = tree.ANY
    }
|    SOME
    {
        $$ = tree.SOME
    }

comparison_operator:
    '='
    {
        $$ = tree.EQUAL
    }
|   '<'
    {
        $$ = tree.LESS_THAN
    }
|   '>'
    {
        $$ = tree.GREAT_THAN
    }
|   LE
    {
        $$ = tree.LESS_THAN_EQUAL
    }
|   GE
    {
        $$ = tree.GREAT_THAN_EQUAL
    }
|   NE
    {
        $$ = tree.NOT_EQUAL
    }
|   NULL_SAFE_EQUAL
    {
        $$ = tree.NULL_SAFE_EQUAL
    }

keys:
    PRIMARY KEY
    {
        $$ = tree.NewAttributePrimaryKey()
    }
|   UNIQUE KEY
    {
        $$ = tree.NewAttributeUniqueKey()
    }
|   UNIQUE
    {
        $$ = tree.NewAttributeUnique()
    }
|   KEY
    {
        $$ = tree.NewAttributeKey()
    }

num_literal:
    INTEGRAL
    {
        str := $<str>1
        switch v := $1.(type) {
        case uint64:
            $$ = tree.NewNumVal(v, str, false, tree.P_uint64)
        case int64:
            $$ = tree.NewNumVal(v, str, false, tree.P_int64)
        default:
            yylex.Error("parse integral fail")
            goto ret1
        }
    }
|   FLOAT
    {
        fval := $1.(float64)
        $$ = tree.NewNumVal(fval, yylex.(*Lexer).scanner.LastToken, false, tree.P_float64)
    }
|   DECIMAL_VALUE
    {
        $$ = tree.NewNumVal($1, $1, false, tree.P_decimal)
    }

literal:
    STRING
    {
        $$ = tree.NewNumVal($1, $1, false, tree.P_char)
    }
|   INTEGRAL {
        str := $<str>1
        switch v := $1.(type) {
        case uint64:
            $$ = tree.NewNumVal(v, str, false, tree.P_uint64)
        case int64:
            $$ = tree.NewNumVal(v, str, false, tree.P_int64)
        default:
            yylex.Error("parse integral fail")
            goto ret1
        }
        yylex.(*Lexer).markDigestInteger($<pos>1, $$)
    }
|   FLOAT
    {
        fval := $1.(float64)
        $$ = tree.NewNumVal(fval, yylex.(*Lexer).scanner.LastToken, false, tree.P_float64)
    }
|   TRUE
    {
        $$ = tree.NewNumVal(true, "true", false, tree.P_bool)
    }
|   FALSE
    {
        $$ = tree.NewNumVal(false, "false", false, tree.P_bool)
    }
|   NULL {
        yylex.(*Lexer).markDigestToken($<pos>1, STRING)
        $$ = tree.NewNumVal("null", "null", false, tree.P_null)
    }
|   HEXNUM
    {
        $$ = tree.NewNumVal($1, $1, false, tree.P_hexnum)
    }
|   UNDERSCORE_BINARY HEXNUM
    {
        $$ = tree.NewNumVal($2, $2, false, tree.P_ScoreBinaryHexnum)
    }
|   DECIMAL_VALUE
    {
        $$ = tree.NewNumVal($1, $1, false, tree.P_decimal)
    }
|   BIT_LITERAL
    {
        $$ = tree.NewNumVal($1, $1, false, tree.P_bit)
    }
|   VALUE_ARG
    {
        $$ = tree.NewParamExpr(yylex.(*Lexer).GetParamIndex())
    }
|   UNDERSCORE_BINARY STRING
    {
        $$ = tree.NewNumVal($2, $2, false, tree.P_ScoreBinary)
    }

column_type:
    numeric_type unsigned_opt zero_fill_opt
    {
        $$ = $1
        $$.InternalType.Unsigned = $2
        $$.InternalType.Zerofill = $3
    }
|   char_type
|   time_type
|   spatial_type
|   ARRAY '(' column_type ')'
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.ArrayFamily,
                FamilyString: $1,
                Locale: &locale,
                Oid:uint32(defines.MYSQL_TYPE_TYPED_ARRAY),
                ArrayContents: $3,
            },
        }
    }

numeric_type:
    int_type length_opt
    {
        $$ = $1
        $$.InternalType.DisplayWith = $2
    }
|   decimal_type
    {
        $$ = $1
    }

int_type:
    BIT
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.BitFamily,
                FamilyString: $1,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_BIT),
            },
        }
    }
|   BOOL
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.BoolFamily,
                FamilyString: $1,
                Locale: &locale,
                Oid:uint32(defines.MYSQL_TYPE_BOOL),
            },
        }
    }
|   BOOLEAN
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.BoolFamily,
                FamilyString: $1,
                Locale: &locale,
                Oid:uint32(defines.MYSQL_TYPE_BOOL),
            },
        }
    }
|   INT1
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.IntFamily,
                FamilyString: $1,
                Width:  8,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_TINY),
            },
        }
    }
|   TINYINT
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.IntFamily,
                FamilyString: $1,
                Width:  8,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_TINY),
            },
        }
    }
|   INT2
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.IntFamily,
                FamilyString: $1,
                Width:  16,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_SHORT),
            },
        }
    }
|   SMALLINT
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.IntFamily,
                FamilyString: $1,
                Width:  16,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_SHORT),
            },
        }
    }
|   INT3
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.IntFamily,
                FamilyString: $1,
                Width:  24,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_INT24),
            },
        }
    }
|   MEDIUMINT
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.IntFamily,
                FamilyString: $1,
                Width:  24,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_INT24),
            },
        }
    }
|   INT4
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.IntFamily,
                FamilyString: $1,
                Width:  32,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_LONG),
            },
        }
    }
|   INT
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.IntFamily,
                FamilyString: $1,
                Width:  32,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_LONG),
            },
        }
    }
|   INTEGER
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.IntFamily,
                FamilyString: $1,
                Width:  32,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_LONG),
            },
        }
    }
|   INT8
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.IntFamily,
                FamilyString: $1,
                Width:  64,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_LONGLONG),
            },
        }
    }
|   BIGINT
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.IntFamily,
                FamilyString: $1,
                Width:  64,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_LONGLONG),
            },
        }
    }

decimal_type:
    DOUBLE float_length_opt
    {
        locale := ""
        if $2.DisplayWith > 255 {
            yylex.Error("Display width for double out of range (max = 255)")
            goto ret1
        }
        if $2.Scale > 30 {
            yylex.Error("Display scale for double out of range (max = 30)")
            goto ret1
        }
        if $2.Scale != tree.NotDefineDec && $2.Scale > $2.DisplayWith {
            yylex.Error("For float(M,D), double(M,D) or decimal(M,D), M must be >= D")
                goto ret1
        }
        $$ = &tree.T{
            InternalType: tree.InternalType{
        		Family: tree.FloatFamily,
                FamilyString: $1,
        		Width:  64,
        		Locale: &locale,
       			Oid: uint32(defines.MYSQL_TYPE_DOUBLE),
                DisplayWith: $2.DisplayWith,
                Scale: $2.Scale,
        	},
        }
    }
|   DOUBLE PRECISION float_length_opt
    {
        // DOUBLE PRECISION is the SQL-standard synonym for DOUBLE (float64).
        locale := ""
        if $3.DisplayWith > 255 {
            yylex.Error("Display width for double out of range (max = 255)")
            goto ret1
        }
        if $3.Scale > 30 {
            yylex.Error("Display scale for double out of range (max = 30)")
            goto ret1
        }
        if $3.Scale != tree.NotDefineDec && $3.Scale > $3.DisplayWith {
            yylex.Error("For float(M,D), double(M,D) or decimal(M,D), M must be >= D")
                goto ret1
        }
        $$ = &tree.T{
            InternalType: tree.InternalType{
        		Family: tree.FloatFamily,
                FamilyString: $1,
        		Width:  64,
        		Locale: &locale,
       			Oid: uint32(defines.MYSQL_TYPE_DOUBLE),
                DisplayWith: $3.DisplayWith,
                Scale: $3.Scale,
        	},
        }
    }
|   FLOAT_TYPE float_length_opt
    {
        locale := ""
        if $2.DisplayWith > 255 {
            yylex.Error("Display width for float out of range (max = 255)")
            goto ret1
        }
        if $2.Scale > 30 {
            yylex.Error("Display scale for float out of range (max = 30)")
            goto ret1
        }
        if $2.Scale != tree.NotDefineDec && $2.Scale > $2.DisplayWith {
        yylex.Error("For float(M,D), double(M,D) or decimal(M,D), M must be >= D")
        	goto ret1
        }
        if $2.Scale == tree.NotDefineDec && $2.DisplayWith > 24 {
            $$ = &tree.T{
            	InternalType: tree.InternalType{
            		Family: tree.FloatFamily,
            		FamilyString: $1,
            		Width:  64,
            		Locale: &locale,
           			Oid:    uint32(defines.MYSQL_TYPE_DOUBLE),
            		DisplayWith: $2.DisplayWith,
            		Scale: $2.Scale,
            	},
            }
        } else {
            $$ = &tree.T{
            	InternalType: tree.InternalType{
            		Family: tree.FloatFamily,
            		FamilyString: $1,
            		Width:  32,
            		Locale: &locale,
            		Oid:    uint32(defines.MYSQL_TYPE_FLOAT),
            		DisplayWith: $2.DisplayWith,
            		Scale: $2.Scale,
            	},
            }
        }
    }

|   DECIMAL decimal_length_opt
    {
        locale := ""
        if $2.Scale != tree.NotDefineDec && $2.Scale > $2.DisplayWith {
        yylex.Error("For float(M,D), double(M,D) or decimal(M,D), M must be >= D")
        goto ret1
        }
        if $2.DisplayWith > 65 || $2.DisplayWith < 0 {
            yylex.Error("For decimal(M), M must between 0 and 65.")
                goto ret1
        } else if $2.DisplayWith <= 16 {
            $$ = &tree.T{
            InternalType: tree.InternalType{
            Family: tree.FloatFamily,
            FamilyString: $1,
            Width:  64,
            Locale: &locale,
            Oid:    uint32(defines.MYSQL_TYPE_DECIMAL),
            DisplayWith: $2.DisplayWith,
            Scale: $2.Scale,
            },
        }
        } else if $2.DisplayWith <= 38 {
            $$ = &tree.T{
            InternalType: tree.InternalType{
            Family: tree.FloatFamily,
            FamilyString: $1,
            Width:  128,
            Locale: &locale,
            Oid:    uint32(defines.MYSQL_TYPE_DECIMAL),
            DisplayWith: $2.DisplayWith,
            Scale: $2.Scale,
            },
                }
        } else {
            $$ = &tree.T{
            InternalType: tree.InternalType{
            Family: tree.FloatFamily,
            FamilyString: $1,
            Width:  256,
            Locale: &locale,
            Oid:    uint32(defines.MYSQL_TYPE_DECIMAL),
            DisplayWith: $2.DisplayWith,
            Scale: $2.Scale,
            },
                }
        }
    }
|   NUMERIC decimal_length_opt
    {
        locale := ""
        if $2.Scale != tree.NotDefineDec && $2.Scale > $2.DisplayWith {
        yylex.Error("For float(M,D), double(M,D) or decimal(M,D), M must be >= D")
        goto ret1
        }
        if $2.DisplayWith > 65 || $2.DisplayWith < 0 {
            yylex.Error("For decimal(M), M must between 0 and 65.")
                goto ret1
        } else if $2.DisplayWith <= 16 {
            $$ = &tree.T{
            InternalType: tree.InternalType{
            Family: tree.FloatFamily,
            FamilyString: $1,
            Width:  64,
            Locale: &locale,
            Oid:    uint32(defines.MYSQL_TYPE_DECIMAL),
            DisplayWith: $2.DisplayWith,
            Scale: $2.Scale,
            },
        }
        } else if $2.DisplayWith <= 38 {
            $$ = &tree.T{
            InternalType: tree.InternalType{
            Family: tree.FloatFamily,
            FamilyString: $1,
            Width:  128,
            Locale: &locale,
            Oid:    uint32(defines.MYSQL_TYPE_DECIMAL),
            DisplayWith: $2.DisplayWith,
            Scale: $2.Scale,
            },
                }
        } else {
            $$ = &tree.T{
            InternalType: tree.InternalType{
            Family: tree.FloatFamily,
            FamilyString: $1,
            Width:  256,
            Locale: &locale,
            Oid:    uint32(defines.MYSQL_TYPE_DECIMAL),
            DisplayWith: $2.DisplayWith,
            Scale: $2.Scale,
            },
                }
        }
    }
|   REAL float_length_opt
    {
        locale := ""
        width := int32(64)
        oid := uint32(defines.MYSQL_TYPE_DOUBLE)
        if yylex.(*Lexer).HasSQLMode(SQLModeRealAsFloat) {
            width = 32
            oid = uint32(defines.MYSQL_TYPE_FLOAT)
        }
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.FloatFamily,
                FamilyString: $1,
                Width:  width,
                Locale: &locale,
                Oid:    oid,
                DisplayWith: $2.DisplayWith,
                Scale: $2.Scale,
            },
        }
    }

time_type:
    DATE
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.DateFamily,
                FamilyString: $1,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_DATE),
            },
        }
    }
|   TIME timestamp_option_opt
    {
        locale := ""
        if $2 < 0 || $2 > 6 {
            yylex.Error("For Time(fsp), fsp must in [0, 6]")
            goto ret1
        } else {
            $$ = &tree.T{
                InternalType: tree.InternalType{
                Family: tree.TimeFamily,
                Scale: $2,
                FamilyString: $1,
                DisplayWith: $2,
                TimePrecisionIsSet: true,
                Locale: &locale,
                Oid: uint32(defines.MYSQL_TYPE_TIME),
                },
            }
        }
    }
|   TIMESTAMP timestamp_option_opt
    {
        locale := ""
        if $2 < 0 || $2 > 6 {
            yylex.Error("For Timestamp(fsp), fsp must in [0, 6]")
            goto ret1
        } else {
            $$ = &tree.T{
                InternalType: tree.InternalType{
                Family: tree.TimestampFamily,
                Scale: $2,
                FamilyString: $1,
                DisplayWith: $2,
                TimePrecisionIsSet: true,
                Locale:  &locale,
                Oid: uint32(defines.MYSQL_TYPE_TIMESTAMP),
                },
            }
        }
    }
|   DATETIME timestamp_option_opt
    {
        locale := ""
        if $2 < 0 || $2 > 6 {
            yylex.Error("For Datetime(fsp), fsp must in [0, 6]")
            goto ret1
        } else {
            $$ = &tree.T{
                InternalType: tree.InternalType{
                Family: tree.TimestampFamily,
                Scale: $2,
                FamilyString: $1,
                DisplayWith: $2,
                TimePrecisionIsSet: true,
                Locale: &locale,
                Oid: uint32(defines.MYSQL_TYPE_DATETIME),
                },
            }
        }
    }
|   YEAR length_opt
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.IntFamily,
                FamilyString: $1,
                DisplayWith: $2,
                Width:  16,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_YEAR),
            },
        }
    }

char_type:
    CHAR length_option_opt
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.StringFamily,
                FamilyString: $1,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_STRING),
                DisplayWith: $2,
            },
        }
    }
|   VARCHAR length_option_opt
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.StringFamily,
                Locale: &locale,
                FamilyString: $1,
                DisplayWith: $2,
                Oid:    uint32(defines.MYSQL_TYPE_VARCHAR),
            },
        }
    }
|   BINARY length_option_opt
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.StringFamily,
                FamilyString: $1,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_VARCHAR),
                DisplayWith: $2,
            },
        }
    }
|   VARBINARY length_option_opt
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.StringFamily,
                Locale: &locale,
                FamilyString: $1,
                DisplayWith: $2,
                Oid:    uint32(defines.MYSQL_TYPE_VARCHAR),
            },
        }
    }
|   LONG VARCHAR
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.BlobFamily,
                FamilyString: "mediumtext",
                Locale: &locale,
                Oid: uint32(defines.MYSQL_TYPE_TEXT),
            },
        }
    }
|   LONG VARBINARY
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.BlobFamily,
                FamilyString: "mediumblob",
                Locale: &locale,
                Oid: uint32(defines.MYSQL_TYPE_MEDIUM_BLOB),
            },
        }
    }
|   DATALINK
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.BlobFamily,
                FamilyString: $1,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_TEXT),
            },
        }
    }
|   TEXT length_opt
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.BlobFamily,
                FamilyString: $1,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_TEXT),
                DisplayWith: $2,
            },
        }
    }
|   TINYTEXT
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.BlobFamily,
                FamilyString: $1,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_TEXT),
            },
        }
    }
|   MEDIUMTEXT
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.BlobFamily,
                FamilyString: $1,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_TEXT),
            },
        }
    }
|   LONGTEXT
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.BlobFamily,
                FamilyString: $1,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_TEXT),
            },
        }
    }
|   BLOB length_opt
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.BlobFamily,
                FamilyString: $1,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_BLOB),
                DisplayWith: $2,
            },
        }
    }
|   TINYBLOB
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.BlobFamily,
                FamilyString: $1,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_TINY_BLOB),
            },
        }
    }
|   MEDIUMBLOB
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.BlobFamily,
                FamilyString: $1,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_MEDIUM_BLOB),
            },
        }
    }
|   LONGBLOB
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.BlobFamily,
                FamilyString: $1,
                Locale: &locale,
                Oid:    uint32(defines.MYSQL_TYPE_LONG_BLOB),
            },
        }
    }
|   JSON
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.JsonFamily,
                FamilyString: $1,
                Locale: &locale,
                Oid:uint32(defines.MYSQL_TYPE_JSON),
            },
        }
    }
|   VECF32 length_option_opt
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.ArrayFamily,
                Locale: &locale,
                FamilyString: $1,
                DisplayWith: $2,
                Oid:uint32(defines.MYSQL_TYPE_VARCHAR),
            },
        }
    }
|   VECF64 length_option_opt
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.ArrayFamily,
                Locale: &locale,
                FamilyString: $1,
                DisplayWith: $2,
                Oid:uint32(defines.MYSQL_TYPE_VARCHAR),
            },
        }
    }
|   VECBF16 length_option_opt
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.ArrayFamily,
                Locale: &locale,
                FamilyString: $1,
                DisplayWith: $2,
                Oid:uint32(defines.MYSQL_TYPE_VARCHAR),
            },
        }
    }
|   VECF16 length_option_opt
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.ArrayFamily,
                Locale: &locale,
                FamilyString: $1,
                DisplayWith: $2,
                Oid:uint32(defines.MYSQL_TYPE_VARCHAR),
            },
        }
    }
|   VECINT8 length_option_opt
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.ArrayFamily,
                Locale: &locale,
                FamilyString: $1,
                DisplayWith: $2,
                Oid:uint32(defines.MYSQL_TYPE_VARCHAR),
            },
        }
    }
|   VECUINT8 length_option_opt
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.ArrayFamily,
                Locale: &locale,
                FamilyString: $1,
                DisplayWith: $2,
                Oid:uint32(defines.MYSQL_TYPE_VARCHAR),
            },
        }
    }
|   VECF8 length_option_opt
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.ArrayFamily,
                Locale: &locale,
                FamilyString: $1,
                DisplayWith: $2,
                Oid:uint32(defines.MYSQL_TYPE_VARCHAR),
            },
        }
    }
|   VECF4 length_option_opt
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.ArrayFamily,
                Locale: &locale,
                FamilyString: $1,
                DisplayWith: $2,
                Oid:uint32(defines.MYSQL_TYPE_VARCHAR),
            },
        }
    }
|   BF16
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.FloatFamily,
                FamilyString: $1,
                Width: 16,
                Locale: &locale,
                Oid: uint32(defines.MYSQL_TYPE_FLOAT),
            },
        }
    }
|   FLOAT16
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.FloatFamily,
                FamilyString: $1,
                Width: 16,
                Locale: &locale,
                Oid: uint32(defines.MYSQL_TYPE_FLOAT),
            },
        }
    }
|   FLOAT8
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.FloatFamily,
                FamilyString: $1,
                Width: 8,
                Locale: &locale,
                Oid: uint32(defines.MYSQL_TYPE_FLOAT),
            },
        }
    }
|   FLOAT4
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.FloatFamily,
                FamilyString: $1,
                Width: 4,
                Locale: &locale,
                Oid: uint32(defines.MYSQL_TYPE_FLOAT),
            },
        }
    }
| ENUM '(' enum_values ')'
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.EnumFamily,
                FamilyString: $1,
                Locale: &locale,
                Oid:uint32(defines.MYSQL_TYPE_ENUM),
                EnumValues: $3,
            },
        }
    }
|   SET '(' enum_values ')'
    {
        locale := ""
        $$ = &tree.T{
            InternalType: tree.InternalType{
                Family: tree.SetFamily,
                FamilyString: $1,
                Locale: &locale,
                Oid:uint32(defines.MYSQL_TYPE_SET),
                EnumValues: $3,
            },
        }
    }
|  UUID
    {
       locale := ""
        $$ = &tree.T{
         InternalType: tree.InternalType{
        Family: tree.UuidFamily,
           FamilyString: $1,
        Width:  128,
        Locale: &locale,
        Oid:    uint32(defines.MYSQL_TYPE_UUID),
    },
    }
}

do_stmt:
    do_param_start do_expression_list
    {
        $$ = &tree.Do{
            Exprs:               $2,
            HasParameterMarkers: yylex.(*Lexer).paramIndex > $1,
        }
    }

do_param_start:
    DO
    {
        $$ = yylex.(*Lexer).paramIndex
    }

do_expression_list:
    do_expression
    {
        $$ = []tree.DoExpr{$1}
    }
|   do_expression_list ',' do_expression
    {
        $$ = append($1, $3)
    }

do_expression:
    expression
    {
        $$ = tree.DoExpr{Expr: $1}
    }
|   user_variable ASSIGNMENT expression
    {
        $$ = tree.DoExpr{Target: $1, Expr: $3}
    }

perform_stmt:
    PERFORM perform_select {
        yylex.(*Lexer).markDigestOrderBy($2.OrderBy)
        $2.IsPerform = true
        if intoErr := tree.ValidatePerformSelectIntoPlacement($2); intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
        $$ = $2
    }

perform_select:
    simple_select time_window_opt order_by_opt query_limit_opt rank_opt select_into_param_opt select_lock_opt
    {
        $$ = &tree.Select{Select: $1, TimeWindow: $2, OrderBy: $3, Limit: $4, RankOption: $5, Ep: tree.SelectIntoExportOr($1, $6.Export), IntoVars: $6.UserVars, SelectLockInfo: $7}
        if intoErr := tree.ValidatePerformSelectIntoPlacement($$); intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
    }
|   with_clause simple_select time_window_opt order_by_opt query_limit_opt rank_opt select_into_param_opt select_lock_opt
    {
        $$ = &tree.Select{Select: $2, TimeWindow: $3, OrderBy: $4, Limit: $5, RankOption: $6, Ep: tree.SelectIntoExportOr($2, $7.Export), IntoVars: $7.UserVars, SelectLockInfo: $8, With: $1}
        if intoErr := tree.ValidatePerformSelectIntoPlacement($$); intoErr != "" {
            yylex.Error(intoErr)
            return 1
        }
    }

declare_stmt:
    DECLARE var_name_list column_type
    {
        $$ = &tree.Declare {
            Variables: $2,
            ColumnType: $3,
            DefaultVal: tree.NewNumVal("null", "null", false, tree.P_null),
        }
    }
    |
    DECLARE var_name_list column_type DEFAULT expression
    {
        $$ = &tree.Declare {
            Variables: $2,
            ColumnType: $3,
            DefaultVal: $5,
        }
    }

spatial_type:
    spatial_type_name
    {
        $$ = tree.NewSpatialType($1)
    }

spatial_type_name:
    GEOMETRY
|   POINT
|   LINESTRING
|   POLYGON
|   GEOMETRYCOLLECTION
|   MULTIPOINT
|   MULTILINESTRING
|   MULTIPOLYGON
|   GEOGRAPHY
|   GEOMETRY32
|   GEOGRAPHY32
|   POINT32
|   LINESTRING32
|   POLYGON32
|   GEOMETRYCOLLECTION32
|   MULTIPOINT32
|   MULTILINESTRING32
|   MULTIPOLYGON32

// TODO:
// need to encode SQL string
enum_values:
    STRING
    {
        $$ = make([]string, 0, 4)
        $$ = append($$, $1)
    }
|   enum_values ',' STRING
    {
        $$ = append($1, $3)
    }

length_opt:
    /* EMPTY */
    {
        $$ = 0
    }
|    length

timestamp_option_opt:
    /* EMPTY */
        {
            $$ = 0
        }
|    '(' INTEGRAL ')'
    {
        value, ok := typeLengthIntegral(yylex, $2)
        if !ok { goto ret1 }
        $$ = value
    }

length_option_opt:
    {
        $$ = int32(-1)
    }
|    '(' INTEGRAL ')'
    {
        value, ok := typeLengthIntegral(yylex, $2)
        if !ok { goto ret1 }
        $$ = value
    }

length:
   '(' INTEGRAL ')'
    {
        value, ok := typeLengthIntegral(yylex, $2)
        if !ok { goto ret1 }
        $$ = tree.GetDisplayWith(value)
    }

float_length_opt:
    /* EMPTY */
    {
        $$ = tree.LengthScaleOpt{
            DisplayWith: tree.NotDefineDisplayWidth,
            Scale: tree.NotDefineDec,
        }
    }
|   '(' INTEGRAL ')'
    {
        value, ok := typeLengthIntegral(yylex, $2)
        if !ok { goto ret1 }
        $$ = tree.LengthScaleOpt{
            DisplayWith: tree.GetDisplayWith(value),
            Scale: tree.NotDefineDec,
        }
    }
|   '(' INTEGRAL ',' INTEGRAL ')'
    {
        width, ok := typeLengthIntegral(yylex, $2)
        if !ok { goto ret1 }
        scale, ok := typeLengthIntegral(yylex, $4)
        if !ok { goto ret1 }
        $$ = tree.LengthScaleOpt{
            DisplayWith: tree.GetDisplayWith(width),
            Scale: scale,
        }
    }

decimal_length_opt:
    /* EMPTY */
    {
        $$ = tree.LengthScaleOpt{
            DisplayWith: 10,           // MySQL default precision for DECIMAL/NUMERIC
            Scale: 0,
        }
    }
|   '(' INTEGRAL ')'
    {
        value, ok := typeLengthIntegral(yylex, $2)
        if !ok { goto ret1 }
        $$ = tree.LengthScaleOpt{
            DisplayWith: tree.GetDisplayWith(value),
            Scale: 0,
        }
    }
|   '(' INTEGRAL ',' INTEGRAL ')'
    {
        width, ok := typeLengthIntegral(yylex, $2)
        if !ok { goto ret1 }
        scale, ok := typeLengthIntegral(yylex, $4)
        if !ok { goto ret1 }
        $$ = tree.LengthScaleOpt{
            DisplayWith: tree.GetDisplayWith(width),
            Scale: scale,
        }
    }

unsigned_opt:
    %prec LOWER_THAN_SIGNED
    {
        $$ = false
    }
|   UNSIGNED
    {
        $$ = true
    }
|   SIGNED
    {
        $$ = false
    }

zero_fill_opt:
    %prec LOWER_THAN_ZEROFILL
    {}
|   ZEROFILL
    {
        $$ = true
    }

charset_keyword:
    CHARSET
|   CHARACTER SET
|   CHAR SET

equal_opt:
    {
        $$ = ""
    }
|   '='
    {
        $$ = string($1)
    }

//sql_id:
//    id_or_var
//|   non_reserved_keyword

//reserved_sql_id:
//    sql_id
//|   reserved_keyword

//reserved_table_id:
//    table_id
//|   reserved_keyword

//reserved_keyword:
//    ADD
//|   ALL
//|   AND
//|   AS
//|   ASC
//|   ASCII
//|   AUTO_INCREMENT
//|   BETWEEN
//|   BINARY
//|   BY
//|   CASE
//|   CHAR
//|   COLLATE
//|   COLLATION
//|   CONVERT
//|   COALESCE
//|   CREATE
//|   CROSS
//|   CURRENT_DATE
//|   CURRENT_ROLE
//|   CURRENT_USER
//|   CURRENT_TIME
//|   CURRENT_TIMESTAMP
//|   CIPHER
//|   SAN
//|   SSL
//|   SUBJECT
//|   DATABASE
//|   DATABASES
//|   DEDUP
//|   DEFAULT
//|   DELETE
//|   DESC
//|   DESCRIBE
//|   DISTINCT
//|   DISTINCTROW
//|   DIV
//|   DROP
//|   ELSE
//|   END
//|   ESCAPE
//|   EXISTS
//|   EXPLAIN
//|   FALSE
//|   FIRST
//|   AFTER
//|   FOR
//|   FORCE
//|   FROM
//|   GROUP
//|   HAVING
//|   HOUR
//|   IDENTIFIED
//|   IF
//|   IGNORE
//|   IN
//|   INFILE
//|   INDEX
//|   INNER
//|   INSERT
//|   INTERVAL
//|   INTO
//|   IS
//|   ISSUER
//|   JOIN
//|   KEY
//|   LAST
//|   LEFT
//|   LIKE
//|   ILIKE
//|   LIMIT
//|   LOCALTIME
//|   LOCALTIMESTAMP
//|   LOCK
//|   LOAD
//|   IMPORT
//|   MATCH
//|   MAXVALUE
//|   MOD
//|   MICROSECOND
//|   MINUTE
//|   NATURAL
//|   NOT
//|   NONE
//|   NULL
//|   NULLS
//|   ON
//|   OR
//|   ORDER
//|   OUTER
//|   REGEXP
//|   RENAME
//|   REPLACE
//|   RIGHT
//|   REQUIRE
//|   REPEAT
//|   ROW_COUNT
//|   REFERENCES
//|   RECURSIVE
//|   REVERSE
//|   SCHEMA
//|   SCHEMAS
//|   SELECT
//|   SECOND
//|   SEPARATOR
//|   SET
//|   SHOW
//|   STRAIGHT_JOIN
//|   TABLE
//|   THEN
//|   TO
//|   TRUE
//|   TRUNCATE
//|   UNION
//|   UNIQUE
//|   UPDATE
//|   USE
//|   USING
//|   UTC_DATE
//|   UTC_TIME
//|   UTC_TIMESTAMP
//|   VALUES
//|   WHEN
//|   WHERE
//|   WEEK
//|   WITH
//|   TERMINATED
//|   OPTIONALLY
//|   ENCLOSED
//|   ESCAPED
//|   STARTING
//|   LINES
//|   ROWS
//|   INT1
//|   INT2
//|   INT3
//|   INT4
//|   INT8
//|   CHECK
//|    CONSTRAINT
//|   PRIMARY
//|   FULLTEXT
//|   FOREIGN
//|    ROW
//|   OUTFILE
//|    SQL_SMALL_RESULT
//|    SQL_BIG_RESULT
//|    LEADING
//|    TRAILING
//|   CHARACTER
//|    LOW_PRIORITY
//|    HIGH_PRIORITY
//|    DELAYED
//|   PARTITION
//|    QUICK
//|   EXCEPT
//|   ADMIN_NAME
//|   RANDOM
//|   SUSPEND
//|   REUSE
//|   CURRENT
//|   OPTIONAL
//|   FAILED_LOGIN_ATTEMPTS
//|   PASSWORD_LOCK_TIME
//|   UNBOUNDED
//|   SECONDARY
//|   DECLARE
//|   MODUMP
//|   OVER
//|   PRECEDING
//|   FOLLOWING
//|   GROUPS
//|   LOCKS
//|   TABLE_NUMBER
//|   COLUMN_NUMBER
//|   TABLE_VALUES
//|   RETURNS
//|   MYSQL_COMPATIBILITY_MODE

non_reserved_keyword:
    FLUSH
|   PROPERTY
|   GRAPH
|   VERTEX
|   EDGE
|   LABEL
|   SOURCE
|   DESTINATION
|   ACCOUNT
|   JSON_TABLE_PATH
|   JSON_TABLE_NESTED
|   JSON_TABLE_ORDINALITY
|   JSON_TABLE_EMPTY
|   JSON_TABLE_ERROR
|   ACCOUNTS
|   AGAINST
|   ALWAYS
|   ARRAY
|   AVG_ROW_LENGTH
|   AUTO_RANDOM
|   ATTRIBUTE
|   ACTION
|   ALGORITHM
|   ASYNC
|   BEGIN
|   BIGINT
|   SERIAL
|   BIT
|   BLOB
|   BOOL
|   BITS_PER_CODE
|   CALLED
|   BRANCH
|   CATALOG
|   CATALOGS
|   CLONE
|   CANCEL
|   CHAIN
|   CHECKSUM
|   CLUSTER
|   COMPRESSION
|   COMMENT_KEYWORD
|   COMMIT
|   COMMITTED
|   COMPLETE
|   CHARSET
|   COLUMNS
|   CONNECTION
|   CONSISTENT
|   CONFLICT
|   CONFLICT_ACCEPT
|   CONFLICT_FAIL
|   CONFLICT_SKIP
|   COMPRESSED
|   COMPACT
|   COLUMN_FORMAT
|	COLLATION
|   SECONDARY_ENGINE_ATTRIBUTE
|   ENGINE_ATTRIBUTE
|   INSERT_METHOD
|   CASCADE
|   DAEMON
|   DATA
|   DIFF
|	DAY
|   DATETIME
|   DEMAND
|   DECIMAL
|   DYNAMIC
|   DISK
|   DUMP
|   DO
|   PERFORM
|   DOUBLE
|   DIRECTORY
|   DISTRIBUTION_MODE
|   DUPLICATE
|   DELAY_KEY_WRITE
|   EF_CONSTRUCTION
|   EF_SEARCH
|   ENUM
|   ENCRYPTION
|   ENGINE
|   EXPANSION
|   EXTENDED
|   EXPIRE
|   ERRORS
|   ENFORCED
|	ENABLE
|   FORMAT
|   FLOAT_TYPE
|   FIXED
|   FIELDS
|   FAST
|   GENERATED
|   GEOMETRY
|   GEOMETRYCOLLECTION
|   GEOMETRY32
|   GEOGRAPHY
|   GEOGRAPHY32
|   POINT32
|   LINESTRING32
|   POLYGON32
|   GEOMETRYCOLLECTION32
|   MULTIPOINT32
|   MULTILINESTRING32
|   MULTIPOLYGON32
|   GLOBAL
|   GRAPH_DEGREE
|   HNSW
|   CAGRA
|   IVFPQ
|   BM25
|   PERSIST
|   GRANT
|   INCLUDE
|   INCREMENTAL
|   INPUT
|   INT
|   INTEGER
|   INDEXES
|   IGNORED
|   HIVE
|   ICEBERG
|   MONGODB
|   MONGODB_PATH
|   MONGODB_CONVERT
|   DATASTREAM
|   ESQL
|   KAFKA
|   CONNECTIONS
|   INTERMEDIATE_GRAPH_DEGREE
|   ISOLATION
|   ITOPK_SIZE
|   JSON
|   VECF32
|   VECF64
|   VECBF16
|   VECF16
|   VECINT8
|   VECUINT8
|   VECF8
|   VECF4
|   BF16
|   FLOAT16
|   FLOAT8
|   FLOAT4
|   KEY_BLOCK_SIZE
|   LISTS
|   OP_TYPE
|   KMEANS_TRAIN_PERCENT
|   KMEANS_MAX_ITERATION
|   MAX_INDEX_CAPACITY
|   MAX_BAD_RECORDS
|   MAX_POSTINGS_CAPACITY
|   QUANTIZER_TRAIN_LIMIT
|   POSITION_FREE
|   TOKEN_FILTER
|   FULLSCAN
|   KEYS
|   LANGUAGE
|   LESS
|   LEVEL
|   LINESTRING
|   LOGSERVICE
|   LONG %prec LOWER_THAN_STRING
|   LONGBLOB
|   LONGTEXT
|   LOCAL
|   LINEAR
|   LIST
|   M
|   MEDIUMBLOB
|   MEDIUMINT
|   MEDIUMTEXT
|   MATERIALIZED
|   MEMORY
|   MEMBER
|   METADATA
|   MODE
|   MULTILINESTRING
|   MULTIPOINT
|   MULTIPOLYGON
|   MAX_QUERIES_PER_HOUR
|   MAX_UPDATES_PER_HOUR
|   MAX_CONNECTIONS_PER_HOUR
|   MAX_USER_CONNECTIONS
|   MAX_ROWS
|   MIN_ROWS
|   MONTH
|   NAMES
|   NAMESPACE
|   NAMESPACES
|   NCHAR
|   NUMERIC
|   NEVER
|   NO
|   OFFSET
|   ONLY
|   OPTIMIZE
|   OPEN
|   OPTION
|   OUTPUT
|   OVERWRITE
|   SUMMARY
|   PACK_KEYS
|   PARTIAL
|   PARTITIONS
|   PICK
|   POINT
|   POLYGON
|   PROCEDURE
|   PROXY
|	PERIOD
|   QUANTIZATION
|   QUERY
|   PAUSE
|   PROFILES
|   PROFILE
|   ROLE
|   SCALAR
|   RULE
|   RULES
|   RANGE
|   READ
|   REAL
|   REORGANIZE
|   REDUNDANT
|   REPAIR
|   REPEATABLE
|   REPLICAS
|   REF
|   REFRESH
|   RELEASE
|   RESUME
|   RESPECT
|   REVOKE
|   REPLICATION
|   ROW_FORMAT
|   ROLLBACK
|   RESTRICT
|   SESSION
|   SETTINGS
|   SERIALIZABLE
|   SHARE
|   SIGNED
|   SMALLINT
|   SOUNDS
|   SNAPSHOT
|   PITR
|   RECOVERY_WINDOW
|   SPATIAL
|   SRID
|   START
|   STATUS
|   STORAGE
|   STORED
|   STORES
|   STATS_AUTO_RECALC
|   STATS_PERSISTENT
|   STATS_SAMPLE_PAGES
|   SUBPARTITIONS
|   SUBPARTITION
|   SIMPLE
|   SAVEPOINT
|   TEXT
|   THAN
|   TINYBLOB
|   TIME %prec LOWER_THAN_STRING
|   TINYINT
|   TINYTEXT
|   TRANSACTION
|   TRIGGER
|   UNCOMMITTED
|   UNSIGNED
|   UNUSED
|   UNLOCK
|   USER
|   VARBINARY
|   VARCHAR
|   VARIABLES
|   VECTOR
|   VIEW
|   VIRTUAL
|   WRITE
|   WARNINGS
|   WORK
|   X509
|   ZEROFILL
|   YEAR
|   AUTO
|   TYPE
|   HEADER
|   MAX_FILE_SIZE
|   FORCE_QUOTE
|   SPLITSIZE
|   QUARTER
|   UNKNOWN
|   ANY
|   SOME
|   TIMESTAMP %prec LOWER_THAN_STRING
|   DATE %prec LOWER_THAN_STRING
|   TABLES
|   SEQUENCES
|   URL
|   PASSWORD %prec LOWER_THAN_EQ
|   HASH
|   ENGINES
|   TRIGGERS
|   HISTORY
|   LOW_CARDINALITY
|   S3OPTION
|   STAGEOPTION
|   EXTENSION
|   NODE
|   ROLES
|   UUID
|   PARALLEL
|   INCREMENT
|   CYCLE
|   MINVALUE
|	PROCESSLIST
|   PUBLICATION
|   SUBSCRIPTION
|   SUBSCRIPTIONS
|   PUBLICATIONS
|   PROPERTIES
|	WEEK
|   DEFINER
|   SQL
|   STAGE
|   SNAPSHOTS
|   STAGES
|   BACKUP
|   RESTORE
|   FILESYSTEM
|   PARALLELISM
|	VALUE
|	REFERENCE
|	MODIFY
|	ASCII
|	AUTO_INCREMENT
|	AUTO_ID_CACHE
|	AUTOEXTEND_SIZE
|	BSI
|	BINDINGS
|	BOOLEAN
|   BTREE
|	IVFFLAT
|	MASTER
|	COALESCE
|	CONNECT
|	CIPHER
|	CLIENT
|	SAN
|	SUBJECT
|	INSTANT
|	INPLACE
|	COPY
|	UNDEFINED
|	MERGE
|	TEMPTABLE
|	INVOKER
|	SECURITY
|	CASCADED
|	DISABLE
|	DRAINER
|	EXECUTE
|	EVENT
|	EVENTS
|	FIRST
|	AFTER
|	FILE
|	FILES
|	GRANTS
|	HOUR
|	IDENTIFIED
|	INLINE
|	INVISIBLE
|	ISSUER
|	JSONTYPE
|	LAST
|	IMPORT
|	DISCARD
|	LOCKS
|	MANAGE
|	MINUTE
|	MICROSECOND
|	NEXT
|	NULLS
|	NONE
|	SHARED
|	EXCLUSIVE
|	EXTERNAL
|	PARSER
|	PRIVILEGES
|	PREV
|	PLUGINS
|	REVERSE
|	RELOAD
|	ROUTINE
|	ROW_COUNT
|	RTREE
|	SECOND
|	SHUTDOWN
|	SQL_CACHE
|	SLAVE
|	SLIDING
|	SUPER
|	TABLESPACE
|	TRUNCATE
|   ASOF
|   TOLERANCE
|	VISIBLE
|	WITHOUT
|	VALIDATION
|	ZONEMAP
|	MEDIAN
|	PUMP
|	VERBOSE
|	SQL_TSI_MINUTE
|	SQL_TSI_SECOND
|	SQL_TSI_YEAR
|	SQL_TSI_QUARTER
|	SQL_TSI_MONTH
|	SQL_TSI_WEEK
|	SQL_TSI_DAY
|	SQL_TSI_HOUR
|	PREPARE
|	DEALLOCATE
|	RESET
|	ADMIN_NAME
|	RANDOM
|	SUSPEND
|	RESTRICTED
|	REUSE
|	CURRENT
|	OPTIONAL
|	FAILED_LOGIN_ATTEMPTS
|	PASSWORD_LOCK_TIME
|	UNBOUNDED
|	SECONDARY
|	MODUMP
|	PRECEDING
|	FOLLOWING
|	FILL

|	GAPFILL
|	TABLE_NUMBER
|	TABLE_VALUES
|	TABLE_SIZE
|   TASK
|   TASKS
|	COLUMN_NUMBER
|	RETURNS
|	RETURNING
|	QUERY_RESULT
|	MYSQL_COMPATIBILITY_MODE
|   UNIQUE_CHECK_ON_AUTOINCR
|	SEQUENCE
|	BACKEND
|	SERVERS
|	CREDENTIALS
|	HANDLER
|	AGGREGATE
|	SFUNC
|	STYPE
|	COMBINEFUNC
|	FINALFUNC
|	INITCOND
|	MSFUNC
|	MINVFUNC
|	MSTYPE
|	MFINALFUNC
|	MINITCOND
|	INITFUNC
|	NEXTFUNC
|	SAMPLE
|	PERCENT
|	OWNERSHIP
|   MO_TS
|   ROLLUP
|   GROUPING
|   SETS
|   CUBE
|   RETRY
|   RUNS
|   SCHEDULE
|	INTERNAL
|   TIMEOUT
|   TIMEZONE
|   LAG
|   LEAD
|   FIRST_VALUE
|   LAST_VALUE
|   NTH_VALUE
|   MRANK
|   CUMRANK
|   TMRANK
|   SMA
|   WMA
|   TRIMA
|   EMA
|   WILDER
|   KAMA
|   DEMA
|   TEMA
|   T3
|   MMAXDRAWDOWN
|   CUMPOSITIVESTREAK

func_not_keyword:
    DATE_ADD
|    DATE_SUB
|   NOW
|    ADDDATE
|   CURDATE
|   SESSION_USER
|   SUBDATE
|   SYSTEM_USER
|   TRANSLATE

not_keyword:
    ADDDATE
|   BIT_AND
|   BIT_OR
|   BIT_XOR
|   CAST
|   COUNT
|   APPROX_COUNT
|   APPROX_COUNT_DISTINCT
|   APPROX_PERCENTILE
|   QUANTILE_EXACT_WEIGHTED
|   CURDATE
|   CURTIME
|   DATE_ADD
|   DATE_SUB
|   EXTRACT
|   GROUP_CONCAT
|   JSON_ARRAYAGG
|   JSON_OBJECTAGG
|   CLUSTER_CENTERS
|   KMEANS
|   MAX
|   MID
|   MIN
|   NOW
|   POSITION
|   SESSION_USER
|   STD
|   STDDEV
|   STDDEV_POP
|   STDDEV_SAMP
|   SUBDATE
|   SUBSTR
|   SUBSTRING
|   SUM
|   SYSDATE
|   SYSTEM_USER
|   TRANSLATE
|   TRIM
|   VARIANCE
|   VAR_POP
|   VAR_SAMP
|   AVG
|	TIMESTAMPDIFF
|	TIMESTAMPADD
|	GET_FORMAT
|   NEXTVAL
|   SETVAL
|   CURRVAL
|   LASTVAL
|   SERIAL_EXTRACT
|   BIT_CAST
|   BITMAP_BIT_POSITION
|   BITMAP_BUCKET_NUMBER
|   BITMAP_CONSTRUCT_AGG
|   BITMAP_COUNT
|   BITMAP_OR_AGG
|   PERCENTILE_CONT
|   PERCENTILE_DISC
|   EWM_MEAN
|   EWM_VAR
|   EWM_STD
|   EWM_COV
|   EWM_CORR

value_window_null_treatment_opt:
    {
    }
|   RESPECT NULLS
    {
    }

nth_value_from_first_opt:
    {
    }
|   FROM FIRST
    {
    }

//mo_keywords:
//    PROPERTIES
//  BSI
//  ZONEMAP

alter_option_list:
    ADD column_keyword_opt '(' alter_add_column_list ')'
    {
        $$ = $4
    }
|   alter_option_list ',' ADD column_keyword_opt '(' alter_add_column_list ')'
    {
        $$ = append($1, $6...)
    }

alter_add_column_list:
    column_def
    {
        position := tree.NewColumnPosition(tree.ColumnPositionNone, nil)
        $$ = tree.AlterTableOptions{tree.NewAlterAddCol($1, position)}
    }
|   alter_add_column_list ',' column_def
    {
        position := tree.NewColumnPosition(tree.ColumnPositionNone, nil)
        $$ = append($1, tree.NewAlterAddCol($3, position))
    }

%%
