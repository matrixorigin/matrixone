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
	"fmt"
	"strconv"

	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
)

func init() {
	registerNode((*AlterUser).reset)
	registerLeaf[AlterRole]()
	registerLeaf[AlterRoleAddRule]()
	registerLeaf[AlterRoleDropRule]()
	registerLeaf[AlterAccount]()
	registerLeaf[AlterView]()
	registerLeaf[AlterDataBaseConfig]()
	registerNode((*AlterTable).reset)
	registerLeaf[AlterOptionAlterIndex]()
	registerLeaf[AlterOptionAlterReIndex]()
	registerLeaf[AlterOptionAlterCheck]()
	registerLeaf[AlterOptionAlterAutoUpdate]()
	registerLeaf[AlterOptionAlgorithm]()
	registerLeaf[AlterOptionLock]()
	registerNode((*AlterOptionAdd).reset)
	registerLeaf[AlterOptionDrop]()
	registerLeaf[AlterOptionTableName]()
	registerNode((*AlterAddCol).reset)
	registerLeaf[AlterPublication]()
	registerNode((*AlterTableModifyColumnClause).reset)
	registerNode((*AlterTableChangeColumnClause).reset)
	registerNode((*AlterTableAddColumnClause).reset)
	registerLeaf[AlterTableRenameColumnClause]()
	registerLeaf[AlterTableAlterColumnClause]()
	registerNode((*AlterTableOrderByColumnClause).reset)
	registerLeaf[AlterAccountAuthOption]()
	registerLeaf[AlterColumnOrder]()
	registerLeaf[ColumnPosition]()
	registerNode((*AlterPartitionRedefinePartitionClause).reset)
	registerLeaf[AlterPartitionCountClause]()
	registerNode((*AlterPartitionAddPartitionClause).reset)
	registerLeaf[AlterPartitionDropPartitionClause]()
	registerLeaf[AlterPartitionTruncatePartitionClause]()
	registerLeaf[AccountsSetOption]()
	registerNode((*RenameTable).reset)
}

type AlterUser struct {
	statementImpl
	IfExists bool
	Users    []*User
	Role     *Role
	MiscOpt  UserMiscOption
	// comment or attribute
	CommentOrAttribute AccountCommentOrAttribute
}

func NewAlterUser(ifExists bool, users []*User, role *Role, miscOpt UserMiscOption, commentOrAttribute AccountCommentOrAttribute) *AlterUser {
	alter := reuse.Alloc[AlterUser](nil)
	alter.IfExists = ifExists
	alter.Users = users
	alter.Role = role
	alter.MiscOpt = miscOpt
	alter.CommentOrAttribute = commentOrAttribute
	return alter
}

func (node *AlterUser) Free() { reuse.Free[AlterUser](node, nil) }

func (node *AlterUser) Format(ctx *FmtCtx) {
	ctx.WriteString("alter user")
	if node.IfExists {
		ctx.WriteString(" if exists")
	}
	if node.Users != nil {
		prefix := " "
		for _, u := range node.Users {
			ctx.WriteString(prefix)
			u.Format(ctx)
			prefix = ", "
		}
	}
	if node.Role != nil {
		ctx.WriteString(" default role ")
		node.Role.Format(ctx)
	}
	if node.MiscOpt != nil {
		prefix := " "
		ctx.WriteString(prefix)
		node.MiscOpt.Format(ctx)
	}
	node.CommentOrAttribute.Format(ctx)
}

func (node AlterUser) TypeName() string { return "tree.AlterUser" }

func (node *AlterUser) reset() {
	if node.Users != nil {
		for _, item := range node.Users {
			item.Free()
		}
	}
	if node.Role != nil {
		node.Role.Free()
	}
	freeUserMiscOption(node.MiscOpt)
	*node = AlterUser{}
}

func (node *AlterUser) GetStatementType() string { return "Alter User" }
func (node *AlterUser) GetQueryType() string     { return QueryTypeDCL }

type AlterRole struct {
	statementImpl
	IfExists bool
	OldName  string
	NewName  string
}

func NewAlterRole(ifExists bool, oldName string, newName string) *AlterRole {
	alter := reuse.Alloc[AlterRole](nil)
	alter.IfExists = ifExists
	alter.OldName = oldName
	alter.NewName = newName
	return alter
}

func (node *AlterRole) Free() { reuse.Free[AlterRole](node, nil) }

func (node *AlterRole) Format(ctx *FmtCtx) {
	ctx.WriteString("alter role")
	if node.IfExists {
		ctx.WriteString(" if exists")
	}
	ctx.WriteString(" ")
	ctx.WriteString(node.OldName)
	ctx.WriteString(" rename to ")
	ctx.WriteString(node.NewName)
}

func (node AlterRole) TypeName() string { return "tree.AlterRole" }

func (node *AlterRole) GetStatementType() string { return "Alter Role" }
func (node *AlterRole) GetQueryType() string     { return QueryTypeDCL }

// AlterRoleAddRule represents ALTER ROLE <role> ADD RULE <rule_sql> ON TABLE <db>.<tbl>
type AlterRoleAddRule struct {
	statementImpl
	RoleName string
	RuleName string // 规则名称，字符串字面量
	RuleSQL  string // 改写 SQL，字符串字面量
	DbName   string // 目标数据库名
	TblName  string // 目标表名
}

func NewAlterRoleAddRule(roleName, ruleName, ruleSQL, dbName, tblName string) *AlterRoleAddRule {
	node := reuse.Alloc[AlterRoleAddRule](nil)
	node.RoleName = roleName
	node.RuleName = ruleName
	node.RuleSQL = ruleSQL
	node.DbName = dbName
	node.TblName = tblName
	return node
}

func (node *AlterRoleAddRule) Free() { reuse.Free[AlterRoleAddRule](node, nil) }

func (node *AlterRoleAddRule) Format(ctx *FmtCtx) {
	ctx.WriteString("alter role ")
	ctx.WriteString(node.RoleName)
	ctx.WriteString(" add rule ")
	ctx.WriteString(fmt.Sprintf("'%s'", node.RuleSQL))
	ctx.WriteString(" on table ")
	ctx.WriteString(node.DbName)
	ctx.WriteString(".")
	ctx.WriteString(node.TblName)
}

func (node AlterRoleAddRule) TypeName() string { return "tree.AlterRoleAddRule" }

func (node *AlterRoleAddRule) GetStatementType() string { return "Alter Role Add Rule" }
func (node *AlterRoleAddRule) GetQueryType() string     { return QueryTypeDCL }

// AlterRoleDropRule represents ALTER ROLE <role> DROP RULE ON TABLE <db>.<tbl>
type AlterRoleDropRule struct {
	statementImpl
	RoleName string
	DbName   string
	TblName  string
}

func NewAlterRoleDropRule(roleName, dbName, tblName string) *AlterRoleDropRule {
	node := reuse.Alloc[AlterRoleDropRule](nil)
	node.RoleName = roleName
	node.DbName = dbName
	node.TblName = tblName
	return node
}

func (node *AlterRoleDropRule) Free() { reuse.Free[AlterRoleDropRule](node, nil) }

func (node *AlterRoleDropRule) Format(ctx *FmtCtx) {
	ctx.WriteString("alter role ")
	ctx.WriteString(node.RoleName)
	ctx.WriteString(" drop rule on table ")
	ctx.WriteString(node.DbName)
	ctx.WriteString(".")
	ctx.WriteString(node.TblName)
}

func (node AlterRoleDropRule) TypeName() string { return "tree.AlterRoleDropRule" }

func (node *AlterRoleDropRule) GetStatementType() string { return "Alter Role Drop Rule" }
func (node *AlterRoleDropRule) GetQueryType() string     { return QueryTypeDCL }

type AlterAccountAuthOption struct {
	Exist          bool
	Equal          string
	AdminName      Expr
	IdentifiedType AccountIdentified
}

func (node *AlterAccountAuthOption) Format(ctx *FmtCtx) {
	if node.Exist {
		ctx.WriteString(" admin_name")
		if len(node.Equal) != 0 {
			ctx.WriteString(" ")
			ctx.WriteString(node.Equal)
		}

		ctx.WriteString(" ")
		quoteCtx := *ctx
		quoteCtx.singleQuoteString = true
		node.AdminName.Format(&quoteCtx)
		node.IdentifiedType.Format(ctx)
	}
}

func (node AlterAccountAuthOption) TypeName() string { return "tree.AlterAccountAuthOption" }

func (node *AlterAccountAuthOption) Free() { reuse.Free[AlterAccountAuthOption](node, nil) }

type AlterAccount struct {
	statementImpl
	IfExists   bool
	Name       Expr
	AuthOption AlterAccountAuthOption
	// status_option or not
	StatusOption AccountStatus
	// comment or not
	Comment AccountComment
}

func NewAlterAccount(exist bool, name Expr, aopt AlterAccountAuthOption, sopt AccountStatus, c AccountComment) *AlterAccount {
	a := reuse.Alloc[AlterAccount](nil)
	a.IfExists = exist
	a.Name = name
	a.AuthOption = aopt
	a.StatusOption = sopt
	a.Comment = c
	return a
}

func (node *AlterAccount) Free() {
	reuse.Free[AlterAccount](node, nil)
}

func (node *AlterAccount) Format(ctx *FmtCtx) {
	ctx.WriteString("alter account ")
	if node.IfExists {
		ctx.WriteString("if exists ")
	}
	node.Name.Format(ctx)
	node.AuthOption.Format(ctx)
	node.StatusOption.Format(ctx)
	node.Comment.Format(ctx)
}

func (node *AlterAccount) GetStatementType() string { return "Alter Account" }
func (node *AlterAccount) GetQueryType() string     { return QueryTypeDCL }

func (node AlterAccount) TypeName() string { return "tree.AlterAccount" }

type AlterView struct {
	statementImpl
	IfExists bool
	Name     *TableName
	ColNames IdentifierList
	AsSource *Select
}

func NewAlterView(exist bool, name *TableName, colNames IdentifierList, asSource *Select) *AlterView {
	a := reuse.Alloc[AlterView](nil)
	a.IfExists = exist
	a.Name = name
	a.ColNames = colNames
	a.AsSource = asSource
	return a
}

func (node *AlterView) Free() { reuse.Free[AlterView](node, nil) }

func (node *AlterView) Format(ctx *FmtCtx) {
	ctx.WriteString("alter ")

	ctx.WriteString("view ")

	if node.IfExists {
		ctx.WriteString("if exists ")
	}

	node.Name.Format(ctx)
	if len(node.ColNames) > 0 {
		ctx.WriteString(" (")
		node.ColNames.Format(ctx)
		ctx.WriteByte(')')
	}
	ctx.WriteString(" as ")
	node.AsSource.Format(ctx)
}

func (node *AlterView) GetStatementType() string { return "Alter View" }
func (node *AlterView) GetQueryType() string     { return QueryTypeDDL }

func (node AlterView) TypeName() string { return "tree.AlterView" }

type DatabaseConfig int

const (
	MYSQL_COMPATIBILITY_MODE DatabaseConfig = iota
	UNIQUE_CHECK_ON_AUTOINCR
)

type AlterDataBaseConfig struct {
	statementImpl
	AccountName    string
	DbName         string
	IsAccountLevel bool
	ConfigType     DatabaseConfig
	UpdateConfig   string
}

func NewAlterDataBaseConfig(accountName, dbName string, isAccountLevel bool, configType DatabaseConfig, updateConfig string) *AlterDataBaseConfig {
	a := reuse.Alloc[AlterDataBaseConfig](nil)
	a.AccountName = accountName
	a.DbName = dbName
	a.IsAccountLevel = isAccountLevel
	a.ConfigType = configType
	a.UpdateConfig = updateConfig
	return a
}

func (node *AlterDataBaseConfig) Free() { reuse.Free[AlterDataBaseConfig](node, nil) }

func (node *AlterDataBaseConfig) Format(ctx *FmtCtx) {
	if node.IsAccountLevel {
		ctx.WriteString("alter ")
		ctx.WriteString("account configuration ")

		ctx.WriteString("for ")
		ctx.WriteString(fmt.Sprintf("%s ", node.AccountName))
	} else {
		ctx.WriteString("alter ")
		ctx.WriteString("database configuration ")

		ctx.WriteString("for ")
		ctx.WriteString(fmt.Sprintf("%s ", node.DbName))
	}

	ctx.WriteString("as ")
	ctx.WriteString(fmt.Sprintf("%s ", node.UpdateConfig))
}

func (node *AlterDataBaseConfig) GetStatementType() string { return "Alter DataBase config" }
func (node *AlterDataBaseConfig) GetQueryType() string     { return QueryTypeDDL }

func (node AlterDataBaseConfig) TypeName() string { return "tree.AlterDataBaseConfig" }

// AlterTable
// see https://dev.mysql.com/doc/refman/8.0/en/alter-table.html
type AlterTable struct {
	statementImpl
	Table           *TableName
	Options         AlterTableOptions
	PartitionOption AlterPartitionOption
}

func NewAlterTable(table *TableName) *AlterTable {
	a := reuse.Alloc[AlterTable](nil)
	a.Table = table
	return a
}

func (node *AlterTable) Free() {
	reuse.Free(node, nil)
}

func (node *AlterTable) Format(ctx *FmtCtx) {
	ctx.WriteString("alter table ")
	node.Table.Format(ctx)

	prefix := " "
	for _, t := range node.Options {
		ctx.WriteString(prefix)
		t.Format(ctx)
		prefix = ", "
	}

	if node.PartitionOption != nil {
		node.PartitionOption.Format(ctx)
	}
}

func (node *AlterTable) GetStatementType() string { return "Alter Table" }
func (node *AlterTable) GetQueryType() string     { return QueryTypeDDL }

func (node AlterTable) TypeName() string { return "tree.AlterTable" }

func (node *AlterTable) reset() {
	if node.Options != nil {
		for _, option := range node.Options {
			switch opt := option.(type) {
			case *AlterOptionTableName:
				opt.Free()
			case *AlterOptionRenameIndex:
				// Value fields only, no pooled children.
			case *AlterOptionAlterIndex:
				opt.Free()
			case *AlterOptionAlterReIndex:
				opt.Free()
			case *AlterOptionAlterAutoUpdate:
				opt.Free()
			case *AlterOptionAlterCheck:
				opt.Free()
			case *AlterOptionAdd:
				opt.Free()
			case *AlterOptionDrop:
				opt.Free()
			case *AlterTableModifyColumnClause:
				opt.Free()
			case *AlterTableChangeColumnClause:
				opt.Free()
			case *AlterTableAddColumnClause:
				opt.Free()
			case *AlterTableRenameColumnClause:
				opt.Free()
			case *AlterTableAlterColumnClause:
				opt.Free()
			case *AlterTableOrderByColumnClause:
				opt.Free()
			case *AlterAddCol:
				opt.Free()
			case *AlterOptionAlgorithm:
				opt.Free()
			case *AlterOptionLock:
				opt.Free()
			default:
				freeTableOption(option)
			}
		}
	}

	if node.PartitionOption != nil {
		switch opt := node.PartitionOption.(type) {
		case *AlterPartitionRedefinePartitionClause:
			opt.Free()
		case *AlterPartitionCountClause:
			opt.Free()
		case *AlterPartitionAddPartitionClause:
			opt.Free()
		case *AlterPartitionDropPartitionClause:
			opt.Free()
		case *AlterPartitionTruncatePartitionClause:
			opt.Free()
		default:
			if opt != nil {
				panic(fmt.Sprintf("miss Free for %v", node.PartitionOption))
			}
		}
	}

	*node = AlterTable{}
}

type RenameTable struct {
	statementImpl
	AlterTables []*AlterTable
}

func (node *RenameTable) Format(ctx *FmtCtx) {
	ctx.WriteString("rename table ")
	prefix := ""
	for _, t := range node.AlterTables {
		ctx.WriteString(prefix)
		t.Table.Format(ctx)
		ctx.WriteString(" ")
		t.Options[0].Format(ctx)
		prefix = ", "
	}
}

func NewRenameTable(alters []*AlterTable) *RenameTable {
	a := new(RenameTable)
	a.AlterTables = alters
	return a
}

func (node *RenameTable) GetStatementType() string { return "Rename Table" }
func (node *RenameTable) GetQueryType() string     { return QueryTypeDDL }

func (node RenameTable) TypeName() string { return "tree.RenameTableStmt" }

func (node *RenameTable) reset() {
	for _, t := range node.AlterTables {
		t.reset()
	}
}

func (node *RenameTable) Free() {
	for _, t := range node.AlterTables {
		t.Free()
	}
	reuse.Free[RenameTable](node, nil)
}

type AlterTableOptions = []AlterTableOption

type AlterTableOption interface {
	NodeFormatter
}

type alterOptionImpl struct {
	AlterTableOption
}

func (a *alterOptionImpl) Free() {
	panic("should implement by child")
}

type AlterOptionRenameIndex struct {
	OldName, NewName string
}

func (node *AlterOptionRenameIndex) Format(ctx *FmtCtx) {
	ctx.WriteString("rename index ")
	ctx.WriteString(sqlquote.Ident(node.OldName))
	ctx.WriteString(" to ")
	ctx.WriteString(sqlquote.Ident(node.NewName))
}

type AlterOptionAlterIndex struct {
	alterOptionImpl
	Name       Identifier
	Visibility VisibleType
}

func NewAlterOptionAlterIndex(name Identifier, visibility VisibleType) *AlterOptionAlterIndex {
	a := reuse.Alloc[AlterOptionAlterIndex](nil)
	a.Name = name
	a.Visibility = visibility
	return a
}

func (node *AlterOptionAlterIndex) Free() { reuse.Free[AlterOptionAlterIndex](node, nil) }

func (node *AlterOptionAlterIndex) Format(ctx *FmtCtx) {
	ctx.WriteString("alter index ")
	node.Name.Format(ctx)
	switch node.Visibility {
	case VISIBLE_TYPE_VISIBLE:
		ctx.WriteString(" visible")
	case VISIBLE_TYPE_INVISIBLE:
		ctx.WriteString(" invisible")
	}
}

func (node AlterOptionAlterIndex) TypeName() string { return "tree.AlterOptionAlterIndex" }

type AlterOptionAlterReIndex struct {
	alterOptionImpl
	Name    Identifier
	KeyType IndexType
	// Mirrors tree.IndexOption (create.go): the REINDEX rule shares
	// index_option_list with CREATE INDEX, so all options parse. They are carried
	// here (not dropped) so the compile phase can read the full set off the parse
	// tree and each algorithm's Compile.ValidateReindexParams hook can merge the
	// options it honors on a rebuild and reject the rest, instead of silently
	// dropping them.
	KeyBlockSize             uint64
	ParserName               string
	Comment                  string
	Visible                  VisibleType
	EngineAttribute          string
	SecondaryEngineAttribute string
	AlgoParamList            int64
	AlgoParamVectorOpType    string
	AlgoParamM               int64
	HnswEfConstruction       int64
	HnswEfSearch             int64
	BitsPerCode              int64
	Async                    bool
	ForceSync                bool
	Merge                    bool
	AutoUpdate               bool
	Day                      int64
	Hour                     int64
	IntermediateGraphDegree  int64
	GraphDegree              int64
	Quantization             string
	DistributionMode         string
	ITopkSize                int64
	KmeansTrainPercent       int64
	KmeansMaxIteration       int64
	MaxIndexCapacity         int64
	MaxPostingsCapacity      int64
	PositionFree             bool
	PositionFreeSet          bool
	QuantizerTrainLimit      int64
	IncludeColumns           []*UnresolvedName
}

func NewAlterOptionAlterReIndex(name Identifier, option *IndexOption) *AlterOptionAlterReIndex {
	a := reuse.Alloc[AlterOptionAlterReIndex](nil)
	a.Name = name
	a.KeyType = option.IType
	a.KeyBlockSize = option.KeyBlockSize
	a.ParserName = option.ParserName
	a.Comment = option.Comment
	a.Visible = option.Visible
	a.EngineAttribute = option.EngineAttribute
	a.SecondaryEngineAttribute = option.SecondaryEngineAttribute
	a.AlgoParamList = option.AlgoParamList
	a.AlgoParamVectorOpType = option.AlgoParamVectorOpType
	a.AlgoParamM = option.AlgoParamM
	a.HnswEfConstruction = option.HnswEfConstruction
	a.HnswEfSearch = option.HnswEfSearch
	a.BitsPerCode = option.BitsPerCode
	a.Async = option.Async
	a.ForceSync = option.ForceSync
	a.Merge = option.Merge
	a.AutoUpdate = option.AutoUpdate
	a.Day = option.Day
	a.Hour = option.Hour
	a.IntermediateGraphDegree = option.IntermediateGraphDegree
	a.GraphDegree = option.GraphDegree
	a.Quantization = option.Quantization
	a.DistributionMode = option.DistributionMode
	a.ITopkSize = option.ITopkSize
	a.KmeansTrainPercent = option.KmeansTrainPercent
	a.KmeansMaxIteration = option.KmeansMaxIteration
	a.MaxIndexCapacity = option.MaxIndexCapacity
	a.MaxPostingsCapacity = option.MaxPostingsCapacity
	a.PositionFree = option.PositionFree
	a.PositionFreeSet = option.PositionFreeSet
	a.QuantizerTrainLimit = option.QuantizerTrainLimit
	a.IncludeColumns = option.IncludeColumns
	return a
}

func (node *AlterOptionAlterReIndex) Free() { reuse.Free[AlterOptionAlterReIndex](node, nil) }

func (node *AlterOptionAlterReIndex) Format(ctx *FmtCtx) {
	ctx.WriteString("alter reindex ")
	node.Name.Format(ctx)
	if node.KeyType != INDEX_TYPE_INVALID {
		ctx.WriteString(" ")
		ctx.WriteString(node.KeyType.ToString())
	}
	// The REINDEX rule shares index_option_list with CREATE INDEX, so the parse
	// tree carries the build options the user wrote (mirroring tree.IndexOption).
	// Emit them lowercase — ints as `key = N`, string values quoted as the
	// grammar requires (OP_TYPE / QUANTIZATION / DISTRIBUTION_MODE take a STRING)
	// — with force_sync last, so a REINDEX statement re-serializes to parseable
	// SQL (e.g. for restore / SQL regeneration) and the common forms round-trip
	// as `... lists = N force_sync`. The non-build index_option meta fields
	// (comment / parser / key_block_size / visibility / engine attributes) are
	// not reproduced — reindex only carries build params. Which options each
	// algorithm honors is validated later at compile (Compile.ValidateReindexParams).
	writeInt := func(key string, v int64) {
		if v != 0 {
			ctx.WriteString(fmt.Sprintf(" %s = %d", key, v))
		}
	}
	writeStr := func(key, v string) {
		if v != "" {
			ctx.WriteString(fmt.Sprintf(" %s '%s'", key, v))
		}
	}
	writeInt("lists", node.AlgoParamList)
	writeInt("m", node.AlgoParamM)
	writeInt("ef_construction", node.HnswEfConstruction)
	writeInt("ef_search", node.HnswEfSearch)
	writeStr("op_type", node.AlgoParamVectorOpType)
	writeInt("intermediate_graph_degree", node.IntermediateGraphDegree)
	writeInt("graph_degree", node.GraphDegree)
	writeStr("quantization", node.Quantization)
	writeStr("distribution_mode", node.DistributionMode)
	writeInt("bits_per_code", node.BitsPerCode)
	writeInt("itopk_size", node.ITopkSize)
	writeInt("kmeans_train_percent", node.KmeansTrainPercent)
	writeInt("kmeans_max_iteration", node.KmeansMaxIteration)
	writeInt("max_index_capacity", node.MaxIndexCapacity)
	writeInt("max_postings_capacity", node.MaxPostingsCapacity)
	writeInt("quantizer_train_limit", node.QuantizerTrainLimit)
	if len(node.IncludeColumns) != 0 {
		ctx.WriteString(" include (")
		for i, c := range node.IncludeColumns {
			if i > 0 {
				ctx.WriteString(", ")
			}
			c.Format(ctx)
		}
		ctx.WriteString(")")
	}
	if node.ForceSync {
		ctx.WriteString(" force_sync")
	}
	if node.Merge {
		ctx.WriteString(" merge")
	}
}

func (node AlterOptionAlterReIndex) TypeName() string { return "tree.AlterOptionAlterReIndex" }

type AlterOptionAlterAutoUpdate struct {
	alterOptionImpl
	Name       Identifier
	KeyType    IndexType
	AutoUpdate bool
	Day        int64
	Hour       int64
}

func NewAlterOptionAlterAutoUpdate(name Identifier, option *IndexOption) *AlterOptionAlterAutoUpdate {
	a := reuse.Alloc[AlterOptionAlterAutoUpdate](nil)
	a.Name = name
	a.KeyType = option.IType
	a.AutoUpdate = option.AutoUpdate
	a.Day = option.Day
	a.Hour = option.Hour
	return a
}

func (node *AlterOptionAlterAutoUpdate) Free() { reuse.Free[AlterOptionAlterAutoUpdate](node, nil) }

func (node *AlterOptionAlterAutoUpdate) Format(ctx *FmtCtx) {
	ctx.WriteString("alter index ")
	node.Name.Format(ctx)
	if node.KeyType != INDEX_TYPE_INVALID {
		ctx.WriteString(" ")
		ctx.WriteString(node.KeyType.ToString())
	}

	ctx.WriteString(fmt.Sprintf(" auto_update = %v", node.AutoUpdate))

	if node.Day != 0 {
		ctx.WriteString(fmt.Sprintf(" day = %d", node.Day))
	}
	if node.Hour != 0 {
		ctx.WriteString(fmt.Sprintf(" hour = %d", node.Hour))
	}

}

func (node AlterOptionAlterAutoUpdate) TypeName() string { return "tree.AlterOptionAlterAutoUpdate" }

type AlterOptionAlterCheck struct {
	alterOptionImpl
	Name    Identifier
	Type    string
	Enforce bool
}

func NewAlterOptionAlterCheck(t string, enforce bool) *AlterOptionAlterCheck {
	a := reuse.Alloc[AlterOptionAlterCheck](nil)
	a.Type = t
	a.Enforce = enforce
	return a
}

func (node *AlterOptionAlterCheck) Free() { reuse.Free[AlterOptionAlterCheck](node, nil) }

func (node *AlterOptionAlterCheck) Format(ctx *FmtCtx) {
	ctx.WriteString("alter ")
	ctx.WriteString(node.Type + " ")
	ctx.WriteIdentifier(node.Name)
	if !node.Enforce {
		ctx.WriteString(" not")
	}
	ctx.WriteString(" enforced")
}

func (node AlterOptionAlterCheck) TypeName() string { return "tree.AlterOptionAlterCheck" }

type AlterOptionAlgorithm struct {
	alterOptionImpl
	Type string // DEFAULT, INSTANT, INPLACE, COPY
}

func NewAlterOptionAlgorithm(t string) *AlterOptionAlgorithm {
	a := reuse.Alloc[AlterOptionAlgorithm](nil)
	a.Type = t
	return a
}

func (node *AlterOptionAlgorithm) Free() { reuse.Free[AlterOptionAlgorithm](node, nil) }

func (node *AlterOptionAlgorithm) Format(ctx *FmtCtx) {
	ctx.WriteString("algorithm = ")
	ctx.WriteString(node.Type)
}

func (node AlterOptionAlgorithm) TypeName() string { return "tree.AlterOptionAlgorithm" }

type AlterOptionLock struct {
	alterOptionImpl
	Type string // DEFAULT, NONE, SHARED, EXCLUSIVE
}

func NewAlterOptionLock(t string) *AlterOptionLock {
	a := reuse.Alloc[AlterOptionLock](nil)
	a.Type = t
	return a
}

func (node *AlterOptionLock) Free() { reuse.Free[AlterOptionLock](node, nil) }

func (node *AlterOptionLock) Format(ctx *FmtCtx) {
	ctx.WriteString("lock = ")
	ctx.WriteString(node.Type)
}

func (node AlterOptionLock) TypeName() string { return "tree.AlterOptionLock" }

type AlterOptionAdd struct {
	alterOptionImpl
	Def TableDef
}

func NewAlterOptionAdd(def TableDef) *AlterOptionAdd {
	a := reuse.Alloc[AlterOptionAdd](nil)
	a.Def = def
	return a
}

func (node *AlterOptionAdd) Free() { reuse.Free[AlterOptionAdd](node, nil) }

func (node *AlterOptionAdd) Format(ctx *FmtCtx) {
	ctx.WriteString("add ")
	node.Def.Format(ctx)
}

func (node AlterOptionAdd) TypeName() string { return "tree.AlterOptionAdd" }

func (node *AlterOptionAdd) reset() {
	freeTableDef(node.Def)
	*node = AlterOptionAdd{}
}

type AlterTableDropType int

const (
	AlterTableDropColumn AlterTableDropType = iota
	AlterTableDropIndex
	AlterTableDropKey
	AlterTableDropPrimaryKey
	AlterTableDropForeignKey
)

type AlterOptionDrop struct {
	alterOptionImpl
	Typ  AlterTableDropType
	Name Identifier
}

func NewAlterOptionDrop(typ AlterTableDropType, name Identifier) *AlterOptionDrop {
	a := reuse.Alloc[AlterOptionDrop](nil)
	a.Typ = typ
	a.Name = name
	return a
}

func (node *AlterOptionDrop) Free() { reuse.Free[AlterOptionDrop](node, nil) }

func (node *AlterOptionDrop) Format(ctx *FmtCtx) {
	ctx.WriteString("drop ")
	switch node.Typ {
	case AlterTableDropColumn:
		ctx.WriteString("column ")
		node.Name.Format(ctx)
	case AlterTableDropIndex:
		ctx.WriteString("index ")
		node.Name.Format(ctx)
	case AlterTableDropKey:
		ctx.WriteString("key ")
		node.Name.Format(ctx)
	case AlterTableDropPrimaryKey:
		ctx.WriteString("primary key")
	case AlterTableDropForeignKey:
		ctx.WriteString("foreign key ")
		node.Name.Format(ctx)
	}
}

func (node AlterOptionDrop) TypeName() string { return "tree.AlterOptionDrop" }

type AlterOptionTableName struct {
	alterOptionImpl
	Name *UnresolvedObjectName
}

func NewAlterOptionTableName(name *UnresolvedObjectName) *AlterOptionTableName {
	// a := reuse.Alloc[AlterTableName](nil)
	a := new(AlterOptionTableName)
	a.Name = name
	return a
}

func (node *AlterOptionTableName) Free() {
	//  reuse.Free[AlterTableName](node, nil)
}

func (node *AlterOptionTableName) Format(ctx *FmtCtx) {
	ctx.WriteString("rename to ")
	node.Name.ToTableName().Format(ctx)
}

func (node AlterOptionTableName) TypeName() string { return "tree.AlterTableName" }

type AlterColPos struct {
	PreColName *UnresolvedName
	Pos        int32
}

// suggest rename: AlterAddColumnPosition
type AlterAddCol struct {
	alterOptionImpl
	Column   *ColumnTableDef
	Position *ColumnPosition
}

func NewAlterAddCol(column *ColumnTableDef, position *ColumnPosition) *AlterAddCol {
	a := reuse.Alloc[AlterAddCol](nil)
	a.Column = column
	a.Position = position
	return a
}

func (node *AlterAddCol) Free() { reuse.Free[AlterAddCol](node, nil) }

func (node *AlterAddCol) Format(ctx *FmtCtx) {
	ctx.WriteString("add column ")
	node.Column.Format(ctx)
	node.Position.Format(ctx)
}

func (node AlterAddCol) TypeName() string { return "tree.AlterAddCol" }

func (node *AlterAddCol) reset() {
	if node.Column != nil {
		node.Column.Free()
	}
	if node.Position != nil {
		node.Position.Free()
	}
	*node = AlterAddCol{}
}

type AccountsSetOption struct {
	All          bool
	SetAccounts  IdentifierList
	AddAccounts  IdentifierList
	DropAccounts IdentifierList
}

func NewAccountsSetOption(al bool, se, ad, dr IdentifierList) *AccountsSetOption {
	a := reuse.Alloc[AccountsSetOption](nil)
	a.All = al
	a.SetAccounts = se
	a.AddAccounts = ad
	a.DropAccounts = dr
	return a
}

func (node AccountsSetOption) TypeName() string { return "tree.AccountsSetOption" }

func (node *AccountsSetOption) Free() { reuse.Free[AccountsSetOption](node, nil) }

type AlterPublication struct {
	statementImpl
	IfExists    bool
	Name        Identifier
	AccountsSet *AccountsSetOption
	DbName      string
	Table       TableNames
	Comment     string
}

func NewAlterPublication(exist bool, name Identifier, accountsSet *AccountsSetOption, dbName string, table TableNames, comment string) *AlterPublication {
	a := reuse.Alloc[AlterPublication](nil)
	a.IfExists = exist
	a.Name = name
	a.AccountsSet = accountsSet
	a.DbName = dbName
	a.Table = table
	a.Comment = comment
	return a
}

func (node *AlterPublication) Free() { reuse.Free[AlterPublication](node, nil) }

func (node *AlterPublication) Format(ctx *FmtCtx) {
	ctx.WriteString("alter publication ")
	if node.IfExists {
		ctx.WriteString("if exists ")
	}
	node.Name.Format(ctx)
	ctx.WriteString(" account ")
	if node.AccountsSet != nil {
		if node.AccountsSet.All {
			ctx.WriteString("all")
		} else {
			if len(node.AccountsSet.SetAccounts) > 0 {
				node.AccountsSet.SetAccounts.Format(ctx)
			}
			if len(node.AccountsSet.AddAccounts) > 0 {
				ctx.WriteString("add ")
				node.AccountsSet.AddAccounts.Format(ctx)
			}
			if len(node.AccountsSet.DropAccounts) > 0 {
				ctx.WriteString("drop ")
				node.AccountsSet.DropAccounts.Format(ctx)
			}
		}
	}
	if node.DbName != "" {
		ctx.WriteString(" database ")
		ctx.WriteString(node.DbName)
	}
	if len(node.Table) > 0 {
		ctx.WriteString(" table ")
		node.Table.Format(ctx)
	}
	if node.Comment != "" {
		ctx.WriteString(" comment ")
		ctx.WriteString(fmt.Sprintf("'%s'", node.Comment))
	}
}

func (node *AlterPublication) GetStatementType() string { return "Alter Publication" }
func (node *AlterPublication) GetQueryType() string     { return QueryTypeDCL }

func (node AlterPublication) TypeName() string { return "tree.AlterPublication" }

type AlterTableModifyColumnClause struct {
	alterOptionImpl
	Typ       AlterTableOptionType
	NewColumn *ColumnTableDef
	Position  *ColumnPosition
}

func NewAlterTableModifyColumnClause(typ AlterTableOptionType, newColumn *ColumnTableDef, position *ColumnPosition) *AlterTableModifyColumnClause {
	a := reuse.Alloc[AlterTableModifyColumnClause](nil)
	a.Typ = typ
	a.NewColumn = newColumn
	a.Position = position
	return a
}

func (node *AlterTableModifyColumnClause) Free() {
	reuse.Free[AlterTableModifyColumnClause](node, nil)
}

func (node *AlterTableModifyColumnClause) Format(ctx *FmtCtx) {
	ctx.WriteString("modify column ")
	node.NewColumn.Format(ctx)
	node.Position.Format(ctx)
}

func (node AlterTableModifyColumnClause) TypeName() string {
	return "tree.AlterTableModifyColumnClause"
}

func (node *AlterTableModifyColumnClause) reset() {
	if node.NewColumn != nil {
		node.NewColumn.Free()
	}
	if node.Position != nil {
		node.Position.Free()
	}
	*node = AlterTableModifyColumnClause{}
}

type AlterTableChangeColumnClause struct {
	alterOptionImpl
	Typ           AlterTableOptionType
	OldColumnName *UnresolvedName
	NewColumn     *ColumnTableDef
	Position      *ColumnPosition
}

func NewAlterTableChangeColumnClause(typ AlterTableOptionType, oldColumnName *UnresolvedName, newColumn *ColumnTableDef, position *ColumnPosition) *AlterTableChangeColumnClause {
	a := reuse.Alloc[AlterTableChangeColumnClause](nil)
	a.Typ = typ
	a.OldColumnName = oldColumnName
	a.NewColumn = newColumn
	a.Position = position
	return a
}

func (node *AlterTableChangeColumnClause) Free() { reuse.Free[AlterTableChangeColumnClause](node, nil) }

func (node *AlterTableChangeColumnClause) Format(ctx *FmtCtx) {
	ctx.WriteString("change column")
	ctx.WriteString(" ")
	node.OldColumnName.Format(ctx)
	ctx.WriteString(" ")
	node.NewColumn.Format(ctx)
	node.Position.Format(ctx)
}

func (node AlterTableChangeColumnClause) TypeName() string {
	return "tree.AlterTableChangeColumnClause"
}

func (node *AlterTableChangeColumnClause) reset() {
	if node.NewColumn != nil {
		node.NewColumn.Free()
	}
	if node.Position != nil {
		node.Position.Free()
	}
	*node = AlterTableChangeColumnClause{}
}

type AlterTableAddColumnClause struct {
	alterOptionImpl
	Typ        AlterTableOptionType
	NewColumns []*ColumnTableDef
	Position   *ColumnPosition
	// when Position is not none, the len(NewColumns) must be one
}

func NewAlterTableAddColumnClause(typ AlterTableOptionType, newColumns []*ColumnTableDef, position *ColumnPosition) *AlterTableAddColumnClause {
	a := reuse.Alloc[AlterTableAddColumnClause](nil)
	a.Typ = typ
	a.NewColumns = newColumns
	a.Position = position
	return a
}

func (node *AlterTableAddColumnClause) Free() { reuse.Free[AlterTableAddColumnClause](node, nil) }

func (node *AlterTableAddColumnClause) Format(ctx *FmtCtx) {
	ctx.WriteString("add column ")
	isFirst := true
	for _, column := range node.NewColumns {
		if isFirst {
			column.Format(ctx)
			isFirst = false
		}
		ctx.WriteString(", ")
		column.Format(ctx)
	}
	node.Position.Format(ctx)
}

func (node AlterTableAddColumnClause) TypeName() string { return "tree.AlterTableAddColumnClause" }

func (node *AlterTableAddColumnClause) reset() {
	if node.NewColumns != nil {
		for _, item := range node.NewColumns {
			item.Free()
		}
	}
	if node.Position != nil {
		node.Position.Free()
	}
	*node = AlterTableAddColumnClause{}
}

type AlterTableRenameColumnClause struct {
	alterOptionImpl
	Typ           AlterTableOptionType
	OldColumnName *UnresolvedName
	NewColumnName *UnresolvedName
}

func NewAlterTableRenameColumnClause(typ AlterTableOptionType, oldColumnName *UnresolvedName, newColumnName *UnresolvedName) *AlterTableRenameColumnClause {
	a := reuse.Alloc[AlterTableRenameColumnClause](nil)
	a.Typ = typ
	a.OldColumnName = oldColumnName
	a.NewColumnName = newColumnName
	return a
}

func (node *AlterTableRenameColumnClause) Free() { reuse.Free[AlterTableRenameColumnClause](node, nil) }

func (node *AlterTableRenameColumnClause) Format(ctx *FmtCtx) {
	ctx.WriteString("rename column ")
	node.OldColumnName.Format(ctx)
	ctx.WriteString(" to ")
	node.NewColumnName.Format(ctx)
}

func (node AlterTableRenameColumnClause) TypeName() string {
	return "tree.AlterTableRenameColumnClause"
}

type AlterColumnOptionType int

// AlterColumnOptionType types.
const (
	AlterColumnOptionSetDefault AlterColumnOptionType = iota
	AlterColumnOptionSetVisibility
	AlterColumnOptionDropDefault
)

type AlterTableAlterColumnClause struct {
	alterOptionImpl
	Typ         AlterTableOptionType
	ColumnName  *UnresolvedName
	DefaultExpr *AttributeDefault
	Visibility  VisibleType
	OptionType  AlterColumnOptionType
}

func NewAlterTableAlterColumnClause(typ AlterTableOptionType, columnName *UnresolvedName, defalutExpr *AttributeDefault, visibility VisibleType, optionType AlterColumnOptionType) *AlterTableAlterColumnClause {
	a := reuse.Alloc[AlterTableAlterColumnClause](nil)
	a.Typ = typ
	a.ColumnName = columnName
	a.DefaultExpr = defalutExpr
	a.Visibility = visibility
	a.OptionType = optionType
	return a
}

func (node *AlterTableAlterColumnClause) Free() { reuse.Free[AlterTableAlterColumnClause](node, nil) }

func (node *AlterTableAlterColumnClause) Format(ctx *FmtCtx) {
	ctx.WriteString("alter column ")
	node.ColumnName.Format(ctx)
	if node.OptionType == AlterColumnOptionSetDefault {
		ctx.WriteString(" set ")
		node.DefaultExpr.Format(ctx)
	} else if node.OptionType == AlterColumnOptionSetVisibility {
		ctx.WriteString(" set")
		switch node.Visibility {
		case VISIBLE_TYPE_VISIBLE:
			ctx.WriteString(" visible")
		case VISIBLE_TYPE_INVISIBLE:
			ctx.WriteString(" invisible")
		}
	} else {
		ctx.WriteString(" drop default")
	}
}

func (node AlterTableAlterColumnClause) TypeName() string { return "tree.AlterTableAlterColumnClause" }

type AlterTableOrderByColumnClause struct {
	alterOptionImpl
	Typ              AlterTableOptionType
	AlterOrderByList []*AlterColumnOrder
}

func NewAlterTableOrderByColumnClause(typ AlterTableOptionType, alterOrderByList []*AlterColumnOrder) *AlterTableOrderByColumnClause {
	a := reuse.Alloc[AlterTableOrderByColumnClause](nil)
	a.Typ = typ
	a.AlterOrderByList = alterOrderByList
	return a
}

func (node *AlterTableOrderByColumnClause) Free() {
	reuse.Free[AlterTableOrderByColumnClause](node, nil)
}

func (node *AlterTableOrderByColumnClause) Format(ctx *FmtCtx) {
	prefix := "order by "
	for _, columnOrder := range node.AlterOrderByList {
		ctx.WriteString(prefix)
		columnOrder.Format(ctx)
		prefix = ", "
	}
}

func (node AlterTableOrderByColumnClause) TypeName() string {
	return "tree.AlterTableOrderByColumnClause"
}

func (node *AlterTableOrderByColumnClause) reset() {
	if node.AlterOrderByList != nil {
		for _, item := range node.AlterOrderByList {
			item.Free()
		}
	}
	*node = AlterTableOrderByColumnClause{}
}

type AlterColumnOrder struct {
	Column    *UnresolvedName
	Direction Direction
}

func NewAlterColumnOrder(column *UnresolvedName, direction Direction) *AlterColumnOrder {
	a := reuse.Alloc[AlterColumnOrder](nil)
	a.Column = column
	a.Direction = direction
	return a
}

func (node *AlterColumnOrder) Free() { reuse.Free[AlterColumnOrder](node, nil) }

func (node *AlterColumnOrder) Format(ctx *FmtCtx) {
	node.Column.Format(ctx)
	if node.Direction != DefaultDirection {
		ctx.WriteByte(' ')
		ctx.WriteString(node.Direction.String())
	}
}

func (node AlterColumnOrder) TypeName() string { return "tree.AlterColumnOrder" }

type AlterTableOptionType int

// AlterTable types.
const (
	AlterTableModifyColumn AlterTableOptionType = iota
	AlterTableChangeColumn
	AlterTableRenameColumn
	AlterTableAlterColumn
	AlterTableOrderByColumn
	AlterTableAddConstraint
	AlterTableAddColumn
)

// ColumnPositionType is the type for ColumnPosition.
type ColumnPositionType int

// ColumnPosition Types
// Do not change the value of a constant, as there are external dependencies
const (
	ColumnPositionNone  ColumnPositionType = -1
	ColumnPositionFirst ColumnPositionType = 0
	ColumnPositionAfter ColumnPositionType = 1
)

// ColumnPosition represent the position of the newly added column
type ColumnPosition struct {
	NodeFormatter
	// Tp is either ColumnPositionNone, ColumnPositionFirst or ColumnPositionAfter.
	Typ ColumnPositionType
	// RelativeColumn is the column the newly added column after if type is ColumnPositionAfter
	RelativeColumn *UnresolvedName
}

func NewColumnPosition(typ ColumnPositionType, relativeColumn *UnresolvedName) *ColumnPosition {
	a := reuse.Alloc[ColumnPosition](nil)
	a.Typ = typ
	a.RelativeColumn = relativeColumn
	return a
}

func (node *ColumnPosition) Free() { reuse.Free[ColumnPosition](node, nil) }

func (node *ColumnPosition) Format(ctx *FmtCtx) {
	switch node.Typ {
	case ColumnPositionNone:

	case ColumnPositionFirst:
		ctx.WriteString(" first")
	case ColumnPositionAfter:
		ctx.WriteString(" after ")
		node.RelativeColumn.Format(ctx)
	}
}

func (node ColumnPosition) TypeName() string { return "tree.ColumnPosition" }

// AlterPartitionOptionType is the type for Alter Table Partition Option Type.
type AlterPartitionOptionType int

// Alter Table Partition types.
const (
	AlterPartitionAddPartition AlterPartitionOptionType = iota
	AlterPartitionDropPartition
	AlterPartitionDiscardPartition
	AlterPartitionImportPartition
	AlterPartitionTruncatePartition
	AlterPartitionCoalescePartition
	AlterPartitionReorganizePartition
	AlterPartitionExchangePartition
	AlterPartitionAnalyzePartition
	AlterPartitionCheckPartition
	AlterPartitionOptimizePartition
	AlterPartitionRebuildPartition
	AlterPartitionRepairPartition
	AlterPartitionRemovePartitioning
	AlterPartitionRedefinePartition
)

type AlterPartitionOption interface {
	NodeFormatter
}

type alterPartitionOptionImpl struct {
	AlterPartitionOption
}

func (node *alterPartitionOptionImpl) Free() {
	panic("should implement by child")
}

type AlterPartitionRedefinePartitionClause struct {
	alterPartitionOptionImpl
	Typ             AlterPartitionOptionType
	PartitionOption *PartitionOption
}

func NewAlterPartitionRedefinePartitionClause(typ AlterPartitionOptionType, partitionOption *PartitionOption) *AlterPartitionRedefinePartitionClause {
	a := reuse.Alloc[AlterPartitionRedefinePartitionClause](nil)
	a.Typ = typ
	a.PartitionOption = partitionOption
	return a
}

func (node *AlterPartitionRedefinePartitionClause) Free() {
	reuse.Free(node, nil)
}

func (node *AlterPartitionRedefinePartitionClause) Format(ctx *FmtCtx) {
	ctx.WriteString(" ")
	node.PartitionOption.Format(ctx)
}

func (node AlterPartitionRedefinePartitionClause) TypeName() string {
	return "tree.AlterPartitionRedefinePartitionClause"
}

func (node *AlterPartitionRedefinePartitionClause) reset() {
	if node.PartitionOption != nil {
		node.PartitionOption.Free()
	}
	*node = AlterPartitionRedefinePartitionClause{}
}

// AlterPartitionCountClause changes the number of HASH or KEY partitions.
// ADD with an explicit list of definitions uses AlterPartitionAddPartitionClause.
type AlterPartitionCountClause struct {
	alterPartitionOptionImpl
	Typ   AlterPartitionOptionType
	Count uint64
}

func NewAlterPartitionCountClause(typ AlterPartitionOptionType, count uint64) *AlterPartitionCountClause {
	a := reuse.Alloc[AlterPartitionCountClause](nil)
	a.Typ = typ
	a.Count = count
	return a
}

func (node *AlterPartitionCountClause) Format(ctx *FmtCtx) {
	if node.Typ == AlterPartitionCoalescePartition {
		ctx.WriteString(" coalesce partition ")
	} else {
		ctx.WriteString(" add partition partitions ")
	}
	ctx.WriteString(strconv.FormatUint(node.Count, 10))
}

func (node AlterPartitionCountClause) TypeName() string {
	return "tree.AlterPartitionCountClause"
}

func (node *AlterPartitionCountClause) Free() {
	reuse.Free(node, nil)
}

type AlterPartitionAddPartitionClause struct {
	alterPartitionOptionImpl
	Typ        AlterPartitionOptionType
	Partitions []*Partition
}

func NewAlterPartitionAddPartitionClause(typ AlterPartitionOptionType, partitions []*Partition) *AlterPartitionAddPartitionClause {
	a := reuse.Alloc[AlterPartitionAddPartitionClause](nil)
	a.Typ = typ
	a.Partitions = partitions
	return a
}

func (node *AlterPartitionAddPartitionClause) Free() {
	reuse.Free(node, nil)
}

func (node *AlterPartitionAddPartitionClause) Format(ctx *FmtCtx) {
	ctx.WriteString(" add partition (")
	isFirst := true
	for _, partition := range node.Partitions {
		if isFirst {
			partition.Format(ctx)
			isFirst = false
		} else {
			ctx.WriteString(", ")
			partition.Format(ctx)
		}
	}
	ctx.WriteString(")")
}

func (node AlterPartitionAddPartitionClause) TypeName() string {
	return "tree.AlterPartitionAddPartitionClause"
}

func (node *AlterPartitionAddPartitionClause) reset() {
	if node.Partitions != nil {
		for _, item := range node.Partitions {
			item.Free()
		}
	}
	*node = AlterPartitionAddPartitionClause{}
}

type AlterPartitionDropPartitionClause struct {
	alterPartitionOptionImpl
	Typ             AlterPartitionOptionType
	PartitionNames  IdentifierList
	OnAllPartitions bool
}

func NewAlterPartitionDropPartitionClause(typ AlterPartitionOptionType, partitionNames IdentifierList) *AlterPartitionDropPartitionClause {
	a := reuse.Alloc[AlterPartitionDropPartitionClause](nil)
	a.Typ = typ
	a.PartitionNames = partitionNames
	return a
}

func (node *AlterPartitionDropPartitionClause) Free() {
	reuse.Free(node, nil)
}

func (node *AlterPartitionDropPartitionClause) Format(ctx *FmtCtx) {
	ctx.WriteString(" drop partition ")
	node.PartitionNames.Format(ctx)
}

func (node AlterPartitionDropPartitionClause) TypeName() string {
	return "tree.AlterPartitionDropPartitionClause"
}

type AlterPartitionTruncatePartitionClause struct {
	alterPartitionOptionImpl
	Typ             AlterPartitionOptionType
	PartitionNames  IdentifierList
	OnAllPartitions bool
}

func NewAlterPartitionTruncatePartitionClause(typ AlterPartitionOptionType, partitionNames IdentifierList) *AlterPartitionTruncatePartitionClause {
	a := reuse.Alloc[AlterPartitionTruncatePartitionClause](nil)
	a.Typ = typ
	a.PartitionNames = partitionNames
	return a
}

func (node *AlterPartitionTruncatePartitionClause) Free() {
	reuse.Free(node, nil)
}

func (node *AlterPartitionTruncatePartitionClause) Format(ctx *FmtCtx) {
	ctx.WriteString(" truncate partition ")
	if node.OnAllPartitions {
		ctx.WriteString("all")
	} else {
		node.PartitionNames.Format(ctx)
	}
}

func (node AlterPartitionTruncatePartitionClause) TypeName() string {
	return "tree.AlterPartitionTruncatePartitionClause"
}
