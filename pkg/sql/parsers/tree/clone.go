// Copyright 2025 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tree

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	plan2 "github.com/matrixorigin/matrixone/pkg/pb/plan"
)

func init() {
	reuse.CreatePool[CloneTable](
		func() *CloneTable {
			return &CloneTable{
				CreateTable: CreateTable{},
			}
		},
		func(c *CloneTable) { c.reset() },
		reuse.DefaultOptions[CloneTable](), //.
	) //WithEnableChecker()

	reuse.CreatePool[CloneDatabase](
		func() *CloneDatabase {
			return &CloneDatabase{}
		},
		func(c *CloneDatabase) { c.reset() },
		reuse.DefaultOptions[CloneDatabase](), //.
	) //WithEnableChecker()
}

type CloneLevelCtxKey struct{}

// CloneHistoricalCtxKey records whether the caller specified a source time.
type CloneHistoricalCtxKey struct{}

// CloneOuterForeignKeyChecksCtxKey records the caller's FK policy while a
// cyclic database clone temporarily disables checks for table creation.
type CloneOuterForeignKeyChecksCtxKey struct{}

type CloneLevelType uint64
type CloneStmtType int

const (
	NormalCloneLevelTable CloneLevelType = 1 << iota
	NormalCloneLevelDatabase
	NormalCloneLevelAccount
	NormalCloneLevelCluster

	RestoreCloneLevelTable
	RestoreCloneLevelDatabase
	RestoreCloneLevelAccount
	RestoreCloneLevelCluster
)

const (
	NoClone CloneStmtType = iota
	CloneCluster
	CloneAccount
	WithinAccCloneDB
	BetweenAccCloneDB
	WithinDBCloneTable
	WithinAccBetweenDBCloneTable
	BetweenAccCloneTable
)

type ToAccountOpt struct {
	AccountName Identifier
}

func (node *ToAccountOpt) Format(ctx *FmtCtx) {
	ctx.WriteString("to account ")
	ctx.WriteIdentifier(node.AccountName)
}

type CloneTable struct {
	statementImpl

	SrcTable    TableName
	CreateTable CreateTable
	CopyGrants  bool

	IsRestore     bool
	IsRestoreByTS bool
	FromAccount   uint32

	ToAccountOpt *ToAccountOpt
	ToAccountId  uint32

	Sql      string
	StmtType CloneStmtType

	stmtKind StmtKind
}

func (node *CloneTable) StmtKind() StmtKind {
	return node.stmtKind
}

func (node *CloneTable) FlipStmtKind() {
	node.stmtKind = defaultStatusTyp
}

func (node *CloneTable) Format(ctx *FmtCtx) {
	ctx.WriteString("create")
	if node.CreateTable.Temporary {
		ctx.WriteString(" temporary")
	}
	ctx.WriteString(" table")
	if node.CreateTable.IfNotExists {
		ctx.WriteString(" if not exists")
	}
	ctx.WriteByte(' ')
	node.CreateTable.Table.Format(ctx)
	ctx.WriteString(" clone ")
	node.SrcTable.Format(ctx)
	if node.CopyGrants {
		ctx.WriteString(" copy grants")
	}
	if node.ToAccountOpt != nil {
		ctx.WriteByte(' ')
		node.ToAccountOpt.Format(ctx)
	}
}

func (node *CloneTable) GetStatementType() string { return "CREATE TABLE CLONE" }
func (node *CloneTable) GetQueryType() string     { return QueryTypeOth }

func NewCloneTable() *CloneTable {
	clone := reuse.Alloc[CloneTable](nil)
	clone.stmtKind = frontendStatusTyp
	return clone
}

func (node *CloneTable) TypeName() string { return "tree.CloneTable" }

func (node *CloneTable) Free() {
	reuse.Free[CloneTable](node, nil)
}

func (node *CloneTable) reset() {
	node.CreateTable.reset()
	*node = CloneTable{}
}

//////////////////////////// clone database /////////////////////

type CloneDatabase struct {
	statementImpl
	SrcDatabase  Identifier
	DstDatabase  Identifier
	AtTsExpr     *AtTimeStamp
	ToAccountOpt *ToAccountOpt
}

func (node *CloneDatabase) Free() {
	reuse.Free[CloneDatabase](node, nil)
}

func (node *CloneDatabase) reset() {
	*node = CloneDatabase{}
}

func (node *CloneDatabase) TypeName() string { return "tree.CloneDatabase" }

func (node *CloneDatabase) StmtKind() StmtKind {
	return frontendStatusTyp
}

func (node *CloneDatabase) Format(ctx *FmtCtx) {
	ctx.WriteString("create database ")
	ctx.WriteIdentifier(node.DstDatabase)
	ctx.WriteString(" clone ")
	ctx.WriteIdentifier(node.SrcDatabase)
	if node.AtTsExpr != nil {
		node.AtTsExpr.Format(ctx)
	}
	if node.ToAccountOpt != nil {
		ctx.WriteByte(' ')
		node.ToAccountOpt.Format(ctx)
	}
}

func NewCloneDatabase() *CloneDatabase {
	return reuse.Alloc[CloneDatabase](nil)
}

func (node *CloneDatabase) GetStatementType() string { return "CREATE DATABASE CLONE" }

func (node *CloneDatabase) GetQueryType() string { return QueryTypeOth }

func DecideCloneStmtType(
	ctx context.Context,
	stmt *CloneTable,
	srcDbName string,
	dstDbName string,
	toAccount uint32,
	srcAccount uint32,
	subMeta *plan2.SubscriptionMeta,
) (cloneType CloneStmtType) {

	if stmt.StmtType != NoClone {
		return stmt.StmtType
	}

	if subMeta != nil {
		srcAccount = uint32(subMeta.AccountId)
	}

	var (
		level = NormalCloneLevelTable
	)

	if val := ctx.Value(CloneLevelCtxKey{}); val != nil {
		level = val.(CloneLevelType)
	}

	switch level {
	case NormalCloneLevelCluster, RestoreCloneLevelCluster:
		return CloneCluster
	case NormalCloneLevelAccount, RestoreCloneLevelAccount:
		return CloneAccount
	case NormalCloneLevelDatabase, RestoreCloneLevelDatabase:
		if srcAccount == toAccount {
			return WithinAccCloneDB
		}
		return BetweenAccCloneDB

	case NormalCloneLevelTable, RestoreCloneLevelTable:
		if srcAccount == toAccount {
			if srcDbName == dstDbName {
				return WithinDBCloneTable
			}
			return WithinAccBetweenDBCloneTable
		}
		return BetweenAccCloneTable

	default:
		return NoClone
	}
}
