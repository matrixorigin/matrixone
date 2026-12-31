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

// the read and write mode for a transaction.
type ReadWriteMode int

const (
	READ_WRITE_MODE_NONE ReadWriteMode = iota
	READ_WRITE_MODE_READ_ONLY
	READ_WRITE_MODE_READ_WRITE
)

// modes for a transaction
type TransactionModes struct {
	RwMode ReadWriteMode
}

func (node *TransactionModes) Format(ctx *FmtCtx) {
	switch node.RwMode {
	case READ_WRITE_MODE_READ_ONLY:
		ctx.WriteString("read only")
	case READ_WRITE_MODE_READ_WRITE:
		ctx.WriteString("read write")
	}
}

func MakeTransactionModes(rwm ReadWriteMode) TransactionModes {
	return TransactionModes{RwMode: rwm}
}

// Begin statement
type BeginTransaction struct {
	statementImpl
	Modes TransactionModes
}

func (node *BeginTransaction) Format(ctx *FmtCtx) {
	ctx.WriteString("start transaction")
	if node.Modes.RwMode != READ_WRITE_MODE_NONE {
		ctx.WriteByte(' ')
		node.Modes.Format(ctx)
	}
}

func (node *BeginTransaction) GetStatementType() string { return "Start Transaction" }
func (node *BeginTransaction) GetQueryType() string     { return QueryTypeTCL }

func NewBeginTransaction(m TransactionModes) *BeginTransaction {
	return &BeginTransaction{Modes: m}
}

// CompletionType retains both clauses independently. An omitted clause
// inherits completion_type at execution, while an explicit NO overrides it.
type CompletionType int

const (
	COMPLETION_TYPE_CHAIN CompletionType = 1 << iota
	COMPLETION_TYPE_RELEASE
	COMPLETION_TYPE_NO_CHAIN
	COMPLETION_TYPE_NO_RELEASE
)

func (t CompletionType) Format(ctx *FmtCtx) {
	if t&COMPLETION_TYPE_CHAIN != 0 {
		ctx.WriteString(" and chain")
	} else if t&COMPLETION_TYPE_NO_CHAIN != 0 {
		ctx.WriteString(" and no chain")
	}
	if t&COMPLETION_TYPE_RELEASE != 0 {
		ctx.WriteString(" release")
	} else if t&COMPLETION_TYPE_NO_RELEASE != 0 {
		ctx.WriteString(" no release")
	}
}

// Commit statement
type CommitTransaction struct {
	statementImpl
	Type CompletionType
}

func (node *CommitTransaction) Format(ctx *FmtCtx) {
	ctx.WriteString("commit")
	node.Type.Format(ctx)
}

func (node *CommitTransaction) GetStatementType() string { return "Commit" }
func (node *CommitTransaction) GetQueryType() string     { return QueryTypeTCL }

func NewCommitTransaction(t CompletionType) *CommitTransaction {
	return &CommitTransaction{Type: t}
}

// Rollback statement
type RollbackTransaction struct {
	statementImpl
	Type CompletionType
}

func (node *RollbackTransaction) Format(ctx *FmtCtx) {
	ctx.WriteString("rollback")
	node.Type.Format(ctx)
}

func (node *RollbackTransaction) GetStatementType() string { return "Rollback" }
func (node *RollbackTransaction) GetQueryType() string     { return QueryTypeTCL }

func NewRollbackTransaction(t CompletionType) *RollbackTransaction {
	return &RollbackTransaction{Type: t}
}

type SavePoint struct {
	statementImpl
	Name Identifier
}

func (node *SavePoint) Format(ctx *FmtCtx) {
	ctx.WriteString("savepoint")
	ctx.WriteString(" ")
	ctx.WriteString(node.Name.String())
}

func (node *SavePoint) GetStatementType() string { return "Savepoint" }
func (node *SavePoint) GetQueryType() string     { return QueryTypeTCL }

type ReleaseSavePoint struct {
	statementImpl
	Name Identifier
}

func (node *ReleaseSavePoint) Format(ctx *FmtCtx) {
	ctx.WriteString("release savepoint")
	ctx.WriteString(" ")
	ctx.WriteString(node.Name.String())
}

func (node *ReleaseSavePoint) GetStatementType() string { return "Release Savepoint" }
func (node *ReleaseSavePoint) GetQueryType() string     { return QueryTypeTCL }

type RollbackToSavePoint struct {
	statementImpl
	Name Identifier
}

func (node *RollbackToSavePoint) Format(ctx *FmtCtx) {
	ctx.WriteString("rollback to savepoint")
	ctx.WriteString(" ")
	ctx.WriteString(node.Name.String())
}

func (node *RollbackToSavePoint) GetStatementType() string { return "Rollback To Savepoint" }
func (node *RollbackToSavePoint) GetQueryType() string     { return QueryTypeTCL }
