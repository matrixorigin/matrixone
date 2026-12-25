// Copyright 2026 Matrix Origin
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

import "strings"

var maintenanceContextualKeywords = map[string]struct{}{
	"changed":            {},
	"checksum":           {},
	"config":             {},
	"extended":           {},
	"fast":               {},
	"local":              {},
	"medium":             {},
	"no_write_to_binlog": {},
	"optimize":           {},
	"repair":             {},
	"use_frm":            {},
}

func maintenanceIdentifierNeedsQuotes(ident Identifier) bool {
	if requiresIdentifierQuotes(ident) {
		return true
	}
	lower := strings.ToLower(string(ident))
	if _, reserved := reservedWindowNameKeywords[lower]; reserved {
		return true
	}
	_, contextual := maintenanceContextualKeywords[lower]
	return contextual
}

func writeMaintenanceIdentifier(ctx *FmtCtx, ident Identifier) {
	if ctx.quoteIdentifier || maintenanceIdentifierNeedsQuotes(ident) {
		ctx.WriteByte('`')
		ctx.WriteString(strings.ReplaceAll(string(ident), "`", "``"))
		ctx.WriteByte('`')
		return
	}
	ctx.WriteIdentifier(ident)
}

func formatMaintenanceTableName(ctx *FmtCtx, tbl *TableName) {
	if tbl == nil {
		return
	}
	if tbl.ExplicitCatalog {
		writeMaintenanceIdentifier(ctx, tbl.CatalogName)
		ctx.WriteByte('.')
	}
	if tbl.ExplicitSchema {
		writeMaintenanceIdentifier(ctx, tbl.SchemaName)
		ctx.WriteByte('.')
	}
	writeMaintenanceIdentifier(ctx, tbl.ObjectName)
	if tbl.AtTsExpr != nil {
		tbl.AtTsExpr.Format(ctx)
	}
	if tbl.IcebergRef != nil {
		tbl.IcebergRef.Format(ctx)
	}
}

func formatTableNames(ctx *FmtCtx, tables TableNames) {
	for i, tbl := range tables {
		if i > 0 {
			ctx.WriteString(", ")
		}
		formatMaintenanceTableName(ctx, tbl)
	}
}

// BinlogWriteOption represents the optional [NO_WRITE_TO_BINLOG | LOCAL] modifier
// on table maintenance statements such as OPTIMIZE TABLE and REPAIR TABLE.
type BinlogWriteOption int

const (
	BinlogWriteDefault BinlogWriteOption = iota
	BinlogWriteNoWriteToBinlog
	BinlogWriteLocal
)

func (opt BinlogWriteOption) String() string {
	switch opt {
	case BinlogWriteNoWriteToBinlog:
		return "no_write_to_binlog"
	case BinlogWriteLocal:
		return "local"
	default:
		return ""
	}
}

type OptimizeTableStmt struct {
	statementImpl
	BinlogOption BinlogWriteOption
	Tables       TableNames
}

func NewOptimizeTableStmt(binlogOpt BinlogWriteOption, tables TableNames) *OptimizeTableStmt {
	return &OptimizeTableStmt{
		BinlogOption: binlogOpt,
		Tables:       tables,
	}
}

func (node *OptimizeTableStmt) Format(ctx *FmtCtx) {
	ctx.WriteString("optimize ")
	if s := node.BinlogOption.String(); s != "" {
		ctx.WriteString(s)
		ctx.WriteByte(' ')
	}
	ctx.WriteString("table ")
	formatTableNames(ctx, node.Tables)
}

func (node *OptimizeTableStmt) StmtKind() StmtKind       { return compositeResRowType }
func (node *OptimizeTableStmt) GetStatementType() string { return "Optimize Table" }
func (node *OptimizeTableStmt) GetQueryType() string     { return QueryTypeOth }

// RepairTableOption represents an option for the REPAIR TABLE statement.
type RepairTableOption int

const (
	RepairTableOptionNone RepairTableOption = iota
	RepairTableOptionQuick
	RepairTableOptionExtended
	RepairTableOptionUseFrm
)

func (opt RepairTableOption) String() string {
	switch opt {
	case RepairTableOptionQuick:
		return "quick"
	case RepairTableOptionExtended:
		return "extended"
	case RepairTableOptionUseFrm:
		return "use_frm"
	default:
		return ""
	}
}

type RepairTableStmt struct {
	statementImpl
	BinlogOption BinlogWriteOption
	Tables       TableNames
	Options      []RepairTableOption
}

func NewRepairTableStmt(binlogOpt BinlogWriteOption, tables TableNames, opts ...RepairTableOption) *RepairTableStmt {
	var filtered []RepairTableOption
	for _, opt := range opts {
		if opt != RepairTableOptionNone {
			filtered = append(filtered, opt)
		}
	}
	return &RepairTableStmt{
		BinlogOption: binlogOpt,
		Tables:       tables,
		Options:      filtered,
	}
}

func (node *RepairTableStmt) Format(ctx *FmtCtx) {
	ctx.WriteString("repair ")
	if s := node.BinlogOption.String(); s != "" {
		ctx.WriteString(s)
		ctx.WriteByte(' ')
	}
	ctx.WriteString("table ")
	formatTableNames(ctx, node.Tables)
	for _, opt := range node.Options {
		if s := opt.String(); s != "" {
			ctx.WriteByte(' ')
			ctx.WriteString(s)
		}
	}
}

func (node *RepairTableStmt) StmtKind() StmtKind       { return compositeResRowType }
func (node *RepairTableStmt) GetStatementType() string { return "Repair Table" }
func (node *RepairTableStmt) GetQueryType() string     { return QueryTypeOth }

// ChecksumTableOption represents the optional QUICK | EXTENDED modifier for CHECKSUM TABLE.
type ChecksumTableOption int

const (
	ChecksumTableOptionNone ChecksumTableOption = iota
	ChecksumTableOptionQuick
	ChecksumTableOptionExtended
)

func (opt ChecksumTableOption) String() string {
	switch opt {
	case ChecksumTableOptionQuick:
		return "quick"
	case ChecksumTableOptionExtended:
		return "extended"
	default:
		return ""
	}
}

type ChecksumTableStmt struct {
	statementImpl
	Tables TableNames
	Option ChecksumTableOption
}

func NewChecksumTableStmt(tables TableNames, opt ChecksumTableOption) *ChecksumTableStmt {
	return &ChecksumTableStmt{
		Tables: tables,
		Option: opt,
	}
}

func (node *ChecksumTableStmt) Format(ctx *FmtCtx) {
	ctx.WriteString("checksum table ")
	formatTableNames(ctx, node.Tables)
	if s := node.Option.String(); s != "" {
		ctx.WriteByte(' ')
		ctx.WriteString(s)
	}
}

func (node *ChecksumTableStmt) StmtKind() StmtKind       { return compositeResRowType }
func (node *ChecksumTableStmt) GetStatementType() string { return "Checksum Table" }
func (node *ChecksumTableStmt) GetQueryType() string     { return QueryTypeOth }
