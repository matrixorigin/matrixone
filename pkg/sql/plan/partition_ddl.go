// Copyright 2021 - 2022 Matrix Origin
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
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// In-place changes update mo_partition_tables, not the original CREATE. Bind
// against the ordered definitions visible to this transaction. The columns
// come from tableDef, so no column defaults or indexes need to be replayed.
func planManualPartitionChange(ctx CompilerContext, tableDef *plan.TableDef, clause tree.AlterPartitionOption, change *plan.AlterPartitionOption) error {
	if !features.IsPartitioned(tableDef.FeatureFlag) {
		return moerr.NewErrPartitionMgmtOnNonpartitioned(ctx.GetContext())
	}
	proc := ctx.GetProcess()
	meta, err := proc.GetPartitionService().GetPartitionMetadata(ctx.GetContext(), tableDef.TblId, proc.GetTxnOperator())
	if err != nil {
		return err
	}
	_, drop := clause.(*tree.AlterPartitionDropPartitionClause)
	if meta.Method != partition.PartitionMethod_Range && meta.Method != partition.PartitionMethod_List {
		if drop {
			return moerr.NewErrOnlyOnRangeListPartition(ctx.GetContext(), "DROP")
		}
		return moerr.NewNotSupported(ctx.GetContext(), "explicit partition bounds require RANGE or LIST")
	}
	change.AlterType = plan.AlterPartitionType_AddPartitionTables
	if drop {
		change.AlterType = plan.AlterPartitionType_DropPartitionTables
	}
	var sql strings.Builder
	fmt.Fprintf(&sql, "create table t (c int) partition by %s (", meta.Description)
	for i, part := range meta.Partitions {
		if i > 0 {
			sql.WriteString(", ")
		}
		fmt.Fprintf(&sql, "partition %s %s", sqlquote.Ident(part.Name), part.ExprStr)
		change.SourcePartitionIds = append(change.SourcePartitionIds, part.PartitionID)
	}
	sql.WriteByte(')')
	change.PartitionDefs, err = bindManualPartitionChange(ctx, tableDef, sql.String(), clause)
	return err
}

func bindManualPartitionChange(ctx CompilerContext, tableDef *plan.TableDef, createSQL string, clause tree.AlterPartitionOption) ([]*plan.PartitionDef, error) {
	req := ctx.GetContext()
	stmt, err := parsers.ParseOneWithSQLMode(req, dialect.MYSQL, createSQL, ctx.GetLowerCaseTableNames(), "PIPES_AS_CONCAT")
	if err != nil {
		return nil, err
	}
	defer stmt.Free()
	ct, ok := stmt.(*tree.CreateTable)
	if !ok {
		return nil, moerr.NewNotSupported(req, "unsupported ADD PARTITION not in create table")
	}
	if ct.PartitionOption == nil || ct.PartitionOption.PartBy == nil {
		return nil, moerr.NewErrPartitionMgmtOnNonpartitioned(req)
	}
	option := *ct.PartitionOption
	switch option.PartBy.PType.(type) {
	case *tree.RangeType, *tree.ListType:
	default:
		return nil, moerr.NewNotSupported(req, "unsupported partition method in ADD PARTITION")
	}
	original := option.Partitions
	// The parser owns both ASTs. Keep their pooled slices intact until Free.
	option.Partitions = make([]*tree.Partition, 0, len(original))
	offset := 0
	// A surviving LIST predicate never changes. RANGE needs a new lower
	// bound only on the first survivor after each removed run.
	var rebind []bool
	switch op := clause.(type) {
	case *tree.AlterPartitionAddPartitionClause:
		if len(op.Partitions) == 0 {
			return nil, moerr.NewErrAddPartitionNoNewPartition(req)
		}
		if len(original)+len(op.Partitions) > 8192 {
			return nil, moerr.NewErrTooManyPartitions(req)
		}
		offset = len(original)
		option.Partitions = append(option.Partitions, original...)
		option.Partitions = append(option.Partitions, op.Partitions...)
		seen := make(map[string]struct{}, len(option.Partitions))
		for _, part := range option.Partitions {
			key := sqlcompat.ToLower(string(part.Name))
			if _, found := seen[key]; found {
				return nil, moerr.NewSameNamePartition(req, part.Name)
			}
			seen[key] = struct{}{}
			if len(part.Subs) > 0 {
				return nil, moerr.NewNotSupported(req, "sub-partition is not supported")
			}
		}
	case *tree.AlterPartitionDropPartitionClause:
		if op.OnAllPartitions {
			return nil, moerr.NewErrDropLastPartition(req)
		}
		drop := make(map[string]bool, len(op.PartitionNames))
		for _, name := range op.PartitionNames {
			drop[sqlcompat.ToLower(string(name))] = true
		}
		_, isRange := option.PartBy.PType.(*tree.RangeType)
		gap := false
		for _, part := range original {
			if drop[sqlcompat.ToLower(string(part.Name))] {
				gap = true
				continue
			}
			option.Partitions = append(option.Partitions, part)
			rebind = append(rebind, isRange && gap)
			gap = false
		}
		if len(original)-len(option.Partitions) != len(op.PartitionNames) {
			return nil, moerr.NewDropPartitionNonExistent(req)
		}
		if len(option.Partitions) == 0 {
			return nil, moerr.NewErrDropLastPartition(req)
		}
	default:
		return nil, moerr.NewInternalError(req, "unexpected partition operation")
	}
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	binding := NewBindContext(builder, nil)
	id := builder.appendNode(&plan.Node{NodeType: plan.Node_TABLE_SCAN, TableDef: tableDef, BindingTags: []int32{builder.genNewBindTag()}}, binding)
	if err := builder.addBinding(id, tree.AliasClause{}, binding); err != nil {
		return nil, err
	}
	binder := NewPartitionBinder(builder, binding)
	// LIST ADD compares each new value against all retained operands on
	// an empty batch. Validate those operands once, even for a multi-ADD.
	// DROP never compares LIST values.
	if _, list := option.PartBy.PType.(*tree.ListType); list && offset > 0 {
		for _, part := range original {
			values, ok := part.Values.(*tree.ValuesIn)
			if !ok {
				return nil, moerr.NewPartitionsMustBeDefined(req, "LIST")
			}
			for _, value := range values.ValueList {
				if err := binder.validatePartitionConstant(req, value); err != nil {
					return nil, err
				}
			}
		}
	}
	defs := make([]*plan.PartitionDef, len(option.Partitions)-offset)
	for i := range defs {
		// An empty definition means keep the stored predicate. Avoid copying
		// historical expressions into the plan and back through the catalog.
		defs[i] = &plan.PartitionDef{}
		if rebind != nil && !rebind[i] {
			continue
		}
		switch method := option.PartBy.PType.(type) {
		case *tree.RangeType:
			column := method.Expr
			if len(method.ColumnList) > 0 {
				column = method.ColumnList[0]
			}
			defs[i].Def, err = binder.constructRangeExpression(req, &option, column, i+offset)
		case *tree.ListType:
			column := method.Expr
			if len(method.ColumnList) > 0 {
				column = method.ColumnList[0]
			}
			defs[i].Def, err = binder.constructListExpression(req, &option, column, i+offset)
		}
		if err != nil {
			return nil, err
		}
	}
	return defs, nil
}

// Check the write-side table tree before either DML planner lowers it to
// a SELECT. Derived tables and expression subqueries start new read scopes.
func hasPartitionTarget(tables ...tree.TableExpr) bool {
	for _, table := range tables {
		switch t := table.(type) {
		case *tree.AliasedTableExpr:
			if len(t.Partitions) > 0 || hasPartitionTarget(t.Expr) {
				return true
			}
		case *tree.ParenTableExpr:
			if hasPartitionTarget(t.Expr) {
				return true
			}
		case *tree.JoinTableExpr:
			if hasPartitionTarget(t.Left, t.Right) {
				return true
			}
		case *tree.ApplyTableExpr:
			if hasPartitionTarget(t.Left, t.Right) {
				return true
			}
		}
	}
	return false
}

func (builder *QueryBuilder) bindPartitionSelection(scan *plan.Node, names tree.IdentifierList) error {
	ctx := builder.GetContext()
	if scan.NodeType != plan.Node_TABLE_SCAN || !features.IsPartitioned(scan.TableDef.GetFeatureFlag()) {
		return moerr.NewPartitionClauseOnNonpartitioned(ctx)
	}
	scan.PartitionNames = make([]string, len(names))
	for i, name := range names {
		scan.PartitionNames[i] = string(name)
	}
	// Validate before any projection or LIMIT shortcut can discard the scan.
	proc := builder.compCtx.GetProcess()
	op := proc.GetTxnOperator()
	if snapshot := scan.ScanSnapshot; IsSnapshotValid(snapshot) {
		op = op.CloneSnapshotOp(*snapshot.TS)
		if snapshot.Tenant != nil {
			ctx = defines.AttachAccountId(ctx, snapshot.Tenant.TenantID)
		}
	}
	if pub := scan.ObjRef.GetPubInfo(); pub != nil {
		ctx = defines.AttachAccountId(ctx, uint32(pub.GetTenantId()))
	}
	meta, err := proc.GetPartitionService().GetPartitionMetadata(ctx, scan.TableDef.TblId, op)
	if err != nil {
		return err
	}
	meta, err = partitionservice.WithDeclaredNames(ctx, meta, scan.TableDef)
	if err != nil {
		return err
	}
	if _, err = partitionservice.ResolvePartitionNames(ctx, meta, scan.PartitionNames); err != nil {
		return err
	}
	scan.NotCacheable = true
	return nil
}

// Binding needs the parent's logical keys, including UNIQUE constraints used
// by ONLY_FULL_GROUP_BY. Once binding is complete, exclude combined indexes
// from access path selection because they span even the unselected children.
func (builder *QueryBuilder) disablePartitionSelectionIndexes() {
	for _, scan := range builder.qry.Nodes {
		if len(scan.GetPartitionNames()) == 0 || scan.NodeType != plan.Node_TABLE_SCAN || len(scan.TableDef.GetIndexes()) == 0 {
			continue
		}
		// Another alias of the same table may still use its indexes.
		def := *scan.TableDef
		def.Indexes = nil
		scan.TableDef = &def
	}
}

// FormatAlterTableReplaySQL serializes an ALTER TABLE statement for partition
// child replay while preserving backtick quoting on option identifiers such as
// index and key names (which tree.AlterOptionDrop and tree.AlterOptionAlterIndex
// emit unquoted via Identifier.Format).
func FormatAlterTableReplaySQL(stmt *tree.AlterTable) string {
	var b strings.Builder
	b.WriteString("alter table ")
	b.WriteString(tree.StringWithOpts(
		stmt.Table,
		dialect.MYSQL,
		tree.WithQuoteIdentifier(),
		tree.WithSingleQuoteString(),
	))
	for i, opt := range stmt.Options {
		if i == 0 {
			b.WriteByte(' ')
		} else {
			b.WriteString(", ")
		}
		switch o := opt.(type) {
		case *tree.AlterOptionDrop:
			switch o.Typ {
			case tree.AlterTableDropIndex:
				b.WriteString("drop index ")
				b.WriteString(sqlquote.Ident(string(o.Name)))
			case tree.AlterTableDropKey:
				b.WriteString("drop key ")
				b.WriteString(sqlquote.Ident(string(o.Name)))
			case tree.AlterTableDropColumn:
				b.WriteString("drop column ")
				b.WriteString(sqlquote.Ident(string(o.Name)))
			case tree.AlterTableDropForeignKey:
				b.WriteString("drop foreign key ")
				b.WriteString(sqlquote.Ident(string(o.Name)))
			default:
				b.WriteString(tree.StringWithOpts(
					opt,
					dialect.MYSQL,
					tree.WithQuoteIdentifier(),
					tree.WithSingleQuoteString(),
				))
			}
		case *tree.AlterOptionAlterIndex:
			b.WriteString("alter index ")
			b.WriteString(sqlquote.Ident(string(o.Name)))
			switch o.Visibility {
			case tree.VISIBLE_TYPE_VISIBLE:
				b.WriteString(" visible")
			case tree.VISIBLE_TYPE_INVISIBLE:
				b.WriteString(" invisible")
			}
		default:
			b.WriteString(tree.StringWithOpts(
				opt,
				dialect.MYSQL,
				tree.WithQuoteIdentifier(),
				tree.WithSingleQuoteString(),
			))
		}
	}
	if stmt.PartitionOption != nil {
		b.WriteString(tree.StringWithOpts(
			stmt.PartitionOption,
			dialect.MYSQL,
			tree.WithQuoteIdentifier(),
			tree.WithSingleQuoteString(),
		))
	}
	return b.String()
}
