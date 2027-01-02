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

package plan

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
)

const (
	InstantAddDisabled    = "instant ADD COLUMN is disabled by enable_instant_add_column"
	instantAddTxnRequired = "instant ADD COLUMN requires an autocommit pessimistic RC transaction"
)

func InstantAddUnsupported(ctx context.Context, reason string) error {
	return moerr.NewInvalidInputf(ctx, "ALGORITHM=INSTANT is not supported. Reason: %s. Try ALGORITHM=COPY.", reason)
}

func isInstantAddFlagEnabled(val any) bool {
	switch v := val.(type) {
	case int8:
		return v == 1
	case int64:
		return v == 1
	case int:
		return v == 1
	case uint8:
		return v == 1
	case uint64:
		return v == 1
	case bool:
		return v
	case string:
		return strings.EqualFold(v, "1") || strings.EqualFold(v, "on") || strings.EqualFold(v, "true")
	default:
		return false
	}
}

func instantAddColumnAttrsValid(attrs []tree.ColumnAttribute) bool {
	for _, attr := range attrs {
		switch item := attr.(type) {
		case *tree.AttributeNull:
			if !item.Is {
				return false
			}
		case *tree.AttributeDefault:
			if !isNullAstExpr(item.Expr) {
				return false
			}
		case *tree.AttributeComment, *tree.AttributeCharset, *tree.AttributeCollate:
		default:
			return false
		}
	}
	return true
}

// extractInstantAddOption extracts the single ADD COLUMN clause and effective
// ALGORITHM hint when options contain only instant-compatible clauses.
// Matches resolveAlterTableAlgorithm's hint contract (non-DEFAULT hints take
// effect and a trailing DEFAULT does not erase an earlier explicit hint) so
// frontend fallback capture, planner eligibility, and compile rejection never
// disagree on repeated ALGORITHM clauses.
func extractInstantAddOption(options []tree.AlterTableOption) (add *tree.AlterAddCol, effectiveAlg plan.AlterTable_AlgorithmType, hasNonDefaultAlg bool, ok bool) {
	effectiveAlg = plan.AlterTable_DEFAULT
	for _, opt := range options {
		switch item := opt.(type) {
		case *tree.AlterAddCol:
			if add != nil || item == nil || item.Column == nil {
				return nil, plan.AlterTable_DEFAULT, false, false
			}
			add = item
		case *tree.AlterOptionAlgorithm:
			if item == nil {
				return nil, plan.AlterTable_DEFAULT, false, false
			}
			if hint := resolveAlgorithmHint(item.Type); hint != plan.AlterTable_DEFAULT {
				hasNonDefaultAlg = true
				effectiveAlg = hint
			}
		case *tree.AlterOptionLock:
			if item == nil {
				return nil, plan.AlterTable_DEFAULT, false, false
			}
		default:
			if !isIgnoredStorageTableOption(opt) {
				return nil, plan.AlterTable_DEFAULT, false, false
			}
		}
	}
	if add == nil {
		return nil, plan.AlterTable_DEFAULT, false, false
	}
	return add, effectiveAlg, hasNonDefaultAlg, true
}

// IsImplicitInstantAddCandidate filters syntax before the frontend reserves
// bounded unlock capacity and captures the pre-T1 fallback snapshot. It shares
// the exact syntax rules of canPlanInstantAdd so every implicit ADD COLUMN
// eligible for INSTANT planning is guaranteed to enter T1 with bounded unlock
// and whole-transaction fallback armed.
func IsImplicitInstantAddCandidate(stmt *tree.AlterTable) bool {
	if stmt == nil || stmt.PartitionOption != nil {
		return false
	}
	add, alg, hasNonDefault, ok := extractInstantAddOption(stmt.Options)
	if !ok || hasNonDefault || alg != plan.AlterTable_DEFAULT {
		return false
	}
	if add.Position != nil && add.Position.Typ != tree.ColumnPositionNone {
		return false
	}
	return instantAddColumnAttrsValid(add.Column.Attributes)
}

// IsExplicitInstantAddCandidate reports whether stmt explicitly requests
// ALGORITHM=INSTANT on a single ADD COLUMN statement so the frontend can arm
// bounded remote-unlock shutdown safety without enabling COPY auto-fallback.
func IsExplicitInstantAddCandidate(stmt *tree.AlterTable) bool {
	if stmt == nil || stmt.PartitionOption != nil {
		return false
	}
	_, alg, _, ok := extractInstantAddOption(stmt.Options)
	return ok && alg == plan.AlterTable_INSTANT
}

// InstantAddTxnAllowed reports whether op is a standalone autocommit
// pessimistic RC transaction with no prior writes in its workspace.
func InstantAddTxnAllowed(ctx context.Context, op client.TxnOperator) bool {
	if op == nil {
		return false
	}
	fromExplicit, _ := ctx.Value(defines.ImplicitCommitFromExplicitTxn{}).(bool)
	options := op.TxnOptions()
	workspace := op.GetWorkspace()
	return !fromExplicit && op.Txn().IsPessimistic() && op.Txn().IsRCIsolation() &&
		options.GetAutocommit() && !options.GetByBegin() && workspace != nil && workspace.WriteOffset() == 0
}

// NextColumnSequence returns the next column sequence number for def, honoring
// both persisted SchemaExtra.NextColSeqnum (attached via PropSchemaExtra) and
// the maximum existing physical column sequence number.
func NextColumnSequence(def *TableDef) uint32 {
	if def == nil {
		return 0
	}
	var next uint32
	for _, defType := range def.Defs {
		for _, prop := range defType.GetProperties().GetProperties() {
			if prop.Key == catalog.PropSchemaExtra {
				var extra api.SchemaExtra
				if err := extra.Unmarshal([]byte(prop.Value)); err == nil {
					next = max(next, extra.NextColSeqnum)
				}
			}
		}
	}
	for _, col := range def.Cols {
		if !objectio.IsPhysicalAddr(col.Name) {
			next = max(next, col.Seqnum+1)
		}
	}
	return next
}

// HasSparseColumnSequence reports whether def has a NextColSeqnum high-water
// mark strictly greater than its physical column count (for example after a
// non-rebuilding column drop or schema evolution).
func HasSparseColumnSequence(def *TableDef) bool {
	if def == nil {
		return false
	}
	var physicalCols uint32
	for _, col := range def.Cols {
		if !objectio.IsPhysicalAddr(col.Name) {
			physicalCols++
		}
	}
	return NextColumnSequence(def) > physicalCols
}

func canPlanInstantAdd(
	ctx CompilerContext, ref *ObjectRef, def *TableDef, db string, account uint32, options []tree.AlterTableOption,
) (bool, string, error) {
	add, alg, _, ok := extractInstantAddOption(options)
	if !ok || alg == plan.AlterTable_COPY || alg == plan.AlterTable_INPLACE {
		return false, "", nil
	}
	coverage, ok := ctx.(interface {
		InstantAddSourceCovered(uint32, *TableDef) (bool, error)
	})
	if !ok || ForceCopyAddColumnRequested(ctx.GetContext()) {
		return false, InstantAddDisabled, nil
	}
	enabled, err := ctx.ResolveVariable("enable_instant_add_column", true, true)
	if err != nil {
		return false, "", err
	}
	if !isInstantAddFlagEnabled(enabled) {
		return false, InstantAddDisabled, nil
	}
	proc := ctx.GetProcess()
	if proc == nil {
		return false, instantAddTxnRequired, nil
	}
	if add.Position != nil && add.Position.Typ != tree.ColumnPositionNone {
		return false, "instant ADD COLUMN requires a tail column", nil
	}
	if isSystemDatabase(db) || def.IsTemporary || def.ViewSql != nil || def.Partition != nil ||
		IsPropertyGraph(def) ||
		(def.TableType != "" && def.TableType != catalog.SystemOrdinaryRel) ||
		features.IsPartitioned(def.FeatureFlag) || features.IsPartition(def.FeatureFlag) ||
		features.IsIndexTable(def.FeatureFlag) || ref.GetPubInfo() != nil ||
		len(def.Fkeys) != 0 || len(def.RefChildTbls) != 0 || len(def.Checks) != 0 {
		return false, "instant ADD COLUMN requires an ordinary table without foreign keys, partitions, or CHECK constraints", nil
	}
	for _, idx := range def.Indexes {
		if idx == nil || !isSchemaEvolvedAllowedIndexDef(idx) || functionalIndexColumn(def, idx) != nil {
			return false, "instant ADD COLUMN only supports tables with default/BTREE or UNIQUE indexes", nil
		}
	}
	if !InstantAddTxnAllowed(ctx.GetContext(), proc.GetTxnOperator()) {
		return false, instantAddTxnRequired, nil
	}
	if !instantAddColumnAttrsValid(add.Column.Attributes) {
		return false, "instant ADD COLUMN requires a nullable column with a NULL default", nil
	}
	typ, err := getColumnTypeFromAst(tableRuneRemap(ctx, def), add.Column, def.DefaultCharset, nil)
	if err != nil {
		return false, "", err
	}
	switch types.T(typ.Id) {
	case types.T_any, types.T_bf16, types.T_float16, types.T_float8, types.T_float4:
		return false, "column type does not support instant ADD COLUMN", nil
	}
	if strings.Contains(strings.ToUpper(def.Createsql), "CHECK") {
		legacy := DeepCopyTableDef(def, true)
		if err := recoverLegacyChecks(ctx, legacy); err != nil || len(legacy.Checks) != 0 {
			return false, "instant ADD COLUMN requires an ordinary table without foreign keys, partitions, or CHECK constraints", nil
		}
	}
	next := NextColumnSequence(def)
	if next == 0 || next >= objectio.SEQNUM_UPPER {
		return false, "column sequence space is exhausted", nil
	}
	covered, err := coverage.InstantAddSourceCovered(account, def)
	if err != nil {
		return false, "", err
	}
	if covered {
		return false, "table is covered by CDC or a publication", nil
	}
	return true, "", nil
}

func buildInstantAddColumn(
	stmt *tree.AlterTable, ctx CompilerContext, db string, source *TableDef,
) (*Plan, error) {
	var add *tree.AlterAddCol
	for _, opt := range stmt.Options {
		if item, ok := opt.(*tree.AlterAddCol); ok {
			add = item
			break
		}
	}
	next := NextColumnSequence(source)
	target := DeepCopyTableDef(source, true)
	alter := &plan.AlterTable{
		Database: db, TableDef: source, CopyTableDef: target, AlgorithmType: plan.AlterTable_INSTANT,
		RawSQL: tree.StringWithOpts(stmt, dialect.MYSQL, tree.WithQuoteIdentifier(), tree.WithSingleQuoteString()),
	}
	name := add.Column.Name.ColName()
	if FindColumn(target.Cols, name) != nil {
		return nil, moerr.NewErrDupFieldName(ctx.GetContext(), name)
	}
	if catalog.IsReservedExternalColName(name) {
		return nil, moerr.NewInvalidInputf(ctx.GetContext(), "column name %s is reserved for external table scans", name)
	}
	colType, err := getColumnTypeFromAst(tableRuneRemap(ctx, target), add.Column, target.DefaultCharset, nil)
	if err != nil {
		return nil, err
	}
	if err := requireMediumIntProtocolForAuthoring(ctx.GetContext(), ctx.GetProcess(), colType); err != nil {
		return nil, err
	}
	if err := checkTypeCapSize(ctx.GetContext(), &colType, name); err != nil {
		return nil, err
	}
	col, err := buildAddColumnAndConstraint(ctx, alter, add.Column, colType)
	if err != nil {
		return nil, err
	}
	// The ordinary builder can retain an assignment cast for MEDIUMINT.
	// The instant catalog requires a literal, so use the validated DEFAULT
	// NULL syntax as proof and preserve the complete declared type.
	if hasExplicitDefaultAttribute(add.Column) && instantAddColumnAttrsValid(add.Column.Attributes) {
		col.Default.Expr = typedNullExpr(col.Typ)
	}
	col.Seqnum = next
	pos := len(target.Cols)
	if pos > 0 && objectio.IsPhysicalAddr(target.Cols[pos-1].Name) {
		pos--
	}
	target.Cols = slices.Insert(target.Cols, pos, col)
	if err := validateAlterColumnCount(ctx.GetContext(), source, target); err != nil {
		return nil, err
	}
	target.Name2ColIndex = make(map[string]int32, len(target.Cols))
	for i, def := range target.Cols {
		target.Name2ColIndex[def.Name] = int32(i)
	}
	target.FeatureFlag |= features.SchemaEvolved
	// INSTANT retains the source's bound generated expressions. This text
	// updates catalog metadata only and is never rebound as a public CREATE.
	createSQL, createStmt, err := constructCreateTableSQL(
		ctx, target, nil, true, nil, true, ctx.GetQueryingSubscription(),
		false, *parserSQLModeFromContext(ctx), nil, nil, nil,
	)
	if err != nil {
		return nil, err
	}
	if createStmt != nil {
		createStmt.Free()
	}
	target.Createsql = createSQL
	for _, def := range target.Defs {
		for _, prop := range def.GetProperties().GetProperties() {
			if prop.Key == catalog.SystemRelAttr_CreateSQL {
				prop.Value = createSQL
			}
		}
	}
	alter.Actions = []*plan.AlterTable_Action{
		{Action: &plan.AlterTable_Action_AddColumn{AddColumn: &plan.AlterAddColumn{Name: name, Type: colType, Pos: int32(pos)}}},
		{Action: &plan.AlterTable_Action_AlterReplaceDef{AlterReplaceDef: &plan.AlterReplaceDef{}}},
	}
	return &Plan{Plan: &plan.Plan_Ddl{Ddl: &plan.DataDefinition{
		DdlType: plan.DataDefinition_ALTER_TABLE, Definition: &plan.DataDefinition_AlterTable{AlterTable: alter},
	}}}, nil
}

type forceCopyAddColumnContextKey struct{}

// ForceCopyAddColumn returns a context instructing the ALTER TABLE planner to
// bypass the implicit INSTANT ADD COLUMN path and build a COPY plan instead.
// The frontend whole-transaction fallback controller attaches this flag to T2
// after T1 rolls back cleanly on ErrInstantAddCopyFallback.
func ForceCopyAddColumn(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, forceCopyAddColumnContextKey{}, true)
}

// ForceCopyAddColumnRequested reports whether ctx requests forcing COPY mode
// for ALTER TABLE ... ADD COLUMN.
func ForceCopyAddColumnRequested(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	requested, _ := ctx.Value(forceCopyAddColumnContextKey{}).(bool)
	return requested
}

// ErrInstantAddCopyFallback is an internal sentinel returned when an implicit
// INSTANT ADD COLUMN attempt (T1) is disqualified at execution time and must be
// restarted cleanly in a brand-new COPY transaction (T2) by the frontend.
//
// Contract:
//   - pkg/sql/compile MUST NOT intercept this error into a statement-level
//     RollbackLastStatement retry; it must propagate out to frontend so T1
//     performs a full transaction rollback and releases all locks.
//   - pkg/frontend MUST NEVER leak this raw internal sentinel to SQL clients.
var ErrInstantAddCopyFallback error = &instantAddCopyFallbackError{}

type instantAddCopyFallbackError struct {
	reason string
}

func (e *instantAddCopyFallbackError) Error() string {
	if e.reason == "" {
		return "instant add column requires whole-transaction copy fallback"
	}
	return fmt.Sprintf("%s: %s", ErrInstantAddCopyFallback.Error(), e.reason)
}

func (e *instantAddCopyFallbackError) Unwrap() error {
	if e.reason == "" {
		return nil
	}
	return ErrInstantAddCopyFallback
}

// NewInstantAddCopyFallback constructs an internal fallback sentinel error
// optionally annotated with a diagnostic reason explaining why the implicit
// INSTANT ADD attempt was disqualified.
func NewInstantAddCopyFallback(reason string) error {
	if reason == "" {
		return ErrInstantAddCopyFallback
	}
	return &instantAddCopyFallbackError{reason: reason}
}

// IsInstantAddCopyFallback reports whether err is or wraps
// ErrInstantAddCopyFallback.
func IsInstantAddCopyFallback(err error) bool {
	return errors.Is(err, ErrInstantAddCopyFallback)
}
