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

package plan

import (
	"context"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// MapShortCharTypeVariable is the system variable (session and global,
// default on) that lets DDL store CHAR(N) / VARCHAR(N), N <= 4, columns as
// RuneX. It only decides the storage of the columns a DDL statement declares
// while it is set: a column stored either way, before or after it changes,
// stays readable and writable.
const MapShortCharTypeVariable = "map_short_char_type"

// runeRemapKey marks a DDL statement context whose declared columns may be
// stored as RuneX.
type runeRemapKey struct{}

// withRuneRemap returns ctx's context, marked to store the CHAR(N) /
// VARCHAR(N), N <= 4, columns a DDL statement declares on a table of database
// db as RuneX when that is allowed:
//   - not for external tables, whose scans read the declared types;
//   - not in system databases, whose tables internal code reads as strings;
//   - only while MapShortCharTypeVariable is on in the session.
func withRuneRemap(ctx CompilerContext, db string, external bool) context.Context {
	if external || parsers.IsSystemDatabase(db) {
		return ctx.GetContext()
	}
	enabled, fixed := ctx.GetContext().Value(shortCharStorageKey{}).(bool)
	if !fixed {
		enabled = runeTypesEnabled(ctx)
	}
	if !enabled {
		return ctx.GetContext()
	}
	return context.WithValue(ctx.GetContext(), runeRemapKey{}, true)
}

// shortCharStorageKey fixes whether a DDL statement stores short CHAR /
// VARCHAR columns as RuneX; see WithShortCharStorage.
type shortCharStorageKey struct{}

// WithShortCharStorage returns ctx, in which DDL stores the CHAR(N) /
// VARCHAR(N), N <= 4, columns it declares as RuneX when runes is true and as
// declared otherwise, whatever MapShortCharTypeVariable says. A restore uses
// it to recreate the storage types of the table it copies data into.
func WithShortCharStorage(ctx context.Context, runes bool) context.Context {
	return context.WithValue(ctx, shortCharStorageKey{}, runes)
}

// WithShortCharColumnStorage returns ctx, in which DDL stores as RuneX
// exactly the CHAR(N) / VARCHAR(N), N <= 4, columns named in runeColumns, and
// every other column as declared, whatever MapShortCharTypeVariable says
// (defines.WithShortCharColumns). A restore uses it to recreate a table whose
// columns were declared under different settings, so that some are RuneX and
// some are not.
func WithShortCharColumnStorage(ctx context.Context, runeColumns []string) context.Context {
	return defines.WithShortCharColumns(ctx, runeColumns)
}

// RuneColumnNames returns the names of the columns def stores as RuneX, nil
// when there are none: the layout WithShortCharColumnStorage recreates.
func RuneColumnNames(def *plan.TableDef) []string {
	var names []string
	for _, col := range def.GetCols() {
		if types.T(col.Typ.Id).IsRune() {
			names = append(names, col.Name)
		}
	}
	return names
}

// tableRuneRemap is withRuneRemap for a DDL statement that changes the
// existing table tableDef.
func tableRuneRemap(ctx CompilerContext, tableDef *TableDef) context.Context {
	return withRuneRemap(ctx, tableDef.DbName, tableDef.TableType == catalog.SystemExternalRel)
}

func runeTypesEnabled(ctx CompilerContext) bool {
	value, err := ctx.ResolveVariable(MapShortCharTypeVariable, true, false)
	if err != nil {
		return false
	}
	// The default is an int64; SET stores the bool type's int8.
	switch on := value.(type) {
	case int64:
		return on != 0
	case int8:
		return on != 0
	}
	return false
}

// columnStorageType returns the type that stores a column declared as typ.
//
// A DDL that rebuilds an existing table (COPY ALTER, TRUNCATE) keeps the
// RuneX type its planned schema gives the column, whoever runs it; a CLONE or
// a partition (exactStorage) keeps every column's planned storage type. A
// CREATE TABLE ... LIKE (declaresAnew) declares a new table, so its columns
// are stored as any other declaration is. Other declarations become RuneX
// only in a statement withRuneRemap marked, and never in trusted internal
// DDL, which creates system schemas.
func columnStorageType(ctx context.Context, column *tree.ColumnTableDef, typ plan.Type, replay *persistedDDLReplay) plan.Type {
	if runeColumns, ok := defines.ShortCharColumns(ctx); ok {
		if _, isRune := runeColumns[strings.ToLower(column.Name.ColName())]; !isRune {
			return typ
		}
		if runeTyp, ok := makeTypeByPlan2Type(typ).RuneStorageType(); ok {
			return withRuneStorage(typ, runeTyp.PlanType())
		}
		return typ
	}
	if replay != nil && replay.target != nil && (replay.exactStorage || !replay.declaresAnew) {
		planned := FindColumn(replay.target.Cols, column.Name.ColName())
		if planned != nil && declaresRuneType(typ, planned.Typ) {
			return withRuneStorage(typ, planned.Typ)
		}
		if planned != nil && replay.exactStorage {
			return typ
		}
	}
	return declaredStorageType(ctx, typ)
}

// declaredStorageType returns the type that stores a column declared as typ
// in the DDL statement context ctx: RuneX when withRuneRemap marked ctx and
// typ has one, typ otherwise.
func declaredStorageType(ctx context.Context, typ plan.Type) plan.Type {
	if marked, _ := ctx.Value(runeRemapKey{}).(bool); !marked || defines.IsInternalExecutor(ctx) {
		return typ
	}
	runeTyp, ok := makeTypeByPlan2Type(typ).RuneStorageType()
	if !ok {
		return typ
	}
	return withRuneStorage(typ, runeTyp.PlanType())
}

// ctasColumnStorageType returns the type that stores a CREATE TABLE ... AS
// SELECT column whose query output has type typ. The column declares the
// CHAR / VARCHAR the output stands for, whatever stores the source, and is
// stored as such a declaration is in the statement context ctx.
func ctasColumnStorageType(ctx context.Context, typ plan.Type) plan.Type {
	if t := makeTypeByPlan2Type(typ); t.Oid.IsRune() {
		str := t.RuneStringType()
		typ.Id, typ.Width, typ.Scale = int32(str.Oid), str.Width, str.Scale
	}
	return declaredStorageType(ctx, typ)
}

// declaresRuneType reports whether planned is a RuneX type that stores
// declared.
func declaresRuneType(declared, planned plan.Type) bool {
	runeTyp := makeTypeByPlan2Type(planned)
	if !runeTyp.Oid.IsRune() {
		return false
	}
	str := runeTyp.RuneStringType()
	return declared.Id == int32(str.Oid) && declared.Width == str.Width &&
		declared.Charset == uint32(str.Charset) && declared.CollationVersion == uint32(str.CollationVersion)
}

// withRuneStorage returns the declared column type typ stored as the RuneX
// type runeTyp, keeping its column attributes.
func withRuneStorage(typ, runeTyp plan.Type) plan.Type {
	typ.Id = runeTyp.Id
	typ.Width = runeTyp.Width
	typ.Scale = runeTyp.Scale
	return typ
}

// buildRuneDefaultExpr builds the DEFAULT of a column stored as the RuneX
// type typ. The default is admitted exactly as for the CHAR / VARCHAR the
// column declares (width, sql_mode, literal domain), then packed into typ. A
// constant default is packed once here, so a value the RuneX cannot hold is
// rejected by the DDL instead of by every later INSERT.
func buildRuneDefaultExpr(
	bindCtx context.Context,
	col *tree.ColumnTableDef,
	typ plan.Type,
	proc *process.Process,
	columns []*ColDef,
	purpose defaultExprBindingPurpose,
	observe func(source, assigned *plan.Expr),
	signedDecimalLiteralDomain bool,
) (*plan.Default, error) {
	declared := typ
	str := makeTypeByPlan2Type(typ).RuneStringType()
	declared.Id, declared.Width, declared.Scale = int32(str.Oid), str.Width, str.Scale
	def, err := buildDefaultExprWithColumnsForceDomain(
		bindCtx, col, declared, proc, columns, purpose, observe, signedDecimalLiteralDomain)
	if err != nil || def.Expr == nil {
		return def, err
	}
	if lit, ok := def.Expr.Expr.(*plan.Expr_Lit); ok && lit.Lit.Isnull {
		// a NULL default is the NULL of the column type, as for a CHAR
		def.Expr.Typ = withRuneStorage(def.Expr.Typ, typ)
		return def, nil
	}
	packed, err := appendCastBeforeExpr(bindCtx, def.Expr, typ)
	if err != nil {
		return nil, err
	}
	if proc != nil && function.IsConstant(def.Expr, false) {
		executor, err := colexec.NewExpressionExecutor(processForBoundExpr(bindCtx, packed, proc), packed)
		if err != nil {
			return nil, err
		}
		_, err = executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
		executor.Free()
		if err != nil {
			return nil, err
		}
	}
	def.Expr = packed
	return def, nil
}

// replayedTypeChange is a column that a LIKE replay stores as a different type
// than the table it copies: a CHAR / VARCHAR the session now stores as RuneX.
type replayedTypeChange struct {
	planned, stored plan.Type
}

// typeChanges returns the columns of cols whose stored type differs from the
// replayed table's, by their position in cols: the ColPos of a reference in
// an expression bound over cols.
func (r *persistedDDLReplay) typeChanges(cols []*ColDef) map[int32]replayedTypeChange {
	if r == nil || r.target == nil {
		return nil
	}
	return columnTypeChanges(r.target.Cols, cols)
}

// columnTypeChanges returns the columns of stored whose type differs from the
// same-name column of planned, by their position in stored.
func columnTypeChanges(planned, stored []*ColDef) map[int32]replayedTypeChange {
	byName := make(map[string]*ColDef, len(planned))
	for _, col := range planned {
		if col != nil {
			byName[strings.ToLower(col.Name)] = col
		}
	}
	var changes map[int32]replayedTypeChange
	for i, col := range stored {
		if col == nil {
			continue
		}
		p := byName[strings.ToLower(col.Name)]
		if p == nil || p.Typ.Id == col.Typ.Id {
			continue
		}
		if changes == nil {
			changes = make(map[int32]replayedTypeChange)
		}
		changes[int32(i)] = replayedTypeChange{planned: p.Typ, stored: col.Typ}
	}
	return changes
}

// adaptReplayedExpr keeps a bound expression that a LIKE replay copies from
// the source table valid when the replay stores some columns as a different
// type: each reference to such a column reads it back as the type the
// expression was bound with, and the value is cast to result, the stored type
// of the column the expression computes, when that changed (nil: no result).
func adaptReplayedExpr(ctx context.Context, expr *Expr, changes map[int32]replayedTypeChange, result *plan.Type) (*Expr, error) {
	if expr == nil || (len(changes) == 0 && result == nil) {
		return expr, nil
	}
	if err := castChangedColumnRefs(ctx, expr, changes); err != nil {
		return nil, err
	}
	if result != nil && expr.Typ.Id != result.Id {
		return appendCastBeforeExpr(ctx, expr, *result)
	}
	return expr, nil
}

func castChangedColumnRefs(ctx context.Context, expr *Expr, changes map[int32]replayedTypeChange) error {
	if len(changes) == 0 {
		return nil
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		change, ok := changes[e.Col.ColPos]
		if e.Col.RelPos != 0 || !ok || expr.Typ.Id != change.planned.Id {
			return nil
		}
		ref := DeepCopyExpr(expr)
		ref.Typ = change.stored
		ref.Typ.NotNullable = expr.Typ.NotNullable
		cast, err := appendCastBeforeExpr(ctx, ref, expr.Typ)
		if err != nil {
			return err
		}
		*expr = *cast
	case *plan.Expr_F:
		for _, arg := range e.F.Args {
			if err := castChangedColumnRefs(ctx, arg, changes); err != nil {
				return err
			}
		}
	case *plan.Expr_List:
		for _, item := range e.List.List {
			if err := castChangedColumnRefs(ctx, item, changes); err != nil {
				return err
			}
		}
	}
	return nil
}

// promoteRuneArguments casts every RuneX value of a function that does not
// take RuneX natively (function.TakesRuneAs) to the CHAR / VARCHAR it
// stands for. It runs before any function-specific binding, so the binding of
// every other function sees the string type a CHAR(N) / VARCHAR(N) column
// would have, and none of its special cases has to know RuneX.
//
// A comparison keeps RuneX only beside operands of a RuneX or string type (or
// an untyped NULL): compared with a number, a temporal value or JSON, a RuneX
// operand binds as its string, as a CHAR(N) column would.
func promoteRuneArguments(ctx context.Context, name string, args []*Expr) ([]*Expr, error) {
	switch function.TakesRuneAs(name) {
	case function.RuneNative:
		return args, nil
	case function.RuneCompared:
		if !slices.ContainsFunc(args, notRuneComparable) {
			return args, nil
		}
	}
	var promoted []*Expr
	for i, arg := range args {
		// A cast's target type must retain its storage representation on rebind.
		if arg == nil || !types.T(arg.Typ.Id).IsRune() || arg.GetT() != nil {
			continue
		}
		if promoted == nil {
			promoted = append([]*Expr(nil), args...)
		}
		cast, err := runeAsString(ctx, arg)
		if err != nil {
			return nil, err
		}
		promoted[i] = cast
	}
	if promoted == nil {
		return args, nil
	}
	return promoted, nil
}

// runeAsString returns the RuneX expression e cast to the CHAR(N) /
// VARCHAR(N) it stands for.
func runeAsString(ctx context.Context, e *Expr) (*Expr, error) {
	str := makeTypeByPlan2Type(e.Typ).RuneStringType()
	target := makePlan2Type(&str)
	target.NotNullable = e.Typ.NotNullable
	return appendCastBeforeExpr(ctx, e, target)
}

// notRuneComparable reports an operand beside which a RuneX operand binds as
// its string: one that is not RuneX, a string or an untyped NULL. An IN list
// is judged by its items.
func notRuneComparable(arg *Expr) bool {
	if arg == nil {
		return false
	}
	if list := arg.GetList(); list != nil {
		return slices.ContainsFunc(list.List, notRuneComparable)
	}
	t := types.T(arg.Typ.Id)
	return !t.IsRune() && !t.IsMySQLString() && t != types.T_any
}
