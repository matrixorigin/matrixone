// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"
	"strings"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
)

type persistedDDLReplayKey struct{}
type legacyTableExpressionReplayKey struct{}
type tableDumpRadixReplayKey struct{}
type releasedRadixMetadataKey struct{}
type tableDumpV1IntegerZerofillReplayKey struct{}

// WithTableDumpV1IntegerZerofillReplay permits the v1 archive reader to bind
// its old CREATE text exactly as before. Integer ZEROFILL was not persisted
// in the column type; reinterpreting it now can change the stored domain.
// The reader still has to verify the planned schema before executing CREATE.
func WithTableDumpV1IntegerZerofillReplay(ctx context.Context) context.Context {
	return context.WithValue(ctx, tableDumpV1IntegerZerofillReplayKey{}, true)
}

func isTableDumpV1IntegerZerofillReplay(ctx context.Context) bool {
	return ctx.Value(tableDumpV1IntegerZerofillReplayKey{}) == true
}

// WithTableDumpRadixReplay starts archive DDL under the historical radix
// policy. Bound archives may recreate an expression under the other policy
// when the historical scaffold fails. The supplied expression still has to
// pass the independent, complete bound-expression verification before LOAD.
func WithTableDumpRadixReplay(ctx context.Context, boundArchive bool) context.Context {
	return context.WithValue(function.WithPersistedRadixBinding(ctx, true), tableDumpRadixReplayKey{}, boundArchive)
}

func retryTableDumpRadixBinding[T any](ctx context.Context, bind func(context.Context) (T, error)) (T, error) {
	value, err := bind(ctx)
	if err == nil || ctx.Err() != nil || ctx.Value(tableDumpRadixReplayKey{}) != true ||
		!function.LegacyPersistedRadixBinding(ctx) {
		return value, err
	}
	return bind(function.WithPersistedRadixBinding(ctx, false))
}

// WithLegacyTableExpressionReplay permits historical RANDOM_BYTES in
// generated columns and CHECK constraints while a persisted definition is
// replayed or verified.
func WithLegacyTableExpressionReplay(ctx context.Context) context.Context {
	return context.WithValue(ctx, legacyTableExpressionReplayKey{}, true)
}

// TableDumpCheckOrdinals records generated suffixes that differ from the position
// after ALTER or accompany a released __mo_chk_N name in the archive DDL.
type TableDumpCheckOrdinals []uint32

func (ordinals TableDumpCheckOrdinals) ForCheck(index int) uint32 {
	if index < len(ordinals) && ordinals[index] != 0 {
		return ordinals[index]
	}
	return uint32(index + 1)
}

// IsLegacyGenerated distinguishes a released generated name from an explicit
// constraint with the same spelling. Only DUMP supplies the recorded ordinal.
func (ordinals TableDumpCheckOrdinals) IsLegacyGenerated(index int, name string) bool {
	return index < len(ordinals) && ordinals[index] != 0 && name == LegacyGeneratedCheckName(ordinals[index])
}

func WithTableDumpSchemaReplay(ctx context.Context, ordinals TableDumpCheckOrdinals) context.Context {
	return context.WithValue(ctx, legacyTableExpressionReplayKey{}, ordinals)
}

// TableDumpSchemaReplay identifies archive CREATE and returns its CHECK ordinals.
func TableDumpSchemaReplay(ctx context.Context) (TableDumpCheckOrdinals, bool) {
	ordinals, ok := ctx.Value(legacyTableExpressionReplayKey{}).(TableDumpCheckOrdinals)
	return ordinals, ok
}

// persistedDDLReplay carries the already-bound expressions of an existing
// table through SQL reconstruction. New declarations and physical type changes
// still bind from SQL; character-only changes adapt affected typed nodes without
// re-authoring unaffected computation using the current session.
type persistedDDLReplay struct {
	tableName string
	// target is borrowed and remains immutable while this replay is active.
	target    *planpb.TableDef
	copyAlter bool
	columns   map[string]*replayedColumnExpressions
	checks    map[string]*planpb.CheckDef
	// Inverse of the visible CREATE coordinates, used by in-place MODIFY.
	rawPositions map[int32]int32
	err          error
	// exactStorage: every column keeps target's storage type (a CLONE, whose
	// data objects are copied as they are, or a partition, which stores its
	// rows as its parent does), so no CHAR / VARCHAR becomes RuneX.
	exactStorage bool
	// declaresAnew: the replay is a CREATE TABLE ... LIKE, a new table whose
	// short CHAR / VARCHAR columns are stored as the current session's
	// map_short_char_type says, whatever stores the source's.
	declaresAnew bool
	// Private reconstruction of a resolved, already authored FK layout. The
	// ordinary LIKE expression replay is deliberately not such an operation.
	retainForeignKeyLayout bool
	// Only an internal CREATE that replaces an existing table can retain a
	// tail-only AUTO_INCREMENT column from its already validated definition.
	allowedAutoIncrementTails map[string]struct{}
}

type replayedColumnExpressions struct {
	columnType  planpb.Type
	defaultExpr *planpb.Default
	onUpdate    *planpb.OnUpdate
	generated   *planpb.GeneratedCol
}

// checkReferencesPreservedByColID reports whether every column a persisted
// CHECK expression references still resolves by ColId in the COPY target.
// Column identity separates a retained CHECK (its source columns survive,
// renamed or not) from a same-name replacement whose original references were
// dropped and would resolve only through a recreated name. Synthetic LIKE
// columns can carry zero IDs; their declarations are unchanged in the
// reconstructed skeleton, so their existing name resolution stays accepted.
func checkReferencesPreservedByColID(expr *planpb.Expr, originalCols []*planpb.ColDef, originalIsCluster bool, targetByID map[uint64]*planpb.ColDef) bool {
	preserved := true
	var walk func(e *planpb.Expr)
	walk = func(e *planpb.Expr) {
		if e == nil || !preserved {
			return
		}
		if ref := e.GetCol(); ref != nil && ref.RelPos == 0 {
			if ref.ColPos < 0 || int(ref.ColPos) >= len(originalCols) {
				preserved = false
				return
			}
			oldCol := originalCols[ref.ColPos]
			if oldCol == nil || oldCol.Hidden || oldCol.Name == catalog.Row_ID ||
				(originalIsCluster && util.IsClusterTableAttribute(oldCol.GetOriginCaseName())) {
				preserved = false
				return
			}
			if oldCol.ColId != 0 && targetByID[oldCol.ColId] == nil {
				preserved = false
				return
			}
		}
		if f := e.GetF(); f != nil {
			for _, arg := range f.Args {
				walk(arg)
			}
		}
		if list := e.GetList(); list != nil {
			for _, item := range list.List {
				walk(item)
			}
		}
	}
	walk(expr)
	return preserved
}

// WithPersistedDDLReplay scopes expression preservation to one reconstructed
// CREATE used by COPY ALTER, CREATE TABLE LIKE, and TRUNCATE.
func WithPersistedDDLReplay(ctx context.Context, original, target *planpb.TableDef) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = defines.WithoutAlterCopyColumnLimit(ctx)
	if original == nil || target == nil {
		return ctx
	}
	replay := &persistedDDLReplay{
		tableName:    strings.ToLower(target.Name),
		target:       target,
		columns:      make(map[string]*replayedColumnExpressions),
		checks:       make(map[string]*planpb.CheckDef),
		rawPositions: make(map[int32]int32),
	}
	targetByID := make(map[uint64]*planpb.ColDef, len(target.Cols))
	targetRawPosByID := make(map[uint64]int32, len(target.Cols))
	targetVisiblePosByID := make(map[uint64]int32, len(target.Cols))
	targetByName := make(map[string]*planpb.ColDef, len(target.Cols))
	targetRawPosByName := make(map[string]int32, len(target.Cols))
	targetVisiblePosByName := make(map[string]int32, len(target.Cols))
	targetIsCluster := util.TableIsClusterTable(target.TableType)
	originalIsCluster := util.TableIsClusterTable(original.TableType)
	var visiblePos int32
	for i, col := range target.Cols {
		if col == nil || col.Hidden || col.Name == catalog.Row_ID ||
			(targetIsCluster && util.IsClusterTableAttribute(col.GetOriginCaseName())) {
			continue
		}
		replay.rawPositions[visiblePos] = int32(i)
		targetByID[col.ColId] = col
		targetRawPosByID[col.ColId] = int32(i)
		targetVisiblePosByID[col.ColId] = visiblePos
		key := strings.ToLower(col.Name)
		targetByName[key] = col
		targetRawPosByName[key] = int32(i)
		targetVisiblePosByName[key] = visiblePos
		visiblePos++
	}
	rawPositions := make(map[int32]int32, len(original.Cols))
	visiblePositions := make(map[int32]int32, len(original.Cols))
	compatible := make(map[int32]bool, len(original.Cols))
	characterTypes := make(map[int32]planpb.Type)
	for i, oldCol := range original.Cols {
		if oldCol == nil || oldCol.Hidden || oldCol.Name == catalog.Row_ID ||
			(originalIsCluster && util.IsClusterTableAttribute(oldCol.GetOriginCaseName())) {
			continue
		}
		newCol := targetByID[oldCol.ColId]
		rawPos, ok := targetRawPosByID[oldCol.ColId]
		visiblePos := targetVisiblePosByID[oldCol.ColId]
		if !ok || newCol == nil || oldCol.ColId == 0 {
			// Synthetic columns in LIKE can have zero IDs. Their names and
			// declarations are unchanged in the reconstructed skeleton.
			key := strings.ToLower(oldCol.Name)
			newCol = targetByName[key]
			rawPos, ok = targetRawPosByName[key]
			visiblePos = targetVisiblePosByName[key]
		}
		if !ok || newCol == nil {
			continue
		}
		rawPositions[int32(i)] = rawPos
		visiblePositions[int32(i)] = visiblePos
		// Nullability alone does not change expression values. Auto-increment
		// changes generated-column legality, while enum order, charset and
		// CHAR padding change value semantics. Rebind affected expressions.
		compatible[int32(i)] = oldCol.Typ.Id == newCol.Typ.Id &&
			oldCol.Typ.Width == newCol.Typ.Width && oldCol.Typ.Scale == newCol.Typ.Scale &&
			oldCol.Typ.AutoIncr == newCol.Typ.AutoIncr &&
			oldCol.Typ.Enumvalues == newCol.Typ.Enumvalues &&
			oldCol.Typ.SameCollation(newCol.Typ) &&
			oldCol.Typ.PadSpace == newCol.Typ.PadSpace
		// A character-domain change invalidates only the affected operation,
		// not its unrelated, already-bound children (for example decimal /).
		if oldCol.Typ.Id == newCol.Typ.Id && oldCol.Typ.Width == newCol.Typ.Width &&
			oldCol.Typ.Scale == newCol.Typ.Scale && oldCol.Typ.AutoIncr == newCol.Typ.AutoIncr &&
			oldCol.Typ.Enumvalues == newCol.Typ.Enumvalues {
			if isCharacterColumnType(oldCol.Typ) {
				characterTypes[int32(i)] = newCol.Typ
			}
		}
	}
	copyExpression := func(expr *planpb.Expr, positions map[int32]int32, retainLegacyPower bool) *planpb.Expr {
		if expr == nil {
			return nil
		}
		copy := DeepCopyExpr(expr)
		storedPeriod := requiresPeriodReplay(expr)
		// Only an immediate column or its compiler-generated conversion can
		// adapt to a retained physical argument. Outside PERIOD, rebind the
		// affected sibling path without re-authoring the retained subtree.
		var valid func(*planpb.Expr, bool, types.T, bool) bool
		valid = func(e *planpb.Expr, legacyPowerOperand bool, periodTarget types.T, sibling bool) bool {
			if e == nil {
				return true
			}
			if ref := e.GetCol(); ref != nil && ref.RelPos == 0 {
				if rawPos, ok := rawPositions[ref.ColPos]; ok && storedPeriod && compatible[ref.ColPos] {
					// A declaration may gain NOT NULL after the expression was
					// bound. Retain its original scope and only revoke a proof.
					e.Typ.NotNullable = e.Typ.NotNullable && replayPeriodColumnNotNullable(target.Cols[rawPos])
				}
				if !compatible[ref.ColPos] {
					if typ, ok := characterTypes[ref.ColPos]; ok {
						e.Typ.Charset = typ.Charset
						e.Typ.CollationVersion = typ.CollationVersion
						e.Typ.PadSpace = typ.PadSpace
					} else if rawPos, ok := rawPositions[ref.ColPos]; ok && legacyPowerOperand &&
						e.Typ.Id == int32(types.T_float64) && exactLegacyPowerInput(types.T(target.Cols[rawPos].Typ.Id)) {
						// These operands widen exactly to the released POW
						// overload's DOUBLE input. Other dependency changes
						// need an explicitly re-authored CHECK.
						typ := target.Cols[rawPos].Typ
						e.Typ.Id, e.Typ.Width, e.Typ.Scale = typ.Id, typ.Width, typ.Scale
					} else if rawPos, ok := rawPositions[ref.ColPos]; ok &&
						exactPeriodReplayColumn(e.Typ, original.Cols[ref.ColPos], target.Cols[rawPos], periodTarget, sibling) {
						wasNotNull := e.Typ.NotNullable
						e.Typ = target.Cols[rawPos].Typ
						e.Typ.NotNullable = wasNotNull && replayPeriodColumnNotNullable(target.Cols[rawPos])
					} else {
						return false
					}
				}
				ref.ColPos = positions[ref.ColPos]
			}
			if f := e.GetF(); f != nil {
				fid, overload := function.DecodeOverloadID(f.GetFunc().GetObj())
				legacyPower := retainLegacyPower && fid == function.POW && overload == 0
				legacyBinary := legacyBinaryOverload(f)
				period := periodReplayCall(f)
				implicitCast := periodReplayImplicitCast(f)
				periodCast := implicitCast && periodTarget != 0 && types.T(e.Typ.Id) == periodTarget &&
					exactPeriodInput(types.T(f.Args[0].Typ.Id), periodTarget)
				sibling = sibling && !function.IsPeriodOverload(f.GetFunc().GetObj()) && !f.SyntaxExplicitCast
				changed := false
				for i, arg := range f.Args {
					if arg == nil {
						continue
					}
					if legacyBinary {
						if ref := arg.GetCol(); ref != nil && ref.RelPos == 0 && !compatible[ref.ColPos] {
							if rawPos, ok := rawPositions[ref.ColPos]; ok && legacyBinaryVarcharWideningAfterDumpRestore(arg.Typ, original.Cols[ref.ColPos].Typ, target.Cols[rawPos].Typ) {
								// The released BINARY overload is byte-capped independently of the
								// source declaration. Adapt only a direct VARCHAR widening and
								// retain the original overload and result metadata.
								arg.Typ.Width = target.Cols[rawPos].Typ.Width
								ref.ColPos = positions[ref.ColPos]
								continue
							}
						}
					}
					before := arg.Typ
					beforeFunc := arg.GetF()
					var beforeList *planpb.Expr
					if arg.GetList() != nil {
						beforeList = DeepCopyExpr(arg)
						// Coordinate-only remapping is not a new operand type contract.
						remapGeneratedColExprPositions(beforeList, positions)
					}
					var input types.T
					if period {
						input = types.T(before.Id)
					} else if periodCast && i == 0 {
						input = periodTarget
					}
					if !valid(arg, legacyPower, input, sibling) {
						return false
					}
					if period && before.Id != arg.Typ.Id {
						// A formerly direct column may now need a physical cast.
						// Its target is the overload's conversion type, not the
						// former column declaration (which carries storage width).
						sourceType := makeTypeByPlan2Expr(arg)
						castType := types.T(before.Id).ToType()
						function.SetTargetScaleFromSource(&sourceType, &castType)
						bound, err := appendCastBeforeExpr(ctx, arg, makePlan2Type(&castType))
						if err != nil {
							replay.err = err
							return false
						}
						f.Args[i] = bound
					}
					changed = changed || !proto.Equal(&before, &arg.Typ) ||
						(sibling && periodReplayImplicitCast(beforeFunc) && beforeFunc != arg.GetF()) ||
						(beforeList != nil && !proto.Equal(beforeList, arg))
				}
				if changed && period {
					// Old STRICT annotations cannot survive a nullable input.
					for _, arg := range f.Args {
						e.Typ.NotNullable = e.Typ.NotNullable && arg.Typ.NotNullable
					}
				}
				if changed && implicitCast &&
					(periodCast && f.Args[0].Typ.Id == e.Typ.Id || sibling && !periodCast && e != copy) {
					// PERIOD's physical boundary omits identity casts. On a
					// sibling path, an inferred conversion belongs to its
					// consuming operator. Let that operator infer a new
					// conversion over the changed storage domain.
					*e = *f.Args[0]
					return true
				}
				if changed && sibling && implicitCast && e == copy {
					// Keep the declared assignment domain while rebuilding
					// its conversion over the rebound child.
					bound, err := makePlan2CastExprWithName(ctx, f.Args[0], e.Typ, f.Func.ObjName)
					if err != nil {
						replay.err = err
						return false
					}
					*e = *bound
					return true
				}
				if changed && periodCast {
					// Verify that the old CAST still accepts the new input;
					// retaining its identity keeps its original coercion policy.
					e.Typ.NotNullable = e.Typ.NotNullable && f.Args[0].Typ.NotNullable
					f.Args[1].Typ.NotNullable = e.Typ.NotNullable
					args := []types.Type{makeTypeByPlan2Expr(f.Args[0]), makeTypeByPlan2Expr(f.Args[1])}
					if _, err := function.GetFunctionByNameWithOverload(ctx, f.Func.ObjName, args, overload); err != nil {
						replay.err = err
						return false
					}
				}
				if changed && f.Func != nil && !period {
					// Name-based binding selects the current, uncapped BINARY overload.
					// Only the direct VARCHAR widening above can retain the released
					// byte-capped contract; every other change must fail closed.
					if legacyBinary {
						return false
					}
					// Authored and assignment CAST targets are boundaries, not
					// inferred results. Only compiler-owned character coercions
					// follow their changed input; root assignment has its own owner.
					cast := len(f.Args) == 2 && f.Args[1].GetT() != nil &&
						IsAssignmentCastFamilyName(f.Func.ObjName)
					if cast && storedPeriod && !f.Args[0].Typ.NotNullable {
						e.Typ.NotNullable = false
						f.Args[1].Typ.NotNullable = false
					}
					if cast && isPersistedCharacterCoercion(e) {
						bound, err := refreshedPersistedCharacterCoercion(ctx, e)
						if err != nil {
							replay.err = err
							return false
						}
						e.Expr, e.Typ = bound.Expr, bound.Typ
					} else if !cast {
						for i, arg := range f.Args {
							if sibling && periodReplayImplicitCast(arg.GetF()) {
								// Inferred coercions on the other operands also belong to
								// the old operator signature. Rebind over the original
								// operands so an old literal cast cannot dictate the new
								// comparison or arithmetic domain.
								arg = arg.GetF().Args[0]
							}
							var err error
							f.Args[i], err = refreshedPersistedCharacterCoercion(ctx, arg)
							if err != nil {
								replay.err = err
								return false
							}
						}
						bindingCtx := function.WithBoundTrimBinding(ctx, f.Func.Obj)
						if legacyPower {
							bindingCtx = function.WithLegacyPowerForTableDump(ctx)
						}
						bound, err := BindFuncExprImplByPlanExpr(bindingCtx, f.Func.ObjName, f.Args)
						if err != nil {
							replay.err = err
							return false
						}
						preserveReboundFunctionMetadata(f, bound.GetF())
						e.Expr, e.Typ = bound.Expr, bound.Typ
					}
				}
			}
			if list := e.GetList(); list != nil {
				for _, item := range list.List {
					if !valid(item, false, 0, sibling) {
						return false
					}
				}
			}
			return true
		}
		if storedPeriod && !checkReferencesPreservedByColID(expr, original.Cols, originalIsCluster, targetByID) {
			return nil
		}
		if !valid(copy, false, 0, storedPeriod) {
			return nil
		}
		return copy
	}
	// CONVERT may add a destination assignment around an otherwise unchanged
	// typed expression. Prove that exact transformation before preserving it;
	// physical dependency changes or newly authored SQL still take the ordinary binder.
	copyAssignment := func(source, target *planpb.Expr, oldType, typ planpb.Type, retainLegacyPower bool) *planpb.Expr {
		raw := copyExpression(source, rawPositions, retainLegacyPower)
		if raw == nil {
			return nil
		}
		unchanged := DeepCopyExpr(source)
		remapGeneratedColExprPositions(unchanged, rawPositions)
		if proto.Equal(raw, target) || proto.Equal(unchanged, target) {
			visible := copyExpression(source, visiblePositions, retainLegacyPower)
			if requiresPeriodReplay(source) && !isSameColumnType(raw.Typ, source.Typ) {
				// A changed operator can introduce an assignment boundary
				// that the original expression did not require.
				converted, err := convertedPersistedAssignment(ctx, visible, typ)
				if err != nil {
					replay.err = err
				}
				return converted
			}
			// The CONVERT skeleton still carries the old expression. Retarget
			// its binary assignment without rebinding the typed computation.
			if (typ.Id == int32(types.T_binary) || typ.Id == int32(types.T_varbinary)) &&
				!ctasSameDefaultType(oldType, typ) && !ctasSameDefaultType(source.Typ, typ) {
				converted, err := convertedPersistedAssignment(ctx, visible, typ)
				if err != nil {
					replay.err = err
				}
				return converted
			}
			return visible
		}
		converted, err := convertedPersistedAssignment(ctx, raw, typ)
		if err != nil || !proto.Equal(converted, target) {
			return nil
		}
		visible, err := convertedPersistedAssignment(ctx, copyExpression(source, visiblePositions, retainLegacyPower), typ)
		if err != nil {
			return nil
		}
		return visible
	}
	for _, oldCol := range original.Cols {
		if oldCol == nil {
			continue
		}
		newCol := targetByID[oldCol.ColId]
		if oldCol.ColId == 0 || newCol == nil {
			newCol = targetByName[strings.ToLower(oldCol.Name)]
		}
		if newCol == nil {
			continue
		}
		entry := &replayedColumnExpressions{columnType: oldCol.Typ}
		if oldCol.Default != nil && newCol.Default != nil {
			expr := copyAssignment(oldCol.Default.Expr, newCol.Default.Expr, oldCol.Typ, newCol.Typ, false)
			unchangedAbsentDefault := oldCol.Default.Expr == nil && newCol.Default.Expr == nil &&
				proto.Equal(&oldCol.Typ, &newCol.Typ) && proto.Equal(oldCol.Default, newCol.Default)
			if unchangedAbsentDefault || expr != nil {
				entry.defaultExpr = proto.Clone(newCol.Default).(*planpb.Default)
				entry.defaultExpr.Expr = expr
			}
		}
		if oldCol.OnUpdate != nil && oldCol.OnUpdate.Expr != nil && newCol.OnUpdate != nil {
			if expr := copyAssignment(oldCol.OnUpdate.Expr, newCol.OnUpdate.Expr, oldCol.Typ, newCol.Typ, false); expr != nil {
				entry.onUpdate = proto.Clone(newCol.OnUpdate).(*planpb.OnUpdate)
				entry.onUpdate.Expr = expr
			}
		}
		if oldCol.GeneratedCol != nil && oldCol.GeneratedCol.Expr != nil && newCol.GeneratedCol != nil {
			if expr := copyAssignment(oldCol.GeneratedCol.Expr, newCol.GeneratedCol.Expr, oldCol.Typ, newCol.Typ, retainedGeneratedPower(newCol)); expr != nil {
				entry.generated = proto.Clone(newCol.GeneratedCol).(*planpb.GeneratedCol)
				entry.generated.Expr = expr
			}
		}
		replay.columns[strings.ToLower(newCol.Name)] = entry
	}
	targetChecks := make(map[string]*planpb.CheckDef, len(target.Checks))
	for _, check := range target.Checks {
		if check != nil {
			targetChecks[strings.ToLower(check.Name)] = check
		}
	}
	for _, oldCheck := range original.Checks {
		if oldCheck == nil || oldCheck.Check == nil {
			continue
		}
		newCheck := targetChecks[strings.ToLower(oldCheck.Name)]
		if newCheck == nil || !proto.Equal(oldCheck.Check, newCheck.Check) {
			continue
		}
		// Replay only a retained CHECK. RENAME and CHANGE rewrite its authored
		// SQL but keep every referenced ColId, so its preserved bound
		// expression remains correct and must not be rebound under the current
		// session settings (for example div_precision_increment). A same-name
		// replacement authored in this ALTER can reach the dropped column's
		// name and bind a positionally identical expression over different
		// columns; it must bind from its own declaration text below instead of
		// replaying the old expression.
		if !checkReferencesPreservedByColID(oldCheck.Check, original.Cols, originalIsCluster, targetByID) {
			continue
		}
		if expr := copyExpression(oldCheck.Check, visiblePositions, true); expr != nil {
			copy := proto.Clone(newCheck).(*planpb.CheckDef)
			copy.Check = expr
			replay.checks[strings.ToLower(copy.Name)] = copy
		}
	}
	return context.WithValue(ctx, persistedDDLReplayKey{}, replay)
}

// WithAlterTableDDLReplay preserves COPY expressions and admits exactly the
// validated replacement width. Ordinary LIKE expression replay has no allowance.
func WithAlterTableDDLReplay(ctx context.Context, database string, original, target *planpb.TableDef) (context.Context, error) {
	if err := validateAlterColumnCount(ctx, original, target); err != nil {
		return nil, err
	}
	ctx = withReplacementDDLReplay(ctx, original, target)
	ddlReplayForTable(ctx, target.Name).copyAlter = true
	if count := userColumnCount(target.Cols, util.TableIsClusterTable(target.TableType)); count > TableColumnCountLimit {
		ctx = defines.WithAlterCopyColumnLimit(ctx, database, target.Name, count)
	}
	return ctx, nil
}

// WithTruncateDDLReplay preserves the definition of the existing table that
// TRUNCATE reconstructs.
func WithTruncateDDLReplay(ctx context.Context, tableName string, table *planpb.TableDef) context.Context {
	if table == nil || table.Name == tableName {
		return withReplacementDDLReplay(ctx, table, table)
	}
	// SHOW CREATE emits a temporary table's logical alias, not its
	// catalog relation name. Scope replay to the executed CREATE spelling.
	target := *table
	target.Name = tableName
	return withReplacementDDLReplay(ctx, table, &target)
}

func withReplacementDDLReplay(ctx context.Context, original, target *planpb.TableDef) context.Context {
	ctx = WithPersistedDDLReplay(ctx, original, target)
	if original != nil && target != nil {
		replay := ddlReplayForTable(ctx, target.Name)
		replay.allowedAutoIncrementTails = autoIncrementTailColumns(target)
		replay.retainForeignKeyLayout = true
	}
	return ctx
}

func ddlReplayForTable(ctx context.Context, tableName string) *persistedDDLReplay {
	if ctx == nil {
		return nil
	}
	replay, _ := ctx.Value(persistedDDLReplayKey{}).(*persistedDDLReplay)
	if replay == nil || replay.tableName != strings.ToLower(tableName) {
		return nil
	}
	return replay
}

// exactLegacyPowerInput reports whether the complete source type domain can
// be represented in the released POW overload's DOUBLE argument.
func exactLegacyPowerInput(typ types.T) bool {
	if typ == types.T_float32 {
		return true
	}
	// The largest value of any 32-bit-or-smaller integer storage type
	// fits in DOUBLE's 53-bit significand.
	numeric, ok := typ.TryToType()
	return ok && numeric.IsIntOrUint() && numeric.Size <= 4
}

// retainedCheckReplayError prevents COPY from falling back to the current
// binder when it cannot retain a released expression's function contract.
func retainedCheckReplayError(ctx context.Context, check *planpb.CheckDef) error {
	if containsLegacyCRC32(check.GetCheck()) {
		return moerr.NewNotSupported(ctx, "changing a legacy CRC32 JSON check constraint requires an explicit table rebuild")
	}
	if tableDumpHasPower(check.GetCheck(), true) {
		return moerr.NewNotSupported(ctx, "changing a check constraint with legacy POW requires explicitly redefining the constraint")
	}
	if containsLegacyBinary(check.GetCheck()) {
		return moerr.NewNotSupported(ctx, "changing a check constraint with legacy BINARY requires explicitly redefining the constraint")
	}
	if requiresPeriodReplay(check.GetCheck()) {
		return moerr.NewNotSupported(ctx, "changing a check constraint with a stored PERIOD overload requires explicitly redefining the constraint")
	}
	return nil
}

func retainedGeneratedPower(col *planpb.ColDef) bool {
	return tableDumpHasPower(col.GetGeneratedCol().GetExpr(), true)
}

func retainedGeneratedPowerReplayError(ctx context.Context, name string) error {
	return moerr.NewNotSupportedf(ctx, "changing a generated column with legacy POW requires explicitly redefining column '%s'", name)
}

// replayPeriodColumnNotNullable uses the same declaration as the catalog's
// Attribute.PlanType. A modified ColDef may not yet carry its catalog proof.
func replayPeriodColumnNotNullable(col *planpb.ColDef) bool {
	return col.Default != nil && !col.Default.NullAbility
}

// exactPeriodInput compares the complete new input domain with the stored
// physical signature, independently of whether an implicit CAST was present.
func exactPeriodInput(input, target types.T) bool {
	// typeswitch:partial stored PERIOD replay recognizes only BIGINT, UNSIGNED BIGINT and DOUBLE targets.
	switch target {
	case types.T_int64:
		return input.IsSignedInt() || (input.IsUnsignedInt() && input != types.T_uint64)
	case types.T_uint64:
		return input.IsUnsignedInt()
	case types.T_float64:
		// typeswitch:partial the stored DOUBLE signature admits only FLOAT and DOUBLE input domains.
		return input == types.T_float32 || input == types.T_float64
	}
	return false
}

func exactPeriodReplayColumn(ref planpb.Type, old, next *planpb.ColDef, target types.T, sibling bool) bool {
	if old.ColId != next.ColId || ref.Id != old.Typ.Id || old.Typ.AutoIncr != next.Typ.AutoIncr {
		return false
	}
	from, to := types.T(ref.Id), types.T(next.Typ.Id)
	if sibling {
		// Rebind widening siblings bottom-up, stopping at the original
		// result domain. Never grant this exception inside a PERIOD call.
		return from != to && exactPeriodInput(from, to)
	}
	return exactPeriodInput(to, target)
}

// Explicit integer casts can use overload 1 without the syntax marker.
// Ordinary and main integer-argument conversions are inferred boundaries.
func periodReplayImplicitCast(fn *planpb.Function) bool {
	if fn == nil || fn.Func == nil || fn.SyntaxExplicitCast || len(fn.Args) != 2 {
		return false
	}
	fid, slot := function.DecodeOverloadID(fn.Func.Obj)
	return fid == function.CAST && (slot == 0 || slot == function.IntegerArgumentCastOverload) &&
		fn.Args[0] != nil && fn.Args[1].GetT() != nil
}

func periodReplayCall(fn *planpb.Function) bool {
	if fn == nil || fn.Func == nil {
		return false
	}
	_, slot := function.DecodeOverloadID(fn.Func.Obj)
	return slot != function.PeriodCurrentOverload && function.IsPeriodOverload(fn.Func.Obj)
}

// Only the current canonical INT64 overload binds from SQL on main. Retained
// expressions with another physical overload cannot fall back to that binder
// when a source type change prevents an exact replay.
func requiresPeriodReplay(expr *planpb.Expr) bool {
	found := false
	_ = planpb.VisitExprTree(expr, func(node *planpb.Expr) error {
		found = found || periodReplayCall(node.GetF())
		return nil
	})
	return found
}

func retainedGeneratedPeriod(col *planpb.ColDef) bool {
	return requiresPeriodReplay(col.GetGeneratedCol().GetExpr())
}

func retainedGeneratedPeriodReplayError(ctx context.Context, name string) error {
	return moerr.NewNotSupportedf(ctx, "changing a generated column with a stored PERIOD overload requires explicitly redefining column '%s'", name)
}

func retainedDefaultPeriodReplayError(ctx context.Context, name string) error {
	return moerr.NewNotSupportedf(ctx, "changing a default expression with a stored PERIOD overload requires explicitly redefining column '%s'", name)
}

func legacyBinaryOverload(fn *planpb.Function) bool {
	if fn == nil || fn.Func == nil {
		return false
	}
	fid, overload := function.DecodeOverloadID(fn.Func.Obj)
	return fid == function.BINARY && overload == 0
}

// legacyBinaryVarcharWidening is the only source change that needs no new
// BINARY overload: the same VARCHAR value domain merely has more room. Every
// other property that can alter expression binding remains fixed.
func legacyBinaryVarcharWidening(oldType, newType planpb.Type) bool {
	return oldType.Id == int32(types.T_varchar) && newType.Id == oldType.Id &&
		oldType.Width >= 0 && newType.Width > oldType.Width &&
		oldType.Scale == newType.Scale && oldType.AutoIncr == newType.AutoIncr &&
		oldType.Enumvalues == newType.Enumvalues && oldType.Charset == newType.Charset &&
		oldType.SameCollation(newType) && oldType.PadSpace == newType.PadSpace
}

// legacyBinaryVarcharWideningAfterDumpRestore admits declaration / argument
// divergence produced when LOAD normalizes legacy text to utf8mb4_bin or when
// released INPLACE widening leaves a previously narrower BINARY argument. The
// original declaration still has to match every requested non-width attribute,
// and the argument must have the same type ID and non-width metadata without
// being wider than that declaration: target metadata alone proves nothing.
func legacyBinaryVarcharWideningAfterDumpRestore(argType, originalType, newType planpb.Type) bool {
	if !legacyBinaryVarcharWidening(originalType, newType) ||
		argType.Id != originalType.Id || argType.Width < 0 || argType.Width > originalType.Width ||
		argType.Scale != originalType.Scale || argType.AutoIncr != originalType.AutoIncr ||
		argType.Enumvalues != originalType.Enumvalues || argType.PadSpace != originalType.PadSpace {
		return false
	}
	if argType.SameCollation(originalType) {
		return true
	}
	if argType.Charset != uint32(types.CharsetLegacy) || originalType.Charset != uint32(types.CharsetUTF8MB4Bin) {
		return false
	}
	restoredArgument := argType
	restoredArgument.Charset = originalType.Charset
	return restoredArgument.SameCollation(originalType)
}

func retainedDefaultBinary(col *planpb.ColDef) bool {
	if col == nil {
		return false
	}
	return containsLegacyBinary(col.GetDefault().GetExpr())
}

func retainedDefaultBinaryReplayError(ctx context.Context, name string) error {
	return moerr.NewNotSupportedf(ctx, "changing a default expression with legacy BINARY requires explicitly redefining column '%s'", name)
}

func retainedGeneratedBinary(col *planpb.ColDef) bool {
	if col == nil {
		return false
	}
	return containsLegacyBinary(col.GetGeneratedCol().GetExpr())
}

func containsLegacyBinary(expr *planpb.Expr) bool {
	if expr == nil {
		return false
	}
	if fn := expr.GetF(); fn != nil {
		if legacyBinaryOverload(fn) {
			return true
		}
		for _, arg := range fn.Args {
			if containsLegacyBinary(arg) {
				return true
			}
		}
	}
	if list := expr.GetList(); list != nil {
		for _, item := range list.List {
			if containsLegacyBinary(item) {
				return true
			}
		}
	}
	return false
}

func retainedGeneratedBinaryReplayError(ctx context.Context, name string) error {
	return moerr.NewNotSupportedf(ctx, "changing a generated column with legacy BINARY requires explicitly redefining column '%s'", name)
}
