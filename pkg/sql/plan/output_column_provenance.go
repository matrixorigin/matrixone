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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	planfunction "github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

type ProvenanceState uint8

const (
	ProvenanceUnknown ProvenanceState = iota
	ProvenanceNone
	ProvenanceSingleSource
	// ProvenancePureNull marks a bare, untyped NULL and transparent projections
	// of it. Unlike a source column, it contributes no type or collation contract
	// when a set operation resolves a common output type.
	ProvenancePureNull
)

// CTASDefaultPolicy is deliberately separate from source-column identity.
// View schema generation consumes the source snapshot directly, while CTAS
// uses this policy to decide whether the target may copy that source default.
type CTASDefaultPolicy uint8

const (
	CTASDefaultNone CTASDefaultPolicy = iota
	CTASDefaultInheritSource
	CTASDefaultInheritViewSource
	CTASDefaultUseTypeDefault
)

// SourceColumnMetadata is an immutable planner-local snapshot. It deliberately
// contains only metadata consumed by output-schema builders, so transparent
// query boundaries can share it without retaining or repeatedly copying a
// complete catalog ColDef.
type SourceColumnMetadata struct {
	Name              string
	Typ               plan.Type
	Default           *plan.Default
	NullAbility       bool
	SourceNotNullable bool
	IsGenerated       bool
	OwnerDb           string
}

type SourceColumn struct {
	RelPos   int32
	ColPos   int32
	TableID  uint64
	Metadata SourceColumnMetadata
}

// A materialized result has a field even when the projection has no
// catalog source. Keep its nullability across transparent outer projections.
// CTAS has a separate policy for copying a default into a new table.
type defaultFuncField uint8

const (
	defaultFuncNoField defaultFuncField = iota
	defaultFuncNullableField
	defaultFuncNotNullField
	defaultFuncMissingDefault
	defaultFuncStrictStringField
)

func materializedDefaultFuncField(expr *plan.Expr) defaultFuncField {
	if !expr.Typ.NotNullable {
		return defaultFuncNullableField
	}
	// In strict SQL mode string functions can produce NULL even with
	// non-NULL arguments. String literals and conditional expressions keep
	// their own nullability. Defer the mode lookup until DEFAULT is used.
	if fn := expr.GetF(); fn != nil && fn.Func != nil && types.T(expr.Typ.Id).IsMySQLString() {
		id, overload := planfunction.DecodeOverloadID(fn.Func.Obj)
		switch id {
		case planfunction.CAST:
			// Character and binary CAST use the explicit overload. Implicit
			// coercions must retain the source expression's nullability.
			if overload == 1 || fn.GetSyntaxExplicitCast() {
				return defaultFuncStrictStringField
			}
		case planfunction.CONCAT, planfunction.CONCAT_WS, planfunction.LOWER, planfunction.UPPER,
			planfunction.LEFT, planfunction.RIGHT, planfunction.SUBSTRING, planfunction.SUBSTR,
			planfunction.TRIM, planfunction.LTRIM, planfunction.RTRIM, planfunction.LPAD, planfunction.RPAD,
			planfunction.REPLACE, planfunction.REPEAT, planfunction.REVERSE, planfunction.SPACE:
			return defaultFuncStrictStringField
		}
	}
	return defaultFuncNotNullField
}

type OutputColumnProvenance struct {
	// Result-only ENUM/SET identity for a typed value without a schema source.
	// This never restores schema/default source identity for an aggregate.
	EnumSetResultType *plan.Type
	// Publication provenance is independent of catalog identity and defaults.
	QueryPublication   *plan.QueryPublicationResultColumn
	IntegerPrecisionID uint32
	// Planner-local display length of a DECIMAL DIV expression, captured before
	// optimization and carried only across transparent query boundaries.
	DecimalDivDisplayLength int32
	State                   ProvenanceState
	Source                  *SourceColumn
	CTASDefaultPolicy       CTASDefaultPolicy
	DefaultFuncField        defaultFuncField
}

func snapshotSourceColumnMetadata(col *plan.ColDef) SourceColumnMetadata {
	typ := col.Typ
	metadata := SourceColumnMetadata{
		Name:              col.GetOriginCaseName(),
		NullAbility:       col.Default == nil || col.Default.NullAbility,
		SourceNotNullable: typ.NotNullable || (col.Default != nil && !col.Default.NullAbility),
		IsGenerated:       col.GeneratedCol != nil,
		Typ:               *DeepCopyType(&typ),
	}
	if col.Default == nil {
		metadata.NullAbility = !typ.NotNullable
	}
	if col.Default != nil && (col.Default.Expr != nil || col.Default.OriginString != "") {
		metadata.Default = DeepCopyDefault(col.Default)
	}
	return metadata
}

func hasExplicitSourceDefault(metadata SourceColumnMetadata) bool {
	return metadata.Default != nil
}

// isGeneratedExpressionDefault follows buildDefaultExpr's persisted contract:
// a DEFAULT whose source AST is a tree.ParenExpr keeps the outer parentheses
// in OriginString. Expr alone is insufficient because constant folding may turn
// a generated expression into a literal while its CTAS semantics stay distinct
// from an ordinary literal default.
func isGeneratedExpressionDefault(def *plan.Default) bool {
	if def == nil {
		return false
	}
	origin := strings.TrimSpace(def.OriginString)
	return len(origin) >= 2 && origin[0] == '(' && origin[len(origin)-1] == ')'
}

func ctasViewDefaultPolicy(metadata SourceColumnMetadata) CTASDefaultPolicy {
	if !hasExplicitSourceDefault(metadata) {
		return CTASDefaultNone
	}
	if isGeneratedExpressionDefault(metadata.Default) {
		return CTASDefaultInheritViewSource
	}
	if !metadata.Typ.NotNullable {
		return CTASDefaultNone
	}
	if _, ok := ctasViewTypeDefaultOrigin(metadata.Typ); ok {
		return CTASDefaultUseTypeDefault
	}
	return CTASDefaultNone
}

func (bc *BindContext) markViewCTASDefaultBoundary() {
	for i := 0; i < min(len(bc.headings), len(bc.projects)); i++ {
		provenance := bc.outputColumnProvenanceForProject(int32(i))
		if provenance.State == ProvenanceSingleSource && provenance.Source != nil {
			// The authoritative View schema has already applied outer-join
			// null-extension. Preserve source identity/default policy, but take
			// nullability from that boundary instead of the pre-join base column.
			source := *provenance.Source
			source.Metadata.NullAbility = !bc.projects[i].Typ.NotNullable
			provenance.Source = &source
			provenance.CTASDefaultPolicy = ctasViewDefaultPolicy(provenance.Source.Metadata)
		}
		// The executable view boundary has already restored its schema domain.
		provenance.DecimalDivDisplayLength = 0
		bc.setOutputColumnProvenance(int32(i), provenance)
	}
}

func (bc *BindContext) setOutputColumnProvenance(index int32, provenance OutputColumnProvenance) {
	if bc.outputColumnProvenance == nil {
		bc.outputColumnProvenance = make(map[int32]OutputColumnProvenance)
	}
	bc.outputColumnProvenance[index] = provenance
}

// transparentOutputSourceExpr unwraps planner display adapters that preserve
// the identity of one source column. All other functions are semantic
// expressions and therefore clear lineage.
func transparentOutputSourceExpr(expr *plan.Expr) (*plan.Expr, bool) {
	if expr == nil {
		return nil, false
	}
	fn := expr.GetF()
	if !validMySQLSpecialDisplayCall(fn) || fn.Args[1].GetCol() == nil {
		return nil, false
	}

	sourceExpr := fn.Args[1]
	switch fn.Func.ObjName {
	case moEnumCastIndexToValueFun:
		return sourceExpr, isEnumPlanType(&sourceExpr.Typ)
	case moSetCastIndexToValueFun:
		return sourceExpr, isSetPlanType(&sourceExpr.Typ)
	default:
		return nil, false
	}
}

func (bc *BindContext) outputColumnProvenanceForExpr(expr *plan.Expr) (result OutputColumnProvenance) {
	defer func() {
		if bc.integerPrecision != nil && expr != nil {
			if id := bc.integerPrecision.ids[expr]; id != 0 {
				result.IntegerPrecisionID = id
			}
		}
	}()
	if expr == nil {
		return OutputColumnProvenance{State: ProvenanceNone}
	}
	if literal := expr.GetLit(); literal != nil && literal.Src != nil {
		if provenance := bc.outputColumnProvenanceForExpr(literal.Src); provenance.DecimalDivDisplayLength > 0 {
			return provenance
		}
	}
	if isPureNullLiteralExpr(expr) {
		return OutputColumnProvenance{State: ProvenancePureNull}
	}
	if sourceExpr, ok := transparentOutputSourceExpr(expr); ok {
		return bc.outputColumnProvenanceForExpr(sourceExpr)
	}
	// DEFAULT(col) carries its declaration but has no row-level lineage.
	if fn := expr.GetF(); validMySQLSpecialDisplayCall(fn) && fn.Args[1].GetLit() != nil {
		return OutputColumnProvenance{State: ProvenanceNone, EnumSetResultType: &fn.Args[1].Typ}
	}

	if fn := expr.GetF(); fn != nil && fn.Func != nil {
		id, _ := planfunction.DecodeOverloadID(fn.Func.Obj)
		if id == planfunction.INTEGER_DIV && expr.Typ.Width > 0 && expr.Typ.Width <= 20 && expr.Typ.Scale == 0 {
			return OutputColumnProvenance{State: ProvenanceNone, DecimalDivDisplayLength: expr.Typ.Width}
		}
	}
	col := expr.GetCol()
	if col == nil {
		return OutputColumnProvenance{State: ProvenanceNone}
	}
	if col.RelPos == bc.projectTag && col.ColPos >= 0 && int(col.ColPos) < len(bc.projects) {
		if provenance, recorded := bc.outputColumnProvenance[col.ColPos]; recorded {
			return provenance
		}
		project := bc.projects[col.ColPos]
		if project == nil {
			return OutputColumnProvenance{State: ProvenanceNone}
		}
		if projectCol := project.GetCol(); projectCol != nil &&
			projectCol.RelPos == col.RelPos && projectCol.ColPos == col.ColPos {
			return OutputColumnProvenance{State: ProvenanceNone}
		}
		return bc.outputColumnProvenanceForExpr(project)
	}
	if bc.groupTag > 0 && col.RelPos == bc.groupTag && col.ColPos >= 0 && int(col.ColPos) < len(bc.groups) {
		groupExpr := bc.groups[col.ColPos]
		if groupExpr == nil {
			return OutputColumnProvenance{State: ProvenanceNone}
		}
		if groupCol := groupExpr.GetCol(); groupCol != nil &&
			groupCol.RelPos == col.RelPos && groupCol.ColPos == col.ColPos {
			return OutputColumnProvenance{State: ProvenanceNone}
		}
		return bc.outputColumnProvenanceForExpr(groupExpr)
	}
	if bc.aggregateTag > 0 && col.RelPos == bc.aggregateTag &&
		col.ColPos >= 0 && int(col.ColPos) < len(bc.aggregates) {
		aggregate := bc.aggregates[col.ColPos]
		if aggregate != nil {
			fn := aggregate.GetF()
			if fn != nil && fn.Func != nil {
				overloadID := fn.Func.Obj & int64(planfunction.DistinctMask)
				result.State = ProvenanceNone
				if planfunction.HasExecutableCTASTypeDefault(overloadID) {
					result.CTASDefaultPolicy = CTASDefaultUseTypeDefault
				}
				// Aggregate inputs can be NOT NULL even when the aggregate
				// itself yields NULL on an empty input.
				if !planfunction.ProducesNoNull(overloadID) {
					result.DefaultFuncField = defaultFuncNullableField
				}
				// MIN/MAX of a direct field preserve its no-default flag,
				// but never copy a declared default into the result.
				id, _ := planfunction.DecodeOverloadID(overloadID)
				if (id == planfunction.MIN || id == planfunction.MAX) && len(fn.Args) == 1 && fn.Args[0].GetCol() != nil {
					if src := bc.outputColumnProvenanceForExpr(fn.Args[0]).Source; src != nil {
						meta := src.Metadata
						if meta.SourceNotNullable && !meta.Typ.AutoIncr && !meta.IsGenerated && meta.Default == nil {
							result.DefaultFuncField = defaultFuncMissingDefault
						}
					}
				}
				return result
			}
		}
		return OutputColumnProvenance{State: ProvenanceNone}
	}
	binding := bc.bindingByTag[col.RelPos]
	if binding == nil || col.ColPos < 0 || int(col.ColPos) >= len(binding.outputColumnProvenance) {
		return OutputColumnProvenance{State: ProvenanceNone}
	}
	provenance := binding.outputColumnProvenance[col.ColPos]
	if source := provenance.QueryPublication; source != nil && source.NotNullable && bc.nullExtendedTags[col.RelPos] {
		nullable := *source
		nullable.NotNullable = false
		provenance.QueryPublication = &nullable
	}
	return provenance
}

func (bc *BindContext) outputColumnProvenanceForProject(colPos int32) OutputColumnProvenance {
	if provenance, recorded := bc.outputColumnProvenance[colPos]; recorded {
		return provenance
	}
	if colPos < 0 || int(colPos) >= len(bc.projects) {
		return OutputColumnProvenance{State: ProvenanceNone}
	}
	return bc.outputColumnProvenanceForExpr(bc.projects[colPos])
}

func (bc *BindContext) outputColumnProvenanceForBoundary() []OutputColumnProvenance {
	provenance := make([]OutputColumnProvenance, min(len(bc.headings), len(bc.projects)))
	for i := range provenance {
		provenance[i] = bc.outputColumnProvenanceForProject(int32(i))
	}
	return provenance
}

// Duplicate elimination and aggregation can preserve a declared domain
// without preserving the protocol identity of an individual source column.
func (bc *BindContext) clearQueryPublicationProvenance() {
	for i := range bc.headings {
		provenance := bc.outputColumnProvenanceForProject(int32(i))
		if provenance.QueryPublication != nil {
			provenance.QueryPublication = nil
			bc.setOutputColumnProvenance(int32(i), provenance)
		}
	}
}

func (bc *BindContext) clearOutputColumnProvenance() {
	if len(bc.projects) == 0 || len(bc.headings) == 0 {
		bc.outputColumnProvenance = nil
		return
	}
	bc.outputColumnProvenance = make(map[int32]OutputColumnProvenance, min(len(bc.headings), len(bc.projects)))
	for i := 0; i < min(len(bc.headings), len(bc.projects)); i++ {
		bc.outputColumnProvenance[int32(i)] = OutputColumnProvenance{State: ProvenanceNone}
	}
}
