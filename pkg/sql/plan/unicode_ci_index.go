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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
)

// A released index may contain raw text despite a COLLATE declaration.
// Only opt new single-column keys into the weight representation. Never
// reinterpret the stored bytes of an unmarked index on upgrade.
const unicodeCIIndexVersion = "utf8mb4_unicode_ci_v1"

type uniqueIndexEncoding struct {
	columnCollations   map[string]string
	legacyBinaryPrefix map[string]bool
	rawUnique          map[string]bool
}

// Decide the marker and physical key type together, after prefix and order
// options have been recorded. All three ways to create a UNIQUE use this path.
func (enc uniqueIndexEncoding) markUnicodeCIIndex(idx *IndexDef, key *ColDef) error {
	if !idx.Unique || len(idx.Parts) != 1 || idx.IndexAlgoParams != "" ||
		types.T(key.Typ.Id) != types.T_varchar || enc.columnCollations[idx.Parts[0]] != "utf8mb4_unicode_ci" ||
		enc.rawUnique[sqlcompat.ToLower(idx.IndexName)] {
		return nil
	}
	params, err := catalog.IndexParamsMapToJsonString(map[string]string{"key_encoding": unicodeCIIndexVersion})
	if err != nil {
		return err
	}
	idx.IndexAlgoParams = params
	key.Typ = Type{Id: int32(types.T_varbinary), Width: types.MaxVarcharLen}
	return nil
}

// AlterCopyRawUniqueIndexes preserves the physical representation of surviving
// raw VARCHAR keys. RENAME changes the logical name and DROP/ADD can reuse
// it. Match the hidden table and column identity, then record the target name.
func AlterCopyRawUniqueIndexes(ctx context.Context, source, target *TableDef) map[string]bool {
	var raw map[string]bool
	var collations map[string]string
	for _, old := range source.GetIndexes() {
		if !old.Unique || len(old.Parts) != 1 || old.IndexAlgoParams != "" || old.IndexTableName == "" {
			continue
		}
		if collations == nil {
			collations, _ = declaredColumnCollations(ctx, source)
			if len(collations) == 0 {
				return nil
			}
		}
		if collations[old.Parts[0]] != "utf8mb4_unicode_ci" {
			continue
		}
		for _, idx := range target.GetIndexes() {
			if idx.IndexTableName != old.IndexTableName ||
				!idx.Unique || len(idx.Parts) != 1 || idx.IndexAlgoParams != "" {
				continue
			}
			src, dst := FindColumn(source.Cols, old.Parts[0]), FindColumn(target.Cols, idx.Parts[0])
			if src == nil || dst == nil || src.ColId != dst.ColId || src.Seqnum != dst.Seqnum ||
				types.T(src.Typ.Id) != types.T_varchar || src.Typ.Id != dst.Typ.Id {
				continue
			}
			if raw == nil {
				raw = make(map[string]bool)
			}
			raw[sqlcompat.ToLower(idx.IndexName)] = true
			break
		}
	}
	return raw
}

// IsUnicodeCIIndex reports whether backfill and DML must use Unicode weights.
func IsUnicodeCIIndex(idx *IndexDef) bool {
	if idx == nil || !idx.Unique || len(idx.Parts) != 1 || !strings.Contains(idx.IndexAlgoParams, unicodeCIIndexVersion) {
		return false
	}
	params, err := catalog.IndexParamsStringToMap(idx.IndexAlgoParams)
	return err == nil && params["key_encoding"] == unicodeCIIndexVersion
}

// Positive values select a legacy prefix transform (substring).
// unicodeCIWeightPart (-1) denotes a full-column Unicode CI weight key.
// Values <= binaryPrefixBytesV1Base (-2) encode a bytes_v1 prefix transform
// with length = -transform - 1. Negative encodings are local to the planner
// binder and are never persisted.
const (
	unicodeCIWeightPart     = -1
	binaryPrefixBytesV1Base = -2
)

func encodeBinaryPrefixBytesV1Transform(length int) int {
	return -length - 1
}

func decodeIndexPrefixTransform(transform int) (length int, binaryBytesV1 bool) {
	if transform > 0 {
		return transform, false
	}
	if transform <= binaryPrefixBytesV1Base {
		return -transform - 1, true
	}
	return 0, false
}

func indexPartTransforms(idx *IndexDef) (map[string]int, error) {
	if IsUnicodeCIIndex(idx) {
		return map[string]int{idx.Parts[0]: unicodeCIWeightPart}, nil
	}
	prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(idx.IndexAlgoParams)
	if err != nil {
		return nil, err
	}
	if len(prefixLengths) == 0 {
		return prefixLengths, nil
	}
	bytesV1, err := catalog.HasBinaryPrefixBytesV1Encoding(idx.IndexAlgoParams)
	if err != nil {
		return nil, err
	}
	if !bytesV1 {
		return prefixLengths, nil
	}
	encoded := make(map[string]int, len(prefixLengths))
	for part, length := range prefixLengths {
		encoded[part] = encodeBinaryPrefixBytesV1Transform(length)
	}
	return encoded, nil
}

func unicodeWeight(ctx context.Context, arg *Expr) (*Expr, error) {
	return BindFuncExprImplByPlanExpr(ctx, "_unicode_ci_key", []*Expr{arg})
}

func (b *baseBinder) unicodeCIColumn(arg *Expr) bool {
	col := arg.GetCol()
	if col == nil || b.ctx == nil || b.builder == nil || b.builder.qry == nil {
		return false
	}
	binding := b.ctx.bindingByTag[col.RelPos]
	if binding == nil || binding.nodeId < 0 || int(binding.nodeId) >= len(b.builder.qry.Nodes) {
		return false
	}
	table := b.builder.qry.Nodes[binding.nodeId].TableDef
	if table == nil || col.ColPos < 0 || int(col.ColPos) >= len(table.Cols) {
		return false
	}
	return hasUnicodeCIIndex(table, table.Cols[col.ColPos].Name)
}

func hasUnicodeCIIndex(table *TableDef, column string) bool {
	for _, idx := range table.Indexes {
		if len(idx.GetParts()) == 1 && idx.Parts[0] == column && IsUnicodeCIIndex(idx) {
			return true
		}
	}
	return false
}

// forcedRawUCAEquality identifies an equality that can be evaluated on the
// full, decoded leading column of a raw non-unique index. Its serial prefix
// stores the original text, so probing either a literal or a weight would
// miss SQL-equal values (including embedded U+0000).
func forcedRawUCAEquality(idx *IndexDef, node *Node) *Expr {
	if !usableRegularHintIndex(idx) || idx.Unique || len(idx.Parts) < 2 || !regularIndexHasFullValueParts(idx) {
		return nil
	}
	for _, filter := range node.FilterList {
		fn := filter.GetF()
		if !hasNonNilFunctionArgs(fn, 2) || fn.Func.ObjName != "=" || scalarResultMayChangeWhenRepeated(filter) {
			continue
		}
		for i, arg := range fn.Args {
			key := arg.GetF()
			if !hasNonNilFunctionArgs(key, 1) || (key.Func.ObjName != "_unicode_ci_key" && key.Func.ObjName != "_uca0900_ai_ci_key") || !isRuntimeConstExpr(fn.Args[1-i]) {
				continue
			}
			col := key.Args[0].GetCol()
			if col != nil && col.RelPos == node.BindingTags[0] && indexLeadingColumnsMatch(idx, node.TableDef, []int32{col.ColPos}) {
				return filter
			}
		}
	}
	return nil
}
