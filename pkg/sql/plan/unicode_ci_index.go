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
	"encoding/json"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
)

// A released index may contain raw text despite a COLLATE declaration.
// Only opt new single-column keys into the weight representation. Never
// reinterpret the stored bytes of an unmarked index on upgrade.
const (
	unicodeCIIndexVersion = "utf8mb4_unicode_ci_v1"
	generalCIIndexVersion = "utf8mb4_general_ci_v1"
	binPadIndexVersion    = "utf8mb4_bin_pad_v1"
)

type uniqueIndexEncoding struct {
	columnCollations   map[string]string
	legacyBinaryPrefix map[string]bool
	rawUnique          map[string]bool
}

// Only order metadata may coexist with a new full-column weight marker.
func fullTextKeyParams(raw string) bool {
	if raw == "" {
		return true
	}
	var params map[string]string
	if json.Unmarshal([]byte(raw), &params) != nil || len(params) != 1 {
		return false
	}
	order := params[catalog.IndexAlgoParamKeyPartOrder]
	return order == "D" || order == "A"
}

func textWeightVersionForType(typ Type, collation string) string {
	if types.T(typ.Id) != types.T_varchar {
		return ""
	}
	switch {
	case collation == "utf8mb4_unicode_ci":
		return unicodeCIIndexVersion
	case typ.EnumEncoding == types.EnumCollationGeneralCI:
		return generalCIIndexVersion
	case typ.Scale == types.UTF8MB4BinColumnScale:
		return binPadIndexVersion
	default:
		return ""
	}
}

// Mark a new full-column UNIQUE after resolving prefix and order options.
// Only the hidden key, never the source VARCHAR, needs a binary storage type.
func (enc uniqueIndexEncoding) markTextWeightIndex(idx *IndexDef, typ Type) (bool, error) {
	if !idx.Unique || len(idx.Parts) != 1 || !fullTextKeyParams(idx.IndexAlgoParams) ||
		enc.rawUnique[sqlcompat.ToLower(idx.IndexName)] {
		return false, nil
	}
	version := textWeightVersionForType(typ, enc.columnCollations[idx.Parts[0]])
	if version == "" {
		return false, nil
	}
	return true, setTextWeightVersion(idx, version)
}

func setTextWeightVersion(idx *IndexDef, version string) error {
	values := make(map[string]string)
	if idx.IndexAlgoParams != "" {
		if err := json.Unmarshal([]byte(idx.IndexAlgoParams), &values); err != nil {
			return err
		}
	}
	if version == "" {
		delete(values, "key_encoding")
		if len(values) == 0 {
			idx.IndexAlgoParams = ""
			return nil
		}
	} else {
		values["key_encoding"] = version
	}
	params, err := catalog.IndexParamsMapToJsonString(values)
	if err != nil {
		return err
	}
	idx.IndexAlgoParams = params
	return nil
}

// AlterCopyRawUniqueIndexes preserves the physical representation of surviving
// raw VARCHAR keys. RENAME changes the logical name and DROP/ADD can reuse
// it. Match the hidden table and column identity, then record the target name.
func AlterCopyRawUniqueIndexes(_ context.Context, source, target *TableDef) map[string]bool {
	var raw map[string]bool
	for _, old := range source.GetIndexes() {
		if !old.Unique || len(old.Parts) != 1 || !fullTextKeyParams(old.IndexAlgoParams) || old.IndexTableName == "" {
			continue
		}
		for _, idx := range target.GetIndexes() {
			if idx.IndexTableName != old.IndexTableName ||
				!idx.Unique || len(idx.Parts) != 1 || !fullTextKeyParams(idx.IndexAlgoParams) {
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

// Only a versioned marker selects a weight key. Never infer it from a
// column declaration when reading an existing index.
func textWeightTransform(idx *IndexDef) int {
	if idx == nil || !idx.Unique || len(idx.Parts) != 1 || !strings.Contains(idx.IndexAlgoParams, "key_encoding") {
		return 0
	}
	params, err := catalog.IndexParamsStringToMap(idx.IndexAlgoParams)
	if err != nil {
		return 0
	}
	return textWeightTransformForVersion(params["key_encoding"])
}

func textWeightTransformForVersion(version string) int {
	switch version {
	case unicodeCIIndexVersion:
		return unicodeCIWeightPart
	case generalCIIndexVersion:
		return generalCIWeightPart
	case binPadIndexVersion:
		return binPadWeightPart
	}
	return 0
}

// Use the same comparison for INPLACE eligibility and COPY reconstruction.
// An unmarked released key must remain raw even when the column is widened.
func changedTextWeightIndexes(table *TableDef, name string, typ Type, collation string) (string, []*IndexDef) {
	version := textWeightVersionForType(typ, collation)
	target := textWeightTransformForVersion(version)
	var changed []*IndexDef
	for _, idx := range table.Indexes {
		if len(idx.Parts) == 1 && idx.Parts[0] == name {
			if old := textWeightTransform(idx); old != 0 && old != target {
				changed = append(changed, idx)
			}
		}
	}
	return version, changed
}

func IsUnicodeCIIndex(idx *IndexDef) bool { return textWeightTransform(idx) == unicodeCIWeightPart }

// IndexWeightFunction gives backfill the same key expression as DML.
func IndexWeightFunction(idx *IndexDef) string { return weightFunction(textWeightTransform(idx)) }
func weightFunction(transform int) string {
	switch transform {
	case unicodeCIWeightPart:
		return "_unicode_ci_key"
	case generalCIWeightPart:
		return "_enum_general_ci_key"
	case binPadWeightPart:
		return "_collation_utf8_bin_key"
	}
	return ""
}

// Positive numbers are legacy prefixes. Negative entries are planner-local
// transforms. Reserve three for full weights and encode byte prefixes below.
const (
	unicodeCIWeightPart     = -1
	generalCIWeightPart     = -2
	binPadWeightPart        = -3
	binaryPrefixBytesV1Base = -4
)

func encodeBinaryPrefixBytesV1Transform(length int) int {
	return binaryPrefixBytesV1Base - length + 1
}

func decodeIndexPrefixTransform(transform int) (length int, binaryBytesV1 bool) {
	if transform > 0 {
		return transform, false
	}
	if transform <= binaryPrefixBytesV1Base {
		return binaryPrefixBytesV1Base - transform + 1, true
	}
	return 0, false
}

func indexPartTransforms(idx *IndexDef) (map[string]int, error) {
	if transform := textWeightTransform(idx); transform != 0 {
		return map[string]int{idx.Parts[0]: transform}, nil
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
