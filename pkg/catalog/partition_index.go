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

package catalog

import (
	"maps"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// Unicode weights are a storage choice of an individual UNIQUE index.
// The column COLLATE clause alone does not identify its stored key bytes.
const (
	IndexAlgoParamKeyEncoding   = "key_encoding"
	IndexKeyEncodingUnicodeCIV1 = "utf8mb4_unicode_ci_v1"
)

// FindPartitionIndex resolves a logical backing table to the corresponding
// child index definition. Index order is local to each relation and can differ
// on partitions created by older versions. A nil result denotes an unpublished
// or missing definition; callers decide whether the DDL is still in progress.
func FindPartitionIndex(parent, child *plan.TableDef, parentHiddenName string) (*plan.IndexDef, error) {
	var logical *plan.IndexDef
	for _, index := range parent.GetIndexes() {
		if index != nil && index.TableExist && index.IndexTableName == parentHiddenName {
			if logical != nil {
				return nil, moerr.NewInternalErrorNoCtxf("ambiguous logical backing table %q on %q", parentHiddenName, parent.GetName())
			}
			logical = index
		}
	}
	if logical == nil {
		return nil, nil
	}

	physical, err := MatchPartitionIndex(logical, child)
	if err != nil || physical == nil {
		return nil, err
	}
	compatible, err := partitionIndexDefinitionsCompatible(logical, physical)
	if err != nil {
		return nil, err
	}
	if !compatible || !partitionLocatorCompatible(parent, child) {
		return nil, moerr.NewInternalErrorNoCtxf("incompatible partition index %q (role %q) on %q", logical.IndexName, logical.IndexAlgoTableType, child.GetName())
	}
	return physical, nil
}

// MatchPartitionIndex matches names and backing-table roles during replay.
// A whole-table rebuild may change key encodings. Physical reads, writes and
// child-only replay use FindPartitionIndex to check the existing encoding too.
func MatchPartitionIndex(logical *plan.IndexDef, child *plan.TableDef) (*plan.IndexDef, error) {
	name := sqlcompat.ToLower(logical.IndexName)
	role := ToLower(logical.IndexAlgoTableType)
	var physical *plan.IndexDef
	for _, index := range child.GetIndexes() {
		if index == nil || sqlcompat.ToLower(index.IndexName) != name || ToLower(index.IndexAlgoTableType) != role {
			continue
		}
		// Legacy unnamed fulltext groups have no logical name. Their
		// declared parts and engine distinguish them within a role.
		if name == "" && (!slices.Equal(logical.Parts, index.Parts) || ToLower(logical.IndexAlgo) != ToLower(index.IndexAlgo)) {
			continue
		}
		if physical != nil {
			return nil, moerr.NewInternalErrorNoCtxf("ambiguous partition index %q (role %q) on %q", logical.IndexName, role, child.GetName())
		}
		physical = index
	}
	if physical == nil || !physical.TableExist || physical.IndexTableName == "" {
		return nil, nil
	}

	for _, index := range child.GetIndexes() {
		if index != nil && index != physical && index.TableExist && index.IndexTableName == physical.IndexTableName {
			return nil, moerr.NewInternalErrorNoCtxf("ambiguous backing table %q on partition %q", physical.IndexTableName, child.GetName())
		}
	}
	return physical, nil
}

func partitionIndexDefinitionsCompatible(logical, physical *plan.IndexDef) (bool, error) {
	if physical.Unique != logical.Unique || ToLower(physical.IndexAlgo) != ToLower(logical.IndexAlgo) || !slices.Equal(physical.Parts, logical.Parts) {
		return false, nil
	}
	logicalPrefixes, err := IndexPrefixLengthsFromParamsWithError(logical.IndexAlgoParams)
	if err != nil {
		return false, err
	}
	physicalPrefixes, err := IndexPrefixLengthsFromParamsWithError(physical.IndexAlgoParams)
	if err != nil {
		return false, err
	}
	if !maps.Equal(physicalPrefixes, logicalPrefixes) {
		return false, nil
	}
	logicalBytesV1, err := HasBinaryPrefixBytesV1Encoding(logical.IndexAlgoParams)
	if err != nil {
		return false, err
	}
	physicalBytesV1, err := HasBinaryPrefixBytesV1Encoding(physical.IndexAlgoParams)
	if err != nil {
		return false, err
	}
	if logicalBytesV1 != physicalBytesV1 {
		return false, nil
	}
	logicalParams, err := partitionIndexParams(logical.IndexAlgoParams)
	if err != nil {
		return false, err
	}
	physicalParams, err := partitionIndexParams(physical.IndexAlgoParams)
	if err != nil {
		return false, err
	}
	// An omitted sort direction means ascending. Compare the declared
	// directions without interpreting the implicit primary-key suffix.
	if logicalParams[IndexAlgoParamKeyEncoding] != physicalParams[IndexAlgoParamKeyEncoding] ||
		strings.TrimRight(logicalParams[IndexAlgoParamKeyPartOrder], "A") != strings.TrimRight(physicalParams[IndexAlgoParamKeyPartOrder], "A") {
		return false, nil
	}
	logicalInclude, err := partitionIndexIncludes(logical, logicalParams)
	if err != nil {
		return false, err
	}
	physicalInclude, err := partitionIndexIncludes(physical, physicalParams)
	if err != nil {
		return false, err
	}
	return slices.Equal(logicalInclude, physicalInclude), nil
}

func partitionIndexParams(raw string) (map[string]string, error) {
	if raw == "" {
		return nil, nil
	}
	return IndexParamsStringToMap(raw)
}

func partitionIndexIncludes(index *plan.IndexDef, params map[string]string) ([]string, error) {
	if len(index.IncludedColumns) != 0 {
		return index.IncludedColumns, nil
	}
	// Older catalogs stored INCLUDE only in the flat algo_params map and
	// allowed two spellings, with either JSON arrays or comma-separated text.
	var columns []string
	found := false
	for _, key := range []string{IncludedColumns, "include_columns"} {
		raw, ok := params[key]
		if !ok {
			continue
		}
		parsed, err := ParseIncludeColumnsValue(raw)
		if err != nil {
			return nil, err
		}
		if found && !slices.Equal(columns, parsed) {
			return nil, moerr.NewInternalErrorNoCtx("conflicting partition index INCLUDE metadata")
		}
		columns, found = parsed, true
	}
	return columns, nil
}

func partitionLocatorCompatible(parent, child *plan.TableDef) bool {
	parentKey, childKey := parent.GetPkey(), child.GetPkey()
	name := parentKey.GetPkeyColName()
	// A replay caller may pass only source index metadata. Compare locator
	// definitions whenever both sides supply the base table's primary key.
	if name == "" || childKey.GetPkeyColName() == "" {
		return true
	}
	if name != childKey.GetPkeyColName() ||
		(len(parentKey.Names) != 0 && len(childKey.Names) != 0 && !slices.Equal(parentKey.Names, childKey.Names)) {
		return false
	}
	var parentCol, childCol *plan.ColDef
	for _, col := range parent.Cols {
		if col != nil && col.Name == name {
			parentCol = col
			break
		}
	}
	for _, col := range child.Cols {
		if col != nil && col.Name == name {
			childCol = col
			break
		}
	}
	if parentCol == nil || childCol == nil {
		return true
	}
	return parentCol.Typ.Id == childCol.Typ.Id && parentCol.Typ.Width == childCol.Typ.Width && parentCol.Typ.Scale == childCol.Typ.Scale
}
