// Copyright 2024 Matrix Origin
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
	"sort"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	planplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/plan"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

func indexDependsOnColumn(indexDef *planpb.IndexDef, colName string) (bool, error) {
	if indexDef == nil {
		return false, nil
	}
	for _, part := range indexDef.Parts {
		if catalog.ResolveAlias(part) == colName {
			return true, nil
		}
	}

	return includedColumnAffected(indexDef, colName)
}

func includedColumnAffected(indexDef *planpb.IndexDef, colName string) (bool, error) {
	if indexDef == nil {
		return false, nil
	}
	includedColumns, err := indexDefIncludedColumns(indexDef)
	if err != nil {
		return false, err
	}
	for _, includeCol := range includedColumns {
		if catalog.ResolveAlias(includeCol) == colName {
			return true, nil
		}
	}
	return false, nil
}

func renameIncludedColumnsForAlgo(tableDef *planpb.TableDef, algo, oldColName, newColName string) ([]string, error) {
	if tableDef == nil || oldColName == newColName {
		return nil, nil
	}

	type includeUpdate struct {
		algoParams string
	}
	updatedByIndexName := make(map[string]includeUpdate)
	for _, indexDef := range tableDef.Indexes {
		if indexDef == nil || !strings.EqualFold(indexDef.IndexAlgo, algo) {
			continue
		}
		includedColumns, err := indexDefIncludedColumns(indexDef)
		if err != nil {
			return nil, err
		}
		newIncludedColumns, changed := rewriteIncludedColumnNames(includedColumns, oldColName, newColName)
		if !changed {
			continue
		}

		indexDef.IncludedColumns = newIncludedColumns
		params, err := catalog.IndexParamsStringToMap(indexDef.IndexAlgoParams)
		if err != nil {
			return nil, err
		}
		existingIncludeColumns := params[catalog.IncludedColumns]
		if existingIncludeColumns == "" {
			existingIncludeColumns = params["include_columns"]
		}
		delete(params, "include_columns")
		encodedIncludeColumns, err := marshalRenamedIncludeColumns(existingIncludeColumns, newIncludedColumns)
		if err != nil {
			return nil, err
		}
		params[catalog.IncludedColumns] = encodedIncludeColumns
		algoParams, err := catalog.IndexParamsMapToJsonString(params)
		if err != nil {
			return nil, err
		}
		indexDef.IndexAlgoParams = algoParams
		update := includeUpdate{algoParams: algoParams}
		updatedByIndexName[indexDef.IndexName] = update
	}

	if len(updatedByIndexName) == 0 {
		return nil, nil
	}

	indexNames := make([]string, 0, len(updatedByIndexName))
	for indexName := range updatedByIndexName {
		indexNames = append(indexNames, indexName)
	}
	sort.Strings(indexNames)

	sqls := make([]string, 0, len(indexNames))
	for _, indexName := range indexNames {
		update := updatedByIndexName[indexName]
		sqls = append(sqls, fmt.Sprintf(
			"update `mo_catalog`.`mo_indexes` set algo_params = '%s' where table_id = %d and name = '%s' ; ",
			sqlquote.EscapeString(update.algoParams), tableDef.TblId, sqlquote.EscapeString(indexName)))
	}
	return sqls, nil
}

func marshalRenamedIncludeColumns(existing string, cols []string) (string, error) {
	// Preserve legacy CAGRA/IVF-PQ metadata for mixed-version readers. New
	// IVF-FLAT INCLUDE rows are created with JSON arrays, so their ALTER path
	// remains lossless without changing an already-released durable format.
	var existingJSONColumns []string
	trimmed := strings.TrimSpace(existing)
	if strings.HasPrefix(trimmed, "[") && json.Unmarshal([]byte(trimmed), &existingJSONColumns) == nil {
		return catalog.MarshalIncludeColumnsValue(cols)
	}
	return strings.Join(cols, ","), nil
}

func rewriteIncludedColumnNames(includedColumns []string, oldColName, newColName string) ([]string, bool) {
	if oldColName == newColName || len(includedColumns) == 0 {
		return includedColumns, false
	}

	newIncludedColumns := append([]string(nil), includedColumns...)
	changed := false
	for i, includeCol := range newIncludedColumns {
		if catalog.ResolveAlias(includeCol) == oldColName {
			newIncludedColumns[i] = newColName
			changed = true
		}
	}
	return newIncludedColumns, changed
}

func renameColumnRequiresPluginIndexRebuild(tableDef *planpb.TableDef, oldColName string) (bool, error) {
	if tableDef == nil {
		return false, nil
	}
	for _, indexDef := range tableDef.Indexes {
		if indexDef == nil {
			continue
		}
		p, ok := indexplugin.Get(indexDef.IndexAlgo)
		if !ok {
			continue
		}
		rebuildHook, ok := p.Plan().(planplugin.RenameColumnRebuildHook)
		if !ok {
			continue
		}
		requiresRebuild, err := rebuildHook.RenameColumnRequiresIndexRebuild(tableDef, indexDef, oldColName)
		if err != nil {
			return false, err
		}
		if requiresRebuild {
			return true, nil
		}
	}
	return false, nil
}

func collectAffectedIndexNamesForAlter(indexDefs []*planpb.IndexDef, affectedCols []string) ([]string, error) {
	if len(indexDefs) == 0 || len(affectedCols) == 0 {
		return nil, nil
	}

	affectedIndexNames := make(map[string]struct{}, len(indexDefs))
	for _, colName := range affectedCols {
		for _, idxDef := range indexDefs {
			depends, err := indexDependsOnColumn(idxDef, colName)
			if err != nil {
				return nil, err
			}
			if depends {
				affectedIndexNames[idxDef.IndexName] = struct{}{}
			}
		}
	}

	if len(affectedIndexNames) == 0 {
		return nil, nil
	}

	names := make([]string, 0, len(affectedIndexNames))
	for name := range affectedIndexNames {
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

func handleAlterRenameColumnWithPluginHooks(tableDef *planpb.TableDef, oldColName, newColName string) ([]string, error) {
	if tableDef == nil || oldColName == newColName {
		return nil, nil
	}

	seenAlgo := make(map[string]struct{})
	var sqls []string
	for _, indexDef := range tableDef.Indexes {
		if indexDef == nil {
			continue
		}
		algo := catalog.ToLower(indexDef.IndexAlgo)
		if _, seen := seenAlgo[algo]; seen {
			continue
		}
		seenAlgo[algo] = struct{}{}

		p, ok := indexplugin.Get(algo)
		if !ok {
			continue
		}
		alterHooks, ok := p.Plan().(planplugin.AlterColumnHooks)
		if !ok {
			continue
		}

		hookSQLs, err := alterHooks.HandleAlterRenameColumn(tableDef, oldColName, newColName)
		if err != nil {
			return nil, err
		}
		sqls = append(sqls, hookSQLs...)
	}
	return sqls, nil
}
