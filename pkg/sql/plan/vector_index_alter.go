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
	"encoding/json"
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	planplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/plan"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
)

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

	// The deferred catalog update runs after REINDEX and AUTO_UPDATE.
	// Keep only the INCLUDE change and the original backing tables here.
	// A logical name can be reassigned before the update runs.
	groups := make(map[string][]string)
	var includeOrder []string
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
		vars, err := catalog.IndexParamsSessionVars(indexDef.IndexAlgoParams)
		if err != nil {
			return nil, err
		}
		algoParams, err := catalog.IndexParamsMapToJsonStringWithSessionVars(params, vars)
		if err != nil {
			return nil, err
		}
		indexDef.IndexAlgoParams = algoParams
		if _, seen := groups[encodedIncludeColumns]; !seen {
			includeOrder = append(includeOrder, encodedIncludeColumns)
		}
		groups[encodedIncludeColumns] = append(groups[encodedIncludeColumns], sqlquote.String(indexDef.IndexTableName))
	}

	if len(includeOrder) == 0 {
		return nil, nil
	}
	sqls := make([]string, 0, len(includeOrder))
	for _, columns := range includeOrder {
		// Match the key migration above without replacing build options
		// or the typed session_vars of the current catalog row.
		sqls = append(sqls, fmt.Sprintf(
			"update `mo_catalog`.`mo_indexes` set algo_params = "+
				"json_set(json_remove(algo_params, '$.include_columns'), '$.included_columns', %s) "+
				"where table_id = %d and index_table_name in (%s) ; ",
			sqlquote.String(columns), tableDef.TblId, strings.Join(groups[columns], ", ")))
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
