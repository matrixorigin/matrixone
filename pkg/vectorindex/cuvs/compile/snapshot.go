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

// Package compile builds source snapshots for the cuVS index plugins.
package compile

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	compileplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/compile"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/cuvs"
)

const GPUMultiSimulationVar = "gpu_multi_simulation"

// SourceSnapshotSQL builds the reset and native build statements from the same
// source schema for both foreground DDL and background snapshot recovery.
func SourceSnapshotSQL(ctx compileplugin.SourceSnapshotContext, algo tree.IndexType, threadsVar string,
	meta, storage *plan.IndexDef) ([]string, error) {
	name := algo.ToString()
	if meta.GetIndexTableName() == "" {
		return nil, moerr.NewInternalErrorNoCtxf("%s_meta index definition not found", name)
	}
	if storage.GetIndexTableName() == "" {
		return nil, moerr.NewInternalErrorNoCtxf("%s_index index definition not found", name)
	}
	if len(storage.Parts) != 1 || storage.Parts[0] == "" {
		return nil, moerr.NewInternalErrorNoCtxf("%s snapshot requires one vector column", name)
	}
	table := ctx.OriginalTableDef()
	pk := table.GetPkey().GetPkeyColName()
	if pk == "" {
		return nil, moerr.NewInternalErrorNoCtxf("%s snapshot source is missing its primary key", name)
	}
	if table.Name == "" {
		return nil, moerr.NewInternalErrorNoCtxf("%s snapshot requires a source table", name)
	}
	threads, err := resolveSnapshotInt(ctx, threadsVar)
	if err != nil {
		return nil, err
	}
	simulation, err := resolveSnapshotInt(ctx, GPUMultiSimulationVar)
	if err != nil {
		return nil, err
	}
	db := ctx.QryDatabase()
	part := storage.Parts[0]
	config, err := json.Marshal(vectorindex.IndexTableConfig{
		DbName:             db,
		SrcTable:           table.Name,
		MetadataTable:      meta.IndexTableName,
		IndexTable:         storage.IndexTableName,
		PKey:               "src." + pk,
		KeyPart:            part,
		ThreadsBuild:       threads,
		GpuMultiSimulation: simulation,
	})
	if err != nil {
		return nil, err
	}
	params := storage.IndexAlgoParams
	var columns strings.Builder
	columns.WriteString(sqlquote.QualifiedIdent("src", part))
	for column := range strings.SplitSeq(cuvs.IncludeColumnsParam(params), ",") {
		column = strings.TrimSpace(column)
		if column == "" {
			continue
		}
		columns.WriteString(", ")
		columns.WriteString(sqlquote.QualifiedIdent("src", column))
	}
	build := fmt.Sprintf("SELECT f.* from %s AS `src` CROSS APPLY %s_create(%s, %s, %s, %s) AS f;",
		sqlquote.QualifiedIdent(db, table.Name), name,
		sqlquote.String(params), sqlquote.String(string(config)),
		sqlquote.QualifiedIdent("src", pk), columns.String())
	return []string{
		"DELETE FROM " + sqlquote.QualifiedIdent(db, meta.IndexTableName) + " WHERE TRUE",
		"DELETE FROM " + sqlquote.QualifiedIdent(db, storage.IndexTableName) + " WHERE TRUE",
		build,
	}, nil
}

func resolveSnapshotInt(ctx compileplugin.SourceSnapshotContext, name string) (int64, error) {
	value, err := ctx.ResolveVariable(name, true, false)
	if err != nil {
		return 0, err
	}
	n, ok := value.(int64)
	if !ok {
		return 0, moerr.NewInternalErrorNoCtxf("invalid snapshot setting %s: expected int64, got %T", name, value)
	}
	return n, nil
}
