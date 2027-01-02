// Copyright 2022 Matrix Origin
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

package table_function

import (
	"fmt"
	"slices"
	"strings"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// The engine returns the complete metadata projection in one batch.
type metadataScanState struct {
	simpleOneBatchState
}

func metadataScanPrepare(proc *process.Process, tableFunction *TableFunction) (tvfState, error) {
	var err error
	tableFunction.ctr.executorsForArgs, err = colexec.NewExpressionExecutorsFromPlanExpressions(proc, tableFunction.Args)
	tableFunction.ctr.argVecs = make([]*vector.Vector, len(tableFunction.Args))
	for i := range tableFunction.Attrs {
		tableFunction.Attrs[i] = strings.ToUpper(tableFunction.Attrs[i])
	}
	return &metadataScanState{}, err
}

func getIndexTableNameByIndexName(proc *process.Process, dbname, tablename, indexname string) (string, error) {
	var indexTableName string

	e := proc.Ctx.Value(defines.EngineKey{}).(engine.Engine)
	db, err := e.Database(proc.Ctx, dbname, proc.GetTxnOperator())
	if err != nil {
		return "", moerr.NewInternalError(proc.Ctx, "get database failed in metadata scan")
	}

	rel, err := db.Relation(proc.Ctx, tablename, nil)
	if err != nil {
		return "", err
	}
	tableid := rel.GetTableID(proc.Ctx)
	logutil.Info("relID", zap.Uint64("value", tableid))

	sql := fmt.Sprintf("SELECT distinct(index_table_name) FROM mo_catalog.mo_indexes WHERE table_id = '%d' AND name = '%s'", tableid, indexname)
	result, err := sqlexec.RunSql(sqlexec.NewSqlProcess(proc), sql)
	if err != nil {
		return "", err
	}
	defer result.Close()
	for _, batch := range result.Batches {
		if len(batch.Vecs) == 0 {
			continue
		}
		vec := batch.Vecs[0]
		for row := 0; row < vec.Length(); row++ {
			if !vec.IsNull(uint64(row)) {
				indexTableName = vec.GetStringAt(row)
				logutil.Info("Index table name", zap.String("value", indexTableName))
			}
		}
	}
	invalidIndexErr := "check whether the index \"" + indexname + "\" really exists"
	if indexTableName == "" {
		return "", moerr.NewInternalError(proc.Ctx, invalidIndexErr)
	}
	return indexTableName, nil
}

func (s *metadataScanState) start(tf *TableFunction, proc *process.Process, nthRow int, analyzer process.Analyzer) error {
	s.startPreamble(tf, proc, nthRow)

	source := tf.ctr.argVecs[0]
	col := tf.ctr.argVecs[1]
	dbname, tablename, indexname, colname, visitTombstone, err := handleDataSource(source, col)
	logutil.Infof("db: %s, table: %s, index: %s, col: %s in metadataScan", dbname, tablename, indexname, colname)
	if err != nil {
		return err
	}

	// When the source format is db_name.table_name.?index_name
	// metadata_scan actually returns the metadata of the index table
	if indexname != "" {
		// This syntax explicitly requests the physical index, even though the
		// first component names its base table.
		if err := process.CheckIndexRelationAccess(proc, catalog.IndexTableNamePrefix, "", 0); err != nil {
			return err
		}
		indexTableName, err := getIndexTableNameByIndexName(proc, dbname, tablename, indexname)
		if err != nil {
			return err
		}
		tablename = indexTableName
	}

	e := proc.Ctx.Value(defines.EngineKey{}).(engine.Engine)
	db, err := e.Database(proc.Ctx, dbname, proc.GetTxnOperator())
	if err != nil {
		return moerr.NewInternalError(proc.Ctx, "get database failed in metadata scan")
	}

	rel, err := db.Relation(proc.Ctx, tablename, nil)
	if err != nil {
		return err
	}
	if err := process.CheckIndexRelationDefinitionAccess(proc, rel.GetTableName(), rel.GetTableDef(proc.Ctx)); err != nil {
		return err
	}

	crs := analyzer.GetOpCounterSet()
	newCtx := perfcounter.AttachS3RequestKey(proc.Ctx, crs)
	if !visitTombstone && colname == disttae.AllColumns && slices.Contains(tf.Attrs, plan.MetadataScanInfo_NULL_CNT.String()) {
		newCtx = disttae.WithMetadataScanNullCounts(newCtx, true)
	}
	metaInfos, err := process.MeasureFilesystemWait(analyzer, func() ([]*plan.MetadataScanInfo, error) {
		return rel.GetColumMetadataScanInfo(newCtx, colname, visitTombstone)
	})
	if err != nil {
		return err
	}

	return fillMetadataBatch(s.batch, proc, tf.Attrs, metaInfos)
}

func handleDataSource(source, col *vector.Vector) (string, string, string, string, bool, error) {
	if source.Length() != 1 || col.Length() != 1 {
		return "", "", "", "", false, moerr.NewInternalErrorNoCtx("wrong input len")
	}
	if source.IsNull(0) {
		return "", "", "", "", false, moerr.NewInvalidInputNoCtx("metadata_scan source cannot be NULL")
	}
	if col.IsNull(0) {
		return "", "", "", "", false, moerr.NewInvalidInputNoCtx("metadata_scan column name cannot be NULL")
	}
	sourceStr := source.GetStringAt(0)
	parts := strings.Split(sourceStr, ".")
	switch len(parts) {
	// Old source format: db_name.table_name
	case 2:
		dbname, tablename := parts[0], parts[1]
		return dbname, tablename, "", col.GetStringAt(0), false, nil
	// Newly supported source format:
	// db_name.table_name.?index_name
	// or db_name.table_name.#
	case 3:
		dbname, tablename, thirdPart := parts[0], parts[1], parts[2]
		if len(thirdPart) == 1 && thirdPart[0] == '#' {
			return dbname, tablename, "", col.GetStringAt(0), true, nil
		}
		if len(thirdPart) == 0 || thirdPart[0] != '?' {
			return "", "", "", "", false, moerr.NewInternalErrorNoCtx("index name must start with ? and follow identifier rules")
		}
		indexName := thirdPart[1:]
		return dbname, tablename, indexName, col.GetStringAt(0), false, nil
	// db_name.table_name.?index_name.#
	case 4:
		dbname, tablename, indexPart, tombstonePart := parts[0], parts[1], parts[2], parts[3]
		if len(tombstonePart) != 1 || tombstonePart[0] != '#' {
			return "", "", "", "", false, moerr.NewInternalErrorNoCtx("invalid tombstone identifier: must be #")
		}
		if len(indexPart) == 0 || indexPart[0] != '?' {
			return "", "", "", "", false, moerr.NewInternalErrorNoCtx("index name must start with ? and follow identifier rules")
		}
		indexName := indexPart[1:]
		return dbname, tablename, indexName, col.GetStringAt(0), true, nil
	default:
		return "", "", "", "", false, moerr.NewInternalErrorNoCtx("source must be in db_name.table_name or db_name.table_name.?index_name or db_name.table_name.# or db_name.table_name.?index_name.# format")
	}
}

// Resolve each projected column once. The batch belongs to simpleOneBatchState
// and must remain reusable even if a later column fails.
func fillMetadataBatch(bat *batch.Batch, proc *process.Process, attrs []string, infos []*plan.MetadataScanInfo) (err error) {
	if len(infos) == 0 {
		return nil
	}
	defer func() {
		if err != nil {
			bat.CleanOnlyData()
		}
	}()
	mp := proc.Mp()
	for i, name := range attrs {
		idx, ok := plan.MetadataScanInfo_MetadataScanInfoType_value[name]
		if !ok {
			return moerr.NewInternalErrorf(proc.Ctx, "bad input select columns name %v", name)
		}
		vec := bat.Vecs[i]
		if err := vec.PreExtend(len(infos), mp); err != nil {
			return err
		}
		for _, info := range infos {
			if err := appendMetadataValue(vec, plan.MetadataScanInfo_MetadataScanInfoType(idx), info, mp); err != nil {
				return err
			}
		}
	}
	bat.SetRowCount(len(infos))
	return nil
}

func appendMetadataValue(vec *vector.Vector, col plan.MetadataScanInfo_MetadataScanInfoType, info *plan.MetadataScanInfo, mp *mpool.MPool) error {
	switch col {
	case plan.MetadataScanInfo_COL_NAME:
		return vector.AppendBytes(vec, []byte(info.ColName), false, mp)
	case plan.MetadataScanInfo_OBJECT_NAME:
		return vector.AppendBytes(vec, []byte(info.ObjectName), false, mp)
	case plan.MetadataScanInfo_IS_HIDDEN:
		return vector.AppendFixed(vec, info.IsHidden, false, mp)
	case plan.MetadataScanInfo_OBJ_LOC:
		return vector.AppendBytes(vec, []byte(objectio.Location(info.ObjLoc).String()), false, mp)
	case plan.MetadataScanInfo_CREATE_TS, plan.MetadataScanInfo_DELETE_TS:
		data := info.CreateTs
		if col == plan.MetadataScanInfo_DELETE_TS {
			data = info.DeleteTs
		}
		var ts types.TS
		if len(data) < len(ts) {
			return moerr.NewInternalErrorNoCtxf("metadata_scan: short %s timestamp", col)
		}
		if err := ts.Unmarshal(data); err != nil {
			return err
		}
		return vector.AppendFixed(vec, ts, false, mp)
	case plan.MetadataScanInfo_ROWS_CNT:
		return vector.AppendFixed(vec, info.RowCnt, false, mp)
	case plan.MetadataScanInfo_NULL_CNT:
		return vector.AppendFixed(vec, info.NullCnt, false, mp)
	case plan.MetadataScanInfo_COMPRESS_SIZE:
		return vector.AppendFixed(vec, info.CompressSize, false, mp)
	case plan.MetadataScanInfo_ORIGIN_SIZE:
		return vector.AppendFixed(vec, info.OriginSize, false, mp)
	case plan.MetadataScanInfo_MIN, plan.MetadataScanInfo_MAX, plan.MetadataScanInfo_SUM:
		zm := index.ZM(info.ZoneMap)
		if !zm.IsInited() {
			return vector.AppendBytes(vec, nil, true, mp)
		}
		var data []byte
		switch col {
		case plan.MetadataScanInfo_MIN:
			data = zm.GetMinBuf()
		case plan.MetadataScanInfo_MAX:
			data = zm.GetMaxBuf()
		case plan.MetadataScanInfo_SUM:
			data = zm.GetSumBuf()
		}
		return vector.AppendBytes(vec, data, false, mp)
	case plan.MetadataScanInfo_LEVEL:
		return vector.AppendFixed(vec, info.Level, false, mp)
	default:
		return moerr.NewInternalErrorNoCtxf("metadata_scan: unsupported column %d", col)
	}
}
