// Copyright 2021 Matrix Origin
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

package frontend

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/frontend/constant"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func getQueryResultDir() string {
	return fileservice.JoinPath(defines.SharedFileServiceName, "/query_result")
}

func getPathOfQueryResultFile(fileName string) string {
	return fmt.Sprintf("%s/%s", getQueryResultDir(), fileName)
}

func canSaveQueryResult(ctx context.Context, ses *Session) bool {
	if ses.ast == nil {
		return false
	}

	stmtProfile := ses.GetStmtProfile()
	if stmtProfile.GetSqlSourceType() == constant.InternalSql || stmtProfile.GetSqlSourceType() == constant.CloudNoUserSql {
		return false
	}
	if stmtProfile.GetStmtType() == "Select" && stmtProfile.GetSqlSourceType() != constant.CloudUserSql {
		return false
	}

	val, err := ses.GetSessionSysVar("save_query_result")
	if err != nil {
		return false
	}
	if v, _ := val.(int8); v > 0 {
		if ses.blockIdx == 0 {
			if err = initQueryResulConfig(ctx, ses); err != nil {
				return false
			}
		}
		return true
	}
	return false
}

func initQueryResulConfig(ctx context.Context, ses *Session) error {
	val, err := ses.GetSessionSysVar("query_result_maxsize")
	if err != nil {
		return err
	}
	switch v := val.(type) {
	case uint64:
		ses.limitResultSize = float64(v)
	case float64:
		ses.limitResultSize = v
	}

	var p uint64
	val, err = ses.GetSessionSysVar("query_result_timeout")
	if err != nil {
		return err
	}
	switch v := val.(type) {
	case uint64:
		p = v
	case float64:
		p = uint64(v)
	}

	ses.createdTime = time.Now()
	ses.expiredTime = ses.createdTime.Add(time.Hour * time.Duration(p))
	return err
}

func validateQueryResultBatchForPersistence(bat *batch.Batch) (bool, error) {
	if bat == nil {
		return false, moerr.NewInternalErrorNoCtx("invalid nil query result batch")
	}
	rows := bat.RowCount()
	if rows < 0 {
		return false, moerr.NewInternalErrorNoCtxf(
			"invalid query result batch row count %d", rows)
	}
	if len(bat.Vecs) == 0 {
		return false, moerr.NewInternalErrorNoCtx(
			"invalid query result batch without vectors")
	}

	needsNormalization := false
	for i, vec := range bat.Vecs {
		if vec == nil {
			return false, moerr.NewInternalErrorNoCtxf(
				"invalid query result batch: vector %d is nil", i)
		}
		if vec.Length() < 0 {
			return false, moerr.NewInternalErrorNoCtxf(
				"invalid query result batch: vector %d has negative length %d",
				i, vec.Length())
		}
		if vec.Length() == rows {
			continue
		}
		// A non-empty const physically owns one value, while an empty const is
		// the payload-free representation of const null. Both can be broadcast
		// to the batch's logical row count; mismatched flat vectors cannot.
		if !vec.IsConst() || (vec.Length() == 0 && !vec.IsConstNull()) {
			return false, moerr.NewInternalErrorNoCtxf(
				"invalid query result batch: vector %d length %d does not match row count %d",
				i, vec.Length(), rows)
		}
		needsNormalization = true
	}
	return needsNormalization, nil
}

// normalizeQueryResultBatchForPersistence returns an object-writer view whose
// vector lengths match the batch's logical row count. Const vectors are
// broadcast values, so only a compact const whose logical length differs needs
// to be duplicated; aligned vectors remain borrowed from the executor batch.
// The returned release function owns only those duplicated vectors.
func normalizeQueryResultBatchForPersistence(
	bat *batch.Batch,
	mp *mpool.MPool,
) (*batch.Batch, func(), error) {
	needsNormalization, err := validateQueryResultBatchForPersistence(bat)
	if err != nil {
		return nil, nil, err
	}
	return normalizeValidatedQueryResultBatchForPersistence(bat, mp, needsNormalization)
}

func normalizeValidatedQueryResultBatchForPersistence(
	bat *batch.Batch,
	mp *mpool.MPool,
	needsNormalization bool,
) (*batch.Batch, func(), error) {
	if !needsNormalization {
		return bat, nil, nil
	}
	if mp == nil {
		return nil, nil, moerr.NewInternalErrorNoCtx(
			"cannot normalize query result batch without a memory pool")
	}

	rows := bat.RowCount()
	normalized := batch.NewWithSize(len(bat.Vecs))
	normalized.Attrs = bat.Attrs
	normalized.SetRowCount(rows)
	release := func() {
		for i, vec := range normalized.Vecs {
			if vec != nil && vec != bat.Vecs[i] {
				vec.Free(mp)
			}
			normalized.Vecs[i] = nil
		}
		normalized.Vecs = nil
		normalized.Attrs = nil
		normalized.SetRowCount(0)
	}

	for i, vec := range bat.Vecs {
		if vec.Length() == rows {
			normalized.Vecs[i] = vec
			continue
		}
		dup, err := vec.Dup(mp)
		if err != nil {
			release()
			return nil, nil, err
		}
		dup.SetLength(rows)
		normalized.Vecs[i] = dup
	}
	return normalized, release, nil
}

func saveBatch(ctx context.Context, ses *Session, bat *batch.Batch) error {
	needsNormalization, err := validateQueryResultBatchForPersistence(bat)
	if err != nil {
		return err
	}
	n := uint64(bat.RowCount())
	if n == 0 {
		for _, vec := range bat.Vecs {
			if vec.GetType().Oid == types.T_any {
				// A zero-row NULL projection can be read from its saved
				// column metadata. The object writer requires concrete types.
				return nil
			}
		}
	}
	ses.queryRowCount += n

	s := ses.curResultSize + float64(bat.Size())/(1024*1024)
	if s > ses.limitResultSize {
		ses.Debug(ctx, "open save query result", zap.Float64("current result size:", s))
		return nil
	}
	persistedBat, release, err := normalizeValidatedQueryResultBatchForPersistence(
		bat, ses.GetMemPool(), needsNormalization)
	if err != nil {
		return err
	}
	if release != nil {
		defer release()
	}
	fs := getPu(ses.GetService()).FileService
	// write query result
	path := catalog.BuildQueryResultPath(ses.GetTenantInfo().GetTenant(), uuid.UUID(ses.GetStmtId()).String(), ses.GetIncBlockIdx())
	ses.Debug(ctx, "open save query result", zap.String("statemant id is:", uuid.UUID(ses.GetStmtId()).String()), zap.String("fileservice name is:", fs.Name()), zap.String("write path is:", path), zap.Float64("current result size:", s))
	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterQueryResult, path, fs)
	if err != nil {
		return err
	}
	_, err = writer.Write(persistedBat)
	if err != nil {
		return err
	}
	option := objectio.WriteOptions{
		Type: objectio.WriteTS,
		Val:  ses.expiredTime,
	}
	_, err = writer.WriteEnd(ctx, option)
	if err != nil {
		return err
	}
	ses.curResultSize = s
	ses.savedRowCount += n
	return err
}

func saveBatches(ctx context.Context, ses *Session, data []*batch.Batch) error {
	for _, b := range data {
		if err := saveBatch(ctx, ses, b); err != nil {
			return err
		}
	}
	if err := saveMeta(ctx, ses); err != nil {
		return err
	}
	return nil
}

func saveMeta(ctx context.Context, ses *Session) error {
	defer resetQueryResultState(ses)
	fs := getPu(ses.GetService()).FileService
	// write query result meta
	colMap, err := buildColumnMap(ctx, ses.rs)
	if err != nil {
		return err
	}
	b, err := ses.rs.Marshal()
	if err != nil {
		return err
	}
	buf := new(strings.Builder)
	prefix := ",\n"
	for i := 1; i <= ses.blockIdx; i++ {
		if i > 1 {
			buf.WriteString(prefix)
		}
		buf.WriteString(catalog.BuildQueryResultPath(ses.GetTenantInfo().GetTenant(), uuid.UUID(ses.GetStmtId()).String(), i))
	}

	var sp []byte
	if ses.p != nil {
		sp, err = ses.p.Marshal()
		if err != nil {
			return err
		}
	}

	st, err := simpleAstMarshal(ses.ast)
	if err != nil {
		return err
	}

	//-------------------------------------------------------
	roleId := defines.GetRoleId(ctx)
	//-------------------------------------------------------

	m := &catalog.Meta{
		QueryId:       ses.GetStmtId(),
		Statement:     ses.GetSql(),
		AccountId:     ses.GetTenantInfo().GetTenantID(),
		RoleId:        roleId,
		ResultPath:    buf.String(),
		CreateTime:    types.UnixToTimestamp(ses.createdTime.Unix()),
		ResultSize:    ses.curResultSize,
		Columns:       string(b),
		Tables:        getTablesFromPlan(ses.p),
		UserId:        ses.GetTenantInfo().GetUserID(),
		ExpiredTime:   types.UnixToTimestamp(ses.expiredTime.Unix()),
		Plan:          string(sp),
		Ast:           string(st),
		ColumnMap:     colMap,
		SaveRowCount:  ses.savedRowCount,
		QueryRowCount: ses.queryRowCount,
	}
	metaBat, err := buildQueryResultMetaBatch(m, ses.pool)
	if err != nil {
		return err
	}
	// objectWriterV1 serializes the batch into writer-owned buffers during Write,
	// so saveMeta retains ownership of this temporary batch on every return path.
	defer metaBat.Clean(ses.pool)
	metaPath := catalog.BuildQueryResultMetaPath(ses.GetTenantInfo().GetTenant(), uuid.UUID(ses.GetStmtId()).String())
	metaWriter, err := objectio.NewObjectWriterSpecial(objectio.WriterQueryResult, metaPath, fs)
	if err != nil {
		return err
	}
	_, err = metaWriter.Write(metaBat)
	if err != nil {
		return err
	}
	option := objectio.WriteOptions{
		Type: objectio.WriteTS,
		Val:  ses.expiredTime,
	}
	_, err = metaWriter.WriteEnd(ctx, option)
	if err != nil {
		return err
	}
	return err
}

func resetQueryResultState(ses *Session) {
	ses.ResetBlockIdx()
	ses.p = nil
	// TIPs: Session.SetTStmt() do reset the tStmt while query is DONE.
	// Be careful, if you want to do async op.
	// ses.tStmt = nil /* #16028: QueryResult independent of ses.tStmt */
	ses.curResultSize = 0
	ses.savedRowCount = 0
	ses.queryRowCount = 0
}

// saveQueryResult saves the data composited by hand
func saveQueryResult(ctx context.Context, ses *Session,
	genData func() ([]*batch.Batch, error),
	cleanData func([]*batch.Batch),
) error {
	if genData != nil {
		data, err := genData()
		if cleanData != nil {
			defer cleanData(data)
		}
		if err != nil {
			return err
		}
		err = saveBatches(ctx, ses, data)
		if err != nil {
			return err
		}
	}
	return nil
}

// saveQueryResult2 saves the data from the engine.
func saveQueryResult2(execCtx *ExecCtx, crs *perfcounter.CounterSet, bat *batch.Batch) error {
	if wrapper, ok := execCtx.cw.(*TxnComputationWrapper); ok && wrapper.publishedView != nil {
		return nil
	}
	ses := execCtx.ses.(*Session)
	if canSaveQueryResult(execCtx.reqCtx, ses) {
		newCtx := perfcounter.AttachS3RequestKey(execCtx.reqCtx, crs)
		if bat == nil {
			// Mirror FinishStage by staging an empty block for a zero-row
			// result. saveBatch leaves untyped NULL in the column metadata.
			if ses.queryRowCount == 0 && ses.blockIdx == 0 && ses.rs != nil && len(ses.rs.ResultCols) > 0 {
				empty := batch.NewWithSize(len(ses.rs.ResultCols))
				for i, col := range ses.rs.ResultCols {
					empty.Vecs[i] = vector.NewVec(vector.ProtoTypeToType(col.Typ))
				}
				empty.SetRowCount(0)
				if err := saveBatch(newCtx, ses, empty); err != nil {
					empty.Clean(ses.GetMemPool())
					return err
				}
				empty.Clean(ses.GetMemPool())
			}
			if err := saveMeta(newCtx, ses); err != nil {
				return err
			}
		} else {
			if err := saveBatch(newCtx, ses, bat); err != nil {
				return err
			}
		}
	}
	return nil
}

func trySaveQueryResult(ctx context.Context, ses *Session, mrs *MysqlResultSet) (err error) {
	if canSaveQueryResult(ctx, ses) {
		var data *batch.Batch
		data, ses.rs, err = convertRowsIntoBatch(ses.GetMemPool(), mrs.Columns, mrs.Data)
		defer cleanBatch(ses.GetMemPool(), data)
		if err != nil {
			return err
		}
		err = saveQueryResult(ctx, ses, func() ([]*batch.Batch, error) {
			return []*batch.Batch{data}, nil
		},
			nil,
		)
		if err != nil {
			return err
		}
	}
	return
}

func buildColumnMap(ctx context.Context, rs *plan.ResultColDef) (string, error) {
	if rs == nil {
		return "", moerr.NewInternalError(ctx, "resultColDef is nil")
	}
	m := make(map[string][]int)
	org := make([]string, len(rs.ResultCols))
	for i, col := range rs.ResultCols {
		org[i] = col.Name
		v := m[col.Name]
		m[col.Name] = append(v, i)
	}
	for _, v := range m {
		if len(v) > 1 {
			for i := range v {
				rs.ResultCols[v[i]].Name = fmt.Sprintf("%s_%d", rs.ResultCols[v[i]].Name, i)
			}
		}
	}
	buf := new(strings.Builder)
	for i := range org {
		if i > 0 {
			buf.WriteString(", ")
		}
		if len(rs.ResultCols[i].Typ.Table) > 0 {
			buf.WriteString(fmt.Sprintf("%s.%s -> %s", rs.ResultCols[i].Typ.Table, org[i], rs.ResultCols[i].Name))
		} else {
			buf.WriteString(fmt.Sprintf("%s -> %s", org[i], rs.ResultCols[i].Name))
		}
	}
	return buf.String(), nil
}

func isResultQuery(proc *process.Process, p *plan.Plan) ([]string, error) {
	var uuids []string = nil
	if q, ok := p.Plan.(*plan.Plan_Query); ok {
		for _, n := range q.Query.Nodes {
			if n.NodeType == plan.Node_EXTERNAL_SCAN {
				if n.TableDef.TableType == "query_result" {
					uuids = append(uuids, n.TableDef.Name)
				}
			} else if n.NodeType == plan.Node_FUNCTION_SCAN {
				if n.TableDef.TblFunc.Name == "meta_scan" {
					// calculate uuid
					vec, free, err := colexec.GetReadonlyResultFromNoColumnExpression(proc, n.TblFuncExprList[0])
					if err != nil {
						return nil, err
					}
					uuid := vector.MustFixedColNoTypeCheck[types.Uuid](vec)[0]
					free()

					uuids = append(uuids, uuid.String())
				}
			}
		}
	}
	return uuids, nil
}

func legacyEmptyResultScanIDs(p *plan.Plan) ([]string, error) {
	var ids []string
	for _, n := range p.GetQuery().GetNodes() {
		if n.GetNodeType() != plan.Node_EXTERNAL_SCAN || n.GetExternScan().GetType() != int32(plan.ExternType_RESULT_SCAN) {
			continue
		}
		table := n.GetTableDef()
		var source tree.ExternParam
		if err := json.Unmarshal([]byte(table.GetCreatesql()), &source); err != nil {
			return nil, err
		}
		if source.Filepath == "" {
			ids = append(ids, table.GetName())
		}
	}
	return ids, nil
}

func revalidatePreparedLegacyResults(ctx context.Context, fs fileservice.FileService, tenant *TenantInfo, p *plan.Plan) error {
	ids, err := legacyEmptyResultScanIDs(p)
	if err != nil || len(ids) == 0 {
		return err
	}
	if tenant == nil {
		return moerr.NewResultFileNotFound(ctx, ids[0])
	}
	for _, id := range ids {
		_, path, err := readSavedQueryResult(ctx, fs, tenant.GetTenant(), tenant, id)
		if err != nil {
			return err
		}
		if path != "" {
			return moerr.NewInvalidInput(ctx, "saved query result changed since preparation")
		}
	}
	return nil
}

func checkPrivilege(sid string, uuids []string, reqCtx context.Context, ses *Session) (statistic.StatsArray, error) {
	var stats statistic.StatsArray
	stats.Reset()

	rules, err := captureRoleRuleCache(reqCtx, ses)
	if err != nil {
		return stats, err
	}
	// The saved payload cannot prove that today's policy authorizes its
	// rows and columns. Even identical rule text may read different inputs.
	if rules != nil && len(rules.first) != 0 {
		return stats, moerr.NewInvalidInput(reqCtx, "saved result cannot enforce the active role rule policy")
	}
	f := getPu(ses.GetService()).FileService
	for _, id := range uuids {
		// var size int64 = -1
		path := catalog.BuildQueryResultMetaPath(ses.GetTenantInfo().GetTenant(), id)
		reader, err := ioutil.NewFileReader(f, path)
		if err != nil {
			return stats, err
		}
		idxs := []uint16{catalog.PLAN_IDX, catalog.AST_IDX}
		bats, closeCB, err := reader.LoadAllColumns(reqCtx, idxs, ses.GetMemPool())
		if err != nil {
			return stats, err
		}
		defer func() {
			if closeCB != nil {
				closeCB()
			}
		}()
		bat := bats[0]
		p := bat.Vecs[0].UnsafeGetStringAt(0)
		pn := &plan.Plan{}
		if err = pn.Unmarshal([]byte(p)); err != nil {
			return stats, err
		}
		a := bat.Vecs[1].UnsafeGetStringAt(0)
		var ast tree.Statement
		if ast, err = simpleAstUnmarshal([]byte(a)); err != nil {
			return stats, err
		}

		delta, err := authenticateCanExecuteStatementAndPlan(reqCtx, ses, ast, pn)
		if err != nil {
			return stats, err
		}
		stats.Add(&delta)
	}
	return stats, nil
}

type simpleAst struct {
	Typ int `json:"age"`
	// opt which fun of determinePrivilegeSetOfStatement need
}

type astType int

const (
	astShowNone astType = iota
	astSelect
	astShowAboutTable
	astExplain
	astValues
	astExecute
)

func simpleAstMarshal(stmt tree.Statement) ([]byte, error) {
	s := simpleAst{}
	switch stmt.(type) {
	case *tree.Select:
		s.Typ = int(astSelect)
	case *tree.ShowTables, *tree.ShowSequences, *tree.ShowCreateTable, *tree.ShowColumns, *tree.ShowCreateView, *tree.ShowCreateDatabase:
		s.Typ = int(astShowAboutTable)
	case *tree.ShowProcessList, *tree.ShowErrors, *tree.ShowWarnings, *tree.ShowVariables,
		*tree.ShowStatus, *tree.ShowTarget, *tree.ShowTableStatus,
		*tree.ShowGrants, *tree.ShowIndex,
		*tree.ShowTableNumber, *tree.ShowColumnNumber,
		*tree.ShowTableValues, *tree.ShowNodeList,
		*tree.ShowLocks, *tree.ShowFunctionOrProcedureStatus,
		*tree.ShowLogserviceReplicas, *tree.ShowLogserviceStores, *tree.ShowLogserviceSettings, *tree.ShowRecoveryWindow:
		s.Typ = int(astShowNone)
	case *tree.ExplainFor, *tree.ExplainAnalyze, *tree.ExplainStmt:
		s.Typ = int(astExplain)
	case *tree.Execute:
		s.Typ = int(astExecute)
	case *tree.ValuesStatement:
		s.Typ = int(astValues)
	default:
		s.Typ = int(astShowNone)
	}
	return json.Marshal(s)
}

func simpleAstUnmarshal(b []byte) (tree.Statement, error) {
	s := &simpleAst{}
	if err := json.Unmarshal(b, s); err != nil {
		return nil, err
	}
	var stmt tree.Statement
	switch astType(s.Typ) {
	case astSelect:
		stmt = &tree.Select{}
	case astShowAboutTable:
		stmt = &tree.ShowTables{}
	case astShowNone:
		stmt = &tree.ShowStatus{}
	case astExplain:
		stmt = &tree.ExplainFor{}
	case astExecute:
		stmt = &tree.Execute{}
	case astValues:
		stmt = &tree.ValuesStatement{}
	}
	return stmt, nil
}

func getTablesFromPlan(p *plan.Plan) string {
	if p == nil {
		return ""
	}
	var tables strings.Builder
	for _, node := range p.GetQuery().GetNodes() {
		if node == nil || plan2.IsZeroScalarPrivilegeCarrier(node) ||
			(node.NodeType != plan.Node_EXTERNAL_SCAN && node.NodeType != plan.Node_TABLE_SCAN) {
			continue
		}
		if name := node.GetTableDef().GetName(); name != "" {
			if tables.Len() > 0 {
				tables.WriteString(", ")
			}
			tables.WriteString(name)
		}
	}
	return tables.String()
}

func buildQueryResultMetaBatch(m *catalog.Meta, mp *mpool.MPool) (*batch.Batch, error) {
	bat := batch.NewWithSize(len(catalog.MetaColTypes))
	return populateQueryResultMetaBatch(bat, m, mp)
}

func populateQueryResultMetaBatch(bat *batch.Batch, m *catalog.Meta, mp *mpool.MPool) (_ *batch.Batch, err error) {
	completed := false
	defer func() {
		if !completed {
			bat.Clean(mp)
		}
	}()
	bat.SetAttributes(catalog.MetaColNames)
	for i, t := range catalog.MetaColTypes {
		bat.Vecs[i] = vector.NewVec(t)
	}
	if err = vector.AppendFixed(bat.Vecs[catalog.QUERY_ID_IDX], types.Uuid(m.QueryId), false, mp); err != nil {
		return nil, err
	}
	if err = vector.AppendBytes(bat.Vecs[catalog.STATEMENT_IDX], []byte(m.Statement), false, mp); err != nil {
		return nil, err
	}
	if err = vector.AppendFixed(bat.Vecs[catalog.ACCOUNT_ID_IDX], m.AccountId, false, mp); err != nil {
		return nil, err
	}
	if err = vector.AppendFixed(bat.Vecs[catalog.ROLE_ID_IDX], m.RoleId, false, mp); err != nil {
		return nil, err
	}
	if err = vector.AppendBytes(bat.Vecs[catalog.RESULT_PATH_IDX], []byte(m.ResultPath), false, mp); err != nil {
		return nil, err
	}
	if err = vector.AppendFixed(bat.Vecs[catalog.CREATE_TIME_IDX], m.CreateTime, false, mp); err != nil {
		return nil, err
	}
	if err = vector.AppendFixed(bat.Vecs[catalog.RESULT_SIZE_IDX], m.ResultSize, false, mp); err != nil {
		return nil, err
	}
	if err = vector.AppendBytes(bat.Vecs[catalog.COLUMNS_IDX], []byte(m.Columns), false, mp); err != nil {
		return nil, err
	}
	if err = vector.AppendBytes(bat.Vecs[catalog.TABLES_IDX], []byte(m.Tables), false, mp); err != nil {
		return nil, err
	}
	if err = vector.AppendFixed(bat.Vecs[catalog.USER_ID_IDX], m.UserId, false, mp); err != nil {
		return nil, err
	}
	if err = vector.AppendFixed(bat.Vecs[catalog.EXPIRED_TIME_IDX], m.ExpiredTime, false, mp); err != nil {
		return nil, err
	}
	if err = vector.AppendBytes(bat.Vecs[catalog.PLAN_IDX], []byte(m.Plan), false, mp); err != nil {
		return nil, err
	}
	if err = vector.AppendBytes(bat.Vecs[catalog.AST_IDX], []byte(m.Ast), false, mp); err != nil {
		return nil, err
	}
	if err = vector.AppendBytes(bat.Vecs[catalog.COLUMN_MAP_IDX], []byte(m.ColumnMap), false, mp); err != nil {
		return nil, err
	}
	if err = vector.AppendFixed(bat.Vecs[catalog.SAVED_ROW_COUNT_IDX], m.SaveRowCount, false, mp); err != nil {
		return nil, err
	}
	if err = vector.AppendFixed(bat.Vecs[catalog.QUERY_ROW_COUNT_IDX], m.QueryRowCount, false, mp); err != nil {
		return nil, err
	}
	completed = true
	return bat, nil
}

// resultFileInfo holds the info of the result file
type resultFileInfo struct {
	// the name of the result file
	name string
	// the size of the result file
	size int64
	// the block id of the result file
	blockIndex int64
}

// doDumpQueryResult reads data from the query result, converts it into csv and saves it into
// the file designated by the path.
func doDumpQueryResult(ctx context.Context, ses *Session, eParam *tree.ExportParam) (err error) {
	var reader *ioutil.BlockReader
	var blocks []objectio.BlockObject

	columnDefs, path, err := openResultMeta(ctx, ses, eParam.QueryId)
	if err != nil {
		return err
	}
	// Even a header-only export exposes the original query's columns.
	if path == "" {
		authStats, err := checkPrivilege(ses.GetService(), []string{eParam.QueryId}, ctx, ses)
		if err != nil {
			return err
		}
		if stats := statistic.StatsInfoFromContext(ctx); stats != nil {
			stats.PermissionAuth.Add(&authStats)
		}
	}

	fs := getPu(ses.GetService()).FileService
	files, err := getResultFiles(ctx, fs, eParam.QueryId, path)
	if err != nil {
		return err
	}

	//step2: read every batch from the query result
	columnCount := len(columnDefs)
	indexes := make([]uint16, columnCount)
	for i := range indexes {
		indexes[i] = uint16(i)
	}
	//=====================
	// preparation
	//=====================
	//prepare batch

	tmpBatch := batch.NewWithSize(columnCount)
	defer tmpBatch.Clean(ses.GetMemPool())
	//prepare result set
	mrs := &MysqlResultSet{}
	typs := make([]types.Type, columnCount)
	for i, c := range columnDefs {
		typs[i] = types.New(types.T(c.Typ.Id), c.Typ.Width, c.Typ.Scale)
		mcol := &MysqlColumn{}
		mcol.SetName(c.GetName())
		err = convertEngineTypeToMysqlType(ctx, typs[i].Oid, mcol)
		if err != nil {
			return err
		}
		mrs.AddColumn(mcol)
	}
	mrs.Data = make([][]interface{}, 1)
	for i := 0; i < 1; i++ {
		mrs.Data[i] = make([]interface{}, columnCount)
	}
	exportParam := &ExportConfig{
		proc:       ses.proc,
		userConfig: eParam,
		mrs:        mrs,
		service:    ses.GetService(),
	}
	//prepare output queue
	//prepare export param
	exportParam.DefaultBufSize = getPu(exportParam.service).SV.ExportDataDefaultFlushSize
	exportParam.FileService = fs
	exportParam.Ctx = ctx
	exportParam.ctx, exportParam.cancel = context.WithCancel(ctx)
	defer func() { err = exportParam.finish(err) }()

	initExportFileParam(exportParam, mrs)

	//open output file
	if err = openNewFile(exportParam.ctx, exportParam, mrs); err != nil {
		return err
	}

	//read all files
	for _, file := range files {
		reader, blocks, err = openResultFile(ctx, ses, file.name, file.size)
		if err != nil {
			return err
		}

		quit := false
		//read every block
		for _, block := range blocks {
			select {
			case <-ctx.Done():
				quit = true
			default:
			}

			if quit {
				break
			}
			tmpBatch.Clean(ses.GetMemPool())
			bat, release, err := reader.LoadColumns(ctx, indexes, nil, block.BlockHeader().BlockID().Sequence(), ses.GetMemPool())
			if err != nil {
				return err
			}
			defer release()
			tmpBatch = bat

			//step2.1: converts it into the csv string
			//step2.2: writes the csv string into the outfile
			n := tmpBatch.RowCount()
			for j := 0; j < n; j++ { //row index
				select {
				case <-ctx.Done():
					quit = true
				default:
				}

				if quit {
					break
				}

				err = extractRowFromEveryVector(ctx, ses, tmpBatch, j, mrs.Data[0], false)
				if err != nil {
					return err
				}
				err = exportDataFromResultSetToCSVFile(exportParam)
				if err != nil {
					return err
				}
			}
		}
	}

	return err
}

func openResultMeta(ctx context.Context, ses *Session, queryID string) ([]*plan.ColDef, string, error) {
	account := ses.GetTenantInfo()
	if account == nil {
		return nil, "", moerr.NewInternalError(ctx, "modump does not work without the account info")
	}
	return readSavedQueryResult(ctx, getPu(ses.GetService()).FileService, account.GetTenant(), account, queryID)
}

// A successful read without a data path denotes a verified legacy zero-row result.
func readSavedQueryResult(ctx context.Context, fs fileservice.FileService, account string, tenant *TenantInfo, queryID string) ([]*plan.ColDef, string, error) {
	reader, err := ioutil.NewFileReader(fs, catalog.BuildQueryResultMetaPath(account, queryID))
	if err != nil {
		return nil, "", err
	}
	blocks, err := reader.LoadAllBlocks(ctx, nil)
	if err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
			return nil, "", moerr.NewResultFileNotFound(ctx, queryID)
		}
		return nil, "", err
	}
	if len(blocks) != 1 || blocks[0].GetRows() != 1 {
		return nil, "", moerr.NewInvalidInput(ctx, "invalid saved query result metadata")
	}
	block := blocks[0]
	load := func(idxs []uint16) (*batch.Batch, func(), error) {
		for _, idx := range idxs {
			if idx > block.GetMaxSeqnum() || block.ColumnMeta(idx).DataType() != uint8(catalog.MetaColTypes[idx].Oid) {
				return nil, nil, moerr.NewInvalidInput(ctx, "invalid saved query result metadata column")
			}
		}
		bat, release, err := reader.LoadColumns(ctx, idxs, nil, 0, nil)
		if err != nil {
			return nil, nil, err
		}
		if bat == nil {
			return nil, nil, moerr.NewInvalidInput(ctx, "missing saved query result metadata")
		}
		for i, vec := range bat.Vecs {
			if vec.Length() != 1 || vec.GetType().Oid != catalog.MetaColTypes[idxs[i]].Oid || vec.IsNull(0) {
				release()
				return nil, nil, moerr.NewInvalidInput(ctx, "invalid saved query result metadata value")
			}
		}
		return bat, release, nil
	}
	bat, release, err := load([]uint16{catalog.COLUMNS_IDX, catalog.RESULT_PATH_IDX})
	if err != nil {
		return nil, "", err
	}
	defer release()
	var result plan.ResultColDef
	encodedColumns := bat.Vecs[0].GetBytesAt(0)
	if err = result.Unmarshal(encodedColumns); err != nil {
		return nil, "", err
	}
	path := bat.Vecs[1].GetStringAt(0)
	if path != "" {
		return result.ResultCols, path, nil
	}
	attrs, releaseAttrs, err := load([]uint16{
		catalog.QUERY_ID_IDX, catalog.ACCOUNT_ID_IDX, catalog.USER_ID_IDX, catalog.CREATE_TIME_IDX,
		catalog.EXPIRED_TIME_IDX, catalog.RESULT_SIZE_IDX, catalog.SAVED_ROW_COUNT_IDX, catalog.QUERY_ROW_COUNT_IDX,
	})
	if err != nil {
		return nil, "", err
	}
	defer releaseAttrs()
	id, err := types.ParseUuid(queryID)
	if err != nil {
		return nil, "", err
	}
	vecs := attrs.Vecs
	if tenant == nil || account != tenant.GetTenant() || vector.GetFixedAtWithTypeCheck[types.Uuid](vecs[0], 0) != id ||
		vector.GetFixedAtWithTypeCheck[uint32](vecs[1], 0) != tenant.GetTenantID() ||
		vector.GetFixedAtWithTypeCheck[uint32](vecs[2], 0) != tenant.GetUserID() {
		return nil, "", moerr.NewResultFileNotFound(ctx, queryID)
	}
	created := vector.GetFixedAtWithTypeCheck[types.Timestamp](vecs[3], 0)
	expires := vector.GetFixedAtWithTypeCheck[types.Timestamp](vecs[4], 0)
	now := types.UnixToTimestamp(time.Now().Unix())
	if created <= 0 || created > now || expires <= created || expires <= now {
		return nil, "", moerr.NewResultFileNotFound(ctx, queryID)
	}
	if len(result.ResultCols) == 0 || vector.GetFixedAtWithTypeCheck[float64](vecs[5], 0) != 0 ||
		vector.GetFixedAtWithTypeCheck[uint64](vecs[6], 0) != 0 || vector.GetFixedAtWithTypeCheck[uint64](vecs[7], 0) != 0 {
		return nil, "", moerr.NewInvalidInput(ctx, "empty query result")
	}
	if !validLegacyResultColumnTypes(result.ResultCols, encodedColumns) {
		return nil, "", moerr.NewInvalidInput(ctx, "invalid saved query result column type")
	}
	return result.ResultCols, "", nil
}

func validLegacyResultColumnTypes(columns []*plan.ColDef, encoded []byte) bool {
	hasUntypedNull := false
	for _, col := range columns {
		if col == nil {
			return false
		}
		id := col.Typ.Id
		if id == int32(types.T_any) {
			hasUntypedNull = true
			continue
		}
		oid := types.T(id)
		if int32(oid) != id || oid.OidString() == "unknown_type" {
			return false
		}
	}
	// Both an absent ColDef.typ and a present, empty Type decode to ID 0.
	// The 4.2.8 writer always serialized typ, including for an untyped NULL.
	return !hasUntypedNull || savedResultColumnTypesPresent(encoded)
}

func savedResultColumnTypesPresent(encoded []byte) bool {
	const resultColsField, columnTypeField = 1, 5 // ResultColDef.resultCols and ColDef.typ.
	for len(encoded) > 0 {
		field, wire, size := protowire.ConsumeField(encoded)
		if size < 0 {
			return false
		}
		if field == resultColsField && wire == protowire.BytesType {
			_, _, tagSize := protowire.ConsumeTag(encoded)
			column, _ := protowire.ConsumeBytes(encoded[tagSize:size])
			if !savedResultColumnTypePresent(column, columnTypeField) {
				return false
			}
		}
		encoded = encoded[size:]
	}
	return true
}

func savedResultColumnTypePresent(encoded []byte, typeField protowire.Number) bool {
	for len(encoded) > 0 {
		field, wire, size := protowire.ConsumeField(encoded)
		if size < 0 {
			return false
		}
		if field == typeField && wire == protowire.BytesType {
			return true
		}
		encoded = encoded[size:]
	}
	return false
}

func getResultFiles(ctx context.Context, fs fileservice.FileService, queryID, path string) ([]resultFileInfo, error) {
	if path == "" {
		return nil, nil
	}
	fileList := strings.Split(path, ",")
	for i := range fileList {
		fileList[i] = strings.TrimSpace(fileList[i])
	}
	rti := make([]resultFileInfo, 0, len(fileList))
	for i, file := range fileList {
		e, err := fs.StatFile(ctx, file)
		if err != nil {
			if moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
				return nil, moerr.NewResultFileNotFound(ctx, queryID)
			}
			return nil, err
		}
		rti = append(rti, resultFileInfo{
			name:       e.Name,
			size:       e.Size,
			blockIndex: int64(i + 1),
		})
	}

	return rti, nil
}

// openResultFile reads all blocks of the result file
func openResultFile(ctx context.Context, ses *Session, fileName string, fileSize int64) (*ioutil.BlockReader, []objectio.BlockObject, error) {
	// read result's blocks
	filePath := getPathOfQueryResultFile(fileName)
	reader, err := ioutil.NewFileReader(getPu(ses.GetService()).FileService, filePath)
	if err != nil {
		return nil, nil, err
	}
	bs, err := reader.LoadAllBlocks(ctx, ses.GetMemPool())
	if err != nil {
		return nil, nil, err
	}
	return reader, bs, err
}

// getFileSize finds the fileName in the file handlers ,returns the file size
// and returns -1 if not exists
func getFileSize(files []fileservice.DirEntry, fileName string) int64 {
	for _, file := range files {
		if file.Name == fileName {
			return file.Size
		}
	}
	return -1
}

var defResultSaver BinaryWriter = &QueryResult{}

const returningQueryResultCleanupTimeout = 30 * time.Second

type QueryResult struct {
	stagedBlocks int
	stagedID     string
	stagedTenant string
	sawRows      bool
	published    bool
	aborted      bool
	stageCounter *perfcounter.CounterSet
	accounted    queryResultAccounting
}

type queryResultAccounting struct {
	s3Requests   [resource.S3OpCount]int64
	s3ReadBytes  int64
	s3WriteBytes int64
}

func (result *QueryResult) Stage(execCtx *ExecCtx, _ *perfcounter.CounterSet, bat *batch.Batch) error {
	newCtx := perfcounter.AttachS3RequestKey(execCtx.reqCtx, result.counter())
	ses := execCtx.ses.(*Session)
	if bat != nil && bat.RowCount() > 0 {
		result.sawRows = true
	}
	err := saveBatch(newCtx, ses, bat)
	// saveBatch increments blockIdx before opening the object writer. Capture
	// the path even when the write fails so Abort can remove a partial object.
	result.captureStage(ses)
	return err
}

func (result *QueryResult) FinishStage(execCtx *ExecCtx) error {
	if result.stagedBlocks > 0 || result.sawRows {
		return nil
	}
	ses := execCtx.ses.(*Session)
	if ses.rs == nil || len(ses.rs.ResultCols) == 0 {
		return moerr.NewInternalError(execCtx.reqCtx, "DML RETURNING result metadata is missing")
	}
	empty := batch.NewWithSize(len(ses.rs.ResultCols))
	for i, col := range ses.rs.ResultCols {
		empty.Vecs[i] = vector.NewVec(types.New(types.T(col.Typ.Id), col.Typ.Width, col.Typ.Scale))
	}
	defer empty.Clean(ses.proc.Mp())
	empty.SetRowCount(0)
	return result.Stage(execCtx, nil, empty)
}

func (result *QueryResult) Publish(execCtx *ExecCtx) error {
	if result.aborted {
		return moerr.NewInternalError(execCtx.reqCtx, "cannot publish an aborted DML RETURNING result")
	}
	if result.published {
		return nil
	}
	ses := execCtx.ses.(*Session)
	result.captureStage(ses)
	ctx := perfcounter.AttachS3RequestKey(execCtx.reqCtx, result.counter())
	if err := saveMeta(ctx, ses); err != nil {
		return err
	}
	result.published = true
	result.publishAccounting(execCtx.reqCtx)
	return nil
}

func (result *QueryResult) counter() *perfcounter.CounterSet {
	if result.stageCounter == nil {
		result.stageCounter = new(perfcounter.CounterSet)
	}
	return result.stageCounter
}

func (result *QueryResult) publishAccounting(ctx context.Context) {
	if result.stageCounter == nil {
		return
	}
	root := resource.RootFromContext(ctx)
	if root == nil {
		return
	}
	counter := result.stageCounter
	current := queryResultAccounting{
		s3ReadBytes:  counter.FileService.S3ReadSize.Load(),
		s3WriteBytes: counter.FileService.S3WriteSize.Load(),
	}
	current.s3Requests[resource.S3List] = counter.FileService.S3.List.Load()
	current.s3Requests[resource.S3Head] = counter.FileService.S3.Head.Load()
	current.s3Requests[resource.S3Put] = counter.FileService.S3.Put.Load()
	current.s3Requests[resource.S3Get] = counter.FileService.S3.Get.Load()
	current.s3Requests[resource.S3Delete] = counter.FileService.S3.Delete.Load()
	current.s3Requests[resource.S3DeleteMulti] = counter.FileService.S3.DeleteMulti.Load()
	next := result.accounted
	var recorder resource.LocalRecorder
	var quality resource.QualityFlags
	for op, value := range current.s3Requests {
		previous := result.accounted.s3Requests[op]
		if value < 0 || value < previous {
			quality |= resource.QualityInvariantFailure
			continue
		}
		recorder.AddS3Request(resource.S3Op(op), uint64(value-previous))
		next.s3Requests[op] = value
	}
	delta := recorder.Snapshot()
	delta.Quality |= quality
	if current.s3ReadBytes < 0 || current.s3ReadBytes < result.accounted.s3ReadBytes {
		delta.Quality |= resource.QualityInvariantFailure
	} else {
		delta.Usage.S3ReadBytes = uint64(current.s3ReadBytes - result.accounted.s3ReadBytes)
		next.s3ReadBytes = current.s3ReadBytes
	}
	if current.s3WriteBytes < 0 || current.s3WriteBytes < result.accounted.s3WriteBytes {
		delta.Quality |= resource.QualityInvariantFailure
	} else {
		delta.Usage.S3WriteBytes = uint64(current.s3WriteBytes - result.accounted.s3WriteBytes)
		next.s3WriteBytes = current.s3WriteBytes
	}
	if root.AddLocal(delta) {
		result.accounted = next
	}
}

func (result *QueryResult) captureStage(ses *Session) {
	result.stagedBlocks = ses.blockIdx
	result.stagedID = uuid.UUID(ses.GetStmtId()).String()
	result.stagedTenant = ses.GetTenantInfo().GetTenant()
}

func (result *QueryResult) Abort(execCtx *ExecCtx) error {
	if result.published || result.aborted {
		return nil
	}
	ses := execCtx.ses.(*Session)
	fs := getPu(ses.GetService()).FileService
	if result.stagedID == "" {
		result.captureStage(ses)
	}
	paths := make([]string, 0, result.stagedBlocks+1)
	for i := 1; i <= result.stagedBlocks; i++ {
		paths = append(paths, catalog.BuildQueryResultPath(result.stagedTenant, result.stagedID, i))
	}
	paths = append(paths, catalog.BuildQueryResultMetaPath(result.stagedTenant, result.stagedID))
	cleanupCtx, cancel := context.WithTimeout(
		context.WithoutCancel(execCtx.reqCtx), returningQueryResultCleanupTimeout,
	)
	defer cancel()
	cleanupCtx = perfcounter.AttachS3RequestKey(cleanupCtx, result.counter())
	err := fs.Delete(cleanupCtx, paths...)
	ses.ResetBlockIdx()
	ses.p = nil
	ses.curResultSize = 0
	ses.savedRowCount = 0
	ses.queryRowCount = 0
	if err == nil {
		result.aborted = true
	}
	result.publishAccounting(execCtx.reqCtx)
	return err
}

func (result *QueryResult) Write(execCtx *ExecCtx, crs *perfcounter.CounterSet, bat *batch.Batch) error {
	return saveQueryResult2(execCtx, crs, bat)
}

func (result *QueryResult) Close() {

}
