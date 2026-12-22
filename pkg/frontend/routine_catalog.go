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

package frontend

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/udf/udferr"
)

// routineNamespaceColumns are the values of a routine that its namespace
// state covers (routineNamespaceMember.fields), as every namespace read
// selects them: f is the routine's row, r its active revision.
const routineNamespaceColumns = `cast(f.args as varchar), f.body, f.language, f.rettype, f.db, f.sql_mode, f.security_type,
 cast(coalesce(r.args,'[]') as varchar), coalesce(r.body,''), coalesce(r.language,''), coalesce(r.rettype,''), coalesce(r.security_type,'')`

// The columns of routineCatalogSQL. The first eight are those of the
// candidate lookup (udfCatalogLookupKind); the next 23 those of
// pythonRevisionCatalogSQL.
const (
	routineCatalogFunctionID = 0
	routineCatalogLanguage   = 3
	routineCatalogRevision   = 8 // the first column of pythonRevisionCatalogSQL
	routineCatalogDescriptor = routineCatalogRevision + 4
	routineCatalogDatID      = 31
	routineCatalogNamespace  = routineCatalogDatID + 1
	routineCatalogColumns    = routineCatalogNamespace + 12
)

// sqlRevisionHeadColumns and sqlRevisionColumns place the columns of
// readSQLRevision's two reads in a row of routineCatalogSQL.
var (
	sqlRevisionHeadColumns = []uint64{8, 9, 30}
	sqlRevisionColumns     = []uint64{10, 15, 16, 17, 19, 18, 20, 26, 25, 24, 29}
)

// routineCatalogSQL reads every routine named name in database, of every
// language, with its active revision, its database's id and the values of
// its namespace state: all a call needs, in one read.
func routineCatalogSQL(name, database string, accountID uint32, snapshot *plan2.Snapshot) string {
	suffix := ""
	if snapshot != nil && snapshot.TS != nil {
		suffix = moTimestampSQL(*snapshot.TS)
	}
	return fmt.Sprintf(`select f.function_id, f.args, f.body, f.language, f.rettype, f.db, f.modified_time, f.sql_mode,
 f.active_revision, f.namespace_version, r.revision,
 f.canonical_input_descriptor, f.return_descriptor,
 f.signature_key_schema_version, f.signature_fingerprint,
 r.args, r.arg_types, r.body, r.language, r.rettype, r.definition_schema_version,
 r.abi_contract, r.adapter_version, r.sdk_version, r.null_policy, r.volatility,
 r.definition_fingerprint, r.artifact_digest, r.environment_digest,
 r.security_type, f.security_type, d.dat_id,
 %s
 from mo_catalog.mo_user_defined_function%s f
 left join mo_catalog.mo_function_revisions%s r
 on r.function_id = f.function_id and r.revision = f.active_revision and r.namespace_version = f.namespace_version
 left join mo_catalog.mo_database%s d on d.datname = f.db and d.account_id = %d
 where f.name = "%s" and f.db = "%s";`,
		routineNamespaceColumns, suffix, suffix, suffix, accountID, name, database)
}

// routineCatalogFallback reports whether err means the catalog has no
// revision tables or columns (an older snapshot or tenant): the routine is
// then read the way such a catalog is read.
func routineCatalogFallback(err error) bool {
	var catalogErr *moerr.Error
	return isMissingCatalogObjectError(err) ||
		(errors.As(err, &catalogErr) && catalogErr.ErrorCode() == moerr.ErrBadFieldError)
}

// routineCatalog is what one read of routineCatalogSQL found.
type routineCatalog struct {
	// legacy is set when the catalog predates the read: the routine is read
	// by the separate reads of such a catalog.
	legacy bool
	rows   ExecResult // nil when there is no routine of that name
	// namespaces is the namespace state of each routine, computed once.
	namespaces    map[uint64]string
	namespacesErr error
}

// hasAggregate reports whether c has a user-defined aggregate.
func (c *routineCatalog) hasAggregate(ctx context.Context) (bool, error) {
	if c.rows == nil {
		return false, nil
	}
	for i := uint64(0); i < c.rows.GetRowCount(); i++ {
		language, err := c.rows.GetString(ctx, i, routineCatalogLanguage)
		if err != nil {
			return false, err
		}
		if language == udf.LanguageAggregate {
			return true, nil
		}
	}
	return false, nil
}

// namespace is the namespace state of each routine of c, computed once.
func (c *routineCatalog) namespace(ctx context.Context) (map[uint64]string, error) {
	if c.namespaces != nil || c.namespacesErr != nil {
		return c.namespaces, c.namespacesErr
	}
	members := make([]routineNamespaceMember, c.rows.GetRowCount())
	for i := range members {
		row := uint64(i)
		id, err := c.rows.GetUint64(ctx, row, routineCatalogFunctionID)
		if err != nil {
			return nil, err
		}
		active, err := c.rows.GetUint64(ctx, row, routineCatalogRevision)
		if err != nil {
			return nil, err
		}
		version, err := c.rows.GetUint64(ctx, row, routineCatalogRevision+1)
		if err != nil {
			return nil, err
		}
		// One name in one database: a single namespace.
		members[i] = routineNamespaceMember{id: id, activeRevision: active, namespaceVersion: version}
		for col := range members[i].fields {
			if members[i].fields[col], err = c.rows.GetString(ctx, row, uint64(routineCatalogNamespace+col)); err != nil {
				return nil, err
			}
		}
	}
	c.namespaces, c.namespacesErr = routineNamespaceStates(members)
	return c.namespaces, c.namespacesErr
}

// routineCatalogKey names a read of routineCatalogSQL within a statement.
type routineCatalogKey struct {
	database, name, snapshot string
	accountID                uint32
	callerTxn                bool
}

// routineCatalogMemo keeps a statement's routine reads while it is planned:
// a name is read once however many calls, and kinds of lookup, it has.
type routineCatalogMemo struct {
	depth    int
	catalogs map[routineCatalogKey]*routineCatalog
	resolved map[string]*function.Udf
}

// beginRoutineCatalogMemo starts keeping routine reads until the returned
// function is called; nested calls share the outermost memo.
func (tcc *TxnCompilerContext) beginRoutineCatalogMemo() func() {
	tcc.mu.Lock()
	if tcc.routineMemo == nil {
		tcc.routineMemo = &routineCatalogMemo{}
	}
	tcc.routineMemo.depth++
	tcc.mu.Unlock()
	return func() {
		tcc.mu.Lock()
		if tcc.routineMemo.depth--; tcc.routineMemo.depth == 0 {
			tcc.routineMemo = nil
		}
		tcc.mu.Unlock()
	}
}

func (tcc *TxnCompilerContext) memoizedCatalog(key routineCatalogKey) *routineCatalog {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	if tcc.routineMemo == nil {
		return nil
	}
	return tcc.routineMemo.catalogs[key]
}

func (tcc *TxnCompilerContext) memoizeCatalog(key routineCatalogKey, catalog *routineCatalog) {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	if tcc.routineMemo == nil {
		return
	}
	if tcc.routineMemo.catalogs == nil {
		tcc.routineMemo.catalogs = make(map[routineCatalogKey]*routineCatalog)
	}
	tcc.routineMemo.catalogs[key] = catalog
}

// memoizedUdf returns a copy of the routine resolved for key, if any.
func (tcc *TxnCompilerContext) memoizedUdf(key string) *function.Udf {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	if tcc.routineMemo == nil || tcc.routineMemo.resolved[key] == nil {
		return nil
	}
	resolved := *tcc.routineMemo.resolved[key]
	return &resolved
}

func (tcc *TxnCompilerContext) memoizeUdf(key string, resolved *function.Udf) {
	tcc.mu.Lock()
	defer tcc.mu.Unlock()
	if tcc.routineMemo == nil {
		return
	}
	if tcc.routineMemo.resolved == nil {
		tcc.routineMemo.resolved = make(map[string]*function.Udf)
	}
	saved := *resolved
	tcc.routineMemo.resolved[key] = &saved
}

// readRoutineCatalog reads the routines named name in database once a
// statement: as a candidate lookup reads them, at the routine catalog
// snapshot, in the caller's transaction when the call is made in one.
func (tcc *TxnCompilerContext) readRoutineCatalog(name, database string) (*routineCatalog, error) {
	ctx := tcc.execCtx.reqCtx
	snapshot := tcc.routineCatalogSnapshot()
	accountID, err := tcc.GetAccountId()
	if err != nil {
		return nil, err
	}
	// The database id is read under the account of the statement's snapshot,
	// as routineCatalogDatabaseID reads it.
	accountID = routineCatalogAccountID(accountID, tcc.GetSnapshot())
	useCallerTxn := resolvesUdfInCallerTxn(ctx)
	key := routineCatalogKey{database: database, name: name, accountID: accountID, callerTxn: useCallerTxn}
	if snapshot != nil {
		key.snapshot = snapshot.String()
	}
	if catalog := tcc.memoizedCatalog(key); catalog != nil {
		return catalog, nil
	}
	catalog, err := tcc.readRoutineCatalogOnce(ctx, name, database, accountID, snapshot, useCallerTxn)
	if err != nil {
		return nil, err
	}
	tcc.memoizeCatalog(key, catalog)
	return catalog, nil
}

func (tcc *TxnCompilerContext) readRoutineCatalogOnce(
	ctx context.Context,
	name, database string,
	accountID uint32,
	snapshot *plan2.Snapshot,
	useCallerTxn bool,
) (catalog *routineCatalog, err error) {
	queryCtx, _ := udfCatalogLookupKind(ctx, snapshot, name, database, false)
	ses := tcc.GetSession()
	var bh BackgroundExec
	if useCallerTxn {
		bh = ses.GetShareTxnBackgroundExec(ctx, false)
	} else {
		bh = ses.GetBackgroundExec(ctx)
	}
	defer bh.Close()
	if !useCallerTxn {
		if err = bh.Exec(ctx, "begin;"); err != nil {
			return nil, err
		}
		defer func() {
			err = finishTxn(ctx, bh, err)
		}()
	}
	defer pinRoutineCatalogReads(bh)()
	bh.ClearExecResultSet()
	catalog = &routineCatalog{}
	if err = bh.Exec(queryCtx, routineCatalogSQL(name, database, accountID, snapshot)); err != nil {
		if !routineCatalogFallback(err) {
			return nil, err
		}
		// The failed read leaves the transaction to finish as usual.
		err = nil
		catalog.legacy = true
	} else {
		rows, err := getResultSet(ctx, bh)
		if err != nil {
			return nil, err
		}
		if catalog.rows, err = candidateCatalogResultSet(rows, fmt.Sprintf("routine %s.%s catalog", database, name)); err != nil {
			return nil, err
		}
		if catalog.rows != nil && catalog.rows.GetRowCount() == 0 {
			catalog.rows = nil
		}
		if catalog.rows != nil && catalog.rows.GetColumnCount() != routineCatalogColumns {
			return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: routine %s.%s catalog returned %d columns, expected %d",
				database, name, catalog.rows.GetColumnCount(), routineCatalogColumns)
		}
	}
	return catalog, nil
}

// routineCatalogRow is row i of a routine catalog read with columns cols:
// column j of row 0 is column cols[j] of row i.
type routineCatalogRow struct {
	rows ExecResult
	row  uint64
	cols []uint64
}

var _ ExecResult = routineCatalogRow{}

func (r routineCatalogRow) GetRowCount() uint64    { return 1 }
func (r routineCatalogRow) GetColumnCount() uint64 { return uint64(len(r.cols)) }

func (r routineCatalogRow) column(rindex, cindex uint64) (uint64, error) {
	if rindex != 0 || cindex >= uint64(len(r.cols)) {
		return 0, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: routine catalog column %d of row %d is out of range", cindex, rindex)
	}
	return r.cols[cindex], nil
}

func (r routineCatalogRow) GetString(ctx context.Context, rindex, cindex uint64) (string, error) {
	col, err := r.column(rindex, cindex)
	if err != nil {
		return "", err
	}
	return r.rows.GetString(ctx, r.row, col)
}

func (r routineCatalogRow) GetUint64(ctx context.Context, rindex, cindex uint64) (uint64, error) {
	col, err := r.column(rindex, cindex)
	if err != nil {
		return 0, err
	}
	return r.rows.GetUint64(ctx, r.row, col)
}

func (r routineCatalogRow) GetInt64(ctx context.Context, rindex, cindex uint64) (int64, error) {
	col, err := r.column(rindex, cindex)
	if err != nil {
		return 0, err
	}
	return r.rows.GetInt64(ctx, r.row, col)
}

func (r routineCatalogRow) ColumnIsNull(ctx context.Context, rindex, cindex uint64) (bool, error) {
	col, err := r.column(rindex, cindex)
	if err != nil {
		return false, err
	}
	return r.rows.ColumnIsNull(ctx, r.row, col)
}

// columnRange is the columns from, from+1, ..., from+n-1.
func columnRange(from, n uint64) []uint64 {
	cols := make([]uint64, n)
	for i := range cols {
		cols[i] = from + uint64(i)
	}
	return cols
}

// routineSource is where resolution reads what it needs of the candidates
// of a call: rows of a routineCatalogSQL read, or the separate reads of a
// catalog that predates it.
type routineSource interface {
	// candidates are the routines of the call's kind, in the columns of the
	// candidate lookup; nil when there are none.
	candidates() ExecResult
	pythonRevision(row uint64, functionID int64) (pythonRevisionCatalogRow, error)
	sqlRevision(row uint64, functionID int64, language string) (sqlRevisionCatalogRow, bool, error)
	returnDescriptor(row uint64, functionID int64) (string, error)
	databaseID(row uint64, database string) (uint64, error)
	namespace(functionID int64) (map[uint64]string, error)
}

// catalogSource resolves from a routineCatalogSQL read.
type catalogSource struct {
	ctx     context.Context
	catalog *routineCatalog
	rows    []uint64 // the candidates' rows in catalog.rows
}

func newCatalogSource(ctx context.Context, catalog *routineCatalog, aggregate bool) (*catalogSource, error) {
	s := &catalogSource{ctx: ctx, catalog: catalog}
	if catalog.rows == nil {
		return s, nil
	}
	for i := uint64(0); i < catalog.rows.GetRowCount(); i++ {
		language, err := catalog.rows.GetString(ctx, i, routineCatalogLanguage)
		if err != nil {
			return nil, err
		}
		if (language == udf.LanguageAggregate) == aggregate {
			s.rows = append(s.rows, i)
		}
	}
	return s, nil
}

func (s *catalogSource) row(i uint64, cols []uint64) routineCatalogRow {
	return routineCatalogRow{rows: s.catalog.rows, row: s.rows[i], cols: cols}
}

func (s *catalogSource) candidates() ExecResult {
	if len(s.rows) == 0 {
		return nil
	}
	return candidateRows{s}
}

func (s *catalogSource) pythonRevision(i uint64, functionID int64) (pythonRevisionCatalogRow, error) {
	return decodePythonRevision(s.ctx, s.row(i, columnRange(routineCatalogRevision, 23)), functionID)
}

func (s *catalogSource) sqlRevision(i uint64, functionID int64, language string) (sqlRevisionCatalogRow, bool, error) {
	revision := s.row(i, sqlRevisionColumns)
	return decodeSQLRevision(s.ctx, functionID, language, s.row(i, sqlRevisionHeadColumns), func(label string, _, _ int64) (ExecResult, error) {
		// The left join gives a head without its revision a NULL revision:
		// the row that the revision read finds none of.
		missing, err := revision.ColumnIsNull(s.ctx, 0, 0)
		if err != nil {
			return nil, err
		}
		if missing {
			return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %s returned 0 rows, expected exactly one", label)
		}
		return revision, nil
	})
}

func (s *catalogSource) returnDescriptor(i uint64, _ int64) (string, error) {
	return s.row(i, []uint64{routineCatalogDescriptor}).GetString(s.ctx, 0, 0)
}

func (s *catalogSource) databaseID(i uint64, _ string) (uint64, error) {
	id := s.row(i, []uint64{routineCatalogDatID})
	missing, err := id.ColumnIsNull(s.ctx, 0, 0)
	if err != nil {
		return 0, err
	}
	if missing {
		return 0, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: routine database identity returned 0 rows, expected exactly one")
	}
	return id.GetUint64(s.ctx, 0, 0)
}

func (s *catalogSource) namespace(int64) (map[uint64]string, error) {
	return s.catalog.namespace(s.ctx)
}

// candidateRows are a catalogSource's candidates in the columns of the
// candidate lookup.
type candidateRows struct{ s *catalogSource }

func (c candidateRows) GetRowCount() uint64    { return uint64(len(c.s.rows)) }
func (c candidateRows) GetColumnCount() uint64 { return routineCatalogRevision }

func (c candidateRows) GetString(ctx context.Context, rindex, cindex uint64) (string, error) {
	return c.s.catalog.rows.GetString(ctx, c.s.rows[rindex], cindex)
}

func (c candidateRows) GetUint64(ctx context.Context, rindex, cindex uint64) (uint64, error) {
	return c.s.catalog.rows.GetUint64(ctx, c.s.rows[rindex], cindex)
}

func (c candidateRows) GetInt64(ctx context.Context, rindex, cindex uint64) (int64, error) {
	return c.s.catalog.rows.GetInt64(ctx, c.s.rows[rindex], cindex)
}

func (c candidateRows) ColumnIsNull(ctx context.Context, rindex, cindex uint64) (bool, error) {
	return c.s.catalog.rows.ColumnIsNull(ctx, c.s.rows[rindex], cindex)
}

// legacySource resolves by separate reads in one catalog transaction, for a
// catalog that predates routineCatalogSQL.
type legacySource struct {
	ctx, queryCtx context.Context
	bh            BackgroundExec
	rows          ExecResult
	tcc           *TxnCompilerContext
	snapshot      *plan2.Snapshot
}

func (s *legacySource) candidates() ExecResult { return s.rows }

func (s *legacySource) pythonRevision(_ uint64, functionID int64) (pythonRevisionCatalogRow, error) {
	return readPythonRevision(s.queryCtx, s.bh, functionID, s.tcc.GetSnapshot())
}

func (s *legacySource) sqlRevision(_ uint64, functionID int64, language string) (sqlRevisionCatalogRow, bool, error) {
	return readSQLRevision(s.queryCtx, s.bh, functionID, language, s.tcc.GetSnapshot())
}

func (s *legacySource) returnDescriptor(_ uint64, functionID int64) (string, error) {
	return readTableUdfReturnDescriptor(s.queryCtx, s.bh, s.snapshot, functionID)
}

func (s *legacySource) databaseID(_ uint64, database string) (uint64, error) {
	accountID, err := s.tcc.GetAccountId()
	if err != nil {
		return 0, err
	}
	accountID = routineCatalogAccountID(accountID, s.tcc.GetSnapshot())
	return routineCatalogDatabaseID(s.queryCtx, s.bh, database, accountID, s.tcc.GetSnapshot())
}

func (s *legacySource) namespace(functionID int64) (map[uint64]string, error) {
	return readRoutineNamespaces(s.queryCtx, s.bh, []uint64{uint64(functionID)}, s.tcc.GetSnapshot())
}

// udfMemoKey names a resolution within a statement's memo.
func udfMemoKey(name, database string, aggregate bool, snapshot *plan2.Snapshot, callerTxn bool, args []*planpb.Expr) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%q.%q/%t/%t/", database, name, aggregate, callerTxn)
	if snapshot != nil {
		b.WriteString(snapshot.String())
	}
	for _, arg := range args {
		fmt.Fprintf(&b, "/%d,%d,%d,%d", arg.Typ.Id, arg.Typ.Width, arg.Typ.Scale, arg.Typ.Charset)
	}
	return b.String()
}
