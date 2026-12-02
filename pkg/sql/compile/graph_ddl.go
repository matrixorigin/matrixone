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

package compile

import (
	"fmt"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// LockPropertyGraphDDL holds the same catalog name keys as the engine DDL.
// The final RC frontier is acquired after all keys, before binding any source.
func LockPropertyGraphDDL(proc *process.Process, database string, create *tree.CreatePropertyGraph) error {
	if database == "" {
		return moerr.NewNoDB(proc.Ctx)
	}
	c := &Compile{e: proc.GetSessionInfo().StorageEngine, proc: proc, db: database}
	if proc.GetTxnOperator() == nil {
		return moerr.NewInternalError(proc.Ctx, "property graph DDL requires a transaction")
	}
	if !c.isLifecycleRC() {
		return moerr.NewNotSupported(proc.Ctx, "property graph DDL requires a pessimistic read-committed transaction")
	}
	account, err := defines.GetAccountId(proc.Ctx)
	if err != nil {
		return err
	}
	mode := lock.LockMode_Shared
	if create == nil {
		mode = lock.LockMode_Exclusive
	}
	// A fixed-snapshot base ALTER cannot see dependencies created after it
	// started. Graph creation publishes a version of the same registry row
	// that those ALTERs write. One writer must then retry. Take the gate
	// exclusively up front, and never wait for a lower name while holding it.
	if err := c.admitLifecycleRC([]lifecycleDatabaseName{{accountID: account, name: database, mode: mode}}, create != nil); err != nil {
		return err
	}
	if create == nil {
		return nil
	}
	tableRel, err := getRelFromMoCatalog(c, catalog.MO_TABLES)
	if err != nil {
		return err
	}
	for _, name := range create.BaseTableNames() {
		if _, err := c.lockCatalogName(tableRel, account, []string{database, name}, lock.LockMode_Shared, lock.WaitPolicy_FastFail); err != nil {
			return err
		}
	}
	if err = c.advanceLifecycleAdmissionSnapshot(); err != nil {
		return err
	}
	return c.lockDataBranchLineageOwnerLifecycle()
}

// In-place metadata changes publish under the existing exclusive table lock.
func (c *Compile) checkInplaceGraphDDL(q *plan.AlterTable, rel engine.Relation) error {
	if q.TableDef.GetTableType() != catalog.SystemOrdinaryRel || q.TableDef.GetIsTemporary() {
		return nil
	}
	var rename, changeColumns bool
	for _, a := range q.Actions {
		rename = rename || a.GetAlterName() != nil
		changeColumns = changeColumns || a.GetAlterReplaceDef() != nil || a.GetAlterRenameColumn() != nil
	}
	if !rename && !changeColumns {
		return nil
	}
	var err error
	if c.isLifecycleRC() {
		err = c.advanceLifecycleAdmissionSnapshot()
	} else {
		err = c.lockDataBranchLineageOwnerLifecycle()
	}
	if err != nil {
		return err
	}
	source := rel.GetTableDef(c.proc.Ctx)
	deps, err := c.graphDependents(source)
	if err != nil || len(deps) == 0 {
		return err
	}
	if rename {
		return graphDropError(c, source, deps[0])
	}
	if q.CopyTableDef == nil {
		return moerr.NewInternalError(c.proc.Ctx, "missing ALTER target for graph dependency")
	}
	target := plan2.DeepCopyTableDef(q.CopyTableDef, true)
	target.TblId = source.TblId
	return c.transferGraphDependencies(deps, source, target, nil)
}

func graphDropError(c *Compile, source *plan.TableDef, dep graphDependency) error {
	return moerr.NewInvalidInputf(c.proc.Ctx, "property graph %s depends on table %s", dep.name, source.Name)
}

type graphDependency struct{ id, name, definition string }

// During bootstrap or account teardown the tenant may have no graph catalog.
// A failed read of an installed catalog must still abort the DDL.
func (c *Compile) graphCatalogAbsent(err error, table string) bool {
	if !moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
		return false
	}
	db, dbErr := c.e.Database(c.proc.Ctx, catalog.MO_CATALOG, c.proc.GetTxnOperator())
	if dbErr != nil {
		return false
	}
	exists, probeErr := db.RelationExists(c.proc.Ctx, table, nil)
	return probeErr == nil && !exists
}

func (c *Compile) graphDependents(source *plan.TableDef) ([]graphDependency, error) {
	if source.GetTableType() != catalog.SystemOrdinaryRel || source.IsTemporary {
		return nil, nil
	}
	res, err := c.runSqlWithResult(fmt.Sprintf("select cast(g.graph_id as varchar),g.graph_name,g.definition_version,g.definition from mo_catalog.mo_property_graph_dependencies d join mo_catalog.mo_property_graphs g on g.graph_id=d.graph_id where d.relation_id=%d and g.database_id=%d order by g.graph_name", source.TblId, source.DbId), NoAccountId)
	if c.graphCatalogAbsent(err, catalog.MOPropertyGraphDependencies) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer res.Close()
	var deps []graphDependency
	for _, b := range res.Batches {
		if b.RowCount() == 0 {
			continue
		}
		versions := executor.GetFixedRows[uint32](b.Vecs[2])
		for row := 0; row < b.RowCount(); row++ {
			if versions[row] != plan2.GraphCatalogVersion {
				return nil, moerr.NewNotSupportedf(c.proc.Ctx, "property graph catalog version %d", versions[row])
			}
			deps = append(deps, graphDependency{string(b.Vecs[0].GetBytesAt(row)), string(b.Vecs[1].GetBytesAt(row)), string(b.Vecs[3].GetBytesAt(row))})
		}
	}
	return deps, nil
}

func (c *Compile) checkGraphDrop(table *plan.TableDef) error {
	deps, err := c.graphDependents(table)
	if err == nil && len(deps) > 0 {
		return graphDropError(c, table, deps[0])
	}
	return err
}

func (c *Compile) transferGraphDependencies(deps []graphDependency, source, target *plan.TableDef, copied map[uint64]*plan.ColDef) error {
	for _, dep := range deps {
		payload, err := plan2.RebindGraphRelation(c.proc.Ctx, dep.definition, dep.name, source, target, copied)
		if err != nil {
			return err
		}
		if payload != dep.definition {
			id := sqlquote.String(dep.id)
			// Two concurrent replacements of different graph sources may update
			// the same declaration. Never overwrite another source's new identity.
			res, err := c.runSqlWithResult(fmt.Sprintf("update mo_catalog.mo_property_graphs set definition=%s where graph_id=%s and binary definition=binary %s", sqlquote.String(payload), id, sqlquote.String(dep.definition)), NoAccountId)
			if err != nil {
				return err
			}
			n := res.AffectedRows
			res.Close()
			if n != 1 {
				return moerr.NewTxnNeedRetryWithDefChanged(c.proc.Ctx)
			}
		}
		if source.TblId != target.TblId {
			if err = c.runSql(fmt.Sprintf("insert into mo_catalog.mo_property_graph_dependencies (relation_id,graph_id) values (%d,%s)", target.TblId, sqlquote.String(dep.id))); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *Compile) detachGraphDependencies(source *plan.TableDef) error {
	return c.runSql(fmt.Sprintf("delete from mo_catalog.mo_property_graph_dependencies where relation_id=%d", source.TblId))
}

func (c *Compile) removeDatabaseGraphs(dbID uint64) error {
	res, err := c.runSqlWithResult(fmt.Sprintf("select 1 from mo_catalog.mo_property_graphs where database_id=%d limit 1", dbID), NoAccountId)
	if c.graphCatalogAbsent(err, catalog.MOPropertyGraphs) {
		return nil
	}
	if err != nil {
		return err
	}
	var found bool
	for _, b := range res.Batches {
		found = found || b.RowCount() > 0
	}
	res.Close()
	if !found {
		return nil
	}
	if err = c.runSql(fmt.Sprintf("delete from mo_catalog.mo_property_graph_grants where graph_id in (select graph_id from mo_catalog.mo_property_graphs where database_id=%d)", dbID)); err != nil {
		return err
	}
	if err = c.runSql(fmt.Sprintf("delete from mo_catalog.mo_property_graph_dependencies where graph_id in (select graph_id from mo_catalog.mo_property_graphs where database_id=%d)", dbID)); err != nil {
		return err
	}
	return c.runSql(fmt.Sprintf("delete from mo_catalog.mo_property_graphs where database_id=%d", dbID))
}
