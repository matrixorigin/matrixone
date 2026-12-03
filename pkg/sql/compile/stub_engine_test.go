// Copyright 2023 Matrix Origin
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
	"context"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

type stubEngine struct {
	engine.Engine
	dbs        map[string]*stubDatabase
	dbErr      error
	databaseFn func(context.Context, string, client.TxnOperator) (engine.Database, error)
	relsById   map[uint64]*stubRelation
	relDbNames map[uint64]string
	relByIdErr error
}

func (e *stubEngine) GetRelationById(ctx context.Context, op client.TxnOperator, tableId uint64) (string, string, engine.Relation, error) {
	if e.relByIdErr != nil {
		return "", "", nil, e.relByIdErr
	}
	if rel, ok := e.relsById[tableId]; ok {
		return e.relDbNames[tableId], rel.name, rel, nil
	}
	return "", "", nil, moerr.NewNoSuchTable(ctx, "", "relation by id")
}

func newStubEngine() *stubEngine {
	e := &stubEngine{dbs: make(map[string]*stubDatabase)}
	// Setup MO_CATALOG
	cat := newStubDatabase(catalog.MO_CATALOG)
	cat.rels[catalog.MO_DATABASE] = newStubRelation(catalog.MO_DATABASE)
	cat.rels[catalog.MO_TABLES] = newStubRelation(catalog.MO_TABLES)
	e.dbs[catalog.MO_CATALOG] = cat
	return e
}

func (e *stubEngine) Database(ctx context.Context, name string, op client.TxnOperator) (engine.Database, error) {
	if e.databaseFn != nil {
		return e.databaseFn(ctx, name, op)
	}
	if e.dbErr != nil {
		return nil, e.dbErr
	}
	if db, ok := e.dbs[name]; ok {
		return db, nil
	}
	return nil, moerr.NewBadDB(ctx, name)
}

func (e *stubEngine) AllocateIDByKey(ctx context.Context, key string) (uint64, error) {
	return 1, nil
}

type stubDatabase struct {
	engine.Database
	name         string
	rels         map[string]*stubRelation
	createErr    error
	deleteErr    error
	createCtx    context.Context
	relExistsErr error
}

func newStubDatabase(name string) *stubDatabase {
	return &stubDatabase{name: name, rels: make(map[string]*stubRelation)}
}

func (db *stubDatabase) Relation(ctx context.Context, name string, op any) (engine.Relation, error) {
	if rel, ok := db.rels[name]; ok {
		return rel, nil
	}
	return nil, moerr.NewNoSuchTable(ctx, db.name, name)
}

func (db *stubDatabase) RelationExists(ctx context.Context, name string, op any) (bool, error) {
	if db.relExistsErr != nil {
		return false, db.relExistsErr
	}
	_, ok := db.rels[name]
	return ok, nil
}

func (db *stubDatabase) Relations(_ context.Context) ([]string, error) {
	names := make([]string, 0, len(db.rels))
	for name := range db.rels {
		names = append(names, name)
	}
	slices.Sort(names)
	return names, nil
}

func (db *stubDatabase) Create(ctx context.Context, name string, defs []engine.TableDef) error {
	db.createCtx = ctx
	if db.createErr != nil {
		return db.createErr
	}
	db.rels[name] = newStubRelation(name)
	return nil
}

func (db *stubDatabase) Delete(_ context.Context, name string) error {
	if db.deleteErr != nil {
		return db.deleteErr
	}
	delete(db.rels, name)
	return nil
}

func (db *stubDatabase) GetDatabaseId(ctx context.Context) string {
	return "1"
}

type stubRelation struct {
	engine.Relation
	name                  string
	tombstones            engine.Tombstoner
	collectTombstonesErr  error
	collectTombstonesCall int
	tableID               uint64
	tableDef              *plan.TableDef
	defs                  []engine.TableDef
	copyDef               *plan.TableDef
	updateConstraint      func(context.Context, *engine.ConstraintDef) error
}

func newStubRelation(name string) *stubRelation {
	return &stubRelation{name: name}
}

func (r *stubRelation) GetTableID(ctx context.Context) uint64 {
	if r.tableID != 0 {
		return r.tableID
	}
	return 1
}

func (r *stubRelation) GetTableIdentity() defines.TableIdentity {
	if id := r.tableDef.GetLogicalId(); id != 0 {
		return defines.TableIdentity{LogicalID: id}
	}
	return defines.TableIdentity{LogicalID: r.tableID}
}

func (r *stubRelation) GetPrimaryKeys(ctx context.Context) ([]*engine.Attribute, error) {
	return nil, nil
}

func (r *stubRelation) TableDefs(ctx context.Context) ([]engine.TableDef, error) {
	return r.defs, nil
}

func (r *stubRelation) CopyTableDef(ctx context.Context) *plan.TableDef {
	return r.copyDef
}

func (r *stubRelation) UpdateConstraint(ctx context.Context, ct *engine.ConstraintDef) error {
	if r.updateConstraint != nil {
		return r.updateConstraint(ctx, ct)
	}
	return nil
}

func (r *stubRelation) GetTableDef(ctx context.Context) *plan.TableDef {
	if r.tableDef != nil {
		return r.tableDef
	}
	return &plan.TableDef{}
}

func (r *stubRelation) CollectTombstones(
	ctx context.Context,
	txnOffset int,
	policy engine.TombstoneCollectPolicy,
) (engine.Tombstoner, error) {
	r.collectTombstonesCall++
	if r.collectTombstonesErr != nil {
		return nil, r.collectTombstonesErr
	}
	return r.tombstones, nil
}
