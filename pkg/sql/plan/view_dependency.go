// Copyright 2021 Matrix Origin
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
	"sort"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// ViewDependency is the catalog identity captured while the authoritative View
// schema is generated. Both IDs and names are retained intentionally: COPY
// replacement keeps the logical identity while changing the physical relation,
// and drop/recreate can change both IDs while preserving the qualified name.
type ViewDependency struct {
	AccountID           uint32    `json:"account_id"`
	DatabaseID          uint64    `json:"database_id"`
	RelationID          uint64    `json:"relation_id"`
	LogicalID           uint64    `json:"logical_id"`
	DatabaseName        string    `json:"database_name"`
	RelationName        string    `json:"relation_name"`
	BindingDatabaseName string    `json:"binding_database_name,omitempty"`
	BindingRelationName string    `json:"binding_relation_name,omitempty"`
	RelationKind        string    `json:"relation_kind"`
	Version             uint32    `json:"version"`
	SubscriptionName    string    `json:"subscription_name,omitempty"`
	PublisherAccount    uint32    `json:"publisher_account,omitempty"`
	Snapshot            *Snapshot `json:"snapshot,omitempty"`
	SnapshotName        string    `json:"snapshot_name,omitempty"`
	LowerCaseTableNames int64     `json:"lower_case_table_names,omitempty"`
}

// ViewDependencyIdentityResolver is optional. The frontend implements it
// because only the resolver owns the subscription/snapshot/system-account
// mapping. Planner-only tests and other contexts use the conservative fallback.
type ViewDependencyIdentityResolver interface {
	ResolveViewDependencyAccount(*ObjectRef, *TableDef, *Snapshot) (uint32, error)
}

type viewDependencyScope interface {
	enterNestedView() error
	leaveNestedView()
	chargeViewColumns(int) error
}

type viewDependencyCaptureContext struct {
	CompilerContext
	depth          int
	expandedViews  int
	boundColumns   int
	metadataBudget bool
	deps           map[string]ViewDependency
	snapshotNames  map[string]string
}

func (c *viewDependencyCaptureContext) unwrapCompilerContext() CompilerContext {
	return c.CompilerContext
}

func newViewDependencyCaptureContext(ctx CompilerContext) *viewDependencyCaptureContext {
	return &viewDependencyCaptureContext{
		CompilerContext: ctx,
		metadataBudget:  true,
		deps:            make(map[string]ViewDependency),
		snapshotNames:   make(map[string]string),
	}
}

func (c *viewDependencyCaptureContext) CheckViewDatabase(name string, snapshot *Snapshot) (bool, error) {
	if checker, ok := c.CompilerContext.(viewDatabaseExistenceChecker); ok {
		return checker.CheckViewDatabase(name, snapshot)
	}
	return c.CompilerContext.DatabaseExists(name, snapshot), nil
}

func (c *viewDependencyCaptureContext) enterNestedView() error {
	if !c.metadataBudget {
		c.depth++
		return nil
	}
	c.expandedViews++
	if c.expandedViews > MaxViewMetadataColumns {
		return moerr.NewInternalError(c.GetContext(), "View metadata exceeds its binding budget")
	}
	c.depth++
	return nil
}

func (c *viewDependencyCaptureContext) chargeViewColumns(count int) error {
	if state, _ := c.GetContext().Value(viewSchemaContextKey{}).(*viewSchemaDerivation); state != nil {
		if err := state.charge(0, count); err != nil {
			return err
		}
	}
	if !c.metadataBudget {
		return nil
	}
	if count > MaxViewMetadataColumns-c.boundColumns {
		return moerr.NewInternalError(c.GetContext(), "View metadata exceeds its column budget")
	}
	c.boundColumns += count
	return nil
}

func (c *viewDependencyCaptureContext) leaveNestedView() {
	if c.depth == 0 {
		panic("unbalanced View dependency capture scope")
	}
	c.depth--
}

// ResolveWithoutTemporaryAlias is a DDL operation; this context binds only View metadata.
func (c *viewDependencyCaptureContext) ResolveWithoutTemporaryAlias(_ string, _ string, _ *Snapshot, borrowOutput *TableResolution) (*ObjectRef, *TableDef, error) {
	borrowOutput.Reset()
	return nil, nil, moerr.NewNotSupported(c.GetContext(), "DDL relation resolution while binding View metadata")
}

// ResolvePersistentRelation resolves a relation that a GRAPH_TABLE in the
// View reads, its graph or one of the graph's base tables, and records it as
// Resolve does. These are persistent: a temporary table of the session with
// the same name does not stand in for them.
func (c *viewDependencyCaptureContext) ResolvePersistentRelation(
	schemaName string,
	tableName string,
	snapshot *Snapshot,
) (*ObjectRef, *TableDef, error) {
	obj, tableDef, err := resolveWithoutTemporaryTable(c.CompilerContext, schemaName, tableName, snapshot)
	if err == nil && c.depth == 0 && obj != nil && tableDef != nil {
		if err = c.record(obj, tableDef, snapshot, schemaName, tableName); err != nil {
			return nil, nil, err
		}
	}
	return obj, tableDef, err
}

func (c *viewDependencyCaptureContext) Resolve(
	schemaName string,
	tableName string,
	snapshot *Snapshot, borrowOutput *TableResolution,
) (*ObjectRef, *TableDef, error) {
	borrowOutput.Reset()
	obj, tableDef, err := c.CompilerContext.Resolve(schemaName, tableName, snapshot, nil)
	if err == nil && c.depth == 0 && obj != nil && tableDef != nil {
		if err = c.record(obj, tableDef, snapshot, schemaName, tableName); err != nil {
			return nil, nil, err
		}
	}
	return obj, tableDef, err
}

func (c *viewDependencyCaptureContext) ResolveById(
	tableID uint64,
	snapshot *Snapshot,
) (*ObjectRef, *TableDef, error) {
	obj, tableDef, err := c.CompilerContext.ResolveById(tableID, snapshot)
	if err == nil && c.depth == 0 && obj != nil && tableDef != nil {
		if err = c.record(obj, tableDef, snapshot, obj.SchemaName, obj.ObjName); err != nil {
			return nil, nil, err
		}
	}
	return obj, tableDef, err
}

func (c *viewDependencyCaptureContext) ResolveSnapshotWithSnapshotName(
	snapshotName string,
) (*Snapshot, error) {
	snapshot, err := c.CompilerContext.ResolveSnapshotWithSnapshotName(snapshotName)
	if err == nil && snapshot != nil {
		c.snapshotNames[snapshot.String()] = snapshotName
	}
	return snapshot, err
}

func (c *viewDependencyCaptureContext) record(
	obj *ObjectRef,
	tableDef *TableDef,
	snapshot *Snapshot,
	bindingDatabaseName string,
	bindingRelationName string,
) error {
	accountID, err := c.GetAccountId()
	if err != nil {
		return err
	}
	if resolver, ok := c.CompilerContext.(ViewDependencyIdentityResolver); ok {
		accountID, err = resolver.ResolveViewDependencyAccount(obj, tableDef, snapshot)
		if err != nil {
			return err
		}
	} else if obj.PubInfo != nil {
		accountID = uint32(obj.PubInfo.TenantId)
	} else if snapshot != nil && snapshot.Tenant != nil {
		accountID = snapshot.Tenant.TenantID
	}

	c.recordWithAccount(obj, tableDef, snapshot, bindingDatabaseName, bindingRelationName, accountID)
	return nil
}

func (c *viewDependencyCaptureContext) recordWithAccount(
	obj *ObjectRef, tableDef *TableDef, snapshot *Snapshot,
	bindingDatabaseName, bindingRelationName string, accountID uint32,
) {
	databaseName := obj.SchemaName
	if databaseName == "" {
		databaseName = tableDef.DbName
	}
	relationName := obj.ObjName
	if relationName == "" {
		relationName = tableDef.Name
	}
	if bindingDatabaseName == "" {
		bindingDatabaseName = c.DefaultDatabase()
	}
	if bindingRelationName == "" {
		bindingRelationName = relationName
	}
	dependency := ViewDependency{
		AccountID:           accountID,
		DatabaseID:          tableDef.DbId,
		RelationID:          tableDef.TblId,
		LogicalID:           tableDef.LogicalId,
		DatabaseName:        databaseName,
		RelationName:        relationName,
		BindingDatabaseName: bindingDatabaseName,
		BindingRelationName: bindingRelationName,
		RelationKind:        tableDef.TableType,
		Version:             tableDef.Version,
		SubscriptionName:    obj.SubscriptionName,
		Snapshot:            DeepCopySnapshot(snapshot),
		LowerCaseTableNames: c.GetLowerCaseTableNames(),
	}
	if snapshot != nil {
		dependency.SnapshotName = c.snapshotNames[snapshot.String()]
	}
	if obj.PubInfo != nil {
		dependency.PublisherAccount = uint32(obj.PubInfo.TenantId)
	}

	key := viewDependencyKey(dependency)
	c.deps[key] = dependency
}

func (c *viewDependencyCaptureContext) dependencies() []ViewDependency {
	dependencies := make([]ViewDependency, 0, len(c.deps))
	for _, dependency := range c.deps {
		dependencies = append(dependencies, dependency)
	}
	sort.Slice(dependencies, func(i, j int) bool {
		return viewDependencyKey(dependencies[i]) < viewDependencyKey(dependencies[j])
	})
	return dependencies
}

func viewDependencyKey(dependency ViewDependency) string {
	bindingDatabaseName := dependency.BindingDatabaseName
	bindingRelationName := dependency.BindingRelationName
	databaseName := dependency.DatabaseName
	relationName := dependency.RelationName
	if dependency.LowerCaseTableNames != 0 {
		bindingDatabaseName = strings.ToLower(bindingDatabaseName)
		bindingRelationName = strings.ToLower(bindingRelationName)
		databaseName = strings.ToLower(databaseName)
		relationName = strings.ToLower(relationName)
	}
	snapshotIdentity := dependency.SnapshotName
	if dependency.Snapshot != nil {
		snapshotIdentity += "\x00" + dependency.Snapshot.String()
	}
	return strings.Join([]string{
		strconv.FormatUint(uint64(dependency.AccountID), 10),
		strconv.FormatUint(dependency.DatabaseID, 10),
		strconv.FormatUint(dependency.RelationID, 10),
		databaseName,
		relationName,
		bindingDatabaseName,
		bindingRelationName,
		dependency.SubscriptionName,
		snapshotIdentity,
	}, "\x00")
}
