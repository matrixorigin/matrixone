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

package plan

import (
	"encoding/hex"
	"fmt"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

const MaxViewMetadataColumns = 4096

// viewDescriptionDependencyContext records every relation resolved while
// regenerating the View (including sources of nested Views). The resulting
// VALUES plan has no scan nodes from which PREPARE could infer dependencies.
type viewDescriptionDependencyContext struct {
	CompilerContext
	refs               []*ObjectRef
	dependsOnUdf       bool
	publisherBinding   bool
	publisherAccountID uint32
}

// Keep the definition-database UDF lookup contract when wrapping the isolated
// binder to record dependencies for DESC/SHOW. Embedding CompilerContext alone
// would hide this optional interface and fall back to the caller's database.
func (c *viewDescriptionDependencyContext) ResolveViewUdf(
	name string, args []*Expr, database string,
) (*function.Udf, error) {
	var udf *function.Udf
	var err error
	if resolver, ok := c.CompilerContext.(ViewUdfResolver); ok {
		udf, err = resolver.ResolveViewUdf(name, args, database)
	} else {
		udf, err = c.CompilerContext.ResolveUdf(name, args)
	}
	if err == nil && udf != nil {
		c.dependsOnUdf = true
	}
	return udf, err
}

func (c *viewDescriptionDependencyContext) record(obj *ObjectRef, def *TableDef, snapshot *Snapshot) {
	ref := prepareSchemaRefWithSnapshot(obj, def, snapshot)
	// The isolated subscription binder runs as the publisher. Its source
	// ObjectRefs need that account identity on the subscriber's prepared plan;
	// otherwise validation incorrectly looks in the subscriber's catalog.
	if c.publisherBinding && ref.PubInfo == nil &&
		!slices.Contains(catalog.SystemDatabases, strings.ToLower(ref.SchemaName)) {
		ref.PubInfo = &planpb.PubInfo{TenantId: int32(c.publisherAccountID)}
	}
	c.refs = appendPrepareSchemas(c.refs, ref)
}

// ResolveWithoutTemporaryAlias is a DDL operation; this context binds only View metadata.
func (c *viewDescriptionDependencyContext) ResolveWithoutTemporaryAlias(_ string, _ string, _ *Snapshot, borrowOutput *TableResolution) (*ObjectRef, *TableDef, error) {
	borrowOutput.Reset()
	return nil, nil, moerr.NewNotSupported(c.GetContext(), "DDL relation resolution while binding View metadata")
}

// ResolvePersistentRelation resolves a persistent relation that a GRAPH_TABLE
// in the View reads, and records it as Resolve does.
func (c *viewDescriptionDependencyContext) ResolvePersistentRelation(db, name string, snapshot *Snapshot) (*ObjectRef, *TableDef, error) {
	obj, def, err := resolveWithoutTemporaryTable(c.CompilerContext, db, name, snapshot)
	if err == nil && obj != nil && def != nil {
		c.record(obj, def, snapshot)
	}
	return obj, def, err
}

func (c *viewDescriptionDependencyContext) Resolve(db, name string, snapshot *Snapshot, borrowOutput *TableResolution) (*ObjectRef, *TableDef, error) {
	borrowOutput.Reset()
	obj, def, err := c.CompilerContext.Resolve(db, name, snapshot, nil)
	if err == nil && obj != nil && def != nil {
		c.record(obj, def, snapshot)
	}
	return obj, def, err
}

func (c *viewDescriptionDependencyContext) ResolveById(id uint64, snapshot *Snapshot) (*ObjectRef, *TableDef, error) {
	obj, def, err := c.CompilerContext.ResolveById(id, snapshot)
	if err == nil && obj != nil && def != nil {
		c.record(obj, def, snapshot)
	}
	return obj, def, err
}

func (c *viewDescriptionDependencyContext) ResolveViewDependencyAccount(
	obj *ObjectRef, def *TableDef, snapshot *Snapshot,
) (uint32, error) {
	if resolver, ok := c.CompilerContext.(ViewDependencyIdentityResolver); ok {
		return resolver.ResolveViewDependencyAccount(obj, def, snapshot)
	}
	accountID, err := c.GetAccountId()
	if obj.PubInfo != nil {
		accountID = uint32(obj.PubInfo.TenantId)
	} else if snapshot != nil && snapshot.Tenant != nil {
		accountID = snapshot.Tenant.TenantID
	}
	return accountID, err
}

// describeViewForMetadata owns the isolated binding used by SHOW consumers.
// Columns and their complete dependency evidence must travel together: callers
// may embed the description in a reusable plan without retaining source scans.
func describeViewForMetadata(
	ctx CompilerContext, def *TableDef, obj *ObjectRef, accountID uint32,
) ([]*ColDef, []*ObjectRef, bool, error) {
	if HasViewMetadataRequest(ctx.GetContext()) {
		if obj == nil {
			return nil, nil, false, moerr.NewInternalError(ctx.GetContext(), "View metadata target has no identity")
		}
		database := obj.SchemaName
		if obj.SubscriptionName != "" {
			database = obj.SubscriptionName
		}
		result, err := DescribeViewMetadata(ctx.GetContext(), database, obj.ObjName, ctx.GetSnapshot())
		if err != nil {
			return nil, nil, false, err
		}
		defer result.Release()
		columns, err := result.Columns()
		if err != nil {
			return nil, nil, false, err
		}
		dependencies, err := result.Dependencies()
		if err != nil {
			return nil, nil, false, err
		}
		caller, err := ctx.GetAccountId()
		if err != nil {
			return nil, nil, false, err
		}
		// S2 captures relation evidence, not function versions. Conservatively
		// use the existing SHOW rebind flag until that evidence is available:
		// a VALUES plan must not survive an untracked function replacement.
		return columns, viewMetadataDependencyRefs(dependencies, caller), true, nil
	}
	return bindViewForMetadata(ctx, def, obj, accountID, nil, false)
}

// SHOW CREATE must check casts before folding. Cached output columns do not
// reveal casts in predicates or the original operand types.
func bindViewForMetadata(
	ctx CompilerContext, def *TableDef, obj *ObjectRef, accountID uint32, snapshot *Snapshot, checkDateCastReplay bool,
) ([]*ColDef, []*ObjectRef, bool, error) {
	if provider, ok := ctx.(ViewDescriptionContextProvider); ok {
		child, cleanup, err := provider.NewViewDescriptionCompilerContext(ctx.GetContext())
		if err != nil {
			return nil, nil, false, err
		}
		defer cleanup()
		child.SetQueryingSubscription(nil)
		ctx = child
	} else if obj.GetPubInfo() != nil {
		return nil, nil, false, moerr.NewNotSupported(ctx.GetContext(), "subscription View description requires an isolated binding context")
	}
	if snapshot != nil {
		defer ctx.SetSnapshot(ctx.GetSnapshot())
		ctx.SetSnapshot(snapshot)
	}
	dependencies := &viewDescriptionDependencyContext{CompilerContext: ctx}
	dependencies.publisherBinding = obj.GetPubInfo() != nil
	dependencies.publisherAccountID = accountID
	cols, err := describePersistedViewColumns(dependencies, def.ViewSql.View, obj, def, checkDateCastReplay)
	if err != nil {
		return nil, nil, false, err
	}
	if len(cols) > MaxViewMetadataColumns {
		return nil, nil, false, moerr.NewInternalError(ctx.GetContext(), "View metadata exceeds its column budget")
	}
	if len(cols) == 0 {
		return nil, nil, false, moerr.NewInternalError(ctx.GetContext(), "View has no output columns")
	}
	return cols, dependencies.refs, dependencies.dependsOnUdf, nil
}

// viewDescriptionRelation returns the column row source used by SHOW's existing
// formatting and filtering expressions. No rows are read from the persisted
// View column snapshot, and no generated definition is written back.
func viewDescriptionRelation(
	ctx CompilerContext, def *TableDef, obj *ObjectRef, accountID uint32, databaseName, viewName string,
) (string, []*ColDef, []*ObjectRef, bool, error) {
	cols, dependencies, dependsOnUdf, err := describeViewForMetadata(ctx, def, obj, accountID)
	if err != nil {
		return "", nil, nil, false, err
	}
	relation, err := metadataDescriptionRelation(ctx, def.TblId, cols, accountID, databaseName, viewName)
	return relation, cols, dependencies, dependsOnUdf, err
}

func metadataDescriptionRelation(ctx CompilerContext, relationID uint64, cols []*ColDef, accountID uint32, databaseName, relationName string) (string, error) {
	rows := make([]string, 0, len(cols))
	for i, col := range cols {
		if err := ctx.GetContext().Err(); err != nil {
			return "", err
		}
		typ := MakeTypeByPlan2Type(col.Typ)
		typeBytes, err := types.Encode(&typ)
		if err != nil {
			return "", err
		}
		defaultDef := col.Default
		if defaultDef == nil {
			defaultDef = &planpb.Default{NullAbility: !col.Typ.NotNullable}
		}
		defaultBytes, err := types.Encode(defaultDef)
		if err != nil {
			return "", err
		}
		notNull := 0
		if col.Typ.NotNullable {
			notNull = 1
		}
		rows = append(rows, fmt.Sprintf(
			"row(%d,%d,%s,%s,%s,%d,unhex('%s'),%s,%d,unhex('%s'),0,0,0,cast(null as varchar),'')",
			accountID, relationID, formatStrLit(databaseName), formatStrLit(relationName),
			formatStrLit(col.GetOriginCaseName()), i+1, hex.EncodeToString(typeBytes), formatStrLit(col.Typ.Enumvalues), notNull,
			hex.EncodeToString(defaultBytes)))
	}
	return "(select * from (values " + strings.Join(rows, ",") + ") as view_columns(" +
		"account_id,att_relname_id,att_database,att_relname,attname,attnum,atttyp,attr_enum,attnotnull," +
		"att_default,att_is_hidden,att_is_auto_increment,attr_has_generated,attr_generated,att_comment))", nil
}
