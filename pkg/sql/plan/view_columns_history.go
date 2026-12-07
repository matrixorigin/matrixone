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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
)

func (builder *QueryBuilder) metadataViewColumnsSQL(schema, table, definition string, snapshot *Snapshot) (string, error) {
	definition, err := builder.historicalViewColumnsSQL(schema, table, definition, snapshot)
	if err != nil || !strings.EqualFold(schema, "information_schema") || !strings.EqualFold(table, "columns") {
		return definition, err
	}
	derived := HasViewMetadataRequest(builder.GetContext())
	if !derived {
		if probe := viewSchemaModeProbe(builder.GetContext()); probe != nil {
			isDerived, probeErr := probe(builder.GetContext())
			if probeErr != nil {
				return "", probeErr
			}
			if isDerived {
				return "", ErrViewMetadataSwitchToDerived
			}
		}
	}
	if IsSnapshotValid(snapshot) && snapshot.Tenant != nil && snapshot.ExtraInfo != nil &&
		snapshot.ExtraInfo.Level == tree.SNAPSHOTLEVELACCOUNT.String() {
		caller, err := builder.compCtx.GetAccountId()
		if err != nil {
			return "", err
		}
		if snapshot.Tenant.TenantID != caller {
			if caller != catalog.System_Account || snapshot.ExtraInfo.ObjId != uint64(snapshot.Tenant.TenantID) {
				return "", moerr.NewInvalidInput(builder.GetContext(), "cross-account snapshot metadata requires the system account and matching snapshot scope")
			}
			adapted, ok := sysview.SnapshotColumnsDDL(definition, snapshot.Tenant.TenantID, derived)
			if !ok {
				return "", moerr.NewNotSupported(builder.GetContext(), "unsupported cross-account information_schema.COLUMNS definition")
			}
			if !derived {
				adapted = subscriptionViewCandidateSQL(adapted)
			}
			return adapted, nil
		}
	}
	if !derived {
		return subscriptionViewCandidateSQL(definition), nil
	}
	adapted, ok := sysview.ViewMetadataColumnsDDL(definition)
	if !ok {
		return "", moerr.NewNotSupported(builder.GetContext(), "unsupported derived information_schema.COLUMNS definition")
	}
	return adapted, nil
}

// subscriptionViewCandidateSQL supplies the alias and name already admitted by
// COLUMNS' candidate query. Leave the persisted template and its projection intact.
func subscriptionViewCandidateSQL(definition string) string {
	return strings.ReplaceAll(definition,
		"mo_subscription_view_columns(mt.publisher_account_id, mt.rel_id)",
		"mo_subscription_view_columns(mt.reldatabase, mt.relname, mt.publisher_account_id, mt.rel_id)")
}

// historicalViewColumnsSQL adapts a historical system template only after the
// tenant's current COLUMNS view has migrated to the existing on-demand format.
// It neither persists SQL nor changes the snapshot used to bind user objects.
// This is not activation of the broader v2 View metadata contract.
func (builder *QueryBuilder) historicalViewColumnsSQL(
	schema, table, definition string, snapshot *Snapshot,
) (string, error) {
	if !IsSnapshotValid(snapshot) || !strings.EqualFold(schema, "information_schema") ||
		!strings.EqualFold(table, "columns") || sysview.IsCurrentInformationSchemaColumnsDDL(definition) {
		return definition, nil
	}

	ctx := builder.compCtx
	account, err := ctx.GetAccountId()
	if err != nil {
		return "", err
	}
	crossAccount := snapshot.Tenant != nil && snapshot.Tenant.TenantID != account
	if crossAccount {
		previous := ctx.GetContext()
		ctx.SetContext(defines.AttachAccountId(previous, snapshot.Tenant.TenantID))
		defer ctx.SetContext(previous)
	}
	// Only the implementation/migration gate is current. All relations in the
	// adapted SQL will still be bound through the caller's historical snapshot.
	currentRef, currentDef, err := ctx.Resolve("information_schema", "columns", nil, nil)
	if err != nil {
		return "", err
	}
	if currentDef == nil || currentDef.ViewSql == nil {
		return "", moerr.NewNotSupported(builder.GetContext(), "current information_schema.COLUMNS migration gate is unavailable")
	}
	if dependency := prepareSchemaRefWithSnapshot(currentRef, currentDef, nil); dependency != nil {
		if crossAccount {
			// This has no subscriber-local name. Cache reuse must rebind instead
			// of resolving the gate in the caller's account.
			dependency.PubInfo = &planpb.PubInfo{TenantId: int32(snapshot.Tenant.TenantID)}
		}
		builder.qry.CatalogDependencies = appendPrepareSchemas(builder.qry.CatalogDependencies, dependency)
	}
	var current ViewData
	if err := json.Unmarshal([]byte(currentDef.ViewSql.View), &current); err != nil {
		return "", err
	}
	if !sysview.IsInformationSchemaColumnsMigrationDDL(current.Stmt) {
		return definition, nil
	}
	if err := RequirePersistedProtocolVersion(builder.GetContext(), ctx.GetProcess(), defines.MORPCVersion100); err != nil {
		return "", err
	}
	adapted, ok := sysview.AdaptLegacyInformationSchemaColumnsDDL(definition)
	if !ok {
		return "", moerr.NewNotSupported(builder.GetContext(), "unsupported historical information_schema.COLUMNS definition")
	}
	return adapted, nil
}
