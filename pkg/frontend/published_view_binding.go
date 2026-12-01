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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
)

func publicationAllowsPrivateRelation(kind string) bool {
	return kind == catalog.SystemOrdinaryRel || kind == catalog.SystemViewRel
}

// BindPublishedView is entered only after a published View was resolved as a
// query root or through another admitted View body. The resolver it returns
// has no effect on ordinary name or ID lookups.
func (tcc *TxnCompilerContext) BindPublishedView(obj *plan.ObjectRef, def *plan.TableDef, snapshot *plan.Snapshot, lower int64, inherited *plan.SubscriptionMeta) (*plan.SubscriptionMeta, plan.PublishedViewSource, error) {
	ctx := tcc.GetContext()
	sub := inherited
	if sub == nil {
		var err error
		sub, err = tcc.getCatalogSubscriptionMeta(obj.SubscriptionName, snapshot)
		if err != nil {
			return nil, nil, err
		}
	}
	if sub == nil || sub.AccountId != obj.PubInfo.TenantId || sub.DbName != obj.SchemaName || sub.SubName != obj.SubscriptionName ||
		(inherited == nil && !pubsub.InSubMetaTables(sub, obj.ObjName)) {
		return nil, nil, moerr.NewNoSuchTable(ctx, obj.SubscriptionName, obj.ObjName)
	}
	if sub.Tables == pubsub.TableAll {
		return sub, nil, nil
	}
	refs, err := publicationViewRelationRefs(ctx, def.ViewSql.View, sub.DbName, uint32(sub.AccountId), obj.ObjName, lower, sub.SubName)
	if err != nil {
		return nil, nil, err
	}
	var (
		catalogCtx  context.Context
		catalogExec BackgroundExec
		account     uint32
	)
	type sourceName struct{ database, relation string }
	allowed := make(map[sourceName]bool, len(refs))
	for _, ref := range refs {
		database, relation := normalizeSystemRelationNames(ref.database, ref.relation)
		system := isPublicationSystemDatabase(database)
		if ref.foreign || (!system && database != sub.DbName) {
			return nil, nil, moerr.NewBadView(ctx, obj.SubscriptionName, obj.ObjName)
		}
		key := sourceName{database, relation}
		if _, ok := allowed[key]; ok {
			continue
		}
		if system && !publicationSharedCatalogRelation(database, relation) {
			if catalogExec == nil {
				// A persisted body cannot set its own time travel hint. Probe
				// dependencies at the same data snapshot and logical tenant as
				// the body; root admission above still checks current authority.
				dataCtx, txn, historical := relationReadSnapshot(ctx, tcc.GetTxnHandler().GetTxn(), snapshot)
				account, err = defines.GetAccountId(dataCtx)
				if err != nil {
					return nil, nil, err
				}
				catalogCtx = plan.ViewSchemaCatalogContext(dataCtx)
				var closeExec func()
				catalogExec, closeExec = tcc.openDataCatalogExec(catalogCtx, txn, historical)
				defer closeExec()
			}
			available, err := publicationSystemRelationAvailableToAccount(catalogCtx, catalogExec, database, relation, account)
			if err != nil {
				return nil, nil, err
			}
			if !available {
				return nil, nil, moerr.NewBadView(ctx, obj.SubscriptionName, obj.ObjName)
			}
		}
		allowed[key] = system
	}
	return sub, func(database, name string, snapshot *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, uint32, error) {
		if err := ctx.Err(); err != nil {
			return nil, nil, 0, err
		}
		database, name = normalizeSystemRelationNames(database, name)
		system, ok := allowed[sourceName{database, name}]
		if !ok {
			return nil, nil, 0, moerr.NewNoSuchTable(ctx, database, name)
		}
		sourceSub := sub
		if system {
			// A system database is not a subscription alias; open it in the
			// subscriber domain while retaining the normal shared redirects.
			sourceSub = nil
		}
		var physicalAccount uint32
		ref, table, err := tcc.resolveAdmittedRelation(database, name, snapshot, sourceSub, false, nil, &physicalAccount)
		if err != nil || table == nil {
			return ref, table, 0, err
		}
		if !system && (table.IsTemporary || (!pubsub.InSubMetaTables(sub, name) && !publicationAllowsPrivateRelation(table.TableType))) {
			return nil, nil, 0, moerr.NewNoSuchTable(ctx, database, name)
		}
		if system {
			err = tcc.checkUserRelationIndexAccess(name, ref.ObjName, ref, table, snapshot)
		} else {
			err = checkResolvedIndexRelation(tcc.execCtx, name, ref.ObjName, table.TableType, table.FeatureFlag)
		}
		if err != nil {
			return nil, nil, 0, err
		}
		return ref, table, physicalAccount, nil
	}, nil
}
