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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
)

// PublishedViewSource resolves only references in one persisted View body. It
// must not be used for the root, ID resolution, or catalog plan validation.
// The physical account is the catalog namespace that supplied the object ID,
// not the subscription identity used by the authorization chain.
type PublishedViewSource func(database, name string, snapshot *Snapshot) (obj *ObjectRef, def *TableDef, physicalAccount uint32, err error)

type publishedViewCompiler interface {
	BindPublishedView(*ObjectRef, *TableDef, *Snapshot, int64, *SubscriptionMeta) (*SubscriptionMeta, PublishedViewSource, error)
}

// BindPublishedView preserves the admitted View binding across compiler adapters.
func BindPublishedView(ctx CompilerContext, obj *ObjectRef, def *TableDef, snapshot *Snapshot, lower int64, inherited *SubscriptionMeta) (*SubscriptionMeta, PublishedViewSource, error) {
	if obj.GetPubInfo() == nil || obj.SchemaName == "" || obj.SubscriptionName == "" {
		return nil, nil, moerr.NewInvalidInput(ctx.GetContext(), "subscription View has no resolved publisher identity")
	}
	switch c := ctx.(type) {
	case *viewSchemaCompiler:
		sub, source, err := BindPublishedView(c.CompilerContext, obj, def, snapshot, lower, inherited)
		if source == nil || err != nil {
			return sub, source, err
		}
		return sub, func(database, name string, snapshot *Snapshot) (*ObjectRef, *TableDef, uint32, error) {
			if err := c.state.request.check(); err != nil {
				return nil, nil, 0, err
			}
			c.state.request.benchmark.resolve()
			obj, def, account, err := source(database, name, snapshot)
			if err != nil {
				return nil, nil, 0, err
			}
			obj, def, err = c.recordResolved(obj, def, snapshot, database, name, &account)
			return obj, def, account, err
		}, nil
	case *viewDependencyCaptureContext:
		return BindPublishedView(c.CompilerContext, obj, def, snapshot, lower, inherited)
	case *viewRegenerationContext:
		return BindPublishedView(c.CompilerContext, obj, def, snapshot, lower, inherited)
	case *viewDescriptionDependencyContext:
		sub, source, err := BindPublishedView(c.CompilerContext, obj, def, snapshot, lower, inherited)
		if err != nil || source == nil {
			return sub, source, err
		}
		return sub, func(database, name string, snapshot *Snapshot) (*ObjectRef, *TableDef, uint32, error) {
			obj, def, account, err := source(database, name, snapshot)
			if err == nil && obj != nil && def != nil {
				c.record(obj, def, snapshot)
			}
			return obj, def, account, err
		}, nil
	case publishedViewCompiler:
		return c.BindPublishedView(obj, def, snapshot, lower, inherited)
	}
	// Without the restricted resolver, only a real database-wide subscription
	// can retain the legacy binding path. Never synthesize its member list.
	sub := inherited
	if sub == nil {
		var err error
		sub, err = ctx.GetSubscriptionMeta(obj.SubscriptionName, snapshot)
		if err != nil {
			return nil, nil, err
		}
	}
	if sub == nil || sub.AccountId != obj.PubInfo.TenantId || sub.DbName != obj.SchemaName || sub.SubName != obj.SubscriptionName {
		return nil, nil, moerr.NewNoSuchTable(ctx.GetContext(), obj.SubscriptionName, obj.ObjName)
	}
	if sub.Tables != pubsub.TableAll {
		return nil, nil, moerr.NewNotSupported(ctx.GetContext(), "compiler cannot bind a table-level published view")
	}
	return sub, nil, nil
}
