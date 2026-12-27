// Copyright 2026 Matrix Origin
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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// restoreCompletion describes the objects already restored by a snapshot or
// PITR worker. Only the worker knows whether it replaced a database whose
// publications need replay. A skipped database keeps its live publications,
// and restoring a subscription by PITR can recreate it without replay.
type restoreCompletion struct {
	level                        tree.RestoreLevel
	name                         string
	ts                           int64
	fromSnapshot                 bool
	sourceAccount, targetAccount uint32

	database       string
	replayDatabase bool
	accountPubs    []*pubsub.PubInfo
	views          map[string]*tableInfo
	privileges     *partialRestorePrivileges
}

// finish runs inside the object transaction, after FK tables and views have
// their final identities. Return the first failure to the transaction owner.
func (r restoreCompletion) finish(ctx context.Context, ses *Session, bh BackgroundExec) error {
	// Replaying publications before verification must take exclusive
	// admission up front if an evolved table would require an upgrade.
	pubCtx := ctx
	if compile.SchemaEvolutionDeferredBatchFromContext(ctx).HasEvolvedTables() {
		pubCtx = withSchemaEvolutionExclusiveAdmission(ctx)
	}
	if r.level == tree.RESTORELEVELDATABASE && r.replayDatabase {
		if err := r.replayDatabasePublications(pubCtx, ses.GetService(), bh); err != nil {
			return err
		}
	}

	// A single table must pass verification before its live query bindings
	// change. Larger restores need their historical publications in place
	// before coverage is checked.
	if r.level == tree.RESTORELEVELTABLE {
		if err := verifyRestoredSchema(ctx, ses, bh); err != nil {
			return err
		}
	}
	if err := rebindTableQueryPublicationsAfterRestore(ctx, bh); err != nil {
		return err
	}
	if r.level == tree.RESTORELEVELACCOUNT {
		if err := createPubs(pubCtx, ses.GetService(), bh, r.name, r.ts, r.accountPubs, publicationOmittedViews(r.views)); err != nil {
			return err
		}
	}
	if r.level != tree.RESTORELEVELTABLE {
		if err := verifyRestoredSchema(ctx, ses, bh); err != nil {
			return err
		}
	}

	// Catalog identities may depend on any of the restored objects. Partial
	// restores instead rebind only their captured object privileges.
	if r.level == tree.RESTORELEVELACCOUNT {
		if err := restoreSystemCatalogsAfterObjects(ctx, ses.GetService(), bh, r.ts, r.sourceAccount, r.targetAccount); err != nil {
			return err
		}
		if err := reconcileAccountViewMetadata(ctx, ses, bh, r.targetAccount); err != nil {
			return err
		}
		if r.fromSnapshot && r.targetAccount == catalog.System_Account {
			return seedMissingViewMetadataAfterCatalogReset(ctx, ses, bh)
		}
	}
	if r.privileges != nil {
		return r.privileges.rebind(ctx, bh)
	}
	return nil
}

func (r restoreCompletion) replayDatabasePublications(ctx context.Context, sid string, bh BackgroundExec) error {
	omitted := publicationOmittedViews(r.views)
	if r.fromSnapshot {
		return recreatePublicationsAfterDbRestoreTS(ctx, sid, bh, r.level, r.database, r.sourceAccount, r.targetAccount, r.ts, omitted)
	}
	return createPubByPitr(ctx, sid, bh, r.name, r.database, r.targetAccount, r.ts, omitted)
}

// Nested clones append to the enclosing transaction's batch. Only the
// outermost restore verifies it, with the same executor and catalog locks.
func verifyRestoredSchema(ctx context.Context, ses *Session, bh BackgroundExec) error {
	batch := compile.SchemaEvolutionDeferredBatchFromContext(ctx)
	return flushSchemaEvolutionDeferredBatch(ctx, bh, batch, parserLowerCaseTableNames(ses))
}
