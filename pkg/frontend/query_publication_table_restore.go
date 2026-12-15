// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"context"
	"encoding/hex"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

type tableQueryPublicationRestoreKey struct{}

type tableQueryPublicationRestore struct {
	account         uint32
	database, table string
	compiler        *TxnCompilerContext
	candidates      []tableQueryPublicationRestoreCandidate
	clonedID        uint64
}

type tableQueryPublicationRestoreCandidate struct {
	pub            *pubsub.PubInfo
	frozen, before *pubsub.QueryPublicationDefinition
	sourceIndex    int
	origin         *pubsub.QueryPublicationRestoreOrigin
}

// The outer restore has already taken the SNAPSHOT and view lifecycle gates.
// The exclusive database name key also blocks publication creation and pins
// all current sources until the clone and publication update commit together.
func prepareTableQueryPublicationRestore(ctx context.Context, ses *Session, bh BackgroundExec,
	source, target uint32, database, table string, ts int64,
) (context.Context, error) {
	back, ok := bh.(*backExec)
	if !ok || source != target || needSkipDb(database) {
		return ctx, nil
	}
	owner := defines.AttachAccountId(ctx, target)
	scope, raw := publicationCatalogColumns(owner, bh, 0)
	catalogAvailable, err := tableQueryPublicationRestoreCatalogAvailable(owner, scope, raw, 0)
	if err != nil || !catalogAvailable {
		return ctx, err
	}
	if err := lockDatabaseCatalogRow(owner, ses, bh, target, database, lock.LockMode_Exclusive); err != nil {
		return ctx, err
	}
	pubs, err := getPubInfosByDbname(owner, bh, database)
	if err != nil {
		return ctx, err
	}
	slices.SortFunc(pubs, func(a, b *pubsub.PubInfo) int { return strings.Compare(a.PubName, b.PubName) })
	compiler := InitTxnCompilerContext(database)
	compiler.SetExecCtx(&ExecCtx{reqCtx: owner, ses: back.backSes})
	pending := &tableQueryPublicationRestore{account: target, database: database, table: table, compiler: compiler}
	historical := &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: ts}}
	for _, pub := range pubs {
		if !pub.IsQuery() || pub.InvalidScope || pub.PubAccountId != target || pub.DbName != database {
			continue
		}
		frozen, err := pubsub.DecodeQueryPublication(pub.QueryDefinition)
		if err != nil || frozen.Unavailable {
			continue
		}
		index := slices.IndexFunc(frozen.Sources, func(source pubsub.QueryPublicationSource) bool { return source.Name == table })
		if index < 0 {
			continue
		}
		before, beforeExtra, err := pending.bind(pub, frozen, nil)
		if err != nil {
			return ctx, err
		}
		if before == nil || !plan2.QueryPublicationContractMatches(frozen, before, true) {
			continue
		}
		previous, historicalExtra, err := pending.bind(pub, frozen, historical)
		if err != nil {
			return ctx, err
		}
		if previous == nil || !plan2.QueryPublicationContractMatches(frozen, previous, false) || !unchangedTableQueryPublicationSources(before, previous, index) {
			continue
		}
		priorSource := previous.Sources[index]
		if !matchesTableQueryPublicationHistory(frozen.Sources[index], before.Sources[index], priorSource) &&
			!matchesTableQueryPublicationCopyHistory(frozen.Sources[index], before.Sources[index], priorSource, beforeExtra, historicalExtra) {
			earlier, err := readTableQueryPublicationDefinitionAtTS(owner, bh, pub, ts)
			if err != nil {
				return ctx, err
			}
			if !matchesEarlierTableQueryPublication(frozen, index, priorSource, earlier) {
				continue
			}
		}
		origin := frozen.Sources[index].RestoreOrigin
		if origin == nil {
			origin = tableQueryPublicationOriginWithCopyIdentity(priorSource, historicalExtra)
		}
		pending.candidates = append(pending.candidates, tableQueryPublicationRestoreCandidate{pub, frozen, before, index, origin})
	}
	if len(pending.candidates) == 0 {
		return ctx, nil
	}
	return context.WithValue(ctx, tableQueryPublicationRestoreKey{}, pending), nil
}

// Resolve only the restored table historically. Every other JOIN source is
// evaluated exactly as it will be when subscribers query the restored table.
type tableQueryPublicationRestoreCompiler struct {
	*TxnCompilerContext
	table       string
	historical  *plan.Snapshot
	sourceErr   error
	sourceExtra *api.SchemaExtra
}

func (c *tableQueryPublicationRestoreCompiler) ResolveQueryPublicationSource(meta *plan.SubscriptionMeta, name string, _ *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, error) {
	var snapshot *plan.Snapshot
	if name == c.table {
		snapshot = c.historical
	}
	obj, table, relation, err := c.TxnCompilerContext.resolveQueryPublicationSource(meta, name, snapshot)
	if err != nil && !missingTableQueryPublicationRestoreSource(c.GetContext(), meta.DbName, name, err) {
		c.sourceErr = err
	}
	if err == nil && name == c.table {
		c.sourceExtra = relation.GetExtraInfo()
	}
	return obj, table, err
}

func missingTableQueryPublicationRestoreSource(ctx context.Context, database, table string, err error) bool {
	switch {
	case moerr.IsMoErrCode(err, moerr.OkExpectedEOB), moerr.IsMoErrCode(err, moerr.ErrBadDB):
		return true
	case moerr.IsMoErrCode(err, moerr.ErrNoSuchTable):
		return err.Error() == moerr.NewNoSuchTable(ctx, database, table).Error()
	case moerr.IsMoErrCode(err, moerr.ErrInvalidInput):
		return err.Error() == moerr.NewInvalidInput(ctx, "query publication database identity changed").Error()
	default:
		return false
	}
}

func (p *tableQueryPublicationRestore) bind(pub *pubsub.PubInfo, frozen *pubsub.QueryPublicationDefinition, snapshot *plan.Snapshot) (*pubsub.QueryPublicationDefinition, *api.SchemaExtra, error) {
	ctx := p.compiler.GetContext()
	stmt, err := plan2.ParseQueryPublicationSelect(ctx, frozen)
	if err != nil {
		return nil, nil, CancelCheck(ctx)
	}
	defer stmt.Free()
	compiler := &tableQueryPublicationRestoreCompiler{TxnCompilerContext: p.compiler, table: p.table, historical: snapshot}
	meta := &plan.SubscriptionMeta{DbName: p.database, AccountId: int32(p.account), QueryDatabaseId: pub.DbId}
	bound, err := plan2.RebindQueryPublicationDefinition(compiler, stmt, meta, nil, frozen)
	bound, err = tableQueryPublicationRestoreBindResult(ctx, bound, err, compiler.sourceErr)
	return bound, compiler.sourceExtra, err
}

func tableQueryPublicationRestoreBindResult(ctx context.Context, bound *pubsub.QueryPublicationDefinition, bindErr, sourceErr error) (*pubsub.QueryPublicationDefinition, error) {
	// Binding may translate a storage error into a SQL name resolution error.
	if sourceErr != nil {
		return nil, sourceErr
	}
	if bindErr == nil {
		return bound, nil
	}
	if err := CancelCheck(ctx); err != nil {
		return nil, err
	}
	switch {
	case moerr.IsMoErrCode(bindErr, moerr.OkExpectedEOB), moerr.IsMoErrCode(bindErr, moerr.ErrBadDB),
		moerr.IsMoErrCode(bindErr, moerr.ErrNoSuchTable), moerr.IsMoErrCode(bindErr, moerr.ErrBadFieldError),
		moerr.IsMoErrCode(bindErr, moerr.ErrInvalidInput), moerr.IsMoErrCode(bindErr, moerr.ErrNotSupported):
		return nil, nil
	default:
		return nil, bindErr
	}
}

func readTableQueryPublicationDefinitionAtTS(ctx context.Context, bh BackgroundExec, pub *pubsub.PubInfo, ts int64) (*pubsub.QueryPublicationDefinition, error) {
	scope, definition := publicationCatalogColumns(ctx, bh, ts)
	catalogAvailable, err := tableQueryPublicationRestoreCatalogAvailable(ctx, scope, definition, ts)
	if err != nil || !catalogAvailable {
		return nil, err
	}
	sql := fmt.Sprintf("select query_definition from mo_catalog.mo_pubs {MO_TS = %d} where account_id = %d and database_id = %d and scope_kind = %d and pub_name = %s",
		ts, pub.PubAccountId, pub.DbId, pubsub.PublicationScopeQuery, sqlquote.String(pub.PubName))
	system := defines.AttachAccountId(ctx, catalog.System_Account)
	bh.ClearExecResultSet()
	if err := bh.Exec(system, sql); err != nil {
		return nil, err
	}
	rows, err := getResultSet(system, bh)
	if err != nil || len(rows) != 1 || rows[0].GetRowCount() != 1 {
		return nil, err
	}
	missing, err := rows[0].ColumnIsNull(system, 0, 0)
	if err != nil || missing {
		return nil, err
	}
	raw, err := rows[0].GetString(system, 0, 0)
	if err != nil {
		return nil, err
	}
	decoded, err := pubsub.DecodeQueryPublication(raw)
	if err != nil {
		return nil, nil
	}
	return decoded, nil
}

func tableQueryPublicationRestoreCatalogAvailable(ctx context.Context, scope, definition string, ts int64) (bool, error) {
	// An older catalog can lack both columns, or only query_definition
	// while the two upgrade steps are in progress. A failed lookup surfaces
	// as an invalid projection (255, null) and cannot establish absence.
	switch {
	case scope == "scope_kind" && definition == "query_definition":
		return true, nil
	case scope == "" && definition == "", scope == "scope_kind" && definition == "null":
		return false, nil
	default:
		return false, moerr.NewInternalErrorf(ctx, "cannot read query publication catalog for table restore at timestamp %d", ts)
	}
}

func tableQueryPublicationOrigin(source pubsub.QueryPublicationSource) *pubsub.QueryPublicationRestoreOrigin {
	origin := &pubsub.QueryPublicationRestoreOrigin{LogicalID: source.LogicalID, PhysicalID: source.PhysicalID}
	for _, column := range source.Columns {
		origin.ColumnSequences = append(origin.ColumnSequences, column.Sequence)
	}
	return origin
}

func sameTableQueryPublicationBinding(a, b pubsub.QueryPublicationSource) bool {
	return a.PhysicalID != 0 && a.PhysicalID == b.PhysicalID && sameTableQueryPublicationLogicalBinding(a, b)
}

func sameTableQueryPublicationLogicalBinding(a, b pubsub.QueryPublicationSource) bool {
	return a.Name == b.Name && a.LogicalID != 0 && a.LogicalID == b.LogicalID && reflect.DeepEqual(a.Columns, b.Columns)
}

func sameTableQueryPublicationOrigin(a, b *pubsub.QueryPublicationRestoreOrigin) bool {
	return a != nil && b != nil && a.LogicalID == b.LogicalID && a.PhysicalID == b.PhysicalID &&
		slices.Equal(a.ColumnSequences, b.ColumnSequences)
}

func tableQueryPublicationOriginWithCopyIdentity(source pubsub.QueryPublicationSource, extra *api.SchemaExtra) *pubsub.QueryPublicationRestoreOrigin {
	origin := tableQueryPublicationOrigin(source)
	if extra.GetCopyColumnOrigins().GetPhysicalId() != source.PhysicalID {
		return origin
	}
	identities := make([]api.CopyColumnIdentity, len(source.Columns))
	inherited := false
	for i, column := range source.Columns {
		identities[i] = api.ResolveCopyColumnIdentity(extra, source.PhysicalID, column.Sequence)
		inherited = inherited || identities[i].PhysicalID != source.PhysicalID
	}
	if inherited {
		origin.ColumnOrigins = identities
	}
	return origin
}

func matchesTableQueryPublicationHistory(frozen, before, historical pubsub.QueryPublicationSource) bool {
	return sameTableQueryPublicationBinding(before, historical) || sameTableQueryPublicationBinding(frozen, historical) ||
		sameTableQueryPublicationOrigin(frozen.RestoreOrigin, tableQueryPublicationOrigin(historical))
}

func matchesTableQueryPublicationCopyHistory(frozen, before, historical pubsub.QueryPublicationSource, beforeExtra, historicalExtra *api.SchemaExtra) bool {
	if !sameTableQueryPublicationSourceContract(before, historical) {
		return false
	}
	if len(historical.Columns) == 0 {
		// A constant-only projection depends on the table's row set. Its
		// table identity suffices because there are no source column bindings.
		logicalID := historical.LogicalID
		return logicalID != 0 && (before.LogicalID == logicalID || frozen.RestoreOrigin != nil && frozen.RestoreOrigin.LogicalID == logicalID)
	}
	prior := tableQueryPublicationOriginWithCopyIdentity(historical, historicalExtra)
	return sameTableQueryPublicationCopyOrigin(tableQueryPublicationOriginWithCopyIdentity(before, beforeExtra), prior) ||
		sameTableQueryPublicationCopyOrigin(frozen.RestoreOrigin, prior)
}

func sameTableQueryPublicationSourceContract(a, b pubsub.QueryPublicationSource) bool {
	return a.Name == b.Name && slices.EqualFunc(a.Columns, b.Columns, func(a, b pubsub.QueryPublicationColumn) bool {
		return a.Name == b.Name && reflect.DeepEqual(a.Type, b.Type)
	})
}

// COPY provenance identifies the same column even when replacement assigns a
// new sequence. A column missing provenance has only its own generation's
// identity, so an older COPY without a certificate cannot create a match.
func sameTableQueryPublicationCopyOrigin(a, b *pubsub.QueryPublicationRestoreOrigin) bool {
	if a == nil || b == nil || a.LogicalID == 0 || a.LogicalID != b.LogicalID || a.PhysicalID == 0 || b.PhysicalID == 0 ||
		len(a.ColumnSequences) == 0 || len(a.ColumnSequences) != len(b.ColumnSequences) {
		return false
	}
	identity := func(origin *pubsub.QueryPublicationRestoreOrigin, i int) api.CopyColumnIdentity {
		if len(origin.ColumnOrigins) == len(origin.ColumnSequences) {
			return origin.ColumnOrigins[i]
		}
		return api.CopyColumnIdentity{PhysicalID: origin.PhysicalID, Sequence: origin.ColumnSequences[i]}
	}
	for i := range a.ColumnSequences {
		if x, y := identity(a, i), identity(b, i); x.PhysicalID == 0 || x != y {
			return false
		}
	}
	return true
}

func matchesEarlierTableQueryPublication(frozen *pubsub.QueryPublicationDefinition, index int, historical pubsub.QueryPublicationSource,
	earlier *pubsub.QueryPublicationDefinition,
) bool {
	if earlier == nil || earlier.Unavailable || earlier.ID != frozen.ID || earlier.Version != frozen.Version ||
		earlier.SQL != frozen.SQL || earlier.SQLMode != frozen.SQLMode || earlier.LowerCaseTableNames != frozen.LowerCaseTableNames ||
		earlier.DivPrecisionIncrement != frozen.DivPrecisionIncrement || !plan2.QueryPublicationContractMatches(frozen, earlier, false) {
		return false
	}
	previous, current := earlier.Sources[index], frozen.Sources[index]
	// A compatible COPY can leave the physical ID stored in the historical
	// publication unchanged. The snapshot's publication ID and exact logical
	// column binding prove continuity across that physical replacement. A
	// prior restore can connect that logical source to today's clone.
	if !sameTableQueryPublicationLogicalBinding(previous, historical) {
		return false
	}
	origin := current.RestoreOrigin
	return previous.LogicalID == current.LogicalID || origin != nil &&
		(previous.LogicalID == origin.LogicalID || sameTableQueryPublicationOrigin(origin, previous.RestoreOrigin))
}

func unchangedTableQueryPublicationSources(before, after *pubsub.QueryPublicationDefinition, restored int) bool {
	if len(before.Sources) != len(after.Sources) {
		return false
	}
	for index, source := range before.Sources {
		if index != restored && !sameTableQueryPublicationBinding(source, after.Sources[index]) {
			return false
		}
	}
	return true
}

// Record only the table successfully cloned by this restore transaction.
func recordTableQueryPublicationClone(ctx context.Context, source, target uint32, table *tableInfo) error {
	pending, _ := ctx.Value(tableQueryPublicationRestoreKey{}).(*tableQueryPublicationRestore)
	if pending == nil || source != target || target != pending.account || table.relKind != catalog.SystemOrdinaryRel ||
		table.dbName != pending.database || table.tblName != pending.table {
		return nil
	}
	pub := pending.candidates[0].pub
	meta := &plan.SubscriptionMeta{DbName: pending.database, AccountId: int32(target), QueryDatabaseId: pub.DbId}
	obj, _, err := pending.compiler.ResolveQueryPublicationSource(meta, pending.table, nil)
	if err != nil {
		return err
	}
	pending.clonedID = uint64(obj.Obj)
	return nil
}

func remapRestoredTableQueryPublication(candidate tableQueryPublicationRestoreCandidate, bound *pubsub.QueryPublicationDefinition, clonedID uint64) *pubsub.QueryPublicationDefinition {
	index := candidate.sourceIndex
	if bound == nil || !plan2.QueryPublicationContractMatches(candidate.frozen, bound, false) ||
		clonedID == 0 || bound.Sources[index].PhysicalID != clonedID || candidate.before.Sources[index].PhysicalID == clonedID ||
		!unchangedTableQueryPublicationSources(candidate.before, bound, index) {
		return nil
	}
	result := *candidate.frozen
	result.Sources = slices.Clone(candidate.frozen.Sources)
	result.Sources[index] = bound.Sources[index]
	result.Sources[index].RestoreOrigin = candidate.origin
	return &result
}

func marshalRestoredTableQueryPublication(ctx context.Context, definition *pubsub.QueryPublicationDefinition) ([]byte, error) {
	raw, err := pubsub.MarshalQueryPublication(definition)
	if err != nil || len(raw) <= pubsub.MaxStoredQueryPublicationDefinitionBytes {
		return raw, err
	}
	return nil, moerr.NewInvalidInput(ctx, "query publication definition exceeds catalog limit after table restore")
}

func rebindTableQueryPublicationsAfterRestore(ctx context.Context, bh BackgroundExec) error {
	pending, _ := ctx.Value(tableQueryPublicationRestoreKey{}).(*tableQueryPublicationRestore)
	if pending == nil {
		return nil
	}
	for _, candidate := range pending.candidates {
		bound, _, err := pending.bind(candidate.pub, candidate.frozen, nil)
		if err != nil {
			return err
		}
		if pending.clonedID == 0 && bound != nil && plan2.QueryPublicationContractMatches(candidate.frozen, bound, true) &&
			unchangedTableQueryPublicationSources(candidate.before, bound, -1) {
			// A restore worker can deliberately skip this table (e.g. PITR of
			// a referenced FK parent). Its live binding was left intact.
			continue
		}
		definition := remapRestoredTableQueryPublication(candidate, bound, pending.clonedID)
		if definition == nil {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		if err := lockPublicationForAlter(ctx, bh, candidate.pub); err != nil {
			return err
		}
		raw, err := marshalRestoredTableQueryPublication(ctx, definition)
		if err != nil {
			return err
		}
		sql := fmt.Sprintf("update mo_catalog.mo_pubs set query_definition = unhex('%s') where account_id = %d and database_id = %d and pub_name = %s",
			hex.EncodeToString(raw), candidate.pub.PubAccountId, candidate.pub.DbId, sqlquote.String(candidate.pub.PubName))
		bh.ClearExecResultSet()
		if err := bh.Exec(defines.AttachAccountId(ctx, catalog.System_Account), sql); err != nil {
			return err
		}
	}
	return nil
}
