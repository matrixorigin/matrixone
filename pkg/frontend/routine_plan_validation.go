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
	"sort"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/udf/udferr"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/udf"
)

const (
	// Keep dependency validation bounded before allocating or opening a catalog
	// transaction.  The entry limit protects the result/accounting side; the
	// depth limit protects the plan traversal side when a malformed plan nests
	// background queries without contributing many routine entries.
	maxRoutinePlanDependencies    = 1024
	maxRoutinePlanDependencyBytes = 1 << 20
	maxRoutinePlanQueryDepth      = 64
)

type routinePlanCatalogState struct {
	namespaceFingerprint string
	activeRevision       uint64
	namespaceVersion     uint64
	databaseID           uint64
	revision             uint64
	language             string
	volatility           string
	nullPolicy           string
	fingerprint          string
	artifactDigest       string
	environmentDigest    string
	securityType         string
	identityChecked      bool
	identityValid        bool
}

func cachedRoutinePlanDependenciesCurrent(ses *Session, cached *cachedPlan) bool {
	if cached == nil {
		return true
	}
	if ses == nil {
		// A cached plan that carries a routine dependency must never be reused
		// without the tenant-aware catalog reader that can validate its exact
		// revision.  Plans without such metadata remain ordinary cache entries.
		for _, p := range cached.plans {
			dependencies, err := routinePlanDependencies(p)
			if err != nil || len(dependencies) != 0 {
				return false
			}
		}
		return true
	}
	ctx := context.Background()
	if tcc := ses.GetTxnCompileCtx(); tcc != nil && tcc.execCtx != nil {
		ctx = tcc.GetContext()
	}
	for _, p := range cached.plans {
		changed, err := validateRoutinePlanDependencies(ctx, ses, p)
		if err != nil || changed {
			return false
		}
	}
	if len(cached.plans) == 1 {
		// No other statement of the input runs between this check and the
		// statement's own: it need not read the catalog again.
		ses.routineCheckedPlan = cached.plans[0]
	}
	return true
}

// takeRoutineCheckedPlan reports whether the cache lookup has just validated
// the routine dependencies of p, and forgets it.
func takeRoutineCheckedPlan(ses FeSession, p *planpb.Plan) bool {
	session, ok := ses.(*Session)
	if !ok || session.routineCheckedPlan == nil {
		return false
	}
	checked := session.routineCheckedPlan == p
	session.routineCheckedPlan = nil
	return checked
}

func routinePlanDependencies(p *planpb.Plan) ([]*planpb.RoutinePlanDependency, error) {
	if p == nil {
		return nil, nil
	}
	query := p.GetQuery()
	if query == nil {
		return nil, nil
	}

	type queryFrame struct {
		query *planpb.Query
		depth int
		next  int
	}
	initialCapacity := len(query.GetRoutineDependencies())
	if initialCapacity > maxRoutinePlanDependencies {
		initialCapacity = maxRoutinePlanDependencies
	}
	dependencies := make([]*planpb.RoutinePlanDependency, 0, initialCapacity)
	dependencyBytes := 0
	stack := []queryFrame{{query: query}}
	active := map[*planpb.Query]struct{}{query: {}}
	completed := make(map[*planpb.Query]struct{})
	for len(stack) != 0 {
		frameIndex := len(stack) - 1
		frame := &stack[frameIndex]
		if frame.next == 0 {
			frameDependencies := frame.query.GetRoutineDependencies()
			if len(dependencies)+len(frameDependencies) > maxRoutinePlanDependencies {
				return nil, udferr.Newf("PROGRAM_LIMIT_EXCEEDED: routine dependency count exceeds %d", maxRoutinePlanDependencies)
			}
			for _, dependency := range frameDependencies {
				dependencySize := 1
				if dependency != nil {
					dependencySize = dependency.ProtoSize()
				}
				if dependencySize > maxRoutinePlanDependencyBytes-dependencyBytes {
					return nil, udferr.Newf("PROGRAM_LIMIT_EXCEEDED: routine dependency bytes exceed %d", maxRoutinePlanDependencyBytes)
				}
				dependencyBytes += dependencySize
			}
			dependencies = append(dependencies, frameDependencies...)
		}
		backgroundQueries := frame.query.GetBackgroundQueries()
		if frame.next >= len(backgroundQueries) {
			delete(active, frame.query)
			completed[frame.query] = struct{}{}
			stack = stack[:frameIndex]
			continue
		}
		background := backgroundQueries[frame.next]
		frame.next++
		if background == nil {
			continue
		}
		if frame.depth+1 > maxRoutinePlanQueryDepth {
			return nil, udferr.Newf("PROGRAM_LIMIT_EXCEEDED: routine dependency query nesting exceeds %d", maxRoutinePlanQueryDepth)
		}
		if _, exists := active[background]; exists {
			return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: routine dependency query graph contains a cycle")
		}
		// Shared background queries contribute their immutable dependencies
		// once. Re-expanding a DAG as a tree can turn a small plan into
		// exponential work (even when it contains no routine dependencies).
		if _, exists := completed[background]; exists {
			continue
		}
		active[background] = struct{}{}
		stack = append(stack, queryFrame{query: background, depth: frame.depth + 1})
	}
	return dependencies, nil
}

// validateRoutinePlanDependencies checks a plan against the current catalog
// publication. It is deliberately identity based: execution never resolves a
// routine by name or latest revision, while cache/prepared reuse is rejected
// when the active namespace has moved since the plan was bound.
func validateRoutinePlanDependencies(ctx context.Context, ses FeSession, p *planpb.Plan) (changed bool, err error) {
	dependencies, err := routinePlanDependencies(p)
	if err != nil {
		return false, err
	}
	if len(dependencies) == 0 {
		return false, nil
	}
	if len(dependencies) > maxRoutinePlanDependencies {
		return false, udferr.Newf("PROGRAM_LIMIT_EXCEEDED: routine dependency count exceeds %d", maxRoutinePlanDependencies)
	}
	if ses == nil {
		return false, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: routine dependency validation has no session")
	}
	var snapshot *planpb.Snapshot
	if tcc := ses.GetTxnCompileCtx(); tcc != nil {
		snapshot = tcc.GetSnapshot()
	}
	accountID := routineCatalogAccountID(ses.GetAccountId(), snapshot)

	ids := make([]uint64, 0, len(dependencies))
	seen := make(map[uint64]struct{}, len(dependencies))
	for _, dependency := range dependencies {
		if dependency != nil && dependency.NamespaceFingerprint == "" {
			return true, nil
		}
		if err := validateRoutinePlanDependencyShape(dependency, accountID); err != nil {
			return false, err
		}
		id := dependency.FunctionRef.FunctionId
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	if ctx == nil {
		ctx = context.Background()
	}
	ctx = defines.AttachAccountId(ctx, accountID)
	// Background execution is still part of the real SQL call path (for
	// procedures, derived statements, restore and other frontend-owned work).
	// Validate through the execution session so the catalog read carries the
	// same tenant and transaction context as the plan.  GetBackgroundExec is
	// implemented for both client and background sessions; rejecting the latter
	// here would make a valid typed routine fail only when a statement is
	// executed through a nested frontend pipeline.

	useCallerTxn := resolvesUdfInCallerTxn(ctx)
	var bh BackgroundExec
	if useCallerTxn {
		bh = ses.GetShareTxnBackgroundExec(ctx, false)
	} else {
		bh = ses.GetBackgroundExec(ctx)
	}
	defer bh.Close()
	if !useCallerTxn {
		if err = bh.Exec(ctx, "begin;"); err != nil {
			return false, errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: routine dependency validation could not start")
		}
		defer func() { err = finishTxn(ctx, bh, err) }()
	}

	defer pinRoutineCatalogReads(bh)()
	bh.ClearExecResultSet()
	query := routinePlanCatalogSQL(ids, accountID)
	if snapshot != nil && snapshot.TS != nil {
		for _, table := range []string{"mo_user_defined_function", "mo_database", "mo_function_revisions"} {
			name := "mo_catalog." + table
			query = strings.ReplaceAll(query, name+" ", name+moTimestampSQL(*snapshot.TS)+" ")
		}
	}
	if err = bh.Exec(ctx, query); err != nil {
		return false, errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: routine dependency validation failed")
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return false, err
	}
	catalogResult, err := candidateCatalogResultSet(rows, "routine dependency catalog")
	if err != nil {
		return false, err
	}
	if catalogResult == nil {
		return true, nil
	}
	if catalogResult.GetRowCount() > maxRoutineNamespaceRows {
		return true, nil
	}
	wanted := make(map[uint64]struct{}, len(ids))
	for _, id := range ids {
		wanted[id] = struct{}{}
	}
	members := make([]routineNamespaceMember, 0, catalogResult.GetRowCount())
	states := make(map[uint64]routinePlanCatalogState, len(rows))
	if catalogResult.GetRowCount() != 0 {
		for row := uint64(0); row < catalogResult.GetRowCount(); row++ {
			id, getErr := catalogResult.GetUint64(ctx, row, 0)
			if getErr != nil {
				return false, getErr
			}
			// Every routine of a dependency's namespace is a member of it; only
			// the dependencies themselves, with their database and active
			// revision, have a state.
			member := routineNamespaceMember{id: id}
			for col, number := range []*uint64{&member.activeRevision, &member.namespaceVersion} {
				if *number, getErr = catalogResult.GetUint64(ctx, row, uint64(col+1)); getErr != nil {
					return false, getErr
				}
			}
			if member.group, getErr = catalogResult.GetUint64(ctx, row, routinePlanCatalogGroup); getErr != nil {
				return false, getErr
			}
			for col := range member.fields {
				if member.fields[col], getErr = catalogResult.GetString(ctx, row, uint64(routinePlanCatalogGroup+1+col)); getErr != nil {
					return false, getErr
				}
			}
			members = append(members, member)
			if _, ok := wanted[id]; !ok {
				continue
			}
			noDatabase, getErr := catalogResult.ColumnIsNull(ctx, row, 3)
			if getErr != nil {
				return false, getErr
			}
			noRevision, getErr := catalogResult.ColumnIsNull(ctx, row, 4)
			if getErr != nil {
				return false, getErr
			}
			if noDatabase || noRevision {
				continue
			}
			activeRevision, getErr := catalogResult.GetUint64(ctx, row, 1)
			if getErr != nil {
				return false, getErr
			}
			namespaceVersion, getErr := catalogResult.GetUint64(ctx, row, 2)
			if getErr != nil {
				return false, getErr
			}
			databaseID, getErr := catalogResult.GetUint64(ctx, row, 3)
			if getErr != nil {
				return false, getErr
			}
			revision, getErr := catalogResult.GetUint64(ctx, row, 4)
			if getErr != nil {
				return false, getErr
			}
			language, getErr := catalogResult.GetString(ctx, row, 5)
			if getErr != nil {
				return false, getErr
			}
			volatility, getErr := catalogResult.GetString(ctx, row, 6)
			if getErr != nil {
				return false, getErr
			}
			fingerprint, getErr := catalogResult.GetString(ctx, row, 7)
			if getErr != nil {
				return false, getErr
			}
			artifactDigest, getErr := catalogResult.GetString(ctx, row, 8)
			if getErr != nil {
				return false, getErr
			}
			environmentDigest, getErr := catalogResult.GetString(ctx, row, 9)
			if getErr != nil {
				return false, getErr
			}
			canonicalInput, getErr := catalogResult.GetString(ctx, row, 10)
			if getErr != nil {
				return false, getErr
			}
			returnDescriptor, getErr := catalogResult.GetString(ctx, row, 11)
			if getErr != nil {
				return false, getErr
			}
			signatureKeySchemaVersion, getErr := catalogResult.GetInt64(ctx, row, 12)
			if getErr != nil {
				return false, getErr
			}
			signatureFingerprint, getErr := catalogResult.GetString(ctx, row, 13)
			if getErr != nil {
				return false, getErr
			}
			body, getErr := catalogResult.GetString(ctx, row, 14)
			if getErr != nil {
				return false, getErr
			}
			revisionArgTypes, getErr := catalogResult.GetString(ctx, row, 15)
			if getErr != nil {
				return false, getErr
			}
			revisionRetType, getErr := catalogResult.GetString(ctx, row, 16)
			if getErr != nil {
				return false, getErr
			}
			definitionSchema, getErr := catalogResult.GetInt64(ctx, row, 17)
			if getErr != nil {
				return false, getErr
			}
			revisionABI, getErr := catalogResult.GetString(ctx, row, 18)
			if getErr != nil {
				return false, getErr
			}
			revisionAdapter, getErr := catalogResult.GetString(ctx, row, 19)
			if getErr != nil {
				return false, getErr
			}
			revisionSDK, getErr := catalogResult.GetString(ctx, row, 20)
			if getErr != nil {
				return false, getErr
			}
			revisionNullPolicy, getErr := catalogResult.GetString(ctx, row, 21)
			if getErr != nil {
				return false, getErr
			}
			revisionSecurityType, getErr := catalogResult.GetString(ctx, row, 22)
			if getErr != nil {
				return false, getErr
			}
			baseSecurityType, getErr := catalogResult.GetString(ctx, row, 23)
			if getErr != nil {
				return false, getErr
			}
			if !strings.EqualFold(revisionSecurityType, baseSecurityType) {
				return false, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: routine %d has inconsistent revision and identity security contracts", id)
			}
			if language == udf.LanguagePython && !strings.EqualFold(revisionSecurityType, "INVOKER") {
				return false, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python routine catalog security type is not INVOKER")
			}
			if inProcessRoutineLanguage(language) && !strings.EqualFold(revisionSecurityType, "DEFINER") {
				return false, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %s routine catalog security type is not DEFINER", language)
			}
			identityValid := routinePlanCatalogIdentityValidForLanguage(
				language,
				body, fingerprint, signatureKeySchemaVersion, canonicalInput,
				returnDescriptor, signatureFingerprint, revisionArgTypes,
				revisionRetType, definitionSchema, revisionABI, revisionAdapter,
				revisionSDK, revisionNullPolicy,
			)
			if _, duplicate := states[id]; duplicate {
				return false, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: routine catalog returned duplicate state for function %d", id)
			}
			states[id] = routinePlanCatalogState{
				activeRevision: activeRevision, namespaceVersion: namespaceVersion,
				databaseID: databaseID,
				revision:   revision, language: language, volatility: volatility, nullPolicy: revisionNullPolicy, fingerprint: fingerprint,
				artifactDigest: artifactDigest, environmentDigest: environmentDigest,
				securityType:    revisionSecurityType,
				identityChecked: true, identityValid: identityValid,
			}
		}
	}
	namespaces, namespaceErr := routineNamespaceStates(members)
	if errors.Is(namespaceErr, errRoutineNamespaceBudget) {
		return true, nil
	}
	if namespaceErr != nil {
		return false, namespaceErr
	}
	for id, state := range states {
		state.namespaceFingerprint = namespaces[id]
		states[id] = state
	}
	return routinePlanDependenciesChanged(dependencies, states), nil
}

// routinePlanCatalogIdentityValid verifies the complete immutable revision
// contract before a cached plan can be reused.  Keeping this check separate
// from the SQL row decoder makes the important tamper cases directly
// testable: changing source, a descriptor, an ABI field, or a legacy logical
// return type while retaining the old fingerprint must invalidate the plan.
func routinePlanCatalogIdentityValid(
	rawBody, fingerprint string,
	signatureKeySchemaVersion int64,
	canonicalInput, returnDescriptor, signatureFingerprint, revisionArgTypes,
	revisionRetType string,
	definitionSchema int64,
	revisionABI, revisionAdapter, revisionSDK, revisionNullPolicy string,
) bool {
	return routinePlanCatalogIdentityValidForLanguage(
		udf.LanguagePython,
		rawBody, fingerprint, signatureKeySchemaVersion, canonicalInput,
		returnDescriptor, signatureFingerprint, revisionArgTypes, revisionRetType,
		definitionSchema, revisionABI, revisionAdapter, revisionSDK, revisionNullPolicy,
	)
}

func routinePlanCatalogIdentityValidForLanguage(
	language string,
	rawBody, fingerprint string,
	signatureKeySchemaVersion int64,
	canonicalInput, returnDescriptor, signatureFingerprint, revisionArgTypes,
	revisionRetType string,
	definitionSchema int64,
	revisionABI, revisionAdapter, revisionSDK, revisionNullPolicy string,
) bool {
	if schemaVersion, inProcess := udf.InProcessDefinitionSchemaVersion(language); inProcess {
		expectedFingerprint, err := function.InProcessRoutineFingerprint(language, rawBody, revisionArgTypes, revisionRetType)
		return err == nil &&
			fingerprint == expectedFingerprint &&
			definitionSchema == int64(schemaVersion) &&
			revisionABI == "" && revisionAdapter == "" && revisionSDK == "" &&
			revisionNullPolicy == function.InProcessNullPolicy(language, rawBody)
	}
	if language != udf.LanguagePython {
		return false
	}
	decoded, err := function.DecodePythonRoutineBody(rawBody)
	if err != nil {
		return false
	}
	expectedInput, expectedReturn, expectedFingerprint, err := function.PythonSignatureMetadata(decoded.ArgTypes, decoded.ReturnDescriptors())
	if err != nil {
		return false
	}
	bodyFingerprint, err := function.PythonRoutineBodyFingerprint(decoded)
	if err != nil {
		return false
	}
	return bodyFingerprint == fingerprint &&
		signatureKeySchemaVersion == udf.PythonSignatureKeySchemaVersion &&
		canonicalInput == expectedInput && returnDescriptor == expectedReturn && signatureFingerprint == expectedFingerprint &&
		revisionArgTypes == expectedInput &&
		routineRevisionMetadataMatches(decoded, definitionSchema, revisionABI, revisionAdapter, revisionSDK, revisionNullPolicy) &&
		pythonRevisionReturnTypeMatches(revisionRetType, decoded)
}

// pythonRevisionReturnTypeMatches reports whether the catalog rettype of a
// Python revision matches its typed body: TUPLE(N) for N values.
func pythonRevisionReturnTypeMatches(rettype string, body function.PythonRoutineBody) bool {
	if body.ReturnTypes != nil {
		return rettype == function.MultiReturnTypeName(len(body.ReturnTypes))
	}
	return body.ReturnType != nil && routineRevisionReturnTypeMatches(rettype, body.ReturnType.Type().Oid)
}

// routinePlanCatalogGroup is the column of routinePlanCatalogSQL that names a
// row's namespace; the namespace values follow it.
const routinePlanCatalogGroup = 24

// routinePlanCatalogSQL reads the state of the routines ids and of every
// routine of their namespaces in one read: a dependency's row has its
// database and active revision, and every row the values of its namespace
// state.
func routinePlanCatalogSQL(ids []uint64, accountID uint32) string {
	values := make([]string, len(ids))
	for i, id := range ids {
		values[i] = strconv.FormatUint(id, 10)
	}
	return fmt.Sprintf(`select f.function_id, f.active_revision, f.namespace_version, d.dat_id,
		r.revision, r.language, r.volatility, r.definition_fingerprint, r.artifact_digest,
		r.environment_digest, f.canonical_input_descriptor, f.return_descriptor,
		f.signature_key_schema_version, f.signature_fingerprint, r.body, r.arg_types,
		r.rettype, r.definition_schema_version, r.abi_contract, r.adapter_version,
			r.sdk_version, r.null_policy, r.security_type, f.security_type,
		selected.function_id, %s
		from (select db, name, min(function_id) as function_id from mo_catalog.mo_user_defined_function where function_id in (%s) group by db, name) selected
		join mo_catalog.mo_user_defined_function f on f.db = selected.db and f.name = selected.name
		left join mo_catalog.mo_database d on d.datname = f.db and d.account_id = %d
		left join mo_catalog.mo_function_revisions r
			on r.function_id = f.function_id and r.revision = f.active_revision
			and r.namespace_version = f.namespace_version
		limit %d;`, routineNamespaceColumns, strings.Join(values, ","), accountID, maxRoutineNamespaceRows+1)
}

func routineRevisionMetadataMatches(
	body function.PythonRoutineBody,
	definitionSchema int64,
	abi, adapter, sdk, nullPolicy string,
) bool {
	return definitionSchema == int64(udf.PythonDefinitionSchemaVersion) &&
		abi == udf.PythonABIContract && adapter == udf.PythonAdapterVersion &&
		sdk == udf.PythonSDKVersion && nullPolicy == body.NullPolicy &&
		body.ABIContract == abi && body.AdapterVersion == adapter && body.SDKVersion == sdk
}

func routineRevisionReturnTypeMatches(rettype string, oid types.T) bool {
	if strings.EqualFold(rettype, oid.String()) {
		return true
	}
	// typeswitch:partial the Python catalog decimal alias covers DECIMAL64 and DECIMAL128. The descriptor rejects DECIMAL256.
	return strings.EqualFold(rettype, "decimal") && (oid == types.T_decimal64 || oid == types.T_decimal128)
}

func validateRoutinePlanDependencyShape(dependency *planpb.RoutinePlanDependency, accountID uint32) error {
	if dependency == nil || dependency.FunctionRef == nil {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: routine plan dependency has no FunctionRef")
	}
	ref := dependency.FunctionRef
	if ref.FunctionId == 0 || ref.Revision == 0 || ref.NamespaceVersion == 0 ||
		ref.AccountId != uint64(accountID) || ref.DatabaseId == 0 {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: routine plan dependency has an invalid catalog identity")
	}
	if dependency.ContractVersion != udf.RoutinePlanContractVersion ||
		!udf.IsSHA256Digest(dependency.DefinitionFingerprint) || !udf.IsSHA256Digest(dependency.NamespaceFingerprint) {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: routine plan dependency contract is incomplete")
	}
	if dependency.Volatility == "" || dependency.NullPolicy == "" || !dependency.MayError || dependency.Leakproof {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: routine plan dependency semantic contract is incomplete")
	}
	_, inProcess := udf.InProcessDefinitionSchemaVersion(dependency.Language)
	switch {
	case dependency.Language == udf.LanguagePython:
		if dependency.SecurityMode != "INVOKER" {
			return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python routine plan dependency must use INVOKER security")
		}
		if !udf.IsSHA256Digest(dependency.ArtifactDigest) || !udf.IsSHA256Digest(dependency.EnvironmentDigest) {
			return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python routine plan dependency integrity is incomplete")
		}
	case inProcess:
		if dependency.SecurityMode == "" {
			return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %s routine plan dependency has no security mode", dependency.Language)
		}
		if dependency.ArtifactDigest != "" || dependency.EnvironmentDigest != "" {
			return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %s routine plan dependency has external integrity fields", dependency.Language)
		}
	default:
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: routine plan dependency language %q is unsupported", dependency.Language)
	}
	return nil
}

func routinePlanDependenciesChanged(
	dependencies []*planpb.RoutinePlanDependency,
	states map[uint64]routinePlanCatalogState,
) bool {
	for _, dependency := range dependencies {
		if dependency == nil || dependency.FunctionRef == nil {
			return true
		}
		ref := dependency.FunctionRef
		state, ok := states[ref.FunctionId]
		if !ok || state.activeRevision == 0 || state.revision == 0 {
			return true
		}
		if state.identityChecked && !state.identityValid {
			return true
		}
		expectedSecurityMode := dependency.SecurityMode
		if expectedSecurityMode == "" {
			return true
		}
		if state.namespaceFingerprint != dependency.NamespaceFingerprint || !udf.IsSHA256Digest(dependency.NamespaceFingerprint) ||
			state.activeRevision != ref.Revision || state.revision != ref.Revision ||
			state.databaseID != ref.DatabaseId ||
			state.namespaceVersion != ref.NamespaceVersion ||
			state.volatility != dependency.Volatility ||
			state.nullPolicy != dependency.NullPolicy ||
			!strings.EqualFold(state.securityType, dependency.SecurityMode) ||
			(dependency.Language == udf.LanguagePython && expectedSecurityMode != "INVOKER") ||
			(dependency.Language == udf.LanguageSQL && expectedSecurityMode == "") ||
			!dependency.MayError || dependency.Leakproof ||
			state.language != dependency.Language ||
			state.fingerprint != dependency.DefinitionFingerprint ||
			state.artifactDigest != dependency.ArtifactDigest ||
			state.environmentDigest != dependency.EnvironmentDigest {
			return true
		}
	}
	return false
}
