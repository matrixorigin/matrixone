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

package colexec

import (
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/udf/udferr"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/udf"
	pythonudf "github.com/matrixorigin/matrixone/pkg/udf/python"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/matrixorigin/matrixone/pkg/xcall/remote/protocol"
)

// routineCallFid is the executor function id of a routine call: it names no
// builtin, so no builtin-specific path of the executor applies to it.
const routineCallFid int32 = -1

// routineCall runs a typed RoutineCall (a Python UDF) as the call of a
// builtin executor: the executor evaluates the arguments, removes the rows
// that are not selected and, for a STRICT routine, the rows with a NULL
// argument, and scatters the result back; the runtime sees only the rows it
// must compute. Per-statement state (the statement context, the security
// frame, the execution group) is built by the first call of a statement;
// each call only advances the group epoch and takes a new invocation id.
type routineCall struct {
	call       *planpb.RoutineCall
	values     routineValues
	resultType types.Type
	mp         *mpool.MPool
	// out holds the runtime's result of a call over every row. The executor
	// returns its vector without a copy (output) and may take it (detach).
	out vector.FunctionResultWrapper

	// The statement the state below belongs to; "" when none is bound. A call
	// without a query id binds every time.
	statementID string
	accountID   uint32
	invocation  udf.Invocation
	context     map[string]string
	groupID     string
	groupEpoch  uint64
	// closer is the runtime of the bound statement, when it tracks groups.
	closer udf.GroupCloser
}

// newRoutineCallExecutor binds a typed routine call to a builtin executor.
func newRoutineCallExecutor(
	proc *process.Process,
	f *planpb.Function,
	call *planpb.RoutineCall,
	typ types.Type,
	allocation *mpool.MPool,
) (*FunctionExpressionExecutor, error) {
	r, err := newRoutineCall(proc, call, routineValuesOf(f), allocation)
	if err != nil {
		return nil, err
	}
	executor := NewFunctionExpressionExecutor()
	executor.folded.reset(proc.Mp())
	executor.fid = routineCallFid
	// A routine call is VOLATILE: it is never folded.
	executor.volatile = true
	_ = executor.bindExecution(r.execution(), nil)
	if err := executor.init(proc, len(f.Args), typ, allocation); err != nil {
		executor.Free()
		return nil, err
	}
	executor.parameterTypes = make([]types.Type, len(f.Args))
	for i, arg := range f.Args {
		executor.parameterTypes[i] = types.MustTypeFromPlan(arg.Typ)
	}
	return executor, nil
}

func newRoutineCall(
	proc *process.Process,
	call *planpb.RoutineCall,
	values routineValues,
	allocation *mpool.MPool,
) (*routineCall, error) {
	if proc == nil || proc.Base == nil {
		return nil, udferr.Newf("python udf: evaluator has no process")
	}
	if err := validateRoutineValueCall(call, values); err != nil {
		return nil, err
	}
	// Refuse another account's routine before any argument is evaluated;
	// each statement checks it again (bind).
	if accountID, err := defines.GetAccountId(proc.Ctx); err == nil && uint64(accountID) != call.FunctionRef.AccountId {
		return nil, udferr.Newf("python udf: FunctionRef account does not match the execution account")
	}
	resultType := planTypeToSQL(call.ReturnType)
	mp := expressionAllocationMP(proc.Mp(), allocation)
	return &routineCall{
		call:       call,
		values:     values,
		resultType: resultType,
		mp:         mp,
		out:        vector.NewFunctionResultWrapper(resultType, mp),
	}, nil
}

func (r *routineCall) execution() function.Execution {
	return function.Execution{
		Eval:   r.eval,
		Output: r.output,
		Detach: r.detach,
		Reset:  r.reset,
		Free:   r.free,
		// The runtime is called only on rows without a NULL argument when
		// the routine returns NULL on NULL input.
		SkipNullRows: r.call.GetPython().GetNullPolicy() == udf.NullReturnNull,
		// The runtime sizes the result once the CN has admitted the call.
		AllocatesResult: true,
	}
}

// eval calls the routine on length rows and writes the result into result.
func (r *routineCall) eval(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	if length == 0 {
		return result.PreExtendAndReset(0)
	}
	if err := r.bind(proc, parameters); err != nil {
		return err
	}
	if err := r.nextEpoch(protocol.GroupNow()); err != nil {
		return err
	}
	tuple, err := function.NewInvocationTuple(r.context, r.statementID, r.accountID)
	if err != nil {
		return err
	}
	// The runtime sizes the result after admission (AllocatesResult).
	invocation := r.invocation
	invocation.Inputs = parameters
	invocation.Length = length
	invocation.Tuple = tuple
	if err := proc.Base.UdfService.Execute(proc.Ctx, &invocation, result, r.mp); err != nil {
		return err
	}
	if result.GetResultVector() == nil {
		return udferr.Newf("python udf: runtime returned no result vector")
	}
	if result.ResultLength() != length {
		return udferr.Newf("python udf: runtime produced %d result rows, expected %d", result.ResultLength(), length)
	}
	return nil
}

// output calls the routine on every row; the result is the runtime's own
// vector, valid until the next call.
func (r *routineCall) output(parameters []*vector.Vector, proc *process.Process, length int) (*vector.Vector, error) {
	if err := r.eval(parameters, r.out, proc, length); err != nil {
		return nil, err
	}
	return r.out.GetResultVector(), nil
}

// detach hands the last output to the caller; the next call makes a new one.
func (r *routineCall) detach() *vector.Vector {
	vec := r.out.GetResultVector()
	r.out.SetResultVector(nil)
	return vec
}

// bind builds the per-statement state on the first call of a statement.
func (r *routineCall) bind(proc *process.Process, parameters []*vector.Vector) error {
	queryID := proc.QueryId()
	if queryID != "" && queryID == r.statementID {
		return nil
	}
	accountID, err := defines.GetAccountId(proc.Ctx)
	if err != nil {
		return err
	}
	if uint64(accountID) != r.call.FunctionRef.AccountId {
		return udferr.Newf("python udf: FunctionRef account does not match the execution account")
	}
	if proc.Base.UdfService == nil {
		return udferr.Newf("RESOURCE_UNAVAILABLE: Python UDF runtime is not enabled")
	}
	if err := validateRoutineInputs(parameters, r.call); err != nil {
		return err
	}
	context, err := buildRoutineContext(proc)
	if err != nil {
		return err
	}
	statementContext, err := udf.StatementContextFromMap(context)
	if err != nil {
		return err
	}
	python := r.call.GetPython()
	args := make([]types.Type, len(r.call.ArgumentTypes))
	for i, typ := range r.call.ArgumentTypes {
		args[i] = planTypeToSQL(*typ)
	}
	r.invocation = udf.Invocation{
		FunctionRef: udf.FunctionRef{
			AccountID:        r.call.FunctionRef.AccountId,
			DatabaseID:       r.call.FunctionRef.DatabaseId,
			FunctionID:       r.call.FunctionRef.FunctionId,
			Revision:         r.call.FunctionRef.Revision,
			NamespaceVersion: r.call.FunctionRef.NamespaceVersion,
		},
		Language:                udf.LanguagePython,
		Handler:                 python.Handler,
		Args:                    args,
		ReturnType:              r.resultType,
		ReturnTypes:             r.values.types,
		ValueIndex:              r.values.index,
		Mode:                    python.Mode,
		NullPolicy:              python.NullPolicy,
		ABIContract:             python.AbiContract,
		AdapterVersion:          python.AdapterVersion,
		SDKVersion:              python.SdkVersion,
		DefinitionSchemaVersion: int(python.DefinitionSchemaVersion),
		ArtifactDigest:          python.ArtifactDigest,
		EnvironmentDigest:       python.EnvironmentDigest,
		DefinitionFingerprint:   python.DefinitionFingerprint,
		Context:                 context,
		CallsiteID:              r.call.CallsiteId,
		MayError:                r.call.MayError,
		SecurityMode:            r.call.SecurityMode,
		Leakproof:               r.call.Leakproof,
		StatementContext:        statementContext,
		SecurityFrame: &udf.SecurityFrame{
			ContractVersion: udf.SecurityFrameContractVersion,
			Mode:            r.call.SecurityMode,
			InvokerUserID:   defines.GetUserId(proc.Ctx),
			InvokerRoleID:   defines.GetRoleId(proc.Ctx),
			EffectiveUserID: defines.GetUserId(proc.Ctx),
			EffectiveRoleID: defines.GetRoleId(proc.Ctx),
		},
	}
	// The previous statement's group, if the evaluator is reused without a
	// Reset, has ended.
	r.closeGroup()
	r.context = context
	r.accountID = accountID
	r.closer, _ = proc.Base.UdfService.(udf.GroupCloser)
	r.statementID = queryID
	r.groupID, r.groupEpoch = "", 0
	return nil
}

// nextEpoch gives the call the next epoch of the statement's execution group.
// One evaluator owns one group per statement; each call has its own
// invocation id and a larger epoch, so a finished epoch cannot be reopened
// and a later call cannot use an earlier one's resources. A call without a
// statement id gets a group of its own. The group id is renewed before its
// admission deadline; admitted work may finish later.
func (r *routineCall) nextEpoch(now time.Time) error {
	if r.statementID == "" {
		group, err := protocol.NewGroupIdentity(now)
		if err != nil {
			return errutil.Wrapf(err, "python udf: create execution group fence")
		}
		r.context["group_id"] = group
		r.context["group_epoch"] = "1"
		return nil
	}
	deadline, deadlineErr := protocol.GroupIdentityDeadline(r.groupID)
	if r.groupID == "" || deadlineErr != nil || !now.Add(protocol.GroupIdentityRenewalMargin).Before(deadline) {
		group, err := protocol.NewGroupIdentity(now)
		if err != nil {
			return errutil.Wrapf(err, "python udf: create execution group fence")
		}
		r.closeGroup()
		r.groupID, r.groupEpoch = group, 0
	}
	if r.groupEpoch == ^uint64(0) {
		return udferr.Newf("RESOURCE_EXHAUSTED: Python UDF execution group epoch overflow")
	}
	r.groupEpoch++
	r.context["group_id"] = r.groupID
	r.context["group_epoch"] = strconv.FormatUint(r.groupEpoch, 10)
	return nil
}

// reset drops the statement's state; the output buffers are kept. The
// statement's execution group ends, and the server is told so it can drop
// the group's ties to a handler.
func (r *routineCall) reset() error {
	r.closeGroup()
	r.statementID, r.context = "", nil
	r.groupID, r.groupEpoch = "", 0
	return nil
}

// closeGroup tells the runtime, without waiting, that the group has ended.
func (r *routineCall) closeGroup() {
	if r.groupID == "" || r.groupEpoch == 0 || r.closer == nil {
		return
	}
	r.closer.CloseGroup(udf.LanguagePython, uint64(r.accountID), r.groupID)
}

func (r *routineCall) free() error {
	_ = r.reset()
	if r.out != nil {
		r.out.Free()
		r.out = nil
	}
	return nil
}

// routineValues is the value a call of a routine that returns several values
// yields: value index (1-based) of types. It is zero for a single-value
// routine.
type routineValues struct {
	types []types.Type
	index int
}

// routineValuesOf is the value a bound call f(...).k yields: its returned
// types and k are those of the plan function.
func routineValuesOf(f *planpb.Function) routineValues {
	if f.ValueIndex == 0 {
		return routineValues{}
	}
	values := routineValues{types: make([]types.Type, len(f.ReturnTypes)), index: int(f.ValueIndex)}
	for i, typ := range f.ReturnTypes {
		values.types[i] = planTypeToSQL(*typ)
	}
	return values
}

func validateRoutineCall(call *planpb.RoutineCall) error {
	return validateRoutineValueCall(call, routineValues{})
}

// validateRoutineValueCall validates call, which yields value values.index of
// a routine that returns several values, or its only value.
func validateRoutineValueCall(call *planpb.RoutineCall, values routineValues) error {
	if call == nil || call.FunctionRef == nil || call.FunctionRef.FunctionId == 0 ||
		call.FunctionRef.DatabaseId == 0 || call.FunctionRef.Revision == 0 || call.FunctionRef.NamespaceVersion == 0 {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: typed routine call has no exact FunctionRef")
	}
	if call.ReturnType.Id == int32(types.T_any) {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: typed routine call has no return descriptor")
	}
	if call.ContractVersion != udf.PythonPlanContractVersion || call.Language != udf.LanguagePython {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: unsupported typed routine call contract")
	}
	if call.Volatility != "VOLATILE" {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python routine must be VOLATILE")
	}
	if !call.MayError || call.SecurityMode != "INVOKER" || call.Leakproof {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python routine semantic contract is not supported")
	}
	if call.CallsiteId == "" || len(call.CallsiteId) > 256 || strings.ContainsAny(call.CallsiteId, "\r\n") {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: typed routine call has no valid callsite id")
	}
	if len(call.Context) != 0 {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: typed routine call contains execution context")
	}
	python := call.GetPython()
	if python == nil {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: typed routine call has no Python implementation")
	}
	if python.Source != "" {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: typed Python plan contains source; rebind from the current artifact contract")
	}
	if python.Handler == "" ||
		python.AbiContract != udf.PythonABIContract ||
		python.AdapterVersion != udf.PythonAdapterVersion ||
		python.SdkVersion != udf.PythonSDKVersion ||
		python.DefinitionSchemaVersion != udf.PythonDefinitionSchemaVersion {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: typed Python implementation contract is not supported")
	}
	if python.Mode != "SCALAR" && python.Mode != "VECTOR" {
		return udferr.Newf("python udf: unsupported typed call mode %q", python.Mode)
	}
	if python.NullPolicy != udf.NullCallHandler && python.NullPolicy != udf.NullReturnNull {
		return udferr.Newf("python udf: unsupported typed NULL policy %q", python.NullPolicy)
	}
	if call.NullPolicy != python.NullPolicy {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: typed call NULL policy does not match its implementation")
	}
	if !udf.IsSHA256Digest(python.ArtifactDigest) || !udf.IsSHA256Digest(python.EnvironmentDigest) {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: typed Python implementation has invalid artifact/environment digest")
	}
	if !udf.IsSHA256Digest(python.DefinitionFingerprint) {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: typed Python implementation has invalid definition fingerprint")
	}
	arguments := make([]pythonudf.TypeDescriptor, len(call.ArgumentTypes))
	for i, argumentType := range call.ArgumentTypes {
		if argumentType == nil {
			return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: typed Python argument %d is nil", i)
		}
		descriptor, err := function.NewPythonTypeDescriptor(planTypeToSQL(*argumentType))
		if err != nil {
			return errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: typed Python argument %d is unsupported", i)
		}
		arguments[i] = descriptor
	}
	returnTypes := values.types
	if values.index == 0 {
		returnTypes = []types.Type{planTypeToSQL(call.ReturnType)}
	} else if len(returnTypes) < 2 || values.index > len(returnTypes) ||
		!returnTypes[values.index-1].Eq(planTypeToSQL(call.ReturnType)) {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: typed Python call selects no value of its routine")
	}
	result := make([]pythonudf.TypeDescriptor, len(returnTypes))
	for i, typ := range returnTypes {
		descriptor, err := function.NewPythonTypeDescriptor(typ)
		if err != nil {
			return errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: typed Python return descriptor is unsupported")
		}
		result[i] = descriptor
	}
	fingerprint, err := pythonudf.DefinitionFingerprint(
		int(python.DefinitionSchemaVersion), python.Handler, python.Mode, python.NullPolicy,
		python.AbiContract, python.AdapterVersion, python.ArtifactDigest,
		python.EnvironmentDigest, python.SdkVersion, arguments, result,
	)
	if err != nil {
		return errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: invalid typed Python definition")
	}
	if fingerprint != python.DefinitionFingerprint {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: typed Python definition fingerprint mismatch")
	}

	return nil
}

// validateRoutineInputs checks that the evaluated arguments have the types
// the call was bound with.
func validateRoutineInputs(inputs []*vector.Vector, call *planpb.RoutineCall) error {
	if len(inputs) != len(call.ArgumentTypes) {
		return udferr.Newf("python udf: evaluated input count %d does not match routine argument count %d", len(inputs), len(call.ArgumentTypes))
	}
	for index, input := range inputs {
		if input == nil || input.GetType() == nil {
			return udferr.Newf("python udf: evaluated input vector %d has no type", index)
		}
		expected, err := function.NewPythonTypeDescriptor(planTypeToSQL(*call.ArgumentTypes[index]))
		if err != nil {
			return errutil.Wrapf(err, "python udf: invalid argument descriptor %d", index)
		}
		actual, err := function.NewPythonTypeDescriptor(*input.GetType())
		if err != nil {
			return errutil.Wrapf(err, "python udf: evaluated input vector %d has unsupported type", index)
		}
		expectedFingerprint, err := expected.Fingerprint()
		if err != nil {
			return err
		}
		actualFingerprint, err := actual.Fingerprint()
		if err != nil {
			return err
		}
		if expectedFingerprint != actualFingerprint {
			return udferr.Newf("python udf: evaluated input vector %d type %s does not match the frozen descriptor", index, input.GetType().DescString())
		}
	}
	return nil
}

func planTypeToSQL(typ planpb.Type) types.Type {
	return types.NewWithCharset(types.T(typ.Id), typ.Width, typ.Scale, uint8(typ.Charset))
}

// buildRoutineContext freezes the statement-visible values at the physical
// execution boundary. The plan carries only immutable routine metadata; it
// must not carry a statement identity or mutable session values because a
// prepared plan can outlive both.
func buildRoutineContext(proc *process.Process) (map[string]string, error) {
	if proc == nil || proc.Base == nil {
		return nil, udferr.Newf("python udf: process is unavailable for statement context")
	}
	context := make(map[string]string)
	// The current query id is stable for the statement and changes for every
	// prepared execution; NewInvocationTuple generates one only for internal
	// tests that have no query id. It is control metadata, never plan data.
	if queryID := proc.QueryId(); queryID != "" {
		context["statement_id"] = queryID
	} else {
		delete(context, "statement_id")
	}
	queryStart := proc.GetStmtProfile().GetQueryStart()
	if queryStart.IsZero() {
		// Internal/background processes do not always install a statement
		// profile. UnixTime is process-scoped and therefore deterministic for
		// the lifetime of that process; a real frontend statement always uses
		// its query start above.
		if proc.Base.UnixTime == 0 {
			return nil, udferr.Newf("python udf: statement timestamp is unavailable")
		}
		queryStart = time.Unix(0, proc.Base.UnixTime)
	}
	context["statement_timestamp_utc"] = strconv.FormatInt(queryStart.UTC().UnixMicro(), 10)

	location := proc.GetSessionInfo().TimeZone
	if location == nil {
		return nil, udferr.Newf("python udf: session timezone is unavailable")
	}
	zoneName := location.String()
	var timezoneErr error
	if zoneName == "" || zoneName == "SYSTEM" {
		return nil, udferr.Newf("python udf: session timezone is not a stable IANA identity")
	}
	if zoneName == "Local" {
		zoneName, location, timezoneErr = resolveSystemTimezone()
		if timezoneErr != nil {
			return nil, timezoneErr
		}
	}
	if zoneName == "FixedZone" {
		_, offset := queryStart.In(location).Zone()
		if offset%60 != 0 {
			return nil, udferr.Newf("python udf: fixed session timezone offset must be a whole number of minutes")
		}
		context["session_timezone_kind"] = "FIXED_OFFSET"
		context["session_timezone_offset_minutes"] = formatTimezoneOffsetMinutes(offset / 60)
		delete(context, "session_timezone_name")
		delete(context, "session_timezone_tzdb_version")
	} else {
		context["session_timezone_kind"] = "IANA"
		context["session_timezone_name"] = zoneName
		tzdbVersion, err := udf.TimezoneDatabaseVersion()
		if err != nil {
			return nil, err
		}
		context["session_timezone_tzdb_version"] = tzdbVersion
		delete(context, "session_timezone_offset_minutes")
	}

	mode := sessionSQLMode(proc)
	encodedMode, err := json.Marshal(mode)
	if err != nil {
		return nil, errutil.Wrapf(err, "python udf: encode sql_mode context")
	}
	context["sql_mode"] = string(encodedMode)
	info := proc.GetSessionInfo()
	context["current_user"] = info.User
	context["connection_collation"] = info.GetCollation()
	if info.Database != "" {
		context["current_database"] = info.Database
	} else {
		delete(context, "current_database")
	}
	if info.Role != "" {
		context["current_role"] = info.Role
	} else {
		delete(context, "current_role")
	}
	return context, nil
}

// resolveSystemTimezone turns the frontend's SYSTEM location into the IANA
// identity that is part of the Python call contract. time.Local intentionally
// hides that identity behind the name "Local"; accepting that name would make
// two workers interpret a DST boundary from different host configuration.
// Prefer an explicit TZ setting, then use the conventional /etc/localtime
// symlink. A regular localtime file has no portable IANA identity and fails
// closed until the deployment supplies one.
func resolveSystemTimezone() (string, *time.Location, error) {
	candidates := []string{strings.TrimSpace(os.Getenv("TZ"))}
	if link, err := os.Readlink("/etc/localtime"); err == nil {
		const marker = "/zoneinfo/"
		if index := strings.Index(link, marker); index >= 0 {
			candidates = append(candidates, link[index+len(marker):])
		}
	}
	for _, candidate := range candidates {
		candidate = strings.TrimPrefix(candidate, ":")
		candidate = strings.TrimPrefix(candidate, "posix/")
		candidate = strings.TrimPrefix(candidate, "right/")
		if candidate == "" || candidate == "Local" || candidate == "SYSTEM" || strings.HasPrefix(candidate, "/") || strings.Contains(candidate, "..") {
			continue
		}
		location, err := time.LoadLocation(candidate)
		if err == nil {
			return candidate, location, nil
		}
	}
	return "", nil, udferr.Newf("python udf: SYSTEM timezone has no stable IANA identity")
}

func formatTimezoneOffsetMinutes(offset int) string {
	if offset >= 0 {
		return "+" + strconv.Itoa(offset)
	}
	return strconv.Itoa(offset)
}

func sessionSQLMode(proc *process.Process) []string {
	value := ""
	if proc != nil && proc.GetSessionInfo() != nil {
		value = proc.GetSessionInfo().SqlMode
	}
	if proc != nil {
		if resolve := proc.GetResolveVariableFunc(); resolve != nil {
			if resolved, err := resolve("sql_mode", true, false); err == nil {
				if text, ok := resolved.(string); ok {
					value = text
				}
			}
		}
	}
	if value == process.EmptySqlModeSentinel {
		value = ""
	}
	seen := make(map[string]struct{})
	for _, item := range strings.FieldsFunc(value, func(r rune) bool { return r == ',' || r == ' ' || r == '\t' || r == '\n' || r == '\r' }) {
		item = strings.ToUpper(strings.TrimSpace(item))
		if item != "" {
			seen[item] = struct{}{}
		}
	}
	result := make([]string, 0, len(seen))
	for item := range seen {
		result = append(result, item)
	}
	sort.Strings(result)
	return result
}
