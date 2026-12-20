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

package message

import (
	"context"
	"errors"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// JoinMapResultKind identifies the terminal state of a join-map dependency.
//
// A result is deliberately not represented by a (*JoinMap, error) pair.  A
// nil JoinMap is a valid successful result (an empty build), while a
// JoinMapBuildError is a failed build.  Keeping the state explicit prevents a
// failed producer from being observed as an empty build by one of the
// broadcast consumers.
type JoinMapResultKind uint8

const (
	JoinMapResultUnfinalized JoinMapResultKind = iota
	JoinMapResultSuccess
	JoinMapResultBuildError
	JoinMapResultStopped
)

// JoinMapBuildError is the immutable, typed error published by a failed
// HashBuild.  The error is snapshotted when it is constructed; consumers get a
// fresh moerr clone through AsMoErr so a caller cannot mutate the value seen by
// another broadcast consumer.
//
// A build that stops because its pipeline context was canceled is not a build
// failure: it is cleanup fallout.  Such an error keeps its cancellation
// identity in contextErr instead of being laundered into an ErrInternal
// "internal error: context canceled".  Scope aggregation only demotes
// cancellation-shaped results, so laundering the identity would let cleanup
// fallout outrank the execution error that canceled the pipeline.
type JoinMapBuildError struct {
	err        *moerr.Error
	contextErr error
	message    string
}

var _ error = new(JoinMapBuildError)

// NewJoinMapBuildError snapshots err as a typed build error.  Substantive
// errors keep their stable MatrixOne code; a pure cancellation tree keeps its
// cancellation identity so scope aggregation can recover the causal execution
// error from the canceled pipeline context.  Other non-moerr errors are
// converted to a stable internal MatrixOne error.
func NewJoinMapBuildError(err error) *JoinMapBuildError {
	if err == nil {
		err = moerr.NewInternalErrorNoCtx("hash build failed without an error")
	}
	cause, diagnostic := moerr.PipelineErrorForTransfer(err)
	// Keep both local cancellation identities for errors.Is. The wire has
	// room for just one code, with deadline taking precedence.
	if moerr.IsPipelineInterruption(cause) || errors.Is(cause, context.DeadlineExceeded) {
		canceled := errors.Is(diagnostic, context.Canceled)
		deadline := errors.Is(diagnostic, context.DeadlineExceeded)
		var identity error
		switch {
		case canceled && deadline:
			identity = errors.Join(context.Canceled, context.DeadlineExceeded)
		case deadline:
			identity = context.DeadlineExceeded
		case canceled:
			identity = context.Canceled
		}
		if identity != nil {
			result := &JoinMapBuildError{contextErr: identity, message: diagnostic.Error()}
			var interrupted *moerr.Error
			if errors.As(diagnostic, &interrupted) && interrupted.ErrorCode() == moerr.ErrQueryInterrupted {
				result.err = cloneMoErr(interrupted)
			}
			return result
		}
	}
	var me *moerr.Error
	if errors.As(cause, &me) {
		return &JoinMapBuildError{err: cloneMoErr(me)}
	}
	return &JoinMapBuildError{err: moerr.NewInternalErrorNoCtx(diagnostic.Error())}
}

func cloneMoErr(src *moerr.Error) *moerr.Error {
	if src == nil {
		return moerr.NewInternalErrorNoCtx("hash build failed without an error")
	}
	data, err := src.MarshalBinary()
	if err != nil {
		return moerr.NewInternalErrorNoCtx(src.Error())
	}
	dst := new(moerr.Error)
	if err := dst.UnmarshalBinary(data); err != nil {
		return moerr.NewInternalErrorNoCtx(src.Error())
	}
	// moerr's binary form intentionally omits Detail.  Keep it as part of the
	// immutable snapshot because memory-admission errors often put useful,
	// safe metadata there.
	dst.SetDetail(src.Detail())
	return dst
}

func (e *JoinMapBuildError) Error() string {
	if e == nil {
		return "hash build failed"
	}
	if e.contextErr != nil {
		if e.message != "" {
			return e.message
		}
		return e.contextErr.Error()
	}
	if e.err == nil {
		return "hash build failed"
	}
	return e.err.Error()
}

// Unwrap lets errors.As/errors.Is inspect either the MatrixOne error or the
// preserved cancellation identity while keeping the published BuildError as
// the outer, typed terminal value.
func (e *JoinMapBuildError) Unwrap() error {
	if e != nil && e.contextErr != nil {
		if errors.Is(e.contextErr, context.DeadlineExceeded) {
			if errors.Is(e.contextErr, context.Canceled) {
				// errors.Join exposes its backing child slice through Unwrap.  Return a
				// fresh value so one broadcast consumer cannot mutate another's view.
				return errors.Join(context.Canceled, context.DeadlineExceeded)
			}
			return context.DeadlineExceeded
		}
		return context.Canceled
	}
	return e.AsMoErr()
}

// As preserves the pre-existing errors.As contract for MatrixOne errors while
// Unwrap carries the cancellation identity for scope arbitration.  Each caller
// receives an independent moerr snapshot.
func (e *JoinMapBuildError) As(target any) bool {
	me, ok := target.(**moerr.Error)
	if !ok {
		return false
	}
	*me = e.AsMoErr()
	return true
}

func (e *JoinMapBuildError) ErrorCode() uint16 {
	if e == nil {
		return moerr.ErrInternal
	}
	if e.contextErr != nil {
		if errors.Is(e.contextErr, context.DeadlineExceeded) {
			return moerr.ErrRPCTimeout
		}
		return moerr.ErrQueryInterrupted
	}
	if e.err == nil {
		return moerr.ErrInternal
	}
	return e.err.ErrorCode()
}

func (e *JoinMapBuildError) Detail() string {
	if e == nil || e.err == nil {
		return ""
	}
	return e.err.Detail()
}

// AsMoErr returns an independent typed moerr snapshot for the caller.
func (e *JoinMapBuildError) AsMoErr() *moerr.Error {
	if e == nil {
		return moerr.NewInternalErrorNoCtx("hash build failed")
	}
	if e.contextErr != nil {
		var me *moerr.Error
		if errors.Is(e.contextErr, context.DeadlineExceeded) {
			me = moerr.NewRPCTimeout(context.Background())
		} else {
			me = moerr.NewQueryInterrupted(context.Background())
		}
		me.SetDetail(e.Detail())
		return me
	}
	if e.err == nil {
		return moerr.NewInternalErrorNoCtx(e.Error())
	}
	return cloneMoErr(e.err)
}

// AsError returns the immutable cancellation wrapper when cancellation
// identity must survive errors.Is, or a fresh moerr clone for substantive
// failures.  Execution operators should propagate this value to their scope so
// cleanup fallout cannot outrank the error that canceled the pipeline.
func (e *JoinMapBuildError) AsError() error {
	if e != nil && e.contextErr != nil {
		return e
	}
	return e.AsMoErr()
}

// JoinMapResult is the immutable terminal dependency value shared by all
// consumers of a broadcast JoinMap.  Its zero value is intentionally
// unfinalized and must never be used as a terminal result.
type JoinMapResult struct {
	kind     JoinMapResultKind
	joinMap  *JoinMap
	buildErr *JoinMapBuildError
	stop     *moerr.PipelineStop
}

// NewJoinMapResult creates a successful terminal result.  A nil map means a
// true empty build and remains distinct from a BuildError result.
func NewJoinMapResult(jm *JoinMap) JoinMapResult {
	return JoinMapResult{kind: JoinMapResultSuccess, joinMap: jm}
}

// NewJoinMapBuildErrorResult creates a failed terminal result.
func NewJoinMapBuildErrorResult(err error) JoinMapResult {
	return JoinMapResult{kind: JoinMapResultBuildError, buildErr: NewJoinMapBuildError(err)}
}

// NewJoinMapStoppedResult records a revoked build before it produced a complete
// JoinMap. The cancellation belongs to the producer's downstream owner.
func NewJoinMapStoppedResult(stop *moerr.PipelineStop) JoinMapResult {
	return JoinMapResult{kind: JoinMapResultStopped, stop: stop}
}

func (r JoinMapResult) Kind() JoinMapResultKind {
	return r.kind
}

func (r JoinMapResult) Finalized() bool {
	return r.kind == JoinMapResultSuccess || r.kind == JoinMapResultBuildError ||
		r.kind == JoinMapResultStopped && r.stop != nil
}

func (r JoinMapResult) IsSuccess() bool {
	return r.kind == JoinMapResultSuccess
}

func (r JoinMapResult) IsEmpty() bool {
	return r.kind == JoinMapResultSuccess && r.joinMap == nil
}

func (r JoinMapResult) IsBuildError() bool {
	return r.kind == JoinMapResultBuildError && r.buildErr != nil
}

func (r JoinMapResult) JoinMap() *JoinMap {
	if !r.IsSuccess() {
		return nil
	}
	return r.joinMap
}

func (r JoinMapResult) BuildError() *JoinMapBuildError {
	if !r.IsBuildError() {
		return nil
	}
	return r.buildErr
}

// Err returns the terminal error, or nil for successful results.
func (r JoinMapResult) Err() error {
	if r.stop != nil {
		return moerr.NewInternalErrorNoCtx("join map build stopped before publishing its result")
	}
	if e := r.BuildError(); e != nil {
		return e
	}
	return nil
}
