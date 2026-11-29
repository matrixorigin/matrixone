// Copyright 2021 - 2025 Matrix Origin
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

package function

import (
	"bytes"
	"context"
	"runtime"

	"github.com/matrixorigin/matrixone/pkg/common/async"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/datalink"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/mlai/onnx"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"go.uber.org/zap"
	"golang.org/x/sync/semaphore"
)

// maxOnnxModelBytes bounds a datalink-loaded model file (read fully into
// memory, outside proc.Mp, to build the session). It matches onnx.MaxModelBytes
// and the varbinary overload's inherent blob cap, so the model-size contract is
// identical for both overloads and session-construction transients stay
// bounded by the same constant.
const maxOnnxModelBytes = int64(onnx.MaxModelBytes)

type onnxSessionPool struct {
	live, builders *semaphore.Weighted
}

var onnxSessions = onnxSessionPool{
	live:     semaphore.NewWeighted(int64(4 * runtime.GOMAXPROCS(0))),
	builders: semaphore.NewWeighted(int64(runtime.GOMAXPROCS(0))),
}

type boundedOnnxSession struct {
	*onnx.Session
	release func()
}

func (s *boundedOnnxSession) Close() error {
	if s.release != nil {
		defer s.release()
	}
	return s.Session.Close()
}

// Sessions owned by deadline-bound queries reserve capacity for late native
// teardown. A query might hold other sessions already, so only builders wait.
func (p onnxSessionPool) build(ctx context.Context, model []byte, borrowed bool,
	create func([]byte) (*onnx.Session, error)) (*boundedOnnxSession, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(model) > onnx.MaxModelBytes {
		return nil, moerr.NewInvalidInputNoCtxf("onnx: model is %d bytes, exceeds the %d MB limit", len(model), onnx.MaxModelBytes>>20)
	}
	if process.StatementTimeoutFromContext(ctx) == process.StatementTimeoutNone {
		session, err := create(model)
		if err != nil {
			return nil, err
		}
		return &boundedOnnxSession{Session: session}, nil
	}
	if !p.live.TryAcquire(1) {
		return nil, moerr.NewResourceExhaustedf(ctx, "ONNX session limit reached on this CN")
	}
	if err := p.builders.Acquire(ctx, 1); err != nil {
		p.live.Release(1)
		return nil, err
	}
	releaseBuilder := func() { p.builders.Release(1) }
	construct := func(ctx context.Context) (result *boundedOnnxSession, err error) {
		defer func() {
			if result == nil {
				p.live.Release(1)
			}
		}()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		session, err := create(model)
		if err != nil {
			return nil, err
		}
		return &boundedOnnxSession{Session: session, release: func() { p.live.Release(1) }}, nil
	}
	if borrowed {
		model = bytes.Clone(model)
	}
	return async.Await(ctx, releaseBuilder, construct, func(s *boundedOnnxSession) {
		if s != nil {
			_ = s.Close()
		}
	})
}

// onnx_run(model, input, input_shape, output_shape) evaluates an ONNX model.
//
//	model        - varbinary model bytes, or a datalink to a model file in a stage
//	input        - json flat array of scalars for the input tensor
//	input_shape  - json shape, e.g. '{"dim":[1,1,4],"dtype":"float32"}'
//	output_shape - json shape of the (single) tensor output, or NULL when the
//	               output is not a plain tensor (returns whatever the model
//	               produced, keyed by output name)
//
// The operator caches one onnx.Session per expression instance and reuses it
// across rows; the session is closed when the expression executor is freed
// (Close) or reset for the next query (Reset). See the serial/serial_full
// builtins for the same newOpWithFree lifecycle.
type opOnnxRun struct {
	sess      *boundedOnnxSession
	queryDone <-chan struct{}
	lastArg   []byte // raw model argument (datalink string or bytes) of the cached session
	hasArg    bool

	// Parsed-shape caches: the shape arguments are almost always constant
	// literals, so avoid re-parsing their json on every row.
	inShapeRaw  []byte
	inShape     *onnx.Shape
	outShapeRaw []byte
	outShape    *onnx.Shape
}

func newOpOnnxRun() *opOnnxRun {
	return &opOnnxRun{}
}

// Close releases the cached session (freeFn).
func (op *opOnnxRun) Close() error {
	sess, queryDone := op.sess, op.queryDone
	*op = opOnnxRun{}
	if sess == nil {
		return nil
	}
	if sess.release == nil || queryDone == nil {
		return sess.Close()
	}
	done := make(chan error, 1)
	go func() {
		err := sess.Close()
		if err != nil {
			logutil.Error("onnx: session cleanup failed", zap.Error(err))
		}
		done <- err
	}()
	select {
	case err := <-done:
		return err
	case <-queryDone:
		return nil
	}
}

// cachedShape parses a shape json, memoizing on the raw bytes. raw/shape are
// the op's cache slots for this argument position.
func cachedShape(raw *[]byte, shape **onnx.Shape, js []byte) (*onnx.Shape, error) {
	if *shape != nil && bytes.Equal(*raw, js) {
		return *shape, nil
	}
	s, err := onnx.ParseShape(js)
	if err != nil {
		return nil, err
	}
	*raw = append((*raw)[:0], js...) // copy: GetStrValue bytes are not owned
	*shape = s
	return s, nil
}

// Reset drops the cached session so the next query rebuilds it (resetFn).
func (op *opOnnxRun) Reset() error {
	return op.Close()
}

// ensureSession (re)builds the cached session when the raw model argument
// changes. The common case is a constant model argument (a datalink literal or
// a constant varbinary): the session is built once on the first row and reused
// for every subsequent row. When the argument vector is const we skip the
// per-row bytes.Equal entirely (it is O(model size) — meaningful for a large
// varbinary model) and also skip retaining a copy of the argument.
func (op *opOnnxRun) ensureSession(proc *process.Process, rawArg []byte, isDatalink, isConst bool) error {
	ctx := proc.Ctx
	if op.sess != nil {
		if isConst || (op.hasArg && bytes.Equal(op.lastArg, rawArg)) {
			return nil
		}
		if err := op.Close(); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	model := rawArg
	if isDatalink {
		dl, err := datalink.NewDatalink(string(rawArg), proc)
		if err != nil {
			return err
		}
		size := dl.Size
		if size < 0 {
			entry, err := dl.StatFile(proc)
			if err != nil {
				return err
			}
			if dl.Offset > entry.Size {
				return moerr.NewInternalError(ctx, "offset exceeds file size")
			}
			size = entry.Size - dl.Offset
		}
		if size > maxOnnxModelBytes {
			return moerr.NewInvalidInputNoCtxf("onnx: model file is %d bytes, exceeds the %d MB limit", size, maxOnnxModelBytes>>20)
		}
		model, err = dl.GetBytesLimit(proc, maxOnnxModelBytes)
		if err != nil {
			return err
		}
	}
	session, err := onnxSessions.build(ctx, model, !isDatalink, onnx.NewSession)
	if err != nil {
		return err
	}
	op.sess, op.queryDone = session, ctx.Done()
	if !isConst {
		op.lastArg, op.hasArg = bytes.Clone(rawArg), true
	}
	return nil
}

func (op *opOnnxRun) onnxRun(params []*vector.Vector, result vector.FunctionResultWrapper,
	proc *process.Process, length int, selectList *FunctionSelectList) error {
	if proc.Ctx == nil {
		return moerr.NewInternalErrorNoCtx("onnx: missing query context")
	}
	op.queryDone = proc.Ctx.Done()
	if err := onnx.Available(proc.Ctx); err != nil {
		return err
	}

	rs := vector.MustFunctionResult[types.Varlena](result)
	pModel := vector.GenerateFunctionStrParameter(params[0])
	pInput := vector.GenerateFunctionStrParameter(params[1])
	pInShape := vector.GenerateFunctionStrParameter(params[2])
	pOutShape := vector.GenerateFunctionStrParameter(params[3])
	// The datalink overload may be coerced to the varbinary overload by
	// function resolution, in which case the model argument arrives as the
	// datalink URL string rather than as type T_datalink. Detect a datalink by
	// its URL scheme as well; a real ONNX model (protobuf) never begins with
	// one of these ASCII schemes.
	declaredDatalink := params[0].GetType().Oid == types.T_datalink
	modelIsConst := params[0].IsConst()

	if selectList.IgnoreAllRow() {
		rs.AddNullRange(0, uint64(length))
		return nil
	}

	for i := uint64(0); i < uint64(length); i++ {
		if selectList.Contains(i) {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}

		modelArg, mnull := pModel.GetStrValue(i)
		inputJSON, inull := pInput.GetStrValue(i)
		inShapeJSON, snull := pInShape.GetStrValue(i)
		if mnull || inull || snull {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}

		inShape, err := cachedShape(&op.inShapeRaw, &op.inShape, inShapeJSON)
		if err != nil {
			return err
		}
		// A NULL output_shape means "non-tensor output": return whatever the
		// model produced.
		var outShape *onnx.Shape
		if outShapeJSON, onull := pOutShape.GetStrValue(i); !onull {
			outShape, err = cachedShape(&op.outShapeRaw, &op.outShape, outShapeJSON)
			if err != nil {
				return err
			}
		}

		isDatalink := declaredDatalink || looksLikeDatalink(modelArg)
		if err := op.ensureSession(proc, modelArg, isDatalink, modelIsConst); err != nil {
			return err
		}
		out, err := op.sess.Run(proc.Ctx, inputJSON, inShape, outShape)
		if err != nil {
			return err
		}
		// Run returns a value tree of ByteJson-native scalars; encode it
		// directly as a T_json (ByteJson) value — no json-text round-trip.
		bj, err := bytejson.CreateByteJSON(out)
		if err != nil {
			return err
		}
		dt, err := bj.Marshal()
		if err != nil {
			return err
		}
		// Enforce the blob cap on the encoded result explicitly: AppendBytes
		// does not check types.MaxBlobLen itself, and the element budget bounds
		// count, not encoded width (e.g. long map keys).
		if len(dt) > int(types.MaxBlobLen) {
			return moerr.NewInvalidInputNoCtxf(
				"onnx: encoded result is %d bytes, exceeds the %d-byte blob limit", len(dt), types.MaxBlobLen)
		}
		if err := rs.AppendBytes(dt, false); err != nil {
			return err
		}
	}
	return nil
}

// datalinkSchemes are the URL schemes datalink understands. Used to recognize a
// datalink argument that was coerced to varbinary/varchar by function
// resolution (see the comment in onnxRun).
var datalinkSchemes = []string{"file://", "stage://", "hdfs://", "s3://"}

func looksLikeDatalink(arg []byte) bool {
	for _, s := range datalinkSchemes {
		if len(arg) >= len(s) && string(arg[:len(s)]) == s {
			return true
		}
	}
	return false
}
