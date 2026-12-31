// Copyright 2021 Matrix Origin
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

package logutil

import (
	"context"
	"io"
	"sync/atomic"

	"go.uber.org/zap"
	"go.uber.org/zap/buffer"
	"go.uber.org/zap/zapcore"
)

var gLogConfigs atomic.Value

// EnableLog to get log config's !DisableLog
func EnableLog() bool {
	return !gLogConfigs.Load().(*LogConfig).DisableLog
}

func EnableStoreDB() bool {
	return !gLogConfigs.Load().(*LogConfig).DisableStore
}

func setGlobalLogConfig(cfg *LogConfig) {
	gLogConfigs.Store(cfg)
}

func getGlobalLogConfig() *LogConfig {
	return gLogConfigs.Load().(*LogConfig)
}

type ZapSink struct {
	enc zapcore.Encoder
	out zapcore.WriteSyncer
}

// zapReporter should be trace.ReportZap
var zapReporter atomic.Value

// contextField should be trace.ContextField function
var contextField atomic.Value

type TraceReporter struct {
	ReportZap    reportZapFunc
	ContextField contextFieldFunc
}

type reportZapFunc func(zapcore.Encoder, zapcore.Entry, []zapcore.Field) (*buffer.Buffer, error)
type contextFieldFunc func(context.Context) zap.Field

// Zap frees the returned buffer after writing to the trace sink. Until the
// reporter is installed, reuse the pool across entries, never a live buffer.
var noopReportBuffers = buffer.NewPool()

func noopReportZap(zapcore.Encoder, zapcore.Entry, []zapcore.Field) (*buffer.Buffer, error) {
	return noopReportBuffers.Get(), nil
}

func noopContextField(context.Context) zap.Field { return zap.String("span", "{}") }

func SetLogReporter(r *TraceReporter) {
	if r.ReportZap != nil {
		zapReporter.Store(r.ReportZap)
	}
	if r.ContextField != nil {
		contextField.Store(r.ContextField)
	}
}

func GetReportZapFunc() reportZapFunc {
	return zapReporter.Load().(reportZapFunc)
}

func GetContextFieldFunc() contextFieldFunc {
	return contextField.Load().(contextFieldFunc)
}

var _ zapcore.Encoder = (*TraceLogEncoder)(nil)

type TraceLogEncoder struct {
	zapcore.Encoder
	spanContextField zap.Field
	discardable      bool
}

func (e *TraceLogEncoder) Clone() zapcore.Encoder {
	return &TraceLogEncoder{
		Encoder: e.Encoder.Clone(),
	}
}

var SpanFieldKey atomic.Value

func (e *TraceLogEncoder) AddObject(key string, val zapcore.ObjectMarshaler) error {
	if key == SpanFieldKey.Load().(string) {
		//e.sp = obj.(*trace.SpanContext)
		e.spanContextField = zap.Object(key, val)
		return nil
	}
	return e.Encoder.AddObject(key, val)
}

// AddBool implements zapcore.ObjectEncoder, hook zapcore.Core's With(...) api
func (e *TraceLogEncoder) AddBool(key string, value bool) {
	if key == MOInternalFiledKeyDiscardable {
		e.discardable = true
	}
}

func (e *TraceLogEncoder) EncodeEntry(entry zapcore.Entry, fields []zapcore.Field) (*buffer.Buffer, error) {
	if e.spanContextField.Key == SpanFieldKey.Load().(string) {
		fields = append(fields, e.spanContextField)
	}
	if e.discardable {
		fields = append(fields, Discardable())
	}
	for _, v := range fields {
		if v.Type == zapcore.BoolType && v.Key == MOInternalFiledKeyNoopReport {
			return e.Encoder.EncodeEntry(entry, fields[:0])
		}
	}
	return GetReportZapFunc()(e.Encoder, entry, fields)
}

const MOInternalFiledKeyNoopReport = "MOInternalFiledKeyNoopReport"

// MOInternalFiledKeyDiscardable mark
const MOInternalFiledKeyDiscardable = "MODiscardable"

func newTraceLogEncoder() *TraceLogEncoder {
	// default like zap.NewProductionEncoderConfig(), but clean core-elems ENCODE
	e := &TraceLogEncoder{
		Encoder: zapcore.NewJSONEncoder(
			zapcore.EncoderConfig{
				StacktraceKey:  "",
				SkipLineEnding: true,
				LineEnding:     zapcore.DefaultLineEnding,
				EncodeLevel:    zapcore.LowercaseLevelEncoder,
				EncodeTime:     zapcore.EpochTimeEncoder,
				EncodeDuration: zapcore.SecondsDurationEncoder,
				EncodeCaller:   zapcore.ShortCallerEncoder,
			}),
	}
	return e
}

func getTraceLogSinks() (zapcore.Encoder, zapcore.WriteSyncer) {
	return newTraceLogEncoder(), zapcore.AddSync(io.Discard)
}

func init() {
	SpanFieldKey.Store("__MO_NOT_SET_SPAN")
}
