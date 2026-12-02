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

package write

import (
	"context"
	"errors"
	"io"
	"math"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/parquet-go/parquet-go/compress"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/iceberg/api"
)

const (
	defaultTargetFileSizeBytes int64 = 128 * 1024 * 1024
	defaultMaxOpenFiles              = 8
)

type DataFileOutputFactory interface {
	CreateDataFile(ctx context.Context, location string) (io.WriteCloser, error)
}

type DataFileMemoryAvailability interface {
	AvailableMemory() (remaining int64, limited bool)
}

type DataFileOutputFactoryFunc func(ctx context.Context, location string) (io.WriteCloser, error)

func (f DataFileOutputFactoryFunc) CreateDataFile(ctx context.Context, location string) (io.WriteCloser, error) {
	return f(ctx, location)
}

type DataFileOutputAborter interface {
	Abort() error
}

// DataFileOutputMetadata lets a sink account for the frozen metadata of a
// nonempty file. PrepareDataFile runs before publication and may reject it.
// DataFilePublished runs only after Close succeeds and does no I/O.
type DataFileOutputMetadata interface {
	PrepareDataFile(api.DataFile) error
	DataFilePublished()
}

type FanoutWriterConfig struct {
	ParquetOptions      ParquetOptions
	Schema              api.Schema
	PartitionSpec       api.PartitionSpec
	TableLocation       string
	DataDir             string
	WriterID            string
	TargetFileSizeBytes int64
	MaxOpenFiles        int
	TimeZone            *time.Location
}

type FanoutParquetDataWriter struct {
	cfg     FanoutWriterConfig
	factory DataFileOutputFactory
	codec   compress.Codec
	active  map[string]*activeDataFileWriter
	files   []api.DataFile
	orphans []string
	seq     int64
	useSeq  uint64
	closed  bool
	// Sum of ApproxSize across active writers, saturated at MaxInt64. Only
	// this fanout owner mutates its writers; pressure checks can read it in O(1).
	activeSize int64
}

type activeDataFileWriter struct {
	location string
	sink     io.WriteCloser
	writer   *ParquetDataWriter
	lastUsed uint64
}

func NewFanoutParquetDataWriter(ctx context.Context, cfg FanoutWriterConfig, factory DataFileOutputFactory) (*FanoutParquetDataWriter, error) {
	if strings.TrimSpace(cfg.TableLocation) == "" {
		return nil, api.NewError(api.ErrConfigInvalid, "Iceberg fanout writer requires a table location", nil)
	}
	if factory == nil {
		return nil, api.NewError(api.ErrConfigInvalid, "Iceberg fanout writer requires an output factory", nil)
	}
	if cfg.TargetFileSizeBytes <= 0 {
		cfg.TargetFileSizeBytes = defaultTargetFileSizeBytes
	}
	if cfg.MaxOpenFiles <= 0 {
		cfg.MaxOpenFiles = defaultMaxOpenFiles
	}
	if cfg.TimeZone == nil {
		cfg.TimeZone = time.UTC
	}
	return &FanoutParquetDataWriter{
		cfg:     cfg,
		factory: factory,
		codec:   cfg.ParquetOptions.compression(),
		active:  make(map[string]*activeDataFileWriter),
	}, nil
}

func (w *FanoutParquetDataWriter) WriteBatch(ctx context.Context, attrs []string, bat *batch.Batch) error {
	if w == nil {
		return api.NewError(api.ErrConfigInvalid, "Iceberg fanout writer is not initialized", nil)
	}
	if w.closed {
		return api.NewError(api.ErrConfigInvalid, "Iceberg fanout writer is already closed", nil)
	}
	if bat == nil || bat.RowCount() == 0 {
		return nil
	}
	if len(attrs) != len(bat.Vecs) {
		return moerr.NewInvalidInputf(ctx, "Iceberg fanout writer attrs/vector mismatch: attrs=%d vectors=%d", len(attrs), len(bat.Vecs))
	}
	fieldLookup, err := newSchemaFieldLookup(w.cfg.Schema.Fields)
	if err != nil {
		return err
	}
	for rowIdx := 0; rowIdx < bat.RowCount(); rowIdx++ {
		if err := w.relieveMemoryPressure(ctx); err != nil {
			return err
		}
		partition, err := partitionForBatchRow(ctx, w.cfg.Schema, w.cfg.PartitionSpec, fieldLookup, attrs, bat, rowIdx, w.cfg.TimeZone)
		if err != nil {
			return err
		}
		key := partitionKey(partition, w.cfg.PartitionSpec)
		active, err := w.openForPartition(ctx, key, partition)
		if err != nil {
			return err
		}
		before := active.writer.ApproxSize()
		err = active.writer.WriteRows(ctx, attrs, bat, []int{rowIdx})
		w.activeSize = saturatingWriterAdd(w.activeSize, active.writer.ApproxSize()-before)
		if err != nil {
			return err
		}
		if active.writer.ApproxSize() >= w.cfg.TargetFileSizeBytes {
			if err := w.closeActive(ctx, key); err != nil {
				return err
			}
		}
		if err := w.relieveMemoryPressure(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (w *FanoutParquetDataWriter) Close(ctx context.Context) ([]api.DataFile, error) {
	if w == nil {
		return nil, api.NewError(api.ErrConfigInvalid, "Iceberg fanout writer is not initialized", nil)
	}
	if w.closed {
		return cloneDataFiles(w.files), nil
	}
	keys := make([]string, 0, len(w.active))
	for key := range w.active {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		if err := w.closeActive(ctx, key); err != nil {
			return nil, err
		}
	}
	w.closed = true
	return cloneDataFiles(w.files), nil
}

func (w *FanoutParquetDataWriter) Abort(ctx context.Context) error {
	if w == nil || w.closed {
		return nil
	}
	var firstErr error
	for key, active := range w.active {
		if aborter, ok := active.sink.(DataFileOutputAborter); ok {
			if err := aborter.Abort(); err != nil {
				w.orphans = append(w.orphans, active.location)
				if firstErr == nil {
					firstErr = api.WrapError(api.ErrObjectIO, "Iceberg fanout writer failed to abort data file", map[string]string{"location": api.RedactPath(active.location)}, err)
				}
			}
		} else {
			w.orphans = append(w.orphans, active.location)
			if err := active.sink.Close(); err != nil && firstErr == nil {
				firstErr = api.WrapError(api.ErrObjectIO, "Iceberg fanout writer failed to close aborted data file", map[string]string{"location": api.RedactPath(active.location)}, err)
			}
		}
		delete(w.active, key)
	}
	w.activeSize = 0
	w.closed = true
	return firstErr
}

func (w *FanoutParquetDataWriter) OrphanPaths() []string {
	if w == nil {
		return nil
	}
	seen := make(map[string]struct{}, len(w.files)+len(w.orphans))
	out := make([]string, 0, len(w.files)+len(w.orphans))
	for _, file := range w.files {
		path := strings.TrimSpace(file.FilePath)
		if path == "" {
			continue
		}
		if _, ok := seen[path]; ok {
			continue
		}
		seen[path] = struct{}{}
		out = append(out, path)
	}
	for _, candidate := range w.orphans {
		path := strings.TrimSpace(candidate)
		if path == "" {
			continue
		}
		if _, ok := seen[path]; ok {
			continue
		}
		seen[path] = struct{}{}
		out = append(out, path)
	}
	return out
}

func (w *FanoutParquetDataWriter) openForPartition(ctx context.Context, key string, partition map[string]any) (*activeDataFileWriter, error) {
	if active := w.active[key]; active != nil {
		w.touch(active)
		return active, nil
	}
	if len(w.active) >= w.cfg.MaxOpenFiles {
		if err := w.closeLeastRecentlyUsed(ctx); err != nil {
			return nil, err
		}
	}
	partitionPath := partitionPathForSpec(partition, w.cfg.PartitionSpec)
	location := w.nextDataFileLocation(partitionPath)
	sink, err := w.factory.CreateDataFile(ctx, location)
	if err != nil {
		return nil, api.WrapError(api.ErrObjectIO, "Iceberg fanout writer failed to create data file", map[string]string{"location": api.RedactPath(location)}, err)
	}
	writer, err := newParquetDataWriter(ctx, DataWriterConfig{
		Schema:         w.cfg.Schema,
		ParquetOptions: w.cfg.ParquetOptions,
		PartitionSpec:  w.cfg.PartitionSpec,
		FilePath:       location,
		TimeZone:       w.cfg.TimeZone,
	}, sink, w.codec)
	if err != nil {
		cleanupErr := abortDataFileSink(sink, location)
		if cleanupErr != nil {
			w.orphans = append(w.orphans, location)
		}
		if _, canAbort := sink.(DataFileOutputAborter); !canAbort {
			w.orphans = append(w.orphans, location)
		}
		return nil, errors.Join(err, cleanupErr)
	}
	active := &activeDataFileWriter{location: location, sink: sink, writer: writer}
	w.touch(active)
	w.active[key] = active
	w.activeSize = saturatingWriterAdd(w.activeSize, writer.ApproxSize())
	return active, nil
}

func (w *FanoutParquetDataWriter) touch(active *activeDataFileWriter) {
	w.useSeq++
	active.lastUsed = w.useSeq
}

func (w *FanoutParquetDataWriter) leastRecentlyUsed(nonempty bool) (string, bool) {
	var oldestKey string
	var oldestUse uint64
	found := false
	for key, active := range w.active {
		if nonempty && active.writer.rows == 0 {
			continue
		}
		if !found || active.lastUsed < oldestUse || active.lastUsed == oldestUse && key < oldestKey {
			oldestKey, oldestUse, found = key, active.lastUsed, true
		}
	}
	return oldestKey, found
}

func (w *FanoutParquetDataWriter) closeLeastRecentlyUsed(ctx context.Context) error {
	key, found := w.leastRecentlyUsed(false)
	if !found {
		return nil
	}
	return w.closeActive(ctx, key)
}

func (w *FanoutParquetDataWriter) relieveMemoryPressure(ctx context.Context) error {
	availability, ok := w.factory.(DataFileMemoryAvailability)
	if !ok {
		return nil
	}
	for {
		remaining, limited := availability.AvailableMemory()
		if !limited {
			return nil
		}
		if remaining < 0 {
			remaining = 0
		}
		if w.activeSize < remaining/4 {
			return nil
		}
		key, found := w.leastRecentlyUsed(true)
		if !found {
			return nil
		}
		if err := w.closeActive(ctx, key); err != nil {
			return err
		}
	}
}

func abortDataFileSink(sink io.WriteCloser, location string) error {
	if aborter, ok := sink.(DataFileOutputAborter); ok {
		if err := aborter.Abort(); err != nil {
			return api.WrapError(api.ErrObjectIO, "Iceberg fanout writer failed to abort data file", map[string]string{"location": api.RedactPath(location)}, err)
		}
		return nil
	}
	if err := sink.Close(); err != nil {
		return api.WrapError(api.ErrObjectIO, "Iceberg fanout writer failed to close aborted data file", map[string]string{"location": api.RedactPath(location)}, err)
	}
	return nil
}

func (w *FanoutParquetDataWriter) closeActive(ctx context.Context, key string) error {
	active := w.active[key]
	if active == nil {
		return nil
	}
	size := active.writer.ApproxSize()
	file, writerErr := active.writer.Close(ctx)
	delete(w.active, key)
	if w.activeSize == math.MaxInt64 {
		// Subtraction cannot recover a saturated sum. Recompute only on this
		// exceptional removal path, never on the per-row pressure check.
		w.activeSize = 0
		for _, remaining := range w.active {
			w.activeSize = saturatingWriterAdd(w.activeSize, remaining.writer.ApproxSize())
		}
	} else {
		w.activeSize -= size
	}
	metadata, accountsForMetadata := active.sink.(DataFileOutputMetadata)
	if writerErr == nil && file.RecordCount > 0 && accountsForMetadata {
		writerErr = metadata.PrepareDataFile(file)
	}
	if writerErr != nil {
		cleanupErr := abortDataFileSink(active.sink, active.location)
		if _, canAbort := active.sink.(DataFileOutputAborter); !canAbort || cleanupErr != nil {
			w.orphans = append(w.orphans, active.location)
		}
		return errors.Join(writerErr, cleanupErr)
	}
	closeErr := active.sink.Close()
	if closeErr != nil {
		w.orphans = append(w.orphans, active.location)
		return api.WrapError(api.ErrObjectIO, "Iceberg fanout writer failed to close data file", map[string]string{"location": api.RedactPath(active.location)}, closeErr)
	}
	if file.RecordCount > 0 {
		if accountsForMetadata {
			metadata.DataFilePublished()
		}
		w.files = append(w.files, file)
	}
	return nil
}

func (w *FanoutParquetDataWriter) nextDataFileLocation(partitionPath string) string {
	w.seq++
	dataDir := api.FirstNonEmptyTrimmed(w.cfg.DataDir, "data")
	fileName := "part-" + safePathToken(api.FirstNonEmptyTrimmed(w.cfg.WriterID, "mo")) + "-" + strconv.FormatInt(w.seq, 10) + ".parquet"
	parts := []string{dataDir}
	if partitionPath != "" {
		parts = append(parts, strings.Split(partitionPath, "/")...)
	}
	parts = append(parts, fileName)
	return joinObjectPath(w.cfg.TableLocation, parts...)
}

func partitionForBatchRow(ctx context.Context, schema api.Schema, spec api.PartitionSpec, byName schemaFieldLookup, attrs []string, bat *batch.Batch, rowIdx int, loc *time.Location) (map[string]any, error) {
	if len(spec.Fields) == 0 {
		return nil, nil
	}
	rowValues := make(map[int]any, len(attrs))
	for colIdx, attr := range attrs {
		field, err := byName.field(attr)
		if err != nil {
			return nil, err
		}
		if field.ID == 0 {
			continue
		}
		value, isNull, err := vectorValue(ctx, bat.Vecs[colIdx], rowIdx, field.Type, loc)
		if err != nil {
			return nil, err
		}
		if isNull {
			rowValues[field.ID] = nil
			continue
		}
		rowValues[field.ID] = value
	}
	return partitionTuple(ctx, spec, schema.Fields, rowValues)
}

func partitionPathForSpec(partition map[string]any, spec api.PartitionSpec) string {
	if len(partition) == 0 {
		return ""
	}
	parts := make([]string, 0, len(spec.Fields))
	for _, field := range spec.Fields {
		value, ok := partition[field.Name]
		if !ok {
			continue
		}
		parts = append(parts, safePathToken(field.Name)+"="+safePathToken(partitionValueString(value)))
	}
	return strings.Join(parts, "/")
}

func joinObjectPath(base string, parts ...string) string {
	out := strings.TrimRight(strings.TrimSpace(base), "/")
	for _, part := range parts {
		part = strings.Trim(part, "/")
		if part == "" {
			continue
		}
		out += "/" + part
	}
	return out
}

func safePathToken(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "_"
	}
	return url.PathEscape(value)
}
