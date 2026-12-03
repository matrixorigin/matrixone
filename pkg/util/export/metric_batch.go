// Copyright 2022 Matrix Origin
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

package export

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/csv"
	"encoding/hex"
	"errors"
	"io"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/util/export/etl"
	dbholder "github.com/matrixorigin/matrixone/pkg/util/export/etl/db"
	"github.com/matrixorigin/matrixone/pkg/util/export/table"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

var (
	errMetricFileRetained  = moerr.NewInvalidStateNoCtx("metric file retained for reconciliation")
	causeMetricUploadRetry = moerr.NewInternalErrorNoCtx("metric upload retry timed out")
)

// Sequenced files contain a 16-byte publisher UUID and an 8-byte sequence,
// followed by the unchanged CSV payload. Only actual publications consume
// sequence numbers, so acknowledged SQL writes leave no holes.
const metricFileHeaderSize = len(uuid.Nil) + 8

const (
	maxMetricPendingFiles     = 16
	maxMetricPendingBytes     = 4 << 20
	metricUploadRetryInterval = 250 * time.Millisecond
	metricUploadRetryTimeout  = time.Second
)

type metricPublisher struct {
	id     uuid.UUID
	origin *etl.MetricOrigin

	slot chan struct{}
	next int64

	// Pending uploads own their buffers, including the one in storage.
	// No caller holds pendingMu while doing file I/O.
	pendingMu    sync.Mutex
	pending      []metricPublication
	pendingBytes int
	retry        *metricPublicationRetry
}

func newMetricPublisher(enableSQL bool) *metricPublisher {
	publisher := &metricPublisher{id: uuid.New(), slot: make(chan struct{}, 1)}
	if enableSQL {
		publisher.origin = etl.NewMetricOrigin(publisher.id)
	}
	return publisher
}

type metricPublication struct {
	path     string
	payload  string
	sequence int64
}

type metricFileWriter struct {
	ctx       context.Context
	fs        fileservice.FileService
	path      string
	publisher *metricPublisher
}

func (w *metricFileWriter) WriteString(payload string) (int, error) {
	publisher := w.publisher
	select {
	case publisher.slot <- struct{}{}:
	case <-w.ctx.Done():
		return 0, w.ctx.Err()
	}

	if err := w.ctx.Err(); err != nil {
		<-publisher.slot
		return 0, err
	}

	// A pending key already has a sequence and its own buffer. Waiting for
	// that publication must not occupy the slot needed by new keys.
	if retry := w.startRetry(w.ctx, w.path, false); retry != nil {
		<-publisher.slot
		for retry != nil {
			err := retry.wait(w.ctx)
			if retry.path == w.path {
				if err != nil {
					return 0, err
				}
				break
			}
			if err := w.ctx.Err(); err != nil {
				return 0, err
			}
			retry = w.startRetry(w.ctx, w.path, false)
		}
		return len(payload), nil
	}
	defer func() { <-publisher.slot }()

	w.startRetry(w.ctx, "", true)
	publisher.next++
	publication := metricPublication{path: w.path, payload: payload, sequence: publisher.next}
	for {
		err := w.publish(w.ctx, publication)
		if err == nil || moerr.IsMoErrCode(err, moerr.ErrFileAlreadyExists) {
			return len(payload), nil
		}
		if publisher.retain(publication) {
			return 0, err
		}

		// The caller still owns its buffer. At capacity keep just one
		// active request and give its own key another chance after a pause.
		select {
		case <-w.ctx.Done():
			return 0, w.ctx.Err()
		case <-time.After(metricUploadRetryInterval):
		}
		if err := w.ctx.Err(); err != nil {
			return 0, err
		}
		w.startRetry(w.ctx, "", true)
	}
}

func (p *metricPublisher) retain(publication metricPublication) bool {
	p.pendingMu.Lock()
	defer p.pendingMu.Unlock()

	size := len(publication.payload)
	// One oversized batch can occupy an otherwise empty queue.
	if len(p.pending) > 0 && (len(p.pending) >= maxMetricPendingFiles || size > maxMetricPendingBytes-p.pendingBytes) {
		return false
	}
	// FlushAndClose releases its pooled buffer when the writer returns.
	publication.payload = strings.Clone(publication.payload)
	p.pending = append(p.pending, publication)
	p.pendingBytes += size
	return true
}

type metricPublicationRetry struct {
	path string
	done chan struct{}
	err  error // published by closing done
}

func (r *metricPublicationRetry) wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-r.done:
		return r.err
	}
}

// startRetry selects the requested key, or the oldest entry when path is
// empty. At most one retry owns a storage call, even if it ignores cancellation.
// The entry continues to count against the queue limit until the call returns.
func (w *metricFileWriter) startRetry(ctx context.Context, path string, opportunistic bool) *metricPublicationRetry {
	p := w.publisher
	p.pendingMu.Lock()
	defer p.pendingMu.Unlock()

	index := 0
	if path != "" {
		index = slices.IndexFunc(p.pending, func(pending metricPublication) bool {
			return pending.path == path
		})
	}
	if index < 0 || index >= len(p.pending) {
		return nil
	}
	if p.retry != nil {
		return p.retry
	}

	publication := p.pending[index]
	retry := &metricPublicationRetry{path: publication.path, done: make(chan struct{})}
	p.retry = retry
	go func() {
		if opportunistic {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeoutCause(ctx, metricUploadRetryTimeout, causeMetricUploadRetry)
			defer cancel()
		}
		err := ctx.Err()
		if err == nil {
			err = w.publish(ctx, publication)
		}
		p.pendingMu.Lock()
		defer p.pendingMu.Unlock()
		// The foreground writer can only append while this retry owns the queue entry.
		p.pending = slices.Delete(p.pending, index, index+1)
		if err == nil || moerr.IsMoErrCode(err, moerr.ErrFileAlreadyExists) {
			p.pendingBytes -= len(publication.payload)
		} else {
			p.pending = append(p.pending, publication)
			retry.err = err
		}
		p.retry = nil
		close(retry.done)
	}()
	return retry
}

// Sequence zero with no CSV data is reserved for cleanup of acknowledged
// SQL commits. It uses the same path the writer would use for fallback.
func (w *metricFileWriter) publishConfirmation(ctx context.Context) error {
	err := w.publish(ctx, metricPublication{path: w.path})
	if moerr.IsMoErrCode(err, moerr.ErrFileAlreadyExists) {
		return nil
	}
	return err
}

func (w *metricFileWriter) publish(ctx context.Context, publication metricPublication) error {
	var header [metricFileHeaderSize]byte
	copy(header[:], w.publisher.id[:])
	binary.BigEndian.PutUint64(header[len(w.publisher.id):], uint64(publication.sequence))
	entries := []fileservice.IOEntry{{Size: int64(metricFileHeaderSize), Data: header[:]}}
	if publication.payload != "" {
		entries = append(entries, fileservice.IOEntry{
			Offset: int64(metricFileHeaderSize), Size: int64(len(publication.payload)), Data: util.UnsafeStringToBytes(publication.payload),
		})
	}
	return w.fs.Write(ctx, fileservice.IOVector{FilePath: publication.path, Entries: entries})
}

func metricFilePublication(payload []byte) (dbholder.MetricFilePublication, bool) {
	var publication dbholder.MetricFilePublication
	if len(payload) < metricFileHeaderSize {
		return publication, false
	}
	copy(publication.Publisher[:], payload[:len(publication.Publisher)])
	publication.Sequence = int64(binary.BigEndian.Uint64(payload[len(publication.Publisher):metricFileHeaderSize]))
	return publication, publication.Publisher != uuid.Nil &&
		(publication.Sequence > 0 || (publication.Sequence == 0 && len(payload) == metricFileHeaderSize))
}

func (m *Merge) mergeMetricFile(ctx context.Context, filePath string) error {
	id, ok := table.MetricBatchID(filePath)
	var approval []byte
	if !ok {
		var err error
		approval, err = m.readLegacyMetricApproval(ctx, filePath)
		if err != nil {
			return err
		}
	}
	vec := fileservice.IOVector{
		FilePath: filePath,
		Entries:  []fileservice.IOEntry{{Size: -1}},
	}
	defer vec.Release()
	if err := m.fs.Read(ctx, &vec); err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
			return nil
		}
		v2.TraceETLMergeOpenFailedCounter.Inc()
		return err
	}

	payload := vec.Entries[0].Data
	if !ok {
		digest := sha256.Sum256(payload)
		if !bytes.Equal(approval, digest[:]) {
			m.logger.Warn("retain legacy metric file with changed content", logutil.PathField(filePath))
			return errMetricFileRetained
		}
		key, err := fileservice.ParsePath(filePath)
		if err != nil {
			return err
		}
		id = uuid.NewSHA1(uuid.NameSpaceOID, append([]byte("matrixone/legacy-metrics/"+path.Clean(key.File)+"\x00"), digest[:]...))
	}
	var publication dbholder.MetricFilePublication
	if table.IsSequencedMetricBatch(filePath) {
		var valid bool
		publication, valid = metricFilePublication(payload)
		if !valid {
			v2.TraceETLMergeParseFailedCounter.Inc()
			m.logger.Warn("retain metric file with invalid publication header", logutil.PathField(filePath))
			return errMetricFileRetained
		}
		payload = payload[metricFileHeaderSize:]
	}
	confirmation := publication.Publisher != uuid.Nil && publication.Sequence == 0
	if err := ctx.Err(); err != nil {
		return err
	}
	if !confirmation {
		if err := validateMetricCSV(ctx, payload, m.table); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			v2.TraceETLMergeParseFailedCounter.Inc()
			m.logger.Warn("retain incompatible metric file", logutil.PathField(filePath), zap.Error(err))
			return errMetricFileRetained
		}
	}
	if err := etl.ReplayMetricFile(ctx, m.table, payload, id, publication); err != nil {
		v2.TraceETLMergeWriteFailedCounter.Inc()
		return err
	}
	if err := m.fs.Delete(ctx, filePath); err != nil && !moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
		v2.TraceETLMergeDeleteFailedCounter.Inc()
		return err
	}
	v2.TraceETLMergeSuccessCounter.Inc()
	return nil
}

// A stopped-upgrade inventory can authorize an existing legacy object in
// place. The authorization binds the exact relative key and payload digest.
func legacyMetricApprovalPath(filePath string) string {
	key := sha256.Sum256([]byte(path.Base(filePath)))
	return path.Join(path.Dir(filePath), "!"+base64.RawURLEncoding.EncodeToString(key[:16])+".ok")
}

func (m *Merge) readLegacyMetricApproval(ctx context.Context, filePath string) ([]byte, error) {
	approvalPath := legacyMetricApprovalPath(filePath)
	var body io.ReadCloser
	vec := fileservice.IOVector{FilePath: approvalPath, Entries: []fileservice.IOEntry{{Size: -1, ReadCloserForRead: &body}}}
	defer vec.Release()
	if err := m.fs.Read(ctx, &vec); err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
			m.logger.Warn("retain legacy metric file without replay approval", logutil.PathField(filePath))
			return nil, errMetricFileRetained
		}
		return nil, err
	}
	defer body.Close()
	encoded, err := io.ReadAll(io.LimitReader(body, 2*sha256.Size+2))
	if err != nil {
		return nil, err
	}
	digest, err := hex.DecodeString(strings.TrimSuffix(string(encoded), "\n"))
	if err != nil || len(digest) != sha256.Size {
		m.logger.Warn("retain legacy metric file with invalid replay approval", logutil.PathField(filePath))
		return nil, errMetricFileRetained
	}
	return digest, nil
}

func validateMetricCSV(ctx context.Context, payload []byte, tbl *table.Table) error {
	reader := csv.NewReader(bytes.NewReader(payload))
	reader.FieldsPerRecord = len(tbl.Columns)
	reader.ReuseRecord = true
	hasRows := false
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		fields, err := reader.Read()
		if errors.Is(err, io.EOF) {
			if !hasRows {
				return moerr.NewInvalidInputNoCtx("empty metric CSV")
			}
			return nil
		}
		if err != nil {
			return err
		}
		hasRows = true
		for idx, column := range tbl.Columns {
			switch column.ColType {
			case table.TDatetime:
				_, err = time.Parse("2006-01-02 15:04:05.000000", fields[idx])
			case table.TUint32:
				_, err = strconv.ParseUint(fields[idx], 10, 32)
			case table.TFloat64:
				_, err = strconv.ParseFloat(fields[idx], 64)
			case table.TVarchar:
				if !utf8.ValidString(fields[idx]) || utf8.RuneCountInString(fields[idx]) > column.Scale {
					return moerr.NewInvalidInputNoCtxf("invalid metric CSV field %s", column.Name)
				}
			}
			if err != nil {
				// Do not include the row value in the diagnostic.
				return moerr.NewInvalidInputNoCtxf("invalid metric CSV field %s", column.Name)
			}
		}
	}
}
