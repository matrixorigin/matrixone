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
	errMetricDrainStalled  = moerr.NewInternalErrorNoCtx("metric upload drain stopped making progress")
	causeMetricUploadRetry = moerr.NewInternalErrorNoCtx("metric upload retry timed out")
)

// Sequenced files contain a 16-byte publisher UUID and an 8-byte sequence,
// followed by the unchanged CSV payload. Only actual publications consume
// sequence numbers, so acknowledged SQL writes leave no holes.
const metricFileHeaderSize = len(uuid.Nil) + 8

const (
	maxMetricUploadsInFlight  = 4
	maxMetricNewUploads       = maxMetricUploadsInFlight - 1
	maxMetricPendingFiles     = 16
	maxMetricPendingBytes     = 4 << 20
	metricUploadRetryInterval = 250 * time.Millisecond
	metricUploadRetryTimeout  = 10 * time.Second
	metricDrainIdleTimeout    = 10 * time.Second
)

type metricPublisher struct {
	id     uuid.UUID
	origin *etl.MetricOrigin

	// The lock covers admission, sequence allocation and queue transitions.
	// Storage calls never hold it. Canceled callers leave the key and the
	// in-flight capacity with the storage call until it actually returns.
	mu                sync.Mutex
	next              int64
	inFlight          map[string]*metricUpload
	newUploads        int
	changed           chan struct{}
	pending           []metricPublication
	pendingBytes      int
	retryRunning      bool
	draining          bool
	lastDrainProgress time.Time
}

func newMetricPublisher(enableSQL bool) *metricPublisher {
	publisher := &metricPublisher{
		id: uuid.New(), inFlight: make(map[string]*metricUpload), changed: make(chan struct{}),
	}
	if enableSQL {
		publisher.origin = etl.NewMetricOrigin(publisher.id)
	}
	return publisher
}

type metricPublication struct {
	path       string
	payload    string
	sequence   int64
	retryAfter time.Time
}

type metricFileWriter struct {
	ctx          context.Context
	fs           fileservice.FileService
	path         string
	publisher    *metricPublisher
	collectorCtx context.Context
	stopping     <-chan struct{}
}

type metricUpload struct {
	done chan struct{}
	err  error // published by closing done
}

func (u *metricUpload) wait(ctx context.Context) error {
	select {
	case <-u.done:
		return u.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *metricFileWriter) WriteString(payload string) (int, error) {
	if err := w.upload(w.ctx, w.collectorCtx, payload, false); err != nil {
		return 0, err
	}
	return len(payload), nil
}

// Sequence zero with no CSV data is reserved for cleanup of acknowledged
// SQL commits. It uses the same path the writer would use for fallback.
func (w *metricFileWriter) publishConfirmation(ctx context.Context) error {
	return w.upload(ctx, nil, "", true)
}

func (w *metricFileWriter) upload(ctx, uploadCtx context.Context, payload string, confirmation bool) error {
	p := w.publisher
	async := uploadCtx != nil
	if !async {
		uploadCtx = ctx
	}
	for {
		p.mu.Lock()
		if err := ctx.Err(); err != nil {
			p.mu.Unlock()
			return err
		}
		if upload := p.inFlight[w.path]; upload != nil {
			p.mu.Unlock()
			if async {
				return nil
			}
			return upload.wait(ctx)
		}
		w.ensureRetryLocked(uploadCtx)
		index := p.pendingIndex(w.path)
		if index >= 0 {
			if async {
				p.mu.Unlock()
				return nil
			}
			if p.retrySlotFree() && !p.draining {
				upload := w.startUploadLocked(ctx, p.pending[index], true, metricUploadRetryTimeout)
				p.mu.Unlock()
				return upload.wait(ctx)
			}
		} else if async && (p.draining || w.isStopping()) {
			if p.canQueue(len(payload)) {
				p.enqueue(w.newPublicationLocked(payload, false))
				p.signalChange()
				p.mu.Unlock()
				return nil
			}
		} else if p.newUploads < maxMetricNewUploads && len(p.inFlight) < maxMetricUploadsInFlight {
			upload := w.startUploadLocked(uploadCtx, w.newPublicationLocked(payload, confirmation), false, 0)
			p.mu.Unlock()
			if async {
				return nil
			}
			return upload.wait(ctx)
		}
		changed := p.changed
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}

func (w *metricFileWriter) isStopping() bool {
	select {
	case <-w.stopping:
		return true
	default:
		return false
	}
}

func (w *metricFileWriter) newPublicationLocked(payload string, confirmation bool) metricPublication {
	publication := metricPublication{path: w.path}
	if !confirmation {
		w.publisher.next++
		publication.sequence = w.publisher.next
		// Keep the payload after the collector releases its CSV buffer.
		publication.payload = strings.Clone(payload)
	}
	return publication
}

func (p *metricPublisher) canQueue(size int) bool {
	// An oversized batch can occupy an otherwise empty queue.
	return len(p.pending) == 0 ||
		(len(p.pending) < maxMetricPendingFiles && size <= maxMetricPendingBytes-p.pendingBytes)
}

func (p *metricPublisher) enqueue(publication metricPublication) {
	p.pending = append(p.pending, publication)
	p.pendingBytes += len(publication.payload)
}

func (p *metricPublisher) signalChange() {
	close(p.changed)
	p.changed = make(chan struct{})
}

func (p *metricPublisher) pendingIndex(path string) int {
	return slices.IndexFunc(p.pending, func(publication metricPublication) bool {
		return publication.path == path
	})
}

// One slot is reserved for retries. A canceled attempt holds its slot until
// the file service returns, including when it ignores the request deadline.
func (p *metricPublisher) retrySlotFree() bool {
	return len(p.inFlight) == p.newUploads
}

// The caller holds mu and has verified there is capacity. In-flight pending
// uploads keep counting towards the queue limit until storage confirms them.
func (w *metricFileWriter) startUploadLocked(
	ctx context.Context, publication metricPublication, pending bool, timeout time.Duration,
) *metricUpload {
	p := w.publisher
	upload := &metricUpload{done: make(chan struct{})}
	p.inFlight[publication.path] = upload
	if !pending {
		p.newUploads++
	}
	go func() {
		if timeout > 0 {
			if w.collectorCtx == nil {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeoutCause(ctx, timeout, causeMetricUploadRetry)
				defer cancel()
			} else {
				// A retry already running when Stop starts keeps its slot and
				// follows the drain's progress watchdog.
				var cancel context.CancelCauseFunc
				ctx, cancel = context.WithCancelCause(ctx)
				defer cancel(nil)
				timer := time.AfterFunc(timeout, func() {
					p.mu.Lock()
					defer p.mu.Unlock()
					if !p.draining && !w.isStopping() {
						cancel(causeMetricUploadRetry)
					}
				})
				defer timer.Stop()
			}
		}
		w.runUpload(ctx, publication, upload, pending)
	}()
	return upload
}

func (w *metricFileWriter) startPendingLocked(ctx context.Context, timeout time.Duration) {
	p := w.publisher
	if !p.draining && !p.retrySlotFree() {
		return
	}
	now := time.Now()
	for _, publication := range p.pending {
		if len(p.inFlight) == maxMetricUploadsInFlight {
			return
		}
		if p.inFlight[publication.path] != nil || now.Before(publication.retryAfter) {
			continue
		}
		w.startUploadLocked(ctx, publication, true, timeout)
		if !p.draining {
			return
		}
	}
}

// Start a single scheduler for this publisher only while it has retry work.
// The collector's context stays live between batches and is canceled on stop.
func (w *metricFileWriter) ensureRetryLocked(ctx context.Context) {
	p := w.publisher
	if len(p.pending) == 0 || p.retryRunning || p.draining || w.isStopping() || ctx.Err() != nil {
		return
	}
	p.retryRunning = true
	go w.retryPending(ctx)
}

func (w *metricFileWriter) retryPending(ctx context.Context) {
	p := w.publisher
	for {
		p.mu.Lock()
		if len(p.pending) == 0 || p.draining || w.isStopping() || ctx.Err() != nil {
			p.retryRunning = false
			p.mu.Unlock()
			return
		}
		w.startPendingLocked(ctx, metricUploadRetryTimeout)
		changed := p.changed
		p.mu.Unlock()
		waitMetricUpload(ctx, changed)
	}
}

func waitMetricUpload(ctx context.Context, changed <-chan struct{}) {
	timer := time.NewTimer(metricUploadRetryInterval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-changed:
	case <-timer.C:
	}
}

func (w *metricFileWriter) runUpload(
	ctx context.Context, publication metricPublication, upload *metricUpload, pending bool,
) {
	p := w.publisher
	for {
		err := ctx.Err()
		if err == nil {
			err = w.publish(ctx, publication)
		}
		if moerr.IsMoErrCode(err, moerr.ErrFileAlreadyExists) {
			err = nil
		}

		p.mu.Lock()
		switch {
		case pending:
			index := p.pendingIndex(publication.path)
			p.pending = slices.Delete(p.pending, index, index+1)
			if err == nil {
				p.pendingBytes -= len(publication.payload)
			} else {
				publication.retryAfter = time.Now().Add(metricUploadRetryInterval)
				p.pending = append(p.pending, publication)
			}
		case err != nil && publication.sequence != 0:
			if p.canQueue(len(publication.payload)) {
				p.enqueue(publication)
				w.ensureRetryLocked(ctx)
			} else if ctx.Err() == nil {
				// Keep this key and sequence while waiting for storage. Other
				// keys can use the remaining capacity.
				p.mu.Unlock()
				waitMetricUpload(ctx, nil)
				continue
			} else {
				err = ctx.Err()
			}
		}
		delete(p.inFlight, publication.path)
		if !pending {
			p.newUploads--
		}
		if err == nil && p.draining {
			p.lastDrainProgress = time.Now()
		}
		upload.err = err
		close(upload.done)
		p.signalChange()
		p.mu.Unlock()
		if err != nil && !pending && publication.sequence != 0 && w.collectorCtx != nil {
			logutil.Warn("metric CSV upload failed",
				zap.String("path", publication.path), zap.Error(err), logutil.NoReportFiled())
		}
		return
	}
}

func (w *metricFileWriter) drain(ctx context.Context, submitted <-chan struct{}) error {
	p := w.publisher
	collectorDrain := submitted != nil
	if collectorDrain {
		p.mu.Lock()
		p.draining = true
		p.signalChange()
		p.mu.Unlock()
		defer func() {
			p.mu.Lock()
			p.draining = false
			p.lastDrainProgress = time.Time{}
			p.mu.Unlock()
		}()
	}
	for {
		select {
		case <-submitted:
			submitted = nil
		default:
		}

		p.mu.Lock()
		if err := ctx.Err(); err != nil {
			p.mu.Unlock()
			return err
		}
		hasUploads := len(p.pending) != 0 || len(p.inFlight) != 0
		if submitted == nil && !hasUploads {
			p.mu.Unlock()
			return nil
		}
		wait := metricUploadRetryInterval
		if collectorDrain {
			switch {
			case !hasUploads:
				// SQL still in flight has its own transaction deadline.
				p.lastDrainProgress = time.Time{}
			case p.lastDrainProgress.IsZero():
				p.lastDrainProgress = time.Now()
			default:
				remaining := time.Until(p.lastDrainProgress.Add(metricDrainIdleTimeout))
				if remaining <= 0 {
					p.mu.Unlock()
					return errMetricDrainStalled
				}
				wait = min(wait, remaining)
			}
		}
		// During shutdown the queue can use every free upload slot.
		w.startPendingLocked(ctx, 0)
		changed := p.changed
		p.mu.Unlock()

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
		case <-submitted:
			submitted = nil
		case <-changed:
		case <-timer.C:
		}
		timer.Stop()
	}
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
