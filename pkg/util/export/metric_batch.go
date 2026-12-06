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
	maxMetricUploadsInFlight  = 4
	maxMetricNewUploads       = maxMetricUploadsInFlight - 1
	maxMetricPendingFiles     = 16
	maxMetricPendingBytes     = 4 << 20
	metricUploadRetryInterval = 250 * time.Millisecond
	metricUploadRetryTimeout  = time.Second
)

type metricPublisher struct {
	id     uuid.UUID
	origin *etl.MetricOrigin

	// The lock covers admission, sequence allocation and queue transitions.
	// Storage calls never hold it. Canceled callers leave the key and the
	// in-flight capacity with the storage call until it actually returns.
	mu            sync.Mutex
	next          int64
	inFlight      map[string]*metricUpload
	newUploads    int
	changed       chan struct{}
	pending       []metricPublication
	pendingBytes  int
	opportunistic bool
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
	ctx       context.Context
	fs        fileservice.FileService
	path      string
	publisher *metricPublisher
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
	if err := w.upload(w.ctx, payload, false); err != nil {
		return 0, err
	}
	return len(payload), nil
}

// Sequence zero with no CSV data is reserved for cleanup of acknowledged
// SQL commits. It uses the same path the writer would use for fallback.
func (w *metricFileWriter) publishConfirmation(ctx context.Context) error {
	return w.upload(ctx, "", true)
}

func (w *metricFileWriter) upload(ctx context.Context, payload string, confirmation bool) error {
	p := w.publisher
	for {
		p.mu.Lock()
		if err := ctx.Err(); err != nil {
			p.mu.Unlock()
			return err
		}
		if upload := p.inFlight[w.path]; upload != nil {
			p.mu.Unlock()
			return upload.wait(ctx)
		}
		index := p.pendingIndex(w.path)
		// Preserve capacity for a queued key even if every new upload
		// is waiting for a full pending queue to make progress.
		if len(p.inFlight) < maxMetricUploadsInFlight && (index >= 0 || p.newUploads < maxMetricNewUploads) {
			var upload *metricUpload
			if index >= 0 {
				upload = w.startUploadLocked(ctx, p.pending[index], true, false)
			} else {
				publication := metricPublication{path: w.path}
				if !confirmation {
					p.next++
					publication.sequence = p.next
					// The caller can return its CSV buffer to the pool as soon as
					// its context expires, even if storage still reads the bytes.
					publication.payload = strings.Clone(payload)
				}
				upload = w.startUploadLocked(ctx, publication, false, false)
				if !p.opportunistic && len(p.inFlight) < maxMetricUploadsInFlight {
					w.startPendingLocked(ctx, true)
				}
			}
			p.mu.Unlock()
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

func (p *metricPublisher) pendingIndex(path string) int {
	return slices.IndexFunc(p.pending, func(publication metricPublication) bool {
		return publication.path == path
	})
}

// The caller holds mu and has verified there is capacity. In-flight pending
// uploads keep counting towards the queue limit until storage confirms them.
func (w *metricFileWriter) startUploadLocked(
	ctx context.Context, publication metricPublication, pending, opportunistic bool,
) *metricUpload {
	p := w.publisher
	upload := &metricUpload{done: make(chan struct{})}
	p.inFlight[publication.path] = upload
	if !pending {
		p.newUploads++
	}
	if opportunistic {
		p.opportunistic = true
	}
	go func() {
		if opportunistic {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeoutCause(ctx, metricUploadRetryTimeout, causeMetricUploadRetry)
			defer cancel()
		}
		w.runUpload(ctx, publication, upload, pending, opportunistic)
	}()
	return upload
}

func (w *metricFileWriter) startPendingLocked(ctx context.Context, opportunistic bool) bool {
	p := w.publisher
	now := time.Now()
	for _, publication := range p.pending {
		if p.inFlight[publication.path] == nil && !now.Before(publication.retryAfter) {
			w.startUploadLocked(ctx, publication, true, opportunistic)
			return true
		}
	}
	return false
}

func (w *metricFileWriter) runUpload(
	ctx context.Context, publication metricPublication, upload *metricUpload, pending, opportunistic bool,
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
			size := len(publication.payload)
			// An oversized batch can occupy an otherwise empty queue.
			if len(p.pending) == 0 ||
				(len(p.pending) < maxMetricPendingFiles && size <= maxMetricPendingBytes-p.pendingBytes) {
				p.pending = append(p.pending, publication)
				p.pendingBytes += size
			} else if ctx.Err() == nil {
				// Keep this key and sequence while waiting for storage. Other
				// keys can use the remaining capacity.
				if !p.opportunistic && len(p.inFlight) < maxMetricUploadsInFlight {
					w.startPendingLocked(ctx, true)
				}
				p.mu.Unlock()
				timer := time.NewTimer(metricUploadRetryInterval)
				select {
				case <-ctx.Done():
				case <-timer.C:
				}
				timer.Stop()
				continue
			} else {
				err = ctx.Err()
			}
		}
		delete(p.inFlight, publication.path)
		if !pending {
			p.newUploads--
		}
		if opportunistic {
			p.opportunistic = false
		}
		upload.err = err
		close(upload.done)
		close(p.changed)
		p.changed = make(chan struct{})
		p.mu.Unlock()
		return
	}
}

func (w *metricFileWriter) drain(ctx context.Context) error {
	p := w.publisher
	for {
		p.mu.Lock()
		if err := ctx.Err(); err != nil {
			p.mu.Unlock()
			return err
		}
		if len(p.pending) == 0 && len(p.inFlight) == 0 {
			p.mu.Unlock()
			return nil
		}
		for len(p.inFlight) < maxMetricUploadsInFlight && w.startPendingLocked(ctx, false) {
		}
		changed := p.changed
		p.mu.Unlock()

		timer := time.NewTimer(metricUploadRetryInterval)
		select {
		case <-ctx.Done():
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
