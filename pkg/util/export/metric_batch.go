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

	slot         chan struct{}
	next         int64
	pending      []metricPublication
	pendingBytes int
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
		defer func() { <-publisher.slot }()
	case <-w.ctx.Done():
		return 0, w.ctx.Err()
	}

	if err := w.ctx.Err(); err != nil {
		return 0, err
	}

	// Prefer a retry of this request's own key. It already has a sequence.
	for i, pending := range publisher.pending {
		if pending.path == w.path {
			if err := w.retryPending(w.ctx, i); err != nil {
				return 0, err
			}
			return len(payload), nil
		}
	}
	if len(publisher.pending) > 0 {
		w.retryOlderPublication()
	}
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}

	publisher.next++
	publication := metricPublication{path: w.path, payload: payload, sequence: publisher.next}
	for {
		err := w.publish(w.ctx, publication)
		if err == nil || moerr.IsMoErrCode(err, moerr.ErrFileAlreadyExists) {
			return len(payload), nil
		}
		// The caller releases its pooled buffer after FlushAndClose.
		// One oversized batch can occupy an otherwise empty retry queue.
		if len(publisher.pending) == 0 ||
			(len(publisher.pending) < maxMetricPendingFiles && len(payload) <= maxMetricPendingBytes-publisher.pendingBytes) {
			publication.payload = strings.Clone(payload)
			publisher.pending = append(publisher.pending, publication)
			publisher.pendingBytes += len(payload)
			return 0, err
		}

		// The active writer still owns its buffer. Hold the stream slot
		// while retrying so only one upload resides outside the queue.
		select {
		case <-w.ctx.Done():
			return 0, w.ctx.Err()
		case <-time.After(metricUploadRetryInterval):
		}
		w.retryOlderPublication()
		if err := w.ctx.Err(); err != nil {
			return 0, err
		}
	}
}

// Limit the time spent on another key while the current upload holds the slot.
func (w *metricFileWriter) retryOlderPublication() {
	ctx, cancel := context.WithTimeoutCause(w.ctx, metricUploadRetryTimeout, causeMetricUploadRetry)
	defer cancel()
	_ = w.retryPending(ctx, 0)
}

func (w *metricFileWriter) retryPending(ctx context.Context, index int) error {
	publisher := w.publisher
	pending := publisher.pending[index]
	err := w.publish(ctx, pending)
	publisher.pending = slices.Delete(publisher.pending, index, index+1)
	if err == nil || moerr.IsMoErrCode(err, moerr.ErrFileAlreadyExists) {
		publisher.pendingBytes -= len(pending.payload)
		return nil
	}
	// Rotate a failed key so other pending objects get a retry.
	publisher.pending = append(publisher.pending, pending)
	return err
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
