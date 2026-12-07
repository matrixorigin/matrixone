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

package external

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/arrowbridge"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestExternalArrowLoadFileAndStream(t *testing.T) {
	for _, container := range []string{tree.ARROW_CONTAINER_FILE, tree.ARROW_CONTAINER_STREAM} {
		t.Run(container, func(t *testing.T) {
			objectsBefore := promtestutil.ToFloat64(metric.ArrowLoadObjectCounter.WithLabelValues("success"))
			recordsBefore := promtestutil.ToFloat64(metric.ArrowLoadRecordCounter)
			batchesBefore := promtestutil.ToFloat64(metric.ArrowLoadBatchCounter)
			rowsBefore := promtestutil.ToFloat64(metric.ArrowLoadRowCounter)
			eligibleBefore := promtestutil.ToFloat64(metric.ArrowLoadPayloadBytesCounter.WithLabelValues("eligible"))
			borrowedBefore := promtestutil.ToFloat64(metric.ArrowLoadPayloadBytesCounter.WithLabelValues("borrowed"))
			copyBefore := promtestutil.ToFloat64(metric.ArrowLoadCopyBytesCounter.WithLabelValues("arrow_to_mo"))
			pinnedBefore := promtestutil.ToFloat64(metric.ArrowLoadPinnedBytesGauge)
			fileBytes := makeExternalArrowIPC(t, container)
			fs, err := fileservice.NewMemoryFS("etl", fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			path := "etl:load-" + container + ".arrow"
			require.NoError(t, fs.Write(context.Background(), fileservice.IOVector{
				FilePath: path,
				Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(fileBytes)), Data: fileBytes}},
			}))

			registry, err := mpool.NewAllocationAccountRegistry(1, 128)
			require.NoError(t, err)
			account, err := registry.Open(64 << 20)
			require.NoError(t, err)
			proc := newArrowLoadTestProc(t)
			proc.Base.SessionInfo.TimeZone = nil // reader must use its UTC fallback

			arg := NewArgument().WithEs(externalArrowParam(fs, path, int64(len(fileBytes)), container))
			require.NoError(t, arg.SetAllocationAccount(account))
			require.True(t, arg.ActivatesAllocationAccountLifecycle())
			require.NoError(t, arg.Prepare(proc))

			result, err := arg.Call(proc)
			require.NoError(t, err)
			require.Equal(t, vm.ExecNext, result.Status)
			require.Equal(t, 2, result.Batch.RowCount())
			require.Equal(t, []int64{1, 2}, vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[0]))
			require.Equal(t, "a payload longer than twenty three bytes", result.Batch.Vecs[1].GetStringAt(0))
			require.True(t, result.Batch.Vecs[0].IsReadOnly())
			require.True(t, result.Batch.Vecs[1].IsReadOnly())
			require.Greater(t, account.Snapshot().Used, uint64(0))

			result, err = arg.Call(proc)
			require.NoError(t, err)
			require.Equal(t, 2, result.Batch.RowCount())
			require.Equal(t, []int64{3, 4}, vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[0]))

			result, err = arg.Call(proc)
			require.NoError(t, err)
			require.Equal(t, vm.ExecStop, result.Status)
			arg.Free(proc, false, nil)
			require.Zero(t, account.Snapshot().Used)
			require.NoError(t, arg.ClearAllocationAccount(account))
			arg.Release()
			account.Seal()
			_, err = registry.Finalize(account)
			require.NoError(t, err)
			require.Equal(t, objectsBefore+1, promtestutil.ToFloat64(metric.ArrowLoadObjectCounter.WithLabelValues("success")))
			require.Equal(t, recordsBefore+2, promtestutil.ToFloat64(metric.ArrowLoadRecordCounter))
			require.Equal(t, batchesBefore+2, promtestutil.ToFloat64(metric.ArrowLoadBatchCounter))
			require.Equal(t, rowsBefore+4, promtestutil.ToFloat64(metric.ArrowLoadRowCounter))
			require.Greater(t, promtestutil.ToFloat64(metric.ArrowLoadPayloadBytesCounter.WithLabelValues("eligible")), eligibleBefore)
			require.Greater(t, promtestutil.ToFloat64(metric.ArrowLoadPayloadBytesCounter.WithLabelValues("borrowed")), borrowedBefore)
			require.Greater(t, promtestutil.ToFloat64(metric.ArrowLoadCopyBytesCounter.WithLabelValues("arrow_to_mo")), copyBefore)
			require.Equal(t, pinnedBefore, promtestutil.ToFloat64(metric.ArrowLoadPinnedBytesGauge))
		})
	}
}

func TestExternalArrowForceMaterialize(t *testing.T) {
	borrowedBefore := promtestutil.ToFloat64(
		metric.ArrowLoadPayloadBytesCounter.WithLabelValues("borrowed"),
	)
	copyBefore := promtestutil.ToFloat64(
		metric.ArrowLoadCopyBytesCounter.WithLabelValues("arrow_to_mo"),
	)
	fileBytes := makeExternalArrowIPC(t, tree.ARROW_CONTAINER_FILE)
	fs, err := fileservice.NewMemoryFS("etl", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	path := "etl:force-materialize.arrow"
	require.NoError(t, fs.Write(context.Background(), fileservice.IOVector{
		FilePath: path,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(fileBytes)), Data: fileBytes}},
	}))

	registry, err := mpool.NewAllocationAccountRegistry(1, 128)
	require.NoError(t, err)
	account, err := registry.Open(64 << 20)
	require.NoError(t, err)
	proc := newArrowLoadTestProc(t)
	param := externalArrowParam(fs, path, int64(len(fileBytes)), tree.ARROW_CONTAINER_FILE)
	param.ArrowForceMaterialize = true
	arg := NewArgument().WithEs(param)
	require.NoError(t, arg.SetAllocationAccount(account))
	require.NoError(t, arg.Prepare(proc))

	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecNext, result.Status)
	require.False(t, result.Batch.Vecs[0].IsReadOnly())
	require.False(t, result.Batch.Vecs[1].IsReadOnly())
	require.Equal(t, borrowedBefore, promtestutil.ToFloat64(
		metric.ArrowLoadPayloadBytesCounter.WithLabelValues("borrowed"),
	))
	require.Greater(t, promtestutil.ToFloat64(
		metric.ArrowLoadCopyBytesCounter.WithLabelValues("arrow_to_mo"),
	), copyBefore)

	arg.Free(proc, false, nil)
	require.Zero(t, account.Snapshot().Used)
	require.NoError(t, arg.ClearAllocationAccount(account))
	arg.Release()
	account.Seal()
	_, err = registry.Finalize(account)
	require.NoError(t, err)
}

func TestExternalArrowLoadStagesAttributedDecimalText(t *testing.T) {
	for _, container := range []string{tree.ARROW_CONTAINER_FILE, tree.ARROW_CONTAINER_STREAM} {
		t.Run(container, func(t *testing.T) {
			fileBytes := makeExternalArrowDecimalIPC(t, container)
			fs, err := fileservice.NewMemoryFS("etl", fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			path := "etl:load-decimal-" + container + ".arrow"
			require.NoError(t, fs.Write(context.Background(), fileservice.IOVector{
				FilePath: path,
				Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(fileBytes)), Data: fileBytes}},
			}))

			registry, err := mpool.NewAllocationAccountRegistry(1, 128)
			require.NoError(t, err)
			account, err := registry.Open(64 << 20)
			require.NoError(t, err)
			proc := newArrowLoadTestProc(t)

			arg := NewArgument().WithEs(externalArrowDecimalParam(fs, path, int64(len(fileBytes)), container, true))
			require.NoError(t, arg.SetAllocationAccount(account))
			require.NoError(t, arg.Prepare(proc))

			result, err := arg.Call(proc)
			require.NoError(t, err)
			require.Equal(t, vm.ExecNext, result.Status)
			require.Equal(t, 3, result.Batch.RowCount())
			vec := result.Batch.Vecs[0]
			// The staging contract is observable after ReadBatch: attributed
			// targets produce a scan-owned VARCHAR vector carrying the rendered
			// Arrow values, which the shared admission boundary classifies.
			require.Equal(t, types.T_varchar, vec.GetType().Oid)
			require.Equal(t, "123.45", vec.GetStringAt(0))
			require.Equal(t, "-1.50", vec.GetStringAt(1))
			require.True(t, vec.IsNull(2))

			result, err = arg.Call(proc)
			require.NoError(t, err)
			require.Equal(t, vm.ExecStop, result.Status)
			arg.Free(proc, false, nil)
			require.Zero(t, account.Snapshot().Used)
			require.NoError(t, arg.ClearAllocationAccount(account))
			arg.Release()
			account.Seal()
			_, err = registry.Finalize(account)
			require.NoError(t, err)
		})
	}

	// Unattributed decimals keep the exact borrowed-layout conversion: the
	// staging marker never activates and the physical vector is unchanged.
	t.Run("unattributed keeps decimal physical", func(t *testing.T) {
		fileBytes := makeExternalArrowDecimalIPC(t, tree.ARROW_CONTAINER_FILE)
		fs, err := fileservice.NewMemoryFS("etl", fileservice.DisabledCacheConfig, nil)
		require.NoError(t, err)
		path := "etl:load-decimal-plain.arrow"
		require.NoError(t, fs.Write(context.Background(), fileservice.IOVector{
			FilePath: path,
			Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(fileBytes)), Data: fileBytes}},
		}))

		registry, err := mpool.NewAllocationAccountRegistry(1, 128)
		require.NoError(t, err)
		account, err := registry.Open(64 << 20)
		require.NoError(t, err)
		proc := newArrowLoadTestProc(t)

		arg := NewArgument().WithEs(externalArrowDecimalParam(fs, path, int64(len(fileBytes)), tree.ARROW_CONTAINER_FILE, false))
		require.NoError(t, arg.SetAllocationAccount(account))
		require.NoError(t, arg.Prepare(proc))

		result, err := arg.Call(proc)
		require.NoError(t, err)
		require.Equal(t, vm.ExecNext, result.Status)
		require.Equal(t, 3, result.Batch.RowCount())
		vec := result.Batch.Vecs[0]
		require.Equal(t, types.T_decimal128, vec.GetType().Oid)
		values := vector.MustFixedColNoTypeCheck[types.Decimal128](vec)
		require.Equal(t, "123.45", values[0].Format(2))
		require.Equal(t, "-1.50", values[1].Format(2))
		require.True(t, vec.IsNull(2))

		result, err = arg.Call(proc)
		require.NoError(t, err)
		require.Equal(t, vm.ExecStop, result.Status)
		arg.Free(proc, false, nil)
		require.Zero(t, account.Snapshot().Used)
		require.NoError(t, arg.ClearAllocationAccount(account))
		arg.Release()
		account.Seal()
		_, err = registry.Finalize(account)
		require.NoError(t, err)
	})
}

func TestArrowLoadErrorCategory(t *testing.T) {
	tests := []struct {
		err      error
		category string
	}{
		{err: context.Canceled, category: "canceled"},
		{err: context.DeadlineExceeded, category: "deadline_exceeded"},
		{err: fmt.Errorf("wrapped: %w", fileservice.ErrObjectChanged), category: "object_changed"},
		{err: mpool.ErrAllocationAccountCapacity, category: "resource_exhausted"},
		{err: moerr.NewNotSupportedNoCtx("type"), category: "not_supported"},
		{err: moerr.NewConstraintViolationNoCtx("value"), category: "constraint_violation"},
		{err: moerr.NewInvalidInputNoCtx("input"), category: "invalid_input"},
		{err: fmt.Errorf("wrapped: %w", moerr.NewInvalidInputNoCtx("input")), category: "invalid_input"},
		{err: moerr.NewInternalErrorNoCtx("state"), category: "internal"},
		{err: errors.New("backend"), category: "io"},
	}
	for _, test := range tests {
		require.Equal(t, test.category, arrowLoadErrorCategory(test.err))
	}
}

func TestArrowReaderOpenRejectsMissingFileParam(t *testing.T) {
	proc := newArrowLoadTestProc(t)
	reader := new(ArrowReader)
	_, err := reader.Open(&ExternalParam{
		ExParamConst: ExParamConst{Extern: &tree.ExternParam{}},
	}, proc)
	require.ErrorContains(t, err, "file parameter")
}

type countingArrowCapacityLease struct {
	releases atomic.Int64
}

func (l *countingArrowCapacityLease) Release() {
	l.releases.Add(1)
}

func TestMeteredArrowCapacityLeaseConcurrentRelease(t *testing.T) {
	const capacity = int64(64)
	arrowPinnedMetricState.Lock()
	start := arrowPinnedMetricState.current
	arrowPinnedMetricState.Unlock()

	inner := new(countingArrowCapacityLease)
	lease := &meteredArrowCapacityLease{inner: inner, capacity: capacity}
	adjustArrowPinnedBytes(capacity)

	var wait sync.WaitGroup
	for index := 0; index < 32; index++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			lease.Release()
		}()
	}
	wait.Wait()

	require.Equal(t, int64(1), inner.releases.Load())
	arrowPinnedMetricState.Lock()
	require.Equal(t, start, arrowPinnedMetricState.current)
	arrowPinnedMetricState.Unlock()
	require.Equal(t, float64(start), promtestutil.ToFloat64(metric.ArrowLoadPinnedBytesGauge))
}

func TestExternalArrowLoadFromLocalMinIOAndRejectsObjectChange(t *testing.T) {
	minioServer := startLocalArrowMinIO(t)
	ctx := context.Background()
	payload := makeExternalArrowIPC(t, tree.ARROW_CONTAINER_FILE)
	upload := func(key string, data []byte) {
		t.Helper()
		_, err := minioServer.client.PutObject(
			ctx, minioServer.bucket, key, bytes.NewReader(data), int64(len(data)),
			minio.PutObjectOptions{ContentType: "application/vnd.apache.arrow.file"},
		)
		require.NoError(t, err)
	}
	upload("load.arrow", payload)
	upload("identity.arrow", payload)

	fs, err := fileservice.NewS3FS(
		ctx,
		fileservice.ObjectStorageArguments{
			Name: "etl", Endpoint: "http://" + minioServer.endpoint,
			Region: "us-east-1", Bucket: minioServer.bucket,
			KeyID: minioServer.user, KeySecret: minioServer.password, IsMinio: true,
		},
		fileservice.DisabledCacheConfig, nil, true, true,
	)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(context.Background()) })

	// Exercise the normal LOAD operator all the way through the S3-compatible
	// FileService. A File container must use bounded conditional range GETs;
	// it must not stage the entire object locally.
	registry, err := mpool.NewAllocationAccountRegistry(1, 128)
	require.NoError(t, err)
	account, err := registry.Open(64 << 20)
	require.NoError(t, err)
	proc := newArrowLoadTestProc(t)
	path := "etl:load.arrow"
	arg := NewArgument().WithEs(externalArrowParam(fs, path, int64(len(payload)), tree.ARROW_CONTAINER_FILE))
	require.NoError(t, arg.SetAllocationAccount(account))
	require.NoError(t, arg.Prepare(proc))
	for _, expected := range [][]int64{{1, 2}, {3, 4}} {
		result, err := arg.Call(proc)
		require.NoError(t, err)
		require.Equal(t, vm.ExecNext, result.Status)
		require.Equal(t, expected, vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[0]))
	}
	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, result.Status)
	arg.Free(proc, false, nil)
	require.Zero(t, account.Snapshot().Used)
	require.NoError(t, arg.ClearAllocationAccount(account))
	arg.Release()
	account.Seal()
	_, err = registry.Finalize(account)
	require.NoError(t, err)

	// Fix the ETag during Open, replace the object, then force the next record
	// range read. An unversioned MinIO bucket must fail rather than combine
	// blocks from two object generations.
	identityPath := "etl:identity.arrow"
	identity, err := fs.StatFileIdentity(ctx, identityPath)
	require.NoError(t, err)
	require.Empty(t, identity.VersionID)
	require.NotEmpty(t, identity.ETag)
	registry, err = mpool.NewAllocationAccountRegistry(1, 128)
	require.NoError(t, err)
	account, err = registry.Open(64 << 20)
	require.NoError(t, err)
	proc = newArrowLoadTestProc(t)
	param := externalArrowParam(fs, identityPath, int64(len(payload)), tree.ARROW_CONTAINER_FILE)
	// This direct reader path must bind the policy normally installed by Prepare.
	param.Extern.Ctx = process.SQLFileAccessContext(proc.Ctx, proc)
	param.Fileparam.FileIndex = 1
	param.Fileparam.Filepath = identityPath
	reader, err := NewArrowReader(param, proc, account)
	require.NoError(t, err)
	fileEmpty, err := reader.Open(param, proc)
	require.NoError(t, err)
	require.False(t, fileEmpty)

	replacement := append([]byte(nil), payload...)
	replacement[len(replacement)/2] ^= 0xff
	upload("identity.arrow", replacement)
	_, _, err = reader.PublishBatch(ctx, proc, nil)
	require.ErrorIs(t, err, fileservice.ErrObjectChanged)
	require.NoError(t, reader.Close())
	require.Zero(t, account.Snapshot().Used)
	account.Seal()
	_, err = registry.Finalize(account)
	require.NoError(t, err)
}

type localArrowMinIO struct {
	endpoint string
	bucket   string
	user     string
	password string
	client   *minio.Client
}

func startLocalArrowMinIO(t *testing.T) localArrowMinIO {
	t.Helper()
	executable, err := exec.LookPath("minio")
	if errors.Is(err, exec.ErrNotFound) {
		t.Skip("local MinIO binary is not installed")
	}
	require.NoError(t, err)

	reserveAddress := func() string {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		address := listener.Addr().String()
		require.NoError(t, listener.Close())
		return address
	}
	endpoint, consoleEndpoint := reserveAddress(), reserveAddress()
	dataDir := t.TempDir()
	logPath := filepath.Join(t.TempDir(), "minio.log")
	logFile, err := os.Create(logPath)
	require.NoError(t, err)

	const user = "arrowtest"
	const password = "arrowtest-secret"
	command := exec.Command(
		executable, "server", dataDir,
		"--address", endpoint, "--console-address", consoleEndpoint,
	)
	command.Env = append(os.Environ(),
		"MINIO_ROOT_USER="+user,
		"MINIO_ROOT_PASSWORD="+password,
	)
	command.Stdout = logFile
	command.Stderr = logFile
	require.NoError(t, command.Start())
	t.Cleanup(func() {
		_ = command.Process.Kill()
		_, _ = command.Process.Wait()
		_ = logFile.Close()
	})

	client, err := minio.New(endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(user, password, ""),
		Secure: false,
		Region: "us-east-1",
	})
	require.NoError(t, err)
	bucket := "matrixone-arrow-test"
	deadline := time.Now().Add(15 * time.Second)
	for {
		err = client.MakeBucket(context.Background(), bucket, minio.MakeBucketOptions{Region: "us-east-1"})
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			_ = command.Process.Kill()
			_, _ = command.Process.Wait()
			_ = logFile.Close()
			logBytes, _ := os.ReadFile(logPath)
			t.Fatalf("start local MinIO: %v\n%s", err, logBytes)
		}
		time.Sleep(100 * time.Millisecond)
	}
	return localArrowMinIO{
		endpoint: endpoint, bucket: bucket, user: user, password: password, client: client,
	}
}

func TestExternalArrowSkipsZeroRowRecordBatches(t *testing.T) {
	for _, container := range []string{tree.ARROW_CONTAINER_FILE, tree.ARROW_CONTAINER_STREAM} {
		t.Run(container, func(t *testing.T) {
			payload := makeExternalArrowIPCWithRows(t, container, [][]int64{
				{}, {1, 2}, {}, {3}, {},
			})
			fs, err := fileservice.NewMemoryFS("etl", fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			path := "etl:empty-records-" + container + ".arrow"
			require.NoError(t, fs.Write(context.Background(), fileservice.IOVector{
				FilePath: path,
				Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(payload)), Data: payload}},
			}))

			registry, err := mpool.NewAllocationAccountRegistry(1, 128)
			require.NoError(t, err)
			account, err := registry.Open(64 << 20)
			require.NoError(t, err)
			proc := newArrowLoadTestProc(t)
			arg := NewArgument().WithEs(externalArrowParam(fs, path, int64(len(payload)), container))
			require.NoError(t, arg.SetAllocationAccount(account))
			require.NoError(t, arg.Prepare(proc))

			for _, expected := range [][]int64{{1, 2}, {3}} {
				result, err := arg.Call(proc)
				require.NoError(t, err)
				require.Equal(t, vm.ExecNext, result.Status)
				require.Equal(t, expected, vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[0]))
			}
			result, err := arg.Call(proc)
			require.NoError(t, err)
			require.Equal(t, vm.ExecStop, result.Status)

			arg.Free(proc, false, nil)
			require.Zero(t, account.Snapshot().Used)
			require.NoError(t, arg.ClearAllocationAccount(account))
			arg.Release()
			account.Seal()
			_, err = registry.Finalize(account)
			require.NoError(t, err)
		})
	}
}

// The reader keeps a record only while its published batch borrows from it.
// A fully materialized batch borrows nothing, so publishing it does not keep
// its record's range admitted while the next record is read: the IPC reader
// releases it at the next Next. A borrowed batch retains its record, so its
// range stays admitted alongside the next one.
func TestExternalArrowRetainsRecordOnlyForBorrowedOutput(t *testing.T) {
	// Two records of the same shape and size, read through range admission.
	payload := makeExternalArrowIPCWithRows(t, tree.ARROW_CONTAINER_FILE, [][]int64{{1, 2}, {3, 4}})
	pinnedNow := func() int64 {
		arrowPinnedMetricState.Lock()
		defer arrowPinnedMetricState.Unlock()
		return arrowPinnedMetricState.current
	}
	run := func(t *testing.T, materialize bool) (retained bool, pinned int64) {
		fs, err := fileservice.NewMemoryFS("etl", fileservice.DisabledCacheConfig, nil)
		require.NoError(t, err)
		path := "etl:retain-record.arrow"
		require.NoError(t, fs.Write(context.Background(), fileservice.IOVector{
			FilePath: path,
			Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(payload)), Data: payload}},
		}))
		registry, err := mpool.NewAllocationAccountRegistry(1, 128)
		require.NoError(t, err)
		account, err := registry.Open(64 << 20)
		require.NoError(t, err)
		proc := newArrowLoadTestProc(t)
		param := externalArrowParam(fs, path, int64(len(payload)), tree.ARROW_CONTAINER_FILE)
		param.ArrowForceMaterialize = materialize
		arg := NewArgument().WithEs(param)
		require.NoError(t, arg.SetAllocationAccount(account))
		require.NoError(t, arg.Prepare(proc))
		before := pinnedNow()

		result, err := arg.Call(proc)
		require.NoError(t, err)
		require.Equal(t, vm.ExecNext, result.Status)
		require.Equal(t, []int64{1, 2}, vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[0]))
		reader, ok := arg.reader.(*ArrowReader)
		require.True(t, ok)
		retained = reader.publishedRecord != nil
		// The next record has already been read: the first record's range
		// is still admitted only if the reader retained it.
		pinned = pinnedNow() - before

		result, err = arg.Call(proc)
		require.NoError(t, err)
		require.Equal(t, vm.ExecNext, result.Status)
		require.Equal(t, []int64{3, 4}, vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[0]))
		result, err = arg.Call(proc)
		require.NoError(t, err)
		require.Equal(t, vm.ExecStop, result.Status)

		arg.Free(proc, false, nil)
		require.Equal(t, before, pinnedNow(), "every range lease is released")
		require.Zero(t, account.Snapshot().Used)
		require.NoError(t, arg.ClearAllocationAccount(account))
		arg.Release()
		account.Seal()
		_, err = registry.Finalize(account)
		require.NoError(t, err)
		return retained, pinned
	}

	materializedRetained, materializedPinned := run(t, true)
	borrowedRetained, borrowedPinned := run(t, false)
	require.False(t, materializedRetained, "a materialized batch borrows nothing from its record")
	require.True(t, borrowedRetained, "a borrowed batch keeps its record alive")
	require.Positive(t, materializedPinned, "the prefetched next record is admitted")
	require.Equal(t, 2*materializedPinned, borrowedPinned,
		"only a borrowed batch keeps its own record's range admitted beside the next one")
}

// An import whose output is fully materialized needs one record's budget, not
// one per record: the reader does not keep a record its published batch does
// not borrow from, so reading ahead never holds two records' ranges at once.
// The account limit is the peak usage of a one-record import of the same
// shape; a multi-record import must complete within it. Date32 -> DATE always
// materializes; the forced case materializes columns that could borrow.
func TestExternalArrowMaterializedImportFitsOneRecordBudget(t *testing.T) {
	type load struct {
		peak uint64
		rows int
	}
	run := func(t *testing.T, payload []byte, newParam func(fileservice.FileService, string, int64) *ExternalParam, limit uint64) (load, error) {
		fs, err := fileservice.NewMemoryFS("etl", fileservice.DisabledCacheConfig, nil)
		require.NoError(t, err)
		path := "etl:materialized-budget.arrow"
		require.NoError(t, fs.Write(context.Background(), fileservice.IOVector{
			FilePath: path,
			Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(payload)), Data: payload}},
		}))
		registry, err := mpool.NewAllocationAccountRegistry(1, 128)
		require.NoError(t, err)
		account, err := registry.Open(limit)
		require.NoError(t, err)
		proc := newArrowLoadTestProc(t)
		arg := NewArgument().WithEs(newParam(fs, path, int64(len(payload))))
		require.NoError(t, arg.SetAllocationAccount(account))
		require.NoError(t, arg.Prepare(proc))

		var got load
		var runErr error
		for {
			result, err := arg.Call(proc)
			if err != nil {
				runErr = err
				break
			}
			if result.Status == vm.ExecStop {
				break
			}
			got.rows += result.Batch.RowCount()
		}
		arg.Free(proc, false, nil)
		got.peak = account.Snapshot().Peak
		require.Zero(t, account.Snapshot().Used, "every path releases the account")
		require.NoError(t, arg.ClearAllocationAccount(account))
		arg.Release()
		account.Seal()
		_, err = registry.Finalize(account)
		require.NoError(t, err)
		return got, runErr
	}

	cases := []struct {
		name     string
		payload  func(records int) []byte
		newParam func(fileservice.FileService, string, int64) *ExternalParam
	}{
		{
			name: "date32",
			payload: func(records int) []byte {
				return makeExternalArrowDate32IPC(t, records, 64)
			},
			newParam: func(fs fileservice.FileService, path string, size int64) *ExternalParam {
				param := externalArrowParam(fs, path, size, tree.ARROW_CONTAINER_FILE)
				param.Attrs = []plan.ExternAttr{{ColName: "d", ColIndex: 0, ColFieldIndex: 0}}
				param.Cols = []*plan.ColDef{{Name: "d", Typ: plan.Type{Id: int32(types.T_date)}}}
				return param
			},
		},
		{
			name: "forced",
			payload: func(records int) []byte {
				batches := make([][]int64, records)
				for i := range batches {
					batches[i] = []int64{int64(2*i + 1), int64(2*i + 2)}
				}
				return makeExternalArrowIPCWithRows(t, tree.ARROW_CONTAINER_FILE, batches)
			},
			newParam: func(fs fileservice.FileService, path string, size int64) *ExternalParam {
				param := externalArrowParam(fs, path, size, tree.ARROW_CONTAINER_FILE)
				param.ArrowForceMaterialize = true
				return param
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			one, err := run(t, tc.payload(1), tc.newParam, 64<<20)
			require.NoError(t, err)
			require.Positive(t, one.peak)

			const records = 3
			many, err := run(t, tc.payload(records), tc.newParam, one.peak)
			require.NoError(t, err, "a materialized import must fit one record's budget")
			require.Equal(t, records*one.rows, many.rows)
			require.LessOrEqual(t, many.peak, one.peak)
		})
	}
}

func TestExternalArrowPrepareFailsClosedBeforeIO(t *testing.T) {
	proc := newArrowLoadTestProc(t)
	for _, test := range []struct {
		name       string
		externType int32
		scope      pipeline.ArrowExecutionScope
	}{
		{"missing-scope", int32(plan.ExternType_LOAD), pipeline.ArrowExecutionScope_UnknownArrowExecutionScope},
		{"external-table", int32(plan.ExternType_EXTERNAL_TB), pipeline.ArrowExecutionScope_ArrowLoadData},
	} {
		t.Run(test.name, func(t *testing.T) {
			param := externalArrowParam(nil, "does-not-exist.arrow", 1, tree.ARROW_CONTAINER_FILE)
			param.Extern.ExternType = test.externType
			param.ArrowExecutionScope = test.scope
			arg := NewArgument().WithEs(param)
			err := arg.Prepare(proc)
			require.Error(t, err)
			require.Contains(t, err.Error(), "supported only by LOAD DATA")
			require.Nil(t, arg.reader)
			arg.Free(proc, true, err)
			arg.Release()
		})
	}
}

func TestExternalArrowPrepareEnforcesWorkerRolloutGate(t *testing.T) {
	proc := newArrowLoadTestProc(t)
	defer proc.Free()
	settings := proc.Ctx.Value(config.ParameterUnitKey).(*config.ParameterUnit).SV

	param := externalArrowParam(nil, "worker-gate.arrow", 1, tree.ARROW_CONTAINER_FILE)
	// Fanout scopes deliberately clear the user PARALLEL request after their
	// ranges are assigned. The serialized execution signal, not that request,
	// is what makes this an executing distributed scope on the worker.
	param.Extern.Parallel = false
	param.ArrowDistributedExecution = true
	settings.ArrowLoad.DistributedEnabled = false
	arg := NewArgument().WithEs(param)
	err := arg.Prepare(proc)
	require.ErrorContains(t, err, "distributed Arrow LOAD is disabled")
	require.Nil(t, arg.reader)
	arg.Release()

	settings.ArrowLoad.DistributedEnabled = true
	registry, err := mpool.NewAllocationAccountRegistry(1, 128)
	require.NoError(t, err)
	account, err := registry.Open(64 << 20)
	require.NoError(t, err)
	arg = NewArgument().WithEs(param)
	require.NoError(t, arg.SetAllocationAccount(account))
	require.NoError(t, arg.Prepare(proc))
	arg.Free(proc, false, nil)
	require.NoError(t, arg.ClearAllocationAccount(account))
	arg.Release()
	account.Seal()
	_, err = registry.Finalize(account)
	require.NoError(t, err)

	settings.ArrowLoad.DistributedEnabled = false
	settings.ArrowLoad.S3Enabled = false
	param = externalArrowParam(nil, "s3-gate.arrow", 1, tree.ARROW_CONTAINER_FILE)
	param.Extern.ScanType = tree.S3
	arg = NewArgument().WithEs(param)
	err = arg.Prepare(proc)
	require.ErrorContains(t, err, "S3 or stage is disabled")
	require.Nil(t, arg.reader)
	arg.Release()

	// A nil service on a borrowed parameter must be filled from this worker
	// before classifying an S3-backed alias, without changing the template.
	alias, err := fileservice.NewS3FS(proc.Ctx, fileservice.ObjectStorageArguments{
		Name: "archive", Endpoint: "disk", Bucket: t.TempDir(), NoBucketValidation: true,
	}, fileservice.DisabledCacheConfig, nil, true, true)
	require.NoError(t, err)
	t.Cleanup(func() { alias.Close(context.Background()) })
	services, err := fileservice.NewFileServices("archive", alias)
	require.NoError(t, err)
	proc.Base.FileService = services
	param = externalArrowParam(nil, "archive:missing.arrow", 1, tree.ARROW_CONTAINER_FILE)
	borrowed := param.Extern
	arg = NewArgument().WithEs(param)
	defer func() {
		arg.Free(proc, true, err)
		arg.Release()
	}()
	err = arg.Prepare(proc)
	require.ErrorContains(t, err, "S3 or stage is disabled")
	require.Nil(t, arg.reader)
	require.Nil(t, borrowed.FileService)
	require.Same(t, services, arg.Es.Extern.FileService)
}

func TestExternalArrowAllocationAccountContract(t *testing.T) {
	registry, err := mpool.NewAllocationAccountRegistry(2, 2)
	require.NoError(t, err)
	first, err := registry.Open(1)
	require.NoError(t, err)
	second, err := registry.Open(1)
	require.NoError(t, err)
	arg := NewArgument().WithEs(&ExternalParam{ExParamConst: ExParamConst{
		ArrowExecutionScope: pipeline.ArrowExecutionScope_ArrowLoadData,
	}})
	require.ErrorIs(t, arg.SetAllocationAccount(nil), mpool.ErrAllocationAccountInvalid)
	require.NoError(t, arg.SetAllocationAccount(first))
	require.NoError(t, arg.SetAllocationAccount(first))
	require.ErrorIs(t, arg.SetAllocationAccount(second), mpool.ErrAllocationAccountMismatch)
	require.ErrorIs(t, arg.ClearAllocationAccount(second), mpool.ErrAllocationAccountMismatch)
	require.NoError(t, arg.ClearAllocationAccount(first))
	arg.Release()
	first.Seal()
	second.Seal()
	_, err = registry.Finalize(first)
	require.NoError(t, err)
	_, err = registry.Finalize(second)
	require.NoError(t, err)
}

func TestBuildArrowTargetsUsesPhysicalColumnTypeAcrossGeneratedGap(t *testing.T) {
	attrs := []plan.ExternAttr{
		{ColName: "payload", ColIndex: 0, ColFieldIndex: 0},
		{ColName: "id", ColIndex: 2, ColFieldIndex: 1},
	}
	cols := []*plan.ColDef{
		{Name: "payload", Typ: plan.Type{Id: int32(types.T_varchar), Width: 128}},
		{Name: "generated", Typ: plan.Type{Id: int32(types.T_float64)}, GeneratedCol: &plan.GeneratedCol{}},
		{Name: "id", Typ: plan.Type{Id: int32(types.T_int64), NotNullable: true}},
	}
	targets, err := BuildArrowTargets(context.Background(), attrs, cols)
	require.NoError(t, err)
	require.Len(t, targets, 2)
	require.Equal(t, "payload", targets[0].Name)
	require.Equal(t, types.T_varchar, targets[0].Type.Oid)
	require.Equal(t, int32(128), targets[0].Type.Width)
	require.Equal(t, 0, targets[0].MOIndex)
	require.Equal(t, "payload", targets[0].AttrName)
	require.Equal(t, "id", targets[1].Name)
	require.Equal(t, types.T_int64, targets[1].Type.Oid)
	require.True(t, targets[1].NotNull)
	require.Equal(t, 1, targets[1].MOIndex)
	require.Equal(t, "id", targets[1].AttrName)

	cols[2].Typ = plan.Type{Id: int32(types.T_uint64), Enumvalues: ",", NotNullable: true}
	targets, err = BuildArrowTargets(context.Background(), attrs, cols)
	require.NoError(t, err)
	require.Equal(t, ",", targets[1].SetValues)
	require.Equal(t, 1, targets[1].MOIndex)
	require.Empty(t, targets[0].SetValues)

	_, err = BuildArrowTargets(context.Background(), []plan.ExternAttr{{ColIndex: 3}}, cols)
	require.ErrorContains(t, err, "index 3")
}

func TestBuildArrowTargetsPreservesExplicitExternalFieldOrder(t *testing.T) {
	attrs := []plan.ExternAttr{
		{ColName: "a", ColIndex: 0, ColFieldIndex: 1},
		{ColName: "b", ColIndex: 1, ColFieldIndex: 0},
	}
	cols := []*plan.ColDef{
		{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
	}
	targets, err := BuildArrowTargets(context.Background(), attrs, cols)
	require.NoError(t, err)
	require.Equal(t, "b", targets[0].Name)
	require.Equal(t, 1, targets[0].MOIndex)
	require.Equal(t, "a", targets[1].Name)
	require.Equal(t, 0, targets[1].MOIndex)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "source_first", Type: arrow.PrimitiveTypes.Int64},
		{Name: "source_second", Type: arrow.PrimitiveTypes.Int64},
	}, nil)
	conversion, err := arrowbridge.BindLoad(
		context.Background(), schema, targets, arrowbridge.MatchByPosition,
	)
	require.NoError(t, err)
	allocator := memory.NewGoAllocator()
	firstBuilder := array.NewInt64Builder(allocator)
	firstBuilder.Append(11)
	first := firstBuilder.NewArray()
	firstBuilder.Release()
	defer first.Release()
	secondBuilder := array.NewInt64Builder(allocator)
	secondBuilder.Append(22)
	second := secondBuilder.NewArray()
	secondBuilder.Release()
	defer second.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{first, second}, 1)
	defer record.Release()
	mp := mpool.MustNewZero()
	converted, _, err := conversion.Convert(context.Background(), record, mp, arrowbridge.ConvertOptions{})
	require.NoError(t, err)
	require.Equal(t, []int64{22}, vector.MustFixedColNoTypeCheck[int64](converted.Vecs[0]))
	require.Equal(t, []int64{11}, vector.MustFixedColNoTypeCheck[int64](converted.Vecs[1]))
	converted.Clean(mp)
	require.Zero(t, mp.CurrNB())

	_, err = BuildArrowTargets(context.Background(), []plan.ExternAttr{
		{ColIndex: 0, ColFieldIndex: 1},
		{ColIndex: 1, ColFieldIndex: 1},
	}, cols)
	require.ErrorContains(t, err, "source field index 1 is duplicated")
	_, err = BuildArrowTargets(context.Background(), []plan.ExternAttr{
		{ColIndex: 0, ColFieldIndex: 2},
		{ColIndex: 1, ColFieldIndex: 0},
	}, cols)
	require.ErrorContains(t, err, "source field index 2 is invalid")
}

func TestExternalArrowFileRecordBatchShard(t *testing.T) {
	payload := makeExternalArrowIPC(t, tree.ARROW_CONTAINER_FILE)
	fs, err := fileservice.NewMemoryFS("etl", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	path := "etl:shard.arrow"
	require.NoError(t, fs.Write(context.Background(), fileservice.IOVector{
		FilePath: path,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(payload)), Data: payload}},
	}))
	registry, err := mpool.NewAllocationAccountRegistry(1, 128)
	require.NoError(t, err)
	account, err := registry.Open(64 << 20)
	require.NoError(t, err)
	proc := newArrowLoadTestProc(t)
	param := externalArrowParam(fs, path, int64(len(payload)), tree.ARROW_CONTAINER_FILE)
	param.ArrowRecordBatchShards = []*pipeline.ArrowRecordBatchShard{{
		FileIndex: 0, RecordBatchStart: 1, RecordBatchEnd: 2,
		EstimatedRows: 2, EstimatedWireBytes: int64(len(payload)),
	}}
	arg := NewArgument().WithEs(param)
	require.NoError(t, arg.SetAllocationAccount(account))
	require.NoError(t, arg.Prepare(proc))
	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.Equal(t, []int64{3, 4}, vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[0]))
	result, err = arg.Call(proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, result.Status)
	arg.Free(proc, false, nil)
	require.Zero(t, account.Snapshot().Used)
	require.NoError(t, arg.ClearAllocationAccount(account))
	arg.Release()
	account.Seal()
	_, err = registry.Finalize(account)
	require.NoError(t, err)
}

func TestExternalArrowConversionPlanVersionAndFingerprintFailClosed(t *testing.T) {
	proc := newArrowLoadTestProc(t)
	for _, test := range []struct {
		name        string
		version     uint32
		fingerprint []byte
	}{
		{name: "unknown-version", version: arrowbridge.ConversionPlanVersion + 1},
		{name: "malformed-fingerprint", version: arrowbridge.ConversionPlanVersion, fingerprint: []byte{1}},
	} {
		t.Run(test.name, func(t *testing.T) {
			param := externalArrowParam(nil, "unused.arrow", 1, tree.ARROW_CONTAINER_FILE)
			param.ArrowConversionPlanVersion = test.version
			param.ArrowSchemaFingerprint = test.fingerprint
			registry, err := mpool.NewAllocationAccountRegistry(1, 8)
			require.NoError(t, err)
			account, err := registry.Open(1 << 20)
			require.NoError(t, err)
			arg := NewArgument().WithEs(param)
			require.NoError(t, arg.SetAllocationAccount(account))
			err = arg.Prepare(proc)
			require.Error(t, err)
			arg.Free(proc, true, err)
			require.NoError(t, arg.ClearAllocationAccount(account))
			arg.Release()
			account.Seal()
			_, finalizeErr := registry.Finalize(account)
			require.NoError(t, finalizeErr)
		})
	}
}

func TestExternalArrowRejectsPlannedFingerprintMismatchBeforeRecordRead(t *testing.T) {
	payload := makeExternalArrowIPC(t, tree.ARROW_CONTAINER_FILE)
	fs, err := fileservice.NewMemoryFS("etl", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	path := "etl:fingerprint.arrow"
	require.NoError(t, fs.Write(context.Background(), fileservice.IOVector{
		FilePath: path,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(payload)), Data: payload}},
	}))
	registry, err := mpool.NewAllocationAccountRegistry(1, 128)
	require.NoError(t, err)
	account, err := registry.Open(64 << 20)
	require.NoError(t, err)
	proc := newArrowLoadTestProc(t)
	param := externalArrowParam(fs, path, int64(len(payload)), tree.ARROW_CONTAINER_FILE)
	param.ArrowSchemaFingerprint = make([]byte, 32)
	arg := NewArgument().WithEs(param)
	require.NoError(t, arg.SetAllocationAccount(account))
	require.NoError(t, arg.Prepare(proc))
	_, err = arg.Call(proc)
	require.ErrorContains(t, err, "does not match the planned contract")
	arg.Free(proc, true, err)
	require.NoError(t, arg.ClearAllocationAccount(account))
	arg.Release()
	account.Seal()
	_, finalizeErr := registry.Finalize(account)
	require.NoError(t, finalizeErr)
}

func TestExternalArrowFailurePathsReleaseAllocationAccount(t *testing.T) {
	payload := makeExternalArrowIPC(t, tree.ARROW_CONTAINER_FILE)
	for _, test := range []struct {
		name       string
		limit      uint64
		cancelRead bool
	}{
		{name: "capacity-during-open", limit: 32},
		{name: "cancellation-after-borrowed-batch", limit: 64 << 20, cancelRead: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			fs, err := fileservice.NewMemoryFS("etl", fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			path := "etl:failure-" + test.name + ".arrow"
			require.NoError(t, fs.Write(context.Background(), fileservice.IOVector{
				FilePath: path,
				Entries: []fileservice.IOEntry{{
					Offset: 0, Size: int64(len(payload)), Data: payload,
				}},
			}))
			registry, err := mpool.NewAllocationAccountRegistry(1, 128)
			require.NoError(t, err)
			account, err := registry.Open(test.limit)
			require.NoError(t, err)
			proc := newArrowLoadTestProc(t)
			arg := NewArgument().WithEs(externalArrowParam(
				fs, path, int64(len(payload)), tree.ARROW_CONTAINER_FILE,
			))
			require.NoError(t, arg.SetAllocationAccount(account))
			require.NoError(t, arg.Prepare(proc))

			if test.cancelRead {
				_, err = arg.Call(proc)
				require.NoError(t, err)
				require.Greater(t, account.Snapshot().Used, uint64(0))
				ctx, cancel := context.WithCancel(proc.Ctx)
				proc.Ctx = ctx
				cancel()
				_, err = arg.Call(proc)
				require.ErrorIs(t, err, context.Canceled)
			} else {
				_, err = arg.Call(proc)
				require.Error(t, err)
				require.True(t,
					errors.Is(err, mpool.ErrAllocationAccountCapacity) ||
						mpool.IsMPoolCapacityFailure(err), err)
			}

			arg.Free(proc, true, err)
			require.Zero(t, account.Snapshot().Used)
			require.NoError(t, arg.ClearAllocationAccount(account))
			arg.Release()
			account.Seal()
			_, finalizeErr := registry.Finalize(account)
			require.NoError(t, finalizeErr)
		})
	}
}

func TestFitArrowBatchUsesActualCanonicalWireSize(t *testing.T) {
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
	for _, value := range []string{
		"first payload longer than twenty three bytes",
		"second payload longer than twenty three bytes",
		"third payload longer than twenty three bytes",
	} {
		require.NoError(t, vector.AppendBytes(bat.Vecs[0], []byte(value), false, mp))
	}
	bat.SetRowCount(3)
	twoRows, err := bat.Window(0, 2)
	require.NoError(t, err)
	twoSize, err := twoRows.MarshalBinarySize()
	require.NoError(t, err)
	twoRows.Clean(mp)
	oneRow, err := bat.Window(0, 1)
	require.NoError(t, err)
	oneSize, err := oneRow.MarshalBinarySize()
	require.NoError(t, err)
	oneRow.Clean(mp)
	require.Greater(t, twoSize, oneSize)

	fitted, rows, err := fitArrowBatchToWireBudget(
		context.Background(), bat, uint64(twoSize-1), mp,
	)
	require.NoError(t, err)
	require.Equal(t, 1, rows)
	actual, err := fitted.MarshalBinarySize()
	require.NoError(t, err)
	require.LessOrEqual(t, uint64(actual), uint64(twoSize-1))
	require.Equal(t, "first payload longer than twenty three bytes", fitted.Vecs[0].GetStringAt(0))
	fitted.Clean(mp)
	require.Zero(t, mp.CurrNB())
}

func TestFitArrowBatchRetainsEligibleBorrowedPrefix(t *testing.T) {
	mp := mpool.MustNewZero()
	// The reader owns the Arrow buffer the converted batch borrows.
	data := types.EncodeSlice([]int64{11, 22, 33})
	vec, err := vector.NewVecWithData(types.T_int64.ToType(), 3, data, nil, nil), error(nil)
	require.NoError(t, err)
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vec
	bat.SetRowCount(3)

	twoRows, err := bat.Window(0, 2)
	require.NoError(t, err)
	twoSize, err := twoRows.MarshalBinarySize()
	require.NoError(t, err)
	twoRows.Clean(mp)
	oneRow, err := bat.Window(0, 1)
	require.NoError(t, err)
	oneSize, err := oneRow.MarshalBinarySize()
	require.NoError(t, err)
	oneRow.Clean(mp)
	require.Greater(t, twoSize, oneSize)

	sourcePointer := uintptr(unsafe.Pointer(unsafe.SliceData(data)))
	fitted, rows, err := fitArrowBatchToWireBudget(
		context.Background(), bat, uint64(twoSize-1), mp,
	)
	require.NoError(t, err)
	require.Equal(t, 1, rows)
	require.True(t, fitted.Vecs[0].IsReadOnly())
	require.Equal(t, sourcePointer,
		uintptr(unsafe.Pointer(unsafe.SliceData(fitted.Vecs[0].GetData()))))
	require.Equal(t, []int64{11}, vector.MustFixedColNoTypeCheck[int64](fitted.Vecs[0]))
	// The borrowed prefix still aliases the reader's buffer after the
	// source batch was cleaned.
	require.Equal(t, sourcePointer,
		uintptr(unsafe.Pointer(unsafe.SliceData(fitted.Vecs[0].GetData()))))

	fitted.Clean(mp)
	require.Zero(t, mp.CurrNB())
}

func TestFitArrowBatchRejectsOversizedFirstRow(t *testing.T) {
	for _, rows := range []int{1, 2} {
		t.Run(fmt.Sprintf("rows-%d", rows), func(t *testing.T) {
			mp := mpool.MustNewZero()
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
			for row := 0; row < rows; row++ {
				value := bytes.Repeat([]byte{'x'}, 256)
				require.NoError(t, vector.AppendBytes(bat.Vecs[0], value, false, mp))
			}
			bat.SetRowCount(rows)
			_, fittedRows, err := fitArrowBatchToWireBudget(
				context.Background(), bat, 64, mp,
			)
			require.ErrorContains(t, err, "exceeds batch limit")
			require.Zero(t, fittedRows)
			bat.Clean(mp)
			require.Zero(t, mp.CurrNB())
		})
	}
}

func externalArrowParam(fs fileservice.FileService, path string, size int64, container string) *ExternalParam {
	return &ExternalParam{
		ExParamConst: ExParamConst{
			ArrowExecutionScope:        pipeline.ArrowExecutionScope_ArrowLoadData,
			ArrowConversionPlanVersion: arrowbridge.ConversionPlanVersion,
			Attrs: []plan.ExternAttr{
				{ColName: "id", ColIndex: 0, ColFieldIndex: 0},
				{ColName: "name", ColIndex: 1, ColFieldIndex: 1},
			},
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int64), NotNullable: true}},
				{Name: "name", Typ: plan.Type{Id: int32(types.T_varchar), Width: 100}},
			},
			FileList: []string{path},
			FileSize: []int64{size},
			Extern: &tree.ExternParam{
				ExParamConst: tree.ExParamConst{
					ScanType: tree.INFILE, Filepath: path, Format: tree.ARROW,
					ArrowContainer: container, Tail: &tree.TailParameter{},
				},
				ExParam: tree.ExParam{ExternType: int32(plan.ExternType_LOAD), FileService: fs},
			},
			Ctx: context.Background(),
		},
		ExParam: ExParam{Fileparam: &ExFileparam{}, Filter: &FilterParam{}},
	}
}

func externalArrowDecimalParam(fs fileservice.FileService, path string, size int64, container string, attributed bool) *ExternalParam {
	typ := plan.Type{Id: int32(types.T_decimal128), Width: 18, Scale: 2}
	if attributed {
		typ.NumericAttributes = types.NumericAttributeUnsigned
	}
	return &ExternalParam{
		ExParamConst: ExParamConst{
			ArrowExecutionScope:        pipeline.ArrowExecutionScope_ArrowLoadData,
			ArrowConversionPlanVersion: arrowbridge.ConversionPlanVersion,
			Attrs: []plan.ExternAttr{
				{ColName: "d", ColIndex: 0, ColFieldIndex: 0},
			},
			Cols: []*plan.ColDef{
				{Name: "d", Typ: typ},
			},
			FileList: []string{path},
			FileSize: []int64{size},
			Extern: &tree.ExternParam{
				ExParamConst: tree.ExParamConst{
					ScanType: tree.INFILE, Filepath: path, Format: tree.ARROW,
					ArrowContainer: container, Tail: &tree.TailParameter{},
				},
				ExParam: tree.ExParam{ExternType: int32(plan.ExternType_LOAD), FileService: fs},
			},
			Ctx: context.Background(),
		},
		ExParam: ExParam{Fileparam: &ExFileparam{}, Filter: &FilterParam{}},
	}
}

func makeExternalArrowDecimalIPC(t *testing.T, container string) []byte {
	t.Helper()
	allocator := memory.NewGoAllocator()
	decimalType := &arrow.Decimal128Type{Precision: 18, Scale: 2}
	schema := arrow.NewSchema([]arrow.Field{{Name: "d", Type: decimalType, Nullable: true}}, nil)
	var output bytes.Buffer
	writeRecords := func(write func(arrow.RecordBatch) error) {
		builder := array.NewRecordBuilder(allocator, schema)
		builder.Field(0).(*array.Decimal128Builder).AppendValues([]decimal128.Num{
			decimal128.FromBigInt(big.NewInt(12345)),
			decimal128.FromBigInt(big.NewInt(-150)),
			decimal128.FromBigInt(big.NewInt(0)),
		}, []bool{true, true, false})
		record := builder.NewRecordBatch()
		require.NoError(t, write(record))
		record.Release()
		builder.Release()
	}
	if container == tree.ARROW_CONTAINER_FILE {
		writer, err := ipc.NewFileWriter(&output, ipc.WithSchema(schema), ipc.WithAllocator(allocator))
		require.NoError(t, err)
		writeRecords(writer.Write)
		require.NoError(t, writer.Close())
	} else {
		writer := ipc.NewWriter(&output, ipc.WithSchema(schema), ipc.WithAllocator(allocator))
		writeRecords(writer.Write)
		require.NoError(t, writer.Close())
	}
	return append([]byte(nil), output.Bytes()...)
}

func newArrowLoadTestProc(t *testing.T) *process.Process {
	t.Helper()
	proc := testutil.NewProc(t)
	proc.Base.SessionInfo.Account = "sys"
	proc.Base.SessionInfo.Role = "moadmin"
	frontend := &config.FrontendParameters{}
	frontend.SetDefaultValues()
	proc.Ctx = context.WithValue(proc.Ctx, config.ParameterUnitKey,
		config.NewParameterUnit(frontend, nil, nil, nil))
	return proc
}

func makeExternalArrowIPC(t *testing.T, container string) []byte {
	t.Helper()
	allocator := memory.NewGoAllocator()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	var output bytes.Buffer
	writeRecords := func(write func(arrow.RecordBatch) error) {
		for offset := int64(0); offset < 4; offset += 2 {
			builder := array.NewRecordBuilder(allocator, schema)
			builder.Field(0).(*array.Int64Builder).AppendValues([]int64{offset + 1, offset + 2}, nil)
			builder.Field(1).(*array.StringBuilder).AppendValues(
				[]string{"a payload longer than twenty three bytes", "short"}, []bool{true, offset == 0},
			)
			record := builder.NewRecordBatch()
			require.NoError(t, write(record))
			record.Release()
			builder.Release()
		}
	}
	if container == tree.ARROW_CONTAINER_FILE {
		writer, err := ipc.NewFileWriter(&output, ipc.WithSchema(schema), ipc.WithAllocator(allocator))
		require.NoError(t, err)
		writeRecords(writer.Write)
		require.NoError(t, writer.Close())
	} else {
		writer := ipc.NewWriter(&output, ipc.WithSchema(schema), ipc.WithAllocator(allocator))
		writeRecords(writer.Write)
		require.NoError(t, writer.Close())
	}
	return append([]byte(nil), output.Bytes()...)
}

func makeExternalArrowIPCWithRows(t *testing.T, container string, batches [][]int64) []byte {
	t.Helper()
	allocator := memory.NewGoAllocator()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	var output bytes.Buffer
	writeRecords := func(write func(arrow.RecordBatch) error) {
		for _, ids := range batches {
			builder := array.NewRecordBuilder(allocator, schema)
			builder.Field(0).(*array.Int64Builder).AppendValues(ids, nil)
			names := make([]string, len(ids))
			valid := make([]bool, len(ids))
			for row, id := range ids {
				names[row] = fmt.Sprintf("row-%d payload longer than twenty three bytes", id)
				valid[row] = true
			}
			builder.Field(1).(*array.StringBuilder).AppendValues(names, valid)
			record := builder.NewRecordBatch()
			require.NoError(t, write(record))
			record.Release()
			builder.Release()
		}
	}
	if container == tree.ARROW_CONTAINER_FILE {
		writer, err := ipc.NewFileWriter(&output, ipc.WithSchema(schema), ipc.WithAllocator(allocator))
		require.NoError(t, err)
		writeRecords(writer.Write)
		require.NoError(t, writer.Close())
	} else {
		writer := ipc.NewWriter(&output, ipc.WithSchema(schema), ipc.WithAllocator(allocator))
		writeRecords(writer.Write)
		require.NoError(t, writer.Close())
	}
	return append([]byte(nil), output.Bytes()...)
}

// makeExternalArrowDate32IPC writes an Arrow IPC file of records record
// batches, each with rowsPerRecord Date32 values in column "d".
func makeExternalArrowDate32IPC(t *testing.T, records, rowsPerRecord int) []byte {
	t.Helper()
	allocator := memory.NewGoAllocator()
	schema := arrow.NewSchema([]arrow.Field{{Name: "d", Type: arrow.FixedWidthTypes.Date32, Nullable: true}}, nil)
	var output bytes.Buffer
	writer, err := ipc.NewFileWriter(&output, ipc.WithSchema(schema), ipc.WithAllocator(allocator))
	require.NoError(t, err)
	for record := 0; record < records; record++ {
		builder := array.NewRecordBuilder(allocator, schema)
		for row := 0; row < rowsPerRecord; row++ {
			builder.Field(0).(*array.Date32Builder).Append(arrow.Date32(19000 + record*rowsPerRecord + row))
		}
		batch := builder.NewRecordBatch()
		require.NoError(t, writer.Write(batch))
		batch.Release()
		builder.Release()
	}
	require.NoError(t, writer.Close())
	return append([]byte(nil), output.Bytes()...)
}

// TestExternalArrowLoadLocalFile loads an Arrow file from a local path through the ETL file
// service the reader opens for it, and frees it when the load ends.
func TestExternalArrowLoadLocalFile(t *testing.T) {
	fileBytes := makeExternalArrowIPC(t, tree.ARROW_CONTAINER_FILE)
	path := t.TempDir() + "/load.arrow"
	require.NoError(t, os.WriteFile(path, fileBytes, 0o644))
	ctx := fileservice.WithSQLFileAccess(context.Background(), "sys", "moadmin")
	param := externalArrowParam(nil, path, int64(len(fileBytes)), tree.ARROW_CONTAINER_FILE)
	param.Ctx = ctx
	param.Extern.Ctx = ctx

	registry, err := mpool.NewAllocationAccountRegistry(1, 128)
	require.NoError(t, err)
	account, err := registry.Open(64 << 20)
	require.NoError(t, err)
	proc := newArrowLoadTestProc(t)
	arg := NewArgument().WithEs(param)
	require.NoError(t, arg.SetAllocationAccount(account))
	require.NoError(t, arg.Prepare(proc))
	var ids []int64
	for {
		result, err := arg.Call(proc)
		require.NoError(t, err)
		if result.Status == vm.ExecStop {
			break
		}
		ids = append(ids, vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[0])...)
	}
	require.Equal(t, []int64{1, 2, 3, 4}, ids)
	arg.Free(proc, false, nil)
	require.NoError(t, arg.ClearAllocationAccount(account))
	arg.Release()
	account.Seal()
	_, err = registry.Finalize(account)
	require.NoError(t, err)
}
