// Copyright 2021 - 2024 Matrix Origin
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

package datasync

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
)

const (
	recordMaxSize = 10 * 1024 * 1024
)

var errRequiredLsnConflict = moerr.NewInternalErrorNoCtx("required LSN owner or revision changed")

// LogClient is a interface defines the operation of log entries.
type LogClient interface {
	// shardID returns the shardID of this shard.
	getShardID() uint64
	// getLeaderID returns the leader ID of the log shard.
	getLeaderID(ctx context.Context) (uint64, error)
	// write writes data to log service.
	write(ctx context.Context, data []byte) (uint64, error)
	// readEntries reads the log entries from the log storage.
	readEntries(ctx context.Context, lsn uint64) ([]logservice.LogRecord, uint64, error)
	// truncate sets the truncate lsn of this shard.
	truncate(ctx context.Context, lsn uint64) error
	// getTruncateLsn returns the updated lsn of this shard.
	getTruncatedLsn(ctx context.Context) (uint64, error)
	// getLatestLsn returns the latest Lsn of this shard.
	getLatestLsn(ctx context.Context) (uint64, error)
	// setRequiredLsn updates the required Lsn of this shard.
	// The log entries after the required lsn are required by
	// others, means that the log entries before the required
	// lsn have been consumed.
	setRequiredLsn(ctx context.Context, lsn uint64) error
	claimRequiredLsn(ctx context.Context) error
	resetRequiredLsn(ctx context.Context) error
	// getRequiredLsn returns the required lsn of this shard.
	getRequiredLsn(ctx context.Context) (uint64, error)
	// writeWithRetry is same with write(), but retries to call
	// it when there is an error.
	writeWithRetry(ctx context.Context, data []byte, retryTimes int) (uint64, error)
	// getTruncatedLsnWithRetry is same with getTruncatedLsn(),
	// but retries to call it when there is an error.
	getTruncatedLsnWithRetry(ctx context.Context) (uint64, error)
	// setTruncatedLsnWithRetry is same with setTruncatedLsn(),
	// but retries to call it when there is an error.
	setRequiredLsnWithRetry(ctx context.Context, lsn uint64) error
	// getRequiredLsnWithRetry is same with getRequiredLsn(),
	// but retries to call it when there is an error.
	getRequiredLsnWithRetry(ctx context.Context) (uint64, error)
	// getLatestLsnWithRetry is same with getLatestLsn(),
	// but retries to call it when there is an error.
	getLatestLsnWithRetry(ctx context.Context) (uint64, error)
	// close closes the log client.
	close()
}

type logClient struct {
	common
	haKeeperClient   logservice.ClusterHAKeeperClient
	client           logservice.StandbyClient
	shardID          uint64
	requiredLsn      uint64
	requiredRevision uint64
	requiredOwner    uint64
}

func newLogClient(common common, shardID uint64) *logClient {
	return &logClient{
		common:  common,
		shardID: shardID,
	}
}

func (c *logClient) close() {
	if c.haKeeperClient != nil {
		if err := c.haKeeperClient.Close(); err != nil {
			c.log.Error("failed to close HAKeeper client", zap.Error(err))
		}
	}
	if c.client != nil {
		if err := c.client.Close(); err != nil {
			c.log.Error("failed to close LogService client", zap.Error(err))
		}
	}
}

func (c *logClient) prepare(ctx context.Context) error {
	if c.client == nil {
		if c.haKeeperClient == nil {
			c.haKeeperClient = logservice.NewLogHAKeeperClientWithRetry(
				ctx,
				c.sid,
				c.haKeeperConfig,
			)
		}
		c.client = logservice.NewStandbyClientWithRetry(
			ctx,
			c.sid,
			logservice.ClientConfig{
				Tag:              "datasync",
				ReadOnly:         false,
				LogShardID:       c.shardID,
				DiscoveryAddress: c.common.haKeeperConfig.DiscoveryAddress,
				ServiceAddresses: c.common.haKeeperConfig.ServiceAddresses,
				BackendOptions:   c.common.haKeeperConfig.BackendOptions,
			},
		)
	}
	if c.client == nil {
		return moerr.NewInternalError(ctx, "cannot get log client")
	}
	return nil
}

// getShardID implements the LogClient interface.
func (c *logClient) getShardID() uint64 {
	return c.shardID
}

func (c *logClient) getLeaderID(ctx context.Context) (uint64, error) {
	if err := c.prepare(ctx); err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeoutCause(ctx, contextTimeout, moerr.CauseLogClientGetLeaderID)
	defer cancel()
	leaderID, err := c.client.GetLeaderID(ctx)
	if err != nil {
		return 0, moerr.AttachCause(ctx, err)
	}
	return leaderID, nil
}

func (c *logClient) write(ctx context.Context, data []byte) (uint64, error) {
	if err := c.prepare(ctx); err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeoutCause(ctx, contextTimeout, moerr.CauseLogClientWrite)
	defer cancel()
	lsn, err := c.client.Append(ctx, pb.LogRecord{Data: data})
	if err != nil {
		return 0, moerr.AttachCause(ctx, err)
	}
	return lsn, nil
}

func (c *logClient) readEntries(ctx context.Context, lsn uint64) ([]logservice.LogRecord, uint64, error) {
	if err := c.prepare(ctx); err != nil {
		return nil, 0, err
	}
	ctx, cancel := context.WithTimeoutCause(ctx, contextTimeout, moerr.CauseLogClientReadEntries)
	defer cancel()
	records, lsn, err := c.client.Read(ctx, lsn, recordMaxSize)
	if err != nil {
		return nil, 0, moerr.AttachCause(ctx, err)
	}
	return records, lsn, nil
}

func (c *logClient) truncate(ctx context.Context, lsn uint64) error {
	if err := c.prepare(ctx); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeoutCause(ctx, contextTimeout, moerr.CauseLogClientTruncate)
	defer cancel()
	err := c.client.Truncate(ctx, lsn)
	if err != nil {
		return moerr.AttachCause(ctx, err)
	}
	return nil
}

func (c *logClient) getTruncatedLsn(ctx context.Context) (uint64, error) {
	if err := c.prepare(ctx); err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeoutCause(ctx, contextTimeout, moerr.CauseLogClientGetTruncatedLsn)
	defer cancel()
	lsn, err := c.client.GetTruncatedLsn(ctx)
	if err != nil {
		return 0, moerr.AttachCause(ctx, err)
	}
	return lsn, nil
}

func (c *logClient) getLatestLsn(ctx context.Context) (uint64, error) {
	if err := c.prepare(ctx); err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeoutCause(ctx, contextTimeout, moerr.CauseLogClientGetLatestLsn)
	defer cancel()
	lsn, err := c.client.GetLatestLsn(ctx)
	if err != nil {
		return 0, moerr.AttachCause(ctx, err)
	}
	return lsn, nil
}

func (c *logClient) setRequiredLsn(ctx context.Context, lsn uint64) error {
	if err := c.prepare(ctx); err != nil {
		return err
	}
	if c.requiredOwner == 0 {
		if err := c.claimRequiredLsn(ctx); err != nil {
			return err
		}
	}
	attemptCtx, cancel := context.WithTimeoutCause(ctx, contextTimeout, moerr.CauseLogClientSetRequiredLsn)
	err := c.client.SetRequiredLsnIfCurrent(attemptCtx, lsn, c.requiredLsn,
		c.requiredRevision, c.requiredOwner)
	cancel()
	if err != nil {
		// A response can be lost after the proposal commits. Only our owner
		// and exactly the next revision prove this write was accepted.
		readCtx, readCancel := context.WithTimeoutCause(ctx, contextTimeout, moerr.CauseLogClientGetRequiredLsn)
		current, revision, owner, readErr := c.client.GetRequiredLsnState(readCtx)
		readCancel()
		if readErr != nil {
			return err
		}
		if current != lsn || owner != c.requiredOwner ||
			revision != c.requiredRevision+1 {
			return errRequiredLsnConflict
		}
	}
	c.requiredLsn = lsn
	c.requiredRevision++
	return nil
}

func (c *logClient) claimRequiredLsn(ctx context.Context) error {
	if err := c.prepare(ctx); err != nil {
		return err
	}
	leaderCtx, cancel := context.WithTimeoutCause(ctx, contextTimeout, moerr.CauseLogClientGetLeaderID)
	leaderID, leaderTerm, err := c.client.GetLeaderState(leaderCtx)
	if err != nil {
		err = moerr.AttachCause(leaderCtx, err)
	}
	cancel()
	if err != nil {
		return err
	}
	if leaderID == 0 || leaderTerm == 0 {
		return errRequiredLsnConflict
	}
	if c.common.shardReplicaID != nil {
		localID, ok := c.common.shardReplicaID.Load(c.shardID)
		if !ok || localID.(uint64) != leaderID {
			return errRequiredLsnConflict
		}
	}
	lsn, revision, _, err := c.client.GetRequiredLsnState(ctx)
	if err != nil {
		return err
	}
	var ownerBytes [8]byte
	if _, err := rand.Read(ownerBytes[:]); err != nil {
		return err
	}
	owner := binary.LittleEndian.Uint64(ownerBytes[:])
	if owner == 0 {
		owner = 1
	}
	if err := c.client.ClaimRequiredLsn(ctx, lsn, revision, owner, leaderTerm, leaderID); err != nil {
		current, currentRevision, currentOwner, readErr := c.client.GetRequiredLsnState(ctx)
		if readErr != nil {
			return err
		}
		if current != lsn || currentRevision != revision+1 ||
			currentOwner != owner {
			return errRequiredLsnConflict
		}
	}
	c.requiredLsn, c.requiredRevision, c.requiredOwner = lsn, revision+1, owner
	return nil
}

func (c *logClient) resetRequiredLsn(ctx context.Context) error {
	if err := c.setRequiredLsn(ctx, 0); err != nil {
		return err
	}
	lsn, revision, owner, err := c.client.GetRequiredLsnState(ctx)
	if err != nil {
		return err
	}
	if lsn != 0 || revision != c.requiredRevision || owner != c.requiredOwner {
		return errRequiredLsnConflict
	}
	return nil
}

func (c *logClient) getRequiredLsn(ctx context.Context) (uint64, error) {
	if err := c.prepare(ctx); err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeoutCause(ctx, contextTimeout, moerr.CauseLogClientGetRequiredLsn)
	defer cancel()
	lsn, err := c.client.GetRequiredLsn(ctx)
	if err != nil {
		return 0, moerr.AttachCause(ctx, err)
	}
	return lsn, nil
}

func (c *logClient) writeWithRetry(ctx context.Context, data []byte, retryTimes int) (uint64, error) {
	lsn, err := fileservice.DoWithRetryContext(ctx, "write-data", func() (uint64, error) {
		return c.write(ctx, data)
	}, retryTimes, func(_ error) bool {
		return true
	})
	if err != nil {
		return 0, err
	}
	return lsn, nil
}

func (c *logClient) getTruncatedLsnWithRetry(ctx context.Context) (uint64, error) {
	lsn, err := fileservice.DoWithRetryContext(ctx, "get-truncated-lsn", func() (uint64, error) {
		return c.getTruncatedLsn(ctx)
	}, 100, func(_ error) bool {
		return true
	})
	if err != nil {
		return 0, err
	}
	return lsn, nil
}

func (c *logClient) setRequiredLsnWithRetry(ctx context.Context, lsn uint64) error {
	_, err := fileservice.DoWithRetryContext(ctx, "write-data", func() (uint64, error) {
		return 0, c.setRequiredLsn(ctx, lsn)
	}, 10, func(err error) bool {
		return !errors.Is(err, errRequiredLsnConflict)
	})
	if err != nil {
		return err
	}
	return nil
}

func (c *logClient) getRequiredLsnWithRetry(ctx context.Context) (uint64, error) {
	lsn, err := fileservice.DoWithRetryContext(ctx, "get-required-lsn", func() (uint64, error) {
		return c.getRequiredLsn(ctx)
	}, 100, func(_ error) bool {
		return true
	})
	if err != nil {
		return 0, err
	}
	return lsn, nil
}

func (c *logClient) getLatestLsnWithRetry(ctx context.Context) (uint64, error) {
	lsn, err := fileservice.DoWithRetryContext(ctx, "get-latest-lsn", func() (uint64, error) {
		return c.getLatestLsn(ctx)
	}, 100, func(_ error) bool {
		return true
	})
	if err != nil {
		return 0, err
	}
	return lsn, nil
}
