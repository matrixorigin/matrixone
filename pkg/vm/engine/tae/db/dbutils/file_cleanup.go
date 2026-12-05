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

package dbutils

import (
	"context"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
)

// DeleteFiles cleans uncommitted output without using scheduler or WAL workers.
// The caller retains ownership until this function returns.
func DeleteFiles(fs fileservice.FileService, names ...string) {
	if len(names) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	for _, name := range names {
		if name == "" {
			continue
		}
		if err := DeleteFileWithRetry(ctx, fs, name); err != nil {
			logutil.Warnf("delete uncommitted output %s: %v", name, err)
		}
	}
}

const (
	outputCleanupMaxAttempts = 3
	outputCleanupRetryDelay  = 100 * time.Millisecond
)

// DeleteFileWithRetry keeps the output name in its cleanup owner until deletion
// succeeds or the bounded error-path retry budget is exhausted.
func DeleteFileWithRetry(ctx context.Context, fs fileservice.FileService, name string) error {
	var lastErr error
	for attempt := 0; attempt < outputCleanupMaxAttempts; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return lastErr
			case <-time.After(outputCleanupRetryDelay):
			}
		}
		lastErr = fs.Delete(ctx, name)
		if lastErr == nil || moerr.IsMoErrCode(lastErr, moerr.ErrFileNotFound) {
			return nil
		}
	}
	return lastErr
}
