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
)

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
