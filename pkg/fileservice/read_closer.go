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

package fileservice

import (
	"io"
	"sync"
)

// NewReadCloserWithCleanup closes the reader and then runs cleanup exactly
// once, preserving the reader's close error for all callers.
func NewReadCloserWithCleanup(reader io.ReadCloser, cleanup func()) io.ReadCloser {
	return &readCloserWithCleanup{ReadCloser: reader, cleanup: cleanup}
}

type readCloserWithCleanup struct {
	io.ReadCloser
	cleanup func()
	once    sync.Once
	err     error
}

func (r *readCloserWithCleanup) Close() error {
	r.once.Do(func() {
		r.err = r.ReadCloser.Close()
		r.cleanup()
	})
	return r.err
}
