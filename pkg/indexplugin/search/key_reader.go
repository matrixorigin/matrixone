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

package search

import (
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

type keyReader struct {
	engine.Reader
	filter docfilter.MembershipFilter
	once   sync.Once
	err    error
}

// RetainReaderKeys gives each lazy reader its own membership filter reference.
// Construction borrows the caller's reference; Close frees the filter after the
// reader closes.
func RetainReaderKeys(readers []engine.Reader, filter docfilter.MembershipFilter) ([]engine.Reader, error) {
	if filter == nil {
		return readers, nil
	}
	for i, reader := range readers {
		var share docfilter.MembershipFilter
		if reader != nil {
			share = docfilter.TryShare(filter)
		}
		if share == nil {
			for _, opened := range readers {
				if opened != nil {
					_ = opened.Close()
				}
			}
			return nil, moerr.NewInvalidStateNoCtx("runtime membership filter was released before reader construction")
		}
		readers[i] = &keyReader{Reader: reader, filter: share}
	}
	return readers, nil
}

func (r *keyReader) TakeExplainDiagnostics() []*plan.Query {
	if source, ok := r.Reader.(engine.ExplainDiagnosticReader); ok {
		return source.TakeExplainDiagnostics()
	}
	return nil
}

func (r *keyReader) Close() error {
	r.once.Do(func() { defer r.filter.Free(); r.err = r.Reader.Close() })
	return r.err
}
