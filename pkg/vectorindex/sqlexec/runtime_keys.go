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

package sqlexec

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
)

// WaitUniqueJoinKeys blocks until it receives a RuntimeFilter_UNIQUEJOINKEYS message
// that matches sqlproc.RuntimeFilterSpecs (if any). The caller owns a retained
// reference to the complete immutable key set and must Release it after use.
func WaitUniqueJoinKeys(sqlproc *SqlProcess) (*keycodec.KeyPayload, error) {
	if sqlproc.Proc == nil {
		return nil, nil
	}

	if len(sqlproc.RuntimeFilterSpecs) == 0 {
		return nil, nil
	}
	spec := sqlproc.RuntimeFilterSpecs[0]
	if spec == nil || !spec.UseMembershipFilter {
		return nil, nil
	}

	msgReceiver := message.NewMessageReceiver(
		[]int32{spec.Tag},
		message.AddrBroadCastOnCurrentCN(),
		sqlproc.Proc.GetMessageBoard(),
	)
	msgs, ctxDone, err := msgReceiver.ReceiveMessage(true, sqlproc.GetContext())
	if err != nil {
		return nil, err
	}
	if ctxDone {
		if spec.MustApply {
			if cause := context.Cause(sqlproc.GetContext()); cause != nil {
				return nil, cause
			}
			return nil, moerr.NewInternalErrorf(sqlproc.GetContext(), "required runtime filter %d wait was canceled", spec.Tag)
		}
		return nil, nil
	}

	for i := range msgs {
		m, ok := msgs[i].(message.RuntimeFilterMessage)
		if !ok {
			continue
		}
		if m.Typ != message.RuntimeFilter_UNIQUEJOINKEYS {
			if m.Typ == message.RuntimeFilter_DROP {
				return nil, nil
			}
			if spec.MustApply && m.Typ == message.RuntimeFilter_PASS {
				return nil, moerr.NewInternalErrorf(sqlproc.GetContext(), "required runtime filter %d is unavailable: producer returned PASS", spec.Tag)
			}
			continue
		}
		if m.Keys == nil || (spec.MustApply && m.Keys.Rows() == 0) || !m.Keys.Retain() {
			return nil, moerr.NewInvalidStateNoCtx("runtime filter has missing or released keys")
		}
		return m.Keys, nil
	}

	if spec.MustApply {
		return nil, moerr.NewInternalErrorf(sqlproc.GetContext(), "required runtime filter %d did not provide an exact payload", spec.Tag)
	}
	return nil, nil
}
