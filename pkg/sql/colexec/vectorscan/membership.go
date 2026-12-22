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

package vectorscan

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	searchplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/search"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
)

// ValidateRequiredMembership checks a message received for a required membership spec:
// an exact membership of the key type with at least one key. DROP and PASS are left to
// the caller.
func ValidateRequiredMembership(spec *plan.RuntimeFilterSpec, msg message.RuntimeFilterMessage) error {
	if msg.Typ == message.RuntimeFilter_DROP || msg.Typ == message.RuntimeFilter_PASS {
		return nil
	}
	if msg.Typ != message.RuntimeFilter_MEMBERSHIP || msg.Card <= 0 || spec.Expr == nil {
		return moerr.NewInvalidStateNoCtx("required vector membership is unavailable or malformed")
	}
	if msg.Filter == nil || !msg.Filter.Valid() || !msg.Filter.Exact() ||
		!types.MembershipKeyTypeCompatible(msg.KeyType, types.T(spec.Expr.Typ.Id)) {
		return moerr.NewInvalidStateNoCtx("required vector membership is not an exact set of the key type")
	}
	return nil
}

// Membership is the membership runtime filter an index search received for its spec.
type Membership struct {
	// Filter is a reference the Membership owns, nil when none was received.
	Filter docfilter.MembershipFilter
	// Count is the number of distinct keys of Filter.
	Count uint64
	// Required is the spec's MustApply.
	Required bool
	// Dropped means the producer proved the key set empty.
	Dropped bool
}

// Apply sets the membership fields of req. The request borrows Filter.
func (m *Membership) Apply(req *searchplugin.Request) {
	req.MembershipFilter = m.Filter
	req.MembershipCount = m.Count
	req.HasMembershipFilter = m.Filter != nil
	req.MembershipFilterRequired = m.Required
	req.MembershipFilterPassed = m.Filter == nil
}

// Release frees the owned filter reference.
func (m *Membership) Release() {
	if m.Filter != nil {
		m.Filter.Free()
	}
	*m = Membership{}
}

// ReceiveMembership waits on board for the membership runtime filter of spec, built on
// this CN. A required spec fails unless it receives an exact membership or DROP; an
// optional one returns no filter when the producer passes or ctx ends.
func ReceiveMembership(ctx context.Context, board *message.MessageBoard, spec *plan.RuntimeFilterSpec) (Membership, error) {
	result := Membership{Required: spec.MustApply}
	receiver := message.NewMessageReceiver([]int32{spec.Tag}, message.AddrBroadCastOnCurrentCN(), board)
	msgs, ctxDone, err := receiver.ReceiveMessage(true, ctx)
	if err != nil {
		return Membership{}, err
	}
	if ctxDone {
		if !spec.MustApply {
			return result, nil
		}
		if cause := context.Cause(ctx); cause != nil {
			return Membership{}, cause
		}
		return Membership{}, moerr.NewInternalErrorf(ctx, "required runtime filter %d wait was canceled", spec.Tag)
	}
	for i := range msgs {
		msg, ok := msgs[i].(message.RuntimeFilterMessage)
		if !ok {
			result.Release()
			return Membership{}, moerr.NewInvalidStateNoCtx("expect runtime filter message, receive unknown message")
		}
		if msg.BuildError != nil {
			result.Release()
			return Membership{}, msg.BuildError.AsError()
		}
		if spec.MustApply {
			if err := ValidateRequiredMembership(spec, msg); err != nil {
				result.Release()
				return Membership{}, err
			}
		}
		switch msg.Typ {
		case message.RuntimeFilter_DROP:
			result.Release()
			return Membership{Required: spec.MustApply, Dropped: true}, nil
		case message.RuntimeFilter_MEMBERSHIP:
			if msg.Filter == nil || result.Filter != nil {
				continue
			}
			filter := docfilter.TryShare(msg.Filter)
			if filter == nil {
				return Membership{}, moerr.NewInvalidStateNoCtx("runtime membership filter was released before receipt")
			}
			result.Filter = filter
			result.Count = uint64(msg.Card)
		}
	}
	if spec.MustApply && result.Filter == nil {
		return Membership{}, moerr.NewInternalErrorf(ctx,
			"required runtime filter %d did not provide an exact payload", spec.Tag)
	}
	return result, nil
}
