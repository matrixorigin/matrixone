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

package message

import (
	"bytes"
	"strconv"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

const (
	RuntimeFilter_IN          = 0
	RuntimeFilter_BITMAP      = 1
	RuntimeFilter_MIN_MAX     = 2
	RuntimeFilter_BINARY_FUSE = 3
	RuntimeFilter_MEMBERSHIP  = 4
	RuntimeFilter_PASS        = 100
	RuntimeFilter_DROP        = 101
)

var _ Message = new(RuntimeFilterMessage)

type RuntimeFilterMessage struct {
	Tag  int32
	Typ  int32
	Card int32
	Data []byte
	// Filter is the membership of the build keys, MEMBERSHIP only; Card is its
	// number of distinct keys and KeyType the key type. Data is the IN wire format.
	Filter  docfilter.MembershipFilter
	KeyType types.T
	// BuildError distinguishes a failed membership producer from a normal PASS.
	BuildError    *JoinMapBuildError
	memoryOnce    *sync.Once
	memoryRelease func()
}

func (rt *RuntimeFilterMessage) SetMemoryRelease(release func()) {
	if release == nil {
		return
	}
	rt.memoryOnce = &sync.Once{}
	rt.memoryRelease = release
}

func (rt RuntimeFilterMessage) Serialize() []byte {
	panic("runtime filter message only broadcasts on current CN, don't need to serialize")
}

func (rt RuntimeFilterMessage) Deserialize([]byte) Message {
	panic("runtime filter message only broadcasts on current CN, don't need to deserialize")
}

func (rt RuntimeFilterMessage) NeedBlock() bool {
	return true
}

func (rt RuntimeFilterMessage) GetMsgTag() int32 {
	return rt.Tag
}

func (rt RuntimeFilterMessage) Destroy() {
	if rt.memoryOnce != nil {
		rt.memoryOnce.Do(rt.memoryRelease)
	}
}

func (rt RuntimeFilterMessage) GetReceiverAddr() MessageAddress {
	return AddrBroadCastOnCurrentCN()
}

func (rt RuntimeFilterMessage) DebugString() string {
	buf := bytes.NewBuffer(make([]byte, 0, 400))
	buf.WriteString("runtime filter message, tag:" + strconv.Itoa(int(rt.Tag)) + "\n")
	buf.WriteString("type " + strconv.Itoa(int(rt.Typ)) + "\n")
	buf.WriteString("card " + strconv.Itoa(int(rt.Card)) + "\n")
	buf.WriteString("data len " + strconv.Itoa(len(rt.Data)) + "\n")
	return buf.String()
}

func SendRuntimeFilter(rt RuntimeFilterMessage, m *plan.RuntimeFilterSpec, mb *MessageBoard) {
	if m != nil {
		SendMessage(rt, mb)
	}
}

func FinalizeRuntimeFilter(m *plan.RuntimeFilterSpec, sendSucceed bool, mb *MessageBoard) {
	if m != nil {
		if !sendSucceed {
			var runtimeFilter RuntimeFilterMessage
			runtimeFilter.Tag = m.Tag
			runtimeFilter.Typ = RuntimeFilter_DROP
			SendMessage(runtimeFilter, mb)
		}
	}
}

// FinalizeRuntimeFilterOnBuildError completes a runtime-filter dependency in
// the permissive direction.  A failed build has no trustworthy unique keys;
// publishing DROP would incorrectly discard every probe row before the typed
// JoinMap BuildError reaches the consumer.
func FinalizeRuntimeFilterOnBuildError(m *plan.RuntimeFilterSpec, mb *MessageBoard) {
	if m == nil {
		return
	}
	SendMessage(RuntimeFilterMessage{Tag: m.Tag, Typ: RuntimeFilter_PASS}, mb)
}
