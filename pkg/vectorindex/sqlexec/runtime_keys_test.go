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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/stretchr/testify/require"
)

// mockMessage is a mock Message type to test continue branch
type mockMessage struct {
	tag int32
}

func (m mockMessage) Serialize() []byte {
	return nil
}

func (m mockMessage) Deserialize([]byte) message.Message {
	return nil
}

func (m mockMessage) NeedBlock() bool {
	return false
}

func (m mockMessage) GetMsgTag() int32 {
	return m.tag
}

func (m mockMessage) GetReceiverAddr() message.MessageAddress {
	return message.AddrBroadCastOnCurrentCN()
}

func (m mockMessage) DebugString() string {
	return "mock message"
}

func (m mockMessage) Destroy() {
}

func makeWaitRuntimeKeys(t *testing.T, values []byte) *keycodec.KeyPayload {
	t.Helper()
	mp := mpool.MustNewZero()
	v := vector.NewVec(types.T_uint8.ToType())
	defer v.Free(mp)
	for _, value := range values {
		require.NoError(t, vector.AppendFixed(v, value, false, mp))
	}
	data, err := v.MarshalBinary()
	require.NoError(t, err)
	return testutil.RuntimeKeyPayload(t, data)
}

func TestWaitUniqueJoinKeysForTableFunction(t *testing.T) {
	t.Run("return nil when RuntimeFilterSpecs is empty", func(t *testing.T) {
		proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
		sqlproc := NewSqlProcess(proc)
		sqlproc.RuntimeFilterSpecs = []*plan.RuntimeFilterSpec{}
		result, err := WaitUniqueJoinKeys(sqlproc)
		require.NoError(t, err)
		require.Nil(t, result)
	})

	t.Run("return nil when Proc is nil", func(t *testing.T) {
		sqlproc := &SqlProcess{}
		result, err := WaitUniqueJoinKeys(sqlproc)
		require.NoError(t, err)
		require.Nil(t, result)
	})

	t.Run("return nil when UseMembershipFilter is false", func(t *testing.T) {
		proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
		sqlproc := NewSqlProcess(proc)
		sqlproc.RuntimeFilterSpecs = []*plan.RuntimeFilterSpec{
			{
				Tag:                 1,
				UseMembershipFilter: false,
			},
		}
		result, err := WaitUniqueJoinKeys(sqlproc)
		require.NoError(t, err)
		require.Nil(t, result)
	})

	t.Run("return data when BLOOMFILTER message found", func(t *testing.T) {
		proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
		mb := message.NewMessageBoard()
		proc.SetMessageBoard(mb)
		sqlproc := NewSqlProcess(proc)

		tag := int32(100)
		expectedData := makeWaitRuntimeKeys(t, []byte{1, 2, 3, 4, 5})

		rtMsg := message.RuntimeFilterMessage{
			Tag:  tag,
			Typ:  message.RuntimeFilter_UNIQUEJOINKEYS,
			Keys: expectedData,
		}
		message.SendMessage(rtMsg, mb)

		sqlproc.RuntimeFilterSpecs = []*plan.RuntimeFilterSpec{
			{
				Tag:                 tag,
				UseMembershipFilter: true,
			},
		}

		done := make(chan bool)
		var result *keycodec.KeyPayload
		var err error
		go func() {
			result, err = WaitUniqueJoinKeys(sqlproc)
			done <- true
		}()

		<-done

		require.NoError(t, err)
		require.Same(t, expectedData, result)
		result.Release()
	})

	t.Run("return nil when no matching message found", func(t *testing.T) {
		testProc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
		mb := message.NewMessageBoard()
		testProc.SetMessageBoard(mb)
		sqlproc := NewSqlProcess(testProc)

		tag := int32(200)

		// Send a message with different tag
		rtMsg := message.RuntimeFilterMessage{
			Tag:  tag + 1, // different tag
			Typ:  message.RuntimeFilter_UNIQUEJOINKEYS,
			Data: []byte{1, 2, 3},
		}
		message.SendMessage(rtMsg, mb)

		sqlproc.RuntimeFilterSpecs = []*plan.RuntimeFilterSpec{
			{
				Tag:                 tag,
				UseMembershipFilter: true,
			},
		}

		ctx, cancel := context.WithCancel(context.Background())
		testProc.Ctx = ctx

		go func() {
			time.Sleep(100 * time.Millisecond)
			cancel()
		}()

		done := make(chan bool)
		var result *keycodec.KeyPayload
		var err error
		go func() {
			result, err = WaitUniqueJoinKeys(sqlproc)
			done <- true
		}()

		<-done
		cancel()

		require.NoError(t, err)
		require.Nil(t, result)
	})

	t.Run("continue when message is not RuntimeFilterMessage", func(t *testing.T) {
		proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
		mb := message.NewMessageBoard()
		proc.SetMessageBoard(mb)
		sqlproc := NewSqlProcess(proc)

		tag := int32(300)
		expectedData := makeWaitRuntimeKeys(t, []byte{6, 7, 8, 9, 10})

		// Send a mock message (not RuntimeFilterMessage)
		mockMsg := mockMessage{tag: tag}
		message.SendMessage(mockMsg, mb)

		// Also send a valid BLOOMFILTER message
		rtMsg := message.RuntimeFilterMessage{
			Tag:  tag,
			Typ:  message.RuntimeFilter_UNIQUEJOINKEYS,
			Keys: expectedData,
		}
		message.SendMessage(rtMsg, mb)

		sqlproc.RuntimeFilterSpecs = []*plan.RuntimeFilterSpec{
			{
				Tag:                 tag,
				UseMembershipFilter: true,
			},
		}

		done := make(chan bool)
		var result *keycodec.KeyPayload
		var err error
		go func() {
			result, err = WaitUniqueJoinKeys(sqlproc)
			done <- true
		}()

		<-done

		// Should skip the mock message and return the BLOOMFILTER data
		require.NoError(t, err)
		require.Same(t, expectedData, result)
		result.Release()
	})

	t.Run("skip non-BLOOMFILTER runtime filter types", func(t *testing.T) {
		proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
		mb := message.NewMessageBoard()
		proc.SetMessageBoard(mb)
		sqlproc := NewSqlProcess(proc)

		tag := int32(700)
		expectedData := makeWaitRuntimeKeys(t, []byte{11, 12, 13})

		// Send a PASS type message first (should be skipped)
		passMsg := message.RuntimeFilterMessage{
			Tag: tag,
			Typ: message.RuntimeFilter_PASS,
		}
		message.SendMessage(passMsg, mb)

		// Then send a valid BLOOMFILTER message
		rtMsg := message.RuntimeFilterMessage{
			Tag:  tag,
			Typ:  message.RuntimeFilter_UNIQUEJOINKEYS,
			Keys: expectedData,
		}
		message.SendMessage(rtMsg, mb)

		sqlproc.RuntimeFilterSpecs = []*plan.RuntimeFilterSpec{
			{
				Tag:                 tag,
				UseMembershipFilter: true,
			},
		}

		done := make(chan bool)
		var result *keycodec.KeyPayload
		var err error
		go func() {
			result, err = WaitUniqueJoinKeys(sqlproc)
			done <- true
		}()

		<-done

		// Should skip the PASS message and return the BLOOMFILTER data
		require.NoError(t, err)
		require.Same(t, expectedData, result)
		result.Release()
	})
}
