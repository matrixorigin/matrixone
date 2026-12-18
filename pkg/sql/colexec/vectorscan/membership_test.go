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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	searchplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/search"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/stretchr/testify/require"
)

func membershipSpec(tag int32, required bool) *plan.RuntimeFilterSpec {
	return &plan.RuntimeFilterSpec{Tag: tag, UseMembershipFilter: true, MustApply: required,
		Expr: plan2.GetColExpr(plan.Type{Id: int32(types.T_int64)}, 1, 0)}
}

func exactMembership(t *testing.T, keys []int64) (docfilter.MembershipFilter, uint64) {
	proc := testutil.NewProcess(t)
	v := testutil.MakeInt64Vector(keys, nil, proc.Mp())
	defer v.Free(proc.Mp())
	data, err := v.MarshalBinary()
	require.NoError(t, err)
	return testutil.RuntimeMembership(t, data)
}

func sendMembership(board *message.MessageBoard, tag int32, filter docfilter.MembershipFilter, count uint64) {
	msg := message.RuntimeFilterMessage{Tag: tag, Typ: message.RuntimeFilter_MEMBERSHIP,
		Filter: filter, KeyType: types.T_int64, Card: int32(count)}
	msg.SetMemoryRelease(filter.Free)
	message.SendMessage(msg, board)
}

func TestReceiveMembershipSharesTheFilter(t *testing.T) {
	board := message.NewMessageBoard()
	filter, count := exactMembership(t, []int64{2, 4, 6})
	sendMembership(board, 7, filter, count)

	got, err := ReceiveMembership(context.Background(), board, membershipSpec(7, true))
	require.NoError(t, err)
	require.Equal(t, uint64(3), got.Count)
	require.True(t, got.Required)
	require.False(t, got.Dropped)

	board.Reset()
	require.True(t, got.Filter.Valid(), "the receipt holds its own reference")
	require.True(t, got.Filter.Test(types.EncodeFixed(int64(4))))
	require.False(t, got.Filter.Test(types.EncodeFixed(int64(5))))

	var req searchplugin.Request
	got.Apply(&req)
	require.Equal(t, got.Filter, req.MembershipFilter)
	require.Equal(t, uint64(3), req.MembershipCount)
	require.True(t, req.HasMembershipFilter)
	require.True(t, req.MembershipFilterRequired)
	require.False(t, req.MembershipFilterPassed)

	kept := got.Filter
	got.Release()
	require.False(t, kept.Valid())
	require.Nil(t, got.Filter)
}

func TestReceiveMembershipDrop(t *testing.T) {
	board := message.NewMessageBoard()
	defer board.Reset()
	message.SendMessage(message.RuntimeFilterMessage{Tag: 8, Typ: message.RuntimeFilter_DROP}, board)

	got, err := ReceiveMembership(context.Background(), board, membershipSpec(8, true))
	require.NoError(t, err)
	require.True(t, got.Dropped)
	require.Nil(t, got.Filter)
}

func TestReceiveMembershipPass(t *testing.T) {
	board := message.NewMessageBoard()
	defer board.Reset()
	message.SendMessage(message.RuntimeFilterMessage{Tag: 9, Typ: message.RuntimeFilter_PASS}, board)

	_, err := ReceiveMembership(context.Background(), board, membershipSpec(9, true))
	require.ErrorContains(t, err, "did not provide an exact payload")

	got, err := ReceiveMembership(context.Background(), board, membershipSpec(9, false))
	require.NoError(t, err)
	require.Nil(t, got.Filter)
	var req searchplugin.Request
	got.Apply(&req)
	require.False(t, req.HasMembershipFilter)
	require.True(t, req.MembershipFilterPassed)
}

func TestReceiveMembershipBuildError(t *testing.T) {
	board := message.NewMessageBoard()
	defer board.Reset()
	message.SendMessage(message.RuntimeFilterMessage{Tag: 10, Typ: message.RuntimeFilter_PASS,
		BuildError: message.NewJoinMapBuildError(moerr.NewInternalErrorNoCtx("build failed"))}, board)

	_, err := ReceiveMembership(context.Background(), board, membershipSpec(10, false))
	require.ErrorContains(t, err, "build failed")
}

func TestReceiveMembershipCanceled(t *testing.T) {
	board := message.NewMessageBoard()
	defer board.Reset()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := ReceiveMembership(ctx, board, membershipSpec(11, true))
	require.ErrorIs(t, err, context.Canceled)

	got, err := ReceiveMembership(ctx, board, membershipSpec(11, false))
	require.NoError(t, err)
	require.Nil(t, got.Filter)
}

func TestReceiveMembershipRejectsInexactRequired(t *testing.T) {
	board := message.NewMessageBoard()
	defer board.Reset()
	filter, _ := exactMembership(t, []int64{1})
	msg := message.RuntimeFilterMessage{Tag: 12, Typ: message.RuntimeFilter_MEMBERSHIP,
		Filter: filter, KeyType: types.T_varchar, Card: 1}
	msg.SetMemoryRelease(filter.Free)
	message.SendMessage(msg, board)

	_, err := ReceiveMembership(context.Background(), board, membershipSpec(12, true))
	require.ErrorContains(t, err, "not an exact set")
}
