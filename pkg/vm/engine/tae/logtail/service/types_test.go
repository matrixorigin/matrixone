// Copyright 2021 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
)

func TestTableID(t *testing.T) {
	require.Equal(t, TableID("0-0"), MarshalTableID(&api.TableID{}))
	require.Equal(t, TableID("18446744073709551615-18446744073709551614"),
		MarshalTableID(&api.TableID{DbId: ^uint64(0), TbId: ^uint64(0) - 1}))

	type testCase struct {
		ta       api.TableID
		tb       api.TableID
		evaluate func(t require.TestingT, expected interface{}, actual interface{}, msgAndArgs ...interface{})
	}

	cases := []testCase{
		{
			ta:       mockTable(1, 1, 1),
			tb:       mockTable(1, 1, 1),
			evaluate: require.Equal,
		},
		{
			ta:       mockTable(1, 1, 1),
			tb:       mockTable(2, 1, 1),
			evaluate: require.NotEqual,
		},
		{
			ta:       mockTable(1, 1, 1),
			tb:       mockTable(1, 2, 1),
			evaluate: require.NotEqual,
		},
	}

	for _, c := range cases {
		taID := MarshalTableID(&c.ta)
		tbID := MarshalTableID(&c.tb)
		c.evaluate(t, taID, tbID)
	}
}

func TestSubscriptionLogField(t *testing.T) {
	table := &api.TableID{
		DbId: 1, TbId: ^uint64(0), PartitionId: 3, AccId: 4,
		DbName: "db\n", TbName: "t\"表\\\x00", PrimarySeqnum: 5,
	}
	// A newer peer can send fields the receiver does not recognize.
	require.NoError(t, table.Unmarshal([]byte{0xa0, 0x06, 0x01}))
	ts := &timestamp.Timestamp{PhysicalTime: -12, LogicalTime: 3, NodeID: 4}
	require.Equal(t, zap.String("table", table.String()), subscriptionLogField("table", table))
	require.Equal(t, zap.String("To", ts.String()), subscriptionLogField("To", ts))
	require.Equal(t, zap.String("table", ""), subscriptionLogField("table", &api.TableID{}))
}
