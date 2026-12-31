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

package clusterservice

import (
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/stretchr/testify/require"
)

func TestNewComputeGroup(t *testing.T) {
	g, err := NewComputeGroup("Acc1", "My-Group_1")
	require.NoError(t, err)
	require.Equal(t, ComputeGroup{Account: "Acc1", Name: "my-group_1"}, g)
	g, err = NewComputeGroup("", "")
	require.NoError(t, err)
	require.True(t, g.IsEmpty())
	for _, bad := range [][2]string{
		{"acc1", ""}, {"", "a b"}, {"", "a=b"}, {"", "a/b"}, {"", "组"}, {" acc1", "g"},
		{"", strings.Repeat("a", maxComputeGroupName+1)},
	} {
		_, err = NewComputeGroup(bad[0], bad[1])
		require.Error(t, err, "%q", bad)
	}
}

func TestFindComputeGroup(t *testing.T) {
	mc := NewMOCluster("", nil, 0, WithDisableRefresh(), WithServices([]metadata.CNService{
		{ServiceID: "none"},
		newCNService(logservice.CNStore{UUID: "shared", ComputeGroup: "g"}),
		newCNService(logservice.CNStore{UUID: "own", ComputeGroup: "g", ComputeGroupAccount: "acc1", WorkState: metadata.WorkState_Draining}),
		newCNService(logservice.CNStore{UUID: "private", ComputeGroup: "p", ComputeGroupAccount: "acc1"}),
	}, nil))
	defer mc.Close()
	g, ok := FindComputeGroup(mc, "acc1", "G")
	require.True(t, ok)
	require.Equal(t, ComputeGroup{Account: "acc1", Name: "g"}, g)
	g, ok = FindComputeGroup(mc, "acc2", "g")
	require.True(t, ok)
	require.Equal(t, ComputeGroup{Name: "g"}, g)
	_, ok = FindComputeGroup(mc, "acc2", "p")
	require.False(t, ok)
	_, ok = FindComputeGroup(mc, "acc1", "missing")
	require.False(t, ok)
}
