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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
)

const (
	// ComputeGroupKey names the group in the user name or in the connection
	// attributes of a client.
	ComputeGroupKey = "compute_group"

	maxComputeGroupName = 64
)

// ComputeGroup identifies the CNs that run the queries of a connection. It
// comes from the config files of the CNs. Groups of different accounts can have
// the same name. A group without an account is shared by all accounts. The zero
// value stands for a CN without a group.
type ComputeGroup struct {
	Account string
	Name    string
}

// NewComputeGroup checks the configured values.
func NewComputeGroup(account, name string) (ComputeGroup, error) {
	if name == "" {
		if account != "" {
			return ComputeGroup{}, moerr.NewBadConfigNoCtx("compute-group-account requires compute-group")
		}
		return ComputeGroup{}, nil
	}
	if len(name) > maxComputeGroupName {
		return ComputeGroup{}, moerr.NewBadConfigNoCtxf("compute-group is longer than %d characters", maxComputeGroupName)
	}
	for _, c := range []byte(name) {
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' && c != '-' {
			return ComputeGroup{}, moerr.NewBadConfigNoCtxf(
				"compute-group %q can only have letters, digits, '_' and '-'", name)
		}
	}
	if strings.TrimSpace(account) != account {
		return ComputeGroup{}, moerr.NewBadConfigNoCtxf("compute-group-account %q has spaces around it", account)
	}
	return ComputeGroup{Account: account, Name: strings.ToLower(name)}, nil
}

// ComputeGroupOf returns the group of the CN.
func ComputeGroupOf(cn metadata.CNService) ComputeGroup {
	return ComputeGroup{Account: cn.ComputeGroupAccount, Name: cn.ComputeGroup}
}

// LocalComputeGroup returns the group in the config of the CN that runs in this
// process as service.
func LocalComputeGroup(service string) ComputeGroup {
	if rt := runtime.ServiceRuntime(service); rt != nil {
		if v, ok := rt.GetGlobalVariables(runtime.ComputeGroup); ok {
			if g, ok := v.(ComputeGroup); ok {
				return g
			}
		}
	}
	return ComputeGroup{}
}

// IsEmpty reports whether this is the value of a CN without a group.
func (g ComputeGroup) IsEmpty() bool {
	return g.Name == ""
}

// Serves reports whether connections of the account may use the group.
func (g ComputeGroup) Serves(account string) bool {
	return g.Account == "" || g.Account == account
}

func (g ComputeGroup) String() string {
	return g.Account + "/" + g.Name
}

// FindComputeGroup returns the group that name means for the account. A group of
// the account hides a shared group with the same name.
//
// A group exists from the registration of its first CN until its last CN
// expires. It counts CNs that do not serve yet or no longer serve, so that a
// client of a group whose CNs restart does not get another group instead.
func FindComputeGroup(cluster MOCluster, account, name string) (ComputeGroup, bool) {
	name = strings.ToLower(name)
	own, shared := ComputeGroup{Account: account, Name: name}, ComputeGroup{Name: name}
	foundOwn, foundShared := false, false
	visitRegisteredCNs(cluster, func(cn metadata.CNService) bool {
		switch ComputeGroupOf(cn) {
		case own:
			foundOwn = true
		case shared:
			foundShared = true
		}
		return !foundOwn
	})
	if foundOwn {
		return own, true
	}
	return shared, foundShared
}

// visitRegisteredCNs also visits the CNs that are not admitted for routing.
func visitRegisteredCNs(service MOCluster, apply func(metadata.CNService) bool) {
	c, ok := service.(*cluster)
	if !ok {
		service.GetCNServiceWithoutWorkingState(NewSelector(), apply)
		return
	}
	c.waitReady()
	for _, cn := range c.services.Load().cn {
		if !apply(cn) {
			return
		}
	}
}
