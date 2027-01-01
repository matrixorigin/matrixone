// Copyright 2021 - 2023 Matrix Origin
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

package proxy

import (
	"context"
	"net"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/route"
)

// LabelHash defines hash value, which is hashed from labelInfo.
type LabelHash string

// labelInfo contains tenant and labels.
// NB: It is the request from client, but not the information of server.
//
// All fields in labelInfo should start with capital letter
// to get correct hash result.
type labelInfo struct {
	Tenant Tenant
	Labels map[string]string
	// ComputeGroup is the group of CNs that the client names. It is not a label.
	// It is part of the hash, so connections to different groups never share
	// cached connections or rebalancing.
	ComputeGroup string `json:",omitempty"`
	// Group is the group that ComputeGroup meant at the login. The connection keeps
	// it, even if the account gets its own group with the name of a shared one.
	Group *clusterservice.ComputeGroup `json:",omitempty"`
}

// clientInfo contains the information of client, e.g. Tenant of the client
type clientInfo struct {
	// labelInfo contains tenant and labels of the client
	labelInfo
	// username of the client, unique under each tenant
	username string
	// role is the role supplied in the login identity. An empty role means that
	// the server resolves the user's implicit default role.
	role string
	// userInput is the complete handshake principal passed to CN authentication.
	// It is kept separate from the cache identity because catalog resolution may
	// change the effective role between cache generations.
	userInput string
	// database is the database requested by the current login. It is not part of
	// cache identity because ResetSession clears it before reuse.
	database string
	// originIP that client used to communicate with server
	originIP net.IP
	// originPort is the origin port of client.
	originPort uint16
	// hash is the hash value of this client information.
	hash LabelHash
}

func (c clientInfo) authUserInput() string {
	if c.userInput != "" {
		return c.userInput
	}
	user := c.username
	if c.Tenant != "" {
		user = string(c.Tenant) + ":" + user
	}
	if c.role != "" {
		user += ":" + c.role
	}
	return user
}

// clientAddress returns the address format expected by CN host admission.
// Keep the port from the original handshake; an IP-only value would make
// net.SplitHostPort fail when valid-node checking is enabled.
func (c clientInfo) clientAddress() string {
	if c.originIP == nil {
		return ""
	}
	return net.JoinHostPort(c.originIP.String(), strconv.Itoa(int(c.originPort)))
}

// reservedLabels are the labels not allowed in user labels.
// Ref: https://dev.mysql.com/doc/refman/8.0/en/performance-schema-connection-attribute-tables.html
var reservedLabels = map[string]struct{}{
	"os_user":      {},
	"os_sudouser":  {},
	"program_name": {},
}

// newLabelInfo creates labelInfo.
func newLabelInfo(tenant Tenant, labels map[string]string) labelInfo {
	// Filter out reserved connection attributes.
	for k := range labels {
		if _, ok := reservedLabels[k]; ok || strings.HasPrefix(k, "_") {
			delete(labels, k)
		}
	}
	group := strings.ToLower(labels[clusterservice.ComputeGroupKey])
	delete(labels, clusterservice.ComputeGroupKey)
	return labelInfo{
		Tenant:       tenant,
		Labels:       labels,
		ComputeGroup: group,
	}
}

// allLabels returns all labels including tenant.
func (l *labelInfo) allLabels() map[string]string {
	all := l.commonLabels()
	if l.Tenant != "" {
		all[tenantLabelKey] = string(l.Tenant)
	}
	return all
}

// commonLabels returns all labels except tenant.
func (l *labelInfo) commonLabels() map[string]string {
	common := make(map[string]string)
	for k, v := range l.Labels {
		if k != "" && v != "" {
			common[k] = v
		}
	}
	return common
}

// tenantLabel returns just tenant label.
func (l *labelInfo) tenantLabel() map[string]string {
	t := make(map[string]string)
	if l.Tenant != "" {
		t[tenantLabelKey] = string(l.Tenant)
	}
	return t
}

// isSuperTenant returns true if the tenant is sys or empty.
func (l *labelInfo) isSuperTenant() bool {
	if l.Tenant == "" || strings.ToLower(string(l.Tenant)) == frontend.GetDefaultTenant() {
		return true
	}
	return false
}

// genSelector generates the label selector according to labels in labelInfo.
func (l *labelInfo) genSelector(op clusterservice.Op) clusterservice.Selector {
	return clusterservice.NewSelector().SelectByLabel(
		l.allLabels(), op,
	)
}

// tenantName returns the account whose compute groups the client can use.
func (l *labelInfo) tenantName() string {
	if l.Tenant == "" {
		return frontend.GetDefaultTenant()
	}
	return string(l.Tenant)
}

// findComputeGroup returns the group that the client names. Without a name, it
// is the empty group of the CNs that have none.
func (l *labelInfo) findComputeGroup(mc clusterservice.MOCluster) (clusterservice.ComputeGroup, bool) {
	if l.ComputeGroup == "" {
		return clusterservice.ComputeGroup{}, true
	}
	if l.Group != nil {
		return *l.Group, true
	}
	return clusterservice.FindComputeGroup(mc, l.tenantName(), l.ComputeGroup)
}

// inComputeGroup reports whether the CN has the group of the client. A plugin
// can choose any CN, so its choice needs this check.
func (l *labelInfo) inComputeGroup(mc clusterservice.MOCluster, cn metadata.CNService) bool {
	group, ok := l.findComputeGroup(mc)
	return ok && clusterservice.ComputeGroupOf(cn) == group
}

// setComputeGroup takes the group from the connection attributes. The user name
// can also have it, and then both must be the same.
func (l *labelInfo) setComputeGroup(attrs map[string]string) error {
	group := strings.ToLower(attrs[clusterservice.ComputeGroupKey])
	if group == "" || group == l.ComputeGroup {
		return nil
	}
	if l.ComputeGroup != "" {
		return moerr.NewInvalidInputNoCtxf("the user name and the connection attributes have different compute groups '%s' and '%s'",
			l.ComputeGroup, group)
	}
	l.ComputeGroup = group
	return nil
}

// visitCNs visits the CNs among cns that can serve the client.
func (l *labelInfo) visitCNs(
	ctx context.Context,
	mc clusterservice.MOCluster,
	cns []metadata.CNService,
	matcher *clusterservice.SelectorMatcher,
	username string,
	visit func(*metadata.CNService),
) error {
	if l.ComputeGroup != "" {
		group, ok := l.findComputeGroup(mc)
		if !ok {
			return ctx.Err()
		}
		for i := range cns {
			if canRouteToCN(cns[i]) && clusterservice.ComputeGroupOf(cns[i]) == group {
				visit(&cns[i])
			}
		}
		return ctx.Err()
	}
	selector := matcher.Bind(l.genSelector(clusterservice.EQ_Globbing))
	if l.isSuperTenant() {
		return route.RouteForSuperTenantCandidates(ctx, cns, selector, username, nil, visit)
	}
	return route.RouteForCommonTenantCandidates(ctx, cns, selector, nil, visit)
}

// getHash calculate the hash value of the labelInfo.
func (l *labelInfo) getHash() (LabelHash, error) {
	targetBytes, err := json.Marshal(*l)
	if err != nil {
		return "", err
	}
	var targetMap map[string]any
	if err = json.Unmarshal(targetBytes, &targetMap); err != nil {
		return "", err
	}
	s := sortMap(targetMap)
	s = sortSimpleMap(s)
	return LabelHash(rawHash(s)), nil
}
