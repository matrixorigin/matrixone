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
	"encoding/json"
	"net"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/frontend"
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
}

// clientInfo contains the information of client, e.g. Tenant of the client
type clientInfo struct {
	// labelInfo contains tenant and labels of the client
	labelInfo
	// username of the client, unique under each tenant
	username string
	// role is the role explicitly requested during login, if any.
	role string
	// userInput is the complete login principal passed to CN authentication.
	// It is kept separate from the cache identity because catalog resolution may
	// change the effective role between cache generations.
	userInput string
	// database is the database requested by the current login. It is not part of
	// cache identity because ResetSession clears it before reuse.
	database string
	// capability is the negotiated MySQL capability mask for this login.
	capability uint32
	// Collation negotiated during the physical MySQL handshake.
	collationID int
	// originIP that client used to communicate with server
	originIP net.IP
	// originAddr is the canonical source address, including any IPv6 zone.
	originAddr string
	// originScopeless is set when a link-local IPv6 source has no scope zone,
	// so it cannot safely identify a cache entry.
	originScopeless bool
	// originPort is the origin port of client.
	originPort uint16
	// hash is the hash value of this client information.
	hash LabelHash
}

// authUserInput returns the login principal expected by CN authentication.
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

// originKey returns the canonical source identity, or empty when the source
// address could not be determined and the connection must not be cached.
func (c clientInfo) originKey() string {
	if c.originScopeless {
		return ""
	}
	if c.originAddr != "" {
		return c.originAddr
	}
	if c.originIP != nil {
		return c.originIP.String()
	}
	return ""
}

// clientAddress returns the address format expected by CN host admission.
// IPv6 zones identify a local interface and are not part of CN's host check.
func (c clientInfo) clientAddress() string {
	host := c.originKey()
	if c.originIP != nil {
		host = c.originIP.String()
	}
	if host == "" {
		return ""
	}
	return net.JoinHostPort(host, strconv.Itoa(int(c.originPort)))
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
	return labelInfo{
		Tenant: tenant,
		Labels: labels,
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
