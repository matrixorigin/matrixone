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
	"math"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/logutil"
)

var (
	eventProxyBackendConnected    = logutil.Event{Name: "proxy.backend.connected", Message: "proxy connected to CN backend"}
	eventProxyBackendDisconnected = logutil.Event{Name: "proxy.backend.disconnected", Message: "proxy disconnected from CN backend"}
)

// Tenant defines alias tenant name type of string.
type Tenant string

// EmptyTenant is an empty tenant.
var EmptyTenant Tenant = ""

// newPlaceholderTunnel creates a new placeholder tunnel object.
// Each placeholder must be a unique object so that tunnelSet can properly
// count multiple pending connections for the same CN server.
func newPlaceholderTunnel() *tunnel {
	return &tunnel{}
}

// tunnelSet defines the tunnels map type. map is the container
// to contain all tunnels. It must be used within cnTunnels.
type tunnelSet map[*tunnel]struct{}

// add adds a new tunnel to tunnelSet. This method needs lock in connManager.
func (s tunnelSet) add(t *tunnel) {
	if _, ok := s[t]; !ok {
		s[t] = struct{}{}
	}
}

// del deletes a tunnel from a tunnelSet. This method needs locked.
func (s tunnelSet) del(t *tunnel) {
	delete(s, t)
}

// exists checks if the tunnel exist in tunnelSet. This method needs lock in connManager.
func (s tunnelSet) exists(t *tunnel) bool {
	_, ok := s[t]
	return ok
}

// count returns the number of tunnels in tunnelSet. This method needs lock in connManager.
func (s tunnelSet) count() int {
	return len(s)
}

// countWithoutIntent returns the number of tunnels in tunnelSet whose transfer intent is false.
// This method needs lock in connManager.
func (s tunnelSet) countWithoutIntent() int {
	var r int
	for t := range s {
		if !t.transferIntent.Load() {
			r++
		}
	}
	return r
}

// cnTunnels defines the type of map cn-uuid => tunnelSet
type cnTunnels map[string]tunnelSet

// newCNTunnels creates new cnTunnels.
func newCNTunnels() cnTunnels {
	return make(cnTunnels)
}

// add adds a new tunnel to the CN server. This method needs lock in connManager.
// Note: nil is not allowed, but placeholderTunnel is allowed.
func (t cnTunnels) add(uuid string, tun *tunnel) {
	if tun == nil {
		return
	}
	if t[uuid] == nil {
		t[uuid] = make(tunnelSet)
	}
	t[uuid].add(tun)
}

// del deletes a tunnel from the CN server. This method needs lock in connManager.
func (t cnTunnels) del(uuid string, tun *tunnel) {
	if tun == nil {
		return
	}
	tunnels, ok := t[uuid]
	if !ok {
		return
	}
	if tunnels.exists(tun) {
		tunnels.del(tun)
	}
}

// delOnePlaceholder deletes one placeholder tunnel from the CN server.
// Placeholders are identified by checking if ctx is nil (real tunnels always have ctx set).
func (t cnTunnels) delOnePlaceholder(uuid string) bool {
	tunnels, ok := t[uuid]
	if !ok {
		return false
	}
	// Find and delete one placeholder tunnel (empty tunnel object with ctx == nil).
	for tun := range tunnels {
		if tun.ctx == nil {
			tunnels.del(tun)
			return true
		}
	}
	return false
}

// count returns number of all tunnels. This method needs lock in connManager.
func (t cnTunnels) count() int {
	var r int
	for _, ts := range t {
		r += ts.count()
	}
	return r
}

// connInfo contains label info and CN tunnels.
type connInfo struct {
	label     labelInfo
	cnTunnels cnTunnels
}

// newConnInfo creates a new connection info.
func newConnInfo(label labelInfo) *connInfo {
	return &connInfo{
		label:     label,
		cnTunnels: newCNTunnels(),
	}
}

// count returns the size of CN tunnels. This method needs lock in connManager.
func (ci *connInfo) count() int {
	if ci == nil {
		return 0
	}
	return ci.cnTunnels.count()
}

// connManager tracks the connections to backend CN servers.
type connManager struct {
	sync.Mutex
	// Pending connections across label groups, guarded by the same lock as conns.
	// Nil preserves the count-only policy when load-aware is disabled.
	pending map[string]int
	// LabelHash => connInfo
	// The hash is a hashed value from labelInfo.
	conns map[LabelHash]*connInfo

	// cn uuid => tunnels
	// It is mainly used in CN server draining.
	cnTunnels cnTunnels

	// Map from connection ID to CN server. It is used for testing.
	connIDServers map[uint32]*CNServer
}

// newConnManager creates a new connManager.
func newConnManager() *connManager {
	m := &connManager{
		conns:         make(map[LabelHash]*connInfo),
		cnTunnels:     make(cnTunnels),
		connIDServers: make(map[uint32]*CNServer),
	}
	return m
}

// selectOne select the most suitable CN server according the connection count
// on each CN server. The least count CN server is returned.
// This method atomically increments the connection count for the selected CN server
// by adding a placeholder tunnel, ensuring fair distribution during concurrent
// connection establishment.
func (m *connManager) selectOne(hash LabelHash, cns []*CNServer) *CNServer {
	return m.selectCandidate(hash, cns, nil, false)
}

func (m *connManager) selectWithResources(hash LabelHash, cns []*CNServer, resources resourceSnapshot) *CNServer {
	return m.selectCandidate(hash, cns, resources, true)
}

// The existing migration path reserves a slot too, but must keep its old
// target selection. Only new logins use cross-group and pressure hints.
func (m *connManager) selectCandidate(hash LabelHash, cns []*CNServer, resources resourceSnapshot, login bool) *CNServer {
	m.Lock()
	defer m.Unlock()

	if len(cns) == 0 {
		return nil
	}

	ci, ok := m.conns[hash]
	if !ok {
		ci = newConnInfo(cns[0].reqLabel)
		m.conns[hash] = ci
	}

	// Retain the first candidate for equivalent choices, as in the old policy.
	minCount, minTotal := math.MaxInt, math.MaxInt
	var ret *CNServer
	for _, cn := range cns {
		count, total := len(ci.cnTunnels[cn.uuid]), 0
		if login && m.pending != nil {
			total = len(m.cnTunnels[cn.uuid]) + m.pending[cn.uuid]
		}
		if count < minCount || count == minCount && total < minTotal {
			ret, minCount, minTotal = cn, count, total
		}
	}
	if login && m.pending != nil && resources != nil {
		now := time.Now()
		if hot := resources.sample(ret.uuid, now); hot.hot() {
			var cool *CNServer
			best := math.MaxInt
			for _, cn := range cns {
				total := len(m.cnTunnels[cn.uuid]) + m.pending[cn.uuid]
				if total > minTotal+1 || len(ci.cnTunnels[cn.uuid]) != minCount || !resources.sample(cn.uuid, now).coolerThan(hot) {
					continue
				}
				if total < best {
					cool, best = cn, total
				}
			}
			if cool != nil {
				ret = cool
			}
		}
	}

	ci.cnTunnels.add(ret.uuid, newPlaceholderTunnel())
	if m.pending != nil {
		m.pending[ret.uuid]++
		ret.reservation = m
	}
	return ret
}

// connect adds a new connection to connection manager.
// This method replaces the placeholder tunnel with the real tunnel.
func (m *connManager) connect(cn *CNServer, t *tunnel) {
	m.Lock()
	defer m.Unlock()
	if cn.reservation == m {
		m.releasePending(m.conns[cn.hash], cn.uuid)
		cn.reservation = nil
	}
	if t != nil {
		ci, ok := m.conns[cn.hash]
		if !ok {
			// This should not happen if selectOne was called first, but handle it gracefully.
			m.conns[cn.hash] = newConnInfo(cn.reqLabel)
			ci = m.conns[cn.hash]
			ci.cnTunnels.add(cn.uuid, t)
		} else {
			// Remove one placeholder tunnel and add the real tunnel.
			// The placeholder was added in selectOne to reserve the connection slot.
			if m.pending == nil {
				ci.cnTunnels.delOnePlaceholder(cn.uuid)
			}
			ci.cnTunnels.add(cn.uuid, t)
		}

		if _, ok := m.cnTunnels[cn.uuid]; !ok {
			m.cnTunnels[cn.uuid] = make(tunnelSet)
		}
		m.cnTunnels[cn.uuid][t] = struct{}{}
	}
	m.connIDServers[cn.connID] = cn
	eventProxyBackendConnected.DebugLazy(func() []zap.Field {
		fields := logutil.StringFingerprintFields("cn", cn.uuid)
		return append(fields, zap.Uint32("connection-id", cn.connID))
	})
}

// selectOneFailed is called when a connection selected by selectOne fails to establish.
// This method removes the placeholder tunnel that was added in selectOne.
func (m *connManager) selectOneFailed(hash LabelHash, cnUUID string) {
	m.Lock()
	defer m.Unlock()
	ci, ok := m.conns[hash]
	if !ok {
		return
	}
	// Remove one placeholder tunnel that was added in selectOne.
	m.releasePending(ci, cnUUID)
}

// Single-candidate and plugin-selected routes have no reservation. They
// must never release another login's placeholder for the same (hash, CN).
func (m *connManager) cancelSelection(cn *CNServer) {
	if m.pending == nil || cn.reservation == m {
		m.selectOneFailed(cn.hash, cn.uuid)
		cn.reservation = nil
	}
}

func (m *connManager) releasePending(ci *connInfo, id string) {
	if ci != nil && ci.cnTunnels.delOnePlaceholder(id) && m.pending != nil {
		if m.pending[id] <= 1 {
			delete(m.pending, id)
		} else {
			m.pending[id]--
		}
	}
}

// disconnect removes a connection from connection manager.
func (m *connManager) disconnect(cn *CNServer, t *tunnel) {
	m.Lock()
	defer m.Unlock()
	if t != nil {
		ci, ok := m.conns[cn.hash]
		if ok {
			ci.cnTunnels.del(cn.uuid, t)
		}
		delete(m.cnTunnels[cn.uuid], t)
	}
	delete(m.connIDServers, cn.connID)
	eventProxyBackendDisconnected.DebugLazy(func() []zap.Field {
		fields := logutil.StringFingerprintFields("cn", cn.uuid)
		return append(fields, zap.Uint32("connection-id", cn.connID))
	})
}

// rebind moves an already-established backend from one tunnel generation to
// another without changing the physical connection count. Unlike connect, it
// must not consume a route-selection placeholder.
func (m *connManager) rebind(cn *CNServer, old, next *tunnel) {
	m.Lock()
	defer m.Unlock()
	if cn == nil || old == next {
		return
	}
	if old != nil {
		if ci, ok := m.conns[cn.hash]; ok {
			ci.cnTunnels.del(cn.uuid, old)
		}
		if tunnels, ok := m.cnTunnels[cn.uuid]; ok {
			delete(tunnels, old)
		}
	}
	if next != nil {
		ci, ok := m.conns[cn.hash]
		if !ok {
			ci = newConnInfo(cn.reqLabel)
			m.conns[cn.hash] = ci
		}
		ci.cnTunnels.add(cn.uuid, next)
		if m.cnTunnels[cn.uuid] == nil {
			m.cnTunnels[cn.uuid] = make(tunnelSet)
		}
		m.cnTunnels[cn.uuid][next] = struct{}{}
	}
}

// count returns the total connection count.
func (m *connManager) count() int {
	m.Lock()
	defer m.Unlock()
	var total int
	for _, c := range m.conns {
		total += c.count()
	}
	return total
}

// getTenants get all label hashes that have connections currently.
func (m *connManager) getLabelHashes() []LabelHash {
	m.Lock()
	defer m.Unlock()
	hashes := make([]LabelHash, 0, len(m.conns))
	for h, ci := range m.conns {
		if ci.count() > 0 {
			hashes = append(hashes, h)
		}
	}
	return hashes
}

// getCNTunnels get all CN tunnels belongs to this label.
func (m *connManager) getCNTunnels(hash LabelHash) cnTunnels {
	m.Lock()
	defer m.Unlock()
	ci, ok := m.conns[hash]
	if !ok {
		return nil
	}
	return ci.cnTunnels
}

// getLabelInfo gets the label info in connManager.
func (m *connManager) getLabelInfo(hash LabelHash) labelInfo {
	m.Lock()
	defer m.Unlock()
	ci, ok := m.conns[hash]
	if !ok {
		return labelInfo{}
	}
	return ci.label
}

func (m *connManager) getTunnelsByCNID(id string) []*tunnel {
	m.Lock()
	defer m.Unlock()
	tunMap, ok := m.cnTunnels[id]
	if !ok {
		return nil
	}
	tuns := make([]*tunnel, 0, len(tunMap))
	for tun := range tunMap {
		tuns = append(tuns, tun)
	}
	return tuns
}

func (m *connManager) GetCNServerByConnID(connID uint32) (*CNServer, error) {
	m.Lock()
	defer m.Unlock()
	cn, ok := m.connIDServers[connID]
	if !ok {
		return nil, nil
	}
	return cn, nil
}
