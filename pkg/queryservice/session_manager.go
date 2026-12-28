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

package queryservice

import (
	"sync"

	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/pb/status"
)

// Session is an interface which should have the following methods.
type Session interface {
	// GetUUIDString returns the id of the session.
	GetUUIDString() string
	// GetTenantName returns the tenant name of the session.
	GetTenantName() string
	// StatusSession converts the session to status.Session.
	StatusSession(query.ProcessListFormat) *status.Session
	// SetSessionRoutineStatus set the session Status
	SetSessionRoutineStatus(status string) error
}

// Keep the registration key stable across USE ACCOUNT and connection reset.
type registeredSession struct {
	Session
	tenant string
}

// SessionManager manages all sessions locally.
type SessionManager struct {
	mu struct {
		sync.RWMutex
		sessionsByID map[string]registeredSession
		// Tenant name => []*Session
		sessionsByTenant map[string]map[Session]struct{}
	}
}

// NewSessionManager creates a new SessionManager instance.
func NewSessionManager() *SessionManager {
	m := &SessionManager{}
	m.mu.sessionsByID = make(map[string]registeredSession)
	m.mu.sessionsByTenant = make(map[string]map[Session]struct{})
	return m
}

// AddSession adds a new session to manager.
func (sm *SessionManager) AddSession(s Session) {
	if sm == nil {
		return
	}
	sm.mu.Lock()
	defer sm.mu.Unlock()
	id := s.GetUUIDString()
	tenant := s.GetTenantName()
	if old, ok := sm.mu.sessionsByID[id]; ok {
		sm.removeTenantSession(old)
	}
	sm.mu.sessionsByID[id] = registeredSession{Session: s, tenant: tenant}
	_, ok := sm.mu.sessionsByTenant[tenant]
	if !ok {
		sm.mu.sessionsByTenant[tenant] = make(map[Session]struct{})
	}
	sm.mu.sessionsByTenant[tenant][s] = struct{}{}
}

// RemoveSession removes a session from manager.
func (sm *SessionManager) RemoveSession(s Session) {
	if sm == nil {
		return
	}
	sm.mu.Lock()
	defer sm.mu.Unlock()
	id := s.GetUUIDString()
	if current, ok := sm.mu.sessionsByID[id]; ok && current.Session == s {
		sm.removeTenantSession(current)
		delete(sm.mu.sessionsByID, id)
	}
}

// Caller holds sm.mu.
func (sm *SessionManager) removeTenantSession(entry registeredSession) {
	bucket := sm.mu.sessionsByTenant[entry.tenant]
	delete(bucket, entry.Session)
	if len(bucket) == 0 {
		delete(sm.mu.sessionsByTenant, entry.tenant)
	}
}

// GetAllSessions returns all sessions in the manager.
func (sm *SessionManager) GetAllSessions() []Session {
	if sm == nil {
		return nil
	}
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	sessions := make([]Session, 0, len(sm.mu.sessionsByID))
	for _, session := range sm.mu.sessionsByID {
		sessions = append(sessions, session.Session)
	}
	return sessions
}

// GetAllStatusSessions returns all status sessions in the manager.
func (sm *SessionManager) GetAllStatusSessions(format query.ProcessListFormat) []*status.Session {
	if sm == nil {
		return []*status.Session{}
	}
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	sessions := make([]*status.Session, 0, len(sm.mu.sessionsByID))
	for _, session := range sm.mu.sessionsByID {
		sessions = append(sessions, session.StatusSession(format))
	}
	return sessions
}

// GetSessionsByTenant returns the sessions belongs to the tenant.
func (sm *SessionManager) GetSessionsByTenant(tenant string) []Session {
	if sm == nil {
		return nil
	}
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	sessions := make([]Session, 0, len(sm.mu.sessionsByTenant[tenant]))
	for session := range sm.mu.sessionsByTenant[tenant] {
		sessions = append(sessions, session)
	}
	return sessions
}

// GetStatusSessionsByTenant returns the status sessions belongs to the tenant.
func (sm *SessionManager) GetStatusSessionsByTenant(tenant string, format query.ProcessListFormat) []*status.Session {
	if sm == nil {
		return []*status.Session{}
	}
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	sessions := make([]*status.Session, 0, len(sm.mu.sessionsByTenant[tenant]))
	for session := range sm.mu.sessionsByTenant[tenant] {
		sessions = append(sessions, session.StatusSession(format))
	}
	return sessions
}
