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
	"testing"

	"github.com/google/uuid"
	"github.com/lni/goutils/leaktest"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/pb/status"
	"github.com/stretchr/testify/assert"
)

type mockSession struct {
	id     string
	tenant string
}

func (s *mockSession) GetUUIDString() string {
	return s.id
}

func (s *mockSession) GetTenantName() string {
	return s.tenant
}

func (s *mockSession) StatusSession(query.ProcessListFormat) *status.Session {
	return &status.Session{
		SessionID: s.id,
		Account:   s.tenant,
	}
}

func (s *mockSession) SetSessionRoutineStatus(status string) error {
	return nil
}

func TestNewSessionManager(t *testing.T) {
	sm := NewSessionManager()
	assert.NotNil(t, sm)
	assert.NotNil(t, sm.mu.sessionsByID)
	assert.NotNil(t, sm.mu.sessionsByTenant)
}

func TestSessionManagerMain(t *testing.T) {
	sm := NewSessionManager()
	assert.NotNil(t, sm)
	s1 := &mockSession{
		id:     uuid.NewString(),
		tenant: "t1",
	}
	sm.AddSession(s1)
	ss := sm.GetAllSessions()
	assert.NotNil(t, ss)
	assert.Equal(t, 1, len(ss))
	assert.Equal(t, s1, ss[0])

	ss = sm.GetSessionsByTenant("t1")
	assert.NotNil(t, ss)
	assert.Equal(t, 1, len(ss))
	assert.Equal(t, s1, ss[0])

	ss = sm.GetSessionsByTenant("t2")
	assert.NotNil(t, ss)
	assert.Equal(t, 0, len(ss))

	sm.RemoveSession(s1)
	ss = sm.GetAllSessions()
	assert.NotNil(t, ss)
	assert.Equal(t, 0, len(ss))
}

func TestSessionManagerReplacesSameUUID(t *testing.T) {
	sm := NewSessionManager()
	oldSession := &mockSession{id: "same-id", tenant: "old-tenant"}
	newSession := &mockSession{id: "same-id", tenant: "new-tenant"}

	sm.AddSession(oldSession)
	sm.AddSession(newSession)

	assert.Equal(t, []Session{newSession}, sm.GetAllSessions())
	assert.Empty(t, sm.GetSessionsByTenant("old-tenant"))
	assert.Equal(t, []Session{newSession}, sm.GetSessionsByTenant("new-tenant"))

	// An old session must not remove the replacement from the UUID index.
	sm.RemoveSession(oldSession)
	assert.Equal(t, []Session{newSession}, sm.GetAllSessions())
	assert.Equal(t, []Session{newSession}, sm.GetSessionsByTenant("new-tenant"))

	sm.RemoveSession(newSession)
	assert.Empty(t, sm.GetAllSessions())
	assert.Empty(t, sm.GetSessionsByTenant("new-tenant"))
}

func TestSessionManagerParallel(t *testing.T) {
	defer leaktest.AfterTest(t)()
	sm := NewSessionManager()
	assert.NotNil(t, sm)
	var wg sync.WaitGroup
	count := 100
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func(t *testing.T) {
			sm.AddSession(&mockSession{
				id: uuid.NewString(),
			})
			wg.Done()
		}(t)
	}
	wg.Wait()
	ss := sm.GetAllSessions()
	assert.NotNil(t, ss)
	assert.Equal(t, count, len(ss))
}

func TestSessionManagerSwitchedTenant(t *testing.T) {
	sm := NewSessionManager()
	old := &mockSession{id: "connection", tenant: "sys"}
	sm.AddSession(old)
	old.tenant = "a"
	sm.RemoveSession(old)
	assert.Empty(t, sm.GetSessionsByTenant("sys"))
	assert.Empty(t, sm.GetAllSessions())

	old.tenant = "sys"
	sm.AddSession(old)
	old.tenant = "b"
	replacement := &mockSession{id: old.id, tenant: "sys"}
	sm.AddSession(replacement)
	sm.RemoveSession(old)
	assert.Equal(t, []Session{replacement}, sm.GetSessionsByTenant("sys"))
	replacement.tenant = "a"
	sm.RemoveSession(replacement)
	assert.Empty(t, sm.GetSessionsByTenant("sys"))
	assert.Empty(t, sm.GetAllSessions())
}
