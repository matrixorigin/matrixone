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

package datalink

import (
	"context"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
)

var documentInputs = newDocumentInputBudget(perProviderReads)

// The input permit covers fetching, waiting for a converter, and converting.
// One local reservation and two per remote class preserve progress across
// independent sources. The shared capacity lets a single source still use
// the full converter concurrency without reserving that much for each class.
type documentInputBudget struct {
	shared      chan struct{}
	local       documentInputReservations
	cooperative documentInputReservations
	blocking    documentInputReservations
}

func newDocumentInputBudget(parallelism int) *documentInputBudget {
	return &documentInputBudget{
		shared:      make(chan struct{}, parallelism-1),
		local:       documentInputReservations{slots: make([]documentInputSlot, 1)},
		cooperative: documentInputReservations{slots: make([]documentInputSlot, 2)},
		blocking:    documentInputReservations{slots: make([]documentInputSlot, 2)},
	}
}

func (b *documentInputBudget) acquire(ctx context.Context, mode fileservice.SQLReadMode, provider string) (func(), error) {
	reservations := &b.cooperative
	switch mode {
	case fileservice.SQLReadLocal:
		reservations = &b.local
	case fileservice.SQLReadBlocking:
		reservations = &b.blocking
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		release, room := reservations.acquireOrWait(provider)
		if release != nil {
			return release, nil
		}
		select {
		case b.shared <- struct{}{}:
			return func() { <-b.shared }, nil
		case <-room:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

type documentInputSlot struct {
	provider string
	inUse    bool
}

type documentInputReservations struct {
	mu    sync.Mutex
	slots []documentInputSlot
	room  chan struct{}
}

func (r *documentInputReservations) acquireOrWait(provider string) (func(), <-chan struct{}) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var free *documentInputSlot
	for i := range r.slots {
		slot := &r.slots[i]
		if slot.inUse && slot.provider == provider {
			// A provider may occupy only one reservation within its class.
			free = nil
			break
		}
		if !slot.inUse {
			free = slot
		}
	}
	if free == nil {
		if r.room == nil {
			r.room = make(chan struct{})
		}
		return nil, r.room
	}
	*free = documentInputSlot{provider: provider, inUse: true}
	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		*free = documentInputSlot{}
		if r.room != nil {
			close(r.room)
			r.room = nil
		}
	}, nil
}
