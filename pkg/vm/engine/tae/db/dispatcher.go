// Copyright 2021 Matrix Origin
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

package db

import (
	"sync"

	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
)

func ScopeConflictCheck(oldScope, newScope *model.ID) (err error) {
	if oldScope.TableID != newScope.TableID {
		return
	}
	if !oldScope.SegmentID().Eq(*newScope.SegmentID()) &&
		!objectio.IsEmptySegid(oldScope.SegmentID()) &&
		!objectio.IsEmptySegid(newScope.SegmentID()) {
		return
	}
	if oldScope.BlockID != newScope.BlockID &&
		!objectio.IsEmptyBlkid(&oldScope.BlockID) &&
		!objectio.IsEmptyBlkid(&newScope.BlockID) {
		return
	}
	return tasks.ErrScheduleScopeConflict
}

type asyncJobDispatcher struct {
	sync.RWMutex
	*tasks.BaseDispatcher
	// actives has the scopes of the running tasks by table. Only scopes of the
	// same table can be in conflict, and there can be thousands of tasks.
	actives map[uint64]map[model.ID]struct{}
}

func newAsyncJobDispatcher() *asyncJobDispatcher {
	return &asyncJobDispatcher{
		actives:        make(map[uint64]map[model.ID]struct{}),
		BaseDispatcher: tasks.NewBaseDispatcher(),
	}
}

func (dispatcher *asyncJobDispatcher) checkConflictLocked(scopes []model.ID) (err error) {
	for _, scope := range scopes {
		for active := range dispatcher.actives[scope.TableID] {
			if err = ScopeConflictCheck(&active, &scope); err != nil {
				return
			}
		}
	}
	return
}

func (dispatcher *asyncJobDispatcher) addScopesLocked(scopes []model.ID) {
	for _, scope := range scopes {
		active := dispatcher.actives[scope.TableID]
		if active == nil {
			active = make(map[model.ID]struct{})
			dispatcher.actives[scope.TableID] = active
		}
		active[scope] = struct{}{}
	}
}

func (dispatcher *asyncJobDispatcher) TryDispatch(task tasks.Task) (err error) {
	mscoped := task.(tasks.MScopedTask)
	scopes := mscoped.Scopes()
	if len(scopes) == 0 {
		dispatcher.Dispatch(task)
		return
	}
	dispatcher.Lock()
	if err = dispatcher.checkConflictLocked(scopes); err != nil {
		dispatcher.Unlock()
		return
	}
	dispatcher.addScopesLocked(scopes)
	task.AddObserver(dispatcher)
	dispatcher.Unlock()
	dispatcher.Dispatch(task)
	return
}

func (dispatcher *asyncJobDispatcher) OnExecDone(v any) {
	task := v.(tasks.MScopedTask)
	scopes := task.Scopes()
	dispatcher.Lock()
	for _, scope := range scopes {
		active := dispatcher.actives[scope.TableID]
		delete(active, scope)
		if len(active) == 0 {
			delete(dispatcher.actives, scope.TableID)
		}
	}
	dispatcher.Unlock()
}
