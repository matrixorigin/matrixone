// Copyright 2021 - 2024 Matrix Origin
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
	"fmt"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/pb/logtail"
)

// mergeLogtailPhases combines an initial snapshot with its catch-up phase.
func mergeLogtailPhases(first, second *LogtailPhase) (logtail.TableLogtail, func()) {
	if first.tail.Table.TbId != second.tail.Table.TbId {
		panic(fmt.Sprintf("cannot merge logtails with different table: %d, %d", first.tail.Table.TbId, second.tail.Table.TbId))
	}
	if second.tail.CkpLocation != "" {
		// TableLogtail already rebuilt the base through the phase boundary.
		// Replaying the first phase would also replay its covered commands.
		releaseLogtailPhase(first)
		return second.tail, second.closeCB
	}

	tail := first.tail
	tail.Ts = second.tail.Ts
	if len(second.tail.Commands) > 0 {
		tail.Commands = slices.Concat(first.tail.Commands, second.tail.Commands)
	}
	return tail, func() {
		releaseLogtailPhase(first)
		releaseLogtailPhase(second)
	}
}
