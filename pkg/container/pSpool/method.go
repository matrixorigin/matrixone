// Copyright 2024 Matrix Origin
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

package pSpool

import (
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
)

// InitMyPipelineSpool return a simple pipeline spool for temporary plan.
//
// todo: use spool package after pipeline construct process is simple.
//
// The spool copies sent batches through mp; pass an accounted MPool view to
// charge those copies to an allocation account.
func InitMyPipelineSpool(mp *mpool.MPool, receiverCnt uint32) *PipelineSpool {
	return newPipelineSpool(mp, receiverCnt, getBufferLength(receiverCnt))
}

// NewSingleSlotSpool keeps one batch outstanding until its receiver releases
// it. The sender can use WaitForCapacity before pulling more upstream input.
func NewSingleSlotSpool(mp *mpool.MPool) *PipelineSpool {
	return newPipelineSpool(mp, 1, 1)
}

func newPipelineSpool(mp *mpool.MPool, receiverCnt, bl uint32) *PipelineSpool {

	ps2 := &PipelineSpool{
		shardPool:    make([]pipelineSpoolMessage, bl),
		shardRefs:    nil,
		doRefCheck:   make([]bool, bl),
		rs:           newReceivers(receiverCnt, bl),
		cache:        newBatchCache(mp, bl),
		csDoneSignal: make(chan struct{}, receiverCnt),
		abortDone:    make(chan struct{}),
	}

	// if there is only one receiver, we have no need to do reference check because it's always
	// only one user.
	if receiverCnt > 1 {
		ps2.shardRefs = make([]refs.Count, bl)
	}

	ps2.freeShardPool = make(chan uint32, bl)
	for i := uint32(0); i < bl; i++ {
		ps2.freeShardPool <- i
	}

	return ps2
}

func getBufferLength(cnt uint32) uint32 {
	if cnt <= 2 {
		return 2
	}
	return cnt
}
