// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package lockservice

import (
	"context"
	"slices"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"go.uber.org/zap"
)

const maxDeferredUnlocks = 64

// TxnUnlockReservation is held from before the first lock until cleanup is
// complete. Its owner must call either Unlock or Release once.
type TxnUnlockReservation struct {
	service *service
}

func ReserveTxnUnlock(ls LockService) (*TxnUnlockReservation, error) {
	s, ok := ls.(*service)
	if !ok {
		return nil, moerr.NewInternalErrorNoCtx("lock service does not support bounded transaction unlock")
	}
	s.lifecycle.RLock()
	defer s.lifecycle.RUnlock()
	if s.lifecycle.closing {
		return nil, moerr.NewBackendClosedNoCtx()
	}
	select {
	case s.deferredUnlockSlots <- struct{}{}:
		return &TxnUnlockReservation{service: s}, nil
	default:
		return nil, moerr.NewAllCNServersBusyNoCtx()
	}
}

func (r *TxnUnlockReservation) Release() {
	<-r.service.deferredUnlockSlots
}

// Unlock consumes the reservation after the transaction outcome is known.
// After the caller stops waiting, lockservice retains the original transaction
// and table generations until all owners acknowledge cleanup or Close takes
// over. Liveness must survive removal from the txn client's active map.
func (r *TxnUnlockReservation) Unlock(ctx context.Context, txnID []byte, commitTS timestamp.Timestamp) error {
	s := r.service
	id := slices.Clone(txnID)
	if err := s.RegisterExternalTxn(id); err != nil {
		r.Release()
		return err
	}

	result := make(chan error, 1)
	if err := s.stopper.RunNamedTask("deferred-txn-unlock", func(serviceCtx context.Context) {
		defer r.Release()
		defer s.UnregisterExternalTxn(id)

		err := s.UnlockWithContext(ctx, id, commitTS)
		if err != nil && ctx.Err() != nil {
			// A canceled wait does not change the already-decided outcome.
			result <- nil
		} else {
			result <- err
		}
		for err != nil && serviceCtx.Err() == nil {
			err = s.Unlock(serviceCtx, id, commitTS)
			if err == nil || serviceCtx.Err() != nil {
				return
			}
			s.logger.Warn("retrying deferred transaction unlock", zap.Error(err))
			timer := time.NewTimer(time.Second)
			select {
			case <-serviceCtx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}); err != nil {
		s.UnregisterExternalTxn(id)
		r.Release()
		return err
	}

	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return nil
	}
}
