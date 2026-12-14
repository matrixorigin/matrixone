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

package frontend

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

func acquireAccountCatalog(ctx context.Context, ses FeSession, accountID uint32) (func(), error) {
	if accountID != 0 {
		if h := ses.GetTxnHandler(); h != nil {
			return engine.AcquireTenantCatalog(ctx, h.GetStorage(), accountID)
		}
	}
	return func() {}, nil
}

func ensureAccountCatalogHistory(ctx context.Context, ses FeSession, id uint32, at timestamp.Timestamp) error {
	if id != 0 {
		if h := ses.GetTxnHandler(); h != nil {
			return engine.EnsureTenantCatalogHistory(ctx, h.GetStorage(), id, at)
		}
	}
	return nil
}

func acquireBackgroundCatalog(ctx context.Context, bh BackgroundExec, accountID uint32) (func(), error) {
	if back, ok := bh.(*backExec); ok {
		return acquireAccountCatalog(ctx, back.backSes, accountID)
	}
	return func() {}, nil
}

// A statement can probe one candidate at a time before admission. Keep
// the chosen account pinned until the last catalog consumer has finished.
type accountCatalogPin struct {
	accountID uint32
	release   func()
}

func (p *accountCatalogPin) hold(ctx context.Context, bh BackgroundExec, id uint32) error {
	if p.release != nil && p.accountID == id {
		return nil
	}
	p.close()
	release, err := acquireBackgroundCatalog(ctx, bh, id)
	if err == nil {
		p.release, p.accountID = release, id
	}
	return err
}

func (p *accountCatalogPin) close() {
	if p.release != nil {
		p.release()
		p.release = nil
	}
}

// Never start a different activation under the lifecycle gate.
func (p *accountCatalogPin) holdAdmittedTarget(ctx context.Context, bh BackgroundExec, id uint32) error {
	if p.release != nil && p.accountID != id {
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	return p.hold(ctx, bh, id)
}
