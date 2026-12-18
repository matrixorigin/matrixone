// Copyright 2022 Matrix Origin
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

package lockservice

import (
	"testing"

	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/stretchr/testify/assert"
)

func TestTryHoldEmptyLockReturnsError(t *testing.T) {
	l := Lock{
		holders: newHolders(),
		waiters: newWaiterQueue(),
	}

	_, _, err := l.tryHold(nil, nil, nil)
	assert.ErrorIs(t, err, errEmptyLock)
}

func TestNewRowLock(t *testing.T) {
	txnID := []byte("1")
	opts := LockOptions{}
	opts.Mode = pb.LockMode_Exclusive
	l := newRowLock(getLogger(""), &lockContext{txn: &activeTxn{txnID: txnID}, opts: opts})
	assert.True(t, l.isLockRow())
	assert.Equal(t, pb.LockMode_Exclusive, l.GetLockMode())
}

func TestNewRangeLock(t *testing.T) {
	txnID := []byte("1")
	opts := LockOptions{}
	opts.Mode = pb.LockMode_Shared
	sl, el := newRangeLock(getLogger(""), &lockContext{txn: &activeTxn{txnID: txnID}, opts: opts})

	assert.Equal(t, pb.LockMode_Shared, sl.GetLockMode())
	assert.True(t, el.isLockRangeEnd())
	assert.Equal(t, pb.LockMode_Shared, el.GetLockMode())
}

func BenchmarkHoldersContains(b *testing.B) {
	// Preparation phase: create holders and add 2000 txns
	h := newHolders()
	for i := 0; i < 2000; i++ {
		txn := pb.WaitTxn{
			TxnID: []byte{byte(i), byte(i >> 8), byte(i >> 16), byte(i >> 24)},
		}
		h.add(txn)
	}

	// Reset timer to exclude preparation time
	b.ResetTimer()

	// Test searching for a non-existent txn
	txnID := []byte{0xFF, 0xFF, 0xFF, 0xFF} // A non-existent txn

	for i := 0; i < b.N; i++ {
		h.contains(txnID)
	}
}

func TestHoldersGetTxnSlice(t *testing.T) {
	// Test empty holders
	h := newHolders()
	slice := h.getTxnSlice()
	assert.Equal(t, 0, len(slice))

	// Test with multiple holders
	txn1 := pb.WaitTxn{TxnID: []byte("1")}
	txn2 := pb.WaitTxn{TxnID: []byte("2")}
	txn3 := pb.WaitTxn{TxnID: []byte("3")}

	h.add(txn1)
	h.add(txn2)
	h.add(txn3)

	slice = h.getTxnSlice()
	assert.Equal(t, 3, len(slice))

	// Create a map to check if all txns are present
	txnMap := make(map[string]bool)
	for _, txn := range slice {
		txnMap[string(txn.TxnID)] = true
	}

	assert.True(t, txnMap["1"])
	assert.True(t, txnMap["2"])
	assert.True(t, txnMap["3"])
}

func TestHoldersReplaceMigratesTxnKey(t *testing.T) {
	h := newHolders()
	from := pb.WaitTxn{TxnID: []byte("from")}
	to := pb.WaitTxn{TxnID: []byte("to")}
	h.add(from)

	h.replace(from.TxnID, to)

	assert.False(t, h.contains(from.TxnID))
	assert.True(t, h.contains(to.TxnID))
	assert.Equal(t, []pb.WaitTxn{to}, h.getTxnSlice())
}

func BenchmarkHoldersSingleOwner(b *testing.B) {
	txn := pb.WaitTxn{TxnID: []byte("owner"), CreatedOn: "cn"}
	var live [1024]*holders
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		h := newHolders()
		h.add(txn)
		live[i%len(live)] = h
	}
	if live[0].size() != 1 {
		b.Fatal("missing owner")
	}
}

func TestHoldersInlineLifecycle(t *testing.T) {
	h := newHolders()
	a := pb.WaitTxn{TxnID: []byte("a"), CreatedOn: "first"}
	b := pb.WaitTxn{TxnID: []byte("b"), CreatedOn: "other"}
	h.add(a)
	a.CreatedOn = "updated"
	h.add(a)
	h.remove(b.TxnID)
	assert.Nil(t, h.many)
	assert.Equal(t, []pb.WaitTxn{a}, h.getTxnSlice())
	assert.Equal(t, []ownerLocalTxnKey{newOwnerLocalTxnKey(a)}, ownerLocalHolderKeys(Lock{holders: h}))

	h.add(b)
	assert.ElementsMatch(t, []pb.WaitTxn{a, b}, h.getTxnSlice())
	n := 0
	Lock{holders: h}.IterHolders(func(pb.WaitTxn) bool { n++; return false })
	assert.Equal(t, 1, n)
	b.WaiterAddress = "moved"
	h.replace(a.TxnID, b)
	assert.Equal(t, []pb.WaitTxn{b}, h.getTxnSlice())
	assert.False(t, h.contains(a.TxnID))
	h.remove(b.TxnID)
	assert.Zero(t, h.size())
	h.add(a)
	h.clear()
	assert.Equal(t, holders{}, *h)

	// An empty ID is still a holder, and nil and empty have the same map key.
	h.add(pb.WaitTxn{})
	h.add(pb.WaitTxn{TxnID: []byte{}})
	assert.Equal(t, 1, h.size())
	assert.True(t, h.contains(nil))
	h.remove(nil)
	assert.Equal(t, holders{}, *h)
	assert.Panics(t, func() { h.replace(a.TxnID, b) })
}
