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

package python

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/xcall/remote/protocol"
)

var testGroupExpiries = struct {
	sync.Mutex
	byLabel map[string]time.Time
}{byLabel: make(map[string]time.Time)}

// testGroupID is a valid, unexpired execution group id derived from label. Calls
// with the same label return the same id. Its lifetime starts with the first
// call: the tests of this package can take longer than one lifetime.
func testGroupID(label string) string {
	if strings.HasPrefix(label, "py1/") {
		return label
	}
	testGroupExpiries.Lock()
	defer testGroupExpiries.Unlock()
	now := time.Now()
	expiry, ok := testGroupExpiries.byLabel[label]
	if !ok || !now.Before(expiry) {
		expiry = now.Add(protocol.GroupIdentityLifetime)
		testGroupExpiries.byLabel[label] = expiry
	}
	return fmt.Sprintf("py1/%d/%s", expiry.UnixMilli(), uuid.NewSHA1(uuid.Nil, []byte(label)))
}

// The tests that run late in this package must not get an id that expired since
// the first ones ran.
func TestGroupIDOutlivesTheTestBinary(t *testing.T) {
	const label = "outlives-the-test-binary"
	id := testGroupID(label)
	require.Equal(t, id, testGroupID(label))

	testGroupExpiries.Lock()
	testGroupExpiries.byLabel[label] = time.Now().Add(-time.Second)
	testGroupExpiries.Unlock()
	renewed := testGroupID(label)
	require.Equal(t, strings.Split(id, "/")[2], strings.Split(renewed, "/")[2], "the label decides the nonce")
	expiry, err := strconv.ParseInt(strings.Split(renewed, "/")[1], 10, 64)
	require.NoError(t, err)
	require.Greater(t, time.Until(time.UnixMilli(expiry)), protocol.GroupIdentityLifetime/2)
}
