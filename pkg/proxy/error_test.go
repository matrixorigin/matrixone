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

package proxy

import (
	"errors"
	"net"
	"syscall"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/stretchr/testify/require"
)

func TestErrorCode_String(t *testing.T) {
	c := codeNone
	require.NotEqual(t, "", c.String())
	c = codeAuthFailed
	require.NotEqual(t, "", c.String())
	c = codeClientDisconnect
	require.NotEqual(t, "", c.String())
	c = codeServerDisconnect
	require.NotEqual(t, "", c.String())
	c = codeServerUnavailable
	require.Equal(t, "Server unavailable", c.String())
}

func TestErrorCode_WithCode(t *testing.T) {
	c := withCode(nil, codeNone)
	require.Nil(t, c)
	c = withCode(moerr.NewInternalErrorNoCtx("error1"), codeNone)
	require.Equal(t, "internal error: error1", c.Error())
	c = withCode(moerr.NewInternalErrorNoCtx("error2"), codeAuthFailed)
	require.Equal(t, "Auth failed: internal error: error2", c.Error())
	c = withCode(moerr.NewInternalErrorNoCtx("error3"), codeClientDisconnect)
	require.Equal(t, "Client disconnect: internal error: error3", c.Error())
	c = withCode(moerr.NewInternalErrorNoCtx("error4"), codeServerDisconnect)
	require.Equal(t, "Server disconnect: internal error: error4", c.Error())
	c = withCode(moerr.NewInternalErrorNoCtx("error5"), codeServerUnavailable)
	require.Equal(t, "Server unavailable: internal error: error5", c.Error())
}

func TestClientNotifiedErrAndCounterSet(t *testing.T) {
	require.Nil(t, markClientNotified(nil))
	require.False(t, isClientNotified(nil))

	base := withCode(moerr.NewStreamClosedNoCtx(), codeServerUnavailable)
	notified := markClientNotified(base)
	require.True(t, isClientNotified(notified))
	require.Same(t, notified, markClientNotified(notified))
	require.Equal(t, codeServerUnavailable, getErrorCode(notified))

	cs := newCounterSet()
	cs.updateWithErr(notified)
	require.Equal(t, int64(1), cs.serverUnavailable.Load())
	require.Equal(t, int64(0), cs.authFailed.Load())

	endErr := markClientNotified(net.ErrClosed)
	require.True(t, isClientNotified(endErr))
	require.True(t, isConnEndErr(endErr))
}

func TestRetryableError(t *testing.T) {
	e := newConnectErr(nil)
	require.True(t, isRetryableErr(e))

	e = newConnectErr(moerr.NewInternalErrorNoCtx("e"))
	require.Equal(t, e.Error(), "internal error: e")
}

func TestTimeoutError(t *testing.T) {
	// Regular connect error should not be timeout error
	e := newConnectErr(moerr.NewInternalErrorNoCtx("connection failed"))
	require.True(t, isRetryableErr(e))
	require.False(t, isTimeoutErr(e))

	// Timeout connect error should be both retryable and timeout
	te := newTimeoutConnectErr(moerr.NewInternalErrorNoCtx("handshake timeout"))
	require.True(t, isRetryableErr(te))
	require.True(t, isTimeoutErr(te))

	// Non-connect error should not be timeout error
	require.False(t, isTimeoutErr(moerr.NewInternalErrorNoCtx("other error")))
}

func TestErrWithCodeUnwrap(t *testing.T) {
	err := withCode(net.ErrClosed, codeClientDisconnect)
	require.True(t, errors.Is(err, net.ErrClosed))
	require.True(t, isConnEndErr(err))

	err = withCode(syscall.ECONNRESET, codeClientDisconnect)
	require.True(t, errors.Is(err, syscall.ECONNRESET))
	require.True(t, isConnEndErr(err))
}
