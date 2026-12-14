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

package goettyutil

import (
	"context"
	"net"
	"net/url"
	"strings"
)

// Listen reserves an address with the same defaults as Goetty NewApplication.
func Listen(address string) (net.Listener, error) {
	network, listenAddress, err := parseListenAddress(address)
	if err != nil {
		return nil, err
	}
	listenConfig := &net.ListenConfig{Control: listenControl}
	return listenConfig.Listen(context.Background(), network, listenAddress)
}

// parseListenAddress mirrors the pinned Goetty application address
// contract so callers that own their listeners keep the
// accepted tcp:// or unix:// configuration forms.
func parseListenAddress(address string) (string, string, error) {
	if !strings.Contains(address, "//") {
		return "tcp4", address, nil
	}
	u, err := url.Parse(address)
	if err != nil {
		return "", "", err
	}
	if strings.EqualFold(u.Scheme, "unix") {
		return u.Scheme, u.Path, nil
	}
	return u.Scheme, u.Host, nil
}
