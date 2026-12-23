// Copyright 2023 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package address

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAdjust(t *testing.T) {
	defaultListenAddress := "127.0.0.1:8080"
	cases := []struct {
		address       Address
		exceptAddress Address
		machineHost   string
	}{
		{
			address: Address{},
			exceptAddress: Address{
				ListenAddress:  defaultListenAddress,
				ServiceAddress: defaultListenAddress,
			},
		},
		{
			address: Address{
				ListenAddress:  "127.0.0.1:8081",
				ServiceAddress: "",
			},
			exceptAddress: Address{
				ListenAddress:  "127.0.0.1:8081",
				ServiceAddress: "127.0.0.1:8081",
			},
		},
		{
			address: Address{
				ListenAddress:  "127.0.0.1:8081",
				ServiceAddress: "abc:8081",
			},
			exceptAddress: Address{
				ListenAddress:  "127.0.0.1:8081",
				ServiceAddress: "abc:8081",
			},
		},
		{
			address: Address{
				ListenAddress:  "127.0.0.1:8081",
				ServiceAddress: "abc:8081",
			},
			exceptAddress: Address{
				ListenAddress:  "127.0.0.1:8081",
				ServiceAddress: "bcd:8081",
			},
			machineHost: "bcd",
		},
		{
			address: Address{},
			exceptAddress: Address{
				ListenAddress:  defaultListenAddress,
				ServiceAddress: "abc:8080",
			},
			machineHost: "abc",
		},
	}

	for _, c := range cases {
		c.address.Adjust(c.machineHost, defaultListenAddress)
		assert.Equal(t, c.exceptAddress, c.address)
	}
}

func TestAdjustServiceHost(t *testing.T) {
	for _, tc := range []struct {
		name, listen, service, host, want string
	}{
		{name: "hostless listener", listen: ":19998", host: "cn.example", want: "cn.example:19998"},
		{name: "bracketed listener", listen: "[::]:19998", host: "cn.example", want: "cn.example:19998"},
		{name: "explicit service address and port", listen: "0.0.0.0:19998", service: "[::1]:20001", host: "2001:db8::2", want: "[2001:db8::2]:20001"},
		{name: "bracketed IPv6 replacement", listen: "127.0.0.1:19998", host: "[2001:db8::2]", want: "[2001:db8::2]:19998"},
		{name: "scoped IPv6 replacement", listen: ":19998", host: "fe80::1%eth0", want: "[fe80::1%eth0]:19998"},
		{name: "bracketed scoped IPv6 replacement", listen: ":19998", host: "[fe80::1%eth0]", want: "[fe80::1%eth0]:19998"},
		{name: "IPv4 replacement", listen: ":19998", host: "127.0.0.2", want: "127.0.0.2:19998"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr := Address{ListenAddress: tc.listen, ServiceAddress: tc.service}
			require.NotPanics(t, func() { addr.Adjust(tc.host, "127.0.0.1:8080") })
			assert.Equal(t, tc.listen, addr.ListenAddress)
			assert.Equal(t, tc.want, addr.ServiceAddress)
		})
	}
}

func TestAdjustTransportURLFallback(t *testing.T) {
	addr := Address{ListenAddress: "tcp://127.0.0.1:19998"}
	addr.Adjust("cn.example", "127.0.0.1:8080")
	assert.Equal(t, "tcp://127.0.0.1:19998", addr.ListenAddress)
	assert.Equal(t, "cn.example://127.0.0.1:19998", addr.ServiceAddress)
}

func TestAddressManager(t *testing.T) {
	serviceAddr := "127.0.0.1"
	portBase := 59320
	m := NewAddressManager(serviceAddr, portBase)
	assert.NotNil(t, m)

	p1 := m.Register(2)
	assert.Equal(t, fmt.Sprintf("0.0.0.0:%d", p1), m.ListenAddress(2))
	assert.Equal(t, fmt.Sprintf("127.0.0.1:%d", p1), m.ServiceAddress(2))

	p2 := m.Register(1)
	assert.Equal(t, fmt.Sprintf("0.0.0.0:%d", p2), m.ListenAddress(1))
	assert.Equal(t, fmt.Sprintf("127.0.0.1:%d", p2), m.ServiceAddress(1))

	p3 := p2 + 1

	var err error
	var l net.Listener
	for {
		l, err = net.Listen("tcp4", fmt.Sprintf("0.0.0.0:%d", p3))
		if err == nil {
			break
		}
		p3++
	}
	defer func() {
		if l != nil {
			err = l.Close()
			assert.NoError(t, err)
		}
	}()
	p4 := m.Register(3)
	assert.Equal(t, fmt.Sprintf("0.0.0.0:%d", p4), m.ListenAddress(3))
	assert.Equal(t, fmt.Sprintf("127.0.0.1:%d", p4), m.ServiceAddress(3))
}

func TestPortBaseServiceAddress(t *testing.T) {
	for _, tc := range []struct {
		name, input, host string
	}{
		{name: "bare IPv6", input: "2001:db8::1", host: "2001:db8::1"},
		{name: "scoped IPv6", input: "fe80::1%eth0", host: "fe80::1%eth0"},
		{name: "bracketed IPv6", input: "[::1]", host: "::1"},
		{name: "DNS", input: "cn.example", host: "cn.example"},
		{name: "IPv4", input: "127.0.0.1", host: "127.0.0.1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manager := NewAddressManager(tc.input, 59320)
			port := manager.Register(1)
			assert.Equal(t, port, manager.Register(1))
			portText := strconv.Itoa(port)
			endpoint := manager.ServiceAddress(1)
			assert.Equal(t, net.JoinHostPort(tc.host, portText), endpoint)
			host, servicePort, err := net.SplitHostPort(endpoint)
			require.NoError(t, err)
			assert.Equal(t, tc.host, host)
			assert.Equal(t, portText, servicePort)
			assert.Equal(t, "0.0.0.0:"+portText, manager.ListenAddress(1))

			secondPort := manager.Register(2)
			assert.NotEqual(t, port, secondPort)
			secondEndpoint := manager.ServiceAddress(2)
			assert.Equal(t, net.JoinHostPort(tc.host, strconv.Itoa(secondPort)), secondEndpoint)
			secondHost, secondServicePort, err := net.SplitHostPort(secondEndpoint)
			require.NoError(t, err)
			assert.Equal(t, tc.host, secondHost)
			assert.Equal(t, strconv.Itoa(secondPort), secondServicePort)
		})
	}
}

func TestAddressManagerUnregisteredSlot(t *testing.T) {
	manager := NewAddressManager("127.0.0.1", 59320)
	assert.PanicsWithValue(t, "slot 7 has not been registered yet", func() { manager.ServiceAddress(7) })
	assert.PanicsWithValue(t, "slot 7 has not been registered yet", func() { manager.ListenAddress(7) })

	zeroPortBase := NewAddressManager("127.0.0.1", 0)
	assert.Zero(t, zeroPortBase.Register(7))
	assert.PanicsWithValue(t, "slot 7 has not been registered yet", func() { zeroPortBase.ServiceAddress(7) })
}

func TestRemoteAddressAvail(t *testing.T) {
	temp := os.TempDir()
	remoteAddr := fmt.Sprintf("%s/%d.sock", temp, time.Now().Nanosecond())
	assert.NoError(t, os.RemoveAll(remoteAddr))
	timeout := time.Millisecond * 500
	assert.False(t, RemoteAddressAvail("unix", remoteAddr, timeout))

	l, err := net.Listen("unix", remoteAddr)
	assert.NoError(t, err)
	assert.NotNil(t, l)
	defer l.Close()
	assert.True(t, RemoteAddressAvail("unix", remoteAddr, timeout))
}
