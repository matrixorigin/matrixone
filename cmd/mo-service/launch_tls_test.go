// Copyright 2027 Matrix Origin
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

package main

import (
	"crypto/tls"
	"crypto/x509"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/stretchr/testify/require"
)

// TestLaunchTLSCertificates checks that the files of etc/launch-tls/gen-certs.sh are
// what the configs next to it need.
func TestLaunchTLSCertificates(t *testing.T) {
	if _, err := exec.LookPath("openssl"); err != nil {
		t.Skip("openssl is not installed")
	}
	launchDir := filepath.Join("..", "..", "etc", "launch-tls")
	dir := filepath.Join(t.TempDir(), "certs")
	generate := func() (string, error) {
		out, err := exec.CommandContext(t.Context(), "bash", filepath.Join(launchDir, "gen-certs.sh"), dir).CombinedOutput()
		return string(out), err
	}
	read := func(name string) []byte {
		data, err := os.ReadFile(filepath.Join(dir, name))
		require.NoError(t, err)
		return data
	}
	out, err := generate()
	require.NoError(t, err, out)

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	// The key of the CA must not stay.
	require.ElementsMatch(t, []string{"ca.crt", "log.crt", "log.key", "tn.crt", "tn.key", "cn.crt", "cn.key"}, names)

	pool := x509.NewCertPool()
	require.True(t, pool.AppendCertsFromPEM(read("ca.crt")))
	for _, role := range []string{"log", "tn", "cn"} {
		cfg := NewConfig()
		require.NoError(t, parseConfigFromFile(filepath.Join(launchDir, role+".toml"), cfg))
		var security morpc.SecurityConfig
		switch role {
		case "log":
			security = cfg.LogService.Security
		case "tn":
			security = cfg.getTNServiceConfig().Security
		case "cn":
			security = cfg.CN.Security
		}
		const certs = "./etc/launch-tls/certs/"
		require.Equal(t, morpc.SecurityConfig{
			CAFile: certs + "ca.crt", CertFile: certs + role + ".crt", KeyFile: certs + role + ".key",
		}, security)

		info, err := os.Stat(filepath.Join(dir, role+".key"))
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0600), info.Mode().Perm())
		pair, err := tls.X509KeyPair(read(role+".crt"), read(role+".key"))
		require.NoError(t, err)
		for _, usage := range []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth} {
			_, err = pair.Leaf.Verify(x509.VerifyOptions{
				DNSName: role + ".matrixone.internal", Roots: pool, KeyUsages: []x509.ExtKeyUsage{usage},
			})
			require.NoError(t, err)
		}
	}

	// Good files stay, and an incomplete set is replaced as a whole.
	ca := read("ca.crt")
	out, err = generate()
	require.NoError(t, err, out)
	require.Equal(t, ca, read("ca.crt"))
	require.NoError(t, os.Remove(filepath.Join(dir, "tn.crt")))
	out, err = generate()
	require.NoError(t, err, out)
	require.NotEqual(t, ca, read("ca.crt"))
	read("tn.crt")

	// A directory with other files is never deleted.
	require.NoError(t, os.Remove(filepath.Join(dir, "tn.crt")))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "notes"), nil, 0600))
	out, err = generate()
	require.Error(t, err, out)
	read("notes")
}
