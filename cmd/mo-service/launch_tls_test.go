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
}

// TestLaunchTLSCertificatesKeepOtherData checks that gen-certs.sh fails and changes
// nothing if the target is not a directory with only its own files.
func TestLaunchTLSCertificatesKeepOtherData(t *testing.T) {
	if _, err := exec.LookPath("openssl"); err != nil {
		t.Skip("openssl is not installed")
	}
	script := filepath.Join("..", "..", "etc", "launch-tls", "gen-certs.sh")
	write := func(t *testing.T, elem ...string) {
		file := filepath.Join(elem...)
		require.NoError(t, os.MkdirAll(filepath.Dir(file), 0700))
		require.NoError(t, os.WriteFile(file, []byte("keep"), 0600))
	}
	// snapshot returns the mode and the data of everything in a directory.
	snapshot := func(t *testing.T, root string) map[string]string {
		entries := make(map[string]string)
		require.NoError(t, filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
			if os.IsPermission(err) {
				return nil // the unreadable directory, its mode is already in entries
			}
			if err != nil {
				return err
			}
			info, err := entry.Info()
			if err != nil {
				return err
			}
			var data []byte
			if info.Mode().IsRegular() {
				if data, err = os.ReadFile(path); err != nil {
					return err
				}
			}
			entries[path] = info.Mode().String() + " " + string(data)
			return nil
		}))
		return entries
	}
	for _, c := range []struct {
		name string
		// setup creates the target and returns the file that must stay.
		setup  func(t *testing.T, target string) string
		suffix string
		reason string
	}{
		{"file", func(t *testing.T, target string) string {
			write(t, target)
			return target
		}, "", "it is not a directory"},
		{"link to a directory", func(t *testing.T, target string) string {
			write(t, target+"-real", "ca.crt")
			require.NoError(t, os.Symlink(target+"-real", target))
			return filepath.Join(target, "ca.crt")
		}, "", "it is not a directory"},
		{"link with a slash", func(t *testing.T, target string) string {
			write(t, target+"-real", "ca.crt")
			require.NoError(t, os.Symlink(target+"-real", target))
			return filepath.Join(target, "ca.crt")
		}, "/", "it is not a directory"},
		{"other file", func(t *testing.T, target string) string {
			write(t, target, "ca.crt")
			write(t, target, "my notes")
			return filepath.Join(target, "my notes")
		}, "", "it has another file, my notes"},
		{"hidden file", func(t *testing.T, target string) string {
			write(t, target, ".notes")
			return filepath.Join(target, ".notes")
		}, "", "it has another file, .notes"},
		{"two names in one", func(t *testing.T, target string) string {
			write(t, target, "ca.crt")
			write(t, target, "log.crt log.key")
			return filepath.Join(target, "log.crt log.key")
		}, "", "it has another file, log.crt log.key"},
		{"two names in two lines", func(t *testing.T, target string) string {
			write(t, target, "log.crt")
			write(t, target, "log.key")
			write(t, target, "log.crt\nlog.key")
			return filepath.Join(target, "log.crt\nlog.key")
		}, "", "it has another file, log.crt\nlog.key"},
		{"newline", func(t *testing.T, target string) string {
			write(t, target, "\n")
			return filepath.Join(target, "\n")
		}, "", "it has another file, \n"},
		{"pattern", func(t *testing.T, target string) string {
			write(t, target, "ca.crt")
			write(t, target, "*")
			return filepath.Join(target, "*")
		}, "", "it has another file, *"},
		{"directory with the name of a certificate", func(t *testing.T, target string) string {
			write(t, target, "ca.crt", "notes")
			return filepath.Join(target, "ca.crt", "notes")
		}, "", "ca.crt is not a regular file"},
		{"unreadable directory", func(t *testing.T, target string) string {
			if os.Geteuid() == 0 {
				t.Skip("root can read every directory")
			}
			write(t, target, "notes")
			require.NoError(t, os.Chmod(target, 0300))
			t.Cleanup(func() { require.NoError(t, os.Chmod(target, 0700)) })
			return filepath.Join(target, "notes")
		}, "", "it cannot be read"},
	} {
		t.Run(c.name, func(t *testing.T) {
			parent := t.TempDir()
			target := filepath.Join(parent, "certs")
			kept := c.setup(t, target)
			before := snapshot(t, parent)
			out, err := exec.CommandContext(t.Context(), "bash", script, target+c.suffix).CombinedOutput()
			require.Error(t, err)
			require.Contains(t, string(out), c.reason)
			data, err := os.ReadFile(kept)
			require.NoError(t, err)
			require.Equal(t, "keep", string(data))
			// Nothing changed, and no temporary directory with keys stays behind.
			require.Equal(t, before, snapshot(t, parent))
		})
	}
}
