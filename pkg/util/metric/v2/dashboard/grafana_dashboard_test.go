// Copyright 2023 Matrix Origin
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

package dashboard

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	grabanaDashboard "github.com/K-Phoen/grabana/dashboard"
	"github.com/stretchr/testify/require"
)

// TestCreateCloudDashboard creates a dashboard for cloud env.
func TestCreateCloudDashboard(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in short mode.")
		return
	}

	c := NewCloudDashboardCreator("http://127.0.0.1", "admin", "admin",
		"Prometheus", defaultMoFolderName)
	require.NoError(t, c.Create())
}

// TestCreateLocalDashboard creates a dashboard for local env.
func TestCreateLocalDashboard(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in short mode.")
		return
	}

	c := NewLocalDashboardCreator("http://127.0.0.1", "admin", "admin",
		localFolderName)
	require.NoError(t, c.Create())
}

// TestCreateK8SDashboard creates a dashboard for k8s env(EKS, TKE).
func TestCreateK8SDashboard(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in short mode.")
		return
	}

	c := NewK8SDashboardCreator("http://127.0.0.1", "admin", "admin",
		"Prometheus", defaultMoFolderName)
	require.NoError(t, c.Create())
}

// TestCreateCloudCtrlPlaneDashboard creates a dashboard for cloud env. (used in control-plane)
// diff TestCreateCloudDashboard, which is used in data-plane (unit).
func TestCreateCloudCtrlPlaneDashboard(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in short mode.")
		return
	}

	c := NewCloudCtrlPlaneDashboardCreator("http://127.0.0.1", "admin", "admin",
		"Prometheus", defaultMoFolderName)
	require.NoError(t, c.Create())
}

func Test_InitFrontendSQLLength(t *testing.T) {
	c := NewLocalDashboardCreator("http://127.0.0.1", "admin", "admin",
		localFolderName)
	c.initFrontendSQLLength()
}

func TestProxyConnectionDashboardSupportsRollingUpgrade(t *testing.T) {
	c := NewLocalDashboardCreator("http://127.0.0.1", "admin", "admin",
		localFolderName)
	build, err := grabanaDashboard.New("Proxy Metrics", c.initProxyConnectionRow())
	require.NoError(t, err)

	data, err := build.MarshalJSON()
	require.NoError(t, err)
	require.Contains(t, string(data), `type=~\"current|closed\"`)
}

func TestCreateDashboards(t *testing.T) {
	for _, tt := range []struct {
		name     string
		failPath string
		writes   int
	}{
		{"success", "", 14}, {"folder unavailable", "/api/folders", 0}, {"first write failed", "/api/dashboards/db", 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var folders, writes atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/api/folders":
					folders.Add(1)
				case "/api/dashboards/db":
					writes.Add(1)
				}
				if r.URL.Path == tt.failPath {
					http.Error(w, "unavailable", http.StatusServiceUnavailable)
					return
				}
				switch r.URL.Path {
				case "/api/folders":
					fmt.Fprint(w, `[{"id":42,"title":"local"}]`)
				case "/api/dashboards/db":
					var payload struct {
						FolderID  int `json:"folderId"`
						Dashboard struct{ Title string }
					}
					if err := json.NewDecoder(r.Body).Decode(&payload); err != nil || payload.FolderID != 42 || payload.Dashboard.Title == "" {
						t.Errorf("invalid dashboard request %v: %v", payload, err)
					}
					fmt.Fprint(w, `{"uid":"test"}`)
				default:
					fmt.Fprint(w, "{}")
				}
			}))
			defer server.Close()
			c := NewLocalDashboardCreator(server.URL, "", "", "local")
			err := c.Create()
			if tt.failPath == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			require.EqualValues(t, 1, folders.Load())
			require.EqualValues(t, tt.writes, writes.Load())
		})
	}
}
