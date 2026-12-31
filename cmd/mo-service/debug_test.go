// Copyright 2024 Matrix Origin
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
	"context"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

func setProfileFS(t *testing.T, fs fileservice.FileService) {
	t.Helper()
	previous := globalEtlFS
	t.Cleanup(func() {
		globalEtlFS = previous
		fs.Close(context.Background())
	})
	globalEtlFS = fs
}

func Test_saveProfile(t *testing.T) {
	fs, err := fileservice.NewLocalETLFS(defines.ETLFileServiceName, t.TempDir())
	require.NoError(t, err)
	setProfileFS(t, fs)
	saveCpuProfile(t.Context(), time.Second)
	saveProfiles(t.Context())
}

func Test_saveProfile2(t *testing.T) {
	fs, err := fileservice.NewMemoryFS("memory", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	setProfileFS(t, fs)
	saveCpuProfile(t.Context(), time.Second)
}

func Test_saveProfile3(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	saveProfilesLoop(ctx, time.Second)
}

func Test_saveProfile4(t *testing.T) {
	setProfileFS(t, testutil.NewFS(t))
	path := saveProfileWithType(t.Context(), "cpu", func(writer io.Writer) error {
		return context.DeadlineExceeded
	})
	require.Empty(t, path)
}

func Test_saveMallocProfile5(t *testing.T) {
	setProfileFS(t, testutil.NewFS(t))
	require.NotEmpty(t, saveProfileWithType(t.Context(), "malloc", malloc.WriteProfileData))
}
