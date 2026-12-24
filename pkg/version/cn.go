// Copyright 2021 Matrix Origin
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

package version

import (
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"runtime"
	"sync"
)

// CNCompatibilityID is the identity advertised in the CN heartbeat and
// compared when placing work. Two empty linker stamps do not establish that
// the binaries interpret the same plan (for example, exact string ranges).
// Leave the SQL and backup build metadata unchanged.
func CNCompatibilityID() string {
	if CommitID != "" {
		return CommitID
	}
	return unstampedCNID()
}

var unstampedCNID = sync.OnceValue(func() string {
	path, err := os.Executable()
	if runtime.GOOS == "linux" {
		// The pathname may have been replaced during a rolling upgrade.
		path, err = "/proc/self/exe", nil
	}
	if err == nil {
		if f, err := os.Open(path); err == nil {
			defer f.Close()
			digest := sha256.New()
			if _, err := io.Copy(digest, f); err == nil {
				return fmt.Sprintf("binary-%x", digest.Sum(nil))
			}
		}
	}
	// No readable image: allow colocated CNs, never match another process.
	return "local-" + rand.Text()
})
