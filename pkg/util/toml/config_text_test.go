// Copyright 2026 Matrix Origin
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

package toml

import (
	"testing"
	"time"

	tp "github.com/BurntSushi/toml"
	"github.com/stretchr/testify/require"
)

func TestDurationConfigText(t *testing.T) {
	var cfg struct {
		Timeout  Duration `toml:"timeout"`
		Interval Duration `toml:"interval"`
	}
	const input = `
		timeout = "1m2.5s"
		interval = "250us"
	`
	require.NoError(t, tp.Unmarshal([]byte(input), &cfg))
	require.Equal(t, time.Minute+2500*time.Millisecond, cfg.Timeout.Duration)
	require.Equal(t, 250*time.Microsecond, cfg.Interval.Duration)

	require.Error(t, tp.Unmarshal([]byte(`timeout = "30"`), &cfg))
}

func TestByteSizeConfigText(t *testing.T) {
	var cfg struct {
		Limit ByteSize `toml:"limit"`
	}
	const want ByteSize = 1536 << 20
	require.NoError(t, tp.Unmarshal([]byte(`limit = "1.5GiB"`), &cfg))
	require.Equal(t, want, cfg.Limit)

	require.Error(t, tp.Unmarshal([]byte(`limit = "2GBs"`), &cfg))
	require.Equal(t, want, cfg.Limit)
}
