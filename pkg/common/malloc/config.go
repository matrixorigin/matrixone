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

package malloc

import (
	"sync"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/logutil"
	"go.uber.org/zap"
)

type Config struct {
	// !! REMEMBER TO CHANGE patchConfig WHEN ADDING FIELDS

	// Allocator controls which allocator to use
	Allocator *string `toml:"allocator"`

	// CheckFraction controls the fraction of checked deallocations
	// On average, 1 / fraction of deallocations will be checked for double free or missing free
	CheckFraction *uint32 `toml:"check-fraction"`

	// FullStackFraction controls the fraction of full stack collecting in profile sampling
	// On average, 1 / fraction of allocations will be sampled with full stack information
	FullStackFraction *uint32 `toml:"full-stack-fraction"`

	// EnableMetrics indicates whether to expose metrics to prometheus
	EnableMetrics *bool `toml:"enable-metrics"`

	HashmapSoftLimit *uint64 `toml:"hashmap-soft-limit"`
	HashmapHardLimit *uint64 `toml:"hashmap-hard-limit"`

	// MpoolProfiling enables per-allocation stack tracking for off-heap
	// mpool allocations. Tracked allocations appear in the malloc profiler.
	MpoolProfiling *bool `toml:"mpool-profiling"`

	// MpoolFullStackFraction captures a full stack for roughly 1/N ordinary
	// profiled MPool allocations. Unattributed allocations still count in
	// "| stack omitted |". Unset, 0 and 1 select full attribution.
	MpoolFullStackFraction *uint32 `toml:"mpool-full-stack-fraction"`
}

// Publish configuration and its hot-path sampling decision together.
type configSnapshot struct {
	Config
	mpoolStackFraction uint32 // zero when MPool profiling is off
}

func snapshot(config Config) *configSnapshot {
	s := &configSnapshot{Config: config}
	if config.MpoolProfiling != nil && *config.MpoolProfiling {
		s.mpoolStackFraction = 1
		if n := config.MpoolFullStackFraction; n != nil && *n > 1 {
			s.mpoolStackFraction = *n
		}
	}
	return s
}

var configMu sync.Mutex

var defaultConfig = func() *atomic.Pointer[configSnapshot] {
	ret := new(atomic.Pointer[configSnapshot])

	// default config
	ret.Store(snapshot(Config{
		CheckFraction:     ptrTo(uint32(4096)),
		EnableMetrics:     ptrTo(true),
		FullStackFraction: ptrTo(uint32(10)),
		HashmapSoftLimit:  ptrTo(uint64(48 * (1 << 30))),
		HashmapHardLimit:  ptrTo(uint64(64 * (1 << 30))),
	}))

	return ret
}()

var mpoolProfilingHandler atomic.Pointer[func(bool)]

// SetMpoolProfilingHandler registers an observer of explicit MpoolProfiling
// patches via SetDefaultConfig. Concurrent callers may notify concurrently.
// The current sampling policy is available through MpoolProfileFraction.
func SetMpoolProfilingHandler(fn func(bool)) {
	mpoolProfilingHandler.Store(&fn)
}

func patchConfig(config Config, delta Config) Config {
	if delta.CheckFraction != nil {
		config.CheckFraction = delta.CheckFraction
		logutil.Info("malloc set config", zap.Any("CheckFraction", *delta.CheckFraction))
	}
	if delta.EnableMetrics != nil {
		config.EnableMetrics = delta.EnableMetrics
		logutil.Info("malloc set config", zap.Any("EnableMetrics", *delta.EnableMetrics))
	}
	if delta.FullStackFraction != nil {
		config.FullStackFraction = delta.FullStackFraction
		logutil.Info("malloc set config", zap.Any("FullStackFraction", *delta.FullStackFraction))
	}
	if delta.Allocator != nil {
		config.Allocator = delta.Allocator
		logutil.Info("malloc set config", zap.Any("Allocator", *delta.Allocator))
	}
	if delta.HashmapSoftLimit != nil {
		config.HashmapSoftLimit = delta.HashmapSoftLimit
		logutil.Info("malloc set config", zap.Any("HashmapSoftLimit", *delta.HashmapSoftLimit))
	}
	if delta.HashmapHardLimit != nil {
		config.HashmapHardLimit = delta.HashmapHardLimit
		logutil.Info("malloc set config", zap.Any("HashmapHardLimit", *delta.HashmapHardLimit))
	}
	if delta.MpoolProfiling != nil {
		config.MpoolProfiling = delta.MpoolProfiling
		logutil.Info("malloc set config", zap.Any("MpoolProfiling", *delta.MpoolProfiling))
	}
	if delta.MpoolFullStackFraction != nil {
		config.MpoolFullStackFraction = delta.MpoolFullStackFraction
	}
	return config
}

// updateDefaultConfig serializes partial updates and publishes a single
// snapshot. User callbacks run outside the critical section.
func updateDefaultConfig(delta Config) {
	configMu.Lock()
	config := patchConfig(GetDefaultConfig(), delta)
	defaultConfig.Store(snapshot(config))
	configMu.Unlock()
}

// SetMpoolProfilingEnabled is the direct MPool enable/disable operation.
// It retains the configured fraction and does not notify patch observers.
func SetMpoolProfilingEnabled(enabled bool) {
	updateDefaultConfig(Config{MpoolProfiling: &enabled})
}

func SetDefaultConfig(delta Config) {
	updateDefaultConfig(delta)
	if delta.MpoolProfiling != nil {
		if fn := mpoolProfilingHandler.Load(); fn != nil {
			(*fn)(*delta.MpoolProfiling)
		}
	}
	logutil.Info("malloc: set default config", zap.Any("config", delta))
}

func GetDefaultConfig() Config {
	return defaultConfig.Load().Config
}

// MpoolProfileFraction returns zero when profiling is off, otherwise the
// denominator for full-stack attribution on new ordinary MPool allocations.
func MpoolProfileFraction() uint32 {
	return defaultConfig.Load().mpoolStackFraction
}

// WithTempDefaultConfig scopes a whole-process override. Callers must
// isolate its scope from unrelated config writers.
func WithTempDefaultConfig(config Config, fn func()) {
	configMu.Lock()
	old := defaultConfig.Swap(snapshot(config))
	configMu.Unlock()
	defer func() {
		configMu.Lock()
		defaultConfig.Store(old)
		configMu.Unlock()
	}()
	fn()
}
