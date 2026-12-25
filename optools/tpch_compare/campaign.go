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

package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
)

type Campaign struct {
	Version        int               `json:"version"`
	Root           string            `json:"root"`
	Mode           string            `json:"mode"` // full, warm, or sf1-smoke
	Datasets       map[string]string `json:"datasets"`
	MOSource       string            `json:"mo_source"`
	MOBinary       string            `json:"mo_binary"`
	MORevision     string            `json:"mo_revision"`
	MOBuild        string            `json:"mo_build"`
	CPUs           []int             `json:"application_cpus"`
	ControllerCPUs []int             `json:"controller_cpus"`
	MemoryBytes    int64             `json:"memory_bytes"`
	DiskBytes      int64             `json:"disk_bytes_per_engine"`
	ReserveBytes   int64             `json:"disk_reserve_bytes"`
	ProfileBytes   int64             `json:"profile_quota_bytes"`
	PortBase       int               `json:"port_base"`
	Seed           uint64            `json:"seed"`
	ExclusiveHost  bool              `json:"exclusive_host"`
	// MOCacheBytes is MO's in-memory file cache at the full MemoryBytes budget;
	// trials with a smaller budget get a proportional share. Zero keeps the
	// launch template's setting.
	MOCacheBytes int64 `json:"mo_cache_bytes,omitempty"`
	// HugeFreeBytes, when positive, makes the controller prepare the host before
	// every query arm until this much memory is free in blocks of a huge page or more.
	HugeFreeBytes int64 `json:"huge_free_bytes,omitempty"`
	// DiscardResults leaves scored results unread by the worker.
	DiscardResults bool `json:"discard_results,omitempty"`
	// MOHugePages turns on MO's enable_huge_pages session variable.
	MOHugePages bool `json:"mo_huge_pages,omitempty"`
	// MOAutoSpill keeps MO's automatic aggregation spill decision instead of the
	// fixed 2 GiB threshold, which can write to storage while memory is free.
	MOAutoSpill bool `json:"mo_auto_spill,omitempty"`
	// RefreshMOStatistics repeats ANALYZE TABLE in warm trials after MO starts,
	// because MO keeps those results in memory only. DuckDB persists its own.
	RefreshMOStatistics bool `json:"refresh_mo_statistics,omitempty"`
	// WarmPairs is the number of paired starts of the warm experiment, and
	// WarmRepetitions the number of scored passes in each. Zero means 10 and 1.
	WarmPairs       int `json:"warm_pairs,omitempty"`
	WarmRepetitions int `json:"warm_repetitions,omitempty"`
	// WarmupPasses is the number of complete unscored passes before a warm window;
	// zero means one.
	WarmupPasses int `json:"warmup_passes,omitempty"`
	// ConsecutiveRuns runs each query WarmRepetitions+1 times in a row in place of
	// complete passes: the first run is reported alone, and no warm-up precedes it.
	ConsecutiveRuns bool `json:"consecutive_runs,omitempty"`
	// RequireNoReads rejects a warm window that read anything from storage.
	RequireNoReads bool `json:"require_no_reads,omitempty"`
	// IdleHostPercent, when positive, delays every query arm until the whole host
	// used at most this share of its CPU time for 30 seconds.
	IdleHostPercent float64 `json:"idle_host_percent,omitempty"`
	// SettleBackground waits for background work to end after loading and before
	// every scored window, and pauses MO's automatic merges in query arms.
	SettleBackground bool `json:"settle_background,omitempty"`
	// MergeWaitMinutes is the longest time that MO keeps running after loading to
	// finish its timer-driven merges once, before any measurement.
	MergeWaitMinutes int `json:"merge_wait_minutes,omitempty"`
	// ReuseData names, per engine, the root of an earlier campaign whose loaded
	// data this one measures in place instead of loading again.
	ReuseData map[string]string `json:"reuse_data,omitempty"`
	// DeliveredQueries are repeated on MO after the scored window as plain
	// queries, whose results are encoded and sent, to bound what PERFORM leaves out.
	DeliveredQueries []int `json:"delivered_queries,omitempty"`
	// AllowMultipleL3 admits application CPUs that do not share one L3 cache.
	AllowMultipleL3 bool `json:"allow_multiple_l3,omitempty"`
}

const (
	minMemoryBytes = 4 << 30
	maxCPUs        = 1024
)

// moCacheBytes scales the configured cache with the trial's memory budget.
func (c Campaign) moCacheBytes(t Trial) int64 {
	return (t.MemoryBytes >> 20) * (c.MOCacheBytes >> 20) / (c.MemoryBytes >> 20) << 20
}

// scales lists the scale factors in order. The warm mode runs those with a
// dataset; the other modes have a fixed set.
func (c Campaign) scales() []string {
	switch c.Mode {
	case "sf1-smoke":
		return []string{"1"}
	case "warm":
		return slices.DeleteFunc([]string{"1", "10", "100"}, func(sf string) bool { return c.Datasets[sf] == "" })
	default:
		return []string{"1", "10", "100"}
	}
}

// forbidsReads selects the trials whose data must stay in memory. Trials with a
// reduced budget may spill, and the process trials start without warmed data.
func (c Campaign) forbidsReads(t Trial) bool {
	return c.RequireNoReads && t.MemoryBytes == c.MemoryBytes && slices.Contains([]string{"smoke", "warm", "cpu", "concurrency"}, t.Experiment)
}

func (c Campaign) validate() error {
	if c.Version != formatVersion || !filepath.IsAbs(c.Root) || !filepath.IsAbs(c.MOSource) || !filepath.IsAbs(c.MOBinary) || c.MORevision == "" || c.MOBuild == "" {
		return errors.New("campaign needs absolute paths and explicit MO source/build identity")
	}
	if c.Mode != "full" && c.Mode != "warm" && c.Mode != "sf1-smoke" {
		return errors.New("mode must be full, warm, or sf1-smoke")
	}
	if len(c.CPUs) == 0 || len(c.CPUs) > maxCPUs || len(c.ControllerCPUs) == 0 || c.MemoryBytes < minMemoryBytes || c.MemoryBytes%(1<<30) != 0 || c.DiskBytes <= 0 || c.ReserveBytes < 8<<30 || c.ProfileBytes <= 0 || c.PortBase < 10000 || c.PortBase > 64000 {
		return errors.New("invalid frozen resource envelope")
	}
	if c.MOCacheBytes < 0 || c.MOCacheBytes%(1<<20) != 0 || c.MOCacheBytes > c.MemoryBytes/4*3 {
		return errors.New("MO cache must be whole MiB and leave a quarter of the memory budget for execution")
	}
	if c.WarmPairs < 0 || c.WarmPairs > 100 || c.WarmRepetitions < 0 || c.WarmRepetitions > 100 {
		return errors.New("warm pairs and repetitions must be between 0 and 100")
	}
	if c.WarmupPasses < 0 || c.WarmupPasses > 5 {
		return errors.New("warm-up passes must be between 0 and 5")
	}
	if c.IdleHostPercent < 0 || c.IdleHostPercent > 100 {
		return errors.New("idle host threshold must be a percentage")
	}
	if c.HugeFreeBytes < 0 || c.HugeFreeBytes > c.MemoryBytes {
		return errors.New("prepared free memory must be within the memory budget")
	}
	if c.ConsecutiveRuns && (c.Mode != "warm" || c.WarmRepetitions < 1 || c.WarmupPasses != 0) {
		return errors.New("consecutive runs need warm mode, warm repetitions and no warm-up passes")
	}
	if c.MergeWaitMinutes < 0 || c.MergeWaitMinutes > 180 {
		return errors.New("merge wait must be between 0 and 180 minutes")
	}
	for engine, root := range c.ReuseData {
		if c.Mode != "warm" || (engine != "mo" && engine != "duckdb") || !filepath.IsAbs(root) || root == c.Root {
			return errors.New("reused data needs warm mode, a known engine and the absolute root of another campaign")
		}
	}
	for _, q := range c.DeliveredQueries {
		if !c.DiscardResults || q < 1 || q > 22 {
			return errors.New("delivered queries must be TPC-H queries of a campaign that discards results")
		}
	}
	seen := map[int]bool{}
	for _, list := range [][]int{c.CPUs, c.ControllerCPUs} {
		for _, cpu := range list {
			if cpu < 0 || cpu > 4095 || seen[cpu] {
				return errors.New("CPU sets must be nonempty and disjoint")
			}
			seen[cpu] = true
		}
	}
	if !c.ExclusiveHost {
		return errors.New("an exclusive benchmark window must be declared before admission")
	}
	needed := c.scales()
	if len(needed) == 0 || len(c.Datasets) != len(needed) {
		return errors.New("dataset selection differs from declared campaign mode")
	}
	for _, sf := range needed {
		path, ok := c.Datasets[sf]
		if !ok || !filepath.IsAbs(path) {
			return fmt.Errorf("SF%s prepared dataset is required", sf)
		}
	}
	return nil
}

type Trial struct {
	ID          string   `json:"id"`
	Experiment  string   `json:"experiment"`
	Scale       string   `json:"scale"`
	Cores       int      `json:"cores"`
	MemoryBytes int64    `json:"memory_bytes"`
	Clients     int      `json:"clients"`
	Block       int      `json:"block"`
	Queries     []int    `json:"queries"`
	Arms        []string `json:"arms"`
	// Repetitions counts scored passes in one start; zero means one.
	Repetitions int `json:"repetitions,omitempty"`
}

func allQueries() []int {
	out := make([]int, 22)
	for i := range out {
		out[i] = i + 1
	}
	return out
}

func schedule(c Campaign) []Trial {
	rng := rand.New(rand.NewPCG(c.Seed, c.Seed^0x9e3779b97f4a7c15))
	var out []Trial
	add := func(experiment, sf string, cores int, memory int64, clients, reps int, queries []int) {
		order := make([]bool, reps)
		for i := range order {
			order[i] = i%2 == 0
		}
		rng.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
		for block, moFirst := range order {
			arms := []string{"mo", "duckdb"}
			if !moFirst {
				slices.Reverse(arms)
			}
			id := fmt.Sprintf("%s-sf%s-c%d-m%d-n%d-b%02d", experiment, sf, cores, memory>>30, clients, block)
			if len(queries) == 1 {
				id += fmt.Sprintf("-q%02d", queries[0])
			}
			out = append(out, Trial{ID: id, Experiment: experiment, Scale: sf, Cores: cores, MemoryBytes: memory, Clients: clients, Block: block, Queries: append([]int(nil), queries...), Arms: arms})
		}
	}
	if c.Mode == "sf1-smoke" {
		add("smoke", "1", len(c.CPUs), c.MemoryBytes, 1, 1, allQueries())
		return out
	}
	pairs := c.WarmPairs
	if pairs == 0 {
		pairs = 10
	}
	for _, sf := range c.scales() {
		add("warm", sf, len(c.CPUs), c.MemoryBytes, 1, pairs, allQueries())
	}
	for i := range out {
		out[i].Repetitions = c.WarmRepetitions
	}
	if c.Mode == "warm" {
		return out
	}
	for _, cores := range []int{1, 2, 4} {
		if cores >= len(c.CPUs) {
			break // The warm experiment already covers the full CPU set.
		}
		add("cpu", "10", cores, c.MemoryBytes, 1, 5, allQueries())
	}
	var pressure []int64
	for _, memory := range []int64{8 << 30, 16 << 30, 32 << 30} {
		if memory < c.MemoryBytes {
			pressure = append(pressure, memory)
		}
	}
	for _, memory := range pressure {
		add("memory", "100", len(c.CPUs), memory, 1, 5, allQueries())
	}
	for _, clients := range []int{1, 2, 4, 8} {
		add("concurrency", "10", len(c.CPUs), c.MemoryBytes, clients, 5, allQueries())
	}
	for _, cache := range []string{"process-warm-os", "process-cold-os"} {
		for q := 1; q <= 22; q++ {
			add(cache, "10", len(c.CPUs), c.MemoryBytes, 1, 5, []int{q})
		}
	}
	return out
}

type Pin struct {
	Path string `json:"path"`
	File FileID `json:"file"`
}
type Preflight struct {
	Version    int               `json:"version"`
	Config     FileID            `json:"config"`
	Worker     FileID            `json:"worker"`
	MO         FileID            `json:"mo"`
	DatasetIDs map[string]FileID `json:"datasets"`
	Templates  []Pin             `json:"templates"`
	Hardware   map[string]string `json:"hardware"`
	FreeBytes  int64             `json:"free_bytes"`
	Created    time.Time         `json:"created"`
	Errors     []string          `json:"errors,omitempty"`
}

func preflight(ctx context.Context, path string) (p Preflight, retErr error) {
	c, err := readJSON[Campaign](path)
	if err != nil {
		return p, err
	}
	if err := c.validate(); err != nil {
		return p, err
	}
	p = Preflight{Version: formatVersion, DatasetIDs: map[string]FileID{}, Hardware: map[string]string{}, Created: time.Now().UTC()}
	if err := os.MkdirAll(filepath.Dir(c.Root), 0750); err != nil {
		return p, err
	}
	if err := os.Mkdir(c.Root, 0750); err != nil {
		return p, err
	}
	if _, err := os.Stat(filepath.Join(c.Root, "owner.json")); errors.Is(err, os.ErrNotExist) {
		if err := publishJSON(filepath.Join(c.Root, "owner.json"), map[string]any{"purpose": "tpch-compare campaign", "version": formatVersion}); err != nil {
			return p, err
		}
	}
	p.Config, err = identify(path)
	if err != nil {
		return p, err
	}
	exe, err := os.Executable()
	if err != nil {
		return p, err
	}
	p.Worker, err = identify(exe)
	if err != nil {
		return p, err
	}
	p.MO, err = identify(c.MOBinary)
	if err != nil {
		return p, err
	}
	for sf, root := range c.Datasets {
		d, err := loadDataset(root, false)
		if err != nil {
			return p, err
		}
		if d.Scale != sf {
			return p, errors.New("dataset scale differs from campaign selection")
		}
		id, err := identify(filepath.Join(root, "dataset.json"))
		if err != nil {
			return p, err
		}
		p.DatasetIDs[sf] = id
	}
	for _, name := range []string{"cn", "tn", "log"} {
		path := filepath.Join(c.MOSource, "etc", "launch", name+".toml")
		id, err := identify(path)
		if err != nil {
			return p, err
		}
		p.Templates = append(p.Templates, Pin{path, id})
	}
	if raw, err := commandOutput(ctx, c.MOSource, nil, "git", "rev-parse", "HEAD"); err == nil {
		p.Hardware["mo_checkout_head"] = strings.TrimSpace(string(raw))
	}
	for _, file := range []string{"/proc/cpuinfo", "/proc/meminfo", "/proc/sys/kernel/perf_event_paranoid", "/proc/version", thpModeFile} {
		if b, err := os.ReadFile(file); err == nil {
			p.Hardware[file] = string(b)
		}
	}
	for _, file := range []string{"/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor", "/sys/devices/system/cpu/cpu0/cpufreq/scaling_driver", "/sys/devices/system/cpu/amd_pstate/status"} {
		if b, err := os.ReadFile(file); err == nil {
			p.Hardware[file] = string(b)
		}
	}
	if b, err := commandOutput(ctx, "", nil, "findmnt", "--json", "--target", c.Root); err == nil {
		p.Hardware["filesystem"] = string(b)
	}
	if b, err := commandOutput(ctx, "", nil, "perf", "version"); err == nil {
		p.Hardware["perf_version"] = string(b)
	}
	if err := validateTopology(c.CPUs, c.ControllerCPUs, c.AllowMultipleL3); err != nil {
		p.Errors = append(p.Errors, err.Error())
	}
	total, err := hostMeminfo("MemTotal")
	if err != nil {
		return p, err
	}
	if total < uint64(c.MemoryBytes)+hostFloorBytes {
		p.Errors = append(p.Errors, "host memory cannot hold the application budget and the controller reserve")
	}
	free, err := availableDisk(c.Root)
	if err != nil {
		return p, err
	}
	p.FreeBytes = free
	if loads := int64(2 - len(c.ReuseData)); free < loads*c.DiskBytes+c.ReserveBytes+c.ProfileBytes {
		p.Errors = append(p.Errors, "insufficient space for the engines to load, the profile quota and the reserve")
	}
	if err := checkPersistentFS(c.Root); err != nil {
		p.Errors = append(p.Errors, err.Error())
	}
	for _, root := range c.Datasets {
		if err := checkPersistentFS(root); err != nil {
			p.Errors = append(p.Errors, err.Error())
		}
	}
	if _, err := os.Stat("/sys/fs/cgroup/cgroup.controllers"); err != nil {
		p.Errors = append(p.Errors, "cgroup v2 is required")
	}
	if err := publishJSON(filepath.Join(c.Root, "preflight.json"), p); err != nil {
		return p, err
	}
	if len(p.Errors) > 0 {
		return p, errors.New(strings.Join(p.Errors, "; "))
	}
	return p, nil
}

func verifyCampaignConfig(c Campaign, p Preflight) error {
	if p.Version != formatVersion || len(p.Errors) > 0 {
		return errors.New("preflight did not qualify")
	}
	id, err := identify(p.Config.Path)
	if err != nil {
		return err
	}
	if id.SHA256 != p.Config.SHA256 || id.Bytes != p.Config.Bytes {
		return errors.New("campaign configuration changed after preflight")
	}
	frozen, err := readJSON[Campaign](p.Config.Path)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(c, frozen) {
		return errors.New("campaign configuration differs from preflight")
	}
	return nil
}

func campaignPin(c Campaign, p Preflight) error {
	if err := verifyCampaignConfig(c, p); err != nil {
		return err
	}
	for _, pin := range []FileID{p.MO, p.Worker} {
		got, err := identify(pin.Path)
		if err != nil {
			return err
		}
		if got.SHA256 != pin.SHA256 {
			return fmt.Errorf("pinned artifact changed: %s", pin.Path)
		}
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	actual, err := identify(exe)
	if err != nil {
		return err
	}
	if actual.SHA256 != p.Worker.SHA256 {
		return errors.New("controller differs from frozen worker executable")
	}
	for _, pin := range p.Templates {
		actual, err := identify(pin.Path)
		if err != nil {
			return err
		}
		if actual.SHA256 != pin.File.SHA256 {
			return errors.New("MO launch template changed after preflight")
		}
	}
	for sf, pin := range p.DatasetIDs {
		got, err := identify(filepath.Join(c.Datasets[sf], "dataset.json"))
		if err != nil {
			return err
		}
		if got.SHA256 != pin.SHA256 {
			return errors.New("dataset manifest changed after preflight")
		}
	}
	return nil
}

func parseCPUSet(raw string) ([]int, error) {
	var out []int
	for _, group := range strings.Split(strings.TrimSpace(raw), ",") {
		bounds := strings.Split(group, "-")
		start, err := strconv.Atoi(bounds[0])
		if err != nil || start < 0 {
			return nil, errors.New("invalid CPU set")
		}
		end := start
		if len(bounds) > 2 {
			return nil, errors.New("invalid CPU range")
		}
		if len(bounds) == 2 {
			end, err = strconv.Atoi(bounds[1])
			if err != nil || end < start || end-start > 4096 {
				return nil, errors.New("invalid CPU range")
			}
		}
		for cpu := start; cpu <= end; cpu++ {
			out = append(out, cpu)
		}
	}
	return out, nil
}
func cpuSet(cpus []int) string {
	parts := make([]string, len(cpus))
	for i, cpu := range cpus {
		parts[i] = strconv.Itoa(cpu)
	}
	return strings.Join(parts, ",")
}
