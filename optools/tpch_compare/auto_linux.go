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
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

// AutoOptions are the choices of the auto command; everything else is derived
// from the host.
type AutoOptions struct {
	Work, Tools, ToolsRevision, ToolsVersion string
	Scale, MOSource, MOBinary, CPUs          string
	Passes, MergeWait                        int
	PlanOnly                                 bool
	MOBuild                                  string
	PortBase                                 int
}

type coreInfo struct {
	cpu      int   // first hardware thread
	siblings []int // all hardware threads
	speed    int   // relative; 0 if the host does not say
}

func readInt(path string) int {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	n, _ := strconv.Atoi(strings.TrimSpace(string(raw)))
	return n
}

// hostCores lists the physical cores that this process may use.
func hostCores() ([]coreInfo, error) {
	raw, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return nil, err
	}
	_, list, ok := strings.Cut(string(raw), "Cpus_allowed_list:")
	if !ok {
		return nil, errors.New("the kernel does not report the allowed CPUs")
	}
	list, _, _ = strings.Cut(list, "\n")
	allowed, err := parseCPUSet(list)
	if err != nil {
		return nil, err
	}
	seen := map[int]bool{}
	var out []coreInfo
	for _, cpu := range allowed {
		if seen[cpu] {
			continue
		}
		base := fmt.Sprintf("/sys/devices/system/cpu/cpu%d", cpu)
		raw, err := os.ReadFile(filepath.Join(base, "topology", "thread_siblings_list"))
		if err != nil {
			return nil, err
		}
		siblings, err := parseCPUSet(string(raw))
		if err != nil {
			return nil, err
		}
		for _, s := range siblings {
			seen[s] = true
		}
		out = append(out, coreInfo{cpu, siblings, readInt(filepath.Join(base, "cpufreq", "cpuinfo_max_freq"))})
	}
	return out, nil
}

// pickCPUs gives the engines one thread of every fast core and the controller
// the slower cores. On hosts with equal cores the controller gets an eighth.
func pickCPUs(cores []coreInfo) (app, controller []int, err error) {
	if len(cores) < 2 {
		return nil, nil, errors.New("at least two physical cores are needed: one for the controller")
	}
	top := 0
	for _, c := range cores {
		top = max(top, c.speed)
	}
	var fast, slow []int
	for _, c := range cores {
		if c.speed*100 >= top*85 {
			fast = append(fast, c.cpu)
		} else {
			slow = append(slow, c.cpu)
		}
	}
	for want := max(1, len(cores)/8); len(slow) < want; {
		slow = append(slow, fast[0]) // The first cores serve most interrupts.
		fast = fast[1:]
	}
	slices.Sort(slow)
	return fast, slow, nil
}

// controllerFor returns one thread of every core that the engines do not use.
func controllerFor(app []int, cores []coreInfo) (out []int) {
	for _, c := range cores {
		if !slices.ContainsFunc(c.siblings, func(cpu int) bool { return slices.Contains(app, cpu) }) {
			out = append(out, c.cpu)
		}
	}
	return out
}

func gib(bytes int64) int64 { return bytes >> 30 }

// autoCampaign derives a warm campaign from the host.
func autoCampaign(o AutoOptions, cores []coreInfo, hostBytes int64) (Campaign, error) {
	app, controller, err := pickCPUs(cores)
	if err != nil {
		return Campaign{}, err
	}
	if o.CPUs != "" {
		if app, err = parseCPUSet(o.CPUs); err != nil {
			return Campaign{}, err
		}
		controller = controllerFor(app, cores)
	}
	host := gib(hostBytes)
	memory := min(host-min(20, max(9, host/4)), 100) << 30
	if memory < minMemoryBytes {
		return Campaign{}, fmt.Errorf("the host has %d GiB of memory; at least %d GiB are needed", host, gib(minMemoryBytes)+9)
	}
	// Preparation leaves 12 GiB to the rest of the host.
	huge := max(0, min(gib(memory)*70/100, host-24)) << 30
	scale, err := strconv.Atoi(o.Scale)
	if err != nil {
		return Campaign{}, err
	}
	cache := min(gib(memory)*64/100, 64) << 30
	disk := int64(max(16, scale*128/100)) << 30
	return Campaign{Version: formatVersion, Mode: "warm", Datasets: map[string]string{o.Scale: filepath.Join(o.Work, "data", "sf"+o.Scale)},
		MOSource: o.MOSource, MOBinary: o.MOBinary, MOBuild: o.MOBuild, CPUs: app, ControllerCPUs: controller,
		MemoryBytes: memory, DiskBytes: disk, ReserveBytes: 16 << 30, ProfileBytes: 1 << 30, PortBase: o.PortBase, Seed: 1, ExclusiveHost: true,
		MOCacheBytes: cache, HugeFreeBytes: huge, DiscardResults: true, MOHugePages: true, MOAutoSpill: true,
		RefreshMOStatistics: true, WarmPairs: 1, WarmRepetitions: o.Passes, ConsecutiveRuns: true, RequireNoReads: true, IdleHostPercent: 5,
		SettleBackground: true, MergeWaitMinutes: o.MergeWait, DeliveredQueries: []int{11, 16, 20}, AllowMultipleL3: true}, nil
}

// findReusableData names earlier campaigns whose loaded data fits this one.
func findReusableData(c Campaign, p Preflight, campaigns string) map[string]string {
	roots, _ := filepath.Glob(filepath.Join(campaigns, "*", "preflight.json"))
	slices.Sort(roots)
	slices.Reverse(roots)
	out := map[string]string{}
	for _, engine := range []string{"mo", "duckdb"} {
		for _, path := range roots {
			try := c
			try.ReuseData = map[string]string{engine: filepath.Dir(path)}
			if engine == "mo" && !mergesFinished(filepath.Dir(path), c.scales()[0], c) {
				continue
			}
			if _, err := reuseEngine(try, p, c.scales()[0], engine); err == nil {
				out[engine] = filepath.Dir(path)
				break
			}
		}
	}
	return out
}

func runVisible(ctx context.Context, out io.Writer, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	cmd.WaitDelay = 2 * time.Minute
	cmd.Stdout, cmd.Stderr = out, out
	return cmd.Run()
}

// removeIncompleteDataset deletes the leftovers of an interrupted generation.
func removeIncompleteDataset(root string, out io.Writer) error {
	owner, err := readJSON[map[string]any](filepath.Join(root, "owner.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if _, err := os.Stat(filepath.Join(root, "dataset.json")); !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if owner["purpose"] != "tpch-compare dataset" {
		return fmt.Errorf("%s belongs to something else", root)
	}
	_, _ = fmt.Fprintf(out, "removing the incomplete input in %s\n", root)
	return os.RemoveAll(root)
}

// auto prepares the input, loads both engines unless their data can be reused,
// measures and writes the report.
func auto(ctx context.Context, o AutoOptions, out io.Writer) error {
	for _, path := range []*string{&o.Work, &o.Tools, &o.MOSource, &o.MOBinary} {
		if *path == "" {
			return errors.New("work-dir, tools-dir, mo-source and mo-binary are required")
		}
		var err error
		if *path, err = filepath.Abs(*path); err != nil {
			return err
		}
	}
	if !slices.Contains([]string{"1", "10", "100"}, o.Scale) || o.Passes < 1 {
		return errors.New("scale must be 1, 10 or 100, with at least one pass")
	}
	cores, err := hostCores()
	if err != nil {
		return err
	}
	total, err := hostMeminfo("MemTotal")
	if err != nil {
		return err
	}
	c, err := autoCampaign(o, cores, int64(total))
	if err != nil {
		return err
	}
	head, err := commandOutput(ctx, o.MOSource, nil, "git", "rev-parse", "HEAD")
	if err != nil {
		return fmt.Errorf("MO source revision: %w", err)
	}
	c.MORevision = strings.TrimSpace(string(head))
	campaigns := filepath.Join(o.Work, "campaigns")
	id := time.Now().UTC().Format("20060102-150405")
	c.Root = filepath.Join(campaigns, id)
	if err := c.validate(); err != nil {
		return err
	}
	if !hugePagesOffered() {
		_, _ = fmt.Fprintln(out, "this host has transparent huge pages turned off, so MO runs without them")
		c.MOHugePages, c.HugeFreeBytes = false, 0
	}
	_, _ = fmt.Fprintf(out, "engine CPUs %s; controller CPUs %s; %d GiB per engine, MO cache %d GiB\n", cpuSet(c.CPUs), cpuSet(c.ControllerCPUs), gib(c.MemoryBytes), gib(c.MOCacheBytes))
	if o.PlanOnly {
		return nil
	}
	if err := runVisible(ctx, out, "systemd-run", "--user", "--scope", "--quiet", "-p", "Delegate=yes", "true"); err != nil {
		return fmt.Errorf("a systemd user session is needed to limit memory without root: %w", err)
	}
	if err := os.MkdirAll(campaigns, 0750); err != nil {
		return err
	}
	lock, err := campaignLease(o.Work)
	if err != nil {
		return fmt.Errorf("another run uses %s: %w", o.Work, err)
	}
	defer func() { _ = lock.Close() }()
	dataset := c.Datasets[o.Scale]
	if err := removeIncompleteDataset(dataset, out); err != nil {
		return err
	}
	if _, err := os.Stat(filepath.Join(dataset, "dataset.json")); errors.Is(err, os.ErrNotExist) {
		scale, _ := strconv.ParseInt(o.Scale, 10, 64)
		free, err := availableDisk(o.Work)
		if err != nil {
			return err
		}
		if need := (scale*12/10)<<30 + 2*c.DiskBytes + c.ReserveBytes + c.ProfileBytes; free < need {
			return fmt.Errorf("%d GiB are free in %s; the input and two databases need %d GiB", gib(free), o.Work, gib(need))
		}
		_, _ = fmt.Fprintf(out, "generating SF%s input in %s\n", o.Scale, dataset)
		limit, cancel := context.WithTimeoutCause(ctx, 4*time.Hour, errors.New("dataset preparation deadline"))
		_, err = prepare(limit, PrepareOptions{Root: dataset, Tools: o.Tools, Scale: o.Scale, Revision: o.ToolsRevision, GeneratorVersion: o.ToolsVersion, Generate: true})
		cancel()
		if err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	var p Preflight
	if p.MO, err = identify(c.MOBinary); err != nil {
		return err
	}
	input, err := identify(filepath.Join(dataset, "dataset.json"))
	if err != nil {
		return err
	}
	p.DatasetIDs = map[string]FileID{o.Scale: input}
	c.ReuseData = findReusableData(c, p, campaigns)
	for _, engine := range []string{"mo", "duckdb"} {
		if root := c.ReuseData[engine]; root != "" {
			_, _ = fmt.Fprintf(out, "%s: reusing the data loaded in %s\n", engine, root)
		} else {
			_, _ = fmt.Fprintf(out, "%s: loading data\n", engine)
		}
	}
	if c.ReuseData["mo"] == "" && c.MergeWaitMinutes > 0 {
		_, _ = fmt.Fprintf(out, "MO keeps running for up to %d minutes after loading, until its merges are done\n", c.MergeWaitMinutes)
	}
	config := c.Root + ".json"
	if err := publishJSON(config, c); err != nil {
		return err
	}
	if _, err := preflight(ctx, config); err != nil {
		return err
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	for _, phase := range [][]string{{"prepare"}, {"measure", "--id", "baseline"}} {
		_, _ = fmt.Fprintf(out, "%s %s\n", time.Now().Format(time.TimeOnly), phase[0])
		args := append([]string{"--user", "--scope", "--quiet", "--unit=tpch-compare-" + id + "-" + phase[0], "-p", "Delegate=yes", exe, "run", "--config", config, "--phase"}, phase...)
		if err := runVisible(ctx, out, "systemd-run", args...); err != nil {
			return fmt.Errorf("%s phase, see %s: %w", phase[0], c.Root, err)
		}
	}
	report := filepath.Join(c.Root, "report")
	if err := reportCampaign(config, filepath.Join(c.Root, "runs", "baseline"), report); err != nil {
		return err
	}
	table, err := os.ReadFile(filepath.Join(report, "warm.md"))
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "%s\nreport: %s\n", table, report)
	return err
}
