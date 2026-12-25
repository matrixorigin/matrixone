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
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"
)

type PreparedEngine struct {
	Deployment deployment `json:"deployment"`
	Loads      []FileID   `json:"loads"`
	Pilot      FileID     `json:"pilot"`
	// Merges is the arm that checked reused MO data and merged it again if needed.
	Merges FileID `json:"merges,omitzero"`
}
type Frozen struct {
	Version         int                                  `json:"version"`
	Preflight       FileID                               `json:"preflight"`
	Prepared        map[string]map[string]PreparedEngine `json:"prepared"`
	DeadlinesNS     map[string]map[int]int64             `json:"deadlines_ns"`
	WaveRepetitions map[int]int                          `json:"wave_repetitions"`
	Trials          []Trial                              `json:"trials"`
	WorstCaseNS     int64                                `json:"worst_case_ns"`
}

func (c Campaign) loadReplicates() int {
	if c.Mode == "full" {
		return 3
	}
	return 1
}

func loadTrial(c Campaign, scale, engine string, rep int) Trial {
	return Trial{ID: fmt.Sprintf("load-sf%s-%s-%d", scale, engine, rep), Experiment: "load", Scale: scale, Cores: len(c.CPUs), MemoryBytes: c.MemoryBytes, Clients: 1, Block: rep - 1}
}

func loadRequest(c Campaign, scale string, d deployment) WorkerRequest {
	return WorkerRequest{Version: formatVersion, Operation: "load", Engine: d.Engine,
		DatasetRoot: c.Datasets[scale], QueryDeadlineNS: int64(30 * time.Minute), MergeWaitMinutes: c.MergeWaitMinutes}
}

func runRequest(t Trial, warm bool) WorkerRequest {
	return WorkerRequest{Version: formatVersion, Operation: "queries", Queries: t.Queries, Repetitions: 1, Clients: t.Clients, Warmup: warm, QueryDeadlineNS: int64(30 * time.Minute)}
}

func pilotTrial(c Campaign, scale, engine string) Trial {
	return Trial{ID: "pilot-sf" + scale + "-" + engine, Experiment: "pilot", Scale: scale, Cores: len(c.CPUs), MemoryBytes: c.MemoryBytes, Clients: 1, Queries: allQueries()}
}

// scoredRequest describes the frozen workload for both execution and reporting.
// runArm fills the deployment, resource limits and artifact paths.
func scoredRequest(c Campaign, f Frozen, t Trial) WorkerRequest {
	request := runRequest(t, t.Experiment != "process-warm-os" && t.Experiment != "process-cold-os")
	if deadlines := f.DeadlinesNS[t.Scale]; len(deadlines) > 0 { // JSON drops an empty map
		request.DeadlinesNS = deadlines
	}
	request.Seed = c.Seed
	request.PauseMerges = c.SettleBackground
	request.CheckKeyOverlap = c.MergeWaitMinutes > 0
	request.Repetitions = max(t.Repetitions, 1)
	request.DiscardResults = c.DiscardResults
	request.DeliveredQueries = c.DeliveredQueries
	request.RefreshStatistics = c.RefreshMOStatistics && request.Warmup
	if c.ConsecutiveRuns {
		request.Warmup, request.ConsecutiveRuns, request.RequireNoReads = false, true, c.RequireNoReads
	}
	if request.Warmup {
		request.WarmupPasses = c.WarmupPasses
	}
	if t.Experiment == "concurrency" {
		request.Repetitions = f.WaveRepetitions[t.Clients]
	}
	return request
}

func artifact(root, path string) (FileID, error) {
	id, err := identify(path)
	if err != nil {
		return id, err
	}
	id.Path, err = filepath.Rel(root, path)
	if err != nil || !filepath.IsLocal(id.Path) {
		return FileID{}, errors.New("artifact outside campaign ownership")
	}
	return id, nil
}

func readArm(root string, record ArmRecord) (WorkerReceipt, string, error) {
	if record.Status != "pass" || record.Error != "" || record.Cleanup != "complete" {
		return WorkerReceipt{}, "", errors.New("arm failed or did not clean up")
	}
	if err := record.Worker.verify(root); err != nil {
		return WorkerReceipt{}, "", err
	}
	path := filepath.Join(root, record.Worker.Path)
	r, err := readJSON[WorkerReceipt](path)
	return r, filepath.Dir(path), err
}

func prepareCampaign(ctx context.Context, c Campaign, p Preflight, manager *cgroupManager) (f Frozen, retErr error) {
	f = Frozen{Version: formatVersion, Prepared: map[string]map[string]PreparedEngine{}, DeadlinesNS: map[string]map[int]int64{}, WaveRepetitions: map[int]int{}}
	var err error
	f.Preflight, err = artifact(c.Root, filepath.Join(c.Root, "preflight.json"))
	if err != nil {
		return f, err
	}
	for _, sf := range c.scales() {
		f.Prepared[sf] = map[string]PreparedEngine{}
		f.DeadlinesNS[sf] = map[int]int64{}
		for _, engine := range []string{"mo", "duckdb"} {
			if c.ReuseData[engine] != "" {
				kept, err := reuseEngine(c, p, sf, engine)
				if err != nil {
					return f, fmt.Errorf("reuse SF%s %s data: %w", sf, engine, err)
				}
				if engine == "mo" && c.MergeWaitMinutes > 0 {
					// A separate start, so that a repair leaves no traces in the measured one.
					t := loadTrial(c, sf, engine, 1)
					t.ID, t.Experiment = "merges-sf"+sf+"-mo", "merges"
					request := loadRequest(c, sf, kept.Deployment)
					request.Operation = "merges"
					root := filepath.Join(c.Root, "preparation", t.ID)
					if _, err := runArm(ctx, c, p, manager, kept.Deployment, t, root, request); err != nil {
						return f, fmt.Errorf("%s: %w", t.ID, err)
					}
					if kept.Merges, err = artifact(c.Root, filepath.Join(root, "arm.json")); err != nil {
						return f, err
					}
				}
				f.Prepared[sf][engine] = kept
				continue
			}
			var kept PreparedEngine
			for rep := 1; rep <= c.loadReplicates(); rep++ {
				d, err := prepareDeployment(c, sf, engine, rep)
				if err != nil {
					return f, err
				}
				t := loadTrial(c, sf, engine, rep)
				root := filepath.Join(c.Root, "preparation", t.ID)
				request := loadRequest(c, sf, d)
				record, err := runArm(ctx, c, p, manager, d, t, root, request)
				if err != nil {
					return f, fmt.Errorf("%s: %w", t.ID, err)
				}
				id, err := artifact(c.Root, filepath.Join(root, "arm.json"))
				if err != nil {
					return f, err
				}
				kept.Loads = append(kept.Loads, id)
				if rep == 1 {
					kept.Deployment = d
				} else {
					if err := discardDeployment(c, d); err != nil {
						return f, err
					}
				}
				_ = record
			}
			if c.Mode == "warm" {
				// One start per engine: no pilot, and the general query deadline.
				f.Prepared[sf][engine] = kept
				continue
			}
			// This pilot sizes deadlines; correctness testing is a separate task.
			t := pilotTrial(c, sf, engine)
			root := filepath.Join(c.Root, "preparation", t.ID)
			request := runRequest(t, true)
			request.PauseMerges = c.SettleBackground
			record, err := runArm(ctx, c, p, manager, kept.Deployment, t, root, request)
			if err != nil {
				return f, err
			}
			kept.Pilot, err = artifact(c.Root, filepath.Join(root, "arm.json"))
			if err != nil {
				return f, err
			}
			receipt, _, err := readArm(root, record)
			if err != nil {
				return f, err
			}
			for _, q := range receipt.Queries {
				deadline := min(max(q.Capture.ElapsedNS*10, int64(30*time.Second)), int64(30*time.Minute))
				f.DeadlinesNS[sf][q.Query] = max(f.DeadlinesNS[sf][q.Query], deadline)
			}
			f.Prepared[sf][engine] = kept
		}
	}
	if c.Mode == "full" {
		for _, clients := range []int{1, 2, 4, 8} {
			fast := int64(0)
			for _, engine := range []string{"mo", "duckdb"} {
				t := Trial{ID: fmt.Sprintf("wave-pilot-n%d-%s", clients, engine), Experiment: "wave-pilot", Scale: "10", Cores: len(c.CPUs), MemoryBytes: c.MemoryBytes, Clients: clients, Queries: allQueries()}
				request := runRequest(t, true)
				request.Seed = c.Seed
				request.PauseMerges = c.SettleBackground
				root := filepath.Join(c.Root, "preparation", t.ID)
				record, err := runArm(ctx, c, p, manager, f.Prepared["10"][engine].Deployment, t, root, request)
				if err != nil {
					return f, err
				}
				receipt, _, err := readArm(root, record)
				if err != nil {
					return f, err
				}
				if fast == 0 || receipt.WaveNS < fast {
					fast = receipt.WaveNS
				}
			}
			if fast <= 0 {
				return f, errors.New("pilot produced no complete throughput window")
			}
			f.WaveRepetitions[clients] = min(max(1, int((int64(30*time.Second)+fast-1)/fast)), 4000/(clients*22))
		}
	}
	f.Trials = schedule(c)
	for _, t := range f.Trials {
		factor := int64(1)
		if t.Experiment == "concurrency" {
			factor = int64(f.WaveRepetitions[t.Clients])
		}
		for _, q := range t.Queries {
			f.WorstCaseNS += 2 * factor * int64(max(t.Repetitions, 1)) * deadlineOr(f.DeadlinesNS[t.Scale][q])
		}
		f.WorstCaseNS += int64(20 * time.Minute)
	}
	return f, publishJSON(filepath.Join(c.Root, "frozen.json"), f)
}

// deadlineOr replaces a deadline that no pilot sized with the general one.
func deadlineOr(deadline int64) int64 {
	if deadline > 0 {
		return deadline
	}
	return int64(30 * time.Minute)
}

// reusedCampaign opens the campaign that loaded an engine's reused data.
func reusedCampaign(c Campaign, p Preflight, engine string) (Campaign, Preflight, error) {
	root := c.ReuseData[engine]
	source, err := readJSON[Preflight](filepath.Join(root, "preflight.json"))
	if err != nil {
		return Campaign{}, source, err
	}
	loaded, err := readJSON[Campaign](source.Config.Path)
	if err != nil {
		return loaded, source, err
	}
	if err := verifyCampaignConfig(loaded, source); err != nil {
		return loaded, source, err
	}
	if loaded.Root != root || loaded.ReuseData[engine] != "" || loaded.loadReplicates() != 1 {
		return loaded, source, errors.New("campaign did not load this data itself")
	}
	if engine == "mo" && (loaded.PortBase != c.PortBase || source.MO.SHA256 != p.MO.SHA256) {
		return loaded, source, errors.New("data was loaded by another MO binary or port range")
	}
	for sf, id := range p.DatasetIDs {
		if source.DatasetIDs[sf].SHA256 != id.SHA256 {
			return loaded, source, fmt.Errorf("SF%s input differs", sf)
		}
	}
	return loaded, source, nil
}

// mergesFinished reports whether the campaign's load waited until MO had no
// merges left.
func mergesFinished(root, scale string, c Campaign) bool {
	receipt, err := readJSON[WorkerReceipt](filepath.Join(root, "preparation", loadTrial(c, scale, "mo", 1).ID, "output", "receipt.json"))
	return err == nil && receipt.Load != nil && receipt.Load.MergesFinished
}

func reuseEngine(c Campaign, p Preflight, scale, engine string) (PreparedEngine, error) {
	source, sourcePreflight, err := reusedCampaign(c, p, engine)
	if err != nil {
		return PreparedEngine{}, err
	}
	id, err := artifact(source.Root, filepath.Join(source.Root, "preparation", loadTrial(source, scale, engine, 1).ID, "arm.json"))
	if err != nil {
		return PreparedEngine{}, err
	}
	if _, err := readLoad(source, sourcePreflight, scale, engine, 1, id); err != nil {
		return PreparedEngine{}, err
	}
	return PreparedEngine{Deployment: loadDeployment(c, scale, engine, 1), Loads: []FileID{id}}, nil
}

// onlyWindowReads reports whether storage reads are the sole reason of a failure,
// so that a repetition cannot hide another one.
func onlyWindowReads(err error) bool {
	switch x := err.(type) {
	case nil:
		return false
	case interface{ Unwrap() []error }:
		for _, e := range x.Unwrap() {
			if !onlyWindowReads(e) {
				return false
			}
		}
		return true
	case interface{ Unwrap() error }:
		return onlyWindowReads(x.Unwrap())
	default:
		return err == errWindowRead
	}
}

func discardDeployment(c Campaign, d deployment) error {
	rel, err := filepath.Rel(c.Root, d.Root)
	if err != nil || !filepath.IsLocal(rel) || !slices.Contains([]string{"load-2", "load-3"}, filepath.Base(d.Root)) {
		return errors.New("refusing to remove unowned deployment")
	}
	owner, err := readJSON[map[string]any](filepath.Join(d.Root, "owner.json"))
	if err != nil || owner["purpose"] != "tpch-compare deployment" {
		return errors.New("deployment ownership receipt is missing")
	}
	return os.RemoveAll(d.Root)
}

type PairRecord struct {
	Version int                  `json:"version"`
	Trial   Trial                `json:"trial"`
	Arms    map[string]ArmRecord `json:"arms"`
	Status  string               `json:"status"`
	Error   string               `json:"error,omitempty"`
	// Repeated lists arms that were replaced because their window read storage.
	Repeated []string `json:"repeated,omitempty"`
}
type RunManifest struct {
	Version  int       `json:"version"`
	Mode     string    `json:"mode"`
	Frozen   FileID    `json:"frozen"`
	Pairs    []FileID  `json:"pairs"`
	Started  time.Time `json:"started"`
	Finished time.Time `json:"finished"`
	Error    string    `json:"error,omitempty"`
}

// maxWarmAttempts bounds the replacement of warm arms that read storage.
const maxWarmAttempts = 3

type armRunner func(context.Context, Campaign, Preflight, *cgroupManager, deployment, Trial, string, WorkerRequest) (ArmRecord, error)

func executeCampaign(ctx context.Context, c Campaign, p Preflight, f Frozen, manager *cgroupManager, id string, run armRunner) (manifest RunManifest, retErr error) {
	if !identifier.MatchString(id) {
		return manifest, errors.New("run ID must be a lower-case identifier")
	}
	root := filepath.Join(c.Root, "runs", id)
	if err := os.MkdirAll(filepath.Dir(root), 0750); err != nil {
		return manifest, err
	}
	if err := os.Mkdir(root, 0750); err != nil {
		return manifest, err
	}
	manifest = RunManifest{Version: formatVersion, Mode: c.Mode, Started: time.Now().UTC()}
	var err error
	manifest.Frozen, err = artifact(c.Root, filepath.Join(c.Root, "frozen.json"))
	if err != nil {
		return manifest, err
	}
	defer func() {
		manifest.Finished = time.Now().UTC()
		if retErr != nil {
			manifest.Error = retErr.Error()
		}
		retErr = errors.Join(retErr, publishJSON(filepath.Join(root, "run.json"), manifest))
	}()
	for _, t := range f.Trials {
		if err := ctx.Err(); err != nil {
			return manifest, context.Cause(ctx)
		}
		pair := PairRecord{Version: formatVersion, Trial: t, Arms: map[string]ArmRecord{}, Status: "failed"}
		pairRoot := filepath.Join(root, t.ID)
		if err := os.Mkdir(pairRoot, 0750); err != nil {
			return manifest, err
		}
		var pairErr error
		unsafeCleanup := false
		attempt := func(d deployment, trial Trial, path string, request WorkerRequest) ArmRecord {
			record, err := run(ctx, c, p, manager, d, trial, path, request)
			for n := 1; n < maxWarmAttempts && onlyWindowReads(err) && record.Cleanup == "complete"; n++ {
				kept := fmt.Sprintf("%s-read-%d", path, n)
				if renameErr := os.Rename(path, kept); renameErr != nil {
					err = errors.Join(err, renameErr)
					break
				}
				pair.Repeated = append(pair.Repeated, fmt.Sprintf("%s: %v", filepath.Base(kept), err))
				record, err = run(ctx, c, p, manager, d, trial, path, request)
			}
			if record.Cleanup != "complete" {
				unsafeCleanup = true
				err = errors.Join(err, fmt.Errorf("cleanup %q did not establish application quiescence", record.Cleanup))
			}
			if err != nil {
				pairErr = errors.Join(pairErr, fmt.Errorf("%s/%s %s: %w", trial.ID, d.Engine.Name, trial.Experiment, err))
			}
			return record
		}
		for _, engine := range t.Arms {
			d := f.Prepared[t.Scale][engine].Deployment
			if t.Experiment == "process-warm-os" {
				prime := t
				prime.Experiment = "warm-prime"
				prime.Queries = allQueries()
				request := runRequest(prime, false)
				request.DeadlinesNS = f.DeadlinesNS[t.Scale]
				request.Seed = c.Seed
				request.PauseMerges = c.SettleBackground
				path := filepath.Join(pairRoot, "prime-"+engine)
				attempt(d, prime, path, request)
				if unsafeCleanup {
					break
				}
			}
			request := scoredRequest(c, f, t)
			record := attempt(d, t, filepath.Join(pairRoot, engine), request)
			pair.Arms[engine] = record
			if unsafeCleanup {
				break
			}
		}
		if pairErr != nil {
			pair.Error = pairErr.Error()
		} else {
			pair.Status = "pass"
		}
		path := filepath.Join(pairRoot, "pair.json")
		if err := publishJSON(path, pair); err != nil {
			return manifest, errors.Join(pairErr, err)
		}
		pin, err := artifact(root, path)
		if err != nil {
			return manifest, errors.Join(pairErr, err)
		}
		manifest.Pairs = append(manifest.Pairs, pin)
		_, _ = fmt.Fprintf(os.Stderr, "%s: %s\n", t.ID, pair.Status)
		if unsafeCleanup {
			return manifest, pairErr
		}
	}
	return manifest, nil
}

func campaignRun(ctx context.Context, config, phase, id string) error {
	c, err := readJSON[Campaign](config)
	if err != nil {
		return err
	}
	if err := c.validate(); err != nil {
		return err
	}
	p, err := readJSON[Preflight](filepath.Join(c.Root, "preflight.json"))
	if err != nil {
		return err
	}
	if err := campaignPin(c, p); err != nil {
		return err
	}
	lease, err := campaignLease(c.Root)
	if err != nil {
		return err
	}
	defer lease.Close()
	for _, root := range slices.Compact(slices.Sorted(maps.Values(c.ReuseData))) {
		shared, err := campaignLease(root)
		if err != nil {
			return err
		}
		defer shared.Close()
	}
	manager, err := setupCgroups(c)
	if err != nil {
		return err
	}
	if phase == "prepare" {
		_, err := prepareCampaign(ctx, c, p, manager)
		return err
	}
	f, err := readJSON[Frozen](filepath.Join(c.Root, "frozen.json"))
	if err != nil {
		return err
	}
	if err := f.Preflight.verify(c.Root); err != nil {
		return err
	}
	if phase != "measure" {
		return errors.New("run phase must be prepare or measure")
	}
	if id == "" {
		id = "run_" + strconv.FormatInt(time.Now().Unix(), 10)
	}
	_, err = executeCampaign(ctx, c, p, f, manager, id, runArm)
	return err
}
