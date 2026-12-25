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
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

type WorkerRequest struct {
	Version         int           `json:"version"`
	Operation       string        `json:"operation"`
	Engine          Engine        `json:"engine"`
	DatasetRoot     string        `json:"dataset_root"`
	OutputRoot      string        `json:"output_root"`
	Queries         []int         `json:"queries,omitempty"`
	Repetitions     int           `json:"repetitions,omitempty"`
	QueryDeadlineNS int64         `json:"query_deadline_ns"`
	Reference       bool          `json:"reference,omitempty"`
	Unlimited       bool          `json:"unlimited_diagnostic,omitempty"`
	Clients         int           `json:"clients,omitempty"`
	Warmup          bool          `json:"warmup,omitempty"`
	Seed            uint64        `json:"seed,omitempty"`
	DeadlinesNS     map[int]int64 `json:"deadlines_ns,omitempty"`
	Profile         *ProfileSpec  `json:"profile,omitempty"`
	WarmupSelected  bool          `json:"warmup_selected_only,omitempty"`
	MaxWindowNS     int64         `json:"max_window_ns,omitempty"`
	DiscardResults  bool          `json:"discard_results,omitempty"`
	// PauseMerges stops MO from starting background merges until it restarts.
	PauseMerges bool `json:"pause_merges,omitempty"`
	// ConsecutiveRuns repeats each query in a row, after one run that is reported
	// alone. With RequireNoReads, warm runs that read storage are replaced.
	ConsecutiveRuns bool `json:"consecutive_runs,omitempty"`
	RequireNoReads  bool `json:"require_no_reads,omitempty"`
	// MergeWaitMinutes is the longest wait for MO's merges after loading.
	MergeWaitMinutes int `json:"merge_wait_minutes,omitempty"`
	// CheckKeyOverlap refuses to measure MO data that its merges left badly clustered.
	CheckKeyOverlap bool `json:"check_key_overlap,omitempty"`
	// WarmupPasses repeats the warm-up; zero means one pass.
	WarmupPasses int `json:"warmup_passes,omitempty"`
	// DeliveredQueries run on MO as plain queries after the scored window.
	DeliveredQueries []int `json:"delivered_queries,omitempty"`
	// RefreshStatistics repeats MO's ANALYZE TABLE before the warm-up pass.
	RefreshStatistics bool `json:"refresh_statistics,omitempty"`
}

// discardFor names the engine whose results are left out, or is empty.
func (r WorkerRequest) discardFor() string {
	if r.DiscardResults {
		return r.Engine.Name
	}
	return ""
}

type QueryReceipt struct {
	Query      int     `json:"query"`
	Repetition int     `json:"repetition"`
	Capture    Capture `json:"capture"`
	Error      string  `json:"error,omitempty"`
	Reference  string  `json:"reference,omitempty"`
	Stream     int     `json:"stream,omitempty"`
	// ReadBytes and WriteBytes are the storage I/O of all application processes
	// during a consecutive run.
	ReadBytes  uint64 `json:"read_bytes,omitempty"`
	WriteBytes uint64 `json:"write_bytes,omitempty"`
}
type WorkerReceipt struct {
	Version       int                   `json:"version"`
	Engine        string                `json:"engine"`
	EngineVersion string                `json:"engine_version"`
	GoVersion     string                `json:"go_version"`
	Build         string                `json:"build"`
	Dataset       FileID                `json:"dataset"`
	Binary        FileID                `json:"binary"`
	Settings      map[string]string     `json:"effective_settings"`
	Variant       string                `json:"variant"`
	Started       time.Time             `json:"started"`
	Finished      time.Time             `json:"finished"`
	Queries       []QueryReceipt        `json:"queries,omitempty"`
	First         []QueryReceipt        `json:"first_runs,omitempty"`
	Replaced      []QueryReceipt        `json:"replaced_runs,omitempty"`
	Load          *LoadReceipt          `json:"load,omitempty"`
	Delivered     []QueryReceipt        `json:"delivered,omitempty"`
	Objects       map[string]int64      `json:"mo_objects,omitempty"`
	Merges        map[string]MergeState `json:"mo_merges,omitempty"`
	KeyOverlap    map[string]float64    `json:"mo_key_overlap,omitempty"`
	// RepairedOverlap holds the shares that made the tool merge a table again.
	RepairedOverlap map[string]float64       `json:"mo_repaired_overlap,omitempty"`
	Error           string                   `json:"error,omitempty"`
	Cleanup         string                   `json:"cleanup"`
	WaveNS          int64                    `json:"wave_ns,omitempty"`
	Controlled      bool                     `json:"controlled,omitempty"`
	Clients         int                      `json:"clients,omitempty"`
	RuntimeBefore   map[string]RuntimeMetric `json:"runtime_before,omitempty"`
	RuntimeAfter    map[string]RuntimeMetric `json:"runtime_after,omitempty"`
}

var identifier = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)

func createMODatabase(ctx context.Context, e Engine) error {
	if !identifier.MatchString(e.Database) || !strings.HasPrefix(e.Database, "tpch_compare_") {
		return errors.New("invalid private database name")
	}
	cfg, err := mysql.ParseDSN(os.Getenv(e.DSNEnv))
	if err != nil {
		return errors.New("invalid MO DSN")
	}
	if cfg.Net != "tcp" || !strings.HasPrefix(cfg.Addr, "127.0.0.1:") {
		return errors.New("owned MO deployment must use numeric loopback")
	}
	cfg.DBName = ""
	cfg.Timeout = 10 * time.Second
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		return err
	}
	defer db.Close()
	_, err = db.ExecContext(ctx, "CREATE DATABASE "+e.Database)
	return err
}

func runWorker(ctx context.Context, r WorkerRequest, control *workerControl) (out WorkerReceipt, retErr error) {
	out = WorkerReceipt{Version: formatVersion, Engine: r.Engine.Name, GoVersion: runtime.Version(), Started: time.Now().UTC(), Cleanup: "failed"}
	out.Variant = "qualification"
	if r.Clients == 0 {
		r.Clients = 1
	}
	out.Clients = r.Clients
	out.Controlled = control != nil
	if r.Unlimited {
		out.Variant = "unlimited_diagnostic"
	}
	if r.Profile != nil {
		if !slices.Contains([]string{"operator", "cpu", "alloc", "wait", "branches", "cache"}, r.Profile.Kind) {
			return out, errors.New("unsupported profile lens")
		}
		out.Variant = "profile_" + r.Profile.Kind
		if r.Profile.Kind == "operator" && r.Clients > 1 {
			return out, errors.New("native operator profiles require one connection")
		}
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		out.Build = info.String()
	}
	defer func() {
		out.Finished = time.Now().UTC()
		if retErr != nil {
			out.Error = retErr.Error()
		}
	}()
	if r.Version != formatVersion || r.Engine.Threads < 1 || r.Engine.Threads > maxCPUs || r.Engine.MemoryBytes < 128<<20 || r.Repetitions < 0 || r.Repetitions > 2000 || r.QueryDeadlineNS <= 0 || r.Clients < 1 || r.Clients > 8 || r.Repetitions*r.Clients*len(r.Queries) > 4000 {
		return out, errors.New("invalid bounded worker request")
	}
	if r.MaxWindowNS < 0 || r.MaxWindowNS > int64(60*time.Second) {
		return out, errors.New("invalid diagnostic window cap")
	}
	if r.DiscardResults && (r.Operation != "queries" || r.Reference || r.Unlimited || r.Profile != nil) {
		return out, errors.New("discarded results cannot be checked or profiled")
	}
	if err := os.Mkdir(r.OutputRoot, 0750); err != nil {
		return out, fmt.Errorf("worker output must be a new directory: %w", err)
	}
	if err := publishJSON(filepath.Join(r.OutputRoot, "owner.json"), map[string]any{"purpose": "tpch-compare worker", "version": formatVersion}); err != nil {
		return out, err
	}
	d, err := loadDataset(r.DatasetRoot, r.Operation == "verify")
	if err != nil {
		return out, err
	}
	if r.Operation == "load" {
		if err := evictTree(r.DatasetRoot); err != nil {
			return out, err
		}
	}
	out.Dataset, err = identify(filepath.Join(r.DatasetRoot, "dataset.json"))
	if err != nil {
		return out, err
	}
	exe, err := os.Executable()
	if err != nil {
		return out, err
	}
	out.Binary, err = identify(exe)
	if err != nil {
		return out, err
	}
	if r.Operation == "load" && r.Engine.Name == "mo" {
		if err := createMODatabase(ctx, r.Engine); err != nil {
			return out, err
		}
	}
	db, err := openEngine(ctx, r.Engine)
	if err != nil {
		return out, err
	}
	defer func() {
		err := db.Close()
		retErr = errors.Join(retErr, err)
		if err == nil {
			out.Cleanup = "complete"
		}
	}()
	conn, err := configureConn(ctx, db, r.Engine)
	if err != nil {
		return out, err
	}
	defer func() { retErr = errors.Join(retErr, conn.Close()) }()
	if err := conn.QueryRowContext(ctx, "SELECT version()").Scan(&out.EngineVersion); err != nil {
		return out, err
	}
	out.Settings, err = effectiveSettings(ctx, conn, r.Engine)
	if err != nil {
		return out, err
	}
	switch r.Operation {
	case "fixtures":
		return out, qualifyFixtures(ctx, conn, r.OutputRoot)
	case "load":
		receipt, err := bulkLoad(ctx, conn, r.Engine, r.DatasetRoot, d)
		out.Load = &receipt
		if err == nil && r.MergeWaitMinutes > 0 && r.Engine.Name == "mo" {
			start := time.Now()
			limit := time.Duration(r.MergeWaitMinutes) * time.Minute
			receipt.MergesFinished, err = awaitMerges(ctx, conn, r.Engine.Database, d.Tables, limit)
			if err == nil {
				out.KeyOverlap, out.RepairedOverlap, err = repairKeyOverlap(ctx, conn, r.Engine.Database, d.Tables, limit)
			}
			receipt.MergeWaitNS = time.Since(start).Nanoseconds()
		}
		return out, err
	case "merges":
		out.KeyOverlap, out.RepairedOverlap, err = repairKeyOverlap(ctx, conn, r.Engine.Database, d.Tables, time.Duration(r.MergeWaitMinutes)*time.Minute)
		return out, err
	case "verify":
		for _, t := range d.Tables {
			if err := verifyTableSchema(ctx, conn, r.Engine.Name, t); err != nil {
				return out, err
			}
			if err := verifyTable(ctx, conn, r.DatasetRoot, t, d.Inputs[t.Name]); err != nil {
				return out, err
			}
		}
		return out, verifyRelationships(ctx, conn)
	case "queries":
		if r.Repetitions < 1 || len(r.Queries) < 1 || len(r.Queries) > 22 {
			return out, errors.New("nonempty bounded query selection required")
		}
		if r.Engine.Name == "mo" {
			if out.Merges, err = mergeStates(ctx, conn, r.Engine.Database, d.Tables); err != nil {
				return out, err
			}
			if out.KeyOverlap, err = keyOverlaps(ctx, conn, r.Engine.Database, d.Tables); err != nil {
				return out, err
			}
			if r.CheckKeyOverlap {
				if err := checkKeyOverlap(out.KeyOverlap); err != nil {
					return out, err
				}
			}
		}
		if r.PauseMerges && r.Engine.Name == "mo" {
			if err := pauseMerges(ctx, conn); err != nil {
				return out, err
			}
			out.Settings["automatic_merge"] = "paused"
		}
		if r.Engine.Name == "mo" {
			if out.Objects, err = countObjects(ctx, conn, r.Engine.Database, d.Tables); err != nil {
				return out, err
			}
		}
		if r.RefreshStatistics && r.Engine.Name == "mo" {
			if err := analyzeTables(ctx, conn, r.Engine.Name, d.Tables); err != nil {
				return out, err
			}
		}
		var evidence *runtimeEvidence
		if r.Profile != nil || r.MaxWindowNS > 0 {
			evidence = &runtimeEvidence{}
		}
		if r.ConsecutiveRuns {
			err = runConsecutive(ctx, conn, r, d, control, applicationIO, &out)
		} else {
			out.Queries, out.WaveNS, err = runQueryStreams(ctx, db, conn, r, d, control, evidence)
		}
		if evidence != nil {
			out.RuntimeBefore, out.RuntimeAfter = evidence.before, evidence.after
		}
		if err == nil && r.Engine.Name == "mo" {
			out.Delivered, err = runDelivered(ctx, conn, r, d)
		}
		return out, err
	default:
		return out, fmt.Errorf("unsupported worker operation %q", r.Operation)
	}
}
