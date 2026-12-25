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
	"bufio"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
)

type pairedTimes struct{ MO, DuckDB float64 }

func median(values []float64) float64 {
	v := slices.Clone(values)
	slices.Sort(v)
	n := len(v)
	if n == 0 {
		return math.NaN()
	}
	if n%2 == 1 {
		return v[n/2]
	}
	return (v[n/2-1] + v[n/2]) / 2
}
func pairedRatio(blocks [][]pairedTimes, seed uint64) (ratio, low, high float64) {
	var values []pairedTimes
	for _, block := range blocks {
		values = append(values, block...)
	}
	mo, duck := make([]float64, len(values)), make([]float64, len(values))
	for i, v := range values {
		mo[i], duck[i] = v.MO, v.DuckDB
	}
	ratio = median(duck) / median(mo)
	if len(blocks) < 2 {
		return ratio, math.NaN(), math.NaN()
	}
	rng := rand.New(rand.NewPCG(seed, seed^0x7f4a7c15))
	samples := make([]float64, 10000)
	for i := range samples {
		mo = mo[:0]
		duck = duck[:0]
		for range blocks {
			block := blocks[rng.IntN(len(blocks))]
			for _, v := range block {
				mo = append(mo, v.MO)
				duck = append(duck, v.DuckDB)
			}
		}
		samples[i] = median(duck) / median(mo)
	}
	slices.Sort(samples)
	return ratio, samples[249], samples[9749]
}

type reportCell struct {
	Trial    Trial
	Queries  map[int][][]pairedTimes
	Suites   []pairedTimes
	Failures []string
	Repeated []string
	Arms     []ArmRecord
	Workers  []WorkerReceipt
	Expected int
	Blocks   int // valid paired starts; each may hold several passes
}

func cellKey(t Trial) string {
	key := fmt.Sprintf("%s/sf%s/c%d/m%d/n%d", t.Experiment, t.Scale, t.Cores, t.MemoryBytes>>30, t.Clients)
	if len(t.Queries) == 1 {
		key += fmt.Sprintf("/q%d", t.Queries[0])
	}
	return key
}

type campaignEvidence struct {
	run       RunManifest
	frozen    Frozen
	preflight Preflight
	loads     []loadTiming
	cells     map[string]*reportCell
	seen      map[string]bool
}

// Admit recorded execution evidence once for both timing reports and profiling.
// This reads metadata, never datasets or captured query results.
func readCampaignEvidence(c Campaign, root string) (campaignEvidence, error) {
	if err := c.validate(); err != nil {
		return campaignEvidence{}, err
	}
	run, err := readJSON[RunManifest](filepath.Join(root, "run.json"))
	if err != nil {
		return campaignEvidence{}, err
	}
	if run.Version != formatVersion {
		return campaignEvidence{}, errors.New("unsupported run format")
	}
	if err := run.Frozen.verify(c.Root); err != nil {
		return campaignEvidence{}, err
	}
	f, err := readJSON[Frozen](filepath.Join(c.Root, run.Frozen.Path))
	if err != nil {
		return campaignEvidence{}, err
	}
	if f.Version != formatVersion {
		return campaignEvidence{}, errors.New("unsupported frozen format")
	}
	if err := f.Preflight.verify(c.Root); err != nil {
		return campaignEvidence{}, err
	}
	p, err := readJSON[Preflight](filepath.Join(c.Root, f.Preflight.Path))
	if err != nil {
		return campaignEvidence{}, err
	}
	if err := verifyCampaignConfig(c, p); err != nil {
		return campaignEvidence{}, err
	}
	if !reflect.DeepEqual(f.Trials, schedule(c)) {
		return campaignEvidence{}, errors.New("frozen schedule differs from the declared campaign")
	}
	if len(run.Pairs) > len(f.Trials) {
		return campaignEvidence{}, errors.New("unexpected extra paired blocks")
	}
	loads, err := readLoads(c, f, p)
	if err != nil {
		return campaignEvidence{}, err
	}
	seen := map[string]bool{}
	versions := map[string]string{}
	cells := map[string]*reportCell{}
	for _, t := range f.Trials {
		key := cellKey(t)
		if cells[key] == nil {
			cells[key] = &reportCell{Trial: t, Queries: map[int][][]pairedTimes{}}
		}
		cells[key].Expected++
	}
	for _, pin := range run.Pairs {
		if err := pin.verify(root); err != nil {
			return campaignEvidence{}, err
		}
		path := filepath.Join(root, pin.Path)
		pair, err := readJSON[PairRecord](path)
		if err != nil {
			return campaignEvidence{}, err
		}
		if seen[pair.Trial.ID] {
			return campaignEvidence{}, errors.New("duplicate paired block")
		}
		seen[pair.Trial.ID] = true
		index := slices.IndexFunc(f.Trials, func(t Trial) bool { return t.ID == pair.Trial.ID })
		if index < 0 || !reflect.DeepEqual(pair.Trial, f.Trials[index]) {
			return campaignEvidence{}, errors.New("paired block does not match frozen schedule")
		}
		key := cellKey(pair.Trial)
		cell := cells[key]
		for _, repeated := range pair.Repeated {
			cell.Repeated = append(cell.Repeated, pair.Trial.ID+"/"+repeated)
		}
		if pair.Status != "pass" || pair.Error != "" {
			cell.Failures = append(cell.Failures, pair.Trial.ID+": "+pair.Error)
			continue
		}
		receipts := map[string]WorkerReceipt{}
		for _, engine := range []string{"mo", "duckdb"} {
			record, ok := pair.Arms[engine]
			if !ok {
				return campaignEvidence{}, errors.New("paired arm missing")
			}
			if record.Version != formatVersion || record.Engine != engine || !reflect.DeepEqual(record.Trial, pair.Trial) {
				return campaignEvidence{}, errors.New("paired arm differs from frozen trial")
			}
			armRoot := filepath.Join(filepath.Dir(path), engine)
			receipt, _, err := readArm(armRoot, record)
			if err != nil {
				return campaignEvidence{}, err
			}
			if err := record.Request.verify(armRoot); err != nil {
				return campaignEvidence{}, err
			}
			request, err := readJSON[WorkerRequest](filepath.Join(armRoot, record.Request.Path))
			if err != nil {
				return campaignEvidence{}, err
			}
			prepared, ok := f.Prepared[pair.Trial.Scale][engine]
			if !ok || prepared.Deployment.Engine.Name != engine {
				return campaignEvidence{}, errors.New("frozen deployment missing or differs from paired engine")
			}
			expected := scoredRequest(c, f, pair.Trial)
			expected.Engine = prepared.Deployment.Engine
			expected.Engine.Threads, expected.Engine.MemoryBytes = pair.Trial.Cores, pair.Trial.MemoryBytes
			expected.DatasetRoot = c.Datasets[pair.Trial.Scale]
			// Capture locations are artifact bookkeeping, not frozen workload.
			// Reporting archived receipts does not require result captures.
			expected.OutputRoot = request.OutputRoot
			if !reflect.DeepEqual(request, expected) {
				return campaignEvidence{}, errors.New("worker request differs from frozen trial")
			}
			if err := verifyScoredWorker(pair.Trial, engine, p, receipt); err != nil {
				return campaignEvidence{}, err
			}
			if err := verifyTrialQueries(pair.Trial, f, request, receipt); err != nil {
				return campaignEvidence{}, err
			}
			if engine == "mo" && len(receipt.Delivered) != len(request.DeliveredQueries)*request.Repetitions {
				return campaignEvidence{}, errors.New("plain query timings are incomplete")
			}
			if value, ok := receipt.Settings["enable_huge_pages"]; engine == "mo" && ok && c.MOHugePages != (value == "1") {
				return campaignEvidence{}, fmt.Errorf("%s: MO ran with enable_huge_pages=%s", pair.Trial.ID, value)
			}
			if c.preparesHost(pair.Trial, request.Operation) && (record.HostPrepared == nil || record.HostPrepared.HugeFreeBytes < uint64(c.HugeFreeBytes)) {
				return campaignEvidence{}, fmt.Errorf("%s %s: host memory preparation receipt is missing or insufficient", pair.Trial.ID, engine)
			}
			if engine == "mo" && record.MOCacheBytes != c.moCacheBytes(pair.Trial) {
				return campaignEvidence{}, fmt.Errorf("%s: MO cache size differs from campaign", pair.Trial.ID)
			}
			if err := c.checkWindowReads(record); err != nil {
				return campaignEvidence{}, fmt.Errorf("%s %s: %w", pair.Trial.ID, engine, err)
			}
			if err := verifyScoredResources(c, record); err != nil {
				return campaignEvidence{}, fmt.Errorf("%s %s: %w", pair.Trial.ID, engine, err)
			}
			if version, ok := versions[engine]; ok && version != receipt.EngineVersion {
				return campaignEvidence{}, fmt.Errorf("%s version differs between arms", engine)
			}
			versions[engine] = receipt.EngineVersion
			if c.ConsecutiveRuns {
				if len(receipt.First) != len(pair.Trial.Queries) {
					return campaignEvidence{}, errors.New("first runs are incomplete")
				}
				for _, q := range receipt.Queries {
					if c.RequireNoReads && q.ReadBytes != 0 {
						return campaignEvidence{}, fmt.Errorf("%s: a warm run of Q%d read storage", engine, q.Query)
					}
				}
			}
			receipts[engine] = receipt
			cell.Workers = append(cell.Workers, receipt)
			cell.Arms = append(cell.Arms, record)
		}
		a, b := receipts["mo"], receipts["duckdb"]
		if len(a.Queries) != len(b.Queries) {
			return campaignEvidence{}, errors.New("paired stream sizes differ")
		}
		blockTimes := map[int][]pairedTimes{}
		for i, x := range a.Queries {
			y := b.Queries[i]
			if x.Query < 1 || x.Query > 22 || x.Query != y.Query || x.Stream != y.Stream || x.Repetition != y.Repetition || x.Error != "" || y.Error != "" || x.Capture.ElapsedNS <= 0 || y.Capture.ElapsedNS <= 0 {
				return campaignEvidence{}, errors.New("invalid paired query timing")
			}
			blockTimes[x.Query] = append(blockTimes[x.Query], pairedTimes{float64(x.Capture.ElapsedNS) / 1e9, float64(y.Capture.ElapsedNS) / 1e9})
		}
		for q, values := range blockTimes {
			cell.Queries[q] = append(cell.Queries[q], values)
		}
		cell.Blocks++
		if pair.Trial.Repetitions > 1 {
			cell.Suites = append(cell.Suites, passTimes(a, b, pair.Trial.Repetitions)...)
		} else {
			cell.Suites = append(cell.Suites, pairedTimes{float64(a.WaveNS) / 1e9, float64(b.WaveNS) / 1e9})
		}
	}
	return campaignEvidence{run: run, frozen: f, preflight: p, loads: loads, cells: cells, seen: seen}, nil
}

func reportCampaign(config, root, output string) (retErr error) {
	c, err := readJSON[Campaign](config)
	if err != nil {
		return err
	}
	evidence, err := readCampaignEvidence(c, root)
	if err != nil {
		return err
	}
	run, f, p, cells, loads := evidence.run, evidence.frozen, evidence.preflight, evidence.cells, evidence.loads
	seen := evidence.seen
	if err := os.Mkdir(output, 0750); err != nil {
		return err
	}
	mdFile, err := os.OpenFile(filepath.Join(output, "report.md"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, mdFile.Close()) }()
	md := bufio.NewWriter(mdFile)
	table, err := os.OpenFile(filepath.Join(output, "queries.csv"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, table.Close()) }()
	writer := csv.NewWriter(table)
	defer writer.Flush()
	if err := writer.Write([]string{"cell", "query", "samples", "mo_median_s", "duckdb_median_s", "duckdb_over_mo", "ratio_ci95_low", "ratio_ci95_high", "cell_status", "mo_mean_s", "duckdb_mean_s"}); err != nil {
		return err
	}
	status := "complete"
	if len(run.Pairs) != len(f.Trials) || run.Error != "" {
		status = "incomplete"
	}
	for _, cell := range cells {
		if len(cell.Failures) > 0 || cell.Blocks != cell.Expected {
			status = "incomplete"
		}
	}
	_, _ = fmt.Fprintf(md, "# MatrixOne versus DuckDB TPC-H\n\nMode: %s. Run status: **%s**. Completed paired blocks: %d/%d.\n", c.Mode, status, len(run.Pairs), len(f.Trials))
	if !c.ConsecutiveRuns {
		_, _ = fmt.Fprintln(md, "\nSpeedup is DuckDB / MO; values above 1 favor MO. Scales, cache conditions and budgets are separate.")
	}
	_, _ = fmt.Fprintln(md, "\nThis benchmark does not perform correctness verification. Completion describes execution and collection of timing samples.")
	_, _ = fmt.Fprintf(md, "\nMO source: `%s`. MO binary SHA-256: `%s`. Worker SHA-256: `%s`.\n\nApplication CPUs: `%s`; controller CPUs: `%s`; primary memory: %d bytes; disk allowance: %d bytes/engine.\n\nMO build: `%s`.\n", c.MORevision, p.MO.SHA256, p.Worker.SHA256, cpuSet(c.CPUs), cpuSet(c.ControllerCPUs), c.MemoryBytes, c.DiskBytes, c.MOBuild)
	cache := "launch template default"
	if c.MOCacheBytes > 0 {
		cache = fmt.Sprintf("%d bytes at the primary budget, proportional below it", c.MOCacheBytes)
	}
	results := "read, converted and captured inside the query clock"
	if c.DiscardResults {
		results = "not delivered to the worker (MO runs PERFORM); the clock covers complete execution on an open connection"
	}
	_, _ = fmt.Fprintf(md, "\nMO memory cache: %s. Results: %s.\n", cache, results)
	_, _ = fmt.Fprintf(md, "\nMO enable_huge_pages set: %t. MO automatic aggregation spill: %t. Background work settled, MO merges paused: %t. MO statistics refreshed after each warm start: %t. Host memory prepared before each query arm: %d bytes in blocks of a huge page or more. Application CPUs may span several L3 caches: %t.\n", c.MOHugePages, c.MOAutoSpill, c.SettleBackground, c.RefreshMOStatistics, c.HugeFreeBytes, c.AllowMultipleL3)
	_, _ = fmt.Fprintf(md, "\nTransparent huge pages on this host: %s. In madvise mode only MO asks for them.\n", strings.TrimSpace(p.Hardware[thpModeFile]))
	for _, engine := range slices.Sorted(maps.Keys(c.ReuseData)) {
		_, _ = fmt.Fprintf(md, "\nThe %s data was loaded earlier, by the campaign in `%s`.\n", engine, c.ReuseData[engine])
	}
	for _, load := range loads {
		if load.engine == "mo" && load.timing.MergeWaitNS > 0 {
			_, _ = fmt.Fprintf(md, "\nSF%s: after loading, MO ran %.0f minutes for its merges; all finished: %t.\n", load.scale, float64(load.timing.MergeWaitNS)/6e10, load.timing.MergesFinished)
		}
		for _, table := range slices.Sorted(maps.Keys(load.repaired)) {
			if share := load.repaired[table]; clusteredTables[table] != "" && share > maxKeyOverlap {
				_, _ = fmt.Fprintf(md, "\nSF%s: MO's merges had left %.1f%% of the key range of %s in more than one object, which slows %s. The tool merged those objects again before measuring.\n", load.scale, 100*share, table, clusteredTables[table])
			}
		}
	}
	_, _ = fmt.Fprintf(md, "\nCPU binding and storage I/O accounting: %s.\n", isolation(cells))
	keys := make([]string, 0, len(cells))
	for key := range cells {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for _, key := range keys {
		cell := cells[key]
		cellStatus := "complete"
		if len(cell.Failures) > 0 || cell.Blocks != cell.Expected {
			cellStatus = "incomplete"
		}
		_, _ = fmt.Fprintf(md, "\n## %s\n\nStatus: %s. Valid paired blocks: %d.\n", key, cellStatus, cell.Blocks)
		// Consecutive runs have their own table; queries.csv keeps these columns.
		rows := io.Writer(md)
		if c.ConsecutiveRuns {
			rows = io.Discard
			if cellStatus == "complete" {
				if err := writeWarm(md, output, cell); err != nil {
					return err
				}
			}
		}
		_, _ = fmt.Fprint(rows, "\n| Query | MO mean s | DuckDB mean s | MO median s | DuckDB median s | DuckDB / MO (medians) | 95% paired CI | Samples |\n|---|---:|---:|---:|---:|---:|---:|---:|\n")
		var moMedians, duckMedians []float64
		var logs []float64
		meanMO, meanDuck := 0.0, 0.0
		for _, q := range cell.Trial.Queries {
			blocks := cell.Queries[q]
			var values []pairedTimes
			for _, block := range blocks {
				values = append(values, block...)
			}
			if len(values) == 0 || cellStatus != "complete" {
				_, _ = fmt.Fprintf(rows, "| Q%d | N/A | N/A | N/A | N/A | N/A | N/A | 0 |\n", q)
				if err := writer.Write([]string{key, strconv.Itoa(q), strconv.Itoa(len(values)), "N/A", "N/A", "N/A", "N/A", "N/A", cellStatus, "N/A", "N/A"}); err != nil {
					return err
				}
				continue
			}
			mo, duck := make([]float64, len(values)), make([]float64, len(values))
			for i, v := range values {
				mo[i], duck[i] = v.MO, v.DuckDB
			}
			mm, dm := median(mo), median(duck)
			ratio, low, high := pairedRatio(blocks, c.Seed)
			meanMO, meanDuck = meanMO+mean(mo), meanDuck+mean(duck)
			moMedians = append(moMedians, mm)
			duckMedians = append(duckMedians, dm)
			logs = append(logs, math.Log(ratio))
			_, _ = fmt.Fprintf(rows, "| Q%d | %.6f | %.6f | %.6f | %.6f | %.3f | %s–%s | %d |\n", q, mean(mo), mean(duck), mm, dm, ratio, fmtNumber(low), fmtNumber(high), len(values))
			if err := writer.Write([]string{key, strconv.Itoa(q), strconv.Itoa(len(values)), fmtNumber(mm), fmtNumber(dm), fmtNumber(ratio), fmtNumber(low), fmtNumber(high), cellStatus, fmtNumber(mean(mo)), fmtNumber(mean(duck))}); err != nil {
				return err
			}
		}
		if cellStatus == "complete" && len(cell.Trial.Queries) == 22 && len(cell.Suites) > 0 {
			mo, duck := make([]float64, len(cell.Suites)), make([]float64, len(cell.Suites))
			for i, v := range cell.Suites {
				mo[i], duck[i] = v.MO, v.DuckDB
			}
			sumMO, sumDuck, logSum := 0.0, 0.0, 0.0
			for _, v := range moMedians {
				sumMO += v
			}
			for _, v := range duckMedians {
				sumDuck += v
			}
			for _, v := range logs {
				logSum += v
			}
			_, _ = fmt.Fprintf(rows, "\nMedian complete suite/wave: MO %.6f s; DuckDB %.6f s. Sum of query medians: MO %.6f s; DuckDB %.6f s. Query speedup geometric mean: %.3f.\n", median(mo), median(duck), sumMO, sumDuck, math.Exp(logSum/float64(len(logs))))
			_, _ = fmt.Fprintf(rows, "\nSum of query means: MO %.6f s; DuckDB %.6f s; DuckDB / MO %.3f.\n\nComplete passes, MO: %s s. DuckDB: %s s.\n", meanMO, meanDuck, meanDuck/meanMO, listSeconds(mo), listSeconds(duck))
			if cell.Blocks == 1 {
				_, _ = fmt.Fprintln(md, "\nEach engine was started once, so the variation between starts is not covered.")
			}
		}
		writeWorkers(md, cell)
		if len(cell.Arms) > 0 {
			_, _ = fmt.Fprintf(md, "\nLargest storage read in one scored window: MO %d bytes; DuckDB %d bytes. Largest storage write: MO %d bytes; DuckDB %d bytes.\n", maxWindowRead(cell.Arms, "mo"), maxWindowRead(cell.Arms, "duckdb"), maxWindowWrite(cell.Arms, "mo"), maxWindowWrite(cell.Arms, "duckdb"))
			for _, repeated := range cell.Repeated {
				_, _ = fmt.Fprintf(md, "\n- Replaced arm: %s\n", strings.ReplaceAll(repeated, "\n", " "))
			}
		}
		for _, a := range cell.Arms {
			if a.Trailing.Affinity == nil {
				continue
			}
			for _, change := range a.Trailing.Affinity.Narrowed {
				_, _ = fmt.Fprintf(md, "\n- %s %s: a thread restricted itself to a part of the application CPUs: %s\n", a.Trial.ID, a.Engine, strings.ReplaceAll(change, "\n", " "))
			}
		}
		for _, failure := range cell.Failures {
			_, _ = fmt.Fprintf(md, "\n- Failed block: %s\n", strings.ReplaceAll(failure, "\n", " "))
		}
	}
	for _, t := range f.Trials {
		if !seen[t.ID] {
			_, _ = fmt.Fprintf(md, "\nMissing paired block: `%s`.\n", t.ID)
		}
	}
	_, _ = fmt.Fprintln(md, "\nCPU and peak memory belong to whole measured windows. Per-query resource attribution requires the dedicated profiling replays; operator timings are not OS CPU time. Tail percentiles require larger per-query samples.")
	writer.Flush()
	return errors.Join(writer.Error(), writeWindows(output, cells), writeLoads(md, loads))
}

func mean(values []float64) float64 {
	sum := 0.0
	for _, v := range values {
		sum += v
	}
	return sum / float64(len(values))
}

func listSeconds(values []float64) string {
	out := make([]string, len(values))
	for i, v := range values {
		out[i] = fmt.Sprintf("%.3f", v)
	}
	return strings.Join(out, ", ")
}

// writeWarm writes the main result of consecutive runs, to the report and warm.md.
func writeWarm(report io.Writer, output string, cell *reportCell) (retErr error) {
	f, err := os.OpenFile(filepath.Join(output, "warm.md"), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0600)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, f.Close()) }()
	first, warm := map[string]map[int][]float64{}, map[string]map[int][]float64{}
	var replaced []string
	for _, r := range cell.Workers {
		if first[r.Engine] == nil {
			first[r.Engine], warm[r.Engine] = map[int][]float64{}, map[int][]float64{}
		}
		for _, q := range r.First {
			first[r.Engine][q.Query] = append(first[r.Engine][q.Query], float64(q.Capture.ElapsedNS)/1e6)
		}
		for _, q := range r.Queries {
			warm[r.Engine][q.Query] = append(warm[r.Engine][q.Query], float64(q.Capture.ElapsedNS)/1e6)
		}
		for _, q := range r.Replaced {
			replaced = append(replaced, fmt.Sprintf("%s Q%d (%.1f ms, %d bytes)", r.Engine, q.Query, float64(q.Capture.ElapsedNS)/1e6, q.ReadBytes))
		}
	}
	w := io.MultiWriter(report, f)
	_, _ = fmt.Fprintf(w, "\nSF%s, %d CPUs, %d GiB. Each query ran %d times in a row: the first run is listed alone, and warm is the average of the others. The difference is MO / DuckDB - 1, so a negative value means that MO is faster. Before its first runs MO collects statistics, which loads part of the data, so the first runs of the engines are not comparable.\n\n| Query | MO warm ms | DuckDB warm ms | Difference | MO first ms | DuckDB first ms |\n|---|---:|---:|---:|---:|---:|\n", cell.Trial.Scale, cell.Trial.Cores, cell.Trial.MemoryBytes>>30, cell.Trial.Repetitions+1)
	var total [4]float64
	line := func(name string, v [4]float64) {
		_, _ = fmt.Fprintf(w, "| %s | %.1f | %.1f | %+.1f%% | %.1f | %.1f |\n", name, v[0], v[1], (v[0]/v[1]-1)*100, v[2], v[3])
	}
	for _, q := range cell.Trial.Queries {
		v := [4]float64{mean(warm["mo"][q]), mean(warm["duckdb"][q]), mean(first["mo"][q]), mean(first["duckdb"][q])}
		for i := range total {
			total[i] += v[i]
		}
		line(fmt.Sprintf("Q%d", q), v)
	}
	line("**Total**", total)
	if len(replaced) > 0 {
		_, _ = fmt.Fprintf(w, "\nWarm runs that read storage and were run again: %s.\n", strings.Join(replaced, "; "))
	}
	return nil
}

// writeWorkers prints what the engines reported about themselves, once per
// distinct content, and MO's times of plain queries.
func writeWorkers(w io.Writer, cell *reportCell) {
	printed := map[string]bool{}
	delivered := map[int][]float64{}
	for _, r := range cell.Workers {
		line := fmt.Sprintf("- %s `%s`, effective settings: %s", r.Engine, r.EngineVersion, listMap(r.Settings))
		if r.Objects != nil {
			line += "; objects per table: " + listMap(r.Objects)
		}
		if r.Merges != nil {
			var open []string
			for _, table := range slices.Sorted(maps.Keys(r.Merges)) {
				if m := r.Merges[table]; m.Queued > 0 || m.LevelZero > 1 {
					open = append(open, fmt.Sprintf("%s (%d queued, %d objects in level 0)", table, m.Queued, m.LevelZero))
				}
			}
			line += "; tables with possible merges when measured: "
			if len(open) == 0 {
				line += "none"
			}
			line += strings.Join(open, ", ")
		}
		if r.KeyOverlap != nil {
			line += "; key range in more than one object:"
			for _, table := range slices.Sorted(maps.Keys(r.KeyOverlap)) {
				line += fmt.Sprintf(" %s %.1f%%", table, 100*r.KeyOverlap[table])
			}
		}
		if !printed[line] {
			printed[line] = true
			_, _ = fmt.Fprintf(w, "\n%s\n", line)
		}
		for _, q := range r.Delivered {
			delivered[q.Query] = append(delivered[q.Query], float64(q.Capture.ElapsedNS)/1e9)
		}
	}
	for _, q := range slices.Sorted(maps.Keys(delivered)) {
		_, _ = fmt.Fprintf(w, "\n- MO Q%d as a plain query, with its result encoded and sent: mean %.6f s of %d.\n", q, mean(delivered[q]), len(delivered[q]))
	}
}

func listMap[V any](m map[string]V) string {
	var out []string
	for _, key := range slices.Sorted(maps.Keys(m)) {
		out = append(out, fmt.Sprintf("%s=%v", key, m[key]))
	}
	return strings.Join(out, ", ")
}

// isolation names the mechanism that held the scored arms on their CPUs.
func isolation(cells map[string]*reportCell) string {
	affinity, cgroup := false, false
	for _, cell := range cells {
		for _, a := range cell.Arms {
			affinity = affinity || a.After.Affinity != nil
			cgroup = cgroup || a.After.Affinity == nil
		}
	}
	switch {
	case affinity && cgroup:
		return "differs between arms; see their receipts"
	case affinity:
		return "process CPU affinity, checked on every thread each second, and process I/O counters, because the cpuset and io cgroup controllers were not delegated"
	case cgroup:
		return "cgroup cpuset and io controllers"
	default:
		return "no scored arms"
	}
}

// maxWindowRead is zero only if no scored window of the engine read from storage.
func maxWindowRead(arms []ArmRecord, engine string) (most uint64) {
	for _, a := range arms {
		if a.Engine == engine {
			most = max(most, a.After.ReadBytes-a.Before.ReadBytes)
		}
	}
	return most
}

func maxWindowWrite(arms []ArmRecord, engine string) (most uint64) {
	for _, a := range arms {
		if a.Engine == engine {
			most = max(most, a.After.WriteBytes-a.Before.WriteBytes)
		}
	}
	return most
}

// hostWindow lists free memory in huge-page blocks before the window and the
// host's huge page, compaction and swap events during it.
func hostWindow(a ArmRecord) []string {
	keys := []string{"thp_fault_alloc", "thp_fault_fallback", "compact_stall", "pswpin", "pswpout"}
	out := make([]string, 2+len(keys))
	for i := range out {
		out[i] = "N/A"
	}
	if a.HostBefore == nil || a.HostAfter == nil {
		return out
	}
	out[0] = strconv.FormatUint(a.HostBefore.HugeFreeBytes, 10)
	for i, key := range keys {
		before, ok := a.HostBefore.Counters[key]
		after, ok2 := a.HostAfter.Counters[key]
		if ok && ok2 && after >= before {
			out[i+1] = strconv.FormatUint(after-before, 10)
		}
	}
	// CPU time of the host outside the application includes the controller.
	if host := a.HostBefore.CPU; host.TotalUsec > 0 && a.HostAfter.CPU.BusyUsec >= host.BusyUsec {
		other := float64(a.HostAfter.CPU.BusyUsec-host.BusyUsec) - float64(a.After.CPUUsec-a.Before.CPUUsec)
		out[len(out)-1] = fmtNumber(max(other, 0) / 1e6)
	}
	return out
}

func writeWindows(output string, cells map[string]*reportCell) (retErr error) {
	f, err := os.OpenFile(filepath.Join(output, "windows.csv"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, f.Close()) }()
	w := csv.NewWriter(f)
	defer w.Flush()
	if err := w.Write([]string{"trial", "engine", "cpu_seconds", "memory_peak_bytes", "peak_scope", "read_bytes", "write_bytes", "disk_after_cleanup_bytes", "startup_seconds", "startup_to_result_seconds", "host_huge_free_before_bytes", "host_thp_fault_alloc", "host_thp_fault_fallback", "host_compact_stall", "host_swap_in_pages", "host_swap_out_pages", "other_cpu_seconds"}); err != nil {
		return err
	}
	keys := make([]string, 0, len(cells))
	for key := range cells {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for _, key := range keys {
		for _, a := range cells[key].Arms {
			peak := "N/A"
			if a.After.PeakQuality == "window" {
				peak = strconv.FormatUint(a.After.PeakBytes, 10)
			}
			if err := w.Write(append([]string{a.Trial.ID, a.Engine, fmtNumber(float64(a.After.CPUUsec-a.Before.CPUUsec) / 1e6), peak, a.After.PeakQuality, strconv.FormatUint(a.After.ReadBytes-a.Before.ReadBytes, 10), strconv.FormatUint(a.After.WriteBytes-a.Before.WriteBytes, 10), strconv.FormatInt(a.DiskBytes, 10), fmtNumber(float64(a.StartupNS) / 1e9), fmtNumber(float64(a.StartupToResultNS) / 1e9)}, hostWindow(a)...)); err != nil {
				return err
			}
		}
	}
	w.Flush()
	return w.Error()
}

// Admit all resource evidence before collecting scores or creating report files.
// Cgroups can be reused, so OOM counters may start above zero but cannot change.
func verifyScoredResources(c Campaign, a ArmRecord) error {
	previous := a.Before
	for _, snapshot := range []struct {
		name  string
		usage Usage
	}{{"before", a.Before}, {"after", a.After}, {"after cleanup", a.Trailing}} {
		u := snapshot.usage
		if err := verifyResourceCaps(c, a.Trial, u); err != nil {
			return fmt.Errorf("%s: %w", snapshot.name, err)
		}
		if u.CPUUsec < previous.CPUUsec || u.ReadBytes < previous.ReadBytes || u.WriteBytes < previous.WriteBytes || u.OOMKills < previous.OOMKills {
			return fmt.Errorf("%s resource counter moved backwards", snapshot.name)
		}
		if u.OOMKills != a.Before.OOMKills {
			return fmt.Errorf("%s application cgroup reported an OOM kill", snapshot.name)
		}
		previous = u
	}
	return nil
}

func verifyResourceCaps(c Campaign, trial Trial, u Usage) error {
	if trial.Cores < 1 || trial.Cores > len(c.CPUs) {
		return errors.New("CPU cap receipt differs from campaign")
	}
	if strings.TrimSpace(u.Raw["memory.max"]) != strconv.FormatInt(trial.MemoryBytes, 10) || strings.TrimSpace(u.Raw["memory.swap.max"]) != "0" {
		return errors.New("resource cap receipt is missing or differs")
	}
	expected := slices.Clone(c.CPUs[:trial.Cores])
	slices.Sort(expected)
	raw := u.Raw["cpuset.cpus.effective"]
	if u.Affinity != nil {
		if u.Affinity.Threads < 1 || len(u.Affinity.Escaped) > 0 {
			return errors.New("CPU affinity was not checked or did not hold")
		}
		raw = u.Affinity.CPUs
	}
	cpus, err := parseCPUSet(raw)
	slices.Sort(cpus)
	if err != nil || !slices.Equal(cpus, expected) {
		return errors.New("CPU cap receipt is missing or differs")
	}
	return nil
}

type loadTiming struct {
	scale, engine string
	replicate     int
	timing        LoadReceipt
	diskBytes     int64
	repaired      map[string]float64 // key range overlap before a repair
}

// Resolve every required load receipt before report publication. Database images,
// source data and executables may have been archived; only receipts are read.
func readLoads(c Campaign, f Frozen, p Preflight) ([]loadTiming, error) {
	if len(f.Prepared) != len(c.Datasets) {
		return nil, errors.New("load preparation differs from campaign")
	}
	var loads []loadTiming
	for _, sf := range []string{"1", "10", "100"} {
		if _, required := c.Datasets[sf]; !required {
			continue
		}
		if len(f.Prepared[sf]) != 2 {
			return nil, errors.New("load preparation differs from campaign")
		}
		for _, engine := range []string{"mo", "duckdb"} {
			prepared, ok := f.Prepared[sf][engine]
			if !ok {
				return nil, errors.New("load preparation differs from campaign")
			}
			if !reflect.DeepEqual(prepared.Deployment, loadDeployment(c, sf, engine, 1)) {
				return nil, errors.New("load deployment differs from campaign")
			}
			if len(prepared.Loads) != c.loadReplicates() {
				return nil, errors.New("load replicate count differs from campaign")
			}
			for i, pin := range prepared.Loads {
				source, sourcePreflight := c, p
				if c.ReuseData[engine] != "" {
					var err error
					if source, sourcePreflight, err = reusedCampaign(c, p, engine); err != nil {
						return nil, fmt.Errorf("SF%s %s reused data: %w", sf, engine, err)
					}
				}
				load, err := readLoad(source, sourcePreflight, sf, engine, i+1, pin)
				if err != nil {
					return nil, fmt.Errorf("SF%s %s load %d: %w", sf, engine, i+1, err)
				}
				if prepared.Merges.Path != "" {
					if load.repaired, err = readRepair(c.Root, prepared.Merges); err != nil {
						return nil, fmt.Errorf("SF%s merge check: %w", sf, err)
					}
				}
				loads = append(loads, load)
			}
		}
	}
	return loads, nil
}

// readRepair returns the overlap that the merge check of reused data repaired, if any.
func readRepair(root string, pin FileID) (map[string]float64, error) {
	if err := pin.verify(root); err != nil {
		return nil, err
	}
	path := filepath.Join(root, pin.Path)
	record, err := readJSON[ArmRecord](path)
	if err != nil {
		return nil, err
	}
	receipt, _, err := readArm(filepath.Dir(path), record)
	return receipt.RepairedOverlap, err
}

func readLoad(c Campaign, p Preflight, scale, engine string, rep int, pin FileID) (loadTiming, error) {
	if err := pin.verify(c.Root); err != nil {
		return loadTiming{}, err
	}
	path := filepath.Join(c.Root, pin.Path)
	a, err := readJSON[ArmRecord](path)
	if err != nil {
		return loadTiming{}, err
	}
	trial := loadTrial(c, scale, engine, rep)
	if a.Version != formatVersion || a.Engine != engine || !reflect.DeepEqual(a.Trial, trial) {
		return loadTiming{}, errors.New("load arm differs from campaign")
	}
	root := filepath.Dir(path)
	receipt, _, err := readArm(root, a)
	if err != nil {
		return loadTiming{}, err
	}
	if err := a.Request.verify(root); err != nil {
		return loadTiming{}, err
	}
	request, err := readJSON[WorkerRequest](filepath.Join(root, a.Request.Path))
	if err != nil {
		return loadTiming{}, err
	}
	expected := loadRequest(c, scale, loadDeployment(c, scale, engine, rep))
	expected.OutputRoot = request.OutputRoot
	if !reflect.DeepEqual(request, expected) {
		return loadTiming{}, errors.New("load request differs from campaign")
	}
	if err := verifyWorker(scale, engine, p, receipt); err != nil {
		return loadTiming{}, err
	}
	if receipt.Variant != "qualification" || receipt.Clients != 1 || receipt.Controlled || receipt.WaveNS != 0 || len(receipt.Queries) != 0 {
		return loadTiming{}, errors.New("load worker differs from expected operation")
	}
	if receipt.Load == nil || receipt.Load.SchemaNS <= 0 || receipt.Load.LoadNS <= 0 || receipt.Load.StatisticsNS <= 0 || receipt.Load.CheckpointNS <= 0 {
		return loadTiming{}, errors.New("load timing receipt is missing or invalid")
	}
	// Load operations have no query gate or measured-window snapshots. The
	// controller records their actual caps at cleanup and rejects nonzero OOM
	// counts for these operations, which have no baseline window snapshot.
	if err := verifyResourceCaps(c, trial, a.Trailing); err != nil {
		return loadTiming{}, err
	}
	if a.Trailing.OOMKills != 0 {
		return loadTiming{}, errors.New("load application cgroup reported an OOM kill")
	}
	if a.DiskBytes < 0 || a.DiskBytes > c.DiskBytes {
		return loadTiming{}, errors.New("load disk footprint differs from campaign allowance")
	}
	return loadTiming{scale: scale, engine: engine, replicate: rep, timing: *receipt.Load, diskBytes: a.DiskBytes, repaired: receipt.RepairedOverlap}, nil
}

func writeLoads(w *bufio.Writer, loads []loadTiming) error {
	_, _ = fmt.Fprintln(w, "\n## Data preparation\n\n| Scale | Engine | Load replicate | Schema s | Load s | Statistics s | Checkpoint s | Allocated bytes after cleanup |\n|---|---|---:|---:|---:|---:|---:|---:|")
	for _, load := range loads {
		v := load.timing
		_, _ = fmt.Fprintf(w, "| %s | %s | %d | %.6f | %.6f | %.6f | %.6f | %d |\n", load.scale, load.engine, load.replicate, float64(v.SchemaNS)/1e9, float64(v.LoadNS)/1e9, float64(v.StatisticsNS)/1e9, float64(v.CheckpointNS)/1e9, load.diskBytes)
	}
	return w.Flush()
}

// passTimes adds up the query times of each scored pass in one start.
func passTimes(mo, duck WorkerReceipt, repetitions int) []pairedTimes {
	out := make([]pairedTimes, repetitions)
	for i, q := range mo.Queries {
		out[q.Repetition].MO += float64(q.Capture.ElapsedNS) / 1e9
		out[duck.Queries[i].Repetition].DuckDB += float64(duck.Queries[i].Capture.ElapsedNS) / 1e9
	}
	return out
}

func verifyTrialQueries(t Trial, f Frozen, request WorkerRequest, receipt WorkerReceipt) error {
	repetitions := max(t.Repetitions, 1)
	if t.Experiment == "concurrency" {
		repetitions = f.WaveRepetitions[t.Clients]
	}
	if t.Clients < 1 || t.Clients > 8 || len(t.Queries) < 1 || len(t.Queries) > 22 ||
		repetitions < 1 || repetitions > 2000 || repetitions > 4000/t.Clients/len(t.Queries) {
		return errors.New("invalid frozen query workload")
	}
	if request.Version != formatVersion || request.Operation != "queries" ||
		request.Clients != t.Clients || request.Repetitions != repetitions ||
		!slices.Equal(request.Queries, t.Queries) {
		return errors.New("worker request differs from frozen trial")
	}
	if len(receipt.Queries) != len(t.Queries)*t.Clients*repetitions {
		return errors.New("partial query stream cannot supply a suite score")
	}
	type identity struct{ query, stream, repetition int }
	seen := make(map[identity]bool, len(receipt.Queries))
	for _, q := range receipt.Queries {
		id := identity{q.Query, q.Stream, q.Repetition}
		if !slices.Contains(t.Queries, q.Query) || q.Stream < 0 || q.Stream >= t.Clients ||
			q.Repetition < 0 || q.Repetition >= repetitions || seen[id] {
			return errors.New("query identities do not cover frozen trial")
		}
		seen[id] = true
	}
	return nil
}

func verifyScoredWorker(t Trial, engine string, p Preflight, receipt WorkerReceipt) error {
	if err := verifyWorker(t.Scale, engine, p, receipt); err != nil {
		return err
	}
	if receipt.Variant != "qualification" {
		return errors.New("worker variant cannot supply scored timing")
	}
	if receipt.Clients != t.Clients {
		return errors.New("worker client count differs from frozen trial")
	}
	if !receipt.Controlled || receipt.WaveNS <= 0 {
		return errors.New("standalone/incomplete worker cannot supply scored timing")
	}
	return nil
}

func verifyWorker(scale, engine string, p Preflight, receipt WorkerReceipt) error {
	if receipt.Version != formatVersion {
		return errors.New("worker receipt version differs")
	}
	if receipt.Error != "" || receipt.Cleanup != "complete" {
		return errors.New("failed/incomplete worker receipt cannot supply timing")
	}
	if receipt.Engine != engine {
		return errors.New("worker engine differs from expected arm")
	}
	dataset, ok := p.DatasetIDs[scale]
	if !ok || dataset.SHA256 == "" || dataset.Bytes <= 0 || receipt.Dataset.SHA256 != dataset.SHA256 || receipt.Dataset.Bytes != dataset.Bytes {
		return errors.New("worker dataset differs from frozen campaign")
	}
	if p.Worker.SHA256 == "" || p.Worker.Bytes <= 0 || receipt.Binary.SHA256 != p.Worker.SHA256 || receipt.Binary.Bytes != p.Worker.Bytes {
		return errors.New("worker executable changed")
	}
	return nil
}
func fmtNumber(n float64) string {
	if math.IsNaN(n) || math.IsInf(n, 0) {
		return "N/A"
	}
	return strconv.FormatFloat(n, 'f', 6, 64)
}
