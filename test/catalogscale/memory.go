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

package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

// process is one server. url is its -debug-http address. pid is optional; it
// gives access to the resident set size.
type process struct {
	name, url, pid string
}

type memory struct {
	name      string
	rss, live uint64
	err       error
}

func parseProcesses(s string) (ps []process, err error) {
	if s == "" {
		return nil, nil
	}
	for _, item := range strings.Split(s, ",") {
		name, rest, ok := strings.Cut(item, "=")
		if !ok {
			return nil, fmt.Errorf("invalid process %q", item)
		}
		url, pid, _ := strings.Cut(rest, "@")
		ps = append(ps, process{name, strings.TrimSuffix(url, "/"), pid})
	}
	return ps, nil
}

// readRSS returns 0 if the size is not known.
func (p process) readRSS() uint64 {
	if p.pid == "" {
		return 0
	}
	data, err := os.ReadFile("/proc/" + p.pid + "/status")
	if err != nil {
		return 0
	}
	for line := range strings.Lines(string(data)) {
		if rest, ok := strings.CutPrefix(line, "VmRSS:"); ok {
			kb, _ := strconv.ParseUint(strings.Fields(rest)[0], 10, 64)
			return kb << 10
		}
	}
	return 0
}

// sample forces a garbage collection and reads the live Go heap.
func (p process) sample(ctx context.Context) (m memory) {
	m.name, m.rss = p.name, p.readRSS()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.url+"/debug/pprof/heap?gc=1&debug=1", nil)
	if err != nil {
		m.err = err
		return
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		m.err = err
		return
	}
	defer resp.Body.Close()
	r := bufio.NewReader(resp.Body)
	for {
		line, err := r.ReadString('\n')
		if v, ok := strings.CutPrefix(line, "# HeapAlloc = "); ok {
			m.live, m.err = strconv.ParseUint(strings.TrimSpace(v), 10, 64)
			return
		}
		if err != nil {
			if err == io.EOF {
				err = fmt.Errorf("no HeapAlloc from %s (HTTP %d)", p.url, resp.StatusCode)
			}
			m.err = err
			return
		}
	}
}

func sampleAll(ctx context.Context, ps []process) []memory {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	out := make([]memory, len(ps))
	for i, p := range ps {
		out[i] = p.sample(ctx)
	}
	return out
}

func printMemory(title string, ms []memory) {
	if len(ms) == 0 {
		return
	}
	fmt.Println(title)
	for _, m := range ms {
		if m.err != nil {
			fmt.Printf("  %-6s %v\n", m.name, m.err)
			continue
		}
		fmt.Printf("  %-6s live heap %d MiB", m.name, m.live>>20)
		if m.rss > 0 {
			fmt.Printf(", RSS %d MiB", m.rss>>20)
		}
		fmt.Println()
	}
}

// watchRSS samples until ctx ends. The returned function waits for that and
// returns the peak of each process.
func watchRSS(ctx context.Context, ps []process) func() []uint64 {
	peaks := make([]uint64, len(ps))
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			for i, p := range ps {
				peaks[i] = max(peaks[i], p.readRSS())
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return func() []uint64 { <-done; return peaks }
}
