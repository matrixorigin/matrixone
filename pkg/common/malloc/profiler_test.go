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
	"bytes"
	"io"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/pprof/profile"
	"github.com/stretchr/testify/assert"
)

type testSampleValues struct {
	N atomic.Int64
	A atomic.Int64
}

func (t *testSampleValues) Init() {}

func (t *testSampleValues) SampleTypes() []*profile.ValueType {
	return []*profile.ValueType{
		{
			Type: "n",
		},
		{
			Type: "a",
		},
	}
}

func (t *testSampleValues) DefaultSampleType() string {
	return "n"
}

func (t *testSampleValues) Values() []int64 {
	n := t.N.Load()
	a := t.A.Load()
	return []int64{n, a}
}

func (t *testSampleValues) Merge(merges []*testSampleValues) *testSampleValues {
	n := t.N.Load()
	a := t.A.Load()
	for _, merge := range merges {
		n += merge.N.Load()
		a += merge.A.Load()
	}
	ret := new(testSampleValues)
	ret.Init()
	ret.N.Add(n)
	ret.A.Add(a)
	return ret
}

func TestProfiler(t *testing.T) {
	testProfiler(t, io.Discard)
}

func TestProfilerWrite(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "test_profile")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	testProfiler(t, f)
}

func testProfiler(t *testing.T, w io.Writer) {
	// new
	profiler := NewProfiler[testSampleValues]("test")

	// sample
	for i := 0; i < 65536; i++ {
		values := profiler.Sample(0, 2)
		values.N.Add(1)
		values = profiler.Sample(0, 2)
		values.A.Add(2)
	}

	// write
	buf := new(bytes.Buffer)
	if err := profiler.Write(io.MultiWriter(w, buf)); err != nil {
		t.Fatal(err)
	}

	// read
	p, err := profile.Parse(buf)
	assert.Nil(t, err)
	counter := make([]int64, 2)
	for _, sample := range p.Sample {
		for i := range sample.Value {
			counter[i] += sample.Value[i]
		}
	}
	if counter[0] < 60000 || counter[1] < 120000 {
		t.Fatalf("got %+v\n", counter)
	}
}

func TestParallelProfilerWrite(t *testing.T) {
	profiler := NewProfiler[testSampleValues]("test")
	const workers, writesPerWorker = 64, 8
	var ready, done sync.WaitGroup
	ready.Add(workers)
	done.Add(workers)
	start := make(chan struct{})
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			for i := 0; i < writesPerWorker; i++ {
				values := profiler.Sample(0, 1)
				values.N.Add(1)
				if err := profiler.Write(io.Discard); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	ready.Wait()
	close(start)
	done.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	var buf bytes.Buffer
	if err := profiler.Write(&buf); err != nil {
		t.Fatal(err)
	}
	p, err := profile.Parse(&buf)
	if err != nil {
		t.Fatal(err)
	}
	var samples int64
	for _, sample := range p.Sample {
		samples += sample.Value[0]
	}
	assert.EqualValues(t, workers*writesPerWorker, samples)
}

func BenchmarkProfilerAddSample(b *testing.B) {
	profiler := NewProfiler[testSampleValues]("test")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		values := profiler.Sample(0, 1)
		values.N.Add(1)
	}
}

func BenchmarkProfilerAddSampleParallel(b *testing.B) {
	profiler := NewProfiler[testSampleValues]("test")
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			values := profiler.Sample(0, 1)
			values.N.Add(1)
		}
	})
}

func BenchmarkProfilerWrite(b *testing.B) {
	profiler := NewProfiler[testSampleValues]("test")
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			values := profiler.Sample(0, 1)
			values.N.Add(1)
			if err := profiler.Write(io.Discard); err != nil {
				panic(err)
			}
		}
	})
}

func BenchmarkCallers(b *testing.B) {
	pcs := make([]uintptr, 8)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		runtime.Callers(1, pcs)
	}
}
