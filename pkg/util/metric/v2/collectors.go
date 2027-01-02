// Copyright 2023 Matrix Origin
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

package v2

import "github.com/prometheus/client_golang/prometheus"

// A subsystem describes a family of mo metrics. Registration stays in
// metrics.go so declaration and exposure remain independent.
type subsystem string

func (s subsystem) counter(name, help string) prometheus.Counter {
	return prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: "mo", Subsystem: string(s), Name: name, Help: help,
	})
}

func (s subsystem) counterVec(name, help string, labels ...string) *prometheus.CounterVec {
	return prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "mo", Subsystem: string(s), Name: name, Help: help,
	}, labels)
}

func (s subsystem) gauge(name, help string) prometheus.Gauge {
	return prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "mo", Subsystem: string(s), Name: name, Help: help,
	})
}

func (s subsystem) gaugeVec(name, help string, labels ...string) *prometheus.GaugeVec {
	return prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "mo", Subsystem: string(s), Name: name, Help: help,
	}, labels)
}

func (s subsystem) histogram(name, help string, buckets []float64) prometheus.Histogram {
	return prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: "mo", Subsystem: string(s), Name: name, Help: help, Buckets: buckets,
	})
}

func (s subsystem) histogramVec(name, help string, buckets []float64, labels ...string) *prometheus.HistogramVec {
	return prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "mo", Subsystem: string(s), Name: name, Help: help, Buckets: buckets,
	}, labels)
}
