// Copyright 2014-2026 Aerospike, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package aerospike_test

import (
	"fmt"
	"time"

	as "github.com/aerospike/aerospike-client-go/v8"
	ast "github.com/aerospike/aerospike-client-go/v8/types"

	gg "github.com/onsi/ginkgo/v2"
	gm "github.com/onsi/gomega"
)

// Metrics v3 Decision 39: a read of a key with no record is counted the way
// the API reports it. Get returns ErrKeyNotFound, so it is a failed attempt
// (namespace.errors, no latency or bytes). Exists reports false with no error,
// so it is a success (latency, no error).
var _ = gg.Describe("Metrics missing-key reads", func() {

	gg.BeforeEach(func() {
		p := as.DefaultMetricsPolicy()
		p.Exporter = as.MetricsExporterNone
		client.EnableMetrics(p)
	})

	gg.AfterEach(func() {
		client.EnableMetrics(as.DefaultMetricsPolicy())
	})

	type nsTotals struct {
		errors      int64
		bytesIn     int64
		readSamples uint64
	}

	totals := func() nsTotals {
		var t nsTotals
		for _, n := range client.MetricsSnapshot().Nodes {
			for _, e := range n.Namespaces {
				if e.Namespace != *namespace {
					continue
				}
				t.errors += e.Errors
				t.bytesIn += e.BytesIn
				for _, l := range e.Latencies {
					if l.Type == as.LatencyRead {
						t.readSamples += l.Count
					}
				}
			}
		}
		return t
	}

	missingKey := func() *as.Key {
		key, err := as.NewKey(*namespace, "metricsSet", fmt.Sprintf("m-missing-%d", time.Now().UnixNano()))
		gm.Expect(err).ToNot(gm.HaveOccurred())
		return key
	}

	gg.It("counts Get of a missing key as a failed attempt", func() {
		key := missingKey()
		before := totals()
		beforeCluster := latencyCount(client.MetricsSnapshot(), as.LatencyRead)

		_, err := client.Get(nil, key)
		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Matches(ast.KEY_NOT_FOUND_ERROR)).To(gm.BeTrue())

		after := totals()
		gm.Expect(after.errors - before.errors).To(gm.Equal(int64(1)))
		gm.Expect(after.readSamples).To(gm.Equal(before.readSamples))
		gm.Expect(after.bytesIn).To(gm.Equal(before.bytesIn))
		gm.Expect(latencyCount(client.MetricsSnapshot(), as.LatencyRead)).To(gm.Equal(beforeCluster))
	})

	gg.It("counts Exists of a missing key as a success", func() {
		key := missingKey()
		before := totals()

		exists, err := client.Exists(nil, key)
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gm.Expect(exists).To(gm.BeFalse())

		after := totals()
		gm.Expect(after.errors).To(gm.Equal(before.errors))
		gm.Expect(after.readSamples - before.readSamples).To(gm.Equal(uint64(1)))
	})
})
