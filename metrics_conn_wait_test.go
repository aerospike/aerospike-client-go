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
	"net"
	"strconv"
	"time"

	as "github.com/aerospike/aerospike-client-go/v8"

	gg "github.com/onsi/ginkgo/v2"
	gm "github.com/onsi/gomega"
)

func nsFailures(snap *as.MetricsSnapshot) int64 {
	var n int64
	for _, node := range snap.Nodes {
		for _, e := range node.Namespaces {
			n += e.Errors + e.ClientTimeouts + e.ServerTimeouts
		}
	}
	return n
}

func poolExhausted(snap *as.MetricsSnapshot) int64 {
	var n int64
	for _, node := range snap.Nodes {
		n += node.ConnectionPoolExhaustedCount
	}
	return n
}

// An attempt is one send of the command to a node, or one call's refusal by a
// node's pool at its connection limit (Tech Spec §2.3).
var _ = gg.Describe("Metrics connection-pool waits", func() {

	// A new client's pool is empty, so its first commands loop on
	// ErrConnectionPoolEmpty while a connection opens in the background. Those
	// loops are not attempts: no timeout, error or command retry.
	gg.It("records no failure or retry while a new client's pool fills", func() {
		cp := *clientPolicy
		cp.MinConnectionsPerNode = 0
		fresh, err := as.NewClientWithPolicyAndHost(&cp, dbHosts...)
		gm.Expect(err).ToNot(gm.HaveOccurred())
		defer fresh.Close()

		mp := as.DefaultMetricsPolicy()
		mp.Exporter = as.MetricsExporterNone
		fresh.EnableMetrics(mp)

		wp := as.NewWritePolicy(0, 0)
		wp.MaxRetries = 0
		const calls = 20
		for i := 0; i < calls; i++ {
			key, err := as.NewKey(*namespace, "metricsConnWait", randString(20))
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(fresh.Put(wp, key, as.BinMap{"a": i})).ToNot(gm.HaveOccurred())
		}

		snap := fresh.MetricsSnapshot()
		gm.Expect(snap.CommandCount).To(gm.Equal(int64(calls)))
		gm.Expect(snap.CommandRetries).To(gm.Equal(int64(0)))
		gm.Expect(nsFailures(snap)).To(gm.Equal(int64(0)))
	})

	// With the node's only connection held by a stalled call, a second call
	// is refused by the pool on every loop until its deadline. That is one
	// failed attempt and at most one retry for the call, not one per loop;
	// node.connections.pool.exhausted still counts every refusal.
	gg.It("counts an exhausted pool once per call", func() {
		seed := dbHosts[0]
		proxy := newPausableNodeProxy(net.JoinHostPort(seed.Name, strconv.Itoa(seed.Port)))
		defer proxy.close()

		cp := *clientPolicy
		// One connection for tend, one for commands.
		cp.ConnectionQueueSize = 2
		cp.LimitConnectionsToQueueSize = true
		cp.MinConnectionsPerNode = 0
		cp.FailIfNotConnected = true
		pclient, err := as.NewClientWithPolicyAndHost(&cp, proxy.host(seed.TLSName))
		gm.Expect(err).ToNot(gm.HaveOccurred())
		defer pclient.Close()
		gm.Expect(pclient.GetNodes()).To(gm.HaveLen(1), "the test holds the pool of a single proxied node")

		mp := as.DefaultMetricsPolicy()
		mp.Exporter = as.MetricsExporterNone
		pclient.EnableMetrics(mp)

		key, err := as.NewKey(*namespace, "metricsConnWait", randString(20))
		gm.Expect(err).ToNot(gm.HaveOccurred())
		// Opens the node's one connection.
		gm.Expect(pclient.Put(nil, key, as.BinMap{"a": 1})).ToNot(gm.HaveOccurred())

		// Stall a read on that connection, so the pool is at its limit.
		_ = proxy.pauseNextResponse(0)
		holder := as.NewPolicy()
		holder.SocketTimeout = 5 * time.Second
		holder.TotalTimeout = 10 * time.Second
		holder.MaxRetries = 0
		holder.ReadModeSC = client.DefaultPolicy.ReadModeSC
		held := make(chan error, 1)
		go func() {
			_, err := pclient.Get(holder, key)
			held <- err
		}()
		gm.Eventually(proxy.responsePaused.Load, 5*time.Second, 5*time.Millisecond).Should(gm.BeTrue())

		before := pclient.MetricsSnapshot()
		waiter := as.NewPolicy()
		waiter.TotalTimeout = 300 * time.Millisecond
		waiter.SocketTimeout = 300 * time.Millisecond
		waiter.MaxRetries = 0
		waiter.ReadModeSC = client.DefaultPolicy.ReadModeSC
		_, err = pclient.Get(waiter, key)
		gm.Expect(err).To(gm.HaveOccurred())
		after := pclient.MetricsSnapshot()

		proxy.resumeResponse()
		gm.Eventually(held, 10*time.Second).Should(gm.Receive(gm.BeNil()))

		gm.Expect(after.CommandCount - before.CommandCount).To(gm.Equal(int64(1)))
		gm.Expect(nsFailures(after)-nsFailures(before)).To(gm.Equal(int64(1)), "one failed attempt for the call")
		gm.Expect(after.CommandRetries-before.CommandRetries).To(gm.Equal(int64(1)), "one retry after the failed attempt")
		gm.Expect(poolExhausted(after)-poolExhausted(before)).To(gm.BeNumerically(">", 1), "every refusal still counts")
	})
})
