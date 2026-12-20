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

package aerospike

import (
	"net"
	"sync"
	"sync/atomic"
	"time"

	gg "github.com/onsi/ginkgo/v2"
	gm "github.com/onsi/gomega"
)

var _ = gg.Describe("Zero-node re-seed", gg.Label("discovery"), func() {

	deadSeed := NewHost("127.0.0.1", 1)

	policy := func(provider SeedCandidateProvider, mode DiscoveryExecutionMode, refreshInterval time.Duration) *ClientPolicy {
		clientPolicy := NewClientPolicy()
		clientPolicy.FailIfNotConnected = false
		clientPolicy.Timeout = 100 * time.Millisecond
		clientPolicy.TendInterval = time.Second
		clientPolicy.DiscoveryRefreshInterval = refreshInterval
		clientPolicy.DiscoveryExecutionMode = mode
		clientPolicy.SeedProvider = provider
		return clientPolicy
	}

	newZeroNodeClient := func(clientPolicy *ClientPolicy, seed *Host) *Client {
		client, _ := NewClientWithPolicyAndHost(clientPolicy, seed)
		gm.Expect(client).NotTo(gm.BeNil())
		gg.DeferCleanup(client.Close)
		gm.Expect(client.GetNodes()).To(gm.HaveLen(0))
		return client
	}

	listeningSeed := func() (*Host, *atomic.Int64) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gg.DeferCleanup(listener.Close)

		var accepts atomic.Int64
		go func() {
			for {
				conn, acceptErr := listener.Accept()
				if acceptErr != nil {
					return
				}
				accepts.Add(1)
				conn.Close()
			}
		}()

		return NewHost("127.0.0.1", listener.Addr().(*net.TCPAddr).Port), &accepts
	}

	gg.It("refreshes a tend-mode provider again while no node is reachable", func() {
		provider := &scriptedSeedProvider{
			results:  [][]*Host{{deadSeed}},
			periodic: true,
			deadline: true,
		}
		client := newZeroNodeClient(policy(provider, DiscoveryExecutionTend, time.Second), deadSeed)

		for range 5 {
			_ = client.cluster.tend()
		}

		gm.Expect(provider.calls.Load()).To(gm.BeNumerically(">=", 3),
			"tend() returned before tendTick, so a tend-mode provider never refreshes while the cluster is empty")
		gm.Expect(client.GetNodes()).To(gm.HaveLen(0))
	})

	gg.It("refreshes a thread-mode provider on the first empty tend, then at most once per refresh interval", func() {
		provider := &scriptedSeedProvider{
			results:  [][]*Host{{deadSeed}},
			periodic: true,
		}
		client := newZeroNodeClient(policy(provider, DiscoveryExecutionThread, time.Hour), deadSeed)

		// The construction tends saw zero nodes too but request nothing. The
		// tend goroutine's first tend is a full tend interval (1s) away.
		gm.Consistently(provider.calls.Load, "200ms", "20ms").Should(gm.Equal(int64(1)),
			"a tend during construction requested an urgent refresh")

		for range 5 {
			_ = client.cluster.tend()
		}

		gm.Eventually(provider.calls.Load, "2s", "10ms").Should(gm.Equal(int64(2)),
			"the first empty tend after construction did not wake the refresh goroutine")
		gm.Consistently(provider.calls.Load, "300ms", "20ms").Should(gm.Equal(int64(2)),
			"later empty tends within the refresh interval made more provider calls")
		gm.Expect(client.GetNodes()).To(gm.HaveLen(0))
	})

	gg.It("re-seeds from the snapshot in hand without waiting for the refresh interval", func() {
		seed, accepts := listeningSeed()
		provider := &scriptedSeedProvider{
			results:  [][]*Host{{seed}},
			periodic: true,
			deadline: true,
		}
		client := newZeroNodeClient(policy(provider, DiscoveryExecutionTend, time.Minute), seed)
		callsAfterStart := provider.calls.Load()

		for range 3 {
			_ = client.cluster.tend()
		}

		gm.Expect(accepts.Load()).To(gm.BeNumerically(">=", 3))
		gm.Expect(provider.calls.Load()).To(gm.Equal(callsAfterStart))
		gm.Expect(client.GetNodes()).To(gm.HaveLen(0))
	})

	gg.It("does not wait out the timeout when a replace refresh leaves no seed and still refreshes the provider", func() {
		provider := &scriptedSeedProvider{
			results:  [][]*Host{{}},
			periodic: true,
			deadline: true,
		}
		clientPolicy := policy(provider, DiscoveryExecutionTend, time.Hour)
		clientPolicy.SeedMergePolicy = SeedMergePolicyReplace
		clientPolicy.TendInterval = time.Hour
		clientPolicy.Timeout = 2 * time.Second
		client := newZeroNodeClient(clientPolicy, deadSeed)
		// Startup keeps the seeding wait and can outlast NewClient; tend only after it, as the tend goroutine does.
		gm.Eventually(client.cluster.initTendsDone, "10s").Should(gm.BeClosed())

		_ = client.cluster.tend()
		gm.Expect(client.cluster.GetSeedCount()).To(gm.BeZero(), "the replace refresh did not publish the empty discovery result")
		callsBefore := provider.calls.Load()

		began := time.Now()
		_ = client.cluster.tend()

		gm.Expect(time.Since(began)).To(gm.BeNumerically("<", clientPolicy.Timeout/2), "the tend waited for replies from an empty seed list")
		gm.Expect(provider.calls.Load()).To(gm.Equal(callsBefore + 1))
		gm.Expect(client.GetNodes()).To(gm.HaveLen(0))
	})

	gg.It("re-seeds from the snapshot in hand in thread mode without waiting for the refresh interval", func() {
		seed, accepts := listeningSeed()
		provider := &scriptedSeedProvider{
			results:  [][]*Host{{seed}},
			periodic: true,
		}
		client := newZeroNodeClient(policy(provider, DiscoveryExecutionThread, time.Hour), seed)

		for range 3 {
			_ = client.cluster.tend()
		}

		gm.Expect(accepts.Load()).To(gm.BeNumerically(">=", 3))
		gm.Expect(client.GetNodes()).To(gm.HaveLen(0))
	})

	gg.It("takes the seed snapshot before waking a thread-mode refresh", func() {
		freshSeed := NewHost("127.0.0.1", 2)
		provider := &scriptedSeedProvider{
			results:  [][]*Host{{deadSeed}, {freshSeed}},
			periodic: true,
		}
		clientPolicy := policy(provider, DiscoveryExecutionThread, time.Hour)
		clientPolicy.TendInterval = 100 * time.Millisecond
		client := newZeroNodeClient(clientPolicy, deadSeed)

		// Hold the seed list so the client's next tend waits on its snapshot.
		// The cleanup releases it before the client closes, even on a failure.
		seedsHeld := make(chan struct{})
		seedsRelease := make(chan struct{})
		var releaseOnce sync.Once
		releaseSeeds := func() { releaseOnce.Do(func() { close(seedsRelease) }) }
		gg.DeferCleanup(releaseSeeds)
		go func() {
			_ = client.cluster.seeds.Update(func(seeds []*Host) ([]*Host, error) {
				close(seedsHeld)
				<-seedsRelease
				return seeds, nil
			})
		}()
		<-seedsHeld

		gm.Consistently(provider.calls.Load, "400ms", "20ms").Should(gm.Equal(int64(1)),
			"the tend woke the refresh before taking its seed snapshot")

		releaseSeeds()
		gm.Eventually(provider.calls.Load, "2s", "10ms").Should(gm.Equal(int64(2)))
		gm.Eventually(client.cluster.GetSeeds, "2s", "10ms").Should(gm.ContainElement(*freshSeed))
	})

	gg.It("does not request an urgent refresh while a seed-only cluster still has a node", func() {
		server, err := newStubNodeServer(net.ParseIP("127.0.0.1"), 0, "BB9A000000000001")
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gg.DeferCleanup(server.close)
		liveSeed := NewHost("127.0.0.1", server.port())
		provider := &scriptedSeedProvider{
			results:  [][]*Host{{liveSeed, deadSeed}},
			periodic: true,
		}
		clientPolicy := policy(provider, DiscoveryExecutionThread, time.Hour)
		clientPolicy.TendInterval = time.Hour
		clientPolicy.SeedOnlyCluster = true
		client, clientErr := NewClientWithPolicyAndHost(clientPolicy, liveSeed, deadSeed)
		gm.Expect(clientErr).ToNot(gm.HaveOccurred())
		gg.DeferCleanup(client.Close)
		gm.Expect(client.GetNodes()).To(gm.HaveLen(1))
		client.cluster.seedRefresher.markTending()

		for range 3 {
			_ = client.cluster.tend()
		}

		gm.Expect(client.cluster.seedRefresher.lastUrgent.Load()).To(gm.BeZero())
		gm.Expect(client.GetNodes()).To(gm.HaveLen(1))
	})
})
