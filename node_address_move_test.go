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
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	gg "github.com/onsi/ginkgo/v2"
	gm "github.com/onsi/gomega"

	"github.com/aerospike/aerospike-client-go/v8/types"
)

var _ = gg.Describe("Node address move", gg.Label("discovery"), func() {
	const (
		tendInterval = 250 * time.Millisecond
		moveBound    = 20 * tendInterval
		nodeA        = "BB9A000000000001"
		nodeB        = "BB9B000000000001"
		nodeC        = "BB9C000000000001"
		nodeD        = "BB9D000000000001"
		namespace    = "test"
	)

	type stayCase int
	const (
		differentNode stayCase = iota
		ipLiteral
		singleAddress
		noFailures
	)

	var (
		first  = net.ParseIP("127.0.0.1")
		second net.IP

		servers     []*stubNodeServer
		client      *Client
		origLookup  = lookupHost
		lookups     map[string]int
		lookupMu    sync.Mutex
		hosts       map[string][]string
		lookupDelay time.Duration
	)

	gg.BeforeEach(func() {
		second = secondLoopback()
		if second == nil && canBindIP(net.IPv6loopback) {
			second = net.IPv6loopback
		}
		if second == nil {
			gg.Skip("neither 127.0.0.2 nor ::1 can be bound locally")
		}

		servers = nil
		client = nil
		lookups = map[string]int{}
		hosts = map[string][]string{}
		lookupDelay = 0
		lookupHost = func(name string) ([]string, error) {
			lookupMu.Lock()
			lookups[name]++
			addrs := hosts[name]
			delay := lookupDelay
			lookupMu.Unlock()
			if addrs != nil {
				time.Sleep(delay)
				out := make([]string, len(addrs))
				copy(out, addrs)
				return out, nil
			}
			return origLookup(name)
		}
	})

	gg.AfterEach(func() {
		lookupHost = origLookup
		if client != nil {
			client.Close()
		}
		for _, server := range servers {
			server.close()
		}
	})

	setAddresses := func(name string, addresses ...net.IP) {
		addrs := make([]string, len(addresses))
		for i, address := range addresses {
			addrs[i] = address.String()
		}
		lookupMu.Lock()
		hosts[name] = addrs
		lookupMu.Unlock()
	}

	registerHostname := func(prefix string, addresses ...net.IP) string {
		name := fmt.Sprintf("%s-%d.move.test", prefix, time.Now().UnixNano())
		setAddresses(name, addresses...)
		return name
	}

	setLookupDelay := func(delay time.Duration) {
		lookupMu.Lock()
		lookupDelay = delay
		lookupMu.Unlock()
	}

	lookupCount := func(name string) int {
		lookupMu.Lock()
		defer lookupMu.Unlock()
		return lookups[name]
	}

	startServer := func(ip net.IP, port int, name string) *stubNodeServer {
		server, err := newStubNodeServer(ip, port, name)
		gm.Expect(err).ToNot(gm.HaveOccurred())
		servers = append(servers, server)
		return server
	}

	connect := func(hostname string, port int) *Client {
		policy := NewClientPolicy()
		policy.Timeout = 500 * time.Millisecond
		policy.TendInterval = tendInterval
		opened, err := NewClientWithPolicyAndHost(policy, NewHost(hostname, port))
		gm.Expect(err).ToNot(gm.HaveOccurred())
		client = opened
		return opened
	}

	// connectWith opens a client with the given Timeout and TendInterval. With
	// TendInterval of an hour the spec drives every tend with cluster.tend().
	connectWith := func(hostname string, port int, timeout, interval time.Duration) *Client {
		policy := NewClientPolicy()
		policy.Timeout = timeout
		policy.TendInterval = interval
		opened, err := NewClientWithPolicyAndHost(policy, NewHost(hostname, port))
		gm.Expect(err).ToNot(gm.HaveOccurred())
		client = opened
		return opened
	}

	// connectAsUser opens a client like connectWith that logs in as a user on
	// every new connection, with a LoginTimeout longer than the move bound.
	connectAsUser := func(hostname string, port int, timeout, interval, loginTimeout time.Duration) *Client {
		policy := NewClientPolicy()
		policy.Timeout = timeout
		policy.TendInterval = interval
		policy.User = "reader"
		policy.Password = "reader-password"
		policy.LoginTimeout = loginTimeout
		opened, err := NewClientWithPolicyAndHost(policy, NewHost(hostname, port))
		gm.Expect(err).ToNot(gm.HaveOccurred())
		client = opened
		return opened
	}

	failTends := func(opened *Client, node *Node, from, to int) {
		for tend := from; tend <= to; tend++ {
			_ = opened.cluster.tend()
			gm.Expect(nodeNamed(opened, node.name)).To(gm.BeIdenticalTo(node), "tend %d replaced the node", tend)
			gm.Expect(node.failures.Get()).To(gm.Equal(tend), "tend %d", tend)
		}
	}

	connectSeedOnly := func(hostname string, port int) *Client {
		policy := NewClientPolicy()
		policy.Timeout = 500 * time.Millisecond
		policy.TendInterval = tendInterval
		policy.SeedOnlyCluster = true
		opened, err := NewClientWithPolicyAndHost(policy, NewHost(hostname, port))
		gm.Expect(err).ToNot(gm.HaveOccurred())
		client = opened
		return opened
	}

	otherNodeStays := func(stay stayCase) {
		hostA := registerHostname("a", first, second)
		var hostB string
		if stay == singleAddress {
			hostB = registerHostname("b", first)
		} else {
			hostB = registerHostname("b", first, second)
		}
		portA := freePortOn(first, second)
		portB := freePortOn(first, second)
		peerB := hostB
		if stay == ipLiteral {
			peerB = first.String()
		}

		a1 := startServer(first, portA, nodeA)
		b1 := startServer(first, portB, nodeB)
		b2Name := nodeB
		if stay == differentNode {
			b2Name = nodeC
		}

		peersA := "1,3000,[[" + nodeB + ",,[" + peerB + ":" + strconv.Itoa(portB) + "]]]"
		a1.setPeers(peersA)
		b1.setPeers("1,3000,[[" + nodeA + ",,[" + hostA + ":" + strconv.Itoa(portA) + "]]]")

		opened := connect(hostA, portA)
		gm.Eventually(func() int { return len(opened.GetNodes()) }, 10*time.Second, 20*time.Millisecond).Should(gm.Equal(2))
		oldB := nodeNamed(opened, nodeB)
		gm.Expect(oldB).ToNot(gm.BeNil())
		gm.Expect(oldB.host.Name).To(gm.Equal(first.String()))

		a2 := startServer(second, portA, nodeA)
		if stay == noFailures {
			a2.setPeers(peersA)
		} else {
			a2.setPeers("1,3000,[]")
		}
		startServer(second, portB, b2Name)

		lookupsB := lookupCount(hostB)

		a1.close()
		if stay != noFailures {
			b1.close()
		}

		gm.Eventually(func() bool {
			return nodeOnAddress(opened, nodeA, second)
		}, 10*time.Second, 5*time.Millisecond).Should(gm.BeTrue())

		if stay == noFailures {
			time.Sleep(10 * tendInterval)
			gm.Expect(oldB.IsActive()).To(gm.BeTrue())
			gm.Expect(nodeNamed(opened, nodeB)).To(gm.Equal(oldB))
			gm.Expect(lookupCount(hostB)).To(gm.Equal(lookupsB))
		} else {
			gm.Eventually(func() *Node {
				return nodeNamed(opened, nodeB)
			}, 10*time.Second, 20*time.Millisecond).Should(gm.BeNil())
		}

		if stay == ipLiteral {
			gm.Expect(nodeOnAddress(opened, nodeB, second)).To(gm.BeFalse())
		}

		record, err := opened.Get(nil, mustKey(namespace, "set", 1))
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gm.Expect(record).ToNot(gm.BeNil())
		gm.Expect(nodeOnAddress(opened, nodeB, second)).To(gm.BeFalse())
	}

	gg.It("moves a failing node to another address of its hostname", func() {
		hostname := registerHostname("move", first, second)
		port := freePortOn(first, second)
		live := startServer(first, port, nodeA)

		opened := connectSeedOnly(hostname, port)
		old := nodeNamed(opened, nodeA)
		gm.Expect(old).ToNot(gm.BeNil())
		gm.Expect(old.host.Name).To(gm.Equal(first.String()))
		gm.Expect(old.failoverHostname).To(gm.Equal(hostname))

		startServer(second, port, nodeA)
		begin := time.Now()
		live.close()
		gm.Eventually(func() bool {
			return nodeOnAddress(opened, nodeA, second)
		}, 10*time.Second, 5*time.Millisecond).Should(gm.BeTrue())
		gm.Expect(time.Since(begin)).To(gm.BeNumerically("<", moveBound))

		gm.Eventually(func() bool {
			return nodeOwnsPartitions(opened, nodeA, second)
		}, 10*time.Second, 5*time.Millisecond).Should(gm.BeTrue())

		record, err := opened.Get(nil, mustKey(namespace, "set", 1))
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gm.Expect(record).ToNot(gm.BeNil())
		gm.Expect(opened.GetNodes()).To(gm.HaveLen(1))
		gm.Expect(old.IsActive()).To(gm.BeFalse())
	})

	gg.It("reports a moved node's new advertised address when the node advertising it missed the move tend", func() {
		hostA := registerHostname("advertised", first)
		port := freePortOn(first, second)
		a1 := startServer(first, port, nodeA)
		b := startServer(first, 0, nodeB)
		peersOfA := "1,3000,[[" + nodeB + ",,[" + net.JoinHostPort(first.String(), strconv.Itoa(b.port())) + "]]]"
		a1.setPeers(peersOfA)
		advertiseA := func(generation int, address string) {
			b.setPeers(fmt.Sprintf("%d,3000,[[%s,,[%s]]]", generation, nodeA, net.JoinHostPort(address, strconv.Itoa(port))))
			b.setPeersGeneration(generation)
		}
		advertiseA(1, hostA)

		translator := &countingPassThroughTranslator{}
		policy := NewClientPolicy()
		policy.Timeout = 500 * time.Millisecond
		policy.TendInterval = time.Hour
		policy.AddressTranslator = translator
		opened, err := NewClientWithPolicyAndHost(policy, NewHost(hostA, port))
		gm.Expect(err).ToNot(gm.HaveOccurred())
		client = opened
		gm.Expect(opened.GetNodes()).To(gm.HaveLen(2))
		old := nodeNamed(opened, nodeA)
		_ = opened.cluster.tend()
		baseline := translator.notifications.Load()

		setAddresses(hostA, first, second)
		startServer(second, port, nodeA).setPeers(peersOfA)
		a1.close()
		failTends(opened, old, 1, moveFailedTends-1)
		liveB := nodeNamed(opened, nodeB)
		b.setPeers("1,3000,[[")
		_ = opened.cluster.tend()
		gm.Expect(nodeOnAddress(opened, nodeA, second)).To(gm.BeTrue(), "node A did not move")
		gm.Expect(liveB.failures.Get()).To(gm.Equal(1), "node B's peers must not be read in the move tend")
		afterMove := translator.notifications.Load()
		gm.Expect(afterMove).To(gm.Equal(baseline+1), "the move should raise one view change")

		advertiseA(2, "a-renamed.move.test")
		_ = opened.cluster.tend()
		gm.Expect(nodeNamed(opened, nodeB)).To(gm.BeIdenticalTo(liveB))
		gm.Expect(liveB.failures.Get()).To(gm.BeZero(), "node B's peers must be read in the tend after the move")
		gm.Expect(translator.notifications.Load()).To(gm.Equal(afterMove+1), "the moved node's new advertised address should raise one view change")
	})

	gg.It("moves every node when they all sit on the dead address", func() {
		hostname := registerHostname("zone", first, second)
		names := []string{nodeA, nodeB, nodeC}
		ports := make([]int, len(names))
		var dead []*stubNodeServer

		for i, name := range names {
			ports[i] = freePortOn(first, second)
			dead = append(dead, startServer(first, ports[i], name))
			// Only the node closed last owns partitions, so a tend between the
			// closes keeps every node.
			if i < len(names)-1 {
				dead[i].setOwnsPartitions(false)
			}
		}

		for i := range names {
			peers := peersFor(hostname, names, ports, i)
			for _, server := range servers {
				if server.port() == ports[i] {
					server.setPeers(peers)
				}
			}
		}

		opened := connect(hostname, ports[0])
		gm.Eventually(func() int { return len(opened.GetNodes()) }, 10*time.Second, 20*time.Millisecond).Should(gm.Equal(len(names)))
		for _, name := range names {
			gm.Expect(nodeOnAddress(opened, name, first)).To(gm.BeTrue())
		}

		for i, name := range names {
			standby := startServer(second, ports[i], name)
			standby.setPeers(peersFor(hostname, names, ports, i))
			if i < len(names)-1 {
				standby.setOwnsPartitions(false)
			}
		}

		begin := time.Now()
		for _, server := range dead {
			server.close()
		}
		for _, name := range names {
			gm.Eventually(func() bool {
				return nodeOnAddress(opened, name, second)
			}, 10*time.Second, 5*time.Millisecond).Should(gm.BeTrue())
		}
		gm.Expect(time.Since(begin)).To(gm.BeNumerically("<", moveBound))
		gm.Eventually(func() int { return len(opened.GetNodes()) }, 10*time.Second, 20*time.Millisecond).Should(gm.Equal(len(names)))

		gm.Eventually(func() bool {
			return nodeOwnsPartitions(opened, names[len(names)-1], second)
		}, 10*time.Second, 5*time.Millisecond).Should(gm.BeTrue())

		record, err := opened.Get(nil, mustKey(namespace, "set", 1))
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gm.Expect(record).ToNot(gm.BeNil())
	})

	gg.It("does not move onto an address that is a different node", func() {
		otherNodeStays(differentNode)
	})

	gg.It("does not re-resolve a node whose advertised address is an IP literal", func() {
		otherNodeStays(ipLiteral)
	})

	gg.It("removes rather than moves a node whose hostname has only the failed address", func() {
		otherNodeStays(singleAddress)
	})

	gg.It("does not look up a hostname for a node that has no failures", func() {
		otherNodeStays(noFailures)
	})

	gg.Context("bounded move", func() {
		var third net.IP

		gg.BeforeEach(func() {
			third = thirdAddress(first, second)
		})

		requireThird := func() {
			if third == nil {
				gg.Skip("no third local address to bind")
			}
		}

		gg.It("does not move a failing node before its third failed tend", func() {
			hostname := registerHostname("gate", first, second)
			port := freePortOn(first, second)
			live := startServer(first, port, nodeA)
			opened := connectWith(hostname, port, 500*time.Millisecond, time.Hour)
			old := nodeNamed(opened, nodeA)
			gm.Expect(old).ToNot(gm.BeNil())

			startServer(second, port, nodeA)
			lookups := lookupCount(hostname)
			live.close()

			failTends(opened, old, 1, moveFailedTends-1)
			gm.Expect(lookupCount(hostname)).To(gm.Equal(lookups))

			_ = opened.cluster.tend()
			gm.Expect(nodeOnAddress(opened, nodeA, second)).To(gm.BeTrue())
			gm.Expect(old.IsActive()).To(gm.BeFalse())
		})

		gg.It("does not move a node that recovers before its third failed tend", func() {
			hostname := registerHostname("recover", first, second)
			port := freePortOn(first, second)
			live := startServer(first, port, nodeA)
			opened := connectWith(hostname, port, 500*time.Millisecond, time.Hour)
			old := nodeNamed(opened, nodeA)
			startServer(second, port, nodeA)

			live.close()
			failTends(opened, old, 1, moveFailedTends-1)

			live = startServer(first, port, nodeA)
			_ = opened.cluster.tend()
			gm.Expect(nodeNamed(opened, nodeA)).To(gm.BeIdenticalTo(old))
			gm.Expect(old.failures.Get()).To(gm.Equal(0))

			live.close()
			failTends(opened, old, 1, moveFailedTends-1)
			gm.Expect(nodeOnAddress(opened, nodeA, first)).To(gm.BeTrue())
		})

		gg.It("clears the last tried address when the node recovers", func() {
			hostname := registerHostname("reset", first, second)
			port := freePortOn(first, second)
			live := startServer(first, port, nodeA)
			opened := connectWith(hostname, port, 500*time.Millisecond, time.Hour)
			old := nodeNamed(opened, nodeA)

			live.close()
			failTends(opened, old, 1, moveFailedTends)
			gm.Expect(old.moveAddress).To(gm.Equal(second.String()))

			startServer(first, port, nodeA)
			_ = opened.cluster.tend()
			gm.Expect(nodeNamed(opened, nodeA)).To(gm.BeIdenticalTo(old))
			gm.Expect(old.failures.Get()).To(gm.Equal(0))
			gm.Expect(old.moveAddress).To(gm.BeEmpty())
		})

		gg.It("tries one address per tend", func() {
			requireThird()
			hostname := registerHostname("one", first, second, third)
			port := freePortOn(first, second, third)
			live := startServer(first, port, nodeA)
			opened := connectWith(hostname, port, 500*time.Millisecond, time.Hour)
			old := nodeNamed(opened, nodeA)

			startServer(third, port, nodeA)
			live.close()

			failTends(opened, old, 1, moveFailedTends)
			gm.Expect(old.moveAddress).To(gm.Equal(second.String()))

			_ = opened.cluster.tend()
			gm.Expect(nodeOnAddress(opened, nodeA, third)).To(gm.BeTrue())
			gm.Expect(old.IsActive()).To(gm.BeFalse())
		})

		gg.It("starts after the last tried address when DNS order changes", func() {
			requireThird()
			hostname := registerHostname("order", first, second, third)
			port := freePortOn(first, second, third)
			live := startServer(first, port, nodeA)
			opened := connectWith(hostname, port, 500*time.Millisecond, time.Hour)
			old := nodeNamed(opened, nodeA)

			live.close()
			failTends(opened, old, 1, moveFailedTends)
			gm.Expect(old.moveAddress).To(gm.Equal(second.String()))

			// second is now at the index after the one it had, so a stored
			// index would try second again.
			setAddresses(hostname, third, first, second)
			failTends(opened, old, moveFailedTends+1, moveFailedTends+1)
			gm.Expect(old.moveAddress).To(gm.Equal(third.String()))
		})

		gg.DescribeTable("bounds a hung candidate by the move bound",
			func(name string, asUser bool, hang func(*stubNodeServer)) {
				requireThird()
				hostname := registerHostname(name, first, second, third)
				port := freePortOn(first, second, third)
				live := startServer(first, port, nodeA)
				// Timeout and LoginTimeout are far above the move bound of
				// half the tend interval, so only the move bound ends the try.
				const longTimeout = 6 * time.Second
				var opened *Client
				if asUser {
					opened = connectAsUser(hostname, port, longTimeout, 200*time.Millisecond, longTimeout)
				} else {
					opened = connectWith(hostname, port, longTimeout, 200*time.Millisecond)
				}

				hung := startServer(second, port, nodeA)
				hang(hung)
				startServer(third, port, nodeA)

				begin := time.Now()
				live.close()
				gm.Eventually(func() bool {
					return nodeOnAddress(opened, nodeA, third)
				}, 10*time.Second, 5*time.Millisecond).Should(gm.BeTrue())
				gm.Expect(time.Since(begin)).To(gm.BeNumerically("<", longTimeout/2))

				// Each try of the hung candidate ends at the move bound, not at
				// Timeout or LoginTimeout.
				moveTry := moveTimeout(opened.cluster.clientPolicy.Load())
				gm.Eventually(hung.hangDurations, time.Second, 5*time.Millisecond).ShouldNot(gm.BeEmpty(), "the hung candidate was tried")
				for _, held := range hung.hangDurations() {
					gm.Expect(held).To(gm.BeNumerically("<", moveTry+300*time.Millisecond))
				}
			},
			gg.Entry("when it never answers", "silent", false, (*stubNodeServer).setSilent),
			gg.Entry("when it never answers the login", "silent-login", true, (*stubNodeServer).setSilent),
			gg.Entry("when it hangs after the login", "silent-after-login", true, (*stubNodeServer).setSilentAfterLogin),
		)

		gg.It("does not move onto an address that answers as another node", func() {
			hostname := registerHostname("other", first, second)
			port := freePortOn(first, second)
			live := startServer(first, port, nodeA)
			opened := connectWith(hostname, port, 500*time.Millisecond, time.Hour)
			old := nodeNamed(opened, nodeA)

			startServer(second, port, nodeC)
			live.close()

			failTends(opened, old, 1, moveFailedTends+1)
			gm.Expect(old.moveAddress).To(gm.Equal(second.String()))
			gm.Expect(nodeNamed(opened, nodeC)).To(gm.BeNil())
			gm.Expect(opened.GetNodes()).To(gm.HaveLen(1))
		})

		gg.It("does not move onto an address a healthy node owns", func() {
			hostA := registerHostname("owned", first, second)
			port := freePortOn(first, second)
			a1 := startServer(first, port, nodeA)
			a1.setPeers("1,3000,[[" + nodeB + ",,[" + second.String() + ":" + strconv.Itoa(port) + "]]]")
			b := startServer(second, port, nodeB)
			b.setPeers("1,3000,[[" + nodeA + ",,[" + hostA + ":" + strconv.Itoa(port) + "]]]")
			opened := connectWith(hostA, port, 500*time.Millisecond, time.Hour)
			gm.Expect(opened.GetNodes()).To(gm.HaveLen(2))
			old := nodeNamed(opened, nodeA)
			liveB := nodeNamed(opened, nodeB)

			// B's tend connection stays B; the move candidate's new
			// connection to the same address answers as A.
			b.answerNewConnectionsAs(nodeA)
			a1.close()

			failTends(opened, old, 1, moveFailedTends)
			gm.Expect(old.moveAddress).To(gm.Equal(second.String()))
			gm.Expect(nodeNamed(opened, nodeB)).To(gm.BeIdenticalTo(liveB))
			gm.Expect(liveB.failures.Get()).To(gm.Equal(0))
		})

		gg.It("does not move onto a healthy node's address written in another form", func() {
			otherForm := "::ffff:" + second.String()
			if second.To4() == nil {
				otherForm = netip.MustParseAddr(second.String()).StringExpanded()
			}
			// The seed resolves only to A so that B joins through the peers
			// entry in the other form.
			hostA := registerHostname("owned-form", first)
			port := freePortOn(first, second)
			a1 := startServer(first, port, nodeA)
			a1.setPeers("1,3000,[[" + nodeB + ",,[" + net.JoinHostPort(otherForm, strconv.Itoa(port)) + "]]]")
			b := startServer(second, port, nodeB)
			b.setPeers("1,3000,[[" + nodeA + ",,[" + hostA + ":" + strconv.Itoa(port) + "]]]")
			opened := connectWith(hostA, port, 500*time.Millisecond, time.Hour)
			gm.Expect(opened.GetNodes()).To(gm.HaveLen(2))
			old := nodeNamed(opened, nodeA)
			liveB := nodeNamed(opened, nodeB)
			gm.Expect(liveB.host.Name).To(gm.Equal(otherForm))

			setAddresses(hostA, first, second)
			b.answerNewConnectionsAs(nodeA)
			a1.close()

			failTends(opened, old, 1, moveFailedTends)
			gm.Expect(old.moveAddress).To(gm.Equal(second.String()), "the move must have tried B's address")
			gm.Expect(nodeOnAddress(opened, nodeA, second)).To(gm.BeFalse(), "A must not move onto B's socket")
			gm.Expect(opened.GetNodes()).To(gm.HaveLen(2))
			gm.Expect(nodeNamed(opened, nodeB)).To(gm.BeIdenticalTo(liveB))
			gm.Expect(liveB.host.Name).To(gm.Equal(otherForm))
			gm.Expect(liveB.failures.Get()).To(gm.Equal(0))
		})

		gg.It("does not move two nodes onto one address in the same tend", func() {
			requireThird()
			hostA := registerHostname("shared-a", first, second)
			hostB := registerHostname("shared-b", third, second)
			port := freePortOn(first, second, third)
			a1 := startServer(first, port, nodeA)
			b1 := startServer(third, port, nodeB)
			a1.setPeers("1,3000,[[" + nodeB + ",,[" + hostB + ":" + strconv.Itoa(port) + "]]]")
			b1.setPeers("1,3000,[[" + nodeA + ",,[" + hostA + ":" + strconv.Itoa(port) + "]]]")
			opened := connectWith(hostA, port, 500*time.Millisecond, time.Hour)
			gm.Expect(opened.GetNodes()).To(gm.HaveLen(2))
			gm.Expect(opened.GetNodes()[0].name).To(gm.Equal(nodeA), "node A must move first in a tend")

			// One load balancer address answers as A to A's move, then as B to B's.
			balancer := startServer(second, port, nodeA)
			balancer.answerNodeInTurn(nodeA, nodeB)
			a1.close()
			b1.close()

			for tend := 1; tend <= moveFailedTends+1 && !nodeOnAddress(opened, nodeA, second); tend++ {
				_ = opened.cluster.tend()
			}
			gm.Expect(nodeOnAddress(opened, nodeA, second)).To(gm.BeTrue(), "node A never moved")
			gm.Expect(nodeOnAddress(opened, nodeB, second)).To(gm.BeFalse(), "node B moved onto the address node A took in the same tend")
			failingB := nodeNamed(opened, nodeB)
			gm.Expect(failingB).ToNot(gm.BeNil(), "node B left the cluster")
			gm.Expect(failingB.moveAddress).To(gm.Equal(second.String()), "node B did not try the address node A took in the same tend")
		})

		gg.DescribeTable("does not add a new peer on an address a node moved to in the same tend",
			func(listedByHostname bool) {
				requireThird()
				hostA := registerHostname("moved-a", first, second)
				port := freePortOn(first, second, third)
				a1 := startServer(first, port, nodeA)
				b := startServer(third, port, nodeB)
				a1.setPeers("1,3000,[[" + nodeB + ",,[" + third.String() + ":" + strconv.Itoa(port) + "]]]")
				b.setPeers("1,3000,[[" + nodeA + ",,[" + hostA + ":" + strconv.Itoa(port) + "]]]")
				opened := connectWith(hostA, port, 500*time.Millisecond, time.Hour)
				gm.Expect(opened.GetNodes()).To(gm.HaveLen(2))
				old := nodeNamed(opened, nodeA)

				a1.close()
				failTends(opened, old, 1, moveFailedTends-1)

				// One load balancer address answers as A to A's move, then as the
				// new peer C that B starts listing in the same tend.
				balancer := startServer(second, port, nodeA)
				balancer.answerNodeInTurn(nodeA, nodeC)
				// C also serves on another port. A listed address is skipped before
				// connecting, so C is added on its next one. A hostname only shows
				// the shared address after connecting, which stops C.
				portC := freePortOn(first)
				startServer(first, portC, nodeC)
				hostC := second.String()
				if listedByHostname {
					hostC = registerHostname("peer-c", second)
				}
				b.setPeers("2,3000,[[" + nodeA + ",,[" + hostA + ":" + strconv.Itoa(port) + "]],[" +
					nodeC + ",,[" + hostC + ":" + strconv.Itoa(port) + "," + first.String() + ":" + strconv.Itoa(portC) + "]]]")
				_ = opened.cluster.tend()

				gm.Expect(nodeOnAddress(opened, nodeA, second)).To(gm.BeTrue(), "node A did not move")
				nodeCNow := nodeNamed(opened, nodeC)
				if listedByHostname {
					gm.Expect(nodeCNow).To(gm.BeNil(), "new peer C was not stopped at the address node A moved to")
				} else {
					gm.Expect(nodeCNow).ToNot(gm.BeNil(), "new peer C did not skip the address node A moved to")
					gm.Expect(nodeCNow.host.String()).To(gm.Equal(NewHost(first.String(), portC).String()), "new peer C did not skip the address node A moved to")
				}
			},
			gg.Entry("when the peer lists the address", false),
			gg.Entry("when the peer lists a hostname that resolves to the address", true),
		)

		gg.It("does not move a node advertised by its hostname through the peer path sooner", func() {
			// The failing node must not be on loopback: peerExists keeps a
			// localhost node without looking at the peer hosts.
			lan := nonLoopbackIPv4()
			if lan == nil {
				gg.Skip("no non-loopback IPv4 address to bind")
			}
			hostA := registerHostname("peer", lan, second)
			portA := freePortOn(lan, second)
			portB := freePortOn(lan, second)
			peersOfA := "1,3000,[[" + nodeB + ",,[" + lan.String() + ":" + strconv.Itoa(portB) + "]]]"

			a1 := startServer(lan, portA, nodeA)
			a1.setPeers(peersOfA)
			startServer(lan, portB, nodeB).setPeers("1,3000,[[" + nodeA + ",,[" + hostA + ":" + strconv.Itoa(portA) + "]]]")
			opened := connectWith(hostA, portA, 500*time.Millisecond, time.Hour)
			gm.Expect(opened.GetNodes()).To(gm.HaveLen(2))
			old := nodeNamed(opened, nodeA)
			gm.Expect(old.host.IsLocalhost()).To(gm.BeFalse())

			startServer(second, portA, nodeA).setPeers(peersOfA)
			a1.close()

			failTends(opened, old, 1, moveFailedTends-1)

			_ = opened.cluster.tend()
			gm.Expect(nodeOnAddress(opened, nodeA, second)).To(gm.BeTrue())
			gm.Expect(old.IsActive()).To(gm.BeFalse())
		})

		gg.It("moves a node advertised by its hostname when the hostname now resolves to one new address", func() {
			// The failing node must not be on loopback: peerExists keeps a
			// localhost node without looking at the peer hosts.
			lan := nonLoopbackIPv4()
			if lan == nil {
				gg.Skip("no non-loopback IPv4 address to bind")
			}
			hostB := registerHostname("single", lan)
			portA := freePortOn(first, second)
			portB := freePortOn(lan, second)
			peersOfA := "1,3000,[[" + nodeB + ",,[" + hostB + ":" + strconv.Itoa(portB) + "]]]"
			peersOfB := "1,3000,[[" + nodeA + ",,[" + first.String() + ":" + strconv.Itoa(portA) + "]]]"

			startServer(first, portA, nodeA).setPeers(peersOfA)
			b1 := startServer(lan, portB, nodeB)
			b1.setPeers(peersOfB)
			opened := connectWith(first.String(), portA, 500*time.Millisecond, time.Hour)
			gm.Expect(opened.GetNodes()).To(gm.HaveLen(2))
			old := nodeNamed(opened, nodeB)
			gm.Expect(old.failoverHostname).To(gm.Equal(hostB))
			gm.Expect(old.host.IsLocalhost()).To(gm.BeFalse())

			startServer(second, portB, nodeB).setPeers(peersOfB)
			setAddresses(hostB, second)
			b1.close()

			failTends(opened, old, 1, moveFailedTends-1)

			_ = opened.cluster.tend()
			gm.Expect(nodeOnAddress(opened, nodeB, second)).To(gm.BeTrue())
			gm.Expect(old.IsActive()).To(gm.BeFalse())
			gm.Expect(opened.GetNodes()).To(gm.HaveLen(2))
			gm.Expect(nodeNamed(opened, nodeB).failoverHostname).To(gm.Equal(hostB))
		})

		gg.It("keeps the TLS name and connects to the new address of a moved node", func() {
			const tlsName = "node-a.example.com"
			hostname := registerHostname("tls", first, second)
			port := freePortOn(first, second)
			live := startServer(first, port, nodeA)
			opened := connectWith(hostname, port, 500*time.Millisecond, time.Hour)
			old := nodeNamed(opened, nodeA)
			gm.Expect(old).ToNot(gm.BeNil())
			old.host.TLSName = tlsName

			startServer(second, port, nodeA)
			live.close()
			failTends(opened, old, 1, moveFailedTends-1)
			_ = opened.cluster.tend()

			moved := nodeNamed(opened, nodeA)
			gm.Expect(moved).ToNot(gm.BeIdenticalTo(old), "the node should be replaced")
			gm.Expect(moved.GetHost().Name).To(gm.Equal(second.String()), "the moved node reports its new IP")
			gm.Expect(moved.GetHost().TLSName).To(gm.Equal(tlsName))
			gm.Expect(moved.dialHost().Name).To(gm.Equal(second.String()))
			gm.Expect(moved.dialHost().TLSName).To(gm.Equal(tlsName), "the new address keeps the node's TLS name")
			gm.Expect(moved.failoverHostname).To(gm.Equal(hostname), "the moved node can move again")

			gm.Expect(nodeOwnsPartitions(opened, nodeA, second)).To(gm.BeTrue(), "every master partition routes to the moved node")
			conn, err := moved.newConnection(true)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			defer conn.Close()
			remote := conn.conn.RemoteAddr().(*net.TCPAddr)
			gm.Expect(remote.IP.String()).To(gm.Equal(second.String()), "new connections reach the new address")
			gm.Expect(remote.Port).To(gm.Equal(port))
			record, err := opened.Get(nil, mustKey(namespace, "set", 1))
			gm.Expect(err).ToNot(gm.HaveOccurred(), "a command succeeds through the moved node")
			gm.Expect(record).ToNot(gm.BeNil())
		})

		gg.It("does not replace a node with itself when its hostname still resolves only to the failed address", func() {
			hostname := registerHostname("same", first)
			port := freePortOn(first, second)
			live := startServer(first, port, nodeA)
			opened := connectWith(hostname, port, 500*time.Millisecond, time.Hour)
			old := nodeNamed(opened, nodeA)
			gm.Expect(old.failoverHostname).To(gm.Equal(hostname))

			lookups := lookupCount(hostname)
			live.close()

			failTends(opened, old, 1, moveFailedTends+1)
			gm.Expect(lookupCount(hostname)).To(gm.Equal(lookups+2), "tends 3 and 4 look up the hostname")
			gm.Expect(old.moveAddress).To(gm.BeEmpty())
			gm.Expect(opened.GetNodes()).To(gm.HaveLen(1))
		})

		gg.It("does not move a node seeded through a load balancer that advertises an IP", func() {
			lan := nonLoopbackIPv4()
			if lan == nil {
				gg.Skip("no non-loopback IPv4 address to bind")
			}
			balancer := registerHostname("balancer", lan)
			port := freePortOn(first, lan)
			startServer(lan, port, nodeA).advertiseService(net.JoinHostPort(first.String(), strconv.Itoa(port)))
			live := startServer(first, port, nodeA)

			opened := connectWith(balancer, port, 500*time.Millisecond, time.Hour)
			old := nodeNamed(opened, nodeA)
			gm.Expect(old.host.Name).To(gm.Equal(first.String()))
			gm.Expect(old.failoverHostname).To(gm.BeEmpty())

			lookups := lookupCount(balancer)
			live.close()

			failTends(opened, old, 1, moveFailedTends+1)
			gm.Expect(lookupCount(balancer)).To(gm.Equal(lookups))
			gm.Expect(nodeOnAddress(opened, nodeA, lan)).To(gm.BeFalse())
		})

		gg.It("does not move a node seeded through a load balancer that advertises a hostname", func() {
			lan := nonLoopbackIPv4()
			if lan == nil {
				gg.Skip("no non-loopback IPv4 address to bind")
			}
			balancer := registerHostname("balancer", lan)
			port := freePortOn(first, lan)
			startServer(lan, port, nodeA).advertiseService(net.JoinHostPort("localhost", strconv.Itoa(port)))
			live := startServer(first, port, nodeA)

			opened := connectWith(balancer, port, 500*time.Millisecond, time.Hour)
			old := nodeNamed(opened, nodeA)
			gm.Expect(old.host.Name).To(gm.Equal("localhost"))
			gm.Expect(old.failoverHostname).To(gm.BeEmpty())

			lookups := lookupCount("localhost")
			live.close()

			failTends(opened, old, 1, moveFailedTends+1)
			gm.Expect(lookupCount("localhost")).To(gm.Equal(lookups))
		})

		gg.It("moves a node joined by the hostname it advertises and keeps reporting that hostname", func() {
			lan := nonLoopbackIPv4()
			if lan == nil {
				gg.Skip("no non-loopback IPv4 address to bind")
			}
			if !canBindIP(net.IPv6loopback) {
				gg.Skip("::1 cannot be bound locally")
			}
			// The load balancer check dials the advertised hostname through the system resolver.
			const advertised = "node-a.localhost"
			resolved, err := origLookup(advertised)
			if err != nil || !slices.Contains(resolved, first.String()) || !slices.Contains(resolved, net.IPv6loopback.String()) {
				gg.Skip(advertised + " does not resolve to 127.0.0.1 and ::1")
			}
			setAddresses(advertised, first, net.IPv6loopback)
			balancer := registerHostname("balancer", lan)
			port := freePortOn(first, net.IPv6loopback, lan)
			startServer(lan, port, nodeA).advertiseService(net.JoinHostPort(advertised, strconv.Itoa(port)))
			onFirst := startServer(first, port, nodeA)
			onIPv6 := startServer(net.IPv6loopback, port, nodeA)

			opened := connectWith(balancer, port, 500*time.Millisecond, time.Hour)
			old := nodeNamed(opened, nodeA)
			gm.Expect(old).ToNot(gm.BeNil())
			gm.Expect(old.GetHost().Name).To(gm.Equal(advertised))
			gm.Expect(old.failoverHostname).To(gm.BeEmpty())

			pinned, other := onFirst, net.IPv6loopback
			if net.ParseIP(old.dialHost().Name).Equal(net.IPv6loopback) {
				pinned, other = onIPv6, first
			}
			balancerLookups := lookupCount(balancer)
			pinned.close()
			failTends(opened, old, 1, moveFailedTends-1)
			_ = opened.cluster.tend()

			moved := nodeNamed(opened, nodeA)
			gm.Expect(moved).ToNot(gm.BeIdenticalTo(old), "the node should be replaced")
			gm.Expect(old.IsActive()).To(gm.BeFalse())
			gm.Expect(moved.GetHost()).To(gm.Equal(old.GetHost()), "the moved node keeps reporting its advertised hostname")
			gm.Expect(net.ParseIP(moved.dialHost().Name).Equal(other)).To(gm.BeTrue(), "the moved node dials %s, want %s", moved.dialHost(), other)
			gm.Expect(lookupCount(balancer)).To(gm.Equal(balancerLookups), "the balancer hostname is not looked up")

			conn, err := moved.newConnection(true)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			defer conn.Close()
			gm.Expect(conn.conn.RemoteAddr().(*net.TCPAddr).IP.Equal(other)).To(gm.BeTrue(), "new connections reach the live address")
			partitions := opened.cluster.getPartitions()[namespace]
			gm.Expect(partitions).ToNot(gm.BeNil())
			gm.Expect(partitions.Replicas[0]).To(gm.HaveEach(gm.BeIdenticalTo(moved)), "every master partition routes to the moved node")
			record, err := opened.Get(nil, mustKey(namespace, "set", 1))
			gm.Expect(err).ToNot(gm.HaveOccurred(), "a command succeeds through the moved node")
			gm.Expect(record).ToNot(gm.BeNil())
		})

		gg.It("looks up the hostname on the tend goroutine", func() {
			const delay = 300 * time.Millisecond
			hostname := registerHostname("slow", first, second)
			port := freePortOn(first, second)
			live := startServer(first, port, nodeA)
			opened := connectWith(hostname, port, 500*time.Millisecond, time.Hour)
			old := nodeNamed(opened, nodeA)

			startServer(second, port, nodeA)
			setLookupDelay(delay)
			live.close()

			for tend := 1; tend < moveFailedTends; tend++ {
				begin := time.Now()
				_ = opened.cluster.tend()
				gm.Expect(time.Since(begin)).To(gm.BeNumerically("<", delay), "tend %d", tend)
			}

			begin := time.Now()
			_ = opened.cluster.tend()
			gm.Expect(time.Since(begin)).To(gm.BeNumerically(">=", delay))
			gm.Expect(nodeOnAddress(opened, nodeA, second)).To(gm.BeTrue())
			gm.Expect(old.IsActive()).To(gm.BeFalse())
		})
	})

	gg.Context("staggered connect for new peers", func() {
		var port int

		gg.BeforeEach(func() {
			port = stablePortOn(first, second)
		})

		// openCluster connects to a seed on its own port, so the servers on
		// port only see the validation under test. Timeout and interval set
		// the stagger bound.
		openCluster := func(timeout, interval time.Duration) *Cluster {
			seed := startServer(first, freePortOn(first), nodeA)
			return connectWith(first.String(), seed.port(), timeout, interval).cluster
		}

		validate := func(cluster *Cluster, hostname string) (*nodeValidator, Error, time.Duration) {
			nv := &nodeValidator{}
			begin := time.Now()
			err := nv.validateNode(cluster, NewHost(hostname, port))
			return nv, err, time.Since(begin)
		}

		requireHung := func(n int) []net.IP {
			hung := hungAddresses(n)
			if hung == nil {
				gg.Skip("TEST-NET addresses do not hang on this network")
			}
			return hung
		}

		gg.It("validates on the connection that won the race and pins the peer to that address", func() {
			cluster := openCluster(2*time.Second, time.Hour)
			live := startServer(first, port, nodeB)
			other := startServer(second, port, nodeB)

			nv, err, _ := validate(cluster, registerHostname("reuse", first, second))

			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(nv.name).To(gm.Equal(nodeB))
			gm.Expect(nv.primaryHost.Name).To(gm.Equal(first.String()))
			gm.Expect(nv.connectHost.Name).To(gm.Equal(first.String()))
			gm.Expect(nv.connectHost.Port).To(gm.Equal(port))
			accepts, _ := live.acceptStats()
			gm.Expect(accepts).To(gm.Equal(1), "the winning connection is validated, not dialed again")
			accepts, _ = other.acceptStats()
			gm.Expect(accepts).To(gm.Equal(0))
		})

		gg.It("joins a peer whose login outlasts the tend interval but not LoginTimeout", func() {
			const interval = 200 * time.Millisecond
			seed := startServer(first, freePortOn(first), nodeA)
			cluster := connectAsUser(first.String(), seed.port(), 2*time.Second, interval, 2*time.Second).cluster
			live := startServer(first, port, nodeB)
			live.setLoginDelay(3 * interval)

			nv, err, elapsed := validate(cluster, registerHostname("slowlogin", first, second))

			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(nv.name).To(gm.Equal(nodeB))
			gm.Expect(nv.connectHost.Name).To(gm.Equal(first.String()))
			gm.Expect(elapsed).To(gm.BeNumerically(">=", 3*interval), "login keeps LoginTimeout, not the tend interval")
		})

		gg.It("starts the next address after the stagger delay when an address hangs", func() {
			hung := requireHung(1)
			cluster := openCluster(2*time.Second, time.Hour)
			startServer(first, port, nodeB)

			nv, err, elapsed := validate(cluster, registerHostname("hung", hung[0], first))

			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(nv.primaryHost.Name).To(gm.Equal(first.String()))
			gm.Expect(elapsed).To(gm.BeNumerically(">=", staggerDelay))
			gm.Expect(elapsed).To(gm.BeNumerically("<", time.Second))
		})

		gg.It("starts the next address at once when an address refuses", func() {
			cluster := openCluster(2*time.Second, time.Hour)
			startServer(first, port, nodeB)

			nv, err, elapsed := validate(cluster, registerHostname("refused", second, first))

			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(nv.primaryHost.Name).To(gm.Equal(first.String()))
			gm.Expect(elapsed).To(gm.BeNumerically("<", staggerDelay))
		})

		// The fourth of four addresses is the only one that answers, so its
		// first accept comes three stagger delays after validation begins.
		lastAddressAccepted := func(timeout time.Duration) time.Duration {
			hung := requireHung(3)
			cluster := openCluster(timeout, time.Hour)
			live := startServer(first, port, nodeB)

			begin := time.Now()
			nv, err, _ := validate(cluster, registerHostname("last", hung[0], hung[1], hung[2], first))

			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(nv.primaryHost.Name).To(gm.Equal(first.String()))
			accepts, accepted := live.acceptStats()
			gm.Expect(accepts).To(gm.BeNumerically(">=", 1))
			return accepted.Sub(begin)
		}

		gg.It("spaces the address connects by half the timeout split across the addresses", func() {
			// Timeout/2 = 600ms over 4 addresses is 150ms, between the 100ms floor and the 250ms cap.
			elapsed := lastAddressAccepted(1200 * time.Millisecond)

			gm.Expect(elapsed).To(gm.BeNumerically(">=", 3*150*time.Millisecond))
			gm.Expect(elapsed).To(gm.BeNumerically("<", 3*150*time.Millisecond+100*time.Millisecond))
		})

		gg.It("spaces the address connects at least 100ms apart when the split is smaller", func() {
			// Timeout/2 = 200ms over 4 addresses is 50ms, raised to the 100ms floor.
			elapsed := lastAddressAccepted(400 * time.Millisecond)

			gm.Expect(elapsed).To(gm.BeNumerically(">=", 3*minStaggerDelay))
			gm.Expect(elapsed).To(gm.BeNumerically("<", 3*minStaggerDelay+100*time.Millisecond))
		})

		gg.It("gives up at the tend interval even when half the timeout is shorter", func() {
			hung := requireHung(2)
			const interval = 300 * time.Millisecond
			cluster := openCluster(400*time.Millisecond, interval)
			hostname := registerHostname("allhung", hung[0], hung[1])

			_, err, elapsed := validate(cluster, hostname)

			gm.Expect(err).To(gm.HaveOccurred())
			gm.Expect(err.(*AerospikeError).ResultCode).To(gm.Equal(types.TIMEOUT))
			gm.Expect(err.Error()).To(gm.ContainSubstring(fmt.Sprintf("No connection to %s completed for 2 addresses within %s", NewHost(hostname, port), interval)))
			gm.Expect(elapsed).To(gm.BeNumerically(">=", interval), "Timeout/2 is 200ms and must not end validation")
			gm.Expect(elapsed).To(gm.BeNumerically("<", interval+300*time.Millisecond))
		})

		gg.It("fails within the tend interval when it is below half the timeout", func() {
			hung := requireHung(2)
			const interval = 200 * time.Millisecond
			cluster := openCluster(4*time.Second, interval)

			_, err, elapsed := validate(cluster, registerHostname("interval", hung[0], hung[1]))

			gm.Expect(err).To(gm.HaveOccurred())
			gm.Expect(elapsed).To(gm.BeNumerically(">=", interval))
			gm.Expect(elapsed).To(gm.BeNumerically("<", interval+300*time.Millisecond))
		})

		gg.It("reports the validation failure, not a timeout, when an address connected", func() {
			hung := requireHung(1)
			const interval = 300 * time.Millisecond
			cluster := openCluster(4*time.Second, interval)
			startServer(first, port, nodeB)
			policy := cluster.clientPolicy.Load().copy()
			policy.ClusterName = "other-cluster"
			cluster.clientPolicy.Store(policy)

			_, err, elapsed := validate(cluster, registerHostname("mismatch", first, hung[0]))

			gm.Expect(err).To(gm.HaveOccurred())
			gm.Expect(err.(*AerospikeError).ResultCode).To(gm.Equal(types.CLUSTER_NAME_MISMATCH_ERROR))
			gm.Expect(err.Error()).ToNot(gm.ContainSubstring("No connection to"))
			gm.Expect(elapsed).To(gm.BeNumerically(">=", interval), "the hung address is tried until the tend interval")
		})

		gg.It("reports the validation failure when the other address refuses", func() {
			cluster := openCluster(4*time.Second, time.Hour)
			startServer(first, port, nodeB)
			policy := cluster.clientPolicy.Load().copy()
			policy.ClusterName = "other-cluster"
			cluster.clientPolicy.Store(policy)

			_, err, _ := validate(cluster, registerHostname("mismatchrefused", first, second))

			gm.Expect(err).To(gm.HaveOccurred())
			gm.Expect(err.(*AerospikeError).ResultCode).To(gm.Equal(types.CLUSTER_NAME_MISMATCH_ERROR))
		})

		gg.It("connects a hostname with one address as before", func() {
			hung := requireHung(1)
			const timeout = time.Second
			cluster := openCluster(timeout, 100*time.Millisecond)

			_, err, elapsed := validate(cluster, registerHostname("single", hung[0]))

			gm.Expect(err).To(gm.HaveOccurred())
			gm.Expect(err.Error()).ToNot(gm.ContainSubstring("No connection to"))
			gm.Expect(elapsed).To(gm.BeNumerically(">=", timeout/2), "one address keeps the Timeout/2 dial, not the stagger bound")
		})

		gg.It("connects an IP literal as before", func() {
			hung := requireHung(1)
			const timeout = time.Second
			cluster := openCluster(timeout, 100*time.Millisecond)

			_, err, elapsed := validate(cluster, hung[0].String())

			gm.Expect(err).To(gm.HaveOccurred())
			gm.Expect(err.Error()).ToNot(gm.ContainSubstring("No connection to"))
			gm.Expect(elapsed).To(gm.BeNumerically(">=", timeout/2), "an IP literal keeps the Timeout/2 dial, not the stagger bound")
		})

		gg.It("still adds every node of a seed hostname with several addresses", func() {
			cluster := openCluster(2*time.Second, time.Hour)
			startServer(first, port, nodeB)
			startServer(second, port, nodeC)

			nv := &nodeValidator{}
			nodesToAdd := nodesToAddT{}
			err := nv.seedNodes(cluster, NewHost(registerHostname("seed", first, second), port), nodesToAdd)

			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(nodesToAdd).To(gm.HaveKey(nodeB))
			gm.Expect(nodesToAdd).To(gm.HaveKey(nodeC))
		})
	})

	gg.Context("seed-only cluster", func() {
		connectToSeeds := func(seeds ...*stubNodeServer) *Client {
			policy := NewClientPolicy()
			policy.TendInterval = time.Hour
			policy.SeedOnlyCluster = true
			hosts := make([]*Host, len(seeds))
			for i, seed := range seeds {
				hosts[i] = NewHost(first.String(), seed.port())
			}
			opened, err := NewClientWithPolicyAndHost(policy, hosts...)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			client = opened
			return opened
		}

		gg.It("takes the node that replaced a seed and never a peer", func() {
			replaced := startServer(first, freePortOn(first), nodeA)
			kept := startServer(first, freePortOn(first), nodeB)
			peerServer := startServer(first, freePortOn(first), nodeD)
			opened := connectToSeeds(replaced, kept)
			gm.Expect(opened.GetNodes()).To(gm.ConsistOf(
				gm.HaveField("GetName()", nodeA),
				gm.HaveField("GetName()", nodeB),
			))

			// The open tend connection and every new connection answer as C,
			// and the kept seed now lists a reachable peer.
			replaced.answerNodeInTurn(nodeC)
			replaced.answerNewConnectionsAs(nodeC)
			kept.setPeers("2,3000,[[" + nodeD + ",,[" + first.String() + ":" + strconv.Itoa(peerServer.port()) + "]]]")
			kept.setPeersGeneration(2)
			_ = opened.cluster.tend()
			_ = opened.cluster.tend()

			gm.Expect(opened.GetNodes()).To(gm.ConsistOf(
				gm.HaveField("GetName()", nodeB),
				gm.HaveField("GetName()", nodeC),
			))
			replacement := nodeNamed(opened, nodeC)
			gm.Expect(replacement.IsActive()).To(gm.BeTrue())
			gm.Expect(replacement.host.Port).To(gm.Equal(replaced.port()))
		})
	})

	gg.Context("last valid address of a peer hostname", func() {
		var (
			seedPort int
			peerPort int
			seed     *stubNodeServer
			hostB    string
		)

		// joinBOnSecond opens a client whose seed advertises node B by
		// hostname while B answers only on the second address, so the tend
		// adds B there.
		joinBOnSecond := func() (*Client, *stubNodeServer) {
			seedPort = freePortOn(first)
			peerPort = freePortOn(first, second)
			seed = startServer(first, seedPort, nodeA)
			hostB = registerHostname("rejoin", first, second)
			seed.setPeers("1,3000,[[" + nodeB + ",,[" + hostB + ":" + strconv.Itoa(peerPort) + "]]]")
			bOnSecond := startServer(second, peerPort, nodeB)

			opened := connectWith(first.String(), seedPort, 2*time.Second, time.Hour)
			gm.Eventually(func() bool { return nodeOnAddress(opened, nodeB, second) }, 5*time.Second, 5*time.Millisecond).Should(gm.BeTrue())
			return opened, bOnSecond
		}

		// validateB validates node B's hostname as the tend does for a new peer.
		validateB := func(opened *Client, ps *peers) *peer {
			candidate := &peer{nodeName: nodeB, hosts: []*Host{NewHost(hostB, peerPort)}}
			opened.cluster.validatePeer(ps, candidate)
			return candidate
		}

		gg.It("validates a peer on the address it last joined on before the first address the resolver returns", func() {
			opened, _ := joinBOnSecond()
			bOnFirst := startServer(first, peerPort, nodeB)

			candidate := validateB(opened, newPeers(4, 4))

			gm.Expect(candidate.validated).ToNot(gm.BeNil())
			gm.Expect(candidate.validated.connectHost.Name).To(gm.Equal(second.String()), "the resolver lists the first address first")
			accepts, _ := bOnFirst.acceptStats()
			gm.Expect(accepts).To(gm.Equal(0), "the resolver's first address was not dialed")
		})

		gg.It("falls back to another address when the last valid one no longer answers and tries the new one first next time", func() {
			opened, bOnSecond := joinBOnSecond()
			bOnSecond.close()
			startServer(first, peerPort, nodeB)

			ps := newPeers(4, 4)
			candidate := validateB(opened, ps)
			gm.Expect(candidate.validated).ToNot(gm.BeNil(), "falls back past the last valid address that no longer answers")
			gm.Expect(candidate.validated.connectHost.Name).To(gm.Equal(first.String()))
			added := opened.cluster.addValidatedPeers(ps, []*peer{candidate})
			gm.Expect(added).To(gm.HaveLen(1))
			defer added[0].Close()

			bBackOnSecond := startServer(second, peerPort, nodeB)
			setAddresses(hostB, second, first)
			rejoined := validateB(opened, newPeers(4, 4))

			gm.Expect(rejoined.validated).ToNot(gm.BeNil())
			gm.Expect(rejoined.validated.connectHost.Name).To(gm.Equal(first.String()), "the address B rejoined on is now the last valid one")
			accepts, _ := bBackOnSecond.acceptStats()
			gm.Expect(accepts).To(gm.Equal(0), "the resolver's first address was not dialed")
		})

		gg.It("puts the address a node moved to first for its hostname", func() {
			hostname := registerHostname("moved", first, second)
			port := freePortOn(first, second)
			live := startServer(first, port, nodeA)
			opened := connectSeedOnly(hostname, port)

			startServer(second, port, nodeA)
			live.close()
			gm.Eventually(func() bool { return nodeOnAddress(opened, nodeA, second) }, 10*time.Second, 5*time.Millisecond).Should(gm.BeTrue())

			ordered := opened.cluster.lastValidAddressFirst([]*Host{NewHost(first.String(), port), NewHost(second.String(), port)}, NewHost(hostname, port))
			gm.Expect(ordered[0].Name).To(gm.Equal(second.String()))
			gm.Expect(ordered[1].Name).To(gm.Equal(first.String()))
		})

		gg.It("rejoins a peer on its new address after another node took the address it last joined on", func() {
			opened, bOnSecond := joinBOnSecond()
			seed.setPeers(fmt.Sprintf("2,3000,[[%s,,[%s:%d]],[%s,,[%s]]]",
				nodeB, hostB, peerPort, nodeC, net.JoinHostPort(second.String(), strconv.Itoa(peerPort))))
			generation := 1
			tendWithNewPeersGeneration := func() {
				generation++
				seed.setPeersGeneration(generation)
				_ = opened.cluster.tend()
			}

			bOnSecond.close()
			startServer(second, peerPort, nodeC)
			startServer(first, peerPort, nodeB)

			for tend := 0; tend < 3 && nodeNamed(opened, nodeB) != nil; tend++ {
				tendWithNewPeersGeneration()
			}
			gm.Expect(nodeNamed(opened, nodeB)).To(gm.BeNil(), "B is removed once C answers on its address")
			gm.Expect(nodeOnAddress(opened, nodeC, second)).To(gm.BeTrue(), "C joins on the address B left")

			for range 3 {
				tendWithNewPeersGeneration()
			}
			gm.Expect(nodeOnAddress(opened, nodeB, first)).To(gm.BeTrue(), "B rejoins through its hostname on its new address")
			gm.Expect(nodeOnAddress(opened, nodeC, second)).To(gm.BeTrue(), "C stays on its address")
		})

		gg.It("does not prefer the address of a peer's hostname where another node answered", func() {
			seedPort = freePortOn(first)
			peerPort = freePortOn(first, second)
			seed = startServer(first, seedPort, nodeA)
			hostB = registerHostname("other", second, first)
			seed.setPeers("1,3000,[[" + nodeB + ",,[" + hostB + ":" + strconv.Itoa(peerPort) + "]]]")
			startServer(second, peerPort, nodeC)
			startServer(first, peerPort, nodeB)

			opened := connectWith(first.String(), seedPort, 2*time.Second, time.Hour)
			gm.Eventually(func() bool { return nodeOnAddress(opened, nodeC, second) }, 5*time.Second, 5*time.Millisecond).Should(gm.BeTrue(), "C answers first on B's hostname and joins")
			gm.Expect(nodeNamed(opened, nodeB)).To(gm.BeNil())

			seed.setPeers(fmt.Sprintf("2,3000,[[%s,,[%s:%d]],[%s,,[%s]]]",
				nodeB, hostB, peerPort, nodeC, net.JoinHostPort(second.String(), strconv.Itoa(peerPort))))
			setAddresses(hostB, first, second)
			for generation := 2; generation <= 4; generation++ {
				seed.setPeersGeneration(generation)
				_ = opened.cluster.tend()
			}

			gm.Expect(nodeOnAddress(opened, nodeB, first)).To(gm.BeTrue(), "B joins once the resolver lists its address first")
			gm.Expect(nodeOnAddress(opened, nodeC, second)).To(gm.BeTrue(), "C stays on its address")
		})
	})

	gg.DescribeTable("orders a peer hostname's addresses with the last valid one first",
		func(last string, resolved []string, expected []string) {
			cluster := &Cluster{}
			hostname := NewHost("peer.example", 3000)
			if last != "" {
				cluster.rememberValidAddress(&nodeValidator{failoverHostname: hostname.Name, connectHost: NewHost(last, 3000)})
			}
			aliases := make([]*Host, len(resolved))
			for i, address := range resolved {
				aliases[i] = NewHost(address, 3000)
			}

			ordered := cluster.lastValidAddressFirst(aliases, hostname)

			names := make([]string, len(ordered))
			for i, alias := range ordered {
				names[i] = alias.Name
			}
			gm.Expect(names).To(gm.Equal(expected))
		},
		gg.Entry("in resolver order when none is remembered", "", []string{"10.0.0.1", "10.0.0.2"}, []string{"10.0.0.1", "10.0.0.2"}),
		gg.Entry("with the remembered one first and the rest in resolver order", "10.0.0.3", []string{"10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4"}, []string{"10.0.0.3", "10.0.0.1", "10.0.0.2", "10.0.0.4"}),
		gg.Entry("in resolver order when the remembered one no longer resolves", "10.0.0.9", []string{"10.0.0.1", "10.0.0.2"}, []string{"10.0.0.1", "10.0.0.2"}),
		gg.Entry("matching an IPv6 address written another way", "2001:db8::0:1", []string{"2001:db8::2", "2001:db8::1"}, []string{"2001:db8::1", "2001:db8::2"}),
	)

	gg.It("remembers the last valid address under the hostname exactly as written", func() {
		cluster := &Cluster{}
		cluster.rememberValidAddress(&nodeValidator{failoverHostname: "peer.example", connectHost: NewHost("10.0.0.2", 3000)})
		aliases := []*Host{NewHost("10.0.0.1", 3000), NewHost("10.0.0.2", 3000)}

		gm.Expect(cluster.lastValidAddressFirst(aliases, NewHost("peer.example", 3000))[0].Name).To(gm.Equal("10.0.0.2"))
		gm.Expect(cluster.lastValidAddressFirst(aliases, NewHost("PEER.example", 3000))[0].Name).To(gm.Equal("10.0.0.1"), "another letter case is another hostname")
		gm.Expect(cluster.lastValidAddressFirst(aliases, NewHost("peer.example", 3001))[0].Name).To(gm.Equal("10.0.0.1"), "another port is another host")
	})
})

// thirdAddress returns a local address other than first and second that can
// be bound, or nil.
func thirdAddress(first, second net.IP) net.IP {
	for _, ip := range []net.IP{net.IPv6loopback, nonLoopbackIPv4()} {
		if ip != nil && !ip.Equal(first) && !ip.Equal(second) && canBindIP(ip) {
			return ip
		}
	}
	return nil
}

func nonLoopbackIPv4() net.IP {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return nil
	}
	for _, addr := range addrs {
		ipNet, ok := addr.(*net.IPNet)
		if !ok || ipNet.IP.IsLoopback() || ipNet.IP.To4() == nil || !ipNet.IP.IsGlobalUnicast() {
			continue
		}
		if canBindIP(ipNet.IP) {
			return ipNet.IP.To4()
		}
	}
	return nil
}

func peersFor(hostname string, names []string, ports []int, skip int) string {
	var b strings.Builder
	b.WriteString("1,3000,[")
	wrote := false
	for i, name := range names {
		if i == skip {
			continue
		}
		if wrote {
			b.WriteByte(',')
		}
		b.WriteString("[" + name + ",,[" + hostname + ":" + strconv.Itoa(ports[i]) + "]]")
		wrote = true
	}
	b.WriteByte(']')
	return b.String()
}

func nodeNamed(client *Client, name string) *Node {
	for _, node := range client.GetNodes() {
		if node.GetName() == name {
			return node
		}
	}
	return nil
}

func nodeOnAddress(client *Client, name string, ip net.IP) bool {
	node := nodeNamed(client, name)
	return node != nil && node.IsActive() && node.host.Name == ip.String()
}

func nodeOwnsPartitions(client *Client, name string, ip net.IP) bool {
	node := nodeNamed(client, name)
	if node == nil || !node.IsActive() || node.host.Name != ip.String() {
		return false
	}
	partMap := client.cluster.getPartitions()
	partitions := partMap["test"]
	if partitions == nil || len(partitions.Replicas) == 0 {
		return false
	}
	for _, owner := range partitions.Replicas[0] {
		if owner == nil || owner.GetName() != name || owner.host.Name != ip.String() {
			return false
		}
	}
	return true
}

func mustKey(namespace, set string, value int) *Key {
	key, err := NewKey(namespace, set, value)
	if err != nil {
		panic(err)
	}
	return key
}

// hungAddresses returns n TEST-NET addresses whose TCP connect does not
// complete, or nil when the network answers them at once.
func hungAddresses(n int) []net.IP {
	ips := make([]net.IP, n)
	for i := range ips {
		ips[i] = net.IPv4(192, 0, 2, byte(i+1)).To4()
	}
	conn, err := net.DialTimeout("tcp", net.JoinHostPort(ips[0].String(), "3000"), 50*time.Millisecond)
	if err == nil {
		conn.Close()
		return nil
	}
	if netErr, ok := err.(net.Error); !ok || !netErr.Timeout() {
		return nil
	}
	return ips
}

func secondLoopback() net.IP {
	ip := net.ParseIP("127.0.0.2")
	if canBindIP(ip) {
		return ip
	}
	return nil
}

func canBindIP(ip net.IP) bool {
	listener, err := net.Listen("tcp", net.JoinHostPort(ip.String(), "0"))
	if err != nil {
		return false
	}
	listener.Close()
	return true
}

func freePortOn(ips ...net.IP) int {
	for range 100 {
		listener, err := net.Listen("tcp", net.JoinHostPort(ips[len(ips)-1].String(), "0"))
		if err != nil {
			continue
		}
		port := listener.Addr().(*net.TCPAddr).Port
		listener.Close()
		if portFreeOn(port, ips[:len(ips)-1]) {
			return port
		}
	}
	panic(fmt.Sprintf("no port free on every address of %v", ips))
}

// The port also reaches TEST-NET addresses; CI egress monitoring treats each new port there as a new destination.
const stablePortBase, stablePortCount = 31000, 50

func stablePortOn(ips ...net.IP) int {
	for port := stablePortBase; port < stablePortBase+stablePortCount; port++ {
		if portFreeOn(port, ips) {
			return port
		}
	}
	panic(fmt.Sprintf("no port in %d-%d free on every address of %v", stablePortBase, stablePortBase+stablePortCount-1, ips))
}

func portFreeOn(port int, ips []net.IP) bool {
	for _, ip := range ips {
		probe, err := net.Listen("tcp", net.JoinHostPort(ip.String(), strconv.Itoa(port)))
		if err != nil {
			return false
		}
		probe.Close()
	}
	return true
}

// countingPassThroughTranslator leaves addresses unchanged and counts view
// change notifications.
type countingPassThroughTranslator struct {
	passThroughAddressTranslator
	notifications atomic.Int64
}

func (translator *countingPassThroughTranslator) OnClusterViewChanged(int64) {
	translator.notifications.Add(1)
}

type stubNodeServer struct {
	listener net.Listener
	nodeName string
	replicas string

	mu               sync.Mutex
	peers            string
	conns            []net.Conn
	silent           bool
	silentAfterLogin bool
	loginDelay       time.Duration
	accepts          int
	firstAccept      time.Time
	hangs            []time.Duration
	nodeTurns        []string
	clusterNames     []string
	answerDelays     []time.Duration
	alternatePeers   string
	peersGeneration  string
	service          string
}

func newStubNodeServer(ip net.IP, port int, nodeName string) (*stubNodeServer, error) {
	listener, err := net.Listen("tcp", net.JoinHostPort(ip.String(), strconv.Itoa(port)))
	if err != nil {
		return nil, err
	}

	server := &stubNodeServer{
		listener: listener,
		nodeName: nodeName,
		replicas: stubReplicas(true),
		peers:    "1,3000,[]",
	}
	go server.serve()
	return server, nil
}

func (server *stubNodeServer) port() int {
	return server.listener.Addr().(*net.TCPAddr).Port
}

// stubReplicas is a replicas reply that claims every partition of the test
// namespace, or none.
func stubReplicas(ownsPartitions bool) string {
	fill := byte(0x00)
	if ownsPartitions {
		fill = 0xff
	}
	bitmap := bytes.Repeat([]byte{fill}, 4096/8)
	return "test:0,1," + base64.StdEncoding.EncodeToString(bitmap) + ";"
}

func (server *stubNodeServer) setOwnsPartitions(ownsPartitions bool) {
	server.mu.Lock()
	server.replicas = stubReplicas(ownsPartitions)
	server.mu.Unlock()
}

func (server *stubNodeServer) setPeers(peers string) {
	server.mu.Lock()
	server.peers = peers
	server.mu.Unlock()
}

// setPeersGeneration sets the peers generation the server reports, "1" until set.
func (server *stubNodeServer) setPeersGeneration(generation int) {
	server.mu.Lock()
	server.peersGeneration = strconv.Itoa(generation)
	server.mu.Unlock()
}

// setAlternatePeers makes the server answer the alternate service and peers
// commands, like a node with an alternate access address.
func (server *stubNodeServer) setAlternatePeers(peers string) {
	server.mu.Lock()
	server.alternatePeers = peers
	server.mu.Unlock()
}

// advertiseService makes the server answer the standard service command with
// address, like a node seen through a load balancer.
func (server *stubNodeServer) advertiseService(address string) {
	server.mu.Lock()
	server.service = address
	server.mu.Unlock()
}

// setSilent makes the server accept connections and never answer, like a
// node that hangs after the TCP handshake.
func (server *stubNodeServer) setSilent() {
	server.mu.Lock()
	server.silent = true
	server.mu.Unlock()
}

// setSilentAfterLogin makes the server accept a login and then never answer,
// like a node that hangs once the user is authenticated.
func (server *stubNodeServer) setSilentAfterLogin() {
	server.mu.Lock()
	server.silentAfterLogin = true
	server.mu.Unlock()
}

// setLoginDelay makes the server wait delay before answering each login.
func (server *stubNodeServer) setLoginDelay(delay time.Duration) {
	server.mu.Lock()
	server.loginDelay = delay
	server.mu.Unlock()
}

// answerNewConnectionsAs makes connections accepted from now on report
// nodeName, while open connections keep the old name: two nodes behind one
// address.
func (server *stubNodeServer) answerNewConnectionsAs(nodeName string) {
	server.mu.Lock()
	server.nodeName = nodeName
	server.mu.Unlock()
}

// answerNodeInTurn makes the next node requests report names in order, then
// the server's own name again: several nodes behind one load balancer address.
func (server *stubNodeServer) answerNodeInTurn(names ...string) {
	server.mu.Lock()
	server.nodeTurns = names
	server.mu.Unlock()
}

// answerClusterNameInTurn makes the cluster-name requests report names in
// order, the last one from then on.
func (server *stubNodeServer) answerClusterNameInTurn(names ...string) {
	server.mu.Lock()
	server.clusterNames = names
	server.mu.Unlock()
}

// delayAnswers delays the first answer of the next connections, in order.
func (server *stubNodeServer) delayAnswers(delays ...time.Duration) {
	server.mu.Lock()
	server.answerDelays = delays
	server.mu.Unlock()
}

func (server *stubNodeServer) close() {
	server.listener.Close()
	server.mu.Lock()
	conns := server.conns
	server.conns = nil
	server.mu.Unlock()
	for _, conn := range conns {
		conn.Close()
	}
}

func (server *stubNodeServer) serve() {
	for {
		conn, err := server.listener.Accept()
		if err != nil {
			return
		}
		server.mu.Lock()
		server.conns = append(server.conns, conn)
		if server.accepts == 0 {
			server.firstAccept = time.Now()
		}
		server.accepts++
		var delay time.Duration
		if len(server.answerDelays) > 0 {
			delay = server.answerDelays[0]
			server.answerDelays = server.answerDelays[1:]
		}
		server.mu.Unlock()
		go func() {
			time.Sleep(delay)
			server.serveConnection(conn)
		}()
	}
}

// acceptStats returns how many connections the server accepted and when it
// accepted the first.
func (server *stubNodeServer) acceptStats() (int, time.Time) {
	server.mu.Lock()
	defer server.mu.Unlock()
	return server.accepts, server.firstAccept
}

// holdUntilClosed answers nothing more and records how long the client kept
// the connection open.
func (server *stubNodeServer) holdUntilClosed(conn net.Conn, accepted time.Time) {
	_, _ = io.Copy(io.Discard, conn)
	server.mu.Lock()
	server.hangs = append(server.hangs, time.Since(accepted))
	server.mu.Unlock()
}

// hangDurations returns how long the client held each connection the server
// never answered.
func (server *stubNodeServer) hangDurations() []time.Duration {
	server.mu.Lock()
	defer server.mu.Unlock()
	return slices.Clone(server.hangs)
}

func (server *stubNodeServer) serveConnection(conn net.Conn) {
	defer conn.Close()
	accepted := time.Now()

	server.mu.Lock()
	silent := server.silent
	silentAfterLogin := server.silentAfterLogin
	loginDelay := server.loginDelay
	nodeName := server.nodeName
	server.mu.Unlock()
	if silent {
		server.holdUntilClosed(conn, accepted)
		return
	}

	for {
		var header types.MessageHeader
		if err := binary.Read(conn, binary.BigEndian, &header); err != nil {
			return
		}

		body := make([]byte, header.Length())
		if _, err := io.ReadFull(conn, body); err != nil {
			return
		}

		if header.Type == uint8(_MSG_TYPE) {
			time.Sleep(loginDelay)
			if _, err := conn.Write(stubLoginReply()); err != nil {
				return
			}
			if silentAfterLogin {
				server.holdUntilClosed(conn, accepted)
				return
			}
			continue
		}

		var message *types.Message
		if header.Type == uint8(types.MSG_MESSAGE) {
			payload := make([]byte, 22)
			payload[0] = 22
			message = types.NewMessage(types.MSG_MESSAGE, payload)
		} else {
			message = types.NewMessage(types.MSG_INFO, server.info(body, nodeName))
		}
		response, err := message.Serialize()
		if err != nil {
			return
		}

		if _, err := conn.Write(response); err != nil {
			return
		}
	}
}

// stubLoginReply answers a login with SECURITY_NOT_ENABLED, which the client
// accepts as a successful login without a session token.
func stubLoginReply() []byte {
	reply := make([]byte, _HEADER_SIZE)
	reply[0] = byte(_MSG_VERSION)
	reply[1] = byte(_MSG_TYPE)
	reply[7] = byte(_HEADER_REMAINING)
	reply[_RESULT_CODE] = byte(types.SECURITY_NOT_ENABLED)
	return reply
}

func (server *stubNodeServer) info(request []byte, nodeName string) []byte {
	server.mu.Lock()
	peers := server.peers
	replicas := server.replicas
	server.mu.Unlock()

	var out bytes.Buffer
	for _, command := range strings.Split(strings.TrimSpace(string(request)), "\n") {
		if command == "" {
			continue
		}
		if command == "node" {
			server.mu.Lock()
			if len(server.nodeTurns) > 0 {
				nodeName = server.nodeTurns[0]
				server.nodeTurns = server.nodeTurns[1:]
			}
			server.mu.Unlock()
		}

		if value, ok := server.infoValue(command, peers, replicas, nodeName); ok {
			out.WriteString(command + "\t" + value + "\n")
		}
	}
	return out.Bytes()
}

func (server *stubNodeServer) infoValue(command, peers, replicas, nodeName string) (string, bool) {
	switch command {
	case "node":
		return nodeName, true
	case "partition-generation":
		return "1", true
	case "peers-generation":
		server.mu.Lock()
		generation := server.peersGeneration
		server.mu.Unlock()
		if generation == "" {
			return "1", true
		}
		return generation, true
	case "build":
		return "8.1.0.0", true
	case "cluster-name":
		server.mu.Lock()
		defer server.mu.Unlock()
		if len(server.clusterNames) == 0 {
			return "", false
		}
		name := server.clusterNames[0]
		if len(server.clusterNames) > 1 {
			server.clusterNames = server.clusterNames[1:]
		}
		return name, true
	case "replicas":
		return replicas, true
	case "peers-clear-std":
		return peers, true
	case "service-clear-std":
		server.mu.Lock()
		service := server.service
		server.mu.Unlock()
		return service, service != ""
	case "service-clear-alt", "peers-clear-alt":
		server.mu.Lock()
		alternatePeers := server.alternatePeers
		server.mu.Unlock()
		if alternatePeers == "" {
			return "", false
		}
		if command == "service-clear-alt" {
			return server.listener.Addr().String(), true
		}
		return alternatePeers, true
	default:
		return "", false
	}
}
