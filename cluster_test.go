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
	"crypto/tls"
	"fmt"
	"maps"
	"sync/atomic"
	"testing"
	"time"

	"io"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"

	sm "github.com/aerospike/aerospike-client-go/v8/internal/atomic/map"
	gg "github.com/onsi/ginkgo/v2"
	gm "github.com/onsi/gomega"
)

var _ = gg.Describe("Translation collision detection", gg.Label("discovery"), func() {

	newTestPeer := func(nodeName string, hosts ...*Host) *peer {
		return &peer{nodeName: nodeName, hosts: hosts}
	}

	gg.It("finds the other new peer on a shared translated address", func() {
		cluster := &Cluster{translatorName: "port-map"}
		first := newTestPeer("BB9010011AC4202", NewHost("gateway.example.com", 30001))
		second := newTestPeer("BB9020011AC4202", NewHost("gateway.example.com", 30001))
		tendPeers := newPeers(8, 8)
		tendPeers.appendPeers([]*peer{first, second})

		gm.Expect(cluster.sharedOwner(tendPeers, first, first.hosts[0])).To(gm.Equal("BB9020011AC4202"))
		gm.Expect(cluster.sharedOwner(tendPeers, second, second.hosts[0])).To(gm.Equal("BB9010011AC4202"))
	})

	gg.It("keeps distinct ports apart", func() {
		cluster := &Cluster{translatorName: "port-map"}
		first := newTestPeer("BB9010011AC4202", NewHost("gateway.example.com", 30001))
		second := newTestPeer("BB9020011AC4202", NewHost("gateway.example.com", 30002))
		tendPeers := newPeers(8, 8)
		tendPeers.appendPeers([]*peer{first, second})

		gm.Expect(cluster.sharedOwner(tendPeers, first, first.hosts[0])).To(gm.BeEmpty())
		gm.Expect(cluster.sharedOwner(tendPeers, second, second.hosts[0])).To(gm.BeEmpty())
	})

	gg.It("compares hostnames case-insensitively", func() {
		cluster := &Cluster{translatorName: "pass-through"}
		first := newTestPeer("BB9010011AC4202", NewHost("AS.Priv.Example.com", 31001))
		second := newTestPeer("BB9020011AC4202", NewHost("as.priv.example.com", 31001), NewHost("as.priv.example.com", 31002))
		tendPeers := newPeers(8, 8)
		tendPeers.appendPeers([]*peer{first, second})

		gm.Expect(cluster.sharedOwner(tendPeers, first, first.hosts[0])).To(gm.Equal("BB9020011AC4202"))
		gm.Expect(cluster.sharedOwner(tendPeers, second, second.hosts[1])).To(gm.BeEmpty())
	})

	gg.It("reports the live node as the owner of its address", func() {
		liveNode := &Node{name: "BB9010011AC4202", host: NewHost("gateway.example.com", 30001)}
		liveNode.active.Set(true)
		cluster := &Cluster{translatorName: "pass-through", nodesMap: *sm.New[string, *Node](4)}
		cluster.nodes.Set([]*Node{liveNode})
		cluster.nodesMap.Set(liveNode.name, liveNode)

		newcomer := newTestPeer("BB9090011AC4202", NewHost("gateway.example.com", 30001))
		tendPeers := newPeers(8, 8)
		tendPeers.appendPeers([]*peer{newcomer})

		gm.Expect(cluster.sharedOwner(tendPeers, newcomer, newcomer.hosts[0])).To(gm.Equal(liveNode.name))
	})

	gg.It("lists the first three shared addresses, counts the rest and lists the addresses not tried", func() {
		shared := []sharedAddress{
			{host: NewHost("h1", 3000), owner: "B"},
			{host: NewHost("h2", 3000), owner: "D"},
			{host: NewHost("h3", 3000), owner: "E"},
			{host: NewHost("h4", 3000), owner: "F"},
			{host: NewHost("h5", 3000), owner: "G"},
		}
		message := newTranslationCollision("port-map", "A", shared, nil).Error()
		gm.Expect(message).To(gm.ContainSubstring("TRANSLATION_COLLISION"))
		gm.Expect(message).To(gm.ContainSubstring("Address translator port-map left node A with no address of its own: h1:3000 is used by B, h2:3000 is used by D, h3:3000 is used by E and 2 more. Give each node its own reachable address or mapping"))
		gm.Expect(message).ToNot(gm.ContainSubstring("h4"))

		message = newTranslationCollision("static-map", "A", shared[:1], []*Host{NewHost("own.example.com", 3000), NewHost("10.0.0.9", 3000)}).Error()
		gm.Expect(message).To(gm.ContainSubstring("h1:3000 is used by B. Not tried: own.example.com:3000, 10.0.0.9:3000. Give each node"))
	})

	gg.It("adds a node advertised twice once and neither of two nodes validated on one address", func() {
		cluster := &Cluster{translatorName: "pass-through", nodesMap: *sm.New[string, *Node](4), clientPolicy: new(atomic.Pointer[ClientPolicy])}
		cluster.clientPolicy.Store(NewClientPolicy())

		tendPeers := newPeers(8, 8)
		tendPeers.appendPeers([]*peer{
			newTestPeer("A", NewHost("10.0.1.10", 3000)),
			newTestPeer("A", NewHost("10.0.1.10", 3000)),
			newTestPeer("B", NewHost("10.0.1.11", 3000)),
			newTestPeer("C", NewHost("10.0.1.11", 3000)),
		})
		candidates := tendPeers.peers()
		for _, candidate := range candidates {
			candidate.validated = &nodeValidator{name: candidate.nodeName, primaryHost: candidate.hosts[0]}
		}

		added := cluster.addValidatedPeers(tendPeers, candidates)

		gm.Expect(added).To(gm.HaveLen(1))
		gm.Expect(added[0].name).To(gm.Equal("A"))
		gm.Expect(tendPeers.nodes()).To(gm.HaveKey("A"))
		gm.Expect(tendPeers.nodes()).ToNot(gm.HaveKey("B"))
		gm.Expect(tendPeers.nodes()).ToNot(gm.HaveKey("C"))
	})

	gg.DescribeTable("adds neither of two nodes validated on one IP address written in two forms",
		func(oneForm, otherForm string) {
			cluster := &Cluster{translatorName: "static-map", nodesMap: *sm.New[string, *Node](4), clientPolicy: new(atomic.Pointer[ClientPolicy])}
			cluster.clientPolicy.Store(NewClientPolicy())

			tendPeers := newPeers(8, 8)
			tendPeers.appendPeers([]*peer{
				newTestPeer("B", NewHost(oneForm, 3000)),
				newTestPeer("C", NewHost(otherForm, 3000)),
				newTestPeer("D", NewHost("10.0.1.99", 3000)),
			})
			candidates := tendPeers.peers()
			for _, candidate := range candidates {
				candidate.validated = &nodeValidator{name: candidate.nodeName, primaryHost: candidate.hosts[0]}
			}

			added := cluster.addValidatedPeers(tendPeers, candidates)

			gm.Expect(added).To(gm.HaveLen(1), "only the peer on its own address should be added")
			gm.Expect(added[0].name).To(gm.Equal("D"))
			gm.Expect(tendPeers.nodes()).To(gm.HaveKey("D"))
			gm.Expect(tendPeers.nodes()).ToNot(gm.HaveKey("B"))
			gm.Expect(tendPeers.nodes()).ToNot(gm.HaveKey("C"))
		},
		gg.Entry("IPv4 and its IPv4-mapped IPv6 form", "10.0.1.11", "::ffff:10.0.1.11"),
		gg.Entry("short and long IPv6", "2001:db8::11", "2001:0db8:0:0:0:0:0:11"),
		gg.Entry("IPv6 with and without a zone", "fe80::11%eth0", "fe80::11"),
		gg.Entry("IPv6 on two zones", "fe80::11%eth0", "fe80::11%eth1"),
	)

	gg.It("adds neither of two peers that validated on one IP address when one reached it through a hostname", func() {
		cluster := &Cluster{translatorName: "static-map", nodesMap: *sm.New[string, *Node](4), clientPolicy: new(atomic.Pointer[ClientPolicy])}
		cluster.clientPolicy.Store(NewClientPolicy())

		const sharedIP = "10.0.1.11"
		tendPeers := newPeers(8, 8)
		tendPeers.appendPeers([]*peer{
			newTestPeer("B", NewHost("b.collide.test", 3000)),
			newTestPeer("C", NewHost(sharedIP, 3000)),
			newTestPeer("D", NewHost("d.collide.test", 3000)),
		})
		connected := map[string]string{"B": sharedIP, "C": sharedIP, "D": "10.0.1.99"}
		candidates := tendPeers.peers()
		for _, candidate := range candidates {
			candidate.validated = &nodeValidator{
				name:        candidate.nodeName,
				primaryHost: candidate.hosts[0],
				connectHost: NewHost(connected[candidate.nodeName], 3000),
			}
		}

		added := cluster.addValidatedPeers(tendPeers, candidates)

		gm.Expect(added).To(gm.HaveLen(1), "only the peer on its own IP address should be added")
		gm.Expect(added[0].name).To(gm.Equal("D"))
		gm.Expect(tendPeers.nodes()).To(gm.HaveKey("D"))
		gm.Expect(tendPeers.nodes()).ToNot(gm.HaveKey("B"))
		gm.Expect(tendPeers.nodes()).ToNot(gm.HaveKey("C"))
	})
})

// nodeNameViewTranslator sends every advertised address of a node to that
// node's fake server, and counts view change notifications.
type nodeNameViewTranslator struct {
	AddressTranslatorDefaults
	servers       map[string]*Host
	notifications atomic.Int64
}

func (translator *nodeNameViewTranslator) Translate(advertised Endpoint) (Host, bool) {
	server, known := translator.servers[advertised.NodeName]
	if !known {
		return Host{}, false
	}
	return *server, true
}

func (translator *nodeNameViewTranslator) OnClusterViewChanged(int64) {
	translator.notifications.Add(1)
}

// viewRecorder routes each node's addresses to its server and records every
// view change with the client's view at that moment.
type viewRecorder struct {
	AddressTranslatorDefaults
	cluster atomic.Pointer[Cluster]

	mu      sync.Mutex
	servers map[string]*Host
	changes []recordedView
	panics  bool
}

// recordedView is one view change: its counter and each node's address.
type recordedView struct {
	count int64
	view  map[string]string
}

func (recorder *viewRecorder) route(nodeName string, server *Host) {
	recorder.mu.Lock()
	recorder.servers[nodeName] = server
	recorder.mu.Unlock()
}

func (recorder *viewRecorder) Translate(advertised Endpoint) (Host, bool) {
	recorder.mu.Lock()
	server, known := recorder.servers[advertised.NodeName]
	recorder.mu.Unlock()
	if !known {
		return Host{}, false
	}
	return *server, true
}

func (recorder *viewRecorder) OnClusterViewChanged(viewChange int64) {
	view := clusterView(recorder.cluster.Load())
	recorder.mu.Lock()
	recorder.changes = append(recorder.changes, recordedView{count: viewChange, view: view})
	panics := recorder.panics
	recorder.mu.Unlock()
	if panics {
		panic("observer failure")
	}
}

func (recorder *viewRecorder) recorded() []recordedView {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	return slices.Clone(recorder.changes)
}

// clusterView maps each node of cluster to the address the client reaches it on.
func clusterView(cluster *Cluster) map[string]string {
	view := map[string]string{}
	if cluster == nil {
		return view
	}
	for _, node := range cluster.GetNodes() {
		host := node.GetHost()
		view[node.GetName()] = net.JoinHostPort(host.Name, strconv.Itoa(host.Port))
	}
	return view
}

// viewCluster runs stub nodes that advertise each other at the addresses in
// advertised.
type viewCluster struct {
	ip          net.IP
	recorder    *viewRecorder
	servers     map[string]*stubNodeServer
	advertised  map[string]string
	defaultPort int
	generation  int
	client      *Client
}

func newViewCluster(ip net.IP) *viewCluster {
	return &viewCluster{
		ip:          ip,
		recorder:    &viewRecorder{servers: map[string]*Host{}},
		servers:     map[string]*stubNodeServer{},
		advertised:  map[string]string{},
		defaultPort: 3000,
	}
}

// start runs node nodeName on a free port and advertises it at advertised.
func (vc *viewCluster) start(nodeName, advertised string) *stubNodeServer {
	return vc.startOn(0, nodeName, advertised)
}

func (vc *viewCluster) startOn(port int, nodeName, advertised string) *stubNodeServer {
	server, err := newStubNodeServer(vc.ip, port, nodeName)
	gm.Expect(err).ToNot(gm.HaveOccurred())
	gg.DeferCleanup(server.close)
	server.setOwnsPartitions(false)
	vc.servers[nodeName] = server
	vc.advertised[nodeName] = advertised
	vc.recorder.route(nodeName, NewHost(vc.ip.String(), server.port()))
	return server
}

// publish gives every node a new peers generation listing the others.
func (vc *viewCluster) publish() {
	vc.generation++
	names := slices.Sorted(maps.Keys(vc.advertised))
	for name, server := range vc.servers {
		var entries []string
		for _, other := range names {
			if other != name {
				entries = append(entries, "["+other+",,["+vc.advertised[other]+"]]")
			}
		}
		server.setPeers(fmt.Sprintf("%d,%d,[%s]", vc.generation, vc.defaultPort, strings.Join(entries, ",")))
		server.setPeersGeneration(vc.generation)
	}
}

// open connects a client to the named seeds. A nil policy tends only on
// demand.
func (vc *viewCluster) open(policy *ClientPolicy, seeds ...string) *Client {
	if policy == nil {
		policy = NewClientPolicy()
		policy.Timeout = time.Second
		policy.TendInterval = time.Hour
	}
	policy.AddressTranslator = vc.recorder
	var hosts []*Host
	for _, seed := range seeds {
		hosts = append(hosts, NewHost(vc.ip.String(), vc.servers[seed].port()))
	}
	client, err := NewClientWithPolicyAndHost(policy, hosts...)
	gm.Expect(err).ToNot(gm.HaveOccurred())
	gg.DeferCleanup(client.Close)
	vc.recorder.cluster.Store(client.cluster)
	vc.client = client
	return client
}

// view is the cluster view with each named node on its current server.
func (vc *viewCluster) view(nodeNames ...string) map[string]string {
	view := map[string]string{}
	for _, name := range nodeNames {
		view[name] = net.JoinHostPort(vc.ip.String(), strconv.Itoa(vc.servers[name].port()))
	}
	return view
}

var _ = gg.Describe("Cluster view change notification", gg.Label("discovery"), func() {

	const viewNameA, viewNameB = "BB9A000000000001", "BB9B000000000001"

	tendTwice := func(client *Client) {
		for range 2 {
			_ = client.cluster.tend()
		}
	}

	gg.It("tracks cluster view changes for a custom translator, not for a built-in one", func() {
		observerFor := func(translator AddressTranslator) ClusterViewChangeObserver {
			cluster := &Cluster{}
			cluster.setAddressTranslator(&ClientPolicy{AddressTranslator: translator})
			return cluster.viewChangeObserver
		}
		portMap, err := NewPortMapAddressTranslator(map[string]string{})
		gm.Expect(err).ToNot(gm.HaveOccurred())

		gm.Expect(observerFor(nil)).To(gm.BeNil())
		gm.Expect(observerFor(NewStaticMapAddressTranslator(nil))).To(gm.BeNil())
		gm.Expect(observerFor(NewPassThroughAddressTranslator())).To(gm.BeNil())
		gm.Expect(observerFor(portMap)).To(gm.BeNil())

		defaultsOnly := fixedAddressTranslator{}
		gm.Expect(observerFor(defaultsOnly)).To(gm.Equal(defaultsOnly))
	})

	// openTwoNodeViewClient starts nodes A and B on fake servers, with A's peers
	// entry for B listing advertisedB, and opens a client whose translator sends
	// every address of a node to that node's server. The client tends only when
	// the spec calls tend. advertise changes A's entry for B under a new peers
	// generation.
	openTwoNodeViewClient := func(advertisedB string) (client *Client, translator *nodeNameViewTranslator, advertise func(generation int, advertisedB string), serverB *fakeInfoServer) {
		serverA, err := newFakeInfoServer()
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gg.DeferCleanup(serverA.close)
		serverB, err = newFakeInfoServer()
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gg.DeferCleanup(serverB.close)

		advertise = func(generation int, advertisedB string) {
			serverA.setReply("peers-clear-std", fmt.Sprintf("%d,3000,[[%s,,[%s]]]", generation, viewNameB, advertisedB))
			serverB.setReply("peers-clear-std", fmt.Sprintf("%d,3000,[[%s,,[10.0.0.1:3000]]]", generation, viewNameA))
			for _, server := range []*fakeInfoServer{serverA, serverB} {
				server.setReply("peers-generation", fmt.Sprint(generation))
			}
		}
		for name, server := range map[string]*fakeInfoServer{viewNameA: serverA, viewNameB: serverB} {
			server.setReply("node", name)
			server.setReply("replicas", stubReplicas(false))
		}
		advertise(1, advertisedB)

		translator = &nodeNameViewTranslator{servers: map[string]*Host{viewNameA: serverA.host(), viewNameB: serverB.host()}}
		policy := discoveryPluginPolicy(nil, translator)
		policy.TendInterval = time.Hour
		policy.Timeout = time.Second
		client, err = NewClientWithPolicyAndHost(policy, serverA.host())
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gg.DeferCleanup(client.Close)
		tendTwice(client)
		gm.Expect(client.GetNodes()).To(gm.HaveLen(2))
		gm.Expect(translator.notifications.Load()).To(gm.BeZero())
		return client, translator, advertise, serverB
	}

	// expectNodeBUnchanged checks that node B is still reached on its own
	// server, so a notification can only come from its advertised addresses.
	expectNodeBUnchanged := func(client *Client, serverB *fakeInfoServer) {
		gm.Expect(client.GetNodes()).To(gm.HaveLen(2))
		gm.Expect(nodeNamed(client, viewNameB).GetHost()).To(gm.Equal(serverB.host()))
	}

	gg.It("does not fire when a peer's advertised address only adds or drops the default port", func() {
		client, translator, advertise, serverB := openTwoNodeViewClient("10.0.0.2:3000")

		advertise(2, "10.0.0.2")
		tendTwice(client)
		gm.Expect(translator.notifications.Load()).To(gm.BeZero(), "the same address without the default port is not a change")

		advertise(3, "10.0.0.2:3000")
		tendTwice(client)
		gm.Expect(translator.notifications.Load()).To(gm.BeZero(), "the same address with the default port is not a change")

		advertise(4, "10.0.0.22")
		tendTwice(client)
		gm.Expect(translator.notifications.Load()).To(gm.Equal(int64(1)), "a different address is a change")
		expectNodeBUnchanged(client, serverB)
	})

	gg.It("fires when a peer's advertised address list becomes empty and when it is filled again", func() {
		client, translator, advertise, serverB := openTwoNodeViewClient("10.0.0.2:3000")

		advertise(2, "")
		tendTwice(client)
		gm.Expect(translator.notifications.Load()).To(gm.Equal(int64(1)), "an emptied list is a change")
		expectNodeBUnchanged(client, serverB)

		advertise(3, "")
		tendTwice(client)
		gm.Expect(translator.notifications.Load()).To(gm.Equal(int64(1)), "a list that stays empty is not a change")

		advertise(4, "10.0.0.2:3000")
		tendTwice(client)
		gm.Expect(translator.notifications.Load()).To(gm.Equal(int64(2)), "a list filled again is a change")
		expectNodeBUnchanged(client, serverB)
	})

	gg.It("fires when a node's advertised address changes but the client still reaches it the same way", func() {
		const nameA, nameB = "BB9A000000000001", "BB9B000000000001"
		serverA, err := newFakeInfoServer()
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gg.DeferCleanup(serverA.close)
		serverB, err := newFakeInfoServer()
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gg.DeferCleanup(serverB.close)

		advertise := func(generation int, advertisedB string) {
			serverA.setReply("peers-clear-std", fmt.Sprintf("%d,3000,[[%s,,[%s]]]", generation, nameB, advertisedB))
			serverB.setReply("peers-clear-std", fmt.Sprintf("%d,3000,[[%s,,[10.0.0.1:3000]]]", generation, nameA))
			for _, server := range []*fakeInfoServer{serverA, serverB} {
				server.setReply("peers-generation", fmt.Sprint(generation))
			}
		}
		for name, server := range map[string]*fakeInfoServer{nameA: serverA, nameB: serverB} {
			server.setReply("node", name)
			server.setReply("replicas", stubReplicas(false))
		}
		advertise(1, "10.0.0.2:3000")

		translator := &nodeNameViewTranslator{servers: map[string]*Host{nameA: serverA.host(), nameB: serverB.host()}}
		policy := discoveryPluginPolicy(nil, translator)
		policy.TendInterval = 50 * time.Millisecond
		policy.Timeout = time.Second
		client, err := NewClientWithPolicyAndHost(policy, serverA.host())
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gg.DeferCleanup(client.Close)

		gm.Eventually(func() int { return len(client.GetNodes()) }, "2s", "10ms").Should(gm.Equal(2))
		gm.Consistently(translator.notifications.Load, "300ms", "20ms").Should(gm.BeZero())

		advertise(2, "10.0.0.2:3000")
		gm.Consistently(translator.notifications.Load, "300ms", "20ms").Should(gm.BeZero(), "fired on a peers generation that left every advertised address unchanged")

		advertise(3, "10.0.0.22:3000")
		gm.Eventually(translator.notifications.Load, "2s", "10ms").Should(gm.Equal(int64(1)))
		gm.Consistently(translator.notifications.Load, "300ms", "20ms").Should(gm.Equal(int64(1)))
		gm.Expect(nodeNamed(client, nameB).host).To(gm.Equal(serverB.host()))
	})

	gg.It("fires once when a client that started with no reachable seed first finds a node", func() {
		const nameA = "BB9A000000000001"
		serverA, err := newFakeInfoServer()
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gg.DeferCleanup(serverA.close)
		serverA.setReply("node", nameA)
		serverA.setReply("replicas", stubReplicas(false))
		serverA.setReply("peers-clear-std", "1,3000,[]")

		translator := &nodeNameViewTranslator{servers: map[string]*Host{nameA: serverA.host()}}
		policy := discoveryPluginPolicy(nil, translator)
		policy.TendInterval = 50 * time.Millisecond
		client, _ := NewClientWithPolicyAndHost(policy, NewHost("127.0.0.1", 1))
		gm.Expect(client).ToNot(gm.BeNil())
		gg.DeferCleanup(client.Close)
		gm.Expect(client.GetNodes()).To(gm.BeEmpty())
		gm.Consistently(translator.notifications.Load, "300ms", "20ms").Should(gm.BeZero(), "fired while the cluster stayed empty")

		client.Cluster().AddSeeds([]*Host{serverA.host()})

		gm.Eventually(func() int { return len(client.GetNodes()) }, "2s", "10ms").Should(gm.Equal(1))
		gm.Eventually(translator.notifications.Load, "2s", "10ms").Should(gm.Equal(int64(1)), "no notification for the first node found after an empty start")
		gm.Consistently(translator.notifications.Load, "300ms", "20ms").Should(gm.Equal(int64(1)))
	})

	gg.DescribeTable("compares advertised host lists by address and port, the default port filling a missing one",
		func(left string, leftDefaultPort int, right string, rightDefaultPort int, same bool) {
			gm.Expect(sameAdvertisedHosts([]byte(left), leftDefaultPort, []byte(right), rightDefaultPort)).To(gm.Equal(same))
			gm.Expect(testing.AllocsPerRun(10, func() {
				sameAdvertisedHosts([]byte(left), leftDefaultPort, []byte(right), rightDefaultPort)
			})).To(gm.BeZero())
		},
		gg.Entry("the same list", "[10.0.0.2:3000,10.0.1.2:3000]", 3000, "[10.0.0.2:3000,10.0.1.2:3000]", 3000, true),
		gg.Entry("a port written or left to the default", "[10.0.0.2:3000]", 3000, "[10.0.0.2]", 3000, true),
		gg.Entry("an IPv6 port written or left to the default", "[[::1]:3000]", 3000, "[[::1]]", 3000, true),
		gg.Entry("a written port when the default changes", "[10.0.0.2:3000]", 3000, "[10.0.0.2:3000]", 4000, true),
		gg.Entry("a missing port when the default changes", "[10.0.0.2]", 3000, "[10.0.0.2]", 4000, false),
		gg.Entry("another address", "[10.0.0.2:3000]", 3000, "[10.0.0.9:3000]", 3000, false),
		gg.Entry("another IPv6 port", "[[::1]:3000]", 3000, "[[::1]:3001]", 3000, false),
		gg.Entry("the same hosts in another order", "[a:3000,b:3000]", 3000, "[b:3000,a:3000]", 3000, false),
		gg.Entry("one more host", "[a:3000]", 3000, "[a:3000,b:3000]", 3000, false),
		gg.Entry("two empty lists", "[]", 3000, "[]", 3000, true),
		gg.Entry("an emptied list", "[a:3000]", 3000, "[]", 3000, false),
	)

	gg.Context("on a cluster of stub nodes", func() {
		const viewNameC, viewNameD = "BB9C000000000001", "BB9D000000000001"
		loopback := net.ParseIP("127.0.0.1")

		// expectRecorded tends twice and checks everything recorded so far.
		expectRecorded := func(vc *viewCluster, recorded ...recordedView) {
			tendTwice(vc.client)
			if len(recorded) == 0 {
				gm.Expect(vc.recorder.recorded()).To(gm.BeEmpty())
				return
			}
			gm.Expect(vc.recorder.recorded()).To(gm.Equal(recorded))
		}

		gg.It("reports each change to the cluster view once, with the new view", func() {
			vc := newViewCluster(loopback)
			vc.start(viewNameA, "10.0.0.1:3000")
			vc.start(viewNameB, "10.0.0.2:3000")
			vc.publish()
			vc.open(nil, viewNameA)
			gm.Expect(clusterView(vc.client.cluster)).To(gm.Equal(vc.view(viewNameA, viewNameB)))
			expectRecorded(vc)

			vc.publish()
			expectRecorded(vc)

			vc.start(viewNameC, "10.0.0.3")
			vc.publish()
			joined := recordedView{1, vc.view(viewNameA, viewNameB, viewNameC)}
			expectRecorded(vc, joined)

			vc.advertised[viewNameB] = "10.0.0.22:3000"
			vc.publish()
			advertised := recordedView{2, vc.view(viewNameA, viewNameB, viewNameC)}
			expectRecorded(vc, joined, advertised)

			vc.start(viewNameD, "10.0.0.4:3000")
			vc.advertised[viewNameC] = "10.0.0.33"
			vc.publish()
			both := recordedView{3, vc.view(viewNameA, viewNameB, viewNameC, viewNameD)}
			expectRecorded(vc, joined, advertised, both)

			vc.servers[viewNameD].close()
			delete(vc.advertised, viewNameD)
			vc.publish()
			left := recordedView{4, vc.view(viewNameA, viewNameB, viewNameC)}
			expectRecorded(vc, joined, advertised, both, left)

			vc.defaultPort = 4000
			vc.publish()
			expectRecorded(vc, joined, advertised, both, left, recordedView{5, vc.view(viewNameA, viewNameB, viewNameC)})
		})

		gg.It("reports the cluster going empty, and the node found again", func() {
			vc := newViewCluster(loopback)
			port := vc.start(viewNameA, "10.0.0.1:3000").port()
			vc.publish()
			vc.open(nil, viewNameA)
			expectRecorded(vc)

			vc.servers[viewNameA].close()
			for range 10 {
				if len(vc.client.GetNodes()) == 0 {
					break
				}
				_ = vc.client.cluster.tend()
			}
			gm.Expect(vc.client.GetNodes()).To(gm.BeEmpty())
			emptied := recordedView{1, map[string]string{}}
			expectRecorded(vc, emptied)

			vc.startOn(port, viewNameA, "10.0.0.1:3000")
			vc.publish()
			expectRecorded(vc, emptied, recordedView{2, vc.view(viewNameA)})
		})

		gg.It("reports a node replaced on a new address through the peers list", func() {
			ip := nonLoopbackIPv4()
			if ip == nil {
				gg.Skip("needs a non-loopback IPv4 address: the client never replaces a node on a loopback address")
			}
			vc := newViewCluster(ip)
			vc.start(viewNameA, "10.0.0.1:3000")
			oldServer := vc.start(viewNameB, "10.0.0.2:3000")
			vc.publish()
			vc.open(nil, viewNameA)
			expectRecorded(vc)
			oldNode := nodeNamed(vc.client, viewNameB)

			oldServer.close()
			vc.start(viewNameB, "10.0.0.2:4000")
			vc.publish()
			expectRecorded(vc, recordedView{1, vc.view(viewNameA, viewNameB)})
			gm.Expect(nodeNamed(vc.client, viewNameB)).ToNot(gm.BeIdenticalTo(oldNode))
		})

		gg.It("keeps tending and reporting after the observer panics", func() {
			logs := captureWarnLogs()
			vc := newViewCluster(loopback)
			vc.recorder.panics = true
			vc.start(viewNameA, "10.0.0.1:3000")
			vc.start(viewNameB, "10.0.0.2:3000")
			vc.publish()
			vc.open(nil, viewNameA)
			expectRecorded(vc)

			vc.start(viewNameC, "10.0.0.3:3000")
			vc.publish()
			joined := recordedView{1, vc.view(viewNameA, viewNameB, viewNameC)}
			expectRecorded(vc, joined)

			vc.servers[viewNameC].close()
			delete(vc.advertised, viewNameC)
			vc.publish()
			expectRecorded(vc, joined, recordedView{2, vc.view(viewNameA, viewNameB)})

			failures := logs.linesNaming("OnClusterViewChanged failed")
			gm.Expect(failures).To(gm.HaveLen(2))
			for _, failure := range failures {
				gm.Expect(failure).To(gm.ContainSubstring("viewRecorder"))
				gm.Expect(failure).To(gm.ContainSubstring("observer failure"))
			}
		})

		gg.It("does not tend periodically while a startup tend is still running", func() {
			seed, err := newStubNodeServer(loopback, 0, viewNameA)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gg.DeferCleanup(seed.close)
			seed.answerClusterNameInTurn("other", "view")
			seed.delayAnswers(0, 300*time.Millisecond)
			acceptedConnections := func() int {
				accepted, _ := seed.acceptStats()
				return accepted
			}

			policy := NewClientPolicy()
			policy.ClusterName = "view"
			policy.FailIfNotConnected = false
			policy.Timeout = time.Second
			policy.TendInterval = 10 * time.Millisecond
			client, err := NewClientWithPolicyAndHost(policy, NewHost(loopback.String(), seed.port()))
			gm.Expect(err).To(gm.MatchError(gm.ContainSubstring("expected cluster name")))
			gm.Expect(client).ToNot(gm.BeNil())
			gg.DeferCleanup(client.Close)

			gm.Eventually(acceptedConnections, "100ms", "1ms").Should(gm.Equal(2))
			gm.Consistently(acceptedConnections, "150ms", "5ms").Should(gm.Equal(2), "a periodic tend dialed the seed while the startup tend still waited on it")
			gm.Eventually(func() int { return len(client.GetNodes()) }, "2s", "10ms").Should(gm.Equal(1))
		})

		gg.It("leaves no node in the partition table when closed during a startup tend", func() {
			seed, err := newStubNodeServer(loopback, 0, viewNameA)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gg.DeferCleanup(seed.close)
			seed.answerClusterNameInTurn("other", "view")
			seed.delayAnswers(0, 300*time.Millisecond)

			policy := NewClientPolicy()
			policy.ClusterName = "view"
			policy.FailIfNotConnected = false
			policy.Timeout = time.Second
			client, err := NewClientWithPolicyAndHost(policy, NewHost(loopback.String(), seed.port()))
			gm.Expect(err).To(gm.MatchError(gm.ContainSubstring("expected cluster name")))
			gm.Eventually(func() int {
				accepted, _ := seed.acceptStats()
				return accepted
			}, "100ms", "1ms").Should(gm.Equal(2))

			client.Close()
			// The release clears the table before it closes the translator.
			gm.Eventually(client.cluster.translatorClosed.Get, "2s", "10ms").Should(gm.BeTrue())
			gm.Expect(client.cluster.getPartitions()).To(gm.BeEmpty())
		})

		gg.It("reports a node the startup tend adds after the client is returned", func() {
			vc := newViewCluster(loopback)
			seed := vc.start(viewNameA, "10.0.0.1:3000")
			seed.answerClusterNameInTurn("other", "view")
			seed.delayAnswers(0, 20*time.Millisecond)
			vc.publish()

			policy := NewClientPolicy()
			policy.ClusterName = "view"
			policy.FailIfNotConnected = false
			policy.Timeout = time.Second
			policy.TendInterval = time.Hour
			policy.AddressTranslator = vc.recorder
			client, err := NewClientWithPolicyAndHost(policy, NewHost(loopback.String(), seed.port()))
			gm.Expect(err).To(gm.MatchError(gm.ContainSubstring("expected cluster name")))
			gm.Expect(client.GetNodes()).To(gm.BeEmpty())
			gg.DeferCleanup(client.Close)
			vc.recorder.cluster.Store(client.cluster)
			vc.client = client

			gm.Eventually(client.cluster.initTendsDone, "2s").Should(gm.BeClosed())
			expectRecorded(vc, recordedView{1, vc.view(viewNameA)})
		})

		gg.It("reports a seed that joins a seed-only cluster late", func() {
			vc := newViewCluster(loopback)
			vc.start(viewNameA, "10.0.0.1:3000")
			portB := freePortOn(loopback)
			vc.publish()
			policy := NewClientPolicy()
			policy.Timeout = time.Second
			policy.TendInterval = time.Hour
			policy.SeedOnlyCluster = true
			policy.AddressTranslator = vc.recorder
			client, err := NewClientWithPolicyAndHost(policy, NewHost(loopback.String(), vc.servers[viewNameA].port()), NewHost(loopback.String(), portB))
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gg.DeferCleanup(client.Close)
			vc.recorder.cluster.Store(client.cluster)
			vc.client = client
			expectRecorded(vc)

			vc.startOn(portB, viewNameB, "10.0.0.2:3000")
			vc.publish()
			gm.Eventually(func() int {
				_ = client.cluster.tend()
				return len(client.GetNodes())
			}, "2s", "10ms").Should(gm.Equal(2))
			expectRecorded(vc, recordedView{1, vc.view(viewNameA, viewNameB)})
		})
	})
})

var _ = gg.Describe("Seed TLS name defaults", gg.Label("discovery"), func() {

	gg.It("fills a missing TLS name from the cluster name when TLS verification is on", func() {
		policy := NewClientPolicy()
		policy.TlsConfig = &tls.Config{}
		policy.ClusterName = "prod.cluster"

		named := defaultSeedTLSNames(policy, []*Host{NewHost("found.internal", 3000)})

		gm.Expect(named).To(gm.HaveLen(1))
		gm.Expect(named[0].Name).To(gm.Equal("found.internal"))
		gm.Expect(named[0].TLSName).To(gm.Equal("prod.cluster"))
	})

	gg.It("leaves TLS names unchanged when TLS verification is off", func() {
		policy := NewClientPolicy()
		seed := NewHost("found.internal", 3000)

		named := defaultSeedTLSNames(policy, []*Host{seed})

		gm.Expect(named[0]).To(gm.BeIdenticalTo(seed))
		gm.Expect(named[0].TLSName).To(gm.BeEmpty())
	})
})

var _ = gg.Describe("Peer address collisions", gg.Label("discovery"), func() {
	const (
		seedName       = "BB9E000000000001"
		liveName       = "BB9E000000000002"
		newcomerName   = "BB9E000000000003"
		otherName      = "BB9E000000000004"
		firstPeerName  = "BB9E000000000005"
		secondPeerName = "BB9E000000000006"
	)

	var (
		loopback   = net.ParseIP("127.0.0.1")
		origLookup = lookupHost
		lookupMu   sync.Mutex
		hosts      map[string][]string
	)

	gg.BeforeEach(func() {
		hosts = map[string][]string{}
		lookupHost = func(name string) ([]string, error) {
			lookupMu.Lock()
			addrs, exists := hosts[name]
			lookupMu.Unlock()
			if exists {
				return append([]string(nil), addrs...), nil
			}
			return origLookup(name)
		}
		gg.DeferCleanup(func() { lookupHost = origLookup })
	})

	registerHostname := func(prefix string, address net.IP) string {
		name := prefix + "-" + strconv.FormatInt(time.Now().UnixNano(), 10) + ".collide.test"
		lookupMu.Lock()
		hosts[name] = []string{address.String()}
		lookupMu.Unlock()
		return name
	}

	startServer := func(port int, name string) *stubNodeServer {
		server, err := newStubNodeServer(loopback, port, name)
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gg.DeferCleanup(server.close)
		return server
	}

	peerList := func(entries ...string) string {
		return "1,3000,[" + strings.Join(entries, ",") + "]"
	}

	peerEntry := func(name, host string, port int) string {
		return "[" + name + ",,[" + host + ":" + strconv.Itoa(port) + "]]"
	}

	connect := func(seed *stubNodeServer) *Client {
		policy := NewClientPolicy()
		policy.Timeout = time.Second
		policy.TendInterval = time.Hour
		client, err := NewClientWithPolicyAndHost(policy, NewHost(loopback.String(), seed.port()))
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gg.DeferCleanup(client.Close)
		return client
	}

	collisionsFor := func(capture *warnLogCapture, name string) []string {
		var found []string
		for _, message := range capture.snapshot() {
			if strings.Contains(message, "TRANSLATION_COLLISION") && strings.Contains(message, name) {
				found = append(found, message)
			}
		}
		return found
	}

	expectAliasLogged := func(capture *warnLogCapture, aliasName, nodeName string) {
		gm.Expect(collisionsFor(capture, aliasName)).To(gm.ContainElement(gm.ContainSubstring(nodeName)),
			"the peer that reached another node should be logged as a collision naming both")
		gm.Expect(capture.snapshot()).ToNot(gm.ContainElement(gm.ContainSubstring("both validated as node")),
			"the peer advertised as the node must not be logged as a name clash")
	}

	clusterWithLiveNode := func(active bool, failures int) *Cluster {
		liveNode := &Node{name: liveName, host: NewHost("gateway.example.com", 30001)}
		liveNode.active.Set(active)
		liveNode.failures.Set(failures)
		cluster := &Cluster{translatorName: "pass-through", nodesMap: *sm.New[string, *Node](4)}
		cluster.nodes.Set([]*Node{liveNode})
		cluster.nodesMap.Set(liveNode.name, liveNode)
		return cluster
	}

	newcomerOnLiveAddress := func() *peers {
		tendPeers := newPeers(8, 8)
		tendPeers.appendPeers([]*peer{
			{nodeName: newcomerName, hosts: []*Host{NewHost("gateway.example.com", 30001)}},
		})
		return tendPeers
	}

	gg.It("keeps a healthy live node's address against a newcomer", func() {
		cluster := clusterWithLiveNode(true, 0)
		tendPeers := newcomerOnLiveAddress()
		newcomer := tendPeers.peers()[0]

		gm.Expect(cluster.sharedOwner(tendPeers, newcomer, newcomer.hosts[0])).To(gm.Equal(liveName), "a newcomer on a healthy live node's address must skip it")
	})

	gg.It("does not let a failing live node own its address against a newcomer", func() {
		cluster := clusterWithLiveNode(true, 1)
		tendPeers := newcomerOnLiveAddress()
		newcomer := tendPeers.peers()[0]

		gm.Expect(cluster.sharedOwner(tendPeers, newcomer, newcomer.hosts[0])).To(gm.BeEmpty(), "a live node with tend failures must not own its address")
	})

	gg.It("adds every node when each also advertises one shared address", func() {
		seed := startServer(0, seedName)
		first := startServer(0, firstPeerName)
		second := startServer(0, secondPeerName)
		const bridge = "172.31.255.1:3000"
		entry := func(name string, server *stubNodeServer) string {
			return "[" + name + ",,[" + bridge + "," + loopback.String() + ":" + strconv.Itoa(server.port()) + "]]"
		}
		seed.setPeers(peerList(entry(firstPeerName, first), entry(secondPeerName, second)))
		first.setPeers(peerList(entry(seedName, seed), entry(secondPeerName, second)))
		second.setPeers(peerList(entry(seedName, seed), entry(firstPeerName, first)))

		capture := captureWarnLogs()
		client := connect(seed)
		for range 2 {
			_ = client.cluster.tend()
		}

		gm.Expect(client.GetNodes()).To(gm.HaveLen(3), "each peer should join through its own address")
		gm.Expect(nodeNamed(client, firstPeerName).host.Port).To(gm.Equal(first.port()))
		gm.Expect(nodeNamed(client, secondPeerName).host.Port).To(gm.Equal(second.port()))
		gm.Expect(capture.snapshot()).ToNot(gm.ContainElement(gm.ContainSubstring("TRANSLATION_COLLISION")))
		gm.Expect(capture.snapshot()).ToNot(gm.ContainElement(gm.ContainSubstring("Skip address")),
			"an untranslated shared address is skipped at info level")
	})

	gg.It("keeps a healthy node on its address and does not add a newcomer advertised there", func() {
		seed := startServer(0, seedName)
		live := startServer(0, liveName)
		seed.setPeers(peerList(peerEntry(liveName, loopback.String(), live.port())))
		live.setPeers(peerList(peerEntry(seedName, loopback.String(), seed.port())))

		capture := captureWarnLogs()
		client := connect(seed)
		gm.Expect(nodeNamed(client, liveName)).ToNot(gm.BeNil(), "the live node should join before the newcomer is advertised")

		seed.setPeers(peerList(
			peerEntry(liveName, loopback.String(), live.port()),
			peerEntry(newcomerName, loopback.String(), live.port()),
		))
		for range 2 {
			_ = client.cluster.tend()
		}

		gm.Expect(nodeNamed(client, newcomerName)).To(gm.BeNil(), "the newcomer must not join on the healthy node's address in any tend")
		liveNode := nodeNamed(client, liveName)
		gm.Expect(liveNode).ToNot(gm.BeNil(), "the healthy node must stay in the cluster")
		gm.Expect(liveNode.IsActive()).To(gm.BeTrue(), "the healthy node must stay active")
		gm.Expect(collisionsFor(capture, newcomerName)).ToNot(gm.BeEmpty(), "the rejected newcomer should be logged as a collision")
	})

	gg.It("stops at a newcomer address the translator writes as a healthy node's IPv6 socket in long form", func() {
		live, err := newStubNodeServer(net.ParseIP("::1"), 0, liveName)
		if err != nil {
			gg.Skip("IPv6 loopback is not available: " + err.Error())
		}
		gg.DeferCleanup(live.close)
		seed := startServer(0, seedName)
		newcomer := startServer(0, newcomerName)
		seed.setPeers(peerList(peerEntry(liveName, "[::1]", live.port())))
		live.setPeers(peerList(peerEntry(seedName, loopback.String(), seed.port())))
		newcomer.setPeers(peerList(peerEntry(seedName, loopback.String(), seed.port())))

		const advertised = "10.99.0.1"
		policy := NewClientPolicy()
		policy.Timeout = time.Second
		policy.TendInterval = time.Hour
		policy.IpMap = map[string]string{advertised: "0:0:0:0:0:0:0:1"}
		client, err := NewClientWithPolicyAndHost(policy, NewHost(loopback.String(), seed.port()))
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gg.DeferCleanup(client.Close)
		liveNode := nodeNamed(client, liveName)
		gm.Expect(liveNode).ToNot(gm.BeNil(), "the live node should join before the newcomer is advertised")
		gm.Expect(liveNode.host.Name).To(gm.Equal("::1"))

		ownAddress := net.JoinHostPort(loopback.String(), strconv.Itoa(newcomer.port()))
		seed.setPeers(peerList(
			peerEntry(liveName, "[::1]", live.port()),
			"["+newcomerName+",,["+net.JoinHostPort(advertised, strconv.Itoa(live.port()))+","+ownAddress+"]]",
		))
		for range 2 {
			_ = client.cluster.tend()
		}

		gm.Expect(nodeNamed(client, newcomerName)).To(gm.BeNil(), "the newcomer must stop at the long form and not try its own address")
		gm.Expect(client.GetNodes()).To(gm.HaveLen(2), "only the seed and the live node should be nodes")
		gm.Expect(nodeNamed(client, liveName)).To(gm.BeIdenticalTo(liveNode), "the healthy node must not be replaced")
		gm.Expect(liveNode.IsActive()).To(gm.BeTrue(), "the healthy node must stay active")
		accepted, _ := newcomer.acceptStats()
		gm.Expect(accepted).To(gm.BeZero(), "the newcomer's own address must not be tried after the long form collides")
	})

	gg.It("adds a newcomer on the address of a node that failed in the same tend", func() {
		seed := startServer(0, seedName)
		live := startServer(0, liveName)
		port := live.port()
		seed.setPeers(peerList(peerEntry(liveName, loopback.String(), port)))
		live.setPeers(peerList(peerEntry(seedName, loopback.String(), seed.port())))

		capture := captureWarnLogs()
		client := connect(seed)
		failed := nodeNamed(client, liveName)
		gm.Expect(failed).ToNot(gm.BeNil(), "the live node should join before it fails")

		live.close()
		newcomer := startServer(port, newcomerName)
		newcomer.setPeers(peerList(peerEntry(seedName, loopback.String(), seed.port())))
		seed.setPeers(peerList(peerEntry(newcomerName, loopback.String(), port)))

		_ = client.cluster.tend()

		gm.Expect(failed.failures.Get()).To(gm.BeNumerically(">", 0), "the old node should have failed this tend")
		var refreshFailures []string
		for _, message := range capture.snapshot() {
			if strings.Contains(message, "refresh failed") && strings.Contains(message, liveName) {
				refreshFailures = append(refreshFailures, message)
			}
		}
		gm.Expect(refreshFailures).ToNot(gm.BeEmpty(), "the old node's failed refresh should be logged")
		gm.Expect(strings.Join(refreshFailures, "\n")).ToNot(gm.ContainSubstring("Node name has changed"),
			"the old node must fail on the network and stay active, not go inactive on a name change")
		gm.Expect(nodeNamed(client, newcomerName)).ToNot(gm.BeNil(), "the newcomer should join in the tend in which the old node failed")
	})

	gg.It("adds neither of two peers that validate as the same node", func() {
		seed := startServer(0, seedName)
		other := startServer(0, otherName)
		other.setPeers(peerList(peerEntry(seedName, loopback.String(), seed.port())))
		first := registerHostname("first", loopback)
		second := registerHostname("second", loopback)
		seed.setPeers(peerList(
			peerEntry(firstPeerName, first, other.port()),
			peerEntry(secondPeerName, second, other.port()),
		))

		capture := captureWarnLogs()
		client := connect(seed)
		for range 2 {
			_ = client.cluster.tend()
		}

		gm.Expect(nodeNamed(client, otherName)).To(gm.BeNil(), "neither peer may add the node both validated as")
		gm.Expect(client.GetNodes()).To(gm.HaveLen(1), "only the seed should be a node")
		gm.Expect(collisionsFor(capture, firstPeerName)).ToNot(gm.BeEmpty(), "the first peer should be logged as a collision")
		gm.Expect(collisionsFor(capture, secondPeerName)).ToNot(gm.BeEmpty(), "the second peer should be logged as a collision")
	})

	gg.It("adds neither of two peers on different addresses that validate as the same node", func() {
		seed := startServer(0, seedName)
		firstServer := startServer(0, otherName)
		secondServer := startServer(0, otherName)
		firstServer.setPeers(peerList(peerEntry(seedName, loopback.String(), seed.port())))
		secondServer.setPeers(peerList(peerEntry(seedName, loopback.String(), seed.port())))
		seed.setPeers(peerList(
			peerEntry(firstPeerName, loopback.String(), firstServer.port()),
			peerEntry(secondPeerName, loopback.String(), secondServer.port()),
		))

		capture := captureWarnLogs()
		client := connect(seed)
		for range 2 {
			_ = client.cluster.tend()
		}

		gm.Expect(nodeNamed(client, otherName)).To(gm.BeNil(), "neither peer may add the node both validated as")
		gm.Expect(client.GetNodes()).To(gm.HaveLen(1), "only the seed should be a node")
		var sameName []string
		for _, message := range capture.snapshot() {
			if strings.Contains(message, "both validated as node "+otherName) {
				sameName = append(sameName, message)
			}
		}
		gm.Expect(strings.Join(sameName, "\n")).To(gm.ContainSubstring(firstPeerName), "the first peer should be logged as a name clash")
		gm.Expect(strings.Join(sameName, "\n")).To(gm.ContainSubstring(secondPeerName), "the second peer should be logged as a name clash")
	})

	gg.It("adds the peer advertised as the node when another peer validates as it on the same address", func() {
		seed := startServer(0, seedName)
		other := startServer(0, otherName)
		other.setPeers(peerList(peerEntry(seedName, loopback.String(), seed.port())))
		own := registerHostname("own", loopback)
		alias := registerHostname("alias", loopback)
		seed.setPeers(peerList(
			peerEntry(otherName, own, other.port()),
			peerEntry(secondPeerName, alias, other.port()),
		))

		capture := captureWarnLogs()
		client := connect(seed)
		for range 2 {
			_ = client.cluster.tend()
		}

		gm.Expect(nodeNamed(client, otherName)).ToNot(gm.BeNil(), "the peer advertised as the node should add it")
		gm.Expect(nodeNamed(client, secondPeerName)).To(gm.BeNil(), "the peer that only reached that node must not add a node")
		gm.Expect(client.GetNodes()).To(gm.HaveLen(2), "only the seed and the node should be nodes")
		expectAliasLogged(capture, secondPeerName, otherName)
	})

	gg.It("adds the peer advertised as the node when another peer validates as it on a different address", func() {
		seed := startServer(0, seedName)
		ownServer := startServer(0, otherName)
		aliasServer := startServer(0, otherName)
		ownServer.setPeers(peerList(peerEntry(seedName, loopback.String(), seed.port())))
		aliasServer.setPeers(peerList(peerEntry(seedName, loopback.String(), seed.port())))
		seed.setPeers(peerList(
			peerEntry(otherName, loopback.String(), ownServer.port()),
			peerEntry(secondPeerName, loopback.String(), aliasServer.port()),
		))

		capture := captureWarnLogs()
		client := connect(seed)
		for range 2 {
			_ = client.cluster.tend()
		}

		node := nodeNamed(client, otherName)
		gm.Expect(node).ToNot(gm.BeNil(), "the peer advertised as the node should add it")
		gm.Expect(node.host.Port).To(gm.Equal(ownServer.port()), "the node should be on the address advertised under its own name")
		gm.Expect(nodeNamed(client, secondPeerName)).To(gm.BeNil(), "the peer that only reached that node must not add a node")
		gm.Expect(client.GetNodes()).To(gm.HaveLen(2), "only the seed and the node should be nodes")
		expectAliasLogged(capture, secondPeerName, otherName)
	})

	gg.It("adds neither the peer advertised as a node nor a peer that validated as another node on its address", func() {
		shared := NewHost("lb.example.com", 3000)
		owner := &peer{nodeName: otherName, validated: &nodeValidator{name: otherName, primaryHost: shared}}
		alias := &peer{nodeName: secondPeerName, validated: &nodeValidator{name: otherName, primaryHost: shared}}
		stranger := &peer{nodeName: firstPeerName, validated: &nodeValidator{name: firstPeerName, primaryHost: shared}}
		cluster := &Cluster{translatorName: "pass-through", nodesMap: *sm.New[string, *Node](4)}

		capture := captureWarnLogs()
		added := cluster.addValidatedPeers(newPeers(8, 8), []*peer{owner, alias, stranger})

		gm.Expect(added).To(gm.BeEmpty(), "two node names on one address must add neither node")
		gm.Expect(collisionsFor(capture, otherName)).ToNot(gm.BeEmpty(), "the peer advertised as the node should be logged as a collision")
		gm.Expect(collisionsFor(capture, firstPeerName)).ToNot(gm.BeEmpty(), "the peer that validated as another node should be logged as a collision")
	})

	gg.Describe("when a peer address answers as another node", func() {
		const (
			tendInterval = 250 * time.Millisecond
			joinBound    = 5 * time.Second
			settle       = 12 * tendInterval
			nodeA        = "BB9A00000000000A"
			nodeB        = "BB9B00000000000B"
			nodeC        = "BB9C00000000000C"
			nodeD        = "BB9D00000000000D"
			nodeX        = "BB9E00000000000E"
		)

		var (
			servers []*stubNodeServer
			logs    *warnLogCapture
			ipMap   map[string]string
		)

		gg.BeforeEach(func() {
			servers = nil
			ipMap = nil
			logs = captureWarnLogs()
		})

		start := func(name string) *stubNodeServer {
			server := startServer(0, name)
			servers = append(servers, server)
			return server
		}

		local := func(server *stubNodeServer) string {
			return net.JoinHostPort(loopback.String(), strconv.Itoa(server.port()))
		}

		type entry struct {
			name  string
			hosts []string
		}

		advertise := func(entries ...entry) {
			for _, server := range servers {
				var others []string
				for _, e := range entries {
					if e.name != server.nodeName {
						others = append(others, "["+e.name+",,["+strings.Join(e.hosts, ",")+"]]")
					}
				}
				server.setPeers(peerList(others...))
			}
		}

		connectTending := func(seed *stubNodeServer) *Client {
			policy := NewClientPolicy()
			policy.Timeout = 500 * time.Millisecond
			policy.TendInterval = tendInterval
			policy.IpMap = ipMap
			client, err := NewClientWithPolicyAndHost(policy, NewHost(loopback.String(), seed.port()))
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gg.DeferCleanup(client.Close)
			return client
		}

		names := func(client *Client) []string {
			return slices.Sorted(slices.Values(client.GetNodeNames()))
		}

		warned := func(parts ...string) bool {
			for _, msg := range logs.snapshot() {
				all := true
				for _, part := range parts {
					if !strings.Contains(msg, part) {
						all = false
						break
					}
				}
				if all {
					return true
				}
			}
			return false
		}

		gg.It("creates both nodes when a peer lists an alias of a known node first", func() {
			a := start(nodeA)
			b := start(nodeB)
			bAlias := start(nodeB)
			d := start(nodeD)
			advertise(
				entry{nodeA, []string{local(a)}},
				entry{nodeB, []string{local(b)}},
				entry{nodeD, []string{local(bAlias), local(d)}},
			)

			opened := connectTending(a)
			gm.Eventually(func() []string { return names(opened) }, joinBound, 20*time.Millisecond).
				Should(gm.Equal([]string{nodeA, nodeB, nodeD}))
			gm.Consistently(func() []string { return names(opened) }, settle, 50*time.Millisecond).
				Should(gm.Equal([]string{nodeA, nodeB, nodeD}))
			gm.Expect(nodeNamed(opened, nodeD).host.Port).To(gm.Equal(d.port()))
			gm.Expect(warned("Skip address")).To(gm.BeFalse(), "an untranslated shared address logs at INFO: %v", logs.snapshot())
			gm.Expect(warned("TRANSLATION_COLLISION")).To(gm.BeFalse(), "warnings: %v", logs.snapshot())
		})

		gg.It("warns about the connection failure and does not report a collision when the peer's other address refuses connections", func() {
			a := start(nodeA)
			b := start(nodeB)
			bAlias := start(nodeB)
			refused := start(nodeD)
			refusedAddress := local(refused)
			advertise(
				entry{nodeA, []string{local(a)}},
				entry{nodeB, []string{local(b)}},
				entry{nodeD, []string{local(bAlias), refusedAddress}},
			)
			refused.close()

			opened := connectTending(a)
			gm.Eventually(func() bool {
				return warned("Add node `"+refusedAddress+"`", "peer node `"+nodeD+"`", "failed")
			}, joinBound, 20*time.Millisecond).Should(gm.BeTrue(), "warnings: %v", logs.snapshot())
			gm.Consistently(func() []string { return names(opened) }, settle, 50*time.Millisecond).
				Should(gm.Equal([]string{nodeA, nodeB}))
			gm.Expect(warned("TRANSLATION_COLLISION")).To(gm.BeFalse(), "warnings: %v", logs.snapshot())
		})

		gg.It("stops a peer that lists a known node's socket under another name first", func() {
			a := start(nodeA)
			b := start(nodeB)
			d := start(nodeD)
			advertise(
				entry{nodeA, []string{local(a)}},
				entry{nodeB, []string{local(b)}},
			)

			opened := connectTending(a)
			gm.Eventually(func() []string { return names(opened) }, joinBound, 20*time.Millisecond).
				Should(gm.Equal([]string{nodeA, nodeB}))
			live := nodeNamed(opened, nodeB)

			bAlias := net.JoinHostPort(registerHostname("b", loopback), strconv.Itoa(b.port()))
			advertise(
				entry{nodeA, []string{local(a)}},
				entry{nodeB, []string{local(b)}},
				entry{nodeD, []string{bAlias, local(d)}},
			)

			gm.Eventually(func() bool {
				return warned("TRANSLATION_COLLISION", "left node "+nodeD, bAlias+" is used by "+nodeB, "Not tried: "+local(d))
			}, joinBound, 20*time.Millisecond).Should(gm.BeTrue(), "warnings: %v", logs.snapshot())
			gm.Consistently(func() []string { return names(opened) }, settle, 50*time.Millisecond).
				Should(gm.Equal([]string{nodeA, nodeB}))
			gm.Expect(nodeNamed(opened, nodeB)).To(gm.BeIdenticalTo(live))
			gm.Expect(live.IsActive()).To(gm.BeTrue())
		})

		gg.It("keeps the known node and does not create a peer whose only address answers as it", func() {
			a := start(nodeA)
			b := start(nodeB)
			bAlias := start(nodeB)
			advertise(
				entry{nodeA, []string{local(a)}},
				entry{nodeB, []string{local(b)}},
				entry{nodeD, []string{local(bAlias)}},
			)

			opened := connectTending(a)
			gm.Eventually(func() []string { return names(opened) }, joinBound, 20*time.Millisecond).
				Should(gm.Equal([]string{nodeA, nodeB}))
			gm.Consistently(func() []string { return names(opened) }, settle, 50*time.Millisecond).
				Should(gm.Equal([]string{nodeA, nodeB}))
			gm.Expect(nodeNamed(opened, nodeA).IsActive()).To(gm.BeTrue())
			gm.Expect(nodeNamed(opened, nodeB).IsActive()).To(gm.BeTrue())
			gm.Expect(warned("TRANSLATION_COLLISION", nodeD, nodeB, local(bAlias), "Address translator static-map")).To(gm.BeTrue(), "warnings: %v", logs.snapshot())
			gm.Expect(warned("Skip address")).To(gm.BeFalse(), "an untranslated shared address logs at INFO: %v", logs.snapshot())
		})

		gg.It("creates an unadvertised node under the name it answers with", func() {
			a := start(nodeA)
			x := start(nodeX)
			advertise(
				entry{nodeA, []string{local(a)}},
				entry{nodeD, []string{local(x)}},
			)

			opened := connectTending(a)
			gm.Eventually(func() *Node { return nodeNamed(opened, nodeX) }, joinBound, 20*time.Millisecond).
				ShouldNot(gm.BeNil())
			gm.Expect(nodeNamed(opened, nodeD)).To(gm.BeNil())
			gm.Expect(warned("Peer node `"+nodeD+"` is different than actual node `"+nodeX+"`")).To(gm.BeTrue(), "warnings: %v", logs.snapshot())
		})

		gg.It("warns when the translator produced the shared address", func() {
			a := start(nodeA)
			b := start(nodeB)
			bAlias := start(nodeB)
			d := start(nodeD)
			ipMap = map[string]string{"10.255.0.4": loopback.String()}
			advertise(
				entry{nodeA, []string{local(a)}},
				entry{nodeB, []string{local(b)}},
				entry{nodeD, []string{net.JoinHostPort("10.255.0.4", strconv.Itoa(bAlias.port())), local(d)}},
			)

			opened := connectTending(a)
			gm.Eventually(func() []string { return names(opened) }, joinBound, 20*time.Millisecond).
				Should(gm.Equal([]string{nodeA, nodeB, nodeD}))
			gm.Expect(warned("Skip address "+local(bAlias)+" of node "+nodeD+" because node "+nodeB+" also has it. Address translator static-map")).To(gm.BeTrue(), "warnings: %v", logs.snapshot())
			gm.Expect(warned("TRANSLATION_COLLISION")).To(gm.BeFalse(), "warnings: %v", logs.snapshot())
		})

		gg.It("reports a collision naming the translator when a translated peer has no address left", func() {
			a := start(nodeA)
			b := start(nodeB)
			bAlias := start(nodeB)
			ipMap = map[string]string{"10.255.0.4": loopback.String()}
			advertise(
				entry{nodeA, []string{local(a)}},
				entry{nodeB, []string{local(b)}},
				entry{nodeD, []string{net.JoinHostPort("10.255.0.4", strconv.Itoa(bAlias.port()))}},
			)

			opened := connectTending(a)
			gm.Eventually(func() bool {
				return warned("TRANSLATION_COLLISION", nodeD, nodeB, local(bAlias), "Address translator static-map")
			}, joinBound, 20*time.Millisecond).Should(gm.BeTrue(), "warnings: %v", logs.snapshot())
			gm.Expect(names(opened)).To(gm.Equal([]string{nodeA, nodeB}))
		})

		gg.It("keeps a collision when the socket already holds a node with another name", func() {
			a := start(nodeA)
			b := start(nodeB)
			c := start(nodeC)
			d := start(nodeD)
			lb := newSwitchProxy(loopback, local(c))
			gg.DeferCleanup(lb.close)
			lbAddr := net.JoinHostPort(loopback.String(), strconv.Itoa(lb.port()))
			advertise(
				entry{nodeA, []string{local(a)}},
				entry{nodeC, []string{lbAddr}},
			)

			opened := connectTending(a)
			gm.Eventually(func() []string { return names(opened) }, joinBound, 20*time.Millisecond).
				Should(gm.Equal([]string{nodeA, nodeC}))
			live := nodeNamed(opened, nodeC)
			gm.Expect(live.host.Port).To(gm.Equal(lb.port()))

			lb.switchTo(local(b))
			advertise(
				entry{nodeA, []string{local(a)}},
				entry{nodeB, []string{local(b)}},
				entry{nodeC, []string{lbAddr}},
				entry{nodeD, []string{net.JoinHostPort(registerHostname("lb", loopback), strconv.Itoa(lb.port())), local(d)}},
			)

			gm.Eventually(func() *Node { return nodeNamed(opened, nodeB) }, joinBound, 20*time.Millisecond).
				ShouldNot(gm.BeNil())
			gm.Consistently(func() *Node { return nodeNamed(opened, nodeD) }, settle, 50*time.Millisecond).
				Should(gm.BeNil())
			gm.Expect(nodeNamed(opened, nodeC)).To(gm.BeIdenticalTo(live))
			gm.Expect(live.IsActive()).To(gm.BeTrue())
		})
	})
})

// switchProxy forwards each new connection to the current target; open connections keep theirs.
type switchProxy struct {
	listener net.Listener

	mu     sync.Mutex
	target string
	conns  []net.Conn
}

func newSwitchProxy(ip net.IP, target string) *switchProxy {
	listener, err := net.Listen("tcp", net.JoinHostPort(ip.String(), "0"))
	gm.Expect(err).ToNot(gm.HaveOccurred())
	proxy := &switchProxy{listener: listener, target: target}
	go proxy.serve()
	return proxy
}

func (proxy *switchProxy) port() int {
	return proxy.listener.Addr().(*net.TCPAddr).Port
}

func (proxy *switchProxy) switchTo(target string) {
	proxy.mu.Lock()
	proxy.target = target
	proxy.mu.Unlock()
}

func (proxy *switchProxy) serve() {
	for {
		in, err := proxy.listener.Accept()
		if err != nil {
			return
		}
		proxy.mu.Lock()
		target := proxy.target
		proxy.mu.Unlock()
		out, err := net.Dial("tcp", target)
		if err != nil {
			in.Close()
			continue
		}
		proxy.mu.Lock()
		proxy.conns = append(proxy.conns, in, out)
		proxy.mu.Unlock()
		go func() { io.Copy(out, in); out.Close() }()
		go func() { io.Copy(in, out); in.Close() }()
	}
}

func (proxy *switchProxy) close() {
	proxy.listener.Close()
	proxy.mu.Lock()
	conns := proxy.conns
	proxy.conns = nil
	proxy.mu.Unlock()
	for _, conn := range conns {
		conn.Close()
	}
}

var _ = gg.Describe("Node removal with services-alternate", gg.Label("discovery"), func() {
	const (
		nodeA = "BB9A0000000000A1"
		nodeB = "BB9B0000000000B1"
		nodeC = "BB9C0000000000C1"
		nodeD = "BB9D0000000000D1"
	)

	gg.It("removes a stopped node while another node has no alternate address, and adds that node once its address is configured", func() {
		logs := captureWarnLogs()
		loopback := "127.0.0.1"
		start := func(name string) *stubNodeServer {
			server, err := newStubNodeServer(net.ParseIP(loopback), 0, name)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gg.DeferCleanup(server.close)
			return server
		}
		a, b, c, d := start(nodeA), start(nodeB), start(nodeC), start(nodeD)

		// Every node lists the others in the standard peers list. Only nodes
		// with an alternate address are listed in the alternate list.
		advertise := func(withAlternate []*stubNodeServer, standardOnly ...*stubNodeServer) {
			var names []string
			var ports []int
			for _, server := range append(withAlternate, standardOnly...) {
				names = append(names, server.nodeName)
				ports = append(ports, server.port())
			}
			for i, server := range withAlternate {
				server.setPeers(peersFor(loopback, names, ports, i))
				server.setAlternatePeers(peersFor(loopback, names[:len(withAlternate)], ports[:len(withAlternate)], i))
			}
			for i, server := range standardOnly {
				server.setPeers(peersFor(loopback, names, ports, len(withAlternate)+i))
				server.setAlternatePeers("")
			}
		}
		tends := func(client *Client, count int) {
			for range count {
				_ = client.cluster.tend()
			}
		}

		advertise([]*stubNodeServer{a, b, c}, d)
		policy := NewClientPolicy()
		policy.Timeout = 500 * time.Millisecond
		policy.TendInterval = time.Hour
		policy.UseServicesAlternate = true
		client, err := NewClientWithPolicyAndHost(policy, NewHost(loopback, a.port()))
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gg.DeferCleanup(client.Close)

		gm.Eventually(func() []string {
			tends(client, 1)
			return client.GetNodeNames()
		}, 5*time.Second).Should(gm.ConsistOf(nodeA, nodeB, nodeC))
		gm.Expect(logs.linesNaming(nodeD)).To(gm.ContainElement(gm.ContainSubstring("has no alternate-access-address")))

		b.close()
		advertise([]*stubNodeServer{a, c}, d)
		tends(client, 3)
		gm.Expect(client.GetNodeNames()).To(gm.ConsistOf(nodeA, nodeC), "stopped node not removed")

		// C loses its alternate address but keeps answering, so it stays.
		a.setAlternatePeers(peersFor(loopback, []string{nodeA}, []int{a.port()}, 0))
		c.setAlternatePeers(peersFor(loopback, []string{nodeA, nodeC}, []int{a.port(), c.port()}, 1))
		tends(client, 3)
		gm.Expect(client.GetNodeNames()).To(gm.ConsistOf(nodeA, nodeC), "healthy node without an alternate address removed")
		gm.Expect(logs.linesNaming(nodeC)).To(gm.ContainElement(gm.ContainSubstring("has no alternate-access-address")))

		advertise([]*stubNodeServer{a, c, d})
		tends(client, 1)
		gm.Expect(client.GetNodeNames()).To(gm.ConsistOf(nodeA, nodeC, nodeD), "node not added after its alternate address was configured")
	})
})
