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
	"bytes"
	"cmp"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	as "github.com/aerospike/aerospike-client-go/v8"
	"github.com/aerospike/aerospike-client-go/v8/types"
)

const l2CnOnlyProfile = " (l2-proxy/run.sh --edition ee --profile cn-only)"

func TestL2CnOnlyCertificateIsRejected(t *testing.T) {
	skipUnlessL2(t)
	if os.Getenv("DISCOVERY_SUBSET") != "ee" {
		t.Skip("N-17 is ee only: it needs server TLS and TLS listeners" + l2CnOnlyProfile + "; subset is " + os.Getenv("DISCOVERY_SUBSET"))
	}
	if os.Getenv("DISCOVERY_TLS_CERT_SHAPE") != "cn-only" {
		t.Skip("N-17 needs DISCOVERY_TLS_CERT_SHAPE=cn-only, a server certificate with the tls-name only as its CN" + l2CnOnlyProfile + "; shape is " + os.Getenv("DISCOVERY_TLS_CERT_SHAPE"))
	}
	host, nodes := l2Discover(t)
	first := nodes[0]
	if first.tlsPort == 0 {
		t.Fatal("no TLS listener for " + first.name)
	}
	if first.tlsName == "" {
		t.Fatal("no tls-name for " + first.name)
	}

	policy := l2PortMapPolicy(t, l2TLSPortMapByEndpoint(host, nodes))
	policy.TlsConfig = l2TLSConfig(t)
	client, err := as.NewClientWithPolicyAndHost(policy, &as.Host{Name: host, TLSName: first.tlsName, Port: first.tlsPort})
	if err == nil {
		client.Close()
		t.Fatalf("TLS handshake accepted a certificate that carries %s only as its CN; nodes=%v", first.tlsName, client.GetNodeNames())
	}
	var mismatch x509.HostnameError
	if !errors.As(err, &mismatch) || mismatch.Host != first.tlsName {
		t.Fatalf("CN-only certificate failed with %v, want a certificate name mismatch for %s", err, first.tlsName)
	}
}

const l2IdleResetBlocker = "F-1 needs DISCOVERY_IDLE_RESET (l2-proxy/run.sh --profile idle-reset)"

func TestL2IdleResetAbsorbedByPool(t *testing.T) {
	host, nodes := l2IdleResetTopology(t)
	policy := l2PortMapPolicy(t, l2PortMapByEndpoint(host, nodes))
	if policy.IdleTimeout != as.NewClientPolicy().IdleTimeout {
		t.Fatalf("IdleTimeout %s, want the default %s", policy.IdleTimeout, as.NewClientPolicy().IdleTimeout)
	}
	for _, node := range nodes {
		addL2Toxic(t, node.proxy, "f1-rst", "reset_peer", "upstream", 0, `{"timeout":0}`)
	}

	client := newDiscoveryClient(t, policy, as.NewHost(host, nodes[0].port))
	waitL2Cluster(t, client, l2NodeNames(nodes))

	write := as.NewWritePolicy(0, 0)
	read := as.NewPolicy()
	keys := make([]*as.Key, 100)
	for i := range keys {
		keys[i] = l2Key(t, "f1-", i)
	}
	load := startL2Load(4, func(thread, i int) as.Error {
		key := keys[(thread*50+i)%len(keys)]
		if err := client.Put(write, key, as.BinMap{"v": i}); err != nil {
			return err
		}
		_, err := client.Get(read, key)
		return err
	})
	if !waitFor(l2Wait, l2Poll, func() bool { return load.successes.Load()+int64(len(load.failures())) >= 200 }) {
		t.Fatalf("warmup did not finish: %s", load)
	}
	if !load.stopWithin(l2Wait) {
		t.Fatal("warmup threads blocked")
	}
	if failures := load.failures(); len(failures) != 0 {
		t.Fatalf("warmup errors: %v", failures[0].err)
	}
	// On the idle-reset profile the listener cycle came a few milliseconds after the warmup, so a
	// pooled connection could still be inside the checkout check's skip window and fail the command.
	// Let every pooled connection age past it, as a real idle timeout would.
	time.Sleep(25 * time.Millisecond)

	probes := make([]*net.TCPConn, 0, len(nodes))
	t.Cleanup(func() {
		for _, probe := range probes {
			_ = probe.Close()
		}
	})
	for _, node := range nodes {
		probes = append(probes, l2IdleProbe(t, host, node.port))
	}

	pooled := 0
	for _, node := range client.GetNodes() {
		pooled += node.ConnsCount()
	}
	if pooled < len(nodes) {
		t.Fatalf("no idle pooled connection to reset, open connections %d", pooled)
	}

	for _, node := range nodes {
		disableL2Listener(t, node.proxy)
		enableL2Listener(t, node.proxy)
	}
	for i, node := range nodes {
		result := l2IdleProbeResult(probes[i])
		if !strings.HasPrefix(result, "RST") {
			t.Fatalf("listener %d did not reset an idle flow with RST: %s", node.port, result)
		}
	}

	start := l2ConnectionStats(t, client)
	var failures []string
	for i := range 100 {
		key := l2Key(t, "f1-", i)
		if err := client.Put(write, key, as.BinMap{"v": i}); err != nil {
			failures = append(failures, "put "+key.String()+": "+err.Error())
		}
		if _, err := client.Get(read, key); err != nil {
			failures = append(failures, "get "+key.String()+": "+err.Error())
		}
	}
	end := l2ConnectionStats(t, client)
	var undetected []string
	for name, after := range end {
		if after.closed-start[name].closed == 0 {
			undetected = append(undetected, name)
		}
	}
	if len(undetected) != 0 {
		t.Fatalf("no reset pooled connection was detected on %v", undetected)
	}
	if len(failures) != 0 {
		t.Fatalf("commands failed to the caller after idle RST: %v", failures)
	}
}

func l2IdleResetTopology(t *testing.T) (string, []l2Node) {
	t.Helper()
	return l2Profile(t, l2IdleResetBlocker, "DISCOVERY_IDLE_RESET")
}

func l2IdleProbe(t *testing.T, host string, port int) *net.TCPConn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", net.JoinHostPort(host, strconv.Itoa(port)), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	tcp := conn.(*net.TCPConn)
	_ = tcp.SetDeadline(time.Now().Add(5 * time.Second))
	command := []byte("node\n")
	header := make([]byte, 8+len(command))
	binary.BigEndian.PutUint64(header, (2<<56)|(1<<48)|uint64(len(command)))
	copy(header[8:], command)
	if _, err := tcp.Write(header); err != nil {
		t.Fatal(err)
	}
	var replyHeader [8]byte
	if _, err := io.ReadFull(tcp, replyHeader[:]); err != nil {
		t.Fatal(err)
	}
	length := int(binary.BigEndian.Uint64(replyHeader[:]) & 0xFFFFFFFFFFFF)
	reply := make([]byte, length)
	if _, err := io.ReadFull(tcp, reply); err != nil {
		t.Fatal(err)
	}
	_ = tcp.SetDeadline(time.Time{})
	return tcp
}

func l2IdleProbeResult(conn *net.TCPConn) string {
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	var b [1]byte
	n, err := conn.Read(b[:])
	if err == nil {
		return "DATA"
	}
	if n == 0 && err == io.EOF {
		return "FIN"
	}
	if strings.Contains(strings.ToLower(err.Error()), "reset") {
		return "RST " + err.Error()
	}
	return "ERROR " + err.Error()
}

const l2LowMtuBlocker = "F-2 needs DISCOVERY_CLIENT_NETWORK_MTU, a client network created with a small MTU (l2-proxy/run.sh --profile low-mtu)"

func TestL2LowMtuLargeRecordNeverHangs(t *testing.T) {
	host, nodes := l2LowMtuTopology(t)
	raw, err := os.ReadFile("/sys/class/net/eth0/mtu")
	if err != nil {
		t.Fatal(err)
	}
	mtu, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	want, err := strconv.Atoi(os.Getenv("DISCOVERY_CLIENT_NETWORK_MTU"))
	if err != nil {
		t.Fatal(err)
	}
	if mtu != want {
		t.Fatalf("eth0 MTU %d, want %d", mtu, want)
	}

	client := newDiscoveryClient(t, l2PortMapPolicy(t, l2PortMapByEndpoint(host, nodes)), as.NewHost(host, nodes[0].port))
	waitL2Cluster(t, client, l2NodeNames(nodes))
	masters := as.PartitionMasters(client, *namespace)
	write := as.NewWritePolicy(0, 0)
	write.SocketTimeout = 5 * time.Second
	write.TotalTimeout = 10 * time.Second
	read := as.NewPolicy()
	read.SocketTimeout = write.SocketTimeout
	read.TotalTimeout = write.TotalTimeout
	bound := write.TotalTimeout + write.SocketTimeout
	rng := rand.New(rand.NewSource(int64(mtu)))

	for _, node := range client.GetNodes() {
		key := l2KeyOn(t, masters, node, "f2-")
		for _, size := range []int{64 * 1024, 1024 * 1024} {
			value := make([]byte, size)
			rng.Read(value)
			writeResult := runL2Bounded(t, bound, func() as.Error {
				return client.Put(write, key, as.BinMap{"v": value})
			})
			var got []byte
			readResult := runL2Bounded(t, bound, func() as.Error {
				record, err := client.Get(read, key)
				if err != nil {
					return err
				}
				got, _ = record.Bins["v"].([]byte)
				return nil
			})
			if readResult[:2] == "ok" && !bytes.Equal(got, value) {
				t.Fatalf("node %s %d-byte record mismatch", node.GetName(), size)
			}
			t.Logf("node=%s bytes=%d write=%s read=%s", node.GetName(), size, writeResult, readResult)
		}
	}
}

func l2LowMtuTopology(t *testing.T) (string, []l2Node) {
	t.Helper()
	return l2Profile(t, l2LowMtuBlocker, "DISCOVERY_CLIENT_NETWORK_MTU")
}

func l2KeyOn(t *testing.T, masters []*as.Node, node *as.Node, prefix string) *as.Key {
	t.Helper()
	for i := 0; ; i++ {
		key := l2Key(t, prefix, i)
		if masters[key.PartitionId()] == node {
			return key
		}
	}
}

func runL2Bounded(t *testing.T, bound time.Duration, command func() as.Error) string {
	t.Helper()
	done := make(chan as.Error, 1)
	start := time.Now()
	go func() { done <- command() }()
	select {
	case err := <-done:
		elapsed := time.Since(start)
		if err == nil {
			return "ok " + elapsed.String()
		}
		if err.Matches(types.TIMEOUT) {
			t.Fatalf("client timeout after %s: %v", elapsed, err)
		}
		return "error " + elapsed.String() + " " + err.Error()
	case <-time.After(bound):
		t.Fatalf("command still running after %s", bound)
		return ""
	}
}

const (
	l2PassThroughA = " needs DISCOVERY_PASS_THROUGH_BRANCH=A, each node advertising its own alternate-access-address hostname (l2-proxy/run.sh --profile pass-through-names)"
	l2PassThroughB = " needs DISCOVERY_PASS_THROUGH_BRANCH=B and DISCOVERY_CONTROL_DIR, every node advertising one alternate-access-address hostname with its own port (l2-proxy/run.sh --profile pass-through-ports)"
)

// l2SingleAddressTranslator maps every endpoint to target. One-caller fake for N-18 custom.
type l2SingleAddressTranslator struct {
	as.AddressTranslatorDefaults
	target as.Host
}

func (translator l2SingleAddressTranslator) Translate(as.Endpoint) (as.Host, bool) {
	return translator.target, true
}

func TestL2PassThroughDistinctNamesRouteToEveryOwner(t *testing.T) {
	host, nodes := l2PassThroughBranch(t, "A", "N-15"+l2PassThroughA)
	hostnames := map[string]struct{}{}
	for _, node := range nodes {
		alternate := l2Alternate(t, host, node)
		name, port := l2HostPort(t, alternate)
		hostnames[name] = struct{}{}
		if port != node.port {
			t.Fatalf("node %s alternate port %d, want listener %d", node.name, port, node.port)
		}
	}
	if len(hostnames) != len(nodes) {
		t.Fatalf("hostnames %v, want one per node", hostnames)
	}
	assertL2PassThroughRoutes(t, l2PassThroughPolicy(), host, nodes, "n15-")
}

func TestL2PassThroughSharedNameRoutesToEveryOwner(t *testing.T) {
	host, nodes := l2PassThroughBranch(t, "B", "N-16"+l2PassThroughB)
	assertL2PassThroughSharedName(t, host, nodes, l2PassThroughPolicy(), "n16-")
}

func TestL2PassThroughSharedNameStrictRoutesToEveryOwner(t *testing.T) {
	host, nodes := l2PassThroughBranch(t, "B", "N-16 strict"+l2PassThroughB)
	policy := l2PassThroughPolicy()
	policy.TranslationOnMiss = as.TranslationMissStrict
	assertL2PassThroughSharedName(t, host, nodes, policy, "n16s-")
}

func TestL2PassThroughCollidingNodesCreateNoNode(t *testing.T) {
	assertL2PassThroughCollidingNodesCreateNoNode(t, l2PassThroughPolicy(), "pass-through")
}

func TestL2PassThroughStaticMapCollidingNodesCreateNoNode(t *testing.T) {
	policy := l2Policy()
	policy.UseServicesAlternate = true
	assertL2PassThroughCollidingNodesCreateNoNode(t, policy, "static-map")
}

func TestL2PassThroughCustomTranslatorCollidingNodesCreateNoNode(t *testing.T) {
	host, nodes := l2PassThroughBranch(t, "B", "N-18 custom"+l2PassThroughB)
	first := nodes[0]
	seed := l2PassThroughSeed(t, host, first)
	ips, err := net.LookupHost(seed.Name)
	if err != nil || len(ips) == 0 {
		t.Fatalf("lookup %s: %v", seed.Name, err)
	}
	target := as.Host{Name: ips[0], Port: seed.Port}
	policy := l2Policy()
	policy.UseServicesAlternate = true
	policy.AddressTranslator = l2SingleAddressTranslator{target: target}
	logs := captureDiscoveryLogs(t)
	client := newDiscoveryClient(t, policy, seed)
	waitL2Nodes(t, client, []string{first.name})
	if !waitFor(l2Wait, l2Poll, func() bool {
		if got := slices.Sorted(slices.Values(client.GetNodeNames())); !slices.Equal(got, []string{first.name}) {
			t.Fatalf("nodes %v, want [%s]", got, first.name)
		}
		for _, peer := range nodes[1:] {
			if len(logs.collisions(peer.name)) < l2CollisionRetries {
				return false
			}
		}
		return true
	}) {
		t.Fatalf("custom translator collisions not retried every tend: %v", logs.containing(l2CollisionMarker))
	}
	for _, peer := range nodes[1:] {
		assertL2Collision(t, logs.collisions(peer.name)[0], peer.name, first.name, net.JoinHostPort(target.Name, strconv.Itoa(target.Port)), fmt.Sprintf("%T", l2SingleAddressTranslator{}))
	}
	assertL2SeedKeysWork(t, client, first)
}

func TestL2PassThroughPortMapCollidingNodesCreateNoNode(t *testing.T) {
	host, nodes := l2PassThroughBranch(t, "B", "N-18 port-map"+l2PassThroughB)
	first, a, b := nodes[0], nodes[1], nodes[2]
	portMap := l2PortMapByEndpoint(host, nodes)
	for _, advertised := range b.advertised {
		portMap[advertised] = net.JoinHostPort(host, strconv.Itoa(a.port))
	}
	translator, err := as.NewPortMapAddressTranslator(portMap)
	if err != nil {
		t.Fatal(err)
	}
	policy := l2Policy()
	policy.AddressTranslator = translator
	logs := captureDiscoveryLogs(t)
	client := newDiscoveryClient(t, policy, as.NewHost(host, first.port))
	if !waitFor(l2Wait, l2Poll, func() bool {
		if got := slices.Sorted(slices.Values(client.GetNodeNames())); !slices.Equal(got, []string{first.name}) {
			t.Fatalf("nodes %v, want [%s]", got, first.name)
		}
		return len(logs.collisions(a.name)) >= l2CollisionRetries && len(logs.collisions(b.name)) >= l2CollisionRetries
	}) {
		t.Fatalf("port-map collisions not retried every tend: %v", logs.containing(l2CollisionMarker))
	}
	assertL2Collision(t, logs.collisions(a.name)[0], a.name, b.name, net.JoinHostPort(host, strconv.Itoa(a.port)), "port-map")
	assertL2SeedKeysWork(t, client, first)
}

func TestL2PassThroughNewcomerCollidingWithNodeIsNotCreated(t *testing.T) {
	host, nodes := l2PassThroughBranch(t, "B", "N-18 newcomer"+l2PassThroughB)
	controlDir := l2ControlDir(t, "N-18 newcomer"+l2PassThroughB)
	first := nodes[0]
	existing := nodes[len(nodes)-1]
	names := l2NodeNames(nodes)
	endpoint := l2Alternate(t, host, existing)
	_, port := l2HostPort(t, endpoint)
	client := newDiscoveryClient(t, l2PassThroughPolicy(), l2PassThroughSeed(t, host, first))
	waitL2Cluster(t, client, names)

	started := startL2NodeArgs(t, controlDir, host, nodes, "start alternate-port="+strconv.Itoa(port))
	waitL2ClusterSize(t, host, nodes, len(nodes)+1)
	advertising := l2PeerNames(t, host, first, "peers-clear-alt", endpoint)
	advertising = slices.DeleteFunc(advertising, func(name string) bool { return name == existing.name })
	if len(advertising) != 1 {
		t.Fatalf("newcomers advertising %s: %v, want 1 (started %s)", endpoint, advertising, started.container)
	}
	newcomer := advertising[0]
	logs := captureDiscoveryLogs(t)
	if !waitFor(l2Wait, l2Poll, func() bool {
		return len(logs.collisions(newcomer)) >= l2CollisionRetries || len(client.GetNodes()) > len(names)
	}) {
		t.Fatalf("no collision logged for %s: %v", newcomer, logs.containing(l2CollisionMarker))
	}
	got := slices.Sorted(slices.Values(client.GetNodeNames()))
	if slices.Contains(got, newcomer) {
		t.Fatalf("%s is a Node: %v", newcomer, got)
	}
	if !slices.Equal(got, names) {
		t.Fatalf("nodes %v, want %v", got, names)
	}
	if len(logs.collisions(newcomer)) < l2CollisionRetries {
		t.Fatalf("no collision logged for %s: %v", newcomer, logs.containing(l2CollisionMarker))
	}
	hostname, _ := l2HostPort(t, endpoint)
	assertL2Collision(t, logs.collisions(newcomer)[0], newcomer, existing.name, net.JoinHostPort(hostname, strconv.Itoa(port)), "pass-through")
}

func assertL2PassThroughCollidingNodesCreateNoNode(t *testing.T, policy *as.ClientPolicy, translator string) {
	t.Helper()
	host, nodes := l2PassThroughBranch(t, "B", "N-18 "+translator+l2PassThroughB)
	controlDir := l2ControlDir(t, "N-18 "+translator+l2PassThroughB)
	first := nodes[0]
	names := l2NodeNames(nodes)
	hostname, _ := l2HostPort(t, l2Alternate(t, host, first))
	port := nextL2ListenerPort(t)
	endpoint := net.JoinHostPort(hostname, strconv.Itoa(port))
	a := startL2Extra(t, controlDir, "start alternate-port="+strconv.Itoa(port))
	b := startL2Extra(t, controlDir, "start alternate-port="+strconv.Itoa(port))
	stopL2Extras(t, controlDir, host, nodes, []l2StartedNode{a, b})
	waitL2ClusterSize(t, host, nodes, len(nodes)+2)
	addL2ListenerOn(t, a.container, port, net.JoinHostPort(a.container, strconv.Itoa(l2UpstreamPort(t, first.proxy))))

	colliding := l2PeerNames(t, host, first, "peers-clear-alt", endpoint)
	if len(colliding) != 2 {
		t.Fatalf("nodes advertising %s: %v, want 2", endpoint, colliding)
	}
	logs := captureDiscoveryLogs(t)
	client := newDiscoveryClient(t, policy, l2PassThroughSeed(t, host, first))
	waitL2Nodes(t, client, names)
	if !waitFor(l2Wait, l2Poll, func() bool {
		if got := slices.Sorted(slices.Values(client.GetNodeNames())); !slices.Equal(got, names) {
			t.Fatalf("nodes %v, want %v", got, names)
		}
		return len(logs.collisions(colliding[0])) >= l2CollisionRetries && len(logs.collisions(colliding[1])) >= l2CollisionRetries
	}) {
		t.Fatalf("colliding nodes not retried every tend: %v", logs.containing(l2CollisionMarker))
	}
	assertL2Collision(t, logs.collisions(colliding[0])[0], colliding[0], colliding[1], endpoint, translator)
	assertL2OthersServe(t, client, names)
}

func assertL2PassThroughSharedName(t *testing.T, host string, nodes []l2Node, policy *as.ClientPolicy, prefix string) {
	t.Helper()
	hostnames := map[string]struct{}{}
	for _, node := range nodes {
		alternate := l2Alternate(t, host, node)
		name, port := l2HostPort(t, alternate)
		hostnames[name] = struct{}{}
		if port != node.port {
			t.Fatalf("node %s alternate port %d, want listener %d", node.name, port, node.port)
		}
	}
	if len(hostnames) != 1 {
		t.Fatalf("hostnames %v, want 1 shared name", hostnames)
	}
	assertL2PassThroughRoutes(t, policy, host, nodes, prefix)
}

func assertL2PassThroughRoutes(t *testing.T, policy *as.ClientPolicy, host string, nodes []l2Node, prefix string) {
	t.Helper()
	logs := captureDiscoveryLogs(t)
	client := newDiscoveryClient(t, policy, l2PassThroughSeed(t, host, nodes[0]))
	waitL2Cluster(t, client, l2NodeNames(nodes))
	masters := as.PartitionMasters(client, *namespace)
	distinct := make(map[*as.Node]struct{}, len(nodes))
	for _, master := range masters {
		if master != nil {
			distinct[master] = struct{}{}
		}
	}
	if len(distinct) != len(nodes) {
		t.Fatalf("%d distinct partition masters, want %d", len(distinct), len(nodes))
	}
	cluster := client.Cluster()
	for _, node := range client.GetNodes() {
		if byName, err := cluster.GetNodeByName(node.GetName()); err != nil || byName != node {
			t.Fatalf("cluster lookup of %s returned %v, %v, want the client's node", node.GetName(), byName, err)
		}
		if _, ok := distinct[node]; !ok {
			t.Fatalf("node %s masters no partition", node.GetName())
		}
		assertL2Address(t, l2Alternate(t, host, l2NodeOf(t, nodes, node.GetName())), node.GetHost())
	}
	assertL2ServedByOwners(t, client, host, nodes, prefix)
	if warnings := logs.containing("has no mapping"); len(warnings) != 0 {
		t.Fatalf("unexpected warnings: %v", warnings)
	}
}

func assertL2OthersServe(t *testing.T, client *as.Client, names []string) {
	t.Helper()
	masters := as.PartitionMasters(client, *namespace)
	write := as.NewWritePolicy(0, 0)
	write.ReplicaPolicy = as.MASTER
	served, noMaster := 0, 0
	for i := range l2KeyCount {
		key := l2Key(t, "n18-", i)
		node := masters[key.PartitionId()]
		if node == nil {
			noMaster++
			continue
		}
		if !slices.Contains(names, node.GetName()) {
			t.Fatalf("node %s is a master, want only %v", node.GetName(), names)
		}
		assertL2KeyWrites(t, client, write, key, i)
		served++
	}
	if served == 0 || noMaster == 0 {
		t.Fatalf("%d keys served, %d without a master, want both above zero", served, noMaster)
	}
}

func l2PassThroughBranch(t *testing.T, branch, reason string) (string, []l2Node) {
	t.Helper()
	skipUnlessL2(t)
	if os.Getenv("DISCOVERY_PASS_THROUGH_BRANCH") != branch {
		t.Skip(reason)
	}
	if branch == "B" && os.Getenv("DISCOVERY_CONTROL_DIR") == "" {
		t.Skip(reason)
	}
	return l2Discover(t)
}

func l2PassThroughPolicy() *as.ClientPolicy {
	policy := l2Policy()
	policy.UseServicesAlternate = true
	policy.AddressTranslator = as.NewPassThroughAddressTranslator()
	return policy
}

func l2PassThroughSeed(t *testing.T, host string, node l2Node) *as.Host {
	t.Helper()
	name, port := l2HostPort(t, l2Alternate(t, host, node))
	return as.NewHost(name, port)
}

const l2PortMapRangeBlocker = " needs DISCOVERY_PORT_MAP_RANGE, DISCOVERY_PORT_MAP_PORT_BASE and DISCOVERY_CONTROL_DIR, nodes on a fixed subnet with a listener per address of a range (l2-proxy/run.sh --profile port-map-range)"

func TestL2PortMapRangeNodeOutsideRangeDecidedByOnMiss(t *testing.T) {
	host, nodes := l2PortMapRangeTopology(t)
	controlDir := l2ControlDir(t, "N-19"+l2PortMapRangeBlocker)
	first := nodes[0]
	names := l2NodeNames(nodes)
	portMap := l2RangePortMap(t, host, nodes)
	_, to := l2PortMapRangeBounds(t)
	address := l2AddressPrefix(to) + strconv.Itoa(l2LastOctet(to)+1)
	advertised := net.JoinHostPort(address, strconv.Itoa(l2ServicePort(nodes)))

	started := startL2NodeArgs(t, controlDir, host, nodes, "start address="+address)
	if started.address != address {
		t.Fatalf("started address %s, want %s", started.address, address)
	}
	waitL2ClusterSize(t, host, nodes, len(nodes)+1)

	name := l2PeerName(t, host, first, "peers-clear-std", advertised)
	if name == "" {
		t.Fatalf("no peer advertises %s", advertised)
	}
	if _, ok := portMap[advertised]; ok {
		t.Fatalf("%s is in the pre-filled port-map", advertised)
	}

	translator, err := as.NewPortMapAddressTranslator(portMap)
	if err != nil {
		t.Fatal(err)
	}
	strict := l2Policy()
	strict.AddressTranslator = translator
	strict.TranslationOnMiss = as.TranslationMissStrict
	logs := captureDiscoveryLogs(t)
	client := newDiscoveryClient(t, strict, as.NewHost(host, first.port))
	if !waitFor(l2Wait, l2Poll, func() bool {
		if got := slices.Sorted(slices.Values(client.GetNodeNames())); !slices.Equal(got, names) {
			t.Fatalf("nodes %v, want %v", got, names)
		}
		return len(logs.misses(name)) >= l2MissRetries
	}) {
		t.Fatalf("missed node %s not retried every tend: %v", name, logs.containing("has no mapping"))
	}
	message := logs.misses(name)[0]
	for _, part := range []string{name, advertised, "standard", "port-map", "pass_through"} {
		if !strings.Contains(message, part) {
			t.Fatalf("%q not in miss warning: %s", part, message)
		}
	}
	// Stop the strict tend so it cannot log into the pass-through capture.
	client.Close()

	passThrough := l2Policy()
	passThrough.AddressTranslator = translator
	if passThrough.TranslationOnMiss != as.TranslationMissPassThrough {
		t.Fatalf("default TranslationOnMiss is %v, want pass_through", passThrough.TranslationOnMiss)
	}
	// Every tend spends Timeout/2 dialing the unreachable advertised address,
	// so the constructor cannot see two equal tends within Timeout.
	passThrough.FailIfNotConnected = false
	logs = captureDiscoveryLogs(t)
	client, err = as.NewClientWithPolicyAndHost(passThrough, as.NewHost(host, first.port))
	if err != nil && !err.Matches(types.TIMEOUT) {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	tried := "Add node `" + advertised + "`"
	if !waitFor(l2Wait, l2Poll, func() bool {
		if got := slices.Sorted(slices.Values(client.GetNodeNames())); !slices.Equal(got, names) {
			t.Fatalf("nodes %v, want %v", got, names)
		}
		return len(logs.containing(tried)) >= l2MissRetries
	}) {
		t.Fatalf("unchanged address %s not tried every tend: %v", advertised, logs.containing("Add node"))
	}
	misses := logs.misses(name)
	if len(misses) != 1 {
		t.Fatalf("one miss warning for %s across retries: %v", name, misses)
	}
	if !strings.Contains(misses[0], "Connecting to the advertised address") {
		t.Fatalf("miss warning is not the pass_through one: %s", misses[0])
	}
}

func l2PortMapRangeTopology(t *testing.T) (string, []l2Node) {
	t.Helper()
	return l2Profile(t, "N-19"+l2PortMapRangeBlocker, "DISCOVERY_PORT_MAP_RANGE", "DISCOVERY_PORT_MAP_PORT_BASE", "DISCOVERY_CONTROL_DIR")
}

func l2RangePortMap(t *testing.T, host string, nodes []l2Node) map[string]string {
	t.Helper()
	from, to := l2PortMapRangeBounds(t)
	prefix := l2AddressPrefix(from)
	port := l2ServicePort(nodes)
	listeners := l2ListenerPorts(t)
	portMap := make(map[string]string)
	for octet := l2LastOctet(from); octet <= l2LastOctet(to); octet++ {
		address := prefix + strconv.Itoa(octet)
		listener := l2RangeListenerPort(t, address)
		if _, ok := listeners[listener]; !ok {
			t.Fatalf("no listener on %d for %s: %v", listener, address, listeners)
		}
		portMap[net.JoinHostPort(address, strconv.Itoa(port))] = net.JoinHostPort(host, strconv.Itoa(listener))
	}
	for _, node := range nodes {
		if _, ok := portMap[node.advertised[0]]; !ok {
			t.Fatalf("%s outside %s", node.advertised, os.Getenv("DISCOVERY_PORT_MAP_RANGE"))
		}
	}
	return portMap
}

func l2PortMapRangeBounds(t *testing.T) (string, string) {
	t.Helper()
	from, to, ok := strings.Cut(os.Getenv("DISCOVERY_PORT_MAP_RANGE"), "-")
	if !ok || l2AddressPrefix(from) != l2AddressPrefix(to) {
		t.Fatalf("DISCOVERY_PORT_MAP_RANGE %q is not first-last on one prefix", os.Getenv("DISCOVERY_PORT_MAP_RANGE"))
	}
	return from, to
}

func l2RangeListenerPort(t *testing.T, address string) int {
	t.Helper()
	base, err := strconv.Atoi(os.Getenv("DISCOVERY_PORT_MAP_PORT_BASE"))
	if err != nil {
		t.Fatal(err)
	}
	return base + l2LastOctet(address)
}

func l2ServicePort(nodes []l2Node) int {
	_, port, _ := net.SplitHostPort(nodes[0].advertised[0])
	n, _ := strconv.Atoi(port)
	return n
}

func l2AddressPrefix(address string) string {
	return address[:strings.LastIndexByte(address, '.')+1]
}

func l2LastOctet(address string) int {
	n, _ := strconv.Atoi(address[strings.LastIndexByte(address, '.')+1:])
	return n
}

const l2ReachableBlocker = " needs DISCOVERY_REACHABLE_NODE, a node advertising an address the client can reach (l2-proxy/run.sh --profile reachable)"

func TestL2ReachableUnmappedPeerPassesThroughUnchanged(t *testing.T) {
	host, nodes := l2ReachableTopology(t)
	reachable := l2ReachableNode(t, nodes)
	mapped := slices.DeleteFunc(slices.Clone(nodes), func(node l2Node) bool { return node.proxy == reachable.proxy })
	advertised := reachable.advertised[0]
	portMap := l2PortMapByEndpoint(host, mapped)
	name, port := l2HostPort(t, advertised)
	translator, err := as.NewPortMapAddressTranslator(portMap)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := translator.Translate(as.Endpoint{NodeName: reachable.name, Host: name, Port: port, SourceList: as.SourceListStandard}); ok {
		t.Fatalf("%s is mapped", advertised)
	}
	if as.NewClientPolicy().TranslationOnMiss != as.TranslationMissPassThrough {
		t.Fatalf("default TranslationOnMiss is %v, want pass_through", as.NewClientPolicy().TranslationOnMiss)
	}

	logs := captureDiscoveryLogs(t)
	client := newDiscoveryClient(t, l2PortMapPolicy(t, portMap), as.NewHost(host, mapped[0].port))
	waitL2Cluster(t, client, l2NodeNames(nodes))

	node, err := client.Cluster().GetNodeByName(reachable.name)
	if err != nil {
		t.Fatal(err)
	}
	if !node.IsActive() {
		t.Fatalf("node %s is not active", reachable.name)
	}
	assertL2Address(t, advertised, node.GetHost())
	misses := logs.misses(reachable.name)
	if len(misses) != 1 {
		t.Fatalf("one miss warning for %s, got %v", reachable.name, misses)
	}
	for _, part := range []string{reachable.name, advertised, "port-map", "Connecting to the advertised address"} {
		if !strings.Contains(misses[0], part) {
			t.Fatalf("%q not in miss warning: %s", part, misses[0])
		}
	}
}

func TestL2ReachableAlternateDefaultJoinsNodesWithAlternate(t *testing.T) {
	assertL2ReachableAlternateJoins(t, l2ReachableAlternatePolicy(), false)
}

func TestL2ReachableAlternateIdentityIpMapStrictJoins(t *testing.T) {
	host, nodes := l2ReachableTopology(t)
	hostname, _ := l2HostPort(t, l2Alternate(t, host, l2ReachableWithAlternate(t, host, nodes)[0]))
	policy := l2ReachableAlternatePolicy()
	policy.IpMap = map[string]string{hostname: hostname}
	policy.TranslationOnMiss = as.TranslationMissStrict
	assertL2ReachableAlternateJoins(t, policy, false)
}

func TestL2ReachableAlternateEmptyCustomPassThroughJoins(t *testing.T) {
	policy := l2ReachableAlternatePolicy()
	policy.AddressTranslator = l2EmptyTranslator{}
	policy.TranslationOnMiss = as.TranslationMissPassThrough
	assertL2ReachableAlternateJoins(t, policy, true)
}

func TestL2ReachableAlternateEmptyIpMapStrictRejectsSeed(t *testing.T) {
	host, nodes := l2ReachableTopology(t)
	seed := l2ReachableWithAlternate(t, host, nodes)[0]
	endpoint := l2Alternate(t, host, seed)
	policy := l2ReachableAlternatePolicy()
	policy.IpMap = map[string]string{}
	policy.TranslationOnMiss = as.TranslationMissStrict
	client, initErr := as.NewClientWithPolicyAndHost(policy, as.NewHost(host, seed.port))
	if initErr == nil {
		client.Close()
		t.Fatalf("client seeded at %s started with nodes %v, want init to fail", seed.name, client.GetNodeNames())
	}
	if !initErr.Matches(types.TRANSLATION_MISS) {
		t.Fatalf("unmapped seed failed with %v, want TRANSLATION_MISS", initErr)
	}
	for _, part := range []string{seed.name, endpoint, "alternate", "static-map", "pass_through"} {
		if !strings.Contains(initErr.Error(), part) {
			t.Fatalf("%q not in init error: %s", part, initErr)
		}
	}
}

func TestL2ReachableAlternateSeedOnlyCustomStrictDropsPeer(t *testing.T) {
	host, nodes := l2ReachableTopology(t)
	seed := l2ReachableWithAlternate(t, host, nodes)[0]
	policy := l2ReachableAlternatePolicy()
	policy.AddressTranslator = l2NodeOnlyTranslator{nodeName: seed.name}
	policy.TranslationOnMiss = as.TranslationMissStrict
	assertL2ReachableAlternateMisses(t, policy, fmt.Sprintf("%T", l2NodeOnlyTranslator{}))
}

func TestL2ReachableAlternateSeedWithoutAlternateFailsInit(t *testing.T) {
	host, nodes := l2ReachableTopology(t)
	reachable := l2ReachableNode(t, nodes)
	client, err := as.NewClientWithPolicyAndHost(l2ReachableAlternatePolicy(), as.NewHost(host, reachable.port))
	if err == nil {
		client.Close()
		t.Fatalf("client seeded at %s started with nodes %v, want init to fail", reachable.name, client.GetNodeNames())
	}
	if !err.Matches(types.INVALID_NODE_ERROR) {
		t.Fatalf("seed without alternate failed with %v, want INVALID_NODE_ERROR", err)
	}
	for _, part := range []string{"UseServicesAlternate", reachable.name} {
		if !strings.Contains(err.Error(), part) {
			t.Fatalf("init error %q does not name %s", err, part)
		}
	}
}

func assertL2ReachableAlternateJoins(t *testing.T, policy *as.ClientPolicy, warnsOnMiss bool) {
	t.Helper()
	host, nodes := l2ReachableTopology(t)
	reachable := l2ReachableNode(t, nodes)
	withAlternate := l2ReachableWithAlternate(t, host, nodes)
	names := l2NodeNames(withAlternate)
	logs := captureDiscoveryLogs(t)
	client := newDiscoveryClient(t, policy, as.NewHost(host, withAlternate[0].port))
	waitL2Nodes(t, client, names)
	if !waitFor(l2Wait, l2Poll, func() bool {
		if got := slices.Sorted(slices.Values(client.GetNodeNames())); !slices.Equal(got, names) {
			t.Fatalf("nodes %v, want %v", got, names)
		}
		return len(logs.containing("Node "+reachable.name, "UseServicesAlternate")) >= l2MissRetries
	}) {
		t.Fatalf("node %s without alternate not reported every tend: %v", reachable.name, logs.containing("UseServicesAlternate"))
	}
	cluster := client.Cluster()
	for _, expected := range withAlternate {
		node, err := cluster.GetNodeByName(expected.name)
		if err != nil {
			t.Fatal(err)
		}
		assertL2Address(t, l2Alternate(t, host, expected), node.GetHost())
	}
	misses := logs.containing("has no mapping")
	if !warnsOnMiss {
		if len(misses) != 0 {
			t.Fatalf("translation miss logged: %v", misses)
		}
		return
	}
	if len(misses) != len(withAlternate) {
		t.Fatalf("one miss warning per node, got %v", misses)
	}
	for _, expected := range withAlternate {
		found := logs.containing(expected.name, "Connecting to the advertised address")
		if len(found) != 1 {
			t.Fatalf("%s miss warnings: %v", expected.name, misses)
		}
	}
}

func assertL2ReachableAlternateMisses(t *testing.T, policy *as.ClientPolicy, translator string) {
	t.Helper()
	host, nodes := l2ReachableTopology(t)
	withAlternate := l2ReachableWithAlternate(t, host, nodes)
	seed, peer := withAlternate[0], withAlternate[1]
	endpoint := l2Alternate(t, host, peer)
	logs := captureDiscoveryLogs(t)
	client := newDiscoveryClient(t, policy, as.NewHost(host, seed.port))
	waitL2Misses(t, client, logs, []string{seed.name}, peer)
	message := logs.misses(peer.name)[0]
	for _, part := range []string{peer.name, endpoint, "alternate", translator, "pass_through"} {
		if !strings.Contains(message, part) {
			t.Fatalf("%q not in miss warning: %s", part, message)
		}
	}
	assertL2SeedKeysWork(t, client, seed)
}

func l2ReachableTopology(t *testing.T) (string, []l2Node) {
	t.Helper()
	return l2Profile(t, "N-10"+l2ReachableBlocker, "DISCOVERY_REACHABLE_NODE")
}

func l2ReachableAlternatePolicy() *as.ClientPolicy {
	policy := l2Policy()
	policy.UseServicesAlternate = true
	return policy
}

func l2ReachableNode(t *testing.T, nodes []l2Node) l2Node {
	t.Helper()
	name := os.Getenv("DISCOVERY_REACHABLE_NODE")
	for i, node := range nodes {
		if node.proxy == name {
			if i == 0 {
				t.Fatalf("reachable node %s must not be the first listener", node.name)
			}
			return node
		}
	}
	t.Fatalf("DISCOVERY_REACHABLE_NODE %s has no listener: %v", name, nodes)
	return l2Node{}
}

func l2ReachableWithAlternate(t *testing.T, host string, nodes []l2Node) []l2Node {
	t.Helper()
	var with []l2Node
	for _, node := range nodes {
		if len(l2Alternates(t, host, node)) > 0 {
			with = append(with, node)
		}
	}
	if len(with) < 2 {
		t.Fatalf("fewer than two nodes with an alternate address: %v", nodes)
	}
	return with
}

const l2SourcePortBlocker = "F-3 needs DISCOVERY_PROXY_PORT_RANGE, Toxiproxy with a narrow net.ipv4.ip_local_port_range (l2-proxy/run.sh --profile port-range)"

func TestL2SourcePortExhaustionSurfacesErrorAndRecovers(t *testing.T) {
	host, nodes := l2SourcePortTopology(t)
	fields := strings.Fields(os.Getenv("DISCOVERY_PROXY_PORT_RANGE"))
	if len(fields) != 2 {
		t.Fatalf("DISCOVERY_PROXY_PORT_RANGE %q is not '<first> <last>'", os.Getenv("DISCOVERY_PROXY_PORT_RANGE"))
	}
	first, err := strconv.Atoi(fields[0])
	if err != nil {
		t.Fatal(err)
	}
	last, err := strconv.Atoi(fields[1])
	if err != nil {
		t.Fatal(err)
	}
	ports := last - first + 1
	threads := 2 * ports * len(nodes)
	policy := l2PortMapPolicy(t, l2PortMapByEndpoint(host, nodes))
	policy.ConnectionQueueSize = 4 * threads
	client := newDiscoveryClient(t, policy, as.NewHost(host, nodes[0].port))
	// transaction-error-count only counts while metrics are enabled.
	client.EnableMetrics(nil)
	waitL2Cluster(t, client, l2NodeNames(nodes))

	write := as.NewWritePolicy(0, 0)
	write.SocketTimeout = 2 * time.Second
	write.TotalTimeout = 4 * time.Second
	bound := write.TotalTimeout + write.SocketTimeout
	start := l2ConnectionStats(t, client)
	keys := make([]*as.Key, 1000)
	for i := range keys {
		keys[i] = l2Key(t, "f3-", i)
	}
	load := startL2Load(threads, func(thread, i int) as.Error {
		return client.Put(write, keys[(thread*31+i)%len(keys)], as.BinMap{"v": i})
	})
	waitFor(l2Wait, l2Poll, func() bool { return len(load.failures()) >= threads })
	finished := load.stopWithin(bound)
	failures := load.failures()
	if !finished {
		t.Fatalf("command threads still blocked %s after stop: %s", bound, load)
	}
	if len(failures) == 0 {
		t.Fatalf("%d threads never exceeded the proxy's %d source ports per node", threads, ports)
	}
	slowest := failures[0].elapsed
	for _, failure := range failures {
		if failure.elapsed > bound {
			t.Fatalf("an error took %s, bound %s", failure.elapsed, bound)
		}
		if failure.elapsed > slowest {
			slowest = failure.elapsed
		}
		if failure.err.Matches(types.TIMEOUT) {
			t.Fatalf("source port exhaustion surfaced as a client timeout: %v", failure.err)
		}
	}

	end := l2ConnectionStats(t, client)
	errorDelta := int64(0)
	for name, after := range end {
		errorDelta += after.errors - start[name].errors
	}
	if errorDelta == 0 {
		t.Fatalf("client counted no error: %+v", end)
	}

	read := as.NewPolicy()
	recovered := waitFor(l2Wait, l2Poll, func() bool {
		for _, node := range client.GetNodes() {
			if !node.IsActive() {
				return false
			}
		}
		return l2RoundSucceeds(client, write, read, 4*len(nodes))
	})
	if !recovered {
		t.Fatal("no successful round of commands after the load dropped")
	}
	for i := range 100 {
		key := l2Key(t, "f3-", i)
		if err := client.Put(write, key, as.BinMap{"v": i}); err != nil {
			t.Fatalf("put after recovery: %v", err)
		}
		if _, err := client.Get(read, key); err != nil {
			t.Fatalf("get after recovery: %v", err)
		}
	}
}

func l2SourcePortTopology(t *testing.T) (string, []l2Node) {
	t.Helper()
	return l2Profile(t, l2SourcePortBlocker, "DISCOVERY_PROXY_PORT_RANGE")
}

func l2RoundSucceeds(client *as.Client, write *as.WritePolicy, read *as.BasePolicy, count int) bool {
	for i := range count {
		key, err := as.NewKey(*namespace, l2Set, "f3-round-"+strconv.Itoa(i))
		if err != nil {
			return false
		}
		if client.Put(write, key, as.BinMap{"v": i}) != nil {
			return false
		}
		if _, err := client.Get(read, key); err != nil {
			return false
		}
	}
	return true
}

const (
	// Longer than the test, so no periodic refresh can run during it.
	l2ReseedRefreshInterval = 10 * time.Minute
	l2ReseedPoll            = 5 * time.Millisecond
	l2ThreadRefreshTimeout  = 500 * time.Millisecond
	l2SlowFirstRefresh      = 3 * time.Second
	l2CloseRefresh          = 1500 * time.Millisecond
	// A node whose tend fails this many times in a row is dropped unless a peer still lists it.
	l2TendFailuresToDrop  = 5
	l2TLSKeyCount         = 20
	l2DropThreads         = 4
	l2DropKeyCount        = 20
	l2DropSocketTimeout   = 500 * time.Millisecond
	l2DropTotalTimeout    = 1500 * time.Millisecond
	l2DropMaxRetries      = 2
	l2BreakerMaxErrorRate = 2
	l2BreakerWindow       = 4
)

// l2CountingSeedProvider returns fixed seeds and counts its calls, returns and
// closes. Call number slowCall, when set, takes slowFor, or blocks until
// unblock when slowFor is zero.
type l2CountingSeedProvider struct {
	as.SeedCandidateProviderDefaults
	seeds    []*as.Host
	slowCall int32
	slowFor  time.Duration

	calls       atomic.Int32
	returned    atomic.Int32
	closes      atomic.Int32
	release     chan struct{}
	releaseOnce sync.Once
}

func (provider *l2CountingSeedProvider) RefreshSeedCandidates(*as.SeedCandidateContext) ([]*as.Host, error) {
	defer provider.returned.Add(1)
	if provider.calls.Add(1) == provider.slowCall {
		if provider.slowFor > 0 {
			time.Sleep(provider.slowFor)
		} else {
			<-provider.releaseCh()
		}
	}
	return provider.seeds, nil
}

func (provider *l2CountingSeedProvider) NeedsPeriodicRefresh() bool { return true }

func (provider *l2CountingSeedProvider) SupportsDeadline() bool { return true }

func (provider *l2CountingSeedProvider) Close() error {
	provider.closes.Add(1)
	return nil
}

func (provider *l2CountingSeedProvider) callCount() int {
	return int(provider.calls.Load())
}

func (provider *l2CountingSeedProvider) releaseCh() chan struct{} {
	provider.releaseOnce.Do(func() { provider.release = make(chan struct{}) })
	return provider.release
}

// unblock lets a blocked slow call return. Safe to call more than once.
func (provider *l2CountingSeedProvider) unblock() {
	release := provider.releaseCh()
	select {
	case <-release:
	default:
		close(release)
	}
}

// newL2SeedProviderClient starts a client that seeds from provider, which
// returns the first node, and unblocks provider before the client closes.
func newL2SeedProviderClient(t *testing.T, host string, nodes []l2Node, provider *l2CountingSeedProvider, mode as.DiscoveryExecutionMode, refreshInterval time.Duration) (*as.Client, *as.ClientPolicy) {
	t.Helper()
	provider.seeds = []*as.Host{as.NewHost(host, nodes[0].port)}
	policy := l2PortMapPolicy(t, l2PortMapByEndpoint(host, nodes))
	policy.SeedProvider = provider
	policy.DiscoveryExecutionMode = mode
	policy.DiscoveryRefreshInterval = refreshInterval
	client := newDiscoveryClient(t, policy)
	t.Cleanup(provider.unblock)
	return client, policy
}

// waitL2RefreshInFlight waits until the provider's second call has started.
func waitL2RefreshInFlight(t *testing.T, provider *l2CountingSeedProvider) {
	t.Helper()
	if !waitFor(l2Wait, l2Poll, func() bool { return provider.callCount() == 2 }) {
		t.Fatalf("%d seed provider calls, want the second refresh in flight", provider.callCount())
	}
}

// The dns provider seeds from SRV records for the endpoint, one per listener,
// and port-map brings in the peers.
func TestL2DnsProviderSeedsThroughEndpoint(t *testing.T) {
	host, nodes := l2Topology(t)
	server := os.Getenv("DISCOVERY_DNS_SERVER")
	if server == "" {
		t.Skip("N-4 needs DISCOVERY_DNS_SERVER, the topology has no DNS server")
	}
	provider, err := as.NewDnsSeedCandidateProvider(as.DnsSeedCandidateProviderConfig{
		Names:      []string{"_aerospike._tcp." + host},
		RecordType: as.DnsRecordTypeSRV,
		Servers:    []string{server},
	})
	if err != nil {
		t.Fatal(err)
	}
	policy := l2PortMapPolicy(t, l2PortMapByEndpoint(host, nodes))
	policy.SeedProvider = provider
	client := newDiscoveryClient(t, policy)
	waitL2Cluster(t, client, l2NodeNames(nodes))
}

// Without a translator the peers' advertised addresses are unreachable, so the
// client starts holding only the seed. This is the behaviour the client has
// always had, and it is kept so existing deployments start the same way; some
// other clients fail init here instead.
func TestL2UnreachablePeersLeaveSeedOnlyClient(t *testing.T) {
	host, nodes := l2Topology(t)
	seed := nodes[0]
	client, err := as.NewClientWithPolicyAndHost(l2Policy(), as.NewHost(host, seed.port))
	if err != nil {
		t.Fatalf("client without a translator failed init with %v, want a client holding only seed %s", err, seed.name)
	}
	defer client.Close()
	if got := client.GetNodeNames(); !slices.Equal(got, []string{seed.name}) {
		t.Fatalf("nodes %v, want only seed %s", got, seed.name)
	}
}

// The nodes advertise no alternate address, so asking for one fails init
// with an error naming the flag rather than starting with no nodes.
func TestL2UseServicesAlternateWithoutAlternateFailsInit(t *testing.T) {
	host, nodes := l2Topology(t)
	seed := nodes[0]
	info, err := l2RequestInfo(host, seed.port, "service-clear-alt")
	if err != nil {
		t.Fatal(err)
	}
	if alternate := strings.TrimSpace(info["service-clear-alt"]); alternate != "" {
		t.Fatalf("node %s advertises alternate address %s, want none", seed.name, alternate)
	}

	policy := l2Policy()
	policy.UseServicesAlternate = true
	client, initErr := as.NewClientWithPolicyAndHost(policy, as.NewHost(host, seed.port))
	if initErr == nil {
		client.Close()
		t.Fatalf("client with UseServicesAlternate started with nodes %v, want init to fail", client.GetNodeNames())
	}
	if !initErr.Matches(types.INVALID_NODE_ERROR) {
		t.Fatalf("client with UseServicesAlternate failed with %v, want INVALID_NODE_ERROR", initErr)
	}
	for _, part := range []string{"UseServicesAlternate", seed.name} {
		if !strings.Contains(initErr.Error(), part) {
			t.Fatalf("init error %q does not name %s", initErr, part)
		}
	}
}

// The peer with no mapping gets no node, so its partitions have no master,
// and the miss is logged again on every tend.
func TestL2StrictMissCreatesNoNode(t *testing.T) {
	host, nodes := l2Topology(t)
	victim := nodes[len(nodes)-1]
	mapped := nodes[:len(nodes)-1]
	logs := captureDiscoveryLogs(t)

	policy := l2PortMapPolicy(t, l2PortMapByEndpoint(host, mapped))
	policy.TranslationOnMiss = as.TranslationMissStrict
	client := newDiscoveryClient(t, policy, as.NewHost(host, nodes[0].port))

	want := l2NodeNames(mapped)
	waitL2Nodes(t, client, want)
	waitL2Misses(t, client, logs, want, victim)
	assertL2MissMessage(t, logs.misses(victim.name)[0], victim, "port-map")
	assertL2MappedKeysWork(t, client, want)
}

// The seed's own advertised address has no mapping, so no seed is usable and
// init fails with the miss.
func TestL2StrictEmptyIpMapRejectsSeed(t *testing.T) {
	host, nodes := l2Topology(t)
	seed := nodes[0]
	policy := l2Policy()
	policy.IpMap = map[string]string{}
	policy.TranslationOnMiss = as.TranslationMissStrict
	client, initErr := as.NewClientWithPolicyAndHost(policy, as.NewHost(host, seed.port))
	if initErr == nil {
		client.Close()
		t.Fatalf("client seeded at %s started with nodes %v, want init to fail", seed.name, client.GetNodeNames())
	}
	if !initErr.Matches(types.TRANSLATION_MISS) {
		t.Fatalf("unmapped seed failed with %v, want TRANSLATION_MISS", initErr)
	}
	assertL2MissMessage(t, initErr.Error(), seed, "static-map")
}

func TestL2StrictSeedOnlyTranslatorDropsPeers(t *testing.T) {
	_, nodes := l2Topology(t)
	policy := l2Policy()
	policy.AddressTranslator = l2NodeOnlyTranslator{nodeName: nodes[0].name}
	policy.TranslationOnMiss = as.TranslationMissStrict
	assertL2StrictMissDropsPeers(t, policy, fmt.Sprintf("%T", l2NodeOnlyTranslator{}))
}

// In tend mode the provider runs only on its refresh interval, so the client
// re-seeds from the seeds it holds with no provider call after startup.
func TestL2ReseedOnZeroActiveNodes(t *testing.T) {
	provider := &l2CountingSeedProvider{}
	assertL2Reseeds(t, as.DiscoveryExecutionTend, provider, nil)
	if calls := provider.callCount(); calls != 1 {
		t.Fatalf("%d seed provider calls, want only the startup call", calls)
	}
}

// In thread mode a client with no nodes also wakes the refresh goroutine. The
// listeners stay down until that refresh has run, since the first tend that
// finds no nodes requests it. The re-seed still uses the seeds in hand.
func TestL2ReseedOnZeroActiveNodesInThreadMode(t *testing.T) {
	provider := &l2CountingSeedProvider{}
	assertL2Reseeds(t, as.DiscoveryExecutionThread, provider, func() {
		if !waitFor(l2Wait, l2Poll, func() bool { return provider.callCount() > 1 }) {
			t.Fatal("no seed provider refresh while the client had no nodes, want the urgent refresh")
		}
	})
}

// In thread mode the re-seed does not wait for a refresh in flight: the urgent
// refresh blocks until the test ends and the client still re-seeds in budget.
func TestL2ThreadModeReseedsWhileRefreshIsBlocked(t *testing.T) {
	provider := &l2CountingSeedProvider{slowCall: 2}
	assertL2Reseeds(t, as.DiscoveryExecutionThread, provider, func() {
		waitL2RefreshInFlight(t, provider)
	})
	if returned := provider.returned.Load(); returned != 1 {
		t.Fatalf("%d seed provider calls returned, want only the startup call while the refresh is blocked", returned)
	}
}

// assertL2Reseeds starts a client seeding from provider, disables every
// listener until the client has no nodes, runs whileListenersDown if set,
// enables them again and checks the client re-seeds within two tends plus the
// connect timeout and recovers the full partition map.
func assertL2Reseeds(t *testing.T, mode as.DiscoveryExecutionMode, provider *l2CountingSeedProvider, whileListenersDown func()) {
	t.Helper()
	host, nodes := l2Topology(t)
	client, policy := newL2SeedProviderClient(t, host, nodes, provider, mode, l2ReseedRefreshInterval)

	want := l2NodeNames(nodes)
	waitL2Cluster(t, client, want)

	for _, node := range nodes {
		disableL2Listener(t, node.proxy)
	}
	if !waitFor(l2Wait, l2Poll, func() bool { return len(client.GetNodes()) == 0 }) {
		t.Fatalf("client kept nodes %v with every listener disabled", client.GetNodeNames())
	}
	if whileListenersDown != nil {
		whileListenersDown()
	}

	reenabled := time.Now()
	for _, node := range nodes {
		enableL2Listener(t, node.proxy)
	}
	if !waitFor(l2Wait, l2ReseedPoll, func() bool { return len(client.GetNodes()) > 0 }) {
		t.Fatal("client did not re-seed")
	}
	if elapsed, budget := time.Since(reenabled), 2*policy.TendInterval+policy.Timeout; elapsed > budget {
		t.Fatalf("re-seeded %s after the listeners came back, budget %s", elapsed, budget)
	}
	waitL2Cluster(t, client, want)
}

// In thread mode a blocked refresh never holds up tend: tend keeps failing
// the node whose listener is down and refreshes it again once it is back.
func TestL2ThreadModeBlockedRefreshNeverBlocksTend(t *testing.T) {
	host, nodes := l2Topology(t)
	provider := &l2CountingSeedProvider{slowCall: 2}
	client, _ := newL2SeedProviderClient(t, host, nodes, provider, as.DiscoveryExecutionThread, l2TendInterval)
	waitL2Cluster(t, client, l2NodeNames(nodes))
	waitL2RefreshInFlight(t, provider)

	victim := assertL2NodeDegradesAndReturns(t, client, nodes, "blocked-", func(victim *as.Node) {
		if !waitFor(l2Wait, l2Poll, func() bool { return victim.TendFailures() >= l2TendFailuresToDrop }) {
			t.Fatalf("%d tend failures on %s while the refresh is blocked, want %d", victim.TendFailures(), victim.GetName(), l2TendFailuresToDrop)
		}
	})
	if !waitFor(l2Wait, l2Poll, func() bool { return victim.TendFailures() == 0 }) {
		t.Fatalf("%d tend failures on %s after its listener came back, want a successful tend", victim.TendFailures(), victim.GetName())
	}
	if calls, returned := provider.callCount(), provider.returned.Load(); calls != 2 || returned != 1 {
		t.Fatalf("%d seed provider calls and %d returned, want the second still blocked", calls, returned)
	}
}

// In thread mode a first refresh slower than the refresh timeout does not hold
// up the client: it starts from the constructor seed within the refresh
// timeout plus the connect timeout, and the late result is added after.
func TestL2ThreadModeSlowFirstRefreshStartsFromConstructorSeed(t *testing.T) {
	host, nodes := l2Topology(t)
	seed := as.NewHost(host, nodes[0].port)
	late := as.NewHost(host, nodes[1].port)
	provider := &l2CountingSeedProvider{seeds: []*as.Host{late}, slowCall: 1, slowFor: l2SlowFirstRefresh}
	policy := l2ThreadModePolicy(t, host, nodes, provider)

	began := time.Now()
	client := newDiscoveryClient(t, policy, seed)
	if elapsed, budget := time.Since(began), policy.DiscoveryRefreshTimeout+policy.Timeout; elapsed > budget {
		t.Fatalf("client built in %s, budget %s", elapsed, budget)
	}
	if returned := provider.returned.Load(); returned != 0 {
		t.Fatalf("%d seed provider calls returned before the client was built, want the first still running", returned)
	}
	if seeds := client.Cluster().GetSeeds(); len(seeds) != 1 || !seeds[0].Equals(seed) {
		t.Fatalf("seeds %v when the client was built, want only the constructor seed %v", seeds, seed)
	}
	if len(client.GetNodes()) == 0 {
		t.Fatal("client built with no node")
	}

	if !waitFor(l2Wait, l2Poll, func() bool {
		seeds := client.Cluster().GetSeeds()
		return len(seeds) == 2 && seeds[0].Equals(seed) && seeds[1].Equals(late)
	}) {
		t.Fatalf("seeds %v, want the constructor seed %v and the late result %v", client.Cluster().GetSeeds(), seed, late)
	}
	waitL2Cluster(t, client, l2NodeNames(nodes))
}

// In thread mode a first refresh slower than the refresh timeout with no
// constructor seed fails the client with SEED_DISCOVERY_FAILED within the
// refresh timeout plus the connect timeout, and the provider is closed once
// that refresh returns.
func TestL2ThreadModeSlowFirstRefreshWithoutSeedFailsClient(t *testing.T) {
	host, nodes := l2Topology(t)
	provider := &l2CountingSeedProvider{seeds: []*as.Host{as.NewHost(host, nodes[0].port)}, slowCall: 1, slowFor: l2SlowFirstRefresh}
	policy := l2ThreadModePolicy(t, host, nodes, provider)

	began := time.Now()
	client, err := as.NewClientWithPolicyAndHost(policy)
	elapsed := time.Since(began)
	if err == nil {
		client.Close()
		t.Fatal("client built with no seed and the first refresh still running")
	}
	if !err.Matches(types.SEED_DISCOVERY_FAILED) {
		t.Fatalf("error %v, want SEED_DISCOVERY_FAILED", err)
	}
	if budget := policy.DiscoveryRefreshTimeout + policy.Timeout; elapsed > budget {
		t.Fatalf("client failed after %s, budget %s", elapsed, budget)
	}
	if !waitFor(l2Wait, l2Poll, func() bool { return provider.returned.Load() == 1 && provider.closes.Load() == 1 }) {
		t.Fatalf("%d seed provider calls returned and %d closes, want the first returned and the provider closed once", provider.returned.Load(), provider.closes.Load())
	}
}

// In thread mode closing the client during a refresh returns within the
// refresh timeout. The provider is closed once, after that refresh returns,
// and is not called again.
func TestL2ThreadModeCloseDuringRefreshClosesProviderAfterItReturns(t *testing.T) {
	host, nodes := l2Topology(t)
	provider := &l2CountingSeedProvider{seeds: []*as.Host{as.NewHost(host, nodes[0].port)}, slowCall: 2, slowFor: l2CloseRefresh}
	policy := l2ThreadModePolicy(t, host, nodes, provider)
	policy.DiscoveryRefreshInterval = l2TendInterval
	client, err := as.NewClientWithPolicyAndHost(policy)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	waitL2Cluster(t, client, l2NodeNames(nodes))
	waitL2RefreshInFlight(t, provider)

	began := time.Now()
	client.Close()
	t.Logf("close took %s with a refresh in flight", time.Since(began))
	if returned, closes := provider.returned.Load(), provider.closes.Load(); returned != 1 || closes != 0 {
		t.Fatalf("%d seed provider calls returned and %d closes when close returned, want the refresh still running and no close", returned, closes)
	}

	if !waitFor(l2Wait, l2Poll, func() bool { return provider.closes.Load() == 1 }) {
		t.Fatal("seed provider not closed after the refresh in flight returned")
	}
	if returned := provider.returned.Load(); returned != 2 {
		t.Fatalf("%d seed provider calls returned when it was closed, want the refresh in flight to return first", returned)
	}
	time.Sleep(4 * policy.DiscoveryRefreshInterval)
	if calls, closes := provider.callCount(), provider.closes.Load(); calls != 2 || closes != 1 {
		t.Fatalf("%d seed provider calls and %d closes after close, want 2 and 1", calls, closes)
	}
}

// l2ThreadModePolicy runs provider in thread mode with a refresh timeout
// shorter than its slow call.
func l2ThreadModePolicy(t *testing.T, host string, nodes []l2Node, provider *l2CountingSeedProvider) *as.ClientPolicy {
	t.Helper()
	policy := l2PortMapPolicy(t, l2PortMapByEndpoint(host, nodes))
	policy.SeedProvider = provider
	policy.DiscoveryExecutionMode = as.DiscoveryExecutionThread
	policy.DiscoveryRefreshInterval = l2ReseedRefreshInterval
	policy.DiscoveryRefreshTimeout = l2ThreadRefreshTimeout
	return policy
}

// Writes with no retry show which keys the client still serves while one
// node's listener is down.
func TestL2NodeRemovedFromEndpointDegradesAndReturns(t *testing.T) {
	host, nodes := l2Topology(t)
	client := newDiscoveryClient(t, l2PortMapPolicy(t, l2PortMapByEndpoint(host, nodes)), as.NewHost(host, nodes[0].port))
	waitL2Cluster(t, client, l2NodeNames(nodes))
	assertL2NodeDegradesAndReturns(t, client, nodes, "n7-", nil)
}

// assertL2NodeDegradesAndReturns disables the last node's listener, checks
// only its keys fail and the others are served, runs whileDown if set, then
// enables it and checks every key is served again. It returns that node.
func assertL2NodeDegradesAndReturns(t *testing.T, client *as.Client, nodes []l2Node, keyPrefix string, whileDown func(*as.Node)) *as.Node {
	t.Helper()
	victim := nodes[len(nodes)-1]
	want := l2NodeNames(nodes)
	victimNode, err := client.Cluster().GetNodeByName(victim.name)
	if err != nil {
		t.Fatal(err)
	}

	masters := as.PartitionMasters(client, *namespace)
	var victimKeys, otherKeys []*as.Key
	for i := range l2KeyCount {
		key := l2Key(t, keyPrefix, i)
		master := masters[key.PartitionId()]
		if master == nil {
			t.Fatalf("partition %d of key %v has no master", key.PartitionId(), key)
		}
		if master.GetName() == victim.name {
			victimKeys = append(victimKeys, key)
		} else {
			otherKeys = append(otherKeys, key)
		}
	}
	if len(victimKeys) == 0 || len(otherKeys) == 0 {
		t.Fatalf("%d keys on %s and %d on the other nodes, want both", len(victimKeys), victim.name, len(otherKeys))
	}

	policy := as.NewWritePolicy(0, 0)
	policy.MaxRetries = 0
	policy.TotalTimeout = 2 * time.Second

	disableL2Listener(t, victim.proxy)
	if !waitFor(l2Wait, l2Poll, func() bool { return !l2Writes(client, policy, victimKeys[0]) }) {
		t.Fatalf("writes to %s still succeed with its listener disabled", victim.name)
	}
	for _, key := range victimKeys {
		if l2Writes(client, policy, key) {
			t.Fatalf("write of %v to %s succeeded with its listener disabled", key, victim.name)
		}
	}
	for _, key := range otherKeys {
		assertL2KeyWrites(t, client, policy, key, 1)
	}
	others := slices.DeleteFunc(slices.Clone(want), func(name string) bool { return name == victim.name })
	if active := l2ActiveNodeNames(client, victim.name); !slices.Equal(active, others) {
		t.Fatalf("active nodes %v besides %s, want %v", active, victim.name, others)
	}
	if whileDown != nil {
		whileDown(victimNode)
	}

	enableL2Listener(t, victim.proxy)
	if !waitFor(l2Wait, l2Poll, func() bool {
		return !slices.ContainsFunc(victimKeys, func(key *as.Key) bool { return !l2Writes(client, policy, key) })
	}) {
		t.Fatalf("writes to %s did not recover", victim.name)
	}
	waitL2Cluster(t, client, want)
	for _, key := range append(victimKeys, otherKeys...) {
		assertL2KeyWrites(t, client, policy, key, 2)
	}
	return victimNode
}

// A node that stops replying without closing its sockets costs each command
// at most its timeouts, and no command thread stays blocked.
func TestL2SilentDropTimesOutWithinBound(t *testing.T) {
	runL2SilentDrop(t, func(*as.ClientPolicy) {}, l2DropMaxRetries, func(load *l2Load, write *as.WritePolicy, held time.Time, bound time.Duration) {
		if !waitFor(l2Wait, l2Poll, func() bool { return len(load.failures(types.TIMEOUT)) >= l2DropThreads }) {
			t.Fatalf("%d timeouts after the node stopped replying, want %d, %s", len(load.failures(types.TIMEOUT)), l2DropThreads, load)
		}
		if !load.stopWithin(bound) {
			t.Fatalf("command threads still running %s after stop", bound)
		}
		failures := load.failures()
		if other := slices.DeleteFunc(slices.Clone(failures), func(failure l2Failure) bool { return failure.err.Matches(types.TIMEOUT) }); len(other) > 0 {
			t.Fatalf("command failed with %s, want TIMEOUT in every error chain: %v", other[0].codes(), other[0].err)
		}
		first := slices.MinFunc(failures, func(a, b l2Failure) int { return a.end().Compare(b.end()) })
		if wait := first.end().Sub(held); wait > bound {
			t.Fatalf("first timeout %s after the node stopped replying, bound %s", wait, bound)
		}
		slowest := slices.MaxFunc(failures, func(a, b l2Failure) int { return cmp.Compare(a.elapsed, b.elapsed) })
		if slowest.elapsed > bound {
			t.Fatalf("command took %s to time out, bound %s", slowest.elapsed, bound)
		}
	})
}

// With a low MaxErrorRate the timeouts trip the node's error-rate breaker, and
// commands it rejects fail without waiting for the socket.
// Go's breaker rejects only the attempt that finds the rate exceeded and
// retries it, so the writes run with no retry for the rejection to be the
// command's result. Java also expects later commands to fail fast, which Go's
// breaker does not do.
func TestL2SilentDropTripsErrorRateBreaker(t *testing.T) {
	lowerErrorRate := func(policy *as.ClientPolicy) {
		policy.MaxErrorRate = l2BreakerMaxErrorRate
		policy.ErrorRateWindow = l2BreakerWindow
	}
	runL2SilentDrop(t, lowerErrorRate, 0, func(load *l2Load, write *as.WritePolicy, held time.Time, bound time.Duration) {
		if !waitFor(l2Wait, l2Poll, func() bool { return len(load.failures(types.MAX_ERROR_RATE)) > 0 }) {
			t.Fatalf("no MAX_ERROR_RATE after the node stopped replying, want the breaker to trip, %s", load)
		}
		if !load.stopWithin(bound) {
			t.Fatalf("command threads still running %s after stop", bound)
		}
		rejected := load.failures(types.MAX_ERROR_RATE)
		trip := slices.MinFunc(rejected, func(a, b l2Failure) int { return a.end().Compare(b.end()) }).end()
		if wait, tripBound := trip.Sub(held), time.Duration(l2BreakerWindow+1)*l2TendInterval+bound; wait > tripBound {
			t.Fatalf("breaker tripped %s after the node stopped replying, bound %s", wait, tripBound)
		}
		slowest := slices.MaxFunc(rejected, func(a, b l2Failure) int { return cmp.Compare(a.elapsed, b.elapsed) })
		if slowest.elapsed >= write.SocketTimeout {
			t.Fatalf("rejected command took %s, want under the %s socket timeout", slowest.elapsed, write.SocketTimeout)
		}
	})
}

// runL2SilentDrop writes keys the last node masters on several threads, holds
// that node's traffic with no reply and no close, and runs check with the
// time the hold began and the bound a command may take to fail. It then
// releases the node and waits for the full cluster to serve again.
func runL2SilentDrop(t *testing.T, configure func(*as.ClientPolicy), maxRetries int, check func(load *l2Load, write *as.WritePolicy, held time.Time, bound time.Duration)) {
	t.Helper()
	host, nodes := l2Topology(t)
	victim := nodes[len(nodes)-1]
	policy := l2PortMapPolicy(t, l2PortMapByEndpoint(host, nodes))
	configure(policy)
	client := newDiscoveryClient(t, policy, as.NewHost(host, nodes[0].port))

	want := l2NodeNames(nodes)
	waitL2Cluster(t, client, want)

	masters := as.PartitionMasters(client, *namespace)
	var keys []*as.Key
	for i := 0; len(keys) < l2DropKeyCount; i++ {
		key := l2Key(t, "f4-", i)
		if master := masters[key.PartitionId()]; master != nil && master.GetName() == victim.name {
			keys = append(keys, key)
		}
	}

	write := as.NewWritePolicy(0, 0)
	write.SocketTimeout = l2DropSocketTimeout
	write.TotalTimeout = l2DropTotalTimeout
	write.MaxRetries = maxRetries
	bound := write.TotalTimeout + write.SocketTimeout

	load := startL2Load(l2DropThreads, func(thread, i int) as.Error {
		return client.Put(write, keys[(thread+i*l2DropThreads)%len(keys)], as.BinMap{"v": i})
	})
	defer load.stopWithin(bound)
	if !waitFor(l2Wait, l2Poll, func() bool { return load.successes.Load() >= l2DropThreads }) {
		t.Fatalf("writes to %s did not succeed before the hold: %v", victim.name, load.failures())
	}

	held := time.Now()
	release := holdL2Listener(t, victim.proxy)
	check(load, write, held, bound)

	release()
	if !waitFor(l2Wait, l2Poll, func() bool { return l2Writes(client, write, keys[0]) }) {
		t.Fatalf("writes to %s did not recover after the hold", victim.name)
	}
	waitL2Cluster(t, client, want)
}

// The handshake checks the certificate against the node's tls-name, not the
// endpoint hostname the client dials, and a seed named by that hostname fails.
func TestL2TLSValidatesAgainstNodeTLSName(t *testing.T) {
	host, nodes := l2Topology(t)
	if subset := os.Getenv("DISCOVERY_SUBSET"); subset != "ee" {
		t.Skip("N-6 needs DISCOVERY_SUBSET=ee, subset is " + subset)
	}
	first := nodes[0]
	if first.tlsPort == 0 {
		t.Skip("N-6 needs an ee topology with TLS listeners, DISCOVERY_TLS_ENDPOINT_PORTS is empty")
	}
	if first.tlsName == host {
		t.Fatalf("tls-name %s is the endpoint hostname", first.tlsName)
	}

	policy := l2PortMapPolicy(t, l2TLSPortMapByEndpoint(host, nodes))
	policy.TlsConfig = l2TLSConfig(t)
	client := newDiscoveryClient(t, policy, &as.Host{Name: host, TLSName: first.tlsName, Port: first.tlsPort})

	waitL2Cluster(t, client, l2NodeNames(nodes))
	endpointAddresses, err := net.LookupHost(host)
	if err != nil {
		t.Fatal(err)
	}
	byName := make(map[string]l2Node, len(nodes))
	for _, node := range nodes {
		byName[node.name] = node
	}
	for _, node := range client.GetNodes() {
		got, expected := node.GetHost(), byName[node.GetName()]
		if got.Name != host && !slices.Contains(endpointAddresses, got.Name) {
			t.Fatalf("node %s host %s is not %s %v", node.GetName(), got.Name, host, endpointAddresses)
		}
		if got.Port != expected.tlsPort || got.TLSName != expected.tlsName {
			t.Fatalf("node %s host %s, want port %d and tls-name %s", node.GetName(), got, expected.tlsPort, expected.tlsName)
		}
	}
	for i := range l2TLSKeyCount {
		assertL2KeyWrites(t, client, nil, l2Key(t, "n6-", i), i)
	}

	wrongName, err := as.NewClientWithPolicyAndHost(policy, &as.Host{Name: host, TLSName: host, Port: first.tlsPort})
	if err == nil {
		wrongName.Close()
		t.Fatalf("TLS seed validated against the endpoint hostname %s", host)
	}
	var mismatch x509.HostnameError
	if !errors.As(err, &mismatch) || mismatch.Host != host {
		t.Fatalf("TLS seed with tls-name %s failed with %v, want a certificate name mismatch", host, err)
	}
}

func assertL2MissMessage(t *testing.T, message string, peer l2Node, translator string) {
	t.Helper()
	for _, part := range []string{peer.name, peer.advertised[0], "standard", translator, "pass_through"} {
		if !strings.Contains(message, part) {
			t.Fatalf("%q not in miss warning: %s", part, message)
		}
	}
}

func assertL2StrictMissDropsPeers(t *testing.T, policy *as.ClientPolicy, translator string) {
	t.Helper()
	host, nodes := l2Topology(t)
	seed, peers := nodes[0], nodes[1:]
	logs := captureDiscoveryLogs(t)
	client := newDiscoveryClient(t, policy, as.NewHost(host, seed.port))

	want := []string{seed.name}
	waitL2Misses(t, client, logs, want, peers...)
	for _, peer := range peers {
		assertL2MissMessage(t, logs.misses(peer.name)[0], peer, translator)
	}
	assertL2SeedKeysWork(t, client, seed)
}

// assertL2MappedKeysWork checks that only mapped nodes are masters, that some
// partitions have none, and that every key, owned or not, can be written.
func assertL2MappedKeysWork(t *testing.T, client *as.Client, mapped []string) {
	t.Helper()
	masters := as.PartitionMasters(client, *namespace)
	noMaster := 0
	for _, node := range masters {
		if node == nil {
			noMaster++
		} else if !slices.Contains(mapped, node.GetName()) {
			t.Fatalf("node %s is a master, want only %v", node.GetName(), mapped)
		}
	}
	owned, missed := 0, 0
	for i := range l2KeyCount {
		key := l2Key(t, "n8-", i)
		if masters[key.PartitionId()] == nil {
			missed++
		} else {
			owned++
		}
		assertL2KeyWrites(t, client, nil, key, i)
	}
	if noMaster == 0 || owned == 0 || missed == 0 {
		t.Fatalf("%d partitions without a master, %d keys on mapped masters, %d keys on missed partitions, want all above zero", noMaster, owned, missed)
	}
}

func l2Writes(client *as.Client, policy *as.WritePolicy, key *as.Key) bool {
	return client.Put(policy, key, as.BinMap{"v": 0}) == nil
}

const l2UnresolvedAccessBlocker = "Unresolved access address needs DISCOVERY_UNRESOLVED_HOSTNAME and DISCOVERY_CONTROL_DIR (l2-proxy/run.sh --profile unresolved-access)"

// A node advertising an unresolvable alternate-access-address joins verbatim on a fixed server.
// A released server exits at startup and logs CRITICAL naming the hostname.
func TestL2UnresolvedAccessAddressJoinsOrExitsByServer(t *testing.T) {
	host, nodes := l2Profile(t, l2UnresolvedAccessBlocker, "DISCOVERY_UNRESOLVED_HOSTNAME", "DISCOVERY_CONTROL_DIR")
	controlDir := os.Getenv("DISCOVERY_CONTROL_DIR")
	hostname := os.Getenv("DISCOVERY_UNRESOLVED_HOSTNAME")
	port := nextL2ListenerPort(t)
	started := startL2NodeArgs(t, controlDir, host, nodes, "start alternate-port="+strconv.Itoa(port))
	if os.Getenv("DISCOVERY_VERBATIM_ACCESS_ADDRESS") == "1" {
		assertL2UnresolvedNodeJoins(t, controlDir, host, nodes, started, hostname, port)
		return
	}
	assertL2UnresolvedNodeExits(t, controlDir, host, nodes, started, hostname)
}

// assertL2UnresolvedNodeJoins checks the started node joins and peers list its alternate verbatim.
func assertL2UnresolvedNodeJoins(t *testing.T, controlDir, host string, nodes []l2Node, started l2StartedNode, hostname string, port int) {
	t.Helper()
	first := nodes[0]
	endpoint := net.JoinHostPort(hostname, strconv.Itoa(port))
	addL2ListenerOn(t, started.container, port, net.JoinHostPort(started.container, strconv.Itoa(l2UpstreamPort(t, first.proxy))))
	waitL2ClusterSize(t, host, nodes, len(nodes)+1)
	status := l2Control(t, controlDir, "status "+started.container)
	assertL2Unresolvable(t, status, hostname)
	if status["running"] != "true" {
		t.Fatalf("%s running %q, want true", started.container, status["running"])
	}
	info, err := l2RequestInfo(host, port, "node", "service-clear-alt")
	if err != nil {
		t.Fatal(err)
	}
	advertised := strings.TrimSpace(info["service-clear-alt"])
	peer := l2PeerName(t, host, first, "peers-clear-alt", endpoint)
	t.Logf("L2-UNRESOLVED-ADVERTISED node=%s service-clear-alt=%s listedBy=%s as=%s", info["node"], advertised, first.name, peer)
	if advertised != endpoint {
		t.Fatalf("service-clear-alt %q, want %s", advertised, endpoint)
	}
	if peer != info["node"] {
		t.Fatalf("peer listed as %q, want %s", peer, info["node"])
	}
}

// assertL2UnresolvedNodeExits checks the started node exits non-zero with a CRITICAL log naming hostname.
func assertL2UnresolvedNodeExits(t *testing.T, controlDir, host string, nodes []l2Node, started l2StartedNode, hostname string) {
	t.Helper()
	var status map[string]string
	exited := waitFor(l2Wait, l2Poll, func() bool {
		status = l2Control(t, controlDir, "status "+started.container)
		return status["running"] != "true"
	})
	if !exited {
		t.Fatalf("%s still running after %s", started.container, l2Wait)
	}
	assertL2Unresolvable(t, status, hostname)
	if status["exit-code"] == "0" {
		t.Fatalf("%s exit code %q, want non-zero", started.container, status["exit-code"])
	}
	lines := l2UnresolvedLogLines(t, status["log"], hostname)
	t.Logf("L2-UNRESOLVED-LOG %q", lines)
	if !slices.ContainsFunc(lines, func(line string) bool { return strings.Contains(line, "CRITICAL") }) {
		t.Fatalf("no CRITICAL log line names %s: %v", hostname, lines)
	}
	waitL2ClusterSize(t, host, nodes, len(nodes))
}

// assertL2Unresolvable checks the node's own lookup of hostname found no address.
func assertL2Unresolvable(t *testing.T, status map[string]string, hostname string) {
	t.Helper()
	t.Logf("L2-UNRESOLVED-LOOKUP getent hosts %s in=%s exit=%s output=[%s]",
		hostname, status["lookup-in"], status["lookup-exit"], strings.TrimSpace(status["lookup"]))
	if status["lookup-in"] == "" {
		t.Fatal("no lookup")
	}
	if status["lookup-exit"] != "2" {
		t.Fatalf("%s resolves: %s", hostname, status["lookup"])
	}
}

// l2UnresolvedLogLines returns log lines naming hostname, minus the config echo.
func l2UnresolvedLogLines(t *testing.T, log, hostname string) []string {
	t.Helper()
	body, err := os.ReadFile(log)
	if err != nil {
		t.Fatal(err)
	}
	echo := "alternate-access-address " + hostname
	var lines []string
	for _, line := range strings.Split(string(body), "\n") {
		if strings.Contains(line, hostname) && !strings.Contains(line, echo) {
			lines = append(lines, line)
		}
	}
	return lines
}
