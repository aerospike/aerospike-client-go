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
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"os"
	"regexp"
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

const (
	l3Set           = "l3-pass-through"
	l3RoutingWait   = 120 * time.Second
	l3Skip          = "Kubernetes pass-through needs a kind cluster running the Aerospike Kubernetes Operator: run the discovery-k8s workflow (DISCOVERY_KUBECONFIG is not set)"
	l3SharedSkip    = "shared-endpoint pass-through needs multiPodPerHost: true with every pod advertising one endpoint hostname (the l3, l3-nlb or l3-tls cluster of the discovery-k8s workflow)"
	l3PerNodeSkip   = "per-node pass-through needs configuredIP and multiPodPerHost: false with each kind worker labelled with its own endpoint hostname. The discovery-k8s workflow builds no such cluster"
	l3NLBPerPodSkip = "networkLoadBalancer pass-through with one pod per node needs networkLoadBalancer and multiPodPerHost: false (the l3-nlb-per-pod cluster of the discovery-k8s workflow)"
)

// Shared-endpoint: pass-through client seeded at ingress holds one node per
// pod at hostname:NodePort and owns every partition.
func TestL3PassThroughSharedEndpoint(t *testing.T) {
	skipUnlessL3(t)
	cluster := l3FindCluster(t)
	if !cluster.multiPodPerHost(t) {
		t.Skip(l3SharedSkip)
	}
	hostname := l3EndpointHostname(t)
	l3RequireSharedEndpoint(t, cluster, hostname)

	cluster.ensureSize(t, l3MinPods)
	pods := cluster.pods(t)
	if len(pods) < l3MinPods {
		t.Fatalf("%d pods, want at least %d", len(pods), l3MinPods)
	}
	expected := l3SharedAdvertised(t, cluster, hostname, pods)
	l3AssertRouted(t, pods, expected)
}

// Per-node: one pod per worker at worker-hostname:hostPort. Skips on the
// shared-endpoint cluster the workflow builds.
func TestL3PassThroughPerNode(t *testing.T) {
	skipUnlessL3(t)
	cluster := l3FindCluster(t)
	if cluster.multiPodPerHost(t) || cluster.alternateAccess(t) != l3ConfiguredIP {
		t.Skip(l3PerNodeSkip)
	}
	pods := cluster.pods(t)
	if len(pods) < l3MinPods {
		t.Fatalf("%d pods, want at least %d", len(pods), l3MinPods)
	}
	expected := l3PerNodeAdvertised(t, cluster, pods)
	l3AssertRouted(t, pods, expected)
}

// networkLoadBalancer, one pod per worker: no node label, no hostPort, each pod
// at the AerospikeCluster address and its own Service NodePort.
func TestL3PassThroughNetworkLoadBalancerPerPod(t *testing.T) {
	skipUnlessL3(t)
	cluster := l3FindCluster(t)
	if !cluster.networkLoadBalancer(t) || cluster.multiPodPerHost(t) {
		t.Skip(l3NLBPerPodSkip)
	}
	hostname := l3EndpointHostname(t)
	l3RequireSharedEndpoint(t, cluster, hostname)

	cluster.ensureSize(t, l3MinPods)
	pods := cluster.pods(t)
	expected := l3LoadBalancerPerPodAdvertised(t, cluster, hostname, pods)
	l3AssertRouted(t, pods, expected)
}

func skipUnlessL3(t *testing.T) {
	t.Helper()
	if strings.TrimSpace(os.Getenv("DISCOVERY_KUBECONFIG")) == "" {
		t.Skip(l3Skip)
	}
}

// hostname:NodePort per pod, plus the NodePorts the workflow published.
func l3SharedAdvertised(t *testing.T, cluster l3Cluster, hostname string, pods []l3Pod) map[string]string {
	t.Helper()
	expected := l3HostnameNodePorts(t, cluster, hostname, pods)
	listed := l3CSVPorts(t, "DISCOVERY_SERVICE_NODE_PORTS")
	live := make(map[int]string, len(expected))
	for pod, alt := range expected {
		live[l3ParseHost(t, alt).Port] = pod
	}
	for _, published := range listed {
		if _, ok := live[published]; !ok {
			t.Fatalf("workflow NodePort %d is not a pod Service port %v", published, live)
		}
	}
	return expected
}

// hostname:NodePort per pod, one pod per worker and no hostPort.
func l3LoadBalancerPerPodAdvertised(t *testing.T, cluster l3Cluster, hostname string, pods []l3Pod) map[string]string {
	t.Helper()
	l3AssertOnePodPerWorker(t, pods)
	port := cluster.servicePort(t)
	for _, pod := range pods {
		if got := cluster.hostPort(t, pod.name, port); got != 0 {
			t.Fatalf("pod %s hostPort for %d is %d, want none", pod.name, port, got)
		}
	}
	return l3HostnameNodePorts(t, cluster, hostname, pods)
}

func l3AssertOnePodPerWorker(t *testing.T, pods []l3Pod) {
	t.Helper()
	workers := make(map[string]string, len(pods))
	for _, pod := range pods {
		if other, dup := workers[pod.node]; dup {
			t.Fatalf("worker %s runs both %s and %s, want one pod per worker", pod.node, other, pod.name)
		}
		workers[pod.node] = pod.name
	}
}

// worker-label:hostPort per pod. One pod and one hostname per worker.
func l3PerNodeAdvertised(t *testing.T, cluster l3Cluster, pods []l3Pod) map[string]string {
	t.Helper()
	l3AssertOnePodPerWorker(t, pods)
	port := cluster.servicePort(t)
	expected := make(map[string]string, len(pods))
	labels := make(map[string]string, len(pods))
	for _, pod := range pods {
		label := l3NodeLabel(t, pod.node, l3AlternateAccessLabel)
		hostPort := cluster.hostPort(t, pod.name, port)
		t.Logf("pod %s label=%s hostPort=%d", pod, label, hostPort)
		if label == "" {
			t.Fatalf("worker %s has no configured-alternate-access-address label", pod.node)
		}
		if hostPort <= 0 {
			t.Fatalf("pod %s has no hostPort for %d", pod.name, port)
		}
		if other, dup := labels[label]; dup {
			t.Fatalf("label %s is on both %s and %s, want one hostname per worker", label, other, pod.node)
		}
		labels[label] = pod.node
		expected[pod.name] = net.JoinHostPort(label, strconv.Itoa(hostPort))
	}
	return expected
}

func l3AssertRouted(t *testing.T, pods []l3Pod, expected map[string]string) {
	t.Helper()
	logs := captureDiscoveryLogs(t)
	policy := l3Policy()
	seeds := l3Seeds(t)
	client := newDiscoveryClient(t, policy, seeds...)

	var masters []*as.Node
	if !waitFor(l3RoutingWait, 500*time.Millisecond, func() bool {
		masters = as.PartitionMasters(client, l3Namespace())
		return len(client.GetNodes()) == len(pods) && l3Unowned(client, masters) == 0 && len(l3MasterNames(masters)) == len(pods)
	}) {
		masters = as.PartitionMasters(client, l3Namespace())
		t.Fatalf("after %s: nodes=%d want %d, unowned=%d, owners=%v",
			l3RoutingWait, len(client.GetNodes()), len(pods), l3Unowned(client, masters), l3MasterNames(masters))
	}

	l3AssertNodesMatchPods(t, client, seeds, pods, expected)
	l3AssertEachNodeServes(t, client, masters)
	l3AssertNoCollisions(t, logs)
}

func l3AssertRoutedTo(t *testing.T, cluster *as.Cluster, write *as.WritePolicy, read *as.BasePolicy, key *as.Key, want *as.Node) {
	t.Helper()
	wpart, err := as.PartitionForWrite(cluster, &write.BasePolicy, key)
	if err != nil {
		t.Fatal(err)
	}
	got, err := wpart.GetNodeWrite(cluster)
	if err != nil || got != want {
		t.Fatalf("write of %v routes to %v (%v), want %s", key, got, err, want.GetName())
	}
	rpart, err := as.PartitionForRead(cluster, read, key)
	if err != nil {
		t.Fatal(err)
	}
	got, err = rpart.GetNodeRead(cluster)
	if err != nil || got != want {
		t.Fatalf("read of %v routes to %v (%v), want %s", key, got, err, want.GetName())
	}
}

func l3AssertReachableAt(t *testing.T, name, advertised string) {
	t.Helper()
	client := newDiscoveryClient(t, l3Policy(), l3ParseHost(t, advertised))
	node, err := client.Cluster().GetNodeByName(name)
	if err != nil {
		t.Fatalf("second client seeded at %s did not find %s: %v", advertised, name, err)
	}
	l3AssertHostIs(t, advertised, node.GetHost())
	if !node.IsActive() {
		t.Fatalf("%s at %s is not active", name, advertised)
	}
}

// Fails if a pod was left with no address of its own.
func l3AssertNoCollisions(t *testing.T, logs *discoveryLogCapture) {
	t.Helper()
	if got := logs.containing(l2CollisionMarker); len(got) > 0 {
		t.Fatalf("pass-through collided: %v", got)
	}
}

func l3ParseHost(t *testing.T, advertised string) *as.Host {
	t.Helper()
	hosts, err := as.NewHosts(advertised)
	if err != nil || len(hosts) != 1 {
		t.Fatalf("advertised %q: %v %v", advertised, hosts, err)
	}
	return hosts[0]
}

func l3KeyForPartition(t *testing.T, ns, user string, partition int) *as.Key {
	t.Helper()
	digest := make([]byte, 20)
	digest[0] = byte(partition)
	digest[1] = byte(partition >> 8)
	key, err := as.NewKeyWithDigest(ns, l3Set, user, digest)
	if err != nil {
		t.Fatal(err)
	}
	if key.PartitionId() != partition {
		t.Fatalf("key digest maps to partition %d, want %d", key.PartitionId(), partition)
	}
	return key
}

const (
	l3ScaleSet            = "l3-scale"
	l3LoadThreads         = 4
	l3LoadKeys            = 1000
	l3QuietTendIntervals  = 5
	l3ScaleNoKubeconfig   = "Kubernetes scale needs a kind cluster running the Aerospike Kubernetes Operator: run test/discovery/run_l3.sh or the discovery-k8s workflow (DISCOVERY_KUBECONFIG is not set)"
	l3ScaleSharedEndpoint = "Kubernetes scale needs every pod advertising one endpoint hostname: configuredIP with multiPodPerHost: true, or networkLoadBalancer (run_l3.sh default profile, or the discovery-k8s workflow)"
	l3ScaleNLB            = "needs alternateAccess networkLoadBalancer (the l3-nlb or l3-nlb-per-pod cluster of the discovery-k8s workflow)"
	l3NodeMark            = "l3-discovery-mark"
)

// Shared-endpoint cluster plus extra Services, restored on cleanup.
type l3Scale struct {
	cluster       l3Cluster
	foundSize     int
	hostname      string
	pinnedService string
	heldService   string
}

func l3RequireScaleCluster(t *testing.T) *l3Scale {
	t.Helper()
	if strings.TrimSpace(os.Getenv("DISCOVERY_KUBECONFIG")) == "" {
		t.Skip(l3ScaleNoKubeconfig)
	}
	cluster := l3FindCluster(t)
	if !cluster.networkLoadBalancer(t) && !cluster.multiPodPerHost(t) {
		t.Fatal(l3ScaleSharedEndpoint)
	}
	hostname := l3EndpointHostname(t)
	l3RequireSharedEndpoint(t, cluster, hostname)
	state := &l3Scale{cluster: cluster, foundSize: cluster.size(t), hostname: hostname}
	t.Cleanup(func() { state.restore(t) })
	return state
}

func (state *l3Scale) restore(t *testing.T) {
	t.Helper()
	if state.heldService != "" {
		state.cluster.deleteService(t, state.heldService)
		state.heldService = ""
	}
	if state.pinnedService != "" {
		state.cluster.deleteService(t, state.pinnedService)
		t.Logf("L3-PINNED-DELETED service=%s", state.pinnedService)
		state.pinnedService = ""
	}
	if state.cluster.size(t) != state.foundSize || len(state.cluster.pods(t)) != state.foundSize {
		state.cluster.scale(t, state.foundSize)
	}
}

// Scales to at least want pods, restored on cleanup, and returns the size.
func (state *l3Scale) sizeAtLeast(t *testing.T, want int) int {
	t.Helper()
	if state.foundSize < want {
		state.cluster.scale(t, want)
	}
	return state.cluster.size(t)
}

// Under load, the removed pod leaves the node list and partition map.
// Errors and retries stay flat for 5 tend intervals while commands succeed.
func TestL3ScaleDownRemovesNodeWithoutRetryStorm(t *testing.T) {
	state := l3RequireScaleCluster(t)
	cluster := state.cluster
	size := state.sizeAtLeast(t, l3MinPods)
	pods := cluster.pods(t)
	removed := l3HighestOrdinal(t, pods)
	policy := l3Policy()
	client := newDiscoveryClient(t, policy, l3Seeds(t)...)
	l3AwaitRouting(t, "scale-down-before", client, size)

	victim := l3NodeOf(t, client, removed)
	if victim == nil {
		t.Fatalf("No node for %s", removed)
	}
	victimName := victim.GetName()
	t.Logf("L3-SCALE-DOWN-VICTIM node=%s pod=%s", victimName, removed)

	load := newL3Load(client)
	t.Cleanup(func() { load.close(t) })
	if !waitFor(l3RoutingWait, 10*time.Millisecond, func() bool { return load.succeeded.Load() > 0 }) {
		t.Fatal("Load did not start")
	}

	failedBefore := load.failed.Load()
	start := time.Now()
	cluster.scale(t, size-1)

	ns := l3Namespace()
	var masters []*as.Node
	gone := waitFor(l3RoutingWait, 50*time.Millisecond, func() bool {
		masters = as.PartitionMasters(client, ns)
		return !l3HasNodeName(client, victimName) && !as.PartitionContains(client, ns, victimName) &&
			len(client.GetNodes()) == size-1 && l3Unowned(client, masters) == 0
	})
	transition := time.Since(start)
	masters = as.PartitionMasters(client, ns)
	t.Logf("L3-SCALE-DOWN-TRANSITION node=%s pod=%s transitionMs=%d failedCommands=%d succeededCommands=%d lastError=%s nodes=%v owners=%v",
		victimName, removed.name, transition.Milliseconds(), load.failed.Load()-failedBefore, load.succeeded.Load(),
		load.lastError(), client.GetNodeNames(), l3MasterNames(masters))
	if !gone {
		t.Fatalf("%s still in the node list or partition map, or a partition unowned, %s after the scale down: nodes=%v",
			victimName, l3RoutingWait, client.GetNodeNames())
	}

	remaining := l3PodNameSet(cluster.pods(t))
	for _, node := range client.GetNodes() {
		if !node.IsActive() {
			t.Fatalf("%s is not active", node.GetName())
		}
		pod, ok := l3PodOf(t, cluster.pods(t), node)
		if !ok {
			t.Fatalf("%s is no remaining pod", node.GetName())
		}
		if _, ok := remaining[pod.name]; !ok {
			t.Fatalf("%s not in %v", pod.name, remaining)
		}
	}
	if _, ok := l3MasterNames(masters)[victimName]; ok {
		t.Fatalf("owners still include %s", victimName)
	}

	errors, retries := as.ClusterCommandCounts(client)
	failed := load.failed.Load()
	succeeded := load.succeeded.Load()
	window := time.Duration(l3QuietTendIntervals) * policy.TendInterval
	grew := waitFor(window, 50*time.Millisecond, func() bool {
		gotErrors, gotRetries := as.ClusterCommandCounts(client)
		return gotErrors != errors || gotRetries != retries || load.failed.Load() != failed
	})
	gotErrors, gotRetries := as.ClusterCommandCounts(client)
	t.Logf("L3-SCALE-DOWN-QUIET windowMs=%d errors=%d->%d retries=%d->%d failed=%d->%d succeeded=%d->%d lastError=%s",
		window.Milliseconds(), errors, gotErrors, retries, gotRetries, failed, load.failed.Load(),
		succeeded, load.succeeded.Load(), load.lastError())
	if grew {
		t.Fatalf("Errors, retries or failed commands grew after %s left", victimName)
	}
	if load.succeeded.Load() <= succeeded {
		t.Fatalf("No command succeeded after %s left", victimName)
	}
	load.close(t)
	remainingPods := cluster.pods(t)
	l3AssertNodesMatchPods(t, client, l3Seeds(t), remainingPods, l3HostnameNodePorts(t, cluster, state.hostname, remainingPods))
	l3AssertEachNodeServes(t, client, as.PartitionMasters(client, ns))
}

// Pod Service NodePort survives reschedule, a new one is allocated on recreate,
// and a pinned seed Service keeps its port and reaches every node.
func TestL3NodePortsStableAcrossPodRescheduleAndRecreate(t *testing.T) {
	state := l3RequireScaleCluster(t)
	cluster := state.cluster
	size := state.sizeAtLeast(t, l3MinPods)
	port := cluster.servicePort(t)
	pods := cluster.pods(t)
	first := pods[0]
	for _, pod := range pods {
		if l3Ordinal(t, pod.name) < l3Ordinal(t, first.name) {
			first = pod
		}
	}
	if l3Ordinal(t, first.name) != 0 {
		t.Fatalf("%s ordinal %d, want 0", first.name, l3Ordinal(t, first.name))
	}

	lo, hi := cluster.nodePortRange(t)
	allocated := l3AllocatedNodePorts(t)
	pinned := 0
	for p := hi; p >= lo && pinned == 0; p-- {
		if _, used := allocated[p]; !used {
			pinned = p
		}
	}
	if pinned <= 0 {
		t.Fatalf("No free NodePort in %d-%d", lo, hi)
	}

	service := cluster.name + "-pinned-seed"
	state.pinnedService = service
	cluster.createPodNodePortService(t, service, first.name, port, pinned)
	t.Logf("L3-PINNED service=%s pod=%s nodePort=%d range=%d-%d allocated=%d",
		service, first.name, pinned, lo, hi, len(allocated))
	if got := cluster.nodePort(t, service, port); got != pinned {
		t.Fatalf("pinned Service NodePort %d, want %d", got, pinned)
	}
	l3AssertPinnedSeed(t, state, "created", service, port, pinned, size)

	podUID := cluster.uid(t, "pod", first.name)
	serviceUID := cluster.uid(t, "service", first.name)
	nodePort := cluster.nodePort(t, first.name, port)
	cluster.deletePod(t, first.name)
	name := first.name
	rescheduled := waitFor(l3ScaleTimeout, 2*time.Second, func() bool {
		uid := cluster.uid(t, "pod", name)
		if uid == "" || uid == podUID {
			return false
		}
		for _, pod := range cluster.pods(t) {
			if pod.name == name {
				return pod.phase == "Running"
			}
		}
		return false
	})
	if !rescheduled {
		t.Fatalf("%s not Running again within %s", name, l3ScaleTimeout)
	}
	cluster.scale(t, size)
	t.Logf("L3-POD-RESCHEDULED pod=%s podUid=%s->%s serviceUid=%s->%s nodePort=%d->%d",
		name, podUID, cluster.uid(t, "pod", name), serviceUID, cluster.uid(t, "service", name),
		nodePort, cluster.nodePort(t, name, port))
	if got := cluster.uid(t, "service", name); got != serviceUID {
		t.Fatalf("%s Service UID %s, want %s", name, got, serviceUID)
	}
	if got := cluster.nodePort(t, name, port); got != nodePort {
		t.Fatalf("%s Service NodePort %d, want %d", name, got, nodePort)
	}
	if got := cluster.nodePort(t, service, port); got != pinned {
		t.Fatalf("pinned Service NodePort %d, want %d", got, pinned)
	}
	l3AssertPinnedSeed(t, state, "rescheduled", service, port, pinned, size)

	last := l3HighestOrdinal(t, cluster.pods(t))
	lastUID := cluster.uid(t, "service", last.name)
	lastNodePort := cluster.nodePort(t, last.name, port)
	cluster.scale(t, size-1)
	lastName := last.name
	if !waitFor(l3ScaleTimeout, time.Second, func() bool { return cluster.uid(t, "service", lastName) == "" }) {
		t.Fatalf("%s Service not deleted within %s", lastName, l3ScaleTimeout)
	}

	held := cluster.name + "-held-node-port"
	state.heldService = held
	cluster.createPodNodePortService(t, held, last.name, port, lastNodePort)
	cluster.scale(t, size)
	recreatedUID := cluster.uid(t, "service", last.name)
	recreatedNodePort := cluster.nodePort(t, last.name, port)
	cluster.deleteService(t, held)
	state.heldService = ""
	t.Logf("L3-POD-RECREATED pod=%s serviceUid=%s->(deleted)->%s oldNodePort=%d newNodePort=%d",
		last.name, lastUID, recreatedUID, lastNodePort, recreatedNodePort)
	if recreatedUID == "" {
		t.Fatalf("%s has no Service after it was recreated", last.name)
	}
	if recreatedUID == lastUID {
		t.Fatalf("%s Service not recreated", last.name)
	}
	if recreatedNodePort <= 0 {
		t.Fatalf("%s has no Service NodePort for %d", last.name, port)
	}
	if recreatedNodePort == lastNodePort {
		t.Fatalf("%s recreated Service kept NodePort %d", last.name, lastNodePort)
	}
	if got := cluster.nodePort(t, service, port); got != pinned {
		t.Fatalf("pinned Service NodePort %d, want %d", got, pinned)
	}
	l3AssertPinnedSeed(t, state, "recreated", service, port, pinned, size)
}

// networkLoadBalancer: the pod its StatefulSet recreates advertises the same
// address and Service NodePort, and the client seeded once routes every
// partition again.
func TestL3AdvertisedAddressSurvivesPodReschedule(t *testing.T) {
	state := l3RequireScaleCluster(t)
	cluster := state.cluster
	if !cluster.networkLoadBalancer(t) {
		t.Skip("Pod reschedule " + l3ScaleNLB)
	}
	size := state.sizeAtLeast(t, l3MinPods)
	port := cluster.servicePort(t)
	victim := l3HighestOrdinal(t, cluster.pods(t))
	podUID := cluster.uid(t, "pod", victim.name)
	nodePort := cluster.nodePort(t, victim.name, port)
	if nodePort <= 0 {
		t.Fatalf("%s has no Service NodePort for %d", victim.name, port)
	}
	want := net.JoinHostPort(state.hostname, strconv.Itoa(nodePort))
	client := newDiscoveryClient(t, l3Policy(), l3Seeds(t)...)
	l3AwaitRouting(t, "reschedule-before", client, size)
	before := l3NodeOf(t, client, victim)
	if before == nil {
		t.Fatalf("No node for %s", victim)
	}
	if got := l3Info(t, before, "service-clear-alt"); got != want {
		t.Fatalf("%s advertised alternate address %q before the reschedule, want %s", victim.name, got, want)
	}

	cluster.deletePod(t, victim.name)
	pod := cluster.awaitReplaced(t, victim.name, podUID)
	node := l3AwaitNodeOf(t, client, pod)
	l3AwaitRouting(t, "reschedule-after", client, size)

	advertised := l3Info(t, node, "service-clear-alt")
	after := cluster.nodePort(t, pod.name, port)
	host := node.GetHost()
	t.Logf("L3-RESCHEDULED pod=%s podUid=%s->%s worker=%s->%s ip=%s->%s node=%s->%s alternate=%s serviceNodePort=%d->%d clientHost=%s",
		pod.name, podUID, cluster.uid(t, "pod", pod.name), victim.node, pod.node, victim.ip, pod.ip,
		before.GetName(), node.GetName(), advertised, nodePort, after, net.JoinHostPort(host.Name, strconv.Itoa(host.Port)))
	if after != nodePort {
		t.Fatalf("%s Service NodePort %d after the reschedule, want %d", pod.name, after, nodePort)
	}
	if advertised != want {
		t.Fatalf("%s (%s) advertised alternate address %q after the reschedule, want %s",
			node.GetName(), pod.name, advertised, want)
	}
	l3AssertHostIs(t, want, host)
	l3AssertEachNodeServes(t, client, as.PartitionMasters(client, l3Namespace()))
}

// networkLoadBalancer: a pod on a Node deleted and registered again, so without
// the labels set through the API, advertises the AerospikeCluster address with
// its Service NodePort, and the client seeded once routes every partition.
// kind does not register a deleted Node again; reregister-kind-nodes.sh does.
func TestL3PodOnRecreatedNodeAdvertisesClusterAddress(t *testing.T) {
	state := l3RequireScaleCluster(t)
	cluster := state.cluster
	if !cluster.networkLoadBalancer(t) {
		t.Skip("Recreated Node " + l3ScaleNLB)
	}
	size := state.sizeAtLeast(t, l3MinPods)
	port := cluster.servicePort(t)
	// Deleting the Node the endpoint resolves to takes the seed and every pod
	// with their work directories, which the operator does not recover from.
	victim, ok := l3AwayFromEndpoint(t, state.hostname, cluster.pods(t))
	if !ok {
		t.Skip("Recreated Node needs a pod on a worker " + state.hostname +
			" does not resolve to (the l3-nlb-per-pod cluster of the discovery-k8s workflow)")
	}
	worker := victim.node
	podUID := cluster.uid(t, "pod", victim.name)
	l3LabelNode(t, worker, l3NodeMark, "set-through-api")
	if got := l3NodeLabel(t, worker, l3NodeMark); got != "set-through-api" {
		t.Fatalf("%s %s %q, want set-through-api", worker, l3NodeMark, got)
	}
	client := newDiscoveryClient(t, l3Policy(), l3Seeds(t)...)
	l3AwaitRouting(t, "node-before", client, size)

	cluster.recreateNode(t, worker, victim.name)
	pod := cluster.awaitReplaced(t, victim.name, podUID)
	if !waitFor(l3ScaleTimeout, 2*time.Second, func() bool { return len(cluster.readyPods(t)) == size }) {
		t.Fatalf("Not every pod Ready within %s: %v", l3ScaleTimeout, cluster.pods(t))
	}
	node := l3AwaitNodeOf(t, client, pod)
	l3AwaitRouting(t, "node-after", client, size)

	nodePort := cluster.nodePort(t, pod.name, port)
	advertised := l3Info(t, node, "service-clear-alt")
	mark := l3NodeLabel(t, worker, l3NodeMark)
	label := l3NodeLabel(t, worker, l3AlternateAccessLabel)
	t.Logf("L3-NODE-RECREATED worker=%s mark=%s label=%s pod=%s podUid=%s->%s podWorker=%s node=%s alternate=%s serviceNodePort=%d",
		worker, mark, label, pod.name, podUID, cluster.uid(t, "pod", pod.name), pod.node, node.GetName(), advertised, nodePort)
	if pod.node != worker {
		t.Fatalf("%s runs on %s, want the recreated %s", pod.name, pod.node, worker)
	}
	if mark != "" {
		t.Fatalf("%s %s %q after it registered again, want none", worker, l3NodeMark, mark)
	}
	if label != "" {
		t.Fatalf("%s %s %q, want none", worker, l3AlternateAccessLabel, label)
	}
	if nodePort <= 0 {
		t.Fatalf("%s has no Service NodePort for %d", pod.name, port)
	}
	want := net.JoinHostPort(state.hostname, strconv.Itoa(nodePort))
	if advertised != want {
		t.Fatalf("%s (%s) advertised alternate address %q, want %s", node.GetName(), pod.name, advertised, want)
	}
	l3AssertHostIs(t, want, node.GetHost())
	l3AssertEachNodeServes(t, client, as.PartitionMasters(client, l3Namespace()))
}

// Highest-ordinal pod on a worker that is not the control plane and that
// hostname does not resolve to.
func l3AwayFromEndpoint(t *testing.T, hostname string, pods []l3Pod) (l3Pod, bool) {
	t.Helper()
	endpoint := l3Lookup(t, hostname)
	var away []l3Pod
	for _, pod := range pods {
		if !slices.Contains(endpoint, l3NodeAddress(t, pod.node)) && !l3ControlPlane(t, pod.node) {
			away = append(away, pod)
		}
	}
	if len(away) == 0 {
		return l3Pod{}, false
	}
	return l3HighestOrdinal(t, away), true
}

// The node held before the pod was replaced stays for a few tends while its
// connections fail, so info errors are expected until the new one answers.
func l3AwaitNodeOf(t *testing.T, client *as.Client, pod l3Pod) *as.Node {
	t.Helper()
	var found *as.Node
	if !waitFor(l3RoutingWait, 500*time.Millisecond, func() bool {
		for _, node := range client.GetNodes() {
			info, err := node.RequestInfo(as.NewInfoPolicy(), "service-clear-std")
			if err == nil && l3HasAddress(t, info["service-clear-std"], pod.ip) {
				found = node
				return true
			}
		}
		return false
	}) {
		t.Fatalf("No node answers from %s within %s: %v", pod, l3RoutingWait, client.GetNodeNames())
	}
	return found
}

func l3Info(t *testing.T, node *as.Node, name string) string {
	t.Helper()
	info, err := node.RequestInfo(as.NewInfoPolicy(), name)
	if err != nil {
		t.Fatalf("info %s %s: %v", node.GetName(), name, err)
	}
	return info[name]
}

func l3AssertPinnedSeed(t *testing.T, state *l3Scale, step, service string, port, pinned, size int) {
	t.Helper()
	seed := as.NewHost(state.hostname, pinned)
	if !waitFor(l3RoutingWait, 500*time.Millisecond, func() bool {
		return state.cluster.readyEndpoints(t, service) > 0
	}) {
		t.Fatalf("%s has no ready endpoint within %s", service, l3RoutingWait)
	}
	client := l3Connect(t, l3Policy(), seed)
	l3AwaitRouting(t, "pinned-"+step, client, size)
	pods := state.cluster.pods(t)
	for _, node := range client.GetNodes() {
		pod, ok := l3PodOf(t, pods, node)
		if !ok {
			t.Fatalf("%s is no pod in %v", node.GetName(), pods)
		}
		advertised := l3Info(t, node, "service-clear-alt")
		nodePort := state.cluster.nodePort(t, pod.name, port)
		host := node.GetHost()
		t.Logf("L3-PINNED-NODE step=%s node=%s pod=%s alternate=%s serviceNodePort=%d pinned=%d clientHost=%s",
			step, node.GetName(), pod.name, advertised, nodePort, pinned, net.JoinHostPort(host.Name, strconv.Itoa(host.Port)))
		want := net.JoinHostPort(state.hostname, strconv.Itoa(nodePort))
		if advertised != want {
			t.Fatalf("%s (%s) advertised alternate address %q, want %s", node.GetName(), pod.name, advertised, want)
		}
		if nodePort == pinned {
			t.Fatalf("%s advertises the pinned NodePort of %s", pod.name, service)
		}
		if !l3HostIn(t, []*as.Host{seed}, host) {
			l3AssertHostIs(t, advertised, host)
		}
	}
	l3AssertEachNodeServes(t, client, as.PartitionMasters(client, l3Namespace()))
}

func l3Connect(t *testing.T, policy *as.ClientPolicy, seed *as.Host) *as.Client {
	t.Helper()
	var last as.Error
	var client *as.Client
	ok := waitFor(l3RoutingWait, time.Second, func() bool {
		c, err := as.NewClientWithPolicyAndHost(policy, seed)
		if err == nil {
			client = c
			return true
		}
		if err.Matches(types.TIMEOUT, types.NETWORK_ERROR, types.SERVER_NOT_AVAILABLE, types.INVALID_NODE_ERROR, types.MAX_RETRIES_EXCEEDED) {
			last = err
			return false
		}
		t.Fatalf("connect %s:%d: %v", seed.Name, seed.Port, err)
		return false
	})
	if !ok || client == nil {
		t.Fatalf("seed %s:%d: %v", seed.Name, seed.Port, last)
	}
	t.Cleanup(client.Close)
	return client
}

func l3AwaitRouting(t *testing.T, step string, client *as.Client, size int) {
	t.Helper()
	ns := l3Namespace()
	var masters []*as.Node
	routed := waitFor(l3RoutingWait, 50*time.Millisecond, func() bool {
		masters = as.PartitionMasters(client, ns)
		return len(client.GetNodes()) == size && l3Unowned(client, masters) == 0 && len(l3MasterNames(masters)) == size
	})
	masters = as.PartitionMasters(client, ns)
	t.Logf("L3-ROUTING step=%s nodes=%v unowned=%d owners=%v",
		step, client.GetNodeNames(), l3Unowned(client, masters), l3MasterNames(masters))
	if !routed {
		t.Fatalf("Client did not hold %d nodes owning every partition within %s: %v",
			size, l3RoutingWait, client.GetNodeNames())
	}
}

func l3HasAddress(t *testing.T, access, ip string) bool {
	t.Helper()
	for _, host := range l3ServiceHosts(t, access) {
		if host.Name == ip {
			return true
		}
	}
	return false
}

func l3PodOf(t *testing.T, pods []l3Pod, node *as.Node) (l3Pod, bool) {
	t.Helper()
	access := l3Info(t, node, "service-clear-std")
	for _, pod := range pods {
		if l3HasAddress(t, access, pod.ip) {
			return pod, true
		}
	}
	return l3Pod{}, false
}

func l3NodeOf(t *testing.T, client *as.Client, pod l3Pod) *as.Node {
	t.Helper()
	for _, node := range client.GetNodes() {
		if l3HasAddress(t, l3Info(t, node, "service-clear-std"), pod.ip) {
			return node
		}
	}
	return nil
}

func l3HasNodeName(client *as.Client, name string) bool {
	for _, n := range client.GetNodeNames() {
		if n == name {
			return true
		}
	}
	return false
}

func l3PodNameSet(pods []l3Pod) map[string]struct{} {
	names := make(map[string]struct{}, len(pods))
	for _, pod := range pods {
		names[pod.name] = struct{}{}
	}
	return names
}

func l3HighestOrdinal(t *testing.T, pods []l3Pod) l3Pod {
	t.Helper()
	last := pods[0]
	for _, pod := range pods {
		if l3Ordinal(t, pod.name) > l3Ordinal(t, last.name) {
			last = pod
		}
	}
	return last
}

type l3Load struct {
	succeeded atomic.Int64
	failed    atomic.Int64
	err       atomic.Value
	stop      atomic.Bool
	wg        sync.WaitGroup
}

func newL3Load(client *as.Client) *l3Load {
	load := &l3Load{}
	ns := l3Namespace()
	for thread := 0; thread < l3LoadThreads; thread++ {
		load.wg.Add(1)
		go func(thread int) {
			defer load.wg.Done()
			for i := 0; !load.stop.Load(); i++ {
				// Get reads the key the previous Put wrote: the client counts a miss as a transaction error.
				key, err := as.NewKey(ns, l3ScaleSet, fmt.Sprintf("load-%d", (thread+(i/2)*l3LoadThreads)%l3LoadKeys))
				if err != nil {
					load.failed.Add(1)
					load.err.Store(err.Error())
					continue
				}
				var cmdErr as.Error
				if i%2 == 0 {
					cmdErr = client.Put(nil, key, as.BinMap{"v": i})
				} else {
					_, cmdErr = client.Get(nil, key)
					if cmdErr != nil && cmdErr.Matches(types.KEY_NOT_FOUND_ERROR) {
						cmdErr = nil
					}
				}
				if cmdErr != nil {
					load.failed.Add(1)
					load.err.Store(cmdErr.Error())
					continue
				}
				load.succeeded.Add(1)
			}
		}(thread)
	}
	return load
}

func (load *l3Load) lastError() string {
	if v, ok := load.err.Load().(string); ok {
		return v
	}
	return ""
}

func (load *l3Load) close(t *testing.T) {
	t.Helper()
	if load.stop.Swap(true) {
		return
	}
	done := make(chan struct{})
	go func() {
		load.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(l3RoutingWait):
		t.Errorf("load threads did not stop within %s", l3RoutingWait)
	}
}

const (
	l3TlsNoKubeconfig = "Kubernetes TLS name needs a kind cluster running the Aerospike Kubernetes Operator: run test/discovery/run_l3.sh or the discovery-k8s workflow (DISCOVERY_KUBECONFIG is not set)"
	l3TlsProfile      = "Kubernetes TLS name needs DISCOVERY_TLS_CA_FILE and DISCOVERY_TLS_NAME, set once .github/discovery/enable-l3-tls.sh serves TLS on the AerospikeCluster (run_l3.sh L3_PROFILE=tls, or the discovery-k8s workflow)"
)

var l3TlsPeer = regexp.MustCompile(`\[([0-9A-Fa-f]+),([^,\[\]]*),\[((?:[^\[\]]|\[[^\[\]]*\])*)\]\]`)

// Shared cert SAN is the cluster tls-name, not the endpoint hostname.
// Seed with that tls-name succeeds. Hostname as tls-name fails the handshake.
func TestL3TlsSharedCertificateCarriesTlsNameAndClientValidatesAgainstIt(t *testing.T) {
	l3RequireTlsCluster(t)
	cluster := l3FindCluster(t)
	endpoint := l3EndpointHostname(t)
	tlsName := strings.TrimSpace(os.Getenv("DISCOVERY_TLS_NAME"))
	if got := cluster.get(t, ".spec.aerospikeConfig.network.service['tls-name']"); got != tlsName {
		t.Fatalf("AerospikeCluster tls-name %q, want %s", got, tlsName)
	}
	if cluster.get(t, ".spec.aerospikeNetworkPolicy.alternateAccess") !=
		cluster.get(t, ".spec.aerospikeNetworkPolicy.tlsAlternateAccess") {
		t.Fatalf("tlsAlternateAccess %q, want alternateAccess %q",
			cluster.get(t, ".spec.aerospikeNetworkPolicy.tlsAlternateAccess"),
			cluster.get(t, ".spec.aerospikeNetworkPolicy.alternateAccess"))
	}

	nlb := cluster.networkLoadBalancer(t)
	tlsAddress := l3RequireTlsAddress(t, cluster, endpoint)
	t.Logf("L3-TLS-ADDRESSES alternateAccess=%s clear=%s tls=%s", cluster.alternateAccess(t), endpoint, tlsAddress)

	cluster.ensureSize(t, l3MinPods)
	l3AssertTlsCertificate(t, cluster, tlsName, endpoint)

	tlsPort := l3Atoi(t, "tls-port", cluster.get(t, ".spec.aerospikeConfig.network.service['tls-port']"))
	port := cluster.servicePort(t)
	pods := cluster.pods(t)
	if len(pods) < l3MinPods {
		t.Fatalf("%d pods, want at least %d", len(pods), l3MinPods)
	}
	podsByIP := make(map[string]l3Pod, len(pods))
	expected := make(map[string]string, len(pods))
	expectedClear := make(map[string]string, len(pods))
	for _, pod := range pods {
		nodePort := cluster.nodePort(t, pod.name, tlsPort)
		clearNodePort := cluster.nodePort(t, pod.name, port)
		t.Logf("L3-TLS-POD %s tlsServiceNodePort=%d serviceNodePort=%d", pod, nodePort, clearNodePort)
		if nodePort <= 0 {
			t.Fatalf("pod %s has no Service NodePort for %d", pod.name, tlsPort)
		}
		if clearNodePort <= 0 {
			t.Fatalf("pod %s has no Service NodePort for %d", pod.name, port)
		}
		podsByIP[pod.ip] = pod
		expected[pod.name] = net.JoinHostPort(tlsAddress, strconv.Itoa(nodePort))
		expectedClear[pod.name] = net.JoinHostPort(endpoint, strconv.Itoa(clearNodePort))
	}

	policy := l3TlsPolicy(t)
	seedPort := cluster.nodePort(t, pods[0].name, tlsPort)
	seed := &as.Host{Name: tlsAddress, TLSName: tlsName, Port: seedPort}
	captureDiscoveryLogs(t)
	client := newDiscoveryClient(t, policy, seed)

	var masters []*as.Node
	if !waitFor(l3RoutingWait, 500*time.Millisecond, func() bool {
		masters = as.PartitionMasters(client, l3Namespace())
		return len(client.GetNodes()) == len(pods) && l3Unowned(client, masters) == 0 && len(l3MasterNames(masters)) == len(pods)
	}) {
		masters = as.PartitionMasters(client, l3Namespace())
		t.Fatalf("Client seeded at %s:%d did not hold %d nodes owning every partition within %s: nodes=%d unowned=%d owners=%v",
			seed.Name, seed.Port, len(pods), l3RoutingWait, len(client.GetNodes()), l3Unowned(client, masters), l3MasterNames(masters))
	}

	nodeNames := map[string]struct{}{}
	advertisedPeers := map[string]struct{}{}
	matched := map[string]struct{}{}
	for _, node := range client.GetNodes() {
		nodeNames[node.GetName()] = struct{}{}
	}
	for _, node := range client.GetNodes() {
		info, err := node.RequestInfo(as.NewInfoPolicy(), "service-tls-std", "service-tls-alt", "peers-tls-alt", "service-clear-alt")
		if err != nil {
			t.Fatalf("info %s: %v", node.GetName(), err)
		}
		pod, ok := l3PodByAccess(t, podsByIP, info["service-tls-std"])
		if !ok {
			t.Fatalf("node %s TLS access %q matches no pod IP %v", node.GetName(), info["service-tls-std"], l3PodIPs(pods))
		}
		if _, dup := matched[pod.name]; dup {
			t.Fatalf("pod %s matched twice", pod.name)
		}
		matched[pod.name] = struct{}{}
		peers := l3ParseTlsPeers(info["peers-tls-alt"])
		t.Logf("L3-TLS-NAME pod=%s node=%s tlsAlternate=%s expected=%s clearAlternate=%s expectedClear=%s clientTlsName=%s peersTlsAlt=%s",
			pod.name, node.GetName(), info["service-tls-alt"], expected[pod.name], info["service-clear-alt"],
			expectedClear[pod.name], node.GetHost().TLSName, info["peers-tls-alt"])
		if info["service-tls-alt"] != expected[pod.name] {
			t.Fatalf("pod %s TLS alternate address %q, want %s", pod.name, info["service-tls-alt"], expected[pod.name])
		}
		if nlb && info["service-clear-alt"] != expectedClear[pod.name] {
			t.Fatalf("pod %s clear alternate address %q, want %s", pod.name, info["service-clear-alt"], expectedClear[pod.name])
		}
		if node.GetHost().TLSName != tlsName {
			t.Fatalf("node %s client tls-name %q, want %s", node.GetName(), node.GetHost().TLSName, tlsName)
		}
		if len(peers) != len(pods)-1 {
			t.Fatalf("pod %s peers %s count %d, want %d", pod.name, info["peers-tls-alt"], len(peers), len(pods)-1)
		}
		for _, peer := range peers {
			if peer.tlsName != tlsName {
				t.Fatalf("pod %s tls-name for peer %s is %q, want %s", pod.name, peer.node, peer.tlsName, tlsName)
			}
			if _, ok := nodeNames[peer.node]; !ok {
				t.Fatalf("pod %s advertises unknown peer %s, nodes %v", pod.name, peer.node, l3NameSet(nodeNames))
			}
			advertisedPeers[peer.node] = struct{}{}
		}
	}
	if len(matched) != len(expected) {
		t.Fatalf("matched pods %v, want %v", l3NameSet(matched), l3NameSet(expectedKeys(expected)))
	}
	if !l3SameNames(nodeNames, advertisedPeers) {
		t.Fatalf("Nodes advertised as peers %v, want %v", l3NameSet(advertisedPeers), l3NameSet(nodeNames))
	}
	l3AssertEachNodeServes(t, client, masters)

	wrong := &as.Host{Name: tlsAddress, TLSName: tlsAddress, Port: seedPort}
	bad, err := as.NewClientWithPolicyAndHost(policy, wrong)
	if err == nil {
		bad.Close()
		t.Fatalf("TLS handshake with %s tls-name %s accepted a certificate that names only %s; nodes=%v",
			wrong.Name, wrong.TLSName, tlsName, bad.GetNodeNames())
	}
	var mismatch x509.HostnameError
	if !errors.As(err, &mismatch) || mismatch.Host != tlsAddress {
		t.Fatalf("TLS seed with tls-name %s failed with %v, want a certificate name mismatch", tlsAddress, err)
	}
	t.Logf("L3-TLS-FQDN-REJECTED seed=%s:%d tls-name=%s error=%v", wrong.Name, wrong.Port, wrong.TLSName, err)
}

func l3RequireTlsCluster(t *testing.T) {
	t.Helper()
	if strings.TrimSpace(os.Getenv("DISCOVERY_KUBECONFIG")) == "" {
		t.Skip(l3TlsNoKubeconfig)
	}
	if strings.TrimSpace(os.Getenv("DISCOVERY_TLS_CA_FILE")) == "" || strings.TrimSpace(os.Getenv("DISCOVERY_TLS_NAME")) == "" {
		t.Fatal(l3TlsProfile)
	}
}

// Address every pod advertises as its TLS alternate: the endpoint under
// configuredIP; under networkLoadBalancer loadBalancerTLSAlternateAccessAddress,
// which is DISCOVERY_TLS_ENDPOINT_HOSTNAME when set and may differ from the clear one.
func l3RequireTlsAddress(t *testing.T, cluster l3Cluster, endpoint string) string {
	t.Helper()
	if !cluster.networkLoadBalancer(t) {
		return endpoint
	}
	l3RequireSharedEndpoint(t, cluster, endpoint)
	want := endpoint
	if tlsEndpoint := strings.TrimSpace(os.Getenv("DISCOVERY_TLS_ENDPOINT_HOSTNAME")); tlsEndpoint != "" {
		want = tlsEndpoint
	}
	if got := cluster.loadBalancerTLSAddress(t); got != want {
		t.Fatalf("loadBalancerTLSAlternateAccessAddress %q, want %s", got, want)
	}
	return want
}

func l3TlsPolicy(t *testing.T) *as.ClientPolicy {
	t.Helper()
	policy := l3Policy()
	policy.TlsConfig = l3TlsConfig(t)
	return policy
}

func l3TlsConfig(t *testing.T) *tls.Config {
	t.Helper()
	path := strings.TrimSpace(os.Getenv("DISCOVERY_TLS_CA_FILE"))
	pemBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pemBytes) {
		t.Fatalf("no certificate in %s", path)
	}
	return &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
}

func l3AssertTlsCertificate(t *testing.T, cluster l3Cluster, tlsName, endpoint string) {
	t.Helper()
	certFile := cluster.get(t, `.spec.aerospikeConfig.network.tls[?(@.name=="`+tlsName+`")]['cert-file']`)
	index := strings.LastIndex(certFile, "/")
	if index <= 0 {
		t.Fatalf("cert-file %q", certFile)
	}
	dir := certFile[:index]
	secret := cluster.get(t, `.spec.storage.volumes[?(@.aerospike.path=="`+dir+`")].source.secret.secretName`)
	if secret == "" {
		t.Fatalf("No secret volume at %s", dir)
	}
	block, rest := pem.Decode(cluster.secretData(t, secret, certFile[index+1:]))
	if block == nil {
		t.Fatalf("secret %s key %s is not PEM", secret, certFile[index+1:])
	}
	_ = rest
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	sans := make([]string, 0, len(cert.DNSNames)+len(cert.IPAddresses))
	for _, name := range cert.DNSNames {
		sans = append(sans, "dns:"+name)
	}
	for _, ip := range cert.IPAddresses {
		sans = append(sans, "ip:"+ip.String())
	}
	t.Logf("L3-TLS-CERT secret=%s/%s key=%s subject=%s sans=%v dnsNames=%v endpoint=%s",
		cluster.namespace, secret, certFile[index+1:], cert.Subject, sans, cert.DNSNames, endpoint)
	if !slices.Equal(cert.DNSNames, []string{tlsName}) {
		t.Fatalf("dNSName SANs %v, want [%s]", cert.DNSNames, tlsName)
	}
	for _, name := range cert.DNSNames {
		if strings.EqualFold(name, endpoint) {
			t.Fatalf("SAN dns:%s names the endpoint %s", name, endpoint)
		}
	}
	for _, ip := range cert.IPAddresses {
		if strings.EqualFold(ip.String(), endpoint) {
			t.Fatalf("SAN ip:%s names the endpoint %s", ip, endpoint)
		}
	}
}

type l3TlsPeerName struct {
	node    string
	tlsName string
}

func l3ParseTlsPeers(reply string) []l3TlsPeerName {
	var peers []l3TlsPeerName
	for _, match := range l3TlsPeer.FindAllStringSubmatch(reply, -1) {
		peers = append(peers, l3TlsPeerName{node: match[1], tlsName: match[2]})
	}
	return peers
}

func l3NameSet(names map[string]struct{}) []string {
	out := make([]string, 0, len(names))
	for name := range names {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

func expectedKeys(expected map[string]string) map[string]struct{} {
	names := make(map[string]struct{}, len(expected))
	for name := range expected {
		names[name] = struct{}{}
	}
	return names
}

func l3SameNames(a, b map[string]struct{}) bool {
	if len(a) != len(b) {
		return false
	}
	for name := range a {
		if _, ok := b[name]; !ok {
			return false
		}
	}
	return true
}
