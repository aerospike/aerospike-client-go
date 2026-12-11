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
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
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

// Common helpers.

// newDiscoveryClient closes the client when the test ends.
func newDiscoveryClient(t *testing.T, policy *as.ClientPolicy, seeds ...*as.Host) *as.Client {
	t.Helper()
	client, err := as.NewClientWithPolicyAndHost(policy, seeds...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}

func waitFor(timeout, poll time.Duration, ok func() bool) bool {
	deadline := time.Now().Add(timeout)
	for !ok() {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(poll)
	}
	return true
}

// discoveryLogCapture records every client log line and prints it unless -debug already does.
type discoveryLogCapture struct {
	forward interface{ Printf(string, ...any) }

	mu    sync.Mutex
	lines []string
}

func (capture *discoveryLogCapture) Printf(format string, v ...any) {
	capture.mu.Lock()
	capture.lines = append(capture.lines, fmt.Sprintf(format, v...))
	capture.mu.Unlock()
	if capture.forward != nil {
		capture.forward.Printf(format, v...)
	}
}

// containing returns captured lines that include every part.
func (capture *discoveryLogCapture) containing(parts ...string) []string {
	capture.mu.Lock()
	defer capture.mu.Unlock()
	var matched []string
	for _, line := range capture.lines {
		ok := true
		for _, part := range parts {
			if !strings.Contains(line, part) {
				ok = false
				break
			}
		}
		if ok {
			matched = append(matched, line)
		}
	}
	return matched
}

// misses returns the strict translation miss warnings for node.
func (capture *discoveryLogCapture) misses(node string) []string {
	return capture.containing("has no mapping for node " + node + " ")
}

// collisions returns the translation-collision warnings for node.
func (capture *discoveryLogCapture) collisions(node string) []string {
	return capture.containing("left node " + node + l2CollisionMarker)
}

// captureDiscoveryLogs records client log lines for the test and prints them.
func captureDiscoveryLogs(t *testing.T) *discoveryLogCapture {
	t.Helper()
	capture := &discoveryLogCapture{}
	if !*debug {
		capture.forward = log.New(os.Stdout, "", log.LstdFlags)
	}
	t.Cleanup(as.CaptureClientLogs(capture))
	return capture
}

// L2 helpers.

const (
	l2TendInterval     = 250 * time.Millisecond
	l2Wait             = 30 * time.Second
	l2Poll             = 100 * time.Millisecond
	l2DialTimeout      = 2 * time.Second
	l2Set              = "l2"
	l2KeyCount         = 300
	l2MissKeyCount     = 200
	l2MissRetries      = 3
	l2CollisionRetries = 3
	l2CollisionMarker  = " with no address of its own: "
	l2TLSProxySuffix   = "-tls"
	l2HoldToxic        = "hold"
)

var (
	l2PeerPattern     = regexp.MustCompile(`\[([0-9A-Fa-f]+),([^,\[\]]*),\[`)
	l2PeerFullPattern = regexp.MustCompile(`\[([0-9A-Fa-f]+),([^,\[\]]*),\[((?:[^\[\]]|\[[^\]]*\])*)\]\]`)
)

type l2Node struct {
	proxy      string
	port       int
	name       string
	advertised []string

	// Set only when the topology has TLS listeners.
	tlsPort       int
	tlsName       string
	tlsAdvertised []string
}

// l2EmptyTranslator maps no address.
type l2EmptyTranslator struct {
	as.AddressTranslatorDefaults
}

func (l2EmptyTranslator) Translate(as.Endpoint) (as.Host, bool) {
	return as.Host{}, false
}

// l2NodeOnlyTranslator keeps the advertised address of one node and maps no other.
type l2NodeOnlyTranslator struct {
	as.AddressTranslatorDefaults
	nodeName string
}

func (translator l2NodeOnlyTranslator) Translate(endpoint as.Endpoint) (as.Host, bool) {
	if endpoint.NodeName != translator.nodeName {
		return as.Host{}, false
	}
	return as.Host{Name: endpoint.Host, Port: endpoint.Port}, true
}

// l2Failure is one command that failed under l2Load.
type l2Failure struct {
	start   time.Time
	elapsed time.Duration
	err     as.Error
}

// codes returns the result codes down the error chain, outermost first.
func (failure l2Failure) codes() string {
	var codes []string
	for err := error(failure.err); err != nil; err = errors.Unwrap(err) {
		if aerospikeErr, ok := err.(*as.AerospikeError); ok {
			codes = append(codes, aerospikeErr.ResultCode.String())
		}
	}
	return strings.Join(codes, ">")
}

func (failure l2Failure) end() time.Time {
	return failure.start.Add(failure.elapsed)
}

// l2Load runs a command in a loop on several goroutines until stopped.
type l2Load struct {
	stop      chan struct{}
	stopOnce  sync.Once
	done      sync.WaitGroup
	successes atomic.Int64

	mu     sync.Mutex
	failed []l2Failure
}

func startL2Load(threads int, command func(thread, i int) as.Error) *l2Load {
	load := &l2Load{stop: make(chan struct{})}
	for thread := range threads {
		load.done.Add(1)
		go func() {
			defer load.done.Done()
			for i := 0; ; i++ {
				select {
				case <-load.stop:
					return
				default:
				}
				start := time.Now()
				err := command(thread, i)
				if err == nil {
					load.successes.Add(1)
					continue
				}
				failure := l2Failure{start: start, elapsed: time.Since(start), err: err}
				load.mu.Lock()
				load.failed = append(load.failed, failure)
				load.mu.Unlock()
			}
		}()
	}
	return load
}

// stopWithin stops the load and reports whether every goroutine returned within bound.
func (load *l2Load) stopWithin(bound time.Duration) bool {
	load.stopOnce.Do(func() { close(load.stop) })
	finished := make(chan struct{})
	go func() {
		load.done.Wait()
		close(finished)
	}()
	select {
	case <-finished:
		return true
	case <-time.After(bound):
		return false
	}
}

func (load *l2Load) String() string {
	chains := map[string]int{}
	for _, failure := range load.failures() {
		chains[failure.codes()]++
	}
	return fmt.Sprintf("%d successes, failures by error chain %v", load.successes.Load(), chains)
}

// failures returns the failures with any of codes down their error chain, or
// all of them if none is given.
func (load *l2Load) failures(codes ...types.ResultCode) []l2Failure {
	load.mu.Lock()
	defer load.mu.Unlock()
	if len(codes) == 0 {
		return slices.Clone(load.failed)
	}
	var failures []l2Failure
	for _, failure := range load.failed {
		if failure.err.Matches(codes...) {
			failures = append(failures, failure)
		}
	}
	return failures
}

var (
	l2Once  sync.Once
	l2Host  string
	l2Nodes []l2Node
	l2Err   error
)

func skipUnlessL2(t *testing.T) {
	t.Helper()
	if strings.TrimSpace(os.Getenv("DISCOVERY_ENDPOINT_HOSTNAME")) == "" {
		t.Skip("set DISCOVERY_ENDPOINT_HOSTNAME to run L2 topology tests")
	}
	if subset := os.Getenv("DISCOVERY_SUBSET"); subset != "" && subset != "ce" && subset != "ee" {
		t.Skip("L2 tests need DISCOVERY_SUBSET=ce or ee, got " + subset)
	}
}

func skipUnlessL2Default(t *testing.T) {
	t.Helper()
	skipUnlessL2(t)
	if shape := os.Getenv("DISCOVERY_TLS_CERT_SHAPE"); shape != "" && shape != "san-only" {
		t.Skip("L2 default-profile tests, DISCOVERY_TLS_CERT_SHAPE is " + shape)
	}
	for _, name := range []string{
		"DISCOVERY_REACHABLE_NODE",
		"DISCOVERY_PASS_THROUGH_BRANCH",
		"DISCOVERY_PORT_MAP_RANGE",
		"DISCOVERY_CLIENT_NETWORK_MTU",
		"DISCOVERY_PROXY_PORT_RANGE",
		"DISCOVERY_IDLE_RESET",
		"DISCOVERY_UNRESOLVED_HOSTNAME",
	} {
		if os.Getenv(name) != "" {
			t.Skip("L2 default-profile tests, " + name + " is set")
		}
	}
}

func l2Topology(t *testing.T) (string, []l2Node) {
	t.Helper()
	skipUnlessL2Default(t)
	return l2Discover(t)
}

// l2Profile discovers the live topology when every required DISCOVERY_* variable is set.
func l2Profile(t *testing.T, reason string, required ...string) (string, []l2Node) {
	t.Helper()
	skipUnlessL2(t)
	for _, name := range required {
		if os.Getenv(name) == "" {
			t.Skip(reason)
		}
	}
	return l2Discover(t)
}

func l2Discover(t *testing.T) (string, []l2Node) {
	t.Helper()
	skipUnlessL2(t)
	l2Once.Do(func() {
		l2Host = strings.TrimSpace(os.Getenv("DISCOVERY_ENDPOINT_HOSTNAME"))
		l2Nodes, l2Err = discoverL2Nodes(l2Host)
	})
	if l2Err != nil {
		t.Fatal(l2Err)
	}
	return l2Host, l2Nodes
}

func discoverL2Nodes(host string) ([]l2Node, error) {
	ports, err := l2Ports("DISCOVERY_ENDPOINT_PORTS")
	if err != nil {
		return nil, err
	}
	if len(ports) == 0 {
		return nil, errors.New("DISCOVERY_ENDPOINT_PORTS is not set")
	}
	tlsPorts, err := l2Ports("DISCOVERY_TLS_ENDPOINT_PORTS")
	if err != nil {
		return nil, err
	}
	rawContainers := os.Getenv("AEROSPIKE_CONTAINER_NAMES")
	if rawContainers == "" {
		return nil, errors.New("AEROSPIKE_CONTAINER_NAMES is not set")
	}
	if containers := strings.Split(rawContainers, ","); len(containers) != len(ports) {
		return nil, fmt.Errorf("DISCOVERY_ENDPOINT_PORTS %v vs AEROSPIKE_CONTAINER_NAMES %v", ports, containers)
	}
	proxyPorts, err := l2ProxyPorts()
	if err != nil {
		return nil, err
	}
	proxies := make(map[int]string, len(proxyPorts))
	for proxy, port := range proxyPorts {
		proxies[port] = proxy
	}
	withTLS := len(tlsPorts) > 0
	commands := []string{"node", "service-clear-std"}
	if withTLS {
		commands = append(commands, "service-tls-std", "peers-tls-std")
	}
	nodes := make([]l2Node, 0, len(ports))
	tlsNames := make(map[string]string)
	for _, port := range ports {
		proxy, found := proxies[port]
		if !found {
			return nil, fmt.Errorf("DISCOVERY_PROXY_MAP has no proxy for listener %d", port)
		}
		info, err := l2RequestInfo(host, port, commands...)
		if err != nil {
			return nil, fmt.Errorf("info %s:%d: %w", host, port, err)
		}
		name := strings.TrimSpace(info["node"])
		if name == "" {
			return nil, fmt.Errorf("no node name from listener %d", port)
		}
		advertised, err := l2Advertised(info["service-clear-std"])
		if err != nil {
			return nil, fmt.Errorf("node %s service-clear-std: %w", name, err)
		}
		if len(advertised) == 0 {
			return nil, fmt.Errorf("node %s advertises no clear address", name)
		}
		reachable := os.Getenv("DISCOVERY_REACHABLE_NODE")
		if proxy != reachable {
			for _, endpoint := range advertised {
				if l2Reachable(endpoint) {
					return nil, fmt.Errorf("node %s advertised address %s is reachable from the client", name, endpoint)
				}
			}
		}
		node := l2Node{proxy: proxy, port: port, name: name, advertised: advertised}
		if withTLS {
			if node.tlsPort, found = proxyPorts[proxy+l2TLSProxySuffix]; !found {
				return nil, fmt.Errorf("DISCOVERY_PROXY_MAP has no TLS proxy %s%s", proxy, l2TLSProxySuffix)
			}
			if !slices.Contains(tlsPorts, node.tlsPort) {
				return nil, fmt.Errorf("TLS proxy %s%s listens on %d, not in DISCOVERY_TLS_ENDPOINT_PORTS %v", proxy, l2TLSProxySuffix, node.tlsPort, tlsPorts)
			}
			if node.tlsAdvertised, err = l2Advertised(info["service-tls-std"]); err != nil {
				return nil, fmt.Errorf("node %s service-tls-std: %w", name, err)
			}
			if len(node.tlsAdvertised) == 0 {
				return nil, fmt.Errorf("node %s advertises no TLS address", name)
			}
			maps.Copy(tlsNames, l2PeerTLSNames(info["peers-tls-std"]))
		}
		nodes = append(nodes, node)
	}
	if withTLS {
		for i := range nodes {
			if nodes[i].tlsName = tlsNames[nodes[i].name]; nodes[i].tlsName == "" {
				return nil, fmt.Errorf("no peer lists a tls-name for node %s", nodes[i].name)
			}
		}
	}
	return nodes, nil
}

// l2PeerTLSNames reads the tls-name of each peer in a peers-tls-std reply,
// gen,port,[[node,tls-name,[address,...]],...]. A node does not list itself.
func l2PeerTLSNames(reply string) map[string]string {
	names := make(map[string]string)
	for _, match := range l2PeerPattern.FindAllStringSubmatch(reply, -1) {
		if match[2] != "" {
			names[match[1]] = match[2]
		}
	}
	return names
}

// l2ProxyPorts parses DISCOVERY_PROXY_MAP, a list of Toxiproxy proxy
// name:listener port pairs, into listener ports by proxy name.
func l2ProxyPorts() (map[string]int, error) {
	proxies := make(map[string]int)
	for _, entry := range strings.Split(os.Getenv("DISCOVERY_PROXY_MAP"), ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		index := strings.LastIndexByte(entry, ':')
		if index <= 0 {
			return nil, fmt.Errorf("DISCOVERY_PROXY_MAP entry %q is not name:port", entry)
		}
		port, err := strconv.Atoi(entry[index+1:])
		if err != nil {
			return nil, fmt.Errorf("DISCOVERY_PROXY_MAP entry %q: %w", entry, err)
		}
		proxies[entry[:index]] = port
	}
	if len(proxies) == 0 {
		return nil, errors.New("DISCOVERY_PROXY_MAP is not set")
	}
	return proxies, nil
}

// l2Ports parses a comma-separated port list from the named variable. Unset is empty.
func l2Ports(name string) ([]int, error) {
	var ports []int
	for _, part := range strings.Split(os.Getenv(name), ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		port, err := strconv.Atoi(part)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		ports = append(ports, port)
	}
	return ports, nil
}

func l2RequestInfo(host string, port int, commands ...string) (map[string]string, error) {
	policy := as.NewClientPolicy()
	policy.Timeout = time.Second
	conn, err := as.NewConnection(policy, as.NewHost(host, port))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return conn.RequestInfo(commands...)
}

func l2Advertised(reply string) ([]string, error) {
	var advertised []string
	for _, part := range strings.Split(reply, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		hosts, err := as.NewHosts(part)
		if err != nil {
			return nil, err
		}
		for _, host := range hosts {
			advertised = append(advertised, host.String())
		}
	}
	return advertised, nil
}

func l2PortMapByEndpoint(host string, nodes []l2Node) map[string]string {
	return l2ListenerPortMap(host, nodes, func(node l2Node) (int, []string) { return node.port, node.advertised })
}

func l2TLSPortMapByEndpoint(host string, nodes []l2Node) map[string]string {
	return l2ListenerPortMap(host, nodes, func(node l2Node) (int, []string) { return node.tlsPort, node.tlsAdvertised })
}

// l2ListenerPortMap maps each advertised address of a node to its listener on host.
func l2ListenerPortMap(host string, nodes []l2Node, listenerOf func(l2Node) (int, []string)) map[string]string {
	portMap := make(map[string]string, len(nodes))
	for _, node := range nodes {
		port, advertised := listenerOf(node)
		listener := net.JoinHostPort(host, strconv.Itoa(port))
		for _, address := range advertised {
			portMap[address] = listener
		}
	}
	return portMap
}

// l2TLSConfig trusts only the server CA in AEROSPIKE_CA_CERT.
func l2TLSConfig(t *testing.T) *tls.Config {
	t.Helper()
	path := os.Getenv("AEROSPIKE_CA_CERT")
	if path == "" {
		t.Fatal("AEROSPIKE_CA_CERT is not set")
	}
	pem, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		t.Fatalf("no certificate in %s", path)
	}
	return &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
}

func l2NodeNames(nodes []l2Node) []string {
	names := make([]string, 0, len(nodes))
	for _, node := range nodes {
		names = append(names, node.name)
	}
	slices.Sort(names)
	return names
}

func l2Policy() *as.ClientPolicy {
	policy := as.NewClientPolicy()
	policy.TendInterval = l2TendInterval
	policy.Timeout = time.Second
	return policy
}

func l2PortMapPolicy(t *testing.T, portMap map[string]string) *as.ClientPolicy {
	t.Helper()
	translator, err := as.NewPortMapAddressTranslator(portMap)
	if err != nil {
		t.Fatal(err)
	}
	policy := l2Policy()
	policy.AddressTranslator = translator
	return policy
}

// disableL2Listener enables the listener again when the test ends.
func disableL2Listener(t *testing.T, proxy string) {
	t.Helper()
	if err := setL2Listener(proxy, false); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := setL2Listener(proxy, true); err != nil {
			t.Error(err)
		}
	})
}

func enableL2Listener(t *testing.T, proxy string) {
	t.Helper()
	if err := setL2Listener(proxy, true); err != nil {
		t.Fatal(err)
	}
}

func setL2Listener(proxy string, enabled bool) error {
	return l2Toxiproxy(http.MethodPost, "/proxies/"+proxy, fmt.Sprintf(`{"enabled":%t}`, enabled), http.StatusOK)
}

// holdL2Listener stops the node's replies without closing its connections, and
// returns the release, which also runs when the test ends.
func holdL2Listener(t *testing.T, proxy string) (release func()) {
	t.Helper()
	toxic := fmt.Sprintf(`{"name":%q,"type":"timeout","stream":"upstream","toxicity":1.0,"attributes":{"timeout":0}}`, l2HoldToxic)
	if err := l2Toxiproxy(http.MethodPost, "/proxies/"+proxy+"/toxics", toxic, http.StatusOK); err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	release = func() {
		once.Do(func() {
			if err := l2Toxiproxy(http.MethodDelete, "/proxies/"+proxy+"/toxics/"+l2HoldToxic, "", http.StatusNoContent); err != nil {
				t.Error(err)
			}
		})
	}
	t.Cleanup(release)
	return release
}

// nextL2ListenerPort returns the first free port above every Toxiproxy listener.
func nextL2ListenerPort(t *testing.T) int {
	t.Helper()
	port := 0
	for _, listener := range l2ToxiproxyProxies(t) {
		if _, listenPort, err := net.SplitHostPort(listener.Listen); err == nil {
			if used, err := strconv.Atoi(listenPort); err == nil {
				port = max(port, used)
			}
		}
	}
	return port + 1
}

// addL2ListenerOn creates a Toxiproxy listener named proxy on port, removes it
// when the test ends and returns its port.
func addL2ListenerOn(t *testing.T, proxy string, port int, upstream string) int {
	t.Helper()
	listener := fmt.Sprintf(`{"name":%q,"listen":"0.0.0.0:%d","upstream":%q,"enabled":true}`, proxy, port, upstream)
	if err := l2Toxiproxy(http.MethodPost, "/proxies", listener, http.StatusCreated); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := l2Toxiproxy(http.MethodDelete, "/proxies/"+proxy, "", http.StatusNoContent); err != nil {
			t.Error(err)
		}
	})
	return port
}

func addL2Toxic(t *testing.T, proxy, name, kind, stream string, toxicity float64, attributes string) {
	t.Helper()
	body := fmt.Sprintf(`{"name":%q,"type":%q,"stream":%q,"toxicity":%g,"attributes":%s}`, name, kind, stream, toxicity, attributes)
	if err := l2Toxiproxy(http.MethodPost, "/proxies/"+proxy+"/toxics", body, http.StatusOK); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := l2Toxiproxy(http.MethodDelete, "/proxies/"+proxy+"/toxics/"+name, "", http.StatusNoContent); err != nil {
			t.Error(err)
		}
	})
}

// l2UpstreamPort returns the node port a Toxiproxy listener forwards to.
func l2UpstreamPort(t *testing.T, proxy string) int {
	t.Helper()
	listener, ok := l2ToxiproxyProxies(t)[proxy]
	if !ok {
		t.Fatalf("toxiproxy has no listener %s", proxy)
	}
	_, upstreamPort, err := net.SplitHostPort(listener.Upstream)
	if err != nil {
		t.Fatalf("listener %s upstream %q: %v", proxy, listener.Upstream, err)
	}
	port, err := strconv.Atoi(upstreamPort)
	if err != nil {
		t.Fatalf("listener %s upstream %q: %v", proxy, listener.Upstream, err)
	}
	return port
}

type l2ToxiproxyListener struct {
	Listen   string `json:"listen"`
	Upstream string `json:"upstream"`
}

func l2ToxiproxyProxies(t *testing.T) map[string]l2ToxiproxyListener {
	t.Helper()
	reply, err := l2ToxiproxyReply(http.MethodGet, "/proxies", "", http.StatusOK)
	if err != nil {
		t.Fatal(err)
	}
	var proxies map[string]l2ToxiproxyListener
	if err := json.Unmarshal(reply, &proxies); err != nil {
		t.Fatalf("toxiproxy proxies %s: %v", reply, err)
	}
	return proxies
}

func l2Toxiproxy(method, path, body string, want int) error {
	_, err := l2ToxiproxyReply(method, path, body, want)
	return err
}

func l2ToxiproxyReply(method, path, body string, want int) ([]byte, error) {
	toxiproxy := strings.TrimRight(os.Getenv("TOXIPROXY_URL"), "/")
	if toxiproxy == "" {
		return nil, errors.New("TOXIPROXY_URL is not set")
	}
	request, err := http.NewRequest(method, toxiproxy+path, strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	request.Header.Set("Content-Type", "application/json")
	httpClient := http.Client{Timeout: 10 * time.Second}
	response, err := httpClient.Do(request)
	if err != nil {
		return nil, fmt.Errorf("toxiproxy %s %s: %w", method, path, err)
	}
	defer response.Body.Close()
	reply, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, fmt.Errorf("toxiproxy %s %s: %w", method, path, err)
	}
	if response.StatusCode != want {
		return nil, fmt.Errorf("toxiproxy %s %s: status %d %s", method, path, response.StatusCode, reply)
	}
	return reply, nil
}

type l2StartedNode struct {
	container string
	address   string
}

// startL2NodeArgs asks the host to run command, which starts a node, and stops
// the node when the test ends, waiting until the cluster is back to nodes.
func startL2NodeArgs(t *testing.T, controlDir, host string, nodes []l2Node, command string) l2StartedNode {
	t.Helper()
	started := startL2Extra(t, controlDir, command)
	t.Cleanup(func() {
		l2Control(t, controlDir, "stop "+started.container)
		waitL2ClusterStable(t, host, nodes)
	})
	return started
}

// startL2Extra asks the host to start a node. The caller stops it. Address is
// empty when the node exits at startup.
func startL2Extra(t *testing.T, controlDir, command string) l2StartedNode {
	t.Helper()
	ack := l2Control(t, controlDir, command)
	started := l2StartedNode{container: ack["container"], address: ack["address"]}
	if started.container == "" {
		t.Fatalf("start acknowledgement %v has no container", ack)
	}
	return started
}

func stopL2Extras(t *testing.T, controlDir, host string, nodes []l2Node, extras []l2StartedNode) {
	t.Helper()
	t.Cleanup(func() {
		for i := len(extras) - 1; i >= 0; i-- {
			l2Control(t, controlDir, "stop "+extras[i].container)
		}
		if len(extras) > 0 {
			waitL2ClusterStable(t, host, nodes)
		}
	})
}

// l2Control writes command to controlDir as <id>.request and returns the host's
// <id>.ack, one key=value per line.
func l2Control(t *testing.T, controlDir, command string) map[string]string {
	t.Helper()
	id := strconv.FormatInt(time.Now().UnixNano(), 36)
	pending := filepath.Join(controlDir, id+".tmp")
	if err := os.WriteFile(pending, []byte(command+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(pending, filepath.Join(controlDir, id+".request")); err != nil {
		t.Fatal(err)
	}
	ackPath := filepath.Join(controlDir, id+".ack")
	var reply []byte
	if !waitFor(l2Wait, l2Poll, func() bool {
		var err error
		reply, err = os.ReadFile(ackPath)
		return err == nil
	}) {
		t.Fatalf("no acknowledgement for %q in %s", command, controlDir)
	}
	if err := os.Remove(ackPath); err != nil {
		t.Error(err)
	}
	ack := make(map[string]string)
	for _, line := range strings.Split(string(reply), "\n") {
		if key, value, ok := strings.Cut(strings.TrimSpace(line), "="); ok && key != "" {
			ack[key] = value
		}
	}
	if failure, ok := ack["error"]; ok {
		t.Fatalf("%q failed: %s", command, failure)
	}
	return ack
}

// waitL2ClusterStable waits until every node reports the same stable cluster of len(nodes).
func waitL2ClusterStable(t *testing.T, host string, nodes []l2Node) {
	t.Helper()
	waitL2ClusterSize(t, host, nodes, len(nodes))
}

func waitL2ClusterSize(t *testing.T, host string, nodes []l2Node, size int) {
	t.Helper()
	command := fmt.Sprintf("cluster-stable:size=%d;ignore-migrations=false", size)
	var keys []string
	if !waitFor(l2Wait, l2Poll, func() bool {
		keys = keys[:0]
		for _, node := range nodes {
			info, err := l2RequestInfo(host, node.port, command)
			if err != nil {
				keys = append(keys, err.Error())
				continue
			}
			keys = append(keys, info[command])
		}
		return len(slices.Compact(slices.Clone(keys))) == 1 && !strings.HasPrefix(keys[0], "ERROR")
	}) {
		t.Fatalf("cluster not stable at size %d: %v", size, keys)
	}
}

// l2NamespaceStats returns the client command counters of the test namespace on node.
func l2NamespaceStats(t *testing.T, host string, node l2Node) map[string]int64 {
	t.Helper()
	command := "namespace/" + *namespace
	info, err := l2RequestInfo(host, node.port, command)
	if err != nil {
		t.Fatal(err)
	}
	wanted := []string{"client_write_success", "client_read_success", "client_proxy_complete", "client_proxy_error", "client_proxy_timeout"}
	stats := make(map[string]int64, len(wanted))
	for _, stat := range strings.Split(info[command], ";") {
		if name, value, ok := strings.Cut(stat, "="); ok && slices.Contains(wanted, name) {
			count, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				t.Fatalf("node %s %s=%q: %v", node.name, name, value, err)
			}
			stats[name] = count
		}
	}
	for _, name := range wanted {
		if _, ok := stats[name]; !ok {
			t.Fatalf("node %s has no namespace statistic %s", node.name, name)
		}
	}
	return stats
}

// assertL2RoutedTo checks the client sends writes and reads of key to owner.
func assertL2RoutedTo(t *testing.T, cluster *as.Cluster, write, read *as.BasePolicy, key *as.Key, owner *as.Node) {
	t.Helper()
	writePartition, err := as.PartitionForWrite(cluster, write, key)
	if err != nil {
		t.Fatal(err)
	}
	writeNode, err := writePartition.GetNodeWrite(cluster)
	if err != nil {
		t.Fatal(err)
	}
	readPartition, err := as.PartitionForRead(cluster, read, key)
	if err != nil {
		t.Fatal(err)
	}
	readNode, err := readPartition.GetNodeRead(cluster)
	if err != nil {
		t.Fatal(err)
	}
	if writeNode != owner || readNode != owner {
		t.Fatalf("key %v writes to %v and reads from %v, want its master %v", key, writeNode, readNode, owner)
	}
}

func waitL2Nodes(t *testing.T, client *as.Client, want []string) {
	t.Helper()
	var got []string
	if !waitFor(l2Wait, l2Poll, func() bool {
		got = slices.Sorted(slices.Values(client.GetNodeNames()))
		return slices.Equal(got, want)
	}) {
		t.Fatalf("nodes %v, want %v", got, want)
	}
}

// waitL2Cluster waits until the client holds the want nodes and they master
// every partition of the test namespace.
func waitL2Cluster(t *testing.T, client *as.Client, want []string) {
	t.Helper()
	waitL2Nodes(t, client, want)
	var owners []string
	var unowned int
	if !waitFor(l2Wait, l2Poll, func() bool {
		owners, unowned = l2PartitionOwners(client)
		return unowned == 0
	}) {
		t.Fatalf("%d partitions of namespace %s have no active master, owners %v", unowned, *namespace, owners)
	}
	if !slices.Equal(owners, want) {
		t.Fatalf("partition owners %v, want %v", owners, want)
	}
}

func l2PartitionOwners(client *as.Client) ([]string, int) {
	owners := make(map[string]struct{})
	unowned := 0
	for _, node := range as.PartitionMasters(client, *namespace) {
		if node == nil || !node.IsActive() {
			unowned++
			continue
		}
		owners[node.GetName()] = struct{}{}
	}
	return slices.Sorted(maps.Keys(owners)), unowned
}

// waitL2Misses waits until each peer's miss has been logged on several tends,
// with the client holding exactly the want nodes throughout.
func waitL2Misses(t *testing.T, client *as.Client, logs *discoveryLogCapture, want []string, peers ...l2Node) {
	t.Helper()
	underRetried := func(peer l2Node) bool { return len(logs.misses(peer.name)) < l2MissRetries }
	if waitFor(l2Wait, l2Poll, func() bool {
		if got := slices.Sorted(slices.Values(client.GetNodeNames())); !slices.Equal(got, want) {
			t.Fatalf("nodes %v, want %v", got, want)
		}
		return !slices.ContainsFunc(peers, underRetried)
	}) {
		return
	}
	for _, peer := range peers {
		if underRetried(peer) {
			t.Fatalf("missed peer %s logged %d times, want at least %d", peer.name, len(logs.misses(peer.name)), l2MissRetries)
		}
	}
}

// assertL2SeedKeysWork checks that the seed serves every key routed to it and
// that the keys of partitions no node holds are not routed at all.
func assertL2SeedKeysWork(t *testing.T, client *as.Client, seed l2Node) {
	t.Helper()
	cluster := client.Cluster()
	policy := client.GetDefaultWritePolicy()
	onSeed, notOwned := 0, 0
	for i := range l2MissKeyCount {
		key := l2Key(t, "miss-", i)
		partition, err := as.PartitionForWrite(cluster, &policy.BasePolicy, key)
		if err != nil {
			t.Fatal(err)
		}
		node, err := partition.GetNodeWrite(cluster)
		if err != nil {
			if !err.Matches(types.INVALID_NODE_ERROR) {
				t.Fatal(err)
			}
			notOwned++
			continue
		}
		if node.GetName() != seed.name {
			t.Fatalf("key %v routed to %s, want the seed %s", key, node.GetName(), seed.name)
		}
		assertL2KeyWrites(t, client, policy, key, i)
		onSeed++
	}
	if onSeed == 0 || notOwned == 0 {
		t.Fatalf("%d keys on the seed and %d keys with no node, want both above zero", onSeed, notOwned)
	}
}

func l2Key(t *testing.T, prefix string, i int) *as.Key {
	t.Helper()
	key, err := as.NewKey(*namespace, l2Set, prefix+strconv.Itoa(i))
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func assertL2KeyWrites(t *testing.T, client *as.Client, policy *as.WritePolicy, key *as.Key, value int) {
	t.Helper()
	if err := client.Put(policy, key, as.BinMap{"v": value}); err != nil {
		t.Fatalf("put %v: %v", key, err)
	}
	record, err := client.Get(nil, key)
	if err != nil {
		t.Fatalf("get %v: %v", key, err)
	}
	if got := record.Bins["v"]; got != value {
		t.Fatalf("key %v has v=%v, want %d", key, got, value)
	}
}

// l2ActiveNodeNames returns the sorted names of the active nodes other than except.
func l2ActiveNodeNames(client *as.Client, except string) []string {
	var names []string
	for _, node := range client.GetNodes() {
		if node.IsActive() && node.GetName() != except {
			names = append(names, node.GetName())
		}
	}
	slices.Sort(names)
	return names
}

func l2Reachable(endpoint string) bool {
	conn, err := net.DialTimeout("tcp", endpoint, l2DialTimeout)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

func l2ControlDir(t *testing.T, reason string) string {
	t.Helper()
	dir := os.Getenv("DISCOVERY_CONTROL_DIR")
	if dir == "" {
		t.Skip(reason)
	}
	return dir
}

type l2Peer struct {
	name      string
	tlsName   string
	endpoints []string
}

func l2ParsePeers(reply string) []l2Peer {
	first := strings.IndexByte(reply, ',')
	if first < 0 {
		return nil
	}
	secondRel := strings.IndexByte(reply[first+1:], ',')
	if secondRel < 0 {
		return nil
	}
	second := first + 1 + secondRel
	defaultPort := 0
	if portString := reply[first+1 : second]; portString != "" {
		if port, err := strconv.Atoi(portString); err == nil {
			defaultPort = port
		}
	}
	var peers []l2Peer
	for _, match := range l2PeerFullPattern.FindAllStringSubmatch(reply[second+1:], -1) {
		var endpoints []string
		for _, address := range strings.Split(match[3], ",") {
			if address == "" {
				continue
			}
			hasPort := strings.Contains(address, "]:") || (!strings.HasPrefix(address, "[") && strings.Contains(address, ":"))
			if !hasPort && defaultPort > 0 {
				address = net.JoinHostPort(address, strconv.Itoa(defaultPort))
			}
			endpoints = append(endpoints, address)
		}
		peers = append(peers, l2Peer{name: match[1], tlsName: match[2], endpoints: endpoints})
	}
	return peers
}

func l2PeerNames(t *testing.T, host string, observer l2Node, command, endpoint string) []string {
	t.Helper()
	info, err := l2RequestInfo(host, observer.port, command)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, peer := range l2ParsePeers(info[command]) {
		if slices.Contains(peer.endpoints, endpoint) {
			names = append(names, peer.name)
		}
	}
	slices.Sort(names)
	return names
}

func l2PeerName(t *testing.T, host string, observer l2Node, command, endpoint string) string {
	t.Helper()
	names := l2PeerNames(t, host, observer, command, endpoint)
	if len(names) == 0 {
		return ""
	}
	return names[0]
}

func l2Alternates(t *testing.T, host string, node l2Node) []string {
	t.Helper()
	info, err := l2RequestInfo(host, node.port, "service-clear-alt")
	if err != nil {
		t.Fatal(err)
	}
	advertised, err := l2Advertised(info["service-clear-alt"])
	if err != nil {
		t.Fatal(err)
	}
	return advertised
}

func l2Alternate(t *testing.T, host string, node l2Node) string {
	t.Helper()
	list := l2Alternates(t, host, node)
	if len(list) != 1 {
		t.Fatalf("node %s alternate list %v, want 1", node.name, list)
	}
	return list[0]
}

func l2HostPort(t *testing.T, endpoint string) (string, int) {
	t.Helper()
	host, portString, err := net.SplitHostPort(endpoint)
	if err != nil {
		t.Fatalf("endpoint %q: %v", endpoint, err)
	}
	port, err := strconv.Atoi(portString)
	if err != nil {
		t.Fatalf("endpoint %q: %v", endpoint, err)
	}
	return host, port
}

func assertL2Address(t *testing.T, advertised string, host *as.Host) {
	t.Helper()
	name, port := l2HostPort(t, advertised)
	addresses, err := net.LookupHost(name)
	if err != nil {
		t.Fatal(err)
	}
	if host.Name != name && !slices.Contains(addresses, host.Name) {
		t.Fatalf("node host %s is not %s %v", host.Name, name, addresses)
	}
	if host.Port != port {
		t.Fatalf("node port %d, want %d", host.Port, port)
	}
}

func l2ListenerPorts(t *testing.T) map[int]struct{} {
	t.Helper()
	ports := make(map[int]struct{})
	for _, listener := range l2ToxiproxyProxies(t) {
		_, listenPort, err := net.SplitHostPort(listener.Listen)
		if err != nil {
			continue
		}
		if port, err := strconv.Atoi(listenPort); err == nil {
			ports[port] = struct{}{}
		}
	}
	return ports
}

func l2NodeOf(t *testing.T, nodes []l2Node, name string) l2Node {
	t.Helper()
	for _, node := range nodes {
		if node.name == name {
			return node
		}
	}
	t.Fatalf("unknown node %s", name)
	return l2Node{}
}

func assertL2Collision(t *testing.T, message, nodeA, nodeB, address, translator string) {
	t.Helper()
	for _, part := range []string{nodeA, nodeB, address, translator} {
		if !strings.Contains(message, part) {
			t.Fatalf("%q not in collision warning: %s", part, message)
		}
	}
}

func assertL2ServedByOwners(t *testing.T, client *as.Client, host string, nodes []l2Node, prefix string) {
	t.Helper()
	masters := as.PartitionMasters(client, *namespace)
	before := make(map[string]map[string]int64, len(nodes))
	for _, node := range nodes {
		before[node.name] = l2NamespaceStats(t, host, node)
	}
	write := as.NewWritePolicy(0, 0)
	write.ReplicaPolicy = as.MASTER
	read := as.NewPolicy()
	read.ReplicaPolicy = as.MASTER
	served := make(map[string]int64, len(nodes))
	cluster := client.Cluster()
	for i := range l2KeyCount {
		key := l2Key(t, prefix, i)
		owner := masters[key.PartitionId()]
		assertL2RoutedTo(t, cluster, &write.BasePolicy, read, key, owner)
		if err := client.Put(write, key, as.BinMap{"v": i}); err != nil {
			t.Fatalf("put %v: %v", key, err)
		}
		record, err := client.Get(read, key)
		if err != nil {
			t.Fatalf("get %v: %v", key, err)
		}
		if record.Bins["v"] != i {
			t.Fatalf("key %v holds %v, want %d", key, record.Bins["v"], i)
		}
		served[owner.GetName()]++
	}
	for _, node := range nodes {
		after := l2NamespaceStats(t, host, node)
		delta := func(stat string) int64 { return after[stat] - before[node.name][stat] }
		want := served[node.name]
		if want == 0 {
			t.Fatalf("node %s served no keys", node.name)
		}
		if writes := delta("client_write_success"); writes != want {
			t.Fatalf("node %s counted %d writes, want %d", node.name, writes, want)
		}
		if reads := delta("client_read_success"); reads != want {
			t.Fatalf("node %s counted %d reads, want %d", node.name, reads, want)
		}
		if proxied := delta("client_proxy_complete") + delta("client_proxy_error") + delta("client_proxy_timeout"); proxied != 0 {
			t.Fatalf("node %s proxied %d commands, want none", node.name, proxied)
		}
	}
}

func l2StatInt(value any) int64 {
	switch n := value.(type) {
	case float64:
		return int64(n)
	case int:
		return int64(n)
	case int64:
		return n
	case json.Number:
		i, _ := n.Int64()
		return i
	default:
		return 0
	}
}

type l2ConnStats struct {
	closed int64
	errors int64
}

func l2ConnectionStats(t *testing.T, client *as.Client) map[string]l2ConnStats {
	t.Helper()
	raw, err := client.Stats()
	if err != nil {
		t.Fatal(err)
	}
	stats := make(map[string]l2ConnStats)
	for name, value := range raw {
		node, ok := value.(map[string]any)
		if !ok || name == "cluster-aggregated-stats" {
			continue
		}
		if _, ok := node["closed-connections"]; !ok {
			continue
		}
		stats[name] = l2ConnStats{
			closed: l2StatInt(node["closed-connections"]),
			errors: l2StatInt(node["transaction-error-count"]),
		}
	}
	return stats
}

// L3 helpers.

const (
	l3KubectlTimeout        = 120 * time.Second
	l3ScaleTimeout          = 900 * time.Second
	l3NodeRegisterTimeout   = 300 * time.Second
	l3MinPods               = 2
	l3AlternateAccessLabel  = "aerospike.com/configured-alternate-access-address"
	l3ConfiguredIP          = "configuredIP"
	l3NetworkLoadBalancer   = "networkLoadBalancer"
	l3ControlPlaneNodeLabel = "node-role.kubernetes.io/control-plane"
)

// Pod as the API server reports it.
type l3Pod struct {
	name  string
	node  string
	ip    string
	phase string
}

func (pod l3Pod) String() string {
	return pod.name + " node=" + pod.node + " ip=" + pod.ip + " phase=" + pod.phase
}

// The one AerospikeCluster in the kind cluster.
type l3Cluster struct {
	namespace string
	name      string
}

func l3FindCluster(t *testing.T) l3Cluster {
	t.Helper()
	lines := l3Lines(l3Kubectl(t, "get", "aerospikecluster", "--all-namespaces", "-o",
		`jsonpath={range .items[*]}{.metadata.namespace} {.metadata.name}{"\n"}{end}`))
	if len(lines) != 1 {
		t.Fatalf("AerospikeClusters %v, want 1", lines)
	}
	parts := strings.Fields(lines[0])
	if len(parts) != 2 {
		t.Fatalf("AerospikeCluster line %q", lines[0])
	}
	return l3Cluster{namespace: parts[0], name: parts[1]}
}

func (cluster l3Cluster) get(t *testing.T, jsonpath string) string {
	t.Helper()
	return strings.TrimSpace(l3Kubectl(t, "-n", cluster.namespace, "get", "aerospikecluster", cluster.name,
		"-o", "jsonpath={"+jsonpath+"}"))
}

func (cluster l3Cluster) size(t *testing.T) int {
	t.Helper()
	return l3Atoi(t, "spec.size", cluster.get(t, ".spec.size"))
}

func (cluster l3Cluster) multiPodPerHost(t *testing.T) bool {
	t.Helper()
	return cluster.get(t, ".spec.podSpec.multiPodPerHost") == "true"
}

func (cluster l3Cluster) alternateAccess(t *testing.T) string {
	t.Helper()
	return cluster.get(t, ".spec.aerospikeNetworkPolicy.alternateAccess")
}

func (cluster l3Cluster) networkLoadBalancer(t *testing.T) bool {
	t.Helper()
	return cluster.alternateAccess(t) == l3NetworkLoadBalancer
}

// Clear alternate address every pod advertises under networkLoadBalancer.
func (cluster l3Cluster) loadBalancerAddress(t *testing.T) string {
	t.Helper()
	return cluster.get(t, ".spec.aerospikeNetworkPolicy.loadBalancerAlternateAccessAddress")
}

// TLS alternate address every pod advertises under networkLoadBalancer.
func (cluster l3Cluster) loadBalancerTLSAddress(t *testing.T) string {
	t.Helper()
	return cluster.get(t, ".spec.aerospikeNetworkPolicy.loadBalancerTLSAlternateAccessAddress")
}

func (cluster l3Cluster) servicePort(t *testing.T) int {
	t.Helper()
	return l3Atoi(t, "service.port", cluster.get(t, ".spec.aerospikeConfig.network.service.port"))
}

func (cluster l3Cluster) pods(t *testing.T) []l3Pod {
	t.Helper()
	var pods []l3Pod
	for _, line := range l3Lines(l3Kubectl(t, "-n", cluster.namespace, "get", "pods",
		"-l", "aerospike.com/cr="+cluster.name, "-o",
		`jsonpath={range .items[*]}{.metadata.name} {.spec.nodeName} {.status.podIP} {.status.phase}{"\n"}{end}`)) {
		parts := strings.SplitN(line, " ", 4)
		if len(parts) != 4 {
			t.Fatalf("pod line %q", line)
		}
		pods = append(pods, l3Pod{name: parts[0], node: parts[1], ip: parts[2], phase: parts[3]})
	}
	slices.SortFunc(pods, func(a, b l3Pod) int { return strings.Compare(a.name, b.name) })
	return pods
}

// Names of pods whose Ready condition is True.
func (cluster l3Cluster) readyPods(t *testing.T) map[string]struct{} {
	t.Helper()
	ready := map[string]struct{}{}
	for _, line := range l3Lines(l3Kubectl(t, "-n", cluster.namespace, "get", "pods",
		"-l", "aerospike.com/cr="+cluster.name, "-o",
		`jsonpath={range .items[*]}{.metadata.name} {.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}`)) {
		parts := strings.SplitN(line, " ", 2)
		if len(parts) > 1 && parts[1] == "True" {
			ready[parts[0]] = struct{}{}
		}
	}
	return ready
}

func (cluster l3Cluster) nodePort(t *testing.T, pod string, port int) int {
	t.Helper()
	value := strings.TrimSpace(l3Kubectl(t, "-n", cluster.namespace, "get", "service", pod, "--ignore-not-found",
		"-o", fmt.Sprintf("jsonpath={.spec.ports[?(@.port==%d)].nodePort}", port)))
	if value == "" {
		return 0
	}
	return l3Atoi(t, "nodePort", value)
}

// Container hostPort for port, or 0 if none.
func (cluster l3Cluster) hostPort(t *testing.T, pod string, port int) int {
	t.Helper()
	value := strings.TrimSpace(l3Kubectl(t, "-n", cluster.namespace, "get", "pod", pod,
		"-o", fmt.Sprintf("jsonpath={.spec.containers[*].ports[?(@.containerPort==%d)].hostPort}", port)))
	if value == "" {
		return 0
	}
	return l3Atoi(t, "hostPort", strings.Fields(value)[0])
}

func l3NodeLabel(t *testing.T, node, label string) string {
	t.Helper()
	return strings.TrimSpace(l3Kubectl(t, "get", "node", node, "-o",
		"jsonpath={.metadata.labels."+strings.ReplaceAll(label, ".", `\.`)+"}"))
}

func l3LabelNode(t *testing.T, node, label, value string) {
	t.Helper()
	l3Kubectl(t, "label", "node", node, label+"="+value, "--overwrite")
}

// UID of the Node, or "" when it does not exist.
func l3NodeUID(t *testing.T, node string) string {
	t.Helper()
	return strings.TrimSpace(l3Kubectl(t, "get", "node", node, "--ignore-not-found", "-o", "jsonpath={.metadata.uid}"))
}

func l3NodeAddress(t *testing.T, node string) string {
	t.Helper()
	return strings.TrimSpace(l3Kubectl(t, "get", "node", node, "-o",
		`jsonpath={.status.addresses[?(@.type=="InternalIP")].address}`))
}

func l3NodeNames(t *testing.T) []string {
	t.Helper()
	return l3Lines(l3Kubectl(t, "get", "nodes", "-o", `jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}`))
}

func l3ControlPlane(t *testing.T, node string) bool {
	t.Helper()
	return slices.Contains(l3Lines(l3Kubectl(t, "get", "nodes", "-l", l3ControlPlaneNodeLabel, "-o", "name")), "node/"+node)
}

// Delete node and pod on it, then wait until its kubelet registers the Node
// again with a new UID. Every other Node is cordoned until cleanup, otherwise
// the replacement pod schedules elsewhere before node is back.
func (cluster l3Cluster) recreateNode(t *testing.T, node, pod string) {
	t.Helper()
	oldUID := l3NodeUID(t, node)
	for _, other := range l3NodeNames(t) {
		if other != node {
			l3Kubectl(t, "cordon", other)
			t.Cleanup(func() { l3Kubectl(t, "uncordon", other) })
		}
	}
	start := time.Now()
	l3Kubectl(t, "delete", "node", node, "--wait=true")
	// No kubelet confirms a graceful delete, and pod garbage collection races
	// the kubelet restart that registers the Node again.
	l3Kubectl(t, "-n", cluster.namespace, "delete", "pod", pod, "--force", "--grace-period=0", "--ignore-not-found")
	var uid string
	if !waitFor(l3NodeRegisterTimeout, time.Second, func() bool {
		uid = l3NodeUID(t, node)
		return uid != "" && uid != oldUID
	}) {
		t.Fatalf("%s not registered again within %s", node, l3NodeRegisterTimeout)
	}
	t.Logf("L3-NODE-REREGISTERED node=%s uid=%s->%s afterMs=%d", node, oldUID, uid, time.Since(start).Milliseconds())
}

func (cluster l3Cluster) uid(t *testing.T, kind, object string) string {
	t.Helper()
	return strings.TrimSpace(l3Kubectl(t, "-n", cluster.namespace, "get", kind, object, "--ignore-not-found",
		"-o", "jsonpath={.metadata.uid}"))
}

func (cluster l3Cluster) readyEndpoints(t *testing.T, service string) int {
	t.Helper()
	ready := l3Kubectl(t, "-n", cluster.namespace, "get", "endpointslices", "-l",
		"kubernetes.io/service-name="+service, "-o",
		`jsonpath={range .items[*].endpoints[*]}{.conditions.ready} {end}`)
	count := 0
	for _, value := range strings.Fields(ready) {
		if value == "true" {
			count++
		}
	}
	return count
}

func (cluster l3Cluster) deletePod(t *testing.T, pod string) {
	t.Helper()
	l3Kubectl(t, "-n", cluster.namespace, "delete", "pod", pod, "--wait=true")
}

// Wait until pod exists with a UID other than oldUID and is Ready.
func (cluster l3Cluster) awaitReplaced(t *testing.T, name, oldUID string) l3Pod {
	t.Helper()
	if !waitFor(l3ScaleTimeout, 2*time.Second, func() bool {
		uid := cluster.uid(t, "pod", name)
		_, ready := cluster.readyPods(t)[name]
		return uid != "" && uid != oldUID && ready
	}) {
		t.Fatalf("%s not Ready again within %s: %v", name, l3ScaleTimeout, cluster.pods(t))
	}
	for _, pod := range cluster.pods(t) {
		if pod.name == name {
			return pod
		}
	}
	t.Fatalf("%s not in %v", name, cluster.pods(t))
	return l3Pod{}
}

// A spread pod's Service NodePort answers only on its own node under Local,
// and the endpoint hostname resolves to one node.
func (cluster l3Cluster) serveNodePortsOnEveryNode(t *testing.T) {
	t.Helper()
	podService := regexp.MustCompile("^" + regexp.QuoteMeta(cluster.name) + `-\d+-\d+$`)
	for _, service := range l3Lines(l3Kubectl(t, "-n", cluster.namespace, "get", "service", "-o",
		`jsonpath={range .items[?(@.spec.externalTrafficPolicy=="Local")]}{.metadata.name}{"\n"}{end}`)) {
		if podService.MatchString(service) {
			l3Kubectl(t, "-n", cluster.namespace, "patch", "service", service, "-p",
				`{"spec":{"externalTrafficPolicy":"Cluster"}}`)
			t.Logf("L3-SERVICE-EVERY-NODE service=%s", service)
		}
	}
}

func (cluster l3Cluster) createPodNodePortService(t *testing.T, service, pod string, port, nodePort int) {
	t.Helper()
	l3Kubectl(t, "-n", cluster.namespace, "create", "service", "nodeport", service,
		fmt.Sprintf("--tcp=%d:%d", port, port), fmt.Sprintf("--node-port=%d", nodePort))
	l3Kubectl(t, "-n", cluster.namespace, "set", "selector", "service", service,
		"statefulset.kubernetes.io/pod-name="+pod)
}

func (cluster l3Cluster) deleteService(t *testing.T, service string) {
	t.Helper()
	l3Kubectl(t, "-n", cluster.namespace, "delete", "service", service, "--ignore-not-found", "--wait=true")
}

func (cluster l3Cluster) secretData(t *testing.T, secret, key string) []byte {
	t.Helper()
	raw := strings.TrimSpace(l3Kubectl(t, "-n", cluster.namespace, "get", "secret", secret, "-o",
		"jsonpath={.data."+strings.ReplaceAll(key, ".", "\\.")+"}"))
	if raw == "" {
		t.Fatalf("secret %s has no key %s", secret, key)
	}
	data, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		t.Fatalf("secret %s key %s: %v", secret, key, err)
	}
	return data
}

// API server NodePort range, from a rejected Service create.
func (cluster l3Cluster) nodePortRange(t *testing.T) (int, int) {
	t.Helper()
	probe := cluster.name + "-node-port-range"
	if cluster.uid(t, "service", probe) != "" {
		t.Fatalf("Service %s exists", probe)
	}
	defer cluster.deleteService(t, probe)
	errOut := l3KubectlError(t, "-n", cluster.namespace, "create", "service", "nodeport", probe,
		"--tcp=1:1", "--node-port=1")
	match := regexp.MustCompile(`range of valid ports is (\d+)-(\d+)`).FindStringSubmatch(errOut)
	if len(match) != 3 {
		t.Fatalf("No NodePort range in: %s", errOut)
	}
	return l3Atoi(t, "nodePort range start", match[1]), l3Atoi(t, "nodePort range end", match[2])
}

func l3AllocatedNodePorts(t *testing.T) map[int]struct{} {
	t.Helper()
	allocated := map[int]struct{}{}
	for _, part := range strings.Split(l3Kubectl(t, "get", "service", "--all-namespaces", "-o",
		`jsonpath={range .items[*].spec.ports[*]}{.nodePort},{end}`), ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		port, err := strconv.Atoi(part)
		if err != nil || port <= 0 {
			continue
		}
		allocated[port] = struct{}{}
	}
	return allocated
}

func l3Ordinal(t *testing.T, pod string) int {
	t.Helper()
	i := strings.LastIndex(pod, "-")
	if i < 0 {
		t.Fatalf("pod %q has no ordinal", pod)
	}
	return l3Atoi(t, "pod ordinal", pod[i+1:])
}

// Scale up to want pods if needed, restore original size on cleanup.
func (cluster l3Cluster) ensureSize(t *testing.T, want int) {
	t.Helper()
	size := cluster.size(t)
	if size >= want {
		return
	}
	t.Cleanup(func() { cluster.scale(t, size) })
	cluster.scale(t, want)
}

func (cluster l3Cluster) scale(t *testing.T, size int) {
	t.Helper()
	spread := !cluster.multiPodPerHost(t)
	l3Kubectl(t, "-n", cluster.namespace, "patch", "aerospikecluster", cluster.name, "--type", "merge",
		"-p", fmt.Sprintf(`{"spec":{"size":%d}}`, size))
	var state string
	if !waitFor(l3ScaleTimeout, 2*time.Second, func() bool {
		if spread {
			cluster.serveNodePortsOnEveryNode(t)
		}
		pods := cluster.pods(t)
		state = cluster.get(t, ".status.size") + " " + cluster.get(t, ".status.phase") + " " + fmt.Sprint(pods)
		if cluster.get(t, ".status.size") != strconv.Itoa(size) || cluster.get(t, ".status.phase") != "Completed" {
			return false
		}
		if len(pods) != size {
			return false
		}
		for _, pod := range pods {
			if pod.phase != "Running" {
				return false
			}
		}
		return true
	}) {
		t.Fatalf("AerospikeCluster %s not Completed at size %d within %s: %s", cluster.name, size, l3ScaleTimeout, state)
	}
	t.Logf("L3-SCALED cluster=%s/%s size=%d state=%s", cluster.namespace, cluster.name, size, state)
}

func l3Kubectl(t *testing.T, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), l3KubectlTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "kubectl", append([]string{"--request-timeout=30s"}, args...)...)
	cmd.Env = append(os.Environ(), "KUBECONFIG="+os.Getenv("DISCOVERY_KUBECONFIG"))
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("kubectl %s: %v: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return stdout.String()
}

func l3KubectlError(t *testing.T, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), l3KubectlTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "kubectl", append([]string{"--request-timeout=30s"}, args...)...)
	cmd.Env = append(os.Environ(), "KUBECONFIG="+os.Getenv("DISCOVERY_KUBECONFIG"))
	var stderr bytes.Buffer
	cmd.Stdout = io.Discard
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err == nil {
		t.Fatalf("kubectl %s succeeded", strings.Join(args, " "))
	}
	if ctx.Err() != nil {
		t.Fatalf("kubectl %s: %v: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return strings.TrimSpace(stderr.String())
}

func l3CSVPorts(t *testing.T, name string) []int {
	t.Helper()
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		t.Fatalf("%s is not set", name)
	}
	var ports []int
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		port, err := strconv.Atoi(part)
		if err != nil || port <= 0 {
			t.Fatalf("%s has invalid port %q", name, part)
		}
		ports = append(ports, port)
	}
	if len(ports) == 0 {
		t.Fatalf("%s is empty", name)
	}
	return ports
}

func l3Lines(out string) []string {
	var lines []string
	for _, line := range strings.Split(out, "\n") {
		if line = strings.TrimSpace(line); line != "" {
			lines = append(lines, line)
		}
	}
	return lines
}

func l3Atoi(t *testing.T, what, raw string) int {
	t.Helper()
	n, err := strconv.Atoi(raw)
	if err != nil {
		t.Fatalf("%s %q: %v", what, raw, err)
	}
	return n
}

func l3EndpointHostname(t *testing.T) string {
	t.Helper()
	hostname := strings.TrimSpace(os.Getenv("DISCOVERY_ENDPOINT_HOSTNAME"))
	if hostname == "" {
		t.Fatal("DISCOVERY_ENDPOINT_HOSTNAME is not set")
	}
	return hostname
}

// Every pod advertises hostname: from the node label under configuredIP, from
// loadBalancerAlternateAccessAddress under networkLoadBalancer.
func l3RequireSharedEndpoint(t *testing.T, cluster l3Cluster, hostname string) {
	t.Helper()
	switch access := cluster.alternateAccess(t); access {
	case l3ConfiguredIP:
	case l3NetworkLoadBalancer:
		if got := cluster.loadBalancerAddress(t); got != hostname {
			t.Fatalf("loadBalancerAlternateAccessAddress %q, want %s", got, hostname)
		}
	default:
		t.Fatalf("alternateAccess %q, want %s or %s", access, l3ConfiguredIP, l3NetworkLoadBalancer)
	}
}

// hostname:NodePort per pod, NodePorts unique. Under configuredIP every
// worker label must be hostname.
func l3HostnameNodePorts(t *testing.T, cluster l3Cluster, hostname string, pods []l3Pod) map[string]string {
	t.Helper()
	port := cluster.servicePort(t)
	labelled := cluster.alternateAccess(t) == l3ConfiguredIP
	expected := make(map[string]string, len(pods))
	nodePorts := make(map[int]string, len(pods))
	for _, pod := range pods {
		label := l3NodeLabel(t, pod.node, l3AlternateAccessLabel)
		nodePort := cluster.nodePort(t, pod.name, port)
		t.Logf("pod %s label=%s serviceNodePort=%d", pod, label, nodePort)
		if labelled && label != hostname {
			t.Fatalf("worker %s label %q, want shared hostname %s", pod.node, label, hostname)
		}
		if nodePort <= 0 {
			t.Fatalf("pod %s has no Service NodePort for %d", pod.name, port)
		}
		if other, dup := nodePorts[nodePort]; dup {
			t.Fatalf("NodePort %d is on both %s and %s", nodePort, other, pod.name)
		}
		nodePorts[nodePort] = pod.name
		expected[pod.name] = net.JoinHostPort(hostname, strconv.Itoa(nodePort))
	}
	return expected
}

func l3AssertNodesMatchPods(t *testing.T, client *as.Client, seeds []*as.Host, pods []l3Pod, expected map[string]string) {
	t.Helper()
	podsByIP := make(map[string]l3Pod, len(pods))
	for _, pod := range pods {
		podsByIP[pod.ip] = pod
	}
	matched := make(map[string]*as.Node, len(pods))
	seededAt := map[string]string{}
	for _, node := range client.GetNodes() {
		info, err := node.RequestInfo(as.NewInfoPolicy(), "service-clear-std", "service-clear-alt")
		if err != nil {
			t.Fatalf("info %s: %v", node.GetName(), err)
		}
		pod, ok := l3PodByAccess(t, podsByIP, info["service-clear-std"])
		if !ok {
			t.Fatalf("node %s access %q matches no pod IP %v", node.GetName(), info["service-clear-std"], l3PodIPs(pods))
		}
		if other, dup := matched[pod.name]; dup {
			t.Fatalf("pod %s matched both %s and %s", pod.name, other.GetName(), node.GetName())
		}
		matched[pod.name] = node
		advertised := info["service-clear-alt"]
		if advertised != expected[pod.name] {
			t.Fatalf("node %s (%s) service-clear-alt %q, want %s",
				node.GetName(), pod.name, advertised, expected[pod.name])
		}
		host := node.GetHost()
		t.Logf("node %s pod=%s access=%s alternate=%s client=%s:%d",
			node.GetName(), pod.name, info["service-clear-std"], advertised, host.Name, host.Port)
		if l3HostIn(t, seeds, host) {
			seededAt[node.GetName()] = advertised
			continue
		}
		l3AssertHostIs(t, advertised, host)
	}
	for _, pod := range pods {
		if _, ok := matched[pod.name]; !ok {
			t.Fatalf("no client node for pod %s", pod.name)
		}
	}
	if len(client.GetNodes()) != len(pods) {
		t.Fatalf("client holds %d nodes, want %d pods", len(client.GetNodes()), len(pods))
	}
	for name, advertised := range seededAt {
		l3AssertReachableAt(t, name, advertised)
	}
}

func l3AssertEachNodeServes(t *testing.T, client *as.Client, masters []*as.Node) {
	t.Helper()
	if n := l3Unowned(client, masters); n != 0 {
		t.Fatalf("unowned partitions %d", n)
	}
	cluster := client.Cluster()
	write := as.NewWritePolicy(0, 0)
	write.ReplicaPolicy = as.MASTER
	read := as.NewPolicy()
	read.ReplicaPolicy = as.MASTER
	ns := l3Namespace()
	for _, node := range client.GetNodes() {
		partition := -1
		for id, master := range masters {
			if master == node {
				partition = id
				break
			}
		}
		if partition < 0 {
			t.Fatalf("node %s is master of no partition", node.GetName())
		}
		key := l3KeyForPartition(t, ns, fmt.Sprintf("%s-%d", node.GetName(), partition), partition)
		l3AssertRoutedTo(t, cluster, write, read, key, node)
		if err := client.Put(write, key, as.BinMap{"v": node.GetName()}); err != nil {
			t.Fatalf("put %s partition %d: %v", node.GetName(), partition, err)
		}
		record, err := client.Get(read, key)
		if err != nil {
			t.Fatalf("get %s partition %d: %v", node.GetName(), partition, err)
		}
		if record.Bins["v"] != node.GetName() {
			t.Fatalf("get %s partition %d returned %v, want the node name", node.GetName(), partition, record.Bins["v"])
		}
	}
}

func l3Unowned(client *as.Client, masters []*as.Node) int {
	unowned := 0
	held := client.Cluster()
	for _, node := range masters {
		if node == nil || !node.IsActive() {
			unowned++
			continue
		}
		same, err := held.GetNodeByName(node.GetName())
		if err != nil || same != node {
			unowned++
		}
	}
	return unowned
}

func l3MasterNames(masters []*as.Node) map[string]int {
	owners := map[string]int{}
	for _, node := range masters {
		if node != nil && node.IsActive() {
			owners[node.GetName()]++
		}
	}
	return owners
}

func l3PodByAccess(t *testing.T, podsByIP map[string]l3Pod, access string) (l3Pod, bool) {
	t.Helper()
	for _, host := range l3ServiceHosts(t, access) {
		if pod, ok := podsByIP[host.Name]; ok {
			return pod, true
		}
	}
	return l3Pod{}, false
}

func l3ServiceHosts(t *testing.T, access string) []*as.Host {
	t.Helper()
	if strings.TrimSpace(access) == "" {
		return nil
	}
	var hosts []*as.Host
	for _, part := range strings.Split(access, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		parsed, err := as.NewHosts(part)
		if err != nil {
			t.Fatalf("service address %q: %v", part, err)
		}
		hosts = append(hosts, parsed...)
	}
	return hosts
}

func l3AssertHostIs(t *testing.T, advertised string, got *as.Host) {
	t.Helper()
	want := l3ParseHost(t, advertised)
	if !l3HostIn(t, []*as.Host{want}, got) {
		t.Fatalf("client host %s:%d is not advertised %s (resolved %v)",
			got.Name, got.Port, advertised, l3Lookup(t, want.Name))
	}
}

func l3HostIn(t *testing.T, hosts []*as.Host, got *as.Host) bool {
	t.Helper()
	for _, host := range hosts {
		if host.Port == got.Port && (host.Name == got.Name || slices.Contains(l3Lookup(t, host.Name), got.Name)) {
			return true
		}
	}
	return false
}

func l3Lookup(t *testing.T, name string) []string {
	t.Helper()
	addrs, err := net.LookupHost(name)
	if err != nil {
		t.Fatalf("lookup %s: %v", name, err)
	}
	return addrs
}

func l3Policy() *as.ClientPolicy {
	policy := as.NewClientPolicy()
	policy.User = "admin"
	policy.Password = os.Getenv("AEROSPIKE_ADMIN_PASSWORD")
	policy.UseServicesAlternate = true
	policy.AddressTranslator = as.NewPassThroughAddressTranslator()
	return policy
}

func l3Seeds(t *testing.T) []*as.Host {
	t.Helper()
	hostname := l3EndpointHostname(t)
	if strings.TrimSpace(os.Getenv("DISCOVERY_INGRESS_PORTS")) != "" {
		return []*as.Host{as.NewHost(hostname, l3CSVPorts(t, "DISCOVERY_INGRESS_PORTS")[0])}
	}
	// No ingress: seed at hostname and the cluster service port.
	return []*as.Host{as.NewHost(hostname, l3FindCluster(t).servicePort(t))}
}

func l3Namespace() string {
	if namespace != nil && *namespace != "" {
		return *namespace
	}
	return "test"
}

func l3PodIPs(pods []l3Pod) []string {
	ips := make([]string, 0, len(pods))
	for _, pod := range pods {
		ips = append(ips, pod.ip)
	}
	return ips
}
