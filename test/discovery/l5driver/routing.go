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

package main

import (
	"encoding/hex"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	as "github.com/aerospike/aerospike-client-go/v8"
)

const (
	partitionCount     = 4096
	routingPollEvery   = 10 * time.Millisecond
	heartbeatEvery     = 100 * time.Millisecond
	reachabilityEvery  = 500 * time.Millisecond
	reachabilityBudget = time.Second
	// recentSendWindow is how recently a connection must have sent data to
	// count as carrying the node's traffic. It spans two checks.
	recentSendWindow = 2 * reachabilityEvery
)

// nodeView is what a snapshot reports for one node, apart from reachability.
type nodeView struct {
	node   *as.Node
	name   string
	host   string
	port   int
	active bool
}

// heldNodes is every node the client holds, sorted by name.
func heldNodes(client *as.Client) []nodeView {
	nodes := client.GetNodes()
	views := make([]nodeView, 0, len(nodes))
	for _, node := range nodes {
		host := node.GetHost()
		views = append(views, nodeView{node: node, name: node.GetName(), host: host.Name, port: host.Port, active: node.IsActive()})
	}
	sort.Slice(views, func(left, right int) bool { return views[left].name < views[right].name })
	return views
}

// ownership is the partition map of the namespace as the client holds it.
type ownership struct {
	unowned int
	owners  map[string]int
}

// masterMap reads the master of every partition of one namespace from the
// client's partition map.
type masterMap struct {
	client       *as.Client
	namespaceKey *as.Key
	masterPolicy *as.BasePolicy
}

func newMasterMap(client *as.Client, namespace string) (*masterMap, error) {
	namespaceKey, err := as.NewKey(namespace, "", "l5-owner")
	if err != nil {
		return nil, err
	}
	masterPolicy := as.NewPolicy()
	masterPolicy.ReplicaPolicy = as.MASTER
	return &masterMap{client: client, namespaceKey: namespaceKey, masterPolicy: masterPolicy}, nil
}

// ownership counts the partitions whose master is missing, not active, or
// not the node the client holds under that name, reading every partition
// from one copy of the map.
func (masters *masterMap) ownership(views []nodeView) ownership {
	result := ownership{owners: make(map[string]int, len(views))}
	cluster := masters.client.Cluster()
	partition, err := as.PartitionForWrite(cluster, masters.masterPolicy, masters.namespaceKey)
	if err != nil {
		result.unowned = partitionCount
		return result
	}

	held := make(map[string]*as.Node, len(views))
	for _, view := range views {
		held[view.name] = view.node
	}
	for partitionID := 0; partitionID < partitionCount; partitionID++ {
		partition.PartitionId = partitionID
		master, err := partition.GetNodeWrite(cluster)
		if err != nil || master == nil || held[master.GetName()] != master {
			result.unowned++
			continue
		}
		result.owners[master.GetName()]++
	}
	return result
}

// routingKey changes when a node is added or removed, a node's host, port or
// active changes, or the unowned count changes.
func routingKey(views []nodeView, unowned int) string {
	key := make([]byte, 0, 48*len(views)+8)
	for _, view := range views {
		key = append(key, view.name...)
		key = append(key, '@')
		key = append(key, view.host...)
		key = append(key, ':')
		key = strconv.AppendInt(key, int64(view.port), 10)
		key = append(key, '/')
		key = strconv.AppendBool(key, view.active)
		key = append(key, ';')
	}
	return string(strconv.AppendInt(key, int64(unowned), 10))
}

// reachability is the latest check of one node.
type reachability struct {
	reachable bool
	address   *string
}

// routingMonitor polls the client's routing, sends snapshots, checks every
// node's reachability and answers whether a node is usable.
type routingMonitor struct {
	client  *as.Client
	output  *driverOutput
	stats   *loadStats
	masters *masterMap

	// Read and written only under the output lock.
	polled           bool
	lastRouting      string
	nextHeartbeat    int64
	unownedSince     *int64
	longestUnownedMs int64

	checkLock sync.Mutex
	checks    map[*as.Node]reachability
	checking  map[*as.Node]bool
}

func newRoutingMonitor(client *as.Client, output *driverOutput, stats *loadStats, namespace string) (*routingMonitor, error) {
	masters, err := newMasterMap(client, namespace)
	if err != nil {
		return nil, err
	}
	return &routingMonitor{
		client:   client,
		output:   output,
		stats:    stats,
		masters:  masters,
		checks:   map[*as.Node]reachability{},
		checking: map[*as.Node]bool{},
	}, nil
}

// poll reads the routing once, sends a change snapshot when it differs from
// the previous poll, and a heartbeat when one is due.
func (monitor *routingMonitor) poll() {
	views := heldNodes(monitor.client)
	current := monitor.masters.ownership(views)
	key := routingKey(views, current.unowned)

	monitor.output.atomically(func(t int64, emit func(string, line)) {
		longest := monitor.trackUnowned(t, current.unowned)
		if !monitor.polled {
			monitor.polled = true
			monitor.nextHeartbeat = t
		} else if key != monitor.lastRouting {
			emit("snapshot", monitor.snapshot("change", views, current, longest))
		}
		monitor.lastRouting = key

		if t >= monitor.nextHeartbeat {
			emit("snapshot", monitor.snapshot("heartbeat", views, current, longest))
			monitor.nextHeartbeat = max(monitor.nextHeartbeat+heartbeatEvery.Milliseconds(), t+1)
		}
	})
}

// trackUnowned returns the longest stretch since the last reset in which
// partitions were unowned, including a stretch still open at t.
func (monitor *routingMonitor) trackUnowned(t int64, unowned int) int64 {
	if unowned > 0 && monitor.unownedSince == nil {
		monitor.unownedSince = &t
	} else if unowned == 0 && monitor.unownedSince != nil {
		monitor.longestUnownedMs = max(monitor.longestUnownedMs, t-*monitor.unownedSince)
		monitor.unownedSince = nil
	}
	if monitor.unownedSince != nil {
		return max(monitor.longestUnownedMs, t-*monitor.unownedSince)
	}
	return monitor.longestUnownedMs
}

// reset restarts the longest unowned stretch from t. The caller holds the
// output lock.
func (monitor *routingMonitor) reset(t int64) {
	monitor.longestUnownedMs = 0
	if monitor.unownedSince != nil {
		monitor.unownedSince = &t
	}
}

func (monitor *routingMonitor) snapshot(reason string, views []nodeView, current ownership, longestUnownedMs int64) line {
	monitor.checkLock.Lock()
	nodes := make([]line, 0, len(views))
	for _, view := range views {
		object := line{"name": view.name, "host": view.host, "port": view.port, "active": view.active,
			"address": nil, "reachable": nil}
		if net.ParseIP(view.host) != nil {
			object["address"] = view.host
		}
		if check, checked := monitor.checks[view.node]; checked {
			object["reachable"] = check.reachable
			if check.address != nil {
				object["address"] = *check.address
			}
		}
		nodes = append(nodes, object)
	}
	monitor.checkLock.Unlock()

	object := line{
		"reason":           reason,
		"nodes":            nodes,
		"unowned":          current.unowned,
		"owners":           current.owners,
		"longestUnownedMs": longestUnownedMs,
	}
	monitor.stats.addTo(object)
	return object
}

// usable reports whether the client holds the node, it is active, and no
// partition is unowned. It leaves the poll's state alone.
func (monitor *routingMonitor) usable(nodeName string) bool {
	views := heldNodes(monitor.client)
	for _, view := range views {
		if view.name == nodeName {
			return view.active && monitor.masters.ownership(views).unowned == 0
		}
	}
	return false
}

// startChecks starts a check of every node, each on its own goroutine,
// skipping a node whose previous check is still running.
func (monitor *routingMonitor) startChecks() {
	nodes := monitor.client.GetNodes()
	held := make(map[*as.Node]bool, len(nodes))

	monitor.checkLock.Lock()
	defer monitor.checkLock.Unlock()
	for _, node := range nodes {
		held[node] = true
		if monitor.checking[node] {
			continue
		}
		monitor.checking[node] = true
		previous := monitor.checks[node].address
		go func(node *as.Node) {
			result := checkNode(node, previous)
			monitor.checkLock.Lock()
			monitor.checks[node] = result
			delete(monitor.checking, node)
			monitor.checkLock.Unlock()
		}(node)
	}
	for node := range monitor.checks {
		if !held[node] {
			delete(monitor.checks, node)
		}
	}
}

// checkNode asks the node for its name over a pooled connection, as a
// command would, and reports the address the client's traffic to it uses.
// A host name is never resolved here: a lookup answers what a new connection
// might pick, not what the open ones are connected to.
func checkNode(node *as.Node, previous *string) reachability {
	result := reachability{reachable: answersWithName(node)}
	host := node.GetHost()
	if net.ParseIP(host.Name) != nil {
		hostIP := host.Name
		result.address = &hostIP
		return result
	}
	result.address = trafficAddress(host.Port, previous, recentSendWindow)
	return result
}

// answersWithName reports whether an info request for node answers with the
// node's name within the reachability budget.
func answersWithName(node *as.Node) bool {
	deadline := time.Now().Add(reachabilityBudget)
	conn, err := node.GetConnection(reachabilityBudget)
	if err != nil {
		return false
	}
	_ = conn.SetTimeout(deadline, 0)
	info, err := conn.RequestInfo("node")
	if err != nil {
		node.InvalidateConnection(conn)
		return false
	}
	node.PutConnection(conn)
	return info["node"] == node.GetName()
}

// tcpStateEstablished is the state of an established connection in
// /proc/net/tcp.
const tcpStateEstablished = "01"

// connectedAddress returns the remote IP that most of this process's
// established connections to port use, or nil when it has none or the
// platform has no /proc. Nodes that share a port are not told apart.
func connectedAddress(port int) *string {
	owned := ownSocketInodes()
	if len(owned) == 0 {
		return nil
	}
	connections := map[string]int{}
	for _, table := range connectionTables() {
		countConnectionsTo(table, port, owned, connections)
	}
	return mostUsedAddress(connections)
}

// trafficAddress returns the remote IP that carries this process's traffic
// to port. It stays on previous while a connection to it sent data within
// window, so a node with connections to several IPs is reported off an IP
// only once its traffic has left it. With no recent traffic it stays on
// previous while a connection to it is open, and with no connection at all it
// stays on previous. It is nil before any connection or when the platform has
// no /proc.
func trafficAddress(port int, previous *string, window time.Duration) *string {
	socketFDs := ownSocketFDs()
	if len(socketFDs) == 0 {
		return nil
	}
	open, sending := map[string]int{}, map[string]int{}
	isOwned := func(inode string) bool {
		_, owned := socketFDs[inode]
		return owned
	}
	for _, table := range connectionTables() {
		forEachEstablishedConnectionTo(table, port, isOwned, func(remoteIP, inode string) {
			open[remoteIP]++
			if sentWithin(socketFDs[inode], window) {
				sending[remoteIP]++
			}
		})
	}
	if previous != nil && sending[*previous] > 0 {
		return previous
	}
	if address := mostUsedAddress(sending); address != nil {
		return address
	}
	if previous != nil && open[*previous] > 0 {
		return previous
	}
	if address := mostUsedAddress(open); address != nil {
		return address
	}
	return previous
}

// mostUsedAddress returns the address with the highest count, the lowest
// address on a tie, or nil when there is none.
func mostUsedAddress(counts map[string]int) *string {
	var best string
	for address, count := range counts {
		if best == "" || count > counts[best] || (count == counts[best] && address < best) {
			best = address
		}
	}
	if best == "" {
		return nil
	}
	return &best
}

// connectionTables returns this process's /proc TCP tables that could be read.
func connectionTables() []string {
	tables := make([]string, 0, 2)
	for _, tablePath := range []string{"/proc/self/net/tcp", "/proc/self/net/tcp6"} {
		if table, err := os.ReadFile(tablePath); err == nil {
			tables = append(tables, string(table))
		}
	}
	return tables
}

// ownSocketInodes returns the inodes of the sockets this process holds.
func ownSocketInodes() map[string]bool {
	socketFDs := ownSocketFDs()
	if socketFDs == nil {
		return nil
	}
	inodes := make(map[string]bool, len(socketFDs))
	for inode := range socketFDs {
		inodes[inode] = true
	}
	return inodes
}

// ownSocketFDs maps the inode of every socket this process holds to its file
// descriptor.
func ownSocketFDs() map[string]int {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return nil
	}
	socketFDs := map[string]int{}
	for _, entry := range entries {
		fd, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		target, err := os.Readlink(filepath.Join("/proc/self/fd", entry.Name()))
		if err != nil {
			continue
		}
		if inode, isSocket := strings.CutPrefix(target, "socket:["); isSocket {
			socketFDs[strings.TrimSuffix(inode, "]")] = fd
		}
	}
	return socketFDs
}

// countConnectionsTo adds the remote IP of every established connection to
// port in a /proc/net/tcp or tcp6 table whose inode is in owned.
func countConnectionsTo(table string, port int, owned map[string]bool, connections map[string]int) {
	isOwned := func(inode string) bool { return owned[inode] }
	forEachEstablishedConnectionTo(table, port, isOwned, func(remoteIP, _ string) {
		connections[remoteIP]++
	})
}

// forEachEstablishedConnectionTo calls visit with the remote IP and inode of
// every established connection to port in a /proc/net/tcp or tcp6 table whose
// inode isOwned accepts.
func forEachEstablishedConnectionTo(table string, port int, isOwned func(inode string) bool, visit func(remoteIP, inode string)) {
	for _, row := range strings.Split(table, "\n")[1:] {
		fields := strings.Fields(row)
		if len(fields) < 10 || fields[3] != tcpStateEstablished || !isOwned(fields[9]) {
			continue
		}
		if remote, ok := tableAddress(fields[2]); ok && remote.Port == port {
			visit(remote.IP.String(), fields[9])
		}
	}
}

// tableAddress decodes a table address: the IP as 32-bit words each in host
// byte order, then the port in hexadecimal. An IPv4-mapped IPv6 address comes
// back as IPv4.
func tableAddress(encoded string) (net.TCPAddr, bool) {
	hexIP, hexPort, found := strings.Cut(encoded, ":")
	if !found {
		return net.TCPAddr{}, false
	}
	ip, err := hex.DecodeString(hexIP)
	if err != nil || (len(ip) != net.IPv4len && len(ip) != net.IPv6len) {
		return net.TCPAddr{}, false
	}
	port, err := strconv.ParseUint(hexPort, 16, 16)
	if err != nil {
		return net.TCPAddr{}, false
	}
	for word := 0; word < len(ip); word += 4 {
		ip[word], ip[word+1], ip[word+2], ip[word+3] = ip[word+3], ip[word+2], ip[word+1], ip[word]
	}
	address := net.IP(ip)
	if ipv4 := address.To4(); ipv4 != nil {
		address = ipv4
	}
	return net.TCPAddr{IP: address, Port: int(port)}, true
}
