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
	"io"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aerospike/aerospike-client-go/v8/types"

	gg "github.com/onsi/ginkgo/v2"
	gm "github.com/onsi/gomega"
)

var _ = gg.Describe("Pooled connections to a remote IP that hit a network error", gg.Label("discovery"), func() {

	ipA := netip.MustParseAddr("10.0.0.1")
	ipB := netip.MustParseAddr("10.0.0.2")

	var node *Node
	var peers []net.Conn

	// pipeConnection is a node connection to ip over an in-memory pipe
	pipeConnection := func(ip netip.Addr) *Connection {
		client, server := net.Pipe()
		peers = append(peers, server)
		conn := &Connection{
			node:                 node,
			conn:                 client,
			remoteIP:             ip,
			bufferAdjustDeadline: time.Now().Add(time.Hour),
		}
		conn.limitReader = &io.LimitedReader{R: client}
		node.connectionCount.IncrementAndGet()
		node.trackRemoteIP(conn)
		return conn
	}

	pooled := func() (conns []*Connection) {
		for conn := node.connections.Poll(0); conn != nil; conn = node.connections.Poll(0) {
			conns = append(conns, conn)
		}
		for i := len(conns) - 1; i >= 0; i-- {
			node.connections.Offer(conns[i], 0)
		}
		return conns
	}

	gg.BeforeEach(func() {
		cluster := &Cluster{clientPolicy: &atomic.Pointer[ClientPolicy]{}}
		cluster.clientPolicy.Store(NewClientPolicy())
		node = &Node{
			cluster:     cluster,
			name:        "remote-ip",
			host:        NewHost("nlb.example.com", 3000),
			connections: *newConnectionHeap(0, 16),
		}
		node.active.Set(true)
		peers = nil
	})

	gg.AfterEach(func() {
		node.Close()
		for _, peer := range peers {
			peer.Close()
		}
	})

	gg.It("must close the idle connections to the same IP and keep the rest", func() {
		a1, b1, a2, b2 := pipeConnection(ipA), pipeConnection(ipB), pipeConnection(ipA), pipeConnection(ipB)
		for _, conn := range []*Connection{a1, b1, a2, b2} {
			gm.Expect(node.putConnectionWithHint(conn, 0)).To(gm.BeTrue())
		}
		failed := pipeConnection(ipA)

		node.dropConnectionsToIP(failed)

		gm.Expect(a1.IsConnected()).To(gm.BeFalse())
		gm.Expect(a2.IsConnected()).To(gm.BeFalse())
		gm.Expect(pooled()).To(gm.ConsistOf(gm.BeIdenticalTo(b1), gm.BeIdenticalTo(b2)))
		gm.Expect(node.GetHost().String()).To(gm.Equal("nlb.example.com:3000"))
	})

	gg.It("must keep the order of the connections a sub-heap keeps, across the ring end", func() {
		heap := newSingleConnectionHeap(4)
		// move head and tail away from the start of the ring
		for range 3 {
			conn := pipeConnection(ipB)
			gm.Expect(heap.Offer(conn)).To(gm.BeTrue())
			conn.Close()
		}
		for range 3 {
			gm.Expect(heap.DropIdleTail()).To(gm.BeTrue())
		}
		b1, a1, b2, a2 := pipeConnection(ipB), pipeConnection(ipA), pipeConnection(ipB), pipeConnection(ipA)
		for _, conn := range []*Connection{b1, a1, b2, a2} {
			gm.Expect(heap.Offer(conn)).To(gm.BeTrue())
		}

		gm.Expect(heap.dropRemoteIP(ipA)).To(gm.Equal(2))
		gm.Expect(heap.Len()).To(gm.Equal(2))
		gm.Expect(heap.Poll()).To(gm.BeIdenticalTo(b2))
		gm.Expect(heap.Poll()).To(gm.BeIdenticalTo(b1))
		gm.Expect(heap.Poll()).To(gm.BeNil())

		// the full heap takes connections again
		for range 4 {
			gm.Expect(heap.Offer(pipeConnection(ipB))).To(gm.BeTrue())
		}
		gm.Expect(heap.dropRemoteIP(ipA)).To(gm.BeZero())
		gm.Expect(heap.Offer(pipeConnection(ipB))).To(gm.BeFalse())
		heap.cleanup()
	})

	gg.It("must close a connection to the IP that was in use when it is returned", func() {
		pipeConnection(ipB)
		inUse := pipeConnection(ipA)
		node.dropConnectionsToIP(pipeConnection(ipA))

		gm.Expect(node.putConnectionWithHint(inUse, 0)).To(gm.BeFalse())
		gm.Expect(inUse.IsConnected()).To(gm.BeFalse())

		// a connection opened to the IP after the error is kept
		reopened := pipeConnection(ipA)
		gm.Expect(node.putConnectionWithHint(reopened, 0)).To(gm.BeTrue())
		gm.Expect(pooled()).To(gm.HaveExactElements(gm.BeIdenticalTo(reopened)))
	})

	gg.It("must not close anything while every connection reaches one IP", func() {
		conns := []*Connection{pipeConnection(ipA), pipeConnection(ipA)}
		for _, conn := range conns {
			gm.Expect(node.putConnectionWithHint(conn, 0)).To(gm.BeTrue())
		}

		node.dropConnectionsToIP(pipeConnection(ipA))

		gm.Expect(node.ipEviction.Load()).To(gm.BeNil())
		gm.Expect(pooled()).To(gm.HaveLen(2))
	})

	gg.It("must close the idle connections to the IP when a read times out", func() {
		idle, other := pipeConnection(ipA), pipeConnection(ipB)
		gm.Expect(node.putConnectionWithHint(idle, 0)).To(gm.BeTrue())
		gm.Expect(node.putConnectionWithHint(other, 0)).To(gm.BeTrue())

		silent := pipeConnection(ipA)
		gm.Expect(silent.SetTimeout(time.Now().Add(50*time.Millisecond), 50*time.Millisecond)).To(gm.Succeed())
		_, err := silent.Read(make([]byte, 8), 8)
		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Matches(types.TIMEOUT)).To(gm.BeTrue())

		gm.Expect(idle.IsConnected()).To(gm.BeFalse())
		gm.Expect(pooled()).To(gm.HaveExactElements(gm.BeIdenticalTo(other)))
	})

	gg.It("must count timeouts and connection errors from the socket, not server result codes", func() {
		gm.Expect(socketError(newError(types.TIMEOUT))).To(gm.BeFalse())
		gm.Expect(socketError(newError(types.KEY_NOT_FOUND_ERROR))).To(gm.BeFalse())
		gm.Expect(socketError(net.ErrClosed)).To(gm.BeFalse())
		gm.Expect(socketError(io.EOF)).To(gm.BeTrue())

		client, server := net.Pipe()
		defer client.Close()
		defer server.Close()
		gm.Expect(client.SetReadDeadline(time.Now())).To(gm.Succeed())
		_, err := client.Read(make([]byte, 1))
		gm.Expect(socketError(err)).To(gm.BeTrue())
	})

	gg.It("must not allocate when a connection is checked out and returned", func() {
		conn := pipeConnection(ipA)
		pipeConnection(ipB)
		node.dropConnectionsToIP(pipeConnection(ipB))
		gm.Expect(node.putConnectionWithHint(conn, 0)).To(gm.BeTrue())

		allocs := testing.AllocsPerRun(100, func() {
			c := node.connections.Poll(0)
			node.putConnectionWithHint(c, 0)
		})
		gm.Expect(allocs).To(gm.BeZero())
	})
})
