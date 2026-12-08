//go:build (linux || darwin || dragonfly || freebsd || netbsd || openbsd || solaris || windows) && !app_engine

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
	"errors"
	"fmt"
	"net"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	as "github.com/aerospike/aerospike-client-go/v8"
	ast "github.com/aerospike/aerospike-client-go/v8/types"

	gg "github.com/onsi/ginkgo/v2"
	gm "github.com/onsi/gomega"
)

// entranceProxy is one entrance IP of a name that resolves to several
// addresses. It forwards to a node and can stop answering without closing.
type entranceProxy struct {
	addr     string
	upstream string
	accepted atomic.Int64
	silent   atomic.Bool

	mu       sync.Mutex
	listener net.Listener
	conns    []net.Conn
}

func (proxy *entranceProxy) open() error {
	listener, err := net.Listen("tcp", proxy.addr)
	if err != nil {
		return err
	}
	proxy.mu.Lock()
	proxy.listener = listener
	proxy.mu.Unlock()
	go proxy.serve(listener)
	return nil
}

func (proxy *entranceProxy) closeListener() {
	proxy.mu.Lock()
	defer proxy.mu.Unlock()
	if proxy.listener != nil {
		proxy.listener.Close()
		proxy.listener = nil
	}
}

func (proxy *entranceProxy) close() {
	proxy.closeListener()
	proxy.mu.Lock()
	defer proxy.mu.Unlock()
	for _, conn := range proxy.conns {
		conn.Close()
	}
	proxy.conns = nil
}

func (proxy *entranceProxy) serve(listener net.Listener) {
	for {
		clientSide, err := listener.Accept()
		if err != nil {
			return
		}
		nodeSide, err := net.Dial("tcp", proxy.upstream)
		if err != nil {
			clientSide.Close()
			continue
		}
		proxy.mu.Lock()
		proxy.conns = append(proxy.conns, clientSide, nodeSide)
		proxy.mu.Unlock()
		proxy.accepted.Add(1)

		go proxy.pipe(nodeSide, clientSide)
		go proxy.pipe(clientSide, nodeSide)
	}
}

// pipe forwards src to dst, and drops what it reads once the proxy is silent.
func (proxy *entranceProxy) pipe(dst, src net.Conn) {
	defer dst.Close()
	buf := make([]byte, 32*1024)
	for {
		n, err := src.Read(buf)
		if n > 0 && !proxy.silent.Load() {
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

var _ = gg.Describe("Pooled connections to an entrance IP that stopped answering", func() {

	const perIP = 4
	const followUps = 10

	var ns = *namespace
	var set = ""
	var v4, v6, seedProxy *entranceProxy
	var live, dead *entranceProxy
	var pclient *as.Client
	var proxied *as.Node
	var key *as.Key

	readPolicy := func() *as.BasePolicy {
		p := as.NewPolicy()
		p.TotalTimeout = 500 * time.Millisecond
		p.SocketTimeout = 500 * time.Millisecond
		p.MaxRetries = 0
		p.ReadModeSC = client.DefaultPolicy.ReadModeSC
		return p
	}

	// warmUpThrough opens perIP pooled connections, all through one entrance IP
	warmUpThrough := func(open, closed *entranceProxy) {
		closed.closeListener()
		before := open.accepted.Load()
		cnt, err := proxied.WarmUp(perIP)
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gm.Expect(cnt).To(gm.Equal(perIP))
		gm.Eventually(func() int64 { return open.accepted.Load() - before }).Should(gm.Equal(int64(perIP)))
		gm.Expect(closed.open()).To(gm.Succeed())
	}

	gg.BeforeEach(func() {
		if *UseServicesAlternate {
			gg.Skip("the proxy is bypassed when nodes are reached at their alternate addresses")
		}

		addrs, err := net.LookupHost("localhost")
		gm.Expect(err).ToNot(gm.HaveOccurred())
		if len(addrs) < 2 {
			gg.Skip("localhost must resolve to both 127.0.0.1 and ::1")
		}

		seed := dbHosts[0]
		upstream := net.JoinHostPort(seed.Name, strconv.Itoa(seed.Port))

		// the same port on both addresses of localhost
		v4 = &entranceProxy{addr: "127.0.0.1:0", upstream: upstream}
		gm.Expect(v4.open()).To(gm.Succeed())
		port := v4.listener.Addr().(*net.TCPAddr).Port
		v6 = &entranceProxy{addr: net.JoinHostPort("::1", strconv.Itoa(port)), upstream: upstream}
		if err := v6.open(); err != nil {
			v4.close()
			gg.Skip("cannot listen on ::1: " + err.Error())
		}
		v4.addr = net.JoinHostPort("127.0.0.1", strconv.Itoa(port))

		// the node advertises its own address; map it to the name, as an NLB
		// endpoint is mapped, so the node keeps dialing the name
		conn, err := as.NewConnection(clientPolicy, seed)
		gm.Expect(err).ToNot(gm.HaveOccurred())
		if clientPolicy.RequiresAuthentication() {
			gm.Expect(conn.Login(clientPolicy)).To(gm.Succeed())
		}
		serviceKey := "service-clear-std"
		if clientPolicy.TlsConfig != nil {
			serviceKey = "service-tls-std"
		}
		info, err := conn.RequestInfo(serviceKey)
		conn.Close()
		gm.Expect(err).ToNot(gm.HaveOccurred())
		ipMap := map[string]string{}
		for _, service := range strings.Split(info[serviceKey], ";") {
			if advertised, _, err := net.SplitHostPort(service); err == nil {
				ipMap[strings.Trim(advertised, "[]")] = "localhost:" + strconv.Itoa(port)
			}
		}
		gm.Expect(ipMap).ToNot(gm.BeEmpty())

		// the seed must not be a loopback address, or the client skips load
		// balancer detection and never replaces the seed with the mapped name
		var seedIP net.IP
		ifAddrs, err := net.InterfaceAddrs()
		gm.Expect(err).ToNot(gm.HaveOccurred())
		for _, a := range ifAddrs {
			if ipNet, ok := a.(*net.IPNet); ok && ipNet.IP.To4() != nil && !ipNet.IP.IsLoopback() && !ipNet.IP.IsLinkLocalUnicast() {
				seedIP = ipNet.IP
				break
			}
		}
		if seedIP == nil {
			gg.Skip("no non-loopback IPv4 address to seed through")
		}
		seedProxy = &entranceProxy{addr: net.JoinHostPort(seedIP.String(), "0"), upstream: upstream}
		gm.Expect(seedProxy.open()).To(gm.Succeed())
		seedAddr := seedProxy.listener.Addr().(*net.TCPAddr)

		cp := *clientPolicy
		cp.IpMap = ipMap
		cp.MinConnectionsPerNode = 0
		cp.FailIfNotConnected = true
		// every pooled connection fits in the first sub-heap, in the order it was put
		cp.ConnectionQueueSize = 4 * perIP * runtime.NumCPU()
		cp.LimitConnectionsToQueueSize = true
		seeds := append([]*as.Host{{Name: seedAddr.IP.String(), Port: seedAddr.Port, TLSName: seed.TLSName}}, dbHosts[1:]...)
		pclient, err = as.NewClientWithPolicyAndHost(&cp, seeds...)
		gm.Expect(err).ToNot(gm.HaveOccurred())

		proxied = nil
		for _, n := range pclient.GetNodes() {
			if n.GetHost().Port == port {
				proxied = n
			}
		}
		gm.Expect(proxied).ToNot(gm.BeNil())
		gm.Expect(proxied.GetHost().Name).To(gm.Equal("localhost"))

		// the tend connection went to the address the dialer tries first;
		// cut the other one so tend keeps working
		v4Before, v6Before := v4.accepted.Load(), v6.accepted.Load()
		probe, err := net.Dial("tcp", net.JoinHostPort("localhost", strconv.Itoa(port)))
		gm.Expect(err).ToNot(gm.HaveOccurred())
		probe.Close()
		gm.Eventually(func() int64 {
			return v4.accepted.Load() - v4Before + v6.accepted.Load() - v6Before
		}).Should(gm.BeNumerically(">", 0))
		live, dead = v6, v4
		if v4.accepted.Load() > v4Before {
			live, dead = v4, v6
		}

		for key = nil; key == nil; {
			candidate, err := as.NewKey(ns, set, randString(20))
			gm.Expect(err).ToNot(gm.HaveOccurred())
			ptn, err := as.PartitionForRead(pclient.Cluster(), readPolicy(), candidate)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			node, err := ptn.GetNodeRead(pclient.Cluster())
			gm.Expect(err).ToNot(gm.HaveOccurred())
			if node.GetName() == proxied.GetName() {
				key = candidate
			}
		}
		gm.Expect(client.PutBins(nil, key, as.NewBin("idx", 1))).To(gm.Succeed())
	})

	gg.AfterEach(func() {
		if pclient != nil {
			pclient.Close()
			pclient = nil
		}
		if v4 != nil {
			v4.close()
		}
		if v6 != nil {
			v6.close()
		}
		if seedProxy != nil {
			seedProxy.close()
		}
		if key != nil {
			_, _ = client.Delete(nil, key)
		}
	})

	gg.It("must not time out again on that IP after the first timeout", func() {
		// live connections at the bottom of the pool, dead ones on top
		warmUpThrough(live, dead)
		warmUpThrough(dead, live)
		dead.silent.Store(true)

		_, err := pclient.Get(readPolicy(), key)
		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(errors.Is(err, as.ErrTimeout) || err.Matches(ast.TIMEOUT)).To(gm.BeTrue(), err.Error())

		for i := range followUps {
			rec, err := pclient.Get(readPolicy(), key)
			if err != nil {
				gg.Fail(fmt.Sprintf("follow-up read %d: %s", i, err.Error()))
			}
			gm.Expect(rec.Bins["idx"]).To(gm.Equal(1))
		}

		gm.Expect(proxied.GetHost().Name).To(gm.Equal("localhost"))
		gm.Expect(proxied.String()).To(gm.HaveSuffix("localhost:" + strconv.Itoa(proxied.GetHost().Port)))
	})
})
