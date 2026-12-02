//go:build !app_engine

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
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	as "github.com/aerospike/aerospike-client-go/v8"
	"github.com/aerospike/aerospike-client-go/v8/types"

	gg "github.com/onsi/ginkgo/v2"
	gm "github.com/onsi/gomega"
)

const (
	protoTypeMessage = 3
	msgHeaderSize    = 22
	info3Last        = 1
)

// serverTimeoutProxy forwards connections to a node and, when enabled, rewrites
// every per-record KEY_NOT_FOUND (and optionally OK) in a message reply into a
// server TIMEOUT.
type serverTimeoutProxy struct {
	listener  net.Listener
	upstream  string
	rewrite   atomic.Bool
	rewriteOK atomic.Bool

	requests     atomic.Int64
	clientCloses atomic.Int64

	mu    sync.Mutex
	conns []net.Conn
}

func newServerTimeoutProxy(upstream string) *serverTimeoutProxy {
	// listen on the local interface that routes to the upstream
	probe, err := net.Dial("tcp", upstream)
	gm.Expect(err).ToNot(gm.HaveOccurred())
	local := probe.LocalAddr().(*net.TCPAddr).IP
	probe.Close()

	listener, err := net.Listen("tcp", net.JoinHostPort(local.String(), "0"))
	gm.Expect(err).ToNot(gm.HaveOccurred())

	proxy := &serverTimeoutProxy{listener: listener, upstream: upstream}
	go proxy.serve()
	return proxy
}

func (proxy *serverTimeoutProxy) host(tlsName string) *as.Host {
	addr := proxy.listener.Addr().(*net.TCPAddr)
	return &as.Host{Name: addr.IP.String(), Port: addr.Port, TLSName: tlsName}
}

func (proxy *serverTimeoutProxy) port() int {
	return proxy.listener.Addr().(*net.TCPAddr).Port
}

func (proxy *serverTimeoutProxy) serve() {
	for {
		clientSide, err := proxy.listener.Accept()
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

		go proxy.forward(clientSide, nodeSide, true)
		go proxy.forward(nodeSide, clientSide, false)
	}
}

func (proxy *serverTimeoutProxy) forward(from, to net.Conn, fromClient bool) {
	defer to.Close()

	var isMessage bool
	for {
		header := make([]byte, 8)
		if _, err := io.ReadFull(from, header); err != nil {
			if fromClient && isMessage {
				proxy.clientCloses.Add(1)
			}
			return
		}
		body := make([]byte, binary.BigEndian.Uint64(header)&0xFFFFFFFFFFFF)
		if _, err := io.ReadFull(from, body); err != nil {
			return
		}

		if header[1] == protoTypeMessage {
			isMessage = true
			if fromClient {
				proxy.requests.Add(1)
			} else if proxy.rewrite.Load() {
				body = rewriteToTimeout(body, proxy.rewriteOK.Load())
				var size [8]byte
				binary.BigEndian.PutUint64(size[:], uint64(len(body)))
				copy(header[2:], size[2:])
			}
		}

		if _, err := to.Write(append(header, body...)); err != nil {
			return
		}
	}
}

// rewriteToTimeout walks the record headers of a single reply or a batch
// stream and turns KEY_NOT_FOUND, and OK when includeOK is set, into TIMEOUT.
// A rewritten row loses its ops, as a real server TIMEOUT row has none.
func rewriteToTimeout(body []byte, includeOK bool) []byte {
	out := make([]byte, 0, len(body))
	offset := 0
	for offset+msgHeaderSize <= len(body) {
		rowStart := offset
		header := body[offset : offset+msgHeaderSize]
		code := types.ResultCode(header[5])
		last := header[3]&info3Last != 0
		fields := int(binary.BigEndian.Uint16(header[18:]))
		ops := int(binary.BigEndian.Uint16(header[20:]))

		offset += msgHeaderSize
		for i := 0; i < fields; i++ {
			offset += 4 + int(binary.BigEndian.Uint32(body[offset:]))
		}
		fieldsEnd := offset
		for i := 0; i < ops; i++ {
			offset += 4 + int(binary.BigEndian.Uint32(body[offset:]))
		}

		if !last && (code == types.KEY_NOT_FOUND_ERROR || (includeOK && code == types.OK)) {
			rewritten := append([]byte(nil), header...)
			rewritten[5] = byte(types.TIMEOUT)
			binary.BigEndian.PutUint16(rewritten[20:], 0)
			out = append(out, rewritten...)
			out = append(out, body[rowStart+msgHeaderSize:fieldsEnd]...)
		} else {
			out = append(out, body[rowStart:offset]...)
		}
		if last {
			break
		}
	}
	return append(out, body[offset:]...)
}

func (proxy *serverTimeoutProxy) close() {
	proxy.listener.Close()
	proxy.mu.Lock()
	defer proxy.mu.Unlock()
	for _, conn := range proxy.conns {
		conn.Close()
	}
}

const serverTimeoutUDFBody = `function noop(rec)
  return 1
end
`

var serverTimeoutUDFOnce sync.Once

func ensureServerTimeoutUDF() {
	serverTimeoutUDFOnce.Do(func() {
		t, err := client.RegisterUDF(nil, []byte(serverTimeoutUDFBody), "server_timeout_udf.lua", as.LUA)
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gm.Expect(<-t.OnComplete()).ToNot(gm.HaveOccurred())
	})
}

var _ = gg.Describe("Server TIMEOUT on batch records", func() {

	var ns = *namespace
	var set = randString(50)
	var proxy *serverTimeoutProxy
	var pclient *as.Client
	var proxied *as.Node

	batchPolicy := func() *as.BatchPolicy {
		bp := as.NewBatchPolicy()
		bp.TotalTimeout = 5 * time.Second
		bp.SocketTimeout = 2 * time.Second
		bp.MaxRetries = 2
		bp.TimeoutDelay = 0
		return bp
	}

	// missing keys served by the proxied node, so the server answers KEY_NOT_FOUND
	missingKeys := func(count int) []*as.Key {
		keys := make([]*as.Key, 0, count)
		for len(keys) < count {
			candidate, err := as.NewKey(ns, set, randString(20))
			gm.Expect(err).ToNot(gm.HaveOccurred())
			ptn, err := as.PartitionForRead(pclient.Cluster(), &batchPolicy().BasePolicy, candidate)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			node, err := ptn.GetNodeRead(pclient.Cluster())
			gm.Expect(err).ToNot(gm.HaveOccurred())
			if node.GetName() == proxied.GetName() {
				keys = append(keys, candidate)
			}
		}
		return keys
	}

	// runs op with TIMEOUT injection and checks it was sent once and kept its connection
	expectOneRequestNoCloseRewriting := func(includeOK bool, op func()) {
		requests := proxy.requests.Load()
		closes := proxy.clientCloses.Load()

		proxy.rewriteOK.Store(includeOK)
		proxy.rewrite.Store(true)
		op()
		proxy.rewrite.Store(false)
		proxy.rewriteOK.Store(false)

		// let a client-side close reach the proxy
		time.Sleep(200 * time.Millisecond)
		gm.Expect(proxy.requests.Load()-requests).To(gm.Equal(int64(1)), "the command was retried")
		gm.Expect(proxy.clientCloses.Load()-closes).To(gm.BeZero(), "a connection was closed")
	}

	expectOneRequestNoClose := func(op func()) {
		expectOneRequestNoCloseRewriting(false, op)
	}

	expectServerTimeout := func(err as.Error) {
		gm.Expect(err).To(gm.HaveOccurred())
		ae := &as.AerospikeError{}
		gm.Expect(errors.As(err, &ae)).To(gm.BeTrue())
		gm.Expect(ae.ResultCode).To(gm.Equal(types.TIMEOUT))
		gm.Expect(err.Matches(types.MAX_RETRIES_EXCEEDED)).To(gm.BeFalse())
	}

	gg.BeforeEach(func() {
		if tlsConfig != nil {
			gg.Skip("the proxy cannot rewrite TLS traffic")
		}

		seed := dbHosts[0]
		proxy = newServerTimeoutProxy(net.JoinHostPort(seed.Name, strconv.Itoa(seed.Port)))

		cp := *clientPolicy
		cp.MinConnectionsPerNode = 0
		cp.FailIfNotConnected = true
		// peers advertise addresses the test host can't reach, so seed the other nodes directly
		seeds := append([]*as.Host{proxy.host(seed.TLSName)}, dbHosts[1:]...)
		var err error
		pclient, err = as.NewClientWithPolicyAndHost(&cp, seeds...)
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gm.Expect(pclient.GetNodes()).To(gm.HaveLen(len(client.GetNodes())))

		proxied = nil
		for _, n := range pclient.GetNodes() {
			if n.GetHost().Port == proxy.port() {
				proxied = n
			}
		}
		gm.Expect(proxied).ToNot(gm.BeNil())
	})

	gg.AfterEach(func() {
		if pclient != nil {
			pclient.Close()
		}
		if proxy != nil {
			proxy.close()
		}
	})

	for _, count := range []int{1, 2} {
		count := count

		gg.It("BatchGet must return the server TIMEOUT without a retry or a closed connection for "+strconv.Itoa(count)+" record(s)", func() {
			keys := missingKeys(count)
			expectOneRequestNoClose(func() {
				records, err := pclient.BatchGet(batchPolicy(), keys)
				expectServerTimeout(err)
				for _, rec := range records {
					gm.Expect(rec).To(gm.BeNil())
				}
			})
		})

		gg.It("BatchExists must return the server TIMEOUT without a retry or a closed connection for "+strconv.Itoa(count)+" record(s)", func() {
			keys := missingKeys(count)
			expectOneRequestNoClose(func() {
				_, err := pclient.BatchExists(batchPolicy(), keys)
				expectServerTimeout(err)
			})
		})

		gg.It("BatchGetOperate must return the server TIMEOUT without a retry or a closed connection for "+strconv.Itoa(count)+" record(s)", func() {
			keys := missingKeys(count)
			expectOneRequestNoClose(func() {
				_, err := pclient.BatchGetOperate(batchPolicy(), keys, as.GetOp())
				expectServerTimeout(err)
			})
		})

		gg.It("BatchGetHeader must return the server TIMEOUT without a retry or a closed connection for "+strconv.Itoa(count)+" record(s)", func() {
			keys := missingKeys(count)
			expectOneRequestNoClose(func() {
				_, err := pclient.BatchGetHeader(batchPolicy(), keys)
				expectServerTimeout(err)
			})
		})

		gg.It("BatchGetObjects must return the server TIMEOUT without a retry or a closed connection for "+strconv.Itoa(count)+" record(s)", func() {
			if !batchGetObjectsSupported {
				gg.Skip("BatchGetObjects needs reflection")
			}
			keys := missingKeys(count)
			expectOneRequestNoClose(func() {
				expectServerTimeout(batchGetObjectsForServerTimeout(pclient, batchPolicy(), keys))
			})
		})

		gg.It("BatchDelete must mark each record TIMEOUT without a retry or a closed connection for "+strconv.Itoa(count)+" record(s)", func() {
			keys := missingKeys(count)
			var records []*as.BatchRecord
			expectOneRequestNoClose(func() {
				var err as.Error
				records, err = pclient.BatchDelete(batchPolicy(), nil, keys)
				gm.Expect(err).ToNot(gm.HaveOccurred())
			})
			gm.Expect(records).To(gm.HaveLen(count))
			for _, rec := range records {
				gm.Expect(rec.ResultCode).To(gm.Equal(types.TIMEOUT))
				gm.Expect(rec.InDoubt).To(gm.BeTrue())
			}
		})

		gg.It("BatchExecute must mark each record TIMEOUT without a retry or a closed connection for "+strconv.Itoa(count)+" record(s)", func() {
			ensureServerTimeoutUDF()
			keys := missingKeys(count)
			var records []*as.BatchRecord
			// a UDF on a missing record succeeds, so turn its OK rows into TIMEOUT
			expectOneRequestNoCloseRewriting(true, func() {
				var err as.Error
				records, err = pclient.BatchExecute(batchPolicy(), nil, keys, "server_timeout_udf", "noop")
				gm.Expect(err).ToNot(gm.HaveOccurred())
			})
			gm.Expect(records).To(gm.HaveLen(count))
			for _, rec := range records {
				gm.Expect(rec.ResultCode).To(gm.Equal(types.TIMEOUT))
				gm.Expect(rec.InDoubt).To(gm.BeTrue())
			}
		})

		gg.It("BatchOperate must mark each record TIMEOUT without a retry or a closed connection for "+strconv.Itoa(count)+" record(s)", func() {
			keys := missingKeys(count)
			records := make([]as.BatchRecordIfc, count)
			for i, key := range keys {
				records[i] = as.NewBatchRead(nil, key, nil)
			}
			expectOneRequestNoClose(func() {
				gm.Expect(pclient.BatchOperate(batchPolicy(), records)).To(gm.Succeed())
			})
			for _, rec := range records {
				gm.Expect(rec.BatchRec().ResultCode).To(gm.Equal(types.TIMEOUT))
			}
		})

		gg.It("BatchGetComplex must mark each record TIMEOUT without a retry or a closed connection for "+strconv.Itoa(count)+" record(s)", func() {
			keys := missingKeys(count)
			records := make([]*as.BatchRead, count)
			for i, key := range keys {
				records[i] = as.NewBatchRead(nil, key, nil)
			}
			expectOneRequestNoClose(func() {
				gm.Expect(pclient.BatchGetComplex(batchPolicy(), records)).To(gm.Succeed())
			})
			for _, rec := range records {
				gm.Expect(rec.ResultCode).To(gm.Equal(types.TIMEOUT))
			}
		})
	}

	gg.It("Put must retry a server TIMEOUT on the same replica and connection", func() {
		key := missingKeys(1)[0]
		policy := as.NewWritePolicy(0, 0)
		policy.TotalTimeout = 5 * time.Second
		policy.SocketTimeout = 2 * time.Second
		policy.MaxRetries = 2
		policy.SleepBetweenRetries = 0

		cmd, err := as.NewWriteCommand(pclient.Cluster(), policy, key, []*as.Bin{as.NewBin("value", 1)}, nil)
		gm.Expect(err).ToNot(gm.HaveOccurred())
		defer func() { _, _ = client.Delete(nil, key) }()

		requests := proxy.requests.Load()
		closes := proxy.clientCloses.Load()
		// a successful write replies OK, so turn it into TIMEOUT
		proxy.rewriteOK.Store(true)
		proxy.rewrite.Store(true)
		execErr := cmd.Execute()
		proxy.rewrite.Store(false)
		proxy.rewriteOK.Store(false)
		time.Sleep(200 * time.Millisecond)

		gm.Expect(execErr).To(gm.HaveOccurred())
		gm.Expect(execErr.Matches(types.TIMEOUT)).To(gm.BeTrue())
		gm.Expect(proxy.requests.Load() - requests).To(gm.BeNumerically(">", 1))
		gm.Expect(cmd.RetrySequence()).To(gm.BeZero(), "the retry moved to another replica")
		gm.Expect(proxy.clientCloses.Load()-closes).To(gm.BeZero(), "a connection was closed")
	})

	gg.It("Get must retry a server TIMEOUT on the same connection", func() {
		key := missingKeys(1)[0]
		policy := as.NewPolicy()
		policy.TotalTimeout = 5 * time.Second
		policy.SocketTimeout = 2 * time.Second
		policy.MaxRetries = 2
		policy.SleepBetweenRetries = 0
		// AP read retries move to the next replica, which is not behind the proxy
		policy.ReplicaPolicy = as.MASTER

		requests := proxy.requests.Load()
		closes := proxy.clientCloses.Load()
		proxy.rewrite.Store(true)
		_, err := pclient.Get(policy, key)
		proxy.rewrite.Store(false)
		time.Sleep(200 * time.Millisecond)

		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Matches(types.TIMEOUT)).To(gm.BeTrue())
		gm.Expect(proxy.requests.Load() - requests).To(gm.BeNumerically(">", 1))
		gm.Expect(proxy.clientCloses.Load()-closes).To(gm.BeZero(), "a connection was closed")
	})
})
