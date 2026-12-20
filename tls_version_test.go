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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	as "github.com/aerospike/aerospike-client-go/v8"
	"github.com/aerospike/aerospike-client-go/v8/types"

	gg "github.com/onsi/ginkgo/v2"
	gm "github.com/onsi/gomega"
)

const tlsProxyName = "localhost"

func tlsTestCertificate(isCA bool) (tls.Certificate, *x509.Certificate) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	gm.Expect(err).ToNot(gm.HaveOccurred())

	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano()),
		Subject:               pkix.Name{CommonName: tlsProxyName},
		DNSNames:              []string{tlsProxyName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  isCA,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	gm.Expect(err).ToNot(gm.HaveOccurred())
	cert, err := x509.ParseCertificate(der)
	gm.Expect(err).ToNot(gm.HaveOccurred())

	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: cert}, cert
}

// tlsTestProxy terminates TLS and relays plain traffic to the test server.
type tlsTestProxy struct {
	ln     net.Listener
	target string
	cert   *x509.Certificate

	// number of connections still to refuse after the handshake; negative refuses all
	reject   atomic.Int64
	rejected atomic.Int64
	// connections whose first request is the client's `node` confirmation
	confirmations atomic.Int64
	// drop the next command sent on a connection that has already relayed a response
	dropUsed atomic.Bool
	dropped  atomic.Int64

	mu       sync.Mutex
	versions []uint16
	hsErrs   []error
	conns    []net.Conn
}

func newTLSTestProxy(minVersion, maxVersion uint16, clientAuth tls.ClientAuthType) *tlsTestProxy {
	serverCert, cert := tlsTestCertificate(true)
	p := &tlsTestProxy{
		target: net.JoinHostPort(*host, strconv.Itoa(*port)),
		cert:   cert,
	}

	cfg := &tls.Config{
		Certificates: []tls.Certificate{serverCert},
		MinVersion:   minVersion,
		MaxVersion:   maxVersion,
		ClientAuth:   clientAuth,
		VerifyConnection: func(tls.ConnectionState) error {
			for {
				n := p.reject.Load()
				if n == 0 {
					return nil
				}
				if n < 0 || p.reject.CompareAndSwap(n, n-1) {
					p.rejected.Add(1)
					return errors.New("client refused")
				}
			}
		},
	}

	ln, err := tls.Listen("tcp", "127.0.0.1:0", cfg)
	gm.Expect(err).ToNot(gm.HaveOccurred())
	p.ln = ln

	go p.serve()
	return p
}

func (p *tlsTestProxy) host() *as.Host {
	h := as.NewHost("127.0.0.1", p.ln.Addr().(*net.TCPAddr).Port)
	h.TLSName = tlsProxyName
	return h
}

func (p *tlsTestProxy) track(c net.Conn) {
	p.mu.Lock()
	p.conns = append(p.conns, c)
	p.mu.Unlock()
}

func (p *tlsTestProxy) serve() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.track(c)
		go p.relay(c.(*tls.Conn))
	}
}

func (p *tlsTestProxy) relay(c *tls.Conn) {
	err := c.Handshake()
	p.mu.Lock()
	if err != nil {
		p.hsErrs = append(p.hsErrs, err)
	} else {
		p.versions = append(p.versions, c.ConnectionState().Version)
	}
	p.mu.Unlock()
	if err != nil {
		c.Close()
		return
	}

	backend, err := net.Dial("tcp", p.target)
	if err != nil {
		c.Close()
		return
	}
	p.track(backend)

	var responded atomic.Bool
	go func() {
		buf := make([]byte, 64*1024)
		for {
			n, err := backend.Read(buf)
			if n > 0 {
				if _, werr := c.Write(buf[:n]); werr != nil {
					break
				}
				responded.Store(true)
			}
			if err != nil {
				break
			}
		}
		c.Close()
	}()

	buf := make([]byte, 64*1024)
	for first := true; ; first = false {
		n, err := c.Read(buf)
		if first && n == 13 && buf[1] == 1 && string(buf[8:n]) == "node\n" {
			p.confirmations.Add(1)
		}
		if n >= 2 && buf[0] == 2 && buf[1] == 3 && responded.Load() && p.dropUsed.CompareAndSwap(true, false) {
			p.dropped.Add(1)
			c.NetConn().Close()
			break
		}
		if n > 0 {
			if _, werr := backend.Write(buf[:n]); werr != nil {
				break
			}
		}
		if err != nil {
			break
		}
	}
	backend.Close()
}

func (p *tlsTestProxy) negotiated() []uint16 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]uint16(nil), p.versions...)
}

func (p *tlsTestProxy) handshakeErrors() []error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]error(nil), p.hsErrs...)
}

func (p *tlsTestProxy) Close() {
	p.ln.Close()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		c.Close()
	}
}

var _ = gg.Describe("TLS version negotiation and certificate rejection", func() {
	var ns = *namespace
	var set = randString(50)

	var clientCert tls.Certificate
	var proxy *tlsTestProxy
	var tlsClient *as.Client

	gg.BeforeEach(func() {
		if tlsConfig != nil || *hosts != "" || *user != "" {
			gg.Skip("requires a single plain-text seed without security; the test proxy terminates TLS itself")
		}
		clientCert, _ = tlsTestCertificate(false)
	})

	gg.AfterEach(func() {
		if tlsClient != nil {
			tlsClient.Close()
			tlsClient = nil
		}
		if proxy != nil {
			proxy.Close()
			proxy = nil
		}
	})

	clientTLSConfig := func() *tls.Config {
		roots := x509.NewCertPool()
		roots.AddCert(proxy.cert)
		return &tls.Config{
			RootCAs:      roots,
			Certificates: []tls.Certificate{clientCert},
		}
	}

	connect := func(cfg *tls.Config) (*as.Client, as.Error) {
		cp := as.NewClientPolicy()
		cp.TlsConfig = cfg
		cp.Timeout = 5 * time.Second
		return as.NewClientWithPolicyAndHost(cp, proxy.host())
	}

	putGet := func(c *as.Client) {
		key, err := as.NewKey(ns, set, randString(20))
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gm.Expect(c.PutBins(nil, key, as.NewBin("v", 1))).ToNot(gm.HaveOccurred())
		rec, err := c.Get(nil, key)
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gm.Expect(rec.Bins["v"]).To(gm.Equal(1))
	}

	expectAllVersions := func(version uint16) {
		versions := proxy.negotiated()
		gm.Expect(versions).ToNot(gm.BeEmpty())
		for _, v := range versions {
			gm.Expect(v).To(gm.Equal(version))
		}
	}

	gg.Context("version negotiation", func() {

		gg.It("must negotiate TLS 1.3 with a default config against a TLS 1.3 server", func() {
			proxy = newTLSTestProxy(tls.VersionTLS13, tls.VersionTLS13, tls.NoClientCert)
			cfg := clientTLSConfig()

			var err as.Error
			tlsClient, err = connect(cfg)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			putGet(tlsClient)

			expectAllVersions(tls.VersionTLS13)
			gm.Expect(cfg.MinVersion).To(gm.BeZero())
			gm.Expect(cfg.MaxVersion).To(gm.BeZero())
			gm.Expect(cfg.CipherSuites).To(gm.BeNil())
		})

		gg.It("must negotiate TLS 1.2 with a default config against a TLS 1.2-only server", func() {
			proxy = newTLSTestProxy(tls.VersionTLS12, tls.VersionTLS12, tls.NoClientCert)
			cfg := clientTLSConfig()

			var err as.Error
			tlsClient, err = connect(cfg)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			putGet(tlsClient)

			expectAllVersions(tls.VersionTLS12)
			gm.Expect(cfg.MinVersion).To(gm.BeZero())
			gm.Expect(cfg.MaxVersion).To(gm.BeZero())
		})

		gg.It("must fail with a TLS protocol error when MinVersion is TLS 1.3 and the server only supports TLS 1.2", func() {
			proxy = newTLSTestProxy(tls.VersionTLS12, tls.VersionTLS12, tls.NoClientCert)
			cfg := clientTLSConfig()
			cfg.MinVersion = tls.VersionTLS13

			cp := as.NewClientPolicy()
			cp.TlsConfig = cfg
			conn, err := as.NewConnection(cp, proxy.host())
			gm.Expect(err).To(gm.HaveOccurred())
			gm.Expect(conn).To(gm.BeNil())
			gm.Expect(err.Error()).To(gm.ContainSubstring("protocol version"))

			_, err = connect(cfg)
			gm.Expect(err).To(gm.HaveOccurred())

			gm.Expect(proxy.negotiated()).To(gm.BeEmpty())
			gm.Expect(proxy.handshakeErrors()).ToNot(gm.BeEmpty())
			gm.Expect(cfg.MinVersion).To(gm.Equal(uint16(tls.VersionTLS13)))
			gm.Expect(cfg.MaxVersion).To(gm.BeZero())
		})

		gg.It("must connect with MinVersion TLS 1.3 to a TLS 1.3 server", func() {
			proxy = newTLSTestProxy(tls.VersionTLS12, tls.VersionTLS13, tls.NoClientCert)
			cfg := clientTLSConfig()
			cfg.MinVersion = tls.VersionTLS13

			var err as.Error
			tlsClient, err = connect(cfg)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			putGet(tlsClient)

			expectAllVersions(tls.VersionTLS13)
		})
	})

	gg.It("must not mark a write in doubt when every new connection fails during setup", func() {
		proxy = newTLSTestProxy(tls.VersionTLS12, tls.VersionTLS12, tls.RequireAnyClientCert)

		var err as.Error
		tlsClient, err = connect(clientTLSConfig())
		gm.Expect(err).ToNot(gm.HaveOccurred())
		expectAllVersions(tls.VersionTLS12)

		key, err := as.NewKey(ns, set, randString(20))
		gm.Expect(err).ToNot(gm.HaveOccurred())

		proxy.reject.Store(-1)
		wp := as.NewWritePolicy(0, 0)
		wp.MaxRetries = 3
		wp.TotalTimeout = 300 * time.Millisecond
		wp.SleepBetweenRetries = time.Millisecond
		err = tlsClient.PutBins(wp, key, as.NewBin("v", 1))
		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Matches(types.TIMEOUT, types.MAX_RETRIES_EXCEEDED)).To(gm.BeTrue())
		gm.Expect(err.IsInDoubt()).To(gm.BeFalse())
		gm.Expect(proxy.rejected.Load()).To(gm.BeNumerically(">=", 1))
	})

	gg.Context("new connections over TLS 1.3", func() {

		connectTo := func(clientAuth tls.ClientAuthType, withCert bool) {
			proxy = newTLSTestProxy(tls.VersionTLS13, tls.VersionTLS13, clientAuth)
			cfg := clientTLSConfig()
			if !withCert {
				cfg.Certificates = nil
			}
			var err as.Error
			tlsClient, err = connect(cfg)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			expectAllVersions(tls.VersionTLS13)
		}

		gg.It("must be confirmed with a node request when the client presents a certificate", func() {
			connectTo(tls.RequireAnyClientCert, true)
			before := proxy.confirmations.Load()
			putGet(tlsClient)
			gm.Expect(proxy.confirmations.Load()).To(gm.BeNumerically(">", before))
		})

		gg.It("must not be confirmed when the client presents no certificate", func() {
			connectTo(tls.RequestClientCert, false)
			putGet(tlsClient)
			gm.Expect(proxy.confirmations.Load()).To(gm.BeZero())
		})

		gg.It("must not be confirmed when the server does not ask for a certificate", func() {
			connectTo(tls.NoClientCert, true)
			putGet(tlsClient)
			gm.Expect(proxy.confirmations.Load()).To(gm.BeZero())
		})
	})

	gg.It("must not confirm new connections over TLS 1.2", func() {
		proxy = newTLSTestProxy(tls.VersionTLS12, tls.VersionTLS12, tls.RequireAnyClientCert)
		var err as.Error
		tlsClient, err = connect(clientTLSConfig())
		gm.Expect(err).ToNot(gm.HaveOccurred())
		putGet(tlsClient)
		expectAllVersions(tls.VersionTLS12)
		gm.Expect(proxy.confirmations.Load()).To(gm.BeZero())
	})

	writePolicy := func(maxRetries int, totalTimeout time.Duration) *as.WritePolicy {
		wp := as.NewWritePolicy(0, 0)
		wp.MaxRetries = maxRetries
		wp.TotalTimeout = totalTimeout
		wp.SocketTimeout = time.Second
		wp.SleepBetweenRetries = time.Millisecond
		return wp
	}

	batchPolicy := func(maxRetries int, totalTimeout time.Duration) *as.BatchPolicy {
		bp := as.NewBatchPolicy()
		bp.MaxRetries = maxRetries
		bp.TotalTimeout = totalTimeout
		bp.SocketTimeout = time.Second
		bp.SleepBetweenRetries = time.Millisecond
		return bp
	}

	batchWrites := func() []as.BatchRecordIfc {
		records := make([]as.BatchRecordIfc, 3)
		for i := range records {
			k, err := as.NewKey(ns, set, randString(20))
			gm.Expect(err).ToNot(gm.HaveOccurred())
			records[i] = as.NewBatchWrite(nil, k, as.PutOp(as.NewBin("v", i)))
		}
		return records
	}

	// With a certificate the refusal fails the confirmation of the new connection;
	// without one it reaches the command as an alert on its first read.
	for _, withCert := range []bool{true, false} {
		withCert := withCert
		name := "client connection refused after a TLS 1.3 handshake, client without a certificate"
		clientAuth := tls.RequestClientCert
		if withCert {
			name = "client certificate refused after a TLS 1.3 handshake"
			clientAuth = tls.RequireAnyClientCert
		}

		gg.Context(name, func() {

			var key *as.Key

			gg.BeforeEach(func() {
				proxy = newTLSTestProxy(tls.VersionTLS13, tls.VersionTLS13, clientAuth)
				cfg := clientTLSConfig()
				if !withCert {
					cfg.Certificates = nil
				}

				var err as.Error
				tlsClient, err = connect(cfg)
				gm.Expect(err).ToNot(gm.HaveOccurred())
				expectAllVersions(tls.VersionTLS13)

				key, err = as.NewKey(ns, set, randString(20))
				gm.Expect(err).ToNot(gm.HaveOccurred())
			})

			expectAllRejected := func(err as.Error) {
				gm.Expect(err).To(gm.HaveOccurred())
				gm.Expect(err.IsInDoubt()).To(gm.BeFalse())
				if withCert {
					gm.Expect(err.Matches(types.MAX_RETRIES_EXCEEDED, types.TIMEOUT)).To(gm.BeTrue())
					gm.Expect(err.Error()).ToNot(gm.ContainSubstring("ResultCode: NETWORK_ERROR"))
				} else {
					gm.Expect(err.Matches(types.MAX_RETRIES_EXCEEDED)).To(gm.BeTrue())
					gm.Expect(strings.Count(err.Error(), "ResultCode: NETWORK_ERROR")).To(gm.Equal(3))
				}
				gm.Expect(proxy.rejected.Load()).To(gm.BeNumerically(">=", 1))
			}

			gg.It("must retry a Put on a new connection and succeed when only the first connection is rejected", func() {
				proxy.reject.Store(1)

				err := tlsClient.PutBins(writePolicy(3, 5*time.Second), key, as.NewBin("v", 7))
				gm.Expect(err).ToNot(gm.HaveOccurred())
				gm.Expect(proxy.rejected.Load()).To(gm.Equal(int64(1)))

				rec, err := tlsClient.Get(nil, key)
				gm.Expect(err).ToNot(gm.HaveOccurred())
				gm.Expect(rec.Bins["v"]).To(gm.Equal(7))
			})

			gg.It("must return a Put error that is not in doubt when every connection is rejected", func() {
				proxy.reject.Store(-1)

				err := tlsClient.PutBins(writePolicy(3, 2*time.Second), key, as.NewBin("v", 7))
				expectAllRejected(err)

				_, err = client.Get(nil, key)
				gm.Expect(err).To(gm.HaveOccurred())
				gm.Expect(err.Matches(types.KEY_NOT_FOUND_ERROR)).To(gm.BeTrue(), err.Error())
			})

			gg.It("must stop retrying at TotalTimeout and not be in doubt when every connection is rejected", func() {
				proxy.reject.Store(-1)

				start := time.Now()
				err := tlsClient.PutBins(writePolicy(1000000, 300*time.Millisecond), key, as.NewBin("v", 7))
				gm.Expect(time.Since(start)).To(gm.BeNumerically("<", 5*time.Second))
				gm.Expect(err).To(gm.HaveOccurred())
				gm.Expect(err.IsInDoubt()).To(gm.BeFalse())
				gm.Expect(err.Matches(types.TIMEOUT)).To(gm.BeTrue())
				gm.Expect(proxy.rejected.Load()).To(gm.BeNumerically(">=", 1))
			})

			gg.It("must retry a batch write on a new connection and succeed when only the first connection is rejected", func() {
				proxy.reject.Store(1)

				records := batchWrites()
				err := tlsClient.BatchOperate(batchPolicy(3, 5*time.Second), records)
				gm.Expect(err).ToNot(gm.HaveOccurred())
				gm.Expect(proxy.rejected.Load()).To(gm.Equal(int64(1)))
				for _, r := range records {
					br := r.BatchRec()
					gm.Expect(br.ResultCode).To(gm.Equal(types.OK))
					gm.Expect(br.InDoubt).To(gm.BeFalse())
				}
			})

			gg.It("must return a batch write error that is not in doubt when every connection is rejected", func() {
				proxy.reject.Store(-1)

				records := batchWrites()
				err := tlsClient.BatchOperate(batchPolicy(3, 2*time.Second), records)
				expectAllRejected(err)
				for _, r := range records {
					br := r.BatchRec()
					gm.Expect(br.ResultCode).ToNot(gm.Equal(types.OK))
					gm.Expect(br.InDoubt).To(gm.BeFalse())
				}
			})

			gg.It("must still mark a write in doubt for a network error after the connection received a response", func() {
				wp := writePolicy(0, 5*time.Second)
				gm.Expect(tlsClient.PutBins(wp, key, as.NewBin("v", 1))).ToNot(gm.HaveOccurred())

				proxy.dropUsed.Store(true)
				err := tlsClient.PutBins(wp, key, as.NewBin("v", 2))
				gm.Expect(err).To(gm.HaveOccurred())
				gm.Expect(proxy.dropped.Load()).To(gm.Equal(int64(1)))
				gm.Expect(err.Matches(types.NETWORK_ERROR)).To(gm.BeTrue())
				gm.Expect(err.IsInDoubt()).To(gm.BeTrue())
				gm.Expect(proxy.rejected.Load()).To(gm.BeZero())
			})
		})
	}
})
