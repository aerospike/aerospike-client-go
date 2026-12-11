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
	"errors"
	"fmt"
	"net"
	"os"
	"sort"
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

// These specs run against an Enterprise server whose `protocols` setting is
// chosen by test/tls/run_tls13.sh, and skip unless TLS13_SERVER is set.
// The blacklist spec refuses client.crt for the rest of the server's life,
// so the script runs it last.
var _ = gg.Describe("Real TLS 1.3 server", func() {
	var allows12, allows13 bool

	env := func(name string) string {
		v := os.Getenv(name)
		gm.Expect(v).ToNot(gm.BeEmpty(), name+" is not set")
		return v
	}

	gg.BeforeEach(func() {
		server := os.Getenv("TLS13_SERVER")
		if server == "" {
			gg.Skip("TLS13_SERVER is not set; run test/tls/run_tls13.sh")
		}
		allows12 = strings.Contains(server, "TLSv1.2")
		allows13 = strings.Contains(server, "TLSv1.3")
	})

	oneLine := func(text string, max int) string {
		text = strings.Join(strings.Fields(text), " ")
		if len(text) > max {
			text = text[:max] + "..."
		}
		return text
	}

	report := func(format string, args ...any) {
		fmt.Fprintln(gg.GinkgoWriter, "TLS13-RESULT "+oneLine(fmt.Sprintf(format, args...), 600))
	}

	tlsConfig := func(name string, minVersion, maxVersion uint16) *tls.Config {
		dir := env("TLS13_DIR")
		ca, err := os.ReadFile(dir + "/ca.crt")
		gm.Expect(err).ToNot(gm.HaveOccurred())
		roots := x509.NewCertPool()
		gm.Expect(roots.AppendCertsFromPEM(ca)).To(gm.BeTrue())
		cert, err := tls.LoadX509KeyPair(dir+"/"+name+".crt", dir+"/"+name+".key")
		gm.Expect(err).ToNot(gm.HaveOccurred())
		return &tls.Config{
			RootCAs:      roots,
			Certificates: []tls.Certificate{cert},
			MinVersion:   minVersion,
			MaxVersion:   maxVersion,
		}
	}

	seed := func() *as.Host {
		port, err := strconv.Atoi(env("TLS13_PORT"))
		gm.Expect(err).ToNot(gm.HaveOccurred())
		h := as.NewHost(env("TLS13_HOST"), port)
		h.TLSName = env("TLS13_NAME")
		return h
	}

	clientPolicy := func(cfg *tls.Config) *as.ClientPolicy {
		cp := as.NewClientPolicy()
		cp.TlsConfig = cfg
		cp.Timeout = 5 * time.Second
		cp.FailIfNotConnected = true
		return cp
	}

	key := func(name string) *as.Key {
		k, err := as.NewKey(env("TLS13_NAMESPACE"), "tls13", name)
		gm.Expect(err).ToNot(gm.HaveOccurred())
		return k
	}

	// load writes and reads back count records from eight goroutines.
	load := func(client *as.Client, tag string, count int) error {
		var wg sync.WaitGroup
		errs := make(chan error, 8)
		for worker := 0; worker < 8; worker++ {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				defer gg.GinkgoRecover()
				for i := 0; i < count/8; i++ {
					k := key(fmt.Sprintf("%s-%d-%d", tag, worker, i))
					if err := client.PutBins(nil, k, as.NewBin("v", i)); err != nil {
						errs <- err
						return
					}
					rec, err := client.Get(nil, k)
					if err != nil {
						errs <- err
						return
					}
					if rec.Bins["v"] != i {
						errs <- fmt.Errorf("record %d-%d did not round-trip", worker, i)
						return
					}
				}
			}(worker)
		}
		wg.Wait()
		close(errs)
		return <-errs
	}

	// connectAndLoad connects with cfg and runs a load; the error is the
	// connection error, with the handshake's own error when the client has one.
	connectAndLoad := func(tag string, cfg *tls.Config) error {
		client, err := as.NewClientWithPolicyAndHost(clientPolicy(cfg), seed())
		if err != nil {
			if _, cerr := as.NewConnection(clientPolicy(cfg), seed()); cerr != nil {
				return fmt.Errorf("%v <- %v", err, cerr)
			}
			return err
		}
		defer client.Close()
		return load(client, tag, 400)
	}

	negotiated := func(cfg *tls.Config) uint16 {
		cfg = cfg.Clone()
		cfg.ServerName = env("TLS13_NAME")
		conn, err := tls.Dial("tcp", net.JoinHostPort(env("TLS13_HOST"), env("TLS13_PORT")), cfg)
		gm.Expect(err).ToNot(gm.HaveOccurred())
		defer conn.Close()
		return conn.ConnectionState().Version
	}

	versionName := func(v uint16) string {
		switch v {
		case tls.VersionTLS13:
			return "TLSv1.3"
		case tls.VersionTLS12:
			return "TLSv1.2"
		}
		return fmt.Sprintf("0x%x", v)
	}

	gg.It("default settings use the newest version the server allows", func() {
		cfg := tlsConfig("client", 0, 0)
		outcome := connectAndLoad("default", cfg)
		version := negotiated(cfg)
		report("check=versions-default server12=%v server13=%v version=%s outcome=%v", allows12, allows13, versionName(version), outcome)

		gm.Expect(outcome).ToNot(gm.HaveOccurred())
		want := uint16(tls.VersionTLS12)
		if allows13 {
			want = tls.VersionTLS13
		}
		gm.Expect(version).To(gm.Equal(want))
		gm.Expect(cfg.MinVersion).To(gm.BeZero())
		gm.Expect(cfg.MaxVersion).To(gm.BeZero())
	})

	gg.It("a client limited to one version connects only where it is allowed", func() {
		for _, c := range []struct {
			name     string
			min, max uint16
			allowed  bool
		}{
			{"only13", tls.VersionTLS13, tls.VersionTLS13, allows13},
			{"only12", tls.VersionTLS12, tls.VersionTLS12, allows12},
			{"both", tls.VersionTLS12, tls.VersionTLS13, true},
		} {
			outcome := connectAndLoad(c.name, tlsConfig("client", c.min, c.max))
			report("check=versions-limited client=%s server12=%v server13=%v outcome=%v", c.name, allows12, allows13, outcome)
			if c.allowed {
				gm.Expect(outcome).ToNot(gm.HaveOccurred(), c.name)
			} else {
				gm.Expect(outcome).To(gm.HaveOccurred(), c.name)
				gm.Expect(strings.ToLower(outcome.Error())).To(gm.ContainSubstring("protocol version"), c.name)
			}
		}
	})

	gg.It("a refused client certificate leaves no write in doubt that the server never read", func() {
		client, err := as.NewClientWithPolicyAndHost(clientPolicy(tlsConfig("client", 0, 0)), seed())
		gm.Expect(err).ToNot(gm.HaveOccurred())
		defer client.Close()
		checker, err := as.NewClientWithPolicyAndHost(clientPolicy(tlsConfig("checker", 0, 0)), seed())
		gm.Expect(err).ToNot(gm.HaveOccurred())
		defer checker.Close()

		// A light load, so the client holds a few connections.
		var stop atomic.Bool
		lightDone := make(chan struct{})
		go func() {
			defer close(lightDone)
			for i := 0; !stop.Load(); i++ {
				_ = client.PutBins(nil, key("light"), as.NewBin("v", i))
				time.Sleep(20 * time.Millisecond)
			}
		}()
		time.Sleep(time.Second)

		// The server reads the blacklist again every second (tls-refresh-period 1).
		blacklist, ferr := os.OpenFile(env("TLS13_DIR")+"/blacklist.txt", os.O_APPEND|os.O_WRONLY, 0)
		gm.Expect(ferr).ToNot(gm.HaveOccurred())
		_, ferr = fmt.Fprintln(blacklist, env("TLS13_CLIENT_SERIAL"))
		gm.Expect(ferr).ToNot(gm.HaveOccurred())
		gm.Expect(blacklist.Close()).To(gm.Succeed())
		time.Sleep(3 * time.Second)

		// The load rises, and the client opens connections for it. Each worker
		// writes at most once per pace, so runs that fail fast make no more writes.
		const workers, burst, pace = 64, 5 * time.Second, 25 * time.Millisecond
		var ok, failed atomic.Int64
		var mu sync.Mutex
		var inDoubt []string
		kinds := map[string]int{}
		samples := map[string]string{}
		ends := time.Now().Add(burst)
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				// Longer than the burst, so a write on an accepted connection is
				// answered and not ended by a client timeout, which would be in doubt
				// with good reason.
				policy := as.NewWritePolicy(0, 0)
				policy.TotalTimeout = 15 * time.Second
				policy.SocketTimeout = 15 * time.Second
				ticker := time.NewTicker(pace)
				defer ticker.Stop()
				for i := 0; time.Now().Before(ends); i++ {
					<-ticker.C
					name := fmt.Sprintf("burst-%d-%d", w, i)
					err := client.PutBins(policy, key(name), as.NewBin("v", 1))
					if err == nil {
						ok.Add(1)
						continue
					}
					failed.Add(1)
					code := types.ResultCode(0)
					var ae *as.AerospikeError
					if errors.As(err, &ae) {
						code = ae.ResultCode
					}
					kind := fmt.Sprintf("code=%v in_doubt=%v", code, err.IsInDoubt())
					mu.Lock()
					if err.IsInDoubt() {
						inDoubt = append(inDoubt, name)
					}
					kinds[kind]++
					if _, seen := samples[kind]; !seen {
						samples[kind] = oneLine(err.Error(), 400)
					}
					mu.Unlock()
				}
			}(w)
		}
		wg.Wait()
		stop.Store(true)
		<-lightDone

		// A write in doubt that the server does not have was never read by it.
		neverRead := 0
		for _, name := range inDoubt {
			_, err := checker.Get(nil, key(name))
			if err == nil {
				continue
			}
			gm.Expect(err.Matches(types.KEY_NOT_FOUND_ERROR)).To(gm.BeTrue(), err.Error())
			neverRead++
		}
		report("check=refused-certificate server12=%v server13=%v ok=%d failed=%d in_doubt=%d in_doubt_never_read=%d",
			allows12, allows13, ok.Load(), failed.Load(), len(inDoubt), neverRead)
		names := make([]string, 0, len(kinds))
		for k := range kinds {
			names = append(names, k)
		}
		sort.Strings(names)
		for _, k := range names {
			fmt.Fprintf(gg.GinkgoWriter, "TLS13-SAMPLE %s count=%d %s\n", k, kinds[k], samples[k])
		}

		// The server does refuse the certificate by now.
		refused, err := as.NewClientWithPolicyAndHost(clientPolicy(tlsConfig("client", 0, 0)), seed())
		if refused != nil {
			refused.Close()
		}
		gm.Expect(err).To(gm.HaveOccurred(), "the blacklist did not take effect: a new client connected")
		gm.Expect(neverRead).To(gm.BeZero(), "writes were reported in doubt that the server never read")
	})
})
