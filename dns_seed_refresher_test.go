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
	"encoding/binary"
	"net"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aerospike/aerospike-client-go/v8/types"
	gg "github.com/onsi/ginkgo/v2"
	gm "github.com/onsi/gomega"
)

// DNS seed refresher tests cover the Java DnsSeedRefresherTest intent through
// newSeedRefresher and a loopback A-record server. Timeout-versus-deadline
// construction is already in seed_refresher_test.go.
var _ = gg.Describe("DNS seed refresher", gg.Label("discovery"), func() {
	var server *aRecordDNSServer

	gg.BeforeEach(func() {
		var err error
		server, err = startARecordDNSServer()
		gm.Expect(err).ToNot(gm.HaveOccurred())
	})

	gg.AfterEach(func() {
		if server != nil {
			server.close()
		}
	})

	gg.It("names the provider dns", func() {
		provider, err := NewDnsSeedCandidateProvider(DnsSeedCandidateProviderConfig{
			Names:   []string{"a.example.com"},
			Servers: []string{server.address()},
		})
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gm.Expect(seedProviderDisplayName(provider)).To(gm.Equal(seedProviderNameDns))
	})

	gg.It("fails start with SEED_DISCOVERY_FAILED when every name is NXDOMAIN and there are no constructor seeds", func() {
		refresher, _ := newDnsTendRefresher(server, DnsSeedCandidateProviderConfig{}, nil)

		seeds, err := refresher.start()

		gm.Expect(seeds).To(gm.BeNil())
		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Matches(types.SEED_DISCOVERY_FAILED)).To(gm.BeTrue())
		gm.Expect(err.Error()).To(gm.ContainSubstring("Seed candidate provider dns failed and no seed host is left"))
		gm.Expect(err.Error()).To(gm.ContainSubstring("DNS seed discovery failed for every name: a.example.com: NXDOMAIN; b.example.com: NXDOMAIN"))
	})

	gg.It("starts from constructor seeds when dns init fails", func() {
		staticSeeds := []*Host{NewHost("127.0.0.1", 1)}
		refresher, _ := newDnsTendRefresher(server, DnsSeedCandidateProviderConfig{}, staticSeeds)

		seeds, err := refresher.start()

		gm.Expect(err).ToNot(gm.HaveOccurred())
		gm.Expect(hostAddresses(seeds)).To(gm.Equal([]string{"127.0.0.1:1"}))
	})

	gg.It("fails start with SEED_DISCOVERY_FAILED in thread mode when every name is NXDOMAIN and there are no constructor seeds", func() {
		refresher, _ := newDnsThreadRefresher(server, DnsSeedCandidateProviderConfig{}, nil)
		defer refresher.close()

		seeds, err := refresher.start()

		gm.Expect(seeds).To(gm.BeNil())
		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Matches(types.SEED_DISCOVERY_FAILED)).To(gm.BeTrue())
		gm.Expect(err.Error()).To(gm.ContainSubstring("Seed candidate provider dns failed and no seed host is left"))
		gm.Expect(err.Error()).To(gm.ContainSubstring("DNS seed discovery failed for every name: a.example.com: NXDOMAIN; b.example.com: NXDOMAIN"))
	})

	gg.It("starts from constructor seeds in thread mode when dns init fails", func() {
		staticSeeds := []*Host{NewHost("127.0.0.1", 1)}
		refresher, _ := newDnsThreadRefresher(server, DnsSeedCandidateProviderConfig{}, staticSeeds)
		defer refresher.close()

		seeds, err := refresher.start()

		gm.Expect(err).ToNot(gm.HaveOccurred())
		gm.Expect(hostAddresses(seeds)).To(gm.Equal([]string{"127.0.0.1:1"}))
	})

	gg.It("uses timeout_ms for the first thread-mode lookup, not refresh_timeout_ms", func() {
		server.a("a.example.com", "10.0.0.2").slow(time.Second)
		refresher, recorder := mustThreadRefresher(dnsAProvider(server, 100*time.Millisecond), []*Host{NewHost("127.0.0.1", 1)}, 2*time.Second)
		defer refresher.close()

		began := time.Now()
		seeds, startErr := refresher.start()
		expectElapsedIn(time.Since(began), 50*time.Millisecond, 500*time.Millisecond)
		gm.Expect(startErr).ToNot(gm.HaveOccurred())
		gm.Expect(hostAddresses(seeds)).To(gm.Equal([]string{"127.0.0.1:1"}))
		gm.Expect(server.queryCount()).To(gm.BeNumerically(">=", 1))
		gm.Expect(recorder.count()).To(gm.Equal(0))
	})

	gg.It("uses timeout_ms on later thread-mode lookups, not refresh_timeout_ms", func() {
		server.a("a.example.com", "10.0.0.2")
		refresher, recorder := mustThreadRefresher(dnsAProvider(server, 80*time.Millisecond), nil, 2*time.Second)
		defer refresher.close()

		seeds, startErr := refresher.start()
		gm.Expect(startErr).ToNot(gm.HaveOccurred())
		gm.Expect(hostAddresses(seeds)).To(gm.Equal([]string{"10.0.0.2:3000"}))
		gm.Expect(recorder.count()).To(gm.Equal(0))
		queriesAfterStart := server.queryCount()
		gm.Expect(queriesAfterStart).To(gm.BeNumerically(">=", 1))

		server.clear()
		server.a("a.example.com", "10.0.0.3").slow(200 * time.Millisecond)
		refresher.requestUrgentRefresh()
		gm.Eventually(server.queryCount, "1s", "10ms").Should(gm.BeNumerically(">", queriesAfterStart))
		gm.Consistently(func() int { return recorder.count() }, "400ms", "20ms").Should(gm.Equal(0))
	})

	gg.It("bounds the first tend-mode lookup by timeout_ms, not refresh_timeout_ms", func() {
		server.a("a.example.com", "10.0.0.2").slow(time.Second)
		staticSeeds := []*Host{NewHost("127.0.0.1", 1)}
		refresher, recorder := newDnsTendRefresher(server, DnsSeedCandidateProviderConfig{
			Names:   []string{"a.example.com"},
			Timeout: 100 * time.Millisecond,
		}, staticSeeds)

		began := time.Now()
		seeds, err := refresher.start()
		expectElapsedIn(time.Since(began), 50*time.Millisecond, 500*time.Millisecond)
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gm.Expect(hostAddresses(seeds)).To(gm.Equal([]string{"127.0.0.1:1"}))
		gm.Expect(server.queryCount()).To(gm.BeNumerically(">=", 1))
		gm.Expect(recorder.count()).To(gm.Equal(0))
	})

	gg.It("returns IP literals from a successful init lookup", func() {
		server.a("a.example.com", "10.0.0.2")
		staticSeeds := []*Host{NewHost("127.0.0.1", 1)}
		refresher, _ := newDnsTendRefresher(server, DnsSeedCandidateProviderConfig{
			Names: []string{"a.example.com"},
			Port:  2,
		}, staticSeeds)

		seeds, err := refresher.start()

		gm.Expect(err).ToNot(gm.HaveOccurred())
		gm.Expect(hostAddresses(seeds)).To(gm.Equal([]string{"127.0.0.1:1", "10.0.0.2:2"}))
		for _, host := range seeds {
			gm.Expect(host.Name).ToNot(gm.Equal("a.example.com"))
			gm.Expect(net.ParseIP(host.Name)).ToNot(gm.BeNil())
		}
	})

	gg.It("keeps the previous seed list when every name becomes NXDOMAIN and recovers on the next good lookup", func() {
		server.a("a.example.com", "10.0.0.2").a("b.example.com", "10.0.0.3")
		refresher, recorder := newDnsTendRefresher(server, DnsSeedCandidateProviderConfig{}, nil)

		seeds, err := refresher.start()
		gm.Expect(err).ToNot(gm.HaveOccurred())
		gm.Expect(hostAddresses(seeds)).To(gm.Equal([]string{"10.0.0.2:3000", "10.0.0.3:3000"}))
		gm.Expect(recorder.count()).To(gm.BeZero())

		server.clear()
		refresher.tendTick(1)

		gm.Expect(recorder.count()).To(gm.BeZero())
		gm.Expect(refresher.overrunCount).To(gm.Equal(0))
		gm.Expect(refresher.tripped.Get()).To(gm.BeFalse())

		server.a("a.example.com", "10.0.0.4")
		refresher.tendTick(2)

		gm.Expect(hostAddresses(recorder.last())).To(gm.Equal([]string{"10.0.0.4:3000"}))
		gm.Expect(refresher.tripped.Get()).To(gm.BeFalse())
	})
})

func dnsAProvider(server *aRecordDNSServer, timeout time.Duration) SeedCandidateProvider {
	provider, err := NewDnsSeedCandidateProvider(DnsSeedCandidateProviderConfig{
		Names:   []string{"a.example.com"},
		Servers: []string{server.address()},
		Timeout: timeout,
	})
	gm.Expect(err).ToNot(gm.HaveOccurred())
	return provider
}

func newDnsTendRefresher(server *aRecordDNSServer, config DnsSeedCandidateProviderConfig, staticSeeds []*Host) (*seedRefresher, *publishRecorder) {
	return newDnsRefresher(server, config, staticSeeds, DiscoveryExecutionTend)
}

func newDnsThreadRefresher(server *aRecordDNSServer, config DnsSeedCandidateProviderConfig, staticSeeds []*Host) (*seedRefresher, *publishRecorder) {
	return newDnsRefresher(server, config, staticSeeds, DiscoveryExecutionThread)
}

func newDnsRefresher(server *aRecordDNSServer, config DnsSeedCandidateProviderConfig, staticSeeds []*Host, mode DiscoveryExecutionMode) (*seedRefresher, *publishRecorder) {
	if len(config.Names) == 0 {
		config.Names = []string{"a.example.com", "b.example.com"}
	}
	if len(config.Servers) == 0 {
		config.Servers = []string{server.address()}
	}

	provider, err := NewDnsSeedCandidateProvider(config)
	gm.Expect(err).ToNot(gm.HaveOccurred())
	if mode != DiscoveryExecutionTend {
		return mustThreadRefresher(provider, staticSeeds, 0)
	}

	policy := NewClientPolicy()
	policy.SeedProvider = provider
	policy.DiscoveryExecutionMode = DiscoveryExecutionTend
	policy.DiscoveryRefreshInterval = time.Second
	policy.TendInterval = time.Second
	recorder := &publishRecorder{}
	refresher, err := newSeedRefresher(policy, staticSeeds, recorder.publish)
	gm.Expect(err).ToNot(gm.HaveOccurred())
	return refresher, recorder
}

const (
	aRecordTypeA    = 1
	aRecordNOERROR  = 0
	aRecordNXDOMAIN = 3
)

// aRecordDNSServer is a loopback UDP DNS server that answers A queries.
// Unknown names return NXDOMAIN. AAAA for a name that has A records is
// NOERROR with no answers.
type aRecordDNSServer struct {
	conn    *net.UDPConn
	lock    sync.Mutex
	answers map[string][][]byte
	delay   time.Duration
	queries int
	done    chan struct{}
}

func startARecordDNSServer() (*aRecordDNSServer, error) {
	udpAddr, err := net.ResolveUDPAddr("udp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	conn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		return nil, err
	}
	server := &aRecordDNSServer{
		conn:    conn,
		answers: map[string][][]byte{},
		done:    make(chan struct{}),
	}
	go server.serve()
	return server, nil
}

func (server *aRecordDNSServer) address() string {
	return server.conn.LocalAddr().String()
}

func (server *aRecordDNSServer) a(name string, addresses ...string) *aRecordDNSServer {
	for _, address := range addresses {
		ip := net.ParseIP(address).To4()
		rr := append(encodeDNSName(name), stubAMeta(ip)...)
		key := aRecordKey(name, aRecordTypeA)
		server.lock.Lock()
		server.answers[key] = append(server.answers[key], rr)
		server.lock.Unlock()
	}
	return server
}

// slow delays every later answer by delay.
func (server *aRecordDNSServer) slow(delay time.Duration) *aRecordDNSServer {
	server.lock.Lock()
	server.delay = delay
	server.lock.Unlock()
	return server
}

func (server *aRecordDNSServer) queryCount() int {
	server.lock.Lock()
	defer server.lock.Unlock()
	return server.queries
}

func (server *aRecordDNSServer) clear() {
	server.lock.Lock()
	server.answers = map[string][][]byte{}
	server.lock.Unlock()
}

func (server *aRecordDNSServer) close() {
	_ = server.conn.Close()
	<-server.done
}

func (server *aRecordDNSServer) serve() {
	defer close(server.done)
	buf := make([]byte, 2048)
	for {
		n, remote, err := server.conn.ReadFromUDP(buf)
		if err != nil {
			return
		}
		msg := append([]byte(nil), buf[:n]...)
		qname, qtype, qstart, qend, ok := parseARecordQuestion(msg)
		if !ok {
			continue
		}
		key := aRecordKey(qname, qtype)
		server.lock.Lock()
		server.queries++
		answers := append([][]byte(nil), server.answers[key]...)
		rcode := aRecordNOERROR
		if len(answers) == 0 && !server.hasNameLocked(qname) {
			rcode = aRecordNXDOMAIN
		}
		delay := server.delay
		server.lock.Unlock()
		if delay > 0 {
			time.Sleep(delay)
		}

		header := make([]byte, 12)
		copy(header[0:2], msg[0:2])
		flags := uint16(0x8400 | 0x0080 | rcode)
		if len(msg) >= 4 {
			flags |= binary.BigEndian.Uint16(msg[2:4]) & 0x0100
		}
		binary.BigEndian.PutUint16(header[2:4], flags)
		binary.BigEndian.PutUint16(header[4:6], 1)
		if rcode != aRecordNOERROR {
			answers = nil
		}
		binary.BigEndian.PutUint16(header[6:8], uint16(len(answers)))

		out := append(header, msg[qstart:qend]...)
		for _, rr := range answers {
			out = append(out, rr...)
		}
		_, _ = server.conn.WriteToUDP(out, remote)
	}
}

func (server *aRecordDNSServer) hasNameLocked(name string) bool {
	prefix := aRecordKey(name, 0)
	prefix = prefix[:strings.LastIndexByte(prefix, '/')+1]
	for key := range server.answers {
		if strings.HasPrefix(key, prefix) {
			return true
		}
	}
	return false
}

func aRecordKey(name string, qtype int) string {
	n := strings.ToLower(name)
	if !strings.HasSuffix(n, ".") {
		n += "."
	}
	return n + "/" + strconv.Itoa(qtype)
}

func stubAMeta(ip net.IP) []byte {
	meta := make([]byte, 10)
	binary.BigEndian.PutUint16(meta[0:2], aRecordTypeA)
	binary.BigEndian.PutUint16(meta[2:4], 1)
	binary.BigEndian.PutUint32(meta[4:8], 60)
	binary.BigEndian.PutUint16(meta[8:10], uint16(len(ip)))
	return append(meta, ip...)
}

func encodeDNSName(name string) []byte {
	var out []byte
	for _, label := range strings.Split(name, ".") {
		if label == "" {
			continue
		}
		out = append(out, byte(len(label)))
		out = append(out, label...)
	}
	return append(out, 0)
}

func parseARecordQuestion(msg []byte) (qname string, qtype, qstart, qend int, ok bool) {
	if len(msg) < 12 {
		return "", 0, 0, 0, false
	}
	name, offset, parsed := decodeDNSName(msg, 12)
	if !parsed || offset+4 > len(msg) {
		return "", 0, 0, 0, false
	}
	return name, int(binary.BigEndian.Uint16(msg[offset : offset+2])), 12, offset + 4, true
}

func decodeDNSName(msg []byte, offset int) (string, int, bool) {
	var labels []string
	jumped := false
	end := offset
	for hops := 0; hops < 20; hops++ {
		if offset >= len(msg) {
			return "", 0, false
		}
		length := int(msg[offset])
		if length == 0 {
			offset++
			if !jumped {
				end = offset
			}
			return strings.Join(labels, ".") + ".", end, true
		}
		if length&0xC0 == 0xC0 {
			if offset+1 >= len(msg) {
				return "", 0, false
			}
			if !jumped {
				end = offset + 2
				jumped = true
			}
			offset = int(binary.BigEndian.Uint16(msg[offset:offset+2]) & 0x3FFF)
			continue
		}
		offset++
		if offset+length > len(msg) {
			return "", 0, false
		}
		labels = append(labels, string(msg[offset:offset+length]))
		offset += length
	}
	return "", 0, false
}

// The dns environment of aerospike-client-conformance (envs/dns.sh) runs two
// nodes, a standalone node C and a CoreDNS server for zone dns.test. Each node
// advertises its reachable address as its alternate access address.
const (
	dnsEnvSeedsName     = "seeds.dns.test"
	dnsEnvChangeName    = "_change._tcp.dns.test"
	dnsEnvRefreshFailed = "Seed refresh by provider dns failed; keeping the current seeds: "
)

type dnsEnv struct {
	providerEnvCluster
	server, config, script string
	hostC                  string
	portC                  int
}

func (env dnsEnv) provider(t *testing.T, name string, recordType DnsRecordType) SeedCandidateProvider {
	t.Helper()
	provider, err := NewDnsSeedCandidateProvider(DnsSeedCandidateProviderConfig{
		Names:      []string{name},
		RecordType: recordType,
		Port:       env.port,
		Servers:    []string{env.server},
	})
	if err != nil {
		t.Fatal(err)
	}
	return provider
}

// runScript runs a verb of the environment's script.
func (env dnsEnv) runScript(t *testing.T, verb ...string) {
	t.Helper()
	if output, err := exec.Command(env.script, verb...).CombinedOutput(); err != nil {
		t.Fatalf("%s %v: %v\n%s", env.script, verb, err, output)
	}
}

// waitResolves waits until name resolves to exactly want, so the next case
// starts on the zone it expects.
func (env dnsEnv) waitResolves(t *testing.T, name string, recordType DnsRecordType, want []string) {
	t.Helper()
	want = slices.Sorted(slices.Values(want))
	provider := env.provider(t, name, recordType)
	var resolved []string
	if !waitUntil(providerEnvWait, func() bool {
		hosts, err := provider.RefreshSeedCandidates(&SeedCandidateContext{})
		resolved = slices.Sorted(slices.Values(hostAddresses(hosts)))
		return err == nil && slices.Equal(resolved, want)
	}) {
		t.Fatalf("%s resolved to %v, want %v", name, resolved, want)
	}
}

// requireChangedRecordPickedUp points the SRV record at node C and checks that
// refreshes in the given mode publish it while the cluster keeps serving. Tend
// mode refreshes on the tend goroutine and starts no refresh goroutine.
func (env dnsEnv) requireChangedRecordPickedUp(t *testing.T, mode DiscoveryExecutionMode) {
	t.Helper()
	policy := env.policy(env.provider(t, dnsEnvChangeName, DnsRecordTypeSRV))
	policy.DiscoveryExecutionMode = mode
	client := newProviderEnvClient(t, policy)
	requireSeeds(t, client, env.seeds()...)
	env.requireServes(t, client)

	env.runScript(t, "set-change-srv", "node-c")
	t.Cleanup(func() {
		env.runScript(t, "set-change-srv", "node-a", "node-b")
		env.waitResolves(t, dnsEnvChangeName, DnsRecordTypeSRV, env.seeds())
	})
	requireSeeds(t, client, NewHost(env.hostC, env.portC).String())
	env.requireServes(t, client)
	if refreshGoroutine := client.cluster.seedRefresher.loopStarted.Get(); refreshGoroutine != (mode == DiscoveryExecutionThread) {
		t.Errorf("refresh goroutine started %t in %v mode, want it only in thread mode", refreshGoroutine, mode)
	}
}

// TestDnsEnv runs the DNS provider against the dns environment of
// aerospike-client-conformance. Skips unless DNS_SERVER is set, as it is by
// the environment's values file.
func TestDnsEnv(t *testing.T) {
	if strings.TrimSpace(os.Getenv("DNS_SERVER")) == "" {
		t.Skip("set DNS_SERVER by running in the aerospike-client-conformance dns environment")
	}
	env := dnsEnv{
		providerEnvCluster: loadProviderEnvCluster(t, "dns"),
		server:             requiredEnvValue(t, "DNS_SERVER"),
		config:             requiredEnvValue(t, "CLIENT_CONFIG"),
		script:             requiredEnvValue(t, "ENV_CTL"),
		hostC:              requiredEnvValue(t, "NODE_C_HOST"),
		portC:              requiredEnvPort(t, "NODE_C_PORT"),
	}

	t.Run("both nodes join through A records", func(t *testing.T) {
		client := newProviderEnvClient(t, env.policy(env.provider(t, dnsEnvSeedsName, DnsRecordTypeA)))
		requireSeeds(t, client, env.seeds()...)
		env.requireServes(t, client)
	})

	t.Run("a DNS outage keeps the client serving", func(t *testing.T) {
		client := newProviderEnvClient(t, env.policy(env.provider(t, dnsEnvSeedsName, DnsRecordTypeA)))
		env.requireServes(t, client)
		logs, stop := startLogCapture()
		t.Cleanup(stop)

		env.runScript(t, "stop-dns")
		t.Cleanup(func() {
			env.runScript(t, "start-dns")
			env.waitResolves(t, dnsEnvSeedsName, DnsRecordTypeA, env.seeds())
		})
		for _, failure := range waitForLines(t, logs, dnsEnvRefreshFailed, 3) {
			if !strings.Contains(failure, "DNS seed discovery failed for every name: "+dnsEnvSeedsName) {
				t.Errorf("refresh failure %q, want every name of %s failed", failure, dnsEnvSeedsName)
			}
		}
		requireSeeds(t, client, env.seeds()...)
		env.requireServes(t, client)
	})

	t.Run("both nodes join through A records configured from YAML", func(t *testing.T) {
		useProviderEnvConfig(t, env.config)
		client := newProviderEnvClient(t, NewClientPolicy())
		if provider := client.cluster.clientPolicy.Load().SeedProvider; seedProviderDisplayName(provider) != seedProviderNameDns {
			t.Fatalf("seed provider %T, want the dns provider from %s", provider, env.config)
		}
		requireSeeds(t, client, env.seeds()...)
		env.requireServes(t, client)
	})

	t.Run("a changed SRV record is picked up in thread mode", func(t *testing.T) {
		env.requireChangedRecordPickedUp(t, DiscoveryExecutionThread)
	})

	t.Run("a changed SRV record is picked up in tend mode", func(t *testing.T) {
		env.requireChangedRecordPickedUp(t, DiscoveryExecutionTend)
	})
}
