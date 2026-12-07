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
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gg "github.com/onsi/ginkgo/v2"
	gm "github.com/onsi/gomega"

	"github.com/aerospike/aerospike-client-go/v8/internal/discovery/aws"
	"github.com/aerospike/aerospike-client-go/v8/types"
)

// Clock gap used by the timeout specs: plugin timeout_ms < delayed body <
// refresh_timeout_ms. A leftover-seed result with elapsed in
// [awsPluginTimeout/2, awsTimedOutMax) means I/O used timeout_ms. Getting
// 10.0.0.2/10.0.0.3 means I/O waited for the body (refresh_timeout_ms).
const (
	awsPluginTimeout = 80 * time.Millisecond
	awsFrameworkWait = 2 * time.Second
	awsSlowReply     = time.Second
	awsTimedOutMax   = 500 * time.Millisecond
)

// AWS tags seed refresher tests cover the Java AwsTagsSeedRefresherTest
// I/O contract through newSeedRefresher and a sequenced DescribeInstances
// stub. Timeout-versus-deadline construction is in seed_refresher_test.go.
var _ = gg.Describe("AWS tags seed refresher", gg.Label("discovery"), func() {

	gg.It("reports the display name aws-tags", func() {
		provider := newAwsStubProvider("", 0)
		gm.Expect(seedProviderDisplayName(provider)).To(gm.Equal(seedProviderNameAwsTags))
	})

	gg.It("rejects tend mode because the provider cannot take a deadline", func() {
		server := startDescribeInstancesStub(describeOne("10.0.0.2"))
		defer server.Close()

		provider := newAwsStubProvider(server.URL, 0)
		policy := NewClientPolicy()
		policy.SeedProvider = provider
		policy.DiscoveryExecutionMode = DiscoveryExecutionTend

		_, err := newSeedRefresher(policy, []*Host{NewHost("127.0.0.1", 1)}, func([]*Host) {})
		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Matches(types.PARAMETER_ERROR)).To(gm.BeTrue())
		gm.Expect(err.Error()).To(gm.ContainSubstring("Seed candidate provider aws-tags does not support a deadline and cannot run in tend execution mode. Use thread execution mode"))
		gm.Expect(server.callCount()).To(gm.Equal(0))
	})

	gg.Context("thread-mode start", func() {
		gg.It("merges DescribeInstances hosts with constructor seeds", func() {
			server := startDescribeInstancesStub(describeOne("10.0.0.2"))
			defer server.Close()

			refresher, recorder := mustThreadRefresher(newAwsStubProvider(server.URL, 0), []*Host{NewHost("10.0.0.1", 3000)}, 0)
			defer refresher.close()

			seeds, err := refresher.start()
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(hostAddresses(seeds)).To(gm.Equal([]string{"10.0.0.1:3000", "10.0.0.2:3000"}))
			gm.Expect(server.callCount()).To(gm.Equal(1))
			gm.Expect(recorder.count()).To(gm.Equal(0))
		})

		gg.It("fails with SEED_DISCOVERY_FAILED when DescribeInstances times out and there are no constructor seeds", func() {
			silent := mustListenLocal()
			defer silent.Close()

			refresher, recorder := mustThreadRefresher(newAwsStubProvider("http://"+silent.Addr().String(), awsPluginTimeout), nil, awsFrameworkWait)
			defer refresher.close()

			began := time.Now()
			seeds, startErr := refresher.start()
			expectElapsedIn(time.Since(began), awsPluginTimeout/2, awsTimedOutMax)
			gm.Expect(seeds).To(gm.BeNil())
			gm.Expect(startErr).ToNot(gm.BeNil())
			gm.Expect(startErr.Matches(types.SEED_DISCOVERY_FAILED)).To(gm.BeTrue())
			gm.Expect(startErr.Error()).To(gm.ContainSubstring("Seed candidate provider aws-tags failed and no seed host is left (merge_policy " +
				refresher.mergePolicy.String() + ", configured seeds: 0)\n  AWS EC2 seed provider: DescribeInstances timed out after 80ms"))
			gm.Expect(startErr.Error()).ToNot(gm.ContainSubstring("the initial refresh did not finish within"))
			gm.Expect(recorder.count()).To(gm.Equal(0))
		})

		gg.It("starts from constructor seeds when DescribeInstances times out", func() {
			silent := mustListenLocal()
			defer silent.Close()

			refresher, recorder := mustThreadRefresher(newAwsStubProvider("http://"+silent.Addr().String(), awsPluginTimeout), []*Host{NewHost("127.0.0.1", 1)}, awsFrameworkWait)
			defer refresher.close()

			began := time.Now()
			seeds, err := refresher.start()
			expectElapsedIn(time.Since(began), awsPluginTimeout/2, awsTimedOutMax)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(hostAddresses(seeds)).To(gm.Equal([]string{"127.0.0.1:1"}))
			gm.Expect(recorder.count()).To(gm.Equal(0))
		})
	})

	gg.Context("thread-mode I/O uses timeout_ms", func() {
		gg.It("times out the first refresh at timeout_ms, not refresh_timeout_ms", func() {
			server := startSequencedDescribeStub(
				describeReply{delay: awsSlowReply, body: describeOne("10.0.0.2")},
			)
			defer server.Close()

			refresher, recorder := mustThreadRefresher(newAwsStubProvider(server.URL, awsPluginTimeout), []*Host{NewHost("10.0.0.1", 3000)}, awsFrameworkWait)
			defer refresher.close()

			began := time.Now()
			seeds, startErr := refresher.start()
			expectElapsedIn(time.Since(began), awsPluginTimeout/2, awsTimedOutMax)
			gm.Expect(startErr).ToNot(gm.HaveOccurred())
			gm.Expect(hostAddresses(seeds)).To(gm.Equal([]string{"10.0.0.1:3000"}))
			gm.Expect(server.callCount()).To(gm.Equal(1))
			gm.Expect(recorder.count()).To(gm.Equal(0))
		})

		gg.It("times out later refreshes at timeout_ms, not refresh_timeout_ms", func() {
			server := startSequencedDescribeStub(
				describeReply{body: describeOne("10.0.0.2")},
				describeReply{delay: awsSlowReply, body: describeOne("10.0.0.3")},
			)
			defer server.Close()

			refresher, recorder := mustThreadRefresher(newAwsStubProvider(server.URL, awsPluginTimeout), []*Host{NewHost("10.0.0.1", 3000)}, awsFrameworkWait)
			defer refresher.close()

			seeds, startErr := refresher.start()
			gm.Expect(startErr).ToNot(gm.HaveOccurred())
			gm.Expect(hostAddresses(seeds)).To(gm.Equal([]string{"10.0.0.1:3000", "10.0.0.2:3000"}))
			gm.Expect(server.callCount()).To(gm.Equal(1))
			gm.Expect(recorder.count()).To(gm.Equal(0))

			refresher.requestUrgentRefresh()
			gm.Eventually(func() int { return server.callCount() }, "1s", "10ms").Should(gm.Equal(2))
			gm.Consistently(func() []string { return hostAddresses(recorder.last()) }, awsSlowReply+200*time.Millisecond, "20ms").ShouldNot(gm.ContainElement("10.0.0.3:3000"))
			gm.Expect(recorder.count()).To(gm.Equal(0))
		})

		gg.It("does not cap later timeout_ms to the refresh interval", func() {
			const (
				interval           = 50 * time.Millisecond
				pluginTimeout      = 250 * time.Millisecond
				slowerThanInterval = 150 * time.Millisecond
			)
			server := startSequencedDescribeStub(
				describeReply{body: describeOne("10.0.0.2")},
				describeReply{delay: slowerThanInterval, body: describeOne("10.0.0.3")},
			)
			defer server.Close()

			policy := threadClientPolicy(newAwsStubProvider(server.URL, pluginTimeout), 0)
			policy.DiscoveryRefreshInterval = interval
			policy.TendInterval = 10 * time.Millisecond
			recorder := &publishRecorder{}
			refresher, err := newSeedRefresher(policy, []*Host{NewHost("10.0.0.1", 3000)}, recorder.publish)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			refresher.activate()
			defer refresher.close()

			seeds, startErr := refresher.start()
			gm.Expect(startErr).ToNot(gm.HaveOccurred())
			gm.Expect(hostAddresses(seeds)).To(gm.Equal([]string{"10.0.0.1:3000", "10.0.0.2:3000"}))
			gm.Expect(server.callCount()).To(gm.Equal(1))
			gm.Expect(recorder.count()).To(gm.Equal(0))

			gm.Eventually(func() int { return server.callCount() }, "1s", "20ms").Should(gm.BeNumerically(">=", 2))
			gm.Eventually(func() []string { return hostAddresses(recorder.last()) }, "2s", "20ms").Should(gm.Equal([]string{"10.0.0.1:3000", "10.0.0.3:3000"}))
		})
	})
})

func awsStubCredentials() *AwsCredentials {
	return &AwsCredentials{AccessKeyID: "AKIDEXAMPLE", SecretAccessKey: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"}
}

func newAwsStubProvider(endpoint string, timeout time.Duration) SeedCandidateProvider {
	provider, err := NewAwsEc2TagSeedCandidateProvider(AwsEc2TagSeedCandidateProviderConfig{
		Region:      "us-east-1",
		Filters:     []AwsFilter{{Name: "tag:aerospike-cluster", Values: []string{"prod-a"}}},
		Endpoint:    endpoint,
		Timeout:     timeout,
		Credentials: awsStubCredentials(),
	})
	gm.Expect(err).ToNot(gm.HaveOccurred())
	return provider
}

type describeReply struct {
	delay time.Duration
	body  string
}

type describeStub struct {
	*httptest.Server
	mu    sync.Mutex
	calls int
}

func (stub *describeStub) callCount() int {
	stub.mu.Lock()
	defer stub.mu.Unlock()
	return stub.calls
}

func startDescribeInstancesStub(body string) *describeStub {
	return startSequencedDescribeStub(describeReply{body: body})
}

func startSequencedDescribeStub(replies ...describeReply) *describeStub {
	stub := &describeStub{}
	stub.Server = httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		_, _ = io.ReadAll(req.Body)
		stub.mu.Lock()
		n := stub.calls
		stub.calls++
		stub.mu.Unlock()
		if n >= len(replies) {
			n = len(replies) - 1
		}
		reply := replies[n]
		if reply.delay > 0 {
			time.Sleep(reply.delay)
		}
		writer.Header().Set("Content-Type", "text/xml")
		writer.WriteHeader(http.StatusOK)
		_, _ = writer.Write([]byte(reply.body))
	}))
	return stub
}

func describeOne(privateIP string) string {
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?>`)
	b.WriteString(`<DescribeInstancesResponse xmlns="http://ec2.amazonaws.com/doc/2016-11-15/">`)
	b.WriteString(`<reservationSet><item><instancesSet><item>`)
	b.WriteString(`<privateIpAddress>` + privateIP + `</privateIpAddress>`)
	b.WriteString(`<networkInterfaceSet><item><privateIpAddress>192.0.2.254</privateIpAddress></item></networkInterfaceSet>`)
	b.WriteString(`</item></instancesSet></item></reservationSet>`)
	b.WriteString(`</DescribeInstancesResponse>`)
	return b.String()
}

// The aws-tags environment of aerospike-client-conformance (envs/aws-tags.sh)
// runs two nodes and a stub EC2 endpoint that returns both as running
// instances. Each node advertises a private address the IP map translates.
const (
	awsEnvTagKey         = "aerospike-cluster"
	awsEnvTagValue       = "prod-a"
	awsEnvTimeout        = 50 * time.Millisecond
	awsEnvColdCallDelay  = 700 * time.Millisecond
	awsEnvErrorRequestID = "ea966190-f9aa-478e-9ede-example"
	awsEnvRefreshFailed  = "Seed refresh by provider aws-tags failed; keeping the current seeds: "
)

type awsTagsEnv struct {
	providerEnvCluster
	endpoint, stubControl, region, config string
	secretKey, sessionToken               string
	privateA, privateB                    string
}

// ec2StubRequest is one DescribeInstances request the stub recorded.
type ec2StubRequest struct {
	Params             map[string]string `json:"params"`
	AuthorizationValid bool              `json:"authorization_valid"`
	Signature          string            `json:"signature"`
}

func (env awsTagsEnv) provider(t *testing.T, timeout time.Duration) SeedCandidateProvider {
	t.Helper()
	provider, err := NewAwsEc2TagSeedCandidateProvider(AwsEc2TagSeedCandidateProviderConfig{
		Region:   env.region,
		Filters:  []AwsFilter{AwsTagFilter(awsEnvTagKey, awsEnvTagValue)},
		Port:     env.port,
		Timeout:  timeout,
		Endpoint: env.endpoint,
	})
	if err != nil {
		t.Fatal(err)
	}
	return provider
}

// policy maps each node's advertised private address to its reachable one.
func (env awsTagsEnv) policy(provider SeedCandidateProvider) *ClientPolicy {
	policy := env.providerEnvCluster.policy(provider)
	policy.IpMap = map[string]string{env.privateA: env.hostA, env.privateB: env.hostB}
	return policy
}

// postStub posts body to path of the stub's control API.
func (env awsTagsEnv) postStub(t *testing.T, path, body string) {
	t.Helper()
	response, err := http.Post(env.stubControl+"/"+path, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		reply, _ := io.ReadAll(response.Body)
		t.Fatalf("stub EC2 %s: HTTP %d %s", path, response.StatusCode, reply)
	}
}

// resetStub restores the stub's instances, answers and recorded requests, and
// makes it answer again when the test ends.
func (env awsTagsEnv) resetStub(t *testing.T) {
	t.Helper()
	env.postStub(t, "reset", "")
	t.Cleanup(func() { env.setStubSettings(t, `{"mode": "answer"}`) })
}

// setStubSettings changes the stub's mode or reply delay.
func (env awsTagsEnv) setStubSettings(t *testing.T, settings string) {
	t.Helper()
	env.postStub(t, "settings", settings)
}

func (env awsTagsEnv) stubRequests(t *testing.T) []ec2StubRequest {
	t.Helper()
	response, err := http.Get(env.stubControl + "/requests")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var requests []ec2StubRequest
	if err := json.NewDecoder(response.Body).Decode(&requests); err != nil {
		t.Fatal(err)
	}
	return requests
}

// requireHangOverruns checks that refreshes against an endpoint that never
// answers time out at awsEnvTimeout, are reported as overruns, keep the seeds
// and leave the cluster serving. Thread mode keeps calling the provider past
// the three overruns that disable it in tend mode.
func (env awsTagsEnv) requireHangOverruns(t *testing.T, client *Client) {
	t.Helper()
	requireSeeds(t, client, env.seeds()...)
	env.requireServes(t, client)
	logs, stop := startLogCapture()
	t.Cleanup(stop)
	env.setStubSettings(t, `{"mode": "hang"}`)

	for _, failure := range waitForLines(t, logs, awsEnvRefreshFailed, 4) {
		if !strings.Contains(failure, "AWS EC2 seed provider: DescribeInstances timed out after 50ms") {
			t.Errorf("refresh failure %q, want a 50ms DescribeInstances timeout", failure)
		}
	}
	waitForLines(t, logs, "exceeding refresh timeout "+awsEnvTimeout.String(), 1)
	requireSeeds(t, client, env.seeds()...)
	env.requireServes(t, client)
}

// TestAwsTagsEnv runs the AWS EC2 tag provider against the aws-tags
// environment of aerospike-client-conformance. Skips unless EC2_ENDPOINT is
// set, as it is by the environment's values file.
func TestAwsTagsEnv(t *testing.T) {
	if strings.TrimSpace(os.Getenv("EC2_ENDPOINT")) == "" {
		t.Skip("set EC2_ENDPOINT by running in the aerospike-client-conformance aws-tags environment")
	}
	env := awsTagsEnv{
		providerEnvCluster: loadProviderEnvCluster(t, "aws-tags"),
		endpoint:           requiredEnvValue(t, "EC2_ENDPOINT"),
		stubControl:        requiredEnvValue(t, "EC2_STUB_CONTROL"),
		region:             requiredEnvValue(t, "AWS_REGION"),
		config:             requiredEnvValue(t, "CLIENT_CONFIG"),
		secretKey:          requiredEnvValue(t, "AWS_SECRET_ACCESS_KEY"),
		sessionToken:       requiredEnvValue(t, "AWS_SESSION_TOKEN"),
		privateA:           requiredEnvValue(t, "NODE_A_ADVERTISED_HOST"),
		privateB:           requiredEnvValue(t, "NODE_B_ADVERTISED_HOST"),
	}

	t.Run("both nodes join through signed DescribeInstances requests", func(t *testing.T) {
		env.resetStub(t)
		client := newProviderEnvClient(t, env.policy(env.provider(t, 0)))
		requireSeeds(t, client, env.seeds()...)
		env.requireServes(t, client)

		want := map[string]string{
			"Action":           "DescribeInstances",
			"Version":          "2016-11-15",
			"Filter.1.Name":    "tag:" + awsEnvTagKey,
			"Filter.1.Value.1": awsEnvTagValue,
			"Filter.2.Name":    "instance-state-name",
			"Filter.2.Value.1": "running",
		}
		requests := env.stubRequests(t)
		if len(requests) == 0 {
			t.Fatal("the stub received no request")
		}
		for i, request := range requests {
			if !maps.Equal(request.Params, want) {
				t.Errorf("request %d params %v, want %v", i, request.Params, want)
			}
			if !request.AuthorizationValid {
				t.Errorf("request %d has no well-formed SigV4 authorization", i)
			}
		}
	})

	t.Run("an unauthorized reply keeps the client serving without leaking credentials", func(t *testing.T) {
		env.resetStub(t)
		client := newProviderEnvClient(t, env.policy(env.provider(t, 0)))
		env.requireServes(t, client)
		logs, stop := startLogCapture()
		t.Cleanup(stop)
		sent := len(env.stubRequests(t))
		env.setStubSettings(t, `{"mode": "unauthorized"}`)

		failure := waitForLines(t, logs, awsEnvRefreshFailed, 1)[0]
		want := "AWS EC2 seed provider: DescribeInstances failed: HTTP 403 UnauthorizedOperation: " +
			"You are not authorized to perform this operation. (request id " + awsEnvErrorRequestID + ")"
		if !strings.Contains(failure, want) {
			t.Errorf("refresh failure %q, want it to contain %q", failure, want)
		}
		signature := env.stubRequests(t)[sent].Signature
		for name, secret := range map[string]string{"secret key": env.secretKey, "session token": env.sessionToken, "signature": signature} {
			if strings.Contains(failure, secret) {
				t.Errorf("refresh failure shows the %s: %q", name, failure)
			}
		}
		requireSeeds(t, client, env.seeds()...)
		env.requireServes(t, client)
	})

	t.Run("a hung endpoint times out each refresh and keeps the last seeds", func(t *testing.T) {
		env.resetStub(t)
		policy := env.policy(env.provider(t, awsEnvTimeout))
		policy.DiscoveryRefreshTimeout = awsEnvTimeout
		env.requireHangOverruns(t, newProviderEnvClient(t, policy))
	})

	t.Run("a hung endpoint configured from YAML times out each refresh and keeps the last seeds", func(t *testing.T) {
		env.resetStub(t)
		useProviderEnvConfig(t, env.config)
		client := newProviderEnvClient(t, NewClientPolicy())

		policy := client.cluster.clientPolicy.Load()
		provider, isAws := policy.SeedProvider.(*awsEc2TagSeedCandidateProvider)
		if !isAws {
			t.Fatalf("seed provider %T, want the aws-tags provider from %s", policy.SeedProvider, env.config)
		}
		if config := provider.client.Config(); config.Endpoint != env.endpoint || config.Timeout != awsEnvTimeout {
			t.Fatalf("provider endpoint %s timeout %s, want %s and %s", config.Endpoint, config.Timeout, env.endpoint, awsEnvTimeout)
		}
		if policy.DiscoveryExecutionMode != DiscoveryExecutionThread || policy.DiscoveryRefreshTimeout != awsEnvTimeout {
			t.Fatalf("execution mode %v refresh timeout %s, want thread and %s", policy.DiscoveryExecutionMode, policy.DiscoveryRefreshTimeout, awsEnvTimeout)
		}
		env.requireHangOverruns(t, client)
	})

	t.Run("slow first calls succeed with the default timeouts", func(t *testing.T) {
		env.resetStub(t)
		env.setStubSettings(t, `{"delay_ms": `+strconv.Itoa(int(awsEnvColdCallDelay.Milliseconds()))+`}`)
		logs, stop := startLogCapture()
		t.Cleanup(stop)
		provider := env.provider(t, 0)
		if timeout := provider.(*awsEc2TagSeedCandidateProvider).client.Config().Timeout; timeout != aws.DefaultTimeout {
			t.Fatalf("provider timeout %s, want the default %s", timeout, aws.DefaultTimeout)
		}

		client := newProviderEnvClient(t, env.policy(provider))
		if seeds := slices.Sorted(slices.Values(hostAddresses(client.cluster.seedSnapshot()))); !slices.Equal(seeds, slices.Sorted(slices.Values(env.seeds()))) {
			t.Fatalf("client built with seeds %v, want %v from the slow first reply", seeds, env.seeds())
		}
		env.requireServes(t, client)
		// Refreshes run one at a time, so a fourth request means three finished.
		if !waitUntil(providerEnvWait, func() bool { return len(env.stubRequests(t)) >= 4 }) {
			t.Fatalf("%d refreshes reached the stub, want 4", len(env.stubRequests(t)))
		}
		if warnings := logs.linesNaming("provider aws-tags"); len(warnings) != 0 {
			t.Errorf("slow replies within the default timeouts logged %v", warnings)
		}
	})
}
