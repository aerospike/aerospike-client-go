// Copyright 2014-2022 Aerospike, Inc.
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
	"crypto/tls"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	dynconfig "github.com/aerospike/aerospike-client-go/v8/config"
	gg "github.com/onsi/ginkgo/v2"
	gm "github.com/onsi/gomega"
)

var _ = gg.Describe("Default Policies", func() {
	var client *Client

	gg.Context("when DynConfig is nil", func() {
		gg.BeforeEach(func() {
			client = &Client{
				dynConfig:                nil,
				DefaultPolicy:            NewPolicy(),
				DefaultBatchPolicy:       NewBatchPolicy(),
				DefaultBatchReadPolicy:   NewBatchReadPolicy(),
				DefaultBatchWritePolicy:  NewBatchWritePolicy(),
				DefaultBatchDeletePolicy: NewBatchDeletePolicy(),
				DefaultBatchUDFPolicy:    NewBatchUDFPolicy(),
				DefaultWritePolicy:       NewWritePolicy(0, 0),
				DefaultScanPolicy:        NewScanPolicy(),
				DefaultQueryPolicy:       NewQueryPolicy(),
				DefaultTxnVerifyPolicy:   NewTxnVerifyPolicy(),
				DefaultTxnRollPolicy:     NewTxnRollPolicy(),
			}
		})

		gg.It("GetDefaultPolicy should load a default client policy", func() {
			policy := client.GetDefaultPolicy()
			gm.Expect(policy).ToNot(gm.BeNil())
			gm.Expect(client.dynConfig).To(gm.BeNil())
		})

		gg.It("GetDefaultBatchPolicy should load a default BatchPolicy", func() {
			policy := client.GetDefaultBatchPolicy()
			gm.Expect(policy).ToNot(gm.BeNil())
			gm.Expect(client.dynConfig).To(gm.BeNil())
		})

		gg.It("GetDefaultBatchReadPolicy should load a default BatchReadPolicy", func() {
			policy := client.GetDefaultBatchReadPolicy()
			gm.Expect(policy).ToNot(gm.BeNil())
			gm.Expect(client.dynConfig).To(gm.BeNil())
		})

		gg.It("GetDefaultBatchWritePolicy should load a default BatchWritePolicy", func() {
			policy := client.GetDefaultBatchWritePolicy()
			gm.Expect(policy).ToNot(gm.BeNil())
			gm.Expect(client.dynConfig).To(gm.BeNil())
		})

		gg.It("GetDefaultBatchDeletePolicy should load a default BatchDeletePolicy", func() {
			policy := client.GetDefaultBatchDeletePolicy()
			gm.Expect(policy).ToNot(gm.BeNil())
			gm.Expect(client.dynConfig).To(gm.BeNil())
		})

		gg.It("GetDefaultBatchUDFPolicy should load a default BatchUDFPolicy", func() {
			policy := client.GetDefaultBatchUDFPolicy()
			gm.Expect(policy).ToNot(gm.BeNil())
			gm.Expect(client.dynConfig).To(gm.BeNil())
		})

		gg.It("GetDefaultWritePolicy should load a default WritePolicy", func() {
			policy := client.GetDefaultWritePolicy()
			gm.Expect(policy).ToNot(gm.BeNil())
			gm.Expect(client.dynConfig).To(gm.BeNil())
		})

		gg.It("GetDefaultScanPolicy should load a default ScanPolicy", func() {
			policy := client.GetDefaultScanPolicy()
			gm.Expect(policy).ToNot(gm.BeNil())
			gm.Expect(client.dynConfig).To(gm.BeNil())
		})

		gg.It("GetDefaultQueryPolicy should load a default QueryPolicy", func() {
			policy := client.GetDefaultQueryPolicy()
			gm.Expect(policy).ToNot(gm.BeNil())
			gm.Expect(client.dynConfig).To(gm.BeNil())
		})

		gg.It("GetDefaultTxnVerifyPolicy should load a default TxnVerifyPolicy", func() {
			policy := client.GetDefaultTxnVerifyPolicy()
			gm.Expect(policy).ToNot(gm.BeNil())
			gm.Expect(client.dynConfig).To(gm.BeNil())
		})

		gg.It("GetDefaultTxnRollPolicy should load a default TxnRollPolicy", func() {
			policy := client.GetDefaultTxnRollPolicy()
			gm.Expect(policy).ToNot(gm.BeNil())
			gm.Expect(client.dynConfig).To(gm.BeNil())
		})
	})

	gg.Context("when DynConfig is not nil (policy cache is populated)", func() {
		var dynCfg *DynConfig
		gg.BeforeEach(func() {
			config := &dynconfig.Config{}
			dynCfg = NewDynConfigForTest(config)
			dummyClientPolicy := NewClientPolicy()
			dummyBatchPolicy := NewBatchPolicy()
			dummyBatchReadPolicy := NewBatchReadPolicy()
			dummyBatchWritePolicy := NewBatchWritePolicy()
			dummyBatchDeletePolicy := NewBatchDeletePolicy()
			dummyBatchUDFPolicy := NewBatchUDFPolicy()
			dummyWritePolicy := NewWritePolicy(0, 0)
			dummyScanPolicy := NewScanPolicy()
			dummyQueryPolicy := NewQueryPolicy()
			dummyTxnVerifyPolicy := NewTxnVerifyPolicy()
			dummyTxnRollPolicy := NewTxnRollPolicy()
			dummyBasePolicy := NewPolicy()

			client = &Client{
				dynConfig:              dynCfg,
				dynDefaultClientPolicy: &atomic.Pointer[ClientPolicy]{},
			}
			(*client.dynDefaultClientPolicy).Store(dummyClientPolicy)
			client.dynDefaultBatchPolicy.Store(dummyBatchPolicy)
			client.dynDefaultBatchReadPolicy.Store(dummyBatchReadPolicy)
			client.dynDefaultBatchWritePolicy.Store(dummyBatchWritePolicy)
			client.dynDefaultBatchDeletePolicy.Store(dummyBatchDeletePolicy)
			client.dynDefaultBatchUDFPolicy.Store(dummyBatchUDFPolicy)
			client.dynDefaultWritePolicy.Store(dummyWritePolicy)
			client.dynDefaultScanPolicy.Store(dummyScanPolicy)
			client.dynDefaultQueryPolicy.Store(dummyQueryPolicy)
			client.dynDefaultTxnVerifyPolicy.Store(dummyTxnVerifyPolicy)
			client.dynDefaultTxnRollPolicy.Store(dummyTxnRollPolicy)
			client.dynDefaultPolicy.Store(dummyBasePolicy)

			dynCfg.client = client
		})

		gg.It("GetDefaultPolicy should fetch policy from cache", func() {
			policy := client.GetDefaultPolicy()
			gm.Expect(policy).ToNot(gm.BeNil())
			gm.Expect(client.DefaultPolicy).To(gm.BeNil())
		})

		gg.It("GetDefaultBatchPolicy should fetch policy from cache", func() {
			policy := client.GetDefaultBatchPolicy()
			gm.Expect(policy).ToNot(gm.BeNil())
			gm.Expect(client.DefaultBatchPolicy).To(gm.BeNil())
		})

		gg.It("GetDefaultBatchReadPolicy should fetch policy from cache", func() {
			policy := client.GetDefaultBatchReadPolicy()
			gm.Expect(policy).ToNot(gm.BeNil())
			gm.Expect(client.DefaultBatchReadPolicy).To(gm.BeNil())
		})

		gg.It("GetDefaultBatchWritePolicy should fetch policy from cache", func() {
			policy := client.GetDefaultBatchWritePolicy()
			gm.Expect(policy).ToNot(gm.BeNil())
			gm.Expect(client.DefaultBatchWritePolicy).To(gm.BeNil())
		})

		gg.It("GetDefaultBatchDeletePolicy should fetch policy from cache", func() {
			policy := client.GetDefaultBatchDeletePolicy()
			gm.Expect(policy).ToNot(gm.BeNil())
			gm.Expect(client.DefaultBatchDeletePolicy).To(gm.BeNil())
		})

		gg.It("GetDefaultBatchUDFPolicy should fetch policy from cache", func() {
			policy := client.GetDefaultBatchUDFPolicy()
			gm.Expect(policy).ToNot(gm.BeNil())
			gm.Expect(client.DefaultBatchUDFPolicy).To(gm.BeNil())
		})

		gg.It("GetDefaultWritePolicy should fetch policy from cache", func() {
			policy := client.GetDefaultWritePolicy()
			gm.Expect(policy).ToNot(gm.BeNil())
			gm.Expect(client.DefaultWritePolicy).To(gm.BeNil())
		})

		gg.It("GetDefaultScanPolicy should fetch policy from cache", func() {
			policy := client.GetDefaultScanPolicy()
			gm.Expect(policy).ToNot(gm.BeNil())
			gm.Expect(client.DefaultScanPolicy).To(gm.BeNil())
		})

		gg.It("GetDefaultQueryPolicy should fetch policy from cache", func() {
			policy := client.GetDefaultQueryPolicy()
			gm.Expect(policy).ToNot(gm.BeNil())
			gm.Expect(client.DefaultQueryPolicy).To(gm.BeNil())
		})

		gg.It("GetDefaultTxnVerifyPolicy should fetch policy from cache", func() {
			policy := client.GetDefaultTxnVerifyPolicy()
			gm.Expect(policy).ToNot(gm.BeNil())
			gm.Expect(client.DefaultTxnVerifyPolicy).To(gm.BeNil())
		})

		gg.It("GetDefaultTxnRollPolicy should fetch policy from cache", func() {
			policy := client.GetDefaultTxnRollPolicy()
			gm.Expect(policy).ToNot(gm.BeNil())
			gm.Expect(client.DefaultTxnRollPolicy).To(gm.BeNil())
		})
	})
})

var _ = gg.Describe("Configuration file over a policy set in code", func() {

	const maxConnectionsYaml = `
static:
  client:
    max_connections_per_node: 99
`

	gg.It("keeps every setting made in code that the file does not set, after creation and after a reload", func() {
		policy := NewClientPolicy()
		policy.User = "code-user"
		policy.Password = "code-password"
		policy.TlsConfig = &tls.Config{ServerName: "code-tls-name"}
		policy.UseServicesAlternate = true
		policy.ClusterName = "code-cluster"
		policy.FailIfNotConnected = false
		policy.Timeout = 500 * time.Millisecond
		policy.LoginTimeout = 700 * time.Millisecond
		policy.IdleTimeout = 7 * time.Second
		policy.TendInterval = 300 * time.Millisecond
		policy.MinConnectionsPerNode = 3
		policy.LimitConnectionsToQueueSize = false
		policy.OpeningConnectionThreshold = 5
		policy.IgnoreOtherSubnetAliases = true
		policy.RackAware = true
		policy.RackIds = []int{2}
		policy.ApplicationId = "code-app"
		policy.MaxErrorRate = 50
		policy.ErrorRateWindow = 2
		policy.ConfigInterval = time.Second
		configPath := useConfigFile(maxConnectionsYaml)

		want := *policy.copy()
		want.ConnectionQueueSize = 99

		client, _ := NewClientWithPolicyAndHost(policy, NewHost("127.0.0.1", 1))
		gm.Expect(client).ToNot(gm.BeNil())
		gg.DeferCleanup(client.Close)
		gm.Expect(client.Cluster().ClientPolicy()).To(gm.Equal(want), "after creation")

		writeConfigFile(configPath, maxConnectionsYaml+dynamicReloadMarker)
		expectReloaded(client)
		gm.Expect(client.Cluster().ClientPolicy()).To(gm.Equal(want), "after a reload")
	})

	gg.It("adds a peer found after startup that the seed lists only in peers-clear-alt when UseServicesAlternate is set in code", func() {
		const seedName, peerName = "BB9C000000000001", "BB9C000000000002"
		seed, peer := startFakeInfoServer(), startFakeInfoServer()
		for name, server := range map[string]*fakeInfoServer{seedName: seed, peerName: peer} {
			address := server.host()
			server.setReply("node", name)
			server.setReply("replicas", stubReplicas(false))
			server.setReply("service-clear-alt", fmt.Sprintf("%s:%d", address.Name, address.Port))
			server.setReply("peers-clear-alt", "1,3000,[]")
		}

		policy := NewClientPolicy()
		policy.UseServicesAlternate = true
		policy.TendInterval = 50 * time.Millisecond
		client, _ := newClientFromConfigFile(policy, seed, maxConnectionsYaml)
		gm.Expect(client.GetNodeNames()).To(gm.Equal([]string{seedName}))

		peerAddress := peer.host()
		seed.setReply("peers-clear-alt", fmt.Sprintf("2,3000,[[%s,,[%s:%d]]]", peerName, peerAddress.Name, peerAddress.Port))
		seed.setReply("peers-generation", "2")

		gm.Eventually(func() []string { return slices.Sorted(slices.Values(client.GetNodeNames())) }, "2s", "10ms").Should(
			gm.Equal([]string{seedName, peerName}), "the peer listed only in peers-clear-alt was never added")
	})

	gg.It("applies a reload to a new policy and never changes the policy in use", func() {
		server := startFakeInfoServer()
		client, configPath := newClientFromConfigFile(NewClientPolicy(), server, maxConnectionsYaml)
		inUse := client.cluster.clientPolicy.Load()
		before := *inUse

		writeConfigFile(configPath, maxConnectionsYaml+`
dynamic:
  client:
    timeout: 4321
  read:
    max_retries: 7
`)
		expectReloaded(client)

		gm.Expect(client.Cluster().ClientPolicy().Timeout).To(gm.Equal(4321*time.Millisecond), "the reload was not applied")
		gm.Expect(*inUse).To(gm.Equal(before), "the reload changed the policy the cluster was already using")
	})

	gg.It("keeps tending when a reload sets error_rate_window to 0", func() {
		server := startFakeInfoServer()
		policy := NewClientPolicy()
		policy.TendInterval = 20 * time.Millisecond
		client, configPath := newClientFromConfigFile(policy, server, maxConnectionsYaml)
		logs := captureWarnLogs()

		writeConfigFile(configPath, maxConnectionsYaml+`
dynamic:
  client:
    error_rate_window: 0
  read:
    max_retries: 7
`)
		expectReloaded(client)

		gm.Consistently(logs.snapshot, "500ms", "20ms").ShouldNot(
			gm.ContainElement(gm.ContainSubstring("Cluster tend goroutine crashed")), "tend crashed on the reloaded error_rate_window")
		gm.Expect(client.Cluster().ClientPolicy().ErrorRateWindow).To(gm.Equal(1))
	})

	gg.It("keeps the 55-second idle timeout after creation and after a reload sets max_socket_idle to 0", func() {
		server := startFakeInfoServer()
		client, configPath := newClientFromConfigFile(NewClientPolicy(), server, maxConnectionsYaml)
		gm.Expect(client.Cluster().ClientPolicy().IdleTimeout).To(gm.Equal(55*time.Second), "after creation")

		writeConfigFile(configPath, maxConnectionsYaml+`
dynamic:
  client:
    max_socket_idle: 0
  read:
    max_retries: 7
`)
		expectReloaded(client)

		gm.Expect(client.Cluster().ClientPolicy().IdleTimeout).To(gm.Equal(55*time.Second), "after the reload")
	})

	gg.It("keeps the settings made in code when the first valid file is read after startup", func() {
		server := startFakeInfoServer()
		policy := NewClientPolicy()
		policy.ApplicationId = "code-app"
		policy.MinConnectionsPerNode = 2
		client, configPath := newClientFromConfigFile(policy, server, rejectedAtCreationYaml)

		writeConfigFile(configPath, maxConnectionsYaml)
		gm.Eventually(func() int { return client.Cluster().ClientPolicy().ConnectionQueueSize }, configReloadWait, "20ms").Should(
			gm.Equal(99), "the valid file was never applied")

		used := client.Cluster().ClientPolicy()
		gm.Expect(used.ApplicationId).To(gm.Equal("code-app"))
		gm.Expect(used.MinConnectionsPerNode).To(gm.Equal(2))
	})

	gg.It("logs once that the file replaces the seed provider set in code", func() {
		server := startFakeInfoServer()
		logs := captureWarnLogs()
		policy := NewClientPolicy()
		policy.SeedProvider = noHostsSeedProvider{}
		const staticProviderYaml = `
static:
  client:
    discovery:
      provider: static
`
		client, configPath := newClientFromConfigFile(policy, server, staticProviderYaml)
		gm.Expect(client.Cluster().ClientPolicy().SeedProvider).To(gm.BeNil())

		writeConfigFile(configPath, staticProviderYaml+dynamicReloadMarker)
		expectReloaded(client)

		replaced := slices.DeleteFunc(logs.snapshot(), func(line string) bool { return !strings.Contains(line, "set in code is replaced") })
		gm.Expect(replaced).To(gm.HaveLen(1), "the warning was logged again on reload")
	})
})
