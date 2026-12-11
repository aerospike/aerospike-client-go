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
	"maps"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"gopkg.in/yaml.v3"

	dynconfig "github.com/aerospike/aerospike-client-go/v8/config"
	"github.com/aerospike/aerospike-client-go/v8/types"
	gg "github.com/onsi/ginkgo/v2"
	gm "github.com/onsi/gomega"
)

type recordingSeedProvider struct {
	SeedCandidateProviderDefaults
	options map[string]any
}

func (provider *recordingSeedProvider) RefreshSeedCandidates(seedContext *SeedCandidateContext) ([]*Host, error) {
	return nil, nil
}
func (provider *recordingSeedProvider) NeedsPeriodicRefresh() bool { return false }
func (provider *recordingSeedProvider) SupportsDeadline() bool     { return false }

type recordingTranslator struct {
	AddressTranslatorDefaults
	options map[string]any
	calls   atomic.Int64
}

func (translator *recordingTranslator) Translate(advertised Endpoint) (Host, bool) {
	translator.calls.Add(1)
	return Host{Name: advertised.Host, Port: advertised.Port}, true
}

func unusedSeedFactory(map[string]any) (SeedCandidateProvider, Error) { return nil, nil }
func unusedTranslatorFactory(map[string]any) (AddressTranslator, Error) {
	return nil, nil
}

// registrationHarness mirrors the DynConfig newDynConfigWithCallBack builds
// from the policy, without a config URL. Factory maps are cloned the same way.
func registrationHarness(policy *ClientPolicy, yamlText string) *DynConfig {
	parsed := &dynconfig.Config{}
	gm.Expect(yaml.Unmarshal([]byte(yamlText), parsed)).To(gm.Succeed())

	return &DynConfig{
		configInitialized:              &atomic.Bool{},
		logUpdate:                      &atomic.Bool{},
		configProvider:                 &stubConfigProvider{config: parsed},
		seedCandidateProviderFactories: maps.Clone(policy.seedCandidateProviderFactories),
		addressTranslatorFactories:     maps.Clone(policy.addressTranslatorFactories),
	}
}

func expectFileDropped(config *DynConfig, policy *ClientPolicy) {
	gm.Expect(config.config).To(gm.BeNil())
	patched := policy.copy().mapStatic(config)
	defaults := NewClientPolicy()
	gm.Expect(patched.SeedProvider).To(gm.BeNil())
	gm.Expect(patched.AddressTranslator).To(gm.BeNil())
	gm.Expect(patched.ConnectionQueueSize).To(gm.Equal(defaults.ConnectionQueueSize))
}

func staticConfigError(yamlText string, policy *ClientPolicy) Error {
	parsed := &dynconfig.Config{}
	gm.Expect(yaml.Unmarshal([]byte(yamlText), parsed)).To(gm.Succeed())
	return validateStaticConfig(parsed, policy.seedCandidateProviderFactories, policy.addressTranslatorFactories)
}

// configReloadWait covers the one-second config interval the client-from-file
// helpers set.
const configReloadWait = 3 * time.Second

// rejectedAtCreationYaml is a file the client ignores at creation, so the
// next valid file it reads is still the first one applied.
const rejectedAtCreationYaml = `
static:
  client:
    max_connections_per_node: 88
    discovery:
      provider: etcd
`

// dynamicReloadMarker is a dynamic setting a reload applies, which shows the
// client read the file again.
const dynamicReloadMarker = `
dynamic:
  read:
    max_retries: 7
`

func startFakeInfoServer() *fakeInfoServer {
	server, err := newFakeInfoServer()
	gm.Expect(err).ToNot(gm.HaveOccurred())
	gg.DeferCleanup(server.close)
	return server
}

// writeConfigFile writes yamlText under a supported version, so the file is
// never ignored for a missing version.
func writeConfigFile(configPath, yamlText string) {
	gm.Expect(os.WriteFile(configPath, []byte("version: 1.2.0\n"+yamlText), 0o600)).To(gm.Succeed())
}

func useConfigFile(yamlText string) string {
	configPath := filepath.Join(gg.GinkgoT().TempDir(), "client.yaml")
	writeConfigFile(configPath, yamlText)
	originalConfigURL := AEROSPIKE_CLIENT_CONFIG_URL
	AEROSPIKE_CLIENT_CONFIG_URL = configPath
	gg.DeferCleanup(func() { AEROSPIKE_CLIENT_CONFIG_URL = originalConfigURL })
	return configPath
}

// newClientFromConfigFile writes yamlText as the client's configuration file
// and builds a connected client on server. It returns the file's path.
func newClientFromConfigFile(policy *ClientPolicy, server *fakeInfoServer, yamlText string) (*Client, string) {
	configPath := useConfigFile(yamlText)

	policy.FailIfNotConnected = true
	policy.Timeout = 2 * time.Second
	policy.ConfigInterval = time.Second
	client, err := NewClientWithPolicyAndHost(policy, server.host())
	gm.Expect(err).ToNot(gm.HaveOccurred())
	gg.DeferCleanup(client.Close)
	gm.Expect(client.IsConnected()).To(gm.BeTrue())
	return client, configPath
}

// expectReloaded waits until the client has applied dynamicReloadMarker.
func expectReloaded(client *Client) {
	gm.Eventually(func() int { return client.GetDefaultPolicy().MaxRetries }, configReloadWait, "20ms").Should(
		gm.Equal(7), "the client never reread the file")
}

// expectRestartRequired waits until the client rejects the file because it
// names a plugin only client creation builds.
func expectRestartRequired(logs *warnLogCapture, configPath string) {
	gm.Eventually(func() []string { return logs.linesNaming(configPath) }, configReloadWait, "20ms").Should(
		gm.ContainElement(gm.ContainSubstring("restart the client to apply it")), "the client never reread the file")
}

// expectFileIgnored checks the client runs on its defaults with nothing the
// file set, and that a log line names the file and ends with why it was ignored.
func expectFileIgnored(client *Client, logs *warnLogCapture, configPath, reason string) {
	used := client.Cluster().ClientPolicy()
	gm.Expect(used.SeedProvider).To(gm.BeNil())
	gm.Expect(used.AddressTranslator).To(gm.BeNil())
	gm.Expect(used.ConnectionQueueSize).To(gm.Equal(NewClientPolicy().ConnectionQueueSize))
	gm.Expect(logs.linesNaming(configPath)).To(gm.ContainElement(gm.HaveSuffix(reason)))
}

var _ = gg.Describe("Custom provider registration", gg.Label("discovery"), func() {

	var providerCalls, translatorCalls atomic.Int64

	registered := func() *ClientPolicy {
		providerCalls.Store(0)
		translatorCalls.Store(0)

		policy := NewClientPolicy()
		gm.Expect(policy.RegisterSeedCandidateProvider("consul",
			func(options map[string]any) (SeedCandidateProvider, Error) {
				providerCalls.Add(1)
				return &recordingSeedProvider{options: options}, nil
			})).To(gm.Succeed())
		gm.Expect(policy.RegisterAddressTranslator("nat-table",
			func(options map[string]any) (AddressTranslator, Error) {
				translatorCalls.Add(1)
				return &recordingTranslator{options: options}, nil
			})).To(gm.Succeed())
		return policy
	}

	// registerFilePlugins registers consul and nat-table factories that build
	// a provider seeding from server and a translator, and returns both.
	registerFilePlugins := func(policy *ClientPolicy, server *fakeInfoServer) (*scriptedSeedProvider, *recordingTranslator) {
		providerCalls.Store(0)
		translatorCalls.Store(0)
		provider := &scriptedSeedProvider{results: [][]*Host{{server.host()}}}
		translator := &recordingTranslator{}
		gm.Expect(policy.RegisterSeedCandidateProvider("consul",
			func(map[string]any) (SeedCandidateProvider, Error) {
				providerCalls.Add(1)
				return provider, nil
			})).To(gm.Succeed())
		gm.Expect(policy.RegisterAddressTranslator("nat-table",
			func(map[string]any) (AddressTranslator, Error) {
				translatorCalls.Add(1)
				return translator, nil
			})).To(gm.Succeed())
		return provider, translator
	}

	registeredYaml := `
static:
  client:
    max_connections_per_node: 99
    discovery:
      provider: consul
      merge_policy: merge
      service: aerospike
      endpoints:
        - 127.0.0.1:1
    translation:
      provider: nat-table
      on_miss: strict
      table:
        10.0.0.1:3000: 127.0.0.1:1
`

	nameOnlyYaml := `
static:
  client:
    discovery:
      provider: consul
    translation:
      provider: nat-table
`

	gg.It("builds the registered provider and translator from the file with their options, and the client uses them", func() {
		server := startFakeInfoServer()
		server.setReply("peers-clear-std", "1,3000,[[BB9000000000001,,[127.0.0.1:1]]]")
		provider := &scriptedSeedProvider{results: [][]*Host{{server.host()}}}
		translator := &recordingTranslator{}
		var providerOptions map[string]any
		var providerBuilds, translatorBuilds atomic.Int64
		policy := NewClientPolicy()
		gm.Expect(policy.RegisterSeedCandidateProvider("consul",
			func(options map[string]any) (SeedCandidateProvider, Error) {
				providerBuilds.Add(1)
				providerOptions = options
				return provider, nil
			})).To(gm.Succeed())
		gm.Expect(policy.RegisterAddressTranslator("nat-table",
			func(options map[string]any) (AddressTranslator, Error) {
				translatorBuilds.Add(1)
				translator.options = options
				return translator, nil
			})).To(gm.Succeed())

		client, _ := newClientFromConfigFile(policy, server, registeredYaml)

		used := client.Cluster().ClientPolicy()
		gm.Expect(used.SeedProvider).To(gm.BeIdenticalTo(provider))
		gm.Expect(used.AddressTranslator).To(gm.BeIdenticalTo(translator))
		gm.Expect(providerOptions).To(gm.Equal(map[string]any{
			"merge_policy": "merge",
			"service":      "aerospike",
			"endpoints":    []any{"127.0.0.1:1"},
		}))
		gm.Expect(translator.options).To(gm.Equal(map[string]any{
			"on_miss": "strict",
			"table":   map[string]any{"10.0.0.1:3000": "127.0.0.1:1"},
		}))
		gm.Expect(used.SeedMergePolicy).To(gm.Equal(SeedMergePolicyMerge))
		gm.Expect(used.TranslationOnMiss).To(gm.Equal(TranslationMissStrict))
		gm.Expect(used.ConnectionQueueSize).To(gm.Equal(99))
		gm.Expect(provider.calls.Load()).To(gm.BeNumerically(">=", 1), "the client never asked the file's provider for seeds")
		gm.Eventually(translator.calls.Load, "2s", "10ms").Should(gm.BeNumerically(">=", 1), "the client never translated the advertised peer")
		gm.Expect(providerBuilds.Load()).To(gm.Equal(int64(1)))
		gm.Expect(translatorBuilds.Load()).To(gm.Equal(int64(1)))
	})

	gg.It("gives the factory empty options for a name-only block", func() {
		policy := registered()
		config := registrationHarness(policy, nameOnlyYaml)
		config.initConfig()

		patched := policy.copy().mapStatic(config)
		provider, ok := patched.SeedProvider.(*recordingSeedProvider)
		gm.Expect(ok).To(gm.BeTrue())
		gm.Expect(provider.options).To(gm.BeEmpty())
		translator, ok := patched.AddressTranslator.(*recordingTranslator)
		gm.Expect(ok).To(gm.BeTrue())
		gm.Expect(translator.options).To(gm.BeEmpty())
	})

	gg.It("rejects every built-in name at registration", func() {
		policy := NewClientPolicy()

		for _, name := range []string{"static", "dns", "aws-tags"} {
			err := policy.RegisterSeedCandidateProvider(name, unusedSeedFactory)
			gm.Expect(err).To(gm.HaveOccurred())
			gm.Expect(err.Error()).To(gm.ContainSubstring("'" + name + "': built-in name"))
		}
		for _, name := range []string{"static-map", "port-map", "pass-through"} {
			err := policy.RegisterAddressTranslator(name, unusedTranslatorFactory)
			gm.Expect(err).To(gm.HaveOccurred())
			gm.Expect(err.Error()).To(gm.ContainSubstring("'" + name + "': built-in name"))
		}
	})

	gg.It("rejects a duplicate name at registration", func() {
		policy := registered()

		err := policy.RegisterSeedCandidateProvider("consul", unusedSeedFactory)
		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Error()).To(gm.ContainSubstring("'consul': already registered"))

		err = policy.RegisterAddressTranslator("nat-table", unusedTranslatorFactory)
		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Error()).To(gm.ContainSubstring("'nat-table': already registered"))
	})

	gg.It("rejects an empty name at registration", func() {
		policy := NewClientPolicy()

		err := policy.RegisterSeedCandidateProvider("", unusedSeedFactory)
		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Error()).To(gm.ContainSubstring("empty"))

		err = policy.RegisterAddressTranslator("", unusedTranslatorFactory)
		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Error()).To(gm.ContainSubstring("empty"))
	})

	gg.It("rejects a nil factory at registration", func() {
		policy := NewClientPolicy()

		err := policy.RegisterSeedCandidateProvider("consul", nil)
		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Error()).To(gm.ContainSubstring("nil factory"))

		err = policy.RegisterAddressTranslator("nat-table", nil)
		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Error()).To(gm.ContainSubstring("nil factory"))
	})

	gg.It("invalidates the whole file for an unregistered seed provider name", func() {
		server := startFakeInfoServer()
		logs := captureWarnLogs()

		client, configPath := newClientFromConfigFile(NewClientPolicy(), server, registeredYaml)

		expectFileIgnored(client, logs, configPath,
			"Invalid static.client.discovery.provider value 'consul': valid values: static, dns, aws-tags")
	})

	gg.It("names registered seed providers among the valid values for an unknown name", func() {
		policy := registered()
		yamlText := `
static:
  client:
    max_connections_per_node: 99
    discovery:
      provider: etcd
`
		config := registrationHarness(policy, yamlText)
		config.initConfig()

		expectFileDropped(config, policy)
		gm.Expect(providerCalls.Load()).To(gm.BeZero())
		err := staticConfigError(yamlText, policy)
		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Error()).To(gm.ContainSubstring(
			"Invalid static.client.discovery.provider value 'etcd': valid values: static, dns, aws-tags, consul"))
	})

	gg.It("names registered translators among the valid values for an unknown name", func() {
		policy := registered()
		yamlText := `
static:
  client:
    max_connections_per_node: 99
    translation:
      provider: nat
`
		config := registrationHarness(policy, yamlText)
		config.initConfig()

		expectFileDropped(config, policy)
		gm.Expect(translatorCalls.Load()).To(gm.BeZero())
		err := staticConfigError(yamlText, policy)
		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Error()).To(gm.ContainSubstring(
			"Invalid static.client.translation.provider value 'nat': valid values: static-map, port-map, pass-through, nat-table"))
	})

	gg.It("invalidates the file when a factory returns an error and does not call the factory again on reload", func() {
		server := startFakeInfoServer()
		var calls atomic.Int64
		policy := NewClientPolicy()
		gm.Expect(policy.RegisterSeedCandidateProvider("consul",
			func(options map[string]any) (SeedCandidateProvider, Error) {
				calls.Add(1)
				return nil, newError(types.PARAMETER_ERROR, "no consul agent")
			})).To(gm.Succeed())
		logs := captureWarnLogs()

		client, configPath := newClientFromConfigFile(policy, server, `
static:
  client:
    max_connections_per_node: 77
    discovery:
      provider: consul
`)
		expectFileIgnored(client, logs, configPath,
			"Invalid static.client.discovery.provider value 'consul': factory failed: no consul agent")

		writeConfigFile(configPath, `
static:
  client:
    max_connections_per_node: 78
    discovery:
      provider: consul
`)
		expectRestartRequired(logs, configPath)

		expectFileIgnored(client, logs, configPath, "static.client.discovery.provider 'consul' is built at client creation; restart the client to apply it")
		gm.Expect(calls.Load()).To(gm.Equal(int64(1)), "the reload called the factory again")
	})

	gg.DescribeTable("invalidates the file when the factory returns nil",
		func(register func(*ClientPolicy), yamlText, reason string) {
			server := startFakeInfoServer()
			policy := NewClientPolicy()
			register(policy)
			logs := captureWarnLogs()

			client, configPath := newClientFromConfigFile(policy, server, yamlText)

			expectFileIgnored(client, logs, configPath, reason)
		},
		gg.Entry("for a seed provider", func(policy *ClientPolicy) {
			gm.Expect(policy.RegisterSeedCandidateProvider("consul",
				func(map[string]any) (SeedCandidateProvider, Error) { return nil, nil })).To(gm.Succeed())
		}, `
static:
  client:
    max_connections_per_node: 77
    discovery:
      provider: consul
`, "Invalid static.client.discovery.provider value 'consul': factory returned nil"),
		gg.Entry("for a translator", func(policy *ClientPolicy) {
			gm.Expect(policy.RegisterAddressTranslator("nat-table",
				func(map[string]any) (AddressTranslator, Error) { return nil, nil })).To(gm.Succeed())
		}, `
static:
  client:
    max_connections_per_node: 77
    translation:
      provider: nat-table
`, "Invalid static.client.translation.provider value 'nat-table': factory returned nil"),
	)

	gg.It("invalidates the file when a factory panics", func() {
		server := startFakeInfoServer()
		policy := NewClientPolicy()
		gm.Expect(policy.RegisterSeedCandidateProvider("consul",
			func(map[string]any) (SeedCandidateProvider, Error) {
				panic("no consul agent")
			})).To(gm.Succeed())
		logs := captureWarnLogs()

		client, configPath := newClientFromConfigFile(policy, server, `
static:
  client:
    max_connections_per_node: 77
    discovery:
      provider: consul
`)

		expectFileIgnored(client, logs, configPath,
			"Invalid static.client.discovery.provider value 'consul': factory failed: no consul agent")
	})

	gg.DescribeTable("closes the seed provider it built when the translator factory then fails, and builds the client without the file",
		func(translatorFactory AddressTranslatorFactory, failure string) {
			server := startFakeInfoServer()
			provider := &scriptedSeedProvider{results: [][]*Host{{server.host()}}}
			policy := NewClientPolicy()
			gm.Expect(policy.RegisterSeedCandidateProvider("consul",
				func(map[string]any) (SeedCandidateProvider, Error) { return provider, nil })).To(gm.Succeed())
			gm.Expect(policy.RegisterAddressTranslator("nat-table", translatorFactory)).To(gm.Succeed())
			logs := captureWarnLogs()

			client, configPath := newClientFromConfigFile(policy, server, `
static:
  client:
    max_connections_per_node: 77
    discovery:
      provider: consul
    translation:
      provider: nat-table
`)

			gm.Expect(provider.closeCalls.Load()).To(gm.Equal(int64(1)), "the rejected file's provider was not closed by the time the build returned")
			gm.Expect(provider.calls.Load()).To(gm.BeZero(), "the rejected file's provider was used")
			expectFileIgnored(client, logs, configPath, "Invalid static.client.translation.provider value 'nat-table': "+failure)

			client.Close()
			gm.Expect(provider.closeCalls.Load()).To(gm.Equal(int64(1)), "client close closed the rejected file's provider again")
		},
		gg.Entry("when it returns an error", AddressTranslatorFactory(func(map[string]any) (AddressTranslator, Error) {
			return nil, newError(types.PARAMETER_ERROR, "no nat table")
		}), "factory failed: no nat table"),
		gg.Entry("when it returns nil", AddressTranslatorFactory(func(map[string]any) (AddressTranslator, Error) {
			return nil, nil
		}), "factory returned nil"),
		gg.Entry("when it panics", AddressTranslatorFactory(func(map[string]any) (AddressTranslator, Error) {
			panic("no nat table")
		}), "factory failed: no nat table"),
	)

	gg.It("rejects a registered provider that first appears after client creation", func() {
		server := startFakeInfoServer()
		policy := NewClientPolicy()
		fileProvider, fileTranslator := registerFilePlugins(policy, server)
		logs := captureWarnLogs()
		client, configPath := newClientFromConfigFile(policy, server, rejectedAtCreationYaml)

		writeConfigFile(configPath, registeredYaml)
		expectRestartRequired(logs, configPath)

		expectFileIgnored(client, logs, configPath, "static.client.discovery.provider 'consul' is built at client creation; restart the client to apply it")
		gm.Expect(providerCalls.Load()).To(gm.BeZero())
		gm.Expect(translatorCalls.Load()).To(gm.BeZero())
		gm.Expect(fileProvider.calls.Load()).To(gm.BeZero())
		gm.Expect(fileTranslator.calls.Load()).To(gm.BeZero())
	})

	gg.It("invalidates the file when a registered translator also sets static_map", func() {
		server := startFakeInfoServer()
		policy := registered()
		logs := captureWarnLogs()

		client, configPath := newClientFromConfigFile(policy, server, `
static:
  client:
    max_connections_per_node: 99
    translation:
      provider: nat-table
      static_map:
        10.0.0.2: 198.51.100.7
`)

		expectFileIgnored(client, logs, configPath, "static.client.translation.static_map is only valid with provider static-map, not 'nat-table'")
		gm.Expect(translatorCalls.Load()).To(gm.BeZero())
	})

	gg.It("keeps the built instances when the file is reloaded with different options", func() {
		server := startFakeInfoServer()
		policy := NewClientPolicy()
		fileProvider, fileTranslator := registerFilePlugins(policy, server)
		client, configPath := newClientFromConfigFile(policy, server, `
static:
  client:
    max_connections_per_node: 99
    discovery:
      provider: consul
    translation:
      provider: nat-table
`)

		writeConfigFile(configPath, `
static:
  client:
    max_connections_per_node: 97
    discovery:
      provider: consul
      service: other
    translation:
      provider: nat-table
      table:
        10.0.0.9:3000: 127.0.0.1:1
`+dynamicReloadMarker)
		expectReloaded(client)

		used := client.Cluster().ClientPolicy()
		gm.Expect(used.SeedProvider).To(gm.BeIdenticalTo(fileProvider))
		gm.Expect(used.AddressTranslator).To(gm.BeIdenticalTo(fileTranslator))
		gm.Expect(used.ConnectionQueueSize).To(gm.Equal(99), "the reload applied a static setting")
		gm.Expect(providerCalls.Load()).To(gm.Equal(int64(1)))
		gm.Expect(translatorCalls.Load()).To(gm.Equal(int64(1)))
	})

	gg.It("copy carries registrations and isolates later ones from the original", func() {
		policy := registered()
		copied := policy.copy()

		config := registrationHarness(copied, registeredYaml)
		config.initConfig()
		patched := copied.copy().mapStatic(config)
		_, ok := patched.SeedProvider.(*recordingSeedProvider)
		gm.Expect(ok).To(gm.BeTrue())
		_, ok = patched.AddressTranslator.(*recordingTranslator)
		gm.Expect(ok).To(gm.BeTrue())

		err := copied.RegisterSeedCandidateProvider("consul", unusedSeedFactory)
		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Error()).To(gm.ContainSubstring("'consul': already registered"))

		gm.Expect(copied.RegisterSeedCandidateProvider("etcd", unusedSeedFactory)).To(gm.Succeed())
		gm.Expect(policy.RegisterSeedCandidateProvider("etcd", unusedSeedFactory)).To(gm.Succeed())
	})

	gg.It("warns and does not close the provider and translator set in code that the file replaces", func() {
		server := startFakeInfoServer()
		policy := NewClientPolicy()
		fileProvider, fileTranslator := registerFilePlugins(policy, server)
		codeProvider := &scriptedSeedProvider{results: [][]*Host{{server.host()}}}
		codeTranslator := &closeTrackingTranslator{}
		policy.SeedProvider = codeProvider
		policy.AddressTranslator = codeTranslator
		logs := captureWarnLogs()

		client, configPath := newClientFromConfigFile(policy, server, nameOnlyYaml)

		used := client.Cluster().ClientPolicy()
		gm.Expect(used.SeedProvider).To(gm.BeIdenticalTo(fileProvider))
		gm.Expect(used.AddressTranslator).To(gm.BeIdenticalTo(fileTranslator))
		gm.Expect(codeProvider.calls.Load()).To(gm.BeZero(), "the client asked the replaced provider for seeds")
		gm.Expect(logs.snapshot()).To(gm.ContainElements(
			"Seed provider *aerospike.scriptedSeedProvider set in code is replaced by static.client.discovery.provider consul in "+configPath,
			"Address translator *aerospike.closeTrackingTranslator set in code is replaced by static.client.translation.provider nat-table in "+configPath,
		))

		client.Close()
		gm.Expect(fileProvider.closeCalls.Load()).To(gm.Equal(int64(1)))
		gm.Expect(codeProvider.closeCalls.Load()).To(gm.BeZero(), "the client closed the provider set in code")
		gm.Expect(codeTranslator.closeCalls.Load()).To(gm.BeZero(), "the client closed the translator set in code")
	})

	gg.It("warns when the file's static provider replaces the provider set in code", func() {
		server := startFakeInfoServer()
		codeProvider := &scriptedSeedProvider{results: [][]*Host{{server.host()}}}
		policy := NewClientPolicy()
		policy.SeedProvider = codeProvider
		logs := captureWarnLogs()

		client, configPath := newClientFromConfigFile(policy, server, `
static:
  client:
    discovery:
      provider: static
`)

		gm.Expect(client.Cluster().ClientPolicy().SeedProvider).To(gm.BeNil())
		gm.Expect(codeProvider.calls.Load()).To(gm.BeZero(), "the client asked the replaced provider for seeds")
		gm.Expect(logs.snapshot()).To(gm.ContainElement(
			"Seed provider *aerospike.scriptedSeedProvider set in code is replaced by static.client.discovery.provider static in " + configPath))

		client.Close()
		gm.Expect(codeProvider.closeCalls.Load()).To(gm.BeZero(), "the client closed the provider set in code")
	})

	gg.It("does not warn when the file sets a provider and translator the policy did not set in code", func() {
		server := startFakeInfoServer()
		policy := NewClientPolicy()
		fileProvider, fileTranslator := registerFilePlugins(policy, server)
		logs := captureWarnLogs()

		client, _ := newClientFromConfigFile(policy, server, nameOnlyYaml)

		used := client.Cluster().ClientPolicy()
		gm.Expect(used.SeedProvider).To(gm.BeIdenticalTo(fileProvider))
		gm.Expect(used.AddressTranslator).To(gm.BeIdenticalTo(fileTranslator))
		gm.Expect(logs.snapshot()).ToNot(gm.ContainElement(gm.ContainSubstring("set in code is replaced")))
	})
})
