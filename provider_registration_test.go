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
	options map[string]any
}

func (provider *recordingSeedProvider) RefreshSeedCandidates(seedContext *SeedCandidateContext) ([]*Host, error) {
	return nil, nil
}
func (provider *recordingSeedProvider) NeedsPeriodicRefresh() bool { return false }
func (provider *recordingSeedProvider) SupportsDeadline() bool     { return false }

type recordingTranslator struct {
	options map[string]any
}

func (translator *recordingTranslator) Translate(advertised Endpoint) (Host, bool) {
	return Host{}, false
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

	gg.It("builds the registered provider and translator from the file with their options", func() {
		policy := registered()
		config := registrationHarness(policy, registeredYaml)
		config.initConfig()

		patched := policy.copy().mapStatic(config)

		provider, ok := patched.SeedProvider.(*recordingSeedProvider)
		gm.Expect(ok).To(gm.BeTrue())
		gm.Expect(provider.options).To(gm.Equal(map[string]any{
			"merge_policy": "merge",
			"service":      "aerospike",
			"endpoints":    []any{"127.0.0.1:1"},
		}))
		gm.Expect(patched.SeedMergePolicy).To(gm.Equal(SeedMergePolicyMerge))

		translator, ok := patched.AddressTranslator.(*recordingTranslator)
		gm.Expect(ok).To(gm.BeTrue())
		gm.Expect(translator.options).To(gm.Equal(map[string]any{
			"on_miss": "strict",
			"table":   map[string]any{"10.0.0.1:3000": "127.0.0.1:1"},
		}))
		gm.Expect(patched.TranslationOnMiss).To(gm.Equal(TranslationMissStrict))
		gm.Expect(patched.ConnectionQueueSize).To(gm.Equal(99))
		gm.Expect(providerCalls.Load()).To(gm.Equal(int64(1)))
		gm.Expect(translatorCalls.Load()).To(gm.Equal(int64(1)))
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
		policy := NewClientPolicy()
		config := registrationHarness(policy, registeredYaml)
		config.initConfig()

		expectFileDropped(config, policy)
		err := staticConfigError(registeredYaml, policy)
		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Error()).To(gm.ContainSubstring("Invalid static.client.discovery.provider value 'consul': valid values: static, dns, aws-tags"))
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
		var calls atomic.Int64
		policy := NewClientPolicy()
		gm.Expect(policy.RegisterSeedCandidateProvider("consul",
			func(options map[string]any) (SeedCandidateProvider, Error) {
				calls.Add(1)
				return nil, newError(types.PARAMETER_ERROR, "no consul agent")
			})).To(gm.Succeed())

		config := registrationHarness(policy, `
static:
  client:
    max_connections_per_node: 77
    discovery:
      provider: consul
`)

		config.initConfig()
		expectFileDropped(config, policy)

		// Same write newDynConfigWithCallBack does after the client-creation load.
		config.skipFactoryBuild = true
		config.initConfig()
		expectFileDropped(config, policy)
		gm.Expect(calls.Load()).To(gm.Equal(int64(1)))
	})

	gg.It("invalidates the file when the factory returns nil", func() {
		policy := NewClientPolicy()
		gm.Expect(policy.RegisterSeedCandidateProvider("consul",
			func(map[string]any) (SeedCandidateProvider, Error) { return nil, nil })).To(gm.Succeed())

		config := registrationHarness(policy, `
static:
  client:
    max_connections_per_node: 77
    discovery:
      provider: consul
`)
		config.initConfig()
		expectFileDropped(config, policy)

		policy = NewClientPolicy()
		gm.Expect(policy.RegisterAddressTranslator("nat-table",
			func(map[string]any) (AddressTranslator, Error) { return nil, nil })).To(gm.Succeed())

		config = registrationHarness(policy, `
static:
  client:
    max_connections_per_node: 77
    translation:
      provider: nat-table
`)
		config.initConfig()
		expectFileDropped(config, policy)
	})

	gg.It("invalidates the file when a factory panics", func() {
		policy := NewClientPolicy()
		gm.Expect(policy.RegisterSeedCandidateProvider("consul",
			func(map[string]any) (SeedCandidateProvider, Error) {
				panic("no consul agent")
			})).To(gm.Succeed())

		config := registrationHarness(policy, `
static:
  client:
    max_connections_per_node: 77
    discovery:
      provider: consul
`)
		config.initConfig()
		expectFileDropped(config, policy)
	})

	gg.DescribeTable("closes the seed provider it built when the translator factory then fails, and builds the client without the file",
		func(translatorFactory AddressTranslatorFactory, failure, cause string) {
			server, err := newFakeInfoServer()
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gg.DeferCleanup(server.close)

			configPath := filepath.Join(gg.GinkgoT().TempDir(), "client.yaml")
			gm.Expect(os.WriteFile(configPath, []byte(`
version: 1.2.0
static:
  client:
    max_connections_per_node: 77
    discovery:
      provider: consul
    translation:
      provider: nat-table
`), 0o600)).To(gm.Succeed())
			originalConfigURL := AEROSPIKE_CLIENT_CONFIG_URL
			AEROSPIKE_CLIENT_CONFIG_URL = configPath
			gg.DeferCleanup(func() { AEROSPIKE_CLIENT_CONFIG_URL = originalConfigURL })

			provider := &scriptedSeedProvider{results: [][]*Host{{server.host()}}}
			policy := NewClientPolicy()
			policy.FailIfNotConnected = true
			policy.Timeout = 2 * time.Second
			gm.Expect(policy.RegisterSeedCandidateProvider("consul",
				func(map[string]any) (SeedCandidateProvider, Error) { return provider, nil })).To(gm.Succeed())
			gm.Expect(policy.RegisterAddressTranslator("nat-table", translatorFactory)).To(gm.Succeed())
			logs := captureWarnLogs()

			client, buildErr := NewClientWithPolicyAndHost(policy, server.host())

			gm.Expect(buildErr).ToNot(gm.HaveOccurred())
			gg.DeferCleanup(client.Close)
			gm.Expect(client.IsConnected()).To(gm.BeTrue())
			gm.Expect(provider.closeCalls.Load()).To(gm.Equal(int64(1)), "the rejected file's provider was not closed by the time the build returned")
			gm.Expect(provider.calls.Load()).To(gm.BeZero(), "the rejected file's provider was used")
			gm.Expect(client.Cluster().ClientPolicy().ConnectionQueueSize).To(gm.Equal(NewClientPolicy().ConnectionQueueSize))
			gm.Expect(logs.linesNaming(configPath)).To(gm.ContainElement(gm.SatisfyAll(
				gm.ContainSubstring("Invalid static.client.translation.provider value 'nat-table': "+failure),
				gm.ContainSubstring(cause))))

			client.Close()
			gm.Expect(provider.closeCalls.Load()).To(gm.Equal(int64(1)), "client close closed the rejected file's provider again")
		},
		gg.Entry("when it returns an error", AddressTranslatorFactory(func(map[string]any) (AddressTranslator, Error) {
			return nil, newError(types.PARAMETER_ERROR, "no nat table")
		}), "factory failed: ", "no nat table"),
		gg.Entry("when it returns nil", AddressTranslatorFactory(func(map[string]any) (AddressTranslator, Error) {
			return nil, nil
		}), "factory returned nil", "factory returned nil"),
		gg.Entry("when it panics", AddressTranslatorFactory(func(map[string]any) (AddressTranslator, Error) {
			panic("no nat table")
		}), "factory failed: no nat table", "no nat table"),
	)

	gg.It("rejects a registered provider that first appears after client creation", func() {
		policy := registered()
		config := registrationHarness(policy, registeredYaml)
		// The client-creation load already ran; factories must not run now.
		config.skipFactoryBuild = true

		config.initConfig()

		expectFileDropped(config, policy)
		gm.Expect(providerCalls.Load()).To(gm.BeZero())
		gm.Expect(translatorCalls.Load()).To(gm.BeZero())
		err := config.pendingFactoryToBeRegistered(config.configProvider.LoadConfig(""))
		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Error()).To(gm.ContainSubstring("restart the client to apply it"))
	})

	gg.It("invalidates the file when a registered translator also sets static_map", func() {
		policy := registered()
		yamlText := `
static:
  client:
    max_connections_per_node: 99
    translation:
      provider: nat-table
      static_map:
        10.0.0.2: 198.51.100.7
`
		config := registrationHarness(policy, yamlText)
		config.initConfig()

		expectFileDropped(config, policy)
		gm.Expect(translatorCalls.Load()).To(gm.BeZero())
		err := staticConfigError(yamlText, policy)
		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Error()).To(gm.ContainSubstring("static_map is only valid with provider static-map"))
	})

	gg.It("keeps the built instances when the file is reloaded with different options", func() {
		policy := registered()
		config := registrationHarness(policy, registeredYaml)
		config.initConfig()

		first := policy.copy().mapStatic(config)
		config.skipFactoryBuild = true

		nameOnly := &dynconfig.Config{}
		gm.Expect(yaml.Unmarshal([]byte(nameOnlyYaml), nameOnly)).To(gm.Succeed())
		config.configProvider.(*stubConfigProvider).config = nameOnly
		config.initConfig()
		second := policy.copy().mapStatic(config)

		gm.Expect(second.SeedProvider).To(gm.BeIdenticalTo(first.SeedProvider))
		gm.Expect(second.AddressTranslator).To(gm.BeIdenticalTo(first.AddressTranslator))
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
		logs := captureWarnLogs()
		policy := registered()
		codeProvider := &scriptedSeedProvider{}
		codeTranslator := &closeTrackingTranslator{}
		policy.SeedProvider = codeProvider
		policy.AddressTranslator = codeTranslator
		config := registrationHarness(policy, nameOnlyYaml)
		config.dsn = "/etc/aerospike/client.yaml"
		config.initConfig()

		patched := policy.copy().mapStatic(config)

		gm.Expect(patched.SeedProvider).To(gm.BeAssignableToTypeOf(&recordingSeedProvider{}))
		gm.Expect(patched.AddressTranslator).To(gm.BeAssignableToTypeOf(&recordingTranslator{}))
		gm.Expect(logs.snapshot()).To(gm.ContainElements(
			"Seed provider *aerospike.scriptedSeedProvider set in code is replaced by static.client.discovery.provider consul in /etc/aerospike/client.yaml",
			"Address translator *aerospike.closeTrackingTranslator set in code is replaced by static.client.translation.provider nat-table in /etc/aerospike/client.yaml",
		))
		gm.Expect(codeProvider.closeCalls.Load()).To(gm.BeZero())
		gm.Expect(codeTranslator.closeCalls.Load()).To(gm.BeZero())
	})

	gg.It("warns when the file's static provider replaces the provider set in code", func() {
		logs := captureWarnLogs()
		policy := NewClientPolicy()
		policy.SeedProvider = &scriptedSeedProvider{}
		config := registrationHarness(policy, `
static:
  client:
    discovery:
      provider: static
`)
		config.dsn = "/etc/aerospike/client.yaml"
		config.initConfig()

		patched := policy.copy().mapStatic(config)

		gm.Expect(patched.SeedProvider).To(gm.BeNil())
		gm.Expect(logs.snapshot()).To(gm.ContainElement(
			"Seed provider *aerospike.scriptedSeedProvider set in code is replaced by static.client.discovery.provider static in /etc/aerospike/client.yaml"))
	})

	gg.It("does not warn when the file sets a provider and translator the policy did not set in code", func() {
		logs := captureWarnLogs()
		policy := registered()
		config := registrationHarness(policy, nameOnlyYaml)
		config.initConfig()

		policy.copy().mapStatic(config)

		gm.Expect(logs.snapshot()).ToNot(gm.ContainElement(gm.ContainSubstring("set in code is replaced")))
	})
})
