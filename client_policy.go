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
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	dynconfig "github.com/aerospike/aerospike-client-go/v8/config"
	"github.com/aerospike/aerospike-client-go/v8/logger"
	"github.com/aerospike/aerospike-client-go/v8/types"
)

// ClientPolicy encapsulates parameters for client policy command.
type ClientPolicy struct {
	// AuthMode specifies authentication mode used when user/password is defined. It is set to AuthModeInternal by default.
	AuthMode AuthMode

	// User authentication to cluster. Leave empty for clusters running without restricted access.
	User string

	// Password authentication to cluster. The password will be stored by the client and sent to server
	// in hashed format. Leave empty for clusters running without restricted access.
	Password string

	// ClusterName sets the expected cluster ID. If not nil, server nodes must return this cluster ID in order to
	// join the client's view of the cluster. Should only be set when connecting to servers that
	// support the "cluster-name" info command. (v3.10+)
	ClusterName string //=""

	// Initial host connection timeout duration. The timeout when opening a connection
	// to the server host for the first time.
	Timeout time.Duration //= 30 seconds

	// Connection idle timeout. Every time a connection is used, its idle
	// deadline will be extended by this duration. When this deadline is reached,
	// the connection will be closed and discarded from the connection pool.
	// The value is limited to 24 hours (86400s).
	//
	// It's important to set this value to a few seconds less than the server's proto-fd-idle-ms
	// (default 60000 milliseconds or 1 minute), so the client does not attempt to use a socket
	// that has already been reaped by the server.
	//
	// Connection pools are now implemented by a LIFO stack. Connections at the tail of the
	// stack will always be the least used. These connections are checked for IdleTimeout
	// on every tend (usually 1 second).
	//
	// Servers 8.1+ have deprecated proto-fd-idle-ms. When proto-fd-idle-ms is ultimately removed,
	// the server will stop automatically reaping based on socket idle timeouts.
	//
	// Default: 0 seconds
	IdleTimeout time.Duration //= 0 seconds

	// LoginTimeout specifies the timeout for login operation for external authentication such as LDAP.
	LoginTimeout time.Duration //= 10 seconds

	// ConnectionQueueCache specifies the size of the Connection Queue cache PER NODE.
	// Note: One connection per node is reserved for tend operations and is not used for transactions.
	ConnectionQueueSize int //= 100

	// MinConnectionsPerNode specifies the minimum number of synchronous connections allowed per server node.
	// Preallocate min connections on client node creation.
	// The client will periodically allocate new connections if count falls below min connections.
	//
	// Server proto-fd-idle-ms may also need to be increased substantially if min connections are defined.
	// The proto-fd-idle-ms default directs the server to close connections that are idle for 60 seconds
	// which can defeat the purpose of keeping connections in reserve for a future burst of activity.
	//
	// If server proto-fd-idle-ms is changed, client ClientPolicy.IdleTimeout should also be
	// changed to be a few seconds less than proto-fd-idle-ms.
	//
	//  Servers 8.1+ have deprecated proto-fd-idle-ms. When proto-fd-idle-ms is ultimately removed,
	//  the server will stop automatically reaping based on socket idle timeouts.
	//
	// Default: 0
	MinConnectionsPerNode int

	// MaxErrorRate defines the maximum number of errors allowed per node per ErrorRateWindow before
	// the circuit-breaker algorithm returns MAX_ERROR_RATE on database commands to that node.
	// Once a node's errors exceed its threshold, commands to that node fail with MAX_ERROR_RATE
	// until the end of the window. The node's threshold starts at MaxErrorRate, is halved
	// (down to 1) after every window that breached it, and is doubled (up to MaxErrorRate)
	// after every window that did not.
	// If MaxErrorRate is zero, there is no error limit and
	// the exception will never be thrown.
	//
	// The counted error types are any error that causes the connection to close (socket errors
	// and client timeouts) and types.ResultCode.DEVICE_OVERLOAD.
	//
	// Default: 100
	MaxErrorRate int

	// ErrorRateWindow defined the number of cluster tend iterations that defines the window for MaxErrorRate.
	// One tend iteration is defined as TendInterval plus the time to tend all nodes.
	// At the end of the window, each node's threshold is adjusted and its error count is reset to zero.
	//
	// Default: 1
	ErrorRateWindow int //= 1

	// If set to true, will not create a new connection
	// to the node if there are already `ConnectionQueueSize` active connections.
	// Note: One connection per node is reserved for tend operations and is not used for transactions.
	LimitConnectionsToQueueSize bool //= true

	// Number of connections allowed to established at the same time.
	// This value does not limit the number of connections. It just
	// puts a threshold on the number of parallel opening connections.
	// By default, there are no limits.
	OpeningConnectionThreshold int // 0

	// Throw exception if host connection fails during addHost().
	FailIfNotConnected bool //= true

	// TendInterval determines interval for checking for cluster state changes.
	// Minimum possible interval is 10 Milliseconds.
	TendInterval time.Duration //= 1 second

	// IpMap translates server-advertised addresses into client-reachable ones. It is
	// used when client and server sit on different networks (e.g. an on-prem client
	// reaching a cloud cluster through a load balancer), so the internal address a node
	// advertises during discovery can be rewritten into an address the client can
	// actually connect to. Default is nil (no translation).
	//
	// The key is the host (no port) the server advertises. The value is the address the
	// client should use instead: either "host" (port preserved, matching the Java and C
	// clients) or "host:port" (host and port both replaced — needed when several nodes
	// sit behind one load-balancer hostname and are distinguished only by port). A
	// missing key leaves the address unchanged. It is applied on both the
	// seed/service-address path (node_validator.go) and the peers path (peers_parser.go).
	//
	// NOTE: IpMap/NLB fork change. Stock declares this identical field but never
	// applies it (dead since the 2021 addFriends removal); this fork re-wires it and
	// additionally accepts "host:port" values.
	IpMap map[string]string

	// AddressTranslator remaps advertised addresses to client-reachable ones.
	// Nil uses a static-map over IpMap, matching today's IpMap behaviour.
	// A translator replaced by the YAML config file is not closed.
	AddressTranslator AddressTranslator //= nil

	// TranslationOnMiss is used when the translator has no mapping.
	// Default pass_through keeps the advertised address. Strict drops it
	// and retries next tend.
	TranslationOnMiss TranslationMissMode //= TranslationMissPassThrough

	// SeedProvider supplies bootstrap and re-seed hosts. Nil uses the
	// constructor seeds, matching today's behaviour. A provider shared
	// between clients is closed by each of them. A provider replaced by the
	// YAML config file is not closed.
	SeedProvider SeedCandidateProvider //= nil

	// SeedMergePolicy combines the constructor seeds with discovered ones.
	SeedMergePolicy SeedMergePolicy //= SeedMergePolicyMerge

	// DiscoveryExecutionMode is where periodic seed discovery runs: a
	// dedicated goroutine, or the tend goroutine under
	// DiscoveryTendRefreshDeadline. Changing TendInterval after the client
	// is created does not retime discovery.
	DiscoveryExecutionMode DiscoveryExecutionMode //= DiscoveryExecutionThread

	// DiscoveryRefreshInterval is the time between periodic seed refreshes.
	// For a periodic provider it must be at least TendInterval.
	DiscoveryRefreshInterval time.Duration //= 30 seconds

	// DiscoveryRefreshTimeout is the wait for the first seed refresh at
	// client creation in thread execution mode, and the measured limit of
	// every later thread-mode refresh. The call is not cancelled. DNS and
	// AWS provider timeouts must not exceed it.
	DiscoveryRefreshTimeout time.Duration //= 10 seconds

	// DiscoveryTendRefreshDeadline is the run time a refresh must stay
	// within in tend execution mode. Must be greater than zero and at most
	// half of TendInterval.
	DiscoveryTendRefreshDeadline time.Duration //= 100 milliseconds

	// Factories registered with RegisterSeedCandidateProvider and
	// RegisterAddressTranslator, by name.
	seedCandidateProviderFactories map[string]SeedCandidateProviderFactory
	addressTranslatorFactories     map[string]AddressTranslatorFactory

	// UseServicesAlternate determines if the client should use "services-alternate" instead of "services"
	// in info request during cluster tending.
	//"services-alternate" returns server configured external IP addresses that client
	// uses to talk to nodes. "services-alternate" can be used in place of providing a client "ipMap".
	// This feature is recommended instead of using the client-side IpMap above.
	//
	// "services-alternate" is available with Aerospike Server versions >= 3.7.1.
	//
	// Info command to use whether UserServicesAlternate is true or false:
	//
	// If false, use:
	// IP address: service-clear-std
	// TLS IP address: service-tls-std
	// Peers addresses: peers-clear-std
	// Peers TLS addresses: peers-tls-std
	// If true, use:
	// IP address: service-clear-alt
	// TLS IP address: service-tls-alt
	// Peers addresses: peers-clear-alt
	// Peers TLS addresses: peers-tls-alt
	UseServicesAlternate bool // false

	// RackAware directs the client to update rack information on intervals.
	// When this feature is enabled, the client will prefer to use nodes which reside
	// on the same rack as the client for read transactions. The application should also set the RackId, and
	// use the ReplicaPolicy.PREFER_RACK for reads.
	// This feature is in particular useful if the cluster is in the cloud and the cloud provider
	// is charging for network bandwidth out of the zone. Keep in mind that the node on the same rack
	// may not be the Master, and as such the data may be stale. This setting is particularly usable
	// for clusters that are read heavy.
	RackAware bool // false

	// RackIds defines the list of acceptable racks in order of preference. Nodes in RackIds[0] are chosen first.
	// If a node is not found in rackIds[0], then nodes in rackIds[1] are searched, and so on.
	// If rackIds is set, ClientPolicy.RackId is ignored.
	//
	// ClientPolicy.RackAware, ReplicaPolicy.PREFER_RACK and server rack
	// configuration must also be set to enable this functionality.
	RackIds []int // nil

	// TlsConfig specifies TLS secure connection policy for TLS enabled servers.
	// For better performance, we suggest preferring the server-side ciphers by
	// setting PreferServerCipherSuites = true.
	TlsConfig *tls.Config //= nil

	// IgnoreOtherSubnetAliases helps to ignore aliases that are outside main subnet
	IgnoreOtherSubnetAliases bool //= false

	// SeedOnlyCluster enforces the client to use only the seed addresses.
	// Peers nodes for the cluster are not discovered and seed nodes are
	// retained despite connection failures.
	SeedOnlyCluster bool // = false

	// Application id is used to identify application so that client operations can be correlated
	// with server side metrics.
	ApplicationId string

	// Determianes the interval for checking for configuration changes using configProvider.
	ConfigInterval time.Duration // = 5 second

	// ValidateUTF8 enables a pre-write check that every string value sent in a
	// write operation contains only valid UTF-8 bytes. Default: false.
	//
	// Go's string type is a sequence of bytes and is not type-enforced to be
	// valid UTF-8. The Aerospike wire protocol and server-side string
	// operations (introduced in server 8.2.0) assume string particles are
	// valid UTF-8: invalid bytes cause silently wrong results in some ops
	// (e.g. StrLen, StrSubstr, StrInsert, StrPadStart) and PARAMETER_ERROR
	// in others (e.g. StrUpper, StrFind, StrRegexReplace).
	//
	// When enabled, writes containing invalid UTF-8 fail fast with
	// PARAMETER_ERROR before being sent to the server. The check is O(n)
	// per string and short-circuits on ASCII via unicode/utf8.ValidString.
	//
	// Default is false for backward compatibility — applications may today
	// rely on round-tripping arbitrary bytes through string bins. New
	// applications and any caller that touches string operations should
	// set this to true.
	ValidateUTF8 bool //= false
}

// NewClientPolicy generates a new ClientPolicy with default values.
func NewClientPolicy() *ClientPolicy {
	return &ClientPolicy{
		AuthMode:                    AuthModeInternal,
		Timeout:                     30 * time.Second,
		IdleTimeout:                 0 * time.Second,
		LoginTimeout:                10 * time.Second,
		ConnectionQueueSize:         100,
		OpeningConnectionThreshold:  0,
		FailIfNotConnected:          true,
		TendInterval:                time.Second,
		LimitConnectionsToQueueSize: true,
		IgnoreOtherSubnetAliases:    false,
		MaxErrorRate:                100,
		ErrorRateWindow:             1,
		SeedOnlyCluster:             false,
		ConfigInterval:              time.Second * 5,

		DiscoveryRefreshInterval:     30 * time.Second,
		DiscoveryRefreshTimeout:      10 * time.Second,
		DiscoveryTendRefreshDeadline: 100 * time.Millisecond,
	}
}

// RequiresAuthentication returns true if a User or Password is set for ClientPolicy.
func (cp *ClientPolicy) RequiresAuthentication() bool {
	return (cp.User != "") || (cp.Password != "") || (cp.AuthMode == AuthModePKI)
}

func (cp *ClientPolicy) servicesString() string {
	if cp.UseServicesAlternate {
		return "services-alternate"
	}
	return "services"
}

func (cp *ClientPolicy) serviceString() string {
	if cp.TlsConfig == nil {
		if cp.UseServicesAlternate {
			return "service-clear-alt"
		}
		return "service-clear-std"
	}

	if cp.UseServicesAlternate {
		return "service-tls-alt"
	}
	return "service-tls-std"
}

func (cp *ClientPolicy) peersString() string {
	if cp.TlsConfig != nil {
		if cp.UseServicesAlternate {
			return "peers-tls-alt"
		}
		return "peers-tls-std"
	}

	if cp.UseServicesAlternate {
		return "peers-clear-alt"
	}
	return "peers-clear-std"
}

// copyClientPolicy creates a new BasePolicy instance and copies the values from the source policy.
func (cp *ClientPolicy) copy() *ClientPolicy {
	if cp == nil {
		return nil
	}

	response := *cp
	response.seedCandidateProviderFactories = maps.Clone(cp.seedCandidateProviderFactories)
	response.addressTranslatorFactories = maps.Clone(cp.addressTranslatorFactories)
	return &response
}

// SeedCandidateProviderFactory builds a seed candidate provider from the
// option keys of the configuration file's discovery block.
type SeedCandidateProviderFactory func(options map[string]any) (SeedCandidateProvider, Error)

// AddressTranslatorFactory builds an address translator from the option keys
// of the configuration file's translation block.
type AddressTranslatorFactory func(options map[string]any) (AddressTranslator, Error)

// RegisterSeedCandidateProvider registers a seed candidate provider factory
// under a name. When static.client.discovery.provider in the configuration
// file names it, the client calls the factory once, at client creation, with
// the block's other keys as the options map and uses the result as the seed
// provider. The factory runs at most once, at client creation; a factory
// error makes the file invalid until the next restart, and a reloaded file
// keeps the built provider. Register before creating the client, from one
// goroutine. The name must not be a built-in provider name or already
// registered.
func (cp *ClientPolicy) RegisterSeedCandidateProvider(name string, factory SeedCandidateProviderFactory) Error {
	if name == "" {
		return invalidRegistration("seed candidate provider", name, "empty")
	}
	if isStandardSeedProviderName(name) {
		return invalidRegistration("seed candidate provider", name, "built-in name")
	}
	if factory == nil {
		return invalidRegistration("seed candidate provider", name, "nil factory")
	}
	return registerFactory(&cp.seedCandidateProviderFactories, "seed candidate provider", name, factory)
}

// RegisterAddressTranslator registers an address translator factory under a
// name. When static.client.translation.provider in the configuration file
// names it, the client calls the factory once, at client creation, with the
// block's other keys as the options map and uses the result as the address
// translator. The factory runs at most once, at client creation; a factory
// error makes the file invalid until the next restart, and a reloaded file
// keeps the built translator. Register before creating the client, from one
// goroutine. The name must not be a built-in translator name or already
// registered.
func (cp *ClientPolicy) RegisterAddressTranslator(name string, factory AddressTranslatorFactory) Error {
	if name == "" {
		return invalidRegistration("address translator", name, "empty")
	}
	if isStandardTranslatorName(name) {
		return invalidRegistration("address translator", name, "built-in name")
	}
	if factory == nil {
		return invalidRegistration("address translator", name, "nil factory")
	}
	return registerFactory(&cp.addressTranslatorFactories, "address translator", name, factory)
}

func registerFactory[T any](dest *map[string]T, kind string, name string, factory T) Error {
	factories := *dest
	if factories == nil {
		factories = make(map[string]T)
		*dest = factories
	}
	if _, exists := factories[name]; exists {
		return invalidRegistration(kind, name, "already registered")
	}
	factories[name] = factory
	return nil
}

func invalidRegistration(kind string, name string, reason string) Error {
	if name == "" {
		return newError(types.PARAMETER_ERROR, "Invalid "+kind+" name: "+reason)
	}
	return newError(types.PARAMETER_ERROR, "Invalid "+kind+" name '"+name+"': "+reason)
}

func (cp *ClientPolicy) mapDynamic(dynConfig *DynConfig) *ClientPolicy {
	// Atomically load config to avoid race conditions
	currentConfig := dynConfig.config
	if currentConfig == nil || currentConfig.Dynamic == nil {
		return cp
	}

	if currentConfig.Dynamic.Client != nil {
		if currentConfig.Dynamic.Client.IdleTimeout != nil {
			configValue := time.Duration(*currentConfig.Dynamic.Client.IdleTimeout) * time.Second
			cp.IdleTimeout = configValue
			if dynConfig.logUpdate.Load() {
				logger.Logger.Info("IdleTimeout set to %s", configValue.String())
			}
		}
		if currentConfig.Dynamic.Client.Timeout != nil {
			configValue := time.Duration(*currentConfig.Dynamic.Client.Timeout) * time.Millisecond
			cp.Timeout = configValue
			if dynConfig.logUpdate.Load() {
				logger.Logger.Info("Timeout set to %s", configValue.String())
			}
		}
		if currentConfig.Dynamic.Client.ErrorRateWindow != nil {
			configValue := *currentConfig.Dynamic.Client.ErrorRateWindow
			cp.ErrorRateWindow = configValue
			if dynConfig.logUpdate.Load() {
				logger.Logger.Info("ErrorRateWindow set to %d", configValue)
			}
		}
		if currentConfig.Dynamic.Client.MaxErrorRate != nil {
			configValue := *currentConfig.Dynamic.Client.MaxErrorRate
			cp.MaxErrorRate = configValue
			if dynConfig.logUpdate.Load() {
				logger.Logger.Info("MaxErrorRate set to %d", configValue)
			}
		}
		if currentConfig.Dynamic.Client.LoginTimeout != nil {
			configValue := time.Duration(*currentConfig.Dynamic.Client.LoginTimeout) * time.Millisecond
			cp.LoginTimeout = configValue
			if dynConfig.logUpdate.Load() {
				logger.Logger.Info("LoginTimeout set to %s", configValue.String())
			}
		}
		if currentConfig.Dynamic.Client.RackAware != nil {
			configValue := *currentConfig.Dynamic.Client.RackAware
			cp.RackAware = configValue
			if dynConfig.logUpdate.Load() {
				logger.Logger.Info("RackAware set to %t", configValue)
			}
		}
		if currentConfig.Dynamic.Client.RackIds != nil {
			configValue := *currentConfig.Dynamic.Client.RackIds
			cp.RackIds = configValue
			if dynConfig.logUpdate.Load() {
				logger.Logger.Info("RackIds set to %v", configValue)
			}
		}
		if currentConfig.Dynamic.Client.TendInterval != nil {
			configValue := time.Duration(*currentConfig.Dynamic.Client.TendInterval) * time.Millisecond
			cp.TendInterval = configValue
			if dynConfig.logUpdate.Load() {
				logger.Logger.Info("TendInterval set to %s", configValue.String())
			}
		}
		if currentConfig.Dynamic.Client.UseServiceAlternate != nil {
			configValue := *currentConfig.Dynamic.Client.UseServiceAlternate
			cp.UseServicesAlternate = configValue
			if dynConfig.logUpdate.Load() {
				logger.Logger.Info("UseServicesAlternate set to %t", configValue)
			}
		}
		if currentConfig.Dynamic.Client.ApplicationId != nil {
			configValue := *currentConfig.Dynamic.Client.ApplicationId
			cp.ApplicationId = configValue
			if dynConfig.logUpdate.Load() {
				logger.Logger.Info("ApplicationId set to %s", configValue)
			}
		}
	}

	return cp
}

func (cp *ClientPolicy) mapStatic(dynConfig *DynConfig) *ClientPolicy {
	// Atomically load config to avoid race conditions
	currentConfig := dynConfig.config
	if currentConfig == nil || currentConfig.Static == nil {
		return cp
	}

	if currentConfig.Static.Client != nil {
		if currentConfig.Static.Client.ConfigInterval != nil {
			cp.ConfigInterval = time.Duration(*currentConfig.Static.Client.ConfigInterval) * time.Second
		}
		if currentConfig.Static.Client.ConnectionQueueSize != nil {
			cp.ConnectionQueueSize = *currentConfig.Static.Client.ConnectionQueueSize
		}
		if currentConfig.Static.Client.MinConnectionsPerNode != nil {
			cp.MinConnectionsPerNode = *currentConfig.Static.Client.MinConnectionsPerNode
		}
		if currentConfig.Static.Client.IpMap != nil {
			cp.IpMap = *currentConfig.Static.Client.IpMap
		}
		if currentConfig.Static.Client.UseServicesAlternate != nil {
			cp.UseServicesAlternate = *currentConfig.Static.Client.UseServicesAlternate
		}
		cp.applyStaticTranslation(currentConfig.Static.Client.Translation, dynConfig.registeredTranslator, dynConfig.dsn)
		cp.applyStaticDiscovery(currentConfig.Static.Client.Discovery, dynConfig.registeredSeedProvider, dynConfig.dsn)
	}

	return cp
}

// applyStaticDiscovery maps the static.client.discovery keys onto this policy.
// An invalid merge_policy or execution_mode is logged and the code-level value
// is kept. Millisecond durations are copied as-is. Tend-mode range checks run
// when the cluster is created. A provider set in code and replaced by the file
// is logged and not closed.
func (cp *ClientPolicy) applyStaticDiscovery(discovery *dynconfig.DiscoveryConfig, registeredSeedProvider SeedCandidateProvider, configSource string) {
	if discovery == nil {
		return
	}
	// YAML static.client.discovery.provider → SeedProvider
	//   static          → nil (NewClient hosts, StaticSeedCandidateProvider at cluster create)
	//   dns             → registeredSeedProvider (built once at NewClient)
	//   aws-tags        → registeredSeedProvider (built once at NewClient)
	//   registered name → registeredSeedProvider (factory ran once at NewClient)
	if discovery.Provider != nil {
		fileProvider, replaces := registeredSeedProvider, registeredSeedProvider != nil
		if *discovery.Provider == seedProviderNameStatic {
			fileProvider, replaces = nil, true
		}
		if replaces {
			if cp.SeedProvider != nil {
				logger.Logger.Warn("Seed provider %s set in code is replaced by static.client.discovery.provider %s in %s",
					seedProviderDisplayName(cp.SeedProvider), *discovery.Provider, configSource)
			}
			cp.SeedProvider = fileProvider
		}
	}
	if discovery.MergePolicy != nil {
		if policy, err := parseSeedMergePolicy(*discovery.MergePolicy); err != nil {
			logger.Logger.Warn("Ignoring static.client.discovery.merge_policy: %s", err.Error())
		} else {
			cp.SeedMergePolicy = policy
		}
	}
	if discovery.ExecutionMode != nil {
		if mode, err := parseDiscoveryExecutionMode(*discovery.ExecutionMode); err != nil {
			logger.Logger.Warn("Ignoring static.client.discovery.execution_mode: %s", err.Error())
		} else {
			cp.DiscoveryExecutionMode = mode
		}
	}
	if discovery.RefreshIntervalMs != nil {
		cp.DiscoveryRefreshInterval = time.Duration(*discovery.RefreshIntervalMs) * time.Millisecond
	}
	if discovery.RefreshTimeoutMs != nil {
		cp.DiscoveryRefreshTimeout = time.Duration(*discovery.RefreshTimeoutMs) * time.Millisecond
	}
	if discovery.TendRefreshDeadlineMs != nil {
		cp.DiscoveryTendRefreshDeadline = time.Duration(*discovery.TendRefreshDeadlineMs) * time.Millisecond
	}
}

// applyStaticTranslation maps the static.client.translation keys. A block
// that is not a valid translator is logged and ignored as a whole. An invalid
// on_miss token is logged and the code-level value is kept. A translator set in
// code and replaced by the file is logged and not closed.
func (cp *ClientPolicy) applyStaticTranslation(translation *dynconfig.TranslationConfig, registeredTranslator AddressTranslator, configSource string) {
	if translation == nil {
		return
	}

	// YAML static.client.translation.provider → AddressTranslator
	//   registered name → registeredTranslator (factory ran once at NewClient)
	//   static-map      → StaticMapAddressTranslator (nil map keeps the IpMap default)
	//   port-map        → PortMapAddressTranslator
	//   pass-through    → PassThroughAddressTranslator
	translator := registeredTranslator
	if translator == nil {
		var err Error
		if translator, err = translatorFromStaticConfig(translation); err != nil {
			logger.Logger.Warn("Ignoring static.client.translation: %s", err.Error())
			return
		}
	}

	if translation.OnMiss != nil {
		if mode, err := parseTranslationMissMode(*translation.OnMiss); err != nil {
			logger.Logger.Warn("Ignoring static.client.translation.on_miss: %s", err.Error())
		} else {
			cp.TranslationOnMiss = mode
		}
	}

	if translator != nil {
		if cp.AddressTranslator != nil {
			logger.Logger.Warn("Address translator %s set in code is replaced by static.client.translation.provider %s in %s",
				translatorDisplayName(cp.AddressTranslator), translationProviderName(translation), configSource)
		}
		cp.AddressTranslator = translator
	}
}

// translationProviderName is the static.client.translation.provider value, defaulting to static-map.
func translationProviderName(translation *dynconfig.TranslationConfig) string {
	if translation.Provider != nil {
		return *translation.Provider
	}
	return translatorNameStaticMap
}

// translatorFromStaticConfig builds the YAML translator. A nil translator
// with a nil error means the block leaves the default translator in place.
func translatorFromStaticConfig(translation *dynconfig.TranslationConfig) (AddressTranslator, Error) {
	name := translationProviderName(translation)

	if name != translatorNameStaticMap && name != translatorNamePortMap && name != translatorNamePassThrough {
		return nil, newError(types.PARAMETER_ERROR, "Invalid static.client.translation.provider `"+name+"`. Valid values are static-map, port-map and pass-through")
	}
	if translation.StaticMap != nil && name != translatorNameStaticMap {
		return nil, newError(types.PARAMETER_ERROR, "static.client.translation.static_map is only valid with provider static-map, not `"+name+"`")
	}
	if translation.PortMap != nil && name != translatorNamePortMap {
		return nil, newError(types.PARAMETER_ERROR, "static.client.translation.port_map is only valid with provider port-map, not `"+name+"`")
	}

	switch name {
	case translatorNameStaticMap:
		if translation.StaticMap == nil {
			return nil, nil
		}
		return NewStaticMapAddressTranslator(*translation.StaticMap), nil
	case translatorNamePortMap:
		if translation.PortMap == nil {
			return nil, newError(types.PARAMETER_ERROR, "static.client.translation.port_map is required with provider port-map")
		}
		return NewPortMapAddressTranslator(*translation.PortMap)
	default:
		return NewPassThroughAddressTranslator(), nil
	}
}

// validateStaticConfig rejects a configuration whose discovery, translation
// or ip_map settings are invalid. The caller then ignores the whole file,
// instead of applying the valid keys.
func validateStaticConfig(config *dynconfig.Config,
	seedCandidateProviderFactories map[string]SeedCandidateProviderFactory,
	addressTranslatorFactories map[string]AddressTranslatorFactory) Error {
	if config == nil || config.Static == nil || config.Static.Client == nil {
		return nil
	}
	client := config.Static.Client

	if discovery := client.Discovery; discovery != nil {
		providerName := ""
		if discovery.Provider != nil {
			providerName = *discovery.Provider
		}
		if err := requireYamlWithProvider(providerName, seedProviderNameDns, dnsConfigPath, discovery.DNS != nil, func() Error {
			return validateDnsConfig(discovery.DNS)
		}); err != nil {
			return err
		}
		if err := requireYamlWithProvider(providerName, seedProviderNameAwsTags, awsConfigPath, discovery.AWS != nil, func() Error {
			return validateAwsConfig(discovery.AWS)
		}); err != nil {
			return err
		}
		if providerName != "" && !isStandardSeedProviderName(providerName) {
			if _, registered := seedCandidateProviderFactories[providerName]; !registered {
				return newError(types.PARAMETER_ERROR, "Invalid static.client.discovery.provider value '"+providerName+
					"': valid values: "+validSeedProviderValues(seedCandidateProviderFactories))
			}
		}
		if discovery.MergePolicy != nil {
			if _, err := parseSeedMergePolicy(*discovery.MergePolicy); err != nil {
				return err
			}
		}
		if discovery.ExecutionMode != nil {
			if _, err := parseDiscoveryExecutionMode(*discovery.ExecutionMode); err != nil {
				return err
			}
		}
		if err := validateYamlTimeoutMs("static.client.discovery.refresh_interval_ms", discovery.RefreshIntervalMs); err != nil {
			return err
		}
		if err := validateYamlTimeoutMs("static.client.discovery.refresh_timeout_ms", discovery.RefreshTimeoutMs); err != nil {
			return err
		}
		if err := validateYamlTimeoutMs("static.client.discovery.tend_refresh_deadline_ms", discovery.TendRefreshDeadlineMs); err != nil {
			return err
		}
	}

	if translation := client.Translation; translation != nil {
		if client.IpMap != nil && translation.StaticMap != nil {
			return newError(types.PARAMETER_ERROR, "static.client.translation.static_map and static.client.ip_map are both set. Set one of them")
		}
		if translation.OnMiss != nil {
			if _, err := parseTranslationMissMode(*translation.OnMiss); err != nil {
				return err
			}
		}
		registered := false
		if translation.Provider != nil {
			_, registered = addressTranslatorFactories[*translation.Provider]
		}
		if registered {
			if translation.StaticMap != nil {
				return newError(types.PARAMETER_ERROR, "static.client.translation.static_map is only valid with provider static-map, not '"+*translation.Provider+"'")
			}
			if translation.PortMap != nil {
				return newError(types.PARAMETER_ERROR, "static.client.translation.port_map is only valid with provider port-map, not '"+*translation.Provider+"'")
			}
		} else if _, err := translatorFromStaticConfig(translation); err != nil {
			if translation.Provider != nil && !isStandardTranslatorName(*translation.Provider) {
				return newError(types.PARAMETER_ERROR, "Invalid static.client.translation.provider value '"+*translation.Provider+
					"': valid values: "+strings.Join(append([]string{translatorNameStaticMap, translatorNamePortMap, translatorNamePassThrough}, slices.Sorted(maps.Keys(addressTranslatorFactories))...), ", "))
			}
			return err
		}
	}

	return nil
}

// requireYamlWithProvider enforces that a YAML map such as discovery.dns is
// required with that provider and only valid with it.
func requireYamlWithProvider(providerName, expectedName, configPath string, present bool, validate func() Error) Error {
	if providerName == expectedName {
		if !present {
			return newError(types.PARAMETER_ERROR, configPath+" is required with provider "+expectedName)
		}
		return validate()
	}
	if present {
		return newError(types.PARAMETER_ERROR, configPath+" is only valid with provider "+expectedName)
	}
	return nil
}

// missingYamlKey is the error when a required YAML field is absent.
func missingYamlKey(path string) Error {
	return newError(types.PARAMETER_ERROR, path+" is required")
}

// invalidYamlValue is the error when a YAML field is present but the wrong shape.
func invalidYamlValue(path, shown, expected string) Error {
	return newError(types.PARAMETER_ERROR, "Invalid "+path+" value '"+shown+"': expected "+expected)
}

// validateYamlPort accepts an unset port. A set port must be 1–65535.
func validateYamlPort(path string, port *int) Error {
	if port != nil && (*port < 1 || *port > 65535) {
		return invalidYamlValue(path, strconv.Itoa(*port), "an integer from 1 to 65535")
	}
	return nil
}

// validateYamlTimeoutMs accepts an unset timeout. A set timeout_ms must be >= 1.
func validateYamlTimeoutMs(path string, ms *int) Error {
	if ms != nil && *ms < 1 {
		return invalidYamlValue(path, strconv.Itoa(*ms), "an integer from 1 to 2147483647")
	}
	return nil
}

func validSeedProviderValues(factories map[string]SeedCandidateProviderFactory) string {
	names := []string{seedProviderNameStatic, seedProviderNameDns, seedProviderNameAwsTags}
	if factories != nil {
		names = append(names, slices.Sorted(maps.Keys(factories))...)
	}
	return strings.Join(names, ", ")
}

// patchDynamic applies the dynamic configuration and generates a new policy.
func (policy *ClientPolicy) patchDynamic(dynConfig *DynConfig) *ClientPolicy {
	if dynConfig == nil {
		return policy
	}

	config := dynConfig.getConfigIfNotLoadedOrInitialized()

	if config != nil && ((config.Dynamic != nil && config.Dynamic.Client != nil) || (config.Static != nil && config.Static.Client != nil)) {
		// User has provided a custom policy. We need to apply the dynamic configuration.
		if policy != nil {
			return policy.copy().mapStatic(dynConfig).mapDynamic(dynConfig)
		} else {
			// Passed in policy is nil, fetch mapped default policy from cache.
			return (*dynConfig.client.dynDefaultClientPolicy).Load()
		}
	} else {
		return policy
	}
}

const defaultIdleTimeout = 55 * time.Second

func (cp *ClientPolicy) withRuntimeLimits() *ClientPolicy {
	policy := cp.ensureErrorRates()
	if policy.IdleTimeout <= 0 {
		policy.IdleTimeout = defaultIdleTimeout
	}
	return policy
}

// maxErrorRate is the maximum number of errors allowed in a window
// errorRateWindow is the time window in which the errors are counted
// The value for maxErrorRate has to fall within the ratio of errorRateWindow:maxErrorRate, where the ratio is set to be 1:100.
// Returning calling policy to support chaining.
func (cp *ClientPolicy) ensureErrorRates() *ClientPolicy {
	// Returning a copy to avoid modifying the original policy and avoiding potential race conditions.
	returnPolicy := cp.copy()
	var errorRateWindow, maxErrorRate int
	errorRateWindow = max(cp.ErrorRateWindow, ERROR_RATE_MIN_VALUE)

	// MaxErrorRate set by user must be within the ratio of 1:100 of ErrorRateWindow to MaxErrorRate.
	if errorRateWindow*MAX_ERROR_RATE_MIN_VALUE >= cp.MaxErrorRate {
		maxErrorRate = cp.MaxErrorRate
	} else {
		logger.Logger.Warn(
			"Invalid circuit breaker configuration: MaxErrorRate: %d, ErrorRateWindow: %d, ratio: %.2f. The ratio (MaxErrorRate/ErrorRateWindow) must be between 1 and 100. Resetting to defaults - MaxErrorRate: %d and ErrorRateWindow: %d",
			cp.MaxErrorRate, errorRateWindow, float64(cp.MaxErrorRate)/float64(errorRateWindow), MAX_ERROR_RATE_MIN_VALUE, ERROR_RATE_MIN_VALUE)
		maxErrorRate = MAX_ERROR_RATE_MIN_VALUE
	}

	returnPolicy.ErrorRateWindow = errorRateWindow
	returnPolicy.MaxErrorRate = maxErrorRate

	return returnPolicy
}

// requirePluginDefaultsByValue rejects a plugin that embeds its defaults as a nil
// pointer when FailIfNotConnected is set, and otherwise logs, closes and drops it.
func (cp *ClientPolicy) requirePluginDefaultsByValue() (*ClientPolicy, Error) {
	usable := *cp
	if err := requireTranslatorDefaultsEmbeddedByValue(cp.AddressTranslator); err != nil {
		if cp.FailIfNotConnected {
			return nil, err
		}
		logger.Logger.Error("%s. Ignoring the translator.", err)
		closeAddressTranslator(cp.AddressTranslator)
		usable.AddressTranslator = nil
	}
	if err := requireSeedProviderDefaultsEmbeddedByValue(cp.SeedProvider); err != nil {
		if cp.FailIfNotConnected {
			return nil, err
		}
		logger.Logger.Error("%s. Ignoring the provider.", err)
		closeSeedProvider(cp.SeedProvider)
		usable.SeedProvider = nil
	}
	return &usable, nil
}

// defaultsReachable reports whether the embedded defaults marker can be called without a nil-pointer panic.
func defaultsReachable(mustEmbedMarker func()) (reachable bool) {
	defer func() {
		recover()
	}()
	mustEmbedMarker()
	return true
}
