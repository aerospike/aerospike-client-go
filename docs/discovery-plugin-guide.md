# Writing a seed candidate provider or address translator

This guide is for writing a custom `SeedCandidateProvider` or `AddressTranslator`. The YAML
keys, the built-in names and reload are covered in
[YAML configuration: discovery and translation](yaml-config-discovery.md).

A provider returns the seed hosts the client tries when it creates the cluster, and when
it re-seeds because no node is active. It does not define cluster membership: nodes come
from the servers' peers lists. A translator rewrites each address a server advertises into
the address the client connects to.

## Model

```go
type SeedCandidateProvider interface {
	RefreshSeedCandidates(seedContext *SeedCandidateContext) ([]*Host, error)
	NeedsPeriodicRefresh() bool
	SupportsDeadline() bool
}

type AddressTranslator interface {
	Translate(advertised Endpoint) (translated Host, ok bool)
}
```

Optional interfaces:

| Interface | Implemented by | Purpose |
| --- | --- | --- |
| `io.Closer` | provider or translator | Release resources when the client closes. |
| `ClusterViewChangeObserver` | translator | `OnClusterViewChanged(viewChange int64)`, to drop cached state when the cluster view changes. |

Declare the optional interfaces so the build checks the signatures. A `Close` method
without an `error` result is not an `io.Closer` and is never called:

```go
var _ io.Closer = (*myProvider)(nil)
var _ aerospike.ClusterViewChangeObserver = (*myTranslator)(nil)
```

`SeedCandidateContext` carries `ClusterName` (`ClientPolicy.ClusterName`), `ConfiguredSeeds`
(the hosts passed to the client, read-only) and `TendIteration` (0 on the first call, then
the refresh count; informational only).

A provider or translator must not start goroutines or timers of its own.

## Built-ins

| Name | Constructor | Periodic refresh | Execution modes |
| --- | --- | --- | --- |
| `static` (default) | `NewStaticSeedCandidateProvider` | No. Called once, at client creation; no I/O. | Either |
| `dns` | `NewDnsSeedCandidateProvider` | Yes. Every I/O of one refresh is bounded by `Timeout` (default 2s in `thread` mode, 80ms in `tend` mode). | `thread` and `tend` |
| `aws-tags` | `NewAwsEc2TagSeedCandidateProvider` | Yes. One refresh, credentials included, is bounded by `Timeout` (default 5s). | `thread` only |

| Name | Constructor | Mapping |
| --- | --- | --- |
| `static-map` (default) | `NewStaticMapAddressTranslator` | Advertised host to `host` (port kept) or `host:port`. Used over `ClientPolicy.IpMap` when no translator is set. |
| `port-map` | `NewPortMapAddressTranslator` | Advertised `host:port` or node name to `host:port`. |
| `pass-through` | `NewPassThroughAddressTranslator` | Every advertised address unchanged. |

## Registration and ownership

A provider or translator is set in code (`ClientPolicy.SeedProvider`,
`ClientPolicy.AddressTranslator`), or registered by name and selected by the YAML file:

```go
type SeedCandidateProviderFactory func(options map[string]any) (SeedCandidateProvider, Error)
type AddressTranslatorFactory func(options map[string]any) (AddressTranslator, Error)

func (cp *ClientPolicy) RegisterSeedCandidateProvider(name string, factory SeedCandidateProviderFactory) Error
func (cp *ClientPolicy) RegisterAddressTranslator(name string, factory AddressTranslatorFactory) Error
```

Register before creating the client, from one goroutine. The factory is called once, at
client creation, with every key of the YAML block except `provider`. Build lookup tables in
the factory, so that `Translate` only reads them. See
[Registered providers and translators](yaml-config-discovery.md#registered-providers-and-translators).

The client owns each provider and translator it was created with:

- `Close` is called once, after the client's last call to the plugin has returned. That happens
  when the client closes, when client creation fails, or when the client rejects the
  configuration file that named the plugin. In the last case the plugin was never used and the
  client keeps running.
- An error or panic from `Close` is logged at warning level and not returned.
- A plugin shared by several clients is closed by each of them.
- A plugin set in code and replaced by the YAML file is not closed. The replacement is logged
  at warning level.

## Execution modes

`ClientPolicy.DiscoveryExecutionMode` (YAML `discovery.execution_mode`) selects where the
periodic refreshes of a provider run. A provider whose `NeedsPeriodicRefresh` returns false
is called once, at client creation, in either mode.

| Mode | Where refreshes run | Bound on a refresh |
| --- | --- | --- |
| `DiscoveryExecutionThread` (`thread`, default) | One goroutine per client makes every refresh, the first one included, every `DiscoveryRefreshInterval`. The tend goroutine never calls the provider. | `DiscoveryRefreshTimeout` (default 10s), measured, not enforced. |
| `DiscoveryExecutionTend` (`tend`) | No goroutine is started. The first refresh runs during client creation, later ones on the tend goroutine every `DiscoveryRefreshInterval / TendInterval` tends. | `DiscoveryTendRefreshDeadline` (default 100ms), measured, not enforced. `SupportsDeadline` must return true. |

Client creation fails with `PARAMETER_ERROR` in these cases. A negative duration is
rejected with any provider; the other cases apply to a periodic provider. A zero duration
means the default.

| Case | Error |
| --- | --- |
| `DiscoveryRefreshInterval`, `DiscoveryRefreshTimeout` or `DiscoveryTendRefreshDeadline` negative, whatever the provider and mode | `Invalid discovery refresh timeout -2s. Must be greater than zero, or zero for the default` |
| `DiscoveryRefreshInterval` less than `TendInterval` | `Discovery refresh interval 500ms must be greater or equal to the tend interval 1s` |
| `tend` mode and `SupportsDeadline` false | `Seed candidate provider aws-tags does not support a deadline and cannot run in tend execution mode. Use thread execution mode` |
| `tend` mode and `DiscoveryTendRefreshDeadline` above half of `TendInterval` | `Invalid discovery tend refresh deadline 600ms. Must be greater than zero and at most half the tend interval 1s` |
| a `dns` or `aws-tags` timeout above the bound of the mode | `DNS seed provider timeout 150ms must be less or equal to the discovery tend refresh deadline 100ms` |

The client never interrupts a refresh. It measures the call after it returns:

| Case | Behaviour |
| --- | --- |
| `thread` mode, the call takes longer than `DiscoveryRefreshTimeout` | Logged at warning level and counted. A successful result is still used. There is no limit on overruns. |
| `thread` mode, the first refresh is not back within `DiscoveryRefreshTimeout` | Client creation continues with the seeds the merge policy leaves. A result that arrives later is used for later re-seeds. |
| `tend` mode, the call takes longer than `DiscoveryTendRefreshDeadline` | Logged at warning level and counted. A successful result is still used. The overrun blocks the tend for its full duration. |
| `tend` mode, three consecutive overruns | The provider is disabled for this client and the last published seeds stay in use. Logged at error level. A refresh within the deadline resets the count. |

When a tend finds no active node, it re-seeds from the seeds it already has. In `thread` mode
it also wakes the refresh goroutine without waiting for it, at most once per
`DiscoveryRefreshInterval`, and not while a refresh is running.

## Thread context

`SeedCandidateProvider`:

| Method | Goroutine | When | What it may do |
| --- | --- | --- | --- |
| `RefreshSeedCandidates` | `thread` mode, periodic: the refresh goroutine | At client creation, then every `DiscoveryRefreshInterval` and on an urgent refresh | Block, for example on a cloud API, within `DiscoveryRefreshTimeout`. |
| `RefreshSeedCandidates` | Not periodic: the goroutine that creates the client | Once, at client creation | Return quickly; client creation waits for it. |
| `RefreshSeedCandidates` | `tend` mode, periodic: the goroutine that creates the client, then the tend goroutine | At client creation, then every `DiscoveryRefreshInterval / TendInterval` tends | In-memory work, or I/O bounded by `DiscoveryTendRefreshDeadline`. |
| `NeedsPeriodicRefresh`, `SupportsDeadline` | The goroutine that creates the client | At client creation | Return a constant. |
| `Close` | The refresh goroutine as it exits, when one runs; otherwise the goroutine that closes the client; the one that creates it when creation fails or when it rejects the configuration file | Once, after the last refresh has returned. `Client.Close` waits at most `DiscoveryRefreshTimeout` for the refresh goroutine. | Release resources. |

`AddressTranslator`:

| Method | Goroutine | When | What it may do |
| --- | --- | --- | --- |
| `Translate` | The goroutine that creates the client while it seeds the cluster, then the tend goroutine | For every advertised address: when a seed is validated, and when a node's peers list changes | In-memory lookup only. No locks, no I/O, no DNS resolution. Target p99 under 1 ms. |
| `OnClusterViewChanged` | The tend goroutine | When a tend changes the node set or an advertised address; `viewChange` increases by 1 each time | In-memory only. A panic is logged at warning level and does not stop the tend. |
| `Close` | The goroutine that closes the client, after tend has stopped; the one that creates it when creation fails or when it rejects the configuration file | Once, after every other call has returned | Release resources. |

## Writing a provider

- Return hosts in preference order; the first is tried first.
- An empty list is a valid result, not an error. The merge policy decides what it does.
- Return an error when the refresh fails. The client logs it at warning level and keeps the
  current seeds. A panic is handled the same way.
- A host that is nil, has an empty name or has a port outside 1 to 65535 fails the whole
  refresh, the same as an error. The message names the index of the host. A host identical to
  a configured seed (same name and port) is accepted without these checks.
- Set `TLSName` on returned hosts when TLS is enabled. An empty TLS name defaults to the
  cluster name when `ClientPolicy.ClusterName` is set, otherwise to the host name.

At client creation, when the first refresh fails or returns no hosts and the merge policy
leaves no seed, creation fails with `SEED_DISCOVERY_FAILED` (-27):

```
Seed candidate provider aws-tags returned no hosts and no seed host is left (merge_policy merge, configured seeds: 0)
```

## Writing a translator

- Return `(host, true)` for a hit, even when the host equals the advertised one.
- Return `(Host{}, false)` for a miss. A returned port outside 1 to 65535 is a miss too. The
  client applies `ClientPolicy.TranslationOnMiss`; do not implement it in the translator.
- The TLS name of the returned host is ignored, see [TLS identity](#tls-identity).
- A translator may return a host name. The client resolves it when it connects.

`Endpoint` fields:

| Field | Meaning |
| --- | --- |
| `NodeName` | Name of the node that advertised the address. |
| `TLSName` | TLS name of the node. |
| `Host`, `Port` | The advertised host name or IP address, and port. |
| `SourceList` | `SourceListAlternate` when `ClientPolicy.UseServicesAlternate` is true (the `-alt` lists, set by the server's `alternate-access-address` and `alternate-access-port`), `SourceListStandard` otherwise. |

Key the translator's table on the list in use: a table written for the standard list misses
on every address when the client reads the alternate list.

## Merge policies

`ClientPolicy.SeedMergePolicy` (YAML `discovery.merge_policy`) combines the configured seeds
and the discovered seeds. Duplicates (same name and port) are removed, keeping the first.

| Policy | At client creation | On a later refresh | Use when |
| --- | --- | --- | --- |
| `SeedMergePolicyMerge` (`merge`, default) | Configured seeds, then discovered seeds. | Same. An empty result leaves the configured seeds. | Moving an existing deployment to discovery, or keeping a known endpoint next to discovery. |
| `SeedMergePolicyReplace` (`replace`) | Configured seeds, then discovered seeds. | Discovered seeds only. An empty result empties the list. | A new cloud deployment where the configured seeds only bootstrap the client. |
| `SeedMergePolicyDiscoveryOnly` (`discovery_only`) | Discovered seeds; the configured seeds when discovery returns none. | Same. | The configured seeds are an emergency fallback only. |

A refresh that fails keeps the current list. A re-seed does not call the provider: it tries
the current list in order.

## Translation misses

`ClientPolicy.TranslationOnMiss` (YAML `translation.on_miss`):

| Value | Behaviour |
| --- | --- |
| `TranslationMissPassThrough` (`pass_through`, default) | Connect to the advertised address unchanged, as `IpMap` does today. A translator set by the user logs the miss at warning level, once per node and address. |
| `TranslationMissStrict` (`strict`) | The address is not used and the node is not added. The miss is reported as `TRANSLATION_MISS` (-25) and retried on the next tend. A seed whose own address misses is not used either. |

```
Address translator port-map has no mapping for node BB9020011AC4202 advertised address 10.0.0.3:3000 in the standard list. Add a mapping for that endpoint or node, or set translation.on_miss to pass_through
```

## Collisions

No address is used by more than one node. Two addresses are the same when host and port
match after translation; no DNS resolution is done. A translator does not check for
collisions; the client does, for every translator.

- A peer skips an address another node already has and tries its next one.
- When a different node answers at one of the peer's addresses, as behind a load balancer,
  the peer stops and its other addresses are not tried.
- A peer left with no address of its own is not added, and `TRANSLATION_COLLISION` (-26) is
  reported. A known node is left unchanged.
- A peer with an unshared address that fails to connect has a connection failure, not a
  collision.

### Reading a collision message

The message lists each shared address with the node that owns it (the first three, then
`and N more`), and the addresses not tried:

```
Address translator port-map left node BB9030011AC4202 with no address of its own: lb.example.com:30001 is used by BB9020011AC4202. Give each node its own reachable address or mapping
```

Fix every listed address at once, not only the first.

## TLS identity

`Translate` rewrites only the address the client connects to. The client always uses the
advertised `TLSName`, whatever TLS name the returned host carries. The server certificate is
matched against the node's TLS name from its peers list, not against the host the translator
returned.

The match uses Go's standard certificate verification: subject alternative names only, a DNS
name compared case-insensitively, a single left-most wildcard label, and an IP address
matched against IP alternative names. The subject common name is not used.

## aws-tags IAM policy and credentials

Minimum IAM policy for the credentials the provider uses:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {"Effect": "Allow", "Action": ["ec2:DescribeInstances"], "Resource": "*"}
  ]
}
```

When `CredentialsHook` is set in code, it replaces the chain. Otherwise the first source
found, in this order, is used:

1. `Credentials` set in code;
2. environment variables `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN`;
3. static keys of profile `AWS_PROFILE` (default `default`) in the shared credentials file;
4. EKS web identity: `AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN`, through STS
   `AssumeRoleWithWebIdentity`;
5. ECS container credentials: `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` or
   `AWS_CONTAINER_CREDENTIALS_FULL_URI`;
6. the EC2 instance profile through IMDSv2, unless `AWS_EC2_METADATA_DISABLED` is `true`.

SSO, `credential_process`, `role_arn` profiles and cross-account roles are not in the
chain; use the hook for them. The source found is logged at info level as
`AWS EC2 seed provider credentials from <source>`. No key, token or signature is logged.

## Status codes

| Code | Name | When |
| --- | --- | --- |
| -25 | `types.TRANSLATION_MISS` | `on_miss` is `strict` and the translator has no mapping. |
| -26 | `types.TRANSLATION_COLLISION` | A peer is left with no address of its own. |
| -27 | `types.SEED_DISCOVERY_FAILED` | The provider fails or returns no hosts at client creation and no seed is left. |
| -28 | `types.ALTERNATE_ADDRESS_MISSING` | `UseServicesAlternate` is true and a node has no alternate address. |

These codes are returned on connect only when they are the reason no node or seed is
usable. Otherwise the failing address is skipped and logged at warning level.

## Deployment limits

On AWS, a Network Load Balancer has at most 50 listeners, each on one port. A layout that
gives every node its own port on one endpoint (`pass-through` with `alternate-access-port`,
or `port-map`) therefore reaches at most 50 nodes per endpoint. Above that, spread the nodes
over several endpoints. The client itself does not limit the number of nodes.

## Example

A provider that returns a host list the application updates, and a translator over a fixed
table. The provider only reads a field, so it runs in either execution mode:

```go
type hostListProvider struct {
	hosts atomic.Pointer[[]*aerospike.Host]
}

func newHostListProvider(options map[string]any) (aerospike.SeedCandidateProvider, aerospike.Error) {
	provider := &hostListProvider{}
	var hosts []*aerospike.Host
	for _, entry := range options["hosts"].([]any) {
		parsed, err := aerospike.NewHosts(entry.(string))
		if err != nil {
			return nil, err
		}
		hosts = append(hosts, parsed...)
	}
	provider.hosts.Store(&hosts)
	return provider, nil
}

func (provider *hostListProvider) SetHosts(hosts []*aerospike.Host) { provider.hosts.Store(&hosts) }

func (provider *hostListProvider) RefreshSeedCandidates(*aerospike.SeedCandidateContext) ([]*aerospike.Host, error) {
	return *provider.hosts.Load(), nil
}

func (provider *hostListProvider) NeedsPeriodicRefresh() bool { return true }
func (provider *hostListProvider) SupportsDeadline() bool     { return true }

type natTableTranslator struct {
	table map[string]aerospike.Host
}

func newNatTableTranslator(options map[string]any) (aerospike.AddressTranslator, aerospike.Error) {
	table := map[string]aerospike.Host{}
	for advertised, target := range options["table"].(map[string]any) {
		hosts, err := aerospike.NewHosts(target.(string))
		if err != nil {
			return nil, err
		}
		table[advertised] = *hosts[0]
	}
	return &natTableTranslator{table: table}, nil
}

func (translator *natTableTranslator) Translate(advertised aerospike.Endpoint) (aerospike.Host, bool) {
	host, ok := translator.table[net.JoinHostPort(advertised.Host, strconv.Itoa(advertised.Port))]
	return host, ok
}
```

Register both, then create the client:

```go
policy := aerospike.NewClientPolicy()
policy.RegisterSeedCandidateProvider("host-list", newHostListProvider)
policy.RegisterAddressTranslator("nat-table", newNatTableTranslator)
client, err := aerospike.NewClientWithPolicyAndHost(policy, seeds...)
```

```yaml
version: 1.2.0
static:
  client:
    discovery:
      provider: host-list
      hosts:
        - "192.0.2.1:3000"
        - "192.0.2.2:3000"
    translation:
      provider: nat-table
      on_miss: strict
      table:
        "192.0.2.1:3000": "lb.example.com:30001"
        "192.0.2.2:3000": "lb.example.com:30002"
```

With `on_miss: strict`, a node whose advertised address is not in `table` is not added.
