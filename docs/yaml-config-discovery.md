# YAML configuration: discovery and translation

These keys sit under `static.client` in the YAML config file named by the
`AEROSPIKE_CLIENT_CONFIG_URL` environment variable. Each key sets a `ClientPolicy` field
when the client is created and overrides the value set in code. A key that is absent
leaves the field as it is: the value set in code, otherwise the `ClientPolicy` default.
The file must contain a `version` key.

To write a custom seed candidate provider or address translator, see the
[plugin author guide](discovery-plugin-guide.md).

```yaml
version: 1.2.0
static:
  client:
    use_services_alternate: true
    discovery:
      provider: static
      merge_policy: merge
      execution_mode: thread
      refresh_interval_ms: 30000
      refresh_timeout_ms: 10000
      tend_refresh_deadline_ms: 100
    translation:
      provider: port-map
      on_miss: strict
      port_map:
        "10.0.0.1:3000": "lb.example.com:30001"
        "BB9020011AC4202": "lb.example.com:30002"
```

## How the file applies

- The `static.client` keys are read once, when the client is created. See [Reload](#reload).
- A provider or translator set in code (`ClientPolicy.SeedProvider`,
  `ClientPolicy.AddressTranslator`) is replaced when the file names one. The replacement is
  logged at warning level, and the replaced plugin is not closed:

  ```
  Seed provider *main.consulProvider set in code is replaced by static.client.discovery.provider dns in /etc/aerospike/client.yaml
  ```

- Unknown keys are ignored. A registered provider or translator receives every key of its
  block as options, see [Registered providers and translators](#registered-providers-and-translators).
- An invalid setting makes the whole file invalid, see [Invalid settings](#invalid-settings).

## `static.client`

| Key | Type | Values | Default | `ClientPolicy` field |
| --- | --- | --- | --- | --- |
| `ip_map` | map of string to string | advertised host to the host to connect to (the port is kept), or to `host:port` (both replaced) | none | `IpMap` |
| `use_services_alternate` | bool | `true`, `false` | `false` | `UseServicesAlternate` |

`ip_map` and `translation.static_map` cannot both be set.

## `static.client.discovery`

| Key | Type | Values | Default | `ClientPolicy` field |
| --- | --- | --- | --- | --- |
| `provider` | string | `static`, `dns`, `aws-tags`, or a name registered with `ClientPolicy.RegisterSeedCandidateProvider` | `static` | `SeedProvider` |
| `dns` | map | see [`static.client.discovery.dns`](#staticclientdiscoverydns) | none | `SeedProvider` (with `provider: dns`) |
| `aws` | map | see [`static.client.discovery.aws`](#staticclientdiscoveryaws) | none | `SeedProvider` (with `provider: aws-tags`) |
| `merge_policy` | string | `merge`, `replace`, `discovery_only`, see [Merge policies](discovery-plugin-guide.md#merge-policies) | `merge` | `SeedMergePolicy` |
| `execution_mode` | string | `thread`, `tend`, see [Execution mode](#execution-mode) | `thread` | `DiscoveryExecutionMode` |
| `refresh_interval_ms` | int | milliseconds, at least 1 | `30000` | `DiscoveryRefreshInterval` |
| `refresh_timeout_ms` | int | milliseconds, at least 1, `thread` mode only | `10000` | `DiscoveryRefreshTimeout` |
| `tend_refresh_deadline_ms` | int | milliseconds, at least 1, `tend` mode only | `100` | `DiscoveryTendRefreshDeadline` |

`provider` sets `SeedProvider` as follows:

| Value | `SeedProvider` |
| --- | --- |
| `static` | `nil`: the client uses the seed hosts passed to `NewClientWithPolicyAndHost`, the same as setting nothing. |
| `dns` | The provider `NewDnsSeedCandidateProvider` builds from the `dns` block. |
| `aws-tags` | The provider `NewAwsEc2TagSeedCandidateProvider` builds from the `aws` block. |
| a registered name | The provider its factory builds. |

The settings are checked when the client is created, the same as when they are set in code,
and only for a provider that needs periodic refresh. A value that fails the check fails
client creation.

### Execution mode

`execution_mode` selects where the periodic refreshes of `dns`, `aws-tags` or a custom
periodic provider run. `static` is called once, at client creation, in either mode.

| Value | Behaviour | Checked at client creation |
| --- | --- | --- |
| `thread` (default) | The client starts one goroutine that makes every refresh, the first one included. The tend goroutine never calls the provider. Client creation waits at most `refresh_timeout_ms` for the first refresh. A refresh that takes longer than `refresh_timeout_ms` is logged at warning level and its result is still used. | `refresh_interval_ms` at least `tend_interval`; `dns.timeout_ms` and `aws.timeout_ms` at most `refresh_timeout_ms`. |
| `tend` | No goroutine is started. The first refresh runs during client creation, later ones on the tend goroutine every `refresh_interval_ms / tend_interval` tends. A refresh that takes longer than `tend_refresh_deadline_ms` is logged at warning level and its result is still used. Three consecutive such refreshes disable the provider; the last published seeds stay in use. | The provider supports a deadline (`aws-tags` does not); `refresh_interval_ms` at least `tend_interval`; `tend_refresh_deadline_ms` at most half of `tend_interval`; `dns.timeout_ms` at most `tend_refresh_deadline_ms`. |

Details are in the [plugin author guide](discovery-plugin-guide.md#execution-modes).

## `static.client.discovery.dns`

`provider: dns` builds a DNS seed provider from the `dns` block. The block is required with
`provider: dns` and invalid with any other provider. Each refresh resolves every name in
`names` and returns the addresses as seed hosts.

```yaml
version: 1.2.0
static:
  client:
    discovery:
      provider: dns
      execution_mode: tend
      refresh_interval_ms: 30000
      tend_refresh_deadline_ms: 100
      dns:
        names:
          - seeds.aerospike.internal
        record_type: a
        port: 3000
        timeout_ms: 50
        servers:
          - 10.0.0.2
```

| Key | Type | Values | Default | `DnsSeedCandidateProviderConfig` field |
| --- | --- | --- | --- | --- |
| `names` | list of string | one or more DNS names, no duplicates (compared case-insensitively, trailing dot optional) | required | `Names` |
| `record_type` | string | `a` (A and AAAA records) or `srv`, in any case | `a` | `RecordType` |
| `port` | int | port of hosts from A and AAAA records; `srv` uses each record's port | `3000` | `Port` |
| `tls_name` | string | TLS name set on every returned host | none | `TLSName` |
| `timeout_ms` | int | milliseconds for every I/O of one refresh | `2000` in `thread` mode, `80` in `tend` mode | `Timeout` |
| `servers` | list of string | resolver IP addresses, `ip` or `ip:port` (IPv6 with a port in brackets, `"[2001:db8::1]:53"`) | the system resolvers, port 53 | `Servers` |

Every returned host is an IP address, so the client does no further name resolution when it
seeds from the result. `timeout_ms` must not exceed `refresh_timeout_ms` in `thread` mode, or
`tend_refresh_deadline_ms` in `tend` mode; client creation fails otherwise:

```
DNS seed provider timeout 150ms must be less or equal to the discovery tend refresh deadline 100ms
```

In `tend` mode with the default deadline, only a local resolver answers reliably in time.

The same provider in code:

```go
provider, err := aerospike.NewDnsSeedCandidateProvider(aerospike.DnsSeedCandidateProviderConfig{
	Names:   []string{"seeds.aerospike.internal"},
	Timeout: 50 * time.Millisecond,
	Servers: []string{"10.0.0.2"},
})
if err != nil {
	return err
}
policy := aerospike.NewClientPolicy()
policy.SeedProvider = provider
policy.DiscoveryExecutionMode = aerospike.DiscoveryExecutionTend
```

Split network: the seed name resolves only on the client's network, while each server
advertises a reachable alternate address. Point `servers` at the client network's resolver
and connect to the advertised alternate addresses unchanged:

```yaml
version: 1.2.0
static:
  client:
    use_services_alternate: true
    discovery:
      provider: dns
      merge_policy: discovery_only
      dns:
        names:
          - _aerospike._tcp.client-net.example.com
        record_type: srv
        timeout_ms: 50
        servers:
          - 10.20.0.2
    translation:
      provider: pass-through
```

This is valid only when every node advertises its own reachable alternate address. The same
settings in code:

```go
provider, err := aerospike.NewDnsSeedCandidateProvider(aerospike.DnsSeedCandidateProviderConfig{
	Names:      []string{"_aerospike._tcp.client-net.example.com"},
	RecordType: aerospike.DnsRecordTypeSRV,
	Timeout:    50 * time.Millisecond,
	Servers:    []string{"10.20.0.2"},
})
if err != nil {
	return err
}
policy := aerospike.NewClientPolicy()
policy.UseServicesAlternate = true
policy.SeedProvider = provider
policy.SeedMergePolicy = aerospike.SeedMergePolicyDiscoveryOnly
policy.AddressTranslator = aerospike.NewPassThroughAddressTranslator()
client, err := aerospike.NewClientWithPolicyAndHost(policy)
```

## `static.client.discovery.aws`

`provider: aws-tags` builds an AWS EC2 seed provider from the `aws` block. The block is
required with `provider: aws-tags` and invalid with any other provider. Each refresh lists
the running EC2 instances that match `filters` through the EC2 `DescribeInstances` API and
returns one seed host per instance. Use it for a self-managed cluster on EC2 in the caller's
own account and region; it does not discover Aerospike Cloud nodes.

```yaml
version: 1.2.0
static:
  client:
    discovery:
      provider: aws-tags
      merge_policy: merge
      execution_mode: thread
      refresh_interval_ms: 30000
      refresh_timeout_ms: 10000
      aws:
        region: us-east-1
        filters:
          - name: tag:aerospike-cluster
            values:
              - prod-a
        address_field: private_ip
        port: 3000
        timeout_ms: 5000
```

| Key | Type | Values | Default | `AwsEc2TagSeedCandidateProviderConfig` field |
| --- | --- | --- | --- | --- |
| `region` | string | AWS region of the instances and of the EC2 and STS endpoints | required | `Region` |
| `filters` | list of maps | one or more `name` and non-empty `values` pairs, such as `tag:<key>`; `instance-state-name` is added by the provider and cannot be set | required | `Filters` |
| `address_field` | string | `private_ip`, `public_ip`, `private_dns`, `public_dns` | `private_ip` | `AddressField` |
| `port` | int | port set on every host | `3000` | `Port` |
| `tls_name` | string | TLS name set on every host | none | `TLSName` |
| `timeout_ms` | int | milliseconds for one refresh, credentials included | `5000` | `Timeout` |
| `endpoint` | string | EC2 endpoint URL, such as a VPC interface endpoint | the regional endpoint | `Endpoint` |

Static keys (`Credentials`) and a credentials hook (`CredentialsHook`) are set in code only.
The credential chain and the IAM policy are in the
[plugin author guide](discovery-plugin-guide.md#aws-tags-iam-policy-and-credentials).

`aws-tags` runs in `thread` mode only. `timeout_ms` must not exceed `refresh_timeout_ms`;
client creation fails otherwise:

```
AWS EC2 seed provider timeout 12s must be less or equal to the discovery refresh timeout 10s
```

## `static.client.translation`

| Key | Type | Values | Default | `ClientPolicy` field |
| --- | --- | --- | --- | --- |
| `provider` | string | `static-map`, `port-map`, `pass-through`, or a name registered with `ClientPolicy.RegisterAddressTranslator` | `static-map` | `AddressTranslator` |
| `on_miss` | string | `pass_through`, `strict` | `pass_through` | `TranslationOnMiss` |
| `static_map` | map of string to string | advertised host to `host` (the port is kept) or `host:port` | none | `AddressTranslator` (with `provider: static-map`) |
| `port_map` | map of string to string | key: an advertised `host:port` (IPv6 in brackets) or a node name; value: the `host:port` to connect to | none | `AddressTranslator` (with `provider: port-map`) |

`provider` sets `AddressTranslator` as follows:

| Value | `AddressTranslator` |
| --- | --- |
| `static-map` | `NewStaticMapAddressTranslator(static_map)`. Without `static_map`, the field is left as it is, and the default translator over `ip_map` applies. |
| `port-map` | `NewPortMapAddressTranslator(port_map)`. `port_map` is required. |
| `pass-through` | `NewPassThroughAddressTranslator()`. Use with `use_services_alternate: true` when every node advertises its own reachable address. |
| a registered name | The translator its factory builds. |

`on_miss` applies when the translator has no mapping for an advertised address:

| Value | Behaviour |
| --- | --- |
| `pass_through` (default) | Connect to the advertised address unchanged. |
| `strict` | Do not use the advertised address. The node is not added, the miss is reported as `TRANSLATION_MISS` (-25), and the address is retried on the next tend. |

`static_map` is valid only with `static-map`, and `port_map` only with `port-map`. Quote
`port_map` keys and values: an unquoted `host:port` can be read as a number.

## Registered providers and translators

A custom provider or translator is selected by a name registered on the `ClientPolicy`
passed to the client:

```go
policy := aerospike.NewClientPolicy()
if err := policy.RegisterSeedCandidateProvider("consul", newConsulProvider); err != nil {
	return err
}
if err := policy.RegisterAddressTranslator("nat-table", newNatTableTranslator); err != nil {
	return err
}
client, err := aerospike.NewClientWithPolicyAndHost(policy, seeds...)
```

```yaml
version: 1.2.0
static:
  client:
    discovery:
      provider: consul
      merge_policy: merge
      service: aerospike
    translation:
      provider: nat-table
      on_miss: strict
      table:
        "10.0.0.1:3000": "lb.example.com:30001"
```

The factory receives every key of its block except `provider` as `map[string]any`, with the
values as YAML decoded them. That includes framework keys such as `merge_policy` and
`on_miss`, which still apply as described above. In the example, the `consul` factory
receives `merge_policy` and `service`, and the `nat-table` factory receives `on_miss` and
`table`.

| Rule | Behaviour |
| --- | --- |
| Registering an empty name, a built-in name, a nil factory or a name already registered | The register method returns a `PARAMETER_ERROR`. |
| A name that is neither built-in nor registered | An invalid setting. |
| The factory returns an error, returns nil or panics | An invalid setting. |
| When the factory is called | Once, at client creation, on the goroutine that creates the client. A reload never calls it. |

## Invalid settings

Any of the following makes the whole file invalid. Nothing from it is applied, the
warning `Failed to parse <file path>: <reason>` is logged, and the client starts on the
policy set in code.

- an unknown value of `discovery.provider`, `discovery.merge_policy`, `discovery.execution_mode`,
  `translation.provider` or `translation.on_miss`;
- a `refresh_interval_ms`, `refresh_timeout_ms`, `tend_refresh_deadline_ms` or `timeout_ms`
  below 1, or a `port` outside 1 to 65535;
- `provider: dns` without a `dns` block, or a `dns` block with another provider; a `dns`
  block with no `names`, an empty `names`, a duplicate name, an unknown `record_type` or a
  `servers` entry that is not an IP address;
- `provider: aws-tags` without an `aws` block, or an `aws` block with another provider; an
  `aws` block with no `region` or `filters`, a filter without `name` or `values`, or an
  unknown `address_field`;
- `static_map` with a provider other than `static-map`, `port_map` with one other than
  `port-map`, or `port-map` without `port_map`, or an invalid `port_map` entry;
- `static_map` and `ip_map` both set;
- a registered factory that fails.

Example:

```
Failed to parse /etc/aerospike/client.yml: Invalid translation miss mode `drop`. Valid values are pass_through and strict
```

## Reload

The client re-reads the file every `static.client.config_interval`. A reload applies the
`dynamic` section only. The `static.client` keys, discovery and translation included, keep
the values read at client creation and take effect for a new client.

When the file is missing or invalid at client creation and becomes valid later, a file
that names `dns`, `aws-tags` or a registered provider or translator is ignored until the
client is restarted:

```
Failed to parse /etc/aerospike/client.yml: static.client.discovery.provider 'dns' is built at client creation; restart the client to apply it
```
