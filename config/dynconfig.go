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

// Package dynconfig provides a configuration provider interface and structures
// for loading and managing dynamic configurations in a system.
//
// It includes static and dynamic configurations for various components such as
// client, read, write, query, scan, batch operations, transactions, and metrics.
// The configurations are defined using YAML tags for easy serialization and
// deserialization.
package dynconfig

import (
	"fmt"
	"strings"

	"gopkg.in/yaml.v3"
)

// ConfigProvider represents a configuration provider.
type ConfigProvider interface {
	LoadConfig(dsn string) *Config
}

// ----------------------------------------------------------------
// Structures used to serialize and deserialize the configuration
// ----------------------------------------------------------------

type Config struct {
	Version *string        `yaml:"version"`
	Static  *StaticConfig  `yaml:"static"`
	Dynamic *DynamicConfig `yaml:"dynamic"`
}

type StaticConfig struct {
	Client *Client `yaml:"client"`
}

type DynamicConfig struct {
	Client      *Client      `yaml:"client"`
	Read        *Read        `yaml:"read"`
	Write       *Write       `yaml:"write"`
	Query       *Query       `yaml:"query"`
	Scan        *Scan        `yaml:"scan"`
	BatchRead   *BatchRead   `yaml:"batch_read"`
	BatchWrite  *BatchWrite  `yaml:"batch_write"`
	BatchUdf    *BatchUdf    `yaml:"batch_udf"`
	BatchDelete *BatchDelete `yaml:"batch_delete"`
	TxnRoll     *TxnRoll     `yaml:"txn_roll"`
	TxnVerify   *TxnVerify   `yaml:"txn_verify"`
	Metrics     *Metrics     `yaml:"metrics"`
}

type Client struct {
	// static config
	ConfigInterval        *int               `yaml:"config_interval"`
	ConnectionQueueSize   *int               `yaml:"max_connections_per_node"`
	MinConnectionsPerNode *int               `yaml:"min_connections_per_node"`
	IpMap                 *map[string]string `yaml:"ip_map"`
	UseServicesAlternate  *bool              `yaml:"use_services_alternate"`
	Discovery             *DiscoveryConfig   `yaml:"discovery"`
	Translation           *TranslationConfig `yaml:"translation"`

	// dynamic config
	IdleTimeout         *int    `yaml:"max_socket_idle"`
	Timeout             *int    `yaml:"timeout"`
	ErrorRateWindow     *int    `yaml:"error_rate_window"`
	MaxErrorRate        *int    `yaml:"max_error_rate"`
	LoginTimeout        *int    `yaml:"login_timeout"`
	RackAware           *bool   `yaml:"rack_aware"`
	RackIds             *[]int  `yaml:"rack_ids"`
	TendInterval        *int    `yaml:"tend_interval"`
	UseServiceAlternate *bool   `yaml:"use_service_alternate"`
	ApplicationId       *string `yaml:"app_id"`
}

// DiscoveryConfig holds the static.client.discovery keys. Values are raw
// tokens, the client parses and validates them when the policy is built.
type DiscoveryConfig struct {
	Provider              *string        `yaml:"provider"`
	MergePolicy           *string        `yaml:"merge_policy"`
	ExecutionMode         *string        `yaml:"execution_mode"`
	RefreshIntervalMs     *int           `yaml:"refresh_interval_ms"`
	RefreshTimeoutMs      *int           `yaml:"refresh_timeout_ms"`
	TendRefreshDeadlineMs *int           `yaml:"tend_refresh_deadline_ms"`
	DNS                   *DnsConfig     `yaml:"dns"`
	AWS                   *AwsConfig     `yaml:"aws"`
	Options               map[string]any `yaml:"-"`
}

// DnsConfig holds static.client.discovery.dns.
type DnsConfig struct {
	Names      *[]string `yaml:"names"`
	RecordType *string   `yaml:"record_type"`
	Port       *int      `yaml:"port"`
	TLSName    *string   `yaml:"tls_name"`
	TimeoutMs  *int      `yaml:"timeout_ms"`
	Servers    *[]string `yaml:"servers"`
}

// AwsConfig holds static.client.discovery.aws.
type AwsConfig struct {
	Region       *string      `yaml:"region"`
	Filters      *[]AwsFilter `yaml:"filters"`
	AddressField *string      `yaml:"address_field"`
	Port         *int         `yaml:"port"`
	TLSName      *string      `yaml:"tls_name"`
	TimeoutMs    *int         `yaml:"timeout_ms"`
	Endpoint     *string      `yaml:"endpoint"`
}

// AwsFilter is one static.client.discovery.aws.filters entry.
type AwsFilter struct {
	Name   *string   `yaml:"name"`
	Values *[]string `yaml:"values"`
}

// UnmarshalYAML decodes the declared keys and collects Options: every key of
// the block except provider, for a provider registered by name.
func (discovery *DiscoveryConfig) UnmarshalYAML(value *yaml.Node) error {
	type plain DiscoveryConfig
	if err := value.Decode((*plain)(discovery)); err != nil {
		return err
	}
	discovery.Options = factoryOptions(value)
	return nil
}

// TranslationConfig holds the static.client.translation keys. Values are raw
// tokens, the client parses and validates them when the policy is built.
type TranslationConfig struct {
	Provider  *string            `yaml:"provider"`
	OnMiss    *string            `yaml:"on_miss"`
	StaticMap *map[string]string `yaml:"static_map"`
	PortMap   *map[string]string `yaml:"port_map"`
	Options   map[string]any     `yaml:"-"`
}

// UnmarshalYAML decodes the declared keys and collects Options: every key of
// the block except provider, for a translator registered by name.
func (translation *TranslationConfig) UnmarshalYAML(value *yaml.Node) error {
	type plain TranslationConfig
	if err := value.Decode((*plain)(translation)); err != nil {
		return err
	}
	translation.Options = factoryOptions(value)
	return nil
}

func factoryOptions(block *yaml.Node) map[string]any {
	options := map[string]any{}
	if err := block.Decode(&options); err != nil {
		return nil
	}
	delete(options, "provider")
	return options
}

type Read struct {
	ReadModeAp           *ReadModeAp `yaml:"read_mode_ap"`
	ReadModeSc           *ReadModeSc `yaml:"read_mode_sc"`
	Replica              *Replica    `yaml:"replica"`
	SleepBetweenRetries  *int        `yaml:"sleep_between_retries"`
	SleepMultiplier      *float64    `yaml:sleep_multiplier`
	SocketTimeout        *int        `yaml:"socket_timeout"`
	TotalTimeout         *int        `yaml:"total_timeout"`
	MaxRetries           *int        `yaml:"max_retries"`
	TimeoutDelay         *int        `yaml:"timeout_delay"`
	ErrorDetailVerbosity *int        `yaml:"error_detail_verbosity"`
}

type Write struct {
	Replica              *Replica `yaml:"replica"`
	SendKey              *bool    `yaml:"send_key"`
	SleepBetweenRetries  *int     `yaml:"sleep_between_retries"`
	SleepMultiplier      *float64 `yaml:sleep_multiplier`
	SocketTimeout        *int     `yaml:"socket_timeout"`
	TotalTimeout         *int     `yaml:"total_timeout"`
	MaxRetries           *int     `yaml:"max_retries"`
	DurableDelete        *bool    `yaml:"durable_delete"`
	TimeoutDelay         *int     `yaml:"timeout_delay"`
	ErrorDetailVerbosity *int     `yaml:"error_detail_verbosity"`
}

type Query struct {
	Replica             *Replica       `yaml:"replica"`
	SleepBetweenRetries *int           `yaml:"sleep_between_retries"`
	SleepMultiplier     *float64       `yaml:sleep_multiplier`
	SocketTimeout       *int           `yaml:"socket_timeout"`
	TotalTimeout        *int           `yaml:"total_timeout"`
	MaxRetries          *int           `yaml:"max_retries"`
	IncludeBinData      *bool          `yaml:"include_bin_data"`
	RecordQueueSize     *int           `yaml:"record_queue_size"`
	ExpectedDuration    *QueryDuration `yaml:"expected_duration"`
	TimeoutDelay        *int           `yaml:"timeout_delay"`
}

type Scan struct {
	Replica             *Replica `yaml:"replica"`
	SleepBetweenRetries *int     `yaml:"sleep_between_retries"`
	SleepMultiplier     *float64 `yaml:sleep_multiplier`
	SocketTimeout       *int     `yaml:"socket_timeout"`
	TimeoutDelay        *int     `yaml:"timeout_delay"`
	TotalTimeout        *int     `yaml:"total_timeout"`
	MaxRetries          *int     `yaml:"max_retries"`
	MaxConcurrentNodes  *int     `yaml:"max_concurrent_nodes"`
}

type BatchRead struct {
	ReadModeAp          *ReadModeAp `yaml:"read_mode_ap"`
	ReadModeSc          *ReadModeSc `yaml:"read_mode_sc"`
	Replica             *Replica    `yaml:"replica"`
	SleepBetweenRetries *int        `yaml:"sleep_between_retries"`
	SleepMultiplier     *float64    `yaml:sleep_multiplier`
	SocketTimeout       *int        `yaml:"socket_timeout"`
	TotalTimeout        *int        `yaml:"total_timeout"`
	MaxRetries          *int        `yaml:"max_retries"`
	MaxConcurrentThread *int        `yaml:"max_concurrent_thread"`
	AllowInline         *bool       `yaml:"allow_inline"`
	AllowInlineSSD      *bool       `yaml:"allow_inline_ssd"`
	RespondAllKeys      *bool       `yaml:"respond_all_keys"`
	TimeoutDelay        *int        `yaml:"timeout_delay"`
}

type BatchWrite struct {
	Replica             *Replica `yaml:"replica"`
	SleepBetweenRetries *int     `yaml:"sleep_between_retries"`
	SleepMultiplier     *float64 `yaml:sleep_multiplier`
	SocketTimeout       *int     `yaml:"socket_timeout"`
	TotalTimeout        *int     `yaml:"total_timeout"`
	MaxRetries          *int     `yaml:"max_retries"`
	DurableDelete       *bool    `yaml:"durable_delete"`
	SendKey             *bool    `yaml:"send_key"`
	MaxConcurrentThread *int     `yaml:"max_concurrent_thread"`
	AllowInline         *bool    `yaml:"allow_inline"`
	AllowInlineSSD      *bool    `yaml:"allow_inline_ssd"`
	RespondAllKeys      *bool    `yaml:"respond_all_keys"`
	TimeoutDelay        *int     `yaml:"timeout_delay"`
}

type BatchUdf struct {
	DurableDelete *bool `yaml:"durable_delete"`
	SendKey       *bool `yaml:"send_key"`
}

type BatchDelete struct {
	DurableDelete *bool `yaml:"durable_delete"`
	SendKey       *bool `yaml:"send_key"`
}

type TxnRoll struct {
	ReadModeAp          *ReadModeAp `yaml:"read_mode_ap"`
	ReadModeSc          *ReadModeSc `yaml:"read_mode_sc"`
	Replica             *Replica    `yaml:"replica"`
	SleepBetweenRetries *int        `yaml:"sleep_between_retries"`
	SleepMultiplier     *float64    `yaml:sleep_multiplier`
	SocketTimeout       *int        `yaml:"socket_timeout"`
	TotalTimeout        *int        `yaml:"total_timeout"`
	MaxRetries          *int        `yaml:"max_retries"`
	AllowInline         *bool       `yaml:"allow_inline"`
	AllowInlineSSD      *bool       `yaml:"allow_inline_ssd"`
	RespondAllKeys      *bool       `yaml:"respond_all_keys"`
	TimeoutDelay        *int        `yaml:"timeout_delay"`
}

type TxnVerify struct {
	ReadModeAp          *ReadModeAp `yaml:"read_mode_ap"`
	ReadModeSc          *ReadModeSc `yaml:"read_mode_sc"`
	Replica             *Replica    `yaml:"replica"`
	SleepBetweenRetries *int        `yaml:"sleep_between_retries"`
	SleepMultiplier     *float64    `yaml:sleep_multiplier`
	SocketTimeout       *int        `yaml:"socket_timeout"`
	TotalTimeout        *int        `yaml:"total_timeout"`
	MaxRetries          *int        `yaml:"max_retries"`
	AllowInline         *bool       `yaml:"allow_inline"`
	AllowInlineSSD      *bool       `yaml:"allow_inline_ssd"`
	RespondAllKeys      *bool       `yaml:"respond_all_keys"`
	TimeoutDelay        *int        `yaml:"timeout_delay"`
}

type Metrics struct {
	// Enable is the legacy flat YAML key (metrics.enable). Prefer Enabled
	// (metrics.enabled) for v3; both are accepted during migration.
	Enable *bool `yaml:"enable"`
	// Enabled is the v3 master flag (metrics.enabled). When both Enable and
	// Enabled are set, Enabled wins.
	Enabled        *bool   `yaml:"enabled"`
	LatencyColumns *int    `yaml:"latency_columns"`
	LatencyBase    *int    `yaml:"latency_base"`
	LatencyShift   *int    `yaml:"latency_shift"`
	LatencyUnit    *string `yaml:"latency_unit"`
	// ExportInterval is a duration with unit (e.g. "30s", "500ms") or a bare
	// integer number of seconds. Stored as interface{} so YAML can accept either.
	ExportInterval  interface{}        `yaml:"export_interval"`
	Exporter        *string            `yaml:"exporter"`
	ReportDir *string `yaml:"report_dir"`
	// ReportSizeLimit is a soft byte limit: integer bytes or a size string
	// (e.g. "10mb", "1g"). Stored as interface{} so YAML accepts either form.
	ReportSizeLimit interface{}        `yaml:"report_size_limit"`
	Labels          *map[string]string `yaml:"labels"`
	Extended        *MetricsExtended   `yaml:"extended"`
}

type MetricsExtended struct {
	Operational *MetricsOperational `yaml:"operational"`
	Usage       *MetricsUsage       `yaml:"usage"`
}

type MetricsOperational struct {
	Enabled        *bool           `yaml:"enabled"`
	LatencyUnit    *string         `yaml:"latency_unit"`
	LatencyColumns *int            `yaml:"latency_columns"`
	LatencyShift   *int            `yaml:"latency_shift"`
	Sampler        *MetricsSampler `yaml:"sampler"`
}

type MetricsUsage struct {
	Enabled *bool `yaml:"enabled"`
}

type MetricsSampler struct {
	Range     *int `yaml:"range"`
	Threshold *int `yaml:"threshold"`
}

// ----------------------------------------------------------------
// Enum types
// ----------------------------------------------------------------

// TODO(Khosrow): Deal with the circular dependencies to remove the redefinition of these types.
// The subtypes can also be their own types instead of map to validate their own input

type ReadModeAp int

const (
	ONE ReadModeAp = iota
	ALL
)

var ReadModeApYaml = map[ReadModeAp]string{
	ONE: "ONE",
	ALL: "ALL",
}

type ReadModeSc int

const (
	SESSION ReadModeSc = iota
	LINEARIZE
	ALLOW_REPLICA
	ALLOW_UNAVAILABLE
)

var ReadModeScYaml = map[ReadModeSc]string{
	SESSION:           "SESSION",
	LINEARIZE:         "LINEARIZE",
	ALLOW_REPLICA:     "ALLOW_REPLICA",
	ALLOW_UNAVAILABLE: "ALLOW_UNAVAILABLE",
}

type Replica int

const (
	MASTER Replica = iota
	MASTER_PROLES
	SEQUENCE
	PREFER_RACK
)

var ReplicaYaml = map[Replica]string{
	MASTER:        "MASTER",
	MASTER_PROLES: "MASTER_PROLES",
	SEQUENCE:      "SEQUENCE",
	PREFER_RACK:   "PREFER_RACK",
}

type QueryDuration int

const (
	LONG QueryDuration = iota
	SHORT
	LONG_RELAX_AP
)

// ----------------------------------------------------------------
// UnmarshalYAML methods for enum types
// ----------------------------------------------------------------

func (r *ReadModeAp) UnmarshalYAML(value *yaml.Node) error {
	var s string
	if err := value.Decode(&s); err != nil {
		return err
	}
	switch strings.ToUpper(s) {
	case "ONE":
		*r = ONE
	case "ALL":
		*r = ALL
	default:
		return fmt.Errorf("invalid ReadModeAp value: %s", s)
	}
	return nil
}

func (r *ReadModeSc) UnmarshalYAML(value *yaml.Node) error {
	var s string
	if err := value.Decode(&s); err != nil {
		return err
	}
	switch strings.ToUpper(s) {
	case "SESSION":
		*r = SESSION
	case "LINEARIZE":
		*r = LINEARIZE
	case "ALLOW_REPLICA":
		*r = ALLOW_REPLICA
	case "ALLOW_UNAVAILABLE":
		*r = ALLOW_UNAVAILABLE
	default:
		return fmt.Errorf("invalid ReadModeSc value: %s", s)
	}
	return nil
}

func (r *Replica) UnmarshalYAML(value *yaml.Node) error {
	var s string
	if err := value.Decode(&s); err != nil {
		return err
	}
	switch strings.ToUpper(s) {
	case "MASTER":
		*r = MASTER
	case "MASTER_PROLES":
		*r = MASTER_PROLES
	case "SEQUENCE":
		*r = SEQUENCE
	case "PREFER_RACK":
		*r = PREFER_RACK
	default:
		return fmt.Errorf("invalid Replica value: %s", s)
	}
	return nil
}

func (r *QueryDuration) UnmarshalYAML(value *yaml.Node) error {
	var s string
	if err := value.Decode(&s); err != nil {
		return err
	}
	switch strings.ToUpper(s) {
	case "LONG":
		*r = LONG
	case "SHORT":
		*r = SHORT
	case "LONG_RELAX_AP":
		*r = LONG_RELAX_AP
	default:
		return fmt.Errorf("invalid QueryDuration value: %s", s)
	}
	return nil
}
