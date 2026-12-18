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

// Command metricsdriver is the Go client's driver for the Metrics v3
// conformance rows (aerospike-client-conformance, metrics/DRIVER.md,
// contract 1). It reads commands on stdin and writes JSON lines on stdout.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	as "github.com/aerospike/aerospike-client-go/v8"
	"github.com/aerospike/aerospike-client-go/v8/logger"
	ast "github.com/aerospike/aerospike-client-go/v8/types"
)

const contractVersion = 1

var (
	start = time.Now()
	outMu sync.Mutex
	out   = bufio.NewWriter(os.Stdout)
)

func emit(m map[string]any) {
	m["t"] = time.Since(start).Milliseconds()
	b, err := json.Marshal(m)
	if err != nil {
		fmt.Fprintln(os.Stderr, "marshal:", err)
		return
	}
	outMu.Lock()
	defer outMu.Unlock()
	out.Write(b)
	out.WriteByte('\n')
	out.Flush()
}

func emitError(kind, msg string) {
	emit(map[string]any{"type": "error", "kind": kind, "message": msg})
}

// logBridge forwards the client's warnings and errors as log lines.
type logBridge struct{}

func (logBridge) Printf(format string, v ...any) {
	msg := strings.TrimSpace(fmt.Sprintf(format, v...))
	fmt.Fprintln(os.Stderr, msg)
	level := "WARN"
	if strings.Contains(msg, "ERR") {
		level = "ERROR"
	}
	emit(map[string]any{"type": "log", "level": level, "message": msg})
}

type driver struct {
	client    *as.Client
	namespace string
	set       string
	reportDir string
	readPol   *as.BasePolicy
	writePol  *as.WritePolicy
}

func main() {
	seed := flag.String("seed", "", "HOST:PORT")
	namespace := flag.String("namespace", "", "namespace")
	set := flag.String("set", "", "set")
	timeoutMs := flag.Int("timeout", 1000, "command timeout, ms")
	user := flag.String("user", "", "user name")
	servicesAlternate := flag.Bool("services-alternate", false, "use services-alternate (Go driver extension, for local clusters)")
	flag.Parse()

	host, port, err := splitHostPort(*seed)
	if err != nil || *namespace == "" || *set == "" {
		fmt.Fprintln(os.Stderr, "usage: metricsdriver --seed HOST:PORT --namespace NS --set SET --timeout MS [--user USER]")
		os.Exit(2)
	}

	logger.Logger.SetLogger(logBridge{})
	logger.Logger.SetLevel(logger.WARNING)
	if os.Getenv("METRICSDRIVER_DEBUG") != "" {
		logger.Logger.SetLevel(logger.DEBUG)
	}

	cp := as.NewClientPolicy()
	cp.UseServicesAlternate = *servicesAlternate
	if *user != "" {
		cp.User = *user
		cp.Password = os.Getenv("AEROSPIKE_ADMIN_PASSWORD")
	}
	client, aerr := as.NewClientWithPolicyAndHost(cp, as.NewHost(host, port))
	if aerr != nil {
		emitError("client", aerr.Error())
		fmt.Fprintln(os.Stderr, aerr.Error())
		os.Exit(3)
	}

	timeout := time.Duration(*timeoutMs) * time.Millisecond
	rp := as.NewPolicy()
	rp.MaxRetries = 0
	rp.TotalTimeout = timeout
	rp.SocketTimeout = timeout
	wp := as.NewWritePolicy(0, 0)
	wp.MaxRetries = 0
	wp.TotalTimeout = timeout
	wp.SocketTimeout = timeout

	d := &driver{client: client, namespace: *namespace, set: *set, readPol: rp, writePol: wp}

	emit(map[string]any{
		"type":          "ready",
		"contract":      contractVersion,
		"client":        "go",
		"clientVersion": client.MetricsSnapshot().ClientVersion,
		"track":         "native",
	})

	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 1<<20), 1<<20)
	for in.Scan() {
		line := strings.TrimSpace(in.Text())
		if line == "" {
			continue
		}
		if line == "quit" {
			break
		}
		d.handle(line)
	}
	client.Close()
}

func splitHostPort(s string) (string, int, error) {
	i := strings.LastIndex(s, ":")
	if i <= 0 {
		return "", 0, errors.New("no port")
	}
	p, err := strconv.Atoi(s[i+1:])
	return s[:i], p, err
}

func (d *driver) handle(line string) {
	verb, rest, _ := strings.Cut(line, " ")
	switch verb {
	case "enable":
		d.enable(rest)
	case "disable":
		d.client.DisableMetrics()
		emit(map[string]any{"type": "disabled"})
	case "run":
		f := strings.Fields(rest)
		if len(f) != 3 {
			emitError("bad-command", line)
			return
		}
		n, err := strconv.Atoi(f[1])
		if err != nil {
			emitError("bad-command", line)
			return
		}
		d.run(f[0], n, f[2])
	case "snapshot":
		emit(map[string]any{"type": "snapshot", "name": rest, "snapshot": neutral(d.client.MetricsSnapshot())})
	case "files":
		d.files(rest)
	default:
		emitError("bad-command", line)
	}
}

// metricsConfig is the dynamic.metrics block (Tech Spec §2.7). Unknown keys
// are rejected so a row never runs with a setting silently ignored.
type metricsConfig struct {
	Enabled         *bool             `json:"enabled"`
	ExportInterval  *string           `json:"export_interval"`
	Exporter        *string           `json:"exporter"`
	ReportDir       *string           `json:"report_dir"`
	ReportSizeLimit json.RawMessage   `json:"report_size_limit"`
	Labels          map[string]string `json:"labels"`
	Extended        *struct {
		Operational *struct {
			Enabled        *bool   `json:"enabled"`
			LatencyUnit    *string `json:"latency_unit"`
			LatencyColumns *int    `json:"latency_columns"`
			LatencyShift   *int    `json:"latency_shift"`
			Sampler        *struct {
				Range     *int `json:"range"`
				Threshold *int `json:"threshold"`
			} `json:"sampler"`
		} `json:"operational"`
		Usage *struct {
			Enabled *bool `json:"enabled"`
		} `json:"usage"`
	} `json:"extended"`
}

func (d *driver) enable(raw string) {
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	var c metricsConfig
	if err := dec.Decode(&c); err != nil {
		emitError("unsupported-config", err.Error())
		return
	}

	// Map the block as the client's own config loader does (mapDynamic):
	// metrics.enabled does not turn operational on by itself.
	p := as.DefaultMetricsPolicy()
	p.OperationalEnabled = false
	if c.ExportInterval != nil {
		dur, err := time.ParseDuration(*c.ExportInterval)
		if err != nil {
			emitError("unsupported-config", "export_interval: "+err.Error())
			return
		}
		p.Interval = dur
	}
	if c.Exporter != nil {
		p.Exporter = strings.ToUpper(*c.Exporter)
	}
	if c.ReportDir != nil {
		p.ReportDir = *c.ReportDir
	}
	if len(c.ReportSizeLimit) > 0 {
		n, err := strconv.ParseInt(strings.Trim(string(c.ReportSizeLimit), `"`), 10, 64)
		if err != nil {
			emitError("unsupported-config", "report_size_limit: only a byte count is mapped by this driver")
			return
		}
		p.ReportSizeLimit = n
	}
	if c.Labels != nil {
		p.Labels = as.NewLabels(c.Labels)
	}
	if e := c.Extended; e != nil {
		if op := e.Operational; op != nil {
			if op.Enabled != nil {
				p.OperationalEnabled = *op.Enabled
			}
			if op.LatencyUnit != nil {
				if *op.LatencyUnit == "microseconds" {
					p.LatencyUnit = as.LatencyMicroseconds
				} else {
					p.LatencyUnit = as.LatencyMilliseconds
				}
			}
			if op.LatencyColumns != nil {
				p.LatencyColumns = *op.LatencyColumns
			}
			if op.LatencyShift != nil {
				p.LatencyShift = *op.LatencyShift
			}
			if s := op.Sampler; s != nil {
				if s.Range != nil {
					p.SamplerRange = *s.Range
				}
				if s.Threshold != nil {
					p.SamplerThreshold = *s.Threshold
				}
			}
		}
		if u := e.Usage; u != nil && u.Enabled != nil {
			p.UsageEnabled = *u.Enabled
		}
	}

	d.reportDir = p.ReportDir
	if c.Enabled != nil && !*c.Enabled {
		d.client.DisableMetrics()
	} else {
		d.client.EnableMetrics(p)
	}
	emit(map[string]any{"type": "enabled", "exportIntervalMs": p.Interval.Milliseconds()})
}

func (d *driver) run(op string, count int, prefix string) {
	began := time.Now()
	succeeded, failed, notFoundAsError := 0, 0, 0
	var firstFailure any
	fail := func(i int, err error) {
		failed++
		if firstFailure == nil {
			msg := "no error"
			if err != nil {
				msg = err.Error()
			}
			firstFailure = map[string]any{"index": i, "message": msg}
		}
	}
	for i := 0; i < count; i++ {
		key, err := as.NewKey(d.namespace, d.set, fmt.Sprintf("%s-%d", prefix, i))
		if err != nil {
			fail(i, err)
			continue
		}
		switch op {
		case "put":
			if err := d.client.Put(d.writePol, key, as.BinMap{"v": i}); err != nil {
				fail(i, err)
			} else {
				succeeded++
			}
		case "get":
			rec, err := d.client.Get(d.readPol, key)
			if err != nil || rec == nil {
				fail(i, err)
			} else {
				succeeded++
			}
		case "get-missing":
			rec, err := d.client.Get(d.readPol, key)
			switch {
			case err != nil && err.Matches(ast.KEY_NOT_FOUND_ERROR):
				succeeded++
				notFoundAsError++
			case err == nil && rec == nil:
				succeeded++
			default:
				fail(i, err)
			}
		default:
			emitError("bad-command", "unknown op "+op)
			return
		}
	}
	reply := map[string]any{
		"type": "ran", "op": op, "count": count,
		"succeeded": succeeded, "failed": failed, "firstFailure": firstFailure,
		"elapsedMs": time.Since(began).Milliseconds(),
	}
	if op == "get-missing" {
		reply["notFoundAsError"] = notFoundAsError
	}
	emit(reply)
}

func (d *driver) files(name string) {
	paths := []string{}
	var total int64
	if d.reportDir != "" {
		filepath.WalkDir(d.reportDir, func(p string, e fs.DirEntry, err error) error {
			if err != nil || e.IsDir() {
				return nil
			}
			// os.Stat, not e.Info: on Windows a directory listing reports a
			// stale size for a file the client still has open.
			if info, err := os.Stat(p); err == nil {
				total += info.Size()
			}
			rel, _ := filepath.Rel(d.reportDir, p)
			paths = append(paths, filepath.ToSlash(rel))
			return nil
		})
	}
	emit(map[string]any{"type": "files", "name": name, "count": len(paths), "bytes": total, "paths": paths})
}

// neutral converts the Go snapshot to the contract's shape (DRIVER.md,
// "Snapshot shape"). Namespaces and latency types are reported exactly as
// the client holds them.
func neutral(s *as.MetricsSnapshot) map[string]any {
	labels := s.Labels
	if labels == nil {
		labels = map[string]string{}
	}
	n := map[string]any{
		"timestamp":                   s.Timestamp.UTC().Format(time.RFC3339Nano),
		"client_type":                 s.ClientType,
		"client_version":              s.ClientVersion,
		"cluster_name":                s.ClusterName,
		"app_id":                      s.AppID,
		"labels":                      labels,
		"metrics_enabled":             s.MetricsEnabled,
		"operational_metrics_enabled": s.OperationalMetricsEnabled,
		"usage_metrics_enabled":       s.UsageMetricsEnabled,
		"latency_unit":                s.LatencyUnit.String(),
		"latency_columns":             s.LatencyColumns,
		"latency_shift":               s.LatencyShift,
		"cluster": map[string]any{
			"command_count":   s.CommandCount,
			"command_retries": s.CommandRetries,
			"latency":         latencyMap(s.Latencies),
		},
		"nodes":          nodes(s.Nodes),
		"nodes_departed": nodes(s.NodesDeparted),
	}
	if u := s.Usage; u != nil {
		n["usage"] = map[string]any{"feature": map[string]any{
			"api":            map[string]any{"blocking": u.Blocking, "deferred": u.Deferred, "background": u.Background},
			"shape":          map[string]any{"point": u.ShapePoint, "batch": u.ShapeBatch, "query": u.ShapeQuery},
			"filter":         map[string]any{"ael": u.FilterAEL, "exp": u.FilterExp},
			"object_mapping": map[string]any{"read": u.ObjectMappingRead, "write": u.ObjectMappingWrite},
		}}
	}
	return n
}

func latency(l as.LatencySnapshot) map[string]any {
	b := l.BucketCounts
	if b == nil {
		b = []uint64{}
	}
	return map[string]any{"buckets": b, "sum": l.Sum, "count": l.Count, "min": l.Min, "max": l.Max}
}

func latencyMap(ls []as.LatencySnapshot) map[string]any {
	m := map[string]any{}
	for _, l := range ls {
		m[l.Type.String()] = latency(l)
	}
	return m
}

func nodes(ns []as.NodeMetricsSnapshot) []any {
	res := []any{}
	for _, nd := range ns {
		nsList := []any{}
		for _, e := range nd.Namespaces {
			nsList = append(nsList, map[string]any{
				"name":   e.Namespace,
				"errors": e.Errors,
				// namespace.timeouts; Go also splits it by side.
				"timeouts":        e.ClientTimeouts + e.ServerTimeouts,
				"key_busy":        e.KeyBusy,
				"record_too_big":  e.RecordTooBig,
				"device_overload": e.DeviceOverload,
				"bytes_in":        e.BytesIn,
				"bytes_out":       e.BytesOut,
				"latency":         latencyMap(e.Latencies),
			})
		}
		c := nd.Connections
		res = append(res, map[string]any{
			"name":    nd.NodeName,
			"address": nd.NodeAddress,
			"port":    nd.NodePort,
			"connections": map[string]any{
				"in_use": c.InUse, "in_pool": c.InPool, "opened": c.Opened, "closed": c.Closed,
				"closed_error": c.ClosedError, "closed_idle": c.ClosedIdle,
				"closed_pool_shrink": c.ClosedPoolShrink, "closed_node_removed": c.ClosedNodeRemoved,
				"open_failure": nd.ConnectionOpenFailure, "tls_handshake_failure": nd.ConnectionTlsHandshakeFailure,
				"auth_failure": nd.ConnectionAuthFailure,
			},
			"error_rate": nd.ErrorRate,
			"latency":    map[string]any{"conn": latency(nd.ConnLatency)},
			"namespaces": nsList,
		})
	}
	return res
}
