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
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	dynconfig "github.com/aerospike/aerospike-client-go/v8/config"
	"github.com/aerospike/aerospike-client-go/v8/types"
	"github.com/aerospike/aerospike-client-go/v8/types/histogram"
)

// C-8: connection.closed.* increments by classify path when metrics.enabled.
func TestConnectionCloseReasonsIncrement(t *testing.T) {
	clstr := newTestCluster()
	clstr.metricsEnabled.Store(true)
	nd := &Node{cluster: clstr}

	mk := func() (*Connection, net.Conn) {
		a, b := net.Pipe()
		return &Connection{node: nd, conn: a}, b
	}

	c, peer := mk()
	c.closeIdle()
	_ = peer.Close()
	if nd.stats.ConnectionsIdleDropped.Get() != 1 {
		t.Fatalf("closed.idle: got %d", nd.stats.ConnectionsIdleDropped.Get())
	}

	c, peer = mk()
	c.closeOnError()
	_ = peer.Close()
	if nd.stats.ConnectionsClosedError.Get() != 1 {
		t.Fatalf("closed.error: got %d", nd.stats.ConnectionsClosedError.Get())
	}

	c, peer = mk()
	c.closePoolShrink()
	_ = peer.Close()
	if nd.stats.ConnectionsPoolOverflow.Get() != 1 {
		t.Fatalf("closed.pool_shrink: got %d", nd.stats.ConnectionsPoolOverflow.Get())
	}

	c, peer = mk()
	c.closeNodeRemoved()
	_ = peer.Close()
	if nd.stats.ConnectionsClosedNodeRemoved.Get() != 1 {
		t.Fatalf("closed.node_removed: got %d", nd.stats.ConnectionsClosedNodeRemoved.Get())
	}

	if nd.stats.ConnectionsClosed.Get() != 4 {
		t.Fatalf("Tier-0 closed total should be 4, got %d", nd.stats.ConnectionsClosed.Get())
	}

	// Without metrics.enabled, reason counters stay flat; tier-0 closed still advances.
	clstr.metricsEnabled.Store(false)
	idleBefore := nd.stats.ConnectionsIdleDropped.Get()
	closedBefore := nd.stats.ConnectionsClosed.Get()
	c, peer = mk()
	c.closeIdle()
	_ = peer.Close()
	if nd.stats.ConnectionsIdleDropped.Get() != idleBefore {
		t.Fatal("close reasons must not increment when metrics disabled")
	}
	if nd.stats.ConnectionsClosed.Get() != closedBefore+1 {
		t.Fatal("tier-0 closed still increments when metrics disabled")
	}
}

// C-9: dynconfig callback toggles collection without panicking the data path.
func TestMetricsSyncCallBackEnableDisableReapply(t *testing.T) {
	clstr := newTestCluster()
	client := &Client{cluster: clstr}
	p := DefaultMetricsPolicy()
	p.Exporter = MetricsExporterNone
	p.Interval = time.Hour
	client.dynDefaultMetricsPolicy.Store(p)

	trueVal := true
	falseVal := false
	cfg := &dynconfig.Config{
		Dynamic: &dynconfig.DynamicConfig{
			Metrics: &dynconfig.Metrics{Enabled: &trueVal},
		},
	}

	metricsSyncCallBack(cfg, client)
	if !client.MetricsEnabled() {
		t.Fatal("dynconfig enabled must turn metrics on")
	}

	// Re-apply with identical policy must be a no-op (still enabled).
	metricsSyncCallBack(cfg, client)
	if !client.MetricsEnabled() {
		t.Fatal("identical re-apply must keep metrics on")
	}

	// Disable via dynconfig.
	cfg.Dynamic.Metrics.Enabled = &falseVal
	metricsSyncCallBack(cfg, client)
	if client.MetricsEnabled() {
		t.Fatal("dynconfig enabled=false must DisableMetrics")
	}

	// Re-enable after disable.
	cfg.Dynamic.Metrics.Enabled = &trueVal
	metricsSyncCallBack(cfg, client)
	if !client.MetricsEnabled() {
		t.Fatal("dynconfig re-enable must turn metrics back on")
	}

	// Policy change while enabled re-applies EnableMetrics.
	changed := p.copy()
	changed.LatencyColumns = 5
	client.dynDefaultMetricsPolicy.Store(changed)
	beforeCols := clstr.metricsPolicy.Get().LatencyColumns
	metricsSyncCallBack(cfg, client)
	afterCols := clstr.metricsPolicy.Get().LatencyColumns
	if beforeCols == afterCols && afterCols != 5 {
		t.Fatalf("policy change should re-apply, columns=%d→%d", beforeCols, afterCols)
	}
	if afterCols != 5 {
		t.Fatalf("expected LatencyColumns=5 after re-apply, got %d", afterCols)
	}
}

// C-20: app_id resolves app → login user → "not-set"; client_type is "go".
func TestAppIDResolutionAndClientType(t *testing.T) {
	clstr := newTestCluster()
	clstr.clientModuleVersion = "test-ver"

	if got := clstr.appID(); got != "not-set" {
		t.Fatalf("empty policy/user → not-set, got %q", got)
	}

	clstr.user = "login-user"
	if got := clstr.appID(); got != "login-user" {
		t.Fatalf("login username fallback: got %q", got)
	}

	cp := clstr.clientPolicy.Load()
	cp.ApplicationId = "my-app"
	clstr.clientPolicy.Store(cp)
	if got := clstr.appID(); got != "my-app" {
		t.Fatalf("ApplicationId wins: got %q", got)
	}

	snap := clstr.buildMetricsSnapshot(false)
	if snap.AppID != "my-app" {
		t.Fatalf("snapshot app_id: got %q", snap.AppID)
	}
	if snap.ClientType != "go" {
		t.Fatalf("client_type: got %q", snap.ClientType)
	}
	if snap.ClientVersion != "test-ver" {
		t.Fatalf("client_version: got %q", snap.ClientVersion)
	}
}

// C-6b: each classified error lands in exactly one counter home.
func TestSharedErrorOneHomePerAttempt(t *testing.T) {
	ns := newNodeStats(DefaultMetricsPolicy())
	cases := []struct {
		name   string
		code   types.ResultCode
		client bool
		check  func(*nsOperationalMetrics) int64
	}{
		{"client_timeout", types.TIMEOUT, true, func(op *nsOperationalMetrics) int64 { return int64(op.ClientTimeouts.Get()) }},
		{"server_timeout", types.TIMEOUT, false, func(op *nsOperationalMetrics) int64 { return int64(op.ServerTimeouts.Get()) }},
		{"key_busy", types.KEY_BUSY, false, func(op *nsOperationalMetrics) int64 { return int64(op.KeyBusy.Get()) }},
		{"xdr_key_busy", types.XDR_KEY_BUSY, false, func(op *nsOperationalMetrics) int64 { return int64(op.KeyBusy.Get()) }},
		{"record_too_big", types.RECORD_TOO_BIG, false, func(op *nsOperationalMetrics) int64 { return int64(op.RecordTooBig.Get()) }},
		{"device_overload", types.DEVICE_OVERLOAD, false, func(op *nsOperationalMetrics) int64 { return int64(op.DeviceOverload.Get()) }},
		{"generic_error", types.SERVER_ERROR, false, func(op *nsOperationalMetrics) int64 { return int64(op.Errors.Get()) }},
	}

	for i, tc := range cases {
		nsName := "ns" + string(rune('a'+i))
		ns.addSharedError(nsName, tc.code, tc.client)
		op := ns.getOrCreateNsOp(nsName)
		if tc.check(op) != 1 {
			t.Fatalf("%s: expected home=1, got %d", tc.name, tc.check(op))
		}
		// All other homes must stay 0 for this namespace.
		total := int64(op.ClientTimeouts.Get()) + int64(op.ServerTimeouts.Get()) +
			int64(op.KeyBusy.Get()) + int64(op.RecordTooBig.Get()) +
			int64(op.DeviceOverload.Get()) + int64(op.Errors.Get())
		if total != 1 {
			t.Fatalf("%s: expected exactly one home incremented, sum=%d (c=%d s=%d kb=%d rtb=%d do=%d e=%d)",
				tc.name, total,
				op.ClientTimeouts.Get(), op.ServerTimeouts.Get(),
				op.KeyBusy.Get(), op.RecordTooBig.Get(),
				op.DeviceOverload.Get(), op.Errors.Get())
		}
	}
}

// C-14b / endPartitionCallMetrics: usage advances at call start; latency only on success.
func TestUsageAdvancesOnFailedCallLatencyDoesNot(t *testing.T) {
	clstr := newTestCluster()
	p := DefaultMetricsPolicy()
	p.Exporter = MetricsExporterNone
	p.UsageEnabled = true
	p.OperationalEnabled = true
	clstr.EnableMetrics(p)
	defer clstr.DisableMetrics()

	client := &Client{cluster: clstr}
	_, sampled, start := client.beginCallMetrics(ttGet, false, nil, objectMappingNone)
	if clstr.usageBlocking.Get() != 1 || clstr.usageShapePoint.Get() != 1 {
		t.Fatalf("usage must record at call start (before outcome), blocking=%d point=%d",
			clstr.usageBlocking.Get(), clstr.usageShapePoint.Get())
	}
	if !sampled {
		t.Fatal("default sampler is full-rate")
	}

	client.endPartitionCallMetrics(sampled, start, LatencyRead, newError(types.TIMEOUT, "failed"))
	lat := clstr.clusterLatencies[LatencyRead].Clone()
	if lat.Count != 0 {
		t.Fatalf("cluster latency must not advance on failed call, count=%d", lat.Count)
	}

	// Success path still records latency.
	_, sampled, start = client.beginCallMetrics(ttGet, false, nil, objectMappingNone)
	client.endPartitionCallMetrics(sampled, start, LatencyRead, nil)
	lat = clstr.clusterLatencies[LatencyRead].Clone()
	if lat.Count != 1 {
		t.Fatalf("success should record one cluster latency sample, got %d", lat.Count)
	}
}

// C-14c: usage on with operational off — usage advances, sampler stays closed.
func TestUsageOnOperationalOff(t *testing.T) {
	clstr := newTestCluster()
	p := DefaultMetricsPolicy()
	p.Exporter = MetricsExporterNone
	p.UsageEnabled = true
	p.OperationalEnabled = false
	clstr.EnableMetrics(p)
	defer clstr.DisableMetrics()

	if clstr.decideOperationalSample() {
		t.Fatal("operational off → sampler must not sample")
	}
	clstr.recordUsage(ttGet, false, nil, objectMappingNone)
	if clstr.usageBlocking.Get() != 1 {
		t.Fatalf("usage must advance with operational off, got %d", clstr.usageBlocking.Get())
	}
	if clstr.commandCount.Get() != 0 {
		t.Fatalf("command.count must stay flat, got %d", clstr.commandCount.Get())
	}
}

// C-5b: one sample decision per parent call; children inherit and do not re-count.
func TestOneSampleDecisionPerCallNoRedrawOnChild(t *testing.T) {
	clstr := newTestCluster()
	p := DefaultMetricsPolicy()
	p.Exporter = MetricsExporterNone
	p.UsageEnabled = true
	clstr.EnableMetrics(p)
	defer clstr.DisableMetrics()

	client := &Client{cluster: clstr}
	_, sampled, _ := client.beginCallMetrics(ttBatchRead, false, nil, objectMappingNone)
	if clstr.commandCount.Get() != 1 {
		t.Fatalf("parent draw records command.count once, got %d", clstr.commandCount.Get())
	}
	if clstr.usageBlocking.Get() != 1 {
		t.Fatalf("usage once at parent begin, got %d", clstr.usageBlocking.Get())
	}

	child := &baseCommand{}
	child.setMetricsChild(sampled)
	if !child.metricsSampledSet || child.metricsSampled != sampled || !child.usageSkip {
		t.Fatalf("child must inherit sample decision and skip usage redraw: set=%v sampled=%v skip=%v",
			child.metricsSampledSet, child.metricsSampled, child.usageSkip)
	}

	// Additional children must not bump command.count / usage again.
	child2 := &baseCommand{}
	child2.setMetricsChild(sampled)
	if clstr.commandCount.Get() != 1 {
		t.Fatalf("children must not re-record command.count, got %d", clstr.commandCount.Get())
	}
	if clstr.usageBlocking.Get() != 1 {
		t.Fatalf("children must not re-record usage, got %d", clstr.usageBlocking.Get())
	}
}

// C-21: non-default columns/shift place samples in expected buckets; reshape resets.
func TestHistogramNonDefaultBucketsAndReshapeReset(t *testing.T) {
	clstr := newTestCluster()
	p := DefaultMetricsPolicy()
	p.Exporter = MetricsExporterNone
	p.LatencyColumns = 5
	p.LatencyShift = 2 // <=1, <=4, <=16, <=64, >64
	p.LatencyUnit = LatencyMilliseconds
	clstr.EnableMetrics(p)
	defer clstr.DisableMetrics()

	// 5 ms → bucket index 2 (limit sequence: 1, 4, 16, 64)
	clstr.addClusterLatency(LatencyRead, 5*time.Millisecond)
	snap := clstr.clusterLatencies[LatencyRead].Clone()
	if snap.Count != 1 || len(snap.Buckets) != 5 {
		t.Fatalf("expected 5 buckets and 1 sample, cols=%d count=%d", len(snap.Buckets), snap.Count)
	}
	wantIdx := histogram.LatencyBucketIndex(5, 5, 2)
	if wantIdx != 2 {
		t.Fatalf("expected index 2 for elapsed=5 shift=2, got %d", wantIdx)
	}
	if snap.Buckets[wantIdx] != 1 {
		t.Fatalf("sample should land in bucket %d, buckets=%v", wantIdx, snap.Buckets)
	}

	// Changing columns/shift via EnableMetrics reshapes and clears samples.
	p2 := p.copy()
	p2.LatencyColumns = 7
	p2.LatencyShift = 1
	clstr.EnableMetrics(p2)
	after := clstr.clusterLatencies[LatencyRead].Clone()
	if after.Count != 0 || len(after.Buckets) != 7 {
		t.Fatalf("reshape must reset: count=%d cols=%d", after.Count, len(after.Buckets))
	}
}

// C-17: cluster vs namespace vs node.latency.conn scopes stay distinct.
func TestLatencyScopesClusterNamespaceConn(t *testing.T) {
	clstr := newTestCluster()
	p := DefaultMetricsPolicy()
	p.Exporter = MetricsExporterNone
	p.LatencyUnit = LatencyMilliseconds
	clstr.EnableMetrics(p)
	defer clstr.DisableMetrics()

	nd := &Node{cluster: clstr, name: "A", host: &Host{Name: "127.0.0.1", Port: 3000}}
	nd.stats = *newNodeStats(p)
	clstr.nodes.Set([]*Node{nd})
	// Stats map keyed by host.String(); also keep values on node.stats for clone path.
	clstr.statsLock.Lock()
	clstr.stats[nd.host.String()] = &nd.stats
	clstr.statsLock.Unlock()

	// Cluster scope (command latency) — LatencyConn must be rejected here.
	clstr.addClusterLatency(LatencyRead, 3*time.Millisecond)
	clstr.addClusterLatency(LatencyConn, 9*time.Millisecond)
	if clstr.clusterLatencies[LatencyRead].Clone().Count != 1 {
		t.Fatal("cluster.latency.read should record")
	}
	if clstr.clusterLatencies[LatencyConn].Clone().Count != 0 {
		t.Fatal("LatencyConn must not land on cluster.latency.*")
	}

	// Namespace scope.
	nd.stats.addSharedLatency("test", LatencyRead, p.elapsedUnits(4*time.Millisecond))
	// Node conn scope.
	nd.stats.addConnLatency(p.elapsedUnits(2 * time.Millisecond))

	snap := clstr.buildMetricsSnapshot(false)
	if latencyOfType(snap.Latencies, LatencyRead).Count != 1 {
		t.Fatalf("snapshot cluster.latency.read: %+v", snap.Latencies)
	}
	if len(snap.Nodes) != 1 {
		t.Fatalf("expected 1 node, got %d", len(snap.Nodes))
	}
	nodeSnap := snap.Nodes[0]
	if nodeSnap.ConnLatency.Count != 1 {
		t.Fatalf("node.latency.conn count=%d", nodeSnap.ConnLatency.Count)
	}
	foundNS := false
	for _, nss := range nodeSnap.Namespaces {
		if nss.Namespace == "test" {
			foundNS = true
			if latencyOfType(nss.Latencies, LatencyRead).Count != 1 {
				t.Fatalf("namespace.latency.read: %+v", nss.Latencies)
			}
		}
	}
	if !foundNS {
		t.Fatal("expected namespace 'test' on node snapshot")
	}
}

// F-8: Spec 3.5 exporter selection matrix.
func TestExporterSelectionSpec35(t *testing.T) {
	// (a) exporter not set + non-empty report_dir → file writer requested.
	a := &MetricsPolicy{ReportDir: "/tmp/metrics"}
	a = normalizeMetricsPolicy(a)
	if a.exporterToken() != metricsExporterOmitted || !a.fileExporterRequested() {
		t.Fatalf("(a) omitted exporter + report_dir → file writer, got token=%q requested=%v",
			a.exporterToken(), a.fileExporterRequested())
	}

	// (b) FILE + empty report_dir → no file writer.
	b := DefaultMetricsPolicy()
	b.Exporter = MetricsExporterFile
	b.ReportDir = ""
	if b.fileExporterRequested() {
		t.Fatal("(b) FILE + empty report_dir must not request writer")
	}

	// (c) CUSTOM + nothing registered → periodic export enabled but EnableMetrics installs no writers.
	clstr := newTestCluster()
	c := DefaultMetricsPolicy()
	c.Exporter = MetricsExporterCustom
	c.ReportDir = "/tmp/metrics"
	c.Interval = time.Hour
	clstr.EnableMetrics(c)
	defer clstr.DisableMetrics()
	if c.fileExporterRequested() {
		t.Fatal("(c) CUSTOM must not install file writer from report_dir")
	}
	if clstr.exporterCount() != 0 {
		t.Fatalf("(c) CUSTOM with nothing registered → 0 exporters, got %d", clstr.exporterCount())
	}

	// (d) NONE + report_dir set → no file writer / no periodic export.
	d := DefaultMetricsPolicy()
	d.Exporter = MetricsExporterNone
	d.ReportDir = "/tmp/metrics"
	if d.fileExporterRequested() || d.periodicExportEnabled() {
		t.Fatal("(d) NONE + report_dir → no file writer and no periodic export")
	}
	dir := t.TempDir()
	d.ReportDir = dir
	clstr2 := newTestCluster()
	clstr2.EnableMetrics(d)
	defer clstr2.DisableMetrics()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "metrics-") {
			t.Fatalf("(d) NONE must not create metrics files, found %s", filepath.Join(dir, e.Name()))
		}
	}
}

// C-23: core module must not depend on OTel / Prometheus.
func TestCoreModuleHasNoOTelOrPrometheusDependency(t *testing.T) {
	data, err := os.ReadFile("go.mod")
	if err != nil {
		t.Fatal(err)
	}
	s := string(data)
	for _, bad := range []string{
		"go.opentelemetry.io/",
		"github.com/prometheus/",
		"github.com/prometheus/client_golang",
	} {
		if strings.Contains(s, bad) {
			t.Fatalf("core go.mod must not require %s", bad)
		}
	}
}
