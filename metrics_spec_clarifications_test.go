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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dynconfig "github.com/aerospike/aerospike-client-go/v8/config"
)

// Unit tests for the Metrics v3 spec clarifications: exporter selection when
// metrics.exporter is omitted (Decision 29), exporters registered on the client
// (Decision 36), config-file ownership of the enable state (Decision 30), the
// object-mapping usage counters (§2.6 Usage) and the snapshot's JSON shape (§2.5).

func selectedExporters(clstr *Cluster) []MetricsExporter {
	clstr.metricsMu.Lock()
	defer clstr.metricsMu.Unlock()
	out := make([]MetricsExporter, 0, len(clstr.exporters))
	for _, e := range clstr.exporters {
		out = append(out, e.exporter)
	}
	return out
}

func TestExporterOmittedRunsRegisteredThenFileWriter(t *testing.T) {
	clstr := newTestCluster()
	first, second := &recordingExporter{}, &recordingExporter{}
	clstr.AddMetricsExporter(first)

	p := DefaultMetricsPolicy()
	p.ReportDir = t.TempDir()
	p.Interval = time.Hour
	p.AddExporter(second)
	clstr.EnableMetrics(p)
	defer clstr.DisableMetrics()

	got := selectedExporters(clstr)
	if len(got) != 3 {
		t.Fatalf("omitted exporter: want 2 registered + file writer, got %d", len(got))
	}
	if got[0] != first || got[1] != second {
		t.Fatal("registered exporters must run in registration order")
	}
	if _, ok := got[2].(*FileMetricsExporter); !ok {
		t.Fatalf("file writer must follow the registered exporters, got %T", got[2])
	}
}

func TestExporterOmittedWithoutReportDirRunsRegisteredOnly(t *testing.T) {
	clstr := newTestCluster()
	rec := &recordingExporter{}
	clstr.AddMetricsExporter(rec)

	p := DefaultMetricsPolicy()
	p.Interval = time.Hour
	clstr.EnableMetrics(p)
	defer clstr.DisableMetrics()

	got := selectedExporters(clstr)
	if len(got) != 1 || got[0] != rec {
		t.Fatalf("omitted exporter, empty report_dir: want only the registered exporter, got %v", got)
	}
}

func TestExporterExplicitFileSkipsRegistered(t *testing.T) {
	clstr := newTestCluster()
	clstr.AddMetricsExporter(&recordingExporter{})

	p := DefaultMetricsPolicy()
	p.Exporter = MetricsExporterFile
	p.ReportDir = t.TempDir()
	p.Interval = time.Hour
	clstr.EnableMetrics(p)
	defer clstr.DisableMetrics()

	got := selectedExporters(clstr)
	if len(got) != 1 {
		t.Fatalf("explicit FILE: want only the file writer, got %d exporters", len(got))
	}
	if _, ok := got[0].(*FileMetricsExporter); !ok {
		t.Fatalf("explicit FILE: want the file writer, got %T", got[0])
	}
}

func TestExporterCustomIgnoresReportDir(t *testing.T) {
	clstr := newTestCluster()
	rec := &recordingExporter{}
	clstr.AddMetricsExporter(rec)

	p := DefaultMetricsPolicy()
	p.Exporter = MetricsExporterCustom
	p.ReportDir = t.TempDir()
	p.Interval = time.Hour
	clstr.EnableMetrics(p)
	defer clstr.DisableMetrics()

	got := selectedExporters(clstr)
	if len(got) != 1 || got[0] != rec {
		t.Fatalf("explicit CUSTOM: want only the registered exporter, got %v", got)
	}
}

func TestAddMetricsExporterStaysRegisteredAcrossDisable(t *testing.T) {
	clstr := newTestCluster()
	rec := &recordingExporter{}

	// Registered while disabled: nothing exports yet.
	clstr.AddMetricsExporter(rec)
	clstr.AddMetricsExporter(rec) // same pointer: no duplicate
	if clstr.exportRunning.Load() {
		t.Fatal("registering an exporter must not enable metrics")
	}

	p := DefaultMetricsPolicy()
	p.Interval = 20 * time.Millisecond
	clstr.EnableMetrics(p)
	if got := selectedExporters(clstr); len(got) != 1 {
		t.Fatalf("want the exporter registered once, got %d", len(got))
	}
	clstr.DisableMetrics()

	clstr.EnableMetrics(p)
	defer clstr.DisableMetrics()
	if got := selectedExporters(clstr); len(got) != 1 || got[0] != rec {
		t.Fatal("a registered exporter must stay registered across disable and re-enable")
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		rec.mu.Lock()
		n := rec.count
		rec.mu.Unlock()
		if n > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("registered exporter was never called")
}

func TestAddMetricsExporterWhileEnabledStartsExport(t *testing.T) {
	clstr := newTestCluster()
	p := DefaultMetricsPolicy()
	p.Interval = 20 * time.Millisecond
	clstr.EnableMetrics(p)
	defer clstr.DisableMetrics()
	if clstr.exportRunning.Load() {
		t.Fatal("no exporter selected: the export loop must not run")
	}

	rec := &recordingExporter{}
	clstr.AddMetricsExporter(rec)
	if !clstr.exportRunning.Load() {
		t.Fatal("adding an exporter while enabled must start periodic Export")
	}
}

func TestClientDisableMetricsWithConfigWithoutMetricsSection(t *testing.T) {
	clstr := newTestCluster()
	clnt := &Client{
		cluster: clstr,
		dynConfig: &DynConfig{config: &dynconfig.Config{
			Dynamic: &dynconfig.DynamicConfig{},
		}},
	}
	clnt.EnableMetrics(DefaultMetricsPolicy())
	if !clstr.MetricsEnabled() {
		t.Fatal("a config file without a metrics section must not block EnableMetrics")
	}
	clnt.DisableMetrics()
	if clstr.MetricsEnabled() {
		t.Fatal("a config file without a metrics section must not block DisableMetrics")
	}
}

func TestClientMetricsAPIIgnoredWhenConfigOwnsMetrics(t *testing.T) {
	clstr := newTestCluster()
	falseVal := false
	clnt := &Client{
		cluster: clstr,
		dynConfig: &DynConfig{config: &dynconfig.Config{
			Dynamic: &dynconfig.DynamicConfig{
				Metrics: &dynconfig.Metrics{Enabled: &falseVal},
			},
		}},
	}
	clnt.EnableMetrics(DefaultMetricsPolicy())
	if clstr.MetricsEnabled() {
		t.Fatal("EnableMetrics must be ignored while the config file has a metrics section")
	}

	clstr.EnableMetrics(DefaultMetricsPolicy()) // as the config apply path would
	defer clstr.DisableMetrics()
	clnt.DisableMetrics()
	if !clstr.MetricsEnabled() {
		t.Fatal("DisableMetrics must be ignored while the config file has a metrics section")
	}
}

func TestYAMLExporterOmittedMapsToOmitted(t *testing.T) {
	trueVal := true
	dc := &DynConfig{
		configInitialized: func() *atomic.Bool { v := &atomic.Bool{}; v.Store(true); return v }(),
		logUpdate:         func() *atomic.Bool { v := &atomic.Bool{}; v.Store(false); return v }(),
		config: &dynconfig.Config{
			Dynamic: &dynconfig.DynamicConfig{
				Metrics: &dynconfig.Metrics{Enabled: &trueVal},
			},
		},
	}
	p := dc.generateDynamicMetricsPolicy()
	if p.exporterToken() != metricsExporterOmitted {
		t.Fatalf("metrics.exporter omitted in YAML must map to omitted, got %q", p.exporterToken())
	}
	if !p.periodicExportEnabled() || !p.registeredExportersSelected() {
		t.Fatal("omitted exporter must call registered exporters")
	}

	none := "none"
	dc.config.Dynamic.Metrics.Exporter = &none
	if got := dc.generateDynamicMetricsPolicy().exporterToken(); got != MetricsExporterNone {
		t.Fatalf("explicit none: got %q", got)
	}
}

func TestRecordUsageObjectMapping(t *testing.T) {
	clstr := newTestCluster()
	clstr.usageEnabled.Store(true)

	clstr.recordUsage(ttGet, false, nil, objectMappingRead)
	clstr.recordUsage(ttBatchRead, false, nil, objectMappingRead)
	clstr.recordUsage(ttQuery, false, nil, objectMappingRead)
	clstr.recordUsage(ttPut, false, nil, objectMappingWrite)
	clstr.recordUsage(ttPut, false, nil, objectMappingNone)

	if got := clstr.usageObjMapRead.Get(); got != 3 {
		t.Fatalf("feature.object_mapping.read: want 3, got %d", got)
	}
	if got := clstr.usageObjMapWrite.Get(); got != 1 {
		t.Fatalf("feature.object_mapping.write: want 1, got %d", got)
	}
	// Object mapping is an orthogonal axis: api and shape still count.
	if got := clstr.usageShapePoint.Get(); got != 3 {
		t.Fatalf("feature.shape.point: want 3, got %d", got)
	}

	clstr.resetMetricsSinceEnable()
	if clstr.usageObjMapRead.Get() != 0 || clstr.usageObjMapWrite.Get() != 0 {
		t.Fatal("object-mapping counters must reset on the off→on edge")
	}
}

func TestSnapshotJSONUnitsAndTimestamp(t *testing.T) {
	clstr := newTestCluster()
	p := DefaultMetricsPolicy()
	p.UseMicrosecondsLatency()
	clstr.EnableMetrics(p)
	defer clstr.DisableMetrics()

	snap := clstr.MetricsSnapshot()
	if snap.Timestamp.Location() != time.UTC {
		t.Fatalf("snapshot timestamp must be UTC, got %s", snap.Timestamp.Location())
	}
	b, err := json.Marshal(snap)
	if err != nil {
		t.Fatal(err)
	}
	s := string(b)
	if !strings.Contains(s, `"latency_unit":"microseconds"`) {
		t.Fatalf("latency_unit must serialize as the unit name: %s", s)
	}
	if !strings.Contains(s, `"type":"read"`) {
		t.Fatalf("latency type must serialize as the class name: %s", s)
	}

	var back MetricsSnapshot
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatal(err)
	}
	if back.LatencyUnit != LatencyMicroseconds {
		t.Fatalf("latency_unit round trip: got %s", back.LatencyUnit)
	}
	if len(back.Latencies) == 0 || back.Latencies[0].Type != snap.Latencies[0].Type {
		t.Fatal("latency type round trip failed")
	}
}

// latencyOfType finds one latency class in a snapshot's latency list.
func latencyOfType(list []LatencySnapshot, lt LatencyType) LatencySnapshot {
	for _, l := range list {
		if l.Type == lt {
			return l
		}
	}
	return LatencySnapshot{}
}

func newSingleNodeMetricsCluster(t *testing.T, p *MetricsPolicy) (*Cluster, *Node) {
	t.Helper()
	clstr := newTestCluster()
	clstr.EnableMetrics(p)
	nd := &Node{cluster: clstr, name: "A", host: &Host{Name: "127.0.0.1", Port: 3000}}
	nd.stats = *newNodeStats(p)
	clstr.nodes.Set([]*Node{nd})
	clstr.statsLock.Lock()
	clstr.stats[nd.host.String()] = &nd.stats
	clstr.statsLock.Unlock()
	return clstr, nd
}

func namespaceEntry(snap *MetricsSnapshot, ns string) (NamespaceMetricsSnapshot, bool) {
	for _, n := range snap.Nodes {
		for _, e := range n.Namespaces {
			if e.Namespace == ns {
				return e, true
			}
		}
	}
	return NamespaceMetricsSnapshot{}, false
}

func expectFourZeroFilledLatencies(t *testing.T, scope string, list []LatencySnapshot, columns int) {
	t.Helper()
	if len(list) != len(sharedCallLatencyTypes) {
		t.Fatalf("%s: want read/write/batch/query, got %d entries", scope, len(list))
	}
	for i, lt := range sharedCallLatencyTypes {
		if list[i].Type != lt {
			t.Fatalf("%s: entry %d is %s, want %s", scope, i, list[i].Type, lt)
		}
		if len(list[i].BucketCounts) != columns {
			t.Fatalf("%s %s: want %d zero-filled buckets, got %v", scope, lt, columns, list[i].BucketCounts)
		}
	}
}

// Decision 38: a namespace has no entry until its first operational event,
// then carries every field and all four latency types, zero-filled.
func TestNamespaceEntryAppearsAtFirstOperationalEvent(t *testing.T) {
	p := DefaultMetricsPolicy()
	p.Exporter = MetricsExporterNone
	clstr, nd := newSingleNodeMetricsCluster(t, p)
	defer clstr.DisableMetrics()

	// Language-optional phase histograms alone do not create an entry.
	nd.stats.getOrCreateCommandMetric(nd.stats.getOrCreateMetricsArray("test"), ttGet).Parsing.Add(5)
	if _, ok := namespaceEntry(clstr.MetricsSnapshot(), "test"); ok {
		t.Fatal("no namespace entry before an operational event")
	}

	// An error counter is enough; latency types are still all present.
	nd.stats.addSharedError("test", 2, false)
	e, ok := namespaceEntry(clstr.MetricsSnapshot(), "test")
	if !ok {
		t.Fatal("first operational event must create the namespace entry")
	}
	if e.Errors != 1 || e.BytesIn != 0 || e.ClientTimeouts != 0 || e.ServerTimeouts != 0 {
		t.Fatalf("unexpected counters: %+v", e)
	}
	expectFourZeroFilledLatencies(t, "namespace", e.Latencies, p.LatencyColumns)
	if len(e.Commands) == 0 {
		t.Fatal("phase histograms attach once the entry exists")
	}
}

// Decision 38: cluster latency types are always present, conn is not one of them.
func TestClusterLatencyTypesAlwaysPresent(t *testing.T) {
	p := DefaultMetricsPolicy()
	p.Exporter = MetricsExporterNone
	clstr, _ := newSingleNodeMetricsCluster(t, p)
	defer clstr.DisableMetrics()

	expectFourZeroFilledLatencies(t, "cluster", clstr.MetricsSnapshot().Latencies, p.LatencyColumns)
}

// Decision 38: the off→on edge clears namespace entries, and phase
// histograms left from before do not bring them back.
func TestReenableClearsNamespaceEntries(t *testing.T) {
	p := DefaultMetricsPolicy()
	p.Exporter = MetricsExporterNone
	clstr, nd := newSingleNodeMetricsCluster(t, p)

	nd.stats.addSharedLatency("test", LatencyRead, 3)
	nd.stats.getOrCreateCommandMetric(nd.stats.getOrCreateMetricsArray("test"), ttGet).Parsing.Add(5)
	if _, ok := namespaceEntry(clstr.MetricsSnapshot(), "test"); !ok {
		t.Fatal("namespace entry expected after a latency sample")
	}

	clstr.DisableMetrics()
	clstr.EnableMetrics(p)
	defer clstr.DisableMetrics()
	if _, ok := namespaceEntry(clstr.MetricsSnapshot(), "test"); ok {
		t.Fatal("re-enable must clear namespace entries")
	}
}

// BenchmarkRecordUsage is the once-per-call usage cost on the command path.
func BenchmarkRecordUsage(b *testing.B) {
	clstr := newTestCluster()
	b.Run("usage_off", func(b *testing.B) {
		clstr.usageEnabled.Store(false)
		for i := 0; i < b.N; i++ {
			clstr.recordUsage(ttGet, false, nil, objectMappingRead)
		}
	})
	b.Run("usage_on", func(b *testing.B) {
		clstr.usageEnabled.Store(true)
		for i := 0; i < b.N; i++ {
			clstr.recordUsage(ttGet, false, nil, objectMappingNone)
		}
	})
	b.Run("usage_on_object_mapping", func(b *testing.B) {
		clstr.usageEnabled.Store(true)
		for i := 0; i < b.N; i++ {
			clstr.recordUsage(ttGet, false, nil, objectMappingRead)
		}
	})
}

// §2.3: a sub-batch with keys from several namespaces splits its bytes by
// each namespace's row bytes; the rest (framing) goes to its own namespace.
func TestNsByteSplitApply(t *testing.T) {
	stats := newNodeStats(DefaultMetricsPolicy())
	var s nsByteSplit
	s.addOut("a", 40)
	s.addOut("b", 20)
	s.addIn("a", 60)
	s.addIn("b", 30)
	s.apply(stats, 100, 80)

	got := map[string]NamespaceMetricsSnapshot{}
	for _, e := range stats.snapshotNamespaces() {
		got[e.Namespace] = e
	}
	if got["b"].BytesIn != 30 || got["b"].BytesOut != 20 {
		t.Fatalf("b gets its row bytes: %+v", got["b"])
	}
	// a: its rows plus the framing (100-90, 80-60).
	if got["a"].BytesIn != 70 || got["a"].BytesOut != 60 {
		t.Fatalf("a gets its rows plus framing: %+v", got["a"])
	}
}

func TestNsByteSplitApplyCompressed(t *testing.T) {
	stats := newNodeStats(DefaultMetricsPolicy())
	// Rows add up to more than the wire total (compression): split in proportion.
	var s nsByteSplit
	s.addOut("a", 300)
	s.addOut("b", 100)
	s.addOut("c", 0)
	s.addIn("a", 100)
	s.addIn("b", 100)
	s.addIn("c", 100)
	s.apply(stats, 100, 40)

	var sumIn, sumOut int64
	got := map[string]NamespaceMetricsSnapshot{}
	for _, e := range stats.snapshotNamespaces() {
		got[e.Namespace] = e
		sumIn += e.BytesIn
		sumOut += e.BytesOut
	}
	if sumIn != 100 || sumOut != 40 {
		t.Fatalf("namespaces must add up to the totals: in=%d out=%d", sumIn, sumOut)
	}
	if got["b"].BytesIn != 33 || got["c"].BytesIn != 33 || got["a"].BytesIn != 34 {
		t.Fatalf("in split: a=%d b=%d c=%d", got["a"].BytesIn, got["b"].BytesIn, got["c"].BytesIn)
	}
	if got["b"].BytesOut != 10 || got["a"].BytesOut != 30 || got["c"].BytesOut != 0 {
		t.Fatalf("out split: a=%d b=%d c=%d", got["a"].BytesOut, got["b"].BytesOut, got["c"].BytesOut)
	}
}

func TestNsByteSplitResetKeepsNamespaces(t *testing.T) {
	var s nsByteSplit
	s.addOut("a", 10)
	s.addOut("b", 10)
	s.reset()
	if !s.mixed() || s.first.out != 0 || s.others[0].out != 0 {
		t.Fatalf("reset must zero counts and keep namespaces: %+v", s)
	}
}

func TestNsByteSplitSingleNamespaceDoesNotAllocate(t *testing.T) {
	n := testing.AllocsPerRun(100, func() {
		var s nsByteSplit
		for i := 0; i < 10; i++ {
			s.addOut("a", 10)
			s.addIn("a", 10)
		}
		if s.mixed() {
			t.Fatal("one namespace is not mixed")
		}
	})
	if n != 0 {
		t.Fatalf("a single-namespace sub-batch must not allocate, got %v", n)
	}
}

// The encoder records each row's bytes against its namespace.
func TestBatchReadEncoderRecordsRowBytes(t *testing.T) {
	keyA, _ := NewKey("a", "s", 1)
	keyB, _ := NewKey("bb", "s", 2)
	keyA2, _ := NewKey("a", "s", 3)
	keys := []*Key{keyA, keyB, keyA2}

	cmd := &baseCommand{splitRows: true}
	if err := cmd.setBatchRead(NewBatchPolicy(), keys, &batchNode{offsets: []int{0, 1, 2}}, nil, nil, _INFO1_READ); err != nil {
		t.Fatal(err)
	}
	s := cmd.nsBytes
	if s.first.ns != "a" || !s.mixed() || s.others[0].ns != "bb" {
		t.Fatalf("want namespaces a then bb, got %+v", s)
	}
	a, b := s.first.out, s.others[0].out
	if a <= 0 || b <= 0 {
		t.Fatalf("each namespace must get row bytes: a=%d bb=%d", a, b)
	}
	if a+b >= int64(cmd.dataOffset) {
		t.Fatalf("rows (%d) must leave the header to framing (total %d)", a+b, cmd.dataOffset)
	}
}
