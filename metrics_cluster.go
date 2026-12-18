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
	"fmt"
	"maps"
	"math/rand/v2"
	"reflect"
	"runtime"
	"runtime/metrics"
	"time"

	"github.com/aerospike/aerospike-client-go/v8/logger"
	"github.com/aerospike/aerospike-client-go/v8/types"
)

// decideOperationalSample is the command-path sampler gate (one decision per
// user API call / sub-batch, drawn before the retry loop). Connection-path
// open/tls/auth failures use operationalEnabled alone — they are not sampler-gated.
//
// draw = next_random_uint64; metrics_on when (draw % range) < threshold.
func (clstr *Cluster) decideOperationalSample() bool {
	if !clstr.operationalEnabled.Load() {
		return false
	}
	policy := clstr.metricsPolicy.Get()
	if policy == nil || policy.SamplerThreshold <= 0 {
		return false
	}
	r := policy.samplerRange()
	// Full-rate sample (default range=1, threshold=1): skip the RNG.
	if policy.SamplerThreshold >= r {
		return true
	}
	return int(rand.Uint64()%uint64(r)) < policy.SamplerThreshold
}

// objectMappingUsage marks a public call that goes through the reflection
// object-mapping API (GetObject, PutObject, BatchGetObjects, *Objects scans and
// queries) for feature.object_mapping.{read,write}.
type objectMappingUsage uint8

const (
	objectMappingNone objectMappingUsage = iota
	objectMappingRead
	objectMappingWrite
)

func (clstr *Cluster) recordUsage(ct commandType, background bool, filter *Expression, om objectMappingUsage) {
	// Caller already checked metricsEnabled and skipped non data-plane commands.
	// Usage is off by default. feature.api.* plus shape + filter when enabled.
	if !clstr.usageEnabled.Load() {
		return
	}
	if background {
		clstr.usageBackground.IncrementAndGet()
		// Background jobs are not point/batch/query shape at the public API.
	} else {
		switch ct {
		case ttQuery, ttScan:
			clstr.usageDeferred.IncrementAndGet()
			clstr.usageShapeQuery.IncrementAndGet()
		case ttBatchRead, ttBatchWrite:
			clstr.usageBlocking.IncrementAndGet()
			clstr.usageShapeBatch.IncrementAndGet()
		default:
			clstr.usageBlocking.IncrementAndGet()
			clstr.usageShapePoint.IncrementAndGet()
		}
	}
	switch om {
	case objectMappingRead:
		clstr.usageObjMapRead.IncrementAndGet()
	case objectMappingWrite:
		clstr.usageObjMapWrite.IncrementAndGet()
	}
	if filter != nil {
		if filter.isAELFilter() {
			clstr.usageFilterAEL.IncrementAndGet()
		} else {
			clstr.usageFilterExp.IncrementAndGet()
		}
	}
}

// addClusterLatency records cluster.latency.{read,write,batch,query} on call success.
// LatencyConn is node-scoped (node.latency.conn); do not record it here.
func (clstr *Cluster) addClusterLatency(lt LatencyType, d time.Duration) {
	if clstr == nil || lt == LatencyConn || lt < 0 || lt >= latencyTypeMax {
		return
	}
	policy := clstr.metricsPolicy.Get()
	if policy == nil {
		return
	}
	clstr.clusterLatencies[lt].Add(policy.elapsedUnits(d))
}

func (clstr *Cluster) reshapeClusterLatencies(policy *MetricsPolicy) {
	if policy == nil {
		policy = DefaultMetricsPolicy()
	}
	cols, shift := policy.LatencyColumns, policy.LatencyShift
	if cols < 1 {
		cols = defaultLatencyColumns
	}
	if shift < 1 {
		shift = defaultLatencyShift
	}
	unitChanged := clstr.latencyUnit != policy.LatencyUnit
	clstr.latencyUnit = policy.LatencyUnit
	for i := LatencyRead; i < latencyTypeMax; i++ {
		if unitChanged {
			// Reshape no-ops when columns/shift match; unit change still needs a reset.
			clstr.clusterLatencies[i].Reset()
		}
		clstr.clusterLatencies[i].Reshape(cols, shift)
	}
}

// snapshotClusterLatencies returns cluster.latency.{read,write,batch,query},
// all four always present.
func (clstr *Cluster) snapshotClusterLatencies() []LatencySnapshot {
	out := make([]LatencySnapshot, 0, len(sharedCallLatencyTypes))
	for _, lt := range sharedCallLatencyTypes {
		out = append(out, latencySnapshotOf(&clstr.clusterLatencies[lt], lt))
	}
	return out
}

func (clstr *Cluster) recordBatchPartialFailure() {
	if clstr == nil || !clstr.operationalEnabled.Load() {
		return
	}
	clstr.batchPartialFailure.IncrementAndGet()
}

func (clstr *Cluster) recordCommandCount() {
	clstr.commandCount.IncrementAndGet()
}

func (clstr *Cluster) recordCommandRetry() {
	clstr.commandRetries.IncrementAndGet()
}

// recordValidationNewConnectionFailure records a pre-Node seed/NodeValidator
// open or TLS failure. open.failure rolls up TLS. Not sampler-gated.
func (clstr *Cluster) recordValidationNewConnectionFailure(err Error) {
	if clstr == nil || !clstr.operationalEnabled.Load() {
		return
	}
	if isTLSHandshakeFailure(err) {
		clstr.validationTlsHandshakeFailure.IncrementAndGet()
		clstr.validationOpenFailure.IncrementAndGet() // rollup
		return
	}
	clstr.validationOpenFailure.IncrementAndGet()
}

// recordValidationAuthFailure records a pre-Node auth failure; open.failure rolls up.
func (clstr *Cluster) recordValidationAuthFailure() {
	if clstr == nil || !clstr.operationalEnabled.Load() {
		return
	}
	clstr.validationAuthFailure.IncrementAndGet()
	clstr.validationOpenFailure.IncrementAndGet() // rollup
}

// isConnectionAuthFailure reports whether err is an authentication result
// (connection.auth.failure / validation.auth.failure). Network and TLS failures
// during login are open/tls failures, not auth.
func isConnectionAuthFailure(err Error) bool {
	if err == nil {
		return false
	}
	return err.Matches(
		types.INVALID_USER,
		types.INVALID_PASSWORD,
		types.EXPIRED_PASSWORD,
		types.FORBIDDEN_PASSWORD,
		types.INVALID_CREDENTIAL,
		types.EXPIRED_SESSION,
		types.NOT_AUTHENTICATED,
		types.SECURITY_NOT_ENABLED,
	)
}

// resetMetricsSinceEnable zeros enable-scoped counters/histograms so snapshots
// report cumulative values since the current EnableMetrics.
// Called only on the metrics-off → metrics-on edge.
func (clstr *Cluster) resetMetricsSinceEnable() {
	if clstr == nil {
		return
	}
	clstr.commandCount.Set(0)
	clstr.commandRetries.Set(0)
	clstr.batchPartialFailure.Set(0)
	clstr.validationOpenFailure.Set(0)
	clstr.validationTlsHandshakeFailure.Set(0)
	clstr.validationAuthFailure.Set(0)
	clstr.usageBlocking.Set(0)
	clstr.usageDeferred.Set(0)
	clstr.usageBackground.Set(0)
	clstr.usageShapePoint.Set(0)
	clstr.usageShapeBatch.Set(0)
	clstr.usageShapeQuery.Set(0)
	clstr.usageFilterAEL.Set(0)
	clstr.usageFilterExp.Set(0)
	clstr.usageObjMapRead.Set(0)
	clstr.usageObjMapWrite.Set(0)
	for i := LatencyRead; i < latencyTypeMax; i++ {
		clstr.clusterLatencies[i].Reset()
	}

	clstr.statsLock.Lock()
	defer clstr.statsLock.Unlock()
	for _, stat := range clstr.stats {
		if stat != nil {
			stat.resetEnableScoped()
		}
	}
	for _, node := range clstr.GetNodes() {
		if node != nil {
			node.stats.resetEnableScoped()
		}
	}
}

// beginConnectionRecover increments the live TimeoutDelay salvage gauge.
func (clstr *Cluster) beginConnectionRecover() {
	if clstr != nil {
		clstr.connectionsRecovering.Add(1)
	}
}

// endConnectionRecover decrements the live TimeoutDelay salvage gauge.
func (clstr *Cluster) endConnectionRecover() {
	if clstr == nil {
		return
	}
	for {
		cur := clstr.connectionsRecovering.Load()
		if cur <= 0 {
			clstr.connectionsRecovering.Store(0)
			return
		}
		if clstr.connectionsRecovering.CompareAndSwap(cur, cur-1) {
			return
		}
	}
}

func (clstr *Cluster) recoverQueueSize() int {
	if clstr == nil {
		return 0
	}
	n := clstr.connectionsRecovering.Load()
	if n < 0 {
		return 0
	}
	return int(n)
}

func (clstr *Cluster) appID() string {
	if clstr.clientPolicy != nil {
		if cp := clstr.clientPolicy.Load(); cp != nil && cp.ApplicationId != "" {
			return cp.ApplicationId
		}
	}
	if clstr.user != "" {
		return clstr.user
	}
	return "not-set"
}

func (clstr *Cluster) staticLabels() map[string]string {
	out := map[string]string{}
	mp := clstr.metricsPolicy.Get()
	if mp != nil && mp.Labels != nil {
		for _, m := range *mp.Labels {
			maps.Copy(out, m)
		}
	}
	return out
}

func (clstr *Cluster) installExporters(policy *MetricsPolicy) {
	clstr.metricsMu.Lock()
	defer clstr.metricsMu.Unlock()

	// Merge previously registered app exporters with this policy's list so
	// FILE/NONE toggles cannot drop AddExporter targets (re-enable rules).
	existingApp := make([]*registeredExporter, 0, len(clstr.exporters)+len(clstr.appExporters))
	for _, e := range clstr.appExporters {
		if e != nil && !e.clientOwnedFile {
			existingApp = append(existingApp, e)
		}
	}
	for _, e := range clstr.exporters {
		if e != nil && !e.clientOwnedFile {
			existingApp = append(existingApp, e)
		}
	}

	// Dedupe by pointer identity. Avoid interface == / map keys: value types
	// containing maps/slices are unhashable and panic on comparison.
	seenPtr := map[uintptr]struct{}{}
	noteSeen := func(e MetricsExporter) bool {
		p := exporterPointer(e)
		if p == 0 {
			return false
		}
		if _, ok := seenPtr[p]; ok {
			return true
		}
		seenPtr[p] = struct{}{}
		return false
	}

	app := make([]*registeredExporter, 0, len(existingApp)+len(policy.exporters))
	for _, e := range existingApp {
		if e == nil || noteSeen(e.exporter) {
			continue
		}
		app = append(app, e)
	}
	for _, e := range policy.exporters {
		if e == nil || noteSeen(e) {
			continue
		}
		app = append(app, &registeredExporter{exporter: e})
	}
	clstr.appExporters = app

	wantFile := policy.fileExporterRequested()
	sameFile := wantFile && clstr.fileExporter != nil && clstr.fileExporter.dir == policy.fileExportDir()
	if clstr.fileExporter != nil && !sameFile {
		clstr.fileExporter.Close()
		clstr.fileExporter = nil
	}

	// Omitted: registered exporters in order, then the file writer.
	// FILE: only the file writer. CUSTOM: only registered exporters.
	// NONE: nothing (periodicExportEnabled also stops the loop). Registered
	// exporters stay in appExporters whatever the token.
	var kept []*registeredExporter
	if policy.registeredExportersSelected() {
		kept = app
	}

	if wantFile {
		if clstr.fileExporter == nil {
			fe := NewFileMetricsExporter(policy.fileExportDir())
			fe.SetReportSizeLimit(policy.ReportSizeLimit)
			clstr.fileExporter = fe
		} else {
			clstr.fileExporter.SetReportSizeLimit(policy.ReportSizeLimit)
		}
		kept = append(kept, &registeredExporter{exporter: clstr.fileExporter, clientOwnedFile: true})
	}

	clstr.exporters = kept
}

// AddMetricsExporter registers an exporter on the cluster, independent of
// enable. It stays registered across EnableMetrics, DisableMetrics and config
// file changes. When metrics are enabled the exporter joins periodic Export at
// once.
func (clstr *Cluster) AddMetricsExporter(e MetricsExporter) {
	if clstr == nil || e == nil {
		return
	}
	clstr.metricsStateMu.Lock()
	defer clstr.metricsStateMu.Unlock()

	clstr.metricsMu.Lock()
	clstr.appExporters = append(clstr.appExporters, &registeredExporter{exporter: e})
	clstr.metricsMu.Unlock()

	if !clstr.metricsEnabled.Load() {
		return
	}
	if policy := clstr.metricsPolicy.Get(); policy != nil {
		clstr.applyExportSelection(policy)
	}
}

// applyExportSelection installs the exporters policy selects and starts or
// stops the periodic Export loop to match.
func (clstr *Cluster) applyExportSelection(policy *MetricsPolicy) {
	// installExporters / start|stop take metricsMu; they serialize with fanOutExport.
	clstr.installExporters(policy)
	if policy.periodicExportEnabled() && clstr.exporterCount() > 0 {
		clstr.startMetricsExport(policy.Interval)
	} else {
		// NONE, or no selected exporter (FILE with empty report_dir, CUSTOM
		// with nothing registered): collect without periodic Export.
		clstr.stopMetricsExport()
	}
}

// exporterCount returns the number of exporters that will receive periodic Export.
func (clstr *Cluster) exporterCount() int {
	clstr.metricsMu.Lock()
	defer clstr.metricsMu.Unlock()
	return len(clstr.exporters)
}

func (clstr *Cluster) startMetricsExport(interval time.Duration) {
	if interval <= 0 {
		interval = defaultMetricsExportInterval
	} else if interval > maxMetricsExportInterval {
		interval = maxMetricsExportInterval
	}

	// Idempotent when already running at the same interval — dynconfig polling
	// must not restart the ticker (that would starve Export).
	clstr.metricsMu.Lock()
	if clstr.exportRunning.Load() && clstr.exportInterval == interval {
		clstr.metricsMu.Unlock()
		return
	}
	clstr.metricsMu.Unlock()

	// Serialize start/stop; never hold metricsMu across Wait — the export loop
	// may need metricsMu inside fanOutExport.
	clstr.stopMetricsExport()
	// If a prior Disable ran from inside Export, stop skipped Wait — drain here
	// (Wait on zero is a no-op; never call this from exportInCallback).
	if !clstr.exportInCallback.Load() {
		clstr.exportWG.Wait()
	}

	clstr.metricsMu.Lock()
	defer clstr.metricsMu.Unlock()
	// Another Enable may have won the race; stop again under the lock without Wait.
	if clstr.exportRunning.CompareAndSwap(true, false) {
		if clstr.exportStop != nil {
			close(clstr.exportStop)
			clstr.exportStop = nil
		}
		clstr.metricsMu.Unlock()
		if !clstr.exportInCallback.Load() {
			clstr.exportWG.Wait()
		}
		clstr.metricsMu.Lock()
	}
	stop := make(chan struct{})
	clstr.exportStop = stop
	clstr.exportInterval = interval
	clstr.exportRunning.Store(true)
	clstr.exportWG.Add(1)
	go clstr.metricsExportLoop(interval, stop)
}

func (clstr *Cluster) stopMetricsExport() {
	clstr.metricsMu.Lock()
	if !clstr.exportRunning.CompareAndSwap(true, false) {
		clstr.metricsMu.Unlock()
		return
	}
	stop := clstr.exportStop
	clstr.exportStop = nil
	clstr.exportInterval = 0
	inCallback := clstr.exportInCallback.Load()
	clstr.metricsMu.Unlock()
	if stop != nil {
		close(stop)
	}
	// Export → DisableMetrics would deadlock if we Wait on our own goroutine.
	if inCallback {
		return
	}
	clstr.exportWG.Wait()
}

func (clstr *Cluster) metricsExportLoop(interval time.Duration, stop <-chan struct{}) {
	defer clstr.exportWG.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			if !clstr.metricsEnabled.Load() {
				continue
			}
			// Build outside metricsMu so EnableMetrics reshape (statsLock) cannot
			// deadlock with export. fanOutExport releases metricsMu across Export
			// so DisableMetrics from inside an exporter cannot deadlock.
			clstr.metricsMu.Lock()
			nExp := len(clstr.exporters)
			clstr.metricsMu.Unlock()
			if nExp == 0 {
				continue
			}
			snap := clstr.buildMetricsSnapshotForExport()
			clstr.exportInCallback.Store(true)
			func() {
				defer clstr.exportInCallback.Store(false)
				clstr.fanOutExport(snap)
			}()
		}
	}
}

// fanOutExport delivers a snapshot to each active exporter. Suspended exporters
// are probed every metricsExporterSuspendIntervals ticks.
// nodes_departed is drained per exporter on that exporter's successful Export
// (only keys present in the snapshot it received).
// Export runs without metricsMu so DisableMetrics from inside an exporter
// cannot deadlock; skip/fail counters are updated under the lock around calls.
func (clstr *Cluster) fanOutExport(snap *MetricsSnapshot) bool {
	type pending struct {
		reg  *registeredExporter
		exp  MetricsExporter
		file bool
	}

	clstr.metricsMu.Lock()
	if len(clstr.exporters) == 0 {
		clstr.metricsMu.Unlock()
		return false
	}

	toCall := make([]pending, 0, len(clstr.exporters))
	for _, e := range clstr.exporters {
		if e == nil || e.exporter == nil {
			continue
		}
		if e.skipRemaining > 0 {
			e.skipRemaining--
			if e.skipRemaining > 0 {
				// Still suspended; probe when countdown hits 0 on a later tick.
				continue
			}
			// skipRemaining == 0: probe this interval.
		}
		_, isFile := e.exporter.(*FileMetricsExporter)
		toCall = append(toCall, pending{reg: e, exp: e.exporter, file: isFile || e.clientOwnedFile})
	}
	clstr.metricsMu.Unlock()

	if len(toCall) == 0 {
		return false
	}

	type outcome struct {
		reg          *registeredExporter
		ok           bool
		departedKeys []string
	}
	results := make([]outcome, 0, len(toCall))
	for _, p := range toCall {
		// Per-exporter nodes_departed view: omit keys already drained by this exporter.
		exporterSnap := filterDepartedForExporter(snap, p.reg)
		departedKeys := departedKeysFromSnap(exporterSnap)
		ok := callExporter(p.exp, exporterSnap, p.file)
		results = append(results, outcome{reg: p.reg, ok: ok, departedKeys: departedKeys})
	}

	clstr.metricsMu.Lock()
	defer clstr.metricsMu.Unlock()
	allOK := true
	for _, r := range results {
		if r.ok {
			r.reg.consecutiveFails = 0
			r.reg.skipRemaining = 0
			markDepartedDrained(r.reg, r.departedKeys)
			clstr.clearDepartedKeysIfFullyDrained(r.departedKeys)
			continue
		}
		allOK = false
		r.reg.consecutiveFails++
		if r.reg.consecutiveFails >= metricsExporterFailureThreshold {
			// Remain suspended; probe again in 10 intervals.
			r.reg.skipRemaining = metricsExporterSuspendIntervals
		}
	}
	return allOK
}

type exportWatchdogResult int

const (
	exportOK exportWatchdogResult = iota
	exportTimedOut
	exportFailed
)

// callExporter invokes one exporter. File writers are unbounded; custom
// exporters use the 10s watchdog. Panics count as failure.
func callExporter(exp MetricsExporter, snap *MetricsSnapshot, file bool) (ok bool) {
	defer func() {
		if r := recover(); r != nil {
			ok = false
			logger.Logger.Warn("metrics exporter panic: %v", r)
		}
	}()
	if file {
		exp.Export(snap)
	} else {
		switch exportWithWatchdog(exp, snap, metricsExportWatchdog) {
		case exportOK:
		case exportTimedOut:
			logger.Logger.Warn("metrics exporter Export timed out after %s", metricsExportWatchdog)
			return false
		case exportFailed:
			logger.Logger.Warn("metrics exporter Export failed (panic)")
			return false
		}
	}
	if fe, okFE := exp.(*FileMetricsExporter); okFE {
		if err := fe.LastExportError(); err != nil {
			logger.Logger.Warn("metrics file exporter: %s", err.Error())
			return false
		}
	}
	return true
}

// exportWithWatchdog runs Export with a wall-clock bound. Timeout or panic
// counts as failure. The Export goroutine is not cancelled on timeout (Go has
// no preemption for arbitrary callbacks); a late Export must not touch shared
// state after return — exporters must treat the snapshot as read-only and
// copy if they retain it.
func exportWithWatchdog(exp MetricsExporter, snap *MetricsSnapshot, limit time.Duration) exportWatchdogResult {
	done := make(chan error, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				done <- fmt.Errorf("panic: %v", r)
			}
		}()
		exp.Export(snap)
		done <- nil
	}()
	timer := time.NewTimer(limit)
	defer timer.Stop()
	select {
	case err := <-done:
		if err != nil {
			return exportFailed
		}
		return exportOK
	case <-timer.C:
		return exportTimedOut
	}
}

func filterDepartedForExporter(snap *MetricsSnapshot, reg *registeredExporter) *MetricsSnapshot {
	if snap == nil || reg == nil || len(snap.NodesDeparted) == 0 || len(reg.drainedDeparted) == 0 {
		return snap
	}
	out := *snap
	filtered := make([]NodeMetricsSnapshot, 0, len(snap.NodesDeparted))
	for i := range snap.NodesDeparted {
		key := departedNodeKey(&snap.NodesDeparted[i])
		if _, done := reg.drainedDeparted[key]; done {
			continue
		}
		filtered = append(filtered, snap.NodesDeparted[i])
	}
	out.NodesDeparted = filtered
	return &out
}

func departedKeysFromSnap(snap *MetricsSnapshot) []string {
	if snap == nil || len(snap.NodesDeparted) == 0 {
		return nil
	}
	keys := make([]string, 0, len(snap.NodesDeparted))
	for i := range snap.NodesDeparted {
		keys = append(keys, departedNodeKey(&snap.NodesDeparted[i]))
	}
	return keys
}

func markDepartedDrained(reg *registeredExporter, keys []string) {
	if reg == nil || len(keys) == 0 {
		return
	}
	if reg.drainedDeparted == nil {
		reg.drainedDeparted = make(map[string]struct{}, len(keys))
	}
	for _, k := range keys {
		reg.drainedDeparted[k] = struct{}{}
	}
}

// clearDepartedKeysIfFullyDrained removes keys from the shared departed set when
// every registered exporter has drained them (or there are no exporters).
func (clstr *Cluster) clearDepartedKeysIfFullyDrained(keys []string) {
	if len(keys) == 0 {
		return
	}
	// Caller holds metricsMu. Check each exporter's drained set.
	stillNeeded := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		for _, e := range clstr.exporters {
			if e == nil {
				continue
			}
			if _, ok := e.drainedDeparted[k]; !ok {
				stillNeeded[k] = struct{}{}
				break
			}
		}
	}
	toClear := make([]string, 0, len(keys))
	for _, k := range keys {
		if _, need := stillNeeded[k]; !need {
			toClear = append(toClear, k)
		}
	}
	clstr.clearDepartedKeys(toClear)
}

const maxNodesDeparted = 256

func departedNodeKey(snap *NodeMetricsSnapshot) string {
	if snap.NodeName != "" {
		return snap.NodeName
	}
	return fmt.Sprintf("%s:%d", snap.NodeAddress, snap.NodePort)
}

func (clstr *Cluster) captureDepartedNode(node *Node) {
	if node == nil || !clstr.metricsEnabled.Load() {
		return
	}
	clstr.aggregateNodeStats([]*Node{node})
	snap := clstr.nodeSnapshotFromLive(node)
	clstr.storeDeparted(snap)
}

// storeDeparted upserts a final per-node snapshot into the departed set.
func (clstr *Cluster) storeDeparted(snap NodeMetricsSnapshot) {
	key := departedNodeKey(&snap)
	clstr.departedMu.Lock()
	defer clstr.departedMu.Unlock()
	if clstr.departed == nil {
		clstr.departed = make(map[string]NodeMetricsSnapshot)
	}
	// Flip-flop: keep one entry per node identity; replace with latest final.
	if _, exists := clstr.departed[key]; exists {
		clstr.departed[key] = snap
		return
	}
	if len(clstr.departed) >= maxNodesDeparted {
		clstr.departedOverflow = true
		logger.Logger.Warn("metrics nodes_departed soft-cap %d reached; possibly more departed nodes not retained", maxNodesDeparted)
		return
	}
	clstr.departed[key] = snap
}

// peekDeparted returns finals for nodes still absent from the live cluster
// (depart+rejoin before snapshot → not in nodes_departed).
func (clstr *Cluster) peekDeparted() ([]NodeMetricsSnapshot, bool) {
	live := map[string]struct{}{}
	for _, n := range clstr.GetNodes() {
		if n == nil {
			continue
		}
		live[n.name] = struct{}{}
	}
	clstr.departedMu.Lock()
	defer clstr.departedMu.Unlock()
	out := make([]NodeMetricsSnapshot, 0, len(clstr.departed))
	for key, s := range clstr.departed {
		if _, ok := live[key]; ok {
			continue
		}
		if s.NodeName != "" {
			if _, ok := live[s.NodeName]; ok {
				continue
			}
		}
		out = append(out, s)
	}
	return out, clstr.departedOverflow
}

// clearDepartedForLiveNode drops a rejoined node from the departed set so it
// never appears in nodes_departed after it is back in the live list.
func (clstr *Cluster) clearDepartedForLiveNode(node *Node) {
	if node == nil {
		return
	}
	clstr.departedMu.Lock()
	defer clstr.departedMu.Unlock()
	if clstr.departed == nil {
		return
	}
	delete(clstr.departed, node.name)
	if host := node.host; host != nil {
		delete(clstr.departed, fmt.Sprintf("%s:%d", host.Name, host.Port))
	}
	if len(clstr.departed) == 0 {
		clstr.departed = nil
		clstr.departedOverflow = false
	}
}

func (clstr *Cluster) clearDeparted() {
	clstr.departedMu.Lock()
	defer clstr.departedMu.Unlock()
	clstr.departed = nil
	clstr.departedOverflow = false
}

// clearDepartedKeys removes specific identities from the shared departed set
// after every exporter has successfully Export'd them.
func (clstr *Cluster) clearDepartedKeys(keys []string) {
	if len(keys) == 0 {
		return
	}
	clstr.departedMu.Lock()
	defer clstr.departedMu.Unlock()
	if clstr.departed == nil {
		return
	}
	for _, k := range keys {
		delete(clstr.departed, k)
	}
	if len(clstr.departed) == 0 {
		clstr.departed = nil
		clstr.departedOverflow = false
	}
}

// sampleHeapObjectsBytes reads live heap object bytes without a full STW MemStats.
func sampleHeapObjectsBytes() int64 {
	samples := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(samples)
	if samples[0].Value.Kind() == metrics.KindUint64 {
		return int64(samples[0].Value.Uint64())
	}
	return 0
}

// exporterPointer returns a stable identity for pointer-ish exporters, or 0 for
// value types (which are not deduped — callers may register distinct values).
func exporterPointer(e MetricsExporter) uintptr {
	if e == nil {
		return 0
	}
	v := reflect.ValueOf(e)
	switch v.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Chan, reflect.Func:
		return v.Pointer()
	default:
		return 0
	}
}

func (clstr *Cluster) MetricsSnapshot() *MetricsSnapshot {
	return clstr.buildMetricsSnapshot(false)
}

func (clstr *Cluster) buildMetricsSnapshotForExport() *MetricsSnapshot {
	return clstr.buildMetricsSnapshot(true)
}

// sampleCPUPercent returns approximate process CPU utilization as a percent of
// one machine (0–100×NumCPU scale normalized by NumCPU). First sample in a
// window returns 0; subsequent samples use the delta of process CPU time
// (user + gc), not /cpu/classes/total which includes idle.
// onDemand selects the on-demand window so periodic export is not skewed.
func (clstr *Cluster) sampleCPUPercent(forExport bool) float64 {
	samples := []metrics.Sample{
		{Name: "/cpu/classes/user:cpu-seconds"},
		{Name: "/cpu/classes/gc/total:cpu-seconds"},
	}
	metrics.Read(samples)
	var cur float64
	for i := range samples {
		if samples[i].Value.Kind() == metrics.KindFloat64 {
			cur += samples[i].Value.Float64()
		}
	}
	now := time.Now()

	clstr.cpuSampleMu.Lock()
	defer clstr.cpuSampleMu.Unlock()

	var prev float64
	var prevAt time.Time
	if forExport {
		prev, prevAt = clstr.lastCPUSecondsExport, clstr.lastCPUSampleAtExport
		clstr.lastCPUSecondsExport = cur
		clstr.lastCPUSampleAtExport = now
	} else {
		prev, prevAt = clstr.lastCPUSecondsOnDemand, clstr.lastCPUSampleAtOnDemand
		clstr.lastCPUSecondsOnDemand = cur
		clstr.lastCPUSampleAtOnDemand = now
	}
	if prevAt.IsZero() {
		return 0
	}
	elapsed := now.Sub(prevAt).Seconds()
	if elapsed <= 0 {
		return 0
	}
	ncpu := float64(runtime.NumCPU())
	if ncpu < 1 {
		ncpu = 1
	}
	pct := (cur - prev) / elapsed * 100 / ncpu
	if pct < 0 {
		return 0
	}
	return pct
}

func (clstr *Cluster) buildMetricsSnapshot(forExport bool) *MetricsSnapshot {
	policy := clstr.metricsPolicy.Get()
	if policy == nil {
		policy = DefaultMetricsPolicy()
	}

	nodes := clstr.GetNodes()
	clstr.aggregateNodeStats(nodes)

	memBytes := sampleHeapObjectsBytes()
	cpuPct := clstr.sampleCPUPercent(forExport)

	var open int64
	nodeSnaps := make([]NodeMetricsSnapshot, 0, len(nodes))
	var agg NodeMetricsSnapshot
	first := true

	clstr.statsLock.Lock()
	for _, node := range nodes {
		ns := clstr.nodeSnapshotLocked(node)
		open += int64(ns.Connections.InUse + ns.Connections.InPool)
		nodeSnaps = append(nodeSnaps, ns)
		if first {
			// Deep-copy so aggregate merges do not alias Nodes[0] slice backs.
			agg = cloneNodeMetricsSnapshot(ns)
			agg.NodeName = ""
			agg.NodeAddress = ""
			agg.NodePort = 0
			first = false
		} else {
			aggregateNodeSnapshots(&agg, &ns)
		}
	}
	clstr.statsLock.Unlock()

	// On-demand and periodic both include nodes_departed; only periodic Export drains.
	departed, overflow := clstr.peekDeparted()

	var clusterName string
	if clstr.clientPolicy != nil {
		if cp := clstr.clientPolicy.Load(); cp != nil {
			clusterName = cp.ClusterName
		}
	}

	snap := &MetricsSnapshot{
		Timestamp:                     time.Now().UTC(),
		MetricsEnabled:                clstr.metricsEnabled.Load(),
		OperationalMetricsEnabled:     clstr.operationalEnabled.Load(),
		UsageMetricsEnabled:           clstr.usageEnabled.Load(),
		ClusterName:                   clusterName,
		ClientType:                    "go",
		ClientVersion:                 clstr.clientModuleVersion,
		AppID:                         clstr.appID(),
		Labels:                        clstr.staticLabels(),
		TotalNodes:                    len(nodes),
		RecoverQueueSize:              clstr.recoverQueueSize(),
		InvalidNodeCount:              clstr.invalidNodeCount.Get(),
		OpenConnections:               open,
		CommandCount:                  int64(clstr.commandCount.Get()),
		CommandRetries:                int64(clstr.commandRetries.Get()),
		RetryCount:                    int64(clstr.commandRetries.Get()),
		ExceededMaxRetries:            int64(clstr.maxRetriesExceededCount.Get()),
		ExceededTotalTimeout:          int64(clstr.totalTimeoutExceededCount.Get()),
		ValidationOpenFailure:         int64(clstr.validationOpenFailure.Get()),
		ValidationTlsHandshakeFailure: int64(clstr.validationTlsHandshakeFailure.Get()),
		ValidationAuthFailure:         int64(clstr.validationAuthFailure.Get()),
		CPUPercent:                    cpuPct,
		MemoryBytes:                   memBytes,
		Nodes:                         nodeSnaps,
		NodesDeparted:                 departed,
		NodesDepartedPossiblyMore:     overflow,
		BatchPartialFailure:           int64(clstr.batchPartialFailure.Get()),
		Latencies:                     clstr.snapshotClusterLatencies(),
		LatencyUnit:                   policy.LatencyUnit,
		LatencyColumns:                policy.LatencyColumns,
		LatencyShift:                  policy.LatencyShift,
	}
	if !first {
		snap.ClusterAggregated = &agg
	}
	if snap.UsageMetricsEnabled {
		snap.Usage = &UsageMetricsSnapshot{
			Blocking:   int64(clstr.usageBlocking.Get()),
			Deferred:   int64(clstr.usageDeferred.Get()),
			Background: int64(clstr.usageBackground.Get()),
			ShapePoint: int64(clstr.usageShapePoint.Get()),
			ShapeBatch: int64(clstr.usageShapeBatch.Get()),
			ShapeQuery: int64(clstr.usageShapeQuery.Get()),
			FilterAEL:  int64(clstr.usageFilterAEL.Get()),
			FilterExp:  int64(clstr.usageFilterExp.Get()),

			ObjectMappingRead:  int64(clstr.usageObjMapRead.Get()),
			ObjectMappingWrite: int64(clstr.usageObjMapWrite.Get()),
		}
	}
	return snap
}

func (clstr *Cluster) nodeSnapshotFromLive(node *Node) NodeMetricsSnapshot {
	clstr.statsLock.Lock()
	defer clstr.statsLock.Unlock()
	return clstr.nodeSnapshotLocked(node)
}

func (clstr *Cluster) nodeSnapshotLocked(node *Node) NodeMetricsSnapshot {
	h := node.host.String()
	st, ok := clstr.stats[h]
	if !ok {
		copied := node.stats.clone()
		st = &copied
	}
	inPool := node.connections.LenAll()
	open := node.connectionCount.Get()
	inUse := open - inPool
	if inUse < 0 {
		inUse = 0
	}
	return NodeMetricsSnapshot{
		NodeName:    node.GetName(),
		NodeAddress: node.host.Name,
		NodePort:    node.host.Port,
		Connections: ConnectionMetricsSnapshot{
			InUse:             inUse,
			InPool:            inPool,
			Opened:            st.ConnectionsSuccessful.Get(),
			Closed:            st.ConnectionsClosed.Get(),
			ClosedError:       st.ConnectionsClosedError.Get(),
			ClosedIdle:        st.ConnectionsIdleDropped.Get(),
			ClosedPoolShrink:  st.ConnectionsPoolOverflow.Get(),
			ClosedNodeRemoved: st.ConnectionsClosedNodeRemoved.Get(),
		},
		ConnectionOpenFailure:         int64(st.ConnectionOpenFailure.Get()),
		ConnectionTlsHandshakeFailure: int64(st.ConnectionTlsHandshakeFailure.Get()),
		ConnectionAuthFailure:         int64(st.ConnectionAuthFailure.Get()),
		CircuitBreakerHits:            int64(st.CircuitBreakerHits.Get()),
		ConnectionPoolEmptyCount:      int64(st.ConnectionsPoolEmpty.Get()),
		ConnectionPoolExhaustedCount:  int64(st.ConnectionsPoolExhausted.Get()),
		TendsTotal:                    int64(st.TendsTotal.Get()),
		PartitionMapUpdates:           int64(st.PartitionMapUpdates.Get()),
		ErrorRate:                     int64(node.errorCount.Get()),
		GetMetrics:                    snapshotSyncHist(&st.GetMetrics),
		GetHeaderMetrics:              snapshotSyncHist(&st.GetHeaderMetrics),
		ExistsMetrics:                 snapshotSyncHist(&st.ExistsMetrics),
		PutMetrics:                    snapshotSyncHist(&st.PutMetrics),
		DeleteMetrics:                 snapshotSyncHist(&st.DeleteMetrics),
		OperateMetrics:                snapshotSyncHist(&st.OperateMetrics),
		QueryMetrics:                  snapshotSyncHist(&st.QueryMetrics),
		ScanMetrics:                   snapshotSyncHist(&st.ScanMetrics),
		UDFMetrics:                    snapshotSyncHist(&st.UDFMetrics),
		BatchReadMetrics:              snapshotSyncHist(&st.BatchReadMetrics),
		BatchWriteMetrics:             snapshotSyncHist(&st.BatchWriteMetrics),
		ConnLatency:                   st.snapshotConnLatency(),
		Namespaces:                    st.snapshotNamespaces(),
	}
}

// cloneNodeMetricsSnapshot deep-copies slice-backed fields so aggregates can
// mutate without aliasing the per-node snapshot.
func cloneNodeMetricsSnapshot(src NodeMetricsSnapshot) NodeMetricsSnapshot {
	dst := src
	dst.GetMetrics = cloneHistogramSnapshot(src.GetMetrics)
	dst.GetHeaderMetrics = cloneHistogramSnapshot(src.GetHeaderMetrics)
	dst.ExistsMetrics = cloneHistogramSnapshot(src.ExistsMetrics)
	dst.PutMetrics = cloneHistogramSnapshot(src.PutMetrics)
	dst.DeleteMetrics = cloneHistogramSnapshot(src.DeleteMetrics)
	dst.OperateMetrics = cloneHistogramSnapshot(src.OperateMetrics)
	dst.QueryMetrics = cloneHistogramSnapshot(src.QueryMetrics)
	dst.ScanMetrics = cloneHistogramSnapshot(src.ScanMetrics)
	dst.UDFMetrics = cloneHistogramSnapshot(src.UDFMetrics)
	dst.BatchReadMetrics = cloneHistogramSnapshot(src.BatchReadMetrics)
	dst.BatchWriteMetrics = cloneHistogramSnapshot(src.BatchWriteMetrics)
	dst.ConnLatency = cloneLatencySnapshot(src.ConnLatency)
	if len(src.Namespaces) > 0 {
		dst.Namespaces = make([]NamespaceMetricsSnapshot, len(src.Namespaces))
		for i := range src.Namespaces {
			dst.Namespaces[i] = cloneNamespaceMetricsSnapshot(src.Namespaces[i])
		}
	}
	return dst
}

func cloneNamespaceMetricsSnapshot(src NamespaceMetricsSnapshot) NamespaceMetricsSnapshot {
	dst := src
	if len(src.Latencies) > 0 {
		dst.Latencies = make([]LatencySnapshot, len(src.Latencies))
		for i := range src.Latencies {
			dst.Latencies[i] = cloneLatencySnapshot(src.Latencies[i])
		}
	}
	if len(src.Commands) > 0 {
		dst.Commands = make([]CommandMetricsSnapshot, len(src.Commands))
		for i := range src.Commands {
			dst.Commands[i] = cloneCommandMetricsSnapshot(src.Commands[i])
		}
	}
	return dst
}

func cloneCommandMetricsSnapshot(src CommandMetricsSnapshot) CommandMetricsSnapshot {
	return CommandMetricsSnapshot{
		Command:       src.Command,
		ConnectionAq:  cloneHistogramSnapshot(src.ConnectionAq),
		Latency:       cloneHistogramSnapshot(src.Latency),
		Parsing:       cloneHistogramSnapshot(src.Parsing),
		BytesSent:     cloneHistogramSnapshot(src.BytesSent),
		BytesReceived: cloneHistogramSnapshot(src.BytesReceived),
	}
}

func cloneHistogramSnapshot(src HistogramSnapshot) HistogramSnapshot {
	dst := src
	if len(src.BucketCounts) > 0 {
		dst.BucketCounts = append([]uint64(nil), src.BucketCounts...)
	}
	return dst
}

func cloneLatencySnapshot(src LatencySnapshot) LatencySnapshot {
	dst := src
	if len(src.BucketCounts) > 0 {
		dst.BucketCounts = append([]uint64(nil), src.BucketCounts...)
	}
	return dst
}

func aggregateNodeSnapshots(dst, src *NodeMetricsSnapshot) {
	dst.Connections.InUse += src.Connections.InUse
	dst.Connections.InPool += src.Connections.InPool
	dst.Connections.Opened += src.Connections.Opened
	dst.Connections.Closed += src.Connections.Closed
	dst.Connections.ClosedError += src.Connections.ClosedError
	dst.Connections.ClosedIdle += src.Connections.ClosedIdle
	dst.Connections.ClosedPoolShrink += src.Connections.ClosedPoolShrink
	dst.Connections.ClosedNodeRemoved += src.Connections.ClosedNodeRemoved
	dst.ConnectionOpenFailure += src.ConnectionOpenFailure
	dst.ConnectionTlsHandshakeFailure += src.ConnectionTlsHandshakeFailure
	dst.ConnectionAuthFailure += src.ConnectionAuthFailure
	dst.CircuitBreakerHits += src.CircuitBreakerHits
	dst.ConnectionPoolEmptyCount += src.ConnectionPoolEmptyCount
	dst.ConnectionPoolExhaustedCount += src.ConnectionPoolExhaustedCount
	dst.TendsTotal += src.TendsTotal
	dst.PartitionMapUpdates += src.PartitionMapUpdates
	dst.ErrorRate += src.ErrorRate
	mergeHistogram(&dst.GetMetrics, &src.GetMetrics)
	mergeHistogram(&dst.GetHeaderMetrics, &src.GetHeaderMetrics)
	mergeHistogram(&dst.ExistsMetrics, &src.ExistsMetrics)
	mergeHistogram(&dst.PutMetrics, &src.PutMetrics)
	mergeHistogram(&dst.DeleteMetrics, &src.DeleteMetrics)
	mergeHistogram(&dst.OperateMetrics, &src.OperateMetrics)
	mergeHistogram(&dst.QueryMetrics, &src.QueryMetrics)
	mergeHistogram(&dst.ScanMetrics, &src.ScanMetrics)
	mergeHistogram(&dst.UDFMetrics, &src.UDFMetrics)
	mergeHistogram(&dst.BatchReadMetrics, &src.BatchReadMetrics)
	mergeHistogram(&dst.BatchWriteMetrics, &src.BatchWriteMetrics)
	mergeLatency(&dst.ConnLatency, &src.ConnLatency)
	byNS := map[string]int{}
	for i := range dst.Namespaces {
		byNS[dst.Namespaces[i].Namespace] = i
	}
	for i := range src.Namespaces {
		s := src.Namespaces[i]
		if idx, ok := byNS[s.Namespace]; ok {
			d := &dst.Namespaces[idx]
			d.Errors += s.Errors
			d.ClientTimeouts += s.ClientTimeouts
			d.ServerTimeouts += s.ServerTimeouts
			d.KeyBusy += s.KeyBusy
			d.RecordTooBig += s.RecordTooBig
			d.DeviceOverload += s.DeviceOverload
			d.BytesIn += s.BytesIn
			d.BytesOut += s.BytesOut
			for j := range s.Latencies {
				if j < len(d.Latencies) {
					mergeLatency(&d.Latencies[j], &s.Latencies[j])
				} else {
					d.Latencies = append(d.Latencies, cloneLatencySnapshot(s.Latencies[j]))
				}
			}
			mergeCommands(&d.Commands, s.Commands)
		} else {
			dst.Namespaces = append(dst.Namespaces, cloneNamespaceMetricsSnapshot(s))
			byNS[s.Namespace] = len(dst.Namespaces) - 1
		}
	}
}

func mergeCommands(dst *[]CommandMetricsSnapshot, src []CommandMetricsSnapshot) {
	if len(src) == 0 {
		return
	}
	byCmd := map[string]int{}
	for i := range *dst {
		byCmd[(*dst)[i].Command] = i
	}
	for i := range src {
		s := src[i]
		if idx, ok := byCmd[s.Command]; ok {
			d := &(*dst)[idx]
			mergeHistogram(&d.ConnectionAq, &s.ConnectionAq)
			mergeHistogram(&d.Latency, &s.Latency)
			mergeHistogram(&d.Parsing, &s.Parsing)
			mergeHistogram(&d.BytesSent, &s.BytesSent)
			mergeHistogram(&d.BytesReceived, &s.BytesReceived)
			continue
		}
		*dst = append(*dst, cloneCommandMetricsSnapshot(s))
		byCmd[s.Command] = len(*dst) - 1
	}
}

func mergeHistogram(d, s *HistogramSnapshot) {
	if s.Count == 0 {
		return
	}
	prevCount := d.Count
	d.Count += s.Count
	d.Sum += s.Sum
	if s.Max > d.Max {
		d.Max = s.Max
	}
	// Gate on Count, not Min==0: a real minimum of 0 is common in ms units.
	if prevCount == 0 || s.Min < d.Min {
		d.Min = s.Min
	}
	if len(d.BucketCounts) < len(s.BucketCounts) {
		tmp := make([]uint64, len(s.BucketCounts))
		copy(tmp, d.BucketCounts)
		d.BucketCounts = tmp
	}
	for i := range s.BucketCounts {
		if i < len(d.BucketCounts) {
			d.BucketCounts[i] += s.BucketCounts[i]
		}
	}
}

func mergeLatency(d, s *LatencySnapshot) {
	if s.Count == 0 {
		return
	}
	prevCount := d.Count
	d.Count += s.Count
	d.Sum += s.Sum
	if s.Max > d.Max {
		d.Max = s.Max
	}
	// Gate on Count, not Min==0: a real minimum of 0 is common in ms units.
	if prevCount == 0 || s.Min < d.Min {
		d.Min = s.Min
	}
	if len(d.BucketCounts) < len(s.BucketCounts) {
		tmp := make([]uint64, len(s.BucketCounts))
		copy(tmp, d.BucketCounts)
		d.BucketCounts = tmp
	}
	for i := range s.BucketCounts {
		if i < len(d.BucketCounts) {
			d.BucketCounts[i] += s.BucketCounts[i]
		}
	}
}
