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
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	gg "github.com/onsi/ginkgo/v2"

	dynconfig "github.com/aerospike/aerospike-client-go/v8/config"
	"github.com/aerospike/aerospike-client-go/v8/logger"
	"github.com/aerospike/aerospike-client-go/v8/types"
)

func DefaultTimeout() time.Duration {
	return _DEFAULT_TIMEOUT
}

func ParseInfoErrorCode(response string) Error {
	return parseInfoErrorCode(response)
}

func (e *AerospikeError) Msg() string {
	return e.msg
}

func (clstr *Cluster) GetMasterNode(partition *Partition) (*Node, Error) {
	return partition.getMasterNode(clstr)
}

// implements GomegaStringer to avoid some of the pain points
// in formatting the code
func (nd *Node) GomegaString() string {
	return nd.String()
}

func (ptn *Partition) GetMasterNode(cluster *Cluster) (*Node, Error) {
	return ptn.getMasterNode(cluster)
}

func (ptn *Partition) GetMasterProlesNode(cluster *Cluster) (*Node, Error) {
	return ptn.getMasterProlesNode(cluster)
}

// fillMinCounts will fill the connection pool to the minimum required
// by the ClientPolicy.MinConnectionsPerNode
func (nd *Node) ConnsCount() int {
	return nd.connectionCount.Get()
}

// CloseConnections closes all the node connections
func (nd *Node) CloseConnections() {
	nd.closeConnections()
}

// PartitionForWrite returns a partition for write purposes
func ConfiguredAsStrongConsistency(client *Client, namespace string) bool {
	// Must copy hashmap reference for copy on write semantics to work.
	pmap := client.cluster.getPartitions()
	p := pmap[namespace]
	if p == nil {
		return false
	}

	return p.SCMode
}

// PartitionMasters returns the master node of each partition of namespace in
// the client's partition map, nil where the partition has no master.
func PartitionMasters(client *Client, namespace string) []*Node {
	masters := make([]*Node, _PARTITIONS)
	p := client.cluster.getPartitions()[namespace]
	if p != nil && len(p.Replicas) > 0 {
		copy(masters, p.Replicas[0])
	}
	return masters
}

// Whether nodeName is in any replica list of namespace.
func PartitionContains(client *Client, namespace, nodeName string) bool {
	p := client.cluster.getPartitions()[namespace]
	if p == nil {
		return false
	}
	for _, replicas := range p.Replicas {
		for _, node := range replicas {
			if node != nil && node.GetName() == nodeName {
				return true
			}
		}
	}
	return false
}

// Cumulative command errors and retries, including hosts tend has dropped.
func ClusterCommandCounts(client *Client) (errors, retries int) {
	for _, stats := range client.cluster.statsCopy() {
		errors += stats.TransactionErrorCount.Get()
		retries += stats.TransactionRetryCount.Get()
	}
	return
}

// SetVectorSupportForTest overrides whether the client treats every node as supporting vectors.
func (clstr *Cluster) SetVectorSupportForTest(supported bool) {
	clstr.supportsVector.Set(supported)
}

// SetQueryOrderBySupportForTest overrides whether the client treats every node as supporting Top-K queries.
func (clstr *Cluster) SetQueryOrderBySupportForTest(supported bool) {
	clstr.supportsQueryOrderBy.Set(supported)
}

// QueryWithoutTopKChecksForTest runs Query without the client's Top-K checks,
// so a test can send a Top-K request the server rejects.
func (clnt *Client) QueryWithoutTopKChecksForTest(policy *QueryPolicy, statement *Statement) *Recordset {
	policy = clnt.getUsableQueryPolicy(policy)
	tracker := newPartitionTrackerForNodes(&policy.MultiPolicy, clnt.cluster.GetNodes())
	recordset := newRecordset(policy.RecordQueueSize, 1)
	go clnt.queryPartitions(policy, tracker, statement, recordset)
	return recordset
}

func NewWriteCommand(
	cluster *Cluster,
	policy *WritePolicy,
	key *Key,
	bins []*Bin,
	binMap BinMap) (writeCommand, Error) {
	return newWriteCommand(
		cluster,
		policy,
		key,
		bins,
		binMap,
		_WRITE)
}

func (cmd *writeCommand) WriteBuffer(ifc command) Error {
	return cmd.writeBuffer(ifc)
}

func (cmd *writeCommand) Buffer() []byte {
	return cmd.dataBuffer[:cmd.dataOffset]
}

// RetrySequence returns the replica sequence the command's partition ended on.
func (cmd *writeCommand) RetrySequence() int {
	return cmd.partition.sequence
}

func NewDeleteCommand(cluster *Cluster, policy *WritePolicy, key *Key) (*deleteCommand, Error) {
	return newDeleteCommand(cluster, policy, key)
}

func (cmd *deleteCommand) WriteBuffer(ifc command) Error {
	return cmd.writeBuffer(ifc)
}

func (cmd *deleteCommand) Buffer() []byte {
	return cmd.dataBuffer[:cmd.dataOffset]
}

func (ctn *Connection) UpdateDeadline() (time.Time, time.Time, time.Duration, Error) {
	err := ctn.updateDeadline()
	return ctn.deadline, ctn.socketDeadline, ctn.socketTimeout, err
}

func (node *Node) ValidateErrorCount() Error {
	return node.validateErrorCount()
}

func (node *Node) IncrementErrorCount() {
	node.incrErrorCount()
}

func (node *Node) SetMaxErrorCount(value int) {
	node.maxErrorCount.Set(value)
}

func (node *Node) GetErrorCount() int {
	return node.errorCount.Get()
}

func (node *Node) GetMaxErrorCount() int {
	return node.maxErrorCount.Get()
}

// TendFailures returns how many tends in a row failed to refresh the node.
func (node *Node) TendFailures() int {
	return node.failures.Get()
}

func (node *Node) ResetErrorRate() {
	node.resetErrorRate(node.cluster.clientPolicy.Load().MaxErrorRate)
}

func NewDynConfigForTest(config *dynconfig.Config) *DynConfig {
	return &DynConfig{
		config: config,
	}
}

func (host *Host) Equals(other *Host) bool {
	return host.equals(other)
}

func NewExpression(e any) *Expression {
	return newExpression(e)
}

// ExecuteSingleBatchOperate calls batchCommandOperate.executeSingle with
// the given records and offsets, bypassing the normal Execute condition.
func ExecuteSingleBatchOperate(client *Client, policy *BatchPolicy, records []BatchRecordIfc, offsets []int) Error {
	batch := &batchNode{offsets: offsets}
	cmd := newBatchCommandOperate(client, batch, policy, records)
	return cmd.executeSingle(client)
}

// ExecuteSingleBatchIndexGet calls batchIndexCommandGet.executeSingle with
// the given records and offsets, bypassing the normal Execute condition.
func ExecuteSingleBatchIndexGet(client *Client, policy *BatchPolicy, records []*BatchRead, offsets []int) Error {
	batch := &batchNode{offsets: offsets}
	cmd := newBatchIndexCommandGet(client, batch, policy, records, false)
	return cmd.executeSingle(client)
}

// ExecuteSingleBatchDelete calls batchCommandDelete.executeSingle with
// the given keys, records, and offsets, bypassing the normal Execute condition.
func ExecuteSingleBatchDelete(client *Client, policy *BatchPolicy, deletePolicy *BatchDeletePolicy, keys []*Key, records []*BatchRecord, offsets []int) Error {
	batch := &batchNode{offsets: offsets}
	cmd := newBatchCommandDelete(client, batch, policy, deletePolicy, keys, records, nil)
	return cmd.executeSingle(client)
}

// ExecuteSingleBatchUDF calls batchCommandUDF.executeSingle with
// the given keys, records, and offsets, bypassing the normal Execute condition.
func ExecuteSingleBatchUDF(client *Client, policy *BatchPolicy, udfPolicy *BatchUDFPolicy, keys []*Key, packageName, functionName string, args []Value, records []*BatchRecord, offsets []int) Error {
	batch := &batchNode{offsets: offsets}
	cmd := newBatchCommandUDF(client, batch, policy, udfPolicy, keys, packageName, functionName, args, records, nil)
	return cmd.executeSingle(client)
}

// RollRecords returns the batch records of the last Roll, so tests can assert
// the roll commands ran rather than inferring it from the commit status.
func (txr *TxnRoll) RollRecords() []*BatchRecord {
	return txr.rollRecords
}

// AlreadyCommitted reports whether the last mark-roll-forward was answered
// with MRT_COMMITTED.
func (txr *TxnRoll) AlreadyCommitted() bool {
	return txr.alreadyCommitted
}

// LastUpdateTimesForTest runs a Top-K statement on every node, as a Top-K
// query does, and returns each record's last-update time by digest. A time is
// 0 when the server sent none.
func (clnt *Client) LastUpdateTimesForTest(statement *Statement) (map[[20]byte]int64, Error) {
	policy := clnt.getUsableQueryPolicy(nil)
	tracker := newPartitionTrackerForNodes(&policy.MultiPolicy, clnt.cluster.GetNodes())
	nodePartitionsList, err := tracker.assignPartitionsToNodes(clnt.cluster, statement.Namespace)
	if err != nil {
		return nil, err
	}

	merger := newTopKMerger(statement)
	recordset := newRecordset(policy.RecordQueueSize, len(nodePartitionsList))
	for _, nodePartitions := range nodePartitionsList {
		cmd := newQueryPartitionCommand(policy, tracker, nodePartitions, statement, recordset)
		cmd.sendTopK = true
		cmd.topKMerger = merger
		if err := cmd.Execute(); err != nil {
			return nil, err
		}
	}

	times := make(map[[20]byte]int64, len(merger.byDigest))
	for digest, entry := range merger.byDigest {
		times[digest] = entry.lastUpdateTime
	}
	return times, nil
}

// QueryReplyWire builds a header-only query reply carrying resultCode and the
// INFO3_LAST and INFO3_PARTITION_DONE flags. The server overloads generation
// as the partition id on PARTITION_DONE replies.
func QueryReplyWire(resultCode types.ResultCode, last, partitionDone bool, partitionID uint32) []byte {
	info3 := byte(0)
	if last {
		info3 |= byte(_INFO3_LAST)
	}
	if partitionDone {
		info3 |= byte(_INFO3_PARTITION_DONE)
	}
	return []byte{
		0x02, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x16, // proto: version 2, type 3, size 22
		0x16,              // header length
		0x00, 0x00, info3, // info1..info3
		0x00, // unused
		byte(resultCode),
		byte(partitionID >> 24), byte(partitionID >> 16), byte(partitionID >> 8), byte(partitionID), // generation
		0x00, 0x00, 0x00, 0x00, // record ttl
		0x00, 0x00, 0x00, 0x00, // transaction ttl
		0x00, 0x00, // field count
		0x00, 0x00, // op count
	}
}

// ReplyOutcome is what a query or scan partition command did with replayed server replies.
type ReplyOutcome struct {
	Err              Error
	Records          int
	PartsUnavailable int
	PartitionRetry   bool
}

// ReplayQueryReplies feeds replies, in order, to a query partition command's
// parseResult over an in-memory connection and reports what it did with them.
// PartitionRetry is read for partitionID.
func ReplayQueryReplies(partitionID int, replies ...[]byte) ReplyOutcome {
	policy := NewQueryPolicy()
	_, tracker, nodeParts, recordset := replayFixtures(&policy.MultiPolicy)
	cmd := newQueryPartitionCommand(policy, tracker, nodeParts, NewStatement("test", "set"), recordset)
	return replayReplies(cmd, &cmd.baseMultiCommand, tracker, nodeParts, recordset, partitionID, replies)
}

// ReplayScanReplies is ReplayQueryReplies for a scan partition command.
func ReplayScanReplies(partitionID int, replies ...[]byte) ReplyOutcome {
	policy := NewScanPolicy()
	_, tracker, nodeParts, recordset := replayFixtures(&policy.MultiPolicy)
	cmd := newScanPartitionCommand(policy, tracker, nodeParts, "test", "set", nil, recordset)
	return replayReplies(cmd, &cmd.baseMultiCommand, tracker, nodeParts, recordset, partitionID, replies)
}

func replayFixtures(policy *MultiPolicy) (*Node, *partitionTracker, *nodePartitions, *Recordset) {
	node := &Node{cluster: &Cluster{}}
	node.active.Set(true)
	tracker := newPartitionTrackerForNodes(policy, []*Node{node})
	return node, tracker, newNodePartitions(node, 16), newRecordset(policy.RecordQueueSize, 1)
}

func replayReplies(cmd command, base *baseMultiCommand, tracker *partitionTracker, nodeParts *nodePartitions, recordset *Recordset, partitionID int, replies [][]byte) ReplyOutcome {
	var wire []byte
	for _, reply := range replies {
		wire = append(wire, reply...)
	}

	buf := buffPool.Get(DefaultBufferSize)
	defer buffPool.Put(buf)

	conn := &Connection{
		conn:           &bytesConn{buf: wire},
		limitReader:    &io.LimitedReader{R: nil, N: 0},
		dataBuffer:     buf,
		origDataBuffer: buf,
	}
	conn.limitReader.R = conn.conn
	base.conn = conn
	base.dataBuffer = buf

	err := base.parseResult(cmd, conn)

	return ReplyOutcome{
		Err:              err,
		Records:          len(recordset.records),
		PartsUnavailable: nodeParts.partsUnavailable,
		PartitionRetry:   tracker.partitions[partitionID].Retry,
	}
}

type logPrinter = interface {
	Printf(format string, v ...any)
}

// suiteLogSink is the client logger for the whole test run. It is installed
// before any client starts and never replaced, so tests capture log lines
// without writing the shared logger while clients read it.
type suiteLogSink struct {
	mu        sync.Mutex
	output    logPrinter
	recorders map[logPrinter]struct{}
}

var suiteLogs = &suiteLogSink{recorders: map[logPrinter]struct{}{}}

func init() {
	logger.Logger.SetLogger(suiteLogs)
	logger.Logger.SetLevel(logger.WARNING)
}

func (sink *suiteLogSink) Printf(format string, v ...any) {
	sink.mu.Lock()
	defer sink.mu.Unlock()
	for recorder := range sink.recorders {
		recorder.Printf(format, v...)
	}
	if sink.output != nil {
		sink.output.Printf(format, v...)
	}
}

// SetSuiteLogOutput prints every client log line to output.
func SetSuiteLogOutput(output logPrinter) {
	suiteLogs.mu.Lock()
	defer suiteLogs.mu.Unlock()
	suiteLogs.output = output
}

// CaptureClientLogs sends every client log line to recorder until stop is called.
func CaptureClientLogs(recorder logPrinter) (stop func()) {
	suiteLogs.mu.Lock()
	defer suiteLogs.mu.Unlock()
	suiteLogs.recorders[recorder] = struct{}{}
	return func() {
		suiteLogs.mu.Lock()
		defer suiteLogs.mu.Unlock()
		delete(suiteLogs.recorders, recorder)
	}
}

type warnLogCapture struct {
	mu   sync.Mutex
	msgs []string
}

func (capture *warnLogCapture) Printf(format string, v ...any) {
	capture.mu.Lock()
	defer capture.mu.Unlock()
	capture.msgs = append(capture.msgs, fmt.Sprintf(format, v...))
}

func (capture *warnLogCapture) snapshot() []string {
	capture.mu.Lock()
	defer capture.mu.Unlock()
	return append([]string(nil), capture.msgs...)
}

// linesNaming returns the captured lines that contain name, so lines logged by other clients still tending in the process are ignored.
func (capture *warnLogCapture) linesNaming(name string) []string {
	capture.mu.Lock()
	defer capture.mu.Unlock()
	var lines []string
	for _, msg := range capture.msgs {
		if strings.Contains(msg, name) {
			lines = append(lines, msg)
		}
	}
	return lines
}

// startLogCapture records client log lines until stop is called.
func startLogCapture() (capture *warnLogCapture, stop func()) {
	capture = &warnLogCapture{}
	return capture, CaptureClientLogs(capture)
}

// captureWarnLogs records client log lines until the current spec ends.
func captureWarnLogs() *warnLogCapture {
	capture, stop := startLogCapture()
	gg.DeferCleanup(stop)
	return capture
}
