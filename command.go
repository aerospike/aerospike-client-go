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
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"errors"
	"fmt"
	"iter"
	"time"

	"github.com/aerospike/aerospike-client-go/v8/logger"
	"github.com/aerospike/aerospike-client-go/v8/types"
	"github.com/aerospike/aerospike-client-go/v8/types/pool"

	ParticleType "github.com/aerospike/aerospike-client-go/v8/types/particle_type"
	Buffer "github.com/aerospike/aerospike-client-go/v8/utils/buffer"
)

const (
	// Flags commented out are not supported by cmd client.
	// Contains a read operation.
	_INFO1_READ int = (1 << 0)
	// Get all bins.
	_INFO1_GET_ALL int = (1 << 1)
	// Short query
	_INFO1_SHORT_QUERY int = (1 << 2)
	// Batch read or exists.
	_INFO1_BATCH int = (1 << 3)

	// Do not read the bins
	_INFO1_NOBINDATA int = (1 << 5)

	// Involve all replicas in read operation.
	_INFO1_READ_MODE_AP_ALL = (1 << 6)

	// Tell server to compress its response.
	_INFO1_COMPRESS_RESPONSE = (1 << 7)

	// Create or update record
	_INFO2_WRITE int = (1 << 0)
	// Fling a record into the belly of Moloch.
	_INFO2_DELETE int = (1 << 1)
	// Update if expected generation == old.
	_INFO2_GENERATION int = (1 << 2)
	// Update if new generation >= old, good for restore.
	_INFO2_GENERATION_GT int = (1 << 3)
	// command resulting in record deletion leaves tombstone (Enterprise only).
	_INFO2_DURABLE_DELETE int = (1 << 4)
	// Create only. Fail if record already exists.
	_INFO2_CREATE_ONLY int = (1 << 5)
	// Treat as long query, but relax read consistency.
	_INFO2_RELAX_AP_LONG_QUERY = (1 << 6)
	// Return a result for every operation.
	_INFO2_RESPOND_ALL_OPS int = (1 << 7)

	// This is the last of a multi-part message.
	_INFO3_LAST int = (1 << 0)
	// Commit to master only before declaring success.
	_INFO3_COMMIT_MASTER int = (1 << 1)
	// On send: Do not return partition done in scan/query.
	// On receive: Specified partition is done in scan/query.
	_INFO3_PARTITION_DONE int = (1 << 2)
	// Update only. Merge bins.
	_INFO3_UPDATE_ONLY int = (1 << 3)

	// Create or completely replace record.
	_INFO3_CREATE_OR_REPLACE int = (1 << 4)
	// Completely replace existing record only.
	_INFO3_REPLACE_ONLY int = (1 << 5)
	// See Below
	_INFO3_SC_READ_TYPE int = (1 << 6)
	// See Below
	_INFO3_SC_READ_RELAX int = (1 << 7)

	// Send Transaction version to the server to be verified.
	_INFO4_MRT_VERIFY_READ = (1 << 0)
	// Roll forward Transaction.
	_INFO4_MRT_ROLL_FORWARD = (1 << 1)
	// Roll back Transaction.
	_INFO4_MRT_ROLL_BACK = (1 << 2)
	// Must be able to lock record in transaction.
	_INFO4_MRT_ON_LOCKING_ONLY = (1 << 4)
	// info4 bits 5-6: error detail verbosity level.
	_INFO4_ERROR_VERBOSITY_SHIFT = 5
	_INFO4_ERROR_VERBOSITY_MASK  = 0x60

	// Interpret SC_READ bits in info3.
	//
	// RELAX   TYPE
	//	                strict
	//	                ------
	//   0      0     sequential (default)
	//   0      1     linearize
	//
	//	                relaxed
	//	                -------
	//   1      0     allow replica
	//   1      1     allow unavailable

	_STATE_READ_AUTH_HEADER uint8 = 1
	_STATE_READ_HEADER      uint8 = 2
	_STATE_READ_DETAIL      uint8 = 3
	_STATE_COMPLETE         uint8 = 4

	_BATCH_MSG_READ   uint8 = 0x0
	_BATCH_MSG_REPEAT uint8 = 0x1
	_BATCH_MSG_INFO   uint8 = 0x2
	_BATCH_MSG_GEN    uint8 = 0x4
	_BATCH_MSG_TTL    uint8 = 0x8
	_BATCH_MSG_INFO4  uint8 = 0x10

	_MSG_TOTAL_HEADER_SIZE     uint8 = 30
	_FIELD_HEADER_SIZE         uint8 = 5
	_OPERATION_HEADER_SIZE     uint8 = 8
	_MSG_REMAINING_HEADER_SIZE uint8 = 22
	_COMPRESS_THRESHOLD        int   = 128
	_CL_MSG_VERSION            int64 = 2
	_AS_MSG_TYPE               int64 = 3
	_AS_MSG_TYPE_COMPRESSED    int64 = 4
)

type commandType int

const (
	ttNone commandType = iota
	ttGet
	ttGetHeader
	ttExists
	ttPut
	ttDelete
	ttOperate
	ttQuery
	ttScan
	ttUDF
	ttBatchRead
	ttBatchWrite
	ttMaxCommandTypes // Automatically gets the count of command types via iota
)

// bufferPool is the subset of the shared buffer pool used by commands.
type bufferPool interface {
	Get(sz int) []byte
	Put(buf []byte)
}

var (
	buffPool = pool.NewTieredBufferPool(MinBufferSize, PoolCutOffBufferSize)
)

// Return string representation of command type.
func (ct commandType) String() string {
	switch ct {
	case ttNone:
		return "None"
	case ttGet:
		return "Get"
	case ttGetHeader:
		return "GetHeader"
	case ttExists:
		return "Exists"
	case ttPut:
		return "Put"
	case ttDelete:
		return "Delete"
	case ttOperate:
		return "Operate"
	case ttQuery:
		return "Query"
	case ttScan:
		return "Scan"
	case ttUDF:
		return "UDF"
	case ttBatchRead:
		return "BatchRead"
	case ttBatchWrite:
		return "BatchWrite"
	default:
		return fmt.Sprintf("commandType(%d)", int(ct))
	}
}

// command interface describes all commands available
type command interface {
	getPolicy(ifc command) Policy

	writeBuffer(ifc command) Error
	getNode(ifc command) (*Node, Error)
	getConnection(policy Policy) (*Connection, Error)
	putConnection(conn *Connection)
	parseResult(ifc command, conn *Connection) Error
	parseRecordResults(ifc command, receiveSize int) (bool, Error)
	prepareRetry(ifc command, isTimeout bool) bool

	commandType() commandType

	isRead() bool
	onInDoubt()

	execute(ifc command) Error
	executeIter(ifc command, iter int) Error
	executeAt(ifc command, policy *BasePolicy, deadline time.Time, iterations int) Error

	canPutConnBack() bool

	getNamespaces() iter.Seq2[string, uint64]
	getNamespace() *string

	salvageConn(timeoutDelay time.Duration, conn *Connection, node *Node)

	// Executes the command
	Execute() Error
}

// Holds data buffer for the command
type baseCommand struct {
	bufferEx

	// pool is for testing purposes only: when non-nil it replaces the shared
	// buffer pool so tests can observe the buffers a command borrows and
	// returns. Production code leaves it nil.
	pool bufferPool

	txn     *Txn
	version *uint64

	node *Node
	conn *Connection

	// dataBufferCompress is not a second buffer; it is just a pointer to
	// the beginning of the dataBuffer.
	// To avoid allocating multiple buffers before compression, the dataBuffer
	// will be referencing to a padded buffer. After the command is written to
	// the buffer, this padding will be used to compress the command in-place,
	// and then the compressed proto header will be written.
	dataBufferCompress []byte
	// oneShot determines if streaming commands like query, scan or queryAggregate
	// are not retried if they error out mid-parsing
	oneShot bool

	// will determine if the buffer will be compressed
	// before being sent to the server
	compressed bool

	commandSentCounter int
	commandWasSent     bool

	receiveSize int64

	// cluster is set at command construction when known (single-key path).
	// Used for cheap metrics gating without calling getNode on the hot path.
	cluster *Cluster

	// metricsSampled is the one sampler decision for this user API call / sub-batch RPC.
	// Drawn once before the retry loop when metrics are enabled.
	metricsSampled    bool
	metricsSampledSet bool
	// attemptFailures counts the failed attempts recordAttemptFailure has
	// recorded for this command.
	attemptFailures int
	usageBackground bool
	// usageObjectMapping marks a GetObject / PutObject call for feature.object_mapping.*.
	usageObjectMapping objectMappingUsage
	// usageSkip suppresses feature.api.* for non data-plane commands (txn commit/abort
	// internals). Connect/info/admin/UDF-register/index/truncate never reach executeAt.
	usageSkip bool
	// metricsParentCall means a coordinator (e.g. batchExecute / queryPartitions)
	// already owns command.count / cluster.latency / feature.* for this user API
	// call. This command still records namespace-scoped RPC latency when sampled.
	metricsParentCall bool
	// rpcStart is the start of this logical RPC / sub-batch.
	// Set once before the first wire attempt; includes this command's own retries.
	// Namespace latency uses this; cluster latency uses call-entry transStart.
	rpcStart time.Time
	// attemptBytes{In,Out} accumulate on the current attempt and are committed to
	// namespace.bytes_* only on RPC success.
	attemptBytesOut int64
	attemptBytesIn  int64
	// splitRows is set on a sampled multi-key command, whose encoder and
	// parser then record each row's bytes in nsBytes.
	splitRows bool
	nsBytes   nsByteSplit
}

//--------------------------------------------------
// Multi-record Transactions
//--------------------------------------------------

func canRepeat(key *Key, record, prev BatchRecordIfc, ver, verPrev *uint64) bool {
	// Avoid relatively expensive full equality checks for performance reasons.
	// Use reference equality only in hope that common namespaces/bin names are set from
	// fixed variables.  It's fine if equality not determined correctly because it just
	// results in more space used. The batch will still be correct.
	// Same goes for ver reference equality check.
	// sendKey is gated by the caller (!sendKey && canRepeat) so reads keep repeat in a write batch.
	return verPrev == ver && prev != nil && prev.key().namespace == key.namespace &&
		prev.key().setName == key.setName && record == prev
}

func canRepeatAttr(attr *batchAttr, key, keyPrev *Key, ver, verPrev *uint64) bool {
	return !attr.sendKey && verPrev == ver && keyPrev != nil && keyPrev.namespace == key.namespace &&
		keyPrev.setName == key.setName
}

func canRepeatKeys(key *Key, keyPrev *Key, ver, verPrev *uint64) bool {
	if ver == nil || verPrev == nil {
		return false
	}
	return *verPrev == *ver && keyPrev != nil && keyPrev.namespace == key.namespace &&
		keyPrev.setName == key.setName
}

func (cmd *baseCommand) setTxnAddKeys(policy *WritePolicy, key *Key, args operateArgs) Error {
	cmd.begin()
	fieldCount := cmd.estimateRawKeySize(key)

	if size, err := args.size(); err != nil {
		return err
	} else {
		cmd.dataOffset += size
	}

	if err := cmd.sizeBuffer(policy.compress()); err != nil {
		return err
	}

	cmd.dataOffset = 8
	cmd.WriteByte(_MSG_REMAINING_HEADER_SIZE)
	cmd.WriteByte(byte(args.readAttr))
	cmd.WriteByte(byte(args.writeAttr))
	cmd.WriteByte(0)
	cmd.WriteByte(0)
	cmd.WriteByte(0)
	cmd.WriteInt32(0)
	cmd.WriteUint32(policy.Expiration)
	cmd.WriteInt32(0)
	cmd.WriteInt16(int16(fieldCount))
	cmd.WriteInt16(int16(len(args.operations)))
	cmd.dataOffset = int(_MSG_TOTAL_HEADER_SIZE)

	if err := cmd.writeKey(key); err != nil {
		return err
	}

	for _, operation := range args.operations {
		if err := cmd.writeOperationForOperation(operation); err != nil {
			return err
		}
	}
	cmd.end()
	cmd.markCompressed(policy)
	return nil
}

func (cmd *baseCommand) setTxnVerify(policy *BasePolicy, key *Key, ver uint64) Error {
	cmd.begin()
	fieldCount := cmd.estimateRawKeySize(key)

	// Version field.
	cmd.dataOffset += int(7 + _FIELD_HEADER_SIZE)
	fieldCount++

	if err := cmd.sizeBuffer(policy.compress()); err != nil {
		return err
	}

	cmd.dataOffset = 8
	cmd.WriteByte(_MSG_REMAINING_HEADER_SIZE)
	cmd.WriteByte(byte((_INFO1_READ | _INFO1_NOBINDATA)))
	cmd.WriteByte(byte(0))
	cmd.WriteByte(byte(_INFO3_SC_READ_TYPE))
	cmd.WriteByte(byte(_INFO4_MRT_VERIFY_READ))
	cmd.WriteByte(0)
	cmd.WriteInt32(0)
	cmd.WriteInt32(0)
	cmd.WriteInt32(0)
	cmd.WriteInt16(int16(fieldCount))
	cmd.WriteInt16(0)
	cmd.dataOffset = int(_MSG_TOTAL_HEADER_SIZE)

	if err := cmd.writeKey(key); err != nil {
		return err
	}

	if err := cmd.writeFieldVersion(ver); err != nil {
		return err
	}
	cmd.end()
	return nil
}

func (cmd *baseCommand) setBatchTxnVerifyForBatchNode(
	policy *BatchPolicy,
	keys []*Key,
	versions []*uint64,
	batch *batchNode,
) Error {
	offsets := newBatchOffsetsNative(batch)
	return cmd.setBatchTxnVerifyForOffsets(policy, keys, versions, offsets)
}

func (cmd *baseCommand) setBatchTxnVerifyForOffsets(
	policy *BatchPolicy,
	keys []*Key,
	versions []*uint64,
	offsets BatchOffsets,
) Error {
	// Estimate buffer size.
	cmd.begin()

	// Batch field
	cmd.dataOffset += int(_FIELD_HEADER_SIZE + 5)

	var keyPrev *Key
	var verPrev *uint64

	max := offsets.size()
	for i := 0; i < max; i++ {
		offset := offsets.get(i)
		key := keys[offset]
		ver := versions[offset]

		cmd.dataOffset += len(key.digest) + 4

		if canRepeatKeys(key, keyPrev, ver, verPrev) {
			// Can set repeat previous namespace/bin names to save space.
			cmd.dataOffset++
		} else {
			// Write full header and namespace/set/bin names.
			cmd.dataOffset += 9 // header(4) + info4(1) + fieldCount(2) + opCount(2) = 9
			cmd.dataOffset += len(key.namespace) + int(_FIELD_HEADER_SIZE)
			cmd.dataOffset += len(key.setName) + int(_FIELD_HEADER_SIZE)

			if ver != nil {
				cmd.dataOffset += 7 + int(_FIELD_HEADER_SIZE)
			}
			keyPrev = key
			verPrev = ver
		}
	}

	if err := cmd.sizeBuffer(policy.compress()); err != nil {
		return err
	}

	cmd.writeBatchHeader(policy, 1)

	fieldSizeOffset := cmd.dataOffset
	// Need to update size at end
	cmd.writeFieldHeader(0, BATCH_INDEX)

	cmd.WriteInt32(int32(max))
	cmd.WriteByte(cmd.getBatchFlags(policy))
	keyPrev = nil
	verPrev = nil

	for i := 0; i < max; i++ {
		offset := offsets.get(i)
		key := keys[offset]
		ver := versions[offset]

		cmd.WriteInt32(int32(offset))

		digest := key.digest
		copy(cmd.dataBuffer[cmd.dataOffset:], digest[:])
		cmd.dataOffset += len(digest)

		if canRepeatKeys(key, keyPrev, ver, verPrev) {
			// Can set repeat previous namespace/bin names to save space.
			cmd.WriteByte(_BATCH_MSG_REPEAT)
		} else {
			// Write full message.
			cmd.WriteByte(byte(_BATCH_MSG_INFO | _BATCH_MSG_INFO4))
			cmd.WriteByte(byte(_INFO1_READ | _INFO1_NOBINDATA))
			cmd.WriteByte(byte(0))
			cmd.WriteByte(byte(_INFO3_SC_READ_TYPE))
			cmd.WriteByte(byte(_INFO4_MRT_VERIFY_READ))

			fieldCount := 0

			if ver != nil {
				fieldCount++
			}

			if err := cmd.writeBatchFields(key, fieldCount, 0); err != nil {
				return err
			}

			if ver != nil {
				if err := cmd.writeFieldVersion(*ver); err != nil {
					return err
				}
			}

			keyPrev = key
			verPrev = ver
		}
	}

	// Write real field size.
	cmd.WriteUint32At(uint32(cmd.dataOffset-int(_MSG_TOTAL_HEADER_SIZE)-4), fieldSizeOffset)
	cmd.end()
	cmd.markCompressed(policy)
	return nil
}

func (cmd *baseCommand) setTxnMarkRollForward(key *Key) Error {
	bin := NewBin("fwd", true)

	cmd.begin()
	fieldCount := cmd.estimateRawKeySize(key)
	cmd.estimateOperationSizeForBin(bin)
	cmd.writeTxnMonitor(key, 0, _INFO2_WRITE, fieldCount, 1)
	cmd.writeOperationForBin(bin, _WRITE)
	cmd.end()
	return nil
}

func (cmd *baseCommand) setTxnRoll(key *Key, txn *Txn, txnAttr int) Error {
	cmd.begin()
	fieldCount := cmd.estimateRawKeySize(key)

	fieldCount += cmd.sizeTxn(key, txn, false)

	if err := cmd.sizeBuffer(false); err != nil {
		return err
	}

	cmd.dataOffset = 8
	cmd.WriteByte(_MSG_REMAINING_HEADER_SIZE)
	cmd.WriteByte(byte(0))
	cmd.WriteByte(byte(_INFO2_WRITE | _INFO2_DURABLE_DELETE))
	cmd.WriteByte(byte(0))
	cmd.WriteByte(byte(txnAttr))
	cmd.WriteByte(0)
	cmd.WriteInt32(0)
	cmd.WriteInt32(0)
	cmd.WriteInt32(0)
	cmd.WriteInt16(int16(fieldCount))
	cmd.WriteInt16(0)
	cmd.dataOffset = int(_MSG_TOTAL_HEADER_SIZE)

	if err := cmd.writeKey(key); err != nil {
		return err
	}

	cmd.writeTxn(txn, false)
	cmd.end()
	return nil
}

func (cmd *baseCommand) setBatchTxnRoll(
	policy *BatchPolicy,
	txn *Txn,
	keys []*Key,
	batch *batchNode,
	attr *batchAttr,
) Error {
	offsets := newBatchOffsetsNative(batch)
	return cmd.setBatchTxnRollForOffsets(policy, txn, keys, attr, offsets)
}

func (cmd *baseCommand) setBatchTxnRollForOffsets(
	policy *BatchPolicy,
	txn *Txn,
	keys []*Key,
	attr *batchAttr,
	offsets BatchOffsets,
) Error {
	// Estimate buffer size.
	cmd.begin()
	fieldCount := 1
	max := offsets.size()
	versions := make([]*uint64, max)

	for i := 0; i < max; i++ {
		offset := offsets.get(i)
		versions[i] = txn.GetReadVersion(keys[offset])
	}

	// Batch field
	cmd.dataOffset += int(_FIELD_HEADER_SIZE + 5)

	var keyPrev *Key
	var verPrev *uint64

	for i := 0; i < max; i++ {
		offset := offsets.get(i)
		key := keys[offset]
		ver := versions[i]

		cmd.dataOffset += len(key.digest) + 4

		if canRepeatKeys(key, keyPrev, ver, verPrev) {
			// Can set repeat previous namespace/bin names to save space.
			cmd.dataOffset++
		} else {
			// Write full header and namespace/set/bin names.
			cmd.dataOffset += 12 // header(4) + ttl(4) + fieldCount(2) + opCount(2) = 12
			cmd.dataOffset += len(key.namespace) + int(_FIELD_HEADER_SIZE)
			cmd.dataOffset += len(key.setName) + int(_FIELD_HEADER_SIZE)
			cmd.sizeTxnBatch(txn, ver, attr.hasWrite)
			cmd.dataOffset += 2 // gen(2) = 2
			keyPrev = key
			verPrev = ver
		}
	}

	if err := cmd.sizeBuffer(policy.compress()); err != nil {
		return err
	}

	cmd.writeBatchHeader(policy, fieldCount)

	fieldSizeOffset := cmd.dataOffset
	cmd.writeFieldHeader(0, BATCH_INDEX) // Need to update size at end

	cmd.WriteInt32(int32(max))
	cmd.WriteByte(cmd.getBatchFlags(policy))
	keyPrev = nil
	verPrev = nil

	for i := 0; i < max; i++ {
		offset := offsets.get(i)
		key := keys[offset]
		ver := versions[i]

		cmd.WriteInt32(int32(offset))

		digest := key.digest
		copy(cmd.dataBuffer[cmd.dataOffset:], digest[:])
		cmd.dataOffset += len(digest)

		if canRepeatKeys(key, keyPrev, ver, verPrev) {
			// Can set repeat previous namespace/bin names to save space.
			cmd.WriteByte(_BATCH_MSG_REPEAT)
		} else {
			// Write full message.
			cmd.writeBatchWrite(key, txn, ver, attr, nil, 0, 0)
			keyPrev = key
			verPrev = ver
		}
	}

	// Write real field size.
	cmd.WriteUint32At(uint32(cmd.dataOffset-int(_MSG_TOTAL_HEADER_SIZE)-4), fieldSizeOffset)
	cmd.end()
	cmd.markCompressed(policy)
	return nil
}

func (cmd *baseCommand) setTxnClose(txn *Txn, key *Key) Error {
	cmd.begin()
	fieldCount := cmd.estimateRawKeySize(key)
	if err := cmd.writeTxnMonitor(key, 0, _INFO2_WRITE|_INFO2_DELETE|_INFO2_DURABLE_DELETE, fieldCount, 0); err != nil {
		return err
	}
	cmd.end()
	return nil
}

func (cmd *baseCommand) writeTxnMonitor(key *Key, readAttr, writeAttr, fieldCount, opCount int) Error {
	if err := cmd.sizeBuffer(false); err != nil {
		return err
	}
	cmd.dataOffset = 8
	cmd.WriteByte(_MSG_REMAINING_HEADER_SIZE)
	cmd.WriteByte(byte(readAttr))
	cmd.WriteByte(byte(writeAttr))
	cmd.WriteByte(0)
	cmd.WriteByte(0)
	cmd.WriteByte(0)
	cmd.WriteInt32(0)
	cmd.WriteInt32(0)
	cmd.WriteInt32(0)
	cmd.WriteInt16(int16(fieldCount))
	cmd.WriteInt16(int16(opCount))
	cmd.dataOffset = int(_MSG_TOTAL_HEADER_SIZE)

	return cmd.writeKey(key)
}

func (cmd *baseCommand) sizeTxn(key *Key, txn *Txn, hasWrite bool) int {
	fieldCount := 0

	if txn != nil {
		cmd.dataOffset += 8 + int(_FIELD_HEADER_SIZE)
		fieldCount++

		cmd.version = txn.GetReadVersion(key)

		if cmd.version != nil {
			cmd.dataOffset += 7 + int(_FIELD_HEADER_SIZE)
			fieldCount++
		}

		if hasWrite && txn.deadline != 0 {
			cmd.dataOffset += 4 + int(_FIELD_HEADER_SIZE)
			fieldCount++
		}
	}
	return fieldCount
}

func (cmd *baseCommand) sizeTxnBatch(txn *Txn, ver *uint64, hasWrite bool) {
	if txn != nil {
		cmd.dataOffset++ // Add info4 byte for Transaction.
		cmd.dataOffset += int(8 + _FIELD_HEADER_SIZE)

		if ver != nil {
			cmd.dataOffset += int(7 + _FIELD_HEADER_SIZE)
		}

		if hasWrite && txn.deadline != 0 {
			cmd.dataOffset += int(4 + _FIELD_HEADER_SIZE)
		}
	}
}

// sizeBatchErrorVerbosity accounts for the per-row info4 byte that carries the
// error-detail verbosity opt-in on non-transaction batches. On transactions the
// info4 byte is already sized by sizeTxnBatch, so this adds nothing.
func (cmd *baseCommand) sizeBatchErrorVerbosity(txn *Txn, errBits int) {
	if txn == nil && errBits != 0 {
		cmd.dataOffset++
	}
}

func (cmd *baseCommand) writeTxn(txn *Txn, sendDeadline bool) {
	if txn != nil {
		cmd.writeFieldLE64(txn.Id(), MRT_ID)

		if cmd.version != nil {
			cmd.writeFieldVersion(*cmd.version)
		}

		if sendDeadline && txn.deadline != 0 {
			cmd.writeFieldLE32(txn.deadline, MRT_DEADLINE)
		}
	}
}

//-------------------------------------------
// Normal commands
//-------------------------------------------

// Writes the command for write operations
func (cmd *baseCommand) setWrite(policy *WritePolicy, operation OperationType, key *Key, bins []*Bin, binMap BinMap) Error {
	cmd.begin()
	fieldCount, err := cmd.estimateKeySize(policy.GetBasePolicy(), key, true)
	if err != nil {
		return err
	}

	predSize := 0
	if policy.FilterExpression != nil {
		predSize, err = cmd.estimateExpressionSize(policy.FilterExpression)
		if err != nil {
			return err
		}
		if predSize > 0 {
			fieldCount++
		}
	}

	if binMap == nil {
		for i := range bins {
			if err := cmd.estimateOperationSizeForBin(bins[i]); err != nil {
				return err
			}
		}
	} else {
		for name, value := range binMap {
			if err := cmd.estimateOperationSizeForBinNameAndValue(name, value); err != nil {
				return err
			}
		}
	}

	if err := cmd.sizeBuffer(policy.compress()); err != nil {
		return err
	}

	if binMap == nil {
		cmd.writeHeaderWrite(policy, _INFO2_WRITE, fieldCount, len(bins))
	} else {
		cmd.writeHeaderWrite(policy, _INFO2_WRITE, fieldCount, len(binMap))
	}

	if err := cmd.writeKeyWithPolicy(&policy.BasePolicy, key, true); err != nil {
		return err
	}

	if policy.FilterExpression != nil {
		if err := cmd.writeFilterExpression(policy.FilterExpression, predSize); err != nil {
			return err
		}
	}

	if binMap == nil {
		for i := range bins {
			if err := cmd.writeOperationForBin(bins[i], operation); err != nil {
				return err
			}
		}
	} else {
		for name, value := range binMap {
			if err := cmd.writeOperationForBinNameAndValue(name, value, operation); err != nil {
				return err
			}
		}
	}

	cmd.end()
	cmd.markCompressed(policy)

	return nil
}

// Writes the command for delete operations
func (cmd *baseCommand) setDelete(policy *WritePolicy, key *Key) (err Error) {
	cmd.begin()
	fieldCount, err := cmd.estimateKeySize(&policy.BasePolicy, key, true)
	if err != nil {
		return err
	}

	predSize := 0
	if policy.FilterExpression != nil {
		predSize, err = cmd.estimateExpressionSize(policy.FilterExpression)
		if err != nil {
			return err
		}
		if predSize > 0 {
			fieldCount++
		}
	}

	if err := cmd.sizeBuffer(policy.compress()); err != nil {
		return err
	}
	cmd.writeHeaderWrite(policy, _INFO2_WRITE|_INFO2_DELETE, fieldCount, 0)
	if err := cmd.writeKeyWithPolicy(&policy.BasePolicy, key, true); err != nil {
		return err
	}

	if policy.FilterExpression != nil {
		if err := cmd.writeFilterExpression(policy.FilterExpression, predSize); err != nil {
			return err
		}
	}
	cmd.end()
	cmd.markCompressed(policy)

	return nil

}

// Writes the command for touch operations
func (cmd *baseCommand) setTouch(policy *WritePolicy, key *Key) Error {
	cmd.begin()
	fieldCount, err := cmd.estimateKeySize(&policy.BasePolicy, key, true)
	if err != nil {
		return err
	}

	predSize := 0
	if policy.FilterExpression != nil {
		predSize, err = cmd.estimateExpressionSize(policy.FilterExpression)
		if err != nil {
			return err
		}
		if predSize > 0 {
			fieldCount++
		}
	}

	cmd.estimateOperationSize()
	if err := cmd.sizeBuffer(false); err != nil {
		return err
	}
	cmd.writeHeaderWrite(policy, _INFO2_WRITE, fieldCount, 1)
	if err := cmd.writeKeyWithPolicy(&policy.BasePolicy, key, true); err != nil {
		return err
	}
	if policy.FilterExpression != nil {
		if err := cmd.writeFilterExpression(policy.FilterExpression, predSize); err != nil {
			return err
		}
	}
	cmd.writeOperationForOperationType(_TOUCH)
	cmd.end()
	return nil

}

// Writes the command for exist operations
func (cmd *baseCommand) setExists(policy *BasePolicy, key *Key) (err Error) {
	cmd.begin()
	fieldCount, err := cmd.estimateKeySize(policy, key, false)
	if err != nil {
		return err
	}

	predSize := 0
	if policy.FilterExpression != nil {
		predSize, err = cmd.estimateExpressionSize(policy.FilterExpression)
		if err != nil {
			return err
		}
		if predSize > 0 {
			fieldCount++
		}
	}

	if err := cmd.sizeBuffer(false); err != nil {
		return err
	}
	cmd.writeHeaderReadHeader(policy, _INFO1_READ|_INFO1_NOBINDATA, fieldCount, 0)
	if err := cmd.writeKeyWithPolicy(policy, key, false); err != nil {
		return err
	}
	if policy.FilterExpression != nil {
		if err := cmd.writeFilterExpression(policy.FilterExpression, predSize); err != nil {
			return err
		}
	}
	cmd.end()
	return nil

}

// Writes the command for get operations (all bins)
func (cmd *baseCommand) setReadForKeyOnly(policy *BasePolicy, key *Key) (err Error) {
	cmd.begin()
	fieldCount, err := cmd.estimateKeySize(policy, key, false)
	if err != nil {
		return err
	}
	predSize := 0
	if policy.FilterExpression != nil {
		predSize, err = cmd.estimateExpressionSize(policy.FilterExpression)
		if err != nil {
			return err
		}
		if predSize > 0 {
			fieldCount++
		}
	}
	if err := cmd.sizeBuffer(policy.compress()); err != nil {
		return err
	}

	cmd.writeHeaderRead(policy, _INFO1_READ|_INFO1_GET_ALL, 0, 0, fieldCount, 0)
	if err := cmd.writeKeyWithPolicy(policy, key, false); err != nil {
		return err
	}
	if policy.FilterExpression != nil {
		if err := cmd.writeFilterExpression(policy.FilterExpression, predSize); err != nil {
			return err
		}
	}
	cmd.end()
	cmd.markCompressed(policy)

	return nil

}

// Writes the command for get operations (specified bins)
func (cmd *baseCommand) setRead(policy *BasePolicy, key *Key, binNames []string) (err Error) {
	if len(binNames) > 0 {
		cmd.begin()
		fieldCount, err := cmd.estimateKeySize(policy, key, false)
		if err != nil {
			return err
		}

		predSize := 0
		if policy.FilterExpression != nil {
			predSize, err = cmd.estimateExpressionSize(policy.FilterExpression)
			if err != nil {
				return err
			}
			if predSize > 0 {
				fieldCount++
			}
		}

		for i := range binNames {
			cmd.estimateOperationSizeForBinName(binNames[i])
		}
		if err := cmd.sizeBuffer(policy.compress()); err != nil {
			return err
		}

		attr := _INFO1_READ
		if len(binNames) == 0 {
			attr |= _INFO1_GET_ALL
		}
		cmd.writeHeaderRead(policy, attr, 0, 0, fieldCount, len(binNames))

		if err := cmd.writeKeyWithPolicy(policy, key, false); err != nil {
			return err
		}

		if policy.FilterExpression != nil {
			if err := cmd.writeFilterExpression(policy.FilterExpression, predSize); err != nil {
				return err
			}
		}

		for i := range binNames {
			if err := cmd.writeOperationForBinName(binNames[i], _READ); err != nil {
				return err
			}
		}
		cmd.end()
		cmd.markCompressed(policy)
		return nil
	}
	return cmd.setReadForKeyOnly(policy, key)
}

// Writes the command for getting metadata operations
func (cmd *baseCommand) setReadHeader(policy *BasePolicy, key *Key) (err Error) {
	cmd.begin()
	fieldCount := cmd.estimateRawKeySize(key)

	predSize := 0
	if policy.FilterExpression != nil {
		predSize, err = cmd.estimateExpressionSize(policy.FilterExpression)
		if err != nil {
			return err
		}
		if predSize > 0 {
			fieldCount++
		}
	}

	if err := cmd.sizeBuffer(policy.compress()); err != nil {
		return err
	}

	cmd.writeHeaderReadHeader(policy, _INFO1_READ|_INFO1_NOBINDATA, fieldCount, 0)
	if err := cmd.writeKeyWithPolicy(policy, key, false); err != nil {
		return err
	}
	if policy.FilterExpression != nil {
		if err := cmd.writeFilterExpression(policy.FilterExpression, predSize); err != nil {
			return err
		}
	}
	cmd.end()
	cmd.markCompressed(policy)

	return nil

}

// Implements different command operations
func (cmd *baseCommand) setOperate(policy *WritePolicy, key *Key, args *operateArgs) Error {
	if len(args.operations) == 0 {
		return newError(types.PARAMETER_ERROR, "No operations were passed.")
	}

	cmd.begin()
	fieldCount := 0

	for i := range args.operations {
		if err := cmd.estimateOperationSizeForOperation(args.operations[i], false); err != nil {
			return err
		}
	}

	ksz, err := cmd.estimateKeySize(&policy.BasePolicy, key, args.hasWrite)
	if err != nil {
		return err
	}
	fieldCount += ksz

	predSize := 0
	if policy.FilterExpression != nil {
		predSize, err = cmd.estimateExpressionSize(policy.FilterExpression)
		if err != nil {
			return err
		}
		if predSize > 0 {
			fieldCount++
		}
	}

	if err := cmd.sizeBuffer(policy.compress()); err != nil {
		return err
	}

	cmd.writeHeaderReadWrite(policy, args, fieldCount)

	if err := cmd.writeKeyWithPolicy(&policy.BasePolicy, key, args.hasWrite); err != nil {
		return err
	}

	if policy.FilterExpression != nil {
		if err := cmd.writeFilterExpression(policy.FilterExpression, predSize); err != nil {
			return err
		}
	}

	for _, operation := range args.operations {
		if err := cmd.writeOperationForOperation(operation); err != nil {
			return err
		}
	}

	cmd.end()
	cmd.markCompressed(policy)

	return nil
}

func (cmd *baseCommand) setUdf(policy *WritePolicy, key *Key, packageName string, functionName string, args *ValueArray) Error {
	cmd.begin()
	fieldCount, err := cmd.estimateKeySize(&policy.BasePolicy, key, true)
	if err != nil {
		return err
	}

	predSize := 0
	if policy.FilterExpression != nil {
		predSize, err = cmd.estimateExpressionSize(policy.FilterExpression)
		if err != nil {
			return err
		}
		if predSize > 0 {
			fieldCount++
		}
	}

	fc, err := cmd.estimateUdfSize(packageName, functionName, args)
	if err != nil {
		return err
	}
	fieldCount += fc

	if err := cmd.sizeBuffer(policy.compress()); err != nil {
		return err
	}

	cmd.writeHeaderWrite(policy, _INFO2_WRITE, fieldCount, 0)
	if err := cmd.writeKeyWithPolicy(&policy.BasePolicy, key, true); err != nil {
		return err
	}
	if policy.FilterExpression != nil {
		if err := cmd.writeFilterExpression(policy.FilterExpression, predSize); err != nil {
			return err
		}
	}
	cmd.writeFieldString(packageName, UDF_PACKAGE_NAME)
	cmd.writeFieldString(functionName, UDF_FUNCTION)
	if err := cmd.writeUdfArgs(args); err != nil {
		return err
	}
	cmd.end()
	cmd.markCompressed(policy)

	return nil
}

func (cmd *baseCommand) setBatchOperateIfc(
	client *Client,
	policy *BatchPolicy,
	records []BatchRecordIfc,
	batch *batchNode,
) (*batchAttr, Error) {
	offsets := newBatchOffsetsNative(batch)
	return cmd.setBatchOperateIfcOffsets(client, policy, records, offsets)
}

func (cmd *baseCommand) setBatchOperateIfcOffsets(
	client *Client,
	policy *BatchPolicy,
	records []BatchRecordIfc,
	offsets BatchOffsets,
) (*batchAttr, Error) {
	max := offsets.size()
	txn := policy.Txn
	errBits := batchErrorVerbosityBits(policy)
	var versions []*uint64

	// Estimate buffer size
	cmd.begin()

	if txn != nil {
		versions = make([]*uint64, max)

		for i := 0; i < max; i++ {
			offset := offsets.get(i)
			record := records[offset]
			versions[i] = txn.GetReadVersion(record.key())
		}
	}

	fieldCount := 1
	predSize := 0
	if policy.FilterExpression != nil {
		var err Error
		predSize, err = cmd.estimateExpressionSize(policy.FilterExpression)
		if err != nil {
			return nil, err
		}
		if predSize > 0 {
			fieldCount++
		}
	}
	cmd.dataOffset += predSize

	cmd.dataOffset += int(_FIELD_HEADER_SIZE) + 5

	var prev BatchRecordIfc
	var verPrev *uint64
	for i := 0; i < max; i++ {
		record := records[offsets.get(i)]
		key := record.key()

		var ver *uint64
		if len(versions) > 0 {
			ver = versions[i]
		}

		cmd.dataOffset += len(key.digest) + 4

		sendKey := record.resolveSendKey(&policy.BasePolicy, client)
		// Try reference equality in hope that namespace/set for all keys is set from fixed variables.
		// if !sendKey && prev != nil && prev.key().namespace == key.namespace && (prev.key().setName == key.setName) && record.equals(prev) {
		if !sendKey && canRepeat(key, record, prev, ver, verPrev) {
			// Can set repeat previous namespace/bin names to save space.
			cmd.dataOffset++
		} else {
			// Must write full header and namespace/set/bin names.
			cmd.dataOffset += 12 // header(4) + ttl(4) + fieldCount(2) + opCount(2) = 12
			cmd.dataOffset += len(key.namespace) + int(_FIELD_HEADER_SIZE)
			cmd.dataOffset += len(key.setName) + int(_FIELD_HEADER_SIZE)
			cmd.sizeTxnBatch(txn, ver, record.BatchRec().hasWrite)
			cmd.sizeBatchErrorVerbosity(txn, errBits)
			if sz, err := record.size(sendKey); err != nil {
				return nil, err
			} else {
				cmd.dataOffset += sz
			}

			prev = record
			verPrev = ver
		}

	}

	if err := cmd.sizeBuffer(policy.compress()); err != nil {
		return nil, err
	}

	cmd.writeBatchHeader(policy, fieldCount)

	if policy.FilterExpression != nil {
		if err := cmd.writeFilterExpression(policy.FilterExpression, predSize); err != nil {
			return nil, err
		}
	}

	// Write real field size.
	fieldSizeOffset := cmd.dataOffset
	cmd.writeFieldHeader(0, BATCH_INDEX)

	cmd.WriteUint32(uint32(max))

	cmd.WriteByte(cmd.getBatchFlags(policy))

	attr := &batchAttr{}
	attr.errorDetailBits = errBits
	prev = nil
	verPrev = nil
	for i := 0; i < max; i++ {
		rowStart := cmd.dataOffset
		index := offsets.get(i)
		cmd.WriteUint32(uint32(index))

		record := records[index]

		var ver *uint64
		if len(versions) > 0 {
			ver = versions[i]
		}

		key := record.key()
		if _, err := cmd.Write(key.digest[:]); err != nil {
			return nil, newCommonError(err)
		}
		sendKey := record.resolveSendKey(&policy.BasePolicy, client)

		// Try reference equality in hope that namespace/set for all keys is set from fixed variables.
		// if !sendKey  && prev != nil && prev.key().namespace == key.namespace && prev.key().setName == key.setName && record.equals(prev) {
		if !sendKey && canRepeat(key, record, prev, ver, verPrev) {
			// Can set repeat previous namespace/bin names to save space.
			cmd.WriteByte(_BATCH_MSG_REPEAT) // repeat
		} else {
			// Write full message.
			switch record.getType() {
			case _BRT_BATCH_READ:
				br := record.(*BatchRead)

				attr.setBatchRead(client.getUsableBatchReadPolicy(br.Policy))
				if len(br.BinNames) > 0 {
					if err := cmd.writeBatchBinNames(key, txn, ver, br.BinNames, attr, attr.filterExp); err != nil {
						return nil, err
					}
				} else if br.Ops != nil {
					attr.adjustRead(br.Ops)
					if err := cmd.writeBatchOperations(key, txn, ver, br.Ops, attr, attr.filterExp); err != nil {
						return nil, err
					}
				} else {
					attr.adjustReadForAllBins(br.ReadAllBins)
					cmd.writeBatchRead(key, txn, ver, attr, attr.filterExp, 0)
				}

			case _BRT_BATCH_WRITE:
				bw := record.(*BatchWrite)
				usableWp := client.getUsableBatchWritePolicy(bw.Policy)
				attr.setBatchWrite(usableWp)
				attr.sendKey = sendKey // resolved union (parent honored)
				attr.adjustWrite(bw.Ops)
				if err := cmd.writeBatchOperations(key, txn, ver, bw.Ops, attr, attr.filterExp); err != nil {
					return nil, err
				}

			case _BRT_BATCH_UDF:
				bu := record.(*BatchUDF)
				usableUp := client.getUsableBatchUDFPolicy(bu.Policy)
				attr.setBatchUDF(usableUp)
				attr.sendKey = sendKey
				cmd.writeBatchWrite(key, txn, ver, attr, attr.filterExp, 3, 0)
				cmd.writeFieldString(bu.PackageName, UDF_PACKAGE_NAME)
				cmd.writeFieldString(bu.FunctionName, UDF_FUNCTION)
				if bu.argBytesHaveVector {
					if err := cmd.markVector(); err != nil {
						return nil, err
					}
				}
				cmd.writeFieldBytes(bu.argBytes, UDF_ARGLIST)

			case _BRT_BATCH_DELETE:
				bd := record.(*BatchDelete)
				usableDp := client.getUsableBatchDeletePolicy(bd.Policy)
				attr.setBatchDelete(usableDp)
				attr.sendKey = sendKey
				cmd.writeBatchWrite(key, txn, ver, attr, attr.filterExp, 0, 0)
			}
			prev = record
			verPrev = ver
		}

		if cmd.splitRows {
			cmd.nsBytes.addOut(record.key().namespace, cmd.dataOffset-rowStart)
		}
	}

	cmd.WriteUint32At(uint32(cmd.dataOffset)-uint32(_MSG_TOTAL_HEADER_SIZE)-4, fieldSizeOffset)
	cmd.end()
	cmd.markCompressed(policy)

	return attr, nil
}

func (cmd *baseCommand) setBatchOperateRead(
	client *Client,
	policy *BatchPolicy,
	records []*BatchRead,
	batch *batchNode,
) (*batchAttr, Error) {
	offsets := newBatchOffsetsNative(batch)
	return cmd.setBatchOperateReadOffsets(client, policy, records, offsets)
}

func (cmd *baseCommand) setBatchOperateReadOffsets(
	client *Client,
	policy *BatchPolicy,
	records []*BatchRead,
	offsets BatchOffsets,
) (*batchAttr, Error) {
	max := offsets.size()
	txn := policy.Txn
	errBits := batchErrorVerbosityBits(policy)
	var versions []*uint64

	// Estimate buffer size
	cmd.begin()

	if txn != nil {
		versions = make([]*uint64, max)

		for i := 0; i < max; i++ {
			offset := offsets.get(i)
			record := records[offset]
			versions[i] = txn.GetReadVersion(record.key())
		}
	}

	fieldCount := 1
	predSize := 0
	if policy.FilterExpression != nil {
		var err Error
		predSize, err = cmd.estimateExpressionSize(policy.FilterExpression)
		if err != nil {
			return nil, err
		}
		if predSize > 0 {
			fieldCount++
		}
	}
	cmd.dataOffset += predSize

	cmd.dataOffset += int(_FIELD_HEADER_SIZE) + 5

	var prev BatchRecordIfc
	var verPrev *uint64
	for i := 0; i < max; i++ {
		record := records[offsets.get(i)]
		key := record.key()

		var ver *uint64
		if len(versions) > 0 {
			ver = versions[i]
		}

		cmd.dataOffset += len(key.digest) + 4

		// Try reference equality in hope that namespace/set for all keys is set from fixed variables.
		// if prev != nil && prev.key().namespace == key.namespace && (prev.key().setName == key.setName) && record.equals(prev) {
		// Read-only path: reads never send the key, so repeat is not gated on sendKey.
		if canRepeat(key, record, prev, ver, verPrev) {
			// Can set repeat previous namespace/bin names to save space.
			cmd.dataOffset++
		} else {
			// Must write full header and namespace/set/bin names.
			cmd.dataOffset += 12 // header(4) + ttl(4) + fieldCount(2) + opCount(2) = 12
			cmd.dataOffset += len(key.namespace) + int(_FIELD_HEADER_SIZE)
			cmd.dataOffset += len(key.setName) + int(_FIELD_HEADER_SIZE)
			cmd.sizeTxnBatch(txn, ver, record.BatchRec().hasWrite)
			cmd.sizeBatchErrorVerbosity(txn, errBits)
			if sz, err := record.size(false); err != nil {
				return nil, err
			} else {
				cmd.dataOffset += sz
			}

			prev = record
			verPrev = ver
		}

	}

	if err := cmd.sizeBuffer(policy.compress()); err != nil {
		return nil, err
	}

	cmd.writeBatchHeader(policy, fieldCount)

	if policy.FilterExpression != nil {
		if err := cmd.writeFilterExpression(policy.FilterExpression, predSize); err != nil {
			return nil, err
		}
	}

	// Write real field size.
	fieldSizeOffset := cmd.dataOffset
	cmd.writeFieldHeader(0, BATCH_INDEX)

	cmd.WriteUint32(uint32(max))

	cmd.WriteByte(cmd.getBatchFlags(policy))

	attr := &batchAttr{}
	attr.errorDetailBits = errBits
	prev = nil
	verPrev = nil
	for i := 0; i < max; i++ {
		rowStart := cmd.dataOffset
		index := offsets.get(i)
		cmd.WriteUint32(uint32(index))

		record := records[index]

		var ver *uint64
		if len(versions) > 0 {
			ver = versions[i]
		}

		key := record.key()
		if _, err := cmd.Write(key.digest[:]); err != nil {
			return nil, newCommonError(err)
		}

		// Try reference equality in hope that namespace/set for all keys is set from fixed variables.
		// if prev != nil && prev.key().namespace == key.namespace && prev.key().setName == key.setName && record.equals(prev) {
		// Read records never store the user key — repeat is not gated on sendKey.
		if canRepeat(key, record, prev, ver, verPrev) {
			// Can set repeat previous namespace/bin names to save space.
			cmd.WriteByte(_BATCH_MSG_REPEAT) // repeat
		} else {
			// Write full message.
			attr.setBatchRead(client.getUsableBatchReadPolicy(record.Policy))
			if len(record.BinNames) > 0 {
				if err := cmd.writeBatchBinNames(key, txn, ver, record.BinNames, attr, attr.filterExp); err != nil {
					return nil, err
				}
			} else if record.Ops != nil {
				attr.adjustRead(record.Ops)
				if err := cmd.writeBatchOperations(key, txn, ver, record.Ops, attr, attr.filterExp); err != nil {
					return nil, err
				}
			} else {
				attr.adjustReadForAllBins(record.ReadAllBins)
				cmd.writeBatchRead(key, txn, ver, attr, attr.filterExp, 0)
			}

			prev = record
			verPrev = ver
		}

		if cmd.splitRows {
			cmd.nsBytes.addOut(record.Key.namespace, cmd.dataOffset-rowStart)
		}
	}

	cmd.WriteUint32At(uint32(cmd.dataOffset)-uint32(_MSG_TOTAL_HEADER_SIZE)-4, fieldSizeOffset)
	cmd.end()
	cmd.markCompressed(policy)

	return attr, nil
}

func (cmd *baseCommand) setBatchOperate(
	policy *BatchPolicy,
	keys []*Key,
	batch *batchNode,
	binNames []string,
	ops []*Operation,
	attr *batchAttr,
) Error {
	offsets := newBatchOffsetsNative(batch)
	return cmd.setBatchOperateOffsets(policy, keys, binNames, ops, attr, offsets)
}

func (cmd *baseCommand) setBatchOperateOffsets(
	policy *BatchPolicy,
	keys []*Key,
	binNames []string,
	ops []*Operation,
	attr *batchAttr,
	offsets BatchOffsets,
) Error {
	max := offsets.size()
	txn := policy.Txn
	errBits := batchErrorVerbosityBits(policy)
	attr.errorDetailBits = errBits
	var versions []*uint64

	// Estimate buffer size
	cmd.begin()

	if txn != nil {
		versions = make([]*uint64, max)

		for i := 0; i < max; i++ {
			offset := offsets.get(i)
			key := keys[offset]
			versions[i] = txn.GetReadVersion(key)
		}
	}

	exp := policy.FilterExpression
	if attr.filterExp != nil {
		exp = attr.filterExp
	}
	fieldCount := 1

	predSize := 0
	if exp != nil {
		var err Error
		predSize, err = cmd.estimateExpressionSize(exp)
		if err != nil {
			return err
		}
		if predSize > 0 {
			fieldCount++
		}
	}
	cmd.dataOffset += predSize

	cmd.dataOffset += int(_FIELD_HEADER_SIZE) + 5

	var keyPrev *Key
	var verPrev *uint64
	for i := 0; i < max; i++ {
		key := keys[offsets.get(i)]
		var ver *uint64
		if len(versions) > 0 {
			ver = versions[i]
		}
		cmd.dataOffset += len(key.digest) + 4

		// Try reference equality in hope that namespace/set for all keys is set from fixed variables.
		// if !attr.sendKey && keyPrev != nil && keyPrev.namespace == key.namespace && (keyPrev.setName == key.setName) {
		if canRepeatAttr(attr, key, keyPrev, ver, verPrev) {
			// Can set repeat previous namespace/bin names to save space.
			cmd.dataOffset++
		} else {
			// Must write full header and namespace/set/bin names.
			cmd.dataOffset += 12 // header(4) + ttl(4) + fieldCount(2) + opCount(2) = 12
			cmd.dataOffset += len(key.namespace) + int(_FIELD_HEADER_SIZE)
			cmd.dataOffset += len(key.setName) + int(_FIELD_HEADER_SIZE)
			cmd.sizeTxnBatch(txn, ver, attr.hasWrite)
			cmd.sizeBatchErrorVerbosity(txn, errBits)

			if attr.sendKey && key.hasValueToSend() {
				if sz, err := key.userKey.EstimateSize(); err != nil {
					return err
				} else {
					cmd.dataOffset += sz + int(_FIELD_HEADER_SIZE) + 1
				}
			}

			if len(binNames) > 0 {
				for _, binName := range binNames {
					cmd.estimateOperationSizeForBinName(binName)
				}
			} else if len(ops) > 0 {
				for _, op := range ops {
					if op.opType.isWrite {
						if !attr.hasWrite {
							return newError(types.PARAMETER_ERROR, "batch operation is write but isWrite flag not set in attrs")
						}
						cmd.dataOffset += 2 // Extra write specific fields.
					}

					if err := cmd.estimateOperationSizeForOperation(op, true); err != nil {
						return err
					}
				}
			} else if (attr.writeAttr & _INFO2_DELETE) != 0 {
				cmd.dataOffset += 2 // Extra write specific fields.
			}

			keyPrev = key
			verPrev = ver
		}
	}

	if err := cmd.sizeBuffer(policy.compress()); err != nil {
		return err
	}

	cmd.writeBatchHeader(policy, fieldCount)

	if exp != nil {
		if err := cmd.writeFilterExpression(exp, predSize); err != nil {
			return err
		}
	}

	// Write real field size.
	fieldSizeOffset := cmd.dataOffset
	cmd.writeFieldHeader(0, BATCH_INDEX)

	cmd.WriteUint32(uint32(max))

	cmd.WriteByte(cmd.getBatchFlags(policy))

	keyPrev = nil
	verPrev = nil
	for i := 0; i < max; i++ {
		rowStart := cmd.dataOffset
		index := offsets.get(i)
		var ver *uint64
		if len(versions) > 0 {
			ver = versions[i]
		}

		cmd.WriteUint32(uint32(index))

		key := keys[index]
		if _, err := cmd.Write(key.digest[:]); err != nil {
			return newCommonError(err)
		}

		// Try reference equality in hope that namespace/set for all keys is set from fixed variables.
		if canRepeatAttr(attr, key, keyPrev, ver, verPrev) {
			// Can set repeat previous namespace/bin names to save space.
			cmd.WriteByte(_BATCH_MSG_REPEAT) // repeat
		} else {
			// Write full header, namespace and bin names.
			if len(binNames) > 0 {
				if err := cmd.writeBatchBinNames(key, txn, ver, binNames, attr, nil); err != nil {
					return err
				}
			} else if len(ops) > 0 {
				if err := cmd.writeBatchOperations(key, txn, ver, ops, attr, nil); err != nil {
					return err
				}
			} else if (attr.writeAttr & _INFO2_DELETE) != 0 {
				cmd.writeBatchWrite(key, txn, ver, attr, nil, 0, 0)
			} else {
				cmd.writeBatchRead(key, txn, ver, attr, nil, 0)
			}

			keyPrev = key
			verPrev = ver
		}

		if cmd.splitRows {
			cmd.nsBytes.addOut(key.namespace, cmd.dataOffset-rowStart)
		}
	}

	cmd.WriteUint32At(uint32(cmd.dataOffset)-uint32(_MSG_TOTAL_HEADER_SIZE)-4, fieldSizeOffset)
	cmd.end()
	cmd.markCompressed(policy)

	return nil
}

func (cmd *baseCommand) setBatchUDF(
	policy *BatchPolicy,
	keys []*Key,
	batch *batchNode,
	packageName, functionName string,
	args ValueArray,
	attr *batchAttr,
) Error {
	offsets := newBatchOffsetsNative(batch)
	return cmd.setBatchUDFOffsets(
		policy,
		keys,
		packageName,
		functionName,
		args,
		attr,
		offsets,
	)
}

func (cmd *baseCommand) setBatchUDFOffsets(
	policy *BatchPolicy,
	keys []*Key,
	packageName, functionName string,
	args ValueArray,
	attr *batchAttr,
	offsets BatchOffsets,
) Error {
	max := offsets.size()
	txn := policy.Txn
	errBits := batchErrorVerbosityBits(policy)
	attr.errorDetailBits = errBits
	var versions []*uint64

	// Estimate buffer size
	cmd.begin()

	if txn != nil {
		versions = make([]*uint64, max)

		for i := 0; i < max; i++ {
			offset := offsets.get(i)
			key := keys[offset]
			versions[i] = txn.GetReadVersion(key)
		}
	}

	fieldCount := 1
	predSize := 0
	if policy.FilterExpression != nil {
		var err Error
		predSize, err = cmd.estimateExpressionSize(policy.FilterExpression)
		if err != nil {
			return err
		}
		if predSize > 0 {
			fieldCount++
		}
	}
	cmd.dataOffset += predSize

	cmd.dataOffset += int(_FIELD_HEADER_SIZE) + 5

	var keyPrev *Key
	var verPrev *uint64
	for i := 0; i < max; i++ {
		index := offsets.get(i)
		key := keys[index]
		cmd.dataOffset += len(key.digest) + 4

		var ver *uint64
		if len(versions) > 0 {
			ver = versions[i]
		}

		// Try reference equality in hope that namespace/set for all keys is set from fixed variables.
		if canRepeatAttr(attr, key, keyPrev, ver, verPrev) {
			// Can set repeat previous namespace/bin names to save space.
			cmd.dataOffset++
		} else {
			// Must write full header and namespace/set/bin names.
			cmd.dataOffset += 12 // header(4) + ttl(4) + fieldCount(2) + opCount(2) = 12
			cmd.dataOffset += len(key.namespace) + int(_FIELD_HEADER_SIZE)
			cmd.dataOffset += len(key.setName) + int(_FIELD_HEADER_SIZE)
			cmd.sizeTxnBatch(txn, ver, attr.hasWrite)
			cmd.sizeBatchErrorVerbosity(txn, errBits)

			if attr.sendKey && key.hasValueToSend() {
				if sz, err := key.userKey.EstimateSize(); err != nil {
					return err
				} else {
					cmd.dataOffset += sz + int(_FIELD_HEADER_SIZE) + 1
				}
			}

			cmd.dataOffset += 2 // gen(2) = 2
			if sz, err := cmd.estimateUdfSize(packageName, functionName, &args); err != nil {
				return err
			} else {
				cmd.dataOffset += sz
			}

			keyPrev = key
			verPrev = ver
		}
	}

	if err := cmd.sizeBuffer(policy.compress()); err != nil {
		return err
	}

	cmd.writeBatchHeader(policy, fieldCount)

	if policy.FilterExpression != nil {
		if err := cmd.writeFilterExpression(policy.FilterExpression, predSize); err != nil {
			return err
		}
	}

	// Write real field size.
	fieldSizeOffset := cmd.dataOffset
	cmd.writeFieldHeader(0, BATCH_INDEX)

	cmd.WriteUint32(uint32(max))

	cmd.WriteByte(cmd.getBatchFlags(policy))

	keyPrev = nil
	verPrev = nil
	for i := 0; i < max; i++ {
		rowStart := cmd.dataOffset
		index := offsets.get(i)
		cmd.WriteUint32(uint32(index))

		var ver *uint64
		if len(versions) > 0 {
			ver = versions[i]
		}

		key := keys[index]
		if _, err := cmd.Write(key.digest[:]); err != nil {
			return newCommonError(err)
		}

		// Try reference equality in hope that namespace/set for all keys is set from fixed variables.
		// if !attr.sendKey && keyPrev != nil && keyPrev.namespace == key.namespace && keyPrev.setName == key.setName {
		if canRepeatAttr(attr, key, keyPrev, ver, verPrev) {
			// Can set repeat previous namespace/bin names to save space.
			cmd.WriteByte(_BATCH_MSG_REPEAT) // repeat
		} else {
			cmd.writeBatchWrite(key, txn, ver, attr, nil, 3, 0)
			cmd.writeFieldString(packageName, UDF_PACKAGE_NAME)
			cmd.writeFieldString(functionName, UDF_FUNCTION)
			if err := cmd.writeUdfArgs(&args); err != nil {
				return err
			}
			keyPrev = key
			verPrev = ver
		}

		if cmd.splitRows {
			cmd.nsBytes.addOut(key.namespace, cmd.dataOffset-rowStart)
		}
	}

	cmd.WriteUint32At(uint32(cmd.dataOffset)-uint32(_MSG_TOTAL_HEADER_SIZE)-4, fieldSizeOffset)
	cmd.end()
	cmd.markCompressed(policy)

	// fmt.Printf("len: %d\n", len(cmd.dataBuffer[:cmd.dataOffset]))
	// fmt.Printf("%s\n", hex.Dump(cmd.dataBuffer[:cmd.dataOffset]))

	return nil
}

func (cmd *baseCommand) writeBatchHeader(policy *BatchPolicy, fieldCount int) {
	readAttr := _INFO1_BATCH

	if policy.UseCompression {
		readAttr |= _INFO1_COMPRESS_RESPONSE
	}

	cmd.dataOffset = 8

	// Write all header data except total size which must be written last.
	cmd.WriteByte(_MSG_REMAINING_HEADER_SIZE) // Message header length.
	cmd.WriteByte(byte(readAttr))
	cmd.WriteByte(0)
	cmd.WriteByte(0)
	for i := 12; i < 22; i++ {
		cmd.WriteByte(0)
	}
	cmd.WriteUint32(0) // timeout will be rewritten later
	cmd.WriteUint16(uint16(fieldCount))
	cmd.WriteUint16(0)
	// cmd.dataOffset = int(_MSG_TOTAL_HEADER_SIZE)
}

func (cmd *baseCommand) writeBatchBinNames(
	key *Key,
	txn *Txn,
	ver *uint64,
	binNames []string,
	attr *batchAttr,
	filter *Expression,
) Error {
	cmd.writeBatchRead(key, txn, ver, attr, filter, len(binNames))

	for i := range binNames {
		if err := cmd.writeOperationForBinName(binNames[i], _READ); err != nil {
			return err
		}
	}
	return nil
}

func (cmd *baseCommand) writeBatchOperations(
	key *Key,
	txn *Txn,
	ver *uint64,
	ops []*Operation,
	attr *batchAttr,
	filter *Expression,
) Error {
	if attr.hasWrite {
		cmd.writeBatchWrite(key, txn, ver, attr, filter, 0, len(ops))
	} else {
		cmd.writeBatchRead(key, txn, ver, attr, filter, len(ops))
	}

	for i := range ops {
		if err := cmd.writeOperationForOperation(ops[i]); err != nil {
			return err
		}
	}
	return nil
}

// errorVerbosityBits folds an error-detail verbosity into the info4 bits (5-6)
// the server reads to decide whether to attach an error detail (field 45).
//
// Clamps before shifting: the mask alone lets a negative value through as
// maximum verbosity ((-1 << 5) & 0x60 == 0x60 == 3).
func errorVerbosityBits(verbosity int) int {
	if verbosity < 0 {
		verbosity = 0
	} else if verbosity > 3 {
		verbosity = 3
	}
	return (verbosity << _INFO4_ERROR_VERBOSITY_SHIFT) & _INFO4_ERROR_VERBOSITY_MASK
}

// batchErrorVerbosityBits returns the error-detail verbosity folded into the
// info4 bits (5-6) the server reads per batch row to decide whether to attach a
// per-row error detail (field 45). It is batch-wide, taken from the parent
// BatchPolicy per the error-details design.
func batchErrorVerbosityBits(policy *BatchPolicy) int {
	return errorVerbosityBits(policy.ErrorDetailVerbosity)
}

func (cmd *baseCommand) writeBatchRead(
	key *Key,
	txn *Txn,
	ver *uint64,
	attr *batchAttr,
	filter *Expression,
	opCount int,
) {
	// info4 carries the transaction attributes and/or the error-detail verbosity
	// bits. Emit the info4 byte whenever either is present so the server can read
	// the per-row opt-in even for non-transaction batches.
	info4 := byte(attr.txnAttr | attr.errorDetailBits)
	hasInfo4 := txn != nil || info4 != 0

	flags := byte(_BATCH_MSG_INFO | _BATCH_MSG_TTL)
	if hasInfo4 {
		flags |= _BATCH_MSG_INFO4
	}
	cmd.WriteByte(flags)
	cmd.WriteByte(byte(attr.readAttr))
	cmd.WriteByte(byte(attr.writeAttr))
	cmd.WriteByte(byte(attr.infoAttr))
	if hasInfo4 {
		cmd.WriteByte(info4)
	}
	cmd.WriteUint32(attr.expiration)
	if txn != nil {
		cmd.writeBatchFieldsTxn(key, txn, ver, attr, filter, 0, opCount)
	} else {
		cmd.writeBatchFieldsWithFilter(key, filter, 0, opCount)
	}
}

func (cmd *baseCommand) writeBatchWrite(
	key *Key,
	txn *Txn,
	ver *uint64,
	attr *batchAttr,
	filter *Expression,
	fieldCount,
	opCount int,
) {
	info4 := byte(attr.txnAttr | attr.errorDetailBits)
	hasInfo4 := txn != nil || info4 != 0

	flags := byte(_BATCH_MSG_INFO | _BATCH_MSG_GEN | _BATCH_MSG_TTL)
	if hasInfo4 {
		flags |= _BATCH_MSG_INFO4
	}
	cmd.WriteByte(flags)
	cmd.WriteByte(byte(attr.readAttr))
	cmd.WriteByte(byte(attr.writeAttr))
	cmd.WriteByte(byte(attr.infoAttr))
	if hasInfo4 {
		cmd.WriteByte(info4)
	}
	cmd.WriteUint16(uint16(attr.generation)) // Note the reduced size of the gen field
	cmd.WriteUint32(attr.expiration)
	if txn != nil {
		cmd.writeBatchFieldsTxn(key, txn, ver, attr, filter, fieldCount, opCount)
	} else {
		cmd.writeBatchFieldsReg(key, attr, filter, fieldCount, opCount)
	}
}

func (cmd *baseCommand) getBatchFlags(policy *BatchPolicy) byte {
	flags := byte(0)
	if policy.AllowInline {
		flags = 1
	}

	if policy.AllowInlineSSD {
		flags |= 0x2
	}

	if policy.RespondAllKeys {
		flags |= 0x4
	}
	return flags
}

func (cmd *baseCommand) setBatchRead(policy *BatchPolicy, keys []*Key, batch *batchNode, binNames []string, ops []*Operation, readAttr int) Error {
	offsets := batch.offsets
	max := len(batch.offsets)

	// Estimate buffer size
	cmd.begin()
	fieldCount := 1
	predSize := 0
	if policy.FilterExpression != nil {
		var err Error
		predSize, err = cmd.estimateExpressionSize(policy.FilterExpression)
		if err != nil {
			return err
		}
		if predSize > 0 {
			fieldCount++
		}
	}
	cmd.dataOffset += predSize

	cmd.dataOffset += int(_FIELD_HEADER_SIZE) + 5

	var prev *Key
	for i := 0; i < max; i++ {
		key := keys[offsets[i]]
		cmd.dataOffset += len(key.digest) + 4

		// Try reference equality in hope that namespace/set for all keys is set from fixed variables.
		if prev != nil && prev.namespace == key.namespace &&
			(prev.setName == key.setName) {
			// Can set repeat previous namespace/bin names to save space.
			cmd.dataOffset++
		} else {
			// Must write full header and namespace/set/bin names.
			cmd.dataOffset += len(key.namespace) + int(_FIELD_HEADER_SIZE) + 6
			cmd.dataOffset += len(key.setName) + int(_FIELD_HEADER_SIZE)

			if len(binNames) > 0 {
				for _, binName := range binNames {
					cmd.estimateOperationSizeForBinName(binName)
				}
			} else if len(ops) > 0 {
				for _, op := range ops {
					if err := cmd.estimateOperationSizeForOperation(op, true); err != nil {
						return err
					}
				}
			}

			prev = key
		}
	}

	if err := cmd.sizeBuffer(policy.compress()); err != nil {
		return err
	}

	if policy.ReadModeAP == ReadModeAPAll {
		readAttr |= _INFO1_READ_MODE_AP_ALL
	}

	cmd.writeHeaderRead(&policy.BasePolicy, readAttr|_INFO1_BATCH, 0, 0, fieldCount, 0)

	if policy.FilterExpression != nil {
		if err := cmd.writeFilterExpression(policy.FilterExpression, predSize); err != nil {
			return err
		}
	}

	// Write real field size.
	fieldSizeOffset := cmd.dataOffset
	cmd.writeFieldHeader(0, BATCH_INDEX_WITH_SET)

	cmd.WriteUint32(uint32(max))

	if policy.AllowInline {
		cmd.WriteByte(1)
	} else {
		cmd.WriteByte(0)
	}

	prev = nil
	for i := 0; i < max; i++ {
		rowStart := cmd.dataOffset
		index := offsets[i]
		cmd.WriteUint32(uint32(index))

		key := keys[index]
		if _, err := cmd.Write(key.digest[:]); err != nil {
			return newCommonError(err)
		}
		// Try reference equality in hope that namespace/set for all keys is set from fixed variables.
		if prev != nil && prev.namespace == key.namespace &&
			(prev.setName == key.setName) {
			// Can set repeat previous namespace/bin names to save space.
			cmd.WriteByte(1) // repeat
		} else {
			// Write full header, namespace and bin names.
			cmd.WriteByte(0) // do not repeat
			if len(binNames) > 0 {
				cmd.WriteByte(byte(readAttr))
				cmd.writeBatchFields(key, 0, len(binNames))
				for _, binName := range binNames {
					if err := cmd.writeOperationForBinName(binName, _READ); err != nil {
						return err
					}
				}
			} else if len(ops) > 0 {
				offset := cmd.dataOffset
				cmd.dataOffset++
				cmd.writeBatchFields(key, 0, len(ops))
				cmd.dataBuffer[offset], _ = cmd.writeBatchReadOperations(ops, readAttr)
			} else {
				attr := byte(readAttr)
				if len(binNames) == 0 {
					attr |= byte(_INFO1_GET_ALL)
				} else {
					attr |= byte(_INFO1_NOBINDATA)
				}
				cmd.WriteByte(attr)
				cmd.writeBatchFields(key, 0, 0)
			}

			prev = key
		}

		if cmd.splitRows {
			cmd.nsBytes.addOut(key.namespace, cmd.dataOffset-rowStart)
		}
	}

	cmd.WriteUint32At(uint32(cmd.dataOffset)-uint32(_MSG_TOTAL_HEADER_SIZE)-4, fieldSizeOffset)
	cmd.end()
	cmd.markCompressed(policy)

	return nil
}

func (cmd *baseCommand) setBatchIndexRead(policy *BatchPolicy, records []*BatchRead, batch *batchNode) Error {
	offsets := batch.offsets
	max := len(batch.offsets)

	// Estimate buffer size
	cmd.begin()
	fieldCount := 1
	predSize := 0
	if policy.FilterExpression != nil {
		var err Error
		predSize, err = cmd.estimateExpressionSize(policy.FilterExpression)
		if err != nil {
			return err
		}
		if predSize > 0 {
			fieldCount++
		}
	}

	cmd.dataOffset += int(_FIELD_HEADER_SIZE) + 5

	var prev *BatchRead
	for i := 0; i < max; i++ {
		record := records[offsets[i]]
		key := record.Key
		binNames := record.BinNames
		ops := record.Ops

		cmd.dataOffset += len(key.digest) + 4

		// Try reference equality in hope that namespace/set for all keys is set from fixed variables.
		if prev != nil && prev.Key.namespace == key.namespace &&
			(prev.Key.setName == key.setName) &&
			&prev.BinNames == &binNames && prev.ReadAllBins == record.ReadAllBins &&
			&prev.Ops == &ops {
			// Can set repeat previous namespace/bin names to save space.
			cmd.dataOffset++
		} else {
			// Must write full header and namespace/set/bin names.
			cmd.dataOffset += len(key.namespace) + int(_FIELD_HEADER_SIZE) + 6
			cmd.dataOffset += len(key.setName) + int(_FIELD_HEADER_SIZE)

			if len(binNames) != 0 {
				for _, binName := range binNames {
					cmd.estimateOperationSizeForBinName(binName)
				}
			} else if len(ops) != 0 {
				for _, op := range ops {
					cmd.estimateOperationSizeForOperation(op, true)
				}
			}

			prev = record
		}
	}

	if err := cmd.sizeBuffer(policy.compress()); err != nil {
		return err
	}

	readAttr := _INFO1_READ
	if policy.ReadModeAP == ReadModeAPAll {
		readAttr |= _INFO1_READ_MODE_AP_ALL
	}

	cmd.writeHeaderRead(&policy.BasePolicy, readAttr|_INFO1_BATCH, 0, 0, fieldCount, 0)

	if policy.FilterExpression != nil {
		if err := cmd.writeFilterExpression(policy.FilterExpression, predSize); err != nil {
			return err
		}
	}

	// Write real field size.
	fieldSizeOffset := cmd.dataOffset
	cmd.writeFieldHeader(0, BATCH_INDEX_WITH_SET)

	cmd.WriteUint32(uint32(max))

	if policy.AllowInline {
		cmd.WriteByte(1)
	} else {
		cmd.WriteByte(0)
	}

	prev = nil
	for i := 0; i < max; i++ {
		rowStart := cmd.dataOffset
		index := offsets[i]
		cmd.WriteUint32(uint32(index))

		record := records[index]
		key := record.Key
		binNames := record.BinNames
		ops := record.Ops
		if _, err := cmd.Write(key.digest[:]); err != nil {
			return newCommonError(err)
		}

		// Try reference equality in hope that namespace/set for all keys is set from fixed variables.
		if prev != nil && prev.Key.namespace == key.namespace &&
			(prev.Key.setName == key.setName) &&
			&prev.BinNames == &binNames && prev.ReadAllBins == record.ReadAllBins &&
			&prev.Ops == &ops {
			// Can set repeat previous namespace/bin names to save space.
			cmd.WriteByte(1) // repeat
		} else {
			// Write full header, namespace and bin names.
			cmd.WriteByte(0) // do not repeat
			if len(binNames) > 0 {
				cmd.WriteByte(byte(readAttr))
				cmd.writeBatchFields(key, 0, len(binNames))
				for _, binName := range binNames {
					if err := cmd.writeOperationForBinName(binName, _READ); err != nil {
						return err
					}
				}
			} else if len(ops) > 0 {
				offset := cmd.dataOffset
				cmd.dataOffset++
				cmd.writeBatchFields(key, 0, len(ops))
				cmd.dataBuffer[offset], _ = cmd.writeBatchReadOperations(ops, readAttr)
			} else {
				attr := byte(readAttr)
				if record.ReadAllBins {
					attr |= byte(_INFO1_GET_ALL)
				} else {
					attr |= byte(_INFO1_NOBINDATA)
				}
				cmd.WriteByte(attr)
				cmd.writeBatchFields(key, 0, 0)
			}

			prev = record
		}

		if cmd.splitRows {
			cmd.nsBytes.addOut(key.namespace, cmd.dataOffset-rowStart)
		}
	}

	cmd.WriteUint32At(uint32(cmd.dataOffset)-uint32(_MSG_TOTAL_HEADER_SIZE)-4, fieldSizeOffset)
	cmd.end()
	cmd.markCompressed(policy)

	return nil
}

func (cmd *baseCommand) writeBatchFieldsTxn(
	key *Key,
	txn *Txn,
	ver *uint64,
	attr *batchAttr,
	filter *Expression,
	fieldCount, opCount int,
) Error {
	fieldCount++
	if ver != nil {
		fieldCount++
	}

	if attr.hasWrite && txn.deadline != 0 {
		fieldCount++
	}

	if filter != nil {
		fieldCount++
	}

	if attr.sendKey && key.hasValueToSend() {
		fieldCount++
	}

	if err := cmd.writeBatchFields(key, fieldCount, opCount); err != nil {
		return err
	}

	cmd.writeFieldLE64(txn.Id(), MRT_ID)

	if ver != nil {
		cmd.writeFieldVersion(*ver)
	}

	if attr.hasWrite && txn.deadline != 0 {
		cmd.writeFieldLE32(txn.deadline, MRT_DEADLINE)
	}

	if filter != nil {
		expSize, err := filter.size()
		if err != nil {
			return err
		}
		if err := cmd.writeFilterExpression(filter, expSize); err != nil {
			return err
		}
	}

	if attr.sendKey && key.hasValueToSend() {
		cmd.writeFieldValue(key.userKey, KEY)
	}

	return nil
}

func (cmd *baseCommand) writeBatchFieldsWithFilter(key *Key, filter *Expression, fieldCount, opCount int) Error {
	if filter != nil {
		fieldCount++
		cmd.writeBatchFields(key, fieldCount, opCount)
		expSize, err := filter.size()
		if err != nil {
			return err
		}
		if err := cmd.writeFilterExpression(filter, expSize); err != nil {
			return err
		}
	} else {
		cmd.writeBatchFields(key, fieldCount, opCount)
	}
	return nil
}

func (cmd *baseCommand) writeBatchFieldsReg(
	key *Key,
	attr *batchAttr,
	filter *Expression,
	fieldCount,
	opCount int,
) Error {
	if filter != nil {
		fieldCount++
	}

	if attr.sendKey && key.hasValueToSend() {
		fieldCount++
	}

	cmd.writeBatchFields(key, fieldCount, opCount)

	if filter != nil {
		expSize, err := filter.size()
		if err != nil {
			return err
		}
		if err := cmd.writeFilterExpression(filter, expSize); err != nil {
			return err
		}
	}

	if attr.sendKey && key.hasValueToSend() {
		cmd.writeFieldValue(key.userKey, KEY)
	}
	return nil
}

func (cmd *baseCommand) writeBatchFields(key *Key, fieldCount, opCount int) Error {
	fieldCount += 2
	cmd.WriteUint16(uint16(fieldCount))
	cmd.WriteUint16(uint16(opCount))
	cmd.writeFieldString(key.namespace, NAMESPACE)
	cmd.writeFieldString(key.setName, TABLE)

	return nil
}

func (cmd *baseCommand) setScan(policy *ScanPolicy, namespace *string, setName *string, binNames []string, taskID uint64, nodePartitions *nodePartitions) Error {
	cmd.begin()
	fieldCount := 0

	partsFullSize := 0
	partsPartialSize := 0
	maxRecords := int64(0)
	if nodePartitions != nil {
		partsFullSize = len(nodePartitions.partsFull) * 2
		partsPartialSize = len(nodePartitions.partsPartial) * 20
		maxRecords = int64(nodePartitions.recordMax)
	}

	predSize := 0
	if policy.FilterExpression != nil {
		var err Error
		predSize, err = cmd.estimateExpressionSize(policy.FilterExpression)
		if err != nil {
			return err
		}
		if predSize > 0 {
			fieldCount++
		}
	}

	if namespace != nil {
		cmd.dataOffset += len(*namespace) + int(_FIELD_HEADER_SIZE)
		fieldCount++
	}

	if setName != nil {
		cmd.dataOffset += len(*setName) + int(_FIELD_HEADER_SIZE)
		fieldCount++
	}

	if partsFullSize > 0 {
		cmd.dataOffset += partsFullSize + int(_FIELD_HEADER_SIZE)
		fieldCount++
	}

	if partsPartialSize > 0 {
		cmd.dataOffset += partsPartialSize + int(_FIELD_HEADER_SIZE)
		fieldCount++
	}

	if maxRecords > 0 {
		cmd.dataOffset += 8 + int(_FIELD_HEADER_SIZE)
		fieldCount++
	}

	if policy.RecordsPerSecond > 0 {
		cmd.dataOffset += 4 + int(_FIELD_HEADER_SIZE)
		fieldCount++
	}

	// Estimate scan timeout size.
	cmd.dataOffset += 4 + int(_FIELD_HEADER_SIZE)
	fieldCount++

	// Allocate space for TaskId field.
	cmd.dataOffset += 8 + int(_FIELD_HEADER_SIZE)
	fieldCount++

	for i := range binNames {
		cmd.estimateOperationSizeForBinName(binNames[i])
	}

	if err := cmd.sizeBuffer(false); err != nil {
		return err
	}
	readAttr := _INFO1_READ

	if !policy.IncludeBinData {
		readAttr |= _INFO1_NOBINDATA
	}

	operationCount := 0
	if len(binNames) > 0 {
		operationCount = len(binNames)
	}
	cmd.writeHeaderRead(&policy.BasePolicy, readAttr, 0, _INFO3_PARTITION_DONE, fieldCount, operationCount)

	if namespace != nil {
		cmd.writeFieldString(*namespace, NAMESPACE)
	}

	if setName != nil {
		cmd.writeFieldString(*setName, TABLE)
	}

	if partsFullSize > 0 {
		cmd.writeFieldHeader(partsFullSize, PID_ARRAY)

		for _, part := range nodePartitions.partsFull {
			cmd.WriteInt16LittleEndian(uint16(part.Id))
		}
	}

	if partsPartialSize > 0 {
		cmd.writeFieldHeader(partsPartialSize, DIGEST_ARRAY)

		for _, part := range nodePartitions.partsPartial {
			if _, err := cmd.Write(part.Digest[:]); err != nil {
				return newCommonError(err)
			}
		}
	}

	if policy.FilterExpression != nil {
		if err := cmd.writeFilterExpression(policy.FilterExpression, predSize); err != nil {
			return err
		}
	}

	if maxRecords > 0 {
		cmd.writeFieldInt64(maxRecords, MAX_RECORDS)
	}

	if policy.RecordsPerSecond > 0 {
		cmd.writeFieldInt32(int32(policy.RecordsPerSecond), RECORDS_PER_SECOND)
	}

	// Write scan timeout
	cmd.writeFieldHeader(4, SOCKET_TIMEOUT)
	cmd.WriteInt32(int32(policy.SocketTimeout / time.Millisecond)) // in milliseconds

	cmd.writeFieldHeader(8, QUERY_ID)
	cmd.WriteUint64(taskID)

	for i := range binNames {
		if err := cmd.writeOperationForBinName(binNames[i], _READ); err != nil {
			return err
		}
	}

	cmd.end()

	return nil
}

// readsAllBins reports whether an operation reads every bin. The server
// rejects RESPOND_ALL_OPS with such an operation.
func readsAllBins(operations []*Operation) bool {
	for _, operation := range operations {
		if operation.opType == _READ && operation.binName == "" {
			return true
		}
	}
	return false
}

// writeOrderBySpec writes one Top-K order-by spec: type, direction, flags,
// name length and name.
func (cmd *baseCommand) writeOrderBySpec(spec orderBySpec) {
	cmd.WriteByte(byte(spec.orderType))
	cmd.WriteByte(byte(spec.direction))
	cmd.WriteByte(0) // flags: none apply to the supported order-by types
	cmd.WriteByte(byte(len(spec.binName)))
	cmd.WriteString(spec.binName)
}

func (cmd *baseCommand) setQuery(policy *QueryPolicy, wpolicy *WritePolicy, statement *Statement, taskID uint64, operations []*Operation, background bool, nodePartitions *nodePartitions, sendTopK bool) Error {
	fieldCount := 0
	filterSize := 0
	binNameSize := 0
	predSize := 0
	var ctxSize int
	var expressionSize int

	filterExpression := policy.FilterExpression
	if filterExpression == nil && wpolicy != nil {
		filterExpression = wpolicy.FilterExpression
	}

	isNew := false
	if cmd.node != nil {
		isNew = cmd.node.cluster.supportsPartitionQuery.Get()
	}

	cmd.begin()

	if statement.Namespace != "" {
		cmd.dataOffset += len(statement.Namespace) + int(_FIELD_HEADER_SIZE)
		fieldCount++
	}

	// if statement.IndexName != "" {
	// 	cmd.dataOffset += len(statement.IndexName) + int(_FIELD_HEADER_SIZE)
	// 	fieldCount++
	// }

	if statement.SetName != "" {
		cmd.dataOffset += len(statement.SetName) + int(_FIELD_HEADER_SIZE)
		fieldCount++
	}

	// Estimate recordsPerSecond field size. This field is used in new servers and not used
	// (but harmless to add) in old servers.
	if policy.RecordsPerSecond > 0 {
		cmd.dataOffset += 4 + int(_FIELD_HEADER_SIZE)
		fieldCount++
	}

	// Estimate socket timeout field size. This field is used in new servers and not used
	// (but harmless to add) in old servers.
	cmd.dataOffset += 4 + int(_FIELD_HEADER_SIZE)
	fieldCount++

	// Allocate space for TaskId field.
	cmd.dataOffset += 8 + int(_FIELD_HEADER_SIZE)
	fieldCount++

	if statement.Filter != nil {
		idxType := statement.Filter.IndexCollectionType()

		// Estimate INDEX_TYPE field.
		if idxType != ICT_DEFAULT {
			cmd.dataOffset += int(_FIELD_HEADER_SIZE) + 1
			fieldCount++
		}

		// Estimate INDEX_RANGE field.
		cmd.dataOffset += int(_FIELD_HEADER_SIZE)
		filterSize++ // num filters

		sz, err := statement.Filter.EstimateSize()
		if err != nil {
			return err
		}
		filterSize += sz

		cmd.dataOffset += filterSize
		fieldCount++

		// Query bin names are specified as a field (Scan bin names are specified later as operations)
		// in old servers. Estimate size for selected bin names.
		if !isNew {
			if len(statement.BinNames) > 0 {
				cmd.dataOffset += int(_FIELD_HEADER_SIZE)
				binNameSize++ // num bin names

				for _, binName := range statement.BinNames {
					binNameSize += len(binName) + 1
				}
				cmd.dataOffset += binNameSize
				fieldCount++
			}
		}

		if statement.Filter.ctx != nil {
			ctxSize, err = statement.Filter.estimatePackedCtxSize()
			if err != nil {
				return newCommonError(err)
			}
			if ctxSize > 0 {
				cmd.dataOffset += int(_FIELD_HEADER_SIZE) + ctxSize
				fieldCount++
			}
		}

		if statement.Filter.indexName != "" {
			cmd.dataOffset += int(_FIELD_HEADER_SIZE) + len(statement.Filter.indexName)
			fieldCount++
		}
		if statement.Filter.expression != nil {
			if size, err := statement.Filter.expression.size(); err == nil && size > 0 {
				expressionSize = size
				cmd.dataOffset += int(_FIELD_HEADER_SIZE) + size
				fieldCount++
			} else if err != nil {
				return newCommonError(err)
			}
		}
	}

	partsFullSize := 0
	partsPartialSize := 0
	maxRecords := int64(0)
	partsPartialBValSize := 0

	// Calling query with no filters is more efficiently handled by a primary index scan.
	// Estimate scan options size.
	if nodePartitions != nil {
		partsFullSize = len(nodePartitions.partsFull) * 2
		partsPartialSize = len(nodePartitions.partsPartial) * 20
		if statement.Filter != nil {
			partsPartialBValSize = len(nodePartitions.partsPartial) * 8
		}
		maxRecords = nodePartitions.recordMax
	}

	if partsFullSize > 0 {
		cmd.dataOffset += partsFullSize + int(_FIELD_HEADER_SIZE)
		fieldCount++
	}

	if partsPartialSize > 0 {
		cmd.dataOffset += partsPartialSize + int(_FIELD_HEADER_SIZE)
		fieldCount++
	}

	if partsPartialBValSize > 0 {
		cmd.dataOffset += partsPartialBValSize + int(_FIELD_HEADER_SIZE)
		fieldCount++
	}

	// Estimate max records size;
	if maxRecords > 0 {
		cmd.dataOffset += 8 + int(_FIELD_HEADER_SIZE)
		fieldCount++
	}

	// Estimate Top-K order-by and limit fields.
	orderBySize := 0
	if sendTopK {
		for _, key := range statement.orderByKeys {
			orderBySize += key.wireSize()
		}
		cmd.dataOffset += orderBySize + int(_FIELD_HEADER_SIZE)
		fieldCount++
		if statement.hasTopK() {
			cmd.dataOffset += 4 + int(_FIELD_HEADER_SIZE)
			fieldCount++
		}
	}

	if filterExpression != nil {
		var err Error
		predSize, err = cmd.estimateExpressionSize(filterExpression)
		if err != nil {
			return err
		}
		if predSize > 0 {
			fieldCount++
		}
	}

	var functionArgs *ValueArray
	if statement.functionName != "" {
		cmd.dataOffset += int(_FIELD_HEADER_SIZE) + 1 // udf type
		cmd.dataOffset += len(statement.packageName) + int(_FIELD_HEADER_SIZE)
		cmd.dataOffset += len(statement.functionName) + int(_FIELD_HEADER_SIZE)

		// function args
		cmd.dataOffset += int(_FIELD_HEADER_SIZE)
		if len(statement.functionArgs) > 0 {
			functionArgs = NewValueArray(statement.functionArgs)
			fasz, err := functionArgs.EstimateSize()
			if err != nil {
				return err
			}

			cmd.dataOffset += fasz
		}

		fieldCount += 4
	}

	operationCount := 0

	// Operations and bin names are mutually exclusive.
	if len(operations) > 0 {
		if statement.BinNames != nil {
			logger.Logger.Warn("Operations and bin names are mutually exclusive")
		}

		if background {
			for _, op := range operations {
				if !op.opType.isWrite {
					return newError(types.PARAMETER_ERROR, "Background query operations must be write-only. Use query for read-only operations.")
				}
				if err := cmd.estimateOperationSizeForOperation(op, false); err != nil {
					return err
				}
			}
		} else {
			hasQueryOpsProjectionExt := cmd.node != nil && cmd.node.SupportsQueryOpsProjectionExt()
			for _, op := range operations {
				if op.opType.isWrite {
					return newError(types.PARAMETER_ERROR, "Query operations must be read-only. Use background query for write-only operations.")
				}
				if !hasQueryOpsProjectionExt && !op.opType.isBasicRead() {
					return newError(types.PARAMETER_ERROR, "Only basic read operations are supported for query operations projection in server versions prior to 8.1.2.")
				}
				if err := cmd.estimateOperationSizeForOperation(op, false); err != nil {
					return err
				}
			}
		}

		operationCount = len(operations)
	} else if len(statement.BinNames) > 0 && (isNew || statement.Filter == nil) {
		for _, binName := range statement.BinNames {
			cmd.estimateOperationSizeForBinName(binName)
		}
		operationCount = len(statement.BinNames)
	}

	//////////////////////////////////////////////////////////////////////////

	if err := cmd.sizeBuffer(false); err != nil {
		return err
	}

	if background {
		cmd.writeHeaderWrite(wpolicy, _INFO2_WRITE, fieldCount, operationCount)
	} else {
		readAttr := _INFO1_READ | _INFO1_NOBINDATA
		writeAttr := 0

		if policy.IncludeBinData {
			readAttr = _INFO1_READ
		}
		if policy.ShortQuery || policy.ExpectedDuration == SHORT {
			readAttr |= _INFO1_SHORT_QUERY
		} else if policy.ExpectedDuration == LONG_RELAX_AP {
			writeAttr |= _INFO2_RELAX_AP_LONG_QUERY
		}
		// The server sends a record only when a projected read has a value. A
		// Top-K record whose order-by value is empty must still arrive, to rank
		// last.
		if statement.hasTopK() && operationCount > 0 && !readsAllBins(operations) {
			writeAttr |= _INFO2_RESPOND_ALL_OPS
		}
		infoAttr := 0
		if isNew || statement.Filter == nil {
			infoAttr = _INFO3_PARTITION_DONE
		}
		cmd.writeHeaderRead(&policy.BasePolicy, readAttr, writeAttr, infoAttr, fieldCount, operationCount)
	}

	if statement.Namespace != "" {
		cmd.writeFieldString(statement.Namespace, NAMESPACE)
	}

	if statement.IndexName != "" {
		cmd.writeFieldString(statement.IndexName, INDEX_NAME)
	}

	if statement.SetName != "" {
		cmd.writeFieldString(statement.SetName, TABLE)
	}

	cmd.writeFieldHeader(8, QUERY_ID)
	cmd.WriteUint64(taskID)

	if statement.Filter != nil {
		idxType := statement.Filter.IndexCollectionType()

		if idxType != ICT_DEFAULT {
			cmd.writeFieldHeader(1, INDEX_TYPE)
			cmd.WriteByte(byte(idxType))
		}

		cmd.writeFieldHeader(filterSize, INDEX_RANGE)
		cmd.WriteByte(byte(1)) // number of filters

		_, err := statement.Filter.write(cmd)
		if err != nil {
			return err
		}

		if !isNew {
			// Query bin names are specified as a field (Scan bin names are specified later as operations)
			// in old servers.
			if len(statement.BinNames) > 0 {
				cmd.writeFieldHeader(binNameSize, QUERY_BINLIST)
				cmd.WriteByte(byte(len(statement.BinNames)))

				for _, binName := range statement.BinNames {
					len := copy(cmd.dataBuffer[cmd.dataOffset+1:], binName)
					cmd.dataBuffer[cmd.dataOffset] = byte(len)
					cmd.dataOffset += len + 1
				}
			}
		}

		if ctxSize > 0 {
			cmd.writeFieldHeader(ctxSize, INDEX_CONTEXT)
			if _, err = statement.Filter.packCtx(cmd); err != nil {
				return newCommonError(err)
			}
		}

		if statement.Filter.indexName != "" {
			cmd.writeFieldString(statement.Filter.indexName, INDEX_NAME)
		}

		if expressionSize > 0 {
			cmd.writeFieldHeader(expressionSize, INDEX_EXPRESSION)
			if _, err = statement.Filter.expression.pack(cmd); err != nil {
				return newCommonError(err)
			}
		}
	}

	// Calling query with no filters is more efficiently handled by a primary index scan.
	if partsFullSize > 0 {
		cmd.writeFieldHeader(partsFullSize, PID_ARRAY)

		for _, part := range nodePartitions.partsFull {
			cmd.WriteInt16LittleEndian(uint16(part.Id))
		}
	}

	if partsPartialSize > 0 {
		cmd.writeFieldHeader(partsPartialSize, DIGEST_ARRAY)

		for _, part := range nodePartitions.partsPartial {
			if _, err := cmd.Write(part.Digest[:]); err != nil {
				return newCommonError(err)
			}
		}
	}

	if partsPartialBValSize > 0 {
		cmd.writeFieldHeader(partsPartialBValSize, BVAL_ARRAY)

		for _, part := range nodePartitions.partsPartial {
			cmd.WriteInt64LittleEndian(uint64(part.BVal))
		}
	}

	if maxRecords > 0 {
		cmd.writeFieldInt64(maxRecords, MAX_RECORDS)
	}

	// Write Top-K: the order-by specs concatenated in one field, then the
	// limit as a uint32 when set. The server rejects an order-by without a
	// limit.
	if sendTopK {
		cmd.writeFieldHeader(orderBySize, ORDER_BY)
		for _, key := range statement.orderByKeys {
			cmd.writeOrderBySpec(key)
		}
		if statement.hasTopK() {
			cmd.writeFieldInt32(int32(statement.topK), TOP_K)
		}
	}

	// Write scan timeout
	cmd.writeFieldHeader(4, SOCKET_TIMEOUT)
	cmd.WriteInt32(int32(policy.SocketTimeout / time.Millisecond)) // in milliseconds

	// Write records per second.
	if policy.RecordsPerSecond > 0 {
		cmd.writeFieldInt32(int32(policy.RecordsPerSecond), RECORDS_PER_SECOND)
	}

	if filterExpression != nil {
		if err := cmd.writeFilterExpression(filterExpression, predSize); err != nil {
			return err
		}
	}

	if statement.functionName != "" {
		cmd.writeFieldHeader(1, UDF_OP)
		if statement.ReturnData {
			cmd.dataBuffer[cmd.dataOffset] = byte(1)
		} else {
			cmd.dataBuffer[cmd.dataOffset] = byte(2)
		}
		cmd.dataOffset++

		cmd.writeFieldString(statement.packageName, UDF_PACKAGE_NAME)
		cmd.writeFieldString(statement.functionName, UDF_FUNCTION)
		if err := cmd.writeUdfArgs(functionArgs); err != nil {
			return err
		}
	}

	if len(operations) > 0 {
		for _, op := range operations {
			if err := cmd.writeOperationForOperation(op); err != nil {
				return err
			}
		}
	} else if len(statement.BinNames) > 0 && (isNew || statement.Filter == nil) {
		// scan binNames come last
		for _, binName := range statement.BinNames {
			if err := cmd.writeOperationForBinName(binName, _READ); err != nil {
				return err
			}
		}
	}

	cmd.end()

	return nil
}

func (cmd *baseCommand) estimateKeyAttrSize(policy Policy, key *Key, attr *batchAttr, filterExp *Expression) (int, Error) {
	fieldCount, err := cmd.estimateKeySize(policy.GetBasePolicy(), key, attr.hasWrite)
	if err != nil {
		return -1, err
	}

	if filterExp != nil {
		predSize, err := cmd.estimateExpressionSize(filterExp)
		if err != nil {
			return -1, err
		}
		cmd.dataOffset += predSize
		fieldCount++
	}
	return fieldCount, nil
}

func (cmd *baseCommand) estimateKeySize(policy *BasePolicy, key *Key, hasWrite bool) (int, Error) {
	fieldCount := cmd.estimateRawKeySize(key)

	fieldCount += cmd.sizeTxn(key, policy.Txn, hasWrite)

	if policy.SendKey && key.hasValueToSend() {
		// field header size + key size
		sz, err := key.userKey.EstimateSize()
		if err != nil {
			return sz, err
		}
		cmd.dataOffset += sz + int(_FIELD_HEADER_SIZE) + 1
		fieldCount++
	}

	return fieldCount, nil
}

func (cmd *baseCommand) estimateRawKeySize(key *Key) int {
	fieldCount := 0

	if key.namespace != "" {
		cmd.dataOffset += len(key.namespace) + int(_FIELD_HEADER_SIZE)
		fieldCount++
	}

	if key.setName != "" {
		cmd.dataOffset += len(key.setName) + int(_FIELD_HEADER_SIZE)
		fieldCount++
	}

	cmd.dataOffset += int(len(key.digest) + int(_FIELD_HEADER_SIZE))
	fieldCount++

	return fieldCount
}

func (cmd *baseCommand) estimateUdfSize(packageName string, functionName string, args *ValueArray) (int, Error) {
	cmd.dataOffset += len(packageName) + int(_FIELD_HEADER_SIZE)
	cmd.dataOffset += len(functionName) + int(_FIELD_HEADER_SIZE)

	sz, err := args.EstimateSize()
	if err != nil {
		return 0, err
	}

	// fmt.Println(args, sz)

	cmd.dataOffset += sz + int(_FIELD_HEADER_SIZE)
	return 3, nil
}

func (cmd *baseCommand) estimateOperationSizeForBin(bin *Bin) Error {
	cmd.dataOffset += len(bin.Name) + int(_OPERATION_HEADER_SIZE)
	sz, err := bin.Value.EstimateSize()
	if err != nil {
		return err
	}
	cmd.dataOffset += sz
	return nil
}

func (cmd *baseCommand) estimateOperationSizeForBinNameAndValue(name string, value any) Error {
	cmd.dataOffset += len(name) + int(_OPERATION_HEADER_SIZE)
	v, err := newValueOrError(value)
	if err != nil {
		return err
	}
	sz, err := v.EstimateSize()
	if err != nil {
		return err
	}
	cmd.dataOffset += sz
	return nil
}

func (cmd *baseCommand) estimateOperationSizeForOperation(operation *Operation, isBatch bool) Error {
	if isBatch && operation.opType.isWrite {
		return newError(types.PARAMETER_ERROR, "Write operations not allowed in batch read")
	}

	size, err := operation.size()
	if err != nil {
		return err
	}

	cmd.dataOffset += size
	return nil
}

func (cmd *baseCommand) estimateOperationSizeForBinName(binName string) {
	cmd.dataOffset += len(binName) + int(_OPERATION_HEADER_SIZE)
}

func (cmd *baseCommand) estimateOperationSize() {
	cmd.dataOffset += int(_OPERATION_HEADER_SIZE)
}

func (cmd *baseCommand) estimateExpressionSize(exp *Expression) (int, Error) {
	size, err := exp.size()
	if err != nil {
		return size, err
	}

	cmd.dataOffset += size + int(_FIELD_HEADER_SIZE)
	return size, nil
}

// Header write for write commands.
func (cmd *baseCommand) writeHeaderWrite(policy *WritePolicy, writeAttr, fieldCount, operationCount int) {
	// Set flags.
	generation := uint32(0)
	readAttr := 0
	infoAttr := 0
	txnAttr := 0

	switch policy.RecordExistsAction {
	case UPDATE:
	case UPDATE_ONLY:
		infoAttr |= _INFO3_UPDATE_ONLY
	case REPLACE:
		infoAttr |= _INFO3_CREATE_OR_REPLACE
	case REPLACE_ONLY:
		infoAttr |= _INFO3_REPLACE_ONLY
	case CREATE_ONLY:
		writeAttr |= _INFO2_CREATE_ONLY
	}

	switch policy.GenerationPolicy {
	case NONE:
	case EXPECT_GEN_EQUAL:
		generation = policy.Generation
		writeAttr |= _INFO2_GENERATION
	case EXPECT_GEN_GT:
		generation = policy.Generation
		writeAttr |= _INFO2_GENERATION_GT
	}

	if policy.CommitLevel == COMMIT_MASTER {
		infoAttr |= _INFO3_COMMIT_MASTER
	}

	if policy.DurableDelete {
		writeAttr |= _INFO2_DURABLE_DELETE
	}

	if policy.OnLockingOnly {
		txnAttr |= _INFO4_MRT_ON_LOCKING_ONLY
	}

	txnAttr |= errorVerbosityBits(policy.ErrorDetailVerbosity)

	// if (policy.Xdr) {
	// 	readAttr |= _INFO1_XDR;
	// }

	// Write all header data except total size which must be written last.
	cmd.dataBuffer[8] = _MSG_REMAINING_HEADER_SIZE // Message header length.
	cmd.dataBuffer[9] = byte(readAttr)
	cmd.dataBuffer[10] = byte(writeAttr)
	cmd.dataBuffer[11] = byte(infoAttr)
	cmd.dataBuffer[12] = byte(txnAttr)
	cmd.dataBuffer[13] = 0 // clear the result code
	cmd.dataOffset = 14
	cmd.WriteUint32(generation)
	cmd.WriteUint32(policy.Expiration)
	cmd.WriteInt32(0) // TODO: server timeout
	cmd.WriteInt16(int16(fieldCount))
	cmd.WriteInt16(int16(operationCount))
	cmd.dataOffset = int(_MSG_TOTAL_HEADER_SIZE)
}

// Header write for operate command.
func (cmd *baseCommand) writeHeaderReadWrite(policy *WritePolicy, args *operateArgs, fieldCount int) {
	// Set flags.
	generation := uint32(0)
	ttl := int64(policy.ReadTouchTTLPercent)
	if args.hasWrite {
		ttl = int64(policy.Expiration)
	}
	readAttr := args.readAttr
	writeAttr := args.writeAttr
	infoAttr := 0
	txnAttr := 0
	operationCount := len(args.operations)

	switch policy.RecordExistsAction {
	case UPDATE:
	case UPDATE_ONLY:
		infoAttr |= _INFO3_UPDATE_ONLY
	case REPLACE:
		infoAttr |= _INFO3_CREATE_OR_REPLACE
	case REPLACE_ONLY:
		infoAttr |= _INFO3_REPLACE_ONLY
	case CREATE_ONLY:
		writeAttr |= _INFO2_CREATE_ONLY
	}

	switch policy.GenerationPolicy {
	case NONE:
	case EXPECT_GEN_EQUAL:
		generation = policy.Generation
		writeAttr |= _INFO2_GENERATION
	case EXPECT_GEN_GT:
		generation = policy.Generation
		writeAttr |= _INFO2_GENERATION_GT
	}

	if policy.CommitLevel == COMMIT_MASTER {
		infoAttr |= _INFO3_COMMIT_MASTER
	}

	if policy.DurableDelete {
		writeAttr |= _INFO2_DURABLE_DELETE
	}

	if policy.OnLockingOnly {
		txnAttr |= _INFO4_MRT_ON_LOCKING_ONLY
	}

	txnAttr |= errorVerbosityBits(policy.ErrorDetailVerbosity)

	// if (policy.xdr) {
	// 	readAttr |= _INFO1_XDR;
	// }

	switch policy.ReadModeSC {
	case ReadModeSCSession:
	case ReadModeSCLinearize:
		infoAttr |= _INFO3_SC_READ_TYPE
	case ReadModeSCAllowReplica:
		infoAttr |= _INFO3_SC_READ_RELAX
	case ReadModeSCAllowUnavailable:
		infoAttr |= _INFO3_SC_READ_TYPE | _INFO3_SC_READ_RELAX
	}

	if policy.ReadModeAP == ReadModeAPAll {
		readAttr |= _INFO1_READ_MODE_AP_ALL
	}

	if policy.UseCompression {
		readAttr |= _INFO1_COMPRESS_RESPONSE
	}

	// Write all header data except total size which must be written last.
	cmd.dataBuffer[8] = _MSG_REMAINING_HEADER_SIZE // Message header length.
	cmd.dataBuffer[9] = byte(readAttr)
	cmd.dataBuffer[10] = byte(writeAttr)
	cmd.dataBuffer[11] = byte(infoAttr)
	cmd.dataBuffer[12] = byte(txnAttr)
	cmd.dataBuffer[13] = 0 // clear the result code
	cmd.dataOffset = 14
	cmd.WriteUint32(generation)
	cmd.WriteInt32(int32(ttl))
	cmd.WriteInt32(0) // timeout
	cmd.WriteInt16(int16(fieldCount))
	cmd.WriteInt16(int16(operationCount))
	cmd.dataOffset = int(_MSG_TOTAL_HEADER_SIZE)
}

// Header write for read commands.
func (cmd *baseCommand) writeHeaderRead(policy *BasePolicy, readAttr, writeAttr, infoAttr, fieldCount, operationCount int) {
	switch policy.ReadModeSC {
	case ReadModeSCSession:
	case ReadModeSCLinearize:
		infoAttr |= _INFO3_SC_READ_TYPE
	case ReadModeSCAllowReplica:
		infoAttr |= _INFO3_SC_READ_RELAX
	case ReadModeSCAllowUnavailable:
		infoAttr |= _INFO3_SC_READ_TYPE | _INFO3_SC_READ_RELAX
	}

	if policy.ReadModeAP == ReadModeAPAll {
		readAttr |= _INFO1_READ_MODE_AP_ALL
	}

	if policy.UseCompression {
		readAttr |= _INFO1_COMPRESS_RESPONSE
	}

	// Write all header data except total size which must be written last.
	cmd.dataBuffer[8] = _MSG_REMAINING_HEADER_SIZE // Message header length.
	cmd.dataBuffer[9] = byte(readAttr)
	cmd.dataBuffer[10] = byte(writeAttr)
	cmd.dataBuffer[11] = byte(infoAttr)
	cmd.dataBuffer[12] = byte(errorVerbosityBits(policy.ErrorDetailVerbosity))

	for i := 13; i < 18; i++ {
		cmd.dataBuffer[i] = 0
	}
	cmd.dataOffset = 18
	cmd.WriteInt32(policy.ReadTouchTTLPercent)
	cmd.WriteInt32(0) // timeout
	cmd.WriteInt16(int16(fieldCount))
	cmd.WriteInt16(int16(operationCount))
	cmd.dataOffset = int(_MSG_TOTAL_HEADER_SIZE)
}

// Header write for read header commands.
func (cmd *baseCommand) writeHeaderReadHeader(policy *BasePolicy, readAttr, fieldCount, operationCount int) {
	infoAttr := 0

	switch policy.ReadModeSC {
	case ReadModeSCSession:
	case ReadModeSCLinearize:
		infoAttr |= _INFO3_SC_READ_TYPE
	case ReadModeSCAllowReplica:
		infoAttr |= _INFO3_SC_READ_RELAX
	case ReadModeSCAllowUnavailable:
		infoAttr |= _INFO3_SC_READ_TYPE | _INFO3_SC_READ_RELAX
	}

	if policy.ReadModeAP == ReadModeAPAll {
		readAttr |= _INFO1_READ_MODE_AP_ALL
	}

	// Write all header data except total size which must be written last.
	cmd.dataBuffer[8] = _MSG_REMAINING_HEADER_SIZE // Message header length.
	cmd.dataBuffer[9] = byte(readAttr)
	cmd.dataBuffer[10] = byte(0)
	cmd.dataBuffer[11] = byte(infoAttr)
	cmd.dataBuffer[12] = byte(errorVerbosityBits(policy.ErrorDetailVerbosity))

	for i := 13; i < 18; i++ {
		cmd.dataBuffer[i] = 0
	}

	cmd.dataOffset = 18
	cmd.WriteInt32(policy.ReadTouchTTLPercent)
	// cmd.WriteInt32(serverTimeout) // TODO: handle argument
	cmd.WriteInt32(0)
	cmd.WriteInt16(int16(fieldCount))
	cmd.WriteInt16(int16(operationCount))
	cmd.dataOffset = int(_MSG_TOTAL_HEADER_SIZE)
}

// Header write for batch single commands.
func (cmd *baseCommand) writeKeyAttr(
	policy Policy,
	key *Key,
	attr *batchAttr,
	filterExp *Expression,
	fieldCount int,
	operationCount int,
) Error {
	cmd.dataOffset = 8
	// Write all header data except total size which must be written last.
	cmd.WriteByte(_MSG_REMAINING_HEADER_SIZE) // Message header length.
	cmd.WriteByte(byte(attr.readAttr))
	cmd.WriteByte(byte(attr.writeAttr))
	cmd.WriteByte(byte(attr.infoAttr))
	cmd.WriteByte(byte(attr.txnAttr))
	cmd.WriteByte(0) // clear the result code
	cmd.WriteUint32(attr.generation)
	cmd.WriteUint32(attr.expiration)
	cmd.WriteInt32(0)
	cmd.WriteInt16(int16(fieldCount))
	cmd.WriteInt16(int16(operationCount))
	cmd.dataOffset = int(_MSG_TOTAL_HEADER_SIZE)

	cmd.writeKeyWithPolicy(policy.GetBasePolicy(), key, attr.hasWrite)

	if filterExp != nil {
		expSize, err := filterExp.size()
		if err != nil {
			return err
		}
		if err := cmd.writeFilterExpression(filterExp, expSize); err != nil {
			return err
		}
	}
	return nil
}

func (cmd *baseCommand) writeKeyWithPolicy(policy *BasePolicy, key *Key, sendDeadline bool) Error {
	if err := cmd.writeKey(key); err != nil {
		return err
	}

	cmd.writeTxn(policy.Txn, sendDeadline)

	if policy.SendKey && key.hasValueToSend() {
		if err := cmd.writeFieldValue(key.userKey, KEY); err != nil {
			return err
		}
	}

	return nil
}

func (cmd *baseCommand) writeKey(key *Key) Error {
	// Write key into buffer.
	if key.namespace != "" {
		cmd.writeFieldString(key.namespace, NAMESPACE)
	}

	if key.setName != "" {
		cmd.writeFieldString(key.setName, TABLE)
	}

	cmd.writeFieldBytes(key.digest[:], DIGEST_RIPE)
	return nil
}

func (cmd *baseCommand) writeOperationForBin(bin *Bin, operation OperationType) Error {
	nameLength, valid := cmd.writeAndValidateBinName(bin.Name)
	if !valid {
		return newError(types.BIN_NAME_TOO_LONG, fmt.Sprintf("Bin name `%s` too long, it cannot be longer than %d bytes.", bin.Name, maxBinNameLength))
	}

	valueLength, err := bin.Value.EstimateSize()
	if err != nil {
		return err
	}

	cmd.WriteInt32(int32(nameLength + valueLength + 4))
	cmd.WriteByte((operation.op))
	cmd.WriteByte((byte(bin.Value.GetType())))
	cmd.WriteByte((byte(0)))
	cmd.WriteByte((byte(nameLength)))
	cmd.dataOffset += nameLength
	_, err = bin.Value.write(cmd)
	return err
}

func (cmd *baseCommand) writeOperationForBinNameAndValue(name string, val any, operation OperationType) Error {
	nameLength, valid := cmd.writeAndValidateBinName(name)
	if !valid {
		return newError(types.BIN_NAME_TOO_LONG, fmt.Sprintf("Bin name `%s` too long, it cannot be longer than %d bytes.", name, maxBinNameLength))
	}

	v, err := newValueOrError(val)
	if err != nil {
		return err
	}

	valueLength, err := v.EstimateSize()
	if err != nil {
		return err
	}

	cmd.WriteInt32(int32(nameLength + valueLength + 4))
	cmd.WriteByte((operation.op))
	cmd.WriteByte((byte(v.GetType())))
	cmd.WriteByte((byte(0)))
	cmd.WriteByte((byte(nameLength)))
	cmd.dataOffset += nameLength
	_, err = v.write(cmd)
	return err
}

func (cmd *baseCommand) writeBatchReadOperations(ops []*Operation, readAttr int) (byte, Error) {
	for _, op := range ops {
		switch op.opType {
		case _READ_HEADER:
			readAttr |= _INFO1_NOBINDATA
		case _READ:
			// Read all bins if no bin is specified.
			if len(op.binName) == 0 {
				readAttr |= _INFO1_GET_ALL
			}
		default:
		}
		if err := cmd.writeOperationForOperation(op); err != nil {
			return byte(readAttr), err
		}
	}

	return byte(readAttr), nil
}

func (cmd *baseCommand) writeOperationForOperation(operation *Operation) Error {
	if operation.hasVector {
		if err := cmd.markVector(); err != nil {
			return err
		}
	}

	nameLength, valid := cmd.writeAndValidateBinName(operation.binName)
	switch operation.opType {
	case _READ, _READ_HEADER, _TOUCH, _DELETE:
		if nameLength > maxBinNameLength {
			return newError(types.BIN_NAME_TOO_LONG, fmt.Sprintf("Bin name `%s` too long, it cannot be longer than %d bytes.", operation.binName, maxBinNameLength))
		}
	case _CDT_READ, _CDT_MODIFY:
		if !valid {
			return newError(types.PARAMETER_ERROR, fmt.Sprintf("binName cannot exceed %d characters", maxBinNameLength))
		}
	default:
		if !valid {
			return newError(types.BIN_NAME_TOO_LONG, fmt.Sprintf("Bin name `%s` too long, it cannot be longer than %d bytes.", operation.binName, maxBinNameLength))
		}
	}

	if operation.encoder == nil {
		valueLength, err := operation.binValue.EstimateSize()
		if err != nil {
			return err
		}

		cmd.WriteInt32(int32(nameLength + valueLength + 4))
		cmd.WriteByte((operation.opType.op))
		cmd.WriteByte((byte(operation.binValue.GetType())))
		cmd.WriteByte((byte(0)))
		cmd.WriteByte((byte(nameLength)))
		cmd.dataOffset += nameLength
		_, err = operation.binValue.write(cmd)
		return err
	}

	valueLength, err := operation.encoder(operation, nil)
	if err != nil {
		return err
	}

	cmd.WriteInt32(int32(nameLength + valueLength + 4))
	cmd.WriteByte((operation.opType.op))
	cmd.WriteByte((byte(ParticleType.BLOB)))
	cmd.WriteByte((byte(0)))
	cmd.WriteByte((byte(nameLength)))
	cmd.dataOffset += nameLength
	_, err = operation.encoder(operation, cmd)
	return err
}

func (cmd *baseCommand) writeOperationForBinName(name string, operation OperationType) Error {
	nameLength, valid := cmd.writeAndValidateBinName(name)
	if !valid {
		return newError(types.BIN_NAME_TOO_LONG, fmt.Sprintf("Bin name `%s` too long, it cannot be longer than %d bytes.", name, maxBinNameLength))
	}

	cmd.WriteInt32(int32(nameLength + 4))
	cmd.WriteByte((operation.op))
	cmd.WriteByte(byte(0))
	cmd.WriteByte(byte(0))
	cmd.WriteByte(byte(nameLength))
	cmd.dataOffset += nameLength
	return nil
}

func (cmd *baseCommand) writeOperationForOperationType(operation OperationType) {
	cmd.WriteInt32(int32(4))
	cmd.WriteByte(operation.op)
	cmd.WriteByte(0)
	cmd.WriteByte(0)
	cmd.WriteByte(0)
}

func (cmd *baseCommand) writeFilterExpression(exp *Expression, expSize int) Error {
	cmd.writeFieldHeader(expSize, FILTER_EXP)
	if _, err := exp.pack(cmd); err != nil {
		return err
	}
	return nil
}

func (cmd *baseCommand) writeFieldValue(value Value, ftype FieldType) Error {
	vlen, err := value.EstimateSize()
	if err != nil {
		return err
	}
	cmd.writeFieldHeader(vlen+1, ftype)
	cmd.WriteByte(byte(value.GetType()))

	_, err = value.write(cmd)
	return err
}

func (cmd *baseCommand) writeFieldVersion(ver uint64) Error {
	cmd.writeFieldHeader(7, RECORD_VERSION)
	Buffer.Uint64ToVersionBytes(ver, cmd.dataBuffer, cmd.dataOffset)
	cmd.dataOffset += 7
	return nil
}

func (cmd *baseCommand) writeFieldLE32(val int, typ FieldType) {
	cmd.writeFieldHeader(4, typ)
	cmd.WriteInt32LittleEndian(uint32(val))
}

func (cmd *baseCommand) writeFieldLE64(val int64, typ FieldType) {
	cmd.writeFieldHeader(8, typ)
	cmd.WriteInt64LittleEndian(uint64(val))
}

func (cmd *baseCommand) writeUdfArgs(value *ValueArray) Error {
	if value != nil {
		vlen, err := value.EstimateSize()
		if err != nil {
			return err
		}
		cmd.writeFieldHeader(vlen, UDF_ARGLIST)
		_, err = value.pack(cmd)
		return err
	}

	cmd.writeFieldHeader(0, UDF_ARGLIST)
	return nil
}

func (cmd *baseCommand) writeFieldInt32(val int32, ftype FieldType) {
	cmd.writeFieldHeader(4, ftype)
	cmd.WriteInt32(val)
}

func (cmd *baseCommand) writeFieldInt64(val int64, ftype FieldType) {
	cmd.writeFieldHeader(8, ftype)
	cmd.WriteInt64(val)
}

func (cmd *baseCommand) writeFieldString(str string, ftype FieldType) {
	flen := copy(cmd.dataBuffer[(cmd.dataOffset+int(_FIELD_HEADER_SIZE)):], str)
	cmd.writeFieldHeader(flen, ftype)
	cmd.dataOffset += flen
}

func (cmd *baseCommand) writeFieldBytes(bytes []byte, ftype FieldType) {
	copy(cmd.dataBuffer[cmd.dataOffset+int(_FIELD_HEADER_SIZE):], bytes)

	cmd.writeFieldHeader(len(bytes), ftype)
	cmd.dataOffset += len(bytes)
}

func (cmd *baseCommand) writeFieldHeader(size int, ftype FieldType) {
	cmd.WriteInt32(int32(size + 1))
	cmd.WriteByte((byte(ftype)))
}

// markVector refuses a vector unless every node in the cluster supports
// vectors. A command without a node has nothing to check against.
func (cmd *baseCommand) markVector() Error {
	if cmd.node != nil && !cmd.node.cluster.supportsVector.Get() {
		return newError(types.PARAMETER_ERROR, "Vector is not supported by all nodes in the cluster")
	}
	return nil
}

func (cmd *baseCommand) begin() {
	cmd.dataOffset = int(_MSG_TOTAL_HEADER_SIZE)
}

func (cmd *baseCommand) sizeBuffer(compress bool) Error {
	return cmd.sizeBufferSz(cmd.dataOffset, compress)
}

func (cmd *baseCommand) validateHeader(header int64) Error {
	msgVersion := (uint64(header) & 0xFF00000000000000) >> 56
	if msgVersion != 2 {
		return newCustomNodeError(cmd.node, types.PARSE_ERROR, fmt.Sprintf("Invalid Message Header: Expected version to be 2, but got %v", msgVersion))
	}

	msgType := (uint64(header) & 0x00FF000000000000) >> 49
	if !(msgType == 1 || msgType == 3 || msgType == 4) {
		return newCustomNodeError(cmd.node, types.PARSE_ERROR, fmt.Sprintf("Invalid Message Header: Expected type to be 1, 3 or 4, but got %v", msgType))
	}

	msgSize := header & 0x0000FFFFFFFFFFFF
	if msgSize > int64(MaxBufferSize) {
		return newCustomNodeError(cmd.node, types.PARSE_ERROR, fmt.Sprintf("Invalid Message Header: Expected size to be under 10MiB, but got %v", msgSize))
	}

	return nil
}

const (
	msgHeaderPad  = 16
	zlibHeaderPad = 2
)

// borrowedBuffer returns the buffer the command borrowed from the pool when
// its request or response outgrew the connection buffer, or nil if the command
// used the connection buffer throughout.
//
// The candidate is dataBufferCompress when set (compression requested, request
// under the threshold), otherwise dataBuffer. A candidate sharing the
// connection buffer's array belongs to the connection.
func (cmd *baseCommand) borrowedBuffer() []byte {
	candidate := cmd.dataBuffer
	if cmd.dataBufferCompress != nil {
		candidate = cmd.dataBufferCompress
	}
	if len(candidate) == 0 || cmd.conn == nil {
		return nil
	}
	if sameArray(candidate, cmd.conn.origDataBuffer) {
		return nil
	}
	return candidate
}

// sameArray reports whether a and b are slices of the same backing array,
// at any offset. Multi commands rely on this: their dataBuffer is
// conn.dataBuffer[head:head+n] from bufferedConn.read.
func sameArray(a, b []byte) bool {
	if cap(a) == 0 || cap(b) == 0 {
		return false
	}
	return &a[:cap(a)][cap(a)-1] == &b[:cap(b)][cap(b)-1]
}

// bufferPool returns the pool the command borrows from and returns to.
func (cmd *baseCommand) bufferPool() bufferPool {
	if cmd.pool != nil {
		return cmd.pool
	}
	return buffPool
}

func (cmd *baseCommand) sizeBufferSz(size int, willCompress bool) Error {

	if willCompress {
		// adds zlib and proto pads to the size of the buffer
		size += msgHeaderPad + zlibHeaderPad
	}

	// Corrupted data streams can result in a huge length.
	// Do a sanity check here.
	if size > MaxBufferSize || size < 0 {
		return newCustomNodeError(cmd.node, types.PARSE_ERROR, fmt.Sprintf("Invalid size for buffer: %d", size))
	}

	if cmd.conn != nil && cmd.conn.buffHist != nil {
		cmd.conn.buffHist.Add(uint64(size))
	}

	if size <= len(cmd.dataBuffer) {
		// don't touch the buffer
		// this is a noop, here to silence the linters
		cmd.dataBuffer = cmd.dataBuffer
	} else if size <= cap(cmd.dataBuffer) {
		cmd.dataBuffer = cmd.dataBuffer[:size]
	} else {
		// not enough space
		cmd.dataBuffer = cmd.bufferPool().Get(size)
	}

	// The trick here to keep a ref to the buffer, and set the buffer itself
	// to a padded version of the original:
	// | Proto Header | Original Compressed Size | compressed message |
	// |    8 Bytes   |          8 Bytes         |                    |
	if willCompress {
		cmd.dataBufferCompress = cmd.dataBuffer
		cmd.dataBuffer = cmd.dataBufferCompress[msgHeaderPad+zlibHeaderPad:]
	}

	return nil
}

func (cmd *baseCommand) end() {
	var proto = int64(cmd.dataOffset-8) | (_CL_MSG_VERSION << 56) | (_AS_MSG_TYPE << 48)
	binary.BigEndian.PutUint64(cmd.dataBuffer[0:], uint64(proto))
}

func (cmd *baseCommand) markCompressed(policy Policy) {
	cmd.compressed = policy.compress()
}

func (cmd *baseCommand) compress() Error {
	if cmd.compressed && cmd.dataOffset > _COMPRESS_THRESHOLD {
		b := bytes.NewBuffer(cmd.dataBufferCompress[msgHeaderPad:])
		b.Reset()
		w := zlib.NewWriter(b)

		// There seems to be a bug either in Go's zlib or in zlibc
		// which messes up a single write block of bigger than 64KB to
		// the deflater.
		// Things work in multiple writes of 64KB though, so this is
		// how we're going to do it.
		i := 0
		const step = 64 * 1024
		for i+step < cmd.dataOffset {
			n, err := w.Write(cmd.dataBuffer[i : i+step])
			i += n
			if err != nil {
				return newErrorAndWrap(err, types.SERIALIZE_ERROR)
			}
		}

		if i < cmd.dataOffset {
			if _, err := w.Write(cmd.dataBuffer[i:cmd.dataOffset]); err != nil {
				return newErrorAndWrap(err, types.SERIALIZE_ERROR)
			}
		}

		// flush
		if err := w.Close(); err != nil {
			return newErrorAndWrap(err, types.SERIALIZE_ERROR)
		}

		compressedSz := b.Len()

		// check if compression ended up inflating the data.
		// If so, the internal buffer has grown and reallocated, try to reuse it.
		// If not possible to reuse it, reallocate a buffer.
		if compressedSz+msgHeaderPad > len(cmd.dataBufferCompress) {
			// compression added to the size of the message
			buf := cmd.bufferPool().Get(compressedSz + msgHeaderPad)
			if n := copy(buf[msgHeaderPad:], b.Bytes()); n < compressedSz {
				return newError(types.SERIALIZE_ERROR)
			}
			cmd.dataBufferCompress = buf
		}

		// Use compressed buffer if compression completed within original buffer size.
		var proto = int64(compressedSz+8) | (_CL_MSG_VERSION << 56) | (_AS_MSG_TYPE_COMPRESSED << 48)
		binary.BigEndian.PutUint64(cmd.dataBufferCompress[0:], uint64(proto))
		binary.BigEndian.PutUint64(cmd.dataBufferCompress[8:], uint64(cmd.dataOffset))

		cmd.dataBuffer = cmd.dataBufferCompress
		cmd.dataOffset = compressedSz + msgHeaderPad
		cmd.dataBufferCompress = nil
	}

	return nil
}

// isCompressed returns the length of the compressed buffer.
// If the buffer is not compressed, the result will be -1
func (cmd *baseCommand) compressedSize() int {
	proto := Buffer.BytesToInt64(cmd.dataBuffer, 0)
	size := proto & 0xFFFFFFFFFFFF

	msgType := (proto >> 48) & 0xff

	if msgType != _AS_MSG_TYPE_COMPRESSED {
		return -1
	}

	return int(size)
}

func (cmd *baseCommand) batchInDoubt(isWrite bool, commandSentCounter int) bool {
	return isWrite && commandSentCounter > 1
}

func (cmd *baseCommand) onInDoubt() {
	// called in write commands if the command execution on server was inDoubt
}

func (cmd *baseCommand) isRead() bool {
	return true
}

///////////////////////////////////////////////////////////////////////////////
//
//	Execute
//
///////////////////////////////////////////////////////////////////////////////

func (cmd *baseCommand) execute(ifc command) Error {
	policy := ifc.getPolicy(ifc).GetBasePolicy()
	deadline := policy.deadline()

	return cmd.executeAt(ifc, policy, deadline, -1)
}

func (cmd *baseCommand) executeIter(ifc command, iter int) Error {
	policy := ifc.getPolicy(ifc).GetBasePolicy()
	deadline := policy.deadline()

	err := cmd.executeAt(ifc, policy, deadline, iter)
	if err != nil && err.IsInDoubt() {
		cmd.onInDoubt()
	}
	return err
}

func (cmd *baseCommand) executeAt(ifc command, policy *BasePolicy, deadline time.Time, iterations int) (errChain Error) {
	// for exponential backoff
	interval := policy.SleepBetweenRetries
	transStart := time.Now()

	notFirstIteration := false
	isClientTimeout := false
	loopCount := 0
	// connWait is set when the last loop only waited for a pooled connection
	// and was not an attempt (Tech Spec §2.3), so the next loop is not a
	// command retry.
	connWait := false
	// An exhausted pool is one failed attempt per call, however many loops
	// the call spends waiting on it.
	exhaustedCounted := false
	failuresBefore := cmd.attemptFailures

	// One metrics_on branch per user API call. Load metricsEnabled at most
	// once here, cache on the command, and never re-check atomics on the hot path.
	// Do not call getNode here — that belongs inside the retry loop.
	// Live counters/histograms stay on Node.stats; cluster only holds enable/sampler
	// flags and a few aggregate counters.
	// Batch node RPCs arrive with metricsSampledSet already true (parent owns
	// command.count / cluster.latency / feature.*).
	if !cmd.metricsSampledSet {
		cmd.metricsSampled = false
		cmd.metricsSampledSet = true
		if cluster := cmd.metricsCluster(); cluster != nil && cluster.metricsEnabled.Load() {
			if !cmd.usageSkip {
				var filter *Expression
				if p := ifc.getPolicy(ifc); p != nil {
					if bp := p.GetBasePolicy(); bp != nil {
						filter = bp.FilterExpression
					}
				}
				cluster.recordUsage(ifc.commandType(), cmd.usageBackground, filter, cmd.usageObjectMapping)
			}
			cmd.metricsSampled = cluster.decideOperationalSample()
			if cmd.metricsSampled {
				cluster.recordCommandCount()
			}
		}
	}
	cmd.splitRows = cmd.metricsSampled && ifc.getNamespace() == nil
	cmd.nsBytes = nsByteSplit{}

	var err Error
	// Execute command until successful, timed out or maximum iterations have been reached.
	for {
		cmd.commandSentCounter++
		loopCount++

		// too many retries
		if (policy.MaxRetries <= 0 && cmd.commandSentCounter > 1) || (policy.MaxRetries > 0 && cmd.commandSentCounter > policy.MaxRetries) {
			if cmd.node != nil && cmd.node.cluster != nil {
				cmd.node.cluster.maxRetriesExceededCount.GetAndIncrement()
			}
			applyTransactionMetrics(cmd.node, ifc.commandType(), transStart, cmd.metricsSampled)
			// Attempts already recorded per failure; do not double-count the synthetic exit.
			return chainErrors(ErrMaxRetriesExceeded.err(), errChain).iter(cmd.commandSentCounter).setInDoubt(ifc.isRead(), cmd.commandSentCounter).setNode(cmd.node)
		}

		// Sleep before trying again, after the first iteration
		if policy.SleepBetweenRetries > 0 && notFirstIteration {
			// Do not sleep if you know you'll wake up after the deadline
			if policy.TotalTimeout > 0 && time.Now().Add(interval).After(deadline) {
				break
			}

			time.Sleep(interval)
			if policy.SleepMultiplier > 1 {
				interval = time.Duration(float64(interval) * policy.SleepMultiplier)
			}
		}

		if notFirstIteration {
			if cmd.metricsSampled && !connWait {
				if cluster := cmd.metricsCluster(); cluster != nil {
					cluster.recordCommandRetry()
				}
			}
			if cmd.node != nil {
				applyTransactionRetryMetrics(cmd.node)
			}

			if !ifc.prepareRetry(ifc, isClientTimeout || (err != nil && err.Matches(types.SERVER_NOT_AVAILABLE))) {
				if bc, ok := ifc.(batcher); ok {
					// Batch may be retried in separate commands.
					if cmd.node != nil {
						alreadyRetried, err := bc.retryBatch(bc, cmd.node.cluster, cmd.commandSentCounter)
						if alreadyRetried {
							// Batch was retried in separate subcommands. Complete this command.
							// Children already recorded attempt failures / latencies for their
							// own RPCs — do not double-count on the parent.
							applyTransactionMetrics(cmd.node, ifc.commandType(), transStart, cmd.metricsSampled)
							if err != nil {
								err = chainErrors(err, errChain).iter(cmd.commandSentCounter).setNode(cmd.node).setInDoubt(ifc.isRead(), cmd.commandSentCounter)
								return err
							}
							return nil
						}

						// chain the errors and retry
						if err != nil {
							errChain = chainErrors(err, errChain).iter(cmd.commandSentCounter).setNode(cmd.node).setInDoubt(ifc.isRead(), cmd.commandSentCounter)
							continue
						}
					}
				}
			}
		}

		// NOTE: This is important to be after the prepareRetry block above
		isClientTimeout = false

		notFirstIteration = true

		// check for command timeout
		if policy.TotalTimeout > 0 && time.Now().After(deadline) {
			break
		}
		// set command node, so when you return a record it has the node
		prevNode := cmd.node
		cmd.node, err = ifc.getNode(ifc)
		if cmd.node == nil || !cmd.node.IsActive() || err != nil {
			isClientTimeout = false

			// chain the errors
			if err != nil {
				errChain = chainErrors(err, errChain).iter(cmd.commandSentCounter).setInDoubt(ifc.isRead(), cmd.commandSentCounter)
			}

			// Node is currently inactive. Retry. Nothing was sent, so keep
			// connWait: a deadline after a pool wait still records its timeout.
			continue
		}
		connWait = false

		// Cached sampler / metrics_on decision from before the retry loop.
		sampled := cmd.metricsSampled

		// Reset RPC timer when the attempt node changes (ns latency is RPC-scoped).
		if sampled && (cmd.rpcStart.IsZero() || prevNode != cmd.node) {
			cmd.rpcStart = time.Now()
		}

		// check if node has encountered too many errors
		if err = cmd.node.validateErrorCount(); err != nil {
			isClientTimeout = false

			applyTransactionErrorMetrics(cmd.node)

			// chain the errors
			errChain = chainErrors(err, errChain).iter(cmd.commandSentCounter).setNode(cmd.node).setInDoubt(ifc.isRead(), cmd.commandSentCounter)
			cmd.recordAttemptFailure(ifc, err, false)

			// Max error rate achieved, try again per policy
			continue
		}

		if sampled {
			cmd.attemptBytesIn = 0
			cmd.attemptBytesOut = 0
			if cmd.splitRows {
				cmd.nsBytes.reset()
			}
			start := time.Now()
			cmd.conn, err = ifc.getConnection(policy)
			// Capture connection acquire time.
			cmd.applyDetailedMetricsConnectionAq(ifc, start)
		} else {
			cmd.conn, err = ifc.getConnection(policy)
		}

		if err != nil {
			isClientTimeout = false

			// chain the errors
			errChain = chainErrors(err, errChain).iter(cmd.commandSentCounter).setNode(cmd.node).setInDoubt(ifc.isRead(), cmd.commandSentCounter)

			applyTransactionErrorMetrics(cmd.node)

			// ErrConnectionPoolEmpty and ErrConnectionPoolExhausted share a
			// result code, and errors.Is matches on the result code, so it
			// cannot tell them apart. noConn keeps that match for the existing
			// control flow; isConstError separates the two for metrics.
			noConn := errors.Is(err, ErrConnectionPoolEmpty)
			poolExhausted := isConstError(err, ErrConnectionPoolExhausted)
			poolEmpty := noConn && !poolExhausted

			if poolExhausted && cmd.node.metricsEnabled() {
				cmd.node.stats.ConnectionsPoolExhausted.IncrementAndGet()
			}

			// ExitFast before commandSentCounter-- so the loop-exit .iter() still
			// maps to Iteration 0 (iter sets Iteration = counter-1).
			if policy.ExitFastOnExhaustedConnectionPool && noConn {
				// The call returns this error: one failed attempt, not a client timeout.
				cmd.recordAttemptFailure(ifc, err, false)
				break
			}

			if noConn {
				// No connection on the first loop can mean wait-for-conn timed out;
				// treat as client timeout for replica selection in prepareRetry.
				if loopCount == 1 {
					isClientTimeout = true
				}
				// if the connection pool is empty, we still haven't tried
				// the command to increase the iteration count.
				cmd.commandSentCounter--
			}
			if poolEmpty {
				// Waiting for a pooled connection is not an attempt (Tech Spec
				// §2.3): nothing was sent, so record no failure, and the next
				// loop is not a command retry.
				connWait = true
				logger.Logger.Debug("Node %s: %s", cmd.node.String(), err.Error())
				continue
			}
			if poolExhausted {
				// The first refusal in this call is its failed attempt; later
				// refusals are the same wait (node.connections.pool.exhausted
				// still counts each one).
				if exhaustedCounted {
					connWait = true
				} else {
					exhaustedCounted = true
					cmd.recordAttemptFailure(ifc, err, false)
				}
				logger.Logger.Debug("Node %s: %s", cmd.node.String(), err.Error())
				continue
			}
			cmd.recordAttemptFailure(ifc, err, isClientTimeout)
			logger.Logger.Debug("Node %s: %s", cmd.node.String(), err.Error())
			continue
		}

		// Assign the connection buffer to the command buffer
		cmd.dataBuffer = cmd.conn.dataBuffer

		// Set command buffer.
		err = ifc.writeBuffer(ifc)

		if err != nil {
			applyTransactionErrorMetrics(cmd.node)

			// chain the errors; nothing was sent on this attempt, so only earlier attempts can leave it in doubt
			err = chainErrors(err, errChain).iter(cmd.commandSentCounter).setNode(cmd.node).setInDoubt(ifc.isRead(), cmd.commandSentCounter-1)

			// All runtime exceptions are considered fatal. Do not retry.
			// Close socket to flush out possible garbage. Do not put back in pool.
			cmd.conn.closeOnError()
			cmd.conn = nil
			applyTransactionMetrics(cmd.node, ifc.commandType(), transStart, cmd.metricsSampled)
			cmd.recordAttemptFailure(ifc, err, false)
			return err
		}

		if _, rawPayload := ifc.(*writePayloadCommand); !rawPayload {
			// Reset timeout in send buffer (destined for server) and socket.
			binary.BigEndian.PutUint32(cmd.dataBuffer[22:], 0)
			if !deadline.IsZero() {
				serverTimeout := time.Until(deadline)
				if serverTimeout < time.Millisecond {
					serverTimeout = time.Millisecond
				}
				binary.BigEndian.PutUint32(cmd.dataBuffer[22:], uint32(serverTimeout/time.Millisecond))
			}

			// now that the deadline has been set in the buffer, compress the contents
			if err = cmd.compress(); err != nil {
				applyTransactionErrorMetrics(cmd.node)
				err = chainErrors(err, errChain).iter(cmd.commandSentCounter).setNode(cmd.node).setInDoubt(ifc.isRead(), cmd.commandSentCounter)
				cmd.recordAttemptFailure(ifc, err, false)
				cmd.conn.closeOnError()
				cmd.conn = nil
				return err
			}
		}

		// Send command.
		cmd.commandWasSent = true
		if sampled {
			start := time.Now()
			var dataSent int
			dataSent, err = cmd.conn.Write(cmd.dataBuffer[:cmd.dataOffset])
			// Capture sent bytes and transmission time.
			cmd.applyDetailedMetricsDataSizeAndLatencyOnWrite(ifc, dataSent, start)
		} else {
			_, err = cmd.conn.Write(cmd.dataBuffer[:cmd.dataOffset])
		}

		if err != nil {
			applyTransactionErrorMetrics(cmd.node)

			// chain the errors
			errChain = chainErrors(err, errChain).iter(cmd.commandSentCounter).setNode(cmd.node).setInDoubt(ifc.isRead(), cmd.commandSentCounter)
			isClientTimeout = isClientOriginTimeout(err)
			cmd.recordAttemptFailure(ifc, err, isClientTimeout)
			// Write IO errors are not client timeouts for prepareRetry (CLIENT-5833).
			isClientTimeout = false
			// try to salvage the connection
			if cmd.conn.salvageConnection && policy.TimeoutDelay > 0 {
				startConnSalvage(ifc, policy.TimeoutDelay, cmd.conn, cmd.node)
			} else {
				// IO errors are considered temporary anomalies. Retry.
				// Close socket to flush out possible garbage. Do not put back in pool.
				cmd.conn.closeOnError()
			}

			cmd.conn = nil

			logger.Logger.Debug("Node %s: %s", cmd.node.String(), err.Error())
			continue
		}

		// Parse results.
		if sampled {
			start := time.Now()
			err = ifc.parseResult(ifc, cmd.conn)
			dataReceived := cmd.conn.totalReceived
			logger.Logger.Debug("Node %s: Received %d bytes, command type: %s", cmd.node.String(), dataReceived, ifc.commandType().String())
			// Capture timing for parsing results and total bytes received from the server.
			cmd.applyDetailedMetricsParsing(ifc, start, dataReceived)
		} else {
			err = ifc.parseResult(ifc, cmd.conn)
		}

		if err != nil {
			applyTransactionErrorMetrics(cmd.node)

			// chain the errors
			errChain = chainErrors(err, errChain).iter(cmd.commandSentCounter).setNode(cmd.node).setInDoubt(ifc.isRead(), cmd.commandSentCounter)

			if deviceOverloadError(err) {
				cmd.node.incrErrorCount()
			}

			if networkError(err) {
				isClientTimeout = isClientOriginTimeout(err)

				if cmd.conn.salvageConnection && policy.TimeoutDelay > 0 {
					// Do not close connection immediately, but give it a chance to recover
					cmd.recordAttemptFailure(ifc, err, isClientTimeout)
					startConnSalvage(ifc, policy.TimeoutDelay, cmd.conn, cmd.node)
					continue
				} else {
					// IO errors are considered temporary anomalies. Retry.
					// Close socket to flush out possible garbage. Do not put back in pool.
					cmd.conn.closeOnError()
				}

				logger.Logger.Debug("Node %s: %s", cmd.node.String(), err.Error())

				// retry only for non-streaming commands
				if !cmd.oneShot {
					cmd.recordAttemptFailure(ifc, err, isClientTimeout)
					cmd.conn = nil
					continue
				}
				// oneShot: fall through; terminal path records once below.
			}

			// close the connection
			// cancelling/closing the batch/multi commands will return an error, which will
			// close the connection to throw away its data and signal the server about the
			// situation. We will not put back the connection in the buffer.
			if ifc.canPutConnBack() && cmd.conn.IsConnected() && KeepConnection(err) {
				// Put connection back in pool.
				cmd.node.PutConnection(cmd.conn)
			} else {
				cmd.conn.closeOnError()
				cmd.conn = nil
			}

			applyTransactionMetrics(cmd.node, ifc.commandType(), transStart, cmd.metricsSampled)
			err = errChain.setInDoubt(ifc.isRead(), cmd.commandSentCounter)
			// Classify from the attempt error (server TIMEOUT vs client socket timeout).
			cmd.recordAttemptFailure(ifc, err, isClientOriginTimeout(errChain))
			return err
		}

		applyTransactionMetrics(cmd.node, ifc.commandType(), transStart, cmd.metricsSampled)
		applySharedLatency(cmd, ifc, transStart)
		applySharedBytesOnSuccess(cmd, ifc)

		// Return a borrowed buffer to the pool. The candidate is decided before
		// the connection buffer is restored and returned only after, so the pool
		// never holds a buffer that is still referenced. The connection's own
		// buffer never qualifies (CLIENT-5514).
		borrowed := cmd.borrowedBuffer()

		cmd.dataBuffer = nil
		cmd.dataBufferCompress = nil
		cmd.conn.dataBuffer = cmd.conn.origDataBuffer

		if borrowed != nil {
			cmd.bufferPool().Put(borrowed)
		}

		// Put connection back in pool.
		ifc.putConnection(cmd.conn)

		// command has completed successfully. Exit method.
		return nil

	}

	// execution timeout — prior attempts already recorded their failures.
	if cmd.node != nil && cmd.node.cluster != nil {
		cmd.node.cluster.totalTimeoutExceededCount.GetAndIncrement()
	}
	if connWait && cmd.attemptFailures == failuresBefore {
		// The deadline passed while waiting for a pooled connection and the
		// call has recorded no failure, so record its client timeout once.
		cmd.recordAttemptFailure(ifc, ErrTimeout.err(), true)
	}
	return chainErrors(ErrTimeout.err(), errChain).iter(cmd.commandSentCounter).setNode(cmd.node).setInDoubt(ifc.isRead(), cmd.commandSentCounter)
}

func (cmd *baseCommand) prepareBuffer(ifc command, deadline time.Time) Error {
	// Set command buffer.
	if err := ifc.writeBuffer(ifc); err != nil {
		return err
	}

	// Reset timeout in send buffer (destined for server) and socket.
	binary.BigEndian.PutUint32(cmd.dataBuffer[22:], 0)
	if !deadline.IsZero() {
		serverTimeout := time.Until(deadline)
		if serverTimeout < time.Millisecond {
			serverTimeout = time.Millisecond
		}
		binary.BigEndian.PutUint32(cmd.dataBuffer[22:], uint32(serverTimeout/time.Millisecond))
	}

	// now that the deadline has been set in the buffer, compress the contents
	return cmd.compress()
}

func (cmd *baseCommand) canPutConnBack() bool {
	return true
}

func (cmd *baseCommand) parseRecordResults(ifc command, receiveSize int) (bool, Error) {
	panic("Abstract method. Should not end up here")
}

func networkError(err Error) bool {
	return err.Matches(types.NETWORK_ERROR, types.TIMEOUT)
}

func deviceOverloadError(err Error) bool {
	return err.Matches(types.DEVICE_OVERLOAD)
}

func applyTransactionMetrics(node *Node, tt commandType, tb time.Time, metricsOn bool) {
	if metricsOn && node != nil {
		applyMetrics(tt, &node.stats, tb)
	}
}

// applyTransactionErrorMetrics updates TransactionErrorCount for Client.Stats().
// Always increments; namespace.* error splits stay sampler-gated.
func applyTransactionErrorMetrics(node *Node) {
	if node != nil {
		node.stats.TransactionErrorCount.GetAndIncrement()
	}
}

// applyTransactionRetryMetrics updates TransactionRetryCount for Client.Stats().
// Always increments; detailed retry metrics stay sampler-gated.
func applyTransactionRetryMetrics(node *Node) {
	if node != nil {
		node.stats.TransactionRetryCount.GetAndIncrement()
	}
}

// commandPathMetrics returns the cached per-call sampler decision.
// executeAt sets metricsSampledSet after a single metricsEnabled load.
func (cmd *baseCommand) commandPathMetrics() bool {
	return cmd.metricsSampled
}

// applySharedLatency records dual latency scopes on command success:
//   - namespace.latency.* from rpcStart (logical RPC/sub-batch, including its retries)
//   - cluster.latency.* from callStart (whole public call, including retries);
//     skipped for batch child RPCs — the coordinator records cluster.latency.batch
func applySharedLatency(cmd *baseCommand, ifc command, callStart time.Time) {
	if cmd == nil || !cmd.metricsSampled {
		return
	}
	ct := ifc.commandType()
	if cmd.node != nil {
		rpcStart := cmd.rpcStart
		if rpcStart.IsZero() {
			rpcStart = callStart
		}
		d := time.Since(rpcStart)
		cmd.forEachNS(ifc, func(ns string) {
			cmd.node.stats.addElapsedForCommand(ns, ct, d)
		})
	}
	if cmd.metricsParentCall {
		return
	}
	if cluster := cmd.metricsCluster(); cluster != nil {
		cluster.addClusterLatency(latencyTypeForCommand(ct), time.Since(callStart))
	}
}

// applySharedBytesOnSuccess commits attemptBytes{In,Out} once the RPC succeeded.
func applySharedBytesOnSuccess(cmd *baseCommand, ifc command) {
	if cmd == nil || !cmd.metricsSampled || cmd.node == nil {
		return
	}
	in, out := cmd.attemptBytesIn, cmd.attemptBytesOut
	if in == 0 && out == 0 {
		return
	}
	if cmd.splitRows && cmd.nsBytes.mixed() {
		cmd.nsBytes.apply(&cmd.node.stats, in, out)
		return
	}
	cmd.forEachNS(ifc, func(ns string) {
		cmd.node.stats.addSharedBytes(ns, in, out)
	})
}

// nsByteSplit holds the row bytes of a sub-batch per namespace, so a
// sub-batch with keys from several namespaces splits its bytes across them in
// proportion to each namespace's row bytes (Tech Spec §2.3). The first row's
// namespace is the command's own; it also takes bytes that belong to no row.
// It allocates only when a second namespace appears.
type nsByteSplit struct {
	seen   bool
	first  nsRowBytes
	others []nsRowBytes
}

type nsRowBytes struct {
	ns      string
	in, out int64
}

func (s *nsByteSplit) row(ns string) *nsRowBytes {
	if !s.seen {
		s.first.ns, s.seen = ns, true
		return &s.first
	}
	if s.first.ns == ns {
		return &s.first
	}
	for i := range s.others {
		if s.others[i].ns == ns {
			return &s.others[i]
		}
	}
	s.others = append(s.others, nsRowBytes{ns: ns})
	return &s.others[len(s.others)-1]
}

func (s *nsByteSplit) addIn(ns string, n int) {
	s.row(ns).in += int64(n)
}

func (s *nsByteSplit) addOut(ns string, n int) {
	s.row(ns).out += int64(n)
}

// recordRowIn records the response bytes of the row that started at
// rowStart. Call it on every path that leaves a fully read row.
func (cmd *baseCommand) recordRowIn(ns string, rowStart int) {
	if cmd.splitRows {
		cmd.nsBytes.addIn(ns, cmd.dataOffset-rowStart)
	}
}

// mixed reports rows from more than one namespace.
func (s *nsByteSplit) mixed() bool {
	return len(s.others) > 0
}

// reset zeroes the counts for a new attempt and keeps the namespaces.
func (s *nsByteSplit) reset() {
	s.first.in, s.first.out = 0, 0
	for i := range s.others {
		s.others[i].in, s.others[i].out = 0, 0
	}
}

// apply adds the attempt's totals to each namespace. Each namespace gets its
// row bytes and the first namespace the rest, so they add up to the totals.
func (s *nsByteSplit) apply(stats *nodeStats, totalIn, totalOut int64) {
	sumIn, sumOut := s.first.in, s.first.out
	for _, r := range s.others {
		sumIn += r.in
		sumOut += r.out
	}
	restIn, restOut := totalIn, totalOut
	for _, r := range s.others {
		in := rowShare(totalIn, r.in, sumIn)
		out := rowShare(totalOut, r.out, sumOut)
		restIn -= in
		restOut -= out
		stats.addSharedBytes(r.ns, in, out)
	}
	stats.addSharedBytes(s.first.ns, restIn, restOut)
}

// rowShare is one namespace's part of total: its row bytes, or a part of
// total in proportion to them when compression makes the rows add up to more
// than total.
func rowShare(total, rows, sum int64) int64 {
	if sum <= total {
		return rows
	}
	return total * rows / sum
}

// metricsCluster returns a cluster pointer already known to the command.
// It never calls getNode — that would put partition resolution on the metrics path.
func (cmd *baseCommand) metricsCluster() *Cluster {
	if cmd.cluster != nil {
		return cmd.cluster
	}
	if cmd.node != nil {
		return cmd.node.cluster
	}
	return nil
}

// forEachNS invokes fn once per distinct namespace on the command.
// Batch getNamespaces iters yield once per key; dedupe so multi-key same-ns
// batches do not N× latency/bytes/error samples. Empty "" is the rollup bucket
// when no namespace is resolved.
func (cmd *baseCommand) forEachNS(ifc command, fn func(string)) {
	if single := ifc.getNamespace(); single != nil {
		fn(*single)
		return
	}
	if nsMap := ifc.getNamespaces(); nsMap != nil {
		// Fast path: single distinct namespace (common for same-ns batches) —
		// avoid allocating a seen map.
		var first string
		var sawFirst bool
		var rest map[string]struct{}
		for ns := range nsMap {
			if !sawFirst {
				first = ns
				sawFirst = true
				continue
			}
			if ns == first {
				continue
			}
			if rest == nil {
				rest = map[string]struct{}{first: {}, ns: {}}
				continue
			}
			rest[ns] = struct{}{}
		}
		if !sawFirst {
			fn("")
			return
		}
		if rest == nil {
			fn(first)
			return
		}
		for ns := range rest {
			fn(ns)
		}
		return
	}
	fn("")
}

// setMetricsChild marks this command as a fan-out child of a public API call
// that already owns command.count / cluster.latency / feature.*. Namespace RPC
// instruments still record when sampled.
func (cmd *baseCommand) setMetricsChild(sampled bool) {
	cmd.metricsParentCall = true
	cmd.metricsSampled = sampled
	cmd.metricsSampledSet = true
	cmd.usageSkip = true
}

// isClientOriginTimeout reports a client-side timeout (socket / total / pool),
// not a server protocol TIMEOUT (fromServer). errors.Is(err, ErrTimeout) alone is
// insufficient because it matches result-code TIMEOUT from either origin.
func isClientOriginTimeout(err Error) bool {
	if err == nil || !err.Matches(types.TIMEOUT, types.QUERY_TIMEOUT) {
		return false
	}
	return !isServerError(err)
}

// isConstError reports whether err is exactly the constant error c: the same
// result code and message. errors.Is matches on the result code alone.
func isConstError(err Error, c *constAerospikeError) bool {
	ae, ok := err.(*AerospikeError)
	return ok && ae.ResultCode == c.ResultCode && ae.msg == c.msg
}

// recordAttemptFailure increments shared namespace.* error/timeout split counters for
// one failed wire/setup attempt (Java SDK-aligned). Call on intermediate failures
// that later succeed via retry as well as terminal failure. Do not record latency
// here (success-only). Detailed ResultCodeCounts still update in parse via
// updateOrInsert.
func (cmd *baseCommand) recordAttemptFailure(ifc command, err Error, clientTimeout bool) {
	if err == nil || !cmd.metricsSampled || cmd.node == nil {
		return
	}
	cmd.attemptFailures++
	if clientTimeout {
		cmd.forEachNS(ifc, func(ns string) {
			cmd.node.stats.addSharedError(ns, types.TIMEOUT, true)
		})
		return
	}
	rc := err.resultCode()
	if rc == types.OK {
		return
	}
	cmd.forEachNS(ifc, func(ns string) {
		cmd.node.stats.addSharedError(ns, rc, false)
	})
}

func applyConnectionRecoveredMetrics(node *Node) {
	if node != nil {
		node.stats.ConnectionsRecovered.GetAndIncrement()
	}
}

// startConnSalvage runs TimeoutDelay drain in the background and tracks the
// live recover_queue_size gauge (in-flight salvage). Matches Java recoverQueue
// / Rust connections_recovering semantics without a central deque.
func startConnSalvage(ifc command, timeoutDelay time.Duration, conn *Connection, node *Node) {
	if conn == nil || node == nil {
		return
	}
	cluster := node.cluster
	if cluster != nil {
		cluster.beginConnectionRecover()
	}
	go func() {
		if cluster != nil {
			defer cluster.endConnectionRecover()
		}
		ifc.salvageConn(timeoutDelay, conn, node)
	}()
}

func applyMetrics(tt commandType, metrics *nodeStats, s time.Time) {
	d := uint64(time.Since(s).Microseconds())
	switch tt {
	case ttGet:
		metrics.GetMetrics.Add(d)
	case ttGetHeader:
		metrics.GetHeaderMetrics.Add(d)
	case ttExists:
		metrics.ExistsMetrics.Add(d)
	case ttPut:
		metrics.PutMetrics.Add(d)
	case ttDelete:
		metrics.DeleteMetrics.Add(d)
	case ttOperate:
		metrics.OperateMetrics.Add(d)
	case ttQuery:
		metrics.QueryMetrics.Add(d)
	case ttScan:
		metrics.ScanMetrics.Add(d)
	case ttUDF:
		metrics.UDFMetrics.Add(d)
	case ttBatchRead:
		metrics.BatchReadMetrics.Add(d)
	case ttBatchWrite:
		metrics.BatchWriteMetrics.Add(d)
	}
}

// TODO: This is not used anywhere. Remove?
func (cmd *baseCommand) parseVersion(fieldCount int) *uint64 {
	var version *uint64

	for i := 0; i < fieldCount; i++ {
		length := Buffer.BytesToInt32(cmd.dataBuffer, cmd.dataOffset)
		cmd.dataOffset += 4

		typ := cmd.dataBuffer[cmd.dataOffset]
		cmd.dataOffset++
		size := length - 1

		if FieldType(typ) == RECORD_VERSION && size == 7 {
			version = Buffer.VersionBytesToUint64(cmd.dataBuffer, cmd.dataOffset)
		}
		cmd.dataOffset += int(size)
	}
	return version
}

// applyDetailedMetricsParsing updates the detailed metrics for parsing time.
// Shared namespace.bytes_in is deferred to applySharedBytesOnSuccess.
func (cmd *baseCommand) applyDetailedMetricsParsing(ifc command, startTime time.Time, dataReceived int64) {
	if cmd.node == nil || !cmd.metricsSampled {
		return
	}
	cmd.attemptBytesIn = dataReceived

	end := uint64(time.Since(startTime).Microseconds())
	ct := ifc.commandType()

	cmd.forEachNS(ifc, func(ns string) {
		arr := cmd.node.stats.getOrCreateMetricsArray(ns)
		cm := cmd.node.stats.getOrCreateCommandMetric(arr, ct)
		cm.Parsing.Add(end)
		cm.BytesReceived.Add(uint64(dataReceived))
	})
}

// applyDetailedMetricsConnectionAq updates the detailed metrics for connection acquire time.
func (cmd *baseCommand) applyDetailedMetricsConnectionAq(ifc command, startTime time.Time) {
	if !cmd.metricsSampled || cmd.node == nil {
		return
	}
	end := uint64(time.Since(startTime).Microseconds())
	ct := ifc.commandType()

	cmd.forEachNS(ifc, func(ns string) {
		arr := cmd.node.stats.getOrCreateMetricsArray(ns)
		cm := cmd.node.stats.getOrCreateCommandMetric(arr, ct)
		cm.ConnectionAq.Add(end)
	})
}

// applyDetailedMetricsDataSizeAndLatencyOnWrite updates detailed phase metrics for
// bytes sent and transmission time. Shared namespace.bytes_out is deferred to
// applySharedBytesOnSuccess.
func (cmd *baseCommand) applyDetailedMetricsDataSizeAndLatencyOnWrite(ifc command, bytesSent int, startTime time.Time) {
	if !cmd.metricsSampled || cmd.node == nil {
		return
	}
	cmd.attemptBytesOut = int64(bytesSent)
	end := uint64(time.Since(startTime).Microseconds())
	ct := ifc.commandType()

	cmd.forEachNS(ifc, func(ns string) {
		arr := cmd.node.stats.getOrCreateMetricsArray(ns)
		cm := cmd.node.stats.getOrCreateCommandMetric(arr, ct)
		cm.BytesSent.Add(uint64(bytesSent))
		cm.Latency.Add(end)
	})
}

func (cmd *baseCommand) writeAndValidateBinName(binName string) (int, bool) {
	// Empty bin names are valid: the server accepts them (notably for
	// single-bin namespaces). Only the maximum length is enforced here, to
	// catch oversized names client-side before the wire round-trip. Java
	// performs no client-side validation; Go keeps the length cap because
	// the wire encodes the name length in a single byte slot.
	nameLength := copy(cmd.dataBuffer[(cmd.dataOffset+int(_OPERATION_HEADER_SIZE)):], binName)
	return nameLength, nameLength <= maxBinNameLength
}
