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
	"iter"
	"math/rand"
	"reflect"
	"time"

	"github.com/aerospike/aerospike-client-go/v8/types"
	Buffer "github.com/aerospike/aerospike-client-go/v8/utils/buffer"
)

type baseMultiCommand struct {
	baseCommand

	rawCDT bool

	namespace string
	recordset *Recordset

	isOperation bool

	// Used in correct Scans/Queries
	tracker        *partitionTracker
	nodePartitions *nodePartitions

	// topKMerger collects the records of a Top-K query instead of the recordset.
	topKMerger *topKMerger

	// lastUpdateTime is the current Top-K record's last-update time, or 0 when
	// the server sent none. Reset at the start of each parseKey.
	lastUpdateTime int64

	// The current Top-K record's raw bins, reused for every record.
	topKBins     []topKRawBin
	topKBinBytes []byte

	terminationErrorType types.ResultCode

	resObjType     reflect.Type
	resObjMappings map[string][]int
	selectCases    []reflect.SelectCase

	bc bufferedConn

	// Server error detail captured from the current record's ERROR_MESSAGE field
	// (field 45), populated when the batch opted into ErrorDetailVerbosity > 0.
	// Reset at the start of each per-record field walk (parseVersion/skipKey) and
	// consumed by the per-record setError via applyErrorDetail.
	serverMessage  string
	serverSubcode  types.SubCode
	serverExpTrace *ExpressionTrace
}

// resetServerErrorDetail clears any per-record error detail captured for a prior
// record. Called at the start of each record's field walk so a record without a
// field-45 detail does not inherit the previous record's.
func (cmd *baseMultiCommand) resetServerErrorDetail() {
	cmd.serverMessage = ""
	cmd.serverSubcode = types.SubCodeNone
	cmd.serverExpTrace = nil
}

// captureErrorDetail decodes the ERROR_MESSAGE field (field 45) msgpack payload
// for the current record. After readBytes(fieldlen), the field type sits at
// cmd.dataBuffer[0] and the msgpack payload at cmd.dataBuffer[1 : size+1], so it
// reuses the single-record error-detail decoder over the same buffer.
func (cmd *baseMultiCommand) captureErrorDetail(size int) {
	rp := &recordParser{cmd: &cmd.baseCommand, serverSubcode: types.SubCodeNone}
	cmd.serverMessage = rp.parseErrorDetails(1, size)
	cmd.serverSubcode = rp.serverSubcode
	cmd.serverExpTrace = rp.expTrace
}

// capturedServerError builds the error for a reply the caller is about to abort
// on, carrying whatever field-45 detail the field walk already captured. Callers
// that bail on a non-OK result code must route through here rather than
// constructing a bare error, or the server's message and expression trace are
// lost. Use only where the field section has already been walked.
// Sets the node directly rather than going through newNodeError, which copies
// and wraps: wrapping the error in itself would render the message twice.
func (cmd *baseMultiCommand) capturedServerError(resultCode types.ResultCode) Error {
	err := newServerError(resultCode, cmd.serverMessage, cmd.serverSubcode, cmd.serverExpTrace)
	err.setNode(cmd.node)
	return err
}

// serverErrorWithDetail is capturedServerError for callers that abort *before*
// walking the field section: it walks first so the detail is not discarded. A
// malformed field section must not mask the server's result code.
func (cmd *baseMultiCommand) serverErrorWithDetail(resultCode types.ResultCode, fieldCount int) Error {
	if ferr := cmd.skipKey(fieldCount); ferr != nil {
		cmd.resetServerErrorDetail()
	}

	return cmd.capturedServerError(resultCode)
}

// applyErrorDetail copies the captured per-record error detail onto the batch
// record so a subsequent setError/setErrorWithMsg surfaces the server subcode,
// message, and expression trace. A record without a field-45 detail receives the
// cleared (empty) values.
func (cmd *baseMultiCommand) applyErrorDetail(br *BatchRecord) {
	br.ServerMessage = cmd.serverMessage
	br.SubCode = cmd.serverSubcode
	br.ExpTrace = cmd.serverExpTrace
}

var multiObjectParser func(
	cmd *baseMultiCommand,
	obj reflect.Value,
	opCount int,
	fieldCount int,
	generation uint32,
	expiration uint32,
) Error

var prepareReflectionData func(cmd *baseMultiCommand)

func newMultiCommand(node *Node, recordset *Recordset, isOperation bool) *baseMultiCommand {
	cmd := &baseMultiCommand{
		baseCommand: baseCommand{
			node:    node,
			cluster: nodeCluster(node),
		},
		recordset:   recordset,
		isOperation: isOperation,
	}

	if prepareReflectionData != nil {
		prepareReflectionData(cmd)
	}
	return cmd
}

func newStreamingMultiCommand(node *Node, recordset *Recordset, namespace string, isOperation bool) *baseMultiCommand {
	cmd := &baseMultiCommand{
		baseCommand: baseCommand{
			node:    node,
			cluster: nodeCluster(node),
			oneShot: true,
		},
		namespace:   namespace,
		recordset:   recordset,
		isOperation: isOperation,
	}

	if prepareReflectionData != nil {
		prepareReflectionData(cmd)
	}
	return cmd
}

func nodeCluster(node *Node) *Cluster {
	if node == nil {
		return nil
	}
	return node.cluster
}

func newCorrectStreamingMultiCommand(recordset *Recordset, namespace string) *baseMultiCommand {
	cmd := &baseMultiCommand{
		baseCommand: baseCommand{
			oneShot: true,
		},
		namespace: namespace,
		recordset: recordset,
	}

	if prepareReflectionData != nil {
		prepareReflectionData(cmd)
	}
	return cmd
}

func (cmd *baseMultiCommand) getNode(ifc command) (*Node, Error) {
	return cmd.node, nil
}

func (cmd *baseMultiCommand) prepareRetry(ifc command, isTimeout bool) bool {
	return false
}

func (cmd *baseMultiCommand) getConnection(policy Policy) (*Connection, Error) {
	return cmd.node.getConnectionWithHint(policy.GetBasePolicy().TotalTimeout, policy.GetBasePolicy().SocketTimeout, byte(rand.Int63()&0xff), policy.GetBasePolicy().TimeoutDelay)
}

func (cmd *baseMultiCommand) putConnection(conn *Connection) {
	cmd.node.putConnectionWithHint(conn, byte(rand.Int63()&0xff))
}

func (cmd *baseMultiCommand) parseResult(ifc command, conn *Connection) Error {
	// Read socket into receive buffer one record at a time.  Do not read entire receive size
	// because the receive buffer would be too big.
	status := true

	var err Error

	cmd.bc = newBufferedConn(conn, 0)
	for status {
		if err = cmd.conn.initInflater(false, 0); err != nil {
			return newError(types.PARSE_ERROR, "Error setting up zlib inflater:", err.Error()).setNode(cmd.node)
		}
		cmd.bc.reset(8)

		// Read header.
		if cmd.dataBuffer, err = cmd.bc.read(8); err != nil {
			return err
		}

		proto := Buffer.BytesToInt64(cmd.dataBuffer, 0)
		receiveSize := int(proto & 0xFFFFFFFFFFFF)
		if receiveSize <= 0 {
			continue
		}

		if compressedSize := cmd.compressedSize(); compressedSize > 0 {
			cmd.bc.reset(8)
			// Read header.
			if cmd.dataBuffer, err = cmd.bc.read(8); err != nil {
				return err
			}

			receiveSize = int(Buffer.BytesToInt64(cmd.dataBuffer, 0)) - 8
			if err = cmd.conn.initInflater(true, compressedSize-8); err != nil {
				return newError(types.PARSE_ERROR, fmt.Sprintf("Error setting up zlib inflater for size `%d`: %s", compressedSize-8, err.Error())).setNode(cmd.node)
			}

			// getting compressed received size
			cmd.receiveSize = int64(receiveSize)

			// read the first 8 bytes
			cmd.bc.reset(8)
			if cmd.dataBuffer, err = cmd.bc.read(8); err != nil {
				return err
			}
		} else {
			// getting un-compressed received size
			cmd.receiveSize = int64(receiveSize)
		}

		// Validate header to make sure we are at the beginning of a message
		proto = Buffer.BytesToInt64(cmd.dataBuffer, 0)
		if err = cmd.validateHeader(proto); err != nil {
			return err
		}

		if receiveSize > 0 {
			cmd.bc.reset(receiveSize)

			status, err = ifc.parseRecordResults(ifc, receiveSize)
			if err != nil {
				cmd.bc.drainConn()
				return err
			}
		} else {
			status = false
		}
	}

	// if the buffer has been resized, put it back so that it will be reassigned to the connection.
	cmd.dataBuffer = cmd.bc.buf()

	return nil
}

func (cmd *baseMultiCommand) parseKey(fieldCount int, bval *int64) (*Key, Error) {
	var digest [20]byte
	var namespace, setName string
	var userKey Value
	var err Error

	cmd.lastUpdateTime = 0

	for i := 0; i < fieldCount; i++ {
		if err = cmd.readBytes(4); err != nil {
			return nil, err
		}

		fieldlen := int(Buffer.BytesToUint32(cmd.dataBuffer, 0))
		if err = cmd.readBytes(fieldlen); err != nil {
			return nil, err
		}

		fieldtype := FieldType(cmd.dataBuffer[0])
		size := fieldlen - 1

		switch fieldtype {
		case DIGEST_RIPE:
			copy(digest[:], cmd.dataBuffer[1:size+1])
		case NAMESPACE:
			namespace = string(cmd.dataBuffer[1 : size+1])
		case TABLE:
			setName = string(cmd.dataBuffer[1 : size+1])
		case KEY:
			if userKey, err = bytesToKeyValue(int(cmd.dataBuffer[1]), cmd.dataBuffer, 2, size-1); err != nil {
				return nil, err.setNode(cmd.node)
			}
		case BVAL_ARRAY:
			if bval != nil {
				v := Buffer.LittleBytesToInt64(cmd.dataBuffer, 1)
				*bval = v
			}
		case LAST_UPDATE_TIME:
			if cmd.topKMerger != nil {
				if size != 8 {
					return nil, newError(types.PARSE_ERROR, fmt.Sprintf("Last-update time field has invalid size: %d", size)).setNode(cmd.node)
				}
				cmd.lastUpdateTime = Buffer.BytesToInt64(cmd.dataBuffer, 1)
			}
		}
	}

	return &Key{namespace: namespace, setName: setName, digest: digest, userKey: userKey}, nil
}

func (cmd *baseMultiCommand) parseVersion(fieldCount int) (*uint64, Error) {
	var version *uint64
	cmd.resetServerErrorDetail()

	for i := 0; i < fieldCount; i++ {
		if err := cmd.readBytes(4); err != nil {
			return nil, err
		}

		fieldlen := int(Buffer.BytesToUint32(cmd.dataBuffer, 0))
		if err := cmd.readBytes(fieldlen); err != nil {
			return nil, err
		}

		fieldType := FieldType(cmd.dataBuffer[0])
		size := fieldlen - 1

		if fieldType == RECORD_VERSION && size == 7 {
			version = Buffer.VersionBytesToUint64(cmd.dataBuffer, 1)
		} else if fieldType == ERROR_MESSAGE && size > 0 {
			cmd.captureErrorDetail(size)
		}
	}
	return version, nil
}

func (cmd *baseMultiCommand) parseFieldsRead(fieldCount int, key *Key) (err Error) {
	if cmd.txn != nil {
		version, err := cmd.parseVersion(fieldCount)
		if err != nil {
			return err
		}
		cmd.txn.OnRead(key, version)
		return nil
	} else {
		return cmd.skipKey(fieldCount)
	}
}

func (cmd *baseMultiCommand) parseFieldsBatch(resultCode types.ResultCode, fieldCount int, br BatchRecordIfc) (err Error) {
	if cmd.txn != nil {
		version, err := cmd.parseVersion(fieldCount)
		if err != nil {
			return err
		}

		if br.BatchRec().hasWrite {
			cmd.txn.OnWrite(br.BatchRec().Key, version, resultCode)
		} else {
			cmd.txn.OnRead(br.BatchRec().Key, version)
		}
	} else {
		if err := cmd.skipKey(fieldCount); err != nil {
			return err
		}
	}

	// Surface any per-row error detail (field 45) captured during the field walk.
	cmd.applyErrorDetail(br.BatchRec())
	return nil
}

func (cmd *baseMultiCommand) parseFieldsWrite(resultCode types.ResultCode, fieldCount int, key *Key) (err Error) {
	if cmd.txn != nil {
		version, err := cmd.parseVersion(fieldCount)
		if err != nil {
			return err
		}

		cmd.txn.OnWrite(key, version, resultCode)
		return nil
	}
	return cmd.skipKey(fieldCount)
}

func (cmd *baseMultiCommand) skipKey(fieldCount int) (err Error) {
	cmd.resetServerErrorDetail()
	for i := 0; i < fieldCount; i++ {
		if err = cmd.readBytes(4); err != nil {
			return err
		}

		fieldlen := int(Buffer.BytesToUint32(cmd.dataBuffer, 0))
		if err = cmd.readBytes(fieldlen); err != nil {
			return err
		}

		if FieldType(cmd.dataBuffer[0]) == ERROR_MESSAGE {
			if size := fieldlen - 1; size > 0 {
				cmd.captureErrorDetail(size)
			}
		}
	}

	return nil
}

func (cmd *baseMultiCommand) readBytes(length int) (err Error) {
	// Corrupted data streams can result in a huge length.
	// Do a sanity check here.
	if length > MaxBufferSize || length < 0 {
		return newError(types.PARSE_ERROR, fmt.Sprintf("Invalid readBytes length: %d", length)).setNode(cmd.node)
	}

	cmd.dataBuffer, err = cmd.bc.read(length)
	if err != nil {
		return err
	}
	cmd.dataOffset += length

	return nil
}

// addBinValue sets a bin's value, collecting repeated values of an operation
// query into OpResults.
func addBinValue(bins BinMap, name string, value any, isOperation bool) {
	if !isOperation {
		bins[name] = value
		return
	}
	if existingValue, exists := bins[name]; exists {
		if opResults, isOpResults := existingValue.(OpResults); isOpResults {
			bins[name] = append(opResults, value)
		} else {
			bins[name] = OpResults{existingValue, value}
		}
	} else {
		bins[name] = value
	}
}

func (cmd *baseMultiCommand) parseRecordResults(ifc command, receiveSize int) (bool, Error) {
	// Read/parse remaining message bytes one record at a time.
	cmd.dataOffset = 0

	for cmd.dataOffset < receiveSize {
		if err := cmd.readBytes(int(_MSG_REMAINING_HEADER_SIZE)); err != nil {
			err = newNodeError(cmd.node, err)
			return false, err
		}
		resultCode := types.ResultCode(cmd.dataBuffer[5] & 0xFF)

		// Aggregate metrics
		metricsEnabled := cmd.commandPathMetrics()
		if metricsEnabled {
			cmd.node.stats.updateOrInsert(cmd.getNamespace(), cmd.getNamespaces(), ifc.commandType(), resultCode)
		}

		info3 := int(cmd.dataBuffer[3])

		// A result code on a PARTITION_DONE reply is a partition-level error, handled below.
		if resultCode != 0 && (info3&_INFO3_PARTITION_DONE) == 0 {
			if resultCode == types.KEY_NOT_FOUND_ERROR || resultCode == types.FILTERED_OUT {
				return false, nil
			}

			// A query/scan start-failure reply carries its error detail in this
			// same record-shaped message. A malformed field section must not
			// mask the server's result code.
			fieldCount := int(Buffer.BytesToUint16(cmd.dataBuffer, 18))
			if ferr := cmd.skipKey(fieldCount); ferr != nil {
				cmd.resetServerErrorDetail()
			}

			// newNodeError, not setNode: this path wrapped before error detail
			// was added here, and that shape is preserved.
			err := newServerError(resultCode, cmd.serverMessage, cmd.serverSubcode, cmd.serverExpTrace)
			return false, newNodeError(cmd.node, err)
		}

		// If cmd is the end marker of the response, do not proceed further
		if (info3 & _INFO3_LAST) == _INFO3_LAST {
			return false, nil
		}

		generation := Buffer.BytesToUint32(cmd.dataBuffer, 6)
		expiration := types.TTL(Buffer.BytesToUint32(cmd.dataBuffer, 10))
		fieldCount := int(Buffer.BytesToUint16(cmd.dataBuffer, 18))
		opCount := int(Buffer.BytesToUint16(cmd.dataBuffer, 20))

		var bval int64
		key, err := cmd.parseKey(fieldCount, &bval)
		if err != nil {
			err = newNodeError(cmd.node, err)
			return false, err
		}

		// Partition is done, don't go further
		if (info3 & _INFO3_PARTITION_DONE) != 0 {
			// When an error code is received, mark partition as unavailable
			// for the current round. Unavailable partitions will be retried
			// in the next round. Generation is overloaded as partitionId.
			if resultCode != 0 && cmd.tracker != nil {
				cmd.tracker.partitionUnavailable(cmd.nodePartitions, int(generation))
			}
			continue
		}

		// Top-K records arrive best first, not in digest order, so they set no
		// resume point: a retried partition is scanned again and the merger
		// drops the duplicates.
		if cmd.topKMerger != nil && cmd.selectCases == nil {
			if err := cmd.mergeTopKRecord(key, opCount, generation, expiration, bval); err != nil {
				return false, newNodeError(cmd.node, err)
			}
			continue
		}

		// if there is a recordset, process the record traditionally
		// otherwise, it is supposed to be a record channel
		if cmd.selectCases == nil {
			// Parse bins.
			var bins BinMap

			for i := 0; i < opCount; i++ {
				if err = cmd.readBytes(8); err != nil {
					return false, newNodeError(cmd.node, err)
				}

				opSize := int(Buffer.BytesToUint32(cmd.dataBuffer, 0))
				particleType := int(cmd.dataBuffer[5])
				nameSize := int(cmd.dataBuffer[7])

				if err = cmd.readBytes(nameSize); err != nil {
					return false, newNodeError(cmd.node, err)
				}
				name := string(cmd.dataBuffer[:nameSize])

				particleBytesSize := opSize - (4 + nameSize)
				if err = cmd.readBytes(particleBytesSize); err != nil {
					return false, newNodeError(cmd.node, err)
				}
				value, err := bytesToParticleRaw(particleType, cmd.dataBuffer, 0, particleBytesSize, cmd.rawCDT)
				if err != nil {
					return false, newNodeError(cmd.node, err)
				}

				if bins == nil {
					bins = make(BinMap, opCount)
				}
				addBinValue(bins, name, value, cmd.isOperation)
			}

			if !cmd.tracker.allowRecord(cmd.nodePartitions) {
				continue
			}

			// If the channel is full and it blocks, we don't want this command to
			// block forever, or panic in case the channel is closed in the meantime.
			select {
			// send back the result on the async channel
			case cmd.recordset.records <- &Result{Record: newRecord(cmd.node, key, bins, generation, expiration), Err: nil, BVal: &bval}:
			case <-cmd.recordset.cancelled:
				switch cmd.terminationErrorType {
				case types.SCAN_TERMINATED:
					return false, ErrScanTerminated.err().setNode(cmd.node)
				case types.QUERY_TERMINATED:
					return false, ErrQueryTerminated.err().setNode(cmd.node)
				default:
					return false, newError(cmd.terminationErrorType).setNode(cmd.node)
				}
			}
		} else if multiObjectParser != nil {
			obj := reflect.New(cmd.resObjType)
			if err := multiObjectParser(cmd, obj, opCount, fieldCount, generation, expiration); err != nil {
				err = newNodeError(cmd.node, err)
				return false, err
			}

			if !cmd.tracker.allowRecord(cmd.nodePartitions) {
				continue
			}

			// set the object to send
			cmd.selectCases[0].Send = obj

			chosen, _, _ := reflect.Select(cmd.selectCases)
			switch chosen {
			case 0: // object sent
			case 1: // cancel channel is closed
				return false, newError(cmd.terminationErrorType).setNode(cmd.node)
			}
		}

		if fieldCount > 0 && cmd.tracker != nil {
			// only if there is key returned. Commands like QueryAggregate do not return keys
			if cmd.terminationErrorType == types.SCAN_TERMINATED {
				cmd.tracker.setDigest(cmd.nodePartitions, key)
			} else {
				cmd.tracker.setLast(cmd.nodePartitions, key, &bval)
			}
		}
	}

	return true, nil
}

func (cmd *baseMultiCommand) canPutConnBack() bool {
	return false
}

func (cmd *baseMultiCommand) execute(ifc command) Error {

	/***************************************************************************
	IMPORTANT: 	No need to send the error here to the recordset.Error channel.
				It is being sent from the downstream command from the result
				returned from the function.
	****************************************************************************/

	return cmd.baseCommand.execute(ifc)
}

func (cmd *baseMultiCommand) getNamespaces() iter.Seq2[string, uint64] {
	return nil
}

func (cmd *baseMultiCommand) getNamespace() *string {
	return &cmd.namespace
}

func (cmd *baseMultiCommand) salvageConn(timeoutDelay time.Duration, conn *Connection, node *Node) {
	conn.closeOnError()
}
