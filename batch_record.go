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

	"github.com/aerospike/aerospike-client-go/v8/types"
)

type batchRecordType byte

// Batch command type.
const (
	_BRT_INVALID batchRecordType = iota
	_BRT_BATCH_READ
	_BRT_BATCH_WRITE
	_BRT_BATCH_DELETE
	_BRT_BATCH_UDF
)

// BatchRecordIfc is the interface type to encapsulate BatchRead, BatchWrite and BatchUDF commands.
type BatchRecordIfc interface {
	// Returns the BatchRecord
	BatchRec() *BatchRecord

	key() *Key
	resultCode() types.ResultCode
	isWrite() bool

	prepare()
	setRecord(record *Record)
	setError(node *Node, resultCode types.ResultCode, inDoubt bool, metricsOn bool)
	setErrorWithMsg(node *Node, resultCode types.ResultCode, msg string, inDoubt bool, metricsOn bool)
	chainError(err Error)
	String() string
	getType() batchRecordType
	size(sendKey bool) (int, Error)
	resolveSendKey(parentPolicy *BasePolicy, client *Client) bool
	equals(BatchRecordIfc) bool
}

// BatchRecord encapsulates the Batch key and record result.
type BatchRecord struct {
	// Key.
	Key *Key

	// Record result after batch command has completed.  Will be nil if record was not found
	// or an error occurred. See ResultCode.
	Record *Record

	// ResultCode for this returned record. See types.ResultCode.
	// If not OK, the record will be nil.
	ResultCode types.ResultCode

	// Err encapsulates the possible error chain for this key
	Err Error

	// InDoubt signifies the possibility that the write command may have completed even though an error
	// occurred for this record. This may be the case when a client error occurs (like timeout)
	// after the command was sent to the server.
	InDoubt bool

	// ServerMessage is the formatted server-side error detail (message and/or
	// subcode) for this row, populated when the batch opted into
	// ErrorDetailVerbosity > 0 and the server attached field 45. Empty otherwise.
	ServerMessage string

	// SubCode is the numeric server-supplied subcode for this row (see SubCode*
	// constants in the types package). Defaults to [types.SubCodeNone] (0).
	SubCode types.SubCode

	// ExpTrace is the server-supplied expression build trace for this row, sent
	// only at verbosity 3 on expression build-failure paths. nil when absent.
	ExpTrace *ExpressionTrace

	// Does this command contain a write operation. For internal use only.
	hasWrite bool
}

func newSimpleBatchRecord(key *Key, hasWrite bool) *BatchRecord {
	return &BatchRecord{
		Key:        key,
		ResultCode: types.NO_RESPONSE,
		hasWrite:   hasWrite,
	}
}

func newBatchRecord(key *Key, record *Record, resultCode types.ResultCode, inDoubt, hasWrite bool) *BatchRecord {
	return &BatchRecord{
		Key:        key,
		Record:     record,
		ResultCode: resultCode,
		InDoubt:    inDoubt,
		hasWrite:   hasWrite,
	}
}

// BatchRec returns the embedded batch record in the interface.
func (br *BatchRecord) BatchRec() *BatchRecord {
	return br
}

func (br *BatchRecord) chainError(e Error) {
	br.Err = chainErrors(e, br.Err)
}

func (br *BatchRecord) isWrite() bool {
	return br.hasWrite
}

func (br *BatchRecord) key() *Key {
	return br.Key
}

func (br *BatchRecord) resultCode() types.ResultCode {
	return br.ResultCode
}

// Prepare for upcoming batch call. Reset result fields because this instance might be
// reused. For internal use only.
func (br *BatchRecord) prepare() {
	br.Record = nil
	br.ResultCode = types.NO_RESPONSE
	br.Err = nil
	br.InDoubt = false
	br.ServerMessage = ""
	br.SubCode = types.SubCodeNone
	br.ExpTrace = nil
}

// Set the server-supplied error detail (field 45) for this record. For internal use only.
func (br *BatchRecord) setErrorDetail(message string, subcode types.SubCode, expTrace *ExpressionTrace) {
	br.ServerMessage = message
	br.SubCode = subcode
	br.ExpTrace = expTrace
}

// hasServerErrorDetail reports whether a server-side error detail was captured for this record.
func (br *BatchRecord) hasServerErrorDetail() bool {
	return br.ServerMessage != "" || br.SubCode != types.SubCodeNone || br.ExpTrace != nil
}

// Set record result. For internal use only.
func (br *BatchRecord) setRecord(record *Record) {
	br.Record = record
	br.ResultCode = types.OK
	br.Err = nil
}

// Set error result directly.
func (br *BatchRecord) setRawError(err Error) {
	br.ResultCode = err.resultCode()
	br.InDoubt = err.IsInDoubt()
	br.Err = err

	// Surface any server-supplied error detail (field 45) carried by the error onto
	// this record's structured fields, mirroring the multi-record path's
	// applyErrorDetail. The single-key batch fast-path (executeSingle) routes row
	// failures here via the single-record command API, whose Error already carries
	// the decoded detail; without this copy br.ServerMessage / br.SubCode /
	// br.ExpTrace would stay empty on a one-record batch even with verbosity opted in.
	if ae, ok := err.(*AerospikeError); ok {
		br.ServerMessage = ae.ServerMessage
		br.SubCode = ae.SubCode
		br.ExpTrace = ae.ExpTrace
	}
}

// Set error result. For internal use only.
// metricsOn is the command's metrics_on (sampler) decision — required for
// batch.partial_failure.
func (br *BatchRecord) setError(node *Node, resultCode types.ResultCode, inDoubt bool, metricsOn bool) {
	br.ResultCode = resultCode
	br.InDoubt = inDoubt
	if br.hasServerErrorDetail() {
		br.Err = newServerError(resultCode, br.ServerMessage, br.SubCode, br.ExpTrace).setNode(node).markInDoubtIf(inDoubt)
	} else {
		br.Err = newServerError(resultCode, "", types.SubCodeNone, nil).setNode(node).markInDoubtIf(inDoubt)
	}
	recordBatchPartialFailure(node, resultCode, metricsOn)
}

// Set error result. For internal use only.
func (br *BatchRecord) setErrorWithMsg(node *Node, resultCode types.ResultCode, msg string, inDoubt bool, metricsOn bool) {
	br.ResultCode = resultCode
	br.InDoubt = inDoubt
	// msg is a caller-supplied message (e.g. a UDF FAILURE bin). Fold in any
	// captured server subcode / expression trace for this row alongside it.
	br.Err = newServerError(resultCode, msg, br.SubCode, br.ExpTrace).setNode(node).markInDoubtIf(inDoubt)
	recordBatchPartialFailure(node, resultCode, metricsOn)
}

// recordBatchPartialFailure was historically called from setError on each parse
// attempt. Counting moved to batchExecute completion (once per key per call) so
// pre-send errors and retries do not under/over-count. Kept as a no-op wrapper
// for call sites that still pass metricsOn during parse.
func recordBatchPartialFailure(node *Node, resultCode types.ResultCode, metricsOn bool) {
	_ = node
	_ = resultCode
	_ = metricsOn
}

// maybeBatchPartialFailure increments batch.partial_failure for one key's final
// result when it is not OK / not-found / filtered-out / unanswered.
func maybeBatchPartialFailure(clstr *Cluster, resultCode types.ResultCode) {
	if clstr == nil {
		return
	}
	switch resultCode {
	case types.OK, types.KEY_NOT_FOUND_ERROR, types.FILTERED_OUT, types.NO_RESPONSE:
		return
	}
	clstr.recordBatchPartialFailure()
}

// countBatchPartialFailuresOnce increments batch.partial_failure once per key
// with a non-benign final ResultCode after the user batch completes (sampled).
func countBatchPartialFailuresOnce(clstr *Cluster, cmd batcher) {
	if clstr == nil || cmd == nil {
		return
	}
	switch c := cmd.(type) {
	case *batchIndexCommandGet:
		for _, r := range c.records {
			if r != nil {
				maybeBatchPartialFailure(clstr, r.ResultCode)
			}
		}
	case *batchCommandOperate:
		for _, r := range c.records {
			if r != nil {
				maybeBatchPartialFailure(clstr, r.resultCode())
			}
		}
	case *batchCommandDelete:
		for _, r := range c.records {
			if r != nil {
				maybeBatchPartialFailure(clstr, r.ResultCode)
			}
		}
	case *batchCommandUDF:
		for _, r := range c.records {
			if r != nil {
				maybeBatchPartialFailure(clstr, r.ResultCode)
			}
		}
	case *batchCommandGet:
		for _, r := range c.indexRecords {
			if r != nil {
				maybeBatchPartialFailure(clstr, r.ResultCode)
			}
		}
	}
}

// batchCommandAnyFilter returns a per-record batch filter when the parent
// BatchPolicy has none (one feature.filter.* per public call).
func batchCommandAnyFilter(cmd batcher) *Expression {
	if cmd == nil {
		return nil
	}
	switch c := cmd.(type) {
	case *batchIndexCommandGet:
		for _, r := range c.records {
			if r != nil && r.Policy != nil && r.Policy.FilterExpression != nil {
				return r.Policy.FilterExpression
			}
		}
	case *batchCommandOperate:
		return firstBatchRecordFilter(c.records)
	case *batchCommandDelete:
		if c.batchDeletePolicy != nil {
			return c.batchDeletePolicy.FilterExpression
		}
	case *batchCommandUDF:
		if c.batchUDFPolicy != nil {
			return c.batchUDFPolicy.FilterExpression
		}
	}
	return nil
}

// batchCommandObjectMapping reports a BatchGetObjects call
// (feature.object_mapping.read).
func batchCommandObjectMapping(cmd batcher) objectMappingUsage {
	if c, ok := cmd.(*batchCommandGet); ok && c.objects != nil {
		return objectMappingRead
	}
	return objectMappingNone
}

func firstBatchRecordFilter(records []BatchRecordIfc) *Expression {
	for _, r := range records {
		if f := batchRecordFilterExpression(r); f != nil {
			return f
		}
	}
	return nil
}

func batchRecordFilterExpression(r BatchRecordIfc) *Expression {
	switch v := r.(type) {
	case *BatchRead:
		if v.Policy != nil {
			return v.Policy.FilterExpression
		}
	case *BatchWrite:
		if v.Policy != nil {
			return v.Policy.FilterExpression
		}
	case *BatchDelete:
		if v.Policy != nil {
			return v.Policy.FilterExpression
		}
	case *BatchUDF:
		if v.Policy != nil {
			return v.Policy.FilterExpression
		}
	}
	return nil
}

// String implements the Stringer interface.
func (br *BatchRecord) String() string {
	return fmt.Sprintf("Key: %s, Record: %s, ResultCode: %s, InDoubt: %t, Err: %v", br.Key, br.Record, br.ResultCode.String(), br.InDoubt, br.Err)
}

func (br *BatchRecord) equals(other BatchRecordIfc) bool {
	return false
}

// Return batch command type. For internal use only.
func (br *BatchRecord) getType() batchRecordType {
	return _BRT_INVALID
}

// Return wire protocol size. For internal use only.
func (br *BatchRecord) size(sendKey bool) (int, Error) {
	panic(unreachable)
}

// resolveSendKey: reads (and any type not overriding this) never send the key. For internal use only.
func (br *BatchRecord) resolveSendKey(parentPolicy *BasePolicy, client *Client) bool {
	return false
}
