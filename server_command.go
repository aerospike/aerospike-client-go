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
	"iter"

	"github.com/aerospike/aerospike-client-go/v8/types"
	Buffer "github.com/aerospike/aerospike-client-go/v8/utils/buffer"
)

type serverCommand struct {
	// Deprecated: should not be used and will be removed in future major release.
	taskId uint64
	queryCommand
}

func newServerCommand(node *Node, policy *QueryPolicy, writePolicy *WritePolicy, statement *Statement, taskId uint64, operations []*Operation) *serverCommand {
	// Statement does contain a taskId however we cannot rely on it since the statement might be reused.
	// If TaskId is 0, set it to a new random value and return the same statement. Cannot modify the original
	// statement since user might want to reuse it.
	cmd := &serverCommand{
		queryCommand: *newQueryCommand(node, policy, writePolicy, statement, operations, nil),
		taskId:       taskId,
	}
	cmd.usageBackground = true
	return cmd
}

func (cmd *serverCommand) writeBuffer(ifc command) (err Error) {
	return cmd.setQuery(cmd.policy, cmd.writePolicy, cmd.statement, cmd.taskId, cmd.operations, cmd.writePolicy != nil, nil, false)
}

func (cmd *serverCommand) parseRecordResults(ifc command, receiveSize int) (bool, Error) {
	// Server commands (Query/Execute UDF) should only send back a return code.
	// Keep parsing logic to empty socket buffer just in case server does
	// send records back.
	cmd.dataOffset = 0
	var bval int64

	for cmd.dataOffset < receiveSize {
		if err := cmd.readBytes(int(_MSG_REMAINING_HEADER_SIZE)); err != nil {
			return false, err
		}
		resultCode := types.ResultCode(cmd.dataBuffer[5] & 0xFF)

		// Aggregate metrics
		metricsEnabled := cmd.commandPathMetrics()
		if metricsEnabled {
			cmd.node.stats.updateOrInsert(cmd.getNamespace(), cmd.getNamespaces(), cmd.commandType(), resultCode)
		}

		if resultCode != 0 {
			if resultCode == types.KEY_NOT_FOUND_ERROR {
				return false, nil
			}
			return false, newError(resultCode)
		}

		info3 := int(cmd.dataBuffer[3])

		// If cmd is the end marker of the response, do not proceed further
		if (info3 & _INFO3_LAST) == _INFO3_LAST {
			return false, nil
		}

		fieldCount := int(Buffer.BytesToUint16(cmd.dataBuffer, 18))
		opCount := int(Buffer.BytesToUint16(cmd.dataBuffer, 20))

		if _, err := cmd.parseKey(fieldCount, &bval); err != nil {
			return false, err
		}

		for i := 0; i < opCount; i++ {
			if err := cmd.readBytes(8); err != nil {
				return false, err
			}
			opSize := int(Buffer.BytesToUint32(cmd.dataBuffer, 0))
			nameSize := int(cmd.dataBuffer[7])

			if err := cmd.readBytes(nameSize); err != nil {
				return false, err
			}

			particleBytesSize := opSize - (4 + nameSize)
			if err := cmd.readBytes(particleBytesSize); err != nil {
				return false, err
			}
		}
	}
	return true, nil
}

func (cmd *serverCommand) isRead() bool {
	return true
}

func (cmd *serverCommand) Execute() Error {
	return cmd.execute(cmd)
}

func (cmd *serverCommand) getNamespaces() iter.Seq2[string, uint64] {
	return nil
}

func (cmd *serverCommand) getNamespace() *string {
	return &cmd.namespace
}
