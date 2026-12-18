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
	"encoding/binary"
	"net"
	"testing"

	"github.com/aerospike/aerospike-client-go/v8/types"
)

// batchRow is one response row header with no fields or ops.
func batchRow(resultCode types.ResultCode, info3 int, batchIndex int) []byte {
	row := make([]byte, _MSG_REMAINING_HEADER_SIZE)
	row[0] = byte(_MSG_REMAINING_HEADER_SIZE)
	row[3] = byte(info3)
	row[5] = byte(resultCode)
	binary.BigEndian.PutUint32(row[14:], uint32(batchIndex))
	return row
}

// A row that comes back with an error still counts its bytes against its own
// namespace (Tech Spec §2.3), not the command's.
func TestBatchOperateErrorRowBytesGoToTheirNamespace(t *testing.T) {
	keyA, _ := NewKey("a", "s", 1)
	keyB, _ := NewKey("b", "s", 2)
	records := []BatchRecordIfc{NewBatchRead(nil, keyA, nil), NewBatchRead(nil, keyB, nil)}

	var resp []byte
	resp = append(resp, batchRow(types.KEY_NOT_FOUND_ERROR, 0, 1)...) // b: error path
	resp = append(resp, batchRow(types.OK, 0, 0)...)                  // a: success path
	resp = append(resp, batchRow(types.OK, _INFO3_LAST, 0)...)        // end marker

	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	go func() { _, _ = server.Write(resp) }()

	conn := &Connection{conn: client, dataBuffer: make([]byte, 1024)}
	cmd := newBatchCommandOperate(nil, nil, NewBatchPolicy(), records)
	cmd.attr = &batchAttr{}
	cmd.conn = conn
	cmd.bc = newBufferedConn(conn, len(resp))
	cmd.splitRows = true

	if _, err := cmd.parseRecordResults(&cmd, len(resp)); err != nil {
		t.Fatal(err)
	}

	s := cmd.nsBytes
	if !s.mixed() || s.first.ns != "b" || s.others[0].ns != "a" {
		t.Fatalf("want namespaces b then a, got %+v", s)
	}
	row := int64(_MSG_REMAINING_HEADER_SIZE)
	if s.first.in != row || s.others[0].in != row {
		t.Fatalf("each row counts its own bytes: b=%d a=%d, want %d", s.first.in, s.others[0].in, row)
	}
}
