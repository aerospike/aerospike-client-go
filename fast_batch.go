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
	"sync"

	"github.com/aerospike/aerospike-client-go/v8/types/particle_type"
)

type FastBatch struct {
	namespace string
	set       string
	keys      []Key
	hasher    keyWriter
	entries   []fastEntry
	opBuf     []byte
	cur       FastWrite
	cmds      []*fastBatchCommand
	results   []fastResult
	nCmds     int

	wg     sync.WaitGroup
	errMu  sync.Mutex
	errs   Error
	sem    chan struct{}
	semBuf chan struct{}
}

func NewFastBatch(namespace, set string) *FastBatch {
	return &FastBatch{namespace: namespace, set: set}
}

func (b *FastBatch) Reset() {
	b.keys = b.keys[:0]
	b.entries = b.entries[:0]
	b.opBuf = b.opBuf[:0]
	b.nCmds = 0
	b.results = b.results[:0]
}

func (b *FastBatch) Len() int {
	return len(b.keys)
}

func (b *FastBatch) addKeyBlob(k []byte) int {
	b.beginKey(particleType.BLOB)
	b.hasher.Write(k)
	return b.endKey()
}

func (b *FastBatch) addKeyString(k string) int {
	b.beginKey(particleType.STRING)
	b.hasher.WriteString(k)
	return b.endKey()
}

func (b *FastBatch) beginKey(keyType int) {
	b.hasher.hash.Reset()
	b.hasher.WriteString(b.set)
	b.hasher.WriteByte(byte(keyType))
}

func (b *FastBatch) endKey() int {
	b.keys = append(b.keys, Key{namespace: b.namespace, setName: b.set})
	i := len(b.keys) - 1
	b.hasher.hash.Sum(b.keys[i].digest[:])
	return i
}
