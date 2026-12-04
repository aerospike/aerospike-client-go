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
	"cmp"
	"container/heap"
	"math"
	"slices"
	"sync"

	ParticleType "github.com/aerospike/aerospike-client-go/v8/types/particle_type"
	Buffer "github.com/aerospike/aerospike-client-go/v8/utils/buffer"
)

// topKMerger keeps the k best records of a Top-K query across nodes and
// retry rounds, ranked the way the server ranks them. Each node sends at most
// its own k best, so the client keeps the global k. It is shared by the
// query's commands and safe for concurrent use.
type topKMerger struct {
	mu             sync.Mutex
	orderBy        orderBySpec  // the bin we rank by
	thenOrderBy    orderBySpec  // the bin that breaks ties on orderBy
	hasThenOrderBy bool         // whether thenOrderBy is used
	limit          int          // k — max records to keep
	heap           []*topKEntry // kept records, worst at the root, Pop evicts
	byDigest       map[[20]byte]*topKEntry
}

// topKEntry is one kept record with its order-by values.
type topKEntry struct {
	result         *Result
	firstValue     orderByValue // value of the orderBy bin
	secondValue    orderByValue // tie-break value: the thenOrderBy bin, when set
	digest         [20]byte
	lastUpdateTime int64 // as the server sent it, or 0 when it sent none
	index          int   // position in the heap
}

// orderByValue is a record's sort key: the value of its order-by bin that
// records are ranked by. isNil means the record has no usable value (the bin
// is missing or holds another type); like the server's NIL, it ranks last in
// either direction.
type orderByValue struct {
	isNil   bool
	integer int64
	float   float64
	blob    []byte
}

func newTopKMerger(statement *Statement) *topKMerger {
	merger := &topKMerger{
		limit:    statement.topK,
		heap:     make([]*topKEntry, 0, statement.topK+1),
		byDigest: make(map[[20]byte]*topKEntry, statement.topK+1),
	}
	if statement.hasOrderBy() {
		merger.orderBy = statement.orderByKeys[0]
	}
	if statement.hasThenOrderBy() {
		merger.thenOrderBy = statement.orderByKeys[1]
		merger.hasThenOrderBy = true
	}
	return merger
}

//-------------------------------------------------------
// Merging
//-------------------------------------------------------

// add offers a record with its last-update time. If the same record is
// offered twice (for example during migrations), the copy that replaces
// decides which one is kept.
func (merger *topKMerger) add(result *Result, lastUpdateTime int64) {
	candidate := topKEntry{result: result, firstValue: orderByValueOf(result.Record, merger.orderBy), lastUpdateTime: lastUpdateTime}
	if merger.hasThenOrderBy {
		candidate.secondValue = orderByValueOf(result.Record, merger.thenOrderBy)
	}
	copy(candidate.digest[:], result.Record.Key.Digest())

	merger.mu.Lock()
	defer merger.mu.Unlock()

	if kept, found := merger.byDigest[candidate.digest]; found {
		if !merger.replaces(&candidate, kept) {
			return
		}
		heap.Remove(merger, kept.index)
		delete(merger.byDigest, kept.digest)
	} else if len(merger.heap) == merger.limit {
		// Already k records: the candidate must rank ahead of the worst
		// (heap[0]) to make the top k, and then takes its place.
		worst := merger.heap[0]
		if !merger.ranksAhead(&candidate, worst) {
			return
		}
		delete(merger.byDigest, worst.digest)
		*worst = candidate
		worst.index = 0
		merger.byDigest[worst.digest] = worst
		heap.Fix(merger, 0)
		return
	}

	entry := new(topKEntry)
	*entry = candidate
	heap.Push(merger, entry)
	merger.byDigest[entry.digest] = entry
}

// admits reports whether add could keep a record with these values now.
func (merger *topKMerger) admits(digest [20]byte, firstValue, secondValue orderByValue) bool {
	candidate := topKEntry{firstValue: firstValue, secondValue: secondValue, digest: digest}

	merger.mu.Lock()
	defer merger.mu.Unlock()

	if _, kept := merger.byDigest[digest]; kept {
		return true
	}
	return len(merger.heap) < merger.limit || merger.ranksAhead(&candidate, merger.heap[0])
}

// results returns the kept records, best first.
func (merger *topKMerger) results() []*Result {
	merger.mu.Lock()
	entries := make([]*topKEntry, len(merger.heap))
	copy(entries, merger.heap)
	merger.mu.Unlock()

	slices.SortFunc(entries, func(left, right *topKEntry) int {
		switch {
		case merger.ranksAhead(left, right):
			return -1
		case merger.ranksAhead(right, left):
			return 1
		}
		return 0
	})

	results := make([]*Result, len(entries))
	for position, entry := range entries {
		results[position] = entry.result
	}
	return results
}

//-------------------------------------------------------
// Reading a Top-K record
//-------------------------------------------------------

type topKRawBin struct {
	particleType int
	nameStart    int
	valueStart   int
	valueEnd     int
}

// mergeTopKRecord drops a record that can't enter the top k before decoding
// its bins.
func (cmd *baseMultiCommand) mergeTopKRecord(key *Key, opCount int, generation, expiration uint32, bval int64) Error {
	if err := cmd.readTopKBins(opCount); err != nil {
		return err
	}
	if !cmd.tracker.allowRecord(cmd.nodePartitions) {
		return nil
	}

	merger := cmd.topKMerger
	if cmd.topKRecordCanBeSkipped() {
		firstValue, err := cmd.topKOrderByValue(merger.orderBy)
		if err != nil {
			return err
		}
		var secondValue orderByValue
		if merger.hasThenOrderBy {
			if secondValue, err = cmd.topKOrderByValue(merger.thenOrderBy); err != nil {
				return err
			}
		}
		if !merger.admits(key.digest, firstValue, secondValue) {
			return nil
		}
	}

	bins, err := cmd.decodeTopKBins()
	if err != nil {
		return err
	}
	merger.add(&Result{Record: newRecord(cmd.node, key, bins, generation, expiration), Err: nil, BVal: &bval}, cmd.lastUpdateTime)
	return nil
}

func (cmd *baseMultiCommand) readTopKBins(opCount int) Error {
	cmd.topKBins = cmd.topKBins[:0]
	cmd.topKBinBytes = cmd.topKBinBytes[:0]

	for i := 0; i < opCount; i++ {
		if err := cmd.readBytes(8); err != nil {
			return err
		}

		opSize := int(Buffer.BytesToUint32(cmd.dataBuffer, 0))
		particleType := int(cmd.dataBuffer[5])
		nameSize := int(cmd.dataBuffer[7])

		if err := cmd.readBytes(nameSize); err != nil {
			return err
		}
		nameStart := len(cmd.topKBinBytes)
		cmd.topKBinBytes = append(cmd.topKBinBytes, cmd.dataBuffer[:nameSize]...)

		particleBytesSize := opSize - (4 + nameSize)
		if err := cmd.readBytes(particleBytesSize); err != nil {
			return err
		}
		valueStart := len(cmd.topKBinBytes)
		cmd.topKBinBytes = append(cmd.topKBinBytes, cmd.dataBuffer[:particleBytesSize]...)

		cmd.topKBins = append(cmd.topKBins, topKRawBin{
			particleType: particleType,
			nameStart:    nameStart,
			valueStart:   valueStart,
			valueEnd:     len(cmd.topKBinBytes),
		})
	}
	return nil
}

// Skipping must not hide a decode error or a repeated order-by bin.
func (cmd *baseMultiCommand) topKRecordCanBeSkipped() bool {
	merger := cmd.topKMerger
	firstCount, secondCount := 0, 0
	for _, bin := range cmd.topKBins {
		if !decodesWithoutError(bin.particleType, cmd.topKBinBytes[bin.valueStart:bin.valueEnd], cmd.rawCDT) {
			return false
		}
		name := cmd.topKBinBytes[bin.nameStart:bin.valueStart]
		if string(name) == merger.orderBy.binName {
			firstCount++
		}
		if merger.hasThenOrderBy && string(name) == merger.thenOrderBy.binName {
			secondCount++
		}
	}
	return firstCount <= 1 && secondCount <= 1
}

func decodesWithoutError(particleType int, value []byte, rawCDT bool) bool {
	switch particleType {
	case ParticleType.NULL, ParticleType.INTEGER, ParticleType.STRING, ParticleType.BLOB,
		ParticleType.PHP_BLOB, ParticleType.BOOL, ParticleType.HLL:
		return true
	case ParticleType.FLOAT:
		return len(value) >= 8
	case ParticleType.VECTOR:
		return validateVectorWire(value) == nil
	case ParticleType.MAP, ParticleType.LIST:
		return rawCDT
	}
	return false
}

func (cmd *baseMultiCommand) topKOrderByValue(spec orderBySpec) (orderByValue, Error) {
	for _, bin := range cmd.topKBins {
		if string(cmd.topKBinBytes[bin.nameStart:bin.valueStart]) != spec.binName {
			continue
		}
		value, err := bytesToParticleRaw(bin.particleType, cmd.topKBinBytes, bin.valueStart, bin.valueEnd-bin.valueStart, cmd.rawCDT)
		if err != nil {
			return orderByValue{}, err
		}
		return orderByValueOfBin(value, spec), nil
	}
	return orderByValue{isNil: true}, nil
}

func (cmd *baseMultiCommand) decodeTopKBins() (BinMap, Error) {
	var bins BinMap
	for _, bin := range cmd.topKBins {
		value, err := bytesToParticleRaw(bin.particleType, cmd.topKBinBytes, bin.valueStart, bin.valueEnd-bin.valueStart, cmd.rawCDT)
		if err != nil {
			return nil, err
		}
		if bins == nil {
			bins = make(BinMap, len(cmd.topKBins))
		}
		addBinValue(bins, string(cmd.topKBinBytes[bin.nameStart:bin.valueStart]), value, cmd.isOperation)
	}
	return bins, nil
}

//-------------------------------------------------------
// Order-by value
//-------------------------------------------------------

// orderByValueOf reads the record's value of one order-by bin. A value of
// any type other than the bin's order-by type is nil.
func orderByValueOf(record *Record, spec orderBySpec) orderByValue {
	return orderByValueOfBin(record.Bins[spec.binName], spec)
}

func orderByValueOfBin(binValue any, spec orderBySpec) orderByValue {
	orderType := spec.orderType

	switch value := binValue.(type) {
	case int:
		if orderType == BinDataTypeInteger {
			return orderByValue{integer: int64(value)}
		}
	case int64:
		if orderType == BinDataTypeInteger {
			return orderByValue{integer: value}
		}
	case float64:
		if orderType == BinDataTypeDouble {
			return orderByValue{float: value}
		}
	case []byte:
		if orderType == BinDataTypeBytes {
			return orderByValue{blob: value}
		}
	}
	return orderByValue{isNil: true}
}

//-------------------------------------------------------
// Ranking
//-------------------------------------------------------

// replaces reports whether candidate, another copy of kept's record, takes
// its place. The later last-update time wins, even when it ranks worse.
// Equal times, including none sent by the server, keep the better-ranked
// copy, or the copy already kept when both rank the same.
func (merger *topKMerger) replaces(candidate, kept *topKEntry) bool {
	if candidate.lastUpdateTime != kept.lastUpdateTime {
		return candidate.lastUpdateTime > kept.lastUpdateTime
	}
	return merger.ranksAhead(candidate, kept)
}

// ranksAhead reports whether entry ranks before other.
//
// The records are compared on the first order-by bin. If they tie, the
// second bin decides. If they still tie, the smaller digest goes first.
//
// For each bin, a record with no usable value ranks last, whether the bin is
// ascending or descending.
func (merger *topKMerger) ranksAhead(entry, other *topKEntry) bool {
	if order := rankOrder(&merger.orderBy, &entry.firstValue, &other.firstValue); order != 0 {
		return order < 0
	}
	if merger.hasThenOrderBy {
		if order := rankOrder(&merger.thenOrderBy, &entry.secondValue, &other.secondValue); order != 0 {
			return order < 0
		}
	}
	return bytes.Compare(entry.digest[:], other.digest[:]) < 0
}

// rankOrder compares value and other on one order-by bin: -1 if value ranks
// ahead, 1 if other does, 0 on a tie. A nil value ranks last in either
// direction.
func rankOrder(spec *orderBySpec, value, other *orderByValue) int {
	if value.isNil != other.isNil {
		if value.isNil {
			return 1
		}
		return -1
	}
	if value.isNil {
		return 0
	}

	comparison := compareValues(spec, value, other)
	if spec.direction == OrderDesc {
		return -comparison
	}
	return comparison
}

// compareValues compares two non-nil values of one order-by bin in ascending
// order, like the server, returning -1, 0 or 1.
func compareValues(spec *orderBySpec, left, right *orderByValue) int {
	switch spec.orderType {
	case BinDataTypeInteger:
		return cmp.Compare(left.integer, right.integer)
	case BinDataTypeDouble:
		return compareFloats(left.float, right.float)
	default:
		return bytes.Compare(left.blob, right.blob)
	}
}

// compareFloats ranks NaN above every number, and -0.0 equal to 0.0.
func compareFloats(left, right float64) int {
	leftIsNaN, rightIsNaN := math.IsNaN(left), math.IsNaN(right)
	switch {
	case leftIsNaN && rightIsNaN:
		return 0
	case leftIsNaN:
		return 1
	case rightIsNaN:
		return -1
	}
	return cmp.Compare(left, right)
}

//-------------------------------------------------------
// heap.Interface over the kept records, with the worst-ranked entry at
// the root. Only called with mu held.
//-------------------------------------------------------

func (merger *topKMerger) Len() int { return len(merger.heap) }

// Less puts the worse-ranked entry nearer the root.
func (merger *topKMerger) Less(left, right int) bool {
	return merger.ranksAhead(merger.heap[right], merger.heap[left])
}

func (merger *topKMerger) Swap(left, right int) {
	merger.heap[left], merger.heap[right] = merger.heap[right], merger.heap[left]
	merger.heap[left].index = left
	merger.heap[right].index = right
}

func (merger *topKMerger) Push(item any) {
	entry := item.(*topKEntry)
	entry.index = len(merger.heap)
	merger.heap = append(merger.heap, entry)
}

func (merger *topKMerger) Pop() any {
	last := len(merger.heap) - 1
	entry := merger.heap[last]
	merger.heap[last] = nil
	merger.heap = merger.heap[:last]
	return entry
}
