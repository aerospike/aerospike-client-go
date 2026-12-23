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
	"testing"
)

const fastBenchKeys = 20

const fastBenchSet = "fastbench"

func fastBenchSetup(b *testing.B) (*Client, []*Key) {
	b.Helper()
	clnt := fastServerClient(b)
	keys := make([]*Key, fastBenchKeys)
	for i := range keys {
		k, err := NewKey(fastNS(), fastBenchSet, fastBlobKey('b', i))
		if err != nil {
			b.Fatal(err)
		}
		keys[i] = k
		if err := clnt.Put(nil, k, BinMap{"a": i, "b": i * 2, "c": []byte("value")}); err != nil {
			b.Fatal(err)
		}
	}
	return clnt, keys
}

// BenchmarkBatchRead reads 20 records, 3 bins each, through BatchGetComplex
// and through ExecuteFast.
func BenchmarkBatchRead(b *testing.B) {
	clnt, keys := fastBenchSetup(b)
	policy := NewBatchPolicy()
	binNames := []string{"a", "b", "c"}

	b.Run("BatchGetComplex", func(b *testing.B) {
		records := make([]*BatchRead, len(keys))
		for i, k := range keys {
			records[i] = NewBatchRead(nil, k, binNames)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := clnt.BatchGetComplex(policy, records); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("ExecuteFast", func(b *testing.B) {
		bins := NewFastBins(binNames...)
		fb := NewFastBatch(fastNS(), fastBenchSet)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			fb.Reset()
			for i := range keys {
				fb.AddReadBlob(fastBlobKey('b', i), bins)
			}
			if err := clnt.ExecuteFast(policy, fb); err != nil {
				b.Fatal(err)
			}
			if _, ok := fb.Bin(0, "a"); !ok {
				b.Fatal("bin a missing")
			}
		}
	})
}

// BenchmarkBatchWrite adds 1 to an int bin on 20 records through
// BatchOperate and through ExecuteFast.
func BenchmarkBatchWrite(b *testing.B) {
	clnt, keys := fastBenchSetup(b)
	policy := NewBatchPolicy()

	b.Run("BatchOperate", func(b *testing.B) {
		records := make([]BatchRecordIfc, len(keys))
		for i, k := range keys {
			records[i] = NewBatchWrite(nil, k, AddOp(NewBin("a", 1)))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := clnt.BatchOperate(policy, records); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("ExecuteFast", func(b *testing.B) {
		wp := NewFastWritePolicy(nil)
		fb := NewFastBatch(fastNS(), fastBenchSet)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			fb.Reset()
			for i := range keys {
				fb.AddWriteBlob(fastBlobKey('b', i), wp).AddInt("a", 1)
			}
			if err := clnt.ExecuteFast(policy, fb); err != nil {
				b.Fatal(err)
			}
		}
	})
}
