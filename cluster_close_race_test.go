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
	"runtime"
	"sync"
	"testing"

	iatomic "github.com/aerospike/aerospike-client-go/v8/internal/atomic"
)

// Regression for Close vs waitTillStabilized tend: in-place partitionMap.cleanup()
// raced with validate() because the initial tend goroutine is not joined.
func TestClusterCloseDoesNotRacePartitionValidate(t *testing.T) {
	clstr := newTestCluster()
	clstr.tendChannel = make(chan struct{})
	clstr.nodes = *iatomic.NewSyncVal([]*Node{})
	clstr.partitionWriteMap.Set(partitionMap{
		"test": newPartitions(_PARTITIONS, 2, false),
	})

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			_ = clstr.getPartitions().validate()
		}
	}()

	for i := 0; i < 20; i++ {
		runtime.Gosched()
	}
	clstr.Close()
	wg.Wait()

	if len(clstr.getPartitions()) != 0 {
		t.Fatalf("Close should replace the partition map with an empty one")
	}
}
