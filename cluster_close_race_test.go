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
	"testing"
	"time"

	iatomic "github.com/aerospike/aerospike-client-go/v8/internal/atomic"
)

// Regression for Close vs the startup tend: waitTillStabilized's tend is not
// joined by Close, so it may still be in partitionMap.validate(). Close must
// wait for initTendsDone before cleanup() clears the table in place.
func TestClusterCloseDoesNotRacePartitionValidate(t *testing.T) {
	clstr := newTestCluster()
	clstr.tendChannel = make(chan struct{})
	clstr.nodes = *iatomic.NewSyncVal([]*Node{})
	clstr.partitionWriteMap.Set(partitionMap{
		"test": newPartitions(_PARTITIONS, 2, false),
	})

	// Stand in for the startup tend.
	initTendsDone := make(chan struct{})
	clstr.initTendsDone = initTendsDone
	go func() {
		defer close(initTendsDone)
		for i := 0; i < 500; i++ {
			_ = clstr.getPartitions().validate()
		}
	}()

	for i := 0; i < 20; i++ {
		runtime.Gosched()
	}
	clstr.Close()
	<-initTendsDone

	// The release closes the translator right after cleanup(); wait on that
	// flag rather than read the table while cleanup() may be clearing it.
	deadline := time.Now().Add(5 * time.Second)
	for !clstr.translatorClosed.Get() {
		if time.Now().After(deadline) {
			t.Fatal("Close should release the partition table once the startup tends end")
		}
		time.Sleep(time.Millisecond)
	}
	if len(clstr.getPartitions()) != 0 {
		t.Fatal("Close should clean the partition table")
	}
}
