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
	"time"
)

func (clnt *Client) queryPartitions(policy *QueryPolicy, tracker *partitionTracker, statement *Statement, recordset *Recordset) {
	defer recordset.signalEnd()

	var merger *topKMerger

	if statement.hasTopK() {
		merger = newTopKMerger(statement)
	}

	// for exponential backoff
	interval := policy.SleepBetweenRetries

	var errs Error
	// retriedErrs holds the Top-K errors of every round, reported only if
	// the query gives up.
	var retriedErrs Error
	for {
		list, err := tracker.assignPartitionsToNodes(clnt.Cluster(), statement.Namespace)
		if err == nil {
			// A node can lose Top-K support while the query runs, so each
			// round checks again instead of sending Top-K to that node.
			err = statement.validateTopKCluster(clnt.cluster)
		}
		if err != nil {
			errs = chainErrors(err, errs)
			recordset.sendError(errs)
			tracker.partitionError()
			return
		}

		maxConcurrentNodes := policy.MaxConcurrentNodes
		if maxConcurrentNodes <= 0 {
			maxConcurrentNodes = len(list)
		}

		if recordset.IsActive() {
			weg := newWeightedErrGroup(maxConcurrentNodes)
			for _, nodePartition := range list {
				cmd := newQueryPartitionCommand(policy, tracker, nodePartition, statement, recordset)
				cmd.sendTopK = statement.hasOrderBy()
				cmd.topKMerger = merger
				weg.execute(cmd)
			}
			errs = chainErrors(weg.wait(), errs)
			for _, nodePartition := range list {
				retriedErrs = chainErrors(nodePartition.retriedErr, retriedErrs)
			}
		}

		done, err := tracker.isClusterComplete(clnt.Cluster(), &policy.BasePolicy)
		if !recordset.IsActive() || done || err != nil {
			// Query is complete.
			// The errors of the attempts that were retried are only reported if the
			// query failed. Errors that can't be retried were already sent by the command.
			if err != nil {
				if merger != nil {
					err = chainErrors(err, retriedErrs)
				}
				errs = chainErrors(err, errs)
				tracker.partitionError()
				recordset.sendError(errs)
			} else if merger != nil && errs == nil {
				// A top k missing a failed node's records is not sent.
				sendTopKResults(recordset, merger.results())
			}
			return
		}

		if policy.SleepBetweenRetries > 0 {
			// Sleep before trying again.
			time.Sleep(interval)

			if policy.SleepMultiplier > 1 {
				interval = time.Duration(float64(interval) * policy.SleepMultiplier)
			}
		}

		recordset.resetTaskID()
	}

}

// sendTopKResults sends the ranked records, best first, until the recordset
// is closed.
func sendTopKResults(recordset *Recordset, results []*Result) {
	for _, result := range results {
		select {
		case recordset.records <- result:
		case <-recordset.cancelled:
			return
		}
	}
}
