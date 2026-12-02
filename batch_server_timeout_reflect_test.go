//go:build !as_performance && !app_engine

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

package aerospike_test

import (
	as "github.com/aerospike/aerospike-client-go/v8"
)

const batchGetObjectsSupported = true

type serverTimeoutObject struct {
	Value int `as:"value"`
}

func batchGetObjectsForServerTimeout(c *as.Client, policy *as.BatchPolicy, keys []*as.Key) as.Error {
	objects := make([]any, len(keys))
	for i := range objects {
		objects[i] = &serverTimeoutObject{}
	}
	_, err := c.BatchGetObjects(policy, keys, objects)
	return err
}
