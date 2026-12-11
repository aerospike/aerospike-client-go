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

// VectorDistanceMetric selects how [ExpVectorDistance] compares two vectors.
type VectorDistanceMetric int

const (
	// VectorEuclideanSquared is the squared Euclidean (L2) distance, without
	// taking the square root. Smaller values indicate closer vectors, so rank
	// nearest first with OrderAsc.
	VectorEuclideanSquared VectorDistanceMetric = 0
	// VectorDotProduct is the dot product. Larger values indicate closer
	// vectors, so rank nearest first with OrderDesc.
	VectorDotProduct VectorDistanceMetric = 1
	// VectorCosineSimilarity is cosine similarity. It returns 1 for vectors
	// pointing in the same direction and 0 if either vector is all zeros.
	// Larger values indicate greater similarity, so rank nearest first with
	// OrderDesc.
	VectorCosineSimilarity VectorDistanceMetric = 2
)

// String returns the metric's name.
func (distance VectorDistanceMetric) String() string {
	switch distance {
	case VectorEuclideanSquared:
		return "EUCLIDEAN_SQUARED"
	case VectorDotProduct:
		return "DOT_PRODUCT"
	case VectorCosineSimilarity:
		return "COSINE_SIMILARITY"
	}
	return fmt.Sprintf("VectorDistanceMetric(%d)", int(distance))
}

// expMetric returns the metric argument of the distance expression. Panics on
// an unknown metric.
func (distance VectorDistanceMetric) expMetric() int64 {
	switch distance {
	case VectorEuclideanSquared, VectorDotProduct, VectorCosineSimilarity:
		return int64(distance)
	}
	panic(newError(types.PARAMETER_ERROR, fmt.Sprintf("Invalid VectorDistanceMetric: %d", distance)))
}

// ExpVectorDistance compares query with a vector bin expression and returns
// the distance as a float64. The server's vector-distance-precision setting,
// float by default, decides how precisely it is computed. Float64 vectors are
// always computed in double. Use it in a filter or an [ExpReadOp]:
//
//	as.ExpVectorDistance(as.VectorCosineSimilarity, query, as.ExpVectorBin("embedding"))
//
// Unknown (missing bin, not a vector, or type/dimensions mismatch): a filter
// skips the record. [ExpReadOp] returns OP_NOT_APPLICABLE, or nil if
// [ExpReadFlagEvalNoFail] is set.
//
// Packing returns PARAMETER_ERROR for a nil or empty query, or if the cluster
// lacks vector support. ExpReadOp and ExpWriteOp return them when the
// operation runs. Panics on an unknown metric.
func ExpVectorDistance(distance VectorDistanceMetric, query *Vector, bin *Expression) *Expression {
	metric := distance.expMetric()
	return newFilterExpression(
		&expOpVectorDistance,
		VectorValue{vector: query},
		bin,
		&metric,
		nil,
		nil,
	)
}

// packVectorDistance packs [op, metric, bin, query]. The server only accepts
// the query as a BLOB holding the serialized vector, the vector particle type
// is rejected there.
func (filterExp *Expression) packVectorDistance(buf BufferEx) (int, Error) {
	queryValue, _ := filterExp.val.(VectorValue)
	query := queryValue.vector
	if query == nil {
		return 0, newError(types.PARAMETER_ERROR, "vector: distance query must not be nil")
	}
	if err := query.checkDimensions(); err != nil {
		return 0, err
	}
	if err := markVector(buf); err != nil {
		return 0, err
	}

	size := 0
	sz, err := packArrayBegin(buf, 4)
	size += sz
	if err != nil {
		return size, err
	}
	sz, err = packAInt64(buf, int64(*filterExp.cmd))
	size += sz
	if err != nil {
		return size, err
	}
	sz, err = packAInt64(buf, *filterExp.flags)
	size += sz
	if err != nil {
		return size, err
	}
	sz, err = filterExp.bin.pack(buf)
	size += sz
	if err != nil {
		return size, err
	}
	sz, err = packBytes(buf, query.wire)
	size += sz
	return size, err
}
