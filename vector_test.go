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
	"errors"
	"math"

	as "github.com/aerospike/aerospike-client-go/v8"
	"github.com/aerospike/aerospike-client-go/v8/internal/version"
	ast "github.com/aerospike/aerospike-client-go/v8/types"
	ParticleType "github.com/aerospike/aerospike-client-go/v8/types/particle_type"

	gg "github.com/onsi/ginkgo/v2"
	gm "github.com/onsi/gomega"
)

// serverSupportsVectors reports whether the server is new enough for native
// vector bins.
func serverSupportsVectors() bool {
	nodes := client.GetNodes()
	if len(nodes) == 0 {
		return false
	}
	serverVersion := nodes[0].GetServerVersion()
	return !serverVersion.IsSmaller(version.ServerVersionVector)
}

// mustVector returns vector. It panics if the constructor returned an error.
func mustVector(vector *as.Vector, err as.Error) *as.Vector {
	if err != nil {
		panic(err)
	}
	return vector
}

// expectVector fails the spec with the actual value when value is not a
// *as.Vector, instead of panicking on a type assertion.
func expectVector(value any) *as.Vector {
	vector, ok := value.(*as.Vector)
	gm.ExpectWithOffset(1, ok).To(gm.BeTrue(), "expected a *as.Vector, got %#v", value)
	return vector
}

var _ = gg.Describe("Vector Test", func() {
	const binName = "vec"

	var (
		ns  = *namespace
		set string
		key *as.Key
	)

	put := func(bins ...*as.Bin) as.Error {
		return client.PutBins(nil, key, bins...)
	}

	// expectNoDimensionsRefused asserts the client refused a vector with no
	// dimensions itself: a parameter error with no message from the server.
	expectNoDimensionsRefused := func(err as.Error) {
		gm.ExpectWithOffset(1, err).To(gm.HaveOccurred())
		aerospikeErr := &as.AerospikeError{}
		gm.ExpectWithOffset(1, errors.As(err, &aerospikeErr)).To(gm.BeTrue())
		gm.ExpectWithOffset(1, aerospikeErr.ResultCode).To(gm.Equal(ast.PARAMETER_ERROR), err.Error())
		gm.ExpectWithOffset(1, err.Error()).To(gm.ContainSubstring("vector: must have at least 1 dimension"))
		gm.ExpectWithOffset(1, aerospikeErr.ServerMessage).To(gm.BeEmpty())
	}

	// expectVectorMapKeyRefused asserts the client refused a vector map key
	// itself: a parameter error with no message from the server.
	expectVectorMapKeyRefused := func(err as.Error) {
		gm.ExpectWithOffset(1, err).To(gm.HaveOccurred())
		aerospikeErr := &as.AerospikeError{}
		gm.ExpectWithOffset(1, errors.As(err, &aerospikeErr)).To(gm.BeTrue())
		gm.ExpectWithOffset(1, aerospikeErr.ResultCode).To(gm.Equal(ast.PARAMETER_ERROR), err.Error())
		gm.ExpectWithOffset(1, err.Error()).To(gm.ContainSubstring("list/map cannot hold a vector"))
		gm.ExpectWithOffset(1, aerospikeErr.ServerMessage).To(gm.BeEmpty())
	}

	// withErrorDetails returns a write policy that asks for subcodes and messages.
	withErrorDetails := func() *as.WritePolicy {
		policy := as.NewWritePolicy(0, 0)
		policy.ErrorDetailVerbosity = 2
		return policy
	}

	// expectServerError asserts the server rejected the command with
	// resultCode and a message containing serverMessage. Vector errors carry
	// no subcode.
	expectServerError := func(err as.Error, resultCode ast.ResultCode, serverMessage string) {
		gm.ExpectWithOffset(1, err).To(gm.HaveOccurred())

		aerospikeErr := &as.AerospikeError{}
		gm.ExpectWithOffset(1, errors.As(err, &aerospikeErr)).To(gm.BeTrue())
		gm.ExpectWithOffset(1, aerospikeErr.ResultCode).To(gm.Equal(resultCode), err.Error())
		gm.ExpectWithOffset(1, aerospikeErr.SubCode).To(gm.Equal(ast.SubCodeNone))
		gm.ExpectWithOffset(1, aerospikeErr.ServerMessage).To(gm.ContainSubstring(serverMessage))
	}

	// operation returns a function that runs op on key, asking for error details.
	operation := func(op *as.Operation) func() as.Error {
		return func() as.Error {
			_, err := client.Operate(withErrorDetails(), key, op)
			return err
		}
	}

	getVector := func(name string) *as.Vector {
		record, err := client.Get(nil, key, name)
		gm.Expect(err).ToNot(gm.HaveOccurred())
		return expectVector(record.Bins[name])
	}

	gg.BeforeEach(func() {
		if !serverSupportsVectors() {
			gg.Skip("native vector bins require a server with vector support")
		}

		set = randString(50)
		var err as.Error
		key, err = as.NewKey(ns, set, randString(50))
		gm.Expect(err).ToNot(gm.HaveOccurred())
	})

	gg.AfterEach(func() {
		client.Delete(nil, key)
	})

	// newKey returns a key in the spec's set for a record besides key. The
	// record is deleted after the spec.
	var extraKeys []*as.Key
	newKey := func(userKey any) *as.Key {
		recordKey, err := as.NewKey(ns, set, userKey)
		gm.ExpectWithOffset(1, err).ToNot(gm.HaveOccurred())
		extraKeys = append(extraKeys, recordKey)
		return recordKey
	}

	gg.AfterEach(func() {
		for _, recordKey := range extraKeys {
			client.Delete(nil, recordKey)
		}
		extraKeys = nil
	})

	gg.Context("round trip", func() {
		testCases := []struct {
			name   string
			vector *as.Vector
		}{
			{"float16", mustVector(as.NewVectorFloat16Bits([]uint16{0x3c00, 0x8000, 0x0001, 0x7bff}))},
			{"int32", mustVector(as.NewVectorInt32([]int32{math.MinInt32, 0, math.MaxInt32}))},
			{"float32", mustVector(as.NewVectorFloat32([]float32{1.5, float32(math.Copysign(0, -1)), math.MaxFloat32}))},
			{"float64", mustVector(as.NewVectorFloat64([]float64{-2.25, math.SmallestNonzeroFloat64, math.MaxFloat64}))},
			{"single dimension", mustVector(as.NewVectorFloat32([]float32{42}))},
		}

		for _, testCase := range testCases {
			gg.It("stores and returns a "+testCase.name+" vector unchanged", func() {
				gm.Expect(put(as.NewBin(binName, testCase.vector))).To(gm.Succeed())
				gm.Expect(getVector(binName).Equal(testCase.vector)).To(gm.BeTrue())
			})
		}

		gg.It("accepts the largest vector of each element type", func() {
			// The server caps the element array at 2^18 bytes.
			largestVectors := map[string]*as.Vector{
				"float16": mustVector(as.NewVectorFloat16Bits(make([]uint16, 131072))),
				"int32":   mustVector(as.NewVectorInt32(make([]int32, 65536))),
				"float32": mustVector(as.NewVectorFloat32(make([]float32, 65536))),
				"float64": mustVector(as.NewVectorFloat64(make([]float64, 32768))),
			}
			for elementType, vector := range largestVectors {
				gm.Expect(put(as.NewBin(binName, vector))).To(gm.Succeed(), elementType)
				gm.Expect(getVector(binName).Dimensions()).To(gm.Equal(vector.Dimensions()), elementType)
			}
		})

		gg.It("replaces a vector with a different vector or a plain value", func() {
			gm.Expect(put(as.NewBin(binName, mustVector(as.NewVectorFloat32([]float32{1, 2, 3}))))).To(gm.Succeed())

			replacement := mustVector(as.NewVectorFloat64([]float64{9}))
			gm.Expect(put(as.NewBin(binName, replacement))).To(gm.Succeed())
			gm.Expect(getVector(binName).Equal(replacement)).To(gm.BeTrue())

			gm.Expect(put(as.NewBin(binName, "text"))).To(gm.Succeed())
			record, err := client.Get(nil, key, binName)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(record.Bins[binName]).To(gm.Equal("text"))
		})

		gg.It("deletes a vector bin and keeps the other bins", func() {
			gm.Expect(put(as.NewBin(binName, mustVector(as.NewVectorInt32([]int32{1}))), as.NewBin("other", 1))).To(gm.Succeed())
			gm.Expect(put(as.NewBin(binName, nil))).To(gm.Succeed())

			record, err := client.Get(nil, key)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(record.Bins).To(gm.Equal(as.BinMap{"other": 1}))
		})

		gg.It("stores float slices as lists, and Vector, *Vector and VectorValue as vectors", func() {
			vector := mustVector(as.NewVectorFloat32([]float32{1.5, -2}))
			gm.Expect(put(
				as.NewBin("float32s", []float32{1.5, -2}),
				as.NewBin("float64s", []float64{1.5, -2}),
				as.NewBin("value", *vector),
				as.NewBin("pointer", vector),
				as.NewBin("vectorValue", as.NewVectorValue(vector)),
			)).To(gm.Succeed())

			record, err := client.Get(nil, key)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			// Each element keeps its width: msgpack float32 and float64.
			gm.Expect(record.Bins["float32s"]).To(gm.Equal([]any{float32(1.5), float32(-2)}))
			gm.Expect(record.Bins["float64s"]).To(gm.Equal([]any{1.5, -2.0}))
			for _, name := range []string{"value", "pointer", "vectorValue"} {
				gm.Expect(expectVector(record.Bins[name]).Equal(vector)).To(gm.BeTrue(), name)
			}
		})

		gg.It("stores a nil *Vector inside a list as a null element", func() {
			var missing *as.Vector
			gm.Expect(put(as.NewBin("list", []any{missing, 1}))).To(gm.Succeed())

			record, err := client.Get(nil, key)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(record.Bins["list"]).To(gm.Equal([]any{nil, 1}))
		})
	})

	// A vector can't be an element of a list or a map, at any depth, as a value
	// or as a key: the server rejects the write and the record is unchanged.
	gg.Context("lists and maps", func() {
		embedding := mustVector(as.NewVectorFloat32([]float32{0.5, -0.5}))
		chunks := []*as.CDTContext{as.CtxMapKey(as.NewValue("chunks"))}

		putBin := func(bin *as.Bin) func() as.Error {
			return func() as.Error { return client.PutBins(withErrorDetails(), key, bin) }
		}

		writes := []struct {
			name          string
			write         func() as.Error
			serverMessage string
		}{
			{"in a list bin", putBin(as.NewBin("list", []any{embedding, 1})), "list/map cannot hold a vector"},
			{"as a map bin value", putBin(as.NewBin("map", map[any]any{"emb": embedding})), "list/map cannot hold a vector"},
			{"appended to a list", operation(as.ListAppendOp("list", embedding)), "list_append: list/map cannot hold a vector"},
			{"inserted into a list", operation(as.ListInsertOp("list", 0, embedding)), "list_insert: list/map cannot hold a vector"},
			{"set in a list", operation(as.ListSetOp("list", 0, embedding)), "list_set: list/map cannot hold a vector"},
			{"put as a map value", operation(as.MapPutOp(as.DefaultMapPolicy(), "map", "emb", embedding)), "map_add: invalid value - list/map cannot hold a vector"},
			{"put as a map key", operation(as.MapPutOp(as.DefaultMapPolicy(), "map", embedding, 1)), "map_add: invalid key - list/map cannot hold a vector"},
			{"appended to a list inside a map", operation(as.ListAppendWithPolicyContextOp(as.DefaultListPolicy(), "doc", chunks, embedding)), "list_append: list/map cannot hold a vector"},
		}

		for _, write := range writes {
			gg.It("rejects a vector "+write.name, func() {
				gm.Expect(put(as.NewBin("list", []any{1}), as.NewBin("doc", map[any]any{"chunks": []any{}}))).To(gm.Succeed())
				before, err := client.Get(nil, key)
				gm.Expect(err).ToNot(gm.HaveOccurred())

				expectServerError(write.write(), ast.PARAMETER_ERROR, write.serverMessage)

				after, err := client.Get(nil, key)
				gm.Expect(err).ToNot(gm.HaveOccurred())
				gm.Expect(after.Generation).To(gm.Equal(before.Generation))
				gm.Expect(after.Bins).To(gm.Equal(before.Bins))
			})
		}

		gg.It("refuses a vector map key in a map bin before sending it", func() {
			for _, mapKey := range []any{embedding, as.NewVectorValue(embedding)} {
				expectVectorMapKeyRefused(put(as.NewBin("map", map[any]any{mapKey: 1})))
			}

			exists, err := client.Exists(nil, key)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(exists).To(gm.BeFalse())
		})

		gg.It("refuses a vector with no dimensions in a list or map before sending it", func() {
			empty := &as.Vector{}
			for _, bin := range []*as.Bin{as.NewBin("list", []any{empty}), as.NewBin("map", map[any]any{"emb": empty})} {
				expectNoDimensionsRefused(put(bin))
			}

			exists, err := client.Exists(nil, key)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(exists).To(gm.BeFalse())
		})

		gg.It("refuses raw type-16 bytes in a list before sending them", func() {
			err := put(as.NewBin("list", []any{as.NewRawBlobValue(ParticleType.VECTOR, []byte{0xde, 0xad, 0xbe}), "next"}))
			gm.Expect(err).To(gm.HaveOccurred())
			gm.Expect(err.Matches(ast.PARAMETER_ERROR)).To(gm.BeTrue(), err.Error())
			gm.Expect(err.Error()).To(gm.ContainSubstring("a raw value of particle type 16 can only be written as a whole bin"))

			exists, err := client.Exists(nil, key)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(exists).To(gm.BeFalse())
		})
	})

	gg.Context("expressions", func() {
		gg.It("reports particle type 16 through ExpBinType", func() {
			gm.Expect(put(as.NewBin(binName, mustVector(as.NewVectorFloat32([]float32{1}))), as.NewBin("blob", []byte{1}))).To(gm.Succeed())

			isVectorBin := func(name string) bool {
				policy := as.NewPolicy()
				policy.FilterExpression = as.ExpEq(as.ExpBinType(name), as.ExpIntVal(ParticleType.VECTOR))
				_, err := client.Get(policy, key)
				if err != nil {
					gm.Expect(err.Matches(ast.FILTERED_OUT)).To(gm.BeTrue(), err.Error())
					return false
				}
				return true
			}
			gm.Expect(isVectorBin(binName)).To(gm.BeTrue())
			gm.Expect(isVectorBin("blob")).To(gm.BeFalse())
		})

		gg.It("filters a record that holds a vector bin", func() {
			stored := mustVector(as.NewVectorFloat32([]float32{1, 2}))
			gm.Expect(put(as.NewBin(binName, stored), as.NewBin("score", 7))).To(gm.Succeed())

			getWhereScoreIs := func(score int64) as.Error {
				policy := as.NewPolicy()
				policy.FilterExpression = as.ExpAnd(
					as.ExpBinExists(binName),
					as.ExpEq(as.ExpIntBin("score"), as.ExpIntVal(score)),
				)
				record, err := client.Get(policy, key)
				if err == nil {
					gm.Expect(expectVector(record.Bins[binName]).Equal(stored)).To(gm.BeTrue())
				}
				return err
			}
			gm.Expect(getWhereScoreIs(7)).To(gm.Succeed())
			gm.Expect(getWhereScoreIs(8).Matches(ast.FILTERED_OUT)).To(gm.BeTrue())
		})
	})

	// Values from the server's own vector expression tests: a = {1,2,3},
	// b = {4,6,8}.
	gg.Context("secondary indexes", func() {
		stored := mustVector(as.NewVectorFloat32([]float32{1, 2}))

		gg.It("refuses an expression index that reads a vector bin", func() {
			_, err := client.CreateIndexWithExpression(nil, ns, set, set+"_vector_exp", as.BLOB, as.ICT_DEFAULT, as.ExpVectorBin(binName))
			gm.Expect(err).To(gm.HaveOccurred())
			gm.Expect(err.Matches(ast.PARAMETER_ERROR)).To(gm.BeTrue(), err.Error())
			gm.Expect(err.Error()).To(gm.ContainSubstring("does not match expected type 'blob'"))
		})

		gg.It("refuses an expression index that computes a distance", func() {
			distance := as.ExpVectorDistance(as.VectorEuclideanSquared, stored, as.ExpVectorBin(binName))
			for name, indexed := range map[string]*as.Expression{
				"the distance":            distance,
				"a value derived from it": as.ExpToInt(distance),
			} {
				_, err := client.CreateIndexWithExpression(nil, ns, set, set+"_distance_exp", as.NUMERIC, as.ICT_DEFAULT, indexed)
				gm.Expect(err).To(gm.HaveOccurred(), name)
				gm.Expect(err.Matches(ast.PARAMETER_ERROR)).To(gm.BeTrue(), err.Error())
				gm.Expect(err.Error()).To(gm.ContainSubstring("bad 'exp'"), name)
			}
		})

		gg.It("leaves a vector bin out of a blob index on its bin name", func() {
			indexName := set + "_vector_blob"
			createIndex(nil, ns, set, indexName, binName, as.BLOB)
			defer dropIndex(nil, ns, set, indexName)

			// The same bytes stored as a blob are indexed; as a vector they are not.
			gm.Expect(put(as.NewBin(binName, stored))).To(gm.Succeed())
			blobKey := newKey("blob")
			gm.Expect(client.PutBins(nil, blobKey, as.NewBin(binName, stored.Bytes()))).To(gm.Succeed())

			statement := as.NewStatement(ns, set)
			gm.Expect(statement.SetFilter(as.NewEqualFilter(binName, stored.Bytes()))).To(gm.Succeed())
			recordset, err := client.Query(nil, statement)
			gm.Expect(err).ToNot(gm.HaveOccurred())

			var digests [][]byte
			for result := range recordset.Results() {
				gm.Expect(result.Err).ToNot(gm.HaveOccurred())
				digests = append(digests, result.Record.Key.Digest())
			}
			gm.Expect(digests).To(gm.Equal([][]byte{blobKey.Digest()}))
		})
	})

	gg.Context("distance expressions", func() {
		stored := mustVector(as.NewVectorFloat32([]float32{1, 2, 3}))
		query := mustVector(as.NewVectorFloat32([]float32{4, 6, 8}))

		allMetrics := []as.VectorDistanceMetric{as.VectorEuclideanSquared, as.VectorDotProduct, as.VectorCosineSimilarity}

		distanceTo := func(metric as.VectorDistanceMetric, bin string) *as.Expression {
			return as.ExpVectorDistance(metric, query, as.ExpVectorBin(bin))
		}

		// An application that already holds candidate keys ranks them by reading
		// each key's distance in one batch.
		gg.It("returns the distance of each key read in a batch, and none for a key it cannot compare", func() {
			candidates := []struct {
				name       string
				vector     *as.Vector
				distance   float64
				comparable bool
			}{
				{"far", stored, 50, true},
				{"same", query, 0, true},
				{"near", mustVector(as.NewVectorFloat32([]float32{5, 6, 8})), 1, true},
				{"fewer dims", mustVector(as.NewVectorFloat32([]float32{1, 2})), 0, false},
			}
			batchKeys := make([]*as.Key, len(candidates))
			for index, candidate := range candidates {
				var err as.Error
				batchKeys[index], err = as.NewKey(ns, set, candidate.name)
				gm.Expect(err).ToNot(gm.HaveOccurred())
				gm.Expect(client.PutBins(nil, batchKeys[index], as.NewBin(binName, candidate.vector))).To(gm.Succeed())
			}
			defer func() {
				for _, batchKey := range batchKeys {
					client.Delete(nil, batchKey)
				}
			}()
			distance := func(flags as.ExpReadFlags) *as.Operation {
				return as.ExpReadOp("dist", distanceTo(as.VectorEuclideanSquared, binName), flags)
			}

			// With EvalNoFail a key that cannot be compared just has no distance.
			records, err := client.BatchGetOperate(nil, batchKeys, distance(as.ExpReadFlagEvalNoFail))
			gm.Expect(err).ToNot(gm.HaveOccurred())
			for index, candidate := range candidates {
				gm.Expect(records[index]).ToNot(gm.BeNil(), candidate.name)
				if candidate.comparable {
					gm.Expect(records[index].Bins["dist"]).To(gm.Equal(candidate.distance), candidate.name)
				} else {
					gm.Expect(records[index].Bins["dist"]).To(gm.BeNil(), candidate.name)
				}
			}

			// Without EvalNoFail, that one key fails the whole BatchGetOperate.
			_, err = client.BatchGetOperate(nil, batchKeys, distance(as.ExpReadFlagDefault))
			gm.Expect(err).To(gm.HaveOccurred())
			gm.Expect(err.Matches(ast.OP_NOT_APPLICABLE)).To(gm.BeTrue(), err.Error())

			// Read per record, the key that cannot be compared fails on its own.
			reads := make([]as.BatchRecordIfc, len(batchKeys))
			for index, batchKey := range batchKeys {
				reads[index] = as.NewBatchReadOps(nil, batchKey, distance(as.ExpReadFlagDefault))
			}
			gm.Expect(client.BatchOperate(nil, reads)).To(gm.Succeed())
			for index, candidate := range candidates {
				result := reads[index].BatchRec()
				if candidate.comparable {
					gm.Expect(result.ResultCode).To(gm.Equal(ast.OK), candidate.name)
					gm.Expect(result.Record.Bins["dist"]).To(gm.Equal(candidate.distance), candidate.name)
				} else {
					gm.Expect(result.ResultCode).To(gm.Equal(ast.OP_NOT_APPLICABLE), candidate.name)
				}
			}
		})

		// candidateAt returns the vector whose squared Euclidean distance to the
		// query is id squared.
		candidateAt := func(id int) *as.Vector {
			return mustVector(as.NewVectorFloat32([]float32{float32(4 + id), 6, 8}))
		}
		fewerDimensions := mustVector(as.NewVectorFloat32([]float32{1, 2}))

		// Enough records to reach every node of a small cluster.
		const candidateCount = 30

		// putCandidates writes candidateCount records with an id and a vector at
		// distance id squared, and one record, id -1, whose vector the query
		// can't be compared with. It returns the comparable records' keys by id.
		putCandidates := func() []*as.Key {
			candidateKeys := make([]*as.Key, candidateCount)
			for id := range candidateKeys {
				candidateKeys[id] = newKey(id)
				gm.Expect(client.PutBins(nil, candidateKeys[id], as.NewBin("id", id), as.NewBin(binName, candidateAt(id)))).To(gm.Succeed())
			}
			gm.Expect(client.PutBins(nil, newKey(-1), as.NewBin("id", -1), as.NewBin(binName, fewerDimensions))).To(gm.Succeed())
			return candidateKeys
		}

		gg.It("writes vectors and reads them back with their distances in one batch, failing only the record it cannot compare", func() {
			writeAndRead := func(recordKey *as.Key, vector *as.Vector) as.BatchRecordIfc {
				return as.NewBatchWrite(nil, recordKey,
					as.PutOp(as.NewBin(binName, vector)),
					as.GetBinOp(binName),
					as.ExpReadOp("dist", distanceTo(as.VectorEuclideanSquared, binName), as.ExpReadFlagDefault),
				)
			}
			batch := make([]as.BatchRecordIfc, candidateCount)
			for id := range batch {
				batch[id] = writeAndRead(newKey(id), candidateAt(id))
			}
			incomparableKey := newKey(-1)
			batch = append(batch, writeAndRead(incomparableKey, fewerDimensions))

			gm.Expect(client.BatchOperate(nil, batch)).To(gm.Succeed())
			for id := 0; id < candidateCount; id++ {
				result := batch[id].BatchRec()
				gm.Expect(result.ResultCode).To(gm.Equal(ast.OK), "record %d", id)
				// The bin has one result per operation on it: none for the write,
				// the vector for the read.
				gm.Expect(result.Record.Bins[binName]).To(gm.Equal(as.OpResults{nil, candidateAt(id)}), "record %d", id)
				gm.Expect(result.Record.Bins["dist"]).To(gm.Equal(float64(id*id)), "record %d", id)
			}
			gm.Expect(batch[candidateCount].BatchRec().ResultCode).To(gm.Equal(ast.OP_NOT_APPLICABLE))

			// The failed record's write is not applied either.
			exists, err := client.Exists(nil, incomparableKey)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(exists).To(gm.BeFalse())
		})

		gg.It("reads only the records within a distance in a batch and filters out the rest", func() {
			candidateKeys := putCandidates()
			policy := as.NewBatchPolicy()
			policy.FilterExpression = as.ExpLess(distanceTo(as.VectorEuclideanSquared, binName), as.ExpFloatVal(100))

			reads := make([]as.BatchRecordIfc, candidateCount)
			for id, candidateKey := range candidateKeys {
				reads[id] = as.NewBatchRead(nil, candidateKey, []string{binName})
			}
			gm.Expect(client.BatchOperate(policy, reads)).To(gm.Succeed())
			for id, read := range reads {
				result := read.BatchRec()
				if id*id < 100 {
					gm.Expect(result.ResultCode).To(gm.Equal(ast.OK), "record %d", id)
					gm.Expect(expectVector(result.Record.Bins[binName]).Equal(candidateAt(id))).To(gm.BeTrue(), "record %d", id)
				} else {
					gm.Expect(result.ResultCode).To(gm.Equal(ast.FILTERED_OUT), "record %d", id)
				}
			}
		})

		// queryRecords runs a query over the set and returns each record by its id.
		queryRecords := func(policy *as.QueryPolicy, statement *as.Statement) map[int]*as.Record {
			recordset, err := client.Query(policy, statement)
			gm.ExpectWithOffset(1, err).ToNot(gm.HaveOccurred())

			records := map[int]*as.Record{}
			for result := range recordset.Results() {
				gm.ExpectWithOffset(1, result.Err).ToNot(gm.HaveOccurred())
				id := result.Record.Bins["id"].(int)
				gm.ExpectWithOffset(1, records).ToNot(gm.HaveKey(id), "record %d returned twice", id)
				records[id] = result.Record
			}
			return records
		}

		gg.It("returns every record from a query projecting a distance with EvalNoFail, and leaves out the one it cannot compare without it", func() {
			putCandidates()
			projectingDistance := func(flags as.ExpReadFlags) *as.Statement {
				statement := as.NewStatement(ns, set)
				statement.Operations = []*as.Operation{
					as.GetBinOp("id"),
					as.GetBinOp(binName),
					as.ExpReadOp("dist", distanceTo(as.VectorEuclideanSquared, binName), flags),
				}
				return statement
			}

			records := queryRecords(nil, projectingDistance(as.ExpReadFlagEvalNoFail))
			gm.Expect(records).To(gm.HaveLen(candidateCount + 1))
			for id := 0; id < candidateCount; id++ {
				gm.Expect(expectVector(records[id].Bins[binName]).Equal(candidateAt(id))).To(gm.BeTrue(), "record %d", id)
				gm.Expect(records[id].Bins["dist"]).To(gm.Equal(float64(id*id)), "record %d", id)
			}
			gm.Expect(records[-1].Bins["dist"]).To(gm.BeNil())

			records = queryRecords(nil, projectingDistance(as.ExpReadFlagDefault))
			gm.Expect(records).To(gm.HaveLen(candidateCount))
			gm.Expect(records).ToNot(gm.HaveKey(-1))
		})

		gg.It("returns only the records within a distance from a query with a distance filter", func() {
			putCandidates()
			policy := as.NewQueryPolicy()
			policy.FilterExpression = as.ExpLess(distanceTo(as.VectorEuclideanSquared, binName), as.ExpFloatVal(100))

			records := queryRecords(policy, as.NewStatement(ns, set))
			gm.Expect(records).To(gm.HaveLen(10))
			for id, record := range records {
				gm.Expect(id).To(gm.BeNumerically("<", 10))
				gm.Expect(expectVector(record.Bins[binName]).Equal(candidateAt(id))).To(gm.BeTrue(), "record %d", id)
			}
		})

		gg.It("returns the squared Euclidean distance, dot product and cosine similarity", func() {
			gm.Expect(put(as.NewBin(binName, stored))).To(gm.Succeed())

			record, err := client.Operate(nil, key,
				as.ExpReadOp("euclidean", distanceTo(as.VectorEuclideanSquared, binName), as.ExpReadFlagDefault),
				as.ExpReadOp("dot", distanceTo(as.VectorDotProduct, binName), as.ExpReadFlagDefault),
				as.ExpReadOp("cosine", distanceTo(as.VectorCosineSimilarity, binName), as.ExpReadFlagDefault),
			)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(record.Bins["euclidean"]).To(gm.Equal(50.0))
			gm.Expect(record.Bins["dot"]).To(gm.Equal(40.0))
			// The server computes in float32 at the default precision.
			gm.Expect(record.Bins["cosine"]).To(gm.BeNumerically("~", 40/math.Sqrt(1624), 1e-6))
		})

		gg.It("filters records by distance with each metric", func() {
			gm.Expect(put(as.NewBin(binName, stored))).To(gm.Succeed())

			getWithinDistance := func(metric as.VectorDistanceMetric, limit float64) as.Error {
				policy := as.NewPolicy()
				policy.FilterExpression = as.ExpLess(distanceTo(metric, binName), as.ExpFloatVal(limit))
				_, err := client.Get(policy, key)
				return err
			}

			cosine := 40 / math.Sqrt(1624)
			for _, limits := range []struct {
				metric         as.VectorDistanceMetric
				keepingLimit   float64
				filteringLimit float64
			}{
				{as.VectorEuclideanSquared, 51, 50},
				{as.VectorDotProduct, 41, 40},
				{as.VectorCosineSimilarity, cosine + 1e-5, cosine - 1e-5},
			} {
				gm.Expect(getWithinDistance(limits.metric, limits.keepingLimit)).To(gm.Succeed(), limits.metric.String())
				err := getWithinDistance(limits.metric, limits.filteringLimit)
				gm.Expect(err).To(gm.HaveOccurred(), limits.metric.String())
				gm.Expect(err.Matches(ast.FILTERED_OUT)).To(gm.BeTrue(), err.Error())
			}
		})

		gg.It("rejects a distance compared with an integer value", func() {
			gm.Expect(put(as.NewBin(binName, stored))).To(gm.Succeed())

			for _, metric := range allMetrics {
				comparedWithInteger := as.ExpGreater(distanceTo(metric, binName), as.ExpIntVal(0))

				_, err := client.Operate(nil, key, as.ExpReadOp("d", comparedWithInteger, as.ExpReadFlagDefault))
				gm.Expect(err).To(gm.HaveOccurred(), metric.String())
				gm.Expect(err.Matches(ast.PARAMETER_ERROR)).To(gm.BeTrue(), err.Error())

				policy := as.NewPolicy()
				policy.FilterExpression = comparedWithInteger
				_, err = client.Get(policy, key)
				gm.Expect(err).To(gm.HaveOccurred(), metric.String())
				gm.Expect(err.Matches(ast.PARAMETER_ERROR)).To(gm.BeTrue(), err.Error())
			}
		})

		gg.It("returns nil with EvalNoFail and fails by default when the bin cannot be compared", func() {
			gm.Expect(put(
				as.NewBin("fewer_dims", mustVector(as.NewVectorFloat32([]float32{1, 2}))),
				as.NewBin("float64", mustVector(as.NewVectorFloat64([]float64{1, 2, 3}))),
				as.NewBin("int32", mustVector(as.NewVectorInt32([]int32{1, 2, 3}))),
				as.NewBin("text", "not a vector"),
			)).To(gm.Succeed())

			for _, metric := range allMetrics {
				for _, bin := range []string{"fewer_dims", "float64", "int32", "text", "missing"} {
					record, err := client.Operate(nil, key, as.ExpReadOp("d", distanceTo(metric, bin), as.ExpReadFlagEvalNoFail))
					gm.Expect(err).ToNot(gm.HaveOccurred(), bin)
					gm.Expect(record.Bins["d"]).To(gm.BeNil(), bin)

					_, err = client.Operate(nil, key, as.ExpReadOp("d", distanceTo(metric, bin), as.ExpReadFlagDefault))
					gm.Expect(err).To(gm.HaveOccurred(), bin)
					gm.Expect(err.Matches(ast.OP_NOT_APPLICABLE)).To(gm.BeTrue(), err.Error())
				}
			}
		})

		gg.It("filters out a record whose distance cannot be computed", func() {
			gm.Expect(put(as.NewBin(binName, mustVector(as.NewVectorFloat32([]float32{1, 2}))))).To(gm.Succeed())

			policy := as.NewPolicy()
			policy.FilterExpression = as.ExpLess(distanceTo(as.VectorEuclideanSquared, binName), as.ExpFloatVal(math.MaxFloat64))
			_, err := client.Get(policy, key)
			gm.Expect(err).To(gm.HaveOccurred())
			gm.Expect(err.Matches(ast.FILTERED_OUT)).To(gm.BeTrue(), err.Error())
		})

		gg.It("returns an overflowing squared Euclidean distance as +Inf and an overflowing dot product as unknown", func() {
			huge := mustVector(as.NewVectorFloat64([]float64{1e300, -1e300, 1e300}))
			opposite := mustVector(as.NewVectorFloat64([]float64{-1e300, 1e300, -1e300}))
			gm.Expect(put(as.NewBin(binName, huge))).To(gm.Succeed())

			// The vectors can be compared: their cosine similarity is finite.
			record, err := client.Operate(nil, key, as.ExpReadOp("cosine",
				as.ExpVectorDistance(as.VectorCosineSimilarity, opposite, as.ExpVectorBin(binName)), as.ExpReadFlagDefault))
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(record.Bins["cosine"]).To(gm.BeNumerically("~", -1.0, 1e-6))

			// A squared Euclidean distance that overflows is +Inf, with either flag.
			euclidean := as.ExpVectorDistance(as.VectorEuclideanSquared, opposite, as.ExpVectorBin(binName))
			for _, flags := range []as.ExpReadFlags{as.ExpReadFlagDefault, as.ExpReadFlagEvalNoFail} {
				record, err := client.Operate(nil, key, as.ExpReadOp("d", euclidean, flags))
				gm.Expect(err).ToNot(gm.HaveOccurred())
				gm.Expect(record.Bins["d"]).To(gm.Equal(math.Inf(1)))
			}

			// A float64 dot product that overflows stays unknown.
			dot := as.ExpVectorDistance(as.VectorDotProduct, opposite, as.ExpVectorBin(binName))
			record, err = client.Operate(nil, key, as.ExpReadOp("d", dot, as.ExpReadFlagEvalNoFail))
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(record.Bins["d"]).To(gm.BeNil())

			_, err = client.Operate(nil, key, as.ExpReadOp("d", dot, as.ExpReadFlagDefault))
			gm.Expect(err).To(gm.HaveOccurred())
			gm.Expect(err.Matches(ast.OP_NOT_APPLICABLE)).To(gm.BeTrue(), err.Error())
		})

		gg.It("returns a finite cosine similarity for very large values", func() {
			large := mustVector(as.NewVectorFloat64([]float64{1e200, 1e200}))
			gm.Expect(put(as.NewBin(binName, large))).To(gm.Succeed())

			record, err := client.Operate(nil, key, as.ExpReadOp("cosine",
				as.ExpVectorDistance(as.VectorCosineSimilarity, large, as.ExpVectorBin(binName)), as.ExpReadFlagDefault))
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(record.Bins["cosine"]).To(gm.BeNumerically("~", 1.0, 1e-6))
		})

		// readDistances reads each metric's distance from the stored vector to query.
		readDistances := func(query *as.Vector) (as.BinMap, as.Error) {
			record, err := client.Operate(nil, key,
				as.ExpReadOp("euclidean", as.ExpVectorDistance(as.VectorEuclideanSquared, query, as.ExpVectorBin(binName)), as.ExpReadFlagDefault),
				as.ExpReadOp("dot", as.ExpVectorDistance(as.VectorDotProduct, query, as.ExpVectorBin(binName)), as.ExpReadFlagDefault),
				as.ExpReadOp("cosine", as.ExpVectorDistance(as.VectorCosineSimilarity, query, as.ExpVectorBin(binName)), as.ExpReadFlagDefault),
			)
			if err != nil {
				return nil, err
			}
			return record.Bins, nil
		}

		gg.It("gives exact distances between one-hot vectors of each element type at every dimension count", func() {
			// oneHot builds a vector of one element type with value on its last axis.
			elementTypes := []struct {
				name          string
				maxDimensions int
				oneHot        func(dimensions, value int) *as.Vector
			}{
				{"float16", 131072, func(dimensions, value int) *as.Vector {
					elements := make([]uint16, dimensions)
					elements[dimensions-1] = map[int]uint16{2: 0x4000, -3: 0xc200}[value]
					return mustVector(as.NewVectorFloat16Bits(elements))
				}},
				{"int32", 65536, func(dimensions, value int) *as.Vector {
					elements := make([]int32, dimensions)
					elements[dimensions-1] = int32(value)
					return mustVector(as.NewVectorInt32(elements))
				}},
				{"float32", 65536, func(dimensions, value int) *as.Vector {
					elements := make([]float32, dimensions)
					elements[dimensions-1] = float32(value)
					return mustVector(as.NewVectorFloat32(elements))
				}},
				{"float64", 32768, func(dimensions, value int) *as.Vector {
					elements := make([]float64, dimensions)
					elements[dimensions-1] = float64(value)
					return mustVector(as.NewVectorFloat64(elements))
				}},
			}

			// Counts around the widths a vectorized loop works in, so the last
			// element falls in the loop body and in each kind of remainder.
			for _, elementType := range elementTypes {
				for _, dimensions := range []int{1, 3, 4, 5, 7, 8, 9, 15, 16, 17, 33, elementType.maxDimensions} {
					gm.Expect(put(as.NewBin(binName, elementType.oneHot(dimensions, 2)))).To(gm.Succeed())

					distances, err := readDistances(elementType.oneHot(dimensions, -3))
					gm.Expect(err).ToNot(gm.HaveOccurred(), "%s, %d dimensions", elementType.name, dimensions)
					gm.Expect(distances).To(gm.Equal(as.BinMap{"euclidean": 25.0, "dot": -6.0, "cosine": -1.0}), "%s, %d dimensions", elementType.name, dimensions)
				}
			}
		})

		gg.It("gives a cosine similarity of 0 when either vector is all zeros", func() {
			zeros := mustVector(as.NewVectorFloat32([]float32{0, 0, 0}))

			gm.Expect(put(as.NewBin(binName, zeros))).To(gm.Succeed())
			distances, err := readDistances(query)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(distances["cosine"]).To(gm.Equal(0.0))

			gm.Expect(put(as.NewBin(binName, stored))).To(gm.Succeed())
			distances, err = readDistances(zeros)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(distances["cosine"]).To(gm.Equal(0.0))
		})

		gg.It("keeps a record exactly at the threshold for >= and <=, and drops it for > and <", func() {
			// The squared Euclidean distance from stored to query is exactly 50.
			gm.Expect(put(as.NewBin(binName, stored))).To(gm.Succeed())
			euclidean := distanceTo(as.VectorEuclideanSquared, binName)

			getWhere := func(filter *as.Expression) as.Error {
				policy := as.NewPolicy()
				policy.FilterExpression = filter
				_, err := client.Get(policy, key)
				return err
			}
			gm.Expect(getWhere(as.ExpGreaterEq(euclidean, as.ExpFloatVal(50)))).To(gm.Succeed())
			gm.Expect(getWhere(as.ExpLessEq(euclidean, as.ExpFloatVal(50)))).To(gm.Succeed())
			for _, excluding := range []*as.Expression{
				as.ExpGreater(euclidean, as.ExpFloatVal(50)),
				as.ExpLess(euclidean, as.ExpFloatVal(50)),
			} {
				err := getWhere(excluding)
				gm.Expect(err).To(gm.HaveOccurred())
				gm.Expect(err.Matches(ast.FILTERED_OUT)).To(gm.BeTrue(), err.Error())
			}
		})

		gg.It("returns the same distance through Operate, batch, query and Top-K", func() {
			if !client.GetNodes()[0].SupportsQueryOrderBy() {
				gg.Skip("Top-K requires a server with Top-K support")
			}
			gm.Expect(put(as.NewBin(binName, stored))).To(gm.Succeed())

			for _, metric := range allMetrics {
				distance := as.ExpReadOp("d", distanceTo(metric, binName), as.ExpReadFlagDefault)

				record, err := client.Operate(nil, key, distance)
				gm.Expect(err).ToNot(gm.HaveOccurred())
				want := record.Bins["d"]
				gm.Expect(want).To(gm.BeAssignableToTypeOf(0.0), metric.String())

				records, err := client.BatchGetOperate(nil, []*as.Key{key}, distance)
				gm.Expect(err).ToNot(gm.HaveOccurred())
				gm.Expect(records[0].Bins["d"]).To(gm.Equal(want), "batch, %s", metric)

				plainQuery := as.NewStatement(ns, set)
				plainQuery.Operations = []*as.Operation{distance}
				topKQuery := as.NewStatement(ns, set)
				topKQuery.Operations = []*as.Operation{distance}
				topKQuery.SetOrderBy("d", as.BinDataTypeDouble, as.OrderDesc)
				topKQuery.SetTopK(1)
				for name, statement := range map[string]*as.Statement{"query": plainQuery, "Top-K": topKQuery} {
					recordset, err := client.Query(nil, statement)
					gm.Expect(err).ToNot(gm.HaveOccurred())
					var distances []any
					for result := range recordset.Results() {
						gm.Expect(result.Err).ToNot(gm.HaveOccurred())
						distances = append(distances, result.Record.Bins["d"])
					}
					gm.Expect(distances).To(gm.Equal([]any{want}), "%s, %s", name, metric)
				}
			}
		})

		gg.It("rejects a distance whose operand is not a vector when the expression is built", func() {
			gm.Expect(put(as.NewBin("count", 1))).To(gm.Succeed())

			policy := as.NewWritePolicy(0, 0)
			policy.ErrorDetailVerbosity = 3
			_, err := client.Operate(policy, key, as.ExpReadOp("d",
				as.ExpVectorDistance(as.VectorEuclideanSquared, query, as.ExpIntBin("count")), as.ExpReadFlagDefault))
			gm.Expect(err).To(gm.HaveOccurred())

			aerospikeErr := &as.AerospikeError{}
			gm.Expect(errors.As(err, &aerospikeErr)).To(gm.BeTrue())
			gm.Expect(aerospikeErr.ResultCode).To(gm.Equal(ast.PARAMETER_ERROR), err.Error())
			gm.Expect(aerospikeErr.SubCode).To(gm.Equal(ast.SubCodeNone))
			gm.Expect(aerospikeErr.ServerMessage).To(gm.ContainSubstring("distance operands must be vectors"))
			gm.Expect(aerospikeErr.ExpTrace).ToNot(gm.BeNil())
		})

		gg.It("refuses a distance to a query vector with no dimensions before sending it", func() {
			gm.Expect(put(as.NewBin(binName, stored))).To(gm.Succeed())
			distance := as.ExpVectorDistance(as.VectorEuclideanSquared, &as.Vector{}, as.ExpVectorBin(binName))

			// A filter expression is encoded with the command, which returns the error.
			policy := as.NewPolicy()
			policy.FilterExpression = as.ExpLess(distance, as.ExpFloatVal(1))
			_, err := client.Get(policy, key)
			expectNoDimensionsRefused(err)

			// ExpReadOp keeps the error and returns it when the operation runs.
			_, err = client.Operate(nil, key, as.ExpReadOp("d", distance, as.ExpReadFlagDefault))
			expectNoDimensionsRefused(err)
		})

		// A vector bin is not a blob: reading it as one gives no value.
		gg.It("gives no blob value for a vector bin", func() {
			gm.Expect(put(as.NewBin(binName, stored))).To(gm.Succeed())

			_, err := client.Operate(nil, key, as.ExpReadOp("b", as.ExpBlobBin(binName), as.ExpReadFlagDefault))
			gm.Expect(err).To(gm.HaveOccurred())
			gm.Expect(err.Matches(ast.OP_NOT_APPLICABLE)).To(gm.BeTrue(), err.Error())

			record, err := client.Operate(nil, key, as.ExpReadOp("b", as.ExpBlobBin(binName), as.ExpReadFlagEvalNoFail))
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(record.Bins["b"]).To(gm.BeNil())

			gm.Expect(getVector(binName).Equal(stored)).To(gm.BeTrue())
		})

		// A vector bin is not a list either: list expressions on it can't be evaluated.
		gg.It("can't read a vector bin as a list in an expression", func() {
			gm.Expect(put(as.NewBin(binName, stored))).To(gm.Succeed())
			listSize := as.ExpListSize(as.ExpListBin(binName))

			_, err := client.Operate(nil, key, as.ExpReadOp("size", listSize, as.ExpReadFlagDefault))
			gm.Expect(err).To(gm.HaveOccurred())
			gm.Expect(err.Matches(ast.OP_NOT_APPLICABLE)).To(gm.BeTrue(), err.Error())

			policy := as.NewPolicy()
			policy.FilterExpression = as.ExpGreaterEq(listSize, as.ExpIntVal(0))
			_, err = client.Get(policy, key)
			gm.Expect(err).To(gm.HaveOccurred())
			gm.Expect(err.Matches(ast.FILTERED_OUT)).To(gm.BeTrue(), err.Error())
		})

		gg.It("reads and copies a whole vector bin through expressions", func() {
			gm.Expect(put(as.NewBin(binName, stored))).To(gm.Succeed())

			record, err := client.Operate(nil, key,
				as.ExpWriteOp("copy", as.ExpVectorBin(binName), as.ExpWriteFlagDefault),
				as.ExpReadOp("read", as.ExpVectorBin(binName), as.ExpReadFlagDefault),
			)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(expectVector(record.Bins["read"]).Equal(stored)).To(gm.BeTrue())
			gm.Expect(getVector("copy").Equal(stored)).To(gm.BeTrue())
		})

		// The exact distances between these vectors don't fit in a 32-bit
		// float, so each precision gives a different answer. The setting
		// applies to the whole cluster, so these specs run alone.
		gg.Context("at the server's distance precision", gg.Serial, func() {
			const exactDot = 1<<24 + 3
			const exactEuclidean = (1<<24 - 1) * (1<<24 - 1)
			exactCosine := exactDot / (2 * math.Sqrt(1<<48+3))

			type vectorPair struct {
				elementType   string
				stored, query *as.Vector
			}
			float32Pair := vectorPair{"float32",
				mustVector(as.NewVectorFloat32([]float32{1 << 24, 1, 1, 1})), mustVector(as.NewVectorFloat32([]float32{1, 1, 1, 1}))}
			int32Pair := vectorPair{"int32",
				mustVector(as.NewVectorInt32([]int32{1 << 24, 1, 1, 1})), mustVector(as.NewVectorInt32([]int32{1, 1, 1, 1}))}
			float64Pair := vectorPair{"float64",
				mustVector(as.NewVectorFloat64([]float64{1 << 24, 1, 1, 1})), mustVector(as.NewVectorFloat64([]float64{1, 1, 1, 1}))}

			distancePrecision := func() string {
				precision, found := serverConfig("service", "vector-distance-precision")
				if !found {
					gg.Fail("the server reports no vector-distance-precision")
				}
				return precision
			}

			setDistancePrecision := func(precision string) {
				setConfigOnEveryNode("set-config:context=service;vector-distance-precision=" + precision)
			}

			// distances stores pair's vector and returns its dot product,
			// squared Euclidean distance and cosine similarity to pair's query.
			distances := func(pair vectorPair) (dot, euclidean, cosine float64) {
				gm.ExpectWithOffset(1, put(as.NewBin(binName, pair.stored))).To(gm.Succeed())
				distanceToQuery := func(metric as.VectorDistanceMetric) *as.Expression {
					return as.ExpVectorDistance(metric, pair.query, as.ExpVectorBin(binName))
				}
				record, err := client.Operate(nil, key,
					as.ExpReadOp("dot", distanceToQuery(as.VectorDotProduct), as.ExpReadFlagDefault),
					as.ExpReadOp("euclidean", distanceToQuery(as.VectorEuclideanSquared), as.ExpReadFlagDefault),
					as.ExpReadOp("cosine", distanceToQuery(as.VectorCosineSimilarity), as.ExpReadFlagDefault),
				)
				gm.ExpectWithOffset(1, err).ToNot(gm.HaveOccurred())
				for _, metric := range []string{"dot", "euclidean", "cosine"} {
					gm.ExpectWithOffset(1, record.Bins[metric]).To(gm.BeAssignableToTypeOf(0.0), metric)
				}
				return record.Bins["dot"].(float64), record.Bins["euclidean"].(float64), record.Bins["cosine"].(float64)
			}

			gg.BeforeEach(func() {
				gg.DeferCleanup(setDistancePrecision, distancePrecision())
			})

			gg.It("computes float32 and int32 distances in double when set to double", func() {
				setDistancePrecision("double")

				for _, pair := range []vectorPair{float32Pair, int32Pair} {
					dot, euclidean, cosine := distances(pair)
					gm.Expect(dot).To(gm.Equal(float64(exactDot)), pair.elementType)
					gm.Expect(euclidean).To(gm.Equal(float64(exactEuclidean)), pair.elementType)
					gm.Expect(cosine).To(gm.BeNumerically("~", exactCosine, 1e-12), pair.elementType)
				}
			})

			// The float results depend on the order the server adds the
			// terms in, so the specs check only that they were rounded.
			gg.It("rounds float32 and int32 distances to a 32-bit float when set to float", func() {
				setDistancePrecision("float")

				for _, pair := range []vectorPair{float32Pair, int32Pair} {
					dot, euclidean, cosine := distances(pair)
					for _, distance := range []struct {
						metric       string
						value, exact float64
					}{{"dot", dot, exactDot}, {"euclidean", euclidean, exactEuclidean}, {"cosine", cosine, exactCosine}} {
						gm.Expect(float64(float32(distance.value))).To(gm.Equal(distance.value), pair.elementType+" "+distance.metric)
						gm.Expect(distance.value).ToNot(gm.Equal(distance.exact), pair.elementType+" "+distance.metric)
					}
				}
			})

			gg.It("computes float64 distances in double whatever the setting", func() {
				for _, precision := range []string{"float", "double"} {
					setDistancePrecision(precision)

					dot, euclidean, cosine := distances(float64Pair)
					gm.Expect(dot).To(gm.Equal(float64(exactDot)), precision)
					gm.Expect(euclidean).To(gm.Equal(float64(exactEuclidean)), precision)
					gm.Expect(cosine).To(gm.BeNumerically("~", exactCosine, 1e-12), precision)
				}
			})

			gg.It("uses the setting in a Top-K query and in a filter", func() {
				if !client.GetNodes()[0].SupportsQueryOrderBy() {
					gg.Skip("Top-K requires a server with Top-K support")
				}
				gm.Expect(put(as.NewBin(binName, float32Pair.stored))).To(gm.Succeed())
				dotProduct := as.ExpVectorDistance(as.VectorDotProduct, float32Pair.query, as.ExpVectorBin(binName))

				topDot := func() any {
					statement := as.NewStatement(ns, set)
					statement.Operations = []*as.Operation{as.ExpReadOp("dot", dotProduct, as.ExpReadFlagDefault)}
					statement.SetOrderBy("dot", as.BinDataTypeDouble, as.OrderDesc)
					statement.SetTopK(1)
					recordset, err := client.Query(nil, statement)
					gm.Expect(err).ToNot(gm.HaveOccurred())
					var dots []any
					for result := range recordset.Results() {
						gm.Expect(result.Err).ToNot(gm.HaveOccurred())
						dots = append(dots, result.Record.Bins["dot"])
					}
					gm.Expect(dots).To(gm.HaveLen(1))
					return dots[0]
				}
				getWithExactDot := func() as.Error {
					policy := as.NewPolicy()
					policy.FilterExpression = as.ExpEq(dotProduct, as.ExpFloatVal(exactDot))
					_, err := client.Get(policy, key)
					return err
				}

				setDistancePrecision("double")
				gm.Expect(topDot()).To(gm.Equal(float64(exactDot)))
				gm.Expect(getWithExactDot()).To(gm.Succeed())

				setDistancePrecision("float")
				gm.Expect(topDot()).ToNot(gm.Equal(float64(exactDot)))
				err := getWithExactDot()
				gm.Expect(err).To(gm.HaveOccurred())
				gm.Expect(err.Matches(ast.FILTERED_OUT)).To(gm.BeTrue(), err.Error())
			})
		})

		// A squared Euclidean distance too large for a double is +Inf. A
		// float32 dot product that overflows is computed again in double. A
		// float64 dot product that overflows can't be computed.
		gg.Context("when a distance overflows", func() {
			maxFloat32 := float32(math.MaxFloat32)

			readDistance := func(distance *as.Expression, flags as.ExpReadFlags) (any, as.Error) {
				record, err := client.Operate(nil, key, as.ExpReadOp("d", distance, flags))
				if err != nil {
					return nil, err
				}
				return record.Bins["d"], nil
			}

			gg.It("returns +Inf for a squared Euclidean distance that overflows", func() {
				for _, pair := range []struct {
					elementType   string
					stored, query *as.Vector
				}{
					{"float32", mustVector(as.NewVectorFloat32([]float32{maxFloat32, 0})), mustVector(as.NewVectorFloat32([]float32{-maxFloat32, 0}))},
					{"float64", mustVector(as.NewVectorFloat64([]float64{1e300, 0})), mustVector(as.NewVectorFloat64([]float64{-1e300, 0}))},
				} {
					gm.Expect(put(as.NewBin(binName, pair.stored))).To(gm.Succeed())
					distance := as.ExpVectorDistance(as.VectorEuclideanSquared, pair.query, as.ExpVectorBin(binName))

					for _, flags := range []as.ExpReadFlags{as.ExpReadFlagDefault, as.ExpReadFlagEvalNoFail} {
						value, err := readDistance(distance, flags)
						gm.Expect(err).ToNot(gm.HaveOccurred(), pair.elementType)
						gm.Expect(value).To(gm.Equal(math.Inf(1)), pair.elementType)
					}
				}
			})

			gg.It("computes an overflowing float32 dot product in double", func() {
				gm.Expect(put(as.NewBin(binName, mustVector(as.NewVectorFloat32([]float32{maxFloat32, maxFloat32}))))).To(gm.Succeed())
				inDouble := 2 * float64(maxFloat32) * float64(maxFloat32)

				for _, query := range []struct {
					elements []float32
					want     float64
				}{
					{[]float32{maxFloat32, maxFloat32}, inDouble},
					{[]float32{-maxFloat32, -maxFloat32}, -inDouble},
				} {
					distance := as.ExpVectorDistance(as.VectorDotProduct, mustVector(as.NewVectorFloat32(query.elements)), as.ExpVectorBin(binName))
					value, err := readDistance(distance, as.ExpReadFlagDefault)
					gm.Expect(err).ToNot(gm.HaveOccurred())
					gm.Expect(value).To(gm.Equal(query.want))
				}
			})

			gg.It("can't compute an overflowing float64 dot product", func() {
				gm.Expect(put(as.NewBin(binName, mustVector(as.NewVectorFloat64([]float64{1e300, 1e300}))))).To(gm.Succeed())

				for _, query := range [][]float64{{1e300, 1e300}, {-1e300, -1e300}} {
					distance := as.ExpVectorDistance(as.VectorDotProduct, mustVector(as.NewVectorFloat64(query)), as.ExpVectorBin(binName))

					value, err := readDistance(distance, as.ExpReadFlagEvalNoFail)
					gm.Expect(err).ToNot(gm.HaveOccurred())
					gm.Expect(value).To(gm.BeNil())

					_, err = readDistance(distance, as.ExpReadFlagDefault)
					gm.Expect(err).To(gm.HaveOccurred())
					gm.Expect(err.Matches(ast.OP_NOT_APPLICABLE)).To(gm.BeTrue(), err.Error())

					policy := as.NewPolicy()
					policy.FilterExpression = as.ExpLess(distance, as.ExpFloatVal(0))
					_, err = client.Get(policy, key)
					gm.Expect(err).To(gm.HaveOccurred())
					gm.Expect(err.Matches(ast.FILTERED_OUT)).To(gm.BeTrue(), err.Error())
				}
			})

			gg.It("ranks a +Inf distance as the largest value and leaves out a record whose distance it cannot compute", func() {
				if !client.GetNodes()[0].SupportsQueryOrderBy() {
					gg.Skip("Top-K requires a server with Top-K support")
				}

				// Squared Euclidean distances to the query: id 0 is +Inf, id 1
				// is 1, id 2 is 9, and id 3 has no vector.
				query := mustVector(as.NewVectorFloat64([]float64{-1e300, 0}))
				storedVectors := []*as.Vector{
					mustVector(as.NewVectorFloat64([]float64{1e300, 0})),
					mustVector(as.NewVectorFloat64([]float64{-1e300, 1})),
					mustVector(as.NewVectorFloat64([]float64{-1e300, 3})),
					nil,
				}
				recordKeys := make([]*as.Key, len(storedVectors))
				for id, stored := range storedVectors {
					var err as.Error
					recordKeys[id], err = as.NewKey(ns, set, id)
					gm.Expect(err).ToNot(gm.HaveOccurred())
					bins := []*as.Bin{as.NewBin("id", id)}
					if stored != nil {
						bins = append(bins, as.NewBin(binName, stored))
					}
					gm.Expect(client.PutBins(nil, recordKeys[id], bins...)).To(gm.Succeed())
				}
				defer func() {
					for _, recordKey := range recordKeys {
						client.Delete(nil, recordKey)
					}
				}()

				rankedIDs := func(direction as.OrderDirection, flags as.ExpReadFlags) ([]int, as.Error) {
					statement := as.NewStatement(ns, set)
					statement.Operations = []*as.Operation{
						as.GetBinOp("id"),
						as.ExpReadOp("d", as.ExpVectorDistance(as.VectorEuclideanSquared, query, as.ExpVectorBin(binName)), flags),
					}
					statement.SetOrderBy("d", as.BinDataTypeDouble, direction)
					statement.SetTopK(10)
					recordset, err := client.Query(nil, statement)
					gm.Expect(err).ToNot(gm.HaveOccurred())
					var ids []int
					var queryErr as.Error
					for result := range recordset.Results() {
						if result.Err != nil {
							if queryErr == nil {
								queryErr = result.Err
							}
							continue
						}
						ids = append(ids, result.Record.Bins["id"].(int))
					}
					return ids, queryErr
				}

				// A record whose distance can't be computed is left out, or
				// ranks last in either direction with ExpReadFlagEvalNoFail.
				ids, err := rankedIDs(as.OrderAsc, as.ExpReadFlagDefault)
				gm.Expect(err).ToNot(gm.HaveOccurred())
				gm.Expect(ids).To(gm.Equal([]int{1, 2, 0}))

				ids, err = rankedIDs(as.OrderDesc, as.ExpReadFlagDefault)
				gm.Expect(err).ToNot(gm.HaveOccurred())
				gm.Expect(ids).To(gm.Equal([]int{0, 2, 1}))

				ids, err = rankedIDs(as.OrderAsc, as.ExpReadFlagEvalNoFail)
				gm.Expect(err).ToNot(gm.HaveOccurred())
				gm.Expect(ids).To(gm.Equal([]int{1, 2, 0, 3}))

				ids, err = rankedIDs(as.OrderDesc, as.ExpReadFlagEvalNoFail)
				gm.Expect(err).ToNot(gm.HaveOccurred())
				gm.Expect(ids).To(gm.Equal([]int{0, 2, 1, 3}))
			})
		})
	})

	gg.Context("vectors inside expressions, contexts and UDF arguments", func() {
		embedding := mustVector(as.NewVectorFloat32([]float32{0.5, -0.5}))

		// An expression can't hold a vector inside a list literal: the server
		// rejects the expression when it builds it.
		gg.Context("in a list literal", func() {
			holdsEmbedding := as.ExpGreater(
				as.ExpListGetByValueList(as.ListReturnTypeCount, as.ExpListVal(as.NewVectorValue(embedding)), as.ExpListBin("embs")),
				as.ExpIntVal(0),
			)
			increment := as.ExpNumAdd(as.ExpIntLoopVar(as.VALUE), as.ExpIntVal(1))

			filter := func() as.Error {
				policy := as.NewPolicy()
				policy.ErrorDetailVerbosity = 2
				policy.FilterExpression = holdsEmbedding
				_, err := client.Get(policy, key)
				return err
			}

			uses := []struct {
				name string
				run  func() as.Error
			}{
				{"a filter expression", filter},
				{"an expression read operation", operation(as.ExpReadOp("hits", holdsEmbedding, as.ExpReadFlagDefault))},
				{"an expression write operation", operation(as.ExpWriteOp("copy", as.ExpListVal(as.NewVectorValue(embedding)), as.ExpWriteFlagDefault))},
				{"a context filter", operation(as.SelectByPath("chunks", as.EXP_PATH_SELECT_VALUE, as.CtxAllChildrenWithFilter(holdsEmbedding)))},
				{"modify by path", operation(as.ModifyByPath("chunks", as.EXP_PATH_MODIFY_DEFAULT, increment,
					as.CtxAllChildrenWithFilter(holdsEmbedding), as.CtxMapKey(as.NewValue("hits"))))},
			}

			for _, use := range uses {
				gg.It("rejects "+use.name, func() {
					gm.Expect(put(as.NewBin("embs", []any{1, 2}), as.NewBin("chunks", []any{map[any]any{"hits": 0}}))).To(gm.Succeed())
					before, err := client.Get(nil, key)
					gm.Expect(err).ToNot(gm.HaveOccurred())

					expectServerError(use.run(), ast.PARAMETER_ERROR, "expression literal: list/map cannot hold a vector")

					after, err := client.Get(nil, key)
					gm.Expect(err).ToNot(gm.HaveOccurred())
					gm.Expect(after.Generation).To(gm.Equal(before.Generation))
				})
			}
		})

		gg.It("refuses a map literal with a vector key among other keys before sending it", func() {
			gm.Expect(put(as.NewBin("id", 1))).To(gm.Succeed())

			policy := as.NewPolicy()
			policy.ErrorDetailVerbosity = 2
			policy.FilterExpression = as.ExpEq(
				as.ExpMapVal(as.NewMapValue(map[any]any{embedding: 1, "other": 2})),
				as.ExpMapBin("m"),
			)
			_, err := client.Get(policy, key)
			expectVectorMapKeyRefused(err)
		})

		gg.Context("in UDFs", func() {
			const moduleName = "vector_udf"
			const module = `
function store(rec, value)
  rec['stored'] = value
  if aerospike:exists(rec) then aerospike:update(rec) else aerospike:create(rec) end
  return 0
end

function copy(rec)
  rec['copied'] = rec['vec']
  aerospike:update(rec)
  return 0
end

function store_invalid_vector(rec)
  local invalid = bytes(0)
  bytes.set_type(invalid, 16)
  rec['stored'] = invalid
  if aerospike:exists(rec) then aerospike:update(rec) else aerospike:create(rec) end
  return 0
end

function store_in_list(rec, value)
  rec['stored'] = list{value}
  if aerospike:exists(rec) then aerospike:update(rec) else aerospike:create(rec) end
  return 0
end

function echo(rec, value)
  return value
end

function read_vec(rec)
  return rec['vec']
end
`

			gg.BeforeEach(func() {
				registerUDF(module, moduleName+".lua")
			})

			gg.AfterEach(func() {
				removeUDF(moduleName + ".lua")
			})

			gg.It("stores a vector argument a UDF writes as a vector bin", func() {
				_, err := client.Execute(nil, key, moduleName, "store", as.NewVectorValue(embedding))
				gm.Expect(err).ToNot(gm.HaveOccurred())
				gm.Expect(getVector("stored").Equal(embedding)).To(gm.BeTrue())
			})

			gg.It("stores a vector argument through a batch UDF on every record", func() {
				calls := make([]as.BatchRecordIfc, 3)
				for index := range calls {
					calls[index] = as.NewBatchUDF(nil, newKey(index), moduleName, "store", as.NewVectorValue(embedding))
				}

				gm.Expect(client.BatchOperate(nil, calls)).To(gm.Succeed())
				for index, call := range calls {
					result := call.BatchRec()
					gm.Expect(result.ResultCode).To(gm.Equal(ast.OK), "record %d", index)

					record, err := client.Get(nil, result.Key, "stored")
					gm.Expect(err).ToNot(gm.HaveOccurred())
					gm.Expect(expectVector(record.Bins["stored"]).Equal(embedding)).To(gm.BeTrue(), "record %d", index)
				}
			})

			gg.It("keeps the vector type when a UDF copies a vector bin to another bin", func() {
				gm.Expect(put(as.NewBin("vec", embedding))).To(gm.Succeed())

				_, err := client.Execute(nil, key, moduleName, "copy")
				gm.Expect(err).ToNot(gm.HaveOccurred())
				gm.Expect(getVector("copied").Equal(embedding)).To(gm.BeTrue())
			})

			gg.It("rejects invalid vector bytes a UDF writes", func() {
				_, err := client.Execute(withErrorDetails(), key, moduleName, "store_invalid_vector")
				expectServerError(err, ast.PARAMETER_ERROR, "vector: value size 0 smaller than 6-byte header")

				exists, err := client.Exists(nil, key)
				gm.Expect(err).ToNot(gm.HaveOccurred())
				gm.Expect(exists).To(gm.BeFalse())
			})

			gg.It("rejects a list holding a vector that a UDF writes", func() {
				_, err := client.Execute(withErrorDetails(), key, moduleName, "store_in_list", as.NewVectorValue(embedding))
				expectServerError(err, ast.PARAMETER_ERROR, "list/map cannot hold a vector")

				exists, err := client.Exists(nil, key)
				gm.Expect(err).ToNot(gm.HaveOccurred())
				gm.Expect(exists).To(gm.BeFalse())
			})

			// The server labels every Lua bytes return value BLOB: the bytes come
			// back unchanged, the vector type does not (NOTES Q5).
			gg.It("returns a vector from a UDF as plain bytes", func() {
				gg.Skip("Server feedback needed: should a UDF return a vector as a vector or as a blob? (NOTES Q5)")

				gm.Expect(put(as.NewBin("vec", embedding))).To(gm.Succeed())

				fromArgument, err := client.Execute(nil, key, moduleName, "echo", as.NewVectorValue(embedding))
				gm.Expect(err).ToNot(gm.HaveOccurred())
				gm.Expect(fromArgument).To(gm.Equal(embedding.Bytes()))

				fromBin, err := client.Execute(nil, key, moduleName, "read_vec")
				gm.Expect(err).ToNot(gm.HaveOccurred())
				gm.Expect(fromBin).To(gm.Equal(embedding.Bytes()))
			})
		})
	})

	gg.Context("other commands", func() {
		gg.It("writes and reads a vector in one operate command", func() {
			vector := mustVector(as.NewVectorInt32([]int32{3, 1, 4}))
			record, err := client.Operate(nil, key, as.PutOp(as.NewBin(binName, vector)), as.GetBinOp(binName))
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(expectVector(record.Bins[binName]).Equal(vector)).To(gm.BeTrue())
		})

		gg.It("writes and reads vectors through batch commands", func() {
			batchKeys := make([]*as.Key, 3)
			batchWrites := make([]as.BatchRecordIfc, len(batchKeys))
			for index := range batchKeys {
				var err as.Error
				batchKeys[index], err = as.NewKey(ns, set, randString(50))
				gm.Expect(err).ToNot(gm.HaveOccurred())
				vector := mustVector(as.NewVectorFloat32([]float32{float32(index)}))
				batchWrites[index] = as.NewBatchWrite(nil, batchKeys[index], as.PutOp(as.NewBin(binName, vector)))
			}
			defer func() {
				for _, batchKey := range batchKeys {
					client.Delete(nil, batchKey)
				}
			}()

			gm.Expect(client.BatchOperate(nil, batchWrites)).To(gm.Succeed())
			for _, batchWrite := range batchWrites {
				gm.Expect(batchWrite.BatchRec().ResultCode).To(gm.Equal(ast.OK))
			}

			records, err := client.BatchGet(nil, batchKeys, binName)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			for index, record := range records {
				want := mustVector(as.NewVectorFloat32([]float32{float32(index)}))
				gm.Expect(expectVector(record.Bins[binName]).Equal(want)).To(gm.BeTrue())
			}
		})

		gg.It("returns every vector from a query over the set", func() {
			const recordCount = 5
			queryKeys := make([]*as.Key, recordCount)
			for id := range queryKeys {
				var err as.Error
				queryKeys[id], err = as.NewKey(ns, set, randString(50))
				gm.Expect(err).ToNot(gm.HaveOccurred())
				vector := mustVector(as.NewVectorFloat32([]float32{float32(id), float32(id)}))
				gm.Expect(client.PutBins(nil, queryKeys[id], as.NewBin("id", id), as.NewBin(binName, vector))).To(gm.Succeed())
			}
			defer func() {
				for _, queryKey := range queryKeys {
					client.Delete(nil, queryKey)
				}
			}()

			recordset, err := client.Query(nil, as.NewStatement(ns, set))
			gm.Expect(err).ToNot(gm.HaveOccurred())

			seen := map[int]bool{}
			for result := range recordset.Results() {
				gm.Expect(result.Err).ToNot(gm.HaveOccurred())
				id := result.Record.Bins["id"].(int)
				want := mustVector(as.NewVectorFloat32([]float32{float32(id), float32(id)}))
				gm.Expect(expectVector(result.Record.Bins[binName]).Equal(want)).To(gm.BeTrue(), "record %d", id)
				seen[id] = true
			}
			gm.Expect(seen).To(gm.HaveLen(recordCount))
		})

		gg.It("writes back a record it read with Put, a generation check or a batch write, leaving every bin unchanged", func() {
			original := as.BinMap{
				binName: mustVector(as.NewVectorFloat64([]float64{0.25, -1.5})),
				"id":    1,
				"name":  "doc",
				"score": 2.5,
				"list":  []any{1, "x"},
				"map":   map[any]any{"k": 1},
			}
			gm.Expect(client.Put(nil, key, original)).To(gm.Succeed())

			read := func() *as.Record {
				record, err := client.Get(nil, key)
				gm.ExpectWithOffset(1, err).ToNot(gm.HaveOccurred())
				gm.ExpectWithOffset(1, record.Bins).To(gm.Equal(original))
				return record
			}

			gm.Expect(client.Put(nil, key, read().Bins)).To(gm.Succeed())

			record := read()
			checkGeneration := as.NewWritePolicy(record.Generation, 0)
			checkGeneration.GenerationPolicy = as.EXPECT_GEN_EQUAL
			gm.Expect(client.Put(checkGeneration, key, record.Bins)).To(gm.Succeed())

			record = read()
			writeEveryBin := make([]*as.Operation, 0, len(record.Bins))
			for name, value := range record.Bins {
				writeEveryBin = append(writeEveryBin, as.PutOp(as.NewBin(name, value)))
			}
			batchWrite := as.NewBatchWrite(nil, key, writeEveryBin...)
			gm.Expect(client.BatchOperate(nil, []as.BatchRecordIfc{batchWrite})).To(gm.Succeed())
			gm.Expect(batchWrite.BatchRec().ResultCode).To(gm.Equal(ast.OK))

			gm.Expect(read().Generation).To(gm.Equal(record.Generation + 1))
		})
	})

	// Each scanned record holds a vector, a list and a map, so a typed vector
	// can be told apart from a raw or decoded list or map.
	gg.Context("scans", func() {
		vectorFor := func(id int) *as.Vector {
			return mustVector(as.NewVectorFloat32([]float32{float32(id), -float32(id), 0.5}))
		}

		putRecords := func(count int) {
			for id := 0; id < count; id++ {
				gm.Expect(client.PutBins(nil, newKey(id),
					as.NewBin("id", id),
					as.NewBin(binName, vectorFor(id)),
					as.NewBin("list", []any{id, "x"}),
					as.NewBin("map", map[any]any{"id": id}),
				)).To(gm.Succeed())
			}
		}

		// idOf returns the id of a scanned record from its digest, so it works
		// when the scan returns no id bin.
		idOf := func(record *as.Record) int {
			for _, recordKey := range extraKeys {
				if string(recordKey.Digest()) == string(record.Key.Digest()) {
					return recordKey.Value().GetObject().(int)
				}
			}
			gg.Fail("scan returned a record this spec did not write")
			return -1
		}

		scan := func(policy *as.ScanPolicy, filter *as.PartitionFilter, binNames ...string) []*as.Record {
			recordset, err := client.ScanPartitions(policy, filter, ns, set, binNames...)
			gm.ExpectWithOffset(1, err).ToNot(gm.HaveOccurred())

			var records []*as.Record
			for result := range recordset.Results() {
				gm.ExpectWithOffset(1, result.Err).ToNot(gm.HaveOccurred())
				records = append(records, result.Record)
			}
			return records
		}

		gg.It("returns vector bins as vectors whether lists and maps are decoded or left raw", func() {
			const recordCount = 10
			putRecords(recordCount)

			for _, rawCDT := range []bool{false, true} {
				policy := as.NewScanPolicy()
				policy.RawCDT = rawCDT

				records := scan(policy, as.NewPartitionFilterAll())
				gm.Expect(records).To(gm.HaveLen(recordCount), "rawCDT %v", rawCDT)
				for _, record := range records {
					id := idOf(record)
					gm.Expect(expectVector(record.Bins[binName]).Equal(vectorFor(id))).To(gm.BeTrue(), "rawCDT %v, record %d", rawCDT, id)
					if !rawCDT {
						gm.Expect(record.Bins["list"]).To(gm.Equal([]any{id, "x"}))
						gm.Expect(record.Bins["map"]).To(gm.Equal(map[any]any{"id": id}))
						continue
					}
					gm.Expect(record.Bins["list"]).To(gm.BeAssignableToTypeOf(&as.RawBlobValue{}))
					gm.Expect(record.Bins["list"].(*as.RawBlobValue).ParticleType).To(gm.Equal(ParticleType.LIST))
					gm.Expect(record.Bins["map"]).To(gm.BeAssignableToTypeOf(&as.RawBlobValue{}))
					gm.Expect(record.Bins["map"].(*as.RawBlobValue).ParticleType).To(gm.Equal(ParticleType.MAP))
				}
			}
		})

		gg.It("returns the largest vector of each element type unchanged through a scan, compressed or not", func() {
			// The server caps the element array at 2^18 bytes. Every element differs,
			// so a misplaced or truncated byte changes the vector.
			largest := map[string]*as.Vector{}
			float16Bits := make([]uint16, 131072)
			for index := range float16Bits {
				float16Bits[index] = uint16(index % 0x7bff)
			}
			largest["float16"] = mustVector(as.NewVectorFloat16Bits(float16Bits))
			int32s := make([]int32, 65536)
			float32s := make([]float32, 65536)
			for index := range int32s {
				int32s[index] = int32(index*7919 - 1<<28)
				float32s[index] = float32(index) * -0.25
			}
			largest["int32"] = mustVector(as.NewVectorInt32(int32s))
			largest["float32"] = mustVector(as.NewVectorFloat32(float32s))
			float64s := make([]float64, 32768)
			for index := range float64s {
				float64s[index] = float64(index) * 1.5e100
			}
			largest["float64"] = mustVector(as.NewVectorFloat64(float64s))

			for elementType, vector := range largest {
				gm.Expect(client.PutBins(nil, newKey(elementType), as.NewBin("type", elementType), as.NewBin(binName, vector))).To(gm.Succeed())
			}

			for _, compressed := range []bool{false, true} {
				if compressed && !isEnterpriseEdition() {
					gg.Skip("compression requires Enterprise Edition")
				}
				policy := as.NewScanPolicy()
				policy.UseCompression = compressed

				records := scan(policy, as.NewPartitionFilterAll())
				gm.Expect(records).To(gm.HaveLen(len(largest)), "compressed %v", compressed)
				for _, record := range records {
					elementType := record.Bins["type"].(string)
					gm.Expect(expectVector(record.Bins[binName]).Equal(largest[elementType])).To(gm.BeTrue(), "compressed %v, %s", compressed, elementType)
				}
			}
		})

		gg.It("ranks the largest vectors the same with compression on and off", func() {
			if !isEnterpriseEdition() {
				gg.Skip("compression requires Enterprise Edition")
			}
			if !client.GetNodes()[0].SupportsQueryOrderBy() {
				gg.Skip("Top-K ranking requires a server with Top-K support")
			}

			// Every element of record id's vector is id, so its squared Euclidean
			// distance to the zero vector is exactly dimensions*id*id.
			const dimensions, recordCount = 32768, 6
			vectorFor := func(element float64) *as.Vector {
				elements := make([]float64, dimensions)
				for index := range elements {
					elements[index] = element
				}
				return mustVector(as.NewVectorFloat64(elements))
			}
			for id := recordCount - 1; id >= 0; id-- {
				gm.Expect(client.PutBins(nil, newKey(id), as.NewBin("id", id), as.NewBin(binName, vectorFor(float64(id))))).To(gm.Succeed())
			}

			type ranked struct {
				id       int
				distance float64
				vector   *as.Vector
			}
			nearestFive := func(compressed bool) []ranked {
				policy := as.NewQueryPolicy()
				policy.UseCompression = compressed
				statement := as.NewStatement(ns, set)
				statement.Operations = []*as.Operation{
					as.GetBinOp("id"),
					as.GetBinOp(binName),
					as.ExpReadOp("dist", as.ExpVectorDistance(as.VectorEuclideanSquared, vectorFor(0), as.ExpVectorBin(binName)), as.ExpReadFlagDefault),
				}
				statement.SetOrderBy("dist", as.BinDataTypeDouble, as.OrderAsc)
				statement.SetTopK(5)

				recordset, err := client.Query(policy, statement)
				gm.Expect(err).ToNot(gm.HaveOccurred())
				var results []ranked
				for result := range recordset.Results() {
					gm.Expect(result.Err).ToNot(gm.HaveOccurred(), "compressed %v", compressed)
					results = append(results, ranked{
						id:       result.Record.Bins["id"].(int),
						distance: result.Record.Bins["dist"].(float64),
						vector:   expectVector(result.Record.Bins[binName]),
					})
				}
				return results
			}

			for _, compressed := range []bool{false, true} {
				results := nearestFive(compressed)
				gm.Expect(results).To(gm.HaveLen(5), "compressed %v", compressed)
				for rank, result := range results {
					gm.Expect(result.id).To(gm.Equal(rank), "compressed %v", compressed)
					gm.Expect(result.distance).To(gm.Equal(float64(dimensions*rank*rank)), "compressed %v", compressed)
					gm.Expect(result.vector.Equal(vectorFor(float64(rank)))).To(gm.BeTrue(), "compressed %v, id %d", compressed, rank)
				}
			}
		})

		gg.It("returns only the vector bin when a scan selects it", func() {
			const recordCount = 5
			putRecords(recordCount)

			records := scan(nil, as.NewPartitionFilterAll(), binName)
			gm.Expect(records).To(gm.HaveLen(recordCount))
			for _, record := range records {
				gm.Expect(record.Bins).To(gm.HaveLen(1))
				gm.Expect(expectVector(record.Bins[binName]).Equal(vectorFor(idOf(record)))).To(gm.BeTrue())
			}
		})

		gg.It("returns every record once, vectors intact, when a scan is paged with MaxRecords", func() {
			const recordCount, pageSize = 20, 6
			putRecords(recordCount)

			policy := as.NewScanPolicy()
			policy.MaxRecords = pageSize
			filter := as.NewPartitionFilterAll()

			seen := map[int]bool{}
			for pages := 1; !filter.IsDone(); pages++ {
				gm.Expect(pages).To(gm.BeNumerically("<=", recordCount), "the scan never finished")
				page := scan(policy, filter)
				gm.Expect(len(page)).To(gm.BeNumerically("<=", pageSize))
				for _, record := range page {
					id := idOf(record)
					gm.Expect(seen).ToNot(gm.HaveKey(id), "record %d returned twice", id)
					seen[id] = true
					gm.Expect(expectVector(record.Bins[binName]).Equal(vectorFor(id))).To(gm.BeTrue(), "record %d", id)
				}
			}
			gm.Expect(seen).To(gm.HaveLen(recordCount))
		})

		gg.It("returns every record without bins and without an error when a scan includes no bin data", func() {
			const recordCount = 10
			putRecords(recordCount)

			policy := as.NewScanPolicy()
			policy.IncludeBinData = false

			records := scan(policy, as.NewPartitionFilterAll())
			gm.Expect(records).To(gm.HaveLen(recordCount))
			seen := map[int]bool{}
			for _, record := range records {
				gm.Expect(record.Bins).To(gm.BeEmpty())
				gm.Expect(record.Generation).To(gm.Equal(uint32(1)))
				seen[idOf(record)] = true
			}
			gm.Expect(seen).To(gm.HaveLen(recordCount))
		})
	})

	gg.Context("in multi-record transactions", func() {
		first := mustVector(as.NewVectorFloat32([]float32{1, 2, 3}))
		second := mustVector(as.NewVectorFloat32([]float32{4, 5, 6}))

		gg.BeforeEach(func() {
			if serverIsOlderThan("8") {
				gg.Skip("transactions require server 8.0 or later")
			}
			if !as.ConfiguredAsStrongConsistency(client, ns) {
				gg.Skip("transactions require a strong consistency namespace")
			}
		})

		inTxn := func(txn *as.Txn) *as.WritePolicy {
			policy := as.NewWritePolicy(0, 0)
			policy.Txn = txn
			return policy
		}

		gg.It("commits a vector written in a transaction and reads it back as a vector", func() {
			txn := as.NewTxn()
			gm.Expect(client.PutBins(inTxn(txn), key, as.NewBin(binName, first))).To(gm.Succeed())

			readInTxn := as.NewPolicy()
			readInTxn.Txn = txn
			record, err := client.Get(readInTxn, key, binName)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(expectVector(record.Bins[binName]).Equal(first)).To(gm.BeTrue())

			status, err := client.Commit(txn)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(status).To(gm.Equal(as.CommitStatusOK))
			gm.Expect(getVector(binName).Equal(first)).To(gm.BeTrue())
		})

		gg.It("keeps the earlier vector when a transaction that replaced it is aborted", func() {
			gm.Expect(put(as.NewBin(binName, first))).To(gm.Succeed())

			txn := as.NewTxn()
			gm.Expect(client.PutBins(inTxn(txn), key, as.NewBin(binName, second))).To(gm.Succeed())

			status, err := client.Abort(txn)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(status).To(gm.Equal(as.AbortStatusOK))
			gm.Expect(getVector(binName).Equal(first)).To(gm.BeTrue())
		})

		gg.It("commits vectors written by a batch in a transaction", func() {
			batchKeys := make([]*as.Key, 2)
			for index := range batchKeys {
				var err as.Error
				batchKeys[index], err = as.NewKey(ns, set, randString(50))
				gm.Expect(err).ToNot(gm.HaveOccurred())
			}
			defer func() {
				for _, batchKey := range batchKeys {
					client.Delete(nil, batchKey)
				}
			}()

			txn := as.NewTxn()
			batchPolicy := as.NewBatchPolicy()
			batchPolicy.Txn = txn
			writes := []as.BatchRecordIfc{
				as.NewBatchWrite(nil, batchKeys[0], as.PutOp(as.NewBin(binName, first))),
				as.NewBatchWrite(nil, batchKeys[1], as.PutOp(as.NewBin(binName, second))),
			}
			gm.Expect(client.BatchOperate(batchPolicy, writes)).To(gm.Succeed())
			for _, write := range writes {
				gm.Expect(write.BatchRec().ResultCode).To(gm.Equal(ast.OK))
			}

			status, err := client.Commit(txn)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(status).To(gm.Equal(as.CommitStatusOK))

			records, err := client.BatchGet(nil, batchKeys, binName)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(expectVector(records[0].Bins[binName]).Equal(first)).To(gm.BeTrue())
			gm.Expect(expectVector(records[1].Bins[binName]).Equal(second)).To(gm.BeTrue())
		})

		readPolicyIn := func(txn *as.Txn) *as.BasePolicy {
			policy := as.NewPolicy()
			policy.Txn = txn
			return policy
		}

		gg.It("computes distances on the vector a transaction wrote, not the one committed before", func() {
			gm.Expect(put(as.NewBin(binName, first))).To(gm.Succeed())
			distanceToSecond := as.ExpVectorDistance(as.VectorEuclideanSquared, second, as.ExpVectorBin(binName))

			txn := as.NewTxn()
			gm.Expect(client.PutBins(inTxn(txn), key, as.NewBin(binName, second))).To(gm.Succeed())

			record, err := client.Operate(inTxn(txn), key, as.ExpReadOp("dist", distanceToSecond, as.ExpReadFlagDefault))
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(record.Bins["dist"]).To(gm.Equal(0.0))

			matchingSecond := readPolicyIn(txn)
			matchingSecond.FilterExpression = as.ExpEq(distanceToSecond, as.ExpFloatVal(0))
			_, err = client.Get(matchingSecond, key)
			gm.Expect(err).ToNot(gm.HaveOccurred())

			status, err := client.Abort(txn)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(status).To(gm.Equal(as.AbortStatusOK))
			gm.Expect(getVector(binName).Equal(first)).To(gm.BeTrue())
		})

		gg.It("keeps a vector record a transaction created out of sight until commit, and removes it on abort", func() {
			txn := as.NewTxn()
			gm.Expect(client.PutBins(inTxn(txn), key, as.NewBin(binName, first))).To(gm.Succeed())

			exists, err := client.Exists(nil, key)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(exists).To(gm.BeFalse())

			status, err := client.Abort(txn)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(status).To(gm.Equal(as.AbortStatusOK))

			exists, err = client.Exists(nil, key)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(exists).To(gm.BeFalse())
		})

		gg.It("commits the other writes of a transaction in which a list holding a vector was rejected", func() {
			otherKey := newKey(randString(50))

			txn := as.NewTxn()
			gm.Expect(client.PutBins(inTxn(txn), key, as.NewBin(binName, first))).To(gm.Succeed())
			err := client.PutBins(inTxn(txn), otherKey, as.NewBin("list", []any{second}))
			gm.Expect(err).To(gm.HaveOccurred())
			gm.Expect(err.Matches(ast.PARAMETER_ERROR)).To(gm.BeTrue(), err.Error())

			status, err := client.Commit(txn)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(status).To(gm.Equal(as.CommitStatusOK))
			gm.Expect(getVector(binName).Equal(first)).To(gm.BeTrue())

			exists, err := client.Exists(nil, otherKey)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(exists).To(gm.BeFalse())
		})

		gg.It("ranks the committed vector in a Top-K query given the transaction, and the transaction's vector after commit", func() {
			if !client.GetNodes()[0].SupportsQueryOrderBy() {
				gg.Skip("Top-K requires a server with Top-K support")
			}
			gm.Expect(put(as.NewBin(binName, first))).To(gm.Succeed())

			nearestDistance := func(policy *as.QueryPolicy) []any {
				statement := as.NewStatement(ns, set)
				statement.Operations = []*as.Operation{
					as.ExpReadOp("dist", as.ExpVectorDistance(as.VectorEuclideanSquared, second, as.ExpVectorBin(binName)), as.ExpReadFlagDefault),
				}
				statement.SetOrderBy("dist", as.BinDataTypeDouble, as.OrderAsc)
				statement.SetTopK(1)

				recordset, err := client.Query(policy, statement)
				gm.ExpectWithOffset(1, err).ToNot(gm.HaveOccurred())
				var distances []any
				for result := range recordset.Results() {
					gm.ExpectWithOffset(1, result.Err).ToNot(gm.HaveOccurred())
					distances = append(distances, result.Record.Bins["dist"])
				}
				return distances
			}

			txn := as.NewTxn()
			gm.Expect(client.PutBins(inTxn(txn), key, as.NewBin(binName, second))).To(gm.Succeed())

			givenTxn := as.NewQueryPolicy()
			givenTxn.Txn = txn
			gm.Expect(nearestDistance(givenTxn)).To(gm.Equal([]any{27.0}))

			status, err := client.Commit(txn)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(status).To(gm.Equal(as.CommitStatusOK))
			gm.Expect(nearestDistance(nil)).To(gm.Equal([]any{0.0}))
		})
	})

	gg.Context("on a strong consistency namespace", func() {
		gg.BeforeEach(func() {
			if !as.ConfiguredAsStrongConsistency(client, ns) {
				gg.Skip("linearizable reads require a strong consistency namespace")
			}
		})

		gg.It("returns the last written vector from a linearizable read and batch read", func() {
			first := mustVector(as.NewVectorFloat32([]float32{1, 2, 3}))
			second := mustVector(as.NewVectorFloat32([]float32{4, 5, 6}))
			gm.Expect(put(as.NewBin(binName, first))).To(gm.Succeed())
			gm.Expect(put(as.NewBin(binName, second))).To(gm.Succeed())

			linearize := as.NewPolicy()
			linearize.ReadModeSC = as.ReadModeSCLinearize
			record, err := client.Get(linearize, key, binName)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(expectVector(record.Bins[binName]).Equal(second)).To(gm.BeTrue())

			batchLinearize := as.NewBatchPolicy()
			batchLinearize.ReadModeSC = as.ReadModeSCLinearize
			records, err := client.BatchGet(batchLinearize, []*as.Key{key}, binName)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(expectVector(records[0].Bins[binName]).Equal(second)).To(gm.BeTrue())
		})

		gg.It("returns the exact top k by a bin and by distance from a linearizable query", func() {
			if !client.GetNodes()[0].SupportsQueryOrderBy() {
				gg.Skip("Top-K requires a server with Top-K support")
			}
			for id := range 10 {
				gm.Expect(client.PutBins(nil, newKey(id),
					as.NewBin("id", id),
					as.NewBin(binName, mustVector(as.NewVectorFloat32([]float32{float32(id), 0, 0}))),
				)).To(gm.Succeed())
			}

			linearize := as.NewQueryPolicy()
			linearize.ReadModeSC = as.ReadModeSCLinearize
			queryIDs := func(statement *as.Statement) []int {
				recordset, err := client.Query(linearize, statement)
				gm.ExpectWithOffset(1, err).ToNot(gm.HaveOccurred())
				var ids []int
				for result := range recordset.Results() {
					gm.ExpectWithOffset(1, result.Err).ToNot(gm.HaveOccurred())
					ids = append(ids, result.Record.Bins["id"].(int))
				}
				return ids
			}

			byID := as.NewStatement(ns, set, "id")
			byID.SetOrderBy("id", as.BinDataTypeInteger, as.OrderDesc)
			byID.SetTopK(3)
			gm.Expect(queryIDs(byID)).To(gm.Equal([]int{9, 8, 7}))

			nearest := as.NewStatement(ns, set)
			nearest.Operations = []*as.Operation{
				as.GetBinOp("id"),
				as.ExpReadOp("dist", as.ExpVectorDistance(as.VectorEuclideanSquared, mustVector(as.NewVectorFloat32([]float32{0, 0, 0})), as.ExpVectorBin(binName)), as.ExpReadFlagDefault),
			}
			nearest.SetOrderBy("dist", as.BinDataTypeDouble, as.OrderAsc)
			nearest.SetTopK(3)
			gm.Expect(queryIDs(nearest)).To(gm.Equal([]int{0, 1, 2}))
		})
	})

	gg.Context("on a cluster without vector support", func() {
		vector := mustVector(as.NewVectorFloat32([]float32{1, 2}))
		containsVector := as.ExpEq(as.ExpListVal(as.NewVectorValue(vector)), as.ExpListVal(as.NewVectorValue(vector)))

		expectRefused := func(err as.Error) {
			gm.ExpectWithOffset(1, err).To(gm.HaveOccurred())
			gm.ExpectWithOffset(1, err.Matches(ast.PARAMETER_ERROR)).To(gm.BeTrue(), err.Error())
			gm.ExpectWithOffset(1, err.Error()).To(gm.ContainSubstring("Vector is not supported by all nodes in the cluster"))
			gm.ExpectWithOffset(1, err.IsInDoubt()).To(gm.BeFalse())
		}

		// A client of its own, so the shared client's view of the cluster is
		// never changed.
		var clientWithoutVectorSupport *as.Client

		gg.BeforeEach(func() {
			var err as.Error
			clientWithoutVectorSupport, err = as.NewClientWithPolicyAndHost(clientPolicy, dbHosts...)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			clientWithoutVectorSupport.Cluster().SetVectorSupportForTest(false)
		})

		gg.AfterEach(func() {
			clientWithoutVectorSupport.Close()
		})

		gg.It("refuses a vector bin before anything is sent", func() {
			expectRefused(clientWithoutVectorSupport.PutBins(nil, key, as.NewBin(binName, vector)))

			exists, err := client.Exists(nil, key)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(exists).To(gm.BeFalse())
		})

		gg.It("refuses a bin map that carries a vector before anything is sent", func() {
			expectRefused(clientWithoutVectorSupport.Put(nil, key, as.BinMap{binName: vector, "score": 7}))

			exists, err := client.Exists(nil, key)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(exists).To(gm.BeFalse())
		})

		gg.It("refuses a batch write that carries a vector", func() {
			write := as.NewBatchWrite(nil, key, as.PutOp(as.NewBin(binName, vector)))
			expectRefused(clientWithoutVectorSupport.BatchOperate(nil, []as.BatchRecordIfc{write}))
		})

		// twoKeysOnOneNode returns two keys with the same write master. One record
		// per node is sent as a single command; two make a real batch command.
		twoKeysOnOneNode := func() []*as.Key {
			cluster := clientWithoutVectorSupport.Cluster()
			policy := as.NewPolicy()
			policy.ReplicaPolicy = as.MASTER

			var sameNodeKeys []*as.Key
			var masterName string
			for attempt := 0; attempt < 10000 && len(sameNodeKeys) < 2; attempt++ {
				candidate, err := as.NewKey(ns, set, randString(50))
				gm.Expect(err).ToNot(gm.HaveOccurred())
				partition, err := as.PartitionForWrite(cluster, policy, candidate)
				gm.Expect(err).ToNot(gm.HaveOccurred())
				master, err := partition.GetNodeWrite(cluster)
				gm.Expect(err).ToNot(gm.HaveOccurred())

				if masterName == "" {
					masterName = master.GetName()
				}
				if master.GetName() == masterName {
					sameNodeKeys = append(sameNodeKeys, candidate)
				}
			}
			gm.Expect(sameNodeKeys).To(gm.HaveLen(2))
			return sameNodeKeys
		}

		// expectBatchRefused does not check in-doubt: a multi-record batch marks
		// any client-side failure in doubt, whatever the error (see NOTES).
		expectBatchRefused := func(err as.Error, keys []*as.Key) {
			gm.ExpectWithOffset(1, err).To(gm.HaveOccurred())
			gm.ExpectWithOffset(1, err.Matches(ast.PARAMETER_ERROR)).To(gm.BeTrue(), err.Error())
			gm.ExpectWithOffset(1, err.Error()).To(gm.ContainSubstring("Vector is not supported by all nodes in the cluster"))
			for _, batchKey := range keys {
				exists, err := client.Exists(nil, batchKey)
				gm.ExpectWithOffset(1, err).ToNot(gm.HaveOccurred())
				gm.ExpectWithOffset(1, exists).To(gm.BeFalse())
			}
		}

		gg.It("refuses a batch write of several records on one node that carries a vector", func() {
			keys := twoKeysOnOneNode()
			writes := make([]as.BatchRecordIfc, len(keys))
			for index, batchKey := range keys {
				writes[index] = as.NewBatchWrite(nil, batchKey, as.PutOp(as.NewBin(binName, vector)))
			}
			expectBatchRefused(clientWithoutVectorSupport.BatchOperate(nil, writes), keys)
		})

		gg.It("leaves every record of a refused batch write out of doubt, since nothing was sent", func() {
			keys := twoKeysOnOneNode()
			// A connection to the node already exists, so the batch is refused on its
			// first attempt rather than after waiting for one.
			_, err := clientWithoutVectorSupport.Exists(nil, keys[0])
			gm.Expect(err).ToNot(gm.HaveOccurred())
			writes := make([]as.BatchRecordIfc, len(keys))
			for index, batchKey := range keys {
				writes[index] = as.NewBatchWrite(nil, batchKey, as.PutOp(as.NewBin(binName, vector)))
			}
			err = clientWithoutVectorSupport.BatchOperate(nil, writes)

			expectBatchRefused(err, keys)
			gm.Expect(err.IsInDoubt()).To(gm.BeFalse(), err.Error())
			for _, write := range writes {
				gm.Expect(write.BatchRec().InDoubt).To(gm.BeFalse())
			}
		})

		gg.It("refuses a batch UDF of several records on one node whose arguments carry a vector", func() {
			// Refused before sending, so the UDF module does not need to exist.
			keys := twoKeysOnOneNode()
			calls := make([]as.BatchRecordIfc, len(keys))
			for index, batchKey := range keys {
				calls[index] = as.NewBatchUDF(nil, batchKey, "vector_module", "store", as.NewVectorValue(vector))
			}
			expectBatchRefused(clientWithoutVectorSupport.BatchOperate(nil, calls), keys)
		})

		gg.It("refuses a UDF call whose arguments carry a vector", func() {
			// Refused before sending, so the UDF module does not need to exist.
			_, err := clientWithoutVectorSupport.Execute(nil, key, "vector_module", "store", as.NewVectorValue(vector))
			expectRefused(err)

			exists, err := client.Exists(nil, key)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(exists).To(gm.BeFalse())
		})

		gg.It("refuses a query whose filter carries a vector", func() {
			policy := as.NewQueryPolicy()
			policy.FilterExpression = containsVector
			recordset, err := clientWithoutVectorSupport.Query(policy, as.NewStatement(ns, set))
			gm.Expect(err).ToNot(gm.HaveOccurred())

			var queryErr as.Error
			for result := range recordset.Results() {
				if result.Err != nil {
					queryErr = result.Err
				}
			}
			expectRefused(queryErr)
		})

		gg.It("still writes bins without vectors", func() {
			gm.Expect(clientWithoutVectorSupport.PutBins(nil, key, as.NewBin("score", 7))).To(gm.Succeed())
		})
	})

	// The server rejects an invalid vector with a result code and a message;
	// vector errors carry no subcode.
	gg.Context("rejected writes", func() {
		expectWriteRejected := func(value as.Value, serverMessage string) {
			err := client.PutBins(withErrorDetails(), key, as.NewBin(binName, value))
			expectServerError(err, ast.PARAMETER_ERROR, serverMessage)

			// The rejected write stores nothing.
			exists, err := client.Exists(nil, key)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(exists).To(gm.BeFalse())
		}

		gg.It("removes an existing vector bin for a nil *Vector and keeps it for one that was never built", func() {
			stored := mustVector(as.NewVectorFloat32([]float32{1, 2}))
			gm.Expect(put(as.NewBin(binName, stored), as.NewBin("other", 1))).To(gm.Succeed())

			expectNoDimensionsRefused(put(as.NewBin(binName, &as.Vector{})))
			expectNoDimensionsRefused(put(as.NewBin(binName, as.Vector{})))
			err := put(as.NewBin(binName, as.NewVectorValue(nil)))
			gm.Expect(err).To(gm.HaveOccurred())
			gm.Expect(err.Matches(ast.PARAMETER_ERROR)).To(gm.BeTrue(), err.Error())
			gm.Expect(err.Error()).To(gm.ContainSubstring("vector: value must not be nil"))
			gm.Expect(getVector(binName).Equal(stored)).To(gm.BeTrue())

			var missing *as.Vector
			gm.Expect(put(as.NewBin(binName, missing))).To(gm.Succeed())
			record, err := client.Get(nil, key)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(record.Bins).ToNot(gm.HaveKey(binName))
			gm.Expect(record.Bins).To(gm.HaveKeyWithValue("other", 1))
		})

		gg.It("refuses a Vector that was never built before sending it", func() {
			expectNoDimensionsRefused(client.PutBins(withErrorDetails(), key, as.NewBin(binName, &as.Vector{})))

			exists, err := client.Exists(nil, key)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(exists).To(gm.BeFalse())
		})

		// The constructors refuse the vectors below, so these specs write the
		// bytes as they are to reach the server's own checks.
		rawVector := func(wire []byte) *as.RawBlobValue {
			return as.NewRawBlobValue(ParticleType.VECTOR, wire)
		}

		gg.It("rejects vector bytes shorter than the header", func() {
			expectWriteRejected(rawVector([]byte{}), "vector: value size 0 smaller than 6-byte header")
		})

		gg.It("rejects a vector with no dimensions", func() {
			expectWriteRejected(rawVector([]byte{0x01, 0x03, 0x00, 0x00, 0x00, 0x00}), "vector: must have at least 1 dimension")
		})

		gg.It("rejects a vector one dimension over the limit", func() {
			// float64, 32,769 dimensions
			overLimit := append([]byte{0x01, 0x04, 0x01, 0x80, 0x00, 0x00}, make([]byte, 32769*8)...)
			expectWriteRejected(rawVector(overLimit), "vector: 32769 dimensions exceed max 32768")
		})

		gg.It("rejects NaN and infinite elements", func() {
			// float32 [1, NaN] and float64 [+Inf], little-endian.
			expectWriteRejected(rawVector([]byte{0x01, 0x03, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x80, 0x3f, 0x00, 0x00, 0xc0, 0x7f}), "vector: elements must be finite")
			expectWriteRejected(rawVector([]byte{0x01, 0x04, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xf0, 0x7f}), "vector: elements must be finite")
		})

		gg.It("rejects append, prepend and increment and leaves the whole record unchanged", func() {
			stored := mustVector(as.NewVectorFloat32([]float32{1}))
			gm.Expect(put(as.NewBin(binName, stored), as.NewBin("other", 1))).To(gm.Succeed())
			before, err := client.Get(nil, key)
			gm.Expect(err).ToNot(gm.HaveOccurred())

			// Each mutation shares its command with a write to another bin, which
			// must not be applied when the command fails.
			for _, mutation := range []struct {
				operation     *as.Operation
				serverMessage string
			}{
				{as.AppendOp(as.NewBin(binName, "x")), "cannot append/prepend to a vector bin"},
				{as.PrependOp(as.NewBin(binName, "x")), "cannot append/prepend to a vector bin"},
				{as.AddOp(as.NewBin(binName, 1)), "cannot increment a vector bin"},
			} {
				_, err := client.Operate(withErrorDetails(), key,
					as.PutOp(as.NewBin("other", 2)),
					mutation.operation,
				)
				expectServerError(err, ast.BIN_TYPE_ERROR, mutation.serverMessage)

				after, err := client.Get(nil, key)
				gm.Expect(err).ToNot(gm.HaveOccurred())
				gm.Expect(after.Generation).To(gm.Equal(before.Generation))
				gm.Expect(after.Bins["other"]).To(gm.Equal(1))
				gm.Expect(expectVector(after.Bins[binName]).Equal(stored)).To(gm.BeTrue())
			}
		})

		gg.It("rejects list and map operations on a vector bin and leaves the whole record unchanged", func() {
			stored := mustVector(as.NewVectorFloat32([]float32{1}))
			gm.Expect(put(as.NewBin(binName, stored), as.NewBin("other", 1))).To(gm.Succeed())
			before, err := client.Get(nil, key)
			gm.Expect(err).ToNot(gm.HaveOccurred())

			// Each operation shares its command with a write to another bin, which
			// must not be applied when the command fails.
			for _, cdt := range []struct {
				operation     *as.Operation
				serverMessage string
			}{
				{as.ListAppendOp(binName, 1), "list modify requires list bin"},
				{as.MapPutOp(as.DefaultMapPolicy(), binName, "k", 1), "map modify requires map bin"},
				{as.ListSizeOp(binName), "list read requires list bin"},
				{as.MapSizeOp(binName), "map read requires map bin"},
			} {
				_, err := client.Operate(withErrorDetails(), key,
					as.PutOp(as.NewBin("other", 2)),
					cdt.operation,
				)
				expectServerError(err, ast.BIN_TYPE_ERROR, cdt.serverMessage)

				after, err := client.Get(nil, key)
				gm.Expect(err).ToNot(gm.HaveOccurred())
				gm.Expect(after.Generation).To(gm.Equal(before.Generation), cdt.serverMessage)
				gm.Expect(after.Bins["other"]).To(gm.Equal(1), cdt.serverMessage)
				gm.Expect(expectVector(after.Bins[binName]).Equal(stored)).To(gm.BeTrue(), cdt.serverMessage)
			}
		})

		gg.It("rejects only the batch record that carries invalid vector bytes", func() {
			stored := mustVector(as.NewVectorFloat32([]float32{1, 2}))
			validKeys := []*as.Key{newKey("first"), newKey("last")}
			invalidKey := newKey("invalid")
			writes := []as.BatchRecordIfc{
				as.NewBatchWrite(nil, validKeys[0], as.PutOp(as.NewBin(binName, stored))),
				as.NewBatchWrite(nil, invalidKey, as.PutOp(as.NewBin(binName, rawVector([]byte{0x01, 0x03})))),
				as.NewBatchWrite(nil, validKeys[1], as.PutOp(as.NewBin(binName, stored))),
			}

			gm.Expect(client.BatchOperate(nil, writes)).To(gm.Succeed())
			gm.Expect(writes[0].BatchRec().ResultCode).To(gm.Equal(ast.OK))
			gm.Expect(writes[1].BatchRec().ResultCode).To(gm.Equal(ast.PARAMETER_ERROR))
			gm.Expect(writes[2].BatchRec().ResultCode).To(gm.Equal(ast.OK))

			for _, validKey := range validKeys {
				record, err := client.Get(nil, validKey, binName)
				gm.Expect(err).ToNot(gm.HaveOccurred())
				gm.Expect(expectVector(record.Bins[binName]).Equal(stored)).To(gm.BeTrue())
			}
			exists, err := client.Exists(nil, invalidKey)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			gm.Expect(exists).To(gm.BeFalse())
		})
	})
})
