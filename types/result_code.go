// Copyright 2014-2022 Aerospike, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.proto
// See the License for the specific language governing permissions and
// limitations under the License.

package types

import "fmt"

// ResultCode signifies the database operation error codes.
// The positive numbers align with the server side file kvs.h.
type ResultCode int

const (
	// Multi-record transaction failed
	// Multi-record transaction commit called, but the transaction was already aborted.
	// SEED_DISCOVERY_FAILED means the seed candidate provider failed during
	// client initialization and no usable seed host was left.
	SEED_DISCOVERY_FAILED ResultCode = -27

	// ALTERNATE_ADDRESS_MISSING means UseServicesAlternate is set and a node
	// advertises no alternate access address.
	ALTERNATE_ADDRESS_MISSING ResultCode = -28

	// TRANSLATION_COLLISION means a node was left with no address of its own.
	TRANSLATION_COLLISION ResultCode = -26

	// TRANSLATION_MISS means the address translator had no mapping for a
	// server-advertised address and strict miss handling is configured.
	TRANSLATION_MISS ResultCode = -25

	TXN_ALREADY_ABORTED ResultCode = -24

	// Multi-record transaction abort called, but the transaction was already committed.
	TXN_ALREADY_COMMITTED ResultCode = -23

	// Multi-record transaction failed.
	TXN_FAILED ResultCode = -22

	// GRPC_ERROR is wrapped and directly returned from the grpc library.
	GRPC_ERROR ResultCode = -21

	// BATCH_FAILED means one or more keys failed in a batch.
	BATCH_FAILED ResultCode = -20

	// NO_RESPONSE means no response was received from the server.
	NO_RESPONSE ResultCode = -19

	// NETWORK_ERROR defines a network error. Checked the wrapped error for detail.
	NETWORK_ERROR ResultCode = -18

	// COMMON_ERROR defines a common, none-aerospike error. Checked the wrapped error for detail.
	COMMON_ERROR ResultCode = -17

	// MAX_RETRIES_EXCEEDED defines max retries limit reached.
	MAX_RETRIES_EXCEEDED ResultCode = -16

	// MAX_ERROR_RATE defines max errors limit reached.
	MAX_ERROR_RATE ResultCode = -15

	// RACK_NOT_DEFINED defines requested Rack for node/namespace was not defined in the cluster.
	RACK_NOT_DEFINED ResultCode = -13

	// INVALID_CLUSTER_PARTITION_MAP defines cluster has an invalid partition map, usually due to bad configuration.
	INVALID_CLUSTER_PARTITION_MAP ResultCode = -12

	// SERVER_NOT_AVAILABLE defines server is not accepting requests.
	SERVER_NOT_AVAILABLE ResultCode = -11

	// CLUSTER_NAME_MISMATCH_ERROR defines cluster Name does not match the ClientPolicy.ClusterName value.
	CLUSTER_NAME_MISMATCH_ERROR ResultCode = -10

	// RECORDSET_CLOSED defines recordset has already been closed or cancelled
	RECORDSET_CLOSED ResultCode = -9

	// NO_AVAILABLE_CONNECTIONS_TO_NODE defines there were no connections available to the node in the pool, and the pool was limited
	NO_AVAILABLE_CONNECTIONS_TO_NODE ResultCode = -8

	// TYPE_NOT_SUPPORTED defines data type is not supported by aerospike server.
	TYPE_NOT_SUPPORTED ResultCode = -7

	// COMMAND_REJECTED defines info Command was rejected by the server.
	COMMAND_REJECTED ResultCode = -6

	// QUERY_TERMINATED defines query was terminated by user.
	QUERY_TERMINATED ResultCode = -5

	// SCAN_TERMINATED defines scan was terminated by user.
	SCAN_TERMINATED ResultCode = -4

	// INVALID_NODE_ERROR defines chosen node is not currently active.
	INVALID_NODE_ERROR ResultCode = -3

	// PARSE_ERROR defines client parse error.
	PARSE_ERROR ResultCode = -2

	// SERIALIZE_ERROR defines client serialization error.
	SERIALIZE_ERROR ResultCode = -1

	// OK defines operation was successful.
	OK ResultCode = 0

	// SERVER_ERROR defines unknown server failure.
	SERVER_ERROR ResultCode = 1

	// KEY_NOT_FOUND_ERROR defines on retrieving, touching or replacing a record that doesn't exist.
	KEY_NOT_FOUND_ERROR ResultCode = 2

	// GENERATION_ERROR defines on modifying a record with unexpected generation.
	GENERATION_ERROR ResultCode = 3

	// PARAMETER_ERROR defines bad parameter(s) were passed in database operation call.
	PARAMETER_ERROR ResultCode = 4

	// KEY_EXISTS_ERROR defines on create-only (write unique) operations on a record that already
	// exists.
	KEY_EXISTS_ERROR ResultCode = 5

	// BIN_EXISTS_ERROR defines bin already exists on a create-only operation.
	BIN_EXISTS_ERROR ResultCode = 6

	// CLUSTER_KEY_MISMATCH defines expected cluster ID was not received.
	CLUSTER_KEY_MISMATCH ResultCode = 7

	// SERVER_MEM_ERROR defines server has run out of memory.
	SERVER_MEM_ERROR ResultCode = 8

	// TIMEOUT defines client or server has timed out.
	TIMEOUT ResultCode = 9

	// ALWAYS_FORBIDDEN defines operation not allowed in current configuration.
	ALWAYS_FORBIDDEN ResultCode = 10

	// PARTITION_UNAVAILABLE defines partition is unavailable.
	PARTITION_UNAVAILABLE ResultCode = 11

	// BIN_TYPE_ERROR defines operation is not supported with configured bin type (single-bin or
	// multi-bin).
	BIN_TYPE_ERROR ResultCode = 12

	// RECORD_TOO_BIG defines record size exceeds limit.
	RECORD_TOO_BIG ResultCode = 13

	// KEY_BUSY defines too many concurrent operations on the same record.
	KEY_BUSY ResultCode = 14

	// SCAN_ABORT defines scan aborted by server.
	SCAN_ABORT ResultCode = 15

	// UNSUPPORTED_FEATURE defines unsupported Server Feature (e.g. Scan + UDF)
	UNSUPPORTED_FEATURE ResultCode = 16

	// BIN_NOT_FOUND defines bin not found on update-only operation.
	BIN_NOT_FOUND ResultCode = 17

	// DEVICE_OVERLOAD defines device not keeping up with writes.
	DEVICE_OVERLOAD ResultCode = 18

	// KEY_MISMATCH defines key type mismatch.
	KEY_MISMATCH ResultCode = 19

	// INVALID_NAMESPACE defines invalid namespace.
	INVALID_NAMESPACE ResultCode = 20

	// BIN_NAME_TOO_LONG defines bin name length greater than 14 characters,
	// or maximum number of unique bin names are exceeded.
	BIN_NAME_TOO_LONG ResultCode = 21

	// FAIL_FORBIDDEN defines operation not allowed at this time. A Top-K query
	// gets it when a node is at its order-by job or memory limit.
	FAIL_FORBIDDEN ResultCode = 22

	// FAIL_ELEMENT_NOT_FOUND defines element Not Found in CDT.
	FAIL_ELEMENT_NOT_FOUND ResultCode = 23

	// FAIL_ELEMENT_EXISTS defines element Already Exists in CDT.
	FAIL_ELEMENT_EXISTS ResultCode = 24

	// ENTERPRISE_ONLY defines attempt to use an Enterprise feature on a Community server or a server
	// without the applicable feature key.
	ENTERPRISE_ONLY ResultCode = 25

	// OP_NOT_APPLICABLE defines the operation cannot be applied to the current bin value on the server.
	OP_NOT_APPLICABLE ResultCode = 26

	// FILTERED_OUT defines the command was not performed because the filter was false.
	FILTERED_OUT ResultCode = 27

	// LOST_CONFLICT defines write command loses conflict to XDR.
	LOST_CONFLICT ResultCode = 28

	// INVALID_ENCODING defines that a string bin or string argument contains
	// invalid UTF-8. Returned by server 8.2.0+ string operations when the bin
	// value or a string argument fails the UTF-8 well-formedness gate.
	INVALID_ENCODING ResultCode = 29

	// Write can't complete until XDR finishes shipping.
	XDR_KEY_BUSY ResultCode = 32

	// QUERY_END defines there are no more records left for query.
	QUERY_END ResultCode = 50

	// SECURITY_NOT_SUPPORTED defines security type not supported by connected server.
	SECURITY_NOT_SUPPORTED ResultCode = 51

	// SECURITY_NOT_ENABLED defines administration command is invalid.
	SECURITY_NOT_ENABLED ResultCode = 52

	// SECURITY_SCHEME_NOT_SUPPORTED defines administration field is invalid.
	SECURITY_SCHEME_NOT_SUPPORTED ResultCode = 53

	// INVALID_COMMAND defines administration command is invalid.
	INVALID_COMMAND ResultCode = 54

	// INVALID_FIELD defines administration field is invalid.
	INVALID_FIELD ResultCode = 55

	// ILLEGAL_STATE defines security protocol not followed.
	ILLEGAL_STATE ResultCode = 56

	// INVALID_USER defines user name is invalid.
	INVALID_USER ResultCode = 60

	// USER_ALREADY_EXISTS defines user was previously created.
	USER_ALREADY_EXISTS ResultCode = 61

	// INVALID_PASSWORD defines password is invalid.
	INVALID_PASSWORD ResultCode = 62

	// EXPIRED_PASSWORD defines security credential is invalid.
	EXPIRED_PASSWORD ResultCode = 63

	// FORBIDDEN_PASSWORD defines forbidden password (e.g. recently used).
	FORBIDDEN_PASSWORD ResultCode = 64

	// INVALID_CREDENTIAL defines security credential is invalid.
	INVALID_CREDENTIAL ResultCode = 65

	// EXPIRED_SESSION defines login session expired.
	EXPIRED_SESSION ResultCode = 66

	// INVALID_ROLE defines role name is invalid.
	INVALID_ROLE ResultCode = 70

	// ROLE_ALREADY_EXISTS defines role already exists.
	ROLE_ALREADY_EXISTS ResultCode = 71

	// INVALID_PRIVILEGE defines privilege is invalid.
	INVALID_PRIVILEGE ResultCode = 72

	// INVALID_WHITELIST defines invalid IP address whitelist.
	INVALID_WHITELIST ResultCode = 73

	// QUOTAS_NOT_ENABLED defines Quotas not enabled on server.
	QUOTAS_NOT_ENABLED ResultCode = 74

	// INVALID_QUOTA defines invalid quota value.
	INVALID_QUOTA ResultCode = 75

	// NOT_AUTHENTICATED defines user must be authentication before performing database operations.
	NOT_AUTHENTICATED ResultCode = 80

	// ROLE_VIOLATION defines user does not posses the required role to perform the database operation.
	ROLE_VIOLATION ResultCode = 81

	// NOT_WHITELISTED defines command not allowed because sender IP address not whitelisted.
	NOT_WHITELISTED ResultCode = 82

	// QUOTA_EXCEEDED defines Quota exceeded.
	QUOTA_EXCEEDED ResultCode = 83

	// UDF_BAD_RESPONSE defines a user defined function returned an error code.
	UDF_BAD_RESPONSE ResultCode = 100

	// Transaction record blocked by a different transaction.
	MRT_BLOCKED ResultCode = 120

	// Transaction read version mismatch identified during commit.
	// Some other command changed the record outside of the transaction.
	MRT_VERSION_MISMATCH ResultCode = 121

	// Transaction deadline reached without a successful commit or abort.
	MRT_EXPIRED ResultCode = 122

	// Transaction write command limit (4096) exceeded.
	MRT_TOO_MANY_WRITES ResultCode = 123

	// Transaction was already committed.
	MRT_COMMITTED ResultCode = 124

	// Transaction was already aborted.
	MRT_ABORTED ResultCode = 125

	// This record has been locked by a previous update in this transaction.
	MRT_ALREADY_LOCKED ResultCode = 126

	// This transaction has already started. Writing to the same transaction with independent goroutines is unsafe.
	MRT_MONITOR_EXISTS ResultCode = 127

	// BATCH_DISABLED defines batch functionality has been disabled.
	BATCH_DISABLED ResultCode = 150

	// BATCH_MAX_REQUESTS_EXCEEDED defines batch max requests have been exceeded.
	BATCH_MAX_REQUESTS_EXCEEDED ResultCode = 151

	// BATCH_QUEUES_FULL defines all batch queues are full.
	BATCH_QUEUES_FULL ResultCode = 152

	// GEO_INVALID_GEOJSON defines invalid GeoJSON on insert/update
	GEO_INVALID_GEOJSON ResultCode = 160

	// INDEX_FOUND defines secondary index already exists.
	INDEX_FOUND ResultCode = 200

	// INDEX_NOTFOUND defines requested secondary index does not exist.
	INDEX_NOTFOUND ResultCode = 201

	// INDEX_OOM defines secondary index memory space exceeded.
	INDEX_OOM ResultCode = 202

	// INDEX_NOTREADABLE defines secondary index not available.
	INDEX_NOTREADABLE ResultCode = 203

	// INDEX_GENERIC defines generic secondary index error.
	INDEX_GENERIC ResultCode = 204

	// INDEX_NAME_MAXLEN defines index name maximum length exceeded.
	INDEX_NAME_MAXLEN ResultCode = 205

	// INDEX_MAXCOUNT defines maximum number of indexes exceeded.
	INDEX_MAXCOUNT ResultCode = 206

	// QUERY_ABORTED defines secondary index query aborted.
	QUERY_ABORTED ResultCode = 210

	// QUERY_QUEUEFULL defines secondary index queue full.
	QUERY_QUEUEFULL ResultCode = 211

	// QUERY_TIMEOUT defines query stopped by the server's run-time limit or
	// its total timeout. It is not retried.
	QUERY_TIMEOUT ResultCode = 212

	// QUERY_GENERIC defines generic query error.
	QUERY_GENERIC ResultCode = 213

	// QUERY_NETIO_ERR defines query NetIO error on server
	QUERY_NETIO_ERR ResultCode = 214

	// QUERY_DUPLICATE defines duplicate TaskId sent for the statement
	QUERY_DUPLICATE ResultCode = 215

	// AEROSPIKE_ERR_UDF_NOT_FOUND defines uDF does not exist.
	AEROSPIKE_ERR_UDF_NOT_FOUND ResultCode = 1301

	// AEROSPIKE_ERR_LUA_FILE_NOT_FOUND defines lUA file does not exist.
	AEROSPIKE_ERR_LUA_FILE_NOT_FOUND ResultCode = 1302
)

// ResultCodeToString returns a human readable errors message based on the result code.
func ResultCodeToString(resultCode ResultCode) string {
	switch ResultCode(resultCode) {

	case ALTERNATE_ADDRESS_MISSING:
		return "Node has no alternate access address"

	case SEED_DISCOVERY_FAILED:
		return "Seed discovery failed and no usable seed host was left"

	case TRANSLATION_COLLISION:
		return "Address translation collision"

	case TRANSLATION_MISS:
		return "Address translation miss"

	case TXN_ALREADY_ABORTED:
		return "Multi-record transaction commit called, but the transaction was already aborted"

	case TXN_ALREADY_COMMITTED:
		return "Multi-record transaction abort called, but the transaction was already committed"

	case TXN_FAILED:
		return "Multi-record transaction failed"

	case GRPC_ERROR:
		return "GRPC error"
	case BATCH_FAILED:
		return "one or more keys failed in a batch"

	case NO_RESPONSE:
		return "no response was received from the server"

	case NETWORK_ERROR:
		return "network error. Check the wrapped error for detail"

	case COMMON_ERROR:
		return "common, none-aerospike error. Check the wrapped error for detail"

	case MAX_RETRIES_EXCEEDED:
		return "Max retries exceeded"

	case MAX_ERROR_RATE:
		return "Max errors limit reached for node"

	case RACK_NOT_DEFINED:
		return "Requested Rack for node/namespace was not defined in the cluster."

	case INVALID_CLUSTER_PARTITION_MAP:
		return "Cluster has an invalid partition map, usually due to bad configuration."

	case SERVER_NOT_AVAILABLE:
		return "Server is not accepting requests."

	case CLUSTER_NAME_MISMATCH_ERROR:
		return "Cluster Name does not match the ClientPolicy.ClusterName value"

	case RECORDSET_CLOSED:
		return "Recordset has already been closed or cancelled."

	case NO_AVAILABLE_CONNECTIONS_TO_NODE:
		return "No available connections to the node. Connection Pool was empty, and limited to certain number of connections."

	case TYPE_NOT_SUPPORTED:
		return "Type cannot be converted to Value Type."

	case COMMAND_REJECTED:
		return "command rejected"

	case QUERY_TERMINATED:
		return "Query terminated"

	case SCAN_TERMINATED:
		return "Scan terminated"

	case INVALID_NODE_ERROR:
		return "Invalid node"

	case PARSE_ERROR:
		return "Parse error"

	case SERIALIZE_ERROR:
		return "Serialize error"

	case OK:
		return "ok"

	case SERVER_ERROR:
		return "Server error"

	case KEY_NOT_FOUND_ERROR:
		return "Key not found"

	case GENERATION_ERROR:
		return "Generation error"

	case PARAMETER_ERROR:
		return "Parameter error"

	case KEY_EXISTS_ERROR:
		return "Key already exists"

	case BIN_EXISTS_ERROR:
		return "Bin already exists"

	case CLUSTER_KEY_MISMATCH:
		return "Cluster key mismatch"

	case SERVER_MEM_ERROR:
		return "Server memory error"

	case TIMEOUT:
		return "Timeout"

	case ALWAYS_FORBIDDEN:
		return "Operation not allowed in current configuration."

	case PARTITION_UNAVAILABLE:
		return "Partition not available"

	case BIN_TYPE_ERROR:
		return "Bin type error"

	case RECORD_TOO_BIG:
		return "Record too big"

	case KEY_BUSY:
		return "Hot key"

	case SCAN_ABORT:
		return "Scan aborted"

	case UNSUPPORTED_FEATURE:
		return "Unsupported Server Feature"

	case BIN_NOT_FOUND:
		return "Bin not found"

	case DEVICE_OVERLOAD:
		return "Device overload"

	case KEY_MISMATCH:
		return "Key mismatch"

	case INVALID_NAMESPACE:
		return "Namespace not found"

	case BIN_NAME_TOO_LONG:
		return "Bin name length greater than 15 characters, or maximum number of unique bin names are exceeded"

	case FAIL_FORBIDDEN:
		return "Operation not allowed at this time"

	case FAIL_ELEMENT_NOT_FOUND:
		return "Element not found."

	case FAIL_ELEMENT_EXISTS:
		return "Element exists"

	case ENTERPRISE_ONLY:
		return "Enterprise only"

	case OP_NOT_APPLICABLE:
		return "Operation not applicable"

	case FILTERED_OUT:
		return "Transaction filtered out"

	case LOST_CONFLICT:
		return "Write command loses conflict to XDR."

	case INVALID_ENCODING:
		return "Invalid UTF-8 encoding"

	case XDR_KEY_BUSY:
		return "Write can't complete until XDR finishes shipping."

	case QUERY_END:
		return "Query end"

	case SECURITY_NOT_SUPPORTED:
		return "Security not supported"

	case SECURITY_NOT_ENABLED:
		return "Security not enabled"

	case SECURITY_SCHEME_NOT_SUPPORTED:
		return "Security scheme not supported"

	case INVALID_COMMAND:
		return "Invalid command"

	case INVALID_FIELD:
		return "Invalid field"

	case ILLEGAL_STATE:
		return "Illegal state"

	case INVALID_USER:
		return "Invalid user"

	case USER_ALREADY_EXISTS:
		return "User already exists"

	case INVALID_PASSWORD:
		return "Invalid password"

	case EXPIRED_PASSWORD:
		return "Expired password"

	case FORBIDDEN_PASSWORD:
		return "Forbidden password"

	case INVALID_CREDENTIAL:
		return "Invalid credential"

	case EXPIRED_SESSION:
		return "Login session expired"

	case INVALID_ROLE:
		return "Invalid role"

	case ROLE_ALREADY_EXISTS:
		return "Role already exists"

	case INVALID_PRIVILEGE:
		return "Invalid privilege"

	case INVALID_WHITELIST:
		return "Invalid whitelist"

	case QUOTAS_NOT_ENABLED:
		return "Quotas not enabled"

	case INVALID_QUOTA:
		return "Invalid quota"

	case NOT_AUTHENTICATED:
		return "Not authenticated"

	case ROLE_VIOLATION:
		return "Role violation"

	case NOT_WHITELISTED:
		return "Command not whitelisted"

	case QUOTA_EXCEEDED:
		return "Quota exceeded"

	case UDF_BAD_RESPONSE:
		return "UDF returned error"

	case MRT_BLOCKED:
		return "Transaction record blocked by a different transaction"

	case MRT_VERSION_MISMATCH:
		return "Transaction read version mismatch identified during commit. Some other command changed the record outside of the transaction"

	case MRT_EXPIRED:
		return "Transaction deadline reached without a successful commit or abort"

	case MRT_TOO_MANY_WRITES:
		return "Transaction write command limit (4096) exceeded"

	case MRT_COMMITTED:
		return "Transaction was already committed"

	case MRT_ABORTED:
		return "Transaction was already aborted"

	case MRT_ALREADY_LOCKED:
		return "This record has been locked by a previous update in this transaction"

	case MRT_MONITOR_EXISTS:
		return "This transaction has already started. Writing to the same transaction with independent goroutines is unsafe"

	case BATCH_DISABLED:
		return "Batch functionality has been disabled"

	case BATCH_MAX_REQUESTS_EXCEEDED:
		return "Batch max requests have been exceeded"

	case BATCH_QUEUES_FULL:
		return "All batch queues are full"

	case GEO_INVALID_GEOJSON:
		return "Invalid GeoJSON on insert/update"

	case INDEX_FOUND:
		return "Index already exists"

	case INDEX_NOTFOUND:
		return "Index not found"

	case INDEX_OOM:
		return "Index out of memory"

	case INDEX_NOTREADABLE:
		return "Index not readable"

	case INDEX_GENERIC:
		return "Index error"

	case INDEX_NAME_MAXLEN:
		return "Index name max length exceeded"

	case INDEX_MAXCOUNT:
		return "Index count exceeds max"

	case QUERY_ABORTED:
		return "Query aborted"

	case QUERY_QUEUEFULL:
		return "Query queue full"

	case QUERY_TIMEOUT:
		return "Query timeout"

	case QUERY_GENERIC:
		return "Query error"

	case QUERY_NETIO_ERR:
		return "Query NetIO error on server"

	case QUERY_DUPLICATE:
		return "Duplicate TaskId sent for the statement"

	case AEROSPIKE_ERR_UDF_NOT_FOUND:
		return "UDF does not exist."

	case AEROSPIKE_ERR_LUA_FILE_NOT_FOUND:
		return "LUA package/file does not exist."

	default:
		return fmt.Sprintf("Error code (%v) not available yet - please file an issue on github.", resultCode)
	}
}

func (rc ResultCode) String() string {
	switch rc {
	case ALTERNATE_ADDRESS_MISSING:
		return "ALTERNATE_ADDRESS_MISSING"
	case SEED_DISCOVERY_FAILED:
		return "SEED_DISCOVERY_FAILED"
	case TRANSLATION_COLLISION:
		return "TRANSLATION_COLLISION"
	case TRANSLATION_MISS:
		return "TRANSLATION_MISS"
	case TXN_ALREADY_ABORTED:
		return "TXN_ALREADY_ABORTED"
	case TXN_ALREADY_COMMITTED:
		return "TXN_ALREADY_COMMITTED"
	case TXN_FAILED:
		return "TXN_FAILED"
	case GRPC_ERROR:
		return "GRPC_ERROR"
	case BATCH_FAILED:
		return "BATCH_FAILED"
	case NO_RESPONSE:
		return "NO_RESPONSE"
	case NETWORK_ERROR:
		return "NETWORK_ERROR"
	case COMMON_ERROR:
		return "COMMON_ERROR"
	case MAX_RETRIES_EXCEEDED:
		return "MAX_RETRIES_EXCEEDED"
	case MAX_ERROR_RATE:
		return "MAX_ERROR_RATE"
	case RACK_NOT_DEFINED:
		return "RACK_NOT_DEFINED"
	case INVALID_CLUSTER_PARTITION_MAP:
		return "INVALID_CLUSTER_PARTITION_MAP"
	case SERVER_NOT_AVAILABLE:
		return "SERVER_NOT_AVAILABLE"
	case CLUSTER_NAME_MISMATCH_ERROR:
		return "CLUSTER_NAME_MISMATCH_ERROR"
	case RECORDSET_CLOSED:
		return "RECORDSET_CLOSED"
	case NO_AVAILABLE_CONNECTIONS_TO_NODE:
		return "NO_AVAILABLE_CONNECTIONS_TO_NODE"
	case TYPE_NOT_SUPPORTED:
		return "TYPE_NOT_SUPPORTED"
	case COMMAND_REJECTED:
		return "COMMAND_REJECTED"
	case QUERY_TERMINATED:
		return "QUERY_TERMINATED"
	case SCAN_TERMINATED:
		return "SCAN_TERMINATED"
	case INVALID_NODE_ERROR:
		return "INVALID_NODE_ERROR"
	case PARSE_ERROR:
		return "PARSE_ERROR"
	case SERIALIZE_ERROR:
		return "SERIALIZE_ERROR"
	case OK:
		return "OK"
	case SERVER_ERROR:
		return "SERVER_ERROR"
	case KEY_NOT_FOUND_ERROR:
		return "KEY_NOT_FOUND_ERROR"
	case GENERATION_ERROR:
		return "GENERATION_ERROR"
	case PARAMETER_ERROR:
		return "PARAMETER_ERROR"
	case KEY_EXISTS_ERROR:
		return "KEY_EXISTS_ERROR"
	case BIN_EXISTS_ERROR:
		return "BIN_EXISTS_ERROR"
	case CLUSTER_KEY_MISMATCH:
		return "CLUSTER_KEY_MISMATCH"
	case SERVER_MEM_ERROR:
		return "SERVER_MEM_ERROR"
	case TIMEOUT:
		return "TIMEOUT"
	case ALWAYS_FORBIDDEN:
		return "ALWAYS_FORBIDDEN"
	case PARTITION_UNAVAILABLE:
		return "PARTITION_UNAVAILABLE"
	case BIN_TYPE_ERROR:
		return "BIN_TYPE_ERROR"
	case RECORD_TOO_BIG:
		return "RECORD_TOO_BIG"
	case KEY_BUSY:
		return "KEY_BUSY"
	case SCAN_ABORT:
		return "SCAN_ABORT"
	case UNSUPPORTED_FEATURE:
		return "UNSUPPORTED_FEATURE"
	case BIN_NOT_FOUND:
		return "BIN_NOT_FOUND"
	case DEVICE_OVERLOAD:
		return "DEVICE_OVERLOAD"
	case KEY_MISMATCH:
		return "KEY_MISMATCH"
	case INVALID_NAMESPACE:
		return "INVALID_NAMESPACE"
	case BIN_NAME_TOO_LONG:
		return "BIN_NAME_TOO_LONG"
	case FAIL_FORBIDDEN:
		return "FAIL_FORBIDDEN"
	case FAIL_ELEMENT_NOT_FOUND:
		return "FAIL_ELEMENT_NOT_FOUND"
	case FAIL_ELEMENT_EXISTS:
		return "FAIL_ELEMENT_EXISTS"
	case ENTERPRISE_ONLY:
		return "ENTERPRISE_ONLY"
	case OP_NOT_APPLICABLE:
		return "OP_NOT_APPLICABLE"
	case FILTERED_OUT:
		return "FILTERED_OUT"
	case LOST_CONFLICT:
		return "LOST_CONFLICT"
	case INVALID_ENCODING:
		return "INVALID_ENCODING"
	case XDR_KEY_BUSY:
		return "XDR_KEY_BUSY"
	case QUERY_END:
		return "QUERY_END"
	case SECURITY_NOT_SUPPORTED:
		return "SECURITY_NOT_SUPPORTED"
	case SECURITY_NOT_ENABLED:
		return "SECURITY_NOT_ENABLED"
	case SECURITY_SCHEME_NOT_SUPPORTED:
		return "SECURITY_SCHEME_NOT_SUPPORTED"
	case INVALID_COMMAND:
		return "INVALID_COMMAND"
	case INVALID_FIELD:
		return "INVALID_FIELD"
	case ILLEGAL_STATE:
		return "ILLEGAL_STATE"
	case INVALID_USER:
		return "INVALID_USER"
	case USER_ALREADY_EXISTS:
		return "USER_ALREADY_EXISTS"
	case INVALID_PASSWORD:
		return "INVALID_PASSWORD"
	case EXPIRED_PASSWORD:
		return "EXPIRED_PASSWORD"
	case FORBIDDEN_PASSWORD:
		return "FORBIDDEN_PASSWORD"
	case INVALID_CREDENTIAL:
		return "INVALID_CREDENTIAL"
	case EXPIRED_SESSION:
		return "EXPIRED_SESSION"
	case INVALID_ROLE:
		return "INVALID_ROLE"
	case ROLE_ALREADY_EXISTS:
		return "ROLE_ALREADY_EXISTS"
	case INVALID_PRIVILEGE:
		return "INVALID_PRIVILEGE"
	case INVALID_WHITELIST:
		return "INVALID_WHITELIST"
	case QUOTAS_NOT_ENABLED:
		return "QUOTAS_NOT_ENABLED"
	case INVALID_QUOTA:
		return "INVALID_QUOTA"
	case NOT_AUTHENTICATED:
		return "NOT_AUTHENTICATED"
	case ROLE_VIOLATION:
		return "ROLE_VIOLATION"
	case NOT_WHITELISTED:
		return "NOT_WHITELISTED"
	case QUOTA_EXCEEDED:
		return "QUOTA_EXCEEDED"
	case UDF_BAD_RESPONSE:
		return "UDF_BAD_RESPONSE"
	case MRT_BLOCKED:
		return "MRT_BLOCKED"
	case MRT_VERSION_MISMATCH:
		return "MRT_VERSION_MISMATCH"
	case MRT_EXPIRED:
		return "MRT_EXPIRED"
	case MRT_TOO_MANY_WRITES:
		return "MRT_TOO_MANY_WRITES"
	case MRT_COMMITTED:
		return "MRT_COMMITTED"
	case MRT_ABORTED:
		return "MRT_ABORTED"
	case MRT_ALREADY_LOCKED:
		return "MRT_ALREADY_LOCKED"
	case MRT_MONITOR_EXISTS:
		return "MRT_MONITOR_EXISTS"
	case BATCH_DISABLED:
		return "BATCH_DISABLED"
	case BATCH_MAX_REQUESTS_EXCEEDED:
		return "BATCH_MAX_REQUESTS_EXCEEDED"
	case BATCH_QUEUES_FULL:
		return "BATCH_QUEUES_FULL"
	case GEO_INVALID_GEOJSON:
		return "GEO_INVALID_GEOJSON"
	case INDEX_FOUND:
		return "INDEX_FOUND"
	case INDEX_NOTFOUND:
		return "INDEX_NOTFOUND"
	case INDEX_OOM:
		return "INDEX_OOM"
	case INDEX_NOTREADABLE:
		return "INDEX_NOTREADABLE"
	case INDEX_GENERIC:
		return "INDEX_GENERIC"
	case INDEX_NAME_MAXLEN:
		return "INDEX_NAME_MAXLEN"
	case INDEX_MAXCOUNT:
		return "INDEX_MAXCOUNT"
	case QUERY_ABORTED:
		return "QUERY_ABORTED"
	case QUERY_QUEUEFULL:
		return "QUERY_QUEUEFULL"
	case QUERY_TIMEOUT:
		return "QUERY_TIMEOUT"
	case QUERY_GENERIC:
		return "QUERY_GENERIC"
	case QUERY_NETIO_ERR:
		return "QUERY_NETIO_ERR"
	case QUERY_DUPLICATE:
		return "QUERY_DUPLICATE"
	case AEROSPIKE_ERR_UDF_NOT_FOUND:
		return "AEROSPIKE_ERR_UDF_NOT_FOUND"
	case AEROSPIKE_ERR_LUA_FILE_NOT_FOUND:
		return "AEROSPIKE_ERR_LUA_FILE_NOT_FOUND"
	default:
		return fmt.Sprintf("invalid ResultCode %d. Please report on https://github.com/aerospike/aerospike-client.go", rc)
	}
}

// SubCode is a server-supplied error detail subcode.
//
// When extended error detail is requested (see BasePolicy.ErrorDetailVerbosity),
// the server may attach a numeric subcode to a failure response. The subcode is
// surfaced on AerospikeError.SubCode.
//
// Match on the (ResultCode, SubCode) pair. Subcode integer values are scoped to
// their parent ResultCode and are NOT globally unique - the value 1, for example,
// recurs under every parent status. A subcode is only meaningful when interpreted
// together with the result code. Always check the result code first.
//
// SubCodeNone (0) means "no subcode" - it is reserved universally and is the value
// returned when the server did not send a subcode (verbosity disabled, or the
// failing branch had no dispatchable subcode).
//
// This catalogue mirrors the server's per-status enums in as/include/base/proto.h
// and is server-version-specific. It is pinned to server master as of 2026-08-21
// (39 subcodes); no released server version carries the feature yet, so the pin
// advances to a release number once one ships. Re-verify this catalogue against
// proto.h at every client release. It is append-only: published values are immutable
// and are never renumbered or reused. New failure modes get new values appended to
// their group. Treat any subcode value not declared here as an opaque integer
// rather than assuming it is absent.
type SubCode int

const (
	// SubCodeNone is returned when the server did not supply a subcode.
	SubCodeNone SubCode = 0

	// -------------------------------------------------------
	// Pairs with ResultCode.PARAMETER_ERROR (4)  [AS_ERR_PARAMETER]
	// -------------------------------------------------------

	// SubCodeParamTTLInvalid: per-record TTL exceeds the namespace's max-ttl.
	SubCodeParamTTLInvalid SubCode = 1

	// SubCodeParamBitsOffsetOutOfRange: bit op offset lands past the blob (or above the proto cap).
	SubCodeParamBitsOffsetOutOfRange SubCode = 2

	// SubCodeParamBitsSizeOutOfRange: bit op size is out of range (e.g. zero, or too large).
	SubCodeParamBitsSizeOutOfRange SubCode = 3

	// SubCodeParamBitsResizeExceeded: blob resize would exceed the maximum blob size.
	SubCodeParamBitsResizeExceeded SubCode = 4

	// SubCodeParamBinCountTooLarge: write would exceed the per-record bin-count limit (write path).
	SubCodeParamBinCountTooLarge SubCode = 5

	// SubCodeParamStringOpParamsInvalid: string op wire/expression args malformed or out of range.
	SubCodeParamStringOpParamsInvalid SubCode = 6

	// SubCodeParamStringOpInvalid: string op code or modifier/read class mismatch on the wire path.
	SubCodeParamStringOpInvalid SubCode = 7

	// SubCodeParamStringCtxNotApplicable: string context-eval path malformed.
	SubCodeParamStringCtxNotApplicable SubCode = 8

	// SubCodeParamStringIndexOutOfBounds: string modify/read index or code-point range out of bounds.
	SubCodeParamStringIndexOutOfBounds SubCode = 9

	// SubCodeParamStringRegexInvalid: string regex pattern invalid (compile / ICU failure).
	SubCodeParamStringRegexInvalid SubCode = 10

	// SubCodeParamStringUTF8Invalid: string or string op argument is not valid UTF-8.
	SubCodeParamStringUTF8Invalid SubCode = 11

	// -------------------------------------------------------
	// Pairs with ResultCode.PARTITION_UNAVAILABLE (11)  [AS_ERR_UNAVAILABLE]
	// -------------------------------------------------------

	// SubCodeUnavailInitialBalanceUnresolved: cluster is still resolving initial partition balance at startup.
	SubCodeUnavailInitialBalanceUnresolved SubCode = 1

	// SubCodeUnavailReplicaUnavailable: a needed replica is unavailable (likely a partition split).
	SubCodeUnavailReplicaUnavailable SubCode = 2

	// -------------------------------------------------------
	// Pairs with ResultCode.UNSUPPORTED_FEATURE (16)  [AS_ERR_UNSUPPORTED_FEATURE]
	// -------------------------------------------------------

	// SubCodeUnsuppFeatMRTRequiresStrongConsistency: MRT attempted against a non-SC (AP) namespace.
	SubCodeUnsuppFeatMRTRequiresStrongConsistency SubCode = 1

	// SubCodeUnsuppFeatGeneric: requested feature is unsupported in this context (generic).
	SubCodeUnsuppFeatGeneric SubCode = 2

	// -------------------------------------------------------
	// Pairs with ResultCode.BIN_NOT_FOUND (17)  [AS_ERR_BIN_NOT_FOUND]
	// -------------------------------------------------------

	// SubCodeBinNotFoundHLLCannotCreateWithOp: HLL op needs an existing bin and can't auto-create one.
	SubCodeBinNotFoundHLLCannotCreateWithOp SubCode = 1

	// SubCodeBinNotFoundStringValueNotFound: string modify on a missing bin (non-NO_FAIL path).
	SubCodeBinNotFoundStringValueNotFound SubCode = 2

	// -------------------------------------------------------
	// Pairs with ResultCode.BIN_NAME_TOO_LONG (21)  [AS_ERR_BIN_NAME]
	// -------------------------------------------------------

	// SubCodeBinNameCountTooLarge: write would exceed the per-record bin-count limit (UDF path).
	SubCodeBinNameCountTooLarge SubCode = 1

	// -------------------------------------------------------
	// Pairs with ResultCode.FAIL_FORBIDDEN (22)  [AS_ERR_FORBIDDEN]
	// -------------------------------------------------------

	// SubCodeForbidXDRFilterBlocked: write bounced by an XDR ship filter at the destination.
	SubCodeForbidXDRFilterBlocked SubCode = 1

	// SubCodeForbidSetCountStopWrites: set-level record-count stop-writes limit reached.
	SubCodeForbidSetCountStopWrites SubCode = 2

	// SubCodeForbidSetSizeStopWrites: set-level size stop-writes limit reached.
	SubCodeForbidSetSizeStopWrites SubCode = 3

	// SubCodeForbidClockSkewStopWrites: writes stopped due to cluster clock skew.
	SubCodeForbidClockSkewStopWrites SubCode = 4

	// SubCodeForbidReplaceConflictResolving: REPLACE / CREATE_OR_REPLACE forbidden while resolving conflicts.
	SubCodeForbidReplaceConflictResolving SubCode = 5

	// SubCodeForbidTruncated: write forbidden because the set/namespace is mid-truncate.
	SubCodeForbidTruncated SubCode = 6

	// Note: server subcodes 7 and 9 in this family are retired (masking violations
	// return ROLE_VIOLATION, not FORBIDDEN) and are intentionally not declared.

	// SubCodeForbidDurabilityViolation: non-durable delete forbidden (would violate durability).
	SubCodeForbidDurabilityViolation SubCode = 8

	// -------------------------------------------------------
	// Pairs with ResultCode.OP_NOT_APPLICABLE (26)  [AS_ERR_OP_NOT_APPLICABLE]
	// -------------------------------------------------------

	// SubCodeOpNotCDTIndexOutOfBounds: list index is outside the current element range.
	SubCodeOpNotCDTIndexOutOfBounds SubCode = 1

	// SubCodeOpNotCDTRankOutOfBounds: requested rank is past the current population.
	SubCodeOpNotCDTRankOutOfBounds SubCode = 2

	// SubCodeOpNotCDTBoundedListOverflow: insert would exceed an ordered+bounded list's cap.
	SubCodeOpNotCDTBoundedListOverflow SubCode = 3

	// SubCodeOpNotHLLIndexBitsUnset: HLL op needs index_bits but the sketch has none set.
	SubCodeOpNotHLLIndexBitsUnset SubCode = 4

	// SubCodeOpNotHLLCannotReduceIndexBits: union needs to reduce index_bits but folding isn't allowed.
	SubCodeOpNotHLLCannotReduceIndexBits SubCode = 5

	// SubCodeOpNotHLLCannotReduceMinhashBits: as above, for the minhash dimension.
	SubCodeOpNotHLLCannotReduceMinhashBits SubCode = 6

	// SubCodeOpNotHLLCannotFoldMinhash: fold blocked because the sketch carries minhash bits.
	SubCodeOpNotHLLCannotFoldMinhash SubCode = 7

	// SubCodeOpNotHLLFoldIndexBitsTooLarge: fold target index_bits >= current (fold can only reduce).
	SubCodeOpNotHLLFoldIndexBitsTooLarge SubCode = 8

	// SubCodeOpNotHLLIntersectMinhashMismatch: intersect inputs have mismatched minhash parameters.
	SubCodeOpNotHLLIntersectMinhashMismatch SubCode = 9

	// SubCodeOpNotStringConversionFailed: string to numeric conversion failed (strtoll/strtod).
	SubCodeOpNotStringConversionFailed SubCode = 10

	// SubCodeOpNotStringUTF8Invalid: source blob/string is not valid UTF-8 for an OP_NOT_APPLICABLE path.
	SubCodeOpNotStringUTF8Invalid SubCode = 11

	// SubCodeOpNotStringRegexLimitExceeded: regex evaluation hit its resource budget -
	// the ICU matcher timed out or overflowed its backtracking stack.
	SubCodeOpNotStringRegexLimitExceeded SubCode = 12

	// SubCodeOpNotStringB64Invalid: string is not valid base64 - a length that is not
	// a multiple of 4, a character outside the alphabet, or misplaced '=' padding.
	SubCodeOpNotStringB64Invalid SubCode = 13

	// -------------------------------------------------------
	// ResultCode.FILTERED_OUT (27) [AS_ERR_FILTERED_OUT] carries NO subcode:
	// the server emits AS_SUB_NONE plus a contextual "filtered out ..." message.
	// (The as_sub_filtered_t enum was removed server-side and never shipped, so
	// no SubCodeFiltered* constants are defined here. Match on the message, not a
	// subcode.)
	// -------------------------------------------------------

	// -------------------------------------------------------
	// Pairs with ResultCode.MRT_BLOCKED (120)  [AS_ERR_MRT_BLOCKED]
	// -------------------------------------------------------

	// SubCodeMRTBlockedRecordLocked: record is provisionally locked by another MRT.
	SubCodeMRTBlockedRecordLocked SubCode = 1

	// SubCodeMRTBlockedIDMismatch: op belongs to a different MRT than the one holding the lock.
	SubCodeMRTBlockedIDMismatch SubCode = 2
)

// String renders the numeric subcode.
//
// Subcodes are not globally unique: their symbolic meaning depends on the
// accompanying ResultCode (see the SubCode* catalogue), so a value alone cannot
// be mapped to a single constant name. String therefore renders the number - the
// same form the server uses in its "subcode=N" detail messages - rather than a
// name. SubCodeNone renders as "none".
func (sc SubCode) String() string {
	if sc == SubCodeNone {
		return "none"
	}
	return fmt.Sprintf("%d", int(sc))
}

// SubCodeToString resolves the symbolic constant name for a (ResultCode, SubCode)
// pair - the SubCode analogue of [ResultCodeToString].
//
// A subcode value is not globally unique (see [SubCode]): value 1, for example,
// names a different failure under every parent status. The name can therefore
// only be resolved with the accompanying result code, which is why this is a
// package function keyed on both rather than a plain Stringer on SubCode alone -
// [SubCode.String] deliberately renders the number.
//
// SubCodeNone resolves to "SubCodeNone" for any result code. A pair with no
// declared constant (unknown subcode, or a result code that carries none) falls
// back to a "SubCode(<rc>/<sc>)" rendering rather than an empty string.
func SubCodeToString(rc ResultCode, sc SubCode) string {
	if sc == SubCodeNone {
		return "SubCodeNone"
	}

	switch rc {
	case PARAMETER_ERROR:
		switch sc {
		case SubCodeParamTTLInvalid:
			return "SubCodeParamTTLInvalid"
		case SubCodeParamBitsOffsetOutOfRange:
			return "SubCodeParamBitsOffsetOutOfRange"
		case SubCodeParamBitsSizeOutOfRange:
			return "SubCodeParamBitsSizeOutOfRange"
		case SubCodeParamBitsResizeExceeded:
			return "SubCodeParamBitsResizeExceeded"
		case SubCodeParamBinCountTooLarge:
			return "SubCodeParamBinCountTooLarge"
		case SubCodeParamStringOpParamsInvalid:
			return "SubCodeParamStringOpParamsInvalid"
		case SubCodeParamStringOpInvalid:
			return "SubCodeParamStringOpInvalid"
		case SubCodeParamStringCtxNotApplicable:
			return "SubCodeParamStringCtxNotApplicable"
		case SubCodeParamStringIndexOutOfBounds:
			return "SubCodeParamStringIndexOutOfBounds"
		case SubCodeParamStringRegexInvalid:
			return "SubCodeParamStringRegexInvalid"
		case SubCodeParamStringUTF8Invalid:
			return "SubCodeParamStringUTF8Invalid"
		}

	case PARTITION_UNAVAILABLE:
		switch sc {
		case SubCodeUnavailInitialBalanceUnresolved:
			return "SubCodeUnavailInitialBalanceUnresolved"
		case SubCodeUnavailReplicaUnavailable:
			return "SubCodeUnavailReplicaUnavailable"
		}

	case UNSUPPORTED_FEATURE:
		switch sc {
		case SubCodeUnsuppFeatMRTRequiresStrongConsistency:
			return "SubCodeUnsuppFeatMRTRequiresStrongConsistency"
		case SubCodeUnsuppFeatGeneric:
			return "SubCodeUnsuppFeatGeneric"
		}

	case BIN_NOT_FOUND:
		switch sc {
		case SubCodeBinNotFoundHLLCannotCreateWithOp:
			return "SubCodeBinNotFoundHLLCannotCreateWithOp"
		case SubCodeBinNotFoundStringValueNotFound:
			return "SubCodeBinNotFoundStringValueNotFound"
		}

	case BIN_NAME_TOO_LONG:
		switch sc {
		case SubCodeBinNameCountTooLarge:
			return "SubCodeBinNameCountTooLarge"
		}

	case FAIL_FORBIDDEN:
		switch sc {
		case SubCodeForbidXDRFilterBlocked:
			return "SubCodeForbidXDRFilterBlocked"
		case SubCodeForbidSetCountStopWrites:
			return "SubCodeForbidSetCountStopWrites"
		case SubCodeForbidSetSizeStopWrites:
			return "SubCodeForbidSetSizeStopWrites"
		case SubCodeForbidClockSkewStopWrites:
			return "SubCodeForbidClockSkewStopWrites"
		case SubCodeForbidReplaceConflictResolving:
			return "SubCodeForbidReplaceConflictResolving"
		case SubCodeForbidTruncated:
			return "SubCodeForbidTruncated"
		case SubCodeForbidDurabilityViolation:
			return "SubCodeForbidDurabilityViolation"
		}

	case OP_NOT_APPLICABLE:
		switch sc {
		case SubCodeOpNotCDTIndexOutOfBounds:
			return "SubCodeOpNotCDTIndexOutOfBounds"
		case SubCodeOpNotCDTRankOutOfBounds:
			return "SubCodeOpNotCDTRankOutOfBounds"
		case SubCodeOpNotCDTBoundedListOverflow:
			return "SubCodeOpNotCDTBoundedListOverflow"
		case SubCodeOpNotHLLIndexBitsUnset:
			return "SubCodeOpNotHLLIndexBitsUnset"
		case SubCodeOpNotHLLCannotReduceIndexBits:
			return "SubCodeOpNotHLLCannotReduceIndexBits"
		case SubCodeOpNotHLLCannotReduceMinhashBits:
			return "SubCodeOpNotHLLCannotReduceMinhashBits"
		case SubCodeOpNotHLLCannotFoldMinhash:
			return "SubCodeOpNotHLLCannotFoldMinhash"
		case SubCodeOpNotHLLFoldIndexBitsTooLarge:
			return "SubCodeOpNotHLLFoldIndexBitsTooLarge"
		case SubCodeOpNotHLLIntersectMinhashMismatch:
			return "SubCodeOpNotHLLIntersectMinhashMismatch"
		case SubCodeOpNotStringConversionFailed:
			return "SubCodeOpNotStringConversionFailed"
		case SubCodeOpNotStringUTF8Invalid:
			return "SubCodeOpNotStringUTF8Invalid"
		case SubCodeOpNotStringRegexLimitExceeded:
			return "SubCodeOpNotStringRegexLimitExceeded"
		case SubCodeOpNotStringB64Invalid:
			return "SubCodeOpNotStringB64Invalid"
		}

	case MRT_BLOCKED:
		switch sc {
		case SubCodeMRTBlockedRecordLocked:
			return "SubCodeMRTBlockedRecordLocked"
		case SubCodeMRTBlockedIDMismatch:
			return "SubCodeMRTBlockedIDMismatch"
		}
	}

	return fmt.Sprintf("SubCode(%d/%d)", int(rc), int(sc))
}
