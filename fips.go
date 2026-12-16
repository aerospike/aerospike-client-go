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

import "github.com/aerospike/aerospike-client-go/v8/types"

// fipsMode is true when the process runs in FIPS 140-3 mode. bcrypt is not an
// approved algorithm, so in this mode the client never hashes passwords:
// INTERNAL auth and password admin calls are refused, EXTERNAL logins send only
// the clear password, and PKI logins send no credentials.
var fipsMode = fips140Enabled()

func errFIPSInternalAuth() Error {
	return newError(types.SECURITY_SCHEME_NOT_SUPPORTED, "INTERNAL authentication (AuthModeInternal) is not allowed in FIPS 140-3 mode: it requires bcrypt, which is not FIPS-approved. Use AuthModePKI or AuthModeExternal.")
}

func errFIPSPasswordHash() Error {
	return newError(types.SECURITY_SCHEME_NOT_SUPPORTED, "Password hashing is not allowed in FIPS 140-3 mode: it requires bcrypt, which is not FIPS-approved. Only PKI and EXTERNAL users can be used.")
}

// loginCredential returns the bcrypt credential a login with policy sends, or
// nil when none is sent. Only INTERNAL logins send one.
func loginCredential(policy *ClientPolicy) ([]byte, Error) {
	if policy.AuthMode != AuthModeInternal {
		return nil, nil
	}
	if fipsMode {
		return nil, errFIPSInternalAuth()
	}
	return hashPassword(policy.Password)
}
