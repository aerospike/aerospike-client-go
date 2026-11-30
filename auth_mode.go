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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package aerospike

// AuthMode determines authentication mode.
//
// In FIPS 140-3 mode (crypto/fips140.Enabled() reports true, go1.24+), the client never runs bcrypt,
// because it is not a FIPS-approved algorithm. FIPS-mode servers accept only PKI and EXTERNAL logins.
type AuthMode int

const (
	// AuthModeInternal uses internal authentication only when user/password defined. Hashed password is stored
	// on the server. Do not send clear password. This is the default.
	//
	// In FIPS 140-3 mode, a client configured with AuthModeInternal and a user or password fails at creation
	// with SECURITY_SCHEME_NOT_SUPPORTED, since the password hash requires bcrypt.
	AuthModeInternal AuthMode = iota

	// AuthModeExternal uses external authentication (like LDAP) when user/password defined. Specific external authentication is
	// configured on server.  If TLSConfig is defined, sends clear password on node login via TLS.
	// Will return an error if TLSConfig is not defined.
	//
	// In FIPS 140-3 mode, the login sends only the user and the clear password; no bcrypt hash is computed or sent.
	AuthModeExternal

	// AuthModePKI allows authentication and authorization based on a certificate. No user name or
	// password needs to be configured. Requires TLS and a client certificate.
	// Requires server version 5.7.0+
	//
	// The login sends no credentials. In FIPS 140-3 mode, no bcrypt hash is computed either.
	AuthModePKI
)
