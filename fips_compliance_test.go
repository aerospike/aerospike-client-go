//go:build go1.24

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

package aerospike_test

import (
	"crypto/fips140"
	"os"
	"strings"

	as "github.com/aerospike/aerospike-client-go/v8"
	ast "github.com/aerospike/aerospike-client-go/v8/types"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("FIPS Compliance", func() {
	Describe("FIPS mode", func() {
		BeforeEach(func() {
			// Check if FIPS environment is configured
			// This is only used when testing locally
			// and user might have not set right env variables
			godebug := os.Getenv("GODEBUG")
			if godebug == "" || (!strings.Contains(godebug, "fips140=on") && !strings.Contains(godebug, "fips140=only")) {
				Skip("FIPS test skipped: set GODEBUG=fips140=on or GODEBUG=fips140=only to run")
			}
		})

		It("should be enabled when GODEBUG is set correctly", func() {
			Expect(fips140.Enabled()).To(BeTrue(), "FIPS mode is not enabled (set GODEBUG=fips140=on or only)")
		})

		It("should refuse INTERNAL auth at client creation", func() {
			policy := as.NewClientPolicy()
			policy.User = "admin"
			policy.Password = "admin"
			policy.TlsConfig = clientPolicy.TlsConfig

			c, err := as.NewClientWithPolicyAndHost(policy, dbHosts...)
			Expect(c).To(BeNil())
			Expect(err).To(HaveOccurred())
			Expect(err.Matches(ast.SECURITY_SCHEME_NOT_SUPPORTED)).To(BeTrue())
			Expect(err.Error()).To(ContainSubstring("FIPS 140-3"))
			Expect(err.Error()).To(ContainSubstring("INTERNAL"))
		})

		It("should log in with PKI", func() {
			if clientPolicy.AuthMode != as.AuthModePKI {
				Skip("PKI login needs a TLS and security enabled server: run with -A pki and the TLS flags, as CI does")
			}

			c, err := as.NewClientWithPolicyAndHost(clientPolicy, dbHosts...)
			Expect(err).ToNot(HaveOccurred())
			defer c.Close()
			Expect(c.IsConnected()).To(BeTrue())

			key, err := as.NewKey(*namespace, "fips", "pki-login")
			Expect(err).ToNot(HaveOccurred())
			Expect(c.Put(nil, key, as.BinMap{"auth": "pki"})).To(Succeed())
			rec, err := c.Get(nil, key)
			Expect(err).ToNot(HaveOccurred())
			Expect(rec.Bins["auth"]).To(Equal("pki"))
		})
	})
})
