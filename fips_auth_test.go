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
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"io"
	"math/big"
	"net"
	"sync/atomic"
	"time"

	"github.com/aerospike/aerospike-client-go/v8/types"
	gg "github.com/onsi/ginkgo/v2"
	gm "github.com/onsi/gomega"
)

// scriptedConn records each Write and serves Reads from queued replies.
type scriptedConn struct {
	writes  [][]byte
	replies bytes.Buffer
}

func (c *scriptedConn) Read(p []byte) (int, error) { return c.replies.Read(p) }
func (c *scriptedConn) Write(p []byte) (int, error) {
	c.writes = append(c.writes, append([]byte(nil), p...))
	return len(p), nil
}
func (c *scriptedConn) Close() error                       { return nil }
func (c *scriptedConn) LocalAddr() net.Addr                { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1} }
func (c *scriptedConn) RemoteAddr() net.Addr               { return c.LocalAddr() }
func (c *scriptedConn) SetDeadline(t time.Time) error      { return nil }
func (c *scriptedConn) SetReadDeadline(t time.Time) error  { return nil }
func (c *scriptedConn) SetWriteDeadline(t time.Time) error { return nil }

// queueAdminReply queues an admin reply with the result code and, on success, a session token and TTL.
func (c *scriptedConn) queueAdminReply(result types.ResultCode, token []byte) {
	var fields []byte
	fieldCount := 0
	if token != nil {
		fields = binary.BigEndian.AppendUint32(fields, uint32(len(token)+1))
		fields = append(fields, _SESSION_TOKEN)
		fields = append(fields, token...)
		fields = binary.BigEndian.AppendUint32(fields, 5)
		fields = append(fields, _SESSION_TTL)
		fields = binary.BigEndian.AppendUint32(fields, 3600)
		fieldCount = 2
	}

	hdr := make([]byte, _HEADER_SIZE)
	size := int64(_HEADER_REMAINING+len(fields)) | (_MSG_VERSION << 56) | (_MSG_TYPE << 48)
	binary.BigEndian.PutUint64(hdr, uint64(size))
	hdr[_RESULT_CODE] = byte(result)
	hdr[11] = byte(fieldCount)

	c.replies.Write(hdr)
	c.replies.Write(fields)
}

type adminField struct {
	id   byte
	data string
}

type adminMessage struct {
	command byte
	count   int
	fields  []adminField
}

func parseAdminMessage(msg []byte) adminMessage {
	res := adminMessage{command: msg[10], count: int(msg[11])}
	for off := _HEADER_SIZE; off < len(msg); {
		l := int(binary.BigEndian.Uint32(msg[off:]))
		res.fields = append(res.fields, adminField{id: msg[off+4], data: string(msg[off+5 : off+4+l])})
		off += 4 + l
	}
	return res
}

func newScriptedConnection() (*Connection, *scriptedConn) {
	sc := &scriptedConn{}
	return &Connection{conn: sc, dataBuffer: make([]byte, 1024)}, sc
}

// setFIPSMode forces fipsMode for the current spec, writing only when it differs.
func setFIPSMode(on bool) {
	if fipsMode == on {
		return
	}
	prev := fipsMode
	fipsMode = on
	gg.DeferCleanup(func() { fipsMode = prev })
}

// countBcrypt counts bcrypt calls for the current spec.
func countBcrypt() *atomic.Int32 {
	calls := new(atomic.Int32)
	orig := bcryptHash
	bcryptHash = func(password string, salt ...string) (string, error) {
		calls.Add(1)
		return orig(password, salt...)
	}
	gg.DeferCleanup(func() { bcryptHash = orig })
	return calls
}

func mustHash(password string) string {
	h, err := hashPassword(password)
	gm.Expect(err).ToNot(gm.HaveOccurred())
	return string(h)
}

var _ = gg.Describe("FIPS 140-3 auth (CLIENT-5947)", func() {

	gg.It("resolves FIPS mode from crypto/fips140 once at init", func() {
		gm.Expect(fipsMode).To(gm.Equal(fips140Enabled()))
	})

	gg.It("keeps the PKI no-password hash equal to bcrypt of \"nopassword\"", func() {
		gm.Expect(noPasswordHash).To(gm.Equal(mustHash("nopassword")))
	})

	gg.Context("in FIPS mode", func() {
		var bcryptCalls *atomic.Int32

		gg.BeforeEach(func() {
			setFIPSMode(true)
			bcryptCalls = countBcrypt()
		})

		gg.It("refuses INTERNAL auth at client creation without connecting or hashing", func() {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			gm.Expect(err).ToNot(gm.HaveOccurred())
			defer ln.Close()
			var accepted atomic.Int32
			go func() {
				for {
					c, err := ln.Accept()
					if err != nil {
						return
					}
					accepted.Add(1)
					c.Close()
				}
			}()

			policy := NewClientPolicy()
			policy.User = "admin"
			policy.Password = "admin"
			policy.Timeout = time.Second
			addr := ln.Addr().(*net.TCPAddr)

			clnt, aerr := NewClientWithPolicyAndHost(policy, NewHost("127.0.0.1", addr.Port))
			gm.Expect(clnt).To(gm.BeNil())
			gm.Expect(aerr).To(gm.HaveOccurred())
			gm.Expect(aerr.Matches(types.SECURITY_SCHEME_NOT_SUPPORTED)).To(gm.BeTrue())
			gm.Expect(aerr.Error()).To(gm.ContainSubstring("FIPS 140-3"))
			gm.Expect(aerr.Error()).To(gm.ContainSubstring("INTERNAL"))
			gm.Consistently(accepted.Load, 100*time.Millisecond).Should(gm.BeZero())
			gm.Expect(bcryptCalls.Load()).To(gm.BeZero())
		})

		gg.It("refuses INTERNAL auth on an explicit connection login without writing or hashing", func() {
			ctn, sc := newScriptedConnection()
			policy := NewClientPolicy()
			policy.User = "admin"
			policy.Password = "admin"

			err := ctn.Login(policy)
			gm.Expect(err).To(gm.HaveOccurred())
			gm.Expect(err.Matches(types.SECURITY_SCHEME_NOT_SUPPORTED)).To(gm.BeTrue())
			gm.Expect(err.Error()).To(gm.ContainSubstring("FIPS 140-3"))

			err = newLoginCommand(make([]byte, 1024)).login(policy, ctn, nil)
			gm.Expect(err).To(gm.HaveOccurred())
			gm.Expect(err.Error()).To(gm.ContainSubstring("INTERNAL"))

			gm.Expect(sc.writes).To(gm.BeEmpty())
			gm.Expect(bcryptCalls.Load()).To(gm.BeZero())
		})

		gg.DescribeTable("does not hash at client creation",
			func(mode AuthMode, user, password string) {
				ln, err := net.Listen("tcp", "127.0.0.1:0")
				gm.Expect(err).ToNot(gm.HaveOccurred())
				port := ln.Addr().(*net.TCPAddr).Port
				ln.Close()

				policy := NewClientPolicy()
				policy.AuthMode = mode
				policy.User = user
				policy.Password = password
				policy.TlsConfig = &tls.Config{}
				policy.Timeout = 200 * time.Millisecond

				clnt, aerr := NewClientWithPolicyAndHost(policy, NewHost("127.0.0.1", port))
				if clnt != nil {
					clnt.Close()
				}
				gm.Expect(aerr).To(gm.HaveOccurred())
				gm.Expect(aerr.Matches(types.SECURITY_SCHEME_NOT_SUPPORTED)).To(gm.BeFalse())
				gm.Expect(bcryptCalls.Load()).To(gm.BeZero())
			},
			gg.Entry("PKI", AuthModePKI, "", ""),
			gg.Entry("EXTERNAL", AuthModeExternal, "ldapuser", "secret"),
		)

		gg.It("sends _USER and _CLEAR_PASSWORD only on an EXTERNAL login", func() {
			ctn, sc := newScriptedConnection()
			sc.queueAdminReply(types.OK, []byte("tok"))
			policy := NewClientPolicy()
			policy.AuthMode = AuthModeExternal
			policy.User = "ldapuser"
			policy.Password = "secret"

			gm.Expect(ctn.Login(policy)).To(gm.Succeed())
			gm.Expect(sc.writes).To(gm.HaveLen(1))
			gm.Expect(parseAdminMessage(sc.writes[0])).To(gm.Equal(adminMessage{
				command: _LOGIN,
				count:   2,
				fields:  []adminField{{_USER, "ldapuser"}, {_CLEAR_PASSWORD, "secret"}},
			}))
			gm.Expect(bcryptCalls.Load()).To(gm.BeZero())
		})

		gg.It("sends no credentials on a PKI login", func() {
			ctn, sc := newScriptedConnection()
			sc.queueAdminReply(types.OK, []byte("tok"))
			policy := NewClientPolicy()
			policy.AuthMode = AuthModePKI

			gm.Expect(ctn.Login(policy)).To(gm.Succeed())
			gm.Expect(sc.writes).To(gm.HaveLen(1))
			gm.Expect(parseAdminMessage(sc.writes[0])).To(gm.Equal(adminMessage{command: _LOGIN}))
			gm.Expect(bcryptCalls.Load()).To(gm.BeZero())
		})

		gg.DescribeTable("logs in again without hashing after the session token expires",
			func(mode AuthMode, user, password string, rejected types.ResultCode, want adminMessage) {
				ctn, sc := newScriptedConnection()
				sc.queueAdminReply(rejected, nil)
				sc.queueAdminReply(types.OK, []byte("fresh"))
				policy := NewClientPolicy()
				policy.AuthMode = mode
				policy.User = user
				policy.Password = password
				si := &sessionInfo{token: []byte("stale"), expiration: time.Now().Add(time.Hour)}

				// nil is the credential a FIPS-mode cluster stores for PKI and EXTERNAL.
				gm.Expect(ctn.login(policy, nil, si)).To(gm.Succeed())
				gm.Expect(sc.writes).To(gm.HaveLen(2))
				gm.Expect(parseAdminMessage(sc.writes[0]).command).To(gm.Equal(_AUTHENTICATE))
				gm.Expect(parseAdminMessage(sc.writes[1])).To(gm.Equal(want))
				gm.Expect(bcryptCalls.Load()).To(gm.BeZero())
			},
			gg.Entry("PKI, INVALID_CREDENTIAL", AuthModePKI, "", "", types.INVALID_CREDENTIAL,
				adminMessage{command: _LOGIN}),
			gg.Entry("PKI, EXPIRED_SESSION", AuthModePKI, "", "", types.EXPIRED_SESSION,
				adminMessage{command: _LOGIN}),
			gg.Entry("EXTERNAL, INVALID_CREDENTIAL", AuthModeExternal, "ldapuser", "secret", types.INVALID_CREDENTIAL,
				adminMessage{command: _LOGIN, count: 2, fields: []adminField{{_USER, "ldapuser"}, {_CLEAR_PASSWORD, "secret"}}}),
			gg.Entry("EXTERNAL, EXPIRED_SESSION", AuthModeExternal, "ldapuser", "secret", types.EXPIRED_SESSION,
				adminMessage{command: _LOGIN, count: 2, fields: []adminField{{_USER, "ldapuser"}, {_CLEAR_PASSWORD, "secret"}}}),
		)

		gg.It("refuses CreateUser and ChangePassword without hashing", func() {
			clnt := &Client{cluster: &Cluster{}}

			for _, err := range []Error{
				clnt.CreateUser(nil, "u", "p", []string{"read"}),
				clnt.ChangePassword(nil, "u", "p"),
			} {
				gm.Expect(err).To(gm.HaveOccurred())
				gm.Expect(err.Matches(types.SECURITY_SCHEME_NOT_SUPPORTED)).To(gm.BeTrue())
				gm.Expect(err.Error()).To(gm.ContainSubstring("FIPS 140-3"))
			}
			gm.Expect(bcryptCalls.Load()).To(gm.BeZero())
		})

		gg.It("creates PKI users without hashing", func() {
			clnt := &Client{cluster: &Cluster{}}

			err := clnt.CreatePKIUser(nil, "u", []string{"read"})
			gm.Expect(err).To(gm.HaveOccurred())
			gm.Expect(err.Matches(types.SECURITY_SCHEME_NOT_SUPPORTED)).To(gm.BeFalse())
			gm.Expect(bcryptCalls.Load()).To(gm.BeZero())
		})
	})

	gg.Context("outside FIPS mode", func() {
		gg.BeforeEach(func() {
			setFIPSMode(false)
		})

		gg.DescribeTable("keeps the login wire output",
			func(mode AuthMode, user, password string, want adminMessage) {
				ctn, sc := newScriptedConnection()
				sc.queueAdminReply(types.OK, []byte("tok"))
				policy := NewClientPolicy()
				policy.AuthMode = mode
				policy.User = user
				policy.Password = password

				gm.Expect(ctn.Login(policy)).To(gm.Succeed())
				gm.Expect(sc.writes).To(gm.HaveLen(1))
				gm.Expect(parseAdminMessage(sc.writes[0])).To(gm.Equal(want))
			},
			gg.Entry("INTERNAL", AuthModeInternal, "admin", "admin",
				adminMessage{command: _LOGIN, count: 2, fields: []adminField{{_USER, "admin"}, {_CREDENTIAL, mustHashLazy("admin")}}}),
			gg.Entry("EXTERNAL", AuthModeExternal, "ldapuser", "secret",
				adminMessage{command: _LOGIN, count: 2, fields: []adminField{{_USER, "ldapuser"}, {_CLEAR_PASSWORD, "secret"}}}),
			gg.Entry("PKI", AuthModePKI, "", "", adminMessage{command: _LOGIN}),
		)

		gg.It("logs in again after the session token expires", func() {
			ctn, sc := newScriptedConnection()
			sc.queueAdminReply(types.EXPIRED_SESSION, nil)
			sc.queueAdminReply(types.OK, []byte("fresh"))
			policy := NewClientPolicy()
			policy.User = "admin"
			policy.Password = "admin"
			si := &sessionInfo{token: []byte("stale"), expiration: time.Now().Add(time.Hour)}

			gm.Expect(ctn.login(policy, []byte(mustHash("admin")), si)).To(gm.Succeed())
			gm.Expect(sc.writes).To(gm.HaveLen(2))
			gm.Expect(parseAdminMessage(sc.writes[1])).To(gm.Equal(adminMessage{
				command: _LOGIN,
				count:   2,
				fields:  []adminField{{_USER, "admin"}, {_CREDENTIAL, mustHash("admin")}},
			}))
		})

		gg.Context("on EXTERNAL and PKI logins", func() {
			var bcryptCalls *atomic.Int32

			gg.BeforeEach(func() {
				bcryptCalls = countBcrypt()
			})

			gg.DescribeTable("sends no credential and does not hash at client creation",
				func(mode AuthMode, user, password string, want adminMessage) {
					ln, logins := listenTLSLogins()
					defer ln.Close()

					policy := NewClientPolicy()
					policy.AuthMode = mode
					policy.User = user
					policy.Password = password
					policy.TlsConfig = &tls.Config{InsecureSkipVerify: true}
					policy.Timeout = time.Second

					clnt, aerr := NewClientWithPolicyAndHost(policy, NewHost("127.0.0.1", ln.Addr().(*net.TCPAddr).Port))
					if clnt != nil {
						clnt.Close()
					}
					gm.Expect(aerr).To(gm.HaveOccurred())

					var msg []byte
					gm.Eventually(logins).Should(gm.Receive(&msg))
					gm.Expect(parseAdminMessage(msg)).To(gm.Equal(want))
					gm.Expect(bcryptCalls.Load()).To(gm.BeZero())
				},
				gg.Entry("PKI", AuthModePKI, "", "", adminMessage{command: _LOGIN}),
				gg.Entry("EXTERNAL", AuthModeExternal, "ldapuser", "secret",
					adminMessage{command: _LOGIN, count: 2, fields: []adminField{{_USER, "ldapuser"}, {_CLEAR_PASSWORD, "secret"}}}),
			)

			gg.DescribeTable("does not hash on an explicit connection login",
				func(mode AuthMode, user, password string, want adminMessage) {
					ctn, sc := newScriptedConnection()
					sc.queueAdminReply(types.OK, []byte("tok"))
					policy := NewClientPolicy()
					policy.AuthMode = mode
					policy.User = user
					policy.Password = password

					gm.Expect(ctn.Login(policy)).To(gm.Succeed())
					gm.Expect(sc.writes).To(gm.HaveLen(1))
					gm.Expect(parseAdminMessage(sc.writes[0])).To(gm.Equal(want))
					gm.Expect(bcryptCalls.Load()).To(gm.BeZero())
				},
				gg.Entry("PKI", AuthModePKI, "", "", adminMessage{command: _LOGIN}),
				gg.Entry("EXTERNAL", AuthModeExternal, "ldapuser", "secret",
					adminMessage{command: _LOGIN, count: 2, fields: []adminField{{_USER, "ldapuser"}, {_CLEAR_PASSWORD, "secret"}}}),
			)

			gg.DescribeTable("logs in again without a credential or hashing after the session token expires",
				func(mode AuthMode, user, password string, rejected types.ResultCode, want adminMessage) {
					ctn, sc := newScriptedConnection()
					sc.queueAdminReply(rejected, nil)
					sc.queueAdminReply(types.OK, []byte("fresh"))
					policy := NewClientPolicy()
					policy.AuthMode = mode
					policy.User = user
					policy.Password = password
					si := &sessionInfo{token: []byte("stale"), expiration: time.Now().Add(time.Hour)}

					// the credential a cluster with this policy stores
					credential, err := loginCredential(policy)
					gm.Expect(err).ToNot(gm.HaveOccurred())

					gm.Expect(ctn.login(policy, credential, si)).To(gm.Succeed())
					gm.Expect(sc.writes).To(gm.HaveLen(2))
					gm.Expect(parseAdminMessage(sc.writes[0]).command).To(gm.Equal(_AUTHENTICATE))
					gm.Expect(parseAdminMessage(sc.writes[1])).To(gm.Equal(want))
					gm.Expect(bcryptCalls.Load()).To(gm.BeZero())
				},
				gg.Entry("PKI, INVALID_CREDENTIAL", AuthModePKI, "", "", types.INVALID_CREDENTIAL,
					adminMessage{command: _LOGIN}),
				gg.Entry("PKI, EXPIRED_SESSION", AuthModePKI, "", "", types.EXPIRED_SESSION,
					adminMessage{command: _LOGIN}),
				gg.Entry("EXTERNAL, INVALID_CREDENTIAL", AuthModeExternal, "ldapuser", "secret", types.INVALID_CREDENTIAL,
					adminMessage{command: _LOGIN, count: 2, fields: []adminField{{_USER, "ldapuser"}, {_CLEAR_PASSWORD, "secret"}}}),
				gg.Entry("EXTERNAL, EXPIRED_SESSION", AuthModeExternal, "ldapuser", "secret", types.EXPIRED_SESSION,
					adminMessage{command: _LOGIN, count: 2, fields: []adminField{{_USER, "ldapuser"}, {_CLEAR_PASSWORD, "secret"}}}),
			)
		})
	})
})

// listenTLSLogins accepts TLS connections with a self-signed certificate and sends
// the first message of each on the returned channel, then closes the connection.
func listenTLSLogins() (net.Listener, <-chan []byte) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	gm.Expect(err).ToNot(gm.HaveOccurred())
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	gm.Expect(err).ToNot(gm.HaveOccurred())

	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
	})
	gm.Expect(err).ToNot(gm.HaveOccurred())

	logins := make(chan []byte, 64)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				hdr := make([]byte, 8)
				if _, err := io.ReadFull(c, hdr); err != nil {
					return
				}
				msg := make([]byte, 8+int(binary.BigEndian.Uint64(hdr)&0xFFFFFFFFFFFF))
				copy(msg, hdr)
				if _, err := io.ReadFull(c, msg[8:]); err != nil {
					return
				}
				select {
				case logins <- msg:
				default:
				}
			}()
		}
	}()
	return ln, logins
}

// mustHashLazy hashes at table construction, outside any spec, so it must not use gomega.
func mustHashLazy(password string) string {
	h, err := hashPassword(password)
	if err != nil {
		panic(err)
	}
	return string(h)
}
