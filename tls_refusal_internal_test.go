//go:build (linux || darwin || dragonfly || freebsd || netbsd || openbsd || solaris || windows) && !app_engine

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
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/aerospike/aerospike-client-go/v8/types"
)

func TestConfirmationNeedsTLS13AClientCertificateAndNoLogin(t *testing.T) {
	noLogin := NewClientPolicy()
	withLogin := NewClientPolicy()
	withLogin.User = "user"
	withLogin.Password = "password"

	cases := []struct {
		tls13, sentCert bool
		policy          *ClientPolicy
		want            bool
	}{
		{true, true, noLogin, true},
		{false, true, noLogin, false},
		{true, false, noLogin, false},
		{true, true, withLogin, false},
	}
	for _, c := range cases {
		conn := &Connection{tls13: c.tls13, sentClientCert: c.sentCert}
		if got := conn.needsConfirmation(c.policy); got != c.want {
			t.Errorf("tls13=%v sentCert=%v login=%v: needsConfirmation=%v, want %v",
				c.tls13, c.sentCert, c.policy.RequiresAuthentication(), got, c.want)
		}
	}
}

// alertConn fails every read the way crypto/tls reports an alert from the peer.
type alertConn struct {
	net.Conn
}

func (alertConn) Read([]byte) (int, error) {
	return 0, &net.OpError{Op: "remote error", Err: errors.New("tls: bad certificate")}
}

func newAlertConnection(t *testing.T, tls13, hasReceived bool) *Connection {
	t.Helper()

	client, server := net.Pipe()
	t.Cleanup(func() { _ = server.Close() })
	conn := &Connection{
		conn:        alertConn{client},
		dataBuffer:  make([]byte, DefaultBufferSize),
		tls13:       tls13,
		hasReceived: hasReceived,
	}
	t.Cleanup(conn.Close)
	return conn
}

func TestFirstReadAlertIsARefusalOnlyOverTLS13(t *testing.T) {
	cases := []struct {
		name               string
		tls13, hasReceived bool
		want               bool
	}{
		{"TLS 1.3, first read", true, false, true},
		{"TLS 1.2, first read", false, false, false},
		{"TLS 1.3, after a response", true, true, false},
	}
	for _, c := range cases {
		conn := newAlertConnection(t, c.tls13, c.hasReceived)
		if _, err := conn.Read(make([]byte, 8), 8); err == nil || !err.Matches(types.NETWORK_ERROR) {
			t.Fatalf("%s: Read returned %v, want a network error", c.name, err)
		}
		if conn.rejectedBeforeFirstResponse != c.want {
			t.Errorf("%s: rejectedBeforeFirstResponse=%v, want %v", c.name, conn.rejectedBeforeFirstResponse, c.want)
		}
	}
}

func TestWriteToAnInactiveNodeThatExceedsMaxRetriesIsNotInDoubt(t *testing.T) {
	server := newLivenessServer(t)
	node := newLivenessNode(t, server)
	node.active.Set(false)

	key, err := NewKey("test", "in-doubt", 1)
	if err != nil {
		t.Fatalf("NewKey: %v", err)
	}
	policy := NewWritePolicy(0, 0)
	policy.MaxRetries = 2
	policy.TotalTimeout = 5 * time.Second
	cmd := newStalePoolWriteCommand(t, node, policy, key)

	aerr := cmd.executeAt(cmd, policy.GetBasePolicy(), time.Now().Add(policy.TotalTimeout), -1)
	if aerr == nil || !aerr.Matches(types.MAX_RETRIES_EXCEEDED) {
		t.Fatalf("executeAt returned %v, want MAX_RETRIES_EXCEEDED", aerr)
	}
	if aerr.IsInDoubt() {
		t.Errorf("a write that was never sent is reported in doubt: %v", aerr)
	}
}

func TestWriteSentOnceWithoutResponseThatExceedsMaxRetriesIsInDoubt(t *testing.T) {
	server := newLivenessServer(t)
	node := newLivenessNode(t, server)
	go func() {
		for serverSide := range server.accepted {
			go func(c net.Conn) {
				defer c.Close()
				_, _ = io.Copy(io.Discard, c)
			}(serverSide)
		}
	}()

	key, err := NewKey("test", "in-doubt", 2)
	if err != nil {
		t.Fatalf("NewKey: %v", err)
	}
	policy := NewWritePolicy(0, 0)
	policy.MaxRetries = 1
	policy.SocketTimeout = 200 * time.Millisecond
	policy.TotalTimeout = 5 * time.Second
	cmd := newStalePoolWriteCommand(t, node, policy, key)

	aerr := cmd.executeAt(cmd, policy.GetBasePolicy(), time.Now().Add(policy.TotalTimeout), -1)
	if aerr == nil || !aerr.Matches(types.MAX_RETRIES_EXCEEDED) {
		t.Fatalf("executeAt returned %v, want MAX_RETRIES_EXCEEDED", aerr)
	}
	if !aerr.Matches(types.TIMEOUT) {
		t.Fatalf("the write was not sent and timed out: %v", aerr)
	}
	if !aerr.IsInDoubt() {
		t.Errorf("a write that was sent and never answered is not reported in doubt: %v", aerr)
	}
}
