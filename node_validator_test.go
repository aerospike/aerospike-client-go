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
	"encoding/binary"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	gg "github.com/onsi/ginkgo/v2"
	gm "github.com/onsi/gomega"

	"github.com/aerospike/aerospike-client-go/v8/types"
)

var _ = gg.Describe("Seed validation against a scripted server", gg.Label("discovery"), func() {

	var server *fakeInfoServer

	gg.BeforeEach(func() {
		var err error
		server, err = newFakeInfoServer()
		gm.Expect(err).ToNot(gm.HaveOccurred())
	})

	gg.AfterEach(func() {
		server.close()
	})

	newValidationCluster := func(policy *ClientPolicy) *Cluster {
		policy.Timeout = 2 * time.Second

		policyPointer := &atomic.Pointer[ClientPolicy]{}
		policyPointer.Store(policy)

		translator := policy.AddressTranslator
		if translator == nil {
			translator = NewStaticMapAddressTranslator(policy.IpMap)
		}

		return &Cluster{
			clientPolicy:      policyPointer,
			infoPolicy:        InfoPolicy{Timeout: policy.Timeout},
			addressTranslator: translator,
			translatorName:    translatorDisplayName(translator),
			translationOnMiss: policy.TranslationOnMiss,
		}
	}

	gg.It("fails a seed with no alternate address when UseServicesAlternate is set", func() {
		policy := NewClientPolicy()
		policy.UseServicesAlternate = true
		cluster := newValidationCluster(policy)
		server.setReply("service-clear-alt", "")

		validator := &nodeValidator{}
		err := validator.validateNode(cluster, server.host())

		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Error()).To(gm.ContainSubstring("UseServicesAlternate"))
		gm.Expect(err.Error()).To(gm.ContainSubstring("FAKE000000000001"))
	})

	gg.It("reports ALTERNATE_ADDRESS_MISSING with the fix when the seed has no alternate address", func() {
		policy := NewClientPolicy()
		policy.UseServicesAlternate = true
		cluster := newValidationCluster(policy)
		server.setReply("service-clear-alt", "")

		validator := &nodeValidator{}
		err := validator.validateNode(cluster, server.host())

		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Matches(types.ALTERNATE_ADDRESS_MISSING)).To(gm.BeTrue())
		gm.Expect(err.Error()).To(gm.ContainSubstring("Node FAKE000000000001 (" + server.host().String() + ") has no alternate-access-address and UseServicesAlternate is true. Configure alternate-access-address on the server or set UseServicesAlternate to false"))
	})

	gg.It("fails client creation with ALTERNATE_ADDRESS_MISSING under the connect error and logs the seed failure", func() {
		logs := captureWarnLogs()
		policy := NewClientPolicy()
		policy.UseServicesAlternate = true
		policy.Timeout = 2 * time.Second
		server.setReply("service-clear-alt", "")

		client, err := NewClientWithPolicyAndHost(policy, server.host())

		gm.Expect(client).To(gm.BeNil())
		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Matches(types.INVALID_NODE_ERROR)).To(gm.BeTrue())
		gm.Expect(err.Matches(types.ALTERNATE_ADDRESS_MISSING)).To(gm.BeTrue())
		gm.Expect(logs.snapshot()).To(gm.ContainElement(gm.And(gm.HavePrefix("Seed "+server.host().String()+" failed: "), gm.ContainSubstring("has no alternate-access-address and UseServicesAlternate is true"))))
	})

	strictPolicy := func(mapping map[string]string) *ClientPolicy {
		translator, terr := NewPortMapAddressTranslator(mapping)
		gm.Expect(terr).ToNot(gm.HaveOccurred())

		policy := NewClientPolicy()
		policy.UseServicesAlternate = true
		policy.AddressTranslator = translator
		policy.TranslationOnMiss = TranslationMissStrict
		return policy
	}

	gg.It("rejects a seed whose own advertised address is a strict miss", func() {
		cluster := newValidationCluster(strictPolicy(map[string]string{"10.9.9.9:999": "unused.example.com:1"}))
		server.setReply("service-clear-alt", "10.88.0.7:3100")

		validator := &nodeValidator{requireSeedTranslation: true}
		err := validator.validateNode(cluster, server.host())

		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Matches(types.TRANSLATION_MISS)).To(gm.BeTrue())
		gm.Expect(err.Error()).To(gm.ContainSubstring("node FAKE000000000001 advertised address 10.88.0.7:3100"))
	})

	gg.It("keeps a seed with at least one own address that translates under strict", func() {
		serverAddress := server.host()
		cluster := newValidationCluster(strictPolicy(map[string]string{
			"10.88.0.8:3100": serverAddress.Name + ":" + strconv.Itoa(serverAddress.Port),
		}))
		server.setReply("service-clear-alt", "10.88.0.7:3100,10.88.0.8:3100")

		validator := &nodeValidator{requireSeedTranslation: true}
		err := validator.validateNode(cluster, serverAddress)

		gm.Expect(err).ToNot(gm.HaveOccurred())
		gm.Expect(validator.name).To(gm.Equal("FAKE000000000001"))
		gm.Expect(validator.primaryHost.Name).To(gm.Equal(serverAddress.Name))
		gm.Expect(validator.primaryHost.Port).To(gm.Equal(serverAddress.Port))
	})

	gg.It("rejects a loopback seed under strict when its own address has no mapping, with UseServicesAlternate off", func() {
		policy := strictPolicy(map[string]string{"10.9.9.9:999": "unused.example.com:1"})
		policy.UseServicesAlternate = false
		cluster := newValidationCluster(policy)
		server.setReply("service-clear-std", "10.88.0.7:3100")

		validator := &nodeValidator{requireSeedTranslation: true}
		err := validator.validateNode(cluster, server.host())

		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Matches(types.TRANSLATION_MISS)).To(gm.BeTrue())
		gm.Expect(err.Error()).To(gm.ContainSubstring("node FAKE000000000001 advertised address 10.88.0.7:3100"))
	})

	gg.It("keeps a loopback seed under strict when its own address maps, with UseServicesAlternate off", func() {
		seed := server.host()
		policy := strictPolicy(map[string]string{"10.88.0.8:3100": seed.Name + ":" + strconv.Itoa(seed.Port)})
		policy.UseServicesAlternate = false
		cluster := newValidationCluster(policy)
		server.setReply("service-clear-std", "10.88.0.8:3100")

		validator := &nodeValidator{requireSeedTranslation: true}
		err := validator.validateNode(cluster, seed)

		gm.Expect(err).ToNot(gm.HaveOccurred())
		gm.Expect(validator.name).To(gm.Equal("FAKE000000000001"))
		gm.Expect(validator.primaryHost.Name).To(gm.Equal(seed.Name))
		gm.Expect(validator.primaryHost.Port).To(gm.Equal(seed.Port))
	})

	gg.It("returns TRANSLATION_MISS on connect only when no seed is usable", func() {
		usableServer, serr := newFakeInfoServer()
		gm.Expect(serr).ToNot(gm.HaveOccurred())
		defer usableServer.close()
		usableSeed := usableServer.host()
		usableServer.setReply("service-clear-alt", "10.88.0.8:3100")
		usableServer.setReply("replicas", stubReplicas(true))
		usableServer.setReply("peers-clear-alt", "1,3000,[]")
		usableServer.setReply("peers-clear-std", "1,3000,[]")

		missSeed := server.host()
		server.setReply("service-clear-alt", "10.88.0.7:3100")

		policy := strictPolicy(map[string]string{"10.88.0.8:3100": usableSeed.Name + ":" + strconv.Itoa(usableSeed.Port)})
		policy.Timeout = 2 * time.Second

		client, err := NewClientWithPolicyAndHost(policy, missSeed)

		gm.Expect(client).To(gm.BeNil())
		gm.Expect(err).To(gm.HaveOccurred())
		gm.Expect(err.Matches(types.INVALID_NODE_ERROR)).To(gm.BeTrue())
		gm.Expect(err.Matches(types.TRANSLATION_MISS)).To(gm.BeTrue())

		logs := captureWarnLogs()
		client, err = NewClientWithPolicyAndHost(policy, missSeed, usableSeed)

		gm.Expect(err).ToNot(gm.HaveOccurred())
		defer client.Close()
		nodes := client.GetNodes()
		gm.Expect(nodes).To(gm.HaveLen(1))
		gm.Expect(nodes[0].host.Name).To(gm.Equal(usableSeed.Name))
		gm.Expect(nodes[0].host.Port).To(gm.Equal(usableSeed.Port))
		gm.Expect(logs.snapshot()).To(gm.ContainElement(gm.And(gm.HavePrefix("Seed "+missSeed.String()+" failed: "), gm.ContainSubstring("has no mapping for node FAKE000000000001 advertised address 10.88.0.7:3100"))))
	})

	gg.It("replaces a load balancer seed with its translated advertised address", func() {
		serverAddress := server.host()
		translator, terr := NewPortMapAddressTranslator(map[string]string{
			"10.88.0.7:3100": serverAddress.Name + ":" + strconv.Itoa(serverAddress.Port),
		})
		gm.Expect(terr).ToNot(gm.HaveOccurred())

		policy := NewClientPolicy()
		policy.UseServicesAlternate = true
		policy.AddressTranslator = translator
		cluster := newValidationCluster(policy)
		server.setReply("service-clear-alt", "10.88.0.7:3100")

		validator := &nodeValidator{detectLoadBalancer: true}
		err := validator.validateNode(cluster, server.host())

		gm.Expect(err).ToNot(gm.HaveOccurred())
		gm.Expect(validator.primaryHost.Name).To(gm.Equal(serverAddress.Name))
		gm.Expect(validator.primaryHost.Port).To(gm.Equal(serverAddress.Port))
	})

	gg.It("keeps every pooled connection of a load balancer seed replaced by a hostname on the IP it validated", func() {
		serverAddress := server.host()
		advertisedHostname := "localhost"
		translator, terr := NewPortMapAddressTranslator(map[string]string{
			"10.88.0.7:3100": advertisedHostname + ":" + strconv.Itoa(serverAddress.Port),
		})
		gm.Expect(terr).ToNot(gm.HaveOccurred())

		policy := NewClientPolicy()
		policy.UseServicesAlternate = true
		policy.AddressTranslator = translator
		cluster := newValidationCluster(policy)
		server.setReply("service-clear-alt", "10.88.0.7:3100")

		// validateNode turns detection off for a loopback seed, so validate the alias directly.
		validator := &nodeValidator{detectLoadBalancer: true, aliases: []*Host{serverAddress}}
		gm.Expect(validator.validateAlias(cluster, serverAddress)).To(gm.Succeed())

		node := newNode(cluster, validator)
		gm.Expect(node.GetHost().Name).To(gm.Equal(advertisedHostname), "the node should report the advertised hostname")
		gm.Expect(node.GetHost().Port).To(gm.Equal(serverAddress.Port))
		gm.Expect(node.dialHost().Name).To(gm.Equal(serverAddress.Name), "the node should dial the IP it validated, not the hostname")
		gm.Expect(node.dialHost().Port).To(gm.Equal(serverAddress.Port))

		for range 3 {
			conn, err := node.newConnection(true)
			gm.Expect(err).ToNot(gm.HaveOccurred())
			remote := conn.conn.RemoteAddr().(*net.TCPAddr)
			conn.Close()
			gm.Expect(remote.IP.String()).To(gm.Equal(serverAddress.Name), "every connection should dial the validated IP, not the hostname")
			gm.Expect(remote.Port).To(gm.Equal(serverAddress.Port))
		}
		gm.Expect(node.stats.ConnectionsAttempts.Get()).To(gm.Equal(3), "each connection should be one dial attempt")
		gm.Expect(node.stats.ConnectionsFailed.Get()).To(gm.BeZero())
	})
})

// fakeInfoServer is a loopback TCP server speaking the info protocol. Tests
// script its answers per info command without a real cluster.
type fakeInfoServer struct {
	listener net.Listener

	repliesLock sync.Mutex
	replies     map[string]string
}

func newFakeInfoServer() (*fakeInfoServer, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}

	server := &fakeInfoServer{
		listener: listener,
		replies: map[string]string{
			"partition-generation": "1",
			"peers-generation":     "1",
			"build":                "8.1.0.0",
		},
	}
	go server.serve()
	return server, nil
}

func (server *fakeInfoServer) host() *Host {
	address := server.listener.Addr().(*net.TCPAddr)
	return NewHost(address.IP.String(), address.Port)
}

func (server *fakeInfoServer) setReply(command, reply string) {
	server.repliesLock.Lock()
	server.replies[command] = reply
	server.repliesLock.Unlock()
}

func (server *fakeInfoServer) reply(command string) (string, bool) {
	server.repliesLock.Lock()
	defer server.repliesLock.Unlock()
	reply, exists := server.replies[command]
	return reply, exists
}

func (server *fakeInfoServer) close() {
	server.listener.Close()
}

func (server *fakeInfoServer) serve() {
	for {
		conn, err := server.listener.Accept()
		if err != nil {
			return
		}
		go server.serveConnection(conn)
	}
}

func (server *fakeInfoServer) serveConnection(conn net.Conn) {
	defer conn.Close()

	for {
		var header types.MessageHeader
		if err := binary.Read(conn, binary.BigEndian, &header); err != nil {
			return
		}

		body := make([]byte, header.Length())
		if _, err := io.ReadFull(conn, body); err != nil {
			return
		}

		var response bytes.Buffer
		for _, command := range strings.Split(strings.TrimSpace(string(body)), "\n") {
			if command == "" {
				continue
			}
			if reply, exists := server.reply(command); exists {
				response.WriteString(command + "\t" + reply + "\n")
			} else if command == "node" {
				response.WriteString("node\tFAKE000000000001\n")
			}
		}

		message := types.NewMessage(types.MSG_INFO, response.Bytes())
		serialized, err := message.Serialize()
		if err != nil {
			return
		}
		if _, err := conn.Write(serialized); err != nil {
			return
		}
	}
}
