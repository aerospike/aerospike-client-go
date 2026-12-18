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
	"context"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/aerospike/aerospike-client-go/v8/internal/version"
	"github.com/aerospike/aerospike-client-go/v8/logger"
	"github.com/aerospike/aerospike-client-go/v8/types"
)

// Bounds of the delay between connect starts to the addresses of one peer.
const (
	staggerDelay    = 250 * time.Millisecond
	minStaggerDelay = 100 * time.Millisecond
)

type nodesToAddT map[string]*Node

func (nta nodesToAddT) addNodeIfNotExists(ndv *nodeValidator, cluster *Cluster) bool {
	_, exists := nta[ndv.name]
	if !exists {
		// found a new node
		node := cluster.createNode(ndv)
		nta[ndv.name] = node
	}
	return exists
}

// lookupHost resolves a hostname to IP addresses.
var lookupHost = net.LookupHost

// Validates a Database server node
type nodeValidator struct {
	name        string
	aliases     []*Host
	primaryHost *Host
	// connectHost is the IP address the validating connection reached.
	connectHost      *Host
	failoverHostname string

	seedOnlyCluster    bool
	detectLoadBalancer bool
	// requireSeedTranslation rejects a seed none of whose own addresses translate
	// under strict, loopback seeds included.
	requireSeedTranslation bool

	sessionInfo *sessionInfo

	features      int
	serverVersion version.Version
}

func (ndv *nodeValidator) seedNodes(cluster *Cluster, host *Host, nodesToAdd nodesToAddT) Error {
	if err := ndv.setAliases(host); err != nil {
		return err
	}
	ndv.requireSeedTranslation = !ndv.seedOnlyCluster && cluster.translationOnMiss == TranslationMissStrict

	found := false
	var resultErr Error
	for _, alias := range ndv.aliases {
		if resultErr = ndv.validateAlias(cluster, alias); resultErr != nil {
			logger.Logger.Debug("Alias %s failed: %s", alias, resultErr)
			continue
		}

		found = true
		nodesToAdd.addNodeIfNotExists(ndv, cluster)
	}

	if !found {
		return resultErr
	}
	return nil
}

func (ndv *nodeValidator) validateNode(cluster *Cluster, host *Host) Error {
	clientPolicy := cluster.clientPolicy.Load()
	if clusterNodes := cluster.GetNodes(); clientPolicy != nil && clientPolicy.IgnoreOtherSubnetAliases && len(clusterNodes) > 0 {
		masterHostname := clusterNodes[0].host.Name
		ip, ipnet, err := net.ParseCIDR(masterHostname + "/24")
		if err != nil {
			logger.Logger.Error("%s", err.Error())
			return newError(types.NO_AVAILABLE_CONNECTIONS_TO_NODE, "Failed parsing hostname...")
		}

		stop := ip.Mask(ipnet.Mask)
		stop[3] += 255
		if bytes.Compare(net.ParseIP(host.Name).To4(), ip.Mask(ipnet.Mask).To4()) >= 0 && bytes.Compare(net.ParseIP(host.Name).To4(), stop.To4()) >= 0 {
			return newError(types.NO_AVAILABLE_CONNECTIONS_TO_NODE, "Ignored hostname from other subnet...")
		}
	}

	if err := ndv.setAliases(host); err != nil {
		return err
	}

	if len(ndv.aliases) > 1 {
		return ndv.validateAny(cluster, host)
	}

	var resultErr Error
	for _, alias := range ndv.aliases {
		if err := ndv.validateAlias(cluster, alias); err != nil {
			resultErr = chainErrors(err, resultErr)
			logger.Logger.Debug("Aliases %s failed: %s", alias, err)
			continue
		}
		return nil
	}

	return resultErr
}

// validateAny validates the first alias to connect, starting connects in order
// with a stagger delay, until the tend interval ends.
func (ndv *nodeValidator) validateAny(cluster *Cluster, host *Host) Error {
	policy := cluster.clientPolicy.Load()
	deadline := time.Now().Add(policy.TendInterval)
	attempt := staggeredConnect{
		unanswered: cluster.lastValidAddressFirst(ndv.aliases, host),
		delay:      peerStaggerDelay(policy, len(ndv.aliases)),
		deadline:   deadline,
	}

	var validationErr Error
	for alias, socket := attempt.next(); alias != nil; alias, socket = attempt.next() {
		if err := ndv.validateOnSocket(cluster, alias, socket); err != nil {
			logger.Logger.Debug("Aliases %s failed: %s", alias, err)
			if validationErr == nil {
				validationErr = err
			}
			continue
		}
		return nil
	}

	// The first validation failure is the cause when an address connected.
	if validationErr != nil {
		return validationErr
	}
	if len(attempt.unanswered) > 0 || !time.Now().Before(deadline) {
		return chainErrors(newError(types.TIMEOUT, fmt.Sprintf("No connection to %s completed for %d addresses within %s", host, len(ndv.aliases), policy.TendInterval)), attempt.failures)
	}
	return attempt.failures
}

// peerStaggerDelay spaces the connect starts of a peer's addresses.
func peerStaggerDelay(policy *ClientPolicy, addressCount int) time.Duration {
	budget := policy.TendInterval
	if policy.Timeout > 0 {
		budget = min(policy.Timeout/2, policy.TendInterval)
	}
	return min(staggerDelay, max(minStaggerDelay, budget/time.Duration(addressCount)))
}

// staggeredConnect connects to a host's addresses in order, starting the next
// after delay, or at once when one fails, until deadline.
type staggeredConnect struct {
	unanswered []*Host
	delay      time.Duration
	deadline   time.Time
	failures   Error
}

// next returns the first address to connect with its open socket, and drops
// it and the failed ones from unanswered. It returns nil when every connect
// failed or the deadline passed.
func (attempt *staggeredConnect) next() (*Host, net.Conn) {
	ctx, cancel := context.WithDeadline(context.Background(), attempt.deadline)
	defer cancel()

	type result struct {
		index  int
		socket net.Conn
		err    error
	}
	results := make(chan result)
	var dialer net.Dialer
	aliases := attempt.unanswered
	finished := make([]bool, len(aliases))
	started, pending := 0, 0

	defer func() {
		timedOut := ctx.Err() != nil
		unanswered := make([]*Host, 0, len(aliases))
		for index, alias := range aliases {
			if finished[index] {
				continue
			}
			if timedOut && index < started {
				logger.Logger.Debug("Aliases %s failed: connect timed out", alias)
			}
			unanswered = append(unanswered, alias)
		}
		attempt.unanswered = unanswered
	}()

	startNext := time.NewTimer(0)
	defer startNext.Stop()

	for {
		var start <-chan time.Time
		if started < len(aliases) {
			start = startNext.C
		} else if pending == 0 {
			return nil, nil
		}

		select {
		case <-start:
			index := started
			started++
			pending++
			address := net.JoinHostPort(aliases[index].Name, strconv.Itoa(aliases[index].Port))
			go func() {
				socket, err := dialer.DialContext(ctx, "tcp", address)
				select {
				case results <- result{index: index, socket: socket, err: err}:
				case <-ctx.Done():
					if socket != nil {
						socket.Close()
					}
				}
			}()
			startNext.Reset(attempt.delay)
		case r := <-results:
			pending--
			if r.err == nil {
				finished[r.index] = true
				return aliases[r.index], r.socket
			}
			if ctx.Err() != nil {
				return nil, nil
			}
			finished[r.index] = true
			logger.Logger.Debug("Aliases %s failed: %s", aliases[r.index], r.err)
			attempt.failures = chainErrors(errToAerospikeErr(nil, r.err), attempt.failures)
			startNext.Reset(0)
		case <-ctx.Done():
			return nil, nil
		}
	}
}

func (ndv *nodeValidator) setAliases(host *Host) Error {
	ndv.detectLoadBalancer = !ndv.seedOnlyCluster

	// IP addresses do not need a lookup
	ip := net.ParseIP(host.Name)
	if ip != nil {
		// avoid detecting load balancer on localhost
		ndv.detectLoadBalancer = ndv.detectLoadBalancer && !ip.IsLoopback()

		aliases := make([]*Host, 1)
		aliases[0] = NewHost(host.Name, host.Port)
		aliases[0].TLSName = host.TLSName
		ndv.aliases = aliases
	} else {
		ndv.failoverHostname = host.Name
		addresses, err := lookupHost(host.Name)
		if err != nil {
			logger.Logger.Error("Host lookup failed with error: %s", err.Error())
			return errToAerospikeErr(nil, err)
		}
		aliases := make([]*Host, len(addresses))
		for idx, addr := range addresses {
			aliases[idx] = NewHost(addr, host.Port)
			aliases[idx].TLSName = host.TLSName

			// avoid detecting load balancer on localhost
			if ip := net.ParseIP(host.Name); ip != nil && ip.IsLoopback() {
				ndv.detectLoadBalancer = false
			}
		}
		ndv.aliases = aliases
	}
	logger.Logger.Debug("Node Validator has %d nodes and they are: %v", len(ndv.aliases), ndv.aliases)
	return nil
}

func (ndv *nodeValidator) validateAlias(cluster *Cluster, alias *Host) Error {
	clientPolicy := *cluster.clientPolicy.Load()
	clientPolicy.Timeout /= 2
	conn, err := NewConnection(&clientPolicy, alias)
	if err != nil {
		return err
	}
	defer conn.Close()
	return ndv.validateNodeOn(cluster, &clientPolicy, conn, alias)
}

// validateOnSocket validates alias over socket, already connected to it.
func (ndv *nodeValidator) validateOnSocket(cluster *Cluster, alias *Host, socket net.Conn) Error {
	clientPolicy := *cluster.clientPolicy.Load()
	clientPolicy.Timeout /= 2
	conn, err := newConnectionFromSocket(&clientPolicy, alias, socket)
	if err != nil {
		return err
	}
	defer conn.Close()
	return ndv.validateNodeOn(cluster, &clientPolicy, conn, alias)
}

// validateMoveAddress validates alias as the new address of a moved node,
// failing unless the dial, login and info requests all finish within timeout.
func (ndv *nodeValidator) validateMoveAddress(cluster *Cluster, alias *Host, timeout time.Duration) Error {
	clientPolicy := *cluster.clientPolicy.Load()
	clientPolicy.Timeout = timeout
	deadline := time.Now().Add(timeout)
	conn, err := NewConnection(&clientPolicy, alias)
	if err != nil {
		cluster.recordValidationNewConnectionFailure(err)
		return err
	}
	defer conn.Close()

	remaining := time.Until(deadline)
	if remaining <= 0 {
		return newError(types.TIMEOUT, fmt.Sprintf("Validation of %s did not complete within %s", alias, timeout))
	}
	clientPolicy.LoginTimeout = remaining
	if err := conn.SetTimeout(deadline, 0); err != nil {
		return err
	}
	return ndv.validateNodeOn(cluster, &clientPolicy, conn, alias)
}

// validateNodeOn validates the node answering on conn and records it as the node
// to add, pinned to the address conn reached.
func (ndv *nodeValidator) validateNodeOn(cluster *Cluster, clientPolicy *ClientPolicy, conn *Connection, alias *Host) Error {
	dialed := conn.remoteHost(alias)

	if clientPolicy.RequiresAuthentication() {
		// need to authenticate
		acmd := newLoginCommand(conn.dataBuffer)
		err := acmd.login(clientPolicy, conn, cluster.Password())
		if err != nil {
			// auth.failure is auth result codes only; network/TLS during login → open/tls.
			if isConnectionAuthFailure(err) {
				cluster.recordValidationAuthFailure()
			} else {
				cluster.recordValidationNewConnectionFailure(err)
			}
			return err
		}

		ndv.sessionInfo = acmd.sessionInfo()
	}

	// check to make sure we have actually connected
	info, err := conn.RequestInfo("build")
	if err != nil {
		return err
	}

	if _, exists := info["ERROR:80:not authenticated"]; exists {
		return ErrNotAuthenticated.err()
	}

	hasClusterName := len(clientPolicy.ClusterName) > 0

	infoKeys := []string{"node", "partition-generation", "build"}
	if hasClusterName {
		infoKeys = append(infoKeys, "cluster-name")
	}

	addressCommand := clientPolicy.serviceString()
	if (ndv.detectLoadBalancer && !ndv.seedOnlyCluster) || clientPolicy.UseServicesAlternate || ndv.requireSeedTranslation {
		infoKeys = append(infoKeys, addressCommand)
	}

	infoMap, err := conn.RequestInfo(infoKeys...)
	if err != nil {
		return err
	}

	nodeName, exists := infoMap["node"]
	if !exists {
		return newError(types.INVALID_NODE_ERROR, "Invalid node alias:"+alias.String())
	}

	genStr, exists := infoMap["partition-generation"]
	if !exists {
		return newError(types.INVALID_NODE_ERROR, "Invalid partition-generation for node:"+alias.String())
	}

	gen, nerr := strconv.Atoi(genStr)
	if nerr != nil {
		return newError(types.PARSE_ERROR, fmt.Sprintf("Invalid partition-generation for Node %s (%s), value: %s", nodeName, alias.String(), genStr))
	}

	if gen == -1 {
		return newError(types.INVALID_NODE_ERROR, fmt.Sprintf("Node %s (%s) is not yet fully initialized", nodeName, alias.String()))
	}

	if hasClusterName {
		id := infoMap["cluster-name"]

		if len(id) == 0 || id != clientPolicy.ClusterName {
			return newError(types.CLUSTER_NAME_MISMATCH_ERROR, fmt.Sprintf("Node %s (%s) expected cluster name `%s` but received `%s`", nodeName, alias.String(), clientPolicy.ClusterName, id))
		}
	}

	// check if the serverVersion, aka server version, is a valid semantic version.
	// If build does not exist we assume the server is not using semantic versioning.
	// This is done for backward compatibility with older servers
	if serverVersionString, exists := infoMap["build"]; exists {
		if version, err := version.Parse(serverVersionString); err != nil {
			return newCommonError(err, fmt.Sprintf("Node %s %s version is invalid: %s", nodeName, alias.String(), serverVersionString))
		} else {
			ndv.serverVersion = *version
		}
	}

	if featError := ndv.setFeatures(alias); featError != nil {
		return featError
	}

	if clientPolicy.UseServicesAlternate && infoMap[addressCommand] == "" {
		return newAlternateAddressMissing(nodeName, alias)
	}

	// check if the host is a load-balancer
	if peersStr, exists := infoMap[addressCommand]; exists {
		var hostAddress []*Host
		// The seed's own advertised service address is translated too, so a
		// load-balancer seed is replaced with a reachable per-node address.
		sourceList := SourceListStandard
		if clientPolicy.UseServicesAlternate {
			sourceList = SourceListAlternate
		}
		peerParser := peerListParser{
			buf:        []byte("[" + peersStr + "]"),
			cluster:    cluster,
			sourceList: sourceList,
			nodeName:   nodeName,
			tlsName:    alias.TLSName,
		}
		if hostAddress, err = peerParser.readHosts(alias.TLSName); err != nil {
			logger.Logger.Error("Failed to parse `%s` results... err: %s", alias.String(), err.Error())
		}

		if ndv.requireSeedTranslation && len(hostAddress) == 0 && peerParser.translationMiss != nil {
			return peerParser.translationMiss
		}

		if len(hostAddress) > 0 {
			isLoadBalancer := true
		LOAD_BALANCER:
			for _, h := range hostAddress {
				for _, a := range ndv.aliases {
					if h.equals(a) {
						// one of the aliases were the same as an advertised service
						// no need to replace the seed host with the alias
						isLoadBalancer = false
						break LOAD_BALANCER
					}
				}
			}

			if isLoadBalancer && ndv.detectLoadBalancer {
				aliasFound := false

				// take the seed out of the aliases if it is load balancer
				logger.Logger.Info("Host `%s` seems to be a load balancer. It is going to be replace by `%v`", alias.String(), hostAddress[0])
				// try to connect to the aliases, and coose the first one that connects
				for _, h := range hostAddress {
					hconn, err := NewConnection(clientPolicy, h)
					if err != nil {
						cluster.recordValidationNewConnectionFailure(err)
						continue
					}
					defer hconn.Close()

					if clientPolicy.RequiresAuthentication() {
						// need to authenticate
						acmd := newLoginCommand(hconn.dataBuffer)
						err = acmd.login(clientPolicy, hconn, cluster.Password())
						if err != nil {
							if isConnectionAuthFailure(err) {
								cluster.recordValidationAuthFailure()
							} else {
								cluster.recordValidationNewConnectionFailure(err)
							}
							continue
						}

						ndv.sessionInfo = acmd.sessionInfo()
					}

					alias = h
					dialed = hconn.remoteHost(h)
					ndv.aliases = hostAddress
					// The seed hostname names the load balancer, not this node.
					ndv.failoverHostname = ""
					aliasFound = true

					// found one, no need to try the rest
					break
				}

				// Failed to find a valid address to connect. IP Address is probably internal on the cloud
				// because the server access-address is not configured.  Log warning and continue
				// with original seed.
				if !aliasFound {
					logger.Logger.Info("Inaccessible address `%s` as cluster seed. access-address is probably not configured on server.", alias.String())
				}
			}
		}
	}

	ndv.name = nodeName
	ndv.connectHost = dialed
	ndv.primaryHost = alias

	return nil
}

// validatedSocket returns the address the validating connection reached, or
// primaryHost when it is not known.
func (ndv *nodeValidator) validatedSocket() *Host {
	if ndv.connectHost != nil {
		return ndv.connectHost
	}
	return ndv.primaryHost
}

func (ndv *nodeValidator) setFeatures(alias *Host) Error {
	if ndv.serverVersion.IsGreaterOrEqual(version.ServerVersionPScan) {
		ndv.features |= _SUPPORTS_PARTITION_SCAN
	} else {
		// This client requires partition scan support. Partition scans were first
		// supported in server version 4.9. Do not allow any server node into the
		// cluster that is running server version < 4.9.
		if (ndv.features & _SUPPORTS_PARTITION_SCAN) == 0 {
			return newError(types.INVALID_NODE_ERROR, fmt.Sprintf("Node %s (%s) is version < 4.9. This client supports server versions >= 4.9", ndv.name, alias.String()))
		}
	}
	if ndv.serverVersion.IsGreaterOrEqual(version.ServerVersionQueryShow) {
		ndv.features |= _SUPPORTS_QUERY_SHOW
	}
	if ndv.serverVersion.IsGreaterOrEqual(version.ServerVersionPQueryBatchAny) {
		ndv.features |= _SUPPORTS_BATCH_ANY
		ndv.features |= _SUPPORTS_PARTITION_QUERY
	}
	if ndv.serverVersion.IsGreaterOrEqual(version.ServerVersionQueryOpsProjectionExt) {
		ndv.features |= _SUPPORTS_QUERY_OPS_PROJECTION_EXT
	}
	if ndv.serverVersion.IsGreaterOrEqual(version.ServerVersionVector) {
		ndv.features |= _SUPPORTS_VECTOR
		ndv.features |= _SUPPORTS_QUERY_ORDER_BY
	}

	return nil
}

// newAlternateAddressMissing reports a node with no alternate access address
// while UseServicesAlternate is set.
func newAlternateAddressMissing(nodeName string, host *Host) Error {
	node := nodeName
	if host != nil {
		node += " (" + host.String() + ")"
	}
	return newError(types.ALTERNATE_ADDRESS_MISSING, "Node "+node+" has no alternate-access-address and UseServicesAlternate is true. Configure alternate-access-address on the server or set UseServicesAlternate to false")
}
