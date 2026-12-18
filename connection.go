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
	"compress/zlib"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"strconv"
	"sync"
	"time"

	"github.com/aerospike/aerospike-client-go/v8/logger"
	"github.com/aerospike/aerospike-client-go/v8/types"
	"github.com/aerospike/aerospike-client-go/v8/types/histogram"
)

const _BUFF_ADJUST_INTERVAL = 5 * time.Second

// defaultDialTimeout applies when no connect timeout is set.
const defaultDialTimeout = 5 * time.Second

// pooled connections used more recently than this are not probed at checkout
const _PEER_PROBE_MIN_IDLE = 10 * time.Millisecond

var (
	// DefaultBufferSize specifies the initial size of the connection buffer when it is created.
	// If not big enough (as big as the average record), it will be reallocated to size again
	// which will be more expensive.
	DefaultBufferSize = 64 * 1024 // 64 KiB

	// MaxBufferSize protects against allocating massive memory blocks
	// for buffers. Tweak this number if you are returning a lot of
	// large records in your requests.
	MaxBufferSize = 1024 * 1024 * 120 // 120 MiB

	// PoolCutOffBufferSize specifies the largest buffer size that will be pooled. Anything larger will be
	// allocated per request and thrown away afterwards to avoid allocating very big buffers.
	PoolCutOffBufferSize = 1024 * 1024 // 1MiB

	// MinBufferSize specifies the smallest buffer size that would be allocated for connections. Smaller buffer
	// requests will allocate at least this amount of memory. This protects against allocating too many small
	// buffers that would require reallocation and putting pressure on the GC.
	MinBufferSize = 8 * 1024 // 8 KiB
)

// Connection represents a connection with a timeout.
// Connections maintain a buffer to minimize requesting buffers from the pool.
// If a returned record requires a bigger buffer, the connection will borrow a larger
// buffer from the pool and temporarily use it, returning it after the request.
// A histogram keeps track of the sizes of buffers used for the connection, and the median
// value is used to resize the connection buffer on intervals to optimize memory usage and
// minimize GC pressure.
type Connection struct {
	node *Node

	// timeouts
	socketTimeout  time.Duration
	deadline       time.Time
	socketDeadline time.Time // this is not strictly required, but is used in testing

	// duration after which connection is considered idle
	idleTimeout  time.Duration
	idleDeadline time.Time

	// connection object
	conn          net.Conn
	totalReceived int64
	// value of totalReceived once the current response is fully read; 0 if unknown
	expectedReceived int64

	// histogram to adjust the buff size to optimal value over time
	buffHist             *histogram.Log2
	bufferAdjustDeadline time.Time

	// to avoid having a buffer pool and contention
	dataBuffer []byte

	// This is a reference to the original data buffer.
	// After a big buffer is used temporarily, we will use
	// this field to reset the dataBuffer field to the original
	// smaller buffer.
	origDataBuffer []byte

	compressed bool
	inflater   io.ReadCloser
	// inflater may consume more bytes than required.
	// LimitReader is used to avoid that problem.
	limitReader *io.LimitedReader

	closer sync.Once

	// closeReason classifies SHOULD connection.closed.* counters when Close runs
	// under metrics.enabled. Unspecified closes only bump the Tier 0 closed total.
	closeReason connCloseReason

	// finds out at pool checkout if the peer closed the connection
	peerProbe *socketProbe

	// Used to track the last time the connection was used. This is used to determine
	// if the connection is idle/timeout and should be closed.
	salvageConnection bool
}

// connCloseReason selects which connection.closed.* SHOULD counter Close increments.
type connCloseReason uint8

const (
	connCloseNone connCloseReason = iota
	connCloseError
	connCloseIdle
	connClosePoolShrink
	connCloseNodeRemoved
)

// peekOutcome is what a peek at a pooled connection's socket finds.
type peekOutcome uint8

const (
	peekFoundNothing peekOutcome = iota
	peekFoundBytes
	peekFoundClosed
)

// makes sure that the connection is closed eventually, even if it is not consumed
func connectionFinalizer(c *Connection) {
	c.Close()
}

// errToAerospikeErr will convert golang's net and io errors into *AerospikeError
// If the errors is nil, nil be returned. If conn is not nil, its node value
// will be set for the error.
func errToAerospikeErr(conn *Connection, err error) (aerr Error) {
	if err == nil {
		return nil
	}

	if terr, ok := err.(net.Error); ok {
		if terr.Timeout() {
			if conn != nil {
				if conn.node != nil {
					conn.node.stats.ConnectionsTimeoutErrors.IncrementAndGet()
				}
				if errors.Is(terr, os.ErrDeadlineExceeded) {
					conn.salvageConnection = true
				}
			}
			// If the connection is not salvageable, close it.
			aerr = newErrorAndWrap(err, types.TIMEOUT)
		} else {
			aerr = newErrorAndWrap(err, types.NETWORK_ERROR)
		}
	} else {
		aerr = newErrorAndWrap(err, types.NETWORK_ERROR)
	}

	// set node if exists
	if conn != nil {
		aerr.setNode(conn.node)
	}

	return aerr
}

// newConnection creates a connection on the network and returns the pointer
// A minimum timeout of 2 seconds will always be applied.
// If the connection is not established in the specified timeout,
// an error will be returned
func newConnection(address string, timeout time.Duration) (*Connection, Error) {
	// don't wait indefinitely
	if timeout == 0 {
		timeout = defaultDialTimeout
	}

	conn, err := net.DialTimeout("tcp", address, timeout)
	if err != nil {
		logger.Logger.Debug("Connection to address `%s` failed to establish with error: %s", address, err.Error())
		return nil, errToAerospikeErr(nil, err)
	}
	return adoptSocket(conn, timeout)
}

// adoptSocket wraps an established socket in a Connection that owns it.
func adoptSocket(conn net.Conn, timeout time.Duration) (*Connection, Error) {
	newConn := &Connection{dataBuffer: buffPool.Get(DefaultBufferSize)}
	newConn.buffHist = histogram.NewLog2(32)
	newConn.bufferAdjustDeadline = time.Now().Add(_BUFF_ADJUST_INTERVAL)
	newConn.origDataBuffer = newConn.dataBuffer

	runtime.SetFinalizer(newConn, connectionFinalizer)

	newConn.conn = conn
	newConn.peerProbe = newSocketProbe(conn)
	newConn.limitReader = &io.LimitedReader{R: conn, N: 0}

	// set timeout at the last possible moment
	if err := newConn.setTimeout(timeout, timeout); err != nil {
		newConn.Close()
		return nil, err
	}

	return newConn, nil
}

// errTLSHandshakePhase marks network errors that occurred during TLS handshake
// or hostname verification so they can be distinguished from dial/open failures.
var errTLSHandshakePhase = errors.New("aerospike: tls handshake failure")

func isTLSHandshakeFailure(err Error) bool {
	return err != nil && errors.Is(err, errTLSHandshakePhase)
}

func newTLSHandshakeNetworkError(err error) Error {
	ne := newError(types.NETWORK_ERROR)
	ne.wrap(fmt.Errorf("%w: %w", errTLSHandshakePhase, err))
	return ne
}

// NewConnection creates a TLS connection on the network and returns the pointer.
// A minimum timeout of 2 seconds will always be applied.
// If the connection is not established in the specified timeout,
// an error will be returned
func NewConnection(policy *ClientPolicy, host *Host) (*Connection, Error) {
	address := net.JoinHostPort(host.Name, strconv.Itoa(host.Port))
	conn, err := newConnection(address, policy.Timeout)
	if err != nil {
		return nil, err
	}
	return startTLS(conn, policy, host, address)
}

// newConnectionFromSocket sets up a connection over a socket already connected to host,
// with the same timeout and TLS as NewConnection.
func newConnectionFromSocket(policy *ClientPolicy, host *Host, socket net.Conn) (*Connection, Error) {
	timeout := policy.Timeout
	if timeout == 0 {
		timeout = defaultDialTimeout
	}
	conn, err := adoptSocket(socket, timeout)
	if err != nil {
		return nil, err
	}
	return startTLS(conn, policy, host, socket.RemoteAddr().String())
}

// startTLS performs the TLS handshake on conn when the policy asks for it.
func startTLS(conn *Connection, policy *ClientPolicy, host *Host, address string) (*Connection, Error) {
	if policy.TlsConfig == nil {
		return conn, nil
	}

	// Use version dependent clone function to clone the config
	tlsConfig := policy.TlsConfig.Clone()
	tlsConfig.ServerName = host.TLSName

	sconn := tls.Client(conn.conn, tlsConfig)
	if err := sconn.Handshake(); err != nil {
		nerr := newTLSHandshakeNetworkError(err)
		if cerr := sconn.Close(); cerr != nil {
			logger.Logger.Debug("Closing connection after handshake error failed: %s", cerr.Error())
			nerr = chainErrors(newWrapNetworkError(cerr), nerr)
		}
		return nil, nerr
	}

	if host.TLSName != "" && !tlsConfig.InsecureSkipVerify {
		if err := sconn.VerifyHostname(host.TLSName); err != nil {
			nerr := newTLSHandshakeNetworkError(err)
			if cerr := sconn.Close(); cerr != nil {
				logger.Logger.Debug("Closing connection after VerifyHostName error failed: %s", cerr.Error())
				nerr = chainErrors(newWrapNetworkError(cerr), nerr)
			}
			logger.Logger.Error("Connection to address `%s` failed to establish with error: %s", address, err.Error())
			return nil, nerr
		}
	}

	conn.conn = sconn
	return conn, nil
}

// remoteHost returns the IP address and port the connection is connected to, keeping host's TLS name.
func (ctn *Connection) remoteHost(host *Host) *Host {
	remote, ok := ctn.conn.RemoteAddr().(*net.TCPAddr)
	if !ok {
		return host
	}
	address := remote.IP.String()
	if remote.Zone != "" {
		address += "%" + remote.Zone
	}
	remoteHost := NewHost(address, remote.Port)
	remoteHost.TLSName = host.TLSName
	return remoteHost
}

// Write writes the slice to the connection buffer.
func (ctn *Connection) Write(buf []byte) (total int, aerr Error) {
	var err error

	// make sure all bytes are written
	// Don't worry about the loop, timeout has been set elsewhere
	if err = ctn.updateDeadline(); err == nil {
		if total, err = ctn.conn.Write(buf); err == nil {
			return total, nil
		}

		// If all bytes are written, ignore any potential error
		// The error will bubble up on the next network io if it matters.
		if total == len(buf) {
			return total, nil
		}
	}

	aerr = chainErrors(errToAerospikeErr(ctn, err), aerr)

	if ctn.node != nil {
		ctn.node.incrErrorCount()
		ctn.node.stats.ConnectionsFailed.IncrementAndGet()
	}

	return total, aerr
}

// Read reads from connection buffer to the provided slice.
func (ctn *Connection) Read(buf []byte, length int) (total int, aerr Error) {
	var err error

	// if all bytes are not read, retry until successful
	// Don't worry about the loop; we've already set the timeout elsewhere
	for total < length {
		var r int
		if err = ctn.updateDeadline(); err != nil {
			break
		}

		if !ctn.compressed {
			r, err = ctn.conn.Read(buf[total:length])
			ctn.totalReceived += int64(r)
		} else {
			r, err = ctn.inflater.Read(buf[total:length])
			ctn.totalReceived += int64(length - total)
			if err == io.EOF && total+r == length {
				ctn.compressed = false
				err = ctn.inflater.Close()
			}
		}
		total += r
		if err != nil {
			break
		}
	}

	if total == length {
		// If all required bytes are read, ignore any potential error.
		// The error will bubble up on the next network io if it matters.
		return total, nil
	}

	aerr = chainErrors(errToAerospikeErr(ctn, err), aerr)

	if ctn.node != nil {
		ctn.node.incrErrorCount()
		ctn.node.stats.ConnectionsFailed.IncrementAndGet()
	}

	// the line should happen before .Close()
	if !ctn.salvageConnection {
		ctn.closeOnError()
	}

	return total, aerr
}

// IsConnected returns true if the connection is not closed yet.
func (ctn *Connection) IsConnected() bool {
	return ctn.conn != nil
}

// usedWithin returns true if the connection was refreshed less than d ago.
func (ctn *Connection) usedWithin(d time.Duration) bool {
	return time.Now().Before(ctn.idleDeadline.Add(d - ctn.idleTimeout))
}

// closedByPeer returns true if the peer closed or reset the connection.
// Unread bytes on a plain connection also count as closed.
func (ctn *Connection) closedByPeer() bool {
	switch ctn.peerProbe.peek() {
	case peekFoundNothing:
		return false
	case peekFoundBytes:
		// TLS records can arrive while the connection is idle
		_, overTLS := ctn.conn.(*tls.Conn)
		return !overTLS
	}
	return true
}

// updateDeadline sets connection timeout for both read and write operations.
// this function is called before each read and write operation. If deadline has passed,
// the function will return a TIMEOUT error.
func (ctn *Connection) updateDeadline() Error {
	now := time.Now()
	ctn.socketDeadline = now.Add(_DEFAULT_TIMEOUT)
	if ctn.deadline.IsZero() {
		if ctn.socketTimeout > 0 {
			ctn.socketDeadline = now.Add(ctn.socketTimeout)
		}
	} else {
		if !ctn.deadline.IsZero() && now.After(ctn.deadline) {
			return newError(types.TIMEOUT)
		}
		if ctn.socketTimeout <= 0 {
			ctn.socketDeadline = ctn.deadline
		} else {
			tDeadline := now.Add(ctn.socketTimeout)
			if tDeadline.After(ctn.deadline) {
				ctn.socketDeadline = ctn.deadline
			} else {
				ctn.socketDeadline = tDeadline
			}
		}

		// Floor to a millisecond to avoid too-short OS timers, but never extend
		// past the total deadline (that previously let sub-ms TotalTimeout budgets
		// race through on localhost).
		if ctn.socketDeadline.Sub(now) < time.Millisecond {
			floored := now.Add(time.Millisecond)
			if !floored.After(ctn.deadline) {
				ctn.socketDeadline = floored
			}
		}
	}

	if err := ctn.conn.SetDeadline(ctn.socketDeadline); err != nil {
		if ctn.node != nil {
			ctn.node.stats.ConnectionsFailed.IncrementAndGet()
		}
		return errToAerospikeErr(ctn, err)
	}

	return nil
}

// SetTimeout sets connection timeout for both read and write operations.
func (ctn *Connection) setTimeout(totalTimeout, socketTimeout time.Duration) Error {
	var deadline time.Time
	if totalTimeout > 0 {
		deadline = time.Now().Add(totalTimeout)
	}
	return ctn.SetTimeout(deadline, socketTimeout)
}

// SetTimeout sets connection timeout for both read and write operations.
func (ctn *Connection) SetTimeout(deadline time.Time, socketTimeout time.Duration) Error {
	now := time.Now()
	ctn.socketTimeout = _DEFAULT_TIMEOUT
	ctn.deadline = time.Time{}

	if socketTimeout > 0 {
		ctn.socketTimeout = socketTimeout
	}

	// keep the deadline.IsZero() == true if totalTimeout is not set
	if !deadline.IsZero() {
		ctn.deadline = deadline
		if socketTimeout <= 0 {
			ctn.socketTimeout = deadline.Sub(now)
		}
	}
	return nil
}

// Close closes the connection. ConnectionsClosed always increments for
// Client.Stats(); close-reason counters require metrics.enabled.
func (ctn *Connection) Close() {
	if ctn == nil {
		return
	}
	ctn.closer.Do(func() {
		if ctn.conn != nil {
			// deregister
			if ctn.node != nil {
				ctn.node.connectionCount.DecrementAndGet()
				ctn.node.stats.ConnectionsClosed.IncrementAndGet()
				if ctn.node.metricsEnabled() {
					switch ctn.closeReason {
					case connCloseError:
						ctn.node.stats.ConnectionsClosedError.IncrementAndGet()
					case connCloseIdle:
						ctn.node.stats.ConnectionsIdleDropped.IncrementAndGet()
					case connClosePoolShrink:
						ctn.node.stats.ConnectionsPoolOverflow.IncrementAndGet()
					case connCloseNodeRemoved:
						ctn.node.stats.ConnectionsClosedNodeRemoved.IncrementAndGet()
					}
				}
			}

			if err := ctn.conn.Close(); err != nil {
				logger.Logger.Warn("%s", err.Error())
			}
			ctn.conn = nil

			// put the data buffer back in the pool in case it gets used again
			buffPool.Put(ctn.dataBuffer)

			ctn.dataBuffer = nil
			ctn.origDataBuffer = nil
			ctn.node = nil
		}
	})
}

func (ctn *Connection) setCloseReason(r connCloseReason) {
	if ctn != nil && ctn.closeReason == connCloseNone {
		ctn.closeReason = r
	}
}

// closeOnError closes the connection and counts connection.closed.error when metrics are on.
func (ctn *Connection) closeOnError() {
	if ctn == nil {
		return
	}
	ctn.setCloseReason(connCloseError)
	ctn.Close()
}

// closeIdle closes an idle pooled connection (connection.closed.idle).
func (ctn *Connection) closeIdle() {
	if ctn == nil {
		return
	}
	ctn.setCloseReason(connCloseIdle)
	ctn.Close()
}

// closePoolShrink closes a connection rejected because the pool is full
// (connection.closed.pool_shrink).
func (ctn *Connection) closePoolShrink() {
	if ctn == nil {
		return
	}
	ctn.setCloseReason(connClosePoolShrink)
	ctn.Close()
}

// closeNodeRemoved closes a connection because its node left the cluster
// (connection.closed.node_removed).
func (ctn *Connection) closeNodeRemoved() {
	if ctn == nil {
		return
	}
	ctn.setCloseReason(connCloseNodeRemoved)
	ctn.Close()
}

// Login will send authentication information to the server.
func (ctn *Connection) login(policy *ClientPolicy, hashedPassword []byte, sessionInfo *sessionInfo) Error {
	// need to authenticate
	if policy.RequiresAuthentication() {
		var err Error
		command := newLoginCommand(ctn.dataBuffer)

		if !sessionInfo.isValid() {
			err = command.login(policy, ctn, hashedPassword)
		} else {
			err = command.authenticateViaToken(policy, ctn, sessionInfo.token)
			if err != nil && err.Matches(types.INVALID_CREDENTIAL, types.EXPIRED_SESSION) {
				// invalidate the token
				if ctn.node != nil {
					ctn.node.resetSessionInfo()
				}

				// retry via user/pass, or the certificate for PKI
				command = newLoginCommand(ctn.dataBuffer)
				err = command.login(policy, ctn, hashedPassword)
			}
		}

		if err != nil {
			if ctn.node != nil {
				ctn.node.stats.ConnectionsFailed.IncrementAndGet()
			}
			// Socket not authenticated. Do not put back into pool.
			ctn.closeOnError()
			return err
		}

		si := command.sessionInfo()
		if ctn.node != nil && si.isValid() {
			ctn.node.sessionInfo.Set(si)
		}
	}

	return nil
}

// Login will send authentication information to the server.
// This function is provided for using the connection in conjunction with external libraries.
// For AuthModeInternal, the password will be hashed every time, which is a slow operation.
func (ctn *Connection) Login(policy *ClientPolicy) Error {
	if !policy.RequiresAuthentication() {
		return nil
	}

	hashedPassword, err := loginCredential(policy)
	if err != nil {
		return err
	}

	return ctn.login(policy, hashedPassword, nil)
}

// RequestInfo gets info values by name from the specified connection.
// Timeout should already be set on the connection.
func (ctn *Connection) RequestInfo(names ...string) (map[string]string, Error) {
	info, err := newInfo(ctn, names...)
	if err != nil {
		return nil, err
	}

	return info.parseMultiResponse()
}

// setIdleTimeout sets the idle timeout for the connection.
func (ctn *Connection) setIdleTimeout(timeout time.Duration) {
	ctn.idleTimeout = timeout
}

// isIdle returns true if the connection has reached the idle deadline.
func (ctn *Connection) isIdle() bool {
	return ctn.idleTimeout > 0 && time.Now().After(ctn.idleDeadline)
}

func selectWithinRange[T int | uint | int64 | uint64](min, val, max T) T {
	if val < min {
		return min
	} else if val > max {
		return max
	}
	return val
}

// willBeIdleIn returns true if the connection will be idle before the next interval
func (ctn *Connection) willBeIdleIn(tendInterval time.Duration) bool {
	return ctn.idleTimeout > 0 && time.Now().Add(tendInterval).After(ctn.idleDeadline)
}

// refresh extends the idle deadline of the connection.
func (ctn *Connection) refresh() {
	ctn.salvageConnection = false
	ctn.totalReceived = 0
	ctn.expectedReceived = 0
	now := time.Now()
	ctn.idleDeadline = now.Add(ctn.idleTimeout)
	if ctn.inflater != nil {
		ctn.inflater.Close()
	}
	ctn.compressed = false
	ctn.inflater = nil
	ctn.dataBuffer = ctn.origDataBuffer

	// adjust buffer size
	if now.After(ctn.bufferAdjustDeadline) {
		ctn.bufferAdjustDeadline = now.Add(_BUFF_ADJUST_INTERVAL)
		newBuffSize := selectWithinRange(MinBufferSize, int(ctn.buffHist.Median()), PoolCutOffBufferSize)
		ctn.buffHist.Reset()
		// Do not go lower than 1K and larger than max allowed buffer size
		if newBuffSize != len(ctn.dataBuffer) {
			ctn.origDataBuffer = nil
			// put the current buffer back in the pool
			buffPool.Put(ctn.dataBuffer)

			// Get a new one from the pool
			ctn.dataBuffer = buffPool.Get(int(newBuffSize))
			ctn.origDataBuffer = ctn.dataBuffer
		}
	}
}

// initInflater sets up the zlib inflater to read compressed data from the connection
func (ctn *Connection) initInflater(enabled bool, length int) Error {
	ctn.compressed = enabled
	ctn.inflater = nil
	if ctn.compressed {
		ctn.limitReader.N = int64(length)
		r, err := zlib.NewReader(ctn.limitReader)
		if err != nil {
			return newCommonError(err)
		}
		ctn.inflater = r
	}
	return nil
}

// KeepConnection decides if a connection should be kept
// based on the error type.
func KeepConnection(err Error) bool {
	// Do not keep connection on client errors.
	if err.resultCode() < 0 {
		return false
	}

	return !err.Matches(types.QUERY_TERMINATED,
		types.SCAN_ABORT,
		types.QUERY_ABORTED,
		types.TIMEOUT)
}
