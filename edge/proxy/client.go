// Package proxy handles client connections and proxies them to backend servers.
//
// # Architecture Overview
//
// The proxy is the client-facing component of the Lark system. It:
//   - Terminates TLS and handles WebSocket/WebTransport/HTTP connections
//   - Parses client protocol messages (Lark native or Firebase-compatible)
//   - Routes clients to appropriate backend servers
//   - Multiplexes many client connections over fewer backend connections
//
// # Client Lifecycle
//
// 1. Connection: Client connects via WebSocket, WebTransport, REST, SSE, or Long Polling
// 2. Transport: Connection is wrapped in a ClientTransport interface
// 3. ClientConn: Created to manage state, routing, and message flow
// 4. Routing: First message identifies project/database; proxy looks up backend
// 5. Forwarding: Messages flow bidirectionally between client and backend
// 6. Closure: On disconnect, client is unregistered and backend notified
//
// # State Machine
//
//	CONNECTED ──[join/path msg]──→ ROUTING ──[backend assigned]──→ FORWARDING
//	     │                            │                                │
//	     └──[error]──→ CLOSING ←──────┴────────────────────────────────┘
//
// StateConnected: Just connected, waiting for first message with routing info
// StateRouting: Looking up backend, buffering incoming messages
// StateForwarding: Actively relaying messages to/from backend
// StateClosing: Shutting down, cleaning up resources
//
// # Protocol Support
//
// The proxy supports two client protocols:
//
// Lark Protocol (ProtocolLark):
//   - Modern JSON-based protocol
//   - Messages have "o" (operation) field: j (join), a (auth), d (data), etc.
//   - Used by Lark SDK
//
// Firebase Protocol (ProtocolFirebase):
//   - Firebase RTDB compatible protocol
//   - Nested message structure: {"t":"d","d":{"r":1,"a":"p","b":{...}}}
//   - Used by Firebase SDK for compatibility
//
// # Transport Abstraction
//
// All transports implement ClientTransport interface:
//   - WebSocketTransport: Standard WebSocket connections
//   - WebTransportTransport: QUIC-based WebTransport (with datagrams)
//   - LongPollTransport: Firebase-compatible long polling
//   - RESTTransport: Request-response for REST API
//   - SSETransport: Server-sent events for streaming
//
// # Message Flow
//
// Client → Backend:
//  1. Transport calls client.OnMessage(data)
//  2. Client parses protocol, extracts routing info if needed
//  3. Message forwarded via backend.SendMessage()
//
// Backend → Client:
//  1. Backend calls client.Deliver(data)
//  2. Message queued in client's outbox channel (non-blocking)
//  3. writeLoop sends to transport
//
// # Concurrency Model
//
// Each ClientConn has:
//   - One read goroutine (transport-specific, calls OnMessage)
//   - One write goroutine (writeLoop, drains outbox)
//   - Potentially async routing/auth goroutines
//
// The outbox is bounded by bytes (CLIENT_OUTBOX_MAX_BYTES). It exists because
// the backend read loop serves every client on that backend connection and must
// never block on one slow socket. A client whose queue exceeds the cap is
// dropped with a WARN log naming the reason; it is expected to reconnect.
//
// # Authentication
//
// Auth tokens can arrive before or after routing completes:
//   - Token extracted from protocol messages
//   - Validated via auth.MultiValidator
//   - Claims forwarded to backend in AUTH message
//   - Backend enforces security rules using these claims
package proxy

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/bytedance/sonic"

	"github.com/lark-sh/lark/edge/auth"
	"github.com/lark-sh/lark/edge/backend"
	"github.com/lark-sh/lark/edge/db"
	"github.com/lark-sh/lark/edge/logger"
	"github.com/lark-sh/lark/edge/rules"
)

// ClientState represents the connection state
type ClientState int

const (
	StateConnected  ClientState = iota // Just connected, waiting for routing info
	StateRouting                       // Looking up backend
	StateForwarding                    // Relay mode
	StateClosing                       // Shutting down
)

// Protocol type
type Protocol int

const (
	ProtocolLark     Protocol = iota // Modern Lark client
	ProtocolFirebase                 // Legacy Firebase client
)

// outboxMessage is a message queued for sending to the client
type outboxMessage struct {
	data     []byte
	reliable bool
}

// outboxMsgOverhead is charged against the byte cap on top of each payload so
// a flood of tiny messages is still accounted for (struct, slice header, and
// queue slot are roughly this much on the heap).
const outboxMsgOverhead = 64

// Defaults used when a ClientConn has no server (tests). Production values
// come from config: CLIENT_OUTBOX_MAX_BYTES, CLIENT_OUTBOX_WARN_BYTES,
// CLIENT_PREROUTING_MAX_BYTES, CLIENT_WRITE_DEADLINE,
// CLIENT_WRITE_MIN_BYTES_PER_SEC.
const (
	defaultClientOutboxMaxBytes      int64 = 256 * 1024 * 1024
	defaultClientOutboxWarnBytes     int64 = 64 * 1024 * 1024
	defaultClientPreroutingMaxBytes  int64 = 64 * 1024 * 1024
	defaultClientWriteDeadline             = 10 * time.Second
	defaultClientWriteMinBytesPerSec int64 = 64 * 1024
)

// ClientConn represents a client connection being proxied
type ClientConn struct {
	id       uint32
	server   *Server
	protocol Protocol
	state    atomic.Int32 // ClientState

	// Transport-specific connection
	transport ClientTransport

	// Outbox for messages to send to client. A byte-bounded queue rather
	// than a fixed channel: memory scales with what is actually queued, and
	// the cap measures what matters for a slow client (bytes held for it),
	// not a message count. Bytes are released when a message is dequeued
	// for writing, so at most one in-flight message is uncounted.
	outboxMu     sync.Mutex
	outboxQ      []*outboxMessage
	outboxHead   int           // index of the next message to send in outboxQ
	outboxBytes  int64         // bytes currently queued (payload + overhead)
	outboxPeak   int64         // high-water mark of outboxBytes for this connection
	outboxWarned bool          // WARN logged for approaching the cap; reset once drained below half the warn line
	outboxClosed bool          // set by Close under outboxMu; Deliver refuses afterwards so the edge-wide total stays exact
	outboxSignal chan struct{} // capacity 1; wakes writeLoop when a message is queued
	done         chan struct{}

	// Project config (fetched at connection time, needed for auth and JoinAck)
	projectID     string
	projectConfig *db.Project   // Fetched project config
	projectReady  chan struct{} // Closed when projectConfig is ready
	projectErr    error         // Error from fetching project config

	// Connection info (for metadata in CONNECT)
	hostname string // Original request hostname (for Firebase)

	// Routing info (set after routing complete)
	databaseID string
	backend    atomic.Pointer[backend.Backend] // nil until CONNECT is sent; set under closeMu

	// Validated auth info
	authInfo *auth.Info

	// Async auth handler state. The read loop queues auth messages for the
	// handleAuthMessages goroutine, and startRouting waits on it, so these are
	// touched from several goroutines.
	authMu         sync.Mutex
	authQueue      [][]byte      // Auth messages still to handle, oldest first
	authAnswered   string        // Request ID of the last auth answered before routing (to answer each once)
	authProcessing bool          // True while a handleAuthMessages goroutine is running
	authDone       chan struct{} // Closed when that goroutine has handled everything queued

	// Lark protocol state
	joinRequestID string // Request ID from join message (to send JoinAck)
	connectionID  string // Kept across reconnects, for write deduplication

	// Message buffer (before routing is complete)
	bufferMu    sync.Mutex
	buffer      [][]byte
	bufferBytes int64 // Size of what is in buffer (payload + overhead)
	routingFrom int   // How many buffered messages were looked at before routing started

	// A Firebase message being reassembled before routing: the frames still to
	// come, those received and their total size. Read goroutine only.
	fbFramesLeft int
	fbFrames     [][]byte
	fbFrameBytes int

	// Firebase state
	firebaseState *FirebaseState

	// Shutdown
	closeMu sync.Mutex
	closed  bool
}

// ClientTransport is the interface for transport-specific operations
type ClientTransport interface {
	// Send sends a message to the client
	Send(data []byte, reliable bool) error
	// Close closes the connection. It must not wait for a Send in progress:
	// the backend read loop, which serves every client, closes ones that have
	// stopped taking bytes.
	Close() error
	// TransportType returns the transport protocol type (for wire protocol)
	TransportType() byte
}

// FirebaseState tracks Firebase protocol state
type FirebaseState struct {
	SessionID     string
	AuthToken     string
	Authenticated bool
}

// SwapTransport replaces the client's transport with a new one.
// Used for LP→WS upgrade where the same client switches transports.
// The old transport is closed, and the new transport takes over.
func (c *ClientConn) SwapTransport(newTransport ClientTransport) {
	c.closeMu.Lock()
	defer c.closeMu.Unlock()

	// Close old transport (but don't close the client)
	if c.transport != nil {
		c.transport.Close()
	}

	// Swap to new transport
	c.transport = newTransport
}

// Limits on a connection ID a client sends back. IDs have been 20 or 22
// characters; the rest is room to change the format.
const (
	minConnectionIDLen = 20
	maxConnectionIDLen = 64
)

// generateConnectionID creates a connection ID for write deduplication. It is
// random because a client that knows another's ID could make the server treat
// that client's writes as already applied.
func generateConnectionID() string {
	var id [16]byte
	rand.Read(id[:]) // Never returns an error; it crashes the program instead.
	return base64.RawURLEncoding.EncodeToString(id[:])
}

// resumeConnectionID returns the ID for a client that joins with previousID,
// the ID it was given last time. A client keeps one ID for as long as it
// reconnects, so the server recognizes a write it retries, however many
// attempts it took to get back. Returns a new ID if previousID isn't valid.
func resumeConnectionID(previousID string) string {
	if len(previousID) < minConnectionIDLen || len(previousID) > maxConnectionIDLen {
		return generateConnectionID()
	}
	for _, r := range previousID {
		if (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '-' && r != '_' {
			return generateConnectionID()
		}
	}
	return previousID
}

// newClientConn creates a new client connection
func newClientConn(server *Server, id uint32, transport ClientTransport, protocol Protocol) *ClientConn {
	c := &ClientConn{
		id:           id,
		server:       server,
		transport:    transport,
		protocol:     protocol,
		outboxSignal: make(chan struct{}, 1),
		done:         make(chan struct{}),
		projectReady: make(chan struct{}),
	}
	c.state.Store(int32(StateConnected))

	if protocol == ProtocolFirebase {
		c.firebaseState = &FirebaseState{}
	}

	protoName := "Lark"
	if protocol == ProtocolFirebase {
		protoName = "Firebase"
	}
	logger.Debug("Client connected", "client_id", id, "protocol", protoName)

	return c
}

// fetchProjectConfig fetches the project config from the database asynchronously.
// Should be called as soon as project ID is known.
func (c *ClientConn) fetchProjectConfig() {
	go func() {
		defer close(c.projectReady)

		if c.server == nil {
			c.projectErr = errors.New("no server")
			return
		}

		project, err := c.server.GetProjectCached(c.server.ctx, c.projectID)
		if err != nil {
			c.projectErr = err
			return
		}
		c.projectConfig = project
	}()
}

// waitForProjectConfig blocks until project config is ready or returns error
func (c *ClientConn) waitForProjectConfig() (*db.Project, error) {
	<-c.projectReady
	return c.projectConfig, c.projectErr
}

// Start starts the client's write goroutine
func (c *ClientConn) Start() {
	go c.writeLoop()
}

// ID returns the client ID
func (c *ClientConn) ID() uint32 {
	return c.id
}

// State returns the current state
func (c *ClientConn) State() ClientState {
	return ClientState(c.state.Load())
}

// SetState sets the state. StateClosing is final: once a client is closing,
// later calls do nothing.
func (c *ClientConn) SetState(state ClientState) {
	for {
		current := c.state.Load()
		if ClientState(current) == StateClosing || c.state.CompareAndSwap(current, int32(state)) {
			return
		}
	}
}

// serverID returns the ID of the server this client is connected to, or ""
// if it isn't connected to one.
func (c *ClientConn) serverID() string {
	if be := c.backend.Load(); be != nil {
		return be.ServerID
	}
	return ""
}

// outboxLimits returns the byte cap and the WARN threshold for this client.
func (c *ClientConn) outboxLimits() (maxBytes, warnBytes int64) {
	if c.server != nil && c.server.config != nil {
		return c.server.config.ClientOutboxMaxBytes, c.server.config.ClientOutboxWarnBytes
	}
	return defaultClientOutboxMaxBytes, defaultClientOutboxWarnBytes
}

// WriteDeadline returns how long a single write of payloadLen bytes to this
// client may take before the client is considered dead: a base deadline plus
// the time the payload would take at the minimum acceptable drain rate. A
// 16KB Firebase frame gets the base; a 16MB native frame at the default
// 64KB/s floor gets over four minutes. The rule this encodes is "the client
// has stopped taking bytes", never "the client is slow".
func (c *ClientConn) WriteDeadline(payloadLen int) time.Duration {
	base, minRate := defaultClientWriteDeadline, defaultClientWriteMinBytesPerSec
	if c.server != nil && c.server.config != nil {
		base, minRate = c.server.config.ClientWriteDeadline, c.server.config.ClientWriteMinBytesPerSec
	}
	if minRate <= 0 || payloadLen <= 0 {
		return base
	}
	return base + time.Duration(int64(payloadLen)*int64(time.Second)/minRate)
}

// OutboxBytes returns the bytes currently queued for this client and the
// connection's high-water mark.
func (c *ClientConn) OutboxBytes() (queued, peak int64) {
	c.outboxMu.Lock()
	defer c.outboxMu.Unlock()
	return c.outboxBytes, c.outboxPeak
}

// popOutbox dequeues the next message and releases its bytes from the cap.
// Returns nil when the queue is empty.
func (c *ClientConn) popOutbox() *outboxMessage {
	c.outboxMu.Lock()
	defer c.outboxMu.Unlock()

	if c.outboxHead >= len(c.outboxQ) {
		return nil
	}
	msg := c.outboxQ[c.outboxHead]
	c.outboxQ[c.outboxHead] = nil
	c.outboxHead++

	size := int64(len(msg.data)) + outboxMsgOverhead
	c.outboxBytes -= size
	if c.server != nil {
		c.server.outboxBytesTotal.Add(-size)
	}
	if _, warnBytes := c.outboxLimits(); c.outboxWarned && c.outboxBytes < warnBytes/2 {
		c.outboxWarned = false // re-arm so a second climb warns again
	}

	// Compact: reset when fully drained, or slide down once the dead prefix
	// dominates so a long-lived slow client doesn't pin a huge backing array.
	if c.outboxHead == len(c.outboxQ) {
		c.outboxQ = c.outboxQ[:0]
		c.outboxHead = 0
	} else if c.outboxHead >= 1024 && c.outboxHead*2 >= len(c.outboxQ) {
		n := copy(c.outboxQ, c.outboxQ[c.outboxHead:])
		for i := n; i < len(c.outboxQ); i++ {
			c.outboxQ[i] = nil
		}
		c.outboxQ = c.outboxQ[:n]
		c.outboxHead = 0
	}
	return msg
}

// writeLoop drains the outbox and sends to transport
func (c *ClientConn) writeLoop() {
	for {
		select {
		case <-c.done:
			return
		default:
		}

		msg := c.popOutbox()
		if msg == nil {
			select {
			case <-c.outboxSignal:
				continue
			case <-c.done:
				return
			}
		}

		// Every frame to a Firebase client is a WebSocket text message and
		// must be valid UTF-8 on its own; a browser fails the whole socket
		// (close 1007) on one that is not, with nothing in our logs. Catch
		// it here, say exactly which bytes were bad, and drop the client
		// ourselves so the failure is attributed and visible.
		if c.protocol == ProtocolFirebase && !utf8.Valid(msg.data) {
			c.Kick("invalid utf-8 frame", "frame_bytes", len(msg.data), "context", invalidUTF8Context(msg.data))
			return
		}

		if err := c.transport.Send(msg.data, msg.reliable); err != nil {
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				// The write deadline already allows for a slow drain, so a
				// timeout means the client stopped taking bytes entirely.
				c.Kick("write deadline exceeded", "error", err, "message_bytes", len(msg.data))
			} else {
				// Client went away (broken pipe, reset). Ordinary churn.
				logger.Debug("Client write failed", "client_id", c.id, "error", err)
				c.Close()
			}
			return
		}
	}
}

// Deliver delivers a message to the client's outbox (non-blocking).
// Returns false if queuing it would exceed the client's byte cap; the caller
// is expected to Kick the client, since nothing can be dropped silently
// without breaking the client's view of the data.
func (c *ClientConn) Deliver(data []byte, reliable bool) bool {
	size := int64(len(data)) + outboxMsgOverhead
	maxBytes, warnBytes := c.outboxLimits()

	c.outboxMu.Lock()
	if c.outboxClosed || c.outboxBytes+size > maxBytes {
		c.outboxMu.Unlock()
		return false
	}
	c.outboxQ = append(c.outboxQ, &outboxMessage{data: data, reliable: reliable})
	c.outboxBytes += size
	if c.outboxBytes > c.outboxPeak {
		c.outboxPeak = c.outboxBytes
	}
	queued := c.outboxBytes
	queuedMsgs := len(c.outboxQ) - c.outboxHead
	warn := false
	if !c.outboxWarned && queued >= warnBytes {
		c.outboxWarned = true
		warn = true
	}
	c.outboxMu.Unlock()

	if c.server != nil {
		c.server.outboxBytesTotal.Add(size)
	}

	if warn {
		logger.Warn("Client outbox approaching limit",
			"client_id", c.id,
			"protocol", c.protocolName(),
			"project", c.projectID,
			"database", c.databaseID,
			"outbox_bytes", queued,
			"outbox_messages", queuedMsgs,
			"warn_bytes", warnBytes,
			"max_bytes", maxBytes,
		)
	}

	select {
	case c.outboxSignal <- struct{}{}:
	default:
	}
	return true
}

// Kick closes the connection because the edge decided to drop it, as opposed
// to the client going away on its own, and says why at WARN. Every artificial
// limit that ends a connection should come through here so it shows up in
// the logs with enough context to tune the limit.
func (c *ClientConn) Kick(reason string, kvs ...interface{}) {
	c.closeMu.Lock()
	alreadyClosed := c.closed
	c.closeMu.Unlock()
	if alreadyClosed {
		return
	}

	queued, peak := c.OutboxBytes()
	maxBytes, _ := c.outboxLimits()
	args := []interface{}{
		"reason", reason,
		"client_id", c.id,
		"protocol", c.protocolName(),
		"project", c.projectID,
		"database", c.databaseID,
		"server", c.serverID(),
		"outbox_bytes", queued,
		"outbox_peak_bytes", peak,
		"outbox_max_bytes", maxBytes,
	}
	args = append(args, kvs...)
	logger.Warn("Client dropped", args...)

	c.Close()
}

// invalidUTF8Context describes the first invalid byte sequence in data for a
// log line: its offset, a hex dump around it, and the printable prefix of the
// frame so the message can be identified.
func invalidUTF8Context(data []byte) string {
	bad := -1
	for i := 0; i < len(data); {
		r, size := utf8.DecodeRune(data[i:])
		if r == utf8.RuneError && size <= 1 {
			bad = i
			break
		}
		i += size
	}
	if bad < 0 {
		return ""
	}
	lo, hi := bad-16, bad+16
	if lo < 0 {
		lo = 0
	}
	if hi > len(data) {
		hi = len(data)
	}
	prefix := data
	if len(prefix) > 80 {
		prefix = prefix[:80]
	}
	return fmt.Sprintf("offset=%d hex[%d:%d]=%x prefix=%q", bad, lo, hi, data[lo:hi], prefix)
}

// Describe returns a short "id/protocol/project/database" label for logs.
// Safe on a nil receiver.
func (c *ClientConn) Describe() string {
	if c == nil {
		return ""
	}
	return fmt.Sprintf("%d/%s/%s/%s", c.id, c.protocolName(), c.projectID, c.databaseID)
}

func (c *ClientConn) protocolName() string {
	if c.protocol == ProtocolFirebase {
		return "Firebase"
	}
	return "Lark"
}

// sendDirect sends a message directly (bypassing outbox, for protocol messages)
// Used for Firebase hello, error messages, etc. before writeLoop is running
func (c *ClientConn) sendDirect(data []byte, reliable bool) {
	c.transport.Send(data, reliable)
}

// OnMessage handles an incoming message from the client
// Called from the transport's read goroutine
func (c *ClientConn) OnMessage(data []byte, reliable bool) {
	state := c.State()

	switch state {
	case StateConnected:
		c.handleConnectedMessage(data)

	case StateRouting:
		// Buffer messages while routing
		c.bufferMu.Lock()
		if c.State() == StateRouting {
			c.bufferMessageLocked(data)
			c.bufferMu.Unlock()
			return
		}
		c.bufferMu.Unlock()
		// Routing finished in the meantime.
		c.OnMessage(data, reliable)

	case StateForwarding:
		c.forwardMessage(data, true)

	case StateClosing:
		// Ignore
	}
}

// bufferMessage holds a message until the client is connected to its backend.
// If that would exceed the limit it drops the client and returns false.
func (c *ClientConn) bufferMessage(data []byte) bool {
	c.bufferMu.Lock()
	defer c.bufferMu.Unlock()
	return c.bufferMessageLocked(data)
}

// bufferMessageLocked is bufferMessage for a caller that holds bufferMu.
func (c *ClientConn) bufferMessageLocked(data []byte) bool {
	maxBytes := defaultClientPreroutingMaxBytes
	if c.server != nil && c.server.config != nil && c.server.config.ClientPreroutingMaxBytes > 0 {
		maxBytes = c.server.config.ClientPreroutingMaxBytes
	}
	size := int64(len(data)) + outboxMsgOverhead
	if c.bufferBytes+size > maxBytes {
		c.Kick("sent too much before being routed",
			"buffered_bytes", c.bufferBytes, "buffered_messages", len(c.buffer),
			"message_bytes", len(data), "max_bytes", maxBytes)
		c.buffer = nil
		return false
	}
	c.buffer = append(c.buffer, data)
	c.bufferBytes += size
	return true
}

// unbufferLast takes back the last buffered message, which isn't for the backend.
func (c *ClientConn) unbufferLast() {
	c.bufferMu.Lock()
	defer c.bufferMu.Unlock()
	if last := len(c.buffer) - 1; last >= 0 {
		c.bufferBytes -= int64(len(c.buffer[last])) + outboxMsgOverhead
		c.buffer = c.buffer[:last]
	}
}

// forwardMessage sends a message to the backend. With handleAuth, an auth
// message is also handled here: the edge validates it and answers the client.
func (c *ClientConn) forwardMessage(data []byte, handleAuth bool) {
	action := c.authAction(data)
	// The server has no use for Firebase's unauth, only for the AUTH_CHANGED
	// that handleLateAuth sends.
	if action != "unauth" {
		c.forwardToBackend(data)
	}
	if handleAuth && action != "" {
		c.handleLateAuth(data)
	}
}

// handleConnectedMessage handles the first message(s) to determine routing
func (c *ClientConn) handleConnectedMessage(data []byte) {
	if c.protocol == ProtocolLark {
		c.handleLarkMessage(data)
	} else {
		c.handleFirebaseMessage(data)
	}
}

// handleLarkMessage handles a modern Lark protocol message
func (c *ClientConn) handleLarkMessage(data []byte) {
	// Always buffer the message - backend needs all messages
	if !c.bufferMessage(data) {
		return
	}

	// Parse JSON to peek at message type
	var msg map[string]interface{}
	if err := sonic.Unmarshal(data, &msg); err != nil {
		logger.Warn("Invalid JSON from client", "client_id", c.id, "error", err)
		c.Close()
		return
	}

	op, _ := msg["o"].(string)

	switch op {
	case "j":
		// JOIN message - extract database ID, send JoinAck, but DON'T route yet
		// We wait for AUTH before routing so CONNECT includes auth info
		c.handleLarkJoinMessage(msg)

	case "au", "ua":
		// AUTH / UNAUTH message - validate and send AuthAck. UNAUTH carries no
		// token, so it authenticates as anonymous.
		c.startAuth(data)

	default:
		// Any other message - this is a "real" message, start routing now
		if c.databaseID == "" {
			return
		}
		if c.State() == StateConnected {
			c.startRouting()
		}
	}
}

// handleLarkJoinMessage processes a JOIN message - extracts database ID, sends JoinAck
// Does NOT start routing - we wait for auth first
func (c *ClientConn) handleLarkJoinMessage(msg map[string]interface{}) {
	path, _ := msg["d"].(string)
	if path == "" {
		c.sendError("missing path in join")
		return
	}

	// Extract request ID for JoinAck
	if reqID, ok := msg["r"].(string); ok {
		c.joinRequestID = reqID
	}

	previousID, _ := msg["pcid"].(string)
	c.connectionID = resumeConnectionID(previousID)

	// Parse "project/database" format to extract database ID
	slashIdx := -1
	for i := 0; i < len(path); i++ {
		if path[i] == '/' {
			slashIdx = i
			break
		}
	}

	if slashIdx == -1 {
		c.sendError("invalid path format, expected project/database")
		return
	}

	joinProjectID := path[:slashIdx]
	c.databaseID = path[slashIdx+1:]

	logger.Debug("Client join", "client_id", c.id, "project", joinProjectID, "database", c.databaseID)

	// Verify project ID matches subdomain
	if joinProjectID != c.projectID {
		logger.Debug("Project ID mismatch", "client_id", c.id, "subdomain", c.projectID, "join", joinProjectID)
	}

	if c.databaseID == "" {
		c.sendError("missing database in join path")
		return
	}

	// Send JoinAck (async - waits for project config for volatile paths)
	go c.sendLarkJoinAckAsync()
}

// startAuth queues an auth message that arrived before routing. They are
// handled one at a time in the order they came, each with its own token and its
// own answer; routing waits for all of them, so the last one decides who the
// client connects as.
func (c *ClientConn) startAuth(data []byte) {
	c.authMu.Lock()
	defer c.authMu.Unlock()
	c.authQueue = append(c.authQueue, data)
	if c.authProcessing {
		return
	}
	c.authProcessing = true
	c.authDone = make(chan struct{})
	go c.handleAuthMessages(c.authDone)
}

// handleAuthMessages handles queued auth messages until there are none left,
// then closes done.
func (c *ClientConn) handleAuthMessages(done chan struct{}) {
	defer close(done)
	for {
		c.authMu.Lock()
		if len(c.authQueue) == 0 || c.State() == StateClosing {
			c.authQueue = nil
			c.authProcessing = false
			c.authMu.Unlock()
			return
		}
		data := c.authQueue[0]
		c.authQueue[0] = nil
		c.authQueue = c.authQueue[1:]
		c.authMu.Unlock()

		c.handleAuthMessage(data)
	}
}

// waitForAuth blocks until every queued auth message has been handled.
func (c *ClientConn) waitForAuth() {
	c.authMu.Lock()
	done := c.authDone
	c.authMu.Unlock()
	if done != nil {
		<-done
	}
}

// markAuthResponseSent records that the auth request with this ID has been
// answered. Returns false if it already was (caller should not send again).
// A later auth request, such as a client switching users before its first
// read or write, has its own ID and gets its own answer.
func (c *ClientConn) markAuthResponseSent(requestID string) bool {
	c.authMu.Lock()
	defer c.authMu.Unlock()
	if c.authAnswered == requestID {
		return false
	}
	c.authAnswered = requestID
	return true
}

// handleFirebaseMessage handles Firebase protocol messages
func (c *ClientConn) handleFirebaseMessage(data []byte) {
	// Handle keepalive locally (connection-level, not forwarded)
	if string(data) == "0" && c.fbFramesLeft == 0 {
		c.sendDirect([]byte("0"), true)
		return
	}

	// Buffer ALL messages - proxy is transparent, but we forward everything.
	// The frames of a chunked message are buffered as they arrive; the backend
	// reassembles them itself.
	if !c.bufferMessage(data) {
		return
	}

	// A message over 16 KB arrives as a frame count, then that many frames
	// whose concatenation is the message. Look at it once the last one is in.
	if c.fbFramesLeft > 0 {
		c.fbFrameBytes += len(data)
		if len(data) > firebaseMaxInboundFrameBytes || c.fbFrameBytes > firebaseMaxMessageBytes {
			logger.Warn("Firebase client sent an oversized chunked message", "client_id", c.id, "bytes", c.fbFrameBytes)
			c.Close()
			return
		}
		c.fbFrames = append(c.fbFrames, data)
		c.fbFramesLeft--
		if c.fbFramesLeft > 0 {
			return
		}
		data = bytes.Join(c.fbFrames, nil)
		c.fbFrames = nil
		c.fbFrameBytes = 0
		c.peekFirebaseMessage(data)
		return
	}
	if count, ok := firebaseFrameCount(data); ok {
		if count > firebaseMaxFrames {
			logger.Warn("Firebase client sent too many frames", "client_id", c.id, "frames", count)
			c.Close()
			return
		}
		c.fbFramesLeft = count
		return
	}

	c.peekFirebaseMessage(data)
}

// Limits on a chunked Firebase message, matching the backend's: the SDK sends
// frames of 16384 UTF-16 code units (up to three bytes each), and a message is
// at most 16 MB.
const (
	firebaseMaxFrames            = 1024
	firebaseMaxInboundFrameBytes = 3 * 16384
	firebaseMaxMessageBytes      = firebaseMaxFrames * 16384
)

// firebaseFrameCount reports whether data is the frame count that starts a
// chunked message: a positive number of at most six digits.
func firebaseFrameCount(data []byte) (int, bool) {
	if len(data) == 0 || len(data) > 6 {
		return 0, false
	}
	n, err := strconv.Atoi(string(data))
	if err != nil || n < 1 {
		return 0, false
	}
	return n, true
}

// peekFirebaseMessage looks at a whole Firebase message (already buffered) for
// routing information, and answers what the proxy handles itself.
func (c *ClientConn) peekFirebaseMessage(data []byte) {
	// Parse JSON to peek for routing info and handle protocol flow
	var msg map[string]interface{}
	if err := sonic.Unmarshal(data, &msg); err != nil {
		logger.Warn("Invalid Firebase JSON from client", "client_id", c.id, "error", err)
		return
	}

	// Check message type
	t, _ := msg["t"].(string)
	d, _ := msg["d"].(map[string]interface{})

	// Handle control messages (type "c")
	if t == "c" && d != nil {
		ct, _ := d["t"].(string)
		switch ct {
		case "a":
			// SWITCH_ACK - client acknowledges switch from LP to WS
			// We don't need to do anything special here, just log it
			logger.Debug("Received SWITCH_ACK", "client_id", c.id)
			// Remove from buffer - this is a local control message, don't forward
			c.unbufferLast()
			return

		case "n":
			// END_TRANSMISSION - LP side of LP→WS upgrade is complete
			// The client is telling us to close this LP connection
			// We should send END_TRANSMISSION back and close
			logger.Debug("Received END_TRANSMISSION", "client_id", c.id)

			// Remove from buffer - this is a local control message, don't forward
			c.unbufferLast()

			// Send END_TRANSMISSION response
			endTx := map[string]interface{}{
				"t": "c",
				"d": map[string]interface{}{
					"t": "n",
					"d": map[string]interface{}{},
				},
			}
			endTxData, _ := sonic.Marshal(endTx)
			c.sendDirect(endTxData, true)

			// Note: We don't close the client here because if this is the LP side
			// of an LP→WS upgrade, the WS side has already taken over.
			// The transport will be closed naturally when the LP session cleans up.
			return
		}
	}

	if t == "d" && d != nil {
		// Data message
		a, _ := d["a"].(string)
		r, _ := d["r"].(float64) // Request ID

		switch a {
		case "auth", "gauth", "unauth":
			// Validate and send response (async - waits for project config).
			// UNAUTH carries no token, so it authenticates as anonymous.
			c.startAuth(data)

		case "s":
			// Stats message - acknowledge locally
			c.sendFirebaseOK(int(r), "")

		case "q", "n", "p", "m", "g", "o", "om", "oc":
			// Path operation - extract database and start routing
			if b, ok := d["b"].(map[string]interface{}); ok {
				if path, ok := b["p"].(string); ok {
					c.extractDatabaseFromPath(path)
					if c.databaseID != "" {
						// We have routing info - start routing
						// All buffered messages (including this one) will be forwarded
						c.startRouting()
						return
					}
				}
			}
		}
	}
}

// sendFirebaseOK sends a Firebase protocol "ok" response
func (c *ClientConn) sendFirebaseOK(requestID int, data interface{}) {
	response := map[string]interface{}{
		"t": "d",
		"d": map[string]interface{}{
			"r": requestID,
			"b": map[string]interface{}{
				"s": "ok",
				"d": data,
			},
		},
	}
	responseData, _ := sonic.Marshal(response)
	c.sendDirect(responseData, true)
}

// resolveDatabase sets the database for this connection. It's the project's
// "default" database unless one was already selected from the `db--project`
// subdomain convention. (`path` is unused — kept for the call site's binding.)
func (c *ClientConn) extractDatabaseFromPath(path string) {
	_ = path
	// Already set from the `db--project` subdomain convention.
	if c.databaseID != "" {
		return
	}
	c.databaseID = "default"
}

// startRouting initiates the routing lookup for Firebase clients
// (Lark clients use handleLarkJoin which calls startRoutingWithProject directly)
func (c *ClientConn) startRouting() {
	// Safety check for tests where server may be nil
	if c.server == nil {
		c.SetState(StateRouting)
		return
	}

	// Messages buffered from here on haven't been looked at yet.
	c.bufferMu.Lock()
	c.routingFrom = len(c.buffer)
	c.SetState(StateRouting)
	c.bufferMu.Unlock()

	go func() {
		// Wait for any pending auth to complete first
		c.waitForAuth()

		// Wait for project config (should already be ready or nearly ready)
		project, err := c.waitForProjectConfig()
		if err != nil {
			c.sendError("project not found")
			c.Close()
			return
		}

		// Build auth payload from current state
		// If auth was processed, c.authInfo will be set
		// If no auth, use anonymous
		var authPayload *backend.AuthPayload
		if c.authInfo != nil {
			authPayload = &backend.AuthPayload{
				UID:         c.authInfo.UID,
				Provider:    c.authInfo.Provider,
				Claims:      c.authInfo.Token,
				IsTrueAdmin: c.authInfo.IsTrueAdmin,
			}
		} else {
			authPayload = anonymousAuth()
		}

		// Continue with routing
		c.startRoutingWithProject(project, authPayload)
	}()
}

// connectMetadata builds the JSON metadata for CONNECT.
func (c *ClientConn) connectMetadata() []byte {
	var metadata map[string]interface{}
	if c.protocol == ProtocolFirebase {
		metadata = map[string]interface{}{"firebase": true, "hostname": c.hostname}
	} else {
		metadata = map[string]interface{}{"connection_id": c.connectionID}
	}
	data, _ := sonic.Marshal(metadata)
	return data
}

// startRoutingWithProject continues routing with an already-fetched project config
func (c *ClientConn) startRoutingWithProject(project *db.Project, authPayload *backend.AuthPayload) {
	// Safety check for tests where server may be nil
	if c.server == nil {
		c.SetState(StateForwarding)
		return
	}

	c.SetState(StateRouting)
	logger.Debug("Routing started", "client_id", c.id, "project", c.projectID, "database", c.databaseID)

	// Get routing data (server assignment for this database)
	server, _, err := c.server.db.EnsureRoutingData(
		c.server.ctx,
		c.projectID,
		c.databaseID,
		int64(c.server.config.HeartbeatTimeout),
	)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			logger.Warn("Routing failed", "client_id", c.id, "project", c.projectID, "database", c.databaseID, "reason", "database_not_found")
			c.sendError("database not found")
		} else if errors.Is(err, db.ErrNoServersAvailable) {
			logger.Warn("Routing failed", "client_id", c.id, "project", c.projectID, "database", c.databaseID, "reason", "no_servers")
			c.sendError("no servers available")
		} else if errors.Is(err, db.ErrInvalidDatabaseID) {
			logger.Warn("Routing failed", "client_id", c.id, "project", c.projectID, "database", c.databaseID, "reason", "invalid_database_id", "error", err)
			c.sendError(err.Error())
		} else {
			logger.Error("Routing error", "client_id", c.id, "project", c.projectID, "database", c.databaseID, "error", err)
			c.sendError("routing error")
		}
		c.Close()
		return
	}

	logger.Debug("Client routed", "client_id", c.id, "project", c.projectID, "database", c.databaseID, "server", server.ID)

	// Get or create backend connection
	// Use private IP for backend connections (internal network)
	// Fall back to public IP if private IP not set
	backendIP := server.PrivateIP
	if backendIP == "" {
		backendIP = server.IPAddress
	}
	backendAddr := backendIP + ":2727" // TODO: Make port configurable
	be, err := c.server.pool.GetOrCreateBackend(server.ID, backendAddr)
	if err != nil {
		logger.Error("Backend connection error", "client_id", c.id, "backend", backendAddr, "error", err)
		c.sendError("backend connection error")
		c.Close()
		return
	}

	// Encode auth payload
	authBytes, err := backend.EncodeAuthPayload(authPayload)
	if err != nil {
		logger.Error("Auth encoding error", "client_id", c.id, "error", err)
		authBytes = nil
	}

	// Send CONNECT to backend with auth info
	// This also registers the client with the correct core based on database ID
	connectPayload, err := backend.EncodeConnectPayload(&backend.ConnectPayload{
		Protocol:   c.transport.TransportType(),
		ProjectID:  c.projectID,
		DatabaseID: c.databaseID,
		Metadata:   c.connectMetadata(),
		Auth:       authBytes,
	})
	if err != nil {
		logger.Error("Failed to encode CONNECT", "client_id", c.id, "error", err)
		c.sendError("invalid project or database ID")
		c.Close()
		return
	}

	err = c.connectBackend(be, connectPayload)
	if errors.Is(err, errClientClosed) {
		logger.Debug("Client closed while routing", "client_id", c.id)
		return
	}
	if err != nil {
		logger.Error("Failed to send CONNECT", "client_id", c.id, "server", be.ServerID, "error", err)
		c.sendError("backend error")
		c.Close()
		return
	}

	// Log with the full path used for sharding (must match backend)
	fullPath := c.projectID + "/" + c.databaseID
	coreID := backend.CoreForDatabase(fullPath, be.NrCores())
	logger.Debug("Sent CONNECT to backend", "client_id", c.id, "server", be.ServerID, "core", coreID, "database", c.databaseID)

	c.flushBuffer()
	logger.Debug("Client now forwarding", "client_id", c.id, "server", be.ServerID)
}

var errClientClosed = errors.New("client closed")

// connectBackend opens this client's session on be. Close marks the client
// closed under the same lock, so if the client closes during routing, either
// CONNECT is never sent or Close sends the DISCONNECT that follows it.
func (c *ClientConn) connectBackend(be *backend.Backend, connectPayload []byte) error {
	c.closeMu.Lock()
	defer c.closeMu.Unlock()
	if c.closed {
		return errClientClosed
	}

	// Set before sending, so that be closing in the meantime finds this client.
	c.backend.Store(be)
	if err := be.SendConnect(c.id, c.projectID, c.databaseID, connectPayload); err != nil {
		c.backend.Store(nil)
		return err
	}
	return nil
}

// flushBuffer forwards what was buffered before the client was connected to its
// backend (including join/auth - backend needs them, just won't send responses)
// and switches to forwarding. It holds bufferMu throughout, so a message that
// arrives meanwhile is sent after the buffered ones.
func (c *ClientConn) flushBuffer() {
	c.bufferMu.Lock()
	defer c.bufferMu.Unlock()

	if len(c.buffer) > 0 {
		logger.Debug("Flushing buffered messages", "client_id", c.id, "count", len(c.buffer))
	}
	for i, msg := range c.buffer {
		if c.State() == StateClosing {
			break
		}
		// Auth from before routing started is already in the CONNECT.
		c.forwardMessage(msg, i >= c.routingFrom)
	}
	c.buffer = nil
	c.bufferBytes = 0

	c.SetState(StateForwarding)
}

// authRequest is what the edge needs from an auth message.
type authRequest struct {
	token      string // Empty to sign out
	larkID     string // Request ID, for a Lark client
	firebaseID int    // Request ID, for a Firebase client
}

// parseAuthRequest reads an auth or unauth message:
//
//	Lark:     {"o": "au", "t": "<token>", "r": "<requestId>"}, {"o": "ua", "r": "<requestId>"}
//	Firebase: {"t": "d", "d": {"r": 1, "a": "auth", "b": {"cred": "<token>"}}}, or "a": "unauth" and no cred
func (c *ClientConn) parseAuthRequest(data []byte) (authRequest, error) {
	var req authRequest
	var msg map[string]interface{}
	if err := sonic.Unmarshal(data, &msg); err != nil {
		return req, err
	}
	if c.protocol == ProtocolLark {
		if msg["o"] != "ua" {
			req.token, _ = msg["t"].(string)
		}
		req.larkID, _ = msg["r"].(string)
		return req, nil
	}
	d, _ := msg["d"].(map[string]interface{})
	if r, ok := d["r"].(float64); ok {
		req.firebaseID = int(r)
	}
	if b, ok := d["b"].(map[string]interface{}); ok && d["a"] != "unauth" {
		req.token, _ = b["cred"].(string)
	}
	return req, nil
}

// anonymousAuth is the auth of a client that hasn't signed in.
func anonymousAuth() *backend.AuthPayload {
	return &backend.AuthPayload{
		UID:      "",
		Provider: "anonymous",
		Claims:   make(map[string]any),
	}
}

// validateAuth validates the client's auth token and returns an AuthPayload
// If no token, returns anonymous auth with nil error
// If token provided but validation fails, returns nil payload with error
func (c *ClientConn) validateAuth(project *db.Project, token string) (*backend.AuthPayload, error) {
	// If no token, return anonymous. Clear any earlier auth too: routing
	// connects with c.authInfo, so a sign-out before routing must not leave
	// the previous user's in place.
	if token == "" {
		c.authInfo = nil
		return anonymousAuth(), nil
	}

	// Validate token using project config
	info, err := c.server.authValidator.ValidateForProject(
		token,
		project.SecretKey,
		project.AdminSecretKey,
		project.FirebaseProjectID,
	)
	if err != nil {
		return nil, err
	}

	// Store validated auth info
	c.authInfo = info

	// Return auth payload for backend
	return &backend.AuthPayload{
		UID:         info.UID,
		Provider:    info.Provider,
		Claims:      info.Token,
		IsTrueAdmin: info.IsTrueAdmin,
	}, nil
}

// sendLarkJoinAckAsync waits for project config and sends JoinAck
func (c *ClientConn) sendLarkJoinAckAsync() {
	// Wait for project config (needed for volatile paths)
	project, err := c.waitForProjectConfig()
	if err != nil {
		logger.Error("JoinAck project config error", "client_id", c.id, "project", c.projectID, "error", err)
		c.sendError("project not found")
		c.Close()
		return
	}

	// Send JoinAck with volatile paths
	c.sendLarkJoinAck(project)
}

// sendLarkJoinAck sends the Lark JoinAck response from the proxy
// Format: {"jc": "requestId", "vp": ["volatile/paths"], "cid": "connectionId", "st": serverTimeMs}
func (c *ClientConn) sendLarkJoinAck(project *db.Project) {
	// Extract volatile paths from rules
	volatilePaths := rules.GetVolatilePaths(project.RulesJSON)

	// Build response
	response := map[string]interface{}{
		"jc":  c.joinRequestID,
		"vp":  volatilePaths,
		"cid": c.connectionID,
		"st":  time.Now().UnixMilli(),
	}

	data, _ := sonic.Marshal(response)
	c.sendDirect(data, true)
}

// handleAuthMessage is the unified auth handler for both Lark and Firebase.
// Waits for project config, validates token, sends response.
func (c *ClientConn) handleAuthMessage(data []byte) {
	req, _ := c.parseAuthRequest(data) // Already parsed once to get here
	answerID := req.larkID
	if c.protocol == ProtocolFirebase {
		answerID = strconv.Itoa(req.firebaseID)
	}

	// Wait for project config
	project, err := c.waitForProjectConfig()
	if err != nil {
		if c.protocol == ProtocolLark {
			c.sendError("project not found")
		} else if req.firebaseID > 0 {
			c.sendFirebaseAuthError(req.firebaseID, "project not found")
		}
		return
	}

	// Validate auth
	authPayload, err := c.validateAuth(project, req.token)
	if err != nil {
		// Check if already sent (avoid double-send)
		if !c.markAuthResponseSent(answerID) {
			return
		}

		c.answerAuthError(req, err)
		return
	}

	// If already connected to backend, send AUTH_CHANGED
	if be := c.backend.Load(); be != nil && !c.sendAuthChanged(be, authPayload) {
		return
	}

	// Check if already sent (avoid double-send)
	if c.markAuthResponseSent(answerID) {
		c.answerAuth(req, authPayload)
	}
}

// answerAuth tells the client its auth or unauth request succeeded.
func (c *ClientConn) answerAuth(req authRequest, authPayload *backend.AuthPayload) {
	if c.protocol == ProtocolLark && req.larkID != "" {
		c.sendLarkAuthAck(req.larkID, authPayload)
	} else if c.protocol == ProtocolFirebase && req.firebaseID > 0 {
		c.sendFirebaseOK(req.firebaseID, map[string]interface{}{
			"auth": map[string]interface{}{"uid": authPayload.UID},
		})
	}
}

// answerAuthError tells the client why its auth request failed.
func (c *ClientConn) answerAuthError(req authRequest, err error) {
	if c.protocol == ProtocolLark && req.larkID != "" {
		c.sendLarkAuthError(req.larkID, auth.UserFriendlyError(err))
	} else if c.protocol == ProtocolFirebase && req.firebaseID > 0 {
		c.sendFirebaseAuthError(req.firebaseID, auth.UserFriendlyError(err))
	}
}

// sendAuthChanged tells the backend who the client is now. If that can't be
// queued, the server would keep applying the old login, so the client is
// dropped and sendAuthChanged returns false: the request must not be answered.
func (c *ClientConn) sendAuthChanged(be *backend.Backend, authPayload *backend.AuthPayload) bool {
	authBytes, err := backend.EncodeAuthPayload(authPayload)
	if err == nil {
		err = be.SendMessage(&backend.Message{
			Type:     backend.MsgTypeAuthChanged,
			ClientID: c.id,
			Payload:  authBytes,
		})
	}
	if err != nil {
		c.Kick("auth change not delivered", "error", err)
		return false
	}
	return true
}

// sendLarkAuthAck sends the Lark AuthAck response
// Format: {"ac": "requestId", "au": "userId"}
func (c *ClientConn) sendLarkAuthAck(requestID string, authPayload *backend.AuthPayload) {
	uid := ""
	if authPayload != nil {
		uid = authPayload.UID
	}
	response := map[string]interface{}{
		"ac": requestID,
		"au": uid,
	}
	data, _ := sonic.Marshal(response)
	c.sendDirect(data, true)
}

// sendLarkAuthError sends a Lark auth error response
// Format: {"ae": "requestId", "err": "error message"}
func (c *ClientConn) sendLarkAuthError(requestID, errMsg string) {
	response := map[string]interface{}{
		"ae":  requestID,
		"err": errMsg,
	}
	data, _ := sonic.Marshal(response)
	c.sendDirect(data, true)
}

// Precomputed byte slices for fast auth detection (no allocations)
var (
	larkAuthPattern       = []byte(`"o":"au"`)
	larkUnauthPattern     = []byte(`"o":"ua"`)
	firebaseAuthPattern   = []byte(`"a":"auth"`)
	firebaseGauthPattern  = []byte(`"a":"gauth"`)
	firebaseUnauthPattern = []byte(`"a":"unauth"`)
)

// authAction returns the action of an auth message, which the edge handles
// itself: "au" or "ua" from a Lark client, "auth", "gauth" or "unauth" from a
// Firebase client. Returns "" for any other message.
func (c *ClientConn) authAction(data []byte) string {
	// Fast path: scan first 64 bytes for auth patterns before expensive JSON parse
	// Auth messages are small; a large message is definitely not auth
	header := data
	if len(header) > 64 {
		header = header[:64]
	}

	if c.protocol == ProtocolLark {
		if !bytes.Contains(header, larkAuthPattern) && !bytes.Contains(header, larkUnauthPattern) {
			return ""
		}
	} else {
		if !bytes.Contains(header, firebaseAuthPattern) && !bytes.Contains(header, firebaseGauthPattern) &&
			!bytes.Contains(header, firebaseUnauthPattern) {
			return ""
		}
	}

	// Potential auth message - confirm with JSON parse
	var msg map[string]interface{}
	if err := sonic.Unmarshal(data, &msg); err != nil {
		return ""
	}

	if c.protocol == ProtocolLark {
		op, _ := msg["o"].(string)
		if op == "au" || op == "ua" {
			return op
		}
		return ""
	}

	// Firebase auth: {"t": "d", "d": {"a": "auth"|"gauth"|"unauth", ...}}
	t, _ := msg["t"].(string)
	if t != "d" {
		return ""
	}
	d, _ := msg["d"].(map[string]interface{})
	if d == nil {
		return ""
	}
	a, _ := d["a"].(string)
	if a == "auth" || a == "gauth" || a == "unauth" {
		return a
	}
	return ""
}

// handleLateAuth handles an auth message that arrives after the client is already forwarding
// Validates the token, sends AUTH_CHANGED to backend, then answers the client
func (c *ClientConn) handleLateAuth(data []byte) {
	req, err := c.parseAuthRequest(data)
	if err != nil {
		return
	}

	var info *auth.Info // nil signs out to anonymous
	authPayload := anonymousAuth()
	if req.token != "" {
		// Fetch project config for validation (cached — secret keys rarely change)
		project, err := c.server.GetProjectCached(c.server.ctx, c.projectID)
		if err != nil {
			logger.Error("Late auth project lookup failed", "client_id", c.id, "project", c.projectID, "error", err)
			return
		}

		info, err = c.server.authValidator.ValidateForProject(
			req.token,
			project.SecretKey,
			project.AdminSecretKey,
			project.FirebaseProjectID,
		)
		if err != nil {
			logger.Debug("Late auth validation failed", "client_id", c.id, "error", auth.UserFriendlyError(err))
			c.answerAuthError(req, err)
			return
		}
		authPayload = &backend.AuthPayload{
			UID:         info.UID,
			Provider:    info.Provider,
			Claims:      info.Token,
			IsTrueAdmin: info.IsTrueAdmin,
		}
	}

	be := c.backend.Load()
	if be == nil || !c.sendAuthChanged(be, authPayload) {
		return
	}
	c.authInfo = info
	c.answerAuth(req, authPayload)
}

// sendFirebaseAuthError sends a Firebase auth error response
func (c *ClientConn) sendFirebaseAuthError(requestID int, message string) {
	response := map[string]interface{}{
		"t": "d",
		"d": map[string]interface{}{
			"r": requestID,
			"b": map[string]interface{}{
				"s": "error",
				"d": message,
			},
		},
	}
	responseData, _ := sonic.Marshal(response)
	c.sendDirect(responseData, true)
}

// maxForwardSize is the maximum message size the proxy will forward to a backend.
// This is a safety net — individual transports enforce tighter limits (e.g., 16MB
// for WebSocket/WebTransport), but this catches any gaps.
const maxForwardSize = 300 * 1024 * 1024 // 300MB

// forwardToBackend forwards a message to the backend. If it can't be queued the
// client is dropped, so that it finds out: once reconnected, it sends the
// writes that were never acknowledged again.
func (c *ClientConn) forwardToBackend(data []byte) {
	be := c.backend.Load()
	if be == nil {
		return
	}

	if len(data) > maxForwardSize {
		logger.Warn("Message too large to forward", "client_id", c.id, "size", len(data))
		c.Close()
		return
	}

	err := be.SendMessage(&backend.Message{
		Type:     backend.MsgTypeData,
		ClientID: c.id,
		Payload:  data,
	})
	if err != nil {
		c.Kick("message not forwarded", "error", err, "message_bytes", len(data))
	}
}

// sendError sends an error message to the client
func (c *ClientConn) sendError(message string) {
	var data []byte
	if c.protocol == ProtocolLark {
		data, _ = sonic.Marshal(map[string]interface{}{
			"type":  "error",
			"error": message,
		})
	} else {
		// Firebase error format
		data, _ = sonic.Marshal(map[string]interface{}{
			"t": "c",
			"d": map[string]interface{}{
				"t": "e",
				"d": message,
			},
		})
	}
	c.sendDirect(data, true)
}

// Close closes the client connection
func (c *ClientConn) Close() {
	c.closeMu.Lock()
	if c.closed {
		c.closeMu.Unlock()
		return
	}
	c.closed = true
	c.closeMu.Unlock()

	c.SetState(StateClosing)

	logger.Debug("Client disconnected", "client_id", c.id, "project", c.projectID, "database", c.databaseID, "server", c.serverID())

	// Signal write goroutine to exit
	close(c.done)

	// Abandon whatever is still queued and release it from the edge-wide total.
	c.outboxMu.Lock()
	if c.server != nil && c.outboxBytes != 0 {
		c.server.outboxBytesTotal.Add(-c.outboxBytes)
	}
	c.outboxBytes = 0
	c.outboxQ = nil
	c.outboxHead = 0
	c.outboxClosed = true
	c.outboxMu.Unlock()

	// End the session on the server. The ID becomes available again once the
	// DISCONNECT is on its way, so stop tracking this client under it first.
	release := func() {}
	if c.server != nil { // nil in tests
		c.server.unregisterClient(c)
		release = func() { c.server.releaseClientID(c.id) }
	}
	if be := c.backend.Load(); be != nil {
		be.Disconnect(c.id, release)
	} else {
		release()
	}

	// Close transport
	c.transport.Close()
}
