package backend

import (
	"encoding/binary"
	"errors"
	"io"
	"math/rand"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// readFrame reads and discards one length-prefixed wire frame (used by the mock
// servers to consume the HELLO_AUTH the pool sends after HELLO_ACK).
func readFrame(c net.Conn) {
	lenBuf := make([]byte, 4)
	if _, err := io.ReadFull(c, lenBuf); err != nil {
		return
	}
	n := binary.BigEndian.Uint32(lenBuf)
	if n == 0 || n > 1<<20 {
		return
	}
	_, _ = io.ReadFull(c, make([]byte, n))
}

func TestNewPool(t *testing.T) {
	pool := NewPool(2, "test-secret")
	if pool == nil {
		t.Fatal("NewPool returned nil")
	}
	if pool.backends == nil {
		t.Error("backends map should be initialized")
	}
	if pool.connsPerCore != 2 {
		t.Errorf("connsPerCore: got %d, want 2", pool.connsPerCore)
	}
	defer pool.Close()
}

func TestNewPoolDefaultConnsPerCore(t *testing.T) {
	pool := NewPool(0, "test-secret") // Should default to 2
	if pool.connsPerCore != 2 {
		t.Errorf("connsPerCore should default to 2, got %d", pool.connsPerCore)
	}
	defer pool.Close()
}

func TestPoolAddBackendFailsOnBadAddress(t *testing.T) {
	pool := NewPool(2, "test-secret")
	defer pool.Close()

	// Try to add backend with invalid address
	err := pool.AddBackend("test-server", "invalid:99999")
	if err == nil {
		t.Error("expected error for invalid address")
	}
}

func TestPoolGetBackendNotFound(t *testing.T) {
	pool := NewPool(2, "test-secret")
	defer pool.Close()

	_, err := pool.GetBackend("nonexistent")
	if err != ErrNoConnections {
		t.Errorf("expected ErrNoConnections, got %v", err)
	}
}

// countingDiscovery is a ServerDiscovery that records how many discovery
// passes ran and returns no servers (so runDiscovery never dials).
type countingDiscovery struct {
	mu    sync.Mutex
	calls int
}

func (d *countingDiscovery) GetServersForDiscovery() ([]ServerInfo, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls++
	return nil, nil
}

func (d *countingDiscovery) count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.calls
}

// recordingConfigProvider counts UpdateServerHeartbeat calls — each one is a DB
// write that flips a server 'active'.
type recordingConfigProvider struct {
	mu         sync.Mutex
	heartbeats int
}

func (r *recordingConfigProvider) GetProjectConfig(string) (*ProjectConfig, error) {
	return nil, nil
}
func (r *recordingConfigProvider) EvictDatabases([]EvictionRequest) error { return nil }
func (r *recordingConfigProvider) UpdateServerHeartbeat(_ string, _, _, _ int) error {
	r.mu.Lock()
	r.heartbeats++
	r.mu.Unlock()
	return nil
}
func (r *recordingConfigProvider) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.heartbeats
}

func TestMaybeWriteHeartbeatToDBForce(t *testing.T) {
	cp := &recordingConfigProvider{}
	pool := NewPool(2, "test-secret")
	defer pool.Close()
	pool.SetConfigProvider(cp)

	b := &Backend{
		ServerID:    "s1",
		pool:        pool,
		coreConns:   [][]*Conn{{&Conn{}}},
		coreMetrics: []CoreMetrics{{Clients: 1, LastSeen: time.Now()}},
	}

	// First write (lastDBHeartbeat zero) goes through and flips the server active.
	b.maybeWriteHeartbeatToDB(false)
	if got := cp.count(); got != 1 {
		t.Fatalf("first write: got %d heartbeat writes, want 1", got)
	}

	// A non-forced write within 10s is rate-limited away.
	b.maybeWriteHeartbeatToDB(false)
	if got := cp.count(); got != 1 {
		t.Fatalf("non-forced write within 10s should be skipped, got %d", got)
	}

	// A forced write bypasses the 10s guard. This is what re-asserts 'active'
	// immediately after a registration resets the server row to 'pending'.
	b.maybeWriteHeartbeatToDB(true)
	if got := cp.count(); got != 2 {
		t.Fatalf("forced write should bypass the 10s guard, got %d", got)
	}
}

// Once every connection to a server is gone, its cores' last metrics are still
// recent, but no heartbeat is written for it, so routing drops it when the
// heartbeat times out.
func TestMaybeWriteHeartbeatToDBSkipsWithoutLiveConnections(t *testing.T) {
	cp := &recordingConfigProvider{}
	pool := NewPool(2, "test-secret")
	defer pool.Close()
	pool.SetConfigProvider(cp)

	conn := &Conn{}
	b := &Backend{
		ServerID:    "s1",
		pool:        pool,
		coreConns:   [][]*Conn{{conn, nil}},
		coreMetrics: []CoreMetrics{{Clients: 1, LastSeen: time.Now()}},
	}

	b.maybeWriteHeartbeatToDB(true)
	if got := cp.count(); got != 1 {
		t.Fatalf("with an open connection: got %d heartbeat writes, want 1", got)
	}

	conn.closed.Store(true)
	b.maybeWriteHeartbeatToDB(true)
	if got := cp.count(); got != 1 {
		t.Fatalf("with every connection closed: got %d heartbeat writes, want 1", got)
	}

	b.mu.Lock()
	b.coreConns[0][0] = nil
	b.mu.Unlock()
	b.maybeWriteHeartbeatToDB(true)
	if got := cp.count(); got != 1 {
		t.Fatalf("with no connections: got %d heartbeat writes, want 1", got)
	}
}

func TestTriggerDiscoveryNoopWithoutDiscovery(t *testing.T) {
	pool := NewPool(2, "test-secret")
	defer pool.Close()

	// No discovery loop started: TriggerDiscovery must be a safe no-op
	// (e.g. local mode never starts discovery).
	pool.TriggerDiscovery()
}

func TestTriggerDiscoveryRunsPass(t *testing.T) {
	pool := NewPool(2, "test-secret")
	defer pool.Close()

	disc := &countingDiscovery{}
	// Wire the discovery source directly (white-box) so we don't also spin up
	// the periodic loop goroutine and race its immediate pass into the count.
	pool.mu.Lock()
	pool.discovery = disc
	pool.mu.Unlock()

	pool.TriggerDiscovery()

	// TriggerDiscovery runs the pass in a goroutine; wait for it.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if disc.count() >= 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := disc.count(); got != 1 {
		t.Errorf("expected exactly 1 discovery pass, got %d", got)
	}
}

func TestPoolClose(t *testing.T) {
	pool := NewPool(2, "test-secret")
	pool.Close()

	// Operations after close should fail
	err := pool.AddBackend("test", "localhost:8080")
	if err != ErrPoolClosed {
		t.Errorf("expected ErrPoolClosed, got %v", err)
	}

	_, err = pool.GetBackend("test")
	if err != ErrPoolClosed {
		t.Errorf("expected ErrPoolClosed, got %v", err)
	}
}

func TestPoolRemoveBackend(t *testing.T) {
	pool := NewPool(2, "test-secret")
	defer pool.Close()

	// Remove non-existent backend should not panic
	pool.RemoveBackend("nonexistent")
}

// mockServer creates a mock server that responds to HELLO with HELLO_ACK
func mockServer(t *testing.T, nrCores uint8) (net.Listener, func()) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to create listener: %v", err)
	}

	coreCounter := uint8(0)
	done := make(chan struct{})

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}

			// Read HELLO message
			lenBuf := make([]byte, 4)
			if _, err := conn.Read(lenBuf); err != nil {
				conn.Close()
				continue
			}

			msgLen := binary.BigEndian.Uint32(lenBuf)
			msg := make([]byte, msgLen)
			if _, err := conn.Read(msg); err != nil {
				conn.Close()
				continue
			}

			// Verify it's a HELLO
			if msg[0] != MsgTypeHello {
				conn.Close()
				continue
			}

			// Send HELLO_ACK
			// Format: [Length:4][Type:1][CoreID:1][NrCores:1][ServerVersion:2][Nonce:32]
			resp := make([]byte, 41)
			binary.BigEndian.PutUint32(resp[0:4], 37) // length = 1+1+1+2+32
			resp[4] = MsgTypeHelloAck
			resp[5] = coreCounter % nrCores          // CoreID (round-robin)
			resp[6] = nrCores                        // NrCores
			binary.BigEndian.PutUint16(resp[7:9], 1) // ServerVersion
			// resp[9:41] nonce (zero is fine; this mock doesn't verify the auth reply)

			coreCounter++
			conn.Write(resp)

			// Consume the HELLO_AUTH the pool sends back so it doesn't pollute
			// any subsequent reads on this connection.
			readFrame(conn)

			// Keep connection open until done
			go func(c net.Conn) {
				<-done
				c.Close()
			}(conn)
		}
	}()

	cleanup := func() {
		close(done)
		listener.Close()
	}

	return listener, cleanup
}

func TestPoolWithMockBackend(t *testing.T) {
	listener, cleanup := mockServer(t, 2)
	defer cleanup()

	pool := NewPool(1, "test-secret") // 1 connection per core
	defer pool.Close()

	addr := listener.Addr().String()
	err := pool.AddBackend("test-server", addr)
	if err != nil {
		t.Fatalf("AddBackend failed: %v", err)
	}

	// Get the backend
	backend, err := pool.GetBackend("test-server")
	if err != nil {
		t.Fatalf("GetBackend failed: %v", err)
	}

	if backend.ServerID != "test-server" {
		t.Errorf("ServerID: got %q, want %q", backend.ServerID, "test-server")
	}

	if backend.Address != addr {
		t.Errorf("Address: got %q, want %q", backend.Address, addr)
	}

	if backend.nrCores != 2 {
		t.Errorf("nrCores: got %d, want 2", backend.nrCores)
	}

	// Remove the backend
	pool.RemoveBackend("test-server")

	_, err = pool.GetBackend("test-server")
	if err != ErrNoConnections {
		t.Errorf("After remove, expected ErrNoConnections, got %v", err)
	}
}

func TestGetOrCreateBackendNew(t *testing.T) {
	listener, cleanup := mockServer(t, 2)
	defer cleanup()

	pool := NewPool(1, "test-secret")
	defer pool.Close()

	addr := listener.Addr().String()

	// First call should create
	backend1, err := pool.GetOrCreateBackend("new-server", addr)
	if err != nil {
		t.Fatalf("GetOrCreateBackend failed: %v", err)
	}

	// Second call should return existing
	backend2, err := pool.GetOrCreateBackend("new-server", addr)
	if err != nil {
		t.Fatalf("GetOrCreateBackend (2nd) failed: %v", err)
	}

	if backend1 != backend2 {
		t.Error("Expected same backend instance")
	}
}

func TestAddBackendIsIdempotent(t *testing.T) {
	listener, cleanup := mockServer(t, 2)
	defer cleanup()

	pool := NewPool(1, "test-secret")
	defer pool.Close()

	addr := listener.Addr().String()

	if err := pool.AddBackend("dup-server", addr); err != nil {
		t.Fatalf("AddBackend failed: %v", err)
	}
	first, err := pool.GetBackend("dup-server")
	if err != nil {
		t.Fatalf("GetBackend failed: %v", err)
	}

	// A second AddBackend for the same server must not dial again or replace
	// the live backend — it should no-op and leave the original in place.
	if err := pool.AddBackend("dup-server", addr); err != nil {
		t.Fatalf("second AddBackend failed: %v", err)
	}
	second, err := pool.GetBackend("dup-server")
	if err != nil {
		t.Fatalf("GetBackend (2nd) failed: %v", err)
	}
	if first != second {
		t.Error("second AddBackend replaced the live backend instead of no-oping")
	}
}

func TestAddBackendConcurrentSameServer(t *testing.T) {
	listener, cleanup := mockServer(t, 2)
	defer cleanup()

	pool := NewPool(1, "test-secret")
	defer pool.Close()

	addr := listener.Addr().String()

	// Race several callers adding the same brand-new server (mirrors the
	// discovery loop, a registration push, and on-demand routing colliding).
	// Exactly one backend instance must win; the rest must no-op.
	const n = 8
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			if err := pool.AddBackend("race-server", addr); err != nil {
				t.Errorf("AddBackend failed: %v", err)
			}
		}()
	}
	wg.Wait()

	if _, err := pool.GetBackend("race-server"); err != nil {
		t.Fatalf("expected exactly one backend after concurrent adds: %v", err)
	}
}

func TestBackendMultipleConnectionsPerCore(t *testing.T) {
	listener, cleanup := mockServer(t, 2)
	defer cleanup()

	pool := NewPool(2, "test-secret") // 2 connections per core
	defer pool.Close()

	addr := listener.Addr().String()
	err := pool.AddBackend("test-server", addr)
	if err != nil {
		t.Fatalf("AddBackend failed: %v", err)
	}

	backend, _ := pool.GetBackend("test-server")

	// Verify backend has correct number of cores and connections
	backend.mu.Lock()
	nrCores := backend.nrCores
	totalConns := 0
	for _, coreConns := range backend.coreConns {
		totalConns += len(coreConns)
	}
	backend.mu.Unlock()

	if nrCores != 2 {
		t.Errorf("Expected 2 cores, got %d", nrCores)
	}

	// Should have 2 connections per core * 2 cores = 4 total
	if totalConns != 4 {
		t.Errorf("Expected 4 total connections, got %d", totalConns)
	}
}

func TestPoolConcurrentAccess(t *testing.T) {
	pool := NewPool(2, "test-secret")
	defer pool.Close()

	// Concurrent access should not panic
	done := make(chan bool)

	for i := 0; i < 10; i++ {
		go func(id int) {
			for j := 0; j < 100; j++ {
				pool.GetBackend("nonexistent")
			}
			done <- true
		}(i)
	}

	for i := 0; i < 10; i++ {
		<-done
	}
}

func TestBackendRegisterClient(t *testing.T) {
	pool := NewPool(2, "test-secret")
	defer pool.Close()

	// Create a minimal backend for testing
	backend := &Backend{
		ServerID:     "test",
		Address:      "invalid:99999",
		nrCores:      4,
		coreConns:    make([][]*Conn, 4),
		clientToCore: make(map[uint32]int),
		pool:         pool,
		inbox:        make(chan *inboxMessage, 10),
		done:         make(chan struct{}),
	}

	// Register a client
	coreID := backend.RegisterClient(1, "test-project", "test-database")

	// Verify the client is mapped to a core
	backend.mu.RLock()
	mappedCore, ok := backend.clientToCore[1]
	backend.mu.RUnlock()

	if !ok {
		t.Error("Client should be registered")
	}
	if mappedCore != coreID {
		t.Errorf("Mapped core mismatch: got %d, returned %d", mappedCore, coreID)
	}

	// Unregister
	backend.UnregisterClient(1)

	backend.mu.RLock()
	_, ok = backend.clientToCore[1]
	backend.mu.RUnlock()

	if ok {
		t.Error("Client should be unregistered")
	}
}

func TestBackendSendMessageRequiresRegistration(t *testing.T) {
	pool := NewPool(2, "test-secret")
	defer pool.Close()

	backend := &Backend{
		ServerID:     "test",
		Address:      "invalid:99999",
		nrCores:      4,
		coreConns:    make([][]*Conn, 4),
		clientToCore: make(map[uint32]int),
		pool:         pool,
		inbox:        make(chan *inboxMessage, 10),
		done:         make(chan struct{}),
	}

	msg := &Message{
		Type:     MsgTypeData,
		ClientID: 1,
		Payload:  []byte("test"),
	}

	// SendMessage without registration should fail
	err := backend.SendMessage(msg)
	if err != ErrClientNotRouted {
		t.Errorf("Expected ErrClientNotRouted, got %v", err)
	}

	// Register the client
	backend.RegisterClient(1, "test-project", "test-database")

	// Now SendMessage should succeed
	err = backend.SendMessage(msg)
	if err != nil {
		t.Errorf("SendMessage should succeed after registration, got %v", err)
	}

	// Message should be in inbox with correct core
	select {
	case received := <-backend.inbox:
		if received.msg.ClientID != 1 {
			t.Errorf("Wrong client ID in inbox")
		}
	default:
		t.Error("Message not found in inbox")
	}
}

func TestBackendSendConnect(t *testing.T) {
	pool := NewPool(2, "test-secret")
	defer pool.Close()

	backend := &Backend{
		ServerID:     "test",
		Address:      "invalid:99999",
		nrCores:      4,
		coreConns:    make([][]*Conn, 4),
		clientToCore: make(map[uint32]int),
		pool:         pool,
		inbox:        make(chan *inboxMessage, 10),
		done:         make(chan struct{}),
	}

	payload := []byte("connect-payload")

	// SendConnect should register the client and send the message
	err := backend.SendConnect(1, "test-project", "test-database", payload)
	if err != nil {
		t.Errorf("SendConnect failed: %v", err)
	}

	// Client should now be registered
	backend.mu.RLock()
	_, ok := backend.clientToCore[1]
	backend.mu.RUnlock()

	if !ok {
		t.Error("Client should be registered after SendConnect")
	}

	// Message should be in inbox
	select {
	case received := <-backend.inbox:
		if received.msg.Type != MsgTypeConnect {
			t.Errorf("Expected CONNECT message type, got %d", received.msg.Type)
		}
		if received.msg.ClientID != 1 {
			t.Errorf("Wrong client ID")
		}
	default:
		t.Error("Message not found in inbox")
	}
}

func TestCoreForDatabaseConsistency(t *testing.T) {
	// Test that the same database always maps to the same core
	databaseID := "my-test-database"
	nrCores := 8

	core1 := CoreForDatabase(databaseID, nrCores)
	core2 := CoreForDatabase(databaseID, nrCores)

	if core1 != core2 {
		t.Errorf("CoreForDatabase should be deterministic: got %d and %d", core1, core2)
	}

	// Verify it's in valid range
	if core1 < 0 || core1 >= nrCores {
		t.Errorf("Core %d out of range [0, %d)", core1, nrCores)
	}
}

func TestCoreForDatabaseDistribution(t *testing.T) {
	// Test that databases are distributed across cores
	nrCores := 8
	coreCounts := make([]int, nrCores)

	// Hash 1000 different database IDs
	for i := 0; i < 1000; i++ {
		dbID := string(rune('a'+i%26)) + string(rune('0'+i/26))
		core := CoreForDatabase(dbID, nrCores)
		coreCounts[core]++
	}

	// Check that no core has 0 assignments (very unlikely with good hash)
	for i, count := range coreCounts {
		if count == 0 {
			t.Errorf("Core %d has no assignments - poor distribution", i)
		}
	}
}

func TestBackendNrCores(t *testing.T) {
	listener, cleanup := mockServer(t, 4)
	defer cleanup()

	pool := NewPool(1, "test-secret")
	defer pool.Close()

	addr := listener.Addr().String()
	err := pool.AddBackend("test-server", addr)
	if err != nil {
		t.Fatalf("AddBackend failed: %v", err)
	}

	backend, _ := pool.GetBackend("test-server")

	if backend.NrCores() != 4 {
		t.Errorf("NrCores: got %d, want 4", backend.NrCores())
	}
}

func TestQueueStats(t *testing.T) {
	listener, cleanup := mockServer(t, 2)
	defer cleanup()

	pool := NewPool(1, "test-secret")
	defer pool.Close()

	addr := listener.Addr().String()
	pool.AddBackend("test-server", addr)

	// Wait briefly for goroutines to start
	time.Sleep(10 * time.Millisecond)

	stats := pool.GetQueueStats()
	if _, ok := stats["test-server"]; !ok {
		t.Error("Expected stats for test-server")
	}
}

// reusePortMock is a backend that, like the real server's SO_REUSEPORT
// listeners, assigns each accepted connection to a random core. It tracks the
// server side of each connection by core so tests can drop them.
type reusePortMock struct {
	ln      net.Listener
	nrCores uint8

	mu    sync.Mutex
	rng   *rand.Rand
	conns map[int][]net.Conn
}

func newReusePortMock(t *testing.T, nrCores uint8) *reusePortMock {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	m := &reusePortMock{ln: ln, nrCores: nrCores, rng: rand.New(rand.NewSource(1)), conns: map[int][]net.Conn{}}
	go m.acceptLoop()
	t.Cleanup(m.close)
	return m
}

func (m *reusePortMock) addr() string { return m.ln.Addr().String() }

func (m *reusePortMock) acceptLoop() {
	for {
		conn, err := m.ln.Accept()
		if err != nil {
			return
		}
		readFrame(conn) // HELLO

		m.mu.Lock()
		core := m.rng.Intn(int(m.nrCores))
		m.conns[core] = append(m.conns[core], conn)
		m.mu.Unlock()

		resp := make([]byte, 41)
		binary.BigEndian.PutUint32(resp[0:4], 37)
		resp[4] = MsgTypeHelloAck
		resp[5] = uint8(core)
		resp[6] = m.nrCores
		binary.BigEndian.PutUint16(resp[7:9], 1)
		if _, err := conn.Write(resp); err != nil {
			conn.Close()
			continue
		}
		readFrame(conn) // HELLO_AUTH
		go func() { _, _ = io.Copy(io.Discard, conn) }()
	}
}

// dropCore closes the server side of every connection assigned to core.
func (m *reusePortMock) dropCore(core int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, c := range m.conns[core] {
		c.Close()
	}
	delete(m.conns, core)
}

// dropAll closes every connection, as a server restart does.
func (m *reusePortMock) dropAll() {
	for core := 0; core < int(m.nrCores); core++ {
		m.dropCore(core)
	}
}

// stopAccepting closes the listener so redials are refused.
func (m *reusePortMock) stopAccepting() { m.ln.Close() }

func (m *reusePortMock) close() {
	m.ln.Close()
	m.dropAll()
}

type recordingClient struct{ closed atomic.Bool }

func (c *recordingClient) Deliver([]byte, bool) bool { return true }
func (c *recordingClient) Close()                    { c.closed.Store(true) }
func (c *recordingClient) Kick(string, ...interface{}) {
	c.closed.Store(true)
}

type mapRegistry map[uint32]*recordingClient

func (r mapRegistry) GetClient(id uint32) Client {
	if c, ok := r[id]; ok {
		return c
	}
	return nil
}

// liveSlots counts live connections across all cores.
func liveSlots(b *Backend) int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	live := 0
	for _, conns := range b.coreConns {
		for _, c := range conns {
			if c != nil && !c.IsClosed() {
				live++
			}
		}
	}
	return live
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestRefillRestoresAllConnectionsAfterServerRestart(t *testing.T) {
	m := newReusePortMock(t, 16)
	pool := NewPool(2, "test-secret")
	defer pool.Close()
	if err := pool.AddBackend("srv", m.addr()); err != nil {
		t.Fatalf("AddBackend: %v", err)
	}
	b, _ := pool.GetBackend("srv")
	if got := liveSlots(b); got != 32 {
		t.Fatalf("live slots after add: got %d, want 32", got)
	}

	m.dropAll()

	// Every slot must come back, not just the ones a later send happens to need.
	waitFor(t, "all 32 slots to be refilled", func() bool { return liveSlots(b) == 32 })
}

func TestConnDeathClosesClientsRoutedThroughIt(t *testing.T) {
	m := newReusePortMock(t, 4)
	pool := NewPool(2, "test-secret")
	defer pool.Close()
	registry := mapRegistry{}
	pool.SetClientRegistry(registry)
	if err := pool.AddBackend("srv", m.addr()); err != nil {
		t.Fatalf("AddBackend: %v", err)
	}
	b, _ := pool.GetBackend("srv")

	// Clients 10 and 11 share core 2 but shard to different slots (id % 2);
	// client 12 is on core 3.
	b.mu.Lock()
	for id, core := range map[uint32]int{10: 2, 11: 2, 12: 3} {
		b.clientToCore[id] = core
		registry[id] = &recordingClient{}
	}
	b.mu.Unlock()

	m.dropCore(2)

	waitFor(t, "core 2 clients to be closed", func() bool {
		return registry[10].closed.Load() && registry[11].closed.Load()
	})
	if registry[12].closed.Load() {
		t.Error("client on an unaffected core was closed")
	}
	waitFor(t, "core 2 slots to be refilled", func() bool { return liveSlots(b) == 8 })
}

func TestSendToDeadCoreClosesClientInsteadOfDropping(t *testing.T) {
	m := newReusePortMock(t, 4)
	pool := NewPool(1, "test-secret")
	defer pool.Close()
	registry := mapRegistry{}
	pool.SetClientRegistry(registry)
	if err := pool.AddBackend("srv", m.addr()); err != nil {
		t.Fatalf("AddBackend: %v", err)
	}
	b, _ := pool.GetBackend("srv")

	// Core 1 goes away and can't be redialed.
	m.stopAccepting()
	m.dropCore(1)
	waitFor(t, "core 1 slot to die", func() bool { return liveSlots(b) == 3 })

	// A client that connects after the death has nothing to orphan; its first
	// message is what finds the dead slot.
	b.mu.Lock()
	b.clientToCore[20] = 1
	b.mu.Unlock()
	registry[20] = &recordingClient{}

	if err := b.SendMessage(&Message{Type: MsgTypeConnect, ClientID: 20}); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	waitFor(t, "client with an undeliverable message to be closed", func() bool {
		return registry[20].closed.Load()
	})
}

// A DISCONNECT that finds the inbox full waits for room, and the client's ID
// isn't released before that, or before the backend closes.
func TestDisconnectWaitsForRoomInTheInbox(t *testing.T) {
	newBackend := func() *Backend {
		return &Backend{
			nrCores:      1,
			clientToCore: map[uint32]int{},
			inbox:        make(chan *inboxMessage, 1),
			done:         make(chan struct{}),
		}
	}

	b := newBackend()
	if err := b.SendConnect(7, "p", "d", nil); err != nil {
		t.Fatal(err)
	}
	released := make(chan struct{})
	b.Disconnect(7, func() { close(released) })
	select {
	case <-released:
		t.Fatal("released before the DISCONNECT was queued")
	case <-time.After(20 * time.Millisecond):
	}
	if im := <-b.inbox; im.msg.Type != MsgTypeConnect {
		t.Fatalf("first message: got type %d, want CONNECT", im.msg.Type)
	}
	if im := <-b.inbox; im.msg.Type != MsgTypeDisconnect {
		t.Fatalf("second message: got type %d, want DISCONNECT", im.msg.Type)
	}
	<-released

	b = newBackend()
	if err := b.SendConnect(7, "p", "d", nil); err != nil {
		t.Fatal(err)
	}
	released = make(chan struct{})
	b.Disconnect(7, func() { close(released) })
	close(b.done)
	<-released
}

// A CONNECT that can't be sent leaves nothing registered.
func TestFailedConnectRegistersNothing(t *testing.T) {
	b := &Backend{
		nrCores:      1,
		clientToCore: map[uint32]int{},
		inbox:        make(chan *inboxMessage), // Always full
		done:         make(chan struct{}),
	}
	if err := b.SendConnect(7, "p", "d", nil); err == nil {
		t.Error("SendConnect should fail when the inbox is full")
	}
	b.inbox = make(chan *inboxMessage, 1)
	b.closed = true
	if err := b.SendConnect(8, "p", "d", nil); !errors.Is(err, ErrPoolClosed) {
		t.Errorf("SendConnect on a closed backend: got %v, want ErrPoolClosed", err)
	}
	if len(b.clientToCore) != 0 {
		t.Errorf("clients left registered: %v", b.clientToCore)
	}
}
