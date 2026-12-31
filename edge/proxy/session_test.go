package proxy

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/sonic"
	"github.com/golang-jwt/jwt/v5"
	"github.com/gorilla/websocket"

	"github.com/lark-sh/lark/edge/auth"
	"github.com/lark-sh/lark/edge/backend"
	"github.com/lark-sh/lark/edge/config"
	"github.com/lark-sh/lark/edge/db"
)

// fakeServer accepts an edge's backend connection and records the frames it
// gets. While paused it stops reading, so the edge's sends back up.
type fakeServer struct {
	ln net.Listener

	mu     sync.Mutex
	cond   *sync.Cond
	paused bool
	frames []backend.Message
}

func newFakeServer(t *testing.T) *fakeServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeServer{ln: ln}
	f.cond = sync.NewCond(&f.mu)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { conn.Close() })
			go f.serve(conn)
		}
	}()
	t.Cleanup(func() { f.pause(false); ln.Close() })
	return f
}

func readFrame(conn net.Conn) ([]byte, error) {
	var head [4]byte
	if _, err := io.ReadFull(conn, head[:]); err != nil {
		return nil, err
	}
	body := make([]byte, binary.BigEndian.Uint32(head[:]))
	_, err := io.ReadFull(conn, body)
	return body, err
}

func (f *fakeServer) serve(conn net.Conn) {
	readFrame(conn) // HELLO
	ack := make([]byte, 41)
	binary.BigEndian.PutUint32(ack[0:4], 37)
	ack[4] = backend.MsgTypeHelloAck
	ack[6] = 1 // one core
	binary.BigEndian.PutUint16(ack[7:9], 1)
	conn.Write(ack)
	readFrame(conn) // HELLO_AUTH
	for {
		f.mu.Lock()
		for f.paused {
			f.cond.Wait()
		}
		f.mu.Unlock()
		body, err := readFrame(conn)
		if err != nil {
			return
		}
		if len(body) < 5 {
			continue // control message
		}
		f.mu.Lock()
		f.frames = append(f.frames, backend.Message{
			Type:     body[0],
			ClientID: binary.BigEndian.Uint32(body[1:5]),
			Payload:  body[5:],
		})
		f.mu.Unlock()
	}
}

func (f *fakeServer) pause(paused bool) {
	f.mu.Lock()
	f.paused = paused
	f.cond.Broadcast()
	f.mu.Unlock()
}

// received returns the frames of one type for a client, in order.
func (f *fakeServer) received(msgType byte, clientID uint32) []backend.Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []backend.Message
	for _, m := range f.frames {
		if m.Type == msgType && m.ClientID == clientID {
			out = append(out, m)
		}
	}
	return out
}

// lifecycle returns the CONNECT and DISCONNECT frames for a client as a string
// such as "CDC".
func (f *fakeServer) lifecycle(clientID uint32) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := ""
	for _, m := range f.frames {
		if m.ClientID != clientID {
			continue
		}
		switch m.Type {
		case backend.MsgTypeConnect:
			out += "C"
		case backend.MsgTypeDisconnect:
			out += "D"
		}
	}
	return out
}

// routingStore routes every database to "srv". If gate is set, a lookup
// announces itself on entered and waits for gate to close.
type routingStore struct {
	db.Store
	entered chan struct{}
	gate    chan struct{}
}

func (s *routingStore) EnsureRoutingData(context.Context, string, string, int64) (*db.Server, *db.Project, error) {
	if s.gate != nil {
		s.entered <- struct{}{}
		<-s.gate
	}
	return &db.Server{ID: "srv", PrivateIP: "127.0.0.1"}, nil, nil
}

// newRoutedServer returns an edge connected to a fake server, with a project
// "proj" whose secret is "secret".
func newRoutedServer(t *testing.T, store *routingStore, inboxSize int) (*Server, *fakeServer) {
	t.Helper()
	fake := newFakeServer(t)
	pool := backend.NewPool(1, "test-secret")
	pool.SetInboxSize(inboxSize)
	s := &Server{
		db:   store,
		pool: pool,
		ctx:  context.Background(),
		config: &config.Config{
			ClientOutboxMaxBytes:      1 << 28,
			ClientOutboxWarnBytes:     1 << 26,
			ClientWriteDeadline:       10 * time.Second,
			ClientWriteMinBytesPerSec: 1 << 16,
		},
		authValidator: auth.NewMultiValidator(nil),
	}
	pool.SetClientRegistry(&clientRegistry{server: s})
	pool.SetClientNotifier(&clientNotifier{server: s})
	if err := pool.AddBackend("srv", fake.ln.Addr().String()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	s.projectCache.Store("proj", &projectCacheEntry{project: testProject(), fetchedAt: time.Now().Add(time.Hour)})
	return s, fake
}

func testProject() *db.Project {
	return &db.Project{ID: "proj", SecretKey: "secret", AdminSecretKey: "admin-secret"}
}

// connectClient registers a client of project "proj", as a transport handler does.
func connectClient(t *testing.T, s *Server, protocol Protocol) (*ClientConn, *MockTransport) {
	t.Helper()
	transport := NewMockTransport(backend.ProtocolWebSocket)
	c := newClientConn(s, s.allocateClientID(), transport, protocol)
	c.projectID = "proj"
	c.databaseID = "db"
	c.projectConfig = testProject()
	close(c.projectReady)
	s.registerClient(c)
	c.Start()
	t.Cleanup(c.Close)
	return c, transport
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func signedToken(t *testing.T, uid string) string {
	t.Helper()
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, &auth.LarkCustomerClaims{
		RegisteredClaims: jwt.RegisteredClaims{ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour))},
		UID:              uid,
	}).SignedString([]byte("secret"))
	if err != nil {
		t.Fatal(err)
	}
	return token
}

func firebaseAuth(requestID int, token string) []byte {
	return []byte(fmt.Sprintf(`{"t":"d","d":{"r":%d,"a":"auth","b":{"cred":%q}}}`, requestID, token))
}

func firebaseUnauth(requestID int) []byte {
	return []byte(fmt.Sprintf(`{"t":"d","d":{"r":%d,"a":"unauth","b":{}}}`, requestID))
}

var (
	firebaseListen = []byte(`{"t":"d","d":{"r":99,"a":"q","b":{"p":"/x","h":""}}}`)
	larkRead       = []byte(`{"o":"o","p":"/x","r":"99"}`)
)

// firebaseAnswers returns "status uid" for each answered auth request, by request ID.
func firebaseAnswers(transport *MockTransport) map[int]string {
	out := map[int]string{}
	for _, sent := range transport.SentMessages() {
		var m struct {
			D struct {
				R int
				B struct {
					S string
					D struct{ Auth struct{ UID string } }
				}
			}
		}
		if sonic.Unmarshal(sent.data, &m) == nil && m.D.R > 0 {
			out[m.D.R] = strings.TrimSpace(m.D.B.S + " " + m.D.B.D.Auth.UID)
		}
	}
	return out
}

func authUID(t *testing.T, m backend.Message) string {
	t.Helper()
	var a struct {
		UID string `json:"uid"`
	}
	if err := sonic.Unmarshal(m.Payload, &a); err != nil {
		t.Fatalf("auth payload %q: %v", m.Payload, err)
	}
	return a.UID
}

// blockInbox stops the fake server from reading and fills the inbox, so that
// every further send to the backend fails.
func blockInbox(t *testing.T, s *Server, fake *fakeServer, c *ClientConn) {
	t.Helper()
	fake.pause(true)
	be := c.backend.Load()
	stuck := make([]byte, 64<<20) // More than the socket buffers hold
	if err := be.SendMessage(&backend.Message{Type: backend.MsgTypeData, ClientID: c.id, Payload: stuck}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the batcher to pick up the large message", func() bool {
		return s.pool.GetQueueStats()["srv"].InboxLen == 0
	})
	for {
		if be.SendMessage(&backend.Message{Type: backend.MsgTypeData, ClientID: c.id, Payload: []byte("x")}) != nil {
			return
		}
	}
}

// A client that goes away while the edge looks up its server must not be
// connected to it: the next client gets the same ID, and the server would keep
// that one in the abandoned session, with the first client's auth.
func TestCloseDuringRoutingLeavesNoSession(t *testing.T) {
	store := &routingStore{entered: make(chan struct{}), gate: make(chan struct{})}
	s, fake := newRoutedServer(t, store, 1000)

	a, _ := connectClient(t, s, ProtocolLark)
	a.OnMessage(larkRead, true)
	<-store.entered
	a.Close()

	b, _ := connectClient(t, s, ProtocolLark)
	if b.id != a.id {
		t.Fatalf("test needs the ID to be reused: got %d and %d", a.id, b.id)
	}
	b.OnMessage(larkRead, true)
	<-store.entered
	close(store.gate)

	eventually(t, "the second client's message to arrive", func() bool {
		return len(fake.received(backend.MsgTypeData, b.id)) > 0
	})
	b.Close()
	eventually(t, "the second client's session to end", func() bool {
		return strings.HasSuffix(fake.lifecycle(b.id), "D")
	})
	if got := fake.lifecycle(b.id); got != "CD" {
		t.Errorf("server saw %q for the ID, want one CONNECT and one DISCONNECT", got)
	}
	if a.State() != StateClosing {
		t.Errorf("closed client is in state %v, want StateClosing", a.State())
	}
}

// Closing at any moment of routing either prevents the CONNECT or follows it
// with a DISCONNECT, before the ID is used again.
func TestCloseRacingWithConnect(t *testing.T) {
	s, fake := newRoutedServer(t, &routingStore{}, 100000)

	var wg sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			for i := 0; i < 500; i++ {
				c, _ := connectClient(t, s, ProtocolLark)
				c.OnMessage(larkRead, true)
				for until := time.Now().Add(time.Duration(rng.Intn(200)) * time.Microsecond); time.Now().Before(until); {
					runtime.Gosched()
				}
				c.Close()
			}
		}(int64(worker))
	}
	wg.Wait()

	last, _ := connectClient(t, s, ProtocolLark)
	last.OnMessage([]byte(`{"o":"o","p":"/last","r":"1"}`), true)
	eventually(t, "the last client's message to arrive", func() bool {
		for _, m := range fake.received(backend.MsgTypeData, last.id) {
			if strings.Contains(string(m.Payload), "/last") {
				return true
			}
		}
		return false
	})
	last.Close()

	connected := 0
	for id := uint32(1); id <= s.nextID.Load(); id++ {
		eventually(t, "every session to end", func() bool { return !strings.HasSuffix(fake.lifecycle(id), "C") })
		got := fake.lifecycle(id)
		if strings.Repeat("CD", len(got)/2) != got {
			t.Errorf("client ID %d: server saw %q, want each CONNECT followed by a DISCONNECT", id, got)
		}
		connected += len(got) / 2
	}
	if connected < 100 {
		t.Errorf("only %d clients got as far as CONNECT, so the test shows little", connected)
	}
}

// Messages that arrive as routing finishes are forwarded, after the buffered ones.
func TestMessagesDuringRoutingArriveInOrder(t *testing.T) {
	s, fake := newRoutedServer(t, &routingStore{}, 100000)
	for round := 0; round < 50; round++ {
		c, _ := connectClient(t, s, ProtocolLark)
		const n = 300
		for i := 0; i < n; i++ {
			c.OnMessage([]byte(fmt.Sprintf(`{"o":"o","p":"/%d/%d","r":"1"}`, round, i)), true)
		}
		prefix := fmt.Sprintf(`"p":"/%d/`, round)
		mine := func() (out []string) {
			for _, m := range fake.received(backend.MsgTypeData, c.id) {
				if strings.Contains(string(m.Payload), prefix) {
					out = append(out, string(m.Payload))
				}
			}
			return out
		}
		deadline := time.Now().Add(2 * time.Second)
		for len(mine()) < n && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		got := mine()
		if len(got) != n {
			t.Fatalf("round %d: server got %d messages, want %d", round, len(got), n)
		}
		for i, m := range got {
			if want := fmt.Sprintf(`%s%d"`, prefix, i); !strings.Contains(m, want) {
				t.Fatalf("round %d: message %d is %s, want %s", round, i, m, want)
			}
		}
		c.Close()
	}
}

// With the backend backed up, a DISCONNECT waits its turn instead of being
// dropped, and the ID isn't given out until it has been queued.
func TestClientIDHeldUntilDisconnectIsQueued(t *testing.T) {
	s, fake := newRoutedServer(t, &routingStore{}, 4)
	a, _ := connectClient(t, s, ProtocolLark)
	a.OnMessage(larkRead, true)
	eventually(t, "the client to connect", func() bool { return a.State() == StateForwarding })

	blockInbox(t, s, fake, a)
	a.Close()
	time.Sleep(20 * time.Millisecond)
	if b, _ := connectClient(t, s, ProtocolLark); b.id == a.id {
		t.Fatal("the ID was reused while its DISCONNECT was still waiting")
	}

	fake.pause(false)
	eventually(t, "the DISCONNECT to arrive", func() bool { return fake.lifecycle(a.id) == "CD" })
	if c, _ := connectClient(t, s, ProtocolLark); c.id != a.id {
		t.Errorf("the ID should be available again after the DISCONNECT, got %d, want %d", c.id, a.id)
	}
}

// The Firebase SDK signs out with "unauth" on the same connection. The client
// has to be anonymous from then on, and be told so.
func TestFirebaseUnauthBeforeRouting(t *testing.T) {
	s, fake := newRoutedServer(t, &routingStore{}, 1000)
	c, transport := connectClient(t, s, ProtocolFirebase)
	c.OnMessage(firebaseAuth(1, signedToken(t, "alice")), true)
	c.OnMessage(firebaseUnauth(2), true)
	c.OnMessage(firebaseListen, true)
	eventually(t, "the client to connect", func() bool { return len(fake.received(backend.MsgTypeConnect, c.id)) == 1 })

	if answers := firebaseAnswers(transport); answers[1] != "ok alice" || answers[2] != "ok" {
		t.Errorf("answers: got %v, want 1 as alice and 2 as anonymous", answers)
	}
	connect := fake.received(backend.MsgTypeConnect, c.id)[0]
	if strings.Contains(string(connect.Payload), "alice") {
		t.Error("the client connected as alice after signing out")
	}
}

func TestFirebaseUnauthWhileRouting(t *testing.T) {
	store := &routingStore{entered: make(chan struct{}), gate: make(chan struct{})}
	s, fake := newRoutedServer(t, store, 1000)
	c, transport := connectClient(t, s, ProtocolFirebase)
	c.OnMessage(firebaseAuth(1, signedToken(t, "alice")), true)
	c.OnMessage(firebaseListen, true)
	<-store.entered
	c.OnMessage(firebaseUnauth(2), true)
	close(store.gate)

	eventually(t, "AUTH_CHANGED", func() bool { return len(fake.received(backend.MsgTypeAuthChanged, c.id)) == 1 })
	if uid := authUID(t, fake.received(backend.MsgTypeAuthChanged, c.id)[0]); uid != "" {
		t.Errorf("AUTH_CHANGED uid: got %q, want anonymous", uid)
	}
	eventually(t, "the sign-out to be answered", func() bool { return firebaseAnswers(transport)[2] == "ok" })
}

func TestFirebaseUnauthAfterRouting(t *testing.T) {
	s, fake := newRoutedServer(t, &routingStore{}, 1000)
	c, transport := connectClient(t, s, ProtocolFirebase)
	c.OnMessage(firebaseAuth(1, signedToken(t, "alice")), true)
	c.OnMessage(firebaseListen, true)
	eventually(t, "the client to connect", func() bool { return c.State() == StateForwarding })
	c.OnMessage(firebaseUnauth(2), true)

	eventually(t, "AUTH_CHANGED", func() bool { return len(fake.received(backend.MsgTypeAuthChanged, c.id)) == 1 })
	if uid := authUID(t, fake.received(backend.MsgTypeAuthChanged, c.id)[0]); uid != "" {
		t.Errorf("AUTH_CHANGED uid: got %q, want anonymous", uid)
	}
	if got := firebaseAnswers(transport)[2]; got != "ok" {
		t.Errorf("sign-out answer: got %q, want ok", got)
	}
	for _, m := range fake.received(backend.MsgTypeData, c.id) {
		if strings.Contains(string(m.Payload), "unauth") {
			t.Error("unauth was forwarded to the server, which has no such action")
		}
	}
}

// If the server can't be told about a new login it keeps applying the old one,
// so the client must not be told it succeeded, or stay connected.
func TestUndeliverableAuthChangeDropsClient(t *testing.T) {
	for _, tc := range []struct {
		name     string
		protocol Protocol
		first    []byte
		signOut  []byte
	}{
		{"lark", ProtocolLark, larkRead, []byte(`{"o":"ua","r":"2"}`)},
		{"firebase", ProtocolFirebase, firebaseListen, firebaseUnauth(2)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, fake := newRoutedServer(t, &routingStore{}, 4)
			c, transport := connectClient(t, s, tc.protocol)
			c.OnMessage(tc.first, true)
			eventually(t, "the client to connect", func() bool { return c.State() == StateForwarding })
			blockInbox(t, s, fake, c)

			before := transport.MessageCount()
			c.OnMessage(tc.signOut, true)
			if transport.MessageCount() != before {
				last, _ := transport.LastMessage()
				t.Errorf("sign-out was answered with %s", last)
			}
			if !transport.IsClosed() {
				t.Error("the client should have been dropped")
			}
		})
	}
}

// Rejected upgrades must not use up client IDs.
func TestRejectedWebSocketsKeepNoClientID(t *testing.T) {
	s := &Server{
		ctx:        context.Background(),
		config:     &config.Config{LarkDBDomain: "larkdb.test"},
		wsUpgrader: websocket.Upgrader{},
	}
	for name, handler := range map[string]http.HandlerFunc{
		"lark":     s.handleWebSocket,
		"firebase": s.handleFirebaseWebSocket,
	} {
		t.Run(name, func(t *testing.T) {
			ts := httptest.NewServer(handler)
			defer ts.Close()
			for i := 0; i < 20; i++ {
				conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(ts.URL, "http"),
					http.Header{"Host": {"--.larkdb.test"}})
				if err != nil {
					t.Fatal(err)
				}
				conn.ReadMessage() // Returns once the edge hangs up
				conn.Close()
			}
			if held := int(s.nextID.Load()) - len(s.freeIDs); held != 0 {
				t.Errorf("%d client IDs are still taken after every connection was rejected", held)
			}
		})
	}
}

// Routing runs in its own goroutine and may only find out later that the
// client has closed. It must not bring it back to life.
func TestClosedClientStaysClosed(t *testing.T) {
	c := newTestClient(1, NewMockTransport(backend.ProtocolWebSocket), ProtocolLark)
	c.Close()
	c.SetState(StateForwarding)
	if c.State() != StateClosing {
		t.Errorf("state after close: got %v, want StateClosing", c.State())
	}
}

// Messages for a client that just left can still arrive, so its ID isn't given
// to the next one right away.
func TestClientIDRestsBeforeReuse(t *testing.T) {
	s := &Server{idRest: clientIDRest}
	first, second := s.allocateClientID(), s.allocateClientID()
	s.releaseClientID(first)
	s.releaseClientID(second)
	if id := s.allocateClientID(); id == first || id == second {
		t.Fatalf("got ID %d back right after it was freed", id)
	}

	// The one free the longest goes first, once it has rested.
	s.freeIDs[0].since = time.Now().Add(-clientIDRest)
	if id := s.allocateClientID(); id != first {
		t.Errorf("got ID %d, want %d, which has rested", id, first)
	}

	// With no unused IDs left, one that hasn't rested is better than none.
	s.nextID.Store(MaxClientID)
	if id := s.allocateClientID(); id != second {
		t.Errorf("got ID %d, want %d, the last one free", id, second)
	}
	if id := s.allocateClientID(); id != 0 {
		t.Errorf("got ID %d with every ID in use, want 0", id)
	}
}
