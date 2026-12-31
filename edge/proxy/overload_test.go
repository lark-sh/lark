package proxy

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/webtransport-go"

	"github.com/lark-sh/lark/edge/auth"
	"github.com/lark-sh/lark/edge/backend"
	"github.com/lark-sh/lark/edge/config"
)

// stallAndKick starts a write that the client never reads, then checks that
// kicking the client neither waits for it nor leaves it hanging.
func stallAndKick(t *testing.T, transport ClientTransport) {
	t.Helper()
	client := newTestClient(1, transport, ProtocolLark)

	sent := make(chan error, 1)
	go func() { sent <- transport.Send(make([]byte, 64<<20), true) }()
	select {
	case err := <-sent:
		t.Fatalf("test needs a stalled write, but it returned %v", err)
	case <-time.After(300 * time.Millisecond):
	}

	start := time.Now()
	client.Kick("outbox full")
	if took := time.Since(start); took > time.Second {
		t.Errorf("Kick took %v, and the backend read loop waits for it", took)
	}
	select {
	case err := <-sent:
		if err == nil {
			t.Error("the stalled write should have failed")
		}
	case <-time.After(3 * time.Second):
		t.Error("the stalled write is still going after the client was kicked")
	}
}

func TestKickDoesNotWaitForStalledWebSocket(t *testing.T) {
	for name, start := range map[string]func(http.Handler) *httptest.Server{
		"ws":  httptest.NewServer,
		"wss": httptest.NewTLSServer,
	} {
		t.Run(name, func(t *testing.T) {
			conns := make(chan *websocket.Conn, 1)
			ts := start(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err == nil {
					conns <- conn
				}
			}))
			defer ts.Close()
			dialer := websocket.Dialer{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}
			conn, _, err := dialer.Dial("ws"+strings.TrimPrefix(ts.URL, "http"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			stallAndKick(t, NewWebSocketTransport(<-conns))
		})
	}
}

func TestKickDoesNotWaitForStalledWebTransport(t *testing.T) {
	certs := httptest.NewTLSServer(nil) // For its certificate
	defer certs.Close()
	udp, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()

	transports := make(chan *WebTransportConn, 1)
	server := &webtransport.Server{
		H3: &http3.Server{
			TLSConfig:       http3.ConfigureTLSConfig(&tls.Config{Certificates: certs.TLS.Certificates}),
			EnableDatagrams: true,
			QUICConfig:      &quic.Config{EnableDatagrams: true},
		},
		CheckOrigin: func(*http.Request) bool { return true },
	}
	webtransport.ConfigureHTTP3Server(server.H3)
	mux := http.NewServeMux()
	mux.HandleFunc("/wt", func(w http.ResponseWriter, r *http.Request) {
		session, err := server.Upgrade(w, r)
		if err != nil {
			t.Errorf("upgrade: %v", err)
			return
		}
		go func() {
			stream, err := session.AcceptStream(context.Background())
			if err != nil {
				t.Errorf("accept stream: %v", err)
				return
			}
			transports <- NewWebTransportConn(session, stream, 0)
		}()
	})
	server.H3.Handler = mux
	go server.Serve(udp)
	defer server.Close()

	roots := x509.NewCertPool()
	roots.AddCert(certs.Certificate())
	dialer := webtransport.Dialer{
		TLSClientConfig: &tls.Config{RootCAs: roots, NextProtos: []string{http3.NextProtoH3}},
		QUICConfig:      &quic.Config{EnableDatagrams: true, EnableStreamResetPartialDelivery: true},
	}
	defer dialer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, session, err := dialer.Dial(ctx, "https://"+udp.LocalAddr().String()+"/wt", nil)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := session.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	stream.Write([]byte("x")) // The server sees the stream once something is sent
	stallAndKick(t, <-transports)
}

// What a client sends before it is routed is held in memory without anyone
// having signed in, so there is a limit to it.
func TestPreroutingBufferIsLimited(t *testing.T) {
	for _, tc := range []struct {
		name     string
		protocol Protocol
		state    ClientState
		message  string
	}{
		{"lark before routing", ProtocolLark, StateConnected, `{"o":"x"}`},
		{"firebase before routing", ProtocolFirebase, StateConnected, `not json`},
		{"lark while routing", ProtocolLark, StateRouting, `{"o":"x"}`},
		{"firebase while routing", ProtocolFirebase, StateRouting, `{"t":"d"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transport := NewMockTransport(backend.ProtocolWebSocket)
			client := newTestClient(1, transport, tc.protocol)
			client.server = &Server{config: &config.Config{ClientPreroutingMaxBytes: 10 * (int64(len(tc.message)) + outboxMsgOverhead)}}
			client.SetState(tc.state)
			for i := 0; i < 10; i++ {
				client.OnMessage([]byte(tc.message), true)
			}
			if transport.IsClosed() {
				t.Fatal("client was dropped at the limit, not above it")
			}
			client.OnMessage([]byte(tc.message), true)
			if !transport.IsClosed() {
				t.Error("client is still connected above the limit")
			}
			if len(client.buffer) != 0 {
				t.Error("the buffer was kept")
			}
		})
	}
}

// A write that can't be passed on is never acknowledged, so the client has to
// be told by dropping it. It sends the write again once it is back.
func TestUndeliverableWriteDropsClient(t *testing.T) {
	s, fake := newRoutedServer(t, &routingStore{}, 4)
	c, transport := connectClient(t, s, ProtocolLark)
	c.OnMessage(larkRead, true)
	eventually(t, "the client to connect", func() bool { return c.State() == StateForwarding })
	blockInbox(t, s, fake, c)

	c.OnMessage([]byte(`{"o":"s","p":"/x","v":1,"r":"2"}`), true)
	if !transport.IsClosed() {
		t.Error("the write was lost and the client is still connected")
	}
}

// The same goes for writes that were waiting for routing to finish.
func TestUndeliverableBufferedWriteDropsClient(t *testing.T) {
	store := &routingStore{entered: make(chan struct{}, 1), gate: make(chan struct{})}
	s, fake := newRoutedServer(t, store, 4)
	c, transport := connectClient(t, s, ProtocolLark)
	for i := 0; i < 5000; i++ {
		c.OnMessage(larkRead, true)
	}
	fake.pause(true)
	be, _ := s.pool.GetBackend("srv")
	be.RegisterClient(9999, "proj", "db")
	be.SendMessage(&backend.Message{Type: backend.MsgTypeData, ClientID: 9999, Payload: make([]byte, 64<<20)})
	eventually(t, "the batcher to pick up the large message", func() bool {
		return s.pool.GetQueueStats()["srv"].InboxLen == 0
	})
	close(store.gate)
	eventually(t, "the client to be dropped", transport.IsClosed)
}

// A REST request on a client that has been dropped fails at once instead of
// running into its timeout.
func TestRESTRequestOnClosedClientFailsAtOnce(t *testing.T) {
	transport := NewRESTTransport("proj", "db")
	client := newTestClient(1, transport, ProtocolLark)
	vc := &RESTVirtualClient{transport: transport, client: client}
	client.Close()
	start := time.Now()
	if _, err := vc.SendOperation("s", "/x", 1, nil, 5*time.Second); !errors.Is(err, ErrRESTClientClosed) {
		t.Errorf("got %v, want ErrRESTClientClosed", err)
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("took %v", took)
	}
}

type countingReader struct {
	r    io.Reader
	read int
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.read += n
	return n, err
}

func TestRESTChecksAuthBeforeReadingBody(t *testing.T) {
	s := &Server{
		ctx:           context.Background(),
		config:        &config.Config{LarkDBDomain: "larkdb.test"},
		authValidator: auth.NewMultiValidator(nil),
	}
	s.projectCache.Store("proj", &projectCacheEntry{project: testProject(), fetchedAt: time.Now()})
	body := &countingReader{r: bytes.NewReader(make([]byte, 1<<20))}
	req := httptest.NewRequest(http.MethodPut, "http://proj.larkdb.test/x.json?auth=not-a-token", body)
	w := httptest.NewRecorder()
	s.handleRESTProxy(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Errorf("status: got %d, want 401 (%s)", w.Code, w.Body)
	}
	if body.read != 0 {
		t.Errorf("read %d bytes of the body before refusing the token", body.read)
	}
}

// newLongPollServer returns a server whose session pool is only cleaned up
// when the test says so.
func newLongPollServer(t *testing.T) *Server {
	t.Helper()
	s, _ := newRoutedServer(t, &routingStore{}, 1000)
	s.config.LarkDBDomain = "larkdb.test"
	s.lpPool = &LongPollPool{
		server:         s,
		sessions:       make(map[string]*LongPollSession),
		closedSessions: make(map[string]time.Time),
		idleTimeout:    60 * time.Second,
		newSessionID:   generateLongPollID,
	}
	return s
}

func (s *Server) startLongPoll(t *testing.T) *LongPollSession {
	t.Helper()
	session, err := s.lpPool.CreateSession("proj", "proj.larkdb.test", "0")
	if err != nil {
		t.Fatal(err)
	}
	return session
}

func (s *Server) poll(session *LongPollSession) string {
	w := httptest.NewRecorder()
	s.handleLongPoll(w, httptest.NewRequest(http.MethodGet,
		"http://proj.larkdb.test/.lp?id="+session.ID+"&pw="+session.Password, nil))
	return w.Body.String()
}

// Two sessions with one ID would leave the first out of reach, along with its
// client.
func TestLongPollSessionIDsAreUnique(t *testing.T) {
	s := newLongPollServer(t)
	ids := []string{"1", "1", "1", "2"}
	s.lpPool.newSessionID = func() string {
		id := ids[0]
		ids = ids[1:]
		return id
	}
	a, b := s.startLongPoll(t), s.startLongPoll(t)
	if a.ID != "1" || b.ID != "2" {
		t.Errorf("session IDs: got %q and %q, want 1 and 2", a.ID, b.ID)
	}
	if s.lpPool.GetSession("1") != a || s.lpPool.GetSession("2") != b {
		t.Error("a session was replaced")
	}
}

func TestLongPollQueueIsLimited(t *testing.T) {
	s := newLongPollServer(t)
	s.config.ClientOutboxMaxBytes = 10 * (1000 + outboxMsgOverhead)
	session := s.startLongPoll(t)
	for i := 0; i < 10; i++ {
		session.transport.Send(make([]byte, 1000), true)
	}
	if session.ended() {
		t.Fatal("session was dropped at the limit, not above it")
	}
	session.transport.Send(make([]byte, 1000), true)
	if session.client.State() != StateClosing {
		t.Error("client is still connected above the limit")
	}
	if len(session.messages) != 0 {
		t.Error("the queue was kept")
	}
	if got := s.poll(session); !strings.Contains(got, "pLPCommand('close')") {
		t.Errorf("next poll should end the session, got %s", got)
	}
}

// Taking what is queued makes room again.
func TestLongPollQueueLimitCountsOnlyWhatIsQueued(t *testing.T) {
	s := newLongPollServer(t)
	s.config.ClientOutboxMaxBytes = 2 * (1000 + outboxMsgOverhead)
	session := s.startLongPoll(t)
	for i := 0; i < 20; i++ {
		session.transport.Send(make([]byte, 1000), true)
		s.poll(session)
	}
	if session.ended() {
		t.Error("a client that keeps up was dropped")
	}
}

func TestLongPollSessionThatNeverPollsIsReleased(t *testing.T) {
	s := newLongPollServer(t)
	silent, active := s.startLongPoll(t), s.startLongPoll(t)
	if _, ok := s.lpPool.ValidateSession(active.ID, active.Password); !ok {
		t.Fatal("valid session refused")
	}

	s.lpPool.cleanup(time.Now().Add(longPollFirstPollTimeout - time.Second))
	if silent.IsClosed() {
		t.Error("session was released before the client had time to poll")
	}
	s.lpPool.cleanup(time.Now().Add(longPollFirstPollTimeout + time.Second))
	if !silent.IsClosed() || silent.client.State() != StateClosing {
		t.Error("session that never polled is still open")
	}
	if active.IsClosed() {
		t.Error("session that polled was released too early")
	}
	s.lpPool.cleanup(time.Now().Add(61 * time.Second))
	if !active.IsClosed() {
		t.Error("idle session is still open")
	}
	if held := int(s.nextID.Load()) - len(s.freeIDs); held != 0 {
		t.Errorf("%d client IDs are still taken", held)
	}
}

// When the edge drops a long-poll client, it delivers what was queued and then
// closes the session, so the client reconnects. That includes a poll that was
// already waiting.
func TestDroppedLongPollClientIsTold(t *testing.T) {
	s := newLongPollServer(t)
	session := s.startLongPoll(t)
	session.transport.Send([]byte(`{"last":"words"}`), true)
	session.client.Close()
	if got := s.poll(session); !strings.Contains(got, `{"last":"words"}`) {
		t.Errorf("first poll should deliver the queue, got %s", got)
	}
	if got := s.poll(session); !strings.Contains(got, "pLPCommand('close')") {
		t.Errorf("second poll should end the session, got %s", got)
	}

	waiting := s.startLongPoll(t)
	result := make(chan string, 1)
	go func() { result <- s.poll(waiting) }()
	time.Sleep(50 * time.Millisecond)
	waiting.client.Close()
	select {
	case got := <-result:
		if !strings.Contains(got, "pLPCommand('close')") {
			t.Errorf("waiting poll should end the session, got %s", got)
		}
	case <-time.After(3 * time.Second):
		t.Error("the poll is still waiting after its client was dropped")
	}
}
