package server

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

// start brings up a server on an ephemeral port and shuts it down when the test
// ends. Run these with -race: everything interesting here is a handoff between
// goroutines.
func start(t *testing.T) net.Addr {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	srv := New("127.0.0.1:0", 0) // unbounded: these tests are about the plumbing, not eviction

	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := srv.Run(ctx); err != nil {
			t.Errorf("Run() error = %v", err)
		}
	}()

	<-srv.Ready()

	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("server did not shut down within 5s")
		}
	})

	return srv.Addr()
}

func dial(t *testing.T, addr net.Addr) *net.TCPConn {
	t.Helper()

	conn, err := net.DialTimeout("tcp", addr.String(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })

	conn.SetDeadline(time.Now().Add(10 * time.Second))
	return conn.(*net.TCPConn)
}

// array encodes a command the way a real client sends it.
func array(parts ...string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(parts))
	for _, p := range parts {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(p), p)
	}
	return b.String()
}

// readReplies reads exactly n replies, returning each as a single line. Bulk
// strings are collapsed to "$<len>:<payload>" so a test can assert on one
// string per reply.
func readReplies(t *testing.T, r *bufio.Reader, n int) []string {
	t.Helper()

	replies := make([]string, 0, n)
	for range n {
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatalf("reading reply %d of %d: %v", len(replies)+1, n, err)
		}
		line = strings.TrimSuffix(line, "\r\n")

		if strings.HasPrefix(line, "$") && line != "$-1" {
			payload, err := r.ReadString('\n')
			if err != nil {
				t.Fatalf("reading bulk payload: %v", err)
			}
			line += ":" + strings.TrimSuffix(payload, "\r\n")
		}
		replies = append(replies, line)
	}
	return replies
}

func TestCommands(t *testing.T) {
	addr := start(t)
	conn := dial(t, addr)
	r := bufio.NewReader(conn)

	tests := []struct {
		send string
		want string
	}{
		{array("PING"), "+PONG"},
		{array("ECHO", "hello"), "$5:hello"},
		{array("SET", "k", "v"), "+OK"},
		{array("GET", "k"), "$1:v"},
		{array("GET", "absent"), "$-1"},
		{array("EXISTS", "k"), ":1"},
		{array("EXISTS", "absent"), ":0"},
		{array("SET", "k", "v2"), "+OK"},
		{array("GET", "k"), "$2:v2"},
		{array("SET", "empty", ""), "+OK"},
		{array("GET", "empty"), "$0:"},
		{array("SET", "spaced", "a b c"), "+OK"},
		{array("GET", "spaced"), "$5:a b c"},
		{array("DEL", "k"), ":1"},
		{array("DEL", "k"), ":0"},
		{array("GET", "k"), "$-1"},
		{array("get", "absent"), "$-1"}, // verb is case-insensitive
		{array("GET"), "-ERR wrong number of arguments for 'GET' command"},
		{array("SET", "onlykey"), "-ERR wrong number of arguments for 'SET' command"},
		{array("NOPE"), "-ERR unknown command 'NOPE'"},
		{"PING\r\n", "+PONG"},               // inline form
		{"ping\n", "+PONG"},                 // inline, bare LF, as typed into nc
		{"*0\r\n" + array("PING"), "+PONG"}, // empty array carries no work
	}

	for _, tt := range tests {
		if _, err := conn.Write([]byte(tt.send)); err != nil {
			t.Fatalf("write %q: %v", tt.send, err)
		}
		got := readReplies(t, r, 1)[0]
		if got != tt.want {
			t.Errorf("%q -> %q, want %q", tt.send, got, tt.want)
		}
	}
}

// Pipelining clients match replies to requests by position, so order is a
// correctness requirement rather than a nicety.
func TestPipelinedRepliesKeepOrder(t *testing.T) {
	addr := start(t)
	conn := dial(t, addr)
	r := bufio.NewReader(conn)

	const n = 200

	var out strings.Builder
	want := make([]string, 0, 2*n)
	for i := range n {
		key := fmt.Sprintf("key%d", i)
		value := fmt.Sprintf("value%d", i)

		out.WriteString(array("SET", key, value))
		out.WriteString(array("GET", key))
		want = append(want, "+OK", fmt.Sprintf("$%d:%s", len(value), value))
	}

	// One write: every command lands in the server's socket buffer at once,
	// which is exactly the case the batching path exists for.
	if _, err := conn.Write([]byte(out.String())); err != nil {
		t.Fatalf("write: %v", err)
	}

	got := readReplies(t, r, len(want))
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("reply %d = %q, want %q", i, got[i], want[i])
		}
	}
}

// A client that pipelines commands and then half-closes its socket — what
// `redis-cli --pipe` and every `echo ... | client` script does — has stopped
// sending but is still waiting to receive. Closing on EOF would lose every
// reply that had not been computed yet.
func TestHalfCloseStillGetsReplies(t *testing.T) {
	addr := start(t)
	conn := dial(t, addr)

	request := array("SET", "a", "1") + array("GET", "a") + array("PING")
	if _, err := conn.Write([]byte(request)); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := conn.CloseWrite(); err != nil { // half-close: FIN, read side stays open
		t.Fatalf("CloseWrite: %v", err)
	}

	rest, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("read: %v", err)
	}

	const want = "+OK\r\n$1\r\n1\r\n+PONG\r\n"
	if string(rest) != want {
		t.Errorf("after half-close got %q, want %q", rest, want)
	}
}

// The server must also close the connection itself once it has answered
// everything, rather than leaving a half-closed socket open forever.
func TestHalfCloseClosesConnection(t *testing.T) {
	addr := start(t)
	conn := dial(t, addr)

	conn.Write([]byte(array("PING")))
	conn.CloseWrite()

	if _, err := io.ReadAll(conn); err != nil {
		t.Fatalf("server did not close the connection: %v", err)
	}
}

// A protocol error is fatal, but it must not overtake the replies to commands
// that arrived before it — a pipelining client would read it as the answer to
// the wrong request.
func TestProtocolErrorKeepsOrder(t *testing.T) {
	addr := start(t)
	conn := dial(t, addr)

	// One valid command, then an array whose element header is not a bulk
	// string, all in a single write so both are parsed from one buffer.
	conn.Write([]byte(array("PING") + "*2\r\n+bogus\r\n"))
	conn.CloseWrite()

	rest, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("read: %v", err)
	}

	replies := strings.SplitN(string(rest), "\r\n", 3)
	if len(replies) < 2 {
		t.Fatalf("got %q, want a reply to PING followed by an error", rest)
	}
	if replies[0] != "+PONG" {
		t.Errorf("first reply = %q, want +PONG — the error jumped the queue", replies[0])
	}
	if !strings.HasPrefix(replies[1], "-ERR") {
		t.Errorf("second reply = %q, want an -ERR", replies[1])
	}
}

// Every client's commands run on the same store goroutine, so this is the test
// that the round-robin scan actually serves everyone and that nothing gets
// crossed between connections.
func TestConcurrentClients(t *testing.T) {
	addr := start(t)

	const (
		clients           = 16
		commandsPerClient = 50
	)

	var wg sync.WaitGroup
	for id := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()

			conn, err := net.DialTimeout("tcp", addr.String(), 2*time.Second)
			if err != nil {
				t.Errorf("client %d: dial: %v", id, err)
				return
			}
			defer conn.Close()
			conn.SetDeadline(time.Now().Add(15 * time.Second))

			r := bufio.NewReader(conn)
			for i := range commandsPerClient {
				key := fmt.Sprintf("client%d-key%d", id, i)
				value := fmt.Sprintf("client%d-value%d", id, i)

				if _, err := conn.Write([]byte(array("SET", key, value) + array("GET", key))); err != nil {
					t.Errorf("client %d: write: %v", id, err)
					return
				}

				line, err := r.ReadString('\n')
				if err != nil || line != "+OK\r\n" {
					t.Errorf("client %d: SET reply = %q, err = %v", id, line, err)
					return
				}

				header, _ := r.ReadString('\n')
				payload, err := r.ReadString('\n')
				if err != nil {
					t.Errorf("client %d: reading value: %v", id, err)
					return
				}
				if got := strings.TrimSuffix(payload, "\r\n"); got != value {
					t.Errorf("client %d: GET %s = %q (header %q), want %q", id, key, got, header, value)
					return
				}
			}
		}()
	}
	wg.Wait()
}

// The headline claim of the whole architecture: a client that stops reading its
// socket gets slow service, but must not degrade anyone else. If the store ever
// blocked on a sender, this is the test that would hang.
func TestStalledClientDoesNotStallOthers(t *testing.T) {
	addr := start(t)

	// A pipelines hard and never reads a byte. Its own writes will block once
	// the server stops reading — that is the backpressure working — so it runs
	// in a goroutine that the test abandons.
	stalled := dial(t, addr)
	go func() {
		payload := strings.Repeat(array("SET", "stalled", "value"), 1000)
		for range 100 {
			if _, err := stalled.Write([]byte(payload)); err != nil {
				return // blocked then closed by cleanup: expected
			}
		}
	}()

	// Give the stalled client time to fill every buffer between it and the store.
	time.Sleep(250 * time.Millisecond)

	healthy := dial(t, addr)
	healthy.SetDeadline(time.Now().Add(3 * time.Second))
	r := bufio.NewReader(healthy)

	for i := range 20 {
		if _, err := healthy.Write([]byte(array("PING"))); err != nil {
			t.Fatalf("round trip %d: write: %v", i, err)
		}
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatalf("round trip %d: a stalled client blocked a healthy one: %v", i, err)
		}
		if line != "+PONG\r\n" {
			t.Fatalf("round trip %d: got %q, want +PONG", i, line)
		}
	}
}

// An idle connection must not keep the server from shutting down, and must not
// be torn down while it sits there. This is the case the deadline watcher in
// serve exists for.
func TestShutdownWithIdleClient(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	srv := New("127.0.0.1:0", 0) // unbounded: these tests are about the plumbing, not eviction

	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.Run(ctx)
	}()
	<-srv.Ready()

	conn := dial(t, srv.Addr())
	conn.Write([]byte(array("PING")))
	readReplies(t, bufio.NewReader(conn), 1)

	// The client now sits silent, parked in the server's blocking Read.
	cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown blocked on an idle connection")
	}
}
