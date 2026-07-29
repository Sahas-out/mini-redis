package server

import (
	"context"
	"net"
	"sync"
	"sync/atomic"

	"github.com/Sahas-out/mini-redis/internal/resp"
)

const (
	// maxBatch caps how many commands one receiver hands over at a time. It is
	// a fairness cap, never a trigger: the receiver submits as soon as the
	// socket buffer runs dry, whatever the count.
	maxBatch = 64

	// maxInbox is the soft cap on queued-but-unexecuted commands. Past it the
	// receiver stops reading the socket, which closes the TCP window and
	// throttles the client at the source.
	//
	// It must be >= maxBatch, or a full batch could never fit in an empty
	// inbox and submit would spin forever.
	maxInbox = 1024

	// maxOutbox is the soft cap on replies waiting to be written. The store
	// never blocks on it — crossing it only sets overLimit, which stops the
	// receiver from generating more work.
	maxOutbox = 1024

	// hardOutboxLimit disconnects a connection whose outbox has grown absurd.
	//
	// It is a tripwire, not a routine defence, and the arithmetic says so: the
	// outbox can only exceed maxOutbox by the replies to commands already in
	// flight, which the inbox caps at maxInbox. So it tops out near
	// maxOutbox+maxInbox and never approaches this number. Reaching it would
	// mean the intake throttle had failed.
	//
	// Redis needs the equivalent (client-output-buffer-limit) to actually fire,
	// because pub/sub and replica connections push data the client never asked
	// for, so nothing throttles them at the intake. Every command we serve
	// produces exactly one reply per request, which is what makes bounding the
	// intake sufficient here.
	hardOutboxLimit = 64 * 1024

	readBufSize  = 16 * 1024
	writeBufSize = 16 * 1024
)

// Conn is everything the server knows about one client connection.
//
// Two goroutines work on it — a receiver and a sender — plus the single store
// goroutine, which reaches in from the outside. The field groups below say
// exactly who contends with whom.
type Conn struct {
	id     int
	socket net.Conn

	// ---- inbound: receiver -> store ----
	inMu     sync.Mutex     // guards inbox; contended by the receiver and the store
	inbox    []resp.Command // soft cap maxInbox
	inNotify chan struct{}  // cap 1 — "this connection has work"
	inSpace  chan struct{}  // cap 1 — "the inbox has room again"

	// ---- outbound: store -> sender ----
	outMu     sync.Mutex    // guards outbox and writes to overLimit
	outbox    []resp.Result // soft cap maxOutbox
	outNotify chan struct{} // cap 1 — "this connection has replies to write"
	outSpace  chan struct{} // cap 1 — "the outbox drained; resume reading"

	// overLimit tells the receiver to stop pulling new work. It is written only
	// under outMu — by the store when the outbox grows past maxOutbox, and by
	// the sender when it drains — but read without the lock by the receiver,
	// which is why it is an atomic rather than a plain bool.
	overLimit atomic.Bool

	// wakeup is the store's shared doorbell, rung after arming inNotify. It is
	// the only thing a connection knows about the store.
	wakeup chan struct{}

	// inputDone is closed when the client will send nothing further — a clean
	// EOF, or a protocol error that put the stream out of frame.
	//
	// It is emphatically not the same thing as done. A client that pipelines
	// commands and then half-closes its socket, which is what `redis-cli --pipe`
	// and every `echo ... | client` script does, has stopped *sending* while
	// still waiting to *receive*. Treating that as a teardown request closes the
	// socket out from under replies that were still being computed.
	inputDone chan struct{}
	inputOnce sync.Once

	// pending counts commands accepted from the client but not yet answered:
	// incremented by the receiver before they enter the inbox, decremented by
	// the store once their replies are in the outbox. Together with inputDone
	// it gives the sender an exact test for "this connection is finished" —
	// no more input coming, and nothing left in flight.
	pending atomic.Int64

	// done is closed exactly once, by whichever goroutine first decides this
	// connection is finished. It is a *request* to tear down, not the teardown
	// itself — only the server acts on it.
	done      chan struct{}
	closeOnce sync.Once

	// cancel broadcasts the teardown to every goroutine working on this
	// connection. Owned by the server, called only from reap.
	cancel context.CancelFunc

	// wg counts the goroutines that touch socket. The socket may not be closed
	// until this reaches zero.
	wg sync.WaitGroup
}

func newConn(id int, socket net.Conn, cancel context.CancelFunc, wakeup chan struct{}) *Conn {
	return &Conn{
		id:        id,
		socket:    socket,
		inbox:     make([]resp.Command, 0, maxBatch),
		inNotify:  make(chan struct{}, 1),
		inSpace:   make(chan struct{}, 1),
		outbox:    make([]resp.Result, 0, maxBatch),
		outNotify: make(chan struct{}, 1),
		outSpace:  make(chan struct{}, 1),
		wakeup:    wakeup,
		inputDone: make(chan struct{}),
		done:      make(chan struct{}),
		cancel:    cancel,
	}
}

// requestTeardown asks the server to retire this connection. Safe to call from
// any goroutine, any number of times; the first call wins.
func (c *Conn) requestTeardown() {
	c.closeOnce.Do(func() { close(c.done) })
}

// finishInput records that no further commands will arrive. The connection
// stays open and writable: the sender retires it once the work already accepted
// has been answered.
func (c *Conn) finishInput() {
	c.inputOnce.Do(func() { close(c.inputDone) })
}

// signal rings a cap-1 doorbell without ever blocking.
//
// The buffered channel *is* the armed flag: any number of signals collapse into
// a single pending token, exactly as an atomic bool plus compare-and-swap would,
// but it composes with select — so a waiter can watch it alongside done and
// ctx.Done(). That composability is the whole reason these are channels.
//
// None of these channels is ever closed. A closed doorbell would make every
// receive return instantly, and a send on one would panic; keeping them open
// for the life of the process means teardown never has to reason about it.
func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default: // a token is already pending; one is as good as ten
	}
}
