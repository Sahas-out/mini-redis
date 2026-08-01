// Package server owns the listener and the lifecycle of every client
// connection. Everything that touches a Conn lives here; the cache and the
// protocol codec are separate packages that know nothing about sockets.
package server

import (
	"context"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Server accepts connections and retires them. It deliberately owns nothing
// else — no data, no protocol knowledge.
type Server struct {
	addr   string
	store  *Store
	nextID atomic.Int64

	// ready is closed once the listener is bound, at which point bound holds
	// the address it actually got. The two exist for callers that pass port 0
	// and need to be told where the server ended up; the channel close is what
	// makes reading bound safe without a lock.
	ready chan struct{}
	bound net.Addr

	// wg counts one reaper per live connection, plus the store goroutine.
	// Waiting on it drains every connection, because a reaper only returns
	// after its connection is fully torn down.
	wg sync.WaitGroup
}

// New builds a server bound to addr, whose cache holds at most limit value-bytes
// before it starts evicting. A limit of zero means unbounded.
func New(addr string, limit int64) *Server {
	return &Server{addr: addr, store: NewStore(limit), ready: make(chan struct{})}
}

// Ready is closed once the server is listening. Addr is meaningful from that
// point on, and reports the address actually bound — which is the only way to
// learn the port when addr asked for zero.
func (s *Server) Ready() <-chan struct{} { return s.ready }
func (s *Server) Addr() net.Addr         { return s.bound }

// Run listens on the configured address and serves connections until ctx is
// cancelled, then waits for the in-flight ones to finish.
// my : the ctx passed here is context.background() which gets a done message in event of signal SIGTERM
func (s *Server) Run(ctx context.Context) error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	s.bound = ln.Addr()
	close(s.ready)
	slog.Info("listening", "addr", ln.Addr().String())

	// The one goroutine allowed to touch the data. Started before the first
	// connection can exist, stopped last.
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.store.Run(ctx)
	}()

	// Accept has no context-aware form; closing the listener is what unblocks
	// it. The error it returns then is expected, not a failure.
	go func() {
		<-ctx.Done()
		ln.Close()
	}()

	for {
		socket, err := ln.Accept()
		if err != nil {
			// my : expected error case when through SIGTERM server is closed
			if ctx.Err() != nil {
				break // shutting down
			}
			slog.Warn("accept failed", "err", err)
			continue // transient; keep serving
		}
		// my : creates a new connection and opens up new goroutines for sending, recieving, teardown for the connection
		s.serve(ctx, socket)
	}

	// my : blocking call to wait till all connections have been successfully reaped
	s.wg.Wait()
	slog.Info("server stopped")
	return nil
}

// serve starts the goroutines for one connection and the reaper that will
// eventually close it.
func (s *Server) serve(ctx context.Context, socket net.Conn) {
	// my : creating a child context which can be cancelled(cancellation means context done channel is closed not passing a done message in done channel)
	connCtx, cancel := context.WithCancel(ctx)
	c := newConn(int(s.nextID.Add(1)), socket, cancel, s.store.wakeup)
	slog.Info("connection opened", "id", c.id, "peer", socket.RemoteAddr().String())

	// A goroutine parked in Read cannot observe ctx.Done(). Setting a deadline
	// in the past makes every pending and subsequent I/O call on this socket
	// return immediately, which is how cancellation actually reaches it.
	go func() {
		// my : one of the events this is triggered is SIGTERM signal
		<-connCtx.Done()
		// my : set deadline stops the i/o from the socket for future packets
		socket.SetDeadline(time.Now())
	}()

	// The store must know about the connection before it can be scanned. Doing
	// it here rather than inside the receiver keeps registration and reaping
	// symmetric — both belong to the server.
	s.store.Register(c)

	// my : adding one goroutine for connecition which needs to be waited before closing connection
	c.wg.Add(2)
	go func() {
		// singalling this go routine is done to the waitgroup
		defer c.wg.Done()
		c.receiveLoop(connCtx)
	}()
	go func() {
		defer c.wg.Done()
		c.sendLoop(connCtx)
	}()

	// my : adding count of one connecition to the waitgroup of server that waits till all connecitons are closed
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.reap(connCtx, c)
	}()
}

// reap is the only place a socket is ever closed, and it closes one only after
// every goroutine that could touch it has returned.
//
// The three steps are kept separate on purpose: done is the *request* to tear
// down (any goroutine may make it, once), cancel is the *broadcast*, and Close
// is the *destruction*. Collapsing any two of them puts a close back in a race
// with a read or a write.
// my : there are multiple go routines attached to connection which needs to be stopped so as
// my : a go routine for example stuck on syscall block of reading from socket cannot cannot know a cancel function call made by another go routine
// my : thats why we do a channel done which first makes blocks reading from socket using setDeadline and then the cancel function is called to notify the other goroutines as well to stop
func (s *Server) reap(connCtx context.Context, c *Conn) {
	select {
	// my : c.done case connection itself asked to close other case is SIGTERM signal
	case <-c.done: // a connection goroutine asked to be retired
	case <-connCtx.Done(): // the server is shutting down
	}

	c.cancel()
	// my : blocking call to wait till all goroutines have signalled done.
	c.wg.Wait()

	// Only now is it safe to stop scanning: unregistering earlier would let the
	// store deliver results to a connection whose sender had already gone, and
	// unregistering later would leave the store visiting a dead connection.
	s.store.Unregister(c)

	c.socket.Close()
	slog.Info("connection closed", "id", c.id)
}
