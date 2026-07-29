package server

import (
	"bufio"
	"context"

	"github.com/Sahas-out/mini-redis/internal/resp"
)

// sendLoop drains this connection's outbox and writes it to the socket. One
// goroutine per connection.
//
// Serializing N replies into a bufio.Writer and flushing once turns N write
// syscalls into one. This is the larger half of the batching design: on the
// read side batching mostly saves lock acquisitions, on the write side it saves
// kernel crossings.
func (c *Conn) sendLoop(ctx context.Context) {
	defer c.requestTeardown()

	w := bufio.NewWriterSize(c.socket, writeBufSize)
	out := make([]resp.Result, 0, maxBatch)

	// A local copy so it can be set to nil once observed. A closed channel is
	// permanently ready, so leaving it in the select would spin the loop at
	// full speed while the last commands finish; a nil channel blocks forever,
	// which removes the case exactly once it has done its job.
	inputDone := c.inputDone

	for {
		if !c.flush(w, &out) {
			return
		}

		// The connection is finished when no more commands can arrive and none
		// are still in flight. The sender is the right place to decide this: it
		// is the last component to touch the data, so by the time it gets here
		// every reply the client is owed has already been written.
		if inputDone == nil && c.pending.Load() == 0 {
			c.requestTeardown()
			return
		}

		select {
		case <-c.outNotify:
		case <-inputDone:
			inputDone = nil
		case <-c.done:
			// A hard teardown — protocol error, output limit, or the server
			// shutting down. The socket is still open, since the server only
			// cancels after seeing done, so make one last attempt to get
			// whatever is queued out before it goes.
			c.flush(w, &out)
			return
		case <-ctx.Done():
			return
		}
	}
}

// flush writes everything currently queued, looping until the outbox is empty.
// It reports false if the connection can no longer be written to.
//
// out is a pointer because the scratch buffer and the outbox are *exchanged*,
// not copied: after a swap the caller's slice header must name the array that
// came back, or the next call would hand the store an array the sender is still
// reading from.
func (c *Conn) flush(w *bufio.Writer, out *[]resp.Result) bool {
	for {
		c.outMu.Lock()
		*out, c.outbox = c.outbox, (*out)[:0] // O(1) swap; the lock never spans I/O

		// Clearing overLimit inside the same critical section as the swap is
		// what makes the backpressure handshake race-free. The store sets the
		// flag under this lock immediately after appending, so the two orders
		// are serialized: either the store's append happens first and this swap
		// observes the flag, or this swap happens first and the store's own
		// outNotify brings us straight back here. Clearing it outside the lock
		// instead loses the wakeup — the receiver would park on outSpace with
		// an empty outbox and a sleeping sender, and that client would hang.
		wasOver := c.overLimit.Swap(false)
		c.outMu.Unlock()

		if wasOver {
			signal(c.outSpace) // the receiver may start reading again
		}
		if len(*out) == 0 {
			return true
		}

		for _, res := range *out {
			if err := resp.Write(w, res); err != nil {
				return false
			}
		}

		// One syscall for the whole batch.
		if err := w.Flush(); err != nil {
			return false
		}

		// Loop rather than returning to the select: the store may have appended
		// more results while we were blocked in write, and it would have spent
		// its doorbell token doing so. Draining until empty is what guarantees
		// nothing is left sitting behind a token that was already consumed.
	}
}
