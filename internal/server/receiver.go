package server

import (
	"bufio"
	"context"
	"errors"
	"io"
	"log/slog"

	"github.com/Sahas-out/mini-redis/internal/resp"
)

// receiveLoop reads this connection's socket, parses RESP, and hands batches of
// commands to the store. One goroutine per connection.
//
// Parsing happens here rather than in the store on purpose: there are 2N of
// these goroutines and exactly one store, so anything done here scales across
// cores while anything done there is charged to every other client.
// It does not tear the connection down when it returns. A client that stops
// sending has not necessarily stopped listening, so ending input is a separate,
// gentler event than ending the connection — see fail.
func (c *Conn) receiveLoop(ctx context.Context) {
	reader := bufio.NewReaderSize(c.socket, readBufSize)
	batch := make([]resp.Command, 0, maxBatch)

	for {
		// Gate: this connection already owes the client more replies than it
		// can write. Generating more work would only grow the outbox, so wait
		// for the sender to catch up. Nothing is read from the socket while we
		// are parked here, so the client is throttled by TCP itself.
		if c.overLimit.Load() {
			select {
			case <-c.outSpace:
				continue
			case <-c.done:
				return
			case <-ctx.Done():
				return
			}
		}

		batch = batch[:0]

		// The first read BLOCKS. The goroutine parks, the runtime hands the
		// thread to someone else, and the netpoller wakes us when bytes arrive:
		// no CPU burnt waiting and no latency added, so a lone GET on an idle
		// server is submitted the instant it is parsed.
		cmd, err := resp.ParseCommand(reader)
		if err != nil {
			c.fail(ctx, err)
			return
		}
		batch = appendCommand(batch, cmd)

		// Everything after the first is opportunistic: take only what is
		// already sitting in the buffer, never wait for more. Batch size is
		// therefore not a number we picked — it is a measurement of how far
		// behind the store is. Idle server, one client typing: batches of one.
		// Client pipelining hard, or store busy: batches grow to match.
		var pending error
		for len(batch) < maxBatch && reader.Buffered() > 0 {
			cmd, err := resp.ParseCommand(reader)
			if err != nil {
				pending = err
				break
			}
			batch = appendCommand(batch, cmd)
		}

		// Submit what we did parse before reacting to the error, so a client
		// that pipelines three good commands and one malformed one still gets
		// answers for the three.
		if len(batch) > 0 && !c.submit(ctx, batch) {
			return
		}
		if pending != nil {
			c.fail(ctx, pending)
			return
		}
	}
}

// appendCommand drops the no-op commands the parser reports as an empty Name
// (an empty array, a blank inline line). They are valid input that carries no
// work, so they are skipped rather than queued or rejected.
func appendCommand(batch []resp.Command, cmd resp.Command) []resp.Command {
	if cmd.Name == "" {
		return batch
	}
	return append(batch, cmd)
}

// submit appends a batch to the inbox and arms the connection.
//
// It reports false if the connection is going away, which is the caller's cue
// to stop reading.
func (c *Conn) submit(ctx context.Context, batch []resp.Command) bool {
	// Counted before the commands are visible to anyone else, so pending is
	// never briefly zero while work is in flight — the sender uses a zero
	// reading to decide it may close the socket.
	c.pending.Add(int64(len(batch)))

	for {
		c.inMu.Lock()
		if len(c.inbox)+len(batch) <= maxInbox {
			c.inbox = append(c.inbox, batch...)
			c.inMu.Unlock()
			break
		}
		c.inMu.Unlock()

		// The inbox is full. Growing it instead would turn a client that
		// outruns the store into unbounded memory growth — an OOM caused by one
		// fast client. Waiting here means we stop calling Read, the kernel
		// receive buffer fills, the advertised TCP window closes, and the
		// client's own writes start blocking. The throttle costs no code: we
		// are not implementing flow control, only declining to defeat the flow
		// control TCP already provides.
		select {
		// my : wait for signal from store in channel inSpace (you have more space now)
		case <-c.inSpace:
		case <-c.done:
			return false
		case <-ctx.Done():
			return false
		}
	}

	signal(c.inNotify) // arm this connection for the store's next pass
	signal(c.wakeup)   // and wake the store if it is parked
	return true
}

// fail turns a read error into the right ending for this connection.
//
// The distinction it draws is the one that matters: two of these three cases
// mean "stop reading", and only the third means "stop everything".
func (c *Conn) fail(ctx context.Context, err error) {
	switch {
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		// The client will send no more. It may still be waiting for replies to
		// what it already sent, so the connection stays open and the sender
		// closes it once the outstanding work has been answered.
		c.finishInput()

	case resp.IsProtocolError(err):
		// The byte stream is out of frame and cannot be resynchronized, so no
		// further command can be trusted. The complaint is queued as a command
		// rather than written here, which puts it *behind* the replies to
		// whatever arrived before it — a pipelining client matches replies to
		// requests by position, so an error that jumped the queue would be
		// read as the answer to the wrong request.
		slog.Warn("protocol error", "id", c.id, "err", err)
		c.submit(ctx, []resp.Command{{Err: err.Error()}})
		c.finishInput()

	default:
		// A real I/O failure, or the past deadline the server sets while
		// cancelling. Nothing can be written to this socket, so there is
		// nothing to wait for.
		c.requestTeardown()
	}
}
