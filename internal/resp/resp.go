// Package resp implements the subset of the Redis Serialization Protocol that
// mini-redis speaks: client requests as arrays of bulk strings, replies as
// simple strings, errors, integers, bulk strings and the null bulk string.
//
// It knows nothing about sockets, connections or the cache. Receivers parse
// with it, senders serialize with it, and the store goroutine never touches it
// at all — the store's interface is typed Commands in, typed Results out.
package resp

import (
	"bufio"
	"errors"
	"fmt"
	"strconv"
)

// Command is one request, already split and with the verb upper-cased.
//
// A zero Command (empty Name) is legal and means "the client sent something
// syntactically valid that carries no work" — an empty array, or a blank inline
// line. Callers skip those rather than treating them as errors.
type Command struct {
	Name string   // upper-cased verb, e.g. "GET"
	Args []string // everything after the verb

	// Err marks a command the parser could not read. A receiver that hits a
	// protocol error queues one of these instead of writing the error itself,
	// so the complaint travels the same path as every other reply and cannot
	// overtake the answers to commands that arrived before it.
	Err string
}

// ProtocolError means the client sent bytes that are not valid RESP. It is
// fatal to the connection: once the stream is out of frame there is no way to
// resynchronize, so the caller replies with the error and tears down.
//
// It is deliberately distinct from an I/O error (EOF, reset, deadline), which
// says nothing about the client's behaviour.
type ProtocolError struct{ Msg string }

func (e *ProtocolError) Error() string { return "Protocol error: " + e.Msg }

// IsProtocolError reports whether err came from malformed input rather than
// from the network.
func IsProtocolError(err error) bool {
	var pe *ProtocolError
	return errors.As(err, &pe)
}

func protoErr(format string, a ...any) error {
	return &ProtocolError{Msg: fmt.Sprintf(format, a...)}
}

// Kind tags a reply with its RESP type.
type Kind uint8

const (
	KindSimple Kind = iota // +OK\r\n
	KindError              // -ERR ...\r\n
	KindInt                // :42\r\n
	KindBulk               // $5\r\nhello\r\n
	KindNil                // $-1\r\n — "no such key"
	KindArray              // *2\r\n$1\r\na\r\n$1\r\nb\r\n
)

// Result is one reply. It is a value type on purpose: results are copied into
// a connection's outbox and the store must not retain a pointer into anything
// a sender goroutine will later touch.
//
// Elems makes that copy shallow, which is safe only because array replies are
// built fresh per command and never reused — unlike the store's results
// scratch, which is.
type Result struct {
	Kind  Kind
	Str   string
	Int   int64
	Elems []Result
}

func Simple(s string) Result    { return Result{Kind: KindSimple, Str: s} }
func Bulk(s string) Result      { return Result{Kind: KindBulk, Str: s} }
func Int(n int64) Result        { return Result{Kind: KindInt, Int: n} }
func Nil() Result               { return Result{Kind: KindNil} }
func Array(el ...Result) Result { return Result{Kind: KindArray, Elems: el} }

// Error builds an error reply. By convention the message starts with an
// upper-case code, e.g. Error("ERR unknown command %q", name).
func Error(format string, a ...any) Result {
	return Result{Kind: KindError, Str: fmt.Sprintf(format, a...)}
}

// Write serializes one result.
//
// It takes a *bufio.Writer rather than an io.Writer for a specific reason:
// bufio records the first write error and returns it from every later call
// including Flush, so a caller serializing a whole batch may check the error
// once, at the Flush, instead of after every field.
func Write(w *bufio.Writer, res Result) error {
	switch res.Kind {
	case KindSimple:
		w.WriteByte('+')
		w.WriteString(res.Str)
	case KindError:
		w.WriteByte('-')
		w.WriteString(res.Str)
	case KindInt:
		w.WriteByte(':')
		w.WriteString(strconv.FormatInt(res.Int, 10))
	case KindBulk:
		w.WriteByte('$')
		w.WriteString(strconv.Itoa(len(res.Str)))
		w.WriteString("\r\n")
		w.WriteString(res.Str)
	case KindNil:
		w.WriteString("$-1")
	case KindArray:
		// Returns early: the header carries its own terminator and each element
		// writes its own, so the trailing WriteString below would add a stray one.
		w.WriteByte('*')
		w.WriteString(strconv.Itoa(len(res.Elems)))
		if _, err := w.WriteString("\r\n"); err != nil {
			return err
		}
		for _, el := range res.Elems {
			if err := Write(w, el); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("resp: unknown result kind %d", res.Kind)
	}

	_, err := w.WriteString("\r\n")
	return err
}
